"""One semantic definition written into, or taken out of, a model's own YAML entry.

dbt's latest YAML spec has no block of its own for a semantic model: its parts
are keys of the model's entry in ``models:`` and of that entry's columns, beside
the descriptions and tests the entry already holds, and its metrics are a list
in the same entry. So a definition here is a set of keys rather than a list item,
and an edit of one has to leave every other key of the entry as it was.

The file is edited as text, by the spans YAML's own parser gives, and each key
that changes is written in the lines it was sent in, with the comments on and above
it. A key that does not change keeps the file's own lines and comments. Each edit is
then read back and compared twice: what landed has to be what was sent, and with both
taken away the rest of the document has to be what it was. An edit that cannot
show both is refused, never stored.

:mod:`.semantic` decides which file and model a definition goes to; this module
only writes there.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

import yaml

from ..yaml_spans import (
    after_node,
    before_trailing_blanks,
    block_end,
    indent_of,
    with_leading_comments,
)
from .declarations import (
    _child,
    _column_locator,
    _compose,
    _model_entry,
    _render_item,
    _with_entry,
)
from .rewrite import (
    RewriteError,
    _construct,
    _sequence,
    splice,
)
from .validate import EditValidationError

#: The keys that make up a semantic model, on the model's entry and on a column.
#: Every other key there documents the model, and no edit here reaches it.
MODEL_KEYS = (
    "semantic_model",
    "agg_time_dimension",
    "primary_entity",
    "derived_semantics",
)
COLUMN_KEYS = ("entity", "dimension", "granularity")

_WHOLE_FILE = "use a whole-file edit (`semantic plan --edits-file`)"
# A removal can leave a file with no semantics, which a semantic edit refuses.
_WHOLE_FILE_REMOVAL = (
    "use a whole-file edit (`transform plan --edits-file`, as kind schema_yml)"
)

# A key's value, and the lines that write it, at column 0.
_Sources = dict[str, tuple[Any, list[str]]]


def check_semantic_model(where: str, parsed: dict[str, Any]) -> None:
    """Refuse a body that holds anything but a semantic model's own keys.

    Those are what an update replaces, so a key outside them (a description, a
    test, ``metrics``) would either be dropped or reach something the edit does
    not own.
    """

    if extra := sorted(str(k) for k in parsed if k not in (*MODEL_KEYS, "columns")):
        raise EditValidationError(
            f"{where}: a semantic_model with a `model` holds only "
            f"{', '.join(MODEL_KEYS)} and columns (dbt's latest YAML spec), not "
            f"{', '.join(extra)}"
        )
    declared = parsed.get("semantic_model")
    if isinstance(declared, dict):
        name = declared.get("name")
        if name is not None and (not isinstance(name, str) or not name):
            raise EditValidationError(
                f"{where}: semantic_model needs a name that is text, got {name!r}"
            )
        declared = declared.get("enabled", True)
    if declared is not True:
        raise EditValidationError(
            f"{where}: content needs `semantic_model: {{enabled: true}}`, without "
            "which dbt declares no semantic model; to remove one, use "
            '`"op": "delete"`'
        )
    columns = parsed.get("columns")
    if columns is None:
        return
    if not isinstance(columns, list):
        raise EditValidationError(f"{where}: columns must be a list")
    seen: set[str] = set()
    for column in columns:
        name = column.get("name") if isinstance(column, dict) else None
        if not isinstance(name, str) or not name:
            raise EditValidationError(f"{where}: each column needs a name")
        if name in seen:
            raise EditValidationError(f"{where}: column '{name}' is listed twice")
        seen.add(name)
        stated = [str(key) for key in column if key != "name"]
        extra = sorted(key for key in stated if key not in COLUMN_KEYS)
        if extra or not stated:
            raise EditValidationError(
                f"{where}: column '{name}' holds only {', '.join(COLUMN_KEYS)} here"
                + (f", not {', '.join(extra)}" if extra else ", and states none")
            )


def ungrained_time_dimensions(parsed: dict[str, Any]) -> list[str]:
    """The columns whose ``granularity`` dbt drops: it reads one beside a
    dimension written as a mapping, not beside ``dimension: time`` (1.12.5)."""

    return [
        column["name"]
        for column in parsed.get("columns") or []
        if column.get("dimension") == "time" and column.get("granularity") is not None
    ]


def ensure_entry(path: str, text: str, model: str) -> str:
    """``text`` with an entry for ``model``, added where it holds none."""

    with _refusals(path):
        root = _compose(text)
        if _model_entry(root, model) is not None:
            return text
        models = _child(root, "models")
        if models is None or not _sequence(models[1]) or models[1].flow_style:
            after = _with_entry(text, model)
        else:
            after = _append_item(text, models[1], {"name": model})
    old, new = _loaded(path, text, after, _WHOLE_FILE)
    old = old or {"version": 2}
    if new != {**old, "models": [*(old.get("models") or []), {"name": model}]}:
        raise EditValidationError(
            f"{path}: an entry for model '{model}' did not write cleanly into this "
            f"file's layout; {_WHOLE_FILE}"
        )
    return after


def put_metric(
    path: str, text: str, model: str, content: str, parsed: dict[str, Any]
) -> str:
    """``text`` with one metric written under ``model``, in place of its namesake."""

    from .semantic import _as_item

    name = parsed["name"]
    with _refusals(path):
        entry = _entry(path, text, model)
        found = _child(entry, "metrics")
        if found is None or _construct(found[1]) is None:
            indent = " " * entry.value[0][0].start_mark.column
            after = _open_list(text, entry, "metrics", _as_item(content, f"{indent}  "))
        else:
            items = _metric_items(found[1])
            target = next((n for n in items if _name_of(n) == name), None)
            start, end = _item_span(text, target or items[-1])
            line = text[start:end]
            item = _as_item(content, line[: len(line) - len(line.lstrip(" "))])
            after = (
                _insert(text, end, item)
                if target is None
                else splice(text, [(start, end, item)])
            )
    _verify(path, text, after, model, metric=name, wanted=[parsed])
    return after


def drop_metric(path: str, text: str, model: str, name: str) -> str:
    """``text`` without one metric of ``model``.

    The comments and blank lines around it stay where the author put them, and
    the last metric takes the ``metrics:`` key with it, as in a top-level block.
    """

    with _refusals(path, _WHOLE_FILE_REMOVAL):
        found = _child(_entry(path, text, model), "metrics")
        items = [] if found is None else _metric_items(found[1])
        target = next((n for n in items if _name_of(n) == name), None)
        if found is None or target is None:
            raise RewriteError(f"metric '{name}' is not a list item under '{model}'")
        if len(items) == 1:
            after = _replace_pair(text, found, "")
        else:
            after = splice(text, [(*_item_span(text, target), "")])
    _verify(path, text, after, model, metric=name, wanted=[], way=_WHOLE_FILE_REMOVAL)
    return after


def set_semantic_model(
    path: str, text: str, model: str, content: str, parsed: dict[str, Any]
) -> str:
    """``text`` with ``model``'s semantic keys made exactly those sent, or none
    of them for an empty body, which is how one is removed.

    The set is replaced whole: a key the body leaves out goes, on the entry and
    on every column, and the entry itself stays. A key that already says what
    was sent is left as it is written, so the diff holds only what changed.
    """

    after = text
    way = _WHOLE_FILE if parsed else _WHOLE_FILE_REMOVAL
    with _refusals(path, way):
        _entry(path, text, model)
        body = _compose(content)
        listed = _child(body, "columns") if body is not None else None
        sent = {
            _name_of(node): _sources(content, node)
            for node in (_sequence(listed[1]) if listed is not None else [])
        }
        after = _set_keys(
            after,
            lambda root: _model_entry(root, model),
            MODEL_KEYS,
            _sources(content, body) if body is not None else {},
            f"model '{model}'",
        )
        for name in dict.fromkeys([*_column_names(after, model), *sent]):
            if name in sent:
                after = _add_column(after, model, name)
            after = _set_keys(
                after,
                _column_locator(model, name),
                COLUMN_KEYS,
                sent.get(name, {}),
                f"column '{model}.{name}'",
            )
    _verify(path, text, after, model, semantic=parsed, way=way)
    return after


def refuse_ignored_metrics(path: str, text: str, model: str) -> None:
    """Refuse metrics under a model that declares no semantic model: dbt parses
    that file and ignores them without a warning."""

    entry = _parsed_entry(yaml.safe_load(text), model)
    semantic = entry.get("semantic_model")
    if isinstance(semantic, dict):
        semantic = semantic.get("enabled", True)
    names = [f"'{m.get('name')}'" for m in _dicts(entry.get("metrics"))]
    if semantic is True or not names:
        return
    raise EditValidationError(
        f"{path}: this would leave metric {', '.join(names)} under model '{model}' "
        "with no semantic_model, and dbt ignores such metrics without a warning; "
        "send the semantic_model in this same payload, or a delete for each metric "
        "that names this `model`"
    )


def ignored_keys(text: str, model: str, metric: str | None) -> list[str]:
    """What ``model``'s entry already writes where dbt reads no semantic model:
    the metric of that name, or, with none named, the semantic keys."""

    entry = _parsed_entry(yaml.safe_load(text), model)
    if metric is not None:
        names = {m.get("name") for m in _dicts(entry.get("metrics"))}
        return [f"metric '{metric}'"] if metric in names else []
    part = _semantic_part(entry)
    columns = part.pop("columns")
    return [*part, *(f"column '{name}'" for name in columns)]


# --- text ---------------------------------------------------------------------


@contextmanager
def _refusals(path: str, way: str = _WHOLE_FILE) -> Iterator[None]:
    """A layout the shared YAML editors will not touch, named with its file and
    the ``way`` to make the edit."""

    try:
        yield
    except RewriteError as exc:
        raise EditValidationError(f"{path}: {exc}; {way}") from exc


def _entry(path: str, text: str, model: str) -> Any:
    """``model``'s entry, refused where an edit inside it could not be placed."""

    entry = _model_entry(_compose(text), model)
    if not isinstance(entry, yaml.MappingNode):
        raise RewriteError(f"it holds no entry for model '{model}'")
    if entry.flow_style:
        raise RewriteError(f"model '{model}' is written in flow style")
    if _child(entry, "versions") is not None:
        raise EditValidationError(
            f"{path}: model '{model}' has versions, and dbt ignores semantics "
            "written on a versioned model without a warning, so none is edited there"
        )
    columns = _child(entry, "columns")
    if columns is not None and columns[1].value and columns[1].flow_style:
        raise RewriteError(f"the columns of model '{model}' are written in flow style")
    return entry


def _metric_items(listed: Any) -> list[Any]:
    if not isinstance(listed, yaml.SequenceNode):
        raise RewriteError("`metrics:` under the model is not a list")
    if listed.flow_style:
        raise RewriteError("`metrics:` under the model is written in flow style")
    return listed.value


def _name_of(node: Any) -> Any:
    found = _child(node, "name")
    return None if found is None else _construct(found[1])


def _column_names(text: str, model: str) -> list[str]:
    listed = _child(_model_entry(_compose(text), model), "columns")
    names = [_name_of(node) for node in _sequence(listed[1])] if listed else []
    return [name for name in names if isinstance(name, str)]


def _add_column(text: str, model: str, name: str) -> str:
    if name in _column_names(text, model):
        return text
    entry = _model_entry(_compose(text), model)
    listed = _child(entry, "columns")
    if listed is not None and _sequence(listed[1]):
        return _append_item(text, listed[1], {"name": name})
    indent = " " * entry.value[0][0].start_mark.column
    return _open_list(
        text, entry, "columns", _render_item({"name": name}, f"{indent}  ")
    )


def _open_list(text: str, entry: Any, key: str, item: str) -> str:
    """``item`` as the first of a list the entry has no items in: under its key
    where that is written with nothing after it, or under a new one."""

    found = _child(entry, key)
    if found is not None and getattr(found[1], "value", None) == "":
        return _insert(text, after_node(text, found[1]), item)
    block = f"{' ' * entry.value[0][0].start_mark.column}{key}:\n{item}"
    if found is not None:
        return _replace_pair(text, found, block)
    return _insert(text, _end_of(text, entry), block)


def _append_item(text: str, listed: Any, value: dict[str, Any]) -> str:
    start, end = _item_span(text, listed.value[-1])
    line = text[start:end]
    item = _render_item(value, line[: len(line) - len(line.lstrip(" "))])
    return _insert(text, end, item)


def _sources(text: str, mapping: Any) -> _Sources:
    """Each key of a mapping with its value and its own lines, at column 0.

    The lines run from the end of the pair before, or the start of the body, so a
    comment above a key goes with it. A pair of a flow mapping is only its own text,
    and any further line
    of it is indented past the key, which is all YAML asks of one.
    """

    found: _Sources = {}
    at: int | None = None
    for key, value in mapping.value:
        stated = _construct(value)
        if mapping.flow_style:
            lines = text[key.start_mark.index : value.end_mark.index].splitlines()
            further = [f"  {ln.lstrip(' ')}" for ln in lines[1:]]
            found[key.value] = (stated, [*lines[:1], *further])
            continue
        column = key.start_mark.column
        line_start = key.start_mark.index - column
        start = at
        if start is None:
            # Above a list item's first key is the list's, not the item's.
            start = 0 if column == 0 else line_start
        at = after_node(text, value)
        lines = text[start:at].splitlines()
        if start == line_start:
            # A list item's first key shares its line with the dash.
            lines[0] = " " * column + lines[0][column:]
        found[key.value] = (
            stated,
            [ln[min(column, len(ln) - len(ln.lstrip(" "))) :] for ln in lines],
        )
    return found


def _set_keys(
    text: str, locate: Any, owned: tuple[str, ...], sent: _Sources, label: str
) -> str:
    """The located mapping with exactly the ``sent`` keys among those ``owned``,
    a new one written in the order it was sent."""

    for key in dict.fromkeys([*(k for k in sent if k in owned), *owned]):
        mapping = locate(_compose(text))
        found = _child(mapping, key)
        if key not in sent and found is None:
            continue
        if key in sent and found and _construct(found[1]) == sent[key][0]:
            continue
        if mapping.flow_style:
            raise RewriteError(f"{label} is written in flow style")
        indent = " " * mapping.value[0][0].start_mark.column
        lines = sent[key][1] if key in sent else []
        block = "".join(f"{indent}{ln}\n" if ln.strip() else "\n" for ln in lines)
        if found is not None:
            # A comment sent above the key stands in for the one there; with none
            # sent, the file's own stays.
            commented = bool(lines) and lines[0].lstrip().startswith("#")
            text = _replace_pair(text, found, block, comments=commented)
            continue
        # Above `columns:`, where an entry's own settings read, or at its end.
        at = _end_of(text, mapping)
        columns = _child(mapping, "columns")
        if columns is not None:
            line = text.rfind("\n", 0, columns[0].start_mark.index) + 1
            if not text[line : columns[0].start_mark.index].strip():
                at = with_leading_comments(text, line)
        text = _insert(text, at, block)
    return text


def _own_lines(text: str, start: int, last: Any, indent: int) -> tuple[int, int]:
    """The lines from ``start`` to the end of ``last``, and the comments below it
    that are indented deeper than ``indent``.

    Counted from the last value, not from the first line: a comment may sit at any
    indent, and one left of what it is in would read as its end.
    """

    end = after_node(text, last)
    line = text.rfind("\n", 0, end - 1) + 1
    below = before_trailing_blanks(text, block_end(text, line, indent))
    return text.rfind("\n", 0, start) + 1, max(end, below)


def _item_span(text: str, node: Any) -> tuple[int, int]:
    """A list item's own lines, from its dash."""

    start = node.start_mark.index
    return _own_lines(
        text, start, node, indent_of(text, text.rfind("\n", 0, start) + 1)
    )


def _pair(text: str, pair: tuple[Any, Any]) -> tuple[int, int]:
    """A key's own lines."""

    key, value = pair
    return _own_lines(text, key.start_mark.index, value, key.start_mark.column)


def _end_of(text: str, mapping: Any) -> int:
    return _pair(text, mapping.value[-1])[1]


def _replace_pair(
    text: str, pair: tuple[Any, Any], block: str, *, comments: bool = False
) -> str:
    start, end = _pair(text, pair)
    if text[start : pair[0].start_mark.index].strip():
        raise RewriteError(f"'{pair[0].value}' shares its line with the entry's dash")
    if comments:
        start = with_leading_comments(text, start)
    return splice(text, [(start, end, block)])


def _insert(text: str, at: int, block: str) -> str:
    prefix = "" if at == 0 or text[at - 1] == "\n" else "\n"
    return splice(text, [(at, at, prefix + block)])


# --- reading it back ------------------------------------------------------------


def _dicts(value: Any) -> list[dict[str, Any]]:
    listed = value if isinstance(value, list) else []
    return [item for item in listed if isinstance(item, dict)]


def _parsed_entry(document: Any, model: str) -> dict[str, Any]:
    models = document.get("models") if isinstance(document, dict) else None
    return next((e for e in _dicts(models) if e.get("name") == model), {})


def _semantic_part(entry: dict[str, Any]) -> dict[str, Any]:
    """What an entry, or a body sent for one, states of the semantic model."""

    columns = {
        column.get("name"): {k: column[k] for k in COLUMN_KEYS if k in column}
        for column in _dicts(entry.get("columns"))
    }
    return {
        **{key: entry[key] for key in MODEL_KEYS if key in entry},
        "columns": {name: keys for name, keys in columns.items() if keys},
    }


def _without_metric(document: Any, model: str, name: str) -> Any:
    rest = copy.deepcopy(document)
    entry = _parsed_entry(rest, model)
    kept = [m for m in _dicts(entry.pop("metrics", None)) if m.get("name") != name]
    entry["metrics"] = kept
    return rest


def _without_semantics(document: Any, model: str, added: set[str]) -> Any:
    """``added`` names the columns the edit gave an entry, which would otherwise
    be left behind as a bare name."""

    rest = copy.deepcopy(document)
    entry = _parsed_entry(rest, model)
    for key in MODEL_KEYS:
        entry.pop(key, None)
    columns = _dicts(entry.pop("columns", None))
    for column in columns:
        for key in COLUMN_KEYS:
            column.pop(key, None)
    entry["columns"] = [
        c for c in columns if not (c.keys() == {"name"} and c["name"] in added)
    ]
    return rest


def _loaded(path: str, before: str, after: str, way: str) -> tuple[Any, Any]:
    try:
        return yaml.safe_load(before), yaml.safe_load(after)
    except yaml.YAMLError as exc:
        raise EditValidationError(
            f"{path}: writing this definition produced invalid YAML ({exc}); {way}"
        ) from exc


def _has_doubled_key(text: str, model: str) -> bool:
    """Whether the entry, a column or a metric of it writes one key twice. YAML's
    parse keeps the last and says nothing, so the comparison cannot see it."""

    entry = _model_entry(_compose(text), model)
    nodes = [entry]
    for key in ("columns", "metrics"):
        listed = _child(entry, key)
        nodes += _sequence(listed[1]) if listed is not None else []
    for node in nodes:
        if isinstance(node, yaml.MappingNode):
            keys = [key.value for key, _value in node.value]
            if len(keys) != len(set(keys)):
                return True
    return False


def _verify(
    path: str,
    before: str,
    after: str,
    model: str,
    *,
    metric: str | None = None,
    wanted: list[dict[str, Any]] | None = None,
    semantic: dict[str, Any] | None = None,
    way: str = _WHOLE_FILE,
) -> None:
    """What landed is what was sent, and nothing else in the document moved."""

    old, new = _loaded(path, before, after, way)
    entry = _parsed_entry(new, model)
    if metric is not None:
        landed = [m for m in _dicts(entry.get("metrics")) if m.get("name") == metric]
        clean = landed == wanted and (
            _without_metric(old, model, metric) == _without_metric(new, model, metric)
        )
    else:
        body = semantic or {}
        had = {c.get("name") for c in _dicts(_parsed_entry(old, model).get("columns"))}
        added = {c["name"] for c in _dicts(body.get("columns"))} - had
        clean = _semantic_part(entry) == _semantic_part(body) and (
            _without_semantics(old, model, added)
            == _without_semantics(new, model, added)
        )
    if not clean or _has_doubled_key(after, model):
        raise EditValidationError(
            f"{path}: this definition did not write cleanly into model '{model}'; {way}"
        )
