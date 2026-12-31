"""The declaration a recognized raw log stands for, written into its source (#2114).

``explore`` knows such a log by its column names and reads its contract from the ledger
beside it (:mod:`..recognized_log`). The scaffold writes that contract as
``config.meta.dex.raw_log`` on the source table, with the ledger's ``runs`` as a source
of its own, so the project states it from then on and the staging recipes read it as
they read any declaration.

An entry the project already has for the table is extended where it stands, by YAML
marks and never by writing the file again. What comes out is parsed and compared with
what went in: anything but the one added key, and nothing is written.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import yaml

from ..cache import Dataset, DexCache
from ..dbt_project import DbtProjectView
from ..raw_log import FIELD, _entries
from ..recognized_log import UNREAD, RecognizedLog, is_log
from ..yaml_items import dump_items, element_node
from ..yaml_spans import after_node, uses_anchors_or_aliases
from .plans import EditKind, PlanEdit

__all__ = ["Declared", "declare_logs", "insert_declaration", "recognized"]


def recognized(dataset: Dataset, cache: DexCache) -> RecognizedLog | None:
    """What the cache holds of ``dataset`` as a recognized log, ``None`` for a table
    that is not one. A log whose contract no run has read in full is refused, since
    one command reads it."""

    from .scaffold import ScaffoldPrerequisiteError

    if dataset.object_type != "table" or not is_log(c.name for c in dataset.columns):
        return None
    held = next(
        (log for log in cache.recognized_logs if log.identifier == dataset.identifier),
        None,
    )
    if held is None or held.reason_code in UNREAD or held.values_withheld:
        raise ScaffoldPrerequisiteError(
            f"{dataset.identifier} is a raw log by its column names, and the ledger "
            "that says how to read it has not been read in full. Run `explore profile "
            f"{dataset.identifier}` first, and confirm the read it offers where the "
            "warehouse bills; or declare the table a raw log in its source"
        )
    return held


@dataclass
class Declared:
    """The sources files as the declarations leave them."""

    edits: list[PlanEdit] = field(default_factory=list)
    #: By table identifier, the file its declaration went into.
    paths: dict[str, str] = field(default_factory=dict)


def declare_logs(
    logs: Sequence[RecognizedLog],
    view: DbtProjectView,
    authored: Sequence[PlanEdit],
    connector: str | None,
) -> Declared:
    """The edits that declare ``logs``, over the project as ``authored`` leaves it."""

    from ..dbt_project import definitions, yaml_source_relations
    from ..explore.landed_logs import names
    from ..maintain.raw_logs import resolve
    from . import declarations as declarations_mod
    from .scaffold import (
        _SOURCES_FILE,
        SourcesFileError,
        _merge_sources,
        _source_location,
        _table_name,
    )

    if not logs:
        return Declared()
    before = declarations_mod.post_change_files(view, list(authored))
    files = dict(before)
    rendered = definitions(view.root, view.root).source_relations

    def documents() -> dict[str, dict[str, Any]]:
        out = {}
        for path in sorted(files):
            if path.endswith((".yml", ".yaml")):
                try:
                    parsed = yaml.safe_load(files[path])
                except yaml.YAMLError:
                    continue
                if isinstance(parsed, dict):
                    out[path] = parsed
        return out

    def entry(identifier: str) -> tuple[str, str, str]:
        """The file, source and table that name ``identifier``, added to the shared
        sources file where the project has none."""

        exact, near, elsewhere, unrendered = [], [], [], []
        for path, parsed in documents().items():
            written = yaml_source_relations([parsed])
            for source, table in _tables(parsed):
                # A schema dbt has to render is known from the manifest alone.
                label = f"{source}.{table}"
                relation = rendered.get(label) or written.get(label)
                if relation is None:
                    if table.lower() == _table_name(identifier).lower():
                        unrendered.append(label)
                    continue
                if resolve(relation, [identifier]) != identifier:
                    continue
                if relation.lower() == identifier.lower():
                    exact.append((path, source, table))
                elif names(relation, identifier):
                    near.append((path, source, table))
                else:
                    elsewhere.append((path, source, table))
        # The relation itself, then one that names no database, then the same schema
        # and table under another: a manifest parsed for another target spells that.
        for found in (exact, near):
            if found:
                return found[0]
        if len(elsewhere) == 1:
            return elsewhere[0]
        if unrendered:
            raise SourcesFileError(
                f"{', '.join(unrendered)} may already be {identifier}: its schema is "
                "only known once dbt renders it, and a second entry could declare "
                "one table twice. Parse the project (`dbt parse`) once it has a "
                "model, or write the schema as text, then scaffold again"
            )
        name, database, schema = _source_location(identifier, connector)
        table = _table_name(identifier)
        files[_SOURCES_FILE] = _merge_sources(
            files.get(_SOURCES_FILE), {name: {table}}, {name: (database, schema)}
        )
        return _SOURCES_FILE, name, table

    out = Declared()
    for log in logs:
        if log.loads_relation is None:  # pragma: no cover - a known contract has one
            continue
        path, source, table = entry(log.identifier)
        _ledger_path, ledger, runs = entry(log.loads_relation)
        stated = log.declaration(ledger, runs)
        changed = insert_declaration(files[path], source, table, stated)
        if changed is None:
            block = dump_items({"config": {"meta": {"dex": {FIELD: stated}}}}, 2)
            raise SourcesFileError(
                f"{path} declares {source}.{table} in a shape that cannot be extended "
                "in place (flow style, an anchor, or an empty meta). Add this under "
                f"the table, then scaffold again:\n{block}"
            )
        files[path] = changed
        out.paths[log.identifier] = path
    given = {edit.path for edit in authored}
    for path in sorted(files):
        if files[path] == before.get(path):
            continue
        if path in given:
            raise SourcesFileError(
                f"this plan writes {path} itself, beside a scaffold that adds a raw "
                "log declaration to it; plan the file first"
            )
        out.edits.append(
            PlanEdit(path=path, kind=EditKind.SCHEMA_YML, new_content=files[path])
        )
    return out


def _tables(parsed: Mapping[str, Any]) -> Iterator[tuple[str, str]]:
    """Every source and table one YAML document names."""

    for source in _entries(parsed, "sources"):
        for table in _entries(source, "tables"):
            names = source.get("name"), table.get("name")
            if isinstance(names[0], str) and isinstance(names[1], str):
                yield names[0], names[1]


def _fields(node: yaml.Node | None) -> dict[str, yaml.Node]:
    if not isinstance(node, yaml.MappingNode):
        return {}
    return {key.value: value for key, value in node.value}


def insert_declaration(
    text: str, source: str, table: str, stated: Mapping[str, Any]
) -> str | None:
    """``text`` with ``stated`` as the table's ``raw_log``, every other byte kept, or
    ``None`` where that cannot be promised."""

    try:
        root = yaml.compose(text)
        if root is None or uses_anchors_or_aliases(text):
            return None
        original = yaml.safe_load(text)
    except yaml.YAMLError:
        return None
    found = element_node(root, source, "sources")
    item = element_node(found, table, "tables") if found is not None else None
    if item is None:
        return None

    # Where `meta.dex` is read from: `config.meta` over `meta`, one key at a time, so
    # a second `dex` would hide the first.
    top = _fields(item)
    metas = [
        (("config", "meta"), _fields(top.get("config")).get("meta")),
        (("meta",), top.get("meta")),
    ]
    present = [(path, node) for path, node in metas if node is not None]
    holding = [(path, node) for path, node in present if "dex" in _fields(node)]
    base: yaml.Node
    if holding:
        path, node = holding[0]
        where, base = (*path, "dex"), _fields(node)["dex"]
        rest: tuple[str, ...] = (FIELD,)
    elif present:
        where, base = present[0]
        rest = ("dex", FIELD)
    elif "config" in top:
        where, base, rest = ("config",), top["config"], ("meta", "dex", FIELD)
    else:
        where, base, rest = (), item, ("config", "meta", "dex", FIELD)
    if not isinstance(base, yaml.MappingNode) or base.flow_style or not base.value:
        return None

    added: Any = dict(stated)
    for key in reversed(rest):
        added = {key: added}
    end = after_node(text, base)
    head = text[:end]
    if not head.endswith("\n"):
        head += "\n"
    column = base.value[0][0].start_mark.column
    changed = head + dump_items(added, column) + text[end:]

    expected = copy.deepcopy(original)
    for entry in expected["sources"]:
        if entry.get("name") != source:
            continue
        for target in entry["tables"]:
            if target.get("name") == table:
                for key in where:
                    target = target[key]
                target.update(added)
    try:
        return changed if yaml.safe_load(changed) == expected else None
    except yaml.YAMLError:
        return None
