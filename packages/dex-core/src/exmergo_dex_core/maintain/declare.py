"""Editing the declaration a project format placed, without reprinting it.

The file reconcile writes here is one a person wrote and nothing regenerates.
Every edit is therefore a splice into the original bytes at offsets a reader
computed, the same way `transform/rewrite.py` states it: re-serialising the file
would reflow it and drop the comments, and the diff would stop showing what
changed. A whole-file regeneration is available only where dex authored the file
in the first place, which is the dbt scaffold and nowhere else.

One edit per path is the other half. A table can carry schema drift and a lost
unique key at once, and both land in the same declaration. Two edits on one path
pin the same content hash, so the second overwrites the first and the reviewer's
diff describes a file that never existed. Everything that wants to change a file
stages into one accumulator here, which folds it into a single edit and drops it
when it changed nothing.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath

import yaml  # type: ignore[import-untyped]

from ..adapters.project import PlacingProject
from ..cache import ColumnProfile
from ..dbt_project import (
    DbtProjectView,
    model_file,
    node_name,
    path_family,
    yaml_documents,
)
from ..errors import RequestError
from ..guards.pii_meta import CONTAINS_PII, entry_meta, says_pii, stamp_lines
from ..transform.plans import EditKind, PlanEdit
from ..transform.rewrite import (
    RewriteError,
    before_trailing_blanks,
    column_anchor,
    column_tests,
    column_tests_span,
    prevailing_test_key,
    removal_start,
    splice,
    yaml_blocks,
)
from ..yaml_spans import uses_anchors_or_aliases

#: Structures a span splice cannot be trusted through. Tabs make indentation
#: ambiguous, and a second document makes "which one" unanswerable. An anchor or
#: alias, which expands somewhere the offsets do not describe, is read from the
#: parse instead (:func:`uses_anchors_or_aliases`): as text, `*active*` in a
#: description looks like one.
_UNSPANNABLE = (
    (
        re.compile(r"^\t| \t", re.MULTILINE),
        "indents with tabs, which YAML does not use for structure",
    ),
    (
        re.compile(r"^---\s*$.*^---\s*$", re.MULTILINE | re.DOTALL),
        "holds more than one YAML document",
    ),
)


@dataclass(frozen=True)
class Placed:
    """A declaration dex resolved, and the model inside it this table is."""

    path: str
    model: str
    #: The finding is about this model's own relation, not a source it stages.
    built: bool = False


@dataclass(frozen=True)
class Declined:
    """Why a table's declaration cannot be edited, as one clause a caller
    composes its own sentence around."""

    path: str | None
    reason: str


@dataclass(frozen=True)
class Covered:
    """The declaration already says what the drift asks of it.

    Distinct from a refusal: nothing stops the edit, there is just no edit to
    make. A drift the project has already absorbed (an applied plan that added
    the column, a hand edit that removed it) arrives here, and a caller reading a
    refusal into it would tell the reader dex could not do something it never
    needed to.
    """

    reason: str


@dataclass
class _Staged:
    """One path's pending change: a whole replacement, spans, or both."""

    whole: str | None = None
    spans: list[tuple[int, int, str]] = field(default_factory=list)
    kind: EditKind = EditKind.SCHEMA_YML
    dropped: set[str] = field(default_factory=set)
    columns: dict[str, list[str]] = field(default_factory=dict)
    tests: dict[tuple[str, str], list[str]] = field(default_factory=dict)


def _joined(spans: list[tuple[int, int, str]]) -> list[tuple[int, int, str]]:
    """``spans`` with removals that overlap made one.

    Two neighbours dropped from a one-line list can both claim the comma between
    them. Two that start at one place are the same entry twice, left for
    ``splice`` to refuse.
    """

    out: list[tuple[int, int, str]] = []
    for start, end, text in sorted(spans, key=lambda span: span[:2]):
        if out and not text and out[-1][0] < start < out[-1][1]:
            out[-1] = (out[-1][0], max(end, out[-1][1]), "")
        else:
            out.append((start, end, text))
    return out


#: A ``config(alias=...)`` call in a model's SQL. It is a text match, so an
#: ``alias =`` elsewhere in the SQL counts too, which only makes the lookup
#: decline; a compiled manifest would settle it exactly.
_SQL_ALIAS = re.compile(r"""\balias\s*=\s*["']([^"']+)["']""")


def _declared_aliases(view: DbtProjectView) -> list[tuple[str, str]]:
    """``(model, alias)`` for every alias a model's SQL or YAML ``config`` sets.

    An alias set in ``dbt_project.yml`` or by a ``generate_alias_name`` macro is
    not read here.
    """

    aliases = [
        (node_name(path), match.group(1))
        for path, source in view.files.items()
        if path.endswith(".sql") and (match := _SQL_ALIAS.search(source.content))
    ]
    for parsed, _path in yaml_documents(view):
        for entry in parsed.get("models") or []:
            config = entry.get("config") if isinstance(entry, dict) else None
            if isinstance(config, dict) and isinstance(config.get("alias"), str):
                aliases.append((str(entry.get("name")), config["alias"]))
    return aliases


class DeclarationEdits:
    """Accumulates every change reconcile wants to make, one edit per path.

    Holds the view and the placement rather than taking them per call: the staged
    spans, the columns being dropped and the warnings all have to survive across
    the schema pass and the grain pass, and it is that shared state which makes
    the two unable to collide.
    """

    def __init__(
        self, view: DbtProjectView | None, placement: PlacingProject | None
    ) -> None:
        self._view = view
        self._placement = placement
        self._staged: dict[str, _Staged] = {}
        self.warnings: list[str] = []
        #: Files whose staged change could not be written, as `edits` last found.
        self.refused: set[str] = set()

    # --- resolution ----------------------------------------------------------

    def resolve(self, table: str) -> Placed | Declined:
        """The declaration for ``table``, or the one reason there is not one.

        A relation the project builds is that model, declared wherever its YAML
        is. Otherwise the model is named after the file the format chose rather
        than after dbt's `stg_` convention: the format already answered "where
        does this table's declaration live", and this reads that answer instead
        of asserting a spelling over it. A file packing several models finds no
        entry and is declined, which is a refusal to guess rather than a wrong
        write.
        """

        # A relation the project builds is that model wherever it lives: a mart is
        # not `stg_<mart>` (#1274). Its declaration is whichever file declares it.
        model = self._built_model(table)
        built = model is not None
        path: str | None = None
        if model is None:
            path = self._placed(EditKind.SCHEMA_YML, table)
            if path is None:
                return Declined(
                    None,
                    "this project format has nowhere for a declaration of "
                    f"'{table}' to land",
                )
            # The model's own file names it. The YAML's name only does when the
            # format keeps one file per model, and a shared `_staging.yml` would
            # otherwise name every model in it after the file.
            model = PurePosixPath(self._placed(EditKind.MODEL_SQL, table) or path).stem
        # Checked before the placed file is trusted: a format that places by
        # content answers with the first file declaring the model, so a second
        # declaration would otherwise go unseen and one of the two be edited.
        elsewhere = self.declared_in(model)
        if len(elsewhere) > 1:
            return Declined(
                path,
                f"'{model}' is declared in more than one file "
                f"({', '.join(elsewhere)}), which dbt refuses at parse",
            )
        content = self.content_for(path) if path is not None else None
        if path is None or content is None:
            # The placed file is the convention, not a fact about this project: a
            # model documented in a shared `models/schema.yml` has no
            # `stg_<table>.yml`, and writing one beside it is a second patch for
            # the same model, which dbt refuses at parse.
            if not elsewhere:
                return Declined(
                    path,
                    f"{path} is not among the files this project format's view "
                    f"returned, and no other file declares '{model}'"
                    if path is not None
                    else f"no YAML file declares the model '{model}'",
                )
            path = elsewhere[0]
            content = self.content_for(path) or ""
        for pattern, complaint in _UNSPANNABLE:
            if pattern.search(content):
                return Declined(path, f"{path} {complaint}")
        try:
            if uses_anchors_or_aliases(content):
                return Declined(
                    path,
                    f"{path} uses YAML anchors or aliases, whose expansion dex "
                    "does not track",
                )
            parsed = yaml.safe_load(content)
        except yaml.YAMLError:
            return Declined(path, f"{path} did not parse as YAML")
        if not isinstance(parsed, dict):
            return Declined(path, f"{path} did not parse as YAML")
        named = [
            entry
            for entry in parsed.get("models") or []
            if isinstance(entry, dict) and entry.get("name") == model
        ]
        if len(named) != 1:
            return Declined(path, f"{path} declares no model named '{model}'")
        return Placed(path, model, built)

    def built_path(self, table: str) -> str | None:
        """The file of the model the project builds as ``table``, or ``None``."""

        model = self._built_model(table)
        if model is None or self._view is None:
            return None
        try:
            return model_file(self._view, model)
        except RequestError:
            return None

    def _built_model(self, table: str) -> str | None:
        """The model the project builds as ``table``, or ``None``.

        dbt names a model's relation after its ``.sql`` file, so this reads the
        project's own answer instead of asserting dbt's `stg_` spelling over it.
        ``None`` when no model file has that name (or the view is not a dbt
        project's), and when a declared source table is that relation too (its
        ``identifier``, else its ``name``): a bare name cannot say which of the
        two the finding is about, and the staging convention is what a source's
        drift resolves to. ``None`` too when an ``alias`` is in play (the match
        sets one, or another model's alias is this name): which model an alias
        builds as is the compiled manifest's to say, and guessing would put the
        test on the wrong model.
        """

        if not isinstance(self._view, DbtProjectView):
            return None
        wanted = table.casefold()
        root = Path(self._view.root)
        # model_file's lookup, matched the way the warehouse spells the relation
        found = {
            node_name(path)
            for path in self._view.files
            if path.endswith(".sql")
            and node_name(path).casefold() == wanted
            and path_family(root, path, self._view) == "model"
        }
        if len(found) != 1:
            return None
        for parsed, _path in yaml_documents(self._view):
            for source in parsed.get("sources") or []:
                if not isinstance(source, dict):
                    continue
                for entry in source.get("tables") or []:
                    if (
                        isinstance(entry, dict)
                        and (
                            str(entry.get("identifier") or entry.get("name") or "")
                        ).casefold()
                        == wanted
                    ):
                        return None
        model = found.pop()
        if any(
            owner == model or alias.casefold() == wanted
            for owner, alias in _declared_aliases(self._view)
        ):
            return None
        return model

    def declared_in(self, model: str) -> list[str]:
        """Every YAML file in the view with a ``models:`` entry named ``model``."""

        if self._view is None:
            return []
        found = []
        for path, source in sorted(self._view.files.items()):
            if not path.endswith((".yml", ".yaml")):
                continue
            try:
                parsed = yaml.safe_load(source.content)
            except yaml.YAMLError:
                continue
            if not isinstance(parsed, dict):
                continue
            if any(
                isinstance(entry, dict) and entry.get("name") == model
                for entry in parsed.get("models") or []
            ):
                found.append(path)
        return found

    def _placed(self, kind: EditKind, table: str) -> str | None:
        if self._placement is None:
            suffix = {EditKind.MODEL_SQL: "sql", EditKind.SCHEMA_YML: "yml"}.get(kind)
            return None if suffix is None else f"models/staging/stg_{table}.{suffix}"
        return self._placement.edit_path(kind, table)

    def content_for(self, path: str) -> str | None:
        """What this path will hold, which is what a span must be measured against.

        A whole-file contributor may already have replaced it, and a span computed
        against the file on disk would then land at an offset in a document that is
        not being written.
        """

        staged = self._staged.get(path)
        if staged is not None and staged.whole is not None:
            return staged.whole
        if self._view is None or path not in self._view.files:
            return None
        return self._view.files[path].content

    # --- staging -------------------------------------------------------------

    def stage_whole(self, path: str, kind: EditKind, content: str) -> None:
        """Replace a path wholesale, for the one case dex authored the file."""

        entry = self._staged.setdefault(path, _Staged())
        entry.whole = content
        entry.kind = kind

    def stage_sql(self, path: str, content: str) -> None:
        """Stage a model's spliced SQL, which the splice already verified.

        Each column's splice is computed against :meth:`content_for`, so several
        of them on one model compose into the one edit this path gets.
        """

        self.stage_whole(path, EditKind.MODEL_SQL, content)

    def dropping(self, path: str, column: str) -> bool:
        """Whether this run is removing ``column`` from ``path``."""

        staged = self._staged.get(path)
        return staged is not None and column.lower() in staged.dropped

    def add_column(
        self, placed: Placed, profile: ColumnProfile
    ) -> str | Covered | None:
        """Declare a column that appeared upstream. A reason back, or ``None``.

        Mirrors what the scaffold writes for one column and nothing further. A
        `column_added` finding carries the type and no nullability, so the profile
        behind it is nullable by default and neither format proposes a test for it,
        `unique` least of all: one profile's distinct count is not a grain.

        :class:`Covered` when the model already declares the column.
        """

        content = self.content_for(placed.path)
        if content is None:
            return f"{placed.path} is no longer readable"
        # Case-blind, because a warehouse folds identifiers and a person need not:
        # Snowflake reports `CHECKSUM` for the `checksum` a schema.yml declares.
        declared = {name.lower() for name in self._declared(content, placed.model)}
        if profile.name.lower() in declared:
            return Covered(f"{placed.path} already declares '{profile.name}'")
        anchored = column_anchor(content, placed.model)
        if anchored is None:
            return (
                f"{placed.path} declares no columns for '{placed.model}', so there "
                "is no contract to keep current and dex will not invent one"
            )
        at, indent = anchored
        lines = [f"{indent}- name: {profile.name}\n"]
        if profile.pii is not None:
            # The flag propagates, never an example value: PII is flagged, not
            # surfaced, and the category is what a reviewer acts on.
            lines += [
                f"{line}\n"
                for line in stamp_lines(f"{indent}  ", profile.pii.category.value)
            ]
            self._warn_model_meta(placed, profile.name, content)
        entry = self._staged.setdefault(placed.path, _Staged())
        chunk = "".join(lines)
        # Multiple added columns land at the exact same anchor offset; coalesce
        # them in insertion order because `splice()` applies equal-offset spans
        # LIFO, which would otherwise reverse the YAML list relative to SQL.
        for idx, (start, end, text) in enumerate(entry.spans):
            if start == at and end == at:
                entry.spans[idx] = (at, at, text + chunk)
                break
        else:
            entry.spans.append((at, at, chunk))
        entry.columns.setdefault(placed.model, self._declared(content, placed.model))
        entry.columns[placed.model].append(profile.name)
        return None

    def drop_column(self, placed: Placed, column: str) -> str | Covered | None:
        """Undeclare a column that is gone from the warehouse.

        :class:`Covered` when the model no longer declares it.
        """

        content = self.content_for(placed.path)
        if content is None:
            return f"{placed.path} is no longer readable"
        block = next(
            (
                b
                for b in yaml_blocks(content)
                if b.form == "yaml_column"
                and b.owner == placed.model
                and (b.name or "").lower() == column.lower()
            ),
            None,
        )
        if block is None:
            return Covered(
                f"{placed.path} declares no column '{column}' under '{placed.model}'"
            )
        declared = self._declared(content, placed.model)
        column = block.name or column
        if declared == [column]:
            return (
                f"removing '{column}' would leave '{placed.model}' in "
                f"{placed.path} declaring no columns at all"
            )
        entry = self._staged.setdefault(placed.path, _Staged())
        entry.spans.append(
            (
                removal_start(content, block),
                before_trailing_blanks(content, block.span[1]),
                "",
            )
        )
        entry.dropped.add(column.lower())
        entry.columns.setdefault(placed.model, list(declared))
        if column in entry.columns[placed.model]:
            entry.columns[placed.model].remove(column)
        return None

    def want_tests(
        self,
        placed: Placed,
        column: str,
        *,
        add: tuple[str, ...] = (),
        remove: tuple[str, ...] = (),
    ) -> str | Covered | None:
        """Accumulate what ``column``'s test list should end up saying.

        Every contributor mutates one wanted list rather than computing its own
        span, which is what makes a nullability edit and a `unique` test on the
        same column unable to overlap: one span is computed for the list, once,
        when the edits are folded.

        :class:`Covered` when the list already says it and nothing is staged on it.
        """

        content = self.content_for(placed.path)
        if content is None:
            return f"{placed.path} is no longer readable"
        if self.dropping(placed.path, column):
            return (
                f"'{column}' is being removed from {placed.path} by schema drift, "
                "so no test was proposed on it"
            )
        current = column_tests(content, placed.model, column)
        if current is None:
            return (
                f"{placed.path} declares no column '{column}' under a model named "
                f"'{placed.model}'"
            )
        staged = self._staged.get(placed.path)
        if (
            (staged is None or (placed.model, column) not in staged.tests)
            and all(name in current.values for name in add)
            and not any(name in current.values for name in remove)
        ):
            return Covered(f"{placed.path} already declares this for '{column}'")
        entry = self._staged.setdefault(placed.path, _Staged())
        wanted = entry.tests.setdefault((placed.model, column), list(current.values))
        for name in add:
            if name not in wanted:
                wanted.append(name)
        for name in remove:
            if name in wanted:
                wanted.remove(name)
        return None

    # --- folding -------------------------------------------------------------

    def edits(self) -> list[PlanEdit]:
        """Every staged change as one edit per path, no-ops dropped.

        The test spans are computed here rather than when they were asked for,
        because a list two callers touched has one final shape and therefore one
        span. A result that does not re-parse into what was intended is dropped
        with a warning instead of being offered as a plausible diff.
        """

        built: list[PlanEdit] = []
        self.refused.clear()
        for path, staged in sorted(self._staged.items()):
            base = staged.whole
            if base is None:
                base = self.content_for(path)
            if base is None:
                continue
            spans = _joined(staged.spans)
            try:
                spans.extend(self._test_spans(base, staged))
                content = splice(base, spans) if spans else base
            except RewriteError as exc:
                self.warnings.append(
                    f"dex could not rewrite {path} predictably ({exc}), so nothing "
                    "was proposed for that file; make the change by hand or with "
                    "`transform plan`"
                )
                self.refused.add(path)
                continue
            # Only a splice needs proving. A whole-file replacement is content dex
            # generated for a file dex owns, and it is not YAML in the first place
            # when the file is a model's SQL.
            detail = self._disagreement(base, content, staged) if spans else None
            if detail is not None:
                self.warnings.append(
                    f"dex rewrote {path} and the result did not say what the edit "
                    f"intended ({detail}), so nothing was proposed for that file; "
                    "make the change by hand or with `transform plan`"
                )
                self.refused.add(path)
                continue
            original = (
                self._view.files[path].content
                if (self._view and self._original(path))
                else None
            )
            if original is not None and content == original:
                continue
            built.append(PlanEdit(path=path, kind=staged.kind, new_content=content))
        return built

    # --- helpers -------------------------------------------------------------

    def _test_spans(self, base: str, staged: _Staged) -> list[tuple[int, int, str]]:
        key = prevailing_test_key(base)
        spans = []
        for (model, column), wanted in sorted(staged.tests.items()):
            current = column_tests(base, model, column)
            if current is None:
                continue
            span = column_tests_span(base, current, wanted, key=key)
            if span is not None:
                spans.append(span)
        return spans

    def _original(self, path: str) -> bool:
        return self._view is not None and path in self._view.files

    def _declared(self, content: str, model: str) -> list[str]:
        return [
            block.name
            for block in yaml_blocks(content)
            if block.form == "yaml_column" and block.owner == model
        ]

    def _warn_model_meta(self, placed: Placed, column: str, content: str) -> None:
        parsed = yaml.safe_load(content)
        entry = next(
            (
                m
                for m in (parsed or {}).get("models") or []
                if isinstance(m, dict) and m.get("name") == placed.model
            ),
            {},
        )
        # Both locations, config.meta winning: a project scaffolded by an older
        # dex carries the stamp at the top level, and one a human brought up to
        # date carries it under config.
        if says_pii(entry_meta(entry)):
            return
        self.warnings.append(
            f"'{column}' is flagged as possible PII, so its new entry in "
            f"{placed.path} carries {CONTAINS_PII}; dex did not add a model-level "
            f"config.meta block to '{placed.model}', so add {CONTAINS_PII} under "
            "its config.meta yourself if this format's readers expect it"
        )

    def _disagreement(self, base: str, content: str, staged: _Staged) -> str | None:
        """What the spliced result says that the edit did not intend."""

        try:
            parsed = yaml.safe_load(content)
        except yaml.YAMLError as exc:
            return f"it no longer parses as YAML: {exc.__class__.__name__}"
        if not isinstance(parsed, dict):
            return "it no longer parses as a YAML mapping"
        entries = {}
        for entry in parsed.get("models") or []:
            if not isinstance(entry, dict) or "name" not in entry:
                continue
            if entry["name"] in entries:
                return f"'{entry['name']}' now appears more than once"
            entries[entry["name"]] = entry
        for model, columns in staged.columns.items():
            entry = entries.get(model)
            if entry is None:
                return f"'{model}' is no longer declared"
            found = [
                c.get("name") for c in entry.get("columns") or [] if isinstance(c, dict)
            ]
            if found != columns:
                return f"'{model}' declares {found} rather than {columns}"
        for (model, column), wanted in staged.tests.items():
            entry = entries.get(model, {})
            found_col = next(
                (
                    c
                    for c in entry.get("columns") or []
                    if isinstance(c, dict) and c.get("name") == column
                ),
                None,
            )
            if found_col is None:
                return f"'{model}.{column}' is no longer declared"
            listed = [
                t if isinstance(t, str) else next(iter(t), "")
                for t in (found_col.get("tests") or found_col.get("data_tests") or [])
            ]
            if listed != wanted:
                return f"'{model}.{column}' tests are {listed} rather than {wanted}"
        untouched = set(self._untouched(base)) - set(staged.columns)
        for model in untouched:
            if model not in entries:
                return f"'{model}' was not being edited and is no longer declared"
        return None

    def _untouched(self, base: str) -> list[str]:
        try:
            parsed = yaml.safe_load(base)
        except yaml.YAMLError:
            return []
        if not isinstance(parsed, dict):
            return []
        return [
            entry["name"]
            for entry in parsed.get("models") or []
            if isinstance(entry, dict) and "name" in entry
        ]
