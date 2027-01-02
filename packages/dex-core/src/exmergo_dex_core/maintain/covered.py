"""Schema drift the project already reflects, and what made it so (#729).

A drift finding compares the warehouse with a baseline, so it stays in the report
after the project has caught up with it, until the next `maintain snapshot`. This
module answers the two questions reconcile then has: does the project's current
content already carry the finding, and did an applied plan put it there.

Both are answered from content, by one reader (:func:`reflects`). A plan is named
only where the content it wrote reflects the finding and the file it replaced did
not. A plan that merely touched the file, a hand edit and a `select *` that carried
the column all along are none of them credited.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import sqlglot
from pydantic import BaseModel, Field
from sqlglot import exp

from ..dbt_project import (
    DbtProjectView,
    jinja_calls,
    node_name,
    path_family,
    yaml_documents,
)
from ..edits import EditOp
from ..references import JINJA_PLACEHOLDER, blank_jinja
from ..transform.rewrite import (
    RewriteError,
    SqlRewrite,
    column_tests,
    output_columns,
    project_column_in_sql,
    unproject_column_in_sql,
    yaml_blocks,
)
from .drift import DriftFinding

if TYPE_CHECKING:
    from ..transform.plans import TransformPlan


class CoveredFinding(BaseModel):
    """One drift finding the project already reflects.

    ``path`` is the file that reflects it. ``plan_id`` is the applied plan shown to
    have made the change there, and ``None`` where none is: a hand edit, a model
    that carried the column all along, or a plan whose earlier content is not on
    record.
    """

    finding_code: str
    column: str | None = None
    path: str
    plan_id: str | None = None
    applied_at: str | None = None


class Covering(BaseModel):
    """The project state that covers a relation's drift."""

    model: str
    findings: list[CoveredFinding] = Field(default_factory=list)


def splice(content: str, path: str, finding: DriftFinding) -> SqlRewrite:
    """``finding`` edited into a model that reads the drifted relation.

    ``changed == 0`` says the model's SQL needs nothing. Raises ``RewriteError``
    where the edit is a decision about the model.
    """

    column = finding.column or ""
    if finding.code == "column_added":
        return project_column_in_sql(content, path, column, column, through_ctes=True)
    return unproject_column_in_sql(content, path, column, through_ctes=True)


def reflects(
    content: str,
    path: str,
    model: str,
    finding: DriftFinding,
    *,
    built: bool = False,
) -> bool | None:
    """Whether ``content`` already says what ``finding`` asks of it.

    ``None`` is *unknown*: the file could not be read well enough to tell.
    ``built`` is for drift on the relation ``model`` itself builds, where the
    question is what the model outputs rather than what it reads.
    """

    column = (finding.column or "").lower()
    if path.endswith(".sql"):
        try:
            outputs = output_columns(content, path, through_ctes=True)
        except RewriteError:
            return None
        if built:
            if outputs is None:
                return None
            return (column in outputs) == (finding.code == "column_added")
        try:
            return not splice(content, path, finding).changed
        except RewriteError:
            return False
    try:
        if finding.code == "nullability_changed":
            tests = column_tests(content, model, finding.column or "")
            if tests is None:
                return False
            nullable = bool(finding.data.get("nullable_after", True))
            return ("not_null" in tests.values) != nullable
        declared = {
            (block.name or "").lower()
            for block in yaml_blocks(content)
            if block.form == "yaml_column" and block.owner == model
        }
    except RewriteError:
        return None
    return (column in declared) == (finding.code == "column_added")


class PlanHistory:
    """The applied plans, read once and only when a covered finding asks."""

    def __init__(self, read: Callable[[], Sequence[TransformPlan]] | None) -> None:
        self._read = read
        self._plans: list[TransformPlan] | None = None

    def _applied(self) -> list[TransformPlan]:
        if self._plans is None:
            plans = self._read() if self._read is not None else ()
            self._plans = sorted(
                (p for p in plans if p.applied_at is not None),
                key=lambda p: p.applied_at or "",
                reverse=True,
            )
        return self._plans

    def attribute(
        self, path: str, model: str, finding: DriftFinding, *, built: bool = False
    ) -> CoveredFinding:
        """``finding`` as covered at ``path``, naming the plan that made it so.

        Newest first. The search ends at the first plan that left the file without
        the change, since whatever brought it in came later and is not on record.
        """

        entry = CoveredFinding(
            finding_code=finding.code, column=finding.column, path=path
        )
        for plan in self._applied():
            edit = next((e for e in plan.edits if e.path == path), None)
            if edit is None:
                continue
            if edit.op is EditOp.DELETE or edit.new_content is None:
                return entry
            if not reflects(edit.new_content, path, model, finding, built=built):
                return entry
            if edit.old_content_hash is None:
                before: bool | None = False
            else:
                replaced = (plan.baseline_sources or {}).get(path)
                before = (
                    None
                    if replaced is None
                    else reflects(replaced, path, model, finding, built=built)
                )
            if before is None:
                # Its earlier content is not on record, so neither this plan nor
                # an older one can be shown to have made the change.
                return entry
            if not before:
                entry.plan_id = plan.plan_id
                entry.applied_at = plan.applied_at
                return entry
        return entry


def sole_reader(
    view: DbtProjectView, identifier: str, known: Iterable[str] = ()
) -> str | None:
    """The path of the one model that reads the source ``identifier``, and nothing
    else, or ``None``.

    A ``source()`` is matched by the database, schema and identifier its YAML
    declares, so a same-named table elsewhere is not taken for it. What cannot be
    matched leaves the answer open: a name written in Jinja, a source no YAML
    declares, or no declared database where ``known``, the warehouse's relations,
    holds that schema and table in more than one. A model that reads another
    relation is not taken either: a column of that name may be the other side's.
    """

    wanted = _relation_parts(identifier, known)
    if wanted is None:
        return None
    declared = source_relations(view)
    root = Path(view.root)
    readers: list[tuple[str, str]] = []
    for path, source in sorted(view.files.items()):
        if not path.endswith(".sql") or path_family(root, path, view) != "model":
            continue
        for call in jinja_calls(source.content):
            if call.callee != "source":
                continue
            reads = _call_reads(call.args, declared, wanted)
            if reads is None:
                return None
            if reads:
                readers.append((path, source.content))
                break
    if len(readers) != 1 or not _reads_one_relation(readers[0][1]):
        return None
    return readers[0][0]


def reads_relation(
    view: DbtProjectView, content: str, identifier: str, known: Iterable[str] = ()
) -> bool | None:
    """Whether a model's SQL reads the source ``identifier`` through one of its
    ``source()`` calls, each matched as :func:`sole_reader` matches it (#2213).

    ``None`` when no call reads it and one cannot be settled: a name written in
    Jinja, an undeclared source of that table name, a schema or database written
    in Jinja, or no declared database where ``known`` holds the schema and table
    in more than one. Source and table names are compared case-insensitively.
    """

    wanted = _relation_parts(identifier, known)
    if wanted is None:
        return None
    declared: dict[tuple[str | None, ...], _SourceRelation] = {
        tuple(part.casefold() for part in name if part is not None): relation
        for name, relation in source_relations(view).items()
    }
    open_call = False
    for call in jinja_calls(content):
        if call.callee != "source":
            continue
        args = [arg.casefold() if arg is not None else None for arg in call.args]
        reads = _call_reads(args, declared, wanted)
        if reads:
            return True
        if reads is None:
            open_call = True
    return None if open_call else False


class _Wanted(NamedTuple):
    """The finding's relation, lowered, and whether its schema and table name a
    relation in more than one database of the warehouse."""

    database: str | None
    schema: str
    table: str
    ambiguous: bool


def _relation_parts(identifier: str, known: Iterable[str]) -> _Wanted | None:
    parts = identifier.lower().split(".")
    if len(parts) < 2:
        return None
    twins = {
        name.lower() for name in known if name.lower().split(".")[-2:] == parts[-2:]
    }
    return _Wanted(
        database=parts[-3] if len(parts) > 2 else None,
        schema=parts[-2],
        table=parts[-1],
        ambiguous=len(twins | {identifier.lower()}) > 1,
    )


def _call_reads(
    args: Sequence[str | None],
    declared: Mapping[tuple[str | None, ...], _SourceRelation],
    wanted: _Wanted,
) -> bool | None:
    """Whether one ``source()`` call reads ``wanted``; ``None`` when its
    declaration cannot settle it."""

    name = tuple(args[:2])
    if len(name) < 2 or None in name:
        return None
    relation = declared.get(name)
    if relation is None:
        return None if (name[1] or "").lower() == wanted.table else False
    if relation.table != wanted.table:
        return False
    if "{" in relation.schema or "{" in relation.database:
        return None
    if relation.schema != wanted.schema:
        return False
    if relation.database:
        return wanted.database is None or relation.database == wanted.database
    return None if wanted.ambiguous else True


def _reads_one_relation(content: str) -> bool:
    """Whether a model's SQL reads a single relation, named by a Jinja call.

    Read off the SQL as well as the calls: ``join main.customers`` calls nothing,
    and ``{{ this }}`` or a macro returning a relation is no ``source()``.
    """

    calls = {(c.callee, c.args) for c in jinja_calls(content) if c.callee in _RELATION}
    if len(calls) != 1:
        return False
    try:
        parsed = sqlglot.parse_one(blank_jinja(content), read="duckdb")
    except Exception:  # unreadable SQL proves nothing
        return False
    ctes = {cte.alias.lower() for cte in parsed.find_all(exp.CTE)}
    read = [
        table
        for table in parsed.find_all(exp.Table)
        if table.args.get("db") or table.name.lower() not in ctes
    ]
    return len(read) == 1 and read[0].name == JINJA_PLACEHOLDER


def builds(view: DbtProjectView, model: str, identifier: str) -> bool:
    """Whether the compiled manifest says ``model`` builds ``identifier``.

    A model's file name does not say which schema it builds into, so without a
    manifest the answer is no.
    """

    wanted = identifier.lower().split(".")
    for node in ((view.manifest or {}).get("nodes") or {}).values():
        if node.get("resource_type") != "model" or node.get("name") != model:
            continue
        relation = [
            str(part).lower()
            for part in (
                node.get("database"),
                node.get("schema"),
                node.get("alias") or model,
            )
            if part
        ]
        size = min(len(relation), len(wanted))
        if size >= 2 and relation[-size:] == wanted[-size:]:
            return True
    return False


_RELATION = frozenset({"source", "ref"})


class _SourceRelation(NamedTuple):
    """A declared source's relation, lowered, each part as the YAML writes it."""

    database: str
    schema: str
    table: str


def source_relations(
    view: DbtProjectView,
) -> dict[tuple[str | None, ...], _SourceRelation]:
    found: dict[tuple[str | None, ...], _SourceRelation] = {}
    for parsed, _path in yaml_documents(view):
        for source in _entries(parsed, "sources"):
            name = str(source.get("name") or "")
            for table in _entries(source, "tables"):
                entry = str(table.get("name") or "")
                found[(name, entry)] = _SourceRelation(
                    database=str(source.get("database") or "").lower(),
                    schema=str(source.get("schema") or name).lower(),
                    table=str(table.get("identifier") or entry).lower(),
                )
    return found


def _entries(parent: dict[str, Any], key: str) -> list[dict[str, Any]]:
    listed = parent.get(key)
    if not isinstance(listed, list):
        return []
    return [entry for entry in listed if isinstance(entry, dict)]


def model_reflects(
    view: DbtProjectView,
    path: str,
    finding: DriftFinding,
    *,
    built: bool = False,
) -> str | None:
    """The file of the model at ``path`` that already reflects ``finding``, or
    ``None``.

    For a model reconcile does not edit, so both halves have to agree: a dropped
    column the SQL no longer carries is not covered while a declaration of the
    model still lists it.
    """

    model = node_name(path)
    declaring = [
        yml
        for parsed, yml in yaml_documents(view)
        if any(entry.get("name") == model for entry in _entries(parsed, "models"))
    ]
    if finding.code == "nullability_changed":
        return next(
            (
                yml
                for yml in declaring
                if reflects(view.files[yml].content, yml, model, finding)
            ),
            None,
        )
    content = view.files[path].content
    if not reflects(content, path, model, finding, built=built):
        return None
    if finding.code == "column_dropped":
        outputs = output_columns(content, path, through_ctes=True)
        kept = outputs is not None and (finding.column or "").lower() in outputs
        if not kept and not all(
            reflects(view.files[yml].content, yml, model, finding) for yml in declaring
        ):
            return None
    return path


__all__ = [
    "CoveredFinding",
    "Covering",
    "PlanHistory",
    "builds",
    "model_reflects",
    "reflects",
    "sole_reader",
    "source_relations",
    "splice",
]
