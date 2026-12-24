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

from collections.abc import Callable, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from ..dbt_project import (
    DbtProjectView,
    jinja_calls,
    node_name,
    path_family,
    yaml_documents,
)
from ..edits import EditOp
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


def sole_reader(view: DbtProjectView, identifier: str) -> str | None:
    """The path of the one model that reads the source ``identifier``, and nothing
    else, or ``None``.

    A ``source()`` is matched by the schema and identifier its YAML declares, so a
    same-named table in another schema is not taken for it. A schema written in
    Jinja, or a source no YAML declares, cannot be matched, and one such reader of
    the table name leaves the answer open. A model that joins another relation is
    not taken either: a column of that name may be the other side's.
    """

    parts = identifier.lower().split(".")
    if len(parts) < 2:
        return None
    schema, table = parts[-2], parts[-1]
    declared = _source_relations(view)
    root = Path(view.root)
    readers: list[tuple[str, int]] = []
    for path, source in sorted(view.files.items()):
        if not path.endswith(".sql") or path_family(root, path, view) != "model":
            continue
        calls = [c for c in jinja_calls(source.content) if c.callee in _RELATION_CALLS]
        matched = False
        for call in calls:
            if call.callee != "source":
                continue
            name = tuple(call.args[:2])
            if len(name) < 2 or None in name:
                return None
            relation = declared.get(name)
            if relation is None:
                if (name[1] or "").lower() == table:
                    return None
                continue
            if relation[1] != table:
                continue
            if relation[0] is None:
                return None
            matched = matched or relation[0] == schema
        if matched:
            readers.append((path, len({(c.callee, c.args) for c in calls})))
    if len(readers) != 1 or readers[0][1] != 1:
        return None
    return readers[0][0]


_RELATION_CALLS = frozenset({"source", "ref"})


def _source_relations(
    view: DbtProjectView,
) -> dict[tuple[str | None, ...], tuple[str | None, str]]:
    """``(source, table)`` to the lowered ``(schema, identifier)`` it declares, the
    schema ``None`` where it is a Jinja expression."""

    found: dict[tuple[str | None, ...], tuple[str | None, str]] = {}
    for parsed, _path in yaml_documents(view):
        for source in _entries(parsed, "sources"):
            schema = str(source.get("schema") or source.get("name") or "")
            for table in _entries(source, "tables"):
                name = str(table.get("name") or "")
                found[(str(source.get("name") or ""), name)] = (
                    None if "{" in schema else schema.lower(),
                    str(table.get("identifier") or name).lower(),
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
    "model_reflects",
    "reflects",
    "sole_reader",
    "splice",
]
