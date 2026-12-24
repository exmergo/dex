"""Reconciling some of the drift report's findings, and what that leaves (#2048).

A host that publishes one reviewable change per finding asks reconcile for the
edits of the findings it names, by ``finding_id`` or by relation. The plan then
holds those edits and no others. Two things about the findings it did not name
still concern whoever applies the plan, and both are reported rather than left to
be found at apply time: a finding the plan answers anyway, because it needs the
same edit, and a finding whose own edit lands in a file the plan writes, whose
plan has to be made again once this one is applied.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field

from ..cache import match_identifier
from ..dbt_project import DbtProjectView
from ..errors import RequestError

if TYPE_CHECKING:
    from ..transform.plans import PlanEdit
    from .drift import DriftFinding
    from .reconcile import Proposal

#: How many relations a refusal lists before counting the rest.
_MAX_NAMED = 10


class PlanAnswer(BaseModel):
    """One stored plan and the findings whose edits it holds."""

    plan_id: str
    paths: list[str] = Field(default_factory=list)
    finding_ids: list[str] = Field(default_factory=list)


class SharedFile(BaseModel):
    """A file a plan writes that findings outside the selection need edited too."""

    path: str
    plan_id: str
    finding_ids: list[str] = Field(default_factory=list)


class Selection(BaseModel):
    """What was selected, and what the plans mean for the findings that were not.

    ``also_answered`` are findings outside the selection whose edit a plan here
    holds all the same. ``shared_files`` are the files whose remaining findings need a
    plan made after this one is applied.
    """

    finding_ids: list[str] = Field(default_factory=list)
    left_out: int = 0
    also_answered: list[str] = Field(default_factory=list)
    shared_files: list[SharedFile] = Field(default_factory=list)


def terms(names: Sequence[str] | str | None, what: str) -> list[str] | None:
    """The names given, repeated or comma-separated, or ``None`` for none asked.

    A selection that was asked for and holds no name is refused: reading it as no
    selection would plan every finding for a caller who wanted fewer.
    """

    if names is None:
        return None
    given = [names] if isinstance(names, str) else names
    split = [part.strip() for raw in given for part in raw.split(",")]
    wanted = list(dict.fromkeys(part for part in split if part))
    if not wanted:
        raise RequestError(f"the selection names no {what}")
    return wanted


def select(
    reported: Sequence[DriftFinding],
    *,
    drift_class: str | None,
    finding_ids: Sequence[str] | None,
    relations: Sequence[str] | None,
) -> list[DriftFinding]:
    """The findings named, in the report's order. Every name must match one.

    A finding is selected when either list names it, and ``drift_class`` narrows
    both. Relations match the way a detector's ``objects`` do.
    """

    in_class = [f for f in reported if drift_class in (None, f.axis)]
    scope = f" on the {drift_class} axis" if drift_class else ""
    chosen: set[str] = set()
    known = {f.finding_id: f for f in reported}
    unmatched: list[str] = []
    for wanted in finding_ids or ():
        found = known.get(wanted)
        if found is None:
            unmatched.append(f"no finding '{wanted}' in the drift report")
        elif found not in in_class:
            unmatched.append(
                f"finding '{wanted}' is on the {found.axis} axis, not {drift_class}"
            )
        else:
            chosen.add(wanted)
    drifted = sorted({f.identifier for f in in_class if f.identifier})
    for wanted in relations or ():
        matches = set(match_identifier(wanted, drifted))
        if not matches:
            unmatched.append(f"no finding{scope} on a relation named '{wanted}'")
        chosen.update(f.finding_id for f in in_class if f.identifier in matches)
    if unmatched:
        named = ", ".join(drifted[:_MAX_NAMED])
        more = len(drifted) - _MAX_NAMED
        raise RequestError(
            "; ".join(unmatched)
            + ". Nothing was planned. "
            + (
                f"The report holds findings{scope} on: {named}"
                f"{f', and {more} more' if more > 0 else ''}. "
                if drifted
                else ""
            )
            + "Re-run `maintain check` if the report is out of date"
        )
    return [f for f in in_class if f.finding_id in chosen]


def rename_cautions(
    selected: Iterable[DriftFinding], others: Iterable[DriftFinding]
) -> list[str]:
    """A warning per dropped or added column whose possible rename was left out.

    Reconciling the drop alone removes a column that may only have changed its
    name, and the finding that says so is outside the selection.
    """

    halves = {
        (f.identifier, f.code, f.column)
        for f in selected
        if f.code in ("column_dropped", "column_added")
    }
    warnings: list[str] = []
    for finding in others:
        if finding.code != "possible_rename":
            continue
        gone = finding.data.get("renamed_from")
        came = finding.data.get("candidates") or [finding.data.get("renamed_to")]
        if (finding.identifier, "column_dropped", gone) in halves or any(
            (finding.identifier, "column_added", name) in halves for name in came
        ):
            warnings.append(
                f"{finding.detail}, and that finding ({finding.finding_id}) is not "
                "selected: settle whether it is a rename before applying a plan "
                "that drops or adds the column"
            )
    return warnings


def edited_paths(
    proposals: Iterable[Proposal], edits: Iterable[PlanEdit]
) -> dict[str, set[str]]:
    """Per finding, the files its edits are in, of those ``edits`` hold."""

    written = {edit.path for edit in edits}
    found: dict[str, set[str]] = {}
    for proposal in proposals:
        for path, ids in proposal.edited.items():
            if path not in written:
                continue
            for finding_id in ids:
                found.setdefault(finding_id, set()).add(path)
    return found


def with_edits(view: DbtProjectView, edits: Iterable[PlanEdit]) -> DbtProjectView:
    """``view`` as it would read once ``edits`` are applied."""

    files = dict(view.files)
    for edit in edits:
        if edit.path in files and edit.new_content is not None:
            files[edit.path] = files[edit.path].model_copy(
                update={"content": edit.new_content}
            )
    return view.model_copy(update={"files": files})


def project_overlap(
    build: Callable[[list[DriftFinding], Any], tuple[list[Proposal], list[PlanEdit]]],
    view: Any,
    edits: Sequence[PlanEdit],
    selected: Iterable[DriftFinding],
    others: list[DriftFinding],
    model_of: Callable[[DriftFinding], str],
) -> tuple[dict[str, set[str]], set[str]]:
    """Per finding outside the selection, the files it would edit, and which of
    those findings ``edits`` answer.

    ``build`` maps findings to proposals and edits for a view. One is answered when
    it asks what a finding in ``selected``, the ones ``edits`` hold an edit for,
    asks (the same change to the same column of the same model) and has no edit
    left over the project as ``edits`` leave it. The second alone is not enough: a
    plan that drops a column leaves a test on it nowhere to go, which answers
    nothing. A format whose view is its own type is not asked again, so there every
    such finding only shares the file.
    """

    dropped = {_asks(f)[1] for f in others if f.code == "column_dropped"}

    def alone_too(at: Any) -> dict[str, set[str]]:
        """The edits of ``others`` planned together, and those of a lost key by
        itself where another of them drops its column and its test with it."""

        found = edited_paths(*build(others, at))
        for finding in others:
            if (
                finding.code == "key_lost_uniqueness"
                and finding.finding_id not in found
                and _asks(finding)[1] in dropped
            ):
                found.update(edited_paths(*build([finding], at)))
        return found

    before = alone_too(view)
    written = {edit.path for edit in edits}
    if not isinstance(view, DbtProjectView) or not any(
        paths & written for paths in before.values()
    ):
        return before, set()
    after = alone_too(with_edits(view, edits))
    asked = {(model_of(finding), *_asks(finding)) for finding in selected}
    return before, {
        finding.finding_id
        for finding in others
        if before.get(finding.finding_id, set()) & written
        and finding.finding_id not in after
        and (model_of(finding), *_asks(finding)) in asked
    }


def _asks(finding: DriftFinding) -> tuple[str, str]:
    return finding.code, (finding.column or "").lower()


def layer_overlap(
    reconcile: Callable[[list[DriftFinding]], tuple[list[Proposal], list[PlanEdit]]],
    selected: list[DriftFinding],
    others: Iterable[DriftFinding],
    edits: Sequence[PlanEdit],
) -> tuple[dict[str, set[str]], set[str]]:
    """:func:`project_overlap` for a native semantic layer.

    A vendor computes one removal for a whole model, so findings on one model
    usually need the same edit. A finding is answered already when adding it to
    the selection changes no edit.
    """

    held = {edit.path: edit.new_content for edit in edits}
    before: dict[str, set[str]] = {}
    answered: set[str] = set()
    for finding in others:
        paths = edited_paths(*reconcile([finding])).get(finding.finding_id)
        if not paths:
            continue
        before[finding.finding_id] = paths
        if not paths & set(held):
            continue
        _, together = reconcile([*selected, finding])
        if {edit.path: edit.new_content for edit in together} == held:
            answered.add(finding.finding_id)
    return before, answered


def shared_files(
    answers: Iterable[PlanAnswer],
    would_edit: Mapping[str, set[str]],
    answered: set[str],
) -> list[SharedFile]:
    """The files ``answers`` write that a finding still needs edited."""

    shared: list[SharedFile] = []
    for answer in answers:
        for path in answer.paths:
            ids = sorted(
                finding_id
                for finding_id, paths in would_edit.items()
                if path in paths and finding_id not in answered
            )
            if ids:
                shared.append(
                    SharedFile(path=path, plan_id=answer.plan_id, finding_ids=ids)
                )
    return shared
