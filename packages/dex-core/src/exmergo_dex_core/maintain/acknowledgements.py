"""Findings a person has acknowledged as intended (#646).

``maintain.acknowledged_findings`` in ``.dex/config.yml`` names findings that
are correct and by design. :func:`apply` takes them out of a report's findings
and returns them beside the reason, on every surface that reports maintain
findings: the drift commands, ``maintain verify``, ``transform build --verify``
and the scheduled checks.

An entry matches on ``finding_id`` alone. Its ``code`` and ``identifier`` are
there for whoever reviews the file, so an entry whose labels name another
finding is not applied. Neither is one whose share has moved past the
tolerance, nor one on a join the model declares required. Each of those leaves
the finding where it was and says why: silence never comes from a guess.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from .acknowledgeable import MEASURES
from .drift import DriftFinding

if TYPE_CHECKING:
    from ..config import AcknowledgedFinding, MaintainConfig

#: The status a coverage record takes when its finding is acknowledged.
ACKNOWLEDGED = "acknowledged"

_EPSILON = 1e-9


class Acknowledged(BaseModel):
    """One finding taken out of the report, with the entry that accounts for it."""

    finding: DriftFinding
    reason: str
    measured: float
    tolerance: float

    def data(self) -> dict[str, Any]:
        return {
            **self.finding.model_dump(mode="json"),
            "acknowledgement": {
                "reason": self.reason,
                "measured": self.measured,
                "tolerance": self.tolerance,
            },
        }


class NotApplied(BaseModel):
    """One entry that names a finding of this report and does not cover it."""

    finding_id: str
    code: str
    identifier: str
    reason_code: Literal["moved", "label_mismatch", "declared_required", "not_measured"]
    measured: float
    #: The share now, where the finding carries one.
    current: float | None = None
    tolerance: float

    def warning(self) -> str:
        named = f"the acknowledged finding {self.code} on {self.identifier}"
        if self.reason_code == "moved":
            why = (
                f"its share was {self.measured:.1%} when it was acknowledged and is "
                f"{self.current:.1%} now, past the tolerance of {self.tolerance:.1%}"
            )
        elif self.reason_code == "label_mismatch":
            why = (
                f"finding_id {self.finding_id} is another finding, so the entry's "
                "code or identifier is wrong"
            )
        elif self.reason_code == "declared_required":
            why = (
                "the model declares that every row of this join matches; change the "
                "declaration if that is not meant"
            )
        else:
            why = "the finding carries no measured share to compare"
        return f"{named} is reported again: {why}"


class Applied(BaseModel):
    """A report's findings, split by the acknowledgements in force."""

    findings: list[DriftFinding] = Field(default_factory=list)
    acknowledged: list[Acknowledged] = Field(default_factory=list)
    not_applied: list[NotApplied] = Field(default_factory=list)

    @property
    def ids(self) -> set[str]:
        return {item.finding.finding_id for item in self.acknowledged}

    def warnings(self) -> list[str]:
        return [item.warning() for item in self.not_applied]


def apply(findings: Iterable[DriftFinding], settings: MaintainConfig) -> Applied:
    """``findings`` split into the ones still reported and the acknowledged.

    ``findings`` must already have distinct ids (:func:`~.drift.rank_findings`).
    """

    entries = {entry.finding_id: entry for entry in settings.acknowledged_findings}
    out = Applied()
    for finding in findings:
        entry = entries.get(finding.finding_id)
        if entry is None:
            out.findings.append(finding)
            continue
        tolerance = (
            entry.tolerance
            if entry.tolerance is not None
            else settings.acknowledged_tolerance
        )
        current = _share(finding)
        problem = _problem(finding, entry, current, tolerance)
        if problem is None:
            out.acknowledged.append(
                Acknowledged(
                    finding=finding,
                    reason=entry.reason,
                    measured=entry.measured,
                    tolerance=tolerance,
                )
            )
            continue
        out.findings.append(finding)
        out.not_applied.append(
            NotApplied(
                finding_id=entry.finding_id,
                code=entry.code,
                identifier=entry.identifier,
                reason_code=problem,
                measured=entry.measured,
                current=current,
                tolerance=tolerance,
            )
        )
    return out


def _share(finding: DriftFinding) -> float | None:
    value = finding.data.get(MEASURES.get(finding.code, ""))
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return float(value)


def _problem(
    finding: DriftFinding,
    entry: AcknowledgedFinding,
    current: float | None,
    tolerance: float,
) -> Any:
    if (
        entry.code != finding.code
        or entry.identifier.lower() != (finding.identifier or "").lower()
    ):
        return "label_mismatch"
    if finding.data.get("required_by") is not None:
        return "declared_required"
    if current is None:
        return "not_measured"
    # By size: the code already says which way the rows went, so a loss written
    # as 0.3 and one copied as -0.3 are the same loss.
    if abs(abs(current) - abs(entry.measured)) > tolerance + _EPSILON:
        return "moved"
    return None


def mark_records(records: Iterable[dict] | None, applied: Applied) -> None:
    """Give each coverage record behind an acknowledged finding that status, so
    the record and the findings list never disagree."""

    ids = applied.ids
    for record in records or ():
        if record.get("finding_id") in ids:
            record["status"] = ACKNOWLEDGED


def unmatched_notes(
    applied: Applied, settings: MaintainConfig, *, looked: Collection[tuple[str, str]]
) -> list[str]:
    """A note per entry whose check ran on its identifier and did not report it.

    ``looked`` holds the ``(code, lowered identifier)`` pairs this run judged in
    full. An entry outside it is not mentioned: its finding may be there still.
    """

    seen = applied.ids | {item.finding_id for item in applied.not_applied}
    return [
        f"the acknowledged finding {entry.code} on {entry.identifier} "
        f"({entry.finding_id}) is no longer reported; remove its entry from "
        "maintain.acknowledged_findings if what it described is gone"
        for entry in settings.acknowledged_findings
        if entry.finding_id not in seen
        and (entry.code, entry.identifier.lower()) in looked
    ]
