"""Which maintain findings a person may acknowledge, and why not the others (#646).

A finding can be acknowledged only where it carries a measured share, because
that is what lets the acknowledgement expire: the share is recorded beside the
reason, and the finding returns once it has moved. A yes-or-no finding (a test
that failed, a table that is missing) has nothing to move, so acknowledging it
would silence it for good.

Reads nothing but the published codes, so ``config`` can import it.
"""

from __future__ import annotations

from .drift_codes import DriftCode

#: The default tolerance: how far a share may move, either way, before the
#: finding returns. ``maintain.acknowledged_tolerance`` replaces it.
DEFAULT_TOLERANCE = 0.05

#: Each code that can be acknowledged, and the ``data`` key of its share.
MEASURES: dict[str, str] = {
    DriftCode.JOIN_ZERO_OVERLAP.value: "orphan_fraction",
    DriftCode.JOIN_ORPHANS.value: "orphan_fraction",
    DriftCode.DECLARED_JOIN_ORPHANS.value: "orphan_fraction",
    DriftCode.MOSTLY_NULL_COLUMN.value: "null_fraction",
    DriftCode.ROW_LOSS.value: "change_fraction",
    DriftCode.ROW_FANOUT.value: "change_fraction",
}

#: Codes whose share can pass 1: a fan-out has no upper bound.
UNBOUNDED = frozenset({DriftCode.ROW_FANOUT.value})

_SNAPSHOT = (
    "it reports a change since the baseline, which `dex maintain snapshot` accepts"
)
_DECLARATION = (
    "it contradicts something the project declares, so correct the declaration or "
    "the model"
)
_FIX = "it has no share that could move and bring it back, so repair what it reports"

_DRIFT_CATEGORIES = frozenset(
    {"Schema and volume", "Semantic definitions and declarations"}
)
_DRIFT_CODES = frozenset(
    {
        DriftCode.KEY_LOST_UNIQUENESS.value,
        DriftCode.JOIN_ORPHANS_INCREASED.value,
        DriftCode.JOIN_CARDINALITY_EXCEEDED.value,
    }
)
#: In a drift category, and not a difference from the baseline.
_NOT_DRIFT = frozenset(
    {
        DriftCode.DANGLING_SOURCE.value,
        DriftCode.DECLARED_COLUMN_MISSING.value,
        DriftCode.DECLARED_DEPENDENCY_DROPPED.value,
        DriftCode.DECLARED_RELATION_MISSING.value,
        DriftCode.DECLARED_TYPE_CONFLICT.value,
        DriftCode.DANGLING_REFERENCE.value,
        DriftCode.BROKEN_RELATIONSHIP.value,
    }
)
_CONTRADICTIONS = frozenset(
    {
        DriftCode.DECLARED_GRAIN_NOT_UNIQUE.value,
        DriftCode.FOREIGN_KEY_ORPHANS.value,
        DriftCode.GRAIN_BROKEN.value,
        DriftCode.COLUMN_MISSING.value,
        DriftCode.COLUMN_UNDECLARED.value,
        DriftCode.COLUMN_TYPE_MISMATCH.value,
        DriftCode.ADDITIVITY_CONTRADICTED.value,
        DriftCode.RANGE_OUT_OF_BOUNDS.value,
        DriftCode.METRIC_OUT_OF_BOUNDS.value,
        DriftCode.UNIT_OUT_OF_RANGE.value,
        DriftCode.POPULATION_CONTRADICTED.value,
        DriftCode.POPULATION_DELTA.value,
        DriftCode.PARENT_POPULATION_MISSING.value,
        DriftCode.PARENT_POPULATION_UNEXPECTED.value,
        DriftCode.FRESHNESS_EXCEEDED.value,
        DriftCode.DEADLINE_MISSED.value,
        DriftCode.FUTURE_VALUES.value,
    }
)


def refusal(code: str) -> str | None:
    """Why ``code`` cannot be acknowledged and what to do instead, or ``None``
    where it can."""

    if code in MEASURES:
        return None
    try:
        known = DriftCode(code)
    except ValueError:
        return "it is not a maintain finding code this version of dex publishes"
    if code in _CONTRADICTIONS or code.startswith("temporal_"):
        return _DECLARATION
    if code in _DRIFT_CODES or (
        known.category in _DRIFT_CATEGORIES and code not in _NOT_DRIFT
    ):
        return _SNAPSHOT
    return _FIX
