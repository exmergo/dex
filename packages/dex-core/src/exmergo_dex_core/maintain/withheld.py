"""A drift finding as values-free mode may return and store it (#2047).

The schema and volume axes compare names, types, nullability and counts, so
nearly all of what they report is already free of values. Two things are not:

- a column type can spell values out (DuckDB's ``ENUM('gold', 'silver')``), so
  every type is written through :func:`~..values_free.withheld_type`;
- a semantic vendor's own finding quotes the layer's text (a removal block, a
  remedy, a filter), and an authored filter holds values like any other.

So ``data`` is copied by an allowlist of keys, and what is left out is named in
``data.withheld_fields``. An allowlist, so a key a detector adds later is
withheld until someone has reviewed what it holds.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from ..values_free import withheld_type
from .drift import DriftFinding
from .drift_codes import DriftCode
from .finding_identity import distinct

#: The ``data`` key naming what a values-free finding left out.
WITHHELD_FIELDS = "withheld_fields"

#: Column types, each written through :func:`withheld_type`.
TYPE_KEYS = frozenset(
    {"data_type", "type_before", "type_after", "declared_type", "warehouse_type"}
)

#: Names, paths, counts and nullability: copied as they are.
SAFE_KEYS = frozenset(
    {
        "renamed_from",
        "renamed_to",
        "candidates",
        "nullable_before",
        "nullable_after",
        "row_count_before",
        "row_count_after",
        "change_fraction",
        "byte_size_before",
        "byte_size_after",
        "drop_statement",
        "declared_in",
        "path",
        "semantic_model",
        "model_file",
        "declared_column",
        "declared_member",
        "member_kind",
        # A payload's paths, JSON type names and counts: `explore shape` withholds a
        # map's keys before anything reaches a finding.
        "basis",
        "expected",
        "paths_below",
        "paths_below_count",
        "present_before",
        "present_after",
        "rows_before",
        "rows_after",
        "types_before",
        "types_after",
        "types_stopped",
        # Names of the project's models and columns, paths, and reason codes.
        "readers",
    }
)

#: Findings a semantic vendor words itself, whose ``detail`` can quote the
#: layer's text: the published meaning of the code stands in for it.
_VENDOR_CODES = frozenset(
    {
        DriftCode.DECLARED_COLUMN_MISSING.value,
        DriftCode.DECLARED_DEPENDENCY_DROPPED.value,
        DriftCode.DECLARED_RELATION_MISSING.value,
        DriftCode.DECLARED_TYPE_CONFLICT.value,
    }
)


def withhold_findings(findings: Iterable[DriftFinding]) -> list[DriftFinding]:
    """``findings`` with every field that can hold a value left out and named.

    Told apart first: two that differ only in what is left out would otherwise
    read as one finding repeated, and one would be lost."""

    return [_withhold(finding) for finding in distinct(findings)]


def _withhold(finding: DriftFinding) -> DriftFinding:
    data: dict[str, Any] = {}
    left_out: list[str] = []
    for key, value in finding.data.items():
        if key in SAFE_KEYS:
            data[key] = value
        elif key in TYPE_KEYS and (value is None or isinstance(value, str)):
            data[key] = withheld_type(value) if value else value
        else:
            left_out.append(key)
    detail = finding.detail
    if left_out or finding.code in _VENDOR_CODES:
        try:
            detail = DriftCode(finding.code).description
        except ValueError:
            detail = "detail withheld in values-free mode"
    if left_out:
        data[WITHHELD_FIELDS] = sorted(left_out)
    return finding.model_copy(update={"detail": detail, "data": data})
