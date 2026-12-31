"""Regression checks for range declarations and values-free coverage (#2211)."""

from exmergo_dex_core.maintain.coverage_declarations import KINDS
from exmergo_dex_core.maintain.drift import _declaration_weight
from exmergo_dex_core.values_free_conformance import _FACT_KINDS, _coverage_fields


def test_range_changes_have_the_same_weight_as_other_checked_limits() -> None:
    assert _declaration_weight("range") == "high"
    assert _declaration_weight("range.max") == "high"


def test_values_free_coverage_recognizes_every_declaration_kind() -> None:
    assert set(_FACT_KINDS) == set(KINDS)
    fields = _coverage_fields()
    for kind in KINDS:
        assert f"declarations.summary.facts.by_kind.{kind}.count" in fields
