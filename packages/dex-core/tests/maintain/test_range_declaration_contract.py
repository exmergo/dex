"""Regression checks for range declarations and values-free coverage (#2211)."""

import re
from pathlib import Path

from exmergo_dex_core.maintain.coverage_declarations import KINDS
from exmergo_dex_core.maintain.drift import _DECLARATION_WEIGHT, _declaration_weight
from exmergo_dex_core.values_free_conformance import _FACT_KINDS, _coverage_fields


def test_range_changes_have_the_same_weight_as_other_checked_limits() -> None:
    assert _declaration_weight("range") == "high"
    assert _declaration_weight("range.max") == "high"


def test_values_free_coverage_recognizes_every_declaration_kind() -> None:
    assert set(_FACT_KINDS) == set(KINDS)
    fields = _coverage_fields()
    for kind in KINDS:
        assert f"declarations.summary.facts.by_kind.{kind}.count" in fields


def test_reference_pages_list_all_high_severity_declarations() -> None:
    root = Path(__file__).resolve().parents[4]
    high = {field for field, weight in _DECLARATION_WEIGHT.items() if weight == "high"}
    for path in (
        "references/command-contract.md",
        "skills/maintain/references/axes.md",
    ):
        text = (root / path).read_text(encoding="utf-8")
        match = re.search(r"Changes to (.*?) are\s+`high`", text, re.DOTALL)
        assert match is not None, path
        assert high <= set(re.findall(r"[a-z_]+", match.group(1))), path
