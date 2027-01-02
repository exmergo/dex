"""The published vocabulary covers built-in producers without closing readers."""

import ast
import runpy
from pathlib import Path

import pytest

from exmergo_dex_core.maintain.drift import DriftFinding, DriftReport
from exmergo_dex_core.maintain.drift_codes import DriftCode

ROOT = Path(__file__).resolve().parents[4]


def test_contract_matches_registry():
    renderer = runpy.run_path(str(ROOT / "scripts/render_drift_codes.py"))
    document = renderer["CONTRACT"].read_text(encoding="utf-8")
    assert renderer["render"](document) == document
    for code in DriftCode:
        assert code.value == code.name.lower()
        assert code.description.strip() and code.category.strip()
        finding = DriftFinding.builtin(axis="schema", code=code, detail="example")
        assert type(finding.code) is str
        assert finding.model_dump(mode="json")["code"] == code.value


def test_unknown_code_is_rejected_only_on_builtin_emission():
    fields = {"axis": "schema", "code": "external_check", "detail": "external"}
    with pytest.raises(ValueError, match="external_check"):
        DriftFinding.builtin(**fields)
    report = DriftReport.model_validate(
        {"axes": {"schema": {"run_at": "today", "findings": [fields]}}}
    )
    restored = DriftReport.model_validate_json(report.model_dump_json())
    assert restored.axes["schema"].findings[0].code == "external_check"


def test_builtin_detectors_use_checked_constructor():
    """Catch bypasses even on detector branches the fixtures never exercise."""
    source = ROOT / "packages/dex-core/src/exmergo_dex_core"
    for path in source.rglob("*.py"):
        if path.relative_to(source).parts[0] in {"transform", "storage"}:
            continue
        text = path.read_text(encoding="utf-8")
        if "DriftFinding" not in text:
            continue
        tree = ast.parse(text)
        names = {"DriftFinding"}
        names.update(
            alias.asname
            for alias in ast.walk(tree)
            if isinstance(alias, ast.alias)
            and alias.name == "DriftFinding"
            and alias.asname
        )
        for call in ast.walk(tree):
            if isinstance(call, ast.Call):
                func = call.func
                if isinstance(func, ast.Attribute) and func.attr == "builtin":
                    for arg in call.keywords:
                        if arg.arg == "code" and isinstance(arg.value, ast.Constant):
                            DriftCode(arg.value.value)
                if isinstance(func, (ast.Name, ast.Attribute)):
                    name = func.id if isinstance(func, ast.Name) else func.attr
                    assert name not in names, (
                        f"{path}:{call.lineno} use DriftFinding.builtin"
                    )
