"""Every advisory proposal says what it is missing, in a published code (#2054)."""

import ast
import runpy
from pathlib import Path

import pytest

from exmergo_dex_core.maintain.advisory_codes import (
    BY_FINDING,
    AdvisoryCode,
    Needs,
    for_finding,
)
from exmergo_dex_core.maintain.drift import DriftFinding
from exmergo_dex_core.maintain.drift_codes import DriftCode
from exmergo_dex_core.maintain.reconcile import Proposal, _drop_empty_proposals, build
from exmergo_dex_core.maintain.snapshot import Snapshot

ROOT = Path(__file__).resolve().parents[4]
SOURCE = ROOT / "packages/dex-core/src/exmergo_dex_core"
FIELDS = {"axis": "schema", "finding_code": "table_added", "action": "decide"}


def test_the_contract_lists_every_code():
    renderer = runpy.run_path(str(ROOT / "scripts/render_drift_codes.py"))
    document = renderer["CONTRACT"].read_text(encoding="utf-8")
    assert renderer["render"](document) == document
    for code in AdvisoryCode:
        assert code.value == code.name.lower()
        assert code.description.strip() and isinstance(code.needs, Needs)


def test_an_unlisted_code_is_rejected():
    with pytest.raises(ValueError, match="made_up"):
        Proposal.advisory(code="made_up", **FIELDS)


def test_a_third_party_proposal_keeps_its_code_or_says_it_has_none():
    own = Proposal(kind="advisory", reason_code="their_reason", **FIELDS)
    assert (own.reason_code, own.needs) == ("their_reason", "decision")
    none = Proposal(kind="advisory", **FIELDS)
    assert none.reason_code == "unspecified"


def test_a_code_follows_the_kind():
    proposal = Proposal.advisory(code=AdvisoryCode.SCHEDULE_NOT_DERIVED, **FIELDS)
    proposal.planned("p1", ["a.yml"])
    assert (proposal.kind, proposal.reason_code, proposal.needs) == (
        "mechanical",
        None,
        None,
    )
    proposal.demote(AdvisoryCode.SEMANTIC_PLAN_REFUSED)
    assert (proposal.kind, proposal.needs, proposal.paths) == ("advisory", "edit", [])


def test_a_retype_says_the_type_is_not_canonical():
    finding = DriftFinding.builtin(
        axis="schema",
        code="column_retyped",
        identifier="db.main.orders",
        column="amount",
        detail="",
        data={"type_before": "FIXED", "type_after": "REAL"},
    )
    (proposal,), edits, _ = build([finding], Snapshot(created_at="now"), None, None)
    assert (proposal.reason_code, proposal.needs) == ("type_not_canonical", "edit")
    assert edits == []


def test_an_edit_dex_could_not_write_is_not_reported_as_reflected():
    def drained(refused):
        proposal = Proposal(kind="mechanical", paths=["a.yml"], **FIELDS)
        proposals = [proposal]
        _drop_empty_proposals(proposals, set(), refused)
        return proposals[0].reason_code, proposals[0].needs

    assert drained({"a.yml"}) == ("rewrite_refused", "edit")
    assert drained(set()) == ("already_reflected", "nothing")


def test_every_finding_code_named_is_published():
    published = {code.value for code in DriftCode}
    assert set(BY_FINDING) <= published
    assert for_finding("not_a_code") is AdvisoryCode.FINDING_UNREVIEWED


def _names_reconcile_proposal(tree: ast.AST) -> bool:
    return any(
        (isinstance(node, ast.ImportFrom) and (node.module or "").endswith("reconcile"))
        and any(alias.name == "Proposal" for alias in node.names)
        for node in ast.walk(tree)
    )


def test_built_in_advisories_cannot_skip_the_code():
    """On branches no fixture reaches too: the kind is written only by the methods
    that write the code with it."""

    checked = 0
    for path in SOURCE.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        own = path == SOURCE / "maintain/reconcile.py"
        if not own and not _names_reconcile_proposal(tree):
            continue
        checked += 1
        model = next(
            (n for n in tree.body if isinstance(n, ast.ClassDef) and own), None
        )
        inside = set(map(id, ast.walk(model))) if model is not None else set()
        for node in ast.walk(tree):
            if id(node) in inside:
                continue
            where = f"{path}:{getattr(node, 'lineno', '?')}"
            if (
                isinstance(node, ast.Call)
                and getattr(node.func, "id", "") == "Proposal"
            ):
                kind = next((k.value for k in node.keywords if k.arg == "kind"), None)
                assert isinstance(kind, ast.Constant) and kind.value == "mechanical", (
                    f"{where} build an advisory with Proposal.advisory(code=...)"
                )
            if isinstance(node, (ast.Assign, ast.AugAssign)):
                targets = (
                    node.targets if isinstance(node, ast.Assign) else [node.target]
                )
                assert not any(
                    isinstance(t, ast.Attribute) and t.attr == "kind" for t in targets
                ), f"{where} use Proposal.planned or Proposal.demote"
            if isinstance(node, ast.Dict):
                keys = {k.value for k in node.keys if isinstance(k, ast.Constant)}
                if "kind" in keys and "action" in keys:
                    assert "reason_code" in keys, where
            if (
                isinstance(node, ast.Attribute)
                and isinstance(node.value, ast.Name)
                and node.value.id == "AdvisoryCode"
            ):
                assert node.attr in AdvisoryCode.__members__, where
    assert checked >= 6
