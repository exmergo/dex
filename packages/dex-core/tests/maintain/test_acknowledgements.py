"""Findings a person accepts as intended, with a reason and a limit (#646).

An acknowledgement takes one finding out of a report's findings and keeps it in
sight. What these hold: it covers only the finding it names, it ends when the
finding's share moves, it never covers what the project declares otherwise, and
every surface (check, verify, a build, a scheduled check) reads the same entry.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

from exmergo_dex_core.config import MaintainConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.maintain import acknowledgements as ack
from exmergo_dex_core.maintain import verify as verify_mod
from exmergo_dex_core.maintain.acknowledgeable import MEASURES, refusal
from exmergo_dex_core.maintain.drift import DriftFinding, rank_findings
from exmergo_dex_core.maintain.drift_codes import DriftCode
from exmergo_dex_core.verify_claims import Cadence, ClaimKind, verify_claims

from .test_verify import _write_artifacts

W = '"warehouse"."main"'
MART = "mrt_releases"
_SQL = {
    side: (
        f"select r.release_id, e.note from {W}.releases r "  # noqa: S608
        f"{side} join {W}.exceptions e on r.release_id = e.release_id"
    )
    for side in ("left", "inner")
}


def _finding(share: float = 0.92, code: str = "join_zero_overlap", **data):
    return DriftFinding(
        axis="join_contract",
        code=code,
        identifier=MART,
        severity="high",
        detail="d",
        data={MEASURES[code]: share, **data},
    )


def _entry(finding: DriftFinding | dict, measured: float, **extra) -> dict:
    read = finding if isinstance(finding, dict) else finding.model_dump()
    return {
        "finding_id": read["finding_id"],
        "code": read["code"],
        "identifier": read["identifier"],
        "reason": "Exception seed; most releases have none.",
        "measured": measured,
        **extra,
    }


def _settings(*entries: dict, **extra) -> MaintainConfig:
    return MaintainConfig(acknowledged_findings=list(entries), **extra)


def _reason_codes(applied: ack.Applied) -> list[str]:
    return [item.reason_code for item in applied.not_applied]


# --- the limit --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("now", "held"),
    [(0.92, True), (0.97, True), (0.87, True), (0.9701, False), (0.8699, False)],
)
def test_the_default_limit_is_five_points_either_way(now, held):
    finding = _finding(now)
    applied = ack.apply([finding], _settings(_entry(finding, 0.92)))
    assert bool(applied.acknowledged) is held
    assert bool(applied.findings) is not held
    assert _reason_codes(applied) == ([] if held else ["moved"])


def test_the_project_sets_the_limit_and_an_entry_overrides_it():
    finding = _finding(0.95)
    wide = {"acknowledged_tolerance": 0.1}
    assert ack.apply([finding], _settings(_entry(finding, 0.86), **wide)).acknowledged
    tight = _entry(finding, 0.94, tolerance=0.005)
    applied = ack.apply([finding], _settings(tight, **wide))
    assert applied.not_applied[0].tolerance == 0.005
    # Zero is a limit, not an absent one.
    exact = _entry(finding, 0.95, tolerance=0)
    assert ack.apply([finding], _settings(exact)).acknowledged


def test_a_loss_is_compared_by_its_size_whichever_sign_it_was_written_with():
    finding = _finding(-0.3, code="row_loss")
    for measured in (-0.3, 0.3):
        assert ack.apply([finding], _settings(_entry(finding, measured))).acknowledged
    grown = _finding(-0.4, code="row_loss")
    assert not ack.apply([grown], _settings(_entry(grown, -0.3))).acknowledged


def test_the_warning_for_a_moved_share_gives_both_values():
    finding = _finding(0.99)
    (warning,) = ack.apply([finding], _settings(_entry(finding, 0.92))).warnings()
    assert "92.0%" in warning and "99.0%" in warning and "5.0%" in warning


# --- what an entry does not cover ---------------------------------------------------


@pytest.mark.parametrize(
    "wrong", [{"identifier": "another_mart"}, {"code": "join_orphans"}]
)
def test_labels_that_name_another_finding_cover_nothing(wrong):
    finding = _finding()
    applied = ack.apply([finding], _settings({**_entry(finding, 0.92), **wrong}))
    assert applied.findings == [finding]
    assert _reason_codes(applied) == ["label_mismatch"]


def test_the_identifier_label_ignores_case():
    finding = _finding()
    entry = {**_entry(finding, 0.92), "identifier": MART.upper()}
    assert ack.apply([finding], _settings(entry)).acknowledged


def test_a_join_the_model_declares_required_stays_a_finding():
    finding = _finding(required_by="references: exceptions")
    applied = ack.apply([finding], _settings(_entry(finding, 0.92)))
    assert applied.findings == [finding]
    assert _reason_codes(applied) == ["declared_required"]


def test_a_finding_with_no_share_stays_a_finding():
    finding = _finding()
    finding.data["orphan_fraction"] = None
    applied = ack.apply([finding], _settings(_entry(finding, 0.92)))
    assert _reason_codes(applied) == ["not_measured"]


# --- the config -------------------------------------------------------------------


def test_only_a_code_with_a_share_is_accepted_and_the_rest_name_a_remedy():
    refused = {code.value for code in DriftCode} - set(MEASURES)
    assert all(refusal(code) for code in refused)
    assert not any(refusal(code) for code in MEASURES)
    for code, remedy in {
        "column_dropped": "maintain snapshot",
        "row_count_changed": "maintain snapshot",
        "join_orphans_increased": "maintain snapshot",
        "definition_changed": "maintain snapshot",
        "grain_broken": "declaration",
        "unit_out_of_range": "declaration",
        "future_values": "declaration",
        "temporal_population_missing": "declaration",
        "no_relation": "repair",
        "node_failed": "repair",
        "join_no_match": "repair",
        "fully_null_column": "repair",
        "dangling_reference": "repair",
        "no_such_code": "not a maintain finding code",
    }.items():
        with pytest.raises(ValidationError, match=remedy):
            _settings({**_entry(_finding(), 0.92), "code": code})


@pytest.mark.parametrize(
    "change",
    [
        {"reason": "  "},
        {"reason": None},
        {"measured": None},
        {"measured": 92},
        {"measured": float("nan")},
        {"tolerance": -0.1},
        {"tolerance": 5},
    ],
)
def test_an_entry_that_cannot_be_judged_is_refused(change):
    with pytest.raises(ValidationError):
        _settings({**_entry(_finding(), 0.92), **change})


def test_a_fan_out_may_be_past_one_and_an_id_is_named_once():
    fan = _finding(3.0, code="row_fanout")
    assert ack.apply([fan], _settings(_entry(fan, 3.0))).acknowledged
    with pytest.raises(ValidationError, match="more than once"):
        _settings(_entry(fan, 3.0), _entry(fan, 3.0))


# --- through the commands -----------------------------------------------------------


@pytest.fixture
def releases(maintain_repo, monkeypatch: pytest.MonkeyPatch):
    """100 releases, 8 with an exception: 92% unmatched, by design."""

    monkeypatch.setattr(
        verify_mod,
        "shadow_parse",
        lambda *a, **k: {
            "available": True,
            "reason": None,
            "success": True,
            "messages": [],
        },
    )
    maintain_repo.sql(
        "CREATE TABLE releases AS SELECT i AS release_id FROM range(100) t(i)",
        "CREATE TABLE exceptions AS "
        "SELECT i AS release_id, 'n' AS note FROM range(8) t(i)",
    )
    _mart(maintain_repo, "inner")
    return maintain_repo


def _mart(repo, side: str, *, columns: dict | None = None) -> None:
    repo.sql(f"CREATE OR REPLACE TABLE {MART} AS {_SQL[side]}")
    nodes = {
        "model.maintain_test.exceptions": {
            "name": "exceptions",
            "resource_type": "model",
            "relation_name": f"{W}.exceptions",
            "compiled_code": f"select * from {W}.raw_exceptions",  # noqa: S608
        },
        f"model.maintain_test.{MART}": {
            "name": MART,
            "resource_type": "model",
            "relation_name": f"{W}.{MART}",
            "compiled_code": _SQL[side],
            "columns": {
                name: {"name": name, "config": {"meta": {"dex": meta}}}
                for name, meta in (columns or {}).items()
            },
        },
    }
    _write_artifacts(repo.project_dir, nodes=nodes, results=[])


def _ok(repo, *argv: str) -> dict:
    rc, payload = repo.dex(*argv)
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def _acknowledge(repo, *entries: dict) -> None:
    _ok(
        repo,
        *("config", "set", "maintain.acknowledged_findings"),
        *(json.dumps(list(entries)), "--confirm"),
    )


def _join(data: dict) -> dict:
    (finding,) = [f for f in data["findings"] if f["code"].startswith("join_")]
    return finding


def _joins(findings: list[dict]) -> list[str]:
    return [f["code"] for f in findings if f["code"].startswith("join_")]


def _exceptions(repo, count: int) -> None:
    repo.sql(
        "CREATE OR REPLACE TABLE exceptions AS "  # noqa: S608
        f"SELECT i AS release_id, 'n' AS note FROM range({count}) t(i)"
    )


def test_verify_moves_the_finding_beside_its_reason_until_it_moves(releases):
    before = _ok(releases, "maintain", "verify")["data"]
    assert before["acknowledged"] == []
    assert "acknowledgements_not_applied" not in before
    finding = _join(before)
    assert (finding["code"], finding["severity"]) == ("join_zero_overlap", "high")
    _acknowledge(releases, _entry(finding, finding["data"]["orphan_fraction"]))

    data = _ok(releases, "maintain", "verify")["data"]
    assert _joins(data["findings"]) == []
    (held,) = data["acknowledged"]
    assert held["finding_id"] == finding["finding_id"]
    assert held["acknowledgement"] == {
        "reason": "Exception seed; most releases have none.",
        "measured": 0.92,
        "tolerance": 0.05,
    }
    (record,) = data["join_coverage"]
    assert record["status"] == "acknowledged"
    assert record["measured"]["unmatched_rows"] == 92
    assert data["finding_count"] == len(data["findings"])

    # 98%: the same finding, past the limit.
    _exceptions(releases, 2)
    payload = _ok(releases, "maintain", "verify")
    data = payload["data"]
    assert _join(data)["finding_id"] == finding["finding_id"]
    assert data["acknowledged"] == []
    (entry,) = data["acknowledgements_not_applied"]
    assert (entry["reason_code"], entry["current"]) == ("moved", 0.98)
    assert data["join_coverage"][0]["status"] == "contradicted"
    assert any("is reported again" in w for w in payload["warnings"])

    # Nothing matches: another finding, which this entry never covered.
    _exceptions(releases, 0)
    releases.sql("INSERT INTO exceptions VALUES (-1, 'n')")
    payload = _ok(releases, "maintain", "verify")
    assert _joins(payload["data"]["findings"]) == ["join_no_match"]
    assert payload["data"]["acknowledged"] == []
    assert any("is no longer reported" in n for n in payload["data"]["notes"])


def test_a_declaration_added_later_outranks_the_acknowledgement(releases):
    finding = _join(_ok(releases, "maintain", "verify")["data"])
    _acknowledge(releases, _entry(finding, 0.92))
    _mart(
        releases,
        "inner",
        columns={"release_id": {"references": "exceptions.release_id"}},
    )
    data = _ok(releases, "maintain", "verify")["data"]
    assert _join(data)["data"]["required_by"]
    assert [e["reason_code"] for e in data["acknowledgements_not_applied"]] == [
        "declared_required"
    ]


def test_an_entry_whose_finding_is_gone_is_named_only_by_a_run_that_looked(releases):
    finding = _join(_ok(releases, "maintain", "verify")["data"])
    _acknowledge(releases, _entry(finding, 0.92))
    _exceptions(releases, 100)

    def notes(*argv: str) -> list[str]:
        payload = _ok(releases, "maintain", "verify", *argv)
        return [n for n in payload["data"]["notes"] if "no longer reported" in n]

    assert len(notes()) == 1
    assert notes(MART) == []
    # The model's SQL no longer compiled: its joins were not judged.
    _write_artifacts(releases.project_dir, nodes={}, results=[])
    assert notes() == []


def test_setting_an_entry_waits_for_a_person_and_a_bad_one_is_refused(releases):
    path = releases.root / ".dex" / "config.yml"
    path.write_text(path.read_text() + "# keep me\n")
    before = path.read_text()
    good = json.dumps([_entry(_finding(), 0.92)])
    key = "maintain.acknowledged_findings"
    _, payload = releases.dex("config", "set", key, good)
    assert payload["status"] == "needs_confirmation"
    assert path.read_text() == before
    bad = json.dumps([{**_entry(_finding(), 0.92), "code": "no_relation"}])
    _, payload = releases.dex("config", "set", key, bad, "--confirm")
    assert payload["status"] == "error"
    assert "cannot be acknowledged" in json.dumps(payload["errors"])
    assert path.read_text() == before
    _ok(releases, "config", "set", key, good, "--confirm")
    assert "# keep me" in path.read_text()
    assert yaml.safe_load(path.read_text())["maintain"]["acknowledged_findings"]


@pytest.fixture
def sparse(maintain_repo):
    """``orders.launch_event`` is NULL on 96% of rows since before the baseline."""

    maintain_repo.sql(
        "ALTER TABLE orders ADD COLUMN launch_event VARCHAR",
        "UPDATE orders SET launch_event = 'x' WHERE order_id <= 8",
    )
    maintain_repo.dex("explore", "map", "--refresh")
    maintain_repo.snapshot()
    return maintain_repo


def _null(findings: list[dict]) -> list[dict]:
    return [f for f in findings if f["code"] == "mostly_null_column"]


def test_check_takes_it_out_of_the_axis_too_and_the_stored_report_keeps_it(sparse):
    (finding,) = _null(_ok(sparse, "maintain", "check")["data"]["findings"])
    _acknowledge(sparse, _entry(finding, finding["data"]["null_fraction"]))
    for command in ("check", "grain"):
        data = _ok(sparse, "maintain", command)["data"]
        assert _null(data["findings"]) == []
        assert _null(data["axes"]["grain"]["findings"]) == []
        assert data["axes"]["grain"]["finding_count"] == len(
            data["axes"]["grain"]["findings"]
        )
        assert [a["finding_id"] for a in data["acknowledged"]] == [
            finding["finding_id"]
        ]
    stored = json.loads((sparse.root / ".dex" / "drift.json").read_text())
    assert _null(stored["axes"]["grain"]["findings"])

    # An axis that cannot report it says nothing about the entry.
    schema = _ok(sparse, "maintain", "schema")
    assert schema["data"]["acknowledged"] == []
    assert "no longer reported" not in json.dumps(schema)

    # Filled in: the full run that looked says the entry has nothing left.
    sparse.sql("UPDATE orders SET launch_event = 'x'")
    assert "no longer reported" in json.dumps(_ok(sparse, "maintain", "check"))
    assert "no longer reported" not in json.dumps(
        _ok(sparse, "maintain", "check", "orders")
    )


def test_reconcile_proposes_nothing_for_it_unless_it_is_named(sparse):
    (finding,) = _null(_ok(sparse, "maintain", "check")["data"]["findings"])

    def proposed(*argv: str) -> tuple[bool, str]:
        payload = _ok(sparse, "maintain", "reconcile", *argv)
        ids = {i for p in payload["data"]["proposals"] for i in p["finding_ids"]}
        return finding["finding_id"] in ids, json.dumps(payload["warnings"])

    open_before, _ = proposed()
    _acknowledge(sparse, _entry(finding, finding["data"]["null_fraction"]))
    for argv in ((), ("--relation", "orders")):
        found, warnings = proposed(*argv)
        assert not found
        assert "acknowledged finding(s) got no proposal" in warnings
    named, warnings = proposed("--finding", finding["finding_id"])
    assert named is open_before
    assert "got no proposal" not in warnings


def test_python_and_the_cli_return_the_same_report(releases):
    finding = _join(_ok(releases, "maintain", "verify")["data"])
    _acknowledge(releases, _entry(finding, 0.92))
    cli = _ok(releases, "maintain", "verify")["data"]
    with DexEngine.from_repo(releases.root) as engine:
        python = json.loads(json.dumps(engine.verify().data()))
    # The envelope puts a result's notes inside its data; Python has them apart.
    assert python == {k: v for k, v in cli.items() if k != "notes"}


# --- scheduled checks ---------------------------------------------------------------


def _join_entry(root: Path):
    document = json.loads((root / "target" / "manifest.json").read_text())
    claims = [c for c in verify_claims(document) if c.kind is ClaimKind.JOINS]
    engine = DexEngine.from_repo(root, result_mode="values_free")
    chosen = [c for c in claims if c.model == MART]
    (entry,) = engine.verify_codes(chosen, cadence=Cadence.SCHEDULED)
    return entry


def test_a_scheduled_check_passes_and_says_why(releases):
    manifest = releases.root / "target" / "manifest.json"
    document = json.loads(manifest.read_text())
    document.setdefault("metadata", {})["project_name"] = "maintain_test"
    for node_id, node in document["nodes"].items():
        node.update(
            unique_id=node_id,
            package_name="maintain_test",
            original_file_path=f"models/{node['name']}.sql",
        )
        node.setdefault("config", {})["materialized"] = "table"
        node["depends_on"] = {"nodes": []}
    source = "source.maintain_test.raw.releases"
    document["sources"] = {
        source: {
            "unique_id": source,
            "name": "releases",
            "resource_type": "source",
            "package_name": "maintain_test",
            "relation_name": f"{W}.releases",
        }
    }
    document["nodes"][f"model.maintain_test.{MART}"]["depends_on"] = {
        "nodes": ["model.maintain_test.exceptions", source]
    }
    manifest.write_text(json.dumps(document))
    assert _join_entry(releases.root).status.value == "failed"

    finding = _join(_ok(releases, "maintain", "verify")["data"])
    _acknowledge(releases, _entry(finding, 0.92))
    entry = _join_entry(releases.root)
    assert (entry.status.value, entry.reason, entry.passed) == (
        "passed",
        "acknowledged",
        True,
    )
    (codes,) = entry.findings
    assert codes.code == "join_zero_overlap"
    assert codes.counts["unmatched_rows"] == 92
    assert "Exception seed" not in json.dumps(entry.metadata())

    _exceptions(releases, 2)
    entry = _join_entry(releases.root)
    assert (entry.status.value, entry.reason) == ("failed", None)


def test_an_unmeasured_join_beside_an_acknowledged_one_is_not_a_pass():
    from exmergo_dex_core.maintain.verify_codes import CheckStatus, _from_records

    accepted = {"status": "acknowledged"}
    assert _from_records([accepted]) == (CheckStatus.PASSED, None)
    status, reason = _from_records(
        [accepted, {"status": "unchecked", "reason_code": "filtered_cte"}]
    )
    assert (status, reason) == (CheckStatus.UNCHECKED, "filtered_cte")


def test_two_joins_of_one_model_are_acknowledged_one_at_a_time():
    one = _finding(from_relation="a", to_relation="b")
    two = _finding(from_relation="a", to_relation="c")
    applied = ack.apply(rank_findings([one, two]), _settings(_entry(one, 0.92)))
    assert [a.finding.finding_id for a in applied.acknowledged] == [one.finding_id]
    assert [f.finding_id for f in applied.findings] == [two.finding_id]
