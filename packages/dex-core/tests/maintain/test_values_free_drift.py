"""Schema and volume drift in values-free mode, against a baseline that holds no
value (#2047). The shipped conformance suite holds the guarantee on the sentinel
warehouse; this file holds the CLI, the library and the edges to one behaviour.
"""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.cache import ColumnProfile, Dataset, Relationship
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.errors import PrerequisiteError
from exmergo_dex_core.maintain import snapshot as snapshot_mod
from exmergo_dex_core.maintain.drift import (
    DriftFinding,
    DriftReport,
    rank_findings,
    schema_drift,
)
from exmergo_dex_core.maintain.withheld import withhold_findings
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.values_free import ResultMode, ValuesFreeError, withheld_type

# Values the fixture's cached profile of `orders.status` and `customers` holds.
VALUES = ("shipped", "delivered", "returned", "2024-01-0", "2024-03-3", "122.5")


def _stored(repo) -> str:
    return (repo.root / ".dex" / "snapshot.json").read_text(encoding="utf-8")


def _pin(repo, *flags: str) -> dict:
    rc, payload = repo.dex("maintain", "snapshot", "--values-free", *flags)
    assert rc == 0 and payload["status"] == "ok", payload
    return payload


def _held(text: str) -> list[str]:
    return [value for value in VALUES if value in text]


# --- the type rule ------------------------------------------------------------


@pytest.mark.parametrize(
    ("data_type", "name", "suffix"),
    [
        ("ENUM('gold', 'silver')", "ENUM", ""),
        ("ENUM('gold', 'silver')[]", "ENUM", "[]"),
        ("ENUM('gold')[3][]", "ENUM", "[3][]"),
        ("ENUM('it''s (gold)', 'a\\', 'silver')", "ENUM", ""),
        ("STRUCT(tier ENUM('gold'), n INTEGER)", "STRUCT", ""),
        ("Enum8('gold' = 1, 'silver' = 2)", "Enum8", ""),
        ("LowCardinality(Nullable(Enum16('gold' = 1)))", "LowCardinality", ""),
        ("'gold'", "TYPE", ""),
    ],
)
def test_a_type_that_spells_values_out_is_digested(data_type, name, suffix):
    withheld = withheld_type(data_type)

    assert withheld.startswith(f"{name}(sha256:") and withheld.endswith(f"){suffix}")
    assert "gold" not in withheld and "silver" not in withheld
    assert withheld_type(withheld) == withheld
    assert withheld_type(data_type.replace("gold", "lead")) != withheld


@pytest.mark.parametrize(
    "data_type",
    ["DECIMAL(10,2)", "STRUCT(a INTEGER)", "timestamp with time zone", "VARCHAR[]"],
)
def test_any_other_type_is_kept(data_type):
    assert withheld_type(data_type) == data_type


# --- the baseline -------------------------------------------------------------


def test_a_baseline_keeps_only_reviewed_fields():
    """An allowlist: a profile field added later has to be placed here, as kept
    or as left out, before this passes."""

    left_out = {
        Dataset: {
            "columns",  # rebuilt column by column
            "values_withheld",  # set
            "key_evidence",
            "rank_score",
            "data_quality",
            "findings",
            "declaration",
            "raw_log",
        },
        ColumnProfile: {
            "data_type",  # through `withheld_type`
            "min_value",
            "max_value",
            "value_domain",
            "pii",
            "pii_overridden",
        },
        Relationship: set(),
    }
    kept = {
        Dataset: snapshot_mod._KEPT_DATASET,
        ColumnProfile: snapshot_mod._KEPT_COLUMN,
        Relationship: snapshot_mod._KEPT_RELATIONSHIP,
    }
    for model, fields in kept.items():
        assert not fields & left_out[model]
        assert fields | left_out[model] == set(model.model_fields), model.__name__


def test_the_mode_pins_no_value_from_a_full_cache(maintain_repo):
    maintain_repo.snapshot()
    assert _held(_stored(maintain_repo)), "the full baseline holds no value to strip"

    payload = _pin(maintain_repo)

    assert payload["data"]["baseline"]["values"] == "none"
    assert payload["data"]["baseline"]["from"] == "cache"
    assert payload["data"]["result_mode"] == "values_free"
    document = _stored(maintain_repo)
    assert _held(document) == []
    warehouse = json.loads(document)["warehouse"]
    assert warehouse["values_withheld"] is True
    # The counts the grain and cardinality axes compare are still there.
    orders = next(
        d for d in warehouse["datasets"] if d["identifier"].endswith("main.orders")
    )
    assert orders["candidate_keys"] == [["order_id"]]
    assert {c["name"]: c["distinct_count"] for c in orders["columns"]}["status"] == 5


def test_project_only_in_the_mode_strips_the_carried_baseline(maintain_repo):
    maintain_repo.snapshot()
    maintain_repo.sql("DROP TABLE customers")

    payload = _pin(maintain_repo, "--project-only")

    assert payload["data"]["baseline"]["carried_forward"] is True
    assert _held(_stored(maintain_repo)) == []
    # Rewritten without its values, and the outstanding drift still reported.
    rc, drift = maintain_repo.dex("maintain", "schema", "--values-free")
    assert rc == 0 and drift["data"]["baseline"]["values"] == "none"
    assert ("table_dropped", "warehouse.main.customers") in {
        (f["code"], f["identifier"]) for f in drift["data"]["findings"]
    }


def test_outside_the_mode_nothing_changes(maintain_repo):
    payload = maintain_repo.snapshot()

    assert "values" not in payload["data"]["baseline"]
    assert json.loads(_stored(maintain_repo))["warehouse"]["values_withheld"] is False
    rc, drift = maintain_repo.dex("maintain", "schema")
    assert rc == 0 and "values" not in drift["data"]["baseline"]


# --- the axes -----------------------------------------------------------------


def _drift(repo) -> None:
    repo.sql(
        "ALTER TABLE customers DROP COLUMN name",
        "ALTER TABLE customers ADD COLUMN full_name VARCHAR",
        "ALTER TABLE orders ALTER amount TYPE DECIMAL(10,2)",
        "DELETE FROM stg_orders WHERE order_id > 20",
    )


def _comparable(data: dict) -> dict:
    """The payload less when it ran, and the CLI's own next-command hint."""

    return json.loads(
        json.dumps(
            {
                **{k: v for k, v in data.items() if k != "hint"},
                "axes": {
                    axis: {**result, "run_at": None}
                    for axis, result in data["axes"].items()
                },
            }
        )
    )


@pytest.mark.parametrize("held", [False, True])
def test_the_cli_and_the_library_return_the_same_payload(maintain_repo, held):
    """One capability, two surfaces: a baseline that holds values and one that
    does not, on both axes, by flag, by pin and by per-call opt-in."""

    if held:
        maintain_repo.snapshot()
    else:
        _pin(maintain_repo)
    _drift(maintain_repo)
    pinned = DexEngine.from_repo(maintain_repo.root, result_mode="values_free")
    full = DexEngine.from_repo(maintain_repo.root)

    for axis, codes in (
        (
            "schema",
            {"column_added", "column_dropped", "column_retyped", "possible_rename"},
        ),
        ("volume", {"row_count_changed"}),
    ):
        rc, cli = maintain_repo.dex("maintain", axis, "--values-free")
        assert rc == 0, cli
        assert codes <= {f["code"] for f in cli["data"]["findings"]}
        assert cli["data"]["baseline"]["values"] == ("withheld" if held else "none")
        assert _held(json.dumps(cli)) == []
        for engine, options in ((pinned, {}), (full, {"result_mode": "values_free"})):
            result = getattr(engine, f"{axis}_drift")(**options)
            engine.close()
            assert result.result_mode is ResultMode.VALUES_FREE
            envelope = to_envelope(result)
            assert _comparable(envelope.data) == _comparable(cli["data"])
            assert envelope.warnings == cli["warnings"]


def test_the_mode_finds_what_a_full_run_finds(maintain_repo):
    maintain_repo.snapshot()
    _drift(maintain_repo)

    for axis in ("schema", "volume"):
        _, full = maintain_repo.dex("maintain", axis)
        _, reduced = maintain_repo.dex("maintain", axis, "--values-free")
        assert reduced["data"]["findings"] == full["data"]["findings"]


def test_a_stored_baseline_that_holds_values_is_reported_and_kept(maintain_repo):
    maintain_repo.snapshot()
    before = _stored(maintain_repo)

    rc, payload = maintain_repo.dex("maintain", "volume", "--values-free")

    assert rc == 0 and payload["data"]["baseline"]["values"] == "withheld"
    assert any("--project-only --values-free" in w for w in payload["warnings"])
    assert _stored(maintain_repo) == before


def test_an_enum_is_compared_by_digest_in_the_mode_and_out_of_it(maintain_repo):
    maintain_repo.sql("CREATE TABLE members (id INTEGER, tier ENUM('gold', 'silver'))")
    rc, _ = maintain_repo.dex("explore", "map", "--full")
    assert rc == 0
    _pin(maintain_repo)
    assert "gold" not in _stored(maintain_repo)

    def retyped(*flags: str) -> list[dict]:
        rc, payload = maintain_repo.dex("maintain", "schema", *flags)
        assert rc == 0, payload
        return [f for f in payload["data"]["findings"] if f["code"] == "column_retyped"]

    # A digested baseline is no false retype, on either side of the mode.
    assert retyped("--values-free") == retyped() == []

    maintain_repo.sql("ALTER TABLE members ALTER tier TYPE ENUM('gold', 'lead')")
    (finding,) = retyped("--values-free")
    assert finding["data"]["type_before"].startswith("ENUM(sha256:")
    assert finding["data"]["type_before"] != finding["data"]["type_after"]
    report = (maintain_repo.root / ".dex" / "drift.json").read_text(encoding="utf-8")
    assert "gold" not in json.dumps(finding) + report
    assert len(retyped()) == 1


def test_a_digested_type_still_reads_as_a_rename():
    def one(name: str, data_type: str) -> list[Dataset]:
        columns = [ColumnProfile(name=name, data_type=data_type)]
        return [Dataset(identifier="db.main.t", columns=columns)]

    enum = "ENUM('gold')"
    snap = snapshot_mod.Snapshot(
        created_at="2026-01-01T00:00:00+00:00",
        warehouse=snapshot_mod.WarehouseBaseline(
            datasets=one("tier", withheld_type(enum))
        ),
    )

    findings = schema_drift(one("tier_name", enum), snap)

    assert "possible_rename" in {f.code for f in findings}


def test_a_name_nothing_matches_is_named_in_the_mode(maintain_repo):
    _pin(maintain_repo)

    rc, payload = maintain_repo.dex("maintain", "schema", "nope", "--values-free")

    assert rc == 1 and payload["reason"] == "request"
    assert "nope" in json.dumps(payload["errors"])


@pytest.mark.parametrize("document", ["snapshot", "cache"])
@pytest.mark.parametrize("command", ["schema", "volume", "snapshot"])
def test_an_unreadable_document_quotes_nothing(
    maintain_repo, monkeypatch, document, command
):
    """A backend's parse error can quote the document: neither the refusal's
    words nor the exceptions it carries hold it, on either surface."""

    from exmergo_dex_core.storage import FilesystemStore

    if (document, command) == ("snapshot", "snapshot"):
        flags, options = ["--project-only"], {"project_only": True}
    else:
        flags, options = [], {}
    _pin(maintain_repo)

    def corrupt(self):
        raise ValueError("cannot parse 'shipped'")

    monkeypatch.setattr(FilesystemStore, f"load_{document}", corrupt)

    rc, payload = maintain_repo.dex("maintain", command, *flags, "--values-free")
    assert rc == 1 and payload["reason"] == "prerequisite", payload
    assert "shipped" not in json.dumps(payload)
    assert "Re-run" in json.dumps(payload["errors"])

    engine = DexEngine.from_repo(maintain_repo.root, result_mode="values_free")
    method = command if command == "snapshot" else f"{command}_drift"
    with pytest.raises(PrerequisiteError) as refused:
        getattr(engine, method)(**options)
    assert "shipped" not in str(refused.value)
    assert refused.value.__cause__ is None and refused.value.__context__ is None

    # Outside the mode the words that say what is wrong are kept.
    rc, payload = maintain_repo.dex("maintain", command, *flags)
    assert rc == 1 and "shipped" in json.dumps(payload["errors"])


def test_a_project_that_cannot_be_read_is_said_without_its_words(
    maintain_repo, monkeypatch
):
    from exmergo_dex_core.errors import ProjectError

    _pin(maintain_repo)

    def broken(self):
        raise ProjectError("models/x.yml: unexpected 'shipped'")

    monkeypatch.setattr(DexEngine, "maintain_project", broken)

    for command in ("schema", "snapshot"):
        rc, payload = maintain_repo.dex("maintain", command, "--values-free")
        assert rc == 0, payload
        assert "shipped" not in json.dumps(payload)
        assert any("withheld in values-free mode" in w for w in payload["warnings"])


def test_the_scanning_axes_and_reconcile_stay_refused(maintain_repo):
    _pin(maintain_repo)
    engine = DexEngine.from_repo(maintain_repo.root, result_mode="values_free")

    for command in ("check", "grain", "semantic", "reconcile"):
        rc, payload = maintain_repo.dex("maintain", command, "--values-free")
        assert rc == 1 and payload["data"]["code"] == "command_not_values_free"
        method = f"{command}_drift" if command in ("grain", "semantic") else command
        with pytest.raises(ValuesFreeError):
            getattr(engine, method)()


# --- what a finding keeps -----------------------------------------------------


def _vendor_finding(**data) -> DriftFinding:
    return DriftFinding.builtin(
        axis="schema",
        code="declared_type_conflict",
        identifier="warehouse.main.orders",
        column="status",
        detail="cube 'orders' filters status = 'shipped'",
        data=data,
    )


def test_a_field_nobody_reviewed_is_left_out_and_named():
    (reduced,) = withhold_findings(
        [
            _vendor_finding(
                semantic_model="orders",
                warehouse_type="ENUM('shipped')",
                remedy="set filter to status = 'shipped'",
                removal={"filters": ["status = 'shipped'"]},
            )
        ]
    )

    assert "shipped" not in reduced.model_dump_json()
    assert reduced.data["withheld_fields"] == ["remedy", "removal"]
    assert reduced.data["semantic_model"] == "orders"
    assert reduced.data["warehouse_type"].startswith("ENUM(sha256:")
    assert (reduced.identifier, reduced.column) == ("warehouse.main.orders", "status")


def test_reconcile_never_edits_from_a_reduced_finding(maintain_repo):
    _pin(maintain_repo)
    store = DexEngine.from_repo(maintain_repo.root).store
    (reduced,) = withhold_findings([_vendor_finding(removal={"whole_model": True})])
    report = DriftReport(
        connector="duckdb",
        snapshot_created_at=store.load_snapshot().created_at,
        axes={"schema": {"run_at": "2026-01-01T00:00:00+00:00", "findings": [reduced]}},
    )
    store.save_drift(report)

    rc, payload = maintain_repo.dex("maintain", "reconcile")

    assert rc == 0, payload
    (proposal,) = payload["data"]["proposals"]
    assert proposal["kind"] == "advisory"
    assert "outside the mode" in proposal["action"] and "removal" in proposal["action"]


def test_a_digested_type_never_loses_a_pii_flag():
    """A struct holding text beside an enum is text to the detector, and its
    digest no longer says so."""

    from exmergo_dex_core.maintain.reconcile import _added_column

    whole = "STRUCT(v VARCHAR, tier ENUM('gold'))"

    def flagged(column: str, data_type: str) -> bool:
        finding = DriftFinding.builtin(
            axis="schema",
            code="column_added",
            identifier="db.main.t",
            column=column,
            detail="",
            data={"data_type": data_type},
        )
        return _added_column("db.main.t", finding, None).pii is not None

    for column in ("email", "full_name", "phone_number", "notes", "address"):
        assert flagged(column, withheld_type(whole)) >= flagged(column, whole), column
    assert flagged("email", withheld_type(whole))


def test_reconcile_follows_a_values_free_run(maintain_repo):
    """`.dex/drift.json` is the drift report whichever mode wrote it."""

    _pin(maintain_repo)
    maintain_repo.sql("ALTER TABLE customers ADD COLUMN segment VARCHAR")
    rc, _ = maintain_repo.dex("maintain", "schema", "--values-free")
    assert rc == 0

    rc, payload = maintain_repo.dex("maintain", "reconcile")

    assert rc == 0, payload
    assert "column_added" in {p["finding_code"] for p in payload["data"]["proposals"]}


def test_a_finding_has_one_identity_in_the_mode_and_out_of_it(maintain_repo):
    """Computed before anything is withheld, so a host that reads both modes
    recognises the finding (#2046)."""

    maintain_repo.snapshot()
    _drift(maintain_repo)
    for axis in ("schema", "volume"):
        ids = []
        for flags in ((), ("--values-free",)):
            _, payload = maintain_repo.dex("maintain", axis, *flags)
            ids.append({f["finding_id"] for f in payload["data"]["findings"]})
        assert ids[0] and ids[0] == ids[1]

    finding = _vendor_finding(element="fields['status']", semantic_model="sales")
    (held,) = withhold_findings([finding])
    assert "element" in held.data["withheld_fields"]
    assert held.finding_id == finding.finding_id


def test_findings_that_differ_only_in_what_is_withheld_are_both_kept():
    """A provider's own code, whose two findings share an identity: withholding
    makes them read alike, and neither may be dropped for it."""

    pair = [
        DriftFinding(
            axis="schema",
            code="external_check",
            identifier="warehouse.main.orders",
            detail=f"rule {rule}",
            data={"rule": rule},
        )
        for rule in ("a", "b")
    ]
    ids = [f.finding_id for f in rank_findings(pair)]
    held = rank_findings(withhold_findings(pair))
    assert held[0].detail == held[1].detail
    assert [f.finding_id for f in held] == ids and len(set(ids)) == 2
