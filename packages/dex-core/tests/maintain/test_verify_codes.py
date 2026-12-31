"""``maintain verify``, one entry of codes and counts per claim (#1728).

The claims read from a manifest (:mod:`exmergo_dex_core.verify_claims`) and what
:func:`~exmergo_dex_core.maintain.verify_codes.verify_codes` establishes about
each: on DuckDB, against a real file and a hand-written manifest; on BigQuery,
the fake client behind a real adapter and a real cost gate, so the ledger rows
are the ones a run books. The same through Dagster is
``tests/orchestration/test_verify_checks.py``.

Each guarantee is a pair where it can be: a case built to break it, which must
fail, and one built to hold it, which must pass.
"""

from __future__ import annotations

import copy
import json
import typing
from enum import Enum
from pathlib import Path
from typing import Any

import pytest
from pydantic import Field

from exmergo_dex_core import DexEngine
from exmergo_dex_core.config import Budget, DexConfig
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.maintain import diagnosis_codes as dc
from exmergo_dex_core.maintain import verify_codes as vc
from exmergo_dex_core.storage import FilesystemStore
from exmergo_dex_core.transform.claims import claim_id
from exmergo_dex_core.values_free import ResultMode
from exmergo_dex_core.verify_claims import (
    Cadence,
    ClaimKind,
    VerifyClaim,
    verify_claims,
)

duckdb = pytest.importorskip("duckdb")

PROJECT = "shop"
#: Written into the warehouse so a test can look for it in every entry.
SENTINEL = "SENTINEL-carrier-7f3a"
#: An out-of-range fraction a unit finding would state as its maximum.
PLANTED_MAX = 7.123456


# --- a project: a manifest Dex reads, a DuckDB file it reads it against ---------


def _relation(name: str, schema: str = "main") -> str:
    return f'"warehouse"."{schema}"."{name}"'


def _column(name: str, *, data_type: str | None = None, dex: dict | None = None):
    column: dict[str, Any] = {"name": name, "config": {"meta": {}}}
    if data_type is not None:
        column["data_type"] = data_type
    if dex is not None:
        column["config"]["meta"]["dex"] = dex
    return column


def _model(
    name: str,
    *,
    sql: str,
    depends_on: list[str],
    columns: list[dict] | None = None,
    dex: dict | None = None,
    path: str | None = None,
    materialized: str = "table",
) -> dict:
    return {
        "unique_id": f"model.{PROJECT}.{name}",
        "name": name,
        "resource_type": "model",
        "package_name": PROJECT,
        "original_file_path": path or f"models/{name}.sql",
        "relation_name": _relation(name),
        "compiled_code": sql,
        "depends_on": {"nodes": depends_on},
        "config": {"materialized": materialized, "meta": {"dex": dex or {}}},
        "columns": {c["name"]: c for c in columns or []},
    }


def _manifest(
    *,
    freshness: dict | None = None,
    share_unit: str = "fraction",
    ghost: bool = False,
) -> dict:
    source = {
        "unique_id": f"source.{PROJECT}.raw.items",
        "name": "items",
        "resource_type": "source",
        "package_name": PROJECT,
        "relation_name": _relation("items", "raw"),
    }
    columns = [
        _column("item_id", data_type="integer"),
        _column("carrier"),
        _column("share", dex={"unit": share_unit}),
        _column(
            "loaded_at",
            dex={"role": "time", **({"freshness": freshness} if freshness else {})},
        ),
    ]
    if ghost:
        # Documented, never built: the column contract's defect.
        columns.append(_column("ghost"))
    fct = _model(
        "fct_items",
        sql=f"select * from {_relation('items', 'raw')}",  # noqa: S608
        depends_on=[source["unique_id"]],
        columns=columns,
        dex={"grain": ["item_id"]},
    )
    return {
        "metadata": {"project_name": PROJECT},
        "nodes": {fct["unique_id"]: fct},
        "sources": {source["unique_id"]: source},
    }


def _project(
    tmp_path: Path, manifest: dict, *, share: float = 0.5
) -> tuple[Path, Path]:
    root = tmp_path / "project"
    root.mkdir()
    (root / "dbt_project.yml").write_text(f"name: {PROJECT}\nversion: '1.0'\n")
    (root / "target").mkdir()
    (root / "target" / "manifest.json").write_text(json.dumps(manifest))
    warehouse = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(warehouse))
    con.execute("CREATE SCHEMA raw")
    for schema, name in (("raw", "items"), ("main", "fct_items")):
        con.execute(
            f"CREATE TABLE {schema}.{name} (item_id INTEGER, carrier VARCHAR, "
            "share DOUBLE, loaded_at TIMESTAMP)"
        )
        con.execute(
            f"INSERT INTO {schema}.{name} SELECT range, '{SENTINEL}-' || range, "  # noqa: S608
            f"{share}, TIMESTAMP '2020-01-01' FROM range(1, 51)"
        )
    con.execute(f"UPDATE main.fct_items SET share = {PLANTED_MAX} WHERE item_id = 1")  # noqa: S608
    con.close()
    return root, warehouse


def _engine(root: Path, warehouse: Path, **config: Any) -> DexEngine:
    return DexEngine(
        config=DexConfig(connector="duckdb", duckdb={"path": str(warehouse)}, **config),
        repo_root=str(root),
        store=FilesystemStore(root),
        result_mode=ResultMode.VALUES_FREE,
        confirmed=True,
    )


def _claim(claims: list[VerifyClaim], kind: ClaimKind, column: str | None = None):
    (found,) = [c for c in claims if c.kind is kind and c.column == column]
    return found


def _run(
    root: Path, warehouse: Path, manifest: dict, cadence: Cadence, **config: Any
) -> dict[tuple[str, str | None], vc.VerifyCheckCodes]:
    claims = verify_claims(manifest)
    entries = _engine(root, warehouse, **config).verify_codes(claims, cadence=cadence)
    chosen = [c for c in claims if c.cadence is cadence]
    assert len(entries) == len(chosen)
    return {(e.kind.value, e.column): e for e in entries}


# --- the claims --------------------------------------------------------------------


def test_each_kind_runs_at_its_cadence():
    claims = verify_claims(_manifest(freshness={"max_lag": "6h", "basis": "capture"}))
    kinds = {(c.kind, c.cadence) for c in claims}
    assert (ClaimKind.RELATION, Cadence.MATERIALIZATION) in kinds
    assert (ClaimKind.COLUMNS, Cadence.MATERIALIZATION) in kinds
    assert (ClaimKind.ROW_POPULATION, Cadence.MATERIALIZATION) in kinds
    assert (ClaimKind.GRAIN, Cadence.SCHEDULED) in kinds
    assert (ClaimKind.UNIT, Cadence.SCHEDULED) in kinds
    assert (ClaimKind.FRESHNESS, Cadence.SCHEDULED) in kinds
    # One parent: no join to cover.
    assert ClaimKind.JOINS not in {c.kind for c in claims}


def test_moving_a_models_file_keeps_every_claim():
    manifest = _manifest(freshness={"max_lag": "6h", "basis": "capture"})
    moved = copy.deepcopy(manifest)
    for node in moved["nodes"].values():
        node["original_file_path"] = "models/marts/elsewhere/fct_items.sql"
        node["path"] = "marts/elsewhere/fct_items.sql"
    assert [c.claim for c in verify_claims(moved)] == [
        c.claim for c in verify_claims(manifest)
    ]


def test_changing_a_declared_fact_rekeys_that_claim_and_only_that_one():
    before = verify_claims(_manifest(freshness={"max_lag": "6h", "basis": "capture"}))
    after = verify_claims(_manifest(freshness={"max_lag": "12h", "basis": "capture"}))
    changed = {b.kind for b, a in zip(before, after, strict=True) if b.claim != a.claim}
    assert changed == {ClaimKind.FRESHNESS}


def test_a_claim_never_equals_the_claim_of_the_test_dex_rendered_for_the_fact():
    claims = verify_claims(_manifest())
    grain = _claim(claims, ClaimKind.GRAIN)
    rendered = claim_id("fct_items", "grain", ["item_id"], {"check": "unique"})
    assert grain.claim != rendered


def _with_filters(*filters: dict) -> dict:
    manifest = _manifest()
    node = manifest["nodes"][f"model.{PROJECT}.fct_items"]
    node["config"]["meta"]["dex"]["population"] = {"filters": list(filters)}
    return manifest


def test_a_literal_s_case_is_part_of_its_claim():
    # The break: a claim id that folded the literal would read these as one.
    upper = verify_claims(_with_filters({"column": "carrier", "excludes": ["Paid"]}))
    lower = verify_claims(_with_filters({"column": "carrier", "excludes": ["paid"]}))
    assert (
        _claim(upper, ClaimKind.POPULATION_FILTER, "carrier").claim
        != _claim(lower, ClaimKind.POPULATION_FILTER, "carrier").claim
    )
    # The hold: a model's label is still folded, as every claim folds a name.
    renamed = verify_claims(_with_filters({"column": "Carrier", "excludes": ["Paid"]}))
    assert (
        _claim(renamed, ClaimKind.POPULATION_FILTER, "Carrier").claim
        == _claim(upper, ClaimKind.POPULATION_FILTER, "carrier").claim
    )


def test_a_parent_named_in_another_case_is_the_same_claim():
    def parent(model: str) -> list[VerifyClaim]:
        manifest = _manifest()
        node = manifest["nodes"][f"model.{PROJECT}.fct_items"]
        node["config"]["meta"]["dex"]["population"] = {
            "parent": {"model": model, "key": {"item_id": "ITEM_ID"}}
        }
        return verify_claims(manifest)

    assert (
        _claim(parent("stg_items"), ClaimKind.POPULATION_PARENT).claim
        == _claim(parent("STG_ITEMS"), ClaimKind.POPULATION_PARENT).claim
    )
    # The pair: another parent is another claim.
    assert (
        _claim(parent("stg_items"), ClaimKind.POPULATION_PARENT).claim
        != _claim(parent("raw_items"), ClaimKind.POPULATION_PARENT).claim
    )


def test_a_model_reading_two_relations_has_a_join_claim():
    manifest = _manifest()
    node = manifest["nodes"][f"model.{PROJECT}.fct_items"]
    other = {
        "unique_id": f"source.{PROJECT}.raw.carriers",
        "name": "carriers",
        "resource_type": "source",
        "relation_name": _relation("carriers", "raw"),
    }
    manifest["sources"][other["unique_id"]] = other
    node["depends_on"]["nodes"].append(other["unique_id"])
    assert ClaimKind.JOINS in {c.kind for c in verify_claims(manifest)}


def test_an_ephemeral_model_and_a_packages_model_carry_no_claim():
    manifest = _manifest()
    node = manifest["nodes"][f"model.{PROJECT}.fct_items"]
    ephemeral = copy.deepcopy(node)
    ephemeral["config"]["materialized"] = "ephemeral"
    packaged = copy.deepcopy(node)
    packaged["package_name"] = "elementary"
    for changed in (ephemeral, packaged):
        manifest["nodes"] = {node["unique_id"]: changed}
        assert verify_claims(manifest) == []


# --- the free classes, after a materialization --------------------------------------


def test_a_model_matching_its_contract_passes_the_free_classes(tmp_path: Path):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    found = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)
    assert set(found) == {
        ("relation", None),
        ("columns", None),
        ("row_population", None),
    }
    for entry in found.values():
        assert (entry.status, entry.passed) == (vc.CheckStatus.PASSED, True), entry
        assert entry.lock_scope == "host"
        assert entry.paradigm is Paradigm.FREE_LOCAL


def test_a_documented_column_missing_is_a_column_missing_error(tmp_path: Path):
    manifest = _manifest(ghost=True)
    root, warehouse = _project(tmp_path, manifest)
    entry = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)[("columns", None)]
    assert entry.status is vc.CheckStatus.FAILED
    assert not entry.passed
    (finding,) = entry.findings
    assert (finding.code, finding.severity, finding.columns) == (
        "column_missing",
        vc.Severity.HIGH,
        ("ghost",),
    )
    assert entry.high


def test_a_model_never_built_fails_its_relation_and_never_passes_the_rest(
    tmp_path: Path,
):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    con = duckdb.connect(str(warehouse))
    con.execute("DROP TABLE main.fct_items")
    con.close()
    found = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)
    assert all(e.relation is None and e.reason for e in found.values())
    assert found[("relation", None)].status is vc.CheckStatus.FAILED
    assert [f.code for f in found[("relation", None)].findings] == ["no_relation"]
    for key in (("columns", None), ("row_population", None)):
        assert found[key].status is vc.CheckStatus.UNCHECKED
        assert not found[key].passed


def test_the_free_cadence_runs_none_of_the_paid_classes(tmp_path: Path):
    # The planted maximum breaks the unit claim; the free cadence never sees it.
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    found = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)
    assert all(e.cadence is Cadence.MATERIALIZATION for e in found.values())
    assert not any(
        f.code == "unit_out_of_range" for e in found.values() for f in e.findings
    )


# --- the paid classes, in the scheduled job ----------------------------------------


def test_each_filter_list_on_one_column_is_judged_on_its_own(tmp_path: Path):
    # Carriers are 'carrier-0' .. 'carrier-6': one list holds them all, the
    # other only one, so only the second is contradicted.
    every = [f"{SENTINEL}-{i}" for i in range(1, 51)]
    manifest = _with_filters(
        {"column": "carrier", "includes": every},
        {"column": "carrier", "includes": [f"{SENTINEL}-1"]},
    )
    root, warehouse = _project(tmp_path, manifest)
    claims = [
        c for c in verify_claims(manifest) if c.kind is ClaimKind.POPULATION_FILTER
    ]
    entries = _engine(root, warehouse).verify_codes(claims, cadence=Cadence.SCHEDULED)
    assert sorted(e.status.value for e in entries) == ["failed", "passed"]
    (failed,) = [e for e in entries if e.status is vc.CheckStatus.FAILED]
    (claim,) = [c for c in claims if c.claim == failed.claim]
    assert claim.values is not None and len(every) > 1


def test_a_claim_the_judged_manifest_no_longer_states_is_unchecked(tmp_path: Path):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    stale = verify_claims(_manifest(share_unit="percent"))
    entries = _engine(root, warehouse).verify_codes(stale, cadence=Cadence.SCHEDULED)
    unit = next(e for e in entries if e.kind is ClaimKind.UNIT)
    assert unit.relation is None
    assert (unit.status, unit.reason) == (vc.CheckStatus.UNCHECKED, "claim_changed")
    # The pair: the claims the manifest states are judged.
    held = _engine(root, warehouse).verify_codes(
        verify_claims(manifest), cadence=Cadence.SCHEDULED
    )
    assert all(e.reason != "claim_changed" for e in held)


def test_a_parent_population_keeps_the_filters_that_decide_eligibility():
    from exmergo_dex_core.maintain.commands import _only_selected
    from exmergo_dex_core.maintain.declared_facts import (
        DeclaredModel,
        ParentRule,
        PopulationRule,
    )

    model = DeclaredModel(
        model="fct_items",
        unique_id=f"model.{PROJECT}.fct_items",
        relation=_relation("fct_items"),
        units=(("share", "fraction"),),
        filters=(PopulationRule("carrier", excludes=("x",)),),
        parent=ParentRule(
            model="stg_items", relation=None, key=(("item_id", "item_id"),)
        ),
    )
    kept = _only_selected(model, frozenset({"parent_population"}))
    assert kept.filters == model.filters and kept.units == ()
    # The pair: with no parent chosen, an unchosen filter class goes.
    assert _only_selected(model, frozenset({"unit"})).filters == ()


def test_a_broken_unit_fails_and_a_held_grain_passes(tmp_path: Path):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    found = _run(root, warehouse, manifest, Cadence.SCHEDULED)
    unit = found[("unit", "share")]
    assert unit.status is vc.CheckStatus.FAILED
    assert [f.code for f in unit.findings] == ["unit_out_of_range"]
    assert found[("grain", None)].status is vc.CheckStatus.PASSED


def test_a_unit_that_holds_passes_only_because_it_was_measured(tmp_path: Path):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    con = duckdb.connect(str(warehouse))
    con.execute("UPDATE main.fct_items SET share = 0.5")
    con.close()
    assert (
        _run(root, warehouse, manifest, Cadence.SCHEDULED)[("unit", "share")].status
        is vc.CheckStatus.PASSED
    )
    # The break: a unit column with no value is never read as a pass.
    con = duckdb.connect(str(warehouse))
    con.execute("UPDATE main.fct_items SET share = NULL")
    con.close()
    entry = _run(root, warehouse, manifest, Cadence.SCHEDULED)[("unit", "share")]
    assert entry.status is vc.CheckStatus.UNCHECKED
    assert not entry.passed


@pytest.mark.parametrize(
    ("basis", "severity", "high"),
    [("business", vc.Severity.MEDIUM, False), ("capture", vc.Severity.HIGH, True)],
)
def test_a_missed_deadline_is_a_warn_on_business_time_and_an_error_on_capture(
    tmp_path: Path, basis: str, severity: vc.Severity, high: bool
):
    # Every row is years old, and a midnight deadline has always passed.
    freshness = {"deadline": "00:00", "timezone": "UTC", "basis": basis}
    manifest = _manifest(freshness=freshness)
    root, warehouse = _project(tmp_path, manifest)
    entry = _run(root, warehouse, manifest, Cadence.SCHEDULED)[
        ("deadline", "loaded_at")
    ]
    assert entry.status is vc.CheckStatus.FAILED
    (finding,) = entry.findings
    assert (finding.code, finding.severity, finding.reason) == (
        "deadline_missed",
        severity,
        "not_today",
    )
    assert entry.high is high


def test_a_not_future_is_its_own_claim_with_counts_only(tmp_path: Path):
    def manifest(rule) -> dict:
        out = _manifest(freshness={"max_lag": "6h", "basis": "capture"})
        [model] = out["nodes"].values()
        dex = model["columns"]["loaded_at"]["config"]["meta"]["dex"]
        dex["not_future"] = rule
        return out

    stated = manifest({"timezone": "Europe/Rome", "tolerance": "5m"})
    root, warehouse = _project(tmp_path, stated)
    held = _run(root, warehouse, stated, Cadence.SCHEDULED)
    assert held[("not_future", "loaded_at")].status is vc.CheckStatus.PASSED
    con = duckdb.connect(str(warehouse))
    con.execute(
        "UPDATE main.fct_items SET loaded_at = TIMESTAMP '9999-12-31' WHERE item_id = 1"
    )
    con.close()
    found = _run(root, warehouse, stated, Cadence.SCHEDULED)
    entry = found[("not_future", "loaded_at")]
    assert entry.status is vc.CheckStatus.FAILED
    (finding,) = entry.findings
    assert finding.code == "future_values"
    assert finding.counts["future_rows"] == 1
    assert "9999" not in str(entry.metadata())
    # The one future row makes the stale column read as fresh: two verdicts.
    freshness_entry = found[("freshness", "loaded_at")]
    assert freshness_entry.status is vc.CheckStatus.PASSED
    assert freshness_entry.reason == "ahead_of_clock"
    assert freshness_entry.ahead_of_clock_count == 1
    assert "9999" not in str(freshness_entry.metadata())

    kind = ClaimKind.NOT_FUTURE
    claim = _claim(verify_claims(stated), kind, "loaded_at").claim
    same = manifest({"timezone": "Europe/Rome", "tolerance": "300s"})
    moved = manifest({"timezone": "UTC", "tolerance": "5m"})
    assert _claim(verify_claims(same), kind, "loaded_at").claim == claim
    assert _claim(verify_claims(moved), kind, "loaded_at").claim != claim


def test_an_exceeded_freshness_carries_its_limit_beside_its_lag(tmp_path: Path):
    """An entry says by how much the limit was missed, not only that it was (#2220)."""

    stated = _manifest(freshness={"max_lag": "6h", "basis": "capture"})
    root, warehouse = _project(tmp_path, stated)
    con = duckdb.connect(str(warehouse))
    con.execute("UPDATE main.fct_items SET loaded_at = now() - INTERVAL 2 DAY")
    con.close()

    entry = _run(root, warehouse, stated, Cadence.SCHEDULED)[("freshness", "loaded_at")]

    assert entry.status is vc.CheckStatus.FAILED
    (finding,) = entry.findings
    assert finding.code == "freshness_exceeded"
    assert finding.counts["max_lag_seconds"] == 6 * 3600
    assert finding.counts["lag_seconds"] > finding.counts["max_lag_seconds"]


# --- the budget gate on a billed connector ----------------------------------------


def _billed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        DexEngine, "paradigm", property(lambda self: Paradigm.BYTES_SCANNED)
    )


def test_with_no_committed_ceiling_a_paid_class_reads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    _billed(monkeypatch)
    engine = _engine(root, warehouse)
    opened: list[Any] = []
    monkeypatch.setattr(engine, "_adapter", lambda *a, **k: opened.append(a))
    entries = engine.verify_codes(verify_claims(manifest), cadence=Cadence.SCHEDULED)
    assert entries
    for entry in entries:
        assert (entry.status, entry.reason) == (
            vc.CheckStatus.UNCHECKED,
            "no_committed_budget",
        )
        assert not entry.passed
    assert opened == []
    assert not (root / ".dex" / "spend.jsonl").exists()


def test_with_no_committed_ceiling_the_free_classes_still_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    _billed(monkeypatch)
    entries = _engine(root, warehouse).verify_codes(
        verify_claims(manifest), cadence=Cadence.MATERIALIZATION
    )
    relation = next(e for e in entries if e.kind is ClaimKind.RELATION)
    assert relation.status is vc.CheckStatus.PASSED


MB = 1024 * 1024
BQ_RELATION = "`test-proj`.`marts`.`fct_items`"


def _bq_manifest() -> dict:
    manifest = _manifest()
    node = manifest["nodes"][f"model.{PROJECT}.fct_items"]
    node["relation_name"] = BQ_RELATION
    node["compiled_code"] = "select * from `test-proj`.`raw`.`items`"
    manifest["sources"][f"source.{PROJECT}.raw.items"]["relation_name"] = (
        "`test-proj`.`raw`.`items`"
    )
    return manifest


class _UnreadableLedgerStore(FilesystemStore):
    def spend_since(self, *args: Any, **kwargs: Any) -> Any:
        raise OSError("the ledger's disk went away")


def _bq_engine(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    ceiling: float | None,
    store_class: type[FilesystemStore] = FilesystemStore,
    session_undecided: bool = False,
) -> tuple[DexEngine, Path]:
    from fakes.bigquery import FakeBigQueryClient, FakeTable
    from google.cloud import bigquery

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget
    from exmergo_dex_core.guards.cost_guard import CostGate, ledger_field, utc_day_start

    root = tmp_path / "project"
    root.mkdir()
    (root / "dbt_project.yml").write_text(f"name: {PROJECT}\nversion: '1.0'\n")
    (root / "target").mkdir()
    (root / "target" / "manifest.json").write_text(json.dumps(_bq_manifest()))
    store = store_class(root)
    schema = [
        bigquery.SchemaField("item_id", "INTEGER"),
        bigquery.SchemaField("carrier", "STRING"),
        bigquery.SchemaField("share", "FLOAT"),
        bigquery.SchemaField("loaded_at", "TIMESTAMP"),
    ]

    def resolve(sql: str) -> list[dict[str, Any]]:
        # The declared-fact statement's own answer: 50 rows, the share column
        # all within 0 to 1, a unique grain.
        return [
            {
                "dex_rows": 50,
                "dex_grain": 50,
                "dex_n_0": 50,
                "dex_min_0": 0.5,
                "dex_max_0": 0.5,
                "dex_out_0": 0,
            }
        ]

    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id=dataset,
                table_id=name,
                schema=schema,
                num_rows=50,
                num_bytes=20 * MB,
            )
            for dataset, name in (("marts", "fct_items"), ("raw", "items"))
        ],
        row_resolver=resolve,
    )

    def opener(self: DexEngine, command: Any = None, **_: Any) -> Any:
        gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=float(self.budget or 0) or None,
            session_ceiling=None,
            session_spent=lambda: store.spend_since(
                utc_day_start(),
                field=ledger_field(Paradigm.BYTES_SCANNED),
                connector="bigquery",
            ),
            confirmed=True,
            connector="bigquery",
            command=str(command),
            record=store.append_spend_log,
            lock=store.spend_lock,
            # A committed config with no cumulative-ceiling decision in it:
            # the gate's one-time ask, which only a person answers.
            config_path=config_path if session_undecided else None,
        )
        held = self._adapter_instance
        if held is None:
            held = BigQueryAdapter(
                project="test-proj",
                cost_gate=gate,
                target=BigQueryTarget(),
                client=client,
                principal_type="user",
            )
            self._adapter_instance = held
        else:
            held.cost_gate.settle()
            held.cost_gate = gate
        return held

    config_path = root / ".dex" / "config.yml"
    config_path.parent.mkdir(exist_ok=True)
    config_path.write_text("connector: bigquery\n")
    monkeypatch.setattr(DexEngine, "_adapter", opener)
    engine = DexEngine(
        config=DexConfig(connector="bigquery", budget=Budget(ceiling=ceiling)),
        repo_root=str(root),
        result_mode=ResultMode.VALUES_FREE,
        store=store,
        confirmed=True,
    )
    return engine, root


def _settlements(root: Path) -> list[dict[str, Any]]:
    path = root / ".dex" / "spend.jsonl"
    if not path.is_file():
        return []
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return [r for r in rows if r.get("entry") == "settlement"]


def _unit_claims() -> list[VerifyClaim]:
    return [
        c
        for c in verify_claims(_bq_manifest())
        if c.kind in (ClaimKind.UNIT, ClaimKind.GRAIN)
    ]


def test_on_a_billed_connector_with_no_ceiling_the_ledger_is_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, root = _bq_engine(tmp_path, monkeypatch, ceiling=None)
    entries = engine.verify_codes(_unit_claims(), cadence=Cadence.SCHEDULED)
    assert {(e.status, e.reason) for e in entries} == {
        (vc.CheckStatus.UNCHECKED, "no_committed_budget")
    }
    assert _settlements(root) == []


def test_on_a_billed_connector_with_a_committed_ceiling_a_paid_class_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, root = _bq_engine(tmp_path, monkeypatch, ceiling=float(500 * MB))
    entries = engine.verify_codes(_unit_claims(), cadence=Cadence.SCHEDULED)
    unit = next(e for e in entries if e.kind is ClaimKind.UNIT)
    assert unit.status is vc.CheckStatus.PASSED, unit
    assert unit.paradigm is Paradigm.BYTES_SCANNED
    # The store's reach, recorded, never a reason to block (#1727).
    assert unit.lock_scope == "host"
    settled = _settlements(root)
    assert settled, "the paid statement booked no ledger row"
    assert {row["command"] for row in settled} == {"maintain verify"}


def test_an_undecided_session_ceiling_leaves_a_paid_class_unchecked_by_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # The break: the one-time ask, which no run may answer, read as an offer.
    engine, root = _bq_engine(
        tmp_path, monkeypatch, ceiling=float(500 * MB), session_undecided=True
    )
    entries = engine.verify_codes(_unit_claims(), cadence=Cadence.SCHEDULED)
    assert {(e.status, e.reason) for e in entries} == {
        (vc.CheckStatus.UNCHECKED, "session_ceiling_undecided")
    }
    assert _settlements(root) == []


def test_declining_paid_work_runs_no_paid_statement_on_any_axis(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.maintain.commands import verify
    from exmergo_dex_core.values_free import reduced_scope

    engine, root = _bq_engine(tmp_path, monkeypatch, ceiling=float(500 * MB))
    # A budget that admits the statements, as verify_codes sets it: declined,
    # they still run nothing.
    engine.budget = float(500 * MB)
    with reduced_scope("test"):
        result = verify(
            engine,
            ["fct_items"],
            classes=frozenset({"unit", "grain"}),
            evidence={},
            decline_paid=True,
        )
    engine.close()
    assert result.findings == []
    assert _settlements(root) == []
    # The pair: the same classes, not declined, book the statement.
    with reduced_scope("test"):
        verify(engine, ["fct_items"], classes=frozenset({"unit", "grain"}), evidence={})
    engine.close()
    assert _settlements(root)


def test_with_the_ledger_unreadable_a_paid_class_is_unchecked(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    engine, _ = _bq_engine(
        tmp_path,
        monkeypatch,
        ceiling=float(500 * MB),
        store_class=_UnreadableLedgerStore,
    )
    entries = engine.verify_codes(_unit_claims(), cadence=Cadence.SCHEDULED)
    assert {(e.status, e.reason) for e in entries} == {
        (vc.CheckStatus.UNCHECKED, "ledger_unreachable")
    }


# --- codes and counts only -------------------------------------------------------


def test_no_entry_carries_a_value_from_the_warehouse(tmp_path: Path):
    manifest = _manifest(ghost=True)
    root, warehouse = _project(tmp_path, manifest)
    entries = [
        e
        for cadence in Cadence
        for e in _engine(root, warehouse).verify_codes(
            verify_claims(manifest), cadence=cadence
        )
    ]
    text = json.dumps([e.metadata() for e in entries])
    # The calibration: the unit finding verify reports states the planted
    # maximum, and the search finds it there.
    from exmergo_dex_core.maintain.commands import verify as maintain_verify

    full = maintain_verify(_engine(root, warehouse), ["fct_items"])
    assert any(str(PLANTED_MAX) in json.dumps(f.data) for f in full.findings), (
        "the calibration lost its planted value"
    )
    assert any(f.code == "unit_out_of_range" for e in entries for f in e.findings)
    assert str(PLANTED_MAX) not in text
    assert SENTINEL not in text


# --- the type written into Dagster: codes and identifiers, by structure --------------

_ALLOWED_PATTERNS = {
    dc.CODE_PATTERN,
    dc.IDENTIFIER_PATTERN,
    r"^[0-9a-f]{16}$",
}


def _free_text_fields(model: type, path: str = "") -> list[str]:
    """Every field of ``model``, recursively, typed as a bare string that is not
    an enum, a literal, a code or an identifier, a mapping's keys included."""

    found: list[str] = []
    for name, field in model.model_fields.items():
        found.extend(_free_text(field.annotation, field.metadata, f"{path}{name}"))
    return found


def _free_text(annotation: Any, metadata: list[Any], where: str) -> list[str]:
    import types

    from pydantic import BaseModel

    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        inner, *extra = typing.get_args(annotation)
        return _free_text(inner, [*metadata, *extra], where)
    if origin is typing.Literal:
        return []
    if origin in (typing.Union, types.UnionType):
        return [
            f
            for arg in typing.get_args(annotation)
            for f in _free_text(arg, metadata, where)
        ]
    if origin in (tuple, list):
        return [
            f
            for arg in typing.get_args(annotation)
            if arg is not Ellipsis
            for f in _free_text(arg, metadata, f"{where}[]")
        ]
    if origin is dict:
        key, value = typing.get_args(annotation)
        return [
            *_free_text(key, [], f"{where}{{key}}"),
            *_free_text(value, [], f"{where}{{}}"),
        ]
    if annotation is type(None) or annotation in (int, bool, float):
        return []
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        return []
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return _free_text_fields(annotation, f"{where}.")
    if annotation is str:
        if _patterns(metadata) & _ALLOWED_PATTERNS:
            return []
        return [where]
    return [f"{where} ({annotation!r})"]


def _patterns(metadata: list[Any]) -> set[str]:
    found: set[str] = set()
    for item in metadata:
        pattern = getattr(item, "pattern", None)
        if isinstance(pattern, str):
            found.add(pattern)
        found |= _patterns(list(getattr(item, "metadata", None) or ()))
    return found


def test_every_field_written_into_dagster_is_a_code_a_count_or_an_identifier():
    assert _free_text_fields(vc.VerifyCheckCodes) == []


def test_a_free_text_field_turns_the_structural_walk_red():
    class Leaky(vc.VerifyCheckCodes):
        note: str | None = None

    class LeakyFinding(vc.FindingCodes):
        labels: dict[str, int] = Field(default_factory=dict)

    assert _free_text_fields(Leaky) == ["note"]
    assert _free_text_fields(LeakyFinding) == ["labels{key}"]


def test_the_published_schema_is_the_type():
    assert vc.schema() == vc.json_schema()


def test_the_schema_s_measurement_maps_take_codes_alone():
    jsonschema = pytest.importorskip("jsonschema")
    entry = {
        "schema": "dex.dagster.verify",
        "version": 2,
        "relation": None,
        "model": "fct_items",
        "claim": "0123456789abcdef",
        "kind": "unit",
        "cadence": "scheduled",
        "status": "failed",
        "findings": [{"code": "unit_out_of_range", "severity": "medium", "counts": {}}],
    }
    entry["findings"][0]["counts"] = {"out_of_range_rows": 1}
    jsonschema.validate(entry, vc.schema())
    entry["findings"][0]["counts"] = {"free text": "not a count"}
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(entry, vc.schema())


def test_an_artifact_folder_the_worker_cannot_list_finds_no_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pytest.importorskip("dagster")
    from exmergo_dex_core.dagster.verify_checks import invocation_directory

    target = tmp_path / "target"
    run = target / "analytics-abcdef1-1234567"
    run.mkdir(parents=True)
    for name in ("run_results.json", "manifest.json"):
        (run / name).write_text("{}")
    assert invocation_directory(target, "abcdef1xyz") == run

    def refuse(self: Path) -> Any:
        raise PermissionError("no listing here")

    monkeypatch.setattr(Path, "iterdir", refuse)
    assert invocation_directory(target, "abcdef1xyz") is None


def test_pinned_schema_identifies_same_claim(tmp_path: Path):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    with duckdb.connect(str(warehouse)) as db:
        db.execute("create schema prod")
        db.execute(
            "create table prod.alias as select * from main.fct_items "
            "union all select * from main.fct_items"
        )
    claims = verify_claims(manifest)
    for schema, name in (("main", "fct_items"), ("prod", "alias")):
        next(iter(manifest["nodes"].values()))["relation_name"] = _relation(
            name, schema
        )
        directory = tmp_path / schema
        directory.mkdir()
        (directory / "manifest.json").write_text(json.dumps(manifest))
        for cadence in Cadence:
            entries = _engine(root, warehouse).verify_codes(
                claims, cadence=cadence, artifacts=directory
            )
            for entry in entries:
                if entry.status in (vc.CheckStatus.PASSED, vc.CheckStatus.FAILED):
                    assert entry.relation == f"warehouse.{schema}.{name}"
                else:
                    assert entry.relation is None
            if cadence is Cadence.SCHEDULED:
                grain = next(e for e in entries if e.kind is ClaimKind.GRAIN)
                assert grain.passed == (schema == "main")


def test_verify_schema_backwards_compatibility():
    assert vc.schema(1)["properties"]["version"]["const"] == 1
    assert "relation" not in vc.schema(1)["properties"]
    assert "relation" in vc.schema()["required"]
    with pytest.raises(ValueError):
        vc.schema(3)


def test_ambiguous_relation_never_passes(tmp_path: Path):
    manifest = _manifest()
    next(iter(manifest["nodes"].values()))["relation_name"] = "fct_items"
    root, warehouse = _project(tmp_path, manifest)
    with duckdb.connect(str(warehouse)) as db:
        db.execute("create table raw.fct_items as select * from main.fct_items")
    entry = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)[("relation", None)]
    assert entry.status is vc.CheckStatus.UNCHECKED
    assert entry.reason == "ambiguous"
    assert entry.relation is None


def test_free_text_in_relation_is_withheld(tmp_path: Path):
    manifest = _manifest()
    next(iter(manifest["nodes"].values()))["relation_name"] = _relation("unsafe name")
    root, warehouse = _project(tmp_path, manifest)
    with duckdb.connect(str(warehouse)) as db:
        db.execute('alter table main.fct_items rename to "unsafe name"')
    entry = _run(root, warehouse, manifest, Cadence.MATERIALIZATION)[("relation", None)]
    assert entry.status is vc.CheckStatus.UNCHECKED
    assert entry.reason == "invalid_identifier"
    assert entry.relation is None


def test_a_scheduled_date_format_reports_counts_only(tmp_path: Path):
    """#2052: the claim fails with the count, and carries none of the text."""

    manifest = _manifest()
    [model] = manifest["nodes"].values()
    dex = model["columns"]["carrier"]["config"]["meta"]["dex"] = {
        "date_format": "YYYY-MM-DD"
    }
    root, warehouse = _project(tmp_path, manifest)
    entry = _run(root, warehouse, manifest, Cadence.SCHEDULED)[
        ("date_format", "carrier")
    ]
    assert entry.status is vc.CheckStatus.FAILED
    [finding] = entry.findings
    assert finding.code == "date_format_mismatch"
    assert finding.counts == {"mismatched_rows": 50, "non_null_count": 50}
    assert SENTINEL not in json.dumps(entry.metadata())

    dex["date_format"] = "DD/MM/YYYY"
    changed = _claim(verify_claims(manifest), ClaimKind.DATE_FORMAT, "carrier")
    assert changed.claim != entry.claim


@pytest.mark.parametrize("kind", ["range", "date_format", "future_claim"])
def test_open_reader_strict_writer(kind):
    jsonschema = pytest.importorskip("jsonschema")
    entry = {
        "relation": None,
        "model": "orders",
        "claim": "0123456789abcdef",
        "kind": kind,
        "cadence": "scheduled",
        "status": "failed",
        "future_count": 2,
        "findings": [{"code": "future_code", "severity": "medium", "extra_count": 1}],
    }
    jsonschema.validate(entry, vc.schema())
    with pytest.raises(ValueError):
        vc.VerifyCheckCodes.model_validate(entry)
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(dict(entry, kind="free text"), vc.schema())


def test_scheduled_range_is_separate_from_fraction(tmp_path):
    manifest = _manifest()
    model = next(iter(manifest["nodes"].values()))
    dex = model["columns"]["share"]["config"]["meta"]["dex"]
    dex["range"] = {"max": 0.5, "max_inclusive": False}
    root, warehouse = _project(tmp_path, manifest)
    found = _run(root, warehouse, manifest, Cadence.SCHEDULED)
    result = found[("range", "share")]
    assert result.status is vc.CheckStatus.FAILED
    assert result.findings[0].counts == {"out_of_range_rows": 50, "non_null_count": 50}
    assert found[("unit", "share")].findings[0].counts["out_of_range_rows"] == 1
    dex["range"] = {"max": 0.5}
    assert (
        _claim(verify_claims(manifest), ClaimKind.RANGE, "share").claim != result.claim
    )


def test_incompatible_live_type_does_not_pass(tmp_path):
    manifest = _manifest()
    model = next(iter(manifest["nodes"].values()))
    model["columns"]["share"]["config"]["meta"]["dex"]["range"] = {"min": "2024-01-01"}
    root, warehouse = _project(tmp_path, manifest)
    found = _run(root, warehouse, manifest, Cadence.SCHEDULED)
    assert found[("range", "share")].status is vc.CheckStatus.UNCHECKED


# --- a source declared as a raw log (#2112) ------------------------------------------


def test_a_logs_staleness_runs_alone_and_the_caller_reads_what_it_billed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.verify_claims import raw_log_claims

    engine, root = _bq_engine(tmp_path, monkeypatch, ceiling=float(500 * MB))
    declared = {
        "key": "item_id",
        "order": ["loaded_at"],
        "load": "carrier",
        "loads": {
            "relation": "source('marts', 'fct_items')",
            "id": "item_id",
            "started_at": "loaded_at",
            "complete": {"carrier": SENTINEL},
        },
        "deletes": "none",
        "freshness": {"max_lag": "26h"},
    }
    manifest = _bq_manifest()
    manifest["sources"] = {
        f"source.{PROJECT}.{schema}.{table}": {
            "source_name": schema,
            "name": table,
            "package_name": PROJECT,
            "resource_type": "source",
            "relation_name": f"`test-proj`.`{schema}`.`{table}`",
            "meta": {"dex": {"raw_log": declared}} if schema == "raw" else {},
        }
        for schema, table in (("raw", "items"), ("marts", "fct_items"))
    }
    (root / "target" / "manifest.json").write_text(json.dumps(manifest))
    [_contract, fresh] = raw_log_claims(manifest)

    [entry] = engine.verify_codes([fresh], cadence=Cadence.SCHEDULED)

    # The fake answers no `dex_complete_0`, so it reads as no complete load.
    assert entry.status is vc.CheckStatus.FAILED, entry
    assert [f.reason for f in entry.findings] == ["no_complete_load"]
    assert SENTINEL not in json.dumps(entry.metadata())
    [settled] = _settlements(root)
    spend = engine.settled_spend()
    assert spend is not None and spend["bytes_billed"] == settled["billed_bytes"] > 0
    # The next call has nothing to run, and does not answer with this one's bill.
    assert engine.verify_codes([fresh], cadence=Cadence.MATERIALIZATION) == []
    assert engine.settled_spend() is None
    # Nor with that of a command whose connection is still open.
    engine.budget = float(500 * MB)
    held = engine._adapter("explore query")
    held.run_query(
        "SELECT COUNT(*) FROM `test-proj`.`raw`.`items`", max_rows=1, timeout_seconds=5
    )
    assert engine.settled_spend() is not None
    assert engine.verify_codes([fresh], cadence=Cadence.MATERIALIZATION) == []
    assert engine.settled_spend() is None
