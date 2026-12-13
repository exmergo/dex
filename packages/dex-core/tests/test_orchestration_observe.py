"""An observed source's probe, on a values-free engine (#1729).

The statement each rung runs (:mod:`exmergo_dex_core.orchestration_probe`) and
what :func:`~exmergo_dex_core.orchestration_observe.observe` reads with it: on
DuckDB, a real file the tests write rows into; on BigQuery, the fake client
behind a real adapter and a real cost gate, so the ledger rows are the ones a
tick books.

Each guarantee is a pair where it can be: a case built to break it, which must
fail, and one built to hold it, which must pass.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import sqlglot

from exmergo_dex_core import DexEngine
from exmergo_dex_core import orchestration_observe as observe_mod
from exmergo_dex_core.config import Budget, DexConfig
from exmergo_dex_core.guards.values_free_shape import assert_values_free_shape
from exmergo_dex_core.orchestration_observe import ObservedSource, observe
from exmergo_dex_core.orchestration_probe import (
    OUTPUTS,
    probe_read,
    statement_relations,
    window_bound,
)
from exmergo_dex_core.storage import FilesystemStore
from exmergo_dex_core.values_free import (
    INTERNAL_COMMANDS,
    ResultMode,
    ValuesFreeError,
    require_allowed,
)

NOW = datetime(2026, 12, 13, 10, 30, tzinfo=UTC)
TODAY_BOUND = int(datetime(2026, 12, 12, tzinfo=UTC).timestamp())
YESTERDAY_BOUND = TODAY_BOUND - 86400

DIALECTS = ("duckdb", "bigquery", "snowflake", "databricks", "postgres", "redshift")


# --- the statement ------------------------------------------------------------------


def test_a_window_starts_at_the_utc_midnight_a_day_before_the_tick():
    assert window_bound(NOW) == TODAY_BOUND
    late = datetime(2026, 12, 13, 23, 59, tzinfo=UTC)
    assert window_bound(late) == TODAY_BOUND
    # A tick in another zone is placed by its UTC day.
    rome = NOW.astimezone(__import__("zoneinfo").ZoneInfo("Europe/Rome"))
    assert window_bound(rome) == TODAY_BOUND


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("rung", ["pruned", "scan"])
def test_every_statement_has_the_values_free_shape(dialect: str, rung: str):
    read = probe_read(
        rung,
        "db.raw.shipments",
        "loaded_at",
        dialect=dialect,
        bounds=(YESTERDAY_BOUND, TODAY_BOUND),
        kind="tz",
    )
    assert read.statement is not None
    assert_values_free_shape(sqlglot.parse_one(read.statement, read=dialect))
    assert statement_relations(read.statement, dialect=dialect) == ("db.raw.shipments",)
    for output in OUTPUTS:
        assert output in read.statement


def test_a_max_would_be_refused_by_the_shape_the_probe_has_to_pass():
    # The calibration: the statement the issue first proposed is the one the
    # values-free shape refuses, so passing the check above is not vacuous.
    with pytest.raises(ValuesFreeError):
        assert_values_free_shape(
            sqlglot.parse_one("SELECT MAX(loaded_at) FROM db.raw.shipments")
        )


def test_a_pruned_read_filters_the_raw_column_from_the_older_bound():
    read = probe_read(
        "pruned",
        "db.raw.shipments",
        "loaded_at",
        dialect="duckdb",
        bounds=(YESTERDAY_BOUND, TODAY_BOUND),
        kind="ntz",
    )
    where = sqlglot.parse_one(read.statement, read="duckdb").args["where"]
    assert where is not None
    text = where.sql(dialect="duckdb")
    # The raw column, compared with a typed literal: what lets a partition prune.
    assert text.startswith('WHERE "loaded_at" >= CAST(')
    assert "2026-12-11 00:00:00" in text
    assert read.bounds == (YESTERDAY_BOUND, TODAY_BOUND)


@pytest.mark.parametrize(
    ("kind", "dialect", "expected"),
    [
        ("date", "bigquery", "CAST('2026-12-11' AS DATE)"),
        ("tz", "bigquery", "CAST('2026-12-11 00:00:00+00:00' AS TIMESTAMP)"),
        ("ntz", "bigquery", "CAST('2026-12-11 00:00:00' AS DATETIME)"),
        ("unknown", "bigquery", "CAST('2026-12-11 00:00:00+00:00' AS TIMESTAMP)"),
        ("ntz", "snowflake", "CAST('2026-12-11 00:00:00' AS TIMESTAMP)"),
    ],
)
def test_the_pruning_bound_is_typed_as_the_column_is(kind, dialect, expected):
    read = probe_read(
        "pruned",
        "p.raw.shipments",
        "loaded_at",
        dialect=dialect,
        bounds=(YESTERDAY_BOUND, TODAY_BOUND),
        kind=kind,
    )
    assert read.statement.endswith(expected)


def test_a_scan_reads_every_row_and_a_metadata_read_runs_no_statement():
    scan = probe_read("scan", "db.raw.shipments", "loaded_at", dialect="duckdb")
    assert "WHERE" not in scan.statement.upper()
    metadata = probe_read("metadata", "db.raw.shipments", None, dialect="duckdb")
    assert metadata.statement is None
    assert metadata.reads == ("db.raw.shipments",)


def test_a_pruned_read_needs_its_bounds():
    with pytest.raises(ValueError, match="lower bound"):
        probe_read("pruned", "db.raw.shipments", "loaded_at", dialect="duckdb")


def test_the_probe_is_admitted_in_the_mode_only_inside_its_reduced_scope():
    assert observe_mod.COMMAND in INTERNAL_COMMANDS
    with pytest.raises(ValuesFreeError):
        require_allowed(ResultMode.VALUES_FREE, observe_mod.COMMAND)


# --- on DuckDB ----------------------------------------------------------------------

duckdb = pytest.importorskip("duckdb")


def _warehouse(tmp_path: Path) -> Path:
    path = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(path)) as connection:
        connection.execute("create schema raw")
        connection.execute(
            "create table raw.shipments "
            "(shipment_id integer, carrier varchar, loaded_at timestamp)"
        )
        connection.execute("create table raw.orders (order_id integer, placed varchar)")
        connection.execute("insert into raw.orders values (1, 'x')")
    _insert(path, NOW - timedelta(days=3), NOW - timedelta(hours=5))
    return path


def _insert(path: Path, *moments: datetime) -> None:
    with duckdb.connect(str(path)) as connection:
        for n, moment in enumerate(moments):
            connection.execute(
                "insert into raw.shipments values (?, ?, ?)",
                [n, "dexcanarycarrier", moment.astimezone(UTC).replace(tzinfo=None)],
            )


def _engine(root: Path, warehouse: Path, **kwargs: Any) -> DexEngine:
    return DexEngine(
        connector="duckdb",
        path=str(warehouse),
        repo_root=str(root),
        result_mode=ResultMode.VALUES_FREE,
        store=FilesystemStore(root),
        **kwargs,
    )


def _source(rung: str = "scan", **kwargs: Any) -> ObservedSource:
    values: dict[str, Any] = {
        "unique_id": "source.shop.raw.shipments",
        "database": None,
        "schema": "raw",
        "name": "shipments",
        "rung": rung,
        "column": "loaded_at",
    }
    values.update(kwargs)
    return ObservedSource(**values)


def test_a_scan_reads_the_window_as_counts(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    [reading] = observe(_engine(tmp_path, warehouse), [_source()], now=NOW)

    assert reading.status == "read"
    assert (reading.rung, reading.requested_rung) == ("scan", "scan")
    assert reading.previous is not None and reading.current is not None
    # Only the row five hours old is in the window; the one three days old is not.
    assert reading.current.rows == 1
    assert reading.current.bound == TODAY_BOUND
    assert reading.lock_scope == "host"


def test_a_row_landing_in_the_window_moves_its_fingerprint(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse)
    [before] = observe(engine, [_source(previous_bound=TODAY_BOUND)], now=NOW)
    [same] = observe(engine, [_source(previous_bound=TODAY_BOUND)], now=NOW)
    _insert(warehouse, NOW - timedelta(minutes=1))
    [after] = observe(engine, [_source(previous_bound=TODAY_BOUND)], now=NOW)

    assert same.previous == before.previous
    assert after.previous != before.previous
    assert after.previous.rows == before.previous.rows + 1


def test_a_row_older_than_the_window_moves_nothing(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse)
    [before] = observe(engine, [_source(previous_bound=TODAY_BOUND)], now=NOW)
    _insert(warehouse, NOW - timedelta(days=5))
    [after] = observe(engine, [_source(previous_bound=TODAY_BOUND)], now=NOW)
    assert after.previous == before.previous


def test_the_previous_window_is_read_from_the_bound_the_sensor_kept(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    # Kept from yesterday's tick: today's read compares that window, which
    # holds the row three days old only once the bound reaches back that far.
    kept = TODAY_BOUND - 3 * 86400
    [reading] = observe(
        _engine(tmp_path, warehouse), [_source(previous_bound=kept)], now=NOW
    )
    assert reading.previous.bound == kept
    assert reading.previous.rows == 2
    assert reading.current.rows == 1


def test_a_bound_from_the_future_is_read_as_todays(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    [reading] = observe(
        _engine(tmp_path, warehouse),
        [_source(previous_bound=TODAY_BOUND + 86400)],
        now=NOW,
    )
    assert reading.previous.bound == TODAY_BOUND


def test_a_pruned_read_on_duckdb_reads_the_same_window(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse)
    [scan] = observe(engine, [_source("scan", previous_bound=TODAY_BOUND)], now=NOW)
    [pruned] = observe(engine, [_source("pruned", previous_bound=TODAY_BOUND)], now=NOW)
    assert pruned.rung == "pruned"
    assert pruned.current.rows == scan.current.rows
    # Each fingerprint names its rung, so two rungs never share a version.
    assert pruned.current.fingerprint != scan.current.fingerprint


def test_a_metadata_probe_on_a_connector_that_bills_nothing_reads_the_scan(
    tmp_path: Path,
):
    warehouse = _warehouse(tmp_path)
    [reading] = observe(_engine(tmp_path, warehouse), [_source("metadata")], now=NOW)
    assert reading.status == "read"
    assert (reading.rung, reading.requested_rung) == ("scan", "metadata")


@pytest.mark.parametrize(
    ("source", "reason"),
    [
        (_source(name="nowhere"), "source_not_listed"),
        (_source(column="arrived_at"), "column_missing"),
        (_source(column="carrier"), "not_temporal"),
    ],
)
def test_a_source_that_cannot_be_read_is_unchecked_with_its_reason(
    tmp_path: Path, source: ObservedSource, reason: str
):
    warehouse = _warehouse(tmp_path)
    [unread, read] = observe(_engine(tmp_path, warehouse), [source, _source()], now=NOW)
    assert (unread.status, unread.reason) == ("unchecked", reason)
    assert unread.previous is None and unread.current is None
    # One source unread never takes another's reading with it.
    assert read.status == "read"


def test_a_statement_the_warehouse_fails_is_unchecked_with_a_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    warehouse = _warehouse(tmp_path)

    def broken(*args: Any, **kwargs: Any) -> Any:
        from exmergo_dex_core.guards.query_firewall import QueryRefusedError

        raise QueryRefusedError("refused: dexcanaryvalue")

    monkeypatch.setattr("exmergo_dex_core.explore.commands._run_statements", broken)
    [reading] = observe(_engine(tmp_path, warehouse), [_source()], now=NOW)
    assert (reading.status, reading.reason) == ("unchecked", "refused")
    assert "dexcanaryvalue" not in json.dumps(reading.__dict__, default=str)


def test_a_reading_carries_no_value_from_the_table(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    readings = observe(
        _engine(tmp_path, warehouse),
        [_source(), _source("metadata"), _source(column="carrier")],
        now=NOW,
    )
    text = json.dumps([r.__dict__ for r in readings], default=lambda o: o.__dict__)
    assert "dexcanarycarrier" not in text
    stamp = (NOW - timedelta(hours=5)).replace(tzinfo=None)
    epoch = str(int(stamp.replace(tzinfo=UTC).timestamp()))
    for spelling in (stamp.isoformat(), epoch):
        assert spelling not in text


def test_the_engine_lets_the_file_go_after_each_read(tmp_path: Path):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse)
    observe(engine, [_source()], now=NOW)
    assert engine._adapter_instance is None
    # A writer can open the file between ticks, as the next dbt build must.
    _insert(warehouse, NOW)


def _billed(monkeypatch: pytest.MonkeyPatch) -> None:
    from exmergo_dex_core.envelope import Paradigm

    monkeypatch.setattr(
        DexEngine, "paradigm", property(lambda self: Paradigm.BYTES_SCANNED)
    )


def test_a_billed_connector_with_no_committed_ceiling_reads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse, confirmed=True)
    _billed(monkeypatch)
    opened: list[str] = []
    monkeypatch.setattr(engine, "_adapter", lambda *a, **k: opened.append("x"))

    readings = observe(
        engine, [_source(), _source("metadata"), _source("pruned")], now=NOW
    )

    assert {(r.status, r.reason) for r in readings} == {
        ("unchecked", "no_committed_budget")
    }
    assert [r.requested_rung for r in readings] == ["scan", "metadata", "pruned"]
    assert opened == []
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_a_billed_connector_with_no_last_modified_time_reads_no_metadata_probe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Calibration for the escalation above: on a connector that bills, a
    # metadata probe is never quietly turned into a scan it would pay for.
    warehouse = _warehouse(tmp_path)
    engine = _engine(
        tmp_path,
        warehouse,
        confirmed=True,
        config=DexConfig(connector="duckdb", budget=Budget(ceiling=10.0)),
    )
    _billed(monkeypatch)
    [reading] = observe(engine, [_source("metadata")], now=NOW)
    assert (reading.status, reading.reason, reading.rung) == (
        "unchecked",
        "metadata_unavailable",
        "metadata",
    )


# --- on BigQuery, through the real adapter and gate -----------------------------------

bigquery = pytest.importorskip("google.cloud.bigquery")

MB = 1024 * 1024
TABLE = "test-proj.raw.shipments"


def _bq_engine(
    root: Path, monkeypatch: pytest.MonkeyPatch, client: Any, *, ceiling: float | None
) -> DexEngine:
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
    from exmergo_dex_core.config import BigQueryTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate, ledger_field, utc_day_start

    store = FilesystemStore(root)
    # A cache that already adjudicates the table, so the firewall judges the
    # statement without profiling first.
    store.save_cache(
        DexCache(
            datasets=[
                Dataset(
                    identifier=TABLE,
                    columns=[
                        ColumnProfile(name="shipment_id", data_type="INTEGER"),
                        ColumnProfile(name="loaded_at", data_type="TIMESTAMP"),
                    ],
                )
            ]
        )
    )
    opened: list[str] = []

    def opener(self: DexEngine, command: Any = None, **_: Any) -> Any:
        opened.append(str(command))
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
            # As the engine does: a call on an open connection settles the
            # outgoing gate and attaches a fresh one for this command.
            held.cost_gate.settle()
            held.cost_gate = gate
        return held

    # The engine's own close settles the gate, which is what books the row.
    monkeypatch.setattr(DexEngine, "_adapter", opener)
    engine = DexEngine(
        config=DexConfig(connector="bigquery", budget=Budget(ceiling=ceiling)),
        repo_root=str(root),
        result_mode=ResultMode.VALUES_FREE,
        store=store,
        confirmed=True,
    )
    engine._opened = opened  # type: ignore[attr-defined]
    return engine


def _client(*, modified: datetime | None = None, rows: int = 4) -> Any:
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    def resolve(sql: str) -> list[dict[str, Any]]:
        return [
            {
                "dex_rows_previous": rows,
                "dex_seconds_previous": rows * 60,
                "dex_rows_current": rows,
                "dex_seconds_current": rows * 60,
            }
        ]

    return FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="raw",
                table_id="shipments",
                schema=[
                    bigquery.SchemaField("shipment_id", "INTEGER"),
                    bigquery.SchemaField("loaded_at", "TIMESTAMP"),
                ],
                num_rows=1_000,
                num_bytes=20 * MB,
                modified=modified,
            )
        ],
        row_resolver=resolve,
    )


def _settlements(root: Path) -> list[dict[str, Any]]:
    path = root / ".dex" / "spend.jsonl"
    if not path.is_file():
        return []
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return [r for r in rows if r.get("entry") == "settlement"]


def _bq_source(rung: str) -> ObservedSource:
    return _source(rung, database="test-proj", schema="raw", name="shipments")


def test_a_metadata_probe_reads_the_catalog_and_books_no_ledger_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client(modified=NOW - timedelta(minutes=3))
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    for _ in range(3):
        [reading] = observe(engine, [_bq_source("metadata")], now=NOW)
        assert (reading.status, reading.rung) == ("read", "metadata")
    assert _settlements(tmp_path) == []
    assert client.query_calls == []


def test_a_moved_modified_time_moves_the_metadata_fingerprint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client(modified=NOW - timedelta(minutes=3))
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    [before] = observe(engine, [_bq_source("metadata")], now=NOW)
    [same] = observe(engine, [_bq_source("metadata")], now=NOW)
    client.tables[TABLE].modified = NOW
    [after] = observe(engine, [_bq_source("metadata")], now=NOW)
    assert same.current == before.current
    assert after.current != before.current


def test_a_pruned_probe_books_one_ledger_row_per_tick(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client()
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    for tick in range(1, 4):
        [reading] = observe(
            engine, [_bq_source("pruned")], now=NOW + timedelta(minutes=15 * tick)
        )
        assert (reading.status, reading.rung) == ("read", "pruned")
        assert len(_settlements(tmp_path)) == tick
    executed = [c.sql for c in client.query_calls if not c.dry_run]
    assert executed and all("WHERE" in sql for sql in executed)


def test_with_no_committed_ceiling_every_tick_is_unchecked_and_the_ledger_unchanged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client(modified=NOW)
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=None)
    for _ in range(2):
        readings = observe(
            engine, [_bq_source("pruned"), _bq_source("scan"), _bq_source("metadata")]
        )
        assert {(r.status, r.reason) for r in readings} == {
            ("unchecked", "no_committed_budget")
        }
    assert engine._opened == []  # type: ignore[attr-defined]
    assert client.query_calls == []
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_a_tick_over_the_ceiling_is_unchecked_and_spends_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client()
    # A ceiling below the table's 20 MB: the gate refuses before the statement.
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(MB))
    [reading] = observe(engine, [_bq_source("scan")], now=NOW)
    assert (reading.status, reading.reason) == ("unchecked", "over_ceiling")
    assert _settlements(tmp_path) == []
    assert [c for c in client.query_calls if not c.dry_run] == []


def test_a_table_with_no_modified_time_is_unchecked_on_bigquery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client(modified=None)
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    [reading] = observe(engine, [_bq_source("metadata")], now=NOW)
    assert (reading.status, reading.reason) == ("unchecked", "metadata_unavailable")


def test_each_source_is_read_under_the_ceiling_on_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Found dogfooding on BigQuery: two sources read in one tick shared one
    # gate, so the second was refused for spend the first had reserved. The
    # ceiling (25 MB) admits one 20 MB read, not two: each source is its own
    # command against it, and each books its own row.
    client = _client()
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(25 * MB))
    readings = observe(engine, [_bq_source("pruned"), _bq_source("scan")], now=NOW)
    assert [(r.status, r.reason) for r in readings] == [("read", None)] * 2
    assert len(_settlements(tmp_path)) == 2


def test_a_view_on_bigquery_gives_no_modified_time_to_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # A logical view's `modified` is its own definition: rows landing in its
    # base tables never move it, so it is never read as the data's time.
    client = _client(modified=NOW)
    client.tables[TABLE].table_type = "VIEW"
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    [reading] = observe(engine, [_bq_source("metadata")], now=NOW)
    assert (reading.status, reading.reason) == ("unchecked", "metadata_unavailable")


def test_two_changes_in_one_second_are_two_metadata_readings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    client = _client(modified=NOW.replace(microsecond=100_000))
    engine = _bq_engine(tmp_path, monkeypatch, client, ceiling=float(500 * MB))
    [before] = observe(engine, [_bq_source("metadata")], now=NOW)
    client.tables[TABLE].modified = NOW.replace(microsecond=600_000)
    [after] = observe(engine, [_bq_source("metadata")], now=NOW)
    assert after.current != before.current


def test_a_settlement_that_fails_on_the_way_out_keeps_the_readings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    warehouse = _warehouse(tmp_path)
    engine = _engine(tmp_path, warehouse)
    held = engine.close

    def failing() -> None:
        held()
        raise RuntimeError("spend lock timed out")

    monkeypatch.setattr(engine, "close", failing)
    [reading] = observe(engine, [_source()], now=NOW)
    assert reading.status == "read"


def test_redshift_serverless_opens_nothing_for_a_tick(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Opening and listing would wake a billed workgroup before any statement
    # is admitted, so a tick there reads nothing and says why.
    from exmergo_dex_core.config import RedshiftTarget

    engine = DexEngine(
        config=DexConfig(
            connector="redshift",
            redshift=RedshiftTarget(workgroup="wg", database="dev"),
            budget=Budget(ceiling=60.0),
        ),
        repo_root=str(tmp_path),
        result_mode=ResultMode.VALUES_FREE,
        store=FilesystemStore(tmp_path),
        confirmed=True,
    )
    opened: list[str] = []
    monkeypatch.setattr(engine, "_adapter", lambda *a, **k: opened.append("x"))
    readings = observe(engine, [_source("metadata"), _source("scan")], now=NOW)
    assert {(r.status, r.reason) for r in readings} == {
        ("unchecked", "metadata_read_billed")
    }
    assert opened == []
