# ruff: noqa: S608
"""Live, billed reads on MotherDuck (#822): every statement that scans rows is
charged before it runs, capped by what the budget has left, and settled from
its measured time. A local DuckDB file stands in for `md:<database>` through
the adapter's injectable connect, so nothing here needs a network.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core import motherduck_pricing as pricing  # noqa: E402
from exmergo_dex_core.adapters import get_adapter  # noqa: E402
from exmergo_dex_core.adapters import motherduck as md_adapter  # noqa: E402
from exmergo_dex_core.cli import main  # noqa: E402
from exmergo_dex_core.config import MotherDuckTarget  # noqa: E402
from exmergo_dex_core.envelope import Paradigm  # noqa: E402
from exmergo_dex_core.guards.cost_guard import (  # noqa: E402
    ConfirmationRequiredError,
    CostGate,
    CostGuardError,
    OverCeilingError,
)

DATABASE = "shopdb"
ORDERS = f"{DATABASE}.shop.orders"
VIEW = f"{DATABASE}.shop.paid"
SLOW = "SELECT count(*) FROM range(100000000000) t(i) WHERE i % 7 = 3"


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    path = tmp_path / f"{DATABASE}.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA shop")
    connection.execute(
        "CREATE TABLE shop.customers AS SELECT range AS customer_id, "
        "'user' || range || '@example.com' AS email FROM range(100)"
    )
    connection.execute(
        "CREATE TABLE shop.orders AS SELECT range AS order_id, "
        "range % 100 AS customer_id, CASE WHEN range % 4 = 0 THEN 'paid' "
        "ELSE 'open' END AS status, range * 1.5 AS amount FROM range(1000)"
    )
    connection.execute(
        "CREATE VIEW shop.paid AS SELECT * FROM shop.orders WHERE status = 'paid'"
    )
    connection.close()
    return path


class _Recorder:
    def __init__(self, path: Path) -> None:
        self.statements: list[str] = []
        self._path = path

    def connect(self, target: str, *, config: dict):
        connection = duckdb.connect(str(self._path), read_only=True, config=config)
        recorder = self

        class _Tracked:
            def execute(self, sql, params=None):
                recorder.statements.append(sql)
                return connection.execute(sql, params or [])

            def __getattr__(self, name):
                return getattr(connection, name)

        return _Tracked()

    def scans(self) -> list[str]:
        """Statements that read rows: everything but the catalog functions."""

        return [
            s
            for s in self.statements
            if "duckdb_" not in s
            and "pragma_storage_info" not in s
            and "current_database" not in s
        ]


def _adapter(
    warehouse: Path,
    *,
    ceiling: float | None = 600.0,
    confirmed: bool = True,
    session_ceiling: float | None = None,
    session_spent: float = 0.0,
    **target,
):
    recorder = _Recorder(warehouse)
    entries: list[dict] = []
    gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        connector="motherduck",
        command="explore profile",
        ceiling=ceiling,
        confirmed=confirmed,
        session_ceiling=session_ceiling,
        session_spent=session_spent,
        record=entries.append,
    )
    target.setdefault("schemas", ["shop"])
    adapter = get_adapter(
        "motherduck",
        target=MotherDuckTarget(database=DATABASE, **target),
        cost_gate=gate,
        connect=recorder.connect,
    )
    return adapter, recorder, entries


def _settled(entries: list[dict]) -> list[dict]:
    return [e for e in entries if e.get("entry") == "settlement"]


def _aggregates(adapter, identifier: str = ORDERS):
    _meta, columns = adapter.table_metadata(identifier)
    return adapter.column_aggregates(identifier, columns)


# --- pricing ---------------------------------------------------------------


def test_a_statement_is_priced_bare_with_a_one_second_floor():
    assert pricing.statement_seconds(0, "pulse") == 1.0
    assert pricing.statement_seconds(None, "standard") == 1.0
    assert pricing.statement_seconds(600 * 1024 * 1024, "standard") == 3.0


def test_estimates_are_free_and_carry_no_cooldown(warehouse):
    adapter, recorder, entries = _adapter(warehouse, instance="standard")
    total, per_table = adapter.profile_estimate([ORDERS, VIEW])
    assert per_table == {ORDERS: 1.0, VIEW: 1.0} and total == 2.0
    assert adapter.query_estimate(f"SELECT count(*) FROM {ORDERS}") == 1.0
    assert adapter.size_estimate([10, 20]) == 1.0
    assert adapter.relations_estimate([ORDERS]) == 1.0
    assert recorder.scans() == [] and entries == []


def test_a_view_is_priced_from_the_tables_it_reads(warehouse):
    adapter, _, _ = _adapter(warehouse)
    orders = adapter._scan_bytes(ORDERS)
    assert orders and adapter._scan_bytes(VIEW) == orders


def test_a_statement_estimate_ignores_a_cte_named_like_nothing(warehouse):
    adapter, _, _ = _adapter(warehouse)
    sql = f"WITH x AS (SELECT * FROM {ORDERS}) SELECT count(*) FROM x"
    assert adapter._referenced_objects(sql) == {ORDERS}


def test_a_wall_clock_ask_names_the_cooldown_and_pulse_does_not(warehouse):
    standard, _, _ = _adapter(warehouse, instance="standard")
    assert standard.warehouse_uptime.quote() == 60.0
    payload = standard.describe_estimate(61.0, {ORDERS: 1.0})
    assert payload["estimate_quality"] == "heuristic"
    assert any("cooldown" in note for note in payload["notes"])
    pulse, _, _ = _adapter(warehouse)
    assert pulse.warehouse_uptime is None
    assert not any("cooldown" in n for n in pulse.describe_estimate(1.0)["notes"])


# --- the gate ---------------------------------------------------------------


def test_an_unconfirmed_scan_never_executes(warehouse):
    adapter, recorder, entries = _adapter(warehouse, confirmed=False)
    with pytest.raises(ConfirmationRequiredError):
        _aggregates(adapter)
    with pytest.raises(ConfirmationRequiredError):
        adapter.run_query(f"SELECT 1 FROM {ORDERS}", max_rows=1, timeout_seconds=5)
    assert recorder.scans() == [] and _settled(entries) == []


def test_no_ceiling_means_nothing_runs(warehouse):
    adapter, recorder, _ = _adapter(warehouse, ceiling=None)
    with pytest.raises(CostGuardError):
        _aggregates(adapter)
    assert recorder.scans() == []


def test_a_scan_over_the_ceiling_is_refused_before_it_runs(warehouse):
    adapter, recorder, _ = _adapter(warehouse, ceiling=0.5)
    with pytest.raises(OverCeilingError):
        _aggregates(adapter)
    assert recorder.scans() == []


def test_the_session_ceiling_binds_across_commands(warehouse):
    adapter, recorder, _ = _adapter(warehouse, session_ceiling=10.0, session_spent=9.9)
    with pytest.raises(CostGuardError):
        _aggregates(adapter)
    assert recorder.scans() == []


def test_a_wall_clock_instance_charges_its_cooldown_with_the_first_statement(
    warehouse,
):
    """A budget that covers the scan but not the cooldown is refused up front,
    rather than running and leaving the tail over the ceiling."""

    adapter, recorder, _ = _adapter(warehouse, instance="standard", ceiling=30.0)
    with pytest.raises(OverCeilingError):
        _aggregates(adapter)
    assert recorder.scans() == []


# --- settlement -------------------------------------------------------------


def test_a_pulse_scan_settles_at_least_one_second_and_stores_no_sql(warehouse):
    adapter, recorder, entries = _adapter(warehouse)
    aggregates = _aggregates(adapter)
    assert {a.name for a in aggregates} == {
        "order_id",
        "customer_id",
        "status",
        "amount",
    }
    assert len(recorder.scans()) == 1
    (row,) = _settled(entries)
    assert row["billed_seconds"] == 1.0 and row["connector"] == "motherduck"
    assert "statement_sha256" in row
    assert "shop" not in json.dumps(entries)
    adapter.cost_gate.settle()
    assert len(_settled(entries)) == 1


def test_a_wall_clock_command_settles_its_cooldown_once_as_its_own_line(warehouse):
    adapter, _, entries = _adapter(warehouse, instance="standard")
    _aggregates(adapter)
    adapter.run_query(f"SELECT count(*) FROM {ORDERS}", max_rows=5, timeout_seconds=5)
    adapter.cost_gate.settle()
    adapter.cost_gate.settle()
    tails = [e for e in _settled(entries) if e.get("job_id") == pricing.COOLDOWN_LINE]
    assert [e["billed_seconds"] for e in tails] == [60.0]
    assert not any(e.get("job_id") == pricing.MINIMUM_LINE for e in entries)
    assert any("cooldown" in note for note in adapter.cost_gate.settlement_notes)


def test_a_command_that_scanned_nothing_owes_no_cooldown(warehouse):
    adapter, _, entries = _adapter(warehouse, instance="standard")
    adapter.list_objects()
    adapter.table_metadata(ORDERS)
    adapter.cost_gate.settle()
    assert _settled(entries) == []


def test_a_failed_statement_is_still_settled_with_its_cooldown(warehouse):
    adapter, _, entries = _adapter(warehouse, instance="standard")
    with pytest.raises(Exception, match="no_such_column"):
        adapter.run_query(
            f"SELECT no_such_column FROM {ORDERS}", max_rows=1, timeout_seconds=5
        )
    adapter.cost_gate.settle()
    jobs = [e.get("job_id") for e in _settled(entries)]
    assert len(jobs) == 2 and pricing.COOLDOWN_LINE in jobs


def test_a_new_gate_gets_a_new_cooldown_model(warehouse):
    """The engine swaps the gate between commands; each command owes its own
    tail, settled through the gate it ran under."""

    adapter, _, entries = _adapter(warehouse, instance="standard")
    first = adapter.warehouse_uptime
    _aggregates(adapter)
    adapter.cost_gate.settle()
    adapter.cost_gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        connector="motherduck",
        command="explore query",
        ceiling=600.0,
        confirmed=True,
        session_ceiling=None,
        session_spent=0.0,
        record=entries.append,
    )
    assert adapter.warehouse_uptime is not first
    assert adapter.warehouse_uptime.quote() == 60.0


# --- the watchdog -----------------------------------------------------------


def test_a_statement_is_interrupted_when_the_budget_runs_out(warehouse):
    adapter, _, entries = _adapter(warehouse, ceiling=2.0)
    with pytest.raises(OverCeilingError, match="interrupted on MotherDuck"):
        adapter.run_query(SLOW, max_rows=1, timeout_seconds=60)
    (row,) = _settled(entries)
    assert 1.5 < row["billed_seconds"] < 3.5
    # The connection survives an interrupt.
    assert adapter._catalog("SELECT 7") == [(7,)]


def test_a_statement_books_headroom_past_its_estimate_where_the_ceiling_allows(
    warehouse,
):
    """The watchdog is capped by the booking, so a statement priced at its
    one-second floor books four where the ceiling has room, and only what it
    ran for is billed."""

    adapter, _, _ = _adapter(warehouse)
    gate = adapter.cost_gate
    booked: list[float] = []
    charge = gate.try_charge
    gate.try_charge = lambda estimate: booked.append(estimate) or charge(estimate)
    adapter.run_query(f"SELECT count(*) FROM {ORDERS}", max_rows=1, timeout_seconds=9)
    assert booked == [4.0]
    gate.settle()
    assert gate.spend_summary()["seconds_billed"] == 1.0

    # A tighter ceiling books what fits, down to the bare estimate.
    tight, _, _ = _adapter(warehouse, ceiling=2.0)
    gate, booked = tight.cost_gate, []
    charge = gate.try_charge
    gate.try_charge = lambda estimate: booked.append(estimate) or charge(estimate)
    tight.run_query(f"SELECT count(*) FROM {ORDERS}", max_rows=1, timeout_seconds=9)
    assert booked == [4.0, 3.0, 2.0]
    assert gate.spend_summary()["seconds_billed"] == 1.0


def test_headroom_is_given_back_so_a_budget_equal_to_the_estimate_suffices(
    warehouse,
):
    """Two scans quoted at one second each fit a budget of two: the first
    books both as headroom, runs, and hands the unused second back."""

    adapter, recorder, entries = _adapter(warehouse, ceiling=2.0)
    _aggregates(adapter, ORDERS)
    _aggregates(adapter, f"{DATABASE}.shop.customers")
    assert len(recorder.scans()) == 2 and len(_settled(entries)) == 2
    assert adapter.cost_gate.cost().estimate == 2.0


def test_the_callers_own_interrupt_still_settles_the_statement(warehouse):
    adapter, _, entries = _adapter(warehouse, instance="standard")

    class _Interrupted:
        description = None

        def execute(self, sql, params=None):
            raise KeyboardInterrupt

        def interrupt(self):
            pass

    adapter.list_objects()  # the catalog is read before the statement runs
    real, adapter._conn = adapter._conn, _Interrupted()
    try:
        with pytest.raises(KeyboardInterrupt):
            adapter.run_query(
                f"SELECT count(*) FROM {ORDERS}", max_rows=1, timeout_seconds=5
            )
    finally:
        adapter._conn = real
    adapter.cost_gate.settle()
    jobs = [e.get("job_id") for e in _settled(entries)]
    assert len(jobs) == 2 and pricing.COOLDOWN_LINE in jobs


def test_the_cooldown_is_held_out_of_the_booking_as_well_as_the_ceiling():
    """A statement may not run into the part of the reservation its command
    booked for the cooldown."""

    gate = CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        connector="motherduck",
        command="explore query",
        ceiling=None,
        confirmed=True,
        session_ceiling=100.0,
        session_spent=0.0,
    )
    gate._reserved = 64.0
    assert gate.statement_cap(unit="compute-second", reserve=60.0) == 40
    assert (
        gate.statement_cap(unit="compute-second", reserve=60.0, reserve_in_booking=True)
        == 4
    )


def test_the_callers_timeout_binds_when_it_is_tighter(warehouse):
    adapter, _, entries = _adapter(warehouse)
    with pytest.raises(TimeoutError, match="interrupted"):
        adapter.run_query(SLOW, max_rows=1, timeout_seconds=0.3)
    assert len(_settled(entries)) == 1


# --- reads ------------------------------------------------------------------


def test_run_query_caps_rows_and_reports_truncation(warehouse):
    adapter, _, _ = _adapter(warehouse)
    result = adapter.run_query(
        f"SELECT order_id FROM {ORDERS} ORDER BY 1", max_rows=3, timeout_seconds=5
    )
    assert result.columns == ["order_id"] and result.cells == [[0], [1], [2]]
    assert result.truncated is True


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE TABLE shop.x AS SELECT 1",
        "ATTACH 'md:_share/x/y' AS z",
        "DROP TABLE shop.orders",
        "SELECT 1; DELETE FROM shop.orders",
    ],
)
def test_anything_but_one_select_is_refused_and_never_charged(warehouse, statement):
    adapter, recorder, entries = _adapter(warehouse)
    with pytest.raises(Exception):
        adapter.run_query(statement, max_rows=1, timeout_seconds=5)
    with pytest.raises(Exception):
        adapter.query_estimate(statement)
    assert recorder.scans() == [] and entries == []


def test_describe_query_runs_through_the_billed_door(warehouse):
    adapter, _, entries = _adapter(warehouse)
    columns = adapter.describe_query(f"SELECT order_id, status FROM {ORDERS}")
    assert [c.name for c in columns] == ["order_id", "status"]
    assert len(_settled(entries)) == 1


def test_the_aggregate_scan_gives_an_exact_row_count_a_view_included(warehouse):
    adapter, recorder, _ = _adapter(warehouse)
    assert adapter.table_metadata(VIEW)[0].row_count is None
    _aggregates(adapter, VIEW)
    assert adapter.table_metadata(VIEW)[0].row_count == 250
    assert not any(
        s.strip().lower().startswith("select count(*) from") for s in recorder.scans()
    )


def test_escalations_run_inside_the_budget_and_are_charged_once(warehouse):
    adapter, recorder, entries = _adapter(warehouse)
    assert adapter.exact_distinct_counts(ORDERS, ["customer_id"]) == {
        "customer_id": 100
    }
    assert adapter.distinct_combination_counts(ORDERS, [["customer_id", "status"]])
    domains = adapter.value_domain_counts(ORDERS, ["status"], limit=5)
    assert domains["status"].total_distinct == 2
    assert len(recorder.scans()) == 3 and len(_settled(entries)) == 3
    assert adapter.cost_gate.spend_summary()["seconds_billed"] == 3.0


def test_an_escalation_the_budget_cannot_cover_is_skipped_and_noted(warehouse):
    adapter, recorder, _ = _adapter(warehouse, ceiling=1.0)
    _aggregates(adapter)
    assert adapter.exact_distinct_counts(ORDERS, ["customer_id"]) == {}
    assert adapter.value_domain_counts(ORDERS, ["status"], limit=5) == {}
    assert (
        adapter.distinct_combination_counts(ORDERS, [["customer_id", "status"]]) == {}
    )
    assert len(recorder.scans()) == 1
    notes = " ".join(adapter.table_notes(ORDERS))
    assert "escalation skipped" in notes and "value-domain probe skipped" in notes


def test_an_escalation_is_skipped_when_the_measured_budget_is_spent(warehouse):
    """An earlier statement that ran past its estimate leaves the estimates
    fitting and the budget gone: the optional scan is declined, not refused
    halfway through a profile."""

    adapter, recorder, _ = _adapter(warehouse, ceiling=4.0)
    _aggregates(adapter)
    adapter.cost_gate.record_billed(2.6)
    assert adapter.exact_distinct_counts(ORDERS, ["customer_id"]) == {}
    assert adapter.value_domain_counts(ORDERS, ["status"], limit=5) == {}
    assert len(recorder.scans()) == 1
    assert "skipped" in " ".join(adapter.table_notes(ORDERS))


# --- through the CLI --------------------------------------------------------


def _repo(tmp_path: Path, extra: str = "") -> Path:
    repo = tmp_path / "repo"
    (repo / ".dex").mkdir(parents=True)
    (repo / ".git").mkdir()
    (repo / ".dex" / "config.yml").write_text(
        "connector: motherduck\n"
        "motherduck:\n"
        f"  database: {DATABASE}\n"
        "  schemas: [shop]\n" + extra + "budget:\n"
        "  ceiling: 200\n"
        "  session_ceiling: 1000\n",
        encoding="utf-8",
    )
    return repo


def _cli(capsys, *argv: str) -> dict:
    capsys.readouterr()
    main(list(argv))
    return json.loads(capsys.readouterr().out)


@pytest.fixture
def live(tmp_path, warehouse, monkeypatch):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    monkeypatch.setattr(md_adapter, "_default_connect", _Recorder(warehouse).connect)
    return repo


def _ledger(repo: Path) -> list[dict]:
    path = repo / ".dex" / "spend.jsonl"
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line]


def test_profile_asks_then_runs_within_the_ceiling_and_flags_pii(live, capsys):
    ask = _cli(capsys, "explore", "profile", "shop.customers", "shop.orders")
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["paradigm"] == "compute_time"
    assert ask["data"]["estimated_seconds"] == 2.0
    assert _ledger(live) == []

    done = _cli(
        capsys, "explore", "profile", "shop.customers", "shop.orders", "--confirm"
    )
    assert done["status"] == "ok", done["errors"]
    datasets = {d["identifier"]: d for d in done["data"]["datasets"]}
    flagged = [
        c["name"]
        for c in datasets[f"{DATABASE}.shop.customers"]["columns"]
        if c.get("pii")
    ]
    assert flagged == ["email"]
    assert done["data"]["spend"]["seconds_billed"] >= 2.0
    assert "usd_billed" in done["data"]["spend"]
    settled = [r for r in _ledger(live) if r["entry"] == "settlement"]
    assert settled and all(r["command"] == "explore profile" for r in settled)
    assert "example.com" not in json.dumps(done)


def test_a_budget_too_small_for_the_profile_refuses_and_spends_nothing(live, capsys):
    out = _cli(
        capsys, "explore", "profile", "shop.orders", "--confirm", "--budget", "0.5"
    )
    assert out["status"] == "error"
    assert not [r for r in _ledger(live) if r["entry"] == "settlement"]


def test_query_asks_then_answers_and_refuses_a_write(live, capsys):
    _cli(capsys, "explore", "profile", "shop.orders", "--confirm")
    sql = "SELECT status, count(*) AS n FROM shop.orders GROUP BY 1 ORDER BY 1"
    assert _cli(capsys, "explore", "query", sql)["status"] == "needs_confirmation"
    done = _cli(capsys, "explore", "query", sql, "--confirm")
    assert done["status"] == "ok", done["errors"]
    assert done["data"]["cells"] == [["open", 750], ["paid", 250]]
    refused = _cli(
        capsys, "explore", "query", "CREATE TABLE shop.x AS SELECT 1", "--confirm"
    )
    assert refused["status"] == "error"


def test_a_wall_clock_instance_quotes_and_settles_the_cooldown(
    tmp_path, warehouse, monkeypatch, capsys
):
    repo = _repo(tmp_path, extra="  instance: standard\n")
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    monkeypatch.setattr(md_adapter, "_default_connect", _Recorder(warehouse).connect)
    ask = _cli(capsys, "explore", "profile", "shop.orders")
    assert ask["status"] == "needs_confirmation"
    assert ask["data"]["estimated_seconds"] == 61.0
    assert 60.0 in ask["data"]["per_table_seconds"].values()
    done = _cli(capsys, "explore", "profile", "shop.orders", "--confirm")
    assert done["status"] == "ok", done["errors"]
    tails = [r for r in _ledger(repo) if r.get("job_id") == pricing.COOLDOWN_LINE]
    assert [r["billed_seconds"] for r in tails] == [60.0]
    assert done["data"]["spend"]["seconds_billed"] > 60.0
