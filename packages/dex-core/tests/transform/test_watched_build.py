"""A build on a connector whose dbt adapter takes no server-side cap (#1817).

MotherDuck's dbt-duckdb has no statement timeout Dex can set per build, so Dex
holds dbt to the confirmed budget on the wall clock and stops it there, the
whole process tree included. These tests run real subprocesses standing in
for dbt, so the stop is the operating system's, not a mock's.
"""

from __future__ import annotations

import importlib
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core.adapters.motherduck import MotherDuckAdapter
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.transform import commands
from exmergo_dex_core.transform.build import DbtStoppedAtBudgetError, watched_runner

# The module, not the `build` function the package re-exports under its name.
build_module = importlib.import_module("exmergo_dex_core.transform.build")


def _python(code: str) -> list[str]:
    return [sys.executable, "-c", code]


def test_a_run_inside_the_budget_returns_what_dbt_printed(tmp_path: Path):
    run = watched_runner(30, tmp_path)

    done = run(_python("print('built')"))

    assert done.returncode == 0
    assert done.stdout.strip() == "built"


def test_a_run_past_the_budget_is_stopped_with_its_children(tmp_path: Path):
    """The grandchild stands in for the Python a Windows `dbt.exe` launcher
    starts beneath itself: it would write its file after the budget ran out,
    and a stop that ended only the launcher would leave it to."""

    marker = tmp_path / "still-running"
    child = (
        f"import time, pathlib; time.sleep(3); pathlib.Path({str(marker)!r}).touch()"
    )
    parent = (
        "import subprocess, sys, time; "
        f"subprocess.Popen([sys.executable, '-c', {child!r}]); time.sleep(30)"
    )
    run = watched_runner(1.0, tmp_path)

    started = time.monotonic()
    with pytest.raises(DbtStoppedAtBudgetError) as stopped:
        run(_python(parent))

    assert time.monotonic() - started < 15
    assert stopped.value.seconds == 1.0
    assert "stopped it" in str(stopped.value)
    time.sleep(4)
    assert not marker.exists()


def test_the_deadline_spans_every_invocation(tmp_path: Path):
    run = watched_runner(1.5, tmp_path)
    run(_python("import time; time.sleep(1)"))

    with pytest.raises(DbtStoppedAtBudgetError):
        run(_python("import time; time.sleep(5)"))


def test_the_build_hands_its_dbt_run_to_the_watched_runner(tmp_path, monkeypatch):
    (tmp_path / "dbt_project.yml").write_text("name: p\nprofile: p\n", "utf-8")
    (tmp_path / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n", "utf-8"
    )
    monkeypatch.delenv("DBT_PROFILES_DIR", raising=False)
    monkeypatch.setattr(build_module, "_dbt_executable", lambda: "dbt")
    held: list[float] = []
    hook = lambda: "stopped"  # noqa: E731

    def watched(budget, cwd, env=None, *, on_deadline=None):
        held.append(budget)
        real = watched_runner(budget, cwd, env, on_deadline=on_deadline)
        return lambda argv: real(_python("import time; time.sleep(30)"))

    monkeypatch.setattr(build_module, "watched_runner", watched)

    with pytest.raises(DbtStoppedAtBudgetError) as stopped:
        build_module.build(
            tmp_path,
            target="dev",
            ceiling=60,
            confirmed=True,
            paradigm=Paradigm.COMPUTE_TIME,
            connector="motherduck",
            estimate=1.0,
            budget_seconds=1.0,
            on_deadline=hook,
        )

    assert held == [1.0]
    assert stopped.value.stop == "stopped"


# --- what the build is held to, and what it settles at ------------------------


def _gate(ceiling=15.0, session_ceiling=None, session_spent=0.0):
    from exmergo_dex_core.guards.cost_guard import CostGate

    return CostGate(
        paradigm=Paradigm.COMPUTE_TIME,
        connector="motherduck",
        command="transform build",
        ceiling=ceiling,
        confirmed=True,
        session_ceiling=session_ceiling,
        session_spent=session_spent,
        record=lambda entry: None,
    )


def test_only_a_watched_connector_is_held_on_the_wall_clock():
    adapter = SimpleNamespace(cost_gate=_gate(), warehouse_uptime=None)

    assert commands._watched_budget("snowflake", adapter, 15).seconds is None
    assert commands._watched_budget("motherduck", adapter, 15).seconds is not None


def test_dbt_gets_the_whole_budget_not_the_estimate():
    """The live check caught it: a gate caps by its booking, and a build books
    its estimate, so a one-second estimate stopped dbt after one second of a
    fifteen-second budget, before it had started."""

    gate = _gate(ceiling=15.0)
    gate.preflight_command(1.0)
    adapter = SimpleNamespace(cost_gate=gate, warehouse_uptime=None)

    watched = commands._watched_budget("motherduck", adapter, 15.0)

    assert watched.seconds == 15.0
    commands._release_watched(adapter, watched)
    # Given back, so a --verify phase after the build finds its budget.
    assert gate.try_charge(13.0)


def test_the_budget_holds_the_cooldown_back():
    gate = _gate(ceiling=120.0)
    gate.preflight_command(1.0)
    uptime = SimpleNamespace(pending=lambda: 60.0)
    adapter = SimpleNamespace(cost_gate=gate, warehouse_uptime=uptime)

    watched = commands._watched_budget("motherduck", adapter, 120.0)

    assert watched.seconds == 60.0


def test_the_day_s_remaining_budget_binds_too():
    gate = _gate(ceiling=60.0, session_ceiling=60.0, session_spent=50.0)
    gate.preflight_command(1.0)
    adapter = SimpleNamespace(cost_gate=gate, warehouse_uptime=None)

    assert commands._watched_budget("motherduck", adapter, 60.0).seconds == 10.0


def test_with_no_gate_the_ceiling_holds_the_build():
    assert commands._watched_budget("motherduck", None, 25).seconds == 25.0


def _motherduck(instance: str) -> MotherDuckAdapter:
    adapter = object.__new__(MotherDuckAdapter)
    adapter.target = SimpleNamespace(instance=instance)  # type: ignore[attr-defined]
    return adapter


def test_pulse_settles_each_model_at_one_cu_second_at_least():
    summary = {
        "nodes": [
            {"execution_time": 0.3},
            {"execution_time": 2.5},
            {"execution_time": 0},  # skipped: ran nothing, billed nothing
        ]
    }

    assert commands._billed_execution_seconds(summary, _motherduck("pulse")) == 3.5
    assert commands._billed_execution_seconds(
        summary, _motherduck("standard")
    ) == pytest.approx(2.8)
    assert commands._billed_execution_seconds(summary, object()) == pytest.approx(2.8)


class _Store:
    def __init__(self):
        self.rows: list[dict] = []

    def append_spend_log(self, entry: dict) -> None:
        self.rows.append(entry)

    def spend_since(self, *args, **kwargs) -> float:
        return sum(float(row.get("billed_seconds") or 0) for row in self.rows)


def test_a_stopped_build_settles_at_what_it_ran(tmp_path: Path):
    store = _Store()
    engine = SimpleNamespace(_last_spend=None)

    commands._settle_raised_build_spend(
        engine,
        tmp_path,
        "dev",
        paradigm=Paradigm.COMPUTE_TIME,
        connector="motherduck",
        store=store,
        estimate=5.0,
        stopped_after=12.0,
    )

    assert engine._last_spend["seconds_billed"] == 12.0
    assert engine._last_spend["settled"] is True
    assert [row["billed_seconds"] for row in store.rows] == [12.0]


def test_the_deadline_hook_runs_while_dbt_is_alive_and_rides_on_the_error(
    tmp_path: Path,
):
    """The connector stops dbt's statement on the warehouse before Dex ends
    the client: on MotherDuck, ending dbt alone left its statement running."""

    seen: list[bool] = []
    marker = tmp_path / "alive"

    def hook():
        seen.append(marker.exists())
        return "stopped on the warehouse"

    run = watched_runner(1.5, tmp_path, on_deadline=hook)
    code = (
        f"import pathlib, time; pathlib.Path({str(marker)!r}).touch(); time.sleep(30)"
    )

    with pytest.raises(DbtStoppedAtBudgetError) as stopped:
        run(_python(code))

    assert seen == [True]
    assert stopped.value.stop == "stopped on the warehouse"


def test_a_failing_deadline_hook_still_stops_dbt(tmp_path: Path):
    def hook():
        raise RuntimeError("no connection")

    run = watched_runner(1.0, tmp_path, on_deadline=hook)

    started = time.monotonic()
    with pytest.raises(DbtStoppedAtBudgetError) as stopped:
        run(_python("import time; time.sleep(30)"))

    assert time.monotonic() - started < 15
    assert stopped.value.stop is None


class _Rows:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0]


class _FakeMotherDuck:
    """MotherDuck's two functions: dbt's statement is listed until it is
    interrupted, then gone after ``linger`` listings."""

    def __init__(self, *, linger: int = 0, refuse: bool = False):
        self.calls: list[tuple[str, list]] = []
        self.interrupted: set[int] = set()
        self.linger = linger
        self.refuse = refuse

    def execute(self, sql, params=None):
        self.calls.append((sql, list(params or [])))
        if "md_interrupt_server_connection" in sql:
            self.interrupted.add(params[0])
            return _Rows([(True,)])
        if self.refuse:
            raise RuntimeError("catalog unavailable")
        if "DISTINCT" in sql:
            return _Rows([(7,)])
        if 7 in self.interrupted and self.linger <= 0:
            return _Rows([])
        self.linger -= 1
        return _Rows([(7,)])


def _md_with(conn) -> MotherDuckAdapter:
    adapter = _motherduck("pulse")
    adapter._conn = conn  # type: ignore[attr-defined]
    return adapter


def test_dbt_s_statement_is_found_by_its_query_comment_and_interrupted():
    conn = _FakeMotherDuck()

    stop = _md_with(conn).stop_dbt_statements("analytics", "dev", wait_seconds=5)

    sql, params = conn.calls[0]
    assert "md_active_server_connections()" in sql
    assert params == [
        '/* {"app": "dbt"%',
        '%"profile_name": "analytics"%',
        '%"target_name": "dev"%',
    ]
    assert conn.interrupted == {7}
    assert stop.found == stop.interrupted == 1
    assert stop.confirmed
    assert "gone" in stop.describe()


def test_a_statement_that_lingers_is_timed_for_the_settlement():
    stop = _md_with(_FakeMotherDuck(linger=2)).stop_dbt_statements(
        "analytics", "dev", wait_seconds=5
    )

    assert stop.confirmed
    assert stop.lingered >= 1.0


def test_a_statement_still_running_when_polling_gives_up_is_reported():
    stop = _md_with(_FakeMotherDuck(linger=1000)).stop_dbt_statements(
        "analytics", "dev", wait_seconds=0.6
    )

    assert not stop.confirmed
    assert stop.still_running == 1
    assert "may still be billing" in stop.describe()


def test_a_listing_that_fails_is_reported_not_raised():
    stop = _md_with(_FakeMotherDuck(refuse=True)).stop_dbt_statements(
        "analytics", "dev"
    )

    assert not stop.confirmed
    assert stop.error == "RuntimeError"
    assert "could not list" in stop.describe()


def test_the_hook_names_the_project_s_profile_and_the_build_s_target(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text(
        "name: shop\nprofile: analytics\n", encoding="utf-8"
    )
    asked: list[tuple[str, str]] = []
    adapter = SimpleNamespace(stop_dbt_statements=lambda p, t: asked.append((p, t)))

    hook = commands._deadline_hook(adapter, tmp_path, "dev")
    assert hook is not None
    hook()

    assert asked == [("analytics", "dev")]


def test_the_profile_defaults_to_the_project_name(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
    asked: list[tuple[str, str]] = []
    adapter = SimpleNamespace(stop_dbt_statements=lambda p, t: asked.append((p, t)))

    hook = commands._deadline_hook(adapter, tmp_path, "dev")
    assert hook is not None
    hook()

    assert asked == [("shop", "dev")]


def test_an_adapter_that_cannot_stop_a_statement_gets_no_hook(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")

    assert commands._deadline_hook(SimpleNamespace(), tmp_path, "dev") is None


def test_an_interrupt_inside_the_hook_still_stops_dbt(tmp_path: Path):
    marker = tmp_path / "late"
    code = f"import time, pathlib; time.sleep(4); pathlib.Path({str(marker)!r}).touch()"

    def hook():
        raise KeyboardInterrupt

    run = watched_runner(1.0, tmp_path, on_deadline=hook)

    with pytest.raises(KeyboardInterrupt):
        run(_python(code))

    time.sleep(5)
    assert not marker.exists()


def test_what_dbt_ran_caps_the_verification_after_it():
    """dbt's seconds are ledgered outside the gate, so a --verify phase after
    a 10-second build of a 15-second budget gets 5 seconds, not 15."""

    gate = _gate(ceiling=15.0)
    gate.preflight_command(1.0)
    adapter = SimpleNamespace(cost_gate=gate, warehouse_uptime=None)
    watched = commands._watched_budget("motherduck", adapter, 15.0)

    watched = commands._spent_watched(
        adapter, watched, {"nodes": [{"execution_time": 10.0}]}
    )
    commands._release_watched(adapter, watched)

    assert gate.statement_cap(unit="compute-second") == 5
    assert gate.billed == 0.0  # dbt's own ledger row is the record


def test_each_thread_gets_its_share_of_the_clock(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text("name: p\nprofile: p\n", "utf-8")
    (tmp_path / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        "      threads: 3\n",
        "utf-8",
    )

    shared = commands._per_thread(commands.WatchedBudget(15.0, 4.0), tmp_path, "dev")

    assert (shared.seconds, shared.threads, shared.headroom) == (5.0, 3, 4.0)


def test_one_thread_keeps_the_whole_clock(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text("name: p\nprofile: p\n", "utf-8")

    shared = commands._per_thread(commands.WatchedBudget(15.0), tmp_path, "dev")

    assert (shared.seconds, shared.threads) == (15.0, 1)


@pytest.mark.parametrize(
    "setting",
    [
        "query-comment: 'run by {{ target.name }}'",
        "query-comment: {comment: custom, append: false}",
        "query-comment: {append: true}",
        "query-comment: null",
    ],
)
def test_a_query_comment_that_hides_dbt_s_statements_is_refused(
    tmp_path: Path, setting: str
):
    from exmergo_dex_core.transform.dev_target import DevTargetError

    (tmp_path / "dbt_project.yml").write_text(
        f"name: shop\nprofile: analytics\n{setting}\n", encoding="utf-8"
    )
    adapter = SimpleNamespace(stop_dbt_statements=lambda p, t: None)

    with pytest.raises(DevTargetError, match="query-comment"):
        commands._deadline_hook(adapter, tmp_path, "dev")


def test_a_query_comment_keeping_the_default_prefix_is_fine(tmp_path: Path):
    (tmp_path / "dbt_project.yml").write_text(
        "name: shop\nquery-comment: {append: false, job-label: true}\n",
        encoding="utf-8",
    )
    adapter = SimpleNamespace(stop_dbt_statements=lambda p, t: None)

    assert commands._deadline_hook(adapter, tmp_path, "dev") is not None


def test_a_stopped_run_s_output_names_the_nodes_it_finished():
    lines = [
        '{"info": {"name": "LogStartLine"}, "data": {}}',
        '{"info": {"name": "LogModelResult"}, "data": {"execution_time": 0.3}}',
        '{"info": {"name": "LogTestResult"}, "data": {"execution_time": 0.2}}',
        '{"info": {"name": "LogModelResult"}, "data": {"execution_t',
    ]

    assert build_module.finished_execution_times("\n".join(lines)) == [0.3, 0.2]


def test_the_stopped_run_carries_the_nodes_it_finished(tmp_path: Path):
    event = '{"info": {"name": "LogModelResult"}, "data": {"execution_time": 0.4}}'
    code = f"import time; print({event!r}, flush=True); time.sleep(30)"
    run = watched_runner(1.5, tmp_path)

    with pytest.raises(DbtStoppedAtBudgetError) as stopped:
        run(_python(code))

    assert stopped.value.finished == (0.4,)
