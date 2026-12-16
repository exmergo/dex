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

    def watched(budget, cwd, env=None):
        held.append(budget)
        real = watched_runner(budget, cwd, env)
        return lambda argv: real(_python("import time; time.sleep(30)"))

    monkeypatch.setattr(build_module, "watched_runner", watched)

    with pytest.raises(DbtStoppedAtBudgetError):
        build_module.build(
            tmp_path,
            target="dev",
            ceiling=60,
            confirmed=True,
            paradigm=Paradigm.COMPUTE_TIME,
            connector="motherduck",
            estimate=1.0,
            budget_seconds=1.0,
        )

    assert held == [1.0]


# --- what the build is held to, and what it settles at ------------------------


class _Gate:
    def __init__(self, cap):
        self.cap = cap
        self.asked: list[dict] = []

    def statement_cap(self, **options):
        self.asked.append(options)
        return self.cap


def test_only_a_watched_connector_is_held_on_the_wall_clock():
    adapter = SimpleNamespace(cost_gate=_Gate(42), warehouse_uptime=None)

    assert commands._watched_budget("snowflake", adapter, 60) is None
    assert commands._watched_budget("motherduck", adapter, 60) == 42.0


def test_the_budget_holds_the_cooldown_back():
    gate = _Gate(30)
    uptime = SimpleNamespace(pending=lambda: 60.0)
    adapter = SimpleNamespace(cost_gate=gate, warehouse_uptime=uptime)

    commands._watched_budget("motherduck", adapter, 120)

    assert gate.asked[0]["reserve"] == 60.0
    assert gate.asked[0]["reserve_in_booking"] is True


def test_with_no_gate_the_ceiling_holds_the_build():
    assert commands._watched_budget("motherduck", None, 25) == 25.0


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
