"""The Dex component's concurrency pool, derived from the connector (#1753).

The dbt assets join ``dex/<connector>`` (or the pool ``op.pool`` or
``orchestration.pool.name`` names), and dbt starts only once the instance is
known to hold the pool's limit: one on DuckDB, whose file takes one writer.
Real Dagster and real dbt over the fixture's demo warehouse, opt-in with
``DEX_TEST_ORCHESTRATION=1`` as the rest of this folder.
"""

from __future__ import annotations

import json
import shutil
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.config import DexConfig

from .fixture import GRAPH, OrchestrationFixture, build, requires_orchestration
from .harness import load_definitions, materialize, persistent_instance, query

pytestmark = requires_orchestration

#: A model of the scheduled fixture with no parent model, so one run builds it.
MODEL = "stg_orders"


# --- helpers ------------------------------------------------------------------------


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    """A copy to edit and load, leaving the shared build as it was (the
    warehouse stays behind: a load reads none of it)."""

    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _with_config(fixture: OrchestrationFixture, **orchestration) -> None:
    path = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["orchestration"].update(orchestration)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _with_attributes(fixture: OrchestrationFixture, **attributes) -> None:
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"].update(attributes)
    fixture.defs_yaml.write_text(yaml.safe_dump(document, sort_keys=False))


def _fresh(tmp_path: Path) -> OrchestrationFixture:
    """A scheduled fixture of the test's own, whose warehouse no run built."""

    root = tmp_path / "fixture"
    root.mkdir()
    return build(root, "scheduled")


def _dbt_pools(definitions: Any) -> set[str | None]:
    """The pools of the dbt assets' ops; a source observation's op probes the
    source and runs no dbt, so it joins no pool."""

    return {
        a.op.pool
        for a in definitions.assets
        if not a.op.name.startswith("dex_observe_")
    }


def _graph(fixture: OrchestrationFixture) -> dict:
    return json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))


def _built_relations(fixture: OrchestrationFixture) -> set[str]:
    rows = query(fixture, "select table_name from information_schema.tables")
    return {name for (name,) in rows}


def _failure(instance, run_id: str) -> str:
    """The text of the run's step failure, as Dagster recorded it."""

    for record in instance.all_logs(run_id):
        event = record.dagster_event
        if event is not None and event.is_step_failure:
            error = event.step_failure_data.error
            texts = []
            while error is not None:
                texts.append(error.message)
                error = error.cause
            return "\n".join(texts)
    raise AssertionError(f"run {run_id} recorded no step failure")


@contextmanager
def _dbt_intervals(monkeypatch) -> Iterator[list[tuple[float, float]]]:
    """Each dbt run's start and end, as the component's step held them: the
    environment dbt is started in is entered inside the pool's hold."""

    from exmergo_dex_core.dagster import component

    held = component._job_environment
    intervals: list[tuple[float, float]] = []
    guard = threading.Lock()

    @contextmanager
    def timed(run_id: str):
        start = time.monotonic()
        try:
            with held(run_id):
                yield
        finally:
            with guard:
                intervals.append((start, time.monotonic()))

    monkeypatch.setattr(component, "_job_environment", timed)
    yield intervals


def _concurrently(work) -> list:
    """``work`` run on two threads released at the same moment."""

    barrier = threading.Barrier(2)
    results: list = [None, None]
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            barrier.wait()
            results[index] = work()
        except BaseException as error:  # pragma: no cover - reported below
            errors.append(error)

    threads = [threading.Thread(target=run, args=(i,), daemon=True) for i in range(2)]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + 600
    for thread in threads:
        thread.join(timeout=max(0.0, deadline - time.monotonic()))
    stalled = [index for index, thread in enumerate(threads) if thread.is_alive()]
    assert not stalled, f"workers still running after 600 s: {stalled}"
    assert not errors, errors
    return results


def _apart(intervals: list[tuple[float, float]]) -> bool:
    (_, a_end), (b_start, _) = sorted(intervals)
    return a_end <= b_start


# --- the pool derived at load -------------------------------------------------------


def test_the_dbt_assets_join_the_connectors_pool(built):
    fixture = built("scheduled")
    definitions = load_definitions(fixture)
    assert _dbt_pools(definitions) == {"dex/duckdb"}
    assert _graph(fixture)["pool"] == {
        "name": "dex/duckdb",
        "limit": 1,
        "name_from": "connector",
        "limit_from": "connector",
    }


def test_orchestration_pool_name_names_the_pool(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _with_config(fixture, pool={"name": "warehouse-writers"})
    definitions = load_definitions(fixture)
    assert _dbt_pools(definitions) == {"warehouse-writers"}
    graph = _graph(fixture)["pool"]
    assert (graph["name"], graph["limit"], graph["name_from"]) == (
        "warehouse-writers",
        1,
        "config",
    )


def test_an_op_pool_wins_and_is_still_held_to_one_writer(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _with_config(fixture, pool={"name": "from-config"})
    _with_attributes(fixture, op={"pool": "from-op"})
    definitions = load_definitions(fixture)
    assert _dbt_pools(definitions) == {"from-op"}
    graph = _graph(fixture)["pool"]
    assert (graph["name"], graph["limit"], graph["name_from"]) == ("from-op", 1, "op")


# --- the derivation, for connectors with no fixture ---------------------------------


def _config(connector: str, **pool) -> DexConfig:
    return DexConfig.model_validate(
        {"connector": connector, "orchestration": {"vendor": "dagster", "pool": pool}}
    )


def test_a_warehouse_connector_joins_its_pool_with_no_limit_unless_one_is_set():
    from exmergo_dex_core.dagster import PoolPolicy
    from exmergo_dex_core.dagster.component import pool_policy

    assert pool_policy(None, _config("snowflake")) == PoolPolicy(
        "dex/snowflake", None, "connector", None
    )
    assert pool_policy(None, _config("bigquery", limit=3)) == PoolPolicy(
        "dex/bigquery", 3, "connector", "config"
    )
    # MotherDuck's deployment writes to MotherDuck, not to the local mirror.
    assert pool_policy(None, _config("motherduck")).limit is None


def test_duckdb_takes_one_writer_whatever_is_configured():
    from exmergo_dex_core.dagster.component import pool_policy

    assert pool_policy(None, _config("duckdb")).limit == 1
    assert pool_policy(None, _config("duckdb", limit=1)).limit_from == "connector"


# --- the run-time guard -------------------------------------------------------------


def test_two_materializations_on_duckdb_never_overlap(tmp_path, monkeypatch):
    """The issue's acceptance: two runs launched at the same moment on one
    instance, the pool's limit set as an operator sets it, run dbt one after
    the other, and both succeed."""

    fixture = _fresh(tmp_path)
    definitions = load_definitions(fixture)
    home = tmp_path / "dagster-home"
    with persistent_instance(home):
        pass  # the limit, set once, as `dagster instance concurrency set` does

    def run():
        with persistent_instance(home, pools={}) as instance:
            return materialize(definitions, [MODEL], instance)

    with _dbt_intervals(monkeypatch) as intervals:
        first, second = _concurrently(run)
    assert first.success and second.success
    assert len(intervals) == 2
    assert _apart(intervals), intervals


@pytest.mark.parametrize("pools", [{}, {"dex/duckdb": 2}], ids=["no_limit", "two"])
def test_an_instance_without_the_limit_refuses_before_dbt_starts(tmp_path, pools):
    fixture = _fresh(tmp_path)
    definitions = load_definitions(fixture)
    with persistent_instance(tmp_path / "dagster-home", pools=pools) as instance:
        result = materialize(definitions, [MODEL], instance)
        failure = _failure(instance, result.run_id)
    assert not result.success
    assert "pool 'dex/duckdb'" in failure
    assert "dagster instance concurrency set dex/duckdb 1" in failure
    assert "a DuckDB file takes one writer" in failure
    assert MODEL not in _built_relations(fixture)


def test_one_pool_name_with_two_limits_in_one_process_is_refused():
    from exmergo_dex_core.dagster import DexPoolError
    from exmergo_dex_core.dagster.component import _process_pool

    first = _process_pool("dex/test-conflict", 1)
    assert _process_pool("dex/test-conflict", 1) is first
    with pytest.raises(DexPoolError, match="held to a limit of 1 in this process"):
        _process_pool("dex/test-conflict", 2)


def test_an_ephemeral_instance_serializes_its_own_runs(tmp_path, monkeypatch):
    """An ephemeral instance keeps no pool limits; its runs are this
    process's, and a process-wide hold of the pool's size keeps them apart."""

    fixture = _fresh(tmp_path)
    definitions = load_definitions(fixture)
    with _dbt_intervals(monkeypatch) as intervals:
        first, second = _concurrently(lambda: materialize(definitions, [MODEL]))
    assert first.success and second.success
    assert len(intervals) == 2
    assert _apart(intervals), intervals
