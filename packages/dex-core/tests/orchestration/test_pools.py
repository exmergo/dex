"""The Dex component's concurrency pool, derived from the connector (#1753).

The dbt assets join ``dex/<connector>`` (or the pool ``op.pool`` or
``orchestration.pool.name`` names), and dbt starts only once the instance is
known to hold the pool's limit: one on DuckDB, whose file takes one writer.
Real Dagster and real dbt over the fixture's demo warehouse, opt-in with
``DEX_TEST_ORCHESTRATION=1`` as the rest of this folder.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.demo.project import PROJECT_NAME
from exmergo_dex_core.orchestration_pool import PoolPolicy, dbt_started, pool_held

from .fixture import (
    GRAPH,
    OrchestrationFixture,
    build,
    dbt_executable,
    requires_orchestration,
)
from .harness import (
    FixtureLoadError,
    load_definitions,
    materialize,
    persistent_instance,
    query,
)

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
    from exmergo_dex_core.orchestration_pool import pool_policy

    assert pool_policy(None, _config("snowflake")) == PoolPolicy(
        "dex/snowflake", None, "connector", None
    )
    assert pool_policy(None, _config("bigquery", limit=3)) == PoolPolicy(
        "dex/bigquery", 3, "connector", "config"
    )
    # MotherDuck's deployment writes to MotherDuck, not to the local mirror.
    assert pool_policy(None, _config("motherduck")).limit is None


def test_duckdb_takes_one_writer_whatever_is_configured():
    from exmergo_dex_core.orchestration_pool import pool_policy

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


def test_a_partitioned_run_is_refused_before_its_relation_check_starts_dbt(
    built, tmp_path, monkeypatch
):
    """A partitioned model's run starts dbt twice, the relation check before
    the build (#1740), and one hold covers both. The pair: with the limit set,
    the same run starts the check."""

    from .fixture import INCREMENTAL_MODEL
    from .partition_runs import record_invocations, relation_reads, run

    day = "2026-03-05"
    definitions = load_definitions(built("partitioned"))
    started = record_invocations(monkeypatch)
    for pools, refused in (({}, True), ({"dex/duckdb": 1}, False)):
        with persistent_instance(
            tmp_path / f"home-{len(pools)}", pools=pools
        ) as instance:
            result = run(definitions, INCREMENTAL_MODEL, day, day, instance=instance)
            failure = _failure(instance, result.run_id)
        assert ("dbt was not started" in failure) is refused
        assert bool(relation_reads(started)) is not refused
        assert bool(started) is not refused
    # Never built, so the check itself refused the second.
    assert "never built" in failure


def test_an_op_pool_no_command_can_name_is_refused_at_load(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _with_attributes(fixture, op={"pool": "a`b"})
    with pytest.raises(FixtureLoadError, match="pool_name_refused"):
        load_definitions(fixture)


# --- run granularity ----------------------------------------------------------------


def _by_run(home: Path) -> Path:
    """An instance's home holding pools by run, each to one. It captures no
    compute logs: two runs in one process hold each other's capture open, and
    Dagster waits a minute on it at each run's end."""

    home.mkdir()
    (home / "dagster.yaml").write_text(
        "telemetry:\n  enabled: false\n"
        "concurrency:\n  pools:\n    default_limit: 1\n    granularity: run\n"
        "compute_logs:\n  module: dagster._core.storage.noop_compute_log_manager\n"
        "  class: NoOpComputeLogManager\n",
        encoding="utf-8",
    )
    return home


def _two_steps(tmp_path: Path, monkeypatch, **env: str) -> tuple[bool, Path]:
    """The two-op job on Dagster's multiprocess executor, under run
    granularity: whether the run succeeded, and what its steps wrote."""

    import dagster as dg
    from dagster._core.definitions.reconstruct import ReconstructableJob

    folder = tmp_path / "steps"
    folder.mkdir()
    monkeypatch.setenv("DEX_TEST_POOL_STEPS", str(folder))
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    job = ReconstructableJob.for_file(
        str(Path(__file__).with_name("pool_steps.py")), "two_steps"
    )
    with persistent_instance(_by_run(tmp_path / "home"), pools={}) as instance:
        result = dg.execute_job(job, instance=instance, raise_on_error=False)
        info = instance.event_log_storage.get_concurrency_info("dex/duckdb")
        # Whatever became of the steps, no slot stays claimed.
        assert not info.claimed_slots and not info.pending_steps
        return result.success, folder


def test_two_steps_of_one_run_never_overlap_under_run_granularity(
    tmp_path, monkeypatch
):
    success, folder = _two_steps(tmp_path, monkeypatch)
    assert success
    intervals = [
        tuple(map(float, (folder / name).read_text(encoding="utf-8").split()))
        for name in ("first", "second")
    ]
    assert _apart(intervals), intervals
    # The two did contend: one found the pool taken.
    assert len(list(folder.glob("*.waiting"))) == 1


def test_a_step_killed_in_its_hold_does_not_keep_the_pool(tmp_path, monkeypatch):
    """Its process gone, nothing freed the slot it claimed: the other step of
    the run, already waiting, reads that the step failed and takes it, once the
    dbt the killed step left behind has ended."""

    success, folder = _two_steps(
        tmp_path, monkeypatch, DEX_TEST_POOL_DIES="first", DEX_TEST_POOL_WAITS="second"
    )
    assert not success
    assert not (folder / "first").exists()
    start, _ = map(float, (folder / "second").read_text(encoding="utf-8").split())
    left_until = float((folder / "first.dbt").read_text(encoding="utf-8"))
    assert start >= left_until


def test_runs_no_queue_admitted_never_overlap_under_run_granularity(
    tmp_path, monkeypatch
):
    """Dagster holds a pool by run in its queue alone, which an in-process run
    never enters: the slot each step claims holds the two apart."""

    fixture = _fresh(tmp_path)
    definitions = load_definitions(fixture)
    home = _by_run(tmp_path / "home")

    def run():
        with persistent_instance(home, pools={}) as instance:
            return materialize(definitions, [MODEL], instance)

    with persistent_instance(home, pools={}):
        pass
    with _dbt_intervals(monkeypatch) as intervals:
        first, second = _concurrently(run)
    assert first.success and second.success
    assert len(intervals) == 2
    assert _apart(intervals), intervals


# --- the slot itself, at the moments that lost it -----------------------------------

POOL = PoolPolicy("dex/duckdb", 1, "connector", "connector")


def _step_context(instance, run_id: str, key: str = "dbt", attempt: int = 0):
    """What :func:`pool_held` asks of a step's context."""

    return SimpleNamespace(
        run_id=run_id,
        retry_number=attempt,
        instance=instance,
        log=SimpleNamespace(info=lambda message: None),
        get_step_execution_context=lambda: SimpleNamespace(
            step=SimpleNamespace(key=key)
        ),
    )


def _started_run(instance) -> str:
    """A run on the instance, going on."""

    import dagster as dg

    from .pool_steps import two_steps

    run = instance.create_run_for_job(two_steps, status=dg.DagsterRunStatus.STARTED)
    return run.run_id


def _after(seconds: float) -> threading.Event:
    passed = threading.Event()
    timer = threading.Timer(seconds, passed.set)
    timer.daemon = True
    timer.start()
    return passed


def _refused(context, pool: PoolPolicy = POOL) -> bool:
    from exmergo_dex_core.orchestration_templates import DexPoolError

    try:
        with pool_held(context, pool, expired=_after(1.2)):
            return False
    except DexPoolError as refusal:
        assert refusal.code == "pool_wait_timed_out"
        return True


@contextmanager
def _statements_meet(*starts: str) -> Iterator[None]:
    """Two threads' statements beginning so reach the database together: each
    waits, a moment at most, for the other's."""

    from sqlalchemy import event
    from sqlalchemy.engine import Engine

    barriers = {start: threading.Barrier(2) for start in starts}

    def meet(connection, cursor, statement, *_rest) -> None:
        for start, barrier in barriers.items():
            if statement.startswith(start):
                with suppress(threading.BrokenBarrierError):
                    barrier.wait(2)

    event.listen(Engine, "before_cursor_execute", meet)
    try:
        yield
    finally:
        event.remove(Engine, "before_cursor_execute", meet)


@pytest.mark.parametrize("left", [False, True], ids=["free", "left_by_a_dead_step"])
def test_two_steps_claiming_one_slot_at_once_do_not_both_get_it(tmp_path, left):
    """Both read the slot free before either writes: Dagster's own claim told
    both they had it, on the first run of a fresh instance as on any other. So
    too where both free the slot a dead step left and then claim it."""

    home = _by_run(tmp_path / "home")
    inside: list[str] = []
    overlapped: list[list[str]] = []
    guard = threading.Lock()
    with persistent_instance(home, pools={}) as instance:
        runs = [_started_run(instance) for _ in range(2)]
        if left:
            storage = instance.event_log_storage
            storage.initialize_concurrency_limit_to_default(POOL.name)
            assert storage.claim_concurrency_slot(POOL.name, "gone", "dbt").is_claimed
    waiting = iter(runs)

    def step() -> None:
        with guard:
            run_id = next(waiting)
        # An instance of its own, as another process has.
        with (
            persistent_instance(home, pools={}) as own,
            pool_held(_step_context(own, run_id), POOL, expired=_after(60)),
        ):
            with guard:
                inside.append(run_id)
                overlapped.append(list(inside))
            time.sleep(1)
            with guard:
                inside.remove(run_id)

    with _statements_meet(
        "INSERT INTO pending_steps", "UPDATE concurrency_slots SET run_id"
    ):
        _concurrently(step)
    assert sorted(map(len, overlapped)) == [1, 1], overlapped


def test_a_slot_past_the_limit_is_never_taken(tmp_path):
    with persistent_instance(_by_run(tmp_path / "home"), pools={}) as instance:
        import sqlalchemy

        storage = instance.event_log_storage
        storage.initialize_concurrency_limit_to_default(POOL.name)
        with storage.index_connection() as connection:
            connection.execute(
                sqlalchemy.text(
                    "INSERT INTO concurrency_slots (concurrency_key, deleted) "
                    "VALUES (:pool, false)"
                ),
                {"pool": POOL.name},
            )
        assert storage.get_concurrency_info(POOL.name).slot_count == 2
        first, second = (_started_run(instance) for _ in range(2))
        with pool_held(_step_context(instance, first), POOL):
            assert _refused(_step_context(instance, second))
        assert not _refused(_step_context(instance, second))


@pytest.mark.parametrize("read", [2, 3], ids=["lowered", "lowered_while_waiting"])
def test_a_lowered_limit_holds_while_a_deleted_slot_is_still_held(tmp_path, read):
    """Lowered from three to two with every slot held, the pool keeps the third
    holder in a deleted slot. The other two gone, two slots are free and one
    step may start: two claiming at once, whichever limit they read, are not
    both let in."""

    from exmergo_dex_core.orchestration_pool import _claim, _Step

    home = _by_run(tmp_path / "home")
    with persistent_instance(home, pools={}) as instance:
        storage = instance.event_log_storage
        storage.set_concurrency_slots(POOL.name, 3)
        for run in ("a", "b", "c"):
            assert storage.claim_concurrency_slot(POOL.name, run, "dbt").is_claimed
        storage.set_concurrency_slots(POOL.name, 2)
        # Dagster deletes the last slot, and keeps the row until it is freed.
        for run in ("a", "b"):
            storage.free_concurrency_slot_for_step(run, "dbt")
        info = storage.get_concurrency_info(POOL.name)
        assert [slot.run_id for slot in info.claimed_slots] == ["c"]
        steps = iter([_Step(run, "dbt", 0, instance) for run in ("d", "e")])

        def claim() -> bool:
            return _claim(storage, POOL.name, read, next(steps))

        with _statements_meet("UPDATE concurrency_slots SET run_id"):
            assert sorted(_concurrently(claim)) == [False, True]
        # The pair: the deleted slot freed, the second has its place.
        storage.free_concurrency_slot_for_step("c", "dbt")
        assert _claim(storage, POOL.name, read, _Step("f", "dbt", 0, instance))
        assert not _claim(storage, POOL.name, read, _Step("g", "dbt", 0, instance))


def test_the_default_slots_another_step_made_first_are_taken(tmp_path, monkeypatch):
    """On Postgres the later of two steps making the default's slots at once is
    refused by the database, and the slots are there. The pair: refused with no
    slot made, it is raised."""

    with persistent_instance(_by_run(tmp_path / "home"), pools={}) as instance:
        storage = instance.event_log_storage
        makes = storage.initialize_concurrency_limit_to_default

        def refused(pool: str) -> bool:
            raise RuntimeError("current transaction is aborted")

        def late(pool: str) -> bool:
            makes(pool)
            return refused(pool)

        context = _step_context(instance, _started_run(instance))
        monkeypatch.setattr(storage, "initialize_concurrency_limit_to_default", refused)
        with pytest.raises(RuntimeError, match="aborted"), pool_held(context, POOL):
            pass
        monkeypatch.setattr(storage, "initialize_concurrency_limit_to_default", late)
        assert not _refused(context)


def test_a_retry_keeps_the_slot_its_failed_attempt_left(tmp_path):
    """The failed attempt's generator closes only later, and frees nothing."""

    with persistent_instance(_by_run(tmp_path / "home"), pools={}) as instance:
        run, other = (_started_run(instance) for _ in range(2))
        failed = pool_held(_step_context(instance, run), POOL)
        failed.__enter__()
        with pool_held(_step_context(instance, run, attempt=1), POOL):
            failed.__exit__(None, None, None)
            assert _refused(_step_context(instance, other))
        assert not _refused(_step_context(instance, other))


# --- the dbt of a step that is over ---------------------------------------------------

#: More output than a pipe holds, then a moment more: with nothing reading it,
#: it never ends.
_DBT = (
    "import sys, time; sys.stdout.write('x' * 1_000_000); sys.stdout.flush(); "
    "time.sleep(1.5)"
)


@pytest.mark.parametrize("granularity", ["op", "run"])
def test_the_dbt_a_failed_step_left_does_not_overlap_the_next_steps(
    tmp_path, granularity
):
    """Dagster frees a failed step's slot under op granularity itself, its dbt
    running or not. The next step has the slot, and waits for that dbt."""

    if granularity == "op":
        kept = persistent_instance(tmp_path / "home")
    else:
        kept = persistent_instance(_by_run(tmp_path / "home"), pools={})
    with kept as instance:
        storage = instance.event_log_storage
        failed, following = (_started_run(instance) for _ in range(2))

        def slot(run_id: str) -> None:
            if granularity == "op":
                claim = storage.claim_concurrency_slot(POOL.name, run_id, "dbt")
                assert claim.is_claimed

        slot(failed)
        context = _step_context(instance, failed)
        suspended = pool_held(context, POOL)
        suspended.__enter__()
        with subprocess.Popen(  # noqa: S603
            [sys.executable, "-c", _DBT], stdout=subprocess.PIPE
        ) as dbt:
            dbt_started(context, dbt)
            instance.report_run_failed(instance.get_run_by_id(failed))
            storage.free_concurrency_slot_for_step(failed, "dbt")
            slot(following)
            # The pair: while it runs, the wait ends at the build's timeout.
            next_step = _step_context(instance, following)
            assert _refused(next_step)
            assert dbt.poll() is None
            slot(following)
            with pool_held(next_step, POOL, expired=_after(60)):
                assert dbt.poll() is not None
        suspended.__exit__(None, None, None)


def test_steps_with_a_slot_each_all_wait_for_the_dbt_a_failed_step_left(tmp_path):
    """Under a limit of two: each counting one dbt, both would start beside it,
    and three would run. The pair: the dbt of a step that has its slot holds
    the other up for nothing."""

    pool = replace(POOL, limit=2, limit_from="config")
    with persistent_instance(tmp_path / "home") as instance:
        storage = instance.event_log_storage
        storage.set_concurrency_slots(pool.name, 2)
        runs = [_started_run(instance) for _ in range(3)]
        failed, first, second = (_step_context(instance, run) for run in runs)

        def slot(context) -> None:
            claim = storage.claim_concurrency_slot(pool.name, context.run_id, "dbt")
            assert claim.is_claimed

        def dbt() -> subprocess.Popen:
            return subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(60)"]
            )

        slot(failed)
        suspended = pool_held(failed, pool)
        suspended.__enter__()
        with dbt() as left, dbt() as running:
            try:
                dbt_started(failed, left)
                storage.free_concurrency_slot_for_step(failed.run_id, "dbt")
                slot(first)
                slot(second)
                assert _refused(first, pool)
                assert _refused(second, pool)
                left.kill()
                with pool_held(first, pool, expired=_after(60)):
                    dbt_started(first, running)
                    assert not _refused(second, pool)
                    assert running.poll() is None
            finally:
                left.kill()
                running.kill()
        suspended.__exit__(None, None, None)


# --- Dex's own build ------------------------------------------------------------------


def test_a_dev_build_waiting_for_the_pool_times_out_and_starts_no_dbt(
    built, tmp_path, monkeypatch
):
    """The pair: the pool free, the same build starts dbt."""

    from exmergo_dex_core.dagster import dev_build
    from exmergo_dex_core.orchestration_pool import _process_pool

    from .build_through import copy_fixture
    from .partition_runs import record_invocations

    # Its own warehouse, since the second build writes it.
    fixture = copy_fixture(built("scheduled"), tmp_path)
    # `transform build` parses the project before it loads the location.
    subprocess.run(  # noqa: S603
        [
            *(dbt_executable(), "parse", "--target", "dev"),
            *("--target-path", str(tmp_path / "artifacts")),
        ],
        cwd=fixture.dbt_dir,
        check=True,
        capture_output=True,
    )
    build_of = dev_build.DevBuild(
        target="dev",
        target_path=tmp_path / "artifacts",
        profiles_dir=fixture.dbt_dir,
        project_dir=fixture.dbt_dir,
        dbt_executable=dbt_executable(),
        environ=dict(os.environ),
        trace=dev_build.RunTrace(),
    )
    definitions = dev_build.load(fixture.orchestration_dir, build_of)
    unique_id = f"model.{PROJECT_NAME}.{MODEL}"
    started = record_invocations(monkeypatch)
    holder = _holder()
    with _process_pool("dex/duckdb", 1).held(None, holder, None):
        began = time.monotonic()
        waited = dev_build.materialize(
            definitions, [unique_id], build_of.trace, timeout=5
        )
        took = time.monotonic() - began
    assert waited.timed_out and not waited.success
    assert waited.materialized == ()
    assert started == [] and build_of.trace.invoked == 0
    # Well before the holder let go, which it never did.
    assert took < 60
    build_of.trace.expired.clear()
    dev_build.materialize(definitions, [unique_id], build_of.trace, timeout=300)
    assert len(started) == 1


def _holder():
    """A step of another run in this process, still going."""

    from exmergo_dex_core.orchestration_pool import _Step

    instance = SimpleNamespace(
        event_log_storage=SimpleNamespace(supports_global_concurrency_limits=False),
        get_run_by_id=lambda run_id: SimpleNamespace(is_finished=False),
        get_run_step_stats=lambda run_id, keys: [],
    )
    return _Step(run_id="another", key="dbt", attempt=0, instance=instance)
