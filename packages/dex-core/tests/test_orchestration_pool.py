"""The hold a step's dbt runs under in its concurrency pool (#1753), on its
own: no Dagster, no dbt. The instances and contexts here answer what
:mod:`exmergo_dex_core.orchestration_pool` asks of Dagster's; the same hold
under real Dagster and dbt is ``tests/orchestration/test_pools.py``.
"""

from __future__ import annotations

import errno
import json
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core import orchestration_pool
from exmergo_dex_core.config import OrchestrationPool
from exmergo_dex_core.orchestration_pool import PoolPolicy, dbt_started, pool_held
from exmergo_dex_core.orchestration_pool_processes import RecordedDbt
from exmergo_dex_core.orchestration_templates import DexPoolError, decode_refusal


class Ephemeral:
    """An instance that keeps no pool limits: its runs, and each step's status."""

    def __init__(self) -> None:
        self.event_log_storage = SimpleNamespace(
            supports_global_concurrency_limits=False
        )
        self.finished: set[str] = set()
        self.status: dict[tuple[str, str], str] = {}
        self.disposed = False

    def get_run_by_id(self, run_id: str):
        if self.disposed:
            raise RuntimeError("the instance is gone")
        return SimpleNamespace(is_finished=run_id in self.finished)

    def get_run_step_stats(self, run_id: str, step_keys: list[str]):
        return [
            SimpleNamespace(status=SimpleNamespace(value=self.status[run_id, key]))
            for key in step_keys
            if (run_id, key) in self.status
        ]


def _context(instance, run_id: str = "run", key: str = "step", attempt: int = 0):
    return SimpleNamespace(
        run_id=run_id,
        retry_number=attempt,
        instance=instance,
        log=SimpleNamespace(info=lambda message: None),
        get_step_execution_context=lambda: SimpleNamespace(
            step=SimpleNamespace(key=key)
        ),
    )


@pytest.fixture
def pool(request) -> PoolPolicy:
    return PoolPolicy(f"test/{request.node.name[:80]}", 1, "config", "connector")


def _expired(after: float) -> threading.Event:
    event = threading.Event()
    timer = threading.Timer(after, event.set)
    timer.daemon = True
    timer.start()
    return event


def _abandoned(context, pool: PoolPolicy, process=None):
    """A step whose generator took the hold and was left suspended, as Dagster
    leaves one whose step fails on what it yielded. Keep what it returns: the
    generator closes, and lets go, once nothing references it."""

    def step():
        with pool_held(context, pool):
            dbt_started(context, process)
            yield

    generator = step()
    next(generator)
    return generator


def _refused(context, pool: PoolPolicy, after: float = 1.2) -> DexPoolError:
    with (
        pytest.raises(DexPoolError) as refused,
        pool_held(context, pool, expired=_expired(after)),
    ):
        raise AssertionError("dbt would have started")
    return refused.value


# --- a step that is over keeps no hold ---------------------------------------------


def _step_fails(instance):
    instance.status["run", "step"] = "FAILURE"


def _run_ends(instance):
    instance.finished.add("run")


def _instance_goes(instance):
    instance.disposed = True


@pytest.mark.parametrize("ends", [_step_fails, _run_ends, _instance_goes])
def test_a_step_left_suspended_keeps_the_pool_only_until_it_is_over(pool, ends):
    instance = Ephemeral()
    instance.status["run", "step"] = "IN_PROGRESS"
    left = _abandoned(_context(instance), pool)
    # The pair: while the step runs, nothing takes its slot.
    assert _refused(_context(Ephemeral(), "next"), pool).code == "pool_wait_timed_out"
    ends(instance)
    with pool_held(_context(Ephemeral(), "next"), pool, expired=_expired(30)):
        pass
    left.close()


def test_a_retry_takes_the_hold_its_failed_attempt_left(pool):
    # A step up for retry reads as in progress: the attempt says it is over.
    instance = Ephemeral()
    instance.status["run", "step"] = "IN_PROGRESS"
    left = _abandoned(_context(instance), pool)
    with pool_held(_context(instance, attempt=1), pool, expired=_expired(30)):
        pass
    left.close()


def test_the_slot_of_a_failed_step_waits_for_its_dbt_to_exit(pool):
    """dbt runs on after Dagster fails the step. Its output, which nothing
    reads any more, is more than a pipe holds: it is read, or dbt never ends."""

    instance = Ephemeral()
    program = (
        "import sys, time\n"
        "sys.stdout.write('x' * 1_000_000)\n"
        "sys.stdout.flush()\n"
        "time.sleep(1.5)\n"
    )
    with subprocess.Popen(  # noqa: S603
        [sys.executable, "-c", program], stdout=subprocess.PIPE
    ) as process:
        left = _abandoned(_context(instance), pool, process)
        instance.status["run", "step"] = "FAILURE"
        with pool_held(_context(Ephemeral(), "next"), pool, expired=_expired(60)):
            assert process.poll() is not None
        left.close()


# --- the dbt recorded for an instance that lasts --------------------------------------


def _sleeping() -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])


def _until_none_runs(recorded: RecordedDbt) -> bool:
    deadline = time.monotonic() + 30
    while recorded.running():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.05)
    return True


def test_a_recorded_dbt_is_read_as_running_until_it_exits(tmp_path):
    recorded = RecordedDbt(str(tmp_path), "dex/duckdb")
    with _sleeping() as process:
        try:
            recorded.add("run", "step", process, lambda: False)
            assert len(recorded.running()) == 1
            # Another pool's steps do not wait for it.
            assert RecordedDbt(str(tmp_path), "dex/other").running() == []
        finally:
            process.kill()
        assert _until_none_runs(recorded)
    # Nothing is left behind.
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == []


def test_a_record_names_one_process_of_one_host(tmp_path):
    """One whose process id the system has given to another since is removed;
    one of another host, whose processes cannot be read, holds nothing up."""

    recorded = RecordedDbt(str(tmp_path), "dex/duckdb")
    with _sleeping() as process:
        try:
            recorded.add("run", "step", process, lambda: False)
            (record,) = recorded.running()
            held = json.loads(record.read_text(encoding="utf-8"))
            for changed, kept in (({"started": "then"}, False), ({"host": "b"}, True)):
                other = record.with_name("other.json")
                other.write_text(json.dumps({**held, **changed}), encoding="utf-8")
                assert recorded.running() == [record]
                assert other.exists() is kept
        finally:
            process.kill()


@pytest.mark.parametrize("lost", ["folder", "disk"])
def test_a_dbt_that_cannot_be_recorded_is_stopped_and_refused(
    tmp_path, monkeypatch, lost
):
    """Left running, it would overlap the next step's should this one fail."""

    if lost == "folder":
        (tmp_path / "dex_pools").write_text("", encoding="utf-8")
    else:

        def full(*_args, **_kwargs):
            raise OSError(errno.ENOSPC, "no space")

        monkeypatch.setattr(Path, "write_text", full)
    recorded = RecordedDbt(str(tmp_path), "dex/duckdb")
    with _sleeping() as process:
        try:
            with pytest.raises(DexPoolError) as refused:
                recorded.add("run", "step", process, lambda: False)
            # Stopped, and waited for.
            assert process.returncode is not None
        finally:
            process.kill()
    assert refused.value.code == "pool_dbt_not_recorded"
    assert "dex/duckdb" in refused.value.message
    assert recorded.running() == []


# --- a wait ends at the build's timeout -----------------------------------------------


def test_a_wait_ends_at_the_builds_timeout_and_takes_nothing(pool):
    instance = Ephemeral()
    with pool_held(_context(instance), pool):
        started = time.monotonic()
        refused = _refused(_context(instance, "second"), pool, after=0.2)
        assert time.monotonic() - started < 10
    assert refused.code == "pool_wait_timed_out"
    assert pool.name in refused.message
    # The refused step left nothing behind: the next one starts at once.
    with pool_held(_context(instance, "third"), pool, expired=_expired(30)):
        pass


def test_a_free_pool_is_not_taken_once_the_timeout_passed(pool):
    passed = threading.Event()
    passed.set()
    with (
        pytest.raises(DexPoolError, match="timeout passed"),
        pool_held(_context(Ephemeral()), pool, expired=passed),
    ):
        raise AssertionError("dbt would have started")


# --- one hold for a step -------------------------------------------------------------


def test_a_step_inside_its_own_hold_does_not_wait_for_itself(pool):
    context = _context(Ephemeral())
    with pool_held(context, pool):
        with pool_held(context, pool, expired=_expired(30)):
            pass
        # The inner exit let nothing go.
        assert _refused(_context(Ephemeral(), "next"), pool).code


def test_no_limit_holds_nothing():
    pool = PoolPolicy("test/none", None, "connector", None)
    with pool_held(None, pool), pool_held(None, pool), pool_held(None, None):
        dbt_started(None, object())


def test_one_pool_name_with_two_limits_in_one_process_is_refused(pool):
    first = orchestration_pool._process_pool(pool.name, 1)
    assert orchestration_pool._process_pool(pool.name, 1) is first
    with pytest.raises(DexPoolError, match="held to a limit of 1 in this process"):
        orchestration_pool._process_pool(pool.name, 2)


# --- every name the config takes, a refusal prints ----------------------------------


@pytest.mark.parametrize(
    "name", ["dex/duckdb", "warehouse:writers", "a.b-c_d/e:f", "_x", "9", "a" * 128]
)
def test_a_configured_pool_name_is_printed_in_the_command_that_sets_it(name):
    assert OrchestrationPool(name=name).name == name
    refused = DexPoolError("pool_limit_not_held", pool=name, limit=1, basis="connector")
    assert f"`dagster instance concurrency set {name} 1`" in refused.message
    # The wire form gives the name back whole.
    code, params = decode_refusal(str(refused))
    assert (code, params["pool"], params["limit"]) == ("pool_limit_not_held", name, "1")


@pytest.mark.parametrize(
    "name", ["a]b", "a b", "a`b", "$(x)", "a;b", "a'b", "-x", "a\\b", "a" * 129, "é"]
)
def test_a_name_no_refusal_could_print_is_refused_in_the_config(name):
    with pytest.raises(ValueError, match=r"orchestration\.pool\.name"):
        OrchestrationPool(name=name)
    assert (
        "<withheld>"
        in DexPoolError(
            "pool_limit_not_held", pool=name, limit=1, basis="connector"
        ).message
    )
