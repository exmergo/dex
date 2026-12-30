"""A job of two ops in one pool, for a test to run on Dagster's multiprocess
executor (#1753): each step runs in a process of its own, as a deployment's
do, and holds the pool as the component's dbt steps do.

Loaded by path, in the processes Dagster starts. What each step did is written
to the folder ``DEX_TEST_POOL_STEPS`` names: ``<step>.ready`` before it tries
the pool, ``<step>.waiting`` once it found the pool taken, ``<step>.held`` once
it has the hold, ``<step>`` its start and end once it let go, and
``<step>.dbt`` when the process a killed step left behind ended.

Neither step tries the pool before both are ready, and the one that has it
keeps it until the other was seen waiting, or holding too, which is the
overlap the test refuses. Every wait is bounded.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import dagster as dg

from exmergo_dex_core import orchestration_pool
from exmergo_dex_core.orchestration_pool import PoolPolicy, dbt_started, pool_held

POOL = PoolPolicy("dex/duckdb", 1, "connector", "connector")

#: More than two processes take to start apart on a loaded runner.
_DEADLINE_SECONDS = 60

#: Stands for a dbt that outlives the step that started it.
_LEFT = (
    "import pathlib, sys, time; time.sleep(4); "
    "pathlib.Path(sys.argv[1]).write_text(str(time.time()))"
)


def _until(seen: Callable[[], bool], what: str) -> None:
    deadline = time.monotonic() + _DEADLINE_SECONDS
    while not seen():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"waited {_DEADLINE_SECONDS} s for {what}")
        time.sleep(0.02)


def _step(context, other: str) -> None:
    folder = Path(os.environ["DEX_TEST_POOL_STEPS"])
    name = context.op.name

    def wrote(step: str, *what: str) -> bool:
        return any((folder / f"{step}.{it}").exists() for it in what)

    # What the hold says as it finds the pool taken, in this process alone.
    orchestration_pool._log_wait = lambda context, pool: (
        folder / f"{name}.waiting"
    ).touch()
    (folder / f"{name}.ready").touch()
    _until(lambda: wrote(other, "ready"), f"the step {other} to be ready")
    if name == os.environ.get("DEX_TEST_POOL_WAITS"):
        _until(lambda: wrote(other, "held"), f"the step {other} to hold the pool")
    with pool_held(context, POOL):
        start = time.time()
        (folder / f"{name}.held").touch()
        _until(
            lambda: wrote(other, "waiting", "held"), f"the step {other} to try the pool"
        )
        if name == os.environ.get("DEX_TEST_POOL_DIES"):
            left = subprocess.Popen(  # noqa: S603
                [sys.executable, "-c", _LEFT, str(folder / f"{name}.dbt")],
                stdout=subprocess.DEVNULL,
            )
            dbt_started(context, left)
            os._exit(1)
        # Long enough for the other to come in, if nothing holds it.
        time.sleep(1)
        (folder / name).write_text(f"{start} {time.time()}", encoding="utf-8")


@dg.op(pool=POOL.name)
def first(context) -> None:
    _step(context, "second")


@dg.op(pool=POOL.name)
def second(context) -> None:
    _step(context, "first")


@dg.job
def two_steps():
    first()
    second()
