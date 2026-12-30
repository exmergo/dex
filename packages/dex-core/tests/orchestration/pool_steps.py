"""A job of two ops in one pool, for a test to run on Dagster's multiprocess
executor (#1753): each step runs in a process of its own, as a deployment's
do, and holds the pool as the component's dbt steps do.

Loaded by path, in the processes Dagster starts. What each step did is written
to the folder ``DEX_TEST_POOL_STEPS`` names: ``<step>.held`` once it has the
hold, ``<step>`` its start and end once it let go.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import dagster as dg

from exmergo_dex_core.orchestration_pool import PoolPolicy, pool_held

POOL = PoolPolicy("dex/duckdb", 1, "connector", "connector")


def _step(context) -> None:
    folder = Path(os.environ["DEX_TEST_POOL_STEPS"])
    name = context.op.name
    if name == os.environ.get("DEX_TEST_POOL_WAITS"):
        # Not before the other step holds the pool.
        while not list(folder.glob("*.held")):
            time.sleep(0.1)
    with pool_held(context, POOL):
        start = time.time()
        (folder / f"{name}.held").touch()
        if name == os.environ.get("DEX_TEST_POOL_DIES"):
            time.sleep(2)
            os._exit(1)
        # Longer than the two processes take to start apart.
        time.sleep(4)
        (folder / name).write_text(f"{start} {time.time()}", encoding="utf-8")


@dg.op(pool=POOL.name)
def first(context) -> None:
    _step(context)


@dg.op(pool=POOL.name)
def second(context) -> None:
    _step(context)


@dg.job
def two_steps():
    first()
    second()
