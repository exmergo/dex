"""The end-to-end chain's break cases at steps 2 and 8 (#1744).

Each case sets up a fresh demo as ``test_demo_chain.py`` does, under the same
network guard, breaks one thing, and fails at the stage that thing feeds. The
pair of each is a stage of the chain itself:

- **No deadline** (step 2): with only the grain declared, the plan derives the
  mart's entry with ``evidence: default`` and no deadline. Its pair is step 2's
  entry, carrying the declared deadline.
- **A broken code location** (step 2): ``project`` misspelled in the demo's
  ``defs.yaml``. The plan's load check raises ``CodeLocationLoadError`` and no
  plan is stored. Its pair is step 2's ``loaded``.
- **A never-built partitioned model** (step 8): the one-week run before the
  whole-range full refresh is refused before dbt builds, naming the flag and the
  range. Its pair is step 8's week after the full refresh.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from exmergo_dex_core.demo.project import MART_MODEL
from exmergo_dex_core.transform.orchestration_load_check import CodeLocationLoadError

from .demo_chain import (
    DEADLINE,
    DEPLOY_SCHEMA,
    GRAIN,
    PARTITIONED_MODEL,
    break_location,
    declare,
    demo,
    mart_declares_a_deadline,
    network_guard,
    partitioned,
    relations,
    run_partitions,
    stored_plans,
)
from .fixture import requires_orchestration
from .partition_runs import builds, failure, materialized, relation_reads

pytestmark = requires_orchestration


def test_with_no_deadline_declared_the_mart_takes_the_default_schedule(tmp_path: Path):
    with network_guard(tmp_path / "guard") as guard:
        made = demo(tmp_path / "demo")
        assert not mart_declares_a_deadline(made)
        planned = declare(made, [GRAIN])
        attempts = guard.attempts()

    report = planned.data()["orchestration"]
    assert report["load"]["status"] == "loaded"
    (entry,) = (e for e in report["entries"] if e.get("model") == MART_MODEL)
    assert entry["evidence"] == {"kind": "default"}
    assert "freshness" not in entry
    assert "deadline_cron" not in str(entry)
    assert attempts == []


def test_a_broken_code_location_refuses_the_plan_and_stores_none(tmp_path: Path):
    with network_guard(tmp_path / "guard") as guard:
        made = demo(tmp_path / "demo")
        break_location(made)
        with pytest.raises(CodeLocationLoadError) as raised:
            declare(made, [DEADLINE, GRAIN])
        stored = stored_plans(made)
        attempts = guard.attempts()

    # The refusal names the component file that does not load.
    assert "defs/analytics/defs.yaml" in str(raised.value), str(raised.value)
    assert stored == []
    assert not made.schedule.exists()
    assert not mart_declares_a_deadline(made)
    assert attempts == []


def test_a_week_before_the_full_refresh_is_refused_as_never_built(tmp_path: Path):
    with network_guard(tmp_path / "guard") as guard:
        made = demo(tmp_path / "demo")
        step = partitioned(made)
        week = run_partitions(made, step, *step.week, full_refresh=None)
        attempts = guard.attempts()

    assert not week.result.success
    message = failure(week.result)
    assert "never built" in message
    assert "full_refresh: true" in message
    assert f"{step.keys[0]}...{step.keys[-1]}" in message
    # dbt read the relation and built nothing; Dagster recorded no partition.
    assert len(relation_reads(week.started)) == 1
    assert builds(week.started) == []
    assert materialized(week.result, PARTITIONED_MODEL) == []
    assert (DEPLOY_SCHEMA, PARTITIONED_MODEL) not in relations(made)
    assert attempts == []
