"""The end-to-end chain's clean-batch case (#1744): the pair to step 6 and step 7.

The same chain as ``test_demo_chain.py`` on a fresh demo, under the same network
guard, with one difference: the batch set aside is never delivered again. So
the next day's run of the order items passes its unique test, the grain check
holds, the diagnosis sensor writes nothing, and ``maintain incidents`` reads no
incident while it does read Dagster's runs. It stops at step 7: step 8 does not
depend on the batch.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

from typing import Any

import pytest

from .demo_chain import ROLES, STAGED, UNIQUE, Story, chain, entries, network_guard
from .fixture import requires_orchestration

pytestmark = requires_orchestration


@pytest.fixture(scope="module")
def story(
    tmp_path_factory: pytest.TempPathFactory,
) -> tuple[Story, list[dict[str, Any]]]:
    folder = tmp_path_factory.mktemp("clean-chain")
    with network_guard(folder / "guard") as guard:
        told = chain(folder, guard, double_load=False)
        return told, guard.attempts()


def test_no_process_the_chain_started_reached_past_loopback(story):
    told, attempts = story
    assert attempts == []
    children = told.guard.children(told.control[1])
    assert ROLES - {role for _, role in children} == set(), children


def test_step_6_with_the_batch_clean_the_checks_pass_and_no_diagnosis_is_written(story):
    told, _ = story
    assert told.duplicated["second"] == 0
    run = told.second
    assert run.success
    assert {c.check: c.passed for c in run.checks}[UNIQUE] is True
    grain = {
        (c.asset, c.dex_verify["kind"]): c
        for c in told.jobs["second"].checks
        if c.dex_verify is not None
    }[(STAGED, "grain")]
    assert grain.passed is True
    assert entries(told.ticks["second"], "dex_diagnosis") == []
    assert told.ticks["second"].skip_reason is not None
    assert told.stored_diagnoses == []


def test_step_7_with_the_batch_clean_maintain_incidents_reads_dagster_and_no_incident(
    story,
):
    told, _ = story
    assert told.incidents["incidents"] == []
    dagster = told.incidents["sources"]["dagster"]
    assert dagster["status"] == "read"
    assert dagster["runs"] > 0
    # `diagnose` reads its incidents again: a refused read there reports none.
    dagster = told.diagnosed["sources"]["dagster"]
    assert dagster["status"] == "read"
    assert dagster["runs"] > 0
    assert told.diagnosed["diagnoses"] == []
