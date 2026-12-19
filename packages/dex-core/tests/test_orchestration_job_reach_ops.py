"""What a scheduled-checks job's builds run, recorded per op (#1976).

dagster-dbt runs a job of checks alone as one ``dbt build`` per op, so a job
whose checks sit on two ops runs two builds. :func:`job_reach` reads each op's
selection less that op's own checks: a test both ops' names reach is recorded
once with both ops, and a check of one op that the other op's names reach is
recorded as the other op's, ``own: true``. dbt's selection is stood in for
here, by op, so the rule is held without Dagster running or dbt; what dbt
really selects is held in ``tests/orchestration/test_job_reach.py``.

Each guarantee is a pair: a case built to break it, and one built to hold it.
"""

from __future__ import annotations

import logging
from typing import Any

import pytest

from exmergo_dex_core.dagster.ejected import CheckOp, Placement, job_reach
from exmergo_dex_core.orchestration_schedule import Job

JOB = Job(name="dex_scheduled_checks", cron="0 3 * * *", tz="UTC", select="", text="")
#: Op A, the unpartitioned dbt assets, holding two of the job's checks; op B, a
#: partitions group, holding the third.
OP_A, OP_B = "analytics", "analytics_day_20260101"
CHECK_A = "test.t.unpartitioned_scheduled.1"
CROSS = "test.t.cross_scheduled.1"
CHECK_B = "test.t.partitioned_scheduled.1"
#: A test neither op holds, which eager selection can add from either.
SHARED = "test.t.relationships_a_id__id__ref_b_.1"


def _node(name: str, model: str) -> dict[str, Any]:
    return {
        "resource_type": "test",
        "name": name,
        "attached_node": f"model.t.{model}",
        "depends_on": {"nodes": [f"model.t.{model}"]},
    }


MANIFEST: dict[str, Any] = {
    "metadata": {"project_name": "t"},
    "nodes": {
        CHECK_A: _node("unpartitioned_scheduled", "stg_shipments"),
        CROSS: _node("cross_scheduled", "reached_model"),
        CHECK_B: _node("partitioned_scheduled", "fct_shipments"),
        SHARED: _node("relationships_a_id__id__ref_b_", "stg_a"),
        **{
            f"model.t.{m}": {"resource_type": "model", "name": m, "package_name": "t"}
            for m in ("stg_shipments", "reached_model", "fct_shipments", "stg_a")
        },
    },
}
WHERE = Placement(
    held_out={},
    exclude=(),
    not_checks=(),
    ops=(
        CheckOp(name=OP_A, exclude="", names={CHECK_A: "a_one", CROSS: "a_cross"}),
        CheckOp(name=OP_B, exclude="", names={CHECK_B: "b_one"}),
    ),
)
TESTS = [CHECK_A, CHECK_B, CROSS]


def _reach(monkeypatch, selects: dict[str, set[str]]) -> tuple:
    """``job_reach`` over :data:`WHERE`, with dbt's selection of each op's
    names (joined as dagster-dbt hands them to dbt) given by ``selects``."""

    from dagster_dbt import utils

    def select(names: str, exclude: str, selector: str, project, manifest):
        return selects[names]

    monkeypatch.setattr(utils, "select_unique_ids", select)
    return job_reach(JOB, TESTS, WHERE, object(), MANIFEST)


def _by_id(records) -> dict[str, dict[str, Any]]:
    return {r["unique_id"]: r for r in records}


def test_a_test_both_ops_select_is_recorded_with_both(monkeypatch):
    found = _by_id(
        _reach(
            monkeypatch,
            {
                "a_cross a_one": {CHECK_A, CROSS, SHARED},
                "b_one": {CHECK_B, SHARED},
            },
        )
    )
    assert set(found) == {SHARED}
    assert found[SHARED]["ops"] == [OP_A, OP_B]
    assert "own" not in found[SHARED]
    # The pair: the same test one op selects is recorded with that op alone.
    found = _by_id(
        _reach(
            monkeypatch,
            {"a_cross a_one": {CHECK_A, CROSS, SHARED}, "b_one": {CHECK_B}},
        )
    )
    assert found[SHARED]["ops"] == [OP_A]


def test_an_own_check_another_op_selects_is_recorded_as_that_ops(monkeypatch, caplog):
    with caplog.at_level(logging.WARNING):
        found = _by_id(
            _reach(
                monkeypatch,
                {"a_cross a_one": {CHECK_A, CROSS}, "b_one": {CHECK_B, CROSS}},
            )
        )
    assert set(found) == {CROSS}
    assert found[CROSS]["own"] is True
    assert found[CROSS]["ops"] == [OP_B]
    assert found[CROSS]["model"] == "reached_model"
    lines = [r.getMessage() for r in caplog.records if CROSS in r.getMessage()]
    assert len(lines) == 1 and "its own check" in lines[0] and OP_B in lines[0]
    assert "also runs" not in lines[0]
    # The pair: each op selecting its own checks alone records nothing.
    assert (
        _reach(monkeypatch, {"a_cross a_one": {CHECK_A, CROSS}, "b_one": {CHECK_B}})
        == ()
    )


def test_both_shapes_in_one_job_are_both_recorded(monkeypatch):
    found = _by_id(
        _reach(
            monkeypatch,
            {
                "a_cross a_one": {CHECK_A, CROSS, SHARED},
                "b_one": {CHECK_B, CROSS, SHARED},
            },
        )
    )
    assert {u: (r["ops"], r.get("own")) for u, r in found.items()} == {
        SHARED: ([OP_A, OP_B], None),
        CROSS: ([OP_B], True),
    }


def test_a_job_on_one_op_records_as_before(monkeypatch):
    """A job whose checks sit on one op: no record carries ``own``, and each
    other test is recorded with that op, as before #1976."""

    from dagster_dbt import utils

    calls: list[str] = []

    def select(names: str, exclude: str, selector: str, project, manifest):
        calls.append(names)
        return {CHECK_A, CROSS, SHARED}

    monkeypatch.setattr(utils, "select_unique_ids", select)
    records = job_reach(JOB, [CHECK_A, CROSS], WHERE, object(), MANIFEST)
    assert calls == ["a_cross a_one"]
    assert [(r["unique_id"], r["ops"], "own" in r) for r in records] == [
        (SHARED, [OP_A], False)
    ]


def test_a_selection_dbt_cannot_read_is_unread_for_the_job(monkeypatch):
    from dagster_dbt import utils

    def select(names: str, *rest):
        if names == "b_one":
            raise ValueError("unreadable")
        return {CHECK_A, CROSS}

    monkeypatch.setattr(utils, "select_unique_ids", select)
    assert job_reach(JOB, TESTS, WHERE, object(), MANIFEST) is None


@pytest.mark.parametrize("own", [True, False])
def test_a_record_carries_own_only_where_it_is_one(monkeypatch, own):
    """``own`` is written for one of the job's own checks alone, so a graph
    file of a job on one op reads as it did."""

    selects = {
        "a_cross a_one": {CHECK_A, CROSS},
        "b_one": {CHECK_B, CROSS if own else SHARED},
    }
    (record,) = _reach(monkeypatch, selects)
    assert ("own" in record) is own
