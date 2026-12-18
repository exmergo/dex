"""What else a scheduled-checks job runs, named and priced by the plan (#1887).

dagster-dbt selects a job's checks by their tests' fully qualified names, which
dbt reads as prefixes, with its default eager selection: another test of a
check's name, a test in a folder of that name, and every test of a model a
name reaches run in the job too. The Dex component records them per job in its
graph file (``scheduled_checks.jobs[].reached``; what it records is held
against dbt in ``tests/orchestration/test_job_reach.py``). The plan reads them
in its load check, names them under each job the graph file records, and
prices the derived job over its own tests and those, in one call, after the
load check. Where it could not read them, the derived job's price is not
complete, and says why.

Everything here runs without Dagster or dbt: the plan's reading of a graph
file, through ``transform plan`` with upstream's stand-in load, on DuckDB.

Each guarantee is a pair: a case built to break it, which must fail, and one
built to hold it, which must pass.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core.check_cadence import SCHEDULED_CHECKS_JOB
from exmergo_dex_core.transform import orchestration_jobs_plan as jp
from exmergo_dex_core.transform import orchestration_load_check as olc

from .schedule_helpers import ORCH, SCHEDULE, apply, pin_clock, sql, yml
from .test_plan_load_check import _asset, _dg_project, _graph, _Load
from .test_scheduled_checks_job import SCHEDULED_YML, _priced

#: The other test of a held-out check's name, on the same model: an every-run
#: twin, as #1882's fixture has one.
TWIN = {
    "unique_id": "test.t.twin_audit.4709e3f84e",
    "name": "twin_audit",
    "model": "stg_a",
    "reads": [{"model": "stg_a"}],
    "monitor": False,
    "ops": ["t"],
}
#: A hand-added job beside the derived one.
AUDIT = "audit"
#: The plan's edits: the held-out tests, and a model change that derives the
#: schedule.
EDITS = (yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n"))


def _document(
    reached: dict[str, list[dict[str, Any]] | None] | None,
) -> dict[str, Any]:
    """The graph file the Dex component writes for the repository, recording
    per job the other tests it runs (``None`` for a job whose selection dbt
    could not read); ``None`` records no ``scheduled_checks`` at all."""

    graph = _graph([_asset("stg_a", "model.t.stg_a", ["shop/orders"])])
    graph["scheduled_checks"] = {
        "held_out": [],
        "unscheduled": [],
        "not_checks": [],
        "jobs": [
            {"name": name, "reached": None if found is None else list(found)}
            for name, found in (reached or {}).items()
        ],
        "exclude": {"form": "tag", "items": ["tag:dex_scheduled", "tag:dex_monitor"]},
        "cases": [],
    }
    if reached is None:
        del graph["scheduled_checks"]
    return graph


def _root(tmp_path: Path, monkeypatch, graph: dict[str, Any] | None) -> tuple:
    pin_clock(monkeypatch)
    root = _priced(tmp_path)
    _dg_project(root)
    load = _Load(graph)
    monkeypatch.setattr(olc, "run_load", load)
    monkeypatch.setattr(olc, "_require_dagster", lambda path: None)
    return root, load


def _plan(root: Path, *edits, no_parse: bool = False):
    from exmergo_dex_core import DexEngine

    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("reach", edits=list(edits), no_parse=no_parse)


def _job(result, name: str = SCHEDULED_CHECKS_JOB) -> dict[str, Any]:
    return {row["name"]: row for row in result.orchestration["jobs"]}[name]


#: What a price holds where the job reaches nothing beyond its own checks.
TODAY = {"tests", "prod", "paradigm", "unit", "per_run", "per_day", "by_test"}


# --- the issue's pair -------------------------------------------------------------


def test_a_job_whose_check_shares_its_name_is_reported_with_it_and_priced(
    tmp_path, monkeypatch
):
    root, _ = _root(tmp_path, monkeypatch, _document({SCHEDULED_CHECKS_JOB: [TWIN]}))
    result = _plan(root, *EDITS)
    row = _job(result)
    assert row.get("reached") == [
        {"unique_id": TWIN["unique_id"], "name": "twin_audit", "model": "stg_a"}
    ]
    assert result.orchestration.get("job_reach") == {
        "status": "noted",
        "jobs": [{"name": SCHEDULED_CHECKS_JOB, "tests": [TWIN["unique_id"]]}],
    }
    price = row["price"]
    # The job's own two tests and the twin, priced in one call.
    assert row["tests"] == 2
    assert price["tests"] == 3 and price.get("reached") == 1
    (twin,) = [t for t in price["by_test"] if t.get("reached")]
    assert twin["unique_id"] == TWIN["unique_id"]
    assert twin["cost"]["status"] == "estimated"
    assert price["per_run"]["complete"] is True
    assert any(
        TWIN["unique_id"] in w and "its price counts them" in w for w in result.warnings
    )


def test_a_job_whose_checks_reach_nothing_beyond_themselves_reads_as_today(
    tmp_path, monkeypatch
):
    root, _ = _root(tmp_path, monkeypatch, _document({SCHEDULED_CHECKS_JOB: []}))
    result = _plan(root, *EDITS)
    row = _job(result)
    assert "reached" not in row
    assert result.orchestration.get("job_reach") == {"status": "clean", "jobs": []}
    assert set(row["price"]) == TODAY
    assert row["price"]["tests"] == 2
    assert row["price"]["per_run"]["complete"] is True
    assert not any("also runs" in w for w in result.warnings)


# --- where the reach cannot be read (D9) ----------------------------------------------


def _stale(graph: dict[str, Any]) -> dict[str, Any]:
    graph = copy.deepcopy(graph)
    graph["schedule"]["sha256"] = "0" * 64
    return graph


UNREAD = {
    # The plan stored with no_parse loads nothing.
    "no_parse": (_document({SCHEDULED_CHECKS_JOB: [TWIN]}), {"no_parse": True}),
    # The graph file was built from another text of the schedule.
    "schedule_mismatch": (_stale(_document({SCHEDULED_CHECKS_JOB: [TWIN]})), {}),
    # The load wrote no graph file.
    "graph_not_written": (None, {}),
    # A graph file recording no reach.
    "no_reach_recorded": (_document(None), {}),
    # A graph file recording jobs, but not the derived one.
    "job_not_recorded": (_document({AUDIT: []}), {}),
    # The derived job's selection dbt could not read at load.
    "selection_unread": (_document({SCHEDULED_CHECKS_JOB: None}), {}),
}


@pytest.mark.parametrize("reason", sorted(UNREAD))
def test_a_reach_not_read_leaves_the_price_partial_naming_why(
    tmp_path, monkeypatch, reason
):
    graph, kwargs = UNREAD[reason]
    root, _ = _root(tmp_path, monkeypatch, graph)
    result = _plan(root, *EDITS, **kwargs)
    price = _job(result)["price"]
    assert price.get("reach") == {"status": "not_read", "reason_code": reason}
    assert price["per_run"]["complete"] is False
    assert price["per_day"]["complete"] is False
    # Its own tests are still priced, and nothing is named as reached.
    assert price["tests"] == 2
    assert "reached" not in _job(result)
    reported = result.orchestration.get("job_reach") or {}
    if reason == "selection_unread":
        # The graph file was read: that job alone is unread.
        assert reported.get("unread") == [SCHEDULED_CHECKS_JOB]
    elif reason == "job_not_recorded":
        assert reported.get("status") == "clean"
    else:
        assert reported.get("status") == "not_checked"
    assert any("its per-day price is partial" in w for w in result.warnings)


def test_a_location_with_no_dex_component_leaves_the_price_partial(
    tmp_path, monkeypatch
):
    root, _ = _root(tmp_path, monkeypatch, _document({SCHEDULED_CHECKS_JOB: []}))
    defs = next((root / ORCH).rglob("defs.yaml"))
    defs.write_text(
        defs.read_text("utf-8").replace(
            "exmergo_dex_core.dagster.DexDbtProjectComponent",
            "dagster_dbt.DbtProjectComponent",
        ),
        "utf-8",
    )
    result = _plan(root, *EDITS)
    price = _job(result)["price"]
    assert price.get("reach") == {
        "status": "not_read",
        "reason_code": "no_dex_component",
    }
    assert price["per_run"]["complete"] is False


def test_a_plan_that_stores_nothing_loads_nothing_and_says_its_price_is_partial(
    tmp_path, monkeypatch
):
    """Every edit matches the tree, so no plan is stored and no code location
    is loaded: the reach is not read, and the price says so (``not_loaded``).
    The pair is the read case above, which loads."""

    root, load = _root(tmp_path, monkeypatch, _document({SCHEDULED_CHECKS_JOB: [TWIN]}))
    apply(root, _plan(root, *EDITS).plan_id)
    loads = len(load.calls)
    # The same edits again, now the tree and its derived schedule.
    result = _plan(root, *EDITS)
    assert not result.plan_id
    assert len(load.calls) == loads
    price = _job(result)["price"]
    assert price.get("reach") == {"status": "not_read", "reason_code": "not_loaded"}
    assert price["per_run"]["complete"] is False


# --- every job the graph file records is named; the derived one alone priced (D10) --

AUDIT_JOB = (
    f'  - name: {AUDIT}\n    cron: "0 4 * * *"\n    tz: UTC\n    select: "tag:audit"\n'
)


def test_a_second_job_is_named_with_what_it_reaches_and_never_priced(
    tmp_path, monkeypatch
):
    other = {**TWIN, "unique_id": "test.t.audit_twin.1", "name": "audit_twin"}
    graph = _document({SCHEDULED_CHECKS_JOB: [], AUDIT: [other]})
    root, _ = _root(tmp_path, monkeypatch, graph)
    (root / SCHEDULE).write_text(
        "version: 1\nentries: []\njobs:\n" + AUDIT_JOB, encoding="utf-8"
    )
    result = _plan(root, *EDITS)
    audit = _job(result, AUDIT)
    assert audit["status"] == "hand_added"
    assert audit.get("reached") == [
        {"unique_id": other["unique_id"], "name": "audit_twin", "model": "stg_a"}
    ]
    assert "price" not in audit
    # The derived job's price holds its own tests alone.
    derived = _job(result)
    assert "reached" not in derived
    assert set(derived["price"]) == TODAY and derived["price"]["tests"] == 2
    assert any(
        other["unique_id"] in w and "its price counts them" not in w
        for w in result.warnings
    )


# --- an ejected location (D11) -------------------------------------------------------


def test_an_ejected_location_reads_the_reach_as_not_checked(tmp_path, monkeypatch):
    root, _ = _root(tmp_path, monkeypatch, _document({SCHEDULED_CHECKS_JOB: [TWIN]}))
    (root / ORCH / "dex_ejected.yml").write_text("version: 1\n", "utf-8")
    result = _plan(root, *EDITS)
    assert result.orchestration.get("job_reach") == {
        "status": "not_checked",
        "reason_code": "ejected",
    }
    price = _job(result)["price"]
    assert price.get("reach") == {"status": "not_read", "reason_code": "ejected"}
    assert price["per_run"]["complete"] is False


# --- one price, after the load check (D8) --------------------------------------------


def _fake_price(calls: list):
    from exmergo_dex_core.transform import test_cost

    def fake(engine, report, **kwargs):
        calls.append([dict(row) for row in report["tests"]])
        report["cost"] = {"paradigm": "bytes_scanned", "unit": "bytes", "prod": "p"}
        for row in report["tests"]:
            row["cost"] = {"status": "estimated", "estimate": 10.0}
        return []

    return test_cost, fake


def _report(edits=(), files=None) -> dict[str, Any]:
    from datetime import UTC, datetime

    from exmergo_dex_core.check_cadence import DERIVED_SELECT

    report: dict[str, Any] = {}
    row = {
        "name": SCHEDULED_CHECKS_JOB,
        "cron": "0 3 * * *",
        "tz": "UTC",
        "select": DERIVED_SELECT,
        "derived": True,
        "status": "added",
    }
    jp.report_jobs(
        object(),
        report,
        [row],
        files or {"models/schema.yml": SCHEDULED_YML},
        now=datetime(2027, 1, 10, tzinfo=UTC),
        edits=edits,
    )
    return report


#: A properties file listing no held-out test: what the plan reads where a
#: test's cadence tag is set where the YAML does not show it (a generic test's
#: own config), though the component's job holds that check.
NO_HELD_OUT_YML = "version: 2\nmodels:\n  - name: stg_a\n"


def test_a_job_the_yaml_lists_no_test_of_is_priced_over_what_it_reaches(
    monkeypatch,
):
    calls: list = []
    module, fake = _fake_price(calls)
    monkeypatch.setattr(module, "price", fake)
    report = _report(files={"models/schema.yml": NO_HELD_OUT_YML})
    assert report["jobs"][0]["tests"] == 0
    jp.price_jobs(object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: [TWIN]}))
    price = report["jobs"][0]["price"]
    assert price.get("reached") == 1 and price.get("tests") == 1
    assert price["per_run"] == {
        "estimate": 10.0,
        "estimated": 1,
        "unknown": 0,
        "complete": True,
    }
    (rows,) = calls
    assert [r["test"] for r in rows] == ["twin_audit"]


def test_a_job_the_yaml_lists_no_test_of_reads_partial_where_the_reach_was_not_read(
    monkeypatch,
):
    calls: list = []
    module, fake = _fake_price(calls)
    monkeypatch.setattr(module, "price", fake)
    files = {"models/schema.yml": NO_HELD_OUT_YML}
    report = _report(files=files)
    jp.price_jobs(object(), report, jp.JobReach.unread("no_parse", "not loaded"))
    price = report["jobs"][0]["price"]
    assert price.get("reach") == {"status": "not_read", "reason_code": "no_parse"}
    assert price["per_run"]["complete"] is False
    assert price["per_day"]["complete"] is False
    # The pair: the reach read, reaching nothing, is a complete zero.
    report = _report(files=files)
    jp.price_jobs(object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: []}))
    price = report["jobs"][0]["price"]
    assert price["per_run"] == {"estimate": 0, "complete": True}
    assert "reach" not in price


def test_the_job_is_priced_once_over_its_tests_and_what_it_reaches(monkeypatch):
    calls: list = []
    module, fake = _fake_price(calls)
    monkeypatch.setattr(module, "price", fake)
    report = _report()
    # Nothing is priced before the reach is read.
    assert calls == [] and "price" not in report["jobs"][0]
    jp.price_jobs(object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: [TWIN]}))
    (rows,) = calls
    assert [r["test"] for r in rows] == ["not_null", "accepted_values", "twin_audit"]
    price = report["jobs"][0]["price"]
    assert price["per_run"]["estimate"] == 20.0  # the monitor is unknown here
    # The pair: the same job reaching nothing is priced over its own tests.
    calls.clear()
    report = _report()
    jp.price_jobs(object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: []}))
    (rows,) = calls
    assert [r["test"] for r in rows] == ["not_null", "accepted_values"]


def test_a_reached_test_reading_no_relation_or_a_monitor_is_unknown(monkeypatch):
    calls: list = []
    module, fake = _fake_price(calls)
    monkeypatch.setattr(module, "price", fake)
    report = _report()
    bare = {**TWIN, "unique_id": "test.t.bare.1", "name": "bare", "reads": []}
    monitor = {**TWIN, "unique_id": "test.t.mon.1", "name": "mon", "monitor": True}
    jp.price_jobs(
        object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: [bare, monitor]})
    )
    by = {t["test"]: t["cost"] for t in report["jobs"][0]["price"]["by_test"]}
    assert by["bare"]["reason"] == jp.READS_UNREAD
    assert by["mon"]["reason"] == jp.MONITOR_UNPRICED
    # The pair: the same test reading its model is priced.
    report = _report()
    jp.price_jobs(object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: [TWIN]}))
    by = {t["test"]: t["cost"] for t in report["jobs"][0]["price"]["by_test"]}
    assert by["twin_audit"] == {"status": "estimated", "estimate": 10.0}


def test_a_job_whose_selection_dbt_could_not_read_is_unread_alone():
    checked = olc.reach_check(_document({SCHEDULED_CHECKS_JOB: None, AUDIT: [TWIN]}))
    assert checked.report["job_reach"] == {
        "status": "noted",
        "jobs": [{"name": AUDIT, "tests": [TWIN["unique_id"]]}],
        "unread": [SCHEDULED_CHECKS_JOB],
    }
    assert checked.reach.jobs == {SCHEDULED_CHECKS_JOB: None, AUDIT: [TWIN]}
    # The pair: the same job recorded as reaching nothing is read.
    clean = olc.reach_check(_document({SCHEDULED_CHECKS_JOB: [], AUDIT: [TWIN]}))
    assert "unread" not in clean.report["job_reach"]


def test_a_graph_file_missing_one_jobs_record_is_not_checked_never_clean():
    document = _document({SCHEDULED_CHECKS_JOB: []})
    document["scheduled_checks"]["jobs"].append({"name": AUDIT})
    checked = olc.reach_check(document)
    assert checked.report["job_reach"] == {
        "status": "not_checked",
        "reason_code": "no_reach_recorded",
    }
    assert checked.reach.jobs is None
    # The pair: every job recorded, none reaching anything.
    clean = olc.reach_check(_document({SCHEDULED_CHECKS_JOB: [], AUDIT: []}))
    assert clean.report["job_reach"] == {"status": "clean", "jobs": []}
    assert clean.reach.jobs == {SCHEDULED_CHECKS_JOB: [], AUDIT: []}


# --- a job whose checks sit on two dbt ops (#1976) ---------------------------------
#
# dagster-dbt runs a job of checks alone as one ``dbt build`` per op, so a job
# whose checks sit on the unpartitioned dbt assets and on a partitions group
# runs two builds. A test both ops' names reach runs in each, and a check of
# one op that the other op's names reach runs in both too (measured through
# real Dagster and dbt in ``tests/orchestration/test_job_reach.py``). The
# stand-in price is 10 a run for every row.

#: One held-out test and no monitor, so every row is priced and the job's own
#: tests alone price 10 a run, complete.
TWO_OP_YML = """\
version: 2
models:
  - name: stg_a
    data_tests:
      - not_null:
          arguments: {column_name: id}
          config: {tags: [dex_scheduled]}
"""
OWN = 10.0
#: The two ops of such a job: the unpartitioned assets, and one partitions group.
OP_A, OP_B = "analytics", "analytics_day_20260101"
#: A test both ops' names reach (a relationships test between a model each
#: op's names reach, as eager selection adds it from either parent).
BOTH = {
    **TWIN,
    "unique_id": "test.t.relationships_a_id__id__ref_b_.1",
    "name": "relationships_a_id__id__ref_b_",
    "reads": [{"model": "stg_a"}, {"model": "stg_b"}],
    "ops": [OP_A, OP_B],
}
#: One of the job's own checks, of op A, that op B's names reach as well: the
#: not_null test the YAML lists for the job, as dbt names it.
AGAIN = {
    **TWIN,
    "unique_id": "test.t.not_null_stg_a_id.1",
    "name": "not_null_stg_a_id",
    "ops": [OP_B],
    "own": True,
}


def _priced_with(monkeypatch, found: list[dict[str, Any]]) -> tuple[dict, list]:
    module, fake = _fake_price([])
    monkeypatch.setattr(module, "price", fake)
    report = _report(files={"models/schema.yml": TWO_OP_YML})
    warnings = jp.price_jobs(
        object(), report, jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: found})
    )
    return report["jobs"][0], warnings


def _entry(price: dict[str, Any], unique_id: str) -> dict[str, Any]:
    (entry,) = [t for t in price["by_test"] if t.get("unique_id") == unique_id]
    return entry


def test_a_test_both_ops_builds_run_is_priced_for_each_run(monkeypatch):
    job, warnings = _priced_with(monkeypatch, [BOTH])
    price = job["price"]
    assert _entry(price, BOTH["unique_id"])["runs"] == 2
    assert price["per_run"]["estimate"] == OWN + 2 * 10.0
    assert price["per_run"]["complete"] is True
    assert price["per_day"]["estimate"] == (OWN + 20.0) * job["runs_per_day"]
    # One entry per test, never one per op.
    assert [t.get("unique_id") for t in price["by_test"]].count(BOTH["unique_id"]) == 1
    assert price["tests"] == len(price["by_test"]) and price["reached"] == 1
    assert any(f"{BOTH['unique_id']} (2 builds)" in w for w in warnings)
    # The pair: the same test one op's build reaches is priced once.
    job, warnings = _priced_with(monkeypatch, [{**BOTH, "ops": [OP_A]}])
    price = job["price"]
    assert _entry(price, BOTH["unique_id"])["runs"] == 1
    assert price["per_run"]["estimate"] == OWN + 10.0
    assert not any("builds)" in w for w in warnings)


def test_an_own_check_another_ops_build_runs_is_priced_again(monkeypatch):
    job, warnings = _priced_with(monkeypatch, [AGAIN])
    price = job["price"]
    entry = _entry(price, AGAIN["unique_id"])
    assert entry["own"] is True and entry["runs"] == 1 and entry["reached"] is True
    # The check is counted for both builds: its own entry, read from the
    # YAML, and the entry for the other op's build of it, on the same model.
    on_model = [t for t in price["by_test"] if t["model"] == "stg_a"]
    assert sorted(t["test"] for t in on_model) == ["not_null", "not_null_stg_a_id"]
    assert price["tests"] == 2 and price["per_run"]["estimated"] == 2
    assert price["per_run"]["estimate"] == OWN + 10.0
    assert price["per_run"]["complete"] is True
    assert job["reached"] == [
        {
            "unique_id": AGAIN["unique_id"],
            "name": "not_null_stg_a_id",
            "model": "stg_a",
            "own": True,
        }
    ]
    (again,) = [w for w in warnings if "of its own check(s) a second time" in w]
    assert AGAIN["unique_id"] in again and "its price counts each run" in again
    assert not any("also runs" in w for w in warnings)
    # The pair: an own check no other op's build reaches is recorded nowhere,
    # and the job is priced over its own tests once.
    job, warnings = _priced_with(monkeypatch, [])
    price = job["price"]
    assert price["per_run"]["estimate"] == OWN
    assert not any(t.get("own") for t in price["by_test"])
    assert "reached" not in job and not any("second time" in w for w in warnings)


def test_both_shapes_in_one_job_count_every_run(monkeypatch):
    job, warnings = _priced_with(monkeypatch, [BOTH, AGAIN])
    price = job["price"]
    # The own tests once each, the shared test twice, the own check again once.
    assert price["per_run"]["estimate"] == OWN + 2 * 10.0 + 10.0
    assert price["per_run"]["complete"] is True
    assert price["reached"] == 2
    runs = {t.get("unique_id"): t.get("runs") for t in price["by_test"]}
    assert runs[BOTH["unique_id"]] == 2 and runs[AGAIN["unique_id"]] == 1
    assert sum("also runs" in w for w in warnings) == 1
    assert sum("second time" in w for w in warnings) == 1
    # The pair: a job on one op (every record from one op, no own check) is
    # priced as before #1976, each reached test once.
    job, _ = _priced_with(monkeypatch, [TWIN])
    price = job["price"]
    assert price["per_run"]["estimate"] == OWN + 10.0
    assert _entry(price, TWIN["unique_id"])["runs"] == 1
    assert not any(t.get("own") for t in price["by_test"])


def test_a_two_op_job_whose_selection_was_not_read_stays_partial(monkeypatch):
    module, fake = _fake_price([])
    monkeypatch.setattr(module, "price", fake)
    report = _report(files={"models/schema.yml": TWO_OP_YML})
    jp.price_jobs(
        object(),
        report,
        jp.JobReach(jobs={SCHEDULED_CHECKS_JOB: None, AUDIT: [BOTH, AGAIN]}),
    )
    price = report["jobs"][0]["price"]
    assert price["reach"] == {"status": "not_read", "reason_code": "selection_unread"}
    assert price["per_run"]["complete"] is False
    assert price["per_run"]["estimate"] == OWN
    assert not any(t.get("reached") for t in price["by_test"])
    # The pair: the same job read is complete, counting each run.
    job, _ = _priced_with(monkeypatch, [BOTH, AGAIN])
    assert job["price"]["per_run"]["complete"] is True
    assert "reach" not in job["price"]
