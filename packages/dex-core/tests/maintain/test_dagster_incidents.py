"""Dagster's run history as an incident source (#1732).

Two layers. :func:`~exmergo_dex_core.maintain.dagster_incidents.dagster_history`
is fed :class:`~exmergo_dex_core.maintain.dagster_runs.DagsterRun` values
directly: how a check becomes a dbt test, a status an outcome, and a run a place
in the one invocation order beside Elementary's. Then ``maintain incidents``
end to end, with the GraphQL transport answered by the reader's own scripted
instance (``FakeDagster``), so the queries the reader sends are the shipped ones
and the tags a run carries are the instance's, named and unnamed.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from maintain.test_dagster_runs import OTHER_SHA, SHA, TAG_SECRET, URL, FakeDagster
from maintain.test_dagster_runs import _run as _graphql_run
from maintain.test_incident_sources import (
    OTHER,
    TEST,
    Result,
    Run,
    _data,
    _engine,
    _manifest,
    _project,
    _run_results,
    _warehouse,
)

from exmergo_dex_core.config import (
    DexConfig,
    OrchestrationConfig,
    OrchestrationInstance,
)
from exmergo_dex_core.maintain import dagster_runs
from exmergo_dex_core.maintain.dagster_incidents import (
    GRAPH_FILE,
    check_tests,
    dagster_history,
)
from exmergo_dex_core.maintain.dagster_runs import CheckOutcome, DagsterRun
from exmergo_dex_core.maintain.incident_sources import _interleave, _Source
from exmergo_dex_core.maintain.incidents import SourceHistory
from exmergo_dex_core.maintain.observations import Observation, RunRef, Subject
from exmergo_dex_core.results import to_envelope

duckdb = pytest.importorskip("duckdb")

TEST_NAME = "not_null_orders_id"
OTHER_NAME = "not_null_customers_id"
ORDERS = "shop/orders"


def _named(manifest: dict[str, Any]) -> dict[str, Any]:
    """The incident tests' manifest, with the test names dagster-dbt names a
    check by."""

    manifest["nodes"][TEST]["name"] = TEST_NAME
    manifest["nodes"][OTHER]["name"] = OTHER_NAME
    return manifest


def _check(
    status: str | None, name: str = TEST_NAME, key: str = ORDERS
) -> CheckOutcome:
    return CheckOutcome(
        asset_key=key,
        check=name,
        status=status,
        success={"SUCCEEDED": True, "FAILED": False}.get(status),
    )


def _drun(
    run_id: str,
    at: datetime,
    *checks: CheckOutcome,
    commit: str | None = None,
) -> DagsterRun:
    return DagsterRun(
        run_id=run_id,
        status="SUCCESS",
        started_at=at,
        ended_at=None,
        asset_keys=(ORDERS,),
        checks=checks,
        commit=commit,
    )


T0 = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)


def _newest_first(*runs: DagsterRun) -> list[DagsterRun]:
    """As ``runsOrError`` answers: newest first."""

    return list(reversed(runs))


# --- a check is a dbt test ----------------------------------------------------


def test_a_check_name_one_test_carries_is_that_test():
    found = check_tests(
        _named(_manifest(elementary=False)), None, [(ORDERS, TEST_NAME)]
    )

    assert found.tests == {(ORDERS, TEST_NAME): TEST}
    assert found.ambiguous == frozenset()


def test_a_name_several_tests_carry_is_ambiguous_with_no_graph():
    manifest = _named(_manifest(elementary=False))
    manifest["nodes"][OTHER]["name"] = TEST_NAME

    found = check_tests(manifest, None, [(ORDERS, TEST_NAME)])

    assert found.tests == {}
    assert found.ambiguous == {(ORDERS, TEST_NAME)}


def test_the_graph_s_asset_model_settles_a_name_several_tests_carry():
    # Held: the same two tests sharing a name, with the graph saying the check
    # sits on the orders asset, whose model only one of them is attached to.
    manifest = _named(_manifest(elementary=False))
    manifest["nodes"][OTHER]["name"] = TEST_NAME
    graph = {
        "assets": [
            {
                "key": ORDERS,
                "unique_id": "model.shop.orders",
                "checks": [{"name": TEST_NAME, "blocking": True}],
            }
        ]
    }

    found = check_tests(manifest, graph, [(ORDERS, TEST_NAME)])

    assert found.tests == {(ORDERS, TEST_NAME): TEST}


def test_the_graph_s_test_id_is_read_before_any_name():
    manifest = _named(_manifest(elementary=False))
    graph = {
        "assets": [
            {
                "key": ORDERS,
                "unique_id": "model.shop.orders",
                "checks": [{"name": "renamed_check", "unique_id": TEST}],
            }
        ]
    }

    found = check_tests(manifest, graph, [(ORDERS, "renamed_check")])

    assert found.tests == {(ORDERS, "renamed_check"): TEST}


def test_a_check_on_an_asset_the_graph_does_not_place_is_left_unmapped():
    # Held: with a graph, a check on another code location's asset is no test
    # of ours, even where one test of the manifest carries its name.
    manifest = _named(_manifest(elementary=False))
    graph = {"assets": [{"key": "shop/customers", "unique_id": "model.shop.c"}]}

    found = check_tests(manifest, graph, [(ORDERS, TEST_NAME)])

    assert found.tests == {}
    assert found.ambiguous == frozenset()


def test_a_graph_check_id_naming_no_test_falls_back_to_the_attached_name():
    # Held: a stale graph naming the model as the check's test does not make
    # the model an incident's test; the test attached to it by name does.
    manifest = _named(_manifest(elementary=False))
    graph = {
        "assets": [
            {
                "key": ORDERS,
                "unique_id": "model.shop.orders",
                "checks": [{"name": TEST_NAME, "unique_id": "model.shop.orders"}],
            }
        ]
    }

    found = check_tests(manifest, graph, [(ORDERS, TEST_NAME)])

    assert found.tests == {(ORDERS, TEST_NAME): TEST}


def test_a_check_no_test_answers_is_left_unmapped():
    found = check_tests(_named(_manifest(elementary=False)), None, [(ORDERS, "custom")])

    assert found.tests == {}
    assert found.ambiguous == frozenset()


def test_a_dex_verify_check_the_graph_lists_is_counted_apart_and_not_folded():
    # Dex verify's own checks (#1728) are no dbt test: the graph file lists
    # them under dex_checks, so they are neither unmapped nor folded.
    dex_check = "dex_columns_e477d4f2"
    run = _drun("r1", T0, _check("FAILED", name=dex_check))
    graph = {"dex_checks": {"checks": [{"asset": ORDERS, "check": dex_check}]}}
    manifest = _named(_manifest(elementary=False))
    listed = dagster_history([run], manifest=manifest, claims={}, graph=graph)
    assert (listed.dex_checks, listed.unmapped, listed.observations) == (1, 0, ())
    # A Dex check's name is enough: an execution from before its claim
    # changed is no longer in today's graph, and is still no dbt test.
    unlisted = dagster_history([run], manifest=manifest, claims={}, graph={})
    assert (unlisted.dex_checks, unlisted.unmapped) == (1, 0)
    # The pair: a check of no test and no Dex name is unmapped.
    other = _drun("r2", T0, _check("FAILED", name="custom_check"))
    assert (
        dagster_history([other], manifest=manifest, claims={}, graph={}).unmapped == 1
    )


def test_a_dex_checks_section_that_is_no_list_lists_nothing():
    run = _drun("r1", T0, _check("FAILED", name="custom_check"))
    graph = {"assets": [], "dex_checks": {"checks": 1}}
    built = dagster_history(
        [run], manifest=_named(_manifest(elementary=False)), claims={}, graph=graph
    )
    assert (built.dex_checks, built.unmapped) == (0, 1)


# --- a status is an outcome ---------------------------------------------------


@pytest.mark.parametrize(
    ("status", "outcome"),
    [
        ("SUCCEEDED", "good"),
        ("FAILED", "bad"),
        ("EXECUTION_FAILED", "unobserved"),
        ("SKIPPED", "unobserved"),
        ("IN_PROGRESS", "unobserved"),
    ],
)
def test_each_execution_status_is_one_outcome(status: str, outcome: str):
    built = dagster_history(
        [_drun("r1", T0, _check(status))],
        manifest=_named(_manifest(elementary=False)),
        claims={},
    )
    [observation] = built.observations
    assert observation.outcome == outcome


def test_a_planned_check_with_no_execution_and_one_past_the_bound_observe_nothing():
    built = dagster_history(
        [
            _drun(
                "r1",
                T0,
                _check(None),
                CheckOutcome(ORDERS, OTHER_NAME, "FAILED", read=False),
            )
        ],
        manifest=_named(_manifest(elementary=False)),
        claims={},
    )

    assert built.observations == ()
    assert [ref.run for ref in built.history.runs] == ["r1"]


def test_runs_are_ordered_oldest_first_and_carry_their_commit():
    built = dagster_history(
        _newest_first(
            _drun("r1", T0, _check("SUCCEEDED"), commit=SHA),
            _drun("r2", T0 + timedelta(hours=1), _check("FAILED")),
        ),
        manifest=_named(_manifest(elementary=False)),
        claims={TEST: "claim-1"},
    )

    assert [(ref.run, ref.sequence) for ref in built.history.runs] == [
        ("r1", 1),
        ("r2", 2),
    ]
    assert [ref.orchestrator_commit for ref in built.history.runs] == [SHA, None]
    assert [ref.commit for ref in built.history.runs] == [None, None]
    assert {o.subject for o in built.observations} == {
        Subject(kind="claim", key="claim-1")
    }
    assert built.commits == 1


# --- Elementary first ---------------------------------------------------------


def _elementary(*runs: tuple[str, datetime]) -> SourceHistory:
    return SourceHistory(
        name="elementary",
        runs=tuple(
            RunRef(run=run, sequence=index, at=at)
            for index, (run, at) in enumerate(runs, start=1)
        ),
    )


def _recorded(run: str, sequence: int, outcome: str = "bad") -> Observation:
    return Observation(
        subject=Subject.of(TEST),
        test=TEST,
        outcome=outcome,  # type: ignore[arg-type]
        source="elementary",
        run=run,
        sequence=sequence,
    )


def test_a_run_elementary_recorded_is_its_invocation_and_gives_it_its_commit():
    elementary = _elementary(("inv-1", T0), ("inv-2", T0 + timedelta(hours=1)))
    built = dagster_history(
        _newest_first(
            _drun("dg-2", T0 + timedelta(hours=1), _check("FAILED"), commit=SHA),
        ),
        manifest=_named(_manifest(elementary=False)),
        claims={},
        elementary=elementary,
        elementary_observations=[_recorded("inv-2", 2)],
        jobs={"dg-2": ("inv-2",)},
    )

    # Elementary's row is the observation; Dagster's is not counted twice.
    assert built.observations == ()
    assert built.superseded == 1
    assert built.matched == 1
    assert [(ref.run, ref.sequence) for ref in built.history.runs] == [("inv-2", 2)]
    assert built.elementary is not None
    assert [ref.orchestrator_commit for ref in built.elementary.runs] == [None, SHA]


def test_an_elementary_row_that_observes_nothing_leaves_dagster_s_failure():
    # Broken before: a 0.16.4 pass Dex reads as unobserved still superseded
    # Dagster's FAILED execution, so no failure reached the fold.
    built = dagster_history(
        [_drun("dg-1", T0, _check("FAILED"))],
        manifest=_named(_manifest(elementary=False)),
        claims={},
        elementary=_elementary(("inv-1", T0)),
        elementary_observations=[_recorded("inv-1", 1, "unobserved")],
        jobs={"dg-1": ("inv-1",)},
    )

    [observation] = built.observations
    assert (observation.outcome, observation.run) == ("bad", "inv-1")
    assert built.superseded == 0


def test_a_test_elementary_did_not_record_in_that_run_is_dagster_s_observation():
    built = dagster_history(
        [_drun("dg-1", T0, _check("FAILED", OTHER_NAME))],
        manifest=_named(_manifest(elementary=False)),
        claims={},
        elementary=_elementary(("inv-1", T0)),
        elementary_observations=[_recorded("inv-1", 1)],
        jobs={"dg-1": ("inv-1",)},
    )

    [observation] = built.observations
    assert (observation.test, observation.run, observation.sequence) == (
        OTHER,
        "inv-1",
        1,
    )


def test_a_run_whose_dbt_steps_ran_apart_is_placed_as_its_newest_invocation():
    elementary = _elementary(("inv-1", T0), ("inv-2", T0 + timedelta(minutes=5)))
    built = dagster_history(
        [_drun("dg-1", T0, _check("FAILED", OTHER_NAME), commit=SHA)],
        manifest=_named(_manifest(elementary=False)),
        claims={},
        elementary=elementary,
        jobs={"dg-1": ("inv-1", "inv-2")},
    )

    assert [(ref.run, ref.sequence) for ref in built.history.runs] == [("inv-2", 2)]
    assert built.elementary is not None
    assert [ref.orchestrator_commit for ref in built.elementary.runs] == [SHA, SHA]


def test_a_run_after_elementary_s_window_follows_it_and_one_within_is_unplaced():
    elementary = _elementary(("inv-1", T0), ("inv-2", T0 + timedelta(hours=2)))
    built = dagster_history(
        _newest_first(
            _drun("dg-within", T0 + timedelta(hours=1), _check("FAILED")),
            _drun("dg-after", T0 + timedelta(hours=3), _check("FAILED")),
        ),
        manifest=_named(_manifest(elementary=False)),
        claims={},
        elementary=elementary,
    )

    assert built.unplaced == 1
    assert [(ref.run, ref.sequence) for ref in built.history.runs] == [("dg-after", 3)]
    assert [o.run for o in built.observations] == ["dg-after"]


# --- maintain incidents, end to end ---------------------------------------------


def _now_hourly(count: int) -> list[datetime]:
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    return [now - timedelta(hours=count - n) for n in range(count)]


def _config(url: str | None = URL, vendor: str = "dagster") -> DexConfig:
    return DexConfig(
        connector="duckdb",
        orchestration=OrchestrationConfig(
            vendor=vendor, instance=OrchestrationInstance(url=url)
        ),
    )


def _named_project(tmp_path: Path, *, elementary: bool = False) -> Path:
    root = _project(tmp_path / "project", elementary=elementary)
    path = root / "target" / "manifest.json"
    path.write_text(json.dumps(_named(json.loads(path.read_text()))))
    return root


def _instance(
    statuses: Sequence[str],
    *,
    tags: Mapping[str, Mapping[str, str]] | None = None,
    times: Sequence[datetime] | None = None,
) -> FakeDagster:
    """One run per status, oldest first, each checking the orders test."""

    at = list(times) if times is not None else _now_hourly(len(statuses))
    ids = [f"dg-{n}" for n in range(1, len(statuses) + 1)]
    check = (("shop", "orders"), TEST_NAME)
    runs = [
        _graphql_run(run_id, start=moment.timestamp(), checks=[check])
        for run_id, moment in zip(ids, at, strict=True)
    ]
    executions = [
        {"runId": run_id, "status": status}
        for run_id, status in zip(ids, statuses, strict=True)
    ]
    return FakeDagster(
        list(reversed(runs)),
        {(check[0], check[1]): list(reversed(executions))},
        tags=tags,
    )


def _incidents(
    root: Path,
    fake: FakeDagster,
    monkeypatch: pytest.MonkeyPatch,
    *,
    config: DexConfig | None = None,
    warehouse: Path | None = None,
) -> dict[str, Any]:
    monkeypatch.setattr(dagster_runs, "http_post", fake)
    engine = _engine(root, warehouse, config=config or _config())
    return _data(engine.incidents())


def test_a_test_failing_in_two_consecutive_runs_is_one_incident_from_the_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    data = _incidents(root, _instance(["SUCCEEDED", "FAILED", "FAILED"]), monkeypatch)

    [incident] = data["incidents"]
    assert incident["opening_source"] == "dagster"
    assert incident["state"] == "open"
    assert incident["first_observed"]["run"] == "dg-2"
    assert incident["last_observed"]["run"] == "dg-3"
    # The onset is between the pass and the first failure.
    assert incident["onset"]["after"]["run"] == "dg-1"
    assert incident["onset"]["through"]["run"] == "dg-2"
    assert data["sources"]["dagster"]["status"] == "read"
    assert data["sources"]["dagster"]["placed"] == 3


def test_the_same_runs_passing_open_no_incident(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    data = _incidents(
        root, _instance(["SUCCEEDED", "SUCCEEDED", "SUCCEEDED"]), monkeypatch
    )

    assert data["incidents"] == []
    assert data["sources"]["dagster"]["status"] == "read"


def test_no_instance_is_missing_never_an_empty_clean_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    fake = _instance(["FAILED"])
    data = _incidents(root, fake, monkeypatch, config=_config(url=None))

    dagster = data["sources"]["dagster"]
    assert (dagster["status"], dagster["reason_code"]) == (
        "missing",
        "instance_unconfigured",
    )
    assert "runs" not in dagster
    assert fake.sent == []


def test_an_airflow_project_leaves_a_retained_dagster_instance_unread(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    fake = _instance(["FAILED"])
    data = _incidents(root, fake, monkeypatch, config=_config(vendor="airflow"))

    dagster = data["sources"]["dagster"]
    assert (dagster["status"], dagster["reason_code"]) == (
        "missing",
        "vendor_not_dagster",
    )
    assert "schedule" not in dagster
    assert data["incidents"] == []
    assert fake.sent == []


def test_an_unreachable_instance_is_refused_and_the_other_sources_still_answer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    data = _incidents(root, FakeDagster(status=503), monkeypatch)

    dagster = data["sources"]["dagster"]
    assert (dagster["status"], dagster["reason_code"]) == ("refused", "unreachable")
    assert data["sources"]["dbt_run_results"]["status"] == "missing"


def _basis(incident: Mapping[str, Any]) -> tuple[str, str]:
    through = incident["onset"]["through"]
    return through["commit"], through["commit_basis"]


def test_a_run_carrying_a_commit_tag_has_the_orchestrator_s_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    tags = {"dg-1": {"dex/git-sha": OTHER_SHA}, "dg-2": {"dex/git-sha": SHA}}
    data = _incidents(root, _instance(["SUCCEEDED", "FAILED"], tags=tags), monkeypatch)

    [incident] = data["incidents"]
    assert _basis(incident) == (SHA, "orchestrator")
    assert data["sources"]["dagster"]["commits"] == 2


def test_a_run_carrying_no_commit_tag_has_an_unknown_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    data = _incidents(root, _instance(["SUCCEEDED", "FAILED"]), monkeypatch)

    [incident] = data["incidents"]
    assert _basis(incident) == ("unknown", "unknown")
    assert data["sources"]["dagster"]["commits"] == 0


def test_a_sentinel_in_an_unnamed_tag_leaves_no_trace_and_the_named_tag_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    tags = {
        "dg-1": {"dex/git-sha": OTHER_SHA, "dagster/run_config": TAG_SECRET},
        "dg-2": {"dex/git-sha": SHA, "owner": TAG_SECRET},
    }
    fake = _instance(["SUCCEEDED", "FAILED"], tags=tags)
    data = _incidents(root, fake, monkeypatch)

    [incident] = data["incidents"]
    assert _basis(incident) == (SHA, "orchestrator")
    assert TAG_SECRET not in json.dumps(data)
    # Nothing asked for the unnamed keys either.
    assert not any(TAG_SECRET in json.dumps(request) for request in fake.sent)


# --- beside Elementary ----------------------------------------------------------


def _executed_by_dagster(
    path: Path, jobs: Mapping[str, str], *, commit: str | None = None
) -> None:
    """Record each invocation as the Dagster run that executed it, as the
    package does from ``ORCHESTRATOR`` and ``JOB_RUN_ID``."""

    con = duckdb.connect(str(path))
    for invocation, run in jobs.items():
        con.execute(
            "UPDATE main_elementary.dbt_invocations SET orchestrator = 'dagster', "
            "job_run_id = ?, git_sha = ? WHERE invocation_id = ?",
            [run, commit, invocation],
        )
    con.close()


def _elementary_and_dagster(
    tmp_path: Path, statuses: Sequence[str]
) -> tuple[Path, Path, list[datetime]]:
    times = _now_hourly(len(statuses))
    runs = [
        Run(f"inv-{n}", moment.replace(tzinfo=None))
        for n, moment in enumerate(times, start=1)
    ]
    results = [
        Result(f"r-{run.id}", run.id, status="fail" if status == "FAILED" else "pass")
        for run, status in zip(runs, statuses, strict=True)
    ]
    root = _named_project(tmp_path, elementary=True)
    warehouse = _warehouse(tmp_path / "dev.duckdb", runs, results)
    return root, warehouse, times


def test_where_elementary_recorded_the_run_its_row_stands_and_dagster_gives_the_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    statuses = ["SUCCEEDED", "FAILED"]
    root, warehouse, times = _elementary_and_dagster(tmp_path, statuses)
    _executed_by_dagster(warehouse, {"inv-1": "dg-1", "inv-2": "dg-2"})
    tags = {"dg-1": {"dex/git-sha": OTHER_SHA}, "dg-2": {"dex/git-sha": SHA}}
    fake = _instance(statuses, tags=tags, times=times)

    data = _incidents(root, fake, monkeypatch, warehouse=warehouse)

    [incident] = data["incidents"]
    assert incident["opening_source"] == "elementary"
    assert incident["first_observed"]["run"] == "inv-2"
    # Elementary's run records no git_sha here, so the orchestrator's stands.
    assert _basis(incident) == (SHA, "orchestrator")
    dagster = data["sources"]["dagster"]
    assert (dagster["matched"], dagster["superseded"]) == (2, 2)
    assert {o["source"] for o in incident["observations"]} == {"elementary"}


def test_unmatched_runs_within_the_window_are_not_folded_and_say_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Broken: the same runs, with Elementary recording no job_run_id, so no
    # Dagster run is placed and the commit is Elementary's git_sha.
    statuses = ["SUCCEEDED", "FAILED"]
    root, warehouse, times = _elementary_and_dagster(tmp_path, statuses)
    tags = {"dg-2": {"dex/git-sha": SHA}}
    # Each Dagster run started a minute before Elementary's invocation of it.
    fake = _instance(
        statuses, tags=tags, times=[t - timedelta(minutes=1) for t in times]
    )

    monkeypatch.setattr(dagster_runs, "http_post", fake)
    envelope = to_envelope(_engine(root, warehouse, config=_config()).incidents())
    data = envelope.data

    [incident] = data["incidents"]
    assert _basis(incident) == ("a" * 40, "git_sha")
    dagster = data["sources"]["dagster"]
    assert (dagster["matched"], dagster["unplaced"]) == (0, 2)
    assert any("2 Dagster run(s)" in warning for warning in envelope.warnings)


# --- the graph file -----------------------------------------------------------


def test_the_graph_file_name_is_the_component_s():
    pytest.importorskip("dagster")
    from exmergo_dex_core.dagster.component import GRAPH_FILE as COMPONENT_GRAPH

    assert GRAPH_FILE == COMPONENT_GRAPH


def test_the_graph_file_under_the_orchestration_folder_maps_the_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    folder = root / "orchestration" / "defs"
    folder.mkdir(parents=True)
    (folder / GRAPH_FILE).write_text(
        json.dumps(
            {
                "assets": [
                    {
                        "key": "shop/orders",
                        "unique_id": "model.shop.orders",
                        "checks": [{"name": "custom_check", "unique_id": TEST}],
                    }
                ]
            }
        )
    )
    check = (("shop", "orders"), "custom_check")
    [moment] = _now_hourly(1)
    fake = FakeDagster(
        [_graphql_run("dg-1", start=moment.timestamp(), checks=[check])],
        {check: [{"runId": "dg-1", "status": "FAILED"}]},
    )

    data = _incidents(root, fake, monkeypatch)

    assert data["sources"]["dagster"]["graph"] == "read"
    [incident] = data["incidents"]
    assert incident["tests"] == [TEST]


@pytest.mark.parametrize(
    "graph",
    [
        {"assets": {"key": "shop/orders"}},
        {"assets": [{"key": "shop/orders", "checks": {"name": TEST_NAME}}]},
    ],
)
def test_a_graph_file_of_the_wrong_shape_is_unreadable_and_the_read_stands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, graph: dict[str, Any]
):
    root = _named_project(tmp_path)
    folder = root / "orchestration" / "defs"
    folder.mkdir(parents=True)
    (folder / GRAPH_FILE).write_text(json.dumps(graph))

    data = _incidents(root, _instance(["SUCCEEDED", "FAILED"]), monkeypatch)

    assert data["sources"]["dagster"]["graph"] == "unreadable"
    [incident] = data["incidents"]
    assert incident["tests"] == [TEST]


def test_an_ejected_project_s_graph_file_is_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # After an eject nothing writes the graph file, so the one left behind
    # describes a component that no longer loads (#1751).
    root = _named_project(tmp_path)
    folder = root / "orchestration" / "defs"
    folder.mkdir(parents=True)
    (folder / GRAPH_FILE).write_text(json.dumps({"assets": []}))
    (root / "orchestration" / "dex_ejected.yml").write_text("version: 1\n")

    data = _incidents(root, _instance(["SUCCEEDED", "FAILED"]), monkeypatch)

    assert data["sources"]["dagster"]["graph"] == "ejected"
    [incident] = data["incidents"]
    assert incident["tests"] == [TEST]


# --- dbt's run among Dagster's ------------------------------------------------


def test_a_dbt_run_between_dagster_runs_takes_its_place_by_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # No Elementary: dbt's run started between two Dagster runs, so it is
    # neither dropped nor numbered against the newest of them.
    root = _named_project(tmp_path)
    first, between, last = _now_hourly(3)
    _run_results(
        root,
        {TEST: "fail"},
        invocation="dbt-between",
        at=between + timedelta(minutes=5),
        started=between,
    )
    fake = _instance(["SUCCEEDED", "FAILED"], times=[first, last])

    data = _incidents(root, fake, monkeypatch)

    assert data["sources"]["dbt_run_results"]["folded"] is True
    [incident] = data["incidents"]
    assert incident["first_observed"]["run"] == "dbt-between"
    assert incident["last_observed"]["run"] == "dg-2"
    assert incident["onset"]["after"]["run"] == "dg-1"


def test_a_dbt_run_after_elementary_s_window_and_before_a_dagster_run_is_kept(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    # Broken before: the newest Dagster run counted as the window's end, so
    # dbt's run, started before it, was left out of the fold.
    root, warehouse, times = _elementary_and_dagster(
        tmp_path, ["SUCCEEDED", "SUCCEEDED"]
    )
    newest = times[-1]
    _run_results(
        root,
        {TEST: "fail"},
        invocation="dbt-after",
        at=newest + timedelta(minutes=25),
        started=newest + timedelta(minutes=20),
    )
    fake = _instance(["FAILED"], times=[newest + timedelta(minutes=40)])

    data = _incidents(root, fake, monkeypatch, warehouse=warehouse)

    assert data["sources"]["dbt_run_results"]["placed"] == "after_window"
    [incident] = data["incidents"]
    assert incident["first_observed"]["run"] == "dbt-after"
    assert incident["last_observed"]["run"] == "dg-1"
    assert incident["onset"]["after"]["run"] == "inv-2"


def _placed(name: str, *runs: tuple[str, int, datetime]) -> _Source:
    return _Source(
        "read",
        history=SourceHistory(
            name=name,
            runs=tuple(RunRef(run=r, sequence=n, at=at) for r, n, at in runs),
        ),
        observations=tuple(
            Observation(
                subject=Subject.of(TEST),
                test=TEST,
                outcome="bad",
                source=name,
                run=r,
                sequence=n,
            )
            for r, n, _ in runs
        ),
    )


def _sequences(source: _Source) -> dict[str, int]:
    assert source.history is not None
    by_run = {ref.run: ref.sequence for ref in source.history.runs}
    assert {o.run: o.sequence for o in source.observations} == by_run
    return by_run


def test_dagster_runs_that_started_together_keep_dagster_s_order_beside_dbt():
    # Broken before: a tie on the start was broken by run id, putting the
    # later "a" before "z" and losing the pass before the failure.
    dagster = _placed("dagster", ("z", 1, T0), ("a", 2, T0))
    dbt = _placed("dbt_run_results", ("dbt-1", 1, T0))

    _interleave(None, [dagster, dbt], {1: T0 + timedelta(hours=1)})

    assert _sequences(dagster) == {"z": 1, "a": 2}
    assert _sequences(dbt) == {"dbt-1": 3}


def test_a_caller_s_source_shares_the_order_with_dagster_s_runs():
    # Broken before: a caller's "ci" run and Dagster's first run both held
    # sequence 1, which the fold refuses.
    dagster = _placed("dagster", ("dg-1", 1, T0), ("dg-2", 2, T0 + timedelta(hours=2)))
    dbt = _Source("missing")
    ci = _placed("ci", ("ci-1", 1, T0 + timedelta(hours=1)))

    _interleave(None, [dagster, dbt, ci], {1: None})

    assert _sequences(dagster) == {"dg-1": 1, "dg-2": 3}
    assert _sequences(ci) == {"ci-1": 2}


def test_a_run_two_sources_name_takes_one_place_at_its_earliest_start():
    # Broken before: dbt's run and a caller's record of the same run were
    # numbered apart, giving one run id two sequences, which the fold refuses.
    dagster = _placed("dagster", ("dg-1", 1, T0 + timedelta(minutes=30)))
    dbt = _placed("dbt_run_results", ("shared", 1, T0 + timedelta(hours=5)))
    ci = _placed(
        "ci",
        ("shared", 1, T0 + timedelta(hours=1)),
        ("ci-2", 2, T0 + timedelta(hours=2)),
    )

    _interleave(None, [dagster, dbt, ci], {1: T0})

    assert _sequences(dagster) == {"dg-1": 2}
    assert _sequences(dbt) == {"shared": 1}
    assert _sequences(ci) == {"shared": 1, "ci-2": 3}


def test_runs_elementary_holds_keep_their_place():
    elementary = _elementary(("inv-1", T0))
    dagster = _placed("dagster", ("inv-1", 1, T0), ("dg-2", 2, T0 + timedelta(hours=2)))
    ci = _placed("ci", ("ci-1", 2, T0 + timedelta(hours=1)))

    _interleave(elementary, [dagster, ci])

    assert _sequences(dagster) == {"inv-1": 1, "dg-2": 3}
    assert _sequences(ci) == {"ci-1": 2}


@pytest.mark.parametrize(
    ("block", "named"),
    [
        ("vars:\n  orchestrator: github\n", "orchestrator"),
        ("vars:\n  elementary:\n    job_run_id: fixed\n", "job_run_id"),
        ("vars:\n  orchestrator: dagster\n", None),
        ("vars:\n  job_run_id: \"{{ env_var('JOB_RUN_ID') }}\"\n", None),
    ],
)
def test_vars_that_stand_in_for_the_run_identity_are_warned_about(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, block: str, named: str | None
):
    root = _named_project(tmp_path)
    project = root / "dbt_project.yml"
    project.write_text(project.read_text() + block)

    monkeypatch.setattr(dagster_runs, "http_post", _instance(["FAILED"]))
    envelope = to_envelope(_engine(root, None, config=_config()).incidents())

    warned = [w for w in envelope.warnings if "dbt_project.yml sets vars" in w]
    if named is None:
        assert warned == []
    else:
        [warning] = warned
        assert named in warning


# --- the declared schedule (#1733) -------------------------------------------------

_DAILY_ORDERS = """\
version: 1
entries:
  - model: orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""


def _daily(days_back: Sequence[int]) -> list[datetime]:
    today = datetime.now(UTC).replace(hour=5, minute=1, second=0, microsecond=0)
    return [today - timedelta(days=n) for n in days_back]


def _scheduled(root: Path, text: str = _DAILY_ORDERS) -> None:
    folder = root / "orchestration"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "dex_schedule.yml").write_text(text)


def test_a_daily_schedule_with_one_day_missing_reports_one_declared_missed_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    _scheduled(root)
    times = _daily([5, 4, 2, 1])  # three days back is missing
    data = _incidents(root, _instance(["SUCCEEDED"] * 4, times=times), monkeypatch)

    schedule = data["sources"]["dagster"]["schedule"]
    assert schedule["file"] == "read"
    assert schedule["heartbeat"]["basis"] == "orchestrator"
    assert schedule["heartbeat"]["schedule"]["basis"] == "declared"
    assert schedule["heartbeat"]["schedule"]["cron"] == "0 5 * * *"
    assert schedule["missed_runs"] == 1
    [model] = schedule["models"]
    assert (model["model"], model["basis"], model["asset_key"]) == (
        "orders",
        "declared",
        "shop/orders",
    )
    # Today's tick, once its grace has passed, is missed too: no run fills it.
    now = datetime.now(UTC)
    today = now.hour * 60 + now.minute >= 5 * 60 + 15
    assert model["missed_runs"] == (2 if today else 1)
    assert model["on_time"] == {"numerator": 4, "denominator": 6 if today else 5}


def test_the_same_history_with_no_schedule_file_falls_back_to_derived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    times = _daily([5, 4, 2, 1])
    data = _incidents(root, _instance(["SUCCEEDED"] * 4, times=times), monkeypatch)

    schedule = data["sources"]["dagster"]["schedule"]
    assert schedule["file"] == "absent"
    assert schedule["heartbeat"]["schedule"]["basis"] == "derived"
    assert schedule["missed_runs"] == 1
    assert schedule["models"] == []


def test_an_unreachable_instance_leaves_missed_runs_unchecked_never_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    _scheduled(root)
    data = _incidents(root, FakeDagster(status=503), monkeypatch)

    schedule = data["sources"]["dagster"]["schedule"]
    unreachable = {"status": "unchecked", "reason_code": "unreachable"}
    assert schedule["missed_runs"] == unreachable
    [model] = schedule["models"]
    assert model["missed_runs"] == unreachable
    assert model["on_time"] == unreachable


def test_a_heartbeat_with_fewer_than_two_runs_has_no_missed_run_count(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _named_project(tmp_path)
    _scheduled(root)
    data = _incidents(root, _instance(["SUCCEEDED"], times=_daily([1])), monkeypatch)

    schedule = data["sources"]["dagster"]["schedule"]
    assert schedule["missed_runs"] == {
        "status": "unchecked",
        "reason_code": "too_few_runs",
    }


@pytest.mark.parametrize(
    "status", ["EXECUTION_FAILED", "FAILED", "SUCCEEDED", "SKIPPED"]
)
def test_no_evaluation_never_opens_or_closes(tmp_path, monkeypatch, status):
    root = _named_project(tmp_path)
    fake = _instance([status])
    for rows in fake.executions.values():
        rows[0]["evaluation"] = None
    data = _incidents(root, fake, monkeypatch)
    assert data["sources"]["dagster"]["status"] == "read"
    assert not data["incidents"]
    fake = _instance(["SUCCEEDED", "FAILED", status, status])
    for rows in fake.executions.values():
        for row in rows[:2]:
            row["evaluation"] = None
    [incident] = _incidents(root, fake, monkeypatch)["incidents"]
    # The existing lifecycle can mark an old gap stale, never recovered.
    assert incident["state"] in {"open", "no_longer_observed"}
    assert incident["first_observed"]["run"] == "dg-2"


@pytest.mark.parametrize(
    "case",
    [
        "match",
        "stale",
        "other",
        "ambiguous",
        "missing",
        "later",
        "overlap",
        "newer",
        "recorded",
        "wrong_manifest",
        "changed",
    ],
)
def test_failed_run_needs_same_invocation_evidence(tmp_path, monkeypatch, case):
    root = _named_project(tmp_path)
    start, later = _now_hourly(2)
    rid = "abcdef0-1234"
    check = (("shop", "orders"), TEST_NAME)
    runs = [
        _graphql_run(
            rid,
            status="FAILURE",
            start=start.timestamp(),
            end=start.timestamp() + 60,
            checks=[check],
        )
    ]
    executions = [{"runId": rid, "status": "EXECUTION_FAILED"}]
    if case == "later":
        runs.insert(0, _graphql_run("later", start=later.timestamp(), checks=[check]))
        executions.insert(0, {"runId": "later", "status": "SUCCEEDED"})
    doc = {
        "metadata": {
            "generated_at": (later if case == "stale" else start).isoformat(),
            "invocation_id": "inv-1",
        },
        "results": [
            {"unique_id": TEST, "status": "skipped"},
            {
                "unique_id": "model.shop.customers"
                if case == "other"
                else "model.shop.orders",
                "status": "error",
                "message": TAG_SECRET,
            },
        ],
    }
    if case == "overlap":
        _run_results(
            root,
            {TEST: "pass"},
            at=start + timedelta(seconds=10),
            started=start - timedelta(seconds=30),
        )
    if case == "newer":
        _run_results(root, {TEST: "skipped", "model.shop.orders": "error"}, at=later)
    if case == "recorded":
        from exmergo_dex_core.transform.node_record import record_node_runs

        _run_results(root, {TEST: "pass"}, at=later, invocation="measured")
        record_node_runs(root / "target")
        _run_results(root, {OTHER: "pass"}, at=later + timedelta(minutes=3))
    historical = _manifest(elementary=False)
    historical["metadata"]["invocation_id"] = (
        "other" if case == "wrong_manifest" else "inv-1"
    )
    if case == "changed":
        historical["nodes"][TEST]["depends_on"]["nodes"] = ["model.shop.former"]
        historical["nodes"]["model.shop.former"] = {
            "name": "former",
            "resource_type": "model",
        }
        doc["results"].append({"unique_id": "model.shop.former", "status": "error"})
    for nonce in ["1111111", "2222222"] if case == "ambiguous" else ["1111111"]:
        directory = root / "target" / f"shop-abcdef0-{nonce}"
        directory.mkdir()
        (directory / "manifest.json").write_text(json.dumps(historical))
        if case != "missing":
            (directory / "run_results.json").write_text(json.dumps(doc))
    data = _incidents(root, FakeDagster(runs, {check: executions}), monkeypatch)
    assert not data["incidents"]
    assert TAG_SECRET not in json.dumps(data)
    notes = " ".join(data.get("notes", []))
    assert ("was skipped because 'orders' failed to build" in notes) == (
        case in {"match", "overlap", "newer"}
    )
    assert (rid in notes) == (case not in {"later", "newer", "recorded"})
    if case == "changed":
        assert "former" in notes
