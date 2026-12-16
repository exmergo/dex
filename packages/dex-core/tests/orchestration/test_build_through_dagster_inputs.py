"""Hostile inputs to a build through Dagster, by channel (#1726).

Each case is a pair where it can be: the input built to break the guarantee,
and the one that holds it. Real Dagster and real dbt over the orchestration
fixture, opt-in with ``DEX_TEST_ORCHESTRATION=1``. Every setting the build
reads is shown where its receiver gets it: the target and the flags in the
``run_results.json`` the run's dbt wrote, the withheld variables in what the
run's dbt child rendered, the selection in the nodes dbt ran.
"""

from __future__ import annotations

import importlib
import io
import json
import os
import shutil
import subprocess
import sys
import threading
from pathlib import Path

import duckdb
import pytest
import yaml

from exmergo_dex_core import DagsterDependencyError, DexEngine
from exmergo_dex_core.transform import orchestration_build as ob
from exmergo_dex_core.transform.artifact_runtime import resolve_build_artifact_dir
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .build_through import (
    FIXED_SQL,
    NEW_ENTRY,
    NEW_MODEL,
    applied_plan,
    build,
    by_model,
    copy_fixture,
    dg_check_defs,
    fresh_build,
    model_edit,
    run_results,
    schedule_edit,
)
from .fixture import (
    COMPONENT,
    DBT_DIR,
    GRAPH,
    ROOT_MODULE,
    SCHEDULE_TEXT,
    WAREHOUSE,
    OrchestrationFixture,
    requires_orchestration,
)

pytestmark = requires_orchestration

PROBE = "env_probe"
PROBE_ENTRY = (
    f"  - model: {PROBE}\n"
    "    trigger: on_cron\n"
    '    cron: "0 7 * * *"\n'
    "    tz: UTC\n"
    "    evidence: {kind: default}\n"
)
#: Renders, at the run's compile, whether each variable reached dbt's child:
#: "set" or "unset", never a value.
PROBE_SQL = """\
select
  '{{ "set" if env_var("DEX_TEST_MOTHERDUCK_TOKEN", "") else "unset" }}' as motherduck,
  '{{ "set" if env_var("GITHUB_TOKEN", "") else "unset" }}' as github,
  '{{ "set" if env_var("DEX_PROBE_VISIBLE", "") else "unset" }}' as visible
"""
STG_ORDERS_V2 = (
    "select order_id, customer_id, status, order_total, placed_at\n"
    "from {{ source('shop', 'orders') }}\n-- v2\n"
)


def _tree(path: Path) -> dict[str, tuple[int, int]]:
    """Every file under ``path``, with its size and modification time."""

    if not path.exists():
        return {}
    return {
        p.relative_to(path).as_posix(): (p.stat().st_size, p.stat().st_mtime_ns)
        for p in path.rglob("*")
        if p.is_file()
    }


@pytest.fixture(scope="module")
def receivers(built, tmp_path_factory):
    """One build through Dagster with every receiver planted.

    Under a path holding a space, with the profile naming the warehouse by a
    relative path; a stale defs state, graph file and ``target/manifest.json``
    as a deployment load leaves them; a stale ``run_results.json`` in Dex's
    artifact directory; ``DAGSTER_HOME`` naming a real instance; two withheld
    variables and one that is not; ``--select`` that both narrows the plan's
    selection and names a node outside it; and ``--full-refresh``.
    """

    fixture = copy_fixture(built("scheduled"), tmp_path_factory.mktemp("with space"))
    dbt_dir = fixture.root / DBT_DIR
    profiles = dbt_dir / "profiles.yml"
    document = yaml.safe_load(profiles.read_text(encoding="utf-8"))
    relative = os.path.relpath(fixture.root / WAREHOUSE, dbt_dir).replace("\\", "/")
    for profile in document.values():
        for output in profile["outputs"].values():
            output["path"] = relative
    profiles.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

    # A deployment load in place, before the plan: the defs state, the graph
    # file and target/manifest.json a developer's `dg check defs` leaves, on
    # the deployment's target and without the plan's new model.
    loaded = dg_check_defs(fixture)
    assert loaded.returncode == 0, loaded.stdout + loaded.stderr
    assert (fixture.orchestration_dir / GRAPH).is_file()
    assert PROBE not in (fixture.orchestration_dir / GRAPH).read_text("utf-8")
    plan_id = applied_plan(
        fixture,
        model_edit(PROBE, PROBE_SQL, folder="marts"),
        model_edit("stg_orders", STG_ORDERS_V2),
        schedule_edit(fixture, SCHEDULE_TEXT + PROBE_ENTRY),
    )

    (state,) = fixture.orchestration_dir.rglob(".local_defs_state")
    assert _tree(state), "the deployment load left no defs state"
    graph = fixture.orchestration_dir / GRAPH
    artifacts = resolve_build_artifact_dir(dbt_dir, "isolated")
    artifacts.mkdir(parents=True, exist_ok=True)
    (artifacts / "run_results.json").write_text(
        json.dumps(
            {
                "metadata": {"invocation_id": "stale"},
                "results": [
                    {"unique_id": f"model.analytics.{PROBE}", "status": "error"}
                ],
            }
        ),
        encoding="utf-8",
    )
    home = tmp_path_factory.mktemp("dagster_home")
    (home / "dagster.yaml").write_text("telemetry:\n  enabled: false\n", "utf-8")
    (home / "history").mkdir()
    (home / "history" / "runs.db").write_bytes(b"a run history")

    # `dg check defs` imports the project and leaves bytecode beside it; clear
    # it, so a build that wrote its own is seen.
    for cache in list(fixture.orchestration_dir.rglob("__pycache__")):
        shutil.rmtree(cache)
    before = {
        "home": _tree(home),
        "state": _tree(state),
        "orchestration": _tree(fixture.orchestration_dir),
        "graph": graph.read_bytes(),
        "target_root": sorted(p.name for p in (dbt_dir / "target").iterdir()),
        "manifest": (dbt_dir / "target" / "manifest.json").read_bytes(),
    }
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("DAGSTER_HOME", str(home))
        patch.setenv("DEX_TEST_MOTHERDUCK_TOKEN", "planted")
        patch.setenv("GITHUB_TOKEN", "planted")
        patch.setenv("DEX_PROBE_VISIBLE", "planted")
        result = build(
            fixture, plan_id, select=f"{PROBE} stg_order_items", full_refresh=True
        )
    return {
        "fixture": fixture,
        "result": result,
        "home": home,
        "state": state,
        "graph": graph,
        "before": before,
    }


def test_dbt_ran_on_the_dev_target_with_the_builds_flags(receivers):
    args = run_results(receivers["fixture"])["args"]
    assert args["target"] == "dev"
    assert args["full_refresh"] is True
    assert args["select"] == [f"analytics.marts.{PROBE}"]


def test_select_narrows_the_plans_selection_and_never_widens_it(receivers):
    result = receivers["result"]
    assert result.summary["success"] is True, result.summary
    orchestration = result.completion.orchestration
    assert orchestration.selected == 1
    assert [(m.model, m.status) for m in orchestration.models] == [(PROBE, "built")]
    ran = {r["unique_id"] for r in run_results(receivers["fixture"])["results"]}
    assert ran == {f"model.analytics.{PROBE}"}
    notes = " ".join(result.notes)
    assert "outside --select" in notes
    assert "outside the plan's selection" in notes


def test_the_dbt_dagster_starts_sees_what_dexs_own_dbt_sees(receivers):
    path = receivers["fixture"].root / WAREHOUSE
    with duckdb.connect(str(path), read_only=True) as connection:
        row = connection.execute(
            f"select motherduck, github, visible from main.{PROBE}"  # noqa: S608
        ).fetchone()
    assert row == ("unset", "unset", "set")


def test_the_run_writes_nothing_under_dagster_home(receivers):
    assert _tree(receivers["home"]) == receivers["before"]["home"]


def test_the_real_tree_is_left_as_the_build_found_it(receivers):
    before = receivers["before"]
    assert _tree(receivers["state"]) == before["state"]
    # Nothing else under the orchestration project moved either, and the
    # in-process import of its package left no bytecode beside it.
    assert _tree(receivers["fixture"].orchestration_dir) == before["orchestration"]
    assert not list(receivers["fixture"].orchestration_dir.rglob("__pycache__"))
    assert receivers["graph"].read_bytes() == before["graph"]
    target = receivers["fixture"].root / DBT_DIR / "target"
    assert (target / "manifest.json").read_bytes() == before["manifest"]
    # Only Dex's own artifact directory, which a plain build writes too.
    assert sorted(p.name for p in target.iterdir()) == before["target_root"]


def test_a_stale_run_results_is_never_read_as_this_runs(receivers):
    results = run_results(receivers["fixture"])
    assert results["metadata"]["invocation_id"] != "stale"
    assert by_model(receivers["result"].completion)[PROBE].status == "built"


def test_a_relative_warehouse_path_builds_into_the_file_a_plain_build_would(
    receivers,
):
    root = receivers["fixture"].root
    stray = [p for p in root.rglob("*.duckdb") if p != root / WAREHOUSE]
    assert stray == []
    with duckdb.connect(str(root / WAREHOUSE), read_only=True) as connection:
        tables = {r[0] for r in connection.execute("show tables").fetchall()}
    assert PROBE in tables


# --- which plans take the path ---------------------------------------------------


def test_a_plan_that_touched_no_orchestration_builds_as_it_always_has(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    # A first plan brings the schedule to what the declarations derive; a
    # second edits an existing model's SQL alone, so the schedule it derives
    # is the one on disk and it writes nothing under orchestration.path.
    applied_plan(fixture, model_edit("stg_orders", STG_ORDERS_V2))
    plan_id = applied_plan(fixture, model_edit("stg_orders", STG_ORDERS_V2 + "-- v3\n"))
    with DexEngine.from_repo(str(fixture.root)) as engine:
        kinds = {e.kind for e in engine.store.load_plan(plan_id).edits}
    assert EditKind.ORCHESTRATION_YML not in kinds
    found = fresh_build(fixture, plan_id, "dev", tmp_path)
    assert found["outcome"] == "built", found
    assert found["dagster"] == []


def test_a_plan_with_orchestration_off_builds_as_it_always_has(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = applied_plan(
        fixture,
        model_edit(NEW_MODEL, FIXED_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
    )
    config = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"].pop("vendor")
    config.write_text(yaml.safe_dump(document), encoding="utf-8")
    found = fresh_build(fixture, plan_id, "dev", tmp_path)
    assert found["outcome"] == "built", found
    assert found["dagster"] == []


# --- refused before anything is built ----------------------------------------------


def _orchestration_plan(fixture: OrchestrationFixture) -> str:
    return applied_plan(
        fixture,
        model_edit(NEW_MODEL, FIXED_SQL),
        schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
    )


def _never_runs(monkeypatch) -> None:
    def refuse(*args, **kwargs):
        raise AssertionError("the Dagster run started")

    monkeypatch.setattr("exmergo_dex_core.dagster.dev_build.run_dev_build", refuse)


def _nothing_built(fixture: OrchestrationFixture) -> bool:
    return not list((fixture.root / DBT_DIR).glob("target/dex/*/run_results.json"))


def test_without_the_dagster_extra_the_build_is_refused_naming_it(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _never_runs(monkeypatch)
    monkeypatch.setattr(
        "exmergo_dex_core.dagster_dependency.missing_distributions",
        lambda: ["dagster", "dagster-dbt"],
    )
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(DagsterDependencyError, match=r"\[dagster\]"),
    ):
        engine.build(target="dev", for_plan=plan_id)
    assert _nothing_built(fixture)


def test_cold_deps_is_refused_naming_the_flag(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _never_runs(monkeypatch)
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(ob.OrchestrationBuildError, match="--cold-deps"),
    ):
        engine.build(target="dev", for_plan=plan_id, cold_deps=True)
    assert _nothing_built(fixture)


def test_no_install_deps_refuses_a_missing_package_before_dagster(
    built, tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.build import DependencyPolicy

    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    (fixture.root / DBT_DIR / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    _never_runs(monkeypatch)
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(Exception, match="dbt_utils"),
    ):
        engine.build(
            target="dev", for_plan=plan_id, dependencies=DependencyPolicy.REFUSE
        )
    assert _nothing_built(fixture)


def test_select_naming_none_of_the_plans_selection_is_refused(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _never_runs(monkeypatch)
    # Refused before the build engine runs any dbt step (deps, a stale seed's
    # reload, the compile): the selection is read first.
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"),
        "build",
        lambda *a, **k: pytest.fail("the build engine ran before the refusal"),
    )
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(ob.OrchestrationBuildError, match="names none of"),
    ):
        engine.build(target="dev", for_plan=plan_id, select="stg_shipments")


class _Reached(Exception):  # noqa: N818 - a sentinel, not an error
    """The build engine was reached: carries the selection it was given."""


def _capture_build_select(monkeypatch) -> None:
    def reached(*args, **kwargs):
        raise _Reached(kwargs.get("select"))

    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"), "build", reached
    )


def test_select_on_a_plan_the_manifest_lacks_is_refused(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan = engine.plan(
            "unapplied",
            edits=[
                model_edit(NEW_MODEL, FIXED_SQL),
                schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
            ],
            no_parse=True,
        )
    _never_runs(monkeypatch)
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"),
        "build",
        lambda *a, **k: pytest.fail("the build engine ran before the refusal"),
    )
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(ob.OrchestrationBuildError, match="none of them is in the dev"),
    ):
        engine.build(target="dev", for_plan=plan.plan_id, select="stg_shipments")


def test_select_with_a_package_missing_is_refused_before_deps_run(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    (fixture.root / DBT_DIR / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    _never_runs(monkeypatch)
    monkeypatch.setattr(
        importlib.import_module("exmergo_dex_core.transform.build"),
        "build",
        lambda *a, **k: pytest.fail("the build engine (deps) ran before the refusal"),
    )
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(Exception, match="dbt_utils") as refused,
    ):
        engine.build(target="dev", for_plan=plan_id, select=NEW_MODEL)
    assert "transform deps" in str(refused.value)
    assert not (fixture.root / DBT_DIR / "dbt_packages").exists()


def test_the_build_engine_runs_on_the_narrowed_selection(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _capture_build_select(monkeypatch)
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(_Reached) as hit,
    ):
        engine.build(
            target="dev", for_plan=plan_id, select=f"{NEW_MODEL} stg_order_items"
        )
    (select,) = hit.value.args
    assert select.startswith("package:analytics,fqn:analytics.")
    assert f"file:{NEW_MODEL}.sql" in select
    assert "stg_order_items" not in select


def test_a_plain_build_runs_on_the_select_as_given(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    # As above: the second plan writes nothing under orchestration.path.
    applied_plan(fixture, model_edit("stg_orders", STG_ORDERS_V2))
    plan_id = applied_plan(fixture, model_edit("stg_orders", STG_ORDERS_V2 + "-- v3\n"))
    _capture_build_select(monkeypatch)
    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(_Reached) as hit,
    ):
        engine.build(
            target="dev", for_plan=plan_id, select="stg_orders stg_order_items"
        )
    assert hit.value.args == ("stg_orders stg_order_items",)


# --- the load -----------------------------------------------------------------------


def _defs_yaml(fixture: OrchestrationFixture) -> Path:
    return (
        fixture.orchestration_dir
        / "src"
        / ROOT_MODULE
        / "defs"
        / COMPONENT
        / "defs.yaml"
    )


def _load_refusal(fixture: OrchestrationFixture, plan_id: str) -> str:
    from exmergo_dex_core.dagster.dev_build import DevBuildLoadError

    with (
        DexEngine.from_repo(str(fixture.root)) as engine,
        pytest.raises(DevBuildLoadError) as raised,
    ):
        engine.build(target="dev", for_plan=plan_id)
    message = str(raised.value)
    for trace in ("Traceback", 'File "', "Stack Trace"):
        assert trace not in message
    return message


def test_a_defs_yaml_naming_two_targets_is_refused_with_the_components_words(
    built, tmp_path
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    path = _defs_yaml(fixture)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["attributes"]["project"]["target"] = "dev"
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    assert "the dbt target is named twice" in _load_refusal(fixture, plan_id)
    assert _nothing_built(fixture)


def test_a_component_over_another_dbt_project_is_refused(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    other = fixture.root / "other_dbt"
    import shutil

    shutil.copytree(fixture.root / DBT_DIR, other)
    path = _defs_yaml(fixture)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["attributes"]["project"]["project_dir"] = "../../../../../../other_dbt"
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    assert "a dbt project other than the one Dex builds" in _load_refusal(
        fixture, plan_id
    )


def _team_defs(fixture: OrchestrationFixture, body: str) -> Path:
    folder = fixture.orchestration_dir / "src" / ROOT_MODULE / "defs" / "team"
    folder.mkdir()
    (folder / "__init__.py").write_text("", encoding="utf-8")
    path = folder / "team_assets.py"
    path.write_text(body, encoding="utf-8")
    return path


def test_a_team_defs_file_that_raises_is_refused_naming_the_file(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _team_defs(fixture, "raise RuntimeError('the team file broke')\n")
    message = _load_refusal(fixture, plan_id)
    assert "RuntimeError at src/dex_orchestration/defs/team/team_assets.py line 1" in (
        message
    )
    # The file's own words may carry anything it holds: withheld, as the
    # plan's load check withholds them.
    assert "the team file broke" not in message
    assert "withheld" in message
    assert _nothing_built(fixture)


def test_a_second_asset_over_a_dbt_key_is_refused(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _team_defs(
        fixture,
        "import dagster as dg\n\n\n"
        '@dg.asset(key=["stg_orders"])\n'
        "def stg_orders_again():\n"
        "    return None\n",
    )
    message = _load_refusal(fixture, plan_id)
    assert "stg_orders" in message
    assert "team_assets" in message, message
    assert _nothing_built(fixture)


# --- the plan and the working tree -------------------------------------------------


def test_an_unapplied_plan_builds_the_tree_as_a_plain_build_does_and_says_so(
    built, tmp_path
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    with DexEngine.from_repo(str(fixture.root)) as engine:
        plan = engine.plan(
            "unapplied",
            edits=[
                model_edit(NEW_MODEL, FIXED_SQL),
                schedule_edit(fixture, SCHEDULE_TEXT + NEW_ENTRY),
            ],
            no_parse=True,
        )
    result = build(fixture, plan.plan_id)
    orchestration = result.completion.orchestration
    assert orchestration.selected == 0
    assert orchestration.run == "not_run"
    assert any("not in the dev target's manifest" in n for n in result.notes)
    assert result.completion.deliverables.missing.names == [NEW_MODEL]


# --- the run ------------------------------------------------------------------------


def _captured_trace(monkeypatch) -> list:
    """The run's trace, kept so a test can read which dbt processes it began."""

    from exmergo_dex_core.dagster import dev_build

    traces: list = []
    real = dev_build.run_dev_build

    def keep(orchestration_dir, build_request, unique_ids, *, timeout):
        traces.append(build_request.trace)
        return real(orchestration_dir, build_request, unique_ids, timeout=timeout)

    monkeypatch.setattr(dev_build, "run_dev_build", keep)
    return traces


def test_a_dbt_that_outlives_the_cap_is_stopped_and_the_build_says_so(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    traces = _captured_trace(monkeypatch)
    monkeypatch.setattr(ob, "DEFAULT_TIMEOUT_SECONDS", 1.0)
    result = build(fixture, plan_id)
    assert result.completion.orchestration.run == "timed_out"
    # Stopped as it started: it built nothing.
    assert result.completion.orchestration.materialized == 0
    assert result.summary["success"] is False
    (trace,) = traces
    assert trace.processes, "the run started no dbt"
    assert all(p.poll() is not None for p in trace.processes)
    assert any("cap" in n for n in result.notes)


def test_ctrl_c_during_the_run_stops_dbt_and_the_build_says_so(
    built, tmp_path, monkeypatch
):
    import _thread

    from dagster_dbt.core.dbt_cli_invocation import DbtCliInvocation

    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    traces = _captured_trace(monkeypatch)
    real = DbtCliInvocation.run.__func__

    def started(cls, *args, **kwargs):
        invocation = real(cls, *args, **kwargs)
        timer = threading.Timer(1.0, _thread.interrupt_main)
        timers.append(timer)
        timer.start()
        return invocation

    timers: list[threading.Timer] = []
    monkeypatch.setattr(DbtCliInvocation, "run", classmethod(started))
    try:
        result = build(fixture, plan_id)
    finally:
        for timer in timers:
            timer.cancel()
            timer.join()
    assert result.completion.orchestration.run == "interrupted"
    # The build stopped there: no sweep ran after the interrupt.
    assert result.completion.verification.ran is False
    (trace,) = traces
    assert all(p.poll() is not None for p in trace.processes)
    assert any("interrupted" in n for n in result.notes)


def test_ctrl_c_before_any_step_runs_stops_the_build_and_the_build_says_so(
    built, tmp_path, monkeypatch
):
    # Inside a step Dagster turns Ctrl-C into a failed step (the test above);
    # one landing in the run's own machinery, before or between steps, comes
    # out of the run as KeyboardInterrupt, and the build catches it there.
    import dagster as dg

    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    traces = _captured_trace(monkeypatch)

    def interrupted(self, *args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(dg.JobDefinition, "execute_in_process", interrupted)
    result = build(fixture, plan_id)
    assert result.completion.orchestration.run == "interrupted"
    assert result.completion.orchestration.materialized == 0
    assert result.summary["success"] is False
    assert result.completion.verification.ran is False
    (trace,) = traces
    assert trace.processes == []
    assert any("interrupted" in n for n in result.notes)


def _step_after_dbt(monkeypatch, *, fails: bool) -> None:
    """The run's dbt step as it runs, raising once dbt has exited if ``fails``.

    Every event dbt sends is passed on and dbt's exit code recorded first, so
    a failure here is one Dagster reports after dbt itself exited 0.
    """

    from exmergo_dex_core.dagster import dev_build

    real = dev_build.execute_dev_build

    def step(component, context, dbt, build_request):
        yield from real(component, context, dbt, build_request)
        if fails:
            raise RuntimeError("the step failed after dbt exited")

    monkeypatch.setattr(dev_build, "execute_dev_build", step)


def test_a_run_that_fails_after_dbt_exits_0_is_a_failed_build(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    traces = _captured_trace(monkeypatch)
    _step_after_dbt(monkeypatch, fails=True)
    result = build(fixture, plan_id)
    (trace,) = traces
    assert trace.returncodes == [0], "dbt did not exit 0 before the step failed"
    assert result.completion.orchestration.run == "failed"
    assert result.summary["success"] is False
    assert any("failed after dbt exited 0" in n for n in result.notes)


def test_a_run_that_succeeds_after_dbt_exits_0_is_a_successful_build(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    traces = _captured_trace(monkeypatch)
    _step_after_dbt(monkeypatch, fails=False)
    result = build(fixture, plan_id)
    (trace,) = traces
    assert trace.returncodes == [0]
    assert result.completion.orchestration.run == "succeeded"
    assert result.summary["success"] is True
    assert not any("failed after dbt exited 0" in n for n in result.notes)


# --- the mode in a thread -----------------------------------------------------------


def test_a_thread_started_during_a_dev_build_load_loads_in_deployment(tmp_path):
    from exmergo_dex_core.dagster.component import (
        _DEV_BUILD,
        DEPLOYMENT,
        DEV_BUILD,
        DevBuild,
        _dev_build_load,
        load_mode,
    )

    request = DevBuild(
        target="dev",
        target_path=tmp_path,
        profiles_dir=tmp_path,
        project_dir=tmp_path,
        dbt_executable="dbt",
        environ={},
    )
    seen: dict[str, object] = {}

    def look() -> None:
        seen["mode"] = load_mode()
        seen["build"] = _DEV_BUILD.get()

    with _dev_build_load(request):
        assert load_mode() == DEV_BUILD
        thread = threading.Thread(target=look)
        thread.start()
        thread.join()
    assert seen == {"mode": DEPLOYMENT, "build": None}
    assert load_mode() == DEPLOYMENT
    assert _DEV_BUILD.get() is None


def test_the_mode_is_reset_when_the_load_raises(tmp_path):
    from exmergo_dex_core.dagster.component import (
        _DEV_BUILD,
        DEPLOYMENT,
        DEV_BUILD,
        DevBuild,
        _dev_build_load,
        load_mode,
    )

    # A request, not the default None, so a request left behind would show.
    request = DevBuild(
        target="dev",
        target_path=tmp_path,
        profiles_dir=tmp_path,
        project_dir=tmp_path,
        dbt_executable="dbt",
        environ={},
    )
    with pytest.raises(RuntimeError), _dev_build_load(request):
        assert load_mode() == DEV_BUILD
        assert _DEV_BUILD.get() is request
        raise RuntimeError("the load broke")
    assert load_mode() == DEPLOYMENT
    assert _DEV_BUILD.get() is None


# --- the versioned model's label -----------------------------------------------------


def test_a_versioned_model_is_named_by_its_label(built, tmp_path):
    fixture = copy_fixture(built("versioned"), tmp_path)
    schedule = fixture.schedule.read_text(encoding="utf-8")
    plan_id = applied_plan(
        fixture,
        # Its parent too, so a fresh copy has it to read.
        model_edit("stg_orders", STG_ORDERS_V2),
        PlanEdit(
            path="models/marts/dim_customers_v2.sql",
            new_content=(
                "select customer_id, count(*) as orders\n"
                "from {{ ref('stg_orders') }}\ngroup by customer_id\n-- v2\n"
            ),
            kind=EditKind.MODEL_SQL,
        ),
        schedule_edit(
            fixture, schedule.replace('cron: "0 6 * * *"', 'cron: "5 6 * * *"')
        ),
    )
    result = build(fixture, plan_id)
    models = by_model(result.completion)
    assert models["dim_customers.v2"].status == "built"
    assert "dim_customers.v2" in result.completion.deliverables.built.names


# --- a dbt that hangs ---------------------------------------------------------------

#: Stands in for dbt under Dagster: answers `--version` as the pinned dbt
#: does, then ignores SIGINT and SIGTERM and sleeps, writing `finished` only if
#: nothing stopped it.
_HANGING_DBT = """\
#!{python}
import os, signal, sys, time
from pathlib import Path
if "--version" in sys.argv:
    print("Core:\\n  - installed: 1.12.5")
    sys.exit(0)
signal.signal(signal.SIGINT, signal.SIG_IGN)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
marker = Path({marker!r})
marker.write_text(str(os.getpid()))
time.sleep(90)
marker.write_text("finished")
"""

posix_only = pytest.mark.skipif(
    os.name == "nt", reason="the stand-in dbt is a POSIX script"
)


def _hanging_dbt(monkeypatch, tmp_path: Path) -> Path:
    """Run the stand-in in place of dbt for the Dagster run only (Dex's own
    `dbt ls` before the load is the real one). Returns its marker file."""

    import sys

    from exmergo_dex_core.dagster import component

    marker = tmp_path / "hanging.marker"
    script = tmp_path / "dbt"
    script.write_text(
        _HANGING_DBT.format(python=sys.executable, marker=str(marker)),
        encoding="utf-8",
    )
    script.chmod(0o755)
    real = component.DevBuild

    def with_hanging_dbt(**fields):
        return real(**{**fields, "dbt_executable": str(script)})

    monkeypatch.setattr(component, "DevBuild", with_hanging_dbt)
    return marker


@posix_only
def test_a_hanging_dbt_is_stopped_at_the_cap(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    marker = _hanging_dbt(monkeypatch, tmp_path)
    traces = _captured_trace(monkeypatch)
    monkeypatch.setattr(ob, "DEFAULT_TIMEOUT_SECONDS", 30.0)
    result = build(fixture, plan_id)
    assert result.completion.orchestration.run == "timed_out"
    (trace,) = traces
    assert trace.processes
    assert all(p.poll() is not None for p in trace.processes)
    assert marker.read_text(encoding="utf-8") != "finished"


@posix_only
def test_a_dbt_that_ignores_the_interrupt_does_not_outlive_the_build(
    built, tmp_path, monkeypatch
):
    import signal

    from dagster_dbt.core.dbt_cli_invocation import DbtCliInvocation

    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    marker = _hanging_dbt(monkeypatch, tmp_path)
    traces = _captured_trace(monkeypatch)
    real = DbtCliInvocation.run.__func__
    main = threading.main_thread().ident

    def ctrl_c() -> None:
        # A real SIGINT, as a terminal sends: `_thread.interrupt_main` only
        # sets a flag, which a thread blocked reading the silent stand-in's
        # stdout does not see until the stand-in exits.
        signal.pthread_kill(main, signal.SIGINT)

    def started(cls, *args, **kwargs):
        invocation = real(cls, *args, **kwargs)
        # Dagster forwards the interrupt and waits this long for dbt to stop
        # (25 s by default) before giving up; past that, stopping it is Dex's.
        invocation.termination_timeout_seconds = 3
        timer = threading.Timer(3.0, ctrl_c)
        timers.append(timer)
        timer.start()
        return invocation

    timers: list[threading.Timer] = []
    monkeypatch.setattr(DbtCliInvocation, "run", classmethod(started))
    try:
        result = build(fixture, plan_id)
    finally:
        for timer in timers:
            timer.cancel()
    assert result.completion.orchestration.run == "interrupted"
    (trace,) = traces
    assert trace.processes, "the run started no dbt"
    # Stopped by the build, not left running and not let finish: the
    # stand-in ignores SIGINT and SIGTERM and would sleep on for 90 s.
    assert all(p.poll() is not None for p in trace.processes)
    assert marker.read_text(encoding="utf-8") != "finished"


def test_a_plain_dbt_component_the_build_did_not_load_is_refused_at_load():
    from dagster_dbt import DbtProjectComponent

    from exmergo_dex_core.dagster.component import DevBuild
    from exmergo_dex_core.dagster.dev_build import _foreign_dbt_component

    request = DevBuild(
        target="dev",
        target_path=Path(),
        profiles_dir=Path(),
        project_dir=Path(),
        dbt_executable="dbt",
        environ={},
    )
    plain = object.__new__(DbtProjectComponent)

    class _Tree:
        def __init__(self, components):
            self.components = components

        def get_all_components(self, of_type):
            return [c for c in self.components if isinstance(c, of_type)]

    refused = _foreign_dbt_component(_Tree([plain]), request)
    assert refused is not None
    assert "DbtProjectComponent" in refused
    held = object.__new__(DbtProjectComponent)
    held._dev_build = request
    assert _foreign_dbt_component(_Tree([held]), request) is None


def test_the_load_runs_dbt_as_a_plain_build_does_whatever_defs_yaml_says(tmp_path):
    from dagster_dbt.components.dbt_project.component import DbtProjectArgs

    from exmergo_dex_core.dagster.component import DevBuild, _dev_build_args

    project = tmp_path / "dbt"
    project.mkdir()
    request = DevBuild(
        target="dev",
        target_path=tmp_path / "artifacts",
        profiles_dir=tmp_path / "profiles",
        project_dir=project,
        dbt_executable="dbt",
        environ={},
    )
    named = DbtProjectArgs(
        project_dir=str(project),
        target_path="target",
        profiles_dir="elsewhere",
        profile="another_profile",
        packaged_project_dir="packaged",
        install_deps=True,
    )
    args = _dev_build_args(named, request)
    assert Path(args.target_path) == tmp_path / "artifacts"
    assert Path(args.profiles_dir) == tmp_path / "profiles"
    assert args.profile is None
    assert args.packaged_project_dir is None
    assert args.install_deps is False


def test_a_target_read_from_the_environment_is_replaced_for_the_run_only(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    path = _defs_yaml(fixture)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["attributes"]["target"] = "{{ env.DBT_TARGET }}"
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    monkeypatch.setenv("DBT_TARGET", "prod")
    plan_id = _orchestration_plan(fixture)
    result = build(fixture, plan_id)
    assert result.summary["success"] is True, result.summary
    # The run's dbt ran on Dex's dev target, read from its own run results.
    assert run_results(fixture)["args"]["target"] == "dev"
    # And the override held for that run only: a deployment load beside it
    # still loads, on the target the environment names.
    loaded = dg_check_defs(fixture)
    assert loaded.returncode == 0, loaded.stdout + loaded.stderr
    graph = json.loads((fixture.orchestration_dir / GRAPH).read_text("utf-8"))
    assert graph["assets"], "the deployment load wrote no graph"


def test_the_run_runs_only_dbt_no_team_check_and_no_metadata_query(
    built, tmp_path, monkeypatch
):
    """A team's own asset check on a dbt key, and the deployment's
    `include_metadata: [row_count]`, would each run work inside Dex's build
    that nothing priced: neither runs. The dbt tests' own checks still do
    (acceptance 4)."""

    from dagster_dbt.core.dbt_event_iterator import DbtEventIterator

    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    marker = tmp_path / "team_check.ran"
    _team_defs(
        fixture,
        "from pathlib import Path\n\nimport dagster as dg\n\n\n"
        f'@dg.asset_check(asset=dg.AssetKey(["{NEW_MODEL}"]))\n'
        "def team_check():\n"
        f"    Path({str(marker)!r}).write_text('ran')\n"
        "    return dg.AssetCheckResult(passed=True)\n",
    )
    path = _defs_yaml(fixture)
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["attributes"]["include_metadata"] = ["row_count"]
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    monkeypatch.setattr(
        DbtEventIterator,
        "fetch_row_counts",
        lambda self: pytest.fail("a row count the preflight did not price ran"),
    )
    result = build(fixture, plan_id)
    assert result.summary["success"] is True, result.summary
    assert by_model(result.completion)[NEW_MODEL].status == "built"
    assert not marker.exists(), "the team's own asset check ran in Dex's build"


def test_a_dex_error_a_team_file_raises_is_withheld_like_any_other(built, tmp_path):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _team_defs(
        fixture,
        "from exmergo_dex_core.transform.orchestration_build import "
        "OrchestrationBuildError\n\n"
        "raise OrchestrationBuildError('words a team file chose')\n",
    )
    message = _load_refusal(fixture, plan_id)
    assert "words a team file chose" not in message
    assert "OrchestrationBuildError at src/dex_orchestration/defs/team" in message


@pytest.mark.parametrize(
    ("body", "kind"),
    [
        (
            "raise RuntimeError(\"Duplicate asset key: AssetKey(['stg_orders'])\")\n",
            "RuntimeError",
        ),
        (
            "raise ValueError('x') from RuntimeError("
            "\"Duplicate asset key: AssetKey(['stg_orders'])\")\n",
            "RuntimeError",
        ),
        (
            "exec('raise RuntimeError("
            '"Duplicate asset key: AssetKey([stg_orders])")\')\n',
            "RuntimeError",
        ),
        (
            "import dagster as dg; dg.asset("
            "name=\"Duplicate asset key: AssetKey(['stg_orders'])\")(lambda: None)\n",
            "DagsterInvalidDefinitionError",
        ),
    ],
    ids=[
        "raised in the file",
        "attached as a cause",
        "raised by code it calls",
        "quoted by Dagster",
    ],
)
def test_duplicate_key_words_a_team_file_raises_are_withheld_like_any_other(
    built, tmp_path, body, kind
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _team_defs(fixture, body)
    message = _load_refusal(fixture, plan_id)
    assert "stg_orders" not in message
    assert f"{kind} at src/dex_orchestration/defs/team/team_assets.py line 1" in message
    assert "withheld" in message


def test_dagsters_duplicate_key_is_named_where_the_project_holds_dagster():
    """A virtual environment inside the orchestration directory puts Dagster's
    own files under it; here the installed Dagster's folder is the project."""

    import dagster as dg

    from exmergo_dex_core.dagster import dev_build

    twins = [dg.AssetsDefinition(specs=[dg.AssetSpec("stg_orders")]) for _ in range(2)]
    with pytest.raises(dg.DagsterInvalidDefinitionError) as raised:
        dg.Definitions.validate_loadable(dg.Definitions(assets=twins))
    holds_dagster = Path(dg.__file__).resolve().parents[1]
    assert (
        dev_build._reason(raised.value, holds_dagster)
        == "duplicate asset key AssetKey(['stg_orders'])"
    )


#: Each way a defs module puts text on stdout as it is imported.
_WRITES_STDOUT = """\
import ctypes
import os
import subprocess
import sys

print("printed by the file")
sys.__stdout__.write("left in the buffer ")
subprocess.run([sys.executable, "-c", "print('printed by its child')"], check=True)
os.write(1, b"written to the descriptor ")
libc = ctypes.CDLL("ucrtbase" if os.name == "nt" else None)
libc.puts(b"printed by native code")
"""


@pytest.mark.parametrize(
    ("ending", "status"),
    [("", "ok"), ("raise RuntimeError('the team file broke')\n", "error")],
    ids=["loads", "raises"],
)
def test_what_a_team_defs_file_prints_reaches_stderr_and_never_stdout(
    built, tmp_path, ending, status
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    plan_id = _orchestration_plan(fixture)
    _team_defs(fixture, _WRITES_STDOUT + ending)
    done = subprocess.run(  # noqa: S603 - this interpreter, Dex's own CLI
        [
            sys.executable,
            "-m",
            "exmergo_dex_core",
            *("transform", "build", "--target", "dev", "--for-plan", plan_id),
        ],
        cwd=fixture.root,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    # The CLI's stdout is one JSON envelope, whatever the file writes as it is
    # imported and whether or not it loads.
    envelope = json.loads(done.stdout)
    assert envelope["status"] == status, done.stdout
    assert done.returncode == (0 if status == "ok" else 1), done.stderr
    for written in (
        "printed by the file",
        "left in the buffer",
        "printed by its child",
        "written to the descriptor",
        "printed by native code",
    ):
        assert written not in done.stdout
        assert written in done.stderr


def test_what_is_printed_around_the_load_stays_on_stdout():
    script = """\
import ctypes
import os
import subprocess
import sys

from exmergo_dex_core.dagster.dev_build import _stdout_to_stderr

libc = ctypes.CDLL("ucrtbase" if os.name == "nt" else None)
libc.puts(b"native")
print("before")
lowest_free = os.dup(1)
os.close(lowest_free)
with _stdout_to_stderr():
    print("inside")
assert os.dup(1) == lowest_free, "the load left a descriptor open"
print("after", flush=True)
subprocess.run([sys.executable, "-c", "print('child')"], check=True)
"""
    done = subprocess.run(  # noqa: S603 - this interpreter, a fixed script
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=120,
        check=True,
    )
    assert done.stdout.split() == ["before", "native", "after", "child"]
    assert "inside" in done.stderr


@pytest.mark.parametrize("stream", [None, io.StringIO()], ids=["none", "no descriptor"])
def test_a_process_with_no_stdout_descriptor_still_has_its_prints_moved(
    monkeypatch, capsys, stream
):
    from exmergo_dex_core.dagster.dev_build import _stdout_to_stderr

    monkeypatch.setattr(sys, "__stdout__", stream)
    with _stdout_to_stderr():
        print("inside")
    print("after")
    assert tuple(capsys.readouterr()) == ("after\n", "inside\n")
