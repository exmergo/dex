"""The parts of a build through Dagster that need no Dagster (#1726).

Which plans take the Dagster path, which models a plan selects, the refusals
that come before anything is built, the ``orchestration`` record
``data.completion`` carries, and that record held to the completion block's
byte budget. The runs themselves, with real Dagster and dbt, are in
``tests/orchestration/test_build_through_dagster.py`` and its ``_inputs``
sibling.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.edits import EditOp, content_hash
from exmergo_dex_core.node_ids import manifest_node_label
from exmergo_dex_core.transform import orchestration_build as ob
from exmergo_dex_core.transform.completion import (
    COMPLETION_BUDGET_BYTES,
    summarize_completion,
)
from exmergo_dex_core.transform.evidence import (
    BuildEvidence,
    BuildNode,
    BuildSelection,
    recompute_outcome,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

SCHEDULE = "orchestration/dex_schedule.yml"
BEFORE = """\
version: 1
entries:
  - model: stg_orders
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: stg_items
    trigger: downstream
"""
CHANGED = BEFORE.replace('cron: "0 5 * * *"', 'cron: "15 5 * * *"')
ADDED = BEFORE + "  - model: stg_refunds\n    trigger: downstream\n"


def _config(vendor: str | None = "dagster") -> DexConfig:
    orchestration = {"vendor": vendor} if vendor else {}
    return DexConfig.model_validate(
        {"connector": "duckdb", "orchestration": orchestration}
    )


def _schedule(text: str, before: str | None = BEFORE) -> PlanEdit:
    return PlanEdit(
        path=SCHEDULE,
        new_content=text,
        kind=EditKind.ORCHESTRATION_YML,
        old_content_hash=None if before is None else content_hash(before),
    )


def _model(name: str) -> PlanEdit:
    return PlanEdit(
        path=f"models/{name}.sql", new_content="select 1\n", kind=EditKind.MODEL_SQL
    )


# --- which plans take the path -----------------------------------------------------


def test_a_plan_writing_an_orchestration_file_takes_the_dagster_path():
    assert ob.takes_dagster_path(_config(), [_model("a"), _schedule(CHANGED)])


@pytest.mark.parametrize(
    ("config", "edits"),
    [
        (_config(), [_model("a")]),
        (_config(None), [_model("a"), _schedule(CHANGED)]),
        (_config("airflow"), [_model("a"), _schedule(CHANGED)]),
        (_config(), []),
        (_config(), None),
    ],
    ids=[
        "no-orchestration-edit",
        "orchestration-off",
        "airflow",
        "no-edits",
        "no-plan",
    ],
)
def test_every_other_build_runs_as_it_always_has(config, edits):
    assert not ob.takes_dagster_path(config, edits)


# --- which entries the plan adds or changes ----------------------------------------


def test_a_changed_entry_selects_its_model_and_an_unchanged_one_does_not():
    models, notes = ob.schedule_changes([_schedule(CHANGED)], {SCHEDULE: BEFORE}, None)
    assert models == ["stg_orders"]
    assert notes == []


def test_an_added_entry_selects_its_model():
    models, _ = ob.schedule_changes([_schedule(ADDED)], {SCHEDULE: BEFORE}, None)
    assert models == ["stg_refunds"]


def test_a_plan_creating_the_schedule_adds_every_entry():
    models, _ = ob.schedule_changes([_schedule(BEFORE, before=None)], None, None)
    assert models == ["stg_orders", "stg_items"]


def test_an_unapplied_plan_reads_the_schedule_on_disk(tmp_path):
    (tmp_path / "orchestration").mkdir()
    (tmp_path / SCHEDULE).write_text(BEFORE, encoding="utf-8")
    models, notes = ob.schedule_changes([_schedule(ADDED)], None, tmp_path)
    assert models == ["stg_refunds"]
    assert notes == []


def test_a_file_that_does_not_hash_to_the_preimage_is_not_read_as_it(tmp_path):
    (tmp_path / "orchestration").mkdir()
    (tmp_path / SCHEDULE).write_text(ADDED, encoding="utf-8")
    models, notes = ob.schedule_changes([_schedule(ADDED)], None, tmp_path)
    # Neither the disk nor git holds the schedule before the plan: every
    # entry counts, and the build says so.
    assert models == ["stg_orders", "stg_items", "stg_refunds"]
    assert "could not be read" in notes[0]


def test_the_head_blob_is_read_when_it_hashes_to_the_preimage(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)  # noqa: S603, S607
    (tmp_path / "orchestration").mkdir()
    (tmp_path / SCHEDULE).write_bytes(BEFORE.encode())
    for argv in (
        ["add", SCHEDULE],
        ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "s"],
    ):
        subprocess.run(["git", "-C", str(tmp_path), *argv], check=True)  # noqa: S603, S607
    (tmp_path / SCHEDULE).write_text(CHANGED, encoding="utf-8")  # applied
    models, notes = ob.schedule_changes([_schedule(CHANGED)], None, tmp_path)
    assert models == ["stg_orders"]
    assert notes == []


def test_a_deleted_schedule_selects_nothing():
    deleted = PlanEdit(path=SCHEDULE, op=EditOp.DELETE, kind=EditKind.ORCHESTRATION_YML)
    assert ob.schedule_changes([deleted], None, None) == ([], [])


def test_apply_records_the_schedule_as_it_read_before_the_write(tmp_path):
    (tmp_path / "orchestration").mkdir()
    (tmp_path / SCHEDULE).write_text(BEFORE, encoding="utf-8")
    recorded = ob.schedule_preimages([_schedule(CHANGED), _model("a")], tmp_path)
    assert recorded == {SCHEDULE: BEFORE}


# --- refused before anything is built ----------------------------------------------


def _dg_project(root: Path, component: str | None) -> Path:
    location = root / "orchestration"
    defs = location / "src" / "pkg" / "defs" / "analytics"
    defs.mkdir(parents=True)
    (location / "pyproject.toml").write_text(
        '[tool.dg]\ndirectory_type = "project"\n', encoding="utf-8"
    )
    if component is not None:
        (defs / "defs.yaml").write_text(f"type: {component}\n", encoding="utf-8")
    return location


def test_the_dex_component_is_accepted(tmp_path):
    location = _dg_project(tmp_path, ob._DEX_COMPONENT)
    ob._check_location(location, "orchestration")


@pytest.mark.parametrize(
    ("component", "words"),
    [
        ("dagster_dbt.DbtProjectComponent", "has no dev_build mode"),
        (None, "holds no exmergo_dex_core.dagster.DexDbtProjectComponent"),
    ],
    ids=["plain-component", "no-component"],
)
def test_a_location_that_is_not_the_dex_components_is_refused(
    tmp_path, component, words
):
    location = _dg_project(tmp_path, component)
    with pytest.raises(ob.OrchestrationBuildError, match=words):
        ob._check_location(location, "orchestration")


def test_an_ejected_location_is_refused_naming_why(tmp_path):
    from exmergo_dex_core.transform.orchestration_eject import MARKER_FILE

    location = _dg_project(tmp_path, ob._DEX_COMPONENT)
    (location / MARKER_FILE).write_text("version: 1\n", encoding="utf-8")
    with pytest.raises(ob.OrchestrationBuildError, match="ejected"):
        ob._check_location(location, "orchestration")


def test_a_folder_that_is_no_dagster_project_is_refused(tmp_path):
    with pytest.raises(ob.OrchestrationBuildError, match="no Dagster project"):
        ob._check_location(tmp_path, "orchestration")


class _Store:
    def __init__(self, edits):
        self.plan = SimpleNamespace(edits=edits, baseline_sources=None)

    def load_plan(self, plan_id):
        return self.plan


def _engine(edits, config=None, root: Path | None = None):
    store = _Store(edits)
    return SimpleNamespace(
        config=config or _config(),
        require_full_store=lambda why: store,
        require_repo_root=lambda why: str(root),
        project_dir=lambda: str(root),
    )


def test_a_prod_target_is_refused_before_the_dagster_check(monkeypatch):
    from exmergo_dex_core.transform.build import ProdTargetRefusedError

    monkeypatch.setattr(
        "exmergo_dex_core.dagster_dependency.missing_distributions",
        lambda: pytest.fail("the Dagster check ran before the target guard"),
    )
    engine = _engine([_schedule(CHANGED)])
    with pytest.raises(ProdTargetRefusedError):
        ob.prepare(
            engine, target="prod", for_plan="p", for_plan_document=None, cold_deps=False
        )


def test_cold_deps_is_refused_before_the_dagster_check(monkeypatch):
    monkeypatch.setattr(
        "exmergo_dex_core.dagster_dependency.missing_distributions",
        lambda: pytest.fail("the Dagster check ran before the flag's refusal"),
    )
    engine = _engine([_schedule(CHANGED)])
    with pytest.raises(ob.OrchestrationBuildError, match="--cold-deps"):
        ob.prepare(
            engine, target="dev", for_plan="p", for_plan_document=None, cold_deps=True
        )


def test_a_plain_plan_is_no_build_through_dagster():
    engine = _engine([_model("a")])
    assert (
        ob.prepare(
            engine, target="dev", for_plan="p", for_plan_document=None, cold_deps=False
        )
        is None
    )


# --- the selection's pieces ----------------------------------------------------------


def test_dbt_ls_output_is_read_as_unique_ids():
    printed = [
        {"info": {"name": "PrintEvent"}, "data": {"msg": json.dumps({"unique_id": u})}}
        for u in ("model.p.a", "model.p.b")
    ]
    noise = {"info": {"name": "MainReportVersion"}, "data": {"msg": "1.12"}}
    stdout = "\n".join(json.dumps(e) for e in [noise, *printed]) + "\nnot json\n"
    assert ob._listed(stdout) == {"model.p.a", "model.p.b"}


def test_a_versioned_model_is_found_by_its_label_and_its_bare_name():
    manifest = {
        "nodes": {
            "model.p.dim.v1": {
                "resource_type": "model",
                "name": "dim",
                "version": 1,
                "latest_version": 2,
            },
            "model.p.dim.v2": {
                "resource_type": "model",
                "name": "dim",
                "version": 2,
                "latest_version": 2,
            },
            "test.p.t.abc": {"resource_type": "test", "name": "t"},
        }
    }
    found = ob._by_label(manifest)
    assert found["dim.v1"] == "model.p.dim.v1"
    assert found["dim.v2"] == "model.p.dim.v2"
    assert found["dim"] == "model.p.dim.v2"
    assert "t" not in found


# --- the record ----------------------------------------------------------------------


def _run(**fields):
    defaults = {
        "run_id": "r",
        "success": True,
        "materialized": (),
        "checks": (),
        "not_assets": (),
        "modes": ("dev_build",),
        "run_mode": "dev_build",
        "interrupted": False,
        "timed_out": False,
    }
    return SimpleNamespace(**{**defaults, **fields})


def _check(asset, test, *, passed, blocking=True):
    return SimpleNamespace(
        asset=asset,
        unique_id=test,
        test=test.split(".")[-2],
        passed=passed,
        blocking=blocking,
    )


def _orchestrated(selected, run, labels=None):
    built = ob.OrchestratedBuild(
        orchestration_dir=Path("o"),
        orchestration_path="o",
        project_dir=Path("p"),
        edited=[],
        scheduled=[],
    )
    built.selected = list(selected)
    built.labels = labels or {}
    built.run = run
    return built


def _nodes(**statuses):
    return SimpleNamespace(
        nodes=[
            SimpleNamespace(unique_id=u, status=s, name=manifest_node_label(u))
            for u, s in statuses.items()
        ]
    )


def test_each_selected_model_is_read_from_dagster_and_dbt_together():
    parent, child, broken, quiet = (
        "model.p.parent",
        "model.p.child",
        "model.p.broken",
        "model.p.quiet",
    )
    test = "test.p.unique_parent_id.abc"
    run = _run(
        success=False,
        materialized=(parent,),
        checks=(_check(parent, test, passed=False),),
    )
    record = ob.completion_input(
        _orchestrated(
            [parent, child, broken, quiet],
            run,
            labels={u: u.split(".")[-1] for u in (parent, child, broken, quiet)},
        ),
        _nodes(**{parent: "success", child: "skipped", broken: "error", test: "fail"}),
    )
    statuses = {m["model"]: m["status"] for m in record["models"]}
    assert statuses == {
        "parent": "built",
        "child": "skipped",
        "broken": "failed",
        "quiet": "not_run",
    }
    (built,) = (m for m in record["models"] if m["model"] == "parent")
    assert built["blocking_failed"] == ["unique_parent_id"]
    assert record["run"] == "failed"
    assert record["agrees"] is True


@pytest.mark.parametrize(
    ("materialized", "status"),
    [((), "success"), (("model.p.a",), "error")],
    ids=["dbt-built-no-materialization", "materialized-dbt-failed"],
)
def test_dagster_and_dbt_disagreeing_about_a_model_is_said(materialized, status):
    record = ob.completion_input(
        _orchestrated(["model.p.a"], _run(materialized=materialized)),
        _nodes(**{"model.p.a": status}),
    )
    assert record["models"][0]["status"] == "disagrees"
    assert record["agrees"] is False


def test_a_materialization_the_selection_did_not_ask_for_is_a_disagreement():
    record = ob.completion_input(
        _orchestrated([], _run(materialized=("model.p.extra",))),
        _nodes(**{"model.p.extra": "success"}),
    )
    assert record["models"] == [
        {
            "model": "extra",
            "status": "disagrees",
            "checks_passed": 0,
            "blocking_failed": [],
        }
    ]


def test_a_materialization_not_stamped_dev_build_is_not_counted_built():
    record = ob.completion_input(
        _orchestrated(
            ["model.p.a"], _run(materialized=("model.p.a",), modes=("unstamped",))
        ),
        _nodes(**{"model.p.a": "success"}),
    )
    assert record["mode"] == "mixed"
    assert record["models"][0]["status"] == "disagrees"
    assert record["agrees"] is False


def test_an_ephemeral_model_is_no_asset():
    record = ob.completion_input(
        _orchestrated(["model.p.eph"], _run(not_assets=("model.p.eph",))), _nodes()
    )
    assert record["models"][0]["status"] == "not_an_asset"


@pytest.mark.parametrize(
    ("flags", "state"),
    [({"interrupted": True}, "interrupted"), ({"timed_out": True}, "timed_out")],
)
def test_an_interrupted_or_stopped_run_says_so(flags, state):
    record = ob.completion_input(
        _orchestrated([], _run(success=False, **flags)), _nodes()
    )
    assert record["run"] == state


def test_a_versioned_and_a_package_model_are_named_as_the_rest_of_the_block():
    versioned, package = "model.p.dim.v2", "model.pkg.pkg_model"
    record = ob.completion_input(
        _orchestrated(
            [versioned, package],
            _run(materialized=(versioned, package)),
            labels={versioned: "dim.v2", package: "pkg_model"},
        ),
        _nodes(**{versioned: "success", package: "success"}),
    )
    assert {m["model"] for m in record["models"]} == {"dim.v2", "pkg_model"}


def test_the_record_carries_codes_counts_and_manifest_names_only():
    record = ob.completion_input(
        _orchestrated(["model.p.a"], _run(materialized=("model.p.a",))),
        _nodes(**{"model.p.a": "success"}),
    )
    allowed = {"mode", "run", "selected", "materialized", "agrees", "models"}
    assert set(record) == allowed
    for model in record["models"]:
        assert set(model) == {"model", "status", "checks_passed", "blocking_failed"}


# --- the record in data.completion -------------------------------------------------


def _evidence(statuses: dict[str, str]) -> BuildEvidence:
    nodes = [
        BuildNode(unique_id=u, name=u.split(".")[-1], status=s, resource_type="model")
        for u, s in statuses.items()
    ]
    draft = BuildEvidence.model_construct(
        invocation={"invocation_id": "inv"},
        nodes=nodes,
        selection=BuildSelection(matched=[n.name for n in nodes], empty=not nodes),
        coverage=None,
        plan_drift=[],
        stale_artifacts=False,
    )
    return BuildEvidence(
        outcome=recompute_outcome(draft),
        invocation=draft.invocation,
        nodes=nodes,
        selection=draft.selection,
    )


def test_many_models_keep_the_block_within_its_budget_with_every_count():
    names = [
        f"model.analytics.a_rather_long_model_name_number_{i:03d}" for i in range(400)
    ]
    statuses = {
        u: ("skipped" if i % 7 == 0 else "success") for i, u in enumerate(names)
    }
    run = _run(materialized=tuple(u for u, s in statuses.items() if s == "success"))
    record = ob.completion_input(_orchestrated(names, run), _nodes(**statuses))
    completion = summarize_completion(_evidence(statuses), None, orchestration=record)
    assert completion.size() <= COMPLETION_BUDGET_BYTES
    orchestration = completion.orchestration
    assert orchestration.selected == 400
    assert sum(orchestration.counts.values()) == 400
    assert orchestration.counts["skipped"] == len(
        [s for s in statuses.values() if s == "skipped"]
    )
    assert completion.elided["orchestration.models"] == 400 - len(orchestration.models)
    # Five named, as every list of the block names five before it is cut.
    assert len(orchestration.models) == 5
    # What is not done is what stays named.
    assert all(m.status == "skipped" for m in orchestration.models)


def test_a_disagreement_makes_the_build_unverified():
    record = ob.completion_input(
        _orchestrated(["model.p.a"], _run(materialized=())),
        _nodes(**{"model.p.a": "success"}),
    )
    completion = summarize_completion(
        _evidence({"model.p.a": "success"}), None, orchestration=record
    )
    assert completion.outcome == "built_unverified"
    assert [(u.model, u.reason) for u in completion.unverified] == [
        ("a", "orchestration_disagrees")
    ]


def test_a_build_through_dagster_says_it_ran_in_dev_build():
    record = ob.completion_input(
        _orchestrated(["model.p.a"], _run(materialized=("model.p.a",))),
        _nodes(**{"model.p.a": "success"}),
    )
    completion = summarize_completion(
        _evidence({"model.p.a": "success"}), None, orchestration=record
    )
    assert completion.data()["orchestration"]["mode"] == "dev_build"


def test_every_other_build_carries_no_orchestration_key():
    completion = summarize_completion(_evidence({"model.p.a": "success"}), None)
    assert "orchestration" not in completion.data()


# --- the price -----------------------------------------------------------------------

_OVER_CEILING = """\
import json, sys
from pathlib import Path
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.transform import orchestration_build as ob
from exmergo_dex_core.transform.build import build

project = Path(sys.argv[1])
paradigm = Paradigm(sys.argv[2])
estimate = float(sys.argv[3])
orchestrated = ob.OrchestratedBuild(
    orchestration_dir=project, orchestration_path="o", project_dir=project,
    edited=["a"], scheduled=[],
)
runner = orchestrated.runner(
    connector="bigquery", paradigm=paradigm, ceiling=1e9, cwd=project
)
try:
    build(
        project, target="dev", paradigm=paradigm, connector="bigquery",
        estimate=estimate, ceiling=1e9, confirmed=True, runner=runner,
    )
    outcome = "ran"
except Exception as error:
    outcome = type(error).__name__ + ": " + str(error)
print(json.dumps({
    "outcome": outcome,
    "dagster": sorted(m for m in sys.modules if m.split(".")[0].startswith("dagster")),
}))
"""


def test_over_the_ceiling_a_billed_build_is_refused_before_dagster_is_imported(
    tmp_path,
):
    import sys

    (tmp_path / "dbt_project.yml").write_text(
        "name: p\nversion: '1'\nprofile: p\n", encoding="utf-8"
    )
    script = tmp_path / "over_ceiling.py"
    script.write_text(_OVER_CEILING, encoding="utf-8")
    done = subprocess.run(  # noqa: S603 - this interpreter, a script it wrote
        [sys.executable, str(script), str(tmp_path), "bytes_scanned", "5e12"],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    found = json.loads(done.stdout.strip().splitlines()[-1])
    assert found["outcome"].startswith("OverCeilingError"), found
    # The ceiling and the connector's paradigm, where the refusal names them.
    assert "the ceiling 1000000000.0 (bytes_scanned)" in found["outcome"]
    assert found["dagster"] == []


def test_a_model_with_many_failed_checks_stays_named_with_the_rest_counted():
    model = "model.analytics.stg_order_items"
    tests = [
        f"test.analytics.a_long_and_carefully_named_failing_check_{i:03d}.h{i}"
        for i in range(200)
    ]
    run = _run(
        success=False,
        materialized=(model,),
        checks=tuple(_check(model, t, passed=False) for t in tests),
    )
    record = ob.completion_input(
        _orchestrated([model], run, labels={model: "stg_order_items"}),
        _nodes(**{model: "success", **dict.fromkeys(tests, "fail")}),
    )
    completion = summarize_completion(
        _evidence({model: "success"}), None, orchestration=record
    )
    assert completion.size() <= COMPLETION_BUDGET_BYTES
    (named,) = completion.orchestration.models
    assert named.model == "stg_order_items"
    assert 1 <= len(named.blocking_failed) < 200
    assert completion.elided["orchestration.blocking_failed"] == 200 - len(
        named.blocking_failed
    )


@pytest.mark.parametrize(
    ("run_mode", "mode"),
    [("dev_build", "dev_build"), (None, "unproven")],
    ids=["run-tag-read-back", "nothing-proves-it"],
)
def test_with_nothing_materialized_the_mode_is_the_runs_or_unproven(run_mode, mode):
    record = ob.completion_input(
        _orchestrated(
            ["model.p.a"], _run(materialized=(), modes=(), run_mode=run_mode)
        ),
        _nodes(**{"model.p.a": "error"}),
    )
    assert record["mode"] == mode


def test_a_build_that_never_ran_proves_no_mode():
    record = ob.completion_input(_orchestrated([], None), _nodes())
    assert record["mode"] == "unproven"


@pytest.mark.parametrize("status", ["skipped", "error"])
def test_a_selected_model_the_run_did_not_build_leaves_the_change_unfinished(status):
    statuses = {"model.p.a": "success", "model.p.b": status}
    record = ob.completion_input(
        _orchestrated(
            ["model.p.a", "model.p.b"],
            _run(materialized=("model.p.a",)),
            labels={"model.p.a": "a", "model.p.b": "b"},
        ),
        _nodes(**statuses),
    )
    completion = summarize_completion(
        _evidence({"model.p.a": "success"}), None, orchestration=record
    )
    assert completion.outcome == "built_unverified"
    assert [(u.model, u.reason) for u in completion.unverified] == [
        ("b", "orchestration_not_built")
    ]


def test_every_selected_model_built_leaves_nothing_unfinished():
    record = ob.completion_input(
        _orchestrated(["model.p.a"], _run(materialized=("model.p.a",))),
        _nodes(**{"model.p.a": "success"}),
    )
    completion = summarize_completion(
        _evidence({"model.p.a": "success"}), None, orchestration=record
    )
    assert completion.unverified is None
    assert completion.outcome != "built_unverified"


# --- partitions a dev build did not exercise (#1738) -------------------------------


def _partitioned_record(names):
    statuses = dict.fromkeys(names, "success")
    run = _run(materialized=tuple(names), partitions_not_exercised=tuple(names))
    return statuses, ob.completion_input(_orchestrated(names, run), _nodes(**statuses))


def test_partitions_not_exercised_name_the_models_by_label():
    statuses, record = _partitioned_record(["model.p.fct_events"])
    completion = summarize_completion(_evidence(statuses), None, orchestration=record)
    assert completion.orchestration.partitions_not_exercised == ["fct_events"]


def test_long_partitioned_names_are_cut_to_fit_a_small_budget():
    names = [
        f"model.p.{'a_very_long_partitioned_model_name_' * 5}{i}" for i in range(5)
    ]
    statuses, record = _partitioned_record(names)
    completion = summarize_completion(
        _evidence(statuses), None, orchestration=record, budget=2048
    )
    assert completion.size() <= 2048
    kept = completion.orchestration.partitions_not_exercised or []
    assert completion.elided.get("orchestration.partitions_not_exercised", 0) == (
        5 - len(kept)
    )
    # With room, all five stay named and nothing is counted as cut.
    statuses, record = _partitioned_record([f"model.p.fct_{i}" for i in range(5)])
    roomy = summarize_completion(_evidence(statuses), None, orchestration=record)
    assert len(roomy.orchestration.partitions_not_exercised) == 5
    assert "orchestration.partitions_not_exercised" not in roomy.elided


# --- what the build selects, refuses and prices (#1875) -----------------------------


def _git_with(root: Path, text: str) -> None:
    subprocess.run(["git", "init", "-q", str(root)], check=True)  # noqa: S603, S607
    (root / "orchestration").mkdir(exist_ok=True)
    (root / SCHEDULE).write_bytes(text.encode())
    for argv in (
        ["add", SCHEDULE],
        ["-c", "user.name=t", "-c", "user.email=t@t", "commit", "-qm", "s"],
    ):
        subprocess.run(["git", "-C", str(root), *argv], check=True)  # noqa: S603, S607


def test_a_recorded_schedule_not_hashing_to_the_preimage_is_not_read_as_it(tmp_path):
    # A hand edit made the plan's change before a confirmed apply overwrote it:
    # apply recorded that edit, which reads as unchanged against the plan.
    _git_with(tmp_path, BEFORE)
    (tmp_path / SCHEDULE).write_text(CHANGED, encoding="utf-8")  # applied
    models, notes = ob.schedule_changes(
        [_schedule(CHANGED)], {SCHEDULE: CHANGED}, tmp_path
    )
    assert models == ["stg_orders"]
    assert any("does not hash to the plan's preimage" in n for n in notes)


def test_a_recorded_schedule_hashing_to_the_preimage_is_read_as_it(tmp_path):
    models, notes = ob.schedule_changes(
        [_schedule(CHANGED)], {SCHEDULE: BEFORE}, tmp_path
    )
    assert models == ["stg_orders"]
    assert notes == []


def _node(unique_id: str, **fields) -> dict:
    kind, package, name = unique_id.split(".")[:3]
    node = {
        "resource_type": kind,
        "name": name,
        "fqn": [package, "marts", name],
        "original_file_path": f"models/marts/{name}.sql",
    }
    return {**node, **fields}


def _manifest(*unique_ids: str) -> dict:
    return {"nodes": {u: _node(u) for u in unique_ids}}


@pytest.mark.parametrize("select", ["stg_shipments", "tag:nightly"])
def test_a_select_is_refused_when_no_plan_model_is_in_the_manifest(select):
    with pytest.raises(ob.OrchestrationBuildError, match="none of them is in the dev"):
        ob.select_plan(
            ["fct_new"],
            {"model.p.stg_shipments"},
            _manifest("model.p.stg_shipments"),
            select,
        )


def test_with_no_select_a_plan_model_missing_from_the_manifest_is_a_note():
    chosen = ob.select_plan(["fct_new"], {"model.p.a"}, _manifest("model.p.a"), None)
    assert chosen.selected == []
    assert "not in the dev target's manifest" in chosen.notes[0]


def test_a_select_naming_a_plan_model_selects_it_and_says_what_it_left_out():
    manifest = _manifest("model.p.a", "model.p.b")
    chosen = ob.select_plan(["a"], {"model.p.a", "model.p.b"}, manifest, "a b")
    assert chosen.selected == ["model.p.a"]
    assert any("outside the plan's selection" in n for n in chosen.notes)


def test_a_select_naming_none_of_a_plan_that_selects_no_model_is_refused():
    with pytest.raises(ob.OrchestrationBuildError, match="selects no model"):
        ob.select_plan([], {"model.p.a"}, _manifest("model.p.a"), "a")


def _dbt_ls(monkeypatch, *, returncode: int, message: str = "", listed=()):
    """``subprocess.run`` as dbt ls answers: its error, or its listing and a
    manifest written where ``--target-path`` points."""

    calls: list[list[str]] = []

    def run(argv, **kwargs):
        calls.append(list(argv))
        lines = [
            json.dumps(
                {
                    "info": {"name": "PrintEvent", "level": "info", "msg": ""},
                    "data": {"msg": json.dumps({"unique_id": u})},
                }
            )
            for u in listed
        ]
        if message:
            lines.append(
                json.dumps(
                    {
                        "info": {
                            "name": "MainEncounteredError",
                            "level": "error",
                            "msg": message,
                        }
                    }
                )
            )
        if returncode == 0:
            scratch = Path(argv[argv.index("--target-path") + 1])
            (scratch / "manifest.json").write_text(
                json.dumps(_manifest(*listed)), encoding="utf-8"
            )
        return subprocess.CompletedProcess(argv, returncode, "\n".join(lines), "")

    monkeypatch.setattr(ob.subprocess, "run", run)
    return calls


def _project(root: Path, *, packages: bool) -> Path:
    (root / "dbt_project.yml").write_text(
        "name: p\nversion: '1'\nprofile: p\n", encoding="utf-8"
    )
    (root / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n",
        encoding="utf-8",
    )
    if packages:
        (root / "packages.yml").write_text(
            "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
            encoding="utf-8",
        )
    return root


def _built(project: Path, edited=("a",)) -> ob.OrchestratedBuild:
    return ob.OrchestratedBuild(
        orchestration_dir=project,
        orchestration_path="o",
        project_dir=project,
        edited=list(edited),
        scheduled=[],
    )


def test_an_unread_selection_with_select_names_the_missing_package(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.build import MissingPackagesError

    project = _project(tmp_path, packages=True)
    _dbt_ls(monkeypatch, returncode=2, message="dbt found 1 package(s) not installed")
    built = _built(project)
    with pytest.raises(MissingPackagesError, match="dbt_utils") as refused:
        built.preselect(target="dev", select="a")
    assert "transform deps" in str(refused.value)
    assert "no deps, no seed reload, no compile" in str(refused.value)


def test_an_unread_selection_with_select_names_dbts_error(tmp_path, monkeypatch):
    project = _project(tmp_path, packages=False)
    _dbt_ls(monkeypatch, returncode=2, message="Compilation Error in model a")
    with pytest.raises(
        ob.OrchestrationBuildError, match="Compilation Error in model a"
    ):
        _built(project).preselect(target="dev", select="a")


def test_an_unread_selection_without_select_is_read_by_the_build(tmp_path, monkeypatch):
    project = _project(tmp_path, packages=True)
    _dbt_ls(monkeypatch, returncode=2, message="dbt found 1 package(s) not installed")
    built = _built(project)
    built.preselect(target="dev", select=None)
    assert built.preselected is False
    assert built.build_selector() is None


def test_the_build_runs_its_dbt_steps_on_exactly_the_nodes_it_materializes(
    tmp_path, monkeypatch
):
    project = _project(tmp_path, packages=False)
    _dbt_ls(monkeypatch, returncode=0, listed=("model.p.a", "model.p.expensive"))
    built = _built(project)
    built.preselect(target="dev", select="a expensive")
    assert built.selected == ["model.p.a"]
    assert built.requested_select == "a expensive"
    assert built.build_selector() == "package:p,fqn:p.marts.a,file:a.sql"


def test_a_versioned_model_is_pinned_by_its_file():
    from exmergo_dex_core.transform.build import exact_node_selector

    node = _node(
        "model.p.dim.v2",
        fqn=["p", "marts", "dim", "v2"],
        original_file_path="models/marts/dim_v2.sql",
    )
    assert exact_node_selector(node) == "package:p,fqn:p.marts.dim.v2,file:dim_v2.sql"


def test_a_path_that_reads_as_a_file_pattern_is_matched_literally():
    from exmergo_dex_core.transform.build import exact_node_selector

    node = _node(
        "model.p.dim.v2",
        fqn=["p", "marts[1]", "dim", "v2"],
        original_file_path="models/marts[1]/dim[2].sql",
    )
    assert exact_node_selector(node) == (
        "package:p,fqn:p.marts[[]1].dim.v2,file:dim[[]2].sql"
    )


def test_an_empty_preselected_selection_runs_the_dbt_steps_on_nothing():
    built = _built(Path("p"), edited=("fct_new",))
    built.select_from({"model.p.a"}, _manifest("model.p.a"), None)
    built.preselected = True
    assert built.build_selector() == ob.NOTHING_SELECTED


def test_a_selection_not_read_ahead_keeps_the_select_as_given():
    built = _built(Path("p"))
    built.select_from({"model.p.a"}, _manifest("model.p.a"), "a")
    assert built.build_selector() is None


@pytest.mark.parametrize(
    ("select", "run_select", "summary", "expected"),
    [
        ("a b", "package:p,fqn:p.a,file:a.sql", "package:p,fqn:p.a,file:a.sql", "a b"),
        (None, ob.NOTHING_SELECTED, ob.NOTHING_SELECTED, None),
        ("a", "a", "a", "a"),
        ("a b", "package:p,fqn:p.a,file:a.sql", "dagster's own", "dagster's own"),
    ],
)
def test_the_summary_names_the_callers_selection(select, run_select, summary, expected):
    from exmergo_dex_core.transform.commands import _restore_selection

    found = {"selection": summary}
    _restore_selection(found, select, run_select)
    assert found.get("selection") == expected


def _stub_dagster(monkeypatch) -> list:
    """The Dagster load and run, stubbed: the calls ``run_dev_build`` got."""

    import sys
    import types

    calls: list = []
    package = types.ModuleType("exmergo_dex_core.dagster")
    component = types.ModuleType("exmergo_dex_core.dagster.component")
    component.DevBuild = lambda **kwargs: SimpleNamespace(**kwargs)
    dev_build = types.ModuleType("exmergo_dex_core.dagster.dev_build")
    dev_build.RunTrace = lambda: SimpleNamespace(events=[], returncodes=[])

    def run_dev_build(location, build, selected, *, timeout):
        calls.append(list(selected))
        return _run(materialized=tuple(selected))

    dev_build.run_dev_build = run_dev_build
    for name, module in (
        ("exmergo_dex_core.dagster", package),
        ("exmergo_dex_core.dagster.component", component),
        ("exmergo_dex_core.dagster.dev_build", dev_build),
    ):
        monkeypatch.setitem(sys.modules, name, module)
    return calls


def _listing_runner(artifacts: Path, listed: tuple[str, ...]):
    def default(argv):
        from exmergo_dex_core.transform.artifact_runtime import artifact_paths

        manifest = artifact_paths(str(artifacts)).manifest
        manifest.parent.mkdir(parents=True, exist_ok=True)
        manifest.write_text(json.dumps(_manifest(*listed)), encoding="utf-8")
        stdout = "\n".join(
            json.dumps(
                {
                    "info": {"name": "PrintEvent"},
                    "data": {"msg": json.dumps({"unique_id": u})},
                }
            )
            for u in listed
        )
        return subprocess.CompletedProcess(argv, 0, stdout, "")

    return default


def _build_argv(tmp_path: Path, select: str) -> list[str]:
    return [
        "dbt",
        "build",
        "--target",
        "dev",
        "--project-dir",
        str(tmp_path),
        "--profiles-dir",
        str(tmp_path),
        "--target-path",
        str(tmp_path / "artifacts"),
        "--select",
        select,
    ]


def _preselected(tmp_path: Path, edited, listed) -> ob.OrchestratedBuild:
    built = _built(tmp_path, edited=edited)
    built.requested_select = "tag:nightly"
    built.select_from(set(listed), _manifest(*listed), "tag:nightly")
    built.preselected = True
    return built


def test_a_selection_that_changed_since_it_was_priced_is_refused(tmp_path, monkeypatch):
    calls = _stub_dagster(monkeypatch)
    built = _preselected(tmp_path, ("a", "b"), ("model.p.a",))
    # A tag moved between the two listings: b is now selected too.
    default = _listing_runner(tmp_path / "artifacts", ("model.p.a", "model.p.b"))
    with pytest.raises(ob.OrchestrationBuildError, match="now selected: b"):
        built._build(_build_argv(tmp_path, built.build_selector()), default, {})
    assert calls == []


def test_a_selection_unchanged_since_it_was_priced_is_built(tmp_path, monkeypatch):
    calls = _stub_dagster(monkeypatch)
    built = _preselected(tmp_path, ("a", "b"), ("model.p.a",))
    seen: list[list[str]] = []
    listing = _listing_runner(tmp_path / "artifacts", ("model.p.a",))

    def default(argv):
        seen.append(argv)
        return listing(argv)

    done = built._build(_build_argv(tmp_path, built.build_selector()), default, {})
    assert done.returncode == 0
    assert calls == [["model.p.a"]]
    # The listing read the caller's --select, not the narrowed one argv holds.
    assert seen[0][seen[0].index("--select") + 1] == "tag:nightly"


def _two_packages(root: Path, installed: tuple[str, ...]) -> Path:
    project = _project(root, packages=False)
    (project / "packages.yml").write_text(
        "packages:\n"
        "  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n"
        "  - package: dbt-labs/codegen\n    version: 0.13.1\n",
        encoding="utf-8",
    )
    for name in installed:
        (project / "dbt_packages" / name).mkdir(parents=True)
        (project / "dbt_packages" / name / "dbt_project.yml").write_text(
            f"name: {name}\nversion: '1'\n", encoding="utf-8"
        )
        models = project / "dbt_packages" / name / "models"
        models.mkdir()
        (models / "sample.sql").write_text("select 1 as id\n", encoding="utf-8")
    return project


def test_a_partial_install_is_named_as_missing_packages(tmp_path, monkeypatch):
    from exmergo_dex_core.transform.build import MissingPackagesError

    project = _two_packages(tmp_path, ("dbt_utils",))
    _dbt_ls(monkeypatch, returncode=2, message="dbt found 2 package(s), 1 installed")
    with pytest.raises(MissingPackagesError, match="codegen"):
        _built(project).preselect(target="dev", select="a")


def test_with_every_package_installed_dbts_own_error_is_named(tmp_path, monkeypatch):
    project = _two_packages(tmp_path, ("dbt_utils", "codegen"))
    _dbt_ls(monkeypatch, returncode=2, message="Compilation Error in model a")
    with pytest.raises(ob.OrchestrationBuildError, match="Compilation Error"):
        _built(project).preselect(target="dev", select="a")


def test_a_selected_model_moved_to_another_file_is_refused(tmp_path, monkeypatch):
    calls = _stub_dagster(monkeypatch)
    built = _preselected(tmp_path, ("a",), ("model.p.a",))
    listing = _listing_runner(tmp_path / "artifacts", ("model.p.a",))

    def default(argv):
        done = listing(argv)
        from exmergo_dex_core.transform.artifact_runtime import artifact_paths

        manifest = artifact_paths(str(tmp_path / "artifacts")).manifest
        moved = json.loads(manifest.read_text(encoding="utf-8"))
        moved["nodes"]["model.p.a"]["original_file_path"] = "models/marts/a_new.sql"
        manifest.write_text(json.dumps(moved), encoding="utf-8")
        return done

    with pytest.raises(ob.OrchestrationBuildError, match="moved to another file: a"):
        built._build(_build_argv(tmp_path, built.build_selector()), default, {})
    assert calls == []
