"""The Dex dbt component, loaded and evaluated through Dagster (#1720).

Real Dagster and real dbt over the fixture's demo warehouse, in-process:
opt-in with ``DEX_TEST_ORCHESTRATION=1``, which the fixture's CI job sets. Each
acceptance is a pair, a case built to break the guarantee, which must fail, and
one built to hold it, which must pass.

A refusal that happens when the component loads (a template, the target, the
schedule file's structure) is checked on a copy of a built fixture and never
reaches ``dbt parse``; one that needs the manifest (a model the project does not
have) loads the copy in full.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import yaml

from .fixture import (
    CHILD_MODEL,
    DEPLOY_TARGET,
    DUPLICATED_KEY_TEST,
    GRAPH,
    SCHEDULE_TEXT,
    VERSIONED_CONSUMER,
    VERSIONED_MODEL,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import FixtureLoadError, load_definitions, on_cron_reading

pytestmark = requires_orchestration

ROME = "Europe/Rome"
#: The sources the fixture's schedule leaves unobserved: neither has a
#: ``loaded_at_field``, and no ``observation`` entry names it.
UNOBSERVED = ("shop/order_items", "shop/orders")


@pytest.fixture(scope="module")
def loaded(built):
    """Load each variant's definitions once per module."""

    cache = {}

    def _loaded(name: str):
        if name not in cache:
            fixture = built(name)
            cache[name] = (fixture, load_definitions(fixture))
        return cache[name]

    return _loaded


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    """A copy of a built fixture to edit, leaving the module's shared one as it
    is. The profile names the warehouse by its absolute path, so the copy reads
    the same warehouse."""

    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _set_schedule(fixture: OrchestrationFixture, text: str) -> None:
    fixture.schedule.write_text(text, encoding="utf-8", newline="\n")


def _set_attributes(fixture: OrchestrationFixture, **attributes) -> None:
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    for key, value in attributes.items():
        if value is None:
            document["attributes"].pop(key, None)
        else:
            document["attributes"][key] = value
    fixture.defs_yaml.write_text(yaml.safe_dump(document, sort_keys=False))


def _specs(definitions) -> dict:
    return {
        spec.key.to_user_string(): spec
        for assets_def in definitions.assets
        for spec in assets_def.specs
    }


def _check_specs(definitions) -> dict:
    return {
        check.name: check
        for assets_def in definitions.assets
        for check in assets_def.check_specs
    }


def _graph(fixture: OrchestrationFixture) -> dict:
    return json.loads((fixture.orchestration_dir / GRAPH).read_text(encoding="utf-8"))


def _refusal(fixture: OrchestrationFixture) -> str:
    with pytest.raises(FixtureLoadError) as raised:
        load_definitions(fixture)
    return str(raised.value)


def _applied(cron: str):
    """What an ``on_cron`` entry in Europe/Rome applies, before the ignore."""

    import dagster as dg

    return (
        dg.AutomationCondition.on_cron(cron, cron_timezone=ROME)
        & dg.AutomationCondition.all_deps_blocking_checks_passed()
    )


def _unobserved_selection():
    import dagster as dg

    return dg.AssetSelection.assets(
        *(dg.AssetKey.from_user_string(key) for key in UNOBSERVED)
    )


# --- a model the manifest does not have ---------------------------------------------


def test_a_schedule_naming_a_model_the_manifest_lacks_refuses_naming_it(
    built, tmp_path
):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture,
        SCHEDULE_TEXT + "  - model: stg_refunds\n    trigger: downstream\n",
    )
    refused = _refusal(fixture)
    assert "model stg_refunds" in refused
    assert "manifest does not have" in refused


def test_the_clean_schedule_loads_and_each_asset_carries_its_condition(loaded):
    import dagster as dg

    _, definitions = loaded("scheduled")
    specs = _specs(definitions)
    ignore = _unobserved_selection()
    assert specs["stg_orders"].automation_condition == (
        _applied("0 5 * * *").ignore(ignore)
    )
    # Its source is observed, so it is read against the model's last build.
    assert specs["stg_shipments"].automation_condition == (
        on_cron_reading(
            "0 5 * * *",
            ROME,
            "stg_shipments",
            source="shop/shipments",
            deadline="0 7 * * *",
        )
    ).ignore(ignore)
    assert specs[CHILD_MODEL].automation_condition == (
        _applied("30 6 * * *").ignore(ignore)
    )
    assert specs["stg_order_items"].automation_condition == (
        dg.AutomationCondition.any_downstream_conditions()
    )
    # A model the schedule names no entry for keeps the base component's spec.
    assert specs["metricflow_time_spine"].automation_condition is None


# --- the version ------------------------------------------------------------------


def test_a_version_2_schedule_is_refused(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(fixture, SCHEDULE_TEXT.replace("version: 1", "version: 2", 1))
    refused = _refusal(fixture)
    assert "version 2" in refused
    assert "version 1 only" in refused


def test_a_version_1_schedule_loads(loaded):
    fixture, definitions = loaded("scheduled")
    assert fixture.schedule.read_text(encoding="utf-8").startswith("version: 1\n")
    assert "stg_orders" in _specs(definitions)


# --- one zone per entry --------------------------------------------------------------


def test_freshness_with_a_tz_of_its_own_refuses_naming_the_model(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture,
        SCHEDULE_TEXT.replace(
            "      lower_bound_delta: 2h\n",
            "      lower_bound_delta: 2h\n      tz: UTC\n",
            1,
        ),
    )
    refused = _refusal(fixture)
    assert "model stg_shipments" in refused
    assert "freshness carries no tz" in refused


def test_without_it_the_condition_and_the_policy_carry_the_entrys_zone(loaded):

    _, definitions = loaded("scheduled")
    spec = _specs(definitions)["stg_shipments"]
    assert spec.automation_condition == (
        on_cron_reading(
            "0 5 * * *",
            ROME,
            "stg_shipments",
            source="shop/shipments",
            deadline="0 7 * * *",
        )
    ).ignore(_unobserved_selection())
    policy = spec.freshness_policy
    assert type(policy).__name__ == "CronFreshnessPolicy"
    assert policy.timezone == ROME


# --- the trigger it applies -------------------------------------------------------


def test_an_on_cron_entry_is_exactly_its_condition_when_every_source_is_observed(
    built, tmp_path
):
    import dagster as dg

    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture,
        SCHEDULE_TEXT
        + "".join(
            f"  - source: shop.{table}\n    trigger: observation\n"
            "    probe: {rung: metadata}\n"
            for table in ("orders", "order_items")
        ),
    )
    specs = _specs(load_definitions(fixture))
    # Nothing is left unobserved, so nothing is ignored beside the source the
    # model reads: the entry's cron in its zone, stopped by a failed check.
    assert specs["stg_orders"].automation_condition == (
        on_cron_reading("0 5 * * *", ROME, "stg_orders", source="shop/orders")
    )
    assert specs["stg_order_items"].automation_condition == (
        dg.AutomationCondition.any_downstream_conditions()
    )
    assert _graph(fixture)["ignored_sources"] == []


def test_a_cron_on_a_downstream_entry_is_refused_rather_than_applied(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture,
        SCHEDULE_TEXT.replace(
            "    trigger: downstream\n",
            '    trigger: downstream\n    cron: "0 5 * * *"\n',
            1,
        ),
    )
    refused = _refusal(fixture)
    assert "model stg_order_items" in refused
    assert "a cron belongs to trigger on_cron only" in refused


# --- a deadline's policy -------------------------------------------------------------


def test_materialized_by_without_a_deadline_cron_refuses(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture, SCHEDULE_TEXT.replace('      deadline_cron: "0 7 * * *"\n', "", 1)
    )
    refused = _refusal(fixture)
    assert "model stg_shipments" in refused
    assert "materialized_by needs a deadline_cron" in refused


def test_with_it_the_asset_carries_a_cron_policy_in_the_entrys_zone(loaded):
    import dagster as dg

    _, definitions = loaded("scheduled")
    policy = _specs(definitions)["stg_shipments"].freshness_policy
    assert policy == dg.FreshnessPolicy.cron(
        deadline_cron="0 7 * * *",
        lower_bound_delta=timedelta(hours=2),
        timezone=ROME,
    )
    window = _specs(definitions)["stg_order_items"].freshness_policy
    assert window == dg.FreshnessPolicy.time_window(
        fail_window=timedelta(days=1), warn_window=timedelta(hours=12)
    )


def test_a_policy_dagster_refuses_refuses_naming_the_entry(built, tmp_path):
    # Structurally fine, and Dagster's own validation refuses it: a lower bound
    # longer than the deadline's day.
    fixture = _copy(built("scheduled"), tmp_path)
    _set_schedule(
        fixture,
        SCHEDULE_TEXT.replace(
            "      lower_bound_delta: 2h\n", "      lower_bound_delta: 25h\n", 1
        ),
    )
    refused = _refusal(fixture)
    assert "model stg_shipments" in refused
    assert "Dagster refuses its freshness policy" in refused


# --- a versioned model ---------------------------------------------------------------


def _versioned_deps_problem(graph: dict) -> str | None:
    """Why ``graph`` does not give the consumer the latest version as its
    dependency, or None where it does."""

    keys = {asset["key"] for asset in graph["assets"]}
    if VERSIONED_MODEL in keys:
        return f"the graph names the bare base name {VERSIONED_MODEL} as an asset"
    (consumer,) = (a for a in graph["assets"] if a["key"] == VERSIONED_CONSUMER)
    if consumer["deps"] != [f"{VERSIONED_MODEL}_v2"]:
        return f"the consumer depends on {consumer['deps']}"
    return None


def test_the_graph_gives_a_ref_of_a_versioned_model_the_latest_versions_key(loaded):
    fixture, _ = loaded("versioned")
    graph = _graph(fixture)
    assert _versioned_deps_problem(graph) is None
    assert {f"{VERSIONED_MODEL}_v1", f"{VERSIONED_MODEL}_v2"} <= {
        a["key"] for a in graph["assets"]
    }
    # The entry naming the bare base name applies to the latest version.
    (latest,) = (a for a in graph["assets"] if a["key"] == f"{VERSIONED_MODEL}_v2")
    assert latest["entry"].startswith(f"  - model: {VERSIONED_MODEL}\n")


def test_a_graph_naming_the_bare_base_name_fails_the_check(loaded):
    fixture, _ = loaded("versioned")
    graph = _graph(fixture)
    for asset in graph["assets"]:
        if asset["key"] == VERSIONED_CONSUMER:
            asset["deps"] = [VERSIONED_MODEL]
    graph["assets"].append({"key": VERSIONED_MODEL, "deps": []})
    assert _versioned_deps_problem(graph) is not None


# --- blocking -------------------------------------------------------------------------


def _child_runs_on_its_tick(definitions) -> int:
    """With the child's condition as the component applied it: evaluate before
    its 06:30 Europe/Rome tick, materialize ``stg_order_items`` (its unique test
    fails on the demo's data), evaluate after the tick, and return how many
    times the child was requested."""

    import dagster as dg

    job = definitions.resolve_implicit_global_asset_job_def()
    selection = dg.AssetSelection.assets(CHILD_MODEL)
    with dg.DagsterInstance.ephemeral() as instance:
        before = dg.evaluate_automation_conditions(
            defs=definitions,
            instance=instance,
            asset_selection=selection,
            evaluation_time=datetime(2026, 1, 5, 5, 0, tzinfo=UTC),
        )
        job.execute_in_process(
            instance=instance,
            asset_selection=[dg.AssetKey("stg_order_items")],
            raise_on_error=False,
        )
        after = dg.evaluate_automation_conditions(
            defs=definitions,
            instance=instance,
            asset_selection=selection,
            evaluation_time=datetime(2026, 1, 5, 5, 45, tzinfo=UTC),
            cursor=before.cursor,
        )
        return after.get_num_requested(dg.AssetKey(CHILD_MODEL))


def test_an_error_severity_test_blocks_its_children(loaded):
    _, definitions = loaded("scheduled_error")
    assert _check_specs(definitions)[DUPLICATED_KEY_TEST].blocking
    assert _child_runs_on_its_tick(definitions) == 0


def test_without_the_blocking_condition_the_failed_parent_does_not_stop_the_child(
    loaded,
):
    # The break case: the same failure, the child's condition without
    # all_deps_blocking_checks_passed(). The parent updated, so on_cron fires.
    import dagster as dg

    _, definitions = loaded("scheduled_error")
    unblocked = definitions.map_resolved_asset_specs(
        func=lambda spec: spec.replace_attributes(
            automation_condition=dg.AutomationCondition.on_cron(
                "30 6 * * *", ROME
            ).ignore(_unobserved_selection())
        ),
        selection=[CHILD_MODEL],
    )
    assert _child_runs_on_its_tick(unblocked) == 1


def test_a_warn_severity_test_never_blocks(loaded):
    _, definitions = loaded("scheduled")
    checks = _check_specs(definitions)
    assert not checks[DUPLICATED_KEY_TEST].blocking
    assert checks["unique_stg_orders_order_id"].blocking
    assert _child_runs_on_its_tick(definitions) == 1


# --- templates ------------------------------------------------------------------------


def test_a_credential_read_through_a_template_is_refused(built, tmp_path, monkeypatch):
    monkeypatch.setenv("DAGSTER_CLOUD_API_TOKEN", "not-a-real-token")
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, target="{{ env.DAGSTER_CLOUD_API_TOKEN }}")
    refused = _refusal(fixture)
    assert "reads an environment variable this component does not allow" in refused
    assert "not-a-real-token" not in refused


def test_the_attributes_are_checked_with_no_component_file_to_read(
    built, tmp_path, monkeypatch
):
    # A load with no defs.yaml behind it (a component constructed in Python)
    # has only the attributes Dagster hands over: those are checked too.
    from exmergo_dex_core.dagster import component

    monkeypatch.setattr(component, "_component_file", lambda context: ("defs.yaml", []))
    monkeypatch.setenv("DAGSTER_CLOUD_API_TOKEN", "not-a-real-token")
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, target="{{ env.DAGSTER_CLOUD_API_TOKEN }}")
    refused = _refusal(fixture)
    assert "reads an environment variable this component does not allow" in refused
    assert "not-a-real-token" not in refused


@pytest.mark.parametrize(
    "template",
    [
        "{{ env.DBT_PASSWORD }}",
        "{{ env.HOME }}",
        "{{ project_root }}",
        "{{ env('DBT_TARGET') }}",
        "{% if true %}prod{% endif %}",
        "{{ env.DBT_TARGET",
    ],
)
def test_any_other_template_is_refused(built, tmp_path, template):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, target=template)
    assert "DexComponentError" in _refusal(fixture)


def test_a_target_set_through_a_dbt_variable_loads(built, tmp_path, monkeypatch):
    monkeypatch.setenv("DBT_TARGET", DEPLOY_TARGET)
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, target="{{ env.DBT_TARGET }}")
    definitions = load_definitions(fixture)
    assert "stg_orders" in _specs(definitions)


# --- the two load modes ---------------------------------------------------------------


def _dg_check_defs(fixture: OrchestrationFixture) -> subprocess.CompletedProcess:
    """``dg check defs`` in the fixture's Dagster project, with this
    interpreter's ``dg`` and the project's package importable."""

    dg = Path(sys.executable).with_name("dg.exe" if os.name == "nt" else "dg")
    env = {
        name: value
        for name, value in os.environ.items()
        if name not in ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")
    }
    env["PYTHONPATH"] = os.pathsep.join(
        [str(fixture.orchestration_dir / "src"), env.get("PYTHONPATH", "")]
    )
    return subprocess.run(  # noqa: S603 - a fixed argv naming this venv's dg
        [str(dg), "check", "defs", "--use-active-venv"],
        cwd=fixture.orchestration_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )


def test_dg_check_defs_refuses_a_defs_yaml_on_dexs_dev_target(built):
    fixture = built("dev_target")
    checked = _dg_check_defs(fixture)
    output = checked.stdout + checked.stderr
    assert checked.returncode != 0, output
    assert "is the dev target Dex builds into" in output


def test_dg_check_defs_loads_the_same_project_on_its_own_target(built):
    fixture = built("scheduled")
    checked = _dg_check_defs(fixture)
    assert checked.returncode == 0, checked.stdout + checked.stderr


def test_dexs_own_build_loads_the_dev_target_in_dev_build(built):
    from exmergo_dex_core.dagster.component import (
        DEPLOYMENT,
        _dev_build_load,
        load_mode,
    )

    fixture = built("dev_target")
    with _dev_build_load():
        definitions = load_definitions(fixture)
    assert "stg_orders" in _specs(definitions)
    assert load_mode() == DEPLOYMENT


def test_dev_build_sets_the_dev_target_whatever_defs_yaml_names(
    built, tmp_path, monkeypatch
):
    # #1726: the deployment's target in defs.yaml is replaced, for the
    # dev_build load only, by Dex's dev target, which the guard then checks.
    from exmergo_dex_core.dagster.component import _dev_build_load

    with _dev_build_load():
        definitions = load_definitions(_copy(built("scheduled"), tmp_path))
    assert _dbt_targets_of_a_run(definitions, monkeypatch) == ["dev"]


def test_dev_build_refuses_a_target_the_guard_refuses(built, tmp_path):
    from exmergo_dex_core.dagster.component import DevBuild, _dev_build_load

    fixture = built("scheduled")
    request = DevBuild(
        target="prod",
        target_path=tmp_path,
        profiles_dir=fixture.dbt_dir,
        project_dir=fixture.dbt_dir,
        dbt_executable="dbt",
        environ={},
    )
    with _dev_build_load(request):
        refused = _refusal(fixture)
    assert "a dev_build load runs on the dev target" in refused
    assert "looks like production" in refused


@pytest.mark.parametrize(
    "variable",
    ["DEX_LOAD_MODE", "DEX_DAGSTER_LOAD_MODE", "DEX_MODE", "DAGSTER_DEX_LOAD_MODE"],
)
def test_an_environment_variable_never_selects_dev_build(built, monkeypatch, variable):
    monkeypatch.setenv(variable, "dev_build")
    refused = _refusal(built("dev_target"))
    assert "is the dev target Dex builds into" in refused


@pytest.mark.parametrize("attribute", ["load_mode", "mode", "dev_build"])
def test_an_attribute_never_selects_dev_build(built, tmp_path, attribute):
    fixture = _copy(built("dev_target"), tmp_path)
    _set_attributes(fixture, **{attribute: "dev_build"})
    refused = _refusal(fixture)
    assert "dev_build" not in _loaded_mode_of(refused)


def _loaded_mode_of(refusal: str) -> str:
    """The refusal never says the load ran as dev_build: either the attribute is
    unknown to Dagster, or the deployment refusal names the dev target."""

    if "is the dev target Dex builds into" in refusal:
        return "deployment"
    assert "Extra inputs are not permitted" in refusal or "not permitted" in refusal
    return "refused"


# --- the unobserved source (the .ignore() point) ----------------------------------


@contextmanager
def _ticks(definitions, *, select: str) -> Iterator:
    """Evaluate ``select``'s condition on three consecutive days across its
    05:00 Europe/Rome tick, on one instance, yielding each tick's request count."""

    import dagster as dg

    key = dg.AssetKey.from_user_string(select)
    with dg.DagsterInstance.ephemeral() as instance:

        def run() -> list[int]:
            counts = []
            cursor = None
            for day in range(3):
                for hour, minute in ((3, 0), (4, 30)):  # 04:00 and 05:30 in Rome
                    result = dg.evaluate_automation_conditions(
                        defs=definitions,
                        instance=instance,
                        asset_selection=dg.AssetSelection.assets(key),
                        evaluation_time=datetime(
                            2026, 1, 5 + day, hour, minute, tzinfo=UTC
                        ),
                        cursor=cursor,
                    )
                    cursor = result.cursor
                    if (hour, minute) == (4, 30):
                        counts.append(result.get_num_requested(key))
            return counts

        yield instance, run


def test_without_the_ignore_a_consumer_of_an_unobserved_source_never_runs(loaded):

    _, definitions = loaded("scheduled")
    plain = definitions.map_resolved_asset_specs(
        func=lambda spec: spec.replace_attributes(
            automation_condition=_applied("0 5 * * *")
        ),
        selection=["stg_orders"],
    )
    with _ticks(plain, select="stg_orders") as (_, run):
        assert run() == [0, 0, 0]


def test_with_the_ignore_the_consumer_materializes_on_its_tick(loaded):
    import dagster as dg

    fixture, definitions = loaded("scheduled")
    with _ticks(definitions, select="stg_orders") as (instance, run):
        assert run() == [1, 1, 1]
        job = definitions.resolve_implicit_global_asset_job_def()
        result = job.execute_in_process(
            instance=instance,
            asset_selection=[dg.AssetKey("stg_orders")],
            raise_on_error=False,
        )
        assert result.success
        assert [
            e.asset_key.to_user_string()
            for e in result.get_asset_materialization_events()
        ] == ["stg_orders"]
    # The graph file records which sources the trigger does not wait for.
    graph = _graph(fixture)
    assert graph["ignored_sources"] == list(UNOBSERVED)
    (orders,) = (a for a in graph["assets"] if a["key"] == "stg_orders")
    assert orders["ignored_deps"] == ["shop/orders"]
    (shipments,) = (a for a in graph["assets"] if a["key"] == "stg_shipments")
    assert shipments["ignored_deps"] == []


def test_an_observed_source_is_still_waited_for(loaded):
    # stg_shipments reads shop.shipments, which the schedule observes: nothing
    # observes it in this run, so its consumer does not fire on the tick.
    _, definitions = loaded("scheduled")
    with _ticks(definitions, select="stg_shipments") as (_, run):
        assert run() == [0, 0, 0]


# --- the graph file -------------------------------------------------------------------


def test_the_graph_file_holds_keys_deps_and_each_entry_as_written(loaded):
    fixture, _ = loaded("scheduled")
    graph = _graph(fixture)
    schedule = fixture.schedule.read_text(encoding="utf-8")
    assert graph["version"] == 1
    assert graph["schedule"]["file"] == "dex_schedule.yml"
    for asset in graph["assets"]:
        assert asset["entry"] is None or asset["entry"] in schedule
    (child,) = (a for a in graph["assets"] if a["key"] == CHILD_MODEL)
    assert child["deps"] == ["stg_order_items"]
    assert child["entry"] == (
        f"  - model: {CHILD_MODEL}\n    trigger: on_cron\n"
        '    cron: "30 6 * * *"\n    tz: Europe/Rome\n    evidence: {kind: default}\n'
    )
    # Text as written, never a parsed structure: nothing in the file is a
    # condition's or a policy's serialized form.
    assert "AutomationCondition" not in json.dumps(graph)


# --- at load: values-free, the cap, the store -------------------------------------


def _with_config(fixture: OrchestrationFixture, **extra) -> None:
    path = fixture.root / ".dex" / "config.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document.update(extra)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _component(definitions_fixture: OrchestrationFixture):
    """The loaded Dex component itself, through the component tree."""

    from dagster.components.core.component_tree import ComponentTree

    from exmergo_dex_core.dagster import DexDbtProjectComponent

    from .harness import _importable

    with _importable(definitions_fixture):
        tree = ComponentTree.for_project(definitions_fixture.orchestration_dir)
        (component,) = tree.get_all_components(of_type=DexDbtProjectComponent)
    return component


def test_a_deployment_load_pins_values_free_and_the_committed_ceiling(
    built, tmp_path, monkeypatch
):
    from exmergo_dex_core.values_free import ResultMode

    monkeypatch.delenv("DEX_RESULT_MODE", raising=False)
    monkeypatch.delenv("DEX_SESSION_CEILING_CAP", raising=False)
    fixture = _copy(built("scheduled"), tmp_path)
    _with_config(fixture, budget={"session_ceiling": 500})
    component = _component(fixture)
    assert os.environ["DEX_RESULT_MODE"] == "values_free"
    assert os.environ["DEX_SESSION_CEILING_CAP"] == "500"
    assert component.engine.result_mode is ResultMode.VALUES_FREE
    assert component.session_ceiling_cap == 500


def test_a_lower_cap_the_host_pinned_is_kept(built, tmp_path, monkeypatch):
    monkeypatch.setenv("DEX_SESSION_CEILING_CAP", "40")
    fixture = _copy(built("scheduled"), tmp_path)
    _with_config(fixture, budget={"session_ceiling": 500})
    component = _component(fixture)
    assert os.environ["DEX_SESSION_CEILING_CAP"] == "40"
    assert component.session_ceiling_cap == 40


#: What the recording store below was built with.
RECORDED: list = []


def recording_store(context):
    """A store factory a ``defs.yaml`` names by dotted path, recording the
    options it was handed."""

    from exmergo_dex_core.storage.memory import MemoryStore

    RECORDED.append(dict(context.options))
    return MemoryStore()


@pytest.mark.parametrize(
    "backend", ["tenant+eu", "tenant@eu", "a++b", "tenant+", " \ttenant@eu\t "]
)
def test_registered_store_name(built, tmp_path, monkeypatch, backend):
    import importlib.metadata

    RECORDED.clear()
    group = "exmergo_dex_core.stores"
    entry = importlib.metadata.EntryPoint(
        name=backend.strip(),
        value=f"{__name__}:recording_store",
        group=group,
    )
    real_entry_points = importlib.metadata.entry_points

    def fake_entry_points(*args, **kwargs):
        if not args and kwargs.get("group") == group:
            return importlib.metadata.EntryPoints((entry,)).select(**kwargs)
        return real_entry_points(*args, **kwargs)

    monkeypatch.setattr(importlib.metadata, "entry_points", fake_entry_points)
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, store={"backend": backend})
    _component(fixture)
    assert RECORDED == [{}]


def test_a_store_names_its_secret_by_variable_and_never_reads_it(
    built, tmp_path, monkeypatch
):
    RECORDED.clear()
    monkeypatch.setenv("DEX_STORE_DSN", "postgresql://user:pw@host/db")
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(
        fixture,
        store={
            "backend": f"{__name__}:recording_store",
            "dsn_env": "DEX_STORE_DSN",
        },
    )
    _component(fixture)
    assert RECORDED == [{"dsn_env": "DEX_STORE_DSN"}]


@pytest.mark.parametrize(
    "store",
    [
        {"backend": "filesystem", "dsn_env": "postgresql://user:pw@host/db"},
        {"backend": "filesystem", "dsn": "postgresql://user:pw@host/db"},
        {"backend": "filesystem", "password": "hunter2-not-real"},
        {"backend": "filesystem", "pwd": "hunter2-not-real"},
        {"backend": "filesystem", "conninfo": "host=db password=hunter2-not-real"},
        {"backend": "filesystem", "options": {"password": "hunter2-not-real"}},
        {"backend": "filesystem", "hosts": ["postgresql://user:pw@host/db"]},
        {"backend": "postgresql://user:pw@host/db"},
    ],
)
def test_a_literal_credential_in_store_is_refused_without_repeating_it(
    built, tmp_path, store
):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, store=store)
    refused = _refusal(fixture)
    assert "credential" in refused
    assert "pw@host" not in refused
    assert "hunter2" not in refused


def echoing_store(context):
    """A store factory whose refusal repeats an option it was handed, as a
    third-party backend's may."""

    raise RuntimeError(f"cannot reach {context.options['host']}")


def test_a_backends_own_refusal_is_withheld(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    backend = f"{__name__}:echoing_store"
    _set_attributes(fixture, store={"backend": backend, "host": "hidden-x.internal"})
    refused = _refusal(fixture)
    assert f"the store backend '{backend}' refused to build" in refused
    assert "hidden-x" not in refused


# --- the rest of the component file (cold review) ----------------------------------


def _set_file_key(fixture: OrchestrationFixture, key: str, value) -> None:
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document[key] = value
    fixture.defs_yaml.write_text(yaml.safe_dump(document, sort_keys=False))


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (
            "post_processing",
            {"assets": [{"target": "*", "attributes": {"tags": {"team": "data"}}}]},
        ),
        ("template_vars_module", ".template_vars"),
    ],
)
def test_a_component_file_holding_more_than_its_attributes_is_refused(
    built, tmp_path, key, value
):
    fixture = _copy(built("scheduled"), tmp_path)
    # A module that exists: Dagster imports it before the component loads.
    (fixture.defs_yaml.parent / "template_vars.py").write_text(
        "import dagster as dg\n\n\n@dg.template_var\ndef team():\n    return 'data'\n",
        encoding="utf-8",
    )
    _set_file_key(fixture, key, value)
    refused = _refusal(fixture)
    assert f"defs.yaml holds `{key}`" in refused


def test_the_component_file_with_type_and_attributes_alone_loads(loaded):
    fixture, _ = loaded("scheduled")
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    assert set(document) == {"type", "attributes"}


@pytest.mark.parametrize(
    "translation",
    [
        {"description": "{{ env.DBT_TARGET }}"},
        {"description": "{{ env.DEX_STORE_DSN }}"},
    ],
)
def test_an_env_template_outside_target_project_and_schedule_is_refused(
    built, tmp_path, monkeypatch, translation
):
    monkeypatch.setenv("DBT_TARGET", DEPLOY_TARGET)
    monkeypatch.setenv("DEX_STORE_DSN", "postgresql://user:pw@host/db")
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, translation=translation)
    refused = _refusal(fixture)
    assert "DexComponentError" in refused
    assert "pw@host" not in refused


@pytest.mark.parametrize("name", ["DBT_DSN", "DEX_STORE_URL", "DBT_PASS", "DEX_KEY"])
def test_a_dex_or_dbt_variable_named_as_a_credential_is_refused(built, tmp_path, name):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, target="{{ env." + name + " }}")
    assert "does not allow" in _refusal(fixture)


def test_a_graph_file_that_cannot_be_written_does_not_stop_the_load(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    graph = fixture.orchestration_dir / GRAPH
    if graph.exists():
        graph.unlink()
    graph.mkdir()  # writing a file there fails, as on a read-only file system
    definitions = load_definitions(fixture)
    assert "stg_orders" in _specs(definitions)
    assert graph.is_dir()


# --- CodeRabbit's review of #1785 ---------------------------------------------------


def test_a_later_repository_keeps_its_own_ceiling(built, tmp_path, monkeypatch):
    monkeypatch.delenv("DEX_SESSION_CEILING_CAP", raising=False)
    strict = _copy(built("scheduled"), tmp_path / "strict")
    loose = _copy(built("scheduled"), tmp_path / "loose")
    _with_config(strict, budget={"session_ceiling": 40})
    _with_config(loose, budget={"session_ceiling": 500})
    assert _component(strict).session_ceiling_cap == 40
    # The first load wrote 40 for the process; the second never reads it back
    # as the host's pin.
    assert _component(loose).session_ceiling_cap == 500
    # What else the process runs inherits the stricter of the two.
    assert os.environ["DEX_SESSION_CEILING_CAP"] == "40"


def test_a_host_pin_set_after_a_load_is_read_as_the_hosts(built, tmp_path, monkeypatch):
    monkeypatch.delenv("DEX_SESSION_CEILING_CAP", raising=False)
    fixture = _copy(built("scheduled"), tmp_path)
    _with_config(fixture, budget={"session_ceiling": 500})
    _component(fixture)
    monkeypatch.setenv("DEX_SESSION_CEILING_CAP", "30")
    assert _component(fixture).session_ceiling_cap == 30


def test_two_entries_naming_one_model_are_refused_naming_both(built, tmp_path):
    fixture = _copy(built("versioned"), tmp_path)
    schedule = fixture.schedule.read_text(encoding="utf-8")
    _set_schedule(
        fixture, schedule + f"  - model: {VERSIONED_MODEL}.v2\n    trigger: none\n"
    )
    refused = _refusal(fixture)
    assert f"model {VERSIONED_MODEL} (line" in refused
    assert f"model {VERSIONED_MODEL}.v2 (line" in refused
    assert "name the same model" in refused


def test_one_entry_for_an_older_version_by_its_label_loads(built, tmp_path):
    fixture = _copy(built("versioned"), tmp_path)
    schedule = fixture.schedule.read_text(encoding="utf-8")
    _set_schedule(
        fixture, schedule + f"  - model: {VERSIONED_MODEL}.v1\n    trigger: none\n"
    )
    load_definitions(fixture)
    (v1,) = (
        a for a in _graph(fixture)["assets"] if a["key"] == f"{VERSIONED_MODEL}_v1"
    )
    assert v1["entry"].startswith(f"  - model: {VERSIONED_MODEL}.v1\n")


def test_a_dotted_version_label_resolves_to_its_node():
    from exmergo_dex_core.dagster.component import _ManifestIndex, _model_unique_id
    from exmergo_dex_core.orchestration_schedule import load_schedule

    manifest = {
        "nodes": {
            f"model.p.orders.v{v}": {
                "resource_type": "model",
                "name": "orders",
                "version": v,
                "latest_version": 2,
            }
            for v in (1.1, 2)
        }
    }
    (entry,) = load_schedule(
        "version: 1\nentries:\n  - model: orders.v1.1\n    trigger: none\n"
    ).entries
    assert _model_unique_id(_ManifestIndex.of(manifest), entry) == "model.p.orders.v1.1"


def test_a_graph_that_is_not_utf8_is_replaced_not_fatal(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    (fixture.orchestration_dir / GRAPH).write_bytes(b"\xff\xfe not a graph")
    assert "stg_orders" in _specs(load_definitions(fixture))
    assert _graph(fixture)["version"] == 1


def test_a_graph_write_cut_short_leaves_the_last_graph_whole(tmp_path, monkeypatch):
    from exmergo_dex_core.dagster import component

    graph = tmp_path / GRAPH
    graph.write_text('{"version": 1}\n', encoding="utf-8")

    def full_disk(self, target):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "replace", full_disk)
    with pytest.raises(OSError):
        component._replace_whole(graph, '{"version": 1, "assets": []}\n')
    assert graph.read_text(encoding="utf-8") == '{"version": 1}\n'
    assert [p.name for p in tmp_path.iterdir()] == [GRAPH]


# --- aliased attributes (#1785's second review) ---------------------------------------


#: Deep enough that the attributes expand far past the component's bound
#: (2**16 items), shallow enough that Dagster's own parse of defs.yaml, which
#: runs before the component loads and expands aliases itself, stays fast. At
#: 22 levels that parse alone takes over ten seconds; bounding it is Dagster's,
#: and a Dex plan refuses such a defs.yaml before it is written (#1721).
DAGSTER_SAFE_DEPTH = 16


def _aliased_defs(
    fixture: OrchestrationFixture, depth: int, *, extra: str = ""
) -> None:
    """Rewrite the copy's defs.yaml with a `store` option that doubles at each
    of ``depth`` levels of YAML aliases.

    `store` is the component's own attribute, which Dagster passes through
    as it is, so the component is the first to read the value. An attribute
    Dagster's own model validates deeply (`translation`) is Dagster's to
    bound, before the component is asked to load."""

    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    lines = [f"type: {document['type']}", *extra.splitlines(), "attributes:"]
    for key, value in document["attributes"].items():
        lines.append(f"  {key}: {json.dumps(value)}")
    anchors = ["&l0 [x, x]"] + [
        f"&l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, depth)
    ]
    lines.append(f"  store: {{backend: filesystem, deep: [{', '.join(anchors)}]}}")
    fixture.defs_yaml.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_a_refused_key_beside_aliased_attributes_is_refused_first(built, tmp_path):
    import time

    fixture = _copy(built("scheduled"), tmp_path)
    _aliased_defs(fixture, DAGSTER_SAFE_DEPTH, extra="post_processing: {}")
    started = time.perf_counter()
    refused = _refusal(fixture)
    assert time.perf_counter() - started < 30
    assert "defs.yaml holds `post_processing`" in refused


def test_aliased_attributes_past_the_bound_are_refused_before_any_walk(built, tmp_path):
    import time

    fixture = _copy(built("scheduled"), tmp_path)
    _aliased_defs(fixture, DAGSTER_SAFE_DEPTH)
    started = time.perf_counter()
    refused = _refusal(fixture)
    assert time.perf_counter() - started < 30
    assert "expands, through YAML aliases, to more than" in refused


def test_attributes_chained_past_the_depth_bound_are_refused_before_any_walk(
    built, tmp_path
):
    # A chain of aliases, each holding the last: few values, and as deep as
    # it is long (#1787, CodeRabbit's third pass). Every reader that walks it
    # recurses once per level.
    fixture = _copy(built("scheduled"), tmp_path)
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    lines = [f"type: {document['type']}", "attributes:"]
    for key, value in document["attributes"].items():
        lines.append(f"  {key}: {json.dumps(value)}")
    anchors = ["&a0 {v: x}"] + [f"&a{i} {{v: *a{i - 1}}}" for i in range(1, 150)]
    lines.append(f"  store: {{backend: filesystem, deep: [{', '.join(anchors)}]}}")
    fixture.defs_yaml.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert "defs.yaml nests deeper than 100 levels" in _refusal(fixture)


# --- the final pass before merge ------------------------------------------------------


def _dbt_targets_of_a_run(definitions, monkeypatch) -> list:
    """The target of each dbt resource a run of ``stg_orders`` hands the
    component, read where dbt would be called with it: beneath the
    component's own ``execute``, which runs as it does in a deployment."""

    from dagster_dbt import DbtProjectComponent

    from .harness import materialize

    seen: list = []

    def execute(self, context, dbt):
        seen.append(dbt.target)
        yield from ()

    monkeypatch.setattr(DbtProjectComponent, "execute", execute)
    materialize(definitions, ["stg_orders"])
    return seen


def test_a_deployment_runs_dbt_on_the_target_it_checked(built, tmp_path, monkeypatch):
    # dbt reads DBT_TARGET itself where it is passed no --target, so a run that
    # lost the checked target would build into the dev target this names.
    monkeypatch.setenv("DBT_TARGET", "dev")
    fixture = _copy(built("scheduled"), tmp_path)
    definitions = load_definitions(fixture)
    assert _dbt_targets_of_a_run(definitions, monkeypatch) == [DEPLOY_TARGET]


def test_dexs_own_build_runs_dbt_on_the_dev_target(built, tmp_path, monkeypatch):
    from exmergo_dex_core.dagster.component import _dev_build_load

    fixture = _copy(built("dev_target"), tmp_path)
    with _dev_build_load():
        definitions = load_definitions(fixture)
    assert _dbt_targets_of_a_run(definitions, monkeypatch) == ["dev"]


@pytest.mark.parametrize("name", ["defs.yml", "component.yaml"])
def test_a_component_file_dagster_reads_by_another_name_is_refused_alike(
    built, tmp_path, name
):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_file_key(
        fixture,
        "post_processing",
        {"assets": [{"target": "*", "attributes": {"tags": {"team": "data"}}}]},
    )
    fixture.defs_yaml.rename(fixture.defs_yaml.with_name(name))
    assert f"{name} holds `post_processing`" in _refusal(fixture)


def test_a_component_file_named_defs_yml_with_its_attributes_alone_loads(
    built, tmp_path
):
    fixture = _copy(built("scheduled"), tmp_path)
    fixture.defs_yaml.rename(fixture.defs_yaml.with_name("defs.yml"))
    assert "stg_orders" in _specs(load_definitions(fixture))


def test_a_key_prefix_reaches_the_sources_the_trigger_ignores(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, translation={"key_prefix": "pre"})
    definitions = load_definitions(fixture)
    graph = _graph(fixture)
    assert graph["ignored_sources"] == [f"pre/{key}" for key in UNOBSERVED]
    for asset in graph["assets"]:
        assert set(asset["ignored_deps"]) <= set(asset["deps"]), asset["key"]
    with _ticks(definitions, select="pre/stg_orders") as (_, run):
        assert run() == [1, 1, 1]


@pytest.mark.parametrize("user", ["admin", "dagster"])
def test_a_credential_that_reads_as_a_backends_name_is_not_repeated(
    built, tmp_path, user
):
    # `user:secret` reads as module:attribute, and passes the name check; with
    # `dagster` as the user, the module even imports.
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, store={"backend": f"{user}:Hunter2notreal"})
    refused = _refusal(fixture)
    assert "is not one this install can select" in refused
    assert "Hunter2notreal" not in refused


def test_a_connection_string_as_the_repositorys_backend_is_not_repeated(
    built, tmp_path
):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, store=None)
    _with_config(fixture, cache={"backend": "postgresql://user:pw@host/db"})
    refused = _refusal(fixture)
    assert "is not one this install can select" in refused
    assert "pw@host" not in refused


@pytest.mark.parametrize("hide", [False, True])
def test_the_component_file_is_found_in_dagsters_order(tmp_path, monkeypatch, hide):
    from exmergo_dex_core.dagster.component import _find_component_file

    if hide:
        # A Dagster that has moved its internal lookup: the fallback reads the
        # same file.
        monkeypatch.setitem(sys.modules, "dagster.components.core.defs_module", None)
    assert _find_component_file(tmp_path) is None
    (tmp_path / "component.yaml").write_text("type: x\n", encoding="utf-8")
    assert _find_component_file(tmp_path).name == "component.yaml"
    (tmp_path / "defs.yml").write_text("type: x\n", encoding="utf-8")
    assert _find_component_file(tmp_path).name == "defs.yml"
    (tmp_path / "defs.yaml").write_text("type: x\n", encoding="utf-8")
    assert _find_component_file(tmp_path).name == "defs.yaml"


# owners and groups (#1752)


def test_meta_owner_becomes_the_assets_owners(loaded):
    _, definitions = loaded("owned")
    specs = _specs(definitions)
    assert list(specs["stg_orders"].owners) == ["team:finance"]
    assert list(specs[CHILD_MODEL].owners) == ["data@example.com", "team:analytics"]
    # Dagster's own meta.dagster.owners wins over meta.owner.
    assert list(specs["stg_shipments"].owners) == ["team:ops"]
    # No meta.owner, no owner.
    assert list(specs["metricflow_time_spine"].owners) == []


def test_an_owner_dagster_cannot_take_is_left_out_and_logged(built, caplog):
    with caplog.at_level(logging.WARNING, logger="exmergo_dex_core.dagster.ejected"):
        definitions = load_definitions(built("owned"))
    assert list(_specs(definitions)["stg_order_items"].owners) == []
    logged = [r.getMessage() for r in caplog.records]
    assert any(
        "model.analytics.stg_order_items" in message and "'alice'" in message
        for message in logged
    )


def test_with_group_by_folder_each_model_is_grouped_by_its_folder(loaded):
    _, definitions = loaded("owned")
    specs = _specs(definitions)
    assert specs["stg_orders"].group_name == "staging"
    assert specs[CHILD_MODEL].group_name == "marts"
    assert specs["metricflow_time_spine"].group_name == "semantic"
    # An explicit meta.dagster.group wins over the folder.
    assert specs["stg_shipments"].group_name == "shipping"


@pytest.mark.parametrize(
    ("fqn", "version", "group"),
    [
        # A versioned model at the top of models/: the name and the version are
        # not folders, so no group is set.
        (["analytics", "dim_customers", "v1"], 1, None),
        (["analytics", "marts", "dim_customers", "v2"], 2, "marts"),
        (["analytics", "marts", "dim_customers"], None, "marts"),
        (["analytics", "dim_customers"], None, None),
    ],
)
def test_a_version_is_never_read_as_a_folder(fqn, version, group):
    from exmergo_dex_core.dagster.ejected import Ownership

    props = {
        "unique_id": "model.analytics.dim_customers",
        "resource_type": "model",
        "fqn": fqn,
        "version": version,
    }
    assert Ownership(group_by_folder=True).group(props) == group


def test_without_group_by_folder_the_groups_are_dagster_dbts(loaded):
    _, definitions = loaded("scheduled")
    groups = {spec.group_name for spec in _specs(definitions).values()}
    assert groups == {"default"}


# code references (#1754)


def _model_files(spec) -> list[Path]:
    """The files an asset's code references name, less the component's own
    defs.yaml, which Dagster references on every asset a component builds."""

    value = spec.metadata.get("dagster/code_references")
    references = value.code_references if value is not None else []
    return [
        Path(reference.file_path).resolve()
        for reference in references
        if Path(reference.file_path).name != "defs.yaml"
    ]


def test_each_asset_references_its_model_file_in_the_repository(loaded):
    fixture, definitions = loaded("scheduled")
    specs = _specs(definitions)
    for name, path in (
        ("stg_orders", "models/staging/stg_orders.sql"),
        (CHILD_MODEL, f"models/marts/{CHILD_MODEL}.sql"),
    ):
        assert _model_files(specs[name]) == [(fixture.dbt_dir / path).resolve()]


def test_code_references_turned_off_leave_none(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _set_attributes(fixture, translation_settings={"enable_code_references": False})
    specs = _specs(load_definitions(fixture))
    assert all(_model_files(spec) == [] for spec in specs.values())
