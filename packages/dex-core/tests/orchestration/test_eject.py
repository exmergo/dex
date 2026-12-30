"""The ejected code location against the Dex component, on the fixture (#1751).

``transform orchestration eject`` replaces the component's ``defs.yaml`` with
Python ``@dbt_assets``. The acceptance: the ejected code location produces the
same assets and conditions as the component. Each case is a pair, one built to
break the guarantee (a module that applies something else), which the
comparison must catch, and one built to hold it.

Real Dagster and real dbt over the fixture's demo warehouse, in-process: opt-in
with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

import shutil
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from .fixture import (
    CHILD_MODEL,
    DEPLOY_TARGET,
    DUPLICATED_KEY_TEST,
    OrchestrationFixture,
    dbt_executable,
    requires_orchestration,
)
from .harness import load_definitions, materialize

pytestmark = requires_orchestration

#: What only a component's assets carry: where the component file is.
_COMPONENT_ONLY_METADATA = frozenset({"dagster/component_origin"})


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _eject(fixture: OrchestrationFixture) -> dict[str, Any]:
    """Eject and apply, as `dex transform orchestration eject` then `dex
    transform apply` do, and write the manifest a deployment's build writes."""

    from exmergo_dex_core.engine import DexEngine

    engine = DexEngine.from_repo(fixture.root)
    result = engine.orchestration("eject")
    applied = engine.apply(result.plan_id)
    assert not applied.conflicts
    subprocess.run(  # noqa: S603
        [dbt_executable(), "parse", "--target", DEPLOY_TARGET],
        cwd=fixture.dbt_dir,
        check=True,
        capture_output=True,
    )
    return result.data()["eject"]


def _reference_paths(spec) -> list[str]:
    """The files an asset's code references name (#1754), from the fixture's
    ``demo_project`` folder down, so the two copies compare; less the
    component's own defs.yaml, which only a component's assets reference. A
    reference into the component's state copy keeps its extra folders, and
    differs."""

    value = spec.metadata.get("dagster/code_references")
    if value is None:
        return []
    paths = []
    for reference in value.code_references:
        parts = Path(reference.file_path).parts
        if parts[-1] != "defs.yaml":
            paths.append("/".join(parts[parts.index("demo_project") :]))
    return paths


def _config_fields(assets_def) -> list[str]:
    """The run config fields an asset's op takes (#1740)."""

    schema = assets_def.op.config_schema
    fields = getattr(getattr(schema, "config_type", None), "fields", None) or {}
    return sorted(fields)


def _signature(definitions) -> dict[str, Any]:
    """What the acceptance compares: each asset's key, dependencies, condition,
    freshness policy and the rest of its spec, and each check's blocking."""

    assets: dict[str, Any] = {}
    for assets_def in definitions.assets:
        if assets_def.is_observable:
            # The component's observed sources (#1729): the observation sensor
            # and its assets are not carried, as the marker says.
            continue
        for spec in assets_def.specs:
            assets[spec.key.to_user_string()] = {
                "deps": sorted(dep.asset_key.to_user_string() for dep in spec.deps),
                "automation_condition": spec.automation_condition,
                "freshness_policy": spec.freshness_policy,
                "group_name": spec.group_name,
                "kinds": spec.kinds,
                "tags": spec.tags,
                "owners": spec.owners,
                "description": spec.description,
                "metadata": sorted(set(spec.metadata) - _COMPONENT_ONLY_METADATA),
                "code_references": _reference_paths(spec),
                # Partitioned apart, backfilled in a single run (#1738).
                "partitions_def": assets_def.partitions_def,
                "backfill_policy": assets_def.backfill_policy,
                # The first full refresh's run config (#1740).
                "run_config": _config_fields(assets_def),
            }
        for check in assets_def.check_specs:
            assets[f"{check.asset_key.to_user_string()}:{check.name}"] = {
                "blocking": check.blocking
            }
    return assets


def _differences(left: dict[str, Any], right: dict[str, Any]) -> list[str]:
    found = [f"only one side has {key}" for key in sorted(set(left) ^ set(right))]
    for key in sorted(set(left) & set(right)):
        for field, value in left[key].items():
            if right[key].get(field) != value:
                found.append(f"{key}: {field}")
    return found


@pytest.fixture(scope="module")
def pair(built, tmp_path_factory):
    """Per variant: the component's definitions, and the same fixture's after
    the eject."""

    cache: dict[str, tuple[Any, OrchestrationFixture, Any]] = {}

    def _pair(name: str):
        if name not in cache:
            fixture = built(name)
            component = load_definitions(fixture)
            ejected = _copy(fixture, tmp_path_factory.mktemp(f"eject-{name}"))
            _eject(ejected)
            cache[name] = (component, ejected, load_definitions(ejected))
        return cache[name]

    return _pair


# the acceptance: the same assets and conditions


def test_the_ejected_location_partitions_the_same_model(pair):
    """The pair to the comparison below, for partitions (#1738): the ejected
    location builds the partitioned model apart, daily and single-run, as the
    component does, and the rest unpartitioned."""

    import dagster as dg

    from .fixture import INCREMENTAL_MODEL

    _, _, ejected = pair("partitioned")
    by_key = {
        key.to_user_string(): assets_def
        for assets_def in ejected.assets
        for key in assets_def.keys
    }
    own = by_key[INCREMENTAL_MODEL]
    assert isinstance(own.partitions_def, dg.DailyPartitionsDefinition)
    assert own.backfill_policy == dg.BackfillPolicy.single_run()
    assert by_key["stg_shipments"].partitions_def is None


@pytest.mark.parametrize(
    "variant_name",
    ["scheduled", "scheduled_error", "versioned", "owned", "partitioned"],
)
def test_the_ejected_location_has_the_components_assets_and_conditions(
    pair, variant_name
):
    component, _, ejected = pair(variant_name)
    assert _differences(_signature(component), _signature(ejected)) == []


def test_a_module_applying_something_else_is_caught(pair, tmp_path):
    # The break case: the ejected module with the ignore over unobserved sources
    # taken out. Every on_cron model's condition then differs, and the
    # comparison has to say so.
    component, fixture, _ = pair("scheduled")
    edited = _copy(fixture, tmp_path)
    module = next(edited.orchestration_dir.rglob("dex_dbt_assets.py"))
    text = module.read_text(encoding="utf-8")
    needle = "return condition if unobserved is None else condition.ignore(unobserved)"
    assert needle in text
    module.write_text(text.replace(needle, "return condition"), encoding="utf-8")
    found = _differences(_signature(component), _signature(load_definitions(edited)))
    assert "stg_orders: automation_condition" in found
    assert f"{CHILD_MODEL}: automation_condition" in found


def test_an_error_severity_test_blocks_after_the_eject_as_before(pair):
    component, _, ejected = pair("scheduled_error")
    for definitions in (component, ejected):
        checks = {
            check.name: check.blocking
            for assets_def in definitions.assets
            for check in assets_def.check_specs
        }
        assert checks[DUPLICATED_KEY_TEST] is True


def test_the_ejected_location_refuses_a_never_built_partitioned_run(
    pair, monkeypatch: pytest.MonkeyPatch
):
    """The ejected module applies the first full refresh's rule (#1740), from
    the same code as the component: a never-built partitioned model's run
    without the flag fails before dbt builds; with the flag over the whole
    range it builds every partition."""

    from .fixture import INCREMENTAL_MODEL
    from .partition_runs import (
        builds,
        failure,
        materialized,
        partition_count,
        record_invocations,
        relation_reads,
        run,
        whole_range,
    )

    _, _, ejected = pair("partitioned")
    assert "full_refresh" in _config_fields(
        next(
            a
            for a in ejected.assets
            if any(k.to_user_string() == INCREMENTAL_MODEL for k in a.keys)
        )
    )
    assert materialize(ejected, ["stg_shipments"]).success
    started = record_invocations(monkeypatch)

    never = run(ejected, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

    assert not never.success
    assert "never built" in failure(never)
    assert len(relation_reads(started)) == 1
    assert builds(started) == []
    from dagster._core.test_utils import freeze_time
    from dagster._time import get_current_datetime

    with freeze_time(get_current_datetime()):
        first, last = whole_range(ejected, INCREMENTAL_MODEL)
        full = run(ejected, INCREMENTAL_MODEL, first, last, full_refresh=True)
    assert full.success, failure(full)
    (build,) = builds(started)
    assert "--full-refresh" in build
    assert len(materialized(full, INCREMENTAL_MODEL)) == partition_count(
        ejected, INCREMENTAL_MODEL, first, last
    )


def test_the_ejected_location_reads_relations_under_its_job_environment(
    built, tmp_path, monkeypatch: pytest.MonkeyPatch
):
    """The ejected module applies the read's job environment (#1921), from
    the same code as the component: with the profile's schema named from
    ``env_var('ORCHESTRATOR', 'local')``, a never-built partitioned run is
    refused naming the flag and the whole range, and after the whole-range
    full refresh builds the model where the build writes (``dagster``), one
    partition proceeds. The read carries the run's id as ``JOB_RUN_ID``."""

    import os

    from .fixture import INCREMENTAL_MODEL
    from .partition_runs import (
        builds,
        failure,
        materialized,
        record_invocation_environments,
        relation_exists,
        relation_reads,
        run,
        schema_from_orchestrator,
        whole_range,
    )

    monkeypatch.delenv("ORCHESTRATOR", raising=False)
    monkeypatch.delenv("JOB_RUN_ID", raising=False)
    fixture = _copy(built("partitioned"), tmp_path)
    # The copy holds no warehouse file of its own: give it the original's,
    # then name its schema from the orchestrator.
    shutil.copyfile(built("partitioned").warehouse, fixture.warehouse)
    schema_from_orchestrator(fixture)
    _eject(fixture)
    ejected = load_definitions(fixture)
    assert materialize(ejected, ["stg_shipments"]).success
    assert not relation_exists(fixture, "dagster", INCREMENTAL_MODEL)
    assert not relation_exists(fixture, "local", INCREMENTAL_MODEL)
    first, last = whole_range(ejected, INCREMENTAL_MODEL)
    started = record_invocation_environments(monkeypatch)

    never = run(ejected, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

    assert not never.success
    message = failure(never)
    assert "never built" in message
    assert "full_refresh: true" in message
    assert f"{first}...{last}" in message
    (read,) = [(args, env) for args, env in started if relation_reads([args])]
    assert read[1] == {"ORCHESTRATOR": "dagster", "JOB_RUN_ID": never.run_id}
    assert builds([args for args, _env in started]) == []
    assert "ORCHESTRATOR" not in os.environ
    assert "JOB_RUN_ID" not in os.environ

    started.clear()
    full = run(ejected, INCREMENTAL_MODEL, first, last, full_refresh=True)
    assert full.success, failure(full)
    assert relation_exists(fixture, "dagster", INCREMENTAL_MODEL)
    assert not relation_exists(fixture, "local", INCREMENTAL_MODEL)

    started.clear()
    one = run(ejected, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

    assert one.success, failure(one)
    assert materialized(one, INCREMENTAL_MODEL) == ["2026-03-05"]
    (read,) = [(args, env) for args, env in started if relation_reads([args])]
    assert read[1] == {"ORCHESTRATOR": "dagster", "JOB_RUN_ID": one.run_id}
    assert "ORCHESTRATOR" not in os.environ
    assert "JOB_RUN_ID" not in os.environ


def test_the_ejected_location_runs_dbt_under_the_components_pool(
    pair, tmp_path, monkeypatch
):
    """The pool and its guard (#1753), on both dbt assets, the partitioned
    model's relation check included: an instance that does not hold the limit
    refuses each run before dbt starts. The pair: one that holds it builds."""

    from .fixture import INCREMENTAL_MODEL
    from .harness import persistent_instance
    from .partition_runs import failure, record_invocations, run

    component, _, ejected = pair("partitioned")

    def pools(definitions) -> dict[str, str | None]:
        return {
            key.to_user_string(): a.op.pool
            for a in definitions.assets
            if not a.is_observable
            for key in a.keys
        }

    assert set(pools(ejected).values()) == {"dex/duckdb"}
    assert pools(ejected) == pools(component)
    started = record_invocations(monkeypatch)
    with persistent_instance(tmp_path / "none", pools={}) as instance:
        whole = materialize(ejected, ["stg_shipments"], instance)
        day = run(
            ejected, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05", instance=instance
        )
        assert not whole.success and not day.success
        assert "dagster instance concurrency set dex/duckdb 1" in failure(day)
    assert started == []
    with persistent_instance(tmp_path / "held") as instance:
        assert materialize(ejected, ["stg_shipments"], instance).success
    assert len(started) == 1


def test_the_ejected_location_materializes(pair):
    _, _, ejected = pair("scheduled")
    run = materialize(ejected, ["stg_orders"])
    assert run.success
    assert run.materialized == ("stg_orders",)


# what the eject leaves


def test_the_component_file_is_gone_and_the_project_is_marked(pair):
    import yaml

    _, fixture, _ = pair("scheduled")
    assert not fixture.defs_yaml.exists()
    assert (fixture.defs_yaml.parent / "dex_dbt_assets.py").is_file()
    marker = yaml.safe_load(
        (fixture.orchestration_dir / "dex_ejected.yml").read_text(encoding="utf-8")
    )
    assert marker["ejected_from"] == "exmergo_dex_core.dagster.DexDbtProjectComponent"
    assert "diagnosis_sensor" in marker["not_carried"]
    assert "observation_sensor" in marker["not_carried"]


def test_a_second_eject_is_refused(pair):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform.orchestration_eject import EjectError

    _, fixture, _ = pair("scheduled")
    with pytest.raises(EjectError) as raised:
        DexEngine.from_repo(fixture.root).orchestration("eject")
    assert raised.value.code == "already_ejected"
