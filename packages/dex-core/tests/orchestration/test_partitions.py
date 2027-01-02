"""Time partitions for incremental models, through Dagster (#1738).

Real Dagster and real dbt over the fixture's demo warehouse, in-process: opt-in
with ``DEX_TEST_ORCHESTRATION=1``. Each acceptance is a pair: a case built to
break the guarantee, which must fail, and one built to hold it, which must
pass.

- A model whose schedule entry carries ``partitions`` is its own dbt assets,
  partitioned by day in UTC and backfilled in a single run; the rest of the
  project stays unpartitioned.
- A 90-day backfill is one dbt build, passed the whole window as
  ``min_date`` and ``max_date``; a one-day materialization passes that day.
  Each partitioned run reads its relation first (#1740), so the model is built
  once with ``full_refresh`` over the whole range before these runs.
- ``partitions`` on a model dbt materializes as a table refuses the load,
  naming the entry.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import Any

import pytest

from .fixture import INCREMENTAL_MODEL, PARTITIONS_START, requires_orchestration
from .harness import FixtureLoadError, load_definitions, materialize
from .partition_runs import builds, frozen_clock, relation_reads, whole_range
from .partition_runs import run as run_range

pytestmark = requires_orchestration


@pytest.fixture(scope="module")
def partitioned(built):
    """The ``partitioned`` variant, loaded, with the model's parent built on
    the deployment's target so a partitioned run has rows to read, and the
    model's first full refresh run (#1740)."""

    fixture = built("partitioned")
    definitions = load_definitions(fixture)
    parent = materialize(definitions, ["stg_shipments"])
    assert parent.success
    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        assert run_range(
            definitions, INCREMENTAL_MODEL, first, last, full_refresh=True
        ).success
    return fixture, definitions


def _assets_def(definitions: Any, name: str) -> Any:
    import dagster as dg

    key = dg.AssetKey(name)
    (found,) = (
        a
        for a in definitions.assets or ()
        if isinstance(a, dg.AssetsDefinition) and key in a.keys
    )
    return found


def test_the_partitioned_model_is_its_own_daily_assets(partitioned) -> None:
    import dagster as dg

    _fixture, definitions = partitioned
    own = _assets_def(definitions, INCREMENTAL_MODEL)
    rest = _assets_def(definitions, "stg_shipments")

    assert own is not rest
    assert own.keys == {dg.AssetKey(INCREMENTAL_MODEL)}
    assert isinstance(own.partitions_def, dg.DailyPartitionsDefinition)
    assert own.partitions_def.timezone == "UTC"
    assert own.partitions_def.start.date().isoformat() == PARTITIONS_START
    assert own.backfill_policy == dg.BackfillPolicy.single_run()
    # The break case: the rest of the project carries no partitions.
    assert rest.partitions_def is None
    assert dg.AssetKey(INCREMENTAL_MODEL) not in rest.keys


def test_the_partitioned_model_keeps_its_tests_as_checks(partitioned) -> None:
    _fixture, definitions = partitioned
    own = _assets_def(definitions, INCREMENTAL_MODEL)
    rest = _assets_def(definitions, "stg_shipments")

    mine = {spec.name for spec in own.check_specs}
    assert any("unique" in name and "shipment_id" in name for name in mine)
    assert all(
        spec.asset_key.to_user_string() != INCREMENTAL_MODEL
        for spec in rest.check_specs
    )


def _record_invocations(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """Every dbt command line the component starts, in order."""

    from dagster_dbt import DbtCliResource

    started: list[list[str]] = []
    cli = DbtCliResource.cli

    def recording(self, args, *rest, **kwargs):
        started.append(list(args))
        return cli(self, args, *rest, **kwargs)

    monkeypatch.setattr(DbtCliResource, "cli", recording)
    return started


def _window(args: list[str]) -> dict[str, str]:
    (at,) = (i for i, arg in enumerate(args) if arg == "--vars")
    return json.loads(args[at + 1])


def _run(definitions: Any, first: str, last: str) -> Any:
    import dagster as dg
    from dagster._core.storage.tags import (
        ASSET_PARTITION_RANGE_END_TAG,
        ASSET_PARTITION_RANGE_START_TAG,
    )

    job = definitions.resolve_implicit_global_asset_job_def().get_subset(
        asset_selection={dg.AssetKey(INCREMENTAL_MODEL)}
    )
    with dg.DagsterInstance.ephemeral() as instance:
        return job.execute_in_process(
            instance=instance,
            raise_on_error=False,
            tags={
                ASSET_PARTITION_RANGE_START_TAG: first,
                ASSET_PARTITION_RANGE_END_TAG: last,
            },
        )


def test_a_90_day_backfill_is_one_dbt_invocation(
    partitioned, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fixture, definitions = partitioned
    started = _record_invocations(monkeypatch)
    first = date.fromisoformat(PARTITIONS_START)
    last = first + timedelta(days=89)

    result = _run(definitions, first.isoformat(), last.isoformat())

    assert result.success
    assert len(relation_reads(started)) == 1
    (build,) = builds(started)
    assert _window(build) == {
        "max_date": (last + timedelta(days=1)).isoformat(),
        "min_date": first.isoformat(),
    }
    materialized = [
        event
        for event in result.get_asset_materialization_events()
        if event.asset_key.to_user_string() == INCREMENTAL_MODEL
    ]
    assert len(materialized) == 90


def test_one_day_passes_that_days_window(
    partitioned, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fixture, definitions = partitioned
    started = _record_invocations(monkeypatch)

    result = _run(definitions, "2026-03-05", "2026-03-05")

    assert result.success
    (build,) = builds(started)
    assert _window(build) == {"max_date": "2026-03-06", "min_date": "2026-03-05"}


def test_an_unpartitioned_run_passes_no_window(
    partitioned, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dagster as dg

    _fixture, definitions = partitioned
    started = _record_invocations(monkeypatch)
    job = definitions.resolve_implicit_global_asset_job_def().get_subset(
        asset_selection={dg.AssetKey("stg_shipments")}
    )
    with dg.DagsterInstance.ephemeral() as instance:
        result = job.execute_in_process(instance=instance, raise_on_error=False)

    assert result.success
    # No relation is read for an unpartitioned run (#1740).
    assert len(started) == 1
    assert "--vars" not in started[0]


def test_partitions_on_a_table_refuse_the_load(built) -> None:
    with pytest.raises(FixtureLoadError, match=INCREMENTAL_MODEL) as refused:
        load_definitions(built("partitioned_table"))

    assert "incremental" in str(refused.value)


def test_a_job_of_checks_reaches_a_partitioned_asset_with_no_partition(
    built, monkeypatch: pytest.MonkeyPatch
) -> None:
    """One scheduled-checks job (#1725) holds checks of a partitioned and an
    unpartitioned asset, and runs both with no partition key and no window."""

    from .fixture import PARTITIONED_SCHEDULED, UNPARTITIONED_SCHEDULED
    from .harness import run_job

    fixture = built("partitioned_cadenced")
    definitions = load_definitions(fixture)
    assert materialize(definitions, ["stg_shipments"]).success
    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        assert run_range(
            definitions, INCREMENTAL_MODEL, first, last, full_refresh=True
        ).success
    (name,) = (
        j.name for j in definitions.jobs or () if j.name.startswith("dex_scheduled")
    )
    started = _record_invocations(monkeypatch)

    run = run_job(definitions, name)

    assert run.success
    assert run.materialized == ()
    assert {c.check: c.passed for c in run.checks if c.dex_verify is None} == {
        PARTITIONED_SCHEDULED: True,
        UNPARTITIONED_SCHEDULED: True,
    }
    # Dex verify's scheduled checks (#1728) join the job, the partitioned
    # asset's declared grain among them, and run with no partition too.
    dex = [c for c in run.checks if c.dex_verify is not None]
    assert dex and all(c.passed for c in dex)
    assert any(
        c.asset == "fct_shipments" and c.dex_verify["kind"] == "grain" for c in dex
    )
    assert started and all("--vars" not in args for args in started)


def test_a_dev_build_builds_the_model_unpartitioned_and_says_so(built, tmp_path):
    """Dex's own build (``dev_build``) runs one selection in one run, which
    Dagster refuses across partitioned and unpartitioned assets: the
    partitioned model is built as plain ``dbt build`` builds it, with no
    window, and ``data.completion`` names it (#1738)."""

    from .build_through import applied_plan, build, by_model, copy_fixture
    from .build_through import schedule_edit as edit

    fixture = copy_fixture(built("partitioned"), tmp_path)
    text = fixture.schedule.read_text(encoding="utf-8")
    changed = text.replace(
        'cron: "0 5 * * *"\n    tz: Europe/Rome\n    freshness:',
        'cron: "15 5 * * *"\n    tz: Europe/Rome\n    freshness:',
        1,
    ).replace(
        f"  - model: {INCREMENTAL_MODEL}\n    trigger: downstream\n",
        f'  - model: {INCREMENTAL_MODEL}\n    trigger: on_cron\n    cron: "0 6 * * *"\n'
        "    tz: UTC\n",
        1,
    )
    assert changed.count("15 5") == 1 and 'cron: "0 6 * * *"\n    tz: UTC' in changed
    plan_id = applied_plan(fixture, edit(fixture, changed))

    result = build(fixture, plan_id)

    models = by_model(result.completion)
    assert models[INCREMENTAL_MODEL].status == "built", result.summary
    assert models["stg_shipments"].status == "built"
    assert result.completion.orchestration.partitions_not_exercised == [
        INCREMENTAL_MODEL
    ]


def test_a_dev_build_not_selecting_the_model_names_no_partitions(built, tmp_path):
    """The pair to the case above: a plan that selects only an unpartitioned
    model reports no partitioned model as unexercised, though the component
    loaded one."""

    from .build_through import applied_plan, build, by_model, copy_fixture
    from .build_through import schedule_edit as edit

    fixture = copy_fixture(built("partitioned"), tmp_path)
    text = fixture.schedule.read_text(encoding="utf-8")
    changed = text.replace(
        'cron: "0 5 * * *"\n    tz: Europe/Rome\n    freshness:',
        'cron: "15 5 * * *"\n    tz: Europe/Rome\n    freshness:',
        1,
    )
    assert changed != text
    result = build(fixture, applied_plan(fixture, edit(fixture, changed)))

    assert INCREMENTAL_MODEL not in by_model(result.completion)
    assert result.completion.orchestration.partitions_not_exercised is None


def test_the_partitioned_assets_keep_the_components_pool_and_tags(built) -> None:
    from .fixture import OP_TAGS, POOL

    definitions = load_definitions(built("partitioned_pooled"))
    own = _assets_def(definitions, INCREMENTAL_MODEL)
    rest = _assets_def(definitions, "stg_shipments")
    for assets_def in (own, rest):
        assert assets_def.op.pool == POOL
        assert {k: assets_def.op.tags.get(k) for k in OP_TAGS} == OP_TAGS
    # Each keeps its own dbt selection, never the other's.
    select = "dagster_dbt/select"
    assert own.op.tags.get(select) != rest.op.tags.get(select)


def test_the_window_merges_into_the_last_vars_dbt_reads() -> None:
    from exmergo_dex_core.dagster.ejected import with_window

    window = {"min_date": "2026-03-01", "max_date": "2026-03-02"}
    args = ["build", "--vars", '{"min_date": "x"}', "--vars", '{"keep": 1}']
    merged = with_window(args, window)
    assert merged[:3] == args[:3]
    assert json.loads(merged[4]) == {"keep": 1, **window}
    assert with_window(["build"], window)[1:] == [
        "--vars",
        json.dumps(window, sort_keys=True),
    ]


def test_vars_with_a_key_that_is_not_text_stay_yaml() -> None:
    import yaml

    from exmergo_dex_core.dagster.ejected import with_window

    window = {"min_date": "2026-03-01", "max_date": "2026-03-02"}
    merged = with_window(["--vars", "{rates: {1: one, default: other}}"], window)
    assert yaml.safe_load(merged[1]) == {
        "rates": {1: "one", "default": "other"},
        **window,
    }


def test_the_model_selector_reaches_no_seed_of_the_same_name() -> None:
    from exmergo_dex_core.dagster.ejected import selector_for_model

    assert (
        selector_for_model(["shop", "audit"]) == "fqn:shop.audi[t],resource_type:model"
    )
