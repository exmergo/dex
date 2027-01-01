"""A model on a cron that reads a dbt seed or a snapshot is built at its tick
(#2257), on the Dex component and on the project it ejects to.

Nothing can name a seed or a snapshot in ``dex_schedule.yml``, so nothing updated
either, and Dagster's ``on_cron`` waited for ever. A seed is ignored, and a
snapshot runs with the models that read it. Each test here runs on both code
locations, over the same dbt project: real dbt and real Dagster, in-process. The
rule's smaller cases (partitions, a late load, a failing test) are in
``test_cron_inputs_contract.py``, which needs no dbt.

Each mart has a staging model of its own, since two marts that share one hide
each other's conditions.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from .fixture import (
    GRAPH,
    SCHEDULE_TEXT,
    OrchestrationFixture,
    requires_orchestration,
)
from .harness import load_definitions, materialize, row_count
from .test_eject import _copy, _eject

pytestmark = requires_orchestration

ON_CRON = '    trigger: on_cron\n    cron: "0 5 * * *"\n    tz: UTC\n'
DOWNSTREAM = "    trigger: downstream\n"
SHIPMENTS = "shop/shipments"

#: Each model's SQL and entry (an ephemeral model has none).
MODELS = {
    "seed_mart": ("select id from {{ ref('codes') }}", ON_CRON),
    "stg_codes": ("select id from {{ ref('codes_staged') }}", DOWNSTREAM),
    "staged_mart": ("select id from {{ ref('stg_codes') }}", ON_CRON),
    "inline_codes": (
        "{{ config(materialized='ephemeral') }}\nselect id from {{ ref('codes') }}",
        None,
    ),
    "inline_mart": ("select id from {{ ref('inline_codes') }}", ON_CRON),
    "stg_plain": ("select 1 as id", DOWNSTREAM),
    "history_mart": ("select id from {{ ref('plain_history') }}", ON_CRON),
    "stg_landed": (
        "select shipment_id as id from {{ source('shop', 'shipments') }}",
        DOWNSTREAM,
    ),
    "landed_mart": ("select id from {{ ref('landed_history') }}", ON_CRON),
}
SEEDS = ("codes", "codes_staged")
SNAPSHOTS = {"plain_history": "stg_plain", "landed_history": "stg_landed"}

#: What each mart's tick builds, in one run.
BUILT_TOGETHER = {
    "seed_mart": ("seed_mart",),
    "staged_mart": ("stg_codes", "staged_mart"),
    "inline_mart": ("inline_mart",),
    "history_mart": ("stg_plain", "plain_history", "history_mart"),
    "landed_mart": ("stg_landed", "landed_history", "landed_mart"),
}


def _write(fixture: OrchestrationFixture) -> None:
    entries = ""
    for name, (sql, entry) in MODELS.items():
        path = fixture.dbt_dir / "models" / "marts" / f"{name}.sql"
        path.write_text(sql + "\n", encoding="utf-8")
        if entry is not None:
            entries += f"  - model: {name}\n{entry}"
    for folder in ("seeds", "snapshots"):
        (fixture.dbt_dir / folder).mkdir(exist_ok=True)
    for seed in SEEDS:
        (fixture.dbt_dir / "seeds" / f"{seed}.csv").write_text(
            "id\n1\n2\n", encoding="utf-8"
        )
    for snapshot, model in SNAPSHOTS.items():
        (fixture.dbt_dir / "snapshots" / f"{snapshot}.sql").write_text(
            f"{{% snapshot {snapshot} %}}\n"
            "{{ config(unique_key='id', strategy='check', check_cols=['id']) }}\n"
            f"select id from {{{{ ref('{model}') }}}}\n"
            "{% endsnapshot %}\n",
            encoding="utf-8",
        )
    fixture.schedule.write_text(SCHEDULE_TEXT + entries, encoding="utf-8", newline="\n")


@pytest.fixture(scope="module")
def project(built) -> OrchestrationFixture:
    """The ``scheduled`` fixture with the models, seeds and snapshots above. Its
    own warehouse is the one both locations build into."""

    fixture = built("scheduled")
    _write(fixture)
    return fixture


@pytest.fixture(scope="module", params=["component", "ejected"])
def location(request, project, tmp_path_factory) -> Any:
    import dagster as dg

    if request.param == "component":
        return load_definitions(project)
    ejected = _copy(project, tmp_path_factory.mktemp("ejected"))
    _eject(ejected)

    # The eject does not carry the component's observed sources, so an ejected
    # project defines its own.
    @dg.observable_source_asset(key=dg.AssetKey.from_user_string(SHIPMENTS))
    def shipments() -> Any:
        return dg.DataVersion("never run")

    return dg.Definitions.merge(
        load_definitions(ejected), dg.Definitions(assets=[shipments])
    )


@pytest.mark.parametrize("mart", BUILT_TOGETHER)
def test_a_mart_below_a_seed_or_a_snapshot_is_built_at_every_tick(location, mart: str):
    """Four days. The seeds are never loaded, and ``shipments``, which the
    schedule observes, lands at 04:30, before the tick. One evaluation that
    requests several assets is one run of them."""

    import dagster as dg

    together = BUILT_TOGETHER[mart]
    keys = [dg.AssetKey(name) for name in together]
    requested: list[tuple[str, ...]] = []
    with dg.DagsterInstance.ephemeral() as instance:
        # Dagster knows what changed from its first evaluation on.
        cursor = dg.evaluate_automation_conditions(
            defs=location,
            instance=instance,
            asset_selection=dg.AssetSelection.assets(*keys),
            evaluation_time=datetime(2026, 1, 4, 12, 0, tzinfo=UTC),
        ).cursor
        for day in range(5, 9):
            instance.report_runless_asset_event(
                dg.AssetObservation(
                    dg.AssetKey.from_user_string(SHIPMENTS),
                    tags={"dagster/data_version": f"day {day}"},
                )
            )
            for hour, minute in ((4, 40), (4, 50), (5, 1), (5, 10), (5, 20)):
                result = dg.evaluate_automation_conditions(
                    defs=location,
                    instance=instance,
                    asset_selection=dg.AssetSelection.assets(*keys),
                    evaluation_time=datetime(2026, 1, day, hour, minute, tzinfo=UTC),
                    cursor=cursor,
                )
                cursor = result.cursor
                names = tuple(
                    name
                    for name, key in zip(together, keys, strict=True)
                    if result.get_num_requested(key)
                )
                if names:
                    assert (hour, minute) == (5, 1)
                    requested.append(names)
                for name in names:
                    instance.report_runless_asset_event(
                        dg.AssetMaterialization(dg.AssetKey(name))
                    )
    assert requested == [together] * 4


def test_the_run_a_tick_requests_builds_the_snapshot_before_its_mart(location, project):
    run = materialize(location, BUILT_TOGETHER["history_mart"])
    assert run.success
    assert run.materialized == tuple(sorted(BUILT_TOGETHER["history_mart"]))
    assert row_count(project, "history_mart") == 1


def test_a_mart_over_a_seed_builds_once_the_seed_is_loaded(location, project):
    assert materialize(location, ["codes"]).success
    run = materialize(location, ["seed_mart"])
    assert run.success
    assert run.materialized == ("seed_mart",)
    assert row_count(project, "seed_mart") == 2


def test_the_graph_file_names_a_models_seed_and_keeps_the_sources_apart(project):
    load_definitions(project, refresh=False)
    graph = json.loads((project.orchestration_dir / GRAPH).read_text(encoding="utf-8"))
    assert graph["ignored_sources"] == ["shop/order_items", "shop/orders"]
    ignored = {asset["key"]: asset["ignored_deps"] for asset in graph["assets"]}
    assert ignored["seed_mart"] == ["codes"]
    assert ignored["history_mart"] == []
