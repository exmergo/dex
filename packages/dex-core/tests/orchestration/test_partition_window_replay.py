"""Replaying one partition through Dagster, with the window rewrite applied (#1739).

Real Dagster and real dbt over the fixture's demo warehouse, in-process: opt-in
with ``DEX_TEST_ORCHESTRATION=1``. The window arm selects one partition's rows
whole on every run, so a partition run again (a retry, a backfill over a day
already loaded) selects them again. Read from the warehouse, never from Dex's
own objects:

- with ``delete+insert`` and a ``unique_key`` (the case the plan admits), a day
  materialized twice holds the day's source rows after each run, a late row
  landed inside that day included, which the watermark alone never loads;
- under ``append`` (the case the plan refuses, written by hand), the same day
  run again holds its rows twice.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any

import pytest

from .fixture import INCREMENTAL_MODEL, requires_orchestration
from .harness import load_definitions, materialize, query
from .partition_runs import run, whole_range

pytestmark = requires_orchestration

SOURCE = "main.stg_shipments"
MODEL = f"main.{INCREMENTAL_MODEL}"


def _run_day(definitions: Any, day: date) -> Any:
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
                ASSET_PARTITION_RANGE_START_TAG: day.isoformat(),
                ASSET_PARTITION_RANGE_END_TAG: day.isoformat(),
            },
        )


def _in_day(fixture: Any, relation: str, day: date) -> int:
    after = day + timedelta(days=1)
    ((count,),) = query(
        fixture,
        f"select count(*) from {relation} "  # noqa: S608 - the test's own literals
        f"where loaded_at >= '{day.isoformat()}' and loaded_at < '{after.isoformat()}'",
    )
    return int(count)


def _a_whole_day(fixture: Any) -> date:
    """A day the demo's shipments cover from midnight to midnight: the one
    after the first loaded."""

    ((first,),) = query(fixture, f"select min(loaded_at) from {SOURCE}")  # noqa: S608
    return first.date() + timedelta(days=1)


def _land_late(fixture: Any, day: date) -> None:
    """A shipment loaded inside ``day``, after the model's watermark has
    passed it: a late arrival the watermark alone never loads."""

    import duckdb

    with duckdb.connect(str(fixture.warehouse)) as connection:
        connection.execute(  # the test's own literals
            "insert into main.shipments select 'shp_late', carrier, parcels, "  # noqa: S608
            f"shipped_at, timestamp '{day.isoformat()} 12:34:56' "
            "from main.shipments limit 1"
        )


def _replayed(
    built: Any, variant: str, *, clean: bool = True
) -> tuple[int, int, int, int]:
    """The day's rows in the model after it is materialized, then twice more
    with a late row landed in it between, and the source's rows in the day.
    ``clean`` holds each run to success; under ``append`` the duplicated key
    fails the model's unique check, which is the point."""

    fixture = built(variant)
    definitions = load_definitions(fixture)
    assert materialize(definitions, ["stg_shipments"]).success
    day = _a_whole_day(fixture)
    # The model was never built, so its first run is its first full refresh:
    # the whole range with the run config's flag (#1740), the full program.
    from .partition_runs import frozen_clock

    with frozen_clock():
        start, end = whole_range(definitions, INCREMENTAL_MODEL)
        assert run(
            definitions, INCREMENTAL_MODEL, start, end, full_refresh=True
        ).success
    loaded = _in_day(fixture, MODEL, day)
    _land_late(fixture, day)
    first = _run_day(definitions, day)
    assert first.success or not clean
    once = _in_day(fixture, MODEL, day)
    second = _run_day(definitions, day)
    assert second.success or not clean
    twice = _in_day(fixture, MODEL, day)
    return loaded, once, twice, _in_day(fixture, SOURCE, day)


def test_a_day_run_twice_holds_its_source_rows_under_delete_insert(built) -> None:
    loaded, once, twice, source = _replayed(built, "partitioned_window")

    assert loaded > 0
    # The window loaded the late row the watermark would have skipped...
    assert once == source == loaded + 1
    # ...and the day's count did not move when it ran again.
    assert twice == once


def test_a_day_run_twice_under_append_holds_its_rows_twice(built) -> None:
    loaded, once, twice, source = _replayed(
        built, "partitioned_window_append", clean=False
    )

    assert loaded > 0 and source == loaded + 1
    assert once == loaded + source
    assert twice == once + source


@pytest.mark.parametrize("variant", ["partitioned_window"])
def test_the_variant_is_the_rewrite_the_plan_writes(built, variant) -> None:
    from exmergo_dex_core.transform import partition_window as pw

    fixture = built(variant)
    sql = (fixture.dbt_dir / "models" / "marts" / f"{INCREMENTAL_MODEL}.sql").read_text(
        encoding="utf-8"
    )
    assert pw.nested_shape(sql) is not None
    files = {f"models/marts/{INCREMENTAL_MODEL}.sql": sql}
    path = f"models/marts/{INCREMENTAL_MODEL}.sql"
    assert pw.replay_refusal(files, path, INCREMENTAL_MODEL, "duckdb") == (None, None)
    refused, _ = pw.replay_refusal(
        {path: sql.replace("'delete+insert'", "'append'")},
        path,
        INCREMENTAL_MODEL,
        "duckdb",
    )
    assert refused is not None
