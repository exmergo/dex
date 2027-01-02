"""The first full refresh of a partitioned model, through Dagster (#1740).

Real Dagster and real dbt over the fixture's demo warehouse, in-process: opt-in
with ``DEX_TEST_ORCHESTRATION=1``. Each acceptance is a pair: a case built to
break the guarantee, which must fail, and one built to hold it, which must
pass. Every reading is what Dagster, dbt or the warehouse did.

- **The flag.** A partitioned run with ``full_refresh`` over the whole range
  passes ``--full-refresh`` and materializes every partition. The same flag
  over a narrower range fails before dbt, naming the range.
- **A never-built model.** A partitioned run of a never-built model without
  the flag fails before dbt, naming the flag. With the model built, the same
  run proceeds.
- A job of checks, with no partition, reads no relation and passes no flag.
"""

from __future__ import annotations

import pytest

from .fixture import INCREMENTAL_MODEL, PARTITIONS_START, requires_orchestration
from .harness import load_definitions, materialize, row_count, run_results
from .partition_runs import (
    builds,
    dbt_args_since,
    drop_relation,
    failure,
    frozen_clock,
    materialized,
    partition_count,
    record_invocations,
    relation_exists,
    relation_reads,
    run,
    whole_range,
)

pytestmark = requires_orchestration

SCHEMA = "main"


@pytest.fixture(scope="module")
def partitioned(built):
    """The ``partitioned`` variant, loaded, with the model's parent built and
    the model itself never built."""

    fixture = built("partitioned")
    definitions = load_definitions(fixture)
    assert materialize(definitions, ["stg_shipments"]).success
    assert not relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL)
    return fixture, definitions


@pytest.fixture
def never_built(partitioned):
    """The loaded ``partitioned`` variant with the model's relation absent,
    whatever case ran before: the cases share one project, and a run that
    builds the model would otherwise turn a never-built case into a built
    one."""

    fixture, definitions = partitioned
    drop_relation(fixture, SCHEMA, INCREMENTAL_MODEL)
    assert not relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL)
    return fixture, definitions


def test_a_never_built_model_without_the_flag_fails_before_dbt(
    never_built, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture, definitions = never_built
    started = record_invocations(monkeypatch)

    with frozen_clock():
        result = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")
        first, last = whole_range(definitions, INCREMENTAL_MODEL)

    assert not result.success
    # dbt read the relation, and built nothing: no `dbt build` started and no
    # relation was created.
    assert len(relation_reads(started)) == 1
    assert builds(started) == []
    assert not relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL)
    message = failure(result)
    assert "never built" in message
    assert "full_refresh: true" in message
    assert f"{first}...{last}" in message


def test_a_view_in_the_models_place_without_the_flag_fails_before_dbt(
    never_built, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    fixture, definitions = never_built
    name = f"{SCHEMA}.{INCREMENTAL_MODEL}"
    with duckdb.connect(str(fixture.warehouse)) as connection:
        connection.execute(f"create view {name} as select 1 as id")
    try:
        started = record_invocations(monkeypatch)
        with frozen_clock():
            result = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

        assert not result.success
        assert len(relation_reads(started)) == 1
        assert builds(started) == []
        assert f"{INCREMENTAL_MODEL} (is a view)" in failure(result)
    finally:
        with duckdb.connect(str(fixture.warehouse)) as connection:
            connection.execute(f"drop view if exists {name}")


@pytest.mark.parametrize(
    "where", ["one_at_the_start", "one_at_the_end", "all_but_the_latest"]
)
def test_the_flag_over_a_narrower_range_fails_before_dbt(
    never_built, monkeypatch: pytest.MonkeyPatch, where: str
) -> None:
    import dagster as dg

    fixture, definitions = never_built
    started = record_invocations(monkeypatch)

    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        keys = dg.DailyPartitionsDefinition(
            start_date=PARTITIONS_START, timezone="UTC"
        ).get_partition_keys()
        assert (keys[0], keys[-1]) == (first, last)
        selected = {
            "one_at_the_start": (first, first),
            "one_at_the_end": (last, last),
            "all_but_the_latest": (first, keys[-2]),
        }[where]
        result = run(definitions, INCREMENTAL_MODEL, *selected, full_refresh=True)

    assert not result.success
    # Before any dbt at all: the range is judged on Dagster's definition alone.
    assert started == []
    message = failure(result)
    assert f"{selected[0]}...{selected[1]}" in message
    assert f"{first}...{last}" in message
    assert not relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL)


def test_the_flag_over_the_whole_range_full_refreshes_every_partition(
    never_built, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture, definitions = never_built
    started = record_invocations(monkeypatch)
    before = run_results(fixture.root)

    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        result = run(definitions, INCREMENTAL_MODEL, first, last, full_refresh=True)
        expected = partition_count(definitions, INCREMENTAL_MODEL, first, last)

    assert result.success, failure(result)
    assert len(relation_reads(started)) == 1
    (build,) = builds(started)
    assert "--full-refresh" in build
    # dbt says it ran a full refresh: its own run_results.json.
    ran = [a for a in dbt_args_since(fixture, before) if a.get("which") == "build"]
    assert ran and all(a.get("full_refresh") is True for a in ran)
    # Dagster recorded every partition, and the relation holds every row.
    assert len(materialized(result, INCREMENTAL_MODEL)) == expected
    assert relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL)
    assert row_count(fixture, f"{SCHEMA}.{INCREMENTAL_MODEL}") == row_count(
        fixture, f"{SCHEMA}.stg_shipments"
    )


def test_a_built_model_runs_one_partition_as_before(
    partitioned, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pair to the never-built case: the same run, the model built."""

    fixture, definitions = partitioned
    if not relation_exists(fixture, SCHEMA, INCREMENTAL_MODEL):
        with frozen_clock():
            first, last = whole_range(definitions, INCREMENTAL_MODEL)
            built = run(definitions, INCREMENTAL_MODEL, first, last, full_refresh=True)
        assert built.success, failure(built)
    started = record_invocations(monkeypatch)
    before = run_results(fixture.root)

    result = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

    assert result.success, failure(result)
    assert len(relation_reads(started)) == 1
    (build,) = builds(started)
    assert "--full-refresh" not in build
    ran = [a for a in dbt_args_since(fixture, before) if a.get("which") == "build"]
    assert ran and not any(a.get("full_refresh") for a in ran)
    assert materialized(result, INCREMENTAL_MODEL) == ["2026-03-05"]


def test_the_flag_is_no_setting_of_the_unpartitioned_assets(partitioned) -> None:
    """The partitioned assets take ``full_refresh`` as run config; the rest of
    the project takes none of it."""

    from .partition_runs import assets_def

    _fixture, definitions = partitioned
    own = assets_def(definitions, INCREMENTAL_MODEL)
    rest = assets_def(definitions, "stg_shipments")
    assert "full_refresh" in own.op.config_schema.config_type.fields
    schema = rest.op.config_schema
    fields = getattr(getattr(schema, "config_type", None), "fields", None) or {}
    assert "full_refresh" not in fields


def test_a_job_of_checks_reads_no_relation_and_passes_no_flag(
    built, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A job of checks reaches the partitioned asset with no partition: the
    flag and the relation check never apply to it."""

    from .harness import run_job

    fixture = built("partitioned_cadenced")
    definitions = load_definitions(fixture)
    assert materialize(definitions, ["stg_shipments"]).success
    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        assert run(
            definitions, INCREMENTAL_MODEL, first, last, full_refresh=True
        ).success
    (name,) = (
        j.name for j in definitions.jobs or () if j.name.startswith("dex_scheduled")
    )
    started = record_invocations(monkeypatch)

    ran = run_job(definitions, name)

    assert ran.success
    assert ran.materialized == ()
    assert started
    assert relation_reads(started) == []
    assert all("--full-refresh" not in args for args in started)
