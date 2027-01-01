"""The first full refresh's hostile inputs, through Dagster (#1740).

Real Dagster and real dbt over the fixture's demo warehouse, in-process: opt-in
with ``DEX_TEST_ORCHESTRATION=1``. Each case is read from what dbt, Dagster
and the warehouse did.

- **The macro.** A partitioned run whose project lacks ``dex_relations_exist``
  fails before dbt, naming it; the macro under another file name is found; a
  project macro of the same name is the project's: one raising inside dbt
  fails the run before dbt builds, one logging other lines around its answer
  is read.
- **The relation.** A model in a schema its project's ``generate_schema_name``
  names is read there, never in the default schema, and a relation written in
  another case is read as dbt reads it.
- **Two groups.** An hourly group beside the daily one judges a run's range
  against its own definition.
- **The build's own profile.** A component building under another profile
  (``cli_args: [build, --profile, other]``) has the relation read there too.
- **The build's job environment.** A profile naming its schema from
  ``env_var('ORCHESTRATOR', 'local')`` has the relation read where the build
  writes (``dagster``), under the run's ``JOB_RUN_ID`` (#1921).
"""

from __future__ import annotations

import pytest

from .fixture import (
    CUSTOM_SCHEMA,
    HOURLY_MODEL,
    INCREMENTAL_MODEL,
    OTHER_PROFILE,
    OTHER_SCHEMA,
    requires_orchestration,
)
from .harness import load_definitions, materialize, row_count
from .partition_runs import (
    builds,
    failure,
    frozen_clock,
    materialized,
    partition_count,
    record_invocation_environments,
    record_invocations,
    relation_exists,
    relation_reads,
    run,
    schema_from_orchestrator,
    whole_range,
)

pytestmark = requires_orchestration

#: The ``partitioned_schema`` model's asset key: dagster-dbt's carries the
#: model's custom schema.
SCHEMA_KEY = f"{CUSTOM_SCHEMA}/{INCREMENTAL_MODEL}"


@pytest.fixture(scope="module")
def loaded(built):
    """Per variant: the fixture and its definitions, the model's parent built."""

    cache: dict[str, tuple] = {}

    def _loaded(name: str):
        if name not in cache:
            fixture = built(name)
            definitions = load_definitions(fixture)
            assert materialize(definitions, ["stg_shipments"]).success
            cache[name] = (fixture, definitions)
        return cache[name]

    return _loaded


def _write(fixture, sql: str) -> None:
    """One statement on the warehouse, outside any run (DuckDB holds one
    writer, so the connection is closed before Dagster runs)."""

    import duckdb

    with duckdb.connect(str(fixture.warehouse)) as connection:
        connection.execute(sql)


# --- the macro ---------------------------------------------------------------------


def test_a_project_without_the_macro_fails_before_dbt(
    loaded, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture, definitions = loaded("partitioned_no_macro")
    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        for selected, full_refresh in (
            (("2026-03-05", "2026-03-05"), None),
            ((first, last), True),
        ):
            started = record_invocations(monkeypatch)
            result = run(
                definitions, INCREMENTAL_MODEL, *selected, full_refresh=full_refresh
            )

            assert not result.success
            assert started == []
            message = failure(result)
            assert "dex_relations_exist" in message
            assert "dex transform plan" in message
            assert "transform macro dex_relations_exist" in message
    assert not relation_exists(fixture, "main", INCREMENTAL_MODEL)


def test_a_raising_project_macro_fails_the_run_before_dbt_builds(
    loaded, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    fixture, definitions = loaded("partitioned_macro_raises")
    started = record_invocations(monkeypatch)
    capsys.readouterr()

    result = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")
    captured = capsys.readouterr()

    assert not result.success
    assert len(relation_reads(started)) == 1
    assert builds(started) == []
    message = failure(result)
    assert "dbt failed inside" in message
    # dbt's own words stay out of Dagster: neither the failure message nor the
    # step's stdout carries the macro's error text (#1913).
    assert "is broken" not in message
    assert "is broken" not in captured.out
    assert not relation_exists(fixture, "main", INCREMENTAL_MODEL)


def test_a_chatty_project_macro_is_read_among_its_other_lines(
    loaded, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The project's own macro of the name, logging a line that names the
    marker mid-line and one after its answer: its one answer line is read, and
    none of its log lines are echoed to stdout (#1913)."""

    fixture, definitions = loaded("partitioned_macro_chatty")
    started = record_invocations(monkeypatch)
    capsys.readouterr()
    never = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")
    captured = capsys.readouterr()
    assert not never.success
    assert "never built" in failure(never)
    assert builds(started) == []
    assert "DEX_RELATIONS_EXIST" not in captured.out
    assert "reading relations" not in captured.out
    assert "done reading" not in captured.out

    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        assert run(
            definitions, INCREMENTAL_MODEL, first, last, full_refresh=True
        ).success
    again = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")
    assert again.success, failure(again)
    assert relation_exists(fixture, "main", INCREMENTAL_MODEL)


# --- the relation ------------------------------------------------------------------


def test_a_model_in_a_custom_schema_is_read_there(
    loaded, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The macro under another file name; the model in the schema its
    project's ``generate_schema_name`` names, with a table of the model's name
    in the default schema as a decoy: the model is still never built."""

    fixture, definitions = loaded("partitioned_schema")
    _write(
        fixture,
        f"create or replace table main.{INCREMENTAL_MODEL} as "  # noqa: S608
        "select * from main.stg_shipments limit 0",
    )
    started = record_invocations(monkeypatch)

    never = run(definitions, SCHEMA_KEY, "2026-03-05", "2026-03-05")

    assert not never.success
    assert "never built" in failure(never)
    assert builds(started) == []
    assert not relation_exists(fixture, CUSTOM_SCHEMA, INCREMENTAL_MODEL)

    with frozen_clock():
        first, last = whole_range(definitions, SCHEMA_KEY)
        full = run(definitions, SCHEMA_KEY, first, last, full_refresh=True)
    assert full.success, failure(full)
    assert relation_exists(fixture, CUSTOM_SCHEMA, INCREMENTAL_MODEL)
    assert row_count(fixture, f"{CUSTOM_SCHEMA}.{INCREMENTAL_MODEL}") == row_count(
        fixture, "main.stg_shipments"
    )
    one = run(definitions, SCHEMA_KEY, "2026-03-05", "2026-03-05")
    assert one.success, failure(one)


def test_a_relation_written_in_another_case_is_read_as_dbt_reads_it(
    loaded, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The model's relation created in upper case, as Snowflake stores an
    unquoted name. The macro reads it through `adapter.get_relation`, the call
    dbt's own materialization reads it by, so the run follows dbt: DuckDB's
    adapter calls it an approximate match and stops, and the run stops before
    dbt builds, naming the command that reads dbt's error. A plain `dbt build`
    of the model stops on the same relation."""

    import subprocess

    from .fixture import DEPLOY_TARGET, dbt_executable

    fixture, definitions = loaded("partitioned_schema")
    _write(fixture, f"create schema if not exists {CUSTOM_SCHEMA}")
    _write(fixture, f"drop table if exists {CUSTOM_SCHEMA}.{INCREMENTAL_MODEL}")
    _write(
        fixture,
        f'create table {CUSTOM_SCHEMA}."{INCREMENTAL_MODEL.upper()}" as '  # noqa: S608
        "select shipment_id, carrier, parcels, shipped_at, loaded_at "
        "from main.stg_shipments limit 0",
    )
    started = record_invocations(monkeypatch)

    result = run(definitions, SCHEMA_KEY, "2026-03-05", "2026-03-05")

    assert not result.success
    assert len(relation_reads(started)) == 1
    assert builds(started) == []
    message = failure(result)
    assert "dbt failed inside" in message
    assert "dbt run-operation dex_relations_exist --args" in message
    plain = subprocess.run(  # noqa: S603
        [
            dbt_executable(),
            "build",
            "--select",
            INCREMENTAL_MODEL,
            "--target",
            DEPLOY_TARGET,
            "--profiles-dir",
            str(fixture.dbt_dir),
        ],
        cwd=fixture.dbt_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    assert plain.returncode != 0
    assert "approximate match" in plain.stdout
    _write(fixture, f"drop table if exists {CUSTOM_SCHEMA}.{INCREMENTAL_MODEL}")


# --- two groups --------------------------------------------------------------------


def test_each_group_judges_the_range_on_its_own_definition(
    loaded, monkeypatch: pytest.MonkeyPatch
) -> None:
    import dagster as dg

    fixture, definitions = loaded("partitioned_two_groups")
    from .partition_runs import assets_def

    hourly = assets_def(definitions, HOURLY_MODEL)
    daily = assets_def(definitions, INCREMENTAL_MODEL)
    assert isinstance(hourly.partitions_def, dg.HourlyPartitionsDefinition)
    assert isinstance(daily.partitions_def, dg.DailyPartitionsDefinition)
    assert hourly is not daily

    started = record_invocations(monkeypatch)
    with frozen_clock():
        first, last = whole_range(definitions, HOURLY_MODEL)
        narrow = run(definitions, HOURLY_MODEL, last, last, full_refresh=True)
    assert not narrow.success
    assert started == []
    assert f"{first}...{last}" in failure(narrow)

    with frozen_clock():
        first, last = whole_range(definitions, HOURLY_MODEL)
        full = run(definitions, HOURLY_MODEL, first, last, full_refresh=True)
        expected = partition_count(definitions, HOURLY_MODEL, first, last)
    assert full.success, failure(full)
    (build,) = builds(started)
    assert "--full-refresh" in build
    assert len(materialized(full, HOURLY_MODEL)) == expected
    # The daily group is untouched by the hourly run: still never built.
    assert not relation_exists(fixture, "main", INCREMENTAL_MODEL)
    day = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")
    assert not day.success
    assert "never built" in failure(day)


# --- the build's own profile ---------------------------------------------------------


def test_a_model_built_under_the_builds_own_profile_is_read_there(
    loaded, monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture, definitions = loaded("partitioned_profile")
    started = record_invocations(monkeypatch)

    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        refreshed = run(definitions, INCREMENTAL_MODEL, first, last, full_refresh=True)
    assert refreshed.success, failure(refreshed)
    # The first full refresh wrote the model under the build's profile only.
    assert relation_exists(fixture, OTHER_SCHEMA, INCREMENTAL_MODEL)
    assert not relation_exists(fixture, "main", INCREMENTAL_MODEL)

    started.clear()
    one = run(definitions, INCREMENTAL_MODEL, last, last)
    # Read under that profile, the model is built: one partition proceeds.
    assert one.success, failure(one)
    assert materialized(one, INCREMENTAL_MODEL) == [last]
    (read,) = relation_reads(started)
    assert read[read.index("--profile") + 1] == OTHER_PROFILE
    (build,) = builds(started)
    assert "--full-refresh" not in build


# --- the build's job environment -----------------------------------------------------


def test_a_profile_naming_its_schema_from_the_orchestrator_is_read_there(
    built, tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The profile's schema is ``env_var('ORCHESTRATOR', 'local')`` (#1921):
    the build writes to ``dagster`` under the job environment, so the
    relation read runs under it too. Absent there, one partition is refused
    naming the flag and the whole range; built there by the whole-range
    full refresh, one partition proceeds. The read carries the run's id as
    ``JOB_RUN_ID``, and neither variable is left set after a run."""

    import os
    import shutil
    from dataclasses import replace

    monkeypatch.delenv("ORCHESTRATOR", raising=False)
    monkeypatch.delenv("JOB_RUN_ID", raising=False)
    fixture = built("partitioned")
    root = tmp_path / "copy"
    shutil.copytree(fixture.root, root)
    fixture = replace(fixture, root=root)
    schema_from_orchestrator(fixture)
    definitions = load_definitions(fixture)
    assert materialize(definitions, ["stg_shipments"]).success
    assert not relation_exists(fixture, "dagster", INCREMENTAL_MODEL)
    assert not relation_exists(fixture, "local", INCREMENTAL_MODEL)
    started = record_invocation_environments(monkeypatch)

    with frozen_clock():
        first, last = whole_range(definitions, INCREMENTAL_MODEL)
        never = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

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
        full = run(definitions, INCREMENTAL_MODEL, first, last, full_refresh=True)
    assert full.success, failure(full)
    assert relation_exists(fixture, "dagster", INCREMENTAL_MODEL)
    assert not relation_exists(fixture, "local", INCREMENTAL_MODEL)

    started.clear()
    one = run(definitions, INCREMENTAL_MODEL, "2026-03-05", "2026-03-05")

    assert one.success, failure(one)
    assert materialized(one, INCREMENTAL_MODEL) == ["2026-03-05"]
    (read,) = [(args, env) for args, env in started if relation_reads([args])]
    assert read[1] == {"ORCHESTRATOR": "dagster", "JOB_RUN_ID": one.run_id}
    assert "ORCHESTRATOR" not in os.environ
    assert "JOB_RUN_ID" not in os.environ
