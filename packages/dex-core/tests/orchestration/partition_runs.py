"""Partitioned runs through Dagster, and what dbt and the warehouse say of
them (#1738, #1740).

Every reading here is what Dagster or dbt did: the dbt command lines
:class:`~dagster_dbt.DbtCliResource` started, dbt's own ``run_results.json``,
Dagster's materializations, and the warehouse's catalog. None is read from
Dex's objects.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from .fixture import OrchestrationFixture
from .harness import query, run_results


def record_invocations(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """Every dbt command line a run starts, in order."""

    from dagster_dbt import DbtCliResource

    started: list[list[str]] = []
    cli = DbtCliResource.cli

    def recording(self, args, *rest, **kwargs):
        started.append(list(args))
        return cli(self, args, *rest, **kwargs)

    monkeypatch.setattr(DbtCliResource, "cli", recording)
    return started


def record_invocation_environments(
    monkeypatch: pytest.MonkeyPatch,
) -> list[tuple[list[str], dict[str, str | None]]]:
    """Every dbt command line a run starts, with the job environment
    (``ORCHESTRATOR`` and ``JOB_RUN_ID``, #1921) it starts under."""

    import os

    from dagster_dbt import DbtCliResource

    started: list[tuple[list[str], dict[str, str | None]]] = []
    cli = DbtCliResource.cli

    def recording(self, args, *rest, **kwargs):
        started.append(
            (
                list(args),
                {name: os.environ.get(name) for name in ("ORCHESTRATOR", "JOB_RUN_ID")},
            )
        )
        return cli(self, args, *rest, **kwargs)

    monkeypatch.setattr(DbtCliResource, "cli", recording)
    return started


def schema_from_orchestrator(fixture: OrchestrationFixture) -> None:
    """Point every profile output's schema at
    ``env_var('ORCHESTRATOR', 'local')`` (#1921): a build under the job
    environment writes to ``dagster``, a dbt started without it reads
    ``local``. The warehouse is named as this fixture's own, so a copy of a
    built fixture writes to its copy, not the original's file."""

    import yaml

    path = fixture.dbt_dir / "profiles.yml"
    profiles = yaml.safe_load(path.read_text(encoding="utf-8"))
    for profile in profiles.values():
        for output in profile["outputs"].values():
            output["schema"] = "{{ env_var('ORCHESTRATOR', 'local') }}"
            output["path"] = fixture.warehouse.as_posix()
    path.write_text(yaml.safe_dump(profiles, sort_keys=False), encoding="utf-8")


def builds(started: list[list[str]]) -> list[list[str]]:
    """The `dbt build` command lines among ``started``."""

    return [args for args in started if args and args[0] == "build"]


def relation_reads(started: list[list[str]]) -> list[list[str]]:
    """The `dbt run-operation dex_relations_exist` command lines."""

    return [
        args for args in started if args[:2] == ["run-operation", "dex_relations_exist"]
    ]


def assets_def(definitions: Any, name: str) -> Any:
    import dagster as dg

    key = dg.AssetKey.from_user_string(name)
    (found,) = (
        a
        for a in definitions.assets or ()
        if isinstance(a, dg.AssetsDefinition) and key in a.keys
    )
    return found


@contextmanager
def frozen_clock(at: datetime | None = None) -> Iterator[datetime]:
    """Hold Dagster's clock to one instant so ``whole_range``, ``run`` and
    ``partition_count`` all read the same partition boundary (#1913)."""

    from dagster._core.test_utils import freeze_time
    from dagster._time import get_current_datetime

    instant = get_current_datetime() if at is None else at
    with freeze_time(instant):
        yield instant


def whole_range(definitions: Any, name: str) -> tuple[str, str]:
    """The partitions definition's first and latest partition, read at one
    instant."""

    import dagster as dg
    from dagster._time import get_current_datetime

    definition = assets_def(definitions, name).partitions_def
    with dg.partition_loading_context(effective_dt=get_current_datetime()):
        return definition.get_first_partition_key(), definition.get_last_partition_key()


def partition_count(definitions: Any, name: str, first: str, last: str) -> int:
    """How many partitions lie in the closed range ``first``..``last``."""

    import dagster as dg

    definition = assets_def(definitions, name).partitions_def
    return len(
        definition.get_partition_keys_in_range(dg.PartitionKeyRange(first, last))
    )


def run(
    definitions: Any,
    name: str,
    first: str,
    last: str,
    *,
    full_refresh: bool | None = None,
) -> Any:
    """One run of model ``name`` over the partitions ``first`` to ``last``, as
    Dagster launches a backfill of a range in a single run, with the run config
    ``full_refresh`` where it is given. A failing step does not raise."""

    import dagster as dg
    from dagster._core.storage.tags import (
        ASSET_PARTITION_RANGE_END_TAG,
        ASSET_PARTITION_RANGE_START_TAG,
    )

    job = definitions.resolve_implicit_global_asset_job_def().get_subset(
        asset_selection={dg.AssetKey.from_user_string(name)}
    )
    config: dict[str, Any] = {}
    if full_refresh is not None:
        op = assets_def(definitions, name).op.name
        config = {"ops": {op: {"config": {"full_refresh": full_refresh}}}}
    with dg.DagsterInstance.ephemeral() as instance:
        return job.execute_in_process(
            instance=instance,
            raise_on_error=False,
            run_config=config,
            tags={
                ASSET_PARTITION_RANGE_START_TAG: first,
                ASSET_PARTITION_RANGE_END_TAG: last,
            },
        )


def failure(result: Any) -> str:
    """The failed step's error message, as Dagster recorded it."""

    for event in result.all_events:
        if event.event_type_value == "STEP_FAILURE":
            error = event.step_failure_data.error
            texts = []
            while error is not None:
                texts.append(error.message)
                error = error.cause
            return "\n".join(texts)
    return ""


def materialized(result: Any, name: str) -> list[str]:
    """The partitions Dagster recorded a materialization of ``name`` for."""

    return sorted(
        event.partition
        for event in result.get_asset_materialization_events()
        if event.asset_key.to_user_string() == name
    )


def relation_exists(fixture: OrchestrationFixture, schema: str, name: str) -> bool:
    """Whether the warehouse's catalog holds ``schema.name``, in any case."""

    rows = query(
        fixture,
        "select count(*) from information_schema.tables "  # noqa: S608
        f"where lower(table_schema) = '{schema.lower()}' "
        f"and lower(table_name) = '{name.lower()}'",
    )
    return bool(rows[0][0])


def drop_relation(fixture: OrchestrationFixture, schema: str, name: str) -> None:
    """Drop ``schema.name`` from the warehouse, outside any run (DuckDB holds
    one writer, so the connection is closed before Dagster runs)."""

    import duckdb

    with duckdb.connect(str(fixture.warehouse)) as connection:
        connection.execute(f"drop table if exists {schema}.{name}")


def dbt_args_since(fixture: OrchestrationFixture, before: dict[Path, float]) -> list:
    """The ``args`` of each ``run_results.json`` dbt wrote since ``before``:
    what dbt itself says it was asked to do."""

    found = []
    for path, written in run_results(fixture.root).items():
        if before.get(path) == written:
            continue
        found.append(json.loads(path.read_text(encoding="utf-8")).get("args") or {})
    return found
