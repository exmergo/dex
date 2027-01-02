"""Real dbt manifests load through Airflow's DagBag as the DAGs the schedule says."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from .fixture import (
    SCHEDULE,
    WAREHOUSE,
    _write,
    dbt_executable,
    render,
    requires_orchestration,
    variant,
)

pytestmark = requires_orchestration

ROME = "Europe/Rome"


def _parse(root: Path, dbt: str) -> Path:
    """The manifest ``dbt parse`` leaves in the project's own target path."""

    project = root / "dbt"
    subprocess.run(  # noqa: S603  (fixture dbt executable, fixed arguments)
        [
            dbt,
            "parse",
            "--profiles-dir",
            str(project),
            "--target",
            "prod",
            "--no-partial-parse",
        ],
        cwd=project,
        check=True,
    )
    return project / "target" / "manifest.json"


def _repository(root: Path, dbt: str) -> None:
    files, orchestration = render(variant("scheduled"), root, dbt)
    _write(root / "dbt", files)
    _write(root / "orchestration", {SCHEDULE: orchestration[SCHEDULE]})
    _write(
        root,
        {".dex/config.yml": "dbt_project_dir: dbt\norchestration: {vendor: airflow}\n"},
    )


def _load(
    root: Path, dbt: str, manifest_path: str | None = None, **options: Any
) -> list[Any]:
    """The DAGs, as Airflow loads the module."""

    from airflow.dag_processing.dagbag import DagBag

    dags = root / "dags"
    _write(
        dags,
        {
            "scheduled.py": f"""from datetime import UTC, datetime
from exmergo_dex_core.airflow import build_dags
globals().update(build_dags(
    {str(root)!r}, start_date=datetime(2026, 1, 1, tzinfo=UTC),
    profile_name="analytics", target_name="prod", dbt_executable_path={dbt!r},
    manifest_path={manifest_path!r}, **{options!r},
))
"""
        },
    )
    bag = DagBag(dag_folder=str(dags))
    assert not bag.import_errors
    return list(bag.dags.values())


def _tasks(
    root: Path, dbt: str, manifest_path: str | None = None
) -> dict[tuple[str, str], dict[str, set[str]]]:
    """Each DAG's tasks and what each waits for."""

    dags = _load(root, dbt, manifest_path)
    loaded = {
        (dag.timetable.expression, str(dag.timezone)): {
            task.task_id: task.upstream_task_ids for task in dag.tasks
        }
        for dag in dags
    }
    assert len(loaded) == len(dags)
    return loaded


SCHEDULED = {
    ("0 5 * * *", ROME): {
        "models.stg_orders_run": set(),
        "models.stg_shipments_run": set(),
    },
    ("30 6 * * *", ROME): {
        "models.stg_order_items_run": set(),
        "models.order_item_lines_run": {"models.stg_order_items_run"},
    },
}


def test_scheduled_fixture_renders_as_two_cosmos_dags(tmp_path: Path):
    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    _parse(tmp_path, dbt)
    assert _tasks(tmp_path, dbt) == SCHEDULED


def test_a_named_manifest_outlives_a_newer_one_for_another_target(tmp_path: Path):
    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    parsed = _parse(tmp_path, dbt)
    deployed = tmp_path / "deploy" / "manifest.json"
    deployed.parent.mkdir()
    deployed.write_bytes(parsed.read_bytes())
    # Another target's parse: the same models, one edge fewer.
    other = json.loads(parsed.read_text(encoding="utf-8"))
    for node in other["nodes"].values():
        if node["name"] == "order_item_lines":
            node["depends_on"]["nodes"] = []
    parsed.write_text(json.dumps(other), encoding="utf-8")
    newer = deployed.stat().st_mtime + 60
    os.utime(parsed, (newer, newer))

    assert _tasks(tmp_path, dbt) != SCHEDULED
    assert _tasks(tmp_path, dbt, "deploy/manifest.json") == SCHEDULED


def _built(root: Path, dbt: str) -> dict[tuple[str, str, str], list[str]]:
    """The models and snapshots dbt builds for each task, by its DAG's clock and
    its id, from the flags the task runs with."""

    project = root / "dbt"
    ls = [dbt, "--quiet", "ls", "--profiles-dir", str(project), "--target", "prod"]
    ls += ["--resource-type", "model", "--resource-type", "snapshot"]
    ls += ["--output", "name", "--select"]
    selected = {}
    for dag in _load(root, dbt):
        for task in dag.tasks:
            flags = task.add_global_flags()
            assert "--models" not in flags
            key = (dag.timetable.expression, str(dag.timezone), task.task_id)
            assert key not in selected
            selected[key] = flags[flags.index("--select") + 1]
    built = {}
    for key, select in selected.items():
        listed = subprocess.run(  # noqa: S603  (fixture dbt executable)
            [*ls, select],
            cwd=project,
            check=True,
            capture_output=True,
            text=True,
        )
        built[key] = sorted(listed.stdout.split())
    return built


def _entry(model: str, cron: str | None = None, tz: str = ROME) -> str:
    if cron is None:
        return f"  - model: {model}\n    trigger: downstream\n"
    return (
        f'  - model: {model}\n    trigger: on_cron\n    cron: "{cron}"\n    tz: {tz}\n'
    )


def test_one_cron_in_two_time_zones_is_two_dags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    _parse(tmp_path, dbt)
    entries = _entry("stg_orders", "0 5 * * *") + _entry(
        "stg_shipments", "0 5 * * *", "UTC"
    )
    _write(tmp_path / "orchestration", {SCHEDULE: "version: 1\nentries:\n" + entries})
    assert _tasks(tmp_path, dbt) == {
        ("0 5 * * *", ROME): {"models.stg_orders_run": set()},
        ("0 5 * * *", "UTC"): {"models.stg_shipments_run": set()},
    }

    # The renderer's own choice, whatever the deployment's default is.
    monkeypatch.setenv("AIRFLOW__SCHEDULER__CATCHUP_BY_DEFAULT", "True")
    plain = {dag.dag_id for dag in _load(tmp_path, dbt)}
    dags = _load(tmp_path, dbt, dag_id_prefix="sales")
    assert [dag.catchup for dag in dags] == [False, False]
    assert all(dag_id.startswith("dex_") for dag_id in plain)
    assert {dag.dag_id for dag in dags} == {
        "sales_" + dag_id.removeprefix("dex_") for dag_id in plain
    }


class _RanError(Exception):
    """The task reached its own dbt command: nothing is run."""


def test_a_task_runs_the_named_dbt_with_the_installed_packages(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from cosmos.dbt import runner
    from cosmos.operators.local import DbtLocalBaseOperator

    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    _parse(tmp_path, dbt)
    _write(
        tmp_path / "dbt",
        {
            "packages.yml": "packages:\n  - package: acme/inbox\n    version: 1.0.0\n",
            "dbt_packages/inbox/dbt_project.yml": "name: inbox\n",
        },
    )
    commands: list[list[str]] = []

    def run(self: Any, command: list[str], *, cwd: str, **_: Any) -> None:
        commands.append(command)
        if "run" in command:
            installed = Path(cwd) / "dbt_packages/inbox/dbt_project.yml"
            assert installed.is_file()
            raise _RanError

    def in_process(*_: Any, **__: Any) -> None:
        pytest.fail("the dbt in Airflow's own environment ran")

    # Airflow's own environment has a dbt too, which Cosmos prefers by default.
    monkeypatch.setattr(runner, "is_available", lambda: True)
    monkeypatch.setattr(DbtLocalBaseOperator, "run_subprocess", run)
    monkeypatch.setattr(DbtLocalBaseOperator, "run_dbt_runner", in_process)
    tasks = [task for dag in _load(tmp_path, dbt) for task in dag.tasks]
    for task in tasks:
        with pytest.raises(_RanError):
            task.build_and_run_cmd({"run_id": "manual"})
    assert len(commands) == len(tasks) == 4
    assert {(command[0], command[1]) for command in commands} == {(dbt, "run")}


@pytest.mark.parametrize("latest", [1, 2])
def test_versions_snapshots_and_ephemeral_models_keep_their_edges(
    tmp_path: Path, latest: int
):
    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    # `base` is also a folder: dbt reads the model's name, full or bare, as every
    # model in it too. dbt reads the brackets in a path as a file pattern.
    _write(
        tmp_path / "dbt",
        {
            "models/base.sql": "select 1 as id\n",
            "models/base/unscheduled.sql": "select 1 as id\n",
            "models/shape.sql": (
                "{{ config(materialized='ephemeral') }}\n"
                "select id from {{ ref('base') }}\n"
            ),
            "models/from_shape.sql": "select id from {{ ref('shape') }}\n",
            "snapshots/history.sql": (
                "{% snapshot history %}\n"
                "{{ config(target_schema='snapshots', unique_key='id', "
                "strategy='check', check_cols='all') }}\n"
                "select id from {{ ref('base') }}\n"
                "{% endsnapshot %}\n"
            ),
            "models/from_history.sql": "select id from {{ ref('history') }}\n",
            "models/buyers[1].sql": "select id from {{ ref('base') }}\n",
            "models/sales[2]/buyers_v2.sql": "select id from {{ ref('base') }}\n",
            "models/buyers.yml": (
                "version: 2\nmodels:\n  - name: buyers\n"
                f"    latest_version: {latest}\n"
                "    versions: [{v: 1, defined_in: 'buyers[1]'}, {v: 2}]\n"
            ),
        },
    )
    other = 3 - latest
    _write(
        tmp_path / "orchestration",
        {
            SCHEDULE: "version: 1\nentries:\n"
            + _entry("base")
            + _entry("from_shape", "0 5 * * *")
            + _entry("from_history", "0 5 * * *")
            + _entry("buyers", "0 5 * * *")
            + _entry(f"buyers.v{other}", "30 6 * * *")
        },
    )
    _parse(tmp_path, dbt)

    base, history = {"models.base_run"}, {"models.history_snapshot"}
    assert _tasks(tmp_path, dbt) == {
        ("0 5 * * *", ROME): {
            "models.base_run": set(),
            "models.from_shape_run": base,
            "models.history_snapshot": base,
            "models.from_history_run": history,
            f"models.buyers_v{latest}_run": base,
        },
        ("30 6 * * *", ROME): {
            "models.base_run": set(),
            f"models.buyers_v{other}_run": base,
        },
    }
    # What a task runs is dbt's own selection, apart from which tasks there are.
    assert _built(tmp_path, dbt) == {
        ("0 5 * * *", ROME, "models.base_run"): ["base"],
        ("0 5 * * *", ROME, "models.from_shape_run"): ["from_shape"],
        ("0 5 * * *", ROME, "models.history_snapshot"): ["history"],
        ("0 5 * * *", ROME, "models.from_history_run"): ["from_history"],
        ("0 5 * * *", ROME, f"models.buyers_v{latest}_run"): [f"buyers.v{latest}"],
        ("30 6 * * *", ROME, "models.base_run"): ["base"],
        ("30 6 * * *", ROME, f"models.buyers_v{other}_run"): [f"buyers.v{other}"],
    }


def _snapshot_sql(name: str, relation: str, schema: str = "snapshots") -> str:
    return (
        f"{{% snapshot {name} %}}\n"
        f"{{{{ config(target_schema='{schema}', unique_key='id', "
        "strategy='check', check_cols=['status']) }}\n"
        f"select id, status from {relation}\n"
        "{% endsnapshot %}\n"
    )


def test_a_dag_runs_each_snapshot_before_the_models_that_read_it(tmp_path: Path):
    import duckdb

    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    current = "select id, status from {{ ref('%s') }} where dbt_valid_to is null\n"
    _write(
        tmp_path / "dbt",
        {
            "models/staged.sql": "select id, status from landed.orders\n",
            "models/shape.sql": (
                "{{ config(materialized='ephemeral') }}\n"
                "select id, status from {{ ref('staged') }}\n"
            ),
            # Two blocks in one file, and a folder with a snapshot's name.
            "snapshots/history.sql": _snapshot_sql("history", "{{ ref('shape') }}")
            + _snapshot_sql("unread", "{{ ref('staged') }}"),
            "snapshots/history/other.sql": _snapshot_sql("other", "landed.orders"),
            # The YAML form, over another snapshot.
            "snapshots/again.yml": (
                "version: 2\nsnapshots:\n  - name: again\n"
                "    relation: ref('history')\n"
                "    config: {schema: snapshots, unique_key: dbt_scd_id, "
                "strategy: check, check_cols: [status]}\n"
            ),
            "models/mart.sql": current % "history",
            "models/late.sql": "select distinct id from {{ ref('again') }}\n",
        },
    )
    _write(
        tmp_path / "orchestration",
        {
            SCHEDULE: "version: 1\nentries:\n"
            + _entry("staged")
            + _entry("mart", "0 5 * * *")
            + _entry("late", "30 6 * * *")
        },
    )
    _parse(tmp_path, dbt)

    shared = {
        "models.staged_run": set(),
        "models.history_snapshot": {"models.staged_run"},
    }
    assert _tasks(tmp_path, dbt) == {
        ("0 5 * * *", ROME): {
            **shared,
            "models.mart_run": {"models.history_snapshot"},
        },
        ("30 6 * * *", ROME): {
            **shared,
            "models.again_snapshot": {"models.history_snapshot"},
            "models.late_run": {"models.again_snapshot"},
        },
    }
    built = _built(tmp_path, dbt)
    assert built["0 5 * * *", ROME, "models.history_snapshot"] == ["history"]
    assert built["30 6 * * *", ROME, "models.again_snapshot"] == ["again"]

    # Each task's own dbt command, in the DAG's order, before and after the order
    # changes at its source.
    (dag,) = (
        dag for dag in _load(tmp_path, dbt) if dag.timetable.expression == "0 5 * * *"
    )
    warehouse = str(tmp_path / WAREHOUSE)
    for status in ("placed", "shipped"):
        with duckdb.connect(warehouse) as connection:
            connection.execute("create schema if not exists landed")
            connection.execute(
                "create or replace table landed.orders as select 1 as id, ? as status",
                [status],
            )
        for task in dag.topological_sort():
            # Reporting an asset needs a running Airflow.
            task.emit_datasets = False
            task.build_and_run_cmd({"run_id": "manual"})
        with duckdb.connect(warehouse) as connection:
            mart = connection.execute("select id, status from main.mart")
            assert mart.fetchall() == [(1, status)]


def test_two_packages_snapshots_of_one_name_are_two_tasks(tmp_path: Path):
    dbt = dbt_executable()
    _repository(tmp_path, dbt)
    _write(
        tmp_path,
        {
            "inbox/dbt_project.yml": "name: inbox\nversion: '1.0'\n",
            "inbox/snapshots/history.sql": _snapshot_sql(
                "history", "landed.inbox", schema="inbox"
            ),
            "dbt/packages.yml": "packages:\n  - local: ../inbox\n",
            "dbt/snapshots/history.sql": _snapshot_sql("history", "landed.orders"),
            "dbt/snapshots/other.sql": _snapshot_sql("other", "landed.orders"),
            "dbt/models/mart.sql": (
                "select id from {{ ref('inbox', 'history') }}\n"
                "union all select id from {{ ref('analytics', 'history') }}\n"
                "union all select id from {{ ref('other') }}\n"
            ),
        },
    )
    _write(
        tmp_path / "orchestration",
        {SCHEDULE: "version: 1\nentries:\n" + _entry("mart", "0 5 * * *")},
    )
    project = tmp_path / "dbt"
    subprocess.run(  # noqa: S603  (fixture dbt executable, a local package)
        [dbt, "deps", "--profiles-dir", str(project)], cwd=project, check=True
    )
    _parse(tmp_path, dbt)

    snapshots = {
        "models.analytics.history_snapshot",
        "models.inbox.history_snapshot",
        "models.other_snapshot",
    }
    assert _tasks(tmp_path, dbt) == {
        ("0 5 * * *", ROME): {
            **{snapshot: set() for snapshot in snapshots},
            "models.mart_run": snapshots,
        }
    }
