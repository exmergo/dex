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


def _load(root: Path, dbt: str, manifest_path: str | None = None) -> list[Any]:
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
    manifest_path={manifest_path!r},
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
    """The models dbt builds for each task, by its DAG's clock and its id, from
    the flags the task runs with."""

    project = root / "dbt"
    ls = [dbt, "--quiet", "ls", "--profiles-dir", str(project), "--target", "prod"]
    ls += ["--resource-type", "model", "--output", "name", "--select"]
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


def _entry(model: str, cron: str | None = None) -> str:
    if cron is None:
        return f"  - model: {model}\n    trigger: downstream\n"
    return (
        f"  - model: {model}\n    trigger: on_cron\n"
        f'    cron: "{cron}"\n    tz: {ROME}\n'
    )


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

    base = {"models.base_run"}
    assert _tasks(tmp_path, dbt) == {
        ("0 5 * * *", ROME): {
            "models.base_run": set(),
            "models.from_shape_run": base,
            "models.from_history_run": base,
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
        ("0 5 * * *", ROME, "models.from_history_run"): ["from_history"],
        ("0 5 * * *", ROME, f"models.buyers_v{latest}_run"): [f"buyers.v{latest}"],
        ("30 6 * * *", ROME, "models.base_run"): ["base"],
        ("30 6 * * *", ROME, f"models.buyers_v{other}_run"): [f"buyers.v{other}"],
    }
