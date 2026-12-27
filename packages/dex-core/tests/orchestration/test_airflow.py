"""The scheduled fixture's real dbt manifest loads through Airflow's DagBag."""

from __future__ import annotations

import subprocess
from pathlib import Path

from .fixture import (
    SCHEDULE,
    _write,
    dbt_executable,
    render,
    requires_orchestration,
    variant,
)

pytestmark = requires_orchestration


def test_scheduled_fixture_renders_as_two_cosmos_dags(tmp_path: Path):
    from airflow.dag_processing.dagbag import DagBag

    dbt = dbt_executable()
    project = tmp_path / "dbt"
    files, orchestration = render(variant("scheduled"), tmp_path, dbt)
    _write(project, files)
    _write(tmp_path / "orchestration", {SCHEDULE: orchestration[SCHEDULE]})
    _write(
        tmp_path,
        {".dex/config.yml": "dbt_project_dir: dbt\norchestration: {vendor: airflow}\n"},
    )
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
    dags = tmp_path / "dags"
    _write(
        dags,
        {
            "scheduled.py": f"""from datetime import UTC, datetime
from exmergo_dex_core.airflow import build_dags
globals().update(build_dags(
    {str(tmp_path)!r}, start_date=datetime(2026, 1, 1, tzinfo=UTC),
    profile_name="analytics", target_name="prod", dbt_executable_path={dbt!r},
))
"""
        },
    )
    bag = DagBag(dag_folder=str(dags))
    assert not bag.import_errors
    assert len(bag.dags) == 2
    actual = {
        (dag.timetable.expression, str(dag.timezone)): {
            task.task_id: task.upstream_task_ids for task in dag.tasks
        }
        for dag in bag.dags.values()
    }
    assert actual == {
        ("0 5 * * *", "Europe/Rome"): {
            "models.stg_orders_run": set(),
            "models.stg_shipments_run": set(),
        },
        ("30 6 * * *", "Europe/Rome"): {
            "models.stg_order_items_run": set(),
            "models.order_item_lines_run": {"models.stg_order_items_run"},
        },
    }
