"""Render a Dex schedule as Airflow DAGs using a prebuilt dbt manifest.

Importing Dex or this module needs no Airflow installation. Only the DAG
loader imports the optional runtime. Parsing a DAG never runs dbt.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from .config import load_config
from .dbt_project import find_project, manifest_file, profiles_dir
from .errors import ConfigurationError
from .orchestration_schedule import SCHEDULE_FILE, ScheduleFile, read_schedule
from .transform.orchestration_edits import orchestration_surface, require_surface

if TYPE_CHECKING:
    from airflow.sdk import DAG

__all__ = ["build_dags"]


def _groups(
    schedule: ScheduleFile, nodes: Mapping[str, Any]
) -> dict[tuple[str, str], list[str]]:
    """Follow each clock back through its downstream-triggered parents.

    A shared parent runs once per clock. Refuse a dependency that would
    need a separate DAG run rather than silently severing its edge.
    """
    models = {
        key: node for key, node in nodes.items() if node["resource_type"] == "model"
    }
    by_name: dict[str, str] = {}
    for key, node in models.items():
        name = node["name"]
        if name in by_name:
            raise ConfigurationError(f"Ambiguous model {name} in the dbt manifest")
        by_name[name] = key

    entries = {entry.name: entry for entry in schedule.models()}
    for name, entry in entries.items():
        if name not in by_name:
            raise ConfigurationError(
                f"Scheduled model {name} is missing from the dbt manifest"
            )
        if entry.partitions is not None:
            raise ConfigurationError(f"Airflow cannot render partitions for {name}")

    groups: dict[tuple[str, str], set[str]] = {}
    for entry in entries.values():
        if entry.trigger != "on_cron":
            continue
        if entry.cron is None or entry.tz is None:
            raise ConfigurationError(f"Missing cron or time zone for {entry.name}")
        clock = (entry.cron, entry.tz)
        selected = groups.setdefault(clock, set())
        pending = [entry.name]
        while pending:
            name = pending.pop()
            if name in selected:
                continue
            selected.add(name)
            for parent_id in models[by_name[name]]["depends_on"]["nodes"]:
                if parent_id not in models:
                    if parent_id.startswith("model."):
                        raise ConfigurationError(
                            f"{name} depends on missing manifest node {parent_id}"
                        )
                    continue
                parent = models[parent_id]["name"]
                upstream = entries.get(parent)
                if upstream is None or upstream.trigger == "none":
                    raise ConfigurationError(
                        f"{name} depends on unscheduled model {parent}"
                    )
                if (
                    upstream.trigger == "on_cron"
                    and (upstream.cron, upstream.tz) != clock
                ):
                    raise ConfigurationError(
                        f"{name} depends on {parent} across Airflow schedules"
                    )
                pending.append(parent)
    return {clock: sorted(names) for clock, names in sorted(groups.items())}


def build_dags(
    repo_root: str | Path,
    *,
    start_date: datetime,
    profile_name: str,
    target_name: str,
    dbt_executable_path: str | Path = "dbt",
    dag_id_prefix: str = "dex",
) -> dict[str, DAG]:
    """Return DAGs by stable ID for an Airflow module's globals.

    Use an aware start date and a manifest built for the named dbt target.
    Only the scheduled model graph is rendered, with no tests or probes.
    """
    root = Path(repo_root).resolve()
    config = load_config(root)
    if config is None or config.orchestration.vendor != "airflow":
        raise ConfigurationError("Set orchestration.vendor: airflow in .dex/config.yml")
    if start_date.utcoffset() is None:
        raise ConfigurationError("Airflow start_date must be timezone-aware")
    surface = require_surface(orchestration_surface(config, root))
    schedule = read_schedule(surface.contained(f"{surface.path}/{SCHEDULE_FILE}"))
    project = (
        root / config.dbt_project_dir if config.dbt_project_dir else find_project(root)
    ).resolve()
    if not project.is_relative_to(root):
        raise ConfigurationError("The dbt project must be inside the repository")
    manifest = manifest_file(project)
    try:
        nodes = json.loads(manifest.read_text(encoding="utf-8"))["nodes"]
        groups = _groups(schedule, nodes)
    except (
        OSError,
        json.JSONDecodeError,
        UnicodeDecodeError,
        KeyError,
        TypeError,
        AttributeError,
    ) as exc:
        raise ConfigurationError(
            f"Cannot read the dbt model graph from {manifest}"
        ) from exc

    try:
        from airflow.sdk import DAG
        from cosmos import (
            DbtTaskGroup,
            ExecutionConfig,
            ProfileConfig,
            ProjectConfig,
            RenderConfig,
        )
        from cosmos.constants import LoadMode, TestBehavior
    except ModuleNotFoundError as exc:
        if exc.name not in {"airflow", "cosmos"}:
            raise
        raise ConfigurationError(
            "Install exmergo-dex-core[airflow] to render DAGs"
        ) from exc

    dags: dict[str, DAG] = {}
    for (cron, zone), models in groups.items():
        suffix = hashlib.sha256(f"{cron}|{zone}".encode()).hexdigest()[:12]
        dag_id = f"{dag_id_prefix}_{suffix}"
        with DAG(
            dag_id=dag_id,
            start_date=start_date.astimezone(ZoneInfo(zone)),
            schedule=cron,
            catchup=False,
        ) as dag:
            DbtTaskGroup(
                group_id="models",
                project_config=ProjectConfig(
                    dbt_project_path=project, manifest_path=manifest
                ),
                profile_config=ProfileConfig(
                    profile_name=profile_name,
                    target_name=target_name,
                    profiles_yml_filepath=profiles_dir(project) / "profiles.yml",
                ),
                execution_config=ExecutionConfig(
                    dbt_executable_path=str(dbt_executable_path)
                ),
                render_config=RenderConfig(
                    load_method=LoadMode.DBT_MANIFEST,
                    select=models,
                    test_behavior=TestBehavior.NONE,
                ),
            )
        dags[dag_id] = dag
    return dags
