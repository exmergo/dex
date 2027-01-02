"""Render a Dex schedule as Airflow DAGs using a prebuilt dbt manifest.

Importing Dex or this module needs no Airflow installation. Only the DAG
loader imports the optional runtime. Parsing a DAG never runs dbt.
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from .config import load_config
from .dbt_project import find_project, manifest_file, profiles_dir
from .errors import ConfigurationError
from .node_ids import NodeIds, manifest_node_label
from .orchestration_schedule import (
    SCHEDULE_FILE,
    ScheduleEntry,
    ScheduleFile,
    read_schedule,
)
from .transform.build import exact_node_selector
from .transform.orchestration_edits import orchestration_surface, require_surface

if TYPE_CHECKING:
    from airflow.sdk import DAG

__all__ = ["build_dags"]


#: One clock's models and snapshots by manifest unique id, each with the selected
#: ones it waits for.
_Selected = dict[str, set[str]]


def _is_ephemeral(node: Mapping[str, Any]) -> bool:
    return (node.get("config") or {}).get("materialized") == "ephemeral"


def _entry_models(
    schedule: ScheduleFile, nodes: Mapping[str, Any]
) -> dict[str, ScheduleEntry]:
    """Each model entry by the unique id it builds: a version by its label, and
    a versioned model's bare name as the version an unversioned ``ref()`` reads."""

    ids = NodeIds.from_manifest({"nodes": nodes})
    by_label: dict[str, list[str]] = {}
    for key, node in nodes.items():
        if node["resource_type"] == "model":
            by_label.setdefault(manifest_node_label(key, node), []).append(key)

    entries: dict[str, ScheduleEntry] = {}
    for entry in schedule.models():
        found = by_label.get(ids.for_edge(entry.name).label or "", [])
        if not found:
            raise ConfigurationError(
                f"Scheduled model {entry.name} is missing from the dbt manifest"
            )
        if len(found) > 1:
            raise ConfigurationError(
                f"Ambiguous model {entry.name} in the dbt manifest"
            )
        if entry.partitions is not None:
            raise ConfigurationError(
                f"Airflow cannot render partitions for {entry.name}. Drop the "
                f"partitions it declares, or `partitions` from its {SCHEDULE_FILE} "
                "entry; `dex maintain verify` names every such entry"
            )
        other = entries.setdefault(found[0], entry)
        if other is not entry:
            raise ConfigurationError(
                f"Schedule entries {other.name} and {entry.name} name one model"
            )
    return entries


def _parents(name: str, key: str, nodes: Mapping[str, Any]) -> set[str]:
    """The materialized models and the snapshots ``key`` reads, directly or through
    nodes that get no task (an ephemeral model, a seed). A source ends the walk."""

    found: set[str] = set()
    seen: set[str] = set()
    pending = list(nodes[key]["depends_on"]["nodes"])
    while pending:
        parent = pending.pop()
        if parent in seen:
            continue
        seen.add(parent)
        node = nodes.get(parent)
        if node is None:
            if parent.startswith(("model.", "snapshot.")):
                raise ConfigurationError(
                    f"{name} depends on missing manifest node {parent}"
                )
        elif node["resource_type"] == "snapshot" or (
            node["resource_type"] == "model" and not _is_ephemeral(node)
        ):
            found.add(parent)
        else:
            # A seed's depends_on holds macros alone.
            pending.extend(node["depends_on"].get("nodes", ()))
    return found


def _unscheduled(name: str, label: str, node: Mapping[str, Any], project: Any) -> str:
    """Why a model with no trigger of its own stops ``name``, and the entry that
    would schedule it. ``project`` is the dbt project's own package name."""

    message = f"{name} depends on unscheduled model {label}"
    package = node.get("package_name")
    if project and package and package != project:
        message += (
            f", which the installed package {package} defines: Dex derives no "
            "entry for a package's model"
        )
    return (
        f"{message}. Give {label} an entry in {SCHEDULE_FILE} with `trigger: "
        "downstream`; later plans keep it"
    )


def _groups(
    schedule: ScheduleFile, nodes: Mapping[str, Any], project: str | None = None
) -> dict[tuple[str, str], _Selected]:
    """Follow each clock back through its downstream-triggered parents and the
    snapshots between them, which no schedule entry names.

    A shared parent runs once per clock. Refuse a dependency that would
    need a separate DAG run rather than silently severing its edge.
    """
    entries = _entry_models(schedule, nodes)
    groups: dict[tuple[str, str], _Selected] = {}
    for root, entry in entries.items():
        if entry.trigger != "on_cron":
            continue
        if entry.cron is None or entry.tz is None:
            raise ConfigurationError(f"Missing cron or time zone for {entry.name}")
        clock = (entry.cron, entry.tz)
        selected = groups.setdefault(clock, {})
        # Each node with the model a refusal names: a snapshot's is its reader.
        pending = [(root, root)]
        while pending:
            key, model = pending.pop()
            if key in selected:
                continue
            name = manifest_node_label(model, nodes[model])
            selected[key] = _parents(name, key, nodes)
            for parent in selected[key]:
                if nodes[parent]["resource_type"] == "snapshot":
                    pending.append((parent, model))
                    continue
                label = manifest_node_label(parent, nodes[parent])
                upstream = entries.get(parent)
                if upstream is None or upstream.trigger == "none":
                    raise ConfigurationError(
                        _unscheduled(name, label, nodes[parent], project)
                    )
                if (
                    upstream.trigger == "on_cron"
                    and (upstream.cron, upstream.tz) != clock
                ):
                    raise ConfigurationError(
                        f"{name} depends on {label} across Airflow schedules: "
                        f"{name} runs on {entry.cron} ({entry.tz}) and {label} on "
                        f"{upstream.cron} ({upstream.tz}). Give both one cron and "
                        f"time zone, or {label} `trigger: downstream`; `dex "
                        "maintain verify` names every such pair"
                    )
                pending.append((parent, parent))
    return dict(sorted(groups.items()))


def _task_ids(
    selected: _Selected, nodes: Mapping[str, Any]
) -> Callable[[Any], str] | None:
    """Cosmos's own task ids, with the package in front where two packages'
    snapshots share a name, which would stop the DAG from loading. ``None`` leaves
    the ids to Cosmos."""

    names = Counter(
        nodes[key]["name"]
        for key in selected
        if nodes[key]["resource_type"] == "snapshot"
    )
    if max(names.values(), default=0) < 2:
        return None

    def task_id(node: Any) -> str:
        if nodes[node.unique_id]["resource_type"] != "snapshot":
            return f"{node.name}_run"
        package = f"{node.package_name}." if names[node.name] > 1 else ""
        return f"{package}{node.name}_snapshot"

    return task_id


def build_dags(
    repo_root: str | Path,
    *,
    start_date: datetime,
    profile_name: str,
    target_name: str,
    dbt_executable_path: str | Path = "dbt",
    dag_id_prefix: str = "dex",
    manifest_path: str | Path | None = None,
) -> dict[str, DAG]:
    """Return DAGs by stable ID for an Airflow module's globals.

    Use an aware start date and a manifest built for the named dbt target.
    Only the scheduled models and the snapshots they read are rendered, with no
    seeds, tests or probes.

    Each task runs ``dbt_executable_path``, never a dbt installed beside Airflow,
    with the packages already installed in the project: no task runs ``dbt deps``.

    ``manifest_path`` (relative to ``repo_root``, or absolute) names the
    deployment's own manifest. Without it the newest one in the project is read,
    so a later dbt or Dex run against another target can change the DAGs.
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
    manifest = manifest_file(project) if manifest_path is None else root / manifest_path
    try:
        document = json.loads(manifest.read_text(encoding="utf-8"))
        nodes = document["nodes"]
        groups = _groups(
            schedule, nodes, (document.get("metadata") or {}).get("project_name")
        )
        chosen = {key for selected in groups.values() for key in selected}
        rendered = {key: f"fqn:{'.'.join(nodes[key]['fqn'])}" for key in chosen}
        built = {key: exact_node_selector(nodes[key]) for key in chosen}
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
        from cosmos.constants import InvocationMode, LoadMode, TestBehavior
    except ModuleNotFoundError as exc:
        if exc.name not in {"airflow", "cosmos"}:
            raise
        raise ConfigurationError(
            "Install exmergo-dex-core[airflow] to render DAGs"
        ) from exc

    dags: dict[str, DAG] = {}
    for (cron, zone), selected in groups.items():
        suffix = hashlib.sha256(f"{cron}|{zone}".encode()).hexdigest()[:12]
        dag_id = f"{dag_id_prefix}_{suffix}"
        with DAG(
            dag_id=dag_id,
            start_date=start_date.astimezone(ZoneInfo(zone)),
            schedule=cron,
            catchup=False,
        ) as dag:
            group = DbtTaskGroup(
                group_id="models",
                project_config=ProjectConfig(
                    dbt_project_path=project,
                    manifest_path=manifest,
                    # A task runs the packages the manifest was built with. By
                    # default Cosmos reinstalls them before every model.
                    install_dbt_deps=False,
                ),
                profile_config=ProfileConfig(
                    profile_name=profile_name,
                    target_name=target_name,
                    profiles_yml_filepath=profiles_dir(project) / "profiles.yml",
                ),
                execution_config=ExecutionConfig(
                    dbt_executable_path=str(dbt_executable_path),
                    # By default Cosmos imports the dbt in Airflow's own
                    # environment, where there is one, and ignores the path.
                    invocation_mode=InvocationMode.SUBPROCESS,
                ),
                render_config=RenderConfig(
                    load_method=LoadMode.DBT_MANIFEST,
                    # The full name: a bare one also selects the folder or the
                    # package it names, and every version of a model.
                    select=sorted(rendered[key] for key in selected),
                    test_behavior=TestBehavior.NONE,
                    normalize_task_id=_task_ids(selected, nodes),
                ),
            )
            # Cosmos matches a full name exactly when it renders, and dbt, when the
            # task runs, also as the folder of that name.
            for key in selected:
                task = group.tasks_map[key]
                task.models, task.select = None, built[key]
            # Cosmos draws the edges between selected nodes alone. Draw the ones
            # that pass through a node with no task of its own.
            for key, parents in selected.items():
                for parent in sorted(parents - set(nodes[key]["depends_on"]["nodes"])):
                    group.tasks_map[parent] >> group.tasks_map[key]
        dags[dag_id] = dag
    return dags
