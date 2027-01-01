"""The orchestration contract `maintain verify` holds the project to (#1737).

`maintain verify` answers whether the project is correct right now, and that
includes whether it will run when it says. Where `orchestration.vendor` is
set, the schedule file is read with the project's graph and declarations,
from the repository alone (no warehouse, no run history):

- ``deadline_unreachable`` (high): a declared ``freshness.deadline`` whose
  model no trigger in the file reaches in the window before it on some day of
  the coming year, in the declaration's zone: its own ``on_cron`` entry, or the
  ``on_cron`` entries below a ``downstream`` one. Each declared deadline is
  judged, the ones listed under ``not_carried`` (one policy per asset) too. An
  ``on_cron`` entry whose ticks miss its own freshness policy (the window a
  hand edit left) is the same finding.
- ``root_untriggered`` (high): a model with no model above it that no trigger
  reaches, with a declared freshness on it or below it. An ``on_cron``
  consumer waits for every model it reads to be built, so it waits for a root
  nothing runs.
- ``schedule_entry_dangling`` (medium): an entry naming a model or source the
  project no longer defines.
- ``airflow_dependency_refused`` (high, Airflow alone): a scheduled model that
  reads one on another cron or time zone, or one nothing schedules. The renderer
  refuses it, and one refusal stops every DAG.
- ``airflow_partitions_refused`` (high, Airflow alone): an entry with
  ``partitions``, whatever its trigger. The renderer refuses it too.
- ``orchestration_unloadable`` (high): the code location does not load
  (``dg check defs`` on a copy of the tree).

A class that could not run is named in ``suppressed``: ``orchestration`` where
no orchestration project is configured (never clean), and
``orchestration_load`` where the load was not run, which is always so for an
Airflow project: Dex loads no DAG, so the schedule alone is checked.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from .drift import DriftFinding
from .drift_codes import DriftCode

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = ["AXIS", "CLASSES", "Contract", "ScheduleRead", "check", "read_schedule"]

AXIS = "orchestration"

#: The ``suppressed`` keys this check reports under.
CLASSES = ("orchestration", "orchestration_load")

_YEAR = timedelta(days=366)

#: Why the class did not run where no orchestration project is configured.
NOT_CONFIGURED = (
    "no orchestration project is configured (orchestration.vendor is unset), "
    "so whether the project runs when it says was not checked"
)


#: Why the load did not run where Airflow, and not Dagster, runs the schedule.
AIRFLOW_NOT_LOADED = (
    "orchestration.vendor is airflow, and Dex does not load Airflow DAGs: whether "
    "the DAGs import was not checked (`airflow dags list-import-errors` in the "
    "scheduler's environment says)"
)


@dataclass
class Contract:
    """What the check found, and the classes it could not run."""

    findings: list[DriftFinding] = field(default_factory=list)
    suppressed: dict[str, str] = field(default_factory=dict)
    warnings: list[str] = field(default_factory=list)


def check(engine: DexEngine, *, load: bool = True) -> Contract:
    """The orchestration contract of ``engine``'s project as it stands."""

    out = Contract()
    if not engine.config.orchestration.enabled or engine.repo_root is None:
        out.suppressed["orchestration"] = NOT_CONFIGURED
        out.suppressed["orchestration_load"] = NOT_CONFIGURED
        return out
    _schedule(engine, out)
    if not load:
        out.suppressed["orchestration_load"] = "not_selected"
    elif engine.config.orchestration.vendor == "dagster":
        _load(engine, out)
    else:
        out.suppressed["orchestration_load"] = AIRFLOW_NOT_LOADED
    return out


# --- the schedule ------------------------------------------------------------------


@dataclass
class ScheduleRead:
    """The schedule file read with the project's graph and derivation, or why
    it was not: ``reason_code`` and ``reason`` are set exactly when it was not."""

    path: str | None = None
    schedule: Any = None
    graph: Any = None
    derivation: Any = None
    settings: Any = None
    known_models: frozenset[str] = frozenset()
    #: The whole project read, installed packages' models included.
    project: Any = None
    reason_code: str | None = None
    reason: str | None = None


def read_schedule(engine: DexEngine) -> ScheduleRead:
    """``dex_schedule.yml`` with the graph and derivation it is judged against,
    from the repository alone: no warehouse and no run history. Shared by
    ``maintain verify`` and ``maintain coverage`` (#1755)."""

    from .. import orchestration_derivation as od
    from ..errors import DexError
    from ..orchestration_schedule import SCHEDULE_FILE, ScheduleFileError, load_schedule
    from ..transform.commands import _has_dbt_project
    from ..transform.orchestration_edits import orchestration_surface
    from ..transform.orchestration_schedule_plan import _graph, _settings

    if not engine.config.orchestration.enabled or engine.repo_root is None:
        return ScheduleRead(
            reason_code="orchestration_unconfigured", reason=NOT_CONFIGURED
        )
    if not _has_dbt_project(engine):
        return ScheduleRead(
            reason_code="no_dbt_project",
            reason=(
                "no dbt project, so the schedule was not held to the project's graph"
            ),
        )
    surface = orchestration_surface(engine.config, engine.require_repo_root("verify"))
    if surface is None:
        return ScheduleRead(
            reason_code="orchestration_unconfigured", reason=NOT_CONFIGURED
        )
    path = f"{str(surface.path).rstrip('/')}/{SCHEDULE_FILE}"
    try:
        found = surface.read(path)
    except (DexError, OSError) as error:
        return ScheduleRead(
            path=path,
            reason_code="schedule_unreadable",
            reason=f"{path} could not be read: {error}",
        )
    if found is None:
        return ScheduleRead(
            path=path,
            reason_code="no_schedule_file",
            reason=f"{path} does not exist, so no schedule was checked",
        )
    try:
        schedule = load_schedule(found.content)
    except ScheduleFileError as error:
        return ScheduleRead(
            path=path,
            reason_code="schedule_does_not_load",
            reason=f"{path} does not load: {error}",
        )
    from ..dbt_project import load as load_project

    try:
        settings = _settings(engine)
        read = _graph(load_project(engine.project_dir()), [])
        # The catalog decides only a source's probe rung, which nothing here
        # reads: no connection is opened for it.
        derivation = od.derive(
            read.graph, settings, lambda _s: od.PartitionReading(status="unreadable")
        )
    except (DexError, ValueError) as error:
        return ScheduleRead(
            path=path,
            reason_code="graph_unreadable",
            reason=f"the project's graph could not be read for the schedule: {error}",
        )
    return ScheduleRead(
        path=path,
        schedule=schedule,
        graph=read.graph,
        derivation=derivation,
        settings=settings,
        # A package's model that only another package's model reads is one too.
        known_models=read.known_models | read.package_models,
        project=read,
    )


def _schedule(engine: DexEngine, out: Contract) -> None:
    read = read_schedule(engine)
    if read.reason is not None or read.path is None:
        # A file that does not load does not run either: the load check
        # reports it as unloadable, where it is run.
        out.suppressed["orchestration"] = read.reason or NOT_CONFIGURED
        return
    schedule, graph, derivation, path = (
        read.schedule,
        read.graph,
        read.derivation,
        read.path,
    )
    out.findings.extend(_dangling(schedule, graph, read.known_models, path))
    deadlines = _deadlines(schedule, graph, derivation, read.settings, path, out)
    judged = {f.identifier for f in deadlines}
    out.findings.extend(deadlines)
    out.findings.extend(_entry_windows(schedule, read.settings.now, path, judged, out))
    out.findings.extend(_roots(schedule, graph, derivation, path))
    if engine.config.orchestration.vendor == "airflow":
        out.findings.extend(
            _airflow_refusals(schedule, read.project, read.known_models, path, out)
        )
        out.findings.extend(_airflow_partitions(schedule, path))


def _dangling(
    schedule: Any, graph: Any, known: frozenset[str], path: str
) -> list[DriftFinding]:
    found: list[DriftFinding] = []
    for entry in schedule.entries:
        if entry.kind == "model":
            if entry.name in known or any(
                name.startswith(entry.name + ".v") for name in known
            ):
                continue
        elif entry.name in graph.sources:
            continue
        found.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=DriftCode.SCHEDULE_ENTRY_DANGLING,
                identifier=entry.name,
                severity="medium",
                detail=(
                    f"{path}:{entry.line}: the entry names {entry.kind} "
                    f"{entry.name}, which the project no longer defines; remove the "
                    "entry, or correct its name"
                ),
                data={
                    "kind": entry.kind,
                    "name": entry.name,
                    "schedule": path,
                    "line": entry.line,
                },
            )
        )
    return found


def _triggers(name: str, entries: dict[str, Any], graph: Any) -> list[Any]:
    """The ``on_cron`` entries whose runs build ``name``: its own, else those
    below it where its entry is ``downstream``."""

    from .. import orchestration_derivation as od

    entry = entries.get(name)
    if entry is None or entry.trigger == "none":
        return []
    if entry.trigger == "on_cron":
        return [entry]
    if entry.trigger != "downstream":
        return []
    models = set(graph.models)
    children = {
        n: frozenset(c for c in graph.children.get(n, ()) if c in models)
        for n in models
    }
    return [
        entries[below]
        for below in sorted(od._descendants(name, children))
        if below in entries and entries[below].trigger == "on_cron"
    ]


def _deadlines(
    schedule: Any,
    graph: Any,
    derivation: Any,
    settings: Any,
    path: str,
    out: Contract,
) -> list[DriftFinding]:
    from .. import orchestration_derivation as od
    from ..transform.orchestration_schedule_view import _model_entries

    entries = _model_entries(schedule, set(graph.models))
    found: list[DriftFinding] = []
    for name, node in sorted(graph.models.items()):
        declared = [d for d in node.declared if d.kind == "deadline"]
        if not declared:
            continue
        dropped = {
            (row.get("column"), row.get("field"))
            for row in derivation.rows.get(("model", name), {}).get("not_carried", [])
        }
        triggers = _triggers(name, entries, graph)
        for declaration in sorted(declared, key=lambda d: d.rank()):
            try:
                plan = od._deadline(name, declaration, settings)
            except od._RefusedError:
                # The plan refuses this declaration and says why: no trigger
                # could carry it, which `transform plan` already reports.
                continue
            policy = dict(plan.entry.freshness or ())
            missed = _missed(
                triggers,
                str(policy["deadline_cron"]),
                str(declaration.timezone),
                _seconds(str(policy["lower_bound_delta"])),
                settings.now,
            )
            if missed is None:
                continue
            not_carried = (declaration.column, declaration.field) in dropped
            what = (
                "no trigger in the schedule reaches it"
                if not triggers
                else f"no trigger reaches it {missed}"
            )
            hh, mm = declaration.deadline or (0, 0)
            found.append(
                DriftFinding.builtin(
                    axis=AXIS,
                    code=DriftCode.DEADLINE_UNREACHABLE,
                    identifier=name,
                    column=declaration.column,
                    severity="high",
                    detail=(
                        f"model {name}: the {hh:02d}:{mm:02d} "
                        f"{declaration.timezone} deadline declared at "
                        f"{declaration.path}"
                        + (
                            " (listed under not_carried: the entry carries "
                            "another policy)"
                            if not_carried
                            else ""
                        )
                        + f" cannot be met: {what}. {path} "
                        + _trigger_words(entries.get(name), triggers)
                    ),
                    data={
                        "model": name,
                        "declaration": declaration.path,
                        "deadline": f"{hh:02d}:{mm:02d}",
                        "timezone": declaration.timezone,
                        "not_carried": not_carried,
                        "schedule": path,
                        "triggers": [
                            {"model": t.name, "cron": t.cron, "tz": t.tz or "UTC"}
                            for t in triggers
                        ],
                    },
                )
            )
            break  # one finding per model, the tightest declaration first
    return found


def _trigger_words(entry: Any, triggers: list[Any]) -> str:
    if entry is None:
        return "has no entry for the model"
    if not triggers:
        return f"triggers it `{entry.trigger}`, and nothing below it runs on a cron"
    return "triggers it on " + ", ".join(
        f"{t.cron} ({t.tz or 'UTC'})"
        + ("" if t.name == entry.name else f" via {t.name}")
        for t in triggers
    )


def _missed(
    triggers: list[Any], deadline_cron: str, tz: str, window: int, now: datetime
) -> str | None:
    """Where the first deadline of the coming year has no trigger tick in the
    ``window`` seconds before it, or ``None`` where every one does."""

    from ..transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    end = start + _YEAR
    delta = timedelta(seconds=window)
    ticked = sorted(
        {
            at
            for t in triggers
            for at in ticks(str(t.cron), t.tz or "UTC", start - delta - _YEAR, end)
        }
    )
    for deadline in ticks(deadline_cron, tz, start, end):
        at = bisect.bisect_left(ticked, deadline - delta)
        if at < len(ticked) and ticked[at] < deadline:
            continue
        local = deadline.astimezone(_zone(tz))
        return f"in the {_lag(window)} before it on {local.date().isoformat()}"
    return None


def _entry_windows(
    schedule: Any, now: datetime, path: str, judged: set[str | None], out: Contract
) -> list[DriftFinding]:
    """Each ``on_cron`` entry whose ticks miss its own freshness policy, for a
    model the declared deadlines did not already report."""

    from ..transform.orchestration_schedule_view import judge

    found: list[DriftFinding] = []
    for entry in schedule.models():
        if entry.name in judged:
            continue
        if entry.trigger != "on_cron" or entry.freshness is None or not entry.cron:
            continue
        try:
            missed = judge(entry, now)
        except Exception as error:  # a cron the judge cannot read: said
            out.warnings.append(
                f"{path}: the entry for model {entry.name} was not judged against "
                f"its freshness policy ({type(error).__name__})"
            )
            continue
        if missed is None:
            continue
        if "not_judged" in missed:
            out.warnings.append(
                f"{path}: the entry for model {entry.name} was not judged against "
                f"its freshness policy: {missed['not_judged']}"
            )
            continue
        found.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=DriftCode.DEADLINE_UNREACHABLE,
                identifier=entry.name,
                severity="high",
                detail=(
                    f"{path}:{entry.line}: the trigger of model {entry.name} "
                    f"({entry.cron}, {entry.tz or 'UTC'}) ticks outside its "
                    f"{missed['policy']} window on {missed['day']} "
                    f"({missed['detail']})"
                ),
                data={
                    "model": entry.name,
                    "schedule": path,
                    "line": entry.line,
                    **missed,
                },
            )
        )
    return found


def _roots(schedule: Any, graph: Any, derivation: Any, path: str) -> list[DriftFinding]:
    from .. import orchestration_derivation as od
    from ..transform.orchestration_schedule_view import orphans

    models = set(graph.models)
    children = {
        n: frozenset(c for c in graph.children.get(n, ()) if c in models)
        for n in models
    }
    parented = {c for kids in children.values() for c in kids}
    declared = {n for n, node in graph.models.items() if node.declared}
    found: list[DriftFinding] = []
    unreached, _warnings = orphans(graph, derivation, schedule, path=path)
    for record in unreached:
        name = record["model"]
        if name in parented:
            continue
        consumers = sorted(({name} | od._descendants(name, children)) & declared)
        if not consumers:
            continue
        found.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=DriftCode.ROOT_UNTRIGGERED,
                identifier=name,
                severity="high",
                detail=(
                    f"{path}: model {name} has no model above it and no trigger "
                    f"reaches it ({record['reason']}), so "
                    + _held_up(name, consumers)
                    + "; give it a cron, or a consumer below it that runs on one"
                ),
                data={
                    "model": name,
                    "reason": record["reason"],
                    "consumers": consumers,
                    "schedule": path,
                    **({"line": record["line"]} if "line" in record else {}),
                },
            )
        )
    return found


def _held_up(name: str, consumers: list[str]) -> str:
    """What waits on an untriggered root: its own declared freshness, the
    models below it that declare one, or both."""

    below = [c for c in consumers if c != name]
    parts = []
    if name in consumers:
        parts.append("the freshness it declares is never met")
    if below:
        many = len(below) > 1
        parts.append(
            ", ".join(below)
            + (", which declare" if many else ", which declares")
            + " freshness, "
            + ("wait" if many else "waits")
            + " for a model nothing runs"
        )
    return ", and ".join(parts)


# --- the Airflow renderer's refusals ------------------------------------------------


def _airflow_refusals(
    schedule: Any, project: Any, known: frozenset[str], path: str, out: Contract
) -> list[DriftFinding]:
    """Each dependency :func:`exmergo_dex_core.airflow.build_dags` refuses, all of
    them at once: it stops at the first, and no DAG of the project loads.

    Walked as it walks the manifest: from each ``on_cron`` entry back through the
    models it reads, straight through a node with no entry of its own (an
    ephemeral model, a snapshot, a seed)."""

    models = set(project.graph.models)
    others = known - models
    parents: dict[str, set[str]] = {}
    for parent, children in project.run_children.items():
        for child in children:
            parents.setdefault(child, set()).add(parent)
    entries: dict[str, Any] = {}
    for entry in schedule.models():
        entries.setdefault(project.version_of(entry.name) or entry.name, entry)

    def built(name: str) -> bool:
        return name in models or (
            name in others and name.lower() not in project.ephemeral
        )

    def read_by(name: str) -> set[str]:
        found: set[str] = set()
        seen = {name}
        pending = list(parents.get(name, ()))
        while pending:
            parent = pending.pop()
            if parent in seen:
                continue
            seen.add(parent)
            if built(parent):
                found.add(parent)
            else:
                pending.extend(parents.get(parent, ()))
        return found

    visited: set[tuple[str, tuple[str, str]]] = set()
    refused: dict[tuple[str, str], set[tuple[str, str]]] = {}
    unknown: set[str] = set()
    for root, entry in entries.items():
        if entry.trigger != "on_cron" or not built(root):
            continue
        clock = _clock(entry)
        pending = [root]
        while pending:
            name = pending.pop()
            if (name, clock) in visited:
                continue
            visited.add((name, clock))
            for parent in read_by(name):
                upstream = entries.get(parent)
                if upstream is not None and upstream.trigger == "on_cron":
                    if _clock(upstream) != clock:
                        refused.setdefault((name, parent), set()).add(clock)
                        continue
                elif upstream is None or upstream.trigger == "none":
                    if parent in project.package_models and not project.manifest_read:
                        # Only a manifest says whether a package builds it.
                        unknown.add(parent)
                        continue
                    refused.setdefault((name, parent), set()).add(clock)
                # Past an unscheduled model too, so every missing entry is named.
                pending.append(parent)
    if unknown:
        out.warnings.append(
            f"{path}: whether the Airflow DAGs load was not fully checked: with no "
            "dbt manifest, Dex cannot tell whether these installed package models "
            "are built and need an entry: " + ", ".join(sorted(unknown))
        )
    return [
        _refusal(name, parent, sorted(clocks), entries, project, path)
        for (name, parent), clocks in sorted(refused.items())
    ]


def _airflow_partitions(schedule: Any, path: str) -> list[DriftFinding]:
    """Each entry with ``partitions``, which the renderer refuses before it reads
    any trigger, so one no cron reaches stops every DAG too."""

    return [
        DriftFinding.builtin(
            axis=AXIS,
            code=DriftCode.AIRFLOW_PARTITIONS_REFUSED,
            identifier=entry.name,
            severity="high",
            detail=(
                f"{path}:{entry.line}: model {entry.name} is built in partitions, "
                "which the Airflow DAGs cannot do, so the entry is refused and no "
                "DAG loads; drop the partitions the model declares, or "
                "`partitions` from the entry"
            ),
            data={"model": entry.name, "schedule": path, "line": entry.line},
        )
        for entry in schedule.models()
        if entry.partitions is not None
    ]


def _clock(entry: Any) -> tuple[str, str]:
    return str(entry.cron), str(entry.tz or "UTC")


def _refusal(
    name: str,
    parent: str,
    clocks: list[tuple[str, str]],
    entries: dict[str, Any],
    project: Any,
    path: str,
) -> DriftFinding:
    entry, upstream = entries.get(name), entries.get(parent)
    crosses = upstream is not None and upstream.trigger == "on_cron"
    runs = ", ".join(f"{cron} ({tz})" for cron, tz in clocks)
    detail = f"{path}: model {name} runs on {runs} and reads {parent}, "
    data: dict[str, Any] = {
        "model": name,
        "clocks": [{"cron": cron, "tz": tz} for cron, tz in clocks],
        "upstream": parent,
        "schedule": path,
    }
    if crosses:
        cron, tz = _clock(upstream)
        detail += f"which runs on {cron} ({tz})"
        fix = f"give both one cron and time zone, or {parent} the trigger `downstream`"
        data.update(reason="other_schedule", upstream_cron=cron, upstream_tz=tz)
    else:
        detail += (
            "which has no entry" if upstream is None else "whose trigger is `none`"
        )
        if parent in project.package_models:
            detail += " (an installed package's model: Dex derives no entry for one)"
        fix = f"give {parent} an entry with `trigger: downstream`"
        data["reason"] = "unscheduled"
    if entry is not None:
        data["line"] = entry.line
    return DriftFinding.builtin(
        axis=AXIS,
        code=DriftCode.AIRFLOW_DEPENDENCY_REFUSED,
        identifier=name,
        severity="high",
        detail=(
            f"{detail}. Airflow gets one DAG per cron and time zone, holding every "
            f"model its models read, so this is refused and no DAG loads; {fix}"
        ),
        data=data,
    )


# --- the code location -------------------------------------------------------------


def _load(engine: DexEngine, out: Contract) -> None:
    from ..dagster_dependency import DagsterDependencyError
    from ..errors import DexError
    from ..transform.orchestration_load_check import (
        CodeLocationLoadError,
        check_code_location,
    )

    path = engine.config.orchestration.path
    try:
        check_code_location(engine, [], [], no_parse=False)
    except DagsterDependencyError as error:
        out.suppressed["orchestration_load"] = (
            f"the code location at {path} was not loaded: {error}"
        )
    except CodeLocationLoadError as error:
        out.findings.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=DriftCode.ORCHESTRATION_UNLOADABLE,
                identifier=path,
                severity="high",
                detail=f"the code location at {path} does not load: {error}",
                data={"path": path},
            )
        )
    except (DexError, OSError) as error:
        out.suppressed["orchestration_load"] = (
            f"the code location at {path} could not be loaded: {error}"
        )


def _seconds(text: str) -> int:
    from ..semantic_declarations import lag_seconds

    return lag_seconds(text)


def _lag(seconds: int) -> str:
    from ..semantic_declarations import normalized_lag

    return normalized_lag(seconds)


def _zone(tz: str) -> Any:
    from zoneinfo import ZoneInfo

    return ZoneInfo(tz)
