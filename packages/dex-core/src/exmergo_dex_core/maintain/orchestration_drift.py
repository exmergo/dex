"""The orchestration layer's drift (#1736): the schedule against its derivation.

The orchestration project drifts like any other layer: a declaration changes
and nobody re-plans, someone edits ``dex_schedule.yml`` by hand, or a source's
table is repartitioned and the probe the catalog would now give it changes.
``maintain check`` reads it on its own axis, ``orchestration``, free on every
connector (the catalog's partitioning is metadata):

- ``orchestration_stale``: an entry Dex wrote that the declarations and the
  catalog would now derive differently, or would add or drop, naming the model
  or source and the fields; a probe names the ``rung`` it would now take and
  why.
- ``schedule_hand_edited``: an entry that differs from what Dex wrote, which a
  person owns and ``maintain reconcile`` never re-derives.
- ``orchestration_definition_changed``: a ``defs.yaml`` under
  ``orchestration.path`` added, removed or changed since ``maintain snapshot``.
- ``deadline_at_risk`` (#1734): a model whose runs' 95th percentile, from
  trigger to end, exceeds the lead its schedule leaves before the deadline
  (medium), or one of whose runs already ended after the deadline (high), read
  from Dagster's run history (:mod:`.deadline_risk`); ``deadline_unchecked``
  (low) where that history was not read or holds too few runs, so a deadline
  is never read as safe on no evidence.

What Dex wrote is the derivation the newest applied plan recorded, else each
entry as the snapshot pinned it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .drift import DriftFinding
from .drift_codes import DriftCode

if TYPE_CHECKING:
    from ..engine import DexEngine
    from .snapshot import OrchestrationLayer, Snapshot

__all__ = ["AXIS", "DEADLINE_RUNS", "OrchestrationDrift", "orchestration_drift"]

AXIS = "orchestration"

#: How many of the instance's newest runs a deadline is held to.
DEADLINE_RUNS = 100


class OrchestrationDrift:
    """The axis's findings, its warnings, and the comparison they came from,
    which ``maintain reconcile`` plans from."""

    def __init__(
        self,
        findings: list[DriftFinding],
        warnings: list[str],
        comparison: Any = None,
    ) -> None:
        self.findings = findings
        self.warnings = warnings
        self.comparison = comparison
        #: Each deadline's reading (#1734), which reconcile proposes leads from.
        self.risks: list[Any] = []


def _fields(row: dict[str, Any]) -> str:
    fields = row.get("fields") or []
    return ", ".join(fields) if fields else "the entry"


def _stale(row: dict[str, Any], path: str) -> DriftFinding:
    label = f"{row['kind']} {row['name']}"
    reason = row["reason"]
    if reason == "not_written":
        detail = (
            f"{path}: the declarations give {label} an entry the file does not "
            "hold; re-plan, or run `maintain reconcile orchestration`"
        )
    elif reason == "not_derived":
        detail = (
            f"{path}: Dex wrote the entry for {label}, and the declarations no "
            "longer give it one"
        )
    else:
        detail = (
            f"{path}: the declarations or the catalog changed since the entry for "
            f"{label} was derived: {_fields(row)} would now be derived differently"
        )
        if row.get("rung"):
            detail += f"; the probe would now take rung {row['rung']}"
            if row.get("probe_reason"):
                detail += f" ({row['probe_reason']})"
    return DriftFinding.builtin(
        axis=AXIS,
        code=DriftCode.ORCHESTRATION_STALE,
        identifier=row["name"],
        severity="medium",
        detail=detail,
        data={**row, "schedule": path},
    )


def _hand(row: dict[str, Any], path: str) -> DriftFinding:
    label = f"{row['kind']} {row['name']}"
    what = {
        "edited": f"the entry for {label} was edited by hand",
        "added": f"the entry for {label} was added by hand",
        "removed": f"the entry for {label} Dex wrote was removed by hand",
    }[row["reason"]]
    if row.get("fields"):
        what += f" and differs from its derivation in {_fields(row)}"
    return DriftFinding.builtin(
        axis=AXIS,
        code=DriftCode.SCHEDULE_HAND_EDITED,
        identifier=row["name"],
        severity="low",
        detail=f"{path}: {what}; reconcile keeps it as written",
        data={**row, "schedule": path},
    )


def _definitions(
    before: dict[str, str],
    after: dict[str, str],
    *,
    before_complete: bool = True,
    after_complete: bool = True,
) -> list[DriftFinding]:
    """A ``defs.yaml`` added, removed or changed. A path one side lacks is
    reported only where that side fingerprinted every file: a walk cut short
    by the cap or the depth limit says nothing about a path it never reached."""

    found: list[DriftFinding] = []
    for path in sorted(set(before) | set(after)):
        old, new = before.get(path), after.get(path)
        if old == new:
            continue
        if (old is None and not before_complete) or (
            new is None and not after_complete
        ):
            continue
        change = "added" if old is None else "removed" if new is None else "changed"
        found.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=DriftCode.ORCHESTRATION_DEFINITION_CHANGED,
                identifier=path,
                severity="low",
                detail=f"{path} was {change} since the snapshot",
                data={"path": path, "change": change},
            )
        )
    return found


def definition_drift(
    pinned: OrchestrationLayer, current: OrchestrationLayer
) -> list[DriftFinding]:
    """The ``defs.yaml`` files that differ between two fingerprints, less any
    either side could not read."""

    unread = set(pinned.definitions_unread) | set(current.definitions_unread)
    return _definitions(
        {p: h for p, h in pinned.definitions.items() if p not in unread},
        {p: h for p, h in current.definitions.items() if p not in unread},
        before_complete=pinned.definitions_complete,
        after_complete=current.definitions_complete,
    )


def _lag(seconds: int | None) -> str:
    from ..semantic_declarations import normalized_lag

    return "an unknown time" if seconds is None else normalized_lag(max(seconds, 1))


def deadline_columns(engine: DexEngine, model: str) -> list[str]:
    """The columns of ``model`` declaring a ``freshness.deadline``, read from
    the project's YAML as it stands; none where there is no dbt project."""

    from ..transform.commands import _has_dbt_project

    if not _has_dbt_project(engine):
        return []
    from ..dbt_project import load as load_project
    from ..transform.declarations import post_change_files
    from ..transform.drafting import read_declared

    try:
        files = post_change_files(load_project(engine.project_dir()), [])
        stated = read_declared(files, model)
    except Exception:  # a project that does not read names no column
        return []
    found: list[str] = []
    for column, declared in sorted((stated.get("columns") or {}).items()):
        fresh = declared.get("freshness") if isinstance(declared, dict) else None
        if isinstance(fresh, dict) and fresh.get("deadline"):
            found.append(str(column))
    return found


def _declaration(engine: DexEngine, model: str) -> str:
    columns = deadline_columns(engine, model)
    if len(columns) == 1:
        return f"model {model}'s columns.{columns[0]}.freshness.deadline"
    return f"model {model}'s freshness.deadline"


def _risk_finding(engine: DexEngine, risk: Any, path: str) -> DriftFinding:
    from .deadline_risk import PERCENTILE

    data = {**risk.to_json(), "schedule": path}
    if not risk.transit.measured:
        return DriftFinding.builtin(
            axis=AXIS,
            code=DriftCode.DEADLINE_UNCHECKED,
            identifier=risk.model,
            severity="low",
            detail=(
                f"{path}: model {risk.model}'s deadline ({risk.deadline_cron}, "
                f"{risk.tz}) was not held to its runs ({risk.transit.reason_code}), "
                "so whether it is at risk is unknown, not safe"
            ),
            data=data,
        )
    p95 = risk.transit.value
    detail = (
        f"{path}: model {risk.model}'s runs take {_lag(p95)} from trigger to end "
        f"at the {PERCENTILE}th percentile over {risk.transit.sample_size} runs, "
        f"against the {_lag(risk.lead_seconds)} its schedule leaves before the "
        f"deadline ({risk.deadline_cron}, {risk.tz})"
    )
    late = risk.late.value or 0
    if late:
        detail += f"; {late} run(s) already ended after the deadline"
    if risk.proposed_lead_seconds is not None:
        detail += (
            f"; `maintain reconcile orchestration` proposes a lead of "
            f"{_lag(risk.proposed_lead_seconds)}"
        )
    elif risk.unreachable:
        detail += (
            f"; the deadline cannot be met by moving the trigger, since a lead past "
            f"{_lag(risk.interval_seconds)} (the deadline's smallest interval "
            f"between ticks) would start a run before the previous deadline: "
            f"revisit {_declaration(engine, risk.model)}, or make the run faster"
        )
        data["declaration"] = _declaration(engine, risk.model)
    return DriftFinding.builtin(
        axis=AXIS,
        code=DriftCode.DEADLINE_AT_RISK,
        identifier=risk.model,
        severity=risk.severity,
        detail=detail,
        data=data,
    )


def _deadlines(engine: DexEngine) -> tuple[list[DriftFinding], list[str], list[Any]]:
    """Each deadline of the schedule held to Dagster's run history (#1734)."""

    from .dagster_runs import UNCONFIGURED, read_dagster_runs
    from .deadline_risk import _deadline_entries, deadline_risks
    from .incident_sources import _graph, _schedule_file

    if engine.repo_root is None:
        return [], [], []
    from pathlib import Path

    root = Path(engine.repo_root)
    orchestration = engine.config.orchestration
    schedule, _found = _schedule_file(root, orchestration.path)
    if not _deadline_entries(schedule):
        return [], [], []
    from ..orchestration_schedule import SCHEDULE_FILE

    if orchestration.vendor != "dagster":
        # An instance kept from before a cutover timed another runtime's runs.
        return (
            [],
            [
                "orchestration axis: Airflow runs this schedule and Dex reads no "
                "Airflow run history, so the schedule's deadlines were not held to "
                "run durations (deadline_at_risk is not checked)"
            ],
            [],
        )
    path = f"{orchestration.path.rstrip('/')}/{SCHEDULE_FILE}"
    read = read_dagster_runs(
        orchestration.instance, runs=DEADLINE_RUNS, include_checks=False
    )
    if read.reason_code == UNCONFIGURED:
        return (
            [],
            [
                "orchestration axis: no orchestration.instance is configured, so "
                "the schedule's deadlines were not held to run durations "
                "(deadline_at_risk is not checked)"
            ],
            [],
        )
    if read.reason_code is not None or read.runs is None:
        risks = deadline_risks(
            None, schedule, reason_code=read.reason_code or "schema_unrecognised"
        )
    else:
        graph, _ = _graph(root, orchestration.path)
        risks = deadline_risks(read.runs, schedule, graph=graph)
    findings = [
        _risk_finding(engine, risk, path)
        for risk in risks
        if risk.at_risk or not risk.transit.measured
    ]
    return findings, [], risks


def orchestration_drift(engine: DexEngine, snap: Snapshot) -> OrchestrationDrift | None:
    """The orchestration axis against ``snap``, or ``None`` where orchestration
    is off."""

    if not engine.config.orchestration.enabled or engine.repo_root is None:
        return None
    drift = _drift(engine, snap)
    found, warned, risks = _deadlines(engine)
    drift.findings.extend(found)
    drift.warnings.extend(warned)
    drift.risks = risks
    return drift


def _drift(engine: DexEngine, snap: Snapshot) -> OrchestrationDrift:
    from ..errors import DexError
    from ..orchestration_schedule import ScheduleFileError
    from ..transform.orchestration_schedule_plan import compare_schedule
    from .snapshot import orchestration_layer

    findings: list[DriftFinding] = []
    warnings: list[str] = []
    pinned = snap.orchestration_layer
    if pinned is None:
        warnings.append(
            "orchestration axis: the baseline holds no orchestration layer (pinned "
            "before it was fingerprinted, or with orchestration off), so a defs.yaml "
            "change is not compared; re-run `maintain snapshot`"
        )
    else:
        current = orchestration_layer(engine.config, engine.repo_root)
        if current is not None:
            unread = set(pinned.definitions_unread) | set(current.definitions_unread)
            findings.extend(definition_drift(pinned, current))
            if unread:
                warnings.append(
                    "orchestration axis: "
                    + ", ".join(sorted(unread))
                    + " could not be read at the snapshot or now, so "
                    + ("it was" if len(unread) == 1 else "they were")
                    + " not compared"
                )
            if not (pinned.definitions_complete and current.definitions_complete):
                warnings.append(
                    "orchestration axis: the defs.yaml files under "
                    f"{engine.config.orchestration.path} were not all fingerprinted "
                    "(past the file cap or the depth limit), so a change to one left "
                    "out is not reported"
                )

    from ..transform.commands import _has_dbt_project

    if not _has_dbt_project(engine):
        warnings.append(
            "orchestration axis: no dbt project, so the schedule was not compared "
            "with its derivation"
        )
        return OrchestrationDrift(findings, warnings)
    from ..dbt_project import load as load_project

    fallback = None
    if pinned is not None and pinned.unread is None:
        fallback = {
            tuple(key.split(":", 1)): value for key, value in pinned.entries.items()
        }
    try:
        comparison = compare_schedule(
            engine,
            load_project(engine.project_dir()),
            fallback=fallback,  # type: ignore[arg-type]
        )
    except ScheduleFileError as error:
        warnings.append(
            f"orchestration axis: the schedule file does not load, so it was not "
            f"compared with its derivation: {error}"
        )
        return OrchestrationDrift(findings, warnings)
    except (DexError, ValueError) as error:
        warnings.append(
            "orchestration axis: the schedule could not be derived, so it was not "
            f"compared: {error}"
        )
        return OrchestrationDrift(findings, warnings)
    if comparison is None:
        return OrchestrationDrift(findings, warnings)
    if comparison.reference == "none":
        warnings.append(
            f"orchestration axis: no applied plan recorded a derivation of "
            f"{comparison.path} and no snapshot pinned it, so no entry can be told "
            "stale from hand-edited; re-run `maintain snapshot`"
        )
    warnings.extend(f"orchestration axis: {m}" for m in comparison.refused)
    findings.extend(_stale(row, comparison.path) for row in comparison.stale)
    findings.extend(_hand(row, comparison.path) for row in comparison.hand_edited)
    return OrchestrationDrift(findings, warnings, comparison)
