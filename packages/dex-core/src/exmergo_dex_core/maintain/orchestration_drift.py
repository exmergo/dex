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

What Dex wrote is the derivation the newest applied plan recorded, else each
entry as the snapshot pinned it.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .drift import DriftFinding

if TYPE_CHECKING:
    from ..engine import DexEngine
    from .snapshot import Snapshot

__all__ = ["AXIS", "OrchestrationDrift", "orchestration_drift"]

AXIS = "orchestration"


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
    return DriftFinding(
        axis=AXIS,
        code="orchestration_stale",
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
    return DriftFinding(
        axis=AXIS,
        code="schedule_hand_edited",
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
            DriftFinding(
                axis=AXIS,
                code="orchestration_definition_changed",
                identifier=path,
                severity="low",
                detail=f"{path} was {change} since the snapshot",
                data={"path": path, "change": change},
            )
        )
    return found


def orchestration_drift(engine: DexEngine, snap: Snapshot) -> OrchestrationDrift | None:
    """The orchestration axis against ``snap``, or ``None`` where orchestration
    is off."""

    from ..errors import DexError
    from ..orchestration_schedule import ScheduleFileError
    from ..transform.orchestration_schedule_plan import compare_schedule
    from .snapshot import orchestration_layer

    if not engine.config.orchestration.enabled or engine.repo_root is None:
        return None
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
            findings.extend(
                _definitions(
                    {p: h for p, h in pinned.definitions.items() if p not in unread},
                    {p: h for p, h in current.definitions.items() if p not in unread},
                    before_complete=pinned.definitions_complete,
                    after_complete=current.definitions_complete,
                )
            )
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
