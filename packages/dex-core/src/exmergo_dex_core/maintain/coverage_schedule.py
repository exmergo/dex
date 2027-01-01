"""Which models the schedule reaches, for ``maintain coverage`` (#1755).

``maintain coverage`` says which models no test reaches; this section says
which no schedule reaches. Where ``orchestration.vendor`` is set it reads
``dex_schedule.yml`` with the project's graph and declarations, as ``maintain
verify``'s orchestration contract does, from the repository alone (no
warehouse, no run history, no Dagster):

- one record per selected model the schedule can name, with its own entry's
  ``trigger``, ``cron``, ``tz``, ``evidence`` and ``line``, and ``reached_by``,
  the ``on_cron`` entries whose runs build it (its own, or those below a
  ``downstream`` entry);
- a model no trigger reaches is an orphan, listed first with a ``reason``
  (``no_entry``, ``trigger_none``, ``no_scheduled_model_below``) and the
  ``declaration`` that would schedule it;
- ``summary.models.scheduled``, the selected models a trigger reaches over the
  selected models the schedule can name, ``complete`` when every one is.

A model the schedule cannot name (an ephemeral model, which builds no asset; a
package's model; a disabled one) leaves the denominator and is counted under
``not_assets``. Where the schedule could not be read the section says so with
a ``reason_code``, never as a project with nothing to schedule.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = ["MODEL_CAP", "OF", "schedule_not_read", "schedule_section"]

#: Model records listed without ``--full``; orphans come first, so the cap
#: never hides one behind a scheduled model.
MODEL_CAP = 25

#: The most ``on_cron`` entries named per model; the rest are counted.
REACHED_BY_CAP = 10

#: What the ratio's denominator is.
OF = (
    "enabled project models the schedule can name (ephemeral, package and "
    "disabled models excluded)"
)


def schedule_not_read(reason: str) -> dict[str, Any]:
    """The section where coverage stopped before it had an inventory to hold
    the schedule against: ``not_read`` with the same reason, and no ratio."""

    return {"status": "not_read", "reason_code": "no_inventory", "reason": reason}


def schedule_section(
    engine: DexEngine, labels: Iterable[str], *, scoped: bool, full: bool
) -> tuple[dict[str, Any], dict[str, Any] | None, int, list[str]]:
    """The ``schedule`` section for the selected models ``labels`` (by label, a
    version as ``<model>.v<N>``): the section, the summary ratio (``None``
    where the schedule was not read), how many records the cap cut, and notes.
    """

    from ..transform.orchestration_schedule_view import _model_entries, orphans
    from .orchestration_contract import _triggers, read_schedule

    read = read_schedule(engine)
    if read.reason is not None or read.path is None:
        section: dict[str, Any] = {
            "status": "not_read",
            "reason_code": read.reason_code,
            "reason": read.reason,
        }
        if read.path is not None:
            section["schedule"] = read.path
        return section, None, 0, [f"no model's schedule was read: {read.reason}"]

    graph, schedule, path = read.graph, read.schedule, str(read.path)
    selected = set(labels)
    nameable = selected & set(graph.models)
    not_assets = sorted(selected - nameable)
    entries = _model_entries(schedule, set(graph.models))
    orphaned = {
        record["model"]: record
        for record in orphans(graph, read.derivation, schedule, path=path)[0]
        if record["model"] in nameable
    }

    records: list[dict[str, Any]] = []
    by_trigger = {"on_cron": 0, "downstream": 0, "none": 0, "no_entry": 0}
    for name in sorted(nameable):
        entry = entries.get(name)
        record: dict[str, Any] = {
            "model": name,
            "trigger": entry.trigger if entry is not None else None,
            "reached": name not in orphaned,
        }
        by_trigger[entry.trigger if entry is not None else "no_entry"] += 1
        if entry is not None:
            if entry.name != name:
                # The component applies a bare name to the latest version; the
                # entry is read as this version's, and says so.
                record["entry"] = entry.name
            if entry.cron is not None:
                record["cron"] = entry.cron
                record["tz"] = entry.tz
            if entry.evidence:
                record["evidence"] = dict(entry.evidence)
            record["line"] = entry.line
        reached_by = [t.name for t in _triggers(name, entries, graph)]
        if reached_by:
            cut = reached_by if full else reached_by[:REACHED_BY_CAP]
            record["reached_by"] = cut
            if len(cut) < len(reached_by):
                record["reached_by_elided"] = len(reached_by) - len(cut)
        if name in orphaned:
            record["reason"] = orphaned[name]["reason"]
            record["declaration"] = orphaned[name]["declaration"]
        records.append(record)
    # Orphans first, then by name: the models no trigger reaches are the answer.
    records.sort(key=lambda r: (r["reached"], r["model"]))
    elided = 0
    if not full and len(records) > MODEL_CAP:
        elided = len(records) - MODEL_CAP
        del records[MODEL_CAP:]

    reached = len(nameable) - len(orphaned)
    ratio = {
        "numerator": reached,
        "denominator": len(nameable),
        "of": OF + (" in scope" if scoped else ""),
        "complete": reached == len(nameable),
    }
    section = {
        "status": "read",
        "schedule": path,
        "orphans": len(orphaned),
        "by_trigger": by_trigger,
        "not_assets": {
            "count": len(not_assets),
            "models": not_assets if full else not_assets[:MODEL_CAP],
        },
        "models": records,
    }
    notes: list[str] = []
    if not_assets:
        notes.append(
            f"{len(not_assets)} selected model(s) are not in the schedule's "
            "denominator: an ephemeral model builds no asset, and a package's or "
            "disabled model has no entry; listed under data.schedule.not_assets"
        )
    if orphaned:
        notes.append(
            f"{len(orphaned)} model(s) no trigger in {path} reaches, listed first "
            "under data.schedule.models with the declaration that would schedule "
            "each"
        )
    if engine.config.orchestration.vendor == "airflow":
        notes.append(
            f"reach is read from {path} alone: whether Airflow loads it as DAGs "
            "was not checked. A dependency across two crons is refused there, and "
            "`maintain verify` names each"
        )
    if elided:
        notes.append(
            f"data.schedule.models lists {MODEL_CAP} of {len(nameable)} models, "
            f"orphans first; {elided} more are counted in data.elided.schedule, "
            "and --full lists them all"
        )
    return section, ratio, elided, notes
