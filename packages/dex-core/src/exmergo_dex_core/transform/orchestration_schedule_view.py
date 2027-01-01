"""What ``data.orchestration`` shows of the schedule a plan leaves (#1724).

:mod:`.orchestration_schedule_plan` derives the schedule and splices it into
the file (#1723). This module reads the file as the plan leaves it and adds
what a reviewer of the plan needs beside the entries:

- **The rows, changed first.** Every row whose ``status`` is not
  ``unchanged`` (added, changed, a hand edit or a hand removal that stands)
  comes before the unchanged ones; within each group, models before sources,
  each by name, so the order is the same whatever order the models were read
  in.
- **Orphans** (``data.orchestration.orphans``): a model no trigger reaches,
  which only a hand edit can leave, since the derivation gives every model an
  entry. A model is reached by an ``on_cron`` entry of its own, or by a
  ``downstream`` entry with a model below it, at any depth, that has an
  ``on_cron`` entry, an installed package's model between the two included,
  since ``AutomationCondition.any_downstream_conditions()``
  runs it when such a model's condition does. A model with no entry, an entry
  whose trigger is ``none``, or a ``downstream`` entry with no ``on_cron``
  entry below it is an orphan, with a warning naming the declaration that
  would schedule it. The file's ``jobs`` reach no model: a job runs checks
  alone (#1725). A source is never an orphan: nothing
  materializes a source, and one that is not observed is already said by the
  derivation's notes and the divergences.
- **A trigger outside its window** (``reason: outside_window`` under
  ``data.orchestration.divergences``): an ``on_cron`` entry edited or added by
  hand whose ticks miss its own freshness policy on some day of the coming
  year, the clocks' changes included. For ``materialized_by``, a deadline tick
  with no trigger tick in ``[deadline - lower_bound_delta, deadline)``: a
  trigger at the deadline itself starts a run that ends after it; for
  ``materialized_within``, two trigger ticks further apart than
  ``fail_window``. Ticks are placed as Dagster places them
  (:func:`~exmergo_dex_core.orchestration_derivation._tick`): a time the
  clocks skip at the first time after the gap, a time that happens twice at
  the second, and, for a cron that ticks every hour however written, at both
  passes of a repeated hour; and the two day fields combine as Dagster's
  iterator combines them (:func:`~exmergo_dex_core.cron.restricted_day_fields`:
  ``*/2`` restricts the days, ``*/1`` beside a ``*`` does not). Entries Dex
  wrote are not judged: the derivation places their triggers inside their
  windows by construction.
- **The probe price** (:mod:`.probe_cost`), on a Dagster project.

A payload that writes the schedule file itself is not derived over
(:mod:`.orchestration_schedule_plan`), and its file is read the same way
(:func:`written_by_payload`), with every entry the derivation would not write
as it stands judged as a hand edit.
"""

from __future__ import annotations

import bisect
import heapq
import math
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from .. import orchestration_derivation as od
from ..cron import restricted_day_fields
from ..orchestration_credits import ScheduledJob, estimate_credits
from ..semantic_declarations import normalized_lag

__all__ = [
    "complete",
    "judge",
    "ordered",
    "orphans",
    "outside_window",
    "ticks",
    "writes_schedule",
    "written_by_payload",
]

#: The statuses of a row the plan does not change.
UNCHANGED = "unchanged"

#: The divergence reasons of an entry that stands as a hand edit.
_HAND_KEPT = ("edited", "added", "not_derived")

#: How far ahead a window is judged: the coming year, a leap day included, as
#: the derivation reads it.
_YEAR = timedelta(days=366)


#: How far before the coming year a trigger tick is read at least: a week and a
#: day, the longest ``lower_bound_delta`` a weekly deadline allows; a longer
#: ``lower_bound_delta`` (a monthly deadline's) reads back that far instead.
_LOOKBACK = timedelta(days=8)

#: Longest possible gap between two ticks of any five-field cron that ticks at
#: all in the Gregorian calendar: 29 February across a non-leap century
#: (2096-02-29 to 2104-02-29 is eight years; restricted day-of-month and
#: day-of-week fields combine with OR, never AND). Searching further back
#: cannot find a tick and avoids date underflow on very large windows (#1851).
_MAX_CRON_GAP = timedelta(days=8 * 366)

#: Said beside every ``estimated_cost``: Dagster+ bills ops as well.
_OPS_NOT_INCLUDED = (
    "credits.estimated_cost prices model materializations only: Dagster+ also "
    "bills a credit for each op executed, at least one per run, which is not "
    "included, so the actual cost is higher for the same materializations"
)

_CRON_FIELDS = (
    (0, 59, {}),
    (0, 23, {}),
    (1, 31, {}),
    (
        1,
        12,
        {
            name: number
            for number, name in enumerate(
                (
                    "JAN",
                    "FEB",
                    "MAR",
                    "APR",
                    "MAY",
                    "JUN",
                    "JUL",
                    "AUG",
                    "SEP",
                    "OCT",
                    "NOV",
                    "DEC",
                ),
                start=1,
            )
        },
    ),
    (
        0,
        7,
        {
            name: number
            for number, name in enumerate(
                ("SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT")
            )
        },
    ),
)


def complete(
    engine: Any,
    report: dict[str, Any],
    graph: od.ProjectGraph,
    derivation: od.Derivation,
    text: str | None,
    *,
    path: str,
    now: datetime,
    version_of: Callable[[str], str | None] = lambda _name: None,
    package_models: frozenset[str] = frozenset(),
    run_children: Mapping[str, frozenset[str]] | None = None,
    snapshots: frozenset[str] = frozenset(),
    hand_kept: set[tuple[str, str]] | None = None,
) -> list[str]:
    """Order ``report``'s rows, and add its orphans, its outside-window
    divergences and its probe price, read from ``text``, the schedule file as
    the plan leaves it (``None`` where there is none). ``hand_kept`` names the
    entries judged against their windows, by default those ``report``'s
    divergences keep as hand edits. ``run_children`` is each node's children
    as a ``downstream`` entry's condition reaches them, installed packages'
    models included, by default ``graph``'s, and ``snapshots`` the nodes among
    them that run with the models below them. Returns the warnings."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule
    from . import probe_cost

    report["entries"] = ordered(report.get("entries") or [])
    schedule = None
    if text is not None:
        try:
            schedule = load_schedule(text)
        except ScheduleFileError:
            # The plan's own splice does not load: the code location's load
            # refuses it, naming why; nothing here reads it.
            schedule = None
    warnings: list[str] = []
    children = graph.children if run_children is None else run_children
    found, said = orphans(
        graph,
        derivation,
        schedule,
        path=path,
        children=children,
        package_models=package_models,
    )
    report["orphans"] = found
    warnings.extend(said)
    divergences = report.setdefault("divergences", [])
    late, said = outside_window(
        schedule, divergences, derivation, path=path, now=now, hand_kept=hand_kept
    )
    divergences.extend(late)
    warnings.extend(said)
    # Airflow's DAGs bill no Dagster+ credit and probe no source.
    if schedule is not None and engine.config.orchestration.vendor == "dagster":
        triggers = _triggers(graph, schedule, version_of, package_models)
        omitted = sorted(
            entry.name
            for entry in schedule.models()
            if entry.name in package_models
            and (
                entry.trigger == "on_cron"
                or (
                    entry.trigger == "downstream"
                    and od._descendants(entry.name, children) & triggers.keys()
                )
            )
        )
        if omitted:
            warnings.append(
                "Dagster+ credit estimate is partial: scheduled installed package "
                "models excluded from the count and cost: " + ", ".join(omitted)
            )
        price = engine.config.orchestration.dagster_credit_price_usd
        credits = estimate_credits(
            _materialization_jobs(
                graph, schedule, version_of, children, triggers, snapshots
            ),
            start=now,
            unit_price=Decimal(str(price)) if price is not None else None,
        )
        # Keep the count even when the USD estimate cannot be a JSON number.
        output: dict[str, int | float] = {
            "materializations_per_month": int(credits["materializations_per_month"])
        }
        if "estimated_cost" in credits:
            cost = float(credits["estimated_cost"])
            if math.isfinite(cost):
                output["estimated_cost"] = cost
                report.setdefault("notes", []).append(_OPS_NOT_INCLUDED)
            else:
                warnings.append(
                    "Dagster+ credit cost exceeds the JSON number range; "
                    "the plan reports only the materialization count"
                )
        report["credits"] = output
        observed = [
            e
            for e in schedule.sources()
            if e.trigger == "observation" and e.probe is not None
        ]
        warnings.extend(
            probe_cost.price(
                engine,
                report,
                observed,
                {name: source.relation for name, source in graph.sources.items()},
                unresolved=frozenset(
                    name
                    for name, source in graph.sources.items()
                    if source.placement_unresolved
                ),
            )
        )
    return warnings


def writes_schedule(engine: Any, orchestration_edits: Sequence[Any]) -> bool:
    """Whether ``orchestration_edits`` write the schedule file, where
    orchestration is on."""

    from .orchestration_edits import SCHEDULE_FILE, orchestration_surface

    surface = orchestration_surface(
        engine.config, engine.require_repo_root("reading the schedule")
    )
    if surface is None:
        return False
    path = f"{surface.path}/{SCHEDULE_FILE}"
    return any(e.path == path for e in orchestration_edits)


def written_by_payload(
    engine: Any,
    view: Any,
    edits: list[Any],
    orchestration_edits: Sequence[Any],
    path: str,
    *,
    catalog: Any = None,
) -> Any:
    """What a plan whose payload writes the schedule file itself reports: not
    derived over, and the file it writes read as :func:`complete` reads a
    derived one, an entry the derivation would not write as it stands judged
    against its window as a hand edit.

    Its jobs are read against the job the settings give (:func:`.left_behind`),
    and where the settings give none (``orchestration.scheduled_checks_cron``
    naming no day that exists) as written (:func:`.as_written`), with a note
    naming the setting's error: the plan applies the file, not the setting, so
    it is not refused for it. A plan that derives the schedule is."""

    from ..edits import EditOp
    from .orchestration_schedule_plan import (
        ScheduleOutcome,
        _catalog,
        _graph,
        _normalized,
        _settings,
    )
    from .plans import PlanError

    report: dict[str, Any] = {
        "schedule": path,
        "derived": False,
        "reason": "the payload writes the schedule file itself",
    }
    written = next(e for e in orchestration_edits if e.path == path)
    if written.op is EditOp.DELETE:
        return ScheduleOutcome(edit=None, report=report)
    text = written.new_content
    try:
        settings = _settings(engine)
        after = _graph(view, edits)
        derivation = od.derive(
            after.graph,
            settings,
            catalog if catalog is not None else _catalog(engine, view),
        )
    except PlanError as error:
        # The derivation is read only to say what the file leaves; a setting
        # it cannot read refuses nothing here, and is said.
        report["notes"] = [
            f"the schedule file was not read beside the derivation: {error}"
        ]
        return ScheduleOutcome(edit=None, report=report)
    from ..orchestration_schedule import ScheduleFileError, load_schedule

    derived = {e.identity: "\n".join(e.lines()) for e in derivation.entries}
    hand_kept: set[tuple[str, str]] = set()
    try:
        for entry in load_schedule(text).entries:
            identity = (entry.kind, entry.name)
            if _normalized(entry.text) != derived.get(identity):
                hand_kept.add(identity)
    except ScheduleFileError:
        pass
    warnings = complete(
        engine,
        report,
        after.graph,
        derivation,
        text,
        path=path,
        now=settings.now,
        version_of=after.version_of,
        package_models=after.package_models,
        run_children=after.run_children,
        snapshots=after.snapshots,
        hand_kept=hand_kept,
    )
    # Not derived over, so the file's job stands as written: one the settings
    # have moved past since the last plan wrote it is said (#1725).
    from . import orchestration_jobs_plan as jobs_plan
    from .declarations import post_change_files

    try:
        job = jobs_plan.derived_job(engine)
    except PlanError as error:
        # The payload's file is applied, not the settings: a setting naming no
        # day that exists refuses the plan that derives the job from it, and
        # here is said, with the file's jobs read as written.
        report.setdefault("notes", []).append(
            "the job the settings give was not derived, so the file's jobs are "
            f"read as written and not compared with the settings: {error}"
        )
        rows = jobs_plan.as_written(text)
    else:
        rows, said = jobs_plan.left_behind(
            text, job, jobs_plan.reference_jobs(engine, path)
        )
        warnings.extend(said)
    warnings.extend(
        jobs_plan.report_jobs(
            engine,
            report,
            rows,
            post_change_files(view, edits),
            now=settings.now,
            edits=edits,
        )
    )
    return ScheduleOutcome(edit=None, report=report, warnings=warnings)


# --- the rows -------------------------------------------------------------------


def ordered(rows: Sequence[Mapping[str, Any]]) -> list[Any]:
    """``rows``, the changed first, then the unchanged; within each, models
    before sources, each by name."""

    from .orchestration_schedule_plan import _row_order

    return sorted(
        rows,
        key=lambda row: (
            1 if row.get("status") == UNCHANGED else 0,
            *_row_order(row),
        ),
    )


# --- orphans --------------------------------------------------------------------


def orphans(
    graph: od.ProjectGraph,
    derivation: od.Derivation,
    schedule: Any,
    *,
    path: str,
    children: Mapping[str, frozenset[str]] | None = None,
    package_models: frozenset[str] = frozenset(),
) -> tuple[list[dict[str, Any]], list[str]]:
    """Each model of ``graph`` no trigger in ``schedule`` reaches, and a
    warning for each naming the declaration that would schedule it.
    ``children`` is each node's children, by default ``graph``'s, and
    ``package_models`` the installed packages' models among them, whose own
    schedules run what they read."""

    if schedule is None:
        return [], []
    models = set(graph.models)
    entries = _model_entries(schedule, models)
    if children is None:
        children = graph.children
    on_cron = {name for name, e in entries.items() if e.trigger == "on_cron"} | {
        e.name
        for e in schedule.models()
        if e.trigger == "on_cron" and e.name in package_models
    }
    derived = {e.name: e for e in derivation.entries if e.kind == "model"}
    found: list[dict[str, Any]] = []
    warnings: list[str] = []
    for name in sorted(models):
        entry = entries.get(name)
        if entry is not None and entry.trigger == "on_cron":
            continue
        if entry is not None and entry.trigger == "downstream":
            if od._descendants(name, children) & on_cron:
                continue
            reason = "no_scheduled_model_below"
            why = (
                "its entry is downstream, and no model below it has an on_cron "
                "entry to run it"
            )
        elif entry is not None:
            reason = "trigger_none"
            why = "its entry's trigger is none"
        else:
            reason = "no_entry"
            why = "the schedule file has no entry for it"
        declaration = _declaration(name, derived.get(name), derivation)
        record: dict[str, Any] = {
            "model": name,
            "reason": reason,
            "trigger": entry.trigger if entry is not None else None,
            "declaration": declaration,
        }
        if entry is not None:
            record["line"] = entry.line
        if name in derived:
            record["derived"] = derived[name].row()
        found.append(record)
        warnings.append(
            f"{path}: model {name} is not scheduled: {why}; "
            f"{_declaration_phrase(declaration)} would schedule it"
            + (
                f", as its derived entry shows ({_trigger_phrase(derived[name])})"
                if name in derived
                else ""
            )
            + "; listed under data.orchestration.orphans"
        )
    return found, warnings


def _triggers(
    graph: od.ProjectGraph,
    schedule: Any,
    version_of: Callable[[str], str | None],
    package_models: frozenset[str],
) -> dict[str, tuple[str, str]]:
    """The cron and zone of each model with an on_cron entry, installed
    packages' models included: the project models they read run on them too."""

    return {
        name: (entry.cron, entry.tz)
        for entry in schedule.models()
        if (name := version_of(entry.name) or entry.name) in graph.models
        or name in package_models
        if entry.trigger == "on_cron"
    }


def _materialization_jobs(
    graph: od.ProjectGraph,
    schedule: Any,
    version_of: Callable[[str], str | None],
    children: Mapping[str, frozenset[str]],
    triggers: Mapping[str, tuple[str, str]],
    snapshots: frozenset[str],
) -> list[ScheduledJob]:
    """Group project model and snapshot runs by cron and zone, excluding the
    file's check jobs.

    A downstream model, and a snapshot, which has no entry (#2257), follows the
    schedules of its consumers, so it is listed under each; the estimate counts
    it once where several fire together.
    """
    # Unlike orphan detection, a bare name binds only the default version.
    entries = {}
    for entry in schedule.models():
        name = version_of(entry.name) or entry.name
        if name in graph.models:
            entries[name] = entry
    groups: dict[tuple[str, str], set[str]] = {}
    with_consumers = set(snapshots)
    for name, entry in entries.items():
        if entry.trigger == "on_cron":
            groups.setdefault(triggers[name], set()).add(name)
        elif entry.trigger == "downstream":
            with_consumers.add(name)
    for name in with_consumers:
        for child in od._descendants(name, children):
            if child in triggers:
                groups.setdefault(triggers[child], set()).add(name)
    return [
        ScheduledJob(cron, tz, tuple(sorted(models)))
        for (cron, tz), models in sorted(groups.items())
    ]


def _model_entries(schedule: Any, models: set[str]) -> dict[str, Any]:
    """The file's model entries by the model they name. An entry naming a
    versioned model's bare base name, which the component applies to its
    latest version, is read as naming every version no entry names exactly,
    so it never makes one an orphan by a guess of which is latest."""

    out: dict[str, Any] = {}
    # Every entry naming a model exactly first, so a bare name only fills a
    # version no entry names, whatever order the file writes them in.
    for entry in schedule.models():
        if entry.name in models:
            out.setdefault(entry.name, entry)
    for entry in schedule.models():
        if entry.name in models:
            continue
        for name in models:
            if name.startswith(entry.name + ".v"):
                out.setdefault(name, entry)
    return out


def _declaration(
    name: str, derived: od.Entry | None, derivation: od.Derivation
) -> dict[str, Any]:
    """The declaration that schedules ``name`` as the declarations stand: its
    own carried freshness where that gives its trigger, else, where it runs
    downstream, the first consumer below it whose own declaration gives it a
    trigger, else the default schedule's setting."""

    if derived is None:
        return {"model": name, "declare": "freshness.deadline or freshness.max_lag"}
    row = derivation.rows.get(derived.identity, {})
    own = _giving_declaration(derived, row)
    if own is not None:
        return {"model": name, "path": own}
    if derived.trigger == "downstream":
        entries = {e.identity: e for e in derivation.entries}
        for consumer in row.get("consumers") or []:
            below = entries.get(("model", consumer))
            path = (
                _giving_declaration(below, derivation.rows.get(below.identity, {}))
                if below is not None
                else None
            )
            if path is not None:
                return {"model": consumer, "path": path}
    return {"setting": "orchestration.default_schedule"}


def _giving_declaration(entry: od.Entry, row: Mapping[str, Any]) -> str | None:
    """The declaration that gives ``entry`` its own trigger, or ``None``: a
    carried freshness whose evidence is the declaration, never a business lag
    running on the default schedule (evidence ``default``)."""

    carried = row.get("carried")
    if (
        carried
        and entry.trigger == "on_cron"
        and dict(entry.evidence).get("kind") == "declaration"
    ):
        return f"columns.{carried['column']}.{carried['field']}"
    return None


def _declaration_phrase(declaration: Mapping[str, Any]) -> str:
    if "setting" in declaration:
        return (
            f"nothing is declared that gives it a trigger, so {declaration['setting']}"
        )
    if "path" in declaration:
        return f"{declaration['path']} on model {declaration['model']}"
    return (
        f"a {declaration['declare']} declared on a column of model "
        f"{declaration['model']}"
    )


def _trigger_phrase(entry: od.Entry) -> str:
    if entry.trigger == "on_cron":
        return f'trigger on_cron, cron "{entry.cron}" in {entry.tz}'
    return f"trigger {entry.trigger}"


# --- a trigger outside its window -----------------------------------------------


def outside_window(
    schedule: Any,
    divergences: Sequence[Mapping[str, Any]],
    derivation: od.Derivation,
    *,
    path: str,
    now: datetime,
    hand_kept: set[tuple[str, str]] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """A divergence for each ``on_cron`` entry kept as a hand edit whose ticks
    miss its own freshness policy on some day of the coming year from
    ``now``, and a warning for each. The hand-kept entries are ``hand_kept``,
    else those ``divergences`` keep."""

    if schedule is None:
        return [], []
    if hand_kept is None:
        hand_kept = {
            (str(d.get("kind")), str(d.get("name")))
            for d in divergences
            if d.get("reason") in _HAND_KEPT
        }
    derived = {e.identity: e for e in derivation.entries}
    found: list[dict[str, Any]] = []
    warnings: list[str] = []
    for entry in schedule.models():
        if (entry.kind, entry.name) not in hand_kept:
            continue
        if entry.trigger != "on_cron" or entry.freshness is None or not entry.cron:
            continue
        try:
            missed = judge(entry, now)
        except Exception as error:
            # A hand edit is warned about, never a refusal: one the judge
            # cannot read is said as not judged.
            warnings.append(
                f"{path}: the entry for model {entry.name}, kept as edited by "
                "hand, was not judged against its freshness window "
                f"({type(error).__name__})"
            )
            continue
        if missed is None:
            continue
        if "not_judged" in missed:
            warnings.append(
                f"{path}: the entry for model {entry.name}, kept as edited by "
                f"hand, was not judged against its freshness window: "
                f"{missed['not_judged']}"
            )
            continue
        identity = (entry.kind, entry.name)
        found.append(
            {
                "kind": entry.kind,
                "name": entry.name,
                "line": entry.line,
                "reason": "outside_window",
                **missed,
                "derived": derived[identity].row() if identity in derived else None,
            }
        )
        warnings.append(
            f"{path}: the trigger of the entry for model {entry.name}, kept as edited "
            f"by hand, ticks outside its {missed['policy']} window on "
            f"{missed['day']} ({missed['detail']}); listed under "
            "data.orchestration.divergences"
        )
    return found, warnings


def judge(entry: Any, now: datetime) -> dict[str, Any] | None:
    """Where ``entry``'s trigger first misses its own freshness policy in the
    coming year from ``now``, or ``None`` where it never does. For
    ``materialized_within``, the gap from the last tick before ``now`` (else
    from ``now``) to the first after it, each gap between two ticks, and the
    gap after the year's last tick are judged, each a miss only where the
    window passes within the year; windows longer than a year are judged the
    same way (#1851). A ``lower_bound_delta`` longer than the year is not
    judged: the answer is ``{"not_judged": <why>}``, which the plan says in a
    warning."""

    tz = entry.tz or "UTC"
    freshness = entry.freshness
    start = now.astimezone(UTC)
    end = start + _YEAR
    if freshness.kind == "materialized_by":
        delta = timedelta(seconds=freshness.lower_bound_delta or 0)
        lead = normalized_lag(int(delta.total_seconds()))
        if delta > _YEAR:
            return {
                "not_judged": (
                    f"its lower_bound_delta of {lead} is longer than the year the "
                    "judge reads"
                )
            }
        # Each deadline's window reaches back lower_bound_delta: the triggers
        # are read from at least that far before the year starts.
        triggers = sorted(
            set(ticks(entry.cron, tz, start - max(_LOOKBACK, delta), end))
        )
        for deadline in ticks(freshness.deadline_cron, tz, start, end):
            low = deadline - delta
            at = bisect.bisect_left(triggers, low)
            if at < len(triggers) and triggers[at] < deadline:
                continue
            return {
                "policy": "materialized_by",
                "day": _local_day(deadline, tz).isoformat(),
                "detail": (
                    f"no trigger tick in the {lead} "
                    f"before the deadline at {_local_clock(deadline, tz)} {tz}"
                ),
            }
        return None
    window = timedelta(seconds=freshness.fail_window or 0)
    stated = normalized_lag(int(window.total_seconds()))
    # Find the last tick in [start - window, start] by a bounded backward walk,
    # then stream forward through the coming year, stopping at the first miss
    # or as soon as a tick's window reaches past the year's end (#1851).
    last_before = _last_tick_at_or_before(entry.cron, tz, start, window)
    previous = start if last_before is None else last_before
    has_tick = last_before is not None
    if has_tick and end - previous <= window:
        return None
    for tick in ticks(entry.cron, tz, start, end):
        if tick <= start:
            continue
        has_tick = True
        if tick - previous > window:
            gap = int((tick - previous).total_seconds())
            return {
                "policy": "materialized_within",
                # The day the window passes, not the day of the late tick.
                "day": _local_day(previous + window, tz).isoformat(),
                "detail": (
                    f"{normalized_lag(gap)} between two ticks, longer than its "
                    f"fail_window of {stated}"
                ),
            }
        previous = tick
        if end - previous <= window:
            return None
    if not has_tick:
        return {
            "policy": "materialized_within",
            "day": _local_day(start, tz).isoformat(),
            "detail": "its cron does not tick in the coming year",
        }
    return {
        "policy": "materialized_within",
        "day": _local_day(previous + window, tz).isoformat(),
        "detail": (
            f"no tick in the {stated} after the one at "
            f"{_local_clock(previous, tz)} {tz} on "
            f"{_local_day(previous, tz).isoformat()}"
        ),
    }


def _parse_cron(
    cron: str,
) -> tuple[
    tuple[int, ...],
    tuple[int, ...],
    set[int],
    set[int],
    set[int],
    bool,
    bool,
    bool,
    tuple[timedelta, ...],
]:
    """Parse a five-field cron once for forward or backward day walks."""

    fields = cron.split()
    minutes, hours, days, months, weekdays = (
        _field(text, low, high, names)
        for text, (low, high, names) in zip(fields, _CRON_FIELDS, strict=True)
    )
    weekdays = {0 if d == 7 else d for d in weekdays}
    # As Dagster's iterator reads a cron (croniter's rules): the day fields
    # combine by :func:`~exmergo_dex_core.cron.restricted_day_fields`, so
    # ``*/2`` restricts the days and ``*/1`` beside a ``*`` does not; and a
    # cron that ticks every hour however written (``*``, ``0-23``, ``*/1``)
    # ticks both passes of a repeated hour.
    restricted_day, restricted_weekday = restricted_day_fields(fields[2], fields[4])
    both_passes = hours == set(range(24))
    hours_sorted = tuple(sorted(hours))
    minutes_sorted = tuple(sorted(minutes))
    offsets = tuple(
        timedelta(hours=hour, minutes=minute)
        for hour in hours_sorted
        for minute in minutes_sorted
    )
    return (
        minutes_sorted,
        hours_sorted,
        days,
        months,
        weekdays,
        restricted_day,
        restricted_weekday,
        both_passes,
        offsets,
    )


def _constant_day_utc(day: date, zone: ZoneInfo) -> datetime | None:
    """UTC midnight of ``day`` in ``zone`` when the entire local day holds one
    constant UTC offset (no DST fold or skip on ``day`` or at either midnight),
    else ``None``."""

    if day == date.max:
        return None
    s0 = datetime(day.year, day.month, day.day, 0, 0, tzinfo=zone, fold=0)
    off = s0.utcoffset()
    if off != s0.replace(fold=1).utcoffset():
        return None
    next_day = day + timedelta(days=1)
    e0 = datetime(
        next_day.year, next_day.month, next_day.day, 0, 0, tzinfo=zone, fold=0
    )
    if e0.utcoffset() != off or e0.replace(fold=1).utcoffset() != off:
        return None
    s_utc = s0.astimezone(UTC)
    if e0.astimezone(UTC) - s_utc != timedelta(days=1):
        return None
    return s_utc


def _last_tick_at_or_before(
    cron: str, tz: str, at: datetime, window: timedelta
) -> datetime | None:
    """The latest instant in ``[at - window, at]`` at which Dagster ticks
    ``cron`` in ``tz``, found by walking local days backwards and stopping as
    soon as a tick is found (with one extra day checked for a midnight fold),
    or ``None`` if no tick lies in that lookback (#1851)."""

    (
        minutes_sorted,
        hours_sorted,
        days,
        months,
        weekdays,
        restricted_day,
        restricted_weekday,
        both_passes,
        offsets,
    ) = _parse_cron(cron)
    if not offsets:
        return None
    lookback = min(window, _MAX_CRON_GAP)
    min_utc = datetime(1, 1, 3, tzinfo=UTC)
    lower = at - lookback if at - min_utc > lookback else min_utc
    zone = ZoneInfo(tz)
    one_day = timedelta(days=1)
    top_date = at.astimezone(zone).date()
    day = top_date + one_day if top_date < date.max else date.max
    low_date = lower.astimezone(zone).date()
    floor = low_date - one_day if low_date > date.min else date.min
    best: datetime | None = None
    stop_after: date | None = None
    while day >= floor:
        if day.month in months and _day_matches(
            day, days, weekdays, restricted_day, restricted_weekday
        ):
            s_utc = _constant_day_utc(day, zone)
            if s_utc is not None:
                if s_utc + offsets[0] <= at and s_utc + offsets[-1] >= lower:
                    idx = bisect.bisect_right(offsets, at - s_utc) - 1
                    if idx >= 0:
                        candidate = s_utc + offsets[idx]
                        if lower <= candidate <= at and (
                            best is None or candidate > best
                        ):
                            best = candidate
            else:
                for hour in hours_sorted:
                    for minute in minutes_sorted:
                        for instant in _placed(
                            day, hour, minute, tz, zone, both_passes
                        ):
                            if lower <= instant <= at and (
                                best is None or instant > best
                            ):
                                best = instant
            if best is not None and stop_after is None:
                stop_after = day - one_day if day > date.min else date.min
        if stop_after is not None and day <= stop_after:
            break
        if day == date.min:
            break
        day -= one_day
    return best


def ticks(cron: str, tz: str, start: datetime, end: datetime) -> Iterator[datetime]:
    """Each instant, in UTC, in ``[start, end]`` at which Dagster ticks
    ``cron`` in ``tz``, in order and once each.

    It walks one local day at a time, so a reader that stops early stops
    early. The instants of a day a clock change touches are held in a min-heap
    until the next matching day's earliest has passed. That keeps distinct ticks in
    order even when a repeated hour crosses local midnight (where one day's
    second pass falls after the next day's first pass), while dropping equal
    instants only: a time the clocks skip is placed where the gap ends, which
    another skipped time, or the time the gap ends on (including across a
    whole skipped day), can share, and each distinct instant fires once.

    A repeated local time on a fixed-hour cron is placed on its second pass
    (``fold=1``) uniformly, matching Dagster's documented rule and its general
    croniter path rather than its fast-path ``DAYLIGHT_SAVINGS_HOURS = {1, 2, 3}``
    shortcut."""

    (
        minutes_sorted,
        hours_sorted,
        days,
        months,
        weekdays,
        restricted_day,
        restricted_weekday,
        both_passes,
        offsets,
    ) = _parse_cron(cron)
    if not offsets:
        return
    zone = ZoneInfo(tz)
    one_day = timedelta(days=1)
    first = start.astimezone(zone).date() - one_day
    last = end.astimezone(zone).date() + one_day
    day = first
    # Hold a clock-change day's instants in a min-heap until the next matching
    # day's earliest instant passes them, then drop equal instants only (#1935).
    # A fold crossing local midnight places one day's second pass after the next
    # day's first pass, and a whole skipped day shares its gap-end instant with
    # the day after.
    pending: list[datetime] = []
    yielded: datetime | None = None
    while day <= last:
        if day.month in months and _day_matches(
            day, days, weekdays, restricted_day, restricted_weekday
        ):
            s_utc = _constant_day_utc(day, zone)
            if s_utc is not None:
                # No clock change touches this day: its instants come after
                # everything held and before the next day's.
                while pending:
                    instant = heapq.heappop(pending)
                    if instant != yielded:
                        yielded = instant
                        yield instant
                for offset in offsets:
                    instant = s_utc + offset
                    if start <= instant <= end and instant != yielded:
                        yielded = instant
                        yield instant
            else:
                placed = [
                    instant
                    for hour in hours_sorted
                    for minute in minutes_sorted
                    for instant in _placed(day, hour, minute, tz, zone, both_passes)
                ]
                earliest = min(placed)
                while pending and pending[0] < earliest:
                    instant = heapq.heappop(pending)
                    if instant != yielded:
                        yielded = instant
                        yield instant
                for instant in placed:
                    if start <= instant <= end:
                        heapq.heappush(pending, instant)
        day += one_day
    while pending:
        instant = heapq.heappop(pending)
        if instant != yielded:
            yielded = instant
            yield instant


def _placed(
    day: date, hour: int, minute: int, tz: str, zone: ZoneInfo, both_passes: bool
) -> tuple[datetime, ...]:
    wall = datetime(day.year, day.month, day.day, hour, minute)
    first = wall.replace(tzinfo=zone, fold=0).astimezone(UTC)
    second = wall.replace(tzinfo=zone, fold=1).astimezone(UTC)
    if first == second:
        return (first,)
    tick = od._tick(day, hour, minute, tz)
    if tick.placed == "repeated" and both_passes:
        return (min(first, second), max(first, second))
    return (tick.instant,)


def _day_matches(
    day: date,
    days: set[int],
    weekdays: set[int],
    restricted_day: bool,
    restricted_weekday: bool,
) -> bool:
    """Dagster's day rule: where both the day of the month and the day of the
    week restrict the days (:func:`~exmergo_dex_core.cron.restricted_day_fields`),
    either matching is enough; else both must."""

    by_day = day.day in days
    by_weekday = (day.weekday() + 1) % 7 in weekdays
    if restricted_day and restricted_weekday:
        return by_day or by_weekday
    return by_day and by_weekday


def _field(text: str, low: int, high: int, names: Mapping[str, int]) -> set[int]:
    """The values one five-field cron field matches. The field is one the
    schedule reader already checked (:func:`~exmergo_dex_core.cron.valid_cron`)."""

    out: set[int] = set()
    for item in text.split(","):
        base, _slash, step = item.partition("/")
        stride = int(step) if step else 1
        if base == "*":
            first, last = low, high
        else:
            start, dash, stop = base.partition("-")
            first = _atom(start, names)
            last = _atom(stop, names) if dash else (high if step else first)
        out.update(range(first, last + 1, stride))
    return out


def _atom(text: str, names: Mapping[str, int]) -> int:
    return int(text) if text.isdigit() else names[text.upper()]


def _local_day(instant: datetime, tz: str) -> date:
    return instant.astimezone(ZoneInfo(tz)).date()


def _local_clock(instant: datetime, tz: str) -> str:
    return instant.astimezone(ZoneInfo(tz)).strftime("%H:%M")
