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
  ``on_cron`` entry, since ``AutomationCondition.any_downstream_conditions()``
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
- **The probe price** (:mod:`.probe_cost`).

A payload that writes the schedule file itself is not derived over
(:mod:`.orchestration_schedule_plan`), and its file is read the same way
(:func:`written_by_payload`), with every entry the derivation would not write
as it stands judged as a hand edit.
"""

from __future__ import annotations

import bisect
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
    hand_kept: set[tuple[str, str]] | None = None,
) -> list[str]:
    """Order ``report``'s rows, and add its orphans, its outside-window
    divergences and its probe price, read from ``text``, the schedule file as
    the plan leaves it (``None`` where there is none). ``hand_kept`` names the
    entries judged against their windows, by default those ``report``'s
    divergences keep as hand edits. Returns the warnings."""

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
    found, said = orphans(graph, derivation, schedule, path=path)
    report["orphans"] = found
    warnings.extend(said)
    divergences = report.setdefault("divergences", [])
    late, said = outside_window(
        schedule, divergences, derivation, path=path, now=now, hand_kept=hand_kept
    )
    divergences.extend(late)
    warnings.extend(said)
    if schedule is not None:
        omitted = sorted(
            entry.name
            for entry in schedule.models()
            if entry.trigger == "on_cron" and entry.name in package_models
        )
        if omitted:
            warnings.append(
                "Dagster+ credit estimate is partial: scheduled installed package "
                "models excluded from the count and cost: " + ", ".join(omitted)
            )
        price = engine.config.orchestration.dagster_credit_price_usd
        credits = estimate_credits(
            _materialization_jobs(graph, schedule, version_of),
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
) -> tuple[list[dict[str, Any]], list[str]]:
    """Each model of ``graph`` no trigger in ``schedule`` reaches, and a
    warning for each naming the declaration that would schedule it."""

    if schedule is None:
        return [], []
    models = set(graph.models)
    entries = _model_entries(schedule, models)
    children = {
        name: frozenset(c for c in graph.children.get(name, ()) if c in models)
        for name in models
    }
    on_cron = {name for name, e in entries.items() if e.trigger == "on_cron"}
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


def _materialization_jobs(
    graph: od.ProjectGraph, schedule: Any, version_of: Callable[[str], str | None]
) -> list[ScheduledJob]:
    """Group model runs by cron and zone, excluding the file's check jobs.

    A downstream model follows the schedules of its consumers. Count it once
    per distinct schedule even when several paths reach the same consumer.
    """
    # Unlike orphan detection, a bare name binds only the default version.
    entries = {}
    for entry in schedule.models():
        name = version_of(entry.name) or entry.name
        if name in graph.models:
            entries[name] = entry
    triggers = {
        name: (entry.cron, entry.tz)
        for name, entry in entries.items()
        if entry.trigger == "on_cron"
    }
    groups: dict[tuple[str, str], set[str]] = {}
    for name, entry in entries.items():
        if entry.trigger == "on_cron":
            groups.setdefault(triggers[name], set()).add(name)
        elif entry.trigger == "downstream":
            for child in od._descendants(name, graph.children):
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
    window passes within the year. A ``fail_window`` longer than the year is
    not judged: the answer is ``{"not_judged": <why>}``, which the plan says in
    a warning."""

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
    if window > _YEAR:
        # The judge reads a year of ticks either side of the coming year, and a
        # sparse cron can still miss a longer window within it: said, never
        # taken as met.
        return {
            "not_judged": (
                f"its fail_window of {stated} is longer than the year the judge reads"
            )
        }
    found = sorted(set(ticks(entry.cron, tz, start - window, end + window)))
    # From the last tick before the year starts, else from its start: a gap
    # before the first tick, between two, and after the last are each judged.
    previous = max((t for t in found if t <= start), default=start)
    for tick in found:
        if tick <= start:
            continue
        if tick - previous > window:
            if previous + window >= end:
                # The window passes after the coming year: no miss within it.
                return None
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
        if previous > end:
            return None
    if previous <= start:
        return {
            "policy": "materialized_within",
            "day": _local_day(start, tz).isoformat(),
            "detail": "its cron does not tick in the coming year",
        }
    if previous + window >= end:
        return None
    return {
        "policy": "materialized_within",
        "day": _local_day(previous + window, tz).isoformat(),
        "detail": (
            f"no tick in the {stated} after the one at "
            f"{_local_clock(previous, tz)} {tz} on "
            f"{_local_day(previous, tz).isoformat()}"
        ),
    }


def ticks(cron: str, tz: str, start: datetime, end: datetime) -> Iterator[datetime]:
    """Each instant, in UTC, in ``[start, end]`` at which Dagster ticks
    ``cron`` in ``tz``, in order and once each.

    It walks one local day at a time, so a reader that stops early stops
    early. A day's instants are sorted before they are yielded, since a
    repeated hour places the second pass of a minute after the first pass of
    the next; and an instant already yielded is not yielded again, since a
    time the clocks skip is placed where the gap ends, which another skipped
    time, or the time the gap ends on, can share. Dagster fires that instant
    once."""

    minutes, hours, days, months, weekdays = (
        _field(text, low, high, names)
        for text, (low, high, names) in zip(cron.split(), _CRON_FIELDS, strict=True)
    )
    weekdays = {0 if d == 7 else d for d in weekdays}
    fields = cron.split()
    # As Dagster's iterator reads a cron (croniter's rules): the day fields
    # combine by :func:`~exmergo_dex_core.cron.restricted_day_fields`, so
    # ``*/2`` restricts the days and ``*/1`` beside a ``*`` does not; and a
    # cron that ticks every hour however written (``*``, ``0-23``, ``*/1``)
    # ticks both passes of a repeated hour.
    restricted_day, restricted_weekday = restricted_day_fields(fields[2], fields[4])
    both_passes = hours == set(range(24))
    zone = ZoneInfo(tz)
    first = start.astimezone(zone).date() - timedelta(days=1)
    last = end.astimezone(zone).date() + timedelta(days=1)
    day = first
    # The last instant yielded: the days are walked in order and each is
    # sorted, so an instant at or before it has been yielded already. This
    # holds while every instant of one local day comes before the next day's,
    # as it does wherever a change of the clocks starts or ends within a day
    # or at midnight; a fold crossing midnight off the hour would break it.
    yielded: datetime | None = None
    while day <= last:
        if day.month in months and _day_matches(
            day, days, weekdays, restricted_day, restricted_weekday
        ):
            held = [
                instant
                for hour in sorted(hours)
                for minute in sorted(minutes)
                for instant in _placed(day, hour, minute, tz, zone, both_passes)
                if start <= instant <= end
            ]
            for instant in sorted(held):
                if yielded is not None and instant <= yielded:
                    continue
                yielded = instant
                yield instant
        day += timedelta(days=1)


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
