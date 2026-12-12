"""Dagster's runs held to the schedule ``dex_schedule.yml`` declares (#1733).

A missed run is measured against the cron a project declared for a model, not
against one guessed from its past runs. For each ``on_cron`` entry of the
schedule file, the runs that materialized the entry's model are laid on the
entry's ticks, read in the entry's zone:

- a tick is **filled** by a run that started at or after it and before the next
  tick, and **missed** where none did, so a run started by hand between two
  ticks fills at most the tick before it and is never read as a schedule;
- a tick is **on time** where a run started within :data:`ON_TIME_GRACE_SECONDS`
  of it.

The ticks counted run from the one the model's oldest run read fills up to the
last tick at least :data:`ON_TIME_GRACE_SECONDS` before the read, so a tick whose
run may still be starting is not called missed. ``missed_runs`` is a
:class:`~exmergo_dex_core.readings.Count` and ``on_time`` a
:class:`~exmergo_dex_core.readings.Ratio` over the ticks counted: a history that
was not read is ``unchecked`` with the read's reason, never ``0`` missed runs,
and a share always carries its denominator.

A run is the model's where it selected the model's asset. A run naming no
selection ran every asset of its job, and the history read does not name the
job, so it is credited to no model: where one started in the span counted, the
counts are unchecked (``job_membership_unknown``) rather than guessed. The
asset is the one the Dex component's graph file records for the entry, else the
one asset key whose last segment is the model's name; where several are, every
count is unchecked (``asset_ambiguous``), never ``0`` runs.

The schedule file is read through :mod:`exmergo_dex_core.orchestration_schedule`,
with no Dagster import. Pure logic over what was read: nothing here opens a
connection.
"""

from __future__ import annotations

import bisect
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any

from ..cron import TooManyTicksError, ticks
from ..orchestration_schedule import ScheduleEntry, ScheduleFile
from ..readings import Count, Ratio
from .dagster_runs import DagsterRun

__all__ = [
    "ASSET_AMBIGUOUS",
    "JOB_MEMBERSHIP_UNKNOWN",
    "NO_RUNS",
    "NO_TICKS",
    "ON_TIME_GRACE_SECONDS",
    "TOO_MANY_TICKS",
    "ModelAdherence",
    "model_adherence",
    "shared_cron",
]

#: How long after its tick a run may start and still be on time, and how long
#: before the read a tick has to be for its run to be expected.
ON_TIME_GRACE_SECONDS = 15 * 60

#: No run of the model was read, so the ticks cannot be placed.
NO_RUNS = "no_runs"
#: No tick fell in the span the model's runs cover.
NO_TICKS = "no_ticks"
#: The span holds more ticks than one read lists.
TOO_MANY_TICKS = "too_many_ticks"
#: Several asset keys end in the model's name and no graph file names the
#: entry's, so which runs are the model's is unknown.
ASSET_AMBIGUOUS = "asset_ambiguous"
#: A run naming no asset selection (every asset of a job the history does not
#: name) started in the span, so whether it filled a tick is unknown.
JOB_MEMBERSHIP_UNKNOWN = "job_membership_unknown"


@dataclass(frozen=True)
class ModelAdherence:
    """One ``on_cron`` entry, held to the runs that materialized its model."""

    model: str
    cron: str
    tz: str
    asset_key: str | None
    runs: Count
    ticks: Count
    missed_runs: Count
    on_time: Ratio

    def with_runs(self, runs: Count) -> ModelAdherence:
        return replace(self, runs=runs)

    def to_json(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "basis": "declared",
            "cron": self.cron,
            "tz": self.tz,
            "asset_key": self.asset_key,
            "runs": self.runs.to_json(),
            "ticks": self.ticks.to_json(),
            "missed_runs": self.missed_runs.to_json(),
            "on_time": self.on_time.to_json(),
        }


def shared_cron(schedule: ScheduleFile | None) -> tuple[str, str] | None:
    """The one ``(cron, zone)`` every ``on_cron`` model entry declares, or
    ``None`` where there is none or they differ: a run history mixing several
    schedules has no one schedule its gaps can be held to."""

    if schedule is None:
        return None
    found = {
        (entry.cron, entry.tz)
        for entry in schedule.models()
        if entry.trigger == "on_cron" and entry.cron and entry.tz
    }
    if len(found) != 1:
        return None
    cron, tz = found.pop()
    return (str(cron), str(tz))


def _asset_key(entry: ScheduleEntry, graph: Mapping[str, Any] | None) -> str | None:
    for asset in (graph or {}).get("assets") or ():
        if isinstance(asset, Mapping) and asset.get("entry") == entry.text:
            key = asset.get("key")
            if isinstance(key, str):
                return key
    return None


def _named_key(name: str, runs: Iterable[DagsterRun]) -> tuple[str | None, bool]:
    """The one asset key the runs select whose last segment is ``name``, and
    whether more than one does, which leaves the model's runs unknown."""

    found = {
        key
        for run in runs
        for key in run.asset_keys or ()
        if key.rsplit("/", 1)[-1] == name
    }
    if len(found) == 1:
        return found.pop(), False
    return None, len(found) > 1


def _unchecked(entry: ScheduleEntry, key: str | None, code: str) -> ModelAdherence:
    return ModelAdherence(
        model=entry.name,
        cron=str(entry.cron),
        tz=str(entry.tz),
        asset_key=key,
        runs=Count.unchecked(code),
        ticks=Count.unchecked(code),
        missed_runs=Count.unchecked(code),
        on_time=Ratio.unchecked(code),
    )


def _held(
    entry: ScheduleEntry,
    key: str | None,
    starts: Sequence[datetime],
    now: datetime,
    unselected: Sequence[datetime] = (),
) -> ModelAdherence:
    cron, tz = str(entry.cron), str(entry.tz)
    runs = Count(len(starts))
    if not starts:
        return _unchecked(entry, key, NO_RUNS).with_runs(runs)
    grace = timedelta(seconds=ON_TIME_GRACE_SECONDS)
    first, horizon = starts[0], now - grace
    try:
        # The tick the first run fills is listed; the ticks before it are
        # outside what was read. A tick counts once its grace has passed.
        fired = _previous_tick(cron, tz, first)
        if horizon > first:
            fired += ticks(cron, tz, first, horizon)
        fired = [tick for tick in fired if tick <= horizon]
        if not fired:
            return _unchecked(entry, key, NO_TICKS).with_runs(runs)
        # The tick after the last one counted bounds what can fill it, even
        # where it lies past the horizon.
        following = _next_tick(cron, tz, fired[-1])
    except TooManyTicksError:
        return _unchecked(entry, key, TOO_MANY_TICKS).with_runs(runs)
    until = following or now
    if any(fired[0] <= at < until for at in unselected):
        # A run naming no asset selection ran every asset of its job, which
        # the history does not say: it may have filled a tick, or not.
        return replace(
            _unchecked(entry, key, JOB_MEMBERSHIP_UNKNOWN),
            runs=runs,
            ticks=Count(len(fired)),
        )
    bounds = [*fired[1:], following]
    missed = on_time = 0
    for tick, end in zip(fired, bounds, strict=True):
        at = bisect.bisect_left(starts, tick)
        start = starts[at] if at < len(starts) else None
        if start is None or (end is not None and start >= end):
            missed += 1
        elif start - tick <= grace:
            on_time += 1
    return ModelAdherence(
        model=entry.name,
        cron=cron,
        tz=tz,
        asset_key=key,
        runs=runs,
        ticks=Count(len(fired)),
        missed_runs=Count(missed),
        on_time=Ratio(on_time, len(fired)),
    )


#: How far a tick is looked for, in days: a day, a month, a year, then eight
#: years, which holds a 29 February cron's tick wherever it falls.
_SEARCH_DAYS = (1, 32, 367, 2930)


def _previous_tick(cron: str, tz: str, moment: datetime) -> list[datetime]:
    """The last tick at or before ``moment``, as a list of one, or none within
    eight years; looked for a day back, then further, so a frequent cron never
    lists a year of ticks to find it."""

    for days in _SEARCH_DAYS:
        found = ticks(cron, tz, moment - timedelta(days=days), moment)
        if found:
            return found[-1:]
    return []


def _next_tick(cron: str, tz: str, moment: datetime) -> datetime | None:
    """The first tick after ``moment``, or ``None`` within eight years."""

    for days in _SEARCH_DAYS:
        found = ticks(cron, tz, moment, moment + timedelta(days=days))
        if found:
            return found[0]
    return None


def model_adherence(
    runs: Sequence[DagsterRun] | None,
    schedule: ScheduleFile | None,
    *,
    graph: Mapping[str, Any] | None = None,
    reason_code: str | None = None,
    now: datetime | None = None,
) -> list[ModelAdherence]:
    """Each ``on_cron`` model entry of ``schedule``, held to ``runs``.

    ``runs`` ``None`` is a history that was not read, and ``reason_code`` says
    why: every count is then ``unchecked`` with it.
    """

    if schedule is None:
        return []
    entries = [
        entry
        for entry in schedule.models()
        if entry.trigger == "on_cron" and entry.cron and entry.tz
    ]
    moment = (now or datetime.now(UTC)).astimezone(UTC)
    held: list[ModelAdherence] = []
    for entry in entries:
        key = _asset_key(entry, graph)
        if runs is None:
            held.append(_unchecked(entry, key, reason_code or "unread"))
            continue
        if key is None:
            key, ambiguous = _named_key(entry.name, runs)
            if ambiguous:
                # Several assets carry the model's name and no graph file says
                # which is this entry's: its runs are unknown, not none.
                held.append(_unchecked(entry, None, ASSET_AMBIGUOUS))
                continue
        starts = sorted(
            run.started_at.astimezone(UTC)
            for run in runs
            if run.started_at is not None
            and run.asset_keys is not None
            and key is not None
            and key in run.asset_keys
        )
        unselected = sorted(
            run.started_at.astimezone(UTC)
            for run in runs
            if run.started_at is not None and run.asset_keys is None
        )
        held.append(_held(entry, key, starts, moment, unselected))
    return held
