"""A deadline met today and missed next month (#1734): ``deadline_at_risk``.

For each ``on_cron`` model entry of ``dex_schedule.yml`` holding a
``materialized_by`` policy, the runs that materialized the model are laid on the
entry's ticks: each successful run's **transit** is the time from the trigger
tick at or before its start to its end (from its own start where it started
more than the on-time grace after that tick, so a run the cron in force before
a new lead triggered is not measured from the new one), and the **lead** is
the time the schedule as it stands leaves from a trigger tick to the next
deadline tick, the shortest over the coming fortnight. Over the runs read:

- the 95th percentile of the transits, a
  :class:`~exmergo_dex_core.readings.Percentile`; below :data:`MIN_RUNS`
  successful runs it is unchecked as a whole (``too_few_runs``), never clean;
- ``deadline_at_risk``, medium, where that percentile exceeds the lead, and
  high where a run already ended after its deadline tick. The declaration's
  basis changes nothing here: a run is late or it is not.

Where the percentile exceeds the lead, the lead to propose is the percentile
rounded up past itself to the next :data:`LEAD_STEP_SECONDS`, and only where it
is shorter than the deadline's smallest interval between ticks (and than a
day): a longer one would trigger a run before the previous deadline, so the
deadline cannot be met by moving the trigger.

A run is the model's as :mod:`.schedule_adherence` reads it: one that selected
the model's asset, never one naming no selection. Pure logic over
what was read: nothing here opens a connection.
"""

from __future__ import annotations

import bisect
import itertools
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from ..cron import TooManyTicksError, ticks
from ..orchestration_schedule import ScheduleEntry, ScheduleFile
from ..readings import Count, Percentile
from ..semantic_declarations import normalized_lag
from .dagster_runs import DagsterRun
from .schedule_adherence import (
    ASSET_AMBIGUOUS,
    ON_TIME_GRACE_SECONDS,
    _asset_key,
    _named_key,
    _previous_tick,
)

__all__ = [
    "LEAD_STEP_SECONDS",
    "MIN_RUNS",
    "PERCENTILE",
    "TOO_FEW_RUNS",
    "DeadlineRisk",
    "deadline_risks",
]

#: The percentile of the transits held to the lead.
PERCENTILE = 95
#: The fewest successful runs a percentile is taken over.
MIN_RUNS = 5
#: A proposed lead is a whole number of these.
LEAD_STEP_SECONDS = 15 * 60
#: Below :data:`MIN_RUNS` successful runs.
TOO_FEW_RUNS = "too_few_runs"
#: A deadline tick no trigger tick is followed by within a week and a day.
NO_DEADLINE_TICK = "no_deadline_tick"
#: How far after a trigger tick its deadline tick is looked for.
_DEADLINE_HORIZON = timedelta(days=8)
#: How long after a tick a run may start and still be the tick's.
_GRACE = timedelta(seconds=ON_TIME_GRACE_SECONDS)
#: How far ahead the deadline's smallest interval between ticks is read.
_INTERVAL_HORIZON = timedelta(days=15)


@dataclass(frozen=True)
class DeadlineRisk:
    """One ``materialized_by`` entry, held to its model's successful runs.

    ``lead_seconds`` is the shortest time the schedule leaves from a trigger
    tick to the next deadline tick; ``late`` the runs that ended after their deadline
    tick; ``proposed_lead_seconds`` the lead to propose, ``None`` where the
    percentile is within the lead or no lead would meet the deadline
    (``unreachable``).
    """

    model: str
    cron: str
    tz: str
    deadline_cron: str
    asset_key: str | None
    runs: Count
    transit: Percentile
    lead_seconds: int | None
    late: Count
    interval_seconds: int | None
    proposed_lead_seconds: int | None
    unreachable: bool

    @property
    def at_risk(self) -> bool:
        late = self.late.value or 0
        over = (
            self.transit.value is not None
            and self.lead_seconds is not None
            and self.transit.value > self.lead_seconds
        )
        return late > 0 or over

    @property
    def severity(self) -> str:
        return "high" if (self.late.value or 0) > 0 else "medium"

    def to_json(self) -> dict[str, Any]:
        return {
            "model": self.model,
            "cron": self.cron,
            "tz": self.tz,
            "deadline_cron": self.deadline_cron,
            "asset_key": self.asset_key,
            "runs": self.runs.to_json(),
            "transit_seconds": self.transit.to_json(),
            "lead_seconds": self.lead_seconds,
            "late": self.late.to_json(),
            "interval_seconds": self.interval_seconds,
            "proposed_lead": (
                None
                if self.proposed_lead_seconds is None
                else normalized_lag(self.proposed_lead_seconds)
            ),
            "unreachable": self.unreachable,
        }


def _deadline_entries(schedule: ScheduleFile | None) -> list[ScheduleEntry]:
    if schedule is None:
        return []
    return [
        entry
        for entry in schedule.models()
        if entry.trigger == "on_cron"
        and entry.cron
        and entry.tz
        and entry.freshness is not None
        and entry.freshness.kind == "materialized_by"
        and entry.freshness.deadline_cron
    ]


def _smallest_interval(deadline_cron: str, tz: str, now: datetime) -> int | None:
    try:
        found = ticks(deadline_cron, tz, now, now + _INTERVAL_HORIZON)
    except TooManyTicksError:
        return None
    gaps = [int((b - a).total_seconds()) for a, b in itertools.pairwise(found)]
    return min(gaps) if gaps else None


def _schedule_lead(cron: str, deadline_cron: str, tz: str, now: datetime) -> int | None:
    """The shortest time the schedule as it stands leaves from a trigger tick
    to the next deadline tick, over the coming fortnight."""

    try:
        triggers = ticks(cron, tz, now, now + _INTERVAL_HORIZON)
        due = ticks(deadline_cron, tz, now, now + _INTERVAL_HORIZON + _DEADLINE_HORIZON)
    except TooManyTicksError:
        return None
    leads = []
    for trigger in triggers:
        at = bisect.bisect_right(due, trigger)
        if at < len(due):
            leads.append(int((due[at] - trigger).total_seconds()))
    return min(leads) if leads else None


def _proposal(transit: int, lead: int, interval: int | None) -> tuple[int | None, bool]:
    """The lead to propose for a percentile over the lead, and whether the
    deadline is out of reach of any lead."""

    if transit <= lead:
        return None, False
    proposed = math.ceil((transit + 1) / LEAD_STEP_SECONDS) * LEAD_STEP_SECONDS
    limit = min(interval if interval is not None else 86400, 86400)
    if proposed >= limit:
        return None, True
    return proposed, False


def _unchecked(
    entry: ScheduleEntry, key: str | None, runs: Count, code: str
) -> DeadlineRisk:
    return DeadlineRisk(
        model=entry.name,
        cron=str(entry.cron),
        tz=str(entry.tz),
        deadline_cron=str(entry.freshness.deadline_cron),  # type: ignore[union-attr]
        asset_key=key,
        runs=runs,
        transit=Percentile.unchecked(code),
        lead_seconds=None,
        late=Count.unchecked(code),
        interval_seconds=None,
        proposed_lead_seconds=None,
        unreachable=False,
    )


def _held(
    entry: ScheduleEntry, key: str | None, done: Sequence[DagsterRun], now: datetime
) -> DeadlineRisk:
    cron, tz = str(entry.cron), str(entry.tz)
    deadline_cron = str(entry.freshness.deadline_cron)  # type: ignore[union-attr]
    runs = Count(len(done))
    if len(done) < MIN_RUNS:
        return _unchecked(entry, key, runs, TOO_FEW_RUNS)
    transits: list[int] = []
    deadlines = 0
    late = 0
    served: set[datetime] = set()
    try:
        for run in sorted(done, key=lambda r: r.started_at):  # type: ignore[arg-type,return-value]
            started = run.started_at.astimezone(UTC)  # type: ignore[union-attr]
            ended = run.ended_at.astimezone(UTC)  # type: ignore[union-attr]
            fired = _previous_tick(cron, tz, started)
            # The deadline a run answers is the one after the tick it follows,
            # however late it started: a run started at 07:05 for a 05:00 tick
            # misses a 07:00 deadline, never meets tomorrow's. The first run
            # after a tick delivers it; a later one is a rerun, not counted.
            if fired:
                if fired[0] in served:
                    continue
                served.add(fired[0])
            # Transit counts from the tick where the run started within its
            # grace, else (a run under the cron in force before a new lead,
            # or one started late or by hand) from its own start, so a lead
            # moved earlier never lengthens the runs before it.
            trigger = fired[0] if fired and started - fired[0] <= _GRACE else started
            anchor = fired[0] if fired else started
            after = ticks(deadline_cron, tz, anchor, anchor + _DEADLINE_HORIZON)
            if not after:
                continue
            deadline = after[0]
            transits.append(max(0, int((ended - trigger).total_seconds())))
            deadlines += 1
            if ended > deadline:
                late += 1
    except TooManyTicksError:
        return _unchecked(entry, key, runs, "too_many_ticks")
    lead = _schedule_lead(cron, deadline_cron, tz, now)
    if not deadlines or lead is None:
        return _unchecked(entry, key, runs, NO_DEADLINE_TICK)
    if len(transits) < MIN_RUNS:
        return _unchecked(entry, key, runs, TOO_FEW_RUNS)
    transit = Percentile.of(transits, PERCENTILE)
    interval = _smallest_interval(deadline_cron, tz, now)
    proposed, unreachable = _proposal(int(transit.value or 0), lead, interval)
    return DeadlineRisk(
        model=entry.name,
        cron=cron,
        tz=tz,
        deadline_cron=deadline_cron,
        asset_key=key,
        runs=runs,
        transit=transit,
        lead_seconds=lead,
        late=Count(late),
        interval_seconds=interval,
        proposed_lead_seconds=proposed,
        unreachable=unreachable,
    )


def deadline_risks(
    runs: Sequence[DagsterRun] | None,
    schedule: ScheduleFile | None,
    *,
    graph: Mapping[str, Any] | None = None,
    reason_code: str | None = None,
    now: datetime | None = None,
) -> list[DeadlineRisk]:
    """Each ``materialized_by`` model entry of ``schedule``, held to the
    successful runs of its model in ``runs``.

    ``runs`` ``None`` is a history that was not read, and ``reason_code`` says
    why: every reading is then ``unchecked`` with it.
    """

    moment = (now or datetime.now(UTC)).astimezone(UTC)
    held: list[DeadlineRisk] = []
    for entry in _deadline_entries(schedule):
        key = _asset_key(entry, graph)
        if runs is None:
            code = reason_code or "unread"
            held.append(_unchecked(entry, key, Count.unchecked(code), code))
            continue
        if key is None:
            key, ambiguous = _named_key(entry.name, runs)
            if ambiguous:
                held.append(
                    _unchecked(
                        entry, None, Count.unchecked(ASSET_AMBIGUOUS), ASSET_AMBIGUOUS
                    )
                )
                continue
        done = sorted(
            (
                run
                for run in runs
                if run.status == "SUCCESS"
                and run.started_at is not None
                and run.ended_at is not None
                # A run naming no selection ran a job the history does not
                # name: its duration is no sample of this model's.
                and run.asset_keys is not None
                and key is not None
                and key in run.asset_keys
            ),
            key=lambda run: run.started_at,  # type: ignore[arg-type,return-value]
        )
        held.append(_held(entry, key, done, moment))
    return held
