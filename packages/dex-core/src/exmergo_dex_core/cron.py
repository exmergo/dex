"""The cron expressions Dex writes and reads: five fields, nothing else.

An orchestration schedule (``orchestration.default_schedule.cron``,
``orchestration.scheduled_checks_cron``) is a five-field cron, minute, hour,
day of month, month and day of week, which is the form Dagster's
``cron_schedule`` takes and every cron dialect agrees on. What dialects do not
agree on is refused rather than guessed at: a macro (``@daily``), a sixth field
for seconds or years, the extensions ``L``, ``W``, ``#`` and ``?``, and a range
whose two ends are equal (``5-5`` is one value to Unix cron and the whole field
to the croniter Dagster vendors). A
schedule Dex derives from (or derives into) has to mean one thing to every
reader, and the five-field form is the one that does.

:func:`ticks` reads a valid cron the other way, as the moments it fires in a
zone over a window (#1733), so a run history can be held to the schedule a
project declared rather than to one guessed from the runs. Dialects also
disagree on how the two day fields combine, and the reader that matters is the
one that runs the schedule: :func:`restricted_day_fields` reads them as
Dagster's iterator does (#1941), for :func:`ticks` and for the plan's schedule
view alike. An unrestricted cron that fires every hour is placed as Dagster
places it too, on the UTC hour rather than the local one (#1943):
:func:`every_hour_utc_minutes` names that case for both walkers.

Stdlib only, so the config model can validate a cron without an extra.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from .errors import DexError

#: The most ticks :func:`ticks` lists for one window. A minutely cron over a
#: long history has more; past the bound the caller is told rather than handed
#: a cut list it would read as the schedule.
MAX_TICKS = 100_000


class TooManyTicksError(DexError, ValueError):
    """A window holds more ticks than :data:`MAX_TICKS`. Every caller catches
    it and reports the reading as unchecked (``too_many_ticks``)."""


#: Each field's name, its bounds, and the names it accepts in place of a number.
_FIELDS: tuple[tuple[str, int, int, dict[str, int]], ...] = (
    ("minute", 0, 59, {}),
    ("hour", 0, 23, {}),
    ("day of month", 1, 31, {}),
    (
        "month",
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
        "day of week",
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

_ATOM = re.compile(r"^[0-9]+$|^[A-Za-z]{3}$")
_FORM = "five fields: minute hour day-of-month month day-of-week, such as '0 5 * * *'"


def valid_cron(setting: str, value: object) -> str:
    """``value`` as a five-field cron with single spaces, or a refusal naming
    ``setting`` and the field at fault."""

    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{setting} is a cron expression written as text, {_FORM}")
    text = value.strip()
    if text.startswith("@"):
        raise ValueError(
            f"{setting}: '{text}' is a macro; write it as {_FORM} "
            "('@daily' is '0 0 * * *')"
        )
    fields = text.split()
    if len(fields) != len(_FIELDS):
        raise ValueError(
            f"{setting}: '{text}' has {len(fields)} field"
            f"{'' if len(fields) == 1 else 's'}; a cron here has {_FORM}"
        )
    for field, (name, low, high, names) in zip(fields, _FIELDS, strict=True):
        problem = _field_problem(field, low, high, names)
        if problem is not None:
            raise ValueError(f"{setting}: the {name} field '{field}' {problem}")
    return " ".join(fields)


def _field_problem(
    field: str, low: int, high: int, names: dict[str, int]
) -> str | None:
    for item in field.split(","):
        if not item:
            return "has an empty item in its list"
        base, slash, step = item.partition("/")
        if slash:
            if not (step.isascii() and step.isdigit()) or int(step) == 0:
                return "has a step that is not a whole number above zero"
            if int(step) > high:
                return f"has a step larger than {high}"
        if base == "*":
            continue
        start, dash, end = base.partition("-")
        bounds = [start, end] if dash else [start]
        numbers: list[int] = []
        for atom in bounds:
            number = _atom(atom, names)
            if number is None:
                allowed = f"{low}-{high}" + (
                    f" or {_names_hint(names)}" if names else ""
                )
                return f"is not a number in {allowed}, '*', a range, a list or a step"
            if not low <= number <= high:
                return f"is outside {low}-{high}"
            numbers.append(number)
        if dash and numbers[0] > numbers[1]:
            return "has a range whose start is after its end"
        if dash and numbers[0] == numbers[1]:
            # `5-5` is the one value in Unix cron and the field's whole
            # range in the croniter Dagster vendors (#1960): refuse it
            # rather than guess which reading a schedule meant.
            return (
                "has a range whose two ends are equal; "
                f"write the single value ('{start}')"
            )
        if slash and not dash:
            # `5/15` reads as `5-<max>/15` in some dialects and is refused by
            # others: write the range. At the field's maximum that range's
            # ends are equal and refused above, so suggest the value itself.
            if numbers[0] == high:
                return (
                    "steps from the field's maximum; "
                    f"write the single value ('{start}')"
                )
            return (
                f"steps from a single value; write the range ('{start}-{high}/{step}')"
            )
    return None


def _atom(atom: str, names: dict[str, int]) -> int | None:
    if not _ATOM.match(atom):
        return None
    if atom.isdigit():
        return int(atom)
    return names.get(atom.upper())


def _names_hint(names: dict[str, int]) -> str:
    ordered = sorted(names, key=names.__getitem__)
    return f"{ordered[0]}-{ordered[-1]}"


def _values(field: str, low: int, high: int, names: dict[str, int]) -> set[int]:
    """The values one valid field matches."""

    found: set[int] = set()
    for item in field.split(","):
        base, slash, step = item.partition("/")
        every = int(step) if slash else 1
        if base == "*":
            start, end = low, high
        else:
            first, dash, last = base.partition("-")
            # A valid cron's atoms all read, so neither is ``None``.
            start = _atom(first, names) or 0
            end = (_atom(last, names) or 0) if dash else start
        found.update(range(start, end + 1, every))
    return found


#: Every day of the month, and every day of the week (Sunday as ``0``).
_EVERY_DAY = frozenset(range(1, 32))
_EVERY_WEEKDAY = frozenset(range(7))


def restricted_day_fields(day_field: str, weekday_field: str) -> tuple[bool, bool]:
    """Whether the day-of-month and the day-of-week field of a valid cron each
    restrict the days, as Dagster's iterator (its bundled croniter) reads them.

    A day field restricts nothing when one of its items is a bare ``*``
    (``*``, ``5,*``), or when it matches every day it can name (``*/1``,
    ``1-31``, ``0-6``, ``0-7``, ``1-7``) and the other day field's text holds a
    ``*`` anywhere (``*/2``, ``1,*``). Otherwise it restricts, ``*/2`` and
    ``*/1`` included. Where both restrict, a day fires where either matches;
    otherwise where both do, a field that restricts nothing matching every day.
    So ``0 0 */2 * 1`` fires on odd days and on Mondays, ``0 0 */1 * 1`` every
    day, and ``0 0 */2 * 0-6`` on odd days only.

    Both fields must be ones :func:`valid_cron` accepts: anything else is
    misread, never refused.
    """

    days = _values(day_field, *_FIELDS[2][1:])
    weekdays = {0 if d == 7 else d for d in _values(weekday_field, *_FIELDS[4][1:])}
    return (
        not _restricts_nothing(day_field, weekday_field, days == _EVERY_DAY),
        not _restricts_nothing(weekday_field, day_field, weekdays == _EVERY_WEEKDAY),
    )


def _restricts_nothing(field: str, other: str, every: bool) -> bool:
    return "*" in field.split(",") or (every and "*" in other)


def every_hour_utc_minutes(cron: str) -> tuple[int, ...] | None:
    """The minutes of a cron Dagster ticks on the UTC hour, else ``None``.

    A cron naming every hour, every month and no restricting day field
    (``0 * * * *``, and the same written ``0 0-23 * * *``) is placed by
    Dagster's iterator at its minute past each UTC hour, whatever zone the
    schedule names (#1943, read against the supported Dagster, 1.13.32).
    In ``Australia/Lord_Howe``, whose clocks move half an hour, that is
    half past the local hour in standard time and on the local hour in
    daylight time, so an eight-day window holds 192 hourly ticks across
    either change: reading the minute on the local clock instead holds
    191 across the fall change, where no local hour repeats, and 193
    across the spring change, where the skipped local hour is placed at
    the end of its gap beside the hour after it. In a zone whose offset
    is a whole number of hours the two readings name the same instants,
    both passes of a repeated hour included. A cron naming some hours,
    some months or a restricting day field is placed on the local clock
    as before, so a fixed local time keeps its local meaning.

    The cron must be one :func:`valid_cron` accepts: anything else is
    misread, never refused. If a later Dagster places this case on the
    local clock, the contract cases pinning both lists fail and this
    rule is the one to revisit.
    """

    fields = cron.split()
    if len(fields) != len(_FIELDS):
        return None
    minutes, hours, _days, months, _weekdays = (
        _values(field, low, high, names)
        for field, (_, low, high, names) in zip(fields, _FIELDS, strict=True)
    )
    if len(hours) != 24 or len(months) != 12:
        return None
    if any(restricted_day_fields(fields[2], fields[4])):
        return None
    return tuple(sorted(minutes))


def utc_hourly_ticks(
    minutes: tuple[int, ...],
    start: datetime,
    end: datetime,
    *,
    inclusive_start: bool = False,
) -> Iterator[datetime]:
    """Each UTC hour's ``minutes`` after ``start`` (at it, where
    ``inclusive_start``) and at or before ``end``, in UTC and in order:
    the ticks of the cron :func:`every_hour_utc_minutes` names."""

    lo, hi = start.astimezone(UTC), end.astimezone(UTC)
    hour = lo.replace(minute=0, second=0, microsecond=0)
    while hour <= hi:
        for minute in minutes:
            moment = hour + timedelta(minutes=minute)
            if (lo <= moment if inclusive_start else lo < moment) and moment <= hi:
                yield moment
        hour += timedelta(hours=1)


def _gap_end(local: datetime) -> datetime:
    """The first instant after the gap the zone's clocks skip ``local`` in,
    in UTC: Dagster ticks a skipped time there."""

    zone = local.tzinfo
    low = local.replace(fold=1).astimezone(UTC)  # read at the offset after
    high = local.replace(fold=0).astimezone(UTC)  # read at the offset before
    after = high.astimezone(zone).utcoffset()  # type: ignore[arg-type]
    # The transition lies between the two readings; find its minute.
    while (high - low) > timedelta(minutes=1):
        middle = low + (high - low) / 2
        middle = middle.replace(second=0, microsecond=0)
        if middle <= low:
            break
        if middle.astimezone(zone).utcoffset() == after:  # type: ignore[arg-type]
            high = middle
        else:
            low = middle
    return high


def _iter_ticks(
    cron: str, tz: str, start: datetime, end: datetime
) -> Iterator[datetime]:
    text = valid_cron("cron", cron)
    fields = text.split()
    minutes, hours, days, months, weekdays = (
        _values(field, low, high, names)
        for field, (_, low, high, names) in zip(fields, _FIELDS, strict=True)
    )
    if 7 in weekdays:
        weekdays = (weekdays - {7}) | {0}
    # As Dagster reads the two day fields (restricted_day_fields): where both
    # restrict, a day fires where either matches; otherwise where both do.
    either = all(restricted_day_fields(fields[2], fields[4]))
    every_hour = len(hours) == 24
    zone = ZoneInfo(tz)
    lo, hi = start.astimezone(UTC), end.astimezone(UTC)
    utc_minutes = every_hour_utc_minutes(text)
    if utc_minutes is not None:
        # Dagster ticks an unrestricted every-hour cron on the UTC hour
        # (#1943), not on the local clock the walk below reads.
        yield from utc_hourly_ticks(utc_minutes, lo, hi)
        return
    day: date = lo.astimezone(zone).date() - timedelta(days=1)
    last: date = hi.astimezone(zone).date() + timedelta(days=1)
    clock = sorted((hour, minute) for hour in hours for minute in minutes)
    # A skipped time moved past its gap can land on the next day's first tick:
    # each instant fires once, across days too. Every later day's ticks are at
    # or after such an instant, so the latest one yielded is enough to compare.
    latest: datetime | None = None
    while day <= last:
        weekday = (day.weekday() + 1) % 7
        by_day, by_weekday = day.day in days, weekday in weekdays
        fires = (by_day or by_weekday) if either else (by_day and by_weekday)
        if fires and day.month in months:
            moments: list[datetime] = []
            for hour, minute in clock:
                local = datetime.combine(day, time(hour, minute), tzinfo=zone)
                first = local.astimezone(UTC)
                if first.astimezone(zone).replace(tzinfo=None) != local.replace(
                    tzinfo=None
                ):
                    moments.append(_gap_end(local))  # a time the zone skips
                    continue
                second = local.replace(fold=1).astimezone(UTC)
                if second == first:
                    moments.append(first)
                elif every_hour:
                    moments.extend((first, second))  # both passes of the hour
                else:
                    moments.append(second)  # a repeated time fires at the second
            for moment in sorted(moments):
                if latest is not None and moment <= latest:
                    continue
                if lo < moment <= hi:
                    latest = moment
                    yield moment
        day += timedelta(days=1)


def ticks(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """The moments ``cron`` fires in zone ``tz`` after ``start`` and at or before
    ``end``, in UTC and in order.

    Day of month and day of week match as Dagster reads them
    (:func:`restricted_day_fields`): where both fields restrict the days, a
    day matching either fires, so ``0 0 */2 * 1`` fires on odd days and on
    Mondays; where either restricts nothing, a day matching both fires; ``7``
    is Sunday, as ``0`` is. The clocks changing are read as Dagster's schedules
    read them: a local time the zone skips fires at the first instant after the
    gap, and one it repeats fires once, at its second occurrence. An
    unrestricted cron firing every hour is the exception
    (:func:`every_hour_utc_minutes`): Dagster ticks it at its minute past
    each UTC hour, so across a half-hour clock change in
    ``Australia/Lord_Howe`` it holds one tick an hour with no gap and no
    extra tick at the end of the skipped half hour, while in a whole-hour
    zone it still fires on both passes of the repeated hour. More than
    :data:`MAX_TICKS` ticks raise :class:`TooManyTicksError`.
    """

    found: list[datetime] = []
    for moment in _iter_ticks(cron, tz, start, end):
        found.append(moment)
        if len(found) > MAX_TICKS:
            raise TooManyTicksError(f"the window holds more than {MAX_TICKS} ticks")
    return sorted(found)


def count_ticks(cron: str, tz: str, start: datetime, end: datetime) -> int:
    """How many times :func:`ticks` says ``cron`` fires in the window, counted
    without listing them, so no window is too long to count."""

    return sum(1 for _ in _iter_ticks(cron, tz, start, end))


__all__ = [
    "MAX_TICKS",
    "TooManyTicksError",
    "count_ticks",
    "every_hour_utc_minutes",
    "restricted_day_fields",
    "ticks",
    "utc_hourly_ticks",
    "valid_cron",
]
