"""The cron expressions Dex writes and reads: five fields, nothing else.

An orchestration schedule (``orchestration.default_schedule.cron``,
``orchestration.scheduled_checks_cron``) is a five-field cron, minute, hour,
day of month, month and day of week, which is the form Dagster's
``cron_schedule`` takes and every cron dialect agrees on. What dialects do not
agree on is refused rather than guessed at: a macro (``@daily``), a sixth field
for seconds or years, and the extensions ``L``, ``W``, ``#`` and ``?``. A
schedule Dex derives from (or derives into) has to mean one thing to every
reader, and the five-field form is the one that does.

:func:`ticks` reads a valid cron the other way, as the moments it fires in a
zone over a window (#1733), so a run history can be held to the schedule a
project declared rather than to one guessed from the runs.

Stdlib only, so the config model can validate a cron without an extra.
"""

from __future__ import annotations

import re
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
        if slash and not dash:
            # `5/15` reads as `5-<max>/15` in some dialects and is refused by
            # others: write the range.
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


def ticks(cron: str, tz: str, start: datetime, end: datetime) -> list[datetime]:
    """The moments ``cron`` fires in zone ``tz`` after ``start`` and at or before
    ``end``, in UTC and in order.

    Day of month and day of week match as cron reads them: where both are
    restricted, a day matching either fires; ``7`` is Sunday, as ``0`` is. A
    local time the zone skips (a clock moved forward) does not fire, and one it
    repeats (moved back) fires once, at its first occurrence, which is how
    Dagster's schedules read a cron. More than :data:`MAX_TICKS` ticks raise
    :class:`TooManyTicksError`.
    """

    text = valid_cron("cron", cron)
    fields = text.split()
    minutes, hours, days, months, weekdays = (
        _values(field, low, high, names)
        for field, (_, low, high, names) in zip(fields, _FIELDS, strict=True)
    )
    if 7 in weekdays:
        weekdays = (weekdays - {7}) | {0}
    any_day = fields[2] == "*" or fields[2].startswith("*/")
    any_weekday = fields[4] == "*" or fields[4].startswith("*/")
    zone = ZoneInfo(tz)
    lo, hi = start.astimezone(UTC), end.astimezone(UTC)
    found: list[datetime] = []
    day: date = lo.astimezone(zone).date() - timedelta(days=1)
    last: date = hi.astimezone(zone).date() + timedelta(days=1)
    clock = sorted((hour, minute) for hour in hours for minute in minutes)
    while day <= last:
        weekday = (day.weekday() + 1) % 7
        if any_day and any_weekday:
            fires = True
        elif any_day:
            fires = weekday in weekdays
        elif any_weekday:
            fires = day.day in days
        else:
            fires = day.day in days or weekday in weekdays
        if fires and day.month in months:
            for hour, minute in clock:
                local = datetime.combine(day, time(hour, minute), tzinfo=zone)
                moment = local.astimezone(UTC)
                if moment.astimezone(zone).replace(tzinfo=None) != local.replace(
                    tzinfo=None
                ):
                    continue  # a local time the zone skips
                if lo < moment <= hi:
                    found.append(moment)
                    if len(found) > MAX_TICKS:
                        raise TooManyTicksError(
                            f"the window holds more than {MAX_TICKS} ticks"
                        )
        day += timedelta(days=1)
    found.sort()
    return found


__all__ = ["MAX_TICKS", "TooManyTicksError", "ticks", "valid_cron"]
