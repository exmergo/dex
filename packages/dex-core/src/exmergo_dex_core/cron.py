"""The cron expressions Dex writes and reads: five fields, nothing else.

An orchestration schedule (``orchestration.default_schedule.cron``,
``orchestration.scheduled_checks_cron``) is a five-field cron, minute, hour,
day of month, month and day of week, which is the form Dagster's
``cron_schedule`` takes and every cron dialect agrees on. What dialects do not
agree on is refused rather than guessed at: a macro (``@daily``), a sixth field
for seconds or years, and the extensions ``L``, ``W``, ``#`` and ``?``. A
schedule Dex derives from (or derives into) has to mean one thing to every
reader, and the five-field form is the one that does.

Stdlib only, so the config model can validate a cron without an extra.
"""

from __future__ import annotations

import re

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


__all__ = ["valid_cron"]
