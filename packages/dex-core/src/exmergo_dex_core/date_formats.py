"""A text column's declared date format, shared by planning and verification (#2052).

A declaration states the one format a text column's values are written in, such
as ``YYYY-MM-DD``. Warehouses disagree on what their own date parsers accept:
one reads ``2026-2-3`` as ``YYYY-MM-DD``, another refuses it, and two have no
parser that returns NULL instead of raising. So Dex calls none of them. A format
compiles to one regular expression that accepts exactly the calendar's dates
(month lengths and leap years included, years 0001 to 9999), beside an exact
length. Both are plain text comparisons, so the answer is the same everywhere.

The expression uses literal characters, ``[0-9]`` style classes, groups and
alternation only: no backslash (whose meaning in a string literal differs by
warehouse) and no ``{n}`` (which a template or a driver could read as its own).
The length is what refuses a trailing newline, which ``$`` accepts in some
engines.

``transform/assets/macros/dex_date_format.sql`` builds the same expression in
Jinja for the generated test; a test holds the two to each other.
"""

from __future__ import annotations

import re
from typing import Any

SUPPORTED = (
    "a date format is YYYY, MM and DD, each once and in any order, separated by "
    "'-', '/', '.', a space or nothing, such as YYYY-MM-DD; a time may follow it "
    "after a space, a T or nothing, as HH:MI, HH:MI:SS or HH:MI:SS.FF3 (FF1 to "
    "FF9, that many digits; the ':' and '.' may be left out), with an optional "
    "final Z. Month names, two-digit years, 12-hour clocks and numeric offsets "
    "are not supported"
)

#: What a format may look like, before the check that each date token is there once.
GRAMMAR = (
    "^(YYYY|MM|DD)[-/. ]?(YYYY|MM|DD)[-/. ]?(YYYY|MM|DD)"
    "([ T]?HH:?MI(:?SS([.]?FF[1-9])?)?Z?)?$"
)
_TOKENS = "YYYY|MM|DD|HH|MI|SS|FF[1-9]|."

_YEAR = "([0-9][0-9][0-9][1-9]|[0-9][0-9][1-9]0|[0-9][1-9]00|[1-9]000)"
_LEAP_YEAR = (
    "([0-9][0-9](0[48]|[2468][048]|[13579][26])|(0[48]|[2468][048]|[13579][26])00)"
)
#: (year, month, day) alternatives which between them are the calendar.
_BRANCHES = (
    (_YEAR, "(0[1-9]|1[0-2])", "(0[1-9]|1[0-9]|2[0-8])"),
    (_YEAR, "(0[13-9]|1[0-2])", "(29|30)"),
    (_YEAR, "(0[13578]|1[02])", "31"),
    (_LEAP_YEAR, "02", "29"),
)
#: How every other token is written; anything not here stands for itself.
_WRITTEN = {
    "HH": "([01][0-9]|2[0-3])",
    "MI": "[0-5][0-9]",
    "SS": "[0-5][0-9]",
    ".": "[.]",
}

#: A type that holds text inside something else, or a closed list of values.
_NOT_PLAIN_TEXT = re.compile(
    r"^(?:(?:NULLABLE|LOWCARDINALITY)\()*"
    r"(?:ARRAY|LIST|STRUCT|ROW|MAP|TUPLE|NESTED|UNION|VARIANT|OBJECT|ENUM|JSON)"
)


def parse_format(value: Any) -> str:
    """``value`` as a supported format, or a ``ValueError`` naming what is."""

    if isinstance(value, str):
        # `fullmatch`, since `$` alone would accept a trailing newline.
        found = re.fullmatch(GRAMMAR, value)
        if found and {*found.groups()[:3]} == {"YYYY", "MM", "DD"}:
            return value
    raise ValueError(SUPPORTED)


def read_format(value: Any) -> str | None:
    """The format a project's YAML states, or ``None`` where it is not one."""

    try:
        return parse_format(value)
    except ValueError:
        return None


def _tokens(fmt: str) -> list[str]:
    return re.findall(_TOKENS, fmt)


def length(fmt: str) -> int:
    """How many characters every value in ``fmt`` has."""

    return sum(int(t[2]) if t.startswith("FF") else len(t) for t in _tokens(fmt))


def pattern(fmt: str) -> str:
    """The regular expression that accepts ``fmt``'s dates and nothing else."""

    tokens = _tokens(fmt)
    last = max(tokens.index(t) for t in ("YYYY", "MM", "DD")) + 1

    def written(token: str) -> str:
        if token.startswith("FF"):
            return "[0-9]" * int(token[2])
        return _WRITTEN.get(token, token)

    dates = "|".join(
        "".join(
            {"YYYY": year, "MM": month, "DD": day}.get(t) or written(t)
            for t in tokens[:last]
        )
        for year, month, day in _BRANCHES
    )
    return f"^({dates}){''.join(written(t) for t in tokens[last:])}$"


def accepts(data_type: str) -> bool:
    """Whether a column of ``data_type`` holds text a format can describe."""

    from .adapters.base import is_string_type

    folded = data_type.strip().upper()
    return (
        is_string_type(folded)
        and not folded.endswith("]")
        and not _NOT_PLAIN_TEXT.match(folded)
    )


def mismatch(column: str, fmt: str) -> str:
    """The SQL condition true for a non-NULL value of the quoted ``column``
    that is not a date in ``fmt``. NULL gives NULL, so it is never counted."""

    return (
        f"LENGTH({column}) <> {length(fmt)} "
        f"OR NOT REGEXP_MATCHES({column}, '{pattern(fmt)}')"
    )
