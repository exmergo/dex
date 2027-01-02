"""Typed readings: a count is a ``Count``, a share is a ``Ratio`` (#1731), and a
percentile of measured durations is a ``Percentile`` (#1734).

A reading either was measured or was not, and the two never look alike. A
measured ``Count`` serializes as a bare integer and an unmeasured one as
``{"status": "unchecked", "reason_code": "<code>"}``, so an instance that could
not be read is never reported as one that holds nothing. A ``Ratio`` measured
serializes as ``{"numerator": n, "denominator": d}``, so a share always carries
the denominator it is a share of, the shape ``maintain coverage`` uses. A
``Percentile`` measured serializes as ``{"value": v, "percentile": p,
"sample_size": n}``, so a percentile always carries the sample it was taken over.

Neither can be built from ``None``: a value that was not read is built with
``unchecked`` and a reason code, a short lower-case token, never free text, so
nothing a source said can travel in one.

Stdlib only, so any module may type its readings with these.
"""

from __future__ import annotations

import re
from typing import Any, NoReturn, cast

__all__ = ["REASON_CODE", "Count", "Percentile", "Ratio"]

#: What a reason code looks like: a short lower-case token, never a sentence
#: and never a value.
REASON_CODE = re.compile(r"[a-z][a-z0-9_]{0,63}")

#: The reason a ratio over a denominator of zero was not measured.
NO_DENOMINATOR = "no_denominator"


def _reason_code(code: Any) -> str:
    if type(code) is not str:
        raise TypeError(f"a reason code is text, not {type(code).__name__}")
    if not REASON_CODE.fullmatch(code):
        # The code is not echoed: what was passed may not be a code at all.
        raise ValueError(
            "a reason code is a lower-case token of letters, digits and "
            "underscores, at most 64 characters"
        )
    return code


def _count_value(name: str, value: Any) -> int:
    if value is None:
        raise TypeError(
            f"{name} cannot be None: a value that was not read is unchecked, "
            "with a reason code"
        )
    # An int and nothing else: a bool is an int to isinstance.
    if type(value) is not int:
        raise TypeError(f"{name} is an int, not {type(value).__name__}")
    if value < 0:
        raise ValueError(f"{name} cannot be negative")
    return value


def _unchecked_json(code: str) -> dict[str, str]:
    return {"status": "unchecked", "reason_code": code}


class _Reading:
    """Immutable, compared and hashed by what it read."""

    __slots__ = ()

    def _key(self) -> tuple[Any, ...]:
        raise NotImplementedError

    def __setattr__(self, name: str, value: Any) -> NoReturn:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __delattr__(self, name: str) -> NoReturn:
        raise AttributeError(f"{type(self).__name__} is immutable")

    def __eq__(self, other: object) -> bool:
        if type(other) is not type(self):
            return NotImplemented
        return self._key() == other._key()  # type: ignore[attr-defined]

    def __hash__(self) -> int:
        return hash((type(self).__name__, self._key()))


class Count(_Reading):
    """A count of things: measured, or unchecked with a reason code.

    ``Count(3)`` is a measured count; ``Count.unchecked("unreachable")`` is one
    that could not be read. ``Count(None)`` is refused.
    """

    __slots__ = ("_reason_code", "_value")

    _value: int | None
    _reason_code: str | None

    def __init__(self, value: int) -> None:
        object.__setattr__(self, "_value", _count_value("a count", value))
        object.__setattr__(self, "_reason_code", None)

    @classmethod
    def unchecked(cls, reason_code: str) -> Count:
        """A count that was not read, and why."""

        reading = object.__new__(cls)
        object.__setattr__(reading, "_value", None)
        object.__setattr__(reading, "_reason_code", _reason_code(reason_code))
        return reading

    @property
    def measured(self) -> bool:
        return self._reason_code is None

    @property
    def value(self) -> int | None:
        return self._value

    @property
    def reason_code(self) -> str | None:
        return self._reason_code

    def to_json(self) -> int | dict[str, str]:
        if self._reason_code is not None:
            return _unchecked_json(self._reason_code)
        # Measured: built by __init__, which never leaves the value unset.
        return cast(int, self._value)

    def _key(self) -> tuple[Any, ...]:
        return (self._value, self._reason_code)

    def __repr__(self) -> str:
        if self._reason_code is not None:
            return f"Count.unchecked({self._reason_code!r})"
        return f"Count({self._value})"


class Ratio(_Reading):
    """A share: a numerator out of a positive denominator, measured, or unchecked
    with a reason code.

    ``Ratio(1, 4)`` is one of four. A share over nothing is not zero, so a
    denominator of zero is refused here and read as unchecked by :meth:`of`.
    """

    __slots__ = ("_denominator", "_numerator", "_reason_code")

    _numerator: int | None
    _denominator: int | None
    _reason_code: str | None

    def __init__(self, numerator: int, denominator: int) -> None:
        numerator = _count_value("a ratio's numerator", numerator)
        denominator = _count_value("a ratio's denominator", denominator)
        if denominator == 0:
            raise ValueError(
                "a ratio's denominator is positive; a share of nothing is "
                f"unchecked ({NO_DENOMINATOR})"
            )
        if numerator > denominator:
            raise ValueError(
                "a ratio is a share: its numerator is at most its denominator"
            )
        object.__setattr__(self, "_numerator", numerator)
        object.__setattr__(self, "_denominator", denominator)
        object.__setattr__(self, "_reason_code", None)

    @classmethod
    def unchecked(cls, reason_code: str) -> Ratio:
        """A ratio that was not read, and why."""

        reading = object.__new__(cls)
        object.__setattr__(reading, "_numerator", None)
        object.__setattr__(reading, "_denominator", None)
        object.__setattr__(reading, "_reason_code", _reason_code(reason_code))
        return reading

    @classmethod
    def of(cls, numerator: Count, denominator: Count) -> Ratio:
        """The share one count is of another. Unchecked where either count is,
        for that count's reason (the numerator's first), and where the
        denominator is zero (``no_denominator``)."""

        for count in (numerator, denominator):
            if count.value is None:
                # An unread count always carries its reason.
                return cls.unchecked(cast(str, count.reason_code))
        top, bottom = cast(int, numerator.value), cast(int, denominator.value)
        if bottom == 0:
            return cls.unchecked(NO_DENOMINATOR)
        return cls(top, bottom)

    @property
    def measured(self) -> bool:
        return self._reason_code is None

    @property
    def numerator(self) -> int | None:
        return self._numerator

    @property
    def denominator(self) -> int | None:
        return self._denominator

    @property
    def reason_code(self) -> str | None:
        return self._reason_code

    def to_json(self) -> dict[str, Any]:
        if self._reason_code is not None:
            return _unchecked_json(self._reason_code)
        return {"numerator": self._numerator, "denominator": self._denominator}

    def _key(self) -> tuple[Any, ...]:
        return (self._numerator, self._denominator, self._reason_code)

    def __repr__(self) -> str:
        if self._reason_code is not None:
            return f"Ratio.unchecked({self._reason_code!r})"
        return f"Ratio({self._numerator}, {self._denominator})"


class Percentile(_Reading):
    """A percentile of a sample of whole numbers (durations in seconds),
    measured, or unchecked with a reason code.

    ``Percentile.of([...], 95)`` takes the nearest-rank percentile: the
    smallest value at least ``percentile`` percent of the sample is at or
    below, so the value is always one that was observed. A percentile of no
    sample is not zero: build it with :meth:`unchecked`.
    """

    __slots__ = ("_percentile", "_reason_code", "_sample_size", "_value")

    _value: int | None
    _percentile: int | None
    _sample_size: int | None
    _reason_code: str | None

    def __init__(self, value: int, percentile: int, sample_size: int) -> None:
        value = _count_value("a percentile's value", value)
        percentile = _count_value("a percentile", percentile)
        sample_size = _count_value("a percentile's sample size", sample_size)
        if not 1 <= percentile <= 100:
            raise ValueError("a percentile is between 1 and 100")
        if sample_size == 0:
            raise ValueError(
                "a percentile is taken over a sample; one of nothing is unchecked"
            )
        object.__setattr__(self, "_value", value)
        object.__setattr__(self, "_percentile", percentile)
        object.__setattr__(self, "_sample_size", sample_size)
        object.__setattr__(self, "_reason_code", None)

    @classmethod
    def of(cls, sample: list[int] | tuple[int, ...], percentile: int) -> Percentile:
        """The nearest-rank ``percentile`` of ``sample``, which is not empty."""

        ordered = sorted(_count_value("a sampled value", v) for v in sample)
        if not ordered:
            raise ValueError(
                "a percentile is taken over a sample; one of nothing is unchecked"
            )
        rank = max(1, -(-percentile * len(ordered) // 100))
        return cls(ordered[rank - 1], percentile, len(ordered))

    @classmethod
    def unchecked(cls, reason_code: str) -> Percentile:
        """A percentile that was not taken, and why."""

        reading = object.__new__(cls)
        object.__setattr__(reading, "_value", None)
        object.__setattr__(reading, "_percentile", None)
        object.__setattr__(reading, "_sample_size", None)
        object.__setattr__(reading, "_reason_code", _reason_code(reason_code))
        return reading

    @property
    def measured(self) -> bool:
        return self._reason_code is None

    @property
    def value(self) -> int | None:
        return self._value

    @property
    def percentile(self) -> int | None:
        return self._percentile

    @property
    def sample_size(self) -> int | None:
        return self._sample_size

    @property
    def reason_code(self) -> str | None:
        return self._reason_code

    def to_json(self) -> dict[str, Any]:
        if self._reason_code is not None:
            return _unchecked_json(self._reason_code)
        return {
            "value": self._value,
            "percentile": self._percentile,
            "sample_size": self._sample_size,
        }

    def _key(self) -> tuple[Any, ...]:
        return (self._value, self._percentile, self._sample_size, self._reason_code)

    def __repr__(self) -> str:
        if self._reason_code is not None:
            return f"Percentile.unchecked({self._reason_code!r})"
        return f"Percentile({self._value}, {self._percentile}, {self._sample_size})"
