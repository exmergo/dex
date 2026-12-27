"""Typed readings (#1731): a count is a ``Count`` and a share is a ``Ratio``.

Each guarantee is a pair: a case built to break it, which must be refused, and
a case built to hold it, which must pass.
"""

from __future__ import annotations

import json

import pytest

from exmergo_dex_core.readings import Count, Ratio

# --- Count -------------------------------------------------------------------------


def test_a_measured_count_serializes_as_a_bare_int():
    assert Count(3).to_json() == 3
    assert Count(0).to_json() == 0
    assert json.dumps(Count(0).to_json()) == "0"
    assert Count(3).measured
    assert Count(3).value == 3
    assert Count(3).reason_code is None


def test_an_unchecked_count_serializes_with_its_reason_code():
    count = Count.unchecked("unreachable")
    assert count.to_json() == {"status": "unchecked", "reason_code": "unreachable"}
    assert not count.measured
    assert count.value is None
    assert count.reason_code == "unreachable"


def test_a_count_cannot_be_built_from_none():
    with pytest.raises(TypeError, match="None"):
        Count(None)  # type: ignore[arg-type]


@pytest.mark.parametrize("value", [True, False, 1.0, 2.5, "3", [1]])
def test_a_count_is_an_int_and_nothing_else(value):
    with pytest.raises(TypeError):
        Count(value)  # type: ignore[arg-type]


def test_a_count_is_never_negative():
    with pytest.raises(ValueError, match="negative"):
        Count(-1)


@pytest.mark.parametrize(
    "code",
    [
        "",
        "Unreachable",
        "token refused",
        "unreachable: connection refused to http://x",
        "a" * 65,
        None,
        3,
    ],
)
def test_an_unchecked_count_carries_a_code_not_free_text(code):
    with pytest.raises((TypeError, ValueError)):
        Count.unchecked(code)  # type: ignore[arg-type]


def test_counts_compare_by_reading_and_are_immutable():
    assert Count(2) == Count(2)
    assert Count(2) != Count(3)
    assert Count.unchecked("unreachable") == Count.unchecked("unreachable")
    assert Count.unchecked("unreachable") != Count.unchecked("token_refused")
    # A measured zero is not the same reading as an unread count.
    assert Count(0) != Count.unchecked("unreachable")
    assert len({Count(2), Count(2), Count.unchecked("unreachable")}) == 2
    with pytest.raises(AttributeError):
        Count(2).value = 3  # type: ignore[misc]


def test_a_count_repr_says_which_reading_it_is():
    assert repr(Count(2)) == "Count(2)"
    assert repr(Count.unchecked("unreachable")) == "Count.unchecked('unreachable')"


# --- Ratio -------------------------------------------------------------------------


def test_a_measured_ratio_serializes_its_numerator_and_denominator():
    ratio = Ratio(3, 4)
    assert ratio.to_json() == {"numerator": 3, "denominator": 4}
    assert ratio.measured
    assert (ratio.numerator, ratio.denominator) == (3, 4)


def test_an_unchecked_ratio_serializes_with_its_reason_code():
    ratio = Ratio.unchecked("unreachable")
    assert ratio.to_json() == {"status": "unchecked", "reason_code": "unreachable"}
    assert not ratio.measured
    assert ratio.numerator is None
    assert ratio.denominator is None


@pytest.mark.parametrize(
    ("numerator", "denominator"), [(None, 4), (3, None), (None, None)]
)
def test_a_ratio_cannot_be_built_from_none(numerator, denominator):
    with pytest.raises(TypeError, match="None"):
        Ratio(numerator, denominator)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("numerator", "denominator"), [(-1, 4), (5, 4), (0, 0), (1, 0)]
)
def test_a_ratio_is_a_share_of_a_positive_denominator(numerator, denominator):
    with pytest.raises(ValueError):
        Ratio(numerator, denominator)


@pytest.mark.parametrize(("numerator", "denominator"), [(True, 4), (1, 2.0)])
def test_a_ratio_is_made_of_ints(numerator, denominator):
    with pytest.raises(TypeError):
        Ratio(numerator, denominator)


def test_a_ratio_of_two_measured_counts_is_measured():
    assert Ratio.of(Count(1), Count(4)) == Ratio(1, 4)
    assert Ratio.of(Count(0), Count(4)).to_json() == {"numerator": 0, "denominator": 4}


def test_a_ratio_of_an_unchecked_count_is_unchecked_for_the_same_reason():
    unread = Count.unchecked("unreachable")
    assert Ratio.of(unread, Count(4)) == Ratio.unchecked("unreachable")
    assert Ratio.of(Count(1), unread) == Ratio.unchecked("unreachable")


def test_a_ratio_over_nothing_is_unchecked_rather_than_zero():
    ratio = Ratio.of(Count(0), Count(0))
    assert ratio.to_json() == {"status": "unchecked", "reason_code": "no_denominator"}
