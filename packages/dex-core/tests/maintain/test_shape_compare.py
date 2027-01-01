"""Comparing two readings of one JSON column: what is a change, where it is reported,
and what accepting it leaves outstanding. Readings are built by hand here; the reads
themselves are in `test_shape_drift`."""

from __future__ import annotations

import pytest

from exmergo_dex_core.explore.json_shape import parse_path, render_path
from exmergo_dex_core.maintain import shape_drift as sd
from exmergo_dex_core.maintain.shape_drift import PathShape, PayloadShape

_LIMITS = {"depth": 6, "max_paths": 500, "map_keys": 100}


def _shape(paths: dict[str, dict[str, int]], rows: int = 1000, **fields):
    """A reading of ``rows`` documents. Each path names its types; its presence is
    their sum, and ``$`` is an object in every row unless given."""

    given = {"$": {"object": rows}, **paths}
    fields.setdefault("counts", {"valid": rows, "invalid": 0, "null": 0, "empty": 0})
    return PayloadShape(
        relation="db.raw.events",
        column="payload",
        measured_at="2026-01-01T00:00:00+00:00",
        limits=_LIMITS,
        paths={
            path: PathShape(present=sum(types.values()), types=types)
            for path, types in given.items()
        },
        **fields,
    )


def _changes(before, after, **kwargs) -> dict[str, str]:
    return {
        render_path(c.path): c.code.value.removeprefix("payload_path_")
        for c in sd.compare(before, after, **kwargs).changes
    }


@pytest.mark.parametrize(
    "path", ["$", "$.a", "$.items[].sku", "$.by.*.hits", '$."a.b"', '$."q\\"[]".*[]']
)
def test_a_rendered_path_parses_back(path):
    assert render_path(parse_path(path)) == path


def test_the_same_reading_twice_is_no_change():
    shape = _shape({"$.a": {"string": 1000}, "$.b": {"number": 3}})
    assert _changes(shape, shape) == {}


def test_a_new_object_is_one_change_naming_what_is_below_it():
    after = _shape(
        {"$.geo": {"object": 5}, "$.geo.lat": {"number": 5}, "$.geo.lon": {"number": 4}}
    )
    [change] = sd.compare(_shape({}), after).changes
    assert render_path(change.path) == "$.geo"
    assert [render_path(p) for p in change.below] == ["$.geo.lat", "$.geo.lon"]
    [change] = sd.compare(after, _shape({})).changes
    assert change.code == "payload_path_dropped" and len(change.below) == 2


def test_an_object_replaced_by_text_is_one_retype():
    before = _shape({"$.geo": {"object": 900}, "$.geo.lat": {"number": 900}})
    after = _shape({"$.geo": {"string": 900}})
    [change] = sd.compare(before, after).changes
    assert change.code == "payload_path_retyped" and len(change.below) == 1


def test_a_type_joining_an_object_leaves_its_fields_judged_on_their_own():
    before = _shape({"$.geo": {"object": 900}, "$.geo.lat": {"number": 900}})
    after = _shape(
        {
            "$.geo": {"object": 900, "string": 100},
            "$.geo.lat": {"number": 900},
            "$.geo.zone": {"string": 2},
        }
    )
    assert _changes(before, after) == {"$.geo": "retyped", "$.geo.zone": "added"}


def test_null_is_not_a_type_that_changed_until_nothing_else_is_left():
    before = _shape({"$.a": {"number": 1000}})
    assert _changes(before, _shape({"$.a": {"number": 900, "null": 100}})) == {}
    assert _changes(before, _shape({"$.a": {"null": 1000}})) == {"$.a": "retyped"}


def test_a_first_value_where_only_null_had_been_ranks_low():
    before = _shape({"$.a": {"null": 18}})
    [change] = sd.compare(before, _shape({"$.a": {"null": 51, "number": 1}})).changes
    assert (change.code, change.severity) == ("payload_path_retyped", "low")


def test_a_share_that_halved_is_reported_where_it_fell_and_not_below():
    before = _shape({"$.geo": {"object": 1000}, "$.geo.lat": {"number": 1000}})
    after = _shape({"$.geo": {"object": 300}, "$.geo.lat": {"number": 300}})
    assert _changes(before, after) == {"$.geo": "presence_fell"}


# --- the rows added since -----------------------------------------------------------


def _log(rows: int, coupon: int, rare: int = 2):
    return _shape(
        {
            "$.id": {"number": rows},
            "$.coupon": {"string": coupon},
            "$.rare": {"string": rare},
        },
        rows=rows,
    )


def test_a_field_no_added_row_holds_is_dropped_though_old_rows_keep_it():
    [change] = sd.compare(_log(1000, 500), _log(1100, 500), append_only=True).changes
    assert render_path(change.path) == "$.coupon"
    assert change.code == "payload_path_dropped" and change.basis == "added_rows"
    assert round(change.expected or 0) == 50


def test_too_few_added_rows_say_nothing():
    assert _changes(_log(1000, 500), _log(1018, 500), append_only=True) == {}


def test_a_rewritten_table_needs_more_than_sampling_noise():
    # 50 short of the 50 expected, where two independent draws differ by 22 at one
    # standard deviation: a log says so, a table that may be rewritten does not.
    assert _changes(_log(1000, 500), _log(1100, 500)) == {}
    assert _changes(_log(1000, 500), _log(1400, 500)) == {"$.coupon": "dropped"}
    # Fewer rows hold it than did: rows were rewritten, so nothing says none is new.
    assert _changes(_log(1000, 500), _log(3000, 400)) == {"$.coupon": "presence_fell"}


def test_a_field_in_every_row_is_judged_at_once_on_any_table():
    before = _shape({"$.id": {"number": 1000}})
    after = _shape({"$.id": {"number": 1000}}, rows=1010)
    assert _changes(before, after) == {"$.id": "dropped"}


def test_rows_that_stopped_parsing_are_a_change_of_the_root():
    bad = {"valid": 1000, "invalid": 60, "null": 0, "empty": 0}
    assert _changes(_shape({}), _shape({}, counts=bad)) == {"$": "dropped"}


# --- the types the added rows hold ---------------------------------------------------


def _typed(rows: int | None = None, **types: int):
    """``$.a`` in every row of ``rows``, with the rows holding each type."""

    return _shape({"$.a": types}, rows=rows or sum(types.values()))


def _only(before, after, **kwargs):
    kwargs.setdefault("append_only", True)
    [change] = sd.compare(before, after, **kwargs).changes
    return change


@pytest.mark.parametrize("append_only", [True, False])
def test_a_field_whose_added_rows_hold_only_null_is_a_type_that_stopped(append_only):
    before = _typed(number=1000)
    change = _only(before, _typed(number=1000, null=20), append_only=append_only)
    assert render_path(change.path) == "$.a"
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert change.basis == "added_rows" and change.expected == 20
    few = _typed(number=1000, null=5)
    assert _changes(before, few, append_only=append_only) == {}


def test_one_of_two_types_that_stopped_ranks_medium():
    before = _typed(string=500, number=500)
    change = _only(before, _typed(string=540, number=500))
    assert (change.code, change.severity) == ("payload_path_retyped", "medium")
    assert change.basis == "added_rows" and change.expected == 20
    after = _typed(string=540, number=500)
    # Not declared a log, 20 short is within what chance explains.
    assert _changes(before, after) == {}
    comparison = sd.compare(before, after, append_only=True)
    [finding] = sd.findings(comparison, after, sampled=False)
    assert finding.data["types_stopped"] == {"number": 20} and not finding.exact
    assert "none of the 40 row(s) added" in finding.detail
    assert "hold number there, where about 20 would have" in finding.detail


def test_a_table_that_may_be_rewritten_needs_the_margin_for_a_type_too():
    before = _typed(string=500, number=500)
    assert _changes(before, _typed(string=600, number=500)) == {}
    assert _changes(before, _typed(string=900, number=500)) == {"$.a": "retyped"}
    # Fewer rows hold it than did, so rows were rewritten and nothing says none is new.
    assert _changes(before, _typed(string=900, number=490), append_only=True) == {}


def test_a_path_mostly_null_needs_ten_values_expected():
    before = _typed(null=900, number=100)
    assert _changes(before, _typed(null=999, number=100), append_only=True) == {}
    change = _only(before, _typed(null=1000, number=100))
    assert (change.severity, change.expected) == ("high", 10)


def test_exactly_ten_values_expected_are_enough():
    # 5 / 77 * 154 is 9.999999999999998 in floating point.
    before = _typed(null=72, number=5)
    change = _only(before, _typed(null=72 + 154, number=5))
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert round(change.expected or 0) == 10
    assert _changes(before, _typed(null=72 + 153, number=5), append_only=True) == {}
    # The same ten rows, for a path none of the added ones hold.
    before = _typed(77, number=5)
    after = _typed(77 + 154, number=5)
    assert _changes(before, after, append_only=True) == {"$.a": "dropped"}


def test_a_null_that_stopped_and_a_type_still_arriving_are_no_change():
    before = _typed(null=500, number=500)
    assert _changes(before, _typed(null=500, number=600), append_only=True) == {}
    assert _changes(before, _typed(null=599, number=501), append_only=True) == {}


def test_every_type_that_stopped_is_one_change():
    before = _typed(string=500, number=500)
    change = _only(before, _typed(string=500, number=500, null=40))
    assert (change.severity, change.expected) == ("high", 40)


def test_a_field_no_longer_sent_is_dropped_and_not_retyped():
    before = _typed(string=500, number=500)
    after = _typed(1100, string=500, number=500)
    assert _changes(before, after, append_only=True) == {"$.a": "dropped"}


def test_an_object_that_turned_null_is_one_change_at_the_object():
    before = _shape({"$.geo": {"object": 1000}, "$.geo.lat": {"number": 1000}})
    after = _shape(
        {"$.geo": {"object": 1000, "null": 20}, "$.geo.lat": {"number": 1000}},
        rows=1020,
    )
    assert _changes(before, after, append_only=True) == {"$.geo": "retyped"}


def test_the_values_of_a_map_are_judged_over_the_rows_that_hold_one():
    def by(rows: int, **types: int):
        return _shape({"$.by": {"object": rows}, "$.by.*": types}, rows=rows)

    before = by(1000, number=1000)
    assert _only(before, by(1020, number=1000, null=20)).severity == "high"
    # Maps that are empty hold no value of any type, which is no type that stopped.
    assert _changes(before, by(1100, number=1000), append_only=True) == {}
    assert _changes(before, by(1100, number=1000, null=5), append_only=True) == {}


@pytest.mark.parametrize("side", ["pinned", "current"])
def test_a_sampled_read_says_nothing_of_the_added_rows(side):
    before, after = _typed(number=1000), _typed(number=1000, null=200)
    stopped = _typed(1200, number=1000)
    returned = _typed(1300, number=1100)
    accepted = sd.accept(before, stopped, ["$.a"], append_only=True)
    for one, two in ((before, after), (before, stopped), (accepted, returned)):
        assert _changes(one, two, append_only=True) != {}
        one, two = one.model_copy(), two.model_copy()
        (one if side == "pinned" else two).sample_percent = 10.0
        assert _changes(one, two, append_only=True) == {}


@pytest.mark.parametrize("sampled", [False, True])
def test_a_sampled_snapshot_keeps_an_accepted_type_stop(sampled):
    full = _typed(number=1000, null=20)
    pinned = sd.repinned(_typed(number=1000), full, append_only=True)
    accepted = pinned.paths["$.a"]
    assert accepted.stopped == ["number"]
    if sampled:
        sample = _typed(number=100, null=2)
        sample.sample_percent = 10.0
        assert _changes(pinned, sample, append_only=True) == {}
        pinned = sd.repinned(pinned, sample, append_only=True)
        assert pinned.paths["$.a"].stopped == ["number"]
    pinned = sd.repinned(pinned, full, append_only=True)
    entry = pinned.paths["$.a"]
    assert entry.stopped == ["number"]
    assert (entry.arrived_of, entry.arrived) == (20, {"null": 20})
    assert entry.arrived_of == accepted.arrived_of
    later = _typed(number=1000, null=40)
    assert _changes(pinned, later, append_only=True) == {}

    # Two full readings still say that the type came back.
    back = sd.repinned(pinned, _typed(number=1100, null=20), append_only=True)
    assert back.paths["$.a"].stopped == []


def test_a_sampled_snapshot_keeps_an_accepted_field_stop():
    full = _typed(1200, number=1000)
    pinned = sd.repinned(_typed(number=1000), full, append_only=True)
    sample = _typed(120, number=100)
    sample.sample_percent = 10.0
    for reading in (sample, full):
        pinned = sd.repinned(pinned, reading, append_only=True)
        assert pinned.paths["$.a"].rate == 0
    assert _changes(pinned, _typed(1300, number=1000), append_only=True) == {}


def test_a_type_a_sampled_reading_no_longer_holds_leaves_the_accepted_stops():
    pinned = sd.repinned(
        _typed(number=1000), _typed(number=1000, null=20), append_only=True
    )
    sample = _typed(string=100)
    sample.sample_percent = 10.0
    for moved in (
        sd.repinned(pinned, sample, append_only=True),
        sd.accept(pinned, sample, ["$.a"], append_only=True),
    ):
        assert moved.paths["$.a"].stopped == []


def test_a_baseline_with_no_word_of_stopped_types_is_judged_the_same():
    document = _typed(number=1000).model_dump()
    for entry in document["paths"].values():
        entry.pop("stopped", None)
    pinned = PayloadShape.model_validate(document)
    assert _only(pinned, _typed(number=1000, null=20)).severity == "high"


@pytest.mark.parametrize("whole", [True, False])
def test_an_accepted_type_that_stopped_is_not_reported_again(whole):
    def move(before, after):
        if whole:
            return sd.repinned(before, after, append_only=True)
        return sd.accept(before, after, ["$.a"], append_only=True)

    after = _typed(string=540, number=500)
    pinned = move(_typed(string=500, number=500), after)
    assert _changes(pinned, after, append_only=True) == {}
    assert _changes(pinned, _typed(string=5000, number=500), append_only=True) == {}

    # The other type stopping is a change of its own, and accepting it forgets neither.
    after = _typed(string=540, number=500, null=40)
    change = _only(pinned, after)
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    pinned = move(pinned, after)
    later = _typed(string=540, number=500, null=4000)
    assert _changes(pinned, later, append_only=True) == {}


@pytest.mark.parametrize("whole", [True, False])
def test_accepting_a_type_replaced_by_another_accepts_that_it_stopped(whole):
    before, after = _typed(number=1000), _typed(number=1000, string=20)
    change = _only(before, after)
    assert (change.basis, change.severity) == ("column", "high")
    pinned = (
        sd.repinned(before, after, append_only=True)
        if whole
        else sd.accept(before, after, ["$.a"], append_only=True)
    )
    later = _typed(number=1000, string=900)
    assert _changes(pinned, later, append_only=True) == {}


def test_a_type_that_came_back_is_watched_again_once_pinned():
    pinned = sd.repinned(
        _typed(number=1000), _typed(number=1000, null=20), append_only=True
    )
    back = _typed(number=1100, null=20)
    assert _changes(pinned, back, append_only=True) == {}
    pinned = sd.repinned(pinned, back, append_only=True)
    again = _typed(number=1100, null=60)
    assert _changes(pinned, again, append_only=True) == {"$.a": "retyped"}


def test_a_field_back_after_its_stop_was_accepted_is_added():
    before, stopped = _log(1000, 500), _log(1200, 500)
    pinned = sd.accept(before, stopped, ["$.coupon"], append_only=True)
    assert _changes(pinned, _log(1300, 500), append_only=True) == {}
    after = _log(1300, 503)
    change = _only(pinned, after)
    assert render_path(change.path) == "$.coupon"
    assert (change.code, change.severity) == ("payload_path_added", "low")
    assert change.basis == "added_rows"
    [finding] = sd.findings(sd.compare(pinned, after), after, sampled=False)
    assert "3 of the 100 row(s) added since the baseline hold it" in finding.detail

    # Accepted, it is expected as often as it came back, and its next stop is a change.
    pinned = sd.accept(pinned, after, ["$.coupon"], append_only=True)
    assert _changes(pinned, after, append_only=True) == {}
    assert _changes(pinned, _log(1500, 509), append_only=True) == {}
    assert _changes(pinned, _log(1700, 503), append_only=True) == {
        "$.coupon": "dropped"
    }


def test_a_field_back_with_another_type_does_not_expect_the_old_one():
    pinned = sd.accept(
        _typed(number=1000), _typed(1200, number=1000), ["$.a"], append_only=True
    )
    after = _typed(1300, number=1000, string=100)
    assert _changes(pinned, after, append_only=True) == {"$.a": "retyped"}
    pinned = sd.accept(pinned, after, ["$.a"], append_only=True)
    later = _typed(1600, number=1000, string=400)
    assert _changes(pinned, later, append_only=True) == {}


def test_an_accepted_stop_does_not_hide_the_stop_of_a_later_type():
    pinned = _typed(1000, number=500)
    for after in (_typed(1200, number=500), _typed(1300, number=500, string=3)):
        assert _changes(pinned, after, append_only=True) != {}
        pinned = sd.accept(pinned, after, ["$.a"], append_only=True)
    entry = pinned.paths["$.a"]
    assert (entry.rate, entry.stopped, entry.present) == (0.03, ["number"], 503)

    after = _typed(1700, number=500, string=3, null=12)
    change = _only(pinned, after)
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert change.added is not None and list(change.added.stopped) == ["string"]
    assert round(change.expected or 0) == 12


@pytest.mark.parametrize("whole", [True, False])
def test_the_rows_of_an_accepted_type_do_not_hide_the_next_stop(whole):
    before, after = _typed(number=990, string=10), _typed(number=990, string=30)
    change = _only(before, after)
    assert (change.code, change.severity) == ("payload_path_retyped", "medium")
    pinned = (
        sd.repinned(before, after, append_only=True)
        if whole
        else sd.accept(before, after, ["$.a"], append_only=True)
    )
    entry = pinned.paths["$.a"]
    assert (entry.rate, entry.stopped, entry.present) == (None, ["number"], 1020)
    assert _changes(pinned, after, append_only=True) == {}

    # 30 of 1020 rows would expect 3 strings: every row still arriving held one.
    change = _only(pinned, _typed(number=990, string=30, null=100))
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert change.basis == "added_rows" and change.expected == 100
    assert change.added is not None and change.added.stopped == {"string": 100}
    few = _typed(number=990, string=30, null=9)
    assert _changes(pinned, few, append_only=True) == {}


def test_a_rare_type_still_arriving_is_not_expected_more_often():
    before = _typed(number=980, boolean=10, string=10)
    after = _typed(number=980, boolean=10, string=30)
    assert _changes(before, after, append_only=True) == {"$.a": "retyped"}
    pinned = sd.accept(before, after, ["$.a"], append_only=True)
    # Boolean was 10 of 1020 rows. Forty more strings do not say it stopped.
    assert (
        _changes(pinned, _typed(number=980, boolean=10, string=70), append_only=True)
        == {}
    )


def _move(before, after, whole: bool):
    """The baseline after accepting the change at ``$.a``, or after pinning it all."""

    if whole:
        return sd.repinned(before, after, append_only=True)
    return sd.accept(before, after, ["$.a"], append_only=True)


@pytest.mark.parametrize("whole", [True, False])
def test_a_rare_type_is_expected_as_often_as_since_the_accepted_stop(whole):
    after = _typed(number=190, string=11, null=19)
    pinned = _move(_typed(number=190, string=10), after, whole)
    entry = pinned.paths["$.a"]
    assert entry.stopped == ["number"]
    assert (entry.arrived_of, entry.arrived) == (20, {"null": 19, "string": 1})
    assert _changes(pinned, after, append_only=True) == {}
    # One in twenty: fifty rows would hold two or three.
    later = _typed(number=190, string=11, null=69)
    assert _changes(pinned, later, append_only=True) == {}
    # Small pins add up, and a pin with no string in it does not forget the share.
    again = sd.repinned(pinned, later, append_only=True)
    assert again.paths["$.a"].arrived_of == 70
    assert again.paths["$.a"].arrived == {"null": 69, "string": 1}

    change = _only(pinned, _typed(number=190, string=11, null=219))
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert change.added is not None and list(change.added.stopped) == ["string"]
    assert round(change.expected or 0) == 10


@pytest.mark.parametrize("whole", [True, False])
def test_types_still_arriving_are_not_diluted_by_the_rows_of_a_stopped_one(whole):
    before = _typed(number=900, string=50, boolean=50)
    pinned = _move(before, _typed(number=900, string=70, boolean=70), whole)
    # Half of the rows since held a boolean, where 70 of the whole 1040 do.
    change = _only(pinned, _typed(number=900, string=110, boolean=70))
    assert change.added is not None and change.added.stopped == {"boolean": 20}


@pytest.mark.parametrize("whole", [True, False])
def test_the_values_of_a_map_keep_their_share_since_an_accepted_stop(whole):
    def by(**types: int):
        # Half of the objects are empty, and hold no value.
        rows = 2 * sum(types.values())
        return _shape({"$.by": {"object": rows}, "$.by.*": types}, rows=rows)

    before, after = by(number=190, string=10), by(number=190, string=11, null=19)
    pinned = (
        sd.repinned(before, after, append_only=True)
        if whole
        else sd.accept(before, after, ["$.by.*"], append_only=True)
    )
    assert pinned.paths["$.by.*"].arrived_of == 20
    later = by(number=190, string=11, null=69)
    assert _changes(pinned, later, append_only=True) == {}
    stopped = by(number=190, string=11, null=219)
    assert _changes(pinned, stopped, append_only=True) == {"$.by.*": "retyped"}


def test_one_row_of_a_field_that_returned_does_not_say_how_often_a_type_comes():
    pinned = _move(_typed(number=1000), _typed(1200, number=1000), False)
    back = _typed(1201, number=1000, string=1)
    pinned = _move(pinned, back, False)
    later = _typed(1251, number=1050, string=1)
    assert _changes(pinned, later, append_only=True) == {}


@pytest.mark.parametrize("whole", [True, False])
def test_a_type_that_stops_where_presence_had_already_fallen_is_reported(whole):
    after = _typed(1100, number=1010)
    assert _only(_typed(number=1000), after).code == "payload_path_presence_fell"
    pinned = _move(_typed(number=1000), after, whole)
    assert _changes(pinned, after, append_only=True) == {}

    later = _typed(1300, number=1010, null=20)
    change = _only(pinned, later)
    assert (change.code, change.severity) == ("payload_path_retyped", "high")
    assert change.added is not None and change.added.stopped == {"number": 20}
    # It is held as often as it was since it fell, so presence did not fall again.
    [finding] = sd.findings(
        sd.compare(pinned, later, append_only=True), later, sampled=False
    )
    assert "Presence fell" not in finding.detail


def test_a_type_that_stops_while_presence_falls_says_both():
    before, after = _typed(number=1000), _typed(1100, number=1000, null=20)
    comparison = sd.compare(before, after, append_only=True)
    [finding] = sd.findings(comparison, after, sampled=False)
    assert finding.code == "payload_path_retyped"
    assert "hold number there, where about 100 would have" in finding.detail
    assert (
        "Presence fell as well: 20 of them hold the path, where about 100 would have"
        in finding.detail
    )
    for whole in (True, False):
        pinned = _move(before, after, whole)
        assert _changes(pinned, after, append_only=True) == {}
        later = _typed(2100, number=1000, null=220)
        assert _changes(pinned, later, append_only=True) == {}

    held = _typed(1100, number=1000, null=100)
    [finding] = sd.findings(
        sd.compare(before, held, append_only=True), held, sampled=False
    )
    assert "Presence fell" not in finding.detail


def _elements(rows: int, **types: int):
    """``$.a`` is an array holding a value in every row, with the rows holding each
    type of element."""

    shape = _shape({"$.a": {"array": rows}, "$.a[]": types}, rows=rows)
    shape.paths["$.a[]"].present = rows
    return shape


def test_live_types_that_share_a_row_keep_their_whole_share():
    before = _elements(1000, number=1000, string=1000, boolean=1000)
    before.paths["$.a[]"].rate = 1.0
    before.paths["$.a[]"].stopped = ["number"]
    after = _elements(1012, number=1000, string=1000, boolean=1012)
    change = _only(before, after)
    assert change.added is not None and change.added.stopped == {"string": 12}


@pytest.mark.parametrize("strings", [100, 101])
def test_rewritten_arrays_do_not_say_what_the_added_rows_hold(strings):
    # The old arrays may have lost a type that the added ones hold: too few counts grew
    # to account for the 100 added rows.
    before = _elements(100, number=100, string=100)
    assert _changes(before, _elements(200, number=100, string=strings)) == {}
    # Null did grow with them here, so null is what they hold.
    change = _only(
        before, _elements(200, number=100, string=100, null=100), append_only=False
    )
    assert render_path(change.path) == "$.a[]"
    assert (change.code, change.severity) == ("payload_path_retyped", "high")


# --- maps ----------------------------------------------------------------------------


def test_keys_of_a_map_are_never_compared_and_its_values_are():
    def by_user(kind: str, rows: int):
        return _shape(
            {
                "$.by": {"object": 1000},
                "$.by.*": {"object": rows},
                "$.by.*.hits": {kind: rows},
            }
        )

    assert _changes(by_user("number", 900), by_user("number", 100)) == {}
    assert _changes(by_user("number", 900), by_user("string", 900)) == {
        "$.by.*.hits": "retyped"
    }


def test_an_object_that_became_a_map_is_no_change_of_its_keys():
    before = _shape(
        {
            "$.by": {"object": 1000},
            "$.by.ann": {"object": 500},
            "$.by.ann.hits": {"number": 500},
            "$.by.bob": {"object": 20},
        }
    )
    after = _shape(
        {
            "$.by": {"object": 1000},
            "$.by.*": {"object": 990},
            "$.by.*.hits": {"number": 990},
        },
        maps=["$.by"],
    )
    comparison = sd.compare(before, after)
    assert comparison.changes == [] and comparison.became_maps == ["$.by"]


def test_a_map_with_no_key_left_is_no_change():
    before = _shape({"$.by": {"object": 1000}, "$.by.*": {"number": 5}})
    assert _changes(before, _shape({"$.by": {"object": 1000}})) == {}


# --- what a reading could have missed ------------------------------------------------


def test_a_path_a_cap_or_a_sample_could_hide_is_counted_and_not_reported():
    full = _shape({"$.a": {"object": 1000}, "$.a.b": {"string": 1000}})
    cut = _shape({"$.a": {"object": 1000}}, cut_from_depth=2)
    assert sd.compare(cut, full).changes == [] and sd.compare(cut, full).unchecked == 1

    rare = _shape({"$.rare": {"string": 5}, "$.common": {"string": 800}})
    sampled = _shape({}, sample_percent=10.0)
    comparison = sd.compare(rare, sampled)
    assert [render_path(c.path) for c in comparison.changes] == ["$.common"]
    assert comparison.unchecked == 1


def test_a_baseline_keeps_the_shallowest_paths_under_its_cap():
    shape = _shape({"$.a": {"object": 9}, "$.a.b": {"string": 9}, "$.c": {"string": 9}})
    shape.limits = {**_LIMITS, "max_paths": 3}
    kept = sd.capped(shape)
    assert sorted(kept.paths) == ["$", "$.a", "$.c"] and kept.cut_from_depth == 2
    assert sd.compare(kept, shape).changes == []


# --- moving a baseline ---------------------------------------------------------------


def test_accepting_one_path_leaves_the_others_and_holds_on_later_growth():
    before = _log(1000, 500)
    after = _log(1200, 500)
    after.paths["$.new"] = PathShape(present=9, types={"string": 9})
    found = _changes(before, after, append_only=True)
    assert found == {"$.coupon": "dropped", "$.new": "added"}

    pinned = sd.accept(before, after, ["$.coupon"], append_only=True)
    assert _changes(pinned, after, append_only=True) == {"$.new": "added"}
    # The old rows still hold it, and no new row is expected to.
    later = _log(5000, 500)
    assert _changes(pinned, later, append_only=True) == {}


def test_pinning_again_keeps_what_the_earlier_baseline_showed():
    pinned = sd.repinned(_log(1000, 500), _log(1200, 500), append_only=True)
    assert _changes(pinned, _log(5000, 500), append_only=True) == {}
    # And again over the baseline that already knew.
    again = sd.repinned(pinned, _log(1300, 500), append_only=True)
    assert _changes(again, _log(5000, 500), append_only=True) == {}
    # Until the field comes back.
    back = sd.repinned(again, _log(2300, 1500), append_only=True)
    assert _changes(back, _log(4000, 1500), append_only=True) == {"$.coupon": "dropped"}


def test_accepting_a_parent_keeps_the_change_below_it_outstanding():
    before = _shape({"$.geo": {"object": 900}, "$.geo.lat": {"number": 900}})
    after = _shape(
        {
            "$.geo": {"object": 900, "string": 100},
            "$.geo.lat": {"string": 900},
        }
    )
    assert _changes(before, after) == {"$.geo": "retyped", "$.geo.lat": "retyped"}
    pinned = sd.accept(before, after, ["$.geo"])
    assert _changes(pinned, after) == {"$.geo.lat": "retyped"}
    pinned = sd.accept(pinned, after, ["$.geo.lat"])
    assert _changes(pinned, after) == {}


def test_accepting_a_path_leaves_another_branch_that_became_a_map_as_it_was():
    before = _shape(
        {"$.by": {"object": 1000}, "$.by.ann": {"number": 9}, "$.by.bob": {"number": 9}}
    )
    after = _shape(
        {"$.by": {"object": 1000}, "$.by.*": {"number": 900}, "$.new": {"string": 5}},
        maps=["$.by"],
    )
    pinned = sd.accept(before, after, ["$.new"])
    assert {"$.by.ann", "$.by.bob", "$.new"} <= set(pinned.paths)
    assert pinned.maps == [] and "$.by.*" not in pinned.paths
    again = sd.compare(pinned, after)
    assert again.changes == [] and again.became_maps == ["$.by"]


def test_a_map_inside_an_accepted_one_keeps_its_own_change_outstanding():
    before = _shape(
        {
            "$.by": {"object": 1000},
            "$.by.ann": {"object": 900},
            "$.by.ann.other": {"number": 900},
            "$.by.ann.inner": {"object": 900},
            "$.by.ann.inner.x": {"number": 900},
        }
    )
    after = _shape(
        {
            "$.by": {"object": 1000},
            "$.by.*": {"object": 900},
            "$.by.*.other": {"string": 900},
            "$.by.*.inner": {"object": 900},
            "$.by.*.inner.*": {"string": 900},
        },
        maps=["$.by", "$.by.*.inner"],
    )
    found = {"$.by.*.other": "retyped", "$.by.*.inner.*": "retyped"}
    assert _changes(before, after) == found
    pinned = sd.accept(before, after, ["$.by.*.other"])
    assert pinned.maps == ["$.by"]
    assert _changes(pinned, after) == {"$.by.*.inner.*": "retyped"}
    pinned = sd.accept(pinned, after, ["$.by.*.inner.*"])
    assert _changes(pinned, after) == {}


def test_accepting_a_change_inside_a_new_map_takes_the_map_with_it():
    before = _shape({"$.by": {"object": 1000}, "$.by.ann": {"number": 900}})
    after = _shape({"$.by": {"object": 1000}, "$.by.*": {"string": 900}}, maps=["$.by"])
    assert _changes(before, after) == {"$.by.*": "retyped"}
    pinned = sd.accept(before, after, ["$.by.*"])
    assert pinned.maps == ["$.by"] and _changes(pinned, after) == {}


def test_accepting_every_change_leaves_none():
    before = _shape(
        {
            "$.a": {"object": 900},
            "$.a.x": {"string": 900},
            "$.b": {"number": 700},
            "$.c": {"array": 800},
            "$.c[]": {"string": 800},
        }
    )
    after = _shape(
        {
            "$.a": {"string": 900},
            "$.b": {"number": 100},
            "$.d": {"object": 3},
            "$.d.y": {"string": 3},
        },
        rows=1300,
    )
    pinned = before
    for path in _changes(before, after):
        pinned = sd.accept(pinned, after, [path])
    assert _changes(pinned, after) == {}
