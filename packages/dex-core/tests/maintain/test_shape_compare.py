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
