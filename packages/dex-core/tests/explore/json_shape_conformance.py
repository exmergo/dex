"""The cases every connector that reads a JSON column's shape has to answer alike.

Documents are JSON text and the answers are the same everywhere, so a connector
joins by running :data:`CASES` against its own warehouse. Where a warehouse's own
parser makes one answer impossible, the case names the connector and what it answers
instead (``differs``), and the connector's reference page says the same. Two things
are left out on purpose: text that one parser accepts and another refuses (``NaN``, a
trailing comma), and a table whose size decides whether it is sampled.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field, replace
from typing import Any

#: The word every planted value carries, as a map key and as a leaf.
MARKER = "zq7x"


@dataclass(frozen=True)
class Case:
    name: str
    rows: tuple[str | None, ...]
    content: str
    #: Path to (rows present, type to rows). Every path of the answer is here.
    paths: dict[str, tuple[int, dict[str, int]]]
    counts: dict[str, int] = field(default_factory=dict)
    #: Path to (distinct keys, rule).
    maps: dict[str, tuple[int, str]] = field(default_factory=dict)
    #: (path, type) to format to rows. Only the pairs a case is about.
    formats: dict[tuple[str, str], dict[str, int]] = field(default_factory=dict)
    options: dict[str, int] = field(default_factory=dict)
    reads: int = 1
    elided: dict[str, int] = field(default_factory=dict)
    #: Connector to the fields it answers differently.
    differs: dict[str, dict[str, Any]] = field(default_factory=dict)


def _docs(*documents: Any) -> tuple[str, ...]:
    return tuple(json.dumps(d) for d in documents)


_SLUGS = _docs(
    *({"by_slug": {f"{MARKER}-{chr(97 + i)}": {"hits": i}}} for i in range(6))
)
_NESTED_SLUGS = _docs(
    *(
        {
            "outer": {
                f"{MARKER}-{chr(97 + i)}": {"inner": {f"{MARKER}-{chr(107 + i)}": i}}
            }
        }
        for i in range(6)
    )
)

CASES: tuple[Case, ...] = (
    Case(
        name="nested-objects-and-arrays",
        rows=_docs(
            {"id": 1, "address": {"geo": {"lat": 1.5}}, "items": [{"sku": "a"}]},
            {"id": 2, "items": [{"sku": "b", "qty": 2}, {"sku": "c"}]},
            {"id": 3, "items": []},
        ),
        content="json",
        paths={
            "$": (3, {"object": 3}),
            "$.address": (1, {"object": 1}),
            "$.address.geo": (1, {"object": 1}),
            "$.address.geo.lat": (1, {"number": 1}),
            "$.id": (3, {"number": 3}),
            "$.items": (3, {"array": 3}),
            "$.items[]": (2, {"object": 2}),
            "$.items[].qty": (1, {"number": 1}),
            "$.items[].sku": (2, {"string": 2}),
        },
    ),
    Case(
        name="two-types-and-an-explicit-null",
        rows=_docs({"v": 1}, {"v": "x"}, {"v": "y"}, {"v": None}, {"v": True}, {}),
        content="json",
        paths={
            "$": (6, {"object": 6}),
            "$.v": (5, {"string": 2, "boolean": 1, "null": 1, "number": 1}),
        },
    ),
    Case(
        name="row-states",
        rows=(None, "", " \n\t ", "not json", '{"a":', '{"a": 1}'),
        content="json",
        counts={"read": 6, "valid": 1, "null": 1, "empty": 2, "invalid": 2},
        paths={"$": (1, {"object": 1}), "$.a": (1, {"number": 1})},
    ),
    Case(
        name="text-that-is-not-json",
        rows=("hello", "a plain note", "7"),
        content="not_json",
        counts={"read": 3, "valid": 1, "null": 0, "empty": 0, "invalid": 2},
        paths={"$": (1, {"number": 1})},
    ),
    Case(
        name="scalars",
        rows=("1", '"x"', "null"),
        content="scalars",
        paths={"$": (3, {"null": 1, "number": 1, "string": 1})},
    ),
    Case(
        name="nothing-in-it",
        rows=(None, ""),
        content="empty",
        counts={"read": 2, "valid": 0, "null": 1, "empty": 1, "invalid": 0},
        paths={},
    ),
    Case(
        name="map-by-identifier-keys-beside-a-field",
        rows=_docs(
            {"seen": {f"{MARKER}@a.test": {"n": 1}, "total": 1}},
            {"seen": {"+1 415-555-0100": {"n": 2}, "total": 1}},
            {"seen": {"0b9bdb7e-1c0f-4b5e-9d3e-0d8a1b2c3d4e": {"n": 3}}},
            {"seen": {"2024-01-02": {"n": 3}, "507f1f77bcf86cd799439011": {"m": 3}}},
        ),
        content="json",
        paths={
            "$": (4, {"object": 4}),
            "$.seen": (4, {"object": 4}),
            "$.seen.*": (4, {"object": 4}),
            "$.seen.*.m": (1, {"number": 1}),
            "$.seen.*.n": (4, {"number": 4}),
            "$.seen.total": (2, {"number": 2}),
        },
        maps={"$.seen.*": (5, "identifier_keys")},
    ),
    Case(
        name="map-by-number-of-keys",
        rows=_SLUGS,
        content="json",
        paths={
            "$": (6, {"object": 6}),
            "$.by_slug": (6, {"object": 6}),
            "$.by_slug.*": (6, {"object": 6}),
            "$.by_slug.*.hits": (6, {"number": 6}),
        },
        maps={"$.by_slug.*": (6, "distinct_keys")},
        options={"map_keys": 5},
        reads=2,
    ),
    Case(
        name="at-the-cap-is-not-a-map",
        rows=_docs({"o": {"a": 1, "b": 1}}, {"o": {"c": 1}}),
        content="json",
        paths={
            "$": (2, {"object": 2}),
            "$.o": (2, {"object": 2}),
            "$.o.a": (1, {"number": 1}),
            "$.o.b": (1, {"number": 1}),
            "$.o.c": (1, {"number": 1}),
        },
        options={"map_keys": 3},
    ),
    Case(
        name="map-inside-a-map",
        rows=_NESTED_SLUGS,
        content="json",
        paths={
            "$": (6, {"object": 6}),
            "$.outer": (6, {"object": 6}),
            "$.outer.*": (6, {"object": 6}),
            "$.outer.*.inner": (6, {"object": 6}),
            "$.outer.*.inner.*": (6, {"number": 6}),
        },
        maps={
            "$.outer.*": (6, "distinct_keys"),
            "$.outer.*.inner.*": (6, "distinct_keys"),
        },
        options={"map_keys": 5},
        reads=3,
    ),
    Case(
        name="keys-that-are-not-plain-names",
        rows=_docs(
            {"a.b": {"": 1, 'q"': 1, "b\\s": 1, "*": 1, "[]": 1, "é": 1, "l\nf": 1}},
        ),
        content="json",
        paths={
            "$": (1, {"object": 1}),
            '$."a.b"': (1, {"object": 1}),
            '$."a.b".""': (1, {"number": 1}),
            '$."a.b"."q\\""': (1, {"number": 1}),
            '$."a.b"."b\\\\s"': (1, {"number": 1}),
            '$."a.b"."*"': (1, {"number": 1}),
            '$."a.b"."[]"': (1, {"number": 1}),
            '$."a.b"."é"': (1, {"number": 1}),
            '$."a.b"."l\\nf"': (1, {"number": 1}),
        },
    ),
    Case(
        name="a-nul-character",
        rows=_docs({"nul": "a\x00b", "k\x00": 1}, {"nul": "x"}),
        content="json",
        counts={"read": 2, "valid": 2, "null": 0, "empty": 0, "invalid": 0},
        paths={
            "$": (2, {"object": 2}),
            "$.nul": (2, {"string": 2}),
            '$."k\\u0000"': (1, {"number": 1}),
        },
        # No Postgres text holds the character, so the document cannot be walked.
        differs={
            "postgres": {
                "counts": {"read": 2, "valid": 1, "null": 0, "empty": 0, "invalid": 1},
                "paths": {"$": (1, {"object": 1}), "$.nul": (1, {"string": 1})},
            }
        },
    ),
    Case(
        name="a-key-twice-in-one-object",
        rows=('{"a": 1, "a": 2}',),
        content="json",
        paths={"$": (1, {"object": 1}), "$.a": (1, {"number": 1})},
        # `JSON_PARSE` refuses the document.
        differs={
            "redshift": {
                "content": "not_json",
                "counts": {"read": 1, "valid": 0, "null": 0, "empty": 0, "invalid": 1},
                "paths": {},
            }
        },
    ),
    Case(
        name="integers-of-64-bits",
        rows=(
            '{"n": 18446744073709551615, "w": 18446744073709551616}',
            '{"n": -9223372036854775808, "w": 12345678901234567890123456789}',
        ),
        content="json",
        paths={
            "$": (2, {"object": 2}),
            "$.n": (2, {"number": 2}),
            "$.w": (2, {"number": 2}),
        },
        formats={("$.n", "number"): {"integer": 2}, ("$.w", "number"): {}},
    ),
    Case(
        name="whole-numbers-with-a-fraction-or-an-exponent",
        rows=('{"f": 1.0, "e": 1e3}', '{"f": 2.5, "e": 1.5e0}'),
        content="json",
        paths={
            "$": (2, {"object": 2}),
            "$.e": (2, {"number": 2}),
            "$.f": (2, {"number": 2}),
        },
        formats={("$.f", "number"): {}, ("$.e", "number"): {}},
        # These parsers rewrite the number before anything can read how it was
        # written, so it counts as the integer it equals.
        differs={
            "snowflake": {
                "formats": {("$.f", "number"): {"integer": 1}, ("$.e", "number"): {}}
            },
            "clickhouse": {
                "formats": {
                    ("$.f", "number"): {"integer": 1},
                    ("$.e", "number"): {"integer": 1},
                }
            },
            "redshift": {
                "formats": {("$.f", "number"): {}, ("$.e", "number"): {"integer": 1}}
            },
            "postgres": {
                "formats": {("$.f", "number"): {}, ("$.e", "number"): {"integer": 1}}
            },
        },
    ),
    Case(
        name="text-that-ends-in-a-newline",
        rows=_docs({"i": "12\n", "d": "2024-01-02\n", "m": {"123\n": 1}}),
        content="json",
        paths={
            "$": (1, {"object": 1}),
            "$.d": (1, {"string": 1}),
            "$.i": (1, {"string": 1}),
            "$.m": (1, {"object": 1}),
            '$.m."123\\n"': (1, {"number": 1}),
        },
        formats={("$.i", "string"): {}, ("$.d", "string"): {}},
    ),
    Case(
        name="email-keys-that-hold-a-newline",
        rows=_docs({"m": {f"{MARKER}\n@a.test": 1}}, {"m": {f"{MARKER}@b.test\n": 1}}),
        content="json",
        paths={
            "$": (2, {"object": 2}),
            "$.m": (2, {"object": 2}),
            "$.m.*": (2, {"number": 2}),
        },
        maps={"$.m.*": (2, "identifier_keys")},
    ),
    Case(
        name="formats",
        rows=(
            '{"n": 1, "i": "12", "d": "2024-01-02", "z": "007", "l": ["1", "2"]}',
            '{"n": 1.5, "i": "1.5", "d": "2024-01-02T03:04:05Z", "l": ["1", "x"]}',
            '{"n": 12345678901234567890123456789, "i": "-3e4", "d": "2024-13-01"}',
        ),
        content="json",
        paths={
            "$": (3, {"object": 3}),
            "$.d": (3, {"string": 3}),
            "$.i": (3, {"string": 3}),
            "$.l": (2, {"array": 2}),
            "$.l[]": (2, {"string": 2}),
            "$.n": (3, {"number": 3}),
            "$.z": (1, {"string": 1}),
        },
        formats={
            ("$.n", "number"): {"integer": 1},
            ("$.i", "string"): {"integer": 1, "number": 3},
            ("$.d", "string"): {"iso_date": 1, "iso_timestamp": 1},
            # A leading zero is an identifier, and one element that is not a number
            # keeps its row out.
            ("$.z", "string"): {},
            ("$.l[]", "string"): {"integer": 1, "number": 1},
        },
    ),
    Case(
        name="cut-at-the-depth",
        rows=_docs({"a": {"b": {"c": 1}}, "e": {"f": {}}, "g": {"h": []}}),
        content="json",
        paths={
            "$": (1, {"object": 1}),
            "$.a": (1, {"object": 1}),
            "$.a.b": (1, {"object": 1}),
            "$.e": (1, {"object": 1}),
            "$.e.f": (1, {"object": 1}),
            "$.g": (1, {"object": 1}),
            "$.g.h": (1, {"array": 1}),
        },
        options={"depth": 2},
        elided={"cut_at_depth": 1, "beyond_max_paths": 0},
    ),
    Case(
        name="cut-at-the-path-cap",
        rows=_docs({"a": {"x": 1}, "b": 1, "c": 1}),
        content="json",
        paths={
            "$": (1, {"object": 1}),
            "$.a": (1, {"object": 1}),
            "$.b": (1, {"number": 1}),
        },
        options={"max_paths": 3},
        elided={"cut_at_depth": 0, "beyond_max_paths": 2},
    ),
)


def assert_case(case: Case, data: dict[str, Any], connector: str = "duckdb") -> None:
    """``data`` is the payload ``explore shape`` returned for ``case``."""

    case = replace(case, **case.differs.get(connector, {}))
    found = {entry["path"]: entry for entry in data["paths"]}
    assert {
        path: (entry["present"], {t["type"]: t["count"] for t in entry["types"]})
        for path, entry in found.items()
    } == case.paths
    assert data["content"] == case.content
    assert data["counts"]["read"] == len(case.rows)
    if case.counts:
        assert data["counts"] == case.counts
    assert {
        path: (entry["map"]["distinct_keys"], entry["map"]["rule"])
        for path, entry in found.items()
        if entry["kind"] == "map"
    } == case.maps
    assert data["withheld_fields"] == (["map_keys"] if case.maps else [])
    for (path, type_name), expected in case.formats.items():
        entry = next(t for t in found[path]["types"] if t["type"] == type_name)
        got = {f["format"]: f["count"] for f in entry.get("formats", [])}
        assert got == expected, (path, type_name)
    assert data["scan"]["reads"] == case.reads
    assert data["elided"] == (case.elided or {"cut_at_depth": 0, "beyond_max_paths": 0})
    assert MARKER not in json.dumps(data)
