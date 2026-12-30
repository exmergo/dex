"""``explore shape``: the structure of one JSON column, with no value in it.

:mod:`..adapters.json_shape` holds the statement each connector runs. This module
decides which objects are maps, and turns the counted rows into the payload.

**The map rule.** An object used as a map has values for keys, so its keys are
withheld in both result modes. Two rules find one, and the payload names which:

- ``identifier_keys``: a key that reads as an identifier (see
  :data:`~..adapters.json_shape.IDENTIFIER_KEY`) is withheld wherever it appears,
  key by key, so one such key beside ordinary field names hides only itself.
- ``distinct_keys``: an object with more distinct keys than the cap, the identifier
  keys not counted, lists none. Leaving those out keeps a field such as ``total``
  listed beside a hundred dates.

The first is settled inside the statement. The second is only known once a read
has counted the keys, and the shape of the map's values needs the keys merged, so
each nested level of such maps takes one more read. The loop ends: a read settles
every map at its shallowest open level, and there are as many levels as the depth.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from importlib import resources
from typing import Any

from ..adapters.base import json_column_kind
from ..adapters.json_shape import (
    COLUMNS,
    ELEMENTS,
    FORMAT_COLUMNS,
    KEY,
    MAP_VALUES,
    JsonShapeStatement,
    decode_path,
)
from ..errors import DexError, RequestError, ShapeRefusedError
from .lineage import close_schema
from .profile import classify_pii

#: The payload's name and version. A version grows only by addition, so its
#: schema accepts keys and codes it does not list; a removal, a rename or a change
#: of meaning moves it.
SCHEMA = "dex.explore.shape"
SCHEMA_VERSION = 1
SCHEMA_RESOURCE = "explore-shape.v{version}.json"

DEFAULT_DEPTH = 6
MAX_DEPTH = 12
DEFAULT_MAX_PATHS = 500
MAX_MAX_PATHS = 5000
DEFAULT_MAP_KEYS = 100
MAX_MAP_KEYS = 5000

#: Bounds one read's wall time. A whole-column scan, so far above the limit an
#: agent-written query runs under.
SCAN_TIMEOUT_SECONDS = 600.0

ROW_STATES = ("valid", "null", "empty", "invalid")

_PLAIN_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


@dataclass(frozen=True)
class ShapeLimits:
    """How deep the walk goes, how many paths it lists, and the map rule's cap."""

    depth: int = DEFAULT_DEPTH
    max_paths: int = DEFAULT_MAX_PATHS
    map_keys: int = DEFAULT_MAP_KEYS

    def __post_init__(self) -> None:
        for flag, value, ceiling in (
            ("--depth", self.depth, MAX_DEPTH),
            ("--max-paths", self.max_paths, MAX_MAX_PATHS),
            ("--map-keys", self.map_keys, MAX_MAP_KEYS),
        ):
            if not 1 <= value <= ceiling:
                raise RequestError(f"{flag} takes 1 to {ceiling}, not {value}")


@dataclass(frozen=True)
class ShapeRead:
    """A settled read: its rows, the sample it read, and the reads it took."""

    rows: list[dict[str, Any]]
    sample_percent: float | None
    reads: int
    #: The objects the cap made maps, as encoded paths.
    map_parents: frozenset[str]
    notes: tuple[str, ...] = ()


def schema(version: int = SCHEMA_VERSION) -> dict[str, Any]:
    """The published JSON schema of the ``explore shape`` payload (``data``)."""

    if version != SCHEMA_VERSION:
        raise ValueError(f"no explore shape schema version {version!r}")
    resource = SCHEMA_RESOURCE.format(version=version)
    text = resources.files("exmergo_dex_core.schemas").joinpath(resource)
    return json.loads(text.read_text(encoding="utf-8"))


def strict_schema() -> dict[str, Any]:
    """The schema closed at every level, for Dex's own tests (see
    :func:`.lineage.strict_schema`)."""

    return close_schema(schema())


def check_column_type(adapter: Any, column: str, data_type: str) -> None:
    """Refuse a column that is neither text nor JSON on this connector."""

    if getattr(adapter, "json_column_kind", json_column_kind)(data_type) is None:
        raise ShapeRefusedError(
            f"column '{column}' is neither text nor JSON, so it holds no JSON "
            "document to read; `explore profile` describes it",
            reason_code="column_not_text_or_json",
        )


def price(adapter: Any, sql: str) -> float:
    """What one read costs, and nothing on a connector that prices no query."""

    estimate = getattr(adapter, "query_estimate", None)
    return float(estimate(sql)) if estimate is not None else 0.0


def probe_price(adapter: Any, identifier: str) -> float:
    """What the small statement costs that tells how big a table is, on a connector
    whose catalog does not say. Owed once per table, whatever is read of it."""

    estimate = getattr(adapter, "json_shape_probe_estimate", None)
    return float(estimate(identifier)) if estimate is not None else 0.0


def probe(adapter: Any, identifier: str) -> None:
    """Run that small statement, where the connector has one. Only once the read is
    admitted: it bills inside the same budget."""

    learn = getattr(adapter, "json_shape_probe", None)
    if learn is not None:
        learn(identifier)


def settle(
    statement: Callable[[list[str]], JsonShapeStatement],
    run: Callable[[str], list[list[Any]]],
    admit: Callable[[str, int], bool],
    limits: ShapeLimits,
    known: Sequence[str] = (),
) -> ShapeRead | None:
    """Read until every object over the cap is known to be a map.

    ``statement`` builds the read for the maps known so far, ``run`` executes one,
    and ``admit`` is asked before each read after the first, with its SQL and its
    number. ``None`` means a read was not admitted. ``known`` are maps an earlier
    read settled, as encoded paths: they stay maps, and cost no read to find again.
    """

    parents: list[str] = list(known)
    # One read more than the levels there are to settle. Only a block sample can
    # reach the end: each read draws its own, so an object near the cap can cross
    # it late.
    for number in range(1, limits.depth + 3):
        built = statement(parents)
        if number > 1 and not admit(built.sql, number):
            return None
        rows = [dict(zip(COLUMNS, cells, strict=True)) for cells in run(built.sql)]
        over = {r["path"] for r in rows if r["tag"] == "k" and r["type"] == "l"}
        # Only the outermost: collapsing one merges whatever is below it.
        found = [
            path
            for path in sorted(over)
            if not any(path != other and path.startswith(other) for other in over)
        ]
        if not found:
            return ShapeRead(
                rows, built.sample_percent, number, frozenset(parents), built.notes
            )
        parents.extend(found)
    raise DexError(
        "the column's maps did not settle: each read draws its own block sample, "
        "and an object near --map-keys kept crossing it. Pass a lower --map-keys, or "
        "raise max_full_profile_bytes so the whole column is read"
    )


def render_path(segments: tuple[str, ...]) -> str:
    """A path as text: ``$.items[].sku``, ``$.by_user.*``, ``$."a.b"``.

    A path with no array, no map and no control character in it is one ``JSON_VALUE``
    accepts. A key
    that is not a plain name is quoted, so no key can read as an array or a map.
    """

    text = "$"
    for segment in segments:
        if segment == ELEMENTS:
            text += "[]"
        elif segment == MAP_VALUES:
            text += ".*"
        else:
            key = segment.removeprefix(KEY)
            plain = _PLAIN_KEY.match(key) is not None
            text += f".{key if plain else json.dumps(key, ensure_ascii=False)}"
    return text


_SEGMENT = re.compile(
    r'\[\]|\.\*|\.(?P<plain>[A-Za-z_][A-Za-z0-9_]*)|\.(?P<quoted>"(?:[^"\\]|\\.)*")',
    re.DOTALL,
)


def parse_path(text: str) -> tuple[str, ...]:
    """The segments of a rendered path: the inverse of :func:`render_path`."""

    segments: list[str] = []
    at = 1
    while at < len(text):
        found = _SEGMENT.match(text, at)
        if not text.startswith("$") or found is None:
            raise ValueError("not a payload path")
        if found["plain"] is not None:
            segments.append(KEY + found["plain"])
        elif found["quoted"] is not None:
            segments.append(KEY + json.loads(found["quoted"]))
        else:
            segments.append(ELEMENTS if found[0] == "[]" else MAP_VALUES)
        at = found.end()
    return tuple(segments)


def content_of(counts: dict[str, int], root_types: set[str]) -> str:
    """What the column holds, in one word."""

    if root_types & {"object", "array"}:
        return "json"
    if counts["invalid"]:
        return "not_json"
    return "scalars" if counts["valid"] else "empty"


def assemble(read: ShapeRead, limits: ShapeLimits) -> dict[str, Any]:
    """The counted rows as the payload's ``content``, ``counts``, ``paths`` and
    ``elided``."""

    counts = dict.fromkeys(ROW_STATES, 0)
    nodes: dict[tuple[int, str], dict[str, dict[str, Any]]] = {}
    map_keys: dict[str, int] = {}
    total = 0
    for row in read.rows:
        total = int(row["total_paths"])
        if row["tag"] == "s":
            counts[row["path"]] = int(row["n"])
        elif row["tag"] == "k":
            map_keys[row["path"]] = int(row["n"])
        else:
            at = (int(row["depth"]), row["path"])
            nodes.setdefault(at, {})[row["type"]] = row
    kept = sorted(nodes)[: limits.max_paths]
    paths = [
        _path_entry(depth, encoded, nodes[(depth, encoded)], map_keys, read)
        for depth, encoded in kept
    ]
    # Read order: each path right after its parent, siblings by name.
    paths = [entry for _, entry in sorted(paths, key=lambda pair: pair[0])]
    return {
        "content": content_of(counts, set(nodes.get((0, ""), {}))),
        "counts": {"read": sum(counts.values()), **counts},
        "paths": paths,
        "elided": {
            "cut_at_depth": sum(1 for entry in paths if entry.get("truncated")),
            "beyond_max_paths": max(total - len(paths), 0),
        },
    }


def _path_entry(
    depth: int,
    encoded: str,
    rows: dict[str, dict[str, Any]],
    map_keys: dict[str, int],
    read: ShapeRead,
) -> tuple[tuple[str, ...], dict[str, Any]]:
    segments = decode_path(encoded)
    last = segments[-1] if segments else None
    kind = {None: "root", ELEMENTS: "elements", MAP_VALUES: "map"}.get(last, "field")
    typed = [row for name, row in rows.items() if name != "*"]
    entry: dict[str, Any] = {
        "path": render_path(segments),
        "depth": depth,
        "kind": kind,
        "present": int(rows["*"]["n"]),
        "types": [
            _type_entry(row)
            for row in sorted(typed, key=lambda r: (-int(r["n"]), r["type"]))
        ],
    }
    if kind == "map":
        parent = encoded.removesuffix(f"1:{MAP_VALUES}")
        entry["map"] = {
            "distinct_keys": map_keys[encoded],
            "rule": (
                "distinct_keys" if parent in read.map_parents else "identifier_keys"
            ),
        }
    if any(int(row["cut"]) for row in typed):
        entry["truncated"] = True
    pii = _path_pii(segments, {row["type"] for row in typed})
    if pii is not None:
        entry["pii"] = pii
    return segments, entry


def _type_entry(row: dict[str, Any]) -> dict[str, Any]:
    entry: dict[str, Any] = {"type": row["type"], "count": int(row["n"])}
    formats = [
        {"format": name, "count": int(row[column])}
        for name, column in FORMAT_COLUMNS.items()
        if int(row[column])
    ]
    if formats:
        entry["formats"] = formats
    return entry


def _path_pii(segments: tuple[str, ...], types: set[str]) -> dict[str, Any] | None:
    # The flag a column of this name would get, for the paths that become columns.
    # An array's elements take the array's name; a map's values have no name.
    names = list(segments)
    while names and names[-1] == ELEMENTS:
        names.pop()
    if not names or names[-1] == MAP_VALUES:
        return None
    if "string" in types:
        data_type = "VARCHAR"
    elif "number" in types:
        data_type = "DOUBLE"
    elif "boolean" in types:
        data_type = "BOOLEAN"
    else:
        return None
    flag, _ = classify_pii(names[-1].removeprefix(KEY), data_type)
    return None if flag is None else flag.model_dump(mode="json")
