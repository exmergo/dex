"""``maintain shape``: what moved in the shape of a JSON column since the baseline.

A table that holds each record as JSON text never changes its columns, so the schema
axis sees nothing when the source adds a field, drops one or turns a number into a
string. This axis pins what ``explore shape`` reads (paths, types and presence, never a
value) for each column the project declares (:mod:`..payload_columns`), and compares.

**A path is judged against what holds it.** Its share is the rows holding it over the
rows whose parent could have: an object for a field, an array for its elements. So a
change is reported where it happened and not again on every path below.

**The rows added since the baseline are judged too.** An append-only table keeps every
old row, so a field its source stopped sending never leaves the column, and neither does
a type it stopped sending there. The pinned counts taken from the current ones say what
the added rows hold, of each path and of each type at it. A table that is not
declared a raw log may have been rewritten instead, where the same subtraction is
noise, so there the shortfall also has to be larger than sampling explains.

**A map's keys are never compared.** What the baseline holds as a map is read as one,
and an object that became one since has its pinned keys merged before comparing.

**A path that could have been missed is not evidence.** A sample, or the cap on paths,
can hide one: it is counted as unchecked and not reported.
"""

from __future__ import annotations

import math
from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, Field

from ..adapters.json_shape import (
    ELEMENTS,
    MAP_VALUES,
    ROW_LIMIT,
    JsonShapeStatement,
    decode_path,
    encode_path,
)
from ..cache import match_identifier
from ..errors import ShapeRefusedError
from ..explore.json_shape import (
    SCAN_TIMEOUT_SECONDS,
    ShapeLimits,
    ShapeRead,
    check_column_type,
    parse_path,
    price,
    probe,
    probe_price,
    render_path,
    settle,
)
from ..payload_columns import DeclaredPayload
from .drift_codes import DriftCode

if TYPE_CHECKING:
    from .drift import DriftFinding

AXIS = "shape"
CODES = frozenset(
    {
        DriftCode.PAYLOAD_PATH_ADDED,
        DriftCode.PAYLOAD_PATH_DROPPED,
        DriftCode.PAYLOAD_PATH_RETYPED,
        DriftCode.PAYLOAD_PATH_PRESENCE_FELL,
    }
)

#: How many rows a path has to be missing from, going by its earlier share, before its
#: absence says anything: about one chance in 20,000 of missing by luck.
MIN_EXPECTED = 10
#: The same for a share that halved, which takes more rows to tell from luck.
MIN_EXPECTED_FALL = 50
FALL = 0.5
#: Standard deviations a shortfall has to exceed on a table that may be rewritten.
_NOISE = 4.0
#: Paths a finding lists below its own before counting the rest.
PATHS_LISTED = 50

Path = tuple[str, ...]

# Why a declared column was not compared, or not pinned.
RELATION_NOT_RESOLVED = "relation_not_resolved"
INVALID_DECLARATION = "invalid_declaration"
UNSUPPORTED = "unsupported_on_connector"
COLUMN_NOT_FOUND = "column_not_found"
COLUMNS_UNREADABLE = "columns_unreadable"
BUDGET_EXHAUSTED = "budget_exhausted"
NOT_CONFIRMED = "not_confirmed"
OVER_CEILING = "over_ceiling"
QUERY_REFUSED = "query_refused"
NO_DOCUMENTS = "no_documents"
CONNECTION_UNAVAILABLE = "connection_unavailable"
METADATA_BILLED = "metadata_read_billed"

#: Reasons worded by the warehouse or the project, which can quote what they read.
_QUOTED = frozenset({COLUMNS_UNREADABLE, INVALID_DECLARATION, QUERY_REFUSED})


class PathShape(BaseModel):
    """One path: the rows holding it, and the rows holding each JSON type there."""

    present: int
    types: dict[str, int] = Field(default_factory=dict)
    #: The rows that could have held it when it was measured. ``None`` reads it off the
    #: parent beside it; set where the path was accepted apart from its parent.
    of: int | None = None
    #: The share new rows are expected to hold it in, where that is known to differ
    #: from ``present`` over ``of``: a field accepted as stopped is still in every old
    #: row.
    rate: float | None = None
    #: The types accepted as no longer sent. Every old row still holds them, and no new
    #: row is expected to.
    stopped: list[str] = Field(default_factory=list)
    #: The rows added since the pin before a change accepted here, of those that could
    #: hold the path, and how many of them hold each type. They say how often a type
    #: arrives now, which the rows from before the change do not.
    arrived_of: int = 0
    arrived: dict[str, int] = Field(default_factory=dict)


class PayloadShape(BaseModel):
    """The shape of one column at one time. Holds names, types and counts: no value.

    ``depth``, ``max_paths`` and ``map_keys`` are the limits it was read with, and a
    check reads with the same, so a limit that changed is not drift.
    """

    relation: str
    column: str
    measured_at: str
    limits: dict[str, int]
    counts: dict[str, int]
    sample_percent: float | None = None
    #: The objects the cap on keys made maps.
    maps: list[str] = Field(default_factory=list)
    #: The depth from which a path may be missing because of the cap on paths.
    cut_from_depth: int | None = None
    paths: dict[str, PathShape] = Field(default_factory=dict)
    #: Each path accepted on its own since ``measured_at``, and when it was measured.
    accepted: dict[str, str] = Field(default_factory=dict)

    @property
    def key(self) -> tuple[str, str]:
        return self.relation, self.column

    def documents(self) -> int:
        """Rows that hold something meant to be JSON."""

        return self.counts.get("valid", 0) + self.counts.get("invalid", 0)

    def tree(self) -> dict[Path, PathShape]:
        return {parse_path(text): entry for text, entry in self.paths.items()}


def from_read(
    relation: str, column: str, read: ShapeRead, limits: ShapeLimits
) -> PayloadShape:
    """One settled read, with every path it returned."""

    counts: dict[str, int] = {}
    nodes: dict[str, PathShape] = {}
    total, deepest = 0, 0
    for row in read.rows:
        total = int(row["total_paths"])
        if row["tag"] == "s":
            counts[row["path"]] = int(row["n"])
        elif row["tag"] == "n":
            entry = nodes.setdefault(row["path"], PathShape(present=0))
            if row["type"] == "*":
                entry.present = int(row["n"])
                deepest = max(deepest, int(row["depth"]))
            else:
                entry.types[row["type"]] = int(row["n"])
    return PayloadShape(
        relation=relation,
        column=column,
        measured_at=datetime.now(UTC).isoformat(),
        limits={
            "depth": limits.depth,
            "max_paths": limits.max_paths,
            "map_keys": limits.map_keys,
        },
        counts=counts,
        sample_percent=read.sample_percent,
        maps=sorted(render_path(decode_path(p)) for p in read.map_parents),
        # Shallowest first, so what the row limit cut is at the last depth or below.
        cut_from_depth=deepest if total > len(nodes) else None,
        paths={
            render_path(segments): nodes[encoded]
            for segments, encoded in sorted((decode_path(p), p) for p in nodes)
        },
    )


def capped(shape: PayloadShape) -> PayloadShape:
    """``shape`` with at most ``max_paths`` paths, the shallowest, as a baseline
    holds it."""

    limit = shape.limits["max_paths"]
    if len(shape.paths) <= limit:
        return shape
    ordered = sorted(shape.tree(), key=lambda p: (len(p), p))
    kept = {render_path(p) for p in ordered[:limit]}
    return shape.model_copy(
        update={
            "paths": {t: e for t, e in shape.paths.items() if t in kept},
            "cut_from_depth": len(ordered[limit]),
        }
    )


# --- comparing two --------------------------------------------------------------------


@dataclass
class Change:
    """One change, at the outermost path it explains."""

    code: DriftCode
    path: Path
    severity: str
    before: PathShape | None
    after: PathShape | None
    rows_before: int
    rows_after: int
    #: The paths below that came or went with it.
    below: list[Path] = field(default_factory=list)
    basis: Literal["column", "added_rows"] = "column"
    expected: float | None = None
    #: What the rows added since show, whatever the finding rests on.
    added: _Added | None = None
    #: A type stopped and fewer rows hold the path as well.
    presence_fell: bool = False


@dataclass
class _Added:
    """What the rows added since the baseline hold at one path."""

    #: How many were added, of those that could hold the path.
    rows: int
    #: How many of them hold it, and how many would have at its earlier share.
    held: int
    expected: float
    dropped: bool = False
    fell: bool = False
    #: Its stop was accepted, and some of the added rows hold it.
    returned: bool = False
    #: Each type none of them hold, and how many would have.
    stopped: dict[str, float] = field(default_factory=dict)
    #: None of them hold anything but ``null`` there.
    only_null: bool = False


@dataclass
class Comparison:
    changes: list[Change]
    #: Paths only one side holds, where the other could have missed them.
    unchecked: int = 0
    #: Objects that became maps, whose pinned keys were merged.
    became_maps: list[str] = field(default_factory=list)


def _kinds(entry: PathShape) -> set[str]:
    return {name for name, rows in entry.types.items() if rows and name != "null"}


def _enough(expected: float) -> bool:
    """Whether ``expected`` reaches ``MIN_EXPECTED``. It is a share times a count, and
    rounding can leave exactly ten a hair below."""

    return expected >= MIN_EXPECTED or math.isclose(expected, MIN_EXPECTED)


def _type_share(entry: PathShape, kind: str, rate: float, rows: int) -> float:
    """The share of new rows expected to hold ``kind``. ``rate`` is the share expected
    to hold the path, and ``rows`` how many could hold it when ``entry`` was pinned."""

    if entry.arrived_of >= MIN_EXPECTED and entry.arrived.get(kind):
        share = entry.arrived[kind] / entry.arrived_of
    elif entry.rate is not None:
        share = rate * entry.types[kind] / max(entry.present, 1)
    else:
        # Nothing was accepted, or too few rows were added since to hold a rare type.
        share = entry.types[kind] / max(rows, 1)
    return min(share, 1.0)


def _gain(was: PathShape, now: PathShape, kind: str) -> int:
    """How many more rows hold ``kind`` now."""

    return now.types.get(kind, 0) - was.types.get(kind, 0)


def _accounted(was: PathShape, now: PathShape) -> bool:
    """Whether the counts say which types the added rows hold. Each added row that holds
    the path holds a type there, so where the types grew by fewer rows than the path
    did, old rows were rewritten."""

    grew = sum(max(_gain(was, now, kind), 0) for kind in now.types)
    return 0 <= now.present - was.present <= grew


def _container(child: Path) -> str:
    return "array" if child[-1] == ELEMENTS else "object"


def _holders(shape: PayloadShape, tree: Mapping[Path, PathShape], path: Path) -> int:
    """The rows that could hold ``path``."""

    entry = tree.get(path)
    if entry is not None and entry.of is not None:
        return entry.of
    if not path:
        return shape.documents()
    parent = tree.get(path[:-1])
    return parent.types.get(_container(path), 0) if parent is not None else 0


def _below(tree: Iterable[Path], path: Path) -> list[Path]:
    return sorted(p for p in tree if len(p) > len(path) and p[: len(path)] == path)


def _merged(
    pinned: PayloadShape, current: PayloadShape, maps: Iterable[str] | None = None
) -> dict[Path, PathShape]:
    """``pinned``'s paths with the keys of every object that has become a map since
    merged, as the current read merges them, or only of those in ``maps``."""

    tree = pinned.tree()
    now = current.tree()
    became = set(current.maps) - set(pinned.maps) if maps is None else set(maps)
    for text in sorted(became, key=len):
        parent = parse_path(text)
        size = len(parent)
        merged: dict[Path, PathShape] = {}
        for path in _below(tree, parent):
            entry = tree.pop(path)
            under = (*parent, MAP_VALUES, *path[size + 1 :])
            held = merged.setdefault(under, PathShape(present=0))
            for name, rows in entry.types.items():
                held.types[name] = held.types.get(name, 0) + rows
        for path, entry in merged.items():
            # How many rows held any of the keys was never counted, so the merged
            # path starts from the current count: only its types can have moved.
            after = now.get(path)
            entry.present = after.present if after else max(entry.types.values())
            entry.of = _holders(current, now, path)
        tree.update(merged)
    return tree


def _could_miss(
    shape: PayloadShape,
    tree: Mapping[Path, PathShape],
    path: Path,
    share: float,
) -> bool:
    """Whether ``shape`` could hold ``path`` in the warehouse and not list it."""

    if shape.cut_from_depth is not None and len(path) >= shape.cut_from_depth:
        return True
    return (
        shape.sample_percent is not None
        and share * _holders(shape, tree, path) < MIN_EXPECTED
    )


def _sampled(pinned: PayloadShape, current: PayloadShape) -> bool:
    """Whether either reading is a sample, so that a count that moved between them does
    not say how many rows were added."""

    return pinned.sample_percent is not None or current.sample_percent is not None


def compare(
    pinned: PayloadShape, current: PayloadShape, *, append_only: bool = False
) -> Comparison:
    """What moved between two readings of one column taken with the same limits."""

    before, after = _merged(pinned, current), current.tree()
    out = Comparison([], became_maps=sorted(set(current.maps) - set(pinned.maps)))
    sampled = _sampled(pinned, current)

    def share(shape: PayloadShape, tree: dict[Path, PathShape], path: Path) -> float:
        holders = _holders(shape, tree, path)
        return tree[path].present / holders if holders else 1.0

    def change(code: DriftCode, path: Path, severity: str, **fields: Any) -> None:
        out.changes.append(
            Change(
                code,
                path,
                severity,
                before.get(path),
                after.get(path),
                _holders(pinned, before, path),
                _holders(current, after, path),
                **fields,
            )
        )

    def visit(path: Path) -> None:
        was, now = before.get(path), after.get(path)
        if was is None and now is not None:
            if _could_miss(pinned, before, path, share(current, after, path)):
                out.unchecked += 1
            else:
                change(
                    DriftCode.PAYLOAD_PATH_ADDED,
                    path,
                    "low",
                    below=_below(after, path),
                )
            return
        if now is None and was is not None:
            if path and path[-1] == MAP_VALUES:
                return  # a map with no key left; its keys are not compared
            if _could_miss(current, after, path, _rate(was, before, path)):
                out.unchecked += 1
            else:
                change(
                    DriftCode.PAYLOAD_PATH_DROPPED,
                    path,
                    "high",
                    below=_below(before, path),
                )
            return
        if was is None or now is None:
            return
        gained, lost = _kinds(now) - _kinds(was), _kinds(was) - _kinds(now)
        if sampled:
            gained = {
                k
                for k in gained
                if was.present * now.types[k] / max(now.present, 1) >= MIN_EXPECTED
            }
            lost = {
                k
                for k in lost
                if now.present * was.types[k] / max(was.present, 1) >= MIN_EXPECTED
            }
        settled: set[Path] = set()
        if gained or lost:
            # What a container that came or went took with it is this change.
            for tree, other, moved in (
                (after, before, gained),
                (before, after, lost),
            ):
                settled |= {
                    p
                    for p in _below(tree, path)
                    if p not in other and _container(p[: len(path) + 1]) in moved
                }
            change(
                DriftCode.PAYLOAD_PATH_RETYPED,
                path,
                # A first value where only null had been breaks nothing that reads it.
                "low"
                if not _kinds(was)
                else ("high" if gained or not _kinds(now) else "medium"),
                below=sorted(settled),
                added=since(path, was, now),
            )
        else:
            counts(path, was, now)
        children = {
            p[: len(path) + 1]
            for tree in (before, after)
            for p in _below(tree, path)
            if p not in settled
        }
        for child in sorted(children):
            visit(child)

    def _rate(was: PathShape, tree: Mapping[Path, PathShape], path: Path) -> float:
        if was.rate is not None:
            return was.rate
        holders = _holders(pinned, tree, path)
        return min(was.present / holders, 1.0) if holders else 0.0

    def since(path: Path, was: PathShape, now: PathShape) -> _Added | None:
        """What the rows added since show, or ``None`` where the counts cannot say."""

        if sampled:
            return None
        rate = _rate(was, before, path)
        rows_before = _holders(pinned, before, path)
        rows = _holders(current, after, path) - rows_before
        held = now.present - was.present
        in_map = bool(path) and path[-1] == MAP_VALUES
        if in_map:
            # An empty map holds no value, and which keys a map has is not compared,
            # so its types are judged over the rows that hold a value.
            rate, rows_before, rows = 1.0, was.present, held
        if rows <= 0:
            return None

        def short(share: float, found: int) -> bool:
            """Whether ``found`` is further below ``share`` than chance explains."""

            noise = (
                0.0
                if append_only
                else _NOISE * math.sqrt(2 * rows_before * share * (1 - share))
            )
            return found >= 0 and share * rows - found >= noise

        out = _Added(rows, held, rate * rows)
        if not in_map:
            out.returned = was.rate == 0 and held > 0
            if short(rate, held):
                out.dropped = held == 0 and _enough(out.expected)
                out.fell = (
                    out.expected >= MIN_EXPECTED_FALL and held <= FALL * out.expected
                )
        if held > 0 and _accounted(was, now):
            for kind in sorted(_kinds(was) - set(was.stopped)):
                share = _type_share(was, kind, rate, rows_before)
                if (
                    _gain(was, now, kind) == 0
                    and _enough(share * rows)
                    and short(share, 0)
                ):
                    out.stopped[kind] = share * rows
            out.only_null = all(
                _gain(was, now, kind) <= 0 for kind in _kinds(was) | _kinds(now)
            )
        return out

    def counts(path: Path, was: PathShape, now: PathShape) -> None:
        """A path whose types are the same over the whole column."""

        added = since(path, was, now)
        whole = (
            _rate(was, before, path) * _holders(current, after, path)
            if added is None
            else was.present + added.expected
        )
        fell = (
            path[-1:] != (MAP_VALUES,)
            and whole >= MIN_EXPECTED_FALL
            and now.present <= FALL * whole
        )
        if added is not None:
            found: tuple[DriftCode, str, float | None] | None = None
            if added.dropped:
                found = DriftCode.PAYLOAD_PATH_DROPPED, "high", added.expected
            elif added.returned:
                found = DriftCode.PAYLOAD_PATH_ADDED, "low", None
            elif added.stopped:
                found = (
                    DriftCode.PAYLOAD_PATH_RETYPED,
                    "high" if added.only_null else "medium",
                    # An array can hold two types in one row, which is one row.
                    min(
                        sum(added.stopped.values()),
                        max(added.expected, *added.stopped.values()),
                    ),
                )
            elif added.fell:
                found = DriftCode.PAYLOAD_PATH_PRESENCE_FELL, "medium", added.expected
            if found is not None:
                code, severity, expected = found
                change(
                    code,
                    path,
                    severity,
                    basis="added_rows",
                    expected=expected,
                    added=added,
                    presence_fell=bool(added.stopped) and (added.fell or fell),
                )
                return
        if fell:
            change(DriftCode.PAYLOAD_PATH_PRESENCE_FELL, path, "medium", expected=whole)

    if before or after:
        visit(())
    return out


def findings(
    comparison: Comparison, shape: PayloadShape, *, sampled: bool
) -> list[DriftFinding]:
    """Each change as a finding. Its identity is the relation, the column and the
    path."""

    from .drift import DriftFinding

    out: list[DriftFinding] = []
    where = f"{shape.relation}.{shape.column}"
    for change in comparison.changes:
        path = render_path(change.path)
        data: dict[str, Any] = {
            "path": path,
            "basis": change.basis,
            "rows_before": change.rows_before,
            "rows_after": change.rows_after,
            "present_before": change.before.present if change.before else 0,
            "present_after": change.after.present if change.after else 0,
            "types_before": dict(change.before.types) if change.before else {},
            "types_after": dict(change.after.types) if change.after else {},
        }
        if change.expected is not None:
            data["expected"] = round(change.expected)
        if change.basis == "added_rows" and change.code is (
            DriftCode.PAYLOAD_PATH_RETYPED
        ):
            data["types_stopped"] = {
                kind: round(rows)
                for kind, rows in (change.added.stopped if change.added else {}).items()
            }
        if change.below:
            data["paths_below"] = [render_path(p) for p in change.below[:PATHS_LISTED]]
            data["paths_below_count"] = len(change.below)
        out.append(
            DriftFinding.builtin(
                axis=AXIS,
                code=change.code,
                identifier=shape.relation,
                column=shape.column,
                severity=change.severity,
                exact=change.basis == "column" and not sampled,
                detail=_detail(change, path, where),
                data=data,
            )
        )
    return out


def _detail(change: Change, path: str, where: str) -> str:
    more = f", with {len(change.below)} path(s) below it" if change.below else ""

    def kinds(entry: PathShape | None) -> str:
        return " and ".join(sorted(_kinds(entry) if entry else ())) or "null only"

    if change.basis == "added_rows" and change.added is not None:
        added = change.added
        rows = f"of the {added.rows} row(s) added since the baseline"
        if change.code is DriftCode.PAYLOAD_PATH_ADDED:
            return (
                f"{path} in {where} is back after its stop was accepted: {added.held} "
                f"{rows} hold it"
            )
        about = f"where about {round(change.expected or 0)} would have"
        if change.code is DriftCode.PAYLOAD_PATH_RETYPED:
            only = ", and those that hold the path hold only null"
            fell = (
                f". Presence fell as well: {added.held} of them hold the path, where "
                f"about {round(added.expected)} would have"
            )
            return (
                f"{path} in {where}: none {rows} hold {' or '.join(added.stopped)} "
                f"there, {about}{only if added.only_null else ''}"
                f"{fell if change.presence_fell else ''}"
            )
        return f"{path} in {where}: {added.held or 'none'} {rows} hold it, {about}"
    if change.code is DriftCode.PAYLOAD_PATH_ADDED:
        return f"{path} is new in {where} ({kinds(change.after)}{more})"
    if change.code is DriftCode.PAYLOAD_PATH_RETYPED:
        return (
            f"{path} in {where} was {kinds(change.before)} and is now "
            f"{kinds(change.after)}"
        )
    if change.code is DriftCode.PAYLOAD_PATH_DROPPED:
        if not change.path:
            return f"no row of {where} holds a JSON document any more"
        return f"{path} is gone from {where} (was {kinds(change.before)}{more})"
    return (
        f"{path} in {where} is held by {change.after.present if change.after else 0} "
        f"row(s), where about {round(change.expected or 0)} would have"
    )


# --- moving a baseline ----------------------------------------------------------------


def _carry(
    kept: PathShape,
    was: PathShape,
    now: PathShape,
    rows: tuple[int, int],
    added: _Added | None,
    *,
    in_map: bool,
    sampled: bool,
) -> None:
    """Put on ``kept``, the new entry of one path, what the earlier baseline and the
    rows added since say of the rows to come. Its counts alone would say that what
    stopped stopped again as soon as the table grew. ``rows`` is how many could hold
    the path, then and now. Where either reading is ``sampled``, the counts do not say
    what was added, and what was accepted is kept as it was."""

    if sampled:
        if was.rate is not None:
            # No more than the share of the whole column, or a fall accepted from a
            # sample would be reported again.
            kept.rate = min(was.rate, now.present / max(rows[1], 1))
        kept.stopped = sorted(set(was.stopped) & _kinds(now))
        kept.arrived_of, kept.arrived = was.arrived_of, dict(was.arrived)
        return
    more, held = rows[1] - rows[0], now.present - was.present
    if added is not None and (added.dropped or added.fell):
        kept.rate = held / more
    elif added is not None and added.returned:
        # The rows since say how often it comes now, unless that is above its share of
        # the whole column, which a few rows are too few to show.
        rate = held / more
        kept.rate = rate if rate < now.present / rows[1] else None
    elif was.rate is not None and (more <= 0 or 0 <= held <= 2 * was.rate * more):
        # Kept until the rows added since say the field came back.
        kept.rate = was.rate
    stopped = {*was.stopped, *(added.stopped if added is not None else ())}
    if was.rate == 0:
        stopped |= _kinds(was)
    kept.stopped = sorted(
        kind
        for kind in stopped & _kinds(now)
        if _gain(was, now, kind) <= 0 and kept.rate != 0
    )
    changed = added is not None and (
        added.dropped or added.fell or added.returned or added.stopped
    )
    if not changed and not was.arrived_of:
        return
    # The rows that hold a value, for the values of a map, as the types are judged.
    of = held if in_map else more
    if of >= 0 and _accounted(was, now):
        # Counted from the last change on, so that many small pins add up.
        kept.arrived_of = of + (0 if changed else was.arrived_of)
        kept.arrived = {
            kind: n
            for kind in sorted(now.types)
            if (
                n := max(_gain(was, now, kind), 0)
                + (0 if changed else was.arrived.get(kind, 0))
            )
        }
    elif kept.stopped or kept.rate is not None:
        kept.arrived_of, kept.arrived = was.arrived_of, dict(was.arrived)


def repinned(
    pinned: PayloadShape | None, current: PayloadShape, *, append_only: bool = False
) -> PayloadShape:
    """``current`` as the new baseline of its column.

    A field its source stopped sending is still in every old row, and so is a type it
    stopped sending there. What the earlier baseline shows about the rows since is kept
    with it.
    """

    new = capped(current).model_copy(deep=True)
    if pinned is None:
        return new
    before = pinned.tree()
    now = current.tree()
    changes = {
        c.path: c for c in compare(pinned, current, append_only=append_only).changes
    }
    for path, was in before.items():
        kept, after = new.paths.get(render_path(path)), now.get(path)
        if kept is None or after is None:
            continue
        change = changes.get(path)
        _carry(
            kept,
            was,
            after,
            (_holders(pinned, before, path), _holders(current, now, path)),
            change.added if change is not None else None,
            in_map=path[-1:] == (MAP_VALUES,),
            sampled=_sampled(pinned, current),
        )
    return new


def accept(
    pinned: PayloadShape,
    current: PayloadShape,
    paths: Collection[str],
    *,
    append_only: bool = False,
) -> PayloadShape:
    """``pinned`` with the change at each of ``paths`` accepted as ``current`` has it,
    and every other path left as it was."""

    changes = {
        render_path(c.path): c
        for c in compare(pinned, current, append_only=append_only).changes
    }
    # Only a map an accepted path is in is accepted with it. Any other object that
    # became one keeps its keys here, and the next check says again that it did.
    touched = {
        moved
        for text in paths
        if (change := changes.get(text)) is not None
        for moved in (change.path, *change.below)
    }
    maps = {
        text
        for text in set(current.maps) - set(pinned.maps)
        for parent in (parse_path(text),)
        if any(p[: len(parent)] == parent for p in touched)
    }
    tree = _merged(pinned, current, maps)
    now = current.tree()
    new = pinned.model_copy(deep=True)
    for text in sorted(paths):
        change = changes.get(text)
        if change is None:
            continue
        path = change.path
        new.accepted[text] = current.measured_at
        # The children that stay are still measured against their parent as it was.
        for child in {p for p in tree if len(p) == len(path) + 1 and p[:-1] == path}:
            entry = tree[child].model_copy()
            if entry.of is None:
                entry.of = _holders(pinned, tree, child)
            tree[child] = entry
        for moved in (path, *change.below):
            if moved in now:
                tree[moved] = now[moved].model_copy(deep=True)
            else:
                tree.pop(moved, None)
        if path in now:
            tree[path].of = _holders(current, now, path)
            if change.before is not None:
                _carry(
                    tree[path],
                    change.before,
                    now[path],
                    (change.rows_before, change.rows_after),
                    change.added,
                    in_map=path[-1:] == (MAP_VALUES,),
                    sampled=_sampled(pinned, current),
                )
    new.maps = sorted({*pinned.maps, *maps})
    new.paths = {render_path(p): tree[p] for p in sorted(tree)}
    return new


# --- the columns, and reading them ----------------------------------------------------


@dataclass
class Watched:
    """One declared column, resolved against the warehouse."""

    declared: DeclaredPayload
    relation: str | None = None
    #: The column's spelling in the catalog, once read.
    column: str = ""
    meta: Any = None
    #: Every column of the relation, as the catalog spells them.
    columns: tuple[str, ...] = ()
    limits: ShapeLimits = field(default_factory=ShapeLimits)
    known: tuple[str, ...] = ()
    estimate: float = 0.0
    #: What the read said of itself, such as a sample it could not take.
    notes: tuple[str, ...] = ()
    record: dict[str, Any] = field(default_factory=dict)

    @property
    def key(self) -> tuple[str, str]:
        return self.relation or "", self.column


def _resolve(declared: DeclaredPayload, live: Sequence[str]) -> str | None:
    from .raw_logs import resolve

    if declared.relation is not None and "." in declared.relation:
        return resolve(declared.relation, live)
    if declared.kind == "source":
        return None  # its schema is decided when dbt renders it
    # A model no manifest resolves, by the name dbt would build it under.
    name = declared.relation or declared.declared_on
    found = match_identifier(name, list(live))
    return found[0] if len(found) == 1 else None


def held(
    shapes: Iterable[PayloadShape], relation: str, column: str
) -> PayloadShape | None:
    for shape in shapes:
        if shape.relation == relation and shape.column.lower() == column.lower():
            return shape
    return None


class ShapeReads:
    """The declared columns of one command: which can be read, what that costs, and
    the reads themselves. ``records`` says what became of each one.

    ``pinned`` is the baseline's shapes. A check (``pinning`` false) reads only what
    has one, with the limits it was pinned with; a snapshot reads every column with
    the limits declared now.
    """

    def __init__(
        self,
        declared: Sequence[DeclaredPayload],
        pinned: Sequence[PayloadShape],
        *,
        pinning: bool,
        values_free: bool = False,
    ) -> None:
        self.columns = [Watched(d, column=d.column) for d in declared]
        self.pinned = list(pinned)
        self.pinning = pinning
        self.values_free = values_free
        self.jobs: list[Watched] = []
        self.read: dict[tuple[str, str], PayloadShape] = {}
        self._adapter: Any = None

    @property
    def records(self) -> list[dict[str, Any]]:
        return [c.record for c in self.columns if c.record]

    def compared(self) -> bool:
        return any(r["status"] == "compared" for r in self.records)

    def baseline(self, watched: Watched) -> PayloadShape | None:
        return held(self.pinned, watched.relation or "", watched.column)

    def settle_record(
        self, watched: Watched, status: str, code: str | None = None, why: str = ""
    ) -> None:
        """What became of one column. A pinned one a snapshot did not read is
        ``carried_forward``, whatever the reason."""

        if self.values_free and code in _QUOTED:
            why = "detail withheld in values-free mode"
        pinned = self.baseline(watched)
        if self.pinning and status == "unchecked":
            status = "carried_forward" if pinned is not None else "not_pinned"
        record: dict[str, Any] = {
            "relation": watched.relation,
            "column": watched.column,
            "declared_on": watched.declared.declared_on,
            "declared_by": watched.declared.declared_by,
            "status": status,
        }
        if code is not None:
            record |= {"reason_code": code, "reason": why}
        if pinned is not None and status != "pinned":
            record["pinned_at"] = pinned.measured_at
        watched.record = record

    def prepare(
        self, adapter: Any, live: Sequence[str], scope: set[str] | None = None
    ) -> None:
        """Resolve each column and price its first read. Metadata and dry runs."""

        self._adapter = adapter
        chosen: dict[tuple[str, str], Watched] = {}
        for watched in self.columns:
            watched.relation = _resolve(watched.declared, live)
            if scope is not None and watched.relation not in scope:
                continue
            # Two declarations can name one relation; it is read once.
            name = watched.relation or watched.declared.declared_on
            first = chosen.setdefault((name, watched.column.lower()), watched)
            first.declared.append_only |= watched.declared.append_only
        self.columns = list(chosen.values())
        for watched in self.columns:
            self._prepare(watched)

    def unreachable(self, why: str, code: str = CONNECTION_UNAVAILABLE) -> None:
        """No connection: nothing is read, and what is pinned is matched to its
        declaration by the baseline's own names."""

        for watched in self.columns:
            watched.relation = _resolve(
                watched.declared, [shape.relation for shape in self.pinned]
            )
            self.settle_record(watched, "unchecked", code, why)

    def _prepare(self, watched: Watched) -> None:
        from ..guards.cost_guard import CostGuardError
        from .declared_facts import _refusal

        adapter, declared = self._adapter, watched.declared

        def refuse(code: str, why: str) -> None:
            self.settle_record(watched, "unchecked", code, why)

        if declared.problem is not None:
            return refuse(INVALID_DECLARATION, declared.problem)
        if watched.relation is None:
            return refuse(
                RELATION_NOT_RESOLVED,
                f"no one relation in the warehouse read is {declared.declared_on}",
            )
        if not callable(getattr(adapter, "json_shape_statement", None)):
            return refuse(
                UNSUPPORTED, f"the shape of a JSON column is not read on {adapter.name}"
            )
        try:
            columns = self._catalog(watched.relation)
        except CostGuardError:
            raise
        except Exception as exc:
            return refuse(COLUMNS_UNREADABLE, _refusal(exc))
        watched.columns = tuple(c.name for c in columns)
        meta = next((c for c in columns if c.name == declared.column), None) or next(
            (c for c in columns if c.name.lower() == declared.column.lower()), None
        )
        if meta is None:
            return refuse(
                COLUMN_NOT_FOUND, f"{watched.relation} has no column {declared.column}"
            )
        watched.meta, watched.column = meta, meta.name
        try:
            check_column_type(adapter, meta.name, meta.data_type)
        except ShapeRefusedError as exc:
            return refuse(exc.reason_code, str(exc))
        watched.limits = ShapeLimits(**declared.limits)
        pinned = self.baseline(watched)
        if not self.pinning:
            if pinned is None:
                return self.settle_record(watched, "not_pinned")
            watched.limits = ShapeLimits(**pinned.limits)
        if pinned is not None and pinned.limits == vars(watched.limits):
            watched.known = tuple(encode_path(parse_path(m)) for m in pinned.maps)
        try:
            sql = self._statement(watched, list(watched.known)).sql
            watched.estimate = price(adapter, sql)
            # Two columns of one table share the statement that sizes it.
            if all(job.relation != watched.relation for job in self.jobs):
                watched.estimate += probe_price(adapter, watched.relation)
        except CostGuardError:
            raise
        except ShapeRefusedError as exc:
            return refuse(exc.reason_code, str(exc))
        except Exception as exc:
            return refuse(QUERY_REFUSED, _refusal(exc))
        self.jobs.append(watched)

    def _catalog(self, relation: str) -> Sequence[Any]:
        table_columns = getattr(self._adapter, "table_columns", None)
        return (
            table_columns(relation)
            if table_columns
            else self._adapter.table_metadata(relation)[1]
        )

    def _statement(self, watched: Watched, parents: list[str]) -> JsonShapeStatement:
        return self._adapter.json_shape_statement(
            watched.relation,
            watched.meta,
            depth=watched.limits.depth,
            map_parents=parents,
            key_cap=watched.limits.map_keys,
            limit=ROW_LIMIT,
        )

    def cost(self) -> tuple[float, dict[str, float]]:
        per_table: dict[str, float] = {}
        for job in self.jobs:
            name = f"{job.relation} ({job.column} shape)"
            per_table[name] = per_table.get(name, 0.0) + job.estimate
        return sum(per_table.values()), per_table

    def decline(self, code: str, why: str) -> None:
        """Leave every read that was priced unmade."""

        for job in self.jobs:
            self.settle_record(job, "unchecked", code, why)
        self.jobs = []

    def compared_shapes(self) -> list[PayloadShape]:
        """The readings a comparison was made on. One that settled nothing must not
        stand in for the reading an open finding was made on."""

        return [
            self.read[c.key]
            for c in self.columns
            if c.record.get("status") == "compared" and c.key in self.read
        ]

    def run(self, command: str, *, reserved: float = 0.0) -> None:
        """Read each column. The first read of each was admitted with the command; one
        a map needs after it runs inside the same budget, and a column whose read does
        not fit is left out whole. ``reserved`` is what the command was also admitted
        for and has not run yet."""

        from .. import command_args
        from ..guards.cost_guard import CostGuardError
        from .declared_facts import _refusal

        adapter = self._adapter
        short: list[int] = []

        def execute(sql: str) -> list[list[Any]]:
            return adapter.run_query(
                sql, max_rows=ROW_LIMIT, timeout_seconds=SCAN_TIMEOUT_SECONDS
            ).cells

        def admit(sql: str, _number: int) -> bool:
            def hint(cost: float, paradigm: str, budget: int) -> str:
                short.append(budget)
                return f"--budget {budget} covers it"

            return (
                command_args.phase_handshake(
                    command,
                    adapter,
                    price(adapter, sql) + waiting,
                    phase="map_values",
                    hint=hint,
                )
                is None
            )

        # What the scans still to come were admitted for: an extra read is priced on
        # top of it, or it would spend what they need.
        waiting = reserved + sum(job.estimate for job in self.jobs)
        for job in self.jobs:
            waiting -= job.estimate
            try:
                probe(adapter, job.relation or "")
                read = settle(
                    partial(self._statement, job),
                    execute,
                    admit,
                    job.limits,
                    job.known,
                )
            except CostGuardError as exc:
                self.settle_record(job, "unchecked", BUDGET_EXHAUSTED, str(exc))
                continue
            except Exception as exc:
                self.settle_record(job, "unchecked", QUERY_REFUSED, _refusal(exc))
                continue
            if read is None:
                self.settle_record(
                    job,
                    "unchecked",
                    BUDGET_EXHAUSTED,
                    "an object has more keys than map_keys, and the shape of its "
                    "values takes one more read than the budget holds; re-run with "
                    f"--budget {short[-1]}"
                    if short
                    else "the budget ran out before the column was read",
                )
                continue
            shape = from_read(job.relation or "", job.column, read, job.limits)
            job.notes = read.notes
            self.read[job.key] = shape
            self.settle_record(job, "pinned" if self.pinning else "compared")
            job.record |= {
                "rows": {"read": sum(shape.counts.values()), **shape.counts},
                "path_count": len(shape.paths),
                "scan": {
                    "mode": "full" if read.sample_percent is None else "sample",
                    "sample_percent": read.sample_percent,
                    "reads": read.reads,
                },
                "limits": shape.limits,
            }

    def findings(self) -> list[DriftFinding]:
        """What moved in each column read, and how much of it was judged."""

        out: list[DriftFinding] = []
        for job in self.jobs:
            shape, pinned = self.read.get(job.key), self.baseline(job)
            if shape is None or pinned is None:
                continue
            if not shape.documents() and pinned.documents():
                self.settle_record(
                    job,
                    "unchecked",
                    NO_DOCUMENTS,
                    "the column holds no document now, so no path of it can be judged",
                )
                continue
            comparison = compare(pinned, shape, append_only=job.declared.append_only)
            sampled = (
                pinned.sample_percent is not None or shape.sample_percent is not None
            )
            out.extend(findings(comparison, shape, sampled=sampled))
            job.record["paths_unchecked"] = comparison.unchecked
            if comparison.became_maps:
                job.record["became_maps"] = comparison.became_maps
            declared = vars(ShapeLimits(**job.declared.limits))
            if declared != pinned.limits:
                job.record["limits_changed"] = sorted(
                    name for name in declared if declared[name] != pinned.limits[name]
                )
        return out

    def say(self) -> list[str]:
        """The warnings every report of these columns owes."""

        said: list[str] = []
        for watched in self.columns:
            if not (record := watched.record):
                continue
            where = f"{record['relation'] or record['declared_on']}.{record['column']}"
            said.extend(f"{where}: {note}" for note in watched.notes)
            status = record["status"]
            if status == "not_pinned" and not self.pinning:
                said.append(
                    f"{where}: the shape of this column was never pinned, so nothing "
                    "says whether it changed. `maintain snapshot` pins it"
                )
            elif status == "unchecked" and record["reason_code"] != NOT_CONFIRMED:
                said.append(f"{where}: its shape was not compared: {record['reason']}")
            elif status == "not_pinned" and "reason" in record:
                said.append(f"{where}: its shape was not pinned: {record['reason']}")
            elif status == "carried_forward" and "reason" in record:
                said.append(
                    f"{where}: its shape is still the one pinned at "
                    f"{record['pinned_at']}: {record['reason']}"
                )
            if record.get("became_maps"):
                said.append(
                    f"{where}: {', '.join(record['became_maps'])} now has more than "
                    f"{record['limits']['map_keys']} distinct keys, so it is read as a "
                    "map and what its keys hold is no longer compared key by key. If "
                    "they are field names, declare a higher `map_keys` and pin again"
                )
            if record.get("limits_changed"):
                said.append(
                    f"{where}: declared with another "
                    f"{' and '.join(record['limits_changed'])} than its shape was "
                    "pinned with, and compared with the pinned one; `maintain "
                    "snapshot` pins it with the new one"
                )
        return said


def iter_append_only(
    declared: Iterable[DeclaredPayload], live: Sequence[str]
) -> Iterator[tuple[str, str]]:
    """The relation and column of each payload a raw log names."""

    for entry in declared:
        relation = _resolve(entry, live) if entry.append_only else None
        if relation is not None:
            yield relation, entry.column.lower()
