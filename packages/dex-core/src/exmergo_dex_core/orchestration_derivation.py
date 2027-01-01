"""``dex_schedule.yml`` derived from the declarations (#1723).

The declarations a model carries decide when it runs. This module turns a
project's graph and each model's declared freshness into the entries of
:mod:`.orchestration_schedule`'s version 1 file, and renders them as text that
file's reader loads unchanged. It is pure: no Dagster import, no connection, no
file read. ``transform plan`` gathers what it reads (the graph as the plan
leaves it, the settings, the catalog's partitioning) and writes the result as
an ``orchestration_yml`` edit (:mod:`.transform.orchestration_schedule_plan`).

**The table.**

- ``freshness.deadline``: ``on_cron`` at the deadline less ``deadline_lead``,
  in the deadline's zone, and a ``materialized_by`` policy.
- ``freshness.max_lag``, capture basis: ``on_cron`` at a cadence whose
  largest gap, plus ``lag_margin``, is at most the lag, and a
  ``materialized_within`` policy failing at the lag.
- ``freshness.max_lag``, business basis: a ``materialized_within`` policy
  warning at the lag, and no trigger of its own: ``downstream`` where a model
  below has one, else ``default_schedule`` with ``evidence: default``.
- nothing declared, and a model below has a trigger, one from
  ``default_schedule`` included: ``downstream``.
- nothing declared, and no model below has a trigger: ``on_cron`` from
  ``default_schedule``, with ``evidence: default``.
- a source with ``loaded_at_field``: ``observation``, with a ``probe``.
- a source without one: no entry, and a note naming the cron its nearest
  consumer runs on.
- ``partitions`` on an incremental model (#1738): carried onto its entry as
  declared, whatever its trigger; the component builds it partitioned.

**Deadlines.** The trigger keeps the deadline's minute and takes its days
shifted when the lead crosses midnight (a 01:00 weekday deadline with a 2h lead
triggers ``0 23 * * 0-4``); the policy keeps the declared days. Where the hour
before the deadline, ``[deadline - lead, deadline]``, holds a change of the
clocks in the deadline's zone on any applicable day of the coming year,
``lower_bound_delta`` is the lead plus the zone's largest shift over that year
(an hour in Europe/Rome, 30 minutes on Lord Howe Island, nothing in UTC). A
``lower_bound_delta`` longer than the deadline's smallest interval between
ticks, or under a minute, is refused naming the model, since Dagster refuses it
when the code location loads.

**Ticks Dagster cannot place.** Dagster ticks a cron at a local time the clocks
skip at the first time after the gap, and a time that happens twice once, at
the second. A deadline or a trigger at such a time gets a note saying so.

**Lags** (the issue's comment of 2026-12-05). A capture lag's cadence is the
longest a cron can keep regular whose largest gap between ticks, plus
``orchestration.lag_margin``, is at most the lag, in ``default_schedule``'s
zone; a cadence of several hours, or a day, stretches by that zone's largest
shift when the clocks change, so the shift is part of the gap. What the
cadence leaves the policy is written as ``margin``. A lag no cadence meets
with the margin warns, naming the model, and takes the longest cadence under
the lag. A business lag fails at twice the lag and warns at the lag, as the
schedule file's own example does: Dagster's window takes a ``fail_window`` and
a ``warn_window`` shorter than it.

**One policy per asset.** Of several freshness declarations on one model, the
entry carries the highest-ranked: capture deadline, business deadline, capture
lag, business lag; ties go to the earlier deadline, else the column name. The
rest are listed under ``not_carried``.

**The probe rung.** ``metadata`` where no model below the source carries a
capture-basis policy; else ``pruned`` where the catalog shows the source
partitioned, or clustered first, on its ``loaded_at_field``, and ``scan``
otherwise. A catalog that could not be read, or a connector with no partition
metadata, is ``scan``: the rung is never guessed cheaper than the catalog
shows.

Nothing reads the wall clock: the caller passes the moment the coming year
starts from.
"""

from __future__ import annotations

import functools
import json
import math
import re
from collections.abc import Callable, Generator, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo, available_timezones

import yaml

from .errors import DexError
from .semantic_declarations import normalized_lag

__all__ = [
    "CADENCES",
    "Declared",
    "Derivation",
    "Entry",
    "ModelNode",
    "PartitionReading",
    "ProjectGraph",
    "Settings",
    "SourceNode",
    "derive",
    "render_file",
    "zone_problem",
    "zone_shifts",
]

#: The rank of a freshness declaration: the entry carries the lowest.
_RANK = {
    ("deadline", "capture"): 0,
    ("deadline", "business"): 1,
    ("lag", "capture"): 2,
    ("lag", "business"): 3,
}

#: The cadences a five-field cron keeps regular, shortest first: steps of
#: minutes that divide an hour, steps of hours that divide a day, and a day.
CADENCES: tuple[int, ...] = (
    *(m * 60 for m in (1, 2, 3, 4, 5, 6, 10, 12, 15, 20, 30)),
    *(h * 3600 for h in (1, 2, 3, 4, 6, 8, 12)),
    86400,
)

#: A declaration's weekday, as a cron numbers it (Sunday 0).
_CRON_DAY = {"mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6, "sun": 0}

#: What Dagster refuses in a freshness policy: a window under a minute.
_MINIMUM_WINDOW = 60

#: How far ahead DST transitions are read: the coming year, a leap day included.
_YEAR = timedelta(days=366)

#: A name the schedule file reads unquoted and as itself.
_PLAIN = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_./-]*")


# --- inputs -------------------------------------------------------------------------


@dataclass(frozen=True)
class Declared:
    """One freshness declaration on one column: a deadline or a lag."""

    kind: str  # "deadline" or "lag"
    column: str
    basis: str  # "capture" or "business"
    deadline: tuple[int, int] | None = None
    timezone: str | None = None
    #: The declared days, Monday first, as a declaration stores them; ``None``
    #: is every day.
    days: tuple[str, ...] | None = None
    lag_seconds: int | None = None
    #: The deadline's own lead (#1734), where it declares one; else the
    #: project's ``deadline_lead``.
    lead_seconds: int | None = None

    @property
    def field(self) -> str:
        return "freshness.deadline" if self.kind == "deadline" else "freshness.max_lag"

    @property
    def path(self) -> str:
        """Where it is declared: ``columns.<column>.freshness.deadline``."""

        return f"columns.{self.column}.{self.field}"

    def rank(self) -> tuple[int, int, str]:
        minutes = (
            self.deadline[0] * 60 + self.deadline[1] if self.deadline is not None else 0
        )
        return _RANK[(self.kind, self.basis)], minutes, self.column


@dataclass(frozen=True)
class ModelNode:
    """A model the schedule names: its node id and what it declares."""

    name: str
    declared: tuple[Declared, ...] = ()
    #: The declared ``partitions`` (#1738), its keys in the file's order
    #: (``grain``, ``start``, ``column``), or ``None``.
    partitions: tuple[tuple[str, str], ...] | None = None


@dataclass(frozen=True)
class SourceNode:
    """A source the project reads: ``<source>.<table>``, its ``loaded_at_field``
    and the warehouse relation the catalog is read for."""

    name: str
    loaded_at_field: str | None = None
    relation: str | None = None
    placement_unresolved: bool = False


@dataclass(frozen=True)
class PartitionReading:
    """What the catalog says about a source's partitioning.

    ``status`` is ``read``, ``missing`` (no relation to read, or none found),
    ``outside_allowlist`` (the source allowlist does not reach it, so it was not
    read) or ``unreadable`` (the read failed). ``partition_kind`` is ``column``,
    ``ingestion_time`` or ``None`` (not partitioned); ``clustered_on`` lists the
    clustering columns in order.
    """

    status: str
    partition_kind: str | None = None
    partitioned_on: str | None = None
    clustered_on: tuple[str, ...] = ()


@dataclass(frozen=True)
class ProjectGraph:
    """The project as the plan leaves it: models and sources by node id, and
    each node's children (models only)."""

    models: Mapping[str, ModelNode]
    sources: Mapping[str, SourceNode]
    children: Mapping[str, frozenset[str]]


@dataclass(frozen=True)
class Settings:
    """What the derivation reads from ``.dex/config.yml`` and the connector,
    and the moment the coming year starts from."""

    lead_seconds: int
    default_cron: str
    default_tz: str
    now: datetime
    #: The room a capture lag's cadence leaves for a run's delay (#1723).
    lag_margin_seconds: int = 7200
    #: Whether the connector exposes partitioning in its catalog metadata.
    partition_metadata: bool = False


# --- outputs ------------------------------------------------------------------------


@dataclass
class Entry:
    """One entry of the file, in the order the file writes its keys."""

    kind: str  # "model" or "source"
    name: str
    trigger: str
    cron: str | None = None
    tz: str | None = None
    freshness: tuple[tuple[str, str], ...] | None = None
    partitions: tuple[tuple[str, str], ...] | None = None
    probe: tuple[tuple[str, str], ...] | None = None
    evidence: tuple[tuple[str, str], ...] = ()
    not_carried: tuple[str, ...] = ()

    @property
    def identity(self) -> tuple[str, str]:
        return self.kind, self.name

    @property
    def label(self) -> str:
        return f"{self.kind} {self.name}"

    def lines(self) -> list[str]:
        """The entry as the file writes it, its dash at column 0."""

        out = [f"- {self.kind}: {_scalar(self.name)}", f"  trigger: {self.trigger}"]
        if self.cron is not None:
            out.append(f"  cron: {_yaml_double_quote(self.cron)}")
        if self.tz is not None:
            out.append(f"  tz: {_scalar(self.tz)}")
        if self.freshness is not None:
            out.append("  freshness:")
            out.extend(f"    {key}: {_scalar(value)}" for key, value in self.freshness)
        if self.partitions is not None:
            out.append(f"  partitions: {_flow(self.partitions)}")
        if self.probe is not None:
            out.append(f"  probe: {_flow(self.probe)}")
        if self.evidence:
            out.append(f"  evidence: {_flow(self.evidence)}")
        if self.not_carried:
            listed = ", ".join(_scalar(item) for item in self.not_carried)
            out.append(f"  not_carried: [{listed}]")
        return out

    def row(self) -> dict[str, Any]:
        """The entry as the plan reports it."""

        out: dict[str, Any] = {self.kind: self.name, "trigger": self.trigger}
        if self.cron is not None:
            out["cron"] = self.cron
        if self.tz is not None:
            out["tz"] = self.tz
        if self.freshness is not None:
            out["freshness"] = dict(self.freshness)
        if self.partitions is not None:
            out["partitions"] = dict(self.partitions)
        if self.probe is not None:
            out["probe"] = dict(self.probe)
        out["evidence"] = dict(self.evidence)
        if self.not_carried:
            out["not_carried"] = list(self.not_carried)
        return out


@dataclass
class Derivation:
    """What the declarations give: the entries, and for each what the plan
    reports beside it."""

    entries: list[Entry]
    #: Per entry identity: ``notes`` (said on the row), ``warnings`` (plan
    #: warnings, also on the row) and what the row reports beside the entry.
    rows: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    #: Not about one entry: a source with no entry, a model the file cannot name.
    notes: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    #: Per model whose entry Dagster would refuse, why, naming the model. Such
    #: a model has no entry; whether that refuses the plan is the caller's.
    refused: dict[str, str] = field(default_factory=dict)

    def text(self) -> str:
        return render_file(self.entries)


def render_file(entries: Iterable[Entry]) -> str:
    """A whole schedule file holding ``entries``, LF, as a fresh derivation
    writes it."""

    lines = [
        "# Derived by `dex transform plan` from the models' declarations.",
        "# An entry edited by hand stands: the next plan reports it and derives",
        "# around it.",
        "version: 1",
    ]
    listed = list(entries)
    if not listed:
        lines.append("entries: []")
    else:
        lines.append("entries:")
        for entry in listed:
            lines.extend(f"  {line}" for line in entry.lines())
    return "\n".join(lines) + "\n"


def _yaml_double_quote(value: str) -> str:
    """Double-quoted YAML scalar preserving every code point including non-BMP."""

    out = ['"']
    for ch in value:
        code = ord(ch)
        if code > 0xFFFF:
            # YAML 1.1 rejects JSON's UTF-16 surrogate pairs; use 32-bit \U escapes.
            out.append(f"\\U{code:08x}")
        else:
            out.append(json.dumps(ch)[1:-1])
    out.append('"')
    return "".join(out)


def _scalar(value: str) -> str:
    """``value`` as YAML reads it back as the same text: plain where that is
    safe, else double-quoted (ASCII, YAML-escaped)."""

    if _PLAIN.fullmatch(value) and yaml.safe_load(value) == value:
        return value
    return _yaml_double_quote(value)


def _flow(pairs: tuple[tuple[str, str], ...]) -> str:
    return "{" + ", ".join(f"{key}: {_scalar(value)}" for key, value in pairs) + "}"


# --- time ----------------------------------------------------------------------------


@functools.lru_cache(maxsize=1)
def _listed_zones() -> frozenset[str]:
    return frozenset(available_timezones())


def zone_problem(tz: str) -> str | None:
    """Why the schedule cannot carry ``tz``, or ``None``: a zone is written as
    the IANA database lists it (``Europe/Rome``, ``US/Eastern``), since a name
    one platform's ``zoneinfo`` finds and another's refuses (``europe/rome``
    on a case-insensitive disk) would derive on one and refuse to load on the
    other."""

    if tz in _listed_zones():
        return None
    return (
        f"'{tz}' is not a time zone name as the IANA database lists it; write it "
        "as listed (for example 'Europe/Rome')"
    )


def zone_shifts(tz: str, start: datetime, end: datetime) -> list[tuple[datetime, int]]:
    """Each change of the clocks in ``tz`` in ``(start, end]``: its instant, in
    UTC, and the change of offset in seconds. Read from ``zoneinfo``, so a zone
    whose rules changed (America/Sao_Paulo keeps no DST since 2019) has none."""

    return list(_zone_shifts(tz, start.astimezone(UTC), end.astimezone(UTC)))


@functools.lru_cache(maxsize=64)
def _zone_shifts(
    tz: str, start: datetime, end: datetime
) -> tuple[tuple[datetime, int], ...]:
    zone = ZoneInfo(tz)
    out: list[tuple[datetime, int]] = []
    step = timedelta(hours=1)
    here = start.astimezone(UTC)
    offset = here.astimezone(zone).utcoffset()
    while here < end:
        nxt = min(here + step, end.astimezone(UTC))
        after = nxt.astimezone(zone).utcoffset()
        if after != offset:
            low, high = here, nxt
            while high - low > timedelta(seconds=1):
                mid = low + (high - low) / 2
                if mid.astimezone(zone).utcoffset() == offset:
                    low = mid
                else:
                    high = mid
            assert after is not None and offset is not None  # noqa: S101
            out.append(
                (high.replace(microsecond=0), int((after - offset).total_seconds()))
            )
            offset = after
        here = nxt
    return tuple(out)


def _largest_shift(shifts: list[tuple[datetime, int]]) -> int:
    return max((abs(change) for _, change in shifts), default=0)


@dataclass(frozen=True)
class _Tick:
    """Where Dagster places one tick of a cron at a local time on one date."""

    instant: datetime  # UTC
    placed: str  # "exact", "skipped" (after the gap) or "repeated" (the second)


def _tick(day: date, hour: int, minute: int, tz: str) -> _Tick:
    """The instant Dagster ticks ``hh:mm`` on ``day`` in ``tz``: at the first
    time after the gap where the clocks skip it, and at the second where it
    happens twice."""

    zone = ZoneInfo(tz)
    wall = datetime(day.year, day.month, day.day, hour, minute)
    first = wall.replace(tzinfo=zone, fold=0).astimezone(UTC)
    second = wall.replace(tzinfo=zone, fold=1).astimezone(UTC)
    if first == second:
        return _Tick(first, "exact")
    exists = [
        instant
        for instant in (first, second)
        if instant.astimezone(zone).replace(tzinfo=None) == wall
    ]
    if len(exists) == 2:
        return _Tick(max(exists), "repeated")
    # Skipped: the clocks jumped over it, between the two readings.
    low, high = min(first, second), max(first, second)
    for instant, _change in zone_shifts(tz, low - timedelta(seconds=1), high):
        if low < instant <= high:
            return _Tick(instant, "skipped")
    return _Tick(low, "skipped")  # pragma: no cover - zoneinfo found no change


def _days_field(numbers: Iterable[int] | None) -> str:
    """A cron day-of-week field: ``*`` for every day, else runs as ranges."""

    if numbers is None:
        return "*"
    found = sorted(set(numbers))
    if len(found) == 7:
        return "*"
    parts: list[str] = []
    run: list[int] = []
    for number in found:
        if run and number == run[-1] + 1:
            run.append(number)
            continue
        if run:
            parts.append(_run(run))
        run = [number]
    if run:
        parts.append(_run(run))
    return ",".join(parts)


def _run(run: list[int]) -> str:
    return str(run[0]) if len(run) == 1 else f"{run[0]}-{run[-1]}"


def _smallest_interval(numbers: set[int] | None) -> int:
    """The shortest time between two ticks of a once-a-day cron on ``numbers``
    (every day where ``None``), as Dagster measures it: in UTC, so a day."""

    if numbers is None or len(numbers) == 7:
        return 86400
    ordered = sorted(numbers)
    gaps = [
        (ordered[(i + 1) % len(ordered)] - ordered[i]) % 7 or 7
        for i in range(len(ordered))
    ]
    return min(gaps) * 86400


def _clock(minutes: int) -> str:
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


# --- the derivation ------------------------------------------------------------------


@dataclass
class _Plan:
    """What one model's carried declaration gives, before the graph is read."""

    trigger: str | None  # "on_cron" where it has a trigger of its own
    entry: Entry
    notes: list[str]
    warnings: list[str]
    #: How often its trigger ticks in a week, for the faster-trigger warning.
    ticks_a_week: float
    capture: bool


def derive(
    graph: ProjectGraph,
    settings: Settings,
    catalog: Callable[[SourceNode], PartitionReading] | None = None,
) -> Derivation:
    """The entries ``graph``'s declarations give. A model whose entry Dagster
    would refuse has none, and is named in :attr:`Derivation.refused`."""

    refused: dict[str, str] = {}
    planned: dict[str, _Plan | None] = {}
    carried: dict[str, Declared | None] = {}
    dropped: dict[str, list[Declared]] = {}
    for name in sorted(graph.models):
        node = graph.models[name]
        ranked = sorted(node.declared, key=Declared.rank)
        carried[name] = ranked[0] if ranked else None
        dropped[name] = ranked[1:]
        if ranked:
            try:
                planned[name] = _from_declaration(name, ranked[0], settings)
            except _RefusedError as refusal:
                refused[name] = str(refusal)
                planned[name] = None
        else:
            planned[name] = None
    children = {
        name: frozenset(c for c in graph.children.get(name, ()) if c in graph.models)
        for name in graph.models
    }
    triggered = _triggered(graph.models, children, planned)

    derivation = Derivation(entries=[], refused=refused)
    for name in sorted(graph.models):
        if name in refused:
            continue
        plan = planned[name]
        row: dict[str, Any] = {"notes": [], "warnings": []}
        below = _descendants(name, children)
        if plan is not None and plan.trigger == "on_cron":
            entry = plan.entry
        elif plan is not None:
            # A business lag: no trigger of its own. It runs downstream of a
            # triggered model below it, else on the default schedule.
            entry = plan.entry
            if any(triggered[d] for d in below):
                entry.trigger = "downstream"
                row["consumers"] = sorted(d for d in below if triggered[d])
            else:
                entry.trigger = "on_cron"
                entry.cron = settings.default_cron
                entry.tz = settings.default_tz
                entry.evidence = (("kind", "default"),)
                plan.notes.append(
                    "its only freshness is a business-basis lag, which gives no "
                    "trigger of its own, and no model below it has one, so it runs "
                    "on the default schedule"
                )
        elif any(triggered[d] for d in below):
            entry = Entry(
                kind="model",
                name=name,
                trigger="downstream",
                evidence=(("kind", "consumer"),),
            )
            row["consumers"] = sorted(d for d in below if triggered[d])
        else:
            entry = Entry(
                kind="model",
                name=name,
                trigger="on_cron",
                cron=settings.default_cron,
                tz=settings.default_tz,
                evidence=(("kind", "default"),),
            )
        if plan is not None:
            row["notes"].extend(plan.notes)
            row["warnings"].extend(plan.warnings)
            kept = carried[name]
            assert kept is not None  # noqa: S101
            row["carried"] = {
                "column": kept.column,
                "field": kept.field,
                "basis": kept.basis,
            }
            if dropped[name]:
                entry.not_carried = tuple(d.path for d in dropped[name])
                row["not_carried"] = [
                    {
                        "column": d.column,
                        "field": d.field,
                        "basis": d.basis,
                        "reason": "one_policy_per_asset",
                    }
                    for d in dropped[name]
                ]
                row["warnings"].extend(
                    _faster(name, plan, dropped[name], settings, entry.trigger)
                )
        entry.partitions = graph.models[name].partitions
        derivation.entries.append(entry)
        derivation.rows[entry.identity] = row

    capture_below = {
        name: any(
            planned[d] is not None and planned[d].capture  # type: ignore[union-attr]
            for d in ({name} | _descendants(name, children))
        )
        for name in graph.models
    }
    entries_by_name = {e.name: e for e in derivation.entries}
    for source_name in sorted(graph.sources):
        source = graph.sources[source_name]
        readers = sorted(
            c for c in graph.children.get(source_name, ()) if c in graph.models
        )
        if not readers:
            derivation.notes.append(
                f"source {source_name}: no model reads it, so the schedule observes "
                "nothing for it"
            )
            continue
        if not source.loaded_at_field:
            cron = _nearest_cron(readers, children, entries_by_name)
            where = (
                f'its nearest consumer runs on "{cron[0]}" ({cron[1]})'
                if cron is not None
                else "no model below it runs on a cron"
            )
            derivation.notes.append(
                f"source {source_name}: no loaded_at_field, so it is not observed; "
                f"{where}"
            )
            continue
        needs_capture = any(capture_below[r] for r in readers)
        rung, reason = _rung(source, needs_capture, settings, catalog)
        entry = Entry(
            kind="source",
            name=source_name,
            trigger="observation",
            probe=(("rung", rung), ("column", source.loaded_at_field)),
            evidence=(("kind", "declaration"), ("field", "loaded_at_field")),
        )
        derivation.entries.append(entry)
        derivation.rows[entry.identity] = {
            "notes": [],
            "warnings": [],
            "probe_reason": reason,
            "consumers": readers,
        }
    for row in derivation.rows.values():
        derivation.warnings.extend(row["warnings"])
    return derivation


class _RefusedError(DexError):
    """The entry one model's declaration gives is one Dagster refuses.

    A control-flow signal inside this module, caught before anything returns:
    a caller sees :attr:`Derivation.refused`, and the plan's refusal naming
    the model, never this.
    """


def _from_declaration(name: str, declared: Declared, settings: Settings) -> _Plan:
    if declared.kind == "deadline":
        return _deadline(name, declared, settings)
    assert declared.lag_seconds is not None  # noqa: S101
    lag = declared.lag_seconds
    if lag < _MINIMUM_WINDOW:
        raise _RefusedError(
            f"model {name}: {declared.path} is {normalized_lag(lag)}, and Dagster "
            "refuses a freshness window under a minute"
        )
    evidence = (
        ("kind", "declaration"),
        ("field", declared.field),
        ("basis", declared.basis),
    )
    if declared.basis == "business":
        return _Plan(
            trigger=None,
            entry=Entry(
                kind="model",
                name=name,
                trigger="none",
                freshness=(
                    ("kind", "materialized_within"),
                    ("fail_window", normalized_lag(2 * lag)),
                    ("warn_window", normalized_lag(lag)),
                ),
                evidence=evidence,
            ),
            notes=[],
            warnings=[],
            ticks_a_week=0,
            capture=False,
        )
    shift = _largest_shift(
        zone_shifts(settings.default_tz, settings.now, settings.now + _YEAR)
    )
    margin = settings.lag_margin_seconds
    cadence, stretch = _cadence(lag, shift, margin)
    warnings: list[str] = []
    freshness: list[tuple[str, str]] = [
        ("kind", "materialized_within"),
        ("fail_window", normalized_lag(lag)),
    ]
    if cadence is None:
        # No cadence leaves the margin: the longest one under the lag, said.
        cadence, stretch = _cadence(lag, shift, 0)
        if cadence is None:
            cadence, stretch = CADENCES[0], 0
        left = lag - cadence - stretch
        warnings.append(
            f"model {name}: no cadence a cron keeps regular leaves its capture lag "
            f"of {normalized_lag(lag)} the {normalized_lag(margin)} margin "
            "(orchestration.lag_margin) a run's delay needs; it is triggered every "
            f"{normalized_lag(cadence)}, which leaves "
            + (normalized_lag(left) if left > 0 else "none")
        )
        if left > 0:
            freshness.append(("margin", normalized_lag(left)))
    else:
        freshness.append(("margin", normalized_lag(lag - cadence - stretch)))
    return _Plan(
        trigger="on_cron",
        entry=Entry(
            kind="model",
            name=name,
            trigger="on_cron",
            cron=_cadence_cron(cadence),
            tz=settings.default_tz,
            freshness=tuple(freshness),
            evidence=evidence,
        ),
        notes=(
            [
                f"a cadence of several hours in {settings.default_tz} stretches by "
                f"{normalized_lag(stretch)} when the clocks change, which the margin "
                "allows for"
            ]
            if stretch
            else []
        ),
        warnings=warnings,
        ticks_a_week=7 * 86400 / cadence,
        capture=True,
    )


def _cadence(lag: int, shift: int, margin: int) -> tuple[int | None, int]:
    """The longest cadence whose largest gap between ticks, plus ``margin``, is
    at most ``lag`` (under it, where the margin is zero), and how far that gap
    stretches past the cadence: a step of several hours,
    or a day, is a wall-clock step, which the clocks changing lengthens by
    ``shift``; an hourly step and a step of minutes keep their length (Dagster
    ticks both passes of a repeated hour, and the first time after a skipped
    one)."""

    best: tuple[int | None, int] = (None, 0)
    for cadence in CADENCES:
        stretch = shift if cadence > 3600 else 0
        gap = cadence + stretch
        if (gap + margin <= lag) if margin else (gap < lag):
            best = (cadence, stretch)
    return best


def _cadence_cron(cadence: int) -> str:
    if cadence < 3600:
        minutes = cadence // 60
        return "* * * * *" if minutes == 1 else f"*/{minutes} * * * *"
    if cadence < 86400:
        hours = cadence // 3600
        return "0 * * * *" if hours == 1 else f"0 */{hours} * * *"
    return "0 0 * * *"


def _deadline(name: str, declared: Declared, settings: Settings) -> _Plan:
    assert declared.deadline is not None and declared.timezone is not None  # noqa: S101
    tz = declared.timezone
    problem = zone_problem(tz)
    if problem is not None:
        raise _RefusedError(f"model {name}: {declared.path}: timezone {problem}")
    hour, minute = declared.deadline
    # A cron ticks on the minute: a lead with seconds is taken to the next
    # whole minute, so the trigger is never later than the lead says.
    declared_lead = (
        declared.lead_seconds
        if declared.lead_seconds is not None
        else settings.lead_seconds
    )
    lead = math.ceil(declared_lead / 60) * 60
    deadline_minutes = hour * 60 + minute
    trigger_minutes = deadline_minutes - lead // 60
    day_shift = math.floor(trigger_minutes / 1440)
    trigger_minutes %= 1440
    days = None if declared.days is None else {_CRON_DAY[day] for day in declared.days}
    trigger_days = None if days is None else {(d + day_shift) % 7 for d in days}
    cron = (
        f"{trigger_minutes % 60} {trigger_minutes // 60} * * "
        f"{_days_field(trigger_days)}"
    )
    deadline_cron = f"{minute} {hour} * * {_days_field(days)}"

    shifts = zone_shifts(tz, settings.now, settings.now + _YEAR)
    largest = _largest_shift(shifts)
    notes: list[str] = []
    spans: date | None = None
    skipped: dict[str, date] = {}
    repeated: dict[str, date] = {}
    start = settings.now.astimezone(ZoneInfo(tz)).date()
    for offset in range(366):
        day = start + timedelta(days=offset)
        if days is not None and (day.weekday() + 1) % 7 not in days:
            continue
        tick = _tick(day, hour, minute, tz)
        if tick.placed == "skipped":
            skipped.setdefault("deadline", day)
        elif tick.placed == "repeated":
            repeated.setdefault("deadline", day)
        trigger_day = day + timedelta(days=day_shift)
        placed = _tick(
            trigger_day, trigger_minutes // 60, trigger_minutes % 60, tz
        ).placed
        if placed == "skipped":
            skipped.setdefault("trigger", trigger_day)
        elif placed == "repeated":
            repeated.setdefault("trigger", trigger_day)
        low = tick.instant - timedelta(seconds=lead)
        if spans is None and any(low < at <= tick.instant for at, _ in shifts):
            spans = day
    delta = lead + (largest if spans is not None else 0)
    if spans is not None:
        notes.append(
            f"on {spans.isoformat()} the clocks change in {tz} within the "
            f"{normalized_lag(lead)} before the {_clock(deadline_minutes)} deadline, "
            f"so lower_bound_delta is the lead plus the zone's largest shift "
            f"({normalized_lag(largest)})"
        )
    for which, minutes in (
        ("deadline", deadline_minutes),
        ("trigger", trigger_minutes),
    ):
        if which in skipped:
            notes.append(
                f"the {which} time {_clock(minutes)} does not exist in {tz} on "
                f"{skipped[which].isoformat()}, when the clocks go forward; Dagster "
                "ticks at the first time after the gap"
            )
        if which in repeated:
            notes.append(
                f"the {which} time {_clock(minutes)} happens twice in {tz} on "
                f"{repeated[which].isoformat()}, when the clocks go back; Dagster "
                "ticks once, at the second"
            )
    if declared.lead_seconds is not None:
        notes.append(
            f"model {name}: the deadline declares its own lead, "
            f"{normalized_lag(declared_lead)}, in place of orchestration.deadline_lead"
        )
    if lead != declared_lead:
        notes.append(
            f"deadline_lead {normalized_lag(declared_lead)} is taken to the "
            f"whole minute, {normalized_lag(lead)}, since a cron ticks on the minute"
        )
    interval = _smallest_interval(days)
    if delta > interval:
        raise _RefusedError(
            f"model {name}: lower_bound_delta {normalized_lag(delta)} (deadline_lead "
            f"{normalized_lag(lead)}"
            + (
                f" plus {tz}'s largest shift, {normalized_lag(largest)}"
                if spans
                else ""
            )
            + f") is longer than the {normalized_lag(interval)} between its "
            f"deadline's ticks ({deadline_cron}), which Dagster refuses; shorten "
            "orchestration.deadline_lead"
        )
    if delta < _MINIMUM_WINDOW:
        raise _RefusedError(
            f"model {name}: lower_bound_delta {normalized_lag(delta)} is under a "
            "minute, which Dagster refuses; set orchestration.deadline_lead to a "
            "minute or more"
        )
    warnings: list[str] = []
    if declared.basis == "business":
        warnings.append(
            f"model {name}: its deadline is on a business-basis column "
            f"({declared.column}), so Dex's data check warns every day the load "
            "carries the previous day's events; declare the deadline on a capture "
            "column, the time each row was loaded"
        )
    return _Plan(
        trigger="on_cron",
        entry=Entry(
            kind="model",
            name=name,
            trigger="on_cron",
            cron=cron,
            tz=tz,
            freshness=(
                ("kind", "materialized_by"),
                ("deadline_cron", deadline_cron),
                ("lower_bound_delta", normalized_lag(delta)),
            ),
            evidence=(
                ("kind", "declaration"),
                ("field", declared.field),
                ("basis", declared.basis),
            ),
        ),
        notes=notes,
        warnings=warnings,
        ticks_a_week=7 if days is None else len(days),
        capture=declared.basis == "capture",
    )


def _faster(
    name: str,
    plan: _Plan,
    dropped: list[Declared],
    settings: Settings,
    trigger: str,
) -> list[str]:
    """A warning for each dropped declaration whose own trigger would tick more
    often than the carried one's."""

    carried_ticks = plan.ticks_a_week if trigger == "on_cron" else 0
    out: list[str] = []
    for declared in dropped:
        if declared.kind == "lag" and declared.basis == "business":
            continue
        if declared.kind == "deadline":
            needed = 7 if declared.days is None else len(declared.days)
        else:
            assert declared.lag_seconds is not None  # noqa: S101
            shift = _largest_shift(
                zone_shifts(settings.default_tz, settings.now, settings.now + _YEAR)
            )
            cadence, _ = _cadence(
                declared.lag_seconds, shift, settings.lag_margin_seconds
            )
            if cadence is None:
                cadence, _ = _cadence(declared.lag_seconds, shift, 0)
            needed = 7 * 86400 / (cadence or CADENCES[0])
        if needed > carried_ticks:
            what = (
                f"its {declared.basis} lag of {normalized_lag(declared.lag_seconds)}"
                if declared.kind == "lag" and declared.lag_seconds is not None
                else f"its {declared.basis} deadline on {declared.column}"
            )
            out.append(
                f"model {name}: the entry carries one freshness policy, and the "
                f"trigger it gives cannot meet {what} ({declared.path}), which "
                "would need a trigger that runs more often; it is listed under "
                "not_carried"
            )
    return out


def _descendants(name: str, children: Mapping[str, frozenset[str]]) -> set[str]:
    found: set[str] = set()
    stack = list(children.get(name, ()))
    while stack:
        node = stack.pop()
        if node in found:
            continue
        found.add(node)
        stack.extend(children.get(node, ()))
    return found


# A step of the trigger walk: it yields the sub-walk whose answer it needs.
_Walk = Generator[Any, bool, bool]


def _triggered(
    models: Mapping[str, ModelNode],
    children: Mapping[str, frozenset[str]],
    planned: Mapping[str, _Plan | None],
) -> dict[str, bool]:
    """Whether each model runs ``on_cron``: a trigger of its own, or nothing
    declared and no model below it on a cron (the default schedule).

    The two checks call each other down the dependency chain. They are written
    as generators that yield the call they need and run on an explicit stack
    (``_drive``), so a chain of thousands of models stays clear of Python's
    recursion limit while every model gets the answer the recursive walk gave.
    """

    memo: dict[str, bool] = {}
    below: dict[str, bool] = {}

    def any_below(name: str, seen: frozenset[str]) -> _Walk:
        if name in below:
            return below[name]
        result = False
        for child in sorted(children.get(name, ())):
            if child in seen:
                continue
            inner = seen | {child}
            if (yield on_cron(child, inner)) or (yield any_below(child, inner)):
                result = True
                break
        below[name] = result
        return result

    def on_cron(name: str, seen: frozenset[str]) -> _Walk:
        if name in memo:
            return memo[name]
        plan = planned.get(name)
        if plan is not None and plan.trigger == "on_cron":
            result = True
        else:
            # Nothing of its own (nothing declared, or a business lag): the
            # default schedule, unless a model below it has a trigger.
            result = not (yield any_below(name, seen))
        memo[name] = result
        return result

    return {name: _drive(on_cron(name, frozenset({name}))) for name in sorted(models)}


def _drive(walk: _Walk) -> bool:
    """Run a walk whose steps yield the sub-walk they need, depth first."""

    stack = [walk]
    value: bool | None = None
    while True:
        try:
            step = stack[-1].send(value)  # type: ignore[arg-type]
        except StopIteration as done:
            stack.pop()
            value = done.value
            if not stack:
                return bool(value)
            continue
        stack.append(step)
        value = None


def _nearest_cron(
    readers: list[str],
    children: Mapping[str, frozenset[str]],
    entries: Mapping[str, Entry],
) -> tuple[str, str] | None:
    """The cron and zone of the nearest model below a source that runs on one:
    breadth first from its readers, the first by name at the nearest depth."""

    level = sorted(set(readers))
    seen: set[str] = set(level)
    while level:
        crons = [
            (entries[name].cron, entries[name].tz)
            for name in level
            if name in entries and entries[name].trigger == "on_cron"
        ]
        if crons:
            cron, tz = crons[0]
            return str(cron), str(tz)
        nxt = sorted({c for name in level for c in children.get(name, ())} - seen)
        seen.update(nxt)
        level = nxt
    return None


def _rung(
    source: SourceNode,
    needs_capture: bool,
    settings: Settings,
    catalog: Callable[[SourceNode], PartitionReading] | None,
) -> tuple[str, str]:
    """The probe rung and why: never cheaper than the catalog shows."""

    if not needs_capture:
        return "metadata", "no_capture_consumer"
    if not settings.partition_metadata:
        return "scan", "no_partition_metadata"
    reading = (
        catalog(source) if catalog is not None else PartitionReading(status="missing")
    )
    if reading.status == "unreadable":
        return "scan", "catalog_unreadable"
    if reading.status == "outside_allowlist":
        return "scan", "outside_allowlist"
    if reading.status != "read":
        return "scan", "catalog_missing"
    column = (source.loaded_at_field or "").lower()
    if (
        reading.partition_kind == "column"
        and (reading.partitioned_on or "").lower() == column
    ):
        return "pruned", "partitioned_on_column"
    if reading.clustered_on and reading.clustered_on[0].lower() == column:
        return "pruned", "clustered_on_column"
    if reading.partition_kind == "ingestion_time":
        return "scan", "partitioned_on_ingestion_time"
    if reading.partition_kind == "column":
        return "scan", "partitioned_on_other_column"
    if reading.clustered_on:
        return "scan", "clustered_on_other_columns"
    return "scan", "not_partitioned"
