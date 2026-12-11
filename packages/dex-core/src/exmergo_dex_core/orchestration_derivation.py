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
- nothing declared, and a model below declares a trigger: ``downstream``.
- nothing declared, and nothing below declares one: ``on_cron`` from
  ``default_schedule``, with ``evidence: default``.
- a source with ``loaded_at_field``: ``observation``, with a ``probe``.
- a source without one: no entry, and a note naming the cron its nearest
  consumer runs on.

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
from collections import defaultdict, deque
from collections.abc import Callable, Iterable, Mapping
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


@dataclass(frozen=True)
class SourceNode:
    """A source the project reads: ``<source>.<table>``, its ``loaded_at_field``
    and the warehouse relation the catalog is read for."""

    name: str
    loaded_at_field: str | None = None
    relation: str | None = None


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
            out.append(f"  cron: {json.dumps(self.cron)}")
        if self.tz is not None:
            out.append(f"  tz: {_scalar(self.tz)}")
        if self.freshness is not None:
            out.append("  freshness:")
            out.extend(f"    {key}: {_scalar(value)}" for key, value in self.freshness)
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


def _scalar(value: str) -> str:
    """``value`` as YAML reads it back as the same text: plain where that is
    safe, else double-quoted (ASCII, escaped)."""

    if _PLAIN.fullmatch(value) and yaml.safe_load(value) == value:
        return value
    return json.dumps(value)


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
    _, triggered_below, capture_below, cycles = _derive_graph_effects(
        graph.models, children, planned
    )

    derivation = Derivation(entries=[], refused=refused)
    for cycle in cycles:
        derivation.warnings.append(f"dependency cycle among models: {', '.join(cycle)}")
    for name in sorted(graph.models):
        if name in refused:
            continue
        plan = planned[name]
        row: dict[str, Any] = {"notes": [], "warnings": []}
        consumers = triggered_below[name]
        if plan is not None and plan.trigger == "on_cron":
            entry = plan.entry
        elif plan is not None:
            # A business lag: no trigger of its own. It runs downstream of a
            # triggered model below it, else on the default schedule.
            entry = plan.entry
            if consumers:
                entry.trigger = "downstream"
                row["consumers"] = sorted(consumers)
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
        elif consumers:
            entry = Entry(
                kind="model",
                name=name,
                trigger="downstream",
                evidence=(("kind", "consumer"),),
            )
            row["consumers"] = sorted(consumers)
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
        derivation.entries.append(entry)
        derivation.rows[entry.identity] = row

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
    lead = math.ceil(settings.lead_seconds / 60) * 60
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
    if lead != settings.lead_seconds:
        notes.append(
            f"deadline_lead {normalized_lag(settings.lead_seconds)} is taken to the "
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


def _tarjan_sccs(
    nodes: list[str], children: Mapping[str, frozenset[str]]
) -> list[list[str]]:
    """Strongly connected components of ``nodes`` in reverse topological order,
    computed iteratively so deep graphs never hit the Python recursion limit."""

    node_set = set(nodes)
    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    scc_stack: list[str] = []
    sccs: list[list[str]] = []

    for start in nodes:
        if start in indices:
            continue
        indices[start] = lowlink[start] = index_counter
        index_counter += 1
        scc_stack.append(start)
        on_stack.add(start)
        call_stack = [
            (start, iter(sorted(c for c in children.get(start, ()) if c in node_set)))
        ]
        while call_stack:
            node, child_iter = call_stack[-1]
            nxt = next(child_iter, None)
            if nxt is not None:
                if nxt not in indices:
                    indices[nxt] = lowlink[nxt] = index_counter
                    index_counter += 1
                    scc_stack.append(nxt)
                    on_stack.add(nxt)
                    call_stack.append(
                        (
                            nxt,
                            iter(
                                sorted(
                                    c for c in children.get(nxt, ()) if c in node_set
                                )
                            ),
                        )
                    )
                elif nxt in on_stack and indices[nxt] < lowlink[node]:
                    lowlink[node] = indices[nxt]
                continue
            call_stack.pop()
            if call_stack:
                parent = call_stack[-1][0]
                if lowlink[node] < lowlink[parent]:
                    lowlink[parent] = lowlink[node]
            if lowlink[node] == indices[node]:
                scc: list[str] = []
                while True:
                    member = scc_stack.pop()
                    on_stack.remove(member)
                    scc.append(member)
                    if member == node:
                        break
                sccs.append(scc)
    return sccs


def _resolve_cycle_scc(
    scc: list[str],
    children: Mapping[str, frozenset[str]],
    own_cron: Mapping[str, bool],
    triggered: dict[str, bool],
    has_cron_below: dict[str, bool],
) -> None:
    """Resolve trigger flags for one cyclic SCC iteratively via an explicit stack."""

    scc_set = set(scc)
    cron_nodes = [u for u in scc if own_cron[u]]
    external_cron = any(
        triggered[c] or has_cron_below[c]
        for u in scc
        for c in children.get(u, frozenset())
        if c not in scc_set
    )
    if external_cron or cron_nodes:
        cron_count = len(cron_nodes)
        for u in scc:
            triggered[u] = own_cron[u]
            has_cron_below[u] = external_cron or (
                cron_count > (1 if own_cron[u] else 0)
            )
        return

    for start in sorted(scc):
        if start in triggered:
            continue
        on_path = {start}
        stack: list[list[Any]] = [[start, "cron", sorted(children.get(start, ())), 0]]
        while stack:
            frame = stack[-1]
            node, phase, clist, idx = frame
            if phase == "cron":
                if node in triggered:
                    on_path.discard(node)
                    stack.pop()
                elif own_cron[node]:
                    triggered[node] = True
                    on_path.discard(node)
                    stack.pop()
                else:
                    frame[1] = "below"
            elif idx < len(clist):
                child = clist[idx]
                if child in on_path:
                    frame[3] = idx + 1
                elif child in triggered:
                    frame[3] = idx + 1
                    if triggered[child] or has_cron_below.get(child, False):
                        has_cron_below[node] = True
                        triggered[node] = False
                        on_path.discard(node)
                        stack.pop()
                else:
                    on_path.add(child)
                    stack.append([child, "cron", sorted(children.get(child, ())), 0])
            else:
                has_cron_below[node] = False
                triggered[node] = True
                on_path.discard(node)
                stack.pop()


def _triggered(
    models: Mapping[str, ModelNode],
    children: Mapping[str, frozenset[str]],
    planned: Mapping[str, _Plan | None],
) -> dict[str, bool]:
    """Whether each model runs ``on_cron``: a trigger of its own, or nothing
    declared and no model below it on a cron (the default schedule)."""

    triggered, _, _, _ = _derive_graph_effects(models, children, planned)
    return triggered


def _derive_graph_effects(
    models: Mapping[str, ModelNode],
    children: Mapping[str, frozenset[str]],
    planned: Mapping[str, _Plan | None],
) -> tuple[
    dict[str, bool],
    dict[str, frozenset[str]],
    dict[str, bool],
    list[tuple[str, ...]],
]:
    """Derive ``triggered``, triggered descendants, capture reachability, and
    detected cycles iteratively in reverse dependency order."""

    own_cron = {
        name: planned.get(name) is not None and planned[name].trigger == "on_cron"  # type: ignore[union-attr]
        for name in models
    }
    own_capture = {
        name: bool(planned.get(name) is not None and planned[name].capture)  # type: ignore[union-attr]
        for name in models
    }

    parents: dict[str, list[str]] = defaultdict(list)
    out_degree: dict[str, int] = {}
    for name in models:
        cs = children.get(name, frozenset())
        out_degree[name] = len(cs)
        for child in cs:
            parents[child].append(name)

    dag_order: list[str] = []
    triggered: dict[str, bool] = {}
    has_cron_below: dict[str, bool] = {}
    queue = deque(sorted(name for name in models if out_degree[name] == 0))
    while queue:
        node = queue.popleft()
        dag_order.append(node)
        cs = children.get(node, frozenset())
        below = any(triggered[c] or has_cron_below[c] for c in cs)
        has_cron_below[node] = below
        triggered[node] = own_cron[node] or (not below)
        for parent in parents.get(node, ()):
            out_degree[parent] -= 1
            if out_degree[parent] == 0:
                queue.append(parent)

    cycles: list[tuple[str, ...]] = []
    sccs: list[list[str]] = []
    if len(triggered) < len(models):
        remaining = [name for name in sorted(models) if name not in triggered]
        sccs = _tarjan_sccs(remaining, children)
        for scc in sccs:
            if len(scc) == 1 and scc[0] not in children.get(scc[0], frozenset()):
                node = scc[0]
                below = any(
                    triggered[c] or has_cron_below[c]
                    for c in children.get(node, frozenset())
                )
                has_cron_below[node] = below
                triggered[node] = own_cron[node] or (not below)
            else:
                cycles.append(tuple(sorted(scc)))
                _resolve_cycle_scc(scc, children, own_cron, triggered, has_cron_below)

    # Only models that wait on downstream triggers (and descendants they draw
    # consumer names from) need triggered_below sets materialized.
    reads_descendants: set[str] = {
        name for name in models if not own_cron[name] and not triggered[name]
    }
    for scc in reversed(sccs):
        if any(u in reads_descendants for u in scc):
            reads_descendants.update(scc)
            for u in scc:
                reads_descendants.update(children.get(u, ()))
    for node in reversed(dag_order):
        if node in reads_descendants:
            reads_descendants.update(children.get(node, ()))

    triggered_below: dict[str, frozenset[str]] = {}
    capture_below: dict[str, bool] = {}

    for node in dag_order:
        cs = children.get(node, frozenset())
        capture_below[node] = own_capture[node] or any(capture_below[c] for c in cs)
        if not cs or node not in reads_descendants:
            triggered_below[node] = frozenset()
        else:
            parts = [
                ({c} if triggered[c] else frozenset()) | triggered_below[c] for c in cs
            ]
            triggered_below[node] = (
                parts[0] if len(parts) == 1 else frozenset().union(*parts)
            )

    for scc in sccs:
        scc_set = set(scc)
        is_cycle = len(scc) > 1 or scc[0] in children.get(scc[0], frozenset())
        if not is_cycle:
            node = scc[0]
            cs = children.get(node, frozenset())
            capture_below[node] = own_capture[node] or any(capture_below[c] for c in cs)
            if not cs or node not in reads_descendants:
                triggered_below[node] = frozenset()
            else:
                parts = [
                    ({c} if triggered[c] else frozenset()) | triggered_below[c]
                    for c in cs
                ]
                triggered_below[node] = (
                    parts[0] if len(parts) == 1 else frozenset().union(*parts)
                )
        else:
            cap = any(
                own_capture[u]
                or any(
                    capture_below[c]
                    for c in children.get(u, frozenset())
                    if c not in scc_set
                )
                for u in scc
            )
            if any(u in reads_descendants for u in scc):
                below_nodes: set[str] = {u for u in scc if triggered[u]}
                for u in scc:
                    for c in children.get(u, frozenset()):
                        if c not in scc_set:
                            if triggered[c]:
                                below_nodes.add(c)
                            below_nodes.update(triggered_below[c])
                frozen_below = frozenset(below_nodes)
            else:
                frozen_below = frozenset()
            for u in scc:
                capture_below[u] = cap
                triggered_below[u] = (
                    frozen_below if u in reads_descendants else frozenset()
                )

    return triggered, triggered_below, capture_below, cycles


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
