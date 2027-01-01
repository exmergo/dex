"""``dex_schedule.yml``, version 1: what it holds and what refuses to load (#1720).

The schedule file is the vendor-neutral, generated file an orchestration project
applies. ``transform plan`` derives it from the declarations (#1723), a person
may edit it, and :class:`~exmergo_dex_core.dagster.DexDbtProjectComponent`
applies it to the dbt assets. This module owns its schema and is the one reader
of it: the component reads through it, and a plan reads through it without
Dagster.

No Dagster import, outside ``exmergo_dex_core.dagster`` on purpose, so the
reader runs on an install without the ``[dagster]`` extra.

A file looks like::

    version: 1
    entries:
      - model: stg_shipments
        trigger: on_cron
        cron: "0 5 * * *"
        tz: Europe/Rome
        freshness:
          kind: materialized_by
          deadline_cron: "0 7 * * *"
          lower_bound_delta: 2h
        evidence: {kind: declaration, field: freshness.deadline, basis: capture}
      - model: stg_orders
        trigger: downstream
        evidence: {kind: consumer}
      - model: fct_events
        trigger: downstream
        partitions: {grain: day, start: "2026-01-01", column: occurred_at}
        evidence: {kind: consumer}
      - source: shop.shipments
        trigger: observation
        probe: {rung: metadata, column: loaded_at}
        evidence: {kind: declaration, field: loaded_at_field}
    jobs:
      - name: dex_scheduled_checks
        cron: "0 3 * * *"
        tz: UTC
        select: "tag:dex_scheduled"

One entry per model and per source. A model is named as dbt names it, and one
version of a versioned model by its label (``dim_customers.v2``); a source as
``<source name>.<table name>``. ``tz`` is the entry's one zone, used for its
trigger and its freshness policy alike, so a freshness block carries none.

``partitions`` (#1738) says a model is built in UTC time partitions of
``grain`` (``day`` or ``hour``) from ``start`` (a day), cut on its time
``column``: the component builds it as its own partitioned assets, backfilled
in a single run, and passes each run's window to dbt as ``min_date`` and
``max_date``. Whether the model is incremental is the component's to check
against the manifest.

Only structure refuses here: whether a trigger reaches its window is judged at
plan and verify. What the reader refuses it names by entry (or by line, before
the YAML is read), as a :class:`ScheduleFileError`.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from .cron import valid_cron
from .errors import DexError
from .semantic_declarations import lag_seconds, valid_timezone

__all__ = [
    "FRESHNESS_KINDS",
    "PARTITION_GRAINS",
    "SCHEDULE_FILE",
    "SCHEDULE_VERSION",
    "TRIGGERS",
    "Freshness",
    "Job",
    "Partitions",
    "Probe",
    "ScheduleEntry",
    "ScheduleFile",
    "ScheduleFileError",
    "load_schedule",
    "read_schedule",
]

#: The file's name in the orchestration project.
SCHEDULE_FILE = "dex_schedule.yml"

#: The shipped dbt macro a partitioned run reads whether its models' relations
#: exist through, with `dbt run-operation`, before dbt builds (#1740). The plan
#: that writes a `partitions` entry writes it into the project's macro paths
#: where the project defines none.
RELATIONS_MACRO = "dex_relations_exist"

#: The one version this release reads.
SCHEDULE_VERSION = 1

#: What starts a run. ``on_cron`` and ``downstream`` and ``none`` are a model's,
#: ``observation`` and ``none`` a source's.
TRIGGERS = ("on_cron", "downstream", "observation", "none")
_MODEL_TRIGGERS = ("on_cron", "downstream", "none")
_SOURCE_TRIGGERS = ("observation", "none")

#: How freshness is stated: by a deadline (Dagster's ``FreshnessPolicy.cron``)
#: or within a window (``FreshnessPolicy.time_window``).
FRESHNESS_KINDS = ("materialized_by", "materialized_within")

#: How a partitioned model is cut in time (#1738), in UTC.
PARTITION_GRAINS = ("day", "hour")

#: How an observed source is probed, cheapest first.
PROBE_RUNGS = ("metadata", "pruned", "scan")

#: Where an entry came from.
EVIDENCE_KINDS = ("declaration", "default", "consumer")
EVIDENCE_BASES = ("business", "capture")

_TOP_KEYS = ("version", "entries", "jobs")
_ENTRY_KEYS = (
    "model",
    "source",
    "trigger",
    "cron",
    "tz",
    "freshness",
    "partitions",
    "probe",
    "evidence",
    "not_carried",
)
_FRESHNESS_KEYS = {
    "materialized_by": ("kind", "deadline_cron", "lower_bound_delta"),
    # ``margin`` is what a lag-derived cadence leaves the policy (#1723): shown on
    # the row, applied to nothing.
    "materialized_within": ("kind", "fail_window", "warn_window", "margin"),
}
_PROBE_KEYS = ("rung", "column")
_PARTITIONS_KEYS = ("grain", "start", "column")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
#: A column's name as a declaration accepts one (a quoted output such as
#: "event time" included): metadata, never interpolated into SQL here.
_COLUMN = re.compile(r"[^\x00-\x1f\x7f]+")
_EVIDENCE_KEYS = ("kind", "field", "basis")
_JOB_KEYS = ("name", "cron", "tz", "select")

_MODEL_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.v[0-9][0-9A-Za-z_.\-]*)?")
_SOURCE_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\.[A-Za-z_][A-Za-z0-9_]*")
_JOB_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class ScheduleFileError(DexError):
    """``dex_schedule.yml`` does not load: a refusal naming the entry at fault."""


@dataclass(frozen=True)
class Freshness:
    """An entry's freshness policy, its durations in seconds."""

    kind: str
    deadline_cron: str | None = None
    lower_bound_delta: int | None = None
    fail_window: int | None = None
    warn_window: int | None = None
    margin: int | None = None


@dataclass(frozen=True)
class Partitions:
    """How a model is cut in time (#1738): one UTC ``day`` or ``hour`` per
    partition from ``start`` (``YYYY-MM-DD``), read on ``column``."""

    grain: str
    start: str
    column: str | None = None


@dataclass(frozen=True)
class Probe:
    """How an observed source is probed: the rung, and the column it reads."""

    rung: str
    column: str | None = None


@dataclass(frozen=True)
class ScheduleEntry:
    """One model's or one source's row.

    ``kind`` is ``model`` or ``source`` and ``name`` what the file names it by.
    ``text`` is the entry as the file wrote it, every line of it, which is what
    the graph file records: never a parsed structure.
    """

    kind: str
    name: str
    trigger: str
    cron: str | None
    tz: str | None
    freshness: Freshness | None
    probe: Probe | None
    evidence: Mapping[str, str] | None
    not_carried: tuple[str, ...]
    line: int
    text: str
    partitions: Partitions | None = None

    @property
    def label(self) -> str:
        """How a refusal names the entry: ``model stg_orders``."""

        return f"{self.kind} {self.name}"


@dataclass(frozen=True)
class Job:
    """A scheduled job the file names (#1725): the Dex component builds a job of
    the held-out checks its ``select`` reaches
    (:mod:`exmergo_dex_core.check_cadence`) and a schedule on its ``cron`` in its
    ``tz``. ``line`` is where the file writes it."""

    name: str
    cron: str
    tz: str
    select: str
    text: str
    line: int = 0


@dataclass(frozen=True)
class ScheduleFile:
    """A loaded ``dex_schedule.yml``: its entries, its jobs, and a digest of the
    text they were read from."""

    version: int
    entries: tuple[ScheduleEntry, ...]
    jobs: tuple[Job, ...]
    sha256: str

    def models(self) -> tuple[ScheduleEntry, ...]:
        return tuple(e for e in self.entries if e.kind == "model")

    def sources(self) -> tuple[ScheduleEntry, ...]:
        return tuple(e for e in self.entries if e.kind == "source")


# --- reading -----------------------------------------------------------------------


class _UniqueKeyLoader(yaml.SafeLoader):
    """PyYAML's safe loader, refusing a key written twice in one mapping: the
    default keeps the last silently, so a second ``trigger`` would win unseen."""


def _construct_unique(loader: _UniqueKeyLoader, node: yaml.MappingNode) -> dict:
    seen: set[Any] = set()
    for key_node, _ in node.value:
        if not isinstance(key_node, yaml.ScalarNode):
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: line {key_node.start_mark.line + 1}: a mapping "
                "key is a sequence or a mapping; a key here is a name"
            )
        key = loader.construct_object(key_node, deep=True)
        if key in seen:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: line {key_node.start_mark.line + 1}: the key "
                f"'{key}' is written twice in one mapping"
            )
        seen.add(key)
    return loader.construct_mapping(node, deep=True)


_UniqueKeyLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_unique
)


def read_schedule(path: Path | str) -> ScheduleFile:
    """Read and check the schedule file at ``path``."""

    location = Path(path)
    try:
        # newline="": the text, each entry's text and the digest are the
        # file's own bytes, CRLF included, not a normalized copy.
        with location.open(encoding="utf-8", newline="") as handle:
            text = handle.read()
    except FileNotFoundError:
        raise ScheduleFileError(
            f"no {location.name} at {location}: the schedule attribute names a "
            "file that does not exist"
        ) from None
    except UnicodeDecodeError:
        raise ScheduleFileError(f"{location.name} is not UTF-8 text") from None
    return load_schedule(text)


def load_schedule(text: str, *, recorded: bool = False) -> ScheduleFile:
    """Check ``text`` as a version 1 schedule file and return what it holds.

    ``recorded`` reads a derivation an applied plan recorded, as history: a
    cron this version refuses (an equal-ended range, #1960) is kept as
    written instead of refusing the whole record, so what Dex last wrote
    stays named and a hand removal beside it still stands. Only the cron
    values are read that way, and only to name what was written: a recorded
    schedule is never applied, and the same text as a live file is refused.
    """

    _refuse_templates(text)
    try:
        document = yaml.load(text, Loader=_UniqueKeyLoader)  # noqa: S506 - a SafeLoader subclass
        root = yaml.compose(text, Loader=yaml.SafeLoader)
    except ScheduleFileError:
        raise
    except yaml.YAMLError as error:
        mark = getattr(error, "problem_mark", None)
        where = f"line {mark.line + 1}: " if mark is not None else ""
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {where}not YAML a schedule can be read from"
        ) from None
    except RecursionError:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: nested too deeply to be a schedule"
        ) from None
    except (ValueError, LookupError, AttributeError, TypeError):
        # A scalar YAML resolves and cannot construct, such as the date
        # 2026-02-30, raises before the schedule's own checks read it. An
        # explicit tag over text that is not one (`!!int ""`, `!!timestamp x`)
        # does too, with whatever PyYAML's constructor tripped on.
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: a value is not one YAML can construct (a date "
            "that does not exist, for one)"
        ) from None
    if not isinstance(document, dict):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE} is a mapping with `version`, `entries` and `jobs`"
        )
    version = document.get("version")
    if version is None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE} states no `version`; this release reads version "
            f"{SCHEDULE_VERSION}"
        )
    if type(version) is not int or version != SCHEDULE_VERSION:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE} is version {_named(version)}; this release reads version "
            f"{SCHEDULE_VERSION} only"
        )
    # After the version: a later version's new key is that version's, and is
    # refused as the version it is.
    _refuse_unknown(document, _TOP_KEYS, "the file")
    lines = text.splitlines(keepends=True)
    entries = _entries(
        document.get("entries"), _items(root, "entries"), lines, recorded=recorded
    )
    jobs = _jobs(document.get("jobs"), _items(root, "jobs"), lines, recorded=recorded)
    return ScheduleFile(
        version=version,
        entries=entries,
        jobs=jobs,
        sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
    )


def _refuse_templates(text: str) -> None:
    """No template in the file, anywhere: nothing renders it, so a ``{{`` is
    either a mistake or text written to be rendered by something else."""

    for number, line in enumerate(text.splitlines(), start=1):
        if "{{" in line:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: line {number} holds '{{{{'; the schedule file is "
                "not a template, and nothing renders one"
            )


def _items(root: yaml.Node | None, key: str) -> list[yaml.Node]:
    """The nodes of the top-level sequence under ``key``, for their lines."""

    if not isinstance(root, yaml.MappingNode):
        return []
    for key_node, value in root.value:
        if key_node.value == key and isinstance(value, yaml.SequenceNode):
            return list(value.value)
    return []


def _as_written(node: yaml.Node | None, lines: Sequence[str]) -> tuple[int, str]:
    """The 1-based first line of ``node`` and every line it spans, verbatim."""

    if node is None:
        return 0, ""
    first = node.start_mark.line
    if getattr(node, "flow_style", False):
        # `{model: a, trigger: none}`: exactly its own braces, since another
        # entry may share its line.
        whole = "".join(lines)
        return first + 1, whole[node.start_mark.index : node.end_mark.index]
    end = node.end_mark
    # A block mapping ends where the next token starts: the next item's dash,
    # or the start of the line after it. Only a line with text of this node's
    # before the mark is this node's.
    before = lines[end.line][: end.column] if end.line < len(lines) else ""
    last = end.line if before.strip() else end.line - 1
    last = max(first, min(last, len(lines) - 1))
    return first + 1, "".join(lines[first : last + 1])


def _named(value: Any) -> str:
    """How a refusal shows a value it refuses: a short name or a number as
    written, and anything else by what it is, never formatted. A value an
    alias builds can expand to billions of items, so formatting it is the
    attack, not the error message."""

    if isinstance(value, str) and len(value) <= 60:
        return repr(value)
    if value is None or isinstance(value, (bool, int, float)):
        return repr(value)
    if isinstance(value, str):
        return "a name too long to repeat"
    return f"a {type(value).__name__}, where a name belongs"


def _refuse_unknown(found: Mapping[str, Any], known: Sequence[str], where: str) -> None:
    unknown = sorted(str(k) for k in found if k not in known)
    if unknown:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {where} has a key this version does not read: "
            f"{', '.join(unknown)} (known: {', '.join(known)})"
        )


def _entries(
    raw: Any, nodes: list[yaml.Node], lines: Sequence[str], *, recorded: bool = False
) -> tuple[ScheduleEntry, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: `entries` is a list of entries")
    found: list[ScheduleEntry] = []
    seen: dict[tuple[str, str], int] = {}
    for index, item in enumerate(raw):
        node = nodes[index] if index < len(nodes) else None
        line, text = _as_written(node, lines)
        entry = _entry(item, index, line, text, recorded=recorded)
        identity = (entry.kind, entry.name)
        if identity in seen:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {entry.label} has two entries (lines "
                f"{seen[identity]} and {line}); one entry per {entry.kind}"
            )
        seen[identity] = line
        found.append(entry)
    return tuple(found)


def _entry(
    item: Any, index: int, line: int, text: str, *, recorded: bool = False
) -> ScheduleEntry:
    where = f"entry {index + 1} (line {line})"
    if not isinstance(item, dict):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {where} is not a mapping")
    has_model, has_source = "model" in item, "source" in item
    if has_model == has_source:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {where} names one model (`model:`) or one source "
            "(`source:`), and this one names " + ("both" if has_model else "neither")
        )
    kind = "model" if has_model else "source"
    name = item[kind]
    pattern = _MODEL_NAME if kind == "model" else _SOURCE_NAME
    if not isinstance(name, str) or not pattern.fullmatch(name):
        form = (
            "a model's name, or a version's label such as dim_customers.v2"
            if kind == "model"
            else "<source name>.<table name>"
        )
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {where}: `{kind}` is written as {form}"
        )
    label = f"{kind} {name}"
    _refuse_unknown(item, _ENTRY_KEYS, label)

    trigger = item.get("trigger")
    allowed = _MODEL_TRIGGERS if kind == "model" else _SOURCE_TRIGGERS
    if trigger not in TRIGGERS:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: trigger {_named(trigger)} is not one this "
            f"version reads ({', '.join(TRIGGERS)})"
        )
    if trigger not in allowed:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a {kind} takes trigger "
            f"{' or '.join(allowed)}, not {trigger}"
        )

    cron = item.get("cron")
    tz = item.get("tz")
    if trigger == "on_cron":
        if cron is None:
            raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: on_cron needs a cron")
        if tz is None:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: on_cron needs a tz, the zone its cron "
                "and its freshness policy are read in"
            )
        cron = _cron(label, "cron", cron, recorded=recorded)
    elif cron is not None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a cron belongs to trigger on_cron only, and "
            f"this entry's trigger is {trigger}"
        )
    if tz is not None:
        if trigger in ("downstream", "observation"):
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: a {trigger} entry takes no tz; it runs "
                "on its consumer's or its source's time, not on a clock of its own"
            )
        if kind == "source":
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: a source entry takes no tz; nothing "
                "applied to a source reads a zone"
            )
        tz = _tz(label, "tz", tz)

    if kind == "source" and item.get("freshness") is not None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a source entry takes no freshness; the "
            "component defines no asset for a dbt source, so no policy would be "
            "applied to it"
        )
    freshness = _freshness(label, item.get("freshness"), tz, recorded=recorded)
    if kind == "source" and item.get("partitions") is not None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a source entry takes no partitions; only a "
            "model is built in partitions"
        )
    partitions = _partitions(label, item.get("partitions"))
    probe = _probe(label, item.get("probe"))
    if trigger == "observation" and probe is None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: an observation entry names its probe "
            "(`probe: {rung: metadata | pruned | scan, column}`)"
        )
    if trigger != "observation" and probe is not None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a probe belongs to trigger observation only"
        )
    return ScheduleEntry(
        kind=kind,
        name=name,
        trigger=trigger,
        cron=cron,
        tz=tz,
        freshness=freshness,
        probe=probe,
        evidence=_evidence(label, item.get("evidence")),
        not_carried=_not_carried(label, item.get("not_carried")),
        line=line,
        text=text,
        partitions=partitions,
    )


def _partitions(label: str, raw: Any) -> Partitions | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: `partitions` is a mapping "
            "(`partitions: {grain: day, start: '2026-01-01'}`)"
        )
    _refuse_unknown(raw, _PARTITIONS_KEYS, f"{label}'s partitions")
    grain = raw.get("grain")
    if grain not in PARTITION_GRAINS:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: partitions grain {_named(grain)} is not one "
            f"this version reads ({', '.join(PARTITION_GRAINS)})"
        )
    start = raw.get("start")
    if isinstance(start, date) and not isinstance(start, datetime):
        # YAML reads an unquoted 2026-01-01 as a date.
        start = start.isoformat()
    if not isinstance(start, str) or not _DAY.fullmatch(start):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: partitions start is a day, written YYYY-MM-DD"
        )
    try:
        date.fromisoformat(start)
    except ValueError:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: partitions start {_named(start)} is not a "
            "calendar day"
        ) from None
    column = raw.get("column")
    if column is not None and (
        not isinstance(column, str)
        or not column.strip()
        or not _COLUMN.fullmatch(column)
    ):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: partitions column is a column's name"
        )
    return Partitions(grain=grain, start=start, column=column)


def _cron(label: str, setting: str, value: Any, *, recorded: bool = False) -> str:
    if recorded and isinstance(value, str):
        # As written, spacing set aside: the record names what Dex wrote,
        # and a cron a newer reader refuses must not unname the rest.
        return " ".join(value.split())
    try:
        return valid_cron(setting, value)
    except ValueError as error:
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: {error}") from None


def _tz(label: str, setting: str, value: Any) -> str:
    if not isinstance(value, str):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: {setting} is an IANA time zone name, "
            f"written as text, not {_named(value)}"
        )
    try:
        tz = valid_timezone(value)
    except ValueError as error:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: {setting}: {error}"
        ) from None
    listed = _listed_zone_problem(tz)
    if listed is not None:
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: {setting}: {listed}")
    return tz


def _duration(label: str, setting: str, value: Any) -> int:
    if not isinstance(value, str):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: {setting} is a duration written as text, a "
            "whole number and s, m, h, d or w (for example '2h')"
        )
    try:
        return lag_seconds(value)
    except ValueError:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: {setting} '{value}' is not a duration; write "
            "a whole number and s, m, h, d or w (for example '2h')"
        ) from None


def _has_tz(value: Mapping[str, Any]) -> bool:
    """Whether the freshness block writes a zone of its own.

    Its own keys only, not every nested value: each field a freshness block
    may hold is a scalar (a key it may not hold is refused, and a field that
    is not text is refused by its own check), and a walk through nested
    values can be made exponential by YAML aliases.
    """

    return any(key in ("tz", "timezone") for key in value)


def _freshness(
    label: str, raw: Any, tz: str | None, *, recorded: bool = False
) -> Freshness | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: `freshness` is a mapping")
    if _has_tz(raw):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: freshness carries no tz of its own; the "
            "entry's one `tz` is the zone its trigger and its policy are read in"
        )
    kind = raw.get("kind")
    if kind not in FRESHNESS_KINDS:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: freshness kind {_named(kind)} is not one this "
            f"version reads ({', '.join(FRESHNESS_KINDS)})"
        )
    _refuse_unknown(raw, _FRESHNESS_KEYS[kind], f"{label}'s freshness")
    if kind == "materialized_by":
        if raw.get("deadline_cron") is None:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: materialized_by needs a deadline_cron"
            )
        if raw.get("lower_bound_delta") is None:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: materialized_by needs a lower_bound_delta"
            )
        if tz is None:
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: materialized_by reads its deadline in "
                "the entry's tz, and this entry has none"
            )
        return Freshness(
            kind=kind,
            deadline_cron=_cron(
                label,
                "freshness.deadline_cron",
                raw["deadline_cron"],
                recorded=recorded,
            ),
            lower_bound_delta=_duration(
                label, "freshness.lower_bound_delta", raw["lower_bound_delta"]
            ),
        )
    if raw.get("fail_window") is None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: materialized_within needs a fail_window"
        )
    return Freshness(
        kind=kind,
        fail_window=_duration(label, "freshness.fail_window", raw["fail_window"]),
        warn_window=(
            None
            if raw.get("warn_window") is None
            else _duration(label, "freshness.warn_window", raw["warn_window"])
        ),
        margin=(
            None
            if raw.get("margin") is None
            else _duration(label, "freshness.margin", raw["margin"])
        ),
    )


def _probe(label: str, raw: Any) -> Probe | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: `probe` is a mapping")
    _refuse_unknown(raw, _PROBE_KEYS, f"{label}'s probe")
    rung = raw.get("rung")
    if rung not in PROBE_RUNGS:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: probe rung {_named(rung)} is not one this "
            f"version reads ({', '.join(PROBE_RUNGS)})"
        )
    column = raw.get("column")
    if column is not None and not isinstance(column, str):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: probe column is a column's name"
        )
    if rung != "metadata" and column is None:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: a {rung} probe names the column it reads"
        )
    return Probe(rung=rung, column=column)


def _evidence(label: str, raw: Any) -> Mapping[str, str] | None:
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: `evidence` is a mapping")
    _refuse_unknown(raw, _EVIDENCE_KEYS, f"{label}'s evidence")
    kind = raw.get("kind")
    if kind not in EVIDENCE_KINDS:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: evidence kind {_named(kind)} is not one this "
            f"version reads ({', '.join(EVIDENCE_KINDS)})"
        )
    if kind == "declaration" and not isinstance(raw.get("field"), str):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: declaration evidence names the field it "
            "was derived from"
        )
    basis = raw.get("basis")
    if basis is not None and basis not in EVIDENCE_BASES:
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: evidence basis {_named(basis)} is not one this "
            f"version reads ({', '.join(EVIDENCE_BASES)})"
        )
    for key, value in raw.items():
        if not isinstance(value, str):
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: evidence {key} is text, not {_named(value)}"
            )
    return {str(k): v for k, v in raw.items()}


def _not_carried(label: str, raw: Any) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list) or not all(isinstance(v, str) for v in raw):
        raise ScheduleFileError(
            f"{SCHEDULE_FILE}: {label}: `not_carried` is a list of field names"
        )
    return tuple(raw)


def _jobs(
    raw: Any, nodes: list[yaml.Node], lines: Sequence[str], *, recorded: bool = False
) -> tuple[Job, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ScheduleFileError(f"{SCHEDULE_FILE}: `jobs` is a list of jobs")
    found: list[Job] = []
    names: set[str] = set()
    exact: set[str] = set()
    for index, item in enumerate(raw):
        node = nodes[index] if index < len(nodes) else None
        line, text = _as_written(node, lines)
        where = f"job {index + 1} (line {line})"
        if not isinstance(item, dict):
            raise ScheduleFileError(f"{SCHEDULE_FILE}: {where} is not a mapping")
        name = item.get("name")
        if not isinstance(name, str) or not _JOB_NAME.fullmatch(name):
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {where}: `name` is an identifier"
            )
        label = f"job {name}"
        _refuse_unknown(item, _JOB_KEYS, label)
        if name.startswith("__"):
            # Dagster's own jobs (its implicit `__ASSET_JOB`) take this prefix.
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: a name beginning with '__' is one "
                "Dagster reserves for its own jobs"
            )
        if name.casefold() in names:
            # Case alone does not tell two jobs apart to a reader, or to a
            # file system that folds case.
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label} is named twice"
                + ("" if name in exact else ", differing only by case")
            )
        names.add(name.casefold())
        exact.add(name)
        for key in ("cron", "tz", "select"):
            if item.get(key) is None:
                raise ScheduleFileError(f"{SCHEDULE_FILE}: {label} needs a {key}")
        if not isinstance(item["select"], str):
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: `select` is a dbt selection, as text"
            )
        if not item["select"].strip():
            # An empty selection is no selection: dbt would read it as every
            # node.
            raise ScheduleFileError(
                f"{SCHEDULE_FILE}: {label}: `select` is empty; name what the job "
                "runs (for example 'tag:dex_scheduled')"
            )
        cron = _cron(label, "cron", item["cron"], recorded=recorded)
        from .check_cadence import impossible_day

        never = None if recorded else impossible_day(cron)
        if never is not None:
            raise ScheduleFileError(f"{SCHEDULE_FILE}: {label}: cron {never}")
        tz = _tz(label, "tz", item["tz"])
        found.append(
            Job(
                name=name,
                cron=cron,
                tz=tz,
                select=item["select"],
                text=text,
                line=line,
            )
        )
    return tuple(found)


def _listed_zone_problem(tz: str) -> str | None:
    """Why an entry's zone is not written as the IANA database lists it, or
    ``None``: ``europe/rome`` names a zone on a disk that folds case and none on
    one that does not, so a schedule would run on one host and refuse on
    another. Model entries and jobs are held to the same spelling."""

    from .orchestration_derivation import zone_problem

    return zone_problem(tz)
