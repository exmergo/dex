"""The source observation sensor: a chain runs because its data arrived (#1729).

For each source whose ``dex_schedule.yml`` entry is ``trigger: observation``,
the component defines an observable source asset under the source's own key,
so Dagster reads that key's updates by data version, and one sensor,
``dex_observe_<dbt project>``, probes every such source on each tick, no more
often than ``orchestration.observation.minimum_interval``. A data version that
changed is what a consumer's ``on_cron`` (through
``all_deps_updated_since_cron``) and a ``downstream`` condition read as new
data, so a tick that finds none starts nothing.

- **The read** is :func:`~exmergo_dex_core.orchestration_observe.observe`, on
  the component's values-free engine: the rung the entry names, through the
  query firewall and the cost gate, counts and digests only.
- **New data** is a window that changed between two ticks: the sensor keeps,
  per source, the bound and fingerprint of the window it read last, and the
  next tick reads that same window again beside the one it starts. A changed
  fingerprint chains a new data version from the last one; the same
  fingerprint is ``no_new_data``. A first tick, a reset cursor or a rung the
  schedule changed is a ``baseline``: it starts the comparison and changes no
  version, so a restart never starts a run.
- **Unchecked is never no new data.** A tick that could not read (refused, over
  the ceiling, no committed budget, unreachable) is written ``unchecked`` with
  its reason, its cursor entry left as it was, so the next tick that reads
  compares against the last window that was read.
- **Every tick writes one observation per source**: a ``dex_observation``
  metadata entry (:class:`~exmergo_dex_core.orchestration_observe.ObservationCodes`)
  carrying the data version as it stands, unchanged where nothing changed, so
  Dagster never reads a tick that changed nothing as an update. A source that
  was never read carries no version.

What it never does: read or write a table value, start a run, or read an
event's message. The cursor holds bounds (UTC midnights), row counts and
digests.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Any

import dagster as dg

from ..orchestration_observe import (
    ObservationCodes,
    ObservationStatus,
    ObservedSource,
    ProbeReading,
)

if TYPE_CHECKING:
    from ..engine import DexEngine

#: The sensor's name, before the dbt project's (:func:`sensor_name`), and the
#: metadata key its entries are written under.
SENSOR_NAME = "dex_observe"
METADATA_KEY = "dex_observation"

#: The tag Dagster reads an observation's data version from.
DATA_VERSION_TAG = "dagster/data_version"

_DIGEST = re.compile(r"^[0-9a-f]{32}$")


@dataclass(frozen=True)
class ObservedAsset:
    """One observed source: its asset key, and what its probe reads.
    ``defined`` is false where another asset defines the key (a source mapped
    to the asset that loads it, #1747): no observable asset is defined for it,
    and the sensor still probes it and writes its observation on that key."""

    key: dg.AssetKey
    source: ObservedSource
    defined: bool = True


@dataclass(frozen=True)
class Observer:
    """What the sensor observes with: the component's engine, and the sources."""

    engine: Callable[[], DexEngine]
    assets: tuple[ObservedAsset, ...]


@dataclass(frozen=True)
class Kept:
    """The window one source's last read started: its rung, bound, row count and
    fingerprint."""

    rung: str
    bound: int
    rows: int
    fingerprint: str


def read_cursor(text: str | None) -> dict[str, Kept]:
    """The cursor's entries, each held to its shape; anything else is dropped,
    which makes that source's next read a baseline."""

    if not text:
        return {}
    try:
        raw = json.loads(text)
    except ValueError:
        return {}
    if not isinstance(raw, dict):
        return {}
    kept: dict[str, Kept] = {}
    for key, entry in raw.items():
        if not isinstance(key, str) or not isinstance(entry, dict):
            continue
        rung, bound, rows, fingerprint = (
            entry.get("rung"),
            entry.get("bound"),
            entry.get("rows"),
            entry.get("fingerprint"),
        )
        if (
            rung in ("metadata", "pruned", "scan")
            and isinstance(bound, int)
            and not isinstance(bound, bool)
            and isinstance(rows, int)
            and not isinstance(rows, bool)
            and isinstance(fingerprint, str)
            and _DIGEST.match(fingerprint)
        ):
            kept[key] = Kept(rung, bound, rows, fingerprint)
    return kept


def cursor_text(kept: Mapping[str, Kept]) -> str:
    return json.dumps(
        {
            key: {
                "rung": k.rung,
                "bound": k.bound,
                "rows": k.rows,
                "fingerprint": k.fingerprint,
            }
            for key, k in sorted(kept.items())
        },
        sort_keys=True,
    )


def sensor_name(project: str | None) -> str:
    """``dex_observe_<dbt project>``, named as the diagnosis sensor is, so
    Dagster keeps its cursor across loads and two components never share one."""

    if not project:
        return SENSOR_NAME
    if re.fullmatch(r"[A-Za-z0-9_]+", project):
        return f"{SENSOR_NAME}_{project}"
    part = re.sub(r"[^A-Za-z0-9_]+", "_", project)
    digest = hashlib.sha256(project.encode("utf-8")).hexdigest()[:8]
    return f"{SENSOR_NAME}_{part}_{digest}"


def observation_sensor(
    observer: Observer, *, name: str, minimum_interval: int
) -> dg.SensorDefinition:
    """The observation sensor, running by default, ticking no more often than
    ``minimum_interval`` seconds."""

    @dg.sensor(
        name=name,
        minimum_interval_seconds=minimum_interval,
        default_status=dg.DefaultSensorStatus.RUNNING,
        asset_selection=[asset.key for asset in observer.assets],
        description=(
            "Probes each observed dbt source with Dex and writes dex_observation "
            "onto its asset: a changed data version where new rows landed."
        ),
    )
    def dex_observe(context: dg.SensorEvaluationContext) -> dg.SensorResult:
        return tick(context.instance, context.cursor, observer)

    return dex_observe


def observable_assets(observer: Observer) -> list[dg.AssetsDefinition]:
    """One observable source asset per observed source, under its own key, so
    Dagster reads the key's updates by data version. Each is an assets
    definition (``multi_observable_source_asset``), so a caller mapping over
    the code location's asset specs finds one. Observing one by hand (the UI's
    Observe) runs the same probe, with no cursor to compare against: it reports
    the version as it stands. A source whose key another asset defines (one
    mapped to the asset that loads it, #1747) gets none: the sensor still
    observes it."""

    return [_observable(asset, observer) for asset in observer.assets if asset.defined]


def _observable(asset: ObservedAsset, observer: Observer) -> dg.AssetsDefinition:
    @dg.multi_observable_source_asset(
        name=_op_name(asset.key),
        specs=[
            dg.AssetSpec(
                asset.key,
                description=(
                    "A dbt source Dex observes for new rows; its data version "
                    "changes when they land."
                ),
            )
        ],
    )
    # `context` unannotated: under postponed annotations Dagster would read a
    # string and refuse it.
    def _observe(context) -> Any:
        version = latest_version(context.instance, asset.key)
        [reading] = observer.engine().observe_codes([asset.source])
        status = (
            ObservationStatus.UNCHECKED
            if reading.status == "unchecked"
            else ObservationStatus.BASELINE
        )
        entry = _entry(asset, reading, status, None)
        yield dg.ObserveResult(
            asset_key=asset.key,
            data_version=dg.DataVersion(version) if version else None,
            metadata={METADATA_KEY: dg.MetadataValue.json(entry.metadata())},
        )

    return _observe


def _op_name(key: dg.AssetKey) -> str:
    """An op name Dagster takes for the key's observation, with a digest of the
    key so two keys that normalize alike never share one."""

    text = key.to_user_string()
    part = re.sub(r"[^A-Za-z0-9_]+", "_", text).strip("_")[:48]
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:8]
    return f"dex_observe_{part}_{digest}"


def latest_version(instance: dg.DagsterInstance, key: dg.AssetKey) -> str | None:
    """The data version the key's latest observation carries, or ``None``."""

    record = instance.get_latest_data_version_record(key, is_source=True)
    if record is None:
        return None
    tags = record.event_log_entry.tags or {}
    value = tags.get(DATA_VERSION_TAG)
    return value if isinstance(value, str) and value else None


def tick(
    instance: dg.DagsterInstance,
    cursor: str | None,
    observer: Observer,
    *,
    now: datetime | None = None,
) -> dg.SensorResult:
    """One evaluation: every observed source probed once, one observation each,
    and the cursor moved to the windows the reads started."""

    if not observer.assets:
        return dg.SensorResult(skip_reason=dg.SkipReason("no_observed_source"))
    kept = read_cursor(cursor)
    sources = []
    for asset in observer.assets:
        prior = kept.get(asset.key.to_user_string())
        bound = prior.bound if prior and prior.rung != "metadata" else None
        sources.append(_with_bound(asset.source, bound))
    readings = observer.engine().observe_codes(sources, now=now)
    events: list[dg.AssetObservation] = []
    for asset, reading in zip(observer.assets, readings, strict=True):
        name = asset.key.to_user_string()
        version = latest_version(instance, asset.key)
        status, arrived, kept_now = judge(kept.get(name), reading)
        if kept_now is not None:
            kept[name] = kept_now
        if status is ObservationStatus.NEW_DATA:
            version = next_version(version, reading)
        entry = _entry(asset, reading, status, arrived)
        events.append(
            dg.AssetObservation(
                asset_key=asset.key,
                metadata={METADATA_KEY: dg.MetadataValue.json(entry.metadata())},
                tags={DATA_VERSION_TAG: version} if version else None,
            )
        )
    return dg.SensorResult(asset_events=events, cursor=cursor_text(kept))


def judge(
    prior: Kept | None, reading: ProbeReading
) -> tuple[ObservationStatus, int | None, Kept | None]:
    """What one reading established against the window the last read started:
    its status, the rows that arrived where they can be counted, and the
    window to keep (``None`` to keep the last one)."""

    if reading.status != "read" or reading.previous is None or reading.current is None:
        return ObservationStatus.UNCHECKED, None, None
    now = Kept(
        reading.rung,
        reading.current.bound,
        reading.current.rows,
        reading.current.fingerprint,
    )
    if prior is None or prior.rung != reading.rung:
        return ObservationStatus.BASELINE, None, now
    if reading.rung != "metadata" and prior.bound != reading.previous.bound:
        return ObservationStatus.BASELINE, None, now
    if prior.fingerprint == reading.previous.fingerprint:
        return ObservationStatus.NO_NEW_DATA, None, now
    arrived = None
    if reading.rung != "metadata":
        delta = reading.previous.rows - prior.rows
        arrived = delta if delta > 0 else None
    return ObservationStatus.NEW_DATA, arrived, now


def next_version(previous: str | None, reading: ProbeReading) -> str:
    """The data version new data gets: chained from the last one, so it is new
    even where a window returns to a fingerprint it once had."""

    fingerprint = reading.previous.fingerprint if reading.previous else ""
    text = f"{previous or ''}|{fingerprint}"
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:32]


def _with_bound(source: ObservedSource, bound: int | None) -> ObservedSource:
    return ObservedSource(
        unique_id=source.unique_id,
        database=source.database,
        schema=source.schema,
        name=source.name,
        rung=source.rung,
        column=source.column,
        previous_bound=bound,
    )


def _entry(
    asset: ObservedAsset,
    reading: ProbeReading,
    status: ObservationStatus,
    arrived: int | None,
) -> ObservationCodes:
    return ObservationCodes(
        source=asset.source.unique_id,
        status=status,
        rung=reading.rung,
        requested_rung=reading.requested_rung,
        reason=reading.reason if status is ObservationStatus.UNCHECKED else None,
        arrived_rows=arrived,
        paradigm=reading.paradigm,
        lock_scope=reading.lock_scope,  # type: ignore[arg-type]
    )


def observed_assets(
    entries: Sequence[Any],
    manifest: Mapping[str, Any],
    unique_ids: Mapping[str, str],
    keys: Mapping[str, dg.AssetKey],
    *,
    external: frozenset[str] = frozenset(),
) -> tuple[ObservedAsset, ...]:
    """Each ``observation`` entry as an observed asset: its manifest source's
    relation and the probe it names. ``unique_ids`` maps an entry's label to its
    source's ``unique_id``, ``keys`` a ``unique_id`` to its asset key, and
    ``external`` names the sources whose key another asset defines."""

    sources = manifest.get("sources") or {}
    built: list[ObservedAsset] = []
    for entry in entries:
        unique_id = unique_ids[entry.label]
        node = sources.get(unique_id) or {}
        probe = entry.probe
        built.append(
            ObservedAsset(
                defined=unique_id not in external,
                key=keys[unique_id],
                source=ObservedSource(
                    unique_id=unique_id,
                    database=str(node.get("database") or "") or None,
                    schema=str(node.get("schema") or ""),
                    name=str(node.get("identifier") or node.get("name") or ""),
                    rung=probe.rung,
                    column=probe.column,
                ),
            )
        )
    return tuple(sorted(built, key=lambda a: a.key.to_user_string()))
