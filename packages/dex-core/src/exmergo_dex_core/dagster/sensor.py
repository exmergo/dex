"""The diagnosis sensor: a failing dbt test's cause, written into Dagster (#1730).

``dex_diagnose_<dbt project>`` watches the runs that finished, failed or
succeeded (a run that succeeds can still carry a failed ``warn`` check), and for
each dbt test's check a run evaluated as failed, diagnoses the incident it
belongs to with :meth:`~exmergo_dex_core.engine.DexEngine.diagnose_codes` on
the component's values-free engine. The answer is written into Dagster only,
as one ``dex_diagnosis`` metadata entry of an ``AssetObservation`` on the
check's asset: ``dex.dagster.diagnosis`` version 1
(:class:`~exmergo_dex_core.maintain.diagnosis_codes.DiagnosisCodes`), codes,
counts and manifest identifiers, never an envelope or free text.

- **The incident source** is the check's own history in the instance
  (:mod:`.reader`), folded alone: Elementary's tables and dbt's run results
  are not read, so the incident read spends nothing.
- **One diagnosis per incident.** An incident is the test's subject and the
  first run of its current failure, folded by the same lifecycle rule the
  diagnosis reads (a test that flaps stays one incident). Before anything is
  diagnosed, the sensor looks for that incident's id in its cursor and in the
  asset's recent observations, so a second tick, a later run where the test
  still fails, or a reset cursor writes nothing.
- **A run that failed with no failed check** (a model that did not build)
  contributes nothing: its tests did not run, which is not a failure to
  diagnose.
- **Spend.** On a billed connector the diagnosis runs only with a committed
  ``budget.ceiling``; otherwise the entry reads ``unchecked`` with
  ``no_committed_budget`` and nothing is spent. Checks the ceiling leaves no
  room for are recorded as the offer. The store's ``lock_scope`` is recorded on
  every entry and never blocks.

What it never does: read an event's message, description or metadata (other
than its own ``dex_diagnosis`` entries), log a value, or start a run.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import dagster as dg

from ..maintain import diagnosis_codes as dc
from ..maintain.incident_sources import ExtraSource
from ..maintain.incidents import fold_incidents
from . import reader

if TYPE_CHECKING:
    from ..engine import DexEngine

#: The sensor's name, before the dbt project's (:func:`sensor_name`), and the
#: metadata key its entries are written under.
SENSOR_NAME = "dex_diagnose"
METADATA_KEY = "dex_diagnosis"

#: How often the daemon may tick it, in seconds.
MINIMUM_INTERVAL = 60

#: Terminal runs read per status per tick.
RUNS_PER_TICK = 25

#: Incident ids the cursor keeps, newest last.
CURSOR_IDS = 1000

#: Recent observations of an asset read for an incident already diagnosed.
OBSERVATIONS_READ = 50

#: Codes a diagnosis that did not run is recorded as ``unchecked`` with
#: (nothing was diagnosed, and a later commitment could change that), rather
#: than ``refused``.
_UNCHECKED = frozenset(
    {
        "no_committed_budget",
        "ledger_unreachable",
        "spend_lock_timeout",
        "over_ceiling",
        "not_confirmed",
        "session_ceiling_undecided",
    }
)

_STATUSES = (
    ("failure", dg.DagsterEventType.RUN_FAILURE),
    ("success", dg.DagsterEventType.RUN_SUCCESS),
)


@dataclass
class Cursor:
    """Where the sensor stopped: one run-status cursor per status, and the ids
    of the incidents it diagnosed."""

    failure: str | None = None
    success: str | None = None
    diagnosed: tuple[str, ...] = ()

    @classmethod
    def read(cls, text: str | None) -> Cursor:
        if not text:
            return cls()
        try:
            raw = json.loads(text)
        except ValueError:
            return cls()
        if not isinstance(raw, dict):
            return cls()
        ids = tuple(
            i for i in raw.get("diagnosed") or () if isinstance(i, str) and _is_id(i)
        )
        return cls(
            failure=raw.get("failure") if isinstance(raw.get("failure"), str) else None,
            success=raw.get("success") if isinstance(raw.get("success"), str) else None,
            diagnosed=ids[-CURSOR_IDS:],
        )

    def text(self) -> str:
        return json.dumps(
            {
                "failure": self.failure,
                "success": self.success,
                "diagnosed": list(self.diagnosed[-CURSOR_IDS:]),
            },
            sort_keys=True,
        )


def _is_id(text: str) -> bool:
    return len(text) == 64 and all(c in "0123456789abcdef" for c in text)


@dataclass(frozen=True)
class Diagnoser:
    """What the sensor diagnoses with: the component's engine, the manifest it
    built its assets from, and each dbt test's check."""

    engine: Callable[[], DexEngine]
    manifest: Mapping[str, Any]
    targets: Mapping[dg.AssetCheckKey, reader.CheckTarget]


def sensor_name(project: str | None) -> str:
    """``dex_diagnose_<dbt project>``: one sensor per Dex component, named the
    same on every load so Dagster keeps its cursor, and apart from another
    component's in the same code location."""

    if not project:
        return SENSOR_NAME
    if re.fullmatch(r"[A-Za-z0-9_]+", project):
        return f"{SENSOR_NAME}_{project}"
    # A name Dagster would refuse: normalized, with a digest of the name as
    # written, so two projects never share a sensor.
    part = re.sub(r"[^A-Za-z0-9_]+", "_", project)
    digest = hashlib.sha256(project.encode("utf-8")).hexdigest()[:8]
    return f"{SENSOR_NAME}_{part}_{digest}"


def diagnosis_sensor(
    diagnoser: Diagnoser, *, name: str = SENSOR_NAME
) -> dg.SensorDefinition:
    """The diagnosis sensor, named ``name``, running by default."""

    @dg.sensor(
        name=name,
        minimum_interval_seconds=MINIMUM_INTERVAL,
        default_status=dg.DefaultSensorStatus.RUNNING,
        description=(
            "Diagnoses each failing dbt test's incident with Dex and writes the "
            "cause onto the check's asset as dex_diagnosis: codes and identifiers."
        ),
    )
    def dex_diagnose(context: dg.SensorEvaluationContext) -> dg.SensorResult:
        return tick(context.instance, context.cursor, diagnoser)

    return dex_diagnose


def tick(
    instance: dg.DagsterInstance, cursor_text: str | None, diagnoser: Diagnoser
) -> dg.SensorResult:
    """One evaluation: the runs that finished since the cursor, each failed
    check's incident diagnosed once, and the cursor moved past them."""

    cursor = Cursor.read(cursor_text)
    runs: list[str] = []
    for name, event_type in _STATUSES:
        found = instance.fetch_run_status_changes(
            event_type,
            limit=RUNS_PER_TICK,
            cursor=getattr(cursor, name),
            ascending=True,
        )
        for record in found.records:
            run = record.event_log_entry.run_id
            if isinstance(run, str) and run and run not in runs:
                runs.append(run)
        if found.cursor:
            setattr(cursor, name, found.cursor)
    failed: dict[dg.AssetCheckKey, list[str]] = {}
    for run in runs:
        for key in reader.failed_checks(instance, run):
            if key in diagnoser.targets:
                failed.setdefault(key, []).append(run)
    diagnosed = list(cursor.diagnosed)
    events = list(_diagnose(instance, failed, diagnoser, diagnosed))
    cursor.diagnosed = tuple(diagnosed)
    if not events:
        return dg.SensorResult(
            skip_reason=dg.SkipReason("no_new_incident"), cursor=cursor.text()
        )
    return dg.SensorResult(asset_events=events, cursor=cursor.text())


def _diagnose(
    instance: dg.DagsterInstance,
    failed: Mapping[dg.AssetCheckKey, Sequence[str]],
    diagnoser: Diagnoser,
    diagnosed: list[str],
) -> Iterable[dg.AssetObservation]:
    """One observation per incident a failed check belongs to, written once.

    An incident still open is diagnosed. One that closed before the sensor read
    it (the test failed and then passed twice between ticks) is recorded as
    ``not_diagnosed`` with ``not_open``, so the failure still leaves an entry.
    """

    for key, runs in failed.items():
        target = diagnoser.targets[key]
        source = reader.source({target: reader.evaluations(instance, key)})
        written: set[str] | None = None
        for first_run, is_open in _incidents_of(target, source, runs):
            subject = target.subject
            incident = dc.incident_id(subject.kind, subject.key, first_run)
            if incident in diagnosed:
                continue
            if written is None:
                written = _written(instance, key.asset_key)
            if incident in written:
                continue
            if is_open:
                entry = _entry(diagnoser, target, source, first_run)
            else:
                entry = _undiagnosed(
                    diagnoser, target, first_run, dc.Status.NOT_DIAGNOSED, "not_open"
                )
            if entry is None:
                continue
            diagnosed.append(entry.incident.id)
            if entry.incident.id != incident:
                diagnosed.append(incident)
            yield dg.AssetObservation(
                asset_key=key.asset_key,
                metadata={METADATA_KEY: dg.MetadataValue.json(entry.metadata())},
            )


def _incidents_of(
    target: reader.CheckTarget, source: ExtraSource, runs: Sequence[str]
) -> list[tuple[str, bool]]:
    """Each incident one of ``runs`` failed in: its first failing run, and
    whether it is still open, by the lifecycle rule the diagnosis folds with.

    Folded here rather than read off the history by a rule of the sensor's own:
    an incident closes only after consecutive passes, so a test that flaps
    stays one incident, and the id looked up before diagnosing has to be the
    one the diagnosis names.
    """

    fold = fold_incidents(
        source.observations,
        sources=[source.history],
        current_subjects=[target.subject],
        now=datetime.now(UTC),
    )
    wanted = set(runs)
    found: list[tuple[str, bool]] = []
    for incident in fold.incidents:
        if incident.subject != target.subject:
            continue
        failing = [o.run for o in incident.observations if o.outcome == "bad"]
        if not wanted.intersection(failing):
            continue
        first = incident.onset.through.run if incident.onset else failing[0]
        found.append((first, incident.state == "open" and incident.onset is not None))
    return found


def _spend(engine: DexEngine) -> dc.SpendCodes:
    from ..storage import lock_scope_of

    scope = lock_scope_of(engine.store)
    return dc.SpendCodes(
        paradigm=engine.paradigm,
        lock_scope=scope.value if scope is not None else "unknown",
    )


def _undiagnosed(
    diagnoser: Diagnoser,
    target: reader.CheckTarget,
    first_run: str,
    status: dc.Status,
    reason: str,
    spend: dc.SpendCodes | None = None,
) -> dc.DiagnosisCodes | None:
    subject = target.subject
    try:
        return dc.undiagnosed(
            subject_kind=subject.kind,
            subject=subject.key,
            test=target.test,
            first_run=first_run,
            status=status,
            reason=reason,
            spend=spend if spend is not None else _spend(diagnoser.engine()),
        )
    except ValueError:
        return None


def _entry(
    diagnoser: Diagnoser,
    target: reader.CheckTarget,
    source: ExtraSource,
    first_run: str,
) -> dc.DiagnosisCodes | None:
    """The ``dex_diagnosis`` entry for one failed check's incident."""

    subject = target.subject
    engine = diagnoser.engine()
    spend = _spend(engine)

    def undiagnosed(status: dc.Status, reason: str) -> dc.DiagnosisCodes | None:
        return _undiagnosed(diagnoser, target, first_run, status, reason, spend)

    code: str | None = None
    result: dc.DiagnoseCodesResult | None = None
    try:
        result = engine.diagnose_codes(
            [target.model] if target.model else None,
            extra=[source],
            exclusive=True,
            manifest=diagnoser.manifest,
        )
    except dc.DiagnoseCodesError as error:
        code = error.code
    if code is not None or result is None:
        reason = code or "unexpected_error"
        status = dc.Status.UNCHECKED if reason in _UNCHECKED else dc.Status.REFUSED
        return undiagnosed(status, reason)
    carried = dc.subject_ref(subject.key)
    for diagnosis in result.diagnoses:
        if diagnosis.incident.subject == carried and target.test in (
            diagnosis.incident.tests
        ):
            return diagnosis
    for skipped in result.not_diagnosed:
        if skipped.subject == carried:
            return undiagnosed(dc.Status.NOT_DIAGNOSED, skipped.reason)
    return undiagnosed(dc.Status.NOT_DIAGNOSED, "not_found")


def _written(instance: dg.DagsterInstance, asset_key: dg.AssetKey) -> set[str]:
    """The incident ids the asset's recent ``dex_diagnosis`` entries name: the
    sensor's own entries, read for that one key and nothing else."""

    ids: set[str] = set()
    found = instance.fetch_observations(asset_key, limit=OBSERVATIONS_READ)
    for record in found.records:
        observation = record.asset_observation
        value = observation.metadata.get(METADATA_KEY) if observation else None
        payload = getattr(value, "value", None)
        if not isinstance(payload, Mapping):
            continue
        incident = payload.get("incident")
        if isinstance(incident, Mapping):
            found_id = incident.get("id")
            if isinstance(found_id, str) and _is_id(found_id):
                ids.add(found_id)
    return ids


__all__ = [
    "METADATA_KEY",
    "SENSOR_NAME",
    "Cursor",
    "Diagnoser",
    "diagnosis_sensor",
    "sensor_name",
    "tick",
]
