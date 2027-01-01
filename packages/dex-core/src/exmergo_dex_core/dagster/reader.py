"""A dbt test's check history in the Dagster instance, as incident observations (#1730).

The diagnosis sensor hands :meth:`~exmergo_dex_core.engine.DexEngine.diagnose_codes`
one source it read itself: every evaluation the instance still holds of the
failing test's asset check, each as an
:class:`~exmergo_dex_core.maintain.observations.Observation` (``good`` for
a check that passed, ``bad`` for one that failed), under the source name
``dagster``. The fold reads that history exactly as it reads
Elementary's: the last pass before the failure bounds the break, and the first
failure after it opens the incident.

**Typed fields only.** An execution record is read for its status, its run id,
its storage id and its time, and the evaluation it carries for its severity, an
enum. Never its ``description``, its ``metadata`` or an event's message: dbt
and Dagster put a test's failing rows, a cast's failing value and a run's tags
there, and nothing read from them could be shown to hold no value. A canary
test (``tests/orchestration/test_diagnosis_sensor.py``) plants a sentinel in
each and searches every output for it.

The history is bounded (:data:`HISTORY_LIMIT` evaluations, newest first), so a
failure older than that has no observed pass before it and reads ``unknown``,
as a source's retention reads.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

import dagster as dg
from dagster._core.storage.asset_check_execution_record import (
    AssetCheckExecutionRecord,
    AssetCheckExecutionRecordStatus,
)

from ..maintain.incident_sources import ExtraSource
from ..maintain.incidents import SourceHistory
from ..maintain.observations import Observation, RunRef, Subject

#: The source name the fold and the result carry.
SOURCE = "dagster"

#: How many evaluations of one check are read, newest first.
HISTORY_LIMIT = 50

_STATUSES = {
    AssetCheckExecutionRecordStatus.SUCCEEDED,
    AssetCheckExecutionRecordStatus.FAILED,
}
_MAX_RUN = 128
_PAGE = 500


@dataclass(frozen=True)
class CheckTarget:
    """One dbt test's asset check, as the component built it: the check's key,
    the test's ``unique_id`` (from the check spec's own metadata, not from any
    event), the tested model's selector name and its claim, if Dex rendered it."""

    key: dg.AssetCheckKey
    test: str
    model: str | None
    claim: str | None = None

    @property
    def subject(self) -> Subject:
        return Subject.of(self.test, self.claim)


@dataclass(frozen=True)
class Evaluation:
    """One evaluation of a check, read from typed fields alone."""

    storage_id: int
    run: str
    passed: bool
    at: datetime
    severity: str | None


def evaluations(
    instance: dg.DagsterInstance,
    key: dg.AssetCheckKey,
    *,
    limit: int = HISTORY_LIMIT,
) -> list[Evaluation]:
    """The check's evaluations the instance holds, oldest first."""

    records = instance.event_log_storage.get_asset_check_execution_history(
        key, limit=limit, status=_STATUSES
    )
    found = [e for record in records if (e := _evaluation(record)) is not None]
    return sorted(found, key=lambda e: e.storage_id)


def _evaluation(record: AssetCheckExecutionRecord) -> Evaluation | None:
    run = record.run_id
    if not isinstance(run, str) or not run or len(run) > _MAX_RUN:
        return None
    return Evaluation(
        storage_id=int(record.id),
        run=run,
        passed=record.status is AssetCheckExecutionRecordStatus.SUCCEEDED,
        at=datetime.fromtimestamp(float(record.create_timestamp), tz=UTC),
        severity=_severity(record),
    )


def _severity(record: AssetCheckExecutionRecord) -> str | None:
    """The evaluation's severity enum's name (``ERROR``, ``WARN``), else
    ``None``. Only the enum is read off the evaluation."""

    event = record.event
    dagster_event = event.dagster_event if event is not None else None
    data = dagster_event.event_specific_data if dagster_event is not None else None
    severity = getattr(data, "severity", None)
    if isinstance(severity, dg.AssetCheckSeverity):
        return severity.value
    return None


def source(targets: Mapping[CheckTarget, list[Evaluation]]) -> ExtraSource:
    """The ``dagster`` source the fold reads: each target's evaluations as
    observations, and every run they were read from.

    A run's sequence is the smallest storage id of its evaluations, so the
    runs order as the instance recorded them and two checks of one run share
    one point.
    """

    first: dict[str, int] = {}
    at: dict[str, datetime] = {}
    for history in targets.values():
        for evaluation in history:
            seen = first.get(evaluation.run)
            if seen is None or evaluation.storage_id < seen:
                first[evaluation.run] = evaluation.storage_id
                at[evaluation.run] = evaluation.at
    observations = tuple(
        Observation(
            subject=target.subject,
            test=target.test,
            outcome="good" if evaluation.passed else "bad",
            source=SOURCE,
            run=evaluation.run,
            sequence=first[evaluation.run],
            at=evaluation.at,
            severity=evaluation.severity,
        )
        for target, history in targets.items()
        for evaluation in history
    )
    runs = tuple(
        RunRef(run=run, sequence=sequence, at=at[run])
        for run, sequence in sorted(first.items(), key=lambda item: item[1])
    )
    return ExtraSource(
        name=SOURCE,
        observations=observations,
        history=SourceHistory(name=SOURCE, runs=runs),
    )


def failed_checks(instance: dg.DagsterInstance, run_id: str) -> list[dg.AssetCheckKey]:
    """The checks a run evaluated as failed, read from each evaluation's typed
    ``asset_key``, ``check_name`` and ``passed``."""

    failed: list[dg.AssetCheckKey] = []
    cursor: str | None = None
    while True:
        connection = instance.get_records_for_run(
            run_id,
            cursor=cursor,
            of_type=dg.DagsterEventType.ASSET_CHECK_EVALUATION,
            limit=_PAGE,
        )
        for record in connection.records:
            dagster_event = record.event_log_entry.dagster_event
            data = (
                dagster_event.event_specific_data if dagster_event is not None else None
            )
            if not isinstance(data, dg.AssetCheckEvaluation) or data.passed:
                continue
            key = dg.AssetCheckKey(data.asset_key, data.check_name)
            if key not in failed:
                failed.append(key)
        if not connection.has_more:
            return failed
        cursor = connection.cursor


__all__ = [
    "HISTORY_LIMIT",
    "SOURCE",
    "CheckTarget",
    "Evaluation",
    "evaluations",
    "failed_checks",
    "source",
]
