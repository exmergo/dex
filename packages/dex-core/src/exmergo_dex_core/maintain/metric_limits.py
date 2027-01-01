"""A metric's declared limit, held to its live value (#2055).

`maintain verify` holds columns and models to their declarations. This is the same
for a metric: the limit Dex records beside it (:mod:`..metric_annotations`) against
the value the semantic layer gives it over the declared period.

- **The layer computes the metric.** Its own definition is rendered by its own
  backend and run through the governed spine every ``explore semantic query`` takes,
  so no second definition of the metric exists to diverge.
- **Unmeasured never reads as within the limit.** A metric that could not be
  computed, returned no value, or was cut short is ``unchecked`` with a reason code.
- **Nothing is spent unasked.** Every statement is priced first and joins verify's
  one offer. A query only the vendor can run has no price and no ceiling, so it is
  sent only where the caller asked for the vendor (``api``).
"""

from __future__ import annotations

import contextlib
import datetime
import math
import shlex
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import Enum
from functools import partial
from typing import TYPE_CHECKING, Any

import yaml

from ..cache import match_identifier
from ..errors import DexError
from ..guards.cost_guard import CostGuardError
from ..metric_annotations import AnnotatedMetric, MetricLimit
from ..semantic_catalog import MetricInfo
from .declared_facts import _refusal
from .drift import DriftFinding
from .drift_codes import DriftCode

if TYPE_CHECKING:
    from ..engine import DexEngine

__all__ = ["CLASS", "LimitCheck", "LimitReason", "LimitResult"]

#: The finding class, as ``suppressed`` and the offer name it.
CLASS = "metric_limit"

#: How many groups outside the limit a record and a finding list.
GROUP_CAP = 20


class LimitReason(str, Enum):
    """Why a declared limit was not judged."""

    NOT_CONFIRMED = "not_confirmed"
    COST_NOT_BOUNDABLE = "cost_not_boundable"
    NO_QUERY_RUNTIME = "no_query_runtime"
    NO_VALUE = "no_value"
    TRUNCATED = "truncated"
    PERIOD_UNSUPPORTED = "period_unsupported"
    TIME_REQUIRED = "time_required"
    INVALID_LIMIT = "invalid_limit"
    STALE_DEFINITION = "stale_definition"
    REFUSED = "refused"
    QUERY_FAILED = "query_failed"


@dataclass
class LimitResult:
    """One record per declared limit in scope, and what they add to the report."""

    records: list[dict[str, Any]] = field(default_factory=list)
    findings: list[DriftFinding] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    suppressed: str | None = None
    offer: Any = None


@dataclass
class _Check:
    """One limit on its way to a verdict."""

    metric: Any
    record: dict[str, Any]
    limit: MetricLimit | None = None
    query: Any = None
    #: The group-by token the period itself added, which is no group.
    period_token: str | None = None
    prepared: Any = None

    def unchecked(self, reason: LimitReason, detail: str) -> None:
        self.record.update(status="unchecked", reason_code=reason.value, detail=detail)

    @property
    def settled(self) -> bool:
        return "status" in self.record


def _today() -> datetime.date:
    return datetime.datetime.now(datetime.UTC).date()


class LimitCheck:
    """Every limit one ``maintain verify`` holds a metric to.

    ``scope`` is the names the command was given, lowered, or None for all: a
    metric's own name, or a model the layer says it reads. ``api`` sends the
    queries to the vendor, ``local`` has dex execute where the configured
    deployment would not.
    """

    def __init__(
        self,
        engine: DexEngine,
        *,
        scope: set[str] | None = None,
        api: bool = False,
        local: bool = False,
    ) -> None:
        self._engine = engine
        self._scope = scope
        self._api = api
        self._local = local
        #: Each project model's label to the relation it builds, where the caller
        #: has read them: a semantic model names its relation, which an ``alias``
        #: spells unlike the model.
        self.model_relations: Mapping[str, str] = {}
        #: The dbt metrics whose limit in YAML is not the compiled one.
        self._stale: set[str] = set()
        self._checks: list[_Check] | None = None
        self._backend: Any = None
        self._planned = False
        self.done = False
        self.result = LimitResult()

    # ---- what is declared ----------------------------------------------------

    def declared(self) -> bool:
        """Whether a metric in scope declares a limit. Reads files alone."""

        if self._checks is None:
            self._checks = []
            try:
                view = self._catalog()
            except (DexError, ValueError, OSError) as exc:
                self.result.suppressed = (
                    f"the semantic layer's metrics could not be read: {exc}"
                )
                return False
            if view is None:
                self.result.suppressed = "the project declares no semantic layer"
                return False
            metrics = {metric.name: metric for metric in view.metrics}
            models = {model.name: model for model in view.semantic_models}
            for metric in view.metrics:
                annotated = metric.annotations
                if annotated is None or not self._selected(metric, models):
                    continue
                if metric.name not in self._stale:
                    self._checks.append(self._check(metric, annotated, metrics))
            self._checks.extend(
                self._stale_check(metrics.get(name) or MetricInfo(name=name, type=""))
                for name in sorted(self._stale)
                if self._selected(
                    metrics.get(name) or MetricInfo(name=name, type=""), models
                )
            )
            # An uncompiled metric names no model yet, so a selector that is not a
            # metric's own name may or may not mean it: said, never left out.
            unplaced = sorted(
                self._stale - set(metrics) - {c.metric.name for c in self._checks}
            )
            known = {name.lower() for name in (*metrics, *self._stale)}
            if unplaced and self._scope is not None and self._scope - known:
                note = (
                    f"{', '.join(unplaced)} declares a limit and is not compiled yet, "
                    "so whether it reads the selected model is not known; re-run "
                    "`dbt parse`, then verify again"
                )
                self.result.warnings.append(note)
                if not self._checks:
                    self.result.suppressed = note
            elif not self._checks:
                self.result.suppressed = "no metric " + (
                    "in scope declares a limit"
                    if self._scope is not None
                    else "declares a limit"
                )
        return bool(self._checks)

    def _catalog(self) -> Any:
        """The repository's catalog: the definitions a limit is written beside,
        whatever deployment answers queries."""

        source = self._engine.semantic_catalog_source()
        if not self._dbt_annotated(source):
            return None
        read = getattr(source, "semantic_catalog", None)
        if read is None:
            return None
        view = read()
        companions = getattr(source, "companions", None)
        if callable(companions):
            self.result.warnings.extend(companions().problems)
        return view

    def _dbt_annotated(self, source: Any) -> bool:
        """Whether a dbt layer is worth resolving. A project with no semantic
        layer, or none of whose metrics Dex annotates, is most of them, and
        resolving its join graph is the expensive part of the catalog."""

        if self._engine.config.semantic.vendor != "dbt" or source.name != "dbt":
            return True
        from .. import dbt_project
        from ..dbt_semantic import read_semantic_manifest
        from ..guards.pii_meta import entry_meta
        from ..metric_annotations import native_annotations

        project = self._engine.project_dir()
        stale = dbt_project.stale_semantic_files(project)
        path = dbt_project.semantic_manifest_file(project)
        found = read_semantic_manifest(project, path)

        def stated(entries: Any) -> dict[str, Any]:
            read = {
                str(entry.get("name")): native_annotations(entry_meta(entry))
                for entry in entries or []
                if isinstance(entry, dict)
            }
            return {name: a.data() if a else None for name, a in read.items()}

        compiled = stated(found[0].get("metrics")) if found is not None else {}
        # The repository is what declares a limit, so one the compiled layer does
        # not hold yet is unchecked, never judged as it was or left out.
        for name in stale:
            with contextlib.suppress(OSError, UnicodeDecodeError, yaml.YAMLError):
                raw = yaml.safe_load((project / name).read_text(encoding="utf-8"))
                self._stale |= {
                    metric
                    for metric, limit in stated(raw.get("metrics")).items()
                    if limit != compiled.get(metric)
                }
        return bool(self._stale) or any(compiled.values())

    def _selected(self, metric: Any, models: dict[str, Any]) -> bool:
        if self._scope is None:
            return True
        names = {metric.name.lower()}
        for name in metric.semantic_models or ():
            names.add(name.lower())
            model = models.get(name)
            if ref := getattr(model, "model_ref", None):
                names.add(str(ref).lower())
            if relation := getattr(model, "relation", None):
                names.update(
                    label.lower()
                    for label, built in self.model_relations.items()
                    if match_identifier(built, [relation])
                )
        return bool(names & self._scope)

    def _stale_check(self, metric: Any) -> _Check:
        check = _Check(
            metric=metric,
            record={"metric": metric.name, "source": {"kind": "native_metadata"}},
        )
        check.unchecked(
            LimitReason.STALE_DEFINITION,
            "its declared limit changed after the semantic manifest was compiled; "
            "re-run `dbt parse`, then verify again",
        )
        return check

    def _check(
        self, metric: Any, annotated: AnnotatedMetric, metrics: dict[str, Any]
    ) -> _Check:
        record: dict[str, Any] = {
            "metric": metric.name,
            "source": annotated.source.model_dump(mode="json", exclude_none=True),
        }
        limit = annotated.annotations.limit
        check = _Check(metric=metric, record=record, limit=limit)
        if limit is None:
            check.unchecked(
                LimitReason.INVALID_LIMIT,
                f"its declared limit could not be read: {annotated.problem}",
            )
            return check
        from ..explore.semantic.period import PeriodRequest

        record["limit"] = limit.bounds_data()
        group_by = tuple(limit.group_by)
        if isinstance(limit.period, str):
            record["period"] = limit.period
            request = PeriodRequest(group_by=group_by, metrics=metrics)
        else:
            try:
                start, end = limit.period.bounds(_today())
            except (ValueError, OverflowError):
                record["period"] = limit.period.model_dump()
                check.unchecked(
                    LimitReason.PERIOD_UNSUPPORTED,
                    "the period reaches back before the calendar begins",
                )
                return check
            record["period"] = {
                **limit.period.model_dump(),
                "first_day": str(start),
                "last_day": str(end - datetime.timedelta(days=1)),
            }
            request = PeriodRequest(
                start=start,
                end=end,
                grain=limit.period.grain,
                last=limit.period.last,
                time=limit.time,
                group_by=group_by,
                metrics=metrics,
            )
        if group_by:
            record["group_by"] = list(group_by)
        check.query = request
        return check

    # ---- pricing -------------------------------------------------------------

    def cost(self, adapter: Any) -> tuple[float, int]:
        """``(estimate, statements)`` for what Dex would run on ``adapter``.

        Free: rendering, the PII gate, the relation pre-check and a dry run."""

        self._plan()
        for check in self._checks or ():
            if check.settled or self._api or check.prepared is not None:
                continue
            with _reasons(check):
                check.prepared = self._backend.prepare(check.query, adapter)
        ready = [c.prepared for c in self._checks or () if c.prepared is not None]
        return sum(p.estimate for p in ready), len(ready)

    def _plan(self) -> None:
        """Who answers, and the query each limit asks: files alone, no connection."""

        if self._planned or not self.declared():
            return
        self._planned = True
        pending = [c for c in self._checks or () if not c.settled]
        if not pending:
            return
        backend = self._resolve(pending)
        if backend is None:
            return
        for check in pending:
            self._translate(check, backend)

    def _resolve(self, pending: list[_Check]) -> Any:
        """The backend that answers, or None with every limit marked unchecked."""

        from ..explore.semantic import (
            SemanticBackendError,
            governed_layer,
            resolve_semantic_layer,
        )

        if self._api:
            # A refusal is the caller's: they named an execution this layer lacks.
            self._backend = resolve_semantic_layer(self._engine, api=True)
            return self._backend
        try:
            backend = governed_layer(self._engine, local=self._local)
        except SemanticBackendError as exc:
            for check in pending:
                check.unchecked(LimitReason.QUERY_FAILED, str(exc))
            return None
        if backend is None:
            for check in pending:
                self._not_boundable(check)
            return None
        if not callable(getattr(backend, "prepare", None)) or not callable(
            getattr(backend, "period_query", None)
        ):
            vendor = getattr(backend, "vendor", "") or type(backend).__name__
            for check in pending:
                check.unchecked(
                    LimitReason.NO_QUERY_RUNTIME,
                    f"the '{vendor}' semantic layer has no runtime dex can compute a "
                    "metric with, so its limit is declared and not checked",
                )
            return None
        self._backend = backend
        for note in getattr(backend, "disclosure", list)():
            self.result.warnings.append(note)
        return backend

    def _translate(self, check: _Check, backend: Any) -> None:
        request = check.query
        with _reasons(check):
            check.query = backend.period_query(check.metric, request)
            added = [t for t in check.query.group_by if t not in request.group_by]
            check.period_token = added[0] if added else None
            if check.period_token is not None:
                self._say_period_value(check, request)

    def _say_period_value(self, check: _Check, request: Any) -> None:
        """Say which value of the period a cumulative metric's limit is held to.

        The layer's definition decides the value; one taken at the period's start reads
        like the period's total, so it is named on the record and in a warning.
        """

        from ..explore.semantic.period import cumulative_period_values

        name = check.metric.name
        for value in cumulative_period_values(check.metric, request):
            own = value.metric == name
            if own:
                check.record["period_agg"] = value.period_agg
                if value.day is not None:
                    check.record["value_day"] = str(value.day)
            if value.period_agg != "first":
                continue
            subject = (
                f"{name} is cumulative"
                if own
                else f"{name} reads the cumulative metric {value.metric}"
            )
            on = ""
            if value.day is not None:
                starts = {
                    "day": f"{value.day}",
                    "week": f"the week starting {value.day}",
                    "month": f"{value.day:%Y-%m}",
                    "quarter": f"the quarter starting {value.day}",
                }.get(value.grain, f"{value.day} 00:00")
                on = f" ({starts}, or the next {value.grain} with data)"
            warning = (
                f"{subject} with period_agg: first, so its declared limit is held to "
                f"the value for the first {value.grain} of the {request.grain}{on}, "
                "not to its closing value. Set period_agg: last on "
                f"{value.metric} for that one"
            )
            if warning not in self.result.warnings:
                self.result.warnings.append(warning)

    def _not_boundable(self, check: _Check) -> None:
        """The vendor is the only one that would run it: say so, and how to."""

        from ..explore.semantic.period import metricflow_period_query

        with _reasons(check):
            query = metricflow_period_query(check.metric, check.query)
            self._say_period_value(check, check.query)
            command = ["dex", "explore", "semantic", "query", *query.metrics]
            for token in query.group_by:
                command += ["--group-by", token]
            for clause in query.where:
                command += ["--where", clause]
            check.record["command"] = shlex.join([*command, "--api"])
            check.unchecked(
                LimitReason.COST_NOT_BOUNDABLE,
                "the hosted layer runs this query itself, so dex can neither price "
                "nor cap it and did not send it. A person can run `command`, pass "
                "--api to have the vendor run every limit, or pass --local to have "
                "dex run it from the repository's own project under the cost guard",
            )

    # ---- running -------------------------------------------------------------

    def run(
        self,
        adapter: Any,
        handshake: Callable[[float, int], Any | None],
    ) -> LimitResult:
        """Judge every declared limit, behind ``handshake`` where dex pays."""

        self.done = True
        if not self.declared():
            return self.result
        estimate, count = self.cost(adapter)
        offer = handshake(estimate, count) if count else None
        self.result.offer = offer
        for check in self._checks or ():
            if check.settled:
                continue
            if self._api:
                self._judge(check, partial(self._backend.query, check.query))
            elif offer is not None:
                check.unchecked(
                    LimitReason.NOT_CONFIRMED,
                    "computing the metric is a query, offered with its price; it was "
                    "not run",
                )
            else:
                self._judge(check, check.prepared.execute)
        self._finish()
        return self.result

    def unreachable(self, reason: str) -> LimitResult:
        """No connection to compute on: every declared limit is unchecked."""

        self.done = True
        if self.declared():
            for check in self._checks or ():
                if not check.settled:
                    check.unchecked(LimitReason.QUERY_FAILED, reason)
            self._finish()
        return self.result

    @property
    def needs_connection(self) -> bool:
        """Whether Dex's own connection is what computes the declared limits."""

        if self._api or not self.declared():
            return False
        self._plan()
        return any(not check.settled for check in self._checks or ())

    def _finish(self) -> None:
        self.result.records = [check.record for check in self._checks or ()]
        if all(r["status"] == "unchecked" for r in self.result.records):
            reasons = sorted({r["reason_code"] for r in self.result.records})
            self.result.suppressed = (
                "no declared limit was judged: "
                + ", ".join(reasons)
                + " (see data.metric_limits)"
            )

    def _judge(self, check: _Check, execute: Callable[[], Any]) -> None:
        with _reasons(check):
            answer = execute()
            for line in answer.warnings:
                if line not in self.result.warnings:
                    self.result.warnings.append(line)
            for line in answer.notes:
                if line not in self.result.notes:
                    self.result.notes.append(line)
            check.record["execution"] = answer.execution
            self._verdict(check, answer)

    def _verdict(self, check: _Check, answer: Any) -> None:
        limit = check.limit
        assert limit is not None  # noqa: S101 - an unreadable limit is settled
        columns = [str(column) for column in answer.columns]
        wanted = check.metric.name.lower()
        position = next(
            (i for i, name in enumerate(columns) if name.lower() == wanted), None
        )
        if position is None:
            check.unchecked(
                LimitReason.QUERY_FAILED,
                f"the result has no column for the metric, only {', '.join(columns)}",
            )
            return
        skip = {position}
        if check.period_token is not None:
            token = check.period_token.lower()
            skip |= {i for i, name in enumerate(columns) if name.lower() == token}
        grouped = [i for i in range(len(columns)) if i not in skip]

        measured: list[tuple[dict[str, Any], Decimal]] = []
        empty = 0
        for row in answer.cells:
            value = _number(row[position])
            if value is None:
                empty += 1
                continue
            measured.append(({columns[i]: row[i] for i in grouped}, value))
        outside = [(g, v) for g, v in measured if not limit.allows(v)]

        record = check.record
        if grouped:
            record["groups_checked"] = len(measured)
            record["groups_without_value"] = empty
            if outside:
                record["groups_outside_count"] = len(outside)
                record["groups_outside"] = [
                    {"group": group, "value": _plain(value)}
                    for group, value in outside[:GROUP_CAP]
                ]
        elif measured:
            record["value"] = _plain(measured[0][1])
        if outside:
            record["status"] = "contradicted"
            if answer.truncated:
                record["complete"] = False
            self.result.findings.append(self._finding(check, outside))
        elif answer.truncated:
            check.unchecked(
                LimitReason.TRUNCATED,
                f"the result was cut at {len(answer.cells)} groups and none of those "
                "is outside the limit, which says nothing of the rest",
            )
        elif not measured or empty:
            check.unchecked(
                LimitReason.NO_VALUE,
                f"{empty} of {empty + len(measured)} groups have no value"
                if measured
                else "the metric has no value over this period: no rows, or NULL",
            )
        else:
            record["status"] = "satisfied"

    def _finding(
        self, check: _Check, outside: list[tuple[dict[str, Any], Decimal]]
    ) -> DriftFinding:
        record, limit = check.record, check.limit
        assert limit is not None  # noqa: S101 - an unreadable limit is settled
        name = check.metric.name
        period = record["period"]
        over = (
            "over all time"
            if isinstance(period, str)
            else f"from {period['first_day']} to {period['last_day']}"
        )
        if "groups_outside" in record:
            what = (
                f"{name} is outside its declared limit ({limit.describe()}) in "
                f"{len(outside)} of {record['groups_checked']} groups {over}"
            )
        else:
            what = (
                f"{name} is {_plain(outside[0][1])} {over}, outside its declared "
                f"limit ({limit.describe()})"
            )
        carried = ("limit", "period", "period_agg", "value_day", "value")
        listed = (
            "group_by",
            "groups_checked",
            "groups_outside_count",
            "groups_outside",
            "complete",
            "source",
        )
        return DriftFinding.builtin(
            axis="declaration",
            code=DriftCode.METRIC_OUT_OF_BOUNDS,
            identifier=name,
            severity="high",
            detail=what,
            data={
                "metric": name,
                **{key: record[key] for key in (*carried, *listed) if key in record},
            },
            impacted_metrics=[name],
        )


class _reasons:  # noqa: N801 - reads as a statement: `with _reasons(check):`
    """Turn a layer's refusal into the record's reason. A cost refusal is the
    command's, never one metric's, so it passes through."""

    def __init__(self, check: _Check) -> None:
        self._check = check

    def __enter__(self) -> None:
        return None

    def __exit__(self, _type: Any, exc: BaseException | None, _tb: Any) -> bool:
        from ..explore.semantic import SemanticBackendError, SemanticQueryRefusedError
        from ..explore.semantic.period import PeriodUnsupportedError, TimeRequiredError

        if exc is None or not isinstance(exc, Exception):
            return False
        if isinstance(exc, CostGuardError):
            return False
        if isinstance(exc, PeriodUnsupportedError):
            reason = LimitReason.PERIOD_UNSUPPORTED
        elif isinstance(exc, TimeRequiredError):
            reason = LimitReason.TIME_REQUIRED
        elif isinstance(exc, SemanticQueryRefusedError):
            reason = LimitReason.REFUSED
        else:
            reason = LimitReason.QUERY_FAILED
        detail = str(exc) if isinstance(exc, SemanticBackendError) else _refusal(exc)
        self._check.unchecked(reason, detail)
        return True


def _number(value: Any) -> Decimal | None:
    """A cell as an exact number, or None for NULL, NaN, infinity and non-numbers."""

    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _plain(value: Decimal) -> int | float:
    """``value`` as JSON carries it."""

    if value == value.to_integral_value():
        return int(value)
    plain = float(value)
    return plain if math.isfinite(plain) else 0.0
