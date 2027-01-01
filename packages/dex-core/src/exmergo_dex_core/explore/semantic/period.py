"""A metric over one stated period, as the query each layer reads (#2055).

A declared limit is evaluated over ``[start, end)``, whole calendar periods. Each
layer filters time in its own dialect, so each backend turns a
:class:`PeriodRequest` into its own :class:`~.model.SemanticQuery` here, and the
query then meets the same gates as one a person wrote.

**A windowed metric is refused rather than misread.** A cumulative metric, a time
offset, a rolling window or a window function takes its value from rows outside the
period, or needs the time axis in the grouping, so a plain filter would cut the
rows the value is made of. MetricFlow answers one where the query groups by the
period itself, which is one value only when the period is one bucket; everything
else is :class:`PeriodUnsupportedError`.
"""

from __future__ import annotations

import datetime
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from ...metricflow_dialect import METRIC_TIME, STANDARD_GRAINS, split_grain
from .backend import SemanticBackendError
from .model import SemanticQuery

__all__ = [
    "PeriodRequest",
    "PeriodUnsupportedError",
    "PeriodValue",
    "TimeRequiredError",
    "cube_period_query",
    "cumulative_period_values",
    "metricflow_period_query",
    "predicate_period_query",
    "slayer_period_query",
    "windowed",
]


class PeriodUnsupportedError(SemanticBackendError):
    """The metric cannot be evaluated over this period as one value."""


class TimeRequiredError(SemanticBackendError):
    """The layer states no time axis for the metric, and the limit names none."""


@dataclass(frozen=True)
class PeriodRequest:
    """``[start, end)`` as calendar dates, both None for all time.

    ``grain`` and ``last`` are the period as declared, ``time`` the dimension it is
    cut on where the limit names one, and ``metrics`` the layer's metrics by name,
    for following a derived metric to a windowed input.
    """

    start: datetime.date | None = None
    end: datetime.date | None = None
    grain: str | None = None
    last: int = 1
    time: str | None = None
    group_by: tuple[str, ...] = ()
    metrics: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PeriodValue:
    """Which of its values a cumulative metric reports for a whole period.

    ``grain`` is the metric's finest, so it has one value per ``grain``. ``day`` is the
    day the first of them starts on where ``period_agg`` is ``first``, and None where an
    offset moves the value out of the period. MetricFlow has no value for a ``grain``
    its window holds no row for, so the value is then the next one's that has a row.
    """

    metric: str
    period_agg: str
    grain: str
    day: datetime.date | None = None


#: SLayer's transforms over other rows of the result: every one reads past the
#: bucket it is on, or ranks buckets against each other.
_SLAYER_TRANSFORM = re.compile(
    r"\b(?:cumsum|change|change_pct|time_shift|first|last|lag|lead|"
    r"consecutive_periods|rank|percent_rank|dense_rank|ntile)\s*\("
)

_SLAYER_FORMULA = "formula"
_NAME = re.compile(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*")


def windowed(metric: Any, metrics: Mapping[str, Any]) -> bool:
    """Whether ``metric``, or a metric it is built from, reads past its period."""

    pending, seen = [metric], set()
    while pending:
        current = pending.pop()
        if current is None or current.name in seen:
            continue
        seen.add(current.name)
        params = current.vendor_params or {}
        composition = current.composition
        expression = (composition.expr if composition else None) or ""
        if (
            current.type == "cumulative"
            or params.get("requires_metric_time")
            or params.get("window")
            or params.get("partition")
            or params.get("rolling_window")
            or _SLAYER_TRANSFORM.search(expression)
        ):
            return True
        if composition is None:
            continue
        owner = current.name.rsplit(".", 1)[0] if "." in current.name else ""
        inputs = (
            composition.numerator,
            composition.denominator,
            *(composition.input_metrics or ()),
        )
        if current.type == _SLAYER_FORMULA:
            # A SLayer formula names the saved measures it reads in its text
            # alone, so every name in it that is one is followed.
            inputs += tuple(_NAME.findall(expression))
        pending.extend(
            metrics.get(name) or metrics.get(f"{owner}.{name}")
            for name in inputs
            if name
        )
    return False


def _refuse_windowed(metric: Any, request: PeriodRequest) -> None:
    if windowed(metric, request.metrics):
        raise PeriodUnsupportedError(
            f"{metric.name} is computed over a window of its own (cumulative, "
            "rolling, offset or a window function), so a period filter would cut the "
            "rows its value is made of"
        )


def _time(metric: Any, request: PeriodRequest, default: str | None = None) -> str:
    axis = request.time or default
    if axis is None:
        raise TimeRequiredError(
            f"the layer states no default time dimension for {metric.name}, so the "
            "limit has to name the one its period is cut on (`time:`)"
        )
    return axis


def metricflow_period_query(metric: Any, request: PeriodRequest) -> SemanticQuery:
    """MetricFlow's own filter grammar, on ``metric_time`` unless ``time`` is named."""

    group_by = list(request.group_by)
    over_window = windowed(metric, request.metrics)
    if over_window:
        if request.grain is None or request.last != 1 or request.time is not None:
            raise PeriodUnsupportedError(
                f"{metric.name} is cumulative or offset in time, so it has one value "
                "per period and none for several together: declare its limit over a "
                "single period (`period: {grain: month}`), on metric_time"
            )
        group_by.insert(0, f"{METRIC_TIME}__{request.grain}")
    if request.start is None:
        return SemanticQuery(metrics=[metric.name], group_by=group_by)
    name, named_grain = split_grain(request.time or METRIC_TIME, grains=STANDARD_GRAINS)
    # A window's rows are found by the bucket its value is reported on, so the
    # filter is on that bucket; any other metric is filtered by the day.
    grain = request.grain if over_window else (named_grain or "day")
    axis = f"{{{{ TimeDimension('{name}', '{grain}') }}}}"
    return SemanticQuery(
        metrics=[metric.name],
        group_by=group_by,
        where=[f"{axis} >= '{request.start}' and {axis} < '{request.end}'"],
    )


def cumulative_period_values(metric: Any, request: PeriodRequest) -> list[PeriodValue]:
    """What MetricFlow reports for the period, per cumulative metric in ``metric``.

    That is ``metric`` itself or every cumulative input it is built from. MetricFlow
    computes one at its finest grain and then keeps one value per period by
    ``period_agg``, which defaults to ``first``. A period no coarser than that grain has
    a single value, so nothing is picked and nothing is returned.
    """

    if request.start is None or request.grain is None:
        return []
    finer = STANDARD_GRAINS[: STANDARD_GRAINS.index(request.grain)]
    found: list[PeriodValue] = []
    pending, seen = [(metric, False)], set()
    while pending:
        current, offset = pending.pop()
        if current is None or (current.name, offset) in seen:
            continue
        seen.add((current.name, offset))
        params = current.vendor_params or {}
        if current.type == "cumulative":
            finest = next(iter(current.queryable_granularities or ()), "day")
            if finest not in finer:
                continue
            period_agg = params.get("period_agg") or "first"
            day = None
            if period_agg == "first" and not offset:
                day = request.start
                if finest == "week":
                    # The time spine is grouped by week and period together, so the
                    # first week is the one the period's first day falls in.
                    day -= datetime.timedelta(days=day.weekday())
            found.append(PeriodValue(current.name, period_agg, finest, day))
            continue
        composition = current.composition
        if composition is None:
            continue
        shifted = {
            *(params.get("offset_windows") or ()),
            *(params.get("offset_to_grain") or ()),
        }
        pending.extend(
            (request.metrics.get(name), offset or name in shifted)
            for name in (
                composition.numerator,
                composition.denominator,
                *(composition.input_metrics or ()),
            )
            if name
        )
    return sorted(found, key=lambda value: value.metric)


def _comparison(axis: str, request: PeriodRequest) -> list[str]:
    if request.start is None:
        return []
    return [f"{axis} >= '{request.start}' AND {axis} < '{request.end}'"]


def slayer_period_query(metric: Any, request: PeriodRequest) -> SemanticQuery:
    """SLayer's filter syntax, read relative to the metric's own model."""

    _refuse_windowed(metric, request)
    where: list[str] = []
    if request.start is not None:
        root = metric.name.rsplit(".", 1)[0]
        axis = _time(metric, request, next(iter(metric.time_axis or ()), None))
        where = _comparison(axis.removeprefix(f"{root}."), request)
    return SemanticQuery(
        metrics=[metric.name], group_by=list(request.group_by), where=where
    )


def cube_period_query(metric: Any, request: PeriodRequest) -> SemanticQuery:
    """Cube's JSON filter: ``inDateRange``, whose last day is included whole."""

    _refuse_windowed(metric, request)
    where: list[str] = []
    if request.start is not None and request.end is not None:
        cube = metric.name.rsplit(".", 1)[0]
        default = next(iter(metric.time_axis or ()), None)
        axis = _time(metric, request, default)
        where = [
            json.dumps(
                {
                    "member": axis if "." in axis else f"{cube}.{axis}",
                    "operator": "inDateRange",
                    "values": [
                        str(request.start),
                        str(request.end - datetime.timedelta(days=1)),
                    ],
                }
            )
        ]
    return SemanticQuery(
        metrics=[metric.name], group_by=list(request.group_by), where=where
    )


def predicate_period_query(metric: Any, request: PeriodRequest) -> SemanticQuery:
    """A SQL predicate over the layer's own field, for a layer whose filter is one
    (Metric Views, Semantic Views)."""

    _refuse_windowed(metric, request)
    where: list[str] = []
    if request.start is not None:
        where = _comparison(_time(metric, request), request)
    return SemanticQuery(
        metrics=[metric.name], group_by=list(request.group_by), where=where
    )
