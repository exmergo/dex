"""What Dex adds to a metric that the semantic layer does not define (#2055).

A semantic layer says how a metric is computed. It has no construct for the limit
the metric's value is held to, so Dex carries that fact beside the definition, and
these models are the record that it is Dex's addition and not the layer's own:

- :class:`MetricLimit` is the fact: the bounds, spelled as a column's ``range``,
  and the period and grouping the metric is evaluated at.
- :class:`MetricAnnotations` is everything Dex adds to one metric. ``limit`` is its
  first field; a later fact is a field here, never a second channel.
- :class:`AnnotationSource` says where it was written: in the metric's own
  metadata (dbt ``config.meta.dex``, SLayer and Cube ``meta.dex``, Ossie
  ``ai_context.dex``), or in a :class:`CompanionDocument` beside the file, for the
  layers that refuse a key their specification does not list (Databricks Metric
  Views, Snowflake Semantic Views).
- :class:`AnnotatedMetric` joins the two, and is what the catalog
  (:class:`~.semantic_catalog.MetricInfo`) and the drift baseline carry.

A malformed annotation is never dropped: it reads back as a ``problem``, so
``maintain verify`` reports the limit as unchecked instead of saying nothing.

A leaf: pydantic, and the bounds and metadata helpers.
"""

from __future__ import annotations

import datetime
from collections.abc import Iterator, Mapping
from decimal import Decimal
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from .guards.pii_meta import entry_meta
from .ranges import Bounds
from .semantic_declarations import DEX_META_KEY

__all__ = [
    "AnnotatedMetric",
    "AnnotationKind",
    "AnnotationSource",
    "CompanionDocument",
    "LimitPeriod",
    "MetricAnnotations",
    "MetricLimit",
    "annotation_problems",
    "native_annotations",
    "read_annotations",
]

#: The metadata keys that are Dex's additions to a metric. Any other key under
#: ``dex`` belongs to a different reader (a derived measure's ``unit``).
ANNOTATION_KEYS = ("limit",)

#: The whole of the data, spelled out so an unbounded evaluation is a decision.
ALL_TIME = "all"

Grain = Literal["day", "week", "month", "quarter", "year"]

_MONTHS = {"month": 1, "quarter": 3, "year": 12}


class _Strict(BaseModel):
    # An unknown key is a typo far more often than an extension, and a limit read
    # without it would be held to something its author did not write.
    model_config = ConfigDict(extra="forbid", strict=True)


class LimitPeriod(_Strict):
    """The last ``last`` complete periods of ``grain``, evaluated as one value.

    ``{grain: month}`` is the last complete month and ``{grain: day, last: 30}``
    one value over the last 30 complete days. The period in progress is never
    included: its value moves until it ends.
    """

    grain: Grain
    last: int = Field(default=1, ge=1, le=3660)

    def bounds(self, today: datetime.date) -> tuple[datetime.date, datetime.date]:
        """``[start, end)`` as calendar dates, for a check run on ``today``."""

        if self.grain in ("day", "week"):
            end = today
            if self.grain == "week":
                end -= datetime.timedelta(days=today.weekday())
            days = self.last * (7 if self.grain == "week" else 1)
            return end - datetime.timedelta(days=days), end
        step = _MONTHS[self.grain]
        index = today.year * 12 + today.month - 1
        index -= index % step
        return _month(index - self.last * step), _month(index)


def _month(index: int) -> datetime.date:
    return datetime.date(index // 12, index % 12 + 1, 1)


class MetricLimit(Bounds):
    """A metric's declared minimum, maximum or both, and when it is evaluated.

    ``time`` names the time dimension the period is cut on, needed only where the
    layer states no default time axis. ``group_by`` holds every group to the
    limit, in the layer's own dimension tokens.
    """

    period: LimitPeriod | Literal["all"]
    time: str | None = Field(default=None, min_length=1)
    group_by: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _numeric(self) -> MetricLimit:
        if self.calendar:
            raise ValueError("a metric limit is a number, not a date")
        if self.period == ALL_TIME and self.time is not None:
            raise ValueError("`time` cuts a period, and `period: all` has none")
        if any(not token.strip() or "," in token for token in self.group_by):
            raise ValueError("`group_by` is a list of dimension names")
        return self

    def allows(self, value: Decimal) -> bool:
        """Whether ``value`` is inside the limit. Compared as decimals: ``0.05`` is
        the limit its author wrote, not the binary float nearest it."""

        if self.min is not None:
            low = Decimal(str(self.min))
            if value < low or (value == low and not self.min_inclusive):
                return False
        if self.max is not None:
            high = Decimal(str(self.max))
            if value > high or (value == high and not self.max_inclusive):
                return False
        return True

    def bounds_data(self) -> dict[str, Any]:
        """The bounds alone, as declared: each side with its inclusiveness."""

        out: dict[str, Any] = {}
        for side in ("min", "max"):
            if (bound := getattr(self, side)) is not None:
                out[side] = bound
                out[f"{side}_inclusive"] = getattr(self, f"{side}_inclusive")
        return out

    def describe(self) -> str:
        """The limit in words: ``at most 0.05``."""

        parts = []
        if self.min is not None:
            parts.append(f"{'at least' if self.min_inclusive else 'above'} {self.min}")
        if self.max is not None:
            parts.append(f"{'at most' if self.max_inclusive else 'below'} {self.max}")
        return " and ".join(parts)

    def data(self) -> dict[str, Any]:
        """The limit as a payload, unset options left out."""

        out: dict[str, Any] = {
            **self.bounds_data(),
            "period": self.period
            if isinstance(self.period, str)
            else self.period.model_dump(),
        }
        if self.time is not None:
            out["time"] = self.time
        if self.group_by:
            out["group_by"] = list(self.group_by)
        return out


class MetricAnnotations(_Strict):
    """Every fact Dex adds to one metric."""

    limit: MetricLimit | None = None


class AnnotationKind(str, Enum):
    NATIVE_METADATA = "native_metadata"
    COMPANION_FILE = "companion_file"


class AnnotationSource(BaseModel):
    """Where an annotation was written. ``path`` is the companion file's, relative
    to the repository; native metadata sits in the definition's own file."""

    kind: AnnotationKind
    path: str | None = None


class AnnotatedMetric(BaseModel):
    """One metric's annotations with their source, or why they were not read."""

    source: AnnotationSource
    annotations: MetricAnnotations = Field(default_factory=MetricAnnotations)
    problem: str | None = None

    def data(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "source": self.source.model_dump(mode="json", exclude_none=True)
        }
        if self.annotations.limit is not None:
            out["limit"] = self.annotations.limit.data()
        if self.problem is not None:
            out["problem"] = self.problem
        return out


class CompanionDocument(_Strict):
    """A ``<view>.dex.yaml`` file: Dex's annotations for the metrics one view file
    declares, keyed by the name ``explore semantic list`` gives each metric."""

    version: Literal[1]
    metrics: dict[str, MetricAnnotations] = Field(default_factory=dict)


def problem_text(exc: ValidationError) -> str:
    """A validation failure as one line, without the input it was handed."""

    return "; ".join(
        f"{'.'.join(str(part) for part in error['loc']) or 'annotations'}: "
        f"{error['msg']}"
        for error in exc.errors(include_input=False, include_url=False)
    )


def read_annotations(block: Any, source: AnnotationSource) -> AnnotatedMetric | None:
    """``block`` (a metric's ``dex`` mapping) as annotations, or None where it
    states none of Dex's additions. Never raises: a malformed one is a problem."""

    if not isinstance(block, Mapping):
        return None
    stated = {key: block[key] for key in ANNOTATION_KEYS if key in block}
    if not stated:
        return None
    empty = [key for key, value in stated.items() if value is None]
    if empty:
        return AnnotatedMetric(source=source, problem=f"{empty[0]}: is empty")
    try:
        return AnnotatedMetric(
            source=source, annotations=MetricAnnotations.model_validate(stated)
        )
    except ValidationError as exc:
        return AnnotatedMetric(source=source, problem=problem_text(exc))


def native_annotations(metadata: Any) -> AnnotatedMetric | None:
    """The annotations in a metric's own metadata (``meta`` or ``ai_context``)."""

    if not isinstance(metadata, Mapping):
        return None
    return read_annotations(
        metadata.get(DEX_META_KEY),
        AnnotationSource(kind=AnnotationKind.NATIVE_METADATA),
    )


def _metric_entries(value: Any) -> Iterator[Mapping[str, Any]]:
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key in ("metrics", "measures") and isinstance(item, list):
                yield from (entry for entry in item if isinstance(entry, Mapping))
            yield from _metric_entries(item)
    elif isinstance(value, list):
        for item in value:
            yield from _metric_entries(item)


def annotation_problems(document: Any) -> list[str]:
    """Every malformed annotation in one semantic document, named by its metric.

    For authoring, in any layer that writes them in its own metadata: a plan
    never stores a limit that verification could only report as unreadable.
    """

    found: list[str] = []
    for entry in _metric_entries(document):
        # `entry_meta` is dbt's and SLayer's and Cube's spelling, `ai_context`
        # Ossie's.
        for metadata in (entry_meta(dict(entry)), entry.get("ai_context")):
            read = native_annotations(metadata)
            if read is not None and read.problem is not None:
                found.append(f"metric '{entry.get('name')}': {read.problem}")
    return list(dict.fromkeys(found))
