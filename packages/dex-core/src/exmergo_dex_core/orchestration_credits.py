"""Estimate Dagster+ materializations for explicitly scheduled models."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from .cron import ticks


@dataclass(frozen=True)
class ScheduledJob:
    cron: str
    tz: str
    models: tuple[str, ...]
    asset_checks: tuple[str, ...] = ()


def estimate_credits(
    jobs: Iterable[ScheduledJob],
    *,
    start: datetime,
    unit_price: Decimal | None = None,
) -> dict[str, int | Decimal]:
    """Count materializations in (start, start + 30 days].

    Each job lists the models it materializes, including any downstream
    models resolved by the caller. A model listed by several jobs counts once
    per distinct moment, since jobs that fire together build it once.
    Scheduled asset checks are free.
    """
    if start.utcoffset() is None:
        raise ValueError("start must be timezone-aware")
    if unit_price is not None:
        if not isinstance(unit_price, Decimal):
            raise TypeError("unit_price must be a Decimal")
        if not unit_price.is_finite() or unit_price < 0:
            raise ValueError("unit_price must be finite and non-negative")

    start = start.astimezone(UTC)
    end = start + timedelta(days=30)
    schedules: dict[str, set[tuple[str, str]]] = {}
    for job in jobs:
        for model in job.models:
            schedules.setdefault(model, set()).add((job.cron, job.tz))
    # Models on the same schedules run at the same moments: read each once.
    groups = Counter(frozenset(found) for found in schedules.values())
    fired = {
        (cron, tz): frozenset(ticks(cron, tz, start, end))
        for cron, tz in frozenset().union(*groups)
    }
    total = sum(
        models * len(frozenset().union(*(fired[schedule] for schedule in group)))
        for group, models in groups.items()
    )

    result: dict[str, int | Decimal] = {"materializations_per_month": total}
    if unit_price is not None:
        result["estimated_cost"] = unit_price * total
    return result
