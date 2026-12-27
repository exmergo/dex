"""Estimate Dagster+ materializations for explicitly scheduled models."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from .cron import count_ticks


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
    models resolved by the caller. Scheduled asset checks are free.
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
    total = 0
    for job in jobs:
        if not job.models:
            continue
        runs = count_ticks(job.cron, job.tz, start, end)
        total += len(set(job.models)) * runs

    result: dict[str, int | Decimal] = {"materializations_per_month": total}
    if unit_price is not None:
        result["estimated_cost"] = unit_price * total
    return result
