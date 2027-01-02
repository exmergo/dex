"""Regression tests for the standalone Dagster+ credit estimate."""

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from exmergo_dex_core.orchestration_credits import ScheduledJob, estimate_credits

START = datetime(2024, 1, 1, tzinfo=UTC)
DAILY = "0 0 * * *"
HOURLY = "0 * * * *"


def test_fifty_daily_models_and_price():
    models = tuple(f"model_{i}" for i in range(50))
    job = ScheduledJob(DAILY, "UTC", models)
    assert estimate_credits([job], start=START, unit_price=Decimal("0.05")) == {
        "materializations_per_month": 1500,
        "estimated_cost": Decimal("75.00"),
    }


def test_each_schedule_counts_only_its_models():
    jobs = [
        ScheduledJob(DAILY, "UTC", ("orders",)),
        ScheduledJob(HOURLY, "UTC", ("events",)),
    ]
    assert estimate_credits(jobs, start=START) == {
        "materializations_per_month": 750,
    }


def test_asset_checks_do_not_change_the_count():
    model_job = ScheduledJob(DAILY, "UTC", ("orders",))
    with_checks = ScheduledJob(DAILY, "UTC", ("orders",), ("orders_not_null",))
    checks_only = ScheduledJob(HOURLY, "UTC", (), ("orders_unique",))
    expected = {"materializations_per_month": 30}
    assert estimate_credits([model_job], start=START) == expected
    assert estimate_credits([with_checks, checks_only], start=START) == expected


def test_duplicate_models_in_a_job_count_once():
    job = ScheduledJob(DAILY, "UTC", ("orders", "orders"))
    assert estimate_credits([job], start=START) == {"materializations_per_month": 30}


@pytest.mark.parametrize(
    ("first", "second", "shared"),
    [
        # Meet every 12 hours, every Monday (five in the window), and always.
        (("0 */12 * * *", "UTC"), ("0 */4 * * *", "UTC"), 180),
        (("0 5 * * *", "UTC"), ("0 5 * * 1", "UTC"), 30),
        (("0 5 * * *", "UTC"), ("0 5 * * *", "Etc/UTC"), 30),
        (("0 6 * * *", "Europe/Rome"), ("0 5 * * *", "UTC"), 30),
        # Never meet.
        (("0 5 * * *", "UTC"), ("0 6 * * *", "UTC"), 60),
        (("0 5 * * *", "Europe/Rome"), ("0 5 * * *", "UTC"), 60),
    ],
)
def test_a_model_under_two_schedules_counts_each_distinct_moment_once(
    first, second, shared
):
    jobs = [ScheduledJob(*first, ("stg",)), ScheduledJob(*second, ("stg",))]
    assert estimate_credits(jobs, start=START) == {"materializations_per_month": shared}


def test_invalid_cron_is_rejected():
    with pytest.raises(ValueError, match="cron"):
        estimate_credits([ScheduledJob("bad", "UTC", ("orders",))], start=START)


def test_naive_start_is_rejected():
    with pytest.raises(ValueError, match="timezone-aware"):
        estimate_credits([], start=datetime(2024, 1, 1))


@pytest.mark.parametrize("price", [Decimal("-1"), Decimal("NaN"), Decimal("Infinity")])
def test_invalid_price_is_rejected(price):
    with pytest.raises(ValueError, match="unit_price"):
        estimate_credits([], start=START, unit_price=price)


def test_price_requires_decimal():
    with pytest.raises(TypeError, match="Decimal"):
        estimate_credits([], start=START, unit_price=0.05)  # type: ignore[arg-type]
