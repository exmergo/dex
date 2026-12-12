"""Where each dbt test runs under orchestration, and whether its check blocks (#1725).

Dex tags what it generates by cadence (:mod:`.generated_tests`): ``dex_every_run``
and ``dex_scheduled``, and a monitor (:mod:`.transform.monitors`) carries the
``dex_monitor`` tag and a ``meta.dex.monitor`` marker. The Dex component
(:class:`~exmergo_dex_core.dagster.DexDbtProjectComponent`) reads them off the
manifest its own load parsed, through this module, and a plan reads the same
rule to say what the scheduled-checks job holds. No Dagster import.

**Where a test runs.** A dbt test that is an asset check of the component runs
inside each materializing ``dbt build`` of its asset, as dbt runs it today,
unless it is *held out*: it is a monitor (:func:`is_monitor`), or its own tags
(the test node's ``tags`` and ``config.tags``, as written, case-sensitive, the
way :func:`~exmergo_dex_core.generated_tests.is_generated` reads a cadence tag)
hold ``dex_scheduled`` and not ``dex_every_run``. A held-out test runs only in
a ``jobs:`` entry's job whose ``select`` reaches it. So:

- a monitor is held out by either mark, since one left in the materialization
  at dbt's default severity would fail that ``dbt build`` and have dbt skip the
  children in it, whatever Dagster's ``blocking`` says; the derived job's
  ``select`` reaches a monitor by its tag, so a monitor carrying only the
  marker is reached by no derived job, and the component lists it as
  ``unscheduled``;

- a test carrying both cadence tags runs in the materialization, the place
  where a failure stops a child;
- ``DEX_SCHEDULED`` or ``Dex_Scheduled`` is not Dex's tag and runs in the
  materialization, though dbt's own ``tag:`` selection matches it in any case;
- a model's own tags (on the model, or a folder's ``+tags``) never move its
  tests: dbt gives a test only the tags written on the test;
- a test that is not an asset check (a unit test, a singular test reading more
  than one model with no ``meta.dagster.ref``, a source's test where source
  tests are not checks) stays where dbt runs it, whatever its tags, since a job
  of checks cannot reach it; the component's graph file lists each such test
  carrying a held-out tag.

**Whether its check blocks.** One rule, :func:`blocks`: a monitor never blocks
(:func:`is_monitor`: the ``dex_monitor`` tag, or the ``meta.dex.monitor``
marker, either one); every other test blocks exactly when its severity reads as
``error`` by :func:`~exmergo_dex_core.dbt_tests.test_severity`, which reads
``warn`` (any case, padded or not) as warn and anything else, absent or a value
dbt does not know, as dbt's own default, ``error``.

**The derived job.** ``transform plan`` derives one ``jobs:`` entry,
:data:`SCHEDULED_CHECKS_JOB`, selecting :data:`DERIVED_SELECT`. The component
resolves a job's ``select`` with dbt's own selection over the manifest and keeps
only the held-out checks it reaches: a model, a seed, a snapshot or a test the
materialization already runs is never part of a job, so a job never
materializes anything.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from .dbt_tests import test_severity
from .generated_tests import EVERY_RUN, SCHEDULED

__all__ = [
    "DERIVED_SELECT",
    "MONITOR_MARKER",
    "MONITOR_TAG",
    "SCHEDULED_CHECKS_JOB",
    "blocks",
    "held_out",
    "is_monitor",
    "next_ticks",
    "own_tags",
    "runs_per_day",
]

#: The job ``transform plan`` derives, and the ``select`` it writes.
SCHEDULED_CHECKS_JOB = "dex_scheduled_checks"
DERIVED_SELECT = f"tag:{SCHEDULED} tag:dex_monitor"

#: Dex's two marks on a monitor it writes (:mod:`.transform.monitors`).
MONITOR_TAG = "dex_monitor"
MONITOR_MARKER = "monitor"

#: How far ahead a cron's ticks are read: the coming year, a leap day included.
_YEAR = timedelta(days=366)


def own_tags(node: Mapping[str, Any]) -> frozenset[str]:
    """The tags written on a manifest test node: its ``tags`` and its
    ``config.tags``, each a string or a list, exactly as written."""

    found: set[str] = set()
    config = node.get("config")
    for value in (
        node.get("tags"),
        config.get("tags") if isinstance(config, Mapping) else None,
    ):
        if isinstance(value, str):
            found.add(value)
        elif isinstance(value, list | tuple):
            found.update(v for v in value if isinstance(v, str))
    return frozenset(found)


def is_monitor(node: Mapping[str, Any]) -> bool:
    """Whether Dex marks the test as a monitor: the ``dex_monitor`` tag, or a
    ``meta.dex.monitor`` marker (under ``config.meta`` or ``meta``)."""

    if MONITOR_TAG in own_tags(node):
        return True
    config = node.get("config")
    for meta in (
        config.get("meta") if isinstance(config, Mapping) else None,
        node.get("meta"),
    ):
        dex = meta.get("dex") if isinstance(meta, Mapping) else None
        if isinstance(dex, Mapping) and isinstance(dex.get(MONITOR_MARKER), Mapping):
            return True
    return False


def held_out(node: Mapping[str, Any]) -> bool:
    """Whether the test is held out of every materialization, to run only in a
    job: a monitor, or ``dex_scheduled`` without ``dex_every_run``."""

    tags = own_tags(node)
    return is_monitor(node) or (SCHEDULED in tags and EVERY_RUN not in tags)


def blocks(node: Mapping[str, Any]) -> bool:
    """Whether the test's check blocks: never for a monitor, else exactly when
    its severity reads as ``error``."""

    return not is_monitor(node) and test_severity(dict(node)) == "error"


def next_ticks(cron: str, tz: str, now: datetime, count: int = 3) -> list[str]:
    """The next ``count`` ticks of ``cron`` in ``tz`` after ``now``, as Dagster
    places them, each an ISO time in the zone; fewer where the coming year holds
    fewer, none for a cron that never fires."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC) + timedelta(seconds=1)
    zone = ZoneInfo(tz)
    out: list[str] = []
    for instant in ticks(cron, tz, start, start + _YEAR):
        out.append(instant.astimezone(zone).isoformat())
        if len(out) == count:
            break
    return out


def runs_per_day(cron: str, tz: str, now: datetime) -> int:
    """The most runs one local day of the coming year holds: a day the clocks
    go back on can hold a repeated tick, and a cron that never fires holds
    none."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    zone = ZoneInfo(tz)
    per_day: dict[Any, int] = {}
    for instant in ticks(cron, tz, start, start + _YEAR):
        day = instant.astimezone(zone).date()
        per_day[day] = per_day.get(day, 0) + 1
    return max(per_day.values(), default=0)
