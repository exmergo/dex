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
  materialization, whatever dbt's own ``tag:`` selection matches (it reads a
  tag with ``fnmatch``, which folds case on Windows only);
- the tags a test carries are the ones dbt 1.12 writes on its node: its own,
  its column's, and the ``data_tests: +tags`` of ``dbt_project.yml``; a
  model's own tags (on the model, or a folder's ``models: +tags``) never reach
  its tests;
- a tag written as a template is read as written, since dbt 1.12 renders no
  template in a test's tags, on any target;
- a test that is not an asset check (a unit test, a singular test reading more
  than one model with no ``meta.dagster.ref``, a source's test where source
  tests are not checks) stays where dbt runs it, whatever its tags, since a job
  of checks cannot reach it; the component's graph file lists each such test
  carrying a held-out tag.

**Whether its check blocks.** One rule, :func:`blocks`: a held-out test never
blocks, a monitor (:func:`is_monitor`: the ``dex_monitor`` tag, or the
``meta.dex.monitor`` marker, either one) or a ``dex_scheduled`` test alike;
every test the materialization runs blocks exactly when its severity reads as
``error`` by :func:`~exmergo_dex_core.dbt_tests.test_severity`, which reads
``warn`` (any case, padded or not) as warn and anything else, absent or a value
dbt does not know, as dbt's own default, ``error``.

A held-out check cannot block by its severity: Dagster's
``all_deps_blocking_checks_passed()`` counts a check as passed only when its
latest result targets the parent's latest materialization, and a check that
runs only in a job never does once the parent rebuilds, so it would stop the
child after every parent run, whatever it found. Its failure is still a failed
check in the job's run, for ``maintain`` to read.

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
    "impossible_day",
    "is_monitor",
    "next_ticks",
    "own_tags",
    "runs_in_year",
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
    """Whether the test's check blocks: never for a held-out test (a monitor,
    or ``dex_scheduled`` without ``dex_every_run``), else exactly when its
    severity reads as ``error``."""

    return not held_out(node) and test_severity(dict(node)) == "error"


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


#: The longest each month runs, February in a leap year.
_MONTH_DAYS = {
    1: 31,
    2: 29,
    3: 31,
    4: 30,
    5: 31,
    6: 30,
    7: 31,
    8: 31,
    9: 30,
    10: 31,
    11: 30,
    12: 31,
}


def impossible_day(cron: str) -> str | None:
    """Why ``cron`` names no day that exists, or ``None``: a day of the month no
    month it names has (``0 3 31 2 *``, ``0 3 31 4,6 *``), with the day of the
    week a bare ``*`` (a restricted one fires on its weekdays). Dagster refuses
    a schedule on the 30th or 31st of February when the code location loads; a
    cron that names a day that exists but has no tick in the coming year (``0 3
    29 2 *``) is built, and said to never fire."""

    from .transform.orchestration_schedule_view import _CRON_FIELDS, _field

    fields = cron.split()
    if len(fields) != 5 or fields[2] == "*" or fields[4] != "*":
        return None
    days = _field(fields[2], *_CRON_FIELDS[2])
    months = _field(fields[3], *_CRON_FIELDS[3])
    if any(day <= _MONTH_DAYS[month] for day in days for month in months):
        return None
    return (
        f"'{cron}' names no day that exists (day {fields[2]} of month "
        f"{fields[3]}), so it never fires, and Dagster refuses a schedule on it"
    )


def runs_in_year(cron: str, tz: str, now: datetime) -> int:
    """How many runs the coming year (366 days) holds."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    return sum(1 for _ in ticks(cron, tz, start, start + _YEAR))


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
