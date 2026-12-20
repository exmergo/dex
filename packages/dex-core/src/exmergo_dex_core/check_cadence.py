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

- a test carrying both cadence tags is not held out;
- ``DEX_SCHEDULED`` or ``Dex_Scheduled`` is not Dex's tag;
- the tags a test carries are the ones dbt 1.12 writes on its node: its own,
  its column's, and the ``data_tests: +tags`` of ``dbt_project.yml``; a
  model's own tags (on the model, or a folder's ``models: +tags``) never reach
  its tests;
- a tag written as a template is read as written, since dbt 1.12 renders no
  template in a test's tags, on any target;
- a test that is not an asset check (a unit test, a singular test reading more
  than one model with no ``meta.dagster.ref``, a source's test where source
  tests are not checks) cannot be reached by a job of checks; the component's
  graph file lists each such test carrying a held-out tag.

**How a materialization excludes them** (#1886). By :data:`TAG_EXCLUDE`, one
dbt criterion per tag, which reads alike on the command line and in the YAML
selector dagster-dbt writes for a run over 200 resources. dbt's ``tag:`` reads
a node's ``tags`` (:func:`dbt_tags`), and reaches models, seeds, snapshots and
sources as well as tests, so where one of those that the run would lose
carries a held-out tag the component keeps one selector per test
(:func:`exclude_by_tag`). Where dbt's reading and :func:`held_out` disagree,
:func:`held_out_cases` names the test or node, for the plan to refuse a case
the project did not have before it and note one already standing: a test
carrying both
cadence tags (excluded by the tag, held by no job), a test that is not a
check carrying a held-out tag (excluded from the ``dbt build`` that runs it),
a monitor carrying the marker without its tag (no criterion reaches the
marker, so it runs in the materialization), and a held-out tag on a node. A
tag matching only by case is a note on Windows, where dbt's ``fnmatch``
folds case.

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
    "HELD_OUT_TAGS",
    "MONITOR_MARKER",
    "MONITOR_TAG",
    "REFUSABLE_KINDS",
    "SCHEDULED_CHECKS_JOB",
    "TAG_EXCLUDE",
    "blocks",
    "dbt_tags",
    "exclude_by_tag",
    "fires",
    "held_out",
    "held_out_cases",
    "impossible_day",
    "is_monitor",
    "next_ticks",
    "not_a_check_kind",
    "own_tags",
    "runs_in_year",
    "runs_per_day",
    "tag_reaches",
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


#: The tags a materializing run excludes by (#1886), one dbt criterion each.
HELD_OUT_TAGS = (SCHEDULED, MONITOR_TAG)
#: The exclude a materializing run passes where no node but a test carries a
#: held-out tag: no comma, so it reads alike on the command line and as an
#: entry of the YAML selector dagster-dbt writes for a run over 200 resources.
TAG_EXCLUDE = tuple(f"tag:{tag}" for tag in HELD_OUT_TAGS)

#: The kinds of :func:`held_out_cases`. Each but the last two refuses a plan
#: that makes it new; any one already standing is a note.
BOTH_CADENCES = "both_cadences"
NOT_A_CHECK = "not_a_check"
MARKER_WITHOUT_TAG = "marker_without_tag"
TAG_IN_CONFIG_ONLY = "tag_in_config_only"
TAGGED_NODE = "tagged_node"
#: Never refused: a source, or a model, seed or snapshot this component does
#: not materialize, carrying a held-out tag and read by a test it runs.
TAGGED_PARENT = "tagged_parent"
#: Never refused, and noted only on Windows: a tag that matches a held-out tag
#: only by case folding (``DEX_SCHEDULED``).
CASE_VARIANT = "case_variant"
REFUSABLE_KINDS = frozenset(
    {BOTH_CADENCES, NOT_A_CHECK, MARKER_WITHOUT_TAG, TAG_IN_CONFIG_ONLY, TAGGED_NODE}
)
#: The node kinds a tag exclude would drop from a materialization.
_TAGGABLE = ("model", "seed", "snapshot")


def dbt_tags(node: Mapping[str, Any]) -> tuple[str, ...]:
    """The tags dbt's ``tag:`` method reads: the node's ``tags``, or for a unit
    test, which the manifest writes with none, its ``config.tags`` (dbt 1.12's
    ``UnitTestDefinition.tags``)."""

    value = node.get("tags")
    if node.get("resource_type") == "unit_test":
        config = node.get("config")
        value = config.get("tags") if isinstance(config, Mapping) else None
    if isinstance(value, str):
        return (value,)
    if isinstance(value, list | tuple):
        return tuple(v for v in value if isinstance(v, str))
    return ()


def tag_reaches(node: Mapping[str, Any], *, fold: bool) -> bool:
    """Whether ``tag:dex_scheduled`` or ``tag:dex_monitor`` reaches the node:
    an exact match, or with ``fold`` one by case folding, as dbt's ``fnmatch``
    reads it on Windows."""

    tags = dbt_tags(node)
    if fold:
        return any(tag.lower() == held for tag in tags for held in HELD_OUT_TAGS)
    return any(tag in HELD_OUT_TAGS for tag in tags)


def _has_marker(node: Mapping[str, Any]) -> bool:
    config = node.get("config")
    for meta in (
        config.get("meta") if isinstance(config, Mapping) else None,
        node.get("meta"),
    ):
        dex = meta.get("dex") if isinstance(meta, Mapping) else None
        if isinstance(dex, Mapping) and isinstance(dex.get(MONITOR_MARKER), Mapping):
            return True
    return False


def _files(node: Mapping[str, Any]) -> list[str]:
    """The files defining a node, relative to its project: its
    ``original_file_path`` and the properties file (``patch_path``)."""

    out: list[str] = []
    for value in (node.get("original_file_path"), node.get("patch_path")):
        if isinstance(value, str) and value:
            path = value.split("://", 1)[-1].replace("\\", "/")
            if path not in out:
                out.append(path)
    return out


def _parents(node: Mapping[str, Any]) -> list[str]:
    depends = node.get("depends_on")
    found = depends.get("nodes") if isinstance(depends, Mapping) else None
    return [p for p in found or () if isinstance(p, str)]


def not_a_check_kind(node: Mapping[str, Any]) -> str | None:
    """Which of the three kinds of test that is never an asset check this one
    is, judged by the test itself (#1886): a unit test, a test that reads only
    sources, or a singular test reading more than one
    model, seed or snapshot with no ``meta.dagster.ref``. ``None`` for any
    other test, whatever component it belongs to: a ``relationships`` test from
    a model to a source is that model's check."""

    if node.get("resource_type") == "unit_test":
        return "unit_test"
    parents = _parents(node)
    if parents and all(p.startswith("source.") for p in parents):
        return "source_test"
    if node.get("test_metadata"):
        return None
    if sum(1 for p in parents if p.split(".", 1)[0] in _TAGGABLE) <= 1:
        return None
    config = node.get("config")
    for meta in (
        config.get("meta") if isinstance(config, Mapping) else None,
        node.get("meta"),
    ):
        dagster = meta.get("dagster") if isinstance(meta, Mapping) else None
        if isinstance(dagster, Mapping) and dagster.get("ref"):
            return None
    return "singular_test"


def held_out_cases(
    manifest: Mapping[str, Any],
    checks: set[str] | frozenset[str],
    materialized: set[str] | frozenset[str],
) -> list[dict[str, Any]]:
    """Each place dbt's ``tag:`` reading and :func:`held_out` disagree (#1886),
    judged case-sensitively, as dbt on Linux reads a tag: one record per node,
    ``unique_id``, ``kind``, ``files`` and ``refusable``, sorted by id.

    ``checks`` are the tests this component turned into checks; ``materialized``
    the models, seeds and snapshots it materializes. A tag that matches only
    by case folding is a :data:`CASE_VARIANT` record, never refused."""

    nodes = manifest.get("nodes") or {}
    tests = {**nodes, **(manifest.get("unit_tests") or {})}
    sources = manifest.get("sources") or {}
    project = (manifest.get("metadata") or {}).get("project_name")
    records: dict[str, dict[str, Any]] = {}

    def add(unique_id: str, entry: Mapping[str, Any], kind: str, **extra: Any) -> None:
        records[unique_id] = {
            "unique_id": unique_id,
            "kind": kind,
            "files": _files(entry),
            "refusable": kind in REFUSABLE_KINDS,
            "node": False,
            # A plan edits the root project's files alone: a package's path
            # names another file.
            "in_project": project is not None and entry.get("package_name") == project,
            **extra,
        }

    run_tests: list[Mapping[str, Any]] = []
    for unique_id, node in tests.items():
        if node.get("resource_type") not in ("test", "unit_test"):
            continue
        reached = tag_reaches(node, fold=False)
        folded = tag_reaches(node, fold=True)
        if unique_id in checks:
            run_tests.append(node)
            held = held_out(node)
            if reached and not held:
                add(unique_id, node, BOTH_CADENCES)
            elif held and not reached:
                kind = (
                    MARKER_WITHOUT_TAG
                    if _has_marker(node) and SCHEDULED not in own_tags(node)
                    else TAG_IN_CONFIG_ONLY
                )
                add(unique_id, node, kind)
            elif folded and not reached and not held:
                add(unique_id, node, CASE_VARIANT)
            continue
        kind = not_a_check_kind(node)
        if kind is None:
            continue
        # It runs in this component's builds only beside a node it builds (a
        # source's test, beside its source): only then can a tagged node it
        # reads take it out of one, or its own tag take it out of one. A test
        # this component never runs is no case here, whatever its tags.
        if not any(
            p in materialized or p.startswith("source.") for p in _parents(node)
        ):
            continue
        run_tests.append(node)
        if reached:
            add(unique_id, node, NOT_A_CHECK, test_kind=kind)
        elif folded:
            add(unique_id, node, CASE_VARIANT, test_kind=kind)

    read = {p for test in run_tests for p in _parents(test)}
    for unique_id, node in [*nodes.items(), *sources.items()]:
        kind_of = node.get("resource_type")
        if kind_of not in (*_TAGGABLE, "source"):
            continue
        ours = unique_id in materialized and kind_of in _TAGGABLE
        if not ours and unique_id not in read:
            continue
        if tag_reaches(node, fold=False):
            add(unique_id, node, TAGGED_NODE if ours else TAGGED_PARENT, node=True)
        elif tag_reaches(node, fold=True):
            add(unique_id, node, CASE_VARIANT, node=True)
    return [records[u] for u in sorted(records)]


def exclude_by_tag(cases: list[Mapping[str, Any]], *, fold: bool) -> bool:
    """Whether a materializing run can exclude the held-out tests by
    :data:`TAG_EXCLUDE` (#1886), given its :func:`held_out_cases`: no model,
    seed or snapshot it materializes, and no source, model, seed or snapshot
    a test it runs reads, carries a held-out tag as the platform's dbt reads
    it (``fold`` on Windows). dbt's exclude reaches every node a tag is on,
    and its eager indirect selection takes each such node's tests with it, so
    where one does the run keeps the per-test selectors instead."""

    for record in cases:
        if record["kind"] in (TAGGED_NODE, TAGGED_PARENT):
            return False
        if record["kind"] == CASE_VARIANT and fold and record.get("node"):
            return False
    return True


def blocks(node: Mapping[str, Any]) -> bool:
    """Whether the test's check blocks: never for a held-out test (a monitor,
    or ``dex_scheduled`` without ``dex_every_run``), else exactly when its
    severity reads as ``error``."""

    return not held_out(node) and test_severity(dict(node)) == "error"


def next_ticks(cron: str, tz: str, now: datetime, count: int = 3) -> list[str]:
    """The next ``count`` ticks of ``cron`` in ``tz`` after ``now``, as Dagster
    places them, in order and each instant once, each an ISO time in the zone;
    fewer where the coming year holds fewer, none for a cron that never fires."""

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
    """Why ``cron`` names no day that exists, or ``None``, in the two ways the
    reader refuses one. Dagster refuses a schedule whose month is February
    alone and whose day of the month is the 30th or the 31st alone when the
    code location loads, whatever the day of the week says (``0 3 31 2 MON``).
    A cron naming a day no month it names has (``0 3 31 4 *``, ``0 3 30-31 2
    *``), with the day of the week a bare ``*`` (a restricted one fires on its
    weekdays), never fires, which Dagster itself accepts; the refusal says so
    and does not claim Dagster refuses it. A cron that names a day that exists
    but has no tick in the coming year (``0 3 29 2 *``) is built, and said to
    never fire."""

    from .transform.orchestration_schedule_view import _CRON_FIELDS, _field

    fields = cron.split()
    if len(fields) != 5 or fields[2] == "*":
        return None
    days = _field(fields[2], *_CRON_FIELDS[2])
    months = _field(fields[3], *_CRON_FIELDS[3])
    named = f"'{cron}' names no day that exists (day {fields[2]} of month {fields[3]})"
    if months == {2} and days in ({30}, {31}):
        return (
            f"{named}, and Dagster refuses a schedule on it when the code "
            "location loads"
        )
    if fields[4] != "*":
        return None
    if any(day <= _MONTH_DAYS[month] for day in days for month in months):
        return None
    return f"{named}, so it never fires"


def fires(cron: str, tz: str, now: datetime) -> bool:
    """Whether the coming year (366 days) holds a tick: read at its first tick,
    so a cron that ticks every minute answers without counting a year's. It
    answers as ``runs_per_day(cron, tz, now) > 0`` does."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    return next(ticks(cron, tz, start, start + _YEAR), None) is not None


def runs_in_year(cron: str, tz: str, now: datetime) -> int:
    """How many runs the coming year (366 days) holds, an instant two skipped
    times share counted once, as Dagster fires it."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    return sum(1 for _ in ticks(cron, tz, start, start + _YEAR))


def runs_per_day(cron: str, tz: str, now: datetime) -> int:
    """The most runs one local day of the coming year holds: a day the clocks
    go back on can hold a repeated tick, and a cron that never fires holds
    none. It walks the whole year: where only whether the cron fires is
    wanted, :func:`fires` answers at the first tick."""

    from .transform.orchestration_schedule_view import ticks

    start = now.astimezone(UTC)
    zone = ZoneInfo(tz)
    per_day: dict[Any, int] = {}
    for instant in ticks(cron, tz, start, start + _YEAR):
        day = instant.astimezone(zone).date()
        per_day[day] = per_day.get(day, 0) + 1
    return max(per_day.values(), default=0)
