"""The scheduled-checks job a plan derives into ``dex_schedule.yml`` (#1725).

Where :mod:`.orchestration_schedule_plan` derives the schedule's entries, it
derives one ``jobs:`` entry too,
:data:`~exmergo_dex_core.check_cadence.SCHEDULED_CHECKS_JOB`::

    jobs:
      - name: dex_scheduled_checks
        cron: "0 3 * * *"
        tz: UTC
        select: "tag:dex_scheduled tag:dex_monitor"

``cron`` is ``orchestration.scheduled_checks_cron``, ``tz`` is
``orchestration.default_schedule.tz`` (there is no setting of the job's own),
and ``select`` reaches every held-out test
(:mod:`~exmergo_dex_core.check_cadence`): dbt's ``tag:`` selection adds a
selected model's tests (and folds case on Windows), and the Dex component keeps only
the held-out checks a job's ``select`` reaches, so the job runs exactly the
tests every materialization leaves out.

**Hand edits stand, as an entry's do.** The job on disk is compared with the
job the newest applied plan recorded, else, where no plan recorded one, with the
job the settings give now:

- the job reads as Dex wrote it: it is Dex's, and is brought up to the settings
  (this is how a changed ``scheduled_checks_cron`` or zone reaches the file: at
  the next plan that derives the schedule, which is the next plan editing the
  dbt project);
- it reads otherwise: it stands, byte for byte, and is listed under
  ``data.orchestration.divergences`` (``kind: job``) with what the settings give;
- Dex's job is gone from a file a plan recorded it in: it was removed by hand,
  and is not put back;
- any other job is a hand-added one, and stands.

A plan that does not derive the schedule leaves the file's job as it is. One
that writes the schedule file itself (#1724) reports a job Dex wrote that the
settings have since moved past as ``left_behind``, with a warning naming the
settings. Where the settings give no job (a ``scheduled_checks_cron`` naming no
day that exists), it is not refused for a setting it does not apply: Dex's job
reads ``not_compared``, as written with no ``settings``, and the setting's error
is a note (#1881). A plan that touches neither the dbt project nor the schedule
file reads neither.

**The splice** keeps every other byte of the file: no ``jobs`` key, ``jobs:
[]`` (as ``transform init`` writes it) and ``jobs: null`` each gain the block;
a block list gains or changes one item; line endings stay the file's own. A
``jobs`` value written as a non-empty flow list, a job written as a flow
mapping that would change, a ``jobs`` block holding a YAML anchor or alias,
or a file written as one flow mapping (``{version: 1, entries: [], jobs:
[]}``, where a block would break the mapping) is not spliced: the derivation
is reported and not written.

**What the plan shows** per job (``data.orchestration.jobs``): its status, its
next three ticks in its zone, the most runs one day of the coming year holds
and the coming year's average, ``never_fires`` (with a warning) for a cron
that never ticks, the other tests its dbt build runs beside its own checks
(``reached``, below), and for the derived job its price; a job whose
``select`` is hand-edited is not priced (``not_priced``, ``select_edited``),
since the plan does not evaluate a dbt selection.

**What else a job runs** (#1887). dagster-dbt selects each check's test by its
fully qualified name, which dbt reads as a prefix, with its default eager
selection: another test of the same name, a test in a folder of that name, and
every test of a model a name reaches run in the job too. The plan does not
evaluate that selection: the Dex component reads it with dbt's own
``select_unique_ids`` once per job and op, and records it in its graph file
(``scheduled_checks.jobs[].reached``), which the load check reads
(:func:`.orchestration_load_check.reach_check`). Each job the graph file
records lists those tests under ``reached``, with a warning, one record per
job and never per check. dagster-dbt runs a job of checks alone as one ``dbt
build`` per op (#1976): a test the names of two ops reach runs in both builds,
and one of the job's own checks another op's names reach runs again in that
op's build, recorded per op less that op's own checks and marked ``own``. Its
``by_test`` entry carries ``runs``, one for each op whose build runs it (for an
``own`` check, the builds beyond its own op's).

**The price.** Dagster runs the job on its cron, so the plan prices it per day
before it is approved, from :mod:`.test_cost`'s per-run figure for each test the
job holds, read from the YAML as the plan leaves it (a column's tags and the
project's ``data_tests: +tags`` included), each over its model and every
``ref()`` or ``source()`` its arguments name, and for each other test it
reaches (``reached``, ``by_test[].reached``), over every relation the
manifest says it reads, once for each build that runs it
(``by_test[].runs``, #1976): the per-run sum times the runs
on the busiest day (``per_day.estimate``) and times the coming year's average
(``per_day.average``). It is priced in one call after the load check
(:func:`price_jobs`), since only the component's graph file records what else
the job reaches; where that was not read (``--no-parse``, an ejected location,
no Dex component, a graph file not written, unreadable, built from another
schedule, or recording no reach; no record for the derived job, or one whose
selection dbt could not read; a plan that stores nothing, which loads
nothing), the price is not ``complete`` and ``reach`` names why
(``status: not_read``, ``reason_code``). Only the derived
job is priced; a hand-added job's reached tests are named, not priced. A
versioned model's tests are listed as dbt attaches
them, one per version that has the test (a version's own tests, else the
model's shared ones, and the tests of the columns it admits), each under the
version's label ``<name>.v<N>`` and priced over that version's relation.
``complete`` only where every test in it is priced; a test that reads another
relation its arguments do not name as a ``ref()`` or ``source()`` is unknown
(``reads_unread``), and so is one over a model whose alias, schema or database
the plan changes (``placement_changed``), since the compiled manifest names
where it built before the plan. A monitor on a connector that bills is
unknown (``monitor_unpriced``): an Elementary monitor
reads its own run history beside the model, which no size-based estimate
covers. A singular test is unknown (``singular_test``), since the YAML does not
say which model it reads. A job whose YAML lists no test, and which the
component records reaching none, is priced at zero, its schedule still
written: the component builds it only where Dex verify's
scheduled asset checks (#1728) join it, and says so where none do. Those checks
are not in this price.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import yaml

from .. import model_versions as mv
from .. import orchestration_derivation as od
from ..check_cadence import (
    DERIVED_SELECT,
    MONITOR_MARKER,
    MONITOR_TAG,
    SCHEDULED_CHECKS_JOB,
    next_ticks,
    runs_in_year,
    runs_per_day,
)
from ..generated_tests import EVERY_RUN, SCHEDULED

__all__ = [
    "MONITOR_UNPRICED",
    "READS_UNREAD",
    "SINGULAR_TEST",
    "DerivedJob",
    "JobReach",
    "derived_job",
    "left_behind",
    "price_jobs",
    "recorded_block",
    "reference_jobs",
    "report_jobs",
    "splice_jobs",
]

MONITOR_UNPRICED = "monitor_unpriced"
READS_UNREAD = "reads_unread"


class _Row(dict):
    """A price row :mod:`.test_cost` reads the relations of from ``reads``."""

    def __init__(self, values: Mapping[str, Any], *, reads: list[dict[str, Any]]):
        super().__init__(values)
        self.reads = reads


class _JobRow(dict):
    """The derived job's row, holding what its price is read from until the
    load check has read what else the job reaches (:func:`price_jobs`)."""

    def __init__(
        self,
        values: Mapping[str, Any],
        *,
        tests: list[dict[str, Any]],
        edits: Sequence[Any],
    ):
        super().__init__(values)
        self.pending: tuple[list[dict[str, Any]], Sequence[Any]] | None = (
            tests,
            edits,
        )


@dataclass(frozen=True)
class JobReach:
    """What else each job's ``dbt build`` runs beside its own checks, as the
    component recorded it in the graph file (#1887): per job name, each
    reached test's record (``unique_id``, ``name``, ``model``, ``reads``,
    ``monitor``, ``ops``), or ``None`` for a job whose selection dbt could not
    read. ``jobs`` is ``None`` where it was not read at all, and
    ``reason_code`` and ``why`` say why."""

    jobs: Mapping[str, list[Mapping[str, Any]] | None] | None
    reason_code: str | None = None
    why: str | None = None

    @classmethod
    def unread(cls, reason_code: str, why: str) -> JobReach:
        return cls(jobs=None, reason_code=reason_code, why=why)


#: The reach where no load check read it (a plan that stores nothing).
NOT_LOADED = JobReach.unread(
    "not_loaded", "the code location was not loaded as the plan leaves it"
)
#: The derived job's reach where the graph file was read and holds no reach
#: for it: no record of its name, or one dbt could not read the selection of.
JOB_NOT_RECORDED = JobReach.unread(
    "job_not_recorded", "the component's graph file records no job of this name"
)
SELECTION_UNREAD = JobReach.unread(
    "selection_unread",
    "dbt could not read the selection the job's checks run by when the code "
    "location loaded",
)


def _unread(reach: JobReach, name: str) -> JobReach | None:
    """Why the reach of the job ``name`` is unknown, or ``None`` where it was
    read (a job reaching nothing included)."""

    if reach.jobs is None:
        return reach
    if name not in reach.jobs:
        return JOB_NOT_RECORDED
    if reach.jobs[name] is None:
        return SELECTION_UNREAD
    return None


SINGULAR_TEST = "singular_test"

#: The keys a test lists under in a model's (or a column's) YAML.
_TEST_KEYS = ("data_tests", "tests")
#: The YAML blocks whose tests are asset checks of their node.
_NODE_BLOCKS = ("models", "seeds", "snapshots")


@dataclass(frozen=True)
class DerivedJob:
    """The job the settings give."""

    name: str
    cron: str
    tz: str
    select: str

    def lines(self) -> list[str]:
        return [
            f"- name: {self.name}",
            f"  cron: {json.dumps(self.cron)}",
            f"  tz: {od._scalar(self.tz)}",
            f"  select: {json.dumps(self.select)}",
        ]

    def text(self) -> str:
        return "\n".join(self.lines())

    def row(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "cron": self.cron,
            "tz": self.tz,
            "select": self.select,
        }


def derived_job(engine: Any) -> DerivedJob:
    """The job ``.dex/config.yml`` gives. The zone is the one the schedule's
    settings already checked (:func:`.orchestration_schedule_plan._settings`)."""

    from ..check_cadence import impossible_day
    from .plans import PlanError

    orchestration = engine.config.orchestration
    never = impossible_day(orchestration.scheduled_checks_cron)
    if never is not None:
        raise PlanError(f"orchestration.scheduled_checks_cron: {never}")
    return DerivedJob(
        name=SCHEDULED_CHECKS_JOB,
        cron=orchestration.scheduled_checks_cron,
        tz=orchestration.default_schedule.tz,
        select=DERIVED_SELECT,
    )


def jobs_block(job: DerivedJob) -> str:
    """The ``jobs:`` block a fresh file writes, LF, ending in a newline."""

    return "\n".join(["jobs:", *(f"  {line}" for line in job.lines())]) + "\n"


# --- what Dex last wrote ----------------------------------------------------------


def reference_jobs(engine: Any, path: str) -> dict[str, str] | None:
    """Each job, normalized, of the derivation the newest applied plan recorded
    for ``path``; ``None`` where no plan recorded one."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule
    from .orchestration_schedule_plan import _normalized

    with contextlib.suppress(Exception):
        store = engine.require_full_store("reading the last derived schedule")
        applied = [
            plan
            for plan in store.list_plans()
            if plan.applied_at is not None
            and isinstance(plan.orchestration, dict)
            and plan.orchestration.get("schedule") == path
            and isinstance(plan.orchestration.get("derived"), str)
        ]
        if applied:
            newest = max(applied, key=lambda p: (p.applied_at, p.created_at))
            with contextlib.suppress(ScheduleFileError):
                return {
                    job.name: _normalized(job.text)
                    for job in load_schedule(
                        newest.orchestration["derived"], recorded=True
                    ).jobs
                }
    return None


# --- the splice -----------------------------------------------------------------


def splice_jobs(
    content: str,
    job: DerivedJob,
    reference: Mapping[str, str] | None,
    *,
    record: bool,
) -> tuple[str, list[dict[str, Any]], list[dict[str, Any]], str | None]:
    """``content`` with Dex's job brought up to ``job``: the new text, a row per
    job, the divergences, and why it could not be written (or ``None``).
    ``record`` says ``reference`` is what a plan recorded, so a job missing
    from the file was removed by hand. A job is compared by its values, so one
    quoted or ordered otherwise is the same job."""

    from ..orchestration_schedule import load_schedule
    from .orchestration_schedule_plan import _content_lines

    on_disk = load_schedule(content)
    mine = (reference or {}).get(job.name)
    rows: list[dict[str, Any]] = []
    divergences: list[dict[str, Any]] = []
    action: str | None = None  # "add" or "replace"
    written = next((j for j in on_disk.jobs if j.name == job.name), None)
    if written is not None:
        if _values(written) == _values(job):
            rows.append({**job.row(), "status": "unchanged", "derived": True})
        elif mine is not None and _values(written) == _reference_values(mine):
            action = "replace"
            rows.append({**job.row(), "status": "changed", "derived": True})
        else:
            divergences.append(
                {
                    "kind": "job",
                    "name": job.name,
                    "line": written.line,
                    "reason": "edited",
                    "derived": job.row(),
                }
            )
            rows.append(
                {**_disk_row(written), "status": "hand_edit_stands", "derived": True}
            )
    elif record and mine is not None:
        divergences.append(
            {
                "kind": "job",
                "name": job.name,
                "line": None,
                "reason": "removed",
                "derived": job.row(),
            }
        )
        rows.append({**job.row(), "status": "hand_removal_stands", "derived": True})
    else:
        action = "add"
        rows.append({**job.row(), "status": "added", "derived": True})
    rows.extend(
        {**_disk_row(other), "status": "hand_added", "derived": False}
        for other in on_disk.jobs
        if other.name != job.name
    )

    if action is None:
        return content, rows, divergences, None
    if _aliased(content):
        return (
            content,
            rows,
            divergences,
            "its jobs block holds a YAML anchor or alias, which a derivation "
            "cannot splice into",
        )
    original = content
    crlf = "\r\n" in content
    end = "\r" if crlf else ""
    # Work on the text ending in a line break, so every line spliced or kept
    # ends in the file's own; a file with no final newline gains one.
    if content and not content.endswith("\n"):
        content = content + end + "\n"
    root = yaml.compose(content, Loader=yaml.SafeLoader)
    if isinstance(root, yaml.MappingNode) and root.flow_style:
        # A block spliced into a flow mapping would end the mapping early.
        return (
            original,
            rows,
            divergences,
            "the file is written as one flow mapping, which a derivation "
            "cannot splice into",
        )
    key_node, value_node = _jobs_nodes(root)
    lines = content.split("\n")
    new = [f"  {line}{end}" for line in job.lines()]
    if action == "replace":
        assert written is not None  # noqa: S101
        if written.text.lstrip().startswith("{"):
            return (
                content,
                rows,
                divergences,
                f"the job {job.name} is a flow mapping, which a derivation cannot "
                "splice into",
            )
        first = written.line - 1
        indent = len(lines[first]) - len(lines[first].lstrip())
        count = _content_lines(written.text)
        lines[first : first + count] = [
            " " * indent + line.removeprefix("  ") for line in new
        ]
        return "\n".join(lines), rows, divergences, None
    # add
    if key_node is None:
        at = len(lines) - 1  # before the empty string the final break leaves
        lines[at:at] = [f"jobs:{end}", *new]
        return "\n".join(lines), rows, divergences, None
    assert value_node is not None  # noqa: S101
    if isinstance(value_node, yaml.SequenceNode) and value_node.value:
        if value_node.flow_style:
            return (
                content,
                rows,
                divergences,
                "its jobs are written as one flow list, which a derivation cannot "
                "splice into",
            )
        last = max(on_disk.jobs, key=lambda j: j.line)
        at = last.line - 1 + _content_lines(last.text)
        indent = len(lines[last.line - 1]) - len(lines[last.line - 1].lstrip())
        lines[at:at] = [" " * indent + line.removeprefix("  ") for line in new]
        return "\n".join(lines), rows, divergences, None
    # `jobs:`, `jobs: null`, `jobs: ~` or `jobs: []`: the key's lines become the
    # block, a comment after the value kept on the key's line.
    first = key_node.start_mark.line
    last_line = max(value_node.end_mark.line, first)
    after = ""
    if value_node.end_mark.column == 0 and value_node.end_mark.line > first:
        last_line -= 1
    else:
        rest = lines[last_line][value_node.end_mark.column :].rstrip("\r")
        if rest.strip().startswith("#"):
            after = rest
    prefix = lines[first][: key_node.start_mark.column]
    lines[first : last_line + 1] = [f"{prefix}jobs:{after}{end}", *new]
    return "\n".join(lines), rows, divergences, None


def recorded_block(
    text: str | None, job: DerivedJob, reference: Mapping[str, str] | None
) -> str:
    """The ``jobs:`` block a plan records as what Dex wrote: the derived job
    where the file as the plan leaves it holds it, else the job the last plan
    recorded (a job Dex once wrote, kept by hand or removed), else none. A job
    the plan could not write is never recorded as written."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule

    if text is not None:
        try:
            held = load_schedule(text).jobs
        except ScheduleFileError:
            held = ()
        if any(j.name == job.name and _values(j) == _values(job) for j in held):
            return jobs_block(job)
    mine = (reference or {}).get(job.name)
    if mine is None:
        return ""
    lines = mine.split("\n")
    if not lines[0].lstrip().startswith("-"):
        lines = [f"- {lines[0]}", *(f"  {line}" for line in lines[1:])]
    return "jobs:\n" + "".join(f"  {line}\n" for line in lines)


def _values(job: Any) -> tuple[str, str, str]:
    """A job's cron, zone and selection, as values: quoting, key order and
    the cron's spacing set aside."""

    from ..cron import valid_cron

    return (valid_cron("cron", job.cron), job.tz, job.select)


def _reference_values(text: str) -> tuple[str, str, str] | None:
    """The values of a recorded job's text, or ``None`` where it does not read."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule

    lines = text.split("\n")
    if not lines[0].lstrip().startswith("-"):
        # A job's text starts at its mapping, after the list's dash.
        lines = [f"- {lines[0]}", *(f"  {line}" for line in lines[1:])]
    indented = "".join(f"  {line}\n" for line in lines)
    try:
        # Strict, not recorded: these values only compare against a live
        # file's job, which can never hold a cron this version refuses, so
        # a refused recorded cron reads as no match either way.
        (job,) = load_schedule("version: 1\nentries: []\njobs:\n" + indented).jobs
    except (ScheduleFileError, ValueError):
        return None
    return _values(job)


def _disk_row(job: Any) -> dict[str, Any]:
    return {
        "name": job.name,
        "cron": job.cron,
        "tz": job.tz,
        "select": job.select,
        "line": job.line,
    }


def _jobs_nodes(root: Any) -> tuple[Any, Any]:
    for key_node, value in getattr(root, "value", None) or []:
        if getattr(key_node, "value", None) == "jobs":
            return key_node, value
    return None, None


def _aliased(content: str) -> bool:
    """Whether the top-level ``jobs`` value holds an anchor or an alias,
    anywhere in it, itself included."""

    events = iter(yaml.parse(content, Loader=yaml.SafeLoader))
    for event in events:
        if isinstance(event, yaml.MappingStartEvent):
            break
        if isinstance(event, yaml.NodeEvent):
            return False
    else:
        return False
    for key in events:
        if isinstance(key, yaml.MappingEndEvent):
            return False
        _marked(key, events)
        value = next(events)
        marked = _marked(value, events)
        if isinstance(key, yaml.ScalarEvent) and key.value == "jobs":
            return marked
    return False


def _marked(first: Any, events: Any) -> bool:
    """Consume the node ``first`` starts; whether it, or anything in it, is an
    alias or carries an anchor."""

    found = isinstance(first, yaml.AliasEvent) or getattr(first, "anchor", None)
    if isinstance(first, yaml.CollectionStartEvent):
        level = 1
        while level:
            event = next(events)
            if isinstance(event, yaml.CollectionStartEvent):
                level += 1
            elif isinstance(event, yaml.CollectionEndEvent):
                level -= 1
            if isinstance(event, yaml.AliasEvent) or getattr(event, "anchor", None):
                found = True
    return bool(found)


# --- a plan that does not derive ------------------------------------------------


def left_behind(
    content: str | None, job: DerivedJob, reference: Mapping[str, str] | None
) -> tuple[list[dict[str, Any]], list[str]]:
    """The file's jobs as a plan that writes the schedule itself leaves them:
    Dex's job reading as the last plan wrote it while the settings give another
    is ``left_behind``, with a warning."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule

    if content is None:
        return [], []
    try:
        schedule = load_schedule(content)
    except ScheduleFileError:
        return [], []
    rows: list[dict[str, Any]] = []
    warnings: list[str] = []
    mine = (reference or {}).get(job.name)
    for written in schedule.jobs:
        if written.name != job.name:
            rows.append(
                {**_disk_row(written), "status": "hand_added", "derived": False}
            )
            continue
        if _values(written) == _values(job):
            status = "unchanged"
        elif mine is not None and _values(written) == _reference_values(mine):
            status = "left_behind"
            warnings.append(
                f"job {job.name} is as the last plan wrote it, and the settings now "
                f"give cron '{job.cron}' in {job.tz} "
                "(orchestration.scheduled_checks_cron, "
                "orchestration.default_schedule.tz); the next plan that derives the "
                "schedule brings it up to them"
            )
        else:
            status = "hand_edit_stands"
        row = {**_disk_row(written), "status": status, "derived": True}
        if status != "unchanged":
            row["settings"] = job.row()
        rows.append(row)
    return rows, warnings


def as_written(content: str | None) -> list[dict[str, Any]]:
    """The file's jobs as a plan that writes the schedule itself leaves them,
    where the settings give no job to compare them with (a
    ``scheduled_checks_cron`` naming no day that exists): Dex's job is
    ``not_compared``, read as written with no ``settings``, and any other job
    is ``hand_added``, as :func:`left_behind` lists it."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule

    if content is None:
        return []
    try:
        schedule = load_schedule(content)
    except ScheduleFileError:
        return []
    return [
        {**_disk_row(written), "status": "not_compared", "derived": True}
        if written.name == SCHEDULED_CHECKS_JOB
        else {**_disk_row(written), "status": "hand_added", "derived": False}
        for written in schedule.jobs
    ]


# --- what the plan shows --------------------------------------------------------


def report_jobs(
    engine: Any,
    report: dict[str, Any],
    rows: list[dict[str, Any]],
    files: Mapping[str, str] | None,
    *,
    now: datetime,
    edits: Sequence[Any] = (),
) -> list[str]:
    """Add ``rows`` to ``report`` as ``jobs``, each with its next ticks, its
    runs per day and, for the derived job, its price. Returns the warnings.

    ``edits`` are the plan's, so a tested model whose alias, schema or database
    the plan changes is not priced from the placement the manifest still names
    (:func:`.test_cost.placement_changes`)."""

    warnings: list[str] = []
    for row in rows:
        cron, tz = str(row["cron"]), str(row["tz"])
        row["next_ticks"] = next_ticks(cron, tz, now)
        row["runs_per_day"] = runs_per_day(cron, tz, now)
        row["runs_per_day_average"] = round(runs_in_year(cron, tz, now) / 366, 4)
        row["never_fires"] = row["runs_per_day"] == 0
        if row["never_fires"]:
            warnings.append(
                f"job {row['name']} runs on '{cron}' in {tz}, which never fires in "
                "the coming year: its checks would never run"
            )
    derived = next(
        (
            r
            for r in rows
            if r.get("derived") and r.get("status") != "hand_removal_stands"
        ),
        None,
    )
    if (
        derived is not None
        and files is not None
        and derived["select"] != DERIVED_SELECT
    ):
        # A hand-edited select reaches what dbt's selection says, which the plan
        # does not evaluate: its reach and price are not guessed.
        derived["price"] = {
            "status": "not_priced",
            "reason": "select_edited",
            "detail": "the job's select is not the derived one, and the plan does "
            "not evaluate a dbt selection",
        }
    elif derived is not None and files is not None:
        held = held_out_tests(files)
        tests = [t for t in held if t["reached"]]
        derived["tests"] = len(tests)
        # A version's monitor is named with its version, so each version's
        # reads apart; an unversioned model's by the test's name, as before.
        unscheduled = sorted(
            f"{t['test']} ({t['model']})"
            if t["model"] and mv.split_label(t["model"])[1] is not None
            else t["test"]
            for t in held
            if not t["reached"]
        )
        if unscheduled:
            # Held out of every materialization and reached by no derived
            # select: a monitor carrying Dex's marker without its tag.
            derived["unscheduled"] = unscheduled
            warnings.append(
                f"{len(unscheduled)} monitor(s) carry the meta.dex.monitor marker "
                "without the dex_monitor tag, so every materialization leaves them "
                f"out and job {derived['name']}'s select does not reach them: "
                + ", ".join(unscheduled)
            )
        # Priced once the load check has read what else the job reaches
        # (:func:`price_jobs`), in one call over both (#1887).
        rows = [
            _JobRow(r, tests=tests, edits=edits) if r is derived else r for r in rows
        ]
    report["jobs"] = sorted(rows, key=lambda r: (not r.get("derived"), r["name"]))
    return warnings


def price_jobs(engine: Any, report: Mapping[str, Any], reach: JobReach) -> list[str]:
    """Name under each job the other tests its ``dbt build`` runs (``reached``,
    from ``reach``), and price the derived job over its own tests and those, in
    one :func:`.test_cost.price` call, with the plan's edits; a test that more
    than one of the job's builds runs, or one of its own checks another op's
    build runs again, is named and counted for each run (#1976). Where the reach
    was not read, the derived job's price is not complete, and says why.
    Returns the warnings."""

    warnings: list[str] = []
    for row in report.get("jobs") or ():
        found = list((reach.jobs or {}).get(str(row.get("name"))) or ())
        if found:
            row["reached"] = [
                {
                    "unique_id": r.get("unique_id"),
                    "name": r.get("name"),
                    "model": r.get("model"),
                    **({"own": True} if r.get("own") else {}),
                }
                for r in found
            ]
            priced = isinstance(row, _JobRow) and row.pending is not None
            others = [r for r in found if not r.get("own")]
            again = [r for r in found if r.get("own")]
            if others:
                warnings.append(
                    f"job {row['name']} also runs {len(others)} test(s) beside its "
                    "own checks, which the names its checks are selected by reach "
                    "(dbt matches a name as a prefix of a test's or a folder's, "
                    "and adds every test of a model it reaches): "
                    + ", ".join(_named_runs(r) for r in others)
                    + ("; its price counts them" if priced else "")
                )
            if again:
                # dagster-dbt runs one dbt build per op: a check of one op that
                # another op's names reach runs in both builds (#1976).
                warnings.append(
                    f"job {row['name']} runs {len(again)} of its own check(s) a "
                    "second time, in the dbt build of another op whose names reach "
                    "them as well: "
                    + ", ".join(_named_runs(r) for r in again)
                    + ("; its price counts each run" if priced else "")
                )
        if isinstance(row, _JobRow) and row.pending is not None:
            tests, edits = row.pending
            row.pending = None
            warnings.extend(
                _price(
                    engine,
                    row,
                    tests,
                    edits=edits,
                    reached=found,
                    unread=_unread(reach, str(row.get("name"))),
                )
            )
    return warnings


def _runs(record: Mapping[str, Any]) -> int:
    """How many of the job's dbt builds run a reached test: one per op whose
    build reaches it (#1976), as dagster-dbt runs one build per op. The
    component writes each record from at least one op's selection."""

    ops = record.get("ops")
    return len(set(ops)) if isinstance(ops, list) and ops else 1


def _named_runs(record: Mapping[str, Any]) -> str:
    runs = _runs(record)
    named = str(record.get("unique_id"))
    return f"{named} ({runs} builds)" if runs > 1 else named


def held_out_tests(files: Mapping[str, str]) -> list[dict[str, Any]]:
    """Each held-out test the YAML of ``files`` lists: a model's, seed's or
    snapshot's (``model`` names it), and a singular test's properties (no
    ``model``). Read with :mod:`~exmergo_dex_core.check_cadence`'s rule on the
    test's own tags, as written, as dbt keeps them in the manifest the
    component reads (dbt 1.12 renders no template in a test's tags).

    A versioned model's tests are listed per version, as dbt attaches one test
    node to each version that has it, read through
    :func:`~exmergo_dex_core.model_versions.effective_entry`,
    :func:`~exmergo_dex_core.model_versions.inherited_columns` and
    :func:`~exmergo_dex_core.model_versions.own_columns`: a version's own
    tests, else the model's shared ones, and the tests of the columns it
    admits, each paired with its own column's tags. ``model`` is the version's
    label, ``<name>.v<N>``, so each is priced on its own version's relation."""

    found: list[dict[str, Any]] = []
    project = _project_test_tags(files)
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        folder = project(path)
        for block in _NODE_BLOCKS:
            for entry in parsed.get(block) or []:
                if not isinstance(entry, dict) or not isinstance(
                    entry.get("name"), str
                ):
                    continue
                # A versioned model is one node per version, each holding the
                # tests dbt gives it (its own, else the shared ones, and the
                # columns it admits), under its label `<name>.v<N>`. Pair each
                # column entry with its own tags so inherited tests keep the
                # shared column's tags rather than the version's same-name tags.
                version_items = mv.version_items(entry) if block == "models" else []
                variants = (
                    [
                        (
                            label,
                            mv.effective_entry(entry, item),
                            mv.inherited_columns(entry, item) + mv.own_columns(item),
                        )
                        for label, item in version_items
                    ]
                    if version_items
                    else [(entry["name"], entry, entry.get("columns") or [])]
                )
                for label, node, columns in variants:
                    listed = [(test, folder) for test in _listed(node)]
                    for column in columns:
                        if isinstance(column, dict):
                            # dbt gives a column's tests the column's tags.
                            listed.extend(
                                (test, folder | _tags(column))
                                for test in _listed(column)
                            )
                    for test, inherited in listed:
                        found.extend(_held(test, label, path, inherited))
        for test in parsed.get("data_tests") or []:
            if isinstance(test, dict) and isinstance(test.get("name"), str):
                tags = _tags(test)
                if _is_held(tags, test):
                    found.append(
                        {
                            "test": test["name"],
                            "model": None,
                            "monitor": _is_monitor(tags, test),
                            "reached": MONITOR_TAG in tags or SCHEDULED in tags,
                            "path": path,
                        }
                    )
    return found


def _listed(block: Mapping[str, Any]) -> list[Any]:
    out: list[Any] = []
    for key in _TEST_KEYS:
        value = block.get(key)
        if isinstance(value, list):
            out.extend(value)
    return out


def _held(
    test: Any, model: str, path: str, inherited: frozenset[str] = frozenset()
) -> list[dict[str, Any]]:
    if isinstance(test, str):
        # `- unique`: a test with no body, which a column's tags still reach.
        name, body = test, {}
    elif isinstance(test, Mapping) and len(test) == 1:
        name, body = next(iter(test.items()))
    else:
        return []
    if not isinstance(body, Mapping):
        return []
    tags = _tags(body) | inherited
    if not _is_held(tags, body):
        return []
    relations = _relations(body)
    return [
        {
            "test": str(body.get("name") or name),
            "model": model,
            "monitor": _is_monitor(tags, body),
            # The derived select reaches a monitor by its tag only.
            "reached": MONITOR_TAG in tags or SCHEDULED in tags,
            "path": path,
            "relations": relations,
            # A test that reads another relation whose argument does not read
            # as a ref() or source() is not priced on its model alone.
            "unread": str(name) in _READS_OTHERS and not relations,
        }
    ]


#: The tests that read a relation beside their model, named in an argument.
_READS_OTHERS = frozenset(
    {
        "relationships",
        "dex_parent_population",
        "dex_join_coverage",
        "dex_temporal_contract",
    }
)
_NOT_ARGUMENTS = frozenset({"config", "name", "tags", "meta", "description"})


def _relations(body: Mapping[str, Any]) -> list[str]:
    """Each ``ref()`` or ``source()`` a test's arguments name, as written."""

    from .test_cost import _REF, _SOURCE

    found: list[str] = []

    def walk(value: Any) -> None:
        if isinstance(value, str):
            if _REF.match(value) or _SOURCE.match(value):
                found.append(value.strip())
        elif isinstance(value, Mapping):
            for inner in value.values():
                walk(inner)
        elif isinstance(value, list):
            for inner in value:
                walk(inner)

    for key, value in body.items():
        if key not in _NOT_ARGUMENTS:
            walk(value)
    return sorted(set(found))


def _project_test_tags(files: Mapping[str, str]) -> Any:
    """A reader of ``dbt_project.yml``'s ``data_tests:`` (or ``tests:``) tags:
    for a properties file's path, every ``+tags`` (or ``tags``) its folders and
    the project set, which dbt adds to each test the file declares."""

    try:
        document = yaml.safe_load(files.get("dbt_project.yml") or "") or {}
    except yaml.YAMLError:
        document = {}
    document = document if isinstance(document, dict) else {}
    block = document.get("data_tests") or document.get("tests") or {}
    block = block if isinstance(block, dict) else {}
    paths = [
        p.strip("/")
        for p in (document.get("model-paths") or ["models"])
        if isinstance(p, str)
    ]
    name = document.get("name")

    def tags_of(level: Mapping[str, Any]) -> frozenset[str]:
        out: set[str] = set()
        for key in ("+tags", "tags"):
            value = level.get(key)
            if isinstance(value, str):
                out.add(value)
            elif isinstance(value, list):
                out.update(v for v in value if isinstance(v, str))
        return frozenset(out)

    def read(path: str) -> frozenset[str]:
        folders = path.split("/")[:-1]
        for root in paths:
            parts = root.split("/")
            if folders[: len(parts)] == parts:
                folders = folders[len(parts) :]
                break
        found = set(tags_of(block))
        level = block.get(name) if isinstance(block.get(name), dict) else None
        for part in [None, *folders]:
            if level is None:
                break
            if part is not None:
                level = level.get(part) if isinstance(level.get(part), dict) else None
                if level is None:
                    break
            found |= tags_of(level)
        return frozenset(found)

    return read


def _tags(body: Mapping[str, Any]) -> frozenset[str]:
    found: set[str] = set()
    config = body.get("config")
    for value in (
        body.get("tags"),
        config.get("tags") if isinstance(config, Mapping) else None,
    ):
        if isinstance(value, str):
            found.add(value)
        elif isinstance(value, list):
            found.update(v for v in value if isinstance(v, str))
    return frozenset(found)


def _is_held(tags: frozenset[str], body: Mapping[str, Any]) -> bool:
    """:func:`~exmergo_dex_core.check_cadence.held_out`, on a YAML entry."""

    return _is_monitor(tags, body) or (SCHEDULED in tags and EVERY_RUN not in tags)


def _is_monitor(tags: frozenset[str], body: Mapping[str, Any]) -> bool:
    if MONITOR_TAG in tags:
        return True
    config = body.get("config")
    for meta in (
        config.get("meta") if isinstance(config, Mapping) else None,
        body.get("meta"),
    ):
        dex = meta.get("dex") if isinstance(meta, Mapping) else None
        if isinstance(dex, Mapping) and isinstance(dex.get(MONITOR_MARKER), Mapping):
            return True
    return False


def _price(
    engine: Any,
    row: dict[str, Any],
    tests: Sequence[Mapping[str, Any]],
    *,
    edits: Sequence[Any] = (),
    reached: Sequence[Mapping[str, Any]] = (),
    unread: JobReach | None = None,
) -> list[str]:
    """The derived job's price per run and per day, onto ``row``. ``edits``
    are the plan's, passed to :func:`.test_cost.price` as the generated tests'
    price passes them. ``reached`` are the other tests the job runs (#1887),
    priced in the same call over the relations the component recorded, and
    counted once for each dbt build that runs them (``runs``, #1976); with
    the reach ``unread``, the price is not complete and says why."""

    from . import test_cost

    if not tests and not reached and unread is None:
        # The YAML lists no test in the job, and the component records none
        # it reaches. Where the YAML misses a test the manifest tags (a tag
        # set in a generic test's own config), the component's record still
        # names what the job reaches, so neither list alone decides this.
        row["price"] = {
            "tests": 0,
            "per_run": {"estimate": 0, "complete": True},
            "per_day": {"estimate": 0, "complete": True},
            "note": (
                "the plan lists no dbt test in the job, and the component "
                "records none it reaches: the component builds it only where "
                "Dex verify's scheduled checks join it, which this price does "
                "not cover"
            ),
        }
        return []
    rows = [
        _Row(
            {
                "model": t["model"],
                "test": t["test"],
                "cadence": SCHEDULED,
                "status": "already_listed",
            },
            reads=[
                {"model": t["model"]},
                *({"relation": r} for r in t.get("relations") or ()),
            ],
        )
        for t in tests
        if t["model"] is not None
    ]
    # The other tests the job reaches, over every relation dbt's manifest says
    # each reads; one that reads none is unknown, not free.
    reached_rows = [
        _Row(
            {
                "model": r.get("model"),
                "test": r.get("name"),
                "cadence": SCHEDULED,
                "status": "already_listed",
            },
            reads=[dict(read) for read in r.get("reads") or ()],
        )
        for r in reached
        if r.get("reads")
    ]
    report: dict[str, Any] = {"tests": rows + reached_rows}
    warnings: list[str] = []
    try:
        warnings.extend(test_cost.price(engine, report, edits=edits))
    except Exception as exc:
        warnings.append(
            f"could not price job {row['name']} ({type(exc).__name__}); the plan "
            "itself is unaffected"
        )
    cost = report.get("cost") or {}
    paradigm = cost.get("paradigm")
    per_test: list[dict[str, Any]] = []
    priced = iter(rows)
    for test in tests:
        if test["model"] is None:
            estimate: dict[str, Any] = {
                "status": "unknown",
                "reason": SINGULAR_TEST,
                "detail": "a singular test's YAML does not say which model it reads",
            }
        else:
            estimate = dict(next(priced).get("cost") or {"status": "unknown"})
            if test.get("unread"):
                estimate = {
                    "status": "unknown",
                    "reason": READS_UNREAD,
                    "detail": (
                        "the test reads a relation beside its model that its "
                        "arguments do not name as a ref() or source()"
                    ),
                }
            elif test["monitor"] and paradigm != "free_local":
                estimate = {
                    "status": "unknown",
                    "reason": MONITOR_UNPRICED,
                    "detail": (
                        "an Elementary monitor reads its own run history beside "
                        "the model, which no size-based estimate covers"
                    ),
                }
        per_test.append(
            {
                "test": test["test"],
                "model": test["model"],
                "monitor": test["monitor"],
                "cost": estimate,
            }
        )
    priced_reached = iter(reached_rows)
    for found in reached:
        if not found.get("reads"):
            estimate = {
                "status": "unknown",
                "reason": READS_UNREAD,
                "detail": "the manifest names no relation the test reads",
            }
        else:
            estimate = dict(next(priced_reached).get("cost") or {"status": "unknown"})
            if found.get("monitor") and paradigm != "free_local":
                estimate = {
                    "status": "unknown",
                    "reason": MONITOR_UNPRICED,
                    "detail": (
                        "an Elementary monitor reads its own run history beside "
                        "the model, which no size-based estimate covers"
                    ),
                }
        entry = {
            "test": found.get("name"),
            "model": found.get("model"),
            "monitor": bool(found.get("monitor")),
            "reached": True,
            "unique_id": found.get("unique_id"),
            # One run per op whose dbt build reaches it (#1976); for one of
            # the job's own checks, the runs beyond its own op's build.
            "runs": _runs(found),
            "cost": estimate,
        }
        if found.get("own"):
            entry["own"] = True
        per_test.append(entry)
    known = [t for t in per_test if t["cost"].get("status") == "estimated"]
    complete = len(known) == len(per_test) and unread is None
    per_run = (
        sum((t["cost"].get("estimate") or 0) * t.get("runs", 1) for t in known)
        if known
        else None
    )
    runs = int(row.get("runs_per_day") or 0)
    average = float(row.get("runs_per_day_average") or 0.0)
    row["price"] = {
        "tests": len(per_test),
        "prod": cost.get("prod"),
        "paradigm": paradigm,
        "unit": cost.get("unit"),
        "per_run": {
            "estimate": per_run,
            "estimated": len(known),
            "unknown": len(per_test) - len(known),
            "complete": complete,
        },
        # The busiest day, and the coming year's average: a weekly job's busiest
        # day is one run, its average a seventh.
        "per_day": {
            "estimate": None if per_run is None else per_run * runs,
            "runs": runs,
            "average": None if per_run is None else per_run * average,
            "average_runs": average,
            "complete": complete,
        },
        "by_test": per_test,
    }
    if reached:
        row["price"]["reached"] = len(reached)
    if unread is not None:
        # What else the job's dbt build runs is not known: its price has an
        # unknown input, so it is not complete (#1887).
        row["price"]["reach"] = {
            "status": "not_read",
            "reason_code": unread.reason_code,
        }
        warnings.append(
            f"job {row['name']}'s price counts its own tests alone: the other "
            "tests the names its checks are selected by reach were not read "
            f"({unread.why}), so its per-day price is partial"
        )
    if len(known) < len(per_test):
        warnings.append(
            f"{len(per_test) - len(known)} of {len(per_test)} test(s) in job "
            f"{row['name']} have no production cost estimate "
            "(data.orchestration.jobs[].price.by_test[].cost.reason says why); its "
            "per-day price is partial"
        )
    return warnings
