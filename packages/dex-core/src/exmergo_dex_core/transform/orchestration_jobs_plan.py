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
(:mod:`~exmergo_dex_core.check_cadence`): dbt's ``tag:`` selection matches a tag
in any case and adds a selected model's tests, and the Dex component keeps only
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
settings; a plan that touches neither the dbt project nor the schedule file
reads neither.

**The splice** keeps every other byte of the file: no ``jobs`` key, ``jobs:
[]`` (as ``transform init`` writes it) and ``jobs: null`` each gain the block;
a block list gains or changes one item; line endings stay the file's own. A
``jobs`` value written as a non-empty flow list, a job written as a flow
mapping that would change, or a ``jobs`` block holding a YAML anchor or alias
is not spliced: the derivation is reported and not written.

**What the plan shows** per job (``data.orchestration.jobs``): its status, its
next three ticks in its zone, the most runs one day of the coming year holds,
``never_fires`` (with a warning) for a cron that never ticks, and for the
derived job its price.

**The price.** Dagster runs the job on its cron, so the plan prices it per day
before it is approved, from :mod:`.test_cost`'s per-run figure for each test the
job holds, read from the YAML as the plan leaves it: the per-run sum times the
runs per day. ``complete`` only where every test in it is priced. A monitor on
a connector that bills is unknown (``monitor_unpriced``): an Elementary monitor
reads its own run history beside the model, which no size-based estimate
covers. A singular test is unknown (``singular_test``), since the YAML does not
say which model it reads. A job that holds no test is priced at zero, its
schedule still written: the component builds no job for it and says so.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import yaml

from .. import orchestration_derivation as od
from ..check_cadence import (
    DERIVED_SELECT,
    MONITOR_MARKER,
    MONITOR_TAG,
    SCHEDULED_CHECKS_JOB,
    next_ticks,
    runs_per_day,
)
from ..generated_tests import EVERY_RUN, SCHEDULED

__all__ = [
    "MONITOR_UNPRICED",
    "SINGULAR_TEST",
    "DerivedJob",
    "derived_job",
    "left_behind",
    "reference_jobs",
    "report_jobs",
    "splice_jobs",
]

MONITOR_UNPRICED = "monitor_unpriced"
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
                    for job in load_schedule(newest.orchestration["derived"]).jobs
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
    from the file was removed by hand."""

    from ..orchestration_schedule import load_schedule
    from .orchestration_schedule_plan import _content_lines, _normalized

    on_disk = load_schedule(content)
    rendered = job.text()
    mine = (reference or {}).get(job.name)
    rows: list[dict[str, Any]] = []
    divergences: list[dict[str, Any]] = []
    action: str | None = None  # "add" or "replace"
    written = next((j for j in on_disk.jobs if j.name == job.name), None)
    if written is not None:
        text = _normalized(written.text)
        if text == rendered:
            rows.append({**job.row(), "status": "unchanged", "derived": True})
        elif mine is not None and text == mine:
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
    root = yaml.compose(content, Loader=yaml.SafeLoader)
    key_node, value_node = _jobs_nodes(root)
    if _aliased(content):
        return (
            content,
            rows,
            divergences,
            "its jobs block holds a YAML anchor or alias, which a derivation "
            "cannot splice into",
        )
    crlf = "\r\n" in content
    lines = content.split("\n")
    end = "\r" if crlf else ""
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
        at = len(lines) - 1 if lines and lines[-1] == "" else len(lines)
        if at == len(lines) and lines:
            # A file with no final newline: end its last line first.
            lines[-1] = lines[-1] + end
            lines.append("")
            at = len(lines) - 1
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
    # `jobs:`, `jobs: null`, `jobs: ~` or `jobs: []`: the key's lines become the block.
    first = key_node.start_mark.line
    last_line = max(value_node.end_mark.line, first)
    if value_node.end_mark.column == 0 and value_node.end_mark.line > first:
        last_line -= 1
    prefix = lines[first][: key_node.start_mark.column]
    lines[first : last_line + 1] = [f"{prefix}jobs:{end}", *new]
    return "\n".join(lines), rows, divergences, None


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
    from .orchestration_schedule_plan import _normalized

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
        text = _normalized(written.text)
        if text == job.text():
            status = "unchanged"
        elif mine is not None and text == mine:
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


# --- what the plan shows --------------------------------------------------------


def report_jobs(
    engine: Any,
    report: dict[str, Any],
    rows: list[dict[str, Any]],
    files: Mapping[str, str] | None,
    *,
    now: datetime,
) -> list[str]:
    """Add ``rows`` to ``report`` as ``jobs``, each with its next ticks, its
    runs per day and, for the derived job, its price. Returns the warnings."""

    warnings: list[str] = []
    for row in rows:
        cron, tz = str(row["cron"]), str(row["tz"])
        row["next_ticks"] = next_ticks(cron, tz, now)
        row["runs_per_day"] = runs_per_day(cron, tz, now)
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
    if derived is not None and files is not None:
        held = held_out_tests(files)
        tests = [t for t in held if t["reached"]]
        derived["tests"] = len(tests)
        unscheduled = sorted(t["test"] for t in held if not t["reached"])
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
        warnings.extend(_price(engine, derived, tests))
    report["jobs"] = sorted(rows, key=lambda r: (not r.get("derived"), r["name"]))
    return warnings


def held_out_tests(files: Mapping[str, str]) -> list[dict[str, Any]]:
    """Each held-out test the YAML of ``files`` lists: a model's, seed's or
    snapshot's (``model`` names it), and a singular test's properties (no
    ``model``). Read with :mod:`~exmergo_dex_core.check_cadence`'s rule on the
    test's own tags, as written, as dbt keeps them in the manifest the
    component reads (dbt 1.12 renders no template in a test's tags)."""

    found: list[dict[str, Any]] = []
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for block in _NODE_BLOCKS:
            for node in parsed.get(block) or []:
                if not isinstance(node, dict) or not isinstance(node.get("name"), str):
                    continue
                listed = [*_listed(node)]
                for column in node.get("columns") or []:
                    if isinstance(column, dict):
                        listed.extend(_listed(column))
                for test in listed:
                    found.extend(_held(test, node["name"], path))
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


def _held(test: Any, model: str, path: str) -> list[dict[str, Any]]:
    if not isinstance(test, Mapping) or len(test) != 1:
        return []
    name, body = next(iter(test.items()))
    if not isinstance(body, Mapping):
        return []
    tags = _tags(body)
    if not _is_held(tags, body):
        return []
    return [
        {
            "test": str(body.get("name") or name),
            "model": model,
            "monitor": _is_monitor(tags, body),
            # The derived select reaches a monitor by its tag only.
            "reached": MONITOR_TAG in tags or SCHEDULED in tags,
            "path": path,
        }
    ]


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
    engine: Any, row: dict[str, Any], tests: Sequence[Mapping[str, Any]]
) -> list[str]:
    """The derived job's price per run and per day, onto ``row``."""

    from . import test_cost

    if not tests:
        row["price"] = {
            "tests": 0,
            "per_run": {"estimate": 0, "complete": True},
            "per_day": {"estimate": 0, "complete": True},
            "note": "the job holds no test: the component builds no job for it",
        }
        return []
    rows = [
        {
            "model": t["model"],
            "test": t["test"],
            "cadence": SCHEDULED,
            "status": "already_listed",
        }
        for t in tests
        if t["model"] is not None
    ]
    report: dict[str, Any] = {"tests": rows}
    warnings: list[str] = []
    try:
        warnings.extend(test_cost.price(engine, report))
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
            if test["monitor"] and paradigm != "free_local":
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
    known = [t["cost"] for t in per_test if t["cost"].get("status") == "estimated"]
    complete = len(known) == len(per_test)
    per_run = sum(c.get("estimate") or 0 for c in known) if known else None
    runs = int(row.get("runs_per_day") or 0)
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
        "per_day": {
            "estimate": None if per_run is None else per_run * runs,
            "runs": runs,
            "complete": complete,
        },
        "by_test": per_test,
    }
    if not complete:
        warnings.append(
            f"{len(per_test) - len(known)} of {len(per_test)} test(s) in job "
            f"{row['name']} have no production cost estimate "
            "(data.orchestration.jobs[].price.by_test[].cost.reason says why); its "
            "per-day price is partial"
        )
    return warnings
