"""The scheduled-checks split, offline (#1725): the rule for where a test runs
and whether its check blocks, the ``jobs:`` reader, and the job a plan derives,
splices and prices. Dagster is not imported: what Dagster does with the job is
:mod:`tests.orchestration.test_scheduled_checks`.

Each guarantee is a pair: a case built to break it, which must fail, and one
built to hold it, which must pass.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml

from exmergo_dex_core import check_cadence as cc
from exmergo_dex_core import dbt_tests
from exmergo_dex_core.generated_tests import is_generated
from exmergo_dex_core.orchestration_schedule import ScheduleFileError, load_schedule
from exmergo_dex_core.transform import orchestration_jobs_plan as jp

from .schedule_helpers import (
    ORCH,
    SCHEDULE,
    apply,
    pin_clock,
    plan,
    reach_read,
    repo,
    schedule_text,
    sql,
    yml,
)

MARKER = {"dex": {"monitor": {"vendor": "elementary", "field": "columns.x.role"}}}


def _node(**body: Any) -> dict[str, Any]:
    """A manifest test node: dbt writes a test's tags in both places."""

    tags = body.pop("tags", [])
    config = {"tags": tags, **body.pop("config", {})}
    return {"tags": tags, "config": config, **body}


# --- where a test runs ----------------------------------------------------------


@pytest.mark.parametrize(
    ("tags", "held"),
    [
        (["dex_scheduled"], True),
        ("dex_scheduled", True),
        (["dex_monitor"], True),
        (["dex_every_run", "dex_scheduled"], False),
        (["DEX_SCHEDULED"], False),
        (["Dex_Scheduled"], False),
        (["dex_every_run"], False),
        ([], False),
    ],
)
def test_a_test_is_held_out_by_its_own_exact_cadence_tag(tags, held):
    assert cc.held_out(_node(tags=tags)) is held


@pytest.mark.parametrize("where", ["config", "top"])
def test_a_tag_in_config_tags_or_top_level_tags_reads_alike(where):
    node = (
        {"config": {"tags": ["dex_scheduled"]}, "tags": []}
        if where == "config"
        else {"config": {}, "tags": "dex_scheduled"}
    )
    assert cc.held_out(node)


@pytest.mark.parametrize(
    ("tags", "yaml_body"),
    [
        (["dex_scheduled"], {"config": {"tags": ["dex_scheduled"]}}),
        ("dex_scheduled", {"tags": "dex_scheduled"}),
        (["DEX_SCHEDULED"], {"config": {"tags": ["DEX_SCHEDULED"]}}),
        (["dex_every_run"], {"tags": ["dex_every_run"]}),
        (["dex_monitor"], {"config": {"tags": ["dex_monitor"]}}),
    ],
)
def test_the_component_the_plan_and_is_generated_read_one_set_of_tags(tags, yaml_body):
    # The component reads the manifest node; the plan reads the YAML entry;
    # is_generated reads the same entry. A cadence tag is the same to all three.
    component = cc.held_out(_node(tags=tags))
    planned = jp._is_held(jp._tags(yaml_body), yaml_body)
    assert component == planned
    if "dex_monitor" not in str(tags):
        # A cadence tag is Dex's exactly as is_generated reads one: lower case.
        assert is_generated({"unique": yaml_body}) == (str(tags) == str(tags).lower())


@pytest.mark.parametrize(
    ("node", "monitor"),
    [
        (_node(tags=["dex_monitor"], config={"meta": MARKER}), True),
        (_node(tags=["dex_monitor"]), True),
        (_node(config={"meta": MARKER}), True),
        ({"tags": [], "config": {}, "meta": MARKER}, True),
        (_node(), False),
        (_node(config={"meta": {"dex": {"monitor": "yes"}}}), False),
    ],
)
def test_dexs_monitor_mark_is_the_tag_or_the_marker(node, monitor):
    assert cc.is_monitor(node) is monitor
    assert cc.held_out(node) is monitor


# --- whether a check blocks -----------------------------------------------------


@pytest.mark.parametrize(
    ("severity", "blocks"),
    [
        ("error", True),
        ("ERROR", True),
        ("warn", False),
        ("Warn", False),
        (" warn ", False),
        (None, True),
        ("", True),
        ("fatal", True),
        ("{{ 'warn' if target.name == 'prod' else 'error' }}", True),
    ],
)
def test_one_severity_rule_for_dbt_tests_and_the_checks(severity, blocks):
    node = _node(config={} if severity is None else {"severity": severity})
    assert cc.blocks(node) is blocks
    assert (dbt_tests.test_severity(node) == "error") is blocks


@pytest.mark.parametrize("severity", [None, "error", "ERROR"])
def test_a_monitor_never_blocks_whatever_its_severity(severity):
    config = {"meta": MARKER, **({} if severity is None else {"severity": severity})}
    monitor = _node(tags=["dex_monitor"], config=config)
    assert not cc.blocks(monitor)
    # The pair: the same test without Dex's marks blocks.
    plain = _node(config={} if severity is None else {"severity": severity})
    assert cc.blocks(plain)


@pytest.mark.parametrize("severity", [None, "error", "ERROR"])
def test_a_scheduled_test_never_blocks_whatever_its_severity(severity):
    config = {} if severity is None else {"severity": severity}
    scheduled = _node(tags=["dex_scheduled"], config=config)
    assert cc.held_out(scheduled)
    assert not cc.blocks(scheduled)
    # The pairs: with dex_every_run too it runs in the materialization and its
    # severity decides; the same tag in another case is not Dex's.
    for tags in (["dex_scheduled", "dex_every_run"], ["DEX_SCHEDULED"]):
        node = _node(tags=tags, config=config)
        assert not cc.held_out(node)
        assert cc.blocks(node)


# --- the cron and the zone -------------------------------------------------------


def test_runs_per_day_and_the_next_ticks():
    now = datetime(2027, 3, 27, 12, 0, tzinfo=UTC)
    assert cc.runs_per_day("0 3 * * *", "UTC", now) == 1
    # Rome skips 02:30 on 2027-03-28 and holds it twice on 2027-10-31: Dagster
    # places it once on each, so a day never holds two runs.
    assert cc.runs_per_day("30 2 * * *", "Europe/Rome", now) == 1
    ticks = cc.next_ticks("30 2 * * *", "Europe/Rome", now)
    assert ticks[0].startswith("2027-03-28T03:00")
    assert ticks[1] == "2027-03-29T02:30:00+02:00"
    assert cc.runs_per_day("0 3 31 2 *", "UTC", now) == 0
    assert cc.next_ticks("0 3 31 2 *", "UTC", now) == []
    assert cc.runs_per_day("0 */6 * * *", "UTC", now) == 4


@pytest.mark.parametrize(
    "cron",
    ["0 0 31 2 *", "0 0 31 2 MON", "0 0 30 2 1-5", "0 0 31 2 */1", "0 0 31 FEB MON"],
)
def test_a_february_30th_or_31st_alone_is_refused_as_dagster_refuses_it(cron):
    # Dagster refuses these when the code location loads, whatever the day of
    # the week says, so the refusal names that and not a tick that never comes.
    refusal = cc.impossible_day(cron)
    assert refusal is not None
    assert "Dagster refuses a schedule on it" in refusal


@pytest.mark.parametrize("cron", ["0 0 31 4 *", "0 0 31 4,6 *", "0 0 30-31 2 *"])
def test_a_day_that_never_comes_is_refused_without_claiming_dagster_refuses_it(cron):
    # Dagster accepts these and builds a schedule that never ticks; Dex refuses
    # them for never firing, and the refusal must not say Dagster refuses them.
    refusal = cc.impossible_day(cron)
    assert refusal is not None
    assert refusal.endswith("so it never fires")
    assert "Dagster" not in refusal


@pytest.mark.parametrize(
    "cron", ["0 0 31 1-2 *", "0 0 29 2 *", "0 0 31 4 MON", "0 0 * 2 *"]
)
def test_a_cron_naming_a_day_that_exists_is_not_refused(cron):
    assert cc.impossible_day(cron) is None


# --- the reader ----------------------------------------------------------------


def _file(jobs: str) -> str:
    return "version: 1\nentries: []\n" + jobs


@pytest.mark.parametrize(
    ("jobs", "says"),
    [
        (
            'jobs:\n  - {name: __ASSET_JOB, cron: "0 3 * * *", tz: UTC, select: x}\n',
            "Dagster reserves",
        ),
        (
            'jobs:\n  - {name: nightly, cron: "0 3 * * *", tz: UTC, select: x}\n'
            '  - {name: Nightly, cron: "0 3 * * *", tz: UTC, select: x}\n',
            "differing only by case",
        ),
        (
            'jobs:\n  - {name: nightly, cron: "0 3 * * *", tz: UTC, select: " "}\n',
            "`select` is empty",
        ),
        (
            'jobs:\n  - {name: n, cron: "0 3 * * *", tz: europe/rome, select: x}\n',
            "europe/rome",
        ),
        (
            'jobs:\n  - {name: n, cron: "0 3 * * *", tz: UTC, select: "{{ x }}"}\n',
            "not a template",
        ),
        (
            'jobs:\n  - name: n\n    cron: "0 3 * * *"\n    cron: "0 4 * * *"\n'
            "    tz: UTC\n    select: x\n",
            "written twice",
        ),
        ('jobs:\n  - {name: n, cron: "0 3 * *", tz: UTC, select: x}\n', "cron"),
        (
            'jobs:\n  - {name: n, cron: "0 3 31 2 *", tz: UTC, select: x}\n',
            "names no day that exists",
        ),
        (
            'jobs:\n  - {name: n, cron: "0 3 31 2 MON", tz: UTC, select: x}\n',
            "Dagster refuses a schedule on it",
        ),
    ],
)
def test_a_jobs_entry_the_reader_refuses(jobs, says):
    with pytest.raises(ScheduleFileError) as raised:
        load_schedule(_file(jobs))
    assert says in str(raised.value)


def test_a_quoted_cron_with_trailing_spaces_reads_as_its_five_fields():
    (job,) = load_schedule(
        _file('jobs:\n  - {name: n, cron: "0 3 * *  *  ", tz: UTC, select: x}\n')
    ).jobs
    assert job.cron == "0 3 * * *"


# --- the splice -----------------------------------------------------------------

JOB = jp.DerivedJob(
    name="dex_scheduled_checks", cron="0 3 * * *", tz="UTC", select=cc.DERIVED_SELECT
)
HEAD = "# kept\nversion: 1\nentries: []\n"


@pytest.mark.parametrize(
    "jobs", ["", "jobs: []\n", "jobs: null\n", "jobs:\n", "jobs: ~\n"]
)
def test_the_job_is_spliced_into_a_file_with_no_or_empty_jobs(jobs):
    text, rows, divergences, unwritten = jp.splice_jobs(
        HEAD + jobs, JOB, None, record=False
    )
    assert unwritten is None and divergences == []
    assert rows[0]["status"] == "added"
    assert text.startswith(HEAD)
    (job,) = load_schedule(text).jobs
    assert (job.name, job.cron, job.tz, job.select) == (
        JOB.name,
        JOB.cron,
        JOB.tz,
        JOB.select,
    )


def test_a_file_with_no_final_newline_gains_the_job_after_its_last_line():
    text, _, _, unwritten = jp.splice_jobs(HEAD.rstrip("\n"), JOB, None, record=False)
    assert unwritten is None
    assert text.startswith(HEAD)
    assert load_schedule(text).jobs[0].name == JOB.name


def test_crlf_line_endings_are_kept():
    content = HEAD.replace("\n", "\r\n") + "jobs: []\r\n"
    text, _, _, unwritten = jp.splice_jobs(content, JOB, None, record=False)
    assert unwritten is None
    assert "\r\n" in text and "\n" not in text.replace("\r\n", "")
    assert load_schedule(text).jobs[0].name == JOB.name


@pytest.mark.parametrize(
    ("jobs", "says"),
    [
        (
            'jobs: [{name: other, cron: "0 4 * * *", tz: UTC, select: "tag:x"}]\n',
            "flow list",
        ),
        (
            'jobs:\n  - &j {name: other, cron: "0 4 * * *", tz: UTC, select: x}\n',
            "anchor or alias",
        ),
    ],
)
def test_a_jobs_block_the_splice_cannot_edit_is_reported_not_written(jobs, says):
    content = HEAD + jobs
    text, _, _, unwritten = jp.splice_jobs(content, JOB, None, record=False)
    assert unwritten is not None and says in unwritten
    assert text == content


FLOW_JOB = (
    '{name: dex_scheduled_checks, cron: "0 3 * * *", tz: UTC, '
    'select: "tag:dex_scheduled tag:dex_monitor"}'
)


@pytest.mark.parametrize(
    ("flow", "block", "reference"),
    [
        # No jobs key, and an empty jobs list: the job would be added.
        ("{version: 1, entries: []}\n", "version: 1\nentries: []\n", False),
        (
            "{version: 1, entries: [], jobs: []}\n",
            "version: 1\nentries: []\njobs: []\n",
            False,
        ),
        (
            "{version: 1, entries: [{model: stg_a, trigger: none}], jobs: []}\n",
            "version: 1\nentries:\n  - {model: stg_a, trigger: none}\njobs: []\n",
            False,
        ),
        # Dex's job, as the last plan wrote it, moved by the settings.
        (
            "{version: 1, entries: [], jobs: [" + FLOW_JOB + "]}\n",
            "version: 1\nentries: []\njobs:\n  - name: dex_scheduled_checks\n"
            '    cron: "0 3 * * *"\n    tz: UTC\n'
            '    select: "tag:dex_scheduled tag:dex_monitor"\n',
            True,
        ),
    ],
)
def test_a_flow_style_root_is_reported_not_written(flow, block, reference):
    """A block spliced into a file written as one flow mapping would end the
    mapping early. The pair: the same values written in block style take
    the splice."""

    moved = jp.DerivedJob(JOB.name, "0 4 * * *", "UTC", JOB.select)
    for content, written in ((flow, False), (block, True)):
        assert load_schedule(content).version == 1  # the reader accepts both
        mine = _reference_of(content) if reference else None
        text, _, _, unwritten = jp.splice_jobs(content, moved, mine, record=False)
        if written:
            assert unwritten is None, content
            (job,) = load_schedule(text).jobs
            assert (job.name, job.cron) == (JOB.name, "0 4 * * *")
        else:
            assert unwritten is not None and "one flow mapping" in unwritten
            assert text == content


def test_the_alias_detector_reads_only_the_jobs_block():
    assert jp._aliased("jobs: &x []\n")
    assert jp._aliased("a: &x 1\njobs:\n  - *x\n")
    assert not jp._aliased("a: &x 1\nb: *x\njobs: []\n")


def _with_job(cron: str = "0 3 * * *", tz: str = "UTC", select: str | None = None):
    job = jp.DerivedJob(JOB.name, cron, tz, select or JOB.select)
    return HEAD + "jobs:\n" + "".join(f"  {line}\n" for line in job.lines()), job


@pytest.mark.parametrize(
    "edited",
    [
        {"cron": "0 4 * * *"},
        {"tz": "Europe/Rome"},
        {"select": "tag:dex_scheduled"},
    ],
)
def test_a_hand_edited_job_stands_and_is_reported(edited):
    content, written = _with_job(**edited)
    # The last plan recorded the derived job; the file holds another.
    reference = {JOB.name: JOB.text()}
    text, rows, divergences, unwritten = jp.splice_jobs(
        content, JOB, reference, record=True
    )
    assert text == content and unwritten is None
    assert rows[0]["status"] == "hand_edit_stands"
    assert divergences == [
        {
            "kind": "job",
            "name": JOB.name,
            "line": 5,
            "reason": "edited",
            "derived": JOB.row(),
        }
    ]
    # The pair: the job as Dex last wrote it, with the settings since moved, is
    # Dex's, and is brought up to them.
    moved = jp.DerivedJob(JOB.name, "30 2 * * *", "Europe/Rome", JOB.select)
    text, rows, divergences, _ = jp.splice_jobs(
        content, moved, {JOB.name: written.text()}, record=True
    )
    assert rows[0]["status"] == "changed" and divergences == []
    (job,) = load_schedule(text).jobs
    assert (job.cron, job.tz) == ("30 2 * * *", "Europe/Rome")
    assert text.startswith(HEAD)


def test_a_job_removed_by_hand_stays_removed_and_is_reported():
    text, rows, divergences, unwritten = jp.splice_jobs(
        HEAD + "jobs: []\n", JOB, {JOB.name: JOB.text()}, record=True
    )
    assert text == HEAD + "jobs: []\n" and unwritten is None
    assert rows[0]["status"] == "hand_removal_stands"
    assert divergences[0]["reason"] == "removed"
    # The pair: with no record of Dex having written it, it is added.
    _, rows, _, _ = jp.splice_jobs(HEAD + "jobs: []\n", JOB, None, record=False)
    assert rows[0]["status"] == "added"


def test_a_second_job_added_by_hand_stands_and_the_derived_one_lands_after_it():
    other = (
        'jobs:\n  - name: weekly\n    cron: "0 4 * * 0"\n    tz: UTC\n'
        '    select: "tag:weekly"\n'
    )
    text, rows, _, unwritten = jp.splice_jobs(HEAD + other, JOB, None, record=False)
    assert unwritten is None
    assert text.startswith(HEAD + other)
    assert [j.name for j in load_schedule(text).jobs] == ["weekly", JOB.name]
    assert {r["name"]: r["status"] for r in rows} == {
        JOB.name: "added",
        "weekly": "hand_added",
    }


def test_a_flow_mapping_job_that_must_change_is_not_written():
    content = HEAD + (
        'jobs:\n  - {name: dex_scheduled_checks, cron: "0 3 * * *", tz: UTC, '
        'select: "tag:dex_scheduled tag:dex_monitor"}\n'
    )
    moved = jp.DerivedJob(JOB.name, "0 4 * * *", "UTC", JOB.select)
    text, _, _, unwritten = jp.splice_jobs(
        content, moved, _reference_of(content), record=True
    )
    assert unwritten is not None and "flow mapping" in unwritten
    assert text == content


def _reference_of(content: str) -> dict[str, str]:
    from exmergo_dex_core.transform.orchestration_schedule_plan import _normalized

    return {job.name: _normalized(job.text) for job in load_schedule(content).jobs}


# --- the plan, end to end on DuckDB ----------------------------------------------

SCHEDULED_YML = """\
version: 2
models:
  - name: stg_a
    data_tests:
      - not_null:
          arguments: {column_name: id}
          config: {tags: [dex_scheduled]}
    columns:
      - name: id
        data_tests:
          - unique
          - accepted_values:
              arguments: {values: [1]}
              config:
                tags: [dex_monitor]
                meta: {dex: {monitor: {vendor: elementary, field: columns.id.role}}}
"""


def _repo(tmp_path: Path, **orchestration: Any) -> Path:
    return repo(tmp_path, {"stg_a": "select 1 as id\n"}, orchestration=orchestration)


def _set(root: Path, **orchestration: Any) -> None:
    path = root / ".dex" / "config.yml"
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["orchestration"].update(orchestration)
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _jobs(result) -> dict[str, dict[str, Any]]:
    return {row["name"]: row for row in result.data()["orchestration"]["jobs"]}


def test_a_plan_derives_the_job_from_the_two_settings(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _repo(
        tmp_path,
        scheduled_checks_cron="30 2 * * *",
        default_schedule={"cron": "0 5 * * *", "tz": "Europe/Rome"},
    )
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["status"] == "added"
    assert (row["cron"], row["tz"], row["select"]) == (
        "30 2 * * *",
        "Europe/Rome",
        cc.DERIVED_SELECT,
    )
    assert len(row["next_ticks"]) == 3 and row["runs_per_day"] == 1
    apply(root, result.plan_id)
    (job,) = load_schedule(schedule_text(root)).jobs
    assert (job.cron, job.tz) == ("30 2 * * *", "Europe/Rome")


def test_a_changed_setting_reaches_the_job_at_the_next_plan(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    apply(root, plan(root, sql("stg_a", "select 2 as id\n")).plan_id)
    _set(
        root,
        scheduled_checks_cron="15 4 * * *",
        default_schedule={"cron": "0 5 * * *", "tz": "Europe/Rome"},
    )
    result = plan(root, sql("stg_a", "select 3 as id\n"))
    assert _jobs(result)[JOB.name]["status"] == "changed"
    apply(root, result.plan_id)
    (job,) = load_schedule(schedule_text(root)).jobs
    assert (job.cron, job.tz) == ("15 4 * * *", "Europe/Rome")


def test_a_hand_edited_job_stands_across_a_changed_setting(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    apply(root, plan(root, sql("stg_a", "select 2 as id\n")).plan_id)
    path = root / SCHEDULE
    edited = path.read_text(encoding="utf-8").replace(
        'cron: "0 3 * * *"', 'cron: "0 1 * * *"'
    )
    path.write_text(edited, encoding="utf-8", newline="\n")
    _set(root, scheduled_checks_cron="15 4 * * *")
    result = plan(root, sql("stg_a", "select 3 as id\n"))
    assert _jobs(result)[JOB.name]["status"] == "hand_edit_stands"
    (divergence,) = [
        d for d in result.data()["orchestration"]["divergences"] if d["kind"] == "job"
    ]
    assert divergence["derived"]["cron"] == "15 4 * * *"
    assert any("edited or removed by hand" in w for w in result.warnings)


def test_a_plan_writing_the_schedule_itself_reports_the_job_left_behind(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    apply(root, plan(root, sql("stg_a", "select 2 as id\n")).plan_id)
    _set(root, scheduled_checks_cron="15 4 * * *")
    text = schedule_text(root) + "# reviewed\n"
    written = PlanEdit(
        path=f"{ORCH}/dex_schedule.yml",
        new_content=text,
        kind=EditKind.ORCHESTRATION_YML,
    )
    result = plan(root, written)
    row = _jobs(result)[JOB.name]
    assert row["status"] == "left_behind"
    assert row["settings"]["cron"] == "15 4 * * *"
    assert any("next plan that derives the schedule" in w for w in result.warnings)


def test_with_orchestration_off_no_job_is_derived(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    _set(root, vendor=None)
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    assert "orchestration" not in result.data()
    assert not (root / SCHEDULE).exists()


def test_a_cron_with_no_tick_in_the_coming_year_is_reported(tmp_path, monkeypatch):
    # 29 February exists, and the year from the pinned clock holds none.
    pin_clock(monkeypatch)
    root = _repo(tmp_path, scheduled_checks_cron="0 3 29 2 *")
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["never_fires"] is True and row["next_ticks"] == []
    assert any("never fires" in w for w in result.warnings)


def test_a_scheduled_checks_cron_naming_no_day_that_exists_refuses_the_plan(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.plans import PlanError

    pin_clock(monkeypatch)
    root = _repo(tmp_path, scheduled_checks_cron="0 3 31 2 *")
    with pytest.raises(PlanError) as raised:
        plan(root, sql("stg_a", "select 2 as id\n"))
    assert "orchestration.scheduled_checks_cron" in str(raised.value)
    assert "Dagster refuses" in str(raised.value)
    # The pair: a day that exists in some month it names is planned.
    _set(root, scheduled_checks_cron="0 3 31 1,2 *")
    assert _jobs(plan(root, sql("stg_a", "select 2 as id\n")))[JOB.name]


def _writes_its_own_job(tmp_path: Path, monkeypatch, cron: str):
    """A repo whose last plan wrote the job, its scheduled_checks_cron then set
    to ``cron``, and an edit writing the schedule file itself, the job as that
    plan wrote it and a second job added beside it."""

    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    apply(root, plan(root, sql("stg_a", "select 2 as id\n")).plan_id)
    _set(root, scheduled_checks_cron=cron)
    text = schedule_text(root)
    assert text.endswith('select: "tag:dex_scheduled tag:dex_monitor"\n')
    text += '  - {name: audit, cron: "0 4 * * 0", tz: UTC, select: "tag:dex_monitor"}\n'
    written = PlanEdit(
        path=f"{ORCH}/dex_schedule.yml",
        new_content=text,
        kind=EditKind.ORCHESTRATION_YML,
    )
    return root, written


def test_a_plan_writing_its_own_job_is_made_beside_a_cron_naming_no_day(
    tmp_path, monkeypatch
):
    """A break: the payload writes the schedule file, so the configured cron is
    not applied, and the plan was refused for it. It is made, the setting's
    error a note, and the file's jobs read as written: Dex's not compared with
    the settings, the other one added by hand."""

    from exmergo_dex_core.transform.plans import PlanError

    root, written = _writes_its_own_job(tmp_path, monkeypatch, "0 3 31 2 *")
    refused: PlanError | None = None
    try:
        result = plan(root, written)
    except PlanError as error:
        refused = error
    assert refused is None, (
        f"a plan applying its own schedule file was refused: {refused}"
    )
    orchestration = result.data()["orchestration"]
    assert orchestration["derived"] is False
    (note,) = [
        n for n in orchestration["notes"] if "orchestration.scheduled_checks_cron" in n
    ]
    assert "'0 3 31 2 *' names no day that exists" in note
    jobs = _jobs(result)
    assert jobs[JOB.name]["status"] == "not_compared"
    assert jobs[JOB.name]["derived"] is True
    assert "settings" not in jobs[JOB.name]
    assert jobs[JOB.name]["cron"] == "0 3 * * *"
    assert len(jobs[JOB.name]["next_ticks"]) == 3
    assert jobs[JOB.name]["price"]
    assert (jobs["audit"]["status"], jobs["audit"]["derived"]) == ("hand_added", False)
    assert not any("next plan that derives the schedule" in w for w in result.warnings)


def test_the_same_cron_still_refuses_a_plan_deriving_the_job(tmp_path, monkeypatch):
    """The pair: with the same configuration, a plan that derives the job from
    the setting is refused, naming it; and with a cron that fires, the plan
    writing its own job reads Dex's against the settings, as before."""

    from exmergo_dex_core.transform.plans import PlanError

    root, _written = _writes_its_own_job(tmp_path, monkeypatch, "0 3 31 2 *")
    with pytest.raises(PlanError) as raised:
        plan(root, sql("stg_a", "select 3 as id\n"))
    assert "orchestration.scheduled_checks_cron" in str(raised.value)
    assert "names no day that exists" in str(raised.value)
    _set(root, scheduled_checks_cron="15 4 * * *")
    result = plan(root, _written)
    jobs = _jobs(result)
    assert jobs[JOB.name]["status"] == "left_behind"
    assert jobs[JOB.name]["settings"]["cron"] == "15 4 * * *"
    assert jobs["audit"]["status"] == "hand_added"
    assert not result.data()["orchestration"].get("notes")


# --- the price ------------------------------------------------------------------


def _priced(tmp_path: Path, *, prod: bool = True, tables: bool = True) -> Path:
    root = _repo(tmp_path)
    if prod:
        path = root / ".dex" / "config.yml"
        document = yaml.safe_load(path.read_text(encoding="utf-8"))
        document["duckdb"]["prod"] = "prod"
        path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    with duckdb.connect(str(root / "dev.duckdb")) as conn:
        conn.execute("create schema if not exists prod")
        if tables:
            conn.execute("create table prod.stg_a as select 1 as id")
    # What names stg_a's production relation: the manifest dbt last wrote.
    target = root / "analytics" / "target"
    target.mkdir(parents=True, exist_ok=True)
    node = {
        "name": "stg_a",
        "resource_type": "model",
        "package_name": "t",
        "database": "dev",
        "schema": "main",
        "alias": "stg_a",
        "config": {"schema": None, "materialized": "table"},
        "relation_name": '"dev"."main"."stg_a"',
        "depends_on": {"nodes": []},
    }
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "metadata": {"project_name": "t"},
                "nodes": {"model.t.stg_a": node},
                "sources": {},
            }
        ),
        encoding="utf-8",
    )
    return root


def test_the_jobs_price_per_day_with_every_test_priced(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced(tmp_path)
    result = plan(root, yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    price = row["price"]
    assert row["tests"] == 2 and price["tests"] == 2
    assert price["paradigm"] == "free_local"
    assert price["per_run"]["complete"] is True
    assert price["per_day"] == {
        "estimate": 0.0,
        "runs": 1,
        "average": 0.0,
        "average_runs": 1.0,
        "complete": True,
    }


def test_one_unpriced_test_makes_the_price_partial(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced(tmp_path, tables=False)
    result = plan(root, yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n"))
    price = _jobs(result)[JOB.name]["price"]
    assert price["per_run"]["complete"] is False
    assert price["per_day"]["complete"] is False
    assert any("per-day price is partial" in w for w in result.warnings)


def test_with_no_held_out_test_the_job_is_priced_at_zero(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced(tmp_path)
    result = plan(root, sql("stg_a", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["tests"] == 0
    assert row["price"]["per_day"] == {"estimate": 0, "complete": True}


def test_a_monitor_on_a_billed_connector_is_unknown_never_zero(monkeypatch):
    from exmergo_dex_core.transform import test_cost

    def fake_price(engine, report, **_):
        report["cost"] = {"paradigm": "bytes_scanned", "unit": "bytes", "prod": "p"}
        for row in report["tests"]:
            row["cost"] = {"status": "estimated", "estimate": 100.0}
        return []

    monkeypatch.setattr(test_cost, "price", fake_price)
    row: dict[str, Any] = {"name": JOB.name, "runs_per_day": 2}
    tests = [
        {"test": "s", "model": "m", "monitor": False, "reached": True},
        {"test": "mon", "model": "m", "monitor": True, "reached": True},
    ]
    jp._price(object(), row, tests)
    by = {t["test"]: t["cost"] for t in row["price"]["by_test"]}
    assert by["mon"]["reason"] == jp.MONITOR_UNPRICED
    assert by["s"]["estimate"] == 100.0
    assert row["price"]["per_run"] == {
        "estimate": 100.0,
        "estimated": 1,
        "unknown": 1,
        "complete": False,
    }
    assert row["price"]["per_day"]["estimate"] == 200.0


def test_a_plan_in_values_free_mode_refuses_before_any_price(tmp_path, monkeypatch):
    from exmergo_dex_core.cli import main

    pin_clock(monkeypatch)
    root = _priced(tmp_path)
    monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    payload = tmp_path / "edits.json"
    payload.write_text(
        '{"edits": [{"path": "models/stg_a.sql", "kind": "model_sql", '
        '"content": "select 2 as id\\n"}]}',
        encoding="utf-8",
    )
    import io
    from contextlib import redirect_stdout

    out = io.StringIO()
    with redirect_stdout(out):
        main(
            [
                "--repo-root",
                str(root),
                "transform",
                "plan",
                "x",
                "--edits-file",
                str(payload),
            ]
        )
    assert '"command_not_values_free"' in out.getvalue()
    monkeypatch.delenv("DEX_RESULT_MODE")
    assert "DEX_RESULT_MODE" not in os.environ


def test_a_job_zone_not_written_as_listed_is_refused_wherever_zoneinfo_finds_it(
    monkeypatch,
):
    # A disk that folds case finds `europe/rome`; the listing rule refuses it
    # there too. The platform's own lookup set aside, the rule alone holds it.
    from exmergo_dex_core import orchestration_schedule

    monkeypatch.setattr(orchestration_schedule, "valid_timezone", lambda value: value)
    job = '  - {name: n, cron: "0 3 * * *", tz: %s, select: x}\n'
    with pytest.raises(ScheduleFileError) as raised:
        load_schedule(_file("jobs:\n" + job % "europe/rome"))
    assert "as the IANA database lists it" in str(raised.value)
    (read,) = load_schedule(_file("jobs:\n" + job % "Europe/Rome")).jobs
    assert read.tz == "Europe/Rome"


@pytest.mark.parametrize("tz", ["europe/rome", "utc", "america/new_york"])
def test_a_model_zone_not_written_as_listed_is_refused_like_a_jobs(tz, monkeypatch):
    # A model entry is held to the listed spelling a job is, wherever
    # zoneinfo finds the name: the platform's own lookup set aside, as in
    # the job test above, the rule alone refuses it and names the entry.
    from exmergo_dex_core import orchestration_schedule

    monkeypatch.setattr(orchestration_schedule, "valid_timezone", lambda value: value)
    entry = (
        "version: 1\nentries:\n  - model: orders\n    trigger: on_cron\n"
        f'    cron: "0 3 * * *"\n    tz: {tz}\n'
    )
    with pytest.raises(ScheduleFileError) as raised:
        load_schedule(entry)
    assert "model orders" in str(raised.value)
    assert "as the IANA database lists it" in str(raised.value)


@pytest.mark.parametrize("tz", ["Europe/Rome", "UTC", "America/New_York"])
def test_a_model_zone_written_as_listed_reads(tz):
    entry = (
        "version: 1\nentries:\n  - model: orders\n    trigger: on_cron\n"
        f'    cron: "0 3 * * *"\n    tz: {tz}\n'
    )
    (read,) = load_schedule(entry).entries
    assert read.tz == tz


MARKER_ONLY_YML = """\
version: 2
models:
  - name: stg_a
    data_tests:
      - not_null:
          arguments: {column_name: id}
          config: {tags: [dex_scheduled]}
      - accepted_values:
          name: marker_only
          arguments: {column_name: id, values: [1]}
          config:
            meta: {dex: {monitor: {vendor: elementary, field: columns.id.role}}}
"""


def test_a_monitor_with_the_marker_alone_is_said_unscheduled(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _priced(tmp_path)
    result = plan(root, yml(MARKER_ONLY_YML), sql("stg_a", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["unscheduled"] == ["marker_only"]
    assert row["tests"] == 1
    assert any("without the dex_monitor tag" in w for w in result.warnings)


def test_a_versions_unscheduled_monitor_is_named_with_its_version():
    marker = (
        "      - accepted_values:\n"
        "          name: marker_only\n"
        "          arguments: {column_name: id, values: [1]}\n"
        "          config:\n"
        "            meta: {dex: {monitor: {vendor: elementary, field: f}}}\n"
    )
    versioned = VERSIONED_YML.replace(
        "    latest_version: 2\n    data_tests:\n",
        "    latest_version: 2\n    data_tests:\n" + marker,
    )
    report: dict = {}
    row = {
        "name": JOB.name,
        "cron": JOB.cron,
        "tz": JOB.tz,
        "select": cc.DERIVED_SELECT,
        "derived": True,
        "status": "added",
    }
    jp.report_jobs(
        object(),
        report,
        [row],
        {"models/m.yml": versioned},
        now=datetime(2027, 1, 10, tzinfo=UTC),
    )
    assert row["unscheduled"] == ["marker_only (m.v1)", "marker_only (m.v2)"]


# --- the cold review's cases ------------------------------------------------------


def test_a_job_the_plan_could_not_write_is_not_recorded_as_written(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    root = _repo(tmp_path)
    path = root / SCHEDULE
    flow = 'jobs: [{name: weekly, cron: "0 4 * * 0", tz: UTC, select: "tag:x"}]\n'
    path.write_text("version: 1\nentries: []\n" + flow, encoding="utf-8", newline="\n")
    first = plan(root, sql("stg_a", "select 3 as id\n"))
    assert first.data()["orchestration"]["jobs_written"] is False
    apply(root, first.plan_id)
    # The person rewrites the flow list as a block list: the job was never
    # written, so it is added, not read as removed by hand.
    block = (
        'jobs:\n  - name: weekly\n    cron: "0 4 * * 0"\n    tz: UTC\n'
        '    select: "tag:x"\n'
    )
    text = path.read_text(encoding="utf-8")
    path.write_text(text[: text.index("jobs:")] + block, encoding="utf-8", newline="\n")
    second = plan(root, sql("stg_a", "select 4 as id\n"))
    assert _jobs(second)[JOB.name]["status"] == "added"


COLUMN_TAGGED_YML = """\
version: 2
models:
  - name: stg_a
    columns:
      - name: id
        tags: [dex_scheduled]
        data_tests: [unique]
"""


def test_a_columns_tags_reach_its_tests_as_dbt_gives_them(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _priced(tmp_path)
    result = plan(root, yml(COLUMN_TAGGED_YML), sql("stg_a", "select 2 as id\n"))
    assert _jobs(result)[JOB.name]["tests"] == 1
    # The pair: the model's own tags do not reach its tests.
    model_tagged = COLUMN_TAGGED_YML.replace(
        "    columns:\n      - name: id\n        tags: [dex_scheduled]\n",
        "    config: {tags: [dex_scheduled]}\n    columns:\n      - name: id\n",
    )
    result = plan(root, yml(model_tagged), sql("stg_a", "select 3 as id\n"))
    assert _jobs(result)[JOB.name]["tests"] == 0


def test_a_projects_data_tests_tags_reach_its_tests():
    files = {
        "dbt_project.yml": (
            "name: t\ndata_tests:\n  t:\n    staging:\n      +tags: [dex_scheduled]\n"
        ),
        "models/staging/s.yml": "version: 2\nmodels:\n  - name: a\n    data_tests:\n"
        "      - not_null: {arguments: {column_name: id}}\n",
        "models/marts/m.yml": "version: 2\nmodels:\n  - name: b\n    data_tests:\n"
        "      - not_null: {arguments: {column_name: id}}\n",
    }
    held = jp.held_out_tests(files)
    assert [(t["model"], t["test"]) for t in held] == [("a", "not_null")]


def _fake_price(captured: list, estimate: float = 100.0):
    def fake(engine, report, **_):
        report["cost"] = {"paradigm": "bytes_scanned", "unit": "bytes", "prod": "p"}
        for row in report["tests"]:
            captured.append(list(row.reads))
            row["cost"] = {"status": "estimated", "estimate": estimate}
        return []

    return fake


def test_a_test_reading_another_relation_is_priced_over_both(monkeypatch):
    from exmergo_dex_core.transform import test_cost

    captured: list = []
    monkeypatch.setattr(test_cost, "price", _fake_price(captured))
    files = {
        "models/s.yml": "version: 2\nmodels:\n  - name: a\n    columns:\n"
        "      - name: b_id\n        data_tests:\n          - relationships:\n"
        "              arguments: {to: \"ref('b')\", field: id}\n"
        "              config: {tags: [dex_scheduled]}\n"
        "          - dex_parent_population:\n"
        "              arguments: {parent: some_other_text}\n"
        "              config: {tags: [dex_scheduled]}\n"
    }
    row: dict = {"name": JOB.name, "runs_per_day": 1}
    jp._price(object(), row, jp.held_out_tests(files))
    assert {"relation": "ref('b')"} in captured[0]
    by = {t["test"]: t["cost"] for t in row["price"]["by_test"]}
    # The pair: an argument that is no ref() leaves the test unknown, never
    # priced on its model alone.
    assert by["dex_parent_population"]["reason"] == jp.READS_UNREAD
    assert by["relationships"]["status"] == "estimated"
    assert row["price"]["per_run"]["complete"] is False


# --- a versioned model's tests (#1880) ------------------------------------------

#: A versioned model ``m``: a shared test, a column's test, and versions that
#: inherit or override the shared one.
VERSIONED_YML = """\
version: 2
models:
  - name: m
    latest_version: 2
    data_tests:
      - not_null:
          arguments: {column_name: id}
          config: {tags: [dex_scheduled]}
    columns:
      - name: id
        data_tests:
          - unique:
              config: {tags: [dex_scheduled]}
    versions:
      - v: 1
      - v: 2
"""

#: v2 states tests of its own, which replace the shared ones for it alone.
OWN = """\
      - v: 2
        data_tests:
          - accepted_values:
              arguments: {column_name: id, values: [1]}
              config: {tags: [dex_scheduled]}
"""

#: A version's own tests, none of them held out: the shared test is not its.
UNTAGGED = """\
        data_tests:
          - not_null:
              arguments: {column_name: other}
"""


def _rows(content: str) -> list[tuple[str, str]]:
    return sorted(
        (t["model"], t["test"])
        for t in jp.held_out_tests({"models/m.yml": content})
        if t["reached"]
    )


def test_a_versions_own_test_is_listed_under_the_versions_label():
    assert _rows(VERSIONED_YML.replace("      - v: 2\n", OWN)) == [
        ("m.v1", "not_null"),
        ("m.v1", "unique"),
        ("m.v2", "accepted_values"),
        ("m.v2", "unique"),
    ]
    # The pair: the same test on a model with no versions is the model's.
    plain = (
        "version: 2\nmodels:\n  - name: m\n    data_tests:\n"
        "      - accepted_values:\n"
        "          arguments: {column_name: id, values: [1]}\n"
        "          config: {tags: [dex_scheduled]}\n"
    )
    assert _rows(plain) == [("m", "accepted_values")]


def test_a_shared_test_is_listed_once_per_version_inheriting_it():
    # dbt attaches a shared test, and a column's, to each version.
    assert _rows(VERSIONED_YML) == [
        ("m.v1", "not_null"),
        ("m.v1", "unique"),
        ("m.v2", "not_null"),
        ("m.v2", "unique"),
    ]
    # The pair: a version that excludes the column has none of its tests.
    excluded = VERSIONED_YML.replace(
        "      - v: 2\n",
        "      - v: 2\n        columns:\n          - include: all\n"
        "            exclude: [id]\n",
    )
    assert _rows(excluded) == [
        ("m.v1", "not_null"),
        ("m.v1", "unique"),
        ("m.v2", "not_null"),
    ]


def test_a_shared_test_every_version_overrides_is_not_listed():
    both = VERSIONED_YML.replace("      - v: 1\n", "      - v: 1\n" + UNTAGGED).replace(
        "      - v: 2\n", "      - v: 2\n" + UNTAGGED
    )
    assert [t for t in _rows(both) if t[1] == "not_null"] == []
    # The pair: overridden by one version, it is the other's alone.
    one = VERSIONED_YML.replace("      - v: 2\n", "      - v: 2\n" + UNTAGGED)
    assert [t for t in _rows(one) if t[1] == "not_null"] == [("m.v1", "not_null")]


@pytest.mark.parametrize(
    ("shared_tagged", "expected"),
    [
        (False, [("m.v1", "not_null")]),
        (True, [("m.v1", "unique")]),
    ],
)
def test_a_versioned_column_keeps_each_columns_tags_with_its_tests(
    shared_tagged, expected
):
    shared_tags = "        tags: [dex_scheduled]\n" if shared_tagged else ""
    own_tags = "" if shared_tagged else "            tags: [dex_scheduled]\n"
    yml = (
        "version: 2\n"
        "models:\n"
        "  - name: m\n"
        "    columns:\n"
        "      - name: id\n"
        f"{shared_tags}"
        "        data_tests: [unique]\n"
        "    versions:\n"
        "      - v: 1\n"
        "        columns:\n"
        "          - name: id\n"
        f"{own_tags}"
        "            data_tests: [not_null]\n"
    )
    assert _rows(yml) == expected


def test_held_out_tests_skips_non_list_shared_column_tests():
    yml = (
        "version: 2\n"
        "models:\n"
        "  - name: m\n"
        "    columns:\n"
        "      - name: id\n"
        "        tags: [dex_scheduled]\n"
        "        tests: unique\n"
        "    versions:\n"
        "      - v: 1\n"
        "        columns:\n"
        "          - name: id\n"
        "            tags: [dex_scheduled]\n"
        "            tests: [not_null]\n"
    )
    assert _rows(yml) == [("m.v1", "not_null")]


def test_an_unversioned_models_rows_read_as_before():
    held = jp.held_out_tests({"models/schema.yml": SCHEDULED_YML})
    assert [(t["model"], t["test"], t["monitor"], t["reached"]) for t in held] == [
        ("stg_a", "not_null", False, True),
        ("stg_a", "accepted_values", True, True),
    ]


def test_a_versions_test_is_priced_over_its_own_version(monkeypatch):
    from exmergo_dex_core.transform import test_cost

    captured: list = []
    monkeypatch.setattr(test_cost, "price", _fake_price(captured))
    row: dict = {"name": JOB.name, "runs_per_day": 1}
    jp._price(object(), row, jp.held_out_tests({"models/m.yml": VERSIONED_YML}))
    # Each row reads its own version, never the bare name the latest answers.
    assert sorted(reads[0]["model"] for reads in captured) == [
        "m.v1",
        "m.v1",
        "m.v2",
        "m.v2",
    ]
    assert row["price"]["tests"] == 4
    assert {t["model"] for t in row["price"]["by_test"]} == {"m.v1", "m.v2"}


def _priced_versions(tmp_path: Path) -> Path:
    """:func:`_priced`, with the versioned model ``m`` beside ``stg_a``: its YAML
    and version files on disk, each version's production table, and its
    nodes in the manifest dbt last wrote."""

    root = _priced(tmp_path)
    models = root / "analytics" / "models"
    (models / "m.yml").write_text(VERSIONED_YML, encoding="utf-8")
    for v in (1, 2):
        (models / f"m_v{v}.sql").write_text("select 1 as id\n", encoding="utf-8")
    with duckdb.connect(str(root / "dev.duckdb")) as conn:
        for v in (1, 2):
            conn.execute(f"create table prod.m_v{v} as select 1 as id")
    path = root / "analytics" / "target" / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    for v in (1, 2):
        manifest["nodes"][f"model.t.m.v{v}"] = {
            "name": "m",
            "version": v,
            "latest_version": 2,
            "resource_type": "model",
            "package_name": "t",
            "database": "dev",
            "schema": "main",
            "alias": f"m_v{v}",
            "config": {"schema": None, "materialized": "table"},
            "relation_name": f'"dev"."main"."m_v{v}"',
            "depends_on": {"nodes": []},
        }
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return root


def test_a_versions_test_is_counted_and_priced_by_the_plan(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced_versions(tmp_path)
    result = plan(root, sql("m_v2", "select 2 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["tests"] == 4
    price = row["price"]
    assert price["per_run"]["complete"] is True, price["by_test"]
    by = {(t["model"], t["test"]): t["cost"] for t in price["by_test"]}
    assert by[("m.v1", "not_null")]["status"] == "estimated"
    assert by[("m.v2", "unique")]["status"] == "estimated"
    # The pair: an unversioned model's test in the same plan reads as today.
    result = plan(root, yml(SCHEDULED_YML), sql("m_v2", "select 3 as id\n"))
    row = _jobs(result)[JOB.name]
    assert row["tests"] == 6
    assert {t["model"] for t in row["price"]["by_test"]} == {"stg_a", "m.v1", "m.v2"}


# --- a placement the plan changes (#1880) ---------------------------------------

#: Each edit moves where a tested model builds, with its old relation still in
#: production's catalog.
MOVED = {
    "model_config": yml(
        VERSIONED_YML.replace(
            "    latest_version: 2\n",
            "    latest_version: 2\n    config: {alias: moved}\n",
        ),
        path="models/m.yml",
    ),
    "version_config": yml(
        VERSIONED_YML.replace(
            "      - v: 2\n", "      - v: 2\n        config: {alias: moved}\n"
        ),
        path="models/m.yml",
    ),
    "version_file": sql("m_v2", "{{ config(alias='moved') }}\nselect 1 as id\n"),
}


@pytest.mark.parametrize("moved", sorted(MOVED))
def test_a_placement_the_plan_changes_leaves_the_jobs_price_partial(
    tmp_path, monkeypatch, moved
):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced_versions(tmp_path)
    result = plan(root, MOVED[moved])
    price = _jobs(result)[JOB.name]["price"]
    assert price["per_run"]["complete"] is False
    assert price["per_day"]["complete"] is False
    by = {(t["model"], t["test"]): t["cost"] for t in price["by_test"]}
    assert by[("m.v2", "unique")]["reason"] == "placement_changed"
    # A version the plan leaves in place is priced from where it builds.
    assert by[("m.v1", "unique")]["status"] == (
        "unknown" if moved == "model_config" else "estimated"
    )
    # The pair: the same plan with no placement changed is complete.
    unmoved = (
        sql("m_v2", "select 2 as id\n")
        if moved == "version_file"
        else yml(
            VERSIONED_YML.replace(
                "    latest_version: 2\n", "    latest_version: 2\n    description: d\n"
            ),
            path="models/m.yml",
        )
    )
    price = _jobs(plan(root, unmoved))[JOB.name]["price"]
    assert price["per_run"]["complete"] is True, price["by_test"]


def test_an_unversioned_models_placement_change_leaves_the_jobs_price_partial(
    tmp_path, monkeypatch
):
    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced(tmp_path)
    moved = sql("stg_a", "{{ config(alias='stg_moved') }}\nselect 2 as id\n")
    price = _jobs(plan(root, yml(SCHEDULED_YML), moved))[JOB.name]["price"]
    assert price["per_run"]["complete"] is False
    assert {t["cost"].get("reason") for t in price["by_test"]} == {"placement_changed"}
    # The pair: the existing test_the_jobs_price_per_day_with_every_test_priced.
    price = _jobs(plan(root, yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n")))[
        JOB.name
    ]["price"]
    assert price["per_run"]["complete"] is True


def test_a_plan_writing_the_schedule_itself_prices_with_its_edits(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    pin_clock(monkeypatch)
    reach_read(monkeypatch)
    root = _priced(tmp_path)
    apply(
        root, plan(root, yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n")).plan_id
    )
    written = PlanEdit(
        path=f"{ORCH}/dex_schedule.yml",
        new_content=schedule_text(root) + "# reviewed\n",
        kind=EditKind.ORCHESTRATION_YML,
    )
    moved = sql("stg_a", "{{ config(alias='stg_moved') }}\nselect 2 as id\n")
    result = plan(root, written, moved)
    assert result.data()["orchestration"]["derived"] is False
    price = _jobs(result)[JOB.name]["price"]
    assert price["per_run"]["complete"] is False
    assert {t["cost"].get("reason") for t in price["by_test"]} == {"placement_changed"}
    # The pair: the same schedule written beside an edit that moves nothing.
    result = plan(root, written, sql("stg_a", "select 3 as id\n"))
    price = _jobs(result)[JOB.name]["price"]
    assert price["per_run"]["complete"] is True, price["by_test"]


def test_report_jobs_hands_the_plans_edits_to_the_price(monkeypatch):
    from exmergo_dex_core.transform import test_cost

    seen: list = []

    def fake(engine, report, **kwargs):
        seen.append(kwargs.get("edits"))
        return _fake_price([])(engine, report)

    monkeypatch.setattr(test_cost, "price", fake)
    edits = [object()]
    report: dict = {}
    row = {
        "name": JOB.name,
        "cron": JOB.cron,
        "tz": JOB.tz,
        "select": cc.DERIVED_SELECT,
        "derived": True,
        "status": "added",
    }
    jp.report_jobs(
        object(),
        report,
        [row],
        {"models/schema.yml": SCHEDULED_YML},
        now=datetime(2027, 1, 10, tzinfo=UTC),
        edits=edits,
    )
    # Priced once the load check has read the reach (#1887).
    assert seen == []
    jp.price_jobs(object(), report, jp.JobReach(jobs={}))
    assert seen == [edits]


def test_a_hand_edited_select_is_not_priced_as_the_derived_one(tmp_path, monkeypatch):
    pin_clock(monkeypatch)
    root = _priced(tmp_path)
    apply(
        root, plan(root, yml(SCHEDULED_YML), sql("stg_a", "select 2 as id\n")).plan_id
    )
    path = root / SCHEDULE
    path.write_text(
        path.read_text(encoding="utf-8").replace(
            "tag:dex_scheduled tag:dex_monitor", "tag:dex_scheduled"
        ),
        encoding="utf-8",
        newline="\n",
    )
    row = _jobs(plan(root, sql("stg_a", "select 3 as id\n")))[JOB.name]
    assert row["status"] == "hand_edit_stands"
    assert row["price"]["status"] == "not_priced"
    assert "tests" not in row


def test_a_weekly_jobs_average_day_is_a_seventh_of_its_busiest(monkeypatch):
    from exmergo_dex_core.transform import test_cost

    monkeypatch.setattr(test_cost, "price", _fake_price([]))
    now = datetime(2027, 1, 10, 12, 0, tzinfo=UTC)
    rows = [{**JOB.row(), "cron": "0 3 * * 1", "status": "added", "derived": True}]
    report: dict = {}
    files = {"models/s.yml": SCHEDULED_YML}
    jp.report_jobs(object(), report, rows, files, now=now)
    jp.price_jobs(object(), report, jp.JobReach(jobs={}))
    per_day = report["jobs"][0]["price"]["per_day"]
    assert per_day["runs"] == 1
    # One priced test (the monitor is unknown on a billed connector), one run
    # on its busiest day.
    assert per_day["estimate"] == 100.0
    assert per_day["average_runs"] == round(52 / 366, 4) or per_day[
        "average_runs"
    ] == round(53 / 366, 4)
    assert per_day["average"] == pytest.approx(100.0 * per_day["average_runs"])


@pytest.mark.parametrize("where", ["append", "replace"])
def test_a_crlf_file_with_no_final_newline_keeps_crlf_throughout(where):
    other = (
        'jobs:\r\n  - name: w\r\n    cron: "0 4 * * 0"\r\n    tz: UTC\r\n'
        '    select: "tag:x"'
    )
    content = HEAD.replace("\n", "\r\n") + other
    reference = None
    if where == "replace":
        content = content.replace("name: w", f"name: {JOB.name}")
        reference = _reference_of(content)
    text, _, _, unwritten = jp.splice_jobs(content, JOB, reference, record=True)
    assert unwritten is None
    assert text.endswith("\r\n")
    assert "\n" not in text.replace("\r\n", "") and "\r" not in text.replace("\r\n", "")
    assert JOB.name in {j.name for j in load_schedule(text).jobs}


def test_a_comment_on_the_jobs_line_is_kept():
    text, _, _, _ = jp.splice_jobs(
        HEAD + "jobs: []  # none yet\n", JOB, None, record=False
    )
    assert "jobs:  # none yet\n" in text
    assert load_schedule(text).jobs[0].name == JOB.name


def test_a_job_quoted_otherwise_with_the_same_values_is_unchanged():
    content = HEAD + (
        "jobs:\n  - name: dex_scheduled_checks\n    tz: 'UTC'\n    cron: '0 3 * * *'\n"
        "    select: 'tag:dex_scheduled tag:dex_monitor'\n"
    )
    text, rows, divergences, _ = jp.splice_jobs(content, JOB, None, record=False)
    assert rows[0]["status"] == "unchanged" and divergences == []
    assert text == content
