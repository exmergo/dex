"""The integration workflow's split jobs cover their suites, and the checker works.

integration.yml runs its slow jobs as matrices of groups
(tests/integration_groups.py), the integration counterpart of the unit suite's
split (test_ci_groups.py), and the one way a test there could stop running
without anything failing. Held here, hermetically:

- The cut: each split job's suite is collected exactly as the job collects it,
  every prefix names a collected test, every group selects at least one, and
  the groups partition the suite.
- The wiring: every group of a job runs that job's one suite with
  ``--integration-group``, the matrices come from integration_groups.py, every
  group uploads a report, and a gate that waits for every split job verifies
  them with scripts/check_test_groups.py.
- The proof: the checker's verdicts on complete, overlapping, orphaned,
  unreported, skipped and collect-only reports, and the pytest option writing
  the report it reads.
"""

from __future__ import annotations

import json
import os
import runpy
import subprocess
import sys
from pathlib import Path

import integration_groups
import pytest
import yaml

PACKAGE = Path(__file__).resolve().parents[1]
ROOT = PACKAGE.parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "integration.yml"
CHECKER = ROOT / "scripts" / "check_test_groups.py"

#: What each split job runs pytest over; every group of the job runs exactly
#: this, so every group collects the same whole.
SUITES: dict[str, str] = {
    "elementary_duckdb": "tests/transform/test_elementary_fixture.py",
    "elementary_postgres": "tests/integration/test_postgres_elementary.py -m postgres",
    "bigquery": "tests/integration -m bigquery",
    "snowflake": "tests/integration -m snowflake",
    "databricks": "tests/integration -m databricks",
    "redshift": "tests/integration -m redshift",
}


def _collect(suite: str, *extra: str) -> list[str]:
    result = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [
            sys.executable,
            "-m",
            "pytest",
            *suite.split(),
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
            *extra,
        ],
        cwd=PACKAGE,
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "DEX_TEST_ELEMENTARY": ""},
    )
    assert result.returncode == 0, result.stdout[-2000:] + result.stderr[-2000:]
    return [line for line in result.stdout.splitlines() if "::" in line]


# --- the cut --------------------------------------------------------------------


def test_every_split_job_has_a_suite_and_a_catch_all():
    assert set(SUITES) == set(integration_groups.JOBS)
    for job, cut in integration_groups.JOBS.items():
        assert cut.get(integration_groups.CATCH_ALL) == (), job


@pytest.mark.parametrize("job", sorted(SUITES))
def test_the_groups_partition_the_suite_and_every_prefix_names_a_test(job: str):
    collected = _collect(SUITES[job])
    assert collected, f"{job} collects nothing"
    by_group: dict[str, list[str]] = {}
    for nodeid in collected:
        by_group.setdefault(integration_groups.group_of(job, nodeid), []).append(nodeid)
    empty = set(integration_groups.JOBS[job]) - set(by_group)
    assert not empty, f"{job}: groups {sorted(empty)} select no test"
    for group, prefixes in integration_groups.JOBS[job].items():
        for prefix in prefixes:
            assert any(integration_groups.matches(n, prefix) for n in collected), (
                f"{job}/{group}: {prefix!r} names no collected test"
            )
    owner: dict[str, str] = {}
    for group, prefixes in integration_groups.JOBS[job].items():
        for prefix in prefixes:
            assert prefix not in owner, (
                f"{prefix!r} in {owner.get(prefix)!r} and {group!r}"
            )
            owner[prefix] = group


def test_the_longest_prefix_decides_and_a_new_test_lands_in_the_catch_all():
    parity = (
        "tests/integration/test_redshift_transform.py::"
        "test_generated_tests_agree_with_maintain_verify_live"
    )
    assert integration_groups.group_of("redshift", parity) == "parity"
    assert integration_groups.group_of("redshift", f"{parity}_too") == "transform"
    assert (
        integration_groups.group_of(
            "redshift", "tests/integration/test_redshift_transform.py::test_new"
        )
        == "transform"
    )
    assert (
        integration_groups.group_of(
            "redshift", "tests/integration/test_redshift_brand_new.py::test_x"
        )
        == integration_groups.CATCH_ALL
    )


def test_the_option_selects_one_group_and_writes_its_report(tmp_path: Path):
    report = tmp_path / "report.json"
    selected = _collect(
        SUITES["redshift"],
        "--integration-group",
        "redshift/parity",
        "--integration-group-report",
        str(report),
    )
    written = json.loads(report.read_text(encoding="utf-8"))
    assert (written["job"], written["group"]) == ("redshift", "parity")
    assert written["selected"] == selected
    assert len(selected) == 1 and selected[0].endswith(
        "test_generated_tests_agree_with_maintain_verify_live"
    )
    assert set(selected) < set(written["collected"])
    # A collect-only pass ran nothing, so it claims nothing about what ran.
    assert "ran" not in written


# --- the wiring -----------------------------------------------------------------


@pytest.fixture(scope="module")
def jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def _needs(job: dict) -> list[str]:
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else needs


def test_the_matrices_come_from_integration_groups(jobs: dict):
    producer = jobs["groups"]
    assert "check_test_groups.py matrix --suite integration" in json.dumps(
        producer["steps"]
    )
    assert set(producer["outputs"]) == set(integration_groups.JOBS)
    for job in integration_groups.JOBS:
        assert "groups" in _needs(jobs[job]), job
        assert jobs[job]["strategy"]["matrix"]["group"] == (
            f"${{{{ fromJSON(needs.groups.outputs.{job}) }}}}"
        )
        assert jobs[job]["strategy"]["fail-fast"] is False


@pytest.mark.parametrize("job", sorted(SUITES))
def test_every_group_runs_the_job_s_one_suite_and_uploads_its_report(
    jobs: dict, job: str
):
    steps = jobs[job]["steps"]
    runners = [
        str(step["run"])
        for step in steps
        if f"--integration-group {job}/" in str(step.get("run", "")).replace('"', "")
    ]
    assert runners, f"{job} runs no group"
    for run in runners:
        assert f"pytest {SUITES[job]} " in " ".join(run.replace("\\\n", " ").split())
    reported = [run for run in runners if "--integration-group-report" in run]
    assert reported, f"{job} writes no group report"
    uploads = [
        step
        for step in steps
        if "upload-artifact" in str(step.get("uses", ""))
        and f"integration-group-{job}-" in str(step["with"]["name"])
    ]
    assert len(uploads) == 1


def test_a_gate_waits_for_every_split_job_and_verifies_their_reports(jobs: dict):
    gate = jobs["integration-groups"]
    assert gate["if"] == "always()"
    assert set(_needs(gate)) == {"groups", *integration_groups.JOBS}
    steps = json.dumps(gate["steps"])
    assert "check_test_groups.py verify" in steps
    assert "--suite integration" in steps
    verify = next(s for s in gate["steps"] if "verify" in str(s.get("run", "")))
    assert verify["env"]["NEEDS"] == "${{ toJSON(needs) }}"
    failed = next(s for s in gate["steps"] if s.get("name") == "Every group passed")
    assert "failure" in failed["if"] and "cancelled" in failed["if"]


# --- the proof ------------------------------------------------------------------

SUITE = ["tests/a.py::t1", "tests/a.py::t2", "tests/b.py::t1"]


@pytest.fixture
def verify(monkeypatch):
    module = runpy.run_path(str(CHECKER))
    real = module["_module"]

    def fake(suite: str) -> dict:
        if suite != "integration":
            return real(suite)
        return {"JOBS": {"live": {"one": (), "two": ()}, "local": {"only": ()}}}

    monkeypatch.setitem(module["verify"].__globals__, "_module", fake)
    return module["verify"]


def _report(tmp_path: Path, job: str, group: str, selected: list[str], **extra):
    report = {
        "job": job,
        "group": group,
        "python": "3.14",
        "collected": SUITE,
        "selected": selected,
        **extra,
    }
    name = f"{job}-{group}-{len(list(tmp_path.iterdir()))}.json"
    (tmp_path / name).write_text(json.dumps(report), encoding="utf-8")


def _complete(tmp_path: Path) -> None:
    # The live job reports from a collect-only pass, so it carries no `ran`.
    _report(tmp_path, "live", "one", SUITE[:2])
    _report(tmp_path, "live", "two", SUITE[2:])
    _report(tmp_path, "local", "only", SUITE, ran=SUITE)


def _needs_env(monkeypatch, **results: str) -> None:
    monkeypatch.setenv(
        "NEEDS", json.dumps({job: {"result": r} for job, r in results.items()})
    )


def test_complete_reports_pass(tmp_path, verify, monkeypatch):
    _complete(tmp_path)
    _needs_env(monkeypatch, groups="success", live="success", local="success")
    assert verify(tmp_path, "integration") == []


def test_an_orphan_and_an_overlap_fail(tmp_path, verify, monkeypatch):
    _report(tmp_path, "live", "one", SUITE[:1])
    _report(tmp_path, "live", "two", SUITE[:1])
    _report(tmp_path, "local", "only", SUITE, ran=SUITE)
    _needs_env(monkeypatch, live="success", local="success")
    problems = verify(tmp_path, "integration")
    assert any("in both" in p for p in problems)
    assert any("in no group" in p for p in problems)


def test_a_test_selected_and_not_run_fails(tmp_path, verify, monkeypatch):
    _report(tmp_path, "live", "one", SUITE[:2])
    _report(tmp_path, "live", "two", SUITE[2:])
    _report(tmp_path, "local", "only", SUITE, ran=SUITE[:1])
    _needs_env(monkeypatch, live="success", local="success")
    assert any("did not run" in p for p in verify(tmp_path, "integration"))


def test_a_job_that_succeeded_without_reporting_fails(tmp_path, verify, monkeypatch):
    _report(tmp_path, "local", "only", SUITE, ran=SUITE)
    _needs_env(monkeypatch, live="success", local="success")
    assert any(
        "'live' (success) reported nothing" in p
        for p in verify(tmp_path, "integration")
    )


def test_a_job_a_fork_skipped_owes_no_report(tmp_path, verify, monkeypatch):
    _report(tmp_path, "local", "only", SUITE, ran=SUITE)
    _needs_env(monkeypatch, live="skipped", local="success")
    assert verify(tmp_path, "integration") == []


def test_a_missing_group_and_an_unsplit_job_fail(tmp_path, verify, monkeypatch):
    _report(tmp_path, "live", "one", SUITE)
    _report(tmp_path, "local", "only", SUITE, ran=SUITE)
    _report(tmp_path, "stray", "x", SUITE, ran=SUITE)
    _needs_env(monkeypatch, live="success", local="success")
    problems = verify(tmp_path, "integration")
    assert any("'two' reported 0 times" in p for p in problems)
    assert any("'stray'" in p for p in problems)


def test_a_gate_that_does_not_wait_for_a_split_job_fails(tmp_path, verify, monkeypatch):
    _complete(tmp_path)
    _needs_env(monkeypatch, live="success")
    assert any(
        "does not wait for the split job 'local'" in p
        for p in verify(tmp_path, "integration")
    )


def test_the_matrix_prints_one_output_per_split_job():
    result = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [sys.executable, str(CHECKER), "matrix", "--suite", "integration"],
        capture_output=True,
        text=True,
        check=True,
    )
    outputs = dict(line.split("=", 1) for line in result.stdout.splitlines())
    assert set(outputs) == set(integration_groups.JOBS)
    for job, groups in outputs.items():
        assert json.loads(groups) == integration_groups.groups(job)
