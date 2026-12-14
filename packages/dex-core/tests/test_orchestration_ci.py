"""Where CI runs the orchestration fixture, and what makes it run (#1719).

The fixture's gated tests skip without ``DEX_TEST_ORCHESTRATION``, and its job
runs on a pull request only when the change touches what the fixture exercises,
so the ways it could stop proving anything are all silent. They are held here,
hermetically, against the workflows:

- orchestration.yml's path filter takes a pull request that touches only
  ``transform/classify.py``, or any other module it names, and not one that
  touches only an unrelated module;
- the job sets the variable on its test step, checks that step's JUnit report
  for skips, and reads no secret, has no environment and only reads contents;
- neither the job nor its test step carries a key that lets a failure pass
  (``continue-on-error``, ``if``, a ``shell`` or folder of its own);
- release.yml calls the same workflow unconditionally, and publishing needs it
  with the default success gate.
"""

from __future__ import annotations

import re
from functools import cache
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
WORKFLOWS = ROOT / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "orchestration.yml"
RELEASE = WORKFLOWS / "release.yml"
SRC = "packages/dex-core/src/exmergo_dex_core"


@cache
def _workflow(path: Path) -> dict:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    # YAML 1.1 reads the bare key `on` as True.
    if True in document:
        document["on"] = document.pop(True)
    return document


def _glob(pattern: str) -> re.Pattern[str]:
    """A GitHub Actions path filter as a regex: ``**`` crosses folders, ``*``
    and ``?`` do not."""

    out = ""
    i = 0
    while i < len(pattern):
        if pattern.startswith("**", i):
            out += ".*"
            i += 2
        elif pattern[i] == "*":
            out += "[^/]*"
            i += 1
        elif pattern[i] == "?":
            out += "[^/]"
            i += 1
        else:
            out += re.escape(pattern[i])
            i += 1
    return re.compile(out + r"\Z")


def runs_on(changed: list[str]) -> bool:
    """Whether a pull request changing only ``changed`` runs the job."""

    patterns = _workflow(WORKFLOW)["on"]["pull_request"]["paths"]
    assert not any(p.startswith("!") for p in patterns), "the filter negates no path"
    matchers = [_glob(p) for p in patterns]
    return any(m.match(path) for m in matchers for path in changed)


# --- the path filter: pairs ---------------------------------------------------------


def test_the_glob_reads_paths_as_github_does():
    assert _glob("a/**").match("a/b/c.py")
    assert _glob("a/*.py").match("a/b.py")
    assert not _glob("a/*.py").match("a/b/c.py")
    assert not _glob("a/b.py").match("a/b.pyc")


def test_only_classify_runs_the_job_and_only_an_unrelated_module_does_not():
    assert runs_on([f"{SRC}/transform/classify.py"])
    assert not runs_on([f"{SRC}/explore/profile.py"])
    assert not runs_on([f"{SRC}/transform/plan.py"])


@pytest.mark.parametrize(
    "changed",
    [
        f"{SRC}/dagster/__init__.py",
        f"{SRC}/dagster/component.py",
        f"{SRC}/dagster_dependency.py",
        f"{SRC}/orchestration_schedule.py",
        f"{SRC}/orchestration_templates.py",
        f"{SRC}/transform/orchestration_edits.py",
        f"{SRC}/orchestration_derivation.py",
        f"{SRC}/transform/orchestration_schedule_plan.py",
        f"{SRC}/transform/orchestration_load_check.py",
        f"{SRC}/transform/orchestration_schedule_view.py",
        f"{SRC}/transform/probe_cost.py",
        f"{SRC}/orchestration_probe.py",
        f"{SRC}/orchestration_observe.py",
        f"{SRC}/dagster/observation.py",
        "packages/dex-core/tests/orchestration/test_observation_sensor.py",
        f"{SRC}/check_cadence.py",
        f"{SRC}/dbt_tests.py",
        f"{SRC}/generated_tests.py",
        f"{SRC}/transform/orchestration_jobs_plan.py",
        f"{SRC}/transform/test_cost.py",
        f"{SRC}/transform/orchestration_eject.py",
        "packages/dex-core/tests/orchestration/test_scheduled_checks.py",
        f"{SRC}/transform/orchestration_build.py",
        f"{SRC}/dagster/dev_build.py",
        "packages/dex-core/tests/orchestration/test_build_through_dagster.py",
        f"{SRC}/graph_check.py",
        "packages/dex-core/tests/orchestration/test_derived_schedule.py",
        "packages/dex-core/tests/orchestration/test_plan_load_check.py",
        "packages/dex-core/tests/test_orchestration_templates.py",
        f"{SRC}/transform/orchestration_init.py",
        "packages/dex-core/tests/orchestration/test_init_scaffold.py",
        "packages/dex-core/tests/orchestration/test_orchestration_edits.py",
        f"{SRC}/cron.py",
        f"{SRC}/semantic_declarations.py",
        f"{SRC}/envelope.py",
        f"{SRC}/node_ids.py",
        f"{SRC}/project_definitions.py",
        f"{SRC}/model_versions.py",
        f"{SRC}/errors.py",
        f"{SRC}/demo/project.py",
        f"{SRC}/demo/orchestration.py",
        f"{SRC}/demo/commands.py",
        "packages/dex-core/tests/orchestration/test_demo_orchestration.py",
        f"{SRC}/config.py",
        f"{SRC}/maintain/dagster_runs.py",
        f"{SRC}/maintain/dagster_incidents.py",
        f"{SRC}/readings.py",
        f"{SRC}/maintain/diagnose.py",
        f"{SRC}/maintain/diagnose_kinds.py",
        f"{SRC}/maintain/diagnosis_codes.py",
        f"{SRC}/maintain/incident_sources.py",
        f"{SRC}/values_free.py",
        f"{SRC}/schemas/dagster-diagnosis.v1.json",
        f"{SRC}/schemas/dagster-observation.v1.json",
        f"{SRC}/dagster/reader.py",
        f"{SRC}/dagster/sensor.py",
        "packages/dex-core/tests/orchestration/test_diagnosis_sensor.py",
        "packages/dex-core/tests/orchestration/fixture.py",
        "packages/dex-core/tests/orchestration/test_fixture.py",
        "packages/dex-core/tests/test_orchestration_ci.py",
        "packages/dex-core/pyproject.toml",
        "packages/dex-core/uv.lock",
        "scripts/check_no_skips.py",
        ".github/workflows/orchestration.yml",
    ],
)
def test_each_path_the_fixture_exercises_runs_the_job(changed):
    assert runs_on([changed])


@pytest.mark.parametrize(
    "changed",
    [
        f"{SRC}/maintain/verify.py",
        f"{SRC}/adapters/bigquery.py",
        "packages/dex-core/tests/transform/test_plan.py",
        "references/orchestration.md",
        "README.md",
    ],
)
def test_an_unrelated_change_does_not_run_the_job(changed):
    assert not runs_on([changed])


def test_every_path_in_the_filter_names_something_that_exists():
    # A filter path that names nothing never runs the job, which reads as green.
    for pattern in _workflow(WORKFLOW)["on"]["pull_request"]["paths"]:
        base = pattern.split("*", 1)[0].rstrip("/")
        assert (ROOT / base).exists(), pattern


# --- the job -------------------------------------------------------------------------


def _job() -> dict:
    (job,) = _workflow(WORKFLOW)["jobs"].values()
    return job


#: Keys that let a failing or skipped step, or job, pass: a gate holds none.
_STEP_BYPASSES = ("continue-on-error", "if", "shell", "working-directory")


def test_the_gate_job_and_its_steps_carry_nothing_that_lets_a_failure_pass():
    job = _job()
    assert "continue-on-error" not in job
    assert "if" not in job
    for step in job["steps"]:
        if "pytest" in step.get("run", "") or "uv sync" in step.get("run", ""):
            assert not [k for k in _STEP_BYPASSES if k in step], step["name"]


def test_the_job_is_keyless():
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "secrets." not in text
    assert _workflow(WORKFLOW)["permissions"] == {"contents": "read"}
    job = _job()
    assert "environment" not in job
    assert "permissions" not in job
    assert "env" not in job


def test_the_job_sets_the_variable_on_its_test_step_and_fails_any_skip():
    (step,) = [s for s in _job()["steps"] if "pytest" in s.get("run", "")]
    assert step["env"] == {"DEX_TEST_ORCHESTRATION": "1"}
    run = step["run"]
    assert "tests/orchestration" in run
    # The shared defs.yaml rule's own tests: the filter takes a change to
    # them, so the job runs them.
    assert "tests/test_orchestration_templates.py" in run
    junit = re.search(r'--junitxml "([^"]+)"', run).group(1)
    assert f'check_no_skips.py "{junit}"' in run


def test_the_job_installs_the_dagster_and_duckdb_extras_from_the_lock():
    (sync,) = [s for s in _job()["steps"] if "uv sync" in s.get("run", "")]
    for flag in ("--locked", "--extra duckdb", "--extra dagster"):
        assert flag in sync["run"]


# --- the release ----------------------------------------------------------------------


def test_the_release_runs_the_fixture_unconditionally_before_publishing():
    release = _workflow(RELEASE)
    assert "workflow_call" in _workflow(WORKFLOW)["on"]
    (calls,) = [
        name
        for name, job in release["jobs"].items()
        if job.get("uses") == "./.github/workflows/orchestration.yml"
    ]
    assert "if" not in release["jobs"][calls]
    assert "continue-on-error" not in release["jobs"][calls]
    publish = release["jobs"]["publish"]
    assert calls in publish["needs"]
    # A status function in publish's own `if` replaces the default success()
    # gate, so publish would run after the fixture failed.
    assert not re.search(
        r"always\(\)|cancelled\(\)|failure\(\)", str(publish.get("if", ""))
    )
