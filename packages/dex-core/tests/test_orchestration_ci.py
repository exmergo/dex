"""Where CI runs the orchestration fixture (#1719).

CI collects the same fixture on every PR. Only the hostile-channel group
can skip execution for unrelated paths. On a tag the channel checks block
publishing independently of any diff.
"""

from __future__ import annotations

import runpy
import tomllib
from functools import cache
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]
PACKAGE = ROOT / "packages" / "dex-core"
WORKFLOWS = ROOT / ".github" / "workflows"
CI = WORKFLOWS / "ci.yml"
RELEASE = WORKFLOWS / "release.yml"
VARIABLE = "DEX_TEST_ORCHESTRATION"


def _load(path: Path) -> dict:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    # YAML 1.1 reads the bare key `on` as True.
    if True in document:
        document["on"] = document.pop(True)
    return document


@cache
def _workflow(path: Path) -> dict:
    return _load(path)


def _test_step(workflow: dict) -> dict:
    (step,) = [
        s
        for s in workflow["jobs"]["test-orchestration"]["steps"]
        if "--ci-group " in s.get("run", "")
    ]
    return step


def _sets_the_variable(workflow: dict) -> bool:
    return _test_step(workflow).get("env", {}).get(VARIABLE) == "1"


def test_ci_sets_the_variable_on_the_grouped_test_step():
    assert _sets_the_variable(_workflow(CI))
    # The break case: the same workflow without it runs the fixture nowhere.
    stripped = _load(CI)
    _test_step(stripped).pop("env")
    assert not _sets_the_variable(stripped)


def test_ci_runs_on_every_pull_request_with_dagster_installed():
    workflow = _workflow(CI)
    trigger = workflow["on"]["pull_request"]
    assert "paths" not in trigger
    assert "paths-ignore" not in trigger
    (sync,) = [
        s
        for s in workflow["jobs"]["test-orchestration"]["steps"]
        if "uv sync" in s.get("run", "")
    ]
    assert "--extra all" in sync["run"]
    project = tomllib.loads((PACKAGE / "pyproject.toml").read_text(encoding="utf-8"))
    (everything,) = project["project"]["optional-dependencies"]["all"]
    assert "dagster" in everything.split("[", 1)[1].rstrip("]").split(",")


@cache
def _groups() -> dict:
    return runpy.run_path(str(PACKAGE / "tests" / "ci_groups.py"))


def _fixture_files() -> list[str]:
    folder = PACKAGE / "tests" / "orchestration"
    return sorted(
        f"tests/orchestration/{path.name}" for path in folder.glob("test_*.py")
    )


@pytest.mark.parametrize("path", _fixture_files())
def test_every_fixture_file_runs_in_an_orchestration_group(path):
    group = _groups()["group_of"](path)
    assert group.startswith("orchestration"), (path, group)
    # And so in the ci.yml job that sets the variable.
    assert _groups()["part_of"](group) == "orchestration"


def test_the_fixtures_job_takes_the_orchestration_part():
    job = _workflow(CI)["jobs"]["test-orchestration"]
    assert "outputs.orchestration" in job["strategy"]["matrix"]["group"]


def test_a_fixture_file_nobody_placed_still_lands_in_the_fixtures_own_group():
    group_of = _groups()["group_of"]
    assert group_of("tests/orchestration/test_brand_new.py") == "orchestration"
    # Outside the folder, the suite's own catch-all, as before.
    assert group_of("tests/test_brand_new.py") == _groups()["CATCH_ALL"]


def test_hostile_channel_selection():
    ci = _workflow(CI)
    producer = ci["jobs"]["test-groups"]
    step = next(s for s in producer["steps"] if s.get("id") == "channels")
    assert "scripts/orchestration_channels.py" in step["run"]
    assert "--no-renames -z HEAD^1 HEAD" in step["run"]
    assert "steps.channels.outputs.run" in producer["outputs"]["channels"]
    assert (
        "needs.test-groups.outputs.channels"
        in _test_step(ci)["env"]["DEX_TEST_CHANNELS"]
    )
    relevant = runpy.run_path(str(ROOT / "scripts/orchestration_channels.py"))[
        "relevant"
    ]
    for path in [
        "dagster/reader.py",
        "dagster/sensor.py",
        "dagster/verify_checks.py",
        "dagster/observation.py",
        "maintain/dagster_runs.py",
        "maintain/verify_codes.py",
        "ossie/loader.py",
        "transform/classify.py",
        "orchestration_schedule.py",
        "results.py",
    ]:
        assert relevant("packages/dex-core/src/exmergo_dex_core/" + path)
    assert all(relevant("packages/dex-core/" + path) for path in _fixture_files())
    assert not relevant("packages/dex-core/src/exmergo_dex_core/mirror/example.py")
    assert not relevant("README.md")


def test_tag_always_runs_the_channel_checks_before_publish():
    jobs = _workflow(RELEASE)["jobs"]
    assert set(jobs["publish"]["needs"]) >= {
        "verify-coupling",
        "orchestration-channels",
    }
    job = jobs["orchestration-channels"]
    assert "if" not in job and "continue-on-error" not in job
    (step,) = [s for s in job["steps"] if "pytest" in s.get("run", "")]
    assert "if" not in step and "continue-on-error" not in step
    assert step["env"][VARIABLE] == step["env"]["DEX_TEST_CHANNELS"] == "1"
    for name in [
        "test_hostile_channels.py",
        "test_a_reader_that_takes_event_messages_turns_the_canary_red",
        "test_no_observation_carries_a_value_from_the_table",
    ]:
        assert name in step["run"]
