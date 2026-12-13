"""Where CI runs the orchestration fixture (#1719).

The fixture's tests (``tests/orchestration/``) skip themselves without
``DEX_TEST_ORCHESTRATION``. They run in ci.yml, with the rest of the suite, on
every pull request and every Python: the variable is set on the test step,
``[all]`` brings Dagster, and ``tests/ci_groups.py`` cuts them into their own
groups so no job passes the five-minute budget. A separate workflow ran them
before, path-filtered, which is why the release workflow had to run them again;
both are gone. Each guarantee is a pair: the arrangement that breaks it, which
the check must catch, and the one that holds it.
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


def test_no_workflow_runs_the_fixture_apart_or_gates_a_release_on_it():
    assert not (WORKFLOWS / "orchestration.yml").exists()
    for path in WORKFLOWS.glob("*.yml"):
        assert "orchestration.yml" not in path.read_text(encoding="utf-8"), path
    needs = _workflow(RELEASE)["jobs"]["publish"]["needs"]
    assert "orchestration" not in ([needs] if isinstance(needs, str) else needs)
