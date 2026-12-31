"""A new push to a pull request cancels the runs it supersedes, promptly.

The four workflows are ci.yml, lint.yml, changelog.yml and release-prep.yml.

A cancelled run still starts any job whose condition is `always()`, and the run
that replaces it waits until that job has found a runner and finished. On #2000
that took five minutes (#2005).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[3] / ".github" / "workflows"

pull_request_workflows = pytest.mark.parametrize(
    "workflow", ["ci.yml", "lint.yml", "changelog.yml", "release-prep.yml"]
)


def _load(workflow: str) -> dict:
    return yaml.safe_load((WORKFLOWS / workflow).read_text(encoding="utf-8"))


@pull_request_workflows
def test_a_new_push_cancels_only_its_own_pull_requests_run(workflow):
    assert _load(workflow)["concurrency"] == {
        "group": "${{ github.workflow }}-"
        "${{ github.event.pull_request.number || github.ref }}",
        "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
    }


@pull_request_workflows
def test_no_job_condition_is_always(workflow):
    conditions = {
        name: str(job.get("if", "")) for name, job in _load(workflow)["jobs"].items()
    }
    assert {name: c for name, c in conditions.items() if "always()" in c} == {}
