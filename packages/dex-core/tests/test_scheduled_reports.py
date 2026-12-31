"""Every job of every scheduled workflow is one the failure report waits on.

A job missing from its `needs` can fail for weeks without anyone being told,
which is what the report is for (#2123).
"""

from __future__ import annotations

from pathlib import Path

import yaml

WORKFLOWS = Path(__file__).resolve().parents[3] / ".github" / "workflows"
REPORT = "./.github/workflows/report-scheduled-result.yml"


def test_the_report_waits_on_every_job_of_every_scheduled_workflow() -> None:
    missing = {}
    for path in sorted(WORKFLOWS.glob("*.yml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        # YAML 1.1 reads a bare `on:` key as True.
        if "schedule" not in (workflow.get(True) or {}):
            continue
        jobs = workflow["jobs"]
        reports = {name for name, job in jobs.items() if job.get("uses") == REPORT}
        seen = {need for name in reports for need in jobs[name]["needs"]}
        if unseen := jobs.keys() - reports - seen:
            missing[path.name] = sorted(unseen)
    assert missing == {}
