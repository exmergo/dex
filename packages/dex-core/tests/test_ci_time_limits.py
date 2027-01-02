"""Every job in four pull-request workflows has a limit of at most 30 minutes.

The four are ci.yml, lint.yml, changelog.yml and release-prep.yml.

Without `timeout-minutes` a job gets GitHub's default of 360 minutes. A check the
merge queue requires, or one that feeds it, would then hold its queue entry until
the queue gives up after 180 minutes, with every entry behind it waiting (#2126).
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[3] / ".github" / "workflows"


@pytest.mark.parametrize(
    "workflow", ["ci.yml", "lint.yml", "changelog.yml", "release-prep.yml"]
)
def test_every_job_states_a_time_limit(workflow):
    text = (WORKFLOWS / workflow).read_text(encoding="utf-8")
    limits = {
        name: job.get("timeout-minutes", 360)
        for name, job in yaml.safe_load(text)["jobs"].items()
    }
    # 25 is the highest limit any of these jobs has (ci.yml's test groups).
    assert {name: n for name, n in limits.items() if not 1 <= n <= 30} == {}
