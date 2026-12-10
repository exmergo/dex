"""Hostile inputs to the ``orchestration_yml`` edit kind (#1721).

Each case is a pair: one built to break the guarantee, which must fail (be
refused, or classify as anything but ``declarative``), and one built to hold it,
which must pass. Kept apart from ``test_orchestration_yml.py`` so the two files
each stay a short run, and so the channels read in one place: the edit's path,
the edit's YAML content, and stale-file protection with portability.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.transform.classify import ArtifactClass, classify_content
from exmergo_dex_core.transform.orchestration_edits import (
    OrchestrationSurface,
    admit_orchestration_edit,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

ORCH = "orchestration"
DEFS = f"{ORCH}/src/x/defs/y/defs.yaml"
SCHEDULE = f"{ORCH}/dex_schedule.yml"
DEX = "exmergo_dex_core.dagster.DexDbtProjectComponent"
DBT = "dagster_dbt.DbtProjectComponent"

DEX_DEFS = f"""\
type: {DEX}
attributes:
  project: "{{{{ context.project_root }}}}/../analytics"
  target: "{{{{ env.DBT_TARGET }}}}"
"""

SCHEDULE_TEXT = """\
version: 1
entries:
  - model: stg_customers
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
"""


def _config(repo: Path) -> None:
    document = {
        "connector": "duckdb",
        "duckdb": {"path": "dev.duckdb"},
        "dbt_project_dir": "analytics",
        "orchestration": {"vendor": "dagster", "path": ORCH},
    }
    (repo / ".dex").mkdir(exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )


@pytest.fixture
def repo(dbt_project_dir: Path) -> Path:
    root = dbt_project_dir.parent
    _config(root)
    (root / ORCH).mkdir()
    return root


@pytest.fixture
def surface(tmp_path: Path) -> OrchestrationSurface:
    """A surface with no dbt project and no engine: the path and content rules
    alone, read the way the planner and both apply routes read them."""

    (tmp_path / ORCH / "src" / "x" / "defs" / "y").mkdir(parents=True)
    return OrchestrationSurface(repo_root=tmp_path, path=ORCH)


def _edit(path: str, content: str | None, op: EditOp = EditOp.UPSERT) -> PlanEdit:
    return PlanEdit(
        path=path, new_content=content, op=op, kind=EditKind.ORCHESTRATION_YML
    )


def _plan(root: Path, *edits: PlanEdit, declarations: list | None = None):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan(
            "orchestration", edits=list(edits), declarations=declarations
        )


def _apply(root: Path, plan_id: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.apply(plan_id)


def _class(content: str) -> ArtifactClass:
    return classify_content(content, path=DEFS).artifact_class


# --- the open review thread: orchestration edits never reach dbt's declarations ----


#: A schedule whose YAML holds a key the dbt project's own YAML readers read as a
#: list of model entries. The schedule reader refuses it at load; the plan
#: admits it as a mapping, and no dbt reader may read it at all.
DBT_SHAPED_SCHEDULE = "version: 1\nmodels: 5\nentries: []\n"


def test_a_schedule_holding_a_models_key_plans_beside_a_dbt_project(repo):
    planned = _plan(repo, _edit(SCHEDULE, DBT_SHAPED_SCHEDULE))
    assert planned.plan_id
    assert planned.paths == [SCHEDULE]


def test_a_declared_model_beside_it_still_renders_and_the_schedule_is_untouched(
    repo,
):
    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content="select 1 as customer_id\n",
        kind=EditKind.MODEL_SQL,
    )
    with DexEngine.from_repo(str(repo)) as engine:
        planned = engine.plan(
            "o",
            edits=[model, _edit(SCHEDULE, DBT_SHAPED_SCHEDULE)],
            declarations=[
                {"model": "stg_customers", "description": "One row per customer."}
            ],
        )
        stored = engine.export_plan(planned.plan_id).plan
    by_path = {e["path"]: e for e in stored["edits"]}
    assert by_path[SCHEDULE]["new_content"] == DBT_SHAPED_SCHEDULE
    assert any(e["kind"] == "schema_yml" for e in stored["edits"])


SEMANTIC_ON_DISK = """\
semantic_models:
  - name: customers
    model: ref('stg_customers')
    measures:
      - name: customer_count
        agg: count
"""


@pytest.mark.parametrize("stray", [True, False], ids=["schedule_inside", "none"])
def test_a_build_still_finds_a_metrics_model_beside_a_schedule_in_the_dbt_folder(
    dbt_project_dir, stray
):
    """The same review's body-only finding: with ``orchestration.path`` inside
    the dbt project's folder (outside its path families, which planning
    allows), a schedule on disk holding ``metrics: 5`` or
    ``semantic_models: 5`` was read by the build's on-disk metric scan, which
    raised, and a ``--for-plan`` build lost its evidence."""

    from exmergo_dex_core.transform.evidence import required_nodes

    (dbt_project_dir / "models" / "semantic.yml").write_text(
        SEMANTIC_ON_DISK, encoding="utf-8"
    )
    if stray:
        (dbt_project_dir / "orch").mkdir()
        (dbt_project_dir / "orch" / "dex_schedule.yml").write_text(
            "version: 1\nmetrics: 5\nsemantic_models: 5\nentries: []\n",
            encoding="utf-8",
        )
    metric = PlanEdit(
        path="models/metrics.yml",
        new_content=(
            "metrics:\n  - name: customers_total\n    type: simple\n"
            "    type_params:\n      measure: customer_count\n"
        ),
        kind=EditKind.SEMANTIC_YML,
    )
    required, _, undetermined = required_nodes([metric], dbt_project_dir)
    assert not undetermined
    assert "stg_customers" in required
