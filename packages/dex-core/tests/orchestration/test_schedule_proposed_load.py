"""The schedule a plan derives loads in the Dex component (#1826).

Two cases the pre-edit manifest used to win, each one the component refuses
when it does: a model path the plan drops (an entry naming a model the parsed
project no longer has), and a model the plan versions under a hand-kept entry
(the bare name and the latest version are one model, two entries). Each plan is
applied and the code location loaded, which parses the dbt project as it now
reads.
"""

from __future__ import annotations

from datetime import UTC, datetime

import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_schedule_plan as osp
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .build_through import copy_fixture
from .fixture import CHILD_MODEL
from .fixture import requires_orchestration as _requires
from .harness import load_definitions

pytestmark = _requires

NOW = datetime(2027, 1, 10, 12, 0, tzinfo=UTC)


def _plan_and_apply(fixture, monkeypatch, edits: list[PlanEdit]) -> set[str]:
    monkeypatch.setattr(osp, "now", lambda: NOW)
    with DexEngine.from_repo(str(fixture.root)) as engine:
        planned = engine.plan("the project changes", edits=edits, no_parse=True)
        engine.apply(planned.plan_id)
    schedule = load_schedule(fixture.schedule.read_text(encoding="utf-8"))
    return {e.name for e in schedule.entries if e.kind == "model"}


def test_a_dropped_model_path_leaves_no_entry_the_component_refuses(
    built, tmp_path, monkeypatch
):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    project = fixture.dbt_dir / "dbt_project.yml"
    document = yaml.safe_load(project.read_text(encoding="utf-8"))
    document["model-paths"] = ["models", "models_extra"]
    project.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    (fixture.dbt_dir / "models_extra").mkdir()
    (fixture.dbt_dir / "models_extra" / "extra_counts.sql").write_text(
        "select count(*) as n from {{ ref('stg_orders') }}\n", encoding="utf-8"
    )

    document["model-paths"] = ["models"]
    models = _plan_and_apply(
        fixture,
        monkeypatch,
        [
            PlanEdit(
                path="dbt_project.yml",
                kind=EditKind.PROJECT_YML,
                new_content=yaml.safe_dump(document, sort_keys=False),
            )
        ],
    )

    assert "extra_counts" not in models
    load_definitions(fixture)


def test_a_model_versioned_under_a_hand_kept_entry_loads(built, tmp_path, monkeypatch):
    fixture = copy_fixture(built("scheduled"), tmp_path)
    # The fixture's schedule keeps `order_item_lines` at 06:30 by hand.
    sql = (fixture.dbt_dir / f"models/marts/{CHILD_MODEL}.sql").read_text(
        encoding="utf-8"
    )
    versions = yaml.safe_dump(
        {
            "version": 2,
            "models": [
                {
                    "name": CHILD_MODEL,
                    "latest_version": 2,
                    "versions": [{"v": 1}, {"v": 2}],
                }
            ],
        },
        sort_keys=False,
    )

    models = _plan_and_apply(
        fixture,
        monkeypatch,
        [
            PlanEdit(
                path=f"models/marts/{CHILD_MODEL}.sql",
                op=EditOp.DELETE,
                kind=EditKind.MODEL_SQL,
            ),
            PlanEdit(
                path=f"models/marts/{CHILD_MODEL}_v1.sql",
                kind=EditKind.MODEL_SQL,
                new_content=sql,
            ),
            PlanEdit(
                path=f"models/marts/{CHILD_MODEL}_v2.sql",
                kind=EditKind.MODEL_SQL,
                new_content=sql,
            ),
            PlanEdit(
                path=f"models/marts/{CHILD_MODEL}.yml",
                kind=EditKind.SCHEMA_YML,
                new_content=versions,
            ),
        ],
    )

    assert CHILD_MODEL in models and f"{CHILD_MODEL}.v2" not in models
    assert 'cron: "30 6 * * *"' in fixture.schedule.read_text(encoding="utf-8")
    load_definitions(fixture)
