"""``maintain coverage`` lists the models no schedule reaches (#1755).

The repositories are :mod:`tests.transform.schedule_helpers`'s: a dbt project
of plain models with freshness declared in YAML, orchestration on, and the
schedule ``transform plan`` derives applied. The section is read from the
repository alone, so most tests call it directly and need no dbt; the last
runs the whole command through a real parse.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.maintain import coverage_schedule as cs
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.results import to_envelope

from ..transform.schedule_helpers import (
    ROME,
    SCHEDULE,
    airflow,
    apply,
    pin_clock,
    plan,
    repo,
    schema,
    yml,
)

pytest.importorskip("duckdb")

MODELS = {
    "stg_orders": "select * from {{ source('shop', 'orders') }}",
    "fct_orders": "select * from {{ ref('stg_orders') }}",
}

SEVEN = {"deadline": "07:00", "timezone": ROME, "basis": "capture"}


def _derived(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, models: dict[str, str] = MODELS
) -> Path:
    """The repository with the schedule ``transform plan`` derives applied."""

    pin_clock(monkeypatch)
    root = repo(tmp_path, models)
    result = plan(root, yml(schema({"fct_orders": {"loaded_at": SEVEN}})))
    assert result.plan_id, result
    apply(root, result.plan_id)
    assert (root / SCHEDULE).is_file()
    return root


def _section(
    root: Path, labels: list[str] | None = None, *, scoped: bool = False, **kw: Any
) -> tuple[dict[str, Any], dict[str, Any] | None, int, list[str]]:
    with DexEngine.from_repo(str(root)) as engine:
        return cs.schedule_section(
            engine,
            labels if labels is not None else list(MODELS),
            scoped=scoped,
            full=kw.get("full", False),
        )


def _edit(root: Path, old: str, new: str) -> None:
    path = root / SCHEDULE
    text = path.read_text(encoding="utf-8")
    assert old in text, text
    edited = text.replace(old, new)
    path.write_text(edited, encoding="utf-8")
    load_schedule(edited)


def _add_model(root: Path, name: str, sql: str) -> None:
    (root / "analytics" / "models" / f"{name}.sql").write_text(sql, encoding="utf-8")


def test_an_airflow_schedule_s_reach_is_not_said_to_be_its_dags_loading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    assert not any("Airflow" in note for note in _section(root)[3])
    airflow(root)
    _, ratio, _, notes = _section(root)

    assert ratio is not None
    assert ratio["complete"]
    assert any("whether Airflow loads" in note for note in notes)


def test_a_fully_scheduled_project_reports_the_ratio_complete(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    section, ratio, elided, _notes = _section(root)

    assert ratio == {
        "numerator": 2,
        "denominator": 2,
        "of": cs.OF,
        "complete": True,
    }
    assert section["status"] == "read"
    assert section["orphans"] == 0
    assert section["by_trigger"] == {
        "on_cron": 1,
        "downstream": 1,
        "none": 0,
        "no_entry": 0,
    }
    fct, stg = section["models"]
    assert fct["model"] == "fct_orders"
    assert fct["trigger"] == "on_cron"
    assert fct["cron"] == "0 5 * * *"
    assert fct["evidence"]["field"] == "freshness.deadline"
    # A downstream entry is reached by the on_cron entries below it.
    assert stg["trigger"] == "downstream"
    assert stg["reached_by"] == ["fct_orders"]
    assert elided == 0


def test_a_model_with_no_entry_is_an_orphan_listed_first(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    _add_model(root, "agg_orders", "select * from {{ ref('stg_orders') }}")
    section, ratio, _elided, notes = _section(
        root, ["stg_orders", "fct_orders", "agg_orders"]
    )

    first = section["models"][0]
    assert first["model"] == "agg_orders"
    assert first["reached"] is False
    assert first["trigger"] is None
    assert first["reason"] == "no_entry"
    assert "declaration" in first
    assert [m["reached"] for m in section["models"]] == [False, True, True]
    assert ratio is not None
    assert (ratio["numerator"], ratio["denominator"]) == (2, 3)
    assert ratio["complete"] is False
    assert section["orphans"] == 1
    assert section["by_trigger"]["no_entry"] == 1
    assert any("no trigger" in note for note in notes)


def test_a_trigger_set_to_none_is_an_orphan_and_so_is_what_it_ran(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    _edit(root, '    trigger: on_cron\n    cron: "0 5 * * *"\n', "    trigger: none\n")
    section, ratio, _elided, _notes = _section(root)

    reasons = {m["model"]: m.get("reason") for m in section["models"]}
    assert reasons == {
        "fct_orders": "trigger_none",
        "stg_orders": "no_scheduled_model_below",
    }
    assert ratio is not None
    assert (ratio["numerator"], ratio["complete"]) == (0, False)


def test_an_ephemeral_model_leaves_the_denominator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    _add_model(
        root,
        "int_orders",
        "{{ config(materialized='ephemeral') }} select * from {{ ref('stg_orders') }}",
    )
    section, ratio, _elided, notes = _section(
        root, ["stg_orders", "fct_orders", "int_orders"]
    )

    assert section["not_assets"] == {"count": 1, "models": ["int_orders"]}
    assert "int_orders" not in {m["model"] for m in section["models"]}
    assert ratio is not None
    assert (ratio["denominator"], ratio["complete"]) == (2, True)
    assert any("not_assets" in note for note in notes)


def test_full_lists_every_model_left_out_of_the_denominator(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    labels = ["stg_orders", "fct_orders", "pkg_a", "pkg_b"]
    monkeypatch.setattr(cs, "MODEL_CAP", 1)

    section, _ratio, _elided, _notes = _section(root, labels)
    assert section["not_assets"] == {"count": 2, "models": ["pkg_a"]}

    section, _ratio, _elided, _notes = _section(root, labels, full=True)
    assert section["not_assets"] == {"count": 2, "models": ["pkg_a", "pkg_b"]}


def test_a_scoped_selection_counts_only_its_models(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    section, ratio, _elided, _notes = _section(root, ["stg_orders"], scoped=True)

    assert [m["model"] for m in section["models"]] == ["stg_orders"]
    assert ratio is not None
    assert (ratio["numerator"], ratio["denominator"]) == (1, 1)
    assert ratio["of"].endswith(" in scope")


def test_the_cap_keeps_orphans_and_full_lifts_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    _add_model(root, "agg_orders", "select * from {{ ref('stg_orders') }}")
    labels = ["stg_orders", "fct_orders", "agg_orders"]
    monkeypatch.setattr(cs, "MODEL_CAP", 1)
    section, ratio, elided, notes = _section(root, labels)

    assert [m["model"] for m in section["models"]] == ["agg_orders"]
    assert elided == 2
    assert ratio is not None
    assert ratio["denominator"] == 3
    assert any("data.elided.schedule" in note for note in notes)

    section, _ratio, elided, _notes = _section(root, labels, full=True)
    assert len(section["models"]) == 3
    assert elided == 0


def test_with_orchestration_off_the_schedule_is_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, MODELS)
    config = root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    del document["orchestration"]
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    section, ratio, _elided, notes = _section(root)

    assert section["status"] == "not_read"
    assert section["reason_code"] == "orchestration_unconfigured"
    assert "orchestration.vendor is unset" in section["reason"]
    assert ratio is None
    assert notes


def test_with_no_schedule_file_the_section_says_so(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, MODELS)
    section, ratio, _elided, _notes = _section(root)

    assert section["status"] == "not_read"
    assert section["reason_code"] == "no_schedule_file"
    assert section["schedule"].endswith("dex_schedule.yml")
    assert ratio is None


def test_a_schedule_that_does_not_load_is_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    (root / SCHEDULE).write_text("version: 1\nentries: [\n", encoding="utf-8")
    section, ratio, _elided, _notes = _section(root)

    assert section["reason_code"] == "schedule_does_not_load"
    assert ratio is None


def _manifest(root: Path, models: list[str]) -> None:
    """The manifest a parse of the project writes, for where dbt cannot run:
    the command reads the one on disk then, and parses the project where it
    can, which gives the same models."""

    import json

    nodes = {
        f"model.t.{name}": {
            "resource_type": "model",
            "package_name": "t",
            "name": name,
            "original_file_path": f"models/{name}.sql",
            "config": {"enabled": True, "materialized": "view"},
            "depends_on": {"nodes": []},
            "columns": {},
        }
        for name in models
    }
    target = root / "analytics" / "target"
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps({"metadata": {"project_name": "t"}, "nodes": nodes}),
        encoding="utf-8",
    )


def test_the_coverage_command_carries_the_section(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    _add_model(root, "agg_orders", "select * from {{ ref('stg_orders') }}")
    _manifest(root, ["stg_orders", "fct_orders", "agg_orders"])
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.coverage()

    assert result.schedule is not None, (result.suppressed, result.warnings)
    assert result.schedule["models"][0]["model"] == "agg_orders"
    assert result.summary is not None
    scheduled = result.summary["models"]["scheduled"]
    assert (scheduled["numerator"], scheduled["denominator"]) == (2, 3)
    assert scheduled["complete"] is False
    assert result.elided is not None
    assert result.elided["schedule"] == 0
    envelope = to_envelope(result)
    assert envelope.data["schedule"] == result.schedule


def test_the_coverage_command_says_why_with_orchestration_off(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, MODELS)
    config = root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    del document["orchestration"]
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    _manifest(root, list(MODELS))
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.coverage()

    assert result.schedule is not None, (result.suppressed, result.warnings)
    assert result.schedule["reason_code"] == "orchestration_unconfigured"
    assert result.summary is not None
    assert "scheduled" not in result.summary["models"]


def test_coverage_that_stops_before_its_inventory_says_the_schedule_was_not_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _derived(tmp_path, monkeypatch)
    # A declared package that is not installed, and no manifest on disk to
    # read instead: coverage stops before it has an inventory.
    (root / "analytics" / "packages.yml").write_text(
        "packages:\n  - package: dbt-labs/dbt_utils\n    version: 1.3.0\n",
        encoding="utf-8",
    )
    with DexEngine.from_repo(str(root)) as engine:
        result = engine.coverage()

    assert "inventory" in result.suppressed, result.suppressed
    assert result.schedule is not None
    assert result.schedule["status"] == "not_read"
    assert result.schedule["reason_code"] == "no_inventory"
    assert result.schedule["reason"] == result.suppressed["inventory"]
    assert result.summary is None
    assert to_envelope(result).data["schedule"]["status"] == "not_read"
