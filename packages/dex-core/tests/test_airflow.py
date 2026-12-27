"""The schedule-to-model mapping needs no optional Airflow imports."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from exmergo_dex_core.airflow import _groups, build_dags
from exmergo_dex_core.errors import ConfigurationError
from exmergo_dex_core.orchestration_schedule import load_schedule


def _model(name, *parents):
    return {
        "name": name,
        "resource_type": "model",
        "depends_on": {"nodes": list(parents)},
    }


def _schedule(entries):
    return load_schedule("version: 1\nentries:\n" + entries)


def test_shared_parent_runs_once_per_clock_and_only_scheduled_models_are_selected():
    nodes = {
        "p": _model("parent"),
        "a": _model("a", "p"),
        "b": _model("b", "p"),
        "c": _model("c", "p"),
        "other": _model("other"),
    }
    schedule = _schedule("""  - model: parent
    trigger: downstream
  - model: a
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: b
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
  - model: c
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
  - model: other
    trigger: none
""")
    assert _groups(schedule, nodes) == {
        ("0 5 * * *", "UTC"): ["a", "b", "parent"],
        ("0 5 * * *", "Europe/Rome"): ["c", "parent"],
    }


@pytest.mark.parametrize(
    "parent",
    [
        "",
        "  - model: parent\n    trigger: none\n",
        "  - model: parent\n    trigger: on_cron\n"
        '    cron: "30 6 * * *"\n    tz: UTC\n',
    ],
)
def test_a_dependency_outside_the_dag_is_refused(parent):
    schedule = _schedule(
        parent
        + """  - model: child
    trigger: on_cron
    cron: "0 5 * * *"
    tz: UTC
"""
    )
    with pytest.raises(ConfigurationError, match=r"child depends on .*parent"):
        _groups(schedule, {"p": _model("parent"), "c": _model("child", "p")})


def test_unknown_model_is_refused():
    with pytest.raises(ConfigurationError, match=r"missing.*manifest"):
        _groups(_schedule("  - model: missing\n    trigger: none\n"), {})


def test_a_dagster_project_cannot_be_loaded_as_airflow(tmp_path):
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(
        "orchestration: {vendor: dagster}\n", encoding="utf-8"
    )
    with pytest.raises(ConfigurationError, match="vendor: airflow"):
        build_dags(
            tmp_path,
            start_date=datetime(2026, 1, 1, tzinfo=UTC),
            profile_name="analytics",
            target_name="prod",
        )
