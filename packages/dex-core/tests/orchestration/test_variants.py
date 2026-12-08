"""The orchestration fixture's variants and its collection rule, offline (#1719).

No Dagster, no dbt run: these hold what the fixture renders and refuses, on every
install, so the gated tests in ``test_fixture.py`` stand on a census that runs in
the ordinary unit suite.
"""

from __future__ import annotations

import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.semantic_declarations import Freshness

from . import fixture as orchestration_fixture
from .fixture import (
    COMPONENT,
    DUPLICATED_KEY_TEST,
    NAMES,
    ROOT_MODULE,
    SHIPMENTS_YML,
    SOURCES_YML,
    STAGING_YML,
    VARIANTS,
    SecretVariantError,
    Variant,
    refuse_collected,
    refuse_secret_variants,
    render,
    variant,
)

ROOT = Path("/fixture")
DEFS = f"src/{ROOT_MODULE}/defs/{COMPONENT}/defs.yaml"


def _render(name: str):
    return render(variant(name), ROOT, "/venv/bin/dbt")


def _item(name: str) -> SimpleNamespace:
    return SimpleNamespace(callspec=SimpleNamespace(params={"variant_name": name}))


def _key_test_severity(dbt_files) -> str | None:
    models = yaml.safe_load(dbt_files[STAGING_YML])["models"]
    (model,) = (m for m in models if m["name"] == "stg_order_items")
    for test in model["columns"][0]["data_tests"]:
        if isinstance(test, dict) and "unique" in test:
            return test["unique"]["config"]["severity"]
    return None


def _column_dex(dbt_files, column: str) -> dict:
    model = yaml.safe_load(dbt_files[SHIPMENTS_YML])["models"][0]
    (found,) = (c for c in model["columns"] if c["name"] == column)
    return found["config"]["meta"]["dex"]


# --- the census --------------------------------------------------------------------


def test_every_variant_has_a_unique_name_and_is_in_the_docstring_table():
    assert len(NAMES) == len(set(NAMES))
    doc = inspect.getdoc(orchestration_fixture) or ""
    for name in NAMES:
        assert f"| ``{name}`` |" in doc, name


def test_no_shipped_variant_needs_a_secret():
    refuse_secret_variants(VARIANTS)
    refuse_collected([_item(name) for name in NAMES])


def test_the_base_is_offline_and_runs_the_interpreters_dbt():
    dbt_files, orchestration_files = _render("clean")
    assert "packages.yml" not in dbt_files
    assert not any(path.startswith(("target/", "dbt_packages/")) for path in dbt_files)
    assert "models" not in yaml.safe_load(dbt_files["dbt_project.yml"])
    profiles = yaml.safe_load(dbt_files["profiles.yml"])
    assert profiles["analytics"]["outputs"]["dev"]["path"] == "/fixture/dex_demo.duckdb"
    attributes = yaml.safe_load(orchestration_files[DEFS])["attributes"]
    assert attributes["dbt_executable"] == "/venv/bin/dbt"
    assert attributes["project"]["install_deps"] is False
    assert "profiles_dir" not in attributes["project"]
    pyproject = orchestration_files["pyproject.toml"]
    assert f'root_module = "{ROOT_MODULE}"' in pyproject


def test_the_duplicated_key_warns_on_clean_and_errors_on_failing_test():
    assert _key_test_severity(_render("clean")[0]) == "warn"
    assert _key_test_severity(_render("failing_test")[0]) == "error"
    assert DUPLICATED_KEY_TEST == "unique_stg_order_items_order_item_id"


def test_the_freshness_variants_render_declarations_dex_accepts():
    deadline = Freshness.model_validate(
        _column_dex(_render("deadline")[0], "shipped_at")["freshness"]
    )
    assert (deadline.deadline, deadline.timezone) == ("07:00", "Europe/Rome")
    lag = Freshness.model_validate(
        _column_dex(_render("capture_lag")[0], "loaded_at")["freshness"]
    )
    assert lag.basis == "capture"
    clean = _render("clean")[0]
    assert "deadline" not in _column_dex(clean, "shipped_at")["freshness"]
    assert "freshness" not in _column_dex(clean, "loaded_at")


def test_only_the_source_with_a_loaded_at_field_gains_freshness():
    tables = {
        t["name"]: t
        for t in yaml.safe_load(_render("source_freshness")[0][SOURCES_YML])["sources"][
            0
        ]["tables"]
    }
    assert tables["shipments"]["loaded_at_field"] == "loaded_at"
    assert "freshness" in tables["shipments"]
    assert "loaded_at_field" not in tables["orders"]
    assert "freshness" not in tables["orders"]


def test_the_incremental_variant_adds_a_watermarked_model():
    dbt_files = _render("incremental")[0]
    sql = dbt_files["models/marts/fct_shipments.sql"]
    assert "materialized='incremental'" in sql
    assert "unique_key='shipment_id'" in sql
    assert "{% if is_incremental() %}" in sql
    assert "models/marts/fct_shipments.sql" not in _render("clean")[0]


def test_the_broken_variant_misspells_one_attribute_and_nothing_else():
    broken = yaml.safe_load(_render("broken_defs")[1][DEFS])
    clean = yaml.safe_load(_render("clean")[1][DEFS])
    assert broken["attributes"]["projekt"] == clean["attributes"]["project"]
    assert "project" not in broken["attributes"]


def test_the_config_the_fixture_writes_names_the_dagster_project():
    config = DexConfig.model_validate(
        yaml.safe_load(orchestration_fixture._config_text())
    )
    assert config.orchestration.vendor == "dagster"
    assert config.orchestration.path == orchestration_fixture.ORCHESTRATION_DIR
    assert config.dbt_project_dir == orchestration_fixture.DBT_DIR


def test_an_unknown_variant_is_refused_by_name():
    with pytest.raises(ValueError, match="no orchestration fixture variant 'nope'"):
        variant("nope")
    with pytest.raises(pytest.UsageError, match="nope"):
        refuse_collected([_item("nope")])


# --- the secret rule: each a pair --------------------------------------------------


def _needs_token(dbt_files, orchestration_files) -> None:
    profiles = yaml.safe_load(dbt_files["profiles.yml"])
    reads = "{{ env_var('WAREHOUSE_PASSWORD') }}"
    profiles["analytics"]["outputs"]["dev"]["password"] = reads
    dbt_files["profiles.yml"] = yaml.safe_dump(profiles)


def _templated_defs(dbt_files, orchestration_files) -> None:
    document = yaml.safe_load(orchestration_files[DEFS])
    document["attributes"]["dbt_executable"] = "{{ env.DBT_EXECUTABLE }}"
    orchestration_files[DEFS] = yaml.safe_dump(document)


NAMED = Variant(
    "bigquery",
    "a BigQuery twin",
    lambda d, o: None,
    secrets=("GOOGLE_APPLICATION_CREDENTIALS",),
)
ENV_PROFILE = Variant("env_profile", "a profile reading a password", _needs_token)
ENV_TEMPLATE = Variant(
    "env_template", "a defs.yaml templated from the env", _templated_defs
)


def _python_env_read(dbt_files, orchestration_files) -> None:
    path = f"src/{ROOT_MODULE}/definitions.py"
    orchestration_files[path] = (
        "import os\n" + orchestration_files[path] + "TOKEN = os.environ['TOKEN']\n"
    )


ENV_PYTHON = Variant("env_python", "a definitions.py reading a token", _python_env_read)


@pytest.mark.parametrize(
    ("refused", "reason"),
    [
        (NAMED, "names GOOGLE_APPLICATION_CREDENTIALS"),
        (ENV_PROFILE, "dbt/profiles.yml"),
        (ENV_TEMPLATE, f"orchestration/{DEFS}"),
        (ENV_PYTHON, f"orchestration/src/{ROOT_MODULE}/definitions.py"),
    ],
    ids=["named", "env_var", "dagster_template", "python_environ"],
)
def test_a_variant_that_needs_a_secret_is_refused_and_the_shipped_ones_pass(
    refused, reason
):
    with pytest.raises(SecretVariantError, match=refused.name) as raised:
        refuse_secret_variants([*VARIANTS, refused])
    assert reason in str(raised.value)
    refuse_secret_variants(VARIANTS)


def test_a_registered_variant_that_needs_a_secret_fails_collection_unnamed():
    # Most tests reach a variant through `built(...)` in their body, so no
    # parameter names it: the rule checks every registered variant.
    with pytest.raises(pytest.UsageError, match="bigquery"):
        refuse_collected([_item("clean")], known=(*VARIANTS, NAMED))
    with pytest.raises(pytest.UsageError, match="bigquery"):
        refuse_collected([SimpleNamespace()], known=(*VARIANTS, NAMED))
    refuse_collected([_item("clean"), _item("deadline")], known=VARIANTS)
    refuse_collected([SimpleNamespace()], known=VARIANTS)


def _hook_item(path: Path) -> SimpleNamespace:
    return SimpleNamespace(path=path, callspec=SimpleNamespace(params={}))


def test_the_collection_hook_refuses_for_this_folder_and_leaves_others(monkeypatch):
    from . import conftest

    monkeypatch.setattr(orchestration_fixture, "VARIANTS", (*VARIANTS, NAMED))
    inside = _hook_item(conftest.HERE / "test_fixture.py")
    outside = _hook_item(conftest.HERE.parent / "test_config.py")
    with pytest.raises(pytest.UsageError, match="bigquery"):
        conftest.pytest_collection_modifyitems(None, None, [outside, inside])
    conftest.pytest_collection_modifyitems(None, None, [outside])
    monkeypatch.setattr(orchestration_fixture, "VARIANTS", VARIANTS)
    conftest.pytest_collection_modifyitems(None, None, [outside, inside])
