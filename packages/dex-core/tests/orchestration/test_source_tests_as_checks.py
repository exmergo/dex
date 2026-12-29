"""A dbt test on a source is a check on that source's asset (#1756).

The ``scheduled`` fixture observes ``shop.shipments``; a ``not_null`` on its
``carrier`` column is added to a copy, with nothing in ``defs.yaml`` turning
source tests on. The check sits on the observed source's key, passes while
every carrier is present, and fails on that same asset once a row lands with
no carrier. The pair is the same copy with
``enable_source_tests_as_checks: false``, where no such check exists, and a
copy naming only another translation setting, where the check stays.
"""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from .fixture import SOURCES_YML, OrchestrationFixture, requires_orchestration
from .harness import load_definitions, materialize

pytestmark = requires_orchestration

CHECK = "shipments_carrier_not_null"
SOURCE_KEY = "shop/shipments"


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    return replace(fixture, root=root)


def _with_source_test(fixture: OrchestrationFixture) -> OrchestrationFixture:
    path = fixture.dbt_dir / SOURCES_YML
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    (shipments,) = (
        table
        for table in document["sources"][0]["tables"]
        if table["name"] == "shipments"
    )
    shipments["data_tests"] = [
        {
            "not_null": {
                "name": CHECK,
                "arguments": {"column_name": "carrier"},
            }
        }
    ]
    path.write_text(
        "version: 2\n\n" + yaml.safe_dump({"sources": document["sources"]}),
        encoding="utf-8",
    )
    return fixture


def _set_translation_settings(fixture: OrchestrationFixture, settings: dict) -> None:
    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"]["translation_settings"] = settings
    fixture.defs_yaml.write_text(yaml.safe_dump(document), encoding="utf-8")


@pytest.fixture(scope="module")
def loaded(built, tmp_path_factory):
    built_fixture = built("scheduled")
    fixture = _with_source_test(
        _copy(built_fixture, tmp_path_factory.mktemp("source-tests"))
    )
    # The copy's profile names the built fixture's warehouse by absolute path.
    return fixture, load_definitions(fixture), built_fixture.warehouse


@pytest.fixture(scope="module")
def turned_off(built, tmp_path_factory):
    fixture = _with_source_test(
        _copy(built("scheduled"), tmp_path_factory.mktemp("source-tests-off"))
    )
    _set_translation_settings(fixture, {"enable_source_tests_as_checks": False})
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def other_setting_only(built, tmp_path_factory):
    fixture = _with_source_test(
        _copy(built("scheduled"), tmp_path_factory.mktemp("source-tests-other"))
    )
    _set_translation_settings(fixture, {"enable_code_references": False})
    return fixture, load_definitions(fixture)


def _check_specs(definitions) -> dict:
    return {
        check.name: check
        for assets_def in definitions.assets
        for check in assets_def.check_specs
    }


def _run_check(definitions):
    """Run the source asset's checks, as selecting it on its page does, and
    return the source test's evaluation."""

    return materialize(definitions, [SOURCE_KEY]).check(CHECK)


def _execute(warehouse: Path, sql: str) -> None:
    import duckdb

    with duckdb.connect(str(warehouse)) as connection:
        connection.execute(sql)


def test_a_source_test_is_a_check_on_the_observed_source_by_default(loaded):
    _, definitions, _ = loaded
    check = _check_specs(definitions)[CHECK]
    assert check.asset_key.to_user_string() == SOURCE_KEY
    # Error severity and not held out, so it blocks like a model's check.
    assert check.blocking is True
    # The observed source asset is defined under the same key the check
    # targets, so the result sits on that source's page.
    observable = {
        asset.key.to_user_string()
        for asset in definitions.assets or ()
        if getattr(asset, "is_observable", False)
    }
    assert SOURCE_KEY in observable


def test_a_passing_source_test_passes_and_a_failing_one_fails_there(loaded):
    _, definitions, warehouse = loaded
    passing = _run_check(definitions)
    assert passing.asset == SOURCE_KEY
    assert passing.check == CHECK
    assert passing.passed

    _execute(
        warehouse,
        "insert into main.shipments "
        "(shipment_id, carrier, parcels, shipped_at, loaded_at) values "
        "('dex-source-test-canary', null, 1, current_timestamp, "
        "current_timestamp)",
    )
    try:
        failing = _run_check(definitions)
    finally:
        _execute(
            warehouse,
            "delete from main.shipments where shipment_id = 'dex-source-test-canary'",
        )
    assert failing.asset == SOURCE_KEY
    assert failing.check == CHECK
    assert not failing.passed


def test_turning_source_tests_off_leaves_no_check(turned_off, loaded):
    _, definitions = turned_off
    assert CHECK not in _check_specs(definitions)
    # The pair: the same copy with nothing set has the check.
    assert CHECK in _check_specs(loaded[1])


def test_naming_only_another_translation_setting_keeps_the_check(
    other_setting_only,
):
    _, definitions = other_setting_only
    check = _check_specs(definitions)[CHECK]
    assert check.asset_key.to_user_string() == SOURCE_KEY
