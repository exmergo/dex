"""The other tests a scheduled-checks job runs, recorded per job (#1887),
through real Dagster and real dbt over the fixture's demo warehouse.

dagster-dbt runs a job of checks alone as one ``dbt build`` per op that selects
each check's test by its fully qualified name. dbt reads that name as a prefix,
so a test or a folder of the same name runs in the job too, and its default
eager selection adds every test of a model a name reaches. The Dex component
records those other tests in its graph file, per job
(``scheduled_checks.jobs[].reached``), read with dbt's own
``select_unique_ids``; the plan names them under the job and prices them
(``tests/transform/test_job_reach.py``).

Opt-in with ``DEX_TEST_ORCHESTRATION=1``. Each acceptance is a pair: a case
built to break the guarantee, which must fail, and one built to hold it, which
must pass. What dbt runs is read from its own ``run_results.json``, never from
Dex's reading of the YAML. The jobs here are not run: without the flag that
keeps a run of checks to tests, a name reaching a model builds it, and
Dagster fails the run. dbt is run directly with ``--resource-type test`` over
the selection the job hands it instead.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.check_cadence import SCHEDULED_CHECKS_JOB
from exmergo_dex_core.demo.project import PROJECT_NAME

from .fixture import (
    GRAPH,
    SCHEDULED_FAILS,
    OrchestrationFixture,
    dbt_executable,
    requires_orchestration,
)
from .harness import load_definitions
from .test_exclude_by_tag import PARENT, SIBLING, TWIN, _add_twins

pytestmark = requires_orchestration

#: A model in a folder named as the held-out test ``scheduled_fails``, so its
#: fqn begins with the test's, and its every-run test: the job's name for
#: ``scheduled_fails`` reaches that test by prefix.
UNDER_A_TEST = "under_a_test_name"
UNDER_A_TEST_CHECK = "under_a_test_name_passes"
#: A model of the held-out test's own fqn, which the same name reaches.
SAME_FQN_MODEL = f"model.{PROJECT_NAME}.{SCHEDULED_FAILS}"
#: The relationships test on that model, declared outside the folder, so its
#: own fqn is not under the held-out test's: reached by eager selection alone.
RELATIONSHIPS_YML = Path("models") / "staging" / "_scheduled_fails_model.yml"


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    # The profile names the warehouse by its absolute path; the copy keeps it.
    return replace(fixture, root=root)


def _collide(fixture: OrchestrationFixture) -> None:
    """A folder named as the held-out test ``scheduled_fails``, holding a model
    and its every-run test, beside a model of the test's own fqn."""

    folder = fixture.dbt_dir / "models" / "staging" / SCHEDULED_FAILS
    folder.mkdir()
    (folder.parent / f"{SCHEDULED_FAILS}.sql").write_text(
        "select 1 as id\n", encoding="utf-8"
    )
    (folder / f"{UNDER_A_TEST}.sql").write_text("select 1 as id\n", encoding="utf-8")
    (folder / f"_{UNDER_A_TEST}.yml").write_text(
        "version: 2\n\n"
        + yaml.safe_dump(
            {
                "models": [
                    {
                        "name": UNDER_A_TEST,
                        "data_tests": [
                            {
                                "always": {
                                    "name": UNDER_A_TEST_CHECK,
                                    "arguments": {"fail": False},
                                }
                            }
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _relate(fixture: OrchestrationFixture) -> None:
    """A relationships test on the same-fqn model's ``id``, to a model the
    job's names do not reach."""

    (fixture.dbt_dir / RELATIONSHIPS_YML).write_text(
        "version: 2\n\n"
        + yaml.safe_dump(
            {
                "models": [
                    {
                        "name": SCHEDULED_FAILS,
                        "columns": [
                            {
                                "name": "id",
                                "data_tests": [
                                    {
                                        "relationships": {
                                            "arguments": {
                                                "to": "ref('stg_orders')",
                                                "field": "order_id",
                                            }
                                        }
                                    }
                                ],
                            }
                        ],
                    }
                ]
            }
        ),
        encoding="utf-8",
    )


def _attribute(fixture: OrchestrationFixture, name: str, value: Any) -> None:
    """One of the component's own attributes in ``defs.yaml``."""

    document = yaml.safe_load(fixture.defs_yaml.read_text(encoding="utf-8"))
    document["attributes"][name] = value
    fixture.defs_yaml.write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )


def _exclude(fixture: OrchestrationFixture, exclude: str) -> None:
    """The component's own ``exclude``, which its op hands dbt on every run."""

    _attribute(fixture, "exclude", exclude)


# Each fixture is loaded once, in a copy of its own: dagster-dbt caches a
# manifest by its path, so a copy edited after a load must not load again.


@pytest.fixture(scope="module")
def cadenced(built, tmp_path_factory):
    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("reach-quiet"))
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def twins(built, tmp_path_factory):
    """#1882's twins: a held-out ``twin_audit`` on the parent, and an
    every-run test of the same name on its sibling."""

    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("reach-twins"))
    _add_twins(fixture)
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def colliding(built, tmp_path_factory):
    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("reach-colliding"))
    _collide(fixture)
    return fixture, load_definitions(fixture)


@pytest.fixture(scope="module")
def related(built, tmp_path_factory):
    fixture = _copy(built("cadenced"), tmp_path_factory.mktemp("reach-related"))
    _collide(fixture)
    _relate(fixture)
    return fixture, load_definitions(fixture)


def _job(fixture: OrchestrationFixture, name: str = SCHEDULED_CHECKS_JOB) -> dict:
    document = json.loads((fixture.orchestration_dir / GRAPH).read_text("utf-8"))
    (job,) = [j for j in document["scheduled_checks"]["jobs"] if j["name"] == name]
    return job


def _records(fixture: OrchestrationFixture) -> list[dict[str, Any]]:
    """The job's ``reached`` records, held to be a list."""

    found = _job(fixture).get("reached")
    assert isinstance(found, list), found
    return found


def _reached(fixture: OrchestrationFixture) -> set[str]:
    return {r["unique_id"] for r in _records(fixture)}


def _manifest(fixture: OrchestrationFixture) -> dict[str, Any]:
    path = fixture.dbt_dir / "target" / "manifest.json"
    return json.loads(path.read_text(encoding="utf-8"))


def _named(manifest: dict[str, Any], name: str) -> set[str]:
    return {
        u
        for u, node in manifest["nodes"].items()
        if node.get("resource_type") == "test" and node.get("name") == name
    }


def _selection(definitions: Any, tests: set[str]) -> tuple[str, str]:
    """The ``--select`` and ``--exclude`` dagster-dbt hands dbt for a run of
    the checks of ``tests`` alone: each check's test by the name it writes
    for it, beside the op's own exclude, read as dagster-dbt reads them."""

    import dagster as dg
    from dagster_dbt.asset_utils import (
        DAGSTER_DBT_EXCLUDE_METADATA_KEY,
        DAGSTER_DBT_UNIQUE_ID_METADATA_KEY,
        get_dbt_test_names_for_check_keys,
        get_manifest_and_translator_from_dbt_assets,
    )

    names: list[str] = []
    excludes: set[str] = set()
    for assets_def in definitions.assets or ():
        if not isinstance(assets_def, dg.AssetsDefinition):
            continue
        keys = [
            spec.key
            for spec in assets_def.check_specs
            if spec.metadata.get(DAGSTER_DBT_UNIQUE_ID_METADATA_KEY) in tests
        ]
        if not keys:
            continue
        manifest, translator, _ = get_manifest_and_translator_from_dbt_assets(
            [assets_def]
        )
        names += get_dbt_test_names_for_check_keys(
            translator, manifest, assets_def, keys
        )
        excludes.add(assets_def.op.tags.get(DAGSTER_DBT_EXCLUDE_METADATA_KEY) or "")
    (exclude,) = excludes
    return " ".join(sorted(names)), exclude


def _dbt_runs(fixture: OrchestrationFixture, select: str, exclude: str, out: Path):
    """The tests ``dbt build --select ... --resource-type test`` runs, read
    from its own run_results.json."""

    target = out / "target"
    argv = [dbt_executable(), "build", "--select", select]
    if exclude:
        argv += ["--exclude", exclude]
    argv += [
        "--resource-type",
        "test",
        "--target",
        "dev",
        "--project-dir",
        str(fixture.dbt_dir),
        "--profiles-dir",
        str(fixture.dbt_dir),
        "--target-path",
        str(target),
        "--log-path",
        str(out / "logs"),
    ]
    env = {k: v for k, v in os.environ.items() if k != "DBT_INDIRECT_SELECTION"}
    subprocess.run(  # noqa: S603
        argv, cwd=fixture.dbt_dir, env=env, capture_output=True, timeout=600
    )
    results = json.loads((target / "run_results.json").read_text(encoding="utf-8"))
    ran = {str(r["unique_id"]) for r in results["results"]}
    assert all(u.startswith("test.") for u in ran), ran
    return ran


# --- the issue's pair: another test of a check's name -----------------------------


def test_a_job_whose_check_shares_its_name_records_the_other_test(twins):
    fixture, _ = twins
    manifest = _manifest(fixture)
    twin_ids = _named(manifest, TWIN)
    job = _job(fixture)
    (own,) = twin_ids & set(job["tests"])
    (other,) = twin_ids - {own}
    assert _reached(fixture) == {other}
    (record,) = _records(fixture)
    assert record["name"] == TWIN
    assert record["model"] == SIBLING
    assert {"model": SIBLING} in record["reads"]
    # The held-out twin is on the parent; the other is on its sibling.
    assert manifest["nodes"][own]["attached_node"].endswith(f".{PARENT}")


def test_a_job_whose_checks_reach_nothing_beyond_themselves_records_none(cadenced):
    fixture, _ = cadenced
    job = _job(fixture)
    assert job["built"] is True and job["tests"]
    assert _records(fixture) == []


#: A second job beside the derived one, whose select reaches the monitors
#: alone: no twin is among its checks, so its names reach no twin.
MONITORS_JOB = "monitors_only"


def test_a_second_job_records_only_what_its_own_checks_reach(built, tmp_path):
    """Per job: each job's reach is read from the names of its own checks.
    The derived job holds the held-out twin, so it records the other twin;
    a second job holding the monitors alone records nothing."""

    fixture = _copy(built("cadenced"), tmp_path)
    _add_twins(fixture)
    with fixture.schedule.open("a", encoding="utf-8", newline="\n") as schedule:
        schedule.write(
            f"  - name: {MONITORS_JOB}\n"
            '    cron: "0 4 * * *"\n'
            "    tz: UTC\n"
            '    select: "tag:dex_monitor"\n'
        )
    load_definitions(fixture)
    manifest = _manifest(fixture)
    twin_ids = _named(manifest, TWIN)
    monitors = _job(fixture, MONITORS_JOB)
    assert monitors["built"] is True and monitors["tests"]
    assert not twin_ids & set(monitors["tests"])
    found = monitors.get("reached")
    assert found == [], found
    # The pair: the derived job, in the same load, records the other twin.
    (own,) = twin_ids & set(_job(fixture)["tests"])
    assert _reached(fixture) == twin_ids - {own}


# --- the reach is dbt's ------------------------------------------------------------


def test_a_folder_named_as_a_check_records_the_test_under_it(colliding):
    fixture, _ = colliding
    manifest = _manifest(fixture)
    assert _reached(fixture) == _named(manifest, UNDER_A_TEST_CHECK)


def test_a_model_a_name_reaches_records_its_relationships_test(related):
    """Eager selection: the job's name for ``scheduled_fails`` reaches the
    model of its fqn, and dbt adds that model's relationships test, though
    the test's own fqn is not under the name."""

    fixture, _ = related
    manifest = _manifest(fixture)
    relationships = {
        u
        for u in manifest["nodes"]
        if u.startswith(f"test.{PROJECT_NAME}.relationships_{SCHEDULED_FAILS}_")
    }
    assert len(relationships) == 1
    assert _reached(fixture) == relationships | _named(manifest, UNDER_A_TEST_CHECK)
    (record,) = [r for r in _records(fixture) if r["unique_id"] in relationships]
    assert record["model"] == SCHEDULED_FAILS
    assert {"model": SCHEDULED_FAILS} in record["reads"]
    assert {"model": "stg_orders"} in record["reads"]


def _holds_to_dbt(
    loaded: tuple[OrchestrationFixture, Any], out: Path, *, reaches: bool = True
) -> None:
    """The contract: the tests the graph file records for the job, with the
    job's own checks, are exactly the tests dbt runs for the selection the
    job hands it, under ``--resource-type test``."""

    fixture, definitions = loaded
    job = _job(fixture)
    own = set(job["tests"])
    select, exclude = _selection(definitions, own)
    ran = _dbt_runs(fixture, select, exclude, out)
    if reaches:
        assert ran - own, "the fixture's job reaches nothing beyond its checks"
    assert ran == own | _reached(fixture)


def test_the_twins_record_is_what_dbt_runs(twins, tmp_path):
    _holds_to_dbt(twins, tmp_path)


def test_the_folders_record_is_what_dbt_runs(colliding, tmp_path):
    _holds_to_dbt(colliding, tmp_path)


def test_the_relationships_record_is_what_dbt_runs(related, tmp_path):
    _holds_to_dbt(related, tmp_path)


def test_the_ops_own_exclude_takes_its_tests_out_of_the_reach(built, tmp_path):
    """The pair to the colliding fixture: the component's own ``exclude``
    naming the test under the folder, which its op hands dbt on every run,
    leaves it out of the reach."""

    fixture = _copy(built("cadenced"), tmp_path)
    _collide(fixture)
    _exclude(fixture, f"{PROJECT_NAME}.staging.{SCHEDULED_FAILS}.{UNDER_A_TEST_CHECK}")
    load_definitions(fixture)
    assert _reached(fixture) == set()


def test_selection_by_name_is_read_as_dagster_dbt_selects_it(built, tmp_path):
    """The translator's ``enable_dbt_selection_by_name``: dagster-dbt selects
    each check's test by its bare name, which dbt matches as a leaf, so the
    folder named as ``scheduled_fails`` is no longer reached, where the
    default fully qualified name reaches the test under it. The record
    follows the setting, and is what dbt runs."""

    fixture = _copy(built("cadenced"), tmp_path / "fixture")
    _collide(fixture)
    _attribute(fixture, "translation_settings", {"enable_dbt_selection_by_name": True})
    loaded = (fixture, load_definitions(fixture))
    select, _ = _selection(loaded[1], set(_job(fixture)["tests"]))
    assert SCHEDULED_FAILS in select.split() and "." not in select
    assert not _reached(fixture) & _named(_manifest(fixture), UNDER_A_TEST_CHECK)
    _holds_to_dbt(loaded, tmp_path / "dbt", reaches=False)


# --- an ejected location logs it ---------------------------------------------------


def test_an_ejected_location_logs_each_test_its_job_reaches(built, tmp_path, caplog):
    from .test_eject import _eject

    fixture = _copy(built("cadenced"), tmp_path)
    _add_twins(fixture)
    _eject(fixture)
    manifest = _manifest(fixture)
    with caplog.at_level(logging.WARNING):
        load_definitions(fixture)
    reached = [
        r.getMessage()
        for r in caplog.records
        if "also runs" in r.getMessage() and SCHEDULED_CHECKS_JOB in r.getMessage()
    ]
    twin_ids = _named(manifest, TWIN)
    logged = {u for u in twin_ids for line in reached if u in line}
    assert len(logged) == 1, reached
    assert len(reached) == 1
