"""What `transform init --orchestrator dagster` writes, received by Dagster and
dbt (#1722).

The scaffold is written onto the fixture's demo dbt project by the command
itself, its proposed settings are taken with `dex config set`, and the
orchestration fixture's harness loads and materializes it. Each setting the
scaffold writes or proposes is shown taking effect where it is received:

| Setting | Received by | Test |
| --- | --- | --- |
| `defs.yaml` `type` | Dagster loads the Dex component (its sensor) | loads |
| `defs.yaml` `project` | dagster-dbt parses that dbt project | loads, spaces |
| `defs.yaml` `schedule` | the component reads it (graph digest) | loads, malformed |
| `defs.yaml` `target` (`dbt_prod_target`) | dbt builds there | target |
| `defs.yaml` `target` (`DBT_TARGET`) | dbt builds there; unset refuses | environment |
| `pyproject.toml` `root_module` | Dagster imports that package | loads |
| `orchestration.path` | the harness and the incident reader find it | loads |

`orchestration.vendor` is received by the skill wrapper, which needs no
Dagster, and the pyproject's dependency by the lock; both are held in
`tests/transform/test_init_orchestrator.py`.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

import hashlib
import json
import shlex
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.config import load_config

from .fixture import (
    WAREHOUSE,
    OrchestrationFixture,
    _write,
    dbt_executable,
    render,
    requires_orchestration,
    variant,
)
from .harness import FixtureLoadError, load_definitions, materialize, query

pytestmark = requires_orchestration

#: Where the production output builds: the demo warehouse, under a schema of its
#: own, so a relation shows which target dbt ran on.
PROD = "prod"
PROD_SCHEMA = "prod_out"


def _repo(root: Path, *, dbt_dir: str = "demo_project/dbt", prod: bool) -> None:
    """The demo warehouse and dbt project, with a ``prod`` output beside
    ``dev`` and no orchestration project: what ``transform init`` starts from."""

    from exmergo_dex_core.demo import generate_demo_warehouse
    from exmergo_dex_core.demo.elementary import seeded_runs
    from exmergo_dex_core.demo.project import shipments_table

    dbt_files, _ = render(variant("clean"), root, dbt_executable())
    profiles = yaml.safe_load(dbt_files["profiles.yml"])
    for profile in profiles.values():
        profile["outputs"][PROD] = {
            **profile["outputs"]["dev"],
            "schema": PROD_SCHEMA,
        }
    dbt_files["profiles.yml"] = yaml.safe_dump(profiles, sort_keys=False)
    generate_demo_warehouse(
        root / WAREHOUSE, extra=shipments_table(seeded_runs(datetime.now(UTC)))
    )
    _write(root / dbt_dir, dbt_files)
    config = {
        "connector": "duckdb",
        "duckdb": {"path": WAREHOUSE},
        "dbt_project_dir": dbt_dir,
    }
    if prod:
        config["dbt_prod_target"] = PROD
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text(
        yaml.safe_dump(config, sort_keys=False), encoding="utf-8"
    )


@pytest.fixture(autouse=True)
def _an_agent_session(monkeypatch):
    """The scaffold is run as an agent runs it, in full mode. A `deployment`
    load earlier in this process (another module's shared definitions) leaves
    `DEX_RESULT_MODE` and `DEX_SESSION_CEILING_CAP` set for the process, as a
    Dagster process would, and `transform init` is refused in values-free
    mode. This module's own loads set them again, and conftest puts them back."""

    monkeypatch.delenv("DEX_RESULT_MODE", raising=False)
    monkeypatch.delenv("DEX_SESSION_CEILING_CAP", raising=False)


def _cli(root: Path, capsys, *argv: str) -> dict:
    code = main(["--repo-root", str(root), *argv])
    envelope = json.loads(capsys.readouterr().out)
    assert code == 0, envelope
    return envelope


def _scaffold(root: Path, capsys) -> tuple[OrchestrationFixture, dict]:
    """Run the scaffold, take the settings it proposes, and name the result as
    the harness reads a fixture."""

    envelope = _cli(root, capsys, "transform", "init", "--orchestrator", "dagster")
    command = envelope["data"]["orchestration"]["config"]["command"]
    _cli(root, capsys, *shlex.split(command)[1:], "--confirm")
    fixture = OrchestrationFixture(
        root=root, variant="scaffold", config=load_config(root)
    )
    return fixture, envelope


def _schema_of(fixture: OrchestrationFixture, relation: str) -> list[str]:
    sql = (
        "select table_schema from information_schema.tables "  # noqa: S608
        f"where table_name = '{relation}' order by 1"
    )
    rows = query(fixture, sql)
    return [row[0] for row in rows]


def test_the_scaffold_loads_under_the_fixture_harness(tmp_path, capsys):
    _repo(tmp_path, prod=True)
    fixture, envelope = _scaffold(tmp_path, capsys)
    assert fixture.config.orchestration.vendor == "dagster"
    assert fixture.orchestration_dir == tmp_path / "orchestration"

    definitions = load_definitions(fixture)

    # `project`: the assets are the dbt project's models.
    keys = {k.to_user_string() for k in definitions.resolve_all_asset_keys()}
    assert {"stg_orders", "stg_shipments", "stg_order_items"} <= keys
    # `type`: the Dex component loaded, and registered its diagnosis sensor.
    sensors = {s.name for s in definitions.sensors or ()}
    assert any(name.startswith("dex_diagnose_") for name in sensors)
    # `schedule`: the component read the scaffold's schedule file, and wrote
    # the graph of what it applied beside it.
    schedule = fixture.orchestration_dir / "dex_schedule.yml"
    graph = json.loads(
        (fixture.orchestration_dir / "dex_schedule.graph.json").read_text("utf-8")
    )
    assert graph["schedule"] == {
        "file": "dex_schedule.yml",
        "sha256": hashlib.sha256(schedule.read_bytes()).hexdigest(),
    }
    # `orchestration.path`: the incident reader finds that graph through it.
    from exmergo_dex_core.maintain.incident_sources import _graph

    found, status = _graph(tmp_path, fixture.config.orchestration.path)
    assert status == "read" and found["schedule"] == graph["schedule"]
    assert envelope["data"]["orchestration"]["package"] == "analytics"


def test_dbt_builds_on_the_target_the_scaffold_names(tmp_path, capsys, monkeypatch):
    """`dbt_prod_target` is `prod`; the profile's default, and `DBT_TARGET`,
    are `dev`. A run that loses the named target builds into `main`."""

    monkeypatch.setenv("DBT_TARGET", "dev")
    _repo(tmp_path, prod=True)
    fixture, envelope = _scaffold(tmp_path, capsys)
    assert envelope["data"]["orchestration"]["target"] == {
        "value": PROD,
        "source": "dbt_prod_target",
    }
    run = materialize(load_definitions(fixture), ["stg_orders"])
    assert run.success
    assert _schema_of(fixture, "stg_orders") == [PROD_SCHEMA]


def test_a_deployment_names_its_target_through_dbt_target(
    tmp_path, capsys, monkeypatch
):
    monkeypatch.setenv("DBT_TARGET", PROD)
    _repo(tmp_path, prod=False)
    fixture, envelope = _scaffold(tmp_path, capsys)
    assert envelope["data"]["orchestration"]["target"]["source"] == "environment"
    run = materialize(load_definitions(fixture), ["stg_orders"])
    assert run.success
    assert _schema_of(fixture, "stg_orders") == [PROD_SCHEMA]


def test_with_dbt_target_unset_the_scaffold_refuses_to_load(
    tmp_path, capsys, monkeypatch
):
    """The profile's default is the dev target: a load that names no target is
    refused rather than left to it."""

    monkeypatch.delenv("DBT_TARGET", raising=False)
    _repo(tmp_path, prod=False)
    fixture, _ = _scaffold(tmp_path, capsys)
    with pytest.raises(FixtureLoadError, match="no dbt target is named"):
        load_definitions(fixture)


def test_a_malformed_schedule_file_refuses_to_load(tmp_path, capsys):
    _repo(tmp_path, prod=True)
    fixture, _ = _scaffold(tmp_path, capsys)
    (fixture.orchestration_dir / "dex_schedule.yml").write_text(
        "version: 2\nentries: []\n", encoding="utf-8"
    )
    with pytest.raises(FixtureLoadError, match="version 2"):
        load_definitions(fixture)


def test_a_dbt_project_at_a_path_with_spaces_loads_after_the_repository_moves(
    tmp_path, capsys
):
    """The component's dbt project path is relative to the orchestration
    project, so the repository loads wherever it is checked out."""

    first = tmp_path / "first"
    first.mkdir()
    _repo(first, dbt_dir="dbt project", prod=True)
    _scaffold(first, capsys)
    moved = tmp_path / "moved here"
    shutil.copytree(first, moved, ignore=shutil.ignore_patterns("*.duckdb*"))
    shutil.rmtree(first / "dbt project")
    fixture = OrchestrationFixture(
        root=moved, variant="scaffold", config=load_config(moved)
    )
    keys = {
        k.to_user_string() for k in load_definitions(fixture).resolve_all_asset_keys()
    }
    assert "stg_orders" in keys
