"""What `dex demo` writes for Dagster, received by Dagster and dbt (#1741).

`dex demo` is run through the CLI, and the orchestration project it writes is
loaded by this folder's harness as `dg dev` loads it, then materialized, with
its observation sensor ticked. Each setting the demo writes is shown taking
effect where it is received:

| Setting | Received by | Test |
| --- | --- | --- |
| `type`, `schedule` | Dagster loads the component, which applies it | loads |
| `project.project_dir` | dagster-dbt parses the demo's dbt project | loads |
| `project.profiles_dir` | dbt reads the demo's file by its absolute path | prod |
| `target` | dbt builds into `prod`, not Dex's dev namespace | prod |
| `project.install_deps` | dagster-dbt runs no `dbt deps` | artifacts |
| `project.target_path` | the load's parse leaves the seeded build | artifacts |
| `dex_schedule.yml` | the graph: the deadline cron, the source | loads, observes |
| `root_module`, `--target-path` | `dg` finds the project | dg |
| `[tool.dg.cli.telemetry]` | `dg`'s own config | telemetry |
| `dagster.yaml` `telemetry` | the instance `DAGSTER_HOME` names | telemetry |
| `dagster.yaml` `concurrency` | the instance, then the component's guard | pool |
| `orchestration.path` | the harness and the incident reader | loads |

The first six are `defs.yaml` attributes.

Each is a pair where a plant can break it: a `defs.yaml` planted broken does
not load. The demo writes no `orchestration.instance.url`; the step that sets
it is held at its receiver, the run-history reader, without Dagster in
`tests/demo/test_orchestration.py`.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.config import load_config
from exmergo_dex_core.demo.orchestration import (
    DAGSTER_HOME_DIR,
    DEPLOY_SCHEMA,
    ORCHESTRATION_DIR,
    PACKAGE,
)
from exmergo_dex_core.demo.project import MART_MODEL, PROJECT_DIR

from .fixture import OrchestrationFixture, requires_orchestration
from .harness import (
    FixtureLoadError,
    load_definitions,
    materialize,
    persistent_instance,
    query,
)

pytestmark = requires_orchestration

DEFS = f"src/{PACKAGE}/defs/analytics/defs.yaml"


def _demo(root: Path) -> OrchestrationFixture:
    """`dex demo` in ``root``, named as the harness reads a fixture: through
    the `orchestration.path` the demo's config writes."""

    with contextlib.redirect_stdout(io.StringIO()) as out:
        code = main(["--repo-root", str(root), "demo"])
    assert code == 0, out.getvalue()
    config = load_config(root)
    assert config is not None
    assert config.orchestration.path == ORCHESTRATION_DIR
    return OrchestrationFixture(root=root, variant="demo", config=config)


@pytest.fixture(scope="module")
def loaded(tmp_path_factory) -> Iterator[tuple[OrchestrationFixture, Any, dict]]:
    """One demo, loaded once, with the seeded build as the demo wrote it."""

    root = tmp_path_factory.mktemp("demo")
    fixture = _demo(root)
    seeded = {
        name: (root / PROJECT_DIR / "target" / name).read_bytes()
        for name in ("manifest.json", "run_results.json", "semantic_manifest.json")
    }
    # A deployment load pins values-free mode and the session cap for its
    # process; this module's other tests run `dex demo` as a person does, so
    # what the load pinned is put back as soon as it has loaded.
    pinned = ("DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP")
    before = {name: os.environ.get(name) for name in pinned}
    try:
        definitions = load_definitions(fixture)
    finally:
        for name, value in before.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
    yield fixture, definitions, seeded


def test_the_demo_loads_under_the_harness(loaded):
    fixture, definitions, _ = loaded

    keys = {k.to_user_string() for k in definitions.resolve_all_asset_keys()}
    assert {"stg_orders", "stg_order_items", "stg_shipments", MART_MODEL} <= keys
    sensors = {s.name for s in definitions.sensors or ()}
    assert {"dex_diagnose_analytics", "dex_observe_analytics"} <= sensors
    schedule = fixture.orchestration_dir / "dex_schedule.yml"
    graph = json.loads(
        (fixture.orchestration_dir / "dex_schedule.graph.json").read_text("utf-8")
    )
    assert graph["schedule"] == {
        "file": "dex_schedule.yml",
        "sha256": hashlib.sha256(schedule.read_bytes()).hexdigest(),
    }
    # The mart's entry is the deadline's, as the component applied it, and
    # shipments is the one observed source.
    assets = {a["key"]: a for a in graph["assets"]}
    mart = yaml.safe_load(assets[MART_MODEL]["entry"])
    assert mart[0]["cron"] == "0 5 * * *"
    assert mart[0]["tz"] == "Europe/Rome"
    assert mart[0]["freshness"]["deadline_cron"] == "0 7 * * *"
    observed = {s["key"] for s in graph["sources"] if s["observed"]}
    assert observed == {"shop/shipments"}
    # `orchestration.path`: the incident reader finds that graph through it.
    from exmergo_dex_core.maintain.incident_sources import _graph

    found, status = _graph(fixture.root, fixture.config.orchestration.path)
    assert status == "read" and found["schedule"] == graph["schedule"]


def test_the_demos_mart_is_requested_at_its_tick_for_a_load_before_it(loaded):
    """The demo's own chain (#1957): shipments land an hour before the mart's
    05:00 Rome tick (04:00 UTC in January), and the mart and its staging model
    are requested at the tick, once. The pair: with no load, neither is."""

    from datetime import UTC, datetime, timedelta

    import dagster as dg

    _, definitions, _ = loaded
    stg, mart = dg.AssetKey("stg_shipments"), dg.AssetKey(MART_MODEL)
    graph = definitions.resolve_asset_graph()
    checks = [c for c in graph.asset_check_keys if c.asset_key in (stg, mart)]

    def requested(*, load: bool) -> list[set[str]]:
        with dg.DagsterInstance.ephemeral() as instance:

            def observe(version: str) -> None:
                instance.report_runless_asset_event(
                    dg.AssetObservation(
                        ["shop", "shipments"], tags={"dagster/data_version": version}
                    )
                )

            # Both built, and their checks passed, on the source's first version.
            observe("1")
            for key in (stg, mart):
                instance.report_runless_asset_event(dg.AssetMaterialization(key))
            for check in checks:
                instance.report_runless_asset_event(
                    dg.AssetCheckEvaluation(
                        asset_key=check.asset_key, check_name=check.name, passed=True
                    )
                )
            at, cursor, found = datetime(2026, 1, 5, 2, 45, tzinfo=UTC), None, []
            for minutes in (0, 15, 80, 81):
                if minutes == 15:
                    observe("2" if load else "1")
                result = dg.evaluate_automation_conditions(
                    defs=definitions,
                    instance=instance,
                    asset_selection=dg.AssetSelection.assets(stg, mart),
                    evaluation_time=at + timedelta(minutes=minutes),
                    cursor=cursor,
                )
                cursor = result.cursor
                found.append(
                    {
                        key.to_user_string()
                        for key in (stg, mart)
                        if result.get_num_requested(key)
                    }
                )
            return found

    assert requested(load=True) == [set(), set(), {"stg_shipments", MART_MODEL}, set()]
    assert requested(load=False) == [set()] * 4


def test_a_demo_whose_component_file_is_planted_broken_does_not_load(tmp_path):
    """The pair to the load: `project` misspelled in the demo's `defs.yaml`."""

    fixture = _demo(tmp_path)
    path = fixture.orchestration_dir / DEFS
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    document["attributes"]["projet"] = document["attributes"].pop("project")
    path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
    with pytest.raises(FixtureLoadError):
        load_definitions(fixture)


def test_a_run_builds_the_mart_into_the_prod_schema_of_the_demo_s_warehouse(loaded):
    """`target` and `profiles_dir` at their receiver: dbt, run by Dagster from
    the component's copy of the project, builds into the `prod` schema of the
    file the demo wrote, and nothing into Dex's dev namespace or a new file."""

    fixture, definitions, _ = loaded
    run = materialize(definitions, ["stg_shipments", MART_MODEL])
    assert run.success, run
    assert set(run.materialized) == {"stg_shipments", MART_MODEL}
    rows = query(
        fixture,
        "select table_schema from information_schema.tables "  # noqa: S608
        f"where table_name = '{MART_MODEL}' order by 1",
    )
    assert [row[0] for row in rows] == [DEPLOY_SCHEMA]
    relation = f"{DEPLOY_SCHEMA}.{MART_MODEL}"
    [(count,)] = query(fixture, f"select count(*) from {relation}")  # noqa: S608
    assert count == 168
    stray = [
        p
        for p in fixture.root.rglob("*.duckdb")
        if p != fixture.root / "dex_demo.duckdb"
    ]
    assert stray == []


def test_the_load_installs_no_package_and_leaves_the_seeded_build(loaded):
    """`install_deps: false` and `target_path` at their receiver: after the
    load's own `dbt parse`, the recorded Elementary release is still the only
    file of the package, and the build the demo seeded is byte for byte as
    written, the parse having gone to `target/dagster`."""

    fixture, _, seeded = loaded
    project = fixture.root / PROJECT_DIR
    package = project / "dbt_packages" / "elementary"
    assert sorted(p.name for p in package.rglob("*")) == ["dbt_project.yml"]
    for name, content in seeded.items():
        assert (project / "target" / name).read_bytes() == content, name
    assert (project / "target" / "dagster" / "manifest.json").is_file()


def test_the_observation_sensor_reads_shipments(loaded):
    """The probe the schedule names, run by the sensor the component defines:
    it reads `shipments` and returns a baseline for it."""

    import dagster as dg

    _, definitions, _ = loaded
    [sensor] = [s for s in definitions.sensors if s.name.startswith("dex_observe")]
    [source] = [
        a.key
        for a in definitions.assets or ()
        if getattr(a, "is_observable", False) and a.key.path[-1] == "shipments"
    ]
    with dg.instance_for_test() as instance:
        result = sensor(
            dg.build_sensor_context(instance=instance, definitions=definitions)
        )
    [event] = [e for e in result.asset_events if e.asset_key == source]
    entry = event.metadata["dex_observation"]
    entry = entry.data if hasattr(entry, "data") else entry
    assert entry["status"] == "baseline"
    assert entry["rung"] == "scan"


def test_the_demos_own_instance_holds_the_pool_its_runs_need(loaded, tmp_path):
    """`concurrency` at its receiver (#1753): on the instance the printed `dg
    dev` runs with, with no limit set by hand, a run builds. The pair: with the
    block removed, the component refuses it before dbt starts."""

    fixture, definitions, _ = loaded
    written = (fixture.root / DAGSTER_HOME_DIR / "dagster.yaml").read_text("utf-8")
    settings = yaml.safe_load(written)
    assert settings.pop("concurrency") == {"pools": {"default_limit": 1}}
    for name, text, succeeds in (
        ("as_written", written, True),
        ("without", yaml.safe_dump(settings), False),
    ):
        home = tmp_path / name
        home.mkdir()
        (home / "dagster.yaml").write_text(text, encoding="utf-8")
        with persistent_instance(home, pools={}) as instance:
            run = materialize(definitions, ["stg_orders"], instance)
        assert run.success is succeeds
        assert run.materialized == (("stg_orders",) if succeeds else ())


def test_dg_finds_the_project_at_the_printed_target_path(loaded):
    from dagster_dg_core.context import DgContext

    fixture, _, _ = loaded
    context = DgContext.for_project_environment(fixture.orchestration_dir, {})
    assert context.is_project
    assert context.root_module_name == PACKAGE
    assert context.config.cli.telemetry_enabled is False


def test_telemetry_is_off_where_dg_and_the_instance_read_it(loaded, tmp_path):
    """Its pair: the same files with the block removed read telemetry on."""

    import dagster as dg
    from dagster_dg_core.context import DgContext

    fixture, _, _ = loaded
    home = fixture.root / DAGSTER_HOME_DIR
    with dg.DagsterInstance.from_config(str(home)) as instance:
        assert instance.telemetry_enabled is False

    plain = tmp_path / "home"
    plain.mkdir()
    (plain / "dagster.yaml").write_text("{}\n", encoding="utf-8")
    with dg.DagsterInstance.from_config(str(plain)) as instance:
        assert instance.telemetry_enabled is True

    copy = tmp_path / "location"
    copy.mkdir()
    text = (fixture.orchestration_dir / "pyproject.toml").read_text(encoding="utf-8")
    assert tomllib.loads(text)["tool"]["dg"]["cli"]["telemetry"]["enabled"] is False
    stripped = text.split("[tool.dg.cli.telemetry]")[0]
    (copy / "pyproject.toml").write_text(stripped, encoding="utf-8")
    (copy / "src" / PACKAGE).mkdir(parents=True)
    context = DgContext.for_project_environment(copy, {})
    assert context.config.cli.telemetry_enabled is True
