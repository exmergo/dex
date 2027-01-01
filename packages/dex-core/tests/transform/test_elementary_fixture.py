"""The Elementary fixture and the dev-schema census prove themselves (#1304).

The census tests run offline on plain DuckDB. The fixture tests install the
Elementary package from the dbt hub, so they run only with
``DEX_TEST_ELEMENTARY=1`` and collect as skipped otherwise.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import pytest
import yaml

from .elementary_fixture import (
    ABSENT,
    BEHAVIOUR,
    CURRENT_VERSION,
    ELEMENTARY_SCHEMA,
    LEGACY_VERSIONS,
    MATERIALIZATION_LINE,
    MONITOR_ROWS,
    OLDEST_DUCKDB_VERSION,
    ORCHESTRATOR_ENV,
    TEMP_TABLE_LINE,
    VARIANTS,
    VERSIONS,
    MonitoredBuild,
    build_monitored,
    check_monitor_row,
    check_sla_row,
    check_where_row,
    dbt,
    duckdb_census,
    elementary_project,
    footprint,
    requires_elementary,
)
from .elementary_fixture import elementary_installs as elementary_installs
from .elementary_fixture import installed_elementary as installed_elementary
from .elementary_fixture import no_orchestrator as no_orchestrator
from .mutation_helpers import _engine

#: Every case runs as if outside an orchestrator, the dbt Dex starts included,
#: so the reading on a CI runner is the reading anywhere else (#1447).
pytestmark = pytest.mark.usefixtures("no_orchestrator")

# --- the census, offline --------------------------------------------------------


def _execute(warehouse: Path, *statements: str) -> None:
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(str(warehouse))
    try:
        for statement in statements:
            con.execute(statement)
    finally:
        con.close()


def test_a_command_that_touches_nothing_leaves_no_footprint(duckdb_file: Path):
    before = duckdb_census(duckdb_file)

    assert before, "the census listed nothing, so an empty footprint proves nothing"
    assert footprint(before, duckdb_census(duckdb_file)) == {}


def test_the_census_sees_new_rows_a_new_relation_and_a_dropped_one(duckdb_file: Path):
    before = duckdb_census(duckdb_file)
    _execute(
        duckdb_file,
        "insert into customers values (3, 'c@example.com')",
        "create schema audit",
        "create table audit.runs as select 1 as id",
        "create view audit.latest as select * from audit.runs",
        "drop table orders",
    )

    assert footprint(before, duckdb_census(duckdb_file)) == {
        ("audit", "latest", "VIEW"): (ABSENT, 1),
        ("audit", "runs", "BASE TABLE"): (ABSENT, 1),
        ("main", "customers", "BASE TABLE"): (2, 3),
        ("main", "orders", "BASE TABLE"): (3, ABSENT),
    }


def test_a_relation_that_cannot_be_counted_is_kept_and_told_from_a_dropped_one(
    duckdb_file: Path,
):
    view = ("main", "order_ids", "VIEW")
    _execute(duckdb_file, "create view order_ids as select id from orders")
    before = duckdb_census(duckdb_file)
    _execute(duckdb_file, "drop table orders")

    after = duckdb_census(duckdb_file)

    assert view in after, "the census dropped a relation it could not count"
    assert after[view] is None
    assert footprint(before, after)[view] == (3, None)
    assert footprint(before, {})[view] == (3, ABSENT)


def test_a_relation_whose_name_holds_a_double_quote_is_still_counted(
    duckdb_file: Path,
):
    table = ("main", 'order"items', "BASE TABLE")
    _execute(duckdb_file, 'create table "order""items" as select 1 as id')
    before = duckdb_census(duckdb_file)
    _execute(duckdb_file, 'insert into "order""items" values (2)')

    assert before[table] == 1, "the census could not count a validly named relation"
    assert footprint(before, duckdb_census(duckdb_file)) == {table: (1, 2)}


#: What a GitHub Actions runner sets that Elementary reads into
#: ``dbt_invocations``; with these set, #1447's pins failed on main.
GITHUB_RUNNER_ENV = {
    "GITHUB_ACTIONS": "true",
    "GITHUB_RUN_ID": "45330982618",
    "GITHUB_SHA": "0" * 40,
    "GITHUB_REPOSITORY": "owner/repo",
    "GITHUB_EVENT_NAME": "push",
    "GITHUB_SERVER_URL": "https://github.com",
    "GITHUB_HEAD_REF": "a-branch",
}


def test_dbt_starts_with_the_runner_s_orchestrator_variables_cleared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from . import elementary_fixture

    assert set(GITHUB_RUNNER_ENV) <= set(ORCHESTRATOR_ENV)
    for name, value in GITHUB_RUNNER_ENV.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("DEX_KEPT", "1")
    seen: dict[str, str] = {}

    def run(argv, **kwargs):
        seen.update(kwargs["env"])
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(elementary_fixture.shutil, "which", lambda _: "dbt")
    monkeypatch.setattr(elementary_fixture.subprocess, "run", run)
    dbt("--version", cwd=tmp_path)

    assert seen.get("DEX_KEPT") == "1", "dbt lost the rest of the environment"
    assert set(seen) & set(ORCHESTRATOR_ENV) == set()


def test_each_case_runs_with_the_orchestrator_variables_cleared():
    """The dbt Dex starts inherits this process's environment."""

    assert set(os.environ) & set(ORCHESTRATOR_ENV) == set()


# --- the fixture, against the installed package ---------------------------------


def _listed(project: Path, *argv: str) -> set[str]:
    """What ``dbt ls`` selects in ``project``, by name. It opens no connection."""

    out = dbt(
        "ls",
        "--quiet",
        "--output",
        "name",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        *argv,
        cwd=project,
        stderr=False,
    )
    return {line.strip() for line in out.splitlines() if line.strip()}


#: The four kinds of test, as dbt names them: an anomaly test, ``schema_changes``,
#: a dbt built-in, and the two Dex renders from the declared grain.
FCT_TESTS = {
    "elementary_volume_anomalies_fct_ordered_at",
    "elementary_schema_changes_fct_",
    "accepted_values_fct_band__large__small",
    "unique_fct_id",
    "not_null_fct_id",
}


@requires_elementary
@pytest.mark.parametrize("variant", VARIANTS)
def test_each_variant_parses_builds_and_carries_the_four_kinds_of_test(
    tmp_path: Path, installed_elementary: Path, variant: str
):
    project = elementary_project(tmp_path, variant, installed_elementary)
    [fct] = yaml.safe_load((project / "models" / "schema.yml").read_text())["models"]
    # The grain's tests are rendered by Dex from a declaration, not written here.
    assert fct["config"]["meta"]["dex"]["grain"] == ["id"]

    _engine(project).build(target="dev")

    built = duckdb_census(tmp_path / "dev.duckdb")
    assert ("main", "fct", "BASE TABLE") in built, (
        "the project's own mart did not build"
    )
    tests = ("--resource-type", "test", "--select", "fct", "--target", "dev")
    assert _listed(project, *tests) == FCT_TESTS
    # Variant d disables the package's models for dev, and only for dev: a
    # resolver asked about `prod` must find them enabled there. Listing reads the
    # graph, so `prod` is named without ever being built.
    elementary = ("--resource-type", "model", "--select", "package:elementary")
    assert bool(_listed(project, *elementary, "--target", "dev")) is (variant != "d")
    assert bool(_listed(project, *elementary, "--target", "prod"))
    assert ({schema for schema, _, _ in built} >= {ELEMENTARY_SCHEMA}) is (
        variant != "d"
    )
    assert not (tmp_path / "prod.duckdb").exists()


@requires_elementary
@pytest.mark.parametrize("variant", VARIANTS)
def test_each_variant_changes_what_elementary_does_in_a_run(
    tmp_path: Path, installed_elementary: Path, variant: str
):
    """The six rows would be one fixture under six names if nothing told them
    apart. Elementary's own debug log does: its materialization announces every
    test it handles, and every temp table it routes one through."""

    project = elementary_project(tmp_path, variant, installed_elementary)
    _engine(project).build(target="dev")

    log = dbt(
        "test",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target",
        "dev",
        "--vars",
        "{debug_logs: true}",
        cwd=project,
    )

    assert (MATERIALIZATION_LINE in log, TEMP_TABLE_LINE in log) == BEHAVIOUR[variant]


def _executed(result) -> int:
    # `generated` is the batch size, set whether or not a mutant was ever tested.
    return sum(
        result.counts[outcome]
        for outcome in ("killed", "caught_downstream", "survived", "rejected")
    )


#: The two Elementary tests on ``fct``, which a mutation run keeps out (#1307).
MONITORING_TESTS = {
    "elementary_volume_anomalies_fct_ordered_at",
    "elementary_schema_changes_fct_",
}

#: Each variant at the current release, and variant a at the oldest release
#: DuckDB can build.
MUTATION_CASES = [(CURRENT_VERSION, v) for v in VARIANTS] + [
    (OLDEST_DUCKDB_VERSION, "a")
]


@requires_elementary
@pytest.mark.parametrize(("version", "variant"), MUTATION_CASES)
def test_a_mutation_run_leaves_the_dev_warehouse_as_it_found_it(
    tmp_path: Path,
    elementary_installs: Callable[[str], Path],
    version: str,
    variant: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """The holding arm (#1307): with Elementary installed, a mutation run changes
    nothing in the dev warehouse. Where nothing refers to the package's models
    the copy disables them (every variant but e); on e they stay enabled, dbt is
    made to pick its own test materialization, and the monitoring tests are left
    out for their history. Either way each left-out test is named with its
    reason code.

    Variant f's temp tables are session ``temporary`` on DuckDB and gone before
    the census reads, so an empty footprint there says nothing about them. Only
    the package's materialization creates them, so the record read before every
    run, which must say the tests get dbt's, is what covers f."""

    from exmergo_dex_core.transform.build import ShadowRun
    from exmergo_dex_core.transform.elementary import read

    picked: list[str] = []
    test = ShadowRun.test

    def recording(self, select, **kwargs):
        picked.append(read(self.shadow, self.manifest()).materialization)
        return test(self, select, **kwargs)

    monkeypatch.setattr(ShadowRun, "test", recording)
    project = elementary_project(tmp_path, variant, elementary_installs(version))
    engine = _engine(project)
    engine.build(target="dev")
    warehouse = tmp_path / "dev.duckdb"

    before = duckdb_census(warehouse)
    result = engine.test_mutations("fct")

    assert _executed(result) >= 1, "no mutant ran, so nothing was measured"
    assert footprint(before, duckdb_census(warehouse)) == {}
    code = "elementary_history" if variant == "e" else "elementary_disabled"
    left_out = {
        entry["name"]: entry["reason_code"]
        for entry in result.baseline["excluded"]
        if "reason_code" in entry
    }
    assert left_out == dict.fromkeys(MONITORING_TESTS, code)
    assert not MONITORING_TESTS & {t["name"] for t in result.baseline["tests"]}
    assert picked and set(picked) == {"dbt"}


@requires_elementary
def test_a_mutation_run_refuses_where_a_root_shim_keeps_elementary_s_materialization(
    tmp_path: Path, installed_elementary: Path
):
    """Variant c's shim with variant e's root model: the package must stay
    enabled, and the shim hands every test to Elementary's materialization
    whatever dbt's flag says, so no copy dex can make runs the tests quietly.
    The run is refused, and nothing in the warehouse changes."""

    from exmergo_dex_core.transform.mutation import MutationError

    from .elementary_fixture import READS_ELEMENTARY_SQL

    project = elementary_project(tmp_path, "c", installed_elementary)
    (project / "models" / "elementary_runs.sql").write_text(
        READS_ELEMENTARY_SQL, encoding="utf-8"
    )
    engine = _engine(project)
    engine.build(target="dev")
    warehouse = tmp_path / "dev.duckdb"

    before = duckdb_census(warehouse)
    with pytest.raises(MutationError, match="hands every test to Elementary's"):
        engine.test_mutations("fct")
    assert footprint(before, duckdb_census(warehouse)) == {}


@requires_elementary
def test_a_model_whose_only_tests_are_monitoring_tests_is_refused_as_untested(
    tmp_path: Path, installed_elementary: Path
):
    """With every test but the two Elementary ones removed from ``fct``, nothing
    left could catch a mutant, so the run is refused for that reason and not as
    a baseline that failed, which ``maintain coverage`` would retry (#1307)."""

    from exmergo_dex_core.transform.mutation import MutationError

    project = elementary_project(tmp_path, "a", installed_elementary)
    (project / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct\n    data_tests:\n"
        "      - elementary.volume_anomalies:\n          timestamp_column: ordered_at\n"
        "      - elementary.schema_changes\n",
        encoding="utf-8",
    )
    engine = _engine(project)
    engine.build(target="dev")
    warehouse = tmp_path / "dev.duckdb"

    before = duckdb_census(warehouse)
    with pytest.raises(MutationError, match="every test of 'fct' is an Elementary"):
        engine.test_mutations("fct")
    assert footprint(before, duckdb_census(warehouse)) == {}


@requires_elementary
@pytest.mark.parametrize("version", VERSIONS)
def test_without_the_fix_a_mutation_run_leaves_rows_in_the_dev_elementary_schema(
    tmp_path: Path,
    elementary_installs: Callable[[str], Path],
    version: str,
    monkeypatch: pytest.MonkeyPatch,
):
    """The failing arm, on variant a: with the copy left as it was before #1307
    (no package hooks stripped, nothing disabled, nothing left out), the
    package's hooks fire on the baseline and on every mutant and each uploads an
    invocation. This is what proves the census can see the footprint the
    holding arm finds empty."""

    from exmergo_dex_core.transform import commands
    from exmergo_dex_core.transform.build import ShadowRun

    monkeypatch.setattr(ShadowRun, "strip_run_hooks", lambda self: [])
    monkeypatch.setattr(commands, "_quiet_elementary", lambda shadow: ([], []))
    project = elementary_project(tmp_path, "a", elementary_installs(version))
    engine = _engine(project)
    engine.build(target="dev")
    warehouse = tmp_path / "dev.duckdb"

    before = duckdb_census(warehouse)
    result = engine.test_mutations("fct")
    change = footprint(before, duckdb_census(warehouse))

    assert result.counts["not_run"] == 0, "the budget stopped the run short"
    assert {schema for schema, _, _ in change} == {ELEMENTARY_SCHEMA}
    was, now = change[(ELEMENTARY_SCHEMA, "dbt_invocations", "BASE TABLE")]
    assert now - was == result.counts["generated"] + 1


@requires_elementary
@pytest.mark.parametrize("version", VERSIONS)
def test_pricing_a_build_leaves_no_trace_in_the_dev_warehouse(
    tmp_path: Path, elementary_installs: Callable[[str], Path], version: str
):
    """The pricing compile runs in the real project, where the package's hooks
    fire (#1651). It adds no row, even where the project scopes `edr_cli_run`
    off for the package. Neither do the seed check's `ls` and the parse behind
    `maintain coverage`, which run no hooks and so pass no vars. A plain compile
    shows the census would see a row."""

    from exmergo_dex_core.transform.build import compile_estimate

    class Estimator:
        dialect = "duckdb"

        def query_estimate(self, sql: str) -> float:
            return 1.0

    project = elementary_project(tmp_path, "a", elementary_installs(version))
    path = project / "dbt_project.yml"
    parsed = yaml.safe_load(path.read_text(encoding="utf-8"))
    parsed.setdefault("vars", {})["elementary"] = {"edr_cli_run": False}
    path.write_text(yaml.safe_dump(parsed, sort_keys=False), encoding="utf-8")
    warehouse = tmp_path / "dev.duckdb"
    args = ("--project-dir", str(project), "--profiles-dir", str(project))
    dbt("build", *args, cwd=project, check=False)
    before = duckdb_census(warehouse)

    priced = compile_estimate(project, Estimator(), target="dev")

    assert priced.per_node
    assert footprint(before, duckdb_census(warehouse)) == {}
    assert _rows(warehouse, "command", "dbt_invocations") == [("build",)]

    dbt("ls", *args, cwd=project)
    dbt("parse", *args, cwd=project)
    assert footprint(before, duckdb_census(warehouse)) == {}

    dbt("compile", *args, cwd=project)
    change = footprint(before, duckdb_census(warehouse))
    assert change[(ELEMENTARY_SCHEMA, "dbt_invocations", "BASE TABLE")] == (1, 2)


def _strip_sampling_switch(project: Path) -> None:
    """Strip the sampling switch from the grain's rendered ``unique`` test."""

    path = project / "models" / "schema.yml"
    schema = yaml.safe_load(path.read_text(encoding="utf-8"))
    [column] = [c for c in schema["models"][0]["columns"] if c["name"] == "id"]
    column["data_tests"] = [
        "unique" if isinstance(t, dict) and "unique" in t else t
        for t in column["data_tests"]
    ]
    path.write_text(yaml.safe_dump(schema, sort_keys=False), encoding="utf-8")


@requires_elementary
def test_a_failing_rendered_test_leaves_no_sample_of_its_rows(
    tmp_path: Path, installed_elementary: Path
):
    """#1306, on variant a, where Elementary's materialization handles the tests.
    A failing ``unique`` test returns the duplicated key, and Elementary copies
    failing rows into ``test_result_rows``. The test Dex renders carries
    ``disable_test_samples``, so it adds no row there; the same test with the
    switch removed adds one, so the census can see a sample when there is one."""

    project = elementary_project(tmp_path, "a", installed_elementary)
    warehouse = tmp_path / "dev.duckdb"
    # One duplicated key, so the grain's `unique` test fails on exactly one value.
    _execute(
        warehouse,
        "insert into main.raw_orders select * from main.raw_orders where id = 1",
    )
    project_args = ("--project-dir", str(project), "--profiles-dir", str(project))
    dbt("run", *project_args, cwd=project)
    rows = (ELEMENTARY_SCHEMA, "test_result_rows", "BASE TABLE")
    run_results = project / "target" / "run_results.json"

    def sampled() -> int:
        before = duckdb_census(warehouse)
        # Removed first, so a run that wrote no results cannot be read as the
        # previous arm's.
        run_results.unlink(missing_ok=True)
        log = dbt(
            "test", *project_args, "--select", "unique_fct_id", cwd=project, check=False
        )
        # dbt prints ERROR=1 for a test that errored as well as for one that
        # failed, and an errored test also leaves no sample. Only a completed
        # failure on the one duplicated key measures the switch.
        [result] = [
            r
            for r in json.loads(run_results.read_text(encoding="utf-8"))["results"]
            if r["unique_id"].startswith("test.")
        ]
        assert (result["status"], result["failures"]) == ("fail", 1), (
            f"the rendered unique test is meant to fail on one key:\n{log}"
        )
        was, now = footprint(before, duckdb_census(warehouse)).get(rows, (0, 0))
        return now - was

    assert sampled() == 0
    _strip_sampling_switch(project)
    assert sampled() == 1


# --- the PII tags (#1487) ------------------------------------------------------------

#: A model with one personal-data column. The addresses are synthetic, built from
#: the customer number on a reserved domain: no real person's data.
CONTACTS_SQL = """select
    id,
    cid,
    'customer' || cast(cid as varchar) || '@example.invalid' as email
from {{ ref('stg_orders') }}
"""

#: ``email`` marked as an earlier Dex stamped it, before it wrote any tag, and
#: three failing tests: one on the marked column (one value outside the list),
#: one on an unmarked column of the same model (the ids ``fct`` drops), and one
#: on a column of a model with nothing marked (the cancelled status).
CONTACTS_YML = """version: 2
models:
  - name: stg_contacts
    columns:
      - name: id
        data_tests:
          - relationships:
              name: contacts_id_in_fct
              to: ref('fct')
              field: id
      - name: email
        config:
          meta:
            contains_pii: true
            pii_category: email
        data_tests:
          - accepted_values:
              name: contacts_email_values
              values: ['customer1@example.invalid', 'customer2@example.invalid',
                       'customer3@example.invalid', 'customer4@example.invalid']
  - name: stg_orders
    columns:
      - name: status
        data_tests:
          - accepted_values:
              name: orders_status_values
              values: ['placed']
"""

_PII_TESTS = ("contacts_email_values", "contacts_id_in_fct", "orders_status_values")


def _pii_engine(tmp_path: Path, project: Path):
    from exmergo_dex_core.config import DexConfig, MonitorsConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    return DexEngine(
        connector="duckdb",
        repo_root=str(project.parent),
        store=FilesystemStore(project.parent),
        config=DexConfig(
            connector="duckdb",
            dbt_target="dev",
            dbt_project_dir=project.name,
            dbt_prod_target="prod",
            monitors=MonitorsConfig(vendor="elementary"),
        ),
    )


def _strip_model_tag(project: Path) -> None:
    """Drop the model tag the plan wrote on ``stg_contacts``, keeping the column
    tag: what the plan would write without :func:`pii_tags._tag_model`."""

    path = project / "models" / "contacts.yml"
    schema = yaml.safe_load(path.read_text(encoding="utf-8"))
    [entry] = [m for m in schema["models"] if m["name"] == "stg_contacts"]
    assert entry["config"].pop("tags") == ["pii"]
    if not entry["config"]:
        entry.pop("config")
    path.write_text(yaml.safe_dump(schema, sort_keys=False), encoding="utf-8")


@requires_elementary
@pytest.mark.parametrize("version", VERSIONS)
def test_a_failing_test_on_a_column_dex_tags_leaves_no_sample_of_its_rows(
    tmp_path: Path, elementary_installs: Callable[[str], Path], version: str
):
    """#1487, on variant a, where Elementary's materialization handles the
    project's own tests. Before the plan each failing test copies rows into
    ``test_result_rows``. After it, the test on the column Dex marks keeps none,
    and the test on a model Dex marks nothing on still keeps its row. The model
    tag also zeroes the test on the same model's unmarked column; with that tag
    stripped by hand and the column tag kept, that test samples again."""

    project = elementary_project(tmp_path, "a", elementary_installs(version))
    (project / "models" / "stg_contacts.sql").write_text(CONTACTS_SQL, "utf-8")
    (project / "models" / "contacts.yml").write_text(CONTACTS_YML, "utf-8")
    warehouse = tmp_path / "dev.duckdb"
    project_args = ("--project-dir", str(project), "--profiles-dir", str(project))
    dbt("run", *project_args, cwd=project)
    rows = (ELEMENTARY_SCHEMA, "test_result_rows", "BASE TABLE")
    run_results = project / "target" / "run_results.json"

    def sampled() -> dict[str, int]:
        out: dict[str, int] = {}
        for name in _PII_TESTS:
            before = duckdb_census(warehouse)
            run_results.unlink(missing_ok=True)
            log = dbt("test", *project_args, "--select", name, cwd=project, check=False)
            results = json.loads(run_results.read_text(encoding="utf-8"))["results"]
            # Elementary's on-run-end hooks are written beside the test, as
            # `operation.` results: the selection itself is the one test.
            tests = [r for r in results if r["unique_id"].startswith("test.")]
            others = sorted(
                r["unique_id"]
                for r in results
                if not r["unique_id"].startswith("test.")
            )
            assert [t["unique_id"].split(".")[2] for t in tests] == [name], (
                f"--select {name} is meant to run that one test:\n{log}"
            )
            assert all(u.startswith("operation.") for u in others), others
            [result] = tests
            # Only a completed failure measures sampling: an errored test keeps
            # no sample either.
            assert result["status"] == "fail" and result["failures"] >= 1, (
                f"{name} is meant to fail:\n{log}"
            )
            was, now = footprint(before, duckdb_census(warehouse)).get(rows, (0, 0))
            out[name] = now - was
        return out

    before = sampled()
    assert before["contacts_email_values"] == 1
    assert before["contacts_id_in_fct"] >= 1
    assert before["orders_status_values"] == 1

    engine = _pii_engine(tmp_path, project)
    planned = engine.plan(
        "tag the contacts model's personal data for Elementary",
        declarations=[{"model": "stg_contacts", "description": "One row per order."}],
        attribute_rows=False,
    )
    assert planned.pii_tags is not None, planned.warnings
    assert planned.pii_tags["switch"]["status"] == "added"
    assert planned.pii_tags["rule"] == "model_and_column_tags"
    engine.apply(planned.plan_id)
    project_yml = yaml.safe_load((project / "dbt_project.yml").read_text("utf-8"))
    assert project_yml["vars"]["disable_samples_on_pii_tags"] is True

    after = sampled()
    assert after["contacts_email_values"] == 0
    assert after["orders_status_values"] == 1
    # The model tag's trade: the same model's unmarked column keeps no sample.
    assert after["contacts_id_in_fct"] == 0

    _strip_model_tag(project)
    column_only = sampled()
    assert column_only["contacts_email_values"] == 0
    assert column_only["orders_status_values"] == 1
    assert column_only["contacts_id_in_fct"] == before["contacts_id_in_fct"]


# --- the resolver (#1305) ---------------------------------------------------------

#: What the resolver reads for each variant on ``dev``: whether the package is
#: enabled, what its run hooks do, and whose ``test`` materialization dbt picks.
RESOLVED = {
    "a": (True, "run", "elementary"),
    "b": (True, "run", "dbt"),
    "c": (True, "run", "elementary"),
    # dbt picks the package's materialization, which hands every test to dbt's
    # because the package is disabled, so the tests get dbt's behaviour.
    "d": (False, "disabled", "dbt"),
    "e": (True, "run", "elementary"),
    "f": (True, "run", "elementary"),
}

#: Each variant at the current release, and three at the oldest release most
#: installs pin. DuckDB parses 0.16.4, though it cannot build it.
RESOLVER_CASES = [(CURRENT_VERSION, v) for v in VARIANTS] + [
    (LEGACY_VERSIONS[0], v) for v in ("a", "b", "d")
]


def _parsed(project: Path, target: str) -> dict:
    dbt(
        "parse",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target",
        target,
        cwd=project,
    )
    return json.loads((project / "target" / "manifest.json").read_text("utf-8"))


@requires_elementary
@pytest.mark.parametrize(("version", "variant"), RESOLVER_CASES)
def test_the_resolver_reads_what_each_variant_does_on_dev(
    tmp_path: Path,
    elementary_installs: Callable[[str], Path],
    version: str,
    variant: str,
):
    """The record for ``dev`` matches the variant's row, and agrees with what
    the run itself shows: Elementary's materialization announces itself in the
    debug log exactly where the record says the tests get its behaviour (the
    first column of ``BEHAVIOUR``, read from a run in
    ``test_each_variant_changes_what_elementary_does_in_a_run``)."""

    from exmergo_dex_core.transform.elementary import read

    project = elementary_project(tmp_path, variant, elementary_installs(version))
    record = read(project, _parsed(project, "dev"))

    assert record.installed
    assert record.release == version
    # Acceptance, first case (#1445): a release the fixture runs is supported.
    assert (record.release_status, record.release_reason_code) == ("supported", None)
    assert (record.enabled, record.hooks, record.materialization) == RESOLVED[variant]
    assert (record.materialization == "elementary") is BEHAVIOUR[variant][0]
    assert not (tmp_path / "prod.duckdb").exists()


@requires_elementary
@pytest.mark.parametrize("version", [CURRENT_VERSION, LEGACY_VERSIONS[0]])
def test_the_resolver_reads_variant_d_as_enabled_where_the_project_enables_it(
    tmp_path: Path, elementary_installs: Callable[[str], Path], version: str
):
    """Variant d disables the package for ``dev`` only, with a Jinja expression on
    the target name that only a parse can settle. Parsed for ``prod``, which is
    never built, the package and its hooks are back."""

    from exmergo_dex_core.transform.elementary import read

    project = elementary_project(tmp_path, "d", elementary_installs(version))
    record = read(project, _parsed(project, "prod"))

    assert (record.enabled, record.hooks) == (True, "run")
    assert all(record.uploads.values())
    assert not (tmp_path / "prod.duckdb").exists()


#: The work a build's estimate leaves out on each variant (#1309): the hooks and
#: the monitoring tests where the package runs, the per-test extras only where
#: its materialization handles the tests.
UNPRICED = {
    "a": ["elementary_hooks", "elementary_monitoring_tests", "elementary_test_extras"],
    "b": ["elementary_hooks", "elementary_monitoring_tests"],
    "d": [],
}


@requires_elementary
@pytest.mark.parametrize("variant", sorted(UNPRICED))
def test_build_cost_names_what_each_variant_does_not_price(
    tmp_path: Path, installed_elementary: Path, variant: str
):
    from exmergo_dex_core.transform.elementary import read, unpriced_work

    project = elementary_project(tmp_path, variant, installed_elementary)
    manifest = _parsed(project, "dev")
    text = (project / "dbt_project.yml").read_text("utf-8")
    work = unpriced_work(read(project, manifest), manifest, text)

    assert work.codes == UNPRICED[variant]
    assert len(work.warnings()) == len(UNPRICED[variant])
    if variant != "d":
        # The fixture's one anomaly test, at the package's default window.
        anomaly = [t for t in work.gated_tests if t.days_back is not None]
        assert [(t.days_back, t.days_back_source) for t in anomaly] == [(14, "default")]


@requires_elementary
def test_build_cost_names_nothing_for_a_project_without_the_package(
    tmp_path: Path, installed_elementary: Path
):
    from exmergo_dex_core.transform.elementary import read, unpriced_work

    project = elementary_project(tmp_path, "b", installed_elementary)
    for name in ("packages.yml", "package-lock.yml"):
        (project / name).unlink()
    shutil.rmtree(project / "dbt_packages")
    (project / "models" / "schema.yml").write_text(
        "version: 2\nmodels:\n  - name: fct\n    columns:\n      - name: id\n"
        "        data_tests: [unique, not_null]\n",
        encoding="utf-8",
    )
    project_yml = yaml.safe_load((project / "dbt_project.yml").read_text("utf-8"))
    project_yml["models"].pop("elementary")
    (project / "dbt_project.yml").write_text(yaml.safe_dump(project_yml), "utf-8")
    manifest = _parsed(project, "dev")

    record = read(project, manifest)
    assert not record.installed
    assert unpriced_work(record, manifest).codes == []


# --- a pass that checked nothing (#1308) -----------------------------------------

#: ``fct``'s two Elementary tests, and a second model whose only test is one.
ELEMENTARY_FCT_TESTS = {
    "elementary_volume_anomalies_fct_ordered_at",
    "elementary_schema_changes_fct_",
}
ONLY_VOLUME = "elementary_volume_anomalies_only_volume_ordered_at"


@requires_elementary
@pytest.mark.parametrize(
    ("variant", "code"), [("d", "package_disabled"), ("a", "history_unmeasured")]
)
def test_an_elementary_test_that_checked_nothing_asserts_no_model(
    tmp_path: Path, installed_elementary: Path, variant: str, code: str
):
    """Variant d disables the package's models on dev, so its tests compile to
    the no-results query; variant a enables them on a dev target with no
    history. Either way the Elementary tests pass and are listed unchecked, a
    model whose only test is one is ``build_only``, and ``fct``, which has dbt's
    own tests too, is still ``asserted`` with none of those listed."""

    project = elementary_project(tmp_path, variant, installed_elementary)
    (project / "models" / "only_volume.sql").write_text(
        "select * from {{ ref('fct') }}\n", encoding="utf-8"
    )
    (project / "models" / "only_volume.yml").write_text(
        "version: 2\nmodels:\n  - name: only_volume\n    data_tests:\n"
        "      - elementary.volume_anomalies:\n"
        "          timestamp_column: ordered_at\n",
        encoding="utf-8",
    )
    result = _engine(project).build(target="dev")

    assurance = result.completion.assurance
    listed = {t.test: (t.models, t.reason_code) for t in assurance.unchecked_tests}
    assert listed == {
        **{name: (["fct"], code) for name in ELEMENTARY_FCT_TESTS},
        ONLY_VOLUME: (["only_volume"], code),
    }
    # The project's own models lead the capped build_only names (#1500),
    # so only_volume is named there and told apart by not being asserted.
    assert assurance.build_only.names[:2] == ["stg_orders", "only_volume"]
    assert assurance.asserted.names == ["fct"]
    assert not FCT_TESTS - ELEMENTARY_FCT_TESTS & set(listed)
    assert any("unchecked_tests" in line for line in result.warnings)


# --- a release Dex was not run against (#1445) -----------------------------------


def _installed_project_file(project: Path) -> Path:
    return project / "dbt_packages" / "elementary" / "dbt_project.yml"


def _patch_above_newest() -> str:
    """A patch release above the newest the fixture runs, which the fixture's own
    constants decide, so the case moves with them."""

    major, minor, patch = (int(part) for part in CURRENT_VERSION.split("."))
    return f"{major}.{minor}.{patch + 1}"


def _set_installed_release(project: Path, release: str) -> None:
    """Edit the installed package's own ``version``, and nothing else, so dbt and
    the package's code are those of the release the fixture installed."""

    path = _installed_project_file(project)
    own = yaml.safe_load(path.read_text("utf-8"))
    own["version"] = release
    path.write_text(yaml.safe_dump(own, sort_keys=False), "utf-8")


@requires_elementary
def test_a_release_above_the_newest_tested_is_unchecked_and_the_copy_stays_inert(
    tmp_path: Path, installed_elementary: Path, monkeypatch: pytest.MonkeyPatch
):
    """Acceptance, second case: the package at a patch above the newest release
    the fixture runs. A build lists each Elementary test under
    ``elementary_release_untested`` and counts none toward a model, the estimate
    record carries the code, the warning names the release and the newest
    tested, and a mutation run still leaves the dev warehouse as it found it."""

    from exmergo_dex_core.transform.build import ShadowRun
    from exmergo_dex_core.transform.elementary import read, unpriced_work

    release = _patch_above_newest()
    project = elementary_project(tmp_path, "a", installed_elementary)
    _set_installed_release(project, release)
    engine = _engine(project)

    result = engine.build(target="dev")

    listed = {
        t.test: (t.models, t.reason_code)
        for t in result.completion.assurance.unchecked_tests or []
    }
    assert {name: listed.get(name) for name in ELEMENTARY_FCT_TESTS} == dict.fromkeys(
        ELEMENTARY_FCT_TESTS, (["fct"], "elementary_release_untested")
    )
    assert {code for _, code in listed.values()} == {"elementary_release_untested"}
    # dbt's own tests on fct still pass and still count.
    assert "fct" in result.completion.assurance.asserted.names
    assert any(
        release in w and CURRENT_VERSION in w and "elementary_release_untested" in w
        for w in result.warnings
    )
    manifest = _parsed(project, "dev")
    record = read(project, manifest)
    work = unpriced_work(record, manifest, (project / "dbt_project.yml").read_text())
    assert (record.release, record.hooks) == (release, "unknown")
    assert work.as_dict()["release_reason_code"] == "elementary_release_untested"

    picked: list[str] = []
    test = ShadowRun.test

    def recording(self, select, **kwargs):
        picked.append(read(self.shadow, self.manifest()).materialization)
        return test(self, select, **kwargs)

    monkeypatch.setattr(ShadowRun, "test", recording)
    warehouse = tmp_path / "dev.duckdb"
    before = duckdb_census(warehouse)
    mutated = engine.test_mutations("fct")

    assert _executed(mutated) >= 1, "no mutant ran, so nothing was measured"
    assert footprint(before, duckdb_census(warehouse)) == {}
    assert any("elementary_release_untested" in w for w in mutated.warnings)
    # The copy disables the package's models; what the package's materialization
    # then does is the release's to say, so the copy also pins dbt's own.
    assert picked and set(picked) == {"dbt"}


@requires_elementary
def test_an_unreadable_installed_project_file_reports_the_release_unknown(
    tmp_path: Path, installed_elementary: Path
):
    """Acceptance, third case: the manifest dbt parsed for ``dev``, read after
    the installed package's ``dbt_project.yml`` stopped being readable. Every
    result that rests on the release carries ``elementary_release_unknown``."""

    from exmergo_dex_core.transform.elementary import (
        read,
        unchecked_tests,
        unpriced_work,
    )

    project = elementary_project(tmp_path, "a", installed_elementary)
    manifest = _parsed(project, "dev")
    _installed_project_file(project).write_bytes(b"\xff\xfe version: [")

    record = read(project, manifest)
    nodes = manifest["nodes"]
    listed = {
        nodes[uid]["name"]: code
        for uid, code in unchecked_tests(manifest, record).items()
    }
    work = unpriced_work(record, manifest, (project / "dbt_project.yml").read_text())

    assert record.installed
    assert record.release is None
    assert record.release_reason_code == "elementary_release_unknown"
    assert {name: listed.get(name) for name in ELEMENTARY_FCT_TESTS} == dict.fromkeys(
        ELEMENTARY_FCT_TESTS, "elementary_release_unknown"
    )
    assert set(listed.values()) == {"elementary_release_unknown"}
    assert work.as_dict()["release_reason_code"] == "elementary_release_unknown"
    assert "elementary_release_unknown" in (record.release_warning() or "")


# --- explore ranking leaves the package's tables out (#1311) ---------------------


@requires_elementary
@pytest.mark.parametrize("include", [True, False], ids=["included", "default"])
def test_explore_map_on_the_fixture_ranks_no_elementary_table(
    tmp_path: Path, installed_elementary: Path, include: bool
):
    """#1311's acceptance on the real package. Variant e builds the package's
    models into ``main_elementary`` and a project model, ``elementary_runs``, that
    reads one of them. With ``include_elementary`` the package's tables rank and
    are profiled like any other, and crowd a project table out of the map (the
    arm built to break it); by default none of them ranks, ``notes`` says so, and
    every table the project owns, the one reading the package included, ranks."""

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    project = elementary_project(tmp_path, "e", installed_elementary)
    _engine(project).build(target="dev")
    warehouse = tmp_path / "dev.duckdb"
    built = duckdb_census(warehouse)
    package_tables = {name for schema, name, _ in built if schema == ELEMENTARY_SCHEMA}
    own_tables = {name for schema, name, _ in built if schema == "main"}
    assert {"dbt_run_results", "elementary_test_results"} <= package_tables
    assert {"raw_orders", "fct", "elementary_runs"} <= own_tables

    explore_root = tmp_path / "explore"
    explore_root.mkdir()
    engine = DexEngine(
        connector="duckdb",
        path=str(warehouse),
        config=DexConfig(connector="duckdb"),
        store=FilesystemStore(explore_root),
        repo_root=explore_root,
    )
    result = engine.map(include_elementary=include, full=True)

    def schema_of(identifier: str) -> str:
        return identifier.split(".")[-2]

    described = {o.identifier for o in result.objects}
    described_package = {i for i in described if schema_of(i) == ELEMENTARY_SCHEMA}
    described_own = {i.split(".")[-1] for i in described if schema_of(i) == "main"}
    if include:
        # The package's thirty-odd tables fill the 25-object payload and push
        # out a table the project owns: the defect #1311 removes.
        assert described_package
        assert own_tables - described_own
        assert result.excluded.count == 0
        return
    assert described_own == own_tables
    assert not described_package
    assert all(schema_of(o.identifier) != ELEMENTARY_SCHEMA for o in result.top_objects)
    assert result.excluded.reason == "elementary"
    assert result.excluded.count == len(package_tables)
    assert [g.namespace.split(".")[-1] for g in result.excluded.by_namespace] == [
        ELEMENTARY_SCHEMA
    ]
    assert any("Elementary" in n and ELEMENTARY_SCHEMA in n for n in result.notes)
    assert result.profiled_count == len(own_tables)


@requires_elementary
@pytest.mark.parametrize("include", [True, False], ids=["included", "default"])
def test_explore_diagram_and_relationships_on_the_fixture_leave_the_package_out(
    tmp_path: Path, installed_elementary: Path, include: bool
):
    """#1494's acceptance on the real package, variant e. After an include map
    filled the cache with the package's profiles, a default `diagram --full`
    draws none of them and says so, and `relationships` profiles none of them;
    with `include_elementary` both take them with the rest. `elementary_runs`,
    the project's own model in the same warehouse, is drawn and profiled either
    way."""

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    project = elementary_project(tmp_path, "e", installed_elementary)
    _engine(project).build(target="dev")
    warehouse = tmp_path / "dev.duckdb"
    built = duckdb_census(warehouse)
    package_tables = {name for schema, name, _ in built if schema == ELEMENTARY_SCHEMA}
    own_tables = {name for schema, name, _ in built if schema == "main"}
    assert "elementary_runs" in own_tables

    def engine(root: Path) -> DexEngine:
        root.mkdir()
        return DexEngine(
            connector="duckdb",
            path=str(warehouse),
            config=DexConfig(connector="duckdb"),
            store=FilesystemStore(root),
            repo_root=root,
        )

    def schema_of(identifier: str) -> str:
        return identifier.split(".")[-2]

    drawing = engine(tmp_path / "drawing")
    drawing.map(include_elementary=True, full=True)
    diagram = drawing.diagram(full=True, include_elementary=include)
    drawn = set(diagram.entities.values())
    drawn_package = {i for i in drawn if schema_of(i) == ELEMENTARY_SCHEMA}
    drawn_own = {i.split(".")[-1] for i in drawn if schema_of(i) == "main"}
    assert "elementary_runs" in drawn_own

    related = engine(tmp_path / "relating").relationships(include_elementary=include)
    endpoints = {r.from_dataset for r in related.relationships} | {
        r.to_dataset for r in related.relationships
    }
    if include:
        # The package's thirty-odd tables and the project's three fit under the
        # diagram's 40-entity cap, so every one of them is drawn.
        assert drawn_package == {
            f"dev.{ELEMENTARY_SCHEMA}.{name}" for name in package_tables
        }
        assert diagram.elided_entity_count == 0
        assert diagram.excluded.count == 0
        assert related.profiled_count == len(own_tables) + len(package_tables)
        assert any(schema_of(i) == ELEMENTARY_SCHEMA for i in endpoints)
        assert related.excluded.count == 0
        return
    assert not drawn_package
    assert diagram.excluded.reason == "elementary"
    assert diagram.excluded.count == len(package_tables)
    assert any(
        "Elementary" in n and ELEMENTARY_SCHEMA in n and "`explore diagram`" in n
        for n in diagram.notes
    )
    assert related.profiled_count == len(own_tables)
    assert not any(schema_of(i) == ELEMENTARY_SCHEMA for i in endpoints)
    assert related.excluded.reason == "elementary"
    assert related.excluded.count == len(package_tables)
    assert any(
        "Elementary" in n and ELEMENTARY_SCHEMA in n and "`explore relationships`" in n
        for n in related.notes
    )


# --- the install dex init offers (#1464) -------------------------------------------


def _with_install_applied(project: Path, installed: Path) -> Path:
    """``project`` stripped of the package, with the install ``dex init`` offers
    written in its place, then the package installed as ``transform deps``
    would from the lockfile the fixture's installer resolved."""

    from exmergo_dex_core.transform.elementary_install import install_edits

    (project / "packages.yml").unlink()
    (project / "package-lock.yml").unlink()
    shutil.rmtree(project / "dbt_packages")
    authored = yaml.safe_load((project / "dbt_project.yml").read_text("utf-8"))
    authored.pop("models")
    (project / "dbt_project.yml").write_text(
        yaml.safe_dump(authored, sort_keys=False), encoding="utf-8"
    )
    for edit in install_edits(project, "dev"):
        (project / edit.path).write_text(edit.new_content, encoding="utf-8")
    shutil.copy(installed / "package-lock.yml", project / "package-lock.yml")
    shutil.copytree(installed / "dbt_packages", project / "dbt_packages")
    return project


@requires_elementary
def test_the_offered_install_runs_nothing_of_the_package_on_dev(
    tmp_path: Path, installed_elementary: Path
):
    """Both dbt and the resolver read the rendered ``+enabled`` string as a
    boolean per target: parsed for ``dev`` the package and its hooks are
    disabled, and a dev build creates none of its relations; parsed for
    ``prod``, never built, they are back."""

    from exmergo_dex_core.transform.elementary import read
    from exmergo_dex_core.transform.elementary_install import INSTALL_RELEASE

    project = _with_install_applied(
        elementary_project(tmp_path, "a", installed_elementary), installed_elementary
    )
    dev = read(project, _parsed(project, "dev"))
    assert dev.installed and dev.release == INSTALL_RELEASE
    assert (dev.enabled, dev.hooks, dev.materialization) == (False, "disabled", "dbt")

    warehouse = tmp_path / "dev.duckdb"
    before = duckdb_census(warehouse)
    dbt(
        "build",
        "--project-dir",
        str(project),
        "--profiles-dir",
        str(project),
        "--target",
        "dev",
        cwd=project,
        check=False,
    )
    results = json.loads((project / "target" / "run_results.json").read_text("utf-8"))
    assert not [
        r["unique_id"] for r in results["results"] if ".elementary." in r["unique_id"]
    ]
    created = footprint(before, duckdb_census(warehouse))
    assert not [rel for rel in created if rel[0] == ELEMENTARY_SCHEMA]
    assert created  # the project's own models did build

    prod = read(project, _parsed(project, "prod"))
    assert (prod.enabled, prod.hooks) == (True, "run")
    assert not (tmp_path / "prod.duckdb").exists()


# --- the reader's table layouts (#1469) ---------------------------------------------


def _rows(warehouse: Path, columns: str, table: str, where: str = "") -> list[tuple]:
    """``columns`` of one of Elementary's tables, read-only. Every argument is a
    literal in this file, never a value read from the warehouse."""

    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(str(warehouse), read_only=True)
    sql = f"select {columns} from {ELEMENTARY_SCHEMA}.{table} {where}"  # noqa: S608
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def _built_columns(warehouse: Path, table: str) -> list[tuple]:
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(str(warehouse), read_only=True)
    try:
        return con.execute(
            "select column_name, data_type from information_schema.columns "
            "where table_schema = ? and table_name = ? order by ordinal_position",
            [ELEMENTARY_SCHEMA, table],
        ).fetchall()
    finally:
        con.close()


def _dbt_command(project: Path, command: str) -> dict:
    """Run ``command`` and return the run results it wrote."""

    run_results = project / "target" / "run_results.json"
    run_results.unlink(missing_ok=True)
    project_args = ("--project-dir", str(project), "--profiles-dir", str(project))
    log = dbt(command, *project_args, cwd=project, check=False)
    assert run_results.exists(), f"dbt {command} wrote no run results:\n{log}"
    return json.loads(run_results.read_text(encoding="utf-8"))


def _layout_check(warehouse: Path, release: str | None):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.maintain.elementary_layouts import (
        adapter_catalog,
        check_layouts,
    )

    adapter = DuckDBAdapter(warehouse)
    try:
        catalog = adapter_catalog(adapter, f"dev.{ELEMENTARY_SCHEMA}")
        return check_layouts(release, catalog)
    finally:
        adapter.close()


def _built_layout_is_the_recorded_one(warehouse: Path) -> None:
    """Every column the package built, in order and family, is the recorded one."""

    from exmergo_dex_core.maintain.elementary_layouts import layout_for, type_family

    for table, layout in layout_for(CURRENT_VERSION).tables.items():
        built = _built_columns(warehouse, table)
        assert [name for name, _ in built] == [name for name, _ in layout.columns]
        for name, data_type in built:
            assert type_family(data_type) == layout.family(name), (table, name)


def _invocations_read_back(warehouse: Path, ran: dict, tested: dict) -> None:
    invocations = _rows(
        warehouse,
        "invocation_id, command, elementary_version, run_started_at, created_at",
        "dbt_invocations",
    )
    assert {(i, c) for i, c, *_ in invocations} == {
        (ran["metadata"]["invocation_id"], "run"),
        (tested["metadata"]["invocation_id"], "test"),
    }
    for _, _, version, started, created in invocations:
        assert version == CURRENT_VERSION
        # A string at 0.26.1, as the recorded layout says, and an ISO time.
        assert isinstance(started, str)
        assert datetime.fromisoformat(started)
        assert isinstance(created, datetime)


def _results_read_back(warehouse: Path, tested: dict) -> dict[str, str]:
    """Each test's rows against dbt's own result; ``{test_unique_id: id}``."""

    # Run results also hold the package's on-run-start and on-run-end
    # operations, which write no test result.
    statuses = {
        r["unique_id"]: (r["status"], r["failures"])
        for r in tested["results"]
        if r["unique_id"].startswith("test.")
    }
    results = _rows(
        warehouse,
        "id, test_unique_id, invocation_id, status, failures, detected_at",
        "elementary_test_results",
    )
    assert len({row[0] for row in results}) == len(results)
    assert {row[2] for row in results} == {tested["metadata"]["invocation_id"]}
    assert {row[1] for row in results} == set(statuses)
    for _, uid, _, status, failures, detected in results:
        assert isinstance(detected, datetime)
        # Elementary counts its own tests' failures, and marks an anomaly row
        # with none `pass` whatever dbt said (get_normalized_test_status,
        # handle_tests_results.sql:62-76); dbt's status and count hold for the
        # rest. The tests are the root project's, so the name says whose.
        if _node_name(uid).startswith("elementary_"):
            assert status in {statuses[uid][0], "pass"}, uid
        else:
            assert (status, failures) == statuses[uid], uid
    return {uid: result_id for result_id, uid, *_ in results}


def _node_name(unique_id: str) -> str:
    """A test's name: ``test.<project>.<name>.<hash>`` without the rest."""

    return unique_id.split(".")[2]


def _samples_and_metrics_read_back(
    warehouse: Path, result_ids: dict[str, str], sampled_result: str
) -> None:
    # The anomaly test writes every scored bucket here too, unsampled, so only
    # the failing test's rows are counted; each row points at a result.
    samples = _rows(
        warehouse, "elementary_test_results_id, row_index", "test_result_rows"
    )
    assert {result_id for result_id, _ in samples} <= set(result_ids.values())
    assert [i for r, i in samples if r == sampled_result] == [1]

    metrics = _rows(
        warehouse,
        "id, bucket_start, bucket_end, bucket_duration_hours, metric_value",
        "data_monitoring_metrics",
        "where metric_name = 'row_count' and lower(full_table_name) like '%.fct'",
    )
    assert metrics
    assert len({m[0] for m in metrics}) == len(metrics)
    for _, start, end, hours, value in metrics:
        assert hours == 24
        assert end - start == timedelta(hours=24)
        assert value >= 0


def _changed_layout_refuses(tmp_path: Path, warehouse: Path) -> None:
    """The other arm, on a copy of the same warehouse: a layout it does not know."""

    from exmergo_dex_core.maintain.elementary_layouts import ElementaryLayoutError

    changed = tmp_path / "changed" / "dev.duckdb"
    changed.parent.mkdir()
    shutil.copy(warehouse, changed)
    _execute(
        changed,
        f"alter table {ELEMENTARY_SCHEMA}.dbt_invocations drop column created_at",
        f"alter table {ELEMENTARY_SCHEMA}.elementary_test_results "
        "alter detected_at type varchar",
    )
    with pytest.raises(ElementaryLayoutError) as caught:
        _layout_check(changed, CURRENT_VERSION)
    assert [(p.code, p.table, p.column) for p in caught.value.problems] == [
        ("elementary_column_retyped", "elementary_test_results", "detected_at"),
        ("elementary_column_missing", "dbt_invocations", "created_at"),
    ]


@requires_elementary
def test_the_reader_s_layouts_hold_on_the_fixture_and_its_rows_read_back(
    tmp_path: Path, installed_elementary: Path
):
    """#1469 at 0.26.1, on variant a, where Elementary's materialization handles
    the tests. One duplicated key makes the grain's ``unique`` test fail on one
    value, with its sampling switch removed so the sample is written. The
    catalog check passes on what the package built, the built layout is the
    recorded one column for column, and each table reads back to what the two
    runs did. A copy with one column dropped and one retyped refuses."""

    # Imported before any dbt run, so a reader that is absent fails here.
    from exmergo_dex_core.maintain.elementary_layouts import READER_RELEASES
    from exmergo_dex_core.transform.elementary import read

    assert CURRENT_VERSION in READER_RELEASES
    project = elementary_project(tmp_path, "a", installed_elementary)
    warehouse = tmp_path / "dev.duckdb"
    _execute(
        warehouse,
        "insert into main.raw_orders select * from main.raw_orders where id = 1",
    )
    _strip_sampling_switch(project)
    ran = _dbt_command(project, "run")
    tested = _dbt_command(project, "test")
    [unique] = [
        r for r in tested["results"] if _node_name(r["unique_id"]) == "unique_fct_id"
    ]
    assert (unique["status"], unique["failures"]) == ("fail", 1)

    manifest = json.loads((project / "target" / "manifest.json").read_text("utf-8"))
    check = _layout_check(warehouse, read(project, manifest).release)
    assert check.release == CURRENT_VERSION
    _built_layout_is_the_recorded_one(warehouse)
    _invocations_read_back(warehouse, ran, tested)
    result_ids = _results_read_back(warehouse, tested)
    _samples_and_metrics_read_back(
        warehouse, result_ids, result_ids[unique["unique_id"]]
    )
    _changed_layout_refuses(tmp_path, warehouse)
    assert not (tmp_path / "prod.duckdb").exists()


# --- the incident reader (#1471) --------------------------------------------------

#: dbt's test statuses as the reader maps them, the same mapping as #1468's.
_READER_OUTCOMES = {
    "pass": "good",
    "fail": "bad",
    "error": "bad",
    "warn": "bad",
    "skipped": "unobserved",
}


def _claims(project: Path) -> dict[str, str]:
    """Each test's claim id, from the manifest the last command wrote."""

    manifest = json.loads((project / "target" / "manifest.json").read_text("utf-8"))
    claims = {}
    for unique_id, node in manifest["nodes"].items():
        claim = (node.get("config", {}).get("meta", {}).get("dex") or {}).get("claim")
        if unique_id.startswith("test.") and claim:
            claims[unique_id] = claim
    return claims


@requires_elementary
@pytest.mark.parametrize("variant", ["a", "b"])
def test_the_incident_reader_reads_each_run_the_package_recorded(
    tmp_path: Path, installed_elementary: Path, variant: str
):
    """#1471 at 0.26.1. Variant a runs the tests through Elementary's
    materialization and b through dbt's, and both runs are observed. One
    ``dbt run`` and two ``dbt test`` give three runs in start order, one
    sequence each. Every test dbt ran in a test run is one observation per
    signal with dbt's outcome, the ``dbt run`` observes nothing, and no
    statement the reader sent reads a sampled row."""

    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.maintain.elementary_incidents import (
        SOURCE,
        plan_read,
        read_elementary,
    )
    from exmergo_dex_core.maintain.incidents import fold_incidents
    from exmergo_dex_core.transform.elementary import read

    project = elementary_project(tmp_path, variant, installed_elementary)
    warehouse = tmp_path / "dev.duckdb"
    _execute(
        warehouse,
        "insert into main.raw_orders select * from main.raw_orders where id = 1",
    )
    runs = [_dbt_command(project, command) for command in ("run", "test", "test")]
    manifest = json.loads((project / "target" / "manifest.json").read_text("utf-8"))
    release = read(project, manifest).release
    claims = _claims(project)

    engine = DexEngine(connector="duckdb", path=str(warehouse))
    plan = plan_read(engine, f"dev.{ELEMENTARY_SCHEMA}", release)
    first = read_elementary(engine, plan, claims=claims)
    assert first.first_read
    assert first.profile_estimate == 0.0
    assert [ref.run for ref in first.history.runs] == [
        r["metadata"]["invocation_id"] for r in runs
    ]
    assert [ref.sequence for ref in first.history.runs] == [1, 2, 3]
    assert first.measure.results_without_invocation == 0
    assert first.duplicate_ids == 0

    ran = runs[0]["metadata"]["invocation_id"]
    assert not [o for o in first.observations if o.run == ran]
    for tested in runs[1:]:
        invocation = tested["metadata"]["invocation_id"]
        held = [o for o in first.observations if o.run == invocation]
        for result in tested["results"]:
            uid = result["unique_id"]
            if not uid.startswith("test."):
                continue
            mine = [o for o in held if o.test == uid]
            assert mine, (variant, uid)
            assert {o.source for o in mine} == {SOURCE}
            if "anomalies" not in uid:
                [only] = mine
                assert only.signal.column is None and only.signal.metric is None
                assert only.outcome == _READER_OUTCOMES[result["status"]], uid

    fold = fold_incidents(first.observations, sources=[first.history])
    unique = [
        i
        for i in fold.incidents
        if any(_node_name(t) == "unique_fct_id" for t in i.tests)
    ]
    assert [i.state for i in unique] == ["open"]

    second = read_elementary(engine, plan, claims=claims)
    assert (second.first_read, second.profile_estimate) == (False, None)
    assert second.observations == first.observations
    for entry in engine.store._queries:
        sql = entry["sql"].lower()
        for column in ("result_rows", "test_results_description", "test_params"):
            assert column not in sql, (column, entry["decision"])
    assert not (tmp_path / "prod.duckdb").exists()


# --- an Elementary upgrade, read by maintain check (#1447) ----------------------

#: The axes ``maintain check`` sweeps on a free connector beside a dbt project.
CHECK_AXES = ("grain", "schema", "semantic", "volume")

#: What the warehouse baseline was pinned from. ``map`` is a default ``explore
#: map``, which keeps the package's tables in the cache as inventory entries
#: (#1311); ``map_included`` maps with ``include_elementary`` and so profiles
#: them; ``metadata`` is a snapshot taken with no cache at all, which captures
#: every relation's columns, the package's included. The last two are the arms
#: that can see a column the upgrade adds to one of the package's tables.
BASELINES = ("map", "map_included", "metadata")

#: What happens between the snapshot and the check. ``upgrade`` moves the
#: package from the oldest release DuckDB builds to the current one and changes
#: nothing the project authored; ``upgrade_and_rename`` also renames one column
#: of a project model, the positive control; ``rerun`` rebuilds at the same
#: release, so drift it shares with ``upgrade`` is a run's and not the upgrade's.
CHANGES = ("upgrade", "upgrade_and_rename", "rerun")

FCT = "dev.main.fct"
RENAMED = ("band", "size_band")

#: One finding as the reading lists it: code, identifier, column.
Seen = tuple[str, str | None, str | None]


def _owned_by_package(finding) -> bool:
    """A finding on a relation in the schema Elementary's models build into.

    Anything else is the project's, a finding with no relation included, so a
    package file the project view read as its own counts against the project."""

    parts = (finding.identifier or "").split(".")
    return len(parts) >= 2 and parts[-2] == ELEMENTARY_SCHEMA


def _reading(result) -> dict[str, dict[str, list[Seen]]]:
    """Each axis's findings, split into the project's and the package's."""

    reading: dict[str, dict[str, list[Seen]]] = {}
    for axis in CHECK_AXES:
        sides: dict[str, list[Seen]] = {"project": [], "package": []}
        for finding in result.by_axis[axis].findings:
            side = "package" if _owned_by_package(finding) else "project"
            sides[side].append((finding.code, finding.identifier, finding.column))
        reading[axis] = {side: sorted(seen, key=str) for side, seen in sides.items()}
    return reading


def _move_package(project: Path, installed: Path) -> None:
    """Install the release ``installed`` holds in place of the project's, as
    editing the pin and running ``dbt deps`` would. No other file changes."""

    for name in ("packages.yml", "package-lock.yml"):
        shutil.copy(installed / name, project / name)
    shutil.rmtree(project / "dbt_packages")
    shutil.copytree(installed / "dbt_packages", project / "dbt_packages")


def _rename_column(project: Path) -> None:
    """Rename ``band`` on ``fct``, in its SQL and in its schema file."""

    old, new = RENAMED
    sql = project / "models" / "fct.sql"
    text = sql.read_text("utf-8")
    assert text.count(f"as {old}\n") == 1
    sql.write_text(text.replace(f"as {old}\n", f"as {new}\n"), "utf-8")
    schema = project / "models" / "schema.yml"
    parsed = yaml.safe_load(schema.read_text("utf-8"))
    [fct] = [m for m in parsed["models"] if m["name"] == "fct"]
    [column] = [c for c in fct["columns"] if c["name"] == old]
    column["name"] = new
    schema.write_text(yaml.safe_dump(parsed, sort_keys=False), "utf-8")


def _models_built(run_results: dict) -> None:
    """Every model the run attempted built, the package's included."""

    models = {
        r["unique_id"]: r["status"]
        for r in run_results["results"]
        if r["unique_id"].startswith("model.")
    }
    assert any(uid.startswith("model.elementary.") for uid in models), models
    assert {uid: s for uid, s in models.items() if s != "success"} == {}


@dataclass
class UpgradeRun:
    """One arm: the snapshot it pinned and what ``maintain check`` then read,
    by default and with ``include_elementary`` (#1613)."""

    snapshot: dict
    reading: dict[str, dict[str, list[Seen]]]
    reading_included: dict[str, dict[str, list[Seen]]]
    excluded: dict

    def pinned(self, identifier: str) -> dict | None:
        for dataset in self.snapshot["warehouse"]["datasets"]:
            if dataset["identifier"] == identifier:
                return dataset
        return None

    def package_datasets(self) -> list[dict]:
        """What the snapshot pinned of the package's tables."""

        out = []
        for dataset in self.snapshot["warehouse"]["datasets"]:
            parts = dataset["identifier"].split(".")
            if len(parts) >= 2 and parts[-2] == ELEMENTARY_SCHEMA:
                out.append(dataset)
        return out


def _upgrade_run(
    root: Path, installs: Callable[[str], Path], baseline: str, change: str
) -> UpgradeRun:
    project = elementary_project(root, "a", installs(OLDEST_DUCKDB_VERSION))
    warehouse = root / "dev.duckdb"
    _models_built(_dbt_command(project, "build"))

    with _engine(project, path=str(warehouse)) as engine:
        if baseline == "map":
            engine.map(full=True)
        elif baseline == "map_included":
            engine.map(include_elementary=True, full=True)
            # The package's tables can crowd the project's out of the map, so
            # the mart the control renames a column of is profiled by name.
            engine.profile(FCT)
        engine.snapshot()
    snapshot = json.loads((root / ".dex" / "snapshot.json").read_text("utf-8"))
    pinned_from = "metadata" if baseline == "metadata" else "cache"
    assert snapshot["warehouse_from"] == pinned_from

    if change in ("upgrade", "upgrade_and_rename"):
        _move_package(project, installs(CURRENT_VERSION))
        own = yaml.safe_load(_installed_project_file(project).read_text("utf-8"))
        assert own["version"] == CURRENT_VERSION
    if change == "upgrade_and_rename":
        _rename_column(project)
    # Elementary's `schema_changes` test fails on the renamed column, which is
    # the package working; the models are what the check reads.
    _models_built(_dbt_command(project, "build"))

    with _engine(project, path=str(warehouse)) as engine:
        result = engine.check()
        included = engine.check(include_elementary=True)
    assert set(result.by_axis) == set(CHECK_AXES), sorted(result.by_axis)
    assert set(included.by_axis) == set(CHECK_AXES), sorted(included.by_axis)
    assert result.excluded is not None and included.excluded is not None
    assert included.excluded.count == 0
    return UpgradeRun(
        snapshot=snapshot,
        reading=_reading(result),
        reading_included=_reading(included),
        excluded=result.excluded.model_dump(mode="json"),
    )


@pytest.fixture(scope="session")
def upgrade_runs(
    tmp_path_factory: pytest.TempPathFactory,
    elementary_installs: Callable[[str], Path],
) -> Callable[[str, str], UpgradeRun]:
    """``run(baseline, change)``: one arm, built once a session, since the
    project-side and the package-side cases read the same run."""

    # An arm that failed is kept failed, so each case reading it fails at once
    # rather than building it again.
    done: dict[tuple[str, str], UpgradeRun | BaseException] = {}

    def run(baseline: str, change: str) -> UpgradeRun:
        if change not in CHANGES or baseline not in BASELINES:
            raise ValueError(f"no arm {(baseline, change)!r}")
        if (baseline, change) not in done:
            root = tmp_path_factory.mktemp(f"upgrade-{baseline}-{change}")
            try:
                done[baseline, change] = _upgrade_run(
                    root, elementary_installs, baseline, change
                )
            except (Exception, pytest.fail.Exception) as exc:
                done[baseline, change] = exc
        held = done[baseline, change]
        if isinstance(held, BaseException):
            raise held
        return held

    return run


def _nothing_on(axes: Iterable[str]) -> dict[str, list[Seen]]:
    return {axis: [] for axis in axes}


def _sees_the_package_s_columns(run: UpgradeRun, baseline: str) -> None:
    """Every arm pinned the package's tables, and the arms built to see a
    column the upgrade changes pinned their columns."""

    pinned = run.package_datasets()
    assert pinned, f"the {baseline} baseline pinned none of the package's tables"
    if baseline in ("map_included", "metadata"):
        assert any(dataset["columns"] for dataset in pinned), (
            f"the {baseline} baseline pinned no column of the package's tables, "
            "so it cannot see a column the upgrade adds to one"
        )


@requires_elementary
@pytest.mark.parametrize("baseline", BASELINES)
def test_an_elementary_upgrade_reports_no_project_drift_on_any_axis(
    upgrade_runs: Callable[[str, str], UpgradeRun], baseline: str
):
    """#1447's first acceptance: the package moves from 0.23.0 to 0.26.1 with no
    change to the project's own files, and no axis of ``maintain check``
    reports a finding on anything the project owns."""

    run = upgrade_runs(baseline, "upgrade")

    _sees_the_package_s_columns(run, baseline)
    project = {axis: sides["project"] for axis, sides in run.reading.items()}
    assert project == _nothing_on(CHECK_AXES), run.reading


@requires_elementary
@pytest.mark.parametrize("baseline", BASELINES)
def test_a_column_renamed_beside_the_upgrade_is_reported(
    upgrade_runs: Callable[[str, str], UpgradeRun], baseline: str
):
    """#1447's second acceptance, the positive control: the same upgrade with
    ``band`` renamed on ``fct``. The schema axis reports the model's file
    changing and the column leaving and arriving on the built relation, and
    nothing else on the project's side; the other axes report nothing there."""

    run = upgrade_runs(baseline, "upgrade_and_rename")
    old, new = RENAMED

    pinned = run.pinned(FCT)
    assert pinned is not None, f"{FCT} is not in the snapshot"
    assert pinned["columns"], f"{FCT} was pinned with no columns"
    assert set(run.reading["schema"]["project"]) == {
        ("model_changed", "fct", None),
        ("column_dropped", FCT, old),
        ("column_added", FCT, new),
        ("possible_rename", FCT, new),
    }, run.reading
    others = {
        axis: sides["project"]
        for axis, sides in run.reading.items()
        if axis != "schema"
    }
    assert others == _nothing_on(set(CHECK_AXES) - {"schema"}), run.reading


# What ``maintain check --include-elementary`` reports on the package's own
# relations, as the fixture read it on 2026-11-24 (0.23.0 to 0.26.1, DuckDB),
# when that was the default reading. #1590 ruled it left out by default; #1613
# did that, and these stay what the flag brings back. Every table named here is
# in ELEMENTARY_SCHEMA.

#: Package tables with no rows on the fixture: ``no_rows`` on the grain axis.
PACKAGE_EMPTY_TABLES = (
    "alerts_anomaly_detection",
    "alerts_dbt_models",
    "alerts_dbt_source_freshness",
    "alerts_dbt_tests",
    "alerts_schema_changes",
    "dbt_exposures",
    "dbt_groups",
    "dbt_metrics",
    "dbt_seeds",
    "dbt_snapshots",
    "dbt_source_freshness_results",
    "dbt_sources",
    "job_run_results",
    "seed_run_results",
    "snapshot_run_results",
)

#: Package columns NULL on every row: ``fully_null_column`` on the grain axis.
#: ``dbt_run_results.rows_affected`` is not one: dbt-duckdb reports it from 1.12.0.
PACKAGE_NULL_COLUMNS = (
    ("anomaly_threshold_sensitivity", "column_name"),
    ("data_monitoring_metrics", "column_name"),
    ("data_monitoring_metrics", "dimension"),
    ("data_monitoring_metrics", "dimension_value"),
    ("data_monitoring_metrics", "source_value"),
    ("dbt_invocations", "account_id"),
    ("dbt_invocations", "cause"),
    ("dbt_invocations", "cause_category"),
    ("dbt_invocations", "dbt_user"),
    ("dbt_invocations", "env"),
    ("dbt_invocations", "env_id"),
    ("dbt_invocations", "git_sha"),
    ("dbt_invocations", "job_id"),
    ("dbt_invocations", "job_name"),
    ("dbt_invocations", "job_run_id"),
    ("dbt_invocations", "job_run_url"),
    ("dbt_invocations", "job_url"),
    ("dbt_invocations", "orchestrator"),
    ("dbt_invocations", "project_id"),
    ("dbt_invocations", "pull_request_id"),
    ("dbt_invocations", "yaml_selector"),
    ("dbt_models", "group_name"),
    ("dbt_run_results", "group_name"),
    ("dbt_run_results", "query_id"),
    ("dbt_tests", "group_name"),
    ("elementary_test_results", "other"),
    ("elementary_test_results", "result_rows"),
    ("metrics_anomaly_score", "column_name"),
    ("metrics_anomaly_score", "dimension"),
    ("metrics_anomaly_score", "dimension_value"),
    ("model_run_results", "group_name"),
    ("model_run_results", "query_id"),
    ("monitors_runs", "column_name"),
)

#: Package tables on which a profiled baseline pinned a candidate key that a
#: second run's rows leave repeated: ``key_lost_uniqueness``, on
#: ``map_included`` only, since only a profile pins candidate keys. Pinned by
#: table and not by column: which columns a profile found unique varies from
#: run to run (box run 3 read a different set on two runs in five), while the
#: tables are the ones the run appends to, so they lose a key on every run.
PACKAGE_KEYS_LOST_ON = (
    "anomaly_threshold_sensitivity",
    "data_monitoring_metrics",
    "dbt_invocations",
    "dbt_run_results",
    "elementary_test_results",
    "metrics_anomaly_score",
    "model_run_results",
    "schema_columns_snapshot",
    "test_result_rows",
)

#: Package tables whose row count moved: ``row_count_changed`` on the volume
#: axis. The set differs with where the baseline's counts came from: the
#: default map's inventory entries, or a profile or the snapshot's own metadata.
PACKAGE_COUNTS_MOVED_MAP = (
    "data_monitoring_metrics",
    "dbt_invocations",
    "dbt_run_results",
    "dbt_tests",
    "elementary_test_results",
    "schema_columns_snapshot",
    "test_result_rows",
)

PACKAGE_COUNTS_MOVED_PROFILED = (
    "anomaly_threshold_sensitivity",
    "data_monitoring_metrics",
    "dbt_invocations",
    "dbt_run_results",
    "elementary_test_results",
    "metrics_anomaly_score",
    "model_run_results",
    "schema_columns_snapshot",
    "test_result_rows",
)

#: The one finding the upgrade adds that a rebuild at 0.23.0 does not: 0.26.1
#: adds ``created_at`` to ``model_run_results``. Seen only by a baseline that
#: pinned the package's columns.
PACKAGE_UPGRADE_ONLY: tuple[Seen, ...] = (
    ("column_added", f"dev.{ELEMENTARY_SCHEMA}.model_run_results", "created_at"),
)

#: What a rebuild at 0.23.0 reports that the upgrade does not: the package's
#: ``dbt_models`` table leaves ``incremental_strategy`` mostly NULL. (A second
#: invocation at the same release also repeats ``elementary_version`` on
#: ``dbt_invocations``, a table already in ``PACKAGE_KEYS_LOST_ON``.)
PACKAGE_RERUN_ONLY_NULLS: Seen = (
    "mostly_null_column",
    f"dev.{ELEMENTARY_SCHEMA}.dbt_models",
    "incremental_strategy",
)


#: Finding codes pinned by relation alone: the column is dropped from both
#: sides before they are compared.
PINNED_BY_RELATION = frozenset({"key_lost_uniqueness"})


def _as_pinned(seen: Iterable[Seen]) -> set[Seen]:
    return {
        (code, identifier, None if code in PINNED_BY_RELATION else column)
        for code, identifier, column in seen
    }


def _package_reading_today(baseline: str, change: str) -> dict[str, set[Seen]]:
    """The package-side reading the box took for one arm, per axis, in the
    shape ``_as_pinned`` gives it."""

    def rel(table: str) -> str:
        return f"dev.{ELEMENTARY_SCHEMA}.{table}"

    grain: set[Seen] = {("no_rows", rel(t), None) for t in PACKAGE_EMPTY_TABLES}
    grain |= {("fully_null_column", rel(t), c) for t, c in PACKAGE_NULL_COLUMNS}
    if baseline == "map_included":
        grain |= {("key_lost_uniqueness", rel(t), None) for t in PACKAGE_KEYS_LOST_ON}
    if change == "rerun":
        grain.add(PACKAGE_RERUN_ONLY_NULLS)
    counted = (
        PACKAGE_COUNTS_MOVED_MAP if baseline == "map" else PACKAGE_COUNTS_MOVED_PROFILED
    )
    upgrade_only = change == "upgrade" and baseline != "map"
    return {
        "grain": grain,
        "schema": set(PACKAGE_UPGRADE_ONLY) if upgrade_only else set(),
        "semantic": set(),
        "volume": {("row_count_changed", rel(t), None) for t in counted},
    }


@requires_elementary
@pytest.mark.parametrize("change", ["upgrade", "rerun"])
@pytest.mark.parametrize("baseline", BASELINES)
def test_maintain_check_leaves_the_package_s_own_relations_out(
    upgrade_runs: Callable[[str, str], UpgradeRun], baseline: str, change: str
):
    """#1613, as #1590 ruled: by default ``maintain check`` reports nothing on
    the package's own relations, on any axis, on the upgrade or a rebuild, and
    ``data.excluded`` counts every one it left out, each in the package's
    schema. The arm that breaks it is the next case."""

    run = upgrade_runs(baseline, change)

    _sees_the_package_s_columns(run, baseline)
    package = {axis: sides["package"] for axis, sides in run.reading.items()}
    assert package == _nothing_on(CHECK_AXES), run.reading
    excluded = run.excluded
    assert excluded["reason"] == "elementary"
    assert excluded["count"] >= len(run.package_datasets()), excluded
    assert [n["namespace"] for n in excluded["by_namespace"]] == [
        f"dev.{ELEMENTARY_SCHEMA}"
    ], excluded
    assert all(
        identifier.split(".")[-2] == ELEMENTARY_SCHEMA
        for identifier in excluded["objects"]
    ), excluded


@requires_elementary
@pytest.mark.parametrize("change", ["upgrade", "rerun"])
@pytest.mark.parametrize("baseline", BASELINES)
def test_maintain_check_include_elementary_reports_the_package_s_own_relations(
    upgrade_runs: Callable[[str, str], UpgradeRun], baseline: str, change: str
):
    """The same arms with ``--include-elementary``: the package-side reading
    #1575 pinned, unchanged. Volume and grain report on a rebuild at the same
    release as much as on the upgrade, since every run appends to the package's
    run history and the null survey reads every pinned table; the upgrade
    itself adds one column on the schema axis, so an upgrade's schema change
    stays reachable. A lost key is pinned by its table, not its column (see
    ``PACKAGE_KEYS_LOST_ON``). The project side reads as it does by default."""

    run = upgrade_runs(baseline, change)

    _sees_the_package_s_columns(run, baseline)
    package = {
        axis: _as_pinned(sides["package"])
        for axis, sides in run.reading_included.items()
    }
    expected = _package_reading_today(baseline, change)
    moved = {
        axis: {
            "not_reported": sorted(expected[axis] - package[axis], key=str),
            "newly_reported": sorted(package[axis] - expected[axis], key=str),
        }
        for axis in CHECK_AXES
        if package[axis] != expected[axis]
    }
    # The columns behind each relation-level finding ride in the message, so a
    # run that fails says which of them it read.
    by_column = sorted(
        (code, identifier, column)
        for code, identifier, column in run.reading_included["grain"]["package"]
        if code in PINNED_BY_RELATION
    )
    assert moved == {}, (
        f"the package-side reading moved ({baseline}, {change}): {moved}; "
        f"read by column: {by_column}"
    )
    project = {axis: sides["project"] for axis, sides in run.reading.items()}
    project_included = {
        axis: sides["project"] for axis, sides in run.reading_included.items()
    }
    assert project_included == project, (project, project_included)


# --- the monitors Dex writes, against the real package (#1663) --------------------


@pytest.fixture(scope="session")
def monitored(
    tmp_path_factory: pytest.TempPathFactory,
    elementary_installs: Callable[[str], Path],
) -> Callable[[str], MonitoredBuild]:
    """``build(version)``: the monitored model, written and built once a session
    per release, for every row's test to read."""

    cache: dict[str, MonitoredBuild] = {}

    def build(version: str) -> MonitoredBuild:
        if version not in cache:
            tmp_path = tmp_path_factory.mktemp(f"monitored-{version}")
            cache[version] = build_monitored(tmp_path, elementary_installs(version))
        return cache[version]

    return build


@requires_elementary
@pytest.mark.parametrize("row", sorted(MONITOR_ROWS))
@pytest.mark.parametrize("version", VERSIONS)
def test_each_anomaly_row_dex_writes_builds_against_the_real_package(
    monitored: Callable[[str], MonitoredBuild], version: str, row: str
):
    check_monitor_row(monitored(version), row)


@requires_elementary
@pytest.mark.parametrize("version", VERSIONS)
def test_the_deadline_row_builds_where_the_release_ships_it_and_is_withheld_below(
    monitored: Callable[[str], MonitoredBuild], version: str
):
    check_sla_row(monitored(version))


@requires_elementary
@pytest.mark.parametrize("version", VERSIONS)
def test_every_monitor_dex_writes_measures_under_the_population_filter(
    monitored: Callable[[str], MonitoredBuild], version: str
):
    check_where_row(monitored(version))
