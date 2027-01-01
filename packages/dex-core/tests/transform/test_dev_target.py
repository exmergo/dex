"""The dev-target preflight: config that looks live is live, or says so.

Drift (`.dex/config.yml` edited after `transform init` rendered `profiles.yml`)
and absence (a dev database dbt cannot create for itself) are both refusals, both
free, and both happen before the cost gate. The drift half needs no connection at
all, which is why most of this file is pure.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from exmergo_dex_core.config import (
    DexConfig,
    DuckDBTarget,
    SnowflakeTarget,
)
from exmergo_dex_core.transform import dev_target


def _write_profile(project: Path, output: str, target: str = "dev") -> None:
    (project / "profiles.yml").write_text(
        f"dex_test:\n  target: {target}\n  outputs:\n    {target}:\n{output}",
        encoding="utf-8",
    )


def _snowflake_profile(project: Path, **overrides: str) -> None:
    fields = {
        "type": "snowflake",
        "account": "ORG-ACCT",
        "user": "DEX",
        "warehouse": "DEX_WH",
        "database": "DBT_DEV",
        "schema": "DBT_DEV",
        # Quoted exactly as `transform init` renders it: unquoted Jinja is not
        # valid YAML, for dex or for dbt.
        "password": "'{{ env_var(''SNOWFLAKE_PASSWORD'') }}'",
        **overrides,
    }
    _write_profile(project, "".join(f"      {k}: {v}\n" for k, v in fields.items()))


def _snowflake_config(**overrides) -> DexConfig:
    fields = {"warehouse": "DEX_WH", "dev_database": "DBT_DEV", "dev_schema": "DBT_DEV"}
    fields.update(overrides)
    return DexConfig(connector="snowflake", snowflake=SnowflakeTarget(**fields))


@pytest.fixture(autouse=True)
def no_warehouse(monkeypatch):
    """No connection reachable by default, so the drift half is exercised alone
    and no unit test can wander onto a real account. Tests that need a warehouse
    replace this with a fake adapter."""

    def unreachable(**_kwargs):
        raise RuntimeError("no connection discovered")

    monkeypatch.setattr("exmergo_dex_core.connect.open_adapter", unreachable)


# --- drift: config and profile must agree ------------------------------------------


def test_retargeted_dev_database_is_refused_naming_both_values(
    dbt_project_dir: Path, tmp_path: Path
):
    """The field report: edit `snowflake.dev_database`, get a green build against
    the old database. Now it refuses, and the message names both sides."""

    _snowflake_profile(dbt_project_dir)
    config = _snowflake_config(dev_database="DBT_DEV_DOES_NOT_EXIST")

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert "snowflake.dev_database: DBT_DEV_DOES_NOT_EXIST" in message
    assert "profiles.yml dev.database: DBT_DEV" in message
    assert ".dex/config.yml" in message and "analytics/profiles.yml" in message


def test_matching_config_and_profile_pass(dbt_project_dir: Path, tmp_path: Path):
    _snowflake_profile(dbt_project_dir)
    # No connection is configured, so the existence half degrades to a note.
    warnings = dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path)
    assert all("disagree" not in w for w in warnings)


def test_snowflake_identifier_case_is_not_drift(dbt_project_dir: Path, tmp_path: Path):
    _snowflake_profile(dbt_project_dir, database="DBT_DEV")
    config = _snowflake_config(dev_database="dbt_dev")
    dev_target.check(dbt_project_dir, "dev", config, tmp_path)


def test_a_drifted_warehouse_is_refused(dbt_project_dir: Path, tmp_path: Path):
    _snowflake_profile(dbt_project_dir, warehouse="DEX_WH")
    config = _snowflake_config(warehouse="BIG_WH")
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert "snowflake.warehouse: BIG_WH" in str(exc.value)


def test_an_unset_config_field_is_not_drift(dbt_project_dir: Path, tmp_path: Path):
    """A field the user never set was never a claim about the dev target, so a
    profile that names something there cannot have drifted away from it."""

    _snowflake_profile(dbt_project_dir, schema="ANALYTICS_DEV")
    config = DexConfig(
        connector="snowflake",
        snowflake=SnowflakeTarget(warehouse="DEX_WH", dev_database="DBT_DEV"),
    )
    dev_target.check(dbt_project_dir, "dev", config, tmp_path)


def test_a_switched_connector_is_refused(dbt_project_dir: Path, tmp_path: Path):
    """The shared fixture renders a duckdb profile; config says snowflake."""

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path)
    message = str(exc.value)
    assert "disagree about the connector" in message
    assert "connector: snowflake" in message
    assert "type: duckdb" in message


def test_an_unreadable_profile_is_not_a_refusal(tmp_path: Path):
    """Absence of evidence stays absence of evidence: a project dex cannot read
    is dbt's problem to report, not a preflight refusal."""

    warnings = dev_target.check(tmp_path, "dev", _snowflake_config(), tmp_path)
    assert all("disagree" not in w for w in warnings)


def test_a_malformed_profile_is_not_a_refusal(dbt_project_dir: Path, tmp_path: Path):
    """Unquoted Jinja is invalid YAML. dbt will say so; the preflight must not
    crash with a parser traceback on the way there."""

    _write_profile(dbt_project_dir, "      password: {{ env_var('X') }}\n")
    warnings = dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path)
    assert all("disagree" not in w for w in warnings)


def test_drift_message_never_carries_a_credential(
    dbt_project_dir: Path, tmp_path: Path
):
    """The profile holds a password reference, a user, and an account. Only
    namespace identifiers may reach the message that goes into the envelope."""

    _snowflake_profile(dbt_project_dir)
    config = _snowflake_config(dev_database="OTHER_DB")
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    for secret in ("password", "SNOWFLAKE_PASSWORD", "ORG-ACCT", "user"):
        assert secret not in message


# --- existence: duckdb keeps the behavior it always had -----------------------------


def test_duckdb_missing_file_with_sources_refuses(
    dbt_project_dir: Path, tmp_path: Path
):
    (dbt_project_dir / "models" / "staging" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n      - name: customers\n",
        encoding="utf-8",
    )
    config = DexConfig(connector="duckdb")
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert "seed" in str(exc.value)


def test_duckdb_missing_file_without_sources_only_warns(
    dbt_project_dir: Path, tmp_path: Path
):
    warnings = dev_target.check(
        dbt_project_dir, "dev", DexConfig(connector="duckdb"), tmp_path
    )
    assert len(warnings) == 1
    assert "dbt will create an empty one" in warnings[0]


def test_duckdb_path_drift_is_refused(dbt_project_dir: Path, tmp_path: Path):
    config = DexConfig(
        connector="duckdb", duckdb=DuckDBTarget(path="/elsewhere.duckdb")
    )
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert "duckdb.path: /elsewhere.duckdb" in str(exc.value)


def test_env_var_in_duckdb_path_matching_resolves_and_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    target_path = tmp_path / "dev.duckdb"
    monkeypatch.setenv("THINGS_DUCKDB_PATH", str(target_path))
    _write_profile(
        dbt_project_dir,
        "      type: duckdb\n      path: \"{{ env_var('THINGS_DUCKDB_PATH') }}\"\n",
    )
    config = DexConfig(
        connector="duckdb",
        duckdb=DuckDBTarget(path=str(target_path)),
    )
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert all("disagree" not in w for w in warnings)


def test_env_var_in_duckdb_path_mismatch_refuses_naming_resolved_value(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    monkeypatch.setenv("THINGS_DUCKDB_PATH", str(tmp_path / "other.duckdb"))
    _write_profile(
        dbt_project_dir,
        "      type: duckdb\n      path: \"{{ env_var('THINGS_DUCKDB_PATH') }}\"\n",
    )
    config = DexConfig(
        connector="duckdb",
        duckdb=DuckDBTarget(path=str(tmp_path / "dev.duckdb")),
    )
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert f"duckdb.path: {tmp_path / 'dev.duckdb'}" in message
    assert f"profiles.yml dev.path: {tmp_path / 'other.duckdb'}" in message
    assert "{{" not in message


def test_env_var_with_default_in_snowflake_database(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    monkeypatch.delenv("DEV_DATABASE", raising=False)
    _snowflake_profile(
        dbt_project_dir, database="\"{{ env_var('DEV_DATABASE', 'DBT_DEV') }}\""
    )
    config = _snowflake_config(dev_database="DBT_DEV")
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert all("disagree" not in w for w in warnings)

    # When env var is explicitly set, it overrides the default:
    monkeypatch.setenv("DEV_DATABASE", "OVERRIDDEN_DB")
    config2 = _snowflake_config(dev_database="OVERRIDDEN_DB")
    warnings2 = dev_target.check(dbt_project_dir, "dev", config2, tmp_path)
    assert all("disagree" not in w for w in warnings2)


def test_env_var_in_snowflake_database_mismatch_refuses_naming_resolved_value(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    monkeypatch.setenv("DEV_DATABASE", "OTHER_DB")
    _snowflake_profile(dbt_project_dir, database="\"{{ env_var('DEV_DATABASE') }}\"")
    config = _snowflake_config(dev_database="DBT_DEV")
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert "snowflake.dev_database: DBT_DEV" in message
    assert "profiles.yml dev.database: OTHER_DB" in message
    assert "{{" not in message


def test_unresolvable_template_in_profile_only_warns_and_does_not_refuse(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    monkeypatch.delenv("UNSET_DB_VAR", raising=False)
    # Unset env_var with no default:
    _snowflake_profile(dbt_project_dir, database="\"{{ env_var('UNSET_DB_VAR') }}\"")
    config = _snowflake_config(dev_database="DBT_DEV")
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert any("could not resolve" in w and "database" in w for w in warnings)

    # Non-env_var Jinja expression:
    _snowflake_profile(dbt_project_dir, database='"{{ custom_macro() }}"')
    warnings2 = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert any("could not resolve" in w and "database" in w for w in warnings2)


def test_issue_577_reproduction_builds(tmp_path: Path, monkeypatch):
    """The reproduction from #577: path templated through env_var builds cleanly
    when the variable resolves to what config specifies."""
    from exmergo_dex_core import DexEngine

    repo = tmp_path / "repo"
    repo.mkdir()
    (repo / "dbt_project.yml").write_text(
        'name: things\nversion: "1.0"\nprofile: things\n'
    )
    (repo / "models").mkdir()
    (repo / "models" / "things.sql").write_text("select 1 as id\n")
    (repo / "profiles.yml").write_text(
        "things:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        "      path: \"{{ env_var('THINGS_DUCKDB_PATH') }}\"\n"
    )
    (repo / ".dex").mkdir()
    target_db = repo / "dev.duckdb"
    (repo / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {target_db}\n"
    )
    monkeypatch.setenv("THINGS_DUCKDB_PATH", str(target_db))

    engine = DexEngine.from_repo(repo)
    engine.build()


# --- existence: snowflake, through the fake ------------------------------------------


def test_missing_snowflake_dev_database_refuses_with_the_create_statement(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    pytest.importorskip("snowflake.connector")
    from fakes.snowflake import FakeSnowflakeConnection, FakeWarehouse

    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    connection = FakeSnowflakeConnection(
        warehouses=[FakeWarehouse(name="DEX_WH")], empty_databases=["SOMETHING_ELSE"]
    )

    def fake_open_adapter(**_kwargs):
        return SnowflakeAdapter(
            connection=connection,
            cost_gate=CostGate(
                paradigm=Paradigm.COMPUTE_TIME,
                ceiling=None,
                session_ceiling=None,
                session_spent=0.0,
                confirmed=False,
                connector="snowflake",
            ),
            target=SnowflakeTarget(warehouse="DEX_WH"),
            clock=connection.clock,
        )

    monkeypatch.setattr("exmergo_dex_core.connect.open_adapter", fake_open_adapter)
    _snowflake_profile(dbt_project_dir)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path)
    message = str(exc.value)
    assert 'dev_database "DBT_DEV" does not exist' in message
    assert "CREATE DATABASE IF NOT EXISTS DBT_DEV;" in message
    assert "dbt creates schemas but never databases" in message
    # The preflight is free: it never reaches a warehouse.
    assert connection.data_statements == []


def test_a_missing_snowflake_dev_database_is_not_refused_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A project with per-layer `+database:` config never has any node
    resolve into the fallback dev_database; a compiled manifest already
    proves that for free, so refusing over a database dbt will never try to
    create would block a build that was never going to touch it (issue
    #110, extended from the BigQuery-only fix to every connector with the
    same gap)."""

    pytest.importorskip("snowflake.connector")
    from fakes.snowflake import FakeSnowflakeConnection, FakeWarehouse

    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    connection = FakeSnowflakeConnection(
        warehouses=[FakeWarehouse(name="DEX_WH")], empty_databases=["SOMETHING_ELSE"]
    )

    def fake_open_adapter(**_kwargs):
        return SnowflakeAdapter(
            connection=connection,
            cost_gate=CostGate(
                paradigm=Paradigm.COMPUTE_TIME,
                ceiling=None,
                session_ceiling=None,
                session_spent=0.0,
                confirmed=False,
                connector="snowflake",
            ),
            target=SnowflakeTarget(warehouse="DEX_WH"),
            clock=connection.clock,
        )

    monkeypatch.setattr("exmergo_dex_core.connect.open_adapter", fake_open_adapter)
    _snowflake_profile(dbt_project_dir)
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "database": "SOME_OTHER_DB",
                "schema": "staging_dev",
                "config": {"materialized": "view"},
            }
        },
    )

    assert dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path) == []
    assert connection.data_statements == []


def test_an_unopenable_connection_degrades_to_a_note(
    dbt_project_dir: Path, tmp_path: Path
):
    """dex discovers its own connection while dbt reads profiles.yml; the two can
    legitimately differ, so the preflight must never break a build dbt could run.
    The note names the failure class, so a defect here cannot hide as a shrug."""

    _snowflake_profile(dbt_project_dir)
    warnings = dev_target.check(dbt_project_dir, "dev", _snowflake_config(), tmp_path)
    assert len(warnings) == 1
    assert "could not preflight the dev database" in warnings[0]
    assert "RuntimeError" in warnings[0]


# --- existence, through the fakes: what dbt cannot create for itself ------------------


def _fake_open(monkeypatch, adapter):
    monkeypatch.setattr(
        "exmergo_dex_core.connect.open_adapter", lambda **_kwargs: adapter
    )


def _databricks(
    dbt_project_dir: Path,
    *,
    empty_catalogs: list[str],
    owners: dict[str, str] | None = None,
    grants: dict[str, set[str]] | None = None,
):
    pytest.importorskip("databricks.sql")
    from fakes.databricks import (
        FakeDatabricks,
        FakeDatabricksConnection,
        FakeWorkspaceClient,
    )

    from exmergo_dex_core.adapters.databricks import DatabricksAdapter
    from exmergo_dex_core.config import DatabricksTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    workspace = FakeWorkspaceClient(
        empty_catalogs=empty_catalogs,
        # The healthy default: the principal owns the dev catalog, so it may
        # create the dev schema inside it, which is the state a first build wants.
        owners=owners if owners is not None else {"dex_dev": "dex@example.com"},
        grants=grants,
    )
    fake = FakeDatabricks(workspace=workspace, connection=FakeDatabricksConnection())
    adapter = DatabricksAdapter(
        workspace=fake.workspace,
        sql_connect=fake.sql_connect,
        cost_gate=CostGate(
            paradigm=Paradigm.COMPUTE_TIME,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="databricks",
        ),
        target=DatabricksTarget(warehouse="fake-wh"),
        clock=fake.clock,
    )
    _write_profile(
        dbt_project_dir,
        "      type: databricks\n"
        "      catalog: dex_dev\n"
        "      schema: dbt_dev\n"
        "      http_path: /sql/1.0/warehouses/fake-wh\n",
    )
    config = DexConfig(
        connector="databricks",
        databricks=DatabricksTarget(
            warehouse="fake-wh", dev_catalog="dex_dev", dev_schema="dbt_dev"
        ),
    )
    return fake, adapter, config


def test_missing_databricks_dev_catalog_refuses_with_the_create_statement(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    fake, adapter, config = _databricks(
        dbt_project_dir, empty_catalogs=["something_else"]
    )
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert 'dev_catalog "dex_dev" does not exist' in message
    assert "CREATE CATALOG IF NOT EXISTS dex_dev;" in message
    assert "dbt creates schemas but never catalogs" in message
    # Free: Unity Catalog REST only, so the billed SQL warehouse never woke.
    assert fake.connect_count == 0


def test_a_missing_databricks_dev_catalog_is_not_refused_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Same connector-parity extension as Snowflake/BigQuery: a per-layer
    `+catalog:` convention that never resolves into dev_catalog means
    refusing over its absence would block a build that was never going to
    touch it (issue #110)."""

    fake, adapter, config = _databricks(
        dbt_project_dir, empty_catalogs=["something_else"]
    )
    _fake_open(monkeypatch, adapter)
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "database": "some_other_catalog",
                "schema": "staging_dev",
                "config": {"materialized": "view"},
            }
        },
    )

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert fake.connect_count == 0


def test_an_existing_databricks_dev_catalog_the_principal_owns_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    fake, adapter, config = _databricks(dbt_project_dir, empty_catalogs=["dex_dev"])
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert fake.connect_count == 0


def test_a_databricks_dev_schema_the_principal_cannot_write_is_warned_about(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The failure this caught in the field: the dev catalog exists, so existence
    alone said yes, but the dev schema inside it belonged to another principal.
    dbt reported it as PERMISSION_DENIED on the first model, after the warehouse
    had woken and the budget had been spent.

    Owning the catalog is not enough to write inside a schema someone else owns,
    which is exactly what Unity Catalog answered live.
    """

    pytest.importorskip("databricks.sql")
    from fakes.databricks import FakeDatabricksTable

    fake, adapter, config = _databricks(
        dbt_project_dir,
        empty_catalogs=[],
        owners={"dex_dev": "dex@example.com", "dex_dev.dbt_dev": "someone-else"},
        grants={},
    )
    # A table puts the dbt_dev schema on the map, so the schema exists but is not
    # owned by us and carries no grant.
    fake.workspace._tables.append(
        FakeDatabricksTable(
            catalog="dex_dev",
            schema="dbt_dev",
            name="prior",
            columns=[("id", "bigint", True)],
        )
    )
    _fake_open(monkeypatch, adapter)

    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert len(warnings) == 1
    assert "PERMISSION_DENIED" in warnings[0]
    assert "GRANT USE SCHEMA ON SCHEMA dex_dev.dbt_dev" in warnings[0]
    assert "GRANT CREATE TABLE ON SCHEMA dex_dev.dbt_dev" in warnings[0]
    # A warning, not a refusal: ownership and metastore-admin rights are invisible
    # to the grants API, so an empty answer cannot prove the build would fail.
    assert fake.connect_count == 0


def test_a_databricks_dev_schema_grant_is_not_warned_about_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The grants warning is gated the same way as the catalog refusal above:
    a manifest proving no node resolves into dev_schema means the missing
    privilege on it is not this build's problem either (issue #110)."""

    pytest.importorskip("databricks.sql")
    from fakes.databricks import FakeDatabricksTable

    fake, adapter, config = _databricks(
        dbt_project_dir,
        empty_catalogs=[],
        owners={"dex_dev": "dex@example.com", "dex_dev.dbt_dev": "someone-else"},
        grants={},
    )
    fake.workspace._tables.append(
        FakeDatabricksTable(
            catalog="dex_dev",
            schema="dbt_dev",
            name="prior",
            columns=[("id", "bigint", True)],
        )
    )
    _fake_open(monkeypatch, adapter)
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "database": "dex_dev",
                "schema": "staging_dev",
                "config": {"materialized": "view"},
            }
        },
    )

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert fake.connect_count == 0


def test_a_granted_databricks_dev_schema_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Grants, not just ownership: a principal explicitly granted what dbt needs
    must not be warned at."""

    pytest.importorskip("databricks.sql")
    from fakes.databricks import FakeDatabricksTable

    fake, adapter, config = _databricks(
        dbt_project_dir,
        empty_catalogs=[],
        owners={"dex_dev": "someone-else", "dex_dev.dbt_dev": "someone-else"},
        grants={
            "dex_dev": {"USE CATALOG"},
            "dex_dev.dbt_dev": {"USE SCHEMA", "CREATE TABLE"},
        },
    )
    fake.workspace._tables.append(
        FakeDatabricksTable(
            catalog="dex_dev",
            schema="dbt_dev",
            name="prior",
            columns=[("id", "bigint", True)],
        )
    )
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []


def _bigquery(
    dbt_project_dir: Path, *, project: str = "test-proj", dev: str = "dbt_dev"
):
    pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    client = FakeBigQueryClient(project="test-proj", empty_datasets=["shop"])
    adapter = BigQueryAdapter(
        project="test-proj",
        cost_gate=CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="bigquery",
        ),
        target=BigQueryTarget(),
        client=client,
    )
    _write_profile(
        dbt_project_dir,
        f"      type: bigquery\n      project: {project}\n      dataset: {dev}\n",
    )
    config = DexConfig(
        connector="bigquery",
        bigquery=BigQueryTarget(project=project, dev_dataset=dev, location="US"),
    )
    return client, adapter, config


def test_a_missing_bigquery_dev_dataset_warns_rather_than_refusing(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The connector where the missing namespace is not fatal: dbt-bigquery's
    create_schema issues CREATE SCHEMA IF NOT EXISTS, which creates the dataset.
    Refusing would block a first build that would have succeeded."""

    client, adapter, config = _bigquery(dbt_project_dir, dev="dbt_dev")
    _fake_open(monkeypatch, adapter)

    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert len(warnings) == 1
    assert "test-proj.dbt_dev does not exist" in warnings[0]
    assert "bigquery.datasets.create" in warnings[0]
    assert "bq mk --dataset --location=US test-proj.dbt_dev" in warnings[0]
    assert client.query_calls == []


def test_an_existing_bigquery_dev_dataset_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    _client, adapter, config = _bigquery(dbt_project_dir, dev="shop")
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []


def test_an_unreachable_bigquery_dev_project_refuses(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """What dbt cannot create for itself: it makes datasets, never projects."""

    _client, adapter, config = _bigquery(dbt_project_dir, project="test-proj")
    config.bigquery.dev_dataset = "no-such-project.dbt_dev"
    _write_profile(
        dbt_project_dir,
        "      type: bigquery\n"
        "      project: test-proj\n"
        "      dataset: no-such-project.dbt_dev\n",
    )
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert "dbt creates datasets but never projects" in str(exc.value)


def _write_manifest(project: Path, nodes: dict) -> None:
    import json

    target_dir = project / "target"
    target_dir.mkdir(exist_ok=True)
    (target_dir / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )


def test_a_missing_bigquery_dev_dataset_is_not_warned_about_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A project with per-layer `+schema:` config never has any node resolve
    into the fallback dev_dataset; a compiled manifest already proves that for
    free, so the warning about a dataset dbt will never try to create is
    noise (issue #110)."""

    client, adapter, config = _bigquery(dbt_project_dir, dev="dbt_dev")
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "schema": "shop",
                "config": {"materialized": "view"},
            }
        },
    )
    _fake_open(monkeypatch, adapter)

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert client.query_calls == []


def test_a_missing_bigquery_dev_dataset_still_warns_when_a_node_targets_it(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The manifest proves the opposite case too: a node genuinely resolving
    into the missing dataset keeps the warning exactly as before."""

    client, adapter, config = _bigquery(dbt_project_dir, dev="dbt_dev")
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "schema": "dbt_dev",
                "config": {"materialized": "view"},
            }
        },
    )
    _fake_open(monkeypatch, adapter)

    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert len(warnings) == 1
    assert "test-proj.dbt_dev does not exist" in warnings[0]
    assert client.query_calls == []


def test_a_missing_bigquery_dev_dataset_ignores_an_ephemeral_models_schema(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """An ephemeral model never issues its own CREATE; its compiled schema is
    what it *would* resolve to, not a dataset it will ever touch."""

    client, adapter, config = _bigquery(dbt_project_dir, dev="dbt_dev")
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.int_helper": {
                "resource_type": "model",
                "schema": "dbt_dev",
                "config": {"materialized": "ephemeral"},
            }
        },
    )
    _fake_open(monkeypatch, adapter)

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert client.query_calls == []


def test_a_missing_bigquery_dev_dataset_warns_on_an_unreadable_manifest(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A corrupt or hand-rolled manifest degrades to the same unconditional
    warning as no manifest at all, never a crash: absence of evidence stays
    absence of evidence."""

    client, adapter, config = _bigquery(dbt_project_dir, dev="dbt_dev")
    target_dir = dbt_project_dir / "target"
    target_dir.mkdir(exist_ok=True)
    (target_dir / "manifest.json").write_text("{not valid json", encoding="utf-8")
    _fake_open(monkeypatch, adapter)

    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert len(warnings) == 1
    assert "test-proj.dbt_dev does not exist" in warnings[0]
    assert client.query_calls == []


def _postgres(dbt_project_dir: Path, role, *, dev: str = "dbt_dev", profile_user=None):
    pytest.importorskip("psycopg")
    from fakes.postgres import FakePostgresConnection, FakePostgresTable

    from exmergo_dex_core.adapters.postgres import PostgresAdapter
    from exmergo_dex_core.config import PostgresTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    connection = FakePostgresConnection(
        tables=[
            FakePostgresTable(
                schema="app", name="orders", columns=[("id", "bigint", False)]
            )
        ],
        roles=[role],
        empty_schemas=["dbt_dev"],
    )
    adapter = PostgresAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.DB_LOAD,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="postgres",
        ),
        target=PostgresTarget(),
        clock=connection.clock,
    )
    _write_profile(
        dbt_project_dir,
        "      type: postgres\n"
        f"      user: {profile_user or role.name}\n"
        "      dbname: dexdb\n"
        f"      schema: {dev}\n",
    )
    config = DexConfig(connector="postgres", postgres=PostgresTarget(dev_schema=dev))
    return connection, adapter, config


def test_a_writable_postgres_dev_schema_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    role = FakeRole(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE", "CREATE"}})
    connection, adapter, config = _postgres(dbt_project_dir, role)
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert connection.data_statements == []


def test_an_unwritable_postgres_dev_schema_refuses_with_the_grant(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    role = FakeRole(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE"}})
    connection, adapter, config = _postgres(dbt_project_dir, role)
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert 'missing CREATE on dev_schema "dbt_dev"' in message
    assert "GRANT USAGE, CREATE ON SCHEMA dbt_dev TO dbt_dev;" in message
    assert connection.data_statements == []


def test_an_absent_postgres_dev_schema_the_role_cannot_create_refuses(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """dbt creates the schema, but only if the role may, so the privilege is what
    is checked. The first build otherwise dies on a bare permission error."""

    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    role = FakeRole(name="dbt_dev", may_create_in_database=False)
    _connection, adapter, config = _postgres(dbt_project_dir, role, dev="not_there")
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert 'dev_schema "not_there" does not exist and role dbt_dev may not create it'
    assert "CREATE SCHEMA IF NOT EXISTS not_there AUTHORIZATION dbt_dev;" in message


def test_an_absent_postgres_dev_schema_is_not_refused_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Same connector-parity extension: a per-layer `+schema:` convention
    that never resolves into dev_schema means neither its absence nor the
    role's privilege on it is this build's problem (issue #110)."""

    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    role = FakeRole(name="dbt_dev", may_create_in_database=False)
    _connection, adapter, config = _postgres(dbt_project_dir, role, dev="not_there")
    _fake_open(monkeypatch, adapter)
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "schema": "staging_dev",
                "config": {"materialized": "view"},
            }
        },
    )

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []


def test_the_postgres_privilege_is_asked_of_the_profile_role(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """dex may read the warehouse as a read-only role while dbt builds as another,
    so the question has to be asked of the role the profile names. The refusal
    naming that role, and not the one dex connects as, is the proof it was."""

    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    builder = FakeRole(name="ci_builder", schema_privileges={"dbt_dev": {"USAGE"}})
    _connection, adapter, config = _postgres(
        dbt_project_dir, builder, profile_user="ci_builder"
    )
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert "role ci_builder is missing" in message
    assert "TO ci_builder;" in message


def test_a_refusal_where_a_build_identity_is_committed_leads_with_it(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A profile still naming the role dex reads with, while postgres.user
    commits the build identity, is a stale render: the refusal points at the
    committed identity before offering any grant (#904)."""

    pytest.importorskip("psycopg")
    from fakes.postgres import FakeRole

    role = FakeRole(name="dex_ro", schema_privileges={"dbt_dev": {"USAGE"}})
    _connection, adapter, config = _postgres(dbt_project_dir, role)
    config.postgres.user = "dbt_dev"
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert "postgres.user" in message and "dbt_dev" in message
    assert message.index("dbt_dev") < message.index("GRANT USAGE")
    assert "GRANT USAGE, CREATE ON SCHEMA dbt_dev TO dex_ro;" in message


def test_the_redshift_refusal_names_the_committed_identity_the_same_way():
    message = dev_target._identity_refusal(
        "redshift", "user", "dbt_dev", "dex_ro", 'CREATE on "dbt_dev"', "dbt_dev"
    )
    assert message.startswith("redshift user dex_ro")
    assert message.index("dbt_dev") < message.index("GRANT USAGE")


def _redshift(dbt_project_dir: Path, user, *, profile_extra: str = ""):
    pytest.importorskip("redshift_connector")
    from fakes.redshift import FakeRedshiftConnection, FakeRedshiftTable

    from exmergo_dex_core.adapters.redshift import RedshiftAdapter
    from exmergo_dex_core.config import RedshiftTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    connection = FakeRedshiftConnection(
        tables=[
            FakeRedshiftTable(
                schema="shop", name="orders", columns=[("id", "bigint", False)]
            )
        ],
        users=[user],
        empty_schemas=["dbt_dev"],
    )
    adapter = RedshiftAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.COMPUTE_TIME,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="redshift",
        ),
        target=RedshiftTarget(),
        clock=connection.clock,
    )
    _write_profile(
        dbt_project_dir,
        "      type: redshift\n"
        f"      user: {user.name}\n"
        "      dbname: dexdb\n"
        "      schema: dbt_dev\n" + profile_extra,
    )
    config = DexConfig(
        connector="redshift", redshift=RedshiftTarget(dev_schema="dbt_dev")
    )
    return connection, adapter, config


def test_a_redshift_iam_profile_skips_the_preflight_whatever_its_user_says(
    dbt_project_dir: Path, tmp_path: Path
):
    """A method: iam target mints its database user from the caller's identity
    at dbt runtime, so the profile's user field (a configured name or the
    rendered placeholder) is not a durable user to interrogate. The autouse
    no_warehouse fixture makes any attempted open fail, so a clean pass is
    proof the preflight never opened a connection."""

    pytest.importorskip("redshift_connector")
    from exmergo_dex_core.config import RedshiftTarget

    _write_profile(
        dbt_project_dir,
        "      type: redshift\n"
        "      method: iam\n"
        "      user: analyst\n"
        "      dbname: dexdb\n"
        "      schema: dbt_dev\n",
    )
    config = DexConfig(
        connector="redshift", redshift=RedshiftTarget(dev_schema="dbt_dev")
    )
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []


def test_a_redshift_password_user_literally_named_iam_still_gets_the_preflight(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The IAM skip keys on the profile's method, not on the user's name, so a
    real database user that happens to be called iam keeps its privilege check."""

    pytest.importorskip("redshift_connector")
    from fakes.redshift import FakeUser

    user = FakeUser(name="iam", schema_privileges={"dbt_dev": {"USAGE"}})
    connection, adapter, config = _redshift(dbt_project_dir, user)
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert "user iam is missing" in message
    assert "GRANT USAGE, CREATE ON SCHEMA dbt_dev TO iam;" in message
    assert connection.data_statements == []


def test_an_unwritable_redshift_dev_schema_refuses_with_the_grant(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    pytest.importorskip("redshift_connector")
    from fakes.redshift import FakeUser

    user = FakeUser(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE"}})
    connection, adapter, config = _redshift(dbt_project_dir, user)
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert 'missing CREATE on dev_schema "dbt_dev"' in message
    assert "GRANT USAGE, CREATE ON SCHEMA dbt_dev TO dbt_dev;" in message
    assert connection.data_statements == []


def test_an_unwritable_redshift_dev_schema_is_not_refused_without_a_matching_node(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Same connector-parity extension as Postgres (issue #110)."""

    pytest.importorskip("redshift_connector")
    from fakes.redshift import FakeUser

    user = FakeUser(name="dbt_dev", schema_privileges={"dbt_dev": {"USAGE"}})
    connection, adapter, config = _redshift(dbt_project_dir, user)
    _fake_open(monkeypatch, adapter)
    _write_manifest(
        dbt_project_dir,
        {
            "model.dex_test.stg_customers": {
                "resource_type": "model",
                "schema": "staging_dev",
                "config": {"materialized": "view"},
            }
        },
    )

    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert connection.data_statements == []


def test_an_unopenable_connection_degrades_to_a_note_on_every_connector(
    dbt_project_dir: Path, tmp_path: Path
):
    """The autouse no_warehouse fixture makes open_adapter raise. A preflight that
    cannot reach the warehouse must never be the thing that breaks a build dbt
    could have run."""

    from exmergo_dex_core.config import DatabricksTarget

    _write_profile(dbt_project_dir, "      type: databricks\n      catalog: dex_dev\n")
    config = DexConfig(
        connector="databricks",
        databricks=DatabricksTarget(warehouse="wh", dev_catalog="dex_dev"),
    )
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert len(warnings) == 1
    assert "could not preflight the dev database" in warnings[0]
    assert "RuntimeError" in warnings[0]


# --- the init-time content check: what the new project would build into --------------


class _RecordingAdapter:
    """Answers list_namespace_objects from a canned map and records every probe,
    so the composition (which namespaces, in what shape, per connector) is what
    gets asserted rather than any real listing."""

    def __init__(self, contents: dict | None = None, raises: Exception | None = None):
        self.contents = contents or {}
        self.raises = raises
        self.calls: list[tuple] = []
        self.closed = False

    def list_namespace_objects(self, *args):
        self.calls.append(args)
        if self.raises is not None:
            raise self.raises
        return self.contents.get(args, [])

    def close(self):
        self.closed = True


def test_content_check_composes_base_and_layer_namespaces_per_connector(monkeypatch):
    from exmergo_dex_core.config import (
        BigQueryTarget,
        DatabricksTarget,
        PostgresTarget,
    )

    cases = [
        (
            DexConfig(
                connector="snowflake",
                dbt_target="dev",
                snowflake=SnowflakeTarget(warehouse="WH", dev_database="Scratch"),
            ),
            [
                ("SCRATCH", "DBT_DEV"),
                ("SCRATCH", "STAGING_DEV"),
                ("SCRATCH", "INTERMEDIATE_DEV"),
                ("SCRATCH", "MARTS_DEV"),
            ],
        ),
        (
            DexConfig(
                connector="bigquery",
                dbt_target="dev",
                bigquery=BigQueryTarget(project="test-proj", dev_dataset="dbt_dev"),
            ),
            [("dbt_dev",), ("staging_dev",), ("intermediate_dev",), ("marts_dev",)],
        ),
        (
            DexConfig(
                connector="databricks",
                dbt_target="dev",
                databricks=DatabricksTarget(warehouse="wh", dev_catalog="dex_dev"),
            ),
            [
                ("dex_dev", "dbt_dev"),
                ("dex_dev", "staging_dev"),
                ("dex_dev", "intermediate_dev"),
                ("dex_dev", "marts_dev"),
            ],
        ),
        (
            DexConfig(
                connector="postgres",
                dbt_target="dev",
                postgres=PostgresTarget(dev_schema="dbt_dev"),
            ),
            [("dbt_dev",), ("staging_dev",), ("intermediate_dev",), ("marts_dev",)],
        ),
    ]
    for config, expected in cases:
        adapter = _RecordingAdapter()
        _fake_open(monkeypatch, adapter)
        assert dev_target.content_check(config, ".", layered=True) == []
        assert adapter.calls == expected, config.connector
        assert adapter.closed


def test_content_check_probes_only_the_base_namespace_without_the_flag(monkeypatch):
    adapter = _RecordingAdapter()
    _fake_open(monkeypatch, adapter)
    config = _snowflake_config()
    assert dev_target.content_check(config, ".") == []
    assert adapter.calls == [("DBT_DEV", "DBT_DEV")]


def test_content_check_warning_qualifies_bigquery_datasets_with_the_project(
    monkeypatch,
):
    from exmergo_dex_core.config import BigQueryTarget

    adapter = _RecordingAdapter(contents={("staging_dev",): ["stg_orders"]})
    _fake_open(monkeypatch, adapter)
    config = DexConfig(
        connector="bigquery",
        dbt_target="dev",
        bigquery=BigQueryTarget(project="test-proj", dev_dataset="dbt_dev"),
    )
    warnings = dev_target.content_check(config, ".", layered=True)
    assert len(warnings) == 1
    assert "test-proj.staging_dev" in warnings[0]
    assert "1 object (stg_orders)" in warnings[0]


def test_content_check_never_opens_for_a_bare_duckdb_target():
    """No probes to run means no adapter opened: the autouse raiser is live and
    no degrade note appears."""

    config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path="/wh.duckdb"))
    assert dev_target.content_check(config, ".") == []


def test_content_check_degrades_to_a_note_when_a_probe_raises(monkeypatch):
    adapter = _RecordingAdapter(raises=RuntimeError("catalog listing exploded"))
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.content_check(_snowflake_config(), ".")
    assert len(warnings) == 1
    assert "could not check the dev namespaces" in warnings[0]
    assert "catalog listing exploded" in warnings[0]
    assert adapter.closed


def test_content_check_degrades_to_a_note_when_no_connection_opens():
    """The autouse raiser stands in for absent credentials: one note, never a
    raise, because init is credential-optional."""

    warnings = dev_target.content_check(_snowflake_config(), ".")
    assert len(warnings) == 1
    assert "could not check the dev namespaces" in warnings[0]
    assert "RuntimeError" in warnings[0]


# --- what reaches the probe connection ---------------------------------------------
#
# Both probes below open a connection of their own, separate from any the caller
# holds. Everything the open needs has to be handed over explicitly, and the
# degradation path swallows the evidence when it is not: #137 gave `open_adapter`
# a required store, missed exactly these two sites, and the whole preflight was
# dead on every billed connector while the suite stayed green. So the assertion
# is on the call itself, not on the outcome.


def _spy_open(monkeypatch, adapter=None):
    """Record the kwargs each probe open is made with."""

    calls: list[dict] = []

    def spy(**kwargs):
        calls.append(kwargs)
        if adapter is None:
            raise RuntimeError("no connection discovered")
        return adapter

    monkeypatch.setattr("exmergo_dex_core.connect.open_adapter", spy)
    return calls


def test_the_build_preflight_probes_as_the_caller(dbt_project_dir: Path, monkeypatch):
    """A host that supplied its own principal has the dev target checked as that
    principal, and against the config it passed rather than whatever file happens
    to sit above the working directory."""

    from exmergo_dex_core.connect import ConnectionSource
    from exmergo_dex_core.storage import MemoryStore

    _snowflake_profile(dbt_project_dir)
    calls = _spy_open(monkeypatch)
    config = _snowflake_config()
    store = MemoryStore()
    source = ConnectionSource(connect=lambda: object())

    dev_target.check(
        dbt_project_dir, "dev", config, ".", store=store, connection=source
    )

    assert len(calls) == 1
    assert calls[0]["connection"] is source
    assert calls[0]["config"] is config
    assert calls[0]["store"] is store


def test_the_init_content_check_probes_as_the_caller(
    dbt_project_dir: Path, monkeypatch
):
    """The same wiring on the other probe. It degrades over a different question
    (a name collision rather than an unbuildable target), which is why the two
    notes are worded differently and why both are worth pinning."""

    from exmergo_dex_core.connect import ConnectionSource
    from exmergo_dex_core.storage import MemoryStore

    calls = _spy_open(monkeypatch)
    config = _snowflake_config()
    store = MemoryStore()
    source = ConnectionSource(connect=lambda: object())

    warnings = dev_target.content_check(config, ".", store=store, connection=source)

    assert len(calls) == 1
    assert calls[0]["connection"] is source
    assert calls[0]["config"] is config
    assert calls[0]["store"] is store
    assert "could not check the dev namespaces" in warnings[0]


def test_an_explicit_config_reaches_the_probe_instead_of_one_on_disk(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The rule an explicit config carries everywhere else: pass one and no file
    is read. A probe that re-read from disk would let a stray config above the
    working directory decide what a host's build is checked against, which is a
    wrong-target bug that presents as a passing preflight."""

    planted = tmp_path / ".dex"
    planted.mkdir()
    (planted / "config.yml").write_text(
        "connector: snowflake\nsnowflake:\n  dev_database: SOMEONE_ELSE\n",
        encoding="utf-8",
    )
    _snowflake_profile(dbt_project_dir)
    calls = _spy_open(monkeypatch)
    config = _snowflake_config()

    dev_target.check(dbt_project_dir, "dev", config, tmp_path)

    assert calls[0]["config"] is config
    assert calls[0]["config"].snowflake.dev_database == "DBT_DEV"


def test_duckdb_equivalent_path_spellings_are_accepted(
    dbt_project_dir: Path, tmp_path: Path
):
    """Relative, ./prefixed, and absolute paths to the same file are not drift."""
    from exmergo_dex_core.config import DuckDBTarget

    warehouse = dbt_project_dir / "warehouse.duckdb"
    warehouse.write_text("", encoding="utf-8")
    # profiles.yml already points at ./warehouse.duckdb in fixtures in many cases;
    # write an explicit matching profile path.
    profiles = dbt_project_dir / "profiles.yml"
    profiles.write_text(
        "test:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        "      path: ./warehouse.duckdb\n",
        encoding="utf-8",
    )
    for declared in (
        "warehouse.duckdb",
        "./warehouse.duckdb",
        str(warehouse.resolve()),
    ):
        config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path=declared))
        # should not raise
        dev_target.check(dbt_project_dir, "dev", config, dbt_project_dir)


def _clickhouse(
    dbt_project_dir: Path,
    *,
    grants=(),
    dev: str = "dbt_dev",
    profile_user: str = "dbt_dev",
    role_grants_readable: bool = True,
    grants_readable: bool = True,
    custom_settings: bool = True,
):
    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeClickHouseConnection, FakeClickHouseTable

    from exmergo_dex_core.adapters.clickhouse import ClickHouseAdapter
    from exmergo_dex_core.config import ClickHouseTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.init import clickhouse_custom_settings

    connection = FakeClickHouseConnection(
        tables=[
            FakeClickHouseTable(
                database="app", name="orders", columns=[("id", "UInt64", True)]
            )
        ],
        grants=list(grants),
        grants_readable=grants_readable,
        role_grants_readable=role_grants_readable,
    )
    adapter = ClickHouseAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.DB_LOAD,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="clickhouse",
        ),
        target=ClickHouseTarget(),
    )
    settings_block = ""
    if custom_settings:
        rendered = clickhouse_custom_settings()
        # Inner single quotes are doubled, exactly as `transform init` renders
        # them: unquoted Jinja is not valid YAML, and naively single-quoting a
        # value that itself contains single quotes silently truncates it, which
        # would make this helper write a profile dex cannot read at all.
        settings_block = "      custom_settings:\n" + "".join(
            "        {}: '{}'\n".format(key, str(value).replace("'", "''"))
            for key, value in rendered.items()
        )
    _write_profile(
        dbt_project_dir,
        "      type: clickhouse\n"
        f"      user: {profile_user}\n"
        # dbt-clickhouse's `schema` is the ClickHouse database.
        f"      schema: {dev}\n" + settings_block,
    )
    config = DexConfig(
        connector="clickhouse", clickhouse=ClickHouseTarget(dev_database=dev)
    )
    return connection, adapter, config


def test_a_writable_clickhouse_dev_database_passes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeGrant

    grants = [
        FakeGrant(user_name="dbt_dev", access_type=access, database="dbt_dev")
        for access in ("CREATE", "INSERT", "SELECT")
    ]
    connection, adapter, config = _clickhouse(dbt_project_dir, grants=grants)
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert connection.data_queries == []


def test_an_unwritable_clickhouse_dev_database_refuses_with_the_grant(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """dbt-clickhouse creates the dev database itself, so its absence is not the
    failure; the privilege to create it is. The first build otherwise dies on a
    bare permission error naming neither the database nor the grant."""

    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeGrant

    grants = [FakeGrant(user_name="dex_ro", access_type="SELECT", database="app")]
    connection, adapter, config = _clickhouse(
        dbt_project_dir, grants=grants, profile_user="dex_ro"
    )
    _fake_open(monkeypatch, adapter)

    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    message = str(exc.value)
    assert 'on dev_database "dbt_dev"' in message
    assert "GRANT CREATE DATABASE, CREATE TABLE, INSERT, SELECT ON dbt_dev.*" in message
    assert connection.data_queries == []


def test_an_unreadable_clickhouse_grant_table_warns_rather_than_refusing(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """ClickHouse shows another user's grants only to a caller holding SHOW
    ACCESS, so 'no verdict' is a real state that Postgres does not have. A
    preflight that guessed here would either refuse a build that works or pass
    one that cannot."""

    connection, adapter, config = _clickhouse(dbt_project_dir, grants_readable=False)
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert warnings and "could not be read" in warnings[0]
    assert connection.data_queries == []


def test_a_partial_clickhouse_grant_read_may_clear_but_never_refuses(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Direct grants readable, role membership not. A privilege held through an
    invisible role looks exactly like a missing one, so the partial read is only
    ever allowed to clear a target."""

    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeGrant

    grants = [FakeGrant(user_name="dex_ro", access_type="SELECT", database="app")]
    connection, adapter, config = _clickhouse(
        dbt_project_dir,
        grants=grants,
        profile_user="dex_ro",
        role_grants_readable=False,
    )
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert warnings and "only be read in part" in warnings[0]
    assert connection.data_queries == []


def test_a_dex_rendered_clickhouse_profile_can_be_capped(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The non-degraded path, and the reason the degradation test below means
    anything.

    Without this half, renaming `custom_settings` in `transform init` would make
    the warning fire forever and the pair would still look green. It also proves
    the renderer and this reader agree on the key names, which is the only thing
    that makes the cap reachable at all.
    """

    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeGrant

    grants = [
        FakeGrant(user_name="dbt_dev", access_type=access, database="dbt_dev")
        for access in ("CREATE", "INSERT", "SELECT")
    ]
    _connection, adapter, config = _clickhouse(dbt_project_dir, grants=grants)
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []


def test_a_hand_written_clickhouse_profile_warns_that_it_cannot_be_capped(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A profile without the env_var references builds fine and cannot be
    capped, so the confirmed budget bounds the estimate and nothing bounds a
    statement that outruns it. That has to be said out loud: the alternative is
    a build that reports a cap it never had."""

    pytest.importorskip("clickhouse_connect")
    from fakes.clickhouse import FakeGrant

    grants = [
        FakeGrant(user_name="dbt_dev", access_type=access, database="dbt_dev")
        for access in ("CREATE", "INSERT", "SELECT")
    ]
    _connection, adapter, config = _clickhouse(
        dbt_project_dir, grants=grants, custom_settings=False
    )
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert warnings
    assert "cannot wind the confirmed budget down" in warnings[0]
    assert "DEX_CLICKHOUSE_MAX_EXECUTION_TIME" in warnings[0]


# --- trino --------------------------------------------------------------------


def _trino(
    dbt_project_dir: Path,
    *,
    dev_catalog: str = "lake",
    dev_schema: str = "dbt_dev",
    session_properties: bool = True,
    deployment: str = "self_hosted",
):
    pytest.importorskip("trino")
    from fakes.trino import FakeTrinoConnection, FakeTrinoTable

    from exmergo_dex_core.adapters.trino import TrinoAdapter
    from exmergo_dex_core.config import TrinoTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.transform.init import trino_session_properties

    connection = FakeTrinoConnection(
        tables=[
            FakeTrinoTable(
                catalog="memory",
                schema="app",
                name="orders",
                columns=[("id", "bigint", True)],
            )
        ],
        catalogs={
            "memory": "memory",
            "lake": "iceberg",
            "tpch": "tpch",
            "sink": "blackhole",
            "system": "system",
        },
    )
    adapter = TrinoAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.DB_LOAD,
            ceiling=None,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="trino",
        ),
        target=TrinoTarget(),
        clock=connection.clock,
    )
    properties_block = ""
    if session_properties:
        properties_block = "      session_properties:\n" + "".join(
            "        {}: '{}'\n".format(key, str(value).replace("'", "''"))
            for key, value in trino_session_properties().items()
        )
    _write_profile(
        dbt_project_dir,
        "      type: trino\n"
        "      method: none\n"
        "      user: dbt_dev\n"
        f"      database: {dev_catalog}\n"
        f"      schema: {dev_schema}\n" + properties_block,
    )
    config = DexConfig(
        connector="trino",
        trino=TrinoTarget(
            dev_catalog=dev_catalog, dev_schema=dev_schema, deployment=deployment
        ),
    )
    return connection, adapter, config


def test_a_writable_trino_dev_catalog_passes_with_a_missing_schema(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """dbt-trino creates the schema, so only the catalog has to exist."""

    connection, adapter, config = _trino(dbt_project_dir)
    _fake_open(monkeypatch, adapter)
    assert dev_target.check(dbt_project_dir, "dev", config, tmp_path) == []
    assert connection.data_queries == []


@pytest.mark.parametrize(
    ("catalog", "fragment"),
    [
        ("tpch", "tpch catalog, which is read-only"),
        ("nope", "dbt cannot create a catalog"),
    ],
)
def test_an_unwritable_trino_dev_catalog_is_refused_before_dbt_runs(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch, catalog, fragment
):
    _connection, adapter, config = _trino(dbt_project_dir, dev_catalog=catalog)
    _fake_open(monkeypatch, adapter)
    with pytest.raises(dev_target.DevTargetError) as exc:
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert fragment in str(exc.value)
    assert "trino.dev_catalog" in str(exc.value)


@pytest.mark.parametrize(
    ("catalog", "fragment"), [("memory", "restart"), ("sink", "discards every row")]
)
def test_a_trino_dev_catalog_that_loses_writes_passes_with_a_warning(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch, catalog, fragment
):
    _connection, adapter, config = _trino(dbt_project_dir, dev_catalog=catalog)
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert any(fragment in w for w in warnings)


def test_a_galaxy_trino_target_is_refused_before_anything_opens(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A build whose pricing connection fails degrades to a note and runs dbt
    anyway, so the refusal has to happen here too, and first."""

    _connection, _adapter, config = _trino(dbt_project_dir, deployment="galaxy")

    def unreachable(**_kwargs):
        raise AssertionError("a refused deployment opened a connection")

    monkeypatch.setattr("exmergo_dex_core.connect.open_adapter", unreachable)
    with pytest.raises(dev_target.DevTargetError, match="Starburst Galaxy"):
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)


def test_a_dex_rendered_trino_profile_can_be_capped(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    _connection, adapter, config = _trino(dbt_project_dir)
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    assert not any("cannot wind the confirmed budget down" in w for w in warnings)


def test_a_hand_written_trino_profile_warns_that_it_cannot_be_capped(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    _connection, adapter, config = _trino(dbt_project_dir, session_properties=False)
    _fake_open(monkeypatch, adapter)
    warnings = dev_target.check(dbt_project_dir, "dev", config, tmp_path)
    (warning,) = [w for w in warnings if "cannot wind the confirmed budget down" in w]
    assert "session_properties" in warning
    assert "DEX_TRINO_QUERY_MAX_RUN_TIME" in warning


def test_trino_drift_folds_case_and_reads_the_catalog_as_database(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    _connection, adapter, config = _trino(dbt_project_dir, dev_catalog="Lake")
    _fake_open(monkeypatch, adapter)
    # Profile database "Lake" against config "lake" is one catalog to Trino.
    config.trino.dev_catalog = "lake"
    dev_target.check(dbt_project_dir, "dev", config, tmp_path)

    config.trino.dev_catalog = "other"
    with pytest.raises(dev_target.DevTargetError, match=r"trino\.dev_catalog"):
        dev_target.check(dbt_project_dir, "dev", config, tmp_path)


def test_a_configured_duckdb_path_resolves_against_the_config_root(
    dbt_project_dir: Path, tmp_path: Path
):
    """#2143: with a supplied configuration's root pinned, the drift check
    resolves `duckdb.path` where the engine opens it, not in the checkout."""
    from exmergo_dex_core.config import DuckDBTarget

    base = tmp_path / "base"
    base.mkdir()
    (base / "shop.duckdb").write_text("", encoding="utf-8")
    (dbt_project_dir / "profiles.yml").write_text(
        "dex_test:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {(base / 'shop.duckdb').as_posix()}\n",
        encoding="utf-8",
    )
    config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path="shop.duckdb"))
    head = tmp_path / "head"
    dev_target.check(dbt_project_dir, "dev", config, head, config_root=base)
    with pytest.raises(dev_target.DevTargetError, match=r"duckdb\.path: shop\.duckdb"):
        dev_target.check(dbt_project_dir, "dev", config, head)


def _write_preflight_project(
    root: Path, profiles_yml: str, config_yml: str | None = None
) -> None:
    root.mkdir(parents=True, exist_ok=True)
    (root / "dbt_project.yml").write_text(
        "name: things\nversion: '1.0'\nprofile: things\n", encoding="utf-8"
    )
    (root / "models").mkdir()
    (root / "models" / "things.sql").write_text("select 1 as id\n", encoding="utf-8")
    (root / "profiles.yml").write_text(profiles_yml, encoding="utf-8")
    if config_yml is not None:
        (root / ".dex").mkdir()
        (root / ".dex" / "config.yml").write_text(config_yml, encoding="utf-8")


@pytest.mark.parametrize(
    ("profiles_yml", "config_yml", "expected_terms"),
    [
        (
            "things:\n  target: dev\n  outputs:\n    dev:\n"
            "      type: duckdb\n      path: other.duckdb\n",
            "connector: duckdb\nduckdb:\n  path: dev.duckdb\n",
            ("duckdb.path", "other.duckdb"),
        ),
        (
            "things:\n  target: dev\n  outputs:\n    dev:\n"
            "      type: duckdb\n      path: dev.duckdb\n",
            "connector: duckdb\nduckdb:\n  path: dev.duckdb\n",
            (),
        ),
        (
            "things:\n  target: dev\n  outputs:\n    dev:\n"
            "      type: bigquery\n"
            "      project: my-proj\n"
            "      dataset: \"{{ env_var('UNSET_BQ_DATASET') }}\"\n",
            "connector: bigquery\nbigquery:\n"
            "  project: my-proj\n  dev_dataset: dev_ds\n",
            ("UNSET_BQ_DATASET",),
        ),
        (
            "- a\n",
            "connector: duckdb\nduckdb:\n  path: dev.duckdb\n",
            (),
        ),
        (
            "things:\n  target: dev\n  outputs:\n    - a\n",
            "connector: duckdb\nduckdb:\n  path: dev.duckdb\n",
            (),
        ),
    ],
)
def test_transform_preflight_drift_and_profile_shapes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    profiles_yml: str,
    config_yml: str,
    expected_terms: tuple[str, ...],
):
    """#576: transform preflight reports drift or unresolved drift templates as
    warnings instead of raising, and degrades cleanly on malformed profiles."""
    from exmergo_dex_core import DexEngine

    monkeypatch.delenv("UNSET_BQ_DATASET", raising=False)
    _write_preflight_project(tmp_path, profiles_yml, config_yml)

    engine = DexEngine.from_repo(tmp_path)
    try:
        result = engine.preflight()
    finally:
        engine.close()

    if not expected_terms:
        assert result.warnings == []
    else:
        for term in expected_terms:
            assert any(term in warning for warning in result.warnings)


def test_transform_preflight_resolves_duckdb_path_against_config_root(tmp_path: Path):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.config import DuckDBTarget

    base = tmp_path / "base"
    base.mkdir()
    (base / "shop.duckdb").write_text("", encoding="utf-8")
    head = tmp_path / "head"
    _write_preflight_project(
        head,
        "things:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: duckdb\n"
        f"      path: {(base / 'shop.duckdb').as_posix()}\n",
    )
    config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path="shop.duckdb"))

    engine = DexEngine.from_repo(head, config=config, config_root=base)
    try:
        result = engine.preflight()
    finally:
        engine.close()

    assert result.warnings == []


@pytest.mark.parametrize(
    "profiles_yml",
    [
        "- a\n",
        "things:\n  target: dev\n  outputs:\n    - a\n",
    ],
)
def test_non_mapping_profiles_and_outputs_degrade_without_attribute_error(
    tmp_path: Path, profiles_yml: str
):
    from exmergo_dex_core.config import DuckDBTarget
    from exmergo_dex_core.dbt_project import target_identifiers

    _write_preflight_project(tmp_path, profiles_yml)
    config = DexConfig(connector="duckdb", duckdb=DuckDBTarget(path="dev.duckdb"))

    assert target_identifiers(tmp_path, "dev") == {}
    assert dev_target.target_output(tmp_path, "dev") == {}
    assert dev_target.check(tmp_path, "dev", config, tmp_path) == []
