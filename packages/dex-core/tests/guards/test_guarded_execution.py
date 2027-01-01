"""What the provider enforces on a guarded build, and what it cannot.

`transform build` refuses a prod target, prices the run, and takes the confirm
handshake, all in this process. Once the work is handed to a dbt subprocess the
question is different: what does the warehouse itself enforce. These assert the
report answers that from the project's rendered profile rather than from what
dex would have written, and that a connector with nothing to enforce says so.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from exmergo_dex_core.adapters import adapter_declarations
from exmergo_dex_core.config import DexConfig, GuardConfig
from exmergo_dex_core.envelope import EstimateQuality, Paradigm
from exmergo_dex_core.guards.execution import (
    guarded_execution_preflight,
    guarded_statement_verdict,
)
from exmergo_dex_core.guards.sql_guard import (
    NotSelectOnlyError,
    RefusalReason,
    assert_select_only,
)


def _profile(project: Path, connector: str, dev: dict) -> None:
    import yaml

    (project / "profiles.yml").write_text(
        yaml.safe_dump(
            {
                "dex_test": {
                    "target": "dev",
                    "outputs": {"dev": {"type": connector, **dev}},
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )


def test_duckdb_names_the_absence_of_a_provider_side_control(dbt_project_dir: Path):
    """A target called `dev` is not by itself evidence of anything.

    DuckDB has no service to enforce a limit, and reporting a healthy preflight
    for it would be the exact false safety claim this report exists to prevent.
    """

    report = guarded_execution_preflight(
        adapter_declarations("duckdb"), project_dir=dbt_project_dir
    )
    assert report.connector == "duckdb"
    assert report.paradigm is Paradigm.FREE_LOCAL
    assert report.binding is False
    assert any("no provider-side spend control" in u for u in report.unsupported)
    # Read-only is a real guarantee and is reported as one, with what it does
    # and does not bound spelled out.
    (control,) = report.controls
    assert control.name == "read_only"
    assert "bounds nothing a dbt build writes" in control.detail


def test_bigquery_reports_the_cap_the_profile_actually_carries(dbt_project_dir: Path):
    _profile(
        dbt_project_dir,
        "bigquery",
        {"project": "p", "dataset": "d", "maximum_bytes_billed": 1_000_000},
    )
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    assert report.estimate_quality is EstimateQuality.EXACT
    (control,) = [c for c in report.controls if c.name == "maximum_bytes_billed"]
    assert control.value == 1_000_000
    assert control.binds == "statement"
    assert control.unit == "bytes"
    # The provenance is the point: it was written when the project was
    # initialized, from the ceiling configured then, and a later --budget does
    # not move it.
    assert control.source == "profile"
    assert "--budget does not move it" in control.detail
    assert any("wall-clock" in u for u in report.unsupported)


def test_a_profile_with_no_cap_says_nothing_binds_rather_than_staying_quiet(
    dbt_project_dir: Path,
):
    _profile(dbt_project_dir, "bigquery", {"project": "p", "dataset": "d"})
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is False
    assert report.controls == []
    assert any("nothing bounds a statement that outruns it" in n for n in report.notes)


def test_reading_no_project_is_reported_as_such_rather_than_nothing_binds(
    dbt_project_dir: Path,
):
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED)
    )
    assert report.binding is False
    assert any("no project was read" in n for n in report.notes)


def test_a_missing_dev_output_is_named_rather_than_read_as_uncapped(
    dbt_project_dir: Path,
):
    (dbt_project_dir / "profiles.yml").unlink()
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )
    assert report.binding is False
    assert any("could not read what binds" in n for n in report.notes)


def test_postgres_reports_the_cap_that_follows_this_runs_budget(dbt_project_dir: Path):
    """The one class of connector where the cap follows the budget of the run
    rather than whatever was configured when the profile was written."""

    _profile(dbt_project_dir, "postgres", {"host": "h", "dbname": "d"})
    config = DexConfig()
    config.budget.ceiling = 45.0
    report = guarded_execution_preflight(
        adapter_declarations("postgres", Paradigm.DB_LOAD),
        project_dir=dbt_project_dir,
        config=config,
    )
    (control,) = [c for c in report.controls if c.source == "budget"]
    assert control.value == 45.0
    assert control.binds == "statement"
    assert "follows the budget" in control.detail


def test_clickhouse_without_the_env_references_reports_nothing_binding(
    dbt_project_dir: Path,
):
    """A hand-written profile builds fine and cannot be capped, and saying so is
    the difference between a build that was capped and one that reports it was."""

    _profile(dbt_project_dir, "clickhouse", {"host": "h", "database": "d"})
    config = DexConfig()
    config.budget.ceiling = 30.0
    report = guarded_execution_preflight(
        adapter_declarations("clickhouse", Paradigm.DB_LOAD),
        project_dir=dbt_project_dir,
        config=config,
    )
    assert report.binding is False
    assert any("custom_settings do not reference" in n for n in report.notes)


@pytest.mark.parametrize(
    ("sql", "dialect", "reason"),
    [
        ("CALL my_proc(1)", "snowflake", RefusalReason.STORED_PROCEDURE_OR_CALL),
        ("EXECUTE IMMEDIATE 'select 1'", "bigquery", RefusalReason.DYNAMIC_SQL),
        ("drop table t", "duckdb", RefusalReason.DDL),
        ("create function f() as 1", "duckdb", RefusalReason.DDL),
        ("insert into t values (1)", "duckdb", RefusalReason.WRITE),
        ("select 1; select 2", "duckdb", RefusalReason.MULTI_STATEMENT),
    ],
)
def test_a_refusal_carries_a_name_rather_than_a_parser_node_type(sql, dialect, reason):
    """sqlglot funnels every procedural and dynamic form into `Command`, so a
    message quoting that class tells a host nothing it can branch on."""

    with pytest.raises(NotSelectOnlyError) as caught:
        assert_select_only(sql, dialect=dialect)
    assert caught.value.reason is reason


def test_the_function_allowlist_is_off_until_a_caller_supplies_one():
    """On by default would refuse working builds on every warehouse with local
    functions the engine has never heard of."""

    sql = "select my_udf(x) as v from t"
    assert guarded_statement_verdict(sql, node="m", dialect="duckdb").allowed is True
    assert (
        guarded_statement_verdict(
            sql, node="m", dialect="duckdb", approved_functions=set()
        ).allowed
        is True
    )


def test_an_unapproved_function_is_refused_by_name_when_the_allowlist_is_on():
    verdict = guarded_statement_verdict(
        "select my_udf(x) as v from t",
        node="fct_orders",
        dialect="duckdb",
        approved_functions={"other_udf"},
    )
    assert verdict.allowed is False
    assert verdict.reason == "unapproved_function"
    assert "my_udf" in verdict.detail
    assert verdict.node == "fct_orders"


def test_a_dialect_builtin_is_never_an_unapproved_function():
    """sqlglot models a builtin, so only what it could not model reaches the
    allowlist; a project's own UDF does and `count` does not."""

    verdict = guarded_statement_verdict(
        "select count(*) as n, sum(x) as s from t",
        node="m",
        dialect="duckdb",
        approved_functions={"nothing"},
    )
    assert verdict.allowed is True


def test_a_statement_that_cannot_be_parsed_is_refused_rather_than_passed():
    verdict = guarded_statement_verdict("select from where", node="m", dialect="duckdb")
    assert verdict.allowed is False


def test_the_allowlist_config_is_empty_by_default():
    assert GuardConfig().approved_functions == []
    assert DexConfig().guards.approved_functions == []


def test_snowflake_names_the_uptime_it_bills_outside_any_statement(
    dbt_project_dir: Path,
):
    """A statement timeout bounds statements, and Snowflake bills the warehouse
    for being up: the resume minimum and the idle tail are spend no
    statement-level control can stop."""

    _profile(
        dbt_project_dir,
        "snowflake",
        {"account": "a", "user": "u", "database": "d", "schema": "s", "warehouse": "w"},
    )
    report = guarded_execution_preflight(
        adapter_declarations("snowflake", Paradigm.COMPUTE_TIME),
        project_dir=dbt_project_dir,
    )
    assert any(
        "60-second minimum each time it resumes" in u and "AUTO_SUSPEND" in u
        for u in report.unsupported
    )


@pytest.mark.parametrize(
    ("dialect", "sql", "expected"),
    [
        ("duckdb", "select * from 'orders.parquet'", "external_access"),
        ("duckdb", "select * from query_table('orders')", "dynamic_sql"),
        ("duckdb", "select * from read_csv('orders.csv')", "external_access"),
        ("duckdb", "select 1 /* CALL score() */ as x, 'query(1)' as y", None),
        ("duckdb", "select sum(score(x)) from orders", "unapproved_function"),
        ("bigquery", "select * from external_query('c','select 1')", "external_access"),
        ("bigquery", "select dev.remote_score(1)", "unapproved_function"),
        ("bigquery", "begin select 1; end", "dynamic_sql"),
        ("snowflake", "select $1 from @landing/orders.csv", "external_access"),
        ("snowflake", "select * from identifier($relation)", "dynamic_sql"),
        ("snowflake", "select SNOWFLAKE.CORTEX.COMPLETE('m','p')", "external_access"),
        ("snowflake", "EXEC procedure_name", "stored_procedure_or_call"),
    ],
)
def test_subset_precedence(dialect, sql, expected):
    verdict = guarded_statement_verdict(
        sql,
        node="model.p.m",
        dialect=dialect,
        guarded_subset=True,
        approved_functions={
            "read_csv",
            "external_query",
            "remote_score",
            "snowflake.cortex.complete",
            "query_table",
        },
    )
    assert verdict.reason == expected


def test_qualified_approval_matches_bigquery_quoted_path():
    for spelling in ("dev.score", "`dev.score`"):
        assert guarded_statement_verdict(
            f"select {spelling}(1)",
            node="model.p.m",
            dialect="bigquery",
            guarded_subset=True,
            approved_functions={"dev.score"},
        ).allowed


def test_bigquery_resolves_env_var_cap_in_profile(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch
):
    """#576: a templated provider control with env_var set is reported with its
    resolved numeric value rather than skipped as absent."""

    _profile(
        dbt_project_dir,
        "bigquery",
        {
            "project": "p",
            "dataset": "d",
            "maximum_bytes_billed": "{{ env_var('MAX_BYTES') }}",
        },
    )
    monkeypatch.setenv("MAX_BYTES", "2500000")
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    (control,) = [c for c in report.controls if c.name == "maximum_bytes_billed"]
    assert control.value == 2_500_000.0
    assert control.source == "profile"
    assert control.unit == "bytes"


def test_bigquery_uses_env_var_default_when_unset(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch
):
    _profile(
        dbt_project_dir,
        "bigquery",
        {
            "project": "p",
            "dataset": "d",
            "maximum_bytes_billed": "{{ env_var('MAX_BYTES', '2000000') }}",
        },
    )
    monkeypatch.delenv("MAX_BYTES", raising=False)
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    (control,) = [c for c in report.controls if c.name == "maximum_bytes_billed"]
    assert control.value == 2_000_000.0


@pytest.mark.parametrize(
    "template",
    [
        "{{ env_var('MAX_BYTES') }}",
        "{{ var('max_bytes') }}",
    ],
)
def test_unresolved_templated_control_is_reported_as_present_unknown(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch, template: str
):
    """#576: a control whose template cannot be resolved is reported as present
    with value unknown rather than dropped as absent."""

    _profile(
        dbt_project_dir,
        "bigquery",
        {"project": "p", "dataset": "d", "maximum_bytes_billed": template},
    )
    monkeypatch.delenv("MAX_BYTES", raising=False)
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    (control,) = [c for c in report.controls if c.name == "maximum_bytes_billed"]
    assert control.value is None
    assert "value unknown" in control.detail


@pytest.mark.parametrize("raw_value", ["", "not-a-number", "inf", "nan"])
def test_non_numeric_resolved_env_var_cap_is_not_counted_as_binding(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch, raw_value: str
):
    _profile(
        dbt_project_dir,
        "bigquery",
        {
            "project": "p",
            "dataset": "d",
            "maximum_bytes_billed": "{{ env_var('MAX_BYTES') }}",
        },
    )
    monkeypatch.setenv("MAX_BYTES", raw_value)
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is False
    assert report.controls == []


def test_templated_snowflake_query_tag_is_not_counted_as_a_cap(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch
):
    _profile(
        dbt_project_dir,
        "snowflake",
        {
            "account": "a",
            "user": "u",
            "database": "d",
            "schema": "s",
            "warehouse": "w",
            "query_tag": "{{ env_var('QUERY_TAG') }}",
        },
    )
    monkeypatch.delenv("QUERY_TAG", raising=False)
    report = guarded_execution_preflight(
        adapter_declarations("snowflake", Paradigm.COMPUTE_TIME),
        project_dir=dbt_project_dir,
    )

    assert report.binding is False
    assert report.controls == []


@pytest.mark.parametrize("env_value", [None, "300"])
def test_databricks_templated_non_timeout_session_property_is_not_a_control(
    dbt_project_dir: Path, monkeypatch: pytest.MonkeyPatch, env_value: str | None
):
    _profile(
        dbt_project_dir,
        "databricks",
        {
            "host": "h",
            "http_path": "/sql",
            "schema": "s",
            "session_properties": {"query_tag": "{{ env_var('X') }}"},
        },
    )
    if env_value is None:
        monkeypatch.delenv("X", raising=False)
    else:
        monkeypatch.setenv("X", env_value)
    report = guarded_execution_preflight(
        adapter_declarations("databricks", Paradigm.COMPUTE_TIME),
        project_dir=dbt_project_dir,
    )

    assert report.binding is False
    assert report.controls == []


@pytest.mark.parametrize(
    ("key", "env_value", "expected_value"),
    [
        ("STATEMENT_TIMEOUT", "300", 300.0),
        ("statement_timeout", None, None),
    ],
)
def test_databricks_session_properties_resolves_statement_timeout_template(
    dbt_project_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    key: str,
    env_value: str | None,
    expected_value: float | None,
):
    _profile(
        dbt_project_dir,
        "databricks",
        {
            "host": "h",
            "http_path": "/sql",
            "schema": "s",
            "session_properties": {key: "{{ env_var('TIMEOUT') }}"},
        },
    )
    if env_value is None:
        monkeypatch.delenv("TIMEOUT", raising=False)
    else:
        monkeypatch.setenv("TIMEOUT", env_value)
    report = guarded_execution_preflight(
        adapter_declarations("databricks", Paradigm.COMPUTE_TIME),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    (control,) = report.controls
    assert control.name == key
    assert control.value == expected_value
    if expected_value is None:
        assert "value unknown" in control.detail


def test_databricks_session_properties_keeps_direct_numeric_control(
    dbt_project_dir: Path,
):
    _profile(
        dbt_project_dir,
        "databricks",
        {
            "host": "h",
            "http_path": "/sql",
            "schema": "s",
            "session_properties": {"custom_timeout": 300},
        },
    )
    report = guarded_execution_preflight(
        adapter_declarations("databricks", Paradigm.COMPUTE_TIME),
        project_dir=dbt_project_dir,
    )

    assert report.binding is True
    (control,) = report.controls
    assert control.name == "custom_timeout"
    assert control.value == 300.0


def test_bool_literal_profile_control_is_not_counted_as_binding(dbt_project_dir: Path):
    _profile(
        dbt_project_dir,
        "bigquery",
        {"project": "p", "dataset": "d", "maximum_bytes_billed": True},
    )
    report = guarded_execution_preflight(
        adapter_declarations("bigquery", Paradigm.BYTES_SCANNED),
        project_dir=dbt_project_dir,
    )

    assert report.binding is False
    assert report.controls == []
