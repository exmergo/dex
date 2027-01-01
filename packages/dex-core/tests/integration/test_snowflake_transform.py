"""Live transform against Snowflake: init a project wired to the transient
scratch database, plan and apply a trivial model, then a confirmed dev build
via dbt-snowflake. Writes land only in the scratch database (grants enforce
it: the CI role can write there and nowhere else); the database is transient
with zero retention, so anything teardown misses stores nothing durable."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest
import yaml

from .conftest import (
    SF_MAX_SECONDS,
    assert_downstream_run,
    assert_generated_test_parity,
    assert_ok,
    assert_raw_log_recipes,
    assert_unpivot_build,
    beside_parity,
    downstream_probe_edits,
    unpivot_fixture_edits,
)
from .test_snowflake_connect import run_cli, seed_repo

pytestmark = [pytest.mark.integration, pytest.mark.snowflake]

MODEL_NAME = "dex_probe"


@pytest.fixture(autouse=True)
def dbt_capable_connection():
    """Every test here starts from `transform init`, which refuses a
    workload-identity connection outright: dbt-snowflake authenticates by
    password, key pair, SSO, or OAuth token only (its profile carries no
    workload-identity provider field at all), so a rendered profile would fail
    every build with an opaque auth error.

    So this suite needs a durable credential and skips without one. CI runs it
    on a dedicated key-pair service user rather than the workload identity the
    rest of the Snowflake job uses; a local run discovers a key-pair or SSO
    connection. Drop this once dbt-snowflake grows workload-identity support
    and init renders it.
    """

    pytest.importorskip("dbt.adapters.snowflake")
    if os.environ.get("SNOWFLAKE_AUTHENTICATOR", "").upper() == "WORKLOAD_IDENTITY":
        pytest.skip("dbt needs a durable credential; workload identity not yet in dbt")


def assert_uptime_settled(built: dict, ledger: Path) -> None:
    """Warehouse time is accounted, and as uptime.

    The probe is a table, so dbt's CREATE TABLE AS runs on the warehouse: the
    build resumes it or finds it running, and either way Snowflake bills
    uptime. Dex's uptime model then says what that added and books the build's
    claim on the resume cycle as a `warehouse_claim` row in the spend ledger.
    The probe used to be dbt's default view, whose DDL Snowflake answers without
    a warehouse, so a build that found it suspended left it suspended and owed
    no uptime, and the note came and went with whatever ran before (#2007).

    A missing note or claim is Dex not modelling a build that held the
    warehouse. The claim is waived only where the note says the warehouse's
    state afterwards could not be read, the one path that notes without one. A
    build that left the warehouse idle owes at least its AUTO_SUSPEND tail, and
    one that resumed it at least the 60-second minimum.
    """

    seconds = built["data"]["spend"]["seconds_billed"]
    assert seconds >= 0
    uptime = [w for w in built["warnings"] if "no statement reported" in w]
    assert uptime, built["warnings"]
    rows = [
        json.loads(line) for line in ledger.read_text(encoding="utf-8").splitlines()
    ]
    claims = [
        row["warehouse_claim"]
        for row in rows
        if row.get("command") == "transform build" and row.get("warehouse_claim")
    ]
    if "could not be read" not in uptime[0]:
        assert claims, (uptime[0], rows)
    tail = re.search(r"its (\d+)-second AUTO_SUSPEND tail is charged", uptime[0])
    if tail:
        assert seconds >= int(tail.group(1))
    if "This command resumed" in uptime[0]:
        assert seconds >= 60


def test_init_plan_apply_build_into_the_scratch_database(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    root = str(tmp_path)
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)
    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    dev = profiles["analytics"]["outputs"]["dev"]
    assert dev["type"] == "snowflake"
    assert dev["warehouse"] == sf_warehouse
    assert dev["database"] == sf_scratch_database
    assert dev["schema"] == "DBT_DEV"
    assert dev["threads"] == 1
    # Discovery renders auth without ever persisting a credential value: a key
    # pair renders as a path to the key, a password as an env_var reference the
    # profile resolves at dbt runtime. Asserted against the rendered text, not
    # just the parsed keys, so any future auth branch that inlines a secret
    # trips this rather than quietly shipping one in a file dbt writes to disk.
    profile_text = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    assert "PRIVATE KEY" not in profile_text, "key material inlined into the profile"
    for secret_key in ("password", "token", "private_key"):
        rendered = str(dev.get(secret_key, ""))
        assert not rendered or "env_var" in rendered, f"{secret_key} inlined"

    edits_file = tmp_path / "edits.json"
    edits_file.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": f"models/staging/{MODEL_NAME}.sql",
                        "kind": "model_sql",
                        # A table, not dbt's default view: its CREATE
                        # TABLE AS needs the warehouse, so the build holds
                        # it whatever state it finds it in.
                        "content": (
                            "{{ config(materialized='table') }}\nselect 1 as id\n"
                        ),
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, planned = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "plan",
            "probe model",
            "--edits-file",
            str(edits_file),
        ],
        capsys,
    )
    assert rc == 0, planned
    rc, applied = run_cli(["--repo-root", root, "transform", "apply"], capsys)
    assert rc == 0, applied

    rc, built = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
            "--budget",
            str(SF_MAX_SECONDS * 10),  # a dbt build resumes the warehouse
        ],
        capsys,
    )
    assert rc == 0, built
    assert built["status"] == "ok"
    statuses = {n["name"]: n["status"] for n in built["data"]["nodes"]}
    assert statuses.get(MODEL_NAME) == "success"
    assert_uptime_settled(built, tmp_path / ".dex" / "spend.jsonl")

    # The relation exists exactly where the dev target points, then
    # best-effort cleanup; the transient database is the backstop.
    import snowflake.connector

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.connect import resolve_snowflake_connection

    params, _method = resolve_snowflake_connection(
        SnowflakeTarget(connection_name=sf_connection_name), os.environ, tmp_path
    )
    conn = snowflake.connector.connect(**params)
    try:
        cursor = conn.cursor()
        # Any object kind, so a probe built as something else still shows.
        cursor.execute(
            f"SHOW OBJECTS LIKE '{MODEL_NAME.upper()}' IN SCHEMA "
            f'"{sf_scratch_database}"."DBT_DEV"'
        )
        assert cursor.fetchall(), "the built model must exist in the dev schema"
        relation = f'"{sf_scratch_database}"."DBT_DEV"."{MODEL_NAME.upper()}"'
        cursor.execute(f"DROP TABLE IF EXISTS {relation}")
    finally:
        conn.close()


def test_a_first_verified_build_judges_the_dev_schema_it_creates(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """The dev schema does not exist until this build creates it, so the sweep
    has to resolve and list it after dbt has written, not while pricing."""

    import uuid

    import snowflake.connector

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.connect import resolve_snowflake_connection

    root = str(tmp_path)
    dev_schema = f"DBT_DEV_{uuid.uuid4().hex[:8].upper()}"
    seed_repo(
        tmp_path,
        sf_scratch_database,
        sf_warehouse,
        sf_connection_name,
        dev_schema=dev_schema,
    )
    params, _method = resolve_snowflake_connection(
        SnowflakeTarget(connection_name=sf_connection_name), os.environ, tmp_path
    )
    conn = snowflake.connector.connect(**params)
    try:
        cursor = conn.cursor()
        cursor.execute(
            f"SHOW SCHEMAS LIKE '{dev_schema}' IN DATABASE \"{sf_scratch_database}\""
        )
        assert not cursor.fetchall(), "the dev schema must not exist before the build"

        rc, envelope = run_cli(
            ["--repo-root", root, "transform", "init", "analytics"], capsys
        )
        assert_ok(rc, envelope)
        model = tmp_path / "analytics" / "models" / "marts" / "dim_nation.sql"
        model.parent.mkdir(parents=True, exist_ok=True)
        model.write_text(
            "{{ config(materialized='table') }}\n"
            "select n_nationkey, n_name from SNOWFLAKE_SAMPLE_DATA.TPCH_SF1.NATION\n",
            encoding="utf-8",
        )

        rc, built = run_cli(
            [
                "--repo-root",
                root,
                "transform",
                "build",
                "--verify",
                "--confirm",
                "--budget",
                str(SF_MAX_SECONDS * 10),  # a dbt build resumes the warehouse
            ],
            capsys,
        )
        assert rc == 0, built
        assert built["status"] == "ok"
        verification = built["data"]["verification"]
        assert verification["ran"] is True
        assert verification["scope"] == ["dim_nation"]
        assert "row_population" not in verification["suppressed"], verification
        assert (
            f"{sf_scratch_database}.{dev_schema}"
            in (built["connection"]["target"]["databases"])
        )
    finally:
        conn.cursor().execute(
            f'DROP SCHEMA IF EXISTS "{sf_scratch_database}"."{dev_schema}" CASCADE'
        )
        conn.close()


def test_unpivot_json_object_macro_builds_live(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    root = str(tmp_path)
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)
    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "macro", "unpivot_json_object"], capsys
    )
    assert_ok(rc, envelope)
    rc, envelope = run_cli(["--repo-root", root, "transform", "apply"], capsys)
    assert_ok(rc, envelope)

    edits_file = tmp_path / "edits.json"
    edits_file.write_text(
        json.dumps(
            unpivot_fixture_edits(
                lambda d: f"parse_json('{d}')", "cast(null as variant)"
            )
        ),
        encoding="utf-8",
    )
    rc, planned = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "plan",
            "unpivot fixture",
            "--edits-file",
            str(edits_file),
        ],
        capsys,
    )
    assert rc == 0, planned
    rc, applied = run_cli(["--repo-root", root, "transform", "apply"], capsys)
    assert rc == 0, applied

    rc, built = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
            "--budget",
            str(SF_MAX_SECONDS * 10),
        ],
        capsys,
    )
    assert rc == 0, built
    assert_unpivot_build(built)


def test_missing_dev_database_is_refused_before_the_cost_gate(
    tmp_path: Path, capsys, sf_warehouse, sf_connection_name
):
    """dbt creates schemas but never databases, so a `dev_database` that does not
    exist used to die inside dbt's `list_schemas` macro with an opaque
    `002043: Object does not exist`. The preflight is free and runs before the
    confirm handshake, so this refuses without `--confirm` and without spend."""

    root = str(tmp_path)
    seed_repo(tmp_path, "DEX_NO_SUCH_DEV_DATABASE", sf_warehouse, sf_connection_name)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "build", "--target", "dev"], capsys
    )
    assert rc == 1
    assert envelope["status"] == "error"
    error = envelope["errors"][0]
    assert "DEX_NO_SUCH_DEV_DATABASE" in error
    assert "CREATE DATABASE IF NOT EXISTS DEX_NO_SUCH_DEV_DATABASE" in error
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_config_drift_from_the_rendered_profile_is_refused(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """`transform init` renders config into profiles.yml, which dbt then reads.
    A later config edit that never reached the profile must not build silently
    against the old target."""

    root = str(tmp_path)
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)

    config_path = tmp_path / ".dex" / "config.yml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["snowflake"]["dev_database"] = "DEX_RETARGETED_ELSEWHERE"
    config_path.write_text(yaml.safe_dump(config), encoding="utf-8")

    rc, envelope = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
            "--budget",
            str(SF_MAX_SECONDS),
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    error = envelope["errors"][0]
    assert "DEX_RETARGETED_ELSEWHERE" in error
    assert sf_scratch_database in error
    assert "disagree about the dev target" in error


def test_mutation_coverage_prices_in_seconds_and_materializes_nothing(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """The compute-time half of the cost contract, and the isolation guarantee.

    Snowflake prices the batch in warehouse-seconds from a heuristic rather than
    a dry run, so what matters here is that one estimate covers every mutant and
    that the confirmed run settles seconds against the same command. The dev
    schema is checked before and after: an ephemeral mutant creates no object,
    so a run that left one behind would be writing where dex promised not to.
    """

    root = str(tmp_path)
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)

    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)

    model = "dex_mutation_probe"
    edits_file = tmp_path / "edits.json"
    edits_file.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": f"models/staging/{model}.sql",
                        "kind": "model_sql",
                        "content": (
                            "select column1 as id, column2 as amount\n"
                            "from values (1, 10), (2, 200)\n"
                            "where column2 > 5\n"
                        ),
                    },
                    {
                        "path": "models/staging/schema.yml",
                        "kind": "schema_yml",
                        "content": (
                            "version: 2\n"
                            "models:\n"
                            f"  - name: {model}\n"
                            "    columns:\n"
                            "      - name: id\n"
                            "        data_tests: [not_null, unique]\n"
                        ),
                    },
                ]
            }
        ),
        encoding="utf-8",
    )
    rc, planned = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "plan",
            "mutation probe",
            "--edits-file",
            str(edits_file),
        ],
        capsys,
    )
    assert rc == 0, planned
    rc, applied = run_cli(["--repo-root", root, "transform", "apply"], capsys)
    assert rc == 0, applied

    import snowflake.connector

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.connect import resolve_snowflake_connection

    params, _method = resolve_snowflake_connection(
        SnowflakeTarget(connection_name=sf_connection_name), os.environ, tmp_path
    )
    conn = snowflake.connector.connect(**params)

    def objects() -> set:
        cursor = conn.cursor()
        cursor.execute(f'SHOW OBJECTS IN SCHEMA "{sf_scratch_database}"."DBT_DEV"')
        return beside_parity(row[1] for row in cursor.fetchall())

    try:
        before = objects()

        rc, unconfirmed = run_cli(
            ["--repo-root", root, "transform", "test", "--mutate", model], capsys
        )
        assert unconfirmed["status"] == "needs_confirmation", unconfirmed
        assert unconfirmed["cost"]["paradigm"] == "compute_time"
        assert unconfirmed["cost"]["estimate"] is not None

        rc, measured = run_cli(
            [
                "--repo-root",
                root,
                "transform",
                "test",
                "--mutate",
                model,
                "--max-mutants",
                "2",
                "--confirm",
                "--budget",
                str(SF_MAX_SECONDS * 10),
            ],
            capsys,
        )
        assert rc == 0, measured
        assert measured["status"] == "ok"
        data = measured["data"]
        assert data["counts"]["generated"] == 2
        assert data["spend"]["seconds_billed"] >= 0

        # Asked for, the equivalence check goes into the same single estimate,
        # in seconds, and the confirmed run labels the survivor.
        equivalence_run = [
            "--repo-root",
            root,
            "transform",
            "test",
            "--mutate",
            model,
            "--max-mutants",
            "1",
            "--check-equivalence",
        ]
        rc, unconfirmed = run_cli(equivalence_run, capsys)
        assert unconfirmed["status"] == "needs_confirmation", unconfirmed
        assert unconfirmed["cost"]["paradigm"] == "compute_time"
        lines = unconfirmed["data"].get("per_table_seconds") or {}
        assert "(equivalence self-check)" in lines, lines
        assert "(equivalence checks, if every mutant survives)" in lines, lines

        rc, labelled = run_cli(
            [*equivalence_run, "--confirm", "--budget", str(SF_MAX_SECONDS * 10)],
            capsys,
        )
        assert rc == 0, labelled
        data = labelled["data"]
        assert data["equivalence"]["self_check"] == "reproducible", data
        survivor = data["mutants"][0]
        # The amounts are 10 and 200, so no row sits on the boundary at 5.
        assert survivor["operator"] == "comparison"
        assert survivor["equivalence"]["status"] == "equivalent", survivor
        assert survivor["equivalence"]["baseline_rows"] == 2
        assert data["spend"]["seconds_billed"] >= 0

        assert objects() == before
    finally:
        cursor = conn.cursor()
        cursor.execute(
            f'DROP VIEW IF EXISTS "{sf_scratch_database}"."DBT_DEV"."{model.upper()}"'
        )
        conn.close()


def test_mutation_downstream_tests_catch_what_the_models_own_miss_live(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """transform test --mutate --downstream (#648) on Snowflake: opt-in, priced
    in warehouse-seconds into the one estimate, and the mart's count test
    catches the dropped filter. The dev schema gains no object."""

    root = str(tmp_path)
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)
    rc, envelope = run_cli(
        ["--repo-root", root, "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)
    edits_file = tmp_path / "edits.json"
    edits_file.write_text(
        json.dumps(
            downstream_probe_edits(
                "select column1 as id, column2 as amount "
                "from values (1, 10), (2, 200), (3, 1)"
            )
        ),
        encoding="utf-8",
    )
    rc, planned = run_cli(
        [
            "--repo-root",
            root,
            "transform",
            "plan",
            "downstream mutation probe",
            "--edits-file",
            str(edits_file),
        ],
        capsys,
    )
    assert rc == 0, planned
    rc, applied = run_cli(["--repo-root", root, "transform", "apply"], capsys)
    assert rc == 0, applied

    import snowflake.connector

    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.connect import resolve_snowflake_connection

    params, _method = resolve_snowflake_connection(
        SnowflakeTarget(connection_name=sf_connection_name), os.environ, tmp_path
    )
    conn = snowflake.connector.connect(**params)

    def objects() -> set:
        # Every namespace this project's dbt can write: the dev schema and the
        # schemas dbt derives from it (`DBT_DEV_<name>`, a package's or a
        # folder's `+schema`). The rest of the database is other suites' scratch,
        # which CI's other groups create and drop while this one runs
        # (tests/integration_groups.py).
        cursor = conn.cursor()
        cursor.execute(f'SHOW OBJECTS IN DATABASE "{sf_scratch_database}"')
        return beside_parity(
            (row[4], row[1])
            for row in cursor.fetchall()
            if row[4] == "DBT_DEV" or row[4].startswith("DBT_DEV_")
        )

    try:
        before = objects()
        assert_downstream_run(run_cli, capsys, root, SF_MAX_SECONDS * 10)
        assert objects() == before
    finally:
        conn.close()


def test_generated_tests_agree_with_maintain_verify_live(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """The generated-test parity harness (#1450, #1451) on Snowflake: each generated
    test and `maintain verify` agree on a violating and a clean fixture."""
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)
    rc, envelope = run_cli(
        ["--repo-root", str(tmp_path), "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)
    # The scratch database is transient; its tables go with it.
    assert_generated_test_parity(
        run_cli, capsys, tmp_path, connector="snowflake", budget=SF_MAX_SECONDS * 72
    )


def test_the_raw_log_recipes_hold_their_rows_live(
    tmp_path: Path, capsys, sf_scratch_database, sf_warehouse, sf_connection_name
):
    """Each staging recipe of a declared raw log (#2113) on Snowflake: the rows owed on
    DuckDB, through three rounds of loads."""
    seed_repo(tmp_path, sf_scratch_database, sf_warehouse, sf_connection_name)
    rc, envelope = run_cli(
        ["--repo-root", str(tmp_path), "transform", "init", "analytics"], capsys
    )
    assert_ok(rc, envelope)
    # The scratch database is transient; its tables go with it.
    assert_raw_log_recipes(
        run_cli,
        capsys,
        tmp_path,
        connector="snowflake",
        schema="dbt_dev",
        database=sf_scratch_database,
        budget=SF_MAX_SECONDS * 12,
    )
