"""`transform init`: engine-owned dbt bootstrap. Strictly additive, and the
connector never falls through to a default."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.transform.validate import find_inlined_secret

CONNECTORS = ("duckdb", "snowflake", "bigquery", "databricks", "postgres")


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    return rc, json.loads(out)


def _init_argv(repo: Path, *extra: str, name: str = "analytics") -> list[str]:
    return ["--repo-root", str(repo), "transform", "init", name, *extra]


@pytest.fixture(autouse=True)
def init_profiles_pass_the_secret_guard(tmp_path: Path):
    """Every profiles.yml init writes passes the plan-time inlined-secret guard.

    The guard also reads the current file on every later profiles_yml edit, so a
    profile init renders that the guard refuses would refuse every edit in that
    project. This covers each connector's key names and env_var defaults
    (key-pair `private_key_path`, Trino `jwt_token`, the `''` defaults) in one
    place rather than one assertion per test.
    """

    yield
    for profile in tmp_path.rglob("profiles.yml"):
        content = profile.read_text(encoding="utf-8")
        assert find_inlined_secret(content) is None, profile


@pytest.fixture(autouse=True)
def no_warehouse(request, monkeypatch):
    """No connection reachable by default: init's content preflight must degrade,
    not wander onto a real account through ambient credentials. Tests that
    exercise the preflight replace this with a fake adapter; the composed-flow
    tests that genuinely open local duckdb opt out via the live_open_adapter
    marker."""

    if "live_open_adapter" in request.keywords:
        return

    def unreachable(**_kwargs):
        raise RuntimeError("no connection discovered")

    _patch_open_adapter(monkeypatch, unreachable)


def _patch_open_adapter(monkeypatch, replacement):
    # One seam is enough now: the engine is the only caller of open_adapter, and
    # it resolves it off the connect module at call time, so there is no
    # import-time binding elsewhere that could keep serving the real function.
    import exmergo_dex_core.connect as connect_mod

    monkeypatch.setattr(connect_mod, "open_adapter", replacement)


def _fake_open(monkeypatch, adapter):
    _patch_open_adapter(monkeypatch, lambda **_kwargs: adapter)


def test_init_bootstraps_a_project_end_to_end(
    duckdb_file: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["data"]["project_name"] == "analytics"
    assert envelope["data"]["project_dir"] == "analytics"
    assert envelope["data"]["connector"] == "duckdb"
    assert envelope["data"]["connector_source"] == "flag"

    project = tmp_path / "analytics"
    assert (project / "dbt_project.yml").is_file()
    assert (project / "profiles.yml").is_file()
    assert (project / "models" / "staging").is_dir()
    assert (project / "models" / "marts").is_dir()

    ops = {d["path"]: d["op"] for d in envelope["diffs"]}
    assert ops["analytics/dbt_project.yml"] == "create"
    assert ops["analytics/profiles.yml"] == "create"
    assert ops[".dex/config.yml"] == "create"

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["connector"] == "duckdb"
    assert config["dbt_project_dir"] == "analytics"
    assert config["dbt_target"] == "dev"
    # The fixture's warehouse sits inside the repo, so init commits it
    # repo-relative rather than leaking the author's absolute path (#642).
    assert config["duckdb"]["path"] == "warehouse.duckdb"

    profiles = yaml.safe_load((project / "profiles.yml").read_text(encoding="utf-8"))
    assert profiles["analytics"]["target"] == "dev"
    assert set(profiles["analytics"]["outputs"]) == {"dev"}
    # Project-relative, because dbt resolves profile paths against its cwd.
    assert profiles["analytics"]["outputs"]["dev"] == {
        "type": "duckdb",
        "path": "../warehouse.duckdb",
    }


# --- portable warehouse paths: nothing absolute leaks into committed files ----


def test_init_writes_no_absolute_path_for_an_in_repo_warehouse(tmp_path: Path, capsys):
    """The issue #642 repro, verbatim: a relative ``--path`` must not come back
    as an absolute one, in either committed file."""

    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", "warehouse/x.duckdb"),
        capsys,
    )
    assert rc == 0, envelope
    project = tmp_path / "analytics"

    config_text = (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    profiles_text = (project / "profiles.yml").read_text(encoding="utf-8")
    # Neither committed file may carry the author's absolute path.
    assert str(tmp_path) not in config_text
    assert str(tmp_path) not in profiles_text

    config = yaml.safe_load(config_text)
    assert config["duckdb"]["path"] == "warehouse/x.duckdb"
    profiles = yaml.safe_load(profiles_text)
    assert profiles["analytics"]["outputs"]["dev"] == {
        "type": "duckdb",
        "path": "../warehouse/x.duckdb",
    }
    # The envelope reports which form was chosen, so a caller never has to
    # open the files to find out.
    assert envelope["data"]["warehouse_path"] == "warehouse/x.duckdb"


def test_init_preserves_comments_and_unread_keys_in_an_existing_config(
    tmp_path: Path, capsys
):
    """Issue #555: ``transform init`` must not rewrite an existing config through
    a full YAML dump. Comments, unread keys, and an explicit ``null`` seed have
    to survive; only the keys init itself sets may change."""

    dex = tmp_path / ".dex"
    dex.mkdir()
    (dex / "config.yml").write_text(
        "# Settings for this repo; the comments carry the reasoning.\n"
        "connector: duckdb\n"
        "duckdb:\n"
        "  path: warehouse.duckdb   # the shared dev copy\n"
        "cluster:\n"
        "  sample_seed: null        # a fresh draw per run, on purpose\n"
        "unknown_future_key: keep_me\n",
        encoding="utf-8",
    )
    (tmp_path / "warehouse.duckdb").write_bytes(b"")

    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", "warehouse.duckdb"),
        capsys,
    )
    assert rc == 0, envelope

    text = (dex / "config.yml").read_text(encoding="utf-8")
    assert "Settings for this repo" in text
    assert "the shared dev copy" in text
    assert "a fresh draw per run" in text
    assert "sample_seed: null" in text
    assert "unknown_future_key: keep_me" in text
    assert "cluster: {}" not in text

    config = yaml.safe_load(text)
    assert config["connector"] == "duckdb"
    assert config["dbt_project_dir"] == "analytics"
    assert config["dbt_target"] == "dev"
    assert config["duckdb"]["path"] == "warehouse.duckdb"
    assert config["cluster"]["sample_seed"] is None
    assert config["unknown_future_key"] == "keep_me"
    assert str(tmp_path) not in text


def test_init_keeps_an_absolute_path_for_a_warehouse_outside_the_repo(
    tmp_path: Path, capsys
):
    """A warehouse outside the repo cannot be named relatively and still
    resolve, so it stays absolute in both files."""

    repo = tmp_path / "repo"
    repo.mkdir()
    outside = tmp_path / "elsewhere" / "wh.duckdb"
    rc, envelope = _run(
        _init_argv(repo, "--connector", "duckdb", "--path", str(outside)),
        capsys,
    )
    assert rc == 0, envelope

    config = yaml.safe_load((repo / ".dex" / "config.yml").read_text(encoding="utf-8"))
    assert config["duckdb"]["path"] == str(outside)
    profiles = yaml.safe_load(
        (repo / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    assert profiles["analytics"]["outputs"]["dev"]["path"] == str(outside)
    assert envelope["data"]["warehouse_path"] == str(outside)


def test_init_passes_the_dev_target_check_with_relative_paths(tmp_path: Path, capsys):
    """`transform build --target dev` runs the dev-target check right after
    init: the config path resolves against the repo root, the profile path
    against the project dir, and the two must land on the same file."""

    warehouse = tmp_path / "warehouse" / "x.duckdb"
    warehouse.parent.mkdir(parents=True)
    # Existence is all the namespace check looks at; nothing opens the file.
    warehouse.write_bytes(b"")
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", "warehouse/x.duckdb"),
        capsys,
    )
    assert rc == 0, envelope

    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.transform import dev_target

    config = load_config(tmp_path)
    assert config.connector == "duckdb"
    # No store or connection, exactly how a free/local build wires it up.
    warnings = dev_target.check(
        tmp_path / "analytics", "dev", config, tmp_path, store=None, connection=None
    )
    assert warnings == []


@pytest.mark.skipif(os.name != "posix", reason="mode bits are synthetic on Windows")
def test_init_writes_profiles_owner_only(duckdb_file: Path, tmp_path: Path, capsys):
    """The profile init renders holds no secret, but it is where a user later
    pastes one, so it starts 0600 rather than whatever the umask gives. The rest
    of the scaffold keeps the umask's mode."""

    previous = os.umask(0o022)
    try:
        rc, envelope = _run(
            _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
            capsys,
        )
    finally:
        os.umask(previous)
    assert rc == 0, envelope
    project = tmp_path / "analytics"
    assert (project / "profiles.yml").stat().st_mode & 0o777 == 0o600
    assert (project / "dbt_project.yml").stat().st_mode & 0o777 == 0o644


@pytest.mark.live_open_adapter
def test_init_makes_the_choices_ambient_for_the_composed_flow(
    duckdb_file: Path, tmp_path: Path, capsys
):
    # After init, explore map and transform plan need no flags: the warehouse
    # path and the project dir both come from the config init wrote back.
    rc, _ = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 0

    rc, envelope = _run(["--repo-root", str(tmp_path), "explore", "map"], capsys)
    assert rc == 0, envelope
    assert envelope["status"] == "ok"

    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "plan",
            "stage customers",
            "--scaffold",
            "customers",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert "models/staging/stg_customers.sql" in envelope["data"]["paths"]


def test_bare_init_without_a_connector_is_refused(tmp_path: Path, capsys):
    rc, envelope = _run(_init_argv(tmp_path), capsys)
    assert rc == 1
    assert envelope["status"] == "error"
    for connector in CONNECTORS:
        assert connector in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_config_declared_connector_is_accepted_and_attributed(
    duckdb_file: Path, tmp_path: Path, capsys
):
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {duckdb_file}\n", encoding="utf-8"
    )
    rc, envelope = _run(_init_argv(tmp_path), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "duckdb"
    assert envelope["data"]["connector_source"] == "config"
    ops = {d["path"]: d["op"] for d in envelope["diffs"]}
    assert ops[".dex/config.yml"] == "update"


def test_init_refuses_when_a_project_exists_at_the_repo_root(
    duckdb_file: Path, tmp_path: Path, capsys
):
    (tmp_path / "dbt_project.yml").write_text("name: existing\n", encoding="utf-8")
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 1
    assert "already exists" in envelope["errors"][0]


def test_init_refuses_when_a_project_exists_in_a_child_dir(
    dbt_project_dir: Path, duckdb_file: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(duckdb_file),
            name="fresh",
        ),
        capsys,
    )
    assert rc == 1
    assert "already exists" in envelope["errors"][0]
    assert str(dbt_project_dir) in envelope["errors"][0]
    assert not (tmp_path / "fresh").exists()


def _seed_snowflake_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"snowflake": target}), encoding="utf-8"
    )


def _patch_snowflake_discovery(monkeypatch, params: dict):
    # The renderer resolves the connection at call time from connect.py, so
    # patching there keeps the real rendering logic under test.
    import exmergo_dex_core.connect as connect_mod

    monkeypatch.setattr(
        connect_mod,
        "resolve_snowflake_connection",
        lambda target, env, root: (params, "named_connection:key_pair"),
    )


def test_init_snowflake_bootstraps_a_project(tmp_path: Path, capsys, monkeypatch):
    _seed_snowflake_config(
        tmp_path,
        warehouse="DEX_WH",
        dev_database="SCRATCH",
        databases=["SHOP"],
    )
    _patch_snowflake_discovery(
        monkeypatch,
        {
            "account": "TESTORG-TESTACCT",
            "user": "DEX_DEV",
            "private_key_file": "/keys/k.p8",
            "role": "DEX_ROLE",
        },
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "snowflake"
    profile = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    output = profile["analytics"]["outputs"]["dev"]
    assert output["type"] == "snowflake"
    assert output["account"] == "TESTORG-TESTACCT"
    assert output["warehouse"] == "DEX_WH"
    assert output["database"] == "SCRATCH"
    assert output["schema"] == "DBT_DEV"
    assert output["threads"] == 1
    assert output["query_tag"] == "dex"
    # Key-pair auth renders as a path, never a key or password value.
    assert output["private_key_path"] == "/keys/k.p8"
    assert "password" not in output


def test_init_hands_the_content_preflight_a_store_for_a_billed_connector(
    tmp_path: Path, capsys, monkeypatch
):
    """A billed connector refuses to open without a store for its cost gate, and
    the content preflight degrades to a note rather than raising. Those two
    together mean a caller that forgets the store loses the check silently, with
    a green envelope, so the wiring is pinned here rather than inferred."""

    _seed_snowflake_config(tmp_path, warehouse="DEX_WH", dev_database="SCRATCH")
    _patch_snowflake_discovery(
        monkeypatch, {"account": "A", "user": "U", "private_key_file": "/k.p8"}
    )

    probed: list[tuple[str, ...]] = []
    stores: list[object] = []

    class _Probe:
        def list_namespace_objects(self, *args):
            probed.append(args)
            return []

        def close(self):
            pass

    def opener(*, store=None, **_kwargs):
        # Stands in for connect._require_store, so the test fails the same way
        # production did rather than only asserting a keyword was forwarded.
        if store is None:
            raise ValueError("opening 'snowflake' needs a store")
        stores.append(store)
        return _Probe()

    _patch_open_adapter(monkeypatch, opener)
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)

    assert rc == 0, envelope
    assert stores, "the preflight opened no connection"
    assert probed == [("SCRATCH", "DBT_DEV")]
    assert envelope["warnings"] == []


def test_init_snowflake_refuses_unpinned_warehouse_and_source_collision(
    tmp_path: Path, capsys, monkeypatch
):
    _patch_snowflake_discovery(
        monkeypatch, {"account": "A", "user": "U", "password": "x"}
    )
    _seed_snowflake_config(tmp_path, dev_database="SCRATCH")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)
    assert rc == 1
    assert "snowflake.warehouse" in envelope["errors"][0]

    _seed_snowflake_config(
        tmp_path,
        warehouse="DEX_WH",
        dev_database="SHOP",
        dev_schema="PUBLIC",
        databases=["SHOP.PUBLIC"],
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)
    assert rc == 1
    assert "source" in envelope["errors"][0]


def _seed_databricks_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"databricks": target}), encoding="utf-8"
    )


def _patch_databricks_discovery(monkeypatch, method: str, **config_attrs):
    # The renderer resolves the connection at call time from connect.py, so
    # patching there keeps the real rendering logic under test.
    from types import SimpleNamespace

    import exmergo_dex_core.connect as connect_mod

    cfg = SimpleNamespace(
        host="https://test.cloud.databricks.com", client_id=None, **config_attrs
    )
    monkeypatch.setattr(
        connect_mod,
        "resolve_databricks_connection",
        lambda target, env, root: (cfg, method),
    )


def test_init_databricks_bootstraps_a_project(tmp_path: Path, capsys, monkeypatch):
    _seed_databricks_config(
        tmp_path,
        warehouse="abc123",
        dev_catalog="scratch",
        catalogs=["samples.tpch"],
    )
    _patch_databricks_discovery(monkeypatch, "default_profile:oauth_user")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "databricks"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "databricks"
    profile = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    output = profile["analytics"]["outputs"]["dev"]
    assert output["type"] == "databricks"
    assert output["host"] == "test.cloud.databricks.com"
    assert output["http_path"] == "/sql/1.0/warehouses/abc123"
    assert output["catalog"] == "scratch"
    assert output["schema"] == "dbt_dev"
    assert output["threads"] == 1
    # A user OAuth connection renders dbt's own browser flow, never a token.
    assert output["auth_type"] == "oauth"
    assert "token" not in output


def test_init_databricks_token_auth_renders_an_env_reference(
    tmp_path: Path, capsys, monkeypatch
):
    _seed_databricks_config(tmp_path, warehouse="abc123", dev_catalog="scratch")
    _patch_databricks_discovery(monkeypatch, "environment:token")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "databricks"), capsys)
    assert rc == 0, envelope
    profile = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    output = profile["analytics"]["outputs"]["dev"]
    # The token is a Jinja env reference, never a value.
    assert output["token"] == "{{ env_var('DATABRICKS_TOKEN') }}"  # noqa: S105


def test_init_databricks_refuses_unpinned_warehouse_and_source_collision(
    tmp_path: Path, capsys, monkeypatch
):
    _patch_databricks_discovery(monkeypatch, "default_profile:oauth_user")
    _seed_databricks_config(tmp_path, dev_catalog="scratch")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "databricks"), capsys)
    assert rc == 1
    assert "databricks.warehouse" in envelope["errors"][0]

    _seed_databricks_config(
        tmp_path,
        warehouse="abc123",
        dev_catalog="samples",
        dev_schema="tpch",
        catalogs=["samples.tpch"],
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "databricks"), capsys)
    assert rc == 1
    assert "source" in envelope["errors"][0]


def test_init_snowflake_refuses_workload_identity_with_the_fix(
    tmp_path: Path, capsys, monkeypatch
):
    # dbt-snowflake cannot authenticate via workload identity yet, so a
    # rendered profile would fail every build; init must refuse actionably.
    _patch_snowflake_discovery(
        monkeypatch,
        {
            "account": "A",
            "user": "U",
            "authenticator": "WORKLOAD_IDENTITY",
            "token": "not-a-real-token",
        },
    )
    _seed_snowflake_config(tmp_path, warehouse="DEX_WH", dev_database="SCRATCH")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)
    assert rc == 1
    message = envelope["errors"][0]
    assert "workload identity" in message
    assert "connection_name" in message
    assert not (tmp_path / "analytics").exists()


def test_init_snowflake_never_persists_a_password(tmp_path: Path, capsys, monkeypatch):
    _patch_snowflake_discovery(
        monkeypatch,
        {"account": "A", "user": "U", "password": "hunter2-never-rendered"},
    )
    _seed_snowflake_config(tmp_path, warehouse="DEX_WH", dev_database="SCRATCH")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "snowflake"), capsys)
    assert rc == 0, envelope
    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    assert "hunter2" not in rendered
    assert "env_var" in rendered and "SNOWFLAKE_PASSWORD" in rendered


def _seed_postgres_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"postgres": target}), encoding="utf-8"
    )


def test_init_postgres_bootstraps_a_project(tmp_path: Path, capsys, monkeypatch):
    # Postgres discovery is environment-based and pure, so the real chain runs
    # under test: no patching, just a DATABASE_URL.
    pytest.importorskip("psycopg")
    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql://dbt:hunter2-never-rendered@db.example.com:5439/shop",
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "postgres"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "postgres"
    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    profile = yaml.safe_load(rendered)
    output = profile["analytics"]["outputs"]["dev"]
    assert output["type"] == "postgres"
    assert output["host"] == "db.example.com"
    assert output["port"] == 5439
    assert output["user"] == "dbt"
    assert output["dbname"] == "shop"
    assert output["schema"] == "dbt_dev"
    assert output["threads"] == 1
    # Never a password value: an env_var reference with an empty default so
    # ~/.pgpass and peer auth still work at dbt runtime.
    assert "hunter2" not in rendered
    assert "env_var" in output["password"] and "PGPASSWORD" in output["password"]
    # One identity, no note.
    assert "notes" not in envelope["data"]
    # The dev schema choice is persisted for cmd_map's replica folding.
    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["postgres"]["dev"] == "dbt_dev"


def test_init_postgres_renders_the_committed_build_identity(
    tmp_path: Path, capsys, monkeypatch
):
    """A committed postgres.user is the build identity, even where discovery
    (DATABASE_URL) found dex a read-only role (#904)."""

    pytest.importorskip("psycopg")
    monkeypatch.setenv("DATABASE_URL", "postgresql://dex_ro@db.example.com:5439/shop")
    _seed_postgres_config(tmp_path, user="dbt_dev")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "postgres"), capsys)
    assert rc == 0, envelope
    profile = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    assert profile["analytics"]["outputs"]["dev"]["user"] == "dbt_dev"
    assert "dex_ro" in envelope["data"]["notes"][0]


def test_init_postgres_refuses_dev_schema_source_collision(
    tmp_path: Path, capsys, monkeypatch
):
    pytest.importorskip("psycopg")
    monkeypatch.setenv("DATABASE_URL", "postgresql://dbt:x@db.example.com/shop")
    _seed_postgres_config(tmp_path, schemas=["app", "dbt_dev"], dev_schema="dbt_dev")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "postgres"), capsys)
    assert rc == 1
    assert "source schema" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_init_postgres_refuses_incomplete_connection(
    tmp_path: Path, capsys, monkeypatch
):
    pytest.importorskip("psycopg")
    monkeypatch.setenv("DATABASE_URL", "postgresql://db.example.com/")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "postgres"), capsys)
    assert rc == 1
    message = envelope["errors"][0]
    assert "dbt-postgres requires" in message
    assert not (tmp_path / "analytics").exists()


def test_init_postgres_without_a_connection_names_the_fixes(
    tmp_path: Path, capsys, monkeypatch
):
    for var in ("DATABASE_URL", "PGHOST", "PGDATABASE", "PGSERVICE", "PGSERVICEFILE"):
        monkeypatch.delenv(var, raising=False)
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "postgres"), capsys)
    assert rc == 1
    assert "DATABASE_URL" in envelope["errors"][0]


def _seed_redshift_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"redshift": target}), encoding="utf-8"
    )


def test_init_redshift_bootstraps_a_password_profile(
    tmp_path: Path, capsys, monkeypatch
):
    # The committed non-secret config target wins discovery when no workgroup
    # is pinned; the password stays an env_var reference at dbt runtime.
    pytest.importorskip("redshift_connector")
    monkeypatch.setenv("REDSHIFT_PASSWORD", "hunter2-never-rendered")
    _seed_redshift_config(
        tmp_path,
        host="wg.example.redshift-serverless.amazonaws.com",
        port=5439,
        dbname="shop",
        user="dbt",
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "redshift"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "redshift"
    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    profile = yaml.safe_load(rendered)
    output = profile["analytics"]["outputs"]["dev"]
    assert output["type"] == "redshift"
    assert output["host"] == "wg.example.redshift-serverless.amazonaws.com"
    assert output["port"] == 5439
    assert output["user"] == "dbt"
    assert output["dbname"] == "shop"
    assert output["schema"] == "dbt_dev"
    assert output["threads"] == 1
    # Never a password value: an env_var reference resolved at dbt runtime.
    assert "hunter2" not in rendered
    assert "env_var" in output["password"] and "REDSHIFT_PASSWORD" in output["password"]
    # The dev schema choice is persisted for cmd_map's replica folding.
    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["redshift"]["dev"] == "dbt_dev"


def test_init_redshift_renders_the_committed_build_identity(
    tmp_path: Path, capsys, monkeypatch
):
    """Same split as Postgres (#904)."""

    pytest.importorskip("redshift_connector")
    monkeypatch.setenv("REDSHIFT_HOST", "wg.example.com")
    monkeypatch.setenv("REDSHIFT_DATABASE", "shop")
    monkeypatch.setenv("REDSHIFT_USER", "dex_ro")
    _seed_redshift_config(tmp_path, user="dbt_dev")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "redshift"), capsys)
    assert rc == 0, envelope
    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    assert "user: dbt_dev" in rendered
    assert "dex_ro" in envelope["data"]["notes"][0]


def test_init_redshift_refuses_dev_schema_source_collision(
    tmp_path: Path, capsys, monkeypatch
):
    pytest.importorskip("redshift_connector")
    _seed_redshift_config(
        tmp_path,
        host="h.example.com",
        dbname="shop",
        user="dbt",
        schemas=["app", "dbt_dev"],
        dev_schema="dbt_dev",
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "redshift"), capsys)
    assert rc == 1
    assert "source schema" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_init_redshift_without_a_connection_names_the_fixes(
    tmp_path: Path, capsys, monkeypatch
):
    pytest.importorskip("redshift_connector")
    for var in ("REDSHIFT_HOST", "REDSHIFT_DATABASE", "REDSHIFT_PASSWORD"):
        monkeypatch.delenv(var, raising=False)
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "redshift"), capsys)
    assert rc == 1
    assert "redshift.workgroup" in envelope["errors"][0]


def _seed_bigquery_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"bigquery": target}), encoding="utf-8"
    )


def test_init_bigquery_bootstraps_a_project(tmp_path: Path, capsys):
    _seed_bigquery_config(tmp_path, project="test-proj")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "bigquery"

    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    profile = profiles["analytics"]
    assert profile["target"] == "dev"
    assert set(profile["outputs"]) == {"dev"}
    dev = profile["outputs"]["dev"]
    assert dev["type"] == "bigquery"
    assert dev["method"] == "oauth"  # ADC: no secret is ever rendered
    assert dev["project"] == "test-proj"
    assert dev["dataset"] == "dbt_dev"

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["connector"] == "bigquery"
    assert config["bigquery"]["project"] == "test-proj"
    assert config["bigquery"]["dev"] == "dbt_dev"


def _no_ambient_bigquery(monkeypatch) -> None:
    """Pin the project resolution chain off the developer's machine: no gcloud
    env vars and no Application Default Credentials (#1101)."""

    from exmergo_dex_core import connect

    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GCLOUD_PROJECT", raising=False)

    def no_adc():
        raise connect.CredentialDiscoveryError("no ADC")

    monkeypatch.setattr(connect, "_default_credentials", no_adc)


def _connection_project(repo: Path) -> str | None:
    """What a later command would attribute this repo's connection to."""

    from exmergo_dex_core.engine import DexEngine

    engine = DexEngine.from_repo(repo)
    try:
        return engine.connection_provenance().target.get("project")
    finally:
        engine.close()


def test_init_bigquery_honors_an_explicit_project_on_a_fresh_root(
    tmp_path: Path, capsys, monkeypatch
):
    """A fresh root with no config and no ADC initializes when --project names
    the target, and the profile, config and attribution all choose it."""

    _no_ambient_bigquery(monkeypatch)
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "bigquery", "--project", "example-project"),
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "bigquery"
    assert _connection_project(tmp_path) == "example-project"

    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    dev = profiles["analytics"]["outputs"]["dev"]
    assert dev["type"] == "bigquery"
    assert dev["project"] == "example-project"
    assert dev["dataset"] == "dbt_dev"

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["bigquery"]["project"] == "example-project"
    assert config["bigquery"]["dev"] == "dbt_dev"


def test_init_bigquery_explicit_project_beats_the_configured_one(
    tmp_path: Path, capsys, monkeypatch
):
    _no_ambient_bigquery(monkeypatch)
    _seed_bigquery_config(tmp_path, project="configured-project")
    rc, envelope = _run(
        _init_argv(
            tmp_path, "--connector", "bigquery", "--project", "explicit-project"
        ),
        capsys,
    )
    assert rc == 0, envelope
    assert _connection_project(tmp_path) == "explicit-project"

    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    assert profiles["analytics"]["outputs"]["dev"]["project"] == "explicit-project"

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["bigquery"]["project"] == "explicit-project"


def test_init_refuses_an_explicit_project_on_a_non_bigquery_connector(
    tmp_path: Path, capsys
):
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--project", "example-project"),
        capsys,
    )
    assert rc == 1
    assert "--project" in envelope["errors"][0]
    assert "duckdb" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


@pytest.mark.parametrize(
    "project",
    ["", "   ", "my project", "proj/ect", "example.com:my-project:extra"],
)
def test_init_refuses_a_malformed_explicit_project(tmp_path: Path, capsys, project):
    """``--project`` is a stated value, not an absent flag: a blank or
    malformed id must fail rather than fall back to the configured or
    discovered project, or reach the rendered profile."""

    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "bigquery", "--project", project),
        capsys,
    )
    assert rc == 1
    assert "--project" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_init_bigquery_accepts_a_domain_scoped_project(
    tmp_path: Path, capsys, monkeypatch
):
    """The legacy ``example.com:my-project`` form is still a valid explicit
    project."""

    _no_ambient_bigquery(monkeypatch)
    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "bigquery",
            "--project",
            "example.com:my-project",
        ),
        capsys,
    )
    assert rc == 0, envelope
    profiles = yaml.safe_load(
        (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    )
    dev = profiles["analytics"]["outputs"]["dev"]
    assert dev["project"] == "example.com:my-project"


def test_init_bigquery_without_a_project_errors_actionably(
    tmp_path: Path, capsys, monkeypatch
):
    from exmergo_dex_core import connect

    # No config project, no env, no ADC: deterministic regardless of the
    # developer machine's gcloud state.
    monkeypatch.delenv("GOOGLE_CLOUD_PROJECT", raising=False)
    monkeypatch.delenv("GCLOUD_PROJECT", raising=False)

    def no_adc():
        raise connect.CredentialDiscoveryError("no ADC")

    monkeypatch.setattr(connect, "_default_credentials", no_adc)
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 1
    message = envelope["errors"][0]
    assert "bigquery.project" in message
    assert "gcloud" in message
    assert not (tmp_path / "analytics").exists()


def test_init_bigquery_refuses_a_dev_dataset_that_is_a_source(tmp_path: Path, capsys):
    _seed_bigquery_config(
        tmp_path, project="test-proj", datasets=["shop"], dev_dataset="shop"
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 1
    assert "dev_dataset" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


def test_unknown_connector_lists_the_valid_ones(tmp_path: Path, capsys):
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "sqlite"), capsys)
    assert rc == 1
    for connector in CONNECTORS:
        assert connector in envelope["errors"][0]


def test_project_name_is_sanitized(duckdb_file: Path, tmp_path: Path, capsys):
    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(duckdb_file),
            name="My Analytics!",
        ),
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["project_name"] == "my_analytics"
    assert (tmp_path / "my_analytics" / "dbt_project.yml").is_file()


@pytest.mark.parametrize("name", ["", "!!!"])
def test_unusable_project_name_is_refused(tmp_path: Path, capsys, name: str):
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", name=name), capsys
    )
    assert rc == 1
    assert "name" in envelope["errors"][0]


def test_missing_warehouse_path_errors_actionably(tmp_path: Path, capsys):
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "duckdb"), capsys)
    assert rc == 1
    assert "--path" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


# --- layered schemas: per-layer routing is scaffolded, never hand-derived -----------


def test_init_layered_schemas_scaffolds_schema_routing(
    duckdb_file: Path, tmp_path: Path, capsys
):
    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(duckdb_file),
            "--layered-schemas",
        ),
        capsys,
    )
    assert rc == 0, envelope

    project = tmp_path / "analytics"
    macro = (project / "macros" / "generate_schema_name.sql").read_text(
        encoding="utf-8"
    )
    assert "{{ custom_schema_name | trim }}_{{ target.name }}" in macro
    assert "{{ target.schema }}" in macro
    assert (project / "models" / "intermediate" / ".gitkeep").is_file()

    dbt_project = yaml.safe_load(
        (project / "dbt_project.yml").read_text(encoding="utf-8")
    )
    for layer in ("staging", "intermediate", "marts"):
        assert dbt_project["models"]["analytics"][layer]["+schema"] == layer

    ops = {d["path"]: d["op"] for d in envelope["diffs"]}
    assert ops["analytics/macros/generate_schema_name.sql"] == "create"
    assert ops["analytics/models/intermediate/.gitkeep"] == "create"


def test_default_init_has_no_layer_routing(duckdb_file: Path, tmp_path: Path, capsys):
    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 0, envelope
    project = tmp_path / "analytics"
    assert not (project / "macros").exists()
    assert not (project / "models" / "intermediate").exists()
    dbt_project = yaml.safe_load(
        (project / "dbt_project.yml").read_text(encoding="utf-8")
    )
    assert "models" not in dbt_project


def test_layered_init_refuses_an_existing_macro_file(
    duckdb_file: Path, tmp_path: Path, capsys
):
    existing = tmp_path / "analytics" / "macros" / "generate_schema_name.sql"
    existing.parent.mkdir(parents=True)
    existing.write_text("{% macro generate_schema_name(c, n) %}{% endmacro %}\n")
    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(duckdb_file),
            "--layered-schemas",
        ),
        capsys,
    )
    assert rc == 1
    assert "refusing to overwrite" in envelope["errors"][0]
    assert not (tmp_path / "analytics" / "dbt_project.yml").exists()


# --- the content preflight: a populated dev namespace warns at init time ------------


def _bigquery_fake_adapter(tables=None, empty_datasets=None):
    pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    client = FakeBigQueryClient(
        project="test-proj", tables=tables or [], empty_datasets=empty_datasets or []
    )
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
    return client, adapter


def _bigquery_fake_tables(dataset: str, names: list[str]):
    from fakes.bigquery import FakeTable
    from google.cloud import bigquery

    return [
        FakeTable(
            project="test-proj",
            dataset_id=dataset,
            table_id=name,
            schema=[bigquery.SchemaField("id", "INTEGER")],
        )
        for name in names
    ]


def test_init_warns_when_the_dev_dataset_already_holds_objects(
    tmp_path: Path, capsys, monkeypatch
):
    """The field report behind the check: a leftover tutorial project already
    sitting at the default dev_dataset name, discovered only when a later build
    collided with it. Now init names it, with samples capped and counted."""

    names = ["events", "leads", "orders", "refunds", "sessions", "users", "visits"]
    client, adapter = _bigquery_fake_adapter(
        tables=_bigquery_fake_tables("dbt_dev", names)
    )
    _fake_open(monkeypatch, adapter)
    _seed_bigquery_config(tmp_path, project="test-proj")

    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 0, envelope
    assert (tmp_path / "analytics" / "dbt_project.yml").is_file()

    content = [w for w in envelope["warnings"] if "already contains" in w]
    assert len(content) == 1
    assert "test-proj.dbt_dev" in content[0]
    assert "7 objects" in content[0]
    assert "events, leads, orders, refunds, sessions, and 2 more" in content[0]
    assert "users" not in content[0]
    # Free: the probe is metadata-only, so nothing was ever queried.
    assert client.query_calls == []


def test_empty_or_absent_dev_namespaces_do_not_warn(
    tmp_path: Path, capsys, monkeypatch
):
    """An empty leftover dataset is harmless (dbt would build into it anyway),
    and an absent one is the normal first-build state; neither is worth a line."""

    _client, adapter = _bigquery_fake_adapter(empty_datasets=["dbt_dev"])
    _fake_open(monkeypatch, adapter)
    _seed_bigquery_config(tmp_path, project="test-proj")

    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 0, envelope
    assert [w for w in envelope["warnings"] if "already contains" in w] == []


def test_layered_init_warns_per_populated_layer_namespace(
    tmp_path: Path, capsys, monkeypatch
):
    """With --layered-schemas the builds land in the derived layer schemas, so
    those are what the preflight checks: one warning per populated namespace,
    silence for the empty ones."""

    pytest.importorskip("snowflake.connector")
    from fakes.snowflake import (
        FakeSnowflakeConnection,
        FakeSnowflakeTable,
        FakeWarehouse,
    )

    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate

    connection = FakeSnowflakeConnection(
        tables=[
            FakeSnowflakeTable(
                database="SCRATCH",
                schema="STAGING_DEV",
                name="STG_CUSTOMERS",
                columns=[("ID", "FIXED", False)],
            ),
            # A view is content too: a leftover reporting view collides with a
            # built model exactly the way a table does.
            FakeSnowflakeTable(
                database="SCRATCH",
                schema="MARTS_DEV",
                name="PLACEHOLDER",
                columns=[("ID", "FIXED", False)],
                kind="view",
            ),
        ],
        warehouses=[FakeWarehouse(name="DEX_WH")],
    )
    adapter = SnowflakeAdapter(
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
    _fake_open(monkeypatch, adapter)
    _seed_snowflake_config(
        tmp_path, warehouse="DEX_WH", dev_database="SCRATCH", databases=["SHOP"]
    )
    _patch_snowflake_discovery(
        monkeypatch,
        {
            "account": "TESTORG-TESTACCT",
            "user": "DEX_DEV",
            "private_key_file": "/keys/k.p8",
        },
    )

    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "snowflake", "--layered-schemas"), capsys
    )
    assert rc == 0, envelope
    content = [w for w in envelope["warnings"] if "already contains" in w]
    assert len(content) == 2
    staging = next(w for w in content if "SCRATCH.STAGING_DEV" in w)
    assert "1 object (STG_CUSTOMERS)" in staging
    marts = next(w for w in content if "SCRATCH.MARTS_DEV" in w)
    assert "PLACEHOLDER" in marts
    # Free: SHOW only, nothing ever crossed the data door.
    assert connection.data_statements == []


def test_init_without_credentials_degrades_to_a_single_note(tmp_path: Path, capsys):
    """Init is credential-optional and must stay that way: no connection means
    one note, a written project, and rc 0."""

    _seed_bigquery_config(tmp_path, project="test-proj")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "bigquery"), capsys)
    assert rc == 0, envelope
    assert (tmp_path / "analytics" / "dbt_project.yml").is_file()
    notes = [w for w in envelope["warnings"] if "could not check" in w]
    assert len(notes) == 1
    assert "RuntimeError" in notes[0]
    assert [w for w in envelope["warnings"] if "already contains" in w] == []


def test_duckdb_base_namespace_is_never_content_checked(
    duckdb_file: Path, tmp_path: Path, capsys
):
    """The duckdb dev target is the same file as the source warehouse, so its
    content is every working setup's normal state. The autouse raiser is live
    here: a probe attempt would surface as a could-not-check note, and none
    does, proving no adapter was ever opened."""

    rc, envelope = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["warnings"] == []


@pytest.mark.live_open_adapter
def test_layered_duckdb_init_checks_only_the_layer_schemas(tmp_path: Path, capsys):
    """Layered schemas inside the duckdb file are genuinely dbt-owned, so a
    populated one warns even though the base namespace never does."""

    duckdb = pytest.importorskip("duckdb")
    path = tmp_path / "warehouse.duckdb"
    conn = duckdb.connect(str(path))
    conn.execute("CREATE TABLE customers (id INTEGER)")
    conn.execute("CREATE SCHEMA staging_dev")
    conn.execute("CREATE TABLE staging_dev.stg_leftover (id INTEGER)")
    conn.close()

    rc, envelope = _run(
        _init_argv(
            tmp_path, "--connector", "duckdb", "--path", str(path), "--layered-schemas"
        ),
        capsys,
    )
    assert rc == 0, envelope
    content = [w for w in envelope["warnings"] if "already contains" in w]
    assert len(content) == 1
    assert "staging_dev" in content[0]
    assert "stg_leftover" in content[0]
    # The base namespace (main, holding customers) stayed unmentioned.
    assert all("customers" not in w for w in envelope["warnings"])


@pytest.mark.live_open_adapter
def test_layered_init_build_lands_in_layer_schemas(
    duckdb_file: Path, tmp_path: Path, capsys
):
    # The functional proof of the composition order: a staging model built on
    # the dev target lands in staging_dev, not in the shared base namespace.
    pytest.importorskip("dbt.cli.main")
    duckdb = pytest.importorskip("duckdb")
    repo = ["--repo-root", str(tmp_path)]

    rc, _ = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(duckdb_file),
            "--layered-schemas",
        ),
        capsys,
    )
    assert rc == 0
    rc, _ = _run([*repo, "explore", "map"], capsys)
    assert rc == 0
    rc, envelope = _run(
        [*repo, "transform", "plan", "stage customers", "--scaffold", "customers"],
        capsys,
    )
    assert rc == 0, envelope
    rc, envelope = _run(
        [*repo, "transform", "apply", envelope["data"]["plan_id"]], capsys
    )
    assert rc == 0, envelope

    rc, envelope = _run(
        [*repo, "transform", "build", "--target", "dev", "--confirm"], capsys
    )
    assert rc == 0, envelope
    assert envelope["data"]["success"] is True

    conn = duckdb.connect(str(duckdb_file), read_only=True)
    rows = conn.execute(
        "SELECT schema_name FROM duckdb_tables() WHERE table_name = 'stg_customers'"
        " UNION ALL "
        "SELECT schema_name FROM duckdb_views() WHERE view_name = 'stg_customers'"
    ).fetchall()
    conn.close()
    assert rows and all(schema == "staging_dev" for (schema,) in rows)


@pytest.mark.live_open_adapter
def test_init_scaffold_apply_build_round_trips(
    duckdb_file: Path, tmp_path: Path, capsys
):
    # The composed flow on a bare repo: init, map, scaffold, apply, then a real
    # gated dev build against the generated profiles.yml.
    pytest.importorskip("dbt.cli.main")
    repo = ["--repo-root", str(tmp_path)]

    rc, _ = _run(
        _init_argv(tmp_path, "--connector", "duckdb", "--path", str(duckdb_file)),
        capsys,
    )
    assert rc == 0
    rc, _ = _run([*repo, "explore", "map"], capsys)
    assert rc == 0
    rc, envelope = _run(
        [*repo, "transform", "plan", "stage customers", "--scaffold", "customers"],
        capsys,
    )
    assert rc == 0, envelope
    rc, envelope = _run(
        [*repo, "transform", "apply", envelope["data"]["plan_id"]], capsys
    )
    assert rc == 0, envelope
    assert envelope["data"]["written"]

    rc, envelope = _run(
        [*repo, "transform", "build", "--target", "dev", "--confirm"], capsys
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["data"]["success"] is True
    assert "stg_customers" in {n["name"] for n in envelope["data"]["nodes"]}


def _seed_clickhouse_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"clickhouse": target}), encoding="utf-8"
    )


def test_init_clickhouse_bootstraps_a_two_part_namespace_profile(
    tmp_path: Path, capsys, monkeypatch
):
    """dbt-clickhouse has no `database` key: its `schema` is the ClickHouse
    database, which is the same two-part-namespace fact the adapter encodes."""

    pytest.importorskip("clickhouse_connect")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "hunter2-never-rendered")
    for var in ("CLICKHOUSE_URL", "CLICKHOUSE_DSN", "CLICKHOUSE_HOST"):
        monkeypatch.delenv(var, raising=False)
    _seed_clickhouse_config(
        tmp_path, host="ch.internal", port=8123, database="app", user="dbt"
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "clickhouse"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "clickhouse"

    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    output = yaml.safe_load(rendered)["analytics"]["outputs"]["dev"]
    assert output["type"] == "clickhouse"
    assert output["host"] == "ch.internal"
    assert output["port"] == 8123
    assert output["user"] == "dbt"
    assert output["schema"] == "dbt_dev"
    assert "database" not in output, "dbt-clickhouse has no database key"
    assert output["threads"] == 1
    assert "hunter2" not in rendered
    assert "CLICKHOUSE_PASSWORD" in output["password"]

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["clickhouse"]["dev"] == "dbt_dev"


def test_init_clickhouse_renders_a_cap_the_build_can_tighten(
    tmp_path: Path, capsys, monkeypatch
):
    """The non-degraded path, asserted so the degradation test below cannot pass
    for the wrong reason.

    The env_var references are how `transform build` winds the confirmed budget
    down into a per-statement server-side cap. They have to survive the yaml
    round trip *intact*: an f-string would silently collapse the closing `}}` to
    a single brace, rendering a profile that parses, applies, and caps nothing.
    """

    pytest.importorskip("clickhouse_connect")
    from exmergo_dex_core.transform import init

    monkeypatch.delenv("CLICKHOUSE_URL", raising=False)
    _seed_clickhouse_config(tmp_path, host="ch.internal", database="app")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "clickhouse"), capsys)
    assert rc == 0, envelope

    rendered = (tmp_path / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    settings = yaml.safe_load(rendered)["analytics"]["outputs"]["dev"][
        "custom_settings"
    ]
    assert settings["max_execution_time"] == (
        "{{ env_var('" + init.CH_MAX_EXECUTION_TIME_ENV + "', '300') }}"
    )
    assert settings["max_bytes_to_read"].startswith(
        "{{ env_var('" + init.CH_MAX_BYTES_TO_READ_ENV + "'"
    )
    assert settings["max_bytes_to_read"].endswith(") }}")
    # Both overflow modes are explicit so a server default of `break` could not
    # turn a cap into a silently truncated result, which is a wrong answer
    # rather than a refusal.
    assert settings["timeout_overflow_mode"] == "throw"
    assert settings["read_overflow_mode"] == "throw"
    # The literal defaults are real caps, not 0: in ClickHouse 0 means *no
    # limit*, so a zero default would render a profile that silently removes the
    # backstop the moment anyone runs dbt by hand.
    assert "'0'" not in settings["max_execution_time"]


def test_init_clickhouse_refuses_dev_database_source_collision(
    tmp_path: Path, capsys, monkeypatch
):
    """dbt builds must write where dex does not read."""

    pytest.importorskip("clickhouse_connect")
    monkeypatch.delenv("CLICKHOUSE_URL", raising=False)
    _seed_clickhouse_config(
        tmp_path, host="ch.internal", databases=["app"], dev_database="app"
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "clickhouse"), capsys)
    assert rc == 1
    assert "dev_database" in envelope["errors"][0]
    assert "clickhouse.databases" in envelope["errors"][0]


def _seed_trino_config(repo: Path, **target) -> None:
    (repo / ".dex").mkdir(parents=True, exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump({"trino": target}), encoding="utf-8"
    )


def _trino_env(monkeypatch, **env) -> None:
    for var in (
        "TRINO_URL",
        "TRINO_HOST",
        "TRINO_USER",
        "TRINO_PASSWORD",
        "TRINO_JWT_TOKEN",
        "TRINO_HTTP_SCHEME",
    ):
        monkeypatch.delenv(var, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)


def _trino_output(repo: Path) -> tuple[str, dict]:
    rendered = (repo / "analytics" / "profiles.yml").read_text(encoding="utf-8")
    return rendered, yaml.safe_load(rendered)["analytics"]["outputs"]["dev"]


def test_init_trino_renders_a_dev_only_profile_in_the_dev_catalog(
    tmp_path: Path, capsys, monkeypatch
):
    """dbt-trino's `database` is the Trino catalog, and dbt never creates one,
    so the dev catalog is the committed one and the dev schema defaults."""

    pytest.importorskip("trino")
    _trino_env(monkeypatch, TRINO_URL="http://dex_ro@trino.internal:8080/memory/app")
    _seed_trino_config(tmp_path, dev_catalog="lake", catalogs=["memory.app"])
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 0, envelope
    assert envelope["data"]["connector"] == "trino"

    _rendered, output = _trino_output(tmp_path)
    assert output["type"] == "trino"
    assert output["method"] == "none"
    assert output["host"] == "trino.internal"
    assert output["port"] == 8080
    assert output["http_scheme"] == "http"
    assert output["database"] == "lake"
    assert output["schema"] == "dbt_dev"
    assert output["threads"] == 1
    # The writing identity is separable from the reading one without editing
    # the file: TRINO_USER, defaulting to the discovered user.
    assert output["user"] == "{{ env_var('TRINO_USER', 'dex_ro') }}"

    config = yaml.safe_load(
        (tmp_path / ".dex" / "config.yml").read_text(encoding="utf-8")
    )
    assert config["trino"]["dev_schema"] == "dbt_dev"


@pytest.mark.parametrize(
    ("env", "method", "key", "secret"),
    [
        ({"TRINO_PASSWORD": "hunter2-never-rendered"}, "ldap", "password", "hunter2"),
        ({"TRINO_JWT_TOKEN": "eyJ-never-rendered"}, "jwt", "jwt_token", "eyJ"),
    ],
)
def test_init_trino_renders_the_discovered_method_with_no_secret(
    tmp_path: Path, capsys, monkeypatch, env, method, key, secret
):
    pytest.importorskip("trino")
    _trino_env(monkeypatch, **env)
    _seed_trino_config(tmp_path, host="trino.internal", user="dbt", dev_catalog="lake")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 0, envelope

    rendered, output = _trino_output(tmp_path)
    assert output["method"] == method
    assert output["http_scheme"] == "https"
    # dbt-trino turns certificate checking off when cert is unset, for the very
    # identity whose credential this profile sends.
    assert output["cert"] is True
    assert output["port"] == 443
    assert secret not in rendered
    assert "env_var(" in output[key]


def test_init_trino_renders_a_cap_the_build_can_tighten(
    tmp_path: Path, capsys, monkeypatch
):
    """The references have to survive the yaml round trip intact: an f-string
    collapses the closing `}}` to one brace, which renders a profile that
    parses, applies, and caps nothing. The defaults are real caps: on Trino
    '0s' fails every statement rather than meaning unlimited."""

    pytest.importorskip("trino")
    from exmergo_dex_core.transform import init

    _trino_env(monkeypatch, TRINO_URL="http://dex_ro@trino.internal:8080")
    _seed_trino_config(tmp_path, dev_catalog="lake")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 0, envelope

    _rendered, output = _trino_output(tmp_path)
    properties = output["session_properties"]
    assert properties == init.trino_session_properties()
    assert properties["query_max_run_time"] == (
        "{{ env_var('" + init.TRINO_QUERY_MAX_RUN_TIME_ENV + "', '300s') }}"
    )
    assert properties["query_max_scan_physical_bytes"].endswith("', '100GB') }}")


def test_init_trino_needs_a_dev_catalog(tmp_path: Path, capsys, monkeypatch):
    pytest.importorskip("trino")
    _trino_env(monkeypatch, TRINO_URL="http://dex_ro@trino.internal:8080")
    _seed_trino_config(tmp_path)
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 1
    assert "trino.dev" in envelope["errors"][0]


def test_init_trino_refuses_a_dev_target_that_is_a_source(
    tmp_path: Path, capsys, monkeypatch
):
    pytest.importorskip("trino")
    _trino_env(monkeypatch, TRINO_URL="http://dex_ro@trino.internal:8080")
    _seed_trino_config(
        tmp_path, dev_catalog="lake", dev_schema="app", catalogs=["lake.app"]
    )
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 1
    assert "trino.catalogs" in envelope["errors"][0]


def test_init_trino_refuses_galaxy_before_rendering(
    tmp_path: Path, capsys, monkeypatch
):
    """A profile for a deployment dex refuses would hand dbt a target the guard
    can never see, so nothing is written."""

    _trino_env(
        monkeypatch, TRINO_URL="https://me:pw@acme.trino.galaxy.starburst.io:443"
    )
    _seed_trino_config(tmp_path, deployment="galaxy", dev_catalog="lake")
    rc, envelope = _run(_init_argv(tmp_path, "--connector", "trino"), capsys)
    assert rc == 1
    assert "Starburst Galaxy" in envelope["errors"][0]
    assert not (tmp_path / "analytics").exists()


@pytest.mark.parametrize(
    "raw",
    [
        "dbt",
        "DBT",
        "dbt_duckdb",
        "dbt-postgres",
        "ref",
        "config",
        "source",
        "target",
    ],
)
def test_sanitize_project_name_refuses_reserved_dbt_names(raw: str):
    from exmergo_dex_core.transform.init import InitError, sanitize_project_name

    with pytest.raises(InitError, match=r"reserved by dbt") as exc_info:
        sanitize_project_name(raw)
    assert raw.lower().replace("-", "_") in str(exc_info.value)


def test_init_refuses_dbt_core_banned_project_name(tmp_path: Path, capsys):
    warehouse = tmp_path / "warehouse.duckdb"
    warehouse.write_bytes(b"")

    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
            name="ref",
        ),
        capsys,
    )
    assert rc == 1
    assert "ref" in envelope["errors"][0]
    assert "reserved" in envelope["errors"][0]
    assert not (tmp_path / "ref").exists()


def test_dex_init_explore_mode_allows_reserved_positional_name(
    tmp_path: Path, capsys, monkeypatch
):
    """Explore mode creates no dbt project, so a positional name like `dbt`
    must not trigger new-project reserved-name refusal."""

    from exmergo_dex_core import onboarding

    def fake_verify(_engine, _cfg, _root, res):
        res.readiness["connection"] = {"status": "passed"}

    monkeypatch.setattr(onboarding, "_verify", fake_verify)
    warehouse = tmp_path / "warehouse.duckdb"
    warehouse.write_bytes(b"")

    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "init",
            "dbt",
            "--mode",
            "explore",
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["mode"] == "explore"
    assert not (tmp_path / "dbt").exists()


def test_dex_init_resume_preserves_previously_created_reserved_project(
    tmp_path: Path, capsys, monkeypatch
):
    """A project created under an earlier version with a now-reserved name
    (e.g. `dbt_motherduck`) must still resume/adopt cleanly."""

    from exmergo_dex_core import onboarding

    def fake_verify(_engine, _cfg, _root, res):
        res.readiness["connection"] = {"status": "passed"}

    monkeypatch.setattr(onboarding, "_verify", fake_verify)
    warehouse = tmp_path / "warehouse.duckdb"
    warehouse.write_bytes(b"")
    proj = tmp_path / "dbt_motherduck"
    proj.mkdir()
    (proj / "dbt_project.yml").write_text(
        "name: dbt_motherduck\nversion: '1.0.0'\nprofile: dbt_motherduck\n",
        encoding="utf-8",
    )
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\n"
        "dbt_project_dir: dbt_motherduck\n"
        "duckdb:\n"
        "  path: warehouse.duckdb\n",
        encoding="utf-8",
    )
    (tmp_path / ".dex" / "setup.json").write_text(
        json.dumps(
            {
                "version": 1,
                "mode": "new",
                "project_name": "dbt_motherduck",
                "project_dir": "dbt_motherduck",
                "layered_schemas": False,
                "agent_files": ["AGENTS.md"],
            }
        ),
        encoding="utf-8",
    )

    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "init",
            "--mode",
            "adopt",
            "--connector",
            "duckdb",
            "--path",
            "warehouse.duckdb",
            "--confirm",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["project_dir"] == "dbt_motherduck"
    assert (proj / "profiles.yml").is_file()


def test_init_refuses_dbt_as_project_or_directory_name(tmp_path: Path, capsys):
    """Issue #1858: dbt refuses to parse a project whose name collides with its
    internal `dbt` package, whether passed explicitly or inherited from a `dbt`
    directory."""

    warehouse = tmp_path / "warehouse.duckdb"
    warehouse.write_bytes(b"")

    rc, envelope = _run(
        _init_argv(
            tmp_path,
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
            name="dbt",
        ),
        capsys,
    )
    assert rc == 1
    assert "dbt" in envelope["errors"][0]
    assert "reserved" in envelope["errors"][0]
    assert not (tmp_path / "dbt").exists()

    dbt_dir = tmp_path / "dbt"
    dbt_dir.mkdir()
    rc, envelope = _run(
        _init_argv(
            dbt_dir,
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
            name=".",
        ),
        capsys,
    )
    assert rc == 1
    assert "dbt" in envelope["errors"][0]
    assert "reserved" in envelope["errors"][0]
    assert not (dbt_dir / "dbt_project.yml").exists()


def test_dex_init_new_mode_refuses_dbt_directory_name(tmp_path: Path, capsys):
    warehouse = tmp_path / "warehouse.duckdb"
    warehouse.write_bytes(b"")

    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "init",
            "dbt",
            "--mode",
            "new",
            "--connector",
            "duckdb",
            "--path",
            str(warehouse),
        ],
        capsys,
    )
    assert rc == 1
    assert "dbt" in envelope["errors"][0]
    assert "reserved" in envelope["errors"][0]
    assert not (tmp_path / "dbt").exists()


def test_sanitize_project_name_discovers_adapter_without_entry_points(
    tmp_path: Path, monkeypatch
):
    """Installed adapters without `entry_points.txt` (e.g. `dbt-sqlserver`)
    must still have their macro project name reserved."""

    from exmergo_dex_core.transform import init as transform_init

    project_yml = tmp_path / "dbt" / "include" / "sqlserver" / "dbt_project.yml"
    project_yml.parent.mkdir(parents=True)
    project_yml.write_text("name: dbt_sqlserver\nversion: '1.0'\n", encoding="utf-8")

    class _FakeDist:
        files = (Path("dbt/include/sqlserver/dbt_project.yml"),)

        def locate_file(self, rel: Path) -> Path:
            return tmp_path / rel

    monkeypatch.setattr(
        transform_init.importlib.metadata,
        "entry_points",
        lambda **_kwargs: (),
    )
    monkeypatch.setattr(
        transform_init.importlib.metadata,
        "distributions",
        lambda: [_FakeDist()],
    )

    with pytest.raises(transform_init.InitError, match="reserved"):
        transform_init.sanitize_project_name("dbt_sqlserver")
