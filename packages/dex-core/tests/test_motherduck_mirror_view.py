# ruff: noqa: S608
"""dbt under `connector: motherduck` (#822): every command that authors, builds
or reads the dev target runs on the local mirror `dex mirror` writes, never on
MotherDuck. A local DuckDB file stands in for `md:<database>`, so nothing here
needs a network or a token that works.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core import connect  # noqa: E402
from exmergo_dex_core.adapters import motherduck as md_adapter  # noqa: E402
from exmergo_dex_core.cli import main  # noqa: E402
from exmergo_dex_core.config import DexConfig  # noqa: E402
from exmergo_dex_core.engine import DexEngine  # noqa: E402

DATABASE = "shopdb"
MIRROR = f".dex/mirror/{DATABASE}.duckdb"


def _source(directory: Path) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{DATABASE}.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA shop")
    connection.execute(
        "CREATE TABLE shop.orders AS SELECT range AS order_id, "
        "range % 7 AS customer_id, range * 2.5 AS amount FROM range(40)"
    )
    connection.close()
    return path


def _repo(tmp_path: Path, extra: str = "") -> Path:
    repo = tmp_path / "repo"
    (repo / ".dex").mkdir(parents=True)
    (repo / ".git").mkdir()
    (repo / ".dex" / "config.yml").write_text(
        "connector: motherduck\n"
        "motherduck:\n"
        f"  database: {DATABASE}\n"
        "  schemas: [shop]\n" + extra + "budget:\n"
        "  ceiling: 200\n"
        "  session_ceiling: 1000\n",
        encoding="utf-8",
    )
    return repo


class _Live:
    """Stands in for MotherDuck and counts every connection opened to it."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.opened = 0

    def connect(self, target: str, *, config: dict):
        self.opened += 1
        return duckdb.connect(str(self.path), read_only=True, config=config)


@pytest.fixture
def project(tmp_path, monkeypatch):
    """A repo on `connector: motherduck` whose mirror has been written."""

    source = _source(tmp_path / "source")
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    live = _Live(source)
    monkeypatch.setattr(md_adapter, "_default_connect", live.connect)
    DexEngine.from_repo(repo, confirmed=True).mirror(attach_target=str(source))
    return repo, live


def _cli(capsys, *argv: str) -> dict:
    capsys.readouterr()
    main(list(argv))
    return json.loads(capsys.readouterr().out)


# --- the routing rule -------------------------------------------------------


def _config(read_from: str = "live") -> DexConfig:
    return DexConfig.model_validate(
        {
            "connector": "motherduck",
            "motherduck": {"database": DATABASE, "read_from": read_from},
        }
    )


@pytest.mark.parametrize(
    "group, subcommand, target_dev, read_from, expected",
    [
        ("transform", "build", False, "live", True),
        ("transform", "plan", False, "live", True),
        ("transform", "references", False, "live", True),
        ("transform", "init", False, "live", False),
        ("transform", "init", False, "mirror", False),
        ("semantic", "plan", False, "live", True),
        ("explore", "profile", False, "live", False),
        ("explore", "profile", True, "live", True),
        ("explore", "query", False, "mirror", True),
        ("maintain", "verify", False, "live", False),
        ("maintain", "verify", True, "live", True),
        ("maintain", "check", False, "mirror", True),
        ("connect", "test", False, "mirror", False),
        ("mirror", None, False, "mirror", False),
        ("config", "get", False, "mirror", False),
    ],
)
def test_what_is_served_from_the_mirror(
    group, subcommand, target_dev, read_from, expected
):
    served = connect.served_from_mirror(
        _config(read_from), group, subcommand, target_dev=target_dev
    )
    assert served is expected


def test_no_other_connector_is_ever_served_from_a_mirror():
    config = DexConfig.model_validate(
        {
            "connector": "duckdb",
            "duckdb": {"path": "x.duckdb"},
            "motherduck": {"database": DATABASE, "read_from": "mirror"},
        }
    )
    assert not connect.served_from_mirror(config, "transform", "build")


def test_the_view_is_duckdb_on_the_mirror_and_keeps_the_motherduck_block():
    view = connect.mirror_view(_config())
    assert view.connector == "duckdb" and view.duckdb.path == MIRROR
    assert view.duckdb.dev is None and view.duckdb.prod is None
    assert view.motherduck.database == DATABASE
    assert connect.paradigm_for("duckdb", view).value == "free_local"


def test_read_from_takes_live_or_mirror_only():
    with pytest.raises(ValueError):
        _config("replica")


# --- the engine switch ------------------------------------------------------


def test_a_missing_mirror_is_refused_naming_dex_mirror(tmp_path, monkeypatch, capsys):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    out = _cli(capsys, "transform", "build", "--target", "dev")
    assert out["status"] == "error"
    assert "dex mirror" in json.dumps(out["errors"])
    assert not (repo / MIRROR).exists()
    out = _cli(capsys, "explore", "inventory", "--target", "dev")
    # A flag the command does not take is argparse's to refuse, not ours.
    assert out["status"] == "error"


def test_repository_only_commands_need_no_mirror(tmp_path, monkeypatch, capsys):
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    out = _cli(capsys, "transform", "plans")
    assert out["status"] == "ok", out["errors"]


def test_scope_is_refused_by_name_on_a_mirror_served_command(project, capsys):
    out = _cli(capsys, "transform", "plans", "--scope", "shop")
    assert out["status"] == "error"
    assert "--scope does not apply" in json.dumps(out["errors"])


def test_dbt_commands_never_open_motherduck(project, capsys):
    _repo_dir, live = project
    before = live.opened
    out = _cli(capsys, "explore", "inventory", "--target", "dev")
    assert out["status"] == "error"  # inventory takes no --target
    out = _cli(capsys, "explore", "profile", "shop.orders", "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "duckdb"
    assert out["connection"]["target"]["mirror_of"] == DATABASE
    assert out["connection"]["target"]["path"].endswith(f"{DATABASE}.duckdb")
    assert out["connection"]["source"] == ".dex/config.yml"
    assert out["cost"]["paradigm"] == "free_local"
    assert live.opened == before


def test_read_from_mirror_sends_explore_to_the_mirror(tmp_path, monkeypatch, capsys):
    source = _source(tmp_path / "source")
    repo = _repo(tmp_path, extra="  read_from: mirror\n")
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    live = _Live(source)
    monkeypatch.setattr(md_adapter, "_default_connect", live.connect)
    DexEngine.from_repo(repo, confirmed=True).mirror(attach_target=str(source))
    out = _cli(capsys, "explore", "profile", "shop.orders")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "duckdb" and live.opened == 0
    # `connect test` still speaks to MotherDuck itself.
    caps = _cli(capsys, "connect", "test")
    assert caps["connection"]["connector"] == "motherduck" and live.opened == 1


def test_live_and_mirror_reads_share_one_cache(project, capsys):
    """The mirror's profiles are the live database's, under the same
    identifiers: switching between the two never throws the other's away."""

    repo, _live = project
    out = _cli(capsys, "explore", "profile", "shop.orders", "--confirm")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "motherduck"

    def stored() -> dict:
        return json.loads((repo / ".dex" / "cache.json").read_text())

    assert stored()["provenance"]["connector"] == "motherduck"
    out = _cli(capsys, "explore", "profile", "shop.orders", "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "duckdb"
    assert not any("prior cache" in note for note in out["data"].get("notes", []))
    assert stored()["provenance"]["connector"] == "motherduck"
    # And back: the live read finds the profile and asks for nothing.
    out = _cli(capsys, "explore", "query", "SELECT count(*) AS n FROM shop.orders")
    assert out["status"] == "needs_confirmation"
    assert set(out["data"]["per_table_seconds"]) == set()


def test_live_explore_stays_on_motherduck(project, capsys):
    _repo_dir, live = project
    out = _cli(capsys, "explore", "inventory")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "motherduck" and live.opened == 1
    assert "path" not in out["connection"]["target"]


# --- transform init ---------------------------------------------------------


def test_init_renders_a_duckdb_profile_on_the_mirror(project, capsys):
    repo, live = project
    out = _cli(capsys, "transform", "init", "analytics")
    assert out["status"] == "ok", out["errors"]
    profile = yaml.safe_load((repo / "analytics" / "profiles.yml").read_text())
    dev = profile["analytics"]["outputs"]["dev"]
    assert dev == {
        "type": "duckdb",
        "path": f"../{MIRROR}",
        "schema": "dbt_dev",
    }
    text = (repo / "analytics" / "profiles.yml").read_text()
    assert "md:" not in text and "token" not in text.lower()
    config = yaml.safe_load((repo / ".dex" / "config.yml").read_text())
    assert config["connector"] == "motherduck"
    assert config["motherduck"]["dev"] == "dbt_dev"
    assert "duckdb" not in config
    assert live.opened == 0


def test_init_needs_a_named_database_and_takes_no_path(tmp_path, monkeypatch, capsys):
    bare = tmp_path / "bare"
    (bare / ".git").mkdir(parents=True)
    monkeypatch.chdir(bare)
    out = _cli(capsys, "transform", "init", "analytics", "--connector", "motherduck")
    assert out["status"] == "error"
    assert "motherduck.database" in json.dumps(out["errors"])
    repo = _repo(tmp_path)
    monkeypatch.chdir(repo)
    out = _cli(capsys, "transform", "init", "analytics", "--path", "x.duckdb")
    assert out["status"] == "error"
    assert not (repo / "analytics").exists()


def test_init_refuses_a_dev_schema_that_is_also_a_source(tmp_path, monkeypatch, capsys):
    repo = _repo(tmp_path, extra="  dev: shop\n")
    monkeypatch.chdir(repo)
    out = _cli(capsys, "transform", "init", "analytics")
    assert out["status"] == "error"
    assert "also a source" in json.dumps(out["errors"])


# --- building ---------------------------------------------------------------


def _write_model(repo: Path) -> None:
    models = repo / "analytics" / "models" / "staging"
    (models / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: shop\n    schema: shop\n"
        "    tables:\n      - name: orders\n",
        encoding="utf-8",
    )
    (models / "stg_orders.sql").write_text(
        "select order_id, customer_id, amount from {{ source('shop', 'orders') }}\n",
        encoding="utf-8",
    )


@pytest.fixture
def built(project, capsys):
    pytest.importorskip("dbt.adapters.duckdb")
    repo, live = project
    assert _cli(capsys, "transform", "init", "analytics")["status"] == "ok"
    _write_model(repo)
    out = _cli(capsys, "transform", "build", "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    return repo, live, out


def test_a_build_lands_in_the_dev_schema_of_the_mirror_only(built, capsys):
    repo, live, out = built
    assert out["connection"]["connector"] == "duckdb"
    assert out["cost"]["paradigm"] == "free_local"
    assert live.opened == 0
    connection = duckdb.connect(str(repo / MIRROR), read_only=True)
    try:
        rows = connection.execute(
            "SELECT table_schema, table_name FROM information_schema.tables "
            "WHERE table_name = 'stg_orders'"
        ).fetchall()
        assert rows == [("dbt_dev", "stg_orders")]
        assert connection.execute("SELECT current_database()").fetchone()[0] == DATABASE
    finally:
        connection.close()
    # The source the stand-in serves was never written to.
    source = duckdb.connect(str(live.path), read_only=True)
    try:
        assert not source.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = 'stg_orders'"
        ).fetchall()
    finally:
        source.close()


def test_the_built_model_is_read_with_target_dev_and_refused_without(built, capsys):
    _repo_dir, live, _ = built
    sql = f"SELECT count(*) AS n FROM {DATABASE}.dbt_dev.stg_orders"
    out = _cli(capsys, "explore", "query", sql, "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    assert out["data"]["cells"] == [[40]] and live.opened == 0
    refused = _cli(capsys, "explore", "query", sql, "--confirm")
    assert refused["status"] == "error"
    assert "--target dev" in json.dumps(refused["errors"])


def test_a_prod_target_is_refused(built, capsys):
    _repo_dir, live, _ = built
    out = _cli(capsys, "transform", "build", "--target", "prod")
    assert out["status"] == "error" and live.opened == 0


def test_a_profile_that_names_motherduck_is_refused(built, capsys):
    repo, live, _ = built
    profile = repo / "analytics" / "profiles.yml"
    profile.write_text(
        profile.read_text().replace(f"../{MIRROR}", f"md:{DATABASE}"), encoding="utf-8"
    )
    out = _cli(capsys, "transform", "build", "--target", "dev")
    assert out["status"] == "error"
    assert "names MotherDuck" in json.dumps(out["errors"])
    assert live.opened == 0


def test_a_profile_building_into_another_schema_is_refused(built, capsys):
    repo, _live, _ = built
    profile = repo / "analytics" / "profiles.yml"
    profile.write_text(
        profile.read_text().replace("schema: dbt_dev", "schema: main"),
        encoding="utf-8",
    )
    out = _cli(capsys, "transform", "build", "--target", "dev")
    assert out["status"] == "error"
    assert "motherduck.dev" in json.dumps(out["errors"])


def test_a_refresh_drops_the_build_and_the_next_build_restores_it(built, capsys):
    repo, live, _ = built
    result = DexEngine.from_repo(repo, confirmed=True).mirror(
        attach_target=str(live.path)
    )
    assert result.data()["dropped_dev_relations"] == 1
    out = _cli(capsys, "transform", "build", "--target", "dev")
    assert out["status"] == "ok", out["errors"]


def test_a_snapshot_leaves_the_mirrors_dev_builds_out_of_the_baseline(built, capsys):
    """dbt's models exist only in the mirror, so a baseline that pinned them
    would have the next live check report each as a dropped table."""

    repo, _live, _ = built
    model = f"{DATABASE}.dbt_dev.stg_orders"
    out = _cli(capsys, "explore", "profile", model, "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    out = _cli(capsys, "explore", "profile", "shop.orders", "--confirm")
    assert out["status"] == "ok", out["errors"]

    snap = _cli(capsys, "maintain", "snapshot")
    assert snap["status"] == "ok", snap["errors"]
    assert any("left out of the baseline" in w for w in snap["warnings"])
    pinned = json.loads((repo / ".dex" / "snapshot.json").read_text())
    identifiers = [d["identifier"] for d in pinned["warehouse"]["datasets"]]
    assert identifiers == [f"{DATABASE}.shop.orders"]

    check = _cli(capsys, "maintain", "check")
    assert check["status"] == "ok", check["errors"]
    assert not [
        f for f in check["data"]["findings"] if f.get("code") == "table_dropped"
    ]


def test_a_preflight_on_the_unswitched_config_reads_the_same_view(project, capsys):
    """Setup preflights before any command has switched the engine. A correct
    profile is not a connector mismatch there, and a missing mirror is still
    named."""

    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.transform import dev_target

    repo, _live = project
    assert _cli(capsys, "transform", "init", "analytics")["status"] == "ok"
    config = load_config(repo)
    assert config.connector == "motherduck"
    assert dev_target.check(repo / "analytics", "dev", config, repo) == []
    (repo / MIRROR).unlink()
    with pytest.raises(dev_target.DevTargetError, match="dex mirror"):
        dev_target.check(repo / "analytics", "dev", config, repo)


def test_a_profile_taken_on_the_mirror_is_dated_by_the_mirrors_refresh(project, capsys):
    """The mirror holds the data as it was at its last refresh, so a profile of
    it is that old however recently it ran: a live command judges its
    freshness, and the value-shape evidence behind a PII flag, by that date."""

    repo, _live = project
    sidecar = repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json"
    record = json.loads(sidecar.read_text())
    record["refreshed_at"] = "2020-01-01T00:00:00+00:00"
    sidecar.write_text(json.dumps(record), encoding="utf-8")

    out = _cli(capsys, "explore", "profile", "shop.orders", "--target", "dev")
    assert out["status"] == "ok", out["errors"]
    stored = json.loads((repo / ".dex" / "cache.json").read_text())
    (dataset,) = stored["datasets"]
    assert dataset["profiled_at"] == "2020-01-01T00:00:00+00:00"
    # The envelope reports the same date the cache holds.
    assert "2020-01-01" in json.dumps(out["data"]["datasets"][0])

    # Too old for the live side to reuse: it asks to take its own.
    ask = _cli(capsys, "explore", "profile", "shop.orders")
    assert ask["status"] == "needs_confirmation"
    assert f"{DATABASE}.shop.orders" in ask["data"]["per_table_seconds"]


def test_a_mirror_profile_never_replaces_newer_live_evidence(project, capsys):
    """A live profile taken after the mirror's last refresh is the newer
    evidence: a forced re-profile on the mirror does not overwrite it."""

    repo, _live = project
    sidecar = repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json"
    record = json.loads(sidecar.read_text())
    record["refreshed_at"] = "2020-01-01T00:00:00+00:00"
    sidecar.write_text(json.dumps(record), encoding="utf-8")

    live = _cli(capsys, "explore", "profile", "shop.orders", "--confirm")
    assert live["status"] == "ok", live["errors"]
    cache = repo / ".dex" / "cache.json"
    (before,) = json.loads(cache.read_text())["datasets"]

    out = _cli(
        capsys, "explore", "profile", "shop.orders", "--target", "dev", "--refresh"
    )
    assert out["status"] == "ok", out["errors"]
    (after,) = json.loads(cache.read_text())["datasets"]
    assert after["profiled_at"] == before["profiled_at"]
