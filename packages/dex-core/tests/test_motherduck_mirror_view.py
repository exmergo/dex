# ruff: noqa: S608
"""dbt under `connector: motherduck` (#1816): dbt builds on MotherDuck, in
`motherduck.dev`, and every `transform` and `semantic` command, and every read
of the dev target, runs there. The local mirror `dex mirror` writes serves only
the `explore` and `maintain` reads `motherduck.read_from: mirror` sends to it. A
local DuckDB file stands in for `md:<database>`, so nothing here needs a network
or a token that works.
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


def _read_from(repo: Path, where: str) -> None:
    """Point `motherduck.read_from` at ``where`` in the repo's config."""

    config = repo / ".dex" / "config.yml"
    text = config.read_text(encoding="utf-8")
    text = text.replace("  read_from: mirror\n", "").replace(
        "  schemas: [shop]\n", f"  schemas: [shop]\n  read_from: {where}\n"
    )
    config.write_text(text, encoding="utf-8")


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
        ("transform", "build", False, "live", False),
        ("transform", "build", True, "mirror", False),
        ("transform", "plan", False, "mirror", False),
        ("transform", "references", False, "live", False),
        ("transform", "init", False, "mirror", False),
        ("semantic", "plan", False, "mirror", False),
        ("semantic", "define", False, "live", False),
        ("explore", "semantic", False, "live", False),
        ("explore", "semantic", True, "mirror", False),
        ("explore", "profile", False, "live", False),
        ("explore", "profile", True, "live", False),
        ("explore", "profile", True, "mirror", False),
        ("explore", "query", False, "mirror", True),
        ("maintain", "verify", False, "live", False),
        ("maintain", "verify", True, "mirror", False),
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
    assert not connect.served_from_mirror(config, "explore", "profile")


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
    repo = _repo(tmp_path, extra="  read_from: mirror\n")
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    out = _cli(capsys, "explore", "profile", "shop.orders")
    assert out["status"] == "error"
    assert "dex mirror" in json.dumps(out["errors"])
    assert not (repo / MIRROR).exists()


def test_transform_needs_no_mirror(tmp_path, monkeypatch, capsys):
    repo = _repo(tmp_path, extra="  read_from: mirror\n")
    monkeypatch.chdir(repo)
    out = _cli(capsys, "transform", "plans")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "motherduck"
    assert not (repo / MIRROR).exists()


def test_scope_is_refused_by_name_on_a_mirror_served_command(project, capsys):
    repo, _live = project
    _read_from(repo, "mirror")
    out = _cli(capsys, "explore", "profile", "shop.orders", "--scope", "shop")
    assert out["status"] == "error"
    assert "--scope does not apply" in json.dumps(out["errors"])


def test_target_dev_reads_motherduck_even_under_read_from_mirror(project, capsys):
    """dbt builds on MotherDuck, so the mirror never holds the dev schema."""

    repo, live = project
    _read_from(repo, "mirror")
    before = live.opened
    out = _cli(capsys, "explore", "profile", "shop.orders", "--target", "dev")
    assert out["connection"]["connector"] == "motherduck", out
    assert out["cost"]["paradigm"] != "free_local"
    assert live.opened > before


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


def test_a_dev_build_is_read_with_target_dev_and_refused_without(
    tmp_path, monkeypatch, capsys
):
    """What dbt built into `motherduck.dev` is read live, priced, for the one
    command that says `--target dev`; any other read names the flag."""

    source = _source(tmp_path / "source")
    connection = duckdb.connect(str(source))
    connection.execute("CREATE SCHEMA dbt_dev")
    connection.execute("CREATE TABLE dbt_dev.stg_orders AS SELECT * FROM shop.orders")
    connection.close()
    repo = _repo(tmp_path, extra="  dev: dbt_dev\n")
    monkeypatch.chdir(repo)
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    monkeypatch.setattr(md_adapter, "_default_connect", _Live(source).connect)
    sql = f"SELECT count(*) AS n FROM {DATABASE}.dbt_dev.stg_orders"
    out = _cli(capsys, "explore", "query", sql, "--target", "dev", "--confirm")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "motherduck"
    assert out["data"]["cells"] == [[40]]
    refused = _cli(capsys, "explore", "query", sql, "--confirm")
    assert refused["status"] == "error"
    assert "--target dev" in json.dumps(refused["errors"])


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
    _read_from(repo, "mirror")
    out = _cli(capsys, "explore", "profile", "shop.orders")
    assert out["status"] == "ok", out["errors"]
    assert out["connection"]["connector"] == "duckdb"
    assert not any("prior cache" in note for note in out["data"].get("notes", []))
    assert stored()["provenance"]["connector"] == "motherduck"
    # And back: the live read finds the profile and asks for nothing.
    _read_from(repo, "live")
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


def test_init_renders_a_duckdb_profile_on_motherduck(project, capsys):
    repo, _live = project
    out = _cli(capsys, "transform", "init", "analytics")
    assert out["status"] == "ok", out["errors"]
    profile = yaml.safe_load((repo / "analytics" / "profiles.yml").read_text())
    dev = profile["analytics"]["outputs"]["dev"]
    assert dev == {
        "type": "duckdb",
        "path": f"md:{DATABASE}",
        "schema": "dbt_dev",
        "settings": {"motherduck_token": "{{ env_var('MOTHERDUCK_TOKEN') }}"},
    }
    # The token is a reference, never a value.
    assert "not-a-real-token" not in (repo / "analytics" / "profiles.yml").read_text()
    config = yaml.safe_load((repo / ".dex" / "config.yml").read_text())
    assert config["connector"] == "motherduck"
    assert config["motherduck"]["dev"] == "dbt_dev"
    assert "duckdb" not in config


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


# --- the dev-target preflight (#1819) ----------------------------------------


@pytest.fixture
def initialized(project, capsys):
    repo, live = project
    assert _cli(capsys, "transform", "init", "analytics")["status"] == "ok"
    return repo, live


def _preflight(repo: Path) -> list[str]:
    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.storage import FilesystemStore
    from exmergo_dex_core.transform import dev_target

    return dev_target.check(
        repo / "analytics",
        "dev",
        load_config(repo),
        repo,
        store=FilesystemStore(repo),
    )


def _edit_profile(repo: Path, old: str, new: str) -> None:
    profile = repo / "analytics" / "profiles.yml"
    text = profile.read_text(encoding="utf-8")
    assert old in text
    profile.write_text(text.replace(old, new), encoding="utf-8")


def test_the_rendered_profile_passes_and_a_missing_dev_schema_is_a_note(initialized):
    repo, live = initialized
    warnings = _preflight(repo)
    assert any("dbt will create it" in w for w in warnings), warnings
    assert live.opened >= 1


def _jwt(claims: dict) -> str:
    import base64

    def part(data: dict) -> str:
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=")

    return f"{part({'alg': 'HS256'})}.{part(claims)}.c2lnbmF0dXJl"


def test_a_build_with_a_read_scaling_token_is_refused_before_dbt(
    initialized, monkeypatch
):
    """It reads a replica and cannot write (#1818); a compile, which only
    reads, still runs with it."""

    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.storage import FilesystemStore
    from exmergo_dex_core.transform import dev_target

    repo, _live = initialized
    monkeypatch.setenv("MOTHERDUCK_TOKEN", _jwt({"tokenType": "read_scaling"}))
    with pytest.raises(dev_target.DevTargetError, match="read-scaling") as raised:
        _preflight(repo)
    # The refusal names where the token came from, never any part of it.
    assert "eyJ" not in str(raised.value)
    warnings = dev_target.check(
        repo / "analytics",
        "dev",
        load_config(repo),
        repo,
        store=FilesystemStore(repo),
        writes=False,
    )
    assert isinstance(warnings, list)


def test_a_build_with_no_token_anywhere_is_refused_before_dbt(initialized, monkeypatch):
    from exmergo_dex_core.connect import MotherDuckTokenMissingError

    repo, _live = initialized
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    with pytest.raises(MotherDuckTokenMissingError, match="browser login"):
        _preflight(repo)


def test_a_profile_on_the_mirror_is_drift_naming_the_output_to_write(initialized):
    """A profile rendered before #1816 points at the mirror; init never touches
    an existing project, so the refusal spells out the output instead."""

    repo, _live = initialized
    _edit_profile(repo, f"md:{DATABASE}", f"../{MIRROR}")
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match="local file") as raised:
        _preflight(repo)
    # What the envelope prints, after its masking: a `token: value` line
    # would read `***` and lose the env_var the reader has to write.
    from exmergo_dex_core.envelope import redact

    message = redact(str(raised.value))
    assert f'path: "md:{DATABASE}"' in message
    assert "`{{ env_var('MOTHERDUCK_TOKEN') }}`" in message
    assert "***" not in message
    assert "profiles_yml" in message
    assert "not-a-real-token" not in message


def test_a_build_into_the_mirror_file_is_refused(initialized):
    """The older spelling (connector duckdb on the mirror) would build into a
    file every refresh replaces."""

    repo, _live = initialized
    _edit_profile(repo, f"md:{DATABASE}", f"../{MIRROR}")
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "connector: motherduck\n",
            f"connector: duckdb\nduckdb:\n  path: {MIRROR}\n",
        ),
        encoding="utf-8",
    )
    profile = repo / "analytics" / "profiles.yml"
    profile.write_text(
        "\n".join(
            line
            for line in profile.read_text().splitlines()
            if "settings" not in line and "motherduck_token" not in line
        )
        + "\n",
        encoding="utf-8",
    )
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match="replaces on every refresh"):
        _preflight(repo)


def test_a_profile_on_another_database_is_drift(initialized):
    repo, _live = initialized
    _edit_profile(repo, f"md:{DATABASE}", "md:otherdb")
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match=r"motherduck\.database"):
        _preflight(repo)


def test_a_profile_building_into_another_schema_is_drift(initialized):
    repo, _live = initialized
    _edit_profile(repo, "schema: dbt_dev", "schema: main")
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match=r"motherduck\.dev"):
        _preflight(repo)


def test_a_database_the_token_cannot_see_is_refused(initialized, monkeypatch, tmp_path):
    repo, _live = initialized
    other = tmp_path / "elsewhere" / "otherdb.duckdb"
    other.parent.mkdir()
    duckdb.connect(str(other)).close()
    monkeypatch.setattr(md_adapter, "_default_connect", _Live(other).connect)
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match=f"CREATE DATABASE {DATABASE}"):
        _preflight(repo)


def test_an_md_path_under_another_connector_is_refused(initialized):
    repo, _live = initialized
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "connector: motherduck\n", f"connector: duckdb\nduckdb:\n  path: {MIRROR}\n"
        ),
        encoding="utf-8",
    )
    from exmergo_dex_core.transform.dev_target import DevTargetError

    with pytest.raises(DevTargetError, match="connector: motherduck"):
        _preflight(repo)


def test_a_prod_target_is_refused(initialized, capsys):
    out = _cli(capsys, "transform", "build", "--target", "prod")
    assert out["status"] == "error"


def test_a_profile_taken_on_the_mirror_is_dated_by_the_mirrors_refresh(project, capsys):
    """The mirror holds the data as it was at its last refresh, so a profile of
    it is that old however recently it ran: a live command judges its
    freshness, and the value-shape evidence behind a PII flag, by that date."""

    repo, _live = project
    sidecar = repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json"
    record = json.loads(sidecar.read_text())
    record["refreshed_at"] = "2020-01-01T00:00:00+00:00"
    sidecar.write_text(json.dumps(record), encoding="utf-8")

    _read_from(repo, "mirror")
    out = _cli(capsys, "explore", "profile", "shop.orders")
    assert out["status"] == "ok", out["errors"]
    stored = json.loads((repo / ".dex" / "cache.json").read_text())
    (dataset,) = stored["datasets"]
    assert dataset["profiled_at"] == "2020-01-01T00:00:00+00:00"
    # The envelope reports the same date the cache holds.
    assert "2020-01-01" in json.dumps(out["data"]["datasets"][0])

    # Too old for the live side to reuse: it asks to take its own.
    _read_from(repo, "live")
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

    _read_from(repo, "mirror")
    out = _cli(capsys, "explore", "profile", "shop.orders", "--refresh")
    assert out["status"] == "ok", out["errors"]
    (after,) = json.loads(cache.read_text())["datasets"]
    assert after["profiled_at"] == before["profiled_at"]


def _md_config():
    from types import SimpleNamespace

    return SimpleNamespace(motherduck=SimpleNamespace(dev="dbt_dev", database="db"))


def test_a_database_motherduck_refuses_is_a_refusal_before_dbt(tmp_path):
    from exmergo_dex_core.transform import dev_target

    def probe(connector):
        return None, (
            "could not preflight the dev database (MotherDuckConnectionError: "
            "could not open MotherDuck database 'db' read-only); dbt will report"
        )

    with pytest.raises(dev_target.DevTargetError, match="CREATE DATABASE db"):
        dev_target._motherduck_namespace(tmp_path, _md_config(), probe)


def test_another_probe_failure_stays_a_note(tmp_path):
    from exmergo_dex_core.transform import dev_target

    def probe(connector):
        return None, "could not preflight the dev database (ImportError: x)"

    notes = dev_target._motherduck_namespace(tmp_path, _md_config(), probe)

    assert notes == ["could not preflight the dev database (ImportError: x)"]
