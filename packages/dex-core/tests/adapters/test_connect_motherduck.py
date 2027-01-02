"""The MotherDuck connector (#822): config, the token rule, the free catalog,
pricing, and the `md:` path refusal under the duckdb connector. The billed
reads are in `test_motherduck_live_reads.py`.

A local DuckDB file named like the database stands in for `md:<database>`
through the adapter's injectable connect, so nothing here needs a network.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core import motherduck_pricing as pricing  # noqa: E402
from exmergo_dex_core.adapters import (  # noqa: E402
    get_adapter,
    get_dialect,
    is_free_connector,
)
from exmergo_dex_core.adapters import motherduck as md_adapter  # noqa: E402
from exmergo_dex_core.config import DexConfig, MotherDuckTarget  # noqa: E402
from exmergo_dex_core.connect import (  # noqa: E402
    ScopeError,
    open_adapter,
    paradigm_for,
)
from exmergo_dex_core.envelope import Paradigm, Reason, reason_for, redact  # noqa: E402
from exmergo_dex_core.storage import FilesystemStore  # noqa: E402

DATABASE = "shopdb"


@pytest.fixture
def warehouse(tmp_path: Path) -> Path:
    path = tmp_path / f"{DATABASE}.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA shop")
    connection.execute(
        "CREATE TABLE shop.orders AS SELECT range AS id FROM range(1000)"
    )
    connection.execute("CREATE VIEW shop.v AS SELECT * FROM shop.orders")
    connection.execute("CREATE SCHEMA other")
    connection.execute("CREATE TABLE other.hidden AS SELECT 1 AS x")
    connection.execute("CREATE SCHEMA _dex_mirror")
    connection.execute("CREATE TABLE _dex_mirror.manifest AS SELECT 1 AS x")
    connection.close()
    return path


class _Recorder:
    """Wraps a local read-only connection and records every statement."""

    def __init__(self, path: Path) -> None:
        self.statements: list[str] = []
        self._path = path

    def connect(self, target: str, *, config: dict):
        self.target = target
        connection = duckdb.connect(str(self._path), read_only=True, config=config)
        recorder = self

        class _Tracked:
            def execute(self, sql, params=None):
                recorder.statements.append(sql)
                return connection.execute(sql, params or [])

            def __getattr__(self, name):
                return getattr(connection, name)

        return _Tracked()


def _adapter(warehouse: Path, **target):
    recorder = _Recorder(warehouse)
    target.setdefault("schemas", ["shop"])
    adapter = get_adapter(
        "motherduck",
        target=MotherDuckTarget(database=DATABASE, **target),
        connect=recorder.connect,
    )
    return adapter, recorder


def test_the_connector_is_billed_and_speaks_duckdb():
    assert not is_free_connector("motherduck")
    assert get_dialect("motherduck") == "duckdb"
    assert paradigm_for("motherduck") is Paradigm.COMPUTE_TIME


def test_every_connector_with_a_dialect_declares_its_paradigm():
    """An unknown name defaults to free in the paradigm table, so a billed
    connector missing from it would read as free; every one is listed."""

    from exmergo_dex_core.adapters import _DIALECTS
    from exmergo_dex_core.connect import _PARADIGMS

    undeclared = [
        name
        for name in _DIALECTS
        if not is_free_connector(name) and name not in _PARADIGMS
    ]
    assert undeclared == []


def test_the_connection_string_attaches_one_database_with_no_file_reads(warehouse):
    _, recorder = _adapter(warehouse)
    assert recorder.target.startswith(f"md:{DATABASE}?")
    assert "attach_mode=single" in recorder.target
    assert "saas_mode=true" in recorder.target
    assert "custom_user_agent=dex" in recorder.target
    assert "token" not in recorder.target


def test_inventory_is_filtered_and_hides_dex_bookkeeping(warehouse):
    adapter, _ = _adapter(warehouse)
    identifiers = {o.identifier for o in adapter.list_objects()}
    assert identifiers == {f"{DATABASE}.shop.orders", f"{DATABASE}.shop.v"}
    orders = next(o for o in adapter.list_objects() if o.name == "orders")
    assert orders.row_count == 1000
    assert orders.byte_size and orders.byte_size % pricing.BLOCK_SIZE_BYTES == 0


def test_an_empty_allowlist_reads_every_schema_but_the_hidden_ones(warehouse):
    adapter, _ = _adapter(warehouse, schemas=[])
    schemas = {o.schema for o in adapter.list_objects()}
    assert schemas == {"shop", "other"}


def test_listing_covered_reads_a_single_part_namespace_as_a_schema(warehouse):
    """A legacy ``schema.relation`` cache spelling hands the schema name alone;
    it matching the database's name is not coverage (#1661)."""

    adapter, _ = _adapter(warehouse)
    assert adapter.listing_covered(f"{DATABASE}.shop") is True
    assert adapter.listing_covered(f"{DATABASE}.other") is False
    assert adapter.listing_covered("shop") is True
    assert adapter.listing_covered("other") is False
    # A schema named like the database is still outside the read allowlist.
    assert adapter.listing_covered(DATABASE) is False

    unscoped, _ = _adapter(warehouse, schemas=[])
    assert unscoped.listing_covered(DATABASE) is True
    assert unscoped.listing_covered("other") is True


def test_row_counts_come_from_metadata_with_no_count_star(warehouse):
    adapter, recorder = _adapter(warehouse)
    meta, columns = adapter.table_metadata(f"{DATABASE}.shop.orders")
    assert meta.row_count == 1000 and [c.name for c in columns] == ["id"]
    assert not any("count(*)" in s.lower() for s in recorder.statements)


def test_an_adapter_with_no_cost_gate_reads_the_catalog_and_scans_nothing(warehouse):
    """The gate is what makes a billed scan admissible; without one the free
    catalog still answers and no row is read."""

    adapter, recorder = _adapter(warehouse)
    for call in (
        lambda: adapter.run_query("SELECT 1", max_rows=1, timeout_seconds=1),
        lambda: adapter.exact_distinct_counts(f"{DATABASE}.shop.orders", ["id"]),
        lambda: adapter.describe_query("SELECT 1"),
    ):
        with pytest.raises(Exception) as raised:
            call()
        assert reason_for(raised.value) is Reason.GUARD
    assert not any("shop" in s and "duckdb_" not in s for s in recorder.statements)


def test_capabilities_report_the_instance_and_the_mirror(warehouse):
    adapter, _ = _adapter(warehouse, instance="standard")
    caps = adapter.capabilities()
    assert caps["connector"] == "motherduck" and caps["dialect"] == "duckdb"
    assert caps["read_only"] is True and caps["session_read_only"] is True
    assert caps["paradigm"] == "compute_time"
    assert caps["instance"] == "standard" and caps["cooldown_seconds"] == 60
    assert caps["live_reads"] == "priced"
    assert "60 seconds plus a 60-second cooldown" in caps["warnings"][0]
    pulse, _ = _adapter(warehouse)
    assert "warnings" not in pulse.capabilities()
    assert caps["mirror"] == {
        "path": f".dex/mirror/{DATABASE}.duckdb",
        "exists": False,
        "refreshed_at": None,
    }


def test_an_open_failure_names_no_path_or_token(tmp_path):
    def failing(target, *, config):
        raise duckdb.IOException(
            "Request failed: not authenticated. /Users/someone/.duckdb/extensions "
            "token=eyJhbGciOi.eyJzdWIi.abc"
        )

    with pytest.raises(md_adapter.MotherDuckConnectionError) as raised:
        get_adapter(
            "motherduck", target=MotherDuckTarget(database=DATABASE), connect=failing
        )
    message = str(raised.value)
    assert DATABASE in message
    assert "/Users/" not in message and "eyJ" not in message


def test_pulse_has_a_per_statement_floor_and_no_tail():
    estimate = pricing.price(
        {"a": 10, "b": 400 * 1024 * 1024},
        instance="pulse",
        cooldown_seconds=None,
        bytes_per_second=200 * 1024 * 1024,
    )
    assert estimate.lines == {"a": 1.0, "b": 2.0}
    assert estimate.total == 3.0


def test_a_wall_clock_size_states_its_cooldown_and_minimum():
    estimate = pricing.price(
        {"a": 10}, instance="standard", cooldown_seconds=None, bytes_per_second=1.0
    )
    assert estimate.lines[pricing.COOLDOWN_LINE] == 60.0
    assert estimate.total == 70.0
    small = pricing.price(
        {"a": 1}, instance="standard", cooldown_seconds=None, bytes_per_second=10.0
    )
    assert small.total == 60.1 and pricing.MINIMUM_LINE not in small.lines
    mega = pricing.price(
        {}, instance="mega", cooldown_seconds=None, bytes_per_second=1.0
    )
    assert mega.total == 300.0
    custom = pricing.price(
        {}, instance="jumbo", cooldown_seconds=120, bytes_per_second=1.0
    )
    assert custom.lines[pricing.COOLDOWN_LINE] == 120.0


@pytest.mark.parametrize(
    "block, fragment",
    [
        ({"database": "md:shopdb"}, "plain identifier"),
        ({"database": "shopdb?motherduck_token=x"}, "plain identifier"),
        ({"database": "shopdb", "instance": "huge"}, "instance must be one of"),
        ({"database": "shopdb", "cooldown_seconds": 60}, "does not apply to a pulse"),
        (
            {"database": "shopdb", "instance": "standard", "cooldown_seconds": 10},
            "between 60 and 86400",
        ),
        ({"database": "shopdb", "mirror": {"path": "/abs/shopdb.duckdb"}}, "relative"),
        ({"database": "shopdb", "mirror": {"path": "x/other.duckdb"}}, "named shopdb"),
        ({"database": "shopdb", "dev": "main", "prod": "main"}, "dev namespace"),
    ],
)
def test_the_config_refuses(block, fragment):
    with pytest.raises(ValueError, match=fragment):
        DexConfig.model_validate({"connector": "motherduck", "motherduck": block})


def _config(**block) -> DexConfig:
    block.setdefault("database", DATABASE)
    block.setdefault("schemas", ["shop"])
    return DexConfig.model_validate(
        {
            "connector": "motherduck",
            "motherduck": block,
            "budget": {"ceiling": 10, "session_ceiling": 100},
        }
    )


def test_no_token_refuses_before_anything_connects(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(md_adapter, "_default_connect", lambda *a, **k: calls.append(a))
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    with pytest.raises(Exception) as raised:
        open_adapter(
            config=_config(), repo_root=tmp_path, store=FilesystemStore(tmp_path)
        )
    assert reason_for(raised.value) is Reason.PREREQUISITE
    assert "MOTHERDUCK_TOKEN" in str(raised.value) and "motherduck_token" in str(
        raised.value
    )
    assert calls == []


def test_open_adapter_builds_a_gated_adapter(tmp_path, warehouse, monkeypatch):
    monkeypatch.setenv("motherduck_token", "not-a-real-token")
    recorder = _Recorder(warehouse)
    monkeypatch.setattr(md_adapter, "_default_connect", recorder.connect)
    adapter = open_adapter(
        config=_config(), repo_root=tmp_path, store=FilesystemStore(tmp_path)
    )
    assert adapter.cost_gate is not None
    assert adapter.cost_gate.estimate_quality is not None
    assert adapter.target.schemas == ["shop"]


def test_scope_narrows_by_schema_or_database_dot_schema(
    tmp_path, warehouse, monkeypatch
):
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x")
    monkeypatch.setattr(md_adapter, "_default_connect", _Recorder(warehouse).connect)
    store = FilesystemStore(tmp_path)
    config = _config(schemas=["shop", "other"])
    adapter = open_adapter(
        config=config, repo_root=tmp_path, store=store, scopes=[f"{DATABASE}.shop"]
    )
    assert adapter.target.schemas == ["shop"]
    with pytest.raises(ScopeError, match=r"outside motherduck\.database"):
        open_adapter(
            config=config, repo_root=tmp_path, store=store, scopes=["elsewhere.shop"]
        )
    with pytest.raises(ScopeError, match="outside the committed allowlist"):
        open_adapter(config=config, repo_root=tmp_path, store=store, scopes=["nope"])


def test_path_is_refused_for_motherduck(tmp_path):
    with pytest.raises(Exception, match="--path does not apply"):
        open_adapter(
            config=_config(),
            path="x.duckdb",
            repo_root=tmp_path,
            store=FilesystemStore(tmp_path),
        )


@pytest.mark.parametrize("spelling", ["md:shopdb", "MD:shopdb", "motherduck:shopdb"])
def test_a_motherduck_path_under_duckdb_is_refused(tmp_path, spelling):
    with pytest.raises(Exception, match="names MotherDuck") as raised:
        open_adapter(connector="duckdb", path=spelling, repo_root=tmp_path)
    assert reason_for(raised.value) is Reason.CONFIGURATION
    config = DexConfig.model_validate(
        {"connector": "duckdb", "duckdb": {"path": spelling}}
    )
    with pytest.raises(Exception, match="names MotherDuck"):
        open_adapter(config=config, repo_root=tmp_path)


def test_jwts_are_redacted_anywhere_in_a_message():
    token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl-_x"  # noqa: S105
    assert token not in redact(f"failed with {token} here")
    assert token not in redact(f"md:db?motherduck_token={token}")


def test_dbt_children_get_the_motherduck_token_and_never_the_test_suites(
    monkeypatch,
):
    """dbt builds on MotherDuck (#1816), so its child reads the token the
    profile names with env_var; the suite's own token stays Dex's."""

    from exmergo_dex_core.transform.build import _child_environ

    monkeypatch.setenv("MOTHERDUCK_TOKEN", "a")
    monkeypatch.setenv("DEX_TEST_MOTHERDUCK_TOKEN", "c")
    env = _child_environ()
    assert env["MOTHERDUCK_TOKEN"] == "a"  # noqa: S105
    assert "DEX_TEST_MOTHERDUCK_TOKEN" not in env


def test_a_scope_naming_no_schema_is_refused(tmp_path, warehouse, monkeypatch):
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "x")
    monkeypatch.setattr(md_adapter, "_default_connect", _Recorder(warehouse).connect)
    adapter = open_adapter(
        config=_config(schemas=[]),
        repo_root=tmp_path,
        store=FilesystemStore(tmp_path),
        scopes=["typo"],
    )
    with pytest.raises(ScopeError, match="names no schema"):
        adapter.list_objects()


def _profile_with_token(root: Path, token: str) -> None:
    import yaml

    project = root / "analytics"
    project.mkdir(parents=True)
    (project / "dbt_project.yml").write_text(
        "name: analytics\nversion: '1.0'\nprofile: analytics\n", encoding="utf-8"
    )
    output = {
        "type": "duckdb",
        "path": f"md:{DATABASE}",
        "schema": "dbt_dev",
        "settings": {"motherduck_token": token},
    }
    (project / "profiles.yml").write_text(
        yaml.safe_dump({"analytics": {"target": "dev", "outputs": {"dev": output}}}),
        encoding="utf-8",
    )


def test_a_profile_token_reaches_the_connection_config_only(
    tmp_path, warehouse, monkeypatch
):
    """With no token in the environment, the one a dbt profile carries opens
    the read (#1818): handed to the connection's config, never rendered."""

    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    _profile_with_token(tmp_path, "from-the-profile")
    seen: list[dict] = []

    def connect(target: str, *, config: dict):
        seen.append(dict(config))
        local = {k: v for k, v in config.items() if k != "motherduck_token"}
        return duckdb.connect(str(warehouse), read_only=True, config=local)

    monkeypatch.setattr(md_adapter, "_default_connect", connect)
    adapter = open_adapter(
        config=_config(), repo_root=tmp_path, store=FilesystemStore(tmp_path)
    )
    caps = adapter.capabilities()
    assert seen and seen[0]["motherduck_token"] == "from-the-profile"  # noqa: S105
    assert caps["auth"]["source"] == "dbt_profile"
    assert caps["auth"]["kind"] == "unknown" and caps["auth"]["can_build"] is None
    assert "from-the-profile" not in json.dumps(caps, default=str)


def test_an_environment_token_is_left_to_the_extension(
    tmp_path, warehouse, monkeypatch
):
    monkeypatch.setenv("MOTHERDUCK_TOKEN", "from-the-environment")
    seen: list[dict] = []

    def connect(target: str, *, config: dict):
        seen.append(dict(config))
        return duckdb.connect(str(warehouse), read_only=True, config=config)

    monkeypatch.setattr(md_adapter, "_default_connect", connect)
    adapter = open_adapter(
        config=_config(), repo_root=tmp_path, store=FilesystemStore(tmp_path)
    )
    caps = adapter.capabilities()
    assert "motherduck_token" not in seen[0]
    assert caps["auth"]["source"] == "environment"
    assert caps["auth"]["from"] == "MOTHERDUCK_TOKEN"
