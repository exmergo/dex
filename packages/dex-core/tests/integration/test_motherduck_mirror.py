"""Live MotherDuck (#822, #1793): connect with a read-scaling token, read the
catalog, then mirror a small database, refresh it, and hold the copy's row
counts to the source's.

Skipped without ``DEX_TEST_MOTHERDUCK_TOKEN``. ``DEX_TEST_MOTHERDUCK_DATABASE``
names a small database the token can read, and ``DEX_TEST_MOTHERDUCK_SCHEMA``
(default ``main``) the schema to mirror. The token is copied into
``MOTHERDUCK_TOKEN`` for the run only.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from exmergo_dex_core.engine import DexEngine

pytestmark = [pytest.mark.integration, pytest.mark.motherduck]


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("MOTHERDUCK_TOKEN", os.environ["DEX_TEST_MOTHERDUCK_TOKEN"])
    database = os.environ.get("DEX_TEST_MOTHERDUCK_DATABASE") or "dex_ci"
    # Set but empty (an unset CI variable) means the default too: an empty
    # allowlist would read every schema.
    schema = os.environ.get("DEX_TEST_MOTHERDUCK_SCHEMA") or "main"
    root = tmp_path / "repo"
    (root / ".dex").mkdir(parents=True)
    (root / ".git").mkdir()
    (root / ".dex" / "config.yml").write_text(
        "connector: motherduck\n"
        f"motherduck:\n  database: {database}\n  schemas: [{schema}]\n"
        "  instance: pulse\n"
        "budget:\n  ceiling: 600\n  session_ceiling: 3600\n",
        encoding="utf-8",
    )
    return root


def test_connect_reads_the_catalog_read_only(repo: Path):
    engine = DexEngine.from_repo(repo)
    caps = engine.connect_test().capabilities
    assert caps["read_only"] is True and caps["session_read_only"] is True
    assert caps["paradigm"] == "compute_time"
    inventory = engine.inventory().data()
    assert inventory["object_count"] >= 1


def test_mirror_then_refresh_matches_the_source(repo: Path):
    import duckdb

    first = DexEngine.from_repo(repo, confirmed=True).mirror().data()
    assert first["mode"] == "created" and first["object_count"] >= 1
    second = DexEngine.from_repo(repo, confirmed=True).mirror().data()
    assert second["mode"] == "refreshed"
    assert second["mirror_id"] == first["mirror_id"]

    copy = duckdb.connect(str(repo / second["path"]), read_only=True)
    try:
        assert (
            copy.execute("SELECT current_database()").fetchone()[0]
            == second["database"]
        )
        for table in second["tables"]:
            _, schema, name = table["identifier"].split(".")
            sql = f'SELECT count(*) FROM "{schema}"."{name}"'  # noqa: S608
            (count,) = copy.execute(sql).fetchone()
            assert count == table["row_count"]
    finally:
        copy.close()
