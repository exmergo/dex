"""Live MotherDuck reads (#822): a profile and a query priced, confirmed, run
within the budget and settled in the ledger, and a write refused.

Skipped without ``DEX_TEST_MOTHERDUCK_TOKEN`` (a read-scaling token is the
identity to use). ``DEX_TEST_MOTHERDUCK_DATABASE`` names a small database the
token can read, and ``DEX_TEST_MOTHERDUCK_SCHEMA`` (default ``main``) a schema
holding at least one table. The token is copied into ``MOTHERDUCK_TOKEN`` for
the run only. A run bills a few compute-seconds on a pulse instance.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from exmergo_dex_core.cli import main

pytestmark = [pytest.mark.integration, pytest.mark.motherduck]


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    token = os.environ["DEX_TEST_MOTHERDUCK_TOKEN"]
    monkeypatch.setenv("MOTHERDUCK_TOKEN", token)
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
        "budget:\n  ceiling: 60\n  session_ceiling: 600\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(root)
    return root


def _cli(capsys, *argv: str) -> dict:
    capsys.readouterr()
    main(list(argv))
    out = capsys.readouterr().out
    assert os.environ["DEX_TEST_MOTHERDUCK_TOKEN"] not in out
    return json.loads(out)


def _first_table(capsys) -> str:
    inventory = _cli(capsys, "explore", "inventory")
    assert inventory["status"] == "ok", inventory["errors"]
    tables = [
        entry["identifier"]
        for entry in inventory["data"]["objects"]
        if entry["object_type"] == "table"
    ]
    assert tables, "the test schema holds no table"
    return tables[0]


def _settled(repo: Path) -> list[dict]:
    ledger = repo / ".dex" / "spend.jsonl"
    if not ledger.exists():
        return []
    rows = [json.loads(line) for line in ledger.read_text().splitlines() if line]
    return [row for row in rows if row["entry"] == "settlement"]


def test_a_profile_asks_then_runs_inside_the_budget(repo: Path, capsys):
    caps = _cli(capsys, "connect", "test")
    assert caps["data"]["session_read_only"] is True
    assert caps["data"]["live_reads"] == "priced"

    table = _first_table(capsys)
    ask = _cli(capsys, "explore", "profile", table)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["paradigm"] == "compute_time"
    assert ask["data"]["estimated_seconds"] >= 1.0
    assert _settled(repo) == []

    done = _cli(capsys, "explore", "profile", table, "--confirm")
    assert done["status"] == "ok", done["errors"]
    assert done["data"]["spend"]["seconds_billed"] >= 1.0
    settled = _settled(repo)
    assert settled and all(row["connector"] == "motherduck" for row in settled)
    assert all("statement_sha256" in row for row in settled if not row.get("job_id"))


def test_a_query_is_priced_and_a_write_is_refused(repo: Path, capsys):
    table = _first_table(capsys)
    assert _cli(capsys, "explore", "profile", table, "--confirm")["status"] == "ok"
    sql = f"SELECT count(*) AS n FROM {table}"  # noqa: S608
    assert _cli(capsys, "explore", "query", sql)["status"] == "needs_confirmation"
    done = _cli(capsys, "explore", "query", sql, "--confirm")
    assert done["status"] == "ok", done["errors"]
    assert done["data"]["cells"][0][0] >= 0

    before = len(_settled(repo))
    refused = _cli(
        capsys, "explore", "query", "CREATE TABLE dex_probe AS SELECT 1", "--confirm"
    )
    assert refused["status"] == "error"
    assert len(_settled(repo)) == before


def test_the_shape_of_a_text_column_is_priced_and_settled(repo: Path, capsys):
    """The walk is DuckDB's own, which the unit suite runs on every shared case. What
    only a live read shows is that this connector prices it and books it."""

    text = next(
        (
            (entry["identifier"], column["name"])
            for entry in _cli(
                capsys,
                "explore",
                "profile",
                _first_table(capsys),
                "--columns",
                "all",
                "--confirm",
                "--budget",
                "60",
            )["data"]["profiles"]
            for column in entry["columns"]
            if column["data_type"] == "VARCHAR"
        ),
        None,
    )
    if text is None:
        pytest.skip("the test table has no text column")
    relation, column = text
    settled = len(_settled(repo))
    args = ("explore", "shape", relation, "--column", column)
    assert _cli(capsys, *args)["status"] == "needs_confirmation"
    assert len(_settled(repo)) == settled
    ran = _cli(capsys, *args, "--confirm", "--budget", "60")
    assert ran["status"] == "ok", ran["errors"]
    scan = ran["data"]["scan"]
    assert (scan["mode"], scan["sample_percent"]) == ("full", None)
    assert scan["reads"] >= 1
    assert len(_settled(repo)) > settled
