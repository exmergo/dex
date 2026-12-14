"""`dex mirror` (#1793): a Dex-owned local DuckDB copy of a MotherDuck database.

A local DuckDB file attached READ_ONLY stands in for `md:<database>` through the
engine's injectable attach target, so every path here runs with no network and
no token; the token rule itself is exercised with the target left unset.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core.engine import DexEngine  # noqa: E402
from exmergo_dex_core.envelope import Reason, reason_for  # noqa: E402
from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError  # noqa: E402
from exmergo_dex_core.mirror import writer  # noqa: E402
from exmergo_dex_core.mirror.commands import run_mirror  # noqa: E402
from exmergo_dex_core.results import BudgetExhaustedError  # noqa: E402

DATABASE = "shopdb"


def _source(directory: Path, rows: int = 50) -> Path:
    """A local stand-in for the MotherDuck database: two schemas, a view."""

    path = directory / f"{DATABASE}.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA IF NOT EXISTS shop")
    sql = f"CREATE OR REPLACE TABLE shop.customers AS SELECT range AS id, 'c' || range AS name FROM range({rows})"  # noqa: E501, S608
    connection.execute(sql)
    connection.execute(
        "CREATE OR REPLACE TABLE shop.orders AS SELECT range AS order_id, "
        "range % 7 AS customer_id FROM range(20)"
    )
    connection.execute(
        "CREATE OR REPLACE VIEW shop.big_orders AS SELECT * FROM shop.orders"
    )
    connection.execute("CREATE SCHEMA IF NOT EXISTS other")
    connection.execute("CREATE OR REPLACE TABLE other.secret AS SELECT 1 AS x")
    connection.close()
    return path


def _repo(tmp_path: Path, *, connector: str = "motherduck", extra: str = "") -> Path:
    repo = tmp_path / "repo"
    (repo / ".dex").mkdir(parents=True)
    (repo / ".git").mkdir()
    (repo / ".dex" / "config.yml").write_text(
        f"connector: {connector}\n"
        "motherduck:\n"
        f"  database: {DATABASE}\n"
        "  schemas: [shop]\n"
        "budget:\n"
        "  ceiling: 100\n"
        "  session_ceiling: 1000\n" + extra,
        encoding="utf-8",
    )
    return repo


@pytest.fixture
def source(tmp_path: Path) -> Path:
    directory = tmp_path / "source"
    directory.mkdir()
    return _source(directory)


def _engine(repo: Path, **overrides) -> DexEngine:
    overrides.setdefault("confirmed", True)
    return DexEngine.from_repo(repo, **overrides)


def _listing(repo: Path) -> list[str]:
    """The mirror folder's files, less the lock that serializes runs."""

    folder = repo / ".dex" / "mirror"
    return sorted(p.name for p in folder.iterdir() if not p.name.endswith(".lock"))


def _mirror(repo: Path) -> Path:
    return repo / ".dex" / "mirror" / f"{DATABASE}.duckdb"


def test_unconfirmed_it_asks_and_writes_nothing(tmp_path, source):
    repo = _repo(tmp_path)
    with pytest.raises(ConfirmationRequiredError) as raised:
        _engine(repo, confirmed=False).mirror(attach_target=str(source))
    data = raised.value.request.data
    assert data["command"] == "mirror"
    assert set(data["per_table_seconds"]) == {
        f"{DATABASE}.shop.customers",
        f"{DATABASE}.shop.orders",
    }
    assert not _mirror(repo).exists()
    # Only the ignore file Dex writes before any partial copy can exist.
    assert _listing(repo) == [".gitignore"]


def test_confirmed_it_creates_the_mirror_and_reports_it(tmp_path, source):
    repo = _repo(tmp_path)
    result = _engine(repo).mirror(attach_target=str(source))
    data = result.data()
    assert data["mode"] == "created"
    assert data["path"] == f".dex/mirror/{DATABASE}.duckdb"
    assert data["database"] == DATABASE
    assert data["schemas"] == ["shop"]
    assert data["object_count"] == 2 and data["row_count"] == 70
    assert {t["identifier"] for t in data["tables"]} == {
        f"{DATABASE}.shop.customers",
        f"{DATABASE}.shop.orders",
    }
    assert all({"row_count", "bytes", "seconds"} <= set(t) for t in data["tables"])
    assert data["skipped"] == [
        {
            "identifier": f"{DATABASE}.shop.big_orders",
            "reason": data["skipped"][0]["reason"],
        }
    ]
    assert "view" in data["skipped"][0]["reason"]
    assert data["previous_refreshed_at"] is None
    assert data["dropped_dev_relations"] == 0
    assert data["pii_columns"] == []
    assert any("duckdb.path" in step["command"] for step in data["next_steps"])
    assert result.spend and result.spend["settled"]

    # Identifiers line up with the source: the file's stem is the database.
    copy = duckdb.connect(str(_mirror(repo)), read_only=True)
    try:
        assert copy.execute("SELECT current_database()").fetchone()[0] == DATABASE
        assert copy.execute("SELECT count(*) FROM shop.customers").fetchone()[0] == 50
        schemas = {
            r[0]
            for r in copy.execute("SELECT schema_name FROM duckdb_tables()").fetchall()
        }
        assert schemas == {"shop", "_dex_mirror"}, (
            "only the allowlist, plus the manifest"
        )
        manifest = copy.execute(
            "SELECT mirror_id, source_database FROM _dex_mirror.manifest"
        ).fetchone()
    finally:
        copy.close()
    sidecar = json.loads(
        (repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json").read_text()
    )
    assert (
        manifest == (data["mirror_id"], DATABASE)
        and sidecar["mirror_id"] == data["mirror_id"]
    )
    assert (repo / ".dex" / "mirror" / ".gitignore").read_text() == "*\n"
    # No partial file and no write-ahead log is left beside it.
    assert _listing(repo) == [
        ".gitignore",
        f"{DATABASE}.duckdb",
        f"{DATABASE}.mirror.json",
    ]


def test_spend_is_settled_per_table_in_the_ledger(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    rows = [
        json.loads(line)
        for line in (repo / ".dex" / "spend.jsonl").read_text().splitlines()
        if line.strip()
    ]
    settled = [
        r for r in rows if r["entry"] == "settlement" and r["command"] == "mirror"
    ]
    assert {r["job_id"] for r in settled} == {
        f"{DATABASE}.shop.customers",
        f"{DATABASE}.shop.orders",
    }
    # Pulse bills at least one CU-second per query.
    assert all(r["billed_seconds"] >= 1.0 for r in settled)
    assert all(r["connector"] == "motherduck" for r in settled)


def test_a_wall_clock_instance_settles_its_cooldown_and_minimum(tmp_path, source):
    repo = _repo(tmp_path, extra="")
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "  schemas: [shop]\n", "  schemas: [shop]\n  instance: standard\n"
        )
    )
    with pytest.raises(ConfirmationRequiredError) as raised:
        _engine(repo, confirmed=False).mirror(attach_target=str(source))
    lines = raised.value.request.data["per_table_seconds"]
    assert lines["(instance cooldown)"] == 60.0
    assert raised.value.request.data["estimated_seconds"] >= 60.0
    _engine(repo, budget=100).mirror(attach_target=str(source))
    rows = [
        json.loads(line)
        for line in (repo / ".dex" / "spend.jsonl").read_text().splitlines()
    ]
    jobs = {r["job_id"] for r in rows if r["entry"] == "settlement"}
    assert "(instance cooldown)" in jobs
    billed = sum(r["billed_seconds"] for r in rows if r["entry"] == "settlement")
    assert billed >= 60.0


def test_running_again_refreshes_in_place(tmp_path, source):
    repo = _repo(tmp_path)
    first = _engine(repo).mirror(attach_target=str(source)).data()
    _source(source.parent, rows=80)
    second = _engine(repo).mirror(attach_target=str(source)).data()
    assert second["mode"] == "refreshed"
    assert second["mirror_id"] == first["mirror_id"]
    assert second["previous_refreshed_at"] == first["refreshed_at"]
    copy = duckdb.connect(str(_mirror(repo)), read_only=True)
    try:
        assert copy.execute("SELECT count(*) FROM shop.customers").fetchone()[0] == 80
    finally:
        copy.close()


def test_a_refresh_counts_what_dbt_built_in_the_dev_schema(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    built = duckdb.connect(str(_mirror(repo)))
    built.execute("CREATE SCHEMA dbt_dev")
    built.execute("CREATE TABLE dbt_dev.stg_customers AS SELECT 1 AS id")
    built.execute("CREATE SCHEMA dbt_dev_marts")
    built.execute("CREATE VIEW dbt_dev_marts.fct AS SELECT 1 AS id")
    built.execute("CREATE TABLE main.built_in_main AS SELECT 1 AS id")
    built.execute("CHECKPOINT")
    built.close()
    result = _engine(repo).mirror(attach_target=str(source))
    assert result.data()["dropped_dev_relations"] == 3
    assert any("transform build" in w for w in result.warnings)


def test_a_foreign_file_is_refused_even_confirmed(tmp_path, source):
    repo = _repo(tmp_path)
    target = _mirror(repo)
    target.parent.mkdir(parents=True)
    foreign = duckdb.connect(str(target))
    foreign.execute("CREATE TABLE mine AS SELECT 42 AS answer")
    foreign.close()
    before = target.read_bytes()
    with pytest.raises(writer.MirrorGuardError) as raised:
        _engine(repo).mirror(attach_target=str(source))
    assert reason_for(raised.value) is Reason.GUARD
    assert target.read_bytes() == before


def test_a_non_duckdb_file_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    target = _mirror(repo)
    target.parent.mkdir(parents=True)
    target.write_text("not a database")
    with pytest.raises(writer.MirrorGuardError):
        _engine(repo).mirror(attach_target=str(source))
    assert target.read_text() == "not a database"


def test_a_forged_sidecar_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    sidecar = repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json"
    sidecar.write_text(json.dumps({"mirror_id": "someone-else"}))
    before = _mirror(repo).read_bytes()
    with pytest.raises(writer.MirrorGuardError):
        _engine(repo).mirror(attach_target=str(source))
    assert _mirror(repo).read_bytes() == before


def test_a_missing_sidecar_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    (repo / ".dex" / "mirror" / f"{DATABASE}.mirror.json").unlink()
    with pytest.raises(writer.MirrorGuardError):
        _engine(repo).mirror(attach_target=str(source))


def test_a_file_another_process_holds_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    import subprocess
    import sys

    holder = subprocess.Popen(  # noqa: S603
        [
            sys.executable,
            "-c",
            "import duckdb, sys, time; c = duckdb.connect(sys.argv[1]); "
            "print('held', flush=True); time.sleep(30)",
            str(_mirror(repo)),
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "held"
        with pytest.raises(writer.MirrorGuardError) as raised:
            _engine(repo).mirror(attach_target=str(source))
        assert "held open" in str(raised.value)
    finally:
        holder.kill()
        holder.wait()


def test_a_path_outside_the_repository_is_refused(tmp_path, source):
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    repo = _repo(tmp_path, extra="")
    (repo / "link").symlink_to(outside, target_is_directory=True)
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "  schemas: [shop]\n",
            f"  schemas: [shop]\n  mirror: {{path: link/{DATABASE}.duckdb}}\n",
        )
    )
    with pytest.raises(writer.MirrorRequestError) as raised:
        _engine(repo).mirror(attach_target=str(source))
    assert "outside the repository" in str(raised.value)
    assert not (outside / f"{DATABASE}.duckdb").exists()


def test_running_out_of_budget_interrupts_and_cleans_up(tmp_path, source, monkeypatch):
    repo = _repo(tmp_path)

    def slow_copy(connection, statement, cap_seconds):
        error = writer.MirrorInterruptedError("interrupted")
        error.seconds = cap_seconds or 0.0
        raise error

    monkeypatch.setattr(writer, "copy_table", slow_copy)
    with pytest.raises(BudgetExhaustedError) as raised:
        _engine(repo, budget=5).mirror(attach_target=str(source))
    assert raised.value.spend is not None
    assert not _mirror(repo).exists()
    assert _listing(repo) == [".gitignore"], "the partial file and .wal are deleted"


def test_the_watchdog_interrupts_a_running_copy(tmp_path):
    """The real watchdog, on a statement that outlives a tiny cap."""

    connection = duckdb.connect(str(tmp_path / "w.duckdb"))
    try:
        with pytest.raises(writer.MirrorInterruptedError):
            writer.copy_table(
                connection,
                "CREATE TABLE t AS SELECT count(*) FROM range(10000000000)",
                0.2,
            )
        # The connection stays usable after the interrupt.
        assert connection.execute("SELECT 1").fetchone() == (1,)
    finally:
        connection.close()


def test_a_write_through_the_attached_source_is_refused(tmp_path, source):
    connection = writer.open_partial(
        tmp_path / "p.duckdb", memory_limit="1GB", threads=1
    )
    try:
        writer.attach_source(connection, str(source))
        with pytest.raises(duckdb.Error, match="read-only"):
            connection.execute("CREATE TABLE dex_source.shop.hacked AS SELECT 1")
    finally:
        connection.close()


def test_no_token_is_refused_before_anything_opens(tmp_path, monkeypatch):
    repo = _repo(tmp_path)
    opened = []
    monkeypatch.setattr(writer, "open_partial", lambda *a, **k: opened.append(a))
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    engine = _engine(repo)
    with pytest.raises(Exception) as raised:
        run_mirror(engine, environ={})
    assert reason_for(raised.value) is Reason.PREREQUISITE
    assert "MOTHERDUCK_TOKEN" in str(raised.value)
    assert opened == []
    assert not (repo / ".dex" / "mirror").exists()


def test_another_connector_is_refused(tmp_path, source):
    repo = _repo(tmp_path, connector="snowflake")
    with pytest.raises(writer.MirrorRequestError) as raised:
        _engine(repo).mirror(attach_target=str(source))
    assert reason_for(raised.value) is Reason.REQUEST


def test_a_duckdb_config_pointing_at_the_mirror_refreshes_it(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace("connector: motherduck", "connector: duckdb")
        + f"duckdb:\n  path: .dex/mirror/{DATABASE}.duckdb\n"
    )
    assert _engine(repo).mirror(attach_target=str(source)).data()["mode"] == "refreshed"


def test_a_duckdb_config_pointing_elsewhere_is_refused(tmp_path, source):
    repo = _repo(tmp_path, connector="duckdb", extra="duckdb:\n  path: other.duckdb\n")
    with pytest.raises(writer.MirrorRequestError):
        _engine(repo).mirror(attach_target=str(source))


def test_scope_narrows_and_never_widens(tmp_path, source):
    repo = _repo(tmp_path)
    data = (
        _engine(repo, scopes=[f"{DATABASE}.shop"])
        .mirror(attach_target=str(source))
        .data()
    )
    assert data["schemas"] == ["shop"]
    from exmergo_dex_core.connect import ScopeError

    with pytest.raises(ScopeError):
        _engine(repo, scopes=["other"]).mirror(attach_target=str(source))
    with pytest.raises(ScopeError):
        _engine(repo, scopes=["elsewhere.shop"]).mirror(attach_target=str(source))


def test_pii_flags_in_the_map_are_named_with_a_warning(tmp_path, source):
    from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache, PIIFlag

    repo = _repo(tmp_path)
    engine = _engine(repo)
    engine.store.save_cache(
        DexCache(
            datasets=[
                Dataset(
                    identifier=f"{DATABASE}.shop.customers",
                    columns=[
                        ColumnProfile(
                            name="name",
                            data_type="VARCHAR",
                            pii=PIIFlag(category="name", confidence=0.9),
                        )
                    ],
                )
            ]
        )
    )
    result = engine.mirror(attach_target=str(source))
    assert result.data()["pii_columns"] == [
        {"column": f"{DATABASE}.shop.customers.name", "category": "name"}
    ]
    assert any("personal data" in w for w in result.warnings)


def test_values_free_mode_refuses(tmp_path, source):
    repo = _repo(tmp_path)
    with pytest.raises(Exception) as raised:
        _engine(repo, result_mode="values_free").mirror(attach_target=str(source))
    assert "values-free" in str(raised.value)
    assert not (repo / ".dex" / "mirror").exists()


def test_the_cli_refuses_without_a_token_and_opens_no_browser(
    tmp_path, monkeypatch, capsys
):
    from exmergo_dex_core.cli import main

    repo = _repo(tmp_path)
    monkeypatch.delenv("MOTHERDUCK_TOKEN", raising=False)
    monkeypatch.delenv("motherduck_token", raising=False)
    monkeypatch.chdir(repo)
    main(["mirror", "--confirm"])
    out = json.loads(capsys.readouterr().out)
    assert out["status"] == "error" and out["reason"] == "prerequisite"
    assert not _mirror(repo).exists()
    assert os.environ.get("MOTHERDUCK_TOKEN") is None


def test_the_duckdb_adapter_hides_the_manifest(tmp_path, source):
    from exmergo_dex_core.adapters import get_adapter

    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    adapter = get_adapter("duckdb", path=str(_mirror(repo)))
    try:
        schemas = {o.schema for o in adapter.list_objects()}
    finally:
        adapter.close()
    assert schemas == {"shop"}


def test_two_refreshes_in_one_process_each_copy_afresh(tmp_path, source):
    """DuckDB caches an open database by path within a process; a partial file
    path reused by a second refresh would hand back the first copy."""

    repo = _repo(tmp_path)
    engine = _engine(repo)
    engine.mirror(attach_target=str(source))
    _source(source.parent, rows=90)
    assert engine.mirror(attach_target=str(source)).data()["row_count"] == 110
    assert engine.mirror(attach_target=str(source)).data()["mode"] == "refreshed"


def test_an_explicit_scope_naming_no_schema_replaces_nothing(tmp_path, source):
    repo = _repo(tmp_path)
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace("  schemas: [shop]\n", "  schemas: []\n")
    )
    _engine(repo).mirror(attach_target=str(source))
    before = _mirror(repo).read_bytes()
    with pytest.raises(writer.MirrorRequestError, match="names no schema"):
        _engine(repo, scopes=["typo"]).mirror(attach_target=str(source))
    assert _mirror(repo).read_bytes() == before


def test_a_source_schema_named_like_the_alias_copies(tmp_path):
    directory = tmp_path / "source"
    directory.mkdir()
    path = directory / f"{DATABASE}.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA dex_source")
    connection.execute("CREATE TABLE dex_source.t AS SELECT 1 AS x")
    connection.close()
    repo = _repo(tmp_path)
    config = repo / ".dex" / "config.yml"
    config.write_text(config.read_text().replace("[shop]", "[dex_source]"))
    data = _engine(repo).mirror(attach_target=str(path)).data()
    assert data["row_count"] == 1


def test_a_sidecar_symlink_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    outside = tmp_path / "victim.json"
    outside.write_text("keep")
    folder = repo / ".dex" / "mirror"
    folder.mkdir(parents=True)
    (folder / f"{DATABASE}.mirror.json").symlink_to(outside)
    with pytest.raises(writer.MirrorGuardError, match="symlink"):
        _engine(repo).mirror(attach_target=str(source))
    assert outside.read_text() == "keep"


def test_a_failed_sidecar_write_leaves_a_retry_that_works(
    tmp_path, source, monkeypatch
):
    from exmergo_dex_core.mirror import commands

    repo = _repo(tmp_path)

    def broken(destination, record, staged=None):
        raise OSError("disk full")

    monkeypatch.setattr(commands, "_write_sidecar", broken)
    with pytest.raises(OSError):
        _engine(repo).mirror(attach_target=str(source))
    assert not _mirror(repo).exists(), "no database is published without its record"
    monkeypatch.undo()
    assert _engine(repo).mirror(attach_target=str(source)).data()["mode"] == "created"


def test_a_relation_added_inside_a_copied_schema_is_counted(tmp_path, source):
    repo = _repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    built = duckdb.connect(str(_mirror(repo)))
    built.execute("CREATE TABLE shop.extra AS SELECT 1 AS id")
    built.execute("CHECKPOINT")
    built.close()
    assert (
        _engine(repo).mirror(attach_target=str(source)).data()["dropped_dev_relations"]
        == 1
    )


def test_headroom_never_starves_a_later_table(tmp_path, source, monkeypatch):
    """Each copy's headroom is bounded so every remaining line still fits."""

    repo = _repo(tmp_path)
    estimate = _engine(repo, confirmed=False)
    with pytest.raises(ConfirmationRequiredError) as raised:
        estimate.mirror(attach_target=str(source))
    total = raised.value.request.data["estimated_seconds"]
    result = _engine(repo, budget=total + 0.5).mirror(attach_target=str(source))
    assert result.data()["object_count"] == 2


def test_a_wall_clock_tail_is_settled_when_a_copy_is_interrupted(
    tmp_path, source, monkeypatch
):
    repo = _repo(tmp_path)
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "  schemas: [shop]\n", "  schemas: [shop]\n  instance: standard\n"
        )
    )

    def slow_copy(connection, statement, cap_seconds):
        error = writer.MirrorInterruptedError("interrupted")
        error.seconds = 1.0
        raise error

    monkeypatch.setattr(writer, "copy_table", slow_copy)
    with pytest.raises(BudgetExhaustedError):
        _engine(repo, budget=100).mirror(attach_target=str(source))
    rows = [
        json.loads(x) for x in (repo / ".dex" / "spend.jsonl").read_text().splitlines()
    ]
    jobs = [r["job_id"] for r in rows if r["entry"] == "settlement"]
    assert jobs.count("(instance cooldown)") == 1


def test_a_concurrent_mirror_run_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    folder = repo / ".dex" / "mirror"
    folder.mkdir(parents=True)
    with writer.exclusive(folder / f"{DATABASE}.duckdb"):
        import subprocess
        import sys

        code = (
            "import sys; from pathlib import Path; "
            "from exmergo_dex_core.mirror import writer\n"
            "try:\n"
            "    with writer.exclusive(Path(sys.argv[1])): print('got')\n"
            "except writer.MirrorGuardError: print('refused')"
        )
        out = subprocess.run(  # noqa: S603
            [sys.executable, "-c", code, str(folder / f"{DATABASE}.duckdb")],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    assert out == "refused"


def test_a_custom_path_git_does_not_ignore_is_refused(tmp_path, source):
    import shutil
    import subprocess

    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    repo = _repo(tmp_path)
    (repo / ".git").rmdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)  # noqa: S603, S607
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "  schemas: [shop]\n",
            f"  schemas: [shop]\n  mirror: {{path: data/{DATABASE}.duckdb}}\n",
        )
    )
    with pytest.raises(writer.MirrorRequestError, match="not ignored by git"):
        _engine(repo).mirror(attach_target=str(source))
    assert not (repo / "data" / f"{DATABASE}.duckdb").exists()
    (repo / ".gitignore").write_text(
        f"data/{DATABASE}.duckdb*\ndata/.{DATABASE}.*\ndata/{DATABASE}.mirror.json\n"
    )
    assert _engine(repo).mirror(attach_target=str(source)).data()["mode"] == "created"


def _git_repo(tmp_path: Path, **kwargs) -> Path:
    import shutil
    import subprocess

    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    repo = _repo(tmp_path, **kwargs)
    (repo / ".git").rmdir()
    subprocess.run(["git", "init", "-q", str(repo)], check=True)  # noqa: S603, S607
    return repo


def test_a_default_folder_whose_own_gitignore_does_not_cover_it_is_refused(
    tmp_path, source
):
    repo = _git_repo(tmp_path)
    folder = repo / ".dex" / "mirror"
    folder.mkdir(parents=True)
    (folder / ".gitignore").write_text("other.duckdb\n")
    with pytest.raises(writer.MirrorRequestError, match="not ignored by git"):
        _engine(repo).mirror(attach_target=str(source))
    assert (folder / ".gitignore").read_text() == "other.duckdb\n"


def test_a_tracked_mirror_is_refused_even_when_ignored(tmp_path, source):
    import subprocess

    repo = _git_repo(tmp_path)
    _engine(repo).mirror(attach_target=str(source))
    tracked = ["git", "-C", str(repo), "add", "-f", f".dex/mirror/{DATABASE}.duckdb"]
    subprocess.run(tracked, check=True)  # noqa: S603
    with pytest.raises(writer.MirrorRequestError, match="tracked by git"):
        _engine(repo).mirror(attach_target=str(source))


def test_a_nested_project_is_checked_against_the_enclosing_worktree(tmp_path, source):
    import shutil
    import subprocess

    if shutil.which("git") is None:
        pytest.skip("git is not installed")
    outer = tmp_path / "outer"
    outer.mkdir()
    subprocess.run(["git", "init", "-q", str(outer)], check=True)  # noqa: S603, S607
    repo = _repo(outer)
    (repo / ".git").rmdir()
    config = repo / ".dex" / "config.yml"
    config.write_text(
        config.read_text().replace(
            "  schemas: [shop]\n",
            f"  schemas: [shop]\n  mirror: {{path: data/{DATABASE}.duckdb}}\n",
        )
    )
    with pytest.raises(writer.MirrorRequestError, match="not ignored by git"):
        _engine(repo).mirror(attach_target=str(source))


def test_scope_matches_schemas_whatever_their_case(tmp_path, source):
    repo = _repo(tmp_path)
    data = _engine(repo, scopes=["SHOP"]).mirror(attach_target=str(source)).data()
    assert data["object_count"] == 2


def test_an_empty_schema_in_scope_is_not_a_typo(tmp_path, source):
    connection = duckdb.connect(str(source))
    connection.execute("CREATE SCHEMA empty")
    connection.close()
    repo = _repo(tmp_path)
    config = repo / ".dex" / "config.yml"
    config.write_text(config.read_text().replace("[shop]", "[shop, empty]"))
    result = _engine(repo, scopes=["empty"]).mirror(attach_target=str(source))
    assert result.data()["object_count"] == 0
    assert any("hold no table" in note for note in result.notes)


def test_a_lock_symlink_is_refused(tmp_path, source):
    repo = _repo(tmp_path)
    folder = repo / ".dex" / "mirror"
    folder.mkdir(parents=True)
    outside = tmp_path / "planted.lock"
    (folder / f".{DATABASE}.lock").symlink_to(outside)
    with pytest.raises(writer.MirrorGuardError, match="symlink"):
        _engine(repo).mirror(attach_target=str(source))
    assert not outside.exists()


def test_a_failure_after_a_copy_reports_its_spend(tmp_path, source, monkeypatch):
    repo = _repo(tmp_path)
    real = writer.copy_table
    calls = []

    def second_fails(connection, statement, cap_seconds):
        calls.append(statement)
        if len(calls) == 2:
            raise RuntimeError("network")
        return real(connection, statement, cap_seconds)

    monkeypatch.setattr(writer, "copy_table", second_fails)
    engine = _engine(repo)
    with pytest.raises(writer.MirrorRequestError):
        engine.mirror(attach_target=str(source))
    spend = engine.settled_spend()
    assert spend is not None and spend["seconds_billed"] >= 1.0


def test_a_values_free_refusal_on_a_reused_engine_reports_no_earlier_spend(
    tmp_path, source
):
    repo = _repo(tmp_path)
    engine = _engine(repo, result_mode="values_free")

    class _Gate:
        from exmergo_dex_core.envelope import Paradigm

        paradigm = Paradigm.COMPUTE_TIME
        settled = False

        def settle(self):
            self.settled = True

        def spend_summary(self):
            return {
                "seconds_billed": 7.0,
                "settled": True,
                "unknown_settlement": False,
            }

    class _HeldAdapter:
        """What an earlier billed command leaves on the engine."""

        cost_gate = _Gate()
        closed = False

        def close(self):
            self.closed = True

    held = _HeldAdapter()
    engine._adapter_instance = held
    # Read through the held adapter's gate first, then through the engine's
    # own record: both are visible before the refusal.
    assert engine.settled_spend()["seconds_billed"] == 7.0
    engine._last_spend = {"seconds_billed": 9.0, "settled": True}
    assert engine.settled_spend()["seconds_billed"] == 9.0
    held.cost_gate.settled = False
    with pytest.raises(Exception, match="values-free"):
        engine.mirror(attach_target=str(source))
    assert held.cost_gate.settled and held.closed
    assert engine._adapter_instance is None
    assert engine.settled_spend() is None


def test_a_failing_cleanup_still_settles_and_keeps_the_error(
    tmp_path, source, monkeypatch
):
    repo = _repo(tmp_path)
    real = writer.copy_table
    calls = []

    def second_fails(connection, statement, cap_seconds):
        calls.append(statement)
        if len(calls) == 2:
            raise RuntimeError("network")
        return real(connection, statement, cap_seconds)

    real_discard = writer.discard

    def stuck(path):
        # The cleanup after the failure, not the one before the partial opens.
        if calls:
            raise PermissionError("in use")
        real_discard(path)

    monkeypatch.setattr(writer, "copy_table", second_fails)
    monkeypatch.setattr(writer, "discard", stuck)
    engine = _engine(repo)
    with pytest.raises(writer.MirrorRequestError, match="failed"):
        engine.mirror(attach_target=str(source))
    spend = engine.settled_spend()
    assert spend is not None and spend["settled"]


def test_the_staged_sidecar_checked_is_the_one_written(tmp_path, source, monkeypatch):
    from exmergo_dex_core.mirror import commands

    repo = _repo(tmp_path)
    checked: list[Path] = []
    written: list[Path] = []
    real_check = commands._require_ignored
    real_write = commands._write_sidecar

    def check(root, destination, rel, partial, staged):
        checked.append(staged)
        return real_check(root, destination, rel, partial, staged)

    def write(destination, record, staged=None):
        written.append(staged)
        return real_write(destination, record, staged)

    monkeypatch.setattr(commands, "_require_ignored", check)
    monkeypatch.setattr(commands, "_write_sidecar", write)
    _engine(repo).mirror(attach_target=str(source))
    assert written and checked == written[:1]
