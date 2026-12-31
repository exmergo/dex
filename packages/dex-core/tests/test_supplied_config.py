"""A project opened under a configuration the caller supplies (#2143).

A host comparing two revisions of one project, such as a base and a head
checkout, reads both under one configuration. ``from_repo(repo_root, config=...)``
reads nothing of the configuration from ``repo_root``, and ``config_root=``
pins what a relative path in that configuration resolves against. The CLI's
``--config-root`` does the same.
"""

from __future__ import annotations

import io
import json
from contextlib import redirect_stdout
from pathlib import Path

import pytest

from exmergo_dex_core.cli import main
from exmergo_dex_core.config import load_config
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.errors import DexError

duckdb = pytest.importorskip("duckdb")

COUNT = "select count(*) as n from main.orders"


def _checkout(root: Path, rows: int) -> Path:
    """A checkout with its own warehouse file and a config naming it relatively."""

    (root / ".dex").mkdir(parents=True)
    (root / ".dex" / "config.yml").write_text(
        "connector: duckdb\nduckdb:\n  path: shop.duckdb\n", encoding="utf-8"
    )
    con = duckdb.connect(str(root / "shop.duckdb"))
    con.execute(f"create table orders as select * from range({rows}) r(id)")  # noqa: S608
    con.close()
    return root


@pytest.fixture
def checkouts(tmp_path: Path) -> tuple[Path, Path]:
    return _checkout(tmp_path / "base", 1), _checkout(tmp_path / "head", 2)


def _count(engine: DexEngine) -> int:
    return engine.query(COUNT).data()["cells"][0][0]


def _cli(*argv: str) -> tuple[int, dict]:
    out = io.StringIO()
    with redirect_stdout(out):
        rc = main(list(argv))
    return rc, json.loads(out.getvalue())


def test_a_supplied_config_names_the_warehouse_when_its_base_is_pinned(checkouts):
    base, head = checkouts
    config = load_config(base)
    expected = (base / "shop.duckdb").resolve()
    with DexEngine.from_repo(head, config=config, config_root=base) as engine:
        # Before any connection, provenance resolves the configured path itself.
        assert Path(engine.connection_provenance().target["path"]) == expected
        assert _count(engine) == 1
        assert Path(engine.connection_provenance().target["path"]) == expected
        assert engine.config is config


def test_one_config_on_two_checkouts_reads_one_file_with_its_base_pinned(checkouts):
    base, head = checkouts
    config = load_config(base)
    for checkout in (base, head):
        with DexEngine.from_repo(checkout, config=config, config_root=base) as engine:
            assert _count(engine) == 1, checkout


def test_without_a_pinned_base_a_relative_path_resolves_against_the_repo_root(
    checkouts,
):
    """The documented default, unchanged: the tree being read."""

    base, head = checkouts
    with DexEngine.from_repo(head, config=load_config(base)) as engine:
        assert _count(engine) == 2


def test_the_trees_own_config_is_not_read_when_one_is_supplied(checkouts):
    base, head = checkouts
    (head / ".dex" / "config.yml").write_text(
        "connector: [unclosed\n", encoding="utf-8"
    )
    with pytest.raises(DexError):
        DexEngine.from_repo(head)  # control: the tree's file is what stops it
    with DexEngine.from_repo(
        head, config=load_config(base), config_root=base
    ) as engine:
        assert _count(engine) == 1


def test_the_cli_config_root_matches_the_python_argument(checkouts):
    base, head = checkouts
    (head / ".dex" / "config.yml").write_text(
        "connector: [unclosed\n", encoding="utf-8"
    )
    rc, envelope = _cli(
        "explore", "query", "--repo-root", str(head), "--config-root", str(base), COUNT
    )
    assert rc == 0, envelope
    assert envelope["data"]["cells"] == [[1]]
    assert (
        Path(envelope["connection"]["target"]["path"])
        == (base / "shop.duckdb").resolve()
    )


def test_the_cli_refuses_a_config_root_without_a_config(checkouts, tmp_path):
    _, head = checkouts
    empty = tmp_path / "empty"
    empty.mkdir()
    rc, envelope = _cli(
        "explore", "query", "--repo-root", str(head), "--config-root", str(empty), COUNT
    )
    assert rc != 0
    assert envelope["status"] == "error"
    assert ".dex/config.yml" in json.dumps(envelope)


def test_an_empty_config_root_is_refused_not_ignored(checkouts):
    base, head = checkouts
    with pytest.raises(DexError, match="config_root must name a directory"):
        DexEngine.from_repo(head, config=load_config(base), config_root="")
    rc, envelope = _cli(
        "explore", "query", "--repo-root", str(head), "--config-root", "", COUNT
    )
    assert rc != 0 and envelope["status"] == "error"
    assert "--config-root needs a directory" in json.dumps(envelope)


@pytest.mark.parametrize(
    "argv",
    [
        ["config", "get"],
        ["config", "set", "budget.ceiling", "77", "--confirm"],
    ],
    ids=["config-get", "config-set"],
)
def test_the_config_verbs_refuse_a_config_root(checkouts, argv):
    """They read and write the project's own file, so the flag would do nothing."""

    base, head = checkouts
    before = (head / ".dex" / "config.yml").read_text(encoding="utf-8")
    rc, envelope = _cli(*argv, "--repo-root", str(head), "--config-root", str(base))
    assert rc != 0 and envelope["status"] == "error"
    assert "--config-root" in json.dumps(envelope)
    assert (head / ".dex" / "config.yml").read_text(encoding="utf-8") == before


@pytest.mark.parametrize(
    "argv",
    [
        ["init"],
        ["demo"],
        ["transform", "init", "shop", "--connector", "duckdb"],
        ["explore", "query", "--session-ceiling", "5", COUNT],
        ["explore", "query", "--no-session-ceiling", COUNT],
    ],
    ids=["init", "demo", "transform-init", "session-ceiling", "no-session-ceiling"],
)
def test_commands_that_write_the_projects_config_refuse_a_config_root(checkouts, argv):
    base, head = checkouts
    before = (head / ".dex" / "config.yml").read_text(encoding="utf-8")
    listing = sorted(p.relative_to(head) for p in head.rglob("*"))
    rc, envelope = _cli(*argv, "--repo-root", str(head), "--config-root", str(base))
    assert rc != 0 and envelope["status"] == "error"
    assert "--config-root" in json.dumps(envelope)
    assert (head / ".dex" / "config.yml").read_text(encoding="utf-8") == before
    assert sorted(p.relative_to(head) for p in head.rglob("*")) == listing


def test_the_mirror_stays_the_projects_file_under_a_config_root(tmp_path):
    """The mirror is written under the project, so its path is installed absolute
    and a pinned config_root cannot send it to the other checkout."""

    from exmergo_dex_core import connect
    from exmergo_dex_core.config import DexConfig

    config = DexConfig(connector="motherduck", motherduck={"database": "shop"})
    head = tmp_path / "head"
    view = connect.mirror_view(config, head)
    assert Path(view.duckdb.path) == connect.mirror_path(config, head)
    assert Path(view.duckdb.path).is_absolute()


def test_a_relative_repo_root_opens_the_mirror_it_names(tmp_path, monkeypatch):
    """A relative root is resolved once: the adapter must not join it onto the
    installed path a second time and miss the file."""

    from exmergo_dex_core import connect
    from exmergo_dex_core.config import DexConfig

    config = DexConfig(connector="motherduck", motherduck={"database": "shop"})
    monkeypatch.chdir(tmp_path)
    mirror = connect.mirror_path(config, "head")
    mirror.parent.mkdir(parents=True)
    con = duckdb.connect(str(mirror))
    con.execute("create table orders as select * from range(3) r(id)")
    con.close()

    view = connect.mirror_view(config, "head")
    assert Path(view.duckdb.path) == (tmp_path / mirror).resolve()
    adapter = connect.open_adapter(config=view, repo_root="head")
    try:
        assert [o.name for o in adapter.list_objects()] == ["orders"]
    finally:
        adapter.close()
