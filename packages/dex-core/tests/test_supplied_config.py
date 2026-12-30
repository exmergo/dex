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
