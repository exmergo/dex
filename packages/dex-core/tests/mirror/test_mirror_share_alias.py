"""`dex mirror` with a share attached to the MotherDuck workspace under an
alias (#1854): a fake workspace stands in for the extension's, so the
`md:<alias>` attach fails and only the workspace attach resolves the share.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

duckdb = pytest.importorskip("duckdb")

from exmergo_dex_core.mirror import writer  # noqa: E402
from exmergo_dex_core.mirror.commands import _attach_source  # noqa: E402
from exmergo_dex_core.mirror.plan import copy_statement, inventory  # noqa: E402

ALIAS = "share_alias"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _workspace(directory: Path) -> Path:
    """A fake workspace: one schema, one table."""

    path = directory / "workspace.duckdb"
    connection = duckdb.connect(str(path))
    connection.execute("CREATE SCHEMA shop")
    connection.execute(
        "CREATE TABLE shop.orders AS SELECT range AS order_id FROM range(10)"
    )
    connection.close()
    return path


class _FakeMotherDuckConnection:
    """The writer's connection with a fake MotherDuck workspace behind it.

    `ATTACH 'md:<alias>'` fails, because a share is not an owned database,
    and `ATTACH 'md:'` exposes the fake workspace's databases under their
    own names, the way the workspace does.
    """

    def __init__(self, inner: Any, workspace: Path, alias: str) -> None:
        self._inner = inner
        self._workspace = workspace
        self._alias = alias

    def execute(self, sql: str, params: list | None = None) -> Any:
        stripped = " ".join(sql.split())
        if stripped.startswith("ATTACH 'md:'"):
            self._inner.execute(
                f"ATTACH '{self._workspace}' AS {_quote_ident(self._alias)}"
            )
            return None
        if stripped.startswith("ATTACH 'md:"):
            raise duckdb.Error(
                f'Catalog Error: no database/share named "{self._alias}"'
            )
        if stripped.startswith(("DETACH", "REFRESH")):
            return None
        return self._inner.execute(sql, params)

    def close(self) -> None:
        self._inner.close()


def _fake_workspace(tmp_path: Path) -> _FakeMotherDuckConnection:
    workspace = _workspace(tmp_path)
    inner = duckdb.connect()
    return _FakeMotherDuckConnection(inner, workspace, ALIAS)


def test_an_alias_share_is_attached_through_the_workspace(tmp_path):
    connection = _fake_workspace(tmp_path)
    catalog = _attach_source(connection, f"md:{ALIAS}", ALIAS)
    assert catalog == ALIAS
    found = inventory(connection, ALIAS, ["shop"], catalog)
    assert [t.identifier(ALIAS) for t in found.tables] == [f"{ALIAS}.shop.orders"]
    statement, select = copy_statement(found.tables[0], "local", catalog)
    assert f'SELECT * FROM "{ALIAS}"."shop"."orders"' in select  # noqa: S608
    assert statement.startswith("CREATE TABLE")


def test_a_database_the_workspace_does_not_expose_is_refused(tmp_path):
    connection = _fake_workspace(tmp_path)
    with pytest.raises(writer.MirrorRequestError) as raised:
        _attach_source(connection, "md:ghost", "ghost")
    message = str(raised.value)
    assert "ghost" in message
    assert "not an owned database" in message
