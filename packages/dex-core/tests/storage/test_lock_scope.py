"""How far a store's spend lock reaches, as dex reads it back (#1727).

`lock_scope_of` is what a caller (``connect test``, an orchestrator recording a
result) reads, so it must never report a reach the store cannot back: absent,
misspelled, or claimed with no lock, it answers "unknown" rather than guessing.
"""

from __future__ import annotations

import threading
from contextlib import nullcontext

import pytest

from exmergo_dex_core import LockScope as TopLevelLockScope
from exmergo_dex_core.storage import (
    FilesystemStore,
    LockScope,
    MemoryStore,
    SqliteStore,
    lock_scope_of,
)


@pytest.mark.parametrize(
    ("store", "scope"),
    [
        (MemoryStore(), LockScope.PROCESS),
        (FilesystemStore("."), LockScope.HOST),
        (SqliteStore("."), LockScope.HOST),
    ],
)
def test_each_shipped_store_reports_the_reach_of_its_lock(store, scope):
    assert lock_scope_of(store) is scope


def test_no_shipped_store_claims_a_reach_across_hosts():
    # The cumulative ceiling is an agent-session guard: nothing dex ships
    # promises more than one machine, and nothing should read as if it did.
    shipped = (MemoryStore, FilesystemStore, SqliteStore)
    assert all(cls.lock_scope is not LockScope.SHARED for cls in shipped)


def test_building_a_store_to_read_its_scope_writes_nothing(tmp_path):
    lock_scope_of(FilesystemStore(tmp_path))
    lock_scope_of(SqliteStore(tmp_path))
    assert list(tmp_path.iterdir()) == []


class _Bare:
    pass


class _Locked:
    def __init__(self, scope):
        self.lock_scope = scope
        self._lock = threading.RLock()

    def spend_lock(self, *, timeout: float = 30.0):
        return self._lock


def test_a_store_declaring_nothing_reads_as_unknown():
    assert lock_scope_of(_Bare()) is None


def test_a_value_that_is_not_a_scope_reads_as_unknown():
    assert lock_scope_of(_Locked("cluster")) is None
    assert lock_scope_of(_Locked(3)) is None


def test_a_reach_with_no_lock_behind_it_reads_as_unknown_and_none_reads_as_none():
    overclaim = _Bare()
    overclaim.lock_scope = "shared"
    assert lock_scope_of(overclaim) is None

    honest = _Bare()
    honest.lock_scope = "none"
    assert lock_scope_of(honest) is LockScope.NONE


def test_a_plain_string_declaration_is_read_like_the_enum():
    assert lock_scope_of(_Locked("shared")) is LockScope.SHARED
    store = _Locked("host")
    store.spend_lock = lambda *, timeout=30.0: nullcontext()
    assert lock_scope_of(store) is LockScope.HOST


def test_the_scope_is_exported_at_the_top_level():
    assert TopLevelLockScope is LockScope


# --- what `connect test` reports ------------------------------------------------


def _connect(tmp_path, store):
    duckdb = pytest.importorskip("duckdb")

    from exmergo_dex_core import DexConfig, DexEngine

    warehouse = tmp_path / "w.duckdb"
    duckdb.connect(str(warehouse)).close()
    config = DexConfig(connector="duckdb", duckdb={"path": str(warehouse)})
    kwargs = {} if store is None else {"store": store}
    return DexEngine(config=config, **kwargs).connect_test().data()


def test_connect_test_reports_the_library_default_as_one_process(tmp_path):
    assert _connect(tmp_path, None)["lock_scope"] == "process"


def test_connect_test_reports_a_repo_store_as_one_host(tmp_path):
    assert _connect(tmp_path, FilesystemStore(tmp_path))["lock_scope"] == "host"


def test_connect_test_reports_an_undeclared_store_as_unknown(tmp_path):
    class Undeclared(MemoryStore):
        lock_scope = None

    assert _connect(tmp_path, Undeclared())["lock_scope"] is None
