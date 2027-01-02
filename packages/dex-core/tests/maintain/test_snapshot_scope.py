"""maintain snapshot pins only what a plain `maintain check` lists (#2204).

The explore cache also holds what `explore profile --target dev` read and what an
allowlist reached before it was narrowed. Pinned, each was `table_dropped` on every
later check, and pinning again did not clear it.
"""

from __future__ import annotations

import shutil
from types import SimpleNamespace

import pytest

from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
from exmergo_dex_core.cache import Dataset
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.maintain import stale_profiles
from exmergo_dex_core.storage import FilesystemStore

DEV = "warehouse.dbt_dev.fct_orders"


@pytest.fixture
def allowlist(maintain_repo, monkeypatch):
    """The DuckDB file as a connector with a source allowlist would read it: every
    schema is mapped, then `main` alone is in scope. Returns the schemas in scope."""

    maintain_repo.sql(
        "CREATE SCHEMA dbt_dev",
        "CREATE TABLE dbt_dev.fct_orders AS SELECT * FROM orders",
    )
    rc, payload = maintain_repo.dex("explore", "map")
    assert rc == 0, payload
    assert DEV in _cached(maintain_repo)

    schemas = {"main"}
    listed = DuckDBAdapter.list_objects

    def in_scope(_self, namespace):
        return namespace.rpartition(".")[2] in schemas

    def list_objects(self, *args, **kwargs):
        return [
            meta
            for meta in listed(self, *args, **kwargs)
            if in_scope(self, meta.identifier.rpartition(".")[0])
        ]

    monkeypatch.setattr(DuckDBAdapter, "in_scope", in_scope)
    monkeypatch.setattr(DuckDBAdapter, "list_objects", list_objects)
    return schemas


def _cached(repo) -> set[str]:
    return {d.identifier for d in FilesystemStore(repo.root).load_cache().datasets}


def _pinned(repo):
    return FilesystemStore(repo.root).load_snapshot().warehouse


def _dropped(repo) -> list[str]:
    rc, payload = repo.dex("maintain", "check")
    assert rc == 0, payload
    return [
        f["identifier"]
        for f in payload["data"]["findings"]
        if f["code"] == "table_dropped"
    ]


def test_a_relation_outside_the_allowlist_is_left_out_and_said(
    maintain_repo, allowlist
):
    joins = FilesystemStore(maintain_repo.root).load_cache().relationships
    assert any(DEV in (r.from_dataset, r.to_dataset) for r in joins)

    payload = maintain_repo.snapshot()
    check = payload["data"]["baseline"]["profile_check"]
    assert check["scope"] == {
        "status": "checked",
        "left_out_count": 1,
        "left_out": [{"identifier": DEV, "reason": "outside_source_scope"}],
        "elided": 0,
    }
    # Never compared, so not counted as unreadable either.
    assert check["schema"] == {"status": "checked", "compared": 3, "unreadable": 0}
    (warned,) = [w for w in payload["warnings"] if "left out of the baseline" in w]
    assert DEV in warned

    warehouse = _pinned(maintain_repo)
    assert DEV not in {d.identifier for d in warehouse.datasets}
    assert warehouse.relationships
    assert not any(
        DEV in (r.from_dataset, r.to_dataset) for r in warehouse.relationships
    )
    assert _dropped(maintain_repo) == []
    assert DEV in _cached(maintain_repo)


def test_without_the_question_every_check_reports_it_dropped(
    maintain_repo, allowlist, monkeypatch
):
    """The control: pin the cache as it stands and the false finding comes back."""

    with monkeypatch.context() as patched:
        patched.setattr(
            stale_profiles, "leave_out_of_scope", lambda datasets, **_kwargs: datasets
        )
        maintain_repo.snapshot()
    assert _dropped(maintain_repo) == [DEV]
    # The next snapshot corrects a baseline that already holds it.
    maintain_repo.snapshot()
    assert _dropped(maintain_repo) == []


def test_a_dev_schema_the_allowlist_reaches_is_pinned(maintain_repo, allowlist):
    allowlist.add("dbt_dev")
    payload = maintain_repo.snapshot()
    scope = payload["data"]["baseline"]["profile_check"]["scope"]
    assert (scope["left_out_count"], scope["left_out"]) == (0, [])
    assert DEV in {d.identifier for d in _pinned(maintain_repo).datasets}
    assert not [w for w in payload["warnings"] if "left out" in w]


def test_a_table_name_with_a_dot_is_no_deeper_schema():
    """The identifier does not quote its parts, so the last dot can be the table's."""

    names = ["wh.main.orders.archive", "wh.dbt_dev.orders.archive", "wh.main.orders"]
    adapter = SimpleNamespace(
        in_scope=lambda namespace: namespace.partition(".")[2] == "main"
    )
    check = stale_profiles.ProfileCheck()
    kept = stale_profiles.leave_out_of_scope(
        [Dataset(identifier=name) for name in names], adapter=adapter, check=check
    )
    assert [d.identifier for d in kept] == [names[0], names[2]]
    assert check.left_out == [names[1]]


def test_a_dotted_table_in_a_dotted_database_is_still_in_scope():
    names = ["wh.prod.main.orders.archive", "wh.prod.dbt_dev.orders.archive"]
    adapter = SimpleNamespace(in_scope=lambda namespace: namespace == "wh.prod.main")
    check = stale_profiles.ProfileCheck()
    kept = stale_profiles.leave_out_of_scope(
        [Dataset(identifier=name) for name in names], adapter=adapter, check=check
    )
    assert [d.identifier for d in kept] == [names[0]]
    assert check.left_out == [names[1]]


def test_a_relation_in_scope_that_cannot_be_read_is_still_pinned(
    maintain_repo, allowlist, monkeypatch
):
    read = DuckDBAdapter.table_metadata

    def unreadable(self, identifier, *args, **kwargs):
        if identifier.endswith(".customers"):
            raise RuntimeError("permission denied")
        return read(self, identifier, *args, **kwargs)

    monkeypatch.setattr(DuckDBAdapter, "table_metadata", unreadable)
    check = maintain_repo.snapshot()["data"]["baseline"]["profile_check"]
    assert check["schema"]["unreadable"] == 1
    assert [e["identifier"] for e in check["scope"]["left_out"]] == [DEV]
    assert "warehouse.main.customers" in {
        d.identifier for d in _pinned(maintain_repo).datasets
    }


def test_the_python_api_leaves_out_the_same_relations(maintain_repo, allowlist):
    by_cli = maintain_repo.snapshot()["data"]["baseline"]["profile_check"]
    cli_pinned = {d.identifier for d in _pinned(maintain_repo).datasets}
    with DexEngine.from_repo(str(maintain_repo.root)) as engine:
        result = engine.snapshot()
    assert result.profile_check == by_cli
    assert {d.identifier for d in result.snapshot.warehouse.datasets} == cli_pinned


@pytest.mark.parametrize(
    ("attribute", "value"),
    [("scopes", ["main"]), ("datasets", ["main"]), ("project", "shop")],
)
def test_a_narrowed_connection_does_not_answer_for_a_plain_check(
    maintain_repo, allowlist, attribute, value
):
    """`--scope` leaves out relations the next plain check does list."""

    with DexEngine.from_repo(str(maintain_repo.root)) as engine:
        engine._adapter("maintain snapshot")
        setattr(engine, attribute, value)
        result = engine.snapshot()
    assert result.profile_check["scope"] == {
        "status": "unchecked",
        "reason": "connection_narrowed",
    }
    assert result.dataset_count == 4


def test_a_scope_that_does_not_resolve_leaves_the_cache_pinned(
    maintain_repo, allowlist, monkeypatch
):
    def unresolved(_self, _namespace):
        raise RuntimeError("scope 'gone' matches no schema")

    monkeypatch.setattr(DuckDBAdapter, "in_scope", unresolved)
    payload = maintain_repo.snapshot()
    assert payload["data"]["baseline"]["profile_check"]["scope"] == {
        "status": "unchecked",
        "reason": "scope_unreadable",
    }
    assert payload["data"]["baseline"]["dataset_count"] == 4


def test_a_snapshot_that_cannot_connect_says_the_scope_was_not_checked(
    maintain_repo, allowlist, monkeypatch
):
    def unavailable(*_args, **_kwargs):
        raise RuntimeError("could not open the warehouse")

    monkeypatch.setattr(DexEngine, "_adapter", unavailable)
    check = maintain_repo.snapshot()["data"]["baseline"]["profile_check"]
    assert check["scope"] == {
        "status": "unchecked",
        "reason": "connection_unavailable",
    }


def test_a_cache_with_nothing_in_scope_is_no_cache_to_pin(maintain_repo):
    """The cache was mapped on another database, so the baseline is this one's."""

    root = maintain_repo.root
    shutil.copy(root / "warehouse.duckdb", root / "prod.duckdb")
    config = root / ".dex" / "config.yml"
    text = config.read_text(encoding="utf-8")
    config.write_text(text.replace("warehouse.duckdb", "prod.duckdb"), encoding="utf-8")

    payload = maintain_repo.snapshot()
    baseline = payload["data"]["baseline"]
    assert baseline["from"] == "metadata"
    assert baseline["profile_check"]["scope"]["left_out_count"] == 3
    assert {d.identifier for d in _pinned(maintain_repo).datasets} == {
        "prod.main.customers",
        "prod.main.orders",
        "prod.main.stg_orders",
    }


def test_the_relations_left_out_are_capped_and_counted():
    check = stale_profiles.ProfileCheck(
        scope_status="checked", left_out=[f"wh.dev.t{i:02}" for i in range(30)]
    )
    scope = check.data()["scope"]
    assert scope["left_out_count"] == 30
    assert len(scope["left_out"]) == stale_profiles.STALE_LIST_CAP
    assert scope["elided"] == 5
    assert "and 25 more" in check.warnings()[0]


def test_a_snapshot_of_named_relations_does_not_ask(maintain_repo):
    maintain_repo.snapshot()
    rc, payload = maintain_repo.dex(
        "maintain", "snapshot", "--relation", "warehouse.main.orders"
    )
    assert rc == 0, payload
    assert "scope" not in payload["data"]["baseline"]["profile_check"]
