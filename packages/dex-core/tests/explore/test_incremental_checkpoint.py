"""Incremental cache persistence for billed profiling runs.

When a billed connector exhausts its budget partway through a profiling pass, the
cost gate raises mid-run. Every explore command that profiles (`map`,
`relationships`, `profile`) must still leave the objects already paid for in
`.dex/cache.json`, and report how many of how many objects were saved. A fully
successful run overwrites those checkpoints with the authoritative composed cache
(relationships + ranking + carry-forward). DuckDB, being free, never checkpoints.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pytest

pytest.importorskip("google.cloud.bigquery")

from google.cloud import bigquery

from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
from exmergo_dex_core.cli import dispatch
from exmergo_dex_core.config import BigQueryTarget, DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.guards.cost_guard import CostGate, OverCeilingError
from exmergo_dex_core.storage import FilesystemStore

MB = 1024 * 1024


def _aggregate_resolver(sql: str):
    """Answer the column-aggregate / exact-distinct SQL with unique-looking
    numbers (mirrors test_billed_handshake's resolver), enough for a full
    profile of a small table to complete and be checkpointed."""

    values = {"n_total": 100}
    for i in range(10):
        values[f"nn_{i}"] = 100
        values[f"nd_{i}"] = 100 if i == 0 else 40
        values[f"mn_{i}"] = 1
        values[f"mx_{i}"] = 100
        values[f"d_{i}"] = 100
    values["nonnull_fk"] = 100
    values["orphans"] = 0
    return [values]


@pytest.fixture
def two_table_client():
    """A deterministic two-table billed warehouse: `customers` (a clean surrogate
    key) and `orders` (a customer_id foreign key), both cheap and queryable so a
    map/relationships/profile pass profiles exactly two objects in a known order."""

    from fakes.bigquery import FakeBigQueryClient, FakeTable

    tables = [
        FakeTable(
            project="test-proj",
            dataset_id="shop",
            table_id="customers",
            schema=[
                bigquery.SchemaField("id", "INTEGER", mode="REQUIRED"),
                bigquery.SchemaField("email", "STRING"),
                # A reserved word, so a complete profile carries one measured note.
                bigquery.SchemaField("order", "STRING"),
            ],
            num_rows=100,
            num_bytes=5_000,
        ),
        FakeTable(
            project="test-proj",
            dataset_id="shop",
            table_id="orders",
            schema=[
                bigquery.SchemaField("id", "INTEGER", mode="REQUIRED"),
                bigquery.SchemaField("customer_id", "INTEGER"),
            ],
            num_rows=100,
            num_bytes=5_000,
        ),
    ]
    client = FakeBigQueryClient(project="test-proj", tables=tables)
    client.row_resolver = _aggregate_resolver
    return client


def _install(
    monkeypatch, client, *, confirmed=True, budget=float(100 * MB), record=None
):
    # The per-call budget/confirmed overrides the engine would apply are absorbed
    # and ignored: these tests pin one gate so the ceiling crossing is the only
    # variable, and gate lifetime is pinned in test_engine.py instead.
    def opener(self, command=None, **_call_overrides):
        gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=budget,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=confirmed,
            connector="bigquery",
            command="explore",
            record=record,
        )
        return BigQueryAdapter(
            project="test-proj",
            cost_gate=gate,
            target=BigQueryTarget(),
            client=client,
            principal_type="user",
        )

    monkeypatch.setattr(DexEngine, "_adapter", opener)


def _raise_on_nth_object(monkeypatch, n: int):
    """Make the (n-th) object's column_aggregates raise OverCeilingError, exactly
    as the cost gate's charge() would when the accumulated estimate crosses the
    ceiling. Because charge() fires before the Dataset is appended, the objects
    before the n-th are fully profiled and checkpointed; the n-th is not."""

    original = BigQueryAdapter.column_aggregates
    state = {"count": 0}

    def wrapped(self, identifier, columns, **kwargs):
        state["count"] += 1
        if state["count"] >= n:
            raise OverCeilingError("simulated ceiling crossed mid-run")
        return original(self, identifier, columns, **kwargs)

    monkeypatch.setattr(BigQueryAdapter, "column_aggregates", wrapped)
    return state


def _args(tmp_path: Path, **extra) -> argparse.Namespace:
    base = {
        "connector": "bigquery",
        "path": None,
        "repo_root": str(tmp_path),
        "confirm": True,
        "budget": float(100 * MB),
        "group": "explore",
    }
    base.update(extra)
    return argparse.Namespace(**base)


def _dispatch(tmp_path: Path, **extra):
    """One command through the real router. Dispatch, not the handler directly,
    because a mid-run budget exhaustion is an exception on the engine and only
    becomes an error envelope at this boundary."""

    args = _args(tmp_path, **extra)
    engine = DexEngine(
        connector="bigquery",
        repo_root=str(tmp_path),
        store=FilesystemStore(tmp_path),
        config=DexConfig(connector="bigquery"),
        confirmed=args.confirm,
        budget=args.budget,
    )
    return dispatch(args, engine)


# --- 1. mid-run budget exhaustion leaves a partial cache ---------------------


def test_map_mid_run_exhaustion_saves_partial_cache(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 2)  # object 1 completes, object 2 trips the gate

    envelope = _dispatch(tmp_path, subcommand="map")

    assert envelope.status.value == "error"
    message = envelope.errors[0]
    assert "1 of 2" in message
    assert ".dex" in message and "cache.json" in message
    # Spend was stamped after the adapter closed (the finally ran).
    assert "spend" in envelope.data

    cache = FilesystemStore(tmp_path).load_cache()
    assert cache is not None
    assert len(cache.datasets) == 1
    # The paid-for profile is real: columns are present on the checkpointed object.
    assert cache.datasets[0].columns


def test_relationships_mid_run_exhaustion_saves_partial_cache(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 2)

    envelope = _dispatch(tmp_path, subcommand="relationships")

    assert envelope.status.value == "error"
    assert "1 of 2" in envelope.errors[0]
    cache = FilesystemStore(tmp_path).load_cache()
    assert cache is not None and len(cache.datasets) == 1
    assert cache.datasets[0].columns


def test_profile_mid_run_exhaustion_saves_partial_cache(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 2)

    envelope = _dispatch(
        tmp_path, subcommand="profile", objects=["customers", "orders"]
    )

    assert envelope.status.value == "error"
    assert "1 of 2" in envelope.errors[0]
    cache = FilesystemStore(tmp_path).load_cache()
    assert cache is not None and len(cache.datasets) == 1
    assert cache.datasets[0].columns
    assert cache.datasets[0].grain == ["id"]


def _measured(root: Path) -> dict[str, dict]:
    """What a scan alone decides about each cached dataset, by identifier."""

    fields = {"candidate_keys", "grain", "key_evidence", "data_quality", "findings"}
    cache = FilesystemStore(root).load_cache()
    assert cache is not None
    return {d.identifier: d.model_dump(include=fields) for d in cache.datasets}


@pytest.mark.parametrize("use_project", [False, True])
@pytest.mark.parametrize("subcommand", ["map", "relationships"])
def test_a_rerun_after_exhaustion_caches_what_one_clean_run_does(
    two_table_client, tmp_path, subcommand, use_project
):
    # The re-run reuses the checkpointed profile as a cache hit and does not
    # measure it again, so the checkpoint has to carry the whole measurement.
    clean, resumed = tmp_path / "clean", tmp_path / "resumed"
    for root in (clean, resumed):
        (root / "models").mkdir(parents=True)
        (root / "dbt_project.yml").write_text("name: shop\nmodel-paths: [models]\n")
        (root / "models" / "customers.sql").write_text("select 1 as id")
        # The scan measures email as repeating, so this claim adds a note.
        (root / "models" / "schema.yml").write_text(
            "models:\n  - name: customers\n    columns:\n"
            "      - name: email\n        data_tests: [unique]\n"
        )
    run = {"subcommand": subcommand, "use_project": use_project}
    with pytest.MonkeyPatch.context() as patch:
        _install(patch, two_table_client)
        assert _dispatch(clean, **run).status.value == "ok"
    expected = _measured(clean)
    customers = "test-proj.shop.customers"
    assert expected[customers]["grain"] == ["id"]
    notes = expected[customers]["data_quality"]
    assert sum("reserved words" in note for note in notes) == 1

    with pytest.MonkeyPatch.context() as patch:
        _install(patch, two_table_client)
        _raise_on_nth_object(patch, 2)
        assert _dispatch(resumed, **run).status.value == "error"
    saved = _measured(resumed)
    assert list(saved) == [customers]
    if not use_project:  # a claim is not part of the checkpoint; the re-run adds it
        assert saved == {customers: expected[customers]}

    with pytest.MonkeyPatch.context() as patch:
        _install(patch, two_table_client)
        assert _dispatch(resumed, **run).status.value == "ok"
    assert _measured(resumed) == expected


def test_a_checkpointed_table_no_model_builds_keeps_its_note(
    two_table_client, monkeypatch, tmp_path
):
    # The project builds `orders` and not `customers`, which is scanned first.
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: shop\nmodel-paths: [models]\n")
    (tmp_path / "models" / "orders.sql").write_text("select 1 as id")
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 2)

    envelope = _dispatch(tmp_path, subcommand="map", use_project=True)

    assert envelope.status.value == "error"
    notes = _measured(tmp_path)["test-proj.shop.customers"]["data_quality"]
    assert any("no dbt source declares this relation" in note for note in notes)


# --- 2. first-object failure saves nothing -----------------------------------


def test_map_first_object_failure_saves_nothing(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 1)  # the first object trips the gate

    envelope = _dispatch(tmp_path, subcommand="map")

    assert envelope.status.value == "error"
    message = envelope.errors[0]
    assert "no partial profiles were saved" in message
    assert "cache.json" not in message  # no path when nothing was written
    assert not (tmp_path / ".dex" / "cache.json").exists()


def test_profile_first_object_failure_saves_nothing(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)
    _raise_on_nth_object(monkeypatch, 1)

    envelope = _dispatch(
        tmp_path, subcommand="profile", objects=["customers", "orders"]
    )

    assert envelope.status.value == "error"
    assert "no partial profiles were saved" in envelope.errors[0]
    assert not (tmp_path / ".dex" / "cache.json").exists()


# --- 3. a successful billed run overwrites checkpoints with the composed cache -


def test_successful_map_overwrites_checkpoints_with_composed_cache(
    two_table_client, monkeypatch, tmp_path
):
    _install(monkeypatch, two_table_client)  # no wrap: the run completes

    envelope = _dispatch(tmp_path, subcommand="map")

    assert envelope.status.value == "ok"
    cache = FilesystemStore(tmp_path).load_cache()
    assert cache is not None
    assert len(cache.datasets) == 2
    # Ranking and relationship inference ran: signals a checkpoint never carries.
    assert all(d.rank_score is not None for d in cache.datasets)
    assert cache.relationships  # orders.customer_id -> customers.id


# --- 4. the free DuckDB path never checkpoints -------------------------------


def test_duckdb_map_does_not_checkpoint(airbnb_duckdb, monkeypatch, tmp_path):
    """DuckDB has no cost gate, so the checkpointer is never built: a single
    authoritative save at the end, exactly as before this change."""

    saves: list[int] = []
    original = FilesystemStore.save_cache

    def counting_save(self, cache, *, now=None):
        saves.append(len(cache.datasets))
        return original(self, cache, now=now)

    monkeypatch.setattr(FilesystemStore, "save_cache", counting_save)

    from exmergo_dex_core.cli import main

    rc = main(
        [
            "explore",
            "map",
            "--full",
            "--path",
            str(airbnb_duckdb),
            "--repo-root",
            str(tmp_path),
        ]
    )
    assert rc == 0
    # Exactly one save — the final authoritative one — with no per-object writes.
    assert len(saves) == 1
