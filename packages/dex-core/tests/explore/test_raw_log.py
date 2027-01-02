"""What ``explore profile`` and ``explore map`` say of a declared raw log (#2112),
free on DuckDB and priced on BigQuery."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.results import to_envelope

duckdb = pytest.importorskip("duckdb")

DECLARED = {
    "key": "record_key",
    "payload": "body",
    "operation": {"column": "op", "delete": "MARKER-gone"},
    "order": [{"payload_path": "updated_at", "type": "timestamp"}, "seen_at"],
    "load": "run_id",
    "loads": {
        "relation": "source('ledger', 'runs')",
        "id": "run_id",
        "match": {"stream": "MARKER-orders"},
        "started_at": "started_at",
        "complete": "complete",
        "full": True,
    },
    "deletes": "absent_from_full",
}


def _sources(root: Path, declared: dict, schema: str = "main") -> None:
    document = {
        "sources": [
            {
                "name": "raw",
                "schema": schema,
                "tables": [{"name": "orders", "meta": {"dex": {"raw_log": declared}}}],
            },
            {"name": "ledger", "schema": schema, "tables": [{"name": "runs"}]},
        ]
    }
    (root / "models").mkdir(exist_ok=True)
    (root / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    (root / "models" / "_sources.yml").write_text(yaml.safe_dump(document))


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    conn = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    conn.execute(
        "create table orders as select 'k' || (i % 5) as record_key, '{}' as body, "
        "'upsert' as op, now() as seen_at, 'r' || (i % 3) as run_id from range(40) t(i)"
    )
    conn.execute(
        "create table runs as select * from (values "
        "('r1', 'MARKER-orders', now() - interval 5 hour, true), "
        "('r2', 'MARKER-orders', now() - interval 1 hour, false), "
        "('r3', 'items', now(), true)) t(run_id, stream, started_at, complete)"
    )
    conn.close()
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\nduckdb:\n  path: warehouse.duckdb\n"
    )
    _sources(tmp_path, DECLARED)
    return tmp_path


@pytest.fixture
def dex(repo: Path, capsys):
    def run(*argv: str) -> dict:
        main(["--repo-root", str(repo), *argv])
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "ok", payload
        return payload["data"]

    return run


def _block(data: dict) -> dict:
    entries = data.get("datasets") or data["objects"]
    return next(e["raw_log"] for e in entries if e["identifier"].endswith(".orders"))


def test_profile_reports_the_log_its_key_order_rule_and_latest_load(dex):
    block = _block(dex("explore", "profile", "orders", "--use-project"))

    assert block["source"] == "raw.orders" and block["status"] == "declared"
    assert block["key"] == ["record_key"]
    assert block["deletes"] == "absent_from_full"
    assert block["order"] == [
        {"payload_path": "updated_at", "type": "timestamp"},
        {"column": "seen_at"},
    ]
    latest = block["latest_complete_load"]
    # The load an hour ago was not complete, and the one just now is another log's.
    assert latest["status"] == "found" and latest["complete_loads"] == 1
    assert 5 * 3600 <= latest["age_seconds"] < 5 * 3600 + 120


def test_map_and_python_report_the_same_block(dex, repo: Path):
    def settled(block: dict) -> dict:
        block["latest_complete_load"].pop("age_seconds")
        return block

    mapped = settled(_block(dex("explore", "map", "--use-project")))
    assert mapped == settled(
        _block(dex("explore", "profile", "orders", "--use-project"))
    )
    with DexEngine(repo_root=str(repo)) as engine:
        data = to_envelope(engine.profile("orders", use_project=True)).data
        assert settled(_block(data)) == mapped


def test_a_repeated_record_key_is_not_a_broken_one(repo: Path, dex):
    def notes(*flags: str) -> list[str]:
        [dataset] = dex("explore", "profile", "orders", *flags)["datasets"]
        return dataset["data_quality"]

    # `order_id` is the shape a profile calls a table's own key.
    conn = duckdb.connect(str(repo / "warehouse.duckdb"))
    conn.execute("alter table orders rename record_key to order_id")
    conn.close()
    _sources(repo, {**DECLARED, "key": "order_id"})

    assert any("order_id is not unique" in note for note in notes())
    assert any("no candidate key" in note for note in notes())
    assert notes("--use-project") == []


def test_one_load_deep_the_record_key_is_not_reported_as_the_grain(repo: Path, dex):
    conn = duckdb.connect(str(repo / "warehouse.duckdb"))
    conn.execute("delete from orders where record_key != 'k1' or rowid > 1")
    conn.close()
    [plain] = dex("explore", "profile", "orders")["datasets"]
    [declared] = dex("explore", "profile", "orders", "--use-project")["datasets"]
    assert plain["grain"] is not None
    assert plain["grain"] == ["record_key"] and declared["grain"] is None
    assert "nullable_grain_column" in {f["code"] for f in plain["findings"]}
    assert "nullable_grain_column" not in {f["code"] for f in declared["findings"]}


def test_nothing_is_cached_and_no_literal_is_shown(repo: Path, dex):
    for command in (("profile", "orders"), ("map",)):
        for mode in ((), ("--values-free",)):
            data = dex("explore", *command, "--use-project", *mode)
            assert "MARKER" not in json.dumps(_block(data))
    cache = (repo / ".dex" / "cache.json").read_text()
    assert "raw_log" not in cache


def test_without_the_flag_nothing_is_read_from_the_project(dex):
    [dataset] = dex("explore", "profile", "orders")["datasets"]
    assert "raw_log" not in dataset


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"match": {"stream": "nobody"}}, {"status": "none", "complete_loads": 0}),
        (
            {"started_at": "began"},
            {"status": "unchecked", "reason_code": "column_missing"},
        ),
        (
            {"relation": "source('ledger', 'gone')"},
            {"status": "unchecked", "reason_code": "loads_relation_not_found"},
        ),
    ],
)
def test_a_log_with_no_complete_load_says_so(repo: Path, dex, change, expected):
    _sources(repo, {**DECLARED, "loads": {**DECLARED["loads"], **change}})
    block = _block(dex("explore", "profile", "orders", "--use-project"))
    assert block["latest_complete_load"] == expected


def test_a_declaration_that_cannot_be_read_is_said_and_stops_nothing(repo, dex):
    _sources(repo, {"kee": 1})
    block = _block(dex("explore", "profile", "orders", "--use-project"))
    assert block["status"] == "unreadable" and block["reason_code"] == "unknown_key"
    assert "raw_log.kee" in block["reason"]
    withheld = dex("explore", "profile", "orders", "--use-project", "--values-free")
    assert "reason" not in _block(withheld)


# --- on a warehouse that bills --------------------------------------------------------


MB = 1024 * 1024


@pytest.fixture
def billed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The CLI's router over a fake BigQuery holding the log and its ledger."""

    bigquery = pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget, DexConfig
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.storage import FilesystemStore

    def field(name: str, kind: str = "STRING"):
        return bigquery.SchemaField(name, kind, mode="REQUIRED")

    tables = {
        "orders": [
            *(field(n) for n in ("record_key", "body", "op", "run_id")),
            field("seen_at", "TIMESTAMP"),
        ],
        "runs": [
            field("run_id"),
            field("stream"),
            field("started_at", "TIMESTAMP"),
            field("complete", "BOOLEAN"),
        ],
    }
    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id="shop",
                table_id=name,
                schema=schema,
                num_rows=100,
                num_bytes=5_000,
            )
            for name, schema in tables.items()
        ],
    )

    def rows(sql: str) -> list[dict]:
        if "dex_loads_0" in sql:
            return [{"dex_loads_0": 2, "dex_complete_0": 1, "dex_age_0": 60}]
        row = {"n_total": 100}
        for index in range(32):
            row |= {f"nn_{index}": 100, f"nd_{index}": 60, f"d_{index}": 60}
            row |= {f"mn_{index}": None, f"mx_{index}": None}
        return [row]

    client.row_resolver = rows

    def opener(self, command=None, *, budget=None, confirmed=None, **_kwargs):
        self._last_spend = None
        self._adapter_instance = BigQueryAdapter(
            project="test-proj",
            cost_gate=CostGate(
                paradigm=Paradigm.BYTES_SCANNED,
                ceiling=self.budget if budget is None else budget,
                session_ceiling=None,
                session_spent=0.0,
                confirmed=self.confirmed if confirmed is None else confirmed,
                connector="bigquery",
                command=command or "explore",
                record=None,
            ),
            target=BigQueryTarget(),
            client=client,
            principal_type="user",
        )
        return self._adapter_instance

    monkeypatch.setattr(DexEngine, "_adapter", opener)
    _sources(tmp_path, {**DECLARED, "freshness": {"max_lag": "2h"}}, schema="shop")

    def run(call, *, confirm: bool = False):
        engine = DexEngine(
            connector="bigquery",
            repo_root=str(tmp_path),
            store=FilesystemStore(tmp_path),
            config=DexConfig(connector="bigquery"),
            confirmed=confirm,
            budget=float(500 * MB) if confirm else None,
        )
        return call(engine)

    run.client = client
    return run


def _executed(client) -> list[str]:
    return [call.sql for call in client.query_calls if not call.dry_run]


def test_the_loads_read_joins_an_ask_the_profile_already_makes(billed):
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    def asked(use_project: bool) -> dict:
        with pytest.raises(ConfirmationRequiredError) as ask:
            billed(lambda e: e.profile("orders", use_project=use_project))
        return ask.value.request.data

    plain, declared = asked(False), asked(True)
    assert "(raw log loads)" not in plain["per_table_bytes"]
    assert declared["per_table_bytes"]["(raw log loads)"] == 10 * MB
    assert declared["estimated_bytes"] == plain["estimated_bytes"] + 10 * MB
    assert _executed(billed.client) == []

    done = billed(lambda e: e.profile("orders", use_project=True), confirm=True)
    [dataset] = done.datasets
    assert dataset.raw_log["latest_complete_load"] == {
        "status": "found",
        "complete_loads": 1,
        "age_seconds": 60,
    }


def test_with_everything_cached_the_profile_answers_and_offers_the_read(billed):
    billed(lambda e: e.profile("orders", use_project=True), confirm=True)
    before = len(_executed(billed.client))

    envelope = to_envelope(billed(lambda e: e.profile("orders", use_project=True)))
    assert envelope.status.value == "ok"
    assert envelope.data["offer"]["axes"] == ["raw_log_loads"]
    assert envelope.data["offer"]["estimated_bytes"] == 10 * MB
    [dataset] = envelope.data["datasets"]
    assert dataset["raw_log"]["latest_complete_load"] == {
        "status": "unchecked",
        "reason_code": "not_confirmed",
    }
    assert len(_executed(billed.client)) == before

    paid = billed(lambda e: e.profile("orders", use_project=True), confirm=True)
    assert paid.datasets[0].raw_log["latest_complete_load"]["status"] == "found"
    assert len(_executed(billed.client)) == before + 1


def test_a_budget_the_profile_used_up_says_so(billed, monkeypatch):
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    def spent(self, sql, **kwargs):
        raise OverCeilingError("the budget is spent")

    monkeypatch.setattr(BigQueryAdapter, "run_query", spent)
    done = billed(lambda e: e.profile("orders", use_project=True), confirm=True)
    assert done.datasets[0].raw_log["latest_complete_load"] == {
        "status": "unchecked",
        "reason_code": "budget_exhausted",
    }


def test_loads_no_ceiling_has_room_to_price_never_cost_the_answer(billed, monkeypatch):
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    billed(lambda e: e.profile("orders", use_project=True), confirm=True)

    def refuse(self, sql):
        raise OverCeilingError("the ceiling is spent")

    monkeypatch.setattr(BigQueryAdapter, "query_estimate", refuse)
    done = billed(lambda e: e.profile("orders", use_project=True))
    assert done.pending_offer is None
    assert done.datasets[0].raw_log["latest_complete_load"] == {
        "status": "unchecked",
        "reason_code": "budget_exhausted",
    }
