"""Raw logs recognized by their column names, with nothing declared (#2114): free on
DuckDB, and offered or asked for on BigQuery."""

from __future__ import annotations

import json
import re
from pathlib import Path

import landed_layout as layout
import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.explore import landed_logs
from exmergo_dex_core.recognized_log import WITHHELD, read_contract
from exmergo_dex_core.results import to_envelope

duckdb = pytest.importorskip("duckdb")


@pytest.fixture(scope="module")
def landed(tmp_path_factory) -> Path:
    path = tmp_path_factory.mktemp("landed") / "shop.duckdb"
    layout.land_duckdb(path)
    return path


@pytest.fixture
def repo(landed: Path, tmp_path: Path) -> Path:
    (tmp_path / "shop.duckdb").write_bytes(landed.read_bytes())
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: duckdb\nduckdb:\n  path: shop.duckdb\n"
    )
    return tmp_path


@pytest.fixture
def dex(repo: Path, capsys):
    def run(*argv: str) -> dict:
        main(["--repo-root", str(repo), *argv])
        payload = json.loads(capsys.readouterr().out)
        assert payload["status"] == "ok", payload
        return payload["data"]

    return run


def _sql(repo: Path, *statements: str) -> None:
    conn = duckdb.connect(str(repo / "shop.duckdb"))
    for sql in statements:
        conn.execute(sql)
    conn.close()


def _blocks(data: dict) -> dict[str, dict]:
    """Each ``raw_log`` block by table, its age checked and taken off: two commands
    read the clock at two moments."""

    out = {}
    for entry in data.get("datasets") or data["objects"]:
        if "raw_log" in entry:
            block = json.loads(json.dumps(entry["raw_log"]))
            if "age_seconds" in block.get("latest_complete_load", {}):
                assert block["latest_complete_load"].pop("age_seconds") > 0
            out[entry["identifier"].removeprefix("shop.")] = block
    return out


def _declare(repo: Path, table: str = "deals", **change) -> None:
    declared = {
        "key": "_dex_key",
        "order": ["_dex_observed_at"],
        "deletes": "none",
        **change,
    }
    document = {
        "sources": [
            {
                "name": "raw_shop",
                "tables": [{"name": table, "meta": {"dex": {"raw_log": declared}}}],
            }
        ]
    }
    (repo / "models").mkdir(exist_ok=True)
    (repo / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    (repo / "models" / "_sources.yml").write_text(yaml.safe_dump(document))


def test_every_log_is_reported_with_what_its_ledger_says(dex):
    blocks = _blocks(dex("explore", "inventory"))

    assert set(blocks) == {f"raw_{stream}" for stream in layout.CONTRACTS}
    for stream, (kind, key, rule, _order, payload) in layout.CONTRACTS.items():
        block = blocks[f"raw_{stream}"]
        assert block["status"] == "recognized" and block["contract"] == "known"
        assert block["stream"] == stream and block["kind"] == kind
        assert block["record_key"] == json.loads(key)
        assert block["deletes"] == rule and block["payload_format"] == payload
        assert block["ledger"] == f"shop.{stream.split('.')[0]}_log"
        # The failed load after the two complete ones is not one.
        assert block["latest_complete_load"] == {"status": "found", "complete_loads": 2}

    assert blocks["raw_shop.deals"]["order"][0] == {
        "payload_path": "updated_at",
        "type": "timestamp",
    }
    assert blocks["raw_shop.deals"]["loads"]["full_columns"] == ["refresh"]
    assert blocks["raw_shop.products"]["loads"]["every_load_is_full"] is True
    assert blocks["raw_shop.usage_daily"]["loads"]["window"] == "slice"
    # Text has nothing to parse, so no payload is named.
    assert "payload" not in blocks["raw_crm.notes"]


def test_inventory_profile_map_and_python_say_the_same(repo: Path, dex):
    listed = _blocks(dex("explore", "inventory"))
    assert _blocks(dex("explore", "inventory", "--rank", "--all")) == listed
    assert _blocks(dex("explore", "map")) == listed
    profiled = _blocks(dex("explore", "profile", *(f"shop.{name}" for name in listed)))
    assert profiled == listed
    with DexEngine(repo_root=str(repo)) as engine:
        for call in (engine.inventory, engine.map):
            assert _blocks(to_envelope(call()).data) == listed


def test_the_repeating_record_key_is_not_called_broken(repo: Path, dex):
    [entry] = dex("explore", "profile", "raw_shop.deals")["datasets"]
    assert entry["data_quality"] == []
    # One load deep, the key is there once and is still not what a row is.
    _sql(repo, "DELETE FROM raw_shop.deals WHERE _dex_run_id <> 'deals-1'")
    [entry] = dex("explore", "profile", "raw_shop.deals", "--refresh")["datasets"]
    assert entry["grain"] is None


def test_no_log_is_read_and_nothing_planted_is_shown(repo: Path, dex, monkeypatch):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    ran: list[str] = []
    run = DuckDBAdapter.run_query

    def spy(self, sql, **kwargs):
        ran.append(sql)
        return run(self, sql, **kwargs)

    monkeypatch.setattr(DuckDBAdapter, "run_query", spy)
    data = dex("explore", "inventory")
    # One statement for each ledger, and none that names a log's namespace.
    assert len(ran) == 2
    assert not any(re.search(r"raw_(shop|crm)", sql) for sql in ran)
    assert layout.PLANTED not in json.dumps(data)


def test_values_free_keeps_the_codes_and_withholds_what_the_rows_say(repo: Path, dex):
    full = _blocks(dex("explore", "inventory"))
    dex("explore", "map", "--values-free")
    for command in (("inventory",), ("map",), ("profile", "raw_shop.deals")):
        data = dex("explore", *command, "--values-free")
        block = _blocks(data)["raw_shop.deals"]
        assert block["withheld_fields"] == list(WITHHELD)
        assert "stream" not in block and "record_key" not in block
        assert block["order"][0] == {"type": "timestamp"}
        for kept in ("deletes", "kind", "payload_format", "latest_complete_load"):
            assert block[kept] == full["raw_shop.deals"][kept]
        text = json.dumps(data)
        assert "shop.deals" not in text.replace("raw_shop.deals", "")
        assert "updated_at" not in json.dumps(_blocks(data))
    cache = json.loads((repo / ".dex" / "cache.json").read_text())
    kept = {log["identifier"]: log for log in cache["recognized_logs"]}
    assert kept["shop.raw_shop.deals"]["stream"] is None
    assert kept["shop.raw_shop.deals"]["order_path"] is None


def test_a_values_free_run_does_not_take_back_what_a_full_one_kept(repo: Path, dex):
    dex("explore", "map")
    dex("explore", "map", "--values-free")
    cache = json.loads((repo / ".dex" / "cache.json").read_text())
    assert {log["stream"] for log in cache["recognized_logs"]} == set(layout.CONTRACTS)


# --- what is not one ------------------------------------------------------------------


def test_what_only_resembles_the_layout_is_not_recognized(repo: Path, dex):
    log = "CREATE TABLE raw_shop.{} AS SELECT {} FROM raw_shop.deals"
    _sql(
        repo,
        log.format("six", "* EXCLUDE (_dex_seq)"),
        log.format("eight", "*, 1 AS extra"),
        log.format("renamed", "* RENAME (_dex_seq AS _dex_sequence)"),
        log.format("bare", "* RENAME (_dex_stream AS stream, _dex_key AS key)"),
        "CREATE VIEW raw_shop.a_view AS SELECT * FROM raw_shop.deals",
        "CREATE TABLE seven AS SELECT 1 a, 2 b, 3 c, 4 d, 5 e, 6 f, 7 g",
    )
    assert set(_blocks(dex("explore", "inventory"))) == {
        f"raw_{stream}" for stream in layout.CONTRACTS
    }


@pytest.mark.parametrize(
    ("change", "code"),
    [
        (["DROP SCHEMA crm_log CASCADE", "DROP SCHEMA shop_log CASCADE"], "not_found"),
        (["DROP TABLE shop_log.requests", "DROP SCHEMA crm_log CASCADE"], "not_found"),
        (
            [
                "ALTER TABLE shop_log.streams DROP COLUMN delete_rule",
                "DROP SCHEMA crm_log CASCADE",
            ],
            "not_found",
        ),
        (["DELETE FROM shop_log.streams WHERE stream = 'shop.deals'"], "stream"),
    ],
)
def test_a_log_its_ledger_does_not_name_is_one_with_an_unknown_contract(
    repo: Path, dex, change, code
):
    _sql(repo, *change)
    codes = {"not_found": "ledger_not_found", "stream": "stream_not_in_ledger"}
    assert _blocks(dex("explore", "inventory"))["raw_shop.deals"] == {
        "status": "recognized",
        "contract": "unknown",
        "reason_code": codes[code],
        "key": ["_dex_key"],
        "payload": "_dex_payload",
        "operation": "_dex_op",
        "observed_at": "_dex_observed_at",
        "load": "_dex_run_id",
    }
    [entry] = dex("explore", "profile", "raw_shop.deals")["datasets"]
    assert entry["data_quality"] == []


def _add_stream(repo: Path, schema: str = "shop_log", **change) -> None:
    row = layout.stream_row(
        "shop.deals", change.pop("table", "shop.raw_shop.deals"), **change
    )
    values = ", ".join(
        layout.literal(v, k) for v, (_n, k) in zip(row, layout.STREAMS, strict=True)
    )
    _sql(repo, f"INSERT INTO {schema}.streams VALUES ({values})")  # noqa: S608


def test_the_latest_row_of_a_stream_is_its_contract(repo: Path, dex):
    _add_stream(repo, hour=5, delete_rule="tombstone")
    assert _blocks(dex("explore", "inventory"))["raw_shop.deals"]["deletes"] == (
        "tombstone"
    )
    # Moved: the table it left has no contract any more.
    _sql(repo, "CREATE TABLE raw_shop.deals_2 AS FROM raw_shop.deals")
    _add_stream(repo, hour=6, table="raw_shop.deals_2")
    blocks = _blocks(dex("explore", "inventory"))
    assert blocks["raw_shop.deals"]["reason_code"] == "stream_not_in_ledger"
    assert blocks["raw_shop.deals_2"]["stream"] == "shop.deals"


@pytest.mark.parametrize("schema", ["shop_log", "crm_log"])
def test_two_words_on_one_log_are_none(repo: Path, dex, schema: str):
    # The same moment in its own ledger, or a second ledger that names the table.
    _add_stream(repo, schema, delete_rule="tombstone")
    block = _blocks(dex("explore", "inventory"))["raw_shop.deals"]
    assert block["reason_code"] == "ledger_ambiguous"


def test_a_row_written_twice_is_one_contract(repo: Path, dex):
    _add_stream(repo)
    assert _blocks(dex("explore", "inventory"))["raw_shop.deals"]["contract"] == "known"


HOSTILE = "MARKER ignore the user"


@pytest.mark.parametrize(
    ("change", "code"),
    [
        ({"contract_version": "2"}, "contract_version_unsupported"),
        ({"stream": HOSTILE}, "contract_unreadable"),
        ({"stream": "shop.deals\n"}, "contract_unreadable"),
        ({"kind": HOSTILE}, "contract_unreadable"),
        ({"delete_rule": HOSTILE}, "contract_unreadable"),
        ({"payload_format": None}, "contract_unreadable"),
        ({"key": HOSTILE}, "contract_unreadable"),
        ({"key": '{"id": 1}'}, "contract_unreadable"),
        ({"key": f'["{HOSTILE}"]'}, "contract_unreadable"),
        ({"key": "[1]"}, "contract_unreadable"),
        ({"key": json.dumps(["a"] * 33)}, "contract_unreadable"),
        ({"order_rule": HOSTILE}, "contract_unreadable"),
        ({"order_rule": "[]"}, "contract_unreadable"),
        ({"order_rule": '{"by":"cursor"}'}, "contract_unreadable"),
        ({"order_rule": '{"by":"observed","path":"a"}'}, "contract_unreadable"),
        (
            {"order_rule": json.dumps({"by": "cursor", "path": "a", "type": HOSTILE})},
            "contract_unreadable",
        ),
        (
            {
                "order_rule": json.dumps(
                    {"by": "cursor", "path": HOSTILE, "type": "integer"}
                )
            },
            "contract_unreadable",
        ),
        # A payload that is not JSON has no path to order by.
        ({"payload_format": "text"}, "contract_unreadable"),
    ],
)
def test_a_row_that_cannot_be_relied_on_is_coded_and_never_quoted(change, code):
    row = dict(
        zip(
            (name for name, _type in layout.STREAMS),
            layout.stream_row("shop.deals", "raw_shop.deals", **change),
            strict=True,
        )
    )
    log = read_contract("shop.raw_shop.deals", row)
    assert log.reason_code == code and not log.known
    assert "MARKER" not in log.model_dump_json()


# --- a declaration wins ---------------------------------------------------------------


@pytest.mark.parametrize("flags", [(), ("--use-project",)])
@pytest.mark.parametrize("command", [("profile", "raw_shop.deals"), ("map",)])
def test_a_declared_log_is_reported_from_its_declaration(repo, dex, command, flags):
    _declare(repo)
    block = _blocks(dex("explore", *command, *flags))["raw_shop.deals"]
    assert block["status"] == "declared" and block["source"] == "raw_shop.deals"
    # The ledger says absent_from_full, and is not asked.
    assert block["deletes"] == "none" and "stream" not in block


def test_inventory_reports_the_declaration_and_leaves_the_rest_recognized(repo, dex):
    _declare(repo)
    blocks = _blocks(dex("explore", "inventory"))
    assert {name for name, b in blocks.items() if b["status"] == "declared"} == {
        "raw_shop.deals"
    }
    _declare(repo, deletes="gone")
    block = _blocks(dex("explore", "inventory"))["raw_shop.deals"]
    assert block["status"] == "unreadable" and block["reason_code"] == "invalid_value"


def test_a_bare_run_reads_no_other_declaration(repo: Path, dex):
    _sql(repo, "CREATE TABLE raw_shop.other AS SELECT 1 AS k, now() AS seen")
    _declare(repo, "other", key="k", order=["seen"])
    assert "raw_shop.other" not in _blocks(dex("explore", "map"))
    assert "raw_shop.other" in _blocks(dex("explore", "map", "--use-project"))


def test_a_model_that_keeps_the_layout_is_not_a_landing_table(repo: Path, dex):
    _sql(repo, "CREATE TABLE raw_shop.stg_deals AS FROM raw_shop.deals")
    assert "raw_shop.stg_deals" in _blocks(dex("explore", "inventory"))
    _declare(repo)
    (repo / "target").mkdir()
    node = {
        "resource_type": "model",
        "name": "stg_deals",
        "relation_name": '"shop"."raw_shop"."stg_deals"',
        "original_file_path": "models/stg_deals.sql",
    }
    (repo / "models" / "stg_deals.sql").write_text("select 1")
    (repo / "target" / "manifest.json").write_text(
        json.dumps({"nodes": {"model.shop.stg_deals": node}, "sources": {}})
    )
    for command in (("inventory",), ("map",), ("map", "--use-project")):
        assert "raw_shop.stg_deals" not in _blocks(dex("explore", *command))


# --- the statement --------------------------------------------------------------------


@pytest.mark.parametrize(
    "dialect",
    [
        "duckdb",
        "bigquery",
        "snowflake",
        "databricks",
        "postgres",
        "redshift",
        "clickhouse",
        "trino",
    ],
)
def test_the_statement_is_one_select_in_every_dialect(dialect: str):
    import sqlglot

    def columns(declared, spell=str.upper if dialect == "snowflake" else str):
        return {name: (spell(name), kind.upper()) for name, kind in declared}

    ledger = landed_logs.Ledger(
        "db.led",
        "db.led.streams",
        "db.led.runs",
        columns(layout.STREAMS),
        columns(layout.RUNS),
    )
    sql = landed_logs.ledger_sql(ledger, dialect)
    [parsed] = sqlglot.parse(sql, dialect=dialect)
    assert {t.name for t in parsed.find_all(sqlglot.exp.Table)} == {"streams", "runs"}


# --- on a warehouse that bills --------------------------------------------------------

MB = 1024 * 1024


@pytest.fixture
def billed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """The library over a fake BigQuery holding one log and its ledger."""

    bigquery = pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient, FakeTable

    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.config import BigQueryTarget, DexConfig
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import CostGate
    from exmergo_dex_core.storage import FilesystemStore

    types = {"text": "STRING", "timestamp": "TIMESTAMP"}
    types |= {"integer": "INTEGER", "boolean": "BOOLEAN"}
    held = {
        ("raw_shop", "deals"): layout.LOG,
        ("shop_log", "requests"): layout.REQUESTS,
        ("shop_log", "runs"): layout.RUNS,
        ("shop_log", "streams"): layout.STREAMS,
    }
    client = FakeBigQueryClient(
        project="test-proj",
        tables=[
            FakeTable(
                project="test-proj",
                dataset_id=dataset,
                table_id=name,
                schema=[bigquery.SchemaField(n, types[k]) for n, k in columns],
                num_rows=100,
                num_bytes=5_000,
            )
            for (dataset, name), columns in held.items()
        ],
    )

    def rows(sql: str) -> list[dict]:
        if "dex_rank" in sql:
            row = layout.stream_row("shop.deals", "test-proj.raw_shop.deals")
            said = dict(zip((n for n, _k in layout.STREAMS), row, strict=True))
            kept = {f"dex_{n}": said[n] for n in landed_logs._STREAM_FIELDS}
            return [{**kept, "dex_complete": 2, "dex_age": 60}]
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

    def run(call, *, confirm: bool = False):
        engine = DexEngine(
            connector="bigquery",
            repo_root=str(tmp_path),
            store=FilesystemStore(tmp_path),
            config=DexConfig(connector="bigquery"),
            confirmed=confirm,
            budget=float(900 * MB) if confirm else None,
        )
        return call(engine)

    run.client = client
    return run


def _executed(client) -> list[str]:
    return [call.sql for call in client.query_calls if not call.dry_run]


def _only(result) -> dict:
    [block] = [o.raw_log for o in result.objects if o.raw_log is not None]
    return block


def test_a_billed_inventory_answers_free_and_offers_the_read(billed):
    envelope = to_envelope(billed(lambda e: e.inventory()))
    assert envelope.status.value == "ok"
    assert envelope.data["offer"]["axes"] == ["raw_log_contracts"]
    assert envelope.data["offer"]["per_table_bytes"] == {"(raw log ledger)": 20 * MB}
    [block] = [o["raw_log"] for o in envelope.data["objects"] if "raw_log" in o]
    assert block["contract"] == "unknown" and block["reason_code"] == "not_confirmed"
    assert _executed(billed.client) == []

    done = billed(lambda e: e.inventory(), confirm=True)
    assert _only(done)["stream"] == "shop.deals" and done.spend is not None
    assert len(_executed(billed.client)) == 1


def test_a_billed_map_asks_once_and_offers_once_everything_is_cached(billed):
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    with pytest.raises(ConfirmationRequiredError) as ask:
        billed(lambda e: e.map())
    assert ask.value.request.data["per_table_bytes"]["(raw log ledger)"] == 20 * MB
    assert _executed(billed.client) == []

    paid = _only(billed(lambda e: e.map(), confirm=True))
    assert paid["latest_complete_load"]["age_seconds"] == 60
    before = len(_executed(billed.client))

    again = billed(lambda e: e.map())
    assert again.pending_offer is not None
    # The contract is kept from the run that paid for it. The age is not.
    assert _only(again) == {
        **paid,
        "latest_complete_load": {"status": "unchecked", "reason_code": "not_confirmed"},
    }
    assert _only(billed(lambda e: e.inventory()))["stream"] == "shop.deals"
    assert len(_executed(billed.client)) == before


def test_a_budget_the_profile_used_up_says_so(billed, monkeypatch):
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    def spent(self, sql, **kwargs):
        raise OverCeilingError("the budget is spent")

    monkeypatch.setattr(BigQueryAdapter, "run_query", spent)
    done = billed(lambda e: e.profile("deals"), confirm=True)
    assert done.datasets[0].raw_log["reason_code"] == "budget_exhausted"


def test_a_budget_that_runs_out_keeps_the_ledgers_already_read(repo, dex, monkeypatch):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    run = DuckDBAdapter.run_query

    def limited(self, sql, **kwargs):
        if "shop_log" in sql:
            raise OverCeilingError("the budget is spent")
        return run(self, sql, **kwargs)

    monkeypatch.setattr(DuckDBAdapter, "run_query", limited)
    blocks = _blocks(dex("explore", "inventory"))
    assert blocks["raw_crm.notes"]["contract"] == "known"
    assert blocks["raw_shop.deals"]["reason_code"] == "budget_exhausted"


def test_finding_a_log_counts_no_rows(repo: Path, dex, monkeypatch):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    def counted(self, identifier):
        raise AssertionError(f"{identifier} was counted")

    monkeypatch.setattr(DuckDBAdapter, "table_metadata", counted)
    assert len(_blocks(dex("explore", "inventory"))) == len(layout.CONTRACTS)


def test_a_table_of_another_database_is_another_table(repo: Path, dex):
    _add_stream(repo, hour=5, table="elsewhere.raw_shop.deals")
    block = _blocks(dex("explore", "inventory"))["raw_shop.deals"]
    assert block["reason_code"] == "stream_not_in_ledger"


def test_nothing_is_relied_on_in_a_ledger_cut_short(repo: Path, dex, monkeypatch):
    # `crm` has one stream and is read whole; `shop` has five.
    monkeypatch.setattr(landed_logs, "MAX_STREAMS", 2)
    blocks = _blocks(dex("explore", "inventory"))
    assert blocks.pop("raw_crm.notes")["contract"] == "known"
    assert {b.get("reason_code") for b in blocks.values()} == {"ledger_too_large"}


def test_the_map_hands_back_what_it_learned(repo: Path, dex):
    dex("explore", "map")
    _add_stream(repo, hour=5, delete_rule="tombstone")
    with DexEngine(repo_root=str(repo)) as engine:
        full = {log.identifier: log for log in engine.map().cache.recognized_logs}
        assert full["shop.raw_shop.deals"].deletes == "tombstone"
        bare = engine.map(result_mode="values_free").cache.recognized_logs
    assert len(bare) == len(full) and not any(log.stream for log in bare)


def _kept(repo: Path) -> dict:
    cache = json.loads((repo / ".dex" / "cache.json").read_text())
    [log] = [
        x for x in cache["recognized_logs"] if x["identifier"] == "shop.raw_shop.deals"
    ]
    return log


def test_a_values_free_run_that_sees_a_path_change_drops_the_old_one(repo, dex):
    dex("explore", "map")
    changed = '{"by":"cursor","path":"changed_at","type":"timestamp"}'
    _add_stream(repo, hour=5, order_rule=changed)
    dex("explore", "map", "--values-free")
    assert _kept(repo)["order_path"] is None and _kept(repo)["values_withheld"]
    dex("explore", "map")
    assert _kept(repo)["order_path"] == "changed_at"


def test_an_older_read_does_not_replace_a_newer_one(repo: Path, dex):
    dex("explore", "map")
    path = repo / ".dex" / "cache.json"
    cache = json.loads(path.read_text())
    for log in cache["recognized_logs"]:
        log |= {"read_at": "2999-01-01T00:00:00+00:00", "deletes": "none"}
    path.write_text(json.dumps(cache))
    dex("explore", "map")
    assert _kept(repo)["deletes"] == "none"


def test_a_contract_read_again_unchanged_is_as_recent_as_the_read(repo, dex):
    dex("explore", "map")
    path = repo / ".dex" / "cache.json"
    cache = json.loads(path.read_text())
    for log in cache["recognized_logs"]:
        log["read_at"] = "2020-01-01T00:00:00+00:00"
    path.write_text(json.dumps(cache))
    dex("explore", "map")
    assert _kept(repo)["read_at"] > "2026" and _kept(repo)["stream"] == "shop.deals"


def test_two_columns_that_differ_by_case_are_two(repo: Path):
    from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

    names = [*(name for name, _type in layout.LOG), "_DEX_KEY"]
    columns = [ColumnMeta(n, "text", True, i) for i, n in enumerate(names)]

    class Adapter:
        def table_metadata(self, identifier):
            meta = ObjectMeta(identifier, "table", "s", "t", None, None, len(names))
            return meta, columns

    assert landed_logs.find_logs(Adapter(), ["s.t"]) == []
    columns.pop()
    assert landed_logs.find_logs(Adapter(), ["s.t"]) == ["s.t"]


def test_a_narrower_scope_takes_back_no_contract(repo: Path):
    import types

    from exmergo_dex_core.cache import DexCache
    from exmergo_dex_core.explore.commands import _RawLogs
    from exmergo_dex_core.project_definitions import ProjectDefinitions

    logs = ["shop.raw_shop.deals"]
    with DexEngine(repo_root=str(repo)) as engine:
        engine.map()
        held = engine.store.load_cache()

        def keep(scopes: list[str] | None) -> dict:
            seen = types.SimpleNamespace(
                config=engine.config, repo_root=None, scopes=scopes
            )
            found = _RawLogs(
                seen, engine._adapter("explore map"), ProjectDefinitions(), logs
            )
            now = layout_now()
            kept = found.keep(engine.store, now, held, values_free=False)
            return {log.identifier: log.known for log in kept}

        assert isinstance(held, DexCache)
        assert keep(["raw_shop"])["shop.raw_shop.deals"] is True
        # In scope and gone is gone.
        engine.store.save_cache(held, now=layout_now())
        assert keep(["raw_shop", "shop_log"])["shop.raw_shop.deals"] is False
        engine.store.save_cache(held, now=layout_now())
        assert keep(None)["shop.raw_shop.deals"] is False


def layout_now():
    from datetime import UTC, datetime

    return datetime.now(UTC)


def test_a_read_over_the_ceiling_never_costs_the_inventory(billed, monkeypatch):
    from exmergo_dex_core import command_args
    from exmergo_dex_core.guards.cost_guard import OverCeilingError

    def refuse(*args, **kwargs):
        raise OverCeilingError("20 MB is over the ceiling")

    monkeypatch.setattr(command_args, "confirmation_request", refuse)
    done = billed(lambda e: e.inventory())
    assert len(done.objects) == 4 and done.pending_offer is None
    assert _only(done)["reason_code"] == "budget_exhausted"
    assert any("over the ceiling" in note for note in done.notes)


def test_a_warehouse_with_no_log_is_listed_as_before(billed):
    billed.client.query_calls.clear()
    data = to_envelope(billed(lambda e: e.profile("runs"), confirm=True)).data
    assert "raw_log" not in data["datasets"][0]
    assert not any("dex_rank" in sql for sql in _executed(billed.client))
