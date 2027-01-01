"""Live explore against public BigQuery data: free inventory, the confirm
handshake with a real dry-run estimate, the over-ceiling refusal (free), a
firewalled query, temporal continuity over a DATETIME column, and key value
shapes, and the shape of a JSON column. Reads bigquery-public-data plus four tiny
tables this suite writes
into the scratch dataset; bills to the test project; every scan is capped by
the suite's byte ceiling."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from explore.json_shape_conformance import CASES as SHAPE_CASES
from explore.json_shape_conformance import assert_case as assert_shape_case

from exmergo_dex_core.cache import ColumnProfile, Dataset, DexCache
from exmergo_dex_core.storage import FilesystemStore

from .conftest import MAX_BYTES, assert_ok
from .test_bigquery_connect import run_cli, seed_repo

pytestmark = [pytest.mark.integration, pytest.mark.bigquery]

SHAKESPEARE = "bigquery-public-data.samples.shakespeare"
# A deliberately large table (tens of GB): its dry-run estimate must blow any
# sane test budget, proving the refusal live at zero cost.
WIKIPEDIA = "bigquery-public-data.samples.wikipedia"
CONTINUITY_TABLE = "dex_temporal_continuity"


def test_inventory_is_free_and_ranked(tmp_path: Path, capsys, bq_project: str):
    seed_repo(tmp_path, bq_project)
    rc, envelope = run_cli(
        ["--repo-root", str(tmp_path), "explore", "inventory", "--rank"], capsys
    )
    assert_ok(rc, envelope)
    identifiers = {o["identifier"] for o in envelope["data"]["objects"]}
    assert SHAKESPEARE in identifiers
    assert envelope["cost"]["paradigm"] == "bytes_scanned"
    assert envelope["cost"]["estimate"] in (0.0, None)


def test_profile_handshake_then_confirmed_run(tmp_path: Path, capsys, bq_project: str):
    seed_repo(tmp_path, bq_project)
    root = str(tmp_path)

    rc, first = run_cli(
        ["--repo-root", root, "explore", "profile", "shakespeare"], capsys
    )
    assert rc == 0
    assert first["status"] == "needs_confirmation"
    estimate = first["cost"]["estimate"]
    assert 0 < estimate <= MAX_BYTES, "shakespeare is a few MB"
    assert first["data"]["per_table_bytes"][SHAKESPEARE] == estimate

    rc, second = run_cli(
        [
            "--repo-root",
            root,
            "explore",
            "profile",
            "shakespeare",
            "--confirm",
            "--budget",
            str(MAX_BYTES),
            # This test wants the real schema profiling found, not the
            # finding-only default summary (#288): none of Shakespeare's four
            # columns carries a PII flag, a null fraction, key membership, or
            # a data-quality note, so the default summary would elide all of
            # them rather than the one this assertion used to catch missing.
            "--columns",
            "all",
        ],
        capsys,
    )
    assert rc == 0, second
    assert second["status"] == "ok"
    dataset = second["data"]["datasets"][0]
    assert dataset["identifier"] == SHAKESPEARE
    columns = {c["name"] for c in dataset["columns"]}
    assert {"word", "word_count", "corpus", "corpus_date"} <= columns
    # The estimate the agent confirmed is what the envelope reports; actual
    # spend (cache hits can make it 0) is in data.spend and the ledger.
    assert second["cost"]["estimate"] == estimate
    spend = second["data"]["spend"]
    assert spend["bytes_billed"] <= MAX_BYTES
    ledger = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    assert ledger, "billed commands always leave a ledger entry"


def test_over_ceiling_refusal_is_live_and_free(tmp_path: Path, capsys, bq_project: str):
    seed_repo(tmp_path, bq_project)
    rc, envelope = run_cli(
        [
            "--repo-root",
            str(tmp_path),
            "explore",
            "profile",
            "wikipedia",
            "--confirm",
            "--budget",
            "1000",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "ceiling" in envelope["errors"][0]
    # Refused at the dry-run stage: no ledger, no spend.
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_a_host_cap_binds_over_a_generous_budget_live(
    tmp_path: Path, capsys, monkeypatch, bq_project: str
):
    """#787: a declined cumulative ceiling and a generous --budget still meet
    the host's cap, refused at the dry-run stage with nothing billed."""

    seed_repo(tmp_path, bq_project)
    monkeypatch.setenv("DEX_SESSION_CEILING_CAP", "1000")
    rc, envelope = run_cli(
        [
            "--repo-root",
            str(tmp_path),
            "explore",
            "profile",
            "wikipedia",
            "--confirm",
            "--budget",
            "100000000000",
        ],
        capsys,
    )
    assert rc == 1
    assert "DEX_SESSION_CEILING_CAP=1000" in envelope["errors"][0]
    assert envelope["data"]["session_ceiling_cap"]["unit"] == "bytes"
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_firewalled_query_round_trip(tmp_path: Path, capsys, bq_project: str):
    seed_repo(tmp_path, bq_project)
    # The firewall's PII policy is computed from the cache; seed it directly
    # (the cache is a non-canonical artifact) so this test scans once, not twice.
    FilesystemStore(tmp_path).save_cache(
        DexCache(
            datasets=[
                Dataset(
                    identifier=SHAKESPEARE,
                    columns=[
                        ColumnProfile(name="word", data_type="STRING"),
                        ColumnProfile(name="word_count", data_type="INT64"),
                        ColumnProfile(name="corpus", data_type="STRING"),
                        ColumnProfile(name="corpus_date", data_type="INT64"),
                    ],
                )
            ]
        )
    )
    # Agent-shaped SQL over a fixed public table; the engine's query firewall
    # is exactly the layer under test here.
    sql = (
        "SELECT corpus, SUM(word_count) AS words "  # noqa: S608
        f"FROM `{'`.`'.join(SHAKESPEARE.split('.'))}` "
        "GROUP BY corpus ORDER BY words DESC LIMIT 5"
    )
    root = str(tmp_path)

    rc, first = run_cli(["--repo-root", root, "explore", "query", sql], capsys)
    assert rc == 0
    assert first["status"] == "needs_confirmation"

    rc, second = run_cli(
        [
            "--repo-root",
            root,
            "explore",
            "query",
            sql,
            "--confirm",
            "--budget",
            str(MAX_BYTES),
        ],
        capsys,
    )
    assert rc == 0, second
    assert second["status"] == "ok"
    assert second["data"]["columns"] == ["corpus", "words"]
    assert len(second["data"]["cells"]) == 5
    decisions = [
        json.loads(line)["decision"]
        for line in (tmp_path / ".dex" / "queries.jsonl").read_text().splitlines()
    ]
    assert decisions == ["needs_confirmation", "allowed"]


def test_unnest_of_a_function_derived_array_runs_live(
    tmp_path: Path, capsys, bq_project: str
):
    # The FROM-clause UNNEST the firewall now admits, exercised end to end on
    # BigQuery. The array derives from an allowlisted JSON function over a
    # literal, so the probe scans zero table bytes; a real column works the
    # same way (the unit suite covers taint inheritance).
    seed_repo(tmp_path, bq_project)
    FilesystemStore(tmp_path).save_cache(DexCache(datasets=[]))
    root = str(tmp_path)

    sql = 'SELECT k FROM UNNEST(JSON_EXTRACT_ARRAY(\'["x","y","z"]\')) AS k'
    rc, envelope = run_cli(
        [
            "--repo-root",
            root,
            "explore",
            "query",
            sql,
            "--confirm",
            "--budget",
            str(MAX_BYTES),
        ],
        capsys,
    )
    assert_ok(rc, envelope)
    assert envelope["data"]["row_count"] == 3

    # The smuggle shape is refused statically, before any job is created.
    bad = f"SELECT k FROM UNNEST((SELECT ARRAY_AGG(word) FROM `{SHAKESPEARE}`)) AS k"  # noqa:S608
    rc, envelope = run_cli(
        [
            "--repo-root",
            root,
            "explore",
            "query",
            bad,
            "--confirm",
            "--budget",
            str(MAX_BYTES),
        ],
        capsys,
    )
    assert rc == 1
    assert "query refused" in envelope["errors"][0]


# --- temporal continuity over a written fixture (the one shape public data lacks) -----


@pytest.fixture
def bq_continuity_table(bq_project: str, bq_scratch_dataset: str):
    """One tiny table in the scratch dataset carrying a known hole at both
    grains, because no public dataset offers a DATETIME column with a hole
    whose size this suite can state.

    Forty-eight rows are generated and three are dropped, leaving 45.
    ``occurred_at`` advances one day per row from 2024-03-01, ``recorded_at``
    one hour per row from 2024-03-01 00:30 (never midnight, so the column is
    not day-aligned and hour is the grain the engine reports). The three
    dropped rows are a 3-day hole in one column and a 3-hour hole in the
    other; four later rows keep their date but carry a NULL ``recorded_at``,
    so the hour grain has a second, wider hole of 4 that the day grain does
    not. The two grains therefore report different numbers, and hour
    statistics that were really the day column's would not pass.

    Written and dropped by this fixture: the CI principal holds dataEditor on
    the scratch dataset and nowhere else, and its table TTL is the backstop for
    a crashed run.
    """

    from google.cloud import bigquery

    identifier = f"{bq_project}.{bq_scratch_dataset}.{CONTINUITY_TABLE}"
    client = bigquery.Client(project=bq_project)
    try:
        # DDL over generated literals: no table is read, so this scans nothing.
        client.query(
            f"CREATE OR REPLACE TABLE `{identifier}` AS SELECT "  # noqa: S608
            "DATE_ADD(DATE '2024-03-01', INTERVAL i DAY) AS occurred_at, "
            "IF(i BETWEEN 20 AND 23, NULL, DATETIME_ADD("
            "DATETIME '2024-03-01 00:30:00', INTERVAL i HOUR)) AS recorded_at "
            "FROM UNNEST(GENERATE_ARRAY(0, 47)) AS i "
            "WHERE i NOT IN (10, 11, 12)"
        ).result()
        yield identifier
    finally:
        client.delete_table(identifier, not_found_ok=True)
        client.close()


def test_temporal_continuity_reports_the_seeded_hour_grain_hole(
    tmp_path: Path,
    capsys,
    bq_project: str,
    bq_scratch_dataset: str,
    bq_continuity_table: str,
):
    """The hazard that reads as a clean result rather than a missing one.

    ``DATETIME`` contains the substring DATE and not TIMESTAMP, so the shared
    date-only check claimed it and every DATETIME column on BigQuery reported
    day and month continuity while silently never reporting an hour gap. This
    is BigQuery's own end-to-end proof that the hour grain is computed and
    correct, the assertion the ClickHouse suite already carries for
    ``DateTime`` and the connector that held the bug longest lacked.

    It also pins the other direction: a bare ``DATE`` column must still skip
    the hour grain, because ``DATE_TRUNC`` is the one truncation function
    BigQuery gives no HOUR unit, and asking for one is an error, not a wrong
    number.
    """

    seed_repo(tmp_path, bq_project, datasets=[f"{bq_project}.{bq_scratch_dataset}"])
    rc, envelope = run_cli(
        [
            "--repo-root",
            str(tmp_path),
            "explore",
            "profile",
            CONTINUITY_TABLE,
            "--confirm",
            "--budget",
            str(MAX_BYTES),
        ],
        capsys,
    )
    assert_ok(rc, envelope)
    dataset = envelope["data"]["datasets"][0]
    assert dataset["identifier"] == bq_continuity_table
    columns = {c["name"]: c for c in dataset["columns"]}

    recorded = columns["recorded_at"]
    assert recorded["data_type"] == "DATETIME"
    assert recorded["temporal_granularity"] == "hour", (
        "a granularity of day here means the date-only check claimed DATETIME "
        "again: the hour grain was never computed and its absence reads clean"
    )
    assert recorded["temporal_span"] == 48
    assert recorded["temporal_distinct_periods"] == 41
    assert recorded["temporal_missing_periods"] == 7
    assert recorded["temporal_largest_gap"] == 4

    occurred = columns["occurred_at"]
    assert occurred["data_type"] == "DATE"
    assert occurred["temporal_granularity"] == "day"
    assert occurred["temporal_span"] == 48
    assert occurred["temporal_distinct_periods"] == 45
    assert occurred["temporal_missing_periods"] == 3
    assert occurred["temporal_largest_gap"] == 3


# --- key value shapes over written fixtures -------------------------------------------

KEY_SHAPE_GEO = "dex_key_shape_geo"
KEY_SHAPE_SKUS = "dex_key_shape_skus"
# Five of the twenty (25% of rows) are spelt in the letters A to F only.
KEY_SHAPE_COUNTRIES = "AD BE CA DE EC US GB FR IT JP NL NO SE PL PT IN MX ZA KR NZ"


@pytest.fixture
def bq_key_shape_tables(bq_project: str, bq_scratch_dataset: str):
    """Two tiny tables for the key value-shape check, one per direction.

    ``dex_key_shape_geo`` is keyed by ``(day, country)`` over two-letter
    country codes, a fifth of them spelt only in A to F, so it must stay
    silent (#481). ``dex_key_shape_skus`` is the merged-catalogue key: 270
    numeric ids and 30 md5 hashes, so it must still report both shapes.

    Written and dropped by this fixture, under the same scratch-dataset rules
    as ``bq_continuity_table``.
    """

    from google.cloud import bigquery

    geo = f"{bq_project}.{bq_scratch_dataset}.{KEY_SHAPE_GEO}"
    skus = f"{bq_project}.{bq_scratch_dataset}.{KEY_SHAPE_SKUS}"
    codes = ", ".join(f"'{c}'" for c in KEY_SHAPE_COUNTRIES.split())
    client = bigquery.Client(project=bq_project)
    try:
        # DDL over generated literals: no table is read, so this scans nothing.
        client.query(
            f"CREATE OR REPLACE TABLE `{geo}` AS SELECT "  # noqa: S608
            "DATE_ADD(DATE '2026-09-01', INTERVAL d DAY) AS day, country "
            f"FROM UNNEST(GENERATE_ARRAY(0, 9)) AS d, UNNEST([{codes}]) AS country"
        ).result()
        client.query(
            f"CREATE OR REPLACE TABLE `{skus}` AS SELECT "  # noqa: S608
            "i AS product_id, IF(i <= 270, CAST(400000 + i AS STRING), "
            "TO_HEX(MD5(CONCAT('catalog-merge-', CAST(i AS STRING))))) AS sku "
            "FROM UNNEST(GENERATE_ARRAY(1, 300)) AS i"
        ).result()
        yield geo, skus
    finally:
        client.delete_table(geo, not_found_ok=True)
        client.delete_table(skus, not_found_ok=True)
        client.close()


def test_key_value_shapes_ignore_short_codes_and_still_catch_mixed_ids(
    tmp_path: Path,
    capsys,
    bq_project: str,
    bq_scratch_dataset: str,
    bq_key_shape_tables: tuple[str, str],
):
    """The key-shape check's regexes run inside BigQuery, so this is the only
    place their reading of the shared patterns is proven: a country-code key
    is one shape here, and a numeric key with md5 hashes merged into it is
    two, with the cast warning."""

    seed_repo(tmp_path, bq_project, datasets=[f"{bq_project}.{bq_scratch_dataset}"])
    datasets: dict[str, dict] = {}
    for table in (KEY_SHAPE_GEO, KEY_SHAPE_SKUS):
        rc, envelope = run_cli(
            [
                "--repo-root",
                str(tmp_path),
                "explore",
                "profile",
                table,
                "--confirm",
                "--budget",
                str(MAX_BYTES),
            ],
            capsys,
        )
        assert_ok(rc, envelope)
        (datasets[table],) = envelope["data"]["datasets"]

    geo = datasets[KEY_SHAPE_GEO]
    # The country column is a key member, so the check did look at it.
    assert set(geo["grain"]) == {"day", "country"}, geo["key_evidence"]
    geo_notes = " ".join(geo["data_quality"])
    assert "mixes value shapes" not in geo_notes, geo_notes
    sku_notes = " ".join(datasets[KEY_SHAPE_SKUS]["data_quality"])
    assert "sku is a candidate key but mixes value shapes" in sku_notes, sku_notes
    assert "90% numeric, 10% 32-character hexadecimal (md5-shaped)" in sku_notes
    assert "casting to a number or comparing numerically" in sku_notes


# --- scope resolution against the live project (free: metadata GET, no query) ---------


def test_a_bogus_scope_is_refused_for_free(tmp_path: Path, capsys, bq_project):
    """The cost-safety bug: a scope that resolves to nothing used to reach
    list_tables and die on a raw google NotFound, naming neither the fix nor the
    datasets that do exist."""

    seed_repo(tmp_path, bq_project, datasets=["__no_such_dataset__"])
    rc, envelope = run_cli(["--repo-root", str(tmp_path), "connect", "test"], capsys)
    assert rc == 1
    assert envelope["status"] == "error"
    error = envelope["errors"][0]
    assert "__no_such_dataset__" in error
    assert "[from bigquery.datasets in .dex/config.yml]" in error
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_scope_cannot_widen_the_committed_allowlist_live(
    tmp_path: Path, capsys, bq_project
):
    seed_repo(tmp_path, bq_project, datasets=["bigquery-public-data.samples"])
    rc, envelope = run_cli(
        [
            "--repo-root",
            str(tmp_path),
            "explore",
            "map",
            "--scope",
            "bigquery-public-data.austin_bikeshare",
        ],
        capsys,
    )
    assert rc == 1
    assert "never widens" in envelope["errors"][0]
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_verify_codes_identifies_public_table(tmp_path: Path, bq_project: str):
    """Use a pinned artifact and a public dataset outside the writable project."""
    import yaml

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.verify_claims import Cadence, verify_claims

    from .conftest import integration_budget

    dataset = "bigquery-public-data.thelook_ecommerce"
    name = "distribution_centers"
    seed_repo(tmp_path, bq_project, [dataset])
    config = tmp_path / ".dex" / "config.yml"
    settings = yaml.safe_load(config.read_text())
    settings["budget"] = integration_budget(MAX_BYTES)
    config.write_text(yaml.safe_dump(settings))
    (tmp_path / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    artifacts = tmp_path / "invocation"
    artifacts.mkdir()
    manifest = {
        "metadata": {"project_name": "shop"},
        "nodes": {
            f"model.shop.{name}": {
                "name": name,
                "resource_type": "model",
                "package_name": "shop",
                "relation_name": f"`{dataset}.{name}`",
                "config": {"materialized": "table", "meta": {"dex": {"grain": ["id"]}}},
            }
        },
    }
    (artifacts / "manifest.json").write_text(json.dumps(manifest))
    claims = verify_claims(manifest)
    for cadence in Cadence:
        engine = DexEngine.from_repo(
            tmp_path, result_mode="values_free", confirmed=True
        )
        entries = engine.verify_codes(claims, cadence=cadence, artifacts=artifacts)
        assert entries
        for entry in entries:
            assert entry.status == "passed", entry.reason
            assert entry.relation == f"{dataset}.{name}"


# --- the shape of a JSON column --------------------------------------------------

SHAPE_TABLE = "dex_explore_json_shape"


@pytest.fixture
def bq_shape_table(bq_project: str, bq_scratch_dataset: str):
    """Every shared shape case in one scratch table, as text and as native JSON.

    One table rather than one per case, since a case is one statement and each would
    otherwise wait on its own DDL. Written from query parameters, so nothing is
    scanned, and dropped here; the scratch dataset's table TTL is the backstop.
    """

    from google.cloud import bigquery

    identifier = f"{bq_project}.{bq_scratch_dataset}.{SHAPE_TABLE}"
    rows = [(case.name, text) for case in SHAPE_CASES for text in case.rows]
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ArrayQueryParameter("names", "STRING", [n for n, _ in rows]),
            bigquery.ArrayQueryParameter("texts", "STRING", [t or "" for _, t in rows]),
            bigquery.ArrayQueryParameter("nulls", "BOOL", [t is None for _, t in rows]),
        ]
    )
    client = bigquery.Client(project=bq_project)
    names = {case.name: case.name.replace("-", "_") for case in SHAPE_CASES}
    try:
        client.query(
            f"CREATE OR REPLACE TABLE `{identifier}` AS "  # noqa: S608
            "SELECT name, IF(@nulls[OFFSET(i)], NULL, @texts[OFFSET(i)]) AS payload "
            "FROM UNNEST(@names) AS name WITH OFFSET AS i",
            job_config=config,
        ).result()
        views = [
            client.query(
                f"CREATE OR REPLACE VIEW `{identifier}_{suffix}` AS "  # noqa: S608
                "SELECT payload, SAFE.PARSE_JSON(payload, wide_number_mode => 'round') "
                f"AS document FROM `{identifier}` WHERE name = '{name}'"
            )
            for name, suffix in names.items()
        ]
        for view in views:
            view.result()
        yield {name: f"{identifier}_{suffix}" for name, suffix in names.items()}
    finally:
        for suffix in names.values():
            client.delete_table(f"{identifier}_{suffix}", not_found_ok=True)
        client.delete_table(identifier, not_found_ok=True)
        client.close()


def test_shape_answers_every_shared_case(
    bq_project: str, bq_scratch_dataset: str, bq_shape_table: dict[str, str]
):
    """The unit suite cannot see this: its fake never runs SQL, so the BigQuery walk,
    its key quoting and its number handling are only proven here."""

    from exmergo_dex_core.config import BigQueryTarget, DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.results import to_envelope
    from exmergo_dex_core.storage import MemoryStore

    engine = DexEngine(
        connector="bigquery",
        config=DexConfig(
            connector="bigquery",
            bigquery=BigQueryTarget(
                project=bq_project, datasets=[f"{bq_project}.{bq_scratch_dataset}"]
            ),
        ),
        store=MemoryStore(),
        confirmed=True,
        budget=float(MAX_BYTES),
        result_mode="values_free",
    )

    def shape(case, column: str) -> dict:
        relation = bq_shape_table[case.name]
        return to_envelope(engine.shape(relation, column=column, **case.options)).data

    for case in SHAPE_CASES:
        data = shape(case, "payload")
        assert_shape_case(case, data)
        assert data["result_mode"] == "values_free"
    # A native JSON column takes the other half of the statement: nothing to parse.
    native = next(c for c in SHAPE_CASES if c.name == "map-inside-a-map")
    assert_shape_case(native, shape(native, "document"))


def test_a_declared_raw_log_is_judged_by_its_own_loads(
    tmp_path: Path, bq_project: str, bq_scratch_dataset: str
):
    """The unit suite's fake never runs SQL, so the loads statement, its literals and
    its clock are only proven here, with what the call billed read back."""

    from google.cloud import bigquery

    from exmergo_dex_core.config import BigQueryTarget, Budget, DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore
    from exmergo_dex_core.verify_claims import Cadence, raw_log_claims

    prefix = "dex_it_raw_log"
    dataset = f"{bq_project}.{bq_scratch_dataset}"

    def source(table: str, declared: dict | None = None) -> dict:
        relation = f"`{bq_project}`.`{bq_scratch_dataset}`.`{prefix}_{table}`"
        return {
            "source_name": "raw",
            "name": table,
            "package_name": "shop",
            "resource_type": "source",
            "relation_name": relation,
            "meta": {"dex": {"raw_log": declared}} if declared else {},
        }

    def declared(stream: str) -> dict:
        return {
            "key": "record_key",
            "order": ["seen_at"],
            "load": "run_id",
            "loads": {
                "relation": "source('raw', 'runs')",
                "id": "run_id",
                "match": {"stream": [stream, "it's \\ odd"]},
                "started_at": "started_at",
                "complete": {"event": "committed", "complete": True},
            },
            "deletes": "none",
            "freshness": {"max_lag": "26h"},
        }

    manifest = {
        "metadata": {"project_name": "shop"},
        "nodes": {},
        "sources": {
            "source.shop.raw.orders": source("orders", declared("orders")),
            "source.shop.raw.items": source("items", declared("items")),
            "source.shop.raw.runs": source("runs"),
        },
    }
    (tmp_path / "target").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    (tmp_path / "target" / "manifest.json").write_text(json.dumps(manifest))
    client = bigquery.Client(project=bq_project)
    try:
        for name, body in {
            "orders": "SELECT 'k' AS record_key, CURRENT_TIMESTAMP() AS seen_at, "
            "'r' AS run_id FROM UNNEST([1, 2])",
            "items": "SELECT CAST(NULL AS STRING) AS record_key, "
            "CURRENT_TIMESTAMP() AS seen_at, 'r' AS run_id",
            "runs": "SELECT * FROM UNNEST(ARRAY<STRUCT<run_id STRING, stream STRING, "
            "event STRING, started_at TIMESTAMP, complete BOOL>>["
            "('r1', 'orders', 'committed', TIMESTAMP_SUB(CURRENT_TIMESTAMP(), "
            "INTERVAL 25 HOUR), TRUE), "
            "('r2', 'items', 'committed', TIMESTAMP_SUB(CURRENT_TIMESTAMP(), "
            "INTERVAL 27 HOUR), TRUE), "
            "('r3', 'items', 'failed', CURRENT_TIMESTAMP(), NULL)])",
        }.items():
            client.query(
                f"CREATE OR REPLACE TABLE `{dataset}.{prefix}_{name}` AS {body}"
            ).result()
        engine = DexEngine(
            connector="bigquery",
            repo_root=str(tmp_path),
            config=DexConfig(
                connector="bigquery",
                bigquery=BigQueryTarget(project=bq_project, datasets=[dataset]),
                budget=Budget(ceiling=MAX_BYTES, session_ceiling_declined=True),
            ),
            store=FilesystemStore(tmp_path),
            confirmed=True,
            result_mode="values_free",
        )
        entries = {
            (entry.model, entry.kind.value): entry
            for entry in engine.verify_codes(
                raw_log_claims(manifest), cadence=Cadence.SCHEDULED
            )
        }
        spend = engine.settled_spend()
    finally:
        for name in ("orders", "items", "runs"):
            client.delete_table(f"{dataset}.{prefix}_{name}", not_found_ok=True)
        client.close()

    assert {
        key: (entry.status.value, entry.reason) for key, entry in entries.items()
    } == {
        ("raw.orders", "raw_log"): ("passed", None),
        ("raw.orders", "load_freshness"): ("passed", None),
        ("raw.items", "raw_log"): ("failed", None),
        ("raw.items", "load_freshness"): ("failed", None),
    }
    [stale] = entries["raw.items", "load_freshness"].findings
    assert (stale.code, stale.reason) == ("raw_log_load_stale", "older_than_limit")
    assert spend is not None and spend["bytes_billed"] > 0


def test_a_raw_log_is_recognized_by_its_names_and_read_from_its_ledger(
    tmp_path: Path, bq_project: str, bq_scratch_dataset: str
):
    """The ledger's statement, its clock and its price against the real thing (#2114):
    what the offer quotes is what the read bills, and the log itself is never read."""

    import landed_layout as layout
    from google.cloud import bigquery

    from exmergo_dex_core.config import BigQueryTarget, Budget, DexConfig
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    dataset = f"{bq_project}.{bq_scratch_dataset}"
    types = {"text": "STRING", "timestamp": "TIMESTAMP"}
    types |= {"integer": "INT64", "boolean": "BOOL"}
    logs, ledger = layout.tables("shop", lambda table: f"{dataset}.dex_it_{table}")
    held = {"dex_it_deals": logs["deals"], **ledger}

    def inventory(*, confirmed: bool):
        engine = DexEngine(
            connector="bigquery",
            repo_root=str(tmp_path),
            config=DexConfig(
                connector="bigquery",
                bigquery=BigQueryTarget(project=bq_project, datasets=[dataset]),
                budget=Budget(ceiling=MAX_BYTES, session_ceiling_declined=True),
            ),
            store=FilesystemStore(tmp_path),
            confirmed=confirmed,
        )
        result = engine.inventory()
        [block] = [
            o.raw_log for o in result.objects if o.identifier.endswith(".dex_it_deals")
        ]
        return result, block

    client = bigquery.Client(project=bq_project)
    try:
        for name, (columns, rows) in held.items():
            client.delete_table(f"{dataset}.{name}", not_found_ok=True)
            for sql in layout.statements(
                f"`{dataset}.{name}`", columns, rows, types, "`"
            ):
                client.query(sql).result()
        offered, unread = inventory(confirmed=False)
        paid, block = inventory(confirmed=True)
    finally:
        for name in held:
            client.delete_table(f"{dataset}.{name}", not_found_ok=True)
        client.close()

    assert unread["reason_code"] == "not_confirmed"
    assert offered.pending_offer is not None and paid.spend is not None
    quoted = offered.pending_offer.data["estimated_bytes"]
    assert paid.spend["bytes_billed"] == quoted
    assert block["stream"] == "shop.deals" and block["deletes"] == "absent_from_full"
    assert block["latest_complete_load"]["complete_loads"] == 2
    assert block["latest_complete_load"]["age_seconds"] > 0


# --- the drift of a JSON column's shape (#2111) ----------------------------------

DRIFT_TABLE = "dex_maintain_json_shape"


@pytest.fixture
def bq_payload_log(bq_project: str, bq_scratch_dataset: str):
    """A function that appends documents to a scratch log. Written from query
    parameters, so nothing is scanned."""

    from google.cloud import bigquery

    identifier = f"{bq_project}.{bq_scratch_dataset}.{DRIFT_TABLE}"
    client = bigquery.Client(project=bq_project)

    def land(documents: list[dict], *, first: bool = False) -> None:
        texts = [json.dumps(d) for d in documents]
        config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("texts", "STRING", texts)]
        )
        verb = "CREATE OR REPLACE TABLE" if first else "INSERT INTO"
        tail = "AS" if first else "(id, payload)"
        client.query(
            f"{verb} `{identifier}` {tail} "  # noqa: S608
            "SELECT i AS id, payload FROM UNNEST(@texts) AS payload WITH OFFSET AS i",
            job_config=config,
        ).result()

    try:
        yield land
    finally:
        client.delete_table(identifier, not_found_ok=True)
        client.close()


def test_the_drift_of_a_payload_against_its_pinned_shape(
    tmp_path: Path, bq_project: str, bq_scratch_dataset: str, bq_payload_log
):
    """The unit suite's fake never runs SQL, so a map kept from the baseline and the
    counts the added rows are judged by are only proven here."""

    from exmergo_dex_core.config import BigQueryTarget, DexConfig
    from exmergo_dex_core.engine import DexEngine

    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        "name: shop\nversion: '1'\nprofile: shop\nmodel-paths: [models]\n"
    )
    (tmp_path / "models" / "s.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n"
        f"    schema: {bq_scratch_dataset}\n    tables:\n      - name: {DRIFT_TABLE}\n"
        "        meta: {dex: {raw_log: {key: id, payload: payload, order: [id], "
        "deletes: none}}}\n        columns:\n          - name: payload\n"
        "            meta: {dex: {payload: {map_keys: 6}}}\n"
    )

    def document(i: int, **fields) -> dict:
        tags = {f"tag-{chr(97 + i % 26)}": 1}
        return {"id": i, "amount": i, "plan": "pro", "tags": tags, **fields}

    bq_payload_log([document(i) for i in range(30)], first=True)
    engine = DexEngine(
        connector="bigquery",
        repo_root=str(tmp_path),
        config=DexConfig(
            connector="bigquery",
            bigquery=BigQueryTarget(
                project=bq_project, datasets=[f"{bq_project}.{bq_scratch_dataset}"]
            ),
        ),
        store=FilesystemStore(tmp_path),
        confirmed=True,
        budget=float(4 * MAX_BYTES),
        result_mode="values_free",
    )
    [record] = engine.snapshot().shape_coverage or []
    assert record["status"] == "pinned" and record["scan"]["reads"] == 2
    [shape] = engine.store.load_snapshot().warehouse.shapes
    assert shape.maps == ["$.tags"]

    late = [document(i, amount=str(i), geo={"lat": 1.5}) for i in range(100, 120)]
    for entry in late:
        del entry["plan"]
    bq_payload_log(late)
    result = engine.shape_drift()
    found = {f.data["path"]: (f.code, f.data["basis"]) for f in result.findings}
    assert found == {
        "$.amount": ("payload_path_retyped", "column"),
        "$.geo": ("payload_path_added", "column"),
        "$.plan": ("payload_path_dropped", "added_rows"),
    }
    [record] = result.shape_coverage or []
    assert record["scan"]["reads"] == 1

    [plan] = [f for f in result.findings if f.data["path"] == "$.plan"]
    engine.snapshot(findings=[plan.finding_id])
    left = {f.data["path"] for f in engine.shape_drift().findings}
    assert left == {"$.amount", "$.geo"}
