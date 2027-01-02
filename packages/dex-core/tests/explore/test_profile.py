"""PII detection and profile-level interpretation (grain and data-quality notes).

The fixtures mirror the shapes that produced false negatives in the field: an
Airbnb-style raw export with bare `NAME`, `REVIEWER_NAME`, and free-text
`COMMENTS` columns, and a non-unique `ID` on an un-deduplicated snapshot feed.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from exmergo_dex_core.cache import (
    ColumnProfile,
    Dataset,
    DexCache,
    PIICategory,
    Relationship,
)
from exmergo_dex_core.cli import main
from exmergo_dex_core.config import DexConfig, save_config
from exmergo_dex_core.explore.profile import detect_pii, is_min_max_safe, profile
from exmergo_dex_core.progress import PROGRESS_FIRST_AFTER, ProgressReporter
from exmergo_dex_core.storage import FilesystemStore


def _run(argv: list[str], capsys) -> dict:
    rc = main(argv)
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0, payload
    assert payload["status"] == "ok", payload
    return payload


# --- detect_pii: name patterns ------------------------------------------------


@pytest.mark.parametrize(
    ("column", "data_type", "category"),
    [
        # Exact person tokens, any type, unchanged behavior.
        ("first_name", "VARCHAR", PIICategory.NAME),
        ("surname", "VARCHAR", PIICategory.NAME),
        # The generic `*_name` match keeps flagging what a geography qualifier
        # does not cover: a bare TPC-H `n_name` is ambiguous.
        ("customer_name", "VARCHAR", PIICategory.NAME),
        ("n_name", "VARCHAR", PIICategory.NAME),
        # A city is address data, which no geography qualifier clears.
        ("city_name", "VARCHAR", PIICategory.ADDRESS),
        # A later `name` token still counts when an earlier one is cleared:
        # a qualified `region.customer_name` is a person's name.
        ("region__customer_name", "VARCHAR", PIICategory.NAME),
        ("region_name_customer_name", "VARCHAR", PIICategory.NAME),
        ("dob", "DATE", PIICategory.DOB),
        ("email", "VARCHAR", PIICategory.EMAIL),
        # camelCase matches the same patterns as snake_case.
        ("firstName", "VARCHAR", PIICategory.NAME),
        ("emailAddress", "VARCHAR", PIICategory.EMAIL),
        # Generic name columns: the field false negatives.
        ("NAME", "VARCHAR", PIICategory.NAME),
        ("REVIEWER_NAME", "VARCHAR", PIICategory.NAME),
        ("host_name", "VARCHAR", PIICategory.NAME),
        # Free-text fields reliably carry PII in their values.
        ("COMMENTS", "VARCHAR", PIICategory.FREE_TEXT),
        ("comment", "TEXT", PIICategory.FREE_TEXT),
        ("notes", "VARCHAR", PIICategory.FREE_TEXT),
        ("review_text", "VARCHAR", PIICategory.FREE_TEXT),
        ("feedback", "STRING", PIICategory.FREE_TEXT),
        # Must-not-regress: genuinely sensitive numeric/temporal columns whose
        # category legitimately lives off strings keep flagging (the type gate
        # is per-category impossibility, not blanket).
        ("zip", "INT64", PIICategory.ADDRESS),
        ("ssn", "INT64", PIICategory.GOVERNMENT_ID),
        ("salary", "NUMERIC", PIICategory.FINANCIAL),
        ("latitude", "FLOAT64", PIICategory.LOCATION),
        ("dob", "DATE", PIICategory.DOB),
        ("phone", "INT64", PIICategory.PHONE),
    ],
)
def test_detect_pii_flags(column: str, data_type: str, category: PIICategory):
    flag = detect_pii(column, data_type)
    assert flag is not None, column
    assert flag.category == category
    assert 0 < flag.confidence <= 0.95


@pytest.mark.parametrize(
    ("column", "data_type"),
    [
        # Technical/organizational qualifiers are not person names.
        ("table_name", "VARCHAR"),
        ("column_name", "VARCHAR"),
        ("file_name", "VARCHAR"),
        ("product_name", "VARCHAR"),
        ("model_name", "VARCHAR"),
        # Geography qualifiers name a place, not a person.
        ("nation_name", "VARCHAR"),
        ("country_name", "VARCHAR"),
        ("region_name", "VARCHAR"),
        ("continent_name", "VARCHAR"),
        # The weak patterns are string-only: a numeric `comments` is a count.
        ("comments", "INTEGER"),
        ("name", "INTEGER"),
        # Exact-token categories that cannot hold a value off a string: an
        # integer email/name count is the PII-safe derived replacement.
        ("user_email_count", "INT64"),
        ("email_count", "INTEGER"),
        ("contact_email_flag", "BOOL"),
        ("phone_verified", "BOOLEAN"),
        # Aggregate-suffixed numeric columns are derived statistics even where
        # the category (GOVERNMENT_ID, ADDRESS) still permits a numeric value.
        ("ssn_count", "BIGINT"),
        ("zip_count", "INT64"),
        # Substrings without a word boundary do not over-trigger.
        ("username_hash", "VARCHAR"),
        ("emailable", "BOOLEAN"),
        ("filename", "VARCHAR"),
        ("total", "DECIMAL(10,2)"),
    ],
)
def test_detect_pii_does_not_flag(column: str, data_type: str):
    assert detect_pii(column, data_type) is None, column


@pytest.mark.parametrize(
    "data_type",
    [
        "VARCHAR[]",  # DuckDB
        "text[]",  # Postgres
        "ARRAY<STRING>",  # BigQuery, a REPEATED STRING field
        "ARRAY",  # Snowflake, semi-structured: elements of unknown type
        "STRUCT(a INTEGER)[]",  # elements no type gate can read, so text
    ],
)
def test_a_list_is_screened_by_its_element_type(data_type: str):
    """A list of addresses is as personal as one address (#1246): the type gates
    read the element's type, failing closed to text where it cannot be read."""

    flag = detect_pii("email", data_type)

    assert flag is not None and flag.category is PIICategory.EMAIL
    assert detect_pii("reviewer_name", data_type) is not None


def test_a_list_of_numbers_keeps_the_numeric_type_gates():
    assert detect_pii("email", "BIGINT[]") is None
    assert detect_pii("user_email_count", "ARRAY<INT64>") is None


def test_generic_name_is_weaker_than_exact_person_tokens():
    exact = detect_pii("last_name", "VARCHAR")
    generic = detect_pii("reviewer_name", "VARCHAR")
    free_text = detect_pii("comments", "VARCHAR")
    assert exact.confidence > generic.confidence > free_text.confidence


def test_new_flags_suppress_min_max():
    """Broader detection must tighten the envelope: every newly flagged column
    loses its min/max, same as the exact-token categories always did."""

    for column in ("NAME", "REVIEWER_NAME", "COMMENTS"):
        flag = detect_pii(column, "VARCHAR")
        assert flag is not None
        assert not is_min_max_safe("VARCHAR", flag)


def test_derated_count_column_restores_min_max():
    """The fix must restore min/max, not merely unblock the firewall: an integer
    `_email_count` is unflagged, so its extreme is a plain non-sensitive number."""

    assert detect_pii("user_email_count", "INT64") is None
    assert is_min_max_safe("INT64", detect_pii("user_email_count", "INT64")) is True


def test_snowflake_fixed_type_reads_as_numeric():
    """Snowflake surfaces every integer/NUMBER as FIXED; without this the
    type-aware gates and min/max safety are inert on Snowflake."""

    from exmergo_dex_core.explore.profile import is_numeric_type

    assert is_numeric_type("FIXED") is True


@pytest.mark.parametrize(
    "data_type",
    [
        "ARRAY<INT64>",
        "INTEGER[]",
        "STRUCT<x INT64>",
        "MAP<STRING, INT64>",
        "ARRAY<STRING>",
        "DECIMAL(10,2)[]",
        "NUMERIC(10,2)[]",
        "INTEGER[3]",
        "int4range",
        "numrange",
        "tstzrange",
        "row(x integer)",
        "Tuple(Int64, Int64)",
        "Array(Int64)",
        "Nullable(Array(Int64))",
    ],
)
def test_composite_types_do_not_read_as_numeric(data_type):
    """A list, struct, map, range, row, or tuple spelling is not a scalar
    numeric type, even when an element spelling carries a numeric hint: the
    hint match must not see through the container, nor through a
    ``Nullable(...)`` or ``LowCardinality(...)`` wrapper around one."""

    from exmergo_dex_core.explore.profile import is_numeric_type

    assert is_numeric_type(data_type) is False


@pytest.mark.parametrize(
    "data_type",
    ["DECIMAL(10,2)", "DOUBLE PRECISION", "INT64", "Nullable(Int64)"],
)
def test_scalar_numeric_spellings_still_read_as_numeric(data_type):
    """Parameters, multi-word spellings, and a ``Nullable(...)`` wrapper
    around a scalar are still numeric: only the container is rejected,
    never the scalar underneath it."""

    from exmergo_dex_core.explore.profile import is_numeric_type

    assert is_numeric_type(data_type) is True


@pytest.mark.parametrize(
    "data_type",
    ["int_price_range", "numeric_range", "decimal_price_range"],
)
def test_a_numeric_domain_named_after_a_range_still_reads_as_numeric(data_type):
    """A Postgres domain over a numeric type carries a name the user chose
    (``CREATE DOMAIN int_price_range AS integer``), and the adapter reads
    that name (``format_type``), so the ``RANGE`` suffix alone must not make
    the spelling a container: the number reads behind ``maintain verify``'s
    unit checks, ``explore profile``'s min/max and the clustering verdict
    need the column to still read as a number."""

    from exmergo_dex_core.explore.profile import is_numeric_type

    assert is_numeric_type(data_type) is True


@pytest.mark.parametrize(
    "data_type",
    ["ARRAY<INT64>", "STRUCT<x INT64>", "DECIMAL(10,2)[]", "INTEGER[3]"],
)
def test_composite_types_are_not_min_max_safe(data_type):
    """The profile-side min/max gate shares the flaw: a min/max over an
    array or struct value is not a scalar extreme, so it is not surfaced."""

    assert is_min_max_safe(data_type, None) is False


@pytest.mark.parametrize(
    "data_type",
    ["DATE[]", "TIMESTAMP[]", "ARRAY<DATE>", "ARRAY<TIMESTAMP>", "ARRAY<BOOL>"],
)
def test_temporal_or_boolean_lists_are_not_min_max_safe(data_type):
    """The composite guard in `is_min_max_safe` only matters here: a numeric
    element is already rejected by `is_numeric_type`, and a string element
    carries no temporal or boolean hint, so only a temporal or boolean
    element would read as min/max safe through the hint match without it."""

    assert is_min_max_safe(data_type, None) is False


# --- envelope: the Airbnb-shaped session --------------------------------------


def test_airbnb_pii_columns_are_flagged_with_min_max_suppressed(
    airbnb_duckdb: Path, capsys
):
    payload = _run(
        [
            "explore",
            "profile",
            "RAW_HOSTS",
            "RAW_REVIEWS",
            "--path",
            str(airbnb_duckdb),
        ],
        capsys,
    )
    ds = {d["identifier"].split(".")[-1]: d for d in payload["data"]["datasets"]}
    hosts = {c["name"]: c for c in ds["RAW_HOSTS"]["columns"]}
    reviews = {c["name"]: c for c in ds["RAW_REVIEWS"]["columns"]}

    assert hosts["NAME"]["pii"]["category"] == "name"
    assert reviews["REVIEWER_NAME"]["pii"]["category"] == "name"
    assert reviews["COMMENTS"]["pii"]["category"] == "free_text"
    for col in (hosts["NAME"], reviews["REVIEWER_NAME"], reviews["COMMENTS"]):
        assert col["min_value"] is None and col["max_value"] is None
        # Never a value: a generic name flag adds only the refinement verdict.
        assert set(col["pii"]) <= {"category", "confidence", "refinement"}
    assert set(reviews["COMMENTS"]["pii"]) == {"category", "confidence"}
    assert hosts["NAME"]["pii"]["refinement"] in {
        "person_shape",
        "partial_person_shape",
        "unsettled",
    }


def test_tpch_reference_names_derate_below_threshold_and_person_names_hold(
    tpch_names_duckdb: Path, capsys
):
    """Issue 54's exact shapes: the flag is never removed, but value-shape
    evidence de-rates reference vocabularies (R_NAME, N_NAME) and long labels
    (P_NAME) below the firewall threshold, while full person names corroborate
    up to the exact-token confidence."""

    payload = _run(
        [
            "explore",
            "profile",
            "region",
            "nation",
            "part",
            "hosts",
            "--path",
            str(tpch_names_duckdb),
        ],
        capsys,
    )
    ds = {d["identifier"].split(".")[-1]: d for d in payload["data"]["datasets"]}
    r_name = {c["name"]: c for c in ds["region"]["columns"]}["R_NAME"]
    n_name = {c["name"]: c for c in ds["nation"]["columns"]}["N_NAME"]
    p_name = {c["name"]: c for c in ds["part"]["columns"]}["P_NAME"]
    person = {c["name"]: c for c in ds["hosts"]["columns"]}["name"]

    for col in (r_name, n_name, p_name):
        assert col["pii"]["category"] == "name", "the flag is never removed"
        assert col["pii"]["confidence"] < 0.5
    assert person["pii"]["category"] == "name"
    assert person["pii"]["confidence"] == 0.75, "person shape corroborates"
    # De-rating never weakens min/max suppression: string columns stay hidden.
    for col in (r_name, n_name, p_name, person):
        assert col["min_value"] is None and col["max_value"] is None
        assert set(col["pii"]) == {"category", "confidence", "refinement"}
    # The verdict names the rule that decided each one (#647).
    assert r_name["pii"]["refinement"] == "reference_vocabulary"
    assert p_name["pii"]["refinement"] == "label_text"
    assert person["pii"]["refinement"] == "person_shape"


def test_date_dim_enumerations_derate_below_threshold(date_dim_duckdb: Path, capsys):
    """#167: a weekday-name/month-name column is a closed enumeration, not a
    person, and value-shape profiling must clear it via cardinality since
    neither the all-caps nor the long-label shape rule applies to single-token
    Title Case values."""

    payload = _run(
        ["explore", "profile", "date_dim", "--path", str(date_dim_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    columns = {c["name"]: c for c in dataset["columns"]}
    day_name = columns["day_name"]
    month_name = columns["month_name"]

    for col in (day_name, month_name):
        assert col["pii"]["category"] == "name", "the flag is never removed"
        assert col["pii"]["confidence"] < 0.5, "de-rated below the block threshold"
    # De-rating never weakens min/max suppression: string columns stay hidden.
    for col in (day_name, month_name):
        assert col["min_value"] is None and col["max_value"] is None


def test_single_first_names_keep_base_confidence(airbnb_duckdb: Path, capsys):
    """Single-token first names ('Grace', 'Alan') match no shape rule in either
    direction: ambiguity keeps the name-derived 0.6, which blocks."""

    payload = _run(
        ["explore", "profile", "RAW_REVIEWS", "--path", str(airbnb_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    reviewer = {c["name"]: c for c in dataset["columns"]}["REVIEWER_NAME"]
    assert reviewer["pii"]["confidence"] == 0.6


# --- _refine_confidence: the shape rules ---------------------------------------


def _aggregate(**kwargs):
    from exmergo_dex_core.adapters.base import ColumnAggregate

    defaults = {
        "name": "x",
        "null_fraction": 0.0,
        "distinct_count": 100,
        "is_unique": False,
        "min_value": None,
        "max_value": None,
    }
    return ColumnAggregate(**{**defaults, **kwargs})


def _generic_name_flag():
    from exmergo_dex_core.cache import PIIFlag

    return PIIFlag(category=PIICategory.NAME, confidence=0.6)


@pytest.mark.parametrize(
    ("aggregate", "expected"),
    [
        # Person-shaped distribution corroborates to the exact-token level.
        ({"person_shape_fraction": 0.5}, 0.75),
        ({"person_shape_fraction": 1.0}, 0.75),
        # Tiny closed all-caps vocabulary: the R_NAME shape (5/5 distinct, so
        # only value shape, never cardinality, can clear it).
        (
            {
                "person_shape_fraction": 0.0,
                "upper_vocab_fraction": 1.0,
                "distinct_count": 5,
            },
            0.3,
        ),
        # The distinct cap bounds the all-caps rule: a large all-caps vocabulary
        # (an uppercased person-name column defeats the person-shape check).
        (
            {
                "person_shape_fraction": 0.0,
                "upper_vocab_fraction": 1.0,
                "distinct_count": 33,
            },
            0.6,
        ),
        # Long multi-token labels: the P_NAME / product-title shape.
        ({"person_shape_fraction": 0.0, "avg_token_count": 5.0}, 0.3),
        ({"person_shape_fraction": 0.0, "avg_token_count": 3.5}, 0.3),
        # Ambiguity blocks: person shape present but not dominant.
        ({"person_shape_fraction": 0.2, "avg_token_count": 5.0}, 0.6),
        # Two-token title case ('Australian Grand Prix' averages ~3 tokens,
        # 'Memphis TN' fails the person shape): no rule fires, stays blocked.
        ({"person_shape_fraction": 0.0, "avg_token_count": 2.0}, 0.6),
        # Fail closed: no evidence moves nothing.
        ({}, 0.6),
        # Organization suffixes (#647): 'Acme Inc', 'Stability AI', 'Bell Labs'.
        ({"person_shape_fraction": 0.0, "org_suffix_fraction": 0.5}, 0.3),
        ({"person_shape_fraction": 0.0, "org_suffix_fraction": 1.0}, 0.3),
        # A minority of suffixed values settles nothing.
        ({"person_shape_fraction": 0.0, "org_suffix_fraction": 0.4}, 0.6),
        # Person shape outranks the suffix: some values look like people.
        ({"person_shape_fraction": 0.2, "org_suffix_fraction": 1.0}, 0.6),
        ({"person_shape_fraction": 0.6, "org_suffix_fraction": 1.0}, 0.75),
        # Fail closed: an absent suffix statistic moves nothing.
        ({"person_shape_fraction": 0.0, "org_suffix_fraction": None}, 0.6),
    ],
)
def test_shape_rules_move_generic_name_confidence(aggregate: dict, expected: float):
    from exmergo_dex_core.explore.profile import _refine_confidence

    refined = _refine_confidence(
        _generic_name_flag(), _aggregate(**aggregate), generic=True
    )
    assert refined.category == PIICategory.NAME, "the flag is never removed"
    assert refined.confidence == expected


@pytest.mark.parametrize(
    ("aggregate", "row_count", "expected"),
    [
        # Weekday names: 7 distinct over thousands of rows, single-token Title
        # Case -- neither existing rule (all-caps, long labels) catches this,
        # but cardinality alone is conclusive (#167).
        ({"person_shape_fraction": 0.0, "distinct_count": 7}, 5000, 0.3),
        # Month names: 12 distinct.
        ({"person_shape_fraction": 0.0, "distinct_count": 12}, 5000, 0.3),
        # The absolute cap: an enumeration this large is no longer obviously
        # closed, so it stays blocked even at a tiny fraction.
        ({"person_shape_fraction": 0.0, "distinct_count": 33}, 100000, 0.6),
        # The fraction guard: a genuinely small table of distinct people has a
        # low absolute distinct count but a HIGH fraction, not a low one, so it
        # must not clear here.
        ({"person_shape_fraction": 0.0, "distinct_count": 7}, 7, 0.6),
        ({"person_shape_fraction": 0.0, "distinct_count": 7}, 50, 0.6),
        # No row count: the rule cannot fire, same as any other missing
        # evidence, regardless of how small the absolute distinct count is.
        ({"person_shape_fraction": 0.0, "distinct_count": 7}, None, 0.6),
        # Person shape still wins at low cardinality: a handful of executives
        # repeated across a huge fact table are still real names.
        ({"person_shape_fraction": 0.6, "distinct_count": 7}, 5000, 0.75),
    ],
)
def test_low_cardinality_enumeration_derates_generic_name(
    aggregate: dict, row_count: int | None, expected: float
):
    from exmergo_dex_core.explore.profile import _refine_confidence

    refined = _refine_confidence(
        _generic_name_flag(), _aggregate(**aggregate), generic=True, row_count=row_count
    )
    assert refined.category == PIICategory.NAME, "the flag is never removed"
    assert refined.confidence == expected


@pytest.mark.parametrize(
    ("aggregate", "row_count", "verdict"),
    [
        ({}, None, "no_evidence"),
        ({"person_shape_fraction": 0.6}, None, "person_shape"),
        ({"person_shape_fraction": 0.2}, None, "partial_person_shape"),
        (
            {
                "person_shape_fraction": 0.0,
                "upper_vocab_fraction": 1.0,
                "distinct_count": 5,
            },
            None,
            "reference_vocabulary",
        ),
        ({"person_shape_fraction": 0.0, "avg_token_count": 4.0}, None, "label_text"),
        ({"person_shape_fraction": 0.0, "distinct_count": 7}, 5000, "enumeration"),
        (
            {"person_shape_fraction": 0.0, "org_suffix_fraction": 0.8},
            None,
            "organization",
        ),
        ({"person_shape_fraction": 0.0}, None, "unsettled"),
    ],
)
def test_each_shape_rule_names_its_verdict(
    aggregate: dict, row_count: int | None, verdict: str
):
    """#647: a refined flag says which rule decided it, so a flag that held at
    0.6 reads as `unsettled` or `partial_person_shape` rather than as nothing."""

    from exmergo_dex_core.explore.profile import _refine_confidence

    refined = _refine_confidence(
        _generic_name_flag(), _aggregate(**aggregate), generic=True, row_count=row_count
    )
    assert refined.refinement == verdict
    assert refined.model_dump(mode="json")["refinement"] == verdict


def test_a_generic_name_with_no_aggregate_says_it_had_no_evidence():
    from exmergo_dex_core.explore.profile import _refine_confidence

    refined = _refine_confidence(_generic_name_flag(), None, generic=True)
    assert refined.confidence == 0.6
    assert refined.refinement == "no_evidence"


def test_an_unrefined_flag_serializes_with_its_two_fields_only():
    from exmergo_dex_core.cache import PIIFlag
    from exmergo_dex_core.explore.profile import _refine_confidence

    exact = PIIFlag(category=PIICategory.NAME, confidence=0.75)
    refined = _refine_confidence(
        exact, _aggregate(person_shape_fraction=0.0, distinct_count=5), generic=False
    )
    assert refined.refinement is None
    assert set(refined.model_dump(mode="json")) == {"category", "confidence"}


@pytest.mark.parametrize(
    "column",
    ["team_name", "lab_name", "org_name", "organization_name", "university_name"],
)
def test_organization_qualifiers_are_not_person_names(column: str):
    """#647: a team, lab or vendor is named, but it is not a person."""

    assert detect_pii(column, "VARCHAR") is None


@pytest.mark.parametrize(
    "column",
    [
        "developer_name",
        "owner_name",
        "author_name",
        # A sole trader, a physician or a self-publisher is a person.
        "vendor_name",
        "provider_name",
        "supplier_name",
        "merchant_name",
        "publisher_name",
    ],
)
def test_person_capable_qualifiers_stay_flagged(column: str):
    """A developer or an owner is a person as often as an organization, so the
    name alone never clears it; value evidence or a reviewed override does."""

    flag = detect_pii(column, "VARCHAR")
    assert flag is not None and flag.category is PIICategory.NAME
    assert flag.confidence == 0.6


def test_organization_names_derate_below_threshold_and_people_hold(
    tmp_path: Path, capsys
):
    """#647 end to end on DuckDB: a `developer_name` column of organizations
    de-rates on its suffixes, while one of people's names holds."""

    import duckdb

    path = tmp_path / "orgs.duckdb"
    con = duckdb.connect(str(path))
    con.execute("create table models (model_id integer, developer_name varchar)")
    orgs = ["Acme AI", "Bell Labs", "Initech Inc.", "Globex Corp", "Hooli, LLC"]
    con.executemany(
        "insert into models values (?, ?)",
        [(i, orgs[i % len(orgs)]) for i in range(40)],
    )
    con.execute("create table commits (commit_id integer, developer_name varchar)")
    people = ["Grace Hopper", "Alan Turing", "Ada Lovelace", "Edsger Dijkstra"]
    con.executemany(
        "insert into commits values (?, ?)",
        [(i, people[i % len(people)]) for i in range(40)],
    )
    con.close()

    payload = _run(
        ["explore", "profile", "models", "commits", "--path", str(path)], capsys
    )
    ds = {d["identifier"].split(".")[-1]: d for d in payload["data"]["datasets"]}
    orgs_col = {c["name"]: c for c in ds["models"]["columns"]}["developer_name"]
    people_col = {c["name"]: c for c in ds["commits"]["columns"]}["developer_name"]

    assert orgs_col["pii"] == {
        "category": "name",
        "confidence": 0.3,
        "refinement": "organization",
    }
    assert people_col["pii"]["confidence"] == 0.75
    assert people_col["pii"]["refinement"] == "person_shape"
    rendered = json.dumps(payload)
    for value in orgs + people:
        assert value not in rendered, "refinement never surfaces a value"


def test_shape_rules_apply_only_to_generic_marked_name_flags():
    from exmergo_dex_core.cache import PIIFlag
    from exmergo_dex_core.explore.profile import _refine_confidence

    reference_shaped = _aggregate(
        person_shape_fraction=0.0, upper_vocab_fraction=1.0, distinct_count=5
    )
    # An exact person token is not generic: shape evidence never de-rates it.
    exact = PIIFlag(category=PIICategory.NAME, confidence=0.75)
    assert _refine_confidence(exact, reference_shaped, generic=False).confidence == 0.75
    # Other categories are untouched by the shape rules even if marked.
    free_text = PIIFlag(category=PIICategory.FREE_TEXT, confidence=0.5)
    assert (
        _refine_confidence(free_text, reference_shaped, generic=True).confidence == 0.5
    )


def test_shape_stats_requested_only_for_generic_name_string_columns():
    from exmergo_dex_core.adapters.base import ColumnAggregate, ColumnMeta, ObjectMeta
    from exmergo_dex_core.explore import profile as profile_mod

    class _Recorder:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.shape_requests: list[set[str]] = []
            self.columns = [
                ColumnMeta("id", "INTEGER", False, 0),
                ColumnMeta("reviewer_name", "VARCHAR", True, 1),
                ColumnMeta("first_name", "VARCHAR", True, 2),
                ColumnMeta("product_name", "VARCHAR", True, 3),
                ColumnMeta("email", "VARCHAR", True, 4),
            ]

        def table_metadata(self, identifier):
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=1,
                byte_size=None,
                column_count=len(self.columns),
            )
            return meta, self.columns

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.shape_requests.append(set(shape_stats or set()))
            return [ColumnAggregate(c.name, 0.0, 1, False, None, None) for c in columns]

    adapter = _Recorder()
    profile_mod.profile(adapter, ["db.s.t"])
    # Only the generic `*_name` flag buys shape SQL: not the exact token
    # (first_name), not the denylisted qualifier (product_name), not another
    # category (email), not a numeric column.
    assert adapter.shape_requests == [{"reviewer_name"}]


def test_type_stats_requested_only_for_eligible_non_pii_columns():
    """#204: only non-PII string/integer columns buy declared-type-vs-content
    SQL -- not a float column (neither shape check applies), not a
    PII-flagged column (any confidence, full stop, same rule as min/max
    safety and value-domain eligibility)."""

    from exmergo_dex_core.adapters.base import ColumnAggregate, ColumnMeta, ObjectMeta
    from exmergo_dex_core.explore import profile as profile_mod

    class _Recorder:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.type_requests: list[set[str]] = []
            self.columns = [
                ColumnMeta("id", "INTEGER", False, 0),
                ColumnMeta("crt_ts_epoch", "VARCHAR", True, 1),
                ColumnMeta("amount", "NUMERIC", True, 2),
                ColumnMeta("email", "VARCHAR", True, 3),
            ]

        def table_metadata(self, identifier):
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=1,
                byte_size=None,
                column_count=len(self.columns),
            )
            return meta, self.columns

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.type_requests.append(set(type_stats or set()))
            return [ColumnAggregate(c.name, 0.0, 1, False, None, None) for c in columns]

    adapter = _Recorder()
    profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.type_requests == [{"id", "crt_ts_epoch"}]


# --- declared-type-vs-content notes (#204) --------------------------------------


@pytest.mark.parametrize(
    ("agg_kwargs", "expect_substring"),
    [
        # Clean numeric-only string, every value an integer.
        (
            {"numeric_string_fraction": 1.0, "integer_string_fraction": 1.0},
            "numeric-only",
        ),
        # A decimal numeric string: not every value fits an integer.
        (
            {"numeric_string_fraction": 1.0, "integer_string_fraction": 0.0},
            "the rest carry a decimal point",
        ),
        ({"iso_date_fraction": 1.0}, "%Y-%m-%d"),
        ({"iso_datetime_fraction": 1.0}, "%Y-%m-%d %H:%M:%S"),
        # %m/%d/%Y: the second component (day) is proven >12 somewhere, which
        # rules out the second component being a month, so it must be MDY.
        (
            {
                "slash_date_fraction": 1.0,
                "slash_first_component_over_12_fraction": 0.0,
                "slash_second_component_over_12_fraction": 0.1,
            },
            "%m/%d/%Y",
        ),
        # %d/%m/%Y: the first component is proven >12 somewhere.
        (
            {
                "slash_date_fraction": 1.0,
                "slash_first_component_over_12_fraction": 0.1,
                "slash_second_component_over_12_fraction": 0.0,
            },
            "%d/%m/%Y",
        ),
        # Genuinely ambiguous: neither component ever exceeds 12, so the data
        # cannot distinguish the two orderings.
        (
            {
                "slash_date_fraction": 1.0,
                "slash_first_component_over_12_fraction": 0.0,
                "slash_second_component_over_12_fraction": 0.0,
            },
            "ambiguous",
        ),
        # Contradiction: both components are proven >12 at different rows, so
        # no single format order fits every value -- no note, not a guess.
        (
            {
                "slash_date_fraction": 1.0,
                "slash_first_component_over_12_fraction": 0.1,
                "slash_second_component_over_12_fraction": 0.1,
            },
            None,
        ),
        # Epoch seconds vs. milliseconds, distinguished by which fraction wins.
        (
            {
                "epoch_seconds_fraction": 1.0,
                "epoch_seconds_min_value": 1_600_000_000,
                "epoch_seconds_max_value": 1_700_000_000,
            },
            "seconds",
        ),
        (
            {
                "epoch_millis_fraction": 1.0,
                "epoch_millis_min_value": 1_600_000_000_000,
                "epoch_millis_max_value": 1_700_000_000_000,
            },
            "milliseconds",
        ),
        # A genuine integer measure (an amount, a count): no plausible epoch
        # fraction at all, so no note.
        ({"epoch_seconds_fraction": 0.0, "epoch_millis_fraction": 0.0}, None),
        # No evidence at all: fail closed.
        ({}, None),
    ],
)
def test_type_contradiction_note_decisions(agg_kwargs: dict, expect_substring):
    from exmergo_dex_core.explore.profile import _type_contradiction_notes

    notes = _type_contradiction_notes("crt_ts", "VARCHAR", _aggregate(**agg_kwargs))
    if expect_substring is None:
        assert notes == []
    else:
        assert any(expect_substring in n for n in notes), notes


def test_type_contradiction_note_absent_without_aggregate():
    from exmergo_dex_core.explore.profile import _type_contradiction_notes

    assert _type_contradiction_notes("crt_ts", "VARCHAR", None) == []


def test_pii_flagged_column_gets_no_type_contradiction_note(tmp_path: Path):
    """The integration-level gate: `prelim_pii[...] is None` at the `profile()`
    call site, not just the pure decision function -- a PII-flagged column's
    content is never even offered to `_type_contradiction_notes`, at any
    confidence, even though the content itself matches a pattern cleanly."""

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "pii_epoch.duckdb"
    conn = duckdb.connect(str(db_path))
    # "ssn" is a GOVERNMENT_ID token, flagged regardless of type; its content
    # is a clean numeric-only string, which would otherwise earn a note.
    conn.execute("CREATE TABLE t (ssn VARCHAR)")
    conn.executemany(
        "INSERT INTO t VALUES (?)", [(str(100000000 + i),) for i in range(50)]
    )
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["pii_epoch.main.t"])
    finally:
        adapter.close()

    assert dataset.columns[0].pii is not None
    assert dataset.data_quality == []


# --- temporal continuity (#206) --------------------------------------------------


def test_temporal_stats_requested_only_for_eligible_non_pii_date_columns():
    """#206: date/timestamp columns only, and never a PII-flagged one (a DOB
    column), at any confidence."""

    from exmergo_dex_core.adapters.base import ColumnAggregate, ColumnMeta, ObjectMeta
    from exmergo_dex_core.explore import profile as profile_mod

    class _Recorder:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.temporal_requests: list[set[str]] = []
            self.columns = [
                ColumnMeta("id", "INTEGER", False, 0),
                ColumnMeta("signup_date", "DATE", True, 1),
                ColumnMeta("last_seen_ts", "TIMESTAMP", True, 2),
                ColumnMeta("dob", "DATE", True, 3),  # PII: excluded at any confidence
            ]

        def table_metadata(self, identifier):
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=1,
                byte_size=None,
                column_count=len(self.columns),
            )
            return meta, self.columns

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.temporal_requests.append(set(temporal_stats or set()))
            return [ColumnAggregate(c.name, 0.0, 1, False, None, None) for c in columns]

    adapter = _Recorder()
    profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.temporal_requests == [{"signup_date", "last_seen_ts"}]


@pytest.mark.parametrize(
    ("agg_kwargs", "expected"),
    [
        ({"day_aligned_fraction": 1.0, "month_aligned_fraction": 0.0}, "day"),
        ({"day_aligned_fraction": 1.0, "month_aligned_fraction": 1.0}, "month"),
        # Real sub-day variation: day-truncation would lose information.
        ({"day_aligned_fraction": 0.3, "month_aligned_fraction": 0.0}, "hour"),
        # Missing evidence reads as 0.0 for each fraction (fail toward the
        # narrowest grain); the outer _temporal_continuity never reaches this
        # case in practice since it returns None first when both are absent.
        ({}, "hour"),
    ],
)
def test_temporal_granularity_decisions(agg_kwargs: dict, expected: str):
    from exmergo_dex_core.explore.profile import _temporal_granularity

    assert _temporal_granularity(_aggregate(**agg_kwargs)) == expected


@pytest.mark.parametrize(
    ("agg_kwargs", "expected"),
    [
        # The issue's own acceptance example: a daily table missing 100 days.
        (
            {
                "min_value": "2024-01-01",
                "max_value": "2024-10-26",
                "day_aligned_fraction": 1.0,
                "month_aligned_fraction": 0.0,
                "day_distinct_periods": 200,
                "day_largest_gap": 100,
            },
            ("day", 300, 200, 100, 100),
        ),
        # A complete daily table: zero missing, zero gap.
        (
            {
                "min_value": "2024-01-01",
                "max_value": "2024-01-10",
                "day_aligned_fraction": 1.0,
                "month_aligned_fraction": 0.0,
                "day_distinct_periods": 10,
                "day_largest_gap": 0,
            },
            ("day", 10, 10, 0, 0),
        ),
        # Monthly-snapshot table: values sit on month boundaries.
        (
            {
                "min_value": "2024-01-01",
                "max_value": "2024-08-01",
                "day_aligned_fraction": 1.0,
                "month_aligned_fraction": 1.0,
                "month_distinct_periods": 8,
                "month_largest_gap": 0,
            },
            ("month", 8, 8, 0, 0),
        ),
        # Real sub-day variation: hour grain. 2024-01-01T00:00 to
        # 2024-01-02T00:00 spans 25 hours (inclusive).
        (
            {
                "min_value": "2024-01-01T00:00:00",
                "max_value": "2024-01-02T00:00:00",
                "day_aligned_fraction": 0.3,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 20,
                "hour_largest_gap": 3,
            },
            ("hour", 25, 20, 5, 3),
        ),
        # Hour grain with non-aligned sub-hour offsets where max's minute is
        # earlier than min's: buckets 08..13 span 6 hours, not 5.
        (
            {
                "min_value": "2024-01-01T08:50:00",
                "max_value": "2024-01-01T13:10:00",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 5,
                "hour_largest_gap": 1,
            },
            ("hour", 6, 5, 1, 1),
        ),
        # Adjacent hours less than 60 minutes apart still span two hour buckets.
        (
            {
                "min_value": "2024-01-01T08:50:00",
                "max_value": "2024-01-01T09:10:00",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 2,
                "hour_largest_gap": 0,
            },
            ("hour", 2, 2, 0, 0),
        ),
        # Two timestamps within the same hour stay a single-hour span.
        (
            {
                "min_value": "2024-01-01T08:05:00",
                "max_value": "2024-01-01T08:55:00",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 1,
                "hour_largest_gap": 0,
            },
            ("hour", 1, 1, 0, 0),
        ),
        # Sub-minute seconds and microseconds alone must not shrink the hourly span.
        (
            {
                "min_value": "2024-01-01T08:00:01",
                "max_value": "2024-01-01T13:00:00",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 6,
                "hour_largest_gap": 0,
            },
            ("hour", 6, 6, 0, 0),
        ),
        (
            {
                "min_value": "2024-01-01T08:00:00.500000",
                "max_value": "2024-01-01T13:00:00",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 6,
                "hour_largest_gap": 0,
            },
            ("hour", 6, 6, 0, 0),
        ),
        # Fixed half-hour offset timestamps truncate in their own timezone
        # before subtracting elapsed hours.
        (
            {
                "min_value": "2024-01-01T08:50:00+05:30",
                "max_value": "2024-01-01T13:10:00+05:30",
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 5,
                "hour_largest_gap": 1,
            },
            ("hour", 6, 5, 1, 1),
        ),
        # Native ZoneInfo timestamps across a spring-forward DST jump count
        # elapsed hours (00:00 EST, 01:00 EST, 03:00 EDT = 3), not wall-clock 4.
        (
            {
                "min_value": datetime(
                    2024, 3, 10, 0, 50, tzinfo=ZoneInfo("America/New_York")
                ),
                "max_value": datetime(
                    2024, 3, 10, 3, 55, tzinfo=ZoneInfo("America/New_York")
                ),
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 3,
                "hour_largest_gap": 0,
            },
            ("hour", 3, 3, 0, 0),
        ),
        # Native ZoneInfo timestamps across a fall-back DST repeat count all 4
        # elapsed hours (00:00 EDT, 01:00 EDT, 01:00 EST, 02:00 EST).
        (
            {
                "min_value": datetime(
                    2024, 11, 3, 0, 50, tzinfo=ZoneInfo("America/New_York")
                ),
                "max_value": datetime(
                    2024, 11, 3, 2, 10, tzinfo=ZoneInfo("America/New_York")
                ),
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 4,
                "hour_largest_gap": 0,
            },
            ("hour", 4, 4, 0, 0),
        ),
        # Bare date bounds reaching the hour branch promote cleanly to midnight.
        (
            {
                "min_value": date(2024, 1, 1),
                "max_value": date(2024, 1, 2),
                "day_aligned_fraction": 0.0,
                "month_aligned_fraction": 0.0,
                "hour_distinct_periods": 25,
                "hour_largest_gap": 0,
            },
            ("hour", 25, 25, 0, 0),
        ),
        # Day grain when a minority (<5%) of timestamps carry a non-midnight
        # time: truncating to calendar dates keeps the full inclusive span.
        (
            {
                "min_value": "2024-01-01T12:00:00",
                "max_value": "2024-01-21T00:00:00",
                "day_aligned_fraction": 0.95,
                "month_aligned_fraction": 0.0,
                "day_distinct_periods": 20,
                "day_largest_gap": 1,
            },
            ("day", 21, 20, 1, 1),
        ),
        # Day grain across a 23-hour spring-forward DST day still spans 2 days.
        (
            {
                "min_value": "2024-03-10T00:00:00-05:00",
                "max_value": "2024-03-11T00:00:00-04:00",
                "day_aligned_fraction": 1.0,
                "month_aligned_fraction": 0.0,
                "day_distinct_periods": 2,
                "day_largest_gap": 0,
            },
            ("day", 2, 2, 0, 0),
        ),
        # Genuinely sparse by nature (a rare event's timestamp): the
        # statistic is neutral, just numbers, not a "broken" verdict.
        (
            {
                "min_value": "2024-01-01",
                "max_value": "2024-12-31",
                "day_aligned_fraction": 1.0,
                "month_aligned_fraction": 0.0,
                "day_distinct_periods": 5,
                "day_largest_gap": 200,
            },
            ("day", 366, 5, 361, 200),
        ),
        # No min/max at all: fail closed.
        ({"min_value": None, "max_value": None}, None),
        # No alignment evidence: this column was never temporal-eligible in
        # the first place (min/max happen to be non-None, e.g. an integer
        # column), so there is nothing to do date arithmetic on.
        (
            {
                "min_value": 1,
                "max_value": 300,
                "day_aligned_fraction": None,
                "month_aligned_fraction": None,
            },
            None,
        ),
    ],
)
def test_temporal_continuity_decisions(agg_kwargs: dict, expected):
    from exmergo_dex_core.explore.profile import _temporal_continuity

    assert _temporal_continuity(_aggregate(**agg_kwargs)) == expected


def test_temporal_continuity_absent_without_aggregate():
    from exmergo_dex_core.explore.profile import _temporal_continuity

    assert _temporal_continuity(None) is None


def test_temporal_continuity_end_to_end_real_duckdb(tmp_path: Path):
    """A daily table missing a deliberate 100-day gap reports it precisely;
    a sibling complete daily table reports zero; a non-temporal column
    reports nothing at all."""

    import datetime as dt

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "continuity.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE gappy (id INTEGER, d DATE)")
    conn.execute("CREATE TABLE complete (d DATE)")
    base = dt.date(2024, 1, 1)
    gappy_rows = [
        (i, base + dt.timedelta(days=i)) for i in range(300) if not (100 <= i < 200)
    ]
    complete_rows = [(base + dt.timedelta(days=i),) for i in range(10)]
    conn.executemany("INSERT INTO gappy VALUES (?, ?)", gappy_rows)
    conn.executemany("INSERT INTO complete VALUES (?)", complete_rows)
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        datasets = profile_fn(
            adapter, ["continuity.main.gappy", "continuity.main.complete"]
        )
    finally:
        adapter.close()

    by_name = {d.identifier.rsplit(".", 1)[-1]: d for d in datasets}
    gappy_id = next(c for c in by_name["gappy"].columns if c.name == "id")
    gappy_d = next(c for c in by_name["gappy"].columns if c.name == "d")
    complete_d = by_name["complete"].columns[0]

    assert gappy_id.temporal_granularity is None  # not a temporal column at all
    assert gappy_d.temporal_granularity == "day"
    assert gappy_d.temporal_span == 300
    assert gappy_d.temporal_distinct_periods == 200
    assert gappy_d.temporal_missing_periods == 100
    assert gappy_d.temporal_largest_gap == 100

    assert complete_d.temporal_granularity == "day"
    assert complete_d.temporal_span == 10
    assert complete_d.temporal_missing_periods == 0
    assert complete_d.temporal_largest_gap == 0


def test_temporal_continuity_truncates_sub_period_offsets_real_duckdb(tmp_path: Path):
    """Sub-period offsets on min/max must not drop a period from temporal_span:
    SQL counts distinct periods after date_trunc, so span must truncate min and
    max to the same hour or day boundary before subtracting."""

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "offsets.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE hourly_gap (ts TIMESTAMP)")
    conn.execute("CREATE TABLE hourly_complete (ts TIMESTAMP)")
    conn.execute("CREATE TABLE daily_with_offset (ts TIMESTAMP)")
    conn.executemany(
        "INSERT INTO hourly_gap VALUES (?)",
        [
            ("2024-01-01 08:50:00",),
            ("2024-01-01 09:15:00",),
            ("2024-01-01 11:20:00",),
            ("2024-01-01 12:30:00",),
            ("2024-01-01 13:10:00",),
        ],
    )
    conn.executemany(
        "INSERT INTO hourly_complete VALUES (?)",
        [
            ("2024-01-01 08:50:00",),
            ("2024-01-01 09:15:00",),
            ("2024-01-01 10:05:00",),
            ("2024-01-01 11:20:00",),
            ("2024-01-01 12:30:00",),
            ("2024-01-01 13:10:00",),
        ],
    )
    daily_rows = [("2024-01-01 12:00:00",)] + [
        (f"2024-01-{day:02d} 00:00:00",) for day in range(2, 22) if day != 10
    ]
    conn.executemany("INSERT INTO daily_with_offset VALUES (?)", daily_rows)
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        datasets = profile_fn(
            adapter,
            [
                "offsets.main.hourly_gap",
                "offsets.main.hourly_complete",
                "offsets.main.daily_with_offset",
            ],
        )
    finally:
        adapter.close()

    by_name = {d.identifier.rsplit(".", 1)[-1]: d.columns[0] for d in datasets}

    gap = by_name["hourly_gap"]
    assert gap.temporal_granularity == "hour"
    assert gap.temporal_span == 6
    assert gap.temporal_distinct_periods == 5
    assert gap.temporal_missing_periods == 1
    assert gap.temporal_largest_gap == 1

    complete = by_name["hourly_complete"]
    assert complete.temporal_granularity == "hour"
    assert complete.temporal_span == 6
    assert complete.temporal_distinct_periods == 6
    assert complete.temporal_missing_periods == 0
    assert complete.temporal_largest_gap == 0

    daily = by_name["daily_with_offset"]
    assert daily.temporal_granularity == "day"
    assert daily.temporal_span == 21
    assert daily.temporal_distinct_periods == 20
    assert daily.temporal_missing_periods == 1
    assert daily.temporal_largest_gap == 1


def test_temporal_continuity_never_reported_for_pii_flagged_column(tmp_path: Path):
    """#206: a PII-flagged date column (dob) gets no continuity stats at
    any confidence, the same rule #204's type-contradiction checks use."""

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "dob.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE t (dob DATE)")
    conn.executemany(
        "INSERT INTO t VALUES (?)",
        [(f"19{80 + i % 20}-01-01",) for i in range(50)],
    )
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["dob.main.t"])
    finally:
        adapter.close()

    col = dataset.columns[0]
    assert col.pii is not None
    assert col.temporal_granularity is None
    assert col.temporal_missing_periods is None


# --- heterogeneous-key-shape notes (#205) ---------------------------------------


def test_key_shape_stats_requested_only_for_eligible_non_pii_string_columns():
    """#205: string-only, unlike #204's type_stats -- a UUID/hex check is
    meaningless on a column SQL already stores as a number -- and never a
    PII-flagged column, at any confidence."""

    from exmergo_dex_core.adapters.base import ColumnAggregate, ColumnMeta, ObjectMeta
    from exmergo_dex_core.explore import profile as profile_mod

    class _Recorder:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.key_shape_requests: list[set[str]] = []
            self.columns = [
                ColumnMeta("id", "VARCHAR", False, 0),
                ColumnMeta("count", "INTEGER", True, 1),
                ColumnMeta("email", "VARCHAR", True, 2),
            ]

        def table_metadata(self, identifier):
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=1,
                byte_size=None,
                column_count=len(self.columns),
            )
            return meta, self.columns

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.key_shape_requests.append(set(key_shape_stats or set()))
            return [ColumnAggregate(c.name, 0.0, 1, False, None, None) for c in columns]

    adapter = _Recorder()
    profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.key_shape_requests == [{"id"}]


@pytest.mark.parametrize(
    ("agg_kwargs", "expect_substring"),
    [
        # The issue's own worked example: 90% numeric, 10% md5-shaped hex.
        (
            {
                "numeric_string_fraction": 0.9,
                "hex_string_fraction": 0.1,
                "hex_string_min_length": 32,
                "hex_string_max_length": 32,
            },
            "md5-shaped",
        ),
        # Homogeneous numeric: only one bucket clears the floor, no note.
        ({"numeric_string_fraction": 1.0}, None),
        # Homogeneous UUID: same, no note.
        ({"uuid_string_fraction": 1.0}, None),
        # Below the minority-share floor (4% < 5%): reads as noise, not a
        # second real population.
        ({"numeric_string_fraction": 0.96, "hex_string_fraction": 0.04}, None),
        # Mixed-length hex: reported as a range, not a false fixed length.
        (
            {
                "numeric_string_fraction": 0.5,
                "hex_string_fraction": 0.5,
                "hex_string_min_length": 24,
                "hex_string_max_length": 64,
            },
            "24-64 characters, mixed length",
        ),
        # Three-way mix: numeric, uuid, and hex all present in meaningful share.
        (
            {
                "numeric_string_fraction": 0.4,
                "uuid_string_fraction": 0.3,
                "hex_string_fraction": 0.3,
                "hex_string_min_length": 40,
                "hex_string_max_length": 40,
            },
            "sha1-shaped",
        ),
        # No evidence at all: fail closed.
        ({}, None),
    ],
)
def test_heterogeneous_key_note_decisions(agg_kwargs: dict, expect_substring):
    from exmergo_dex_core.explore.profile import _heterogeneous_key_note

    note = _heterogeneous_key_note("id", _aggregate(**agg_kwargs))
    if expect_substring is None:
        assert note is None, note
    else:
        assert note is not None and expect_substring in note, note


def test_heterogeneous_key_note_absent_without_aggregate():
    from exmergo_dex_core.explore.profile import _heterogeneous_key_note

    assert _heterogeneous_key_note("id", None) is None


def test_heterogeneous_key_note_wording_follows_proven_key_flag():
    """#1072: unproven id-shaped columns use looks-like-a-key wording."""

    from exmergo_dex_core.explore.profile import _heterogeneous_key_note

    agg = _aggregate(
        numeric_string_fraction=0.9,
        hex_string_fraction=0.1,
        hex_string_min_length=32,
        hex_string_max_length=32,
    )
    proven = _heterogeneous_key_note("id", agg, proven_key=True)
    unproven = _heterogeneous_key_note("product_id", agg, proven_key=False)
    assert proven is not None and "is a candidate key but mixes value shapes" in proven
    assert (
        unproven is not None and "looks like a key but mixes value shapes" in unproven
    )
    assert "is a candidate key" not in unproven


@pytest.mark.parametrize(
    ("col_name", "agg_kwargs", "composite_members", "expected"),
    [
        # Single-column, proven unique, non-null: a candidate key.
        ("id", {"is_unique": True, "null_fraction": 0.0}, set(), True),
        # A composite-key member, even though not itself unique alone.
        ("order_id", {"is_unique": False}, {"order_id", "line_no"}, True),
        # Unique-looking but nullable: not a proven key (the same rule
        # relationships.candidate_keys applies).
        ("maybe_unique", {"is_unique": True, "null_fraction": 0.1}, set(), False),
        # Plain non-unique string column: never a key, straight from the
        # issue's own acceptance criteria ("a free-text column is not
        # treated as key-shaped").
        ("comments", {"is_unique": False, "null_fraction": 0.0}, set(), False),
    ],
)
def test_is_candidate_key_matches_relationships_candidate_keys_rule(
    col_name, agg_kwargs, composite_members, expected
):
    from exmergo_dex_core.explore.profile import _is_candidate_key

    agg = _aggregate(name=col_name, **agg_kwargs)
    assert _is_candidate_key(col_name, agg, composite_members) is expected


def test_heterogeneous_key_end_to_end_real_duckdb(tmp_path: Path):
    """A unique string id column mixing 90 numeric-shaped and 10 md5-shaped
    values names both shapes and the consequence; a sibling homogeneous-UUID
    key and a non-key free-text column with the same mixed content produce
    no note (the issue's own three acceptance scenarios, in one table)."""

    import hashlib
    import uuid as uuid_lib

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "heterogeneous_key.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE t (id VARCHAR PRIMARY KEY, uid VARCHAR, comments VARCHAR)"
    )
    rows = [
        (str(1000 + i), str(uuid_lib.uuid4()), "a mixed comment") for i in range(90)
    ]
    for i in range(10):
        # md5-shaped test fixture data only, not a security use.
        h = hashlib.md5(str(i).encode(), usedforsecurity=False).hexdigest()
        rows.append((h, str(uuid_lib.uuid4()), "a mixed comment"))
    conn.executemany("INSERT INTO t VALUES (?, ?, ?)", rows)
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["heterogeneous_key.main.t"])
    finally:
        adapter.close()

    notes = " ".join(dataset.data_quality)
    assert "id is a candidate key but mixes value shapes" in notes
    assert "90% numeric" in notes and "10% 32-character hexadecimal" in notes
    assert "md5-shaped" in notes
    assert "casting to a number or comparing numerically" in notes
    # The homogeneous UUID key and the non-key free-text column (not unique:
    # "a mixed comment" repeats) both stay silent.
    assert "uid" not in notes
    assert "comments" not in notes


def test_an_unproven_id_shaped_column_that_mixes_shapes_is_noted_real_duckdb(
    tmp_path: Path,
):
    """#1072: a nullable product_id mixing numeric and prefixed schemes still
    gets the shape note, restated as mixed_identifier_shapes for plan evidence.
    """

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn
    from exmergo_dex_core.explore.relationships import profile_findings

    db_path = tmp_path / "unproven_mixed_id.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE products (product_id VARCHAR, name VARCHAR)")
    rows = [(str(i), f"n{i}") for i in range(1, 8)]
    rows += [("org_cedar", "cedar"), ("ORG_ELM", "elm"), (None, "nullkey")]
    conn.executemany("INSERT INTO products VALUES (?, ?)", rows)
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["unproven_mixed_id.main.products"])
    finally:
        adapter.close()

    product = next(c for c in dataset.columns if c.name == "product_id")
    assert product.is_unique is False
    assert product.null_fraction and product.null_fraction > 0
    notes = " ".join(dataset.data_quality)
    assert "product_id looks like a key but mixes value shapes" in notes
    assert "numeric" in notes and "other" in notes
    (mixed,) = [
        f
        for f in profile_findings(dataset, high_null_fraction=0.95)
        if f.code == "mixed_identifier_shapes"
    ]
    assert mixed.column == "product_id"
    assert mixed.detail.startswith("product_id looks like a key but mixes value shapes")


_CAST_CLAUSE = "casting to a number or comparing numerically"
_JOIN_CLAUSE = "a join or filter written for one shape will silently miss"


@pytest.mark.parametrize(
    ("agg_kwargs", "clause"),
    [
        # Numeric beside a hash: the cast is the hazard.
        (
            {
                "numeric_string_fraction": 0.9,
                "hex_string_fraction": 0.1,
                "hex_string_min_length": 32,
                "hex_string_max_length": 32,
            },
            _CAST_CLAUSE,
        ),
        # Numeric beside an unclassified remainder: still a cast hazard.
        ({"numeric_string_fraction": 0.9}, _CAST_CLAUSE),
        # Hashes beside slugs: nothing numeric to cast, a join misses instead.
        (
            {
                "hex_string_fraction": 0.5,
                "hex_string_min_length": 32,
                "hex_string_max_length": 32,
            },
            _JOIN_CLAUSE,
        ),
        # UUIDs beside sha1 hashes, again with no numeric group.
        (
            {
                "uuid_string_fraction": 0.6,
                "hex_string_fraction": 0.4,
                "hex_string_min_length": 40,
                "hex_string_max_length": 40,
            },
            _JOIN_CLAUSE,
        ),
        # A numeric remnant under the share is not a reported group, so it
        # does not bring the cast warning back.
        (
            {
                "numeric_string_fraction": 0.03,
                "hex_string_fraction": 0.5,
                "hex_string_min_length": 32,
                "hex_string_max_length": 32,
            },
            _JOIN_CLAUSE,
        ),
    ],
)
def test_heterogeneous_key_note_consequence_follows_the_groups_reported(
    agg_kwargs: dict, clause: str
):
    """#481: the cast warning is only true when a numeric group is one of
    the shapes reported; otherwise the note names the join hazard."""

    from exmergo_dex_core.explore.profile import _heterogeneous_key_note

    note = _heterogeneous_key_note("id", _aggregate(**agg_kwargs))
    assert note is not None
    assert clause in note, note
    other = _JOIN_CLAUSE if clause == _CAST_CLAUSE else _CAST_CLAUSE
    assert other not in note, note


# ISO 3166-1 alpha-2, as the issue's reproduction lists them. Fifteen (AD AE AF
# BA BB BD BE BF CA CC CD CF DE EC EE) are spelt in the letters A to F only.
_ISO_COUNTRY_CODES = (
    "AD AE AF AG AL AM AO AR AT AU AZ BA BB BD BE BF BG BH BJ BN BO BR BS BW BY BZ "
    "CA CC CD CF CG CH CI CL CM CN CO CR CU CY CZ DE DK DO DZ EC EE EG ES ET FI FJ FR "
    "GA GB GE GH GR GT HK HN HR HU ID IE IL IN IQ IR IS IT JM JO JP KE KG KH KR KW KZ "
    "LA LB LK LT LU LV MA MD MG MK ML MM MN MT MX MY MZ NG NI NL NO NP NZ OM PA PE PH "
    "PK PL PT PY QA RO RS RU SA SE SG SI SK SN SV TH TN TR TW TZ UA UG US UY UZ VE VN "
    "ZA ZM ZW"
)


def test_a_key_of_short_codes_spelt_in_a_to_f_reads_as_one_shape_real_duckdb(
    tmp_path: Path,
):
    """#481: a key of two-letter country codes, and a key of airline seats,
    each hold one shape. Before the hex length floor, the codes and seats
    spelt only in A to F (11% of the countries, 60% of the seats) were
    counted as hexadecimal and both keys read as mixing shapes."""

    from datetime import date, timedelta

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "short_codes.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE geo (day DATE, country VARCHAR)")
    conn.executemany(
        "INSERT INTO geo VALUES (?, ?)",
        [
            (date(2026, 9, 1) + timedelta(days=d), code)
            for d in range(5)
            for code in _ISO_COUNTRY_CODES.split()
        ],
    )
    conn.execute("CREATE TABLE seats (flight_no INTEGER, seat VARCHAR)")
    conn.executemany(
        "INSERT INTO seats VALUES (?, ?)",
        [
            (flight, f"{row}{letter}")
            for flight in (117, 118, 119)
            for row in range(1, 41)
            for letter in "ABCDEFGHJK"
        ],
    )
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        geo, seats = profile_fn(
            adapter, ["short_codes.main.geo", "short_codes.main.seats"]
        )
    finally:
        adapter.close()

    assert {"day", "country"} in [set(k) for k in geo.composite_keys]
    assert {"flight_no", "seat"} in [set(k) for k in seats.composite_keys]
    for dataset in (geo, seats):
        notes = " ".join(dataset.data_quality)
        assert "mixes value shapes" not in notes, notes
        assert "hexadecimal" not in notes, notes


def test_the_hex_floor_relabels_short_hex_and_never_hides_a_numeric_mix_real_duckdb(
    tmp_path: Path,
):
    """#481: the length floor sits at 8 characters. A 7-character hex
    population beside numeric ids is still reported, as other; an
    8-character one is still named hexadecimal."""

    import hashlib

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    def short_hex(length: int) -> list[str]:
        # md5-shaped test fixture data only, not a security use. A prefix
        # with no letter would be claimed by the numeric bucket, so skip it.
        out: list[str] = []
        token = 0
        while len(out) < 10:
            digest = hashlib.md5(str(token).encode(), usedforsecurity=False)
            prefix = digest.hexdigest()[:length]
            if not prefix.isdigit() and prefix not in out:
                out.append(prefix)
            token += 1
        return out

    db_path = tmp_path / "hex_floor.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute("CREATE TABLE t (id7 VARCHAR UNIQUE, id8 VARCHAR UNIQUE)")
    numeric = [str(400000 + i) for i in range(90)]
    conn.executemany(
        "INSERT INTO t VALUES (?, ?)",
        list(zip(numeric + short_hex(7), numeric + short_hex(8), strict=True)),
    )
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["hex_floor.main.t"])
    finally:
        adapter.close()

    notes = {note.split(" ", 1)[0]: note for note in dataset.data_quality}
    assert "90% numeric, 10% other" in notes["id7"], notes
    assert "hexadecimal" not in notes["id7"], notes
    assert _CAST_CLAUSE in notes["id7"], notes
    assert "90% numeric, 10% 8-character hexadecimal" in notes["id8"], notes


# --- boolean-shaped flag with more than two values (#218) ----------------------


def test_boolean_shaped_flag_note_counts_without_naming_values():
    from exmergo_dex_core.cache import ValueCount, ValueDomain
    from exmergo_dex_core.explore.profile import _boolean_shaped_flag_note

    agg = _aggregate(name="primary_ws_yn", distinct_count=5, distinct_count_exact=True)
    domain = ValueDomain(
        values=[
            ValueCount(value="Y", count=40),
            ValueCount(value="N", count=38),
            ValueCount(value="Yes", count=10),
            ValueCount(value="No", count=8),
            ValueCount(value="1", count=4),
        ]
    )
    note = _boolean_shaped_flag_note("primary_ws_yn", "VARCHAR", agg, domain)
    assert note == (
        "primary_ws_yn looks boolean-shaped by name but holds 5 distinct "
        "non-null values; a two-valued read of it will misclassify some rows; "
        "see `explore profile`"
    )
    for token in ("Y=40", "N=38", "Yes=10", "No=8", "1=4"):
        assert token not in note


@pytest.mark.parametrize(
    ("col_name", "data_type", "agg_kwargs", "expect_note"),
    [
        # A *_yn column with more than two values but no domain known (it
        # failed one of #203's own eligibility gates) still fires, on the
        # count alone: not being able to name the values is not evidence
        # there are only two of them.
        (
            "primary_ws_yn",
            "VARCHAR",
            {"distinct_count": 5, "distinct_count_exact": True},
            True,
        ),
        # A clean two-value flag: no note.
        (
            "has_discount",
            "VARCHAR",
            {"distinct_count": 2, "distinct_count_exact": True},
            False,
        ),
        # A three-valued flag: still fires, even though a third value could
        # be a genuine third state rather than a defect -- the tool cannot
        # tell those apart, and the acceptance criteria says it should not
        # try.
        (
            "is_active",
            "VARCHAR",
            {"distinct_count": 3, "distinct_count_exact": True},
            True,
        ),
        # A genuinely BOOLEAN-typed column: excluded outright, whatever its
        # distinct count claims (it cannot really exceed two).
        (
            "is_active",
            "BOOLEAN",
            {"distinct_count": 5},
            False,
        ),
        # A column whose name does not match any boolean-ish pattern: no
        # note, however many values it holds.
        (
            "ws_stat_cd",
            "VARCHAR",
            {"distinct_count": 6},
            False,
        ),
        # An approximate (not yet escalated) distinct count still fires,
        # marked accordingly by the caller-visible "~".
        (
            "has_flag",
            "VARCHAR",
            {"distinct_count": 4, "distinct_count_exact": False},
            True,
        ),
    ],
)
def test_boolean_shaped_flag_note_decisions(
    col_name, data_type, agg_kwargs, expect_note
):
    from exmergo_dex_core.explore.profile import _boolean_shaped_flag_note

    agg = _aggregate(name=col_name, **agg_kwargs)
    note = _boolean_shaped_flag_note(col_name, data_type, agg, None)
    if expect_note:
        assert note is not None and col_name in note
        assert "`explore profile`" in note
        if agg_kwargs.get("distinct_count_exact") is False:
            assert note is not None and "~" in note
    else:
        assert note is None


def test_boolean_shaped_flag_note_absent_without_aggregate():
    from exmergo_dex_core.explore.profile import _boolean_shaped_flag_note

    assert _boolean_shaped_flag_note("is_active", "VARCHAR", None, None) is None


def test_boolean_shaped_flag_end_to_end_real_duckdb(tmp_path: Path):
    """The issue's own four acceptance scenarios, in one table: a *_yn column
    with five values reports the count; a clean two-value flag and a genuinely
    BOOLEAN column stay silent; a three-valued flag still fires."""

    import duckdb

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter
    from exmergo_dex_core.explore.profile import profile as profile_fn

    db_path = tmp_path / "boolean_flag.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE raw_workspaces ("
        "primary_ws_yn VARCHAR, has_discount VARCHAR, is_native_bool BOOLEAN, "
        "onboarding_stage_flag VARCHAR)"
    )
    yn_values = ["Y", "N", "Yes", "No", "1"]
    stage_values = ["new", "active", "churned"]
    rows = [
        (yn_values[i % 5], "Y" if i % 2 == 0 else "N", True, stage_values[i % 3])
        for i in range(100)
    ]
    conn.executemany("INSERT INTO raw_workspaces VALUES (?, ?, ?, ?)", rows)
    conn.close()

    adapter = DuckDBAdapter(path=db_path)
    try:
        (dataset,) = profile_fn(adapter, ["boolean_flag.main.raw_workspaces"])
    finally:
        adapter.close()

    notes = " ".join(dataset.data_quality)
    assert "primary_ws_yn looks boolean-shaped by name" in notes
    assert "5 distinct non-null values" in notes
    assert "onboarding_stage_flag looks boolean-shaped by name" in notes
    assert "3 distinct non-null values" in notes
    assert "`explore profile`" in notes
    for token in ("Y=", "Yes=", "No=", "1=", "new=", "active=", "churned="):
        assert token not in notes
    assert "has_discount" not in notes
    assert "is_native_bool" not in notes
    yn = next(column for column in dataset.columns if column.name == "primary_ws_yn")
    assert yn.value_domain is not None
    assert {item.value for item in yn.value_domain.values} == {
        "Y",
        "N",
        "Yes",
        "No",
        "1",
    }


# --- pii_overrides: the durable human decision ---------------------------------


def _write_overrides(entries: list[str]) -> None:
    from exmergo_dex_core.config import DexConfig, PIIOverride, save_config

    save_config(
        DexConfig(pii_overrides=[PIIOverride(column=e) for e in entries]),
    )


def test_pii_override_clears_flag_with_audit_and_survives_reprofile(
    tpch_names_duckdb: Path, capsys
):
    _write_overrides(["tpch_names.main.hosts.name"])
    for _ in range(2):  # the second run proves the override survives re-profiling
        payload = _run(
            ["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)], capsys
        )
        (dataset,) = payload["data"]["datasets"]
        person = {c["name"]: c for c in dataset["columns"]}["name"]
        # The override cleared the only flag, so `pii` is null on every column
        # and is suppressed rather than repeated (#290): absent here, named there.
        assert "pii" not in person
        assert "pii" in dataset["suppressed_fields"]
        assert person["pii_overridden"] == "name", "the audit trail"
        assert any("pii_overrides" in n for n in payload["data"]["notes"])


def test_pii_override_matching_no_column_warns(tpch_names_duckdb: Path, capsys):
    _write_overrides(["tpch_names.main.hosts.nmae"])
    rc = main(["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert any("matches no column" in w for w in payload["warnings"])
    (dataset,) = payload["data"]["datasets"]
    person = {c["name"]: c for c in dataset["columns"]}["name"]
    assert person["pii"] is not None, "a typo must not clear anything"


# --- pii_overrides pattern form (column_name + scope): issue #106 --------------


def _write_pattern_override(column_name: str, scope: str) -> None:
    from exmergo_dex_core.config import DexConfig, PIIOverride, save_config

    save_config(
        DexConfig(pii_overrides=[PIIOverride(column_name=column_name, scope=scope)]),
    )


def test_pii_override_pattern_clears_flag_with_audit(tpch_names_duckdb: Path, capsys):
    _write_pattern_override("name", "tpch_names.main.*")
    payload = _run(
        ["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    person = {c["name"]: c for c in dataset["columns"]}["name"]
    assert "pii" not in person  # suppressed as null on every column (#290)
    assert "pii" in dataset["suppressed_fields"]
    assert person["pii_overridden"] == "name", "the audit trail"
    assert any("pii_overrides" in n for n in payload["data"]["notes"])


def test_pii_override_pattern_scope_excludes_non_matching_dataset(
    tpch_names_duckdb: Path, capsys
):
    _write_pattern_override("name", "tpch_names.main.other_*")
    payload = _run(
        ["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    person = {c["name"]: c for c in dataset["columns"]}["name"]
    assert person["pii"] is not None, "a non-matching scope must not clear anything"


def test_pii_override_pattern_matching_no_column_warns(tpch_names_duckdb: Path, capsys):
    _write_pattern_override("nmae", "tpch_names.main.*")
    rc = main(["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert any("matches no column" in w for w in payload["warnings"])


def test_pii_override_pattern_matching_zero_tables_stays_silent(
    tpch_names_duckdb: Path, capsys
):
    # A scope naming an entity that hasn't landed yet must not warn: that's
    # the whole point of the pattern form (new tables land under scope later).
    _write_pattern_override("name", "no_such_db.*")
    payload = _run(
        ["explore", "profile", "hosts", "--path", str(tpch_names_duckdb)], capsys
    )
    assert payload["warnings"] == []


def test_pii_override_pattern_clears_across_multiple_tables():
    """The point of the pattern form: one config entry clears the same
    structurally identical column on every table its scope glob matches, and
    leaves it alone outside that scope."""

    from exmergo_dex_core.adapters.base import ColumnAggregate, ColumnMeta, ObjectMeta
    from exmergo_dex_core.config import PIIOverride, pii_override_paths
    from exmergo_dex_core.explore import profile as profile_mod

    class _Recorder:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.shape_requests: list[set[str]] = []

        def table_metadata(self, identifier):
            columns = [ColumnMeta("document_name", "VARCHAR", True, 0)]
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name=identifier,
                row_count=1,
                byte_size=None,
                column_count=len(columns),
            )
            return meta, columns

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.shape_requests.append(set(shape_stats or set()))
            return [ColumnAggregate(c.name, 0.0, 1, False, None, None) for c in columns]

    adapter = _Recorder()
    matcher = pii_override_paths(
        [PIIOverride(column_name="document_name", scope="db.raw_*")]
    )
    datasets = profile_mod.profile(
        adapter,
        ["db.raw_orders_dev", "db.raw_users_qa", "db.other_table"],
        pii_overrides=matcher,
    )
    by_id = {d.identifier: d for d in datasets}
    assert by_id["db.raw_orders_dev"].columns[0].pii is None
    assert by_id["db.raw_orders_dev"].columns[0].pii_overridden is not None
    assert by_id["db.raw_users_qa"].columns[0].pii is None
    assert by_id["db.raw_users_qa"].columns[0].pii_overridden is not None
    # Outside the scope glob, the same-named column is untouched.
    assert by_id["db.other_table"].columns[0].pii is not None
    assert by_id["db.other_table"].columns[0].pii_overridden is None
    # No shape SQL spent on the two overridden columns; only the unmatched one.
    assert adapter.shape_requests == [set(), set(), {"document_name"}]


# --- blob-type column exclusion -------------------------------------------------


def test_blob_column_excluded_by_default_with_note(blob_duckdb: Path, capsys):
    payload = _run(
        ["explore", "profile", "sessions", "--path", str(blob_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    columns = {c["name"]: c for c in dataset["columns"]}
    payload_col = columns["payload"]
    assert payload_col["null_fraction"] is None
    assert payload_col["distinct_count"] is None
    # The informative sibling column is untouched by the exclusion.
    assert columns["id"]["distinct_count"] == 3
    note = next(n for n in dataset["data_quality"] if "blob-type column" in n)
    assert "payload" in note
    assert "blob_overrides" in note


def _write_blob_overrides(entries: list[str]) -> None:
    from exmergo_dex_core.config import BlobOverride, DexConfig, save_config

    save_config(DexConfig(blob_overrides=[BlobOverride(column=e) for e in entries]))


def test_blob_override_restores_stats(blob_duckdb: Path, capsys):
    _write_blob_overrides(["blob.main.sessions.payload"])
    payload = _run(
        ["explore", "profile", "sessions", "--path", str(blob_duckdb)], capsys
    )
    (dataset,) = payload["data"]["datasets"]
    payload_col = {c["name"]: c for c in dataset["columns"]}["payload"]
    assert payload_col["null_fraction"] == pytest.approx(1 / 3)
    assert payload_col["distinct_count"] == 2
    assert not any("blob-type column" in n for n in dataset["data_quality"])


def test_profile_include_blobs_param_matches_by_identifier_column(blob_duckdb: Path):
    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    adapter = DuckDBAdapter(blob_duckdb)
    try:
        (dataset,) = profile(
            adapter,
            ["blob.main.sessions"],
            include_blobs={"blob.main.sessions.payload"},
        )
    finally:
        adapter.close()
    payload_col = {c.name: c for c in dataset.columns}["payload"]
    assert payload_col.null_fraction is not None
    assert payload_col.distinct_count is not None


def test_non_unique_id_gets_fan_out_warning(airbnb_duckdb: Path, capsys):
    payload = _run(
        ["explore", "profile", "RAW_HOSTS", "--path", str(airbnb_duckdb)], capsys
    )
    hosts = payload["data"]["datasets"][0]
    warning = next(n for n in hosts["data_quality"] if "not unique" in n)
    assert "ID is not unique: ~2 distinct over 3 rows" in warning
    assert "fan out" in warning
    # With no unique column at all, the grain is explicitly unknown, not silent.
    assert any("grain unknown" in n for n in hosts["data_quality"])
    assert hosts["candidate_keys"] == []
    assert hosts["grain"] is None


# --- progress reporting -------------------------------------------------------


def test_fast_run_emits_no_stderr_and_one_envelope(airbnb_duckdb: Path, capfd):
    """The contract guard: a fast local run stays completely silent on stderr and
    still emits exactly one JSON envelope on stdout, so the progress plumbing
    never contaminates the boundary."""

    rc = main(
        [
            "explore",
            "profile",
            "RAW_HOSTS",
            "RAW_LISTINGS",
            "RAW_REVIEWS",
            "--path",
            str(airbnb_duckdb),
        ]
    )
    captured = capfd.readouterr()
    assert rc == 0, captured.out
    assert captured.err == ""  # fast run → no progress lines
    assert captured.out.count("\n") == 1  # exactly one envelope
    assert json.loads(captured.out)["status"] == "ok"


def test_profile_reporter_emits_progress_on_a_slow_run(airbnb_duckdb: Path):
    """Drive the emission path directly: a reporter forced past first_after over a
    StringIO stream produces the throttled per-object lines, proving profile()
    advances it once per profiled object."""

    import io

    from exmergo_dex_core.adapters.duckdb import DuckDBAdapter

    now = [0.0]
    stream = io.StringIO()
    reporter = ProgressReporter(
        3,
        "profiled",
        "objects",
        stream=stream,
        clock=lambda: now[0],
        interval=0.0,  # no throttle: every advance past first_after emits
    )
    now[0] = PROGRESS_FIRST_AFTER + 0.1  # every advance is past the threshold

    adapter = DuckDBAdapter(airbnb_duckdb)
    try:
        identifiers = [m.identifier for m in adapter.list_objects()]
        profile(adapter, identifiers[:3], progress=reporter)
    finally:
        adapter.close()

    lines = stream.getvalue().splitlines()
    # The final object is announced by done(), not advance(); advance() fires for
    # the first two of three objects.
    assert lines == ["dex: profiled 1/3 objects", "dex: profiled 2/3 objects"]
    reporter.done()
    assert stream.getvalue().endswith("dex: profiled 3/3 objects\n")


def test_clean_table_gets_no_warnings_and_a_grain(airbnb_duckdb: Path, capsys):
    payload = _run(
        ["explore", "profile", "RAW_LISTINGS", "--path", str(airbnb_duckdb)], capsys
    )
    listings = payload["data"]["datasets"][0]
    assert listings["data_quality"] == []
    assert ["ID"] in listings["candidate_keys"]
    assert listings["grain"] == ["ID"]


def test_repeated_foreign_key_is_not_warned_as_broken_grain(duckdb_file: Path, capsys):
    """orders.customer_id repeats by design (a child table); only the table's own
    key column may trigger the fan-out warning."""

    payload = _run(["explore", "profile", "orders", "--path", str(duckdb_file)], capsys)
    orders = payload["data"]["datasets"][0]
    assert not any("customer_id" in n for n in orders["data_quality"])


def test_profile_accepts_comma_separated_objects(airbnb_duckdb: Path, capsys):
    payload = _run(
        [
            "explore",
            "profile",
            "RAW_HOSTS,RAW_LISTINGS, RAW_REVIEWS",
            "--path",
            str(airbnb_duckdb),
        ],
        capsys,
    )
    names = {d["identifier"].split(".")[-1] for d in payload["data"]["datasets"]}
    assert names == {"RAW_HOSTS", "RAW_LISTINGS", "RAW_REVIEWS"}


# --- persistence: profile writes through to the .dex/ cache ---------------------


def _profile(objects: list[str], db: Path, repo: Path, capsys, *flags: str) -> dict:
    return _run(
        [
            "explore",
            "profile",
            *objects,
            "--path",
            str(db),
            "--repo-root",
            str(repo),
            *flags,
        ],
        capsys,
    )


def _map(db: Path, repo: Path, capsys) -> dict:
    return _run(["explore", "map", "--path", str(db), "--repo-root", str(repo)], capsys)


def _dataset(cache: DexCache, suffix: str) -> Dataset:
    return next(d for d in cache.datasets if d.identifier.endswith(f".{suffix}"))


def test_profile_writes_cache_when_none_exists(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    repo = tmp_path / "repo"
    repo.mkdir()
    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)

    assert (repo / ".dex" / "cache.json").is_file()
    assert payload["data"]["cache_path"].endswith("cache.json")
    assert payload["data"]["updated_at"]
    assert any("created the exploration cache" in n for n in payload["data"]["notes"])
    assert any("explore map" in n for n in payload["data"]["notes"])

    cache = FilesystemStore(repo).load_cache()
    assert [d.identifier.split(".")[-1] for d in cache.datasets] == ["RAW_HOSTS"]
    assert cache.datasets[0].columns, "the firewall needs columns to allow queries"
    assert cache.relationships == []
    assert cache.provenance.connector == "duckdb"
    assert cache.provenance.created_at == cache.provenance.updated_at


def test_profile_merges_into_existing_map_preserving_relationships_and_rank(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    repo = tmp_path / "repo"
    repo.mkdir()
    _map(airbnb_duckdb, repo, capsys)
    store = FilesystemStore(repo)
    before = store.load_cache()
    rels_before = [r.model_dump() for r in before.relationships]
    assert rels_before, "the airbnb fixture has inferable joins"
    hosts_before = _dataset(before, "RAW_HOSTS")
    assert hosts_before.rank_score is not None

    # --refresh forces the re-profile: without it the just-mapped profile is a
    # fresh cache hit, which the reuse tests below cover; here the merge path is
    # what's under test.
    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys, "--refresh")
    after = store.load_cache()

    assert [r.model_dump() for r in after.relationships] == rels_before
    assert {d.identifier for d in after.datasets} == {
        d.identifier for d in before.datasets
    }
    hosts_after = _dataset(after, "RAW_HOSTS")
    assert hosts_after.rank_score == hosts_before.rank_score
    assert after.provenance.created_at == before.provenance.created_at
    assert after.provenance.updated_at >= before.provenance.updated_at
    note = next(n for n in payload["data"]["notes"] if "merged" in n)
    assert "1 refreshed, 0 added" in note
    assert "relationships preserved" in note


def test_profile_refresh_forces_reprofile_updates_profiled_at(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    repo = tmp_path / "repo"
    repo.mkdir()
    _map(airbnb_duckdb, repo, capsys)
    store = FilesystemStore(repo)
    before = store.load_cache()
    old = _dataset(before, "RAW_HOSTS")
    reviews_stamp = _dataset(before, "RAW_REVIEWS").profiled_at
    assert old.profiled_at is not None

    _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys, "--refresh")
    after = store.load_cache()
    new = _dataset(after, "RAW_HOSTS")
    assert new.profiled_at > old.profiled_at, "the fresh measurement wins"
    assert new.rank_score == old.rank_score
    # A table neither re-profiled nor requested keeps its older stamp.
    assert _dataset(after, "RAW_REVIEWS").profiled_at == reviews_stamp


def test_profile_reuses_fresh_cached_profile(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    """`explore profile` on a table `explore map` just profiled serves the
    cached profile free: nothing is re-scanned, the profile is still returned,
    and the stamp is untouched (issue #128)."""

    repo = tmp_path / "repo"
    repo.mkdir()
    _map(airbnb_duckdb, repo, capsys)
    store = FilesystemStore(repo)
    stamp_before = _dataset(store.load_cache(), "RAW_HOSTS").profiled_at

    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)
    assert payload["data"]["profiled_count"] == 0
    assert payload["data"]["cache_hit_count"] == 1
    # The cached profile is still served, columns and all, so a follow-on
    # `explore query` on it works without a second scan.
    served = payload["data"]["datasets"]
    assert [d["identifier"].split(".")[-1] for d in served] == ["RAW_HOSTS"]
    assert served[0]["columns"]
    assert any("reused 1 fresh cached profile" in n for n in payload["data"]["notes"])
    assert _dataset(store.load_cache(), "RAW_HOSTS").profiled_at == stamp_before

    # --refresh forces the re-scan even though the cache is fresh.
    refreshed = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys, "--refresh")
    assert refreshed["data"]["profiled_count"] == 1
    assert refreshed["data"]["cache_hit_count"] == 0


def test_a_cache_written_before_the_current_schema_version_is_not_reused(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    """A profile written by an older cache schema can carry verdicts this
    version would no longer reach (a composite key later recognized as an
    artifact of a near-unique column). Reusing one would keep a superseded
    answer alive and keep a metered connector paying to re-check it, so the
    bump heals itself on the next profile instead of needing `--refresh`."""

    from exmergo_dex_core.cache import CACHE_SCHEMA_VERSION

    repo = tmp_path / "repo"
    repo.mkdir()
    _map(airbnb_duckdb, repo, capsys)
    store = FilesystemStore(repo)

    stale = store.load_cache()
    stale.schema_version = CACHE_SCHEMA_VERSION - 1
    store.save_cache(stale)

    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)
    assert payload["data"]["profiled_count"] == 1
    assert payload["data"]["cache_hit_count"] == 0
    # And the re-scan writes the current version back, so it happens once.
    assert store.load_cache().schema_version == CACHE_SCHEMA_VERSION


def test_profile_freshness_zero_disables_reuse(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    repo = tmp_path / "repo"
    repo.mkdir()
    save_config(DexConfig(profile_freshness_hours=0.0), repo)
    _map(airbnb_duckdb, repo, capsys)
    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)
    assert payload["data"]["profiled_count"] == 1
    assert payload["data"]["cache_hit_count"] == 0


def test_profile_reprofiles_only_the_schema_changed_object(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    """When one requested table's schema drifts between runs, `explore profile`
    re-scans only it; the rest stay fresh cache hits."""

    duckdb = pytest.importorskip("duckdb")
    repo = tmp_path / "repo"
    repo.mkdir()
    _map(airbnb_duckdb, repo, capsys)

    conn = duckdb.connect(str(airbnb_duckdb))
    conn.execute("ALTER TABLE RAW_HOSTS ADD COLUMN extra VARCHAR")
    conn.close()

    payload = _profile(["RAW_HOSTS", "RAW_LISTINGS"], airbnb_duckdb, repo, capsys)
    assert payload["data"]["profiled_count"] == 1
    assert payload["data"]["cache_hit_count"] == 1
    hosts = next(
        d for d in payload["data"]["datasets"] if d["identifier"].endswith(".RAW_HOSTS")
    )
    assert any(c["name"] == "extra" for c in hosts["columns"]), (
        "the re-profile saw the new column"
    )


def test_profile_inserts_new_dataset(airbnb_duckdb: Path, tmp_path: Path, capsys):
    repo = tmp_path / "repo"
    repo.mkdir()
    _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)
    payload = _profile(["RAW_LISTINGS"], airbnb_duckdb, repo, capsys)

    cache = FilesystemStore(repo).load_cache()
    names = {d.identifier.split(".")[-1] for d in cache.datasets}
    assert names == {"RAW_HOSTS", "RAW_LISTINGS"}
    assert _dataset(cache, "RAW_LISTINGS").rank_score is None
    note = next(n for n in payload["data"]["notes"] if "merged" in n)
    assert "0 refreshed, 1 added" in note


def test_profile_connector_mismatch_replaces_cache(
    airbnb_duckdb: Path, tmp_path: Path, capsys
):
    repo = tmp_path / "repo"
    repo.mkdir()
    seeded = DexCache(
        datasets=[
            Dataset(
                identifier="proj.ds.t",
                columns=[ColumnProfile(name="id", data_type="INTEGER")],
            )
        ],
        relationships=[
            Relationship(
                from_dataset="proj.ds.t",
                from_columns=["id"],
                to_dataset="proj.ds.u",
                to_columns=["id"],
            )
        ],
    )
    seeded.provenance.connector = "bigquery"
    seeded.provenance.created_at = "2020-01-01T00:00:00+00:00"
    FilesystemStore(repo).save_cache(seeded)

    payload = _profile(["RAW_HOSTS"], airbnb_duckdb, repo, capsys)
    cache = FilesystemStore(repo).load_cache()
    assert cache.provenance.connector == "duckdb"
    assert [d.identifier.split(".")[-1] for d in cache.datasets] == ["RAW_HOSTS"]
    assert cache.relationships == []
    assert cache.provenance.created_at != "2020-01-01T00:00:00+00:00"
    note = next(n for n in payload["data"]["notes"] if "bigquery" in n)
    assert "explore map" in note


def test_merge_profiles_carries_rank_and_preserves_relationships():
    from exmergo_dex_core.explore.commands import _merge_profiles

    def _prior() -> DexCache:
        prior = DexCache(
            datasets=[
                Dataset(
                    identifier="db.s.a",
                    rank_score=0.9,
                    columns=[ColumnProfile(name="id", data_type="INTEGER")],
                    profiled_at="2026-01-01T00:00:00+00:00",
                ),
                Dataset(
                    identifier="db.s.b",
                    rank_score=0.5,
                    columns=[ColumnProfile(name="id", data_type="INTEGER")],
                    profiled_at="2026-01-01T00:00:00+00:00",
                ),
            ],
            relationships=[
                Relationship(
                    from_dataset="db.s.b",
                    from_columns=["a_id"],
                    to_dataset="db.s.a",
                    to_columns=["id"],
                )
            ],
        )
        prior.provenance.connector = "duckdb"
        prior.provenance.created_at = "2026-01-01T00:00:00+00:00"
        return prior

    now = datetime(2026, 7, 13, tzinfo=UTC)

    def _fresh() -> list[Dataset]:
        # A fresh list per scenario: the merge carries rank onto these objects.
        return [
            Dataset(
                identifier="db.s.a",
                columns=[ColumnProfile(name="id", data_type="INTEGER")],
                profiled_at=now.isoformat(),
            ),
            Dataset(
                identifier="db.s.c",
                columns=[ColumnProfile(name="id", data_type="INTEGER")],
                profiled_at=now.isoformat(),
            ),
        ]

    cache, stats = _merge_profiles(_prior(), _fresh(), "duckdb", now)
    by_id = {d.identifier: d for d in cache.datasets}
    assert by_id["db.s.a"].rank_score == 0.9, "map's ranking is carried forward"
    assert by_id["db.s.a"].profiled_at == now.isoformat()
    assert by_id["db.s.b"].profiled_at == "2026-01-01T00:00:00+00:00", "untouched"
    assert by_id["db.s.c"].rank_score is None, "never ranked"
    assert len(cache.relationships) == 1, "preserved by default"
    assert cache.provenance.created_at == "2026-01-01T00:00:00+00:00"
    assert stats["merged"] is True
    assert stats["refreshed"] == 1 and stats["added"] == 1
    assert stats["replaced_connector"] is None

    # Connector mismatch: the prior is dropped wholesale, created_at resets.
    cache, stats = _merge_profiles(_prior(), [_fresh()[0]], "postgres", now)
    assert [d.identifier for d in cache.datasets] == ["db.s.a"]
    assert cache.datasets[0].rank_score is None
    assert cache.relationships == []
    assert cache.provenance.connector == "postgres"
    assert cache.provenance.created_at == now.isoformat()
    assert stats["replaced_connector"] == "duckdb"

    # Passing relationships replaces the prior set (the relationships command).
    replacement = [
        Relationship(
            from_dataset="db.s.c",
            from_columns=["a_id"],
            to_dataset="db.s.a",
            to_columns=["id"],
        )
    ]
    cache, _ = _merge_profiles(
        _prior(), _fresh(), "duckdb", now, relationships=replacement
    )
    assert cache.relationships == replacement


# --- exact-count escalation ----------------------------------------------------


def test_near_unique_key_escalates_to_exact_and_confirms_grain(
    near_unique_duckdb: Path, capsys
):
    payload = _run(
        ["explore", "profile", "results", "--path", str(near_unique_duckdb)], capsys
    )
    results = payload["data"]["datasets"][0]
    key = {c["name"]: c for c in results["columns"]}["resultId"]
    assert key["distinct_count"] == 50000
    assert key["distinct_count_exact"] is True
    assert key["is_unique"] is True
    assert ["resultId"] in results["candidate_keys"]
    assert results["grain"] == ["resultId"]
    assert not any("not unique" in n for n in results["data_quality"])
    assert not any("grain unknown" in n for n in results["data_quality"])


def test_true_duplicates_still_warn_with_exact_counts(near_unique_duckdb: Path, capsys):
    payload = _run(
        ["explore", "profile", "dupes", "--path", str(near_unique_duckdb)], capsys
    )
    dupes = payload["data"]["datasets"][0]
    warning = next(n for n in dupes["data_quality"] if "not unique" in n)
    assert "id is not unique: 45000 distinct over 50000 rows" in warning
    assert "fan out" in warning


class _StubAdapter:
    """Metadata-only double: crafted approximate aggregates, recorded escalations
    and composite probes. ``combos`` maps a column tuple to its exact distinct
    combination count; unlisted tuples come back just below the row count, so
    they read as probed-but-not-unique. ``types`` overrides the declared type of
    named columns (everything else is INTEGER), which is what the measure and
    ordinal rules read."""

    name = "stub"
    dialect = "duckdb"

    def __init__(
        self,
        rows: int,
        approx: dict[str, int],
        nulls: dict[str, float] | None = None,
        combos: dict[tuple[str, ...], int] | None = None,
        domains: dict[str, object] | None = None,
        types: dict[str, str] | None = None,
    ):
        self.rows = rows
        self.approx = approx
        self.nulls = nulls or {}
        self.combos = combos or {}
        self.domains = domains or {}
        self.types = types or {}
        self.calls: list[list[str]] = []
        self.combo_calls: list[list[list[str]]] = []
        self.domain_calls: list[list[str]] = []

    def table_metadata(self, identifier):
        from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

        meta = ObjectMeta(
            identifier=identifier,
            object_type="table",
            schema="s",
            name=identifier.rsplit(".", 1)[-1],
            row_count=self.rows,
            byte_size=None,
            column_count=len(self.approx),
        )
        columns = [
            ColumnMeta(
                name=n,
                data_type=self.types.get(n, "INTEGER"),
                nullable=True,
                ordinal=i,
            )
            for i, n in enumerate(self.approx)
        ]
        return meta, columns

    def column_aggregates(
        self,
        identifier,
        columns,
        *,
        safe_min_max=None,
        shape_stats=None,
        type_stats=None,
        key_shape_stats=None,
        temporal_stats=None,
    ):
        from exmergo_dex_core.adapters.base import ColumnAggregate

        return [
            ColumnAggregate(
                name=c.name,
                null_fraction=self.nulls.get(c.name, 0.0),
                distinct_count=self.approx[c.name],
                is_unique=False,
                min_value=None,
                max_value=None,
            )
            for c in columns
        ]

    def exact_distinct_counts(self, identifier, columns):
        self.calls.append(list(columns))
        return {n: (self.rows if n == "overshoot" else self.rows - 10) for n in columns}

    def distinct_combination_counts(self, identifier, combinations):
        self.combo_calls.append([list(c) for c in combinations])
        return {
            tuple(c): self.combos.get(tuple(c), self.rows - 10) for c in combinations
        }

    def value_domain_counts(self, identifier, columns, *, limit):
        self.domain_calls.append(list(columns))
        return {n: self.domains[n] for n in columns if n in self.domains}


def test_escalation_policy_is_bounded_and_targeted():
    from exmergo_dex_core.explore import profile as profile_mod

    # An approx overshooting the row count (the field signature of a real key),
    # ten in-band columns to overflow the cap, and one far below the band.
    approx = {
        "overshoot": 1010,
        **{f"near_{i}": 950 + i for i in range(10)},
        "low": 600,
    }
    adapter = _StubAdapter(rows=1000, approx=approx)
    datasets = profile_mod.profile(adapter, ["db.s.t"])

    assert len(adapter.calls) == 1, "all escalations batch into one adapter call"
    chosen = adapter.calls[0]
    assert len(chosen) == 8
    assert "overshoot" in chosen, "smallest gaps win and overshoot's gap is 10"
    assert "low" not in chosen
    assert "near_0" not in chosen and "near_1" not in chosen

    cols = {c.name: c for c in datasets[0].columns}
    assert cols["overshoot"].distinct_count == 1000
    assert cols["overshoot"].distinct_count_exact is True
    assert cols["overshoot"].is_unique is True
    assert cols["near_9"].distinct_count == 990
    assert cols["near_9"].is_unique is False
    assert cols["low"].distinct_count == 600
    assert cols["low"].distinct_count_exact is False


def test_adapter_without_exact_counts_degrades_gracefully():
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(rows=1000, approx={"id": 990})
    adapter.exact_distinct_counts = None  # shadow the method: adapter can't escalate
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    col = datasets[0].columns[0]
    assert col.distinct_count == 990
    assert col.distinct_count_exact is False
    # In the noise band and unproven: no non-uniqueness verdict.
    assert not any("not unique" in n for n in datasets[0].data_quality)


# --- catalog-blind escalation (issue #896) --------------------------------------
#
# A Postgres view or a table nobody has analyzed reports no planner
# statistics, so distinct counts arrive as None and the near-unique pass
# has nothing to escalate. The null-free columns among them are exactly the
# columns that could prove as single-column keys, so they escalate too.


class _CatalogBlindStubAdapter:
    """Fake adapter whose distinct counts are None where the catalog has
    none, with exact counts supplied per column like a real scan would."""

    def __init__(self, rows, approx, exact, nulls=None, skipped=()):
        from exmergo_dex_core.adapters.base import ColumnMeta, ObjectMeta

        self._meta_cls = ObjectMeta
        self._col_cls = ColumnMeta
        self.rows = rows
        self.approx = approx
        self.exact = exact
        self.nulls = nulls or {}
        self.skipped = set(skipped)
        self.calls = []

    def table_metadata(self, identifier):
        columns = [
            self._col_cls(name=n, data_type="BIGINT", nullable=True, ordinal=i)
            for i, n in enumerate(self.approx)
        ]
        return (
            self._meta_cls(
                identifier=identifier,
                object_type="table",
                schema="s",
                name=identifier.rsplit(".", 1)[-1],
                row_count=self.rows,
                byte_size=None,
                column_count=len(self.approx),
            ),
            columns,
        )

    def column_aggregates(
        self,
        identifier,
        columns,
        *,
        safe_min_max=None,
        shape_stats=None,
        type_stats=None,
        key_shape_stats=None,
        temporal_stats=None,
    ):
        from exmergo_dex_core.adapters.base import ColumnAggregate

        return [
            ColumnAggregate(
                name=c.name,
                null_fraction=self.nulls.get(c.name, 0.0),
                distinct_count=self.approx[c.name],
                distinct_count_missing=(
                    self.approx[c.name] is None and c.name not in self.skipped
                ),
                is_unique=False,
                min_value=None,
                max_value=None,
            )
            for c in columns
        ]

    def exact_distinct_counts(self, identifier, columns):
        self.calls.append(list(columns))
        return {n: self.exact[n] for n in columns if n in self.exact}

    def distinct_combination_counts(self, identifier, combinations):
        return {}

    def value_domain_counts(self, identifier, columns, *, limit):
        return {}


def test_catalog_blind_column_escalates_to_exact_and_proves_key():
    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _CatalogBlindStubAdapter(
        rows=100,
        approx={"id": None, "val": None},
        exact={"id": 100, "val": 60},
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])

    assert len(adapter.calls) == 1, "both passes batch into one adapter call"
    cols = {c.name: c for c in datasets[0].columns}
    assert cols["id"].distinct_count == 100
    assert cols["id"].distinct_count_exact is True
    assert cols["id"].is_unique is True
    assert cols["val"].distinct_count == 60
    assert cols["val"].distinct_count_exact is True
    assert cols["val"].is_unique is False
    assert rel_mod.candidate_keys(datasets[0]) == [["id"]]


def test_catalog_blind_columns_share_cap_with_near_unique():
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _CatalogBlindStubAdapter(
        rows=1000,
        approx={f"near_{i}": 990 + i for i in range(5)}
        | {f"blind_{i}": None for i in range(5)},
        exact={f"blind_{i}": 500 for i in range(5)}
        | {f"near_{i}": 990 + i for i in range(5)},
    )
    profile_mod.profile(adapter, ["db.s.t"])

    assert len(adapter.calls) == 1
    chosen = adapter.calls[0]
    assert len(chosen) == 8, "the cap binds across both passes"
    assert all(f"near_{i}" in chosen for i in range(5))
    assert chosen[5:] == ["blind_0", "blind_1", "blind_2"]


def test_catalog_blind_column_with_nulls_not_escalated():
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _CatalogBlindStubAdapter(
        rows=100,
        approx={"id": None},
        exact={"id": 100},
        nulls={"id": 0.5},
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])

    assert adapter.calls == [], "a nullable column can never prove as a key"
    assert datasets[0].columns[0].distinct_count is None
    assert datasets[0].columns[0].is_unique is False


def test_column_the_adapter_skipped_is_never_counted_exactly():
    """A skipped type reports no count too, and one the warehouse cannot group
    would fail the whole statement (#1050)."""

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _CatalogBlindStubAdapter(
        rows=100,
        approx={"payload": None, "id": None},
        exact={"id": 100, "payload": 100},
        skipped={"payload"},
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])

    assert adapter.calls == [["id"]]
    cols = {c.name: c for c in datasets[0].columns}
    assert cols["payload"].null_fraction == 0.0
    assert cols["payload"].distinct_count is None
    assert rel_mod.candidate_keys(datasets[0]) == [["id"]]


def test_id_shaped_catalog_blind_columns_rank_first():
    from exmergo_dex_core.explore import profile as profile_mod

    names = [f"f{i}" for i in range(9)] + ["customer_id"]
    adapter = _CatalogBlindStubAdapter(
        rows=100,
        approx=dict.fromkeys(names),
        exact=dict.fromkeys(names, 50),
    )
    profile_mod.profile(adapter, ["db.s.t"])

    chosen = adapter.calls[0]
    assert len(chosen) == 8
    assert "customer_id" in chosen, "the key-shaped column must win a slot"
    assert "f7" not in chosen and "f8" not in chosen


# --- composite-key probing ------------------------------------------------------


def test_composite_probe_is_bounded_and_targeted():
    """Pairs are pruned on the distinct-product necessary condition, nullable
    columns never enter a key, the id-shaped/smallest-product ranking picks the
    grain-shaped pair first, and only the pair whose exact combination count
    equals the row count is proven."""

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={
            "order_key": 250,
            "line_no": 4,
            "qty": 30,
            "filler": 2,
            "commentId": 900,  # high-cardinality but nullable: never a key member
        },
        nulls={"commentId": 0.2},
        combos={("order_key", "line_no"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.line_items"])

    assert len(adapter.combo_calls) == 1, "all pairs batch into one adapter call"
    probed = adapter.combo_calls[0]
    # Survivors of the product test only (250*4 and 250*30 reach the row count
    # within HLL slack; every filler pair falls short), best-ranked first,
    # members ordered by descending cardinality.
    assert probed == [["order_key", "line_no"], ["order_key", "qty"]]
    assert not any("commentId" in pair for pair in probed)

    ds = datasets[0]
    assert ds.composite_keys == [["order_key", "line_no"]]
    assert ["order_key", "line_no"] in rel_mod.candidate_keys(ds)
    assert rel_mod.detect_grain(ds) == ["order_key", "line_no"]
    assert not any("grain unknown" in n for n in rel_mod.data_quality_notes(ds))


def test_composite_probe_caps_the_pair_count():
    from exmergo_dex_core.explore import profile as profile_mod

    # Twelve columns with geometrically spread cardinalities: every pair
    # survives the product test, so dozens of candidates reach the cut. The cap
    # is the only thing bounding the probe, which is the point: the redundancy
    # rule orders candidates and never removes one (#377).
    approx = {}
    for i in range(6):
        approx[f"a{i}_id"] = 32 * (2**i)
        approx[f"b{i}_id"] = 64 * (2**i)
    adapter = _StubAdapter(rows=1000, approx=approx)
    profile_mod.profile(adapter, ["db.s.t"])
    assert len(adapter.combo_calls) == 1
    assert len(adapter.combo_calls[0]) == 5  # _COMPOSITE_PAIR_CAP


def test_composite_probe_ranks_same_anchor_pairs_last_so_the_true_grain_survives():
    """#168: several pairs crossing one low-cardinality dimension with
    different, equally uninteresting partners must not consume the entire
    cap and crowd out the true grain, which can legitimately score worse on
    raw distinct-count product than that junk cluster."""

    from exmergo_dex_core.explore import profile as profile_mod

    # dim's five (dim, j_i) pairings all score identically (product == row
    # count) and are near-duplicates of each other -- only one should reach the
    # cap ahead of anything else as dim's representative. (date, dim) scores 5x
    # worse but is a genuinely different hypothesis and must still get a slot.
    approx = {"dim": 10, "date": 500, **{f"j{i}": 100 for i in range(1, 6)}}
    adapter = _StubAdapter(rows=1000, approx=approx, combos={("date", "dim"): 1000})
    datasets = profile_mod.profile(adapter, ["db.s.t"])

    assert len(adapter.combo_calls) == 1
    probed = adapter.combo_calls[0]
    assert ["date", "dim"] in probed
    dim_pairs = [pair for pair in probed if "dim" in pair]
    assert len(dim_pairs) == 2, probed  # (date, dim) plus one junk representative

    assert datasets[0].composite_keys == [["date", "dim"]]


def test_composite_probe_skipped_when_single_key_exists():
    from exmergo_dex_core.explore import profile as profile_mod

    # "overshoot" escalates to a proven unique single key, so the composite
    # probe would be pure waste and must not fire.
    adapter = _StubAdapter(
        rows=1000, approx={"overshoot": 1010, "order_key": 250, "line_no": 4}
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.combo_calls == []
    assert datasets[0].composite_keys == []


def test_adapter_without_combination_counts_degrades_gracefully():
    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _StubAdapter(rows=1000, approx={"order_key": 250, "line_no": 4})
    adapter.distinct_combination_counts = None  # shadow: adapter can't probe
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    ds = datasets[0]
    assert ds.composite_keys == []
    assert rel_mod.candidate_keys(ds) == []
    assert any("grain unknown" in n for n in rel_mod.data_quality_notes(ds))


def test_composite_grain_detected_end_to_end(composite_grain_duckdb: Path, capsys):
    """The TPCH LINEITEM shape: no single column is unique, the true grain is
    (order_key, line_number), and the profile proves it instead of reporting
    an unknown grain."""

    payload = _run(
        [
            "explore",
            "profile",
            "orders,line_items",
            "--path",
            str(composite_grain_duckdb),
        ],
        capsys,
    )
    ds = {d["identifier"].split(".")[-1]: d for d in payload["data"]["datasets"]}

    line_items = ds["line_items"]
    assert line_items["composite_keys"] == [["order_key", "line_number"]]
    assert ["order_key", "line_number"] in line_items["candidate_keys"]
    assert line_items["grain"] == ["order_key", "line_number"]
    assert not any("grain unknown" in n for n in line_items["data_quality"])

    # The sibling with a clean surrogate key keeps its single-column grain.
    orders = ds["orders"]
    assert orders["grain"] == ["order_key"]
    assert orders["composite_keys"] == []


def test_composite_probe_fills_the_cap_rather_than_discarding_the_grain():
    """#377: the redundancy rule orders candidates, it does not delete them.

    A parent-plus-line fact table, six rows. ``(customer_id, order_id)`` is two
    id-shaped columns so it ranks first, claims both anchors, and every pair
    reusing either scores within the redundancy ratio of it. Dropping those left
    two pairs probed out of a cap of five, one of them a pair that cannot be a
    key, and the grain never asked about at all.
    """

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _StubAdapter(
        rows=6,
        approx={"order_id": 4, "line_number": 2, "customer_id": 4, "amount": 4},
        combos={("order_id", "line_number"): 6},
    )
    datasets = profile_mod.profile(adapter, ["db.s.order_items"])

    probed = adapter.combo_calls[0]
    assert ["order_id", "line_number"] in probed
    # Six pairs clear the necessary condition and the cap is five, so five are
    # asked: no slot goes unused while a ranked candidate sits dropped.
    assert len(probed) == profile_mod._COMPOSITE_PAIR_CAP

    ds = datasets[0]
    assert ds.composite_keys == [["order_id", "line_number"]]
    assert rel_mod.detect_grain(ds) == ["order_id", "line_number"]
    assert not any("grain unknown" in n for n in rel_mod.data_quality_notes(ds))


def test_composite_probe_reports_the_minimal_grain_when_two_pairs_prove():
    """Filling the cap makes two proven composites reachable on one table, and
    consumers read the first entry as the grain. ``(order_id, product_id)`` is
    two id-shaped columns so it wins the probe ranking, but it is a superkey of
    the parent-plus-line grain, so the tighter pair has to come back first.

    ``product_id`` is kept well below the near-unique anchor bar on purpose. A
    decoy at 90%+ of the rows would be pruned as an anchor before it could be
    probed, and this test is about ordering two proven pairs rather than about
    that prune."""

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 250, "line_number": 4, "product_id": 300},
        combos={("order_id", "line_number"): 1000, ("product_id", "order_id"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.order_items"])

    ds = datasets[0]
    assert ds.composite_keys == [
        ["order_id", "line_number"],
        ["product_id", "order_id"],
    ]
    assert rel_mod.detect_grain(ds) == ["order_id", "line_number"]


def test_parent_line_grain_detected_end_to_end(parent_line_grain_duckdb: Path, capsys):
    """The same shape against a real warehouse: the decoy pair outranks the
    grain, both survive the necessary condition, and the profile reports the
    grain rather than no key at all."""

    payload = _run(
        [
            "explore",
            "profile",
            "order_items",
            "--path",
            str(parent_line_grain_duckdb),
        ],
        capsys,
    )
    ds = payload["data"]["datasets"][0]
    assert ds["composite_keys"] == [["order_id", "line_number"]]
    assert ds["grain"] == ["order_id", "line_number"]
    assert not any("grain unknown" in n for n in ds["data_quality"])


# --- artifact suppression in composite keys (#292) ------------------------------


def test_continuous_measure_columns_never_enter_a_composite_pair():
    """A money column pairs with anything high-cardinality and means nothing, so
    it leaves the pool before a pair is priced. Nothing here is near-unique, so
    this isolates the measure rule from the anchor rule."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 400, "grand_total": 700, "subtotal": 650, "status": 4},
        types={"grand_total": "DECIMAL(10,2)", "subtotal": "DECIMAL(10,2)"},
        # The junk pair would prove if it were ever asked.
        combos={("grand_total", "order_id"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.orders"])

    probed = adapter.combo_calls[0]
    assert not any("grand_total" in pair or "subtotal" in pair for pair in probed)
    assert ["order_id", "status"] in probed, probed
    assert datasets[0].composite_keys == []


def test_a_measure_named_in_integer_minor_units_is_still_a_measure():
    """Money stored as an integer count of cents survives the fractional-type
    test, so the name is what catches it. `qty` sits in the same table at low
    cardinality and must stay a key member, which is why a name never decides
    on its own."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 250, "amount_cents": 700, "qty": 30},
        combos={("amount_cents", "order_id"): 1000, ("order_id", "qty"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.orders"])

    probed = adapter.combo_calls[0]
    assert not any("amount_cents" in pair for pair in probed)
    assert probed == [["order_id", "qty"]]
    assert datasets[0].composite_keys == [["order_id", "qty"]]


def test_a_snowflake_style_numeric_ordinal_still_completes_the_grain():
    """Snowflake reports every NUMBER as the bare token FIXED with the scale
    dropped, so a type-only measure rule would delete `NUMBER(38,0)` key members
    on that whole connector. A low-cardinality ordinal is a bounded enumeration
    whatever its type string says."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 250, "fiscal_period": 24},
        types={"order_id": "FIXED", "fiscal_period": "FIXED"},
        combos={("order_id", "fiscal_period"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.order_facts"])

    assert datasets[0].composite_keys == [["order_id", "fiscal_period"]]


def test_a_pair_anchored_on_a_near_unique_column_is_never_probed():
    """The issue's shape at stub scale: `order_id` is unique on all but a
    handful of rows, so every high-cardinality column completes it. No pair is
    priced at all, the grain comes back unknown rather than wrong, and the note
    names the one column worth looking at."""

    from exmergo_dex_core.explore import profile as profile_mod
    from exmergo_dex_core.explore import relationships as rel_mod

    adapter = _StubAdapter(
        rows=1000,
        # Every one of these escalates to 990 exact, so all three are anchors.
        approx={
            "order_id": 950,
            "created_at": 980,
            "grand_total": 940,
            "customer_id": 400,
        },
        types={"created_at": "TIMESTAMP", "grand_total": "DECIMAL(10,2)"},
        # The artifact would prove if it were ever asked.
        combos={("order_id", "customer_id"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.orders"])
    ds = datasets[0]

    assert adapter.combo_calls == [], "no combination statement is issued at all"
    assert ds.composite_keys == []
    assert rel_mod.candidate_keys(ds) == []
    assert rel_mod.detect_grain(ds) is None

    notes = rel_mod.data_quality_notes(ds)
    closest = [n for n in notes if "closest thing to one" in n]
    assert len(closest) == 1, notes
    assert "order_id" in closest[0]
    # A near-unique timestamp is not news, and a measure is never the key
    # anyone meant, so neither is offered as the closest thing to a key.
    assert "created_at" not in closest[0] and "grand_total" not in closest[0]

    # The evidence is complete where the prose is bounded: every anchor whose
    # pairs were dropped is recorded, including the timestamp the note leaves
    # out, so a host reading key_evidence sees the whole suppression and a
    # human reading the notes gets the one column worth acting on.
    # `grand_total` never became an anchor because it left the pool as a
    # measure first, which is the documented test order.
    suppressed = [e for e in ds.key_evidence if e.status == "suppressed"]
    assert [e.columns for e in suppressed] == [["created_at"], ["order_id"]]
    assert all("already unique for 99.0% of rows" in e.reason for e in suppressed)


def test_a_near_unique_anchor_still_pairs_with_a_bounded_enumeration():
    """The over-reach guard, and why the anchor rule is a pair test rather than
    a member test. On a parent-line table where most orders have a single line,
    `order_id` is near-unique and `(order_id, line_number)` is still the real
    grain: a three-value partner separates the duplicates on purpose, where a
    wider one would separate them by accident."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 950, "line_number": 3},
        combos={("order_id", "line_number"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.order_items"])

    assert adapter.combo_calls[0] == [["order_id", "line_number"]]
    assert datasets[0].composite_keys == [["order_id", "line_number"]]


def test_the_measure_and_anchor_rules_do_not_apply_below_the_minimum_row_count():
    """Cardinality-versus-rows reasoning says nothing on a tiny table: every
    column looks near-unique and every measure looks continuous, so both rules
    would suppress grains rather than junk. The probe is nearly free at this
    size, so everything is asked and the exact count decides."""

    from exmergo_dex_core.explore import profile as profile_mod

    below = _StubAdapter(
        rows=profile_mod._COMPOSITE_MIN_ROWS - 1,
        approx={"order_id": 90, "amount": 95},
        types={"amount": "DOUBLE"},
        combos={("amount", "order_id"): profile_mod._COMPOSITE_MIN_ROWS - 1},
    )
    datasets = profile_mod.profile(below, ["db.s.t"])
    assert below.combo_calls[0] == [["amount", "order_id"]]
    assert datasets[0].composite_keys == [["amount", "order_id"]]

    at_bar = _StubAdapter(
        rows=profile_mod._COMPOSITE_MIN_ROWS,
        approx={"order_id": 90, "amount": 95},
        types={"amount": "DOUBLE"},
    )
    profile_mod.profile(at_bar, ["db.s.t"])
    # `amount` leaves the pool and one column cannot make a pair.
    assert at_bar.combo_calls == []


def test_key_evidence_reports_every_candidate_in_candidate_keys_order():
    """The invariant that keeps the two fields from drifting: the reported half
    of key_evidence is exactly candidate_keys, in order."""

    from exmergo_dex_core.explore import commands as cmd_mod
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_id": 250, "line_number": 4, "product_id": 300},
        combos={("order_id", "line_number"): 1000, ("product_id", "order_id"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.order_items"])
    cmd_mod._annotate_grain(datasets, None)
    ds = datasets[0]

    assert ds.candidate_keys == [
        ["order_id", "line_number"],
        ["product_id", "order_id"],
    ]
    reported = [e.columns for e in ds.key_evidence if e.status == "reported"]
    assert reported == ds.candidate_keys
    assert all(e.reason for e in ds.key_evidence)
    assert "it is the grain" in ds.key_evidence[0].reason
    assert "ranks behind order_id, line_number" in ds.key_evidence[1].reason


def test_a_near_unique_timestamp_does_not_get_the_enumeration_escape():
    """The escape exists for a parent identifier whose rows a position column
    enumerates. A near-unique timestamp is a per-row event time, so a
    low-cardinality dimension beside it separates rows by accident just as a
    wider partner would, and `(status, created_at)` is not a grain."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"created_at": 980, "status": 4, "customer_id": 300},
        types={"created_at": "TIMESTAMP"},
        combos={("created_at", "status"): 1000},
    )
    datasets = profile_mod.profile(adapter, ["db.s.events"])

    probed = (adapter.combo_calls or [[]])[0]
    assert not any("created_at" in pair for pair in probed), probed
    assert datasets[0].composite_keys == []


def test_a_near_unique_key_is_reported_instead_of_composites_built_on_it(
    near_unique_key_duckdb: Path, capsys
):
    """The issue's acceptance case, end to end against a real warehouse. Five
    combinations are genuinely unique on this table and every one of them is an
    artifact of `order_id`'s 110 duplicate rows, so none is reported: the grain
    comes back unknown and the duplicates come back exactly."""

    payload = _run(
        ["explore", "profile", "orders", "--path", str(near_unique_key_duckdb)],
        capsys,
    )
    ds = payload["data"]["datasets"][0]

    assert ds["row_count"] == 2037
    assert ds["candidate_keys"] == []
    assert ds["grain"] is None
    assert ds["composite_keys"] == []

    notes = " ".join(ds["data_quality"])
    assert (
        "order_id is not unique: 1927 distinct over 2037 rows (110 rows would "
        "have to be removed for it to be unique, so it is unique for 94.6% of "
        "rows)"
    ) in notes
    # The suppression is stated in prose as well as in the field, and it says
    # a probe ran, which is what separates this from a probe that never did.
    assert "suppressed every one of them as an artifact" in notes
    assert "order_id is the closest thing to one" in notes
    # Two notes, not four: one column's arithmetic is stated once.
    assert len(ds["data_quality"]) == 2, ds["data_quality"]
    # Exact numbers throughout: the distinct count was escalated and the column
    # has no nulls, so nothing here is marked approximate.
    assert "~" not in notes

    evidence = ds["key_evidence"]
    assert [e["columns"] for e in evidence if e["status"] == "reported"] == []
    # The two money columns never reach the evidence at all: they left the pool
    # as measures before the anchor test ran, which is the documented order.
    reasons = " ".join(e["reason"] for e in evidence)
    assert "subtotal" not in reasons and "grand_total" not in reasons
    # The near-unique timestamps do appear, but as anchors whose pairs were
    # dropped, never as a member of a key that was reported.
    suppressed = sorted(tuple(e["columns"]) for e in evidence)
    assert suppressed == [("created_at",), ("order_id",), ("updated_at",)]

    # The suppression names the anchor and never the filler it was paired with,
    # so `columns_with_findings` does not drag four extra columns back into the
    # serialized `columns` that the finding summary correctly elides.
    assert "customer_id" not in notes
    assert "customer_id" not in {c["name"] for c in ds["columns"]}
    assert ds["elided_column_count"] >= 1


# --- value-domain reporting (#203) -----------------------------------------------


def test_value_domain_reported_for_eligible_low_cardinality_column():
    """The issue's own acceptance case: a four-value non-PII string column
    reports its domain with counts."""

    from exmergo_dex_core.adapters.base import ValueDomainSample
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"env_tier": 4},
        domains={
            "env_tier": ValueDomainSample(
                values=[("prod", 600), ("staging", 250), ("dev", 100), ("test", 50)],
                total_distinct=4,
            )
        },
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    col = datasets[0].columns[0]
    assert adapter.domain_calls == [["env_tier"]]
    assert col.value_domain is not None
    assert [(v.value, v.count) for v in col.value_domain.values] == [
        ("prod", 600),
        ("staging", 250),
        ("dev", 100),
        ("test", 50),
    ]
    assert col.value_domain.elided == 0


def test_value_domain_never_reported_for_pii_flagged_column_any_confidence():
    """A flagged column reports no domain at any confidence or cardinality,
    even if the adapter would have happily returned one. ``ssn`` (rather
    than an email/name pattern) because the stub's columns are all typed
    INTEGER, and the EMAIL/NAME categories are string-only -- GOVERNMENT_ID
    flags on any type."""

    from exmergo_dex_core.adapters.base import ValueDomainSample
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"ssn": 4},
        domains={"ssn": ValueDomainSample(values=[(123, 500)], total_distinct=1)},
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.domain_calls == []  # never even queried
    assert datasets[0].columns[0].value_domain is None


def test_value_domain_excluded_for_high_cardinality_column():
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(rows=1000, approx={"code": 30})  # over the cap of 25
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.domain_calls == []
    assert datasets[0].columns[0].value_domain is None


def test_value_domain_excluded_when_fraction_exceeds_cutoff_on_small_table():
    """The 'tiny table of distinct people' case: 20 distinct values clears
    the absolute cap of 25, but on a 40-row table that's 50% of rows, far
    past the 10% fraction cutoff -- a near-key, not a categorical dimension."""

    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(rows=40, approx={"code": 20})
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert adapter.domain_calls == []
    assert datasets[0].columns[0].value_domain is None


def test_no_column_can_have_a_value_domain_below_the_minimum_row_count():
    """The fraction implies a floor on rows, and a metered adapter reserves
    budget against that floor rather than against the fraction it cannot
    evaluate before the scan (issue #299). This pins the two together: below
    VALUE_DOMAIN_MIN_ROWS not even the narrowest possible column qualifies, so
    an estimator that skips the reserve there skips a query that cannot run."""

    from exmergo_dex_core.adapters.base import (
        VALUE_DOMAIN_MIN_ROWS,
        ValueDomainSample,
    )
    from exmergo_dex_core.explore import profile as profile_mod

    below = _StubAdapter(rows=VALUE_DOMAIN_MIN_ROWS - 1, approx={"code": 1})
    profile_mod.profile(below, ["db.s.t"])
    assert below.domain_calls == []

    at_bar = _StubAdapter(
        rows=VALUE_DOMAIN_MIN_ROWS,
        approx={"code": 1},
        domains={"code": ValueDomainSample(values=[("x", 10)], total_distinct=1)},
    )
    profile_mod.profile(at_bar, ["db.s.t"])
    assert at_bar.domain_calls == [["code"]]


def test_value_domain_excluded_for_composite_key_member():
    """`line_no` is well within the cap and fraction on its own, but it is a
    proven composite-key member, so it must report no domain even though the
    adapter would have returned one."""

    from exmergo_dex_core.adapters.base import ValueDomainSample
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=1000,
        approx={"order_key": 250, "line_no": 4, "qty": 30, "filler": 2},
        combos={("order_key", "line_no"): 1000},
        domains={
            "line_no": ValueDomainSample(
                values=[(1, 250), (2, 250), (3, 250), (4, 250)], total_distinct=4
            )
        },
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert datasets[0].composite_keys == [["order_key", "line_no"]]
    assert "line_no" not in adapter.domain_calls[0]
    cols = {c.name: c for c in datasets[0].columns}
    assert cols["line_no"].value_domain is None


def test_value_domain_reports_elided_when_the_exact_count_exceeds_the_cap():
    """HLL under-estimated: the approx distinct count (20) cleared the cap,
    but the exact probe reveals 30 true values, still well within the 10%
    fraction on this large table. Report the capped slice with an accurate
    elided count instead of dropping it."""

    from exmergo_dex_core.adapters.base import ValueDomainSample
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=10_000,
        approx={"code": 20},
        domains={
            "code": ValueDomainSample(
                values=[(f"v{i}", 100) for i in range(25)], total_distinct=30
            )
        },
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    domain = datasets[0].columns[0].value_domain
    assert domain is not None
    assert len(domain.values) == 25
    assert domain.elided == 5


def test_value_domain_dropped_when_the_exact_fraction_breaks_the_safety_bar():
    """The approx distinct count (20) passed the pre-scan fraction check on
    this 250-row table (20/250 = 8%), but the exact probe reveals the true
    count (30) actually breaks the 10% bar (30/250 = 12%) -- a near-key the
    approximation missed. Report no domain at all, not a partial one."""

    from exmergo_dex_core.adapters.base import ValueDomainSample
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(
        rows=250,
        approx={"code": 20},
        domains={
            "code": ValueDomainSample(
                values=[(f"v{i}", 5) for i in range(25)], total_distinct=30
            )
        },
    )
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert datasets[0].columns[0].value_domain is None


def test_adapter_without_value_domain_counts_degrades_gracefully():
    from exmergo_dex_core.explore import profile as profile_mod

    adapter = _StubAdapter(rows=1000, approx={"env_tier": 4})
    adapter.value_domain_counts = None  # shadow: adapter can't probe
    datasets = profile_mod.profile(adapter, ["db.s.t"])
    assert datasets[0].columns[0].value_domain is None


def test_value_domain_detected_end_to_end(tmp_path: Path, capsys):
    """The issue's own `raw_workspaces` shape: a low-cardinality non-PII
    column reports its domain, a candidate key and a PII-flagged column
    (even a low-cardinality one) do not."""

    import duckdb

    db_path = tmp_path / "raw.duckdb"
    conn = duckdb.connect(str(db_path))
    conn.execute(
        "CREATE TABLE raw_workspaces (ws_id VARCHAR, env_tier VARCHAR, email VARCHAR)"
    )
    rows = [
        (f"ws{i}", ["prod", "staging", "dev", "test"][i % 4], f"u{i}@x.com")
        for i in range(100)
    ]
    conn.executemany("INSERT INTO raw_workspaces VALUES (?, ?, ?)", rows)
    conn.close()

    payload = _run(
        ["explore", "profile", "raw_workspaces", "--path", str(db_path)], capsys
    )
    cols = {c["name"]: c for c in payload["data"]["datasets"][0]["columns"]}

    assert cols["ws_id"]["value_domain"] is None  # candidate key
    assert cols["email"]["value_domain"] is None  # PII, despite low cardinality
    domain = cols["env_tier"]["value_domain"]
    assert domain is not None
    assert domain["elided"] == 0
    assert {v["value"] for v in domain["values"]} == {"prod", "staging", "dev", "test"}


def test_row_count_refreshes_after_the_aggregate_scan():
    """Adapters whose free row counts are planner estimates (Postgres
    reltuples) upgrade to the exact COUNT(*) the aggregate scan paid for; the
    profile engine must re-read the metadata so uniqueness proofs and the
    dataset row count compare against real rows, not the estimate."""

    from exmergo_dex_core.adapters.base import (
        ColumnAggregate,
        ColumnMeta,
        ObjectMeta,
    )
    from exmergo_dex_core.explore import profile as profile_mod

    class EstimatingAdapter:
        name = "stub"
        dialect = "duckdb"

        def __init__(self):
            self.scanned = False

        def table_metadata(self, identifier):
            rows = 1000 if self.scanned else 1200  # estimate is stale-high
            meta = ObjectMeta(
                identifier=identifier,
                object_type="table",
                schema="s",
                name="t",
                row_count=rows,
                byte_size=None,
                column_count=1,
            )
            return meta, [
                ColumnMeta(name="id", data_type="INTEGER", nullable=False, ordinal=0)
            ]

        def column_aggregates(
            self,
            identifier,
            columns,
            *,
            safe_min_max=None,
            shape_stats=None,
            type_stats=None,
            key_shape_stats=None,
            temporal_stats=None,
        ):
            self.scanned = True
            return [
                ColumnAggregate(
                    name="id",
                    null_fraction=0.0,
                    distinct_count=990,  # near-unique against the REAL count
                    is_unique=None,
                    min_value=None,
                    max_value=None,
                )
            ]

        def exact_distinct_counts(self, identifier, columns):
            return dict.fromkeys(columns, 1000)

    datasets = profile_mod.profile(EstimatingAdapter(), ["db.s.t"])
    assert datasets[0].row_count == 1000  # the exact count, not the estimate
    id_col = datasets[0].columns[0]
    # 990 approx over 1000 real rows is in the escalation band; the exact scan
    # returns 1000 == 1000, a proof that would be missed against 1200.
    assert id_col.distinct_count == 1000
    assert id_col.distinct_count_exact is True
    assert id_col.is_unique is True


def test_profile_target_dev_is_a_named_no_op_on_duckdb(duckdb_file: Path, capsys):
    """#893: DuckDB's dev target is the file the connection already reads, so
    `--target dev` widens nothing and says so rather than staying silent."""

    payload = _run(
        ["explore", "profile", "orders", "--target", "dev", "--path", str(duckdb_file)],
        capsys,
    )
    notes = payload["data"]["notes"]
    assert any("--target dev widened nothing" in note for note in notes), notes


def test_profile_refuses_a_prod_target_before_reading(duckdb_file: Path, capsys):
    rc = main(
        ["explore", "profile", "orders", "--target", "prod", "--path", str(duckdb_file)]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc != 0 and payload["status"] == "error", payload
    assert "looks like production" in payload["errors"][0]
