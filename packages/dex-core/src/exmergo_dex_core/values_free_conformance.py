"""The executable contract for values-free mode, shipped so a host can run it.

A host that relies on values-free mode (#591; see :mod:`.values_free`) relies on a
property of the release it pins, so it should be able to check that release
rather than take the changelog's word for it. This module is that check:

    from exmergo_dex_core.values_free_conformance import ValuesFreeContract

    class TestDexValuesFree(ValuesFreeContract):
        pass

That is the whole integration: pytest collects the inherited ``test_*`` methods and
runs them against a DuckDB warehouse the suite builds for itself. A host that
constructs its engine differently (its own store, its own config) overrides
:meth:`ValuesFreeContract.make_engine` and the suite runs against that.

What it does:

1. Builds a small DuckDB warehouse (:func:`build_sentinel_warehouse`) whose every
   text, date, timestamp and numeric value carries a distinctive sentinel
   (:data:`SENTINELS`), including PII-shaped and nullable columns and a column a
   cast will fail on, quoting the value it failed on.
2. Runs ``profile``, ``map``, ``relationships``, ``inventory`` and ``diagram`` in
   the mode, over a cold cache and over one a full-mode call already filled, and
   asserts no sentinel appears in the result, its envelope, the cache entry the
   call wrote, or the query ledger.
3. Runs every statement in :data:`ACCEPTED_QUERIES` and :data:`REFUSED_QUERIES`
   through ``query``, ``query_batch`` and ``query_across``: an accepted one returns
   numbers only, a refused one returns its expected code and no cell, and a
   warehouse error quotes nothing it read.
4. Checks the mode cannot leak across: a profile cached outside the mode is never
   served inside it with its values, and one cached inside it is never served
   outside it as complete.
5. Pins a drift baseline over a full cached profile and runs the schema and volume
   axes against it, and against one pinned outside the mode, and asserts the drift
   is found and no sentinel reaches the result, the baseline or the drift report.
6. Runs ``shape`` over a JSON column that holds sentinels as map keys and as leaf
   values, in both result modes, and asserts the maps are found and no sentinel
   is anywhere in the output.
7. Fails on any result field it does not know (:data:`KNOWN_FIELDS`), so a field a
   later release adds forces a decision here instead of leaking silently.

The accepted-query check asserts that cells are numbers, not that they are free of
sentinels: an aggregate over the sentinel rows is near their values by design.
That is the residual risk the mode names (an aggregate over one row is that row's
value), and a host bounds it with a cost ceiling and a query budget, not with this
suite.

This module imports pytest, so nothing in the package imports it. Install the
``[values-free-conformance]`` extra for pytest and the DuckDB client.
"""

from __future__ import annotations

import json
import re
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from . import envelope as env
from .config import SEMANTIC_SOURCE_FACTORIES, DexConfig
from .demo.warehouse import DemoTable, generate_fixture_warehouse
from .engine import DexEngine
from .errors import ShapeRefusedError, WarehouseQueryError
from .maintain.withheld import SAFE_KEYS, TYPE_KEYS
from .payload_columns import DeclaredPayload
from .project_definitions import ProjectDefinitions
from .results import Result, to_envelope
from .storage import MemoryStore
from .value_mask import VALUE_WITHHELD
from .values_free import ResultMode, ValuesFreeCode, ValuesFreeError

__all__ = [
    "ACCEPTED_QUERIES",
    "KNOWN_FIELDS",
    "REFUSED_QUERIES",
    "SENTINELS",
    "RecordingStore",
    "ValuesFreeContract",
    "build_sentinel_warehouse",
    "find_sentinels",
]

# The table the fixture holds, and the one the corpora below read.
SENTINEL_TABLE = "customers"
# A second table, so relationships and the map have a join to infer.
SENTINEL_CHILD_TABLE = "orders"

_ROWS = 40
_FIRST_DAY = date(1911, 3, 17)
_FIRST_SEEN = datetime(1911, 3, 17, 13, 37, 42)

#: Substrings that appear in the fixture's values and nowhere a dex payload would
#: otherwise put them. Matched case-insensitively. Booleans carry no sentinel (a
#: boolean has nowhere to put one), and ids are plain on purpose, so a key column
#: profiles as a key.
SENTINELS: tuple[str, ...] = (
    "zq7x",  # every text value
    "1911-0",  # every date and timestamp (1911-03-17 onwards)
    "73195",  # DECIMAL balance
    "27182",  # DOUBLE score
    "94044",  # INTEGER visits
    "88000",  # the numeric-looking VARCHAR legacy_code
    "415-555",  # phone
)

#: A table whose enum column spells sentinels out in its type, which is where an
#: enum keeps its value domain. Created by the drift checks alone.
SENTINEL_ENUM_TABLE = "memberships"

#: A table of JSON text whose documents hold sentinels as map keys and as leaf
#: values. Created by the shape checks alone.
SENTINEL_JSON_TABLE = "raw_events"

#: Statements the mode accepts: every output column an aggregate, one row back.
ACCEPTED_QUERIES: tuple[str, ...] = (
    "select count(*) from customers",
    "select count(distinct email), avg(balance), sum(visits) from customers",
    "select count(*) filter (where tier = 'ZQ7X_GOLD') from customers",
    "select round(stddev(score), 2), variance(visits) from customers",
    "select count(*) / nullif(count(distinct tier), 0) from customers",
    "select bool_or(active), bool_and(active) from customers",
    "select count(referrer) * 1.0 / count(*) from customers",
    "select (select count(*) from orders) - count(*) from customers",
    "select count(*) from customers group by ()",
    "select count(*) from customers c join orders o "
    "on o.customer_id = c.id where c.tier = 'ZQ7X_SILVER'",
)

#: Statements the mode refuses, each with the code it must be refused with. Every
#: rule the shape check enforces is here, with DuckDB's spellings of the
#: aggregates that return a value from a row or a collection of them.
REFUSED_QUERIES: tuple[tuple[str, ValuesFreeCode], ...] = (
    ("select email from customers", ValuesFreeCode.BARE_COLUMN),
    ("select * from customers", ValuesFreeCode.BARE_COLUMN),
    ("select count(*) + visits from customers", ValuesFreeCode.BARE_COLUMN),
    (
        "select tier, count(*) from customers group by tier",
        ValuesFreeCode.GROUP_BY_COLUMN,
    ),
    (
        "select count(*) from customers group by tier",
        ValuesFreeCode.GROUP_BY_COLUMN,
    ),
    (
        "select count(*) from customers group by all",
        ValuesFreeCode.GROUP_BY_COLUMN,
    ),
    (
        "select count(*) from customers group by rollup (tier)",
        ValuesFreeCode.GROUP_BY_COLUMN,
    ),
    (
        "select distinct count(*) from customers",
        ValuesFreeCode.DISTINCT_PROJECTION,
    ),
    ("select count(*) from customers limit 1", ValuesFreeCode.LIMIT_OFFSET),
    ("select count(*) from customers offset 1", ValuesFreeCode.LIMIT_OFFSET),
    ("select count(*) from customers order by 1", ValuesFreeCode.ORDER_BY),
    (
        "select count(*) over () from customers",
        ValuesFreeCode.WINDOW_FUNCTION,
    ),
    (
        "select sum(visits) over (order by id) from customers",
        ValuesFreeCode.WINDOW_FUNCTION,
    ),
    (
        "select min(balance) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select max(signup_date) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select any_value(email) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select arg_max(email, visits) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    ("select mode(tier) from customers", ValuesFreeCode.AGGREGATE_NOT_ALLOWED),
    (
        "select first(email) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    ("select list(email) from customers", ValuesFreeCode.AGGREGATE_NOT_ALLOWED),
    (
        "select array_agg(email) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select string_agg(email, ',') from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select median(visits) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select quantile_cont(visits, 0.5) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select approx_quantile(visits, 0.5) from customers",
        ValuesFreeCode.AGGREGATE_NOT_ALLOWED,
    ),
    (
        "select 'zq7x echoed', count(*) from customers",
        ValuesFreeCode.LITERAL_PROJECTION,
    ),
    (
        "select upper(email) from customers",
        ValuesFreeCode.FUNCTION_NOT_ALLOWED,
    ),
    (
        "select cast(count(*) as varchar) from customers",
        ValuesFreeCode.FUNCTION_NOT_ALLOWED,
    ),
    (
        "select (select email from customers limit 1) from customers",
        ValuesFreeCode.UNAGGREGATED_SUBQUERY,
    ),
    (
        "select (select max(email) from customers) + count(*) from customers",
        ValuesFreeCode.UNAGGREGATED_SUBQUERY,
    ),
    ("select 1 from customers", ValuesFreeCode.NO_AGGREGATE),
    (
        "select count(*) from customers union all select count(*) from orders",
        ValuesFreeCode.SET_OPERATION,
    ),
    # Passes the shape and fails on what came back: DuckDB's AVG over a
    # timestamp is a timestamp, which is a value rather than a number.
    (
        "select avg(cast(signup_date as timestamp)) from customers",
        ValuesFreeCode.NON_NUMERIC_RESULT,
    ),
)

#: A statement of the accepted shape the warehouse refuses on a value: the cast
#: fails on the one non-numeric ``legacy_code`` and DuckDB's message quotes it.
CAST_FAILURE_QUERY = "select sum(cast(legacy_code as integer)) from customers"


def _under(prefix: str, *paths: str) -> frozenset[str]:
    return frozenset({prefix, *(f"{prefix}{p}" for p in paths)})


_PII = ("", ".category", ".confidence")
_RELATIONSHIP = (
    "",
    "[]",
    "[].from_dataset",
    "[].from_columns",
    "[].from_columns[]",
    "[].to_dataset",
    "[].to_columns",
    "[].to_columns[]",
    "[].kind",
    "[].confidence",
    "[].verified",
    "[].orphan_fraction",
    "[].declared_by",
    "[].declaration_sources",
    "[].declaration_sources[]",
)
_CONFLICTS = (
    "",
    "[]",
    "[].from_dataset",
    "[].to_dataset",
    "[].declarations",
    "[].declarations[]",
    "[].declarations[].column_pairs",
    "[].declarations[].column_pairs[]",
    "[].declarations[].column_pairs[][]",
    "[].declarations[].source",
)
_JOIN_NOTES = (
    "",
    ".joins",
    ".joins[]",
    ".joins[].from_table",
    ".joins[].from_columns",
    ".joins[].from_columns[]",
    ".joins[].to_table",
    ".joins[].to_columns",
    ".joins[].to_columns[]",
    ".joins[].verified",
    ".joins[].orphan_fraction",
)
_STATEMENT = (
    "",
    "[]",
    "[].index",
    "[].status",
    "[].line",
    "[].shape",
    "[].columns",
    "[].columns[]",
    "[].types",
    "[].types[]",
    "[].cells",
    "[].cells[]",
    "[].cells[][]",
    "[].row_count",
    "[].truncated",
    "[].tables",
    "[].tables[]",
    *(f"[].query_notes{p}" for p in _JOIN_NOTES),
    "[].notes",
    "[].notes[]",
    "[].warnings",
    "[].warnings[]",
    "[].error",
    "[].reason",
    "[].stage",
    "[].code",
    "[].target",
    "[].template",
)
#: A model's declaration under ``--use-project`` (#498). Repository text, not a
#: table read, but a population filter's values and its free-text rule are column
#: values all the same, so in the mode ``population.rule`` and each filter's
#: ``includes``/``excludes`` are always null and named in ``withheld_fields``.
#: A source declared as an append-only raw log (#2112): names, codes and counts,
#: and never a literal its conditions compare a column with.
_RAW_LOG = (
    "",
    ".source",
    ".status",
    ".reason_code",
    ".key",
    ".key[]",
    ".order",
    ".order[]",
    ".order[].column",
    ".order[].payload_path",
    ".order[].type",
    ".deletes",
    ".payload",
    ".operation",
    ".load",
    ".loads",
    ".loads.relation",
    ".loads.id",
    ".loads.started_at",
    ".loads.match_columns",
    ".loads.match_columns[]",
    ".loads.complete_columns",
    ".loads.complete_columns[]",
    ".loads.full_columns",
    ".loads.full_columns[]",
    ".loads.every_load_is_full",
    ".loads.window",
    ".max_lag",
    ".latest_complete_load",
    ".latest_complete_load.status",
    ".latest_complete_load.reason_code",
    ".latest_complete_load.complete_loads",
    ".latest_complete_load.age_seconds",
    # One recognized by its column names (#2114): its ledger's codes and names, and
    # which parts of its contract the mode withholds.
    ".contract",
    ".observed_at",
    ".kind",
    ".payload_format",
    ".ledger",
    ".withheld_fields",
    ".withheld_fields[]",
)
_DECLARATION = (
    "",
    ".model",
    ".source",
    ".grain",
    ".grain[]",
    ".grain_status",
    ".population",
    ".population.rule",
    ".population.filters",
    ".population.filters[]",
    ".population.filters[].column",
    ".population.filters[].includes",
    ".population.filters[].excludes",
    ".population.parent",
    ".population.parent.model",
    ".population.parent.columns",
    ".population.parent.columns[]",
    ".population.parent.parent_columns",
    ".population.parent.parent_columns[]",
    ".columns",
    ".columns[]",
    ".columns[].name",
    ".columns[].role",
    ".columns[].unit",
    ".columns[].additivity",
    ".columns[].references",
    ".history",
    ".history.snapshot",
    ".history.entity",
    ".history.status",
    ".history.status.column",
    ".history.status.target",
    ".history.initial_observation",
    ".history.null_status",
    ".history.population",
    ".history.time",
    ".history.time.column",
    ".history.time.provenance",
    ".history.measures",
    ".history.measures.transition_count",
    ".history.measures.latest_target_transition_at",
    ".history.measures.first_target_at",
    ".elided_column_count",
    ".withheld_fields",
    ".withheld_fields[]",
)
# Every result in the mode carries these.
_COMMON = frozenset({"result_mode", "notes", "notes[]", "spend"})

_RUN_STATUSES = (
    "pass",
    "fail",
    "warn",
    "error",
    "skipped",
    "not_run",
    "before_deadline",
)

#: A ``maintain coverage`` resource record (#1280): names, counts and kinds read
#: from the manifest. A generic test is named by the test it applies, never by
#: its node name, which dbt builds from its arguments.
_COVERAGE_RESOURCE = (
    "",
    "[]",
    "[].name",
    "[].resource_type",
    "[].path",
    "[].materialized",
    "[].ephemeral",
    "[].tested",
    "[].own_tests",
    *(
        f"[].own_tests.{kind}"
        for kind in ("generic", "singular", "unit", "freshness", "monitor")
    ),
    "[].severity",
    "[].severity.error",
    "[].severity.warn",
    "[].incremental",
    "[].incremental.unit_tests",
    "[].incremental.incremental_branch_tests",
    "[].incremental.incremental_branch_tests[]",
    "[].incremental.incremental_branch_tested",
    "[].columns",
    "[].columns.documented",
    "[].columns.asserted",
    "[].columns.unasserted",
    "[].columns.unasserted[]",
    "[].columns.undocumented_tested",
    "[].columns.undocumented_tested[]",
    "[].tests",
    "[].tests[]",
    "[].tests[].kind",
    "[].tests[].severity",
    "[].tests[].test",
    "[].tests[].column",
    "[].tests[].name",
    "[].tests[].is_incremental",
    # The claim id a rendered test carries (#1498): a hash, never a value.
    "[].tests[].claim",
    # The digest of the macros a generic test resolves to (#2145).
    "[].tests[].macro_digest",
    "[].tests[].test_id",
    "[].downstream_tests",
    "[].downstream_tests.count",
    "[].downstream_tests.on",
    "[].downstream_tests.on[]",
    # Last run status (#1285): a status per test and counts per resource.
    "[].tests[].last_run",
    "[].last_run",
    *(f"[].last_run.{status}" for status in _RUN_STATUSES),
    # Recorded mutation strength (#1284): scores, counts and timestamps.
    "[].strength",
    *(
        f"[].strength.{key}"
        for key in (
            "status",
            "score",
            "score_with_downstream",
            "incremental_score",
            "survivors",
            "complete",
            "not_run",
            "downstream",
            "recorded_at",
            "age_seconds",
            "changed",
            "changed[]",
            # A refusal's reason code (#1284).
            "reason",
            "last_refusal",
            "last_refusal_at",
        )
    ),
    # Columns singular tests read (#1282): names, roles and test names only.
    "[].columns.referenced",
    "[].columns.referenced_only",
    "[].columns.referenced_columns",
    "[].columns.referenced_columns[]",
    *(
        f"[].columns.referenced_columns[].{key}"
        for key in (
            "column",
            "documented",
            "asserted",
            "roles",
            "roles[]",
            "tests",
            "tests[]",
            "test_count",
        )
    ),
)
_RATIO = ("", ".numerator", ".denominator", ".of")
_FACT_KINDS = (
    "grain",
    "key",
    "foreign_key",
    "references",
    "null_rule",
    "population_filter",
    "population_parent",
    "population_rule",
    "range",
    "unit",
    "date_format",
    "additivity",
    "history",
    "freshness",
    "continuity",
    "not_future",
    "raw_log",
    "load_freshness",
    "payload",
    "metric_limit",
)
_CHECKERS = ("dbt_test", "dex_verify", "dex_shape", "both", "none", "prose")
_RESOURCES = ("model", "source", "metric")


def _coverage_fields() -> frozenset[str]:
    paths: set[str] = {"summary", "summary.tests", "suppressed", "suppressed.inventory"}
    ratios = {
        "models": (
            "with_own_tests",
            "with_unit_tests",
            "downstream_only",
            "incremental_branch_tested",
            "columns_asserted",
            "columns_referenced_only",
        ),
        "sources": (
            "with_own_tests",
            "with_freshness",
            "columns_asserted",
            "columns_referenced_only",
        ),
        "snapshots": ("with_own_tests", "columns_asserted", "columns_referenced_only"),
        "seeds": ("with_own_tests", "columns_asserted", "columns_referenced_only"),
    }
    for section, names in ratios.items():
        paths |= {f"summary.{section}", f"summary.{section}.count"}
        for name in names:
            paths |= _under(f"summary.{section}.{name}", *_RATIO[1:])
        paths |= _under(section, *_COVERAGE_RESOURCE[1:])
    paths.add("summary.models.ephemeral")
    for kind in ("generic", "singular", "unit", "freshness", "monitor"):
        paths.add(f"summary.tests.by_kind.{kind}")
    paths |= {"summary.tests.by_kind", "summary.tests.by_severity"}
    paths |= {"summary.tests.by_severity.error", "summary.tests.by_severity.warn"}
    paths |= {"scope", "scope.selected", "scope.selected[]"}
    paths |= {"manifest", "manifest.source", "manifest.generated_at"}
    paths |= _under(
        "singular_tests",
        ".count",
        ".read",
        ".read.resolved",
        ".read.partial",
        ".read.unresolved",
        ".read_from",
        ".read_from.raw_code",
        ".read_from.compiled_artifact",
        ".unresolved",
        ".unresolved[]",
        ".unresolved[].test",
        ".unresolved[].reason_code",
        ".partial",
        ".partial[]",
        ".partial[].test",
        ".partial[].reason_code",
        ".elided",
        ".elided.unresolved",
        ".elided.partial",
    )
    paths |= {
        "findings",
        "findings[]",
        *(
            f"findings[].{key}"
            for key in (
                "axis",
                "code",
                "severity",
                "detail",
                "identifier",
                "column",
                "exact",
                "data",
            )
        ),
    }
    paths |= _under(
        "excluded",
        ".resource_count",
        ".by_reason",
        ".by_reason.package",
        ".by_reason.disabled",
        ".resources",
        ".resources[]",
        ".resources[].name",
        ".resources[].resource_type",
        ".resources[].reason",
        ".resources[].package",
        ".tests",
        ".tests.disabled",
        ".tests.package",
        ".tests.on_excluded_resource",
    )
    paths |= _under(
        "elided",
        *(
            f".{key}"
            for key in (
                "models",
                "sources",
                "snapshots",
                "seeds",
                "tests",
                "columns",
                "downstream_resources",
                "excluded",
                "declared_facts",
            )
        ),
    )
    # Last run (#1285): the run's identity and age, never a result message.
    paths |= _under(
        "last_run",
        ".invocation_id",
        ".generated_at",
        ".age_seconds",
        ".command",
        ".artifact",
        ".cold",
    )
    paths.add("summary.tests.by_last_run")
    paths |= {f"summary.tests.by_last_run.{status}" for status in _RUN_STATUSES}
    # Strength (#1284): counts per status and score bands, never an average.
    paths |= {"summary.models.strength", "summary.models.strength.by_status"}
    paths |= {
        f"summary.models.strength.by_status.{status}"
        for status in ("fresh", "stale", "missing", "untestable")
    }
    paths |= _under("summary.models.strength.fresh", *_RATIO[1:])
    paths.add("summary.models.strength.fresh_score_bands")
    paths |= {
        f"summary.models.strength.fresh_score_bands.{band}"
        for band in ("below_0.25", "0.25_to_0.5", "0.5_to_0.75", "0.75_and_above")
    }
    # Declared facts (#1283): kinds, checkers, test names and verify codes.
    paths |= {"declarations", "declarations.summary", "declarations.summary.facts"}
    paths |= _under("declarations.summary.models_declared", *_RATIO[1:])
    paths.add("declarations.summary.models_undeclared")
    paths.add("declarations.summary.facts.count")
    paths |= _under("declarations.summary.facts.checked", *_RATIO[1:])
    paths |= {
        "declarations.summary.facts.by_kind",
        "declarations.summary.facts.by_checker",
    }
    paths |= {f"declarations.summary.facts.by_checker.{c}" for c in _CHECKERS}
    # A record's source is `dbt` or a semantic vendor's name (#1346), never a value.
    paths.add("declarations.summary.facts.by_resource")
    paths |= {
        f"declarations.summary.facts.by_resource.{resource}" for resource in _RESOURCES
    }
    paths.add("declarations.summary.facts.by_source")
    paths |= {
        f"declarations.summary.facts.by_source.{source}"
        for source in ("dbt", "semantic", *SEMANTIC_SOURCE_FACTORIES)
    }
    for kind in _FACT_KINDS:
        paths |= _under(
            f"declarations.summary.facts.by_kind.{kind}",
            ".count",
            *(f".{c}" for c in _CHECKERS),
        )
    paths |= _under(
        "declarations.facts",
        "[]",
        "[].model",
        "[].resource",
        "[].fact",
        "[].column",
        "[].source",
        "[].declared_by",
        "[].reason_code",
        "[].checked_by",
        "[].tests",
        "[].tests[]",
        "[].verify",
        "[].verify[]",
        "[].also_declared_by",
        "[].also_declared_by[]",
        "[].matched_by",
    )
    # Tests whose claim names no declared fact (#1498): names and claim ids.
    paths.add("declarations.summary.stale_claims")
    paths |= _under(
        "declarations.stale_claims",
        "[]",
        "[].model",
        "[].test",
        "[].column",
        "[].claim",
    )
    return _COMMON | frozenset(paths)


#: ``data.skipped`` on ``map``: the rank cutoff's leftovers, names and counts.
_SKIPPED = (
    ".count",
    ".by_namespace",
    ".by_namespace[]",
    ".by_namespace[].namespace",
    ".by_namespace[].count",
    ".objects",
    ".objects[]",
    ".elided",
    ".elided_namespaces",
)
#: ``data.excluded`` on ``map`` and a ranked ``inventory`` (#1311), and on
#: ``diagram`` and ``relationships`` (#1494): the same shape, plus the reason the
#: objects were left out.
_EXCLUDED = (*_SKIPPED, ".reason")

#: Every key path a result in the mode may carry, per command. A path is the
#: envelope ``data`` key chain with list positions written ``[]``. Reviewed: none
#: of these holds a value read from a table (``cells`` holds the aggregates an
#: accepted statement computed, which the query tests hold to numbers). A path not
#: listed fails the suite, so a field a later release adds is a decision rather
#: than a silent leak. ``column_notes`` is deliberately absent: it annotates bare
#: projected columns, and the mode admits none.
KNOWN_FIELDS: dict[str, frozenset[str]] = {
    # Path names, types and counts (#2109). A map's keys are withheld in both modes.
    "shape": _COMMON
    | frozenset(
        {
            "schema",
            "schema_version",
            "object",
            "column",
            "column_type",
            "pii",
            "pii.category",
            "pii.confidence",
            "limits",
            "limits.depth",
            "limits.max_paths",
            "limits.map_keys",
            "content",
            "counts",
            "counts.read",
            "counts.valid",
            "counts.null",
            "counts.empty",
            "counts.invalid",
            "scan",
            "scan.mode",
            "scan.sample_percent",
            "scan.reads",
            "elided",
            "elided.cut_at_depth",
            "elided.beyond_max_paths",
            "withheld_fields",
            "withheld_fields[]",
            "paths",
            "paths[]",
            "paths[].path",
            "paths[].depth",
            "paths[].kind",
            "paths[].present",
            "paths[].truncated",
            "paths[].pii",
            "paths[].pii.category",
            "paths[].pii.confidence",
            "paths[].map",
            "paths[].map.distinct_keys",
            "paths[].map.rule",
            "paths[].types",
            "paths[].types[]",
            "paths[].types[].type",
            "paths[].types[].count",
            "paths[].types[].formats",
            "paths[].types[].formats[]",
            "paths[].types[].formats[].format",
            "paths[].types[].formats[].count",
        }
    ),
    "coverage": _coverage_fields(),
    "profile": _COMMON
    | frozenset(
        {
            "profiled_count",
            "cache_hit_count",
            "cache_path",
            "updated_at",
        }
    )
    | _under(
        "datasets",
        "[]",
        "[].identifier",
        "[].object_type",
        "[].row_count",
        "[].byte_size",
        "[].candidate_keys",
        "[].candidate_keys[]",
        "[].candidate_keys[][]",
        "[].grain",
        "[].grain[]",
        "[].key_evidence",
        "[].key_evidence[]",
        "[].key_evidence[].columns",
        "[].key_evidence[].columns[]",
        "[].key_evidence[].status",
        "[].key_evidence[].reason",
        "[].composite_keys",
        "[].composite_keys[]",
        "[].composite_keys[][]",
        "[].rank_score",
        "[].data_quality",
        "[].data_quality[]",
        "[].findings",
        "[].findings[]",
        "[].findings[].column",
        "[].findings[].code",
        "[].findings[].severity",
        "[].findings[].detail",
        "[].profiled_at",
        "[].semantic_models",
        "[].semantic_models[]",
        *(f"[].declaration{p}" for p in _DECLARATION),
        *(f"[].raw_log{p}" for p in _RAW_LOG),
        "[].suppressed_fields",
        "[].suppressed_fields[]",
        "[].withheld_fields",
        "[].withheld_fields[]",
        "[].columns",
        "[].columns[]",
        "[].columns[].name",
        "[].columns[].data_type",
        "[].columns[].nullable",
        "[].columns[].null_fraction",
        "[].columns[].distinct_count",
        "[].columns[].distinct_count_exact",
        "[].columns[].is_unique",
        *(f"[].columns[].pii{p}" for p in _PII),
        "[].columns[].pii_overridden",
        "[].columns[].temporal_granularity",
        "[].columns[].temporal_span",
        "[].columns[].temporal_distinct_periods",
        "[].columns[].temporal_missing_periods",
        "[].columns[].temporal_largest_gap",
        "[].elided_column_count",
    ),
    "query": _COMMON
    | frozenset(
        {
            "shape",
            "columns",
            "columns[]",
            "types",
            "types[]",
            "cells",
            "cells[]",
            "cells[][]",
            "row_count",
            "truncated",
            "tables",
            "tables[]",
            "profiled_on_demand",
            "profiled_on_demand[]",
        }
    )
    | _under("query_notes", *_JOIN_NOTES[1:]),
    "query_batch": _COMMON
    | frozenset(
        {
            "shape",
            "statement_count",
            "ok_count",
            "failed_count",
            "profiled_on_demand",
            "profiled_on_demand[]",
            "across",
            "across[]",
        }
    )
    | _under("results", *_STATEMENT[1:]),
    "map": _COMMON
    | frozenset(
        {
            "cache_path",
            "object_count",
            "profiled_count",
            "cache_hit_count",
            "skipped_count",
            "carried_forward_count",
            "out_of_scope_carried_count",
            "dropped_count",
            "carried_relationship_count",
            "relationship_count",
            "pii_column_count",
            "data_quality_note_count",
            "elided_object_count",
            "elided_column_count",
            "elided_edge_count",
            "updated_at",
        }
    )
    | _under("skipped", *_SKIPPED)
    # Ranking's left-out objects (#1311): identifiers and counts, never a value.
    | _under("excluded", *_EXCLUDED)
    | _under("top_objects", "[]", "[].identifier", "[].rank_score")
    | _under(
        "objects",
        "[]",
        "[].identifier",
        "[].object_type",
        "[].row_count",
        "[].rank_score",
        "[].profiled_at",
        "[].grain",
        "[].grain[]",
        "[].candidate_key",
        "[].candidate_key[]",
        "[].semantic_models",
        "[].semantic_models[]",
        *(f"[].declaration{p}" for p in _DECLARATION),
        *(f"[].raw_log{p}" for p in _RAW_LOG),
        "[].columns",
        "[].columns[]",
        "[].columns[].name",
        "[].columns[].data_type",
        "[].columns[].role",
        *(f"[].columns[].pii{p}" for p in _PII),
        "[].elided_column_count",
        "[].pii_column_count",
        "[].data_quality",
        "[].data_quality[]",
        "[].elided_data_quality_count",
    )
    | _under("edges", *_RELATIONSHIP[1:])
    | _under("conflicts", *_CONFLICTS[1:]),
    "relationships": _COMMON
    | frozenset(
        {
            "declared_count",
            "semantic_join_count",
            "inferred_count",
            "profiled_count",
            "cache_hit_count",
            "carried_relationship_count",
            "cache_path",
            "updated_at",
        }
    )
    | _under("relationships", *_RELATIONSHIP[1:])
    | _under("conflicts", *_CONFLICTS[1:])
    # Inference's left-out package tables (#1494): identifiers and counts only.
    | _under("excluded", *_EXCLUDED),
    "inventory": _COMMON
    | frozenset({"object_count", "ranked", "elided_object_count"})
    | _under("excluded", *_EXCLUDED)
    | _under(
        "objects",
        "[]",
        "[].identifier",
        "[].object_type",
        "[].row_estimate",
        "[].column_count",
        "[].rank_score",
        *(f"[].raw_log{p}" for p in _RAW_LOG),
    ),
    "diagram": _COMMON
    | frozenset(
        {
            "mermaid",
            "entity_count",
            "edge_count",
            "elided_entity_count",
            "elided_column_count",
            "elided_edge_count",
            "full",
            "updated_at",
        }
    )
    | _under("entities", "[]", "[].entity", "[].identifier")
    # The diagram's left-out package tables (#1494): identifiers and counts only.
    | _under("excluded", *_EXCLUDED),
    # The manifest's graph and a plan's reach (#1765): ids, codes and counts.
    # A population is its shape (form, filter columns, parent), never its rule
    # or a filter's values; a test is its name and column, never its arguments.
    "lineage": _COMMON
    | frozenset(
        {
            "schema",
            "schema_version",
            "node_count",
            "edge_count",
            "elided_node_count",
            "elided_edge_count",
            "elided_column_count",
            "elided_test_count",
            "elided_entity_count",
            "elided_dimension_count",
            "elided_measure_count",
            "elided_pii_count",
            "full",
        }
    )
    | _under(
        "manifest",
        ".project",
        ".dbt_version",
        ".generated_at",
        ".stale",
        ".newer_files",
    )
    | _under(
        "selection",
        ".selectors",
        ".selectors[]",
        ".upstream",
        ".downstream",
        ".unmatched",
        ".unmatched[]",
        ".selected_count",
        ".column",
        ".column.node",
        ".column.name",
    )
    # Column names and reason codes from compiled SQL (#1768): never a literal or an
    # expression of it.
    | frozenset(
        {"completeness", "elided_column_edge_count", "elided_indeterminate_count"}
    )
    | _under(
        "indeterminate", "[]", "[].node", "[].column", "[].reads", "[].reason_code"
    )
    # What reads each path of a JSON column (#2128): names, paths and codes.
    | frozenset({"elided_json_path_count"})
    | _under(
        "json_paths",
        "",
        ".node",
        ".column",
        ".completeness",
        ".reason_codes",
        ".reason_codes[]",
        ".path_count",
        ".paths",
        ".paths[]",
        ".paths[].path",
        ".paths[].readers",
        *(
            f"{readers}[]{field}"
            for readers in (".paths[].readers", ".whole_readers")
            for field in ("", ".node", ".column", ".reads", ".presence_only")
        ),
        ".whole_readers",
        ".passed_on",
        ".passed_on[]",
        ".passed_on[].node",
        ".passed_on[].column",
        ".indeterminate",
        ".indeterminate[]",
        ".indeterminate[].node",
        ".indeterminate[].column",
        ".indeterminate[].reads",
        ".indeterminate[].reason_code",
        ".indeterminate[].json_path",
    )
    | _under("warning_codes", "[]", "[].code", "[].count", "[].leaves_out")
    | _under("schedule", ".read", ".reason_code")
    | _under(
        "nodes",
        "[]",
        "[].id",
        "[].label",
        "[].kind",
        "[].package",
        "[].path",
        "[].materialization",
        "[].selected",
        "[].grain",
        "[].grain[]",
        "[].population",
        "[].population.declared",
        "[].population.form",
        "[].population.filter_columns",
        "[].population.filter_columns[]",
        "[].population.parent",
        "[].pii",
        "[].pii[]",
        "[].pii[].column",
        "[].pii[].category",
        "[].pii[].confidence",
        "[].pii[].sources",
        "[].pii[].sources[]",
        "[].columns",
        "[].columns.count",
        "[].columns.items",
        "[].columns.items[]",
        "[].column_lineage",
        "[].column_lineage.status",
        "[].column_lineage.output_count",
        "[].column_lineage.no_input",
        "[].column_lineage.no_input.count",
        "[].column_lineage.no_input.items",
        "[].column_lineage.no_input.items[]",
        "[].tests",
        "[].entities",
        "[].entities[]",
        "[].entities[].name",
        "[].entities[].type",
        "[].dimensions",
        "[].dimensions[]",
        "[].dimensions[].name",
        "[].dimensions[].type",
        "[].measures",
        "[].measures[]",
        "[].measures[].name",
        "[].measures[].agg",
        "[].tests.count",
        "[].tests.items",
        "[].tests.items[]",
        "[].tests.items[].kind",
        "[].tests.items[].test",
        "[].tests.items[].column",
        "[].tests.items[].severity",
        "[].tests.items[].thresholds",
        "[].tests.items[].thresholds[]",
        # A metric's type code and its inputs by role, name and node id (#1995):
        # never its expression, a filter or an alias.
        "[].metric",
        "[].metric.type",
        "[].metric.inputs",
        "[].metric.inputs[]",
        "[].metric.inputs[].role",
        "[].metric.inputs[].kind",
        "[].metric.inputs[].name",
        "[].metric.inputs[].node",
        "[].metric.inputs[].reason_code",
        "[].plan",
        "[].plan.role",
        "[].plan.evidence",
        "[].plan.evidence[]",
        "[].plan.evidence[].check",
        "[].plan.evidence[].state",
        "[].plan.evidence[].verdict",
        "[].plan.evidence[].compared_at",
        "[].plan.evidence[].reason_code",
        "[].plan.evidence[].result",
        "[].plan.evidence[].invocation_id",
        "[].plan.evidence[].generated_at",
        "[].plan.evidence[].completed_at",
        "[].plan.evidence[].verified_for_plan",
    )
    | _under(
        "edges",
        "[]",
        "[].from",
        "[].to",
        "[].kind",
        "[].columns",
        "[].columns[]",
        "[].columns[].from",
        "[].columns[].to",
        "[].columns[].json_path",
        "[].columns[].json_origins",
        "[].columns[].json_origins[]",
        "[].columns[].json_origins[].node",
        "[].columns[].json_origins[].column",
        "[].columns[].json_origins[].json_path",
        "[].row_columns",
        "[].row_columns[]",
        "[].other_columns",
        "[].other_columns[]",
    )
    | _under(
        "plan",
        ".plan_id",
        ".source",
        ".applied",
        ".reach",
        ".reach.bounded",
        ".reach.reason_codes",
        ".reach.reason_codes[]",
        ".unplaced",
        ".unplaced[]",
        ".not_drawn",
        ".not_drawn[]",
        ".counts",
        ".counts.roles",
        ".counts.roles.edited",
        ".counts.roles.reached",
        ".counts.roles.outside",
        ".counts.evidence",
        ".counts.evidence.compared",
        ".counts.evidence.refused",
        ".counts.evidence.built",
        ".counts.evidence.unchecked",
    ),
}


#: What every drift finding holds (#2047). ``data`` is copied by an allowlist of
#: keys (``maintain.withheld``) and names the rest in ``withheld_fields``.
_FINDING = (
    "",
    "[]",
    *(
        f"[].{key}"
        for key in (
            "axis",
            "code",
            "finding_id",
            "identifier",
            "column",
            "severity",
            "detail",
            "exact",
            "impacted_models",
            "impacted_models[]",
            "impacted_metrics",
            "impacted_metrics[]",
            "data",
            "data.withheld_fields",
            "data.withheld_fields[]",
            "data.candidates[]",
        )
    ),
    *(f"[].data.{key}" for key in sorted(SAFE_KEYS | TYPE_KEYS)),
)


#: The commit and the configuration a baseline was taken at (#2050): object names,
#: paths of project files, digests of settings and codes.
_REVISION = (
    "",
    ".commit",
    ".uncommitted_changes",
    ".uncommitted_file_count",
    ".uncommitted_files",
    ".uncommitted_files[]",
    ".reason",
)
_CONFIGURATION = ("", ".digest", ".reason")
_PROVENANCE = tuple(
    [f".revision{path}" for path in _REVISION]
    + [f".configuration{path}" for path in _CONFIGURATION]
)
_PROVENANCE_COMPARED = (
    *_PROVENANCE,
    *(f".revision.current{path}" for path in _REVISION),
    *(f".configuration.current{path}" for path in _CONFIGURATION),
    *(
        f".{block}.{name}"
        for block in ("revision", "configuration")
        for name in ("status", "status_reason")
    ),
    ".configuration.differs",
    ".configuration.differs[]",
)


def _drift_fields(axis: str) -> frozenset[str]:
    return (
        _COMMON
        | _under("findings", *_FINDING)
        | _under(f"axes.{axis}.findings", *_FINDING)
        | frozenset(
            {
                "finding_count",
                # Always empty here (#646): no code the metadata axes report can
                # be acknowledged, so no reason a person wrote is returned.
                "acknowledged",
                "axes_run",
                "axes_run[]",
                "axes",
                f"axes.{axis}",
                f"axes.{axis}.run_at",
                f"axes.{axis}.scope",
                f"axes.{axis}.scope[]",
                f"axes.{axis}.finding_count",
                "baseline",
                "baseline.snapshot_created_at",
                "baseline.from",
                "baseline.values",
                "drift_path",
            }
        )
        | _under("baseline", *_PROVENANCE_COMPARED)
        | _under("excluded", *_EXCLUDED)
    )


KNOWN_FIELDS["schema_drift"] = _drift_fields("schema")
KNOWN_FIELDS["volume_drift"] = _drift_fields("volume")
#: What becomes of each watched JSON column (#2111): names, counts, limits and codes.
_SHAPE_COVERAGE = _under(
    "shape_coverage",
    "",
    "[]",
    *(
        f"[].{key}"
        for key in (
            "relation",
            "column",
            "declared_on",
            "declared_by",
            "status",
            "reason_code",
            "reason",
            "pinned_at",
            "path_count",
            "paths_unchecked",
            "became_maps",
            "became_maps[]",
            "limits_changed",
            "limits_changed[]",
            *(
                f"rows{k}"
                for k in ("", ".read", ".valid", ".null", ".empty", ".invalid")
            ),
            *(f"limits{k}" for k in ("", ".depth", ".max_paths", ".map_keys")),
            *(f"scan{k}" for k in ("", ".mode", ".sample_percent", ".reads")),
        )
    ),
)
_SHAPE_DATA = tuple(
    f"[].data.{key}"
    for key in (
        "paths_below[]",
        *(
            f"types_{side}.{name}"
            for side in ("before", "after")
            for name in ("object", "array", "string", "number", "boolean", "null")
        ),
        "readers",
        *(
            f"readers.{name}"
            for name in (
                "status",
                "complete",
                "reason_codes",
                "reason_codes[]",
                "count",
                "model_count",
                "items",
                "items[]",
                *(
                    f"items[].{part}"
                    for part in ("model", "column", "path", "reads", "presence_only")
                ),
                "passed_on",
                "passed_on[]",
                "passed_on[].model",
                "passed_on[].column",
            )
        ),
    )
)
KNOWN_FIELDS["shape_drift"] = (
    _drift_fields("shape")
    | _SHAPE_COVERAGE
    | _under("findings", *_SHAPE_DATA)
    | _under("axes.shape.findings", *_SHAPE_DATA)
)
#: ``maintain snapshot`` returns counts and names; the baseline itself is in the
#: store, which the suite searches beside this payload.
KNOWN_FIELDS["snapshot"] = (
    _COMMON
    | _under(
        "baseline",
        ".from",
        ".values",
        ".dataset_count",
        ".relationship_count",
        ".grain_baseline_count",
        ".column_detail_count",
        ".cache_updated_at",
        ".carried_forward",
        *_PROVENANCE,
        *(
            f".profile_check{path}"
            for path in (
                "",
                ".schema",
                ".schema.status",
                ".schema.reason",
                ".schema.compared",
                ".schema.unreadable",
                ".builds",
                ".builds.status",
                ".builds.reason",
                ".builds.built_relations",
                ".builds.unattributed",
                ".stale_count",
                ".elided",
                ".stale",
                ".stale[]",
                ".stale[].identifier",
                ".stale[].reason",
                ".stale[].profiled_at",
                ".stale[].rebuilt_at",
                ".stale[].pinned",
                ".stale[].counts_refreshed",
                ".stale[].columns_added",
                ".stale[].columns_added[]",
                ".stale[].columns_dropped",
                ".stale[].columns_dropped[]",
                ".stale[].columns_changed",
                ".stale[].columns_changed[]",
            )
        ),
    )
    | _under(
        "advance",
        "",
        ".advanced",
        ".advanced[]",
        ".advanced[].kind",
        ".advanced[].name",
        ".advanced[].state",
        ".advanced[].pinned_at",
        ".carried_forward",
        ".carried_forward.relation_count",
        ".carried_forward.elided",
        ".carried_forward.relations",
        ".carried_forward.relations[]",
        ".carried_forward.relations[].relation",
        ".carried_forward.relations[].pinned_at",
        ".carried_forward.relations[].open_findings",
        ".accepted_findings",
        ".accepted_findings[]",
        ".still_reported",
        ".still_reported[]",
        ".still_reported[].finding_id",
        ".still_reported[].code",
        ".still_reported[].reason",
        ".findings_kept",
    )
    | _under(
        "transform_layer",
        ".file_count",
        ".model_count",
        ".source_count",
        ".declared_model_count",
    )
    | _under(
        "semantic_layer",
        ".semantic_model_count",
        ".metric_count",
        ".declared_model_count",
    )
    | _under(
        "orchestration_layer",
        ".schedule",
        ".entry_count",
        ".definition_count",
        ".definitions_unread",
        ".definitions_unread[]",
        ".definitions_complete",
        ".unread",
    )
    | frozenset({"snapshot_path"})
    | _SHAPE_COVERAGE
)


class RecordingStore(MemoryStore):
    """A :class:`~.storage.MemoryStore` that also keeps every query-ledger row and
    every cache, drift baseline and drift report written, so the suite can search
    them.

    ``ledger_rows`` leaves out each row's ``sql``: that is the statement the agent
    wrote, so any literal in it came from the agent rather than from a table, and
    the corpus deliberately writes sentinels into literals to prove a refusal does
    not echo them back.
    """

    def __init__(self) -> None:
        super().__init__()
        self.ledger_rows: list[dict] = []
        self.saved_caches: list[str] = []
        self.saved_baselines: list[str] = []
        self.saved_reports: list[str] = []

    def append_query_log(self, entry: dict) -> None:
        super().append_query_log(entry)
        self.ledger_rows.append({k: v for k, v in entry.items() if k != "sql"})

    def save_cache(self, cache, *, now=None) -> str:
        self.saved_caches.append(cache.model_dump_json())
        return super().save_cache(cache, now=now)

    def save_snapshot(self, snapshot) -> str:
        self.saved_baselines.append(snapshot.model_dump_json())
        return super().save_snapshot(snapshot)

    def save_drift(self, report) -> str:
        self.saved_reports.append(report.model_dump_json())
        return super().save_drift(report)


def sentinel_tables() -> tuple[DemoTable, ...]:
    """The fixture's tables, as data, for a caller that writes them elsewhere."""

    people = [
        (
            i + 1,
            f"zq7x.person{i}@sentinel.test",
            f"+1-415-555-{7000 + i}",
            f"Zq7x Person{i}",
            ("ZQ7X_GOLD", "ZQ7X_SILVER", "ZQ7X_BRONZE")[i % 3],
            f"zq7x note {i}",
            _FIRST_DAY + timedelta(days=i),
            _FIRST_SEEN + timedelta(hours=i),
            Decimal("731950.0001") + i,
            27182.5 + i * 0.25,
            9_404_401 + i,
            i % 2 == 0,
            None if i % 2 else f"zq7x-ref-{i % 3}",
            "ZQ7X-NOT-A-NUMBER" if i == _ROWS - 1 else str(880_000 + i),
        )
        for i in range(_ROWS)
    ]
    visits = [(n + 1, (n % _ROWS) + 1, 9_404_401 + n) for n in range(_ROWS * 2)]
    return (
        DemoTable(
            name=SENTINEL_TABLE,
            columns=(
                ("id", "INTEGER"),
                ("email", "VARCHAR"),
                ("phone", "VARCHAR"),
                ("full_name", "VARCHAR"),
                ("tier", "VARCHAR"),
                ("note", "VARCHAR"),
                ("signup_date", "DATE"),
                ("last_seen", "TIMESTAMP"),
                ("balance", "DECIMAL(12, 4)"),
                ("score", "DOUBLE"),
                ("visits", "INTEGER"),
                ("active", "BOOLEAN"),
                ("referrer", "VARCHAR"),
                ("legacy_code", "VARCHAR"),
            ),
            rows=tuple(people),
            note="every value carries a values-free sentinel",
        ),
        DemoTable(
            name=SENTINEL_CHILD_TABLE,
            columns=(
                ("order_id", "INTEGER"),
                ("customer_id", "INTEGER"),
                ("visits", "INTEGER"),
            ),
            rows=tuple(visits),
            note="joins to the customers table on customer_id",
        ),
    )


def build_sentinel_warehouse(path: str | Path) -> Path:
    """Create the sentinel DuckDB warehouse at ``path`` (which must not exist)."""

    return generate_fixture_warehouse(path, sentinel_tables())


#: The fractional seconds of a time of day (``13:37:42.731950``). A payload carries
#: the cache's own timestamps, whose microseconds can spell any five-digit numeric
#: sentinel (#1225); the fixture's timestamps have none, so masking them hides no
#: value the fixture seeded, and the date sentinel stays where it was.
_FRACTIONAL_SECONDS = re.compile(r"(?<=\d\d:\d\d:\d\d)\.\d+")


def find_sentinels(text: str) -> list[str]:
    """The sentinels ``text`` contains, case-insensitively.

    Fractional seconds are masked first, so a timestamp the run itself wrote is
    never read as a seeded value."""

    lowered = _FRACTIONAL_SECONDS.sub(".", text.lower())
    return [s for s in SENTINELS if s in lowered]


def _dump(value: Any) -> str:
    if isinstance(value, Result):
        return json.dumps(
            {
                "result": value.model_dump(mode="json"),
                "envelope": to_envelope(value).model_dump(mode="json"),
            },
            default=str,
        )
    if isinstance(value, BaseException):
        return json.dumps(
            {
                "message": str(value),
                "envelope": env.error_for(value).model_dump(mode="json"),
            },
            default=str,
        )
    return json.dumps(value, default=str)


def _paths(value: Any, prefix: str = "") -> set[str]:
    """Every key and subkey path present in ``value``."""

    found: set[str] = set()
    if isinstance(value, dict):
        if prefix.endswith(".history.entity"):
            return found
        for key, sub in value.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            found.add(path)
            found |= _paths(sub, path)
    elif isinstance(value, list):
        path = f"{prefix}[]"
        for sub in value:
            found.add(path)
            found |= _paths(sub, path)
    return found


def _unknown_paths(command: str, data: dict) -> list[str]:
    return sorted(_paths(data) - KNOWN_FIELDS[command])


class ValuesFreeContract:
    """The values-free guarantees, as tests a host's suite inherits.

    Override :meth:`make_engine` to build the engine the way the host does. It
    must use the ``store`` it is handed, and the warehouse at ``warehouse``.
    """

    def make_engine(
        self, warehouse: Path, store: MemoryStore, result_mode: str
    ) -> DexEngine:
        return DexEngine(
            connector="duckdb",
            path=str(warehouse),
            config=DexConfig(connector="duckdb"),
            store=store,
            result_mode=result_mode,
        )

    # --- fixtures -------------------------------------------------------------

    @pytest.fixture
    def warehouse(self, tmp_path: Path) -> Path:
        return build_sentinel_warehouse(tmp_path / "sentinel.duckdb")

    @pytest.fixture
    def store(self) -> RecordingStore:
        return RecordingStore()

    @pytest.fixture
    def engine(self, warehouse: Path, store: RecordingStore) -> DexEngine:
        return self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)

    @pytest.fixture
    def full_engine(self, warehouse: Path, store: RecordingStore) -> DexEngine:
        return self.make_engine(warehouse, store, ResultMode.FULL.value)

    def assert_no_sentinel(self, *things: Any) -> None:
        for thing in things:
            text = thing if isinstance(thing, str) else _dump(thing)
            leaked = find_sentinels(text)
            assert not leaked, f"values-free output carried {leaked}: {text[:2000]}"

    # --- the fixture itself ---------------------------------------------------

    def test_the_fixture_does_carry_the_sentinels(self, full_engine) -> None:
        """Without this, a fixture that lost its sentinels would pass every check
        below by searching for something that was never there."""

        result = full_engine.profile(SENTINEL_TABLE)
        leaked = find_sentinels(_dump(result))
        assert {"zq7x", "1911-0", "73195", "94044"} <= set(leaked)

    # --- profile and the commands that read profiles --------------------------

    def test_a_profile_over_a_cold_cache_carries_no_value(self, engine, store) -> None:
        result = engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)

        assert result.result_mode is ResultMode.VALUES_FREE
        assert result.profiled_count == 2
        self.assert_no_sentinel(result, *store.saved_caches, store.ledger_rows)
        for dataset in result.datasets:
            assert dataset.values_withheld
        payload = to_envelope(result).data
        assert payload["result_mode"] == "values_free"
        for dataset in payload["datasets"]:
            assert dataset["withheld_fields"] == [
                "min_value",
                "max_value",
                "value_domain",
            ]
            for column in dataset["columns"]:
                assert not {"min_value", "max_value", "value_domain"} & set(column)

    def test_a_profile_over_a_full_cache_carries_no_value(
        self, engine, full_engine, store
    ) -> None:
        full_engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)
        assert find_sentinels("".join(store.saved_caches)), "the full run wrote values"

        result = engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)

        assert result.cache_hit_count == 2
        self.assert_no_sentinel(result, store.ledger_rows)
        # Served projected, and the full entries normal callers read are left
        # exactly as the full run wrote them: the mode replaces nothing.
        cache = store.load_cache()
        assert cache is not None
        assert not any(d.values_withheld for d in cache.datasets)

    def test_the_columns_shown_do_not_depend_on_the_cache(
        self, warehouse, tmp_path
    ) -> None:
        cold = self.make_engine(warehouse, RecordingStore(), "values_free")
        warm_store = RecordingStore()
        self.make_engine(warehouse, warm_store, "full").profile(SENTINEL_TABLE)
        warm = self.make_engine(warehouse, warm_store, "values_free")

        def shown(engine: DexEngine) -> list:
            data = to_envelope(engine.profile(SENTINEL_TABLE)).data
            return [c["name"] for c in data["datasets"][0]["columns"]]

        assert shown(cold) == shown(warm)

    def test_a_values_free_profile_is_never_served_as_full(
        self, engine, full_engine
    ) -> None:
        engine.profile(SENTINEL_TABLE)

        result = full_engine.profile(SENTINEL_TABLE)

        assert result.profiled_count == 1, "a withheld entry was served as complete"
        assert not result.datasets[0].values_withheld

    def test_map_relationships_inventory_and_diagram_carry_no_value(
        self, engine, store
    ) -> None:
        mapped = engine.map(full=True, verify=True)
        related = engine.relationships(verify=True)
        listed = engine.inventory(rank=True)
        drawn = engine.diagram(full=True)

        for result in (mapped, related, listed, drawn):
            assert result.result_mode is ResultMode.VALUES_FREE
        assert mapped.cache is not None
        assert all(d.values_withheld for d in mapped.cache.datasets if d.columns)
        self.assert_no_sentinel(
            mapped, related, listed, drawn, *store.saved_caches, store.ledger_rows
        )

    # --- query ----------------------------------------------------------------

    @pytest.mark.parametrize("sql", ACCEPTED_QUERIES)
    def test_an_accepted_query_returns_numbers_only(self, engine, sql) -> None:
        engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)

        result = engine.query(sql)

        assert result.result_mode is ResultMode.VALUES_FREE
        assert result.row_count == 1
        assert not result.truncated
        for value in result.cells[0]:
            assert value is None or isinstance(value, (int, float, Decimal)), value

    @pytest.mark.parametrize(("sql", "code"), REFUSED_QUERIES)
    def test_a_refused_query_returns_its_code_and_no_cell(
        self, engine, store, sql, code
    ) -> None:
        engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)

        with pytest.raises(ValuesFreeError) as refused:
            engine.query(sql)

        assert refused.value.code is code
        self.assert_no_sentinel(refused.value, store.ledger_rows)

    def test_a_batch_refuses_per_statement_and_carries_no_refused_cell(
        self, engine, store
    ) -> None:
        engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE)
        refused = [sql for sql, _code in REFUSED_QUERIES]

        result = engine.query_batch(*ACCEPTED_QUERIES, *refused, CAST_FAILURE_QUERY)

        assert result.result_mode is ResultMode.VALUES_FREE
        statuses = [r.status for r in result.results]
        assert statuses[: len(ACCEPTED_QUERIES)] == ["ok"] * len(ACCEPTED_QUERIES)
        for statement, (_sql, code) in zip(
            result.results[len(ACCEPTED_QUERIES) :], REFUSED_QUERIES, strict=False
        ):
            assert statement.status == "refused"
            assert statement.code == code.value
            assert statement.cells == []
        last = result.results[-1]
        assert last.status == "failed"
        assert last.code == ValuesFreeCode.WAREHOUSE_REFUSED.value
        assert last.cells == []
        # Accepted cells are aggregates over the sentinel rows and so near their
        # values by design; everything else in the batch must carry none.
        self.assert_no_sentinel(
            *[r.model_dump_json() for r in result.results if r.status != "ok"],
            result.warnings,
            result.notes,
            store.ledger_rows,
        )

    def test_a_query_across_targets_holds_to_the_mode(self, engine) -> None:
        engine.profile(SENTINEL_TABLE)

        result = engine.query_across(
            "select count(*) from {ds}.customers",
            "select email from {ds}.customers",
            targets=["main"],
        )

        assert [r.status for r in result.results] == ["ok", "refused"]
        assert result.results[1].code == ValuesFreeCode.BARE_COLUMN.value

    def test_a_warehouse_error_quotes_no_value(self, engine, store) -> None:
        engine.profile(SENTINEL_TABLE)

        with pytest.raises(WarehouseQueryError) as failed:
            engine.query(CAST_FAILURE_QUERY)

        self.assert_no_sentinel(failed.value, store.ledger_rows)
        assert failed.value.__cause__ is None
        envelope = env.error_for(failed.value)
        assert envelope.reason is env.Reason.EXECUTION_FAILURE
        assert envelope.data["code"] == ValuesFreeCode.WAREHOUSE_REFUSED.value

    def test_the_same_cast_error_fails_outside_the_mode_with_its_words(
        self, full_engine
    ) -> None:
        """The control: without it, a release in which the cast stopped failing
        would pass the test above while proving nothing. Outside the mode the
        failure keeps the warehouse's words (a conversion failure, with the type
        it expected) and the value they quote is masked (#1070)."""

        full_engine.profile(SENTINEL_TABLE)

        with pytest.raises(WarehouseQueryError) as failed:
            full_engine.query(CAST_FAILURE_QUERY)

        message = str(failed.value)
        assert "convert" in message.lower()
        assert VALUE_WITHHELD in message
        assert not find_sentinels(message)

    # --- the mode itself ------------------------------------------------------

    def test_a_pinned_engine_refuses_a_call_asking_for_full_results(
        self, engine
    ) -> None:
        with pytest.raises(ValuesFreeError) as refused:
            engine.profile(SENTINEL_TABLE, result_mode="full")

        assert refused.value.code is ValuesFreeCode.RESULT_MODE_PINNED

    def test_a_full_engine_lets_one_call_opt_in(self, full_engine) -> None:
        result = full_engine.profile(SENTINEL_TABLE, result_mode="values_free")

        assert result.result_mode is ResultMode.VALUES_FREE
        self.assert_no_sentinel(result)

    def test_a_command_not_reviewed_for_the_mode_refuses(self, engine) -> None:
        engine.profile(SENTINEL_TABLE)
        for call in (
            lambda: engine.cluster(SENTINEL_TABLE),
            lambda: engine.semantic_values("tier"),
            lambda: engine.check(),
            lambda: engine.grain_drift(),
            lambda: engine.verify(),
            lambda: engine.plans(),
        ):
            with pytest.raises(ValuesFreeError) as refused:
                call()
            assert refused.value.code is ValuesFreeCode.COMMAND_NOT_VALUES_FREE

    def test_the_repository_config_cannot_select_the_mode(
        self, warehouse, tmp_path
    ) -> None:
        root = tmp_path / "repo"
        (root / ".dex").mkdir(parents=True)
        (root / ".dex" / "config.yml").write_text(
            f"connector: duckdb\nduckdb:\n  path: {warehouse}\nresult_mode: full\n",
            encoding="utf-8",
        )

        pinned = DexEngine.from_repo(root, result_mode="values_free")
        unpinned = DexEngine.from_repo(root)

        assert pinned.result_mode is ResultMode.VALUES_FREE
        assert unpinned.result_mode is ResultMode.FULL
        assert any("result_mode" in w for w in unpinned.config.load_warnings)

    # --- the tripwire ---------------------------------------------------------

    def test_lineage_names_nodes_and_never_a_value(self) -> None:
        """``explore lineage`` over a manifest carrying the sentinels (#1765).

        Composed from a manifest rather than the engine, since the command reads
        a dbt project's manifest and this suite carries none. The sentinels sit
        wherever a manifest holds a value: a population's rule and filter
        values, a test's name and arguments, descriptions, ``meta`` and SQL. A
        plan document marks the model edited, so the evidence half is read too.
        """

        from types import SimpleNamespace

        from .explore.lineage import PlanInput, compose

        value = SENTINELS[0]
        model = "model.shop.orders"
        manifest = {
            "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
            "nodes": {
                model: {
                    "unique_id": model,
                    "resource_type": "model",
                    "name": "orders",
                    "package_name": "shop",
                    "original_file_path": "models/orders.sql",
                    "description": f"orders {value}",
                    "raw_code": f"select '{value}' as status",
                    "relation_name": "w.main.orders",
                    # Literals in a value, a filter and an expression with no name.
                    "compiled_code": (
                        f"select id, '{value}' as status, concat(name, '{value}') "  # noqa: S608
                        f"as label, '{value}' from w.raw.orders "
                        f"where tier = '{value}'"
                    ),
                    "config": {
                        "materialized": "table",
                        "meta": {
                            "x": value,
                            "dex": {
                                "grain": ["status"],
                                "population": {
                                    "rule": f"only {value}",
                                    "filters": [
                                        {"column": "status", "includes": [value]}
                                    ],
                                },
                            },
                        },
                    },
                    "columns": {
                        "status": {
                            "name": "status",
                            "description": value,
                            "data_type": value,
                            "expr": value,
                            "config": {"meta": {"contains_pii": True, "extra": value}},
                        }
                    },
                    "depends_on": {"nodes": ["source.shop.raw.orders"]},
                },
                "test.shop.accepted": {
                    "resource_type": "test",
                    "name": f"accepted_values_orders_status__{value}",
                    "attached_node": model,
                    "column_name": "status",
                    "test_metadata": {
                        "name": "accepted_values",
                        "kwargs": {"values": [value]},
                    },
                    "config": {
                        "enabled": True,
                        "severity": "warn",
                        "warn_if": value,
                        "error_if": value,
                        "where": value,
                        "fail_calc": value,
                    },
                    "depends_on": {"nodes": [model]},
                },
            },
            "sources": {
                "source.shop.raw.orders": {
                    "unique_id": "source.shop.raw.orders",
                    "resource_type": "source",
                    "name": "orders",
                    "source_name": "raw",
                    "package_name": "shop",
                    "relation_name": "w.raw.orders",
                    "description": value,
                    "depends_on": {"nodes": []},
                }
            },
            "semantic_models": {
                "semantic_model.shop.orders": {
                    "unique_id": "semantic_model.shop.orders",
                    "resource_type": "semantic_model",
                    "name": "orders",
                    "package_name": "shop",
                    "entities": [{"name": "order", "type": "primary", "expr": value}],
                    "dimensions": [
                        {"name": "status", "type": "categorical", "description": value}
                    ],
                    "measures": [
                        {
                            "name": "total",
                            "agg": "sum",
                            "expr": f"case when status = '{value}' then 1 end",
                            "label": value,
                            "agg_params": {"extra": value},
                        },
                        {"name": "amount", "agg": "sum", "expr": f"'{value}'"},
                    ],
                    "description": value,
                    "depends_on": {"nodes": [model]},
                }
            },
            "metrics": {
                "metric.shop.paid": {
                    "unique_id": "metric.shop.paid",
                    "resource_type": "metric",
                    "name": "paid",
                    "package_name": "shop",
                    "label": value,
                    "description": value,
                    "type": "simple",
                    "type_params": {
                        "measure": {
                            "name": "amount",
                            "filter": {"where_sql_template": f"x = '{value}'"},
                            "alias": value,
                        }
                    },
                    "filter": {"where_sql_template": f"status = '{value}'"},
                    "depends_on": {"nodes": ["semantic_model.shop.orders"]},
                },
                # A ratio and a derived metric whose input filters, alias and
                # expression carry the sentinel (#1995): only names come out.
                "metric.shop.paid_share": {
                    "unique_id": "metric.shop.paid_share",
                    "resource_type": "metric",
                    "name": "paid_share",
                    "package_name": "shop",
                    "type": "ratio",
                    "type_params": {
                        "numerator": {
                            "name": "paid",
                            "filter": {"where_sql_template": f"y = '{value}'"},
                            "alias": value,
                        },
                        "denominator": {"name": "paid"},
                    },
                    "depends_on": {"nodes": ["metric.shop.paid"]},
                },
                "metric.shop.paid_delta": {
                    "unique_id": "metric.shop.paid_delta",
                    "resource_type": "metric",
                    "name": "paid_delta",
                    "package_name": "shop",
                    "type": "derived",
                    "type_params": {
                        "expr": f"paid - '{value}'",
                        "metrics": [
                            {
                                "name": "paid",
                                "filter": {"where_sql_template": f"z = '{value}'"},
                                "alias": value,
                                "offset_window": {"count": 1, "granularity": value},
                            }
                        ],
                    },
                    "depends_on": {"nodes": ["metric.shop.paid"]},
                },
            },
        }
        edit = SimpleNamespace(
            path="models/orders.sql",
            kind="model_sql",
            op="upsert",
            old_content_hash="h",
        )
        result = compose(
            manifest,
            newer_files=2,
            plan=PlanInput("p1", [edit]),
            columns=True,
            full=True,
            result_mode=ResultMode.VALUES_FREE,
        )
        envelope = to_envelope(result)
        self.assert_no_sentinel(envelope.model_dump(mode="json"))
        read = next(e for e in envelope.data["edges"] if e["to"] == model)
        assert read["columns"] == [
            {"from": "id", "to": "id"},
            {"from": "name", "to": "label"},
        ]
        assert read["row_columns"] == ["tier"]
        assert envelope.data["indeterminate"][0]["reason_code"] == "unnamed_output"
        assert {
            "code": "manifest_stale",
            "count": 2,
            "leaves_out": True,
        } in envelope.data["warning_codes"]
        assert _unknown_paths("lineage", envelope.data) == []
        roles = {node["id"]: node["plan"]["role"] for node in envelope.data["nodes"]}
        assert roles[model] == "edited"
        assert roles["metric.shop.paid"] == "reached"
        inputs = {
            node["id"]: node["metric"]["inputs"]
            for node in envelope.data["nodes"]
            if node["metric"] is not None
        }
        assert inputs["metric.shop.paid"][0]["node"] == "semantic_model.shop.orders"
        assert inputs["metric.shop.paid_share"][0]["role"] == "numerator"
        assert inputs["metric.shop.paid_delta"][0]["node"] == "metric.shop.paid"

    def test_the_paths_read_of_a_json_column_carry_no_value(self) -> None:
        """``explore lineage --json-paths`` and the paths on an edge (#2128): keys that
        are field names, and never a literal compared with, a default, or a map's key
        that is a value itself."""

        pytest.importorskip("sqlglot")
        from .explore.lineage import compose

        name = SENTINELS[0]
        email = f"{name}@example.com"

        def model(uid: str, sql: str, parent: str) -> dict[str, Any]:
            return {
                "resource_type": "model",
                "name": uid.rsplit(".", 1)[-1],
                "unique_id": uid,
                "relation_name": f"db.dev.{uid.rsplit('.', 1)[-1]}",
                "compiled_code": sql,
                "columns": {},
                "depends_on": {"nodes": [parent]},
            }

        source, stg, fct = "source.shop.raw.log", "model.shop.stg", "model.shop.fct"
        nodes = {
            stg: model(
                stg,
                "select payload->'customer' as customer, "  # noqa: S608
                f"coalesce(payload->>'city', '{name}') as city, "
                f"payload->'by_email'->'{email}'->>'plan' as plan, "
                f"payload->('{name}' || id) as x from db.raw.log "
                f"where payload->>'owner' = '{name}'",
                source,
            ),
            fct: model(fct, "select customer->>'id' as id from db.dev.stg", stg),
        }
        manifest = {
            "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
            "nodes": nodes,
            "sources": {
                source: {
                    "resource_type": "source",
                    "source_name": "raw",
                    "name": "log",
                    "unique_id": source,
                    "relation_name": "db.raw.log",
                    "columns": {},
                }
            },
            "parent_map": {
                uid: node["depends_on"]["nodes"] for uid, node in nodes.items()
            },
        }
        result = compose(
            manifest,
            column="raw.log.payload",
            json_paths=True,
            full=True,
            result_mode=ResultMode.VALUES_FREE,
        )
        envelope = to_envelope(result)
        self.assert_no_sentinel(envelope.model_dump(mode="json"))
        assert _unknown_paths("lineage", envelope.data) == []
        assert [p["path"] for p in envelope.data["json_paths"]["paths"]] == [
            "$.by_email.*.plan",
            "$.city",
            "$.customer",
            "$.customer.id",
            "$.owner",
        ]
        assert envelope.data["json_paths"]["reason_codes"] == ["json_path_not_literal"]

    def test_diagnose_codes_names_codes_and_never_a_value(
        self, warehouse: Path, tmp_path: Path
    ) -> None:
        """``DexEngine.diagnose_codes`` over a failing test on the sentinel table
        (#1730), the one way to diagnose on an engine pinned to the mode.

        A ``unique`` test on ``customers.tier`` fails, since every tier repeats;
        the incident comes from the caller's own source, as the Dagster sensor
        hands it, so no Elementary table is needed. The diagnosis reads the
        source relation itself, and its result, serialized as Dagster gets it,
        carries no sentinel. ``maintain diagnose`` itself stays refused.
        """

        from datetime import UTC

        from .maintain.incident_sources import ExtraSource
        from .maintain.incidents import SourceHistory
        from .maintain.observations import Observation, RunRef, Subject

        root = tmp_path / "repo"
        (root / "target").mkdir(parents=True)
        (root / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
        model = "model.shop.stg_customers"
        test = "test.shop.unique_stg_customers_tier.0a1b2c"
        source = "source.shop.raw.customers"
        manifest = {
            "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
            "nodes": {
                model: {
                    "unique_id": model,
                    "resource_type": "model",
                    "package_name": "shop",
                    "name": "stg_customers",
                    "database": "sentinel",
                    "schema": "main",
                    "config": {"enabled": True},
                    "depends_on": {"nodes": [source]},
                },
                test: {
                    "unique_id": test,
                    "resource_type": "test",
                    "package_name": "shop",
                    "name": "unique_stg_customers_tier",
                    "column_name": "tier",
                    "config": {"enabled": True, "severity": "ERROR"},
                    "test_metadata": {
                        "name": "unique",
                        "kwargs": {"column_name": "tier"},
                    },
                    "depends_on": {"nodes": [model]},
                    "attached_node": model,
                },
            },
            "sources": {
                source: {
                    "unique_id": source,
                    "resource_type": "source",
                    "package_name": "shop",
                    "source_name": "raw",
                    "name": SENTINEL_TABLE,
                    "identifier": SENTINEL_TABLE,
                    "database": "sentinel",
                    "schema": "main",
                }
            },
            "macros": {},
            "disabled": {},
        }
        (root / "target" / "manifest.json").write_text(json.dumps(manifest))
        now = datetime.now(UTC).replace(microsecond=0)
        runs = (
            RunRef(run="run-1", sequence=1, at=now - timedelta(hours=2)),
            RunRef(run="run-2", sequence=2, at=now - timedelta(hours=1)),
        )
        observations = tuple(
            Observation(
                subject=Subject.of(test),
                test=test,
                outcome=outcome,  # type: ignore[arg-type]
                source="dagster",
                run=run.run,
                sequence=run.sequence,
                at=run.at,
            )
            for run, outcome in zip(runs, ("good", "bad"), strict=True)
        )
        store = RecordingStore()
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        # The host's engine, over a project this test writes: the dbt project
        # is found from the repository root.
        engine.repo_root = str(root)

        result = engine.diagnose_codes(
            extra=[
                ExtraSource(
                    "dagster", observations, SourceHistory(name="dagster", runs=runs)
                )
            ],
            exclusive=True,
        )

        [diagnosis] = result.diagnoses
        assert [c.kind for c in diagnosis.causes] == ["duplicate_load"]
        self.assert_no_sentinel(result.model_dump(mode="json", by_alias=True))
        self.assert_no_sentinel(store.ledger_rows, *store.saved_caches)
        with pytest.raises(ValuesFreeError) as refused:
            engine.diagnose()
        assert refused.value.code is ValuesFreeCode.COMMAND_NOT_VALUES_FREE

    def test_observe_codes_reads_counts_and_digests_and_never_a_value(
        self, warehouse: Path
    ) -> None:
        """``DexEngine.observe_codes`` over the sentinel table's timestamp
        (#1729), the probe the Dagster source observation sensor runs on an
        engine pinned to the mode: each rung's reading, serialized, carries no
        sentinel, and neither does any ledger row or cache it wrote."""

        from dataclasses import asdict

        from .orchestration_observe import ObservedSource

        store = RecordingStore()
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        sources = [
            ObservedSource(
                unique_id="source.shop.main.customers",
                database=None,
                schema="main",
                name=SENTINEL_TABLE,
                rung=rung,  # type: ignore[arg-type]
                column=column,
                previous_bound=bound,
            )
            for rung, column, bound in (
                # Kept from 1906, so the compared window holds every row and
                # its seconds sum is computed from every sentinel timestamp.
                ("scan", "last_seen", -2_000_000_000),
                ("pruned", "last_seen", None),
                ("metadata", "last_seen", None),
                ("scan", "signup_date", None),
                # A column holding sentinels as text: refused as not temporal,
                # and the refusal names no value.
                ("scan", "email", None),
            )
        ]
        readings = engine.observe_codes(
            sources, now=datetime(2030, 1, 2, 12, tzinfo=UTC)
        )

        assert [r.status for r in readings[:4]] == ["read"] * 4
        assert readings[0].previous is not None and readings[0].previous.rows > 0
        assert readings[4].status == "unchecked"
        self.assert_no_sentinel([asdict(r) for r in readings])
        self.assert_no_sentinel(store.ledger_rows, *store.saved_caches)

    def test_verify_codes_reads_codes_and_counts_and_never_a_value(
        self, warehouse: Path, tmp_path: Path
    ) -> None:
        """``DexEngine.verify_codes`` over a model built on the sentinel table
        (#1728), the Dex verify checks the Dagster component runs on an engine
        pinned to the mode: a unit whose out-of-range extremes are sentinels, a
        filter listing one, a documented column the table lacks, and a
        deadline over sentinel timestamps. Each entry, serialized, carries no
        sentinel, and neither does any ledger row or cache it wrote; the unit
        claim fails, so the values were read and withheld, not missed."""

        from .verify_claims import Cadence, verify_claims

        project = tmp_path / "project"
        (project / "target").mkdir(parents=True)
        (project / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
        relation = f'"sentinel"."main"."{SENTINEL_TABLE}"'
        parent = f'"sentinel"."main"."{SENTINEL_CHILD_TABLE}"'

        def column(name: str, **dex: Any) -> dict[str, Any]:
            return {"name": name, "config": {"meta": {"dex": dex}}}

        model = {
            "name": SENTINEL_TABLE,
            "resource_type": "model",
            "package_name": "shop",
            "relation_name": relation,
            "compiled_code": f"select * from {parent}",  # noqa: S608
            "depends_on": {"nodes": ["source.shop.main.orders"]},
            "config": {
                "materialized": "table",
                "meta": {
                    "dex": {
                        "grain": ["id"],
                        "population": {
                            "filters": [{"column": "tier", "includes": ["ZQ7X_GOLD"]}]
                        },
                    }
                },
            },
            "columns": {
                c["name"]: c
                for c in (
                    column("id"),
                    column("email"),
                    column("ghost"),
                    column("tier"),
                    column("score", unit="fraction"),
                    column(
                        "last_seen",
                        role="time",
                        freshness={
                            "deadline": "00:00",
                            "timezone": "UTC",
                            "basis": "capture",
                        },
                    ),
                )
            },
        }
        manifest = {
            "metadata": {"project_name": "shop"},
            "nodes": {f"model.shop.{SENTINEL_TABLE}": model},
            "sources": {
                "source.shop.main.orders": {
                    "name": SENTINEL_CHILD_TABLE,
                    "resource_type": "source",
                    "relation_name": parent,
                }
            },
        }
        (project / "target" / "manifest.json").write_text(json.dumps(manifest))
        store = RecordingStore()
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        # The component's engine reads the repository's dbt project.
        engine.repo_root = str(project)
        claims = verify_claims(manifest)
        entries = [
            entry
            for cadence in Cadence
            for entry in engine.verify_codes(claims, cadence=cadence)
        ]

        codes = {f.code for e in entries for f in e.findings}
        assert {"unit_out_of_range", "column_missing"} <= codes, codes
        assert {e.relation for e in entries if e.findings} == {
            f"sentinel.main.{SENTINEL_TABLE}"
        }
        assert all("relation" in e.metadata() for e in entries)
        self.assert_no_sentinel([e.metadata() for e in entries])
        self.assert_no_sentinel(store.ledger_rows, *store.saved_caches)

    @pytest.mark.parametrize("mode", list(ResultMode))
    def test_a_declared_raw_log_carries_no_value(
        self, warehouse: Path, tmp_path: Path, mode: ResultMode
    ) -> None:
        """A source declared as a raw log (#2112), its conditions comparing columns
        with sentinels and its loads starting at sentinel times. ``profile`` and
        ``map`` report it, and ``verify_codes`` judges it in the mode, with none of
        them anywhere; the latest load is found, so the rows were read."""

        from .verify_claims import Cadence, raw_log_claims

        project = tmp_path / "project"
        (project / "models").mkdir(parents=True)
        (project / "target").mkdir()
        (project / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
        declared = {
            "key": "id",
            "operation": {"column": "tier", "delete": "ZQ7X_SILVER"},
            "order": ["last_seen"],
            "load": "referrer",
            "loads": {
                "relation": f"source('main', '{SENTINEL_TABLE}')",
                "id": "id",
                "match": {"tier": ["ZQ7X_GOLD", "ZQ7X_SILVER"]},
                "started_at": "last_seen",
                "complete": {"tier": "ZQ7X_GOLD"},
                "full": True,
            },
            "deletes": "absent_from_full",
            "freshness": {"max_lag": "1h"},
        }
        table = {"name": SENTINEL_TABLE, "meta": {"dex": {"raw_log": declared}}}
        # JSON is YAML, and the suite needs no writer for it.
        (project / "models" / "_sources.yml").write_text(
            json.dumps({"sources": [{"name": "main", "tables": [table]}]})
        )
        store = RecordingStore()
        engine = self.make_engine(warehouse, store, mode.value)
        engine.repo_root = str(project)

        profiled = to_envelope(engine.profile(SENTINEL_TABLE, use_project=True)).data
        mapped = to_envelope(engine.map(use_project=True)).data

        [block] = [d["raw_log"] for d in profiled["datasets"]]
        assert block["latest_complete_load"]["status"] == "found", block
        shown = next(o["raw_log"] for o in mapped["objects"] if "raw_log" in o)
        # Each command read the clock for itself.
        for found in (block, shown):
            assert found["latest_complete_load"].pop("age_seconds") > 0
        assert block == shown
        self.assert_no_sentinel(block)
        if mode is not ResultMode.VALUES_FREE:
            return
        self.assert_no_sentinel(profiled, mapped, *store.saved_caches)
        manifest = {
            "metadata": {"project_name": "shop"},
            "nodes": {},
            "sources": {
                f"source.shop.main.{SENTINEL_TABLE}": {
                    **table,
                    "source_name": "main",
                    "package_name": "shop",
                    "relation_name": f'"sentinel"."main"."{SENTINEL_TABLE}"',
                }
            },
        }
        (project / "target" / "manifest.json").write_text(json.dumps(manifest))
        claims = raw_log_claims(manifest)
        entries = engine.verify_codes(claims, cadence=Cadence.SCHEDULED)
        assert [e.status.value for e in entries] == ["passed", "failed"], entries
        self.assert_no_sentinel([e.metadata() for e in entries], *store.ledger_rows)

    @pytest.mark.parametrize("mode", list(ResultMode))
    def test_a_recognized_raw_log_carries_no_value(
        self, warehouse: Path, store: RecordingStore, mode: ResultMode
    ) -> None:
        """A raw log known by its column names (#2114) beside the ledger that says how
        to read it. Its stream, its key's paths and the path it is ordered by are text
        of the ledger's rows, sentinels here, and the mode withholds them from every
        report and from the cache. Its codes, the age of its latest load and the count
        of them stay, so the rows were read. No payload is shown in either mode."""

        text, moment = "VARCHAR", "TIMESTAMP"
        when = "1911-03-17 13:37:00"
        body = '{"zq7x_id": "zq7x", "zq7x_at": "zq7x"}'

        def table(name: str, row: dict[str, tuple[str, Any]]) -> DemoTable:
            return DemoTable(
                name=name,
                columns=tuple((column, kind) for column, (kind, _v) in row.items()),
                rows=(tuple(value for _kind, value in row.values()),),
                note="a raw log's layout",
            )

        landed = (
            table(
                "landed",
                {
                    "_dex_stream": (text, "zq7x.zq7x_people"),
                    "_dex_key": (text, "zq7x"),
                    "_dex_op": (text, "upsert"),
                    "_dex_payload": (text, body),
                    "_dex_observed_at": (moment, when),
                    "_dex_run_id": (text, "zq7x"),
                    "_dex_seq": ("BIGINT", 0),
                },
            ),
            table(
                "requests",
                {
                    "request_id": (text, "zq7x"),
                    "connection": (text, "zq7x"),
                    "status": (text, "succeeded"),
                    '"at"': (moment, when),
                },
            ),
            table(
                "runs",
                {
                    "run_id": (text, "zq7x"),
                    "stream": (text, "zq7x.zq7x_people"),
                    "event": (text, "committed"),
                    "started_at": (moment, when),
                    "complete": ("BOOLEAN", True),
                    "refresh": (text, "full"),
                    "slice": (text, "zq7x"),
                },
            ),
            table(
                "streams",
                {
                    "contract_version": (text, "1"),
                    "stream": (text, "zq7x.zq7x_people"),
                    "landing_table": (text, "main.landed"),
                    '"at"': (moment, when),
                    "kind": (text, "change"),
                    "key": (text, '["zq7x_id"]'),
                    "delete_rule": (text, "absent_from_full"),
                    "order_rule": (
                        text,
                        '{"by": "cursor", "path": "zq7x_at", "type": "timestamp"}',
                    ),
                    "payload_format": (text, "json"),
                },
            ),
        )
        warehouse.unlink()
        generate_fixture_warehouse(warehouse, (*sentinel_tables(), *landed))
        engine = self.make_engine(warehouse, store, mode.value)

        results = {
            "inventory": engine.inventory(),
            "profile": engine.profile("landed"),
            "map": engine.map(),
        }
        reported = {name: to_envelope(found).data for name, found in results.items()}
        for name, data in reported.items():
            entries = data.get("datasets") or data["objects"]
            [block] = [e["raw_log"] for e in entries if "raw_log" in e]
            assert block["status"] == "recognized", block
            assert block["deletes"] == "absent_from_full", block
            assert block["latest_complete_load"]["complete_loads"] == 1, block
            if mode is ResultMode.VALUES_FREE:
                assert "stream" in block["withheld_fields"]
                self.assert_no_sentinel(data)
                assert not _unknown_paths(name, data)
            else:
                assert block["stream"] == "zq7x.zq7x_people"
        # The cache a map hands back to a library caller, beside its payload.
        assert results["map"].cache.recognized_logs
        if mode is ResultMode.VALUES_FREE:
            self.assert_no_sentinel(*results.values(), *store.saved_caches)
            return
        # The contract a full run kept is not handed to a values-free one.
        after = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value).map()
        assert after.cache.recognized_logs
        self.assert_no_sentinel(after)

    def _rebuild(self, warehouse: Path, *, drifted: bool) -> None:
        """The fixture written again with an enum table beside it, as it is
        first or ``drifted`` on both free axes: a column gone, one retyped, an
        enum label added, and a table that lost most of its rows. Rebuilt by the
        fixture's own writer, since nothing else here may open one to write."""

        labels = ["ZQ7X_GOLD", "ZQ7X_SILVER", *(["ZQ7X_LEAD"] if drifted else [])]
        people, orders = sentinel_tables()
        if drifted:
            gone = [name for name, _ in people.columns].index("referrer")
            people = replace(
                people,
                columns=tuple(
                    (name, "BIGINT" if name == "visits" else data_type)
                    for name, data_type in people.columns
                    if name != "referrer"
                ),
                rows=tuple(row[:gone] + row[gone + 1 :] for row in people.rows),
            )
            orders = replace(orders, rows=orders.rows[:5])
        enum = ", ".join(f"'{label}'" for label in labels)
        members = DemoTable(
            name=SENTINEL_ENUM_TABLE,
            columns=(("id", "INTEGER"), ("tier", f"ENUM({enum})")),
            rows=((1, "ZQ7X_GOLD"), (2, "ZQ7X_SILVER")),
            note="an enum's type spells its values out",
        )
        warehouse.unlink()
        generate_fixture_warehouse(warehouse, (people, orders, members))

    def _with_documents(self, warehouse: Path, *, changed: bool = False) -> None:
        """The fixture written again with a table of JSON documents beside it. Keys
        that are values are maps by each of the two rules, and every leaf is a
        sentinel; ``visits`` and the other field names are not. ``changed`` moves
        every map key, turns ``visits`` into text and adds ``zone``."""

        shift = 500 if changed else 0

        documents = [
            json.dumps(
                {
                    "visits": f"zq7x{i}" if changed else 9_404_401 + i,
                    "seen_at": f"1911-03-17T13:37:{i:02d}",
                    "by_email": {f"zq7x.person{i}@sentinel.test": {"note": "zq7x"}},
                    "by_phone": {f"+1-415-555-{7000 + i}": 27182.5},
                    "by_slug": {f"zq7x-page-{i + shift}": {"tags": ["ZQ7X_GOLD"]}},
                    **({"zone": "zq7x"} if changed else {}),
                }
            )
            for i in range(_ROWS)
        ]
        table = DemoTable(
            name=SENTINEL_JSON_TABLE,
            columns=(("id", "INTEGER"), ("document", "VARCHAR")),
            rows=(*enumerate(documents), (_ROWS, "zq7x is not json"), (_ROWS + 1, "")),
            note="JSON whose map keys and leaves are sentinels",
        )
        warehouse.unlink()
        generate_fixture_warehouse(warehouse, (*sentinel_tables(), table))

    @pytest.mark.parametrize("mode", list(ResultMode))
    def test_the_shape_of_a_json_column_carries_no_value(
        self, warehouse, store, mode
    ) -> None:
        self._with_documents(warehouse)
        engine = self.make_engine(warehouse, store, mode.value)

        result = engine.shape(SENTINEL_JSON_TABLE, column="document", map_keys=5)

        payload = to_envelope(result).data
        maps = {
            entry["path"]: (entry["map"]["distinct_keys"], entry["map"]["rule"])
            for entry in payload["paths"]
            if entry["kind"] == "map"
        }
        assert maps == {
            "$.by_email.*": (_ROWS, "identifier_keys"),
            "$.by_phone.*": (_ROWS, "identifier_keys"),
            "$.by_slug.*": (_ROWS, "distinct_keys"),
        }
        assert payload["withheld_fields"] == ["map_keys"]
        assert payload["counts"]["invalid"] == 1
        assert _unknown_paths("shape", payload) == []
        self.assert_no_sentinel(result, *store.saved_caches, store.ledger_rows)

    def test_the_drift_of_a_json_columns_shape_carries_no_value(
        self, warehouse, monkeypatch
    ) -> None:
        """A watched JSON column pinned in the mode and compared after its map keys,
        a type and a field changed (#2111): neither the results nor the baseline and
        drift report stored carry a sentinel, and the drift is found."""

        definitions = ProjectDefinitions(
            present=True,
            payload_columns=[
                DeclaredPayload(
                    declared_on=SENTINEL_JSON_TABLE,
                    kind="model",
                    column="document",
                    limits={"map_keys": 6},
                )
            ],
        )
        store = RecordingStore()
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        monkeypatch.setattr(
            engine,
            "project_format",
            lambda: SimpleNamespace(name="stub", definitions=lambda: definitions),
        )
        self._with_documents(warehouse)
        pinned = engine.snapshot()
        engine.close()
        self._with_documents(warehouse, changed=True)
        drift = engine.shape_drift()
        [accepted] = [f for f in drift.findings if f.data["path"] == "$.zone"]
        partial = engine.snapshot(findings=[accepted.finding_id])
        engine.close()

        assert {(f.code, f.data["path"]) for f in drift.findings} == {
            ("payload_path_added", "$.zone"),
            ("payload_path_retyped", "$.visits"),
        }
        self.assert_no_sentinel(pinned, drift, partial)
        self.assert_no_sentinel(*store.saved_baselines, *store.saved_reports)
        for command, result in (
            ("snapshot", pinned),
            ("shape_drift", drift),
            ("snapshot", partial),
        ):
            assert _unknown_paths(command, to_envelope(result).data) == []

    def test_a_shape_refusal_carries_no_value(self, engine) -> None:
        for relation, column in ((SENTINEL_TABLE, "visits"), (SENTINEL_TABLE, "gone")):
            with pytest.raises(ShapeRefusedError) as refused:
                engine.shape(relation, column=column)
            self.assert_no_sentinel(refused.value)

    def _assert_drift_found(self, schema: Any, volume: Any) -> None:
        found = {(f.code, f.identifier.rsplit(".", 1)[-1], f.column) for f in schema}
        assert {
            ("column_dropped", SENTINEL_TABLE, "referrer"),
            ("column_retyped", SENTINEL_TABLE, "visits"),
            ("column_retyped", SENTINEL_ENUM_TABLE, "tier"),
        } <= found, found
        assert [(f.code, f.identifier.rsplit(".", 1)[-1]) for f in volume] == [
            ("row_count_changed", SENTINEL_CHILD_TABLE)
        ]

    def test_drift_against_a_baseline_pinned_in_the_mode_carries_no_value(
        self, warehouse: Path
    ) -> None:
        """``maintain snapshot`` over a cache a full profile filled, then the
        schema and volume axes (#2047): the baseline the store holds, every
        result and the drift report carry no sentinel, and the drift is found."""

        self._rebuild(warehouse, drifted=False)
        store = RecordingStore()
        full = self.make_engine(warehouse, store, ResultMode.FULL.value)
        full.map(full=True)
        full.close()
        assert find_sentinels(store.saved_caches[-1]), "the cache holds no value"

        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        pinned = engine.snapshot()
        engine.close()
        assert pinned.baseline_values == "none"
        assert pinned.warehouse_from == "cache"
        self._rebuild(warehouse, drifted=True)
        schema = engine.schema_drift()
        volume = engine.volume_drift()
        engine.close()

        self._assert_drift_found(schema.findings, volume.findings)
        for result in (pinned, schema, volume):
            assert result.result_mode is ResultMode.VALUES_FREE
        assert schema.baseline_values == volume.baseline_values == "none"
        self.assert_no_sentinel(pinned, schema, volume)
        assert store.saved_baselines and store.saved_reports
        self.assert_no_sentinel(*store.saved_baselines, *store.saved_reports)
        assert {
            command: _unknown_paths(command, to_envelope(result).data)
            for command, result in (
                ("snapshot", pinned),
                ("schema_drift", schema),
                ("volume_drift", volume),
            )
        } == {"snapshot": [], "schema_drift": [], "volume_drift": []}

    def test_a_baseline_that_holds_values_is_never_read_silently(
        self, warehouse: Path
    ) -> None:
        """A baseline pinned outside the mode (#2047) is read in it with its
        values left out, and the result says the stored one holds some."""

        self._rebuild(warehouse, drifted=False)
        store = RecordingStore()
        full = self.make_engine(warehouse, store, ResultMode.FULL.value)
        full.map(full=True)
        full.snapshot()
        full.close()
        assert find_sentinels(store.saved_baselines[-1]), "the baseline holds no value"

        self._rebuild(warehouse, drifted=True)
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        schema = engine.schema_drift()
        volume = engine.volume_drift()
        carried = engine.snapshot(project_only=True)
        engine.close()

        self._assert_drift_found(schema.findings, volume.findings)
        for result in (schema, volume):
            assert result.baseline_values == "withheld"
            assert any("holds column values" in w for w in result.warnings)
        self.assert_no_sentinel(schema, volume, carried, *store.saved_reports)
        # Carried forward in the mode, the stored baseline holds none either.
        self.assert_no_sentinel(store.saved_baselines[-1])

    def test_advancing_one_relation_in_the_mode_stores_no_value(
        self, warehouse: Path
    ) -> None:
        """``maintain snapshot --relation`` over a baseline that holds values (#2049):
        the relation advances, the rest is carried forward, and neither the result
        nor the baseline and drift report stored carry a sentinel."""

        self._rebuild(warehouse, drifted=False)
        store = RecordingStore()
        full = self.make_engine(warehouse, store, ResultMode.FULL.value)
        full.map(full=True)
        full.snapshot()
        full.close()
        self._rebuild(warehouse, drifted=True)
        engine = self.make_engine(warehouse, store, ResultMode.VALUES_FREE.value)
        engine.schema_drift()
        engine.volume_drift()
        partial = engine.snapshot(relations=[SENTINEL_CHILD_TABLE])
        volume = engine.volume_drift()
        engine.close()

        assert partial.advance is not None
        assert partial.advance.accepted_findings
        assert partial.advance.carried_forward
        assert not volume.findings
        self.assert_no_sentinel(
            partial, store.saved_baselines[-1], store.saved_reports[-1]
        )
        assert _unknown_paths("snapshot", to_envelope(partial).data) == []

    def test_coverage_names_tests_and_never_their_arguments(self) -> None:
        """``maintain coverage`` over a manifest carrying the sentinels (#1280).

        Read from a manifest rather than the engine, since the command parses a
        dbt project and this suite runs without dbt. The sentinels sit wherever
        a manifest holds a value: an ``accepted_values`` test's node name and
        arguments, descriptions, ``meta``, and the SQL of a singular test.
        """

        from .maintain.coverage import inventory
        from .maintain.results import CoverageResult

        value = SENTINELS[0]
        model = "model.shop.orders"
        manifest = {
            "metadata": {"project_name": "shop"},
            "nodes": {
                model: {
                    "unique_id": model,
                    "resource_type": "model",
                    "name": "orders",
                    "package_name": "shop",
                    "description": f"orders {value}",
                    "config": {"materialized": "table", "meta": {"x": value}},
                    "columns": {
                        "status": {"name": "status", "description": value},
                    },
                    "depends_on": {"nodes": []},
                    "raw_code": f"select '{value}' as status",
                },
                "test.shop.accepted": {
                    "resource_type": "test",
                    "name": f"accepted_values_orders_status__{value}",
                    "package_name": "shop",
                    "attached_node": model,
                    "column_name": "status",
                    "test_metadata": {
                        "name": "accepted_values",
                        "kwargs": {"values": [value]},
                    },
                    "config": {"severity": "ERROR", "enabled": True},
                    "depends_on": {"nodes": [model]},
                },
                "test.shop.assert_status": {
                    "resource_type": "test",
                    "name": "assert_status",
                    "package_name": "shop",
                    # A fixture string, never executed.
                    "raw_code": f"where status = '{value}'",
                    "config": {"severity": "warn", "enabled": True},
                    "depends_on": {"nodes": [model]},
                },
            },
            "sources": {
                "source.shop.shop_raw.orders": {
                    "unique_id": "source.shop.shop_raw.orders",
                    "resource_type": "source",
                    "source_name": "shop_raw",
                    "name": "orders",
                    "package_name": "shop",
                    "relation_name": '"db"."raw"."orders"',
                    "config": {
                        "meta": {
                            "dex": {
                                "raw_log": {
                                    "key": "_dex_key",
                                    "payload": "_dex_payload",
                                    "order": ["_dex_observed_at"],
                                    "observed_at": "_dex_observed_at",
                                    "load": "_dex_run_id",
                                    "loads": {
                                        "relation": "source('shop_raw_ledger', 'runs')",
                                        "id": "run_id",
                                        "match": {"stream": value},
                                        "started_at": "started_at",
                                        "complete": {"event": value},
                                    },
                                    "deletes": "none",
                                    "freshness": {"max_lag": "26h"},
                                }
                            }
                        }
                    },
                    "columns": {
                        "body": {
                            "name": "body",
                            "meta": {"dex": {"payload": True}},
                        }
                    },
                }
            },
            "unit_tests": {
                "unit_test.shop.orders.ut": {
                    "name": "ut_orders",
                    "model": "orders",
                    "package_name": "shop",
                    "given": [{"rows": [{"status": value}]}],
                    "expect": {"rows": [{"status": value}]},
                    "depends_on": {"nodes": [model]},
                }
            },
            "disabled": {},
        }
        # A declaration whose population filter, rule and description carry
        # the sentinel: the declarations section names facts, never values.
        manifest["nodes"][model]["config"]["meta"]["dex"] = {
            "grain": ["status"],
            "population": {
                "rule": f"only {value}",
                "filters": [{"column": "status", "includes": [value]}],
            },
        }
        manifest["nodes"][model]["columns"]["status"]["meta"] = {
            "dex": {"role": "dimension", "null_rule": "never"}
        }
        manifest["nodes"][model]["columns"]["amount"] = {
            "name": "amount",
            "meta": {"dex": {"range": {"min": 0, "max": 100}}},
        }
        manifest["nodes"][model]["columns"]["day"] = {
            "name": "day",
            "meta": {"dex": {"date_format": "YYYY-MM-DD"}},
        }
        manifest["nodes"][model]["columns"]["body"] = {
            "name": "body",
            "meta": {"dex": {"payload": {"depth": 4}}},
        }
        from . import dbt_tests
        from .maintain.coverage_declarations import declarations

        record = {
            "model_id": model,
            "score": 0.5,
            "sql_digest": dbt_tests.model_sql_digest(manifest["nodes"][model]),
            "tests_digest": "stale",
            "downstream_tests": {},
            "recorded_at": "2026-11-15T10:00:00+00:00",
            "complete": False,
            "not_run": 1,
        }
        from .maintain.coverage_singular import singular_reads

        # A singular test that filters on the sentinel: its column is named,
        # its literal never is (#1282).
        manifest["nodes"]["test.shop.assert_status_read"] = {
            "resource_type": "test",
            "name": "assert_status_read",
            "package_name": "shop",
            # A fixture string, never executed.
            "raw_code": (
                f"select * from {{{{ ref('orders') }}}} where status = '{value}'"  # noqa: S608
            ),
            "config": {"severity": "warn", "enabled": True},
            "depends_on": {"nodes": [model]},
        }
        reads, singular_block = singular_reads(manifest, dialect="duckdb", full=True)
        assert reads[model]["status"]["roles"] == {"predicate"}
        found = inventory(
            manifest,
            full=True,
            statuses={
                "test.shop.accepted": "fail",
                "test.shop.assert_status": "before_deadline",
            },
            records={model: record},
            referenced=reads,
        )
        declared = declarations(
            manifest,
            selected={model},
            values_free=True,
            metric_limits=[
                {
                    "metric": "revenue",
                    "source": "dbt",
                    "declared_by": "native_metadata",
                    "reason_code": None,
                },
                {
                    "metric": "margin",
                    "source": "dbt",
                    "declared_by": "companion_file",
                    "reason_code": "invalid_limit",
                },
            ],
        )
        assert {
            "range",
            "date_format",
            "raw_log",
            "load_freshness",
            "payload",
            "metric_limit",
        } <= set(declared["summary"]["facts"]["by_kind"])
        assert declared["summary"]["facts"]["by_resource"] == {
            "model": declared["summary"]["facts"]["by_resource"]["model"],
            "source": 4,
            "metric": 2,
        }
        result = CoverageResult(
            summary=found.summary,
            scope=found.scope,
            sections=found.sections,
            declarations={
                "summary": declared["summary"],
                "facts": declared["facts"],
            },
            last_run={
                "invocation_id": "00000000-0000-0000-0000-000000000000",
                "generated_at": "2026-11-15T10:00:00Z",
                "age_seconds": 60,
                "command": "build",
                "artifact": "dex",
                "cold": False,
            },
            excluded=found.excluded,
            elided={**found.elided, "declared_facts": declared["elided"]},
            manifest={"source": "parsed"},
            singular_tests=singular_block,
            notes=[*found.notes, *declared["notes"]],
            warnings=found.warnings,
            result_mode=ResultMode.VALUES_FREE,
        )
        envelope = to_envelope(result)
        self.assert_no_sentinel(envelope.model_dump(mode="json"))
        assert _unknown_paths("coverage", envelope.data) == []
        assert envelope.data["summary"]["tests"]["by_last_run"]["before_deadline"] == 1
        assert envelope.data["models"][0]["last_run"]["before_deadline"] == 1

    def test_every_field_is_known(self, engine) -> None:
        outputs = {
            "profile": engine.profile(SENTINEL_TABLE, SENTINEL_CHILD_TABLE),
            "map": engine.map(full=True, verify=True),
            "relationships": engine.relationships(verify=True),
            "inventory": engine.inventory(rank=True),
            "diagram": engine.diagram(full=True),
            "query": engine.query(
                "select count(*), count(c.email) from customers c "
                "join orders o on o.customer_id = c.id"
            ),
            "query_batch": engine.query_batch(
                "select count(*) from customers",
                "select email from customers",
                CAST_FAILURE_QUERY,
            ),
        }

        unknown = {
            command: _unknown_paths(command, to_envelope(result).data)
            for command, result in outputs.items()
        }

        assert unknown == {command: [] for command in outputs}, (
            "a result field values-free mode was never reviewed for; decide whether "
            "it can carry a value and add it to KNOWN_FIELDS"
        )
