"""The BigQuery adapter: the first billed cloud connector.

Reads are gated twice: every statement passes the SELECT-only guard with the
BigQuery dialect, and every billed statement is dry-run first (free) so the
injected :class:`~exmergo_dex_core.guards.cost_guard.CostGate` can refuse it
before a byte is billed. Execution then runs with a server-side
``maximum_bytes_billed`` cap, so even a wrong estimate cannot overrun the
budget. Metadata (datasets, tables, schemas, row and byte counts) comes from
free API calls, never ``INFORMATION_SCHEMA`` (which bills a 10 MB minimum per
query), so inventory and ``connect test`` stay free.

BigQuery has no read-only connection mode; on top of the SQL guard the adapter
simply calls no mutating client API, and the docs recommend read-only roles
(``roles/bigquery.dataViewer`` + ``roles/bigquery.jobUser``).
"""

from __future__ import annotations

import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from math import ceil
from typing import Any

from ..config import BigQueryTarget
from ..envelope import EstimateQuality, Paradigm
from ..errors import (
    ConnectorError,
    PrerequisiteError,
    ShapeRefusedError,
    StatementStage,
    WarehouseQueryError,
)
from ..guards.cost_guard import CostGate, OverCeilingError
from ..guards.sql_guard import assert_select_only
from . import json_shape
from .base import (
    VALUE_DOMAIN_MIN_ROWS,
    ColumnAggregate,
    ColumnMeta,
    ObjectMeta,
    QueryResult,
    TableProbe,
    ValueDomainSample,
    affordable_combinations,
    blame,
    dev_target_entries,
    distinct_combination_parts,
    distinct_combination_sql,
    is_blob_type,
    is_integer_type,
    is_json_type,
    is_string_type,
    json_safe,
    key_shape_aggregate_kwargs,
    key_shape_expressions,
    name_list,
    shape_aggregate_kwargs,
    shape_stat_expressions,
    temporal_alignment_expressions,
    temporal_continuity_aggregate_kwargs,
    temporal_continuity_sql,
    temporal_units_for,
    type_contradiction_aggregate_kwargs,
    type_contradiction_expressions,
    warehouse_refusal,
    with_dev_target,
)

PARADIGM = "bytes_scanned"
DIALECT = "bigquery"

# Columns are profiled in batches so one statement against a very wide table
# does not balloon (up to 4 expressions per column).
_COLUMN_BATCH = 50

_BIGINT_TYPE = "INT64"

# BigQuery bills at least this much for any on-demand query that scans data.
# A remaining budget below it can never cover a statement, so we refuse with
# the math instead of letting the server fail the job after the fact.
_MIN_BILLED_BYTES = 10 * 1024 * 1024
_MIB = 1024 * 1024

# BigQuery's own refusal names the exact byte count it needed (issue #320):
# "Query exceeded limit for bytes billed: <cap>. <required> or higher
# required." No dry run predicts this number, since it reflects the server's
# own execution-time rounding of bytes billed (observed per table scanned,
# not per query), which is exactly the gap between a dry-run-based estimate
# and what the job actually needed. Parsed rather than guessed at with a
# margin, so the retry below asks for precisely what BigQuery says it needs,
# whatever the underlying rounding rule turns out to be.
_BYTES_BILLED_REQUIRED_RE = re.compile(r"(\d+) or higher required")
_API_ERROR_PREFIX_RE = re.compile(
    r"^(?:\d{3}\s+)*(?:[A-Z]+\s+https?://\S+:\s*)?",
    re.IGNORECASE,
)

# Field types whose values are nested or non-scalar: no approx-distinct, no
# min/max, and non-null counting via COUNTIF (COUNT DISTINCT is invalid on
# them and plain COUNT is not supported for every one of these types).
_NESTED_FIELD_TYPES = {"RECORD", "STRUCT", "JSON", "GEOGRAPHY", "RANGE", "INTERVAL"}

# The object kinds whose stored row and byte counts BigQuery maintains. See
# BigQueryAdapter._maintains_counts for why this is an allowlist.
_COUNTED_TABLE_TYPES = frozenset({"TABLE"})


@dataclass(frozen=True)
class _EstimateComposition:
    """What a profile estimate is made of: measured dry-run scan versus
    escalation reserve.

    The two halves answer different questions and a caller deciding whether to
    raise a budget needs them apart. The scan half is a dry-run of statements
    that will certainly run; the reserve half is headroom held for probes that
    may never be issued (see :meth:`BigQueryAdapter.profile_estimate`). Quoting
    only the sum is what left a refused nightly run unable to tell a warehouse
    that had grown from a release that had added a reserve (issue #299).
    """

    scan_bytes: float
    scan_queries: int
    reserved_bytes: float
    reserved_queries: int


def _regexp_predicate(qcol: str, pattern: str) -> str:
    # Raw string literal; REGEXP_CONTAINS matches substrings, so the shared
    # patterns' anchors make it a full match.
    return f"REGEXP_CONTAINS({qcol}, r'{pattern}')"


def _trunc_family(data_type: str) -> str:
    # BigQuery has three truncation functions, one per temporal type, unlike
    # every other dialect's single date_trunc: DATE_TRUNC only accepts DATE,
    # and only DATE_TRUNC has no HOUR unit -- which is moot here since
    # temporal_units_for already skips hour for a bare DATE column.
    upper = data_type.upper()
    if "TIMESTAMP" in upper:
        return "TIMESTAMP_TRUNC"
    if "DATETIME" in upper:
        return "DATETIME_TRUNC"
    return "DATE_TRUNC"


def _diff_family(data_type: str) -> str:
    upper = data_type.upper()
    if "TIMESTAMP" in upper:
        return "TIMESTAMP_DIFF"
    if "DATETIME" in upper:
        return "DATETIME_DIFF"
    return "DATE_DIFF"


def _date_trunc_expr(qcol: str, unit: str, data_type: str) -> str:
    # Reversed argument order and a bare unquoted unit keyword: the one
    # dialect that differs from every other adapter's date_trunc(unit, col).
    return f"{_trunc_family(data_type)}({qcol}, {unit.upper()})"


def _date_diff_expr(unit: str, later: str, earlier: str, data_type: str) -> str:
    # TIMESTAMP_DIFF stops at DAY: BigQuery refuses MONTH (and every coarser
    # part) for TIMESTAMP arguments, at job insert, so the whole aggregate
    # statement failed and the table degraded to metadata-only (issue #430).
    # Both operands here are TIMESTAMP_TRUNC(..., MONTH) periods, so their UTC
    # dates are month boundaries and DATE_DIFF at MONTH is exact.
    if unit == "month" and "TIMESTAMP" in data_type.upper():
        return f"DATE_DIFF(DATE({later}), DATE({earlier}), MONTH)"
    return f"{_diff_family(data_type)}({later}, {earlier}, {unit.upper()})"


class BigQueryConnectionError(ConnectorError):
    """Raised when a source scope (or the dev project) cannot be resolved. The
    message always names the fix, never a credential."""


class BigQueryAdapter:
    """Holds one BigQuery client plus the cost gate for one command.

    ``client`` is injectable (class DI) so unit tests drive a fake; the real
    client is built lazily from the credentials that ``connect.py`` discovered
    via Application Default Credentials. Credentials live only inside this
    process and are never surfaced.
    """

    name = "bigquery"
    dialect = DIALECT
    paradigm = Paradigm.BYTES_SCANNED
    # A dry run is what the job will bill, not a model of it, so this is the
    # one connector whose estimate is exact.
    estimate_quality = EstimateQuality.EXACT
    # Exact, except where a predicate's bound is computed by a subquery: a dry
    # run prunes partitions only on constant predicates, and the job prunes on
    # the subquery's result when it runs. An incremental model's watermark is
    # that shape, so `transform build` marks its line an upper bound (#323).
    prunes_dynamic_bounds_at_run_time = True

    def __init__(
        self,
        *,
        project: str,
        cost_gate: CostGate,
        target: BigQueryTarget | None = None,
        credentials: Any | None = None,
        principal_type: str | None = None,
        scope_origin: str | None = None,
        client: Any | None = None,
    ):
        self.project = project
        self.cost_gate = cost_gate
        self.target = target or BigQueryTarget()
        self.principal_type = principal_type or "unknown"
        # What the scope entries in the target came from, so a refusal names the
        # thing the user has to go edit: a per-command flag or the committed
        # allowlist. `narrow_target` has already collapsed the two by the time
        # the adapter sees them, and the fix differs entirely.
        self._scope_origin = scope_origin or "bigquery.datasets in .dex/config.yml"
        # Imported lazily so the base package import does not require the
        # [bigquery] extra; only this adapter pulls it in.
        try:
            from google.api_core import exceptions as api_exceptions
            from google.auth import exceptions as auth_exceptions
            from google.cloud import bigquery
        except ImportError as exc:
            raise RuntimeError(
                "the BigQuery client is not installed; install the connector "
                "extra: exmergo-dex-core[bigquery]"
            ) from exc
        self._bq = bigquery
        self._api_exceptions = api_exceptions
        self._auth_exceptions = auth_exceptions
        self._client = client or bigquery.Client(
            project=project, credentials=credentials
        )
        self._dev_target: tuple[str, ...] | None = None
        self.forget_metadata()
        self._notes: dict[str, list[str]] = {}
        # What the last profile estimate was made of, so the handshake and the
        # over-ceiling refusal can attribute the number they quote. Per command,
        # like `_notes`: one command builds at most one profile estimate.
        self._composition: _EstimateComposition | None = None

    # --- capabilities ---------------------------------------------------------

    def capabilities(self) -> dict[str, object]:
        # Resolving the scopes is also the live probe `connect test` needs: every
        # entry is proven with a metadata GET, so a stale ADC token cannot report
        # a healthy connection, and neither can an allowlist that names nothing.
        datasets = self._dataset_ids()
        cost = self.cost_gate.cost()
        return {
            "connector": self.name,
            "dialect": self.dialect,
            "read_only": True,
            "paradigm": self.paradigm.value,
            "project": self.project,
            "location": self.target.location,
            "principal_type": self.principal_type,
            "dataset_count": len(datasets),
            "required_roles": [
                "roles/bigquery.dataViewer",
                "roles/bigquery.jobUser",
            ],
            "budget": {
                "ceiling": cost.ceiling,
                "session_spent_today": self.cost_gate.session_spent_now(),
            },
        }

    # --- introspection (free API metadata; no queries, no billing) ------------

    def forget_metadata(self) -> None:
        """Drop everything this command has fetched, because the warehouse changed.

        Table facts are cached per command, which holds while the warehouse
        holds still. A build is the one command where it does not: dbt writes
        between the pricing pass and the verification that judges its output,
        so a dataset that did not exist, or a table's row count, is stale by
        then. The client, the notes, and the estimate composition survive: they
        describe this command, not the warehouse.
        """

        # get_table results are cached per command so the estimate pass and the
        # confirmed profiling pass do not re-fetch (each fetch is a free API
        # call, but table facts also back the notes and sampling decisions).
        self._tables: dict[str, Any] = {}
        # Row counts learned from a profiling aggregate, which is the only place
        # a count exists for an object kind BigQuery keeps no metadata count for.
        # Per command, like `_tables`, and it supersedes the metadata rather than
        # merging with it: the aggregate counted, the metadata guessed or lied.
        self._exact_rows: dict[str, int] = {}
        self._resolved_datasets: list[str] | None = None

    def read_dev_target(self, scope: str | Sequence[str] | None) -> None:
        """Also read ``dev_dataset``, the dataset this command's build writes into,
        or stop reading it with ``None``. A bare name qualifies against
        ``self.project``, as allowlist entries do.

        Kept apart from ``target.datasets`` because it is not a source the user
        committed: it is dex reading its own output for one command, and it may
        not exist yet (see :func:`~exmergo_dex_core.adapters.base.with_dev_target`).
        A change forgets what was fetched, since the scope that produced it has
        changed.
        """

        token = dev_target_entries(
            scope, lambda entry: entry if "." in entry else f"{self.project}.{entry}"
        )
        if token != self._dev_target:
            self._dev_target = token
            self.forget_metadata()

    def list_objects(self, *, include_views: bool = True) -> list[ObjectMeta]:
        objects: list[ObjectMeta] = []
        for qualified in self._dataset_ids():
            for item in self._client.list_tables(qualified):
                object_type = self._object_type(item.table_type)
                if object_type == "view" and not include_views:
                    continue
                table = self._get_table(f"{qualified}.{item.table_id}")
                objects.append(self._object_meta(table, object_type))
        objects.sort(key=lambda o: o.identifier)
        return objects

    def list_identifiers(self) -> list[str]:
        """The identifiers in scope, from the table listing alone (#2136).

        Resolving a name needs only names, and ``tables.list`` returns them;
        :meth:`list_objects` also calls ``tables.get`` once per table for the
        metadata, one after another, so a command naming one table of a few
        hundred waited on all of them. The project and dataset come from the
        listing when it carries them, as ``tables.get`` would report them, so
        the identifiers match :meth:`list_objects`. Kept off the ``Adapter``
        protocol: ``_resolve_identifiers`` falls back to :meth:`list_objects`
        for an adapter without it.
        """

        identifiers: list[str] = []
        for qualified in self._dataset_ids():
            project, _, dataset = qualified.partition(".")
            identifiers.extend(
                f"{getattr(item, 'project', project)}."
                f"{getattr(item, 'dataset_id', dataset)}.{item.table_id}"
                for item in self._client.list_tables(qualified)
            )
        return sorted(identifiers)

    def table_metadata(self, identifier: str) -> tuple[ObjectMeta, list[ColumnMeta]]:
        table = self._get_table(identifier)
        object_type = self._object_type(getattr(table, "table_type", "TABLE"))
        columns = [
            ColumnMeta(
                name=field.name,
                data_type=self._render_type(field),
                nullable=(field.mode or "NULLABLE") != "REQUIRED",
                ordinal=index,
            )
            for index, field in enumerate(table.schema)
        ]
        return self._object_meta(table, object_type), columns

    def column_schema(self, identifier: str) -> list[dict]:
        """One table's column tree as dbt-bigquery reads it: name, type, mode and
        nested fields, nothing else (#1154).

        ``table_metadata`` renders a RECORD as a bare ``STRUCT``, which is right
        for profiling but not for a dbt macro: dbt-bigquery builds its columns
        from the whole ``SchemaField`` tree, so ``data_type`` reads
        ``STRUCT<...>`` and a cast built from it is valid SQL. Planning hands this
        tree to dbt's own ``BigQueryColumn`` so a macro sees what it would see on
        a real build. Free metadata (the same cached ``get_table``); descriptions
        and policy tags are left out, since a macro never needs them.
        """

        def spec(field: Any) -> dict:
            """One field and its sub-fields, keeping only what dbt reads."""

            return {
                "name": field.name,
                "type": field.field_type,
                "mode": field.mode or "NULLABLE",
                "fields": [spec(sub) for sub in (field.fields or ())],
            }

        return [spec(field) for field in self._get_table(identifier).schema]

    def _object_meta(self, table: Any, object_type: str) -> ObjectMeta:
        identifier = f"{table.project}.{table.dataset_id}.{table.table_id}"
        # An exact count from a profiling scan supersedes the metadata for the
        # rest of the command, and for the object kinds below it is the only
        # count there will ever be, so it is consulted before the metadata is.
        exact = self._exact_rows.get(identifier)
        if exact is not None:
            num_rows: int | None = exact
        elif self._maintains_counts(getattr(table, "table_type", None)):
            num_rows = getattr(table, "num_rows", None)
        else:
            num_rows = None
        num_bytes = (
            getattr(table, "num_bytes", None)
            if self._maintains_counts(getattr(table, "table_type", None))
            else None
        )
        return ObjectMeta(
            identifier=identifier,
            object_type=object_type,
            schema=table.dataset_id,
            name=table.table_id,
            row_count=int(num_rows) if num_rows is not None else None,
            byte_size=int(num_bytes) if num_bytes is not None else None,
            column_count=len(table.schema or []),
        )

    @staticmethod
    def _object_type(table_type: str | None) -> str:
        return "view" if (table_type or "").upper().endswith("VIEW") else "table"

    @staticmethod
    def _maintains_counts(table_type: str | None) -> bool:
        """Whether BigQuery keeps a stored row and byte count for this kind of object.

        An allowlist rather than a list of exceptions, because the exceptions are
        the growing side. A base table has counts; a view, a materialized view, an
        external table over object storage, a snapshot, and whatever the API names
        next do not, and for all of them ``num_rows`` comes back ``0`` rather than
        absent. Storing that zero would be a claim the table is empty, which reads
        the same as a table that genuinely is, so the whole class is classified as
        unknown instead and the count arrives from the (already billed) profiling
        aggregate. Testing for the kinds that do have counts means a kind nobody
        anticipated is treated as unknown, which is the direction that cannot
        fabricate a number.

        An absent ``table_type`` is a base table: the client leaves the attribute
        unset until the server fills it in, so it means "not told yet" rather than
        a kind of its own.
        """

        return (table_type or "TABLE").upper() in _COUNTED_TABLE_TYPES

    @staticmethod
    def _render_type(field: Any) -> str:
        base = "STRUCT" if field.field_type == "RECORD" else field.field_type
        if (field.mode or "").upper() == "REPEATED":
            return f"ARRAY<{base}>"
        return str(base)

    def _dataset_ids(self) -> list[str]:
        """The datasets in scope, fully qualified as ``project.dataset``, resolved
        and proven to exist.

        Allowlist entries may name another project (``project.dataset``), which
        is how public datasets (``bigquery-public-data.samples``) are explored:
        reads go there, jobs still run in and bill to ``self.project``. Bare
        entries qualify against ``self.project``; no allowlist means every
        dataset of the configured project.

        Resolution is free (metadata GET, no query) and cached for the command.
        It runs before anything is estimated, because a scope that resolves to
        nothing and silently falls back to the whole allowlist is a cost-safety
        bug: the estimate the user confirms would cover tables they never named.
        """

        if self._resolved_datasets is None:
            self._resolved_datasets = self._resolve_datasets()
        return self._resolved_datasets

    def in_scope(self, namespace: str) -> bool:
        """Whether a dotted namespace lies inside this BigQuery scope (#984)."""
        qualified = namespace.strip().lower()
        if "." not in qualified:
            qualified = f"{self.project.lower()}.{qualified}"
        if not self.target.datasets:
            # A domain-scoped project's name holds a dot.
            return qualified.startswith(f"{self.project.lower()}.")
        return qualified in {d.lower() for d in self._dataset_ids()}

    def listing_covered(self, namespace: str) -> bool:
        """Whether the dataset list this command read covered ``namespace``.

        The enumerate set ``list_objects`` iterated, in warehouse spelling —
        ``in_scope``'s question narrowed to what was actually read: a dataset
        the caller cannot see is absent from ``list_datasets`` while an
        unscoped ``in_scope`` still answers for it, and coverage is the claim
        a drop verdict needs (#1661).
        """

        qualified = namespace.strip()
        if "." not in qualified:
            qualified = f"{self.project}.{qualified}"
        return qualified in set(self._dataset_ids())

    def _resolve_datasets(self) -> list[str]:
        if not self.target.datasets:
            datasets = self._request(
                lambda: list(self._client.list_datasets(self.project))
            )
            scopes = sorted(f"{self.project}.{item.dataset_id}" for item in datasets)
        else:
            with blame(self._scope_origin, BigQueryConnectionError):
                scopes = sorted(
                    {self._resolve_dataset(entry) for entry in self.target.datasets}
                )

        # The same proof `_resolve_dataset` uses, with NotFound meaning "dbt has
        # not created it yet" rather than a refusal. A dev dataset in another
        # project is the case the empty-allowlist listing above cannot cover.
        def exists(qualified: str) -> bool:
            try:
                self._request(lambda: self._client.get_dataset(qualified))
            except self._api_exceptions.NotFound:
                return False
            return True

        return with_dev_target(scopes, self._dev_target, exists)

    def _resolve_dataset(self, entry: str) -> str:
        """One scope entry, qualified and proven to exist.

        The GET is the proof, rather than listing the project and testing
        membership: a principal may legitimately be granted one dataset without
        the project-wide ``bigquery.datasets.list``, and public projects are far
        too large to enumerate for a containment check. The listing is only used
        to name the near misses once something has already failed.
        """

        token = entry.strip()
        if not token:
            raise BigQueryConnectionError("empty scope entry")
        if token.count(".") > 1:
            raise BigQueryConnectionError(
                f"scope '{entry}' has too many parts; a source scope is "
                "<dataset> or <project>.<dataset>, never a table"
            )
        qualified = token if "." in token else f"{self.project}.{token}"
        project, _, dataset = qualified.partition(".")
        try:
            self._request(lambda: self._client.get_dataset(qualified))
        except self._api_exceptions.NotFound as exc:
            raise BigQueryConnectionError(
                f"scope '{entry}' does not exist: project {project} has no "
                f"dataset {dataset}; {self._visible_hint(project)}"
            ) from exc
        except self._api_exceptions.Forbidden as exc:
            raise BigQueryConnectionError(
                f"scope '{entry}' is not readable by this principal; grant "
                "roles/bigquery.dataViewer on it, or point bigquery.datasets at "
                "a dataset the principal can read"
            ) from exc
        return qualified

    def _visible_hint(self, project: str) -> str:
        """The datasets that do exist, for a refusal message. Best effort: a
        principal that may GET a dataset without listing the project still gets
        the refusal, just without the near misses."""

        try:
            visible = sorted(
                item.dataset_id for item in self._client.list_datasets(project)
            )
        except Exception:  # a hint is never worth failing the refusal for
            return "and its datasets cannot be listed by this principal"
        return f"datasets there: {name_list(visible)}"

    def missing_dev_namespaces(self, dataset: str) -> list[str]:
        """Which parts of a dbt dev target do not exist yet. Free: metadata GET,
        no query, so this costs nothing on a bytes-billed connector.

        Unlike Snowflake and Databricks, dbt-bigquery *does* create its dev
        dataset (its ``create_schema`` issues ``CREATE SCHEMA IF NOT EXISTS``),
        so an absent dataset is normal on a first build and is reported for the
        caller to warn about, not to refuse. What dbt cannot create is the
        project, so an unreachable one is raised here.
        """

        qualified = dataset if "." in dataset else f"{self.project}.{dataset}"
        project = qualified.partition(".")[0]
        try:
            self._client.get_dataset(qualified)
        except self._api_exceptions.NotFound:
            # Distinguish "no such dataset" (dbt will create it) from "no such
            # project" (dbt cannot), because BigQuery answers both with NotFound.
            # list_datasets returns a lazy iterator, so it has to be drained for
            # the request to actually go out; without that, an unreachable project
            # reads as a reachable one.
            try:
                list(self._client.list_datasets(project, max_results=1))
            except Exception as exc:  # any failure to reach the project is fatal
                raise BigQueryConnectionError(
                    f"the dev project {project} is not reachable by this "
                    f"principal ({type(exc).__name__}); dbt creates datasets but "
                    "never projects, so point bigquery.dev_dataset at a dataset "
                    "in a project the principal can write"
                ) from exc
            return [f'dev_dataset "{qualified}"']
        return []

    def list_namespace_objects(self, dataset: str) -> list[str]:
        """Table and view names already in one dataset. Free: the tables.list
        metadata API, never INFORMATION_SCHEMA (which bills a 10 MB minimum).
        An absent dataset reads as empty: nothing is there to collide with."""

        qualified = dataset if "." in dataset else f"{self.project}.{dataset}"
        try:
            return sorted(item.table_id for item in self._client.list_tables(qualified))
        except self._api_exceptions.NotFound:
            return []

    def _get_table(self, identifier: str) -> Any:
        cached = self._tables.get(identifier)
        if cached is not None:
            return cached
        table = self._client.get_table(identifier)
        self._tables[identifier] = table
        if getattr(table, "require_partition_filter", False):
            self._note(
                identifier,
                "requires a partition filter; profiled from metadata only "
                "(aggregate scans would be refused by BigQuery)",
            )
        return table

    def partitioning(self, identifier: str) -> dict[str, Any]:
        """How one table is partitioned and clustered, from ``tables.get``:
        free metadata, never a row (#1723).

        ``status`` is ``read``, or ``missing`` where BigQuery has no such table.
        ``partition_kind`` is ``column`` (time or integer-range partitioning on
        ``partitioned_on``), ``ingestion_time`` (``_PARTITIONTIME``) or ``None``;
        ``clustered_on`` lists the clustering columns in order. Any other
        failure is the caller's to read as an unreadable catalog.
        """

        try:
            table = self._get_table(identifier)
        except self._api_exceptions.NotFound:
            return {"status": "missing"}
        time_partitioning = getattr(table, "time_partitioning", None)
        range_partitioning = getattr(table, "range_partitioning", None)
        kind: str | None = None
        on: str | None = None
        if time_partitioning is not None:
            field = getattr(time_partitioning, "field", None)
            kind, on = ("column", field) if field else ("ingestion_time", None)
        elif range_partitioning is not None:
            kind, on = "column", getattr(range_partitioning, "field", None)
        clustering = getattr(table, "clustering_fields", None) or ()
        return {
            "status": "read",
            "partition_kind": kind,
            "partitioned_on": on,
            "clustered_on": tuple(str(c) for c in clustering),
        }

    def last_modified(self, identifier: str) -> datetime | None:
        """When the table's data last changed, from ``tables.get``'s
        ``modified``: free metadata, never a row (#1729). ``LookupError`` where
        BigQuery has no such table; ``None`` where it keeps no time for its
        data: a logical view's ``modified`` is the view's own definition, and an
        external table's data lives outside BigQuery, so neither moves when rows
        land."""

        try:
            table = self._get_table(identifier)
        except self._api_exceptions.NotFound:
            raise LookupError(identifier) from None
        if str(getattr(table, "table_type", "TABLE") or "TABLE").upper() != "TABLE":
            return None
        modified = getattr(table, "modified", None)
        if not isinstance(modified, datetime):
            return None
        return modified if modified.tzinfo else modified.replace(tzinfo=UTC)

    def _note(self, identifier: str, note: str) -> None:
        notes = self._notes.setdefault(identifier, [])
        if note not in notes:
            notes.append(note)

    def table_notes(self, identifier: str) -> list[str]:
        """Data-quality notes the profiling run accumulated for one object
        (partition-filter degradation, block sampling). Merged into the
        dataset's ``data_quality`` by the profile engine."""

        return list(self._notes.get(identifier, []))

    # --- profiling (billed; every statement dry-run and gated) ----------------

    def column_aggregates(
        self,
        identifier: str,
        columns: list[ColumnMeta],
        *,
        safe_min_max: set[str] | None = None,
        shape_stats: set[str] | None = None,
        type_stats: set[str] | None = None,
        key_shape_stats: set[str] | None = None,
        temporal_stats: set[str] | None = None,
    ) -> list[ColumnAggregate]:
        if self._unqueryable(identifier):
            return [self._empty_aggregate(col) for col in columns]
        safe = safe_min_max or set()
        shape = shape_stats or set()
        type_req = type_stats or set()
        key_shape_req = key_shape_stats or set()
        temporal_req = temporal_stats or set()
        sample_percent = self._sample_percent(identifier)
        results: list[ColumnAggregate] = []
        for start in range(0, len(columns), _COLUMN_BATCH):
            batch = columns[start : start + _COLUMN_BATCH]
            sql, plan = self._build_aggregate_sql(
                identifier,
                batch,
                safe,
                shape,
                type_req,
                key_shape_req,
                temporal_req,
                sample_percent=sample_percent,
            )
            try:
                _job, iterator = self._execute(sql)
                rows = list(iterator)
            except (self._api_exceptions.BadRequest, WarehouseQueryError) as exc:
                # An unqueryable shape discovered only at query time (for
                # example an external table whose source is unreadable):
                # degrade to metadata-only rather than failing the profile.
                # The note names BigQuery's structured reason and never its
                # message: notes are cached and copied into `explore map`, and
                # a server message can quote the value it failed on (#591).
                refused = self._refused_before_running(exc)
                if refused is None:
                    raise
                reason = _bad_request_reason(refused)
                self._note(
                    identifier,
                    "aggregate profiling failed and was skipped (BigQuery "
                    f"refused the batch: {reason})"
                    if reason
                    else "aggregate profiling failed and was skipped (BigQuery "
                    "refused the batch)",
                )
                results.extend(self._empty_aggregate(col) for col in batch)
                continue
            if sample_percent is None:
                # The batch just counted the table exactly, and for a view or an
                # external table that is the only count anyone will ever have:
                # BigQuery maintains none, and a COUNT(*) issued to find one
                # would bill a second time for a number already in hand. Capture
                # it so the metadata re-read after this scan can hand it to the
                # uniqueness proof, the composite-key probe, and the grain
                # verdict, all of which decline to run without a row count. Not
                # under sampling, where the count describes the sample.
                self._exact_rows[identifier] = int(rows[0]["n_total"])
            results.extend(
                self._read_aggregates(rows[0], plan, sampled=sample_percent is not None)
            )
        return results

    def json_shape_statement(
        self,
        identifier: str,
        column: ColumnMeta,
        *,
        depth: int,
        map_parents: Sequence[str],
        key_cap: int,
        limit: int,
    ) -> json_shape.JsonShapeStatement:
        """One read of a JSON column for ``explore shape``: the whole column, or
        the block sample ``max_full_profile_bytes`` asks of a profile."""

        if self._unqueryable(identifier):
            raise ShapeRefusedError(
                f"'{identifier}' requires a partition filter, and the shape of a "
                "column is read across every partition, so BigQuery would refuse the "
                "read. Point the command at a view that filters the partitions",
                reason_code="partition_filter_required",
            )
        percent = self._sampled_percent(identifier)
        source = self._quote(identifier)
        if percent is not None:
            source += f" TABLESAMPLE SYSTEM ({percent} PERCENT)"
        return json_shape.JsonShapeStatement(
            json_shape.bigquery_statement(
                source,
                _quote_ident(column.name),
                native=is_json_type(column.data_type),
                depth=depth,
                map_parents=map_parents,
                key_cap=key_cap,
                limit=limit,
            ),
            percent,
        )

    def _unqueryable(self, identifier: str) -> bool:
        table = self._get_table(identifier)
        return bool(getattr(table, "require_partition_filter", False))

    def _sample_percent(self, identifier: str) -> float | None:
        percent = self._sampled_percent(identifier)
        if percent is None:
            return None
        self._note(
            identifier,
            f"profiled from a ~{percent}% block sample (table exceeds "
            "bigquery.max_full_profile_bytes); counts and extremes are "
            "approximate and uniqueness is not judged",
        )
        return percent

    def _sampled_percent(self, identifier: str) -> float | None:
        """The block-sample percentage a profile of ``identifier`` would read,
        or ``None`` for a full scan. Pure: :meth:`_sample_percent` is the one
        that notes the sampling, because only a scan that samples should say so."""

        threshold = self.target.max_full_profile_bytes
        if threshold is None:
            return None
        table = self._get_table(identifier)
        num_bytes = getattr(table, "num_bytes", None)
        if not num_bytes or num_bytes <= threshold:
            return None
        return max(round(100.0 * threshold / num_bytes, 2), 0.01)

    @staticmethod
    def _empty_aggregate(col: ColumnMeta) -> ColumnAggregate:
        return ColumnAggregate(
            name=col.name,
            null_fraction=None,
            distinct_count=None,
            is_unique=None,
            min_value=None,
            max_value=None,
        )

    def _build_aggregate_sql(
        self,
        identifier: str,
        columns: list[ColumnMeta],
        safe: set[str],
        shape: set[str],
        type_req: set[str],
        key_shape_req: set[str],
        temporal_req: set[str],
        *,
        sample_percent: float | None = None,
        extra_parts: list[str] | None = None,
    ) -> tuple[
        str, list[tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool, bool]]
    ]:
        # One aggregate statement per batch: COUNT(*) once, then per column a
        # non-null count, an approximate distinct, min/max only where allowed,
        # and value-shape/type-contradiction/key-shape/temporal-continuity
        # fractions only where requested. Pure (no client), so the SELECT-only
        # property is testable without a connection. Repeated (ARRAY) columns
        # get no aggregates at all: they cannot be NULL in BigQuery and
        # COUNT/DISTINCT are invalid on them; other nested types get a
        # COUNTIF non-null count only.
        source = self._quote(identifier)
        if sample_percent is not None:
            source += f" TABLESAMPLE SYSTEM ({sample_percent} PERCENT)"
        select_parts = ["COUNT(*) AS n_total"]
        plan: list[
            tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool, bool]
        ] = []
        for i, col in enumerate(columns):
            qcol = _quote_ident(col.name)
            repeated = col.data_type.upper().startswith("ARRAY")
            nested = repeated or self._is_nested(col.data_type)
            if repeated:
                plan.append((i, col, False, False, False, False, False, False, False))
                continue
            if nested:
                select_parts.append(f"COUNTIF({qcol} IS NOT NULL) AS nn_{i}")
                plan.append((i, col, True, False, False, False, False, False, False))
                continue
            select_parts.append(f"COUNT({qcol}) AS nn_{i}")
            select_parts.append(f"APPROX_COUNT_DISTINCT({qcol}) AS nd_{i}")
            wants_min_max = col.name in safe
            if wants_min_max:
                select_parts.append(f"MIN({qcol}) AS mn_{i}")
                select_parts.append(f"MAX({qcol}) AS mx_{i}")
            wants_shape = col.name in shape
            if wants_shape:
                select_parts.extend(shape_stat_expressions(qcol, i, _regexp_predicate))
            wants_type = col.name in type_req
            if wants_type:
                select_parts.extend(
                    type_contradiction_expressions(
                        qcol,
                        i,
                        is_string=is_string_type(col.data_type),
                        is_integer=is_integer_type(col.data_type),
                        regexp_predicate=_regexp_predicate,
                        bigint_type=_BIGINT_TYPE,
                    )
                )
            wants_key_shape = col.name in key_shape_req
            if wants_key_shape:
                select_parts.extend(key_shape_expressions(qcol, i, _regexp_predicate))
            wants_temporal = col.name in temporal_req
            if wants_temporal:
                dtype = col.data_type

                def date_trunc(q: str, u: str, dtype: str = dtype) -> str:
                    return _date_trunc_expr(q, u, dtype)

                def date_diff(
                    u: str, later: str, earlier: str, dtype: str = dtype
                ) -> str:
                    return _date_diff_expr(u, later, earlier, dtype)

                select_parts.extend(temporal_alignment_expressions(qcol, i, date_trunc))
                for unit in temporal_units_for(dtype):
                    select_parts.extend(
                        temporal_continuity_sql(
                            qcol, i, unit, source, date_trunc, date_diff
                        )
                    )
            plan.append(
                (
                    i,
                    col,
                    True,
                    True,
                    wants_min_max,
                    wants_shape,
                    wants_type,
                    wants_key_shape,
                    wants_temporal,
                )
            )
        # Further aggregates over the same scan, for a caller folding its own
        # probes into this statement (`table_probe`); aliased by that caller.
        select_parts.extend(extra_parts or [])
        # Interpolated parts are quoted identifiers and fixed aggregate
        # keywords, never values; the result is guarded as a read-only SELECT.
        sql = f"SELECT {', '.join(select_parts)} FROM {source}"  # noqa: S608
        return assert_select_only(sql, dialect=self.dialect), plan

    @staticmethod
    def _is_nested(data_type: str) -> bool:
        upper = data_type.upper()
        return upper.startswith("ARRAY") or any(
            upper.startswith(t) for t in _NESTED_FIELD_TYPES
        )

    def _read_aggregates(
        self,
        row: Any,
        plan: list[tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool, bool]],
        *,
        sampled: bool,
    ) -> list[ColumnAggregate]:
        n_total = int(row["n_total"])
        aggregates: list[ColumnAggregate] = []
        for (
            i,
            col,
            has_count,
            wants_distinct,
            wants_min_max,
            wants_shape,
            wants_type,
            wants_key_shape,
            wants_temporal,
        ) in plan:
            nn = row[f"nn_{i}"] if has_count else None
            has_counts = nn is not None
            null_fraction = (
                (1 - int(nn) / n_total) if has_counts and n_total > 0 else None
            )
            distinct = int(row[f"nd_{i}"]) if wants_distinct and n_total > 0 else None
            # Under block sampling, counts describe the sample, so a uniqueness
            # verdict would be unfounded either way.
            is_unique = (
                (distinct == int(nn) == n_total and n_total > 0)
                if distinct is not None and has_counts and not sampled
                else None
            )
            aggregates.append(
                ColumnAggregate(
                    name=col.name,
                    null_fraction=null_fraction,
                    distinct_count=distinct,
                    is_unique=is_unique,
                    min_value=row[f"mn_{i}"] if wants_min_max else None,
                    max_value=row[f"mx_{i}"] if wants_min_max else None,
                    **shape_aggregate_kwargs(row, i, wants_shape),
                    **type_contradiction_aggregate_kwargs(row, i, wants_type),
                    **key_shape_aggregate_kwargs(row, i, wants_key_shape),
                    **temporal_continuity_aggregate_kwargs(row, i, wants_temporal),
                )
            )
        return aggregates

    def exact_distinct_counts(
        self, identifier: str, columns: list[str]
    ) -> dict[str, int]:
        """Exact count(distinct) for near-unique columns, spent only within the
        already-confirmed budget: when the remaining budget cannot cover the
        extra scan, return nothing and let uniqueness verdicts stay
        approximate. A metered adapter never self-escalates past its ceiling.

        Columns BigQuery cannot count distinctly (nested and complex types:
        record/struct, json, geography, range, interval, array) are skipped:
        maintain verify and maintain drift send key columns here directly,
        and one BigQuery cannot group would fail the whole statement.

        Charged at the floored bytes, not the raw dry-run number: this is one
        billed query like any other, so it bills (and must be budgeted
        against) at least the per-query minimum (issue #107).
        """

        if self._unqueryable(identifier) or not columns:
            return {}
        _meta, table_columns = self.table_metadata(identifier)
        types = {col.name: col.data_type for col in table_columns}
        countable = [
            name
            for name in columns
            if name not in types or not self._is_nested(types[name])
        ]
        if not countable:
            return {}
        select_parts = [
            f"COUNT(DISTINCT {_quote_ident(name)}) AS d_{i}"
            for i, name in enumerate(countable)
        ]
        sql = assert_select_only(
            f"SELECT {', '.join(select_parts)} FROM {self._quote(identifier)}",  # noqa: S608
            dialect=self.dialect,
        )
        floored = max(self._typed_dry_run(sql), float(_MIN_BILLED_BYTES))
        if not self.cost_gate.try_charge(floored):
            self._note(
                identifier,
                "distinct-count escalation skipped: the remaining budget could "
                "not cover the extra scan; uniqueness verdicts stay approximate",
            )
            return {}
        _job, iterator = self._run(sql, floored)
        rows = list(iterator)
        return {name: int(rows[0][f"d_{i}"]) for i, name in enumerate(countable)}

    def distinct_combination_counts(
        self, identifier: str, combinations: list[list[str]]
    ) -> dict[tuple[str, ...], int]:
        """Exact distinct count per column combination, spent only within the
        already-confirmed budget. Every combination widens the same statement,
        so when the budget cannot cover it the probe narrows to the pairs it can
        afford (they arrive best-ranked first) and says so, rather than giving
        up the grain wholesale. A metered adapter never self-escalates past its
        ceiling.

        Combinations containing columns BigQuery cannot group or distinct
        (nested and complex types: record/struct, json, geography, range,
        interval, array) are skipped before pricing.

        Charged at the floored bytes, not the raw dry-run number: this is one
        billed query like any other, so it bills (and must be budgeted
        against) at least the per-query minimum (issue #107). That floor is
        also what bounds the search below: a prefix already priced at the
        minimum and still refused cannot be rescued by dropping another pair,
        so only a probe that would genuinely cost less gets re-priced."""

        if self._unqueryable(identifier) or not combinations:
            return {}
        _meta, table_columns = self.table_metadata(identifier)
        types = {col.name: col.data_type for col in table_columns}
        valid_combos = [
            combo
            for combo in combinations
            if not any(
                types.get(name) and self._is_nested(types[name]) for name in combo
            )
        ]
        if not valid_combos:
            return {}
        priced: dict[int, tuple[str, float]] = {}

        def price(prefix: list[list[str]]) -> float:
            statement = assert_select_only(
                distinct_combination_sql(self._quote(identifier), prefix, _quote_ident),
                dialect=self.dialect,
            )
            floored = max(self._typed_dry_run(statement), float(_MIN_BILLED_BYTES))
            priced[len(prefix)] = (statement, floored)
            return floored

        probed, note = affordable_combinations(
            valid_combos,
            price,
            self.cost_gate.try_charge,
            floor=float(_MIN_BILLED_BYTES),
        )
        if note:
            self._note(identifier, note)
        if not probed:
            return {}
        sql, floored = priced[len(probed)]
        _job, iterator = self._run(sql, floored)
        rows = list(iterator)
        return {tuple(combo): int(rows[0][f"d_{i}"]) for i, combo in enumerate(probed)}

    def table_probe_sql(
        self,
        identifier: str,
        *,
        distinct: list[str],
        combinations: list[list[str]],
        null_columns: list[ColumnMeta],
    ) -> str | None:
        """The one statement :meth:`table_probe` runs, for pricing it.

        ``None`` where one statement cannot stand in for the separate probes: a
        table that requires a partition filter (every probe skips it), or a null
        survey over a table large enough to be block-sampled, since the survey
        would read the sample and the distinct counts must read every row.
        """

        if self._unqueryable(identifier):
            return None
        if null_columns and self._sampled_percent(identifier) is not None:
            return None
        _meta, table_columns = self.table_metadata(identifier)
        types = {col.name: col.data_type for col in table_columns}
        filtered_distinct = [
            name
            for name in distinct
            if name not in types or not self._is_nested(types[name])
        ]
        filtered_combos = [
            combo
            for combo in combinations
            if not any(
                types.get(name) and self._is_nested(types[name]) for name in combo
            )
        ]
        if not (filtered_distinct or filtered_combos or null_columns):
            return None
        sql, _plan = self._table_probe_statement(
            identifier, filtered_distinct, filtered_combos, null_columns
        )
        return sql

    def table_probe(
        self,
        identifier: str,
        *,
        distinct: list[str],
        combinations: list[list[str]],
        null_columns: list[ColumnMeta],
    ) -> TableProbe | None:
        """:meth:`exact_distinct_counts`, :meth:`distinct_combination_counts`
        and an unsampled :meth:`column_aggregates` null survey over one table,
        as one billed statement (#275).

        BigQuery bills its minimum per statement and per table a statement
        references, so the separate probes paid it once each on the same
        table, and on the small tables a drift sweep mostly reads that minimum
        is nearly the whole bill. One statement referencing the table pays it
        once and scans no column the separate probes would not have.

        ``None`` hands every probe back to the caller to issue separately, as
        before, which keeps their own degradation: a statement BigQuery will
        not plan, and a remaining budget that cannot cover the combined scan,
        both fall back, where each probe skips, narrows or refuses on its own
        terms and leaves its own note.

        Unlike :meth:`column_aggregates` this records no exact row count: the
        caller re-reads each table's metadata after its probes, and what it
        reads there must be what it read when the probes were separate.
        """

        _meta, table_columns = self.table_metadata(identifier)
        types = {col.name: col.data_type for col in table_columns}
        filtered_distinct = [
            name
            for name in distinct
            if name not in types or not self._is_nested(types[name])
        ]
        filtered_combos = [
            combo
            for combo in combinations
            if not any(
                types.get(name) and self._is_nested(types[name]) for name in combo
            )
        ]
        if (
            self.table_probe_sql(
                identifier,
                distinct=filtered_distinct,
                combinations=filtered_combos,
                null_columns=null_columns,
            )
            is None
        ):
            return None
        sql, plan = self._table_probe_statement(
            identifier, filtered_distinct, filtered_combos, null_columns
        )
        try:
            floored = max(self._dry_run(sql), float(_MIN_BILLED_BYTES))
        # Either class hands back to the separate probes, whose own dry runs
        # then meet the same refusal typed as the plan door (issue #1000).
        except (self._api_exceptions.BadRequest, self._api_exceptions.NotFound):
            return None
        if not self.cost_gate.try_charge(floored):
            return None
        _job, iterator = self._run(sql, floored)
        rows = list(iterator)
        row = rows[0]
        return TableProbe(
            distinct={
                name: int(row[f"kd_{i}"]) for i, name in enumerate(filtered_distinct)
            },
            combinations={
                tuple(combo): int(row[f"cd_{i}"])
                for i, combo in enumerate(filtered_combos)
            },
            aggregates=(
                self._read_aggregates(row, plan, sampled=False)
                if null_columns
                else None
            ),
        )

    def _table_probe_statement(
        self,
        identifier: str,
        distinct: list[str],
        combinations: list[list[str]],
        null_columns: list[ColumnMeta],
    ) -> tuple[
        str, list[tuple[int, ColumnMeta, bool, bool, bool, bool, bool, bool, bool]]
    ]:
        # The exact distincts ride the null survey's own aggregate, so a key
        # column is read once; each combination is a scalar subquery over the
        # one-row result, the shape `distinct_combination_sql` already uses.
        aggregate, plan = self._build_aggregate_sql(
            identifier,
            null_columns,
            set(),
            set(),
            set(),
            set(),
            set(),
            extra_parts=[
                f"COUNT(DISTINCT {_quote_ident(name)}) AS kd_{i}"
                for i, name in enumerate(distinct)
            ],
        )
        parts = [
            "a.*",
            *distinct_combination_parts(
                self._quote(identifier), combinations, _quote_ident, alias="cd"
            ),
        ]
        sql = f"SELECT {', '.join(parts)} FROM ({aggregate}) AS a"  # noqa: S608
        return assert_select_only(sql, dialect=self.dialect), plan

    def value_domain_counts(
        self, identifier: str, columns: list[str], *, limit: int
    ) -> dict[str, ValueDomainSample]:
        """Top ``limit`` values by frequency per column, spent only within
        the already-confirmed budget: when the remaining budget cannot cover
        the extra scan, return nothing and report no value domain. A metered
        adapter never self-escalates past its ceiling.

        Columns BigQuery cannot group or distinct (nested and complex types:
        record/struct, json, geography, range, interval, array) are skipped.

        Charged at the floored bytes, not the raw dry-run number: this is one
        billed query like any other, so it bills (and must be budgeted
        against) at least the per-query minimum (issue #107)."""

        if self._unqueryable(identifier) or not columns:
            return {}
        _meta, table_columns = self.table_metadata(identifier)
        types = {col.name: col.data_type for col in table_columns}
        countable = [
            name
            for name in columns
            if name not in types or not self._is_nested(types[name])
        ]
        if not countable:
            return {}
        table = self._quote(identifier)
        parts = []
        for i, name in enumerate(countable):
            qcol = _quote_ident(name)
            parts.append(
                "(SELECT ARRAY_AGG(STRUCT(v AS v, c AS c) ORDER BY c DESC, v "  # noqa: S608
                f"LIMIT {limit}) FROM (SELECT {qcol} AS v, COUNT(*) AS c "
                f"FROM {table} WHERE {qcol} IS NOT NULL GROUP BY {qcol}) ) AS d_{i}"
            )
            parts.append(
                f"(SELECT COUNT(*) FROM (SELECT DISTINCT {qcol} FROM {table} "  # noqa: S608
                f"WHERE {qcol} IS NOT NULL)) AS n_{i}"
            )
        sql = assert_select_only(f"SELECT {', '.join(parts)}", dialect=self.dialect)
        floored = max(self._typed_dry_run(sql), float(_MIN_BILLED_BYTES))
        if not self.cost_gate.try_charge(floored):
            self._note(
                identifier,
                "value-domain probe skipped: the remaining budget could not "
                "cover the extra scan; no value domain reported",
            )
            return {}
        _job, iterator = self._run(sql, floored)
        rows = list(iterator)
        return {
            name: ValueDomainSample(
                values=[(entry["v"], entry["c"]) for entry in rows[0][f"d_{i}"]],
                total_distinct=int(rows[0][f"n_{i}"]),
            )
            for i, name in enumerate(countable)
        }

    # --- estimation (free dry-runs; feeds the confirm handshake) --------------

    def profile_estimate(
        self, identifiers: list[str], *, include_blobs: set[str] | None = None
    ) -> tuple[float, dict[str, float]]:
        """Dry-run every aggregate batch profiling would issue and sum the
        bytes, per table and in total. Free: metadata GETs and dry-run jobs
        bill nothing. Partition-filter tables contribute zero because they
        will not be queried.

        Each batch is one billed query over one table, so its cost is floored
        to the per-query minimum: on small tables the raw scan is a fraction of
        what BigQuery actually bills, and an unfloored estimate would send the
        agent into a ladder of budget rejections.

        The total also reserves one floor per table for each of the three
        escalation queries a profile may still issue after that batch
        (:meth:`exact_distinct_counts`, :meth:`value_domain_counts`,
        :meth:`distinct_combination_counts`). Whether any of them runs depends
        on the batch's own approximate results, which do not exist yet at
        estimate time, so there is no way to dry-run them here. Holding their
        floor keeps this total a ceiling profiling will not exceed rather than
        a number a run that does escalate blows past, which is the gap this
        estimator used to leave open (issue #107). See
        :meth:`_escalation_reserve` for what narrows each one, and
        :attr:`_composition` for how the reserve is reported apart from the
        scan it rides with.

        Blob-type columns are excluded from the batches the same way
        ``explore.profile.profile`` excludes them from the scan itself
        (``include_blobs`` names the ``identifier.column`` paths a human opted
        back in), so this estimate matches what the run will actually bill."""

        blob_paths = include_blobs or set()
        per_table: dict[str, float] = {}
        scan_bytes = 0.0
        scan_queries = 0
        reserved_queries = 0
        for identifier in identifiers:
            meta, columns = self.table_metadata(identifier)
            if self._unqueryable(identifier):
                per_table[identifier] = 0.0
                continue
            scan_columns = [
                c
                for c in columns
                if not is_blob_type(c.data_type)
                or f"{identifier}.{c.name}".lower() in blob_paths
            ]
            # min/max, shape, type-contradiction, key-shape, and
            # temporal-continuity fractions add no scanned bytes: columnar
            # billing already charges the whole column.
            safe: set[str] = set()
            shape: set[str] = set()
            type_req: set[str] = set()
            key_shape_req: set[str] = set()
            temporal_req: set[str] = set()
            sample_percent = self._sample_percent(identifier)
            total = 0.0
            for start in range(0, len(scan_columns), _COLUMN_BATCH):
                sql, _plan = self._build_aggregate_sql(
                    identifier,
                    scan_columns[start : start + _COLUMN_BATCH],
                    safe,
                    shape,
                    type_req,
                    key_shape_req,
                    temporal_req,
                    sample_percent=sample_percent,
                )
                try:
                    batch = max(self._dry_run(sql), float(_MIN_BILLED_BYTES))
                except self._api_exceptions.BadRequest:
                    self._note(
                        identifier,
                        "could not estimate an aggregate scan (dry-run failed); "
                        "the object is skipped",
                    )
                    continue
                total += batch
                scan_bytes += batch
                scan_queries += 1
            reserved = self._escalation_reserve(meta, scan_columns)
            total += reserved * float(_MIN_BILLED_BYTES)
            reserved_queries += reserved
            per_table[identifier] = total
        self._composition = _EstimateComposition(
            scan_bytes=scan_bytes,
            scan_queries=scan_queries,
            reserved_bytes=reserved_queries * float(_MIN_BILLED_BYTES),
            reserved_queries=reserved_queries,
        )
        return sum(per_table.values()), per_table

    def _escalation_reserve(
        self, meta: ObjectMeta, scan_columns: list[ColumnMeta]
    ) -> int:
        """How many escalation queries to hold a billing floor for on one table.

        A reserve is dropped only where the probe's own guard already rules the
        query out from metadata alone, never as a guess about what is likely: an
        estimate that reserves for a query that cannot run is merely loose, while
        one that skips a query that can is the defect issue #107 closed. So each
        condition below mirrors one in ``explore.profile``, and moving one
        without the other is the bug to watch for.

        - Nothing at all for a table known to hold no rows. All three probes
          return early on a falsy count, so a provably empty table cannot
          escalate and the reserve would be money no run could spend.
        - An unknown count is not an empty one, and it reserves. For a view or
          an external table the aggregate's own ``COUNT(*)`` is what supplies the
          count, and it lands before the probes are asked, so every one of them
          can run. Reserving the maximum is the only honest read at estimate
          time, since the number that decides which probes are eligible does not
          exist yet. This is the half of issue #299's reasoning that inverted:
          the reserve was dropped for these objects because the probes provably
          could not run, and now they can.
        - Nothing for columns BigQuery cannot count distinctly. Nested and
          repeated fields get no approximate distinct in the aggregate batch, and
          every probe's eligibility starts from one, so they can no more trigger
          an escalation than a blob column already excluded from the scan.
        - No value domain below :data:`VALUE_DOMAIN_MIN_ROWS` rows, which is what
          the probe's row-relative fraction implies once a domain needs at least
          one distinct value.
        - No composite probe below two countable columns, since a combination
          needs two members. This was already conditioned, but on the raw column
          count, which counts columns that can never join a pair.
        """

        countable = [c for c in scan_columns if not self._is_nested(c.data_type)]
        if not countable or meta.row_count == 0:
            return 0
        reserved = 1  # exact_distinct_counts
        if meta.row_count is None or meta.row_count >= VALUE_DOMAIN_MIN_ROWS:
            reserved += 1  # value_domain_counts
        if len(countable) >= 2:
            reserved += 1  # distinct_combination_counts
        return reserved

    @staticmethod
    def metadata_probe_estimate(*, serverless: bool = False) -> float:
        """A ``metadata`` probe's read of one relation's catalog entry (#1724):
        free, since ``tables.get`` reads no row and bills nothing, as
        :meth:`partitioning` reads it."""

        return 0.0

    def size_estimate(self, byte_sizes: Sequence[int]) -> float:
        """The estimate for one statement that scans tables of these byte sizes
        once each, in this connector's unit (#1462): the summed bytes, each
        table raised to the 10 MB minimum BigQuery bills per table a query
        references. An upper bound: BigQuery bills only the columns a statement
        reads. What a generated test costs per production run, priced from the
        production tables' catalog sizes; nothing this command bills (a startup,
        wake or uptime charge) is added, since the run it prices is not dex's."""

        return float(sum(max(int(b), _MIN_BILLED_BYTES) for b in byte_sizes))

    def query_estimate(self, sql: str) -> float:
        """The dry-run byte estimate for one firewall-approved query, floored to
        what BigQuery will actually bill (the per-referenced-table minimum), so
        the estimate the agent budgets against is not decorative on small data.

        Rounded up to a whole MiB, which is how BigQuery bills and what it holds
        ``maximum_bytes_billed`` to: a budget equal to the raw dry run is one the
        server refuses."""

        checked = assert_select_only(sql, dialect=self.dialect)
        billed = float(ceil(self._typed_dry_run(checked) / _MIB) * _MIB)
        return max(billed, self._min_billed_floor(checked))

    def describe_estimate(
        self, estimate: float, per_table: dict[str, float] | None = None
    ) -> dict:
        """The bytes-scanned handshake payload: names the per-query billing
        floor baked into every number here, so a small-table estimate reads as
        a trustworthy ceiling instead of one the actual bill will exceed
        (issue #107).

        Deliberately a pure function of its arguments. What a *profile* estimate
        is made of is answered by :meth:`profile_reserve` instead, because this
        method also describes estimates that carry no reserve (an ad-hoc query,
        a mid-command verify checkpoint) and it cannot tell which it was handed.
        """

        data: dict[str, object] = {
            "estimated_bytes": estimate,
            "hint": (
                "review the estimate, then re-run with --confirm --budget "
                "<bytes> (the ceiling in bytes; 10000000000 is 10 GB, about "
                "$0.06 on-demand)"
            ),
            "notes": [
                f"BigQuery bills at least {_MIN_BILLED_BYTES:,} bytes (10 MB) "
                "per query; every number here already reflects that floor"
            ],
        }
        if per_table:
            data["per_table_bytes"] = per_table
        return data

    def profile_reserve(self, estimate: float) -> dict | None:
        """How much of ``estimate`` is escalation reserve rather than measured
        scan, as a sentence plus the two numbers behind it. ``None`` when this
        command priced no profile, so there is nothing to attribute.

        The confirm handshake and the over-ceiling refusal both reach for this,
        which is the point of it existing: a refusal that quotes a number
        without saying what it is made of leaves the operator to reconstruct
        the split from the spend ledger by hand, which is what issue #299
        reported doing. Only the command-level handshake asks, because only
        that estimate is the one :meth:`profile_estimate` built.

        The remainder is described rather than the recorded scan half quoted,
        because a caller may have added statement estimates of its own to the
        total (``explore query`` prices an auto-profile and its statements in
        one handshake) and those are dry-run figures too.
        """

        composition = self._composition
        if composition is None or not composition.reserved_queries:
            return None
        return {
            "note": (
                f"{composition.reserved_bytes:,.0f} bytes of this estimate is "
                f"escalation reserve: {composition.reserved_queries} queries at "
                f"BigQuery's {_MIN_BILLED_BYTES:,}-byte per-query minimum, held "
                "for probes a profile may add after its aggregate scan and may "
                "never issue. The remaining "
                f"{estimate - composition.reserved_bytes:,.0f} bytes is dry-run "
                "scan"
            ),
            "reserved_bytes": composition.reserved_bytes,
            "reserved_queries": composition.reserved_queries,
        }

    def _min_billed_floor(self, sql: str) -> float:
        """BigQuery bills at least ``_MIN_BILLED_BYTES`` per table a query
        references. The floor for one query is that minimum times its distinct
        table references, so a two-table join floors at twice a single scan."""

        return float(self._referenced_table_count(sql) * _MIN_BILLED_BYTES)

    def _referenced_table_count(self, sql: str) -> int:
        """Distinct physical tables a query reads, for the billing floor. A parse
        failure falls back to one table (the estimate only ever floors upward, so
        under-counting is the safe direction to be wrong).

        A reference to a CTE parses as a table too, and BigQuery bills nothing
        for it: one physical table read through five CTEs floors at 10 MB, not
        60 (#508). So every CTE the statement defines, at any depth, is excluded
        by its bare name. A reference that carries a dataset or a project is a
        physical table whatever it is called, and a physical table that shares
        a bare name with a CTE is shadowed by the CTE inside the statement
        anyway. A statement that reads no physical table at all (literal rows,
        or CTEs over them) still floors at one, as before: the estimate is
        meant to err upward, and a statement BigQuery may bill nothing for
        costs nothing to over-price by one floor.
        """

        try:
            import sqlglot
            from sqlglot import expressions as sqlglot_exp

            parsed = sqlglot.parse_one(sql, read=self.dialect)
        except Exception:
            return 1
        ctes = {cte.alias_or_name.lower() for cte in parsed.find_all(sqlglot_exp.CTE)}
        tables = {
            ".".join(part for part in (t.catalog, t.db, t.name) if part)
            for t in parsed.find_all(sqlglot_exp.Table)
            if t.catalog or t.db or t.name.lower() not in ctes
        }
        return max(len(tables), 1)

    # --- execution (the single billed door) -----------------------------------

    def describe_query(self, sql: str) -> list[ColumnMeta]:
        """Output columns of one SELECT, from the free dry run's own schema."""

        checked = assert_select_only(sql, dialect=self.dialect)
        job_config = self._bq.QueryJobConfig(dry_run=True, use_query_cache=False)
        job = self._client.query(
            checked, job_config=job_config, location=self.target.location
        )
        return [
            ColumnMeta(
                name=field.name,
                data_type=self._render_type(field),
                nullable=(field.mode or "NULLABLE") != "REQUIRED",
                ordinal=ordinal,
            )
            for ordinal, field in enumerate(job.schema or [])
        ]

    def run_query(
        self,
        sql: str,
        *,
        max_rows: int,
        timeout_seconds: float,
    ) -> QueryResult:
        """execute one firewall-approved select, bounded in rows, wall time,
        and billed bytes (client preflight plus server-side cap)."""

        try:
            _job, iterator = self._execute(
                sql, timeout_seconds=timeout_seconds, max_results=max_rows + 1
            )
        except (self._api_exceptions.BadRequest, self._api_exceptions.NotFound) as exc:
            # bigquery refused the statement before running it, at the dry run
            # inside `_execute`; `_run` types admission and execution itself
            # (issues #1000, #1209). this is the same verdict a step earlier,
            # typed the same way, so a host reads `execution_failure` and
            # bigquery's own words rather than `internal` (issue #480). it is
            # the plan door: nothing ran, so the statement itself has to
            # change, and the stage says so without the text (issue #524).
            raise warehouse_refusal(
                _api_error_message(exc), stage=StatementStage.PLAN
            ) from exc
        rows = list(iterator)
        schema = list(iterator.schema)
        return QueryResult(
            columns=[field.name for field in schema],
            types=[self._render_type(field) for field in schema],
            cells=[[json_safe(v) for v in row] for row in rows[:max_rows]],
            truncated=len(rows) > max_rows,
        )

    def _execute(
        self,
        sql: str,
        *,
        timeout_seconds: float | None = None,
        max_results: int | None = None,
    ) -> tuple[Any, Any]:
        """SELECT-only guard, free dry-run, gate charge, then the capped run.

        Charged at what BigQuery will bill, never less than its per-query
        minimum: the same floor :meth:`query_estimate` prices the handshake at
        and the dedicated probes charge. A raw dry-run of a few bytes booked
        only those few bytes, so the next statement's server-side cap was
        sized from a booking 10 MB short of what the statement before it
        billed, and a command refused its own second statement (#482).
        """

        assert_select_only(sql, dialect=self.dialect)
        dry_run = self._dry_run(sql)
        floor = self._min_billed_floor(sql)
        estimate = max(dry_run, floor)
        try:
            self.cost_gate.charge(estimate)
        except OverCeilingError as exc:
            if floor <= dry_run:
                raise
            # The minimum, not the scan, is what did not fit, and a refusal
            # that quotes 10 MB against a statement the caller knows reads a
            # few bytes has to say where the number came from.
            raise OverCeilingError(
                f"{exc}. BigQuery bills at least {_MIN_BILLED_BYTES:,} bytes per "
                f"table a query reads, so this statement is priced at that "
                f"minimum rather than its {dry_run:,.0f}-byte dry run",
                cost=exc.cost,
            ) from exc
        return self._run(
            sql, estimate, timeout_seconds=timeout_seconds, max_results=max_results
        )

    def _run(
        self,
        sql: str,
        dry_run_estimate: float,
        *,
        timeout_seconds: float | None = None,
        max_results: int | None = None,
        _retried: bool = False,
    ) -> tuple[Any, Any]:
        """the single billed door past the gate: run with the server-side byte
        cap, wait for completion (bounded when a timeout is given), account the
        actual billed bytes, and return (job, row iterator).

        ``dry_run_estimate`` is what :meth:`_execute` already charged for this
        exact statement; a bytes-billed refusal below widens the charge by the
        gap between that estimate and what bigquery says it actually needed,
        rather than charging the full requirement a second time on top of it.
        """

        cap = self.cost_gate.statement_cap(unit="byte", minimum=_MIN_BILLED_BYTES)
        job_config = self._bq.QueryJobConfig(
            maximum_bytes_billed=cap,
            use_query_cache=True,
            labels={"app": "dex"},
        )
        try:
            job = self._client.query(
                sql, job_config=job_config, location=self.target.location
            )
        # The insert is a synchronous `jobs.insert` POST, and the client raises
        # whatever that POST answers from `query()` itself, before any job
        # exists. A bytes-billed refusal is checked first, as it is at
        # `result()` below: it is a budget verdict on a statement BigQuery would
        # have run, and takes the same widen-and-retry rather than reading as
        # the plan door. Every other `BadRequest` or `NotFound` here is BigQuery
        # refusing the statement before it created a job, so nothing ran and
        # nothing billed: the plan door, typed the way `run_query` already typed
        # it for its own caller, now for every caller of this door (issue #1000).
        except self._api_exceptions.GoogleAPICallError as exc:
            if _is_bytes_billed(exc):
                return self._widen_and_retry(
                    exc,
                    sql,
                    dry_run_estimate,
                    timeout_seconds=timeout_seconds,
                    max_results=max_results,
                    retried=_retried,
                )
            if isinstance(
                exc, (self._api_exceptions.BadRequest, self._api_exceptions.NotFound)
            ):
                raise warehouse_refusal(
                    _api_error_message(exc), stage=StatementStage.PLAN
                ) from exc
            raise
        try:
            iterator = job.result(timeout=timeout_seconds, max_results=max_results)
        # Keyed on the condition rather than on one class. BigQuery reports the
        # bytes-billed refusal as a 400 when it rejects the job at admission and
        # as a 500 when the job fails on it during execution (a query over a
        # view, where the referenced tables are only expanded server-side, takes
        # the second path). Catching only the 400 left the widen-and-retry below
        # unreachable for exactly the queries whose cost is hardest to predict.
        # Admission can answer at the insert above as well as here, since
        # `result()` can insert the job again when it retries one that failed.
        except self._api_exceptions.GoogleAPICallError as exc:
            if _is_bytes_billed(exc):
                return self._widen_and_retry(
                    exc,
                    sql,
                    dry_run_estimate,
                    timeout_seconds=timeout_seconds,
                    max_results=max_results,
                    retried=_retried,
                )
            # every other badrequest (or notfound) is bigquery refusing the
            # statement itself (an invalid query, a type it will not coerce, or
            # a referenced relation that does not exist). typed, so the envelope
            # carries `execution_failure` and bigquery's own words rather than
            # the `internal` an untyped api exception falls through to. anything
            # else in the family is a transport or server fault rather than a
            # verdict on the statement, and is left to propagate exactly as it
            # did before. the job was created, so this is the run door: it may
            # have billed, and it can fail on the data (issue #1209).
            if isinstance(
                exc, (self._api_exceptions.BadRequest, self._api_exceptions.NotFound)
            ):
                refusal = warehouse_refusal(
                    _api_error_message(exc), stage=StatementStage.RUN
                )
                self._book_stopped_job_keeping(refusal, job, dry_run_estimate, sql)
                raise refusal from exc
            # Book before asking BigQuery to cancel: `cancel_job` is a network
            # call, and an interrupt arriving during it must not skip the
            # ledger row the stopped job owes (issue #2060).
            self._book_and_cancel(job, dry_run_estimate, sql, primary=exc)
            raise
        except TimeoutError as exc:
            # concurrent.futures.TimeoutError is the builtin on Python 3.11+.
            timeout = TimeoutError(
                f"query exceeded {timeout_seconds:g}s and was cancelled; "
                "narrow it (tighter filter, fewer columns) and retry"
            )
            self._book_and_cancel(job, dry_run_estimate, sql, primary=timeout)
            raise timeout from exc
        # An interrupt (KeyboardInterrupt is not an Exception), a dropped
        # connection or any other way out of result() stops waiting while the
        # job may still run and bill. Book what it cost and ask BigQuery to
        # cancel it; falling through let settle() release the whole reservation
        # and the ledger read the statement as free (issue #2060). Booked
        # first for the same reason as the handler above.
        except BaseException as exc:
            self._book_and_cancel(job, dry_run_estimate, sql, primary=exc)
            raise
        self.cost_gate.record_billed(
            float(getattr(job, "total_bytes_billed", 0) or 0),
            job_id=getattr(job, "job_id", None),
            statement=sql,
        )
        return job, iterator

    def _book_stopped_job(self, job: Any, dry_run_estimate: float, sql: str) -> None:
        """Book a job dex stopped waiting for, so the ledger never reads it free.

        ``job.result()`` raising after the insert means the statement may have
        run and billed. A job that finished on BigQuery's side reports
        ``total_bytes_billed``; one cancelled or abandoned mid-flight may not,
        and BigQuery says cancelled jobs can still incur costs. Recording zero
        let ``settle`` release the whole reservation and made the day's total
        read as if the statement were free (issue #2060). When the job reports
        a positive figure, book it; otherwise book the dry-run estimate,
        floored at BigQuery's per-table billing minimum so a zero dry run still
        books positive spend, and keep the job id on the row so the bill can be
        looked up later. That fallback is a provisional figure: a dry run can
        report lower-bound or unknown accuracy and BigQuery rounds billed bytes
        up, so it can differ from the eventual bill in either direction. Booking
        it can count spend early or low but never books a stopped job as zero,
        which is the safe direction for a spend guard.
        """

        billed = float(getattr(job, "total_bytes_billed", 0) or 0)
        fallback = max(float(dry_run_estimate), self._min_billed_floor(sql))
        self.cost_gate.record_billed(
            billed if billed > 0 else fallback,
            job_id=getattr(job, "job_id", None),
            statement=sql,
        )

    def _book_stopped_job_keeping(
        self, primary: BaseException, job: Any, dry_run_estimate: float, sql: str
    ) -> None:
        """Book a stopped job without replacing the failure that stopped it.

        A ledger append can fail (a full disk, an unreachable store). That
        failure is attached to ``primary`` as a note and stays visible, but
        the timeout, interrupt, dropped connection or typed refusal the caller
        is answering with remains the error it raises, and the hold is kept
        rather than released (see ``CostGate.record_billed``).
        """

        try:
            self._book_stopped_job(job, dry_run_estimate, sql)
        except Exception as booking_error:
            primary.add_note(f"booking the stopped job also failed: {booking_error!r}")

    def _book_and_cancel(
        self,
        job: Any,
        dry_run_estimate: float,
        sql: str,
        *,
        primary: BaseException,
    ) -> None:
        """Book a stopped job, then ask BigQuery to cancel it.

        Booking first keeps an interrupt during the ``cancel_job`` network call
        from skipping the ledger row the stopped job owes (issue #2060);
        cancelling from ``finally`` keeps a failed ledger append from leaving
        the job running and accruing costs. A booking failure is recorded on
        ``primary`` instead of masking it.
        """

        try:
            self._book_stopped_job_keeping(primary, job, dry_run_estimate, sql)
        finally:
            self._cancel(job)

    def _widen_and_retry(
        self,
        exc: Exception,
        sql: str,
        dry_run_estimate: float,
        *,
        timeout_seconds: float | None,
        max_results: int | None,
        retried: bool,
    ) -> tuple[Any, Any]:
        """:meth:`_run`'s answer to a bytes-billed refusal, at either door."""

        required = _parse_bytes_billed_required(str(exc))
        if required is not None and not retried:
            # No dry run predicts BigQuery's own execution-time
            # rounding of bytes billed (issue #320), so the estimate
            # this command already charged for the statement can be
            # a genuine underestimate even though nothing was wrong
            # with it at dry-run time. BigQuery's own refusal names
            # exactly what it needed; widen the charge by the gap and
            # retry once with that as the new cap. Raises the same
            # OverCeilingError/ConfirmationRequiredError this would
            # raise anyway if the confirmed ceiling itself can't
            # cover the real requirement, so a genuine over-budget
            # query still refuses, correctly, on the real number.
            self.cost_gate.charge(required - dry_run_estimate)
            return self._run(
                sql,
                required,
                timeout_seconds=timeout_seconds,
                max_results=max_results,
                _retried=True,
            )
        raise OverCeilingError(
            "the query would bill more than the remaining budget "
            "(server-side maximum_bytes_billed); raise --budget or "
            "narrow the query"
        ) from exc

    def _dry_run(self, sql: str) -> float:
        job_config = self._bq.QueryJobConfig(dry_run=True, use_query_cache=False)
        job = self._client.query(
            sql, job_config=job_config, location=self.target.location
        )
        return float(getattr(job, "total_bytes_processed", 0) or 0)

    def _typed_dry_run(self, sql: str) -> float:
        """dry run for a statement whose caller has no degrade for a refusal:
        a host's own statement, and the statistics probes'
        (``exact_distinct_counts``, ``distinct_combination_counts``,
        ``value_domain_counts``; issue #1000).

        a statement bigquery will not plan fails here first, on the free call,
        and the real client raises ``badrequest`` (or ``notfound`` on an
        unbuilt dev relation) from ``query()`` itself. typed the way ``_run``
        types the refusal it meets at the job insert and at execution, so the
        envelope carries ``execution_failure`` and bigquery's own words rather
        than the ``internal`` an untyped api exception falls through to, which
        a host reads as a crash and retries (issues #480, #1209).

        ``_dry_run`` stays untyped on purpose: the profile's own aggregate
        statements cross it through ``_execute`` and the scan estimate, and
        ``table_probe`` crosses it to price its combined statement, and those
        callers degrade on a refusal rather than failing: the profile to
        metadata on a ``badrequest``, ``table_probe`` to the separate probes on
        a ``badrequest`` or a ``notfound``.

        a refusal here is the plan door by definition, since a dry run runs
        nothing, so it carries :attr:`statementstage.plan` (issue #524).
        """

        try:
            return self._dry_run(sql)
        except (self._api_exceptions.BadRequest, self._api_exceptions.NotFound) as exc:
            raise warehouse_refusal(
                _api_error_message(exc), stage=StatementStage.PLAN
            ) from exc

    def _refused_before_running(self, exc: Exception) -> Exception | None:
        """The ``badrequest`` a statement was refused with before it ran, or
        ``None``.

        bare from :meth:`_dry_run`; typed by :meth:`_run` when it came from the
        job insert (issue #1000), so a caller that degrades on a statement
        bigquery would not plan reads the same refusals through either door as
        it did before the insert was typed. a refusal at execution, and a
        ``notfound`` at the insert, are not this, as they were not before.
        """

        if isinstance(exc, self._api_exceptions.BadRequest):
            return exc
        cause = exc.__cause__
        if (
            isinstance(exc, WarehouseQueryError)
            and exc.stage is StatementStage.PLAN
            and isinstance(cause, self._api_exceptions.BadRequest)
        ):
            return cause
        return None

    def _request(self, operation: Callable[[], Any]) -> Any:
        try:
            return operation()
        except self._auth_exceptions.RefreshError as exc:
            raise PrerequisiteError(str(exc)) from exc

    def _cancel(self, job: Any) -> None:
        # Best-effort: the timeout is raised regardless, and a failed cancel
        # must not mask it.
        import contextlib

        with contextlib.suppress(Exception):
            self._client.cancel_job(job.job_id, location=getattr(job, "location", None))

    @staticmethod
    def _split(identifier: str) -> tuple[str, str, str]:
        parts = identifier.rsplit(".", 2)
        if len(parts) != 3:
            raise ValueError(f"expected project.dataset.table, got '{identifier}'")
        return parts[0], parts[1], parts[2]

    def _quote(self, identifier: str) -> str:
        return ".".join(_quote_ident(p) for p in self._split(identifier))

    def close(self) -> None:
        close = getattr(self._client, "close", None)
        if close is not None:
            close()


def _quote_ident(name: str) -> str:
    """Quote one identifier component with backticks (dashed project IDs make
    quoting mandatory), escaping embedded backticks."""

    escaped = name.replace("`", "\\`")
    return f"`{escaped}`"


def _is_bytes_billed(exc: Exception) -> bool:
    """Whether an api error is BigQuery's bytes-billed refusal, read from the
    condition rather than the class, which varies with the door it came
    through."""

    return "bytes billed" in str(exc) or "bytesBilledLimitExceeded" in str(exc)


def _parse_bytes_billed_required(message: str) -> float | None:
    """The byte count BigQuery's own bytes-billed refusal names as required,
    or ``None`` if the message doesn't have the expected shape (a future
    wording change should degrade to the old flat refusal, not a crash)."""

    match = _BYTES_BILLED_REQUIRED_RE.search(message)
    return float(match.group(1)) if match else None


def _bad_request_reason(exc: Exception) -> str | None:
    """BigQuery's own code for a refusal (``invalidQuery``, ``accessDenied``),
    read from the structured errors the client attaches, or None.

    A code from a fixed vocabulary, so unlike the message it can never quote a
    value; anything that does not look like one is dropped rather than echoed.
    """

    for error in getattr(exc, "errors", None) or []:
        reason = error.get("reason") if isinstance(error, dict) else None
        if isinstance(reason, str) and reason.isidentifier():
            return reason
    return None


def _api_error_message(exc: Exception) -> str:
    """clean error message from a google api call.

    extracts the structured error message from ``exc.errors`` when present,
    or strips the http status code and request url prefix from the first
    line of ``str(exc)`` (issue #1209).
    """

    for error in getattr(exc, "errors", None) or []:
        if isinstance(error, dict) and error.get("message"):
            return str(error["message"])
    first = next((ln.strip() for ln in str(exc).splitlines() if ln.strip()), "")
    return _API_ERROR_PREFIX_RE.sub("", first)
