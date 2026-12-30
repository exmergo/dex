"""Non-secret project config, read from ``.dex/config.yml``.

Config separates from secrets by construction: connector targets, the dbt target,
session budgets, and ranking hints live here and are committed to the repo.
Secrets (passwords, keys, tokens) are read at runtime from their own stores by
``connect.py`` and are never written or logged here.
"""

from __future__ import annotations

import fnmatch
import re
from pathlib import Path, PurePosixPath
from typing import Any, ClassVar, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_validator,
)

from .cron import valid_cron
from .errors import ConfigurationError
from .maintain.acknowledgeable import DEFAULT_TOLERANCE, MEASURES, UNBOUNDED, refusal
from .semantic_declarations import lag_seconds, normalized_lag, valid_timezone
from .session_cap import SessionCeilingCap, ceiling_in_force, ceiling_source
from .storage import DEX_DIR

CONFIG_FILE = "config.yml"


class Budget(BaseModel):
    """Cost ceilings for a connector paradigm. Magnitudes are paradigm-relative
    (bytes, credits, DBUs, load score); DuckDB is unbounded by cost and only
    resource-bounded.

    ``ceiling`` bounds one command; a ``--budget`` flag overrides it per call.
    ``session_ceiling`` bounds cumulative spend across commands per UTC day,
    settled against the ``.dex/spend.jsonl`` ledger, so a long agent session
    (or a loop of confirmed commands) still has a hard stop.

    ``session_ceiling_declined`` records that this project was asked for a
    cumulative ceiling and chose to run without one (issue #283). It is the
    record of a decision, not a permission: it loosens nothing, every billed
    command still warns that the day's total is unbounded, and the only thing it
    changes is that the one-time ask does not fire again. It lives in the
    committed file rather than in the ``.dex/`` cache for two reasons: a
    decision that a cleared cache re-asks is not a decision, and a project
    running deliberately unbounded is exactly the kind of thing a reviewer
    should see in a diff.
    """

    ceiling: float | None = None
    session_ceiling: float | None = None
    session_ceiling_declined: bool = False


#: How many dot-separated parts each connector's ``prod`` is spelled with
#: (#1462): the same vocabulary its dev namespace uses.
PROD_PARTS: dict[str, tuple[int, ...]] = {
    "duckdb": (1,),
    "bigquery": (1, 2),
    "snowflake": (2,),
    "databricks": (2,),
    "postgres": (1,),
    "redshift": (1,),
    "clickhouse": (1,),
    "trino": (2,),
    "motherduck": (1,),
}

_PROD_SPELLING = {
    "duckdb": "a schema of the file, such as main",
    "bigquery": "dataset or project.dataset",
    "snowflake": "DATABASE.SCHEMA",
    "databricks": "catalog.schema",
    "postgres": "a schema",
    "redshift": "a schema",
    "clickhouse": "a database",
    "trino": "catalog.schema",
    "motherduck": "a schema, such as main",
}


def check_prod(
    connector: str, prod: str | None, dev: str | None, container: str | None = None
) -> str | None:
    """Refuse a ``<connector>.prod`` no command could read (#1462): one spelled
    with the wrong number of parts, or naming the dev namespace, where dbt dev
    builds write. ``container`` qualifies a bare name on either side (BigQuery's
    ``project``), so two datasets of one name in different projects are told
    apart and two spellings of one dataset are not. Returns the value, stripped."""

    if prod is None:
        return None
    value = prod.strip()
    parts = value.split(".")
    if not value or any(not part.strip() for part in parts):
        raise ValueError(
            f"{connector}.prod is empty or has an empty part; spell it as "
            f"{_PROD_SPELLING[connector]}"
        )
    if len(parts) not in PROD_PARTS[connector]:
        raise ValueError(
            f"{connector}.prod is spelled as {_PROD_SPELLING[connector]}, got '{value}'"
        )
    if dev:
        dev_parts = [part.lower() for part in dev.split(".")]
        lowered = [part.lower() for part in parts]
        if container:
            if len(dev_parts) == 1:
                dev_parts = [container.lower(), *dev_parts]
            if len(lowered) == 1:
                lowered = [container.lower(), *lowered]
        width = min(len(dev_parts), len(lowered))
        if dev_parts[-width:] == lowered[-width:]:
            raise ValueError(
                f"{connector}.prod names the dev namespace ('{dev}'), where dbt "
                "dev builds write; prod is where the project's models build in "
                "production, and the two never share a namespace"
            )
    return value


#: Aliases kept for the dev namespace of each connector (#1541), accepted
#: alongside the canonical ``dev`` key.
DEV_ALIASES: dict[str, tuple[str, ...]] = {
    "bigquery": ("dev_dataset",),
    "snowflake": ("dev_database", "dev_schema"),
    "databricks": ("dev_catalog", "dev_schema"),
    "postgres": ("dev_schema",),
    "redshift": ("dev_schema",),
    "clickhouse": ("dev_database",),
    "trino": ("dev_catalog", "dev_schema"),
}


def check_dev(connector: str, dev: str | None) -> str | None:
    """Validate a ``<connector>.dev`` namespace string (#1541): spelled in the
    connector's namespace vocabulary with the correct number of parts. Returns
    the stripped value."""

    if dev is None:
        return None
    value = dev.strip()
    parts = value.split(".")
    if not value or any(not part.strip() for part in parts):
        raise ValueError(
            f"{connector}.dev is empty or has an empty part; spell it as "
            f"{_PROD_SPELLING[connector]}"
        )
    if len(parts) not in PROD_PARTS[connector]:
        raise ValueError(
            f"{connector}.dev is spelled as {_PROD_SPELLING[connector]}, got '{value}'"
        )
    return value


def _pair(container: str | None, schema: str | None) -> str | None:
    """A two-part dev namespace, or ``None`` until both parts are set."""

    return f"{container}.{schema}" if container and schema else None


class DuckDBTarget(BaseModel):
    # A local DuckDB file, or a directory of Parquet/CSV. Opened read-only.
    path: str
    #: Where this project's models build in dev (#1541), spelled as a schema
    #: of the file (``main``).
    dev: str | None = None
    #: Where this project's models build in production (#1462), spelled as a schema
    #: of the file (``main``). Not a source allowlist: dex reads only its catalog
    #: metadata (names, row counts, bytes), never its rows, and never builds there.
    #: See ``connect.prod_target_scope``.
    prod: str | None = None

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> DuckDBTarget:
        self.dev = check_dev("duckdb", self.dev)
        self.prod = check_prod("duckdb", self.prod, self.dev)
        return self


class BigQueryTarget(BaseModel):
    """Non-secret BigQuery connection target. Credentials are never here: auth
    is Application Default Credentials, discovered at runtime by connect.py.

    ``project`` is the billing/quota project jobs run in (also the default
    project whose datasets are explored). ``datasets`` is a source allowlist
    (entries ``dataset`` or ``project.dataset``); empty means every dataset in
    the project. ``dev`` is where dbt dev builds write (#1541), and is refused
    as a source so reads and writes can never share a dataset.
    ``dev_dataset`` is accepted as an alias.
    ``max_full_profile_bytes`` opts large tables into block-sampled profiling
    (TABLESAMPLE) instead of a full scan; unset means profile fully, bounded
    only by the budget.
    """

    project: str | None = None
    location: str | None = None
    datasets: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as ``dataset``
    #: or ``project.dataset``.
    dev: str | None = None
    dev_dataset: str | None = None
    #: Where this project's models build in production (#1462), spelled as
    #: ``dataset`` or ``project.dataset``. Not a source allowlist: dex reads only
    #: its catalog metadata (names, row counts, bytes), never its rows, and never
    #: builds there. See ``connect.prod_target_scope``.
    prod: str | None = None
    max_full_profile_bytes: int | None = None

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> BigQueryTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = "dev_dataset" in self.model_fields_set
        if dev_set and alias_set:
            raise ValueError(
                "bigquery.dev and bigquery.dev_dataset cannot both be set; "
                "keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("bigquery", self.dev)
            object.__setattr__(self, "dev_dataset", self.dev)
        elif self.dev_dataset is not None:
            stripped = self.dev_dataset.strip() if self.dev_dataset else None
            object.__setattr__(self, "dev", stripped)
        self.prod = check_prod("bigquery", self.prod, self.dev, container=self.project)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        if name == "dev_dataset" and "dev" not in self.model_fields_set:
            object.__setattr__(
                self, "dev", value.strip() if isinstance(value, str) else value
            )
        elif name == "dev":
            object.__setattr__(
                self, "dev_dataset", value.strip() if isinstance(value, str) else value
            )


class SnowflakeTarget(BaseModel):
    """Non-secret Snowflake connection target. Credentials are never here: auth
    is discovered at runtime by connect.py (connections.toml, SNOWFLAKE_* env,
    or a dbt profile), and passwords or keys are never written or logged.

    ``connection_name`` pins a ``connections.toml`` entry; unset means the
    default connection, then the environment, then a dbt profile. ``warehouse``
    is the pinned compute for every billed statement: dex refuses to spend on a
    warehouse the config does not name, so a connection-level default can never
    silently land work on oversized compute. ``databases`` is a source
    allowlist (entries ``db`` or ``db.schema``); empty means every database the
    role can see. ``dev_database``/``dev_schema`` are where dbt dev builds
    write; the pair is refused as a source so reads and writes never share a
    schema. ``max_full_profile_bytes`` opts large tables into sampled profiling
    (SAMPLE SYSTEM) instead of a full scan. ``credit_price_usd`` is the
    contract-specific dollar price of one credit; set it to see dollar figures
    next to the credit translation (no API exposes it, so dex never guesses).
    ``suspend_after_command`` (off by default) suspends the pinned warehouse at
    the end of a command that woke it and left it idle, so the command bills
    its statements plus Snowflake's 60-second resume minimum rather than the
    whole AUTO_SUSPEND tail. It needs OPERATE on the warehouse, and it never
    touches a warehouse that was already running or that other queries are
    using (issue #664).
    """

    account: str | None = None
    connection_name: str | None = None
    warehouse: str | None = None
    databases: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as ``DATABASE.SCHEMA``.
    dev: str | None = None
    dev_database: str | None = None
    dev_schema: str | None = None
    #: Where this project's models build in production (#1462), spelled as
    #: ``DATABASE.SCHEMA``. Not a source allowlist: dex reads only its catalog
    #: metadata (names, row counts, bytes), never its rows, and never builds there.
    #: See ``connect.prod_target_scope``.
    prod: str | None = None
    max_full_profile_bytes: int | None = None
    credit_price_usd: float | None = None
    suspend_after_command: bool = False

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> SnowflakeTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = (
            "dev_database" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if dev_set and alias_set:
            raise ValueError(
                "snowflake.dev and snowflake.dev_database/dev_schema "
                "cannot both be set; keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("snowflake", self.dev)
            db, schema = self.dev.split(".", 1)
            object.__setattr__(self, "dev_database", db)
            object.__setattr__(self, "dev_schema", schema)
        elif self.dev_database and self.dev_schema:
            object.__setattr__(self, "dev", f"{self.dev_database}.{self.dev_schema}")
        self.prod = check_prod("snowflake", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = (
            "dev_database" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if (
            name in ("dev_database", "dev_schema")
            and not ("dev" in self.model_fields_set and not has_alias)
            and self.dev_database
            and self.dev_schema
        ):
            object.__setattr__(self, "dev", f"{self.dev_database}.{self.dev_schema}")
        elif name == "dev" and isinstance(value, str) and "." in value:
            db, sc = value.split(".", 1)
            object.__setattr__(self, "dev_database", db)
            object.__setattr__(self, "dev_schema", sc)


class DatabricksTarget(BaseModel):
    """Non-secret Databricks connection target. Credentials are never here: auth
    is discovered at runtime by connect.py through the SDK's unified chain (a
    ``~/.databrickscfg`` profile, ``DATABRICKS_*`` environment variables, or a
    dbt profile), and tokens are never written or logged.

    ``profile`` pins a ``~/.databrickscfg`` entry; unset means the environment,
    then the default profile, then a dbt profile. ``host`` overrides the
    workspace URL when the discovered source carries none. ``warehouse`` is the
    pinned SQL warehouse (an ID or its ``/sql/1.0/warehouses/...`` HTTP path)
    for every billed statement: dex refuses to spend on a warehouse the config
    does not name. ``catalogs`` is a source allowlist (entries ``catalog`` or
    ``catalog.schema``); empty means every Unity Catalog catalog the principal
    can see except ``system``. ``dev`` is where dbt dev builds write (#1541),
    spelled as ``catalog.schema``; ``dev_catalog``/``dev_schema`` are accepted
    as aliases.
    ``max_full_profile_bytes`` opts large tables into sampled
    profiling (TABLESAMPLE) instead of a full scan; table sizes are not free on
    Databricks, so the threshold binds once a size is learned in-budget.
    ``dbu_price_usd`` is the contract-specific dollar price of one DBU; set it
    to see dollar figures next to the DBU translation (it varies by cloud and
    tier, so dex never guesses).
    """

    profile: str | None = None
    host: str | None = None
    warehouse: str | None = None
    catalogs: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as ``catalog.schema``.
    dev: str | None = None
    dev_catalog: str | None = None
    dev_schema: str | None = None
    #: Where this project's models build in production (#1462), spelled as
    #: ``catalog.schema``. Not a source allowlist: dex reads only its catalog
    #: metadata (names, row counts, bytes), never its rows, and never builds there.
    #: See ``connect.prod_target_scope``.
    prod: str | None = None
    max_full_profile_bytes: int | None = None
    dbu_price_usd: float | None = None

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> DatabricksTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = (
            "dev_catalog" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if dev_set and alias_set:
            raise ValueError(
                "databricks.dev and databricks.dev_catalog/dev_schema "
                "cannot both be set; keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("databricks", self.dev)
            cat, schema = self.dev.split(".", 1)
            object.__setattr__(self, "dev_catalog", cat)
            object.__setattr__(self, "dev_schema", schema)
        elif self.dev_catalog and self.dev_schema:
            object.__setattr__(self, "dev", f"{self.dev_catalog}.{self.dev_schema}")
        self.prod = check_prod("databricks", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = (
            "dev_catalog" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if (
            name in ("dev_catalog", "dev_schema")
            and not ("dev" in self.model_fields_set and not has_alias)
            and self.dev_catalog
            and self.dev_schema
        ):
            object.__setattr__(self, "dev", f"{self.dev_catalog}.{self.dev_schema}")
        elif name == "dev" and isinstance(value, str) and "." in value:
            cat, sc = value.split(".", 1)
            object.__setattr__(self, "dev_catalog", cat)
            object.__setattr__(self, "dev_schema", sc)


class PostgresTarget(BaseModel):
    """Non-secret PostgreSQL connection target. Credentials are never here:
    auth is discovered at runtime by connect.py (a pg_service.conf entry,
    DATABASE_URL, PG* environment variables, or a dbt profile), and passwords
    are supplied by PGPASSWORD, ``~/.pgpass``, or the service file, never by
    this config.

    ``service`` pins a ``pg_service.conf`` entry (the ``connection_name``
    analogue); unset means DATABASE_URL, then the PG* environment, then a dbt
    profile. ``host``/``port``/``dbname``/``user`` are an optional committed
    non-secret target used only when no other source resolves. ``schemas`` is
    a source allowlist of schema names inside the connected database; empty
    means every non-system schema the role can see. ``dev`` is where
    dbt dev builds write (#1541), spelled as a schema; ``dev_schema`` is
    accepted as an alias. Reads and writes never share a schema.
    ``max_full_profile_bytes`` opts large tables into sampled profiling
    (TABLESAMPLE SYSTEM) instead of a full scan.
    """

    service: str | None = None
    host: str | None = None
    port: int | None = None
    dbname: str | None = None
    user: str | None = None
    schemas: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as a schema.
    dev: str | None = None
    dev_schema: str | None = None
    #: Where this project's models build in production (#1462), spelled as a schema.
    #: Not a source allowlist: dex reads only its catalog metadata (names, row
    #: counts, bytes), never its rows, and never builds there. See
    #: ``connect.prod_target_scope``.
    prod: str | None = None
    max_full_profile_bytes: int | None = None

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> PostgresTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = "dev_schema" in self.model_fields_set
        if dev_set and alias_set:
            raise ValueError(
                "postgres.dev and postgres.dev_schema cannot both be set; "
                "keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("postgres", self.dev)
            object.__setattr__(self, "dev_schema", self.dev)
        elif self.dev_schema is not None:
            stripped = self.dev_schema.strip() if self.dev_schema else None
            object.__setattr__(self, "dev", stripped)
        self.prod = check_prod("postgres", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = "dev_schema" in self.model_fields_set
        if name == "dev_schema" and not (
            "dev" in self.model_fields_set and not has_alias
        ):
            object.__setattr__(self, "dev", value)
        elif name == "dev":
            object.__setattr__(self, "dev_schema", value)


class RedshiftTarget(BaseModel):
    """Non-secret Amazon Redshift connection target. Credentials are never
    here: auth is discovered at runtime by connect.py (the AWS default
    credential chain for IAM temporary database credentials, REDSHIFT_*
    environment variables, or a dbt profile), and passwords or keys are never
    written or logged.

    ``workgroup`` pins the Redshift Serverless workgroup: with it set, IAM
    auth resolves the endpoint and temporary database credentials from the
    AWS credential chain, and RPU translation reads the workgroup's base
    capacity. ``cluster_identifier`` is the provisioned-cluster analogue for
    IAM auth. ``aws_profile`` pins a named ``~/.aws`` profile; unset means
    the chain's default. ``host``/``port``/``dbname``/``user`` are an
    optional committed non-secret target for native password auth (password
    supplied by REDSHIFT_PASSWORD, never by this config). ``schemas`` is a
    source allowlist of schema names inside the connected database; empty
    means every non-system schema the user can see. ``dev`` is where
    dbt dev builds write (#1541), spelled as a schema; ``dev_schema`` is
    accepted as an alias. Reads and writes never share a schema.
    ``rpu_price_usd`` is the region-specific dollar price of one RPU-hour;
    set it to see dollar figures next to the RPU translation (it varies by
    region and contract, so dex never guesses). There is no
    sampled-profiling threshold: Redshift has no TABLESAMPLE, so the budget
    is the only bound on profiling cost.
    """

    workgroup: str | None = None
    cluster_identifier: str | None = None
    aws_profile: str | None = None
    region: str | None = None
    host: str | None = None
    port: int | None = None
    dbname: str | None = None
    user: str | None = None
    schemas: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as a schema.
    dev: str | None = None
    dev_schema: str | None = None
    #: Where this project's models build in production (#1462), spelled as a schema.
    #: Not a source allowlist: dex reads only its catalog metadata (names, row
    #: counts, bytes), never its rows, and never builds there. See
    #: ``connect.prod_target_scope``.
    prod: str | None = None
    rpu_price_usd: float | None = None

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> RedshiftTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = "dev_schema" in self.model_fields_set
        if dev_set and alias_set:
            raise ValueError(
                "redshift.dev and redshift.dev_schema cannot both be set; "
                "keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("redshift", self.dev)
            object.__setattr__(self, "dev_schema", self.dev)
        elif self.dev_schema is not None:
            stripped = self.dev_schema.strip() if self.dev_schema else None
            object.__setattr__(self, "dev", stripped)
        self.prod = check_prod("redshift", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = "dev_schema" in self.model_fields_set
        if name == "dev_schema" and not (
            "dev" in self.model_fields_set and not has_alias
        ):
            object.__setattr__(self, "dev", value)
        elif name == "dev":
            object.__setattr__(self, "dev_schema", value)


class ClickHouseTarget(BaseModel):
    """Non-secret ClickHouse connection target. Credentials are never here:
    auth is discovered at runtime by connect.py (CLICKHOUSE_URL, the
    CLICKHOUSE_* environment, this committed target plus CLICKHOUSE_PASSWORD,
    or a dbt profile), and passwords are never written or logged.

    ClickHouse namespaces are two-part, ``database.table``: there is no
    catalog level, and dbt-clickhouse's ``schema:`` *is* the ClickHouse
    database. So ``databases`` is the source allowlist and ``dev`` is where
    dbt dev builds write (#1541), spelled as a database; ``dev_database`` is
    accepted as an alias. Reads and writes never share a database.

    ``deployment`` declares which ClickHouse this is, and is a cost decision
    rather than a connection one. Self-hosted bills no currency, so dex
    guards it as database-seconds (``db_load``); ClickHouse Cloud is guarded
    in compute-seconds, with live service capacity translating those seconds
    to compute-unit-hours. ``compute_unit_price_usd`` adds the optional dollar
    translation and is refused under ``self_hosted``, where it would otherwise
    be accepted and ignored.

    ``max_full_profile_bytes`` opts large tables into sampled profiling.
    ClickHouse's ``SAMPLE`` clause only works where the table declared a
    sampling expression in its MergeTree key, which is uncommon, so the
    sampled path is ``ORDER BY rand() LIMIT n`` and is not repeatable.
    """

    host: str | None = None
    port: int | None = None
    database: str | None = None
    user: str | None = None
    secure: bool | None = None
    databases: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as a database.
    dev: str | None = None
    dev_database: str | None = None
    #: Where this project's models build in production (#1462), spelled as a
    #: database. Not a source allowlist: dex reads only its catalog metadata (names,
    #: row counts, bytes), never its rows, and never builds there. See
    #: ``connect.prod_target_scope``.
    prod: str | None = None
    deployment: str = "self_hosted"
    compute_unit_price_usd: float | None = None
    max_full_profile_bytes: int | None = None

    @model_validator(mode="after")
    def _check_deployment(self) -> ClickHouseTarget:
        allowed = ("self_hosted", "cloud")
        if self.deployment not in allowed:
            raise ValueError(
                f"clickhouse.deployment must be one of {', '.join(allowed)}, "
                f"got '{self.deployment}'"
            )
        # Refused rather than ignored: a price per compute unit under a
        # paradigm that counts seconds would read as a configured dollar
        # translation and produce none, which is the accepted-and-ignored
        # shape this codebase refuses everywhere else.
        if self.deployment == "self_hosted" and self.compute_unit_price_usd is not None:
            raise ValueError(
                "clickhouse.compute_unit_price_usd applies to "
                "deployment: cloud, which bills compute-unit-hours. A "
                "self-hosted server bills no currency, so dex guards it in "
                "database-seconds and would never spend this number. Remove "
                "it, or set deployment: cloud"
            )
        return self

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> ClickHouseTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = "dev_database" in self.model_fields_set
        if dev_set and alias_set:
            raise ValueError(
                "clickhouse.dev and clickhouse.dev_database cannot both be set; "
                "keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("clickhouse", self.dev)
            object.__setattr__(self, "dev_database", self.dev)
        elif self.dev_database is not None:
            stripped = self.dev_database.strip() if self.dev_database else None
            object.__setattr__(self, "dev", stripped)
        self.prod = check_prod("clickhouse", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = "dev_database" in self.model_fields_set
        if name == "dev_database" and not (
            "dev" in self.model_fields_set and not has_alias
        ):
            object.__setattr__(self, "dev", value)
        elif name == "dev":
            object.__setattr__(self, "dev_database", value)


#: The host suffix every Starburst Galaxy cluster is reached under. Matched only
#: to refuse a ``self_hosted`` declaration that points at one; the deployment
#: itself is always declared, never sniffed from the host.
GALAXY_HOST_SUFFIX = ".galaxy.starburst.io"


class TrinoTarget(BaseModel):
    """Non-secret Trino connection target. Credentials are never here: auth is
    discovered at runtime by connect.py (TRINO_URL, the TRINO_* environment,
    this committed target plus TRINO_PASSWORD or TRINO_JWT_TOKEN, or a dbt
    profile), and passwords and tokens are never written or logged.

    Trino relations are three-part, ``catalog.schema.table``, and one cluster
    serves many catalogs of different kinds (memory, iceberg, a federated
    postgresql), so ``catalogs`` is the source allowlist with entries
    ``catalog`` or ``catalog.schema``; empty means every catalog the identity
    can see except ``system``. dex never sets a session catalog or schema.
    ``dev`` is where dbt dev builds write (#1541), spelled as ``catalog.schema``;
    ``dev_catalog``/``dev_schema`` are accepted as aliases. Reads and writes
    never share a schema. dbt creates the schema but never the catalog, so
    the dev catalog must already exist and be writable.

    ``deployment`` declares which Trino this is, and is a cost decision rather
    than a connection one. ``self_hosted`` (Trino, Starburst Enterprise, Trino
    on EMR) bills no currency, so dex guards it as cluster-seconds
    (``db_load``). ``galaxy`` is Starburst Galaxy, which bills credits per
    worker-hour of cluster uptime; it is accepted here so the configuration is
    already in its final shape, and refused by name until its uptime model
    exists. ``credit_price_usd`` is Galaxy's optional dollar translation and is
    refused under ``self_hosted``, where it would otherwise be accepted and
    ignored.

    ``max_full_profile_bytes`` opts large tables into sampled profiling
    (``TABLESAMPLE BERNOULLI``), measured against the plan's own byte estimate.
    BERNOULLI still reads every split, so it saves CPU rather than the scan.
    """

    host: str | None = None
    port: int | None = None
    user: str | None = None
    http_scheme: str | None = None
    catalogs: list[str] = Field(default_factory=list)
    #: Where this project's models build in dev (#1541), spelled as ``catalog.schema``.
    dev: str | None = None
    dev_catalog: str | None = None
    dev_schema: str | None = None
    #: Where this project's models build in production (#1462), spelled as
    #: ``catalog.schema``. Not a source allowlist: dex reads only its catalog
    #: metadata (names, row counts, bytes), never its rows, and never builds there.
    #: See ``connect.prod_target_scope``.
    prod: str | None = None
    deployment: str = "self_hosted"
    credit_price_usd: float | None = None
    max_full_profile_bytes: int | None = None

    @model_validator(mode="after")
    def _check_deployment(self) -> TrinoTarget:
        allowed = ("self_hosted", "galaxy")
        if self.deployment not in allowed:
            raise ValueError(
                f"trino.deployment must be one of {', '.join(allowed)}, "
                f"got '{self.deployment}'"
            )
        if self.http_scheme is not None and self.http_scheme not in ("http", "https"):
            raise ValueError(
                f"trino.http_scheme must be http or https, got '{self.http_scheme}'"
            )
        if self.deployment == "self_hosted":
            if self.credit_price_usd is not None:
                raise ValueError(
                    "trino.credit_price_usd applies to deployment: galaxy, which "
                    "bills credits. A self-hosted cluster bills no currency, so "
                    "dex guards it in cluster-seconds and would never spend this "
                    "number. Remove it, or set deployment: galaxy"
                )
            if self.host and self.host.strip().lower().rstrip(".").endswith(
                GALAXY_HOST_SUFFIX
            ):
                raise ValueError(
                    f"trino.host '{self.host}' is a Starburst Galaxy cluster, but "
                    "trino.deployment is 'self_hosted'. Galaxy bills cluster "
                    "uptime, which a self-hosted declaration would never count; "
                    "set deployment: galaxy"
                )
        return self

    @model_validator(mode="after")
    def _check_dev_and_prod(self) -> TrinoTarget:
        dev_set = "dev" in self.model_fields_set
        alias_set = (
            "dev_catalog" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if dev_set and alias_set:
            raise ValueError(
                "trino.dev and trino.dev_catalog/dev_schema cannot both be set; "
                "keep whichever you prefer and remove the other"
            )
        if self.dev is not None:
            self.dev = check_dev("trino", self.dev)
            cat, schema = self.dev.split(".", 1)
            object.__setattr__(self, "dev_catalog", cat)
            object.__setattr__(self, "dev_schema", schema)
        elif self.dev_catalog and self.dev_schema:
            object.__setattr__(self, "dev", f"{self.dev_catalog}.{self.dev_schema}")
        self.prod = check_prod("trino", self.prod, self.dev)
        return self

    def __setattr__(self, name: str, value: Any) -> None:
        super().__setattr__(name, value)
        has_alias = (
            "dev_catalog" in self.model_fields_set
            or "dev_schema" in self.model_fields_set
        )
        if (
            name in ("dev_catalog", "dev_schema")
            and not ("dev" in self.model_fields_set and not has_alias)
            and self.dev_catalog
            and self.dev_schema
        ):
            object.__setattr__(self, "dev", f"{self.dev_catalog}.{self.dev_schema}")
        elif name == "dev" and isinstance(value, str) and "." in value:
            cat, sc = value.split(".", 1)
            object.__setattr__(self, "dev_catalog", cat)
            object.__setattr__(self, "dev_schema", sc)


class MotherDuckMirror(BaseModel):
    """Where ``dex mirror`` writes its local copy (#1793): a path relative to
    the repository root, named ``<database>.duckdb`` so the copy's three-part
    identifiers match the live database's. That it resolves inside the
    repository, symlinks included, is checked when the mirror is written,
    since only then is the root known."""

    path: str


class MotherDuckTarget(BaseModel):
    """Non-secret MotherDuck connection target (#822). The token is never here:
    it is read from ``MOTHERDUCK_TOKEN`` or ``motherduck_token`` in the
    environment, and Dex refuses before opening anything when neither is set,
    because the extension would otherwise start an interactive browser login.

    ``database`` is one database, or a share attached to the workspace under
    an alias, spelled as a plain identifier: nothing here can add a connection
    option. ``schemas`` is the source allowlist inside it. ``dev`` is the
    schema dbt builds into on MotherDuck (#1816).
    ``instance`` is the size of the instance Dex's token runs on (the
    read-scaling size for a read-scaling token), declared because a
    read-scaling token cannot discover it; it decides how a command is priced.
    ``read_from`` is where ``explore`` and ``maintain`` read: ``live`` (the
    default) is MotherDuck, priced; ``mirror`` is the local copy, free and as
    old as its last refresh. dbt builds on MotherDuck under either, and a read
    of the dev schema (``--target dev``) is always live.
    """

    database: str
    schemas: list[str] = Field(default_factory=list)
    #: The schema dbt builds into on MotherDuck (#1816).
    dev: str | None = "dbt_dev"
    #: Where the project's models build in production on MotherDuck (#1462).
    #: Catalog metadata only, never rows, never a build.
    prod: str | None = None
    instance: str = "pulse"
    cooldown_seconds: int | None = None
    compute_unit_price_usd: float | None = None
    memory_limit: str = "2GB"
    threads: int = 4
    mirror: MotherDuckMirror | None = None
    read_from: Literal["live", "mirror"] = "live"

    @model_validator(mode="after")
    def _check_target(self) -> MotherDuckTarget:
        from .motherduck_pricing import COOLDOWN_RANGE, DATABASE_NAME, INSTANCES

        database = self.database.strip()
        if not DATABASE_NAME.fullmatch(database):
            raise ValueError(
                "motherduck.database is a plain identifier: the name of one "
                "database, or the alias a share is attached under. It never "
                "carries md:, a share URL, or connection options"
            )
        self.database = database
        for schema in self.schemas:
            if not DATABASE_NAME.fullmatch(schema.strip()):
                raise ValueError(
                    f"motherduck.schemas entries are plain schema names, got '{schema}'"
                )
        self.schemas = [schema.strip() for schema in self.schemas]
        if self.instance not in INSTANCES:
            raise ValueError(
                f"motherduck.instance must be one of {', '.join(INSTANCES)}, "
                f"got '{self.instance}'"
            )
        if self.cooldown_seconds is not None:
            if self.instance == "pulse":
                raise ValueError(
                    "motherduck.cooldown_seconds does not apply to a pulse "
                    "instance, which bills per query and has no cooldown. "
                    "Remove it, or set the instance size the token runs on"
                )
            low, high = COOLDOWN_RANGE
            if not low <= self.cooldown_seconds <= high:
                raise ValueError(
                    f"motherduck.cooldown_seconds is between {low} and {high}, "
                    f"got {self.cooldown_seconds}"
                )
        self.dev = check_dev("motherduck", self.dev)
        self.prod = check_prod("motherduck", self.prod, self.dev)
        if self.mirror is not None:
            raw = self.mirror.path.strip()
            pure = PurePosixPath(raw.replace("\\", "/"))
            if not raw or pure.is_absolute() or re.match(r"^[A-Za-z]:", raw):
                raise ValueError(
                    "motherduck.mirror.path is relative to the repository root"
                )
            if pure.name != f"{self.database}.duckdb":
                raise ValueError(
                    f"motherduck.mirror.path is named {self.database}.duckdb, so "
                    "the copy's identifiers match the live database's, got "
                    f"'{pure.name}'"
                )
        return self

    @property
    def mirror_relative(self) -> str:
        """The mirror's path relative to the repository root."""

        if self.mirror is not None:
            return self.mirror.path.strip()
        return f".dex/mirror/{self.database}.duckdb"


class QueryLimits(BaseModel):
    """Hard bounds on `explore query` results, enforced in the engine.

    The caps protect agent context from token blowups: an oversized result is
    truncated with an explicit note rather than trusted to agent frugality.

    ``max_rows`` and ``max_cell_chars`` bound one statement. ``max_payload_bytes``
    bounds the whole call, because a call answering several statements can flood
    context with results that are each individually small; the budget is spent in
    statement order and what one statement leaves unspent the next may use.
    ``max_statements`` bounds how many a single call may carry at all.
    """

    max_rows: int = 50
    max_cell_chars: int = 256
    max_payload_bytes: int = 16384
    max_statements: int = 10
    timeout_seconds: float = 30.0


class ClusterLimits(BaseModel):
    """Bounds on `explore cluster`, enforced in the engine.

    Clustering must never load a giant table into anything: only a bounded
    sample of the feature columns is pulled into the engine process for
    scikit-learn, and only aggregates (cluster sizes and centroids) cross the
    stdout boundary. ``sample_rows`` caps how many rows the sample query fetches;
    the sample clause the engine emits is dialect-aware (TABLESAMPLE / SAMPLE /
    USING SAMPLE) so a metered warehouse scans a fraction, not the whole table.
    ``min_rows`` refuses clustering a sample too small to be meaningful.
    ``k_min``/``k_max`` bound the silhouette sweep when ``-k`` is not given;
    ``silhouette_sample`` caps the (quadratic) silhouette computation.
    ``max_features`` bounds the feature width. ``random_state`` fixes the
    scikit-learn seed, and ``sample_seed`` fixes the sample draw: both are
    needed for a reproducible run, because re-drawing the sample changes the
    answer (a different draw can change the chosen k, not just the rounding).
    Only some dialects can seed a sample; where the engine cannot, the envelope
    says the result is not reproducible rather than implying it is. Set
    ``sample_seed`` to null for a fresh draw per run.
    """

    sample_rows: int = 20000
    min_rows: int = 50
    k_min: int = 2
    k_max: int = 8
    silhouette_sample: int = 5000
    max_features: int = 20
    random_state: int = 0
    sample_seed: int | None = 0
    timeout_seconds: float = 60.0


class AcknowledgedFinding(BaseModel):
    """One maintain finding a person has reviewed and accepts as intended (#646).

    ``finding_id`` is the match. ``code`` and ``identifier`` say in a diff what it
    is, and are held to the finding it names. ``measured`` is the finding's share
    when it was acknowledged: the finding returns once the share has moved by more
    than ``tolerance``, or by more than ``maintain.acknowledged_tolerance`` where
    the entry sets none. Only a finding with such a share can be acknowledged
    (:mod:`.maintain.acknowledgeable`).
    """

    finding_id: str
    code: str
    identifier: str
    reason: str
    measured: float = Field(allow_inf_nan=False)
    tolerance: float | None = Field(default=None, ge=0, le=1)

    @field_validator("finding_id", "code", "identifier", "reason")
    @classmethod
    def _check_text(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("must not be empty")
        return value

    @model_validator(mode="after")
    def _check_code(self) -> AcknowledgedFinding:
        why = refusal(self.code)
        if why is not None:
            raise ValueError(
                f"'{self.code}' cannot be acknowledged: {why}. The codes that can "
                f"be are {', '.join(sorted(MEASURES))}"
            )
        if self.code not in UNBOUNDED and abs(self.measured) > 1:
            raise ValueError(
                f"measured is a share, the finding's data.{MEASURES[self.code]}: "
                f"write 0.92 for 92%, not {self.measured:g}"
            )
        return self


class MaintainConfig(BaseModel):
    """Tuning for `maintain`'s detectors.

    ``grain_min_rows``: below this row count, a lost-uniqueness finding
    (``key_lost_uniqueness`` / ``declared_grain_not_unique``) or a
    ``fully_null_column`` finding is damped to ``low`` rather than reported
    at ``high`` (issue #280 and issue #778). A handful of rows is exactly the
    shape where losing uniqueness means the least: a 4-row table with a
    boolean column "loses" a uniqueness it never meaningfully had once a
    fifth row repeats a value. The finding is never dropped, only downgraded,
    and the damping is named in the finding's own `data` so nothing about
    the run is silent.

    ``acknowledged_findings``: findings a person accepts as intended, reported
    apart with their reason (#646). ``acknowledged_tolerance``: how far such a
    finding's share may move, either way, before it is reported again.
    """

    grain_min_rows: int = 100
    acknowledged_tolerance: float = Field(default=DEFAULT_TOLERANCE, ge=0, le=1)
    acknowledged_findings: list[AcknowledgedFinding] = Field(default_factory=list)

    @field_validator("acknowledged_findings")
    @classmethod
    def _check_distinct(
        cls, entries: list[AcknowledgedFinding]
    ) -> list[AcknowledgedFinding]:
        ids = [entry.finding_id for entry in entries]
        if repeated := sorted({i for i in ids if ids.count(i) > 1}):
            raise ValueError(f"{', '.join(repeated)} is acknowledged more than once")
        return entries


class PIIOverride(BaseModel):
    """One reviewed column, or a reviewed *class* of structurally identical
    columns, the team has decided is not PII.

    Two mutually exclusive shapes:

    - Exact (default): ``column`` is fully qualified (the cache's
      connector-normalized identifier plus the column name, e.g.
      ``MY_DB.PUBLIC.REGION.R_NAME``) so the override can never silently widen
      to a same-named column elsewhere. This is a per-column human decision.
    - Pattern (opt-in): ``column_name`` + ``scope`` clears every column named
      ``column_name`` on any table whose fully-qualified identifier matches
      the ``scope`` glob (``*`` wildcards, case-insensitive). For the
      Firestore/Mongo/DynamoDB-export case, where the same structurally
      identical column exists by construction on every entity's table in
      every environment mirror, so the exact form would otherwise cost one
      entry per table per environment for a single human decision.

    Either shape lives in the committed config, so the decision stays
    reviewable in git and durable across re-profiles.
    """

    column: str | None = None
    column_name: str | None = None
    scope: str | None = None
    reason: str | None = None

    @model_validator(mode="after")
    def _check_shape(self) -> PIIOverride:
        is_exact = self.column is not None
        is_pattern = self.column_name is not None or self.scope is not None
        if is_exact and is_pattern:
            raise ValueError(
                "pii_overrides entry must be either 'column' (exact) or "
                "'column_name' + 'scope' (pattern), not both"
            )
        if not is_exact and not is_pattern:
            raise ValueError(
                "pii_overrides entry needs either 'column' (exact) or "
                "'column_name' + 'scope' (pattern)"
            )
        if is_pattern and (self.column_name is None or self.scope is None):
            raise ValueError(
                "pattern-form pii_overrides entry needs both 'column_name' and 'scope'"
            )
        return self


class PIIOverrideMatcher:
    """Resolves ``pii_overrides`` against a fully-qualified ``identifier.column``
    path. Exact entries match verbatim; pattern entries (``column_name`` +
    ``scope``) match any column of that name in any dataset whose identifier
    matches the ``scope`` glob. Duck-types the exact-match set every call site
    already used (``path in matcher``, ``if not matcher``), so pattern support
    needs no change at the match sites in ``explore/profile.py`` or
    ``maintain/reconcile.py``."""

    def __init__(self, overrides: list[PIIOverride]):
        self._exact = {
            entry.column.strip().lower() for entry in overrides if entry.column
        }
        self._patterns = [
            (entry.column_name.strip().lower(), entry.scope.strip().lower())
            for entry in overrides
            if entry.column_name
        ]

    def __contains__(self, path: str) -> bool:
        path = path.strip().lower()
        if path in self._exact:
            return True
        table, _, column = path.rpartition(".")
        return any(
            column == name and fnmatch.fnmatchcase(table, scope)
            for name, scope in self._patterns
        )

    def __bool__(self) -> bool:
        return bool(self._exact or self._patterns)


def pii_override_paths(overrides: list[PIIOverride]) -> PIIOverrideMatcher:
    """The form the engine matches columns against: lowered exact paths plus
    any pattern entries, case-insensitive because the connectors disagree
    about identifier case (same rationale as ``scope_within``), and a case
    mismatch must never re-block a reviewed column."""

    return PIIOverrideMatcher(overrides)


class BlobOverride(BaseModel):
    """One reviewed blob-type column a human wants profiled despite the default
    exclusion (see ``adapters.base.is_blob_type``). ``column`` is fully
    qualified, same shape and rationale as :class:`PIIOverride`: a per-column
    human decision, durable and reviewable in git, never a wildcard."""

    column: str
    reason: str | None = None


def blob_override_paths(overrides: list[BlobOverride]) -> set[str]:
    """Lowered fully-qualified column paths a human has opted back into
    profiling despite being blob-typed. Same matching rules as
    ``pii_override_paths``."""

    return {entry.column.strip().lower() for entry in overrides}


class EntityAffixes(BaseModel):
    """Table-name prefixes and suffixes entity matching strips as a
    lower-confidence fallback, tried only once an exact entity-name match
    fails (see ``explore.relationships._match_parent``).

    These are the default output of CDC history modes, landing-zone
    conventions (``_data``/``_raw``/``_stg``), and layered-warehouse naming
    (``stg_``/``dim_``/``fct_``), not exotic house choices, but house
    conventions still vary enough that the list is overridable. Deliberately
    small by default: an ordered set covers the common cases without turning
    entity matching into a grab-bag of guesses. A trailing version marker
    (``_v2``, ``_v3``, ...) is always stripped and is not part of this list,
    since it is a structural convention rather than a house-specific word.
    """

    prefixes: list[str] = Field(
        default_factory=lambda: [
            "stg",
            "src",
            "raw",
            "dim",
            "fct",
            "fact",
            "int",
            "base",
        ]
    )
    suffixes: list[str] = Field(
        default_factory=lambda: ["history", "data", "raw", "snapshot", "current"]
    )


class ConventionWarnings(BaseModel):
    """Which house conventions ``transform plan`` reads out of the project's own
    models, and warns when an authored model breaks.

    These are the only warnings dex raises on a style judgment rather than on a
    fact, which is why they are the only ones a project can switch off. Each
    fires only where the project's own precedent is unambiguous (see
    ``transform.conventions``), so leaving them on costs a repo with no
    consistent convention nothing; turning one off is for a house that has a
    convention and has decided it is not this one.

    ``resolved_keys``: an authored model exposes a raw foreign key where its
    siblings all resolve the equivalent key to a descriptive attribute.
    """

    resolved_keys: bool = True


class DeclarationsConfig(BaseModel):
    """What a declaration renders into a model's YAML beyond the facts it states.

    ``render_tests``: whether a declaration also renders Dex's generated tests
    (#1449), the ones that check a declared fact dbt's ``unique``, ``not_null``
    and ``relationships`` cannot (a composite grain, a population filter, ...).
    Those three built-ins always render and are not governed here. Off by
    default, because a generated test runs in the project's production runs,
    which dex does not run and whose cost the project pays; each turns on by
    default only once its false-positive rate has been measured on real
    projects. ``true`` turns on every kind this release renders, a later
    release's new kinds included. A list turns on the kinds it names, by test
    name (``dex_unique_combination``) or by cadence tag (``dex_every_run``,
    ``dex_scheduled``), so a project can start with the cheap ones or pin the
    kinds it reviewed. A name this release does not render is reported by
    ``config validate`` and turns nothing on. Turning the switch off renders no
    new generated test and removes none already in the YAML.
    """

    render_tests: bool | list[str] = False

    @field_validator("render_tests", mode="before")
    @classmethod
    def _check_render_tests(cls, value: Any) -> Any:
        if isinstance(value, bool):
            return value
        if not isinstance(value, list) or not all(isinstance(e, str) for e in value):
            raise ValueError(
                "is true, false, or a list naming generated tests and cadences "
                "(dex_every_run, dex_scheduled)"
            )
        if any(not entry.strip() for entry in value):
            raise ValueError(
                "lists an empty name; each entry names a generated test or a "
                "cadence (dex_every_run, dex_scheduled)"
            )
        repeated = sorted({entry for entry in value if value.count(entry) > 1})
        if repeated:
            raise ValueError(f"lists {', '.join(repeated)} more than once")
        return value


MONITOR_VENDORS = ("elementary",)


class MonitorsConfig(BaseModel):
    """Which observability vendor's monitors a declaration also writes.

    ``vendor``: unset by default, so a plan writes no monitor and a project that
    sets nothing sees no change. ``elementary`` writes the Elementary dbt
    package's own tests from a model's declaration, in the same YAML entry and
    the same plan as the declaration: a column declared with role ``time``
    becomes the ``timestamp_column`` of ``elementary.volume_anomalies`` and
    ``elementary.freshness_anomalies``. A monitor is written only where the
    package is installed (or the same plan adds it) and where the repository's
    ``dbt_project.yml`` shows the package enabled on ``dbt_prod_target``; where
    it is disabled there, or that cannot be read, nothing is written and the
    plan says which. Dex chooses no training setting (sensitivity,
    ``days_back``, seasonality): each stays the package's default. Unsetting it
    writes no new monitor and removes none already in the YAML.
    """

    vendor: str | None = None

    @field_validator("vendor", mode="before")
    @classmethod
    def _check_vendor(cls, value: Any) -> Any:
        if value is None:
            return None
        if not isinstance(value, str) or value.strip() not in MONITOR_VENDORS:
            raise ValueError(
                f"monitors.vendor must be one of {', '.join(MONITOR_VENDORS)}"
            )
        return value.strip()


#: The orchestrators an ``orchestration:`` block can name. The skill wrappers
#: read ``orchestration.vendor`` before the engine is installed, to select the
#: matching extra, and a test holds their spelling to this one.
ORCHESTRATION_VENDORS = ("dagster",)

#: The longest ``orchestration.deadline_lead``, exclusive. Dagster refuses a
#: freshness window longer than the smallest interval between a deadline's
#: ticks, which is a day for any daily or weekday deadline, and it refuses it
#: when the code location loads, in production. Refused here instead.
DEADLINE_LEAD_LIMIT_SECONDS = 86400

#: Where an orchestration project cannot live: the repository root (every
#: edit confined to the folder would be confined to nothing) and the folders
#: dex and git keep their own state in.
_ORCHESTRATION_PATHS_REFUSED = (DEX_DIR, ".git")

#: An environment variable's name, as ``orchestration.instance.token_env``
#: writes it: upper case, digits and underscores, not starting with a digit.
_ENV_NAME = re.compile(r"[A-Z_][A-Z0-9_]{0,127}")
#: A part of such a name, between underscores, that reads as a key rather than
#: a word: long and holding a digit, as an AWS access key id does.
_KEY_LIKE_PART = re.compile(r"(?=[A-Z0-9]*[0-9])[A-Z0-9]{16,}")


def is_env_name(value: Any) -> bool:
    """Whether ``value`` is an environment variable's name as
    ``orchestration.instance.token_env`` takes one: upper case, digits and
    underscores, with no part that reads as a key. The one rule the schema
    refuses by and the config editor shows by, so a value one accepts is never
    one the other withholds, and a token is never shown."""

    if not isinstance(value, str) or not _ENV_NAME.fullmatch(value.strip()):
        return False
    return not any(_KEY_LIKE_PART.fullmatch(p) for p in value.strip().split("_"))


def _orchestration_duration(setting: str, value: Any) -> str:
    """``value`` in the declarations' duration grammar, normalized to the
    largest unit that divides it, or a refusal naming ``setting``."""

    if not isinstance(value, str):
        raise ValueError(
            f"{setting} is a whole number and a unit, s, m, h, d or w, written as "
            "text (for example '2h')"
        )
    try:
        return normalized_lag(lag_seconds(value))
    except ValueError as exc:
        raise ValueError(
            f"{setting}: {str(exc).replace('max_lag', 'the duration')}"
        ) from exc


class OrchestrationSchedule(BaseModel):
    """A cron and the IANA time zone it ticks in.

    ``orchestration.default_schedule`` is what a model with nothing declared
    about when it must be current is scheduled on. ``cron`` is five fields
    (``exmergo_dex_core.cron``); ``tz`` is an IANA zone name, read as the
    declarations read a deadline's ``timezone``, so ``Europe/Rome`` loads and
    ``CET+1`` does not.
    """

    # Built directly by a host, a refused value would otherwise be rendered in
    # the ValidationError's text; ``DexConfig`` sets the same for the file.
    model_config = ConfigDict(hide_input_in_errors=True)

    cron: str = "0 5 * * *"
    tz: str = "UTC"

    @field_validator("cron", mode="before")
    @classmethod
    def _check_cron(cls, value: Any) -> str:
        return valid_cron("orchestration.default_schedule.cron", value)

    @field_validator("tz", mode="before")
    @classmethod
    def _check_tz(cls, value: Any) -> str:
        try:
            return valid_timezone(value)
        except ValueError as exc:
            raise ValueError(f"orchestration.default_schedule.tz: {exc}") from exc


class OrchestrationInstance(BaseModel):
    """The orchestrator instance whose run history ``maintain`` reads.

    ``url`` is its API, an http or https URL with no user, password, query
    string or fragment, since this file is committed. ``token_env`` names the
    environment variable the token is read from at run time. It is a name, not
    a token: written in upper case, digits and underscores, and refused as
    credential-like where it reads as a token or a key, without echoing it.
    Both unset means no instance is read.
    """

    # Built directly by a host, a refused value would otherwise be rendered in
    # the ValidationError's text; ``DexConfig`` sets the same for the file.
    model_config = ConfigDict(hide_input_in_errors=True)

    url: str | None = None
    token_env: str | None = None

    @field_validator("url", mode="before")
    @classmethod
    def _check_url(cls, value: Any) -> Any:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("orchestration.instance.url is a URL written as text")
        _check_api_url(
            "orchestration.instance.url",
            value.strip(),
            example="http://localhost:3000/graphql",
            where_read=(
                "The token is read from the environment variable "
                "orchestration.instance.token_env names"
            ),
        )
        return value.strip()

    @field_validator("token_env", mode="before")
    @classmethod
    def _check_token_env(cls, value: Any) -> Any:
        # No message carries the value: one that is not a name may be the
        # token itself. Each opens with the setting in backticks, because the
        # envelope masks the word after `token_env:` as a token's value, and
        # these words are the reason, not a value.
        if value is None:
            return None
        if not isinstance(value, str) or not _ENV_NAME.fullmatch(value.strip()):
            raise ValueError(
                "`orchestration.instance.token_env` names an environment variable "
                "in upper case, digits and underscores (for example "
                "`DAGSTER_CLOUD_API_TOKEN`). What is written there is not one, and "
                "may be a credential; this file is committed, so set the token in "
                "the environment and name the variable here"
            )
        name = value.strip()
        if any(_KEY_LIKE_PART.fullmatch(part) for part in name.split("_")):
            raise ValueError(
                "`orchestration.instance.token_env` reads as a credential rather "
                "than an environment variable's name, and this file is committed; "
                "set the token in the environment and name the variable here"
            )
        return name


class OrchestrationObservation(BaseModel):
    """How often an observed source is probed. ``minimum_interval`` is a
    duration in the declarations' grammar; the probes a day are a day divided
    by it, which is what a plan prices."""

    # Built directly by a host, a refused value would otherwise be rendered in
    # the ValidationError's text; ``DexConfig`` sets the same for the file.
    model_config = ConfigDict(hide_input_in_errors=True)

    enabled: bool = True
    minimum_interval: str = "15m"

    @field_validator("minimum_interval", mode="before")
    @classmethod
    def _check_interval(cls, value: Any) -> str:
        return _orchestration_duration(
            "orchestration.observation.minimum_interval", value
        )

    @property
    def minimum_interval_seconds(self) -> int:
        return lag_seconds(self.minimum_interval)


#: How many dbt runs may write to a connector's warehouse at once, where the
#: warehouse itself sets the number: a DuckDB file takes one writer. A connector
#: not listed takes as many as its warehouse queues, and a project may cap that
#: with ``orchestration.pool.limit``. Read without a connection, so an
#: orchestrator's code location derives its pool at load (#1753).
CONNECTOR_WRITER_LIMITS: dict[str, int] = {"duckdb": 1}


#: A concurrency pool's name, as the orchestrator's command line takes it and a
#: refusal prints it back in the command that sets the pool's limit: nothing a
#: shell reads as more than text, and nothing that ends the refusal's bracket.
POOL_NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:/\-]{0,127}")


class OrchestrationPool(BaseModel):
    """The orchestrator's concurrency pool the project's dbt runs join.

    ``name`` is the pool's name, ``dex/<connector>`` where it is left out.
    ``limit`` is how many of the pool's runs may run dbt at once; unset, the
    connector's own writer limit applies (one on DuckDB), else none. The limit
    is held on the orchestrator's instance; the Dex component refuses to run
    dbt where the instance holds none, or a larger one.
    """

    # Built directly by a host, a refused value would otherwise be rendered in
    # the ValidationError's text; ``DexConfig`` sets the same for the file.
    model_config = ConfigDict(hide_input_in_errors=True)

    name: str | None = None
    limit: int | None = None

    @field_validator("name", mode="before")
    @classmethod
    def _check_name(cls, value: Any) -> Any:
        if value is None:
            return None
        if not isinstance(value, str) or not value.strip():
            raise ValueError(
                "orchestration.pool.name is the pool's name written as text, "
                "such as 'dex/warehouse'; leave it out for dex/<connector>"
            )
        name = value.strip()
        if not POOL_NAME.fullmatch(name):
            raise ValueError(
                "orchestration.pool.name is typed on the command line that sets "
                "the pool's limit, so write it as one word of at most 128 "
                "characters, letters, digits and any of _ . : / - , beginning "
                "with a letter, a digit or _, such as 'dex/warehouse'"
            )
        return name

    @field_validator("limit", mode="before")
    @classmethod
    def _check_limit(cls, value: Any) -> Any:
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(
                "orchestration.pool.limit is how many dbt runs may run at once, a "
                "whole number of at least 1; leave it out for no limit"
            )
        return value


class OrchestrationConfig(BaseModel):
    """Where the project's orchestration lives, and the defaults it is derived
    with.

    ``vendor``: unset by default, which is orchestration off; ``dagster`` is
    the one orchestrator. ``path`` is the orchestration project's folder,
    relative to the repository and inside it. ``default_schedule`` schedules a
    model nothing declares a deadline or a lag for. ``deadline_lead`` is how
    long before a declared deadline its build is triggered, under a day.
    ``lag_margin`` is the room a capture lag's cadence leaves for a run's
    delay: the target is that the largest gap between its ticks plus the margin
    is at most the lag (#1723), under a day as the lead is. Where no cadence
    meets it (a 2h lag with the default 2h margin), the planner warns, naming
    the model, and triggers the longest cadence under the lag (every minute for
    a lag of one minute, which no cadence is under), which leaves the policy
    less margin than this one, or none.
    ``scheduled_checks_cron`` is the cron of the ``dex_scheduled_checks`` job
    ``transform plan`` derives into ``dex_schedule.yml`` (#1725), in
    ``default_schedule``'s zone: the job runs the ``dex_scheduled`` tests and the
    monitors every materialization leaves out. ``instance`` is the
    orchestrator's API and the variable its token is read from.
    ``observation`` is how often an observed source is probed.
    ``source_keys`` maps a dbt source (``shop.orders``) to the Dagster asset
    key of what loads it (``fivetran/shop/orders``), so lineage runs from the
    ingestion asset into the dbt assets (#1747). ``pool`` is the concurrency
    pool the dbt runs join, and its limit (#1753).

    The block holds no store. What dex runs inside an orchestrator run (its
    checks and probes, which go through the cost gate) spends through the
    repository's own store, the one ``cache.backend`` selects, so in
    development, where every run is a process on one machine, that work counts
    against the same cumulative ceiling as the agent session that started it
    (the store's ``lock_scope`` says how far that holds). A ``dbt build`` the
    orchestrator runs directly does not pass through dex's gate and is not in
    its ledger. Production has no session
    to bound: there the per-command ceiling and a schedule priced on the plan
    bound the spend.
    """

    # Built directly by a host, a refused value would otherwise be rendered in
    # the ValidationError's text; ``DexConfig`` sets the same for the file.
    model_config = ConfigDict(hide_input_in_errors=True)

    vendor: str | None = None
    path: str = "orchestration"
    default_schedule: OrchestrationSchedule = Field(
        default_factory=OrchestrationSchedule
    )
    deadline_lead: str = "2h"
    lag_margin: str = "2h"
    scheduled_checks_cron: str = "0 3 * * *"
    instance: OrchestrationInstance = Field(default_factory=OrchestrationInstance)
    observation: OrchestrationObservation = Field(
        default_factory=OrchestrationObservation
    )
    pool: OrchestrationPool = Field(default_factory=OrchestrationPool)
    source_keys: dict[str, tuple[str, ...]] = Field(default_factory=dict)

    @field_validator("source_keys", mode="before")
    @classmethod
    def _check_source_keys(cls, value: Any) -> dict[str, tuple[str, ...]]:
        from .orchestration_source_keys import parse_mapping

        return parse_mapping(value)

    @field_validator("vendor", mode="before")
    @classmethod
    def _check_vendor(cls, value: Any) -> Any:
        if value is None:
            return None
        # Case-insensitive, as `semantic.vendor` is and as the skill wrappers
        # read it to pick the extra: a spelling that selects the extra loads.
        name = value.strip().lower() if isinstance(value, str) else None
        if name not in ORCHESTRATION_VENDORS:
            raise ValueError(
                "orchestration.vendor must be one of "
                f"{', '.join(ORCHESTRATION_VENDORS)}, or unset for no orchestration"
            )
        return name

    @field_validator("path", mode="before")
    @classmethod
    def _check_path(cls, value: Any) -> str:
        if not isinstance(value, str):
            raise ValueError("orchestration.path is a folder written as text")
        path = _repository_relative("orchestration.path", value.strip().rstrip("/"))
        if not path.parts:
            raise ValueError(
                "orchestration.path names the repository root; name the folder the "
                "orchestration project lives in, such as 'orchestration'"
            )
        # Case folded: on a case-insensitive filesystem (macOS and Windows by
        # default) `.GIT/hooks` is git's own hooks folder.
        refused = next(
            (
                name
                for name in _ORCHESTRATION_PATHS_REFUSED
                if path.parts[0].casefold() == name.casefold()
            ),
            None,
        )
        if refused is not None:
            raise ValueError(
                f"orchestration.path: '{path}' is inside {refused}/, which "
                "holds dex's or git's own state; name a folder of the repository's own"
            )
        return str(path)

    @field_validator("deadline_lead", mode="before")
    @classmethod
    def _check_lead(cls, value: Any) -> str:
        lead = _orchestration_duration("orchestration.deadline_lead", value)
        if lag_seconds(lead) >= DEADLINE_LEAD_LIMIT_SECONDS:
            raise ValueError(
                f"orchestration.deadline_lead: {value.strip()} is a day or more. "
                "Dagster refuses a freshness window longer than the time between "
                "a daily deadline's ticks, when the code location loads in "
                "production; write a lead under 24h"
            )
        return lead

    @field_validator("lag_margin", mode="before")
    @classmethod
    def _check_margin(cls, value: Any) -> str:
        margin = _orchestration_duration("orchestration.lag_margin", value)
        if lag_seconds(margin) >= DEADLINE_LEAD_LIMIT_SECONDS:
            raise ValueError(
                f"orchestration.lag_margin: {value.strip()} is a day or more. A "
                "capture lag's cadence leaves the margin between its ticks and "
                "the lag, and a margin of a day leaves no cadence a lag of a day "
                "or two could take; write a margin under 24h"
            )
        return margin

    @field_validator("scheduled_checks_cron", mode="before")
    @classmethod
    def _check_checks_cron(cls, value: Any) -> str:
        return valid_cron("orchestration.scheduled_checks_cron", value)

    @property
    def enabled(self) -> bool:
        """Whether the project names an orchestrator at all."""

        return self.vendor is not None

    @property
    def deadline_lead_seconds(self) -> int:
        return lag_seconds(self.deadline_lead)

    @property
    def lag_margin_seconds(self) -> int:
        return lag_seconds(self.lag_margin)


class TransformConfig(BaseModel):
    """Where the project's layers live, for what ``transform plan`` derives.

    ``marts_paths``: the folders, relative to the dbt project directory, whose
    models are marts. A declared mart is the one model a semantic model is
    derived from (issue #499): a staging model's declaration describes a source,
    and a semantic model on it would put an unconformed relation in front of
    every metric. The default is the folder ``transform init`` scaffolds, so a
    project dex created needs nothing here; a house that keeps marts elsewhere
    names its own. A folder covers everything beneath it.

    ``artifacts``: where the dbt invocations Dex runs on the project write
    their artifacts (issue #1014). ``isolated``, the default, is a directory of
    Dex's own per dbt runtime, ``<target-path>/dex/<runtime>``, so a project or
    CI runtime of another dbt version never trips on what Dex's left behind.
    ``shared`` writes the project's own target path for a caller whose other
    tooling reads it there, and refuses one another runtime left incompatible
    rather than writing over it.
    """

    marts_paths: list[str] = Field(default_factory=lambda: ["models/marts"])
    artifacts: Literal["isolated", "shared"] = "isolated"

    @model_validator(mode="after")
    def _check_marts_paths(self) -> TransformConfig:
        normalized: list[str] = []
        for name in self.marts_paths:
            path = PurePosixPath(name.strip())
            if not name.strip() or path.is_absolute() or ".." in path.parts:
                raise ValueError(
                    f"transform.marts_paths: '{name}' has to name a folder inside "
                    "the dbt project, written relative to it"
                )
            normalized.append(str(path))
        self.marts_paths = normalized
        return self


# Which deployments each semantic-layer vendor ships, and the spellings that name
# them. The table exists because `backend:` collapsed vendor and deployment into
# one enum, which only extends while there is exactly one vendor, and there is
# now more than one. `api` and `cloud` are released spellings of `dbt_cloud` and
# stay accepted.
SEMANTIC_DEPLOYMENTS: dict[str, tuple[str, ...]] = {
    "dbt": ("local", "dbt_cloud"),
    # Ossie is an interchange format, not a query service. Its local deployment
    # means "read the native documents in this repository", and there is no
    # hosted one to add later: a hosted Ossie would be some vendor's service
    # speaking its own protocol, which is a different vendor rather than a second
    # deployment of this one.
    "ossie": ("local",),
    # SLayer can also run as a server, and that server is deliberately not a
    # deployment here: dex reads and authors the model files committed to this
    # repository, and a server is a second copy of them that nobody reviews in a
    # pull request. `local` is those files and nothing else.
    "slayer": ("local",),
    # Cube's YAML model files committed here. `local` is a Cube Core the user
    # runs (on this machine by default); `cube_cloud` (#914) is the same files
    # deployed to Cube Cloud, whose catalog `explore semantic` reads from the
    # deployment's compiled `/v1/meta`. Every Cube deployment serves the same
    # REST API, so who executes is a separate axis: dex (render over `/v1/sql`,
    # run through dex's connector) or Cube (`/v1/load`), chosen per deployment
    # by default and per command by `--local` / `--api`. The files stay required
    # under both, since authoring and drift read them.
    "cube": ("local", "cube_cloud"),
    # Databricks Unity Catalog Metric Views. `local` is the Metric View YAML
    # bodies committed here, read statically: a governed query finds the view
    # deployed from a file by its stem (#1362), reads it back from Unity Catalog
    # and holds it to the file before it runs (#1363), and `list --deployed`
    # reads the deployed views on request. `databricks_workspace` (#1364) reads
    # the catalog from Unity Catalog alone, every Metric View the source
    # allowlist holds, with no file needed: the Databricks counterpart of
    # `snowflake_account`, read by `explore` only. Dex still renders and executes
    # the query, and every result says its definition was not checked against a
    # file. dex never writes a deployed view.
    "databricks": ("local", "databricks_workspace"),
    # Snowflake Semantic Views. `local` is the Semantic View YAML documents
    # committed here, read statically; a governed query reads back the view it
    # runs on and holds it to the file, and `list --deployed` reads the views
    # deployed from the files (#1290). `snowflake_account` (#1357) reads the
    # catalog from the account alone, every semantic view the source allowlist
    # holds, with no file needed: the Snowflake counterpart of `dbt_cloud`, read
    # by `explore` only. Dex still renders and executes the query, so only the
    # catalog source changes, and the trust reverses: the deployed definition is
    # the only one, and every result says it was not checked against a file.
    "snowflake": ("local", "snowflake_account"),
}

#: The (vendor, deployment) pairs whose catalog is not the vendor's repository
#: files, so `semantic.<vendor>.<listing>` is optional under them. The files,
#: when configured, keep serving `maintain`, `transform`, `--use-project` and
#: `--local`, as a local dbt project does beside `dbt_cloud`.
SEMANTIC_DEPLOYMENTS_READING_NO_FILES: frozenset[tuple[str, str]] = frozenset(
    {("snowflake", "snowflake_account"), ("databricks", "databricks_workspace")}
)

#: The factory that builds a vendor's own semantic source, for the vendors whose
#: layer is not the transformation project. A table rather than a branch, and
#: this is the mechanism that lets `semantic.vendor: ossie` sit beside
#: `project.format: dbt` without any command learning a vendor name: the engine
#: builds the named source and injects it, and every reader downstream asks for a
#: catalog through the same seam it always did. `dbt` is absent because the
#: configured project already answers for it.
#:
#: The value is a dotted `module:callable` path resolved through
#: :mod:`.semantic_source`, which checks that what comes back can answer a
#: catalog. It deliberately does not go through the project resolver: a semantic
#: source owns no model graph and no write surface, so holding it to the project
#: tiers would make it claim capabilities it does not have.
#:
#: A vendor listed here reads its coordinates from the `SemanticConfig` field
#: named after the vendor (`semantic.ossie` for `ossie`), which is passed through
#: as the source's options verbatim. That convention is what keeps the engine
#: from growing a per-vendor coordinate reader.
SEMANTIC_SOURCE_FACTORIES: dict[str, str] = {
    "ossie": "exmergo_dex_core.ossie.project:build_semantic_layer",
    "slayer": "exmergo_dex_core.slayer.project:build_semantic_layer",
    "cube": "exmergo_dex_core.cube.project:build_semantic_layer",
    "databricks": "exmergo_dex_core.metric_views.project:build_semantic_layer",
    "snowflake": "exmergo_dex_core.semantic_views.project:build_semantic_layer",
}

#: The vendors whose native documents `semantic <vendor> define|update|plan`
#: authors, each as a subcommand of its own name. A subset of
#: `SEMANTIC_SOURCE_FACTORIES` rather than all of it, because a vendor's reader
#: can land before it can be authored: the route validates through the layer's
#: own `SemanticEditTarget.validate_semantic_edits`, and a subcommand registered
#: before the layer implements it would exist only to refuse. The route takes
#: no vendor name of its own; it reads the vendor off the subcommand, and refuses
#: one that is not the configured `semantic.vendor`.
SEMANTIC_DOCUMENT_AUTHORING: tuple[str, ...] = (
    "ossie",
    "slayer",
    "cube",
    "databricks",
    "snowflake",
)
_SEMANTIC_DEPLOYMENT_SPELLINGS: dict[str, str] = {
    "local": "local",
    "dbt_cloud": "dbt_cloud",
    "api": "dbt_cloud",
    "cloud": "dbt_cloud",
    "snowflake_account": "snowflake_account",
    "cube_cloud": "cube_cloud",
    "databricks_workspace": "databricks_workspace",
}


#: The environment variables that beat a ``semantic:`` coordinate at run time,
#: keyed by the field they override. Declared once so the connection that reads
#: them and ``dex config get``, which reports a setting the environment is
#: overriding, cannot disagree about which variable wins.
#:
#: Per vendor, because each vendor's hosted coordinates live in a different
#: place: dbt Cloud's on ``semantic`` itself, Cube's in ``semantic.cube``. Keys
#: are dotted paths under ``semantic.``. Cube's URL is ``DEX_CUBE_URL`` and not
#: ``CUBE_API_URL``, which the ``cube`` CLI already reads as the Cube Cloud
#: console's API base, a different endpoint from a deployment's REST API.
SEMANTIC_ENVIRONMENT_BY_VENDOR: dict[str, dict[str, str]] = {
    "dbt": {
        "host": "DBT_SL_HOST",
        "environment_id": "DBT_SL_ENV_ID",
    },
    "cube": {
        "cube.url": "DEX_CUBE_URL",
    },
}

#: dbt Cloud's row of :data:`SEMANTIC_ENVIRONMENT_BY_VENDOR`, under its released
#: name.
SEMANTIC_ENVIRONMENT: dict[str, str] = SEMANTIC_ENVIRONMENT_BY_VENDOR["dbt"]


def canonical_semantic_deployment(value: str) -> str:
    """One deployment spelling, canonicalized. Unknown values pass through so the
    validator (or the backend resolver, for a duck-typed config) can refuse them
    by name rather than silently mapping them onto something that exists."""

    key = (value or "").strip().lower()
    return _SEMANTIC_DEPLOYMENT_SPELLINGS.get(key, key)


class OssieSemanticConfig(BaseModel):
    """The repository-confined native documents behind ``vendor: ossie``.

    The coordinates are validated here so a bad path is refused where it is
    written rather than several frames into a command. They are checked once
    more by the reader itself for callers that construct it directly.
    """

    #: The key holding the allowlist the vendor reads, and what it lists. Read by
    #: the per-vendor loop in `SemanticConfig`, so each vendor names its own
    #: coordinates without the loop learning a vendor name.
    LISTING: ClassVar[str] = "files"
    LISTING_MEANS: ClassVar[str] = (
        "the native documents to read, named relative to the repository root"
    )

    files: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_files(self) -> OssieSemanticConfig:
        from .ossie.loader import DOCUMENT_SUFFIXES

        listed = ", ".join(DOCUMENT_SUFFIXES)
        for name in self.files:
            if not name.endswith(DOCUMENT_SUFFIXES):
                raise ValueError(
                    f"semantic.ossie.files: '{name}' is not a native Ossie "
                    f"document; they are named {listed}"
                )
            path = PurePosixPath(name)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(
                    f"semantic.ossie.files: '{name}' has to name a file inside "
                    "the repository, written relative to its root"
                )
        if duplicated := sorted({n for n in self.files if self.files.count(n) > 1}):
            raise ValueError(
                "semantic.ossie.files names the same document twice: "
                f"{', '.join(duplicated)}"
            )
        return self


#: Characters that make a path a pattern. Refused rather than expanded: an
#: allowlist is exact, and a model dex was not told to read is a model nobody
#: reviewed.
_GLOB_CHARACTERS = frozenset("*?[]{}")

#: What SLayer keeps under its storage root besides models. Named so a listing
#: that points at one is refused with the reason rather than with a shape error.
_SLAYER_NEVER_READ = ("datasources", "priority.yaml")


def _repository_relative(
    setting: str, name: str, within: str = "the repository"
) -> PurePosixPath:
    """``name`` as a path inside ``within``, or a refusal naming ``setting``.

    Written exactly as it normalizes, so two spellings of one file cannot both
    pass a duplicate check, and free of glob characters, absolute roots and
    ``..``, because each of those makes the path something other than one
    reviewed file in this repository.
    """

    if not name or not name.strip():
        raise ValueError(f"{setting}: an empty path names nothing")
    if glob := sorted(set(name) & _GLOB_CHARACTERS):
        raise ValueError(
            f"{setting}: '{name}' is a pattern ({' '.join(glob)}); list each file "
            "exactly, because a file dex was not told to read is a file nobody "
            "reviewed"
        )
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or "\\" in name:
        raise ValueError(
            f"{setting}: '{name}' has to name a path inside {within}, written "
            "relative to it with forward slashes"
        )
    if str(path) != name:
        raise ValueError(f"{setting}: write '{name}' as '{path}'")
    return path


class SlayerSemanticConfig(BaseModel):
    """The repository-confined SLayer model files behind ``vendor: slayer``.

    ``base_dir`` is SLayer's storage root inside the repository. SLayer keeps a
    model at ``<base_dir>/models/<data_source>/<name>.yaml``, so every entry in
    ``models`` is written relative to ``base_dir`` in that shape, and the shape
    is checked here: a path dex reads is a path SLayer would read.

    ``models`` is an exact allowlist with the rules ``semantic.ossie.files``
    follows: no globs, no absolute paths, no ``..``, no duplicates. Nothing under
    the storage root but a model file can be listed. SLayer's datasource files
    and ``priority.yaml`` live there too, and a datasource carries passwords,
    connection strings and service-account JSON, so dex neither reads nor writes
    them, and naming one here is refused rather than ignored.

    Validated where it is written, so a bad path is refused at its line rather
    than several frames into a command. The reader checks again for callers that
    build it directly.
    """

    LISTING: ClassVar[str] = "models"
    LISTING_MEANS: ClassVar[str] = (
        "the SLayer model files to read, named relative to semantic.slayer.base_dir"
    )

    base_dir: str | None = None
    models: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_paths(self) -> SlayerSemanticConfig:
        if self.base_dir is not None:
            _repository_relative("semantic.slayer.base_dir", self.base_dir)
        if self.models and self.base_dir is None:
            raise ValueError(
                "semantic.slayer.models are named relative to "
                "semantic.slayer.base_dir, which is not set: name SLayer's storage "
                "root inside the repository"
            )
        for name in self.models:
            path = _repository_relative(
                "semantic.slayer.models", name, within="semantic.slayer.base_dir"
            )
            parts = path.parts
            if parts and parts[0] in _SLAYER_NEVER_READ:
                raise ValueError(
                    f"semantic.slayer.models: '{name}' is not a model. SLayer "
                    "datasource files and priority.yaml carry connection "
                    "credentials and settings, and dex neither reads nor writes them"
                )
            if (
                len(parts) != 3
                or parts[0] != "models"
                or not parts[2].endswith((".yaml", ".yml"))
            ):
                raise ValueError(
                    f"semantic.slayer.models: '{name}' is not where SLayer keeps a "
                    "model; write it as models/<data_source>/<name>.yaml, relative "
                    "to semantic.slayer.base_dir"
                )
        if duplicated := sorted({n for n in self.models if self.models.count(n) > 1}):
            raise ValueError(
                "semantic.slayer.models names the same model twice: "
                f"{', '.join(duplicated)}"
            )
        return self


#: Cube files that configure a deployment rather than declare a model. Named so a
#: listing that points at one is refused with the reason: `globals.py` feeds the
#: Jinja renderer and `cube.py`/`cube.js` configure the server, and neither is a
#: cube or a view dex can read.
_CUBE_NEVER_READ = frozenset({"globals.py", "cube.py", "cube.js"})

#: The model files Cube compiles. YAML is read statically; a JS model is listed
#: so the layer's extent is declared, and is named compiled-only rather than read.
CUBE_MODEL_SUFFIXES = (".yml", ".yaml", ".js")

_IDENTIFIER_SHAPE = re.compile(r"[_a-zA-Z][_a-zA-Z0-9]*")


class CubeSemanticConfig(BaseModel):
    """The repository-confined Cube model files behind ``vendor: cube``.

    ``files`` is an exact allowlist with the rules ``semantic.ossie.files``
    follows: no globs, no absolute paths, no ``..``, no duplicates, each written
    relative to the repository root. A ``.yml``/``.yaml`` file is read
    statically. A ``.js`` file, and a YAML file carrying Jinja, are listed so the
    layer's whole extent is declared: Cube compiles them, dex names them as
    compiled-only and translates nothing out of them. ``globals.py`` and
    ``cube.py``/``cube.js`` are deployment configuration, not models, and are
    refused by name.

    ``url`` is the non-secret base of a Cube REST API, read by ``explore
    semantic``: a Cube Core under ``deployment: local``
    (``http://localhost:4000/cubejs-api`` when unset), or a Cube Cloud
    deployment's REST API under ``deployment: cube_cloud``, where it has no
    default. ``DEX_CUBE_URL`` in the environment beats it at run time. It may name
    no credential: a token in a committed URL is a token in git, and the secret a
    Cube server needs is read from the environment. ``data_source`` is the Cube
    data source dex treats as the warehouse it is connected to (Cube's own
    default is ``default``); a cube on another one is named in the catalog.

    Validated where it is written, so a bad path is refused at its line. The
    reader checks again for callers that build it directly.
    """

    LISTING: ClassVar[str] = "files"
    LISTING_MEANS: ClassVar[str] = (
        "the Cube model files to read, named relative to the repository root"
    )

    files: list[str] = Field(default_factory=list)
    url: str | None = None
    data_source: str = "default"

    @model_validator(mode="after")
    def _check(self) -> CubeSemanticConfig:
        listed = ", ".join(CUBE_MODEL_SUFFIXES)
        for name in self.files:
            path = _repository_relative("semantic.cube.files", name)
            if path.name in _CUBE_NEVER_READ:
                raise ValueError(
                    f"semantic.cube.files: '{name}' configures a Cube deployment "
                    "rather than declaring a model, so dex neither reads nor "
                    "writes it; list the cube and view files instead"
                )
            if not name.endswith(CUBE_MODEL_SUFFIXES):
                raise ValueError(
                    f"semantic.cube.files: '{name}' is not a Cube model file; "
                    f"they are named {listed}"
                )
        if duplicated := sorted({n for n in self.files if self.files.count(n) > 1}):
            raise ValueError(
                "semantic.cube.files names the same file twice: "
                f"{', '.join(duplicated)}"
            )
        if self.url is not None:
            _check_cube_url(self.url)
        if not _IDENTIFIER_SHAPE.fullmatch(self.data_source or ""):
            raise ValueError(
                f"semantic.cube.data_source: '{self.data_source}' is not a Cube "
                "data source name, which is an identifier such as `default`"
            )
        return self


def _check_cube_url(url: str) -> None:
    """Refuse a ``semantic.cube.url`` that is not a plain API base.

    A scheme and a host, optionally a port and a path, and nothing that carries
    a secret or changes per request: no user or password, no query string, no
    fragment. Which hosts dex will actually send a token to is not decided here,
    because this file may be one an agent wrote; the commands that call a Cube
    server bind hosts from the environment.
    """

    _check_api_url(
        "semantic.cube.url",
        url,
        example="https://cube.example.com/cubejs-api",
        where_read="A Cube server's secret is read from the environment",
    )


def _check_api_url(setting: str, url: str, *, example: str, where_read: str) -> None:
    """Refuse a committed API URL that is not a plain base: an http or https
    URL naming a host, with no user or password (this file is committed), and
    no query string or fragment (where a token travels, or what changes per
    request). ``where_read`` says where the service's secret is read instead.
    """

    from urllib.parse import urlsplit

    # No message carries the URL: one written with a password, or a token in
    # its query string, would otherwise be echoed into an envelope and a log.
    try:
        parts = urlsplit(url)
        parts.port  # noqa: B018  (raises on a malformed port)
    except ValueError as exc:
        raise ValueError(
            f"{setting} is not a URL; write one such as {example}"
        ) from exc
    if parts.username is not None or parts.password is not None:
        raise ValueError(
            f"{setting} carries a user or password, and this file is "
            f"committed. {where_read}, never from configuration; write the URL "
            "without it"
        )
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError(
            f"{setting} has to be an http or https URL naming a host, such as {example}"
        )
    if parts.query or parts.fragment:
        raise ValueError(
            f"{setting} carries a query string or fragment, which is where a token "
            "travels; write only the API base"
        )


#: The suffixes a Metric View YAML body is read from. The SQL that deploys one
#: (``CREATE VIEW ... WITH METRICS LANGUAGE YAML AS $$ ... $$``) is a different
#: artifact, and is refused by name rather than having its YAML guessed out of it.
METRIC_VIEW_SUFFIXES = (".yaml", ".yml")


class DatabricksSemanticConfig(BaseModel):
    """The repository-confined Metric View files behind ``vendor: databricks``.

    ``files`` is an exact allowlist with the rules ``semantic.ossie.files``
    follows: no globs, no absolute paths, no ``..``, no duplicates, each written
    relative to the repository root. Each file is one Metric View YAML body,
    the document ``CREATE VIEW ... WITH METRICS LANGUAGE YAML`` holds between its
    ``$$`` delimiters, and the view's name is the file's stem, because the YAML
    carries none. The DDL itself (a ``.sql`` file) is refused by name: it bundles
    deployment settings (``OR REPLACE``, ``TBLPROPERTIES``, column aliases) with
    the definition, and dex reads definitions, never deployments.

    Two files whose stems match would name one view twice, so they are refused
    here rather than one shadowing the other.
    """

    LISTING: ClassVar[str] = "files"
    LISTING_MEANS: ClassVar[str] = (
        "the Metric View YAML files to read, named relative to the repository root"
    )

    files: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check(self) -> DatabricksSemanticConfig:
        stems: dict[str, list[str]] = {}
        for name in self.files:
            path = _repository_relative("semantic.databricks.files", name)
            if path.suffix.lower() == ".sql":
                raise ValueError(
                    f"semantic.databricks.files: '{name}' is SQL. dex reads the "
                    "Metric View YAML body, not the `CREATE VIEW ... WITH METRICS` "
                    "statement that deploys it: keep the YAML between the `$$` "
                    "delimiters in a .yaml file named after the view, and list that"
                )
            if path.stem.lower().endswith(".dex"):
                raise ValueError(
                    f"semantic.databricks.files: '{name}' is a companion file, which "
                    "dex finds beside the view it annotates; list the view alone"
                )
            if not name.endswith(METRIC_VIEW_SUFFIXES):
                raise ValueError(
                    f"semantic.databricks.files: '{name}' is not a Metric View "
                    "YAML file; they are named .yaml or .yml"
                )
            stems.setdefault(path.stem.lower(), []).append(name)
        if duplicated := sorted({n for n in self.files if self.files.count(n) > 1}):
            raise ValueError(
                "semantic.databricks.files names the same file twice: "
                f"{', '.join(duplicated)}"
            )
        if clashes := [names for names in stems.values() if len(names) > 1]:
            raise ValueError(
                "semantic.databricks.files names one Metric View twice, because a "
                "view is named after its file's stem (ignoring case): "
                + "; ".join(" and ".join(names) for names in clashes)
            )
        return self


#: The suffixes a Semantic View YAML document is read from. The DDL that creates
#: one (``CREATE SEMANTIC VIEW ...``) is a different artifact, and is refused by
#: name rather than having a definition guessed out of it.
SEMANTIC_VIEW_SUFFIXES = (".yaml", ".yml")


class SnowflakeSemanticConfig(BaseModel):
    """The repository-confined Semantic View files behind ``vendor: snowflake``.

    ``files`` is an exact allowlist with the rules ``semantic.ossie.files``
    follows: no globs, no absolute paths, no ``..``, no duplicates, each written
    relative to the repository root. Each file is one document in Snowflake's
    Semantic View YAML specification: the input of
    ``SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML`` and the output of
    ``SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW``. The view is named by the document's
    own ``name``, so two files may not share a stem only where the documents say
    so (the reader refuses two documents declaring one view). The DDL (a
    ``.sql`` file, ``CREATE SEMANTIC VIEW ...``) is refused by name: dex reads the
    YAML form, never a deployment statement.
    """

    LISTING: ClassVar[str] = "files"
    LISTING_MEANS: ClassVar[str] = (
        "the Semantic View YAML files to read, named relative to the repository root"
    )

    files: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check(self) -> SnowflakeSemanticConfig:
        for name in self.files:
            path = _repository_relative("semantic.snowflake.files", name)
            if path.suffix.lower() == ".sql":
                raise ValueError(
                    f"semantic.snowflake.files: '{name}' is SQL. dex reads the "
                    "Semantic View YAML document (what "
                    "SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW returns), not the "
                    "`CREATE SEMANTIC VIEW` statement: keep the YAML in a .yaml "
                    "file and list that"
                )
            if path.stem.lower().endswith(".dex"):
                raise ValueError(
                    f"semantic.snowflake.files: '{name}' is a companion file, which "
                    "dex finds beside the view it annotates; list the view alone"
                )
            if not name.endswith(SEMANTIC_VIEW_SUFFIXES):
                raise ValueError(
                    f"semantic.snowflake.files: '{name}' is not a Semantic View "
                    "YAML file; they are named .yaml or .yml"
                )
        if duplicated := sorted({n for n in self.files if self.files.count(n) > 1}):
            raise ValueError(
                "semantic.snowflake.files names the same file twice: "
                f"{', '.join(duplicated)}"
            )
        return self


class SemanticConfig(BaseModel):
    """How ``explore semantic`` reaches the semantic layer, on two axes.

    ``vendor`` is which semantic-layer format answers: ``dbt``/MetricFlow,
    ``ossie`` for native Apache Ossie documents in the repository, ``slayer``
    for SLayer model files in the repository, ``cube`` for Cube YAML model
    files in the repository, or ``databricks`` for Databricks Unity Catalog
    Metric View YAML files in the repository. It is ambient per repo, chosen
    once, the same rule ``connector:`` follows: a repo has one semantic layer, so
    there is no more reason to retype the vendor per command than to retype the
    warehouse.

    ``deployment`` is which endpoint or artifact of that vendor is read. For dbt:
    ``local`` renders metric queries with MetricFlow and executes them through
    dex's own connector and cost guard, so a dbt project must be present (like
    DuckDB needs a local file); ``dbt_cloud`` sends the query to a hosted dbt Cloud
    Semantic Layer over GraphQL and needs no local project (like BigQuery needs no
    local DuckDB). For Ossie there is one deployment, ``local``, because Ossie
    specifies an interchange document rather than a service to reach. SLayer has
    one too, ``local``, the model files committed here; a SLayer server is not a
    deployment dex authors against.

    ``ossie.files`` names those documents, relative to the repository root, and
    is required with ``vendor: ossie`` and refused without it. It is the whole
    of the layer's coordinates: there is no discovery step and no glob, because
    a document dex was not told to read is a document nobody reviewed. This
    remains true for a repository with no dbt project: Ossie is configured on
    the semantic axis and supplies the semantic catalog only.

    ``slayer.base_dir`` and ``slayer.models`` are SLayer's equivalent, with the
    same rules (see :class:`SlayerSemanticConfig`). Under ``vendor: slayer`` the
    SLayer files are the repository's one semantic layer: a dbt project beside
    them keeps the transformation tiers, and its MetricFlow semantic models are
    not read.

    ``cube.files`` is Cube's equivalent, with the same rules (see
    :class:`CubeSemanticConfig`): a dbt project beside them keeps the
    transformation tiers, and Cube is the repository's one semantic layer.

    ``databricks.files`` is the Metric View equivalent (see
    :class:`DatabricksSemanticConfig`), on the same terms. Databricks has a
    second deployment, ``databricks_workspace`` (#1364), on the terms of
    Snowflake's ``snowflake_account`` below: the catalog is the Metric Views the
    source allowlist holds in Unity Catalog, and ``files`` is optional.

    ``snowflake.files`` is the Semantic View equivalent. Snowflake has a second
    deployment, ``snowflake_account`` (#1357): ``explore semantic`` reads the
    catalog from the semantic views the source allowlist holds on the account,
    and dex still renders and executes the query. ``files`` is optional there;
    configured files keep serving ``maintain``, ``transform``, ``--use-project``
    and ``--local``, as a local dbt project does beside ``dbt_cloud``.

    A third property, **who executes**, is derived from those two and never
    configured, because it is what decides whether the cost guard can apply at
    all. Each backend declares it (``execution``: ``dex`` or ``vendor``) and every
    result carries it. ``--local`` / ``--api`` override that axis for one command.

    ``backend`` is the released spelling of the two axes as one enum and is still
    accepted: ``local`` reads as dbt plus the local deployment, ``dbt_cloud`` as
    dbt plus the hosted one. Setting both is fine while they agree and refused
    when they contradict, because a config dex accepts and then ignores is worse
    than one it refuses.

    Cube has a second deployment, ``cube_cloud`` (#914): the same files deployed
    to Cube Cloud. ``explore semantic`` reads its catalog from the deployment's
    compiled ``/v1/meta``, and Cube executes the query (``/v1/load``) unless
    ``--local`` asks Cube Cloud to render it for dex to execute. Under ``local``
    dex executes unless ``--api`` asks the Cube Core to. ``cube.url`` is the
    hosted coordinate; the token is ``CUBE_API_TOKEN``, from the environment.

    ``host`` and ``environment_id`` are the non-secret hosted coordinates, copied
    from the dbt Cloud Semantic Layer panel (or ``DBT_SL_HOST`` / ``DBT_SL_ENV_ID``
    at runtime). The service token is a secret and is never here: connect.py reads
    it from ``DBT_SL_TOKEN`` (then ``~/.dbt/dbt_cloud.yml``) at runtime. Because
    this file may be one the repository wrote, ``host`` cannot choose where that
    token goes: it must be a dbt Cloud host (``semantic_hosts.py``), and only the
    user's environment or an embedding host can admit another.
    """

    backend: str = "local"
    vendor: str = "dbt"
    deployment: str | None = None
    host: str | None = None
    environment_id: str | None = None
    ossie: OssieSemanticConfig = Field(default_factory=OssieSemanticConfig)
    slayer: SlayerSemanticConfig = Field(default_factory=SlayerSemanticConfig)
    cube: CubeSemanticConfig = Field(default_factory=CubeSemanticConfig)
    databricks: DatabricksSemanticConfig = Field(
        default_factory=DatabricksSemanticConfig
    )
    snowflake: SnowflakeSemanticConfig = Field(default_factory=SnowflakeSemanticConfig)

    @model_validator(mode="after")
    def _check_axes(self) -> SemanticConfig:
        vendor = (self.vendor or "").strip().lower()
        if vendor not in SEMANTIC_DEPLOYMENTS:
            raise ValueError(
                f"semantic.vendor must be one of "
                f"{', '.join(sorted(SEMANTIC_DEPLOYMENTS))}, got '{self.vendor}'"
            )
        allowed = SEMANTIC_DEPLOYMENTS[vendor]

        from_backend = canonical_semantic_deployment(self.backend)
        explicit_backend = "backend" in self.model_fields_set
        if explicit_backend and from_backend not in allowed:
            raise ValueError(
                f"semantic.backend '{self.backend}' names no deployment of vendor "
                f"'{vendor}'; use one of {', '.join(allowed)}"
            )

        if self.deployment is None:
            deployment = from_backend
        else:
            deployment = canonical_semantic_deployment(self.deployment)
            if deployment not in allowed:
                raise ValueError(
                    f"semantic.deployment must be one of {', '.join(allowed)} for "
                    f"vendor '{vendor}', got '{self.deployment}'"
                )
            # Refused rather than resolved by precedence: the two keys are two
            # spellings of one choice, and picking a winner would leave the other
            # accepted and ignored, which reads as a setting that took effect.
            if explicit_backend and deployment != from_backend:
                raise ValueError(
                    f"semantic.backend '{self.backend}' and semantic.deployment "
                    f"'{self.deployment}' name different deployments. They are two "
                    "spellings of one choice; keep whichever you prefer and remove "
                    "the other"
                )

        # Written through ``object.__setattr__`` so the derived values do not join
        # ``model_fields_set``: ``save_config`` dumps with ``exclude_unset``, and a
        # derived default written back into the committed file would read as a
        # choice the author made. ``backend`` is kept consistent with the canonical
        # deployment rather than left stale, so either spelling answers correctly.
        object.__setattr__(self, "vendor", vendor)
        object.__setattr__(self, "deployment", deployment)
        object.__setattr__(self, "backend", deployment)
        # A vendor whose catalog comes from a project format carries its
        # coordinates in the section named after it, and those coordinates mean
        # nothing under any other vendor. Driven off the table rather than
        # written per vendor, so the next one is a row rather than three more
        # conditions here.
        for named, section in _vendor_sections(self):
            listing = section.LISTING
            if (
                named == vendor
                and not getattr(section, listing)
                and (vendor, deployment) not in SEMANTIC_DEPLOYMENTS_READING_NO_FILES
            ):
                raise ValueError(
                    f"semantic.vendor: {named} needs semantic.{named}.{listing}: "
                    f"{section.LISTING_MEANS}"
                )
            if named != vendor and (written := _written_keys(section)):
                keys = " and ".join(f"semantic.{named}.{key}" for key in written)
                verb = "is" if len(written) == 1 else "are"
                raise ValueError(
                    f"{keys} {verb} only valid for semantic.vendor: {named}"
                )
        # `host` and `environment_id` reach a hosted service, so they are
        # meaningless for a vendor with no hosted deployment. Read off the
        # deployment table rather than named, for the same reason.
        if "dbt_cloud" not in allowed and (self.host or self.environment_id):
            raise ValueError(
                "semantic.host and semantic.environment_id are the hosted dbt "
                f"Cloud coordinates, and semantic.vendor: {vendor} has no "
                f"hosted deployment (it offers {', '.join(allowed)})"
            )
        return self


def _written_keys(section: BaseModel) -> list[str]:
    """The keys of a vendor section that say something, in declaration order.

    A key written with its default value (``files: []``) says nothing and is not
    counted, which keeps a config that spells out an empty section valid under
    any vendor, as it always has been.
    """

    fields = type(section).model_fields
    return [
        key
        for key in fields
        if key in section.model_fields_set
        and getattr(section, key) != fields[key].get_default(call_default_factory=True)
    ]


def _vendor_sections(semantic: SemanticConfig) -> list[tuple[str, Any]]:
    """Every ``(vendor, its config section)`` pair a semantic source reads.

    The section is the `SemanticConfig` field named after the vendor, which is
    the convention `SEMANTIC_SOURCE_FACTORIES` documents and the engine relies on
    when it passes a section through as a source's options.
    """

    pairs = []
    for named in SEMANTIC_SOURCE_FACTORIES:
        section = getattr(semantic, named, None)
        if section is not None:
            pairs.append((named, section))
    return pairs


class CacheConfig(BaseModel):
    """Where dex keeps its scratch state, and how to reach it.

    Scratch state only: the exploration cache, the reconcile baseline, the last
    drift report, the two ledgers, and the stored transform plans. The dbt project
    is the source of truth, it is a git-reviewable filesystem artifact by design,
    and no setting here moves it.

    ``backend`` is an open registry rather than a closed set. It accepts a name
    dex ships (``filesystem``, the default, which writes the loose JSON under
    `.dex/` that a reviewer reads in a pull request; or ``sqlite``, which writes
    one `.dex/dex.db` file instead and is not git-reviewable, for a host that
    wants durable state without scattering JSON files), a dotted
    ``mypkg.stores:my_store`` path, or a name an installed distribution registered
    under the ``exmergo_dex_core.stores`` entry-point group. A backend published
    as its own package is therefore selectable without a change to dex.
    ``--cache-backend`` overrides it for one run, the way ``--connector``
    overrides the configured connector. Naming a *different* backend that way
    leaves ``options`` behind, because they are not namespaced by backend and one
    backend's coordinates are not another's.

    ``options`` reaches the selected backend's factory verbatim: dex does not
    interpret it, so the keys belong to the backend and the backend validates
    them. See ``references/storage.md``.

    **Credentials are never here.** This file is committed, so a password, key,
    token, or connection string among the options would be a secret in version
    control. A backend needing one reads it at runtime the way ``connect.py``
    does, or the host builds the store itself and passes it to ``DexEngine``,
    which always wins over anything named here.
    """

    backend: str = "filesystem"
    options: dict[str, Any] = Field(default_factory=dict)


class ProjectConfig(BaseModel):
    """Which format owns the source of truth, and how to reach it.

    The project is what declares intent: which models exist, at what grain, how
    they join, what the metrics mean. dex reads it and reasons over it. Today one
    format ships, and ``dbt`` is the default, so a repo that selects nothing
    behaves exactly as it did before this setting existed.

    ``format`` is an open registry rather than a closed set. It accepts a name dex
    ships (``dbt``), a dotted ``mypkg.projects:my_project`` path, or a name an
    installed distribution registered under the ``exmergo_dex_core.projects``
    entry-point group. A format published as its own package is therefore
    selectable without a change to dex, which is the only door open to a host that
    reaches dex as a subprocess and cannot pass an object.
    ``--project-format`` overrides it for one run, the way ``--connector``
    overrides the configured connector. Naming a *different* format that way
    leaves ``options`` behind, because they are not namespaced by format and one
    format's coordinates are not another's.

    ``options`` reaches the selected format's factory verbatim: dex does not
    interpret it, so the keys belong to the format and the format validates
    them. The shipped dbt format takes none; its one coordinate is
    ``dbt_project_dir`` below, which has its own slot because it predates this
    setting and because pinning a directory within the repository is the one
    thing a directory-keyed format needs from configuration.
    See ``references/project.md``.

    **Credentials are never here.** This file is committed, so a token or
    connection string among the options would be a secret in version control. A
    format needing one reads it at runtime the way ``connect.py`` does, or the
    host builds the project itself and passes it to ``DexEngine``, which always
    wins over anything named here.
    """

    format: str = "dbt"
    options: dict[str, Any] = Field(default_factory=dict)


class GuardConfig(BaseModel):
    """Opt-in tightening of what a guarded build may execute.

    Empty by default, and the emptiness is the design. ``approved_functions``
    turns on an allowlist over the functions a compiled model calls, which is
    right for a sandbox running somebody else's repository and wrong for an
    interactive user whose warehouse is full of local UDFs the engine has never
    heard of. Off, nothing changes; on, a call to anything unlisted is refused by
    name. ``explore query`` never consults this: its firewall governs what a
    caller may read, and narrowing what SQL may *call* is a different question
    asked by a different caller.

    Nothing listed here can admit a function on the external-read denylist in
    ``guards/sql_guard.py`` (files, URLs, other databases, SQL in a string) on
    any surface that applies it, because this file may be one an agent wrote.
    """

    #: Require declared statement coverage including hooks and unknown calls.
    guarded_subset: bool = False

    #: Function names a guarded build may call beyond the dialect's own builtins.
    #: Compared case-insensitively. An empty list leaves the check off
    #: unless guarded_subset is enabled, when it approves no additional calls.
    approved_functions: list[str] = Field(default_factory=list)


class DexConfig(BaseModel):
    """The shape of ``.dex/config.yml``: one optional target per connector plus
    the connector selection, budgets, and engine limits."""

    # A refusal's text never carries the value refused: the file is one a person
    # may have pasted a token into (``orchestration.instance.token_env``), and a
    # host printing a ValidationError would otherwise echo it. The document layer
    # builds its own messages from each error's ``msg`` and says when it may
    # quote a value.
    model_config = ConfigDict(hide_input_in_errors=True)

    # Where this config was read from, stamped by `load_config` and absent on one
    # a host built itself. Private, so it never joins a dump and can never be
    # written back into the file it names.
    #
    # It exists for the one-time cumulative-ceiling ask (issue #283), which needs
    # to know not merely that a config file sits at the repo root but that *this*
    # config is that file: a host holding its own object has already made the
    # budget decisions the ask would go looking for, and amending a file whose
    # settings are not the ones in play would record a decision about the wrong
    # project's budget. See `session_ceiling_undecided`.
    _source_path: Path | None = PrivateAttr(default=None)
    # What the file says that does not stop a command (a key the schema does not
    # know, a key written twice), phrased for an envelope. Stamped by
    # `load_config` beside the path, since only a config read from a file can
    # have said anything wrong.
    _load_warnings: list[str] = PrivateAttr(default_factory=list)
    # A host's cap on the daily ceiling (#787), set by the engine from its
    # constructor or the environment and never parsed from the file. Private for
    # the reason `_source_path` is: it never joins a dump, so it can never be
    # written into a file an agent may edit.
    _session_ceiling_cap: SessionCeilingCap | None = PrivateAttr(default=None)

    @property
    def source_path(self) -> Path | None:
        """The file this config was loaded from, or None if it was not loaded."""

        return self._source_path

    @property
    def load_warnings(self) -> list[str]:
        """Problems the file has that every command reports and none refuses."""

        return list(self._load_warnings)

    @property
    def session_ceiling_cap(self) -> SessionCeilingCap | None:
        """The host's cap on the daily ceiling, or None when no host set one."""

        return self._session_ceiling_cap

    def with_session_ceiling_cap(self, cap: SessionCeilingCap | None) -> DexConfig:
        """A copy of this config carrying ``cap``, so a host's own config object
        is never amended by the engine it was handed to."""

        capped = self.model_copy()
        capped._session_ceiling_cap = cap
        return capped

    @property
    def session_ceiling_in_force(self) -> float | None:
        """The daily ceiling that binds: ``budget.session_ceiling``, the host's
        cap, or the lower of the two. What every reader of the daily bound reads,
        so no write to the file can lift spend above a cap (#787)."""

        return ceiling_in_force(self.budget.session_ceiling, self._session_ceiling_cap)

    @property
    def session_ceiling_declined_in_force(self) -> bool:
        """Whether the day runs unbounded by a recorded choice. A cap overrides a
        decline: the day is bounded, so nothing should say it is not."""

        declined = self.budget.session_ceiling_declined
        return declined and self._session_ceiling_cap is None

    @property
    def session_ceiling_source(self) -> str:
        """``config``, ``environment`` or ``host``: whichever set the ceiling in
        force, so a refusal can name the one place it can be raised."""

        return ceiling_source(self.budget.session_ceiling, self._session_ceiling_cap)

    # The DuckDB on-ramp: a config that omits `connector:` (or a bare `--path`
    # read with no config) means the free local connector. This default only
    # applies to a config that actually exists or an explicit `--path`; it is NOT
    # a fallback for a missing config. `open_adapter` refuses when no config
    # resolves and nothing explicit is given, rather than fabricating a duckdb
    # target, so this default can never stand in for a config that was not found.
    connector: str = "duckdb"
    duckdb: DuckDBTarget | None = None
    bigquery: BigQueryTarget | None = None
    snowflake: SnowflakeTarget | None = None
    databricks: DatabricksTarget | None = None
    postgres: PostgresTarget | None = None
    redshift: RedshiftTarget | None = None
    clickhouse: ClickHouseTarget | None = None
    trino: TrinoTarget | None = None
    motherduck: MotherDuckTarget | None = None
    dbt_target: str | None = None
    # The dbt target the project's production runs use (#1462, #1481): the
    # production counterpart of `dbt_target`, beside each connector's `prod`
    # namespace. dex never runs dbt against it: every guarded dbt call refuses
    # it by name, even where the name looks like nothing production. It is read
    # where dex has to say what production does (the layered schema naming
    # `<layer>_<target name>`), never passed to dbt.
    dbt_prod_target: str | None = None
    # Which format owns the source of truth. Defaults to dbt, so a repo that
    # selects nothing behaves exactly as it did before this setting existed.
    project: ProjectConfig = Field(default_factory=ProjectConfig)
    # Pins the dbt project directory (relative to the repo root) when discovery
    # would be ambiguous; by default the project is located automatically. Stays
    # a top-level key rather than moving under `project.options`: it predates the
    # format setting, it is read by `transform build` (which pins its subprocess
    # cwd to it) as well as by the project seam, and moving a released key to win
    # a tidier shape would cost a deprecation for no reader's benefit.
    dbt_project_dir: str | None = None
    # How `explore semantic` reaches the semantic layer (local MetricFlow vs a
    # hosted dbt Cloud deployment). Defaults to local; a bare project queries the
    # dbt project it lives in.
    semantic: SemanticConfig = Field(default_factory=SemanticConfig)
    # Where the non-canonical `.dex/` scratch state lives. Defaults to the loose
    # JSON under `.dex/`, so a repo that selects nothing behaves exactly as it did
    # before this setting existed.
    cache: CacheConfig = Field(default_factory=CacheConfig)
    budget: Budget = Field(default_factory=Budget)
    ranking_hints: list[str] = Field(default_factory=list)
    # Affixes entity matching strips as a lower-confidence fallback when an
    # exact entity name misses (issue #208). The default list is small on
    # purpose; house-specific conventions (a shop's own `_bak`/`ods_`) are the
    # reason this is overridable rather than fixed.
    entity_affixes: EntityAffixes = Field(default_factory=EntityAffixes)
    # Which house-convention warnings `transform plan` raises (issue #223). All
    # on by default: each stays silent unless the project's own models agree
    # unanimously, so a repo with no convention never hears from them.
    conventions: ConventionWarnings = Field(default_factory=ConventionWarnings)
    # Where the project's marts live, which is where `transform plan` derives a
    # semantic model from a declaration (issue #499).
    transform: TransformConfig = Field(default_factory=TransformConfig)
    # Whether a declaration renders Dex's generated tests beside the built-ins
    # (issue #1449). Off by default: they run in the project's production runs.
    declarations: DeclarationsConfig = Field(default_factory=DeclarationsConfig)
    # Which vendor's monitors a declaration also writes (issue #1482). Unset
    # by default: a plan writes no monitor.
    monitors: MonitorsConfig = Field(default_factory=MonitorsConfig)
    # Where the project's orchestration lives and the defaults a schedule is
    # derived with (issue #1717). Unset vendor by default: orchestration off.
    orchestration: OrchestrationConfig = Field(default_factory=OrchestrationConfig)
    query: QueryLimits = Field(default_factory=QueryLimits)
    # Opt-in tightening for a guarded build in a sandbox. Off by default, so an
    # interactive build behaves exactly as it did before this existed.
    guards: GuardConfig = Field(default_factory=GuardConfig)
    cluster: ClusterLimits = Field(default_factory=ClusterLimits)
    maintain: MaintainConfig = Field(default_factory=MaintainConfig)
    # How many top-ranked objects `explore map` deep-profiles on a large
    # warehouse; the rest stay inventory-only. Selective by default, overridable.
    profile_top_n: int = 25
    # How fresh a cached profile must be to skip re-scanning it (`explore map` /
    # `explore relationships`); 0 disables reuse (always re-profile).
    profile_freshness_hours: float = 24.0
    # How many values `explore profile` serializes for a column's value domain
    # (issue #290): the most frequent ones, with the rest folded into that
    # domain's `elided` count. The default equals the probe's own cap
    # (`adapters.base.VALUE_DOMAIN_CAP`), so nothing is cut unless a repo asks;
    # lowering it trims the payload and never what is probed or cached.
    profile_value_domain_cap: int = 25
    # `explore profile`'s quieter finding band (issue #291): a column at or
    # above this null fraction, but short of fully NULL, is reported as
    # `mostly_null_column` rather than only carrying the number on its own
    # `null_fraction`. Below it, nothing is reported -- a near-miss is
    # frequently legitimate sparse data, not a defect.
    profile_high_null_fraction: float = 0.95
    # Whether `explore query` and `explore cluster` may profile an object the
    # connection has but the cache cannot speak for, instead of refusing. Priced
    # and disclosed when it happens. Top-level rather than under `query:` because
    # both commands honor it, and it governs profiling rather than result shape.
    # Set false for the strict prerequisite (`--no-auto-profile` per command).
    auto_profile: bool = True
    # Columns a human has reviewed and cleared as not PII. The only way to
    # durably clear a detector flag; hand-edits to the cache are overwritten by
    # the next profile, this list is re-applied on every profile.
    pii_overrides: list[PIIOverride] = Field(default_factory=list)
    # Blob-type columns (BYTES/BLOB/bytea/BINARY, scalar or repeated) a human has
    # reviewed and wants profiled despite the default exclusion. Re-applied on
    # every profile, same durability rationale as pii_overrides.
    blob_overrides: list[BlobOverride] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check_prod_target(self) -> DexConfig:
        """``dbt_prod_target`` names production, so it can never also be the
        target dex builds on (#1462): equal to ``dbt_target``, or to ``dev``
        (the target dex builds on when ``dbt_target`` is unset), it would make
        every guarded build refuse itself, or name the dev target as prod."""

        prod = self.dbt_prod_target
        if prod is None:
            return self
        prod = prod.strip()
        if not prod:
            raise ValueError("dbt_prod_target is empty; name the production dbt target")
        if prod.lower() == (self.dbt_target or "dev").lower() or prod.lower() == "dev":
            raise ValueError(
                f"dbt_prod_target '{prod}' is the dev target dex builds on "
                f"(dbt_target: {self.dbt_target or 'dev'}); name the target the "
                "project's production runs use"
            )
        self.dbt_prod_target = prod
        return self

    @model_validator(mode="after")
    def _check_pool_limit(self) -> DexConfig:
        """A pool limit above what the warehouse takes is refused (#1753): on
        DuckDB, whose file takes one writer, a second concurrent dbt run fails
        on the file's lock rather than queuing."""

        writers = CONNECTOR_WRITER_LIMITS.get(self.connector)
        limit = self.orchestration.pool.limit
        if writers is not None and limit is not None and limit > writers:
            raise ValueError(
                f"orchestration.pool.limit: {limit} dbt runs at once on "
                f"{self.connector}, whose warehouse takes {writers} "
                f"writer{'s' if writers != 1 else ''}; "
                f"write {writers} or leave it out"
            )
        return self


def config_path(repo_root: Path | str = ".") -> Path | None:
    """The committed config file at ``repo_root``, or None when there is none.

    ``load_config`` answers the same question by returning None, but a caller
    that means to *amend* the file needs the path without parsing it, and needs
    to tell "no file" apart from "a file that parsed to nothing".
    """

    path = Path(repo_root) / DEX_DIR / CONFIG_FILE
    return path if path.is_file() else None


def record_session_ceiling_decision(
    repo_root: Path | str,
    *,
    session_ceiling: float | None = None,
    declined: bool = False,
) -> tuple[DexConfig, dict[str, Any]]:
    """Write the cumulative-ceiling decision into ``.dex/config.yml``.

    Returns the amended config and the file diff, because a write dex performed
    on the caller's behalf has to be visible: the envelope carries the diff the
    way ``transform init`` carries the files it created, so the amendment is
    reviewable rather than something a caller discovers in ``git status``.

    Re-read from disk rather than amended in memory on purpose. The config the
    engine is holding may have been overridden for this run (``--connector``, an
    injected object), and writing that back would commit a one-run override as a
    project setting. Only the budget lines the decision names are touched: the
    file is edited in place, so its comments, key order, and any key this release
    does not read all survive the answer.
    """

    from .config_document import ConfigDocument

    if (session_ceiling is None) == (not declined):
        raise ConfigurationError(
            "a cumulative-ceiling decision is either a ceiling or a decline, "
            "not both and not neither: pass --session-ceiling <value> or "
            "--no-session-ceiling"
        )
    if session_ceiling is not None and session_ceiling <= 0:
        raise ConfigurationError(
            "--session-ceiling must be a positive magnitude, got "
            f"{session_ceiling}; to run without a cumulative ceiling pass "
            "--no-session-ceiling instead, which records that choice"
        )

    root = Path(repo_root)
    path = config_path(root)
    if path is None:
        raise ConfigurationError(
            f"no {DEX_DIR}/{CONFIG_FILE} at '{root}' to record a "
            "cumulative-ceiling decision in; commit a config for this project "
            "first (`dex transform init` writes one), or pass --budget alone "
            "for an ad-hoc read"
        )
    before = ConfigDocument.read(path)
    # Set before the other key is removed, so the block is never left empty
    # in between (an emptied block goes with its last key, and re-adding it
    # would move it to the end of the file).
    if declined:
        after = before.with_value("budget.session_ceiling_declined", True).without(
            "budget.session_ceiling"
        )
    else:
        # A ceiling supersedes an earlier decline, and once it does, the flag is
        # noise in a committed file: removed rather than written as an explicit
        # `false` that reads like a second setting.
        after = before.with_value("budget.session_ceiling", session_ceiling).without(
            "budget.session_ceiling_declined"
        )
    config = after.config()
    after.write(path)
    return config, after.diff_from(before)


def load_config(repo_root: Path | str = ".") -> DexConfig | None:
    from .config_document import ConfigDocument

    path = Path(repo_root) / DEX_DIR / CONFIG_FILE
    if not path.is_file():
        return None
    document = ConfigDocument.read(path)
    config = document.config()
    # Stamped here and nowhere else: this is the only function that turns a file
    # into a config, so it is the only one that can honestly say a config came
    # from one. See `DexConfig.source_path`.
    config._source_path = path
    config._load_warnings = document.warnings()
    return config


def config_yaml(config: DexConfig) -> str:
    """The text ``save_config`` writes for ``config``.

    Its own function so a writer with other rules about the file (``dex demo``
    creates it exclusively and never replaces one) writes the same text.
    """

    # Only fields that were loaded or assigned are written: the committed file
    # stays a record of explicit choices, not a dump of every engine default.
    return yaml.safe_dump(
        config.model_dump(mode="json", exclude_unset=True, exclude_none=True),
        sort_keys=False,
    )


def save_config(config: DexConfig, repo_root: Path | str = ".") -> Path:
    dex_dir = Path(repo_root) / DEX_DIR
    dex_dir.mkdir(parents=True, exist_ok=True)
    path = dex_dir / CONFIG_FILE
    path.write_text(config_yaml(config), encoding="utf-8")
    return path
