"""The refusal surface a library consumer maps onto its own responses.

The CLI renders every refusal into an error envelope behind a catch-all, so it
never needed a hierarchy and would not notice if one regressed. A library
consumer cannot do that: catching ``Exception`` at an API boundary swallows real
bugs alongside deliberate refusals, so the guarantee these pin is that everything
dex refuses on purpose is reachable as ``DexError`` and nothing requires reaching
into a private module to catch.
"""

from __future__ import annotations

import inspect
from pathlib import Path

import pytest

import exmergo_dex_core as public
from exmergo_dex_core import (
    ConfigurationError,
    DexConfig,
    DexEngine,
    DexError,
    MemoryStore,
    NoConnectorSelectedError,
    RepoRootRequiredError,
    RequestError,
    StoreRequiredError,
)
from exmergo_dex_core.dagster_dependency import DagsterDependencyError
from exmergo_dex_core.errors import ConfigurationError as _ConfigurationError


def _every_refusal_class() -> list[type]:
    """Every exception class the engine defines, found by walking the package.

    Walked rather than listed: a new refusal added in a future change is caught
    here without anyone remembering to update a list, which is the only way this
    assertion keeps its value.
    """

    import importlib
    import pkgutil
    import sys

    # A module behind an extra that is not installed: an ImportError, or the
    # Dagster package's refusal by name (#1718), which stands for one. One tuple
    # for both places below, so the walk and the import cannot skip different
    # things.
    behind_an_extra = (ImportError, DagsterDependencyError)

    def _behind_an_extra(_name: str) -> None:
        # walk_packages imports each package to look inside it, and once given an
        # onerror it hands that every failure, an ImportError included, instead of
        # skipping the ImportError on its own. Anything else still fails the walk.
        if not isinstance(sys.exc_info()[1], behind_an_extra):
            raise

    found: list[type] = []
    package = importlib.import_module("exmergo_dex_core")
    for info in pkgutil.walk_packages(
        package.__path__, f"{package.__name__}.", onerror=_behind_an_extra
    ):
        if info.name.endswith(".conformance"):
            continue  # ships pytest-dependent test code, not engine code
        try:
            module = importlib.import_module(info.name)
        except behind_an_extra:
            continue
        for _, obj in inspect.getmembers(module, inspect.isclass):
            if (
                issubclass(obj, BaseException)
                and obj.__module__.startswith("exmergo_dex_core")
                and obj is not DexError
            ):
                found.append(obj)
    return sorted(set(found), key=lambda c: (c.__module__, c.__name__))


def test_every_refusal_the_engine_defines_roots_on_dex_error():
    stragglers = [c for c in _every_refusal_class() if not issubclass(c, DexError)]
    assert stragglers == [], (
        "these refusals cannot be caught as DexError, so a library consumer has "
        f"to catch Exception to see them: {[c.__name__ for c in stragglers]}"
    )


# Refusals a library consumer is not expected to catch by name, each for a
# stated reason. Everything else must be importable from the package root, and
# the test below enforces that, so adding a refusal forces a deliberate choice
# here rather than a silent omission. That omission is exactly how
# CacheRequiredError and NoBaselineError stayed unreachable long enough for
# someone embedding the engine to have to match on prose instead.
INTERNAL_REFUSALS = {
    # Caught before a caller sees it: `explore lineage --columns` lists a column it
    # cannot trace under `indeterminate`, with the code as its `reason_code` (#1768).
    "UntracedError",
    # Caught before a caller sees them: `maintain verify` reports a metric limit it
    # cannot evaluate as `unchecked`, with `period_unsupported` or `time_required`
    # as its `reason_code` (#2055).
    "PeriodUnsupportedError",
    "TimeRequiredError",
    # Caught before a caller sees it: a window with more cron ticks than one
    # read lists becomes an `unchecked` reading, `too_many_ticks` (#1733).
    "TooManyTicksError",
    # Wrapped before a caller sees it: the Dex component turns it into
    # DexComponentError (`source_key_refused`), the ejected module into
    # ScheduleRefusedError (#1747).
    "SourceKeyError",
    # Caught before a caller sees it: `dex init` reports the Elementary install
    # as `not_offered` with the refusal's words as its `reason` (#1464).
    "InstallRefusedError",
    # Caught before a caller sees it: a population filter dex cannot write as a
    # monitor's where_expression becomes the `not_rendered` reason of the
    # model's monitors in `data.monitors` (#1483).
    "FilterUnwritableError",
    # Caught before a caller sees it: a retirement tree that does not compile
    # becomes `compile_unavailable` records (#1170).
    "CompileUnavailableError",
    # Caught before a caller sees it: an identifier probe or a join coverage
    # probe that needs a safe cast on Postgres becomes an `unchecked` record
    # with `reason_code: no_safe_cast_on_connector` (#861).
    "NoSafeCastError",
    # Wrapped before a caller sees it: `transform build --cold-deps` turns it into
    # BuildFailedError, with the report under cold_verification.
    "ColdReinstallError",
    # Wrapped before a caller sees it: the Cube layer turns each into
    # SemanticBackendError, or SemanticQueryRefusedError for a refusal.
    "CubeFilterError",
    "CubeQueryError",
    "CubeRefusalError",
    "CubeTransportError",
    "StaleRendererError",
    # Wrapped before a caller sees it: the Snowflake Semantic View layer turns
    # each into SemanticBackendError, or SemanticQueryRefusedError for a guard
    # (#1290).
    "LocateRefused",
    "QueryRefused",
    # Never leaves the Metric View validator: it stops reading one element, and
    # the finding it carries is what a caller sees (#1257). Nor the schedule
    # derivation's, of the same name: it becomes `Derivation.refused`, which
    # refuses the plan naming the model (#1723).
    "_RefusedError",
    # Never leaves Metric View annotation: it becomes the declaration's `failed`
    # reason, which the native route refuses the plan with (#1258).
    "_UnwritableError",
    # Never leaves Semantic View derivation or annotation: it becomes the
    # declaration's `failed` reason, which the native route refuses with (#1292).
    "UnwritableError",
    # Caught before a caller sees it: `maintain incidents` reports a read it
    # could not price as the `unpriced` refusal of `sources.elementary` (#1472).
    "_UnpricedError",
    # Caught before a caller sees it: the Dagster run-history reader turns each
    # into the read's `reason_code` (`unreachable`, or the code it carries), with
    # every count unchecked (#1731).
    "TransportUnreachable",
    "_Unread",
    # Connector-specific connection failures. A host catches the ConnectorError
    # family instead of importing eight names, one per warehouse it does not use.
    "BigQueryConnectionError",
    "ClickHouseConnectionError",
    "DatabricksConnectionError",
    "DuckDBReadOnlyError",
    "PostgresConnectionError",
    "RedshiftConnectionError",
    "SnowflakeConnectionError",
    "TrinoConnectionError",
    # Wrapped before a caller sees it: the firewall turns this into
    # QueryRefusedError, which is what carries the refusal to the boundary.
    "NotSelectOnlyError",
    # Wrapped before a caller sees it: the resolver turns this into
    # CredentialDiscoveryError and the backend into SemanticBackendError.
    "SemanticHostRefusedError",
    # An envelope-layer invariant, raised at the CLI boundary rather than
    # returned from the engine.
    "SanitizationError",
    # Raised in the team's own Dagster process by the module `transform
    # orchestration eject` writes, when it loads, never by the engine (#1751).
    "ScheduleRefusedError",
    # Raised in the Dagster process by a partitioned run, before dbt builds
    # (#1740): Dagster records it as the step's failure, and the engine never
    # raises it.
    "PartitionedRunRefusedError",
    # `dex config set` or `unset` refusing a change that would break the file.
    # The config verbs run before any engine exists and have no DexEngine method,
    # so a host never reaches it; it is a RequestError, which a host does import.
    "ConfigChangeRefusedError",
    # Control flow inside row-population attribution, never a boundary event:
    # every one is caught and rendered as the `reason` on a finding that reports
    # it could not attribute a change. A consumer reads that field, not this type.
    "UnattributableError",
    # Control flow inside multiset compare. Callers catch it and render
    # reason_code. It is not a boundary type.
    "_NotCheckedError",
    # The same, one level up: `transform compare` reports it as a reason_code.
    "_NotComparableError",
    # The rest of the transform surface. A host that drives transform in process
    # can hit InitError, MutationError, PlacementRefusedError,
    # ProdTargetRefusedError and PropagationRefusedError, and catches them as
    # DexError, or RequestError where they are one. Each leaves this list when a
    # host has to tell it apart, as the scaffold refusals did (#514) and then the
    # ones the authoring and build methods raise (#583).
    # Transform/artifact isolation control flow (hosts catch DexError or
    # use isolate_on_collision=True). ForeignInvocationError is the same
    # family: the artifacts belong to another invocation.
    "ArtifactCollisionError",
    "ForeignInvocationError",
    "InitError",
    "MutationError",
    "PlacementRefusedError",
    "ProdTargetRefusedError",
    "PropagationRefusedError",
    "RewriteError",
    # A RewriteError that needs a decision about the model: reconcile reads it to
    # code the advisory `column_read_by_logic`, and elsewhere it is a RewriteError.
    "DecisionNeededError",
    # Caught before a caller sees it: a confirmed rename the project never names
    # becomes an advisory coded `already_reflected` (#2054).
    "NothingToRenameError",
    "TestScaffoldError",
    # Never leaves select_list: it becomes SelectList.reason.
    "_UnresolvedError",
}


def test_every_refusal_a_host_can_hit_is_importable_from_the_package_root():
    """Typed is not enough; a consumer has to be able to name the type.

    A refusal that is a distinct class but not exported leaves a host matching on
    prose, and prose is not an interface anyone owes stability on. Rewording an
    error message then silently changes which branch a consumer takes, which is a
    behavior change nothing in this repo would catch.
    """

    missing = sorted(
        cls.__name__
        for cls in _every_refusal_class()
        if cls.__name__ not in INTERNAL_REFUSALS and cls.__name__ not in public.__all__
    )
    assert missing == [], (
        "these refusals are typed but not importable from exmergo_dex_core, so a "
        "consumer has to match on message prose to branch on them: "
        f"{missing}. Export them, or add them to INTERNAL_REFUSALS with a reason."
    )


def test_the_prerequisite_family_is_what_a_host_retries_on():
    """The distinction the export gap cost a consumer real money to discover.

    A prerequisite refusal means state is missing and a named command creates it,
    so a caller can resolve it automatically and retry. A connector failure means
    the warehouse is unreachable. Both are DexError, and catching DexError cannot
    tell them apart, which is the whole reason these two families exist.
    """

    from exmergo_dex_core import (
        CacheRequiredError,
        ConnectorError,
        NoBaselineError,
        PrerequisiteError,
        ScaffoldPrerequisiteError,
    )

    for cls in (CacheRequiredError, NoBaselineError, ScaffoldPrerequisiteError):
        assert issubclass(cls, PrerequisiteError), cls
        assert not issubclass(cls, ConnectorError), cls

    from exmergo_dex_core.adapters.duckdb import DuckDBReadOnlyError

    assert issubclass(DuckDBReadOnlyError, ConnectorError)
    assert not issubclass(DuckDBReadOnlyError, PrerequisiteError)


def test_a_scaffold_refusal_says_what_clears_it():
    """Three things stop a scaffold, and a host does something different about
    each: run the named ``explore`` command and retry, change the name, or stop
    and have someone edit the sources file (#514). Every one of them is a
    ``ScaffoldError``, so a caller catching the base still sees them all, and
    the two that are not the caller's input also carry the family that says
    what clears them.
    """

    from exmergo_dex_core import (
        PrerequisiteError,
        ScaffoldError,
        ScaffoldPrerequisiteError,
        SourcesFileError,
    )

    assert issubclass(ScaffoldPrerequisiteError, ScaffoldError)
    assert issubclass(ScaffoldPrerequisiteError, PrerequisiteError)
    assert issubclass(SourcesFileError, ScaffoldError)
    assert issubclass(SourcesFileError, ConfigurationError)
    # The bare base is the caller's input and carries neither family.
    assert not issubclass(ScaffoldError, PrerequisiteError)
    assert not issubclass(ScaffoldError, ConfigurationError)


def test_a_missing_credential_is_not_a_connector_failure():
    """Deliberate, and the opposite of what the family names suggest at a glance.

    A host backs off and retries on ConnectorError. A credential that was never
    configured will not appear on retry, and the message names the config that
    fixes it, so filing it under the retry family would send hosts down a loop
    that cannot terminate.
    """

    from exmergo_dex_core import ConnectorError, CredentialDiscoveryError, DexError

    assert issubclass(CredentialDiscoveryError, DexError)
    assert not issubclass(CredentialDiscoveryError, ConnectorError)


def test_a_backend_author_can_import_what_the_protocol_tells_them_to_raise():
    """`Store.load_plan` is documented as raising PlanNotFoundError.

    A third-party backend cannot satisfy that from a private module, so the name
    has to be public for the storage contract to be implementable at all.
    """

    from exmergo_dex_core import PlanNotFoundError
    from exmergo_dex_core.storage.base import Store

    assert "PlanNotFoundError" in Store.load_plan.__doc__
    assert issubclass(PlanNotFoundError, DexError)


def test_the_hosted_semantic_refusals_are_importable_from_the_package_root():
    # The documented catch for the hosted semantic path. Reaching them through
    # exmergo_dex_core.explore.semantic makes a consumer depend on a module
    # layout that is not public surface.
    assert issubclass(public.SemanticQueryRefusedError, public.SemanticBackendError)
    assert issubclass(public.SemanticBackendError, DexError)


def test_what_the_authoring_and_build_methods_refuse_with_is_importable():
    # #583: each was raised by a public method and importable only from the module
    # that defines it.
    for name in (
        "BuildFailedError",
        "DbtParseError",
        "DbtProjectError",
        "DbtRunError",
        "DevTargetError",
        "EditValidationError",
    ):
        assert name in public.__all__
        assert issubclass(getattr(public, name), DexError), name


def test_the_configuration_family_still_catches_as_value_error():
    # These raised bare ValueError before they were typed. A consumer written
    # against that API keeps working; that is the point of adding the type rather
    # than trading one breaking change for another.
    for cls in (
        public.PlanNotFoundError,
        ConfigurationError,
        RequestError,
        NoConnectorSelectedError,
        RepoRootRequiredError,
        StoreRequiredError,
    ):
        assert issubclass(cls, ValueError), cls
        assert issubclass(cls, DexError), cls


def test_configuration_error_is_the_same_class_through_both_import_paths():
    assert ConfigurationError is _ConfigurationError


# --- the refusals reachable from the public API without a repo root -----------


def test_no_connector_selected_is_typed():
    engine = DexEngine(store=MemoryStore())
    with pytest.raises(NoConnectorSelectedError) as refusal:
        engine.connect_test()
    assert "connector" in str(refusal.value)


def test_a_missing_repo_root_names_what_needed_it():
    engine = DexEngine(
        connector="duckdb", path="x.duckdb", config=DexConfig(connector="duckdb")
    )
    with pytest.raises(RepoRootRequiredError) as refusal:
        engine.project_dir()
    assert "repo root" in str(refusal.value)


def test_a_metered_connector_with_no_store_is_typed():
    from exmergo_dex_core.connect import _require_store

    with pytest.raises(StoreRequiredError) as refusal:
        _require_store(None, "bigquery")
    assert "spend ledger" in str(refusal.value)


def test_an_unusable_column_in_the_call_is_a_request_error(duckdb_file: Path):
    pytest.importorskip("sklearn")
    with DexEngine(
        connector="duckdb",
        path=str(duckdb_file),
        config=DexConfig(connector="duckdb"),
        store=MemoryStore(),
    ) as engine:
        engine.map()
        with pytest.raises(RequestError) as refusal:
            engine.cluster("customers", features=["email"])
    # Bad input rather than missing input: the object is profiled and the column
    # exists, the call just asked to cluster on text.
    assert "not numeric" in str(refusal.value)


def test_an_unprofiled_object_is_still_catchable_as_dex_error(duckdb_file: Path):
    # Deliberately not a RequestError: the fix is a dex command (`explore map`),
    # not a corrected argument, and the refusal says so. What matters to a
    # consumer is that one catch covers both.
    pytest.importorskip("sklearn")
    with DexEngine(
        connector="duckdb",
        path=str(duckdb_file),
        config=DexConfig(connector="duckdb"),
        store=MemoryStore(),
    ) as engine:
        engine.map()
        with pytest.raises(DexError) as refusal:
            engine.cluster("no_such_table")
    assert "no_such_table" in str(refusal.value)


def test_an_injected_connection_for_duckdb_is_a_configuration_error():
    from exmergo_dex_core import ConnectionSource

    engine = DexEngine(
        connector="duckdb",
        path="x.duckdb",
        config=DexConfig(connector="duckdb"),
        store=MemoryStore(),
        connection=ConnectionSource(connect=lambda: object()),
    )
    with pytest.raises(ConfigurationError) as refusal:
        engine.connect_test()
    assert "duckdb" in str(refusal.value)


# --- which door a warehouse refusal came through (#524) ----------------------


def test_naming_a_refusal_keeps_the_door_it_came_through():
    """`naming()` rebuilds the exception, and the rebuilt one is what reaches
    the envelope. An attribute it did not carry would pass every adapter-level
    test and vanish on the profile path, which is the one that names."""

    from exmergo_dex_core import StatementStage, WarehouseQueryError

    refused = WarehouseQueryError("Bad int64 value: pending", stage=StatementStage.RUN)
    named = refused.naming("test-proj.shop.events")

    assert named is not refused
    assert named.reading == "test-proj.shop.events"
    assert named.stage is StatementStage.RUN
    # Named twice, the first name still wins, and the stage is still there.
    assert named.naming("elsewhere").stage is StatementStage.RUN


def test_the_stage_is_a_field_and_never_text():
    """The text is what a host matched on before this existed, so the stage must
    not move it: a refusal reads the same whichever door it came through, and a
    connector that names no stage builds the same exception it always did."""

    from exmergo_dex_core import StatementStage
    from exmergo_dex_core.adapters.base import warehouse_refusal

    message = "Unrecognized name: n at [1:12]\n  SELECT 1 / n\n         ^"
    plain = warehouse_refusal(message)
    planned = warehouse_refusal(message, stage=StatementStage.PLAN)
    coded = warehouse_refusal(message, code="42703", stage=StatementStage.RUN)

    assert plain.stage is None
    assert planned.stage is StatementStage.PLAN
    assert str(planned) == str(plain)
    assert coded.stage is StatementStage.RUN
    assert str(coded) == f"{plain} [42703]"
    assert StatementStage.PLAN == "plan"
    assert StatementStage.RUN == "run"


# --- who authored the refused statement (#716) ------------------------------


def test_caller_authored_refusal_says_the_statement():
    """Statements dex builds say 'dex built'; a statement the caller authored
    says 'the warehouse refused the statement', so an agent is not led to believe
    dex was the author of its own SQL."""

    from exmergo_dex_core import StatementStage, WarehouseQueryError
    from exmergo_dex_core.values_free import withhold_error

    dex_authored = WarehouseQueryError(
        "Column with name missing does not exist",
        stage=StatementStage.RUN,
    )
    assert dex_authored.authored_by == "dex"
    assert str(dex_authored) == (
        "the warehouse refused a statement dex built: "
        "Column with name missing does not exist"
    )

    caller_authored = dex_authored.caller_authored()
    assert caller_authored is not dex_authored
    assert caller_authored.authored_by == "caller"
    assert caller_authored.stage is StatementStage.RUN
    assert str(caller_authored) == (
        "the warehouse refused the statement: Column with name missing does not exist"
    )

    # Idempotent
    assert caller_authored.caller_authored() is caller_authored

    # Preserved through naming()
    named = caller_authored.naming("raw_listings")
    assert named.authored_by == "caller"
    assert str(named) == (
        "the warehouse refused the statement while reading raw_listings: "
        "Column with name missing does not exist"
    )

    # Dex-authored naming() preserves authored_by="dex"
    dex_named = dex_authored.naming("raw_listings")
    assert dex_named.authored_by == "dex"
    assert str(dex_named) == (
        "the warehouse refused a statement dex built while reading raw_listings: "
        "Column with name missing does not exist"
    )

    # Preserved through withhold_error() in values-free mode
    withheld = withhold_error(caller_authored)
    assert isinstance(withheld, WarehouseQueryError)
    assert withheld.authored_by == "caller"
    assert str(withheld).startswith("the warehouse refused the statement")
    assert "dex built" not in str(withheld)
