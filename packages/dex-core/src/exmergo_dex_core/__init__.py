"""exmergo-dex-core: the portable analytics-engineering engine behind dex.

Two surfaces over one engine. :class:`DexEngine` is the programmatic API:

    from exmergo_dex_core import DexEngine

    with DexEngine(connector="duckdb", path="shop.duckdb") as eng:
        mapped = eng.map()
        rows = eng.query("select status, count(*) from orders group by status")

Nothing above touches disk: the default store keeps state in the process, so
importing this package cannot leave a ``.dex/`` directory in a consumer's repo.
:meth:`DexEngine.from_repo` is the opt-in to a project on disk.

The command contract in :mod:`exmergo_dex_core.cli` is the other surface, and it
is the first consumer of the first: every agent surface (SKILL.md, AGENTS.md) is
a thin wrapper over it, and it runs the same code a library call does.

A process serving more than one end user supplies the connection too, so each
request reaches the warehouse as its own principal rather than as the container:

    from exmergo_dex_core import ConnectionSource, DexEngine

    with DexEngine(
        connector="snowflake",
        config=cfg,
        store=store,
        connection=ConnectionSource(connect=lambda: user_conn),
    ) as eng:
        ...

A hosted dbt Cloud Semantic Layer has a credential of its own, supplied the same
way with :class:`SemanticSource`. That surface needs nothing on the filesystem: no
project, no store, no connector.

Read :class:`DexEngine`'s docstring before wiring this into a service. One engine
belongs to one principal and one session, an engine given an explicit config never
reads one from disk, and supplying a credential supplies identity but never the
cost guard; all three matter the moment a process serves more than one user.
"""

from __future__ import annotations

from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING

# Names are resolved on first access rather than imported here, for two reasons.
# The dialect engine and the dbt reader live behind connector extras, so eager
# imports would make a bare `pip install exmergo-dex-core` fail at import rather
# than at the first feature that needs one. And the CLI runs as a fresh
# subprocess per command, so keeping package import to almost nothing is free
# latency on every invocation.
_EXPORTS = {
    "MirrorDependencyError": "mirror.writer",
    "MirrorError": "mirror.writer",
    "MirrorGuardError": "mirror.writer",
    "MirrorInterruptedError": "mirror.writer",
    "MirrorRequestError": "mirror.writer",
    "MotherDuckConnectionError": "adapters.motherduck",
    "MotherDuckTokenMissingError": "connect",
    "SetupResult": "onboarding",
    "BaselineUnreadableError": "maintain.commands",
    "BudgetExhaustedError": "results",
    "GuardedBuildError": "guards.sql_guard",
    "BuildEvidenceError": "transform.evidence",
    "BuildFailedError": "transform.commands",
    "CacheLock": "storage",
    "CacheRequiredError": "explore.commands",
    "CacheUnreadableError": "storage.base",
    "CeilingRequiredError": "guards.cost_guard",
    "ClusterDependencyError": "explore.cluster",
    "ClusterError": "explore.cluster",
    "CodeLocationLoadError": "transform.orchestration_load_check",
    "ColumnProfile": "cache",
    "ConfigEditError": "config_document",
    "ConfigurationError": "errors",
    "ConfirmationRequest": "results",
    "ConfirmationRequiredError": "guards.cost_guard",
    "ConnectionSource": "connect",
    "ConnectorError": "errors",
    "Cost": "envelope",
    "CostGuardError": "guards.cost_guard",
    "CubeDependencyError": "cube.dependency",
    "CubeTransportDependencyError": "cube.transport",
    "CredentialDiscoveryError": "connect",
    "DEMO_FILENAME": "demo",
    "DagsterDependencyError": "dagster_dependency",
    "DbtParseError": "transform.commands",
    "DbtProjectError": "dbt_project",
    "DbtRunError": "transform.build",
    "DbtStoppedAtBudgetError": "transform.build",
    "DiagnoseCodesError": "maintain.diagnosis_codes",
    "Dataset": "cache",
    "DeclarationError": "transform.declarations",
    "DemoDependencyError": "demo",
    "DemoError": "demo",
    "DemoPathError": "demo",
    "DevBuildLoadError": "transform.orchestration_build",
    "DevTargetError": "transform.dev_target",
    "DemoTargetExistsError": "demo",
    "DexCache": "cache",
    "DexConfig": "config",
    "DexEngine": "engine",
    "DexComponentError": "orchestration_templates",
    "DexError": "errors",
    "EditValidationError": "transform.validate",
    "EjectError": "transform.orchestration_eject",
    "DialectDependencyError": "guards.dialect",
    "Document": "storage",
    "ElementaryLayoutError": "maintain.elementary_layouts",
    "ElementaryReadError": "maintain.elementary_refusals",
    "ExpectationError": "transform.expected_change",
    "ExploreStore": "storage",
    "FilesystemStore": "storage",
    "FoldInputError": "maintain.incidents",
    "HistoryUnreadableError": "maintain.commit_history",
    "IncompatibleArtifactsError": "transform.artifact_runtime",
    "InvalidConfigError": "config_document",
    "LedgerUnreadableError": "guards.cost_guard",
    "LockScope": "storage",
    "MaintainStore": "storage",
    "MemoryStore": "storage",
    "MermaidDiagram": "explore.diagram",
    "MetricViewDependencyError": "metric_views.dependency",
    "SemanticViewDependencyError": "semantic_views.dependency",
    "MissingPackagesError": "transform.build",
    "PlanDeclaresMissingPackagesError": "transform.build",
    "BridgeError": "transform.semantic_bridge",
    "ConversionError": "metric_views.ossie_bridge",
    "RepairRefusedError": "transform.package_repair",
    "ModelVersionError": "transform.model_versions",
    "NoBaselineError": "maintain.commands",
    "NoConnectorSelectedError": "errors",
    "OssieDependencyError": "ossie.loader",
    "OrchestrationBuildError": "transform.orchestration_build",
    "OverCeilingError": "guards.cost_guard",
    "LineageSelectorError": "explore.lineage_select",
    "GraphFileError": "graph_check",
    "Paradigm": "envelope",
    "PlanDigestMismatchError": "transform.portable",
    "PlanDocumentError": "transform.portable",
    "PlanError": "transform.plans",
    "PlanNotFoundError": "transform.plans",
    "PrerequisiteError": "errors",
    "ProjectError": "errors",
    "QueryNotAllowedError": "maintain.dagster_runs",
    "QueryRefusedError": "guards.query_firewall",
    "Relationship": "cache",
    "RepoRootRequiredError": "errors",
    "RequestError": "errors",
    "PayloadDeclarationError": "payload_columns",
    "RawLogError": "raw_log",
    "ShapeRefusedError": "errors",
    "UndeclaredPopulationChangeError": "errors",
    "Result": "results",
    "ScaffoldError": "transform.scaffold",
    "RawLogRecipeError": "transform.raw_log_recipes",
    "ScheduleFileError": "orchestration_schedule",
    "ScaffoldPrerequisiteError": "transform.scaffold",
    "ScopeError": "connect",
    "SlayerDependencyError": "slayer.dependency",
    "SemanticBackendError": "explore.semantic",
    "SemanticLayerError": "explore.semantic",
    "SemanticQueryRefusedError": "explore.semantic",
    "SemanticSource": "connect",
    "SessionCeilingDecisionRequiredError": "guards.cost_guard",
    "Snapshot": "maintain.snapshot",
    "SourcesFileError": "transform.scaffold",
    "SpendHistory": "storage",
    "SpendLock": "storage",
    "SpendLockTimeoutError": "guards.cost_guard",
    "StatementStage": "errors",
    "Store": "storage",
    "StoreContext": "storage",
    "StoreFactory": "storage",
    "StoreRequiredError": "errors",
    "ResultMode": "values_free",
    "ValuesFreeCode": "values_free",
    "ValuesFreeError": "values_free",
    "WarehouseQueryError": "errors",
    "generate_demo_warehouse": "demo",
    "render_er_mermaid": "explore.diagram",
    "to_envelope": "results",
}

if TYPE_CHECKING:  # what a type checker and an IDE see; never run
    from .adapters.motherduck import (
        MotherDuckConnectionError,
    )
    from .cache import ColumnProfile, Dataset, DexCache, Relationship
    from .config import DexConfig
    from .config_document import ConfigEditError, InvalidConfigError
    from .connect import (
        ConnectionSource,
        CredentialDiscoveryError,
        MotherDuckTokenMissingError,
        ScopeError,
        SemanticSource,
    )
    from .cube.dependency import CubeDependencyError
    from .cube.transport import CubeTransportDependencyError
    from .dagster_dependency import DagsterDependencyError
    from .dbt_project import DbtProjectError
    from .demo import (
        DEMO_FILENAME,
        DemoDependencyError,
        DemoError,
        DemoPathError,
        DemoTargetExistsError,
        generate_demo_warehouse,
    )
    from .engine import DexEngine
    from .envelope import Cost, Paradigm
    from .errors import (
        ConfigurationError,
        ConnectorError,
        DexError,
        NoConnectorSelectedError,
        PrerequisiteError,
        ProjectError,
        RepoRootRequiredError,
        RequestError,
        ShapeRefusedError,
        StatementStage,
        StoreRequiredError,
        UndeclaredPopulationChangeError,
        WarehouseQueryError,
    )
    from .explore.cluster import ClusterDependencyError, ClusterError
    from .explore.commands import CacheRequiredError
    from .explore.diagram import MermaidDiagram, render_er_mermaid
    from .explore.lineage_select import LineageSelectorError
    from .explore.semantic import (
        SemanticBackendError,
        SemanticLayerError,
        SemanticQueryRefusedError,
    )
    from .graph_check import GraphFileError
    from .guards.cost_guard import (
        CeilingRequiredError,
        ConfirmationRequiredError,
        CostGuardError,
        LedgerUnreadableError,
        OverCeilingError,
        SessionCeilingDecisionRequiredError,
        SpendLockTimeoutError,
    )
    from .guards.dialect import DialectDependencyError
    from .guards.query_firewall import QueryRefusedError
    from .guards.sql_guard import GuardedBuildError
    from .maintain.commands import BaselineUnreadableError, NoBaselineError
    from .maintain.commit_history import HistoryUnreadableError
    from .maintain.dagster_runs import QueryNotAllowedError
    from .maintain.diagnosis_codes import DiagnoseCodesError
    from .maintain.elementary_layouts import ElementaryLayoutError
    from .maintain.elementary_refusals import ElementaryReadError
    from .maintain.incidents import FoldInputError
    from .maintain.snapshot import Snapshot
    from .metric_views.dependency import MetricViewDependencyError
    from .metric_views.ossie_bridge import ConversionError
    from .mirror.writer import (
        MirrorDependencyError,
        MirrorError,
        MirrorGuardError,
        MirrorInterruptedError,
        MirrorRequestError,
    )
    from .onboarding import SetupResult
    from .orchestration_schedule import ScheduleFileError
    from .orchestration_templates import DexComponentError
    from .ossie.loader import OssieDependencyError
    from .payload_columns import PayloadDeclarationError
    from .raw_log import RawLogError
    from .results import (
        BudgetExhaustedError,
        ConfirmationRequest,
        Result,
        to_envelope,
    )
    from .semantic_views.dependency import SemanticViewDependencyError
    from .slayer.dependency import SlayerDependencyError
    from .storage import (
        CacheLock,
        CacheUnreadableError,
        Document,
        ExploreStore,
        FilesystemStore,
        LockScope,
        MaintainStore,
        MemoryStore,
        SpendHistory,
        SpendLock,
        Store,
        StoreContext,
        StoreFactory,
    )
    from .transform.artifact_runtime import IncompatibleArtifactsError
    from .transform.build import (
        DbtRunError,
        DbtStoppedAtBudgetError,
        MissingPackagesError,
        PlanDeclaresMissingPackagesError,
    )
    from .transform.commands import BuildFailedError, DbtParseError
    from .transform.dev_target import DevTargetError
    from .transform.evidence import BuildEvidenceError
    from .transform.expected_change import ExpectationError
    from .transform.model_versions import ModelVersionError
    from .transform.orchestration_build import (
        DevBuildLoadError,
        OrchestrationBuildError,
    )
    from .transform.orchestration_eject import EjectError
    from .transform.orchestration_load_check import CodeLocationLoadError
    from .transform.package_repair import RepairRefusedError
    from .transform.plans import PlanError, PlanNotFoundError
    from .transform.portable import PlanDigestMismatchError, PlanDocumentError
    from .transform.raw_log_recipes import RawLogRecipeError
    from .transform.scaffold import (
        ScaffoldError,
        ScaffoldPrerequisiteError,
        SourcesFileError,
    )
    from .transform.semantic_bridge import BridgeError
    from .transform.validate import EditValidationError
    from .values_free import ResultMode, ValuesFreeCode, ValuesFreeError

try:
    __version__ = version("exmergo-dex-core")
except PackageNotFoundError:
    # Running from a source tree with no installed distribution metadata.
    __version__ = "0.0.0"

# Spelled out rather than derived from `_EXPORTS` so a reader (and a type
# checker) sees the public surface without executing anything. `tests/
# test_engine.py` asserts the two stay in step and that every name resolves.
__all__ = [
    "DEMO_FILENAME",
    "BaselineUnreadableError",
    "BridgeError",
    "BudgetExhaustedError",
    "BuildEvidenceError",
    "BuildFailedError",
    "CacheLock",
    "CacheRequiredError",
    "CacheUnreadableError",
    "CeilingRequiredError",
    "ClusterDependencyError",
    "ClusterError",
    "CodeLocationLoadError",
    "ColumnProfile",
    "ConfigEditError",
    "ConfigurationError",
    "ConfirmationRequest",
    "ConfirmationRequiredError",
    "ConnectionSource",
    "ConnectorError",
    "ConversionError",
    "Cost",
    "CostGuardError",
    "CredentialDiscoveryError",
    "CubeDependencyError",
    "CubeTransportDependencyError",
    "DagsterDependencyError",
    "Dataset",
    "DbtParseError",
    "DbtProjectError",
    "DbtRunError",
    "DbtStoppedAtBudgetError",
    "DeclarationError",
    "DemoDependencyError",
    "DemoError",
    "DemoPathError",
    "DemoTargetExistsError",
    "DevBuildLoadError",
    "DevTargetError",
    "DexCache",
    "DexComponentError",
    "DexConfig",
    "DexEngine",
    "DexError",
    "DiagnoseCodesError",
    "DialectDependencyError",
    "Document",
    "EditValidationError",
    "EjectError",
    "ElementaryLayoutError",
    "ElementaryReadError",
    "ExpectationError",
    "ExploreStore",
    "FilesystemStore",
    "FoldInputError",
    "GraphFileError",
    "GuardedBuildError",
    "HistoryUnreadableError",
    "IncompatibleArtifactsError",
    "InvalidConfigError",
    "LedgerUnreadableError",
    "LineageSelectorError",
    "LockScope",
    "MaintainStore",
    "MemoryStore",
    "MermaidDiagram",
    "MetricViewDependencyError",
    "MirrorDependencyError",
    "MirrorError",
    "MirrorGuardError",
    "MirrorInterruptedError",
    "MirrorRequestError",
    "MissingPackagesError",
    "ModelVersionError",
    "MotherDuckConnectionError",
    "MotherDuckTokenMissingError",
    "NoBaselineError",
    "NoConnectorSelectedError",
    "OrchestrationBuildError",
    "OssieDependencyError",
    "OverCeilingError",
    "Paradigm",
    "PayloadDeclarationError",
    "PlanDeclaresMissingPackagesError",
    "PlanDigestMismatchError",
    "PlanDocumentError",
    "PlanError",
    "PlanNotFoundError",
    "PrerequisiteError",
    "ProjectError",
    "QueryNotAllowedError",
    "QueryRefusedError",
    "RawLogError",
    "RawLogRecipeError",
    "Relationship",
    "RepairRefusedError",
    "RepoRootRequiredError",
    "RequestError",
    "Result",
    "ResultMode",
    "ScaffoldError",
    "ScaffoldPrerequisiteError",
    "ScheduleFileError",
    "ScopeError",
    "SemanticBackendError",
    "SemanticLayerError",
    "SemanticQueryRefusedError",
    "SemanticSource",
    "SemanticViewDependencyError",
    "SessionCeilingDecisionRequiredError",
    "SetupResult",
    "ShapeRefusedError",
    "SlayerDependencyError",
    "Snapshot",
    "SourcesFileError",
    "SpendHistory",
    "SpendLock",
    "SpendLockTimeoutError",
    "StatementStage",
    "Store",
    "StoreContext",
    "StoreFactory",
    "StoreRequiredError",
    "UndeclaredPopulationChangeError",
    "ValuesFreeCode",
    "ValuesFreeError",
    "WarehouseQueryError",
    "__version__",
    "generate_demo_warehouse",
    "render_er_mermaid",
    "to_envelope",
]


def __getattr__(name: str):
    module = _EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    return getattr(import_module(f".{module}", __name__), name)


def __dir__() -> list[str]:
    return list(__all__)
