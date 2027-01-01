"""Maintain orchestration, in two layers.

The lower layer is the run functions: they take an :class:`~..engine.DexEngine`,
load the baseline and the project, drive the drift engine, and return a record
from :mod:`.results`. The upper layer is the ``cmd_*`` shims: argparse in,
envelope out.

Only this layer reaches the store; the detectors in ``drift.py`` stay pure
comparisons so they are testable without a warehouse. Detection commands save
their findings as a drift report so the stateless ``reconcile`` has one to read.

**The project is read through its tier, never through a format's module.** The
four detection commands ask ``MaintainProject`` for the two snapshot layers, which
is what lets a format that is not a dbt project be a drift baseline. They share
``_read_layers`` for that, so there is one definition of what counts as reading a
project and one place that decides which failures degrade and which refuse.

``reconcile`` is the exception, and deliberately so. It does not want a layer, it
wants the project's file surface: the two mechanical write paths look up
``models/staging/stg_<table>.*`` in it, and the plan store records the directory
the edits were pinned against. Neither is expressible in tier 2, and widening tier
2 to carry them would put a bag of file paths and file contents on the contract,
which a format with no files could not produce. A tier no non-dbt format can reach
is a tier that format does not have, so ``reconcile`` asks the *write* tier
instead and degrades to proposal-only when a format declines it.
"""

from __future__ import annotations

import argparse
import contextlib
import dataclasses
from collections import Counter
from collections.abc import Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

from pydantic import ValidationError

from .. import command_args, model_scope
from .. import envelope as env
from ..adapters.base import name_list
from ..config import pii_override_paths
from ..engine_version import state_version_warning
from ..errors import (
    DexError,
    PrerequisiteError,
    ProjectError,
    RepoRootRequiredError,
    RequestError,
)
from ..guards import dialect as dialect_guard
from ..guards.cost_guard import ConfirmationRequiredError
from ..guards.dialect import DialectDependencyError
from ..node_ids import NodeIds
from ..results import ConfirmationRequest, to_envelope
from ..storage import Document, FilesystemStore, MaintainStore, Store, readable_cache
from ..values_free import ResultMode
from . import acknowledgements as ack_mod
from . import advance as advance_mod
from . import declaration_keys as declaration_keys_mod
from . import declared_facts as facts_mod
from . import drift as drift_mod
from . import finding_identity, orchestration_contract, shape_readers
from . import foreign_keys as fk_mod
from . import metric_limits as limits_mod
from . import package_relations as package_mod
from . import provenance as provenance_mod
from . import raw_logs as raw_logs_mod
from . import selection as selection_mod
from . import shape_drift as shape_mod
from . import snapshot as snapshot_mod
from . import stale_profiles as stale_mod
from . import verify as verify_mod
from . import withheld as withheld_mod
from .coverage_schedule import schedule_not_read
from .drift_codes import DriftCode
from .results import (
    CoverageResult,
    DriftResult,
    LayerFingerprint,
    ReconcileResult,
    SnapshotResult,
    VerifyResult,
)

if TYPE_CHECKING:
    from ..adapters.project import ExploreProject, MaintainProject
    from ..cache import DexCache
    from ..dbt_project import ProjectDefinitions
    from ..engine import DexEngine
    from ..transform.plans import PlanEdit, TransformPlan
    from .drift import DriftReport
    from .reconcile import Proposal
    from .snapshot import SemanticLayer, TransformLayer


def _maintain_store(engine: DexEngine) -> MaintainStore:
    return cast(MaintainStore, engine.store)


_SNAPSHOT_HINT = (
    "re-run `maintain snapshot` after each known-good build so drift is measured "
    "against a state someone vouched for"
)

#: Prepended when the baseline really is a file in the user's repo. Advice about
#: git only means something there, and telling a host whose baseline is a row to
#: commit a path would name a file it does not have.
_REVIEWABLE_SNAPSHOT_HINT = "commit .dex/snapshot.json like a lockfile, and "

_NO_SNAPSHOT_ERROR = (
    "no drift baseline yet; run `maintain snapshot` first (ideally right after "
    "a known-good build)"
)


def _read_project(engine: DexEngine) -> tuple[ExploreProject | None, str | None]:
    """The constructed project format, or why there is none.

    The counterpart to :func:`_read_layers` for the commands that want the
    format itself: its tier-1 declarations, or the instance to ask about the
    write tier. Same shape and same reason, so there is one place deciding which
    project failures degrade rather than one per call site.

    ``definitions()`` never raises by contract, but the format holding it still
    has to be built, and construction refuses coordinates it cannot honor: the
    shipped dbt format has no project to read without a repo root. A host
    pointed at a warehouse and a baseline with no repository is an ordinary
    state, and nothing here needs a project to answer at all, so a format that
    cannot be built costs the declarations and the write tier and nothing else.

    Call it once per command and reuse the instance. A project is deliberately
    not held across commands, because a previous command may have rewritten it,
    but the expensive part is memoized inside the instance, so building it twice
    in one command loads it twice.
    """

    try:
        return engine.project_format(), None
    except (ProjectError, RepoRootRequiredError, ValidationError) as exc:
        return None, str(exc)


def _read_layers(
    engine: DexEngine, *, semantic: bool = True
) -> tuple[TransformLayer | None, SemanticLayer | None, str | None]:
    """The current project's snapshot layers, or why there are none.

    Returns ``(transform, semantic, reason)``. ``reason`` describes why the
    layer ``semantic`` actually asked for is unavailable (the transform half
    when ``semantic=False``, otherwise the semantic half), which is what each
    command's warning names and what ``check`` gates its semantic axis on. It
    is ``None`` whenever that layer is present, even if the *other* one is
    not: the two are read independently, so a repository whose
    semantic vendor answers on its own is not blocked by a transformation
    project neither it nor that vendor needs.

    ``semantic=False`` skips the second layer rather than reading and discarding
    it. `maintain schema` needs only the transform half, and on the dbt format
    each accessor runs its own YAML pass over the model tree.

    Three states degrade to a reason and are not errors: no project, an
    unreadable one, and a format narrower than tier 2. Two do not, and are
    deliberately left to propagate. A format that could not be *built* is a
    wiring mistake in a committed file, so every command will hit it and hiding
    it behind a warning would bury the only thing worth fixing. And a repo root
    that was never supplied is caught here rather than left to propagate only
    because a host exploring with no repository at all is an ordinary state, the
    same reason ``definitions()`` may not raise.
    """

    project: MaintainProject | None = None
    transform: TransformLayer | None = None
    transform_reason: str | None = None
    try:
        project = engine.maintain_project()
        if project is None:
            transform_reason = engine.project_tier_note()
        else:
            transform = project.transform_layer()
    except (ProjectError, RepoRootRequiredError, ValidationError) as exc:
        transform_reason = str(exc)

    if not semantic:
        return transform, None, transform_reason

    current: SemanticLayer | None = None
    semantic_reason: str | None = None
    try:
        current = _semantic_layer(engine, project)
    except (ProjectError, RepoRootRequiredError, ValidationError) as exc:
        semantic_reason = str(exc)

    # `semantic_reason` names why the semantic-vendor substitute came
    # back empty; when there was none to try, `transform_reason` is the only
    # explanation on hand (the same project answered, or failed to build,
    # for both), and a caller must still see *some* reason rather than a
    # blank one that reads as success.
    reason = (semantic_reason or transform_reason) if current is None else None
    return transform, current, reason


def _semantic_layer(
    engine: DexEngine, project: MaintainProject | None
) -> SemanticLayer | None:
    """The semantic-axis snapshot, from whichever source answers it.

    Usually ``project`` itself: the semantic vendor defaults to dbt, the same
    format ``transform_layer()`` just came from. A repository that configures a
    different semantic vendor beside it (``semantic.vendor: ossie``) gets that
    source's own fingerprint instead, through the identical seam
    ``_semantic_catalog`` reads on the explore side, rather than a second,
    vendor-specific snapshot section: a table lookup against
    ``SEMANTIC_SOURCE_FACTORIES``, not a name check on which vendor is
    configured.

    Read independently of ``project``, which may be ``None`` or may have failed
    to build its own transform layer: a repository with no dbt project at all and
    ``semantic.vendor: ossie`` still gets a semantic baseline, even though the
    transform half has nothing to answer with.

    The capability is asked for rather than the type: a source that can produce a
    fingerprint satisfies ``SemanticSnapshotSource``, and one that answers only a
    read catalog declines here and is reported as absent by the caller. Asking
    for a *project* tier instead would be asking a semantic source to claim a
    model graph it does not own, and would silently drop the baseline for the
    vendors that correctly refuse to.
    """

    from ..config import SEMANTIC_SOURCE_FACTORIES
    from ..semantic_source import SemanticSnapshotSource

    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    if vendor in SEMANTIC_SOURCE_FACTORIES:
        source = engine.semantic_catalog_source()
        if isinstance(source, SemanticSnapshotSource):
            return source.semantic_layer()
        # Declined, and the configured vendor is still the one semantic layer:
        # falling through to the project would fingerprint the MetricFlow layer
        # the vendor replaced, and report its drift as this one's.
        return None
    if project is None:
        return None
    return project.semantic_layer()


def _vendor_semantic_layer(engine: DexEngine) -> SemanticLayer | None:
    """The configured semantic vendor's own fingerprint, for the grain axis.

    Only where the vendor is its own semantic source: a dbt layer's keys reach
    the grain axis through the project's declarations, and its fingerprint
    captures neither keys nor join arity, so reading it here would cost a pass
    over the model tree for nothing. Never raises: the grain axis runs on its
    measured half without a semantic layer, as it always has.
    """

    from ..config import SEMANTIC_SOURCE_FACTORIES

    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    if vendor not in SEMANTIC_SOURCE_FACTORIES or engine.repo_root is None:
        return None
    try:
        return _semantic_layer(engine, None)
    except (DexError, ValidationError, OSError, ValueError):
        return None


def _native_declared_models(engine: DexEngine) -> tuple[dict[str, Any], list[str]]:
    """The configured semantic vendor's declared models, the `dex` metadata
    `explore profile --use-project` reads (#1346), and what that metadata held
    that could not be read. Empty for dbt's own layer, whose declarations come
    from the manifest. Never raises, like :func:`_vendor_semantic_layer`.
    """

    from ..config import SEMANTIC_SOURCE_FACTORIES

    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    if vendor not in SEMANTIC_SOURCE_FACTORIES or engine.repo_root is None:
        return {}, []
    try:
        from ..explore.semantic import resolve_semantic_layer

        return resolve_semantic_layer(engine, local=True).declared_models()
    except (DexError, ValidationError, OSError, ValueError):
        return {}, []


def _semantic_schema_source(engine: DexEngine):
    """The configured semantic source, where it holds its declarations to the
    warehouse schema itself (``SemanticSchemaSource``), else ``None``.

    Also returns why it could not be built, because a source the vendor names
    and the environment cannot build is a gap in the schema axis that has to be
    said rather than left to read as "nothing declared drifted".
    """

    from ..config import SEMANTIC_SOURCE_FACTORIES
    from ..semantic_source import SemanticSchemaSource

    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    if vendor not in SEMANTIC_SOURCE_FACTORIES or engine.repo_root is None:
        return None, None
    try:
        source = engine.semantic_catalog_source()
    except (DexError, ValidationError) as exc:
        return None, (
            f"the {vendor} semantic layer's declarations were not compared to "
            f"the warehouse schema: {exc}"
        )
    return (source if isinstance(source, SemanticSchemaSource) else None), None


def _native_semantic_vendor(engine: DexEngine) -> bool:
    """Whether a native semantic vendor (not dbt) owns the layer, so a repository
    with no transformation project is a semantic-only repository rather than a
    misconfigured one."""

    from ..config import SEMANTIC_SOURCE_FACTORIES

    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    return vendor in SEMANTIC_SOURCE_FACTORIES


def _declared_schema_drift(
    engine: DexEngine,
    current: list,
    snap: snapshot_mod.Snapshot,
    scope: set[str] | None,
) -> tuple[list[drift_mod.DriftFinding], list[str]]:
    """Schema-axis findings a semantic vendor computes for its own declarations.

    Free: the vendor reads the metadata the axis already captured and opens
    nothing of its own. Scoped like the warehouse half, by identifier.
    """

    source, why_not = _semantic_schema_source(engine)
    if source is None:
        return [], [why_not] if why_not else []
    findings, notes = source.declared_schema_drift(current, snap.warehouse.datasets)
    if scope is not None:
        findings = [f for f in findings if f.identifier in scope]
    return findings, notes


def _composed_definitions(
    engine: DexEngine, project: ExploreProject | None
) -> ProjectDefinitions | None:
    """Declared keys and joins, with a differing semantic vendor's own keys
    folded in additively.

    Takes the project the caller already read rather than resolving one of its
    own: the format is built once per command, and a repo-less host has no
    project to build, so ``None`` in is ``None`` out and the grain survey runs
    on its measured half alone.

    Grain verification (`maintain grain`/`maintain check`) reads declared
    composite keys off ``ProjectDefinitions.declared_composite_keys``, which
    the project's own ``definitions()`` alone never carries for a semantic
    vendor that is not the project: it is never the transformation project that
    method resolves, which is the same fact the explore-side grain channel works
    around in `explore.commands._fold_semantic_layer_keys`. Mirrored here rather
    than imported from there, the way `_semantic_layer` above is its own
    implementation beside `explore.commands._semantic_catalog`: each module
    composes through the same neutral `SemanticLayer.declared_keys()` seam
    rather than one reaching into the other's private helper.

    Additive and silent on every declinable condition, matching
    ``declared_keys()``'s own contract: a format with nothing to add (dbt,
    whose keys already reach here through this same call) returns empty and
    changes nothing.
    """

    if project is None:
        return None
    defs = project.definitions()
    if engine.repo_root is None:
        return defs
    try:
        from ..explore.semantic import resolve_semantic_layer

        layer = resolve_semantic_layer(engine, local=True)
        keys, composite_keys = layer.declared_keys()
    except (DexError, ValueError, OSError):
        return defs
    if not keys and not composite_keys:
        return defs
    return defs.model_copy(
        update={
            "present": True,
            "declared_keys": [*defs.declared_keys, *keys],
            "declared_composite_keys": [*defs.declared_composite_keys, *composite_keys],
        }
    )


class NoBaselineError(PrerequisiteError):
    """A detector was asked to measure drift with nothing to measure against.

    Named for the state rather than for a missing file: on the filesystem
    backend the baseline is `.dex/snapshot.json`, elsewhere it is a row, and the
    fix is the same either way.
    """


class BaselineUnreadableError(PrerequisiteError):
    """A baseline exists and this engine cannot read it.

    Distinct from :class:`NoBaselineError` on purpose. Both remediate the same
    way, so the status is the same, but "you never took a baseline" and "the
    baseline you have is unreadable" are different facts about the deployment,
    and only one of them suggests something went wrong. A host that wants to
    page on the second and not the first can now tell them apart without
    matching on prose.

    Two states reach this one class, and :attr:`schema_version` is how a caller
    separates *them* without matching on prose either. It carries the stored
    version when the document parsed and this engine does not read that version,
    and is ``None`` when the document did not parse at all. Worth separating,
    because they are different operational events: a version this engine does
    not know usually means the deployment rolled forward or back, while a
    document that will not parse is an integrity problem. One class rather than
    two because the remediation is identical, and a host that does not care
    should not have to catch two names to stay correct.
    """

    def __init__(self, message: str, *, schema_version: int | None = None) -> None:
        super().__init__(message)
        #: The stored schema version when the baseline parsed and this engine
        #: does not read that version; ``None`` when it failed to parse at all.
        self.schema_version = schema_version


#: Appended wherever the remedy is a fresh baseline. `maintain snapshot` is free
#: on every connector and cannot really fail, which makes "just re-snapshot"
#: sound costless. The cost is not in dollars: a replacement pins *current* state
#: as known-good, so whatever drifted between the last readable baseline and now
#: is absorbed and never reported again, on any axis. An operator deciding
#: whether to investigate before replacing needs that said before they run it.
_REPLACEMENT_ABSORBS_DRIFT = (
    "note that a replacement pins current state as known-good, so anything that "
    "drifted since the last readable baseline will not be reported"
)


#: Said in values-free mode in place of text dex did not write (a project
#: reader's error, a layer's note), which can quote the file it describes.
_DETAIL_WITHHELD = "detail withheld in values-free mode"


def _baseline_in(
    store: MaintainStore, values_free: bool
) -> tuple[snapshot_mod.Snapshot, Literal["none", "withheld"] | None, list[str]]:
    """The baseline a drift axis reads, what it says about values, and the
    warning where the stored one holds some (#2047).

    In values-free mode a baseline pinned outside it is read with its values
    left out, never as it is and never silently. The stored document is not
    rewritten: that is the user's baseline, and replacing it is their command.
    """

    snap = _require_baseline(store)
    if not values_free:
        return snap, None, []
    if not snap.warehouse.holds_values():
        return snap.without_values(), "none", []
    return (
        snap.without_values(),
        "withheld",
        [
            "the stored baseline holds column values, pinned outside values-free "
            "mode; they were left out of this run, and the stored baseline still "
            "holds them. `maintain snapshot --project-only --values-free` rewrites "
            "it without them and keeps the warehouse baseline drift is measured "
            "against (it re-pins the project's own files as they are now)"
        ],
    )


def _live_datasets(adapter: Any, values_free: bool) -> tuple[list, list]:
    """The warehouse's metadata as the axes compare it, and as it was read.

    In values-free mode a type that spells values out is compared and reported
    by its digest. A semantic vendor holds its declarations to the types as
    read, and its findings are reduced afterwards.
    """

    live = snapshot_mod.warehouse_from_metadata(adapter).datasets
    if not values_free:
        return live, live
    return [snapshot_mod.without_values(d) for d in live], live


def _require_baseline(store: MaintainStore) -> snapshot_mod.Snapshot:
    """The stored baseline, or a refusal that names the command producing one.

    Every drift axis went through the same three lines, and two of the three
    states they could reach were wrong.

    **A corrupt baseline reported as a bad request.** ``load_snapshot`` raises,
    and pydantic's ``ValidationError`` subclasses ``ValueError``, so it fell to
    the CLI catch-all and was classified as a *request* error. That tells an
    operator they typed something wrong when the fix is `maintain snapshot`, and
    it is exactly the retry-versus-stop distinction ``PrerequisiteError`` exists
    to carry.

    **An incompatible baseline was not detected at all.** ``schema_version`` was
    stamped on every write and read by nothing, so a document from a future or
    unknown schema was handed to the detectors as though it were current. The
    failure that produces is the bad kind: not an error, but a drift report
    measured against a shape the engine misunderstood.

    **What the version check does not reach**, stated here because the guarantee
    is narrower than "an incompatible baseline is refused" sounds. The check runs
    on a *parsed* :class:`~.snapshot.Snapshot`, because the store hands back a
    model and the raw document is not the engine's to see (``storage/base.py``).
    So a future version whose shape this model still validates is named exactly,
    and a future version whose shape it rejects arrives as a parse failure
    instead: same refusal, same remediation, but the message cannot say which
    version it came from. Both messages therefore name the possibility. Reading
    the version off the document before validating it would take a contract
    change on ``Store``, which is a wider change than this one.
    """

    try:
        snap = store.load_snapshot()
    except ValueError as exc:
        # ValueError rather than pydantic's ValidationError, which it subclasses.
        # `references/storage.md` requires a backend to raise on a document it
        # cannot parse, and has never named the exception; the store contract is
        # public, and a backend deserializing its own rows raises whatever `json`
        # or its driver raises. Catching only pydantic's error would leave every
        # third-party backend reproducing the exact defect this function fixes,
        # which is the kind of gap that looks fixed from inside this repo.
        detail = (
            f"{exc.error_count()} validation error(s)"
            if isinstance(exc, ValidationError)
            else str(exc)
        )

        def message(why: str) -> str:
            return (
                f"the stored drift baseline could not be read ({why}). It is "
                "either corrupt or written by a newer dex whose shape this engine "
                "does not know. Re-run `maintain snapshot` to replace it, or move "
                "to the dex that wrote it if that is what happened; "
                f"{_REPLACEMENT_ABSORBS_DRIFT}"
            )

        refusal = BaselineUnreadableError(message(detail))
        # The backend's words can quote the document they failed on.
        refusal.values_free_message = message(_DETAIL_WITHHELD)
        raise refusal from exc

    if snap is None:
        raise NoBaselineError(_NO_SNAPSHOT_ERROR)

    if snap.schema_version not in snapshot_mod.SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS:
        supported = ", ".join(
            str(v) for v in sorted(snapshot_mod.SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS)
        )
        # Older and newer are opposite situations with opposite first moves, and
        # one sentence covering both sends half of them the wrong way. dex tells
        # operators to commit `.dex/snapshot.json` like a lockfile, so a baseline
        # newer than the engine reading it is usually a colleague on a newer dex
        # rather than a broken file, and "re-run `maintain snapshot`" resolves it
        # by overwriting *their* baseline with one they can no longer read.
        remedy = (
            "upgrade dex to a version that reads it, or re-run `maintain "
            "snapshot` to replace it at this engine's version, which makes it "
            "unreadable to the newer dex that wrote it: prefer upgrading when "
            "the baseline is committed and shared"
            if snap.schema_version
            > max(snapshot_mod.SUPPORTED_SNAPSHOT_SCHEMA_VERSIONS)
            else "re-run `maintain snapshot` to take a fresh one"
        )
        raise BaselineUnreadableError(
            f"the stored drift baseline is schema version {snap.schema_version}, "
            f"and this engine reads {supported}: {remedy}; "
            f"{_REPLACEMENT_ABSORBS_DRIFT}",
            schema_version=snap.schema_version,
        )

    return snap


def _stored_drift(store: MaintainStore) -> drift_mod.DriftReport | None:
    """The stored drift report, treating one that will not parse as absent.

    The opposite policy from :func:`_require_baseline`, and the reason is the one
    already written down beside ``DRIFT_SCHEMA_VERSION`` in :mod:`.drift`: the
    baseline is *vouched for* and nothing else reproduces it, while a drift
    report is *derived* and `maintain check` regenerates it from the baseline on
    demand. So a document this engine cannot read has a cheap correct answer here
    that the baseline does not have, and that note pre-committed to this one:
    "treat it as absent and rebuild, rather than refuse".

    Both callers already have an absent path, so this widens a handled state
    rather than adding one. ``_record_axes`` discards a report measured against a
    different baseline wholesale, which is the same "throw it away and remeasure"
    it now does for an unparseable one; ``reconcile`` raises
    :class:`NoBaselineError` naming `maintain check`, which is the correct remedy
    for a report that cannot be read as much as for one that was never written.

    ⚠️ Deliberately silent about *which* of the two happened, unlike the cache and
    the baseline. Rebuilding is free and automatic here, so an operator has
    nothing to decide and a warning would be noise on a path that self-heals.
    """

    try:
        return store.load_drift()
    except ValueError:
        # Same convention as `_require_baseline` and `readable_cache`: a backend
        # signals "this document will not parse" with a ValueError, whatever its
        # own deserializer raises. Swallowed rather than classified because the
        # remedy runs itself on the very next line of both callers.
        return None


def _check_pinned_profiles(
    engine: DexEngine,
    warehouse: snapshot_mod.WarehouseBaseline,
    connector: str | None,
) -> stale_mod.ProfileCheck:
    """Leave out each cached relation a plain `maintain check` does not list, then
    drop each cached relation the warehouse's listing no longer holds, then
    replace or refresh each profile that no longer describes its relation.

    Every read is free: the source scope, the warehouse's listing, table metadata
    (the call the schema axis makes) and the dbt runs on disk. Any can be missing,
    and then that part is reported ``unchecked`` rather than skipped silently (see
    :mod:`.stale_profiles`).
    """

    check = stale_mod.ProfileCheck(scope_status="unchecked")
    adapter = None
    if stale_mod.metadata_read_billed(engine, connector):
        # Pinning a cache opened no connection before, and a Serverless
        # workgroup wakes and bills for its catalog: never spent unasked.
        check.schema_reason = "metadata_read_billed"
        check.listing_reason = "metadata_read_billed"
        check.listing_status = "unchecked"
    else:
        try:
            adapter = engine._adapter("maintain snapshot")
        except Exception:  # no connection leaves the check unchecked
            check.schema_reason = "connection_unavailable"
            check.listing_reason = "connection_unavailable"
            check.listing_status = "unchecked"
        else:
            check.schema_status = "checked"

    listing: list[Any] | None = None
    if adapter is not None:
        # The listing is what tells a relation already gone from one that
        # cannot be read this time (#1661); it failing leaves every entry as
        # it is, never dropping on missing evidence. A reused engine's adapter
        # can still hold an earlier command's inventory, which is not evidence
        # for a drop: forget it before reading.
        forget = getattr(adapter, "forget_metadata", None)
        if forget is not None:
            forget()
        listing, check.listing_reason = stale_mod.scope_listing(adapter)
        if listing is not None:
            check.listing_status = "checked"
            check.listed = len(listing)
        else:
            check.listing_status = "unchecked"

    if adapter is None:
        check.scope_reason = check.schema_reason
    elif engine.scopes or engine.datasets or engine.project:
        # The adapter answers for the narrowed scope, and the next plain check
        # lists the committed one.
        check.scope_reason = "connection_narrowed"
    else:
        warehouse.datasets = stale_mod.leave_out_of_scope(
            warehouse.datasets, adapter=adapter, check=check
        )
        left_out = set(check.left_out)
        warehouse.relationships = [
            rel
            for rel in warehouse.relationships
            if left_out.isdisjoint((rel.from_dataset, rel.to_dataset))
        ]

    builds = _last_builds(engine, connector, check)
    warehouse.datasets = stale_mod.check_pinned(
        warehouse.datasets,
        adapter=adapter,
        listing=listing,
        builds=builds,
        connector=connector,
        check=check,
    )
    dropped = {
        entry.identifier for entry in check.stale if entry.reason == "relation_gone"
    }
    if dropped or any(entry.reason == "schema_changed" for entry in check.stale):
        warehouse.relationships = stale_mod.prune_relationships(
            warehouse.relationships, warehouse.datasets, dropped
        )
    return check


def _last_builds(
    engine: DexEngine, connector: str | None, check: stale_mod.ProfileCheck
) -> dict[str, str] | None:
    """Each relation's last successful dbt build, with ``check`` told whether it
    could be read."""

    builds: dict[str, str] | None = None
    try:
        project = engine.maintain_project()
    except (ProjectError, RepoRootRequiredError, ValidationError):
        project = None
    if project is None:
        check.builds_reason = "no_project"
    elif project.name != "dbt":
        check.builds_reason = "not_dbt"
    else:
        try:
            project_dir = Path(engine.project_dir())
        except (ProjectError, RepoRootRequiredError):
            check.builds_reason = "no_project"
        else:
            builds, check.builds_reason, check.unattributed_builds = (
                stale_mod.last_builds(project_dir, connector)
            )
            if builds is not None:
                check.builds_status = "checked"
                check.built_relations = len(builds)
    return builds


def snapshot(
    engine: DexEngine,
    *,
    project_only: bool = False,
    findings: list[str] | None = None,
    relations: list[str] | None = None,
    result_mode: ResultMode | None = None,
) -> SnapshotResult:
    """Capture the known-good baseline every drift axis is measured against.

    Prefers the exploration cache, which carries the grain and cardinality
    signals metadata alone cannot see, after dropping each cached relation the
    warehouse's listing no longer holds (#1661) and checking each remaining
    cached profile against the relation's free metadata and its last build
    (#1518); falls back to a metadata-only capture
    (free on every connector, so no handshake) and says so, because a
    metadata-only baseline silently disarms two of the four axes.

    In values-free mode the baseline is stored with no value read from a table,
    whatever the cache or the carried-forward baseline held (#2047).

    ``findings`` (ids) and ``relations`` advance only the parts of the baseline they
    name and carry the rest forward (#2049, :func:`_advance`).
    """

    if findings is not None or relations is not None:
        if project_only:
            raise RequestError(
                "`--project-only` re-pins every project layer and no relation, so it "
                "cannot be combined with `--finding` or `--relation`"
            )
        return _advance(engine, findings, relations, result_mode)

    mode = engine.resolve_result_mode(result_mode)
    values_free = mode is ResultMode.VALUES_FREE
    store = _maintain_store(engine)
    config = engine.config
    warnings: list[str] = []
    profile_check: stale_mod.ProfileCheck | None = None
    warehouse_pinned_at: str | None = None
    advanced: dict[str, str] = {}
    shapes: _PinnedShapes | None = None

    if project_only:
        previous = _require_baseline(store)
        # Copy the old warehouse block as a unit.  Project-only mode must not
        # consult a cache (which may be newer) or a connector: the old evidence
        # and the timestamp that tells a future check how old it is travel
        # together.
        warehouse = previous.warehouse.model_copy(deep=True)
        connector = previous.connector
        warehouse_from = previous.warehouse_from
        cache_updated_at = previous.cache_updated_at
        warehouse_pinned_at = previous.warehouse_time()
        advanced = dict(previous.advanced)
        if warehouse.shapes:
            shapes = _PinnedShapes.carried(warehouse.shapes)
        warnings.append(
            "warehouse baseline was carried forward without re-measuring it; no "
            "warehouse connection was opened and zero warehouse bytes were billed"
        )
    else:
        cache = readable_cache(store)
        requested = engine.connector or config.connector
        usable = cache is not None and bool(cache.datasets)
        if (
            usable
            and cache is not None
            and cache.provenance.connector not in (None, requested)
        ):
            warnings.append(
                "the exploration cache was mapped on "
                f"'{cache.provenance.connector}' but "
                f"the active connector is '{requested}'; capturing a fresh "
                "metadata-only baseline instead"
            )
            usable = False

        if usable and cache is not None:
            warehouse = snapshot_mod.warehouse_from_cache(cache)
            connector = cache.provenance.connector or requested
            warehouse_from = "cache"
            cache_updated_at = cache.provenance.updated_at
            # A profile the cache kept after a build changed its relation is not
            # the relation the next check will read (#1518), and one whose
            # relation is gone would be read back as dropped (#1661): ask, for
            # free, whether each one is still there and still matches before
            # pinning it.
            profile_check = _check_pinned_profiles(engine, warehouse, connector)
            warnings.extend(profile_check.warnings())
            # A cache with nothing in scope is no cache to pin.
            usable = bool(warehouse.datasets)

        if not usable:
            # No cache to pin: capture directly. Metadata is free on every
            # connector, so this path needs no confirm handshake.
            adapter = engine._adapter("maintain snapshot")
            warehouse = snapshot_mod.warehouse_from_metadata(adapter)
            connector = adapter.name
            warehouse_from = "metadata"
            cache_updated_at = None
            if cache is None or not cache.datasets or profile_check is not None:
                warnings.append(
                    "no exploration cache to pin, so this baseline is metadata-only "
                    "(schema and volume axes); run `explore map` and re-snapshot "
                    "to give the grain and cardinality axes a baseline"
                )

        shapes = _pin_shapes(engine, store, connector, values_free)
        if shapes is not None:
            warehouse.shapes = shapes.shapes
            warnings.extend(shapes.warnings)

    before = provenance_mod.read_revision(engine)
    transform_layer, semantic_layer, no_project = _read_layers(engine)
    if no_project is not None:
        warnings.append(
            "no project fingerprinted "
            f"({_DETAIL_WITHHELD if values_free else no_project}); the semantic "
            "axis and reconcile need one"
        )

    # Read after the adapter could have opened, which is what names the target where
    # nothing configured one.
    configuration = provenance_mod.configuration_stamp(engine)
    if project_only:
        configuration = configuration.carrying(previous.configuration)
    now = datetime.now(UTC)
    snap = snapshot_mod.Snapshot(
        created_at=now.isoformat(),
        connector=connector,
        warehouse=warehouse,
        warehouse_from=warehouse_from,
        cache_updated_at=cache_updated_at,
        transform_layer=transform_layer,
        semantic_layer=semantic_layer,
        orchestration_layer=(
            snapshot_mod.orchestration_layer(config, engine.repo_root)
            if engine.repo_root is not None
            else None
        ),
        warehouse_pinned_at=warehouse_pinned_at,
        advanced=advanced,
        revision=provenance_mod.read_revision(engine, transform_layer, since=before),
        configuration=configuration,
    )
    if values_free:
        snap = snap.without_values()
    # Said at the moment of pinning, not only at detection: this is the command a
    # host wires to "accept current state", and a thin or aging cache makes that
    # accept partial in a way nothing else surfaces. Both checks read the
    # baseline just built, so they describe what was actually written.
    warnings.extend(_column_detail_warnings(snap))
    warnings.extend(
        _cache_age_warnings(snap, config.profile_freshness_hours, now),
    )
    warnings.extend(
        _layer_notes(transform_layer, semantic_layer, values_free=values_free)
    )
    locator = store.save_snapshot(snap)

    result = _snapshot_result(
        snap,
        locator,
        warnings=warnings,
        mode=mode,
        carried_forward=project_only,
        profile_check=profile_check,
    )
    return shapes.stamp(result) if shapes is not None else result


@dataclasses.dataclass
class _PinnedShapes:
    """The shapes a snapshot holds (#2111), what became of each declared column, and
    the scan on offer where it was not confirmed."""

    shapes: list[shape_mod.PayloadShape] = dataclasses.field(default_factory=list)
    records: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    warnings: list[str] = dataclasses.field(default_factory=list)
    offer: ConfirmationRequest | None = None
    #: The columns read just now, as (relation, column).
    read: set[tuple[str, str]] = dataclasses.field(default_factory=set)
    adapter: Any = None

    @classmethod
    def carried(cls, shapes: list[shape_mod.PayloadShape]) -> _PinnedShapes:
        """Every pinned shape as it was, on a snapshot that looks at none."""

        return cls(
            shapes=list(shapes),
            records=[
                {
                    "relation": shape.relation,
                    "column": shape.column,
                    "status": "carried_forward",
                    "pinned_at": shape.measured_at,
                }
                for shape in shapes
            ],
        )

    def stamp(self, result: SnapshotResult) -> SnapshotResult:
        result.shape_coverage = self.records
        result.pending_offer = self.offer
        if self.adapter is not None:
            return command_args.stamp_spend(result, self.adapter)
        return result


def _payload_columns(
    engine: DexEngine, project: ExploreProject | None = None
) -> list[Any]:
    """The JSON columns the project declares as payloads (#2111), or none."""

    if project is None:
        project, _reason = _read_project(engine)
    return list(project.definitions().payload_columns) if project is not None else []


def _pin_shapes(
    engine: DexEngine,
    store: MaintainStore,
    connector: str | None,
    values_free: bool,
) -> _PinnedShapes | None:
    """The shape of every declared JSON column, for a whole snapshot (#2111).

    ``None`` where none is declared and none was pinned, and then nothing is opened.
    The rest of a snapshot is free, so on a billed connector an unconfirmed one never
    waits on this: a shape already pinned is carried forward as it was, one never
    pinned says so, and the scan is offered.
    """

    try:
        previous = store.load_snapshot()
    except ValueError:
        previous = None  # it is being replaced, whatever it held
    earlier = (
        previous.warehouse.shapes
        if previous is not None and previous.connector in (None, connector)
        else []
    )
    project, _reason = _read_project(engine)
    if project is None or not project.definitions().present:
        # Whether a column is still declared is not known, so none is dropped.
        return _PinnedShapes.carried(earlier) if earlier else None
    declared = _payload_columns(engine, project)
    if not declared:
        return None
    reads = shape_mod.ShapeReads(
        declared, earlier, pinning=True, values_free=values_free
    )
    if stale_mod.metadata_read_billed(engine, connector):
        if not engine.confirmed:
            # Not even the price can be had for free, so there is no offer to make.
            reads.unreachable(
                "reading the catalog bills on this connector, so the scan was not "
                "priced; a snapshot run with --confirm and a --budget reads it",
                shape_mod.METADATA_BILLED,
            )
            return _collected(reads, None, None)
        _admit_catalog_read(engine, connector)
    try:
        adapter = engine._adapter("maintain snapshot")
    except Exception:  # no connection carries the shapes forward
        reads.unreachable("no connection could be opened")
        return _collected(reads, None, None)
    reads.prepare(adapter, adapter_identifiers(adapter))
    return _collected(reads, _read_or_offer(engine, reads, adapter), adapter)


def _admit_catalog_read(engine: DexEngine, connector: str | None) -> None:
    """Refuse a catalog read the budget does not cover, before a connection is opened:
    opening one is already billed here, and no gate exists until it is."""

    from .. import connect
    from ..adapters.redshift import RedshiftAdapter

    gate = connect.new_cost_gate(
        str(connector),
        engine.config,
        engine.store,
        budget=engine.budget,
        confirmed=engine.confirmed,
        command="maintain snapshot",
    )
    try:
        gate.preflight_command(RedshiftAdapter.metadata_probe_estimate(serverless=True))
    finally:
        # The connection's own gate books what the command really spends.
        gate.settle()


def _read_or_offer(
    engine: DexEngine,
    reads: shape_mod.ShapeReads,
    adapter: Any,
    named: Collection[str] = (),
) -> ConfirmationRequest | None:
    """Read the shapes a snapshot pins where that is free or confirmed, else price it
    and leave them. A ceiling the scan does not fit never refuses the snapshot, unless
    the scan was confirmed."""

    from ..guards.cost_guard import CostGuardError

    if not reads.jobs:
        return None
    estimate, per_table = reads.cost()
    try:
        offer = command_args.confirmation_request(
            # What to run again: over a selection, only its relations.
            "maintain snapshot" + "".join(f" --relation {n}" for n in sorted(named)),
            adapter,
            estimate,
            per_table=per_table,
            axes=[shape_mod.AXIS],
            notes=[
                "the rest of the baseline is written; the estimate buys the shape of "
                "the declared JSON column(s) on top of it"
            ],
        )
    except CostGuardError as exc:
        if engine.confirmed:
            raise
        reads.decline(shape_mod.OVER_CEILING, str(exc))
        return None
    if offer is not None:
        reads.decline(
            shape_mod.NOT_CONFIRMED,
            "reading it scans the column, and the scan was not confirmed",
        )
        return offer
    reads.run("maintain snapshot")
    return None


def _collected(
    reads: shape_mod.ShapeReads, offer: ConfirmationRequest | None, adapter: Any
) -> _PinnedShapes:
    shapes: list[shape_mod.PayloadShape] = []
    for watched in reads.columns:
        earlier = reads.baseline(watched)
        fresh = reads.read.get(watched.key)
        if fresh is not None:
            comparable = earlier is not None and earlier.limits == fresh.limits
            shapes.append(
                shape_mod.repinned(
                    earlier if comparable else None,
                    fresh,
                    append_only=watched.declared.append_only,
                )
            )
        elif earlier is not None:
            shapes.append(earlier)
    return _PinnedShapes(
        shapes=shapes,
        records=reads.records,
        warnings=reads.say(),
        offer=offer,
        read=set(reads.read),
        adapter=adapter,
    )


def _snapshot_result(
    snap: snapshot_mod.Snapshot,
    locator: str,
    *,
    warnings: list[str],
    mode: ResultMode,
    carried_forward: bool = False,
    profile_check: stale_mod.ProfileCheck | None = None,
    advance: advance_mod.Advance | None = None,
) -> SnapshotResult:
    """What was written, counted off the baseline itself."""

    warehouse = snap.warehouse
    transform_layer, semantic_layer = snap.transform_layer, snap.semantic_layer
    return SnapshotResult(
        snapshot=snap,
        snapshot_path=locator,
        warehouse_from=snap.warehouse_from,
        dataset_count=len(warehouse.datasets),
        relationship_count=len(warehouse.relationships),
        grain_baseline_count=sum(1 for d in warehouse.datasets if d.candidate_keys),
        column_detail_count=len(warehouse.datasets)
        - len(warehouse.without_column_detail()),
        cache_updated_at=snap.cache_updated_at,
        warehouse_carried_forward=carried_forward,
        profile_check=profile_check.data() if profile_check is not None else None,
        transform_layer=(
            LayerFingerprint(
                file_count=len(transform_layer.files),
                model_count=len(transform_layer.models),
                source_count=len(transform_layer.sources),
                declared_model_count=(
                    len(transform_layer.declarations)
                    if transform_layer.declarations is not None
                    else None
                ),
            )
            if transform_layer is not None
            else None
        ),
        semantic_layer=(
            LayerFingerprint(
                semantic_model_count=len(semantic_layer.semantic_models),
                metric_count=len(semantic_layer.metrics),
                declared_model_count=(
                    len(semantic_layer.declarations)
                    if semantic_layer.declarations is not None
                    else None
                ),
            )
            if semantic_layer is not None
            else None
        ),
        warnings=warnings,
        baseline_values="none" if mode is ResultMode.VALUES_FREE else None,
        advance=advance,
        result_mode=mode,
    )


def _advance(
    engine: DexEngine,
    findings: list[str] | None,
    relations: list[str] | None,
    result_mode: ResultMode | None,
) -> SnapshotResult:
    """Advance the parts of the baseline a selection names, and nothing else (#2049).

    Reads free table metadata and the project's files, as ``maintain schema`` does,
    and scans nothing: keys and distinct counts come from the newest cached profile.
    Refuses, before writing, where a part would take a finding with it that nobody
    named, or where no selected finding would be cleared.

    The baseline is saved before the drift report. Interrupted between the two, the
    report names the earlier baseline, which every reader already treats as outdated.
    """

    wanted_ids = selection_mod.terms(findings, "finding")
    wanted_relations = selection_mod.terms(relations, "relation")
    mode = engine.resolve_result_mode(result_mode)
    values_free = mode is ResultMode.VALUES_FREE
    store = _maintain_store(engine)
    previous = _require_baseline(store)
    report = _stored_drift(store)
    if report is not None and report.snapshot_created_at != previous.created_at:
        report = None
    reported = (
        [f for axis in report.axes.values() for f in axis.findings] if report else []
    )
    parts = advance_mod.Parts()
    chosen: dict[str, drift_mod.DriftFinding] = {}
    if wanted_ids is not None:
        if report is None:
            raise NoBaselineError(
                "no drift report measured against the current baseline, so a finding "
                "id names nothing; run `maintain check` first"
            )
        known = {f.finding_id: f for f in reported}
        missing = [i for i in wanted_ids if i not in known]
        if missing:
            raise RequestError(
                "no finding "
                + ", ".join(f"'{i}'" for i in missing)
                + " in the drift report. Nothing was written. Re-run `maintain check` "
                "if the report is out of date"
            )
        chosen = {i: known[i] for i in wanted_ids}
        for finding in chosen.values():
            parts.add(finding)

    adapter = engine._adapter("maintain snapshot")
    connector = adapter.name
    if previous.connector is not None and previous.connector != connector:
        raise RequestError(
            f"the baseline was pinned on '{previous.connector}' and the active "
            f"connector is '{connector}', so no part of it can advance from this "
            "connection"
        )
    shown, live = _live_datasets(adapter, values_free)
    named: set[str] = set()
    if wanted_relations is not None:
        named = _resolve_scope(wanted_relations, live, previous) or set()
        parts.relations |= named
    named_relations = advance_mod.Parts(relations=named, whole=True)

    transform, semantic, no_project = _read_layers(engine)
    orchestration = (
        snapshot_mod.orchestration_layer(engine.config, engine.repo_root)
        if engine.repo_root is not None
        else None
    )
    unread = [
        what
        for what, wanted, layer in (
            ("the dbt project", parts.models | parts.sources, transform),
            ("the semantic layer", parts.definitions, semantic),
            ("the orchestration project", parts.files, orchestration),
        )
        if wanted and layer is None
    ]
    if unread:
        # A part that cannot be read did not lose its finding: it was not looked at.
        why = f": {_DETAIL_WITHHELD if values_free else no_project}"
        raise ProjectError(
            f"{' and '.join(unread)} could not be read, so the selected findings on it "
            f"cannot advance and nothing was written{why if no_project else ''}"
        )
    if orchestration is not None and (
        unseen := sorted(
            path
            for path in parts.files - orchestration.definitions.keys()
            if path in orchestration.definitions_unread
            or not orchestration.definitions_complete
        )
    ):
        raise ProjectError(
            f"{name_list(unseen)} could not be read, so whether it changed or was "
            "removed is not known and nothing was written"
        )
    comparable = advance_mod.layers_comparable(previous.semantic_layer, semantic)
    now = datetime.now(UTC)
    cache = readable_cache(store)
    if cache is not None and cache.provenance.connector not in (None, connector):
        cache = None
    check = stale_mod.ProfileCheck(schema_status="checked")
    snap = _advanced_snapshot(
        engine,
        previous,
        parts,
        live=live,
        cache=cache,
        layers=(transform, semantic, orchestration),
        check=check,
        now=now,
        reported=reported,
    )
    shapes, accepted_paths = _advanced_shapes(
        engine,
        previous,
        report,
        parts,
        named,
        [d.identifier for d in live],
        adapter,
        values_free,
    )
    if shapes is not None:
        snap.warehouse.shapes = shapes.shapes
    if values_free:
        snap = snap.without_values()

    before_snap = previous.without_values() if values_free else previous

    def detect(baseline: snapshot_mod.Snapshot) -> list[drift_mod.DriftFinding]:
        return _free_findings(
            engine, baseline, shown, live, transform, semantic, orchestration
        )

    after = detect(snap)
    accepted = advance_mod.accepted_free(detect(before_snap), after)
    accepted.update(
        advance_mod.accepted_scanned(
            before_snap, snap, parts.relations, semantic, reported
        )
    )
    accepted.update(
        {f.finding_id: f for f in reported if f.finding_id in accepted_paths}
    )
    # A reported finding the warehouse or the project no longer shows is answered
    # too: it was undone since the check.
    standing = {f.finding_id for f in after}
    touched = [f for f in reported if f.finding_id in chosen or parts.holds(f)]
    for finding in touched:
        part = advance_mod.part_of(finding)
        if (
            part is not None
            and (part[0] != "definition" or comparable)
            and finding.code not in advance_mod._SCANNED_CODES
            and finding.code not in shape_mod.CODES
            and finding.finding_id not in standing
        ):
            accepted.setdefault(finding.finding_id, finding)

    if chosen:
        unselected = [
            f
            for i, f in accepted.items()
            if i not in chosen and not named_relations.holds(f)
        ]
        advance_mod.refuse_unselected(
            withheld_mod.withhold_findings(unselected) if values_free else unselected,
            {f.finding_id for f in reported},
        )
    still = [
        advance_mod.StillReported(
            finding_id=f.finding_id,
            code=f.code,
            reason=advance_mod.still_reason(f, comparable),
        )
        for f in reported
        if f.finding_id not in accepted
        and (
            f.finding_id in chosen
            or named_relations.holds(f)
            or (advance_mod.part_of(f) is None and f.identifier in named)
        )
    ]
    remedies = _still_reported_warnings(still, {f.finding_id: f for f in reported})
    if chosen and not named and not accepted.keys() & chosen.keys():
        raise RequestError(
            "advancing the baseline would clear none of the selected findings, so "
            "nothing was written: " + "; ".join(remedies)
        )

    warnings = check.warnings(advancing=True)
    if no_project is not None:
        warnings.append(
            "no project was read "
            f"({_DETAIL_WITHHELD if values_free else no_project}), so only warehouse "
            "relations could advance"
        )
    if gone := sorted(parts.relations - {d.identifier for d in live}):
        warnings.append(
            f"{name_list(gone)}: not in the warehouse read, so the baseline now holds "
            "none. If the connection's scope left it out rather than the warehouse, "
            "advance it again from a connection that lists it"
        )
    warnings.extend(remedies)
    if shapes is not None:
        warnings.extend(shapes.warnings)
    kept: int | None = None
    locator = store.save_snapshot(snap)
    if report is not None:
        report.snapshot_created_at = snap.created_at
        for axis in report.axes.values():
            axis.findings = [f for f in axis.findings if f.finding_id not in accepted]
        kept = sum(len(axis.findings) for axis in report.axes.values())
        store.save_drift(report)
    else:
        warnings.append(
            "there was no drift report measured against the earlier baseline, so what "
            "is still outstanding is not known; run `maintain check`"
        )
    result = _snapshot_result(
        snap,
        locator,
        warnings=warnings,
        mode=mode,
        profile_check=check if parts.relations else None,
        advance=advance_mod.Advance(
            advanced=_advanced_parts(snap, parts),
            carried_forward=_carried(snap, parts, report),
            accepted_findings=sorted(accepted),
            still_reported=still,
            findings_kept=kept,
        ),
    )
    return shapes.stamp(result) if shapes is not None and shapes.records else result


def _advanced_shapes(
    engine: DexEngine,
    previous: snapshot_mod.Snapshot,
    report: drift_mod.DriftReport | None,
    parts: advance_mod.Parts,
    named: set[str],
    live: list[str],
    adapter: Any,
    values_free: bool,
) -> tuple[_PinnedShapes | None, set[str]]:
    """The baseline's shapes once a selection advanced (#2111), and the ids of the
    findings that accepts.

    A selected finding's path is pinned from the reading it was reported on, so
    accepting it scans nothing and pins what was shown. A named relation's columns are
    read again, where that is free or confirmed.
    """

    earlier = previous.warehouse.shapes
    declared = _payload_columns(engine) if parts.paths or named else []
    if not parts.paths and not (named and (declared or earlier)):
        return None, set()
    logs = set(shape_mod.iter_append_only(declared, live))
    out = _PinnedShapes()
    held: dict[tuple[str, str], shape_mod.PayloadShape] = {s.key: s for s in earlier}
    accepted: set[str] = set()
    reported = report.shapes if report is not None else []
    for key in sorted({(relation, column) for relation, column, _path in parts.paths}):
        pinned = held.get(key)
        current = shape_mod.held(reported, *key)
        if pinned is None or current is None:
            continue
        append_only = (key[0], key[1].lower()) in logs
        paths = {p for relation, column, p in parts.paths if (relation, column) == key}
        held[key] = shape_mod.accept(pinned, current, paths, append_only=append_only)
        before, after = (
            {
                f.finding_id
                for f in shape_mod.findings(
                    shape_mod.compare(shape, current, append_only=append_only),
                    current,
                    sampled=False,
                )
            }
            for shape in (pinned, held[key])
        )
        accepted |= before - after
    gone = {key for key in held if key[0] in named and key[0] not in live}
    for key in gone:
        del held[key]
    if named and declared:
        reads = shape_mod.ShapeReads(
            declared, list(held.values()), pinning=True, values_free=values_free
        )
        reads.prepare(adapter, live, named)
        offer = _read_or_offer(engine, reads, adapter, named)
        out = _collected(reads, offer, adapter)
        held |= {shape.key: shape for shape in out.shapes}
    answered = out.read | gone
    accepted |= {
        f.finding_id
        for axis in (report.axes.values() if report is not None else ())
        for f in axis.findings
        if f.code in shape_mod.CODES and (f.identifier, f.column) in answered
    }
    out.shapes = [held[key] for key in sorted(held)]
    return out, accepted


def _advanced_snapshot(
    engine: DexEngine,
    previous: snapshot_mod.Snapshot,
    parts: advance_mod.Parts,
    *,
    live: list,
    cache: DexCache | None,
    layers: tuple[Any, Any, Any],
    check: stale_mod.ProfileCheck,
    now: datetime,
    reported: list[drift_mod.DriftFinding],
) -> snapshot_mod.Snapshot:
    """``previous`` with ``parts`` as they are now."""

    transform, semantic, orchestration = layers
    current = {d.identifier: d for d in live}
    cached = {d.identifier: d for d in cache.datasets} if cache is not None else {}
    held = {d.identifier: d for d in previous.warehouse.datasets}
    builds = (
        _last_builds(engine, previous.connector, check) if parts.relations else None
    )
    entries = {
        identifier: advance_mod.current_entry(
            identifier,
            current.get(identifier),
            cached.get(identifier),
            held.get(identifier),
            builds=builds,
            connector=previous.connector,
            check=check,
            lost={
                frozenset(f.data.get("columns") or [f.column])
                for f in reported
                if f.code == DriftCode.KEY_LOST_UNIQUENESS
                and f.identifier == identifier
            },
        )
        for identifier in sorted(parts.relations)
    }
    project = {
        "transform_layer": advance_mod.advance_models(
            advance_mod.release_orphans(
                previous.transform_layer,
                transform,
                parts.relations & current.keys() & held.keys(),
            ),
            transform,
            parts.models,
            parts.sources,
        ),
        "semantic_layer": advance_mod.advance_definitions(
            previous.semantic_layer, semantic, parts.definitions
        ),
        "orchestration_layer": advance_mod.advance_files(
            previous.orchestration_layer, orchestration, parts.files
        ),
    }
    # The configuration stays the carried part's: a check under another one still says
    # so. The revision does too, unless part of the project moved past its commit.
    revision = previous.revision
    if revision is not None and any(
        layer != getattr(previous, name) for name, layer in project.items()
    ):
        revision = revision.partly_advanced()
    return previous.model_copy(
        update={
            "created_at": now.isoformat(),
            "warehouse_pinned_at": previous.warehouse_time(),
            # Now, not the profile's time: columns and counts were read just now, and
            # dating them earlier would place them before a break they came after.
            "advanced": {
                **previous.advanced,
                **dict.fromkeys(entries, now.isoformat()),
            },
            "warehouse": advance_mod.advance_warehouse(
                previous.warehouse, parts.relations, entries, cache
            ),
            **project,
            "revision": revision,
        }
    )


def _free_findings(
    engine: DexEngine,
    baseline: snapshot_mod.Snapshot,
    current: list,
    live: list,
    transform: TransformLayer | None,
    semantic: SemanticLayer | None,
    orchestration: snapshot_mod.OrchestrationLayer | None,
) -> list[drift_mod.DriftFinding]:
    """Every finding the free axes make against ``baseline`` over one read of the
    warehouse and the project, so two baselines can be held to the same state."""

    from .orchestration_drift import definition_drift

    found = drift_mod.schema_drift(current, baseline, None, transform)
    found += _declared_schema_drift(engine, live, baseline, None)[0]
    found += drift_mod.transform_drift(transform, baseline)
    found += drift_mod.volume_drift(current, baseline)
    if semantic is not None:
        found += drift_mod.semantic_free_drift(transform, semantic, current, baseline)
    found += drift_mod.declaration_drift(transform, baseline, semantic)
    if baseline.orchestration_layer is not None and orchestration is not None:
        found += definition_drift(baseline.orchestration_layer, orchestration)
    return finding_identity.distinct(found)


def _still_reported_warnings(
    still: list[advance_mod.StillReported],
    findings: Mapping[str, drift_mod.DriftFinding],
) -> list[str]:
    """Why each finding outlives the advance, one sentence per reason."""

    by_reason: dict[str, list[advance_mod.StillReported]] = {}
    for entry in still:
        by_reason.setdefault(entry.reason, []).append(entry)

    def listed(entries: list[advance_mod.StillReported]) -> str:
        return name_list([f"{e.finding_id} ({e.code})" for e in entries])

    said: list[str] = []
    if paths := [e for e in still if e.code in shape_mod.CODES]:
        said.append(
            f"{listed(paths)} would still be reported: the column was not read again. "
            "Confirm the scan on offer, or accept each path with `--finding`"
        )
    if stale := [
        e
        for e in by_reason.get("evidence_not_refreshed", ())
        if e.code not in shape_mod.CODES
    ]:
        relations = sorted(
            {i for e in stale if (i := findings[e.finding_id].identifier) is not None}
        )
        joins = any(e.code == DriftCode.JOIN_ORPHANS_INCREASED for e in stale)
        said.append(
            f"{listed(stale)} would still be reported: the profile to pin was measured "
            f"before the change. Run `explore profile {' '.join(relations)} --refresh`"
            + (" and `explore relationships --verify`" if joins else "")
            + ", then advance again"
        )
    if held := by_reason.get("not_measured_against_baseline"):
        said.append(
            f"{listed(held)} would still be reported: not measured against the "
            "baseline, so only a repair clears it"
        )
    if held := by_reason.get("whole_layer"):
        said.append(
            f"{listed(held)} would still be reported: the semantic layer changed "
            "vendor or format, which no single definition can advance across; "
            "`maintain snapshot --project-only` re-pins the project's layers whole"
        )
    return said


def _advanced_parts(
    snap: snapshot_mod.Snapshot, parts: advance_mod.Parts
) -> list[advance_mod.AdvancedPart]:
    """Each part advanced, and whether the baseline still holds one."""

    transform, semantic = snap.transform_layer, snap.semantic_layer
    orchestration = snap.orchestration_layer
    relations = {d.identifier for d in snap.warehouse.datasets}
    models = (
        set(transform.models) | set(transform.versions or ())
        if transform is not None
        else set()
    )
    definitions = {
        (kind, d.name)
        for kind, attribute in advance_mod._DEFINITION_LISTS.items()
        for d in (getattr(semantic, attribute) if semantic is not None else ())
    }
    files = set(orchestration.definitions) if orchestration is not None else set()
    sources = set(transform.source_declarations or ()) if transform else set()

    def part(kind: Any, name: str, held: bool, at: str) -> advance_mod.AdvancedPart:
        return advance_mod.AdvancedPart(
            kind=kind, name=name, state="pinned" if held else "removed", pinned_at=at
        )

    at = snap.created_at
    return [
        *(
            part("relation", n, n in relations, snap.pinned_at(n))
            for n in sorted(parts.relations)
        ),
        *(part("model", n, n in models, at) for n in sorted(parts.models)),
        *(
            part("definition", n, (kind, n) in definitions, at)
            for kind, n in sorted(parts.definitions)
        ),
        *(
            part("orchestration_definition", n, n in files, at)
            for n in sorted(parts.files)
        ),
        *(part("source", n, n in sources, at) for n in sorted(parts.sources)),
        *(
            part(
                "payload_path",
                f"{relation}.{column} {path}",
                path in shape.paths,
                shape.accepted.get(path, shape.measured_at),
            )
            for relation, column, path in sorted(parts.paths)
            if (shape := shape_mod.held(snap.warehouse.shapes, relation, column))
        ),
    ]


def _carried(
    snap: snapshot_mod.Snapshot,
    parts: advance_mod.Parts,
    report: drift_mod.DriftReport | None,
) -> list[advance_mod.CarriedRelation]:
    """The relations left as they were, those with open findings first."""

    findings = (
        [f for axis in report.axes.values() for f in axis.findings] if report else []
    )
    open_on = Counter(f.identifier for f in findings)
    # A relation the baseline has never held, and that nobody advanced, is carried
    # forward as absent: listed only where a finding says so.
    absent = {
        f.identifier
        for f in findings
        if f.code == DriftCode.TABLE_ADDED and f.identifier
    }
    return sorted(
        (
            advance_mod.CarriedRelation(
                relation=identifier,
                pinned_at=snap.pinned_at(identifier),
                open_findings=open_on[identifier],
            )
            for identifier in {d.identifier for d in snap.warehouse.datasets} | absent
            if identifier not in parts.relations
        ),
        key=lambda entry: (not entry.open_findings, entry.relation),
    )


def cmd_snapshot(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    project_only = getattr(args, "project_only", False)
    if project_only:
        warehouse_options = {
            "--connector": getattr(args, "connector", None),
            "--path": getattr(args, "path", None),
            "--scope": getattr(args, "scope", None),
            "--project": getattr(args, "project", None),
            "--dataset": getattr(args, "dataset", None),
        }
        supplied = [name for name, value in warehouse_options.items() if value]
        if supplied:
            raise RequestError(
                "`maintain snapshot --project-only` cannot be combined with "
                "warehouse target options: " + ", ".join(supplied)
            )
    # Which advice is true depends on where the baseline landed, so the hint is
    # built from the store rather than fixed. The shipped filesystem backend is
    # the only one dex knows puts a reviewable file in the repo; a backend it
    # does not ship gets the half that holds everywhere, which is better than
    # confidently naming a file that does not exist. `snapshot_path` carries the
    # real location either way.
    reviewable = isinstance(engine.store, FilesystemStore)
    hint = (_REVIEWABLE_SNAPSHOT_HINT if reviewable else "") + _SNAPSHOT_HINT
    result = snapshot(
        engine,
        project_only=project_only,
        findings=getattr(args, "findings", None),
        relations=getattr(args, "relations", None),
    )
    if result.advance is not None:
        # The usual hint says to re-pin after each good build, which would accept
        # what this one left outstanding.
        hint = (
            "the findings left in the drift report are still measured against the "
            "parts carried forward"
        )
        if reviewable:
            hint = f"commit .dex/snapshot.json with the change it accepts; {hint}"
    return to_envelope(result, hints={"hint": hint})


def schema_drift(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    include_elementary: bool = False,
    result_mode: ResultMode | None = None,
) -> DriftResult:
    """Source columns and tables added, dropped, retyped, or renamed.

    Unlike ``volume_drift``, this loads the live project (degrading quietly,
    never raising, when none is available) so ``orphan_relation`` can compare
    the baseline's project fingerprint against the current one; that need is
    schema-only, so this has its own body instead of going through
    ``_detect_free_axis``.
    """

    mode = engine.resolve_result_mode(result_mode)
    values_free = mode is ResultMode.VALUES_FREE
    store = _maintain_store(engine)
    snap, baseline_values, warnings = _baseline_in(store, values_free)

    current_transform, _, no_project = _read_layers(engine, semantic=False)
    if no_project is not None:
        warnings.append(
            "orphan-relation classification skipped (no project: "
            f"{_DETAIL_WITHHELD if values_free else no_project})"
        )

    adapter = engine._adapter("maintain schema")
    current, live = _live_datasets(adapter, values_free)
    cost = command_args.preflight_cost(adapter)
    connector = adapter.name

    scope_names = list(objects or [])
    scope = _resolve_scope(scope_names, current, snap)
    # The Elementary package's relations, out of both sides before anything
    # compares them (#1613); `checked` is the baseline less them.
    left = package_mod.leave_out(
        engine,
        [d.identifier for d in current],
        snap,
        scope=scope,
        include=include_elementary,
    )
    current = left.datasets(current)
    checked = left.snapshot(snap)
    findings = drift_mod.schema_drift(current, checked, scope, current_transform)
    declared, declared_notes = _declared_schema_drift(
        engine, left.datasets(live), checked, scope
    )
    findings.extend(declared)
    warnings.extend(_authored_notes(declared_notes, values_free))
    # A dataset only one side covers is a block of table_added or table_dropped
    # findings that says nothing about the warehouse moving (#543): named here,
    # beside the findings it accounts for, so the report carries both.
    warnings.extend(drift_mod.scope_mismatch_warnings(current, checked, scope))
    warnings.extend(
        drift_mod.built_relation_warnings(current, checked, scope, current_transform)
    )
    # Not scoped by `objects`: a model's identifier is its project name, not a
    # warehouse identifier, and `scope` above is resolved against the latter.
    findings.extend(drift_mod.transform_drift(current_transform, checked))
    findings = left.findings(findings)
    if values_free:
        findings = withheld_mod.withhold_findings(findings)
    drift_mod.annotate_impacts(findings, checked)
    ranked = drift_mod.rank_findings(findings)

    by_axis = _record_axes(
        store, snap, connector, {"schema": (ranked, scope_names)}, left=left
    )
    result = _drift_result(
        engine,
        by_axis,
        checked,
        store,
        transform=current_transform,
        warnings=warnings
        + _column_detail_warnings(checked)
        + _baseline_warnings(store, checked, engine.config.profile_freshness_hours)
        + _layer_notes(
            snap.transform_layer, current_transform, values_free=values_free
        ),
    )
    result.cost = cost
    result.baseline_values = baseline_values
    result.result_mode = mode
    return _left_out(result, left, "maintain schema")


def volume_drift(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    include_elementary: bool = False,
    result_mode: ResultMode | None = None,
) -> DriftResult:
    """A row count that collapsed, a table that emptied, a load that half-failed."""

    return _detect_free_axis(
        engine,
        "volume",
        drift_mod.volume_drift,
        objects,
        noter=drift_mod.uncomparable_volume,
        include_elementary=include_elementary,
        result_mode=result_mode,
    )


def cmd_schema(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(
        schema_drift(
            engine,
            getattr(args, "objects", None),
            include_elementary=getattr(args, "include_elementary", False),
        )
    )


def cmd_volume(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(
        volume_drift(
            engine,
            getattr(args, "objects", None),
            include_elementary=getattr(args, "include_elementary", False),
        )
    )


def grain_drift(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    include_elementary: bool = False,
) -> DriftResult:
    """A key that lost uniqueness, a changed row-per-entity cardinality, fanout.

    This axis scans (exact distinct counts, overlap probes), so on a billed
    connector it goes through the confirm handshake with a dry-run estimate of
    exactly the statements it would run. Free connectors run immediately.
    """

    store = _maintain_store(engine)
    snap = _require_baseline(store)
    scope_names = list(objects or [])

    adapter = engine._adapter("maintain grain")
    connector = adapter.name
    # Guarded rather than passed straight through: `list_objects` is a metadata
    # round trip, and an unscoped run has no use for it.
    scope = (
        _resolve_scope(scope_names, adapter.list_objects(), snap)
        if scope_names
        else None
    )
    # Out of the baseline before the plan surveys it (#1613), so nothing is
    # described, priced or scanned on the package's relations.
    left = package_mod.leave_out(
        engine,
        [] if include_elementary or scope else adapter_identifiers(adapter),
        snap,
        scope=scope,
        include=include_elementary,
    )
    checked = left.snapshot(snap)
    project, _ = _read_project(engine)
    composed_definitions = _composed_definitions(engine, project)
    plan = drift_mod.grain_plan(
        adapter,
        checked,
        scope,
        composed_definitions,
        semantic=_vendor_semantic_layer(engine),
        excluded=left.lowered,
    )
    # One statement per table where the adapter can take it (#275), surveyed
    # once so the handshake prices exactly what the run below executes.
    batched = drift_mod.batched_probes(adapter, plan)
    if plan.scans():
        estimate, per_table = drift_mod.grain_estimate(adapter, plan, batched)
        try:
            command_args.billed_handshake(
                "maintain grain", adapter, estimate, per_table=per_table
            )
        except ConfirmationRequiredError as exc:
            # The ask is the answer an unconfirmed run gives, so it carries what
            # the run leaves out as the result below does (#1690).
            if exc.request is not None:
                _left_out_of_ask(exc.request, left, "maintain grain")
            raise
    findings = drift_mod.grain_drift(
        adapter,
        plan,
        timeout_seconds=engine.config.query.timeout_seconds,
        min_rows=engine.config.maintain.grain_min_rows,
        probes=drift_mod.run_batched_probes(adapter, batched),
    )
    noted = (
        {dataset.identifier for dataset, _keys, _rows in plan.key_checks}
        | {
            dataset.identifier
            for dataset, _combos, _rows in plan.composite_checks
            + plan.declared_composite_checks
        }
        | {check.identifier for check in plan.join_cardinality_checks or []}
    )
    notes_by_identifier = _adapter_notes_by_identifier(adapter, sorted(noted))
    _qualify_uniqueness_findings(findings, notes_by_identifier)
    notes = _flatten_adapter_notes(notes_by_identifier)

    findings = left.findings(findings)
    drift_mod.annotate_impacts(findings, checked)
    ranked = drift_mod.rank_findings(findings)
    by_axis = _record_axes(
        store, snap, connector, {"grain": (ranked, scope_names)}, left=left
    )
    result = _drift_result(
        engine,
        by_axis,
        checked,
        store,
        warnings=_grain_baseline_warnings(checked)
        + _column_detail_warnings(checked)
        + _baseline_warnings(store, checked, engine.config.profile_freshness_hours)
        + plan.notes
        + notes,
        looked=_grain_looked(plan, scope_names),
    )
    return command_args.stamp_spend(_left_out(result, left, "maintain grain"), adapter)


def cmd_grain(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(
        grain_drift(
            engine,
            getattr(args, "objects", None),
            include_elementary=getattr(args, "include_elementary", False),
        )
    )


def shape_drift(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    result_mode: ResultMode | None = None,
) -> DriftResult:
    """What moved in the shape of each watched JSON column since the baseline (#2111).

    A column is watched where the project declares it as a payload, and compared where
    a snapshot pinned its shape: ``shape_coverage`` says which was, and why another was
    not. The read scans the column, so on a billed connector it goes through the
    confirm handshake.
    """

    mode = engine.resolve_result_mode(result_mode)
    values_free = mode is ResultMode.VALUES_FREE
    store = _maintain_store(engine)
    snap, baseline_values, warnings = _baseline_in(store, values_free)
    project, no_project = _read_project(engine)
    declared = _payload_columns(engine, project)

    adapter = engine._adapter("maintain shape")
    cost = command_args.preflight_cost(adapter)
    scope_names = list(objects or [])
    listed = adapter.list_objects()
    reads = shape_mod.ShapeReads(
        declared, snap.warehouse.shapes, pinning=False, values_free=values_free
    )
    reads.prepare(
        adapter,
        [meta.identifier for meta in listed],
        _resolve_scope(scope_names, listed, snap),
    )
    if reads.jobs:
        estimate, per_table = reads.cost()
        try:
            command_args.billed_handshake(
                "maintain shape", adapter, estimate, per_table=per_table
            )
        except ConfirmationRequiredError as exc:
            # A column that was never pinned is said here too: confirming buys nothing
            # for it.
            if exc.request is not None:
                reads.decline(shape_mod.NOT_CONFIRMED, "the scan was not confirmed")
                exc.request.data["shape_coverage"] = reads.records
            raise
        reads.run("maintain shape")
    by_axis = _record_shapes(engine, store, snap, adapter.name, reads, scope_names)
    if no_project is not None:
        warnings.append(
            "no project could be read, so no JSON column is known to be watched"
            f": {_DETAIL_WITHHELD if values_free else no_project}"
        )
    result = _drift_result(
        engine,
        by_axis,
        snap,
        store,
        warnings=warnings
        + reads.say()
        + _baseline_warnings(store, snap, engine.config.profile_freshness_hours),
    )
    if not declared and no_project is None:
        result.notes.append(
            "no column is declared as a JSON payload, so there was nothing to compare: "
            "state `meta.dex.payload: true` on the column of a source table or a model"
        )
    result.cost = cost
    result.shape_coverage = reads.records
    result.baseline_values = baseline_values
    result.result_mode = mode
    return command_args.stamp_spend(result, adapter)


def _shape_findings(
    engine: DexEngine, reads: shape_mod.ShapeReads, snap: snapshot_mod.Snapshot
) -> list[drift_mod.DriftFinding]:
    """The findings, each traced to the models that read its relation, and to those
    that read its path (#2129). They hold model and column names,
    paths, type names and counts, so values-free mode returns them as they are."""

    found = reads.findings()
    drift_mod.annotate_impacts(found, snap)
    shape_readers.annotate(engine, found, reads.columns)
    return drift_mod.rank_findings(found)


def _record_shapes(
    engine: DexEngine,
    store: MaintainStore,
    snap: snapshot_mod.Snapshot,
    connector: str | None,
    reads: shape_mod.ShapeReads,
    scope_names: list[str],
) -> dict[str, drift_mod.AxisResult]:
    """The axis, recorded where at least one column was compared: an axis that
    compared nothing did not run, and an empty one would read as no drift."""

    found = _shape_findings(engine, reads, snap)
    if not reads.compared():
        return {}
    return _record_axes(
        store,
        snap,
        connector,
        {shape_mod.AXIS: (found, scope_names)},
        shapes=reads.compared_shapes(),
    )


def cmd_shape(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(shape_drift(engine, getattr(args, "objects", None)))


def _combined_scan_handshake(
    adapter,
    join_cost,
    facts_cost=None,
    fk_cost=None,
    limits_cost=None,
    raw_logs_cost=None,
):
    """Six handshakes, ``(row_ask, join_ask, facts_ask, fk_ask, limits_ask,
    raw_logs_ask)``, sharing one
    cached decision for the paid scans `maintain verify` can run: row
    population's row counts, join contract's overlap probe (#228), the
    declared-fact checks (#496), a project format's declared foreign keys
    (#1197), the queries that compute a metric held to a limit
    (#2055), and the counts that hold a declared raw log (#2112).

    ``VerifyResult.pending_offer`` holds exactly one offer. Without this,
    whichever axis asked last would silently discard the others' price the
    moment more than one is deferred on a metered connector: the caller would
    see one offer that named only one axis's cost, understating what
    confirming would actually spend.

    One closure per axis, not one shared between all callers: each axis calls
    its handshake as ``ask(estimate, count)`` -- the same shape, but meaning a
    different axis's numbers each time. One shared closure receiving every
    call has no way to tell which axis is on the line; trusting a later call's
    own arguments as "the other axis's real numbers" while *also* pricing that
    axis again double-counted it (#228's own review).

    `verify()` calls the axes in this order: row population, join contract,
    declared facts, foreign keys, metric limits, raw logs. Whichever asks first prices
    every axis after it lazily (``join_cost``, ``facts_cost``, ``fk_cost``,
    ``limits_cost``, ``raw_logs_cost``: zero-argument callables) and caches the
    combined decision, which every later ask reads rather than asking again. An axis
    before it never asked at all, which only happens when it had nothing to scan -- a
    real, legitimate zero contribution, not a number this needs to compute a
    second time.
    """

    order = (
        "row_population",
        "join_contract",
        "declared_facts",
        fk_mod.CLASS,
        limits_mod.CLASS,
        raw_logs_mod.AXIS,
    )
    keys = {
        "row_population": "(row counts)",
        "join_contract": "(join overlap probes)",
        "declared_facts": "(declared facts)",
        fk_mod.CLASS: "(foreign key probes)",
        limits_mod.CLASS: "(metric limits)",
        raw_logs_mod.AXIS: "(raw logs)",
    }

    def nothing() -> tuple[float, int]:
        return 0.0, 0

    lazy = {
        "join_contract": join_cost,
        "declared_facts": facts_cost if facts_cost is not None else nothing,
        fk_mod.CLASS: fk_cost if fk_cost is not None else nothing,
        limits_mod.CLASS: limits_cost if limits_cost is not None else nothing,
        raw_logs_mod.AXIS: raw_logs_cost if raw_logs_cost is not None else nothing,
    }
    cache: dict[str, object] = {}

    def _resolve(numbers: dict[str, tuple[float, int]]):
        if "offer" in cache:
            return cache["offer"]
        wanted = [axis for axis in order if numbers.get(axis, (0.0, 0))[1]]
        if not wanted:
            cache["offer"] = None
            return None
        per_table = {keys[axis]: numbers[axis][0] for axis in wanted}
        row_count = numbers.get("row_population", (0.0, 0))[1]
        join_count = numbers.get("join_contract", (0.0, 0))[1]
        facts_count = numbers.get("declared_facts", (0.0, 0))[1]
        bought = f"{row_count} row count(s) and {join_count} join coverage statement(s)"
        judged = "row loss, fanout, and a broken or sparse join"
        if facts_count:
            bought = (
                f"{row_count} row count(s), {join_count} join coverage statement(s) "
                f"and {facts_count} declared-fact check(s)"
            )
            judged = (
                "row loss, fanout, a broken or sparse join, and a contradicted "
                "declaration"
            )
        final = "the build-status, no-relation, column-contract and grain findings"
        fk_count = numbers.get(fk_mod.CLASS, (0.0, 0))[1]
        if fk_count:
            # Only a project format with no dbt artifacts measures its foreign
            # keys, so only the axes that ran are named (#1197).
            final = "the free findings"
            parts = [
                f"{count} {label}"
                for count, label in (
                    (row_count, "row count(s)"),
                    (join_count, "join coverage statement(s)"),
                    (facts_count, "declared-fact check(s)"),
                    (fk_count, "foreign key coverage statement(s)"),
                )
                if count
            ]
            bought = (
                f"{', '.join(parts[:-1])} and {parts[-1]}"
                if len(parts) > 1
                else parts[0]
            )
            judged = (
                f"{judged}, and a declared foreign key with values its parent lacks"
                if len(parts) > 1
                else "a declared foreign key with values its parent lacks"
            )
        if limit_count := numbers.get(limits_mod.CLASS, (0.0, 0))[1]:
            bought = f"{bought}, and {limit_count} metric limit(s)"
            judged = f"{judged}, and a metric outside its declared limit"
            if not (row_count or join_count or facts_count or fk_count):
                final = "the free findings"
                bought = f"{limit_count} metric limit(s)"
                judged = "a metric outside its declared limit"
        if log_count := numbers.get(raw_logs_mod.AXIS, (0.0, 0))[1]:
            others = (row_count, join_count, facts_count, fk_count, limit_count)
            bought = (
                f"{bought}, and {log_count} raw log count(s)"
                if any(others)
                else f"{log_count} raw log count(s)"
            )
            broken = "a raw log with a missing key or no recent complete load"
            judged = f"{judged}, and {broken}" if any(others) else broken
            if not any(others):
                final = "the free findings"
        offer = command_args.confirmation_request(
            "maintain verify",
            adapter,
            sum(numbers[axis][0] for axis in wanted),
            per_table=per_table,
            axes=wanted,
            notes=[
                f"{final} in this envelope are final; the estimate buys {bought}, "
                f"which is what {judged} are judged from"
            ],
        )
        cache["offer"] = offer
        return offer

    def asker(axis: str):
        def ask(estimate: float, count: int):
            if "offer" in cache:
                return cache["offer"]
            numbers = {axis: (estimate, count)}
            for later in order[order.index(axis) + 1 :]:
                numbers[later] = lazy[later]()
            return _resolve(numbers)

        return ask

    return (
        asker("row_population"),
        asker("join_contract"),
        asker("declared_facts"),
        asker(fk_mod.CLASS),
        asker(limits_mod.CLASS),
        asker(raw_logs_mod.AXIS),
    )


def _settle_limits(
    engine: DexEngine,
    limits: limits_mod.LimitCheck,
    adapter: Any,
    *,
    unreachable: str | None = None,
    reads_dev_target: bool = False,
) -> tuple[limits_mod.LimitResult, Any]:
    """The metric limits' result, and the adapter they ran on (#2055).

    Where verify's own scans already carried them through the combined offer this
    only hands the result back. Otherwise nothing priced them: a repository whose
    semantic layer stands with no transformation project, or one whose project has
    no artifacts to check. A connection opens only where one is needed, so an
    undeclared limit costs nothing.
    """

    if limits.done:
        return limits.result, adapter
    if not limits.needs_connection:
        return limits.run(adapter, lambda _estimate, _count: None), adapter
    if adapter is None and unreachable is None:
        try:
            adapter = engine._adapter(
                "maintain verify", reads_dev_target=reads_dev_target
            )
        except DexError as exc:
            unreachable = f"warehouse unreachable: {exc}"
    if unreachable is not None:
        return limits.unreachable(unreachable), adapter
    ask = _combined_scan_handshake(
        adapter, lambda: (0.0, 0), limits_cost=lambda: limits.cost(adapter)
    )[4]
    return limits.run(adapter, ask), adapter


def _dev_relations(model_relations: Mapping[str, str], project_dir: Any) -> list[str]:
    """Every relation the project builds for the dev target: its models, and
    the manifest's seeds and snapshots, which a declared parent may name too
    (#1155)."""

    relations = list(model_relations.values())
    if project_dir is not None:
        from ..transform.verify import _manifest_relations

        with contextlib.suppress(OSError, ValueError):
            relations.extend(_manifest_relations(Path(project_dir)))
    return relations


#: The finding classes a caller may select with ``classes`` (#1728). ``grain``
#: there is the declared grain, counted with the declared facts.
SELECTABLE_CLASSES = frozenset(
    {
        "no_relation",
        "column_contract",
        "row_population",
        "join_contract",
        "grain",
        *facts_mod.CLASSES,
        *raw_logs_mod.CLASSES,
    }
)


def verify(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    target: str | None = None,
    api: bool = False,
    local: bool = False,
    classes: frozenset[str] | None = None,
    evidence: dict[str, Any] | None = None,
    decline_paid: bool = False,
    classes_by_model: Mapping[str, frozenset[str]] | None = None,
) -> VerifyResult:
    """Is the project correct right now, with no baseline required (#224).

    Six finding classes. Build-status gaps (#225) read the compiled manifest
    and, for each node, the latest dated run that attempted it (failed nodes,
    nodes skipped by a failed parent, each naming its run, #1524), plus
    models the project declares that have no relation in the warehouse.
    Column contract (#230) compares a built relation's actual columns against
    what its schema.yml declares, both directions, plus a type check where a
    type is declared. Row population (#226) reads each model's
    compiled SQL for the relation it is built from and compares the two row
    counts, reporting a model that lost rows with nothing in its SQL to
    account for it, or one that fanned out on a join. Grain (#229) checks that
    a model's intended grain -- the grain its declaration states, a declared
    unique test, a semantic model's declared primary entity, or (absent all of
    them) a free naming guess -- still holds one row per key in the built
    relation. Join contract (#228) reads every equality join a model's compiled
    SQL writes and measures the real value overlap on each, reporting a join
    whose keys find almost nothing on the other side, or fewer but still
    materially many. Declared facts (#496) hold each declaration's unit,
    additivity and population to the built relation
    (:mod:`~.declared_facts`). Raw logs (#2112) hold each source table declared
    as an append-only log to its relations and to the limit on its latest
    complete load (:mod:`~.raw_logs`); a scope names one as ``source.table``, or
    by a model that reads it. A project format with no dbt artifacts also has
    each declared foreign key measured against its parent (#1197,
    :mod:`~.foreign_keys`), since it has no `relationships` test result for
    build status to read.

    Free wherever the answer is free, which is most of it: the manifest read
    touches no connection, the relation check, the column contract, and grain
    all read cheap object metadata or bounded distinct counts, and on a
    connector with no cost gate the row counts are made exact because doing
    so bills nothing. The row counts a warehouse keeps no metadata for, and
    the join contract's own overlap probe, are the two things that cost
    anything, and both are offered rather than taken, combined into one
    priced ask when both need one (see `_combined_scan_handshake`): the
    envelope returns its free findings as the complete answer they are, with
    the scan priced beside them, exactly as `maintain check` and `maintain
    semantic` do.

    A dbt project that does not compile is reported first and suppresses every
    other check here, since a finding computed from a manifest a broken
    project could not have produced honestly is not a finding at all
    (#172's inertness requirement, #225's third acceptance bullet). Other
    project formats still serve the checks whose inputs are part of the project
    seam: missing relations and grain. Checks that specifically read dbt's
    ``target/`` artifacts are suppressed by name rather than preventing those
    portable checks from running.

    ``target`` is dev-target only (#715): passing ``target='dev'`` reads the dev
    namespace for the length of the command, judging models built into dev
    without editing the source allowlist. Prod-looking targets are refused.

    A key under ``meta.dex`` that no reader knows at that placement -- a
    model, a model's column, a source table, a source column, a metric, a
    test -- is warned about by file, resource, column and key, and listed
    under ``unread_declaration_keys`` (#2206). It is never a finding and
    nothing is refused, so the findings and the exit code are what they
    were; the manifest alone decides it, so it is free and is reported
    even where the warehouse is unreachable. A ``freshness`` or
    ``not_future`` block the schema refuses is likewise an ``unchecked``
    record with a reason code, not a finding.

    Metric limits (#2055) hold each metric that declares a limit to the value the
    semantic layer gives it over the declared period
    (:mod:`~.metric_limits`), in every layer, with or without a transformation
    project. Dex executes and prices those queries itself. ``api`` sends them to
    the vendor instead, which no ceiling can bound, and ``local`` has Dex run them
    from the repository's own project where the configured deployment is hosted:
    the two spellings ``explore semantic`` takes. Each holds for one call.

    ``classes``, ``evidence`` and ``decline_paid`` are for a library caller
    holding one claim per check (the Dagster asset checks, #1728), never the
    CLI. ``classes`` runs only the named classes (:data:`SELECTABLE_CLASSES`),
    skipping the compile check and build status, since that caller reads a
    manifest a dbt run just wrote; the rest are named in ``suppressed`` as
    ``not_selected``. ``evidence`` is filled with what each selected class
    measured, so a claim with no finding is a pass only where it was measured.
    ``decline_paid`` declines every count that would be paid for, as an offer
    nobody takes, so only free counts are read. ``classes_by_model`` narrows
    the declared facts each model is measured for (lowered labels), so a
    batch of claims prices only the statements its claims need.
    """

    from pathlib import Path

    if classes is not None:
        unknown = set(classes) - SELECTABLE_CLASSES
        if unknown:
            raise ValueError(f"unknown verify classes: {sorted(unknown)}")

    def selected(name: str) -> bool:
        return classes is None or name in classes

    found: dict[str, Any] = evidence if evidence is not None else {}
    reads_dev_target = False
    effective_target = target
    if target is not None:
        from ..transform.build import assert_dev_target

        assert_dev_target(
            target,
            engine.config.dbt_target,
            prod=getattr(engine.config, "dbt_prod_target", None),
        )
        reads_dev_target = True

    if api and local:
        raise RequestError("choose one of --local or --api, not both")
    limits = (
        limits_mod.LimitCheck(
            engine,
            scope={name.lower() for name in model_scope.model_names(objects)}
            if objects
            else None,
            api=api,
            local=local,
        )
        if classes is None
        else None
    )

    def with_limits(
        result: VerifyResult, adapter: Any = None, unreachable: str | None = None
    ) -> VerifyResult:
        """``result`` with the metric limits, stamped with what the command spent."""

        if limits is None:
            result.suppressed[limits_mod.CLASS] = "not_selected"
        else:
            settled, adapter = _settle_limits(
                engine,
                limits,
                adapter,
                unreachable=unreachable,
                reads_dev_target=reads_dev_target,
            )
            result.metric_limits = settled.records
            result.findings = drift_mod.rank_findings(
                [*result.findings, *settled.findings]
            )
            result.notes.extend(settled.notes)
            result.warnings.extend(settled.warnings)
            if settled.suppressed is not None:
                result.suppressed[limits_mod.CLASS] = settled.suppressed
            if settled.offer is not None:
                result.pending_offer = settled.offer
        if adapter is None or result.pending_offer is not None:
            return result
        return command_args.stamp_spend(result, adapter)

    manifest_target: str | None = None
    judged_namespace: str | None = None
    build_status_runs: dict | None = None

    project, project_reason = _read_project(engine)
    if project is None:
        reason = project_reason or "no readable project format found"
        absent = VerifyResult(
            suppressed={
                "build_status": reason,
                "no_relation": reason,
                "row_population": reason,
                "column_contract": reason,
                "grain": reason,
                "join_contract": reason,
                **dict.fromkeys(facts_mod.CLASSES, reason),
                **dict.fromkeys(raw_logs_mod.CLASSES, reason),
                "compile": reason,
                **dict.fromkeys(orchestration_contract.CLASSES, reason),
            },
            warnings=[f"maintain verify could not read the project format: {reason}"],
            target=effective_target,
        )
        return with_limits(absent)

    definitions = project.definitions()
    suppressed: dict[str, str] = {}
    findings: list = []
    notes: list[str] = []
    warnings = list(definitions.notes)
    project_dir: Path | None = None
    artifact_reason: str | None = None
    # dbt judges a declared foreign key itself, as a `relationships` test that
    # build-status reads; any other format has no such result to read (#1197).
    judges_foreign_keys = project.name != "dbt"
    if project.name == "dbt":
        try:
            project_dir = Path(engine.project_dir())
        except (ProjectError, RepoRootRequiredError) as exc:
            artifact_reason = f"dbt target/ artifacts are unavailable: {exc}"
    else:
        artifact_reason = (
            f"the '{project.name}' project format does not provide dbt target/ "
            "artifacts"
        )

    if artifact_reason is not None:
        for finding_class in (
            "compile",
            "build_status",
            "row_population",
            "column_contract",
            "join_contract",
            *facts_mod.CLASSES,
            *raw_logs_mod.CLASSES,
        ):
            suppressed[finding_class] = artifact_reason
        seam_checks = (
            "no-relation, grain and declared-foreign-key"
            if judges_foreign_keys
            else "no-relation and grain"
        )
        warnings.append(
            f"maintain verify ran {seam_checks} through the project "
            f"format seam; dbt target-dependent checks were suppressed: "
            f"{artifact_reason}"
        )
    if project_dir is not None and classes is not None:
        manifest_target = verify_mod.read_manifest_target(project_dir)
        for finding_class in ("compile", "build_status"):
            suppressed[finding_class] = "not_selected"
    elif project_dir is not None:
        manifest_target = verify_mod.read_manifest_target(project_dir)
        compile_finding, compile_notes = verify_mod.compile_check(project_dir)
        if compile_finding is not None:
            findings.append(compile_finding)
            reason = "the project does not compile"
            result = VerifyResult(
                findings=drift_mod.rank_findings(findings),
                suppressed={
                    "build_status": reason,
                    "no_relation": reason,
                    "row_population": reason,
                    "column_contract": reason,
                    "grain": reason,
                    "join_contract": reason,
                    **dict.fromkeys(facts_mod.CLASSES, reason),
                    **dict.fromkeys(raw_logs_mod.CLASSES, reason),
                    **dict.fromkeys(orchestration_contract.CLASSES, reason),
                },
                warnings=[
                    "build-status, no-relation, row-population, column-contract, "
                    "grain and join-contract findings suppressed: the project "
                    "does not compile, so its manifest cannot be trusted"
                ],
                target=effective_target,
                manifest_target=manifest_target,
            )
            if limits is not None and engine.config.semantic.vendor != "dbt":
                # A native layer reads its own files, which still say what they
                # said; dbt's metrics are part of the project that broke.
                return with_limits(result)
            result.suppressed[limits_mod.CLASS] = reason
            return result

        warnings.extend(compile_notes)
        node_results = verify_mod.node_results(
            project_dir, artifact_policy=engine.config.transform.artifacts
        )
        if node_results.found:
            build_status_runs = node_results.summary()
        build_findings, build_notes = verify_mod.build_status_findings(
            project_dir, results=node_results
        )
        findings.extend(build_findings)
        warnings.extend(build_notes)
        missing = [n for n in build_notes if "no dbt run results found" in n]
        if missing:
            suppressed["build_status"] = missing[0]

    # A scope may be spelled as separate arguments, comma-separated, or as one
    # quoted argument with the names separated by spaces: `a b`, `"a b"` and
    # `a,b` all name the same models (#1243).
    wanted = (
        {name.lower() for name in model_scope.model_names(objects)} if objects else None
    )
    cost = None
    adapter = None
    offer = None
    join_coverage: list[dict] | None = None
    parent_population: list[dict] | None = None
    temporal_contracts: list[dict] | None = None
    freshness: list[dict] | None = None
    not_future: list[dict] | None = None
    grain_coverage: list[dict] | None = None
    foreign_key_coverage: list[dict] | None = None
    fk_offer: ConfirmationRequest | None = None
    declared_logs: list[dict] | None = None
    raw_log_labels: set[str] = set()
    unreachable: str | None = None
    if not definitions.present:
        reason = "the project format returned no readable project declarations"
        suppressed["no_relation"] = reason
        suppressed["grain"] = reason
        if judges_foreign_keys:
            suppressed[fk_mod.CLASS] = reason
        if project_dir is not None:
            suppressed["row_population"] = reason
            suppressed["column_contract"] = reason
            suppressed["join_contract"] = reason
            suppressed.update(dict.fromkeys(facts_mod.CLASSES, reason))
            suppressed.update(dict.fromkeys(raw_logs_mod.CLASSES, reason))
    else:
        model_relations = dict(definitions.model_relations)
        if limits is not None:
            limits.model_relations = model_relations
        if wanted:
            # A bare model name selects every version of it, the way dbt's own
            # `--select dim_customers` does; `dim_customers.v2` selects one
            # (node ids, #1710).
            ids = NodeIds.from_definitions(definitions)
            wanted |= {
                label.lower()
                for name in list(wanted)
                for label in ids.for_selection(name).labels
            }
            # A version's file stem (`dim_customers_v2`, or a `defined_in`
            # stem) selects the version that file builds, as in `transform
            # declare` (#895).
            if project_dir is not None:
                wanted |= _version_stems(project_dir, wanted)
        try:
            if reads_dev_target:
                adapter = engine._adapter("maintain verify", reads_dev_target=True)
                # The namespaces dbt derives from the dev namespace (a package's
                # `+schema`) hold this target's own output too (#1155).
                from .. import connect as _connect

                derived = _connect.widen_dev_reads(
                    adapter,
                    engine.config,
                    _dev_relations(model_relations, project_dir),
                )
                if derived:
                    notes.append(
                        "also read the namespace(s) dbt derived from the dev "
                        f"namespace for this project's models: {', '.join(derived)}"
                    )
            else:
                adapter = engine._adapter("maintain verify")
        except DexError as exc:
            unreachable = f"warehouse unreachable: {exc}"
            suppressed["no_relation"] = f"warehouse unreachable: {exc}"
            suppressed["grain"] = f"warehouse unreachable: {exc}"
            if judges_foreign_keys:
                suppressed[fk_mod.CLASS] = f"warehouse unreachable: {exc}"
            if project_dir is not None:
                suppressed["row_population"] = f"warehouse unreachable: {exc}"
                suppressed["column_contract"] = f"warehouse unreachable: {exc}"
                suppressed["join_contract"] = f"warehouse unreachable: {exc}"
                suppressed.update(
                    dict.fromkeys(
                        (*facts_mod.CLASSES, *raw_logs_mod.CLASSES),
                        f"warehouse unreachable: {exc}",
                    )
                )
        else:
            cost = command_args.preflight_cost(adapter)
            live = adapter.list_objects()
            already = {f.identifier for f in findings if f.identifier}
            from .. import connect

            dev_scope = (
                connect.dev_target_scope(
                    adapter.name, getattr(engine.config, adapter.name, None)
                )
                if adapter is not None
                else None
            )
            live_namespaces = sorted(
                {o.identifier.rsplit(".", 1)[0] for o in live if "." in o.identifier}
            )
            if reads_dev_target:
                judged_namespace = dev_scope or (
                    ", ".join(live_namespaces) if live_namespaces else "dev"
                )
            else:
                adapter_target = getattr(adapter, "target", None)
                target_schemas = getattr(adapter_target, "schemas", None)
                judged_namespace = (
                    ", ".join(live_namespaces)
                    if live_namespaces
                    else (
                        ", ".join(target_schemas)
                        if target_schemas is not None
                        else None
                    )
                ) or None

            from ..cache import match_identifier

            # Attribute only models in this verification, never their inputs.
            identifiers = [o.identifier for o in live]
            resolved: dict[str, str | None] = {}
            ambiguous: set[str] = set()
            for label, relation in model_relations.items():
                if wanted and label.lower() not in wanted:
                    continue
                matches = match_identifier(relation, identifiers)
                resolved[label] = matches[0] if len(matches) == 1 else None
                if len(matches) > 1:
                    ambiguous.add(label.lower())
            found["resolved"] = resolved
            found["ambiguous"] = ambiguous
            relation_findings, relation_notes = (
                verify_mod.missing_relation_findings(
                    model_relations,
                    [o.identifier for o in live],
                    already,
                    dev_scope=dev_scope,
                    judged_namespace=judged_namespace,
                    manifest_target=manifest_target,
                    reads_dev_target=reads_dev_target,
                )
                if selected("no_relation")
                else ([], [])
            )
            if not selected("no_relation"):
                suppressed["no_relation"] = "not_selected"
            findings.extend(relation_findings)
            notes.extend(relation_notes)
            if (
                not reads_dev_target
                and model_relations
                and not relation_findings
                and relation_notes
            ):
                target_hint = "maintain verify --target dev"
                ns_desc = f" ({judged_namespace})" if judged_namespace else ""
                dev_desc = dev_scope or "dev"
                suppressed["no_relation"] = (
                    f"manifest relations resolve into the dev namespace ({dev_desc}), "
                    f"which is outside the judged namespace{ns_desc}; "
                    f"re-run with `{target_hint}` to verify dev models"
                )
                warnings.append(
                    f"maintain verify judged namespace '{judged_namespace or 'prod'}'; "
                    "all models resolve into the dev namespace, re-run with "
                    f"`{target_hint}`"
                )
            # A declared grain is counted with the other declared facts, in the
            # one priced statement per relation; the grain axis keeps every
            # other source, and the models no compiled manifest could carry.
            facts_plan, facts_plan_notes = (
                facts_mod.plan(project_dir, scope=wanted)
                if project_dir is not None
                else ([], [])
            )
            proven_grains: dict[str, dict] = {}
            grain_coverage = []
            spine_or_generated = (
                verify_mod.spine_or_generated_models(project_dir, adapter.dialect)
                if project_dir is not None
                else set()
            )
            # A caller selecting classes takes the declared grain alone, counted
            # with the declared facts; the grain axis's other sources (a test,
            # an entity, the naming guess) are not claims it holds.
            grain_findings, grain_warnings, grain_reason = (
                _grain_contract(
                    adapter,
                    definitions,
                    model_relations,
                    live,
                    scope=wanted,
                    counted_elsewhere={m.model for m in facts_plan if m.grain},
                    proven=proven_grains,
                    records=grain_coverage,
                    spine_or_generated=spine_or_generated,
                )
                if classes is None
                else ([], [], None)
            )
            findings.extend(grain_findings)
            warnings.extend(grain_warnings)
            if grain_reason is not None:
                suppressed["grain"] = grain_reason

            if judges_foreign_keys:
                fk_plan = fk_mod.plan(
                    definitions,
                    adapter,
                    [o.identifier for o in live],
                    scope=wanted,
                )
                if not fk_plan.declared:
                    suppressed[fk_mod.CLASS] = (
                        "the project format declares no foreign key"
                        + (" in scope" if wanted else "")
                    )
                else:
                    # The only paid axis such a format runs, asked through the
                    # same combined handshake as the rest so one offer names it.
                    fk_ask, limits_ask, _logs_ask = _combined_scan_handshake(
                        adapter,
                        lambda: (0.0, 0),
                        fk_cost=lambda: fk_mod.cost(adapter, fk_plan),
                        limits_cost=(lambda: limits.cost(adapter)) if limits else None,
                    )[3:]
                    keys = fk_mod.coverage(
                        adapter,
                        fk_plan,
                        timeout_seconds=engine.config.query.timeout_seconds,
                        handshake=fk_ask,
                    )
                    findings.extend(keys.findings)
                    warnings.extend(keys.notes)
                    foreign_key_coverage = keys.records
                    fk_offer = keys.offer
                    if limits is not None:
                        limits.run(adapter, limits_ask)

            if project_dir is not None:
                if selected("column_contract"):
                    column_findings, column_warnings, column_reason = _column_contract(
                        project_dir,
                        adapter,
                        model_relations,
                        live,
                        scope=wanted,
                        evidence=found,
                    )
                    findings.extend(column_findings)
                    warnings.extend(column_warnings)
                    if column_reason is not None:
                        suppressed["column_contract"] = column_reason
                else:
                    suppressed["column_contract"] = "not_selected"

                facts_selected = classes is None or bool(
                    set(classes) & {"grain", *facts_mod.CLASSES}
                )
                if not facts_selected:
                    facts_plan = []
                elif classes is not None:
                    facts_plan = [
                        _only_selected(
                            m,
                            (classes_by_model or {}).get(m.model.lower(), classes),
                        )
                        for m in facts_plan
                    ]
                prepared = facts_mod.prepare(
                    adapter,
                    facts_plan,
                    [o.identifier for o in live],
                    check_grain=selected("grain"),
                    tested_grain=True,
                    pii_overrides=pii_override_paths(engine.config.pii_overrides),
                )
                declared, read_by = raw_logs_mod.judged_logs(
                    project_dir, definitions.raw_logs
                )
                logs = raw_logs_mod.RawLogCheck(
                    declared,
                    read_by,
                    scope=wanted,
                    # A caller holding one claim per check names the log itself, so
                    # a model's claims never price the logs it happens to read.
                    by_reader=classes is None,
                    classes=raw_logs_mod.CLASSES if classes is None else classes,
                    classes_of=classes_by_model,
                )
                logs.prepare(adapter, [o.identifier for o in live])
                asks = _combined_scan_handshake(
                    adapter,
                    (
                        lambda: verify_mod.join_contract_cost(
                            project_dir,
                            adapter,
                            model_relations,
                            [o.identifier for o in live],
                            scope=wanted,
                        )
                    )
                    if selected("join_contract")
                    else (lambda: (0.0, 0)),
                    lambda: facts_mod.cost(adapter, prepared),
                    limits_cost=(lambda: limits.cost(adapter)) if limits else None,
                    raw_logs_cost=logs.cost,
                )
                row_ask, join_ask, facts_ask, _fk_ask, limits_ask, logs_ask = asks
                if decline_paid and engine.paradigm not in (
                    None,
                    env.Paradigm.FREE_LOCAL,
                ):
                    # An offer nobody takes: every count that would be paid
                    # for is deferred, and only the free ones are read. A
                    # connector that bills nothing has nothing to decline.
                    row_ask = join_ask = facts_ask = logs_ask = _declined
                if selected("row_population"):
                    row_findings, row_warnings, row_notes, row_reason, offer = (
                        _row_population(
                            engine,
                            adapter,
                            project_dir,
                            live,
                            scope=wanted,
                            handshake=row_ask,
                            evidence=found,
                        )
                    )
                    findings.extend(row_findings)
                    notes.extend(row_notes)
                    warnings.extend(row_warnings)
                    if row_reason is not None:
                        suppressed["row_population"] = row_reason
                else:
                    suppressed["row_population"] = "not_selected"
                join_offer = None
                if selected("join_contract"):
                    join = _join_contract(
                        engine,
                        project_dir,
                        adapter,
                        model_relations,
                        live,
                        scope=wanted,
                        handshake=join_ask,
                    )
                    findings.extend(join.findings)
                    warnings.extend(join.notes)
                    join_coverage = join.records
                    join_offer = join.offer
                    if not join.records:
                        suppressed["join_contract"] = (
                            join.notes[0]
                            if join.notes
                            else "no model in scope writes an equality join"
                        )
                else:
                    suppressed["join_contract"] = "not_selected"
                facts = facts_mod.findings(
                    adapter,
                    prepared,
                    timeout_seconds=engine.config.query.timeout_seconds,
                    handshake=facts_ask,
                    pii_overrides=pii_override_paths(engine.config.pii_overrides),
                    min_rows=engine.config.maintain.grain_min_rows,
                )
                found["facts_measured"] = set(facts.measured)
                found["facts_empty"] = set(facts.empty)
                findings.extend(facts.findings)
                warnings.extend(facts_plan_notes + facts.notes)
                parent_population = facts.parent_coverage
                temporal_contracts = facts.temporal_contracts
                freshness = facts.freshness
                not_future = facts.not_future
                grain_coverage.extend(facts.grain_coverage)
                if limits is not None:
                    limits.run(adapter, limits_ask)
                held = logs.run(
                    adapter,
                    logs_ask,
                    timeout_seconds=engine.config.query.timeout_seconds,
                )
                findings.extend(held.findings)
                warnings.extend(held.warnings)
                suppressed.update(held.suppressed)
                declared_logs, raw_log_labels = held.records, logs.labels
                # Every grain is judged by now, so a fan-out on a model whose
                # declared grain held is ranked as the expansion it is (#841).
                findings = verify_mod.damp_fanout(
                    findings, {**proven_grains, **facts.proven_grains}
                )
                # No manifest is the more specific reason than "nothing declared".
                for finding_class, reason in facts.suppressed.items():
                    suppressed[finding_class] = (
                        "not_selected"
                        if classes is not None and finding_class not in classes
                        else facts_plan_notes[0]
                        if facts_plan_notes
                        else reason
                    )
                # Every axis asks through the same shared cache, so a non-None
                # offer from any names them all; take whichever answered.
                offer = offer or join_offer or facts.offer or held.offer
            offer = offer or fk_offer

    if wanted:
        # A log is in scope by a model that reads it, and is named by its source.
        named = wanted | raw_log_labels
        findings = [f for f in findings if (f.identifier or "").lower() in named]

    if wanted and join_coverage is not None:
        join_coverage = [r for r in join_coverage if r["model"].lower() in wanted]
    if grain_coverage is not None:
        grain_coverage = _complete_grain_coverage(
            definitions, grain_coverage, scope=wanted
        )
    # Whether the project runs when it says (#1737): the schedule against the
    # graph and declarations, and the code location's load, which a sweep of
    # chosen models or classes does not run.
    if classes is not None:
        suppressed.update(dict.fromkeys(orchestration_contract.CLASSES, "not_selected"))
    else:
        contract = orchestration_contract.check(engine, load=not wanted)
        findings.extend(
            f
            for f in contract.findings
            if not wanted
            or f.code == "orchestration_unloadable"
            or (f.identifier or "").lower() in wanted
        )
        suppressed.update(contract.suppressed)
        warnings.extend(contract.warnings)
    # Unread declaration keys (#2206): the manifest alone, so free, and
    # reported whether or not the warehouse answered. A caller selecting
    # classes holds one claim per check and takes no warning beside it.
    unread_declaration_keys: list[dict] | None = None
    if classes is None and project_dir is not None:
        manifest_document = None
        with contextlib.suppress(OSError, ValueError):
            manifest_document = verify_mod._manifest_document(project_dir)
        if manifest_document is not None:
            unread_declaration_keys = declaration_keys_mod.unread_keys(
                manifest_document, scope=wanted
            )
            warnings.extend(
                declaration_keys_mod.warning(record)
                for record in unread_declaration_keys
            )
    settings = engine.config.maintain
    applied = ack_mod.apply(drift_mod.rank_findings(findings), settings)
    ack_mod.mark_records(join_coverage, applied)
    warnings.extend(applied.warnings())
    if not wanted and classes is None:
        notes.extend(
            ack_mod.unmatched_notes(
                applied,
                settings,
                looked=_verify_looked(join_coverage, found.get("rows_status") or {}),
            )
        )
    result = VerifyResult(
        findings=applied.findings,
        acknowledged=applied.acknowledged,
        acknowledgements_not_applied=applied.not_applied,
        suppressed=suppressed,
        notes=notes,
        warnings=warnings,
        target=effective_target,
        judged_namespace=judged_namespace,
        manifest_target=manifest_target,
        join_coverage=join_coverage,
        parent_population=parent_population,
        temporal_contracts=temporal_contracts,
        freshness=freshness,
        not_future=not_future,
        unread_declaration_keys=unread_declaration_keys,
        declared_logs=declared_logs,
        grain_coverage=grain_coverage,
        foreign_key_coverage=foreign_key_coverage,
        model_relations=found.get("resolved", {}),
        build_status_runs=build_status_runs,
    )
    if cost is not None:
        result.cost = cost
    if offer is not None:
        # The free half is complete and real, so it returns as the answer it
        # is, with the counts offered on top rather than gating it.
        result.pending_offer = offer
    return with_limits(result, adapter, unreachable)


def _only_selected(model: Any, chosen: frozenset[str]) -> Any:
    """``model`` with each declared-fact class not in ``chosen`` emptied. A
    parent population keeps the population filters, since they decide which
    parent keys are eligible, even where no filter claim was chosen (#1728)."""

    unselected: dict[str, Any] = {
        attribute: empty
        for finding_class, attribute, empty in _FACT_FIELDS
        if finding_class not in chosen
        and not (finding_class == "population" and "parent_population" in chosen)
    }
    return dataclasses.replace(model, **unselected)


def _declined(_estimate: float, _count: int) -> object:
    """A handshake that declines: every paid count it is asked about is
    deferred behind an offer nobody takes (#1728)."""

    return _DECLINED


#: The offer :func:`_declined` returns; never shown, never confirmed.
_DECLINED = object()

#: Each declared-fact class a :class:`~.declared_facts.DeclaredModel` carries,
#: its attribute, and what leaves the class unselected (#1728).
_FACT_FIELDS = (
    ("range", "ranges", ()),
    ("unit", "units", ()),
    ("date_format", "date_formats", ()),
    ("additivity", "additive", ()),
    ("population", "filters", ()),
    ("parent_population", "parent", None),
    ("temporal", "history", None),
    ("freshness", "freshness", ()),
    ("freshness", "freshness_unreadable", ()),
    ("not_future", "not_future", ()),
    ("not_future", "not_future_unreadable", ()),
)


def _column_contract(
    project_dir, adapter, model_relations, live, *, scope=None, evidence=None
):
    """The column-contract half of `maintain verify`, end to end (#230).

    No cost decision in it at all, unlike row population beside it: both
    sides are metadata (the compiled manifest's own declared columns, and
    ``adapter.table_metadata``'s schema lookup), so there is nothing to
    price and nothing to offer. Returns ``(findings, notes, suppressed_reason)``.

    ``scope`` is the same lowered object-name set `verify()` filters its
    findings down to afterward. Passed through here too so a scoped call
    considers only the requested models in the first place: the metadata
    lookup a model outside the scope would cost, and the summary notes
    naming models the caller never asked about, both go away rather than
    running and then being discarded by that later filter.
    """

    plan = verify_mod.column_contract_plan(project_dir, scope=scope)
    declared_by_model, undeclared, plan_notes = plan
    if not declared_by_model and not undeclared:
        reason = (
            plan_notes[0]
            if plan_notes
            else "no model in the project declares columns in schema.yml"
        )
        return [], plan_notes, reason

    check = verify_mod.column_contract_check(
        adapter,
        declared_by_model,
        model_relations,
        [o.identifier for o in live],
        undeclared,
        package_entries=getattr(plan, "package_entries", None),
    )
    if evidence is not None:
        evidence["columns_checked"] = set(check.checked)
        evidence["columns_unchecked"] = dict(check.unchecked)
    return check.findings, plan_notes + check.notes, None


def _grain_contract(
    adapter,
    definitions,
    model_relations,
    live,
    *,
    scope=None,
    counted_elsewhere: set[str] | None = None,
    proven: dict[str, dict] | None = None,
    records: list[dict] | None = None,
    spine_or_generated: set[str] | None = None,
):
    """The grain half of `maintain verify`, end to end (#229).

    No cost decision of its own, unlike row population beside it: a declared
    grain's exact check and the naming heuristic's escalation are both
    bounded-and-deliberate by the adapter's own contract (see
    ``verify.py``'s module docstring), not a scan this command doses out with
    a handshake the way row population's ``COUNT(*)`` is. Always attempts
    every selected model, declared or not, so there is no "nothing to check"
    reason to report the way column contract has for a project with no
    ``columns:`` blocks at all -- a model's grain is either declared,
    guessable by name, or reported unknown, and all three are `grain_
    findings`'s own job to sort out.

    ``counted_elsewhere`` names the models whose declared grain the declared-
    fact statement counts (#496). The declaration still ranks first in
    :func:`~.verify.grain_plan`, so those models take no other source here and
    are left out entirely, rather than falling through to the naming guess.
    """

    counted_elsewhere = counted_elsewhere or set()
    scoped_models = {
        name
        for name in model_relations
        if (scope is None or name.lower() in scope) and name not in counted_elsewhere
    }
    declared = {
        model: candidates
        for model, candidates in verify_mod.grain_plan(definitions, scope=scope).items()
        if model not in counted_elsewhere
    }
    findings, notes = verify_mod.grain_findings(
        adapter,
        declared,
        model_relations,
        [o.identifier for o in live],
        scoped_models,
        proven=proven,
        records=records,
        spine_or_generated=spine_or_generated,
    )
    return findings, notes, None


def _complete_grain_coverage(
    definitions, records: list[dict], *, scope: set[str] | None = None
) -> list[dict]:
    """``grain_coverage`` as the result carries it (#1223): the records the
    grain axis and the declared-fact statement wrote, a ``not_planned`` record
    for each declared key the priority rule left out, and an ``unchecked``
    record (``not_measured``) for any planned key neither path reached, so no
    declared key is ever absent. Sorted by model, then source rank."""

    declared = verify_mod.declared_grain_candidates(definitions, scope=scope)
    planned = verify_mod.grain_plan(definitions, scope=scope)
    seen = {
        (r["model"], r["source"], tuple(c.lower() for c in r["columns"]))
        for r in records
    }
    complete = list(records)
    for model, candidates in planned.items():
        for candidate in candidates:
            marker = (
                model,
                candidate.source,
                tuple(c.lower() for c in candidate.columns),
            )
            if marker not in seen:
                complete.append(
                    verify_mod.grain_record(
                        model, candidate, "unchecked", "not_measured"
                    )
                )
    complete.extend(verify_mod.not_planned_grain_records(declared, planned))
    if scope:
        complete = [r for r in complete if r["model"].lower() in scope]
    return verify_mod.sort_grain_records(complete)


def _join_contract(
    engine: DexEngine,
    project_dir,
    adapter,
    model_relations,
    live,
    *,
    scope=None,
    handshake=None,
) -> verify_mod.JoinContractResult:
    """The join-contract half of `maintain verify`, end to end (#228).

    Has a cost decision, unlike column contract or grain beside it: the
    overlap probe is a real warehouse scan, priced and offered the same way
    row population's row counts are, not bounded-and-deliberate by an
    adapter contract the way grain's distinct counts are. ``handshake`` is
    how `verify()` folds this axis's price into the one combined ask it
    makes together with row population, so a metered connector sees one
    priced offer naming both rather than the second one silently discarding
    the first in ``VerifyResult.pending_offer``.
    """

    plan = verify_mod.plan_join_contract(project_dir, adapter.dialect, scope=scope)
    return verify_mod.join_coverage(
        adapter,
        plan,
        model_relations,
        [o.identifier for o in live],
        timeout_seconds=engine.config.query.timeout_seconds,
        handshake=handshake,
        baseline=null_baseline(engine),
    )


def null_baseline(engine: DexEngine) -> dict[str, tuple[str | None, dict]] | None:
    """Each cached profile's per-column NULL fractions, keyed by identifier: the
    comparable baseline a column the join supplies is judged newly NULL against
    (#857). ``None`` when there is no readable cache, which leaves such a column
    listed on its join's record rather than reported."""

    try:
        cache = engine.store.load_cache()
    except Exception:  # an unreadable cache is no baseline
        return None
    if cache is None:
        return None
    return {
        dataset.identifier: (
            dataset.profiled_at,
            {c.name.lower(): c.null_fraction for c in dataset.columns},
        )
        for dataset in cache.datasets
        if dataset.profiled_at and dataset.columns
    }


def _row_population(
    engine: DexEngine,
    adapter,
    project_dir,
    live,
    *,
    scope: set[str] | None = None,
    handshake=None,
    evidence: dict[str, Any] | None = None,
):
    """The row-loss and fanout half of `maintain verify`, end to end.

    Split out because it is the only part of the command with a cost decision
    in it, and because its inert cases are its own: an install with no dialect
    engine, a project never compiled, a model whose driving parent cannot be
    identified. Returns ``(findings, warnings, notes, suppressed_reason, offer)``.

    ``handshake`` is passed straight through to :func:`~..maintain.verify.
    relation_counts`; the default (``None``) is that function's own
    standalone ask, unchanged from before #228. A caller pricing more than
    this one axis (see `verify()`'s combined handshake with join contract)
    supplies its own instead.
    """

    try:
        dialect_guard.ensure_available()
    except DialectDependencyError as exc:
        return [], [], [], str(exc), None

    skipped: dict[str, str] = {}
    checks, plan_notes, informational = verify_mod.row_population_plan(
        project_dir, adapter.dialect, scope=scope, skipped=skipped
    )
    if evidence is not None:
        evidence["rows_skipped"] = dict(skipped)
    warning_notes = [note for note in plan_notes if note not in informational]
    if not checks:
        # The plan's own first note is the reason where it has one (no compiled
        # manifest, every model skipped): it is more specific than anything this
        # layer could say, and it is already phrased for a reader.
        reason = (
            plan_notes[0]
            if plan_notes
            else "no compiled model could be lined up against a driving parent"
        )
        return [], warning_notes, informational, reason, None

    wanted = sorted({relation for check in checks for relation in check.relations})
    measured = verify_mod.relation_counts(
        adapter,
        wanted,
        live,
        timeout_seconds=engine.config.query.timeout_seconds,
        handshake=handshake,
    )
    findings, finding_notes = verify_mod.row_population_findings(
        checks,
        measured.counts,
        measured.counted,
        measured.absent,
        measured.deferred,
    )
    if evidence is not None:
        evidence["rows_status"] = verify_mod.row_population_status(
            checks, measured.counts, measured.absent, measured.deferred
        )
    warnings = warning_notes + measured.notes + finding_notes
    return findings, warnings, informational, None, measured.offer


def cmd_verify(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return to_envelope(
        verify(
            engine,
            getattr(args, "objects", None),
            target=getattr(args, "target", None),
            api=bool(getattr(args, "api", False)),
            local=bool(getattr(args, "local", False)),
        )
    )


def coverage(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    full: bool = False,
    mutate: bool = False,
    max_models: int | None = None,
    target: str | None = None,
) -> CoverageResult:
    """Which project resources the dbt tests reach, from the manifest alone (#1280).

    Free and connectionless on every connector: the manifest comes from a
    ``dbt parse`` of a throwaway copy of the project (the same parse ``maintain
    verify`` runs as its compile check), which opens no warehouse connection
    and writes nothing into the project, so the inventory describes the tree
    as it stands rather than whatever ``target/manifest.json`` a past run left.
    A project that does not parse is reported first and suppresses the
    inventory, as on ``maintain verify``. Where dbt cannot parse at all (dbt or
    ``profiles.yml`` missing, a declared package not installed), the newest
    manifest on disk is read instead and a warning dates it.

    ``objects`` is the selector ``maintain verify`` takes: names, repeated,
    comma- or space-separated, matching models (and their versions), sources
    (``source.table``), snapshots and seeds. ``full`` lifts every list cap.
    Reports, never gates: low coverage is not an error in this release.

    ``mutate`` refreshes the strength of the stale and missing models (#1284):
    ``transform test --mutate`` for each, at most ``max_models`` (25, never more)
    per run, on the dev ``target``, behind one cost handshake. It is the one
    path here that opens a connection; without it nothing does.
    """

    import json

    from ..transform.artifact_runtime import readable_artifact_dir
    from ..transform.build import missing_packages, shadow_parse
    from . import coverage as coverage_mod

    project, project_reason = _read_project(engine)
    if project is not None and project.name != "dbt":
        project_reason = (
            f"the '{project.name}' project format declares no dbt tests to inventory"
        )
        project = None
    if mutate and _values_free(engine):
        from ..values_free import ValuesFreeCode, ValuesFreeError

        # `--mutate` runs `transform test --mutate`, which was never reviewed
        # for the mode; plain coverage was, and stays allowed.
        raise ValuesFreeError(
            ValuesFreeCode.COMMAND_NOT_VALUES_FREE,
            command="maintain coverage --mutate",
        )
    if mutate and max_models is not None:
        from .coverage_refresh import REFRESH_CAP

        if max_models > REFRESH_CAP:
            raise ValueError(
                f"--max-models {max_models} is above the ceiling of {REFRESH_CAP}; "
                "every model is a mutation run of its own, so the ceiling is what "
                "keeps one refresh's cost and time predictable. Lower it, and run "
                "the command again for the next batch"
            )
    if project is None:
        reason = project_reason or "no readable project format found"
        return CoverageResult(
            suppressed={"inventory": reason},
            warnings=[f"maintain coverage could not read the project: {reason}"],
            schedule=schedule_not_read(reason),
        )
    try:
        project_dir = Path(engine.project_dir())
    except (ProjectError, RepoRootRequiredError) as exc:
        reason = f"the dbt project could not be located: {exc}"
        return CoverageResult(
            suppressed={"inventory": reason},
            warnings=[f"maintain coverage could not read the project: {reason}"],
            schedule=schedule_not_read(reason),
        )

    warnings: list[str] = []
    manifest: dict[str, Any] | None = None
    origin: dict[str, Any] | None = None
    parse_skipped: str | None = None
    missing = missing_packages(project_dir)
    if missing:
        names = ", ".join(sorted(package.describe() for package in missing))
        parse_skipped = (
            f"declared package(s) not installed ({names}); run `dex transform "
            "deps` to install them"
        )
    else:
        parsed = shadow_parse(project_dir, [], keep_manifest=True)
        if parsed["available"] and not parsed["success"]:
            finding, _ = verify_mod.compile_failure(parsed)
            if finding is not None and _values_free(engine):
                # dbt's parse error can quote the YAML it failed on, test
                # arguments included, so the mode keeps the code alone.
                finding = finding.model_copy(
                    update={
                        "detail": "dbt could not parse the project (its message "
                        "is withheld in values-free mode)",
                        "data": {},
                    }
                )
            reason = "the project does not compile"
            return CoverageResult(
                findings=[finding] if finding is not None else [],
                suppressed={"inventory": reason},
                warnings=[
                    "maintain coverage reported no inventory: the project does "
                    "not compile, so its manifest cannot be trusted"
                ],
                schedule=schedule_not_read(reason),
            )
        if parsed["available"]:
            manifest = parsed.get("manifest")
            if manifest is None:
                parse_skipped = "dbt parsed the project but wrote no readable manifest"
            else:
                origin = {"source": "parsed"}
        else:
            parse_skipped = str(parsed["reason"])

    if manifest is None:
        path = readable_artifact_dir(project_dir) / "manifest.json"
        loaded = None
        if path.is_file():
            with contextlib.suppress(OSError, ValueError):
                loaded = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            reason = (
                f"dex could not parse the project ({parse_skipped}) and found no "
                "manifest.json on disk to read instead"
            )
            return CoverageResult(
                suppressed={"inventory": reason},
                warnings=[f"maintain coverage reported no inventory: {reason}"],
                schedule=schedule_not_read(reason),
            )
        manifest = loaded
        generated = (manifest.get("metadata") or {}).get("generated_at")
        origin = {"source": "artifact"}
        if generated:
            origin["generated_at"] = generated
        warnings.append(
            f"maintain coverage read the manifest on disk"
            f"{f' generated at {generated}' if generated else ''}, not a fresh "
            f"parse ({parse_skipped}): tests added or removed since then are "
            "not reflected"
        )

    from . import coverage_declarations, coverage_runs

    notes: list[str] = []
    # Last run status (#1285): files only. A manifest read from disk is the
    # one the run wrote, so its tests are attributed against it all the same.
    run = coverage_runs.last_run(project_dir, manifest)
    notes.extend(run.notes)
    warnings.extend(run.warnings)
    # Recorded mutation results (#1284), from the store: no connection.
    loader = getattr(engine.store, "load_mutation_records", None)
    records: dict[str, dict[str, Any]] | None = None
    if loader is None:
        notes.append(
            "no model carries a strength: the configured store keeps no "
            "mutation records, so `transform test --mutate` results are not "
            "kept between commands"
        )
    else:
        try:
            records = loader()
        except Exception as exc:  # scratch state: a bad read costs the section
            records = None
            warnings.append(
                f"recorded mutation results could not be read "
                f"({type(exc).__name__}), so no model carries a strength"
            )

    # What singular tests read (#1282): their Jinja rendered statically, and a
    # test only a compile can render read from the newest compiled manifest on
    # disk where it holds that test unchanged. Files only, no connection.
    referenced, singular_block = _singular_reads(engine, project_dir, manifest, full)
    selector = model_scope.model_names(objects) if objects else None
    inventory = coverage_mod.inventory(
        manifest,
        selector=selector,
        full=full,
        statuses=run.statuses,
        records=records,
        referenced=referenced,
    )
    refresh: dict[str, Any] | None = None
    spend = None
    cost = None
    if mutate:
        from . import coverage_refresh

        if records is None or loader is None:
            raise ValueError(
                "maintain coverage --mutate has nowhere to keep what it measures: "
                "the configured store keeps no mutation records"
            )
        if origin is not None and origin.get("source") == "artifact":
            raise ValueError(
                "maintain coverage --mutate needs a fresh parse of the project, "
                f"and dex could not parse it ({parse_skipped}); fix that first"
            )
        candidates = coverage_refresh.candidates(inventory)
        refresh, refresh_warnings, spend, cost = coverage_refresh.refresh(
            engine,
            manifest,
            candidates,
            selector=selector,
            limit=max_models,
            target=target,
        )
        warnings.extend(refresh_warnings)
        if refresh["ran"]:
            # Read again, so each section shows what this run measured.
            try:
                records = loader()
            except Exception as exc:  # scratch state, as above
                warnings.append(
                    f"recorded mutation results could not be read back "
                    f"({type(exc).__name__}) after the refresh"
                )
            else:
                inventory = coverage_mod.inventory(
                    manifest,
                    selector=selector,
                    full=full,
                    statuses=run.statuses,
                    records=records,
                    referenced=referenced,
                )
    if records is not None:
        notes.append(
            "strength is the recorded `transform test --mutate` score: it counts "
            "only the defects Dex plants, describes the run at recorded_at, and "
            "a stale one no longer describes the model's SQL or its tests. "
            "Re-run `transform test --mutate <model>` to refresh one"
        )
    selected_models = {
        uid for uid in coverage_mod.selected_ids(inventory) if uid.startswith("model.")
    }
    native_models, native_notes = _native_declared_models(engine)
    semantic = _vendor_semantic_layer(engine)
    vendor = (getattr(engine.config.semantic, "vendor", None) or "dbt").lower()
    if vendor != "dbt" and semantic is None and not native_models:
        native_notes.append(
            f"the {vendor} semantic layer could not be read, so its declarations "
            "are not listed; `maintain semantic` names what failed"
        )
    if semantic is not None:
        native_notes.extend(semantic.notes)
    declared = coverage_declarations.declarations(
        manifest,
        selected=selected_models,
        values_free=_values_free(engine),
        full=full,
        semantic=semantic,
        native_models=native_models,
        selector=selector,
    )
    notes.extend(native_notes)
    elided = dict(inventory.elided)
    elided["declared_facts"] = declared["elided"]
    elided["unread_declaration_keys"] = declared["unread_elided"]
    # Which models the schedule reaches (#1755): the repository alone.
    from .coverage_schedule import schedule_section

    schedule, scheduled, schedule_elided, schedule_notes = schedule_section(
        engine,
        (label for label, _name, _tested in inventory.models.values()),
        scoped=selector is not None,
        full=full,
    )
    summary = inventory.summary
    if scheduled is not None and summary is not None:
        summary = {**summary, "models": {**summary["models"], "scheduled": scheduled}}
    elided["schedule"] = schedule_elided
    notes.extend(schedule_notes)
    return CoverageResult(
        summary=summary,
        scope=inventory.scope,
        sections=inventory.sections,
        schedule=schedule,
        declarations={
            "summary": declared["summary"],
            "facts": declared["facts"],
            "stale_claims": declared["stale_claims"],
            "unread_keys": declared["unread_keys"],
        },
        last_run=run.run,
        excluded=inventory.excluded,
        elided=elided,
        manifest=origin,
        refresh=refresh,
        singular_tests=singular_block,
        spend=spend,
        **({"cost": cost} if cost is not None else {}),
        notes=[*inventory.notes, *notes, *declared["notes"]],
        warnings=[*warnings, *inventory.warnings],
    )


def _singular_reads(
    engine: DexEngine, project_dir: Path, manifest: dict[str, Any], full: bool
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """The ``referenced`` tier's reads, or ``(None, None)`` where none ran."""

    import json

    from ..transform.artifact_runtime import readable_artifact_dir
    from .coverage_singular import singular_reads

    dialect = None
    with contextlib.suppress(Exception):
        from ..adapters import get_dialect

        dialect = get_dialect(engine.connector or engine.config.connector)
    artifact = None
    path = readable_artifact_dir(project_dir) / "manifest.json"
    if path.is_file():
        with contextlib.suppress(OSError, ValueError):
            loaded = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(loaded, dict) and loaded is not manifest:
                artifact = loaded
    try:
        return singular_reads(manifest, artifact=artifact, dialect=dialect, full=full)
    except Exception:  # a reader failure costs this tier, never the inventory
        return None, None


def _values_free(engine: DexEngine) -> bool:
    from ..values_free import ResultMode

    return getattr(engine, "result_mode", None) is ResultMode.VALUES_FREE


def cmd_coverage(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        result = coverage(
            engine,
            getattr(args, "objects", None),
            full=bool(getattr(args, "full", False)),
            mutate=bool(getattr(args, "mutate", False)),
            max_models=getattr(args, "max_models", None),
            target=getattr(args, "target", None),
        )
    except ValueError as exc:
        return env.error_for(exc)
    return to_envelope(result)


def cmd_incidents(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    from . import incident_sources

    try:
        result = incident_sources.incidents(
            engine,
            getattr(args, "objects", None),
            invocations=getattr(args, "invocations", None),
        )
    except ValueError as exc:
        return env.error_for(exc)
    return to_envelope(result)


def cmd_diagnose(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    from . import diagnose

    try:
        result = diagnose.diagnose(
            engine,
            getattr(args, "objects", None),
            invocations=getattr(args, "invocations", None),
        )
    except ValueError as exc:
        return env.error_for(exc)
    return to_envelope(result)


def semantic_drift(engine: DexEngine, objects: list[str] | None = None) -> DriftResult:
    """Definitions that no longer match: dangling references, new categoricals.

    Two-phase on billed connectors: definition and reference checks are free and
    run immediately; the dimension-cardinality scan is offered on top. An
    unconfirmed call is a complete answer for the free half, not a pending
    charge, so it returns ``ok`` carrying those findings and an offer for the
    scan rather than throwing away work that cost nothing but is real.
    """

    store = _maintain_store(engine)
    snap = _require_baseline(store)
    current_transform, current_semantic, no_project = _read_layers(engine)
    if no_project is not None:
        raise ProjectError(f"the semantic axis needs a project: {no_project}")

    warnings: list[str] = []
    if snap.semantic_layer is None:
        warnings.append(
            "the baseline has no semantic fingerprint, so every definition "
            "reads as new; re-run `maintain snapshot` to fix the baseline"
        )
    # Extended here rather than at the two returns so the confirmation path
    # carries them too: the free findings it returns are bounded by whatever the
    # format could not supply, exactly as the settled ones are.
    warnings.extend(_layer_notes(snap.semantic_layer, current_semantic))
    scope_names = list(objects or [])

    adapter = engine._adapter("maintain semantic")
    connector = adapter.name
    current_datasets = snapshot_mod.warehouse_from_metadata(adapter).datasets
    free_findings = _semantic_scope(
        drift_mod.semantic_free_drift(
            current_transform, current_semantic, current_datasets, snap
        ),
        scope_names,
    )
    declared, declaration_status, declaration_warnings = _declaration_drift(
        current_transform, current_semantic, snap, scope_names
    )
    free_findings.extend(declared)
    warnings.extend(declaration_warnings)
    checks = drift_mod.cardinality_plan(
        current_semantic, snap, _semantic_names(scope_names) if scope_names else None
    )
    offer: ConfirmationRequest | None = None
    billed_findings: list[drift_mod.DriftFinding] = []
    if checks:
        estimate, per_table = drift_mod.cardinality_estimate(adapter, checks)
        offer = command_args.confirmation_request(
            "maintain semantic",
            adapter,
            estimate,
            per_table=per_table,
            axes=["semantic_cardinality"],
            notes=[
                "the definition and reference findings in this envelope are "
                "final; the estimate buys the dimension-cardinality scan on top "
                "of them"
            ],
        )
    if offer is None:
        billed_findings = _semantic_scope(
            drift_mod.cardinality_drift(adapter, checks, current_semantic),
            scope_names,
        )

    ranked = drift_mod.rank_findings(free_findings + billed_findings)
    by_axis = _record_axes(store, snap, connector, {"semantic": (ranked, scope_names)})
    # Identical warnings either way. Every reason this baseline may not describe
    # the warehouse bounds the free findings exactly as it bounds the settled
    # ones, and the unconfirmed call is the one a session makes first, so it is
    # the last place that caveat should go missing.
    warnings = warnings + _baseline_warnings(
        store, snap, engine.config.profile_freshness_hours
    )
    if offer is not None:
        # The free half is complete and real, so it returns as the answer it is,
        # with the scanning half offered on top rather than gating it.
        result = _drift_result(
            engine, by_axis, snap, store, warnings=warnings, transform=current_transform
        )
        result.declaration_drift = declaration_status
        result.pending_offer = offer
        return result
    result = _drift_result(
        engine, by_axis, snap, store, warnings=warnings, transform=current_transform
    )
    result.declaration_drift = declaration_status
    return command_args.stamp_spend(result, adapter)


def cmd_semantic(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(semantic_drift(engine, getattr(args, "objects", None)))


def check(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    include_elementary: bool = False,
) -> DriftResult:
    """The everyday sweep across every axis.

    Two-phase by construction: the free axes (schema, volume, semantic
    references) always run and their findings always return; the scanning axes
    (grain, cardinality, and the shape of a watched JSON column) run immediately
    on free connectors and behind one
    combined estimate on billed ones. An unconfirmed call on a billed connector
    is therefore a complete answer for three axes rather than a pending charge,
    and says so: ``ok``, with ``axes_run`` naming what finished and ``offer``
    naming what the estimate would add.

    ``objects`` narrows every axis exactly like the focused detectors do:
    schema/volume/grain resolve it against known identifiers (raising if a
    name matches nothing), while the semantic axis matches names against
    definitions too (a metric, dimension, or measure name, not only a table).
    Unscoped, the paid grain/cardinality estimate covers everything the
    baseline knows about; a narrowed run prices and bills only the scoped
    subset, not just the reported findings.

    The Elementary package's relations are left out of the schema, volume and
    grain axes unless ``include_elementary`` (#1613): taken out of both sides
    before anything compares, plans or prices them, and named under
    ``excluded``. The semantic axis reads the full warehouse, since it checks
    the project's definitions rather than the package's tables.
    """

    store = _maintain_store(engine)
    snap = _require_baseline(store)
    config = engine.config
    scope_names = list(objects or [])

    layer_warnings: list[str] = []
    current_transform, current_semantic, no_project = _read_layers(engine)
    project_available = no_project is None
    if no_project is not None:
        layer_warnings.append(f"semantic axis skipped (no project: {no_project})")
    # All four layers: `check` sweeps every axis, so both the baseline's limits
    # and the current read's bound what it reports. Added before the two returns
    # so the confirmation path carries them as well.
    layer_warnings.extend(
        _layer_notes(
            snap.transform_layer,
            snap.semantic_layer,
            current_transform,
            current_semantic,
        )
    )

    adapter = engine._adapter("maintain check")
    connector = adapter.name
    current_datasets = snapshot_mod.warehouse_from_metadata(adapter).datasets
    scope = _resolve_scope(scope_names, current_datasets, snap) if scope_names else None
    names = _semantic_names(scope_names) if scope_names else None
    # The warehouse axes read both sides less the Elementary package's
    # relations (#1613); the semantic axis below keeps the full warehouse.
    left = package_mod.leave_out(
        engine,
        [d.identifier for d in current_datasets],
        snap,
        scope=scope,
        include=include_elementary,
    )
    checked_datasets = left.datasets(current_datasets)
    checked = left.snapshot(snap)
    warnings = _grain_baseline_warnings(checked) + _column_detail_warnings(checked)
    warnings.extend(layer_warnings)

    schema_findings = drift_mod.schema_drift(
        checked_datasets, checked, scope, current_transform
    )
    declared, declared_notes = _declared_schema_drift(
        engine, checked_datasets, checked, scope
    )
    schema_findings.extend(declared)
    warnings.extend(declared_notes)
    # Same as in schema_drift() (#543): a dataset only one side covers is named
    # beside the block of findings it accounts for.
    warnings.extend(drift_mod.scope_mismatch_warnings(checked_datasets, checked, scope))
    warnings.extend(
        drift_mod.built_relation_warnings(
            checked_datasets, checked, scope, current_transform
        )
    )
    # Not scoped by `objects`, same reason as in schema_drift(): a model's
    # identifier is its project name, not a warehouse identifier.
    schema_findings.extend(drift_mod.transform_drift(current_transform, checked))
    schema_findings = left.findings(schema_findings)
    volume_findings = left.findings(
        drift_mod.volume_drift(checked_datasets, checked, scope)
    )
    warnings.extend(drift_mod.uncomparable_volume(checked_datasets, checked, scope))
    semantic_findings = (
        _semantic_scope(
            drift_mod.semantic_free_drift(
                current_transform, current_semantic, current_datasets, snap
            ),
            scope_names,
        )
        if project_available
        else []
    )
    if project_available:
        declared, declaration_status, declaration_warnings = _declaration_drift(
            current_transform, current_semantic, snap, scope_names
        )
        semantic_findings.extend(declared)
        warnings.extend(declaration_warnings)
    else:
        declaration_status = {
            "checked": False,
            "reason": f"the semantic axis was skipped (no project: {no_project})",
        }

    # Rebuilt rather than carried over from `_read_layers`: that one asks for the
    # baseline tier, and a format narrower than it still declares a grain worth
    # re-verifying here.
    project, _ = _read_project(engine)
    composed_definitions = _composed_definitions(engine, project)
    plan = drift_mod.grain_plan(
        adapter,
        checked,
        scope,
        composed_definitions,
        semantic=current_semantic,
        excluded=left.lowered,
    )
    # Added before both returns, so a declared grain the survey could not reach
    # is reported whether the scans run or stop at the handshake.
    warnings.extend(plan.notes)
    checks = drift_mod.cardinality_plan(current_semantic, snap, names)
    # The watched JSON columns (#2111): priced here, read below with the other scans.
    reads = shape_mod.ShapeReads(
        _payload_columns(engine, project), snap.warehouse.shapes, pinning=False
    )
    if reads.columns:
        reads.prepare(adapter, [d.identifier for d in current_datasets], scope)
    scans_needed = plan.scans() or bool(checks) or bool(reads.jobs)
    # The grain probes and the dimension-cardinality counts share each table's
    # one statement where the adapter can take it (#275), so they share one map
    # for the estimate and the run alike.
    batched = drift_mod.batched_probes(adapter, plan, checks)
    offer: ConfirmationRequest | None = None
    grain_total = card_total = 0.0
    if scans_needed and command_args.cost_gate(adapter) is not None:
        grain_total, grain_per = drift_mod.grain_estimate(adapter, plan, batched)
        card_total, card_per = drift_mod.cardinality_estimate(adapter, checks, batched)
        per_table = dict(grain_per)
        for identifier, estimate in card_per.items():
            per_table[identifier] = per_table.get(identifier, 0.0) + estimate
        shape_total, shape_per = reads.cost()
        per_table |= shape_per
        # Only the axes with work planned, so the offer names what the estimate
        # actually buys rather than the pair it usually covers.
        grain_planned = plan.scans()
        offered_axes = [
            axis
            for axis, planned in (
                ("grain", grain_planned),
                ("semantic_cardinality", bool(checks)),
                (shape_mod.AXIS, bool(reads.jobs)),
            )
            if planned
        ]
        offer = command_args.confirmation_request(
            "maintain check",
            adapter,
            grain_total + card_total + shape_total,
            per_table=per_table,
            axes=offered_axes,
            notes=[
                "the schema, volume, and semantic reference findings in this "
                "envelope are final; the estimate buys the "
                + (
                    "grain, dimension-cardinality and JSON shape"
                    if reads.jobs
                    else "grain and dimension-cardinality"
                )
                + " scans on top of them"
            ],
        )

    # The orchestration layer (#1736): free, so on both paths.
    from .orchestration_drift import orchestration_drift

    orchestration = orchestration_drift(engine, snap)
    if orchestration is not None:
        warnings.extend(orchestration.warnings)

    # Identical warnings on both paths: what bounds the settled answer bounds the
    # free one too, and the unconfirmed call is the one a session opens with.
    warnings = warnings + _baseline_warnings(
        store, checked, engine.config.profile_freshness_hours
    )

    if offer is not None:
        drift_mod.annotate_impacts(schema_findings + volume_findings, checked)
        reads.decline(shape_mod.NOT_CONFIRMED, "the scan was not confirmed")
        warnings.extend(reads.say())
        by_axis = {
            "schema": drift_mod.rank_findings(schema_findings),
            "volume": drift_mod.rank_findings(volume_findings),
        }
        if project_available:
            by_axis["semantic"] = drift_mod.rank_findings(semantic_findings)
        if orchestration is not None:
            by_axis["orchestration"] = drift_mod.rank_findings(orchestration.findings)
        axis_results = _record_axes(
            store,
            snap,
            connector,
            {a: (f, scope_names) for a, f in by_axis.items()},
            left=left,
        )
        result = _drift_result(
            engine,
            axis_results,
            checked,
            store,
            warnings=warnings,
            transform=current_transform,
        )
        result.declaration_drift = declaration_status
        result.pending_offer = offer
        result.shape_coverage = reads.records or None
        return _left_out(result, left, "maintain check")

    # The grain and cardinality scans below were admitted with these reads.
    reads.run("maintain check", reserved=grain_total + card_total)
    shape_findings = _shape_findings(engine, reads, snap)
    warnings.extend(reads.say())
    probes = drift_mod.run_batched_probes(adapter, batched)
    planned_notes = len(plan.notes)
    grain_findings = left.findings(
        drift_mod.grain_drift(
            adapter,
            plan,
            timeout_seconds=config.query.timeout_seconds,
            min_rows=config.maintain.grain_min_rows,
            probes=probes,
        )
    )
    # What the run itself could not judge, said after the plan's own notes.
    warnings.extend(plan.notes[planned_notes:])
    semantic_findings = semantic_findings + _semantic_scope(
        drift_mod.cardinality_drift(adapter, checks, current_semantic, probes),
        scope_names,
    )

    drift_mod.annotate_impacts(
        schema_findings + volume_findings + grain_findings, checked
    )
    by_axis = {
        "schema": drift_mod.rank_findings(schema_findings),
        "volume": drift_mod.rank_findings(volume_findings),
        "grain": drift_mod.rank_findings(grain_findings),
    }
    if reads.compared():
        by_axis[shape_mod.AXIS] = shape_findings
    if project_available:
        by_axis["semantic"] = drift_mod.rank_findings(semantic_findings)
    if orchestration is not None:
        by_axis["orchestration"] = drift_mod.rank_findings(orchestration.findings)
    axis_results = _record_axes(
        store,
        snap,
        connector,
        {a: (f, scope_names) for a, f in by_axis.items()},
        left=left,
        shapes=reads.compared_shapes(),
    )
    result = _drift_result(
        engine,
        axis_results,
        checked,
        store,
        warnings=warnings,
        transform=current_transform,
        looked=_grain_looked(plan, scope_names),
    )
    result.declaration_drift = declaration_status
    result.shape_coverage = reads.records or None
    return command_args.stamp_spend(_left_out(result, left, "maintain check"), adapter)


def cmd_check(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _drift_envelope(
        check(
            engine,
            getattr(args, "objects", None),
            include_elementary=getattr(args, "include_elementary", False),
        )
    )


def reconcile(
    engine: DexEngine,
    drift_class: str | None = None,
    *,
    findings: list[str] | None = None,
    relations: list[str] | None = None,
    renames: list[str] | None = None,
) -> ReconcileResult:
    """Propose the edits that reconcile detected drift.

    ``findings`` (ids) and ``relations`` select part of the report (#2048): the
    plans then hold those findings' edits, and ``selection`` says what they mean
    for the rest. The drift report itself is never changed.

    ``renames`` (``relation.old=new``) are possible renames a person confirmed
    (#2054). Each is planned as the rename, in place of its drop and its add, beside
    whatever else is planned. One the report does not hold is refused.

    Reads the last drift report, never re-scans, and writes nothing to the
    project: applying is ``transform apply <plan-id>``, so the human-edit
    conflict handshake is inherited unchanged.

    **Whether a mechanical edit may be proposed at all is the project's to
    declare.** A format that cannot receive an edit, because its source of truth
    is the code that generated it and writing into the reduction would edit an
    artifact regenerated on the next run, declines the write tier, and every
    finding here comes back advisory. That used to be true by accident: both
    mechanical paths key on the ``models/staging/stg_<table>.*`` scaffold
    convention and fail closed, so a generated tree was safe as long as its
    directories happened not to use that vocabulary. Asking the tier makes it
    safe because the format said so. The convention checks stay as a second line;
    the declaration replaces the coincidence, not the check that made the
    coincidence survivable.
    """

    from ..adapters.project import EditableProject, PlacingProject, placement_gap
    from ..transform import plans as plans_mod
    from . import reconcile as reconcile_mod
    from . import renames as renames_mod

    given_renames = selection_mod.terms(renames, "rename")
    wanted_ids = selection_mod.terms(findings, "finding")
    wanted_relations = selection_mod.terms(relations, "relation")
    store = _maintain_store(engine)
    snap = _require_baseline(store)
    report = _stored_drift(store)
    if report is None:
        raise NoBaselineError(
            "no drift report yet; run `maintain check` (or a focused detector) "
            "first so reconcile has detected drift to propose fixes for"
        )

    warnings: list[str] = []
    if report.snapshot_created_at != snap.created_at:
        if given_renames:
            raise RequestError(
                "the drift report was measured against another baseline, so it cannot "
                "say the rename still holds. Nothing was planned; re-run `maintain "
                "check`, then reconcile again"
            )
        warnings.append(
            "the drift report was computed against an older snapshot; re-run "
            "`maintain check` before reconciling so the proposals match the "
            "current baseline"
        )

    reported = drift_mod.rank_findings(
        [finding for result in report.axes.values() for finding in result.findings]
    )
    intent = (
        f"maintain reconcile {drift_class}" if drift_class else "maintain reconcile"
    )
    confirmed = (
        renames_mod.confirm(given_renames, reported, drift_class)
        if given_renames
        else []
    )
    if wanted_ids is None and wanted_relations is None:
        chosen = [f for f in reported if drift_class in (None, f.axis)]
        left_out = None
    else:
        chosen = selection_mod.select(
            reported,
            drift_class=drift_class,
            finding_ids=wanted_ids,
            relations=wanted_relations,
        )
        kept = {f.finding_id for f in chosen}
        # A confirmed rename is asked for by name, so it joins the selection.
        kept.update(i for rename in confirmed for i in rename.finding_ids)
        chosen = [f for f in reported if f.finding_id in kept]
        left_out = [f for f in reported if f.finding_id not in kept]
        intent += "".join(
            f" {flag} {','.join(names)}"
            for flag, names in (
                ("--finding", wanted_ids),
                ("--relation", wanted_relations),
            )
            if names
        )
        warnings.extend(selection_mod.rename_cautions(chosen, left_out))
    intent += "".join(f" --rename {rename.change}" for rename in confirmed)
    # An acknowledged finding is intended, so nothing is proposed for it unless
    # it is asked for by id (#646).
    accepted = ack_mod.apply(reported, engine.config.maintain).ids - set(
        wanted_ids or ()
    )
    skipped = [f for f in chosen if f.finding_id in accepted]
    chosen = [f for f in chosen if f.finding_id not in accepted]
    if left_out is not None:
        left_out = [f for f in left_out if f.finding_id not in accepted]
    if skipped:
        warnings.append(
            f"{len(skipped)} acknowledged finding(s) got no proposal; name one with "
            "--finding to plan it anyway"
        )
    # The orchestration layer's findings take their own route (#1736): its
    # stale entries re-derived into a plan of their own, hand edits advisory.
    orchestration_findings = [f for f in chosen if f.axis == "orchestration"]
    pending = [f for f in chosen if f.axis != "orchestration"]
    if not pending:
        result = ReconcileResult(warnings=warnings)
        repaired: dict[str, str] = {}
        if orchestration_findings:
            repaired = _reconcile_orchestration(
                engine, snap, orchestration_findings, intent, result, left_out
            )
        return _answered(engine, store, snap, result, chosen, left_out, [], repaired)

    # One construction for the whole command, reused for the write tier and the
    # declarations below. Three separate reads is three loads of the same
    # project, and only the first of them was guarded against a format that
    # cannot be built at all.
    project, no_project = _read_project(engine)
    editable = project if isinstance(project, EditableProject) else None
    view = None
    # A semantic vendor answers for the schema findings it produced itself,
    # because only it knows how to take a column out of its own document and
    # what else goes with it. Everything else takes the project's route.
    semantic_source, _ = _semantic_schema_source(engine)
    if no_project is not None:
        # Its own sentence rather than the write-tier one below: a format that
        # could not be built declined nothing, and telling someone their format
        # refuses edits sends them to implement a tier they already have.
        warnings.append(
            "no project format could be built, so every proposal below is "
            f"advisory and no plan is stored: {no_project}. Reconcile what these "
            "findings describe wherever your models are actually defined"
        )
    elif editable is None:
        named = getattr(project, "name", "this")
        warnings.append(
            f"the '{named}' project format does not implement the write tier, so "
            "every proposal below is advisory and no plan is stored: dex will not "
            "author an edit into a project the format says cannot receive one. "
            "Reconcile what these findings describe wherever your models are "
            "actually defined"
        )
    elif not isinstance(editable, PlacingProject):
        # A format holding some of `PlacingProject` and not the rest gets told
        # which member is missing, because the general message below would send
        # it to the ones it already wrote. That is the difference between the
        # gap being reported here and it surfacing as `AttributeError` from
        # inside the reconcile the tier check already let through.
        warnings.append(
            placement_gap(editable)
            or (
                f"the '{editable.name}' project format implements the write tier, "
                "but does not say where a proposed edit lands, so reconcile has no "
                "path to plan an edit against and every proposal below is "
                "advisory. A format reaches this path by implementing "
                "`PlacingProject`: `load` returns the view an edit is pinned "
                "against, `edit_path` answers where an edit of a given kind goes "
                "and may decline a kind by answering None, and `editing_surface` "
                "declares the region those paths must stay inside"
            )
        )
    else:
        try:
            view = editable.load()
        except (ProjectError, ValueError) as exc:
            # A repository whose only layer is a semantic one (#912) still has
            # that layer's own findings to reconcile, through its own route;
            # only the project's half has nowhere to land.
            # A semantic vendor with no project beside it is that repository's
            # one layer: its findings on the other axes (a contradicted key on
            # grain, say) are advisory there too, never a refusal (#1259). That
            # holds for a native vendor whose source has no schema channel as
            # well: the layer is still the repository's one layer, and its
            # findings still have nowhere to land but a person's edit.
            if semantic_source is None and not _native_semantic_vendor(engine):
                raise ProjectError(f"reconcile edits a project: {exc}") from exc
            warnings.append(
                f"no transformation project to edit ({exc}), so every proposal "
                "for it below is advisory; the semantic layer's own findings are "
                "planned through its own route"
            )

    # Hoisted rather than inlined into the call: this load can now refuse, and a
    # refusal raised from inside an argument list reads as though `build` did it.
    cache = readable_cache(store)

    # What the project declares, which is a different question from what its
    # files contain. `view` carries the bytes an edit is pinned against; this
    # carries the grain, and an edit that contradicts a declared grain is one no
    # format is obliged to keep. Tier 1, so the read cannot raise; `None` is the
    # answer when there was no format to read it from. Composed with a
    # differing semantic vendor's own keys, so a proposal for a column
    # Ossie already covers via a declared composite is not suggested as if
    # nothing declared it.
    definitions = _composed_definitions(engine, project)
    # A finding recorded in values-free mode names what it left out (#2047), and
    # an edit is never built from what is not there.
    reduced = [f for f in pending if f.data.get(withheld_mod.WITHHELD_FIELDS)]
    pending = [f for f in pending if f not in reduced]
    semantic_findings = [
        f
        for f in pending
        if semantic_source is not None and semantic_source.handles_finding(f)
    ]
    pending = [f for f in pending if f not in semantic_findings]
    # A confirmed rename comes first, and the rest of the drift is planned over the
    # project as it leaves it, so one file two of them edit is one edit (#2054).
    renamed = renames_mod.plan_renames(confirmed, view, snap, reported)
    warnings.extend(renamed.warnings)
    settled = {i for rename in confirmed for i in rename.finding_ids}
    in_layer = renames_mod.held_in_layer(semantic_findings, confirmed)
    semantic_findings = [f for f in semantic_findings if f not in in_layer]

    def build(
        wanted: list[drift_mod.DriftFinding],
    ) -> tuple[list[Proposal], list[PlanEdit], list[str]]:
        return reconcile_mod.build(
            wanted,
            snap,
            cache,
            renamed.view,
            pii_overrides=pii_override_paths(engine.config.pii_overrides),
            placement=editable if isinstance(editable, PlacingProject) else None,
            definitions=definitions,
            applied_plans=(
                None
                if view is None
                else lambda: _applied_plans(engine, view.root, warnings)
            ),
            reported=reported if left_out is not None else None,
        )

    proposals, edits, build_warnings = build(
        [f for f in pending if f.finding_id not in settled]
    )
    for rename in renamed.absorbed:
        # Where an applied plan or a hand edit made the rename, the covering says so.
        found = build([rename.finding, *rename.halves])[0]
        proposals.extend(
            found
            if found and all(p.covered is not None for p in found)
            else [renames_mod.without_edits(rename, renamed.view, snap)]
        )
    proposals = [
        *renamed.proposals,
        *proposals,
        *(renames_mod.layer_advisory(f) for f in in_layer),
    ]
    edits = list({edit.path: edit for edit in [*renamed.edits, *edits]}.values())
    warnings.extend(build_warnings)
    # Reconcile was the one project-reading command that dropped these, and the
    # declarations channel is one no command read at all: a format that says it
    # could not supply something says it here too, where an edit is at stake.
    warnings.extend(
        _layer_notes(definitions, snap.transform_layer, snap.semantic_layer)
    )

    proposals = [*proposals, *(reconcile_mod.withheld_advisory(f) for f in reduced)]
    result = ReconcileResult(proposals=proposals, warnings=warnings)
    # A plan is pinned to the directory its edits were planned against, so there is
    # no plan without a project to pin to. `build` returns no edits without one,
    # which is the same statement from the other side.
    if edits and view is not None:
        # Only the plan store needs the repo root, so asking for it here keeps the
        # advisory-only path reachable for an engine that has none.
        repo_root = engine.require_repo_root("storing a reconcile plan")
        plan, diffs, plan_warnings = plans_mod.plan(
            intent,
            edits,
            project_dir=view.root,
            repo_root=repo_root,
            store=cast(Store, store),
            # The format that placed these edits also validates them. Passing it
            # is what keeps the two halves of the check on the same project: the
            # surface each path must land in, and the file each edit is pinned
            # against. dbt reaches the identical checks through this argument as
            # it did without it, and reuses the view it already loaded.
            project_format=editable,
        )
        result.diffs = diffs
        result.warnings.extend(plan_warnings)
        result.plan_id = plan.plan_id
        for p in result.proposals:
            if p.kind == "mechanical":
                p.plan_id = plan.plan_id
    if semantic_findings:
        _reconcile_semantic(engine, semantic_source, semantic_findings, intent, result)
    repaired = {}
    if orchestration_findings:
        repaired = _reconcile_orchestration(
            engine, snap, orchestration_findings, intent, result, left_out
        )
    if any(p.covered is not None for p in result.proposals) and (
        any(p.covered is None for p in result.proposals)
        # What a selection left out has its own warning in `_answered`.
        or (left_out is None and _drift_elsewhere(report, drift_class))
    ):
        result.warnings.append(
            "`maintain snapshot` re-pins the whole baseline, so re-baselining the "
            "drift the project already reflects also accepts every other finding in "
            "the report: settle those first"
        )
    return _answered(engine, store, snap, result, chosen, left_out, edits, repaired)


def _answered(
    engine: DexEngine,
    store: MaintainStore,
    snap: snapshot_mod.Snapshot,
    result: ReconcileResult,
    chosen: list[drift_mod.DriftFinding],
    left_out: list[drift_mod.DriftFinding] | None,
    edits: list[PlanEdit],
    repaired: dict[str, str],
) -> ReconcileResult:
    """``result`` with the findings each plan answers and, for a selection, what
    the plans mean for the findings it left out (#2048).

    ``edits`` are the project plan's, and ``repaired`` the unselected schedule
    entries a plan re-derives, each with that plan.
    """

    answers: list[selection_mod.PlanAnswer] = []
    for plan_id in (
        result.plan_id,
        result.semantic_plan_id,
        result.orchestration_plan_id,
        result.deadline_plan_id,
    ):
        if plan_id is None:
            continue
        if plan_id == result.plan_id:
            # Read off the edits: a test edit backs a proposal that is advisory.
            ids = selection_mod.edited_paths(result.proposals, edits)
            paths = [edit.path for edit in edits]
        else:
            behind = [
                p
                for p in result.proposals
                if p.plan_id == plan_id
                or (
                    plan_id == result.deadline_plan_id
                    and p.finding_code == "deadline_at_risk"
                    and p.edited
                )
            ]
            ids = {i: set() for p in behind for i in p.finding_ids}
            paths = [path for p in behind for path in p.edited or p.paths]
        answers.append(
            selection_mod.PlanAnswer(
                plan_id=plan_id, paths=sorted(set(paths)), finding_ids=sorted(ids)
            )
        )
    result.answers = answers
    if left_out is None:
        return result

    selection = selection_mod.Selection(
        finding_ids=[f.finding_id for f in chosen], left_out=len(left_out)
    )
    result.selection = selection
    if answers and left_out:
        would_edit, also = _overlap(
            engine, store, snap, result, chosen, left_out, edits
        )
        also.update(repaired)
        for answer in answers:
            answer.finding_ids.extend(
                sorted(i for i, plan_id in also.items() if plan_id == answer.plan_id)
            )
        selection.also_answered = sorted(also)
        selection.shared_files = selection_mod.shared_files(
            answers, would_edit, set(also)
        )
        if also:
            result.warnings.append(
                f"{len(also)} finding(s) outside the selection need the same edit, so "
                "the plan answers them too: `selection.also_answered` names them"
            )
        for shared in selection.shared_files:
            result.warnings.append(
                f"{len(shared.finding_ids)} finding(s) outside the selection also "
                f"need {shared.path} edited: a plan is pinned to the file as it was, "
                f"so after {shared.plan_id} is applied, reconcile them again rather "
                "than apply a plan made before it"
            )
    if left_out and any(
        "maintain snapshot" in text
        for text in [*(p.action for p in result.proposals), *result.warnings]
    ):
        result.warnings.append(
            "a whole `maintain snapshot` also accepts the "
            f"{len(left_out)} finding(s) outside the selection; once the repair is "
            "in, `maintain snapshot --finding <id>` accepts only the ones it names"
        )
    return result


def _drift_elsewhere(report: DriftReport, drift_class: str | None) -> bool:
    """Whether an axis this run was not asked about holds findings, which nothing
    else in the result mentions."""

    return drift_class is not None and any(
        result.findings for axis, result in report.axes.items() if axis != drift_class
    )


def _applied_plans(
    engine: DexEngine, project_root: str, warnings: list[str]
) -> list[TransformPlan]:
    """The plans applied to the project at ``project_root``.

    They only name what absorbed a drift, so a store that holds no plans or cannot
    read them costs the name and never the reconcile.
    """

    if engine.repo_root is None or not isinstance(engine.store, Store):
        return []
    try:
        stored = engine.store.list_plans()
    except Exception as exc:  # a host's own store may raise anything here
        warnings.append(
            f"the stored plans could not be read ({type(exc).__name__}), so drift "
            "the project already reflects names no plan"
        )
        return []
    project = Path(project_root).resolve()
    return [
        plan
        for plan in stored
        if plan.applied_at is not None
        and plan.edit_target == "project"
        and (Path(engine.repo_root) / plan.project_dir).resolve() == project
    ]


def _overlap(
    engine: DexEngine,
    store: MaintainStore,
    snap: snapshot_mod.Snapshot,
    result: ReconcileResult,
    chosen: list[drift_mod.DriftFinding],
    left_out: list[drift_mod.DriftFinding],
    edits: list[PlanEdit],
) -> tuple[dict[str, set[str]], dict[str, str]]:
    """Per finding outside the selection, the files it would edit, and the plan
    that already answers it where one does. Plans nothing."""

    from ..adapters.project import EditableProject, PlacingProject
    from ..storage.base import CacheUnreadableError
    from . import reconcile as reconcile_mod
    from .declare import DeclarationEdits, Placed

    would_edit: dict[str, set[str]] = {}
    also: dict[str, str] = {}
    source, _ = _semantic_schema_source(engine)
    in_layer = [f for f in left_out if source is not None and source.handles_finding(f)]
    in_project = [
        f
        for f in left_out
        if f.axis != "orchestration"
        and f not in in_layer
        and not f.data.get(withheld_mod.WITHHELD_FIELDS)
    ]
    leads = [f for f in left_out if f.data.get("proposed_lead")]
    # The schedule is one derivation, so each entry is an edit of its one file.
    for finding in left_out:
        if finding.code == "orchestration_stale" or finding in leads:
            would_edit[finding.finding_id] = {str(finding.data.get("schedule"))}

    project, _ = _read_project(engine)
    if isinstance(project, EditableProject) and isinstance(project, PlacingProject):
        try:
            view = project.load()
        except (ProjectError, ValueError) as exc:
            view = None
            if in_project and source is None:
                result.warnings.append(
                    f"the project does not read ({exc}), so whether the findings "
                    "outside the selection need the same files was not checked"
                )
        if view is not None:
            try:
                cache = readable_cache(store)
            except CacheUnreadableError as exc:
                # The plan is stored by now, so the result has to reach the caller.
                cache = None
                result.warnings.append(
                    "what the selection leaves was worked out without the "
                    f"exploration cache, which does not read: {exc}"
                )
            definitions = _composed_definitions(engine, project)
            declarations = DeclarationEdits(cast(Any, view), project)
            held = selection_mod.edited_paths(result.proposals, edits)

            def model_of(finding: drift_mod.DriftFinding) -> str:
                table = (finding.identifier or "").rsplit(".", 1)[-1]
                placed = declarations.resolve(table)
                return placed.model if isinstance(placed, Placed) else table.lower()

            before, answered = selection_mod.project_overlap(
                lambda findings, at: reconcile_mod.build(
                    findings,
                    snap,
                    cache,
                    at,
                    pii_overrides=pii_override_paths(engine.config.pii_overrides),
                    placement=project,
                    definitions=definitions,
                )[:2],
                view,
                edits if result.plan_id is not None else [],
                [f for f in chosen if f.finding_id in held],
                in_project,
                model_of,
            )
            would_edit.update(before)
            also.update({i: str(result.plan_id) for i in answered})
            for finding in leads:
                would_edit[finding.finding_id].update(
                    declarations.declared_in(str(finding.identifier))
                )

    if source is not None and result.semantic_plan_id is not None:
        selected = [f for f in chosen if source.handles_finding(f)]
        try:
            before, answered = selection_mod.layer_overlap(
                lambda wanted: source.schema_reconcile(wanted)[:2],
                selected,
                in_layer,
                source.schema_reconcile(selected)[1],
            )
        except (DexError, OSError, ValueError) as exc:
            result.warnings.append(
                "whether the semantic findings outside the selection need the same "
                f"edits was not checked: {exc}"
            )
        else:
            would_edit.update(before)
            also.update(dict.fromkeys(answered, result.semantic_plan_id))
        # A reference the layer's plan removes is a finding of its own.
        references = [
            reconcile_mod._advisory(f) for f in in_project if f.axis == "semantic"
        ]
        _link_covered_advisories(
            references,
            [p for p in result.proposals if p.plan_id == result.semantic_plan_id],
            result.semantic_plan_id,
            "semantic",
        )
        also.update(
            {
                i: result.semantic_plan_id
                for p in references
                if p.plan_id is not None
                for i in p.finding_ids
            }
        )
    return would_edit, also


def _reconcile_orchestration(
    engine: DexEngine,
    snap: snapshot_mod.Snapshot,
    findings: list[drift_mod.DriftFinding],
    intent: str,
    result: ReconcileResult,
    left_out: list[drift_mod.DriftFinding] | None = None,
) -> dict[str, str]:
    """The schedule's stale entries re-derived as a plan of their own (#1736).

    The derivation is read again rather than taken from the report, since a
    plan is pinned to the file as it is now; it is free (the catalog's
    partitioning is metadata). Only the entries Dex wrote move: every hand
    edit is kept as written and proposed as advisory, as is a ``defs.yaml``
    change, which the derivation does not write.

    The schedule is derived as a whole, so a plan for one stale entry re-derives
    them all: returned are the ``left_out`` findings a plan here answers anyway,
    each with that plan (#2048).
    """

    from ..transform.commands import _make_plan
    from ..transform.plans import EditKind, EditOp, PlanEdit
    from .advisory_codes import AdvisoryCode
    from .orchestration_drift import orchestration_drift
    from .reconcile import Proposal

    proposals: list[Proposal] = []
    for finding in findings:
        code = AdvisoryCode.SCHEDULE_UNDECIDED
        if finding.code == "orchestration_stale":
            code = AdvisoryCode.SCHEDULE_NOT_DERIVED
            action = (
                f"re-derive the schedule entry for {finding.identifier} from the "
                "declarations and the catalog"
            )
        elif finding.code == "schedule_hand_edited":
            action = (
                f"the entry for {finding.identifier} was edited by hand and is kept: "
                "review it against its derivation; to hand it back to Dex, write "
                "it as its derivation gives it (the finding names the fields that "
                "differ), never remove it, which reads as a hand removal"
            )
        elif finding.code == "deadline_at_risk" and finding.data.get("proposed_lead"):
            code = AdvisoryCode.SCHEDULE_NOT_DERIVED
            action = (
                f"give model {finding.identifier}'s deadline its own lead, "
                f"{finding.data['proposed_lead']}, so its trigger moves earlier"
            )
        elif finding.code == "deadline_at_risk":
            code = AdvisoryCode.DEADLINE_UNDECIDED
            action = (
                f"model {finding.identifier}'s deadline cannot be met by moving its "
                f"trigger: revisit "
                f"{finding.data.get('declaration') or 'its freshness.deadline'}, "
                "or make its run faster"
            )
        elif finding.code == "deadline_unchecked":
            code = AdvisoryCode.MEASUREMENT_MISSING
            action = (
                f"hold model {finding.identifier}'s deadline to its runs once "
                "Dagster's run history can be read and holds five or more of them"
            )
        else:
            action = f"review {finding.identifier}, which changed since the snapshot"
        proposals.append(
            Proposal.advisory(
                code=code,
                axis=finding.axis,
                finding_code=finding.code,
                identifier=finding.identifier,
                action=action,
                finding=finding,
            )
        )
    lead_plan = _reconcile_leads(engine, proposals, intent, result)
    stale = [p for p in proposals if p.finding_code == "orchestration_stale"]
    others = [f for f in left_out or () if f.code == "orchestration_stale"]
    also: dict[str, str] = {}
    drift = (
        orchestration_drift(engine, snap)
        if stale or (others and lead_plan is not None)
        else None
    )
    comparison = drift.comparison if drift is not None else None
    if lead_plan is not None and others:
        written = _repaired_by(engine, lead_plan, comparison)
        also = {f.finding_id: lead_plan for f in others if f.identifier in written}
    if lead_plan is not None and stale:
        # The lead plan derives the whole schedule again, and a second plan on
        # the same file would conflict with it. It reads what Dex wrote from
        # the plans alone, where this comparison may also read the snapshot,
        # so a stale entry is linked to it only where it writes that entry as
        # the comparison re-derives it.
        repaired = _repaired_by(engine, lead_plan, comparison)
        for proposal in stale:
            if proposal.identifier in repaired:
                proposal.planned(lead_plan, [comparison.path])  # type: ignore[union-attr]
            else:
                result.warnings.append(
                    f"the schedule entry for {proposal.identifier} is stale, and "
                    f"the deadline-lead plan {lead_plan} edits the schedule too "
                    "without re-deriving it: apply that plan, then re-run "
                    "`maintain reconcile orchestration`"
                )
        stale = []
    if stale and (comparison is None or not comparison.stale):
        result.warnings.append(
            "the schedule's stale entries were not re-derived: the schedule now "
            "matches its derivation, or could not be compared; re-run `maintain "
            "check`"
        )
    elif stale and comparison is not None and comparison.text is None:
        result.warnings.append(
            f"{comparison.path}: the stale entries were not re-derived, since "
            f"{comparison.unwritten}"
        )
    elif stale and comparison is not None and comparison.text is not None:
        edit = PlanEdit(
            path=comparison.path,
            kind=EditKind.ORCHESTRATION_YML,
            op=EditOp.UPSERT,
            new_content=comparison.text,
        )
        try:
            planned = _make_plan(engine, intent, [], orchestration=[edit])
        except (DexError, ValueError) as exc:
            result.warnings.append(
                f"the re-derived schedule was refused, so no plan is stored: {exc}"
            )
        else:
            if planned.plan_id is not None:
                _pin_compared(engine, planned.plan_id, comparison, result)
            result.orchestration_plan_id = planned.plan_id
            result.diffs = [*result.diffs, *planned.diffs]
            result.warnings.extend(planned.warnings)
            if planned.plan_id is not None:
                # What Dex wrote, for the next plan and the next check.
                try:
                    store = engine.require_full_store("recording the derived schedule")
                    stored = store.load_plan(planned.plan_id)
                    stored.orchestration = {
                        "schedule": comparison.path,
                        "derived": comparison.derived,
                    }
                    store.save_plan(stored)
                except Exception as exc:  # the plan stands; its record does not
                    result.warnings.append(
                        f"plan {planned.plan_id} was stored, but the derivation it "
                        f"writes was not recorded on it ({type(exc).__name__}): once "
                        "applied, the next check compares the schedule against the "
                        "derivation before it and reads the re-derived entries as "
                        "hand edits; re-plan the schedule with `transform plan` to "
                        "record it"
                    )
                still = {row["name"] for row in comparison.stale}
                for proposal in stale:
                    if proposal.identifier in still:
                        proposal.planned(planned.plan_id, [comparison.path])
                also = {
                    f.finding_id: planned.plan_id
                    for f in others
                    if f.identifier in still
                }
    result.proposals = _mechanical_first([*result.proposals, *proposals])
    return also


def _pin_compared(
    engine: DexEngine, plan_id: str, comparison: Any, result: ReconcileResult
) -> None:
    """Pin the stored plan's schedule edit to the bytes the comparison read.

    The plan reads the file again when it is stored, and pins what it finds:
    a file edited between the two reads would be overwritten with a splice of
    the older bytes. Pinned to the comparison's, apply refuses it instead.
    """

    try:
        store = engine.require_full_store("pinning the re-derived schedule")
        stored = store.load_plan(plan_id)
        for at, edit in enumerate(stored.edits):
            if edit.path == comparison.path:
                if edit.old_content_hash != comparison.sha256:
                    result.warnings.append(
                        f"{comparison.path} changed while the reconcile read it: "
                        f"plan {plan_id} is pinned to the file as compared, so "
                        "applying it conflicts; re-run `maintain reconcile "
                        "orchestration`"
                    )
                    stored.edits[at] = edit.model_copy(
                        update={"old_content_hash": comparison.sha256}
                    )
                    store.save_plan(stored)
                return
    except Exception as exc:  # the plan stands; say it was not pinned
        result.warnings.append(
            f"plan {plan_id} could not be pinned to the schedule as compared "
            f"({type(exc).__name__}); review its diff before applying it"
        )


def _repaired_by(engine: DexEngine, plan_id: str, comparison: Any) -> set[str]:
    """The stale entries plan ``plan_id`` writes as ``comparison`` re-derives
    them: their text alike in both files, or absent from both."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule
    from ..transform.orchestration_schedule_plan import entry_hash

    if comparison is None or comparison.text is None:
        return set()
    try:
        stored = engine.require_full_store("reading the deadline-lead plan")
        plan = stored.load_plan(plan_id)
        written = next(
            (e.new_content for e in plan.edits if e.path == comparison.path), None
        )
        if written is None:
            return set()
        planned = {(e.kind, e.name): e.text for e in load_schedule(written).entries}
        wanted = {
            (e.kind, e.name): e.text for e in load_schedule(comparison.text).entries
        }
    except (DexError, ScheduleFileError, OSError, ValueError):
        return set()
    repaired: set[str] = set()
    for row in comparison.stale:
        identity = (row["kind"], row["name"])
        mine, theirs = planned.get(identity), wanted.get(identity)
        if (mine is None and theirs is None) or (
            mine is not None
            and theirs is not None
            and entry_hash(mine) == entry_hash(theirs)
        ):
            repaired.add(row["name"])
    return repaired


def _deadline_cron_of(declared: Any) -> tuple[str, str] | None:
    """A column declaration's deadline as the derivation writes it: its
    ``deadline_cron`` and zone, or ``None`` where it declares none that reads."""

    from .. import orchestration_derivation as od
    from ..semantic_declarations import Freshness

    raw = (declared or {}).get("freshness") if isinstance(declared, Mapping) else None
    try:
        freshness = Freshness.model_validate(raw)
    except Exception:  # an unreadable declaration matches no measured deadline
        return None
    if freshness.deadline is None or freshness.timezone is None:
        return None
    hour, minute = (int(p) for p in freshness.deadline.split(":"))
    days = None if not freshness.days else {od._CRON_DAY[day] for day in freshness.days}
    return f"{minute} {hour} * * {od._days_field(days)}", freshness.timezone


def _lead_columns(
    columns: list[str], stated: Mapping[str, Any], deadline_cron: Any, tz: Any
) -> list[str]:
    """Of the columns declaring a deadline, the ones whose deadline is the one
    the schedule entry measured: the same time of day, zone and days. A single
    column is held to it too: a deadline declared again since the check names
    another, and a lead for the old one would be planned on the new one."""

    return [
        column
        for column in columns
        if _deadline_cron_of(stated.get(column)) == (str(deadline_cron), str(tz))
    ]


def _reconcile_leads(
    engine: DexEngine,
    proposals: list[Any],
    intent: str,
    result: ReconcileResult,
) -> str | None:
    """Each proposed lead (#1734) as the deadline's own ``lead``, declared on
    the model's column through ``transform plan``, which derives the schedule
    again in the same plan. Never applied; returns the plan's id."""

    from ..semantic_declarations import ColumnDeclaration
    from ..transform import commands as transform_commands
    from ..transform.drafting import read_declared
    from .advisory_codes import AdvisoryCode
    from .orchestration_drift import deadline_columns

    wanted = [
        p
        for p in proposals
        if p.finding_code == "deadline_at_risk"
        and p.finding is not None
        and p.finding.data.get("proposed_lead")
    ]
    if not wanted:
        return None
    from ..dbt_project import load as load_project
    from ..transform.declarations import post_change_files

    try:
        files = post_change_files(load_project(engine.project_dir()), [])
    except Exception as exc:  # a project that does not read: nothing to declare on
        result.warnings.append(
            f"the proposed deadline leads were not planned: the project does not "
            f"read ({type(exc).__name__})"
        )
        return None
    declarations: list[dict[str, Any]] = []
    planned: list[Any] = []
    for proposal in wanted:
        data = proposal.finding.data
        model = proposal.identifier
        stated = read_declared(files, model).get("columns") or {}
        declaring = deadline_columns(engine, model)
        columns = _lead_columns(
            declaring, stated, data.get("deadline_cron"), data.get("tz")
        )
        if len(columns) != 1:
            changed = len(declaring) == 1 and not columns
            result.warnings.append(
                f"model {model}: "
                + (
                    "its deadline was declared again since the runs were measured "
                    "against the schedule entry, so no lead is proposed for it; "
                    "re-run `maintain check`"
                    if changed
                    else "no one column declares the deadline its schedule entry "
                    "holds, so no lead is proposed for it"
                )
            )
            continue
        column = columns[0]
        declared = dict(stated.get(column) or {})
        declared = {
            k: v for k, v in declared.items() if k in ColumnDeclaration.model_fields
        }
        declared["freshness"] = {
            **dict(declared.get("freshness") or {}),
            "lead": data["proposed_lead"],
        }
        declarations.append({"model": model, "columns": {column: declared}})
        planned.append(proposal)
    if not declarations:
        return None
    try:
        plan = transform_commands.plan(
            engine, f"{intent}: deadline leads", declarations=declarations
        )
    except (DexError, ValueError) as exc:
        result.warnings.append(
            f"the proposed deadline leads were refused, so no plan is stored: {exc}"
        )
        return None
    result.warnings.extend(plan.warnings)
    if plan.plan_id is None:
        return None
    paths = sorted({str(d["path"]) for d in plan.diffs})
    # Plans are applied one at a time, each pinned to the files as they were:
    # two editing one file conflict, so the lead plan is offered only where
    # the project's own reconcile plan leaves its files alone.
    taken = sorted(
        {str(d["path"]) for d in result.diffs if result.plan_id is not None}
        & set(paths)
    )
    if taken:
        result.warnings.append(
            f"the deadline-lead plan {plan.plan_id} edits "
            + ", ".join(taken)
            + f", which plan {result.plan_id} edits too, so it is not offered: "
            f"apply {result.plan_id}, then re-run `maintain reconcile "
            "orchestration` to plan the leads again"
        )
        return None
    result.deadline_plan_id = plan.plan_id
    result.diffs = [*result.diffs, *plan.diffs]
    # A lead moves the trigger only where the plan re-derives the entry: one
    # edited by hand stands, and the declaration alone moves nothing.
    entries = {
        str(row.get("model")): row
        for row in ((plan.orchestration or {}).get("entries") or [])
        if row.get("model") is not None
    }
    for proposal in planned:
        # The plan declares the lead whether or not the trigger moves with it.
        proposal.edited = {path: list(proposal.finding_ids) for path in paths}
        row = entries.get(proposal.identifier) or {}
        moved = row.get("status") in ("changed", "added") and row.get(
            "cron"
        ) != proposal.finding.data.get("cron")
        if not moved:
            why = (
                "its schedule entry was edited by hand and stands"
                if row.get("status") == "hand_edit_stands"
                else "the plan does not move its trigger"
            )
            proposal.action += (
                f"; plan {plan.plan_id} declares the lead, but {why}: write the "
                "entry's cron by hand, or hand the entry back to Dex"
            )
            proposal.recode(AdvisoryCode.SCHEDULE_UNDECIDED)
            continue
        proposal.planned(plan.plan_id, paths)
    return plan.plan_id


def _reconcile_semantic(
    engine: DexEngine,
    source,
    findings: list[drift_mod.DriftFinding],
    intent: str,
    result: ReconcileResult,
) -> None:
    """The vendor's own proposals, its edits planned through its authoring route.

    A plan of its own beside the project's, because the two land in different
    trees and validate by different rules: a native semantic plan is validated
    by the vendor's own model before it is stored, exactly as one authored with
    `semantic <vendor> update` would be. A set the vendor refuses stores
    nothing, and every proposal behind it becomes the advisory it then is.
    """

    from ..transform import native_semantic
    from .advisory_codes import AdvisoryCode

    try:
        proposals, edits, warnings = source.schema_reconcile(findings)
    except (DexError, OSError, ValueError) as exc:
        result.warnings.append(
            f"the semantic layer's own schema findings were not reconciled: {exc}"
        )
        return
    result.warnings.extend(warnings)
    if edits:
        vendor = native_semantic.configured_vendor(engine)
        try:
            planned = native_semantic.semantic_native(
                engine, vendor, intent, edits, mode="update"
            )
        except (DexError, ValueError) as exc:
            result.warnings.append(
                f"the {vendor} edits reconcile proposed were refused by the "
                f"layer's own validation, so no semantic plan is stored: {exc}"
            )
            for proposal in proposals:
                if proposal.kind == "mechanical":
                    proposal.demote(AdvisoryCode.SEMANTIC_PLAN_REFUSED)
        else:
            result.diffs = [*result.diffs, *planned.diffs]
            # The plan re-reads the layer, so its notes repeat what the report
            # already carried; each is said once.
            result.warnings.extend(
                w
                for w in dict.fromkeys([*planned.warnings, *planned.notes])
                if w not in result.warnings
            )
            result.semantic_plan_id = planned.plan_id
            for proposal in proposals:
                if proposal.kind == "mechanical":
                    proposal.plan_id = planned.plan_id
            _link_covered_advisories(
                result.proposals, proposals, planned.plan_id, vendor
            )
    result.proposals = _mechanical_first([*result.proposals, *proposals])


def _link_covered_advisories(
    advisory_proposals: list[Proposal],
    semantic_proposals: list[Proposal],
    plan_id: str,
    vendor: str,
) -> None:
    """Link semantic-axis advisories covered by a validated native semantic plan.

    When the layer's authoring route accepts and validates edits that remove a
    broken element or relationship, any advisory proposal describing that same
    dependency is linked to the plan rather than left reading as an independent
    manual action. Uncovered advisories, including those held back by guards or
    refused plans, keep their original advice.
    """

    from .advisory_codes import AdvisoryCode

    mechanical_proposals = [p for p in semantic_proposals if p.kind == "mechanical"]
    if not mechanical_proposals:
        return

    removed_members: set[tuple[str, str]] = set()
    removed_relationships: set[tuple[str, str]] = set()
    file_for_member: dict[tuple[str, str], str] = {}
    file_for_rel: dict[tuple[str, str], str] = {}

    for p in mechanical_proposals:
        f = getattr(p, "finding", None)
        model_file = (
            p.paths[0]
            if p.paths
            else (
                f.data.get("model_file")
                if f is not None and isinstance(f.data, dict)
                else None
            )
        )
        model_name = (
            (f.data.get("semantic_model") or "").lower()
            if f is not None and isinstance(f.data, dict)
            else ""
        )
        removal = (
            f.data.get("removal")
            if f is not None and isinstance(f.data, dict)
            else None
        )
        if not isinstance(removal, dict):
            continue

        for m in removal.get("members") or []:
            if isinstance(m, dict):
                tbl = (m.get("table") or model_name).lower()
                mem_name = (m.get("name") or "").lower()
                if mem_name:
                    if tbl:
                        removed_members.add((tbl, mem_name))
                        if model_file:
                            file_for_member[(tbl, mem_name)] = model_file
                    if model_name:
                        removed_members.add((model_name, mem_name))
                        if model_file:
                            file_for_member[(model_name, mem_name)] = model_file
                    if model_name and tbl and model_name != tbl:
                        qualified = f"{model_name}.{tbl}"
                        removed_members.add((qualified, mem_name))
                        if model_file:
                            file_for_member[(qualified, mem_name)] = model_file
                    if not tbl and not model_name:
                        removed_members.add(("", mem_name))
                        if model_file:
                            file_for_member[("", mem_name)] = model_file

        for rel in removal.get("relationships") or []:
            if isinstance(rel, str):
                rel_lower = rel.lower()
                if model_name:
                    removed_relationships.add((model_name, rel_lower))
                    if model_file:
                        file_for_rel[(model_name, rel_lower)] = model_file
                else:
                    removed_relationships.add(("", rel_lower))
                    if model_file:
                        file_for_rel[("", rel_lower)] = model_file

        for field in removal.get("fields") or []:
            if isinstance(field, str):
                f_lower = field.lower()
                if model_name:
                    removed_members.add((model_name, f_lower))
                    if model_file:
                        file_for_member[(model_name, f_lower)] = model_file
                else:
                    removed_members.add(("", f_lower))
                    if model_file:
                        file_for_member[("", f_lower)] = model_file

        for meas in removal.get("measures") or []:
            if isinstance(meas, str):
                m_lower = meas.lower()
                if model_name:
                    removed_members.add((model_name, m_lower))
                    if model_file:
                        file_for_member[(model_name, m_lower)] = model_file
                else:
                    removed_members.add(("", m_lower))
                    if model_file:
                        file_for_member[("", m_lower)] = model_file

        for dim in removal.get("dimensions") or []:
            if isinstance(dim, str):
                d_lower = dim.lower()
                if model_name:
                    removed_members.add((model_name, d_lower))
                    if model_file:
                        file_for_member[(model_name, d_lower)] = model_file
                else:
                    removed_members.add(("", d_lower))
                    if model_file:
                        file_for_member[("", d_lower)] = model_file

        for join in removal.get("joins") or []:
            if isinstance(join, str):
                j_lower = join.lower()
                if model_name:
                    removed_relationships.add((model_name, j_lower))
                    if model_file:
                        file_for_rel[(model_name, j_lower)] = model_file
                else:
                    removed_relationships.add(("", j_lower))
                    if model_file:
                        file_for_rel[("", j_lower)] = model_file

    for proposal in advisory_proposals:
        if proposal.kind != "advisory" or proposal.axis != "semantic":
            continue
        f = getattr(proposal, "finding", None)
        if f is None or not isinstance(f.data, dict):
            continue

        matched_file: str | None = None
        if f.code == "dangling_reference":
            if f.data.get("role") == "key":
                continue
            sm = (f.data.get("semantic_model") or "").lower()
            name = (f.data.get("name") or "").lower()
            metric = (f.data.get("metric") or "").lower()
            sm_cands = [sm, sm.rsplit(".", 1)[-1]] if sm else [""]
            candidates = [name, name.rsplit(".", 1)[-1]] if name else []
            for s in sm_cands:
                for cand in candidates:
                    if (s, cand) in removed_members:
                        matched_file = file_for_member.get((s, cand))
                        break
                if matched_file is not None:
                    break
            if matched_file is None and metric:
                metric_cands = [metric, metric.rsplit(".", 1)[-1]]
                for s in sm_cands:
                    for cand in metric_cands:
                        if (s, cand) in removed_members:
                            matched_file = file_for_member.get((s, cand))
                            break
                    if matched_file is not None:
                        break
        elif f.code == "broken_relationship":
            sm = (f.data.get("semantic_model") or "").lower()
            rel = (f.data.get("relationship") or "").lower()
            sm_cands = [sm, sm.rsplit(".", 1)[-1]] if sm else [""]
            rel_cands = [rel, rel.rsplit(".", 1)[-1]] if rel else []
            for s in sm_cands:
                for cand in rel_cands:
                    if (s, cand) in removed_relationships:
                        matched_file = file_for_rel.get((s, cand))
                        break
                if matched_file is not None:
                    break

        if matched_file is not None:
            proposal.plan_id = plan_id
            proposal.recode(AdvisoryCode.COVERED_BY_PLAN)
            if matched_file not in proposal.paths:
                proposal.paths.append(matched_file)
            proposal.action = (
                f"covered by the {vendor} semantic plan ({plan_id}); "
                f"apply with `transform apply {plan_id}`"
            )


def _mechanical_first(proposals):
    """Mechanical first, so what has a diff behind it reads before what does not."""

    return sorted(proposals, key=lambda p: p.kind != "mechanical")


def cmd_reconcile(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    drift_class = getattr(args, "drift_class", None)
    try:
        result = reconcile(
            engine,
            drift_class,
            findings=getattr(args, "findings", None),
            relations=getattr(args, "relations", None),
            renames=getattr(args, "renames", None),
        )
    except (NoBaselineError, BaselineUnreadableError, ProjectError) as exc:
        return env.error_for(exc)
    if not result.proposals:
        if result.selection is not None:
            hint = "the selected findings call for no edit and no decision of their own"
            return to_envelope(result, hints={"hint": hint})
        scope = f" for the '{drift_class}' axis" if drift_class else ""
        return to_envelope(result, hints={"hint": f"no drift{scope} to reconcile"})
    plan_ids = [
        p
        for p in (
            result.plan_id,
            result.semantic_plan_id,
            result.orchestration_plan_id,
            result.deadline_plan_id,
        )
        if p
    ]
    if plan_ids:
        applies = " and ".join(f"`transform apply {p}`" for p in plan_ids)
        hint = (
            f"review the diffs, then apply with {applies} "
            "(human edits since detection surface as a conflict, never a silent "
            "overwrite)"
        )
    else:
        hint = (
            "every proposal is advisory (a decision for you); nothing to apply, "
            "act on the actions above"
        )
    return to_envelope(result, hints={"hint": hint})


def _detect_free_axis(
    engine: DexEngine,
    axis: str,
    detector,
    objects: list[str] | None,
    noter=None,
    *,
    include_elementary: bool = False,
    result_mode: ResultMode | None = None,
) -> DriftResult:
    """One metadata-only detector: free on every connector, so no handshake.
    The cost stamp still reflects the connector's paradigm for the caller.

    ``noter`` reports what the detector could not examine, over the same inputs.
    An axis that silently declines to check an object is indistinguishable from
    one that checked and found nothing, and the two mean opposite things.
    """

    mode = engine.resolve_result_mode(result_mode)
    values_free = mode is ResultMode.VALUES_FREE
    store = _maintain_store(engine)
    snap, baseline_values, warnings = _baseline_in(store, values_free)

    adapter = engine._adapter(f"maintain {axis}")
    current, _ = _live_datasets(adapter, values_free)
    cost = command_args.preflight_cost(adapter)
    connector = adapter.name

    scope_names = list(objects or [])
    scope = _resolve_scope(scope_names, current, snap)
    left = package_mod.leave_out(
        engine,
        [d.identifier for d in current],
        snap,
        scope=scope,
        include=include_elementary,
    )
    current = left.datasets(current)
    checked = left.snapshot(snap)
    findings = left.findings(detector(current, checked, scope))
    if values_free:
        findings = withheld_mod.withhold_findings(findings)
    drift_mod.annotate_impacts(findings, checked)
    ranked = drift_mod.rank_findings(findings)

    by_axis = _record_axes(
        store, snap, connector, {axis: (ranked, scope_names)}, left=left
    )
    result = _drift_result(
        engine,
        by_axis,
        checked,
        store,
        warnings=warnings
        + _baseline_warnings(store, checked, engine.config.profile_freshness_hours)
        + (noter(current, checked, scope) if noter is not None else []),
    )
    result.cost = cost
    result.baseline_values = baseline_values
    result.result_mode = mode
    return _left_out(result, left, f"maintain {axis}")


def adapter_identifiers(adapter) -> list[str]:
    """Every identifier the connection lists, for the Elementary recogniser."""

    return [meta.identifier for meta in adapter.list_objects()]


def _left_out(
    result: DriftResult, left: package_mod.LeftOut, command: str
) -> DriftResult:
    """``result`` carrying what the warehouse axes left out (#1613): always the
    ``excluded`` block, and the note where something was."""

    result.excluded = left.excluded()
    if left:
        result.notes.append(left.note(command))
    return result


def _left_out_of_ask(
    request: ConfirmationRequest, left: package_mod.LeftOut, command: str
) -> None:
    """The cost ask's copy of :func:`_left_out`: the ``excluded`` block in the
    shape the result reports it, and the note where something was left out."""

    request.data["excluded"] = left.excluded().model_dump(mode="json")
    if left:
        request.data["notes"] = [*request.data.get("notes", []), left.note(command)]


def _drift_envelope(result: DriftResult) -> env.Envelope:
    """The one CLI-shaped extra a drift result earns: what to run next, and only
    when there is something to run it for."""

    hints = (
        {
            "hint": "run `maintain reconcile [<class>]` for proposed fixes as "
            "reviewable diffs"
        }
        if result.findings
        else None
    )
    return to_envelope(result, hints=hints)


# --- shared plumbing -----------------------------------------------------------


def _resolve_scope(
    scope_names: list[str],
    current: list,
    snap: snapshot_mod.Snapshot,
) -> set[str] | None:
    if not scope_names:
        return None
    identifiers = {d.identifier for d in current} | {
        d.identifier for d in snap.warehouse.datasets
    }
    return drift_mod.resolve_scope(scope_names, identifiers)


#: The axes that read the warehouse's relations, and so leave the Elementary
#: package's out (#1613); the semantic axis reads the project's definitions.
_WAREHOUSE_AXES = frozenset({"schema", "volume", "grain"})


def _record_axes(
    store: MaintainStore,
    snap: snapshot_mod.Snapshot,
    connector: str | None,
    results: dict[str, tuple[list[drift_mod.DriftFinding], list[str]]],
    *,
    left: package_mod.LeftOut = package_mod.NOTHING,
    shapes: Collection[shape_mod.PayloadShape] = (),
) -> dict[str, drift_mod.AxisResult]:
    """Merge this run's axes into the stored drift report. Axes merge across runs so
    a focused detector refreshes only itself, but never across baselines:
    findings measured against an older snapshot are dropped wholesale.

    ``left`` is what this run left out of the warehouse axes (#1613). A warehouse
    axis it did not run keeps its findings, less those on a left-out relation, so
    an axis an earlier ``--include-elementary`` run recorded does not hand
    ``reconcile`` the package's findings after a run that left them out."""

    report = _stored_drift(store)
    if report is None or report.snapshot_created_at != snap.created_at:
        report = drift_mod.DriftReport()
    report.connector = connector
    report.snapshot_created_at = snap.created_at
    run_at = datetime.now(UTC).isoformat()
    current: dict[str, drift_mod.AxisResult] = {}
    held_shapes = report.axes.get(shape_mod.AXIS)
    earlier = held_shapes.findings if held_shapes is not None else []
    for axis, (findings, scope_names) in results.items():
        current[axis] = drift_mod.AxisResult(
            run_at=run_at, scope=scope_names or None, findings=findings
        )
        report.axes[axis] = current[axis]
    if left:
        for axis in _WAREHOUSE_AXES - set(results):
            kept = report.axes.get(axis)
            if kept is not None:
                kept.findings = left.findings(kept.findings)
    if shapes:
        fresh = {shape.key: shape for shape in shapes}
        # A column this run did not compare keeps its open findings with the reading
        # they were made on, so each can still be accepted.
        report.axes[shape_mod.AXIS] = current[shape_mod.AXIS].model_copy(
            update={
                "findings": [
                    *current[shape_mod.AXIS].findings,
                    *(f for f in earlier if (f.identifier, f.column) not in fresh),
                ]
            }
        )
        kept_shapes = [s for s in report.shapes if s.key not in fresh]
        report.shapes = sorted([*kept_shapes, *fresh.values()], key=lambda s: s.key)
    store.save_drift(report)
    return current


def _grain_looked(
    plan: drift_mod.GrainPlan, scope_names: list[str]
) -> set[tuple[str, str]]:
    """What an unscoped grain run judged in full, as the ``(code, identifier)``
    pairs an acknowledgement can name (#646)."""

    if scope_names:
        return set()
    looked = {
        (DriftCode.MOSTLY_NULL_COLUMN.value, dataset.identifier.lower())
        for dataset, _columns, _rows in plan.null_checks or []
    }
    measured: dict[str, bool] = {}
    for check in plan.declared_join_checks or []:
        source = check.relationship.from_dataset.lower()
        fraction = (check.measured_by or check.relationship).orphan_fraction
        measured[source] = measured.get(source, True) and fraction is not None
    looked.update(
        (DriftCode.DECLARED_JOIN_ORPHANS.value, source)
        for source, complete in measured.items()
        if complete
    )
    return looked


def _verify_looked(
    join_coverage: list[dict] | None, rows_status: Mapping[str, Any]
) -> set[tuple[str, str]]:
    """The same for an unscoped ``maintain verify``: the models with every join
    judged, and those whose rows were compared."""

    looked = {
        (code.value, model.lower())
        for model, (status, _reason) in rows_status.items()
        if status == "measured"
        for code in (DriftCode.ROW_LOSS, DriftCode.ROW_FANOUT)
    }
    judged: dict[str, bool] = {}
    for record in join_coverage or []:
        model = str(record["model"]).lower()
        judged[model] = judged.get(model, True) and record["status"] != "unchecked"
    looked.update(
        (code.value, model)
        for model, complete in judged.items()
        if complete
        for code in (DriftCode.JOIN_ZERO_OVERLAP, DriftCode.JOIN_ORPHANS)
    )
    return looked


def _drift_result(
    engine: DexEngine,
    by_axis: dict[str, drift_mod.AxisResult],
    snap: snapshot_mod.Snapshot,
    store: MaintainStore,
    *,
    warnings: list[str],
    transform: TransformLayer | None = None,
    looked: Collection[tuple[str, str]] = (),
) -> DriftResult:
    """The report, with acknowledged findings taken out of it (#646).

    ``.dex/drift.json`` keeps them: it holds what was detected, and which of it
    is acknowledged is read from the config each time."""

    settings = engine.config.maintain
    applied = ack_mod.apply(
        drift_mod.rank_findings(
            [finding for result in by_axis.values() for finding in result.findings]
        ),
        settings,
    )
    reported = {
        axis: result.model_copy(
            update={
                "findings": [
                    f for f in result.findings if f.finding_id not in applied.ids
                ]
            }
        )
        for axis, result in by_axis.items()
    }
    configuration = provenance_mod.compare_configuration(
        snap.configuration, provenance_mod.configuration_stamp(engine)
    )
    return DriftResult(
        findings=applied.findings,
        by_axis=reported,
        acknowledged=applied.acknowledged,
        acknowledgements_not_applied=applied.not_applied,
        notes=ack_mod.unmatched_notes(applied, settings, looked=looked),
        snapshot_created_at=snap.created_at,
        warehouse_from=snap.warehouse_from,
        drift_path=store.locator(Document.DRIFT),
        revision=provenance_mod.compare_revision(
            snap.revision, provenance_mod.read_revision(engine, transform)
        ),
        configuration=configuration,
        warnings=applied.warnings()
        + warnings
        + provenance_mod.configuration_warnings(configuration),
    )


def _grain_baseline_warnings(snap: snapshot_mod.Snapshot) -> list[str]:
    if snap.warehouse_from != "metadata" or any(
        d.candidate_keys or d.grain for d in snap.warehouse.datasets
    ):
        # A relation advanced from a profile has keys on a baseline pinned without.
        return []
    return [
        "the baseline is metadata-only, so the grain and cardinality axes have "
        "nothing to diff against; run `explore map` and re-run `maintain "
        "snapshot` to give them a baseline"
    ]


def _column_detail_warnings(snap: snapshot_mod.Snapshot) -> list[str]:
    """What the schema axis could not compare, and how to make it able to.

    The axis reports nothing for an object the baseline holds no columns for,
    which is right (unknown is not empty) and would otherwise be indistinguishable
    from a clean bill. Naming the count is what keeps the silence honest.
    """

    thin = snap.warehouse.without_column_detail()
    if not thin:
        return []
    return [
        f"{len(thin)} of {len(snap.warehouse.datasets)} baseline object(s) were "
        "pinned without column detail, so the schema axis compared no columns "
        f"for them and the grain axis has no keys to probe: {name_list(thin)}. "
        "Run `explore map --full` and re-run `maintain snapshot` to cover them"
    ]


def _cache_age_warnings(
    snap: snapshot_mod.Snapshot, freshness_hours: float, now: datetime
) -> list[str]:
    """Whether the baseline's warehouse side still describes the warehouse.

    Deliberately not a write-time comparison. Comparing the cache's timestamp to
    the baseline's goes quiet the moment a re-pin makes the baseline the newer
    file, which is the wrong moment to go quiet: the contents are still that
    same old cache, and the caller has just been told their accept succeeded.
    This reads the age of the contents instead (``cache_updated_at``, recorded
    at pin time), so re-pinning cannot silence it.

    ``profile_freshness_hours`` is the threshold rather than a new setting of its
    own: it already defines how old a cached profile may be before `explore`
    re-scans it, and a baseline pinned from profiles `explore` would refuse to
    reuse is the same judgement applied one layer up.
    """

    if snap.warehouse_from != "cache" or not snap.cache_updated_at:
        return []
    try:
        captured = datetime.fromisoformat(snap.cache_updated_at)
    except ValueError:
        return []
    if captured.tzinfo is None:
        captured = captured.replace(tzinfo=UTC)
    age_hours = (now - captured).total_seconds() / 3600
    if age_hours <= freshness_hours:
        return []
    return [
        "this baseline's warehouse side"
        + (
            f", but for {len(snap.advanced)} relation(s) advanced on their own,"
            if snap.advanced
            else ""
        )
        + " was pinned from an exploration cache "
        f"captured {age_hours:.0f}h ago ({snap.cache_updated_at}), beyond the "
        f"{freshness_hours:g}h freshness window; anything created or changed in "
        "the warehouse since then is not in it and will report as drift. Run "
        "`explore map` first, then `maintain snapshot`, to pin current state"
    ]


def _authored_notes(notes: list[str], values_free: bool) -> list[str]:
    """``notes`` a project or semantic reader wrote, or in values-free mode the
    count of them: a note can quote the file it is about, and leaving it out in
    silence would read as everything having been checked."""

    if not values_free or not notes:
        return notes
    return [
        f"{len(notes)} note(s) from the project's own readers, which can say what "
        f"was not checked: {_DETAIL_WITHHELD}"
    ]


def _layer_notes(*layers: object, values_free: bool = False) -> list[str]:
    """What the project format said it could not supply, from every layer read.

    Both sides are collected, baseline and freshly read, because the two payload
    sites read different ones: ``dangling_source`` compares against the
    baseline's declared sources, while ``definition_changed`` reads the current
    project. Surfacing one side would leave the other axis's limits unexplained.
    In practice both come from the same format and say the same thing, so the
    common case deduplicates to one line.

    Anything carrying ``notes`` is accepted, not only the two snapshot layers.
    ``ProjectDefinitions`` carries them on the declarations channel, which is
    where a format explains an ambiguous or unreadable project, and reconcile
    reads that one because a declaration it could not see is the difference
    between declining an edit and proposing a wrong one.
    """

    seen: list[str] = []
    for layer in layers:
        for note in getattr(layer, "notes", None) or []:
            if note not in seen:
                seen.append(note)
    return _authored_notes(seen, values_free)


def _adapter_notes(adapter, identifiers: list[str]) -> list[str]:
    """Surface the adapter's per-table notes (e.g. a skipped distinct-count
    escalation on a tight budget) so a silent skip never reads as a clean bill."""

    return _flatten_adapter_notes(_adapter_notes_by_identifier(adapter, identifiers))


def _adapter_notes_by_identifier(
    adapter, identifiers: list[str]
) -> dict[str, list[str]]:
    """Collect adapter notes by table so command payloads can attach qualifying
    facts to the findings they qualify, not only to envelope warnings."""

    hook = getattr(adapter, "table_notes", None)
    if hook is None:
        return {}
    notes: dict[str, list[str]] = {}
    for identifier in identifiers:
        table_notes = list(hook(identifier) or [])
        if table_notes:
            notes[identifier] = table_notes
    return notes


def _flatten_adapter_notes(notes: dict[str, list[str]]) -> list[str]:
    return [
        f"{identifier}: {note}"
        for identifier, table_notes in notes.items()
        for note in table_notes
    ]


def _qualify_uniqueness_findings(
    findings: list[drift_mod.DriftFinding], notes_by_identifier: dict[str, list[str]]
) -> None:
    for finding in findings:
        if (
            finding.code != "key_lost_uniqueness"
            or finding.identifier not in notes_by_identifier
        ):
            continue
        merge_notes = [
            note
            for note in notes_by_identifier[finding.identifier]
            if _final_note(note)
        ]
        if not merge_notes:
            continue
        finding.severity = "medium"
        finding.data["table_notes"] = merge_notes
        finding.detail = (
            f"{finding.detail}; this count is over stored parts before "
            "ClickHouse FINAL, so the adapter note qualifies whether this is "
            "merge timing or modeled-grain drift"
        )


def _final_note(note: str) -> bool:
    return "FINAL" in note and "MergeTree" in note


def _version_stems(project_dir: Path, wanted: set[str]) -> set[str]:
    """The labels of the versions whose file stems ``wanted`` names."""

    from ..dbt_project import DbtProjectError
    from ..dbt_project import load as load_project
    from ..model_versions import label_for_stem, version_map

    try:
        view = load_project(project_dir)
    except DbtProjectError:
        return set()
    vmap = version_map(
        {path: source.content for path, source in view.files.items()},
        view.model_paths,
    )
    return {
        label.lower()
        for name in wanted
        if (label := label_for_stem(name, vmap)) is not None
    }


def _declaration_drift(
    current_transform: TransformLayer | None,
    current_semantic: SemanticLayer | None,
    snap: snapshot_mod.Snapshot,
    scope_names: list[str],
) -> tuple[list[drift_mod.DriftFinding], dict[str, object], list[str]]:
    """The declaration focus of the semantic axis (#497): its findings, whether
    it ran, and the warning that says so when it did not.

    Free on every connector: both sides are read from the repository and the
    snapshot. The status rides the envelope as ``data.declaration_drift``
    whether or not it ran, because an empty ``findings`` from a baseline that
    never recorded declarations is not a clean bill, and a caller must be able
    to tell the two apart without parsing a warning. The warning is left out
    where there is no transformation project on either side, since there is
    nothing there that could have been declared.

    A native semantic layer's declarations (#995) are judged beside the
    project's. With no transformation project on either side, the status is the
    layer's own, with its ``vendor``. With both, the status is the project's,
    the layer's rides under ``semantic_layer``, and ``checked`` is true only when
    both were compared, so neither half reads clean on the other's account.
    """

    findings = _semantic_scope(
        drift_mod.declaration_drift(current_transform, snap, current_semantic),
        scope_names,
    )
    status, warnings = _transform_declaration_status(current_transform, snap)
    native = _native_declaration_status(current_semantic, snap)
    if native is None:
        return findings, status, warnings
    if snap.transform_layer is None and current_transform is None:
        status, warnings = native, []
    else:
        status["semantic_layer"] = native
        if not native["checked"] and status["checked"]:
            status["checked"] = False
            status["reason"] = native["reason"]
    if not native["checked"]:
        warnings.append(
            "declaration drift was not checked for the semantic layer: "
            f"{native['reason']}"
            if "semantic_layer" in status
            else f"declaration drift was not checked: {native['reason']}"
        )
    return findings, status, warnings


def _transform_declaration_status(
    current_transform: TransformLayer | None, snap: snapshot_mod.Snapshot
) -> tuple[dict[str, object], list[str]]:
    """Whether the transformation project's declarations were compared."""

    checked, reason = drift_mod.declaration_drift_status(current_transform, snap)
    baseline = snap.transform_layer
    status: dict[str, object] = {"checked": checked}
    if checked:
        if baseline is None or current_transform is None:
            return status, []
        status["baseline_declared_models"] = len(baseline.declarations or {})
        status["declared_models"] = len(current_transform.declarations or {})
        notes: list[str] = []
        if current_transform.source_declarations and not (
            drift_mod.source_declarations_comparable(current_transform, snap)
        ):
            status["unchecked_sources"] = sorted(current_transform.source_declarations)
            notes.append(
                "declaration drift was not checked for the declared raw log(s) "
                + ", ".join(sorted(current_transform.source_declarations))
                + ": the baseline was pinned before they were read; re-run `maintain "
                "snapshot --project-only` to baseline them"
            )
        rekeyed = drift_mod.rekeyed_versioned_declarations(current_transform, snap)
        if not rekeyed:
            return status, notes
        status["unchecked_models"] = rekeyed
        status["unchecked_reason"] = "baseline_predates_versions"
        return status, [
            *notes,
            "declaration drift was not checked for "
            + ", ".join(rekeyed)
            + ": the baseline keyed each versioned model's declaration by its "
            "bare name, and declarations are now read per version "
            "(`<model>.v<N>`); re-run `maintain snapshot --project-only` to "
            "baseline them per version",
        ]
    status["reason"] = reason
    if baseline is None and current_transform is None:
        return status, []
    return status, [f"declaration drift was not checked: {reason}"]


def _native_declaration_status(
    current_semantic: SemanticLayer | None, snap: snapshot_mod.Snapshot
) -> dict[str, object] | None:
    """Whether a native semantic layer's declarations were compared, or
    ``None`` where no native layer holds any on either side."""

    native = drift_mod.native_declaration_drift_status(current_semantic, snap)
    if native is None:
        return None
    checked, reason = native
    baseline = snap.semantic_layer
    vendor = (current_semantic.vendor if current_semantic is not None else None) or (
        baseline.vendor if baseline is not None else None
    )
    status: dict[str, object] = {"checked": checked}
    if vendor:
        status["vendor"] = vendor
    if not checked:
        status["reason"] = reason
        return status
    status["baseline_declared_models"] = len(
        (baseline.declarations if baseline is not None else None) or {}
    )
    status["declared_models"] = len(
        (current_semantic.declarations if current_semantic is not None else None) or {}
    )
    return status


def _semantic_names(scope_names: list[str]) -> set[str]:
    """Split/lower repeatable, comma-joinable scope arguments into name tokens.

    Shared by ``_semantic_scope`` (filters reported findings) and
    ``cardinality_plan``'s ``scope`` (filters *before* the paid scan runs), so
    a name that narrows the report also narrows the bill.
    """

    return {
        part.strip().lower()
        for raw in scope_names
        for part in raw.split(",")
        if part.strip()
    }


def _semantic_scope(
    findings: list[drift_mod.DriftFinding], scope_names: list[str]
) -> list[drift_mod.DriftFinding]:
    """Scope semantic findings by definition name or by the physical object.

    Semantic findings hang off definitions rather than only warehouse objects,
    so scope names match either: a semantic model, metric, dimension, or
    measure name, or the referenced table/column.
    """

    if not scope_names:
        return findings
    names = _semantic_names(scope_names)

    def in_scope(finding: drift_mod.DriftFinding) -> bool:
        candidates = {
            finding.column,
            finding.identifier,
            finding.identifier.rsplit(".", 1)[-1] if finding.identifier else None,
        }
        candidates.update(
            value for value in finding.data.values() if isinstance(value, str)
        )
        return any(c is not None and c.lower() in names for c in candidates)

    return [finding for finding in findings if in_scope(finding)]


def _baseline_warnings(
    store: MaintainStore, snap: snapshot_mod.Snapshot, freshness_hours: float
) -> list[str]:
    """Every reason this baseline may not describe the warehouse, in one place.

    A present baseline is not a valid one, and the ways it can be invalid are
    axis-independent: it can be superseded by a newer cache, or pinned from a
    cache that was already old. Both belong wherever a baseline is read, so this
    is called by every detector rather than reimplemented per axis. What a thin
    baseline cannot compare is axis-specific and stays in
    :func:`_column_detail_warnings`.
    """

    warnings: list[str] = []
    cache = readable_cache(store)
    if (
        cache is not None
        and cache.provenance.updated_at
        and cache.provenance.updated_at > snap.created_at
    ):
        # Names both commands on purpose. `maintain snapshot` alone re-pins
        # whatever the cache already holds, so on a warehouse past `explore
        # map`'s rank cutoff the cheap path and the correct path diverge: it
        # would pin the same partial coverage and leave the schema axis unable
        # to compare most objects. The advice has to point at the one that ends
        # with a baseline worth measuring against.
        warnings.append(
            "the exploration cache is newer than the drift baseline; if the current "
            "state is known-good, re-run `explore map` (or `explore map --full` to "
            "cover objects past the rank cutoff) and then `maintain snapshot`, so "
            "drift is not measured against a stale baseline"
        )
    warnings.extend(
        _cache_age_warnings(snap, freshness_hours, datetime.now(UTC)),
    )
    # A baseline pinned by another release was measured by that release's
    # profiler and fingerprinted by its project reader, so some of what this run
    # reports as drift may be the engine changing rather than the warehouse
    # (#731). Not a refusal: the baseline still parses, and the operator decides
    # whether the current state is the one to re-pin.
    version_warning = state_version_warning(
        "the drift baseline",
        snap.tool_version,
        "drift reported against it may reflect the engine change as well as the "
        "warehouse; re-run `maintain snapshot` once the current state is known-good",
    )
    if version_warning:
        warnings.append(version_warning)
    return warnings
