"""Transform orchestration, in two layers.

The lower layer is the run functions: they take an :class:`~..engine.DexEngine`,
resolve the dbt project, drive the plan/apply/build engine, and return a record
from :mod:`.results`. The upper layer is the ``cmd_*`` shims: argparse in,
envelope out. The transform skill fronts both authoring CLI groups (``transform``
and ``semantic``); they share one plan store and one write path, which is why
they live in one package.

The caller is the author: model SQL and semantic YAML arrive as edit payloads.
The engine validates, diffs, and stores; nothing touches the dbt project until an
explicit apply.

This is the most filesystem-entangled group, and deliberately so. The dbt project
is the source of truth and stays a git-reviewable filesystem artifact, so every
command here needs a repo root and refuses without one, naming what needed it.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import shlex
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, NamedTuple

import yaml

from .. import command_args
from .. import envelope as env
from ..config import pii_override_paths
from ..config_document import CONFIG_RELPATH, refuse_linked_config
from ..dbt_tests import IncrementalUnitTest
from ..dbt_tests import attached_tests as _attached_tests
from ..dbt_tests import incremental_unit_tests as _incremental_unit_tests
from ..dbt_tests import runs_full_build as _runs_full_build
from ..dbt_tests import unit_test_overrides as _unit_test_overrides
from ..edits import ApplyResult as PlanApplyResult
from ..edits import EditOp, SemanticEditTarget
from ..errors import DexError, RequestError, UndeclaredPopulationChangeError
from ..manifest_paths import posix
from ..node_ids import model_name
from ..results import to_envelope
from ..storage import Store, readable_cache
from . import plans as plans_mod

# `DependencyPolicy` alone, at module scope, because it is a default in
# `build`'s signature and therefore evaluated at import. It carries no
# dependency of its own; the rest of the build module stays deferred for
# the reason stated above.
from .build import UPTIME_LINE, DbtStoppedAtBudgetError, DependencyPolicy
from .native_semantic import (
    edits_from_payload,
    payload_from_file,
    plan_hint,
    plan_payload,
    read_payload_file,
    removal_payload,
)
from .plans import EditKind, PlanEdit, PlanError
from .results import (
    ApplyResult,
    BuildResult,
    ClassificationResult,
    DeclareResult,
    DepsResult,
    GroundingResult,
    InitResult,
    MacroListResult,
    MacroResult,
    MutationCoverageResult,
    PlacementResult,
    PlanExportResult,
    PlanListResult,
    PlanResult,
    PreflightResult,
    PropagationResult,
    RepairResult,
    TestScaffoldResult,
)

if TYPE_CHECKING:
    from ..engine import DexEngine
    from . import semantic as semantic_mod
    from .evidence import BuildEvidence
    from .verify import BuildVerification

# Two of this module's neighbours reach the dialect engine at import (`.semantic`
# for MetricFlow-shaped YAML, `.validate` for SQL), and importing either here
# would put sqlglot behind every verb this module serves. Most of them need it;
# `apply` does not, and `transform apply` is how a native semantic plan is
# written. An install carrying only a semantic reader has no sqlglot, so an
# eager import here would let that install author a plan it could never apply.
# Reached at the point of use instead, which is where the dependency is real.


def _semantic() -> Any:
    from . import semantic

    return semantic


# What actually caps a dbt statement server-side, per compute-time connector:
# a per-connector fact, kept out of the shared build arm so the next connector
# adds an entry instead of nesting a conditional. dex cannot inject a per-build
# cap through any of these dbt adapters.
_COMPUTE_TIME_CAP_NOTES = {
    "clickhouse": (
        "each statement was capped server-side by max_execution_time and "
        "max_bytes_to_read set from the ceiling (injected through the "
        "profile's custom_settings env_var references)"
    ),
    "redshift": (
        "a statement_timeout on the dbt dev user and a workgroup usage "
        "limit are the server-side caps (dex cannot inject one per build)"
    ),
    "motherduck": (
        "nothing on MotherDuck caps a statement dbt-duckdb runs, so Dex held dbt "
        "to the confirmed budget on the wall clock and would have interrupted "
        "its statement on MotherDuck and stopped it there; on pulse each model "
        "settled at no less than one CU-second"
    ),
}
#: The connectors whose dbt adapter takes no server-side cap Dex can set per
#: build, so Dex holds dbt to the budget on the wall clock and stops it there
#: (#1817), with the unit the refusal names.
_WATCHED_CONNECTORS = {"motherduck": "compute-second"}
_DEFAULT_COMPUTE_TIME_CAP_NOTE = (
    "the warehouse-level statement timeout and auto-suspend are the server-side caps"
)

# What a build settled at dbt's statement time alone leaves out, per connector
# that bills uptime rather than statement time. Raised only where the adapter
# that models the uptime was never opened (pricing degraded before it could
# be), because then the figure is a floor and a caller enforcing a ceiling
# against it has to know.
_UNMODELED_UPTIME_NOTES = {
    "snowflake": (
        "settled at dbt's statement time alone: the warehouse could not be read, "
        "so the uptime Snowflake bills beyond it (the 60-second minimum per "
        "resume and the AUTO_SUSPEND idle tail) is not in this figure, which is "
        "a lower bound"
    ),
}

# The same shape for db-load, and for the same reason. This one is not
# decoration: the note asserts that a specific server-side cap was applied, and
# the mechanism differs per connector, so a shared sentence would claim a cap
# that was never injected on every connector but the one it was written for.
# `_cap_note` refuses to claim anything for a connector with no entry.
_DB_LOAD_CAP_NOTES = {
    "postgres": (
        "each statement was capped server-side by a statement_timeout set to "
        "the ceiling (injected via PGOPTIONS)"
    ),
    "clickhouse": (
        "each statement was capped server-side by max_execution_time and "
        "max_bytes_to_read set from the ceiling (injected through the "
        "profile's custom_settings env_var references)"
    ),
    "trino": (
        "each statement was capped server-side by query_max_run_time and "
        "query_max_scan_physical_bytes set from the ceiling (injected through "
        "the profile's session_properties env_var references)"
    ),
}
_UNCAPPED_BUILD_NOTE = (
    "this build ran without a dex-injected server-side cap: the confirmed "
    "budget bounded the estimate, but nothing bounded a statement that "
    "outran it"
)


class BuildFailedError(DexError):
    """A dbt run that started and did not succeed.

    Carries the run summary and the cost, because a failed build still consumed
    warehouse time and a caller triaging it needs both dbt's first message and
    what the attempt cost.
    """

    def __init__(self, message: str, *, result: BuildResult):
        super().__init__(message)
        self.result = result


def init_project(
    engine: DexEngine,
    name: str,
    *,
    connector: str | None = None,
    path: str | None = None,
    layered_schemas: bool = False,
    in_place: bool = False,
    orchestrator: str | None = None,
) -> InitResult:
    """Bootstrap a dbt project in the repo, rendering profiles from dex config.

    ``orchestrator`` (``--orchestrator dagster``, #1722) also writes the
    orchestration project beside it (:mod:`.orchestration_init`). With no
    ``name`` it writes that project alone, around the dbt project the
    repository already has. Either way ``orchestration.vendor`` and
    ``orchestration.path`` are proposed as a ``dex config set``, never written.

    The one command that writes files without a plan first, because there is no
    project yet to plan against. It also needs a repo root more than any other:
    it creates a directory tree and a ``.dex/config.yml`` next to it.

    The engine-wide connector fall-through is deliberately not used here. An
    explicit ``connector`` wins, a ``connector:`` committed in config is accepted
    and attributed, and a bare init is an error. Init bakes the connector into
    the generated ``profiles.yml``, and misconfiguration that works is the worst
    kind.

    An explicit ``--project`` on the engine is handed to the renderer as the
    BigQuery target, so init names the project the command already named rather
    than whichever one a later reload could discover.
    """

    from . import dev_target
    from . import init as init_mod

    repo_root = engine.require_repo_root("scaffolding a dbt project")
    orchestration = None
    if orchestrator is not None:
        from . import orchestration_init as orchestration_mod

        orchestration_mod.check_orchestrator(orchestrator)
        if not (name or "").strip():
            if layered_schemas or in_place:
                raise RequestError(
                    "transform init --orchestrator dagster with no name writes "
                    "the orchestration project alone, and "
                    + " and ".join(
                        flag
                        for flag, given in (
                            ("--layered-schemas", layered_schemas),
                            ("--in-place", in_place),
                        )
                        if given
                    )
                    + " shape a new dbt project; pass a name to create one"
                )
            return _init_orchestration(engine, Path(repo_root), connector)
    source = "flag"
    if not connector:
        declared = engine.config if engine.has_declared_config else None
        if declared is not None and "connector" in declared.model_fields_set:
            connector, source = declared.connector, "config"
    if not connector:
        raise ValueError(
            "transform init needs an explicit connector and never defaults: pass "
            "--connector <" + "|".join(init_mod.VALID_CONNECTORS) + "> or declare "
            "connector: in .dex/config.yml"
        )

    if orchestrator is None:
        result = init_mod.init_project(
            name,
            connector,
            path=path,
            repo_root=repo_root,
            layered_schemas=layered_schemas,
            in_place=in_place,
            project=engine.project,
        )
    else:
        # Both rendered before either is written, so a refusal of the
        # orchestration project leaves the repository as it was. The
        # orchestration project is written first, all or nothing, so a write
        # that fails there leaves the dbt project and the config unwritten,
        # and it is taken back where the dbt project's own write then fails.
        scaffold = init_mod.prepare_project(
            name,
            connector,
            path=path,
            repo_root=repo_root,
            layered_schemas=layered_schemas,
            in_place=in_place,
            project=engine.project,
        )
        from ..dbt_project import PROJECT_FILE

        project_dir = scaffold.result.project_dir
        orchestration = orchestration_mod.prepare(
            Path(repo_root),
            scaffold.config,
            dbt_project_dir=project_dir,
            dbt_name=scaffold.result.project_name,
            connector=connector,
            version=orchestration_mod.released_version(),
            # The dbt project is not written yet: its paths are the ones the
            # rendered dbt_project.yml declares.
            dbt_project_text=scaffold.files.get(
                PROJECT_FILE if project_dir == "." else f"{project_dir}/{PROJECT_FILE}"
            ),
        )
        # `write_scaffold` refuses this too, after the orchestration project is
        # written.
        refuse_linked_config(Path(repo_root) / CONFIG_RELPATH)
        made = orchestration_mod.write(Path(repo_root), orchestration)
        try:
            init_mod.write_scaffold(repo_root, scaffold)
        except BaseException as exc:
            # The orchestration project is taken back too, holding off a
            # second interrupt until that finishes (#1823).
            from .interrupts import note_second_interrupt

            if orchestration_mod.rollback(*made):
                note_second_interrupt(exc)
            raise
        result = scaffold.result

    # The renderers persisted the resolved dev namespaces into .dex/config.yml,
    # so a fresh load has exactly the names the profile was rendered from. The
    # check is advisory and files are already written: existing content in a
    # namespace the project will build into is a warning, never a refusal.
    from ..config import DexConfig, load_config

    fresh = load_config(repo_root) or DexConfig()
    preflight = dev_target.content_check(
        fresh,
        repo_root,
        layered=layered_schemas,
        store=engine.store,
        connection=engine.connection,
    )

    return InitResult(
        project_name=result.project_name,
        project_dir=result.project_dir,
        connector=result.connector,
        connector_source=source,
        warehouse_path=result.warehouse_path,
        created=result.created + (list(orchestration.files) if orchestration else []),
        diffs=result.diffs + (orchestration.diffs() if orchestration else []),
        warnings=preflight + (orchestration.warnings if orchestration else []),
        notes=init_mod.identity_notes(connector, fresh, repo_root),
        orchestration=orchestration.report() if orchestration else None,
    )


def _init_orchestration(
    engine: DexEngine, repo_root: Path, connector: str | None
) -> InitResult:
    """``transform init --orchestrator dagster`` with no name: the orchestration
    project alone, around the dbt project the repository already has."""

    from ..config import DexConfig
    from ..dbt_project import PROJECT_FILE, DbtProjectError
    from . import init as init_mod
    from . import orchestration_init as orchestration_mod

    root = repo_root.resolve()
    try:
        project = engine.project_dir()
    except DbtProjectError as exc:
        raise RequestError(
            "transform init --orchestrator dagster with no name scaffolds an "
            "orchestration project around the repository's dbt project, and "
            f"{exc}; to create both, pass a name and a connector (`transform "
            "init <name> --connector <c> --orchestrator dagster`)"
        ) from exc
    if not (project / PROJECT_FILE).is_file():
        raise RequestError(
            "transform init --orchestrator dagster with no name scaffolds an "
            "orchestration project around the repository's dbt project, and "
            f"dbt_project_dir names a folder with no {PROJECT_FILE}"
        )
    # The engine's own config, as for the dbt project it found: a config the
    # caller supplied is never supplemented from disk.
    config = engine.config if engine.has_declared_config else DexConfig()
    if connector and connector not in init_mod.VALID_CONNECTORS:
        raise RequestError(
            f"unknown connector '{connector}'; valid connectors: "
            + ", ".join(init_mod.VALID_CONNECTORS)
        )
    source = "flag" if connector else ""
    if not connector and "connector" in config.model_fields_set:
        connector, source = config.connector, "config"
    project_dir = project.relative_to(root).as_posix() or "."
    name = orchestration_mod.dbt_project_name(project)
    scaffold = orchestration_mod.prepare(
        root,
        config,
        dbt_project_dir=project_dir,
        dbt_name=name,
        connector=connector,
        version=orchestration_mod.released_version(),
    )
    orchestration_mod.write(root, scaffold)
    return InitResult(
        project_name=name,
        project_dir=project_dir,
        connector=connector or "",
        connector_source=source,
        created=list(scaffold.files),
        diffs=scaffold.diffs(),
        warnings=scaffold.warnings,
        orchestration=scaffold.report(),
    )


def cmd_init(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    orchestrator = getattr(args, "orchestrator", None)
    try:
        result = init_project(
            engine,
            getattr(args, "argument", None) or "",
            connector=getattr(args, "connector", None),
            path=getattr(args, "path", None),
            layered_schemas=bool(getattr(args, "layered_schemas", False)),
            in_place=bool(getattr(args, "in_place", False)),
            orchestrator=orchestrator,
        )
    except ValueError as exc:
        return env.error_for(exc)
    command = (result.orchestration or {}).get("config", {}).get("command")
    if orchestrator is not None and not (getattr(args, "argument", None) or "").strip():
        hint = (
            f"review the created files, then propose the orchestration settings "
            f"with `{command}`, which writes them only once run with --confirm"
            if command
            else (
                "review the created files, then add the entries to "
                "dex_schedule.yml by hand"
            )
        )
    else:
        hint = (
            "run `explore map` if you have not yet, then propose staging "
            "models with `transform plan --scaffold <table>`"
        )
        if command:
            hint += (
                f"; propose the orchestration settings with `{command}`, which "
                "writes them only once run with --confirm"
            )
    return to_envelope(result, hints={"next": hint})


def plan(
    engine: DexEngine,
    intent: str,
    *,
    edits: list[PlanEdit] | None = None,
    declarations: list[Any] | None = None,
    scaffold: list[str] | None = None,
    attribute_rows: bool | None = None,
    toggle: Any = None,
    no_parse: bool = False,
) -> PlanResult:
    """Turn authored edits into a stored plan of reviewable diffs.

    ``scaffold`` prepends staging skeletons built from the exploration cache.
    Deletes, project and profile edits, snapshots, seeds and properties YAML are
    gated by dbt's own parser here rather than at build time, because a broken
    ``dbt_project.yml`` breaks everything, an orphaning delete is cheaper to
    catch before it is stored, and a snapshot's config, a seed's CSV and a
    model's properties are shapes dbt's parser knows and a regex only
    approximates.

    ``declarations`` is the payload's raw ``declarations`` list (see
    :mod:`.declarations`). Each is validated and rendered into the model's YAML
    entry as an ordinary ``schema_yml`` edit in this same plan, so it passes the
    same gates and applies the same way as anything else in it.

    ``attribute_rows`` controls the row-population report (see
    :mod:`.row_attribution`), which runs after the plan is stored so that nothing
    it finds, and no way it fails, can stop a plan from existing.

    ``toggle`` is the payload's raw ``toggle`` contract (#1113): a flag that stays
    live, held on both of its values by :mod:`.toggle` once the plan is stored.

    ``no_parse`` stores the plan without starting dbt (#1517): the parse gate,
    the derivation's parse and compilation are not run, and the caller parses
    the post-change project elsewhere. Every structural gate still runs. A
    model with Jinja control flow is refused, since nothing but dbt's compile
    can check it, and so is a ``toggle``, whose check compiles every model.
    """

    edits = list(edits or [])
    if no_parse and toggle is not None:
        raise ValueError(
            "a toggle contract cannot be checked without running dbt: its check "
            "compiles every model at both values. Plan it without --no-parse, "
            "where dbt may run"
        )
    if scaffold:
        from ..dbt_project import DbtProjectError
        from . import scaffold as scaffold_mod

        try:
            scaffold_project_dir = engine.project_dir()
        except DbtProjectError:
            # No project yet (or an ambiguous one): scaffold proceeds exactly as
            # it always has, with nothing to merge the shared sources file
            # against. `_make_plan` below raises this same error with its own
            # message once it needs a project directory to store the plan.
            scaffold_project_dir = None
        scaffolded = scaffold_mod.scaffold(
            scaffold, engine.store, scaffold_project_dir, authored=edits
        )
        generated, scaffold_notes = _keep_one_entry(
            scaffold_project_dir, scaffolded.edits
        )
        kept = {edit.path for edit in generated}
        for path, instead in scaffolded.beside_entry.items():
            if path in kept:
                continue
            generated.extend(instead)
            if not any(edit.kind is EditKind.TEST_SQL for edit in instead):
                scaffold_notes.append(
                    f"no test of the payload was written for {Path(path).stem}: its "
                    "YAML entry is in another file and the project has no test path. "
                    "Add `dex_payload_parsed` to its parsed column, where it has one"
                )
        scaffold_notes = scaffold_notes + scaffolded.notes
        staging_recipes = scaffolded.recipes or None
        # What a recipe's model means follows from its log's declaration. One the
        # caller declares keeps the caller's words.
        stated = {
            str(
                entry.get("model")
                if isinstance(entry, dict)
                else getattr(entry, "model", "")
            )
            for entry in declarations or []
        }
        derived_declarations = [
            entry for entry in scaffolded.declarations if entry["model"] not in stated
        ]
        if derived_declarations:
            declarations = [*(declarations or []), *derived_declarations]
        edits = generated + edits
    else:
        scaffold_notes = []
        staging_recipes = None

    # The orchestration project's files ride the same plan, but no dbt step
    # reads them, the toggle and the declarations included: a schedule is YAML
    # a dbt reader would take for a properties file (`models: 5`). They are
    # admitted, pinned and stored by `plans.plan` against the orchestration
    # surface alone (#1721).
    orchestration_edits = [e for e in edits if e.kind is EditKind.ORCHESTRATION_YML]
    edits = [e for e in edits if e.kind is not EditKind.ORCHESTRATION_YML]

    toggle_stated = _parse_toggle(engine, edits, toggle)

    (
        declared,
        declaration_notes,
        drafts,
        pii_metadata,
        generated_tests,
        monitors_report,
        pii_tags_report,
    ) = _declare(engine, edits, declarations)
    edits = declared

    if not edits and not orchestration_edits:
        raise ValueError(
            "transform plan needs content: pass --edits-file <path|-> with the "
            "authored edits or declarations, or --scaffold <table> for a staging "
            "skeleton"
        )

    # The schedule is derived from the project as the plan leaves it, in the
    # same plan, so the two never disagree once it is applied (#1723).
    schedule = _derive_schedule(engine, edits, orchestration_edits)
    if schedule is not None and schedule.edit is not None:
        orchestration_edits = [*orchestration_edits, schedule.edit]
    # The plan that writes a `partitions` entry writes the macro a partitioned
    # run reads its models' relations through, where the project defines none
    # (#1740).
    edits = _with_relations_macro(engine, edits, orchestration_edits, declaration_notes)

    orchestration_edits, orchestration_unchanged = _skip_unchanged_orchestration(
        engine, orchestration_edits
    )
    edits, unchanged_notes = (
        _skip_unchanged(engine, edits, declarations) if edits else ([], [])
    )
    unchanged_notes = unchanged_notes + orchestration_unchanged
    if not edits and not orchestration_edits:
        # Every edit, a rendered declaration included, is already the tree:
        # nothing would change, so no plan is stored and `plan_id` is null, as
        # `transform declare` answers the same no-op.
        return _with_schedule(
            engine,
            PlanResult(
                intent=intent,
                notes=["every edit matches the tree, so no plan was stored"],
                warnings=unchanged_notes + scaffold_notes + declaration_notes,
                staging_recipes=staging_recipes,
            ),
            schedule,
        )
    if not edits:
        # Orchestration files alone: no dbt model, test or parse is involved.
        if toggle_stated is not None:
            # A toggle contract is checked by compiling the dbt models; with
            # no dbt edit left there is nothing for it to hold, and storing
            # the plan without it would discard a contract the caller stated.
            raise ValueError(
                "a toggle contract holds the dbt project's models, and every "
                "dbt edit in this payload is already the tree, leaving only "
                "orchestration files; plan the orchestration files without "
                "the toggle, or include the model edits the toggle governs"
            )
        # The code location is loaded as the plan leaves it before the plan is
        # stored (#1724).
        load_check = _check_code_location(
            engine, schedule, [], orchestration_edits, no_parse=no_parse
        )
        result = _make_plan(
            engine,
            intent,
            [],
            no_parse=no_parse,
            orchestration=orchestration_edits,
            orchestration_record=_schedule_record(schedule),
        )
        result.warnings = (
            unchanged_notes + scaffold_notes + declaration_notes + result.warnings
        )
        return _with_load_check(
            _with_schedule(engine, result, schedule, load_check), load_check
        )

    from . import model_versions as versions_mod

    parse_notes: list[str] = []
    version_report: dict[str, Any] | None = None
    version_notes: list[str] = []
    has_delete = any(e.op is EditOp.DELETE for e in edits)
    # dbt's own parser is a far better gate than a regex on the two kinds whose
    # shape it fully owns: it resolves a snapshot's config against the project
    # and reads a seed's CSV the way it will at build time. It is the
    # authoritative check behind the structural one in `validate`, and it
    # degrades to a warning where dbt is not installed.
    parser_owned = any(
        e.kind
        in (
            EditKind.PROJECT_YML,
            EditKind.PROFILES_YML,
            EditKind.SNAPSHOT_SQL,
            EditKind.SEED_CSV,
            # A model's properties: a declaration lands here, and so does the
            # shape dbt refuses that no structural check fully covers (a second
            # entry for one model, a test whose arguments it cannot read).
            EditKind.SCHEMA_YML,
        )
        for e in edits
    )
    semantic_proposal: dict[str, Any] | None = None
    derivation_notes: list[str] = []
    derived: Any = None
    if _has_dbt_project(engine):
        # The secret-guard runs first, so an inlined credential is never handed
        # to the dbt subprocess.
        from ..dbt_project import load as load_project
        from .build import assert_plan_packages_installed, shadow_parse
        from .validate import assert_profiles_safe

        project = engine.project_dir()
        view = load_project(project)
        assert_profiles_safe(view, edits)
        # dex's own refusals run before the subprocess, for the same reason the
        # secret-guard above does: the parse copies the project with these edits
        # written into it, so a seed refused for carrying personal data must not
        # reach disk or a subprocess first, and dbt's message for a misfiled
        # snapshot ("Encountered unknown tag 'snapshot'") must not stand in for
        # the one that names the fix. Warnings are dropped here on purpose;
        # `plans.plan` produces them again and is what the caller sees.
        overrides = pii_override_paths(engine.config.pii_overrides)
        cache = readable_cache(engine.store) if _has_seed(edits) else None
        for edit in edits:
            plans_mod.admit_edit(
                edit,
                view,
                project,
                cache=cache if edit.kind is EditKind.SEED_CSV else None,
                pii_overrides=overrides,
                defer_compilation=True,
            )
        # Refuse an orphaning delete with a precise, dbt-independent message
        # before the subprocess runs (which would otherwise report the same
        # danglers as a lower-level parse error). This is the always-available
        # hard gate; the parse below is the authoritative backstop.
        if has_delete:
            plans_mod.validate_deletions(view, edits)
        # A project YAML entry on an override of a model its package documents is
        # a duplicate dbt's parse refuses; say so with both files named (#1161).
        from . import declarations as declarations_mod

        declarations_mod.refuse_package_documented_entries(view, edits)
        _refuse_unseparated_raw_logs(view, edits)
        # Native model versions (#859): what dbt would build wrong or drop
        # silently is refused here, before the parse, since dbt only warns
        # about a version with no file. What survives is confirmed against the
        from ..adapters import get_dialect

        connector = engine.connector or engine.config.connector
        dialect = get_dialect(connector) if connector else None
        version_report, version_notes = versions_mod.analyze(
            view, edits, dialect=dialect
        )
        # dbt refuses to parse a project whose declared packages are not
        # installed, and its message names raw `dbt deps`. Refuse first with the
        # verb this project has; plan installs nothing because deps can reach
        # the network. An installed git package whose directory name dex cannot
        # know is not a reason to refuse the whole plan: the parse either runs or
        # degrades to a warning. Read against the post-edit tree, so a package
        # this plan's own `packages_yml` edit declares is checked too (#1166),
        # and ahead of the derivation, whose own parse would otherwise fail on
        # it first (twice) before the gate below said so.
        # A no-parse plan runs neither the parse nor the compile this protects,
        # so a missing package is the parsing side's to report (as on semantic
        # `--no-parse`, #1206).
        if (
            not no_parse
            and (has_delete or parser_owned or version_report is not None)
            and _unparseable_reason(view, edits) is None
        ):
            assert_plan_packages_installed(project, edits)
        # After the guards above, because a derivation is checked by dbt's
        # parse of a copy of the project with these edits in it.
        derived = _derive_semantic(engine, view, edits, parse=not no_parse)
        edits = derived.edits
        semantic_proposal = derived.proposal
        derivation_notes = derived.warnings
        if (
            has_delete
            or parser_owned
            or derived.parse is not None
            or version_report is not None
        ):
            if derived.parse is not None and (
                version_report is None or "manifest" in derived.parse
            ):
                # The derivation's own parse covered exactly these edits.
                parse_result = derived.parse
            elif no_parse:
                parse_result = {"available": False, "reason": NO_PARSE_REASON}
            elif blocker := _unparseable_reason(view, edits):
                parse_result = {"available": False, "reason": blocker}
            else:
                # The package check ran ahead of the derivation (#1166).
                parse_result = shadow_parse(
                    project,
                    edits,
                    target=engine.config.dbt_target,
                    keep_manifest=version_report is not None,
                )
            if not parse_result["available"]:
                parse_notes.append(parse_result["reason"])
            elif not parse_result["success"]:
                raise DbtParseError(
                    _failure_message("dbt parse failed", parse_result["messages"]),
                    warnings=parse_result["messages"][1:],
                )
            elif parse_result["messages"]:
                parse_notes = [f"dbt: {m}" for m in parse_result["messages"]]
            if version_report is not None:
                version_notes.extend(
                    _confirm_versions(version_report, parse_result, view.project_name)
                )

    # After dbt's parse, so a project dbt refuses is refused in dbt's words
    # first; before the plan is stored, so a code location that does not load
    # as the plan leaves it stores nothing (#1724).
    load_check = _check_code_location(
        engine, schedule, edits, orchestration_edits, no_parse=no_parse
    )
    result = _make_plan(
        engine,
        intent,
        edits,
        no_parse=no_parse,
        orchestration=orchestration_edits,
        orchestration_record=_schedule_record(schedule),
    )
    result.warnings.extend(unchanged_notes)
    result.warnings.extend(scaffold_notes)
    result.staging_recipes = staging_recipes
    result.warnings.extend(declaration_notes)
    result.warnings.extend(parse_notes)
    result.warnings.extend(version_notes)
    result.model_versions = version_report
    result.warnings.extend(derivation_notes)
    result.decisions = _plan_decisions(engine, edits, declarations)
    result.declarations = drafts or None
    result.pii_metadata = pii_metadata
    result.generated_tests = generated_tests
    result.monitors = monitors_report
    result.pii_tags = pii_tags_report
    _price_generated_tests(engine, result, edits)
    result.semantic_proposal = semantic_proposal
    if derived is not None:
        _store_companion(engine, intent, derived, result)
    _attribute_rows(engine, result, edits, requested=attribute_rows)
    _contradiction_warnings(result)
    _report_change_scope(engine, result, edits)
    _offer_refactor_comparison(engine, result, edits)
    if toggle_stated is not None:
        _check_toggle(engine, result, toggle_stated)
    return _with_load_check(
        _with_schedule(engine, result, schedule, load_check), load_check
    )


def _schedule_record(schedule: Any) -> dict[str, Any] | None:
    """The derivation the plan records, stored with the plan itself (#1825)."""

    return None if schedule is None else schedule.record


def _derive_schedule(
    engine: DexEngine, edits: list[PlanEdit], orchestration: list[PlanEdit]
) -> Any:
    """The schedule the plan's dbt edits give (#1723), or ``None`` where
    orchestration is off, there is no dbt project, or the plan edits none of
    it. A plan of orchestration files alone derives nothing."""

    if not engine.config.orchestration.enabled:
        return None
    # A plan of orchestration files alone that writes the schedule file is
    # read, not derived over (#1724).
    from .orchestration_schedule_view import writes_schedule

    if not edits and not writes_schedule(engine, orchestration):
        return None
    if not _has_dbt_project(engine):
        return None
    from ..dbt_project import load as load_project
    from .orchestration_schedule_plan import derive_schedule

    return derive_schedule(
        engine, load_project(engine.project_dir()), edits, orchestration
    )


def _with_relations_macro(
    engine: DexEngine,
    edits: list[PlanEdit],
    orchestration: list[PlanEdit],
    warnings: list[str],
) -> list[PlanEdit]:
    """``edits`` plus the shipped ``dex_relations_exist`` macro (#1740), where
    the plan writes the schedule file with a ``partitions`` entry and neither
    the project nor the plan defines the macro. A project's own copy, however
    it differs, is left alone, as a generated test's macro is:
    ``transform macro dex_relations_exist`` reconciles it.

    A ``macro_sql`` edit is global to the downstream impact check, so the
    macro is withheld, with a warning in ``warnings`` naming the plan that
    writes it, where the plan carries a model SQL edit other than a partition
    window rewrite (:func:`_window_rewrites`), as ``pii_tags`` withholds its
    switch, unless the plan is global already. It is withheld the same way
    where the plan leaves no macro path this plan can write into (#1912):
    ``macro-paths`` empty, or moved to a folder admission does not read yet.
    A partitioned run then refuses, naming that plan, until it is applied."""

    from ..orchestration_schedule import ScheduleFileError, load_schedule
    from .orchestration_edits import SCHEDULE_FILE, orchestration_surface

    if not engine.config.orchestration.enabled or not _has_dbt_project(engine):
        return edits
    surface = orchestration_surface(engine.config, engine.require_repo_root("planning"))
    if surface is None:
        return edits
    path = f"{surface.path}/{SCHEDULE_FILE}"
    written = [
        e.new_content
        for e in orchestration
        if e.path == path and e.op is EditOp.UPSERT and e.new_content is not None
    ]
    partitioned = False
    for text in written:
        try:
            schedule = load_schedule(text)
        except ScheduleFileError:
            # A schedule the reader refuses is the plan's own refusal to make.
            continue
        partitioned = partitioned or any(
            entry.partitions is not None for entry in schedule.models()
        )
    if not partitioned:
        return edits
    from ..dbt_project import load as load_project
    from ..orchestration_schedule import RELATIONS_MACRO
    from . import scaffold as scaffold_mod
    from .global_edits import changes_global

    view = load_project(engine.project_dir())
    # Each definition is written only where no file dbt reads, as the plan
    # leaves the project, defines it, so a copy the project holds, under any
    # file name, keeps every byte. Where there is nowhere this plan can
    # write it, the macro is withheld with the reason, as below (#1912). A
    # plan deleting the file it would land in is refused there instead.
    written_macro, withheld = scaffold_mod.with_shipped_test(
        view, edits, RELATIONS_MACRO
    )
    if withheld is not None:
        warnings.append(
            f"the macro {RELATIONS_MACRO}, which a partitioned run reads its "
            f"models' relations through, was left out of this plan: {withheld}. "
            "Apply this plan, then "
            f"run `dex transform macro {RELATIONS_MACRO}` to add it in a plan of "
            "its own; until then a partitioned run fails before dbt, naming that "
            "plan"
        )
        return edits
    if written_macro == edits:
        return edits
    windows = _window_rewrites(engine, edits)
    others = sorted(
        {
            PurePosixPath(e.path).stem
            for e in edits
            if e.kind is EditKind.MODEL_SQL
            and PurePosixPath(e.path).stem not in windows
        }
    )
    prior = {path: source.content for path, source in view.files.items()}
    if others and not changes_global(edits, prior):
        warnings.append(
            f"the macro {RELATIONS_MACRO}, which a partitioned run reads its "
            "models' relations through, was left out of this plan, which edits "
            f"the SQL of {', '.join(others)}: a macro edit would stop the "
            "downstream impact check from measuring it. Apply this plan, then "
            f"run `dex transform macro {RELATIONS_MACRO}` to add it in a plan of "
            "its own; until then a partitioned run fails before dbt, naming that "
            "plan"
        )
        return edits
    return written_macro


def _window_rewrites(engine: DexEngine, edits: list[PlanEdit]) -> set[str]:
    """The models whose edit in this plan is a partition window rewrite whose
    plan check holds the full build unchanged (#1739), read by
    :func:`.partition_window.held_by_construction`."""

    from .partition_window import held_by_construction

    return set(held_by_construction(engine.project_dir(), edits))


def _check_code_location(
    engine: DexEngine,
    schedule: Any,
    edits: list[PlanEdit],
    orchestration: list[PlanEdit],
    *,
    no_parse: bool,
) -> Any:
    """The code location loaded as the plan leaves it, and the graphs compared
    (#1724), where the plan derives the schedule or edits the orchestration
    project; ``None`` where it does neither or orchestration is off."""

    from .orchestration_load_check import check_code_location, should_check

    if not should_check(engine, schedule, orchestration):
        return None
    return check_code_location(engine, edits, orchestration, no_parse=no_parse)


def _with_load_check(result: PlanResult, load_check: Any) -> PlanResult:
    from .orchestration_load_check import attach

    return attach(result, load_check)


def _with_schedule(
    engine: DexEngine, result: PlanResult, schedule: Any, load_check: Any = None
) -> PlanResult:
    """``data.orchestration`` and its warnings on ``result``. The derivation
    the next plan reads as what Dex last wrote (#1723) is stored with the plan
    itself (:func:`_schedule_record`), so a plan is never stored without it
    (#1825).

    The jobs are priced here, after the load check: the derived job's price
    counts the other tests its dbt build runs, which only the component's
    graph file records (#1887); with no load check, they are not read."""

    if schedule is None:
        return result
    from .orchestration_jobs_plan import NOT_LOADED, price_jobs

    reach = getattr(load_check, "reach", None) or NOT_LOADED
    schedule.warnings.extend(price_jobs(engine, schedule.report, reach))
    result.orchestration = schedule.report
    result.warnings.extend(schedule.warnings)
    return result


def _skip_unchanged(
    engine: DexEngine, edits: list[PlanEdit], declarations: list[Any] | None
) -> tuple[list[PlanEdit], list[str]]:
    """Leave out the edits whose content is already the file on disk (#1415).

    A payload builder that regenerates a whole feature re-sends files it did not
    change, and each one counted as a change: an unchanged seed blocked
    `transform compare` as unsynchronized, and an unchanged model was offered a
    comparison the build then reported as owed. Dropped here, before any gate and
    before the plan is stored, no diff, path, offer or check downstream sees them.

    Identical means what apply already treats as a no-op: the content equals the
    file as the project view reads it (text, universal newlines), the same test
    `write_edits` makes before writing nothing. Only a file the view holds is
    compared, so nothing outside the project is read. A delete is never a no-op.
    A declaration is an edit here too, its rendered YAML, so one that changes
    nothing is skipped like a resent file; when nothing changes at all, every
    edit is skipped and :func:`plan` stores no plan.

    A model the payload declares keeps its file even when it matches: resending
    the SQL beside a declaration (an assumption settling an ask) is how a plan
    says the model is in scope, and `--for-plan` verification and obligations are
    keyed on the model files a plan carries, not on its YAML.
    """

    if not _has_dbt_project(engine):
        return edits, []
    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod

    view = load_project(engine.project_dir())
    files = view.files
    # The declarations resolver over the tree as the plan leaves it, the files
    # `apply_declarations` resolved against: a version label (`dim_teams.v2`)
    # keeps that version's file, and a bare name the default version's after
    # any `latest_version` or `defined_in` change this plan makes.
    texts = declarations_mod.post_change_files(view, edits)
    declared = {
        path
        for d in declarations_mod.parse_declarations(declarations)
        if (path := declarations_mod.model_sql_path(texts, view.model_paths, d.model))
    }

    def matches(edit: PlanEdit) -> bool:
        return (
            edit.op is EditOp.UPSERT
            and edit.path in files
            and files[edit.path].content == edit.new_content
        )

    # Nothing changes the tree (a declaration whose rendered YAML is already
    # the file, a table scaffolded again): nothing is left to plan, and the
    # declared-model keep below has no change to carry the model in with.
    if all(matches(edit) for edit in edits):
        listed = ", ".join(edit.path for edit in edits)
        one = len(edits) == 1
        return [], [
            f"{len(edits)} edit{'' if one else 's'} "
            f"{'matches' if one else 'match'} the tree and "
            f"{'was' if one else 'were'} skipped: {listed}"
        ]
    kept: list[PlanEdit] = []
    skipped: list[str] = []
    for edit in edits:
        if matches(edit) and not (
            edit.kind is EditKind.MODEL_SQL and edit.path in declared
        ):
            skipped.append(edit.path)
        else:
            kept.append(edit)
    if not skipped:
        return edits, []
    listed = ", ".join(skipped)
    one = len(skipped) == 1
    return kept, [
        f"{len(skipped)} edit{'' if one else 's'} "
        f"{'matches' if one else 'match'} the tree and "
        f"{'was' if one else 'were'} skipped: {listed}"
    ]


def _parse_toggle(
    engine: DexEngine, edits: list[PlanEdit], raw: Any
) -> tuple[str, Any] | None:
    """The payload's toggle as (variable, contract), refused before anything is
    stored when it is malformed or names a flag the plan's tree never reads."""

    if raw is None:
        return None
    from ..dbt_project import load as load_project
    from . import toggle as toggle_mod

    variable, contract = toggle_mod.parse_contract(raw)
    if not _has_dbt_project(engine):
        raise ValueError(
            "a toggle contract is checked by compiling the dbt project, and no dbt "
            "project resolves here"
        )
    toggle_mod.require_read(load_project(engine.project_dir()), edits, variable)
    return variable, contract


def _check_toggle(
    engine: DexEngine, result: PlanResult, stated: tuple[str, Any]
) -> None:
    """Record the toggle on the stored plan and hold every model to it (#1113)."""

    from ..dbt_project import load as load_project
    from . import toggle as toggle_mod

    variable, contract = stated
    project = Path(engine.project_dir())
    view = load_project(project)
    from ..guards.cost_guard import CostGuardError

    store = engine.require_full_store("recording a toggle contract")
    stored = store.load_plan(result.plan_id)
    form = toggle_mod.stored_form(variable, contract)
    # The contract is recorded before the analysis runs: the plan is already
    # stored, so a defect in the analysis must neither turn it into an error nor
    # leave it carrying no contract for apply and a `--for-plan` build to read.
    form["producers"] = {}
    stored.toggle = form
    store.save_plan(stored)
    try:
        analysis = toggle_mod.analyze(engine, stored, project, view, variable, contract)
    except CostGuardError:
        raise
    except Exception as exc:
        analysis = toggle_mod.analysis_failed(type(exc).__name__)
    # The producers travel with the contract, so a `--for-plan` build (or a
    # plan document) can hold the on branch to them without compiling again.
    form["producers"] = analysis.get("producers") or {}
    if analysis.get("analysis_failed"):
        form["analysis_failed"] = analysis["analysis_failed"]
    gaps = toggle_mod.plan_gaps(analysis)
    if gaps:
        form["plan_gaps"] = gaps
    stored.toggle = form
    store.save_plan(stored)
    result.toggle = {**analysis, "contract": form}
    result.warnings[:0] = toggle_mod.plan_warnings(variable, analysis)
    result.decisions = [
        *(result.decisions or []),
        *toggle_mod.decisions(form),
    ]


def _confirm_versions(
    report: dict[str, Any], parse_result: dict[str, Any], package: str
) -> list[str]:
    """Hold a plan's version report to dbt's parse of the post-change project.

    ``unchecked`` with a reason where there was no parse to read (dbt or a
    profile missing, or a project dbt cannot parse for an unrelated reason);
    a parse by a dbt with no model versions is refused by name.
    """

    from . import model_versions as versions_mod

    if not parse_result.get("available"):
        reason = str(parse_result.get("reason") or "")
        code = (
            "dbt_unavailable"
            if "not installed" in reason
            else "no_profile"
            if "profiles" in reason
            else "parse_skipped"
        )
        versions_mod.unchecked(report, code, reason)
        return []
    manifest = parse_result.get("manifest")
    if not isinstance(manifest, dict):
        versions_mod.unchecked(
            report,
            "manifest_unreadable",
            "dbt parsed the project, and its manifest could not be read",
        )
        return []
    supported, version = versions_mod.dbt_version_supported(manifest)
    if not supported:
        raise versions_mod.ModelVersionError(
            f"dbt {version} parsed this project, and model versions need dbt "
            f"{'.'.join(map(str, versions_mod.MIN_DBT))} or later"
        )
    lines = versions_mod.confirm(report, manifest, package)
    return [f"dbt's parse disagrees with the plan's versions: {line}" for line in lines]


def _has_dbt_project(engine: DexEngine) -> bool:
    """Whether this plan is a dbt project's, which is what dbt's parser can read.

    A project format other than dbt places edits in its own keyspace and is
    checked against its own surface, so neither dbt's parser nor dbt's path rules
    are a reason to refuse its plan, even where a dbt project also resolves.
    """

    from ..adapters.project import DbtProject
    from ..dbt_project import DbtProjectError

    editable = engine.editable_project()
    if editable is not None and not isinstance(editable, DbtProject):
        return False
    try:
        engine.project_dir()
    except DbtProjectError:
        return False
    return True


def _unparseable_reason(view: Any, edits: list[PlanEdit]) -> str | None:
    """Why dbt cannot parse the post-change project whatever these edits say.

    One known case: semantic models with no MetricFlow time spine, which dbt
    refuses outright. Semantic plans already skip their parse for it; a plan that
    only touches a model's properties skips it the same way rather than being
    refused for a gap it did not open.
    """

    from . import declarations as declarations_mod

    files = declarations_mod.post_change_files(view, edits)
    parsed = []
    has_semantic = False
    for path, content in files.items():
        if not path.endswith((".yml", ".yaml")):
            continue
        try:
            loaded = yaml.safe_load(content)
        except yaml.YAMLError:
            continue
        if isinstance(loaded, dict) and loaded.get("semantic_models"):
            has_semantic = True
        parsed.append(loaded)
    if not has_semantic or _semantic().time_spine_warning(view, parsed) is None:
        return None
    return (
        "dbt parse skipped: the project declares semantic models and no time "
        "spine, which dbt refuses to parse whatever this plan changes"
    )


def _keep_one_entry(
    project_dir: Any, generated: list[PlanEdit]
) -> tuple[list[PlanEdit], list[str]]:
    """Drop a scaffolded YAML file that would declare a model a second time.

    The scaffold writes ``stg_<table>.yml`` beside the model it writes. Where the
    project already declares that model in another file (a shared
    ``_staging.yml``), the two entries are a dbt parse error
    (``DuplicatePatchPathError``), so the scaffold's file is left out and the
    caller is told how to add what it carried to the entry that exists.
    """

    from ..dbt_project import DbtProjectError
    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod
    from .rewrite import yaml_blocks

    if project_dir is None:
        return generated, []
    try:
        view = load_project(project_dir)
    except DbtProjectError:
        return generated, []
    kept: list[PlanEdit] = []
    notes: list[str] = []
    for edit in generated:
        if edit.kind is not EditKind.SCHEMA_YML or edit.new_content is None:
            kept.append(edit)
            continue
        others = {
            path: source.content
            for path, source in view.files.items()
            if path != edit.path
        }
        clashes = [
            (block.name, found)
            for block in yaml_blocks(edit.new_content)
            if block.form == "yaml_model_entry"
            and (found := declarations_mod.schema_path(others, block.name))
        ]
        if not clashes:
            kept.append(edit)
            continue
        for model, found in clashes:
            notes.append(
                f"{model} is already declared in {found}, so the scaffold's "
                f"{edit.path} (its key tests and PII stamps) was not written: a second "
                "entry for one model is a dbt parse error. Add them to the existing "
                "entry with a `declarations` payload or a `schema_yml` edit"
            )
    return kept, notes


def _refuse_unseparated_raw_logs(view: Any, edits: list[PlanEdit]) -> None:
    """Refuse a plan that leaves two raw logs sharing a loads relation with no
    say on whose load is whose (#2112). Judged over the project as the plan
    leaves it, and only where the plan writes a file that declares one, so a
    plan elsewhere is not refused for a conflict it did not make."""

    import yaml

    from ..dbt_project import yaml_source_relations
    from ..raw_log import check_separation, document_raw_logs
    from . import declarations as declarations_mod

    documents: dict[str, dict[str, Any]] = {}
    for path, content in sorted(
        declarations_mod.post_change_files(view, edits).items()
    ):
        if path.endswith((".yml", ".yaml")):
            with contextlib.suppress(yaml.YAMLError):
                parsed = yaml.safe_load(content)
                if isinstance(parsed, dict):
                    documents[path] = parsed
    written = {edit.path for edit in edits if edit.kind is EditKind.SCHEMA_YML}
    if not any(
        True
        for path in written & documents.keys()
        for _log in document_raw_logs(documents[path], path)
    ):
        return
    relations = yaml_source_relations(documents.values())
    logs: dict[str, Any] = {}
    for path, parsed in documents.items():
        for log, _source, _table in document_raw_logs(parsed, path):
            if log.raw_log is not None and log.raw_log.loads is not None:
                log.loads_relation = relations.get(log.raw_log.loads.name)
            logs.setdefault(log.label, log)
    check_separation(logs.values())


def _refuse_repo_rooted_paths(
    engine: DexEngine, view: Any, edits: list[PlanEdit]
) -> None:
    """Refuse an edit path written from the repository root (#1668).

    Edit paths are relative to the dbt project directory. Where the project sits
    below the repository root, a path that starts with the project directory and
    names an existing project file once that prefix is removed is the same file
    addressed from the wrong place. Left to run, the declaration check reads the
    model's unedited SQL and refuses with a column error, which sends an agent to
    rewrite the SQL rather than the path. Runs before that check for that reason.
    """

    root = Path(engine.require_repo_root("locating the dbt project")).resolve()
    try:
        prefix = engine.project_dir().relative_to(root).as_posix()
    except ValueError:
        return
    if prefix == ".":
        return
    for edit in edits:
        # Normalized the way `contained_key` reads a key, so a backslash or a
        # leading `./` cannot hide the prefix.
        path = PurePosixPath(edit.path.replace("\\", "/")).as_posix()
        stripped = path.removeprefix(f"{prefix}/")
        if stripped != path and path not in view.files and stripped in view.files:
            raise PlanError(
                f"edit path '{edit.path}' is written from the repository root; "
                f"edit paths are relative to the dbt project directory {prefix}/, "
                f"so write it as '{stripped}'"
            )


def _declare(
    engine: DexEngine, edits: list[PlanEdit], declarations: list[Any] | None
) -> tuple[
    list[PlanEdit],
    list[str],
    dict[str, Any],
    Any,
    dict[str, Any] | None,
    dict[str, Any] | None,
    dict[str, Any] | None,
]:
    """Render the payload's declarations into ``edits``, draft what the cache
    already knows about each model, and warn where intent is missing.

    The undeclared-model warning runs even with no declarations at all: a plan
    that writes a model's SQL and says nothing about what it means is the gap this
    exists to close. It stays a warning, because dex declares its own output and
    does not police a model a human wrote.

    The third value is ``data.declarations``: per model the plan creates, edits
    or declares, its ``drafted``, ``declared`` and ``missing`` parts (see
    :mod:`.drafting`). The fifth is ``data.generated_tests`` (#1449): the
    switch's setting and each generated test the declarations give, rendered or
    not, or ``None`` where they give none. The sixth is ``data.monitors``
    (#1482): the vendor monitors the declarations give, or ``None`` where
    ``monitors.vendor`` is unset or nothing was declared. The seventh is
    ``data.pii_tags`` (#1487): the Elementary PII tags written on the models
    the plan writes, or ``None`` where none was owed.
    """

    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod

    parsed = declarations_mod.parse_declarations(declarations)
    if not _has_dbt_project(engine):
        if parsed:
            raise declarations_mod.DeclarationError(
                "declarations are rendered into a dbt project's model YAML, and no "
                "dbt project is the editable project here"
            )
        return edits, [], {}, None, None, None, None
    view = load_project(engine.project_dir())
    _refuse_repo_rooted_paths(engine, view, edits)

    warnings: list[str] = []
    generated: list[dict[str, Any]] = []
    render_tests = engine.config.declarations.render_tests
    monitor_rows: list[dict[str, Any]] = []
    monitor_gate = _monitor_gate(engine, edits) if parsed else None
    window_targets: list[tuple[str, str, str, str]] = []
    if parsed:
        cache = None
        cache_note: str | None = None
        filtered = any(d.population and d.population.filters for d in parsed)
        # An hour grain reads its time column's type from the cache (#1739).
        # A partitions the YAML already holds is checked too, so it counts.
        texts = declarations_mod.post_change_files(view, edits)
        hourly = any(
            (
                found := d.partitions
                or declarations_mod._retained_partitions(texts, d.model)
            )
            is not None
            and getattr(found.grain, "value", found.grain) == "hour"
            for d in parsed
        )
        # A date_format holds on text only, so its column's type is read too (#2052).
        formatted = any(declarations_mod.states_date_format(d, texts) for d in parsed)
        if filtered or hourly or formatted or monitor_gate is not None:
            from ..storage import CacheUnreadableError

            # An unreadable cache narrows the filter check to column names, and
            # leaves every dimension monitor unwritten (#1484); it never stops
            # the plan, and the narrowing is said out loud.
            try:
                cache = readable_cache(engine.store)
            except CacheUnreadableError:
                cache = None
                cache_note = "the exploration cache could not be read"
                if filtered:
                    warnings.append(
                        "the exploration cache could not be read, so population "
                        "filters were checked against their column names only"
                    )
        edits, rendered_warnings = declarations_mod.apply_declarations(
            parsed,
            view,
            edits,
            cache=cache,
            pii_overrides=pii_override_paths(engine.config.pii_overrides),
            render_tests=render_tests,
            generated=generated,
            dialect=_dialect(engine),
            monitors=monitor_gate,
            monitor_rows=monitor_rows,
            monitor_domains=(
                _monitor_domains(engine, view, edits, cache, cache_note)
                if monitor_gate is not None
                else None
            ),
            window_targets=window_targets,
        )
        warnings.extend(rendered_warnings)
        edits = _with_generated_macros(view, edits, generated)
    # The partition window (#1739): written into each model a declaration's
    # own `partitions` names, and every rewrite the plan carries, an agent's
    # included, held to the original branch and the full build.
    from . import partition_window

    edits, window_notes = partition_window.apply(
        view, edits, window_targets, _dialect(engine)
    )
    warnings.extend(window_notes)
    # A join is usually changed by editing the SQL alone (#1456): the models
    # the payload does not declare are checked for a test left stale too.
    stale, stale_notes = declarations_mod.stale_join_tests(
        view, edits, (d.model for d in parsed), _dialect(engine)
    )
    generated.extend(stale)
    warnings.extend(stale_notes)
    warnings.extend(
        declarations_mod.undeclared_model_warnings(
            edits, view, (d.model for d in parsed)
        )
    )
    drafts, draft_warnings = _draft(engine, view, edits, [d.model for d in parsed])
    warnings.extend(draft_warnings)
    edits, pii_metadata = _stamp_pii(engine, view, edits, warnings)
    edits = declarations_mod.keep_no_failures_on_personal_columns(view, edits)
    edits, tag_notes, pii_tags_report = _tag_pii(
        engine, view, edits, [d.model for d in parsed]
    )
    warnings.extend(tag_notes)
    return (
        edits,
        warnings,
        drafts,
        pii_metadata,
        _generated_report(render_tests, generated),
        (
            _monitors().report(monitor_gate, monitor_rows)
            if monitor_gate is not None
            else None
        ),
        pii_tags_report,
    )


def _tag_pii(
    engine: DexEngine, view: Any, edits: list[PlanEdit], declared: list[str]
) -> tuple[list[PlanEdit], list[str], dict[str, Any] | None]:
    """Tag the personal-data columns of the models the plan writes for
    Elementary's PII sampling rule (#1487), after the PII stamps so a mark the
    same plan writes is tagged too. Gated as the vendor monitors are: nothing
    where ``monitors.vendor`` is unset or the package is not installed."""

    from . import pii_tags

    if engine.config.monitors.vendor is None:
        return edits, [], None
    return pii_tags.tag(view, edits, _monitor_gate(engine, edits), declared)


def _monitors() -> Any:
    from . import monitors

    return monitors


def _monitor_gate(engine: DexEngine, edits: list[PlanEdit]) -> Any:
    """The vendor monitors' gate (#1482) for the project as ``edits`` leave
    it, or ``None`` where ``monitors.vendor`` is unset."""

    return _monitors().gate(
        engine.project_dir(),
        edits,
        engine.config.monitors.vendor,
        engine.config.dbt_prod_target,
    )


def _monitor_domains(
    engine: DexEngine,
    view: Any,
    edits: list[PlanEdit],
    cache: Any = None,
    note: str | None = None,
) -> Any:
    """What the exploration cache says about the domains of the columns a
    plan declares ``role: dimension`` (#1484): read, never measured. ``cache``
    is one the caller already read; ``pii_overrides`` are applied to it, so a
    column a human cleared is not held back as personal data."""

    from ..cache import mask_overridden
    from . import declarations as declarations_mod

    if cache is None and note is None:
        from ..storage import CacheUnreadableError

        try:
            cache = readable_cache(engine.store)
        except CacheUnreadableError:
            note = "the exploration cache could not be read"
    if cache is None and note is None:
        note = "there is no exploration cache yet"
    if cache is not None:
        cache = mask_overridden(
            cache.model_copy(deep=True),
            pii_override_paths(engine.config.pii_overrides),
        )
    files = declarations_mod.post_change_files(view, edits)
    prior = {path: source.content for path, source in view.files.items()}
    created = frozenset(
        Path(edit.path).stem.lower()
        for edit in edits
        if edit.kind is EditKind.MODEL_SQL
        and edit.op is EditOp.UPSERT
        and edit.path not in prior
    )
    return _monitors().Domains(
        cache=cache,
        files=files,
        model_paths=list(view.model_paths),
        dev_namespace=_dev_namespace(engine),
        manifest=getattr(view, "manifest", None),
        created=created,
        note=note,
    )


def _dialect(engine: DexEngine) -> str | None:
    """The connector a generated test would run on (#1451): the one this
    command was given, else the committed one."""

    return engine.connector or engine.config.connector


def _with_generated_macros(
    view: Any, edits: list[PlanEdit], generated: list[dict[str, Any]]
) -> list[PlanEdit]:
    """``edits`` plus a ``macro_sql`` edit for each shipped generic test a
    rendered generated test needs and neither the project nor the plan defines
    (#1452), so the plan dbt parses holds the test's definition and the diff
    shows it. A project's own copy, however it differs, is left alone:
    ``transform macro <name>`` reconciles it. A file already at the asset's
    path gains only the definitions it lacks. Where the plan leaves nowhere
    to write one dbt would read it from (#1912), the plan is refused naming
    ``macro-paths``: withholding it would store a test dbt cannot parse."""

    from .. import generated_tests as gt
    from . import scaffold as scaffold_mod

    macros = {kind.name: kind.macro for kind in gt.kinds() if kind.macro}
    needed = sorted(
        {
            macros[row["test"]]
            for row in generated
            if row["status"] in ("added", "already_listed") and row["test"] in macros
        }
    )
    out = list(edits)
    for name in needed:
        if not scaffold_mod.defines_test(view, out, name):
            out, withheld = scaffold_mod.with_shipped_test(view, out, name)
            if withheld is not None:
                raise scaffold_mod.ScaffoldError(
                    f"cannot write the shipped macro `{name}`: {withheld}; "
                    "settle `macro-paths` first, then plan this change again"
                )
    return out


def _generated_report(
    render_tests: bool | list[str], generated: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """``data.generated_tests`` (#1449): what ``declarations.render_tests``
    says, and every generated test the plan's declarations give, each with its
    cadence tag and claim and whether it rendered. ``None`` where they give
    none, so a plan with nothing to say about generated tests carries no key."""

    if not generated:
        return None
    counts: dict[str, int] = {}
    for row in generated:
        counts[row["status"]] = counts.get(row["status"], 0) + 1
    return {
        "render_tests": render_tests,
        "counts": counts,
        "tests": generated,
    }


def _price_generated_tests(
    engine: DexEngine, result: PlanResult, edits: list[PlanEdit]
) -> None:
    """What each generated test the plan leaves in the YAML costs per
    production run (#1462), from production's catalog sizes, folded onto a
    plan that is already stored. Total for the reason row attribution is: the
    estimate is commentary on the plan, so a defect in it is a warning naming
    the exception type and never a plan that fails to exist."""

    from .test_cost import price

    try:
        result.warnings.extend(price(engine, result.generated_tests, edits=edits))
    except Exception as exc:
        result.warnings.append(
            "could not estimate what the generated tests cost per production run "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )


def _stamp_pii(
    engine: DexEngine, view: Any, edits: list[PlanEdit], warnings: list[str]
) -> tuple[list[PlanEdit], dict[str, Any] | None]:
    """Carry each flagged input's PII stamp onto the models the plan creates
    (#1100), and report what was stamped, kept or left for a person.

    Runs after the declarations render, so a stamp lands in the same YAML entry
    a declaration wrote, and reads the cache with ``pii_overrides`` applied.
    """

    from . import pii_stamps

    if not any(e.kind is EditKind.MODEL_SQL and e.op is EditOp.UPSERT for e in edits):
        return edits, None
    inputs = _drafting_inputs(engine, view)
    stamped, notes, report = pii_stamps.stamp(
        edits,
        view,
        cache=inputs["cache"],
        pii_overrides=pii_override_paths(engine.config.pii_overrides),
        dialect=inputs["dialect"],
        vars=inputs["vars"],
        manifest=None if inputs["manifest_stale"] else inputs["manifest"],
    )
    warnings.extend(notes)
    return stamped, report


def _draft(
    engine: DexEngine, view: Any, edits: list[PlanEdit], declared: list[str]
) -> tuple[dict[str, Any], list[str]]:
    """The measured half of each touched model's declaration, from the cache.

    Free on every connector: it reads the post-change project and the stored
    cache and opens nothing. Total for the same reason row attribution is: the
    draft is commentary on a plan, so a defect in it is a warning naming the
    exception rather than a plan that fails to exist.
    """

    from ..model_versions import cached_version_map, label_for_file
    from . import declarations as declarations_mod
    from . import drafting

    files = declarations_mod.post_change_files(view, edits)
    versions = cached_version_map(files, view.model_paths)
    models = set(declared)
    for edit in edits:
        if (
            edit.kind is EditKind.MODEL_SQL
            and edit.op is EditOp.UPSERT
            and edit.path.endswith(".sql")
        ):
            # A version's file is drafted under the version's label (#895).
            models.add(label_for_file(edit.path, versions) or Path(edit.path).stem)
    if not models:
        return {}, []

    try:
        documented = declarations_mod.package_documented_overrides(view, files, models)
        return drafting.draft(
            models,
            files,
            view.model_paths,
            **{
                **_drafting_inputs(engine, view),
                # Package models are enabled or disabled by the project file as
                # the plan leaves it.
                "packaged": _package_lookup(view, files.get("dbt_project.yml")),
            },
            index=lambda: _post_change_index(view, edits),
            key_facts=lambda: _post_change_key_facts(view, edits),
            prior={path: source.content for path, source in view.files.items()},
            package_documented={
                name: {"package": o.package, "package_entry": o.package_entry}
                for name, o in documented.items()
            },
        )
    except Exception as exc:
        return {}, [
            f"could not draft the declarations of this plan's models "
            f"({type(exc).__name__}: {exc}); the plan itself is unaffected"
        ]


def _drafting_inputs(engine: DexEngine, view: Any) -> dict[str, Any]:
    """What :func:`drafting.draft` reads besides the project: the cache, with
    ``pii_overrides`` applied, and the settings it drafts under. Opens nothing."""

    from ..adapters import get_dialect
    from ..cache import mask_overridden
    from ..explore.cumulative import cumulative_columns
    from ..storage import CacheUnreadableError

    note = None
    try:
        cache = readable_cache(engine.store)
    except CacheUnreadableError:
        cache, note = None, "the exploration cache could not be read"
    if cache is None and note is None:
        note = "there is no exploration cache yet; run `explore map` first"
    if cache is not None:
        cache = mask_overridden(cache, pii_override_paths(engine.config.pii_overrides))
    manifest = getattr(view, "manifest", None)
    manifest_stale = True
    if manifest is not None:
        try:
            from ..dbt_project import manifest_freshness

            manifest_stale = manifest_freshness(view).get("stale") is not False
        except Exception:
            manifest_stale = True
    return {
        "cache": cache,
        "dialect": get_dialect(engine.connector or engine.config.connector),
        "vars": view.vars,
        "domain_cap": engine.config.profile_value_domain_cap,
        "cumulative": {
            dataset.identifier: cumulative_columns(dataset.data_quality)
            for dataset in (cache.datasets if cache is not None else [])
        },
        "cache_note": note,
        "dev_namespace": _dev_namespace(engine),
        "packaged": _package_lookup(view),
        "manifest": manifest,
        "manifest_stale": manifest_stale,
    }


def _package_lookup(
    view: Any, project_yml: str | None = None
) -> Callable[[str], str | None]:
    """The installed package that builds a name, for a drafted ``references``
    whose parent the project itself does not define (#1155). Read from the
    repository on first use and remembered per name; opens nothing.

    ``project_yml`` is the project's ``dbt_project.yml`` as a plan leaves it,
    which decides whether a package model is enabled; without one, the file as
    it stands."""

    from .package_targets import find_package_target

    current = view.files.get("dbt_project.yml")
    text = (
        project_yml
        if project_yml is not None
        else (current.content if current is not None else None)
    )
    seen: dict[str, str | None] = {}
    targets: dict[str, Any] = {}

    def lookup(name: str) -> str | None:
        """The package that builds ``name``, or ``None``; remembered per name."""
        if name not in seen:
            found = find_package_target(
                view.root, name, project_yml=text, manifest=view.manifest
            )
            targets[name] = found if found is not None and found.enabled else None
            seen[name] = targets[name].package if targets[name] is not None else None
        return seen[name]

    def get_target(name: str) -> Any:
        """the target node of an installed package called ``name``."""
        lookup(name)
        return targets.get(name)

    lookup.target = get_target  # type: ignore[attr-defined]
    return lookup


def _dev_namespace(engine: DexEngine) -> str | None:
    """The dev namespace a plain `explore profile` cannot read (#893), read from
    the config alone so drafting still opens nothing."""

    from ..connect import dev_namespace_outside_allowlist

    connector = engine.connector or engine.config.connector
    if not connector:
        return None
    return dev_namespace_outside_allowlist(
        connector, getattr(engine.config, connector, None), engine.scopes
    )


def _post_change_index(view: Any, edits: list[PlanEdit]) -> Any:
    """The reference index of the project as it reads once ``edits`` land.

    Installed packages are scanned too, so a declared parent that is a package
    model has its ``ref()`` lineage read (#1155); the project queries drafting
    asks (precedent's readers) leave package files out on their own.
    """

    from ..references import ReferenceIndex
    from .propagate import _project_after_edits

    return ReferenceIndex(_project_after_edits(view, edits))


def _post_change_key_facts(view: Any, edits: list[PlanEdit]) -> Any:
    """The keys and joins the project states once ``edits`` land: its YAML as
    the plan leaves it, and the compiled manifest for an installed package's
    tests (#1228)."""

    from .population_inference import facts_for
    from .propagate import _project_after_edits

    return facts_for(_project_after_edits(view, edits), view.manifest)


def _plan_decisions(
    engine: DexEngine, edits: list[PlanEdit], declarations: list[Any] | None
) -> list[dict[str, Any]] | None:
    """Every assumption declared on the models this plan touches, post-change.

    ``None`` where no dbt project resolves, which is a different answer from an
    empty list: an empty list says the touched models declare no assumption.
    """

    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod

    if not _has_dbt_project(engine):
        return None
    view = load_project(engine.project_dir())
    declared = [
        entry.get("model")
        for entry in declarations or []
        if isinstance(entry, dict) and isinstance(entry.get("model"), str)
    ]
    return declarations_mod.decisions(
        declarations_mod.post_change_files(view, edits),
        declarations_mod.touched_models(edits, declared),
    )


def _offer_refactor_comparison(
    engine: DexEngine, result: PlanResult, edits: list[PlanEdit]
) -> None:
    """Name the comparison a plan that rewrites a model can ask for (#856, #1049).

    Reads the plan, the tree and row attribution's report, and nothing else.
    Planning stores the change and offers this; it never scans for it.

    Each model carries what static row attribution could say about it, because
    that is what decides whether the comparison is the only evidence a refactor
    kept its results: ``unattributed`` (a change dex could not isolate, such as
    macro-generated SQL), ``unmeasured`` (attributable, not yet counted, as on a
    metered connector without ``--attribute-rows``), ``none`` (nothing that can
    move rows changed, so a value change is invisible to attribution) or
    ``attributed`` (every row-moving change was measured). Counts are not
    values, so even ``attributed`` leaves the comparison worth running; it is
    *recommended* before apply wherever attribution established nothing.

    The offer is recorded on the stored plan too, so ``transform apply`` and a
    ``--for-plan`` build can report whether each rewrite was compared.
    """

    from .global_edits import COMPARE_GLOBAL_KINDS
    from .refactor_compare import (
        BlockedInput,
        _blocked_key,
        _blocked_parents,
        edited_existing_models,
        repair_first,
    )

    try:
        project = engine.project_dir()
        models = edited_existing_models(edits, project)
    except (OSError, ValueError, DexError):
        # A format with no dbt project has nothing this command could compile.
        return
    # A partition window rewrite (#1739) is held by the plan check, not by a
    # comparison: compare compiles the model with `is_incremental()` false, so
    # it never sees the branch the rewrite changes, and none is owed.
    from . import partition_window

    held = partition_window.held_by_construction(project, edits)
    if held:
        models = [m for m in models if m not in held]
        result.notes.append(
            f"{', '.join(sorted(held))}: the partition window rewrite is held by "
            "the plan check (the fallback is the original branch verbatim and "
            "the full build is unchanged), not by `transform compare`, which "
            "compiles the model with is_incremental() false and never sees the "
            "branch; its unit tests are the behaviour evidence"
        )
    if not models or not result.plan_id:
        return
    ordered = sorted(models)
    touched = {
        Path(edit.path).stem for edit in edits if edit.kind == EditKind.MODEL_SQL
    }
    per_model = []
    blocked_all: list[BlockedInput] = []
    for model in ordered:
        static = _static_attribution(_attribution_for(result.row_attribution, model))
        entry: dict[str, Any] = {
            "model": model,
            "static_attribution": static,
            "command": (
                f"transform compare {result.plan_id} --model {shlex.quote(model)}"
            ),
        }
        # Free: the latest run results and the manifest beside them (#1114).
        # Judged with nothing excluded, so a repair this plan carries still
        # names the input it repairs.
        with contextlib.suppress(Exception):
            blocked = _blocked_parents(project, model, set())
            if blocked:
                blocked_all.extend(blocked)
                entry["blocked_inputs"] = [
                    {
                        "model": b.model,
                        "status": b.status,
                        "owner": "package" if b.package else "project",
                        **({"package": b.package} if b.package else {}),
                        # The command that drafts the repair, so the offer
                        # names one rather than a key a plan never emits (#1229).
                        **(
                            {"repair": f"dex transform repair {b.model}"}
                            if b.package and b.status != "skipped"
                            else {}
                        ),
                    }
                    for b in blocked
                ]
        per_model.append(entry)
    recommended = any(m["static_attribution"] != "attributed" for m in per_model)
    blocked_names = sorted({b.model for b in blocked_all})
    # A plan that edits a blocked input, or the project, packages or a macro
    # while one is blocked, carries the repair beside the rewrite: its baseline
    # is the failed build, so its comparison can never be usable (#1114).
    mixed = sorted(
        {b.model for b in blocked_all if model_name(b.model) in touched}
        | (
            set(blocked_names)
            if blocked_all and any(edit.kind in COMPARE_GLOBAL_KINDS for edit in edits)
            else set()
        )
    )
    why = (
        "static row attribution did not establish that "
        + ("this rewrite keeps" if len(ordered) == 1 else "these rewrites keep")
        + " the model's results; if the change is meant to keep them, compare "
        "before `transform apply`"
        if recommended
        else "row counts were attributed, values were not; if the change is "
        "meant to keep the model's results, compare before `transform apply`"
    )
    if blocked_all:
        unique = sorted(set(blocked_all), key=_blocked_key)
        why = (
            "the baseline does not build: the last attempt left "
            + ", ".join(f"{b.model} ({b.status})" for b in unique)
            + ", so a comparison now is `not_checked`. "
            + repair_first(unique)
            + " Keep this plan unapplied until it is compared: applying it "
            "discards the baseline. " + why[0].upper() + why[1:]
        )
    from .expected_change import ACCEPTED_SHAPE

    offer: dict[str, Any] = {
        "plan_id": result.plan_id,
        "recommended_before_apply": recommended,
        "baseline_ready": not blocked_all,
        "why": why,
        "per_model": per_model,
        "models": ordered,
        "command": (
            f"transform compare {result.plan_id} --model {shlex.quote(ordered[0])} "
            "[--map old=new] [--key column] [--expect-file <expected-change.json>]"
        ),
        # A change meant to alter results is compared too, against what it
        # is meant to change, rather than skipped (#1157).
        "intended_change": (
            "if the plan is meant to change rows, compare with --expect, stating "
            "which rows may be added and removed, which columns may change, and "
            '"key": "unchanged" (or "any" when the key may stop being unique): '
            + ACCEPTED_SHAPE
        ),
    }
    if mixed:
        offer["mixed_with_repair"] = mixed
        result.warnings.append(
            "this plan both repairs "
            + ", ".join(mixed)
            + ", which the last build failed on, and rewrites "
            + ", ".join(ordered)
            + "; its comparison can only read that failed build, so it cannot "
            "show the rewrite keeps its results. Put the repair in its own plan, "
            "apply and build it, then plan the rewrite and compare it before "
            "applying"
        )
    result.refactor_comparison_offer = offer
    _record_refactor_models(engine, result.plan_id, per_model)


def _static_attribution(entries: list[dict[str, Any]]) -> str:
    """What row attribution established for one model, in one word."""

    changes = [c for entry in entries for c in entry.get("changes") or []]
    if not changes:
        return "none"
    # Only `unattributable` is a change dex cannot isolate. A change it named
    # and did not count (opt-in on a billed connector, a cap, a failed count)
    # is attributable and unmeasured, which a re-plan with `--attribute-rows`
    # can settle and a comparison is not the only evidence for.
    if any(c.get("kind") == "unattributable" for c in changes):
        return "unattributed"
    if any(
        not c.get("attributed", True)
        or (c.get("rows") is None and c.get("delta") is None)
        for c in changes
    ):
        return "unmeasured"
    return "attributed"


def _record_refactor_models(
    engine: DexEngine, plan_id: str, per_model: list[dict[str, Any]]
) -> None:
    """Remember which models the offer named, on the stored plan.

    Best-effort by design: the plan is stored and the offer is in the payload
    either way, and a store that cannot be rewritten loses only the later
    "was this compared" report, which then says it does not know.
    """

    with contextlib.suppress(Exception):
        store = engine.require_full_store("recording a refactor offer")
        stored = store.load_plan(plan_id)
        stored.refactor_models = {
            m["model"]: m["static_attribution"] for m in per_model
        }
        stored.refactor_baseline_ready = {
            m["model"]: not m.get("blocked_inputs") for m in per_model
        }
        store.save_plan(stored)


def refactor_comparison_states(stored: Any) -> list[dict[str, Any]] | None:
    """Per model a plan rewrote, its recorded comparison or ``not_compared``.

    ``None`` when the plan recorded no rewritten model, which is both "this plan
    rewrote nothing" and a plan stored before the field existed.
    """

    models = getattr(stored, "refactor_models", None) or {}
    recorded = getattr(stored, "comparisons", None) or {}
    ready = getattr(stored, "refactor_baseline_ready", None) or {}
    if not models and not recorded:
        return None
    states = []
    # A comparison of a model downstream of the rewrite (the contract the
    # request keeps) is reported too, beside the rewritten models themselves.
    for model in sorted(set(models) | set(recorded)):
        verdict = recorded.get(model)
        state: dict[str, Any] = {"model": model}
        if model in models:
            state["static_attribution"] = models[model]
            if model in ready:
                state["baseline_ready"] = ready[model]
        if verdict:
            state.update(
                status=verdict.get("status"),
                reason_code=verdict.get("reason_code"),
                compared_at=verdict.get("compared_at"),
            )
            if verdict.get("inputs_built_by"):
                state["inputs_built_by"] = verdict["inputs_built_by"]
        else:
            state["status"] = "not_compared"
        states.append(state)
    return states


def _attribute_rows(
    engine: DexEngine,
    result: PlanResult,
    edits: list[PlanEdit],
    *,
    requested: bool | None,
) -> None:
    """Fold the row-population report onto a plan that is already stored.

    Deliberately total: an edit that cannot move rows, a project dex cannot read,
    a warehouse it cannot reach, all return quietly, because the plan is the
    command's product and this is commentary on it. The one thing that does
    propagate is the priced ask on a metered connector, which rides back on the
    result beside the plan rather than replacing it.

    The broad ``except`` is the backstop behind that: the plan is stored by the
    time this runs, so a defect in the analysis must not turn a successful plan
    into an error envelope the caller cannot read a plan id out of. It names the
    exception type rather than swallowing it, so a bug still surfaces.

    A cost-guard refusal is deliberately **not** caught. An over-ceiling estimate
    and a missing ceiling are the two things confirmation cannot override, and a
    backstop that downgraded either to a warning would leave the guard reporting
    a number that did not bind, which is the failure mode the whole gate exists
    to prevent.
    """

    from ..guards.cost_guard import CostGuardError
    from .row_attribution import attribute

    diagnosis = _diagnose_conversions(engine, result, edits, requested=requested)
    try:
        outcome = attribute(
            engine,
            edits,
            requested=requested,
            extra=diagnosis.probes() if diagnosis is not None else None,
        )
    except CostGuardError:
        raise
    except Exception as exc:
        # The exception's type and not its words: a warehouse's message can
        # quote a value from the data (#861).
        result.warnings.append(
            "could not analyse this edit's effect on the row population "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )
        _settle_conversions(engine, result, diagnosis)
        return
    result.warnings.extend(outcome.warnings)
    _settle_conversions(engine, result, diagnosis)
    if outcome.pending is not None:
        result.pending_confirmation = outcome.pending
    if outcome.adapter is not None:
        command_args.stamp_spend(result, outcome.adapter)
    if not outcome:
        return

    result.row_attribution = [model.model_dump(mode="json") for model in outcome.models]


def _diagnose_conversions(
    engine: DexEngine,
    result: PlanResult,
    edits: list[PlanEdit],
    *,
    requested: bool | None,
) -> Any:
    """The identifier conversions this plan adds, with the statements that
    would measure them (#861), or None where there is no dbt project to read.

    Total for the same reason row attribution is: the plan is already stored.
    """

    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod
    from .identifier_conversion import diagnose

    if not _has_dbt_project(engine):
        return None
    try:
        view = load_project(engine.project_dir())
        return diagnose(
            engine,
            edits,
            requested=requested,
            view=view,
            post_change=declarations_mod.post_change_files(view, edits),
        )
    except Exception as exc:
        result.warnings.append(
            "could not look for identifier conversions in this edit "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )
        return None


def _settle_conversions(engine: DexEngine, result: PlanResult, diagnosis: Any) -> None:
    """Read the conversions' counts back, report them, and remember the verdicts
    on the stored plan so a `--for-plan` build can carry them forward."""

    if diagnosis is None or not diagnosis.entries:
        return
    try:
        records = diagnosis.settle()
    except Exception as exc:
        # The plan is stored; a defect here must not turn it into an error.
        result.warnings.append(
            "could not read back the identifier conversions' counts "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )
        return
    result.identifier_conversions = [
        record.model_dump(mode="json", exclude_none=True) for record in records
    ]
    result.warnings.extend(diagnosis.warnings)
    per_model: dict[str, list[dict[str, Any]]] = {}
    for record in records:
        per_model.setdefault(record.model, []).append(
            {
                key: value
                for key, value in (
                    ("column", record.column),
                    ("authored", record.authored),
                    ("status", record.status),
                    ("reason_code", record.reason_code),
                )
                if value is not None
            }
        )
    with contextlib.suppress(Exception):
        store = engine.require_full_store("recording identifier conversions")
        stored = store.load_plan(result.plan_id)
        stored.identifier_conversions = per_model
        store.save_plan(stored)


def _report_change_scope(
    engine: DexEngine, result: PlanResult, edits: list[PlanEdit]
) -> None:
    """Say what the plan changes about each model it rewrites beyond what an
    assumption records (#1115): which populations move and which stay, and
    which outputs are removed, retyped, re-aggregated or re-NULLed; and which
    unit tests, data tests and singular tests the plan removes (#1420).

    Static and free: both versions are rendered and read, nothing runs. The plan
    is already stored, so a defect here is a warning and never an error.
    """

    from ..adapters import get_dialect
    from ..dbt_project import load as load_project
    from . import change_scope

    if not _has_dbt_project(engine):
        return
    try:
        view = load_project(engine.project_dir())
        rewrites = [
            (edit.path, view.files[edit.path].content, edit.new_content)
            for edit in edits
            if edit.kind is EditKind.MODEL_SQL
            and edit.op is EditOp.UPSERT
            and edit.new_content is not None
            and edit.path in view.files
        ]
        earlier, against, parents = _redrive_baselines(engine, view, edits, result)
        rewrites.extend(earlier)
        report = (
            change_scope.analyze(
                rewrites,
                result.decisions or [],
                get_dialect(engine.connector or engine.config.connector),
                view.vars,
                parents=parents,
                against=against,
            )
            if rewrites
            else None
        )
    except Exception as exc:
        result.warnings.append(
            "could not read what this plan changes beside its request "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )
        return
    # Tests the plan removes (#1420), whether or not it rewrites a model; a
    # defect here drops only this list, never the models' report.
    try:
        removed = change_scope.removed_tests(view, edits)
    except Exception as exc:
        removed = []
        result.warnings.append(
            "could not read which tests this plan removes "
            f"({type(exc).__name__}); the plan itself is unaffected"
        )
    if removed:
        report = {**(report or {}), "removed_tests": removed}
    if report is None:
        return
    with contextlib.suppress(Exception):
        downstream = change_scope.downstream(report, view, edits)
        if downstream:
            report["downstream"] = downstream
    result.change_scope = report
    result.warnings.extend(change_scope.warnings(report))
    per_model = change_scope.stored_form(report)
    if not per_model:
        return
    with contextlib.suppress(Exception):
        store = engine.require_full_store("recording a plan's change scope")
        stored = store.load_plan(result.plan_id)
        stored.change_scope = per_model
        store.save_plan(stored)


def _redrive_baselines(
    engine: DexEngine, view: Any, edits: list[PlanEdit], result: PlanResult
) -> tuple[list[tuple[str, str, str]], dict[str, str], dict[str, Any]]:
    """What re-driving is judged against (#1228): for a model only an earlier
    unapplied plan wrote, that plan's SQL as the prior version; and for every
    model this plan writes, its declared ``population.parent`` before (on disk,
    or in that earlier plan) and after. Never raises."""

    from . import declarations as declarations_mod
    from .contradictions import _declared_parent
    from .drafting import read_declared

    earlier: list[tuple[str, str, str]] = []
    against: dict[str, str] = {}
    parents: dict[str, Any] = {}
    written = [
        edit
        for edit in edits
        if edit.kind is EditKind.MODEL_SQL
        and edit.op is EditOp.UPSERT
        and edit.new_content is not None
        and edit.path.endswith(".sql")
    ]
    before_files = {path: source.content for path, source in view.files.items()}
    after_files = declarations_mod.post_change_files(view, edits)
    # A declaration-only edit can remove or replace a parent with the SQL left
    # as it is; that model is judged on its unchanged SQL and its parents.
    sql_written = {edit.path for edit in written}
    for name in _yaml_models(edits):
        path = declarations_mod.model_sql_path(before_files, view.model_paths, name)
        if path is None or path in sql_written:
            continue
        moved = (
            _declared_parent(read_declared(before_files, name)),
            _declared_parent(read_declared(after_files, name)),
        )
        if moved[0] is not None and (moved[1] or "").lower() != moved[0].lower():
            earlier.append((path, before_files[path], before_files[path]))
            parents[path] = moved
    if not written:
        return earlier, against, parents
    previous = _earlier_plans(engine, result.plan_id)
    for edit in written:
        model = Path(edit.path).stem
        baseline_files = before_files
        if edit.path not in view.files:
            plan = next(
                (
                    p
                    for p in previous
                    if any(
                        e.path == edit.path
                        and e.op is EditOp.UPSERT
                        and e.new_content is not None
                        for e in p.edits
                    )
                ),
                None,
            )
            if plan is None:
                continue
            prior_sql = next(
                e.new_content
                for e in plan.edits
                if e.path == edit.path and e.new_content is not None
            )
            earlier.append((edit.path, prior_sql, edit.new_content or ""))
            against[edit.path] = "earlier_plan"
            baseline_files = declarations_mod.post_change_files(view, list(plan.edits))
        parents[edit.path] = (
            _declared_parent(read_declared(baseline_files, model)),
            _declared_parent(read_declared(after_files, model)),
        )
    return earlier, against, parents


def _yaml_models(edits: list[PlanEdit]) -> set[str]:
    """The model names the plan's YAML edits carry an entry for."""

    import yaml

    names: set[str] = set()
    for edit in edits:
        if edit.kind is not EditKind.SCHEMA_YML or edit.new_content is None:
            continue
        with contextlib.suppress(yaml.YAMLError):
            parsed = yaml.safe_load(edit.new_content)
            if not isinstance(parsed, dict):
                continue
            for entry in parsed.get("models") or []:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                    names.add(entry["name"])
    return names


def _earlier_plans(engine: DexEngine, plan_id: str | None) -> list[Any]:
    """The stored unapplied plans other than ``plan_id``, newest first."""

    with contextlib.suppress(Exception):
        store = engine.require_full_store("reading earlier plans")
        return [
            plan
            for plan in store.list_plans()
            if plan.plan_id != plan_id and plan.applied_at is None
        ]
    return []


def _contradiction_warnings(result: PlanResult) -> None:
    """Say each contradiction the draft found, once row attribution has run.

    Rendered here rather than in the draft so a population contradiction can
    cite attribution's own measurement of the predicate that left, or its reason
    for not measuring, without a second measuring path. A model with nothing
    contradicted carries an empty list, and a new model carries no key at all.
    """

    from .contradictions import pair_rows, warnings

    for model, entry in sorted((result.declarations or {}).items()):
        found = entry.get("contradictions")
        if not found:
            continue
        pair_rows(found, _attribution_for(result.row_attribution, model))
        rendered = warnings(model, found)
        for item in found:
            item.pop("row_reason", None)
        result.warnings.extend(rendered)


def _attribution_for(
    attribution: list[dict[str, Any]] | None, model: str
) -> list[dict[str, Any]]:
    return [r for r in attribution or [] if Path(r.get("path", "")).stem == model]


def cmd_plan(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        edits, declarations, toggle = plan_payload(getattr(args, "edits_file", None))
        result = plan(
            engine,
            getattr(args, "argument", None) or "",
            edits=edits,
            declarations=declarations,
            scaffold=getattr(args, "scaffold", None),
            attribute_rows=getattr(args, "attribute_rows", None),
            toggle=toggle,
            no_parse=bool(getattr(args, "no_parse", False)),
        )
        hints = plan_hint(result) if result.plan_id else None
        return to_envelope(result, hints=hints)
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)


def rename(
    engine: DexEngine,
    kind: str,
    old: str,
    new: str,
    *,
    edits_file: str | None = None,
) -> PropagationResult:
    """``transform rename``: every edit the rename needs, as one plan.

    Routed through :func:`plan` rather than straight to the plan store, so a
    generated plan passes exactly the gates a hand-authored one does: containment,
    structural validation, the profiles secret guard, the dangling-reference guard
    on the delete half of a model rename, and dbt's own parser where it owns the
    shape. A generated edit is not more trustworthy than an authored one; it is
    only faster to produce.

    Row attribution is off. A rename changes what a column is called and not which
    rows a model returns, so measuring it would put a warehouse scan and a cost
    handshake in front of a change that is free and repo-only.
    """

    return _propagate(
        engine, kind, old, new, extra_edits=edits_from_payload(edits_file)
    )


def remove(
    engine: DexEngine, kind: str, name: str, *, edits_file: str | None = None
) -> PropagationResult:
    """``transform remove``: the definition removed, and the reads verified gone.

    dex authors the removal of the *definition* and refuses while any read of it
    survives, naming each. It never rewrites a read: `{% if var('flag') %}` can be
    dropped or unguarded and only the caller knows which, and `{{ var('x') }}` in
    an expression has no value dex may invent.

    ``edits_file`` is how the caller supplies those read edits. They are validated
    and stored in this same plan, so the removal stays atomic without dex guessing
    at semantics.

    A ``retirement`` key in that payload states which behavior survives (#858).
    Dex never chooses it; see :mod:`.retirement`.
    """

    edits, raw = removal_payload(edits_file)
    if raw is None:
        return _propagate(engine, kind, name, None, extra_edits=edits)
    if kind != "var":
        raise ValueError(
            f"a retirement contract states which behavior survives a flag, so it "
            f"applies to `transform remove var`, not to a {kind}"
        )
    return _retire(engine, name, edits, raw)


def _retire(
    engine: DexEngine, name: str, edits: list[PlanEdit], raw: Any
) -> PropagationResult:
    """Remove a flag under a stated outcome, and hold the proposal to it."""

    from ..dbt_project import load as load_project
    from . import retirement as retirement_mod

    contract = retirement_mod.parse_contract(raw)
    project = engine.project_dir()
    view = load_project(project)
    scope = retirement_mod.package_scope(view, Path(project), name)
    scoped = contract.scope == "authored"
    discovery = None
    if scoped:
        # Judged before anything is stored: a scoped contract is admitted only
        # where the full check cannot run, and only over models it can hold
        # to what the author wrote (#1086).
        discovery = {
            "scope": "authored",
            **retirement_mod.discovery_report(view, Path(project), name, edits),
        }
    stated = retirement_mod.stored_form(name, contract, discovery)
    # Checked before the scope is validated, so repeating a finished scoped
    # retirement is the same no-op as a full one: the metrics it removed are
    # gone by then, and the scan may have become complete. A dynamic read
    # keeps it from being recognised unless an applied plan already retired
    # this flag: without that evidence the dynamic read may be the one reader
    # left, and the request goes on to be checked.
    retired_by = _retired_before(engine, name)
    if retirement_mod.is_already_complete(
        view, name, edits, allow_dynamic=scoped and retired_by is not None
    ):
        # A build answers for a contract only through the plan that carries it,
        # so the plan that retired the flag is named for the check to run on.
        verify = (
            f"`transform build --target dev --verify --for-plan {retired_by}`"
            if retired_by
            else "`transform build --target dev --verify` and `explore profile`"
        )
        return PropagationResult(
            change=f"{name} already removed",
            kind="var",
            retirement={
                "status": "already_complete",
                "contract": stated,
                "package_scope": scope,
                **({"discovery": discovery} if discovery is not None else {}),
                **({"retired_by_plan": retired_by} if retired_by else {}),
            },
            notes=[
                f"nothing in this project reads or defines '{name}' and this "
                "payload changes no file, so no plan was stored. To check the "
                f"outputs the contract names, run {verify}"
            ],
            decisions=retirement_mod.decisions(stated),
        )
    if discovery is not None:
        retirement_mod.validate_scope(view, edits, contract, discovery)
    result = _propagate(
        engine,
        "var",
        name,
        None,
        extra_edits=edits,
        retirement=True,
        scoped=scoped,
        intent=(
            f"{contract.behavior} var {name}, keeping the behavior of "
            f"{contract.retained_value!r}"
        ),
    )
    store = engine.require_full_store("recording a retirement contract")
    stored = store.load_plan(result.plan_id)
    stored.retirement = stated
    store.save_plan(stored)
    analysis = retirement_mod.analyze(
        engine, stored, Path(project), view, contract, name
    )
    if (analysis.get("column_reads") or {}).get("coverage") == "partial":
        # Carried on the plan so a build for it keeps the unread files among its
        # unchecked obligations (#1172).
        stated = {**stated, "column_reads": analysis["column_reads"]}
        stored.retirement = stated
        store.save_plan(stored)
    result.retirement = {
        **analysis,
        "contract": stated,
        "package_scope": scope,
        **({"discovery": discovery} if discovery is not None else {}),
    }
    # First: these answer what this command was asked, and the plan's own notes
    # about undeclared models would otherwise bury them.
    result.warnings[:0] = [
        *(
            retirement_mod.scope_warnings(name, contract, discovery)
            if discovery is not None
            else []
        ),
        *retirement_mod.plan_warnings(name, analysis),
        *retirement_mod.package_warnings(name, scope),
    ]
    result.decisions = [
        *(result.decisions or []),
        *retirement_mod.decisions(stated),
    ]
    return result


def _retired_before(engine: DexEngine, name: str) -> str | None:
    """The latest applied plan carrying a retirement contract for ``name``."""

    store = engine.store
    if store is None or not hasattr(store, "list_plans"):
        return None
    try:
        plans = store.list_plans()
    except Exception:
        return None
    applied = [
        plan
        for plan in plans
        if plan.applied_at is not None
        and (plan.retirement or {}).get("variable") == name
    ]
    if not applied:
        return None
    return str(max(applied, key=lambda plan: plan.applied_at or "").plan_id)


def _propagate(
    engine: DexEngine,
    kind: str,
    old: str,
    new: str | None,
    *,
    extra_edits: list[PlanEdit],
    retirement: bool = False,
    scoped: bool = False,
    intent: str | None = None,
) -> PropagationResult:
    from ..dbt_project import load as load_project
    from .propagate import propagate

    project = engine.project_dir()
    outcome = propagate(
        load_project(project),
        project,
        kind,
        old,
        new,
        extra_edits=extra_edits,
        retirement=retirement,
        scoped=scoped,
    )
    planned = plan(
        engine, intent or outcome.intent, edits=outcome.edits, attribute_rows=False
    )
    return PropagationResult(
        change=f"{old} -> {new}" if new else f"{old} removed",
        kind=kind,
        sites=outcome.sites,
        plan_id=planned.plan_id,
        intent=planned.intent,
        paths=planned.paths,
        plan_path=planned.plan_path,
        diffs=planned.diffs,
        warnings=planned.warnings,
        notes=outcome.notes,
        decisions=planned.decisions,
        refactor_comparison_offer=planned.refactor_comparison_offer,
        orchestration=planned.orchestration,
    )


def cmd_rename(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        result = rename(
            engine,
            args.kind,
            args.old,
            args.new,
            edits_file=getattr(args, "edits_file", None),
        )
        return to_envelope(result, hints=plan_hint(result))
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)


def cmd_remove(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        result = remove(
            engine, args.kind, args.name, edits_file=getattr(args, "edits_file", None)
        )
        if not result.plan_id:
            return to_envelope(result)
        return to_envelope(result, hints=plan_hint(result))
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)


def place(
    engine: DexEngine,
    column: str,
    targets: list[str],
    expression: str,
    *,
    explain: bool = False,
) -> PlacementResult:
    """``transform place``: where a shared derived column belongs, and why.

    ``explain`` answers the question and stores nothing, which is what makes the
    proposal something a caller can take up cheaply. The reasoning is identical
    either way: the plan is the same answer with the edits attached.

    Placement is asked of the project format where one is configured, the way
    ``maintain reconcile`` asks it. The ``ref()`` graph and the SQL stay dbt's,
    which is what they are: a per-format graph protocol with one implementation
    would be a seam with nothing on the other side of it.
    """

    from ..adapters.project import PlacingProject as _Placing
    from ..dbt_project import load as load_project
    from .place import place as compute

    project = engine.project_dir()
    editable = engine.editable_project()
    outcome = compute(
        load_project(project),
        project,
        column,
        targets,
        expression,
        placement=editable if isinstance(editable, _Placing) else None,
    )
    common = {
        "column": outcome.column,
        "strategy": outcome.strategy,
        "ancestor": outcome.ancestor,
        "inputs": outcome.inputs,
        "targets": outcome.targets,
        "reasoning": outcome.reasoning,
        "chain": outcome.chain,
        "notes": outcome.notes,
    }
    if explain:
        return PlacementResult(explained=True, **common)
    if not outcome.edits:
        return PlacementResult(
            explained=True,
            **common,
            warnings=[
                "every model in the chain already carries this column, so there "
                "was nothing to plan"
            ],
        )
    planned = plan(engine, outcome.intent, edits=outcome.edits, attribute_rows=False)
    return PlacementResult(
        plan_id=planned.plan_id,
        intent=planned.intent,
        paths=planned.paths,
        plan_path=planned.plan_path,
        diffs=planned.diffs,
        warnings=planned.warnings,
        **common,
    )


def cmd_place(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        result = place(
            engine,
            args.argument or "",
            _split_targets(getattr(args, "targets", None)),
            getattr(args, "expr", None) or "",
            explain=getattr(args, "explain", False),
        )
        hints = (
            {"next": "apply it with `transform apply`, or argue with the reasoning"}
            if result.plan_id
            else None
        )
        return to_envelope(result, hints=hints)
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)


def declare(
    engine: DexEngine,
    objects: list[str] | None = None,
    *,
    declarations: list[Any] | None = None,
    edits: list[PlanEdit] | None = None,
    limit: int | None = None,
    intent: str | None = None,
) -> DeclareResult:
    """``transform declare``: propose declarations for models that already exist.

    The selector is the one ``maintain verify`` takes: model names, repeatable
    and comma-separated, none for the whole project. Each selected model gets the
    measured facts its YAML does not yet state (see :mod:`.declare`), laid under
    whatever the payload's ``declarations`` supply, and the lot is stored as one
    ordinary plan through :func:`plan`, so it is rendered, parsed and drafted
    exactly as a hand-written declaration would be. Repository and cache only.
    """

    from ..dbt_project import load as load_project
    from . import declarations as declarations_mod
    from . import declare as declare_mod
    from . import drafting

    if edits:
        raise ValueError(
            "transform declare writes declarations into model YAML and takes no "
            "`edits`; pass SQL or other file changes to `transform plan`, which "
            "takes `declarations` beside them"
        )
    if limit is not None and not 1 <= limit <= declare_mod.MAX_MODELS:
        raise ValueError(
            f"--limit {limit} is outside 1 to {declare_mod.MAX_MODELS}; the cap of "
            f"{declare_mod.MAX_MODELS} models per plan keeps the diff reviewable, "
            "and --limit can only narrow it"
        )
    cap = declare_mod.MAX_MODELS if limit is None else limit
    supplied = declarations_mod.parse_declarations(declarations)
    if not _has_dbt_project(engine):
        raise declarations_mod.DeclarationError(
            "transform declare writes declarations into a dbt project's model YAML, "
            "and no dbt project is the editable project here"
        )

    project = engine.project_dir()
    view = load_project(project)
    selector = [
        name for raw in objects or [] for name in raw.split(",") if name.strip()
    ]
    selection = declare_mod.select_models(view, selector, Path(project))
    selected = {m.lower() for m in selection.models}
    outside = [d.model for d in supplied if d.model.lower() not in selected]
    if outside:
        named = {s["model"].lower(): s for s in selection.skipped}
        reasons = [
            f"'{m}' ({named[m.lower()]['detail']})" if m.lower() in named else f"'{m}'"
            for m in outside
        ]
        raise declarations_mod.DeclarationError(
            "the payload declares "
            + ", ".join(reasons)
            + ", which the selector does not select; add "
            + ("it" if len(outside) == 1 else "them")
            + " to the selector, or drop the selector to select every model"
        )
    if len(supplied) > cap:
        raise ValueError(
            f"the payload declares {len(supplied)} models and this plan is capped at "
            f"{cap}; split the payload across plans"
        )

    files = {path: source.content for path, source in view.files.items()}
    inputs = _drafting_inputs(engine, view)

    from .population_inference import facts_for

    def facts_fn():
        return facts_for(view, getattr(view, "manifest", None))

    def draft_one(model: str) -> tuple[dict[str, Any] | None, list[str]]:
        try:
            drafts, warnings = drafting.draft(
                [model], files, view.model_paths, **inputs, key_facts=facts_fn
            )
        except Exception as exc:
            return None, [f"could not draft '{model}' ({type(exc).__name__}: {exc})"]
        return drafts.get(model), warnings

    monitor_gate = _monitor_gate(engine, [])
    monitor_domains = (
        _monitor_domains(engine, view, []) if monitor_gate is not None else None
    )
    outcome = declare_mod.propose(
        view,
        selection.models,
        supplied,
        draft=draft_one,
        cap=cap,
        render_tests=engine.config.declarations.render_tests,
        dialect=_dialect(engine),
        monitors=monitor_gate,
        monitor_domains=monitor_domains,
    )
    skipped = selection.skipped + outcome.skipped
    notes: list[str] = []
    if outcome.elided:
        notes.append(
            f"{len(outcome.elided)} selected model(s) were not considered: this plan "
            f"is capped at {cap} proposed models. Apply it and run the same command "
            "again for the next batch (models already declared are skipped and do "
            "not count), or narrow the selector"
        )
    common: dict[str, Any] = {
        "selector": selector,
        "selected_count": len(selection.models),
        "proposed": [p.as_dict() for p in outcome.proposals],
        "skipped": skipped,
        "elided_count": len(outcome.elided),
    }
    if not outcome.proposals:
        notes.append(
            "nothing to propose, so no plan was stored; every selected model is "
            "listed under `skipped` with the reason"
        )
        # A model whose only owed change is a monitor reads `complete` when the
        # gate is closed, so the reason no monitor was written is said here
        # (#1482); a stored plan carries it in its own warnings.
        closed = monitor_gate.warning() if monitor_gate is not None else None
        if closed is not None:
            notes.append(closed)
        # A dimension the cache holds no count for is owed nothing, so its
        # model is skipped; the profile that would settle it is said (#1484).
        notes.extend(
            declare_mod.unwritten_monitor_notes(
                selection.models, view, monitor_gate, _dialect(engine), monitor_domains
            )
        )
        return DeclareResult(notes=notes, **common)

    # A selected model left unproposed whose only owed monitor is a dimension
    # waiting on a profile is named here; the proposed ones report theirs in
    # the plan's own data.monitors (#1484).
    proposed = {p.model.lower() for p in outcome.proposals}
    elided = {m.lower() for m in outcome.elided}
    notes.extend(
        declare_mod.unwritten_monitor_notes(
            [
                m
                for m in selection.models
                if m.lower() not in proposed and m.lower() not in elided
            ],
            view,
            monitor_gate,
            _dialect(engine),
            monitor_domains,
        )
    )
    payload = [
        p.declaration.model_dump(mode="json", exclude_none=True, exclude_defaults=True)
        | {"model": p.model}
        for p in outcome.proposals
    ]
    names = [p.model for p in outcome.proposals]
    planned = plan(
        engine,
        intent
        or (
            "declare existing model"
            + ("s " if len(names) > 1 else " ")
            + ", ".join(names[:5])
            + (f" and {len(names) - 5} more" if len(names) > 5 else "")
        ),
        declarations=payload,
        attribute_rows=False,
    )
    return DeclareResult(
        plan_id=planned.plan_id,
        intent=planned.intent,
        paths=planned.paths,
        plan_path=planned.plan_path,
        diffs=planned.diffs,
        warnings=planned.warnings,
        decisions=planned.decisions,
        declarations=planned.declarations,
        semantic_proposal=planned.semantic_proposal,
        generated_tests=planned.generated_tests,
        # Which monitors were written and why the rest were not (#1484): a
        # dimension left out for its domain says so only here.
        monitors=planned.monitors,
        pii_tags=planned.pii_tags,
        orchestration=planned.orchestration,
        notes=notes + planned.notes,
        **common,
    )


def cmd_declare(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        edits, declarations = payload_from_file(getattr(args, "edits_file", None))
        result = declare(
            engine,
            getattr(args, "objects", None),
            declarations=declarations,
            edits=edits,
            limit=getattr(args, "limit", None),
            intent=getattr(args, "intent", None),
        )
        hints = plan_hint(result) if result.plan_id else None
        return to_envelope(result, hints=hints)
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)


def _failed_package_node(
    project: Path, name: str
) -> tuple[str, dict[str, Any], dict[str, Any], Any]:
    """The failed package node named ``name``: its unique id, manifest node,
    the manifest, and its latest attempt. Refuses whatever is not one."""

    from .artifact_runtime import latest_node_runs
    from .evidence import FAILED_STATUSES
    from .package_repair import RepairRefusedError

    runs = latest_node_runs(project)
    if runs.manifest is None:
        raise RepairRefusedError(
            f"no build has run here, so there is no failure of {name} to repair: "
            "run `dex transform build --target dev` first"
        )
    manifest = json.loads(runs.manifest.read_text(encoding="utf-8"))
    root = (manifest.get("metadata") or {}).get("project_name")
    wanted = name.split(".")[-1].lower()
    candidates = [
        (uid, node)
        for uid, node in (manifest.get("nodes") or {}).items()
        if isinstance(node, dict)
        and str(node.get("name") or "").lower() == wanted
        and (len(name.split(".")) == 1 or uid.split(".")[1] == name.split(".")[0])
    ]
    if not candidates:
        disabled = [
            uid
            for uid, entries in (manifest.get("disabled") or {}).items()
            if uid.split(".")[-1].lower() == wanted
        ]
        if disabled:
            raise RepairRefusedError(
                f"{name} is disabled in the project already, so an override is in "
                "place: the project owns the model now, so fix it with "
                "`dex transform plan`"
            )
        raise RepairRefusedError(
            f"no node named {name} is in the latest build's manifest"
        )
    failed = [
        (uid, node)
        for uid, node in candidates
        if (run := runs.nodes.get(uid)) is not None and run.status in FAILED_STATUSES
    ]
    if not failed:
        statuses = sorted(
            {runs.nodes[uid].status for uid, _ in candidates if uid in runs.nodes}
        )
        raise RepairRefusedError(
            f"the latest build attempt of {name} did not fail"
            + (f" ({', '.join(statuses)})" if statuses else " (never attempted)")
            + ": `transform repair` drafts a fix for a failed package model; "
            "build it first to see whether it fails"
        )
    unique_id, node = failed[0]
    if node.get("package_name") == root:
        path = posix(node.get("original_file_path")) or name
        raise RepairRefusedError(
            f"the project owns {name} ({path}), so it is repaired with an ordinary "
            "`dex transform plan` on that file, not an override"
        )
    return unique_id, node, manifest, runs.nodes[unique_id]


def repair(engine: DexEngine, names: str | Sequence[str] | None) -> RepairResult:
    """Draft the project overrides that repair failing package models (#1229).

    Every node named goes into one plan: each override disables its package node
    in the same ``dbt_project.yml``, so separate plans would conflict on apply.
    Reads the latest build attempt and its manifest, the project and the
    exploration cache. dbt's compile of the drafts answers column listings from
    metadata, and the bind check reads no row. The drafts are an ordinary plan:
    every gate ``transform plan`` runs, runs on them.
    """

    from ..dbt_project import load as load_project
    from . import package_repair as repair_mod
    from .prerequisites import _override_option
    from .validate import EditValidationError

    wanted = list(
        dict.fromkeys(
            name.strip()
            for name in ([names] if isinstance(names, str) else list(names or []))
            for name in name.split(",")
            if name.strip()
        )
    )
    if not wanted:
        raise repair_mod.RepairRefusedError(
            "transform repair needs the failing node: `transform repair <model>`"
        )
    project = Path(engine.project_dir())
    view = load_project(project)
    project_file = project / "dbt_project.yml"
    project_text = (
        project_file.read_text(encoding="utf-8") if project_file.is_file() else ""
    )
    raw_project = yaml.safe_load(project_text or "") or {}
    root_vars = raw_project.get("vars") if isinstance(raw_project, dict) else None
    try:
        cache = readable_cache(engine.store)
    except Exception:
        cache = None
    connector = str(engine.connector or engine.config.connector or "")
    installed = repair_mod.installed_names(project)

    drafts: list[repair_mod.Draft] = []
    manifests: dict[str, dict[str, Any]] = {}
    for name in wanted:
        unique_id, node, manifest, run = _failed_package_node(project, name)
        if any(d.unique_id == unique_id for d in drafts):
            continue
        nodes = {
            **(manifest.get("nodes") or {}),
            **(manifest.get("unit_tests") or {}),
        }
        option = _override_option(unique_id, node, nodes, _install_dir(project))
        if not option.get("supported"):
            raise repair_mod.RepairRefusedError(
                f"{node.get('package_name')}.{node.get('name')} cannot be "
                f"overridden: {option.get('reason')}"
            )
        target = repair_mod.override_path(view.model_paths, str(node["name"]))
        clash = next(
            (
                path
                for path in view.files
                if path.endswith(".sql")
                and Path(path).stem.lower() == str(node["name"]).lower()
                and path != target
            ),
            None,
        )
        if clash is not None:
            raise repair_mod.RepairRefusedError(
                f"the project already has a file named {Path(clash).name} "
                f"({clash}); an override would be a second model of that name"
            )
        package = str(node.get("package_name"))
        drafted = repair_mod.draft(
            node=node,
            unique_id=unique_id,
            manifest=manifest,
            message=run.message,
            # Each draft writes into the project file the previous one left.
            project_yml=drafts[-1].project_yml if drafts else project_text,
            root_project=view.project_name,
            root_vars=root_vars if isinstance(root_vars, dict) else {},
            package_vars=repair_mod.package_vars(project, package),
            installed=installed,
            model_paths=view.model_paths,
            cache=cache,
            connector=connector,
        )
        drafts.append(drafted)
        manifests[unique_id] = manifest

    def drafted_edits() -> list[PlanEdit]:
        """The plan's edits as the drafts stand: the overrides, then the project."""

        return [
            *(
                PlanEdit(
                    path=d.override_path,
                    kind=EditKind.MODEL_SQL,
                    new_content=d.override_sql,
                )
                for d in drafts
            ),
            PlanEdit(
                path="dbt_project.yml",
                kind=EditKind.PROJECT_YML,
                new_content=drafts[-1].project_yml,
            ),
        ]

    compile_notes: list[str] = []
    compiled_ok: bool | None = None
    adapter = None
    # Compile the drafts, then bind each on dev reading no row; each typing
    # error a bind reveals is one more failure to convert, as successive builds
    # would reveal them one rebuild at a time.
    for _pass in range(repair_mod.MAX_PASSES):
        edits = drafted_edits()
        try:
            from .compile import compile_models

            compiled, broker = compile_models(
                engine, edits, force={d.override_path for d in drafts}
            )
            broker.settle()
            compile_notes.extend(broker.warnings)
            compiled_ok = True
        except EditValidationError as exc:
            if "require dbt" in str(exc):
                compiled_ok = False
                compile_notes.append(
                    "dbt is not installed, so the drafts were neither compiled nor "
                    "bound before they were stored; `transform build` compiles them"
                )
                for d in drafts:
                    d.bind_check = {
                        "status": "not_checked",
                        "reason": "dbt is not installed",
                    }
                break
            raise repair_mod.RepairRefusedError(
                "the drafted override of "
                + ", ".join(f"{d.package}.{d.name}" for d in drafts)
                + f" does not compile, so no plan was stored: {exc}"
            ) from exc
        progressed = False
        for d in drafts:
            if d.bind_check.get("status") == "bound":
                continue
            try:
                if adapter is None:
                    adapter = engine._adapter("transform repair", reads_dev_target=True)
                outcome, detail, text = repair_mod.bind_check(
                    adapter, connector, compiled[d.override_path].sql
                )
            except Exception as exc:
                outcome, text = "not_checked", None
                detail = f"no connection to bind the draft on ({type(exc).__name__})"
            d.bind_check = {"status": outcome}
            if detail:
                d.bind_check["detail" if outcome == "failed" else "reason"] = detail
            if outcome == "failed" and repair_mod.add_failure(
                d,
                text or detail,
                source="bind_check",
                manifest=manifests[d.unique_id],
                cache=cache,
                connector=connector,
            ):
                progressed = True
        if not progressed:
            break
    edits = drafted_edits()
    records = [repair_mod.finish(d) for d in drafts]
    conversions = ", ".join(
        f"{record['node']}.{c['column']} {c['kind']}"
        for record in records
        for c in record["conversions"]
        if c.get("status") == "resolved"
    )
    intent = (
        "repair "
        + ", ".join(f"{d.package}.{d.name}" for d in drafts)
        + " with a project override"
        + (f" ({conversions})" if conversions else "")
    )
    planned = plan(engine, intent, edits=edits)
    statuses = {record["status"] for record in records}
    overall = (
        "unresolved"
        if "unresolved" in statuses
        else "unbound"
        if "unbound" in statuses
        else "resolved"
    )
    build_step = (
        f"`dex transform apply {planned.plan_id}` and `dex transform build "
        f"--target dev --verify --for-plan {planned.plan_id} --cold-deps`"
    )
    summary: dict[str, Any] = {
        "status": overall,
        "plan_id": planned.plan_id,
        "compiled": compiled_ok,
        "nodes": records,
        "next": {
            "resolved": f"review the diff, then {build_step}",
            "unbound": "every failure was converted, but nothing checked the "
            "draft's types on dev (see each node's `bind_check.reason`): review "
            f"the diff with that in mind, then {build_step}, which is the check",
            "unresolved": "edit each unresolved conversion in the draft (or "
            "profile the input it names and repair again) before applying it",
        }[overall],
    }
    result = RepairResult(**planned.model_dump(), repair=summary)
    # The compile and the parse run dbt twice over one tree, so its own
    # warnings arrive twice; each is said once.
    result.warnings = list(
        dict.fromkeys(
            [*(w for d in drafts for w in d.warnings), *compile_notes, *result.warnings]
        )
    )
    with contextlib.suppress(Exception):
        store = engine.require_full_store("recording a repair")
        stored = store.load_plan(planned.plan_id)
        stored.repair = summary
        store.save_plan(stored)
    return result


def cmd_repair(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    """CLI shim for `transform repair`: draft the overrides and wrap the result."""

    try:
        result = repair(engine, getattr(args, "nodes", None))
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)
    return to_envelope(result, hints={"next": result.repair.get("next", "")})


def _split_targets(raw: list[str] | None) -> list[str]:
    """Target models from a repeatable, comma-splittable flag.

    Both spellings, because `explore semantic query` already accepts both for its
    own lists and a caller should not have to remember which commands take which.
    """

    return [
        name.strip()
        for entry in (raw or [])
        for name in entry.split(",")
        if name.strip()
    ]


def macro(engine: DexEngine, name: str | None = None) -> MacroListResult | MacroResult:
    """List the shipped macros, or plan scaffolding one into the project."""

    from ..dbt_project import load as load_project
    from . import scaffold as scaffold_mod

    if not name:
        return MacroListResult(
            macros=[
                {"name": macro_name, "description": description}
                for macro_name, description in sorted(scaffold_mod.MACRO_ASSETS.items())
            ]
        )

    project = engine.project_dir()
    view = load_project(project)
    edit = scaffold_mod.project_macro_edit(view, name)

    warnings: list[str] = []
    existing = view.files.get(edit.path)
    if existing is not None and existing.content == edit.new_content:
        return MacroResult(
            macro=name,
            path=edit.path,
            up_to_date=True,
            warnings=[f"{edit.path} already matches the shipped version"],
        )
    if existing is not None:
        warnings.append(
            f"{edit.path} differs from the shipped version (customized or "
            "stale); the diff below reconciles them, and applying it "
            "overwrites the project's copy"
        )

    # The authoritative gate, same layering as semantic plans: dbt's own
    # parser sees the macro in a shadow copy of the project, which also
    # catches a name collision with a macro defined elsewhere in the project.
    from .build import shadow_parse

    parse_result = shadow_parse(project, [edit], target=engine.config.dbt_target)
    if not parse_result["available"]:
        warnings.append(parse_result["reason"])
    elif not parse_result["success"]:
        raise DbtParseError(
            _failure_message("dbt parse failed", parse_result["messages"]),
            warnings=parse_result["messages"][1:],
        )

    planned = _make_plan(engine, f"scaffold macro {name}", [edit])
    planned.warnings.extend(warnings)
    return MacroResult(**planned.model_dump(), macro=name, path=edit.path)


def cmd_macro(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        result = macro(engine, getattr(args, "argument", None))
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    if isinstance(result, MacroListResult):
        return to_envelope(
            result, hints={"next": "scaffold one with `transform macro <name>`"}
        )
    if result.up_to_date:
        return to_envelope(result)
    return to_envelope(result, hints=plan_hint(result))


def test_scaffold(engine: DexEngine, model_name: str | None) -> TestScaffoldResult:
    """Plan a ``unit_tests:`` skeleton scaffolded from a model's own
    ref()/source() inputs: a ``given`` block per input holding only the
    columns the model actually reads, typed from the exploration cache.

    Never invents the expected output: the ``expect:`` block is a deliberate,
    empty stub that fails until a human fills it in. dbt's own parser is the
    gate (same as ``macro()``), so a malformed fixture is caught before the
    plan is ever stored, not left to `transform build`.
    """

    if not model_name:
        raise ValueError(
            "transform test needs a model: `transform test --scaffold <model>`"
        )

    from ..dbt_project import load as load_project
    from . import test_scaffold as test_scaffold_mod

    project = engine.project_dir()
    view = load_project(project)
    cache = readable_cache(engine.store)
    scaffold = test_scaffold_mod.unit_test_scaffold(view, cache, model_name)
    edits, inputs = scaffold.edits, scaffold.inputs

    from .build import shadow_parse

    parse_result = shadow_parse(project, edits, target=engine.config.dbt_target)
    warnings: list[str] = []
    if not parse_result["available"]:
        warnings.append(parse_result["reason"])
    elif not parse_result["success"]:
        raise DbtParseError(
            _failure_message("dbt parse failed", parse_result["messages"]),
            warnings=parse_result["messages"][1:],
        )

    planned = _make_plan(engine, f"scaffold unit test for {model_name}", edits)
    planned.warnings.extend(warnings)
    planned.warnings.append(
        "expect: is a stub with no rows; this unit test fails until you fill "
        "in the model's actual expected output for the given fixtures above"
    )
    if scaffold.incremental is not None:
        planned.warnings.append(
            f"'{model_name}' is incremental: a full build and a --full-refresh "
            "run only its full program, so a passing one says nothing about the "
            f"next incremental run; test_{model_name}_incremental runs that branch "
            "(dbt's is_incremental override, with a `this` fixture) and runs in "
            "every `transform build` once its expectation is filled in"
        )
    for boundary in scaffold.window_boundaries:
        planned.warnings.append(
            f"the given rows for {boundary['input']} sit on the boundary of the "
            f"window ordered by {boundary['order_by']}: the last day it includes, "
            "the first it excludes, and a gap a row-count frame would cross; "
            "data.window_boundaries says what each date tests"
        )
    for note in scaffold.window_notes:
        planned.warnings.append(
            f"no boundary rows for the window {note['frame']} "
            f"({note['reason_code']}): {note['reason']}; its fixture keeps one "
            "example row, which cannot tell the window's width"
        )
    return TestScaffoldResult(
        **planned.model_dump(),
        model=model_name,
        inputs=inputs,
        incremental=scaffold.incremental,
        window_boundaries=scaffold.window_boundaries,
    )


def test_mutations(
    engine: DexEngine,
    model: str | None,
    *,
    max_mutants: int | None = None,
    target: str | None = None,
    check_equivalence: bool | None = None,
    downstream: bool | None = None,
    refresh_batch=None,
) -> MutationCoverageResult | None:
    """Plant standard analytics defects in a model and report which tests miss them.

    The question this answers is the one a passing suite cannot: whether the
    tests would notice if the model were wrong. Each mutant is one defect, built
    in a throwaway copy as an ephemeral model so nothing is materialized, and run
    through the model's own tests.

    The order mirrors `transform build`, and for the same reasons: the free
    refusals come first, so a model dex cannot mutate costs nothing to find out
    about; the dev-target check runs next, because a broken target makes every
    run impossible and the caller should learn that before weighing a budget;
    then the whole batch is priced and confirmed once. N runs behind one
    handshake is the only shape that works here, since a per-mutant ask would
    make the caller answer twenty times for one question.

    ``check_equivalence`` is tri-state, like ``--attribute-rows``. Comparing a
    survivor's output with the model's on the dev data is free on DuckDB and
    spend everywhere else, so ``None`` checks only where it bills nothing,
    ``True`` checks and prices the comparisons into the same batch, and
    ``False`` never checks.

    ``downstream`` is tri-state the same way and for the same reason. Routing
    each mutant through the models that read it, so their tests answer for it
    too, is free on DuckDB and recomputes the chain on every test elsewhere.

    ``refresh_batch`` is how ``maintain coverage --mutate`` runs this for many models
    behind one handshake (#1284). In its pricing phase the model is planned and
    priced, the price handed to the batch, and ``None`` returned before any
    handshake. In its run phase the batch has already admitted the whole
    estimate on one gate, so this run asks nothing, holds no gate of its own,
    and stops at what the batch has left rather than at the command budget.
    """

    from ..adapters import get_dialect
    from ..connect import paradigm_for
    from ..envelope import Paradigm
    from . import dev_target
    from . import mutation as mutation_mod
    from .build import ShadowRun, assert_dev_target

    engine._last_spend = None
    if not model:
        raise ValueError(
            "transform test needs a model: `transform test --mutate <model>`"
        )
    if max_mutants is not None and max_mutants > mutation_mod.MAX_MUTANTS:
        raise ValueError(
            f"--max-mutants {max_mutants} is above the engine ceiling of "
            f"{mutation_mod.MAX_MUTANTS}; every mutant is a dbt run, so the "
            "ceiling is what keeps this command's cost predictable. Lower it "
            "to narrow the run"
        )
    cap = mutation_mod.MAX_MUTANTS if max_mutants is None else max(0, max_mutants)

    config = engine.config
    store = engine.store
    repo_root = engine.require_repo_root("running mutation coverage")
    target = target or config.dbt_target or "dev"
    assert_dev_target(
        target, config.dbt_target, prod=getattr(config, "dbt_prod_target", None)
    )
    connector = engine.connector or config.connector
    effective = config.model_copy(update={"connector": connector})
    paradigm = paradigm_for(connector, effective)
    ceiling = engine.budget if engine.budget is not None else config.budget.ceiling
    project = engine.project_dir()

    dev_warnings = dev_target.check(
        project,
        target,
        effective,
        repo_root,
        store=store,
        connection=engine.connection,
        config_root=engine.config_root,
    )

    warnings: list[str] = list(dev_warnings)
    adapter = None
    gate = None
    runs = 0
    spend: dict[str, float | None] | None = None
    try:
        with ShadowRun(
            project,
            target=target,
            connector=connector,
            paradigm=paradigm,
            ceiling=ceiling,
        ) as shadow:
            stripped = shadow.strip_run_hooks()
            if stripped:
                warnings.append(
                    "on-run-start/on-run-end hooks are not run ("
                    + ", ".join(stripped)
                    + "): mutation coverage invokes dbt once per mutant, and a hook "
                    "that grants, audits or uploads would otherwise fire once per run"
                )
            unreachable = shadow.run_hooks_outside_copy()
            if unreachable:
                # Not recorded: it is the project's configuration that decides
                # it, and a change there leaves no digest a record could hold.
                raise mutation_mod.MutationError(
                    "packages-install-path puts the installed packages outside the "
                    "project, so dex cannot remove the on-run-start/on-run-end "
                    "hooks of " + ", ".join(unreachable) + " from the copy it runs "
                    "dbt in, and they would fire once per mutant run. Point "
                    "packages-install-path inside the project, then measure"
                )
            from ..dbt_project import manifest_node_label
            from ..model_versions import split_label

            if shadow.strip_semantic_models(split_label(model)[0]):
                warnings.append(
                    f"semantic models referencing '{model}' were omitted from the "
                    "shadow project: mutation coverage runs with an ephemeral mutant, "
                    "which the semantic layer cannot anchor"
                )
            quiet, quiet_warnings = _quiet_elementary(shadow)
            warnings.extend(quiet_warnings)
            node, model_path = _mutable_model(engine, shadow, model, mutation_mod)
            label = manifest_node_label(str(node.get("unique_id")), node)
            if node.get("version") not in (None, "") and split_label(model)[1] is None:
                warnings.append(
                    f"'{model}' is a versioned model, so this measures {label}, "
                    f"the version an unversioned ref('{model}') resolves to; "
                    f"name another as {node['name']}.v<N>"
                )
            # The version label from here on: it is what dbt selects one
            # version by, and what the envelope names (#1374).
            model = label
            # Taken before the mutants and the downstream routing rewrite the
            # copy, from the fields a plain parse carries too, so `maintain
            # coverage` can tell later whether this run still describes the
            # model (#1281). Disabling Elementary's models drops none of the
            # project's tests, since a test that reads one keeps them on (#1307).
            fingerprint = _mutation_fingerprint(shadow.manifest(), node)
            below = _DownstreamTests.prepare(
                shadow,
                node,
                model=model,
                requested=downstream,
                paradigm=paradigm,
                connector=connector,
                mutation_mod=mutation_mod,
            )
            # A test kept out of every run cannot catch a mutant, so it is no
            # test of the model here, nor one downstream (#1307).
            left_out, left_out_warnings = _left_out_of(
                quiet, below.selected_ids, skip=below.excluded_names
            )
            gone = {entry["name"] for entry in left_out}
            had_tests = bool(below.direct or below.tests)
            below.direct = set(below.direct) - gone
            below.tests = [name for name in below.tests if name not in gone]
            if had_tests and not below.direct and not below.tests:
                raise mutation_mod.MutationError(
                    f"every test of '{model}' is an Elementary monitoring test, "
                    "which a mutation run keeps out because it checks nothing "
                    "with the package disabled and writes to the dev target with "
                    "it enabled, so there is nothing to measure. Write a test "
                    "that reads the model's rows, then measure it"
                )
            warnings.extend(left_out_warnings)
            if not below.direct and not below.tests:
                # Free, and the more useful answer than "nothing to mutate":
                # with no test to catch anything, every mutant survives by
                # construction and the run would spend N dbt invocations to say
                # so.
                raise mutation_mod.MutationError(
                    f"'{model}' has no tests, so there is nothing to measure: every "
                    "planted defect would survive by construction. Write one first "
                    f"(`transform test --scaffold {model}` scaffolds a unit test), "
                    "then measure it" + below.no_tests_hint()
                )
            prepared, batch, incremental_reason = _plan_mutants(
                shadow,
                node,
                model_path,
                cap,
                get_dialect(connector),
                mutation_mod,
                select=below.select,
            )
            warnings.extend(prepared.notes)
            if batch.unparsed:
                warnings.append(
                    f"{batch.unparsed} mutant(s) did not survive a re-read and "
                    "were dropped rather than run"
                )
            if incremental_reason:
                warnings.append(
                    f"'{model}' has an is_incremental() branch, but "
                    f"{incremental_reason}"
                )
            branch = batch.incremental
            if not batch.mutants and not (branch is not None and branch.mutants):
                # Recorded, so `maintain coverage` reads the model as
                # untestable until its SQL or tests change, rather than
                # retrying it on every refresh (#1284). Only when the planner
                # found nothing to plant: a cap of zero considers nothing and
                # says nothing about the SQL.
                considered = batch.considered + (
                    branch.considered if branch is not None else 0
                )
                if not considered and cap > 0:
                    _record_mutation_refusal(store, node, fingerprint, "no_mutable_sql")
                raise mutation_mod.MutationError(
                    f"'{model}' has no SQL dex knows how to plant a defect in "
                    "(no comparison, filter, join, CASE, division, window frame "
                    "or aggregate), so there is nothing to measure its tests against"
                    + _unsupported_frames_clause(batch.unsupported)
                    + (
                        f". It has an is_incremental() branch, but {incremental_reason}"
                        if incremental_reason
                        else ""
                    )
                )

            # The branch is another program, so the unit tests that run it
            # answer only for its mutants and never for the full build's (#1132).
            incremental_tests = (
                _incremental_unit_tests(shadow.manifest(), node)
                if branch is not None
                else []
            )
            # A monitoring test is attached to the model but runs nowhere, so it
            # is no test of the full build either (#1307).
            full_tests = bool(below.tests) or _runs_full_build(
                shadow.manifest(),
                node,
                incremental_tests,
                left_out=_test_ids_named(
                    shadow.manifest(), {entry["name"] for entry in quiet}
                ),
            )
            if not batch.mutants:
                equivalence = _EquivalenceCheck(
                    reason=(
                        "the full build has no SQL dex plants a defect in, so "
                        "nothing is compared with the model on the dev data"
                    )
                )
            elif not full_tests:
                equivalence = _EquivalenceCheck(
                    reason=(
                        "no test runs the full build, so no mutant of it ran and "
                        "nothing is compared with the model on the dev data"
                    )
                )
            else:
                equivalence = _EquivalenceCheck.prepare(
                    shadow,
                    node,
                    model_path,
                    batch,
                    select=below.select,
                    requested=check_equivalence,
                    paradigm=paradigm,
                    connector=connector,
                    mutation_mod=mutation_mod,
                )

            estimate = None
            prices: dict[str, float] = {}
            if paradigm is not Paradigm.FREE_LOCAL:
                adapter = (
                    refresh_batch.adapter
                    if refresh_batch is not None
                    else engine._adapter("transform test")
                )
                estimate, per_table, prices, price_notes = _price_mutations(
                    adapter,
                    shadow,
                    model_path,
                    batch,
                    node,
                    mutation_mod,
                    equivalence=equivalence,
                    reads=below.selected_ids,
                    skip=below.excluded_names | {entry["name"] for entry in left_out},
                    incremental_tests=incremental_tests,
                )
                warnings.extend(price_notes)
                if refresh_batch is not None and refresh_batch.pricing:
                    refresh_batch.add_price(node, estimate, per_table, price_notes)
                    return None
                if refresh_batch is None:
                    if estimate is not None:
                        command_args.billed_handshake(
                            "transform test",
                            adapter,
                            estimate,
                            per_table=per_table or None,
                            notes=price_notes or None,
                        )
                    gate = command_args.cost_gate(adapter)
            elif refresh_batch is not None and refresh_batch.pricing:
                return None

            meters: list[_BatchSpend] = []
            try:
                result = _run_mutants(
                    shadow,
                    model_path,
                    batch,
                    model=model,
                    paradigm=paradigm,
                    connector=connector,
                    store=store,
                    ceiling=(
                        refresh_batch.remaining()
                        if refresh_batch is not None
                        else ceiling
                    ),
                    estimate=estimate,
                    mutation_mod=mutation_mod,
                    prices=prices,
                    equivalence=equivalence,
                    uptime=getattr(adapter, "warehouse_uptime", None),
                    adapter=adapter,
                    downstream=below,
                    incremental_tests=incremental_tests,
                    full_tests=full_tests,
                    settle_uptime=refresh_batch is None,
                    on_meter=meters.append,
                    left_out=left_out,
                    overrides=_unit_test_overrides(shadow.manifest(), node),
                )
            except mutation_mod.MutationError as exc:
                # A baseline that billed and then passed no test still spent:
                # the batch books it before the next model draws on the rest.
                if refresh_batch is not None and meters:
                    refresh_batch.record_spend(meters[0].spent, meters[0].spend)
                if "passes against the unmutated model" in str(exc):
                    # Kept, so a refresh retries it after the models it has not
                    # tried yet rather than first on every run (#1284).
                    _record_mutation_refusal(
                        store,
                        node,
                        fingerprint,
                        "baseline_not_passing",
                        keep_fresh_score=True,
                    )
                raise
            runs, spend, run_warnings, spent = result.pop("_meta")
            warnings.extend(run_warnings)
            if refresh_batch is not None:
                refresh_batch.record_spend(spent, spend)
            # Released before the day's total is read back, exactly as
            # `_shape_build_result` releases before reading. Every run settles
            # while this command still holds its whole-batch reservation, so a
            # total read during the loop counts that reservation on top of what
            # the runs actually billed and overstates the day by the estimate.
            spend = _refresh_session_total(spend, gate, store, paradigm, connector)
            engine._last_spend = spend
    finally:
        if gate is not None:
            gate.settle()

    warnings.extend(_survivor_warnings(result["counts"], result["equivalence"]))
    warnings.extend(below.warnings(result["counts"]))
    warnings.extend(_incremental_warnings(result["incremental"]))
    if batch.unsupported:
        warnings.append(_unsupported_frames_warning(batch.unsupported))
    elided = dict(batch.elided)
    if branch is not None:
        for operator, cut in branch.elided.items():
            elided[operator] = elided.get(operator, 0) + cut
    if sum(elided.values()):
        warnings.append(
            f"{sum(elided.values())} further mutant(s) were not run: the cap is "
            f"{batch.cap}, and what it cut is in data.cap.elided, per defect class"
            + (
                ", with the incremental branch's share in data.incremental.cap"
                if branch is not None and branch.elided_total
                else ""
            )
        )

    cap_block = {
        "limit": batch.cap,
        "generated": len(batch.mutants)
        + (len(branch.mutants) if branch is not None else 0),
        "considered": batch.considered
        + (branch.considered if branch is not None else 0),
        "elided": elided,
    }
    record_at, record_warning = _record_mutation_run(
        store,
        node,
        fingerprint,
        result,
        cap=cap_block,
        unsupported=len(batch.unsupported),
        downstream=below,
        connector=connector,
        full_tests=full_tests,
    )
    if record_warning:
        warnings.append(record_warning)

    return MutationCoverageResult(
        record=record_at,
        model=model,
        target=target,
        baseline=result["baseline"],
        mutants=result["mutants"],
        counts=result["counts"],
        score=result["score"],
        score_with_downstream=result["score_with_downstream"],
        # The whole run's cap: it binds the full build and the incremental
        # branch together, and data.incremental.cap holds the branch's share.
        cap=cap_block,
        unsupported_sites=batch.unsupported,
        runs=runs,
        equivalence=result["equivalence"],
        incremental=result["incremental"],
        downstream=below.summary(),
        spend=spend,
        cost=_mutation_cost(paradigm, estimate, ceiling, adapter),
        warnings=warnings,
    )


def _mutation_fingerprint(manifest: dict, node: dict) -> dict[str, Any]:
    """What a recorded run is measured against, from parse-time fields (#1281)."""

    from .. import dbt_tests
    from . import mutation as mutation_mod

    return {
        # The copy's model file ends with the ephemeral header `--mutate`
        # appended; the project's does not.
        "sql_digest": dbt_tests.model_sql_digest(
            node, appended=mutation_mod.EPHEMERAL_HEADER
        ),
        "tests_digest": dbt_tests.own_tests_digest(manifest, node),
        "tests_macro_digest": dbt_tests.own_tests_macro_digest(manifest, node),
        "manifest": manifest,
    }


def _record_mutation_run(
    store,
    node: dict,
    fingerprint: dict[str, Any],
    result: dict[str, Any],
    *,
    cap: dict[str, Any],
    unsupported: int,
    downstream,
    connector: str,
    full_tests: bool = True,
) -> tuple[str | None, str | None]:
    """Keep this run as the model's current mutation record, where it measured
    anything (#1281).

    A run that decided no mutant (every one ``not_run`` or ``rejected``) records
    nothing and leaves the previous record in place. A run the budget stopped
    part way is recorded with its ``not_run`` count and ``complete: false``,
    never as a full score. The record holds counts, scores, digests and
    timestamps: no SQL, no row and no warehouse value.
    """

    from .. import __version__, dbt_tests
    from ..dbt_project import manifest_node_label

    counts = dict(result["counts"])
    incremental = result.get("incremental") or None
    branch_counts = dict((incremental or {}).get("counts") or {})
    # Only mutants a test actually ran count. With no test running the full
    # build (``full_tests`` false), or no unit test taking the is_incremental()
    # branch, that side's mutants are survivors by construction, not by a run,
    # and must not replace an earlier record on their own.
    executed = 0
    if full_tests:
        executed += sum(
            counts.get(key, 0) for key in ("killed", "caught_downstream", "survived")
        )
    if (incremental or {}).get("tests"):
        executed += sum(branch_counts.get(key, 0) for key in ("killed", "survived"))
    if not executed:
        return None, None
    saver = getattr(store, "save_mutation_record", None)
    if saver is None:
        return None, (
            "this run was not recorded: the configured store keeps no mutation "
            "records, so `maintain coverage` will report this model's strength "
            "as missing"
        )

    manifest = fingerprint["manifest"]
    nodes = manifest.get("nodes") or {}
    by_label = {
        manifest_node_label(uid, test): uid
        for uid, test in nodes.items()
        if test.get("resource_type") == "test"
    }
    routed = bool(getattr(downstream, "enabled", False))
    downstream_tests: dict[str, str] = {}
    downstream_test_macros: dict[str, str | None] = {}
    if routed:
        for label in downstream.tests:
            uid = by_label.get(label)
            if uid is not None:
                downstream_tests[uid] = dbt_tests.test_digest(nodes[uid])
                downstream_test_macros[uid] = dbt_tests.test_macro_digest(
                    manifest, nodes[uid]
                )
    not_run = counts.get("not_run", 0) + branch_counts.get("not_run", 0)
    record = {
        "model_id": node.get("unique_id"),
        "model": manifest_node_label(str(node.get("unique_id")), node),
        "score": result.get("score"),
        "score_with_downstream": result.get("score_with_downstream"),
        "incremental_score": (incremental or {}).get("score"),
        "counts": counts,
        "incremental_counts": branch_counts or None,
        "survivors": counts.get("survived", 0) + branch_counts.get("survived", 0),
        "not_run": not_run,
        "complete": not_run == 0,
        "cap": {
            "limit": cap["limit"],
            "generated": cap["generated"],
            "elided": sum((cap.get("elided") or {}).values()),
        },
        "unsupported_sites": unsupported,
        "equivalence_checked": bool((result.get("equivalence") or {}).get("checked")),
        "downstream": routed,
        "connector": connector,
        "engine_version": __version__,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "sql_digest": fingerprint["sql_digest"],
        "tests_digest": fingerprint["tests_digest"],
        "tests_macro_digest": fingerprint["tests_macro_digest"],
        "downstream_tests": downstream_tests,
        "downstream_test_macros": downstream_test_macros,
    }
    try:
        return saver(record), None
    except Exception as exc:  # a scratch-state write never fails the measurement
        return None, (
            f"this run was not recorded ({type(exc).__name__}), so `maintain "
            "coverage` will not see it"
        )


def _record_mutation_refusal(
    store,
    node: dict,
    fingerprint: dict[str, Any],
    reason_code: str,
    *,
    keep_fresh_score: bool = False,
) -> None:
    """Keep a structural refusal as the model's record, with no score (#1284).

    Only for a refusal the project alone decides (no SQL dex can plant a defect
    in): it holds until the model's SQL or tests change, which the digests
    show, so `maintain coverage` reads the model as untestable rather than
    retrying it on every refresh. A refusal that depends on the data (no test
    passes the baseline) is recorded too, read as ``missing`` and retried after
    the models a refresh has not tried, and with ``keep_fresh_score`` it never
    replaces a score that still describes the model. Best effort: a store
    without the capability, or a failed write, changes nothing.
    """

    from .. import __version__
    from ..dbt_project import manifest_node_label

    saver = getattr(store, "save_mutation_record", None)
    if saver is None:
        return
    if keep_fresh_score:
        loader = getattr(store, "load_mutation_records", None)
        prior = None
        with contextlib.suppress(Exception):
            prior = (loader() if loader is not None else {}).get(node.get("unique_id"))
        if (
            prior
            and not prior.get("refused")
            and prior.get("sql_digest") == fingerprint["sql_digest"]
            and prior.get("tests_digest") == fingerprint["tests_digest"]
            and prior.get("tests_macro_digest", fingerprint["tests_macro_digest"])
            == fingerprint["tests_macro_digest"]
        ):
            # The score stays, marked, so a refresh that finds it stale (a
            # downstream test changed) retries it after the untried models.
            with contextlib.suppress(Exception):
                saver(
                    {
                        **prior,
                        "last_refusal": reason_code,
                        "last_refusal_at": datetime.now(UTC).isoformat(
                            timespec="seconds"
                        ),
                    }
                )
            return
    record = {
        "model_id": node.get("unique_id"),
        "model": manifest_node_label(str(node.get("unique_id")), node),
        "refused": reason_code,
        "score": None,
        "engine_version": __version__,
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "sql_digest": fingerprint["sql_digest"],
        "tests_digest": fingerprint["tests_digest"],
        "tests_macro_digest": fingerprint["tests_macro_digest"],
        "downstream_tests": {},
    }
    with contextlib.suppress(Exception):
        saver(record)


def _unsupported_frames_warning(unsupported: list[dict[str, str]]) -> str:
    """The pointer line for the frame bounds no mutant moved (#1112).

    Without it a model whose only window is ``INTERVAL (n) DAY PRECEDING``
    reports no window-frame mutant and no survivor, which reads as a window
    nothing could break rather than one nothing tested.
    """

    codes = sorted({entry["reason_code"] for entry in unsupported})
    return (
        f"{len(unsupported)} window frame bound(s) were not mutated "
        f"({', '.join(codes)}), so this run says nothing about their boundaries; "
        "each is in data.unsupported_sites"
    )


def _unsupported_frames_clause(unsupported: list[dict[str, str]]) -> str:
    if not unsupported:
        return ""
    bounds = "; ".join(
        f"{entry['bound']} ({entry['reason_code']})" for entry in unsupported[:5]
    )
    return (
        f". Its window frame bound(s) are ones dex cannot shift, so their "
        f"boundaries are untested: {bounds}"
    )


def _survivor_warnings(counts: dict, equivalence: dict | None) -> list[str]:
    """The pointer line for the survivors, split by what the dev data said.

    The split is the reason the comparison exists: a survivor the data already
    tells apart is one an assertion would catch today, and one it cannot tell
    apart needs a fixture before any assertion could see it. Saying "N
    survived" without that would send the reader to write the wrong test for
    half of them.
    """

    survivors = counts.get("survived", 0)
    if not survivors:
        return []
    labelled = equivalence or {}
    differ = labelled.get("distinguishable", 0)
    same = labelled.get("equivalent", 0)
    if not differ and not same:
        warnings = [
            f"{survivors} planted defect(s) survived this model's tests: no test "
            "told the mutant apart, on the dev data or on the unit test "
            "fixtures. They are in data.mutants, each with the test that would "
            "catch it"
        ]
        if labelled.get("reason"):
            warnings.append(
                "the survivors are not labelled equivalent or distinguishable "
                f"on the dev data: {labelled['reason']}"
            )
        return warnings
    sentence = (
        f"{survivors} planted defect(s) survived this model's tests. {differ} "
        "change the model's output on the dev data, so a test asserting over "
        f"that data would catch them today; {same} produce exactly the "
        "unmutated model's rows there, so only a unit test fixture that reaches "
        "the case can catch them"
    )
    unlabelled = labelled.get("not_checked", 0)
    if unlabelled:
        sentence += f"; {unlabelled} could not be compared"
    return [
        sentence + ". They are in data.mutants, the ones the data tells apart "
        "first, each with the test that would catch it"
    ]


def _incremental_warnings(block: dict | None) -> list[str]:
    """The pointer line for the incremental branch's survivors (#1132).

    Its own line because its own score: a reader of ``data.score`` alone would
    otherwise never learn that the watermark went untested.
    """

    if not block:
        return []
    survivors = block["counts"].get("survived", 0)
    if not survivors:
        return []
    if not block["tests"]:
        return [
            f"{survivors} planted defect(s) in the is_incremental() branch survive "
            "by construction: no unit test overrides is_incremental to true, so "
            "nothing runs the branch. They are in data.incremental.mutants, each "
            "with the test that would catch it"
        ]
    return [
        f"{survivors} planted defect(s) in the is_incremental() branch survived "
        "the unit tests that override is_incremental to true. They are in "
        "data.incremental.mutants, scored apart from the full build in "
        "data.incremental.score"
    ]


def _mutation_cost(paradigm, estimate, ceiling, adapter):
    from ..envelope import Cost
    from ..guards.cost_guard import estimate_quality_of

    return Cost(
        paradigm=paradigm,
        estimate=estimate,
        ceiling=ceiling,
        estimate_quality=estimate_quality_of(adapter, estimate, paradigm=paradigm),
    )


#: Why an Elementary monitoring test is kept out of a mutation run (#1307), by
#: the reason code the baseline's ``excluded`` carries.
_ELEMENTARY_LEFT_OUT = {
    "elementary_disabled": (
        "the copy disables the Elementary package's models so that no run "
        "writes to its schema, and this test checks nothing while the package "
        "is disabled"
    ),
    "elementary_history": (
        "this Elementary test reads the package's history or writes a table "
        "into its schema, so each mutant's run would change what the next one "
        "measures or leave something in the dev target; the package stays "
        "enabled in the copy because the project refers to its models"
    ),
}


def _quiet_elementary(shadow) -> tuple[list[dict[str, str]], list[str]]:
    """Keep the Elementary package from writing to the dev target in the copy.

    ``strip_run_hooks`` has already removed the package's run hooks, which do
    the uploads. What is left is the package's models, its monitoring tests,
    which create real tables and read history, and its ``test``
    materialization (#1307):

    1. Where nothing outside the package refers to one of its models, they are
       disabled in the copy. dbt raises on any other node that refers to a
       disabled model, so where one does they stay on. With them disabled, the
       package's materialization hands every test to dbt's.
    2. Where they stay on, the copy sets dbt's
       ``require_explicit_package_overrides_for_builtin_materializations``, so
       dbt picks its own ``test`` materialization over the package's. The
       package's needs the cache its stripped ``on_run_start`` builds and fails
       every test without it (measured on the fixture's variant e at 0.26.1),
       so it cannot be left to run. Where a root-project materialization still
       hands the tests to the package's, the run is refused. On a release Dex
       was not run against (#1445) the flag is set with the models disabled
       too, since only the tested releases show their materialization handing
       each test to dbt's there.
    3. Each monitoring test is kept out of every run, the baseline included:
       with the package disabled it checks nothing, and with it enabled it
       reads and writes the package's history. Each is returned with its
       reason code, for the baseline's ``excluded``.

    A project without the package costs nothing here: it is read from the
    copy's installed packages before dbt is asked anything. Returns the tests
    left out and the warnings to add.
    """

    from . import elementary as elementary_mod
    from .build import DbtRunError
    from .package_overrides import _installed

    root = getattr(shadow, "shadow", None)
    if root is None or not any(
        name == elementary_mod.PACKAGE for name, _, _ in _installed(root)
    ):
        return [], []
    warnings: list[str] = []
    manifest = shadow.parse()
    # The copy is made inert the same way on any release (#1445); a release
    # dex was not run against is named rather than read as a known one.
    release_warning = elementary_mod.read(root, manifest).release_warning()
    if release_warning is not None:
        warnings.append(release_warning)
    dependents = elementary_mod.package_model_dependents(manifest)
    disabled = False
    if dependents:
        warnings.append(
            "the Elementary package's models stay enabled in the copy, because "
            f"{dependents[0]} refers to one and dbt would refuse the parse without "
            "them; the tests run under dbt's own test materialization and its "
            "monitoring tests are left out instead"
        )
    else:
        undo = shadow.disable_package_models(elementary_mod.PACKAGE)
        try:
            manifest = shadow.parse()
            disabled = not elementary_mod.read(root, manifest).enabled
        except DbtRunError:
            pass
        if not disabled:
            undo()
            manifest = shadow.parse()
            warnings.append(
                "dex could not disable the Elementary package's models in the "
                "copy, so they stay enabled; the tests run under dbt's own test "
                "materialization and its monitoring tests are left out instead"
            )
    # With the package disabled, its materialization hands each test to dbt's
    # on every release dex read; on another (#1445) nothing says it does, so
    # dbt's own is pinned as it is where the package stays enabled.
    if not disabled or elementary_mod.read(root, manifest).materialization == "unknown":
        why = (
            "the Elementary package stays enabled in this project's copy"
            if not disabled
            else "the installed Elementary release is not one dex was run against"
        )
        manifest = _pin_dbt_test_materialization(shadow, root, why)
    code = "elementary_disabled" if disabled else "elementary_history"
    left_out = [
        {
            "name": name,
            "reason_code": code,
            "reason": _ELEMENTARY_LEFT_OUT[code],
            "_reads": reads,
        }
        for name, reads in elementary_mod.monitoring_tests(manifest).items()
    ]
    return left_out, warnings


def _pin_dbt_test_materialization(shadow, root: Path, why: str) -> dict:
    """Set dbt's override flag in the copy so its own ``test`` materialization
    runs, and return the manifest; refuse where dbt will not parse the copy
    with it, or where the project still hands the tests to Elementary's."""

    from . import elementary as elementary_mod
    from .build import DbtRunError
    from .mutation import MutationError

    undo = shadow.set_project_flag(elementary_mod.OVERRIDE_FLAG, True)
    try:
        manifest = shadow.parse()
    except DbtRunError as exc:
        # dbt 1.12.5 refuses `flags:` in dbt_project.yml beside a legacy
        # `config:` block in profiles.yml, among others.
        undo()
        raise MutationError(
            f"{why}, so dex sets dbt's require_explicit_package_overrides_for_"
            "builtin_materializations there to run the tests under dbt's own test "
            f"materialization, and dbt would not parse the copy with it: {exc}"
        ) from exc
    if elementary_mod.read(root, manifest).materialization != "dbt":
        raise MutationError(
            f"{why}, and a test materialization in the project still hands "
            "every test to Elementary's, which needs the run hooks a mutation "
            "run cannot fire. Measuring would write to the dev target or fail "
            "every test, so dex does not run it"
        )
    return manifest


def _left_out_of(
    candidates: list[dict], selected: set[str], *, skip: set[str] = frozenset()
) -> tuple[list[dict[str, str]], list[str]]:
    """The candidates a run over ``selected`` would reach, and the warning.

    ``ShadowRun`` pins ``--indirect-selection eager``, which runs a test that
    reads any selected node, so a test is kept where one of the nodes it reads
    is selected. ``skip`` names tests the run already excludes for another
    reason (the downstream routing's), which are reported there instead.
    """

    left_out = [
        {key: value for key, value in entry.items() if key != "_reads"}
        for entry in candidates
        if set(entry["_reads"]) & selected and entry["name"] not in skip
    ]
    if not left_out:
        return [], []
    return left_out, [
        f"{len(left_out)} Elementary monitoring test(s) are not run against the "
        "baseline or any mutant; each is in data.baseline.excluded with its "
        "reason_code"
    ]


def _test_ids_named(manifest: dict, names: set[str]) -> set[str]:
    """The unique ids of the data tests named in ``names``.

    The left-out tests are keyed by name, the way a run's exclusions are, while
    ``runs_full_build`` compares unique ids."""

    if not names:
        return set()
    return {
        uid
        for uid, other in (manifest.get("nodes") or {}).items()
        if other.get("resource_type") == "test" and other.get("name") in names
    }


def _mutable_model(engine, shadow, model: str, mutation_mod):
    """The node to mutate, or the free refusal saying why this model is not one.

    Every check here is answered from the parse alone, before a connection is
    opened or a mutant is priced, because a model dex cannot mutate should cost
    nothing to ask about.
    """

    from ..dbt_project import load as load_project
    from ..model_versions import version_text

    view = load_project(shadow.project)
    name, version, path = _version_to_mutate(view, model, mutation_mod)
    if version is not None:
        model = f"{name}.v{version}"
    content = view.files[path].content
    if hasattr(shadow, "strip_semantic_models"):
        shadow.strip_semantic_models(name)
    # The header is appended rather than prepended: dbt gives a scalar config key
    # to the last `config()` call in a file, so a model declaring its own
    # `materialized` would otherwise win and the mutant would build a relation.
    shadow.write(path, content + "\n" + mutation_mod.EPHEMERAL_HEADER + "\n")
    manifest = shadow.compile(model)

    matches = [
        node
        for uid, node in manifest.get("nodes", {}).items()
        if uid.startswith("model.")
        and node.get("name") == name
        and (version is None or version_text(node.get("version")) == version)
    ]
    if not matches:
        raise mutation_mod.MutationError(f"dbt compiled no model named '{model}'")
    node = matches[0]
    if node.get("language") == "python":
        raise mutation_mod.MutationError(
            f"'{model}' is a Python model; mutation coverage plants defects in SQL"
        )
    if node.get("package_name") != manifest.get("metadata", {}).get("project_name"):
        raise mutation_mod.MutationError(
            f"'{model}' belongs to an installed package rather than this project, "
            "and dex does not mutate a package's own models"
        )
    if (node.get("config") or {}).get("sql_header"):
        raise mutation_mod.MutationError(
            f"'{model}' declares a sql_header, which only a materialization emits; "
            "an ephemeral mutant would run without it and the tests would fail for "
            "that reason rather than for the defect"
        )
    if (node.get("config") or {}).get("materialized") != "ephemeral":
        # The override is what keeps every mutant from writing a relation, so a
        # run must not proceed on a project where it silently did not apply.
        raise mutation_mod.MutationError(
            f"dex could not make '{model}' ephemeral for the run (it compiled as "
            f"{(node.get('config') or {}).get('materialized')}), and it will not "
            "run mutants that would materialize into your dev target"
        )
    return node, path


def _version_to_mutate(view, model: str, mutation_mod) -> tuple[str, str | None, str]:
    """The model name, version and file ``--mutate <model>`` names (#1374).

    ``orders.v2`` names one version of a versioned model, the label
    ``transform declare`` takes. A bare ``orders`` names the version an
    unversioned ``ref('orders')`` resolves to (its ``latest_version``), which
    is the version a reader of the model gets. A version's file stem
    (``orders_v2``) is refused with its label, as ``transform declare`` refuses
    it. The version is ``None`` for a model with no versions.
    """

    from .. import model_versions as mv
    from ..dbt_project import model_file

    files = {path: source.content for path, source in view.files.items()}
    vmap = mv.cached_version_map(files, view.model_paths)
    base, version = mv.split_label(model)
    versioned = mv.lookup(vmap, base)
    if versioned is None:
        if version is not None:
            raise mutation_mod.MutationError(
                f"'{model}' names a version, and the project declares no "
                f"versioned model '{base}'"
            )
        label = mv.label_for_stem(model, vmap)
        if label is not None:
            raise mutation_mod.MutationError(
                f"'{model}' is the file that builds '{label}', a version of a "
                f"versioned model; name it as '{label}'"
            )
        return model, None, model_file(view, model)
    item = versioned.version(version if version is not None else versioned.default)
    if item is None:
        raise mutation_mod.MutationError(
            f"'{model}' names version {version} of '{versioned.base}', which "
            f"lists versions {', '.join(v.v for v in versioned.versions)}"
        )
    if item.file is None:
        raise mutation_mod.MutationError(
            f"no file builds '{item.label}', so dbt compiles no such version"
        )
    if not item.file.endswith(".sql"):
        raise mutation_mod.MutationError(
            f"'{item.label}' is a Python model; mutation coverage plants defects in SQL"
        )
    return versioned.base, item.v, item.file


def _plan_mutants(
    shadow, node, model_path, cap, dialect, mutation_mod, *, select: str | None = None
):
    """The compiled model, references restored, and the defects to plant in it.

    Also the incremental branch's (#1132): returns ``(prepared, batch,
    reason)``, where ``batch.incremental`` holds the branch's mutants and
    ``reason`` says why a branch the model has was not read. ``select`` is
    what the copy was last compiled with, which the branch's compile restores.
    """

    parents = _parent_relations(shadow.manifest(), node, mutation_mod)
    prepared = mutation_mod.prepare(
        node.get("compiled_code") or "", dialect=dialect, parents=parents
    )
    incremental, reason = _incremental_program(
        shadow,
        node,
        model_path,
        parents,
        dialect,
        mutation_mod,
        select=select or node["name"],
    )
    if incremental is not None:
        prepared.notes.extend(
            note for note in incremental.notes if note not in prepared.notes
        )
    batch = mutation_mod.enumerate_mutants(prepared, cap=cap, incremental=incremental)
    return prepared, batch, reason


def _incremental_program(
    shadow, node, model_path, parents, dialect, mutation_mod, *, select: str
):
    """The model compiled with its ``is_incremental()`` branch taken, or why not.

    An ephemeral model is never incremental, so the compile every mutant comes
    from renders the branch false and the watermark never reaches it (#1132).
    This writes the model file with each ``is_incremental()`` call as ``true``
    and ``{{ this }}`` as a sentinel, compiles it, and puts the file back,
    compiling ``select`` again so everything after reads the copy exactly as it
    was. Returns ``(None, None)`` for a model with no branch, or one that is
    not incremental, whose branch never runs; ``(None, reason)`` when dbt or
    dex could not read the branch.
    """

    from .build import DbtRunError
    from .test_scaffold import _model_materialization

    view = shadow.view
    file = view.files.get(model_path) if view is not None else None
    if file is None:
        return None, None
    content = file.content
    source = mutation_mod.incremental_source(content)
    if source is None:
        return None, None
    if _model_materialization(view, node["name"], content, model_path) != (
        "incremental"
    ):
        return None, None

    header = "\n" + mutation_mod.EPHEMERAL_HEADER + "\n"
    compiled = None
    shadow.write(model_path, source + header)
    try:
        manifest = shadow.compile(select)
        compiled = (manifest.get("nodes", {}).get(node.get("unique_id")) or {}).get(
            "compiled_code"
        )
    except DbtRunError:
        compiled = None
    finally:
        shadow.write(model_path, content + header)
    shadow.compile(select)
    if not compiled:
        return None, (
            "dbt would not compile it with is_incremental() taken, so its "
            "comparisons and filters are not measured"
        )
    try:
        prepared = mutation_mod.prepare(
            compiled,
            dialect=dialect,
            parents=[
                *parents,
                mutation_mod.ParentRelation(
                    rendered=mutation_mod.THIS_SENTINEL, jinja="{{ this }}"
                ),
            ],
        )
    except mutation_mod.MutationError as exc:
        return None, f"dex could not read it ({exc})"
    return prepared, None


def _parent_relations(manifest: dict, node: dict, mutation_mod) -> list:
    """Each input of the model, as compiled SQL names it and as a ref."""

    parents = []
    for uid in node.get("depends_on", {}).get("nodes", []):
        parent = manifest.get("nodes", {}).get(uid) or manifest.get("sources", {}).get(
            uid
        )
        if parent is None:
            continue
        ephemeral = (parent.get("config") or {}).get("materialized") == "ephemeral"
        rendered = (
            f"{mutation_mod.DBT_CTE_PREFIX}{parent.get('alias') or parent['name']}"
            if ephemeral
            else parent.get("relation_name")
        )
        if not rendered:
            continue
        parents.append(
            mutation_mod.ParentRelation(
                rendered=rendered,
                jinja=_reference_jinja(parent, uid),
                ephemeral=ephemeral,
            )
        )
    return parents


def _reference_jinja(parent: dict, unique_id: str) -> str:
    """How a dbt file has to name this input for a unit test fixture to bind."""

    if unique_id.startswith("source."):
        return f"{{{{ source('{parent['source_name']}', '{parent['name']}') }}}}"
    if parent.get("version") is not None:
        return f"{{{{ ref('{parent['name']}', v={parent['version']}) }}}}"
    return f"{{{{ ref('{parent['name']}') }}}}"


#: The per-table line for the comparisons, which are priced as a group because
#: only the survivors will run one and nobody knows which those are yet.
_EQUIVALENCE_LINE = "(equivalence checks, if every mutant survives)"

#: The incremental branch's baseline run, keyed the way the run loop asks for
#: its price, and the per-table line its unit test runs are shown under.
_INCREMENTAL_BASELINE = "(incremental baseline)"
_INCREMENTAL_LINE = "(incremental branch unit tests)"


def _price_mutations(
    adapter,
    shadow,
    model_path,
    batch,
    node,
    mutation_mod,
    *,
    equivalence=None,
    reads: set[str] | None = None,
    skip: frozenset[str] | set[str] = frozenset(),
    incremental_tests: Sequence[IncrementalUnitTest] = (),
):
    """Price the whole batch upfront, per statement, as one number to confirm.

    Each mutant is priced as the statements the warehouse will actually run,
    which means splicing it into each test's compiled SQL rather than pricing the
    model alone: a mutant that drops a partition predicate scans more than the
    model it came from, and pricing the batch at the baseline's cost would
    under-report it. Under-reporting is the one direction a cost guard must never
    round.

    The equivalence checks go into the same number, priced as if every mutant
    survives. That is the ceiling, and the confirmed batch has to cover the
    ceiling rather than a guess at how strong the suite is.

    So does what the warehouse bills the batch as a whole (Snowflake's resume
    minimum and idle tail), as a line of its own and never in ``prices``: the
    stop rule asks the uptime model what is still owed instead, because that
    figure grows with the time between runs rather than with any one of them.

    Only the tests a run selects are priced: ``reads`` is the set of models the
    selection names (the mutated model, plus the downstream models the mutant
    is routed through), and a test reading none of them never runs, which is
    the same rule dbt's eager selection applies. ``skip`` names the tests the
    runs exclude by name (a downstream test that reads a relation the mutant
    cannot reach), which are priced at nothing for the same reason.

    Returns the total, the per-table lines the handshake shows, the price of
    each statement keyed the way the run loop asks for it, and notes.
    """

    from ..dbt_project import manifest_node_label

    translate = getattr(adapter, "compute_spend_translation", None)
    if translate is not None:
        translate(0.0)
    estimator = getattr(adapter, "query_estimate", None)
    if estimator is None:
        if equivalence is not None:
            equivalence.disable("the comparisons could not be priced upfront")
        return (
            None,
            {},
            {},
            ["connector exposes no estimator; the batch is not priced"],
        )

    manifest = shadow.manifest()
    tests = [
        test.get("compiled_code")
        for uid, test in manifest.get("nodes", {}).items()
        if test.get("resource_type") == "test"
        and test.get("compiled_code")
        and manifest_node_label(uid, test) not in skip
        and (
            reads is None
            or reads & set((test.get("depends_on") or {}).get("nodes") or [])
        )
    ]
    notes: list[str] = []
    if not tests:
        notes.append(
            "only unit tests read this model, and a unit test runs against "
            "fixtures rather than the warehouse, so the test runs price at zero"
        )

    def spliced(statement: str, body: str) -> str:
        return (
            mutation_mod.inline_into_test(
                statement,
                model_name=node.get("alias") or node["name"],
                body=body,
                dialect=adapter.dialect,
            )
            or statement
        )

    def price(body: str) -> float:
        total = 0.0
        for test_sql in tests:
            with contextlib.suppress(Exception):
                total += estimator(spliced(test_sql, body))
        return total

    per_table: dict[str, float] = {}
    prices: dict[str, float] = {}
    uptime = getattr(adapter, "warehouse_uptime", None)
    quoted = uptime.quote() if uptime is not None else 0.0
    if quoted > 0:
        per_table[UPTIME_LINE] = quoted
    if batch.mutants:
        with contextlib.suppress(Exception):
            per_table["(baseline)"] = prices["(baseline)"] = price(
                batch.identity_compiled
            )
    for mutant in batch.mutants:
        with contextlib.suppress(Exception):
            cost = price(mutant.compiled)
            per_table[f"{mutant.id} {mutant.operator}"] = prices[mutant.id] = cost
    branch = getattr(batch, "incremental", None)
    if branch is not None and branch.mutants and incremental_tests:
        # The branch runs only unit tests, which read their fixtures and never
        # the warehouse, so each of its runs is priced at zero, as a unit test
        # on the full build is. A line of its own says they are in the batch.
        per_table[_INCREMENTAL_LINE] = prices[_INCREMENTAL_BASELINE] = 0.0
        prices.update({mutant.id: 0.0 for mutant in branch.mutants})

    if equivalence is not None and equivalence.enabled:
        comparison = equivalence.compiled
        try:
            if not comparison:
                raise ValueError("no compiled comparison")
            self_check = estimator(comparison)
            checks = {
                mutant.id: estimator(spliced(comparison, mutant.compiled))
                for mutant in batch.mutants
            }
        except Exception:
            # On BigQuery this is a dry run, so a statement the warehouse would
            # refuse is found here for free rather than once per survivor.
            equivalence.disable(
                "the comparison could not be priced upfront, so no survivor is "
                "compared with the model on the dev data"
            )
        else:
            per_table[_EquivalenceCheck.SELF_CHECK] = prices[
                _EquivalenceCheck.SELF_CHECK
            ] = self_check
            per_table[_EQUIVALENCE_LINE] = sum(checks.values())
            prices.update(
                {f"{mutant_id} equivalence": cost for mutant_id, cost in checks.items()}
            )
            notes.append(
                "the equivalence checks are priced as if every mutant survives; "
                "only a survivor runs one, so the settled spend is at most this"
            )

    if not set(per_table) - {UPTIME_LINE}:
        return None, {}, {}, [*notes, "the batch could not be priced upfront"]
    return sum(per_table.values()), per_table, prices, notes


def _run_mutants(
    shadow,
    model_path,
    batch,
    *,
    model: str,
    paradigm,
    connector: str,
    store,
    ceiling: float | None,
    estimate: float | None,
    mutation_mod,
    prices: dict[str, float] | None = None,
    equivalence: _EquivalenceCheck | None = None,
    uptime=None,
    adapter=None,
    downstream: _DownstreamTests | None = None,
    incremental_tests: Sequence[IncrementalUnitTest] = (),
    full_tests: bool = True,
    settle_uptime: bool = True,
    on_meter=None,
    left_out: Sequence[dict[str, str]] = (),
    overrides: Mapping[str, str] | None = None,
):
    """The baseline, then one run per mutant, stopping if the budget runs out.

    ``left_out`` names tests kept out of every run, the baseline included, each
    with its ``reason_code`` and ``reason``; they are reported in the
    baseline's ``excluded`` beside the tests that did not pass there (#1307).

    ``overrides`` maps a unit test to what it overrides. A mutant is compiled
    with the project's own vars and macros, so one of those that fails the
    baseline is excluded for its overrides, not as a broken test (#1396).

    A survivor is compared with the model on the dev data straight after its
    own run, while its body is still the model file, so the comparison costs
    one dbt invocation and no rewrite.

    ``downstream`` widens every run, the baseline included, to the tests on the
    models the mutant is routed through, and tells :func:`classify` which tests
    those are so a catch there is kept apart from one by the model's own tests.

    ``incremental_tests`` are the unit tests that override ``is_incremental``
    to true. They run the branch rather than the full build, so the full
    build's runs leave them out and they run only against ``batch.incremental``
    afterwards (#1132). ``full_tests`` false means no other test runs the full
    build: its mutants then survive by construction, without a run.

    ``settle_uptime`` false leaves the warehouse's uptime overhead unsettled,
    for a caller that runs several of these behind one command and settles it
    once at the end (``maintain coverage --mutate``, #1284).
    """

    select = downstream.select if downstream is not None else model
    exclude = [
        *(downstream.exclude if downstream is not None else []),
        *sorted({f"unit_test:{test.select}" for test in incremental_tests}),
        *(entry["name"] for entry in left_out),
    ]
    below = set(downstream.tests) if downstream is not None else set()
    warnings: list[str] = []
    meter = _BatchSpend(
        paradigm=paradigm,
        connector=connector,
        store=store,
        ceiling=ceiling,
        prices=prices,
        fallback=(estimate or 0.0) / max(len(batch.mutants) + 1, 1),
        uptime=(
            uptime if uptime is not None else getattr(adapter, "warehouse_uptime", None)
        ),
        adapter=adapter,
    )
    if on_meter is not None:
        on_meter(meter)

    mutants: list[dict] = []
    counts = {
        "killed": 0,
        "caught_downstream": 0,
        "survived": 0,
        "rejected": 0,
        "not_run": 0,
    }
    baseline: dict[str, str] = {}
    # Listed whether or not the baseline runs: these are out of every run.
    left_out_entries = [{**entry, "status": "not_run"} for entry in left_out]
    excluded: list[dict[str, str]] = list(left_out_entries)
    tested = 0
    exhausted = False

    def stop(remaining) -> None:
        nonlocal exhausted
        exhausted = True
        for mutant in remaining:
            mutants.append(
                {**mutant.payload(), "status": "not_run", "equivalence": None}
            )
            counts["not_run"] += 1
        warnings.append(
            f"the confirmed budget covered {tested} of {len(batch.mutants)} "
            "mutants; the rest are reported as not_run. Re-run with a larger "
            "--budget, or narrow the run with --max-mutants"
        )

    if batch.mutants and full_tests and not meter.affords("(baseline)"):
        # Checked before the baseline, at the price this run computed: a
        # batch of models can reach one with too little left to start it.
        stop(batch.mutants)
    elif batch.mutants and full_tests:
        shadow.write(model_path, batch.identity)
        baseline_summary = shadow.test(select, exclude=exclude)
        meter.settle(baseline_summary, "(baseline)")
        baseline = _test_statuses(baseline_summary)
        overrides = overrides or {}
        excluded = [
            {
                "name": name,
                "status": status,
                "reason": _exclusion_reason(status, overrides.get(name)),
            }
            for name, status in sorted(baseline.items())
            if status != "pass"
        ] + left_out_entries
        if not any(status == "pass" for status in baseline.values()):
            overridden = sorted(set(baseline) & set(overrides))
            raise mutation_mod.MutationError(
                f"no test of '{model}' passes against the unmutated model, so there "
                "is nothing that could catch a defect. Build its parents first "
                f"(`transform build --select +{model}`) and fix the failing tests, "
                "then measure them"
                + (
                    ". " + ", ".join(overridden) + " set overrides, which a "
                    "mutant cannot honour: it is compiled once with the project's "
                    "own vars and macros"
                    if overridden
                    else ""
                )
            )

        if equivalence is not None:
            equivalence.run_self_check(meter, mutation_mod)

        for index, mutant in enumerate(batch.mutants):
            if not meter.affords(mutant.id):
                stop(batch.mutants[index:])
                break
            shadow.write(model_path, mutant.body)
            summary = shadow.test(select, exclude=exclude)
            tested += 1
            meter.settle(summary, mutant.id)
            verdict = mutation_mod.classify(
                baseline, _test_statuses(summary), downstream=below
            )
            counts[verdict.outcome] = counts.get(verdict.outcome, 0) + 1
            record = {
                **mutant.payload(),
                "status": verdict.outcome,
                "caught_by": verdict.caught_by,
                "caught_downstream_by": verdict.caught_downstream,
                "warn_only": verdict.warn_only,
                "equivalence": None,
            }
            mutants.append(record)
            if verdict.outcome != "survived" or equivalence is None:
                continue
            label = equivalence.check(meter, mutant.id, mutation_mod)
            record["equivalence"] = label.payload()
            record["suggested_test"] = mutation_mod.suggested_test(
                mutant.operator, label.status, frame=mutant.frame
            )
            if equivalence.out_of_budget:
                stop(batch.mutants[index + 1 :])
                break
    elif batch.mutants:
        # Every test of the model runs the incremental branch, so nothing runs
        # the full build: its defects survive by construction, and a run would
        # spend a dbt invocation each to say so.
        warnings.append(
            f"no test of '{model}' runs its full build (each one overrides "
            "is_incremental to true), so every defect planted in the full build "
            "survives by construction"
        )
        for mutant in batch.mutants:
            label = (
                equivalence.check(meter, mutant.id, mutation_mod)
                if equivalence is not None
                else None
            )
            mutants.append(
                {
                    **mutant.payload(),
                    "status": "survived",
                    "caught_by": [],
                    "caught_downstream_by": [],
                    "warn_only": False,
                    "equivalence": label.payload() if label is not None else None,
                }
            )
            counts["survived"] += 1

    incremental = None
    if batch.incremental is not None:
        incremental = _run_incremental(
            shadow,
            model_path,
            batch.incremental,
            model=model,
            tests=list(incremental_tests),
            meter=meter,
            mutation_mod=mutation_mod,
            exhausted=exhausted,
            warnings=warnings,
            overrides=overrides,
        )

    mutants.sort(key=lambda m: (_survivor_rank(m), m["id"]))
    # The model's own score counts a defect only downstream tests caught as a
    # miss, exactly as it did before they ran: its denominator and numerator
    # are what they would be without them.
    decided = counts["killed"] + counts["caught_downstream"] + counts["survived"]
    routed = downstream is not None and downstream.enabled
    if settle_uptime:
        warnings.extend(meter.settle_uptime())
    return {
        "baseline": {
            "tests": [
                {"name": name, "status": status}
                for name, status in sorted(baseline.items())
            ],
            "excluded": excluded,
        },
        "mutants": mutants,
        "counts": {"generated": len(batch.mutants), **counts},
        "score": (counts["killed"] / decided) if decided else None,
        "score_with_downstream": (
            (counts["killed"] + counts["caught_downstream"]) / decided
            if decided and routed
            else None
        ),
        "equivalence": equivalence.summary() if equivalence is not None else None,
        "incremental": incremental,
        "_meta": (meter.runs, meter.spend, warnings, meter.spent),
    }


def _run_incremental(
    shadow,
    model_path,
    branch,
    *,
    model: str,
    tests: list[IncrementalUnitTest],
    meter: _BatchSpend,
    mutation_mod,
    exhausted: bool,
    warnings: list[str],
    overrides: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """The incremental branch's mutants, against the tests that run the branch.

    Only a unit test that overrides ``is_incremental`` to true executes the
    branch, so those are the whole selection, and the baseline is the
    branch-taken model file rather than the full build. With no such test,
    nothing could catch a defect there, so every one survives without a run and
    names that test as the one to write (#1132).

    Its survivors are never compared on the dev data: the branch reads
    ``{{ this }}``, which is the model itself. Each says so in ``equivalence``,
    as ``not_checked`` with that reason, exactly as any survivor that was not
    compared does. Nothing is routed downstream, since a downstream test reads
    the full build.
    """

    counts = {"killed": 0, "survived": 0, "rejected": 0, "not_run": 0}
    mutants: list[dict] = []
    baseline: dict[str, str] = {}
    reason: str | None = None
    unchecked = mutation_mod.Equivalence.unchecked(
        mutation_mod.INCREMENTAL_NOT_COMPARED
    ).payload()

    def record(mutant, status: str, verdict=None) -> None:
        """Book one branch mutant's outcome into the counts and the report."""

        counts[status] = counts.get(status, 0) + 1
        mutants.append(
            {
                **mutant.payload(),
                "status": status,
                "caught_by": verdict.caught_by if verdict is not None else [],
                "warn_only": verdict.warn_only if verdict is not None else False,
                "equivalence": unchecked if status == "survived" else None,
            }
        )

    def not_run(remaining, why: str) -> None:
        """Report the remaining branch mutants not_run, with the reason why."""

        for mutant in remaining:
            record(mutant, "not_run")
        warnings.append(why)

    select = " ".join(sorted({f"unit_test:{test.select}" for test in tests}))
    ids = {test.unique_id for test in tests}

    def statuses(summary) -> dict[str, str]:
        """This model's branch tests' statuses, read by unique id.

        The selector matches a unit test by name, which is unique only per
        model, and on a versioned model it matches every version's instance.
        Only the instances that test this model and version may testify.
        """

        mine = [
            node
            for node in (summary or {}).get("nodes", [])
            if node.get("unique_id") in ids
        ]
        return _test_statuses({"nodes": mine})

    if not branch.mutants:
        pass
    elif not tests:
        reason = (
            f"no unit test of '{model}' overrides is_incremental to true, so "
            "nothing runs the branch and every defect planted in it survives"
        )
        for mutant in branch.mutants:
            record(mutant, "survived")
    elif exhausted or not meter.affords(_INCREMENTAL_BASELINE):
        reason = "the confirmed budget ran out before the incremental branch ran"
        not_run(
            branch.mutants,
            "the confirmed budget ran out before the incremental branch ran; its "
            "mutants are reported as not_run",
        )
    else:
        shadow.write(model_path, branch.identity)
        summary = shadow.test(select)
        meter.settle(summary, _INCREMENTAL_BASELINE)
        baseline = statuses(summary)
        if not any(status == "pass" for status in baseline.values()):
            reason = (
                "no unit test that overrides is_incremental to true passes against "
                "the unmutated branch, so nothing could catch a defect there"
            )
            not_run(
                branch.mutants,
                f"no unit test of '{model}' that overrides is_incremental to true "
                "passes against the unmutated branch, so its mutants are reported "
                "as not_run; fix those tests, then measure them",
            )
        else:
            for index, mutant in enumerate(branch.mutants):
                if not meter.affords(mutant.id):
                    not_run(
                        branch.mutants[index:],
                        f"the confirmed budget covered {index} of "
                        f"{len(branch.mutants)} incremental branch mutants; the "
                        "rest are reported as not_run",
                    )
                    break
                shadow.write(model_path, mutant.body)
                summary = shadow.test(select)
                meter.settle(summary, mutant.id)
                verdict = mutation_mod.classify(baseline, statuses(summary))
                record(mutant, verdict.outcome, verdict)

    mutants.sort(key=lambda m: (_survivor_rank(m), m["id"]))
    decided = counts["killed"] + counts["survived"]
    return {
        "tests": [test.name for test in tests],
        "reason": reason,
        "baseline": {
            "tests": [
                {"name": name, "status": status}
                for name, status in sorted(baseline.items())
            ],
            "excluded": [
                {
                    "name": name,
                    "status": status,
                    "reason": _exclusion_reason(status, (overrides or {}).get(name)),
                }
                for name, status in sorted(baseline.items())
                if status != "pass"
            ],
        },
        "mutants": mutants,
        "counts": {"generated": len(branch.mutants), **counts},
        "score": (counts["killed"] / decided) if decided else None,
        "cap": {
            "generated": len(branch.mutants),
            "considered": branch.considered,
            "elided": dict(branch.elided),
        },
    }


def _survivor_rank(mutant: dict) -> int:
    """Where a mutant sits in the report: the reader is choosing a test to write.

    Survivors lead, and among them the ones the dev data already tells apart
    come first, since an assertion over that data catches them today. An
    unlabelled survivor ranks above an equivalent one, because a comparison
    that never ran is no grounds for demoting it. A defect only downstream tests
    caught comes next: the model's own suite missed it, but nothing needs
    writing for it to stop shipping.
    """

    status = mutant.get("status")
    if status == "survived":
        label = (mutant.get("equivalence") or {}).get("status")
        return {"distinguishable": 0, "equivalent": 2}.get(label, 1)
    return {"caught_downstream": 3, "not_run": 4, "rejected": 5, "killed": 6}.get(
        status, 9
    )


class _BatchSpend:
    """What one mutation batch has spent, and the rule that stops it.

    A class because it carries state across every dbt invocation in the batch:
    the running total the stop rule reads, the merged spend the envelope
    reports, and the run count. Each statement asks it two things in order,
    whether the next one fits and then what the finished one billed, and one
    object answering both is what keeps the loop from threading the paradigm,
    the connector, the store and the ceiling through every call.

    Prices are per statement, keyed ``(baseline)``, a mutant's id, or
    ``<id> equivalence``. A statement with no price of its own falls back to an
    even share of the batch estimate.

    ``uptime`` is the adapter's model of what the warehouse bills the batch
    beyond its statements (Snowflake's resume minimum, the time between dbt
    invocations while the warehouse stays up, and the idle tail), or ``None``
    where the warehouse bills statement time. It is told each run and asked what
    is still owed, so the stop rule leaves room for it.
    """

    def __init__(
        self,
        *,
        paradigm,
        connector: str,
        store,
        ceiling: float | None,
        prices: dict[str, float] | None = None,
        fallback: float = 0.0,
        uptime=None,
        adapter=None,
    ):
        self._paradigm = paradigm
        self._connector = connector
        self._store = store
        self._ceiling = ceiling
        self._prices = prices or {}
        self._fallback = fallback
        self._uptime = (
            uptime if uptime is not None else getattr(adapter, "warehouse_uptime", None)
        )
        self._adapter = adapter
        self._spent = 0.0
        self.spend: dict[str, float | None] | None = None
        self.runs = 0

    def affords(self, key: str) -> bool:
        """Whether the next statement still fits inside the confirmed budget."""

        from ..envelope import Paradigm

        if self._paradigm is Paradigm.FREE_LOCAL or self._ceiling is None:
            return True
        owed = self._uptime.pending() if self._uptime is not None else 0.0
        return self._spent + owed + self._price(key) <= self._ceiling

    def settle(self, summary: dict | None, key: str) -> None:
        """Ledger one finished dbt invocation and add it to the running total."""

        self.runs += 1
        run_spend, _ = _settle_dbt_spend(
            summary or {},
            [],
            paradigm=self._paradigm,
            connector=self._connector,
            store=self._store,
            estimate=None,
            command="transform test",
        )
        # An unknown settlement counts at its estimate, so the guard never rounds
        # spend down on the way to deciding it can afford another run.
        self._spent += _spent_in_run(
            run_spend, self._paradigm, fallback=self._price(key)
        )
        self.spend = _merge_spend(self.spend, run_spend)
        if self._uptime is not None and summary:
            self._uptime.observe(
                _execution_seconds(summary), span=summary.get("elapsed_seconds")
            )

    def settle_uptime(self) -> list[str]:
        """Book what the warehouse billed the batch beyond its statements, as
        one more row of this command's own (no estimate, like the runs'), and
        add it to the batch's spend. Returns the notes that explain it."""

        from ..guards.cost_guard import spend_field

        notes: list[str] = []
        if self._uptime is not None:
            overhead, notes = self._uptime.settle()
            if overhead > 0:
                self.spend = _merge_spend(
                    self.spend,
                    _record_build_spend(
                        self._store,
                        self._connector,
                        overhead,
                        self._paradigm,
                        command="transform test",
                    ),
                )
        translate = getattr(self._adapter, "compute_spend_translation", None)
        if translate is not None and self.spend is not None:
            self.spend.update(
                translate(self.spend.get(spend_field(self._paradigm)) or 0.0)
            )
        return notes

    @property
    def spent(self) -> float:
        """What the batch's runs have billed so far, in the paradigm's unit."""

        return self._spent

    def _price(self, key: str) -> float:
        return self._prices.get(key, self._fallback)


class _DownstreamTests:
    """The tests on the models downstream of the mutant, and how a run reaches them.

    A defect in an intermediate model ships only if every test in the project
    misses it, and the tests most likely to pin what a model feeds are often on
    the mart that reads it. dex routes each mutant to them the way it keeps the
    mutant from materializing: every model downstream that can carry it is made
    ephemeral in the copy too, so dbt inlines the whole chain, mutant at the
    bottom, into each of their tests, and nothing is built.

    A class for the same reason :class:`_EquivalenceCheck` is one: it decides
    once whether the routing is on and holds that decision, with its reason,
    for the selection every run uses, the pricing, and the envelope. Off is a
    state with a reason, never an absence.

    ``direct`` names the model's own tests, which are what they always were.
    ``tests`` names the downstream tests that run, and ``exclude`` is what the
    selection drops: a unit test on a downstream model (it reads its fixtures,
    never the mutant), and a test that also reads a downstream relation the
    mutant cannot reach, since that relation still holds the unmutated rows
    and the test would compare two versions of the model with each other.
    """

    def __init__(
        self,
        model: str,
        direct: set[str],
        *,
        requested: bool | None,
        reason: str | None = None,
    ):
        self.model = model
        self.model_id = ""
        self.routed_ids: list[str] = []
        self.direct = direct
        self.requested = requested
        self.reason = reason
        self.models: list[str] = []
        self.tests: list[str] = []
        self.exclude: list[str] = []
        self.excluded: list[dict[str, str]] = []
        self.cut: list[dict[str, str]] = []
        self.elided = 0
        self.opt_in = False

    @classmethod
    def prepare(
        cls,
        shadow,
        node: dict,
        *,
        model: str,
        requested: bool | None,
        paradigm,
        connector: str,
        mutation_mod,
    ) -> _DownstreamTests:
        """Make the downstream models ephemeral in the copy, or say why not.

        Read from the manifest the model's own compile already wrote, so a run
        with nothing downstream, or one where the routing is off, costs no
        further dbt invocation. Where it is on, the rewritten models are
        compiled with the model before anything is priced, and the routing is
        dropped, with every file put back, if dbt would not compile them or
        compiled any of them as anything but ephemeral: a model downstream must
        never be the reason the copy stops compiling, and must never be built.
        """

        from ..dbt_project import manifest_node_label
        from ..envelope import Paradigm
        from .build import DbtRunError

        manifest = shadow.manifest()
        nodes = manifest.get("nodes", {})
        direct_ids = set(_attached_tests(manifest, node))
        direct = {manifest_node_label(uid, nodes.get(uid)) for uid in direct_ids}
        check = cls(model, direct, requested=requested)
        check.model_id = node.get("unique_id", "")
        if requested is False:
            check.reason = "the downstream tests are off (--no-downstream)"
            return check
        if requested is None and paradigm is not Paradigm.FREE_LOCAL:
            check.opt_in = True
            check.reason = (
                f"running the tests of the models downstream of '{model}' costs "
                f"{connector} spend, since each one recomputes the mutant beneath "
                "it, so it is opt-in: re-run with --downstream to price them into "
                "the same batch"
            )
            return check

        unique_id = node.get("unique_id", "")
        closure = mutation_mod.downstream_closure(manifest, unique_id)
        check.cut = [
            {"name": entry["name"], "reason": entry["reason"]} for entry in closure.cut
        ]
        check.elided = closure.elided
        eligible = set(closure.eligible)
        stale = _descendants(manifest, unique_id) - eligible

        for uid, test in sorted(nodes.items()):
            if test.get("resource_type") != "test" or uid in direct_ids:
                continue
            reads = set((test.get("depends_on") or {}).get("nodes") or [])
            if not reads & eligible:
                continue
            name = manifest_node_label(uid, test)
            unreachable = sorted(reads & stale)
            if unreachable:
                other = manifest_node_label(unreachable[0], nodes.get(unreachable[0]))
                check.exclude.append(name)
                check.excluded.append(
                    {
                        "name": name,
                        "reason": (
                            f"it also reads {other}, which the mutant cannot "
                            "reach, so it would compare the mutant with the "
                            "unmutated model"
                        ),
                    }
                )
                continue
            check.tests.append(name)
        for uid, unit in sorted((manifest.get("unit_tests") or {}).items()):
            if uid in direct_ids:
                continue
            reads = set((unit.get("depends_on") or {}).get("nodes") or [])
            if not reads & eligible:
                continue
            name = unit.get("name") or manifest_node_label(uid)
            check.exclude.append(f"unit_test:{name}")
            check.excluded.append(
                {
                    "name": manifest_node_label(uid),
                    "reason": (
                        "a unit test reads its fixtures rather than the model "
                        "beneath it, so it cannot see the mutant"
                    ),
                }
            )

        if not check.tests:
            check.exclude = []
            if not closure.eligible and not closure.cut:
                check.reason = f"no model in this project reads '{model}'"
            elif not closure.eligible:
                first = closure.cut[0]
                check.reason = (
                    f"no model downstream of '{model}' can carry the mutant: "
                    f"{first['name']}: {first['reason']}"
                )
            else:
                check.reason = (
                    f"the models downstream of '{model}' have no data tests that "
                    "would read the mutant"
                )
            return check

        labels = [manifest_node_label(uid, nodes.get(uid)) for uid in closure.eligible]
        originals: dict[str, str] = {}
        root = shadow.shadow
        try:
            for uid in closure.eligible:
                path = posix((nodes.get(uid) or {}).get("original_file_path"))
                text = (root / path).read_text(encoding="utf-8")
                shadow.write(path, text + "\n" + mutation_mod.EPHEMERAL_HEADER + "\n")
                originals[path] = text
        except Exception:
            check._restore(shadow, originals, model)
            check.reason = (
                f"dex could not rewrite the models downstream of '{model}' in the "
                "copy, so only its own tests run"
            )
            return check

        select = " ".join([model, *labels])
        try:
            compiled = shadow.compile(select)
        except DbtRunError:
            check._restore(shadow, originals, model)
            check.reason = (
                f"the models downstream of '{model}' would not compile as "
                "ephemeral in the copy, so only its own tests run"
            )
            return check
        for uid, label in zip(closure.eligible, labels, strict=True):
            materialized = (
                (compiled.get("nodes", {}).get(uid) or {}).get("config") or {}
            ).get("materialized")
            if materialized != "ephemeral":
                check._restore(shadow, originals, model)
                check.reason = (
                    f"dex could not make '{label}' ephemeral for the run (it "
                    f"compiled as {materialized}), and it will not route a mutant "
                    "through a model that would materialize into your dev target"
                )
                return check
        check.models = labels
        check.routed_ids = list(closure.eligible)
        return check

    @property
    def enabled(self) -> bool:
        return self.reason is None

    @property
    def select(self) -> str:
        """The one ``--select`` every run uses: the model, plus the routed chain."""

        return " ".join([self.model, *self.models]) if self.enabled else self.model

    @property
    def selected_ids(self) -> set[str]:
        """The models the selection names, by unique id, for pricing."""

        return {self.model_id, *(self.routed_ids if self.enabled else [])}

    @property
    def excluded_names(self) -> set[str]:
        return {entry["name"] for entry in self.excluded} if self.enabled else set()

    def no_tests_hint(self) -> str:
        """What to add to the no-tests refusal when downstream tests were not run."""

        if not self.opt_in:
            return ""
        return ". Tests on the models downstream of it count too, with --downstream"

    def warnings(self, counts: dict) -> list[str]:
        caught = counts.get("caught_downstream", 0)
        if not self.enabled or not caught:
            return []
        return [
            f"{caught} planted defect(s) the model's own tests missed were caught "
            "by tests on the models downstream of it, so they could not ship. "
            "data.score still counts them as misses, since it answers for the "
            "model's own suite; data.score_with_downstream counts them as caught"
        ]

    def summary(self) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "requested": self.requested,
            "reason": self.reason,
            "models": list(self.models),
            "tests": sorted(self.tests) if self.enabled else [],
            "excluded": self.excluded if self.enabled else [],
            "cut": self.cut,
            "elided": self.elided,
        }

    def _restore(self, shadow, originals: dict[str, str], model: str) -> None:
        for path, text in originals.items():
            shadow.write(path, text)
        # Nothing downstream runs now, so nothing downstream may count: not as
        # a test that answers for a model with none of its own, and not in
        # the selection.
        self.tests = []
        self.exclude = []
        self.excluded = []
        if originals:
            shadow.compile(model)


def _descendants(manifest: dict, unique_id: str) -> set[str]:
    """Every node downstream of ``unique_id``, transitively, through ``child_map``.

    The manifest's graph, not the project graph: the static graph answers for a
    plan not yet applied and the manifest for what runs (#1714). This reads the
    tests a mutant build would run, which only the manifest holds."""

    children = manifest.get("child_map") or {}
    found: set[str] = set()
    frontier = [unique_id]
    while frontier:
        frontier = [
            child
            for parent in frontier
            for child in children.get(parent, [])
            if child not in found
        ]
        found.update(frontier)
    return found


class _EquivalenceCheck:
    """Whether each survivor's output differs from the model's on the dev data.

    A class because the self-check decides once, for the whole batch, whether
    any comparison can be trusted: a model that does not reproduce its own
    output (a ``random()``, a uuid, a ``row_number()`` over ties) would make
    every survivor look different from it. Every check after that reads the
    decision, and the tally the summary reports accumulates across them.

    Built through :meth:`prepare`, which either writes the twin and the
    comparison node into the copy or records why the check is off. Off is a
    state with a reason, never an absence, because a survivor that was not
    compared must say so rather than read as either label.
    """

    SELF_CHECK = "(equivalence self-check)"

    def __init__(self, shadow=None, *, reason: str | None = None):
        self._shadow = shadow
        self.reason = reason
        self.requested = reason is None
        self.compiled: str | None = None
        self.self_check: str | None = None
        self.out_of_budget = False
        self._tally = {"distinguishable": 0, "equivalent": 0, "not_checked": 0}

    @classmethod
    def prepare(
        cls,
        shadow,
        node: dict,
        model_path: str,
        batch,
        *,
        select: str,
        requested: bool | None,
        paradigm,
        connector: str,
        mutation_mod,
    ) -> _EquivalenceCheck:
        """Write the twin and the comparison beside the model, or say why not.

        Both files are compiled together with the model before anything runs.
        That is the parse check, since a node dex added must never be the reason
        the copy stops parsing and the tests stop running; it is also what puts
        the comparison's compiled SQL in the manifest for pricing, next to the
        tests', which a compile of the comparison alone would drop.
        """

        from ..adapters import get_dialect
        from ..envelope import Paradigm
        from .build import DbtRunError

        free = paradigm is Paradigm.FREE_LOCAL
        if requested is False:
            return cls(reason="the equivalence check is off (--no-check-equivalence)")
        # Asked before the opt-in: inviting a re-run with --check-equivalence on
        # a connector with no comparison sends the caller to a second refusal.
        comparison = mutation_mod.equivalence_model(
            _reference_jinja(node, node.get("unique_id", "")), get_dialect(connector)
        )
        if comparison is None:
            return cls(
                reason=(f"dex has no verified whole-row comparison for {connector} yet")
            )
        if requested is None and not free:
            return cls(
                reason=(
                    f"comparing a survivor with the model costs {connector} spend, "
                    "so it is opt-in: re-run with --check-equivalence to price the "
                    "comparisons into the same batch"
                )
            )
        names = {
            other.get("name") for other in shadow.manifest().get("nodes", {}).values()
        }
        taken = sorted(
            {mutation_mod.BASELINE_TWIN, mutation_mod.EQUIVALENCE_NODE} & names
        )
        if taken:
            return cls(
                reason=(
                    f"this project already has a node named {taken[0]}, which the "
                    "comparison needs for itself"
                )
            )

        folder = Path(model_path).parent
        twin_path = (folder / f"{mutation_mod.BASELINE_TWIN}.sql").as_posix()
        node_path = (folder / f"{mutation_mod.EQUIVALENCE_NODE}.sql").as_posix()
        shadow.write(
            twin_path, mutation_mod.twin_model(batch.identity, group=node.get("group"))
        )
        shadow.write(node_path, comparison)
        try:
            manifest = shadow.compile(f"{select} {mutation_mod.EQUIVALENCE_NODE}")
        except DbtRunError:
            shadow.remove(twin_path)
            shadow.remove(node_path)
            shadow.compile(select)
            return cls(
                reason=(
                    "the comparison would not compile in this project, so no "
                    "survivor is compared with the model on the dev data"
                )
            )
        check = cls(shadow)
        for other in manifest.get("nodes", {}).values():
            if other.get("name") == mutation_mod.EQUIVALENCE_NODE:
                check.compiled = other.get("compiled_code")
        return check

    @property
    def enabled(self) -> bool:
        return self.reason is None

    def disable(self, reason: str) -> None:
        if self.reason is None:
            self.reason = reason

    def run_self_check(self, meter: _BatchSpend, mutation_mod) -> None:
        """Compare the unmutated model with its twin, while the model file holds it.

        Anything but no difference at all means the model does not reproduce its
        own output on the dev data, and a difference between a mutant and the
        model would then be no evidence of anything.
        """

        if not self.enabled:
            return
        if not meter.affords(self.SELF_CHECK):
            self.disable(
                "the confirmed budget ran out before the self-check, so no "
                "survivor is compared with the model on the dev data"
            )
            return
        summary, rows = self._shadow.show(mutation_mod.EQUIVALENCE_NODE)
        meter.settle(summary, self.SELF_CHECK)
        measured = mutation_mod.read_equivalence(rows)
        if measured is None:
            self.self_check = "failed"
            self.disable(
                "the comparison did not run against the unmutated model on the dev "
                "target, so no survivor could be compared with it"
            )
            return
        if measured.status != "equivalent":
            self.self_check = "not_reproducible"
            differing = (measured.only_in_mutant or 0) + (
                measured.only_in_baseline or 0
            )
            self.disable(
                "the unmutated model does not reproduce its own output on the dev "
                f"data ({differing} row(s) differ between two evaluations of it, "
                "as a random(), a uuid, or a row_number() over ties would cause), "
                "so a difference from it would not be evidence"
            )
            return
        self.self_check = "reproducible"

    def check(self, meter: _BatchSpend, mutant_id: str, mutation_mod):
        """Label one survivor, whose body is the model file right now."""

        key = f"{mutant_id} equivalence"
        if self.enabled and not meter.affords(key):
            self.out_of_budget = True
            return self._count(
                mutation_mod.Equivalence.unchecked(
                    "the confirmed budget ran out before this survivor's "
                    "comparison with the model"
                )
            )
        if not self.enabled:
            return self._count(mutation_mod.Equivalence.unchecked(self.reason))
        summary, rows = self._shadow.show(mutation_mod.EQUIVALENCE_NODE)
        meter.settle(summary, key)
        measured = mutation_mod.read_equivalence(rows)
        if measured is None:
            return self._count(
                mutation_mod.Equivalence.unchecked(
                    "the comparison did not run on the dev target for this mutant"
                )
            )
        return self._count(measured)

    def summary(self) -> dict[str, Any]:
        return {
            "checked": self.requested,
            "self_check": self.self_check,
            **self._tally,
            "reason": self.reason,
        }

    def _count(self, label):
        self._tally[label.status] = self._tally.get(label.status, 0) + 1
        return label


def _refresh_session_total(spend, gate, store, paradigm, connector):
    """Settle the gate, then re-read the day's total the envelope will report.

    A build settles its gate before reading the ledger back for the same reason:
    the reservation is headroom the command is holding, not spend it has
    incurred, so a total read while it stands reports work nobody did. This
    command holds one reservation across N runs, which makes the overstatement
    exactly the whole batch estimate rather than a rounding difference.
    """

    from ..envelope import Paradigm
    from ..guards.cost_guard import ledger_field, utc_day_start

    if gate is None or spend is None or paradigm is Paradigm.FREE_LOCAL:
        return spend
    gate.settle()
    with contextlib.suppress(Exception):
        spend = {
            **spend,
            "session_spent_today": store.spend_since(
                utc_day_start(), field=ledger_field(paradigm), connector=connector
            ),
        }
    return spend


def _test_statuses(summary: dict | None) -> dict[str, str]:
    """Each test node's status, keyed by the name a caller would recognize."""

    if not summary:
        return {}
    return {
        node["name"]: node["status"]
        for node in summary.get("nodes", [])
        if str(node.get("unique_id", "")).startswith(("test.", "unit_test."))
    }


def _exclusion_reason(status: str, overrides: str | None = None) -> str:
    if overrides:
        return (
            f"this test overrides {overrides}, and a mutant is compiled once with "
            "the project's own values, so the override cannot reach it; the test "
            "can fail here and still pass in a build, so it is left out for its "
            "overrides, not as a broken test"
        )
    if status == "error":
        return (
            "this test could not run against the unmutated model, so it cannot "
            "testify about a mutant either"
        )
    return (
        "this test was already failing before anything was mutated; counting it "
        "as a catch would report the suite as strong because it is broken"
    )


def _spent_in_run(spend: dict | None, paradigm, *, fallback: float) -> float:
    from ..guards.cost_guard import spend_field

    if not spend:
        return fallback
    value = spend.get(spend_field(paradigm))
    # Unknown settlement counts at the estimate rather than at zero.
    return fallback if value is None else float(value)


#: Spend keys that are a reading of the world rather than this command's own
#: contribution to it, so the newest answer replaces the previous one instead of
#: being added to it. Summing `session_spent_today` across nine runs reported a
#: day's total nine times over, which is the one direction a spend report must
#: not err in.
_SPEND_LATEST_WINS = {"session_spent_today", "reserved"}


def _merge_spend(running: dict | None, latest: dict | None) -> dict | None:
    """Accumulate what a sequence of dbt runs billed into one command's spend.

    Three kinds of key and three rules, because a spend payload is not uniformly
    additive. What each run billed sums. A reading of the day's cumulative total
    is already cumulative, so the latest one wins. The two flags are claims about
    the whole command: it settled only if every run did, and its settlement is
    unknown if any run's was, which is why they are combined rather than added.
    Booleans are integers in Python, so an additive rule silently turned
    ``settled: true`` into ``settled: 9``.
    """

    if latest is None:
        return running
    if running is None:
        return dict(latest)
    merged = dict(running)
    for key, value in latest.items():
        previous = merged.get(key)
        if isinstance(value, bool) or isinstance(previous, bool):
            if key == "unknown_settlement":
                merged[key] = bool(previous) or bool(value)
            else:
                merged[key] = bool(previous) and bool(value)
        elif key in _SPEND_LATEST_WINS:
            merged[key] = value if value is not None else previous
        elif isinstance(value, (int, float)) and isinstance(previous, (int, float)):
            merged[key] = previous + value
        elif previous is None:
            merged[key] = value
    return merged


def cmd_compare(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    """``transform compare``: one model before and after a plan."""

    from .refactor_compare import compare

    try:
        return to_envelope(
            compare(
                engine,
                getattr(args, "plan_id", None),
                model=getattr(args, "model", None),
                column_mapping=_column_map(getattr(args, "map", None)),
                key_columns=_key_columns_arg(getattr(args, "key", None)),
                target=getattr(args, "target", None),
                accepted_type_changes=getattr(args, "accept_type", None),
                expectation=_expectation_arg(args),
            )
        )
    except ValueError as exc:
        return env.error_for(exc, **_resolution_error(exc))


def _key_columns_arg(values: Sequence[str] | None) -> list[str] | None:
    """Expand comma-separated ``--key`` values while preserving repeats."""

    if values is None:
        return None

    return [column.strip() for value in values for column in value.split(",")]


def _expectation_arg(args: argparse.Namespace) -> str | None:
    """``--expect``'s JSON, inline or read from ``--expect-file`` (``-`` is stdin)."""

    inline = getattr(args, "expect", None)
    path = getattr(args, "expect_file", None)
    if path is None:
        return inline
    if path == "-":
        return sys.stdin.read()
    try:
        return Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"--expect-file could not be read: {exc}") from exc


def _column_map(pairs: list[str] | None) -> dict[str, str] | None:
    """``--map old=new`` pairs as the comparator's mapping."""

    if not pairs:
        return None
    mapping: dict[str, str] = {}
    for pair in pairs:
        old, separator, new = pair.partition("=")
        if not separator or not old or not new:
            raise ValueError(f"--map takes old=new, got {pair!r}")
        if old in mapping:
            raise ValueError(f"--map names '{old}' twice")
        mapping[old] = new
    return mapping


def cmd_test(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    from .mutation import MutationError
    from .test_scaffold import TestScaffoldError

    scaffold = getattr(args, "scaffold", None)
    mutate = getattr(args, "mutate", None)
    check_equivalence = getattr(args, "check_equivalence", None)
    downstream = getattr(args, "downstream", None)
    try:
        if scaffold and mutate:
            raise ValueError(
                "--scaffold writes a unit test and --mutate measures the tests "
                "that exist; run one, then the other"
            )
        if check_equivalence is not None and not mutate:
            raise ValueError(
                "--check-equivalence and --no-check-equivalence label the "
                "survivors of a mutation run, so they need --mutate <model>"
            )
        if downstream is not None and not mutate:
            raise ValueError(
                "--downstream and --no-downstream decide which tests answer for "
                "a mutation run, so they need --mutate <model>"
            )
        if mutate:
            return to_envelope(
                test_mutations(
                    engine,
                    mutate,
                    max_mutants=getattr(args, "max_mutants", None),
                    target=getattr(args, "target", None),
                    check_equivalence=check_equivalence,
                    downstream=downstream,
                )
            )
        result = test_scaffold(engine, scaffold)
        return to_envelope(result, hints=plan_hint(result))
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except (ValueError, TestScaffoldError, MutationError) as exc:
        return env.error_for(exc)


def apply(
    engine: DexEngine,
    plan_id: str | None = None,
    *,
    accept_population_change: str | None = None,
) -> ApplyResult:
    """Write a stored plan's edits into the dbt project.

    A file that changed after the plan was made is a conflict, not an overwrite:
    human edits are authoritative, so the result comes back with conflicts and
    nothing written until the caller confirms deliberately.

    A plan that changes a model's population with no assumption recording it
    is refused (#1230): re-plan with an assumption naming the column it governs,
    or pass ``accept_population_change`` with the reason, which is recorded on
    the plan and reported by its ``--for-plan`` build.
    """

    # No id means the latest unapplied plan of any kind: apply does not dispatch
    # on kind, a plan is a plan (a semantic plan applies the same way a model plan
    # does). An empty id is refused rather than read as no id (#1103).
    _reject_blank(
        accept_population_change,
        "--accept-population-change",
        "state why the population change is intended, or record an assumption "
        "naming the column it governs and plan again",
    )
    store, plan_id, resolved = _resolve_plan_id(engine, plan_id, "applying a plan")
    with _naming_resolution(resolved):
        return _apply_stored(
            engine,
            store,
            plan_id,
            resolved,
            accept_population_change=accept_population_change,
        )


def _population_gate(
    store: Store, stored: Any, plan_id: str, accept: str | None
) -> dict[str, Any] | None:
    """Refuse an undeclared population change, or record its acceptance.

    Returns the acceptance the plan carries, if any. Free: it reads only what
    the plan recorded when it was made.
    """

    from .scope_gate import accepted_key, undeclared_population_changes

    if stored.edit_target != "project":
        return None
    pending = undeclared_population_changes(stored.change_scope)
    acceptance = stored.population_acceptance
    taken = {
        accepted_key(entry)
        for entry in (acceptance or {}).get("changes") or []
        if isinstance(entry, dict)
    }
    open_ = [entry for entry in pending if accepted_key(entry) not in taken]
    if not open_:
        return acceptance
    if accept is None:
        named = "; ".join(
            f"{entry['model']} ({entry.get('kind', 'population')}"
            + (
                f" reading {', '.join(entry['columns'])}"
                if entry.get("columns")
                else ""
            )
            + (", re-driven" if entry.get("reason") == "redriven" else "")
            + ")"
            for entry in open_[:5]
        )
        more = f" and {len(open_) - 5} more" if len(open_) > 5 else ""
        raise UndeclaredPopulationChangeError(
            "this plan changes which rows a model holds and no assumption records "
            f"it: {named}{more}. A general filter changes aggregates; whether a "
            "roster or lookup also loses those rows is a decision to record, "
            "never a side effect. If the request asks for it, add an assumption "
            "naming the `column` it governs (a re-driven model needs one at "
            "`request` or `contract` tier) and plan again; otherwise undo it. To "
            'apply anyway, re-run with --accept-population-change "<reason>", '
            "which is recorded on the plan (data.undeclared_population_changes)",
            open_,
            plan_id,
        )
    acceptance = {
        "reason": accept.strip(),
        "accepted_at": datetime.now(UTC).isoformat(),
        "changes": [*((acceptance or {}).get("changes") or []), *open_],
    }
    stored.population_acceptance = acceptance
    store.save_plan(stored)
    return acceptance


def _refresh_baseline_ready(engine: DexEngine, store: Store, stored: Any) -> None:
    """Re-read, at apply, whether each rewritten model's baseline would build.

    The offer recorded it when the plan was made; a repair built since then
    makes it ready, and applying is the last moment the comparison could have
    run (#1230). Free: the latest run results and the manifest beside them.
    Best effort: a readiness that cannot be read keeps what the offer recorded.
    """

    models = getattr(stored, "refactor_models", None) or {}
    if not models or stored.edit_target != "project":
        return
    with contextlib.suppress(Exception):
        # Here, not at the top: it loads the SQL parser, which a semantic-layer
        # apply in an install without the SQL extra does not have.
        from .refactor_compare import _blocked_parents

        project = engine.project_dir()
        stored.refactor_baseline_ready = {
            model: not _blocked_parents(project, model, set()) for model in models
        }
        store.save_plan(stored)


def _apply_stored(
    engine: DexEngine,
    store: Store,
    plan_id: str,
    resolved: dict[str, Any] | None,
    *,
    accept_population_change: str | None = None,
) -> ApplyResult:
    """:func:`apply` once the plan id is settled."""

    resolution_warnings = _resolution_warnings(resolved)
    repo_root = engine.require_repo_root("applying a plan")
    stored = store.load_plan(plan_id)
    acceptance = _population_gate(store, stored, plan_id, accept_population_change)
    _refresh_baseline_ready(engine, store, stored)
    if acceptance is None and accept_population_change is not None:
        resolution_warnings = [
            *resolution_warnings,
            "--accept-population-change was given, but this plan records no "
            "undeclared population change, so nothing was accepted",
        ]
    semantic_layer = None
    if stored.edit_target == "semantic":
        candidate = engine.semantic_catalog_source()
        if isinstance(candidate, SemanticEditTarget):
            semantic_layer = candidate
    elif stored.edit_target == "orchestration":
        # An eject (#1751): its surface is the files it named, under the
        # orchestration project it recorded.
        from .orchestration_eject import target_for

        semantic_layer = target_for(engine, stored)
    outcome: PlanApplyResult = plans_mod.apply(
        plan_id,
        repo_root,
        store=store,
        confirmed=engine.confirmed,
        # A plan is applied through the format it was planned against, so a
        # format that placed an edit into its own keyspace is the one that writes
        # it. `None` here is a format declining the write tier, and falls back to
        # dbt's writer, which is where every plan went before the seam.
        project_format=(
            None if stored.edit_target != "project" else engine.editable_project()
        ),
        semantic_layer=semantic_layer,
        orchestration=_orchestration_surface(engine, repo_root),
    )
    conflicts = [c.model_dump(mode="json") for c in outcome.conflicts]
    if outcome.conflicts and not outcome.written:
        from ..results import ConfirmationRequest

        return ApplyResult(
            plan_id=plan_id,
            resolved_plan=resolved,
            warnings=resolution_warnings,
            conflicts=conflicts,
            diffs=outcome.diffs,
            # Not a spend confirmation but the same shape: a priced-out ask the
            # caller has to accept before anything is overwritten.
            pending_confirmation=ConfirmationRequest(
                data={
                    "hint": outcome.conflict_hint
                    or (
                        "these files changed after the plan was made (human edits "
                        "are authoritative); re-plan against current state, or "
                        "re-run with --confirm to overwrite deliberately"
                    )
                }
            ),
        )
    comparison = refactor_comparison_states(stored)
    return ApplyResult(
        plan_id=plan_id,
        resolved_plan=resolved,
        warnings=resolution_warnings,
        written=outcome.written,
        conflicts_overridden=[c.path for c in outcome.conflicts],
        diffs=outcome.diffs,
        refactor_comparison=comparison,
        population_acceptance=acceptance,
        notes=_comparison_notes(comparison),
        decisions=(
            None
            if stored.edit_target != "project"
            else [
                *(
                    _project_decisions(
                        engine, _declarations().touched_models(stored.edits)
                    )
                    or []
                ),
                *_retirement_decisions(stored.retirement),
                *_toggle_decisions(stored.toggle),
            ]
        ),
    )


def _toggle_decisions(stored: dict[str, Any] | None) -> list[dict[str, Any]]:
    from .toggle import decisions

    return decisions(stored)


def _retirement_decisions(stored: dict[str, Any] | None) -> list[dict[str, Any]]:
    from .retirement import decisions

    return decisions(stored)


def _with_retirement(
    declared: list[dict[str, Any]] | None,
    stored: dict[str, Any] | None,
    toggle: dict[str, Any] | None = None,
) -> list[dict[str, Any]] | None:
    """The build's decisions plus the contracts', keeping ``None`` where none."""

    extra = [*_retirement_decisions(stored), *_toggle_decisions(toggle)]
    return [*(declared or []), *extra] if extra else declared


def _comparison_notes(states: list[dict[str, Any]] | None) -> list[str]:
    """One line naming the rewrites that went in uncompared, if any.

    A note rather than a warning, and never a refusal: an intentional behavior
    change has no equivalence to establish, and only the caller knows which
    kind of change this was. What the line prevents is the other kind going in
    with nobody having said so (#1049).
    """

    # Any comparison on the plan, a downstream one included, is the caller
    # having checked the contract it meant to keep; the note is for a plan
    # nobody compared at all.
    compared = any(s.get("status") != "not_compared" for s in states or [])
    uncompared = [
        s["model"]
        for s in states or []
        if not compared
        and s.get("status") == "not_compared"
        and s.get("static_attribution") != "attributed"
    ]
    unproven = [
        f"{s['model']} ({s.get('reason_code') or s.get('status')})"
        for s in states or []
        if s.get("status") in {"different", "not_checked", "unexpected"}
    ]
    notes: list[str] = []
    if uncompared:
        notes.append(
            "applied without a refactor comparison, and static row attribution "
            "did not establish the results were kept: "
            + ", ".join(uncompared)
            + "; if the change was meant to keep them, that is unverified"
        )
    if unproven:
        notes.append(
            "the last comparison did not establish the results were kept or "
            "changed only as expected for: " + ", ".join(unproven)
        )
    return notes


def _declarations() -> Any:
    from . import declarations

    return declarations


def _project_decisions(
    engine: DexEngine, models: set[str]
) -> list[dict[str, Any]] | None:
    """The assumptions ``models`` declare, as the project on disk records them.

    ``None`` where no dbt project resolves, the same answer a plan gives there.
    """

    from ..dbt_project import DbtProjectError
    from ..dbt_project import load as load_project

    try:
        view = load_project(engine.project_dir())
    except DbtProjectError:
        return None
    files = {path: source.content for path, source in view.files.items()}
    return _declarations().decisions(files, models)


def _built_decisions(engine: DexEngine, summary: dict) -> list[dict[str, Any]] | None:
    """The assumptions declared on the models a build ran.

    Read from the project as it stands after the build, keyed by the models in
    dbt's own run results, so a build of one model reports that model's
    decisions and not the whole project's.
    """

    return _project_decisions(
        engine,
        {
            str(node.get("name"))
            for node in summary.get("nodes", [])
            if str(node.get("unique_id", "")).startswith("model.")
        },
    )


def cmd_apply(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        return to_envelope(
            apply(
                engine,
                getattr(args, "argument", None),
                accept_population_change=getattr(
                    args, "accept_population_change", None
                ),
            )
        )
    except UndeclaredPopulationChangeError as exc:
        found = _resolution_error(exc)
        return env.error_for(
            exc,
            data={
                **found.get("data", {}),
                "plan_id": exc.plan_id,
                "undeclared_population_changes": exc.changes,
            },
            warnings=found.get("warnings", []),
        )
    except (ValueError, PlanError) as exc:
        # `PlanError` is the apply-time containment refusal, which is a refusal
        # the caller can act on rather than a failure, so it gets the same named
        # envelope every other refusal on this path gets.
        return env.error_for(exc, **_resolution_error(exc))


def _reject_blank(value: str | None, flag: str, fix: str) -> None:
    """Refuse an argument given explicitly but empty.

    A shell substitution whose command failed (`apply "$(dex transform plan
    ...)"`) yields an empty string, and every one of these arguments has a
    meaning when absent. Reading an empty one as absent quietly does something
    other than what the caller asked for, which is how an earlier plan got
    applied in place of the one that failed to be made (#1103).
    """

    if value is not None and not value.strip():
        raise RequestError(f"empty {flag}; {fix}")


def _reject_empty_plan_id(plan_id: str | None) -> None:
    _reject_blank(
        plan_id,
        "plan id",
        "pass a plan id, or omit the argument to use the latest unapplied plan "
        "(an empty shell substitution, such as a `transform plan` that failed, "
        "is one way to get here)",
    )


#: The longest intent quoted in the warning line; ``data.resolved_plan`` keeps
#: it whole.
_INTENT_IN_WARNING = 80


def _resolved_plan_info(plan: Any) -> dict[str, Any]:
    """``data.resolved_plan``: which plan "no id" picked, and when it was made."""

    return {
        "plan_id": plan.plan_id,
        "intent": plan.intent,
        "created_at": plan.created_at,
        "resolved_from": "latest_unapplied",
    }


def _resolution_warnings(resolved: dict[str, Any] | None) -> list[str]:
    """The one ``warnings`` line naming the picked plan, or none for an explicit id."""

    if resolved is None:
        return []
    intent = str(resolved.get("intent") or "")
    if len(intent) > _INTENT_IN_WARNING:
        intent = intent[: _INTENT_IN_WARNING - 3].rstrip() + "..."
    return [
        "no plan id given, so the latest unapplied plan was used: "
        f"{resolved['plan_id']} ({intent!r}, created {resolved['created_at']}); "
        "pass a plan id to choose another"
    ]


@contextlib.contextmanager
def _naming_resolution(resolved: dict[str, Any] | None) -> Any:
    """Tag a refusal raised after "no id" picked a plan with the plan it picked.

    A verb can still refuse once the plan is chosen (a containment refusal on
    apply, a plan with no baseline on compare), and that error is exactly where
    a caller most needs to know which plan was read. The tag is the exception's
    ``resolved_plan`` attribute, which :func:`_resolution_error` turns into the
    error envelope's ``data.resolved_plan`` and ``warnings`` line, and which a
    host calling the engine in process can read off the exception itself.
    """

    try:
        yield
    except Exception as exc:
        if resolved is not None and getattr(exc, "resolved_plan", None) is None:
            with contextlib.suppress(AttributeError, TypeError):
                exc.resolved_plan = resolved  # type: ignore[attr-defined]
        raise


def _resolution_error(exc: BaseException) -> dict[str, Any]:
    """``env.error_for`` keyword arguments naming the plan a refusal read."""

    resolved = getattr(exc, "resolved_plan", None)
    if not isinstance(resolved, dict):
        return {}
    return {
        "data": {"resolved_plan": resolved},
        "warnings": _resolution_warnings(resolved),
    }


def _resolve_plan_id(
    engine: DexEngine, plan_id: str | None, what: str
) -> tuple[Store, str, dict[str, Any] | None]:
    """The store, the plan id, and how "no id" resolved, decided once.

    Shared by every verb that takes an optional plan id, so "no id" means the
    same thing on `apply`, `export`, `ground`, `classify` and `compare`, rather
    than each verb inventing its own default. The third element is ``None`` for
    an explicit id and :func:`_resolved_plan_info` for a picked one, so the
    caller can say which plan it chose. An explicitly empty id is refused before
    the store is read.
    """

    _reject_empty_plan_id(plan_id)
    store = engine.require_full_store(what)
    if plan_id is not None:
        return store, plan_id, None
    latest = store.latest_plan(None)
    if latest is None:
        raise ValueError(
            "no unapplied plan found; run `transform plan` or `semantic "
            "define|update|plan` first, or pass a plan id"
        )
    return store, latest.plan_id, _resolved_plan_info(latest)


def export_plan(engine: DexEngine, plan_id: str | None = None) -> PlanExportResult:
    """A stored plan as a portable document, for a process that has no store.

    Reads the plan store and the project's current files, opens no connection,
    and spends nothing on any connector. The project read is only so a delete can
    be classified from the file it removes; a plan of pure upserts needs it for
    nothing and still gets it, because a project that cannot be read is a fact
    worth failing on here rather than at apply time in another process.
    """

    store, plan_id, resolved = _resolve_plan_id(engine, plan_id, "exporting a plan")
    with _naming_resolution(resolved):
        return _export_stored(engine, store, plan_id, resolved)


def _export_stored(
    engine: DexEngine, store: Store, plan_id: str, resolved: dict[str, Any] | None
) -> PlanExportResult:
    """:func:`export_plan` once the plan id is settled."""

    from .portable import plan_document

    repo_root = Path(engine.require_repo_root("exporting a plan"))
    stored = store.load_plan(plan_id)
    project = repo_root / stored.project_dir
    surface = _orchestration_surface(engine, repo_root)
    orchestration = {
        edit.path for edit in stored.edits if edit.kind is EditKind.ORCHESTRATION_YML
    }

    def read_existing(rel_path: str) -> str | None:
        if rel_path in orchestration:
            # The orchestration project's file, read where it lives, through
            # the same containment a write takes, as classify reads it (#1721).
            if surface is None:
                return None
            with contextlib.suppress(DexError, OSError):
                found = surface.read(rel_path)
                return None if found is None else found.content
            return None
        candidate = project / rel_path
        if not candidate.is_file():
            return None
        with contextlib.suppress(OSError, UnicodeDecodeError):
            return candidate.read_text(encoding="utf-8")
        return None

    document = plan_document(stored, read_existing=read_existing)
    return PlanExportResult(
        plan_id=document.plan_id,
        resolved_plan=resolved,
        digest=document.digest,
        plan=document,
        warnings=_resolution_warnings(resolved),
    )


def cmd_export(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        return to_envelope(export_plan(engine, getattr(args, "argument", None)))
    except (ValueError, PlanError) as exc:
        return env.error_for(exc, **_resolution_error(exc))


def apply_document(
    engine: DexEngine,
    document: Any,
    *,
    expect_digest: str | None = None,
) -> ApplyResult:
    """Apply a plan document in this checkout, with no plan store involved.

    The offline half of the lifecycle. It needs a repo root and nothing else: no
    connector, no cache, no snapshot, no dbt, no network. A conflict comes back
    the way it does from `apply`, because a human edit in the applying checkout is
    authoritative there exactly as it is in the authoring one.
    """

    from .portable import apply_document as apply_portable

    repo_root = engine.require_repo_root("applying a plan document")
    semantic_layer = None
    candidate = None
    with contextlib.suppress(Exception):
        candidate = engine.semantic_catalog_source()
    if isinstance(candidate, SemanticEditTarget):
        semantic_layer = candidate

    plan, outcome = apply_portable(
        document,
        repo_root,
        expect_digest=expect_digest,
        confirmed=engine.confirmed,
        semantic_layer=semantic_layer,
        orchestration=_orchestration_surface(engine, repo_root),
    )
    conflicts = [c.model_dump(mode="json") for c in outcome.conflicts]
    if outcome.conflicts and not outcome.written:
        from ..results import ConfirmationRequest

        return ApplyResult(
            plan_id=plan.plan_id,
            conflicts=conflicts,
            diffs=outcome.diffs,
            pending_confirmation=ConfirmationRequest(
                data={
                    "hint": outcome.conflict_hint
                    or (
                        "these files differ from what the plan was authored "
                        "against (human edits are authoritative); re-plan against "
                        "this checkout, or re-run with --confirm to overwrite "
                        "deliberately"
                    )
                }
            ),
        )
    unrecorded = _record_document(engine, plan, wrote=bool(outcome.written))
    return ApplyResult(
        plan_id=plan.plan_id,
        written=outcome.written,
        conflicts_overridden=[c.path for c in outcome.conflicts],
        diffs=outcome.diffs,
        warnings=[unrecorded] if unrecorded else [],
    )


def _record_document(engine: DexEngine, plan: Any, *, wrote: bool) -> str | None:
    """The schedule derivation an applied document carries, recorded in this
    checkout's plan store where it has one (#1825), so the next plan reads it
    as what Dex last wrote rather than an older plan's. The plan the store
    already holds is marked applied, again where the document wrote files (a
    plan applied before, then reapplied over a later one, is the reference
    once more); one it does not hold is stored from the document, its
    contracts included, applied.

    A checkout with no store records nothing and says nothing: the offline
    path needs none. A store that cannot write the record is a warning, never
    a failed apply, since the files are written: applying the document again
    records it."""

    if not isinstance(plan.orchestration, dict):
        return None
    try:
        store = engine.require_full_store("recording the applied schedule")
    except Exception:
        return None
    try:
        try:
            stored = store.load_plan(plan.plan_id)
        except plans_mod.PlanNotFoundError:
            stored = plans_mod.TransformPlan(
                plan_id=plan.plan_id,
                created_at=plan.created_at,
                intent=plan.intent,
                project_dir=plan.project_dir,
                edit_target=plan.edit_target,
                edits=[edit.as_edit() for edit in plan.edits],
                retirement=plan.retirement,
                toggle=plan.toggle,
            )
        stored.orchestration = plan.orchestration
        if wrote or stored.applied_at is None:
            stored.applied_at = datetime.now(UTC).isoformat()
        store.save_plan(stored)
    except Exception as exc:
        return (
            f"the plan document was applied, and the schedule derivation it "
            f"carries could not be recorded in the plan store "
            f"({type(exc).__name__}), so the next plan may read the entries it "
            "wrote as hand edits; apply the document again to record it"
        )
    return None


def cmd_apply_document(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    """``transform apply --plan-file``: the offline half of the lifecycle."""

    try:
        path = getattr(args, "plan_file", None)
        # Routed here whenever the flag was given, so an empty one is refused
        # rather than falling through to the latest stored plan (#1103).
        _reject_blank(
            path,
            "--plan-file",
            "pass the plan document's path (or `-` for stdin), or drop the flag "
            "and pass a stored plan id",
        )
        if getattr(args, "accept_population_change", None) is not None:
            # A document carries the edits and their digest, not the change
            # scope the plan recorded, so there is nothing here to accept.
            raise RequestError(
                "--accept-population-change applies to a stored plan, whose "
                "change scope the store recorded; a plan document carries none"
            )
        raw = sys.stdin.read() if path == "-" else read_payload_file(path)
        return to_envelope(
            apply_document(
                engine, raw, expect_digest=getattr(args, "expect_digest", None)
            )
        )
    except (ValueError, PlanError) as exc:
        return env.error_for(exc)


def preflight(engine: DexEngine, target: str | None = None) -> PreflightResult:
    """What the warehouse itself will enforce on this project's next build.

    Free and connectionless on every connector: it reads the project's rendered
    profile and the connector's own declarations, and opens nothing. That is why
    it is worth having separately from `connect test`, which proves a credential
    works and says nothing about what binds a dbt subprocess.
    """

    from ..adapters import adapter_declarations
    from ..connect import paradigm_for
    from ..guards.execution import guarded_execution_preflight

    config = engine.config
    connector = engine.connector or config.connector
    effective = config.model_copy(update={"connector": connector})

    # Declarations rather than an open adapter: this command must cost nothing
    # and open nothing, and everything it reads is a declaration rather than a
    # live fact. Building a real adapter would need a credential to report what
    # a rendered profile already says.
    declared = adapter_declarations(connector, paradigm_for(connector, effective))

    project = None
    with contextlib.suppress(Exception):
        project = engine.project_dir()

    report = guarded_execution_preflight(
        declared,
        project_dir=project,
        target=target or config.dbt_target or "dev",
        config=effective,
    )
    return PreflightResult(
        preflight=report.data(), notes=list(report.notes), warnings=[]
    )


def cmd_preflight(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        return to_envelope(preflight(engine, getattr(args, "target", None)))
    except (ValueError, PlanError, DexError) as exc:
        return env.error_for(exc)


def ground(engine: DexEngine, plan_id: str | None = None) -> GroundingResult:
    """What a stored plan depends on, and whether resolution finished.

    Repo-only and free on every connector: it reads the project's files and the
    compiled artifacts, opens no connection, and needs no extra beyond whatever
    the project format already needs. The semantic half degrades to a named limit
    rather than an error when the project has no compiled semantic manifest,
    because a plan that touches no metric is fully grounded without one and
    refusing would make the common case pay for the rare one.
    """

    store, plan_id, resolved = _resolve_plan_id(engine, plan_id, "grounding a plan")
    with _naming_resolution(resolved):
        return _ground_stored(engine, store, plan_id, resolved)


def _ground_stored(
    engine: DexEngine, store: Store, plan_id: str, resolved: dict[str, Any] | None
) -> GroundingResult:
    """:func:`ground` once the plan id is settled."""

    from .grounding import ground_plan
    from .portable import plan_document

    repo_root = Path(engine.require_repo_root("grounding a plan"))
    stored = store.load_plan(plan_id)
    project = repo_root / stored.project_dir

    from ..dbt_project import load

    view = load(project)
    catalog = None
    catalog_error = None
    try:
        catalog = engine.semantic_catalog_format().semantic_catalog()
    except Exception as exc:
        catalog_error = (
            "the semantic catalog could not be read, so semantic references in "
            f"this plan were not resolved to the models behind them: {exc}"
        )

    grounding = ground_plan(
        view,
        list(stored.edits),
        project=project,
        config=engine.config,
        catalog=catalog,
        catalog_error=catalog_error,
        plan_digest=plan_document(stored).digest,
    )
    return GroundingResult(
        plan_id=plan_id,
        resolved_plan=resolved,
        grounding=grounding,
        warnings=_resolution_warnings(resolved),
    )


def cmd_ground(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        return to_envelope(ground(engine, getattr(args, "argument", None)))
    except (ValueError, PlanError) as exc:
        return env.error_for(exc, **_resolution_error(exc))


def classify(
    engine: DexEngine,
    plan_id: str | None = None,
    *,
    edits: list[PlanEdit] | None = None,
) -> ClassificationResult:
    """What each edit's content contains, read from the content.

    Either a stored plan (by id, or the latest unapplied one) or a payload of
    authored edits, so a caller can classify a change before it is ever planned.
    Repo-only and free on every connector.
    """

    from .classify import classify_edit

    if edits is not None:
        classifications = [classify_edit(edit) for edit in edits]
        return ClassificationResult(classifications=classifications)

    store, plan_id, resolved = _resolve_plan_id(engine, plan_id, "classifying a plan")
    with _naming_resolution(resolved):
        return _classify_stored(engine, store, plan_id, resolved)


def _classify_stored(
    engine: DexEngine, store: Store, plan_id: str, resolved: dict[str, Any] | None
) -> ClassificationResult:
    """:func:`classify` once the plan id is settled."""

    from .classify import classify_edit

    repo_root = Path(engine.require_repo_root("classifying a plan"))
    stored = store.load_plan(plan_id)
    project = repo_root / stored.project_dir
    classifications = []
    surface = _orchestration_surface(engine, repo_root)
    for edit in stored.edits:
        existing = None
        candidate = project / edit.path
        if edit.kind is EditKind.ORCHESTRATION_YML:
            # The orchestration project's file, read where it lives, through
            # the same containment a write takes (#1721).
            if edit.op is EditOp.DELETE and surface is not None:
                with contextlib.suppress(DexError, OSError):
                    found = surface.read(edit.path)
                    existing = None if found is None else found.content
        elif edit.op is EditOp.DELETE and candidate.is_file():
            with contextlib.suppress(OSError, UnicodeDecodeError):
                existing = candidate.read_text(encoding="utf-8")
        classifications.append(classify_edit(edit, existing_content=existing))
    return ClassificationResult(
        plan_id=plan_id,
        resolved_plan=resolved,
        classifications=classifications,
        warnings=_resolution_warnings(resolved),
    )


def cmd_classify(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        payload = getattr(args, "edits_file", None)
        edits = edits_from_payload(payload) if payload else None
        return to_envelope(
            classify(engine, getattr(args, "argument", None), edits=edits)
        )
    except (ValueError, PlanError) as exc:
        return env.error_for(exc, **_resolution_error(exc))


def plans(engine: DexEngine) -> PlanListResult:
    """Stored plans (pending and applied), newest first."""

    return PlanListResult(
        plans=[
            {
                "plan_id": p.plan_id,
                "intent": p.intent,
                "kinds": sorted({e.kind.value for e in p.edits}),
                "paths": [e.path for e in p.edits],
                "created_at": p.created_at,
                "applied_at": p.applied_at,
                "pending": p.applied_at is None,
            }
            for p in engine.require_full_store("listing plans").list_plans()
        ]
    )


def cmd_plans(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return to_envelope(plans(engine))


def build(
    engine: DexEngine,
    *,
    target: str | None = None,
    select: str | Sequence[str] | None = None,
    verify: bool = False,
    for_plan: str | None = None,
    for_plan_document: Any = None,
    dependencies: DependencyPolicy = DependencyPolicy.INSTALL,
    full_refresh: bool = False,
    artifacts: str | None = None,
    cold_deps: bool = False,
) -> BuildResult:
    """Run ``dbt build`` on the dev target; ``cold_deps`` runs it from a fresh install.

    ``cold_deps`` is the explicit proof that a repair survives a reinstall (#860):
    the build runs from a copy of the project whose packages ``dbt deps`` just
    installed, under every gate an ordinary build has, and rebuilds the dev
    relations from it. The result says what the installed tree held that the
    reinstall did not. Never implied: an ordinary build does not reinstall. See
    :func:`_build_project` for the rest.
    """

    from .build import (
        ColdReinstallError,
        assert_dev_target,
        cold_checkout,
        has_package_spec,
    )

    # An empty `--for-plan` read as absent builds with no coverage at all, and
    # the caller who meant to name a plan never learns it was dropped (#1103).
    _reject_blank(
        for_plan,
        "--for-plan",
        "pass the plan id the build is for, or omit the flag to build with no "
        "plan coverage",
    )
    if select is not None and not isinstance(select, str):
        select = " ".join(select)
    from .orchestration_build import prepare as orchestration_prepare

    # A plan that touched orchestration materializes through Dagster (#1726);
    # its refusals come here, before anything is built or Dagster imported.
    orchestrated = orchestration_prepare(
        engine,
        target=target,
        for_plan=for_plan,
        for_plan_document=for_plan_document,
        cold_deps=cold_deps,
        select=select,
    )
    kwargs: dict[str, Any] = {
        "target": target,
        "select": select,
        "verify": verify,
        "for_plan": for_plan,
        "for_plan_document": for_plan_document,
        "dependencies": dependencies,
        "full_refresh": full_refresh,
        "artifacts": artifacts,
        "orchestrated": orchestrated,
    }
    if not cold_deps:
        return _build_project(engine, **kwargs)
    if dependencies is DependencyPolicy.REFUSE:
        raise RequestError(
            "--cold-deps installs packages and --no-install-deps refuses to; "
            "pass one of them"
        )
    # Ahead of the install: a prod target must not get as far as a reinstall.
    assert_dev_target(
        target or engine.config.dbt_target or "dev",
        engine.config.dbt_target,
        prod=getattr(engine.config, "dbt_prod_target", None),
    )
    project = engine.project_dir()
    if not has_package_spec(project):
        return _build_project(
            engine,
            **kwargs,
            cold_report={
                "ran": False,
                "reason": "the project declares no packages, so nothing to reinstall",
            },
        )
    try:
        with cold_checkout(project) as cold:
            return _build_project(engine, **kwargs, cold=cold)
    except ColdReinstallError as exc:
        failed = BuildResult(
            success=False,
            summary={"success": False},
            evidence=_unbuilt_evidence(engine, for_plan, for_plan_document, project),
        )
        _attach_completion(
            failed,
            None,
            {
                **_completion_inputs(
                    engine,
                    for_plan,
                    for_plan_document,
                    None,
                    project,
                    build_target=target,
                ),
                "cold": exc.report,
                # Nothing ran, so nothing here reads a manifest of this tree.
                "graph": None,
                "manifest": None,
            },
        )
        raise BuildFailedError(str(exc), result=failed) from exc


def _unbuilt_evidence(
    engine: DexEngine, for_plan: str | None, document: Any, project: Path
) -> BuildEvidence:
    """Evidence for a build that never started: every required node is missing."""

    from .evidence import BuildCoverage, BuildEvidence, required_nodes

    edits: list[PlanEdit] | None = None
    with contextlib.suppress(Exception):
        if for_plan:
            edits = list(
                engine.require_full_store("reading a plan").load_plan(for_plan).edits
            )
        elif document is not None:
            from .portable import verify_plan_document

            edits = [edit.as_edit() for edit in verify_plan_document(document).edits]
    if edits is None:
        return BuildEvidence()
    required, basis, undetermined = required_nodes(edits, Path(project))
    return BuildEvidence(
        coverage=BuildCoverage(
            required=required,
            missing=required,
            built=[],
            not_built=required,
            basis=basis,
            undetermined=undetermined,
        )
    )


def _build_project(
    engine: DexEngine,
    *,
    target: str | None = None,
    select: str | None = None,
    verify: bool = False,
    for_plan: str | None = None,
    for_plan_document: Any = None,
    dependencies: DependencyPolicy = DependencyPolicy.INSTALL,
    full_refresh: bool = False,
    artifacts: str | None = None,
    cold: Any = None,
    cold_report: dict[str, Any] | None = None,
    orchestrated: Any = None,
) -> BuildResult:
    """Run ``dbt build`` against the dev target, cost-surfaced first.

    ``orchestrated`` is an :class:`~.orchestration_build.OrchestratedBuild`: the
    same gates and pricing, with ``dbt build`` materialized through Dagster in
    the component's ``dev_build`` mode (#1726).

    ``verify`` folds the correctness sweep onto the run, scoped to the nodes it
    touched: dbt reports that it executed, and this reports whether what it
    produced holds the rows it should. Opt-in on every connector, including the
    free ones, so one flag means one thing everywhere. Its findings never
    change the status, and on a billed connector its scan is priced into the
    same estimate the build is priced into, so the caller confirms one number.

    ``for_plan`` and ``for_plan_document`` name the change this build is meant to
    validate, which is what turns dbt's exit code into a verdict: the plan's
    edits say which nodes the change required, and the evidence reports which of
    them actually ran. Without either there is no coverage to report and the
    field is absent rather than empty.

    Two parameters rather than one that takes either, because a plan id and a
    serialized document are both strings and telling them apart by inspection is
    a guess dex should not be making about which one a caller meant. They are
    also what the two ends of the lifecycle actually hold: the process that
    authored the change has a store, and the sandbox that validates it has the
    document and nothing else.

    ``dependencies`` is the sandbox switch. The default installs missing packages
    post-gate as it always has; ``REFUSE`` names them and stops, which is the
    right outcome where there is no network to install from.

    ``full_refresh`` rebuilds the selected incremental models and seeds from
    scratch (issue #1015): the build passes ``--full-refresh`` to dbt, the
    pricing compile renders the same full rebuild, and the result names what was
    rebuilt under ``full_refresh``.

    ``cold`` is a :class:`~.build.ColdCheckout`: dbt, pricing, verification and
    evidence read that copy, while the dev-target checks keep reading the real
    project, whose relative paths are the ones that reach the real warehouse.
    ``cold_report`` is what a ``--cold-deps`` run with nothing to reinstall says.

    Every dbt invocation here (the pricing compile, the build, the settlement
    read after a failure) uses one artifact directory, resolved once from
    ``transform.artifacts`` before anything runs (issue #1014).

    The order mirrors the documented gate: the dev-target check runs first (free,
    and it must refuse a broken or undeployable target before anyone weighs a
    budget), then a billed build is priced by a free ``dbt compile`` dry-run, then
    the same confirm handshake ``explore`` uses gates the spend.

    Pricing is normally best-effort: dex discovers its own connection while dbt
    reads ``profiles.yml``, and the two can legitimately differ, so a connection
    dex cannot open (or a compile that fails) need not break a build dbt could
    have run. ClickHouse Cloud is the exception: its live capacity is required
    to translate and report settled spend, so that fact must be proved before
    dbt runs. After it is cached, a compile failure can still degrade to a
    no-estimate note; the ceiling and server-side per-statement cap bind.
    """

    from ..connect import paradigm_for
    from ..envelope import Paradigm
    from ..guards.cost_guard import (
        ConfirmationRequiredError,
        estimate_quality_of,
        no_session_ceiling_warning,
        unserialized_ledger_warning,
    )

    # `from .build import ...` rather than `from . import build`: the package
    # re-exports the build *function* under the same name as the module, and the
    # submodule-path form resolves the module unambiguously.
    from . import dev_target
    from .artifact_runtime import (
        artifact_directory_label,
        resolve_build_artifact_dir,
    )
    from .build import assert_dev_target, assert_packages_installed
    from .build import (
        build as run_build,
    )

    if getattr(engine.config.guards, "guarded_subset", False):
        from ..guards.sql_guard import GuardedBuildError
        from ..guards.subset import classification

        connector = engine.connector or engine.config.connector
        if not classification(connector, True)["covered"]:
            raise GuardedBuildError("unsupported_connector", node=None)

    engine._last_spend = None
    store = engine.store
    config = engine.config
    repo_root = engine.require_repo_root("building the dbt project")
    target = target or config.dbt_target or "dev"
    assert_dev_target(
        target, config.dbt_target, prod=getattr(config, "dbt_prod_target", None)
    )
    ceiling = engine.budget if engine.budget is not None else config.budget.ceiling
    connector = engine.connector or config.connector

    project = engine.project_dir()
    # Free, and ahead of the dev-target check and pricing: a shared directory
    # another dbt runtime left incompatible refuses before anything is spent.
    policy = artifacts or config.transform.artifacts
    artifacts_dir = resolve_build_artifact_dir(project, policy)
    seed_history_dir = artifacts_dir
    checkout = project
    if cold is not None:
        # Outside the copy so they outlive it, and apart from the ordinary build's,
        # which readers of "the last build" keep finding.
        artifacts_dir = artifacts_dir / "cold"
        checkout = cold.path
        cold_label, cold_relative_to = artifact_directory_label(
            artifacts_dir, project_root=project
        )
        cold_report = {
            **cold.report,
            "artifact_directory": cold_label,
            "artifact_directory_relative_to": cold_relative_to,
        }
    # A --connector flag governs this build, so the drift check must compare the
    # profile against that connector's config block, not the committed default.
    effective = config.model_copy(update={"connector": connector})
    paradigm = paradigm_for(connector, effective)
    from .previous_build import preserve_previous_build

    previous_run = preserve_previous_build(artifacts_dir, target)
    # A build through Dagster runs its dbt steps (the price, a stale seed's
    # reload, the compile, the build) on exactly the nodes the run
    # materializes, never on the `--select` as given (#1875); `select` stays
    # the caller's for the evidence, the sweep and the summary.
    run_select = select
    if orchestrated is not None:
        run_select = orchestrated.build_selector() or select
    from .seed_history import remember_seed_types

    # Pricing replaces manifests; preserve applied seed contracts first. Both
    # build modes write the same dev seeds, so this history lives outside cold/.
    with contextlib.suppress(OSError, ValueError):
        remember_seed_types(seed_history_dir, seed_history_dir, target)
        if artifacts_dir != seed_history_dir:
            remember_seed_types(artifacts_dir, seed_history_dir, target)
    dev_check = lambda: dev_target.check(  # noqa: E731
        project,
        target,
        effective,
        repo_root,
        store=store,
        connection=engine.connection,
        config_root=engine.config_root,
    )

    binding = (
        (lambda: _document_binding(engine, for_plan_document, checkout))
        if for_plan_document is not None
        else None
    )
    # Free/local (DuckDB): nothing bills, so there is nothing to price and no
    # confirmation to ask for (issue #197); the engine runs the dev-target
    # check and gates the ceiling/ready-to-run checks that still apply.
    if paradigm is Paradigm.FREE_LOCAL:
        summary, cost = run_build(
            checkout,
            target=target,
            configured_target=config.dbt_target,
            prod_target=getattr(config, "dbt_prod_target", None),
            select=run_select,
            ceiling=ceiling,
            confirmed=engine.confirmed,
            paradigm=paradigm,
            connector=connector,
            run_cwd=project,
            seed_history_directory=seed_history_dir,
            document_binding=binding,
            dev_target_check=dev_check,
            dependencies=dependencies,
            guarded_subset=getattr(config.guards, "guarded_subset", False),
            approved_functions=frozenset(config.guards.approved_functions),
            relation_columns=dev_target.seed_relation_columns(
                project, target, repo_root, effective, engine.connection
            ),
            artifact_directory=artifacts_dir,
            full_refresh=full_refresh,
            runner=_orchestrated_runner(
                orchestrated, connector, paradigm, ceiling, project
            ),
        )
        logged_id = summary.pop("logged_invocation_id", None)
        bound_digest = summary.pop("bound_document_digest", None)
        _restore_selection(summary, select, run_select)
        # An interrupted run through Dagster stops here: no sweep, no priced
        # phase after it (#1726).
        verify = verify and not _interrupted(orchestrated)
        # Before the shaping on both paths, so the two read the same way; here
        # there is no gate to outlive, on the billed path below there is.
        try:
            verification = _verify_build(
                engine,
                checkout,
                summary,
                verify,
                artifact_directory=artifacts_dir,
                invocation_id=logged_id,
                retirement=_plan_retirement(engine, for_plan, for_plan_document),
                toggle=_plan_toggle(engine, for_plan, for_plan_document),
                plan_edits=_plan_edits(engine, for_plan, for_plan_document),
                select=select,
                attribution=_attribution_input(
                    engine, for_plan, for_plan_document, seed_history_dir, target
                ),
                history=(seed_history_dir, target),
                plan_id=for_plan,
                document_digest=bound_digest,
                impact=(
                    _impact_input(
                        engine,
                        for_plan,
                        for_plan_document,
                        repo_root,
                        target,
                        connector,
                    )
                    if verify
                    else None
                ),
            )
        finally:
            # DuckDB: the sweep's reader handle blocks dbt opening the file;
            # release it, as `transform compare` does (#1378).
            if connector == "duckdb":
                engine.close()
        return _shape_build_result(
            summary,
            cost,
            paradigm,
            connector,
            store,
            verification=verification,
            evidence=_build_evidence(
                engine,
                checkout,
                target,
                select,
                for_plan,
                for_plan_document,
                artifact_directory=artifacts_dir,
                full_refresh=full_refresh,
                expected_invocation_id=logged_id,
            ),
            decisions=_with_retirement(
                _built_decisions(engine, summary),
                _plan_retirement(engine, for_plan, for_plan_document),
                _plan_toggle(engine, for_plan, for_plan_document),
            ),
            engine=engine,
            completion_inputs=_completion_inputs(
                engine,
                for_plan,
                for_plan_document,
                artifacts_dir,
                checkout,
                cold_report,
                previous_run=previous_run,
                orchestrated=orchestrated,
                build_target=target,
            ),
        )

    dev_warnings = dev_check()
    # Ahead of pricing, for the reason the dev-target check runs ahead of it: a
    # build that may not install its dependencies and does not have them cannot
    # succeed, so the caller should learn that rather than be handed an estimate
    # to weigh for a run that will not happen. It also keeps the refusal free,
    # which is the whole point in a sandbox: pricing opens a connection and
    # dry-runs every node.
    if dependencies is DependencyPolicy.REFUSE:
        assert_packages_installed(project)

    from .verify import plan_models

    impact = (
        _impact_input(engine, for_plan, for_plan_document, repo_root, target, connector)
        if verify
        else None
    )
    from .build import compile_directory

    with compile_directory(
        artifacts_dir, getattr(config.guards, "guarded_subset", False)
    ) as pricing_dir:
        estimate, per_node, price_notes, upper_bounds, adapter, gaps = _price_build(
            engine,
            checkout,
            target,
            run_select,
            verify=verify,
            artifact_directory=pricing_dir,
            full_refresh=full_refresh,
            focus=(
                plan_models(_plan_edits(engine, for_plan, for_plan_document))
                if verify
                else None
            ),
            impact=impact,
        )
        unpriced = None
        # Every code the estimate leaves out (#1099): the nodes and the --verify
        # phases pricing could not reach, then the Elementary package's work.
        unpriced_codes: list[str] = list(gaps)
        if estimate is not None:
            # The estimate prices compiled nodes, and the Elementary package runs
            # work no node shows (#1309); read off the pricing compile's artifacts,
            # so it answers for the build's own target and selection.
            from .build import unpriced_elementary_work

            unpriced = unpriced_elementary_work(checkout, pricing_dir)
    if estimate is not None:
        price_notes = [*price_notes, *unpriced.warnings()]
        unpriced_codes = [*unpriced_codes, *unpriced.codes]
        command_args.billed_handshake(
            "transform build",
            adapter,
            estimate,
            per_table=per_node or None,
            notes=price_notes or None,
            upper_bounds=upper_bounds or None,
            unpriced=unpriced.as_dict() if unpriced.codes else None,
            unpriced_codes=unpriced_codes or None,
        )
    # Before any headroom is booked: a project whose statements the stop
    # could not find is refused here.
    deadline_hook = _deadline_hook(adapter, project, target)
    watched = _watched_budget(connector, adapter, ceiling)
    watched = _per_thread(watched, project, target)
    if orchestrated is not None and watched.seconds is not None:
        # A build through Dagster runs dbt under Dagster's own watchdog, which
        # takes the budget's deadline and the warehouse stop the same way.
        orchestrated.budget_seconds = watched.seconds
        orchestrated.on_expire = deadline_hook
    try:
        summary, cost = run_build(
            checkout,
            target=target,
            configured_target=config.dbt_target,
            prod_target=getattr(config, "dbt_prod_target", None),
            select=run_select,
            ceiling=ceiling,
            confirmed=engine.confirmed,
            paradigm=paradigm,
            connector=connector,
            run_cwd=project,
            seed_history_directory=seed_history_dir,
            document_binding=binding,
            estimate=estimate,
            estimate_quality=estimate_quality_of(
                adapter, estimate, paradigm=paradigm, unpriced=unpriced_codes
            ),
            # The dev-target check already ran above; passing None keeps the
            # engine from opening its own connection a second time.
            dev_target_check=None,
            dependencies=dependencies,
            guarded_subset=getattr(config.guards, "guarded_subset", False),
            approved_functions=frozenset(config.guards.approved_functions),
            artifact_directory=artifacts_dir,
            full_refresh=full_refresh,
            runner=_orchestrated_runner(
                orchestrated, connector, paradigm, ceiling, project
            ),
            budget_seconds=watched.seconds,
            on_deadline=deadline_hook,
        )
        logged_id = summary.pop("logged_invocation_id", None)
        bound_digest = summary.pop("bound_document_digest", None)
        _restore_selection(summary, select, run_select)
        # What dbt ran stays counted against the budget, so a verification
        # phase after it sizes its statements from what is left (#1817).
        watched = _spent_watched(adapter, watched, summary)
        # An interrupted run through Dagster stops here: no sweep, no priced
        # phase after it (#1726).
        verify = verify and not _interrupted(orchestrated)
        if unpriced_codes:
            # The finished build answers as the ask did: the same codes, and
            # the quality `Cost` derives from them.
            cost.unpriced = unpriced_codes
        if unpriced is not None and unpriced.codes:
            summary["unpriced"] = unpriced.as_dict()
    except ConfirmationRequiredError as exc:
        # Reached only when pricing degraded to no estimate; the note explains
        # why the confirm ask carries no number. `billed_handshake` never ran on
        # this path, so the guard's own warnings have to be raised here instead.
        exc.request = _build_confirmation(
            target,
            exc.cost,
            notes=[
                *price_notes,
                *no_session_ceiling_warning(
                    paradigm,
                    config.session_ceiling_in_force,
                    declined=config.session_ceiling_declined_in_force,
                ),
                *unserialized_ledger_warning(
                    paradigm,
                    config.session_ceiling_in_force,
                    callable(getattr(store, "spend_lock", None)),
                ),
            ],
        )
        raise
    except DbtStoppedAtBudgetError as exc:
        _release_watched(adapter, watched)
        # A statement that ran on after the stop was billed too (#1817).
        lingered = getattr(exc.stop, "lingered", 0.0) or 0.0
        # Every thread may have run to the deadline, each billed for its own;
        # and where a minimum per statement bills short nodes above their time
        # (pulse), the nodes dbt reported finished, each raised to it, plus the
        # one still running when it stopped.
        floored = _billed_execution_seconds(
            {"nodes": [{"execution_time": t} for t in exc.finished]}, adapter
        )
        ran = round(
            max(
                (exc.seconds + lingered) * watched.threads,
                floored + exc.seconds + lingered,
            ),
            1,
        )
        stopped = (
            exc.stop.describe()
            if exc.stop is not None
            else "nothing stopped dbt's statement on the warehouse"
        )
        with contextlib.suppress(Exception):
            _settle_raised_build_spend(
                engine,
                checkout,
                target,
                paradigm=paradigm,
                connector=connector,
                store=store,
                estimate=estimate,
                adapter=adapter,
                artifact_directory=artifacts_dir,
                stopped_after=ran,
            )
        from ..guards.cost_guard import OverCeilingError

        gate = command_args.cost_gate(adapter) if adapter is not None else None
        raise OverCeilingError(
            f"{exc} ({stopped}). It settled at {ran:g} seconds, what it ran; "
            "models it finished are built. Narrow the build with --select, or "
            "raise --budget",
            cost=gate.cost() if gate is not None else None,
        ) from None
    except Exception:
        _release_watched(adapter, watched)
        with contextlib.suppress(Exception):
            _settle_raised_build_spend(
                engine,
                checkout,
                target,
                paradigm=paradigm,
                connector=connector,
                store=store,
                estimate=estimate,
                adapter=adapter,
                artifact_directory=artifacts_dir,
            )
        raise
    _release_watched(adapter, watched)

    # dbt ran its statements outside the adapter, so the uptime model is told
    # what they were before anything else runs on the warehouse: the
    # verification's statements come after them on its clock.
    uptime = getattr(adapter, "warehouse_uptime", None)
    if uptime is not None:
        uptime.observe(_execution_seconds(summary), span=summary.get("elapsed_seconds"))
    # dbt has just written to the warehouse this adapter listed while pricing,
    # so what it listed (a dev schema that did not exist, a table's row count)
    # is stale for anything that reads after the build. On the free path the
    # adapter is first opened after dbt, so there is nothing to forget there.
    forget = getattr(adapter, "forget_metadata", None)
    if forget is not None:
        forget()
    # Between the run and the shaping, deliberately: `_shape_build_result`
    # settles the gate, and a statement issued after that is charged against a
    # reservation that has already been released.
    verification = _verify_build(
        engine,
        checkout,
        summary,
        verify,
        adapter=adapter,
        artifact_directory=artifacts_dir,
        invocation_id=logged_id,
        retirement=_plan_retirement(engine, for_plan, for_plan_document),
        toggle=_plan_toggle(engine, for_plan, for_plan_document),
        plan_edits=_plan_edits(engine, for_plan, for_plan_document),
        select=select,
        attribution=_attribution_input(
            engine, for_plan, for_plan_document, seed_history_dir, target
        ),
        history=(seed_history_dir, target),
        plan_id=for_plan,
        document_digest=bound_digest,
        impact=impact,
    )
    decisions = _with_retirement(
        _built_decisions(engine, summary),
        _plan_retirement(engine, for_plan, for_plan_document),
        _plan_toggle(engine, for_plan, for_plan_document),
    )
    return _shape_build_result(
        summary,
        cost,
        paradigm,
        connector,
        store,
        extra_notes=[
            *price_notes,
            *command_args.upper_bound_notes(upper_bounds, per_node),
            *dev_warnings,
        ],
        session_ceiling=config.session_ceiling_in_force,
        session_ceiling_declined=config.session_ceiling_declined_in_force,
        gate=command_args.cost_gate(adapter) if adapter is not None else None,
        adapter=adapter,
        verification=verification,
        evidence=_build_evidence(
            engine,
            checkout,
            target,
            select,
            for_plan,
            for_plan_document,
            artifact_directory=artifacts_dir,
            full_refresh=full_refresh,
            expected_invocation_id=logged_id,
        ),
        decisions=decisions,
        uncapped=bool(dev_target.missing_cap_references(project, target, connector)),
        engine=engine,
        completion_inputs=_completion_inputs(
            engine,
            for_plan,
            for_plan_document,
            artifacts_dir,
            checkout,
            cold_report,
            previous_run=previous_run,
            orchestrated=orchestrated,
            build_target=target,
        ),
    )


def _restore_selection(
    summary: dict[str, Any], select: str | None, run_select: str | None
) -> None:
    """The caller's ``--select`` as the summary's selection, where the build
    ran its dbt steps on the narrowed selector of a build through Dagster."""

    if run_select == select or summary.get("selection") != run_select:
        return
    if select is None:
        summary.pop("selection", None)
    else:
        summary["selection"] = select


def _interrupted(orchestrated: Any) -> bool:
    """Whether a build through Dagster was interrupted (Ctrl-C) mid-run."""

    run = getattr(orchestrated, "run", None)
    return bool(getattr(run, "interrupted", False))


class WatchedBudget(NamedTuple):
    """What dbt may run for on the wall clock, and the headroom booked for it."""

    seconds: float | None
    headroom: float = 0.0
    #: dbt's threads, each held to ``seconds`` and each billed for its own
    #: statement time.
    threads: int = 1


def _watched_budget(connector: str | None, adapter: Any, ceiling: Any) -> WatchedBudget:
    """The wall-clock seconds dbt may run for, on a connector Dex holds dbt to
    the budget itself (#1817); no seconds where a server-side cap carries it.

    The gate caps by the booking as well as the ceiling, and a build books its
    estimate alone, so the run first books headroom up to what is left of the
    confirmed budget (largest first, as MotherDuck's own statements do), with
    the cooldown the command owes after dbt held back, so the whole command
    still fits. The caller gives the headroom back once dbt returns. The gate
    refuses here, before dbt starts, where less than a second is left. With no
    gate (pricing degraded before a connection opened) the ceiling itself."""

    if connector not in _WATCHED_CONNECTORS:
        return WatchedBudget(None)
    gate = command_args.cost_gate(adapter) if adapter is not None else None
    if gate is None:
        return WatchedBudget(float(ceiling) if ceiling is not None else None)
    uptime = getattr(adapter, "warehouse_uptime", None)
    reserve = uptime.pending() if uptime is not None else 0.0
    headroom = 0.0
    bound = gate.effective_ceiling()
    if bound is not None:
        room = max(bound - reserve - gate.charged - gate.billed, 0.0)
        for share in (1.0, 0.75, 0.5, 0.25):
            if room * share >= 1 and gate.try_charge(room * share):
                headroom = room * share
                break
    try:
        cap = gate.statement_cap(
            unit=_WATCHED_CONNECTORS[connector],
            reserve=reserve,
            reserve_in_booking=True,
        )
    except BaseException:
        gate.release_charge(headroom)
        raise
    return WatchedBudget(float(cap) if cap is not None else None, headroom)


def _per_thread(watched: WatchedBudget, project: Path, target: str) -> WatchedBudget:
    """The wall-clock budget shared among dbt's threads (#1817). With
    ``threads`` above one dbt runs nodes at once, each billed for its own
    statement time, so the clock alone would let the summed bill exceed the
    budget: each thread gets its share, and their sum stays inside it."""

    if watched.seconds is None:
        return watched
    from ..connect import _profile_scalar
    from .dev_target import target_output

    raw = target_output(project, target).get("threads", 1)
    try:
        threads = max(int(str(_profile_scalar(raw, os.environ))), 1)
    except (TypeError, ValueError):
        # A count Dex cannot read: share the budget as dbt's largest common
        # setting would, so an unread count never widens the cap.
        threads = 8
    if threads == 1:
        return watched
    return watched._replace(seconds=watched.seconds / threads, threads=threads)


def _deadline_hook(
    adapter: Any, project: Path, target: str
) -> Callable[[], Any] | None:
    """What stops dbt's statement on the warehouse when the watchdog stops dbt
    at the budget (#1817), for an adapter that can: ending the dbt process
    leaves a MotherDuck statement running until MotherDuck notices, billing it.
    The statements are found by the profile and target dbt's query comment
    names; the profile is ``dbt_project.yml``'s, defaulting to its name.

    A project that changes dbt's query comment (``query-comment``: a comment
    of its own, none, or appended) would hide its statements from that lookup,
    so its build is refused before dbt starts rather than left uncapped on the
    warehouse."""

    from .dev_target import DevTargetError

    stop = getattr(adapter, "stop_dbt_statements", None)
    if stop is None:
        return None
    try:
        raw = yaml.safe_load((project / "dbt_project.yml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        return None
    if not isinstance(raw, dict):
        return None
    if "query-comment" in raw and not _default_query_comment(raw["query-comment"]):
        raise DevTargetError(
            "dbt_project.yml sets query-comment, which changes the comment dbt "
            "puts at the start of each statement. Dex finds a build's running "
            "statements on MotherDuck by that comment, to stop them when the "
            "confirmed budget runs out, so it cannot cap this build. Remove "
            "query-comment, or keep only `append: false` and `job-label` under it"
        )
    profile = raw.get("profile") or raw.get("name")
    if not isinstance(profile, str) or not profile:
        return None
    return lambda: stop(profile, target)


def _default_query_comment(setting: Any) -> bool:
    """Whether a ``query-comment`` setting keeps dbt's default comment at the
    start of each statement, where the stop finds it (#1817)."""

    if not isinstance(setting, dict):
        return False
    if set(setting) - {"append", "job-label", "job_label"}:
        return False
    return setting.get("append") in (None, False)


def _spent_watched(
    adapter: Any, watched: WatchedBudget, summary: dict
) -> WatchedBudget:
    """Keep what dbt billed of the headroom :func:`_watched_budget` booked
    charged, and count it against every later statement's cap: dbt's spend is
    ledgered outside the gate, so without this a ``--verify`` phase would size
    its statements from the whole confirmed budget again. Returns the headroom
    still to give back."""

    if watched.seconds is None or adapter is None:
        return watched
    gate = command_args.cost_gate(adapter)
    if gate is None:
        return watched
    spent = _billed_execution_seconds(summary, adapter)
    gate.account_external(spent)
    return watched._replace(headroom=max(watched.headroom - spent, 0.0))


def _release_watched(adapter: Any, watched: WatchedBudget) -> None:
    """Give back the headroom :func:`_watched_budget` booked, once dbt has
    returned: what the build billed is settled from what it ran, and a
    ``--verify`` phase after it charges against the budget left."""

    gate = command_args.cost_gate(adapter) if adapter is not None else None
    if gate is not None and watched.headroom:
        gate.release_charge(watched.headroom)


def _orchestrated_runner(
    orchestrated: Any, connector: Any, paradigm: Any, ceiling: Any, project: Path
) -> Any:
    """The runner a build through Dagster hands the engine, or ``None`` for a
    plain build (#1726)."""

    if orchestrated is None:
        return None
    return orchestrated.runner(
        connector=connector, paradigm=paradigm, ceiling=ceiling, cwd=project
    )


def _plan_edits(
    engine: DexEngine, for_plan: str | None, for_plan_document: Any
) -> list[PlanEdit] | None:
    """The edits of the plan this build answers for, to judge its versions (#859)."""

    with contextlib.suppress(Exception):
        if for_plan:
            store = engine.require_full_store("reading a plan")
            return list(store.load_plan(for_plan).edits)
        if for_plan_document is not None:
            from .portable import verify_plan_document

            return list(verify_plan_document(for_plan_document).edits)
    return None


def _impact_input(
    engine: DexEngine,
    for_plan: str | None,
    for_plan_document: Any,
    repo_root: Any,
    target: str,
    connector: str | None,
) -> Any:
    """What the impact phase needs from the plan this build answers for
    (#1231): its edits and the pre-plan sources ``transform apply`` recorded.
    ``None`` when no plan was named. A plan document carries no recorded
    sources, so its pre-plan SQL comes from git alone."""

    from .downstream_impact import ImpactInput

    if not connector:
        return None
    with contextlib.suppress(Exception):
        recorded = None
        if for_plan:
            stored = engine.require_full_store("reading a plan").load_plan(for_plan)
            edits, project_dir = list(stored.edits), stored.project_dir
            recorded = stored.baseline_sources
        elif for_plan_document is not None:
            from .portable import verify_plan_document

            document = verify_plan_document(for_plan_document)
            edits, project_dir = list(document.edits), document.project_dir
        else:
            return None
        return ImpactInput(
            edits=edits,
            recorded=recorded,
            repo_root=Path(repo_root) if repo_root else None,
            project_dir=project_dir,
            target=target,
            connector=connector,
            marts_paths=list(engine.config.transform.marts_paths),
        )
    return None


def _plan_retirement(
    engine: DexEngine, for_plan: str | None, for_plan_document: Any
) -> dict[str, Any] | None:
    """The retirement contract of the plan this build answers for (#858)."""

    return _plan_contract(engine, for_plan, for_plan_document, "retirement")


def _plan_toggle(
    engine: DexEngine, for_plan: str | None, for_plan_document: Any
) -> dict[str, Any] | None:
    """The toggle contract of the plan this build answers for (#1113)."""

    return _plan_contract(engine, for_plan, for_plan_document, "toggle")


def _plan_contract(
    engine: DexEngine, for_plan: str | None, for_plan_document: Any, key: str
) -> dict[str, Any] | None:
    with contextlib.suppress(Exception):
        if for_plan:
            store = engine.require_full_store("reading a plan")
            return getattr(store.load_plan(for_plan), key)
        if for_plan_document is not None:
            from .portable import verify_plan_document

            return getattr(verify_plan_document(for_plan_document), key)
    return None


def _document_binding(engine: DexEngine, raw: Any, checkout: Path) -> str | None:
    """Identify a document whose final bytes match the checkout."""
    from ..dbt_project import case_only_renames
    from ..edits import EditOp, content_hash
    from .portable import verify_plan_document

    try:
        document = verify_plan_document(raw)
        project = engine.project_dir().resolve()
        root = Path(engine.require_repo_root("checking the plan document"))
        if (
            (root / document.project_dir.replace("\\", "/")).resolve() != project
            or document.edit_target != "project"
            or not document.edits
        ):
            return None
        pairs = case_only_renames([item.as_edit() for item in document.edits])
        renames = {delete.path: create.path for delete, create in pairs.values()}
        for edit in document.edits:
            if edit.kind is EditKind.ORCHESTRATION_YML:
                surface = _orchestration_surface(engine, root)
                if surface is None:
                    return None
                path = surface.contained(edit.path)
            else:
                path = (checkout / edit.path.replace("\\", "/")).resolve()
                if not path.is_relative_to(checkout.resolve()):
                    return None
            if edit.op is EditOp.DELETE:
                if path.exists():
                    # A case-insensitive filesystem resolves the old spelling
                    # too. Require the exact new spelling in the directory.
                    if edit.path not in renames:
                        return None
                    created = checkout / renames[edit.path].replace("\\", "/")
                    if (
                        not path.samefile(created)
                        or created.name
                        not in {p.name for p in created.parent.iterdir()}
                        or PurePosixPath(edit.path).name
                        in {p.name for p in path.parent.iterdir()}
                    ):
                        return None
            elif (
                content_hash(path.read_bytes().decode("utf-8")) != edit.new_content_hash
            ):
                return None
        return document.digest
    except Exception:
        # Optional evidence must never prevent a build or change its result.
        return None


def _verify_build(
    engine: DexEngine,
    project,
    summary: dict,
    requested: bool,
    *,
    adapter=None,
    artifact_directory: Path | None = None,
    invocation_id: str | None = None,
    retirement: dict[str, Any] | None = None,
    toggle: dict[str, Any] | None = None,
    plan_edits: list[PlanEdit] | None = None,
    select: str | None = None,
    attribution: Any = None,
    history: tuple[Path, str] | None = None,
    plan_id: str | None = None,
    document_digest: str | None = None,
    impact: Any = None,
) -> BuildVerification:
    """The sweep, or the statement that it did not run, recorded as the next
    build's baseline.

    Opt-in on every connector, free ones included. Verification on DuckDB costs
    nothing, so making it automatic there was tempting; one flag that means one
    thing on every connector is worth more than saving a caller the flag on one
    of them, and a build whose payload changes shape with the connector is a
    worse contract than a build that always says what it did.

    ``adapter`` is the one the pricing pass already opened, passed through
    rather than re-derived: opening again would settle the gate holding this
    command's reservation and rebuild it, and the counts would then be charged
    against nothing.

    ``artifact_directory`` and ``invocation_id`` are this build's own. The sweep
    reads that directory, not the newest one on disk, and only that
    invocation's run results, so another dbt process writing meanwhile cannot
    hand it a different run's manifest or a different run's passing tests.

    ``select`` carries the build's selector expression, when supplied.

    ``attribution`` is :func:`_attribution_input`'s answer for a ``--for-plan``
    build, and ``history`` the directory and target the sweep is recorded
    under once it ran, so the next plan's build has a baseline (#1230).
    """

    from .artifact_runtime import pinned_artifacts
    from .verify import BuildVerification, verify_build

    if not requested:
        return BuildVerification(
            ran=False, reason="not requested; re-run with --verify to sweep"
        )
    opener = (
        (lambda: adapter)
        if adapter is not None
        else (lambda: engine._adapter("transform build", reads_dev_target=True))
    )
    kwargs: dict[str, Any] = {
        "resolve_adapter": opener,
        "retirement": retirement,
        "toggle": toggle,
        "plan_edits": plan_edits,
        "selection": select,
        "attribution": attribution,
        "impact": impact,
    }
    if artifact_directory is None:
        result = verify_build(engine, Path(project), summary, **kwargs)
    else:
        with pinned_artifacts(artifact_directory, invocation_id):
            result = verify_build(engine, Path(project), summary, **kwargs)
    if result.ran and history is not None:
        from .finding_attribution import record_sweep, unchecked_keys

        record_sweep(
            history[0],
            history[1],
            scope=result.scope,
            suppressed=result.suppressed,
            fingerprints=result.fingerprints,
            unchecked=unchecked_keys(result.payload()),
            acknowledged=result.acknowledged_fingerprints,
            invocation_id=invocation_id,
            plan_id=plan_id,
            document_digest=document_digest,
        )
    return result


def _attribution_input(
    engine: DexEngine,
    for_plan: str | None,
    for_plan_document: Any,
    history_directory: Path | None,
    target: str,
) -> Any:
    """The plan's edits and the sweep recorded before it was applied (#1230).

    ``None`` when no plan was named: with no change there is nothing a finding
    could have been introduced by. A plan document carries no apply time, so a
    sandbox build attributes by lineage and new models alone.
    """

    from .finding_attribution import AttributionInput, load_baseline

    edits = _plan_edits(engine, for_plan, for_plan_document)
    if edits is None:
        return None
    if not for_plan:
        return AttributionInput(
            edits=edits,
            baseline_reason=(
                "a plan document carries no apply time, so no earlier sweep can "
                "be placed before it; attributed by lineage and new models only"
            ),
        )
    # The plan's apply time, or its creation while it is unapplied: never a
    # sweep of the plan's own earlier build.
    cutoff = None
    with contextlib.suppress(Exception):
        stored = engine.require_full_store("reading a plan").load_plan(for_plan)
        cutoff = stored.applied_at or stored.created_at
    baseline = load_baseline(history_directory, target, before=cutoff, plan_id=for_plan)
    return AttributionInput(
        edits=edits,
        baseline=baseline,
        baseline_reason=(
            None
            if baseline is not None
            else (
                f"no `transform build --verify` of target '{target}' was recorded "
                "before this plan was applied; build with --verify before applying "
                "the next plan to give its findings a baseline"
            )
        ),
    )


def _for_plan_document(args: argparse.Namespace) -> Any:
    """The plan document `--for-plan-file` names, or None."""

    path = getattr(args, "for_plan_file", None)
    if path is None:
        return None
    _reject_blank(
        path,
        "--for-plan-file",
        "pass the plan document's path (or `-` for stdin), or omit the flag",
    )
    return sys.stdin.read() if path == "-" else read_payload_file(path)


def cmd_build(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    select = getattr(args, "select", None)
    if select is not None and not isinstance(select, str):
        select = " ".join(select)
    try:
        return to_envelope(
            build(
                engine,
                target=getattr(args, "target", None),
                select=select,
                verify=getattr(args, "verify", False),
                for_plan=getattr(args, "for_plan", None),
                for_plan_document=_for_plan_document(args),
                dependencies=(
                    DependencyPolicy.REFUSE
                    if getattr(args, "no_install_deps", False)
                    else DependencyPolicy.INSTALL
                ),
                full_refresh=getattr(args, "full_refresh", False),
                cold_deps=getattr(args, "cold_deps", False),
            )
        )
    except BuildFailedError as exc:
        # A failed build still bills for the statements dbt ran before it
        # stopped, and a caller sizing the re-run needs that number more than a
        # successful one does. `to_envelope` is what normally lifts `spend` into
        # `data`, and this path does not go through it.
        data = exc.result.data()
        if exc.result.notes:
            data["notes"] = exc.result.notes
        if exc.result.spend is not None:
            data["spend"] = exc.result.spend
        return env.error_for(
            exc,
            data=data,
            cost=exc.result.cost,
            warnings=exc.result.warnings,
        )


def deps(engine: DexEngine) -> DepsResult:
    """Install the project's dbt package dependencies. Writes only
    ``dbt_packages/``, never the warehouse, so it needs no handshake."""

    from .build import deps as run_deps
    from .build import has_package_spec

    project = engine.project_dir()
    if not has_package_spec(project):
        return DepsResult(
            ran=False,
            reason="no packages.yml (or dependencies.yml with packages) in the project",
        )
    # An explicit invocation is a refresh: run even when dbt_packages/ exists.
    summary = run_deps(project)
    messages = summary.pop("messages", [])
    if summary["success"]:
        return DepsResult(ran=True, summary=summary, warnings=messages)
    raise BuildFailedError(
        _failure_message("dbt deps failed", messages),
        result=BuildResult(
            success=False,
            summary={"ran": True, **summary},
            warnings=messages[1:] if messages else [],
        ),
    )


def cmd_deps(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    try:
        return to_envelope(deps(engine))
    except BuildFailedError as exc:
        return env.error_for(exc, data=exc.result.data(), warnings=exc.result.warnings)


def semantic_define(
    engine: DexEngine,
    intent: str,
    edits: list[PlanEdit],
    *,
    definitions: list[semantic_mod.DefinitionEdit] | None = None,
    no_parse: bool = False,
    declarations: list[Any] | None = None,
) -> PlanResult:
    """Author new semantic definitions (entities, dimensions, measures, metrics).

    Refuses a name the project already defines, so an accidental redefinition is
    caught rather than applied; use :func:`semantic_update` to evolve one.
    """

    return _semantic_plan(
        engine,
        intent,
        edits,
        mode="define",
        definitions=definitions,
        no_parse=no_parse,
        declarations=declarations,
    )


def semantic_update(
    engine: DexEngine,
    intent: str,
    edits: list[PlanEdit],
    *,
    definitions: list[semantic_mod.DefinitionEdit] | None = None,
    no_parse: bool = False,
    declarations: list[Any] | None = None,
) -> PlanResult:
    """Evolve existing semantic definitions.

    The mirror of :func:`semantic_define`: refuses a name the project does not
    already have, so a typo does not silently create a second definition.
    """

    return _semantic_plan(
        engine,
        intent,
        edits,
        mode="update",
        definitions=definitions,
        no_parse=no_parse,
        declarations=declarations,
    )


def semantic_plan(
    engine: DexEngine,
    intent: str,
    edits: list[PlanEdit],
    *,
    definitions: list[semantic_mod.DefinitionEdit] | None = None,
    no_parse: bool = False,
    declarations: list[Any] | None = None,
) -> PlanResult:
    """Mixed-intent semantic authoring: one payload may evolve existing
    definitions and add the new ones they depend on; each name is classified
    as defined, updated, or unchanged instead of the whole payload being
    refused."""

    return _semantic_plan(
        engine,
        intent,
        edits,
        mode="plan",
        definitions=definitions,
        no_parse=no_parse,
        declarations=declarations,
    )


# Mode to the public function that owns it. The shims dispatch through this
# rather than reaching past it into `_semantic_plan`, so the CLI really does
# consume the same surface a library caller does.
_SEMANTIC_AUTHORING = {
    "define": semantic_define,
    "update": semantic_update,
    "plan": semantic_plan,
}


def cmd_semantic_define(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _semantic_envelope(args, engine, "define")


def cmd_semantic_update(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _semantic_envelope(args, engine, "update")


def cmd_semantic_plan(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    return _semantic_envelope(args, engine, "plan")


def _validation_error() -> type[Exception]:
    """`.validate`'s error, reached lazily for the reason above it."""

    from .validate import EditValidationError

    return EditValidationError


def _semantic_envelope(
    args: argparse.Namespace, engine: DexEngine, mode: str
) -> env.Envelope:
    try:
        edits, declarations = payload_from_file(
            getattr(args, "edits_file", None), default_kind=EditKind.SEMANTIC_YML
        )
        result = _SEMANTIC_AUTHORING[mode](
            engine,
            getattr(args, "argument", None) or "",
            edits,
            definitions=_definitions_from_payload(
                getattr(args, "definitions_file", None)
            ),
            no_parse=bool(getattr(args, "no_parse", False)),
            declarations=declarations,
        )
    except _validation_error() as exc:
        return env.error_for(exc)
    except DbtParseError as exc:
        return env.error_for(exc, warnings=exc.warnings)
    except ValueError as exc:
        return env.error_for(exc)
    return to_envelope(result, hints=plan_hint(result))


# --- helpers -----------------------------------------------------------------


class DbtParseError(DexError):
    """dbt's own parser refused the authored edits, so nothing was stored.

    The authoritative gate: dex's checks are precise and dbt's is final, and a
    plan dbt cannot parse would only fail later at build time, further from the
    edit that caused it. ``warnings`` carries dbt's remaining messages.
    """

    def __init__(self, message: str, *, warnings: list[str] | None = None):
        super().__init__(message)
        self.warnings = warnings or []


def _execution_seconds(summary: dict | None) -> float:
    """The statement time a dbt run reports: the sum of its nodes'
    ``execution_time``, the one spend figure every non-BigQuery dbt adapter
    gives."""

    return sum(
        float(node.get("execution_time") or 0)
        for node in (summary or {}).get("nodes", [])
    )


def _billed_execution_seconds(summary: dict | None, adapter: Any) -> float:
    """What the nodes' statement time bills, where the connector bills a
    minimum per statement (MotherDuck's pulse: one CU-second, #1817): each node
    that ran raised to it. One node can run more than one statement, so this
    is a floor of what the warehouse billed, never above it. Elsewhere the
    statement time as dbt reports it."""

    bill = getattr(type(adapter), "billed_statement_seconds", None)
    if not callable(bill):
        return _execution_seconds(summary)
    times = (
        float(node.get("execution_time") or 0)
        for node in (summary or {}).get("nodes", [])
    )
    return sum(bill(adapter, seconds) for seconds in times if seconds > 0)


def _record_build_spend(
    store: Store,
    connector: str,
    billed: float | None,
    paradigm,
    estimate: float | None = None,
    *,
    gate_billed: float = 0.0,
    command: str = "transform build",
    reservation_id: str | None = None,
    operation_ids: list[str] | None = None,
) -> dict[str, float | None]:
    """Account a billed dbt run in the spend ledger and report what it cost.

    The paradigm names both units, so a run draws against the same session
    budget as an explore scan and reports spend under the key every other
    command reports it under. ``command`` is what the ledger row is filed under,
    which matters because more than one command now runs dbt: a reader summing
    what `transform build` spent must not be handed another command's rows.

    ``billed`` is ``None`` only where dbt executed statements and reported no
    billing figure for any of them (dbt-bigquery without ``bytes_billed``), which
    is unknown spend rather than none.
    Nothing is ledgered then, because there is no figure to ledger, and the unit
    key still reports ``None`` so the caller reads "unavailable" instead of the
    zero that would under-report it.

    Returns the summary in :meth:`CostGate.spend_summary`'s shape, because a
    build settles outside any gate: dbt executes the statements, so
    ``record_billed`` never fires and the gate's own total stays zero for the
    run. The day's total is read back from the ledger this write just landed in,
    which is the number the next command's gate will start from.

    ``estimate`` is what the handshake priced this build at, written beside what
    it billed exactly as :meth:`CostGate.record_billed` writes it, so a build
    calibrates a later refusal like any other command. It matters more here than
    anywhere else: a build is the largest billed command dex has, so it is both
    the one most likely to be refused over a ceiling and the one whose estimate
    an operator most needs the history of. ``None`` where pricing degraded and
    there was no estimate to record, which :func:`settled_ratios` skips rather
    than counting as a ratio of nothing.

    ``reservation_id`` is the gate's token when the build ran with one, so a
    verified build's dbt row and its folded ``--verify`` statement rows join as
    one command in :func:`settled_ratios`. ``None`` when the build settled with
    no gate (pricing degraded before a connection opened, or a batch runner
    with no gate of its own).

    ``operation_ids`` are the warehouse's own identifiers for the run's
    statements, written on the row so a disputed figure can be looked up there
    (issue #585).
    """

    from ..guards.cost_guard import (
        ledger_field,
        ledger_row,
        spend_field,
        utc_day_start,
    )

    field = ledger_field(paradigm)
    if billed is not None:
        store.append_spend_log(
            # Through the shared builder rather than a dict of its own, which is
            # what keeps a build's row the same row a gate writes. It carries the
            # kind every gate-written settlement carries, because that is what it
            # is, and stamps the gate's `reservation_id` when a gate exists (so a
            # `--verify` build's dbt row and verification rows join as one
            # command) or declares it as null rather than omitting it when no
            # gate exists: a reader joining settlements on that key reads an
            # absent key and a null one as different claims, and only the null
            # one says "this settled outside any reservation".
            ledger_row(
                connector=connector,
                command=command,
                entry="settlement",
                field=field,
                amount=billed,
                reservation_id=reservation_id,
                estimate=estimate,
                operation_ids=operation_ids,
            )
        )
    # Read back best-effort, exactly as gate settlement reports the day's total:
    # what this build billed came from dbt and is exact either way, so a ledger
    # that cannot be read must not turn a build that already spent into a failure
    # reporting nothing. `None` is the documented "day's total unavailable".
    session_spent: float | None = None
    with contextlib.suppress(Exception):
        session_spent = store.spend_since(
            utc_day_start(), field=field, connector=connector
        )
    return {
        # `gate_billed` is what statements dex issued through the gate charged
        # (the folded verification), already in the ledger under this command's
        # own settlement, so it is added to what is reported and not appended
        # again. Reporting dbt's figure alone would under-report the command,
        # which is the one direction a cost guard must never round.
        spend_field(paradigm): None
        if billed is None
        else float(billed) + float(gate_billed),
        "session_spent_today": session_spent,
        # The one command where settlement can genuinely be unknown. dbt runs the
        # statements, so `billed is None` here means statements ran and nobody said
        # what they cost: a bytes-billed adapter that reported no figure. The
        # compute-time adapters report none either, and settle from statement time
        # instead. Stated as its own flag rather than left to be inferred from a
        # null, because a caller summing spend across envelopes has to be able to
        # tell an unknown apart from a zero without knowing which adapters report
        # figures.
        "settled": billed is not None,
        "unknown_settlement": billed is None,
        "reserved": None,
    }


def _operation_ids(summary: dict) -> tuple[list[str] | None, list[str]]:
    """The identifiers the warehouse gave the main statement of each node of one dbt
    run, for the ledger, and the note that says where dbt reported none (issue #585).

    ``None`` rather than an empty list where there is none, as every key a
    ledger row does not have is null. A skipped node ran nothing, so it is not
    one that lacks an identifier.
    """

    # dbt reports no id for a hook or a seed, whatever it ran; an exposure is a no-op.
    ran = [
        n
        for n in summary.get("nodes") or []
        if n.get("status") not in ("skipped", "no-op")
        and not str(n.get("unique_id")).startswith(("operation.", "seed."))
    ]
    found = [
        node["provider_operation_id"] for node in ran if "provider_operation_id" in node
    ]
    if not ran or len(found) == len(ran):
        return found or None, []
    missing = (
        "any node in this run"
        if not found
        else f"{len(ran) - len(found)} of the {len(ran)} nodes that can have one"
    )
    return found or None, [
        f"dbt reported no warehouse operation id for {missing}, so "
        "provider_operation_id is absent there"
    ]


def _settle_dbt_spend(
    summary: dict,
    notes: list[str],
    *,
    paradigm,
    connector: str,
    store: Store,
    estimate: float | None,
    adapter=None,
    gate_billed: float = 0.0,
    uptime_seconds: float = 0.0,
    command: str = "transform build",
    reservation_id: str | None = None,
    uncapped: bool = False,
) -> tuple[dict[str, float | None] | None, list[str]]:
    """What one finished dbt run cost, ledgered, with the note that explains it.

    One function per paradigm's accounting rather than three scattered branches,
    because every caller that runs dbt owes the same three things: read the
    actual out of the artifact in that paradigm's unit, append a ledger row, and
    say which server-side cap bound the run. Returns the spend payload and the
    notes with the cap note in front, since the cap is context for the number
    rather than an afterthought to it.

    ``command`` names the ledger row's command, so a caller that is not a build
    settles under its own name and a reader summing one command's spend is not
    handed another's.

    ``uptime_seconds`` is what the warehouse billed the command beyond its
    statements (Snowflake's resume minimum and idle tail, from the adapter's
    uptime model), folded into this run's row rather than written as a row of
    its own, so the build keeps one estimate-to-billed ratio for calibration.

    ``uncapped`` says the profile lacks the references the connector's cap rides
    on (see ``dev_target.missing_cap_references``), so the note says the build
    ran uncapped instead of naming a cap that was never applied.
    """

    from ..envelope import Paradigm
    from ..guards.cost_guard import spend_field

    spend: dict[str, float | None] | None = None
    operation_ids, unidentified = _operation_ids(summary)
    if paradigm is not Paradigm.FREE_LOCAL:
        notes = [*notes, *unidentified]
    if paradigm is Paradigm.BYTES_SCANNED:
        notes = [
            "each statement was capped server-side by the profile's "
            "maximum_bytes_billed (a per-statement cap, not per run)",
            *notes,
        ]
        # Popped, not read: `data.spend` is the one place any command reports
        # what it billed, and a second copy at the top of `data` that only this
        # command carried was worse than no copy at all (issue #276). A caller
        # reading `data.bytes_billed` saw a build's spend and nothing for a
        # `maintain check` that had just scanned 0.89 GB, and an absent key
        # defaulted to zero reads as free.
        billed = summary.pop("bytes_billed", None)
        if billed is None and summary.get("nodes"):
            # Statements ran and not one of them reported a billing figure, so
            # what this run cost is unknown rather than nothing. Reporting the
            # key as null says exactly that; zero would under-report spend, which
            # is the one direction a cost guard must never round. A run that
            # died before executing anything has an empty `nodes` and really did
            # bill nothing, so it settles at zero like any other free run.
            notes = [
                *notes,
                "dbt reported no billing figure for any statement in this run, "
                "so spend is unknown rather than zero and nothing was appended "
                "to the spend ledger",
            ]
            if gate_billed:
                notes = [
                    *notes,
                    "the verification row counts did bill, and are in the "
                    "ledger and in session_spent_today; an unknown build "
                    "figure plus a known one is still unknown, so they are "
                    "not added into the reported spend",
                ]
        else:
            billed = float(billed or 0.0)
        spend = _record_build_spend(
            store,
            connector,
            billed,
            paradigm,
            estimate,
            gate_billed=gate_billed,
            command=command,
            reservation_id=reservation_id,
            operation_ids=operation_ids,
        )
    elif paradigm is Paradigm.COMPUTE_TIME:
        cap_note = (
            _UNCAPPED_BUILD_NOTE
            if uncapped
            else _COMPUTE_TIME_CAP_NOTES.get(connector, _DEFAULT_COMPUTE_TIME_CAP_NOTE)
        )
        notes = [cap_note, *notes]
        # dbt-snowflake, dbt-databricks, and dbt-redshift report no billing
        # figure, so the actual starts from per-node execution time, which is
        # always known (a run with no nodes burned no seconds). It is statement
        # time, which is not what every one of these warehouses bills: Snowflake
        # bills uptime, and its adapter's model supplies the rest as
        # `uptime_seconds`.
        seconds = _billed_execution_seconds(summary, adapter) + uptime_seconds
        spend = _record_build_spend(
            store,
            connector,
            seconds,
            paradigm,
            estimate,
            gate_billed=gate_billed,
            command=command,
            reservation_id=reservation_id,
            operation_ids=operation_ids,
        )
        translate = getattr(adapter, "compute_spend_translation", None)
        if translate is not None:
            # Unconditional, including at zero seconds: the translated keys
            # (compute-unit-hours, credits, USD) are part of this connector's
            # spend shape, and a run that omitted them would be the same
            # present-sometimes key this issue is about, one level down. Of the
            # reported total, so the gate's share is translated too.
            spend.update(translate(spend[spend_field(paradigm)] or 0.0))
    elif paradigm is Paradigm.DB_LOAD:
        cap_note = (
            _UNCAPPED_BUILD_NOTE
            if uncapped
            else _DB_LOAD_CAP_NOTES.get(connector, _UNCAPPED_BUILD_NOTE)
        )
        notes = [cap_note, *notes]
        # The db-load dbt adapters report no billing figure; per-node execution
        # time is the honest database-seconds actual.
        seconds = _execution_seconds(summary)
        spend = _record_build_spend(
            store,
            connector,
            seconds,
            paradigm,
            estimate,
            gate_billed=gate_billed,
            command=command,
            reservation_id=reservation_id,
            operation_ids=operation_ids,
        )
    return spend, notes


def _settle_raised_build_spend(
    engine: DexEngine,
    project: Path,
    target: str,
    *,
    paradigm,
    connector: str,
    store: Store,
    estimate: float | None,
    adapter=None,
    artifact_directory: Path | None = None,
    stopped_after: float | None = None,
) -> None:
    """Settle spend and warehouse uptime when a billed dbt run raises.

    ``stopped_after`` is set when Dex stopped dbt at the budget (#1817): dbt
    wrote no artifact, and it ran on the warehouse for that long on the wall
    clock, so the run settles at it, a figure that errs high rather than the
    unknown an absent artifact would otherwise give.

    When dbt dies mid-run (for instance on a subprocess timeout), any statements
    it executed before dying ran outside the adapter and their execution time is
    read from whatever partial target/run_results.json it wrote. If an artifact
    was written with executed nodes, those seconds are ledgered against the
    daily ceiling and observed in the warehouse uptime model. If no artifact was
    written (or no nodes ran), the gate's reservation is released and the run
    reports unknown_settlement: true so the caller knows spend occurred but the
    amount cannot be determined.
    """

    from . import dev_target

    gate = command_args.cost_gate(adapter) if adapter is not None else None
    uptime = getattr(adapter, "warehouse_uptime", None)
    from .artifact_runtime import artifact_paths, readable_artifact_dir

    directory = artifact_directory or readable_artifact_dir(project)
    run_results_path = artifact_paths(directory).run_results
    summary: dict[str, Any] | None = None

    if run_results_path.is_file():
        try:
            from .build import _summarize

            completed = subprocess.CompletedProcess(
                args=[], returncode=1, stdout="", stderr=""
            )
            summary = _summarize(
                project, target, completed, artifact_directory=directory
            )
        except Exception:
            summary = None

    forget = getattr(adapter, "forget_metadata", None)
    if forget is not None:
        with contextlib.suppress(Exception):
            forget()

    if stopped_after is not None:
        if uptime is not None:
            with contextlib.suppress(Exception):
                uptime.observe(stopped_after)
            with contextlib.suppress(Exception):
                uptime.settle()
        if gate is not None:
            gate.settle()
        stopped_spend = _record_build_spend(
            store,
            connector,
            billed=float(stopped_after),
            paradigm=paradigm,
            estimate=estimate,
            gate_billed=gate.billed if gate is not None else 0.0,
            command="transform build",
            reservation_id=gate.reservation_id if gate is not None else None,
        )
        if engine is not None:
            engine._last_spend = stopped_spend
        return

    if summary and summary.get("nodes"):
        exec_seconds = _execution_seconds(summary)
        if uptime is not None and exec_seconds > 0:
            with contextlib.suppress(Exception):
                uptime.observe(exec_seconds, span=summary.get("elapsed_seconds"))
        uptime_seconds, _ = uptime.settle() if uptime is not None else (0.0, [])
        if gate is not None:
            gate.settle()
        gate_billed = gate.billed if gate is not None else 0.0

        spend, _ = _settle_dbt_spend(
            summary,
            [],
            paradigm=paradigm,
            connector=connector,
            store=store,
            estimate=estimate,
            adapter=adapter,
            gate_billed=gate_billed,
            uptime_seconds=uptime_seconds,
            reservation_id=gate.reservation_id if gate is not None else None,
            uncapped=bool(
                dev_target.missing_cap_references(project, target, connector)
            ),
        )
        if engine is not None:
            engine._last_spend = spend
    else:
        if uptime is not None:
            with contextlib.suppress(Exception):
                uptime.settle()
        if gate is not None:
            gate.settle()
        gate_billed = gate.billed if gate is not None else 0.0

        spend = _record_build_spend(
            store,
            connector,
            billed=None,
            paradigm=paradigm,
            estimate=estimate,
            gate_billed=gate_billed,
            command="transform build",
            reservation_id=gate.reservation_id if gate is not None else None,
        )
        if engine is not None:
            engine._last_spend = spend


class BuildPricing(NamedTuple):
    """What :func:`_price_build` priced, and the work it left out (#1099)."""

    estimate: float | None
    per_node: dict[str, float]
    notes: list[str]
    upper_bounds: dict[str, str]
    adapter: Any
    unpriced: tuple[str, ...] = ()


def _price_build(
    engine: DexEngine,
    project,
    target: str,
    select: str | None,
    *,
    verify: bool = False,
    artifact_directory: Path | None = None,
    full_refresh: bool = False,
    focus: set[str] | None = None,
    impact: Any = None,
):
    """Price a billed build upfront with a free ``dbt compile`` dry-run.

    Returns a :class:`BuildPricing`, ``(estimate, per_node, notes,
    upper_bounds, adapter, unpriced)``. ``unpriced`` holds the ``cost.unpriced``
    codes for the work ``estimate`` leaves out (#1099): ``build_nodes`` where a
    node could not be priced, ``verification`` where a ``--verify`` phase could
    not be. It is empty where everything the build runs was priced, and empty
    when ``estimate`` is ``None``, since there is then no total to call a floor.
    ``upper_bounds`` maps the per-node lines the connector priced unpruned (an
    incremental watermark a dry run cannot prune on) to why; it is empty unless
    the connector says its estimator has that blind spot. ``estimate`` is ``None``
    when pricing could not be produced (no reachable dex connection, a compile
    failure): the build normally still runs, gated by the ceiling and the
    server-side cap, with a note saying why no number was shown. ClickHouse
    Cloud first proves and caches its mandatory live capacity; failure there is
    re-raised before dbt can spend.

    ``artifact_directory`` is the build's own, so the compile writes, and every
    read below reads, where the build will. ``full_refresh`` prices each
    incremental node as the full rebuild it will run, so a rebuilt node has no
    batch filter left to call an upper bound; one whose own `full_refresh: false`
    keeps its filter is still named.
    """

    from .build import (
        UNPRICED_BUILD_NODES,
        UNPRICED_VERIFICATION,
        _build_env,
        compile_estimate,
        needs_deps,
    )
    from .build import deps as run_deps

    connector = engine.connector or engine.config.connector
    clickhouse_target = engine.config.clickhouse
    cloud_capacity_required = (
        connector == "clickhouse"
        and clickhouse_target is not None
        and clickhouse_target.deployment == "cloud"
    )
    cloud_capacity_proved = False
    adapter = None
    try:
        # A verified build reads the dev namespace while pricing too: on a
        # rebuild its relations exist, and the downstream nodes and the counts
        # that judge them price against their real sizes.
        adapter = engine._adapter("transform build", reads_dev_target=verify)
        if cloud_capacity_required:
            # Unlike the other build translations, ClickHouse Cloud's rate is
            # discovered live rather than configured. Prove and cache it before
            # dbt can spend; a compile failure may still degrade safely after
            # this point because settlement can use the cached rate.
            translate = getattr(adapter, "compute_spend_translation", None)
            if translate is None:
                raise RuntimeError(
                    "ClickHouse Cloud adapter cannot prove live compute capacity"
                )
            translate(0.0)
            cloud_capacity_proved = True
        # dbt compile refuses to run with declared-but-uninstalled packages, and
        # deps writes only dbt_packages/ (never the warehouse), so installing it
        # here during the free preflight is consistent and idempotent on the build.
        if needs_deps(project):
            run_deps(project)
        ceiling = (
            engine.budget if engine.budget is not None else engine.config.budget.ceiling
        )
        compile_env = _build_env(connector, adapter.paradigm, ceiling)
        guard_options: dict[str, Any] = (
            {"approved_functions": frozenset(engine.config.guards.approved_functions)}
            if engine.config.guards.approved_functions
            else {}
        )
        strict = getattr(engine.config.guards, "guarded_subset", False)
        if strict:
            guard_options["guarded_subset"] = True
        # Quoted before anything is priced: it is one line of its own rather
        # than folded into whichever node is priced first, and the model reads
        # the warehouse as this build found it, before dbt wakes it.
        uptime = getattr(adapter, "warehouse_uptime", None)
        priced = compile_estimate(
            project,
            adapter,
            target=target,
            select=select,
            env=compile_env,
            overhead=uptime.quote() if uptime is not None and not strict else 0.0,
            **(
                {"quote_overhead": uptime.quote}
                if strict and uptime is not None
                else {}
            ),
            artifact_directory=artifact_directory,
            full_refresh=full_refresh,
            **guard_options,
        )
        estimate, per_node, notes = priced.total, priced.per_node, priced.notes
        unpriced: list[str] = [] if priced.complete else [UNPRICED_BUILD_NODES]
        if verify:
            # The compile above wrote the manifest this reads, so the sweep's
            # scan can be priced here and confirmed with the build rather than
            # asked about again once the build has already spent.
            from .artifact_runtime import pinned_artifacts, readable_artifact_dir
            from .build import compiled_model_ids, full_refresh_nodes
            from .verify import (
                price_declared_facts,
                price_join_contract,
                price_verification,
            )

            scope = compiled_model_ids(Path(project), artifact_directory)
            # The sweep compares what a full refresh rebuilds, so it prices the
            # counts of those models' parents too.
            recomputed = (
                full_refresh_nodes(
                    artifact_directory or readable_artifact_dir(Path(project))
                )["models"]
                if full_refresh
                else []
            )
            # Priced off the manifest this compile just wrote, not whichever
            # manifest on disk is newest.
            pin = (
                pinned_artifacts(artifact_directory)
                if artifact_directory is not None
                else contextlib.nullcontext()
            )
            with pin:
                scan, scan_notes = price_verification(
                    adapter, Path(project), scope=scope, recomputed=recomputed
                )
                facts, facts_notes = price_declared_facts(
                    adapter, Path(project), scope=scope, engine=engine, focus=focus
                )
                joins, join_notes = price_join_contract(
                    adapter, Path(project), scope=scope
                )
            # Each phase returns a note only when it could not price its
            # statements, so a note is the phase's own "left out" (#1099).
            if scan_notes or facts_notes or join_notes:
                unpriced.append(UNPRICED_VERIFICATION)
            notes = [*notes, *scan_notes]
            if scan:
                estimate += scan
                per_node = {**per_node, "(row counts)": scan}
            notes = [*notes, *facts_notes]
            if facts:
                estimate += facts
                per_node = {**per_node, "(declared facts)": facts}
            notes = [*notes, *join_notes]
            if joins:
                estimate += joins
                per_node = {**per_node, "(join overlap probes)": joins}
            if impact is not None:
                from .artifact_runtime import artifact_paths
                from .verify import price_impact

                # The models below the plan's edits, against the tree before
                # it (#1231): compiled here once and reused by the sweep. A
                # fresh pin: the one above is spent once its block exits.
                with (
                    pinned_artifacts(artifact_directory)
                    if artifact_directory is not None
                    else contextlib.nullcontext()
                ):
                    moved, impact_notes = price_impact(
                        engine,
                        adapter,
                        Path(project),
                        impact,
                        artifact_paths(artifact_directory).manifest
                        if artifact_directory is not None
                        else None,
                    )
                notes = [*notes, *impact_notes]
                if impact_notes and UNPRICED_VERIFICATION not in unpriced:
                    unpriced.append(UNPRICED_VERIFICATION)
                if moved:
                    estimate += moved
                    per_node = {**per_node, "(downstream impact)": moved}
        upper_bounds: dict[str, str] = {}
        # Under a full refresh the rebuilt nodes compile without their batch
        # filter, so only a model whose `full_refresh: false` keeps it is named.
        if getattr(adapter, "prunes_dynamic_bounds_at_run_time", False):
            from .build import dynamic_bound_nodes

            upper_bounds = {
                label: reason
                for label, reason in dynamic_bound_nodes(
                    project,
                    dialect=adapter.dialect,
                    artifact_directory=artifact_directory,
                ).items()
                if label in per_node
            }
        return BuildPricing(
            estimate, per_node, notes, upper_bounds, adapter, tuple(unpriced)
        )
    except Exception as exc:
        if engine.config.guards.approved_functions or getattr(
            engine.config.guards, "guarded_subset", False
        ):
            # An enabled execution check cannot degrade to an unchecked build.
            raise
        if cloud_capacity_required and not cloud_capacity_proved:
            raise
        note = (
            f"could not price this build upfront ({env.failure_text(exc)}); "
            "the budget and the server-side per-statement cap still bind"
        )
        return BuildPricing(None, {}, [env.redact(note)], {}, adapter)


def _build_confirmation(target: str, cost, notes=()):
    from ..results import ConfirmationRequest

    return ConfirmationRequest(
        cost=cost,
        data={
            "command": "transform build",
            "target": target,
            "hint": "review the cost, then re-run with --confirm (and --budget on "
            "billed connectors)",
        },
        warnings=list(notes),
    )


def _build_evidence(
    engine: DexEngine,
    project,
    target: str,
    select: str | None,
    for_plan: str | None,
    for_plan_document: Any = None,
    *,
    artifact_directory: Path | None = None,
    full_refresh: bool = False,
    expected_invocation_id: str | None = None,
) -> BuildEvidence | None:
    """Read dbt's artifacts and say what the build established, or nothing.

    ``None`` rather than a partial block wherever the evidence cannot be built,
    because an evidence payload that could not read the run is worse than no
    evidence: it reports an outcome nobody measured. The build's own result is
    unaffected either way.
    """

    from .evidence import build_evidence

    edits = None
    plan_digest = None
    if for_plan:
        from .portable import plan_document

        store = engine.require_full_store("checking what a build validated")
        stored = store.load_plan(for_plan)
        edits = list(stored.edits)
        plan_digest = plan_document(stored).digest
    elif for_plan_document is not None:
        from .portable import verify_plan_document

        document = verify_plan_document(for_plan_document)
        edits = [edit.as_edit() for edit in document.edits]
        plan_digest = document.digest

    source_digest = None
    with contextlib.suppress(Exception):
        from ..dbt_project import load
        from .grounding import source_digest as digest_of

        source_digest = digest_of(load(project))

    try:
        return build_evidence(
            project,
            target=target,
            select=select,
            edits=edits,
            plan_digest=plan_digest,
            source_digest=source_digest,
            artifact_directory=artifact_directory,
            full_refresh=full_refresh,
            expected_invocation_id=expected_invocation_id,
        )
    except Exception:
        # Includes ForeignInvocationError: results another invocation wrote
        # yield no evidence rather than evidence about the wrong run.
        return None


def _shape_build_result(
    summary: dict,
    cost,
    paradigm,
    connector: str,
    store: Store,
    extra_notes=(),
    session_ceiling: float | None = None,
    session_ceiling_declined: bool = False,
    gate=None,
    adapter=None,
    evidence: BuildEvidence | None = None,
    verification: BuildVerification | None = None,
    decisions: list[dict[str, Any]] | None = None,
    uncapped: bool = False,
    engine: DexEngine | None = None,
    completion_inputs: dict[str, Any] | None = None,
) -> BuildResult:
    """Shape a finished dbt run per paradigm, and ledger what it actually cost.

    ``extra_notes`` carries anything learned before the run (a degraded-pricing
    note, dev-target warnings); the per-paradigm note explains the server-side cap
    that binds the spend, and actual billed magnitude is recorded to the ledger
    *and* reported on the result, so a host summing settled spend from envelopes
    sees builds rather than silently counting them as free.

    It is reported in exactly one place, ``data.spend``, which every billed
    command reports under. Anything a caller has to look for in a second key on
    some commands and not others is a key whose absence reads as a value, and the
    value it read as here was zero (issue #276). For the same reason a billed
    paradigm always reports the key, whatever it settled at: a spend of zero and
    "this command does not report spend" have to be distinguishable.

    A failed run reports its spend too: dbt bills for the statements it ran
    before it stopped, and a caller sizing the re-run needs that number more
    than a successful one does.

    dbt has returned by the time this runs, so the headroom the handshake booked
    is released here, before the ledger is read back. A build is the longest
    billed command dex has, which makes it both the one whose hold matters most
    to a concurrent command and the one where reporting the day's total without
    releasing first would overstate it by the whole estimate.
    """

    from ..guards.cost_guard import (
        no_session_ceiling_warning,
        unserialized_ledger_warning,
    )

    # The warehouse's uptime first, folded into dbt's row below rather than
    # booked by the gate as a row of its own, so the build keeps one
    # estimate-to-billed ratio. Settling the model here leaves the gate's own
    # hook nothing to book.
    uptime = getattr(adapter, "warehouse_uptime", None)
    uptime_seconds, uptime_notes = uptime.settle() if uptime is not None else (0.0, [])
    # On this command the gate bills for the folded verification and nothing
    # else, because dbt spends outside the gate entirely and the compile that
    # priced the run only dry-ran.
    if gate is not None:
        gate.settle()
    gate_billed = gate.billed if gate is not None else 0.0
    messages = summary.pop("messages", [])
    summary.pop("elapsed_seconds", None)
    notes = [*extra_notes, *summary.pop("notes", [])]
    if (
        uptime is None
        and connector in _UNMODELED_UPTIME_NOTES
        and _execution_seconds(summary) > 0
    ):
        uptime_notes = [_UNMODELED_UPTIME_NOTES[connector]]
    informational: list[str] = []
    if verification is not None:
        notes = [*notes, *verification.warnings]
        informational = list(verification.notes)
        if verification.findings:
            notes = [
                *notes,
                f"verification found {len(verification.findings)} issue(s) in the "
                "nodes this build touched; they are reported in "
                "data.verification.findings and do not change the build's status",
            ]
    # What the handshake priced this build at, ledgered beside what it billed so
    # a later over-ceiling refusal on this connector can say how far the two
    # have run apart. `None` on the degraded-pricing path, where there was no
    # estimate to compare against and inventing one would be worse than none.
    estimate = getattr(cost, "estimate", None)
    spend, notes = _settle_dbt_spend(
        summary,
        notes,
        paradigm=paradigm,
        connector=connector,
        store=store,
        estimate=estimate,
        adapter=adapter,
        gate_billed=gate_billed,
        uptime_seconds=uptime_seconds,
        reservation_id=gate.reservation_id if gate is not None else None,
        uncapped=uncapped,
    )
    if engine is not None:
        engine._last_spend = spend
    notes = [
        *notes,
        *uptime_notes,
        *no_session_ceiling_warning(
            paradigm, session_ceiling, declined=session_ceiling_declined
        ),
        *unserialized_ledger_warning(
            paradigm,
            session_ceiling,
            callable(getattr(store, "spend_lock", None)),
        ),
    ]
    if summary["success"]:
        result = BuildResult(
            success=True,
            summary=summary,
            evidence=evidence,
            cost=cost,
            spend=spend,
            notes=informational,
            warnings=[*notes, *messages],
            decisions=decisions,
        )
        if verification is not None:
            result.verification = verification.payload()
            # An offer, never a pending confirmation, and the departure from
            # `Result`'s usual rule is deliberate: the build the caller asked
            # for is finished and billed. Reporting `needs_confirmation` would
            # tell a host nothing had run and invite it to pay for the whole
            # build a second time to get the counts.
            result.pending_offer = verification.offer
        _attach_completion(result, verification, completion_inputs)
        return result
    # Agents triage from `errors` first, so the first real dbt message rides there;
    # the rest stay in warnings.
    deps_info = summary.get("deps")
    refresh_info = summary.get("full_refresh")
    if deps_info and not deps_info.get("success", True):
        prefix = "dbt deps failed"
    elif (
        refresh_info
        and not refresh_info.get("requested")
        and not refresh_info.get("success", True)
    ):
        prefix = "dbt seed --full-refresh failed"
    else:
        prefix = "dbt build failed"

    failed = BuildResult(
        success=False,
        summary=summary,
        # A failed build is exactly where the evidence is worth most: which
        # node failed, which were skipped behind it, and whether any of the
        # nodes the change required ran at all.
        evidence=evidence,
        cost=cost,
        spend=spend,
        notes=informational,
        warnings=[*notes, *(messages[1:] if messages else [])],
        decisions=decisions,
    )
    if verification is not None:
        # A failed build is when "which node failed, and which were skipped
        # because of it" is worth most, and `cmd_build` builds that envelope by
        # hand from `result.data()`, so the payload reaches it from here.
        failed.verification = verification.payload()
    _attach_completion(failed, verification, completion_inputs)
    raise BuildFailedError(_failure_message(prefix, messages), result=failed)


def _cold_with_outcome(
    result: BuildResult, report: dict[str, Any] | None
) -> dict[str, Any] | None:
    """The cold report, saying whether this run really rebuilt anything in dev."""

    if report is None or not report.get("reinstalled"):
        return report
    nodes = result.evidence.nodes if result.evidence is not None else []
    return {
        **report,
        "rebuilt_dev_relations": sum(
            1
            for node in nodes
            if node.unique_id.startswith(("model.", "seed.", "snapshot."))
            and node.status.lower() == "success"
        ),
    }


def _install_dir(project: Any) -> str | None:
    """Where the project installs packages, relative to it, or ``None``."""

    if not project:
        return None
    from .build import packages_dir

    try:
        return packages_dir(project).relative_to(Path(project)).as_posix()
    except (ValueError, OSError, TypeError):
        return None


def _attach_prerequisites(
    result: BuildResult, inputs: dict[str, Any]
) -> list[dict[str, Any]]:
    """Name each failed node's owner, plan relation and repair routes (#860).

    Returns every diagnosis, so each blocker in the bounded block is annotated. The
    payload keeps the most useful: what stops a deliverable, then models before tests.
    """

    from .evidence import FAILED_STATUSES
    from .prerequisites import MAX_PREREQUISITES, diagnose

    evidence = result.evidence
    if evidence is None:
        return []
    failed = [
        (node.unique_id, node.status, node.message)
        for node in evidence.nodes
        if node.status.lower() in FAILED_STATUSES
    ]
    if not failed:
        return []
    coverage = evidence.coverage
    found = diagnose(
        failed,
        inputs.get("manifest"),
        # A plan whose edits name no node could have reached any of them.
        required=(
            list(coverage.required)
            if coverage is not None and not coverage.undetermined
            else None
        ),
        edits=inputs.get("edits"),
        previous_run=inputs.get("previous_run"),
        install_dir=_install_dir(inputs.get("project")),
        build_target=inputs.get("build_target"),
    )
    found.sort(
        key=lambda entry: (
            not entry["blocks"],
            entry["unique_id"].startswith(("test.", "unit_test.")),
        )
    )
    result.prerequisites = found[:MAX_PREREQUISITES]
    result.prerequisites_elided = max(0, len(found) - MAX_PREREQUISITES)
    return found


def _prose_population(result: BuildResult, inputs: dict[str, Any]) -> list[str]:
    """The required models whose population nothing can run, as their YAML says."""

    from ..dbt_project import load as load_project
    from . import drafting

    coverage = result.evidence.coverage if result.evidence is not None else None
    project = inputs.get("project")
    if coverage is None or not coverage.required or project is None:
        return []
    # An annotation on the block: failing here leaves it unnamed, nothing more.
    with contextlib.suppress(Exception):
        files = {
            path: source.content
            for path, source in load_project(project).files.items()
            if path.endswith((".yml", ".yaml"))
        }
        return [
            name
            for name in coverage.required
            if drafting.population_contract(drafting.read_declared(files, name))
            == "prose"
        ]
    return []


def _attach_completion(
    result: BuildResult,
    verification: BuildVerification | None,
    inputs: dict[str, Any] | None,
) -> None:
    """Lead the payload with the bounded completion block (#855).

    Derived from what the result already holds, so it can never disagree with
    the evidence beneath it. No evidence means nothing to summarize, and the
    block is absent rather than a summary of a run nobody read. Total by
    design: a defect here must not turn a finished, billed build into an error.
    """

    from .completion import ChangeRef, ComparisonState, summarize_completion
    from .orchestration_build import completion_input

    inputs = inputs or {}
    result.cold_verification = _cold_with_outcome(result, inputs.get("cold"))
    orchestrated = inputs.get("orchestrated")
    if orchestrated is not None:
        # What the selection and the run said, beside the record's codes.
        result.notes.extend(orchestrated.notes)
    if result.evidence is None:
        return
    try:
        states = inputs.get("comparisons")
        diagnosed = _attach_prerequisites(result, inputs)
        release_warning = _elementary_release_warning(inputs)
        if release_warning is not None:
            result.warnings.append(release_warning)
        result.completion = summarize_completion(
            result.evidence,
            result.verification,
            process={
                "success": result.summary.get("success"),
                "returncode": result.summary.get("returncode"),
            },
            change=ChangeRef(
                plan_id=inputs.get("plan_id"),
                source=inputs.get("source"),
                selector=result.evidence.selection.requested,
            ),
            graph=inputs.get("graph"),
            comparisons=(
                [ComparisonState.model_validate(s) for s in states]
                if states is not None
                else None
            ),
            findings_dropped=verification.dropped if verification is not None else 0,
            verification_offered=result.pending_offer is not None,
            prerequisites=diagnosed,
            cold=result.cold_verification,
            prose_population=_prose_population(result, inputs),
            identifier_conversions=inputs.get("identifier_conversions"),
            change_scope=inputs.get("change_scope"),
            incremental_replay=_incremental_replay_inputs(result, inputs),
            repair=inputs.get("repair"),
            population_accepted=inputs.get("population_accepted"),
            unchecked_tests=_unchecked_tests(
                {
                    **inputs,
                    "invocation_id": result.evidence.invocation.get("invocation_id"),
                }
            ),
            orchestration=completion_input(orchestrated, result.evidence),
        )
        # The list may be capped, or cut whole by the budget: the count is
        # what was listed plus what the cut took.
        unchecked = len(
            result.completion.assurance.unchecked_tests or []
        ) + result.completion.elided.get("assurance.unchecked_tests", 0)
        if unchecked:
            # A pointer line, like verification's, so a caller reading the
            # warnings alone learns that a passing test vouched for nothing.
            result.warnings.append(
                f"{unchecked} passing Elementary test(s) are not counted toward "
                "any model's assurance (compiled to the package's no-results "
                "query, judged against history dex did not measure, or run by an "
                "Elementary release dex was not run against); they are "
                "under data.completion.assurance.unchecked_tests with a "
                "reason_code, any past the list's cap counted in "
                "data.completion.elided"
            )
    except Exception as exc:
        result.notes.append(
            f"could not summarize this build's completion ({type(exc).__name__}); "
            "the full evidence is under data.evidence and data.verification"
        )


def _unchecked_tests(inputs: dict[str, Any]) -> dict[str, str] | None:
    """The tests whose pass checked nothing in this build, with why (#1308).

    Read from the build's own manifest, which holds each test's compiled SQL,
    and from what the installed Elementary package does for the target that
    manifest was parsed for. A project without the package has none. Best
    effort: an unreadable manifest leaves every test counted as it was.
    """

    runtime = _elementary_runtime(inputs)
    if runtime is None:
        return None
    from . import elementary as elementary_mod

    with contextlib.suppress(Exception):
        manifest = inputs["manifest"]
        run = None
        # Another build can replace both files after we captured the evidence.
        # Matching each other is insufficient to attribute timing to this build.
        invocation = inputs.get("invocation_id")
        if (
            invocation
            and invocation == (manifest.get("metadata") or {}).get("invocation_id")
            and inputs.get("run_results_path")
            and any(
                "sla_deadline" in str(node.get("compiled_code") or "").lower()
                for node in manifest.get("nodes", {}).values()
                if isinstance(node, dict) and node.get("resource_type") == "test"
            )
        ):
            with contextlib.suppress(OSError, ValueError):
                run = json.loads(inputs["run_results_path"].read_text(encoding="utf-8"))
        return dict(elementary_mod.unchecked_tests(manifest, runtime, run)) or None
    return None


def _elementary_release_warning(inputs: dict[str, Any]) -> str | None:
    """The warning for an Elementary release dex was not run against (#1445),
    ``None`` where the release is supported or the package is not installed."""

    runtime = _elementary_runtime(inputs)
    return runtime.release_warning() if runtime is not None else None


def _elementary_runtime(inputs: dict[str, Any]) -> Any:
    """What the installed Elementary package does for the build's target, read
    from the build's own manifest; ``None`` where it cannot be read."""

    manifest = inputs.get("manifest")
    project = inputs.get("project")
    if not isinstance(manifest, dict) or project is None:
        return None
    from . import elementary as elementary_mod

    with contextlib.suppress(Exception):
        return elementary_mod.read(project, manifest)
    return None


def _incremental_replay_inputs(
    result: BuildResult, inputs: dict[str, Any]
) -> dict[str, dict[str, Any]] | None:
    """Each incremental model the plan edited, with the unit tests that run its
    ``is_incremental()`` branch and whether this build full-refreshed it (#1130).

    Read from the plan's model edits and this build's manifest, matched on the
    file a model is defined in, so a model the plan only reads carries nothing.
    Keyed on dbt's label for the node; ``answers`` holds every name a required
    deliverable may use for it.
    """

    from ..dbt_project import manifest_node_label

    edits = inputs.get("edits")
    manifest = inputs.get("manifest")
    if not edits or not isinstance(manifest, dict):
        return None
    edited = {
        Path(edit.path).as_posix()
        for edit in edits
        if getattr(edit, "kind", None) is EditKind.MODEL_SQL
        and getattr(edit, "op", None) is not EditOp.DELETE
    }
    # A `partitions` written in YAML alone owes the replay too (#1903).
    partitioned = _partitions_changed(inputs, edits)
    if not edited and not partitioned:
        return None
    refresh = result.summary.get("full_refresh") or {}
    refreshed = set(refresh.get("models") or []) if refresh.get("requested") else set()
    root_project = (manifest.get("metadata") or {}).get("project_name")
    found: dict[str, dict[str, Any]] = {}
    for unique_id, node in (manifest.get("nodes") or {}).items():
        if not isinstance(node, dict) or node.get("resource_type") != "model":
            continue
        if (node.get("config") or {}).get("materialized") != "incremental":
            continue
        path = posix(node.get("original_file_path"))
        label = manifest_node_label(unique_id, node)
        # A YAML change names this project's models: an installed package's
        # model of the same name is not the one it declared (#1903).
        own = not root_project or node.get("package_name") in (None, root_project)
        names = {label, str(node.get("name") or "")} if own else set()
        if not path or not (
            names & partitioned
            or any(
                path == candidate or candidate.endswith("/" + path)
                for candidate in edited
            )
        ):
            continue
        tests = _incremental_unit_tests(manifest, node, _project_window_vars(inputs))
        found[label] = {
            "tests": [test.unique_id for test in tests],
            "full_refreshed": label in refreshed,
            "answers": sorted({label, str(node.get("name") or ""), Path(path).stem}),
        }
        if names & partitioned:
            found[label]["declared"] = True  # its `partitions` changed (#1903)
        if _declares_partitions(node):
            # A partitioned model has two incremental runs (#1739): one
            # partition's window, and the watermark a run with none takes.
            found[label]["partitioned"] = True
            found[label]["kinds"] = {test.unique_id: test.kind for test in tests}
    return found or None


def _partitions_changed(inputs: dict[str, Any], edits: list[Any]) -> set[str]:
    """The models whose declared ``partitions`` the plan adds, changes or
    removes (#1903): as the stored plan recorded them, else worked out from
    the plan's YAML edits (a plan document, or a plan stored before the
    field). Each file's state before the plan is the text that hashes to the
    preimage the plan recorded: the file itself while the plan is unapplied,
    else its git ``HEAD`` blob. Where one cannot be read, every model the plan's
    YAML names counts, so the obligation reads unchecked rather than going
    missing."""

    recorded = inputs.get("partitions_changed")
    if recorded is not None:
        return set(recorded)
    yaml_edits = [
        edit for edit in edits if getattr(edit, "kind", None) is EditKind.SCHEMA_YML
    ]
    project = inputs.get("project")
    if not yaml_edits or project is None:
        return set()
    from ..dbt_project import content_hash
    from ..dbt_project import load as load_project
    from .downstream_impact import _git_head
    from .partition_window import partitions_changes

    with contextlib.suppress(Exception):
        view = load_project(Path(project))
        files = {path: source.content for path, source in view.files.items()}
        after, before = dict(files), dict(files)
        heads: dict[str, str] = {}
        unread: list[Any] = []
        for edit in yaml_edits:
            if edit.op is EditOp.DELETE:
                after.pop(edit.path, None)
            elif edit.new_content is not None:
                after[edit.path] = edit.new_content
            if edit.old_content_hash is None:
                before.pop(edit.path, None)  # the plan creates the file
                continue
            current = files.get(edit.path)
            if current is not None and content_hash(current) == edit.old_content_hash:
                continue  # unapplied: `before` already holds the preimage
            head = _git_head(
                inputs.get("repo_root"),
                str(inputs.get("project_dir") or "."),
                edit.path,
            )
            if head is not None and content_hash(head) == edit.old_content_hash:
                before[edit.path] = head
                continue
            unread.append(edit)
            if head is not None:
                heads[edit.path] = head
        paths = [edit.path for edit in yaml_edits]
        if not unread:
            return set(partitions_changes(before, after, paths))
        names: set[str] = set()
        for side in (before, heads, after):
            names.update(partitions_changes(None, side, paths))
        if any(edit.op is EditOp.DELETE for edit in unread):
            names |= _undeclared_models(after)
        return names
    return set()


def _undeclared_models(files: dict[str, str]) -> set[str]:
    """The models no YAML file has an entry for. dbt takes one entry per model,
    so a model named only in a YAML file the plan deleted is among them."""

    from .partition_window import partitions_changes

    declared = {
        label.split(".v", 1)[0] for label in partitions_changes(None, files, files)
    }
    return {Path(path).stem for path in files if path.endswith(".sql")} - declared


def _project_window_vars(inputs: dict[str, Any]) -> set[str]:
    """The window vars the build's ``dbt_project.yml`` sets, which a unit test
    that does not override them inherits (#1739)."""

    project = inputs.get("project")
    if project is None:
        return set()
    from . import partition_window

    with contextlib.suppress(OSError):
        text = (Path(project) / "dbt_project.yml").read_text(encoding="utf-8")
        return partition_window.declared_project_vars({"dbt_project.yml": text})
    return set()


def _declares_partitions(node: dict[str, Any]) -> bool:
    """Whether the manifest node carries ``config.meta.dex.partitions``
    (#1738), where dbt puts the declaration's rendered ``meta``."""

    for meta in ((node.get("config") or {}).get("meta"), node.get("meta")):
        dex = meta.get("dex") if isinstance(meta, dict) else None
        if isinstance(dex, dict) and dex.get("partitions"):
            return True
    return False


def _completion_inputs(
    engine: DexEngine,
    for_plan: str | None,
    for_plan_document: Any,
    artifact_directory: Path | None,
    project: Path,
    cold_report: dict[str, Any] | None = None,
    *,
    previous_run: dict[str, Any] | None = None,
    orchestrated: Any = None,
    build_target: str | None = None,
) -> dict[str, Any]:
    """What the completion block reads beyond the result: the change it was
    asked to validate, the manifest's dependency edges (a skip's cause, a
    test's model), and the plan's recorded refactor comparisons. Each is
    best-effort; a missing one leaves its part of the block unnamed."""

    inputs: dict[str, Any] = {
        "project": project,
        "previous_run": previous_run,
        "orchestrated": orchestrated,
        # The target this build read its parents from, resolved the way
        # the build resolves it, so a missing parent's pointer names it
        # rather than assuming dev (#1974).
        "build_target": build_target or engine.config.dbt_target or "dev",
    }
    with contextlib.suppress(Exception):
        inputs["repo_root"] = Path(engine.require_repo_root("reading a plan"))
    if cold_report is not None:
        inputs["cold"] = cold_report
    if for_plan:
        inputs.update(plan_id=for_plan, source="for_plan")
        with contextlib.suppress(Exception):
            stored = engine.require_full_store("reading a plan").load_plan(for_plan)
            inputs["edits"] = list(stored.edits)
            inputs["comparisons"] = refactor_comparison_states(stored)
            inputs["identifier_conversions"] = (
                getattr(stored, "identifier_conversions", None) or {}
            )
            inputs["change_scope"] = getattr(stored, "change_scope", None) or {}
            inputs["repair"] = getattr(stored, "repair", None)
            inputs["population_accepted"] = getattr(
                stored, "population_acceptance", None
            )
            inputs["partitions_changed"] = stored.partitions_changed
            inputs["project_dir"] = stored.project_dir
    elif for_plan_document is not None:
        inputs["source"] = "for_plan_file"
        with contextlib.suppress(Exception):
            from .portable import verify_plan_document

            document = verify_plan_document(for_plan_document)
            inputs["plan_id"] = document.plan_id
            inputs["edits"] = [edit.as_edit() for edit in document.edits]
            inputs["project_dir"] = document.project_dir
    with contextlib.suppress(Exception):
        from .artifact_runtime import artifact_paths, readable_artifact_dir

        directory = artifact_directory or readable_artifact_dir(project)
        manifest = json.loads(
            artifact_paths(directory).manifest.read_text(encoding="utf-8")
        )
        inputs["manifest"] = manifest
        inputs["run_results_path"] = artifact_paths(directory).run_results
        inputs["graph"] = {
            uid: list((node.get("depends_on") or {}).get("nodes") or [])
            for section in ("nodes", "unit_tests")
            for uid, node in (manifest.get(section) or {}).items()
            if isinstance(node, dict)
        }
    return inputs


def _failure_message(prefix: str, messages: list[str]) -> str:
    return f"{prefix}: {messages[0]}" if messages else prefix


def _orchestration_surface(engine: DexEngine, repo_root: Any) -> Any:
    """Where an `orchestration_yml` edit may write, or None with
    orchestration off (#1721)."""

    from .orchestration_edits import orchestration_surface

    return orchestration_surface(engine.config, repo_root)


def _skip_unchanged_orchestration(
    engine: DexEngine, edits: list[PlanEdit]
) -> tuple[list[PlanEdit], list[str]]:
    """Leave out an orchestration upsert whose content is already the file,
    as `_skip_unchanged` does for the dbt project's (#1415)."""

    if not edits:
        return [], []
    surface = _orchestration_surface(
        engine, engine.require_repo_root("planning an orchestration edit")
    )
    if surface is None:
        return edits, []  # `plans.plan` refuses them, naming the setting
    from .orchestration_edits import admit_orchestration_edit

    kept: list[PlanEdit] = []
    same: list[str] = []
    for edit in edits:
        # Admitted first: content the kind refuses (a `{{` in the schedule) is
        # refused even where the file on disk already holds it.
        admit_orchestration_edit(edit, surface)
        found = surface.read(edit.path)
        if (
            edit.op is EditOp.UPSERT
            and found is not None
            and found.content == edit.new_content
        ):
            same.append(edit.path)
        else:
            kept.append(edit)
    notes = [f"left out, already the file on disk: {', '.join(same)}"] if same else []
    return kept, notes


def _make_plan(
    engine: DexEngine,
    intent: str,
    edits: list[PlanEdit],
    *,
    no_parse: bool = False,
    orchestration: list[PlanEdit] | None = None,
    orchestration_record: dict[str, Any] | None = None,
) -> PlanResult:
    from ..adapters import get_dialect
    from ..adapters.project import PlacingProject, placement_gap

    repo_root = engine.require_repo_root("storing a transform plan")
    editable = engine.editable_project()
    # The directory these edits are pinned against has to name the same project
    # as the surface they are checked in, or an existing file hashes as absent
    # and the apply that follows conflicts on a file nobody edited. A format
    # declaring a surface answers both from its own view, so the directory is
    # left to `plans.plan` to read there rather than asserted from dbt's here.
    # Everything else predates the seam and keeps dbt's configured pin, which
    # that function's own fallback (discovery from the repo root) would not
    # honor. For dbt the two agree by construction: its view loads the same
    # resolved directory `project_dir()` returns.
    #
    # Asked structurally: the branch turns on the format having a whole keyspace
    # (a view to pin against, and a surface to check in), and a format holding
    # one without the other has neither. `placement_gap` names the member it is
    # missing, on the plan path as well as on reconcile's, because this is the
    # other command that would otherwise fall silently back to dbt's discovery
    # and refuse with "no dbt project found" in a repository that has none.
    places = isinstance(editable, PlacingProject)
    gap = placement_gap(editable)
    compiled_models = {}
    compilation = None
    compile_required = False
    uncompiled_notes: list[str] = []
    if _has_dbt_project(engine) and no_parse:
        uncompiled_notes = _refuse_uncompiled(edits)
    elif _has_dbt_project(engine):
        from .validate import needs_compilation

        compile_required = any(
            e.kind is EditKind.MODEL_SQL
            and e.new_content is not None
            and needs_compilation(e.new_content)
            for e in edits
        )
    if compile_required:
        from ..dbt_project import load as load_project
        from .compile import compile_models
        from .validate import assert_profiles_safe

        project = engine.project_dir()
        view = load_project(project)
        assert_profiles_safe(view, edits)
        overrides = pii_override_paths(engine.config.pii_overrides)
        cache = readable_cache(engine.store) if _has_seed(edits) else None
        for edit in edits:
            plans_mod.admit_edit(
                edit,
                view,
                project,
                cache=cache,
                pii_overrides=overrides,
                defer_compilation=True,
            )
        # dbt compile refuses a project whose declared packages are not
        # installed, in words naming raw `dbt deps`; the parse gate's check,
        # read against the post-edit tree, refuses first in Dex's (#1166).
        from .build import assert_plan_packages_installed

        assert_plan_packages_installed(project, edits)
        compiled_models, compilation = compile_models(engine, edits)
    try:
        stored, diffs, warnings = plans_mod.plan(
            intent,
            [*edits, *(orchestration or [])],
            None if places else engine.project_dir(),
            repo_root,
            store=engine.require_full_store("storing a semantic plan"),
            # The reviewed columns a human has already cleared, so the seed
            # gate's refusal can be lifted the same documented way every other
            # PII refusal is.
            pii_overrides=pii_override_paths(engine.config.pii_overrides),
            # Which house-convention warnings this project has left on. A style
            # judgment is the one kind of check a repo gets to decline, and the
            # decision belongs in the committed config rather than in a flag,
            # so it holds for every caller rather than for whoever remembered.
            conventions=engine.config.conventions,
            # Reserved-word column names are the connector's, so the plan
            # warns on a test only that warehouse would fail to compile.
            dialect=get_dialect(engine.connector or engine.config.connector),
            # Agent-authored edits, which is the caller `editing_surface` exists
            # for: there is no placement to compare a path against here, only the
            # surface the format admits to owning. A format declining the write
            # tier is `None` and validates against dbt's surface as before.
            project_format=editable,
            compiled_models=compiled_models,
            orchestration=_orchestration_surface(engine, repo_root),
            orchestration_record=orchestration_record,
        )
    except DexError as exc:
        # A format with a placement gap fell back to dbt's project and dbt's
        # surface, so a refusal here names dbt's paths for an edit the format
        # placed in its own keyspace, which reads as dex refusing the format's
        # own file. The gap is what explains it, and it is the reason there was a
        # fallback at all.
        if gap is None:
            raise
        raise type(exc)(f"{exc}. {gap}") from exc
    finally:
        if compilation is not None:
            compilation.settle()
    result = PlanResult(
        plan_id=stored.plan_id,
        intent=stored.intent,
        paths=[e.path for e in stored.edits],
        plan_path=engine.require_full_store("locating a plan").plan_locator(
            stored.plan_id
        ),
        diffs=diffs,
        warnings=[*warnings, gap] if gap else warnings,
    )
    result.warnings.extend(uncompiled_notes)
    if compilation is not None:
        result.warnings.extend(compilation.warnings)
        compilation.settle(result)
    return result


NO_PARSE_REASON = (
    "dbt parse not run: the plan was stored with no_parse, so the post-change "
    "project is the caller's to parse"
)


def _refuse_uncompiled(edits: list[PlanEdit]) -> list[str]:
    """What a no-parse plan cannot check without compiling (#1517).

    Control flow cannot be reduced to SQL by deleting its delimiters, so a model
    carrying it is refused with the error a missing compile always raises. A
    model that only lists columns through a macro reduces to SQL as it does
    where dbt is absent: it is checked statically and named in a warning,
    since its column list was never expanded.
    """

    from .validate import EditValidationError, has_control_flow, lists_columns

    models = [
        e for e in edits if e.kind is EditKind.MODEL_SQL and e.new_content is not None
    ]
    blocked = [e.path for e in models if has_control_flow(e.new_content or "")]
    if blocked:
        raise EditValidationError(
            f"{', '.join(blocked)}: Jinja control flow requires dbt compilation, "
            "which a no_parse plan does not run; plan this model where dbt may "
            "run (without --no-parse)"
        )
    return [
        f"{e.path}: its column-listing macro was not expanded, since a no_parse "
        "plan does not compile, so its columns were checked from the SQL alone"
        for e in models
        if lists_columns(e.new_content or "")
    ]


def _semantic_plan(
    engine: DexEngine,
    intent: str,
    edits: list[PlanEdit],
    *,
    mode: str,
    definitions: list[semantic_mod.DefinitionEdit] | None = None,
    no_parse: bool = False,
    declarations: list[Any] | None = None,
) -> PlanResult:
    """Validate, parse-gate, and construct a semantic plan across authoring modes."""

    from ..dbt_project import load as load_project

    project = engine.project_dir()
    view = load_project(project)

    if definitions and edits:
        raise ValueError(
            f"semantic {mode} takes one payload: whole files (--edits-file) or "
            "definitions (--definitions-file), not both"
        )
    # What the caller named, when they named definitions rather than files. The
    # classification is narrowed to it: a spliced file carries every definition
    # it already held, and those were not part of this change.
    scope: set[semantic_mod.DefinitionKey] | None = None
    # The removals in this payload, carried past the lowering rather than read
    # back out of it: a removal's effect is the absence of something, which the
    # content it produces cannot state.
    removed: list[semantic_mod.DefinitionEdit] = []
    placement_notes: list[str] = []
    if definitions:
        # Lowered to the whole-file unit before anything else looks at them, so
        # the validation, classification, parse gate, and plan store below stay
        # on one code path regardless of how the caller expressed the change.
        # A removal can leave a model's own YAML with no semantics in it, which is
        # then a properties file like any other.
        edits = [
            PlanEdit(
                path=path,
                kind=EditKind.SEMANTIC_YML
                if _semantic().declares_semantics(content)
                else EditKind.SCHEMA_YML,
                new_content=content,
            )
            for path, content in _semantic().splice_definitions(
                definitions, view, notes=placement_notes
            )
        ]
        scope = {(d.kind, d.name) for d in definitions}
        removed = [d for d in definitions if d.op is EditOp.DELETE]

    if not edits:
        raise ValueError(
            f"semantic {mode} needs content: pass --edits-file <path|-> with whole "
            "semantic YAML files, or --definitions-file <path|-> with the "
            "individual definitions to write"
        )
    non_semantic = [e.path for e in edits if e.kind is not EditKind.SEMANTIC_YML]
    if non_semantic and not definitions:
        raise ValueError(
            f"semantic {mode} takes only semantic_yml edits; got other kinds for: "
            + ", ".join(non_semantic)
        )
    deletions = [e.path for e in edits if e.op is EditOp.DELETE]
    if deletions:
        raise ValueError(
            f"semantic {mode} authors content and does not delete; remove the "
            "semantic YAML with `transform plan` instead, for: " + ", ".join(deletions)
        )

    parsed_by_path = [(e.path, yaml.safe_load(e.new_content)) for e in edits]
    parsed_edits = [parsed for _path, parsed in parsed_by_path]
    classification = _semantic().check_mode(
        mode,
        parsed_by_path,
        view,
        scope=scope,
        removed=[(d.kind, d.name) for d in removed],
    )
    # The two reference directions: what this payload's own definitions read,
    # then what the surviving project reads out of what it removes.
    _semantic().check_references(parsed_edits, view)
    _semantic().check_removals(
        removed, [(e.path, e.new_content or "") for e in edits], view
    )
    spine_warning = _semantic().time_spine_warning(view, parsed_edits)
    period_agg_warnings = _semantic().cumulative_period_agg_warnings(parsed_edits)

    # Declarations render after the semantic-only checks above, because what they
    # produce is a model's properties (`schema_yml`), not a semantic definition,
    # and before the parse below, so dbt reads the layer and the models together.
    (
        edits,
        declaration_notes,
        drafts,
        pii_metadata,
        generated_tests,
        monitors_report,
        pii_tags_report,
    ) = _declare(engine, edits, declarations)
    # A derivation is parsed by dbt whatever `--no-parse` says: the flag is the
    # caller's call about their own YAML, not about YAML dex wrote for them.
    derived = _derive_semantic(
        engine,
        view,
        edits,
        settled=_semantic().models_named(definitions or [], view),
    )
    edits = derived.edits

    # The authoritative gate: a plan that dbt cannot parse is never stored.
    # Skipped when the time-spine warning fires (dbt would refuse to parse for
    # that already-surfaced reason, and authoring the spine comes next), or
    # when the caller opts out.
    parse_warning: str | None = None
    parse_deprecations: list[str] = []
    if derived.parse is not None:
        # The derivation's own parse covered exactly these edits, and passed.
        parse_deprecations = [f"dbt: {m}" for m in derived.parse["messages"]]
    elif no_parse:
        pass
    elif spine_warning:
        parse_warning = "dbt parse skipped until the project has a time spine"
    else:
        from .build import assert_plan_packages_installed, shadow_parse

        assert_plan_packages_installed(project, edits)
        parse_result = shadow_parse(project, edits, target=engine.config.dbt_target)
        if not parse_result["available"]:
            parse_warning = parse_result["reason"]
        elif not parse_result["success"]:
            raise DbtParseError(
                _failure_message("dbt parse failed", parse_result["messages"]),
                warnings=parse_result["messages"][1:],
            )
        elif parse_result["messages"]:
            # The parse passed, but dbt logged deprecation notices against this
            # exact YAML: surface them now, at plan time, rather than let the
            # author discover them for the first time at `transform build`
            # (where they also poison the failure-error channel).
            parse_deprecations = [f"dbt: {m}" for m in parse_result["messages"]]

    result = _make_plan(engine, intent, edits)
    result.defined = classification["defined"]
    result.updated = classification["updated"]
    result.unchanged = classification["unchanged"]
    result.removed = classification["removed"]
    # `plans.plan` emits one diff per edit whether or not the content moved, so
    # a no-op is an all-empty diff set rather than an absent one.
    if result.unchanged and all(
        d["additions"] == 0 and d["deletions"] == 0 for d in result.diffs
    ):
        result.warnings.append(
            "every definition in this payload is identical to the project's "
            "current content, so this plan changes nothing"
        )
    result.warnings.extend(placement_notes)
    if spine_warning:
        result.warnings.append(spine_warning)
    result.warnings.extend(period_agg_warnings)
    if parse_warning:
        result.warnings.append(parse_warning)
    result.warnings.extend(parse_deprecations)
    result.warnings.extend(declaration_notes)
    result.warnings.extend(derived.warnings)
    result.decisions = _plan_decisions(engine, edits, declarations)
    result.declarations = drafts or None
    result.pii_metadata = pii_metadata
    result.generated_tests = generated_tests
    result.monitors = monitors_report
    result.pii_tags = pii_tags_report
    _price_generated_tests(engine, result, edits)
    result.semantic_proposal = derived.proposal
    _store_companion(engine, intent, derived, result)
    _contradiction_warnings(result)
    return result


def _derive_semantic(
    engine: DexEngine,
    view: Any,
    edits: list[PlanEdit],
    *,
    parse: bool = True,
    settled: set[str] | None = None,
) -> Any:
    """The semantic definition each declared mart in ``edits`` implies (#499, #927).

    Free on every connector: it reads the post-change project and the stored
    cache, and a derivation validates without a connection (MetricFlow's runs
    dbt's parse on a throwaway copy). Which layer answers is the configured
    vendor's :class:`~..semantic_source.SemanticDerivationSource`; see
    :mod:`.semantic_hook`.

    ``settled`` names the models whose semantics the payload itself writes or
    removes, in their own entries. That is the author's word on them, and deriving
    one would put back what they took out, or a second beside what they wrote.
    """

    from ..adapters import get_dialect
    from ..storage import CacheUnreadableError
    from . import declarations as declarations_mod
    from . import semantic_hook

    models = declarations_mod.touched_models(edits) - (settled or set())
    if not models:
        return semantic_hook.Outcome(edits=edits)
    try:
        cache = readable_cache(engine.store)
    except CacheUnreadableError:
        cache = None
    try:
        outcome = semantic_hook.derive(
            engine,
            view,
            edits,
            models,
            cache=cache,
            dialect=get_dialect(engine.connector or engine.config.connector),
            parse=parse,
        )
        outcome.warnings.extend(
            semantic_hook.versioned_marts(
                view, edits, models, engine.config.transform.marts_paths
            )
        )
        return outcome
    except Exception as exc:
        # Total for the same reason drafting is: nothing was added to the plan
        # yet, so a defect here costs the proposal and nothing else.
        return semantic_hook.Outcome(
            edits=edits,
            warnings=[
                "no semantic model was derived: the derivation failed "
                f"({type(exc).__name__}: {exc})"
            ],
        )


def _store_companion(
    engine: DexEngine, intent: str, derived: Any, result: PlanResult
) -> None:
    """Store a native layer's included derivations as a plan of their own.

    A plan has one edit target, and a native layer's documents sit on its own
    write surface rather than in the dbt project, so they cannot ride in the
    plan that declared the mart. They are stored beside it through the layer's
    own authoring route, which validates them again, the way `maintain
    reconcile` stores its semantic plan. After the dbt plan, so a refused dbt
    plan never leaves an orphan beside it. A refusal here costs the companion
    alone: each included definition becomes ``failed`` with the reason.
    """

    if not derived.companion or result.semantic_proposal is None:
        return
    from .native_semantic import semantic_native

    proposal = result.semantic_proposal
    included = [
        name
        for name, model in (proposal.get("models") or {}).items()
        if model.get("status") == "included"
    ]
    try:
        companion = semantic_native(
            engine,
            derived.vendor,
            f"{intent} (derived {derived.vendor} models)",
            derived.companion,
            # `plan`, not `define`: a layer that keeps several definitions in
            # one document (Ossie) adds a derived one to a model it already
            # defines. Each derivation has already refused to overwrite or
            # rename an authored definition, which is what `define` guards.
            mode="plan",
        )
    except (DexError, ValueError) as exc:
        for name in included:
            proposal["models"][name]["status"] = "failed"
            proposal["models"][name]["reason"] = str(exc)
        proposal["mode"] = "proposed"
        result.warnings.append(
            f"the derived {derived.vendor} models were refused by the layer's own "
            f"validation, so no {derived.vendor} plan was stored: {exc}"
        )
        return
    proposal["plan_id"] = companion.plan_id
    result.diffs = [*result.diffs, *companion.diffs]
    result.warnings.append(
        f"the derived {derived.vendor} models ({', '.join(included)}) are stored as "
        f"plan {companion.plan_id} on the {derived.vendor} layer, beside this plan; "
        f"apply both: `transform apply {result.plan_id}` and `transform apply "
        f"{companion.plan_id}`"
    )


def _has_seed(edits: list[PlanEdit]) -> bool:
    """Whether the exploration cache is worth reading for this payload.

    The cache is a stored document and only the seed gate has any use for it, so
    a plan with no seed in it never pays to load one.
    """

    return any(e.kind is EditKind.SEED_CSV and e.op is EditOp.UPSERT for e in edits)


def _definitions_from_payload(
    definitions_file: str | None,
) -> list[semantic_mod.DefinitionEdit]:
    """Read the per-definition payload (a file path, or ``-`` for stdin).

    Shape: ``{"definitions": [{"kind": ..., "path": ..., "content": ...}, ...]}``.
    ``kind`` is ``semantic_model`` or ``metric``; ``content`` is that one
    definition's YAML body; ``path`` may be omitted for a definition the project
    already declares, which is then rewritten where it already lives. ``model``
    names the dbt model a definition in dbt's latest YAML spec goes under.

    An entry's ``op`` is ``upsert`` (the default, carrying ``content``) or
    ``delete``, which carries ``name`` instead and removes that one definition
    from the file that declares it. An omitted definition is never removed: only
    a declared delete removes anything.
    """

    if definitions_file is None:
        return []
    raw = (
        sys.stdin.read()
        if definitions_file == "-"
        else read_payload_file(definitions_file)
    )
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"definitions payload is not valid JSON: {exc}") from exc
    entries = payload.get("definitions") if isinstance(payload, dict) else None
    if not isinstance(entries, list):
        raise ValueError('definitions payload must be {"definitions": [...]}')
    return _semantic().parse_definition_payload(entries)
