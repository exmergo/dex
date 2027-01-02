"""Does a stored plan keep a model's results? (#856)

A refactor can build green and keep its row count while it changes a measure.
:mod:`.multiset_compare` answers that for two compiled SELECTs. This module makes
the two SELECTs from one plan: the model as the project defines it now, and the
model as the plan would define it.

Each side compiles in its own throwaway copy of the project, so an intermediate
the same plan extracts is seen by the proposed side and does not exist on the
baseline side. Every model the plan touches, and the compared model itself, is
made ephemeral in both copies. dbt then inlines them, so the only relations either
statement reads are ones the plan does not change, and both sides read the same
ones. Nothing is built.

A verdict is about the inputs compared at the time compared. The baseline is
re-executed over today's dev relations, which says nothing about what an earlier
warehouse state held or what a future input would do.
"""

from __future__ import annotations

import contextlib
import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple

import sqlglot
import sqlglot.expressions as exp

from .. import command_args
from ..adapters import get_dialect
from ..cache import DexCache, match_identifier
from ..dbt_project import EditOp, content_hash, model_file
from ..dbt_project import load as load_project
from ..errors import DexError
from ..guards.sql_guard import referenced_relations
from ..storage import readable_cache
from .build import DbtRunError, ShadowRun, assert_dev_target
from .evidence import BUILT_STATUS
from .expected_change import (
    Expectation,
    ExpectationError,
    lookup_relations,
    resolve_refs,
)
from .global_edits import COMPARE_GLOBAL_KINDS
from .multiset_compare import (
    ReasonCode,
    RefactorCompareResult,
    _NotCheckedError,
    _raw_estimate,
    compare_refactors,
)
from .mutation import EPHEMERAL_HEADER
from .plans import EditKind, PlanEdit, TransformPlan
from .results import RefactorComparisonResult

if TYPE_CHECKING:
    from ..engine import DexEngine

COMMAND = "transform compare"

#: Edits that change a relation both sides read, which no inlining can undo: the
#: dev relation still holds what the last build wrote.
_UNSYNCHRONIZING_KINDS = frozenset({EditKind.SEED_CSV, EditKind.SNAPSHOT_SQL})

_NONDETERMINISTIC_NODES: tuple[type[exp.Expression], ...] = (
    exp.Rand,
    exp.Randn,
    exp.Uuid,
    exp.CurrentTimestamp,
    exp.CurrentDate,
    exp.CurrentTime,
    exp.CurrentDatetime,
    exp.TableSample,
)

_NONDETERMINISTIC_NAMES = frozenset(
    {
        "random",
        "rand",
        "randn",
        "uniform",
        "uuid",
        "uuid_string",
        "generate_uuid",
        "gen_random_uuid",
        "generateuuidv4",
        "newid",
        "now",
        "today",
        "getdate",
        "sysdate",
        "systimestamp",
        "localtimestamp",
        "localtime",
        "transaction_timestamp",
        "statement_timestamp",
        "clock_timestamp",
        "timeofday",
        "current_timestamp",
        "current_date",
        "current_time",
    }
)


class _NotComparableError(DexError):
    """This plan cannot be compared, for a reason the result reports."""

    def __init__(self, code: ReasonCode, detail: str) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail


@dataclass
class _Side:
    sql: str
    digest: str
    grain: list[str] = field(default_factory=list)
    #: Each upstream model read from the warehouse, by a digest of its compiled SQL.
    #: Filled only when the plan can change how an untouched parent compiles.
    parents: dict[str, str] = field(default_factory=dict)
    #: The project path of every project seed and snapshot upstream of the model.
    seeds: frozenset[str] = frozenset()


def compare(
    engine: DexEngine,
    plan_id: str | None = None,
    *,
    model: str | None = None,
    column_mapping: Mapping[str, str] | None = None,
    key_columns: Sequence[str] | None = None,
    target: str | None = None,
    accepted_type_changes: Sequence[str] | None = None,
    expectation: Any = None,
) -> RefactorComparisonResult:
    """Compare one model before and after a stored, unapplied plan.

    ``expectation`` states the change the plan is meant to make (#1157), as a
    JSON object or its text; see :mod:`.expected_change`. A malformed one is
    refused before anything compiles.

    DuckDB allows one writer or many readers, and dbt opens the file to write. So
    a handle dex holds is released before dbt compiles and again afterwards,
    leaving the engine able to run dbt or compare again.
    """

    from .commands import _naming_resolution, _resolution_warnings, _resolve_plan_id

    # Resolved here rather than inside `_compare`, so every verdict it returns,
    # a pending price included, says which plan "no id" picked, and so does a
    # refusal raised after the pick (#1103). An explicitly empty id is refused
    # before anything else.
    _, plan_id, resolved = _resolve_plan_id(engine, plan_id, "comparing a plan")
    stated = None
    if expectation is not None:
        from .expected_change import parse_expectation

        stated = parse_expectation(expectation)
    local = (engine.connector or engine.config.connector) == "duckdb"
    if local:
        engine.close()
    with _naming_resolution(resolved):
        try:
            result = _compare(
                engine,
                plan_id,
                model=model,
                column_mapping=column_mapping,
                key_columns=key_columns,
                target=target,
                accepted_type_changes=accepted_type_changes,
                expectation=stated,
            )
        finally:
            if local:
                engine.close()
    if resolved is not None:
        result.resolved_plan = resolved
        result.warnings = [*_resolution_warnings(resolved), *result.warnings]
    if result.model and result.reason_code not in _UNRECORDED:
        # Which build the baseline's inputs came from, so a recorded verdict is
        # tied to the state it compared (#1114): a repaired prerequisite's
        # cold build, or the failed build it would otherwise have read.
        with contextlib.suppress(Exception):
            result.inputs_built_by = inputs_built_by(engine.project_dir(), result.model)
    _record_verdict(engine, result)
    return result


#: Verdicts that say nothing about the plan, so recording them would overwrite a
#: verdict that does: a comparison still waiting on its price, one refused
#: because the plan is already applied, and one that never compiled because
#: another connection held the dev file (#1378).
_UNRECORDED = frozenset(
    {
        "awaiting_confirmation",
        "plan_applied",
        "invalid_expectation",
        "dev_target_locked",
    }
)


def _record_verdict(engine: DexEngine, result: RefactorComparisonResult) -> None:
    """Keep the verdict on the stored plan (#1049).

    So that ``transform apply`` and a ``--for-plan`` build can say, per model
    the plan rewrote, whether it was compared and what came back, instead of
    leaving that to whatever the agent remembers. Best-effort: the verdict is in
    the payload either way, and a store that cannot be rewritten loses only the
    later report, which then says ``not_compared``.
    """

    if not result.plan_id or not result.model or result.reason_code in _UNRECORDED:
        return
    try:
        store = engine.require_full_store("recording a comparison")
        stored = store.load_plan(result.plan_id)
        if stored.applied_at:
            return
        stored.comparisons = {
            **(stored.comparisons or {}),
            result.model: {
                "status": result.status,
                "reason_code": result.reason_code,
                "compared_at": result.compared_at,
                "input_scope": list(result.input_scope),
                "baseline_compiled": result.baseline_compiled,
                "proposed_compiled": result.proposed_compiled,
                "inputs_built_by": result.inputs_built_by,
                **(
                    {"expectation": result.expectation_digest}
                    if result.expectation_digest
                    else {}
                ),
            },
        }
        store.save_plan(stored)
    except Exception:  # bookkeeping must not fail the comparison
        return


def _compare(
    engine: DexEngine,
    plan_id: str | None,
    *,
    model: str | None,
    column_mapping: Mapping[str, str] | None,
    key_columns: Sequence[str] | None,
    target: str | None,
    accepted_type_changes: Sequence[str] | None,
    expectation: Expectation | None = None,
) -> RefactorComparisonResult:
    """The comparison itself.

    The order follows the rest of the transform group: the free refusals first,
    then the dev-target check, then both compiles, and only then a connection.
    On DuckDB dbt has to hold the file while it compiles, so dex's own read-only
    handle waits until dbt is done. Nothing runs before the handshake.
    """

    from . import dev_target
    from .commands import _resolve_plan_id

    store, plan_id, _ = _resolve_plan_id(engine, plan_id, "comparing a plan")
    stored = store.load_plan(plan_id)
    if stored.edit_target != "project":
        raise ValueError(
            "this plan edits a semantic layer's documents rather than a "
            "transformation project, so it has no compiled model to compare"
        )
    repo_root = Path(engine.require_repo_root("comparing a plan"))
    project = repo_root / stored.project_dir
    config = engine.config
    target = target or config.dbt_target or "dev"
    assert_dev_target(
        target, config.dbt_target, prod=getattr(config, "dbt_prod_target", None)
    )
    connector = engine.connector or config.connector
    if not connector:
        raise ValueError(
            "transform compare needs a connector: set `connector:` in "
            ".dex/config.yml or pass --connector"
        )
    warnings: list[str] = []
    # Ahead of choosing a model: once applied, the models this plan created exist
    # on disk and would read as rewritten, which asks for a --model that cannot help.
    if stored.applied_at:
        return _not_checked_result(
            {"plan_id": plan_id, "model": model or "", "target": target},
            "plan_applied",
            "this plan is already applied, so the tree no longer holds the "
            "baseline; plan the change again from the prior commit to compare it",
            warnings,
        )
    chosen = _chosen_model(stored, project, model)
    identity: dict[str, Any] = {"plan_id": plan_id, "model": chosen, "target": target}

    def not_checked(code: ReasonCode, detail: str | None) -> RefactorComparisonResult:
        return _not_checked_result(identity, code, detail, warnings)

    stale = _stale_paths(stored, project)
    if stale:
        return not_checked(
            "plan_stale",
            "changed since planning: " + ", ".join(stale),
        )
    blocked = _blocked_parents(
        project, chosen, {Path(edit.path).stem for edit in _touched(stored)}
    )
    if blocked:
        one = len(blocked) == 1
        return not_checked(
            "inputs_unsynchronized",
            "the last build did not rebuild "
            + ", ".join(f"{b.model} ({b.status})" for b in blocked)
            + (
                ", so its dev relation predates its current SQL and would stand in "
                if one
                else ", so their dev relations predate their current SQL and would "
                "stand in "
            )
            + "for both sides as an obsolete input. "
            + repair_first(blocked)
            + " Leave this plan unapplied until then: applying it discards the "
            "baseline, and a repair added to this plan would leave the comparison "
            "nothing built to read.",
        )
    through_ancestors = any(edit.kind in COMPARE_GLOBAL_KINDS for edit in stored.edits)

    effective = config.model_copy(update={"connector": connector})
    warnings.extend(
        dev_target.check(
            project,
            target,
            effective,
            repo_root,
            store=store,
            connection=engine.connection,
            config_root=engine.config_root,
            # A comparison compiles and reads; it materializes nothing.
            writes=False,
        )
    )

    # A retirement compares against the branch its contract keeps (#858), so
    # `equivalent` means the proposal equals that branch. The parents' guard below
    # still reads the project's current values: those are what its dev relations
    # were built with.
    retirement = stored.retirement or None
    baseline_vars = (
        {str(retirement["variable"]): retirement.get("retained_value")}
        if retirement
        else None
    )
    # A live toggle compares at its on value, on both sides (#1113), so
    # `equivalent` means "with the feature on, the proposal returns today's
    # results"; the off branch is the toggle check's to judge, not this one's.
    toggle = stored.toggle or None
    proposed_vars = None
    if toggle and not baseline_vars:
        baseline_vars = {str(toggle["variable"]): toggle.get("on_value")}
        proposed_vars = dict(baseline_vars)
        identity["proposed_vars"] = proposed_vars
    if baseline_vars:
        identity["baseline_vars"] = baseline_vars
    try:
        baseline = _compile_baseline(
            engine,
            stored,
            project,
            chosen,
            target,
            connector,
            through_ancestors,
            vars_=baseline_vars,
        )
        if baseline_vars and through_ancestors:
            baseline = replace(
                baseline,
                parents=_compile_baseline(
                    engine, stored, project, chosen, target, connector, True
                ).parents,
            )
    except _NotComparableError as exc:
        return not_checked(exc.code, exc.detail)
    try:
        proposed = _compile_proposed(
            engine,
            stored,
            project,
            chosen,
            target,
            connector,
            through_ancestors,
            vars_=proposed_vars,
        )
        toggled_parents: list[str] = []
        on_only: list[str] = []
        if proposed_vars:
            # Both statements read the untouched parents' dev relations, which
            # were built at the project's current values. A parent that compiles
            # differently at the on value holds rows the on branch would not
            # write, so no verdict at the on value can rest on it.
            at_on = (
                proposed.parents
                if through_ancestors
                else _compile_proposed(
                    engine,
                    stored,
                    project,
                    chosen,
                    target,
                    connector,
                    True,
                    vars_=proposed_vars,
                ).parents
            )
            # What the dev relations hold is the tree before this plan at the
            # project's current values: a plan that moves the flag's default
            # has not been built yet, so its own default is not what dev holds.
            built = (
                baseline.parents
                if through_ancestors
                else _compile_baseline(
                    engine, stored, project, chosen, target, connector, True
                ).parents
            )
            # The proposal at the current values tells a parent the flag reaches
            # from one the plan's own edits add: a parent read only at the on
            # value was never built from this graph, so whatever relation an
            # earlier build left under its name proves nothing.
            current = _compile_proposed(
                engine, stored, project, chosen, target, connector, True
            ).parents
            on_only = sorted(set(at_on) - set(current))
            toggled_parents = sorted(
                {
                    *on_only,
                    *(
                        name
                        for name in at_on.keys() & built.keys()
                        if at_on[name] != built[name]
                    ),
                }
            )
            if through_ancestors:
                # The parents' guard reads the project's current values, as the
                # baseline's does above: those are what the dev relations hold.
                proposed = replace(proposed, parents=current)
    except _NotComparableError as exc:
        return not_checked(exc.code, exc.detail)
    # Per model (#1429): a seed or snapshot the plan changes blocks only a
    # proposal that reads it, since dev still holds its old rows. The baseline
    # reading those old rows is what it should read.
    unsynchronized = sorted(
        edit.path
        for edit in stored.edits
        if edit.kind in _UNSYNCHRONIZING_KINDS
        and Path(edit.path).as_posix() in proposed.seeds
    )
    if unsynchronized:
        return not_checked(
            "inputs_unsynchronized",
            f"this plan changes {', '.join(unsynchronized)}, which {chosen} reads, "
            "and the dev relation still holds what the last build wrote. Plan "
            "the seed or snapshot change on its own, apply and build it, then "
            "plan the model edits again and compare them",
        )
    moved = sorted(
        name
        for name in baseline.parents.keys() & proposed.parents.keys()
        if baseline.parents[name] != proposed.parents[name]
    )
    if moved:
        return not_checked(
            "inputs_unsynchronized",
            "this plan changes how these untouched parents compile, and their dev "
            "relations hold what the last build wrote: " + ", ".join(moved),
        )
    # After the guard above, so a parent this plan's own edits move is named
    # as that, not as the flag.
    if toggled_parents and proposed_vars:
        variable, value = next(iter(proposed_vars.items()))
        absent = [name for name in toggled_parents if name in on_only]
        differ = [name for name in toggled_parents if name not in on_only]
        parts = []
        if differ:
            parts.append(
                f"these untouched parents compile differently with {variable}="
                f"{value!r} than at the value their dev relations were built with, "
                "so a comparison at the on value would read rows the on branch "
                "does not write: " + ", ".join(differ)
            )
        if absent:
            parts.append(
                f"these parents are read only with {variable}={value!r}, so the "
                "current values never built them and no dev relation can stand "
                "for them: " + ", ".join(absent)
            )
        return not_checked(
            "inputs_unsynchronized",
            "; ".join(parts) + ". Build them at the on value first, or compare "
            "after flipping the default",
        )

    dialect = get_dialect(connector)
    for side, sql in (("baseline", baseline.sql), ("proposed", proposed.sql)):
        found = nondeterministic_expression(sql, dialect)
        if found is not None:
            return not_checked(
                "nondeterministic_expression",
                f"the {side} calls {found}, so two runs can differ with no "
                "change at all",
            )

    keys = list(key_columns) if key_columns else None
    key_source = "request" if keys else None
    if keys is None and baseline.grain:
        keys, key_source = list(baseline.grain), "declaration"

    identity.update(
        baseline_compiled=baseline.digest,
        proposed_compiled=proposed.digest,
        key_columns=keys,
        key_source=key_source,
    )

    adapter = engine._adapter(COMMAND, reads_dev_target=True)
    names = list(
        dict.fromkeys(
            referenced_relations(baseline.sql, dialect=dialect)
            + referenced_relations(proposed.sql, dialect=dialect)
        )
    )
    identity["input_scope"] = sorted(names)
    if expectation is not None:
        identity["expectation"] = expectation
        try:
            expectation = resolve_refs(expectation, names, dialect)
        except ExpectationError as exc:
            return not_checked("invalid_expectation", str(exc))
        # `identity` keeps the expectation as stated, so its digest and the
        # echoed statement do not depend on which relation a ref() named here.
        # A lookup reads a relation the model may not: it is checked and
        # profiled like the inputs, but it is not part of the compared scope.
        names = list(dict.fromkeys([*names, *lookup_relations(expectation, dialect)]))

    from ..explore import commands as explore

    cache = readable_cache(store)
    missing = _missing_relations(adapter, names)
    if missing:
        select = _model_names_for_relations(project, missing)
        build = (
            f"`transform build --target dev --select {' '.join(select)}`"
            if select
            else "`transform build --target dev`"
        )
        return not_checked(
            "inputs_unsynchronized",
            "this connection cannot see: "
            + ", ".join(missing)
            + f"; build them with {build}, or add a source "
            "namespace to the allowlist",
        )
    gap = explore._object_gap(adapter, cache, names)

    prepriced = False
    profiled: list[str] = []
    if gap.to_profile:
        try:
            estimate = _profile_handshake(
                adapter,
                gap.to_profile,
                baseline.sql,
                proposed.sql,
                keys,
                config,
                expected=expectation is not None,
            )
        except _NotCheckedError as exc:
            return not_checked(exc.reason_code, exc.detail)
        if estimate is not None:
            result = _not_checked_result(
                identity,
                "awaiting_confirmation",
                None,
                warnings,
                pending=estimate,
            )
            return command_args.stamp_spend(result, adapter)
        prepriced = True
        _profiled, cache, _locator, _note = explore._profile_into_cache(
            store,
            adapter,
            config,
            explore._project_definitions(engine, False),
            gap.to_profile,
            cache,
            datetime.now(UTC),
        )
        profiled = list(gap.to_profile)
        warnings.extend(explore._auto_profile_warning(profiled, adapter))

    verdict = compare_refactors(
        baseline.sql,
        proposed.sql,
        adapter=adapter,
        cache=cache if cache is not None else DexCache(),
        limits=config.query,
        command=COMMAND,
        baseline_id=baseline.digest,
        proposed_id=proposed.digest,
        input_scope=", ".join(sorted(names)),
        column_mapping=column_mapping,
        key_columns=keys,
        prepriced=prepriced,
        accepted_type_changes=accepted_type_changes,
        expectation=expectation,
    )
    unbuilt = None
    if verdict.status != "not_checked":
        with contextlib.suppress(Exception):
            unbuilt = baseline_never_built(
                project,
                chosen,
                {Path(edit.path).stem for edit in _touched(stored)},
                adapter,
                verdict.multiset.left_rows if verdict.multiset else None,
            )
    if unbuilt is not None:
        warnings.append(_unbuilt_warning(chosen, unbuilt))
    result = _result(identity, verdict, warnings, profiled)
    result.baseline_never_built = unbuilt
    return command_args.stamp_spend(result, adapter)


def _model_names_for_relations(project: Path, relations: Sequence[str]) -> list[str]:
    """Model labels the last compile placed on these relations, when known (#1058).

    Missing relations are named as the SQL wrote them; ``--select`` needs model
    names. A relation the last manifest does not own is left out of the select
    list — the allowlist clause still covers it.
    """

    import json

    from ..dbt_project import manifest_node_label, strip_relation_quoting
    from .artifact_runtime import artifact_paths, readable_artifact_dir

    try:
        paths = artifact_paths(readable_artifact_dir(project))
        if not paths.manifest.is_file():
            return []
        nodes = json.loads(paths.manifest.read_text(encoding="utf-8")).get("nodes", {})
    except (OSError, ValueError, DexError):
        return []

    by_relation: dict[str, str] = {}
    by_bare: dict[str, str] = {}
    for uid, node in nodes.items():
        if not uid.startswith("model.") or not isinstance(node, dict):
            continue
        label = manifest_node_label(uid, node)
        relation = node.get("relation_name")
        if isinstance(relation, str) and relation:
            physical = strip_relation_quoting(relation)
            by_relation[physical] = label
            by_bare.setdefault(physical.rsplit(".", 1)[-1].lower(), label)
        name = node.get("name")
        if isinstance(name, str) and name:
            by_bare.setdefault(name.lower(), label)

    found: list[str] = []
    for relation in relations:
        physical = strip_relation_quoting(str(relation))
        label = by_relation.get(physical)
        if label is None:
            label = by_bare.get(physical.rsplit(".", 1)[-1].lower())
        if label is None:
            label = by_bare.get(physical.lower())
        if label and label not in found:
            found.append(label)
    return found


def _missing_relations(adapter: Any, names: Sequence[str]) -> list[str]:
    """Names the statements read that the connection's own listing does not hold.

    A listing that cannot be read settles nothing: the statements then fail on
    their own, as ``not_executable``.
    """

    try:
        live = [meta.identifier for meta in adapter.list_objects()]
    except Exception:
        return []
    return [name for name in names if not match_identifier(name, live)]


def nondeterministic_expression(sql: str, dialect: str) -> str | None:
    """The first expression that can differ between two runs, or ``None``.

    Reads the compiled statement. A parse failure says nothing here: the firewall
    owns that refusal.
    """

    try:
        tree = sqlglot.parse_one(sql, read=dialect)
    except Exception:
        return None
    for node in tree.walk():
        if isinstance(node, _NONDETERMINISTIC_NODES):
            return type(node).__name__.lower()
        if isinstance(node, exp.Anonymous):
            name = str(node.name).lower()
            if name in _NONDETERMINISTIC_NAMES:
                return name
    return None


def edited_existing_models(
    stored_edits: Sequence[PlanEdit], project: Path
) -> list[str]:
    """The models a plan rewrites that already exist: what a comparison can cover."""

    names = []
    for edit in stored_edits:
        if edit.kind is not EditKind.MODEL_SQL or edit.op is not EditOp.UPSERT:
            continue
        if not (project / edit.path).is_file():
            continue
        names.append(Path(edit.path).stem)
    return names


def _chosen_model(stored: TransformPlan, project: Path, model: str | None) -> str:
    if model:
        return model
    candidates = edited_existing_models(stored.edits, project)
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        raise ValueError(
            "this plan rewrites no existing model, so there is no baseline to "
            "compare; name the model the refactor should preserve with --model"
        )
    raise ValueError(
        "this plan rewrites several models: "
        + ", ".join(sorted(candidates))
        + "; name the one whose results should not change with --model"
    )


def _stale_paths(stored: TransformPlan, project: Path) -> list[str]:
    stale = []
    for edit in _dbt_edits(stored):
        path = project / edit.path
        found = (
            content_hash(path.read_text(encoding="utf-8")) if path.is_file() else None
        )
        if found != edit.old_content_hash:
            stale.append(edit.path)
    return stale


def _dbt_edits(stored: TransformPlan) -> list[PlanEdit]:
    """The plan's edits to the dbt project: an orchestration file (#1721)
    is not in it, is not compiled, and does not change a model's results."""

    return [
        edit for edit in stored.edits if edit.kind is not EditKind.ORCHESTRATION_YML
    ]


def _touched(stored: TransformPlan) -> list[PlanEdit]:
    return [edit for edit in stored.edits if edit.kind is EditKind.MODEL_SQL]


def _shadow(engine: DexEngine, project: Path, target: str, connector: str) -> ShadowRun:
    from ..connect import paradigm_for

    config = engine.config
    effective = config.model_copy(update={"connector": connector})
    return ShadowRun(
        project,
        target=target,
        connector=connector,
        paradigm=paradigm_for(connector, effective),
        ceiling=engine.budget if engine.budget is not None else config.budget.ceiling,
    )


def _compile_baseline(
    engine: DexEngine,
    stored: TransformPlan,
    project: Path,
    model: str,
    target: str,
    connector: str,
    through_ancestors: bool = False,
    *,
    vars_: Mapping[str, Any] | None = None,
) -> _Side:
    view = load_project(project)
    try:
        chosen_path = model_file(view, model)
    except DexError as exc:
        raise _NotComparableError(
            "baseline_not_compilable", f"the project defines no model '{model}'"
        ) from exc
    paths = {chosen_path: view.files[chosen_path].content}
    for edit in _touched(stored):
        existing = view.files.get(edit.path)
        if existing is not None:
            paths[edit.path] = existing.content
    with _shadow(engine, project, target, connector) as shadow:
        return _compile_side(
            shadow,
            paths,
            model,
            "baseline_not_compilable",
            through_ancestors,
            vars_=vars_,
        )


def _compile_proposed(
    engine: DexEngine,
    stored: TransformPlan,
    project: Path,
    model: str,
    target: str,
    connector: str,
    through_ancestors: bool = False,
    *,
    vars_: Mapping[str, Any] | None = None,
) -> _Side:
    view = load_project(project)
    paths: dict[str, str] = {}
    with _shadow(engine, project, target, connector) as shadow:
        for edit in _dbt_edits(stored):
            if edit.op is EditOp.DELETE:
                shadow.remove(edit.path)
            else:
                shadow.write(edit.path, edit.new_content or "")
        for edit in _touched(stored):
            if edit.op is EditOp.UPSERT:
                paths[edit.path] = edit.new_content or ""
        if not any(Path(path).stem == model for path in paths):
            deleted = any(
                edit.op is EditOp.DELETE and Path(edit.path).stem == model
                for edit in _dbt_edits(stored)
            )
            if deleted:
                raise _NotComparableError(
                    "proposed_not_compilable", f"this plan deletes '{model}'"
                )
            try:
                chosen_path = model_file(view, model)
            except DexError as exc:
                raise _NotComparableError(
                    "proposed_not_compilable",
                    f"neither the project nor this plan defines '{model}'",
                ) from exc
            paths[chosen_path] = view.files[chosen_path].content
        return _compile_side(
            shadow,
            paths,
            model,
            "proposed_not_compilable",
            through_ancestors,
            vars_=vars_,
        )


def _compile_side(
    shadow: ShadowRun,
    paths: Mapping[str, str],
    model: str,
    code: ReasonCode,
    through_ancestors: bool = False,
    *,
    vars_: Mapping[str, Any] | None = None,
) -> _Side:
    """Inline the given models and compile ``model`` in this copy of the project."""

    shadow.strip_run_hooks()
    for path, content in paths.items():
        if not path.endswith(".sql"):
            raise _NotComparableError(code, f"'{path}' is not a SQL model")
        # Appended, because dbt gives a scalar config key to the last config()
        # call in a file, so a model's own `materialized` would otherwise win.
        shadow.write(path, content + "\n" + EPHEMERAL_HEADER + "\n")
        shadow.strip_semantic_models(Path(path).stem)
    try:
        manifest = shadow.compile(
            f"+{model}" if through_ancestors else model, vars_=vars_
        )
    except DbtRunError as exc:
        # dbt opens the DuckDB file to write even to compile, so a handle held
        # elsewhere stops it before it reads a line of SQL. That is not a model
        # that does not compile, and saying so sends the caller at their SQL when
        # the fix is to close the other connection (#1378).
        if dev_target_locked(str(exc)):
            raise _NotComparableError(
                "dev_target_locked", _DEV_TARGET_LOCKED_DETAIL
            ) from exc
        raise _NotComparableError(code, _compile_detail(str(exc))) from exc
    matches = [
        node
        for uid, node in manifest.get("nodes", {}).items()
        if uid.startswith("model.") and node.get("name") == model
    ]
    if not matches:
        raise _NotComparableError(code, f"dbt compiled no model named '{model}'")
    node = matches[0]
    if node.get("language") == "python":
        raise _NotComparableError(code, f"'{model}' is a Python model")
    if (node.get("config") or {}).get("sql_header"):
        raise _NotComparableError(
            code,
            f"'{model}' declares a sql_header, which only a materialization emits",
        )
    sql = (node.get("compiled_code") or "").strip().rstrip(";")
    if not sql:
        raise _NotComparableError(code, f"dbt wrote no compiled SQL for '{model}'")
    meta = (node.get("config") or {}).get("meta") or {}
    dex = meta.get("dex") if isinstance(meta, dict) else None
    grain = dex.get("grain") if isinstance(dex, dict) else None
    return _Side(
        sql=sql,
        digest=hashlib.sha256(sql.encode("utf-8")).hexdigest()[:16],
        grain=[str(column) for column in grain] if isinstance(grain, list) else [],
        parents=_built_parents(manifest, node) if through_ancestors else {},
        seeds=_upstream_seeds(manifest, node),
    )


def _not_rebuilt(status: str) -> bool:
    """Whether a node's latest attempt left its dev relation from an earlier
    run: anything but ``success``, an unrecognized status included (#1105)."""

    return status.lower() != BUILT_STATUS


def _blocked_key(blocked: BlockedInput) -> tuple[str, str, str]:
    """Sort key for blocked inputs: a project model's ``package`` is ``None``,
    and a project model and a package's model can share a name and status."""

    return (blocked.model, blocked.status, blocked.package or "")


def repair_first(blocked: Sequence[BlockedInput]) -> str:
    """The sequence that gives a blocked comparison a baseline (#1114).

    One sentence an agent can follow: the repair in a plan of its own, applied
    and built (cold where a package owns the node, since the repair has to
    survive a reinstall), and only then the comparison.
    """

    names = sorted({b.model for b in blocked})
    packages = sorted({b.package for b in blocked if b.package})
    build = f"`transform build --target dev --select {' '.join(names)}`"
    if packages:
        owned = sorted({b.model for b in blocked if b.package})
        failed = sorted(
            {b.model for b in blocked if b.package and b.status != "skipped"}
        )
        # One call names every failed package model: the overrides share
        # dbt_project.yml, so separate plans would conflict on apply (#1229).
        drafts = f"`dex transform repair {' '.join(failed)}`" if failed else ""
        build = (
            "`transform build --target dev --cold-deps --for-plan <repair plan>`, "
            + ", ".join(owned)
            + (" belongs" if len(owned) == 1 else " belong")
            + " to "
            + ", ".join(packages)
            + ", so the repair is a project override"
            + (f" that {drafts} drafts as its own plan" if drafts else "")
            + " (never an edit under `dbt_packages/`) and `--cold-deps` shows it "
            "survives a reinstall"
        )
    return (
        "Repair what failed in its own plan, apply that plan and build it ("
        + build
        + "), then compare again."
    )


class BlockedInput(NamedTuple):
    """An upstream model the last attempt to build it left unbuilt (#1049, #1114)."""

    model: str
    status: str
    #: The package that owns the node, or ``None`` for the project's own model.
    #: A package's node is repaired by a project change and proven cold.
    package: str | None = None


def _upstream(project: Path, model: str) -> tuple[dict[str, Any], set[str], Any] | None:
    """The manifest nodes, the model's upstream model ids, and the latest runs.

    ``None`` with no building run or no manifest to read, which leaves a
    comparison exactly as it was.
    """

    import json

    from .artifact_runtime import latest_node_runs

    try:
        runs = latest_node_runs(project)
        if not runs.nodes or runs.manifest is None:
            return None
        manifest = json.loads(runs.manifest.read_text(encoding="utf-8"))
    except (OSError, ValueError, DexError):
        return None
    nodes = manifest.get("nodes", {})

    def names(node: Mapping[str, Any]) -> set[str]:
        # A versioned model's name is shared by its versions; its file stem
        # (`dim_customers_v2`) is what a plan edit and `--model` call it.
        found = {str(node.get("name") or "")}
        path = node.get("original_file_path")
        if isinstance(path, str) and path:
            found.add(Path(path).stem)
        return found

    start = [
        uid
        for uid, node in nodes.items()
        if uid.startswith("model.") and model in names(node)
    ]
    seen: set[str] = set()
    pending = [
        dep
        for uid in start
        for dep in (nodes[uid].get("depends_on") or {}).get("nodes") or []
    ]
    while pending:
        uid = pending.pop()
        if uid in seen or not uid.startswith("model."):
            continue
        seen.add(uid)
        pending.extend(
            ((nodes.get(uid) or {}).get("depends_on") or {}).get("nodes") or []
        )
    root = str((manifest.get("metadata") or {}).get("project_name") or "")
    return {"nodes": nodes, "names": names, "root": root}, seen, runs


def _blocked_parents(
    project: Path, model: str, touched: set[str]
) -> list[BlockedInput]:
    """Upstream models the last attempt to build failed, or skipped (#1049).

    Read from the latest ``run_results.json`` that attempted each node, an
    ordinary build's or a ``--cold-deps`` build's, whichever ran last (#1114),
    and the manifest beside the newest of them, all free. A parent whose last
    build errored or was skipped still has a relation in the dev target, from
    some earlier run, and both sides of the comparison would read it: the
    verdict would then hold for inputs the current project no longer produces.
    Only the parents a run *attempted* are judged; a parent no run selected
    tells nothing, and no results at all leaves the comparison exactly as it
    was. A model the plan itself rewrites is compiled inline on both sides
    rather than read, so it is not judged.
    """

    from ..dbt_project import manifest_node_label

    upstream = _upstream(project, model)
    if upstream is None:
        return []
    graph, seen, runs = upstream
    blocked: list[BlockedInput] = []
    for uid in seen:
        node = graph["nodes"].get(uid) or {}
        if (node.get("config") or {}).get("materialized") == "ephemeral":
            continue
        if graph["names"](node) & touched:
            continue
        run = runs.nodes.get(uid)
        if run is not None and _not_rebuilt(run.status):
            package = str(node.get("package_name") or "")
            blocked.append(
                BlockedInput(
                    manifest_node_label(uid, node),
                    run.status,
                    package if package and package != graph["root"] else None,
                )
            )
    return sorted(blocked, key=_blocked_key)


def inputs_built_by(project: Path, model: str) -> dict[str, Any] | None:
    """The latest building run among the model's upstream models (#1114).

    The invocation, when it ran, and whether it was a ``--cold-deps`` build.
    It names one run: other upstream models may have last been built by an
    earlier one, so ``cold`` does not say every input was built cold. ``None``
    when no run attempted any of them.
    """

    upstream = _upstream(project, model)
    if upstream is None:
        return None
    _, seen, runs = upstream
    attempted = [runs.nodes[uid] for uid in seen if uid in runs.nodes]
    if not attempted:
        return None
    latest = max(attempted, key=lambda run: run.generated_at or "")
    return {
        "invocation_id": latest.invocation_id,
        "generated_at": latest.generated_at,
        "cold": latest.cold,
    }


def baseline_never_built(
    project: Path,
    model: str,
    touched: set[str],
    adapter: Any,
    baseline_rows: int | None,
) -> dict[str, Any] | None:
    """Evidence that an input changed after the compared model's last build (#1387).

    The baseline is the model's current SQL re-run on today's inputs. When an
    input moved after the build that wrote the model's dev relation, that
    baseline is a state no build wrote and nothing served, and a verdict against
    it can blame the change for what the new inputs did. Two signals:

    - ``rebuilt_after``: untouched upstream models a later run rebuilt, read
      from the run results, free on every connector.
    - ``row_count``: the built relation's row count against the baseline's, which
      also sees a source reloaded outside dbt. Only where ``table_metadata``
      counts exactly (an adapter offering ``table_columns``, DuckDB): an
      estimate would differ with nothing changed.

    Run results keep each node's latest attempt only, so a model the latest
    runs did not attempt counts as built before all of them, and its
    ``model_built_at`` is ``None``. ``None`` with no evidence, for a model the
    manifest does not hold, and for one whose latest attempt failed. A view reads
    today's inputs whenever it is read, so it is never judged.
    """

    upstream = _upstream(project, model)
    if upstream is None:
        return None
    graph, seen, runs = upstream
    nodes = graph["nodes"]
    own = next(
        (
            uid
            for uid, node in nodes.items()
            if uid.startswith("model.") and model in graph["names"](node)
        ),
        None,
    )
    if own is None:
        return None
    node, run = nodes[own], runs.nodes.get(own)
    if (node.get("config") or {}).get("materialized") in ("view", "ephemeral"):
        return None
    if run is not None and run.status != BUILT_STATUS:
        return None
    # A model the latest runs did not attempt was built before all of them.
    built_at = (run.generated_at if run else None) or ""
    rebuilt = sorted(
        str(nodes[uid].get("name"))
        for uid in seen
        if uid in runs.nodes
        and runs.nodes[uid].status == BUILT_STATUS
        and (runs.nodes[uid].generated_at or "") > built_at
        and not graph["names"](nodes[uid]) & touched
        and ((nodes[uid].get("config") or {}).get("materialized") != "ephemeral")
    )
    evidence: dict[str, Any] = {}
    if rebuilt:
        evidence["rebuilt_after"] = rebuilt
    relation = node.get("relation_name")
    if (
        baseline_rows is not None
        and isinstance(relation, str)
        and getattr(adapter, "table_columns", None) is not None
    ):
        from ..dbt_project import strip_relation_quoting

        meta, _ = adapter.table_metadata(strip_relation_quoting(relation))
        if meta.row_count is not None and meta.row_count != baseline_rows:
            evidence["row_count"] = {
                "last_build": meta.row_count,
                "baseline": baseline_rows,
            }
    if not evidence:
        return None
    return {"model_built_at": run.generated_at if run else None, **evidence}


def _unbuilt_warning(model: str, unbuilt: Mapping[str, Any]) -> str:
    """The sentence that goes with ``baseline_never_built``."""

    seen = []
    if unbuilt.get("rebuilt_after"):
        seen.append("rebuilt since: " + ", ".join(unbuilt["rebuilt_after"]))
    if unbuilt.get("row_count"):
        counts = unbuilt["row_count"]
        seen.append(
            f"the baseline returns {counts['baseline']} row(s) where the last "
            f"build wrote {counts['last_build']}"
        )
    return (
        f"an input of {model} changed after its last build "
        f"({unbuilt.get('model_built_at') or 'before the latest run'}; "
        f"{'; '.join(seen)}), so the verdict is "
        "computed against a baseline that was never built or served: the current "
        "SQL on today's inputs. Read a difference with that in mind before "
        "calling it a defect of the change"
    )


def _built_parents(
    manifest: Mapping[str, Any], node: Mapping[str, Any]
) -> dict[str, str]:
    """Every model upstream of ``node`` that is read as built, by compiled digest."""

    nodes = manifest.get("nodes", {})
    found: dict[str, str] = {}
    pending = list((node.get("depends_on") or {}).get("nodes") or [])
    seen: set[str] = set()
    while pending:
        unique_id = pending.pop()
        if unique_id in seen or not unique_id.startswith("model."):
            continue
        seen.add(unique_id)
        parent = nodes.get(unique_id) or {}
        pending.extend((parent.get("depends_on") or {}).get("nodes") or [])
        if (parent.get("config") or {}).get("materialized") == "ephemeral":
            continue
        compiled = (parent.get("compiled_code") or "").strip()
        found[str(parent.get("name"))] = hashlib.sha256(
            compiled.encode("utf-8")
        ).hexdigest()[:16]
    return found


def _upstream_seeds(
    manifest: Mapping[str, Any], node: Mapping[str, Any]
) -> frozenset[str]:
    """The file of every project seed and snapshot upstream of ``node``.

    The walk goes through any node, a package's included, but only the project's
    own seeds and snapshots are collected: a package records its paths relative
    to the package, where they can match a project file they are not. A manifest
    that names no project keeps every one, so a stale read is refused rather
    than compared.
    """

    nodes = manifest.get("nodes", {})
    project = (manifest.get("metadata") or {}).get("project_name")
    found: set[str] = set()
    pending = list((node.get("depends_on") or {}).get("nodes") or [])
    seen: set[str] = set()
    while pending:
        unique_id = pending.pop()
        if unique_id in seen or unique_id not in nodes:
            continue
        seen.add(unique_id)
        parent = nodes[unique_id] or {}
        pending.extend((parent.get("depends_on") or {}).get("nodes") or [])
        path = parent.get("original_file_path")
        if (
            unique_id.startswith(("seed.", "snapshot."))
            and (project is None or parent.get("package_name") == project)
            and isinstance(path, str)
        ):
            found.add(Path(path).as_posix())
    return frozenset(found)


#: What DuckDB says when dbt cannot take the file's write lock because another
#: connection holds it: ``Could not set lock on file "<path>": Conflicting lock is
#: held in <executable> (PID <n>) by user <name>``. Both halves are matched, so a
#: release that rewords one still classifies. On Windows the operating system
#: refuses the open itself, and DuckDB says ``Cannot open file "<path>": The
#: process cannot access the file because it is being used by another process.
#: File is already open in <executable> (PID <n>)``, of which dbt keeps only the
#: first line, the operating system's sharing violation.
_LOCK_CONFLICT_MARKERS = (
    "could not set lock on file",
    "conflicting lock",
    "being used by another process",
    "file is already open in",
)

#: Fixed text: the warehouse's own message names the path, the executable and the
#: PID holding the lock, none of which belongs in a result.
_DEV_TARGET_LOCKED_DETAIL = (
    "the dev DuckDB file is held open by another connection; close it, whether "
    "that is another process (such as the duckdb CLI or a notebook) or "
    "`engine.close()` on another DexEngine in this process, then compare again"
)


def dev_target_locked(message: str) -> bool:
    """Whether a failed dbt run says the dev DuckDB file is locked elsewhere.

    A compilation or parsing error is dbt's own verdict on the project, so one
    that happens to mention a lock is still a model that does not compile.
    """

    lowered = message.lower()
    if "compilation error" in lowered or "parsing error" in lowered:
        return False
    return any(marker in lowered for marker in _LOCK_CONFLICT_MARKERS)


def _compile_detail(message: str) -> str:
    """What a failed compile may say.

    dbt's compilation and parsing errors quote the project. Anything else came
    from the warehouse or the connection, whose words stay out of the result.
    """

    lowered = message.lower()
    if "compilation error" in lowered or "parsing error" in lowered:
        return _clip(message)
    return (
        "dbt could not compile this model against the dev target; "
        "run `dbt compile` there to read why"
    )


def _clip(text: str, limit: int = 300) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[:limit].rstrip() + "..."


def _profile_handshake(
    adapter, to_profile, left, right, keys, config, *, expected=False
):
    """One ask for profiling the inputs and running the comparison."""

    from ..explore import commands as explore
    from ..explore.commands import blob_override_paths

    if command_args.cost_gate(adapter) is None:
        return None
    profile_estimate, per_table = explore._profile_estimate(
        adapter, to_profile, include_blobs=blob_override_paths(config.blob_overrides)
    )
    # Raises _NotCheckedError with the exception's class name alone, so a warehouse
    # refusal here reads as it does when every input already has a profile.
    comparison = _raw_estimate(
        left, right, adapter, keyed=bool(keys), expected=expected
    )
    return command_args.confirmation_request(
        COMMAND,
        adapter,
        profile_estimate + comparison,
        per_table={**per_table, "(refactor comparison)": comparison},
        notes=[
            f"{len(to_profile)} relation(s) this comparison reads have no usable "
            "profile, and the firewall reads PII flags from the cache; this "
            "estimate covers profiling them and running the comparison"
        ],
    )


def _result(
    identity: dict[str, Any],
    verdict: RefactorCompareResult,
    warnings: list[str],
    profiled: list[str],
) -> RefactorComparisonResult:
    """The envelope result for a finished comparison, judged by any stated change."""

    status, reason_code = verdict.status, verdict.reason_code
    report = verdict.expectation
    if report is not None:
        # The question asked was "did only the stated change happen", so that
        # is the verdict; the plain comparison's counts stay beside it.
        status = report.verdict
        reason_code = (
            "matches_expected_change"
            if report.verdict == "as_expected"
            else "unexpected_change"
        )
    stated = identity.get("expectation")
    return RefactorComparisonResult(
        **_identity_fields(identity),
        status=status,
        reason_code=reason_code,
        expectation=(
            {**report.data(), "stated": stated.data()}
            if report is not None and stated is not None
            else report.data()
            if report is not None
            else None
        ),
        expectation_digest=stated.digest() if stated is not None else None,
        detail=verdict.detail,
        compared_at=verdict.compared_at,
        schema_diff=_jsonable(verdict.schema),
        multiset=_jsonable(verdict.multiset),
        keyed=_jsonable(verdict.keyed),
        keyed_reason=verdict.keyed_reason,
        profiled_on_demand=profiled,
        pending_confirmation=verdict.pending,
        warnings=warnings,
    )


def _not_checked_result(
    identity: dict[str, Any],
    code: ReasonCode,
    detail: str | None,
    warnings: list[str],
    *,
    pending: Any = None,
) -> RefactorComparisonResult:
    """The envelope result for a comparison that could not be judged."""

    return RefactorComparisonResult(
        **_identity_fields(identity),
        status="not_checked",
        reason_code=code,
        detail=detail,
        expectation_digest=(
            identity["expectation"].digest() if identity.get("expectation") else None
        ),
        compared_at=datetime.now(UTC).isoformat(),
        pending_confirmation=pending,
        warnings=warnings,
    )


def _identity_fields(identity: dict[str, Any]) -> dict[str, Any]:
    return {
        "plan_id": identity["plan_id"],
        "model": identity["model"],
        "target": identity["target"],
        "baseline_compiled": identity.get("baseline_compiled"),
        "proposed_compiled": identity.get("proposed_compiled"),
        "input_scope": identity.get("input_scope") or [],
        "key_columns": identity.get("key_columns"),
        "key_source": identity.get("key_source"),
        "baseline_vars": identity.get("baseline_vars"),
        "proposed_vars": identity.get("proposed_vars"),
    }


def _jsonable(value: Any) -> dict[str, Any] | None:
    from dataclasses import asdict

    return None if value is None else asdict(value)
