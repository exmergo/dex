"""Deterministic authoring paths that need no agent-written content.

Staging-model skeletons from the exploration cache: given a profiled table,
emit a `stg_<table>.sql` skeleton (explicit column list over a source())
and its per-model YAML with key tests and PII flags propagated into column
`meta`. The cache is the only place PII flags live, so this is the mechanical
bridge that carries them into emitted dbt; the agent then refines the skeleton
through the normal edits-file flow.

Per-model YAML files keep the scaffold merge-free: it never has to rewrite an
existing hand-written schema.yml. The one shared sources file is the exception,
since every scaffolded model needs it to declare the same source consistently;
`_merge_sources` inserts what a call adds into it rather than reprinting it.

Shipped macros: dbt macro files carried as package assets and scaffolded into
the user's project through the same plan/apply flow (`transform macro <name>`).
The user's copy is theirs to edit; re-scaffolding proposes a diff back to the
shipped version.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from importlib import resources
from pathlib import Path
from typing import TYPE_CHECKING, Any

import yaml

from ..cache import Dataset, DexCache
from ..dbt_project import DbtProjectError, DbtProjectView
from ..dbt_project import load as load_dbt_project
from ..edits import EditOp
from ..errors import ConfigurationError, DexError, PrerequisiteError
from ..guards.pii_meta import stamp_lines
from ..storage import ExploreStore, readable_cache
from ..yaml_spans import uses_anchors_or_aliases
from .plans import EditKind, PlanEdit, _proposed_path_families
from .rewrite import _unsampled

if TYPE_CHECKING:
    from ..raw_log import DeclaredRawLog
    from .raw_log_declare import Declared

_SOURCES_FILE = "models/staging/_dex_sources.yml"

# A scaffolded model's one source() call, read back to tell a re-scaffold of the
# same relation from a different relation that happens to share its table name.
_SOURCE_CALL = re.compile(
    r"""source\(\s*['"]([^'"]+)['"]\s*,\s*['"]([^'"]+)['"]\s*\)"""
)

# name -> one-line description, surfaced by `transform macro` with no argument.
MACRO_ASSETS: dict[str, str] = {
    "generate_schema_name": (
        "route each model layer to its own schema, <layer>_<target name> "
        "(staging_dev / intermediate_dev / marts_dev on the dev target); "
        "models with no custom schema fall back to target.schema"
    ),
    "unpivot_json_object": (
        "unpivot a JSON object column with dynamic keys into (key, value) "
        "rows, top-level keys only; native semi-structured value type on "
        "every connector"
    ),
    "drop_orphan_relations": (
        "drop named warehouse relations that no longer have a backing model "
        "or source; dry-run by default, refuses to run at all if any named "
        "relation is still a live model, seed, or snapshot"
    ),
    "dex_relations_exist": (
        "whether each named model's relation exists, from catalog metadata "
        "(#1740): a partitioned Dagster run reads it with dbt run-operation "
        "before dbt builds, and refuses a never-built model's run without "
        "full_refresh over the whole range; the plan that writes a partitions "
        "entry adds it where the project lacks it"
    ),
    "dex_unique_combination": (
        "the generic test a declared composite grain renders (#1452): fails "
        "with the count of rows beyond the first of each grain value, never a "
        "key value; a declaration plan adds it where the project lacks it"
    ),
    "dex_population_filter": (
        "the generic test a declared population filter renders (#1453): fails "
        "with the count of rows whose column breaks the filter's includes or "
        "excludes list, never a value; a declaration plan adds it where the "
        "project lacks it"
    ),
    "dex_parent_population": (
        "the generic test a declared parent population renders (#1454), once per "
        "direction: fails with the count of eligible parent keys the model lacks "
        "(missing) or of model keys the parent lacks (unexpected), never a key; "
        "a declaration plan adds it where the project lacks it"
    ),
    "dex_range": "counts rows outside declared numeric or date bounds (#2051)",
    "dex_unit_range": (
        "the generic test a column declared a fraction renders (#1455): fails "
        "with the count of rows whose value sits below 0 or above 1, never a "
        "value; a declaration plan adds it where the project lacks it"
    ),
    "dex_date_format": (
        "the generic test a text column's declared date format renders (#2052): "
        "fails with the count of non-NULL values that are not a date in that "
        "format, an impossible date included, never a value; a declaration plan "
        "adds it where the project lacks it"
    ),
    "dex_freshness": (
        "the generic test a time column's declared freshness renders (#1460): "
        "fails with one row when the column's newest value trails the "
        "warehouse's clock by more than max_lag, or when it holds no value, "
        "counting rows within the limit and never computing the newest value; a "
        "declaration plan adds "
        "it where the project lacks it"
    ),
    "dex_not_future": (
        "the generic test a time column declared not_future renders (#2053): "
        "fails with the count of rows later than the warehouse's clock plus the "
        "declared tolerance, a date read in the declared time zone, never a "
        "value; a declaration plan adds it where the project lacks it"
    ),
    "dex_continuity": (
        "the generic test a time column's declared continuity renders (#1461): "
        "fails with the count of gaps, runs of empty buckets at the declared "
        "grain between two buckets holding rows (per `by` key), never a date or "
        "a key; a declaration plan adds it where the project lacks it"
    ),
    "dex_join_coverage": (
        "the generic test an INNER join a declared references requires renders "
        "(#1456): fails with the count of the join's eligible driving rows that "
        "find no parent row, never a key; a declaration plan adds it where the "
        "project lacks it"
    ),
    "dex_referenced_key": (
        "the generic test a column another model references renders on the "
        "parent (#1457): fails with the count of rows repeating a non-NULL key, "
        "never a key; a declaration plan adds it where the project lacks it"
    ),
    "dex_temporal_contract": (
        "the generic test a declared history renders per measure (#1458): fails "
        "with the count of entities whose column disagrees with what the "
        "snapshot's versions and the declared policy give, never a key; a "
        "declaration plan adds it where the project lacks it"
    ),
    "dex_log_versions": (
        "the versions of each key of a declared raw log numbered from the newest, a "
        "delete with no version of its own included; the other dex_log macros read "
        "a log through it"
    ),
    "dex_log_newest": (
        "the newest version of each key of a declared raw log whose keys are never "
        "gone or are marked deleted; the staging scaffold adds it"
    ),
    "dex_log_latest_load": (
        "the rows of the latest complete load of a declared raw log every load "
        "rewrites in full; the staging scaffold adds it"
    ),
    "dex_log_still_present": (
        "the newest version of each key of a declared raw log seen since its latest "
        "complete full load started; the staging scaffold adds it"
    ),
    "dex_log_latest_slices": (
        "the latest complete load of each window of a declared raw log, and the "
        "delete that removes the rows earlier loads left; the staging scaffold adds it"
    ),
    "dex_payload": (
        "a JSON text payload parsed without losing the row to a wide number, one path "
        "of it as a typed value, and the test that no payload failed to parse; the "
        "staging scaffold of a declared raw log adds it"
    ),
}


class ScaffoldError(DexError):
    """A scaffold refusal, and the base every one of them shares.

    Raised bare for the caller's own input: a name that matches several cached
    objects, or a macro the engine does not ship. The two subclasses below are
    the other two things that can stop a scaffold, and a host tells them apart
    because what clears each one is different (#514). All three are
    ``ScaffoldError``, so a caller catching the base sees every refusal.
    """


class ScaffoldPrerequisiteError(ScaffoldError, PrerequisiteError):
    """A named ``explore`` command has not been run, and the scaffold needs
    what it produces.

    The scaffold builds from the exploration cache: no cache, an object the
    cache does not hold, or a table with no column profile each name the
    command that fills the gap. The same condition reads ``prerequisite`` from
    ``explore`` (``CacheRequiredError``), and a host that resolves one by
    running the named command and retrying resolves this one the same way.
    """


class SourcesFileError(ScaffoldError, ConfigurationError):
    """The project's shared sources file is in a shape the merge will not
    rewrite.

    ``_merge_sources`` inserts declarations into ``_dex_sources.yml`` without
    serializing what a person already wrote there, so it declines a file it
    cannot edit in place: invalid YAML, flow style, anchors and aliases,
    duplicate keys, a root or a ``sources:`` that is not the shape it expects.
    The call's input is fine and no command repairs the file; someone edits it
    before any scaffold into that project can succeed. That is the repository
    wired without something it needs, ``configuration``, not a bad request.
    """


def scaffold_edits(
    tables: list[str], store: ExploreStore, project_dir: Path | None = None
) -> list[PlanEdit]:
    """The edits :func:`scaffold` gives, for a caller that reads nothing else."""

    return scaffold(tables, store, project_dir).edits


@dataclass
class Scaffolded:
    """What a scaffold writes, and what it chose for each declared raw log."""

    edits: list[PlanEdit]
    recipes: list[dict[str, Any]] = field(default_factory=list)
    declarations: list[dict[str, Any]] = field(default_factory=list)
    #: By the YAML path a recipe writes, what stands in for it where the project
    #: already has an entry for the model.
    beside_entry: dict[str, list[PlanEdit]] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)


def scaffold(
    tables: list[str],
    store: ExploreStore,
    project_dir: Path | None = None,
    *,
    authored: Sequence[PlanEdit] = (),
) -> Scaffolded:
    """Build the plan edits that scaffold staging models for the named tables.

    A table whose source declares it an append-only raw log gets the model its
    delete rule calls for (:mod:`.raw_log_recipes`) and the macros it calls, written
    where the project defines none. ``authored`` are the plan's other edits, so a
    declaration written in the same plan is read. A table recognized as one by its
    column names is declared first, in this same plan (:mod:`.raw_log_declare`).

    ``project_dir``, when given, lets the shared sources file be merged with
    whatever it already declares (see `_sources_edit`) rather than reprinted
    from only this call's tables; omitted, the first call in a project with no
    sources file yet behaves exactly as before.
    """

    cache = readable_cache(store)
    if cache is None:
        raise ScaffoldPrerequisiteError(
            "no exploration cache yet; run `explore map` first so the scaffold has "
            "profiles and PII flags to build from"
        )

    datasets = [_resolve_dataset(cache.datasets, name) for name in tables]
    unprofiled = [d.identifier for d in datasets if not d.columns]
    if unprofiled:
        raise ScaffoldPrerequisiteError(
            "no column profiles cached for: "
            + ", ".join(unprofiled)
            + "; re-run `explore map` (or `explore profile`) on them first"
        )

    connector = cache.provenance.connector
    view = _project_view(project_dir)
    from . import raw_log_recipes as recipes_mod

    live = [d.identifier for d in cache.datasets]
    logs, declared = _declared_among(datasets, view, authored, live)
    written, landed_notes = _declare_recognized(
        [d for d in datasets if d.identifier not in declared],
        cache,
        view,
        authored,
        connector,
    )
    if written.edits:
        # The declarations just written are read back as any other is, so the model
        # follows from what the project will say and not from what was recognized.
        logs, declared = _declared_among(
            datasets, view, [*authored, *written.edits], live
        )
    _refuse_model_collisions(
        datasets,
        view,
        connector,
        {name: (log.source_name, log.table) for name, log in declared.items()},
    )
    # A declared log's source is where it is declared, so it is not added again.
    plain = [d for d in datasets if d.identifier not in declared]
    existing = view.files.get(_SOURCES_FILE) if view is not None else None
    current = existing.content if existing is not None else None
    for edit in written.edits:
        if edit.path == _SOURCES_FILE:
            current = edit.new_content
    sources_edit = _sources_edit(plain, current, connector) if plain else None
    sources = {edit.path: edit for edit in written.edits}
    if sources_edit is not None:
        sources[_SOURCES_FILE] = sources_edit
    out = Scaffolded(list(sources.values()), notes=landed_notes)
    before_recipes = [*authored, *out.edits]
    macros: list[str] = []
    for dataset in datasets:
        log = declared.get(dataset.identifier)
        if log is None or view is None:
            out.edits.extend(model_edits(dataset, connector))
            continue
        recipe = recipes_mod.build(
            dataset,
            log,
            logs=logs,
            datasets=cache.datasets,
            view=view,
            edits=before_recipes,
            store=store,
            connector=connector,
        )
        out.edits.extend(recipe.edits)
        if dataset.identifier in written.paths:
            recipe.report["declaration_written"] = written.paths[dataset.identifier]
        out.recipes.append(recipe.report)
        out.declarations.append(recipe.declaration)
        out.beside_entry[f"models/staging/{recipe.report['model']}.yml"] = (
            recipe.beside_entry
        )
        out.notes.extend(recipe.notes)
        macros.extend(m for m in recipe.macros if m not in macros)
    if view is not None:
        # Judged with the authored edits beside them, and those handed back as given.
        given = [*authored, *out.edits]
        for name in macros:
            given, withheld = with_shipped_test(view, given, name)
            if withheld is not None:
                raise ScaffoldError(
                    f"cannot write the shipped macro `{name}`: {withheld}; "
                    "settle `macro-paths` first, then scaffold again"
                )
        out.edits = given[len(authored) :]
        if given[: len(authored)] != list(authored):
            raise ScaffoldError(
                "this plan writes a macro file of dex's own beside a scaffold that "
                "needs a definition the file lacks; plan the macro file first"
            )
    return out


def _declared_among(
    datasets: list[Dataset],
    view: DbtProjectView | None,
    edits: Sequence[PlanEdit],
    live: list[str],
) -> tuple[list[DeclaredRawLog], dict[str, DeclaredRawLog]]:
    """Every raw log the project declares as ``edits`` leave it, and those among
    ``datasets`` by identifier."""

    from . import raw_log_recipes as recipes_mod

    logs = recipes_mod.declared_logs(view, edits)
    return logs, {
        dataset.identifier: log
        for dataset in datasets
        if (log := recipes_mod.log_of(dataset, logs, live)) is not None
    }


def _declare_recognized(
    datasets: list[Dataset],
    cache: DexCache,
    view: DbtProjectView | None,
    authored: Sequence[PlanEdit],
    connector: str | None,
) -> tuple[Declared, list[str]]:
    """The declarations of the raw logs among ``datasets`` that only their column
    names say are one (#2114), and a note on each that cannot be declared."""

    from .raw_log_declare import Declared, declare_logs, recognized

    if view is None:
        return Declared(), []
    known, notes = [], []
    for dataset in datasets:
        log = recognized(dataset, cache)
        if log is None:
            continue
        if log.known:
            known.append(log)
            continue
        notes.append(
            f"{dataset.identifier} is a raw log by its column names and its contract "
            f"is unknown ({log.reason_code}), so stg_{_table_name(dataset.identifier)} "
            "selects every version of every record. Declare the table a raw log in "
            "its source and scaffold it again for one row per record"
        )
    return declare_logs(known, view, authored, connector), notes


def _macro_asset(name: str) -> str:
    """The shipped macro ``name``'s text, refusing a name dex does not ship."""

    if name not in MACRO_ASSETS:
        raise ScaffoldError(
            f"no shipped macro named '{name}'; available: "
            + ", ".join(sorted(MACRO_ASSETS))
        )
    asset = (
        resources.files("exmergo_dex_core.transform")
        / "assets"
        / "macros"
        / f"{name}.sql"
    )
    return asset.read_text(encoding="utf-8")


def macro_edit(name: str, macro_dir: str) -> PlanEdit:
    """The plan edit that scaffolds a shipped macro into the project."""

    return PlanEdit(
        path=f"{macro_dir.rstrip('/')}/{name}.sql",
        kind=EditKind.MACRO_SQL,
        new_content=_macro_asset(name),
    )


def _no_macro_path(name: str) -> str:
    """Why a shipped macro has nowhere to land: no macro path at all (#1912)."""

    return (
        "`macro-paths` is empty in the project this plan leaves, so there is "
        f"no folder dbt would read `{name}` from; add a macro path to "
        'dbt_project.yml (for example `macro-paths: ["macros"]`)'
    )


def project_macro_edit(view: DbtProjectView, name: str) -> PlanEdit:
    """The plan edit that scaffolds shipped macro ``name`` into ``view``'s
    project, under its first macro path: the ``transform macro`` route. A
    project whose ``dbt_project.yml`` sets ``macro-paths: []`` has no folder
    dbt would read the macro from, so it is refused by name rather than
    indexed into (#1912)."""

    asset = _macro_asset(name)
    if not view.macro_paths:
        raise ScaffoldError(
            f"cannot write the shipped macro `{name}`: {_no_macro_path(name)}"
        )
    return PlanEdit(
        path=f"{view.macro_paths[0].rstrip('/')}/{name}.sql",
        kind=EditKind.MACRO_SQL,
        new_content=asset,
    )


def _root(path: str) -> str:
    """A configured path as the prefix a project-relative file path carries."""

    root = path.rstrip("/")
    return root[2:] if root.startswith("./") else root


def _under(path: str, root: str) -> bool:
    return root in ("", ".") or path == root or path.startswith(f"{root}/")


def _definition_roots(
    view: DbtProjectView, edits: list[PlanEdit]
) -> tuple[list[str], list[str]]:
    """``(macro paths, definition roots)`` as ``edits`` leave the project.

    A plan that rewrites ``dbt_project.yml`` moves where dbt reads
    definitions from once it is applied, so both the search for a copy
    already defined and the folder a missing one is written into read the
    paths the plan leaves, never only the tree before it (#1912). The
    definition roots are the macro and test paths together, as dbt reads a
    generic test from either.
    """

    families = dict(_proposed_path_families(view, edits))
    macro_paths = [root for path in families.get("macro", []) if (root := _root(path))]
    roots = macro_paths + [
        f"{root}/generic" for path in families.get("test", []) if (root := _root(path))
    ]
    return macro_paths, roots


def defines_test(view: DbtProjectView, edits: list[PlanEdit], name: str) -> bool:
    """Whether the project or this plan already defines the generic test
    ``name`` (``{% test name(`` under a macro or test path, or in a macro or
    test edit the plan carries, outside Jinja comments), read against the
    paths the plan leaves. Presence-based, as
    :func:`missing_macro_warnings` is: a copy that differs from the shipped one
    is the project's, and ``transform macro <name>`` reconciles it."""

    _, roots = _definition_roots(view, edits)
    return _defined(view, edits, "test", name, roots)


def _defined(
    view: DbtProjectView,
    edits: list[PlanEdit],
    keyword: str,
    name: str,
    roots: list[str],
) -> bool:
    """Whether any file dbt reads definitions from, as this plan leaves the
    project, defines ``{% keyword name(``: the project's files under
    ``roots`` that the plan does not rewrite, then the plan's own macro and
    test edits under those roots. A copy under a folder the plan moves
    ``macro-paths`` away from defines nothing once the plan is applied, and
    a plan edit filed there is the same."""

    planned = {e.path for e in edits}
    for source in view.files.values():
        if source.path in planned:
            continue
        if any(_under(source.path, root) for root in roots) and (
            _defines(source.content, keyword, name)
        ):
            return True
    return any(
        e.kind in (EditKind.MACRO_SQL, EditKind.TEST_SQL)
        and e.new_content is not None
        and any(_under(e.path, root) for root in roots)
        and _defines(e.new_content, keyword, name)
        for e in edits
    )


_JINJA_COMMENT = re.compile(r"\{#.*?#\}", re.DOTALL)
_DEFINITION = re.compile(
    r"\{%-?\s*(macro|test)\s+(\w+)\s*\(.*?\{%-?\s*end\1\s*-?%\}", re.DOTALL
)


def _defines(content: str, keyword: str, name: str) -> bool:
    """Whether ``content`` defines ``{% keyword name(``, outside Jinja comments,
    which dbt never executes."""

    live = _JINJA_COMMENT.sub("", content)
    return (
        re.search(r"\{%-?\s*" + keyword + r"\s+" + re.escape(name) + r"\s*\(", live)
        is not None
    )


def with_shipped_test(
    view: DbtProjectView, edits: list[PlanEdit], name: str
) -> tuple[list[PlanEdit], str | None]:
    """``edits`` with the shipped macro or generic test ``name`` written in,
    and why it was withheld where it could not be.

    Each definition the asset holds (the test, its ``default__`` macro) is
    written only where no file dbt reads, as the plan leaves the project,
    already defines it, since dbt refuses one name defined twice. A free
    asset path gets the asset as shipped when every definition is missing,
    and only the missing ones otherwise. A file already at the path (one
    holding a ``postgres__<name>`` override, say) keeps every byte and gains
    the missing definitions after them.

    The second value is the withheld reason, and ``edits`` comes back
    unchanged with it, where there is nowhere this plan can write the macro
    dbt would read it from (#1912): the plan leaves ``macro-paths`` empty,
    or leaves only folders the plan itself cannot write into yet, because
    admission reads the tree before the plan. A caller that can leave the
    macro out warns with the reason; one that cannot refuses with it. Where
    a copy is already defined nothing is withheld, whatever the paths are.
    A plan that deletes the very file the macro would be written into while
    needing the macro is refused outright: generated content is never merged
    into a delete.
    """

    asset = _macro_asset(name)
    macro_paths, roots = _definition_roots(view, edits)
    blocks = list(_DEFINITION.finditer(asset))
    missing = [
        match.group(0)
        for match in blocks
        if not _defined(
            view,
            edits,
            match.group(1),
            match.group(2),
            macro_paths if match.group(1) == "macro" else roots,
        )
    ]
    if not missing:
        return list(edits), None
    if not macro_paths:
        return list(edits), _no_macro_path(name)
    current = {_root(path) for path in view.macro_paths}
    macro_dir = next((path for path in macro_paths if path in current), None)
    if macro_dir is None:
        return list(edits), (
            "this plan leaves `macro-paths` as "
            + ", ".join(macro_paths)
            + ", none of which it can write into yet"
        )
    edit = PlanEdit(
        path=f"{macro_dir}/{name}.sql",
        kind=EditKind.MACRO_SQL,
        new_content=asset,
    )
    planned = next((e for e in edits if e.path == edit.path), None)
    if planned is not None and planned.op is EditOp.DELETE:
        raise ScaffoldError(
            f"this plan deletes {edit.path}, the file the shipped macro "
            f"`{name}` would be written into, while also needing that macro; "
            "keep the file in this plan, or delete it in a plan that does "
            f"not need `{name}`"
        )
    if planned is not None:
        existing = planned.new_content
    else:
        source = view.files.get(edit.path)
        existing = source.content if source is not None else None
    if existing is None:
        content = asset if len(missing) == len(blocks) else "\n\n".join(missing) + "\n"
    else:
        content = existing.rstrip("\n") + "\n\n" + "\n\n".join(missing) + "\n"
    if planned is not None:
        return (
            [
                e.model_copy(update={"new_content": content}) if e is planned else e
                for e in edits
            ],
            None,
        )
    return [*edits, edit.model_copy(update={"new_content": content})], None


def missing_macro_warnings(edits: list[PlanEdit], view: DbtProjectView) -> list[str]:
    """Warn when a planned model calls a shipped macro the project lacks.

    A warning, never an injected edit: plans hold exactly what their caller
    submitted. The check is presence-based (the call spelled anywhere in the
    model, the definition spelled anywhere under a macro path or in this same
    plan), which is as much as static text can say."""

    warnings: list[str] = []
    macro_files = [
        f
        for f in view.files.values()
        if any(f.path.startswith(f"{mp}/") for mp in view.macro_paths)
    ]
    for name in MACRO_ASSETS:
        called = any(
            e.kind is EditKind.MODEL_SQL
            and e.new_content is not None
            and f"{name}(" in e.new_content
            for e in edits
        )
        if not called:
            continue
        defined_in_project = any(f"macro {name}(" in f.content for f in macro_files)
        defined_in_plan = any(
            e.kind is EditKind.MACRO_SQL
            and e.new_content is not None
            and f"macro {name}(" in e.new_content
            for e in edits
        )
        if not defined_in_project and not defined_in_plan:
            warnings.append(
                f"a planned model calls {name}() but the project has no such "
                f"macro; run `transform macro {name}` and apply it first"
            )
    return warnings


def model_edits(dataset: Dataset, connector: str | None = None) -> list[PlanEdit]:
    """The scaffold pair (model SQL + per-model YAML) for one profiled dataset.

    Shared with maintain's reconcile, which regenerates a staging model from a
    drift-patched dataset without touching the shared sources file. Both pass
    the cache's connector, so the source() a regenerated model calls is the one
    the scaffold declared.
    """

    table = _table_name(dataset.identifier)
    return [
        PlanEdit(
            path=f"models/staging/stg_{table}.sql",
            kind=EditKind.MODEL_SQL,
            new_content=_model_sql(dataset, connector),
        ),
        PlanEdit(
            path=f"models/staging/stg_{table}.yml",
            kind=EditKind.SCHEMA_YML,
            new_content=_model_yaml(dataset),
        ),
    ]


# --- helpers -----------------------------------------------------------------


def _resolve_dataset(datasets: list[Dataset], name: str) -> Dataset:
    matches = sorted(
        {
            d.identifier
            for d in datasets
            if d.identifier == name
            or d.identifier.endswith(f".{name}")
            or d.identifier.split(".")[-1] == name
        }
    )
    if not matches:
        raise ScaffoldPrerequisiteError(
            f"no cached object named '{name}'; run `explore map` first"
        )
    if len(matches) > 1:
        raise ScaffoldError(f"'{name}' is ambiguous: {', '.join(matches)}; qualify it")
    by_id = {d.identifier: d for d in datasets}
    return by_id[matches[0]]


def _table_name(identifier: str) -> str:
    return identifier.split(".")[-1]


def _source_schema(identifier: str) -> str:
    parts = identifier.split(".")
    return parts[-2] if len(parts) >= 2 else "main"


# Connectors whose dev target can sit in another database (catalog, project) than
# the sources it reads: `dev_database`, `dev_catalog`, or a source project other
# than the billing one. Elsewhere one connection is one database (DuckDB's file,
# Postgres and Redshift's database), so the target's is always the source's.
_SOURCE_DATABASE_CONNECTORS = {"snowflake", "databricks", "bigquery", "trino"}


def _source_location(
    identifier: str, connector: str | None
) -> tuple[str, str | None, str]:
    """``(source name, database, schema)`` for the source a model reads.

    dbt resolves a source with no ``database`` in the profile's, which is the
    dev database, never a source database, so where the two can differ the
    source names its own (#802). On Trino one cluster also federates catalogs
    that share schema names (``app`` in a lake and in a Postgres), so the source
    name carries the catalog too. Elsewhere the source stays named for its
    schema, so the ``source()`` calls in existing models keep resolving.
    """

    schema = _source_schema(identifier)
    parts = identifier.split(".")
    if len(parts) != 3 or connector not in _SOURCE_DATABASE_CONNECTORS:
        return schema, None, schema
    if connector == "trino":
        return f"{parts[0]}_{schema}", parts[0], schema
    return schema, parts[0], schema


def _project_view(project_dir: Path | None) -> DbtProjectView | None:
    """The dbt project, or ``None`` before ``transform init`` has made one."""

    if project_dir is None:
        return None
    try:
        return load_dbt_project(project_dir)
    except DbtProjectError:
        return None


def _refuse_model_collisions(
    datasets: list[Dataset],
    view: DbtProjectView | None,
    connector: str | None,
    sources: Mapping[str, tuple[str, str]] | None = None,
) -> None:
    """Refuse a scaffold that would turn one relation's model into another's.

    Models are named ``stg_<table>``, so two relations sharing a table name in
    different schemas or catalogs map to one file. Re-scaffolding the relation a
    model already reads is an update; replacing it with a different relation
    would silently repoint every model downstream, so it is refused with both
    named. ``sources`` gives the source and table a relation is declared under, where
    that is not the one a scaffold would name.
    """

    by_table: dict[str, str] = {}
    for dataset in datasets:
        table = _table_name(dataset.identifier)
        other = by_table.setdefault(table, dataset.identifier)
        if other != dataset.identifier:
            raise ScaffoldError(
                f"{other} and {dataset.identifier} would both scaffold "
                f"stg_{table}; scaffold them in separate calls, renaming the "
                "first model in between (`transform rename model`)"
            )
    if view is None:
        return
    for dataset in datasets:
        table = _table_name(dataset.identifier)
        path = f"models/staging/stg_{table}.sql"
        current = view.files.get(path)
        if current is None:
            continue
        reads = _SOURCE_CALL.findall(current.content)
        wanted = (sources or {}).get(
            dataset.identifier,
            (_source_location(dataset.identifier, connector)[0], table),
        )
        if reads and wanted not in reads:
            named = ", ".join(f"source('{s}', '{t}')" for s, t in reads)
            raise ScaffoldError(
                f"{path} already reads {named}, not {dataset.identifier}; "
                f"scaffolding it would repoint stg_{table} at a different "
                "relation. Rename the existing model first (`transform rename "
                f"model stg_{table} <new name>`), then scaffold"
            )


def _sources_edit(
    datasets: list[Dataset], existing_content: str | None, connector: str | None
) -> PlanEdit | None:
    requested: dict[str, set[str]] = {}
    locations: dict[str, tuple[str | None, str]] = {}
    for dataset in datasets:
        name, database, schema = _source_location(dataset.identifier, connector)
        requested.setdefault(name, set()).add(_table_name(dataset.identifier))
        locations[name] = (database, schema)
    content = _merge_sources(existing_content, requested, locations)
    if content == existing_content:
        return None
    return PlanEdit(
        path=_SOURCES_FILE,
        kind=EditKind.SCHEMA_YML,
        new_content=content,
    )


def _merge_sources(
    content: str | None,
    requested: dict[str, set[str]],
    locations: dict[str, tuple[str | None, str]] | None = None,
) -> str:
    """Insert missing declarations without serializing existing user content.

    Match the logical source name used by the generated source() calls, not
    its physical schema: several independent sources can share a schema.
    YAML marks locate block insertions; unsupported shapes refuse a rewrite.
    ``locations`` gives a new source's ``(database, schema)``; a source it does
    not name is declared with its name as its schema and no database.
    """
    original = content or "version: 2\n\n"
    try:
        root = yaml.compose(original)
    except yaml.YAMLError as exc:
        raise SourcesFileError("cannot merge _dex_sources.yml: invalid YAML") from exc

    def fields(node):
        if not isinstance(node, yaml.MappingNode):
            raise SourcesFileError("cannot merge _dex_sources.yml: expected a mapping")
        result = {}
        for key, value in node.value:
            if key.value in result or key.value == "<<":
                raise SourcesFileError("cannot merge duplicate keys or YAML merge keys")
            result[key.value] = value
        return result

    def scalar(value: str) -> str:
        return yaml.safe_dump(value, default_flow_style=True).split("\n...")[0].strip()

    def line_start(node):
        return original.rfind("\n", 0, node.start_mark.index) + 1

    edits: list[tuple[int, int, str]] = []
    newline = "\r\n" if "\r\n" in original else "\n"
    sources = fields(root).get("sources")
    if sources is not None and not isinstance(sources, yaml.SequenceNode):
        raise SourcesFileError("cannot merge _dex_sources.yml: sources must be a list")
    by_name = {}
    for source in sources.value if sources is not None else []:
        source_fields = fields(source)
        name = source_fields.get("name")
        if not isinstance(name, yaml.ScalarNode) or name.value in by_name:
            raise SourcesFileError("cannot merge unnamed or duplicate sources")
        by_name[name.value] = (source, source_fields)

    new_sources = []
    for name, tables in sorted(requested.items()):
        if name not in by_name:
            new_sources.append((name, sorted(tables)))
            continue
        source, source_fields = by_name[name]
        table_node = source_fields.get("tables")
        if table_node is not None and not isinstance(table_node, yaml.SequenceNode):
            raise SourcesFileError(
                "cannot merge _dex_sources.yml: tables must be a list"
            )
        declared = set()
        for table in table_node.value if table_node is not None else []:
            table_name = fields(table).get("name")
            if not isinstance(table_name, yaml.ScalarNode):
                raise SourcesFileError("cannot merge a table without a name")
            declared.add(table_name.value)
        missing = sorted(tables - declared)
        if not missing:
            continue
        if root.flow_style or sources.flow_style or source.flow_style:
            raise SourcesFileError("cannot extend flow-style sources; use block YAML")
        if table_node is not None and table_node.value:
            if table_node.flow_style:
                raise SourcesFileError(
                    "cannot extend flow-style tables; use block YAML"
                )
            first = table_node.value[0]
            indent = first.start_mark.column - 2
            offset = line_start(first)
            addition = "".join(
                " " * indent + "- name: " + scalar(t) + newline for t in missing
            )
            edits.append((offset, offset, addition))
        elif table_node is not None:
            indent = source.start_mark.column + 2
            addition = newline + "".join(
                " " * indent + "- name: " + scalar(t) + newline for t in missing
            )
            edits.append(
                (
                    table_node.start_mark.index,
                    table_node.end_mark.index,
                    addition.rstrip("\r\n"),
                )
            )
        else:
            # Insert the field before the second key, or after the source's
            # final line when name is its only key.
            if len(source.value) > 1:
                offset = line_start(source.value[1][0])
            else:
                end = original.find("\n", source.value[0][1].end_mark.index)
                offset = end + 1 if end >= 0 else len(original)
            indent = source.start_mark.column
            addition = " " * indent + "tables:" + newline
            addition += "".join(
                " " * (indent + 2) + "- name: " + scalar(t) + newline for t in missing
            )
            if offset and original[offset - 1] != "\n":
                addition = newline + addition
            edits.append((offset, offset, addition))

    if new_sources:
        if root.flow_style or (
            sources is not None and sources.flow_style and sources.value
        ):
            raise SourcesFileError("cannot extend flow-style sources; use block YAML")
        indent = (
            sources.value[0].start_mark.column - 2
            if sources is not None and sources.value
            else 2
        )
        addition = ""
        for name, tables in new_sources:
            database, schema = (locations or {}).get(name, (None, name))
            addition += " " * indent + "- name: " + scalar(name) + newline
            if database:
                addition += " " * (indent + 2) + "database: " + scalar(database)
                addition += newline
            addition += " " * (indent + 2) + "schema: " + scalar(schema) + newline
            addition += " " * (indent + 2) + "tables:" + newline
            addition += "".join(
                " " * (indent + 4) + "- name: " + scalar(t) + newline for t in tables
            )
        if sources is not None and sources.value:
            offset = line_start(sources.value[0])
            edits.append((offset, offset, addition))
        elif sources is not None:
            edits.append(
                (
                    sources.start_mark.index,
                    sources.end_mark.index,
                    newline + addition.rstrip("\r\n"),
                )
            )
        else:
            prefix = "" if original.endswith("\n") else newline
            edits.append(
                (len(original), len(original), prefix + "sources:" + newline + addition)
            )
    if edits and uses_anchors_or_aliases(original):
        raise SourcesFileError(
            "cannot extend YAML anchors or aliases; expand them first"
        )
    for start, end, addition in sorted(edits, reverse=True):
        original = original[:start] + addition + original[end:]
    return original


def _model_sql(dataset: Dataset, connector: str | None = None) -> str:
    table = _table_name(dataset.identifier)
    source = _source_location(dataset.identifier, connector)[0]
    columns = ",\n".join(f"        {c.name}" for c in dataset.columns)
    # This renders a dbt model source file, never SQL that gets executed; the
    # interpolated names come from the adapter's own catalog metadata.
    return (
        "with source as (\n"  # noqa: S608
        f"    select * from {{{{ source('{source}', '{table}') }}}}\n"
        "),\n\n"
        "renamed as (\n"
        "    select\n"
        f"{columns}\n"
        "    from source\n"
        ")\n\n"
        "select * from renamed\n"
    )


def _model_yaml(dataset: Dataset) -> str:
    table = _table_name(dataset.identifier)
    key_columns = set(dataset.candidate_keys[0]) if dataset.candidate_keys else set()

    lines = ["version: 2", "", "models:", f"  - name: stg_{table}"]
    if any(c.pii for c in dataset.columns):
        lines += stamp_lines("    ")
    lines.append("    columns:")
    for column in dataset.columns:
        lines.append(f"      - name: {column.name}")
        if column.pii is not None:
            # The flag and its category propagate, never an example value: PII
            # is flagged, not surfaced.
            lines += stamp_lines("        ", column.pii.category.value)
        tests = []
        if column.name in key_columns:
            tests = ["unique", "not_null"] if len(key_columns) == 1 else ["not_null"]
        elif column.nullable is False or column.null_fraction == 0.0:
            tests = ["not_null"]
        if tests:
            rendered = [
                yaml.safe_dump(
                    _unsampled(name, personal=column.pii is not None),
                    default_flow_style=True,
                ).strip()
                for name in tests
            ]
            lines.append(f"        data_tests: [{', '.join(rendered)}]")
    return "\n".join(lines) + "\n"
