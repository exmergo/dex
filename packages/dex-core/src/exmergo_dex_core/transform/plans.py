"""Repository edit plans: the propose half of propose-don't-impose.

The agent authors file content; the engine validates it, pins it to the current
source state, and hands it to the store as a plan. Nothing touches the source of
truth until ``apply``, and apply re-checks the pinned hashes so a human edit made
after planning surfaces as a conflict instead of being overwritten. Plans are
cache, not truth: the transformation project or semantic layer stays canonical,
and a deleted plan loses nothing but a proposal.

Plan ids are content-addressed (a hash of the intent plus the edits), so
re-planning the same change is idempotent and yields the same id.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Callable
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

import yaml
from pydantic import BaseModel, Field

from ..diffs import file_diff
from ..edits import ApplyResult, Edit, EditOp, content_hash
from ..errors import DexError

if TYPE_CHECKING:
    from ..adapters.project import EditableProject
    from ..config import ConventionWarnings
    from ..dbt_project import DbtProjectView
    from ..edits import SemanticEditTarget
    from ..storage import Store


class PlanError(DexError):
    pass


class PlanNotFoundError(PlanError, ValueError):
    """No stored plan to act on: none has the id the call named, or it named
    none and nothing is pending.

    A ``ValueError`` too, for the reason :mod:`~..errors` gives: the second case
    raised a bare one before it was typed.
    """


class EditKind(str, Enum):
    MODEL_SQL = "model_sql"
    SCHEMA_YML = "schema_yml"
    SEMANTIC_YML = "semantic_yml"
    # A semantic-layer document, independent of any transformation project.
    # Native Ossie is the first consumer; the kind intentionally names the
    # artifact rather than its vendor so another file-backed layer can reuse it.
    SEMANTIC_DOCUMENT = "semantic_document"
    # A dbt project-root manifest, not a model-path file: authoring it brings
    # dependency declaration inside the plan/apply guardrail like every other edit.
    PACKAGES_YML = "packages_yml"
    # A macro definition under the project's macro paths, the surface widened
    # for scaffolded and hand-repaired macros alike.
    MACRO_SQL = "macro_sql"
    # A snapshot block under the project's snapshot paths, and a seed's CSV data
    # under its seed paths. Both build a relation dbt names after the file and
    # both are ref()-able, which is why each is confined to its own family the
    # way a macro is: a snapshot filed under models/ is parsed as a model and
    # fails the build, and a seed filed anywhere else is never loaded at all.
    SNAPSHOT_SQL = "snapshot_sql"
    SEED_CSV = "seed_csv"
    # A file under the project's test paths (a singular test, which is a SELECT
    # that must return no rows, or a generic test definition) and one under its
    # analysis paths (SQL dbt compiles and never runs). Neither builds a
    # relation and nothing can ref() either, but each is still dbt's to parse
    # from its own directory: a singular test filed under models/ is built as a
    # model, and an analysis filed anywhere else is never compiled at all.
    #
    # `test_sql` is dbt's `test-paths`, not `transform test --scaffold` (which
    # writes a unit_tests: block through schema_yml) and not the generic tests
    # declared inside a schema.yml.
    TEST_SQL = "test_sql"
    ANALYSIS_SQL = "analysis_sql"
    # dbt project-root config: the project settings and the connection profiles.
    # Each governs the whole project (a wider blast radius than a single model),
    # so each is pinned by name to the one root file it may target, and
    # profiles carries a secret-guard so no credential enters the plan diff.
    PROJECT_YML = "project_yml"
    PROFILES_YML = "profiles_yml"
    # A file of an orchestration project that `transform orchestration eject`
    # writes or removes (#1751): the component's defs.yaml, the Python module
    # replacing it, and the eject marker. Admitted only on that route's own edit
    # target, whose surface is exactly those files, so no other route authors
    # Python in an orchestration project.
    ORCHESTRATION_EJECT = "orchestration_eject"
    # A file of the orchestration project beside the dbt project (#1721):
    # `dex_schedule.yml` and a component's `defs.yaml`, under
    # `orchestration.path` and nowhere else. Its path is written from the
    # repository root, since the orchestration project is not inside the dbt
    # project, and `transform.orchestration_edits` is its containment.
    ORCHESTRATION_YML = "orchestration_yml"


class SchemaEntryChanges(BaseModel):
    """Which entries in a ``schema_yml`` edit differ before and after the plan.

    Recorded when the plan is made, while the file's preimage is still on disk:
    once applied, ``required_nodes`` sees only the post-apply project. ``None``
    on plans stored or exported by an earlier release, which fall back to the
    whole file.
    """

    models: list[str] = Field(default_factory=list)
    removed_models: list[str] = Field(default_factory=list)
    unit_tests: list[str] = Field(default_factory=list)
    removed_unit_tests: list[str] = Field(default_factory=list)
    sources: list[str] = Field(default_factory=list)
    semantic_models: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)
    other: bool = False

    def __getitem__(self, key: str) -> Any:
        if key in type(self).model_fields:
            return getattr(self, key)
        raise KeyError(key)

    def __contains__(self, key: object) -> bool:
        return key in type(self).model_fields

    def get(self, key: str, default: Any = None) -> Any:
        if key in type(self).model_fields:
            return getattr(self, key)
        return default

    def is_empty(self) -> bool:
        return not (
            self.models
            or self.removed_models
            or self.unit_tests
            or self.removed_unit_tests
            or self.sources
            or self.semantic_models
            or self.metrics
            or self.other
        )


_SCHEMA_DIFF_SECTIONS = frozenset(
    {
        "version",
        "models",
        "seeds",
        "snapshots",
        "unit_tests",
        "sources",
        "semantic_models",
        "metrics",
    }
)


def _yaml_equal(a: Any, b: Any) -> bool:
    """Type-preserving structural equality for parsed YAML values (True != 1)."""
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        if a.keys() != b.keys():
            return False
        return all(_yaml_equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(
            _yaml_equal(x, y) for x, y in zip(a, b, strict=True)
        )
    return bool(a == b)


def diff_schema_entries(
    before: str | None, after: str | None
) -> SchemaEntryChanges | None:
    """Compare ``before`` and ``after`` YAML documents entry by entry.

    Returns ``None`` only when either side fails to parse as YAML mappings.
    """

    def _load_docs(raw: str | None) -> list[dict[str, Any]] | None:
        if raw is None:
            return []
        try:
            loaded = list(yaml.safe_load_all(raw))
        except yaml.YAMLError:
            return None
        docs: list[dict[str, Any]] = []
        for item in loaded:
            if item is None:
                continue
            if not isinstance(item, dict):
                return None
            docs.append(item)
        return docs

    old_docs = _load_docs(before)
    new_docs = _load_docs(after)
    if old_docs is None or new_docs is None or not new_docs:
        return None

    models: set[str] = set()
    removed_models: set[str] = set()
    unit_tests: set[str] = set()
    removed_unit_tests: set[str] = set()
    sources: set[str] = set()
    semantic_models: set[str] = set()
    metrics: set[str] = set()
    other = False

    def _named_map(
        docs: list[dict[str, Any]], key: str
    ) -> tuple[dict[str, list[dict[str, Any]]], list[Any]]:
        by_name: dict[str, list[dict[str, Any]]] = {}
        unnamed: list[Any] = []
        for doc in docs:
            val = doc.get(key)
            if val is None:
                continue
            if not isinstance(val, list):
                unnamed.append(val)
                continue
            for entry in val:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                    by_name.setdefault(entry["name"], []).append(entry)
                else:
                    unnamed.append(entry)
        return by_name, unnamed

    for section in ("models", "seeds", "snapshots"):
        old_map, old_un = _named_map(old_docs, section)
        new_map, new_un = _named_map(new_docs, section)
        if not _yaml_equal(old_un, new_un):
            other = True
        for name, entries in new_map.items():
            if not _yaml_equal(old_map.get(name), entries):
                models.add(name)
        for name in old_map:
            if name not in new_map:
                removed_models.add(name)

    def _ut_map(
        docs: list[dict[str, Any]],
    ) -> tuple[dict[tuple[str, str], list[dict[str, Any]]], list[Any]]:
        by_key: dict[tuple[str, str], list[dict[str, Any]]] = {}
        unnamed: list[Any] = []
        for doc in docs:
            val = doc.get("unit_tests")
            if val is None:
                continue
            if not isinstance(val, list):
                unnamed.append(val)
                continue
            for entry in val:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str):
                    model = entry.get("model")
                    m_key = model if isinstance(model, str) else ""
                    by_key.setdefault((m_key, entry["name"]), []).append(entry)
                else:
                    unnamed.append(entry)
        return by_key, unnamed

    old_ut, old_ut_un = _ut_map(old_docs)
    new_ut, new_ut_un = _ut_map(new_docs)
    if not _yaml_equal(old_ut_un, new_ut_un):
        other = True
    for (m_key, t_name), entries in new_ut.items():
        if not _yaml_equal(old_ut.get((m_key, t_name)), entries):
            unit_tests.add(f"{m_key}::{t_name}" if m_key else t_name)
    for m_key, t_name in old_ut:
        if (m_key, t_name) not in new_ut:
            removed_unit_tests.add(f"{m_key}.{t_name}" if m_key else t_name)

    old_src, old_src_un = _named_map(old_docs, "sources")
    new_src, new_src_un = _named_map(new_docs, "sources")
    if not _yaml_equal(old_src_un, new_src_un):
        other = True
    for src_name in set(old_src) | set(new_src):
        old_entries = old_src.get(src_name, [])
        new_entries = new_src.get(src_name, [])
        if len(old_entries) != 1 or len(new_entries) != 1:
            if not _yaml_equal(old_entries, new_entries):
                for entries in (old_entries, new_entries):
                    for s_entry in entries:
                        tbls = s_entry.get("tables")
                        if isinstance(tbls, list):
                            for t in tbls:
                                if isinstance(t, dict) and isinstance(
                                    t.get("name"), str
                                ):
                                    sources.add(f"{src_name}.{t['name']}")
                if not any(s.startswith(f"{src_name}.") for s in sources):
                    sources.add(src_name)
            continue
        o_s, n_s = old_entries[0], new_entries[0]
        o_meta = {k: v for k, v in o_s.items() if k != "tables"}
        n_meta = {k: v for k, v in n_s.items() if k != "tables"}
        o_tbls, o_t_un = _named_map([{"tables": o_s.get("tables")}], "tables")
        n_tbls, n_t_un = _named_map([{"tables": n_s.get("tables")}], "tables")
        if o_t_un != n_t_un:
            other = True
        if o_meta != n_meta:
            for t_name in set(o_tbls) | set(n_tbls):
                sources.add(f"{src_name}.{t_name}")
            if not o_tbls and not n_tbls:
                sources.add(src_name)
        else:
            for t_name in set(o_tbls) | set(n_tbls):
                if o_tbls.get(t_name) != n_tbls.get(t_name):
                    sources.add(f"{src_name}.{t_name}")

    for section, target_set in (
        ("semantic_models", semantic_models),
        ("metrics", metrics),
    ):
        old_m, old_m_un = _named_map(old_docs, section)
        new_m, new_m_un = _named_map(new_docs, section)
        if not _yaml_equal(old_m_un, new_m_un):
            other = True
        for name, entries in new_m.items():
            if not _yaml_equal(old_m.get(name), entries):
                target_set.add(name)
        for name in old_m:
            if name not in new_m:
                other = True

    def _rest(docs: list[dict[str, Any]]) -> list[dict[str, Any]]:
        out = []
        for doc in docs:
            extra = {k: v for k, v in doc.items() if k not in _SCHEMA_DIFF_SECTIONS}
            if extra:
                out.append(extra)
        return out

    if _rest(old_docs) != _rest(new_docs):
        other = True

    return SchemaEntryChanges(
        models=sorted(models),
        removed_models=sorted(removed_models - models),
        unit_tests=sorted(unit_tests),
        removed_unit_tests=sorted(removed_unit_tests),
        sources=sorted(sources),
        semantic_models=sorted(semantic_models),
        metrics=sorted(metrics),
        other=other,
    )


class PlanEdit(Edit):
    kind: EditKind
    changed_entries: SchemaEntryChanges | None = None


class TransformPlan(BaseModel):
    schema_version: int = 1
    plan_id: str
    created_at: str
    intent: str
    # Relative to the repo root, so a plan stays valid when the repo moves, and
    # spelled with forward slashes on every platform: an exported plan digests
    # this string and another checkout joins it, possibly on another OS.
    project_dir: str
    # Which independent repository axis owns the edits. Old stored plans omit
    # this and remain transformation-project plans by default.
    edit_target: str = "project"
    edits: list[PlanEdit]
    applied_at: str | None = None
    # The existing models this plan rewrites, each with what static row
    # attribution could say about it (`attributed`, `unattributed`, `none`),
    # recorded when the plan offered `transform compare` (#1049). None on a plan
    # that rewrites no existing model, and on plans stored before the field.
    refactor_models: dict[str, str] | None = None
    # Per rewritten model, whether the offer found its baseline ready to compare
    # (no upstream build attempt failed or skipped, #1114). A `--for-plan` build
    # reads it: a rewrite applied uncompared while it could have been compared
    # is unfinished work (#1230). None on plans stored before the field.
    refactor_baseline_ready: dict[str, bool] | None = None
    # The last `transform compare` verdict per model (status, reason_code,
    # compared_at, input_scope, compiled digests), so `transform apply` and a
    # `--for-plan` build can say whether a rewrite was compared. Bookkeeping
    # about the plan rather than part of it: the portable document and its
    # digest carry the edits alone, so recording a verdict moves no digest.
    comparisons: dict[str, dict[str, Any]] = Field(default_factory=dict)
    # Per model, the identifier conversions the plan adds and what each did to
    # the model's entities when planned (#861): status, reason_code, column and
    # the conversion as authored. Bookkeeping like `comparisons`, outside the
    # digest, so a `--for-plan` build can carry an undeclared loss or an
    # unchecked conversion into its completion obligations.
    identifier_conversions: dict[str, list[dict[str, Any]]] | None = None
    # Per model, the changes the plan makes beside its request that an
    # assumption must record (#1115): a population change, a removed output,
    # a changed cast, aggregate or NULL treatment, each `declared` or
    # `undeclared`, plus `unchecked` where the edit could not be read.
    # Bookkeeping outside the digest, read by a `--for-plan` build.
    change_scope: dict[str, list[dict[str, Any]]] | None = None
    # What `transform apply --accept-population-change "<reason>"` accepted
    # (#1230): the reason, when, and the undeclared population changes it
    # covered. Bookkeeping outside the digest like `change_scope`, read by a
    # `--for-plan` build, which reports each as `accepted`.
    population_acceptance: dict[str, Any] | None = None
    # A package override `transform repair` drafted (#1229): the node, the
    # conversions and what they rest on, read by a `--for-plan` build to hold the
    # repair to its obligations. Bookkeeping outside the digest, like the two above.
    repair: dict[str, Any] | None = None
    # Each model file this plan replaced or deleted, as it read just before
    # `transform apply` wrote over it (#1231): the pre-plan SQL a `--for-plan`
    # build re-executes to measure what the change did to the models below it.
    # Bookkeeping outside the digest, like the fields above; None until applied
    # and on plans applied before the field.
    baseline_sources: dict[str, str] | None = None
    # The models whose declared `partitions` this plan adds, changes or removes
    # (#1903), which a `--for-plan` build owes an `incremental_replay` record
    # though the plan may write no SQL for them. Bookkeeping outside the digest,
    # like `change_scope`; None on plans made before the field, which a build
    # works out from the plan's edits instead.
    partitions_changed: list[str] | None = None
    # The retirement contract (#858): which flag value's behavior survives and
    # what each output must hold. Intent rather than bookkeeping, so unlike the
    # two above it travels in the plan document and, where present, its digest.
    retirement: dict[str, Any] | None = None
    # The toggle contract (#1113): a flag that stays live, its on and off values
    # and the columns it governs, plus the producers the plan's compile found.
    # Intent like `retirement`, so it travels in the plan document and digest.
    toggle: dict[str, Any] | None = None
    # The schedule this plan derived from the declarations (#1723): the path and
    # the whole file a fresh derivation writes, before any hand edit on disk is
    # kept. Once the plan is applied, the next plan reads it as what Dex last
    # wrote, so an entry on disk that differs from it is a hand edit. Recorded
    # outside the digest, as `population_acceptance` is.
    orchestration: dict[str, Any] | None = None


def contained_key(rel_path: str, surface: list[str]) -> str:
    """Refuse an edit path outside the surface a project format declared.

    The format-neutral half of containment. ``rel_path`` is a key into whatever
    the format's ``load()`` returned rather than a filesystem path, so this
    matches by path segment instead of resolving anything: a format keyed by
    something other than a directory still gets its surface honored, and a
    prefix cannot admit a sibling that merely starts with the same characters
    (``declarations`` admits ``declarations/orders.yml``, not
    ``declarations_backup/orders.yml``).

    Escapes are refused before the surface is consulted. An absolute path or one
    climbing out through ``..`` is not a format's to permit, and a format that
    listed one as its surface would be declaring the rest of the filesystem.
    """

    candidate = PurePosixPath(rel_path.replace("\\", "/"))
    if candidate.is_absolute() or ".." in candidate.parts:
        raise PlanError(
            f"edit path must be project-relative and may not climb out of the "
            f"project: '{rel_path}'"
        )
    for prefix in surface:
        base = PurePosixPath(str(prefix).replace("\\", "/"))
        if candidate == base or base in candidate.parents:
            return rel_path
    listed = ", ".join(surface) if surface else "none"
    raise PlanError(
        f"edit path '{rel_path}' is outside the editing surface this project "
        f"format declares ({listed}); dex edits only what a format says it owns"
    )


# Which kind may be authored where, keyed by dbt's authored path family and then
# by file suffix. dbt decides all of it: a `.sql` under the snapshot paths is
# parsed as a snapshot block and nothing else, a seed is loaded only from a
# `.csv` under the seed paths, and the properties YAML that declares a seed's
# column types or a snapshot's tests belongs beside the thing it describes.
#
# `schema_yml` is admitted under the snapshot, seed, test and analysis families
# for exactly that reason (a singular test's config and severity, an analysis's
# description), and deliberately *not* under macros: macro properties YAML is a
# different document shape, dex has never authored one, and a test pins both
# directions of today's macro rule. Widening that is a live behavior change and
# belongs in its own change, not smuggled in beside new kinds.
_PLACEMENT: dict[str, dict[str, frozenset[EditKind]]] = {
    "macro": {".sql": frozenset({EditKind.MACRO_SQL})},
    "snapshot": {
        ".sql": frozenset({EditKind.SNAPSHOT_SQL}),
        ".yml": frozenset({EditKind.SCHEMA_YML}),
        ".yaml": frozenset({EditKind.SCHEMA_YML}),
    },
    "seed": {
        ".csv": frozenset({EditKind.SEED_CSV}),
        ".yml": frozenset({EditKind.SCHEMA_YML}),
        ".yaml": frozenset({EditKind.SCHEMA_YML}),
    },
    "test": {
        ".sql": frozenset({EditKind.TEST_SQL}),
        ".yml": frozenset({EditKind.SCHEMA_YML}),
        ".yaml": frozenset({EditKind.SCHEMA_YML}),
    },
    "analysis": {
        ".sql": frozenset({EditKind.ANALYSIS_SQL}),
        ".yml": frozenset({EditKind.SCHEMA_YML}),
        ".yaml": frozenset({EditKind.SCHEMA_YML}),
    },
    "model": {
        ".sql": frozenset({EditKind.MODEL_SQL}),
        ".yml": frozenset({EditKind.SCHEMA_YML, EditKind.SEMANTIC_YML}),
        ".yaml": frozenset({EditKind.SCHEMA_YML, EditKind.SEMANTIC_YML}),
    },
}


def _home_families() -> dict[EditKind, str]:
    """The one family each kind belongs to, where it has one.

    Derived from :data:`_PLACEMENT` so the two can never drift: a kind exactly
    one family admits lives there, and a kind several admit (``schema_yml``) has
    no single home and is judged by where it actually landed instead.
    """

    families: dict[EditKind, set[str]] = {}
    for family, by_suffix in _PLACEMENT.items():
        for kinds in by_suffix.values():
            for kind in kinds:
                families.setdefault(kind, set()).add(family)
    return {
        kind: next(iter(found)) for kind, found in families.items() if len(found) == 1
    }


_HOME_FAMILY: dict[EditKind, str] = _home_families()

# The project-root manifests. Each governs the whole project rather than sitting
# in a path family, and each is pinned to its own filename separately, so the
# family table has nothing to say about them.
_ROOT_KINDS = frozenset(
    {EditKind.PACKAGES_YML, EditKind.PROJECT_YML, EditKind.PROFILES_YML}
)


def _an(word: str) -> str:
    """``word`` with the article that reads right in front of it.

    Refusal text is assembled from kind and family names, and "a analysis_sql
    edit" reads as a typo in the one message whose whole job is to be trusted.
    """

    return f"an {word}" if word[:1].lower() in "aeiou" else f"a {word}"


def assert_kind_placement(
    edit: PlanEdit, family: str | None, view: DbtProjectView
) -> None:
    """Refuse an edit whose kind and location disagree, in either direction.

    ``family`` is what :func:`~..dbt_project.path_family` made of the edit's
    path, and ``None`` means containment admitted it as a project-root manifest,
    which the family table does not govern.

    Both directions matter and they fail differently. A kind in the wrong family
    is told where its family is; a file in a family that does not admit its kind
    is told which kinds that family admits for that suffix. Either way the
    message names the fix rather than the rule.
    """

    if family is None or edit.kind in _ROOT_KINDS:
        return
    suffix = PurePosixPath(edit.path).suffix.lower()
    admitted = _PLACEMENT[family].get(suffix, frozenset())
    home = _HOME_FAMILY.get(edit.kind)
    if home is not None and home != family:
        configured = dict(view.path_families()).get(home) or []
        # Both halves, because either one is a complete fix and only the caller
        # knows which they meant: move the file, or relabel the kind.
        instead = (
            f"; a {suffix} file there is "
            + " or ".join(sorted(k.value for k in admitted))
            if admitted
            else ""
        )
        raise PlanError(
            f"{_an(edit.kind.value)} edit must live under the project's {home} "
            f"paths ({', '.join(configured) or 'none configured'}), got "
            f"'{edit.path}', which is {_an(family)} path{instead}"
        )
    if edit.kind in admitted:
        return
    if not admitted:
        holds = "; ".join(
            f"{ext} -> {', '.join(sorted(k.value for k in kinds))}"
            for ext, kinds in sorted(_PLACEMENT[family].items())
        )
        named = suffix or "suffixless"
        raise PlanError(
            f"'{edit.path}' is under {_an(family)} path, which holds {holds}; "
            f"dex authors no '{named}' file there"
        )
    raise PlanError(
        f"'{edit.path}' is under {_an(family)} path but the edit kind is "
        f"{edit.kind.value}; use "
        f"{' or '.join(sorted(k.value for k in admitted))} for a {suffix} file "
        "there"
    )


def admit_edit(
    edit: PlanEdit,
    view: DbtProjectView,
    project: Path,
    *,
    cache: Any = None,
    pii_overrides: Any = None,
    compiled: Any = None,
    defer_compilation: bool = False,
) -> list[str]:
    """Every check that can refuse one dbt-shaped edit, and the warnings it
    raises. Stores nothing, writes nothing, reads no subprocess.

    Containment, kind-and-location agreement, the root-manifest pinning, and the
    per-kind content validation, in that order, which is the order the refusals
    read best in: where a file may live, then whether this kind may live there,
    then whether the content is what that kind promises.

    Split out of :func:`plan` because it has a second caller, and the order that
    caller needs it in is the point. ``transform plan`` hands snapshots, seeds
    and the config kinds to dbt's own parser before it stores anything, and dbt
    parses a *copy of the project with the edit written into it*. Running that
    first would mean a seed refused for carrying personal data had already been
    written to disk and read by a subprocess, and it would mean dbt's message
    ("Encountered unknown tag 'snapshot'") reaching the caller in place of dex's
    ("a snapshot_sql edit must live under the project's snapshot paths"). dex
    refuses on its own terms first; dbt's parser is the backstop behind it.
    """

    # An orchestration file is not in the dbt project, so none of dbt's
    # placement applies to it; `plan` admits it against the orchestration
    # surface instead (`orchestration_edits.admit_orchestration_edit`).
    if edit.kind is EditKind.ORCHESTRATION_YML:
        return []

    from ..dbt_project import contained_path, path_family, refuse_linked_edit

    resolved = contained_path(project, edit.path, view).resolve()
    # Refused again when the plan is written; here so nobody reviews a plan that
    # could not be applied.
    refuse_linked_edit(project, edit)
    assert_kind_placement(edit, path_family(project, edit.path, view), view)

    # The one root file each config kind may target. Both the kind and the path
    # must agree: a config kind aimed elsewhere, or one of these files reached
    # by any other kind, is refused.
    project_resolved = project.resolve()
    root_config = {
        EditKind.PROJECT_YML: (project_resolved / "dbt_project.yml").resolve(),
        EditKind.PROFILES_YML: (project_resolved / "profiles.yml").resolve(),
    }
    if edit.kind in root_config and resolved != root_config[edit.kind]:
        raise PlanError(
            f"a {edit.kind.value} edit must target the project's "
            f"{root_config[edit.kind].name}, got '{edit.path}'"
        )
    target_kind = {target: kind for kind, target in root_config.items()}.get(resolved)
    if target_kind is not None and edit.kind is not target_kind:
        raise PlanError(
            f"'{edit.path}' is a project config file but the edit kind is "
            f"{edit.kind.value}; use {target_kind.value} for it"
        )

    # A delete has no content to structurally validate; the whole-plan guard
    # verifies the post-deletion project instead.
    if edit.op is not EditOp.UPSERT:
        return []
    from .validate import validate_edit

    return validate_edit(
        edit,
        cache=cache,
        pii_overrides=pii_overrides,
        compiled=compiled,
        defer_compilation=defer_compilation,
        # Both the project view and the disk: a file the view skipped (an
        # existing seed it could not decode) is not a new one (#647).
        created=edit.path not in view.files and not resolved.exists(),
    )


#: Each path family's key in ``dbt_project.yml``, and dbt's default where the
#: key is absent, in :meth:`DbtProjectView.path_families`'s order.
_PATH_FAMILY_KEYS = (
    ("macro", "macro-paths", "macros"),
    ("snapshot", "snapshot-paths", "snapshots"),
    ("seed", "seed-paths", "seeds"),
    ("test", "test-paths", "tests"),
    ("analysis", "analysis-paths", "analyses"),
    ("model", "model-paths", "models"),
)


def _proposed_path_families(
    view: Any, edits: list[PlanEdit]
) -> list[tuple[str, list[str]]]:
    """The dbt project's path families as the plan leaves them: read from the
    ``dbt_project.yml`` the plan writes, where it writes one, and otherwise
    the project's own. A proposed file that is not a YAML mapping is the
    ``project_yml`` edit's to refuse; until then the project's paths stand.

    A plan with more than one ``project_yml`` edit is refused: the writer
    applies them in order, so the paths it leaves are the last one's, and
    reading another would hold the orchestration files to paths the project
    never has."""

    projects = [e for e in edits if e.kind is EditKind.PROJECT_YML]
    if len(projects) > 1:
        raise PlanError(
            f"the plan holds {len(projects)} edits of dbt_project.yml; one edit "
            "per file, so the paths an orchestration file is held to are the "
            "ones the plan leaves"
        )
    for edit in edits:
        if edit.kind is not EditKind.PROJECT_YML or edit.op is not EditOp.UPSERT:
            continue
        families = path_families_in(edit.new_content or "")
        if families is None:
            break
        return families
    return view.path_families()


def path_families_in(text: str) -> list[tuple[str, list[str]]] | None:
    """The path families a ``dbt_project.yml`` text declares, in
    :meth:`DbtProjectView.path_families`'s order, or ``None`` where the text is
    not a YAML mapping."""

    try:
        raw = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return None
    if not isinstance(raw, dict):
        return None
    families: list[tuple[str, list[str]]] = []
    for family, key, default in _PATH_FAMILY_KEYS:
        # A null key is dbt's default, as an absent one is.
        configured = raw.get(key)
        if configured is None:
            configured = [default]
        elif isinstance(configured, str):
            configured = [configured]
        if not isinstance(configured, list):
            configured = []
        families.append(
            (family, [path for path in configured if isinstance(path, str)])
        )
    return families


def overlapping_path_family(
    target: Path, project: Path, families: list[tuple[str, list[str]]]
) -> tuple[str, str] | None:
    """The ``(family, configured path)`` of the dbt project at ``project`` that
    ``target`` sits at or under, or ``None``. dbt reads any YAML under its
    paths, so nothing of the orchestration project's may be there."""

    target = target.resolve()
    for family, configured_paths in families:
        for configured in configured_paths:
            under = (project / configured).resolve()
            if target == under or under in target.parents:
                return family, configured
    return None


def refuse_orchestration_in_dbt_paths(
    checked: list[PlanEdit],
    edits: list[PlanEdit],
    orchestration: Any,
    project: Path,
    view: Any,
) -> None:
    """Refuse an ``orchestration_yml`` edit in ``checked`` whose file sits under
    one of the dbt project's path families, as ``edits`` leave them (#1721).

    dbt reads any YAML under its paths (a model path's YAML is model
    properties), so a file there would be two projects' at once. Checked where a
    plan is made and again where it is applied, against the applying
    checkout's own dbt project, since a stored plan or a plan document is never
    trusted for where its files may go. ``orchestration`` None is the writer's
    to refuse."""

    ours = [e for e in checked if e.kind is EditKind.ORCHESTRATION_YML]
    if not ours or orchestration is None:
        return
    families = _proposed_path_families(view, edits)
    for edit in ours:
        target = orchestration.contained(edit.path)
        overlap = overlapping_path_family(target, project, families)
        if overlap is not None:
            family, configured = overlap
            raise PlanError(
                f"{edit.path} is inside the dbt project's {family} "
                f"paths ({configured}), which dbt reads; "
                "orchestration.path must not overlap the dbt project's "
                "paths"
            )


#: The base of an edit written against no file (#1825): planning refuses it
#: where the file exists by then, as a changed base is refused.
ABSENT_BASE = "absent"


def plan(
    intent: str,
    edits: list[PlanEdit],
    project_dir: Path | str | None = None,
    repo_root: Path | str = ".",
    *,
    store: Store,
    project_format: EditableProject | None = None,
    semantic_layer: SemanticEditTarget | None = None,
    edit_target: str = "project",
    pii_overrides: Any = None,
    conventions: ConventionWarnings | None = None,
    dialect: str | None = None,
    compiled_models: Any = None,
    orchestration: Any = None,
    orchestration_record: dict[str, Any] | None = None,
) -> tuple[TransformPlan, list[dict[str, Any]], list[str]]:
    """Validate agent-authored edits and store them as a plan. Writes no source file.

    ``orchestration`` is the orchestration project an ``orchestration_yml`` edit
    may write into (:class:`~.orchestration_edits.OrchestrationSurface`), or
    ``None`` where orchestration is off, which refuses such an edit.
    ``orchestration_record`` is the schedule derivation the plan records, for
    the next plan's reference (#1723), stored in the same write as the plan
    (#1825), so a plan is never stored without it.

    Returns the plan, the reviewable diffs against the current project, and any
    validation warnings. Each edit is pinned to the sha256 of the file it would
    change (``None`` for a create), which is what apply later re-checks.

    ``repo_root`` locates the repository source of truth; ``store`` is where the
    proposal itself lands.

    ``semantic_layer`` is the independent semantic-document edit target. It is
    deliberately separate from ``project_format``: accepting semantic edits
    does not make a layer a transformation project. The two routes share only
    hash pinning, containment, plan storage, diffs, and atomic apply.

    ``project_format`` is the format the edits were built against. Omitting it
    loads the dbt project and validates against dbt's own surface, which is what
    every caller predating the seam does and gets the behavior it always had. A
    format passed here supplies both halves of the check that used to be dbt's
    by assumption: the files an edit is pinned against, and the surface it may
    land in. Those two must come from the same place. Pinning against dbt's view
    while placing into a format's own keyspace hashes an existing file as absent,
    which renders a one-line change as a whole-file create and turns the next
    apply into a conflict on a file nobody touched.

    ``pii_overrides`` is the reviewed-columns matcher from the engine config,
    read only by the seed gate. Absent (a host calling this directly, a test),
    the gate still runs on the seed's own header and on whatever the exploration
    cache already flagged; an override is what a human uses to clear a column,
    not what makes the check happen.

    ``conventions`` is which house-convention warnings the project has left on
    (see :mod:`.conventions`). Absent means all of them, so a host calling this
    directly gets the same reading a configured repo gets by default; switching
    one off is a choice a project makes, not something a caller falls into by
    not passing it.

    ``dialect`` is the connector's sqlglot dialect, which
    :func:`reserved_column_warnings` checks column names against. Absent, that
    check is skipped.
    """

    if not edits:
        raise PlanError("a plan needs at least one edit")
    if edit_target not in {"project", "semantic", "orchestration"}:
        raise PlanError(f"unknown edit target '{edit_target}'")
    # An orchestration eject (#1751) is a document target too: its surface is
    # the exact files it names, pinned, diffed and applied as a semantic
    # document's are.
    if (edit_target != "project") != (semantic_layer is not None):
        raise PlanError(
            "semantic and orchestration plans need a document edit target, and "
            "project plans may not carry one"
        )

    # A format that does not place is not routed through this seam at all: it goes
    # down the path it went down before the seam existed, loading the dbt project
    # and validating against dbt's paths. That is a deliberate fallback rather than
    # an oversight, and the edits reaching here are dbt-shaped, so dbt's view is the
    # right thing to pin them against.
    #
    # Asked structurally rather than by probing for `editing_surface`, because the
    # branch needs `load()` as well and a format holding one without the other used
    # to reach this line and raise `AttributeError` from inside it. `PlacingProject`
    # is the object that says all three are there; `placement_gap` is what tells an
    # implementer which one is not.
    #
    if semantic_layer is not None:
        view = semantic_layer.semantic_edit_view()
        project = Path(getattr(view, "root", "."))
        places = True
        semantic_surface = list(semantic_layer.semantic_editing_surface())
        dbt_shaped = False
    else:
        # Late import: `adapters.project` reads this module's `EditKind`.
        from ..adapters.project import PlacingProject
        from ..dbt_project import DbtProjectView, find_project
        from ..dbt_project import load as load_project

        places = isinstance(project_format, PlacingProject)
        semantic_surface = []
    if semantic_layer is None and places:
        view = project_format.load()
        project = Path(project_dir) if project_dir else Path(getattr(view, "root", "."))
    elif semantic_layer is None:
        project = Path(project_dir) if project_dir else find_project(repo_root)
        view = load_project(project)

    # Which validations apply is a question about the view's shape, not about
    # which class produced it: a format handing back a `DbtProjectView` is
    # offering dbt's surface and gets dbt's checks, and asking the view keeps
    # this from becoming the `isinstance(project, DbtProject)` gate the seam
    # exists to remove.
    if semantic_layer is None:
        dbt_shaped = isinstance(view, DbtProjectView)
    surface = (
        []
        if dbt_shaped or not places
        else semantic_surface
        if semantic_layer is not None
        else list(project_format.editing_surface())
    )

    warnings: list[str] = []
    pinned: list[PlanEdit] = []
    orchestration_paths: set[str] = set()
    diffs: list[dict[str, Any]] = []
    # Read at most once, and only when something needs it: a seed in the plan, or
    # a star the contract comparison can only read through a profile.
    cached: list[Any] = []

    def read_cache() -> Any:
        if not cached:
            from ..storage import CacheUnreadableError, readable_cache

            try:
                cached.append(readable_cache(store))
            except CacheUnreadableError as exc:
                # An unreadable cache narrows the seed's PII gate to the header
                # detector rather than stopping the plan. Said out loud, because
                # a check that quietly got weaker is worse than one that failed.
                from .validate import UNREADABLE_CACHE

                cached.append(UNREADABLE_CACHE)
                warnings.append(
                    f"the exploration cache could not be read ({exc}), so a "
                    "seed's columns were checked against their own names only, "
                    "not against columns a profile already flagged, and a `*` "
                    "over a relation was not read through a profile"
                )
        return cached[0]

    # One file, one edit, across kinds: an orchestration edit and another
    # kind's edit that land on the same file would both be pinned to its
    # hash, and apply would write one and then the other over it. Checked
    # before any edit is admitted, so it is named for what it is.
    if orchestration is not None:
        orchestration_targets = {
            orchestration.contained(e.path).resolve(): e.path
            for e in edits
            if e.kind is EditKind.ORCHESTRATION_YML
        }
        for edit in edits:
            if edit.kind is EditKind.ORCHESTRATION_YML:
                continue
            other = orchestration_targets.get((project / edit.path).resolve())
            if other is not None:
                raise PlanError(
                    f"{edit.path} and {other} are the same file; one edit per file"
                )
        if dbt_shaped:
            # Once for the plan: the paths are the ones the plan leaves, read
            # from a dbt_project.yml it writes.
            refuse_orchestration_in_dbt_paths(
                edits, edits, orchestration, project, view
            )

    for edit in edits:
        # The eject's kind is the orchestration target's alone, whichever format
        # branch would read it below (#1751): no other route authors Python in
        # an orchestration project or deletes a file by that kind.
        if (edit.kind is EditKind.ORCHESTRATION_EJECT) != (
            edit_target == "orchestration"
        ):
            raise PlanError(
                f"{edit.path}: an `orchestration_eject` edit is written only by "
                "`dex transform orchestration eject`, and that plan holds no other "
                "kind"
            )
        if edit.kind is EditKind.ORCHESTRATION_YML:
            # Beside the dbt project, not in it: pinned against the file on
            # disk under orchestration.path, never against the project view.
            from .orchestration_edits import (
                admit_orchestration_edit,
                refuse_shown_credentials,
            )

            if edit_target != "project":
                raise PlanError(
                    f"an orchestration_yml edit ('{edit.path}') belongs in a "
                    "project plan, not a semantic one"
                )
            admit_orchestration_edit(edit, orchestration)
            # One edit per orchestration file: a second, however spelled on a
            # case-insensitive disk, would be staged too and silently win.
            if edit.path.casefold() in orchestration_paths:
                raise PlanError(
                    f"{edit.path}: the plan holds two edits of this file; one "
                    "edit per file"
                )
            orchestration_paths.add(edit.path.casefold())
            found = orchestration.read(edit.path)
            # The removed side of the diff below: a credential a person wrote
            # into the file on disk never reaches it.
            refuse_shown_credentials(
                edit.path, found.content if found else None, "the file on disk"
            )
            if edit.op is EditOp.DELETE and found is None:
                raise PlanError(
                    f"nothing to delete at '{edit.path}': the orchestration "
                    "project has no such file"
                )
            # An edit written against a file (the payload's base_sha256, over
            # its bytes) is refused once that file has changed, its line
            # endings included: the edit repeats the whole file, so planning
            # it would revert the change unannounced.
            # A derived schedule is written against the file as the derivation
            # read it, an absent one included (#1825).
            base = edit.old_content_hash
            if base is not None and (
                found is not None
                if base == ABSENT_BASE
                else (found is None or base != _raw_sha256(orchestration, edit.path))
            ):
                raise PlanError(
                    f"{edit.path} has changed since this edit was written against "
                    "it (base_sha256, or the schedule derivation that read it): "
                    "produce the edit again from the file as it is now, or plan "
                    "again"
                )
            pinned.append(
                edit.model_copy(
                    update={"old_content_hash": found.sha256 if found else None}
                )
            )
            diffs.append(
                file_diff(edit.path, found.content if found else None, edit.new_content)
            )
            continue
        # Containment is checked at plan time as well as at write time, so a bad
        # path is refused before it ever becomes a stored proposal. Which surface
        # it is checked against is the format's to say; that it is checked at all
        # is not.
        if dbt_shaped:
            warnings.extend(
                admit_edit(
                    edit,
                    view,
                    project,
                    cache=read_cache() if edit.kind is EditKind.SEED_CSV else None,
                    pii_overrides=pii_overrides,
                    compiled=(compiled_models or {}).get(edit.path),
                )
            )
        else:
            # `admit_edit`'s checks read dbt's project layout (its path families,
            # its root manifests) to decide whether a kind and its location
            # agree. Another format's layout makes no such claim, and asserting
            # dbt's over it would refuse exactly the edits this seam exists to
            # allow. Agreement there is the format's own, expressed through what
            # `edit_path` places and what `write_edits` accepts.
            contained_key(edit.path, surface)
            if edit.op is EditOp.UPSERT and edit.kind not in (
                EditKind.SEMANTIC_DOCUMENT,
                EditKind.ORCHESTRATION_EJECT,
            ):
                from .validate import validate_edit

                # The seed gate reads the cache and the reviewed overrides on
                # every format, so an override clears a seed column here too.
                warnings.extend(
                    validate_edit(
                        edit,
                        cache=read_cache() if edit.kind is EditKind.SEED_CSV else None,
                        pii_overrides=pii_overrides,
                        # Another format's keys are not paths dex can
                        # check on disk, so a seed absent from its view is
                        # never assumed new: the relaxation is dbt's only.
                        created=False,
                    )
                )
        current = view.files.get(edit.path)
        if edit.op is EditOp.DELETE and current is None:
            raise PlanError(
                f"nothing to delete at '{edit.path}': the file is not part of "
                "the project (it may already be gone, or the path is wrong)"
            )
        # The profiles secret-guard, current side: validate_edit covers the
        # proposed content, but the diff also surfaces the removed (on-disk)
        # content, so a pre-existing inlined credential is refused before any
        # diff is built, never reaching agent context. A delete surfaces the same
        # removed content, so it is guarded too.
        if edit.kind is EditKind.PROFILES_YML and current is not None:
            from .validate import find_inlined_secret

            secret_key = find_inlined_secret(current.content)
            if secret_key is not None:
                raise PlanError(
                    f"{edit.path}: the current profiles.yml inlines a literal "
                    f"credential in '{secret_key}'; move it to "
                    "{{ env_var('NAME') }} before editing so no credential "
                    "enters the plan diff"
                )
        # A dbt_project.yml that drops a path key silently orphans the files
        # under it; warn rather than refuse, since a deliberate restructure is a
        # legitimate reason to change them. Every key dex authors into is
        # checked: covering only some of them makes the warning a coin flip on
        # which family the caller happened to restructure.
        if (
            edit.kind is EditKind.PROJECT_YML
            and edit.op is EditOp.UPSERT
            and current is not None
        ):
            old = yaml.safe_load(current.content) or {}
            new = yaml.safe_load(edit.new_content) or {}
            for key in (
                "model-paths",
                "macro-paths",
                "snapshot-paths",
                "seed-paths",
                "test-paths",
                "analysis-paths",
            ):
                dropped = set(old.get(key) or []) - set(new.get(key) or [])
                if dropped:
                    warnings.append(
                        f"{edit.path}: {key} drops {sorted(dropped)}; files under "
                        "those paths would no longer be part of the project"
                    )
        pin_update: dict[str, Any] = {
            "old_content_hash": current.sha256 if current else None
        }
        if edit.kind is EditKind.SCHEMA_YML and edit.op is EditOp.UPSERT:
            pin_update["changed_entries"] = diff_schema_entries(
                current.content if current else None, edit.new_content
            )
        pinned.append(edit.model_copy(update=pin_update))
        diffs.append(
            file_diff(edit.path, current.content if current else None, edit.new_content)
        )

    if dbt_shaped:
        _append_scaffold_gitkeep_deletes(project, view, pinned, diffs)

    # The whole-plan delete guard: a delete is refused if any file that survives
    # the plan still refers to a deleted model. Run against the pinned edits so
    # an update in this same plan that removes the offending ref is honored.
    #
    # Both guards below read dbt's dependency vocabulary out of file content:
    # `ref()` for the orphan scan, and dbt macro calls for the missing-macro
    # warning. Another format expresses dependency its own way, so running these
    # over its files would find nothing and report that absence as a clean bill.
    # Silence is more honest than a check that cannot see what it is checking.
    if dbt_shaped:
        # The orchestration project's files are not the dbt project's: none of
        # the checks below reads them.
        edits = [e for e in edits if e.kind is not EditKind.ORCHESTRATION_YML]
        warnings.extend(
            validate_deletions(
                view,
                [e for e in pinned if e.kind is not EditKind.ORCHESTRATION_YML],
            )
        )

        # Late import: scaffold imports PlanEdit from this module.
        from .scaffold import missing_macro_warnings

        warnings.extend(missing_macro_warnings(edits, view))
        warnings.extend(
            column_contract_warnings(
                edits,
                view,
                cache=read_cache,
                dialect=dialect,
                compiled_models=compiled_models,
            )
        )
        if dialect is not None:
            warnings.extend(reserved_column_warnings(edits, dialect))

        # The one plan-time check that reads a convention rather than a
        # declaration, and the only one a project can switch off, because it is
        # a style judgment rather than a fact. Late-imported with the two above:
        # it reads this module's own vocabulary, and it reaches into explore for
        # the foreign-key naming rules, which no command that never plans should
        # pay for.
        if conventions is None or conventions.resolved_keys:
            from .conventions import unresolved_key_warnings

            warnings.extend(unresolved_key_warnings(edits, view, project))

    partitions_changed = (
        _partitions_changed(view, pinned, warnings) if dbt_shaped else None
    )
    created_at = datetime.now(UTC).isoformat()
    try:
        rel_project = (
            project.resolve().relative_to(Path(repo_root).resolve()).as_posix()
        )
    except ValueError:
        rel_project = project.as_posix()
    new_plan = TransformPlan(
        plan_id=_plan_id(
            intent,
            pinned,
            project_dir=rel_project,
            edit_target=edit_target,
        ),
        created_at=created_at,
        intent=intent,
        project_dir=rel_project,
        edit_target=edit_target,
        edits=pinned,
        partitions_changed=partitions_changed,
        orchestration=orchestration_record,
    )
    store.save_plan(new_plan)
    return new_plan, diffs, warnings


def _partitions_changed(
    view: DbtProjectView, pinned: list[PlanEdit], warnings: list[str]
) -> list[str] | None:
    """The models whose declared ``partitions`` the plan adds, changes or
    removes (#1903), read from the very content the edits are pinned to and
    stored with the plan's first save: added by a later one, it could read an
    apply's files as the state before it, or write over the apply's record.
    ``None`` with a warning where it cannot be read, which a build works out
    from the plan's edits instead."""

    paths = [edit.path for edit in pinned if edit.kind is EditKind.SCHEMA_YML]
    if not paths:
        return []
    # Late imports: both modules import from this one.
    from .declarations import post_change_files
    from .partition_window import partitions_changes

    try:
        before = {path: source.content for path, source in view.files.items()}
        return partitions_changes(before, post_change_files(view, pinned), paths)
    except Exception as exc:
        warnings.append(
            "could not read which models this plan gives or takes partitions "
            f"({type(exc).__name__}); a build of it works them out from its edits"
        )
        return None


def apply(
    plan_id: str,
    repo_root: Path | str = ".",
    *,
    store: Store,
    confirmed: bool = False,
    project_format: EditableProject | None = None,
    semantic_layer: SemanticEditTarget | None = None,
    orchestration: Any = None,
) -> ApplyResult:
    """Write a stored plan's edits into its source, hash-checked and
    all-or-nothing.

    ``orchestration`` is where the plan's ``orchestration_yml`` edits are
    written (:class:`~.orchestration_edits.OrchestrationSurface`), re-checked
    against what the configuration names now; ``None`` refuses them.

    ``project_format`` is the tier-3 format the plan should be written through.
    Omitting it writes with dbt's own writer, which is what every caller
    predating the seam does. Passing one matters for the same reason planning
    through it does: this module's writer resolves each edit as a path under the
    dbt project and re-hashes what it finds on disk, so a plan placed into
    another format's keyspace would be refused here even after the plan store
    accepted it, and the tier-3 ``write_edits`` the format implemented would
    never be reached. A plan a format could store and not apply is not a write
    path.

    Raises ``PlanError`` when a stored edit falls outside the surface the format
    declares, before anything is handed to the writer. Confirmation does not
    override it.
    """

    from ..adapters.project import PlacingProject

    stored = store.load_plan(plan_id)
    project = Path(repo_root) / stored.project_dir
    preimages = _model_preimages(stored, project)
    # The schedule as it read before the plan, so a build through Dagster
    # reads which entries the plan added or changed (#1726).
    from .orchestration_build import schedule_preimages

    preimages.update(schedule_preimages(stored.edits, Path(repo_root)))
    if (
        stored.edit_target == "project"
        and any(e.kind is EditKind.ORCHESTRATION_YML for e in stored.edits)
        and (project / "dbt_project.yml").is_file()
    ):
        # Re-checked where the plan is applied: the dbt project's paths may
        # have moved over orchestration.path since the plan was made.
        from ..dbt_project import load as load_dbt_project

        refuse_orchestration_in_dbt_paths(
            list(stored.edits),
            list(stored.edits),
            orchestration,
            project,
            # The paths come from dbt_project.yml; a corrupt compiled manifest
            # is no reason to refuse the schedule.
            load_dbt_project(project, read_manifest=False),
        )
    if stored.edit_target in ("semantic", "orchestration"):
        if semantic_layer is None:
            raise PlanError(
                "this plan targets a semantic layer, but the configured layer "
                "does not provide a semantic-document write surface"
                if stored.edit_target == "semantic"
                else "this plan targets an orchestration project, and no "
                "orchestration write surface was given"
            )
        surface = list(semantic_layer.semantic_editing_surface())
        for edit in stored.edits:
            contained_key(edit.path, surface)
        result = semantic_layer.write_semantic_edits(
            list(stored.edits), confirmed=confirmed
        )
    elif project_format is None:
        from ..dbt_project import write_edits
        from .orchestration_edits import dbt_conflicts, write_with_orchestration

        result = write_with_orchestration(
            list(stored.edits),
            orchestration,
            confirmed=confirmed,
            write_rest=lambda rest: write_edits(rest, project, confirmed=confirmed),
            rest_conflicts=lambda rest: dbt_conflicts(rest, project),
        )
    else:
        # Containment is re-checked here, against the surface the format declares
        # now, for the same reason the hashes are re-checked: a plan is a stored
        # artifact that sat through a human review, and what it was validated
        # against at plan time is not what it is being written into. The shipped
        # format re-checks inside its own writer; a second format is otherwise
        # trusted to, and this is the one guarantee that is not a format's to
        # decide.
        #
        # A hard refusal rather than a conflict: `confirmed` is the handshake for
        # a human edit someone can look at and accept, and no one accepts a write
        # outside the surface the format itself declared.
        from .orchestration_edits import dbt_conflicts, write_with_orchestration

        # The orchestration project is not the format's: its edits are
        # contained by the orchestration surface, and the format writes the rest.
        theirs = [e for e in stored.edits if e.kind is not EditKind.ORCHESTRATION_YML]
        # Nothing to contain where the plan holds orchestration files alone, and
        # reading the surface would read the compiled manifest for nothing.
        if theirs and isinstance(project_format, PlacingProject):
            surface = list(project_format.editing_surface())
            for edit in theirs:
                contained_key(edit.path, surface)
        result = write_with_orchestration(
            list(stored.edits),
            orchestration,
            confirmed=confirmed,
            write_rest=lambda rest: project_format.write_edits(
                rest, project, confirmed=confirmed
            ),
            rest_conflicts=lambda rest: dbt_conflicts(rest, project),
        )
    if (
        stored.edit_target == "orchestration"
        and stored.applied_at is None
        and not result.written
        and not result.conflicts
        and not result.diffs
    ):
        # A retry after an apply that wrote every file but was not recorded: the
        # tree already is the plan, so it is settled rather than left pending.
        stored.applied_at = datetime.now(UTC).isoformat()
        store.save_plan(stored)
    if result.written:
        # The first apply's preimages only: a confirmed re-apply over a human
        # edit would otherwise record that edit as the tree before the plan.
        first_apply = stored.applied_at is None
        stored.applied_at = datetime.now(UTC).isoformat()
        if preimages and first_apply:
            stored.baseline_sources = preimages
        store.save_plan(stored)
    return result


def _raw_sha256(surface: Any, rel_path: str) -> str | None:
    """The sha256 of ``rel_path``'s bytes as they are on disk, line endings
    included, which a base written against the raw file is held to."""

    import hashlib

    try:
        return hashlib.sha256(surface.contained(rel_path).read_bytes()).hexdigest()
    except OSError:
        return None


def _model_preimages(stored: TransformPlan, project: Path) -> dict[str, str]:
    """The model files a plan is about to replace or delete, as they read now.

    Read before the write, so a `--for-plan` build can compile the tree as it
    stood before the plan (#1231). Best effort: a file that cannot be read is
    left out, and the build then reports its models as having no baseline.
    """

    if stored.edit_target != "project":
        return {}
    found: dict[str, str] = {}
    for edit in stored.edits:
        if edit.kind is not EditKind.MODEL_SQL:
            continue
        path = project / edit.path
        try:
            if path.is_file():
                found[edit.path] = path.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError):
            continue
    return found


#: Reference forms that stop the project compiling once their target is gone.
#: A `ref()` is the obvious one; a semantic model's `model:` and a relationship
#: test's `to:` are the same thing written in YAML, and dbt fails to parse on
#: either. A `schema.yml` entry that merely *documents* the model is not here on
#: purpose: an orphaned doc block is a legitimate follow-up edit, so it stays the
#: soft warning it has always been rather than becoming a refusal a caller cannot
#: see the reason for.
_BREAKS_ON_DELETE = frozenset(
    {
        "ref_call",
        "semantic_model_ref",
        "yaml_relationship_to",
        "python_ref",
        "python_source",
        "yaml_snapshot_relation",
    }
)


def _append_scaffold_gitkeep_deletes(
    project: Path,
    _view: DbtProjectView,
    pinned: list[PlanEdit],
    diffs: list[dict[str, Any]],
) -> None:
    """Drop a Dex-scaffolded empty ``.gitkeep`` once a folder gets its first file.

    ``transform init`` leaves ``.gitkeep`` in ``models/staging``, ``marts``, and
    (with layered schemas) ``intermediate``. When a plan upserts the first real
    file into one of those folders and the only thing still there is an empty
    ``.gitkeep``, include a ``delete`` for it in the same plan so apply removes
    it under the plan/apply guard (issue #653). A non-empty keeper, a folder that
    already holds other files, or a keeper the plan already touches is left alone.
    """

    already = {edit.path for edit in pinned}
    # Folders this plan is creating a file into (upsert whose path is new or
    # replacing content under models/).
    candidate_dirs: set[str] = set()
    for edit in pinned:
        # An orchestration file is read from the repository root, never inside
        # the dbt project's models (#1721).
        if edit.op is not EditOp.UPSERT or edit.kind is EditKind.ORCHESTRATION_YML:
            continue
        parent = PurePosixPath(edit.path).parent.as_posix()
        if parent == "." or not parent.startswith("models/"):
            continue
        # Only the layer folders init scaffolds keepers into, not arbitrary nests.
        parts = parent.split("/")
        if len(parts) != 2 or parts[1] not in {"staging", "intermediate", "marts"}:
            continue
        candidate_dirs.add(parent)

    for folder in sorted(candidate_dirs):
        keep_rel = f"{folder}/.gitkeep"
        if keep_rel in already:
            continue
        keep_path = project / keep_rel
        if not keep_path.is_file():
            continue
        try:
            content = keep_path.read_text(encoding="utf-8")
        except OSError:
            continue
        if content != "":
            continue
        # Folder must hold only this keeper on disk (the plan's new files are not
        # written yet). Anything else means a human already filled the folder.
        siblings = [p.name for p in (project / folder).iterdir() if p.is_file()]
        if siblings != [".gitkeep"]:
            continue
        pinned.append(
            PlanEdit(
                path=keep_rel,
                op=EditOp.DELETE,
                kind=EditKind.MODEL_SQL,
                old_content_hash=content_hash(content),
            )
        )
        diffs.append(file_diff(keep_rel, content, None))


def _package_models_restored(
    root: Path, names: set[str], project_yml: str | None
) -> dict[str, str]:
    """The deleted names an installed package defines as a model that the
    project's ``dbt_project.yml`` after the plan leaves enabled, by package.

    Deleting a project override of a package model hands the name back to the
    package, the reverse of the repair the #860 recipe describes (#1083 needs
    it when a project adaptation gives way to repairing the data). A ref with no
    package argument then resolves to the package's model, so it does not
    dangle. dbt reads ``enabled`` from the most specific level of
    ``models.<package>.<folder>...<model>``, and that is what is read here; a
    package model disabled after the plan is not restored. Package SQL that
    disables itself with ``config(enabled=false)`` is not read, which can only
    leave a name restored that dbt then reports as missing at parse time.
    """

    if not names:
        return {}
    from .package_overrides import package_models

    text = project_yml
    if text is None:
        with contextlib.suppress(OSError, UnicodeError):
            text = (root / "dbt_project.yml").read_text(encoding="utf-8")
    restored: dict[str, str] = {}
    for model in package_models(root, names, text):
        if model.enabled:
            restored.setdefault(model.name, model.package)
    return restored


def validate_deletions(view: DbtProjectView, edits: list[PlanEdit]) -> list[str]:
    """Refuse a plan whose deletions would orphan a ``ref()``, atomically.

    The project state *after* this plan is computed in memory (current files
    minus the deletions, with this plan's upserts overlaid), then indexed for
    references to the deleted nodes. A dangling ref is a hard refusal naming the
    offenders and the line; a deleted model whose only remaining trace is a
    schema.yml doc entry is a soft warning, since an orphaned doc block is a
    legitimate follow-up edit rather than a broken project.

    Overlaying the upserts is what makes the guard atomic across the whole plan:
    a plan that deletes a model *and* updates its referrer to drop the ref is
    accepted, while deleting the model alone is refused.

    The scan is :class:`~..references.ReferenceIndex` rather than a regex over
    file text, which changes three things and each is deliberate. A seed's data
    rows and a YAML string no longer count, so a CSV row that happens to contain
    the characters ``ref('x')`` stops blocking a delete. The two-argument
    ``ref('package', 'model')`` form is finally read as the model it names,
    rather than as the package, so a dangling reference written that way is
    caught instead of missed. And a reference dex cannot resolve statically
    (``{{ ref(var('x')) }}``) *warns* rather than refusing: it may or may not name
    the deleted node, dex cannot tell, and refusing on it would be unsatisfiable,
    because no edit the caller could make would make it resolvable.

    Packages are not scanned. The question is whether *this project* still points
    at what it is deleting, and a package cannot be edited to fix it anyway. A
    package does answer one case: deleting a project model that overrides a
    package model of the same name, which the project leaves enabled after the
    plan, hands the name back to the package, so a ref to it does not dangle
    (see :func:`_package_models_restored`).
    """

    from ..dbt_project import SourceFile, node_files, node_name

    delete_paths = {e.path for e in edits if e.op is EditOp.DELETE}
    if not delete_paths:
        return []

    # A snapshot and a seed are ref()-able exactly as a model is, so deleting
    # one while a surviving model still ref()s it breaks the build the same way.
    # `node_files` is what says which of the deleted paths build a node at all,
    # which is why a macro is excluded and a seed's `.csv` is included: the
    # `.endswith(".sql")` test this used to make would have missed every seed.
    nodes = node_files(view)
    deleted_models = {node_name(path) for path in delete_paths if path in nodes}
    if not deleted_models:
        return []

    surviving: dict[str, str] = {}
    root = Path(view.root)
    for model_path in view.model_paths:
        base = root / model_path
        if base.is_dir():
            for python in base.rglob("*.py"):
                rel = python.relative_to(root).as_posix()
                if rel in delete_paths:
                    continue
                try:
                    surviving[rel] = python.read_text(encoding="utf-8")
                except (OSError, UnicodeError):
                    continue
    for path, source in view.files.items():
        if path not in delete_paths:
            surviving[path] = source.content
    for edit in edits:
        if edit.op is EditOp.UPSERT and edit.new_content is not None:
            surviving[edit.path] = edit.new_content

    from ..references import ReferenceIndex

    after = view.model_copy(
        update={
            "files": {
                path: SourceFile(
                    path=path, content=content, sha256=content_hash(content)
                )
                for path, content in surviving.items()
            }
        }
    )
    index = ReferenceIndex(after, scan_packages=False)

    restored = _package_models_restored(
        root, deleted_models, surviving.get("dbt_project.yml")
    )
    # A file that goes while the post-change `versions:` keeps its name
    # referable (`dim_teams.sql` renamed to `dim_teams_v1.sql` under a
    # versioned `dim_teams`) leaves every `ref('dim_teams')` resolving (#859).
    from ..model_versions import version_map

    still_versioned = {
        base
        for base, model in version_map(surviving, view.model_paths).items()
        if any(item.file is not None for item in model.versions)
    }
    deleted_models -= still_versioned
    danglers: dict[str, list[str]] = {}
    for model in sorted(deleted_models):
        for kind in ("model", "seed", "snapshot"):
            for reference in index.references_to(model, kind)[0]:
                if reference.form not in _BREAKS_ON_DELETE:
                    continue
                provider = restored.get(model)
                if (
                    kind == "model"
                    and provider is not None
                    and reference.qualifier in (None, provider)
                ):
                    # The project's override goes and the package's own model of
                    # the same name, enabled after this plan, answers the ref.
                    continue
                danglers.setdefault(reference.path, []).append(
                    f"{model} (line {reference.line}, {reference.form})"
                )
    if danglers:
        detail = "; ".join(
            f"{path} still references {', '.join(names)}"
            for path, names in sorted(danglers.items())
        )
        raise PlanError(
            "this plan deletes "
            f"{', '.join(sorted(deleted_models))} but the surviving project "
            f"still references it: {detail}. Add the edits that remove those "
            "references to this same plan (or drop the deletion)."
        )

    warnings: list[str] = []
    unresolved = [
        reference
        for kind in ("model", "seed", "snapshot")
        for reference in index.indeterminate_for(kind)
    ]
    if unresolved:
        where = ", ".join(
            f"{reference.path}:{reference.line}" for reference in unresolved
        )
        warnings.append(
            f"the surviving project has {len(unresolved)} reference(s) dex could "
            f"not resolve ({where}); one of them may name a node this plan "
            "deletes, and dex cannot tell from the source alone"
        )
    for path, content in surviving.items():
        if not path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(content)
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        documented = {
            entry.get("name")
            for entry in parsed.get("models") or []
            if isinstance(entry, dict)
        }
        orphaned = sorted(documented & deleted_models)
        if orphaned:
            warnings.append(
                f"{path}: still documents deleted model(s) {', '.join(orphaned)}; "
                "remove the schema.yml entry in a follow-up edit"
            )
    return warnings


def column_contract_warnings(
    edits: list[PlanEdit],
    view: DbtProjectView,
    *,
    cache: Callable[[], Any] | None = None,
    dialect: str | None = None,
    compiled_models: Any = None,
) -> list[str]:
    """Warn when a model's authored SELECT list diverges from what its
    schema.yml declares, in either direction (issue #214).

    schema.yml is the closest thing a dbt project has to a column contract,
    and plan time is the cheapest moment to check it against what was actually
    authored. Always a warning, never a refusal: the declaration is
    frequently the side that is stale, and the caller is often deliberately
    changing the model's shape.

    Scoped to models actually authored in this plan (not every model in the
    project) and only when that model declares a ``columns:`` list at all; a
    model with none has no contract to compare against and produces nothing.
    Declared columns are read with this plan's own SCHEMA_YML upserts
    overlaid on the current project files, so a model and its doc edited
    together in the same plan are compared against each other, not against a
    stale on-disk declaration.

    A star is followed to what it mirrors (#643): a CTE, a subquery, the other
    models of this project as this plan leaves them, then a cached profile, named
    in any warning that rests on one, since a profile can be stale. ``cache`` is
    called only when a star needs it. Where the columns still cannot be resolved,
    the comparison is skipped and the warning says which case it was, rather than
    guessing.
    """

    schema_sources = {
        path: source.content
        for path, source in view.files.items()
        if path.endswith((".yml", ".yaml"))
    }
    for edit in edits:
        if edit.kind is EditKind.SCHEMA_YML and edit.new_content is not None:
            schema_sources[edit.path] = edit.new_content

    from ..model_versions import entry_variants

    declared_by_model: dict[str, list[str]] = {}
    for content in schema_sources.values():
        try:
            parsed = yaml.safe_load(content)
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        # A version is held to its own columns, the shared ones its
        # include/exclude admits plus its own (#859).
        variants = [
            variant
            for raw in parsed.get("models") or []
            if isinstance(raw, dict)
            for variant in entry_variants(raw)
        ]
        for name, entry in variants:
            columns = [
                column["name"]
                for column in entry.get("columns") or []
                if isinstance(column, dict) and isinstance(column.get("name"), str)
            ]
            if columns:
                declared_by_model[name] = columns

    from ..dbt_project import column_contract_divergence
    from ..model_versions import cached_version_map, label_for_file
    from .select_list import resolve_select_list
    from .validate import lists_columns

    warnings: list[str] = []
    catalog = _ProjectCatalog(
        edits, view, schema_sources, cache, dialect, compiled_models=compiled_models
    )
    versions = cached_version_map(catalog.files, view.model_paths)
    for edit in edits:
        if (
            edit.kind is not EditKind.MODEL_SQL
            or edit.op is not EditOp.UPSERT
            or edit.new_content is None
        ):
            continue
        model = label_for_file(edit.path, versions) or Path(edit.path).stem
        declared = declared_by_model.get(model)
        if not declared:
            continue
        declared_lower = {c.lower(): None for c in declared}

        compiled = (compiled_models or {}).get(edit.path)
        if compiled is None and lists_columns(edit.new_content):
            warnings.append(
                f"{edit.path}: schema.yml declares column(s) for {model}, but "
                "the SELECT list could not be resolved statically "
                "(compilation was not possible); the contract comparison was skipped"
            )
            continue
        sql_to_resolve = compiled.sql if compiled is not None else edit.new_content
        resolved = resolve_select_list(
            sql_to_resolve,
            dialect=dialect,
            relation_columns=catalog.reader(frozenset({model.lower()})),
        )
        produced = resolved.columns
        if produced is None:
            warnings.append(
                f"{edit.path}: schema.yml declares column(s) for {model}, but "
                f"the SELECT list could not be resolved statically ({resolved.reason}"
                "); the contract comparison was skipped"
            )
            continue
        basis = (
            " (a `*` was read from the cached profile of "
            f"{', '.join(resolved.read_from)}, which may be stale)"
            if resolved.read_from
            else ""
        )

        # No type info on either side here: a SELECT list names no types at
        # all, so this call never resolves a mismatch, only the two name-only
        # directions.
        missing, extra, _mismatched = column_contract_divergence(
            declared_lower, dict.fromkeys(produced)
        )
        if missing:
            warnings.append(
                f"{edit.path}: schema.yml declares column(s) {', '.join(missing)} "
                f"for {model} that the SELECT list does not produce{basis}"
            )
        if extra:
            warnings.append(
                f"{edit.path}: the SELECT list produces column(s) "
                f"{', '.join(extra)} not declared in schema.yml for {model}{basis}"
            )
    return warnings


class _ProjectCatalog:
    """What a star over a relation reads, for the contract comparison.

    A project model is read from its own SQL as this plan leaves it, which beats
    any profile: a profile predates the plan. A model this plan changes or removes
    is never read from the cache, for the same reason. Everything else, and a
    model whose SQL cannot be read, comes from the cache when it has a profile.
    """

    def __init__(
        self,
        edits: list[PlanEdit],
        view: DbtProjectView,
        schema_sources: dict[str, str],
        cache: Callable[[], Any] | None,
        dialect: str | None,
        compiled_models: Any = None,
    ) -> None:
        from .declarations import post_change_files

        self.files = post_change_files(view, edits)
        self.model_paths = view.model_paths
        self.schema_sources = schema_sources
        self.cache = cache
        self.dialect = dialect
        self.compiled_models = compiled_models
        self.project_name = getattr(view, "project_name", None)
        from ..model_versions import cached_version_map, label_for_file

        vmap = cached_version_map(self.files, self.model_paths)
        self.changed = {
            (label_for_file(edit.path, vmap) or Path(edit.path).stem).lower()
            for edit in edits
            if edit.kind is EditKind.MODEL_SQL
        } | {
            Path(edit.path).stem.lower()
            for edit in edits
            if edit.kind is EditKind.MODEL_SQL
        }

    def reader(self, stack: frozenset[str]) -> Callable[[Any], Any]:
        """Build a column reader for the given recursion stack."""

        return lambda relation: self._columns(relation, stack)

    def _columns(self, relation: Any, stack: frozenset[str]) -> Any:
        """Resolve columns for a relation, using compiled model SQL if available."""

        from .declarations import model_sql_path
        from .select_list import RelationColumns, resolve_select_list

        inner: str | None = None
        is_own_ref = relation.kind == "ref" and (
            len(relation.parts) == 1
            or (
                len(relation.parts) == 2
                and self.project_name is not None
                and relation.parts[0].lower() == self.project_name.lower()
            )
        )
        if is_own_ref:
            model = relation.label.lower()
            if model in stack:
                return RelationColumns(reason=f"a ref() cycle through {relation.name}")
            path = model_sql_path(self.files, self.model_paths, relation.label)
            if path is not None:
                compiled = (self.compiled_models or {}).get(path)
                from .validate import lists_columns

                if compiled is None and lists_columns(self.files[path]):
                    inner = "compilation was not possible"
                else:
                    sql = compiled.sql if compiled is not None else self.files[path]
                    resolved = resolve_select_list(
                        sql,
                        dialect=self.dialect,
                        relation_columns=self.reader(stack | {model}),
                    )
                    if resolved.columns is not None:
                        return RelationColumns(
                            sorted(resolved.columns), read_from=resolved.read_from
                        )
                    inner = resolved.reason
            if model in self.changed:
                return RelationColumns(
                    reason=(
                        f"a `*` over {relation}, which this plan changes and whose "
                        f"own columns could not be read ({inner or 'it is removed'})"
                    )
                )
        return self._profiled(relation, inner)

    def _profiled(self, relation: Any, inner: str | None) -> Any:
        from .drafting import _dataset_for_model, dataset_for
        from .select_list import RelationColumns

        cache = self.cache() if self.cache is not None else None
        if relation.kind == "ref":
            dataset = _dataset_for_model(
                cache, relation.name, self.files, self.model_paths
            )
        elif relation.kind == "source":
            dataset = dataset_for(cache, self._source_identifier(relation))
        else:
            dataset = dataset_for(cache, str(relation))
        if dataset is None or not dataset.columns:
            why = f"; its own SELECT list holds {inner}" if inner else ""
            return RelationColumns(
                reason=(
                    f"a `*` over {relation} with no single cached profile{why}; "
                    f"`dex explore profile {relation.name}` would supply one"
                )
            )
        return RelationColumns(
            [column.name for column in dataset.columns],
            read_from=[dataset.identifier],
        )

    def _source_identifier(self, relation: Any) -> str:
        """``schema.identifier`` as the project's YAML names this source table, or
        the bare table name where the YAML does not say so literally."""

        source = relation.parts[0] if len(relation.parts) > 1 else None
        for content in self.schema_sources.values():
            try:
                parsed = yaml.safe_load(content)
            except yaml.YAMLError:
                continue
            entries = parsed.get("sources") if isinstance(parsed, dict) else None
            for entry in entries or []:
                if not isinstance(entry, dict) or entry.get("name") != source:
                    continue
                for table in entry.get("tables") or []:
                    if isinstance(table, dict) and table.get("name") == relation.name:
                        schema = entry.get("schema") or source
                        identifier = table.get("identifier") or relation.name
                        if "{{" in f"{schema}{identifier}":
                            return relation.name
                        return f"{schema}.{identifier}"
        return relation.name


def reserved_column_warnings(edits: list[PlanEdit], dialect: str) -> list[str]:
    """Warn when a schema.yml in this plan puts generic tests on a column whose
    name ``dialect`` reserves, without ``quote: true`` (issue #651).

    dbt writes the column bare into the test's SQL, so the test fails to compile
    on the first build. Both ``models:`` and ``sources:`` tables are read, since
    the case that prompted this was a source column.
    """

    from ..reserved_words import reserved_column_names

    warnings: list[str] = []
    for edit in edits:
        if edit.kind is not EditKind.SCHEMA_YML or edit.new_content is None:
            continue
        try:
            parsed = yaml.safe_load(edit.new_content)
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        # (table entry, how the warning names it): a source table by
        # `source.table`, the way `source()` does.
        tables = [(m, "") for m in parsed.get("models") or []]
        for source in parsed.get("sources") or []:
            if isinstance(source, dict):
                prefix = f"{source.get('name')}."
                tables += [(t, prefix) for t in source.get("tables") or []]
        for table, prefix in tables:
            if not isinstance(table, dict):
                continue
            tested = [
                column["name"]
                for column in table.get("columns") or []
                if isinstance(column, dict)
                and isinstance(column.get("name"), str)
                and (column.get("tests") or column.get("data_tests"))
                and column.get("quote") is not True
            ]
            name = f"{prefix}{table.get('name')}"
            warnings.extend(
                f"{edit.path}: column {column} of {name} is a reserved word in "
                f"{dialect} and has tests but no `quote: true`; dbt writes it "
                "unquoted, so the tests fail to compile"
                for column in reserved_column_names(dialect, tested)
            )
    return warnings


def select_columns(sql: str) -> set[str] | None:
    """The lowercased output column names of a model's outermost SELECT, or
    ``None`` if they cannot be resolved statically.

    Follows a star through this statement's own CTEs and subqueries and no further
    (:mod:`.select_list`): callers refuse on this answer, so it never rests on a
    cached profile. Unresolvable covers a star over a relation, an unaliased macro
    call standing in for a column (indistinguishable from a real column once jinja
    is stripped to a placeholder, and can expand to any number of real columns),
    and anything that fails to parse. An *aliased* macro call (``{{ some_macro(x) }}
    as total``) is resolvable: the alias is the real output name regardless of what
    expression computed it.
    """

    from .select_list import resolve_select_list

    return resolve_select_list(sql).columns


def _plan_id(
    intent: str,
    edits: list[PlanEdit],
    *,
    project_dir: str | Path | None = None,
    edit_target: str = "project",
) -> str:
    payload: dict[str, Any] = {
        "intent": intent,
        "edits": [
            e.model_dump(mode="json", exclude={"changed_entries"}) for e in edits
        ],
    }
    if project_dir is not None:
        norm = str(project_dir).replace("\\", "/")
        if norm.startswith("./"):
            norm = norm[2:]
        payload["project_dir"] = norm or "."
    # Preserve every existing project plan id. The discriminator is needed only
    # for the new axis, where an identical path/content must not collide with a
    # transformation-project proposal.
    if edit_target != "project":
        payload["edit_target"] = edit_target
    canonical = json.dumps(payload, sort_keys=True)
    return "p" + content_hash(canonical)[:10]
