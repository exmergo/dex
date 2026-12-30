"""Rename and removal as one plan: every edit the change needs, or none of them.

`transform references` answers "where is this used" and hands the list to a human
to act on. This is the other half: it turns that same index into the edits, so a
rename is reviewed and applied as a unit instead of being retyped file by file.

**The rule that governs everything here is that dex may only act on a report it
believes.** `references` is allowed to answer "here is what I found, and here is
why I might be missing something", because a person reads that and compensates. A
generated plan cannot: it will be applied, and a plan that propagated a rename to
nine of ten sites leaves a project that compiles, passes review, and is wrong. So
every reason the index gives for doubting itself becomes a refusal here, and each
one names what to fix.

That is deliberately stricter than the delete guard in :mod:`.plans`, which
*warns* on a reference it could not resolve. The difference is whether the caller
can do anything about it. A `{{ ref(var('x')) }}` left dangling by a delete is
unsatisfiable, since no edit makes it resolvable and refusing would only block a
legitimate delete forever. The same reference in the path of a rename is
satisfiable: resolve it by hand, then re-run.

**What dex will not author.** A removal takes out the *definition* and verifies
the reads are gone; it never rewrites a read. `{% if var('using_department') %}`
can be deleted or unguarded and only the caller knows which, and a `{{ var('x') }}`
standing in an expression has no value dex may invent. Those edits come in through
``--edits-file`` and are validated in the same plan, so the change is still atomic
without dex guessing at semantics.
"""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from dataclasses import dataclass, field
from io import StringIO
from typing import TYPE_CHECKING, Any

import yaml

from .. import model_versions as mv
from ..dbt_project import (
    DbtProjectView,
    EditOp,
    jinja_regions,
    mask_yaml_comments,
    node_files,
    node_name,
    path_family,
    physical_column,
    yaml_documents,
)
from ..errors import RequestError
from ..references import BUILT_KINDS, KINDS, ReferenceIndex, column_parse_limit
from .column_scope import ColumnScope, column_scope
from .materialization import materialized
from .plans import EditKind, PlanEdit
from .rewrite import (
    RewriteError,
    SqlRewrite,
    _relation_target,
    jinja_names,
    narrow_quotes,
    removal_start,
    rename_column_in_sql,
    sole_column_removal,
    splice,
    stop_inheriting_column,
    unproject_column_in_sql,
    version_list_removals,
    yaml_blocks,
    yaml_names,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from pathlib import Path

#: Kinds a rename can address. Every kind the index knows except the semantic
#: ones, which are renamed through `semantic update` where their own validation
#: lives.
RENAMEABLE = ("column", "var", "model", "seed", "snapshot", "macro", "source")

#: Kinds a removal can address. The same set: what can be renamed can be removed,
#: and a caller who can express one can express the other.
REMOVABLE = RENAMEABLE

#: The node kinds a `ref()` reaches, which are the ones whose rename moves a file.
_FILE_NODES = ("model", "seed", "snapshot")

#: Which `EditKind` a project-relative path is authored as. Read from the path
#: family the project itself declares, so a project that configures its
#: directories away from dbt's defaults is still placed correctly.
_FAMILY_KINDS = {
    "model": EditKind.MODEL_SQL,
    "macro": EditKind.MACRO_SQL,
    "snapshot": EditKind.SNAPSHOT_SQL,
    "seed": EditKind.SEED_CSV,
    "test": EditKind.TEST_SQL,
    "analysis": EditKind.ANALYSIS_SQL,
}


@dataclass
class Propagation:
    """One rename or removal, resolved into edits and into what it touched.

    ``sites`` counts occurrences per reference form rather than per file, because
    that is the number a caller checks the plan against: it is the same breakdown
    ``transform references`` reported, and the two agreeing is the evidence that
    nothing was dropped between reading and writing.
    """

    kind: str
    old: str
    new: str | None
    intent: str
    edits: list[PlanEdit] = field(default_factory=list)
    sites: dict[str, int] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)
    #: Models nothing in the project reads whose output column changed its name.
    renamed_outputs: list[str] = field(default_factory=list)
    #: Incremental models and snapshots whose built table still has the old column.
    keeps_history: list[str] = field(default_factory=list)


class PropagationRefusedError(RequestError):
    """A change dex will not make partially. Always names what to fix first."""


def propagate(
    view: DbtProjectView,
    project_dir: Path,
    kind: str,
    old: str,
    new: str | None = None,
    *,
    extra_edits: list[PlanEdit] | None = None,
    retirement: bool = False,
    scoped: bool = False,
    source: SourceColumn | None = None,
) -> Propagation:
    """Every edit a rename (``new`` given) or a removal (``new`` omitted) needs.

    Pure: builds edits and writes nothing. The caller stores them as a plan, which
    is what keeps this on the same propose-don't-impose path as hand-authored
    content.

    ``extra_edits`` are the caller's own, and they matter to a removal: dex
    authors the definition removal and refuses while any read survives, so a
    caller who has already decided what each read should become passes those
    edits here and the whole change is checked as one project state. Without them
    the refusal would be unavoidable for every var a project actually reads.

    ``scoped`` is a retirement whose contract says ``scope: authored`` (#1086):
    the reasons the scan is incomplete, and dynamic var reads, are reported by
    the caller rather than refused here. Every literal read the scan did find
    is still refused while it survives.

    ``source`` roots a column rename at the relation that changed instead of at a
    model (#2054): ``old`` is then the bare column. The sources naming that
    relation, the models reading them and everything below follow it.
    """

    if source is not None:
        return _rename_source_column(view, project_dir, old, new or "", source)
    if kind not in (RENAMEABLE if new is not None else REMOVABLE):
        allowed = ", ".join(RENAMEABLE if new is not None else REMOVABLE)
        raise PropagationRefusedError(
            f"dex cannot {'rename' if new else 'remove'} a {kind}. "
            f"Use one of: {allowed}"
            + (
                f". '{kind}' is a kind `transform references` reports on, but "
                "changing one is a semantic-layer edit: use `semantic update`"
                if kind in KINDS
                else ""
            )
        )
    index = ReferenceIndex(view)
    verb = "rename" if new is not None else "remove"
    if not scoped:
        _refuse_incomplete(index, kind, old, verb=verb, retirement=retirement)
    scope = _resolve_target(index, kind, old)
    column = scope.column
    # Compared against the *bare* name for a column, since `old` carries the
    # model that scopes it and `new` never does: `stg_orders.order_id` renamed to
    # `order_id` is a no-op that these two strings do not look equal.
    if new is not None and new == (column if column is not None else old):
        raise PropagationRefusedError(f"'{new}' is already its name; nothing to do")

    builder = _Builder(view, project_dir, index, kind, old, new, scope)
    pins = index.version_pin_limits(builder.in_scope)
    if pins and not scoped:
        raise PropagationRefusedError(
            f"dex cannot promise it found every use of '{old}': {'; '.join(pins)}. "
            "Rewrite each to pin a literal version, then re-run"
        )
    builder.run(allow_nothing=retirement)
    edits = builder.edits() + list(extra_edits or [])
    if retirement:
        _refuse_local_dynamic_reads(view, old, edits, scoped=scoped)
    if new is None:
        _refuse_surviving_reads(view, kind, old, edits)
    else:
        _refuse_surviving_python_readers(view, kind, old, edits)
    verb = "rename" if new is not None else "remove"
    target = f"{kind} {old}" + (f" to {new}" if new else "")
    return Propagation(
        kind=kind,
        old=old,
        new=new,
        intent=f"{verb} {target}",
        edits=edits,
        sites=dict(sorted(builder.sites.items())),
        notes=builder.notes,
    )


@dataclass(frozen=True)
class SourceColumn:
    """The relation a source column was renamed in.

    ``names`` are the ``source.table`` names the project gives it. ``columns``
    answers another source's columns, casefolded, where the caller knows them.
    """

    names: tuple[str, ...]
    columns: Callable[[str], set[str] | None]


class NothingToRenameError(PropagationRefusedError):
    """Nothing the project reads from the relation names the column."""


def _rename_source_column(
    view: DbtProjectView, project_dir: Path, old: str, new: str, source: SourceColumn
) -> Propagation:
    """The edits a column renamed in the warehouse asks of the project.

    The rename has already happened, so an edit left out leaves a model reading
    a column that is gone. What Dex cannot rewrite (a config naming the column, a
    Python model, a computed semantic expression) therefore refuses the whole of it.
    """

    index = ReferenceIndex(view)
    target = _Target(column=old, sources=set(source.names))
    builder = _Builder(
        view, project_dir, index, "column", old, new, target, columns=source.columns
    )
    _refuse_unread_in_scope(index, old, builder.scope)
    pins = index.version_pin_limits(builder.in_scope)
    if pins:
        raise PropagationRefusedError(
            f"dex cannot promise it found every use of '{old}': {'; '.join(pins)}. "
            "Rewrite each to pin a literal version, then re-run"
        )
    builder.run(allow_nothing=True)
    edits = builder.edits()
    if not edits:
        raise NothingToRenameError(
            f"nothing this project reads from {', '.join(source.names)} names '{old}'"
        )
    return Propagation(
        kind="column",
        old=old,
        new=new,
        intent=f"rename source column {old} to {new}",
        edits=edits,
        sites=dict(sorted(builder.sites.items())),
        notes=builder.notes,
        renamed_outputs=builder.final_outputs(),
        keeps_history=builder.keeps_history(),
    )


def _refuse_unread_in_scope(
    index: ReferenceIndex, name: str, scope: ColumnScope
) -> None:
    """Refuse for what Dex could not read, judged only where the column goes: an
    unreadable model in another lineage says nothing about this one."""

    unread_yaml = [path for path in index.unread if path.endswith((".yml", ".yaml"))]
    if unread_yaml:
        raise PropagationRefusedError(
            f"dex cannot promise it found every use of '{name}': YAML could not be "
            f"parsed in {', '.join(unread_yaml)}"
        )
    if scope.unread:
        raise PropagationRefusedError(
            f"Python model(s) {', '.join(sorted(scope.unread))} read the renamed "
            "column's relation, and dex does not rewrite Python models"
        )
    if scope.packaged:
        raise PropagationRefusedError(
            f"installed package model(s) {', '.join(sorted(scope.packaged))} read "
            f"'{name}', and dex does not edit installed packages. Repair those with "
            "`transform repair`, or alias the column back in a model of this project"
        )
    elsewhere = {
        column_parse_limit(path)
        for path in index.column_unread
        if index.reader_of(path) not in scope.nodes
    }
    limits = [limit for limit in dict.fromkeys(index.limits) if limit not in elsewhere]
    unresolved = [
        f"{ref.path}:{ref.line}"
        for kind in ("model", "source")
        for ref in index.indeterminate_for(kind)
        if ref.package is None
    ]
    if unresolved:
        limits.append(
            f"{', '.join(unresolved)} name(s) no literal relation, so any of them "
            "may read it"
        )
    if limits:
        raise PropagationRefusedError(
            f"dex cannot promise it found every use of '{name}': {'; '.join(limits)}"
        )


#: Per kind, the reference forms that are a *read* rather than the declaration.
#: A removal is refused while any of these survives, because dex will not invent
#: what a read should become.
_READING_FORMS = {
    "column": ("select_column", "yaml_column", "yaml_test_column", "semantic_expr"),
    "var": ("var_call",),
    "macro": ("macro_call", "yaml_test_ref"),
    "source": ("source_call", "semantic_model_ref", "yaml_relationship_to"),
}
_NODE_READING_FORMS = (
    "ref_call",
    "semantic_model_ref",
    "yaml_relationship_to",
    "python_ref",
    "python_source",
    "yaml_snapshot_relation",
)


def _project_after_edits(view: DbtProjectView, edits: list[PlanEdit]) -> DbtProjectView:
    """Project state after ``edits``, including Python models from disk.

    ``load()`` leaves ``.py`` out of ``view.files``. Rename/remove guards need
    those files in the overlay so :class:`~..references.ReferenceIndex` can
    honor in-memory deletes and rewrites instead of re-reading the on-disk file.
    """

    from pathlib import Path as _Path

    from ..dbt_project import SourceFile, content_hash

    # An orchestration file is not in the dbt project (#1721): its path is read
    # from the repository root, so a schedule at `models/dex_schedule.yml`
    # beside a dbt project in `analytics/` would otherwise read as a properties
    # file of that project, and a delete of it would drop that project's file.
    edits = [edit for edit in edits if edit.kind is not EditKind.ORCHESTRATION_YML]
    deleted = {edit.path for edit in edits if edit.op is EditOp.DELETE}
    surviving: dict[str, str] = {}
    root = _Path(view.root)
    for model_path in view.model_paths:
        base = root / model_path
        if not base.is_dir():
            continue
        for python in base.rglob("*.py"):
            rel = python.relative_to(root).as_posix()
            if rel in deleted:
                continue
            try:
                surviving[rel] = python.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                continue
    for path, source in view.files.items():
        if path not in deleted:
            surviving[path] = source.content
    for edit in edits:
        if edit.op is EditOp.UPSERT and edit.new_content is not None:
            surviving[edit.path] = edit.new_content
    return view.model_copy(
        update={
            "files": {
                path: SourceFile(
                    path=path, content=content, sha256=content_hash(content)
                )
                for path, content in surviving.items()
            }
        }
    )


def _refuse_surviving_reads(
    view: DbtProjectView, kind: str, name: str, edits: list[PlanEdit]
) -> None:
    """Refuse a removal that would leave a read of the removed thing behind.

    The project *after* this plan is built in memory and re-indexed, exactly as
    the delete guard does, so a caller whose own edits remove the reads is
    accepted and one who removed only the declaration is not. That is what makes
    the removal atomic without dex authoring a read edit it would have to guess
    at.
    """

    after = _project_after_edits(view, edits)
    index = ReferenceIndex(after, scan_packages=False)
    forms = _READING_FORMS.get(kind, _NODE_READING_FORMS)
    kinds = _FILE_NODES if kind in _FILE_NODES else (kind,)
    hits = [
        hit for candidate in kinds for hit in index.references_to(name, candidate)[0]
    ]
    where = sorted(
        f"{hit.path}:{hit.line}"
        for hit in hits
        if hit.form in forms and hit.note != "same_name_elsewhere"
    )
    if not where:
        return
    raise PropagationRefusedError(
        f"removing the {kind} '{name}' would leave {len(where)} read(s) behind: "
        f"{', '.join(where)}. dex removes the declaration and will not rewrite a "
        "read, because only you know what each one should become (drop the "
        "block, unguard it, substitute a value). Author those edits and pass "
        "them with --edits-file, and they will be checked and stored in this "
        "same plan"
    )


#: Appended to the refusals a scoped retirement reports instead (#1086).
_SCOPED_HINT = (
    '. If the scan cannot be finished, add `"scope": "authored"` to the '
    "retirement contract: Dex then checks the outputs and metrics the contract "
    "names and reports reference discovery as unchecked, never as complete"
)


def _refuse_local_dynamic_reads(
    view: DbtProjectView, name: str, edits: list[PlanEdit], *, scoped: bool = False
) -> None:
    """Refuse a retirement while this project may still read the flag (#858).

    Judged on the project *after* the plan, so the repair this names can be made
    in the same payload. A package's dynamic read is outside the owner's scope
    and is reported instead. A read in YAML is checked here too, since the index
    records no var form there.
    """

    from .retirement import yaml_reads

    after = _project_after_edits(view, edits)
    index = ReferenceIndex(after, scan_packages=False)
    dynamic = [f"{ref.path}:{ref.line}" for ref in index.indeterminate_for("var")]
    if dynamic and not scoped:
        raise PropagationRefusedError(
            f"{len(dynamic)} var read(s) in this project name no literal variable, "
            f"so any of them may read '{name}': {', '.join(sorted(dynamic))}. Dex "
            "will not guess. In this payload, rewrite each to name its variable "
            "directly, or remove it, and re-run" + _SCOPED_HINT
        )
    written = yaml_reads({p: s.content for p, s in after.files.items()}, name)
    if written:
        raise PropagationRefusedError(
            f"'{name}' is still read in YAML at {', '.join(written)}. Dex will not "
            "invent what that setting should become: edit it in this payload"
        )


def _refuse_surviving_python_readers(
    view: DbtProjectView, kind: str, name: str, edits: list[PlanEdit]
) -> None:
    """Refuse a rename that would leave a Python reader on the old name.

    dex does not rewrite Python models. A rename that moves the SQL and YAML
    side and leaves ``dbt.ref(...)`` / ``dbt.source(...)`` behind is the partial
    change #657 documents; the caller must update or remove those readers in the
    same plan (``--edits-file``) before the rename can proceed.
    """

    after = _project_after_edits(view, edits)
    index = ReferenceIndex(after, scan_packages=False)
    kinds = _FILE_NODES if kind in _FILE_NODES else (kind,)
    forms = ("python_ref", "python_source")
    hits = [
        hit
        for candidate in kinds
        for hit in index.references_to(name, candidate)[0]
        if hit.form in forms
    ]
    if not hits:
        return
    where = sorted(f"{hit.path}:{hit.line}" for hit in hits)
    raise PropagationRefusedError(
        f"renaming the {kind} '{name}' would leave {len(where)} Python "
        f"reader(s) on the old name: {', '.join(where)}. dex does not rewrite "
        "Python models; update or remove those calls (for example with "
        "--edits-file) and re-run"
    )


def _refuse_incomplete(
    index: ReferenceIndex,
    kind: str,
    name: str,
    *,
    verb: str = "rename",
    retirement: bool = False,
) -> None:
    """Refuse while any reason to doubt the reference report is still standing.

    Each of these is a way the report can be short of complete, and acting on a
    short report is the exact failure this command exists to prevent. They are
    checked before any edit is built so the message is about the project rather
    than about whichever file dex happened to reach first.
    """

    unread_yaml = [path for path in index.unread if path.endswith((".yml", ".yaml"))]
    if unread_yaml:
        raise PropagationRefusedError(
            "dex cannot promise it found every use of "
            f"'{name}': YAML could not be parsed in {', '.join(unread_yaml)}. "
            "Resolve that first, because a partial rewrite can still compile"
            + (_SCOPED_HINT if retirement else "")
        )

    _, query_limits = index.references_to(
        name.rpartition(".")[2] if kind == "column" else name, kind
    )
    limits = list(dict.fromkeys([*index.limits, *query_limits]))
    if retirement and kind == "var":
        # A var read is found by the Jinja scan, which read every one of these
        # files; a column-parse limit bounds only the column reads the
        # retirement checks itself, from compiled SQL, and reports as partial
        # where it cannot (#1172). Every other limit still refuses.
        column = {column_parse_limit(path) for path in index.column_unread}
        limits = [limit for limit in limits if limit not in column]
    if limits:
        action = "a removal" if verb == "remove" else "a rename"
        raise PropagationRefusedError(
            "dex cannot promise it found every use of "
            f"'{name}': {'; '.join(limits)}. Resolve that first, because {action} "
            "applied to most of a project still compiles"
            + (_SCOPED_HINT if retirement else "")
        )

    # A retirement judges these on the post-edit tree and keeps a package's out
    # of its scope, so a repair in the same payload can satisfy it (#858).
    unresolved = [] if retirement else index.indeterminate_for(kind)
    if unresolved:
        where = ", ".join(f"{ref.path}:{ref.line}" for ref in unresolved)
        raise PropagationRefusedError(
            f"{len(unresolved)} reference(s) dex could not resolve statically may "
            f"name '{name}': {where}. Rewrite each one to name its target "
            "directly, then re-run. (The delete guard only warns about these, "
            "because a delete cannot be made satisfiable by editing them; a "
            "rename can.)"
        )

    definitions = index.definitions_of(name, kind)
    packaged = sorted({str(d.package) for d in definitions if d.package})
    local = [d for d in definitions if not d.package]
    if packaged and local and not retirement:
        here = ", ".join(sorted({d.path for d in local}))
        raise PropagationRefusedError(
            f"'{name}' is defined both in this project ({here}) and in "
            f"{', '.join(packaged)}. Changing this project's copy would stop it "
            "shadowing the package's, which would then resolve under the old "
            "name. dex does not edit installed packages, so it will not make "
            "half of this change"
        )


@dataclass
class _Target:
    """What a change is scoped to.

    ``roots`` are the nodes that define the column: the model itself, or the
    files that build the selected versions of a versioned model, whose base
    name is no node (#1126). ``base`` names that versioned model.
    """

    owner: str | None = None
    column: str | None = None
    roots: set[str] = field(default_factory=set)
    base: str | None = None
    notes: list[str] = field(default_factory=list)
    #: The ``source.table`` names of the relation a source column changed in.
    sources: set[str] = field(default_factory=set)


def _resolve_target(index: ReferenceIndex, kind: str, name: str) -> _Target:
    """The node a change is scoped to, and the bare column where there is one.

    A column has to be addressed as ``model.column``. `transform references`
    answers a bare name across the whole project on purpose, because a person
    reading that list can see which hits are theirs. A rewrite cannot: renaming a
    bare ``id`` would rewrite every unrelated ``id`` in the project, and the
    result would compile.

    A versioned model is addressed by its base name, which selects every version
    that has the column, or by a version's label, ``dim_teams.v2.team_label``,
    which selects that one (#1126).
    """

    if kind != "column":
        return _Target()
    if "." not in name:
        owners = sorted(
            {
                reference.owner
                for reference in index.references_to(name, "column")[0]
                if reference.owner
            }
        )
        listed = ", ".join(f"{owner}.{name}" for owner in owners[:8]) or "(none found)"
        raise PropagationRefusedError(
            f"name the model a column belongs to: '{name}' matches a "
            f"column name anywhere in the project, and dex will not rewrite "
            f"every one of them. Try one of: {listed}"
        )
    node, column = index.split_column(name)
    selection = index.version_selection(node)
    if selection is not None:
        return _versioned_target(index, name, node, column, *selection)
    if index.node_kind(node) is None:
        raise PropagationRefusedError(
            f"'{node}' is not a model, seed or snapshot in this project, so dex "
            f"cannot scope '{name}' to its lineage"
        )
    return _Target(owner=node, column=column, roots={node})


def _versioned_target(
    index: ReferenceIndex,
    name: str,
    node: str,
    column: str,
    model: mv.VersionedModel,
    labels: list[str],
) -> _Target:
    """The versions of ``model`` a change to ``column`` applies to.

    A version that neither selects the column in its SQL nor declares it in its
    YAML does not have it, so a change on the base name leaves that version and
    its consumers alone, and a change naming that version is refused.
    """

    if not labels:
        raise PropagationRefusedError(
            f"'{model.base}' has no version '{node.partition('.')[2]}'; its "
            f"versions are {', '.join(model.labels)}"
        )
    built = [label for label in labels if index.version_nodes([label])]
    having = [label for label in built if _version_has(index, model, label, column)]
    if not having:
        which = (
            f"'{labels[0]}' does not have"
            if len(labels) == 1
            else f"no version of '{model.base}' ({', '.join(labels)}) has"
        )
        raise PropagationRefusedError(
            f"{which} a column '{column}': no version file selects it and no "
            f"`versions:` entry declares it, so there is nothing to change for "
            f"'{name}'"
        )
    notes = [
        f"'{label}' has no column '{column}', so it and the models that read it "
        "were left alone"
        for label in labels
        if label not in having
    ]
    return _Target(
        owner=node,
        column=column,
        roots=index.version_nodes(having),
        base=model.base,
        notes=notes,
    )


def _version_has(
    index: ReferenceIndex, model: mv.VersionedModel, label: str, column: str
) -> bool:
    """Whether version ``label`` has ``column``: its file selects it, or the
    entry dbt builds it from declares it."""

    nodes = index.version_nodes([label])
    if any(
        hit.form == "select_column" and index.reader_of(hit.path) in nodes
        for hit in index.references_to(column, "column")[0]
    ):
        return True
    return column in _declared_columns(model, label)


def _declared_columns(model: mv.VersionedModel, label: str) -> list[str]:
    """The columns of the entry dbt builds version ``label`` from."""

    return [
        str(declared.get("name"))
        for variant, entry in mv.entry_variants(model.entry)
        if variant == label
        for declared in entry.get("columns") or []
        if isinstance(declared, dict)
    ]


class _Builder:
    """Walks the project once, collecting per-file rewrites for one change.

    A file is rewritten once with every span it contributes, rather than once per
    occurrence, because an edit is a whole-file proposal and two edits to the same
    path would pin the second against content the first had not written yet.
    """

    def __init__(
        self,
        view: DbtProjectView,
        project_dir: Path,
        index: ReferenceIndex,
        kind: str,
        old: str,
        new: str | None,
        target: _Target,
        *,
        columns: Callable[[str], set[str] | None] = lambda _source: None,
    ) -> None:
        self.view = view
        self.project_dir = project_dir
        self.index = index
        self.kind = kind
        self.old = old
        self.new = new
        self.owner = target.owner
        self.column = target.column
        self.roots = target.roots
        self.base = target.base
        self.sources = target.sources
        self.sites: dict[str, int] = defaultdict(int)
        self.notes: list[str] = list(target.notes)
        self._spans: dict[str, list[tuple[int, int, str]]] = defaultdict(list)
        self._whole: dict[str, str] = {}
        self._moves: list[tuple[str, str]] = []
        self._deletes: list[str] = []
        self._nodes = node_files(view)
        #: The roots and every model, seed or snapshot below them, by the file
        #: stem that builds each (a version by its own file, #1126), since the
        #: rewrite edits files.
        self.lineage = set(self.roots)
        for root in self.roots:
            self.lineage |= {
                index.stem_of(node)
                for node in index.below(root, kinds=BUILT_KINDS).nodes
            }
        # A test, an analysis or a macro is no node, and is a file to edit.
        self.lineage |= index.files_reading(self.lineage)
        #: A column rename goes only where the column does: the models whose SQL
        #: reads it, and the ones whose output, and so whose YAML, carries it.
        self.scope = ColumnScope(edited=self.lineage, carriers=self.lineage)
        if kind == "column" and new is not None and self.column is not None:
            try:
                self.scope = column_scope(
                    view,
                    index,
                    self.column,
                    new,
                    roots=self.roots,
                    sources=self.sources,
                    source_columns=columns,
                )
            except RewriteError as exc:
                raise PropagationRefusedError(str(exc)) from exc
            self.lineage = self.scope.nodes
        #: The versions of any versioned model the change reaches: the ones it
        #: names, and the ones built from a model in its lineage (#1126).
        self.in_scope = {
            label
            for model in index.versions.values()
            for label in model.labels
            if index.version_nodes([label]) & self.scope.carriers
        }
        #: Nested semantic definitions a column rename cannot rewrite, by
        #: ``path:line``, collected across the walk so one refusal names each.
        self._nested_refusals: list[str] = []

    # --- the walk ------------------------------------------------------------

    def run(self, *, allow_nothing: bool = False) -> None:
        self._refuse_macro_arguments()
        if self.sources:
            self._refuse_strings()
        for path in sorted(self.view.files):
            content = self.view.files[path].content
            if path.endswith(".sql"):
                self._sql_file(path, content)
            elif path.endswith((".yml", ".yaml")):
                self._yaml_file(path, content)
            elif path.endswith(".csv"):
                self._seed_file(path, content)
        if self._nested_refusals:
            raise PropagationRefusedError(
                f"'{self.column}' is read by a nested semantic definition dex "
                f"does not rewrite at {', '.join(self._nested_refusals)}. "
                "Update each computed `expr` by hand together with the rename, "
                "and give a metric with no `expr` an explicit one, through "
                "`transform plan`, then re-run"
            )
        if self.kind in _FILE_NODES:
            self._node_file()
        if allow_nothing:
            # A read-only `var('x', true)` has no definition to remove, and the
            # caller's read edits are the whole change.
            return
        if not (self._spans or self._whole or self._moves or self._deletes):
            raise PropagationRefusedError(
                f"'{self.old}' is not used as a {self.kind} anywhere in this "
                "project, so there is nothing to change. Run `transform "
                f"references {self.old}` to see what it is used as"
            )

    def _refuse_macro_arguments(self) -> None:
        """Refuse while a column's name is being handed to a macro as a string.

        The index reports these because a rename leaves them behind. It cannot
        know the macro treats the string as a column rather than as a label, and
        neither can dex: rewriting one that was a label changes what a report
        says, silently and forever. Naming them is the only honest move.
        """

        if self.kind != "column" or self.column is None:
            return
        reached = self.lineage | self.scope.reached
        hits = [
            reference
            for spelling in (sorted(self._spellings()) if self.sources else [self.old])
            for reference in self.index.references_to(spelling, "column")[0]
            if reference.form == "macro_arg_column"
            and self.index.reader_of(reference.path) in reached
        ]
        if not hits:
            return
        where = ", ".join(f"{hit.path}:{hit.line}" for hit in hits)
        raise PropagationRefusedError(
            f"'{self.column}' is passed to a macro as a literal string at "
            f"{where}. dex cannot tell whether the macro uses it as a column or "
            "as a label, and rewriting a label would change what the project "
            "reports without changing what it computes. Update those call sites "
            "by hand, then re-run"
        )

    def _spellings(self) -> set[str]:
        """How this project writes the column: as named, or in any case where the
        name came from the warehouse."""

        column = self.column or ""
        if not self.sources:
            return {column}
        return {column} | self.index.spelled(column, "column")

    def _refuse_strings(self) -> None:
        """Refuse while the column is named where a rename does not reach: a
        ``config()``, a model's YAML ``config:``, a computed semantic expression."""

        where = _named_as_text(
            self.view, self.index, self.column or "", self.scope.nodes
        )
        if where:
            raise PropagationRefusedError(
                f"'{self.column}' is named as text at {', '.join(where)}, which dex "
                "does not rewrite. Update it by hand together with the rename, "
                "through `transform plan`"
            )

    def _nested_refusal(self, path: str, content: str, name: Any) -> None:
        """Record a nested semantic ``expr`` this rename cannot rewrite (#2101).

        A computed ``expr`` naming the column, and a simple metric with no
        ``expr`` whose name is the column, would both be left reading the old
        name by a rename that reported success. They are collected, with their
        lines, and refused together at the end of the walk. One on a model the
        column does not reach names some other model's column, so it is left
        alone, as a bare ``expr`` there is.
        """

        if self.kind != "column" or self.column is None:
            return
        scope = self._version_scope(name.versions)
        if scope == "none":
            return
        if scope is None and not self._owned(name.owner):
            return
        if name.form == "semantic_expr_implicit":
            if not self._matches(name.name, "column"):
                return
            note = (
                f" (metric '{name.name}' has no expr, so it reads the column by name)"
            )
        elif name.form == "semantic_member_shared":
            if not re.search(
                rf"\b{re.escape(self.column)}\b", name.name, re.IGNORECASE
            ):
                return
            note = (
                " (a semantic definition there is shared through a YAML"
                " anchor, or written in a form dex cannot state a name in, so"
                " editing it would rename it wherever it is reused; give that"
                " member an explicit name where it has one, or unshare it,"
                " then re-run)"
            )
        elif not re.search(rf"\b{re.escape(self.column)}\b", name.name, re.IGNORECASE):
            return
        else:
            note = ""
        line = content.count("\n", 0, name.span[0]) + 1
        self._nested_refusals.append(f"{path}:{line}{note}")

    def _refuse_declared_twice(self, path: str, content: str, found: Any) -> None:
        if found.form != "yaml_column":
            return
        new = self._respelled(found.name).casefold()
        if any(
            other.form == "yaml_column"
            and other.owner == found.owner
            and other.version == found.version
            and other.name.casefold() == new
            for other in yaml_names(content, self.index.versions)
        ):
            raise PropagationRefusedError(
                f"{path}: '{found.owner}' already declares a column '{self.new}' "
                f"beside '{found.name}', so renaming one would declare it twice. "
                "Merge the two entries by hand, then re-run"
            )

    # --- per surface ---------------------------------------------------------

    def _sql_file(self, path: str, content: str) -> None:
        node = node_name(path)
        rewritten = content

        if self.kind == "column":
            reader = self.index.reader_of(path)
            if reader in self.lineage:
                rewritten = self._column_sql(path, rewritten, reader)
        else:
            for name in jinja_names(content, node=node):
                if not self._matches(name.name, name.kind):
                    continue
                if self.new is None:
                    continue
                self.sites[name.form] += 1
                span = self._replacement_span(name)
                if span is not None:
                    self._spans[path].append(span)

        if rewritten is not content:
            self._whole[path] = rewritten

    def _column_sql(self, path: str, content: str, node: str) -> str:
        column = self.column or ""
        try:
            if self.new is not None:
                result = SqlRewrite(content=content)
                for written in sorted(self._spellings()):
                    step = rename_column_in_sql(
                        result.content, path, written, self._respelled(written)
                    )
                    step.changed += result.changed
                    result = step
            elif node in self.roots:
                result = unproject_column_in_sql(
                    content, path, column, through_ctes=True
                )
            else:
                # A downstream model reading a removed column is a read the caller
                # has to decide about, not one dex removes. `_refuse_reads` names
                # them; here there is simply nothing to author.
                return content
        except RewriteError as exc:
            raise PropagationRefusedError(str(exc)) from exc
        if result.star and result.changed == 0:
            self.notes.append(
                f"{path}: projects `select *`, so it carries the column through "
                "under its new name with no edit"
            )
            return content
        self.sites["select_column"] += result.changed
        return result.content

    def _column_scope(self, found: Any, *, defining: bool = False) -> str:
        """Whether a YAML column entry is ``all``, ``partial``, or ``none`` in scope."""

        if found.versions is not None:
            if defining and (self.base is None or found.owner != self.base):
                return "none"
            return self._version_scope(found.versions) or "none"
        return "all" if self._owned(found.owner, defining=defining) else "none"

    def _refuse_shared_column(
        self,
        path: str,
        group: list[Any],
        scopes: list[tuple[Any, str]],
    ) -> None:
        owners = sorted(
            {item.version or item.owner for item in group if item.version or item.owner}
        )
        if len(owners) <= 1:
            return
        outside = sorted(
            {
                item.version or item.owner
                for item, sc in scopes
                if sc != "all" and (item.version or item.owner)
            }
        )
        if not outside:
            return
        raise PropagationRefusedError(
            f"{path}: column '{group[0].name}' is shared by {', '.join(owners)} "
            f"through a YAML alias or merge key, so editing it would also "
            f"change {', '.join(outside)} outside this change. Make this edit by hand"
        )

    def _yaml_file(self, path: str, content: str) -> None:
        if self.new is None:
            self._yaml_removal(path, content)
            return
        matched = []
        column_groups: dict[tuple[int, int], list[Any]] = {}
        for name in yaml_names(content, self.index.versions):
            if name.form in (
                "semantic_expr_computed",
                "semantic_expr_implicit",
                "semantic_member_shared",
            ):
                self._nested_refusal(path, content, name)
                continue
            if not self._matches(name.name, name.kind):
                continue
            matched.append(name)
            if name.kind == "column":
                column_groups.setdefault(name.span, []).append(name)
        seen_column_spans: set[tuple[int, int]] = set()
        for name in matched:
            if name.kind == "column":
                if name.span in seen_column_spans:
                    continue
                seen_column_spans.add(name.span)
                group = column_groups[name.span]
                scopes = [(item, self._column_scope(item)) for item in group]
                if all(sc == "none" for _, sc in scopes):
                    continue
                self._refuse_shared_column(path, group, scopes)
                owners = {
                    item.version or item.owner
                    for item in group
                    if item.version or item.owner
                }
                if len(owners) <= 1 and scopes[0][1] == "partial":
                    self._partial(path, content, group[0])
                    continue
                for item in group:
                    self._refuse_declared_twice(path, content, item)
            span = self._replacement_span(name, content)
            if span is not None and span in self._spans[path]:
                continue
            self.sites[name.form] += 1
            if span is not None:
                self._spans[path].append(span)
        if self.kind == "var":
            masked = mask_yaml_comments(content)
            for name in jinja_names(masked):
                if not self._matches(name.name, name.kind):
                    continue
                self.sites[name.form] += 1
                span = self._replacement_span(name)
                if span is not None:
                    self._spans[path].append(span)

    def _yaml_removal(self, path: str, content: str) -> None:
        sole: list[tuple[tuple[int, int, str], tuple[int, int, str]]] = []
        matched = [
            block
            for block in yaml_blocks(content, versions=True)
            if self._matches(block.name, block.kind)
        ]
        column_groups: dict[tuple[int, int], list[Any]] = {}
        for block in matched:
            if block.kind == "column":
                column_groups.setdefault(block.span, []).append(block)
        seen_column_spans: set[tuple[int, int]] = set()
        for block in matched:
            if block.kind == "column":
                if block.span in seen_column_spans:
                    continue
                seen_column_spans.add(block.span)
                group = column_groups[block.span]
                scopes = [
                    (item, self._column_scope(item, defining=True)) for item in group
                ]
                if all(sc == "none" for _, sc in scopes):
                    continue
                self._refuse_shared_column(path, group, scopes)
                owners = {
                    item.version or item.owner
                    for item in group
                    if item.version or item.owner
                }
                if len(owners) <= 1 and block.versions is not None:
                    scope = scopes[0][1]
                    if scope == "partial":
                        self._partial(path, content, block)
                        continue
                    if block.version is None and self.base is not None:
                        for form, span in version_list_removals(
                            content, self.base, block.name
                        ):
                            self.sites[form] += 1
                            self._spans[path].append(span)
            self.sites[block.form] += 1
            start = removal_start(content, block)
            emptied = None
            if block.kind == "column":
                try:
                    emptied = sole_column_removal(content, block.span, start)
                except RewriteError as exc:
                    raise PropagationRefusedError(f"{path}: {exc}") from exc
            removal = (start, block.span[1], "")
            self._spans[path].append(removal)
            if emptied:
                sole.append((removal, emptied))
        # Only now is it known whether something else lands in such a list: a
        # version that stops inheriting a column can add an `include` to it.
        spans = self._spans.get(path, [])
        for removal, emptied in sole:
            start, end = emptied[:2]
            if not any(s != removal and start <= s[0] <= end for s in spans):
                spans[spans.index(removal)] = emptied

    def _version_scope(self, versions: list[str] | None) -> str | None:
        """How much of a versioned model's YAML entry the change reaches.

        ``None`` where the occurrence belongs to no versioned model; ``"all"``
        where every version it applies to is in scope, ``"none"`` where none is,
        and ``"partial"`` where it is shared with a version that is not (#1126).
        """

        if versions is None:
            return None
        reached = set(versions) & self.in_scope
        if not reached:
            return "none"
        return "all" if reached == set(versions) else "partial"

    def _partial(self, path: str, content: str, found: Any) -> None:
        """An occurrence shared by versions in and out of the change's scope.

        A top-level column entry stays for the versions the change does not
        reach, and each version it does reach stops inheriting it, declaring its
        own entry under the new name for a rename. The name in an ``include``
        or ``exclude`` list goes with that edit. A test the versions share is
        refused, since dex cannot split one test into two, and so is a rename on
        a version that runs the shared entry's tests beside its own entry (#2100).
        """

        if found.form in ("yaml_version_include", "yaml_version_exclude"):
            return
        reached = sorted(set(found.versions) & self.in_scope)
        others = sorted(set(found.versions) - self.in_scope)
        line = content.count("\n", 0, found.span[0]) + 1
        if found.form != "yaml_column" or found.version is not None:
            what = {
                "yaml_declaration_column": "declaration",
                "semantic_expr": "semantic definition",
            }.get(found.form, "test")
            raise PropagationRefusedError(
                f"{path}:{line} names '{found.name}' for {', '.join(found.versions)}, "
                f"and this change reaches only {', '.join(reached)}. dex will not "
                f"split one {what} between versions: give each version its own "
                f"{what}s, or change the column on every version, and re-run"
            )
        copied_from = None
        if self.new is not None:
            for label in reached:
                self._refuse_second_entry(f"{path}:{line}", found, label, others)
            copied_from = self._with_related_fields_renamed(content)
        for label in reached:
            try:
                spans = stop_inheriting_column(
                    content,
                    found.owner,
                    label,
                    found.name,
                    self.new,
                    copied_from=copied_from,
                )
            except RewriteError as exc:
                raise PropagationRefusedError(str(exc)) from exc
            self._spans[path].extend(spans)
        self.sites[found.form] += 1
        verb = (
            f"declares its own '{self.new}', copied from it"
            if self.new is not None
            else "no longer has it"
        )
        self.notes.append(
            f"{path}:{line}: the top-level column '{found.name}' is shared with "
            f"{', '.join(others)}, so it was kept; {', '.join(reached)} now "
            f"{'excludes' if len(reached) == 1 else 'exclude'} it and {verb}"
        )

    def _refuse_second_entry(
        self, where: str, found: Any, label: str, others: list[str]
    ) -> None:
        """Refuse a rename that would give version ``label`` a copy of the shared
        entry beside an entry it already has under the old or the new name.

        An entry the version writes itself under the new name always refuses, since
        dbt keeps one of the two (#2119). A new name it only inherits is judged
        where no other version takes the shared entry as its own, which is where
        the entry would otherwise be renamed in place.
        """

        model = self.index.versions[found.owner]
        takers = mv.column_versions(model.entry, found.name)
        if label not in takers:
            raise PropagationRefusedError(
                f"{where}: '{label}' has its own entry for '{found.name}' and also "
                f"runs the tests of the top-level one, which {', '.join(others)} "
                "still uses. dex will not merge the two: take "
                f"'{found.name}' out of the columns '{label}' includes, write the "
                "tests it needs in its own entry, and re-run"
            )
        if set(others) & set(takers):
            item = dict(mv.version_items(model.entry))[label]
            declared = [str(own["name"]) for own in mv.own_columns(item)]
        else:
            declared = _declared_columns(model, label)
        new = self._respelled(found.name).casefold()
        if any(name.casefold() == new for name in declared):
            raise PropagationRefusedError(
                f"{where}: '{label}' already declares a column '{self.new}' beside "
                f"'{found.name}', so renaming one would declare it twice. Take "
                f"'{self.new}' out of the columns '{label}' includes or declares, "
                "and re-run"
            )

    def _with_related_fields_renamed(self, content: str) -> str:
        """``content`` with the ``field:`` of each relationship test renamed where
        the column it names is the one this rename changes, as it is in place."""

        return splice(
            content,
            [
                span
                for name in yaml_names(content, self.index.versions)
                if name.form == "yaml_test_column"
                and name.relation is not None
                and self._matches(name.name, name.kind)
                and self._reaches(name)
                and (span := self._replacement_span(name, content)) is not None
            ],
        )

    def _reaches(self, name: Any) -> bool:
        """Whether the whole of a YAML column occurrence is in the change's scope."""

        scope = self._version_scope(name.versions)
        return self._owned(name.owner) if scope is None else scope == "all"

    def _seed_file(self, path: str, content: str) -> None:
        """A seed's header row, and never a row below it.

        Data never enters a plan diff for the same reason it never enters agent
        context. The header names columns, so it is the one line of a seed a
        rename may touch.
        """

        if self.kind != "column" or node_name(path) not in self.roots:
            return
        header = next(csv.reader(StringIO(content)), [])
        if self.column not in header:
            return
        offset = content.split("\n", 1)[0].find(self.column)
        if offset < 0:
            return
        self.sites["seed_header"] += 1
        replacement = "" if self.new is None else self.new
        self._spans[path].append((offset, offset + len(self.column), replacement))
        if self.new is None:
            self.notes.append(
                f"{path}: the header cell was cleared but the column's data was "
                "left in place; edit the rows yourself if they should go too"
            )

    def _node_file(self) -> None:
        """Moving or deleting the file a node is named after.

        dbt names a node after its file, so renaming one is a delete plus a create
        with the same content. The referrer rewrites are already collected by the
        jinja and YAML walks above, which is what makes the whole rename one plan.
        """

        for path in sorted(self._nodes):
            if node_name(path) != self.old:
                continue
            if self.index.node_kind(self.old) != self.kind:
                continue
            if self.new is None:
                self._deletes.append(path)
                self.sites["definition"] += 1
                continue
            suffix = path.rsplit("/", 1)[-1].split(".", 1)[-1]
            prefix = path.rsplit("/", 1)[0] if "/" in path else ""
            moved = (
                f"{prefix}/{self.new}.{suffix}" if prefix else f"{self.new}.{suffix}"
            )
            self._moves.append((path, moved))
            self.sites["definition"] += 1

    # --- helpers -------------------------------------------------------------

    def _matches(self, name: str, kind: str) -> bool:
        if kind == "model":
            kind = self.index.node_kind(name) or "model"
        if kind != self.kind:
            return False
        if self.kind == "column":
            if self.sources:
                # The warehouse's spelling and the project's can differ in case.
                return name.casefold() == (self.column or "").casefold()
            return name == self.column
        return name == self.old

    def _respelled(self, written: str) -> str:
        """The new name in the case the project writes the old one in."""

        new = self.new or ""
        if not self.sources or written == self.column:
            return new
        return new.lower() if written.islower() else new.upper()

    def keeps_history(self) -> list[str]:
        """The carriers dbt adds to rather than rebuilds."""

        files = {path: source.content for path, source in self.view.files.items()}
        return sorted(
            node_name(path)
            for path in self._nodes
            if node_name(path) in self.scope.carriers
            and path.endswith(".sql")
            and (
                path_family(self.project_dir, path, self.view) == "snapshot"
                or materialized(files, path, node_name(path)) == "incremental"
            )
        )

    def final_outputs(self) -> list[str]:
        """The carriers nothing in this project reads. A test, an analysis or a
        macro is named by its path, and has no output of its own."""

        return sorted(
            node
            for node in self.scope.carriers - self.sources
            if not node.endswith(".sql")
            and not self.index.below(
                self.index.node_id(node), depth=1, kinds=BUILT_KINDS
            ).nodes
            and not self.index.files_reading({node})
        )

    def _owned(self, owner: str | None, *, defining: bool = False) -> bool:
        """Whether an occurrence owned by ``owner`` is inside the change's scope.

        A YAML entry with no owner dex could read is left alone rather than
        assumed to be in scope: a documented column dex cannot attribute is
        exactly the case where a wrong guess renames somebody else's column.
        """

        if self.kind != "column":
            return True
        if owner is None:
            return False
        return owner in self.roots if defining else owner in self.scope.carriers

    def _replacement_span(
        self, name: Any, content: str | None = None
    ) -> tuple[int, int, str] | None:
        """Where the new text goes for one occurrence, or ``None`` for a no-op."""

        if self.new is None:
            return None
        span = name.span
        if content is not None:
            span = narrow_quotes(content, span)
        replacement = self.new
        if self.kind == "column":
            if getattr(name, "keep", None):
                # A column's entity or dimension with no name of its own keeps
                # the column's old name explicitly, so what names the member,
                # such as `agg_time_dimension`, still names it (#2101).
                return name.keep
            replacement = self._respelled(name.name)
            if getattr(name, "implicit", None):
                # A semantic member named after its column keeps its name, which
                # metrics and filters read, and states the column instead.
                at, before = name.implicit
                # Dumped in a list, so that a name YAML would not read back as a
                # string, such as `yes`, is quoted.
                dumped = yaml.safe_dump(
                    [replacement],
                    default_flow_style=True,
                    allow_unicode=True,
                    width=float("inf"),
                )
                return at, at, before + dumped.strip()[1:-1]
        if self.kind == "source":
            # A source is named in two halves and either half can change. A
            # `source()` call spells them separately and gets the matching half; a
            # YAML `to:` or a semantic `model:` spells the whole thing and gets
            # the whole thing.
            new_source, _, new_table = self.new.partition(".")
            if not new_table:
                raise PropagationRefusedError(
                    f"name a source as `source_name.table_name`: '{self.new}' "
                    f"names only one half of it (renaming from '{self.old}')"
                )
            halves = {"source_call_namespace": new_source, "source_call": new_table}
            replacement = halves.get(getattr(name, "form", ""), self.new)
        return (span[0], span[1], replacement)

    # --- output --------------------------------------------------------------

    def edits(self) -> list[PlanEdit]:
        """The collected rewrites as one edit per path.

        Span rewrites and whole-file rewrites are folded together here: a column
        rename touches a model's SQL through the parse tree (whole file) and its
        `schema.yml` through spans, and both have to arrive as one edit per path
        or the second would be pinned against content the first had not written.
        """

        whole: dict[str, str] = dict(self._whole)
        built: list[PlanEdit] = []

        for path, spans in sorted(self._spans.items()):
            base = whole.pop(path, self.view.files[path].content)
            if spans:
                base = splice(base, spans)
            if base != self.view.files[path].content:
                built.append(self._edit(path, base))
        for path, content in sorted(whole.items()):
            if content != self.view.files[path].content:
                built.append(self._edit(path, content))
        for old_path, new_path in self._moves:
            built.append(
                PlanEdit(path=old_path, op=EditOp.DELETE, kind=self._kind_for(old_path))
            )
            moved = self.view.files[old_path].content
            for edit in built:
                if edit.path == old_path and edit.new_content is not None:
                    moved = edit.new_content
            built.append(self._edit(new_path, moved))
        built.extend(
            PlanEdit(path=path, op=EditOp.DELETE, kind=self._kind_for(path))
            for path in self._deletes
        )
        # A moved file's own rewrite rides on the create, never on the delete.
        return [
            edit
            for edit in built
            if not (
                edit.op is EditOp.UPSERT
                and any(edit.path == old for old, _new in self._moves)
            )
        ]

    def _edit(self, path: str, content: str) -> PlanEdit:
        return PlanEdit(path=path, new_content=content, kind=self._kind_for(path))

    def _kind_for(self, path: str) -> EditKind:
        if path in ("dbt_project.yml", "dbt_project.yaml"):
            return EditKind.PROJECT_YML
        if path in ("packages.yml", "dependencies.yml"):
            return EditKind.PACKAGES_YML
        family = path_family(self.project_dir, path, self.view)
        if path.endswith((".yml", ".yaml")):
            return (
                EditKind.SEMANTIC_YML
                if _is_semantic(self.view.files[path].content)
                else EditKind.SCHEMA_YML
            )
        return _FAMILY_KINDS.get(family or "model", EditKind.MODEL_SQL)


#: Settings whose text never names a column, so the word in one means nothing.
_LABELS = frozenset(
    {"meta", "tags", "alias", "schema", "database", "group", "materialized", "docs"}
)
_LABEL_ARGUMENT = re.compile(
    r"""\b(?:tags|alias|schema|database|group|materialized)\s*=\s*"""
    r"""(?:\[[^\]]*\]|'[^']*'|"[^"]*")"""
)


def _named_as_text(
    view: DbtProjectView, index: ReferenceIndex, column: str, nodes: set[str]
) -> list[str]:
    """``path:line`` of every place in ``nodes`` that names ``column`` as text."""

    quoted = re.compile(
        rf"""'[^']*\b{re.escape(column)}\b[^']*'|"[^"]*\b{re.escape(column)}\b[^"]*\"""",
        re.IGNORECASE,
    )
    word = re.compile(rf"\b{re.escape(column)}\b", re.IGNORECASE)
    found: list[str] = []

    def values(value: Any) -> list[str]:
        if isinstance(value, dict):
            return [
                v for k, item in value.items() if k not in _LABELS for v in values(item)
            ]
        if isinstance(value, list):
            return [v for item in value for v in values(item)]
        return [str(value)]

    for path, source in sorted(view.files.items()):
        if path.endswith(".sql") and index.reader_of(path) in nodes:
            found.extend(
                f"{path}:{region.line} (config)"
                for region in jinja_regions(source.content)[0]
                if any(call.callee == "config" for call in region.calls)
                and quoted.search(_LABEL_ARGUMENT.sub("", region.body))
            )
    for parsed, path in yaml_documents(view):
        for key in ("models", "snapshots", "seeds"):
            for entry in _dicts(parsed.get(key)):
                settings = [entry, *_dicts(entry.get("versions"))]
                if not _names_node(entry, nodes):
                    continue
                if any(
                    word.search(value)
                    for item in settings
                    for value in values(item.get("config") or {})
                ):
                    found.append(f"{path} (config of {entry.get('name')})")
        for entry in _dicts(parsed.get("semantic_models")):
            target = _relation_target(entry.get("model"))
            if target is None or target.casefold() not in {n.casefold() for n in nodes}:
                continue
            found.extend(
                f"{path} (expr of {item.get('name')})"
                for role in ("entities", "dimensions", "measures")
                for item in _dicts(entry.get(role))
                if physical_column(item) is None and word.search(str(item.get("expr")))
            )
    return found


def _names_node(entry: dict[str, Any], nodes: set[str]) -> bool:
    name = str(entry.get("name") or "")
    return name in nodes or any(
        str(item.get("defined_in") or f"{name}_v{item.get('v')}") in nodes
        for item in _dicts(entry.get("versions"))
    )


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [v for v in value if isinstance(v, dict)] if isinstance(value, list) else []


def _is_semantic(content: str) -> bool:
    """Whether a YAML file declares semantic models or metrics.

    Read from the content rather than the filename, because dbt puts no
    constraint on where either lives and projects genuinely mix them.
    """

    return "semantic_models:" in content or content.lstrip().startswith("metrics:")
