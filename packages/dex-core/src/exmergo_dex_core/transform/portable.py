"""A stored plan as a document a second process can carry, check, and apply.

The plan store is right for one process holding one project: ``plan()`` writes
``.dex/plans/<id>.json`` and ``apply()`` reads it back from the same store. A host
that authors where the model runs and applies offline in a disposable checkout has
neither the store nor the original working tree, and its only route today is to
read that private JSON file, whose schema is not a contract and which carries no
way to tell a valid plan from an edited one.

This module is that contract. :func:`plan_document` turns a stored plan into a
:class:`PortablePlan`: every edit's operation, kind, preimage hash, content hash,
content, and classification, plus a digest over the whole thing.
:func:`apply_document` writes one into a checkout that has never seen the plan
store, re-checking the content against the digest first.

**What the digest is, and what it is not.** It proves a document is internally
consistent: recompute every content hash from the content carried, recompute the
digest from those, and a byte changed anywhere fails. It is not a signature, and
it cannot be: anything that can rewrite the content can rewrite the digest beside
it. The host closes that gap by carrying the digest across the boundary through a
channel it trusts and passing it as ``expect_digest``, which is the one place
authenticity can live, because only the host knows which channel that is. Saying
so here rather than implying otherwise is deliberate: a digest presented as
tamper-proof is worse than no digest, since it invites a host to skip the pinning
that actually does the work.

**What the digest deliberately excludes.** Not ``created_at``, because a plan id
is already content-addressed and two identical changes authored an hour apart are
the same change. Not ``engine_version``, because an engine upgrade must not
invalidate a digest a host pinned before it. Not the classification, because that
is derived, and a later engine that reads a hook it used to miss would otherwise
change the digest of a plan whose bytes never moved.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any

from pydantic import BaseModel, Field

from .. import __version__
from ..edits import ApplyResult, Edit, EditOp, SemanticEditTarget, content_hash
from .classify import ArtifactClassification, classify_content
from .plans import (
    EditKind,
    PlanEdit,
    PlanError,
    SchemaEntryChanges,
    TransformPlan,
    contained_key,
)

#: Bumped when the document's own shape changes in a way a reader must notice.
#: A reader that does not recognize a version refuses rather than reading the
#: fields it does recognize, because a plan half-understood is a plan applied
#: wrong.
PLAN_DOCUMENT_SCHEMA_VERSION = 1


class PlanDocumentError(PlanError):
    """A plan document could not be read, or does not describe itself."""


class PlanDigestMismatchError(PlanDocumentError):
    """The document's content does not match the digest it carries or was pinned to.

    Carries both digests so a caller can log the pair without re-deriving either.
    """

    def __init__(
        self, message: str, *, expected: str | None = None, found: str | None = None
    ):
        super().__init__(message)
        self.expected = expected
        self.found = found


class PortableEdit(BaseModel):
    """One edit, complete enough to apply somewhere else.

    ``old_content_hash`` is the preimage the plan was authored against, already
    pinned at plan time; ``None`` means the path did not exist, which is how a
    create is expressed and is a fact the target checkout is checked against too.
    ``new_content_hash`` is new here: without it a document carries content no
    digest covers, which is exactly the hole a host had to work around before
    this existed.
    """

    path: str
    op: EditOp = EditOp.UPSERT
    kind: EditKind
    old_content_hash: str | None = None
    new_content_hash: str | None = None
    new_content: str | None = None
    classification: ArtifactClassification | None = None
    changed_entries: SchemaEntryChanges | None = None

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

    def as_edit(self) -> PlanEdit:
        """The engine-side edit this document describes."""

        return PlanEdit(
            path=self.path,
            new_content=self.new_content,
            old_content_hash=self.old_content_hash,
            op=self.op,
            kind=self.kind,
            changed_entries=self.changed_entries,
        )


class PortablePlan(BaseModel):
    """A stored plan, complete, self-describing, and checkable.

    ``project_dir`` travels because a plan's paths are relative to the project,
    not the repository root, and a checkout that puts the project somewhere else
    is a different checkout of a different source state. It is a declaration the
    applying side checks against its own layout rather than an instruction to
    write there. It uses forward slashes, like every edit path, so one plan has
    one digest whichever platform exported it; a backslash in a document written
    before that is read as a separator when the document is applied.
    """

    schema_version: int = PLAN_DOCUMENT_SCHEMA_VERSION
    plan_id: str
    intent: str
    created_at: str
    project_dir: str
    edit_target: str = "project"
    engine_version: str = ""
    edits: list[PortableEdit] = Field(default_factory=list)
    digest: str = ""
    #: The retirement contract (#858), absent from a plan that has none.
    retirement: dict[str, Any] | None = None
    #: The toggle contract (#1113), absent from a plan that has none.
    toggle: dict[str, Any] | None = None
    #: The schedule derivation the plan records (#1825), absent from a plan
    #: that derived none: the reference the next plan reads once a checkout
    #: with a plan store applies the document.
    orchestration: dict[str, Any] | None = None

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

    def data(self) -> dict[str, Any]:
        return self.model_dump(mode="json")


def _canonical(plan: PortablePlan) -> str:
    """The bytes the digest is taken over.

    Sorted by path and reduced to the fields that decide what lands on disk, so
    two exports of one plan from two checkouts are byte-identical and a
    field added to the document later does not move an existing digest.
    """

    payload = {
        "schema_version": plan.schema_version,
        "plan_id": plan.plan_id,
        "intent": plan.intent,
        "project_dir": plan.project_dir,
        "edit_target": plan.edit_target,
        "edits": [
            {
                "path": edit.path,
                "op": edit.op.value,
                "kind": edit.kind.value,
                "old_content_hash": edit.old_content_hash,
                "new_content_hash": edit.new_content_hash,
                **(
                    {"changed_entries": edit.changed_entries.model_dump(mode="json")}
                    if edit.changed_entries is not None
                    else {}
                ),
            }
            for edit in sorted(plan.edits, key=lambda e: e.path)
        ],
    }
    # Only where present, so every plan without a contract keeps its digest. A
    # contract decides what the edits are checked against, so changing it must
    # not pass as the plan a caller pinned (#858).
    if plan.retirement is not None:
        payload["retirement"] = plan.retirement
    if plan.toggle is not None:
        payload["toggle"] = plan.toggle
    # The reference the next plan splices against: a changed record would
    # read a generated entry as a hand edit, or a hand edit as generated.
    if plan.orchestration is not None:
        payload["orchestration"] = plan.orchestration
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    )


def _read_document(
    document: PortablePlan | dict[str, Any] | str | bytes,
) -> PortablePlan:
    """The document as a fresh :class:`PortablePlan`, its shape the only check."""

    if isinstance(document, PortablePlan):
        return document.model_copy(deep=True)
    try:
        return (
            PortablePlan.model_validate_json(document)
            if isinstance(document, (str, bytes))
            else PortablePlan.model_validate(document)
        )
    except Exception as exc:
        raise PlanDocumentError(f"not a readable plan document: {exc}") from exc


def plan_digest(plan: PortablePlan | dict[str, Any] | str | bytes) -> str:
    """``sha256:<hex>`` over the plan's canonical form.

    Takes the same four forms as :func:`verify_plan_document` and runs none of its
    checks, so a caller can digest a document it has not verified yet.
    """

    if not isinstance(plan, PortablePlan):
        plan = _read_document(plan)
    return "sha256:" + hashlib.sha256(_canonical(plan).encode("utf-8")).hexdigest()


def plan_document(
    stored: TransformPlan,
    *,
    read_existing: Callable[[str], str | None] | None = None,
) -> PortablePlan:
    """Turn a stored plan into a portable document.

    ``read_existing`` lets a delete be classified from the file it removes;
    without it a delete classifies as ``absent``, which is honest rather than
    silent. Nothing here touches a warehouse, a store, or a subprocess.
    """

    edits: list[PortableEdit] = []
    for edit in stored.edits:
        existing = None
        if edit.op is EditOp.DELETE and read_existing is not None:
            existing = read_existing(edit.path)
        classification = (
            classify_content(existing, path=edit.path, basis="existing_content")
            if edit.op is EditOp.DELETE
            else classify_content(edit.new_content, path=edit.path)
        )
        edits.append(
            PortableEdit(
                path=edit.path,
                op=edit.op,
                kind=edit.kind,
                old_content_hash=edit.old_content_hash,
                new_content_hash=(
                    content_hash(edit.new_content)
                    if edit.new_content is not None
                    else None
                ),
                new_content=edit.new_content,
                classification=classification,
                changed_entries=edit.changed_entries,
            )
        )

    plan = PortablePlan(
        plan_id=stored.plan_id,
        intent=stored.intent,
        created_at=stored.created_at,
        project_dir=stored.project_dir,
        edit_target=stored.edit_target,
        engine_version=__version__,
        edits=edits,
        retirement=stored.retirement,
        toggle=stored.toggle,
        orchestration=stored.orchestration,
    )
    plan.digest = plan_digest(plan)
    return plan


def verify_plan_document(
    document: PortablePlan | dict[str, Any] | str | bytes,
    *,
    expect_digest: str | None = None,
) -> PortablePlan:
    """Parse and check a plan document. Returns it; raises rather than warning.

    Four checks, in the order a reader should think about them: the schema
    version is one this engine understands, every edit's content hashes to the
    hash it carries, the digest recomputes, and the digest is the one the caller
    pinned. The third catches an edit made without care; only the fourth catches
    an edit made with care, which is why a host that skips ``expect_digest`` has
    integrity and not authenticity.

    Pydantic is the only parser reached here. No YAML, no jinja, no SQL, no dbt.
    """

    plan = _read_document(document)

    if plan.schema_version != PLAN_DOCUMENT_SCHEMA_VERSION:
        raise PlanDocumentError(
            f"plan document schema_version {plan.schema_version} is not the "
            f"{PLAN_DOCUMENT_SCHEMA_VERSION} this engine reads; upgrade or "
            "downgrade exmergo-dex-core to the version that wrote it"
        )

    for edit in plan.edits:
        if edit.op is EditOp.DELETE:
            if edit.new_content is not None or edit.new_content_hash is not None:
                raise PlanDocumentError(
                    f"'{edit.path}' is a delete and must carry no content"
                )
            continue
        if edit.new_content is None:
            raise PlanDocumentError(
                f"'{edit.path}' is an upsert and carries no content"
            )
        found = content_hash(edit.new_content)
        if edit.new_content_hash != found:
            raise PlanDigestMismatchError(
                f"'{edit.path}' content does not match its recorded hash: the "
                "document was changed after it was authored",
                expected=edit.new_content_hash,
                found=found,
            )

    recomputed = plan_digest(plan)
    if plan.digest != recomputed:
        raise PlanDigestMismatchError(
            "plan digest does not match the document it covers: the document was "
            "changed after it was authored",
            expected=plan.digest,
            found=recomputed,
        )
    if expect_digest is not None and expect_digest != recomputed:
        raise PlanDigestMismatchError(
            f"plan digest {recomputed} is not the {expect_digest} this caller "
            "pinned: this is a different plan",
            expected=expect_digest,
            found=recomputed,
        )
    return plan


def _contained_project(repo_root: Path | str, declared: str) -> Path:
    """The project directory ``declared`` names, refused outside the repository.

    The value comes from the document or its caller, and every edit path is then
    held to it, so it has to be held to the repository first. Symlinks are
    resolved for the comparison: a link inside the repository that points out of
    it is outside.

    A document exported on Windows before `project_dir` was recorded with
    forward slashes carries `wh\\dbt`, which POSIX reads as one directory name.
    Its digest covers that spelling, so the backslash is normalized only here,
    where the path is joined, the same rule `contained_key` applies to edits.
    """

    relative = declared.replace("\\", "/")
    project = Path(repo_root) / relative
    if (
        PurePosixPath(relative).is_absolute()
        or PureWindowsPath(relative).drive
        or not project.resolve().is_relative_to(Path(repo_root).resolve())
    ):
        raise PlanDocumentError(
            f"the plan's project directory '{declared}' is not inside this "
            "repository; a plan document applies only to a project within it"
        )
    return project


def apply_document(
    document: PortablePlan | dict[str, Any] | str | bytes,
    repo_root: Path | str = ".",
    *,
    expect_digest: str | None = None,
    confirmed: bool = False,
    project_dir: str | None = None,
    semantic_layer: SemanticEditTarget | None = None,
    orchestration: Any = None,
) -> tuple[PortablePlan, ApplyResult]:
    """Apply a plan document in this checkout. Verifies before it writes.

    ``project_dir`` overrides the document's own, for a checkout that lays the
    project out differently; omitting it uses what the document declares. Either
    has to name a directory inside ``repo_root``.

    Containment and kind placement are re-checked against *this* checkout's
    declared surface rather than trusted from the document, for the same reason
    the preimage hashes are re-checked: the document is an artifact that crossed a
    boundary, and what it was validated against is not what it is being written
    into. Both are hard refusals; ``confirmed`` is the handshake for a human edit
    somebody can look at and accept, and nobody accepts a write outside the
    surface the project itself declares.

    The only repository-controlled content read on this path is ``dbt_project.yml``,
    parsed with YAML's non-constructing loader to learn where files may live.
    Nothing is templated, no SQL is parsed, no dbt runs, no package is installed,
    and no socket is opened.
    """

    from ..dbt_project import load, write_edits
    from .plans import assert_kind_placement, refuse_orchestration_in_dbt_paths

    plan = verify_plan_document(document, expect_digest=expect_digest)
    project = _contained_project(repo_root, project_dir or plan.project_dir)
    edits: list[Edit] = [edit.as_edit() for edit in plan.edits]

    if plan.edit_target == "orchestration" or any(
        edit.kind is EditKind.ORCHESTRATION_EJECT for edit in plan.edits
    ):
        # An eject's surface is the files the stored plan named under the
        # orchestration project the planning checkout read (#1751); a plan
        # document carries no orchestration target to re-check them against.
        raise PlanDocumentError(
            "this plan ejects an orchestration project; apply it with `dex "
            "transform apply <plan-id>` in the checkout that made it"
        )
    if plan.edit_target == "semantic":
        if semantic_layer is None:
            raise PlanDocumentError(
                "this plan targets a semantic layer, but the configured layer "
                "does not provide a semantic-document write surface"
            )
        surface = list(semantic_layer.semantic_editing_surface())
        for edit in edits:
            contained_key(edit.path, surface)
        return plan, semantic_layer.write_semantic_edits(edits, confirmed=confirmed)

    if not (project / "dbt_project.yml").is_file():
        raise PlanDocumentError(
            f"no dbt project at '{project}': this plan was authored against "
            f"'{plan.project_dir}' and this checkout does not have it"
        )
    # The source files alone: no placement or overlap check reads the compiled
    # manifest, so a corrupt one refuses nothing here.
    view = load(project, read_manifest=False)
    from ..dbt_project import path_family
    from .orchestration_edits import dbt_conflicts, write_with_orchestration

    # An orchestration file is held to this checkout's dbt paths, which it may
    # not overlap, rather than placed by them (#1721).
    refuse_orchestration_in_dbt_paths(edits, edits, orchestration, project, view)
    for portable in plan.edits:
        if portable.kind is EditKind.ORCHESTRATION_YML:
            # Contained by this checkout's orchestration surface instead, as
            # the writer re-checks it; never placed by dbt's path families.
            continue
        assert_kind_placement(
            portable.as_edit(), path_family(project, portable.path, view), view
        )
    return plan, write_with_orchestration(
        edits,
        orchestration,
        confirmed=confirmed,
        write_rest=lambda rest: write_edits(rest, project, confirmed=confirmed),
        rest_conflicts=lambda rest: dbt_conflicts(rest, project),
    )
