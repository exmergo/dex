"""Native semantic-document authoring: whole documents in, a reviewable plan out.

Its own module rather than a branch inside :mod:`.commands`, for the reason
``transform references`` is one: a vendor whose semantic layer is its own source
(:data:`..config.SEMANTIC_SOURCE_FACTORIES`) authors documents, not SQL, so this
route owes nothing to the dialect engine or to dbt. Importing `.commands` would
pull the whole dbt authoring surface and sqlglot with it, which an install
carrying only the vendor's own reader does not have, and the one command that
install exists to run would be unreachable.

The edits payload reader lives here for the same reason and is imported back by
`.commands`: turning ``{"edits": [...]}`` into plan edits parses nothing.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import sys
from typing import TYPE_CHECKING, Any

from .. import envelope as env
from ..edits import EditOp, SemanticEditTarget
from ..errors import DexError
from ..results import to_envelope
from ..storage import readable_cache
from . import plans as plans_mod
from .plans import EditKind, PlanEdit
from .results import PlanResult

if TYPE_CHECKING:
    from ..engine import DexEngine

#: The authoring modes every semantic surface offers, native or dbt. Declared
#: here rather than read off the dbt authoring table: the two surfaces happen to
#: agree today, and a native route that silently followed the dbt one's modes
#: would change shape the next time that table did.
MODES = ("define", "update", "plan")


def semantic_native(
    engine: DexEngine,
    vendor: str,
    intent: str,
    edits: list[PlanEdit],
    *,
    mode: str,
    declarations: list[Any] | None = None,
) -> PlanResult:
    """Author the configured vendor's native documents without involving dbt.

    ``vendor`` is the one the caller named, as ``semantic <vendor>`` spells it,
    and it has to be the configured one. Validation belongs to the layer, so
    nothing here knows what any vendor's documents look like.

    ``declarations`` (#927) are rendered into the definitions they name by the
    layer's own :class:`~..semantic_source.SemanticDerivationSource`, in
    ``annotate`` mode, before the layer validates the result: each names a model
    the payload's edits or the layer already define, and the declaration wins
    field by field. A layer that does not implement the hook refuses them, so a
    declaration is never dropped while the plan reads as declared.
    """

    if mode not in MODES:
        raise ValueError(f"unknown semantic {vendor} mode '{mode}'")
    require_configured_vendor(engine, vendor)
    annotated_notes: list[str] = []
    if declarations is not None:
        edits, annotated_notes = _annotate(engine, vendor, edits, declarations)
        if not edits:
            raise ValueError(
                f"semantic {vendor} {mode}: the documents already state every "
                "declared fact, so there is nothing to plan"
            )
    if not edits:
        raise ValueError(
            f"semantic {vendor} {mode} needs content: pass --edits-file <path|-> "
            "with whole configured documents"
        )
    wrong = [e.path for e in edits if e.kind is not EditKind.SEMANTIC_DOCUMENT]
    if wrong:
        raise ValueError(
            f"semantic {vendor} {mode} takes only semantic_document edits; got "
            "other kinds for: " + ", ".join(wrong)
        )
    deleted = [e.path for e in edits if e.op is EditOp.DELETE]
    if deleted:
        raise ValueError(
            f"semantic {vendor} {mode} authors content and does not delete: "
            + ", ".join(deleted)
        )

    layer = engine.semantic_catalog_source()
    if not isinstance(layer, SemanticEditTarget):
        raise ValueError(_unsupported(vendor))

    validation = layer.validate_semantic_edits(
        edits, mode, cache=readable_cache(engine.store)
    )
    _refuse_malformed_annotations(edits)
    repo_root = engine.require_repo_root("storing a native semantic plan")
    stored, diffs, plan_warnings = plans_mod.plan(
        intent,
        edits,
        repo_root=repo_root,
        store=engine.require_full_store("storing a native semantic plan"),
        semantic_layer=layer,
        edit_target="semantic",
    )
    return PlanResult(
        plan_id=stored.plan_id,
        intent=stored.intent,
        paths=[edit.path for edit in stored.edits],
        plan_path=engine.require_full_store("locating a plan").plan_locator(
            stored.plan_id
        ),
        diffs=diffs,
        notes=[*annotated_notes, *validation.notes],
        warnings=[*plan_warnings, *validation.warnings],
        defined=validation.defined,
        updated=validation.updated,
        # Omitted rather than empty, so a layer that never reports one keeps the
        # envelope it had.
        unchanged=validation.unchanged or None,
    )


def _refuse_malformed_annotations(edits: list[PlanEdit]) -> None:
    """Refuse an edit whose metric metadata holds a limit Dex could not read
    (#2055): stored, it would only ever verify as unreadable."""

    import yaml

    from ..metric_annotations import annotation_problems

    problems: list[str] = []
    for edit in edits:
        # The layer validated the document already, with its own reader.
        # Read as that reader does: JSON's `1e-06` is a number, YAML's is text.
        text = edit.new_content or ""
        with contextlib.suppress(yaml.YAMLError, ValueError):
            document = (
                json.loads(text)
                if edit.path.endswith(".json")
                else yaml.safe_load(text)
            )
            problems += [
                f"{edit.path}: {problem}" for problem in annotation_problems(document)
            ]
    if problems:
        raise ValueError(
            "a metric's `dex` metadata is malformed, so no plan was stored: "
            + "; ".join(problems)
        )


def _annotate(
    engine: DexEngine, vendor: str, edits: list[PlanEdit], entries: list[Any]
) -> tuple[list[PlanEdit], list[str]]:
    """``edits`` with each declaration rendered into the document it names.

    Refuses, storing nothing, when the layer cannot carry declarations or a
    declaration names a model no document defines.
    """

    from ..semantic_declarations import declared_shape, parse_declarations
    from ..semantic_source import (
        SemanticDeclaration,
        SemanticDerivationRequest,
        SemanticDerivationSource,
    )

    layer = engine.semantic_catalog_source()
    if not isinstance(layer, SemanticDerivationSource) or not isinstance(
        layer, SemanticEditTarget
    ):
        raise ValueError(
            f"`semantic {vendor}` does not take declarations yet: the {vendor} "
            "layer does not implement the derivation hook "
            "(SemanticDerivationSource), so a declaration would be dropped while "
            "the plan reads as declared. Author the facts in the documents "
            "themselves, or pass only edits"
        )
    parsed = parse_declarations(entries)
    if not parsed:
        return edits, []
    with_history = [d.model for d in parsed if d.history is not None]
    if with_history:
        raise ValueError(
            f"`semantic {vendor}` does not take a `history` declaration "
            f"({', '.join(with_history)}): a temporal contract is verified against "
            "a dbt snapshot, and no native layer can carry or check one. Declare it "
            "on the dbt model through `transform plan`, or leave it out"
        )
    documents = {
        path: entry.content for path, entry in layer.semantic_edit_view().files.items()
    }
    for edit in edits:
        if edit.new_content is not None:
            documents[edit.path] = edit.new_content
    surface = getattr(layer, "declaration_models", None)
    if callable(surface):
        from .native_population_parent import refuse_population_parents

        refuse_population_parents(parsed, surface(documents), engine)

    result = layer.derive_semantic(
        SemanticDerivationRequest(
            mode="annotate",
            declarations=tuple(
                SemanticDeclaration(model=d.model, declared=declared_shape(d))
                for d in parsed
            ),
            documents=documents,
            cache=readable_cache(engine.store),
            connector=engine.connector or engine.config.connector,
        )
    )
    refused = [
        f"{name}: {definition.reason or definition.status}"
        for name, definition in result.definitions.items()
        if definition.status in ("failed", "unsupported")
    ]
    if refused:
        raise ValueError(
            f"declarations the {vendor} layer cannot carry, so no plan was stored: "
            + "; ".join(refused)
            + ". A declaration on this route annotates a model the payload or the "
            "layer already defines"
        )
    by_path = {e.path: e for e in result.edits}
    merged = [by_path.pop(e.path, e) for e in edits] + list(by_path.values())
    notes: list[str] = []
    for name, definition in result.definitions.items():
        if definition.not_carried:
            listed = "; ".join(f"{k} ({v})" for k, v in definition.not_carried.items())
            notes.append(f"{name}: declared but not carried: {listed}")
        notes.extend(f"{name}: {note}" for note in definition.notes)
    return merged, notes


def require_configured_vendor(engine: DexEngine, vendor: str) -> None:
    """Refuse ``semantic <vendor>`` unless ``vendor`` is the configured one.

    Read off the configuration alone, so the refusal comes before the edits
    payload or any semantic document is read: a repository has one semantic
    layer, and authoring another vendor's documents into it is a mistake to name
    rather than a plan to validate.
    """

    configured = configured_vendor(engine)
    if vendor == configured:
        return
    if configured in _authoring_vendors():
        raise ValueError(
            f"`semantic {vendor}` authors a {vendor} semantic layer, and this "
            f"repository's `semantic.vendor` is '{configured}': use "
            f"`semantic {configured}`, or configure `semantic.vendor: {vendor}` "
            "if the layer has moved"
        )
    raise ValueError(
        f"`semantic {vendor}` authors a {vendor} semantic layer, and "
        + _unsupported(configured)
    )


def configured_vendor(engine: DexEngine) -> str:
    # The vendor, not the source's class: the caller configured a vendor name
    # and that is the line they would edit. Already defaulted and lowercased by
    # `SemanticConfig`, so nothing here restates which vendor is the default.
    return engine.config.semantic.vendor


def _authoring_vendors() -> tuple[str, ...]:
    # Read per call rather than imported by value, so the table is the one
    # source of the list a refusal names.
    from .. import config

    return config.SEMANTIC_DOCUMENT_AUTHORING


def _unsupported(vendor: str) -> str:
    supported = ", ".join(_authoring_vendors()) or "none"
    return (
        f"the configured '{vendor}' semantic layer does not support native "
        "semantic-document authoring; `semantic.vendor` values that do: " + supported
    )


def cmd_semantic_native(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    vendor = args.subcommand
    try:
        # Before the payload, so a mismatch is refused without reading a file.
        require_configured_vendor(engine, vendor)
        bridged = _bridge_source(args)
        if bridged is not None:
            return _cmd_bridge(args, engine, vendor, bridged)
        edits, declarations = payload_from_file(
            getattr(args, "edits_file", None),
            default_kind=EditKind.SEMANTIC_DOCUMENT,
        )
        result = semantic_native(
            engine,
            vendor,
            getattr(args, "argument", None) or "",
            edits,
            mode=args.mode,
            declarations=declarations,
        )
        return to_envelope(result, hints=plan_hint(result))
    except (DexError, ValueError) as exc:
        return env.error_for(exc)


def _bridge_source(args: argparse.Namespace) -> str | None:
    """The files a bridge flag names (the flags are the bridge table's)."""

    from .semantic_bridge import BRIDGES

    return next(
        (
            value
            for bridge in BRIDGES.values()
            if (value := getattr(args, bridge.dest, None))
        ),
        None,
    )


def _cmd_bridge(
    args: argparse.Namespace, engine: DexEngine, vendor: str, source: str
) -> env.Envelope:
    """The bridge (#1260): the configured layer proposed from another format."""

    from .semantic_bridge import BRIDGES, BridgeError, semantic_bridge

    if getattr(args, "edits_file", None):
        return env.error_for(
            ValueError(
                "--edits-file and the bridge flag both supply the documents: pass "
                "one. The bridge writes the whole converted document"
            )
        )
    options = {
        dest: getattr(args, dest)
        for bridge in BRIDGES.values()
        for _, dest, _ in bridge.options
        if hasattr(args, dest)
    }
    try:
        result = semantic_bridge(
            engine,
            vendor,
            args.mode or "plan",
            getattr(args, "argument", None) or "",
            source,
            **options,
        )
    except BridgeError as exc:
        return env.error_for(exc, data={"bridge": exc.bridge})
    except (DexError, ValueError) as exc:
        return env.error_for(exc)
    return to_envelope(result, hints=plan_hint(result))


def plan_hint(result: PlanResult) -> dict[str, str]:
    """The plan envelope's `next`: what to compare, repair or apply, in order."""

    bridge = getattr(result, "bridge", None)
    if bridge is not None and not result.plan_id:
        # A proposal only: nothing is stored, so there is nothing to apply.
        return {"next": bridge.get("next") or "adopt the output path, then run again"}
    companion = (getattr(result, "semantic_proposal", None) or {}).get("plan_id")
    if companion:
        # Named both explicitly: a bare `transform apply` takes the latest
        # unapplied plan, which is the companion, and would leave the mart.
        step = (
            f"review the diffs, then `transform apply {result.plan_id}` and "
            f"`transform apply {companion}` (the derived semantic models)"
        )
    else:
        step = f"review the diffs, then `transform apply {result.plan_id}`"
    offer = getattr(result, "refactor_comparison_offer", None) or {}
    if offer.get("per_model"):
        # The comparison comes first in the sentence because it has to come
        # first in the sequence: once applied, the tree no longer holds the
        # baseline and the plan cannot be compared (#1049).
        commands = " and ".join(f"`{m['command']}`" for m in offer["per_model"][:3])
        lead = (
            "to check the proposal returns what the kept branch returns, run"
            if getattr(result, "retirement", None)
            else "if this change should keep the existing results, run"
        )
        step = f"{lead} {commands} before applying; {step}"
        blocked = sorted(
            {
                b["model"]
                for m in offer["per_model"]
                for b in m.get("blocked_inputs") or []
            }
        )
        failed_packages = sorted(
            {
                b["model"]
                for m in offer["per_model"]
                for b in m.get("blocked_inputs") or []
                if b.get("repair")
            }
        )
        if blocked and not offer.get("mixed_with_repair"):
            # The comparison cannot run until its baseline builds (#1114); a
            # failed package model's repair is drafted by one command naming
            # every such model, since the overrides share dbt_project.yml (#1229).
            how = (
                f" (`dex transform repair {' '.join(failed_packages)}` drafts it)"
                if failed_packages
                else ""
            )
            step = (
                f"the baseline does not build ({', '.join(blocked)}): repair it in "
                f"its own plan{how}, apply and build that plan (`--cold-deps` "
                "where a package owns the node), and leave this plan unapplied; "
                "then " + step
            )
        elif offer.get("mixed_with_repair"):
            step = (
                "this plan carries a repair of "
                + ", ".join(offer["mixed_with_repair"])
                + " beside the rewrite, so it cannot be compared: plan the repair "
                "on its own, apply and build it, then plan the rewrite again and "
                "compare that plan before applying"
            )
    return {"next": step}


def edits_from_payload(
    edits_file: str | None, default_kind: EditKind | None = None
) -> list[PlanEdit]:
    """Read the agent-authored edits payload (a file path, or ``-`` for stdin).

    For the commands that take edits and nothing else. A payload carrying
    ``declarations`` is refused here rather than read for its edits alone, because
    a declaration dropped without a word is a model that reads as declared and is
    not.
    """

    edits, declarations = payload_from_file(edits_file, default_kind)
    if declarations is not None:
        raise ValueError(
            "this command does not take declarations; pass them to `transform "
            "plan` or `semantic define|update|plan` instead"
        )
    return edits


def removal_payload(edits_file: str | None) -> tuple[list[PlanEdit], Any]:
    """``transform remove``'s payload: its edits and its raw ``retirement``.

    The one reader of that key (#858). Every other command refuses it through
    :func:`payload_from_file` rather than dropping it, because a contract nobody
    read is a change that looks checked and was not.
    """

    edits, declarations, retirement, toggle = _payload_parts(edits_file, None)
    if declarations is not None:
        raise ValueError(
            "this command does not take declarations; pass them to `transform "
            "plan` or `semantic define|update|plan` instead"
        )
    if toggle is not None:
        raise ValueError(_TOGGLE_ONLY_ON_PLAN)
    return edits, retirement


#: A live toggle keeps both behaviors, so its contract rides on the one command
#: that plans an edit without removing anything (#1113).
_TOGGLE_ONLY_ON_PLAN = (
    "only `transform plan` takes a toggle contract; this command would drop it "
    "unread. A flag being removed takes a `retirement` contract on `transform "
    "remove var` instead"
)


def plan_payload(
    edits_file: str | None,
) -> tuple[list[PlanEdit], list[Any] | None, Any]:
    """``transform plan``'s payload: its edits, raw ``declarations`` and raw
    ``toggle`` (#1113). The one reader of ``toggle``; every other command refuses
    it through :func:`payload_from_file`, as ``retirement`` is refused."""

    edits, declarations, retirement, toggle = _payload_parts(edits_file, None)
    if retirement is not None:
        raise ValueError(
            "only `transform remove var` takes a retirement contract; this command "
            "would drop it unread. A flag that stays live takes a `toggle` contract"
        )
    return edits, declarations, toggle


def payload_from_file(
    edits_file: str | None, default_kind: EditKind | None = None
) -> tuple[list[PlanEdit], list[Any] | None]:
    """Read the payload once, returning its edits and its raw ``declarations``.

    Shape: ``{"edits": [{"path": ..., "kind": ..., "op": ..., "content": ...},
    ...], "declarations": [...]}``. ``op`` defaults to ``"upsert"`` (create or
    update): those carry ``content``. An ``op`` of ``"delete"`` removes the file
    and carries no ``content``. ``kind`` may be omitted when the command implies it
    (semantic define/update). ``edits`` may be omitted when ``declarations`` is
    present, since declaring an existing model is a change on its own.

    One read for both keys, because ``-`` is stdin and stdin can be read once.
    ``declarations`` comes back unvalidated (``None`` when the key is absent);
    :mod:`.declarations` is what knows its shape.
    """

    edits, declarations, retirement, toggle = _payload_parts(edits_file, default_kind)
    if retirement is not None:
        raise ValueError(
            "only `transform remove var` takes a retirement contract; this command "
            "would drop it unread"
        )
    if toggle is not None:
        raise ValueError(_TOGGLE_ONLY_ON_PLAN)
    return edits, declarations


def _payload_parts(
    edits_file: str | None, default_kind: EditKind | None
) -> tuple[list[PlanEdit], list[Any] | None, Any, Any]:
    """The one read of a payload, stdin included, split into its four keys."""

    if edits_file is None:
        return [], None, None, None
    raw = sys.stdin.read() if edits_file == "-" else read_payload_file(edits_file)
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"edits payload is not valid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError('edits payload must be {"edits": [...]}')
    declarations = payload.get("declarations")
    if payload.get("retirement") is not None and payload.get("toggle") is not None:
        raise ValueError(
            "a payload carries a retirement or a toggle contract, not both: a "
            "retirement removes the flag and keeps one behavior, a toggle keeps the "
            "flag and both behaviors"
        )
    entries = payload.get("edits")
    if entries is None and (
        declarations is not None or payload.get("retirement") is not None
    ):
        entries = []
    if not isinstance(entries, list):
        raise ValueError('edits payload must be {"edits": [...]}')

    edits: list[PlanEdit] = []
    for i, entry in enumerate(entries):
        if not isinstance(entry, dict) or "path" not in entry:
            raise ValueError(f"edits[{i}] needs at least a path")
        try:
            op = EditOp(entry.get("op") or EditOp.UPSERT.value)
        except ValueError as exc:
            raise ValueError(
                f"edits[{i}] has an unknown op '{entry.get('op')}': one of "
                + ", ".join(o.value for o in EditOp)
            ) from exc
        kind = entry.get("kind") or default_kind
        if kind is None:
            raise ValueError(
                f"edits[{i}] needs a kind: one of "
                + ", ".join(k.value for k in EditKind)
            )
        has_content = "content" in entry
        if op is EditOp.UPSERT and not has_content:
            raise ValueError(f"edits[{i}] is an upsert and needs content")
        if op is EditOp.DELETE and has_content:
            raise ValueError(f"edits[{i}] is a delete and must not carry content")
        # The file an orchestration edit was written against (#1735): planning
        # refuses the edit where the file has changed since, rather than pinning
        # the newer file and showing its changes reverted in the diff.
        base = entry.get("base_sha256")
        if base is not None and (
            EditKind(kind) is not EditKind.ORCHESTRATION_YML
            or not isinstance(base, str)
        ):
            raise ValueError(
                f"edits[{i}] carries base_sha256, which only an orchestration_yml "
                "edit takes, as the sha256 of the bytes of the file it was "
                "written against"
            )
        edits.append(
            PlanEdit(
                path=entry["path"],
                kind=EditKind(kind),
                op=op,
                new_content=entry.get("content"),
                old_content_hash=base,
            )
        )
    return edits, declarations, payload.get("retirement"), payload.get("toggle")


def read_payload_file(path: str) -> str:
    """Read a payload file, refusing a missing path as a request error.

    Shared with `.commands`'s definitions reader: both take the same
    ``<path|->`` argument and owe the caller the same message when the path is
    wrong, and neither is a SQL concern.
    """

    from pathlib import Path

    p = Path(path)
    if not p.is_file():
        raise ValueError(f"edits file not found: {path}")
    return p.read_text(encoding="utf-8")
