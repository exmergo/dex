"""Which of a build's findings the plan introduced, and which were there before (#1230).

A ``--verify`` build of a real project reports every finding on every model it
swept, and most of them predate the change under review. An agent reading the
list sees one new high-severity finding among dozens of inherited ones and,
reasonably, dismisses the whole list as inherited. The defect the plan caused
then ships looking like a success.

This module keeps the two apart. Each finding is classified as one of:

* ``introduced``: the plan's doing, as far as the evidence goes. Either the
  model is one the plan created (a new model has no history to inherit), or the
  last sweep recorded before the plan was applied looked at the same model, ran
  the same class of check, and did not report it.
* ``existing``: not the plan's doing. Either that earlier sweep reported the same
  finding, or the model is outside everything the plan's edits can reach in the
  manifest's lineage, so nothing the plan changed is upstream of it.
* ``unattributed``: neither could be shown. No sweep before the plan looked at
  the model, or one did and suppressed that class of check.

``basis`` says which rule decided, so a reader can weigh ``existing`` by lineage
differently from ``existing`` by baseline.

The baseline is a short history of sweeps written beside the build's own
artifacts (:data:`HISTORY`), one entry per ``--verify`` build: the target, when
it ran, the models it judged, the finding classes it suppressed, and one
fingerprint per finding. A fingerprint names the check and where it fired
(axis, code, model, column, join), never a count or a value, so it survives the
counts moving and carries nothing the envelope would withhold.

Nothing here changes a status. Reading or writing the history is best effort:
a history that cannot be read is no baseline, never an error.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import Collection, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any

from ..manifest_paths import patch_file, posix
from .global_edits import ATTRIBUTION_UNBOUNDED_KINDS

#: The sweep history, written beside ``dex_previous_build.json``.
HISTORY = "dex_verify_history.json"

#: How many sweeps the history keeps. A plan is normally applied within a few
#: builds of the sweep before it; the cap keeps the file small.
MAX_SWEEPS = 10

INTRODUCED = "introduced"
UNATTRIBUTED = "unattributed"
EXISTING = "existing"

#: Reading order: what the plan did, what nothing can place, what was there.
ORDER = {INTRODUCED: 0, UNATTRIBUTED: 1, EXISTING: 2}

#: The suppression keys (``data.verification.suppressed``) that stand for each
#: finding axis. A baseline that suppressed one of them did not look, so its
#: silence on that axis is not evidence the finding is new.
_AXIS_CLASSES: dict[str, frozenset[str]] = {
    "build": frozenset({"build_status", "column_contract"}),
    "row_population": frozenset({"row_population"}),
    "join_contract": frozenset({"join_contract"}),
    "grain": frozenset({"grain"}),
    "model_versions": frozenset({"model_versions"}),
    "retirement": frozenset({"retirement"}),
    "toggle": frozenset({"toggle"}),
    # Read per code below: one axis, several classes, and a sweep routinely
    # suppresses some of them ("nothing declares a unit") while running others.
    "declaration": frozenset(
        {
            "range",
            "unit",
            "date_format",
            "additivity",
            "population",
            "parent_population",
            "temporal",
            "freshness",
            "not_future",
        }
    ),
}

#: The suppression keys that stand for each declared-fact finding, by code or
#: code prefix. ``population_delta`` is never named in ``suppressed`` (#1228),
#: so a baseline that swept the model ran it.
_CODE_CLASSES: tuple[tuple[str, frozenset[str]], ...] = (
    ("range_out_of_bounds", frozenset({"range"})),
    ("unit_out_of_range", frozenset({"unit"})),
    ("date_format_mismatch", frozenset({"date_format"})),
    ("additivity_contradicted", frozenset({"additivity"})),
    ("population_contradicted", frozenset({"population"})),
    ("population_delta", frozenset()),
    ("parent_population_", frozenset({"parent_population"})),
    ("temporal_", frozenset({"temporal"})),
    ("no_entity_comparable", frozenset({"temporal"})),
    ("policy_missing", frozenset({"temporal"})),
    ("freshness_exceeded", frozenset({"freshness"})),
    ("deadline_missed", frozenset({"freshness"})),
    ("future_values", frozenset({"not_future"})),
)


def _classes(axis: str, code: str) -> frozenset[str] | None:
    """The suppression keys a finding's check runs under, or ``None`` when
    unknown (which never counts as having run)."""

    if axis == "declaration":
        for prefix, classes in _CODE_CLASSES:
            if code.startswith(prefix):
                return classes
    return _AXIS_CLASSES.get(axis)


#: Edit kinds whose own path is a node's file.
_NODE_KINDS = frozenset({"model_sql", "snapshot_sql", "seed_csv", "test_sql"})


def _value(finding: Any, key: str) -> Any:
    if isinstance(finding, Mapping):
        return finding.get(key)
    return getattr(finding, key, None)


def fingerprint(finding: Any) -> str:
    """Where a finding fired and which check raised it, with no count or value.

    The join label is part of it, so two joins on one model that both orphan
    rows stay two findings.
    """

    data = _value(finding, "data") or {}
    join = data.get("join") if isinstance(data, Mapping) else None
    return "|".join(
        str(part or "")
        for part in (
            _value(finding, "axis"),
            _value(finding, "code"),
            _value(finding, "identifier"),
            _value(finding, "column"),
            join if isinstance(join, str) else None,
        )
    )


# --- the history ---------------------------------------------------------------


@dataclass(frozen=True)
class Baseline:
    """The last sweep recorded before the plan was applied."""

    recorded_at: str
    invocation_id: str | None
    scope: frozenset[str]
    suppressed: frozenset[str]
    fingerprints: frozenset[str]
    #: ``axis|model|join`` keys of checks the baseline left ``unchecked`` on one
    #: model (a join it could not probe, a column contract it could not read),
    #: which a model-wide suppression does not name.
    unchecked: frozenset[str] = frozenset()
    #: False for a sweep recorded before per-model coverage was: its silence
    #: on a model then proves nothing, so nothing is `introduced` by it.
    coverage_known: bool = True
    #: Findings that sweep reported as acknowledged (#646), so not among
    #: ``fingerprints``: there before the plan, unless their share moved since.
    acknowledged: frozenset[str] = frozenset()

    def describe(self) -> dict[str, Any]:
        return {
            "recorded_at": self.recorded_at,
            "invocation_id": self.invocation_id,
            "models_swept": len(self.scope),
            "findings": len(self.fingerprints),
        }


def _read(directory: Path) -> list[dict[str, Any]]:
    try:
        document = json.loads((directory / HISTORY).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    sweeps = document.get("sweeps") if isinstance(document, dict) else None
    return [s for s in sweeps or [] if isinstance(s, dict)]


def record_sweep(
    directory: Path | None,
    target: str,
    *,
    scope: Iterable[str],
    suppressed: Iterable[str],
    fingerprints: Iterable[str],
    unchecked: Iterable[str] = (),
    acknowledged: Iterable[str] = (),
    invocation_id: str | None = None,
    plan_id: str | None = None,
    document_digest: str | None = None,
    now: datetime | None = None,
) -> None:
    """Append one sweep to the history, keeping the latest :data:`MAX_SWEEPS`.

    Written atomically, so a reader never sees half a file. Never raises.
    """

    if directory is None:
        return
    try:
        directory.mkdir(parents=True, exist_ok=True)
        entry = {
            "target": target,
            "recorded_at": (now or datetime.now(UTC)).isoformat(),
            "invocation_id": invocation_id,
            # The plan a `--for-plan` build answered for: that plan never takes
            # its own sweep as its baseline, applied or not.
            "plan_id": plan_id,
            **({"document_digest": document_digest} if document_digest else {}),
            "scope": sorted(set(scope)),
            "suppressed": sorted(set(suppressed)),
            "fingerprints": sorted(set(fingerprints)),
            "unchecked": sorted(set(unchecked)),
            "acknowledged": sorted(set(acknowledged)),
        }
        sweeps = [*_read(directory), entry][-MAX_SWEEPS:]
        body = json.dumps({"schema_version": 1, "sweeps": sweeps}, indent=1)
        with tempfile.NamedTemporaryFile(
            "w", encoding="utf-8", dir=directory, delete=False, suffix=".tmp"
        ) as handle:
            handle.write(body)
        Path(handle.name).replace(directory / HISTORY)
    except (OSError, TypeError, ValueError):
        return


#: The verification record lists whose ``unchecked`` records leave one model's
#: check unrun, and the finding axis each stands for.
_RECORD_AXES = (
    ("join_coverage", "join_contract"),
    ("parent_population", "declaration"),
    ("temporal_contracts", "declaration"),
    ("freshness", "declaration"),
    ("not_future", "declaration"),
    ("population_delta", "declaration"),
)


def _not_future_key(column: Any) -> str:
    """What stands for one column's ``not_future`` where a join's label would."""

    return f"not_future:{str(column or '').lower()}"


def unchecked_keys(verification: Mapping[str, Any]) -> list[str]:
    """``axis|model|join`` for every per-model check a sweep left unchecked.

    ``verification`` is a sweep's payload. A join record keys on its join, so
    another join on the same model that was measured still counts as checked,
    and a ``not_future`` record on its column, for the same reason; the other
    records key on the model.
    """

    keys: list[str] = []
    for kind, axis in _RECORD_AXES:
        for record in verification.get(kind) or []:
            if not isinstance(record, Mapping) or record.get("status") != "unchecked":
                continue
            join = record.get("join") if kind == "join_coverage" else None
            if kind == "not_future":
                join = _not_future_key(record.get("column"))
            keys.append(f"{axis}|{record.get('model') or ''}|{join or ''}")
    keys.extend(
        f"range|{item['model']}|{item['column'].lower()}"
        for item in verification.get("unchecked_ranges") or []
    )
    contract = verification.get("column_contract") or {}
    keys.extend(
        f"build|{item.get('model') or ''}|"
        for item in contract.get("unchecked") or []
        if isinstance(item, Mapping)
    )
    return keys


def load_baseline(
    directory: Path | None,
    target: str,
    *,
    before: str | None,
    plan_id: str | None = None,
) -> Baseline | None:
    """The latest sweep of ``target`` recorded strictly before ``before``.

    ``before`` is the plan's ``applied_at``, or its ``created_at`` while it is
    unapplied, so a build of the plan never takes its own earlier sweep as the
    baseline. ``None`` takes the latest sweep. ``plan_id`` skips every sweep a build
    of that plan recorded, applied or not: a checkout that already held the
    plan's edits before apply was the plan, not its baseline.
    """

    if directory is None:
        return None
    cutoff = _instant(before) if before else None
    if before and cutoff is None:
        return None
    best: tuple[datetime, dict[str, Any]] | None = None
    for sweep in _read(directory):
        if sweep.get("target") != target:
            continue
        if plan_id is not None and sweep.get("plan_id") == plan_id:
            continue
        when = _instant(sweep.get("recorded_at"))
        if when is None or (cutoff is not None and when >= cutoff):
            continue
        if best is None or when > best[0]:
            best = (when, sweep)
    if best is None:
        return None
    sweep = best[1]
    return Baseline(
        recorded_at=str(sweep.get("recorded_at")),
        invocation_id=sweep.get("invocation_id"),
        scope=frozenset(str(s) for s in sweep.get("scope") or ()),
        suppressed=frozenset(str(s) for s in sweep.get("suppressed") or ()),
        fingerprints=frozenset(str(s) for s in sweep.get("fingerprints") or ()),
        unchecked=frozenset(str(s) for s in sweep.get("unchecked") or ()),
        coverage_known="unchecked" in sweep,
        acknowledged=frozenset(str(s) for s in sweep.get("acknowledged") or ()),
    )


def _instant(text: Any) -> datetime | None:
    if not isinstance(text, str):
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


# --- the plan's reach ----------------------------------------------------------


@dataclass
class Reach:
    """What the plan's edits can reach, read from the manifest's lineage.

    ``labels`` is every node label the manifest knows; ``reached`` the labels
    downstream of an edit (the edited nodes included), or ``None`` where an edit
    can reach anything; ``created`` the models the plan created.
    """

    labels: set[str] = field(default_factory=set)
    reached: set[str] | None = None
    created: set[str] = field(default_factory=set)
    edited: set[str] = field(default_factory=set)
    #: The unique ids the edits matched, which ``edited`` names by label
    #: (``explore lineage`` keys its nodes on the id, #1765).
    roots: set[str] = field(default_factory=set)


def _kind(edit: Any) -> str:
    kind = getattr(edit, "kind", None)
    return str(getattr(kind, "value", kind) or "")


def _op(edit: Any) -> str:
    op = getattr(edit, "op", None)
    return str(getattr(op, "value", op) or "upsert")


def _node_package(unique_id: str, node: Mapping[str, Any]) -> str:
    pkg = node.get("package_name")
    if isinstance(pkg, str) and pkg:
        return pkg
    parts = str(unique_id).split(".")
    return parts[1] if len(parts) >= 3 else ""


def _changed_entries(edit: Any) -> Any:
    from .plans import SchemaEntryChanges

    raw = (
        edit.get("changed_entries")
        if isinstance(edit, Mapping)
        else getattr(edit, "changed_entries", None)
    )
    if raw is None or isinstance(raw, SchemaEntryChanges):
        return raw
    if isinstance(raw, Mapping):
        try:
            return SchemaEntryChanges.model_validate(raw)
        except Exception:
            return None
    return None


def plan_reach(edits: Iterable[Any], manifest: Mapping[str, Any] | None) -> Reach:
    """The nodes the plan edits and everything downstream of them.

    A model, snapshot, seed or singular test is matched on the file it is
    defined in; a ``schema.yml`` on the changed entries recorded on the edit
    (or, on plans stored before entry tracking, the root project's nodes it
    documents via ``patch_path``). Only root-project nodes match as edited. An
    edit the lineage cannot bound (a macro, the project config, packages, a
    semantic YAML, a delete) leaves ``reached`` ``None``.
    """

    from ..dbt_project import manifest_node_label

    reach = Reach()
    nodes = (manifest or {}).get("nodes") or {}
    if not isinstance(nodes, Mapping):
        return reach
    meta = (manifest or {}).get("metadata")
    root_project = (
        str(meta.get("project_name") or "") if isinstance(meta, Mapping) else ""
    )
    sources = (manifest or {}).get("sources") or {}
    defined = [
        *nodes.items(),
        *(sources.items() if isinstance(sources, Mapping) else ()),
    ]
    if not root_project:
        seen_pkgs = {
            _node_package(str(uid), node)
            for uid, node in defined
            if isinstance(node, Mapping) and _node_package(str(uid), node)
        }
        if len(seen_pkgs) == 1:
            root_project = next(iter(seen_pkgs))

    label_of: dict[str, str] = {}
    by_file: dict[str, list[str]] = {}
    by_patch: dict[str, list[str]] = {}
    by_name: dict[str, list[str]] = {}
    by_source: dict[str, list[str]] = {}
    for unique_id, node in defined:
        if not isinstance(node, Mapping):
            continue
        uid_str = str(unique_id)
        label = manifest_node_label(uid_str, dict(node))
        label_of[uid_str] = label
        pkg = _node_package(uid_str, node)
        if root_project and pkg and pkg != root_project:
            continue
        path = node.get("original_file_path")
        if isinstance(path, str):
            by_file.setdefault(posix(path), []).append(uid_str)
        patch = node.get("patch_path")
        if isinstance(patch, str):
            patch_pkg = patch.split("://", 1)[0] if "://" in patch else ""
            if not (root_project and patch_pkg and patch_pkg != root_project):
                by_patch.setdefault(patch_file(patch), []).append(uid_str)
        if uid_str.startswith("source."):
            src_name = node.get("source_name")
            tbl_name = node.get("name")
            if isinstance(src_name, str) and isinstance(tbl_name, str):
                by_source.setdefault(f"{src_name}.{tbl_name}", []).append(uid_str)
                by_source.setdefault(src_name, []).append(uid_str)
        else:
            rtype = node.get("resource_type") or uid_str.split(".", 1)[0]
            if rtype in {"model", "seed", "snapshot"}:
                base_name = node.get("name")
                if not isinstance(base_name, str) or not base_name:
                    parts = uid_str.split(".")
                    base_name = parts[2] if len(parts) >= 3 else ""
                if base_name:
                    by_name.setdefault(base_name, []).append(uid_str)
    reach.labels = set(label_of.values())

    roots: set[str] = set()
    bounded = True
    for edit in edits:
        kind = _kind(edit)
        if kind == "orchestration_yml":
            # A file of the orchestration project, not the dbt project (#1721):
            # writing or deleting it reaches no node.
            continue
        path = PurePosixPath(str(getattr(edit, "path", ""))).as_posix()
        if _op(edit) == "delete" or kind in ATTRIBUTION_UNBOUNDED_KINDS:
            bounded = False
            continue
        if kind in _NODE_KINDS:
            matched = by_file.get(path, [])
            roots.update(matched)
            if kind == "model_sql" and getattr(edit, "old_content_hash", 1) is None:
                reach.created.update(label_of[uid] for uid in matched)
            if not matched and kind != "test_sql":
                bounded = False
        elif kind == "schema_yml":
            changed = _changed_entries(edit)
            if changed is None:
                documented = by_patch.get(path, [])
                declared = [
                    uid for uid in by_file.get(path, []) if uid.startswith("source.")
                ]
                roots.update(documented)
                roots.update(declared)
                if not documented and not declared:
                    bounded = False
            elif changed.is_empty():
                continue
            elif changed.other or changed.semantic_models or changed.metrics:
                bounded = False
            else:
                for name in changed.models:
                    matched_nodes = by_name.get(name, [])
                    if matched_nodes:
                        roots.update(matched_nodes)
                    else:
                        bounded = False
                for name in changed.removed_models:
                    roots.update(by_name.get(name, []))
                for src_key in changed.sources:
                    matched_srcs = by_source.get(src_key, [])
                    if matched_srcs:
                        roots.update(matched_srcs)
                    else:
                        bounded = False
    reach.edited = {label_of[uid] for uid in roots if uid in label_of}
    reach.roots = set(roots)
    if not bounded:
        return reach

    children = _children(manifest or {}, nodes)
    seen: set[str] = set()
    pending = list(roots)
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        pending.extend(children.get(current, ()))
    reach.reached = {label_of[uid] for uid in seen if uid in label_of}
    return reach


def _children(
    manifest: Mapping[str, Any], nodes: Mapping[str, Any]
) -> dict[str, list[str]]:
    """The children of each node as dbt compiled them: ``child_map``, else
    each node's ``depends_on``.

    The manifest's graph, not the project graph: the static graph answers
    for a plan not yet applied and the manifest for what runs (#1714), and
    this walks the nodes a ``--verify`` build's findings were raised on,
    by ``unique_id``.
    """

    child_map = manifest.get("child_map")
    if isinstance(child_map, Mapping) and child_map:
        return {str(k): [str(c) for c in v or ()] for k, v in child_map.items()}
    children: dict[str, list[str]] = {}
    for unique_id, node in nodes.items():
        if not isinstance(node, Mapping):
            continue
        for parent in (node.get("depends_on") or {}).get("nodes") or ():
            children.setdefault(str(parent), []).append(str(unique_id))
    return children


@dataclass
class AttributionInput:
    """What a ``--for-plan`` build hands the sweep to attribute its findings.

    ``baseline_reason`` says why ``baseline`` is ``None`` where it is.
    """

    edits: list[Any]
    baseline: Baseline | None = None
    baseline_reason: str | None = None


# --- the classification --------------------------------------------------------


@dataclass(frozen=True)
class Attribution:
    """One finding's class, and the rule that decided it."""

    attribution: str
    basis: str


def classify(
    finding: Any,
    baseline: Baseline | None,
    reach: Reach | None,
    moved: Collection[str] = (),
) -> Attribution:
    """``introduced``, ``unattributed`` or ``existing``, with its ``basis``.

    A downstream-impact finding (#1231) is ``introduced`` (``measured``): it
    compares the tree after the plan with the tree before it. Otherwise, in
    order: a finding the baseline reported is ``existing`` (``baseline``); a
    finding on a model the plan created is ``introduced`` (``new_model``); one
    on a node the plan's lineage cannot reach is ``existing`` (``lineage``);
    one on a model the baseline swept with that check running is
    ``introduced`` (``baseline``); anything else is ``unattributed``
    (``no_baseline``, or ``baseline_suppressed`` where the baseline swept the
    model and did not run that check).

    A finding the baseline held as acknowledged is ``existing`` too, unless its
    id is in ``moved``: its share has since left the tolerance (#646), which the
    baseline did not see, so the rules after it decide.
    """

    identifier = str(_value(finding, "identifier") or "")
    # Measured against the tree before the plan by construction (#1231): the
    # plan's own doing, whatever an earlier sweep saw.
    if _value(finding, "axis") == "downstream_impact":
        return Attribution(INTRODUCED, "measured")
    if baseline is not None and fingerprint(finding) in baseline.fingerprints:
        return Attribution(EXISTING, "baseline")
    if (
        baseline is not None
        and fingerprint(finding) in baseline.acknowledged
        and _value(finding, "finding_id") not in moved
    ):
        return Attribution(EXISTING, "baseline")
    if reach is not None:
        if identifier in reach.created:
            return Attribution(INTRODUCED, "new_model")
        if (
            reach.reached is not None
            and identifier in reach.labels
            and identifier not in reach.reached
        ):
            return Attribution(EXISTING, "lineage")
    if baseline is not None and identifier in baseline.scope:
        classes = _classes(
            str(_value(finding, "axis") or ""), str(_value(finding, "code") or "")
        )
        if (
            classes is not None
            and not classes & baseline.suppressed
            and baseline.coverage_known
            and not _left_unchecked(finding, identifier, baseline)
        ):
            return Attribution(INTRODUCED, "baseline")
        return Attribution(UNATTRIBUTED, "baseline_suppressed")
    return Attribution(UNATTRIBUTED, "no_baseline")


def _left_unchecked(finding: Any, identifier: str, baseline: Baseline) -> bool:
    """Whether the baseline swept the model and left this one check unrun.

    A column-contract finding is a ``build`` finding with a ``column_`` code; a
    join finding matches its own join, or a record that named none; a
    ``future_values`` finding matches its own column's record only.
    """

    axis = str(_value(finding, "axis") or "")
    code = str(_value(finding, "code") or "")
    if axis == "build" and not code.startswith("column_"):
        return False
    if code == "future_values":
        rule = _not_future_key(_value(finding, "column"))
        return f"{axis}|{identifier}|{rule}" in baseline.unchecked
    data = _value(finding, "data") or {}
    join = data.get("join") if isinstance(data, Mapping) else None
    keys = {f"{axis}|{identifier}|"}
    if code == "range_out_of_bounds":
        column = str(_value(finding, "column") or "").lower()
        keys.add(f"range|{identifier}|{column}")
    if isinstance(join, str):
        keys.add(f"{axis}|{identifier}|{join}")
    return bool(keys & baseline.unchecked)


def attribute(
    findings: list[Any],
    baseline: Baseline | None,
    reach: Reach | None,
    moved: Collection[str] = (),
) -> tuple[list[Any], list[Attribution]]:
    """The findings in reading order (introduced, unattributed, existing),
    keeping each class's own ranking, and each one's attribution."""

    judged = [(f, classify(f, baseline, reach, moved)) for f in findings]
    judged.sort(key=lambda pair: ORDER[pair[1].attribution])
    return [f for f, _ in judged], [a for _, a in judged]


#: How many introduced findings ``data.verification.introduced`` names; the
#: count beside it is never cut.
MAX_INTRODUCED = 50


def summary(
    findings: list[Any],
    attributions: list[Attribution],
    given: AttributionInput,
    reach: Reach | None,
) -> dict[str, Any]:
    """``data.verification.attribution``: what the classification rested on."""

    counts = {INTRODUCED: 0, UNATTRIBUTED: 0, EXISTING: 0}
    for item in attributions:
        counts[item.attribution] += 1
    out: dict[str, Any] = {
        "ran": True,
        "counts": counts,
        "baseline": given.baseline.describe() if given.baseline else None,
        "lineage": (
            "unbounded" if reach is None or reach.reached is None else "bounded"
        ),
    }
    if given.baseline is None and given.baseline_reason:
        out["baseline_reason"] = given.baseline_reason
    if reach is not None and reach.created:
        out["created_models"] = sorted(reach.created)
    return out


def introduced_refs(
    findings: list[Any], attributions: list[Attribution]
) -> list[dict[str, Any]]:
    """The introduced findings, as references into ``findings``."""

    return [
        {
            k: v
            for k, v in (
                ("code", _value(f, "code")),
                ("identifier", _value(f, "identifier")),
                ("column", _value(f, "column")),
                ("severity", _value(f, "severity")),
                ("basis", a.basis),
            )
            if v is not None
        }
        for f, a in zip(findings, attributions, strict=True)
        if a.attribution == INTRODUCED
    ][:MAX_INTRODUCED]


def unattributed_high_refs(
    findings: list[Any], attributions: list[Attribution]
) -> list[dict[str, Any]]:
    """The high-severity findings nothing could place, as ``{code, identifier,
    column}``, taken before the findings cap so none is lost to it."""

    return [
        {
            k: v
            for k, v in (
                ("code", _value(f, "code")),
                ("identifier", _value(f, "identifier")),
                ("column", _value(f, "column")),
            )
            if v is not None
        }
        for f, a in zip(findings, attributions, strict=True)
        if a.attribution == UNATTRIBUTED and _value(f, "severity") == "high"
    ]
