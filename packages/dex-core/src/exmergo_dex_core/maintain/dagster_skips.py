"""Corroborate unevaluated checks with dagster-dbt's local invocation results."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from ..dbt_project import manifest_node_label
from ..transform.artifact_runtime import shared_target_dir
from .coverage_runs import parse_time
from .dagster_runs import MAX_RESPONSE_BYTES, DagsterRun
from .drift import DriftFinding
from .drift_codes import DriftCode
from .observations import Observation
from .verify import failed_ancestor


def _results(
    project: Path, location: Path, prefixes: set[str]
) -> Iterator[tuple[str, dict, Path]]:
    # dagster-dbt writes <op>-<run prefix>-<nonce> under its state copy.
    targets = [shared_target_dir(project)]
    for state in location.glob("src/*/defs/.local_defs_state"):
        targets.extend(
            t
            for t in state.glob("*/project/target")
            if t.resolve().is_relative_to(location.resolve())
        )
    for target in targets:
        for directory in target.glob("*-???????-???????"):
            prefix = directory.name.rsplit("-", 2)[1]
            if prefix not in prefixes:
                continue
            doc = _document(directory / "run_results.json", target)
            if isinstance(doc.get("metadata"), dict) and isinstance(
                doc.get("results"), list
            ):
                yield prefix, doc, directory


def _document(path: Path, target: Path) -> dict:
    try:
        if not path.resolve().is_relative_to(target.resolve()) or not path.is_file():
            return {}
        with path.open("rb") as stream:
            payload = stream.read(MAX_RESPONSE_BYTES + 1)
        if len(payload) <= MAX_RESPONSE_BYTES:
            doc = json.loads(payload)
            if isinstance(doc, dict):
                return doc
    except (OSError, ValueError, RecursionError, RuntimeError):
        return {}
    return {}


def _cause(directory: Path, meta: dict, uid: str, statuses: dict) -> str | None:
    """A retained project's current dependencies can differ from this run's."""
    doc = _document(directory / "manifest.json", directory)
    info = doc.get("metadata")
    nodes = doc.get("nodes")
    if (
        not isinstance(info, dict)
        or not meta.get("invocation_id")
        or info.get("invocation_id") != meta["invocation_id"]
        or not isinstance(nodes, dict)
    ):
        return None
    try:
        cause = failed_ancestor(uid, nodes, statuses)
        if cause and isinstance(nodes.get(cause), dict):
            return manifest_node_label(cause, nodes[cause])
        return None
    except (AttributeError, TypeError, RecursionError):
        return None


def explain_skips(
    project: Path,
    location: Path,
    manifest: dict,
    runs: Sequence[DagsterRun],
    pending: Sequence[tuple[str, str, str]],
    selected: set[str] | None,
    observations: Sequence[Observation],
    left: dict[str, Any],
    notes: list[str],
    recorded: dict[str, datetime] | None = None,
) -> None:
    """Only a skipped test and failed ancestor in one invocation establish cause."""
    nodes = manifest.get("nodes") or {}
    by_id = {run.run_id: run for run in runs}
    # Use the interleaved sequence, since a dbt observation's timestamp
    # is its end whereas Dagster records the start.
    sequence = {o.run: o.sequence for o in observations if o.source == "dagster"}
    latest = {}
    placed: dict[str, int] = {}
    for rid, folded, uid in pending:
        if (
            uid in nodes
            and (selected is None or uid in selected)
            and folded in sequence
        ) and (uid not in placed or sequence[folded] > placed[uid]):
            latest[uid] = by_id[rid]
            placed[uid] = sequence[folded]
    for o in observations:
        if (
            o.test in latest
            and o.outcome != "unobserved"
            and o.sequence >= placed[o.test]
        ):
            del latest[o.test]
    # A scoped build may overwrite run_results without attempting this
    # test. Verify retains the last measurement in Dex's node record.
    for uid, measured_at in (recorded or {}).items():
        if uid in latest and (end := latest[uid].ended_at) and measured_at > end:
            del latest[uid]
    if not latest:
        return
    matches: dict[str, list[tuple[dict, dict, Path]]] = {}
    prefixes = {run.run_id[:7] for run in latest.values()}
    for prefix, doc, directory in _results(project, location, prefixes):
        meta = doc["metadata"]
        at = parse_time(str(meta.get("generated_at")))
        if not at or not isinstance(meta.get("generated_at"), str):
            continue
        candidates = [
            r
            for r in runs
            if r.run_id[:7] == prefix
            and r.started_at
            and r.ended_at
            and r.started_at <= at <= r.ended_at
        ]
        if len(candidates) != 1:
            continue
        statuses = {
            row["unique_id"]: row["status"]
            for row in doc["results"]
            if isinstance(row, dict)
            and isinstance(row.get("unique_id"), str)
            and isinstance(row.get("status"), str)
        }
        for uid in latest.keys() & statuses.keys():
            if latest[uid] == candidates[0]:
                matches.setdefault(uid, []).append((meta, statuses, directory))
    for uid, run in sorted(latest.items()):
        name = manifest_node_label(uid, nodes[uid])
        evidence = matches.get(uid, [])
        if len(evidence) == 1:
            meta, statuses, directory = evidence[0]
            if uid in left:
                local = parse_time(str(left[uid].data["run"].get("generated_at")))
                matched = parse_time(meta["generated_at"])
                if local and matched and local >= matched:
                    continue
            parent = (
                _cause(directory, meta, uid, statuses)
                if statuses[uid] == "skipped"
                else None
            )
            if parent:
                left[uid] = DriftFinding.builtin(
                    axis="build",
                    code=DriftCode.NODE_SKIPPED,
                    identifier=name,
                    detail=f"'{name}' was skipped because '{parent}' failed to build "
                    f"(Dagster run {run.run_id})",
                    data={
                        "unique_id": uid,
                        "caused_by": parent,
                        "run": {
                            "dagster_run_id": run.run_id,
                            "generated_at": meta["generated_at"],
                        },
                    },
                )
                continue
        if uid not in left:
            notes.append(
                f"'{name}' was not evaluated in failed Dagster run {run.run_id}. "
                "The cause is unknown."
            )
