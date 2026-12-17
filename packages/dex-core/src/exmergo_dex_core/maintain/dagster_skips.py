"""Corroborate unevaluated checks with dagster-dbt's local invocation results."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

from ..dbt_project import manifest_node_label
from ..transform.artifact_runtime import shared_target_dir
from .coverage_runs import parse_time
from .dagster_runs import MAX_RESPONSE_BYTES, DagsterRun
from .drift import DriftFinding
from .observations import Observation
from .verify import failed_ancestor


def _results(
    project: Path, location: Path, prefixes: set[str]
) -> Iterator[tuple[str, dict]]:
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
            path = directory / "run_results.json"
            try:
                if (
                    not path.resolve().is_relative_to(target.resolve())
                    or not path.is_file()
                ):
                    continue
                with path.open("rb") as stream:
                    payload = stream.read(MAX_RESPONSE_BYTES + 1)
                if len(payload) > MAX_RESPONSE_BYTES:
                    continue
                doc = json.loads(payload)
            except (OSError, ValueError, RecursionError):
                continue
            if (
                isinstance(doc, dict)
                and isinstance(doc.get("metadata"), dict)
                and isinstance(doc.get("results"), list)
            ):
                yield prefix, doc


def explain_skips(
    project: Path,
    location: Path,
    manifest: dict,
    runs: Sequence[DagsterRun],
    pending: Sequence[tuple[str, str]],
    selected: set[str] | None,
    observations: Sequence[Observation],
    left: dict[str, Any],
    notes: list[str],
) -> None:
    """Only a skipped test and failed ancestor in one invocation establish cause."""
    nodes = manifest.get("nodes") or {}
    by_id = {run.run_id: run for run in runs}
    latest = {
        uid: by_id[rid]
        for rid, uid in pending
        if uid in nodes and (selected is None or uid in selected)
    }
    measured = {
        o.test
        for o in observations
        if o.test in latest
        and o.outcome != "unobserved"
        and o.at
        and (started := latest[o.test].started_at) is not None
        and o.at >= started
    }
    for uid in measured:
        del latest[uid]
    if not latest:
        return
    matches: dict[str, list[tuple[dict, dict]]] = {}
    prefixes = {run.run_id[:7] for run in latest.values()}
    for prefix, doc in _results(project, location, prefixes):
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
                matches.setdefault(uid, []).append((meta, statuses))
    for uid, run in sorted(latest.items()):
        name = manifest_node_label(uid, nodes[uid])
        evidence = matches.get(uid, [])
        if len(evidence) == 1:
            meta, statuses = evidence[0]
            cause = (
                failed_ancestor(uid, nodes, statuses)
                if statuses[uid] == "skipped"
                else None
            )
            if cause:
                parent = manifest_node_label(cause, nodes.get(cause))
                left[uid] = DriftFinding(
                    axis="build",
                    code="node_skipped",
                    identifier=name,
                    detail=f"'{name}' was skipped because '{parent}' failed to build "
                    f"(Dagster run {run.run_id})",
                    data={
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
