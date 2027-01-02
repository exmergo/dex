"""Each node's last Dex-run attempt, kept across builds (#1524).

dbt keeps one ``run_results.json`` per target path, and each run replaces it.
Dex's builds share one artifact directory, so a build that selects a few
nodes erases the record of every node the build before it attempted. A unit
test fixed and passed in one build, followed by a build of an unrelated
semantic model, left only an earlier hand-run ``dbt test`` that still showed it
failing, and ``maintain verify`` reported that failure as current.

After every building dbt run Dex starts, this keeps one entry per node in
``dex_node_runs.json`` beside the run results: the status, the relation the
node wrote where dbt recorded one, and the run's ``invocation_id``,
``generated_at`` and command. Document builds also keep the verified digest,
check time and execution completion time. No dbt message, compiled SQL or
row, so the file holds no warehouse text and no value.
Readers turn the entries back into dated runs (:func:`recorded_runs`), which
:func:`~.artifact_runtime.building_runs` offers beside the run results on disk
when a caller asks for them. Failures to read or write the file never change
what a build does.
"""

from __future__ import annotations

import json
import tempfile
from pathlib import Path
from typing import Any

RECORD = "dex_node_runs.json"
_VERSION = 1


def _load(path: Path) -> dict[str, dict[str, Any]]:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(document, dict) or document.get("version") != _VERSION:
        return {}
    nodes = document.get("nodes")
    if not isinstance(nodes, dict):
        return {}
    return {
        str(uid): entry
        for uid, entry in nodes.items()
        if isinstance(entry, dict) and isinstance(entry.get("status"), str)
    }


def record_node_runs(
    directory: Path | str,
    *,
    binding: tuple[str, str] | None = None,
    logged_id: str | None = None,
) -> None:
    """Fold the run results in ``directory`` into its node record.

    Only a building command's results count (a compile's ``success`` says a node
    compiled), and an entry is replaced only by a run at least as new, so
    recording the same results twice, or an older file, changes nothing.
    """

    from .artifact_runtime import BUILDING_COMMANDS

    folder = Path(directory)
    try:
        document = json.loads((folder / "run_results.json").read_text("utf-8"))
    except (OSError, ValueError):
        return
    if not isinstance(document, dict):
        return
    args = document.get("args")
    command = str((args if isinstance(args, dict) else {}).get("which") or "build")
    if command not in BUILDING_COMMANDS:
        return
    raw_meta = document.get("metadata")
    meta = raw_meta if isinstance(raw_meta, dict) else {}
    invocation = meta.get("invocation_id")
    stamp = str(meta.get("generated_at") or "")
    path = folder / RECORD
    nodes = _load(path)
    changed = False
    for row in document.get("results") or []:
        if not isinstance(row, dict) or not row.get("unique_id"):
            continue
        uid = str(row["unique_id"])
        held = nodes.get(uid)
        if held is not None and str(held.get("generated_at") or "") > stamp:
            continue
        entry: dict[str, Any] = {
            "status": str(row.get("status") or "").lower(),
            "invocation_id": str(invocation) if invocation else None,
            "generated_at": stamp or None,
            "command": command,
        }
        if binding and logged_id and logged_id == invocation and command == "build":
            entry["document_digest"], entry["checked_at"] = binding
            for timing in row.get("timing") or ():
                if isinstance(timing, dict) and timing.get("name") == "execute":
                    if isinstance(timing.get("completed_at"), str):
                        entry["completed_at"] = timing["completed_at"]
                    break
        relation = row.get("relation_name")
        if isinstance(relation, str) and relation:
            entry["relation_name"] = relation
        # The latest *successful* attempt, kept apart from the latest attempt:
        # a failed rebuild replaces nothing, so the relation still holds what
        # the last success wrote, and a reader asking when it was last rebuilt
        # (`maintain snapshot`) must not lose that to the failure.
        # Kept per relation: a node built for one target and then another
        # rebuilt two relations, and the second does not replace the first.
        successes = _successes(held)
        if entry["status"] == "success":
            successes[str(entry.get("relation_name") or "")] = {
                "invocation_id": entry["invocation_id"],
                "generated_at": entry["generated_at"],
            }
        if successes:
            entry["successes"] = successes
        nodes[uid] = entry
        changed = True
    if not changed:
        return
    temporary: Path | None = None
    try:
        folder.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=folder, delete=False
        ) as stream:
            temporary = Path(stream.name)
            json.dump({"version": _VERSION, "nodes": nodes}, stream, sort_keys=True)
        temporary.replace(path)
        temporary = None
    except OSError:
        return
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def _successes(entry: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    held = (entry or {}).get("successes")
    if not isinstance(held, dict):
        return {}
    return {
        str(relation): dict(success)
        for relation, success in held.items()
        if isinstance(success, dict)
    }


def document_attempts(directory: Path, digest: str) -> dict[str, dict[str, Any]]:
    """Only attempts bound by a document build, keyed by manifest unique id."""
    return {
        uid: entry
        for uid, entry in _load(directory / RECORD).items()
        if entry.get("document_digest") == digest and entry.get("command") == "build"
    }


def recorded_successes(directory: Path) -> list[dict[str, Any]]:
    """Each node's latest successful attempt per relation in ``directory``.

    Items are ``{"unique_id", "invocation_id", "generated_at",
    "relation_name"}``, the relation only where the run recorded one. A later
    failed attempt, or a success on another relation, does not hide one.
    """

    out: list[dict[str, Any]] = []
    for uid, entry in _load(directory / RECORD).items():
        for relation, success in _successes(entry).items():
            if not success.get("generated_at"):
                continue
            item: dict[str, Any] = {
                "unique_id": uid,
                "invocation_id": success.get("invocation_id"),
                "generated_at": str(success["generated_at"]),
            }
            if relation:
                item["relation_name"] = relation
            out.append(item)
    return out


def recorded_runs(directory: Path) -> list[dict[str, Any]]:
    """The record in ``directory``, regrouped into one run per invocation.

    Each item is ``{"invocation_id", "generated_at", "command", "mtime",
    "results"}``, ``results`` holding only ``unique_id``, ``status`` and, where
    the run recorded one, ``relation_name``: the shape of a ``run_results.json``
    row with everything else left out.
    """

    path = directory / RECORD
    nodes = _load(path)
    if not nodes:
        return []
    try:
        mtime = path.stat().st_mtime
    except OSError:
        return []
    runs: dict[tuple[str, str, str], dict[str, Any]] = {}
    for uid, entry in nodes.items():
        invocation = str(entry.get("invocation_id") or "")
        stamp = str(entry.get("generated_at") or "")
        command = str(entry.get("command") or "build")
        key = (invocation, stamp, command)
        run = runs.setdefault(
            key,
            {
                "invocation_id": invocation or None,
                "generated_at": stamp,
                "command": command,
                "mtime": mtime,
                "results": [],
            },
        )
        result = {"unique_id": uid, "status": entry["status"]}
        if isinstance(entry.get("relation_name"), str):
            result["relation_name"] = entry["relation_name"]
        run["results"].append(result)
    return list(runs.values())
