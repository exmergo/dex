"""Source placements superseded by a plan, keyed by logical source and table."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import yaml

from .plans import EditKind, PlanEdit

SourceKey = tuple[str, str, str]
Placement = tuple[str, str, str]
UNRESOLVED = "A fresh dbt parse is needed to resolve the changed source."


def _parts(source: Mapping[str, Any], table: Mapping[str, Any]) -> tuple[Any, Any, Any]:
    return (
        source.get("database", source.get("project")),
        source.get("schema", source.get("dataset", source.get("name"))),
        table.get("identifier", table.get("name")),
    )


def _literal(parts: tuple[Any, Any, Any]) -> Placement | None:
    """Only whole, literal components can be used without rendering dbt YAML."""
    for part in parts:
        if (
            not isinstance(part, str)
            or not part.strip()
            or any(c in part for c in ".{}")
        ):
            return None
    return parts


def project_name(view: Any) -> str:
    manifest = getattr(view, "manifest", None) or {}
    return (
        getattr(view, "project_name", None)
        or (manifest.get("metadata") or {}).get("project_name")
        or ""
    )


def source_key(
    project: str, source: Mapping[str, Any], table: Mapping[str, Any]
) -> SourceKey:
    override = source.get("overrides")
    return (
        override if isinstance(override, str) else project,
        source["name"],
        table["name"],
    )


def _placements(
    text: str | None, project: str
) -> dict[SourceKey, tuple[Any, Any, Any]]:
    if not text:
        return {}
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError:
        return {}
    if not isinstance(doc, dict):
        return {}
    found = {}
    for source in doc.get("sources") or ():
        if not isinstance(source, dict) or not isinstance(source.get("name"), str):
            continue
        for table in source.get("tables") or ():
            if isinstance(table, dict) and isinstance(table.get("name"), str):
                found[source_key(project, source, table)] = _parts(source, table)
    return found


def changes(view: Any, edits: Sequence[PlanEdit]) -> dict[SourceKey, Placement | None]:
    """Compare across files so moving a declaration keeps its manifest placement."""
    project = project_name(view)
    before = {}
    after = {}
    files = getattr(view, "files", {})
    for edit in edits:
        if edit.kind not in (EditKind.SCHEMA_YML, EditKind.SEMANTIC_YML):
            continue
        before.update(
            _placements(getattr(files.get(edit.path), "content", None), project)
        )
        after.update(_placements(edit.new_content, project))
    return {
        key: _literal(after[key]) if key in after else None
        for key in before.keys() | after.keys()
        if before.get(key) != after.get(key)
    }
