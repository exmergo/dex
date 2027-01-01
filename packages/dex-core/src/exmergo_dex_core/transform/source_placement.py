"""Source placements superseded by a plan, keyed by logical source and table."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import yaml

from .plans import EditKind, PlanEdit

SourceKey = tuple[str, str, str]
Placement = tuple[str, str, str]
UNRESOLVED = "A fresh dbt parse is needed to resolve the changed source."


_INHERIT = object()


def _parts(source: Mapping[str, Any], table: Mapping[str, Any]) -> tuple[Any, Any, Any]:
    inherited = "overrides" in source
    parts = (
        source.get("database", source.get("project", _INHERIT if inherited else None)),
        source.get(
            "schema",
            source.get("dataset", _INHERIT if inherited else source.get("name")),
        ),
        table.get("identifier", _INHERIT if inherited else table.get("name")),
    )
    # A quoted part keeps its exact case (#1848): the quotes ride with the
    # part so the price reads that table, not its upper-case twin.
    quoting: dict[str, Any] = {}
    for block in (source, table):
        stated = block.get("quoting")
        if isinstance(stated, Mapping):
            quoting.update(stated)
    return tuple(
        '"' + part.replace('"', '""') + '"'
        if isinstance(part, str) and quoting.get(field)
        else part
        for field, part in zip(("database", "schema", "identifier"), parts, strict=True)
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
    text: str | None, project: str, packages: Mapping[tuple[str, str], dict[str, Any]]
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
        # A package patch applies even to tables it does not list.
        owner = source.get("overrides")
        if isinstance(owner, str):
            for name in packages.get((owner, source["name"]), {}):
                found[owner, source["name"], name] = _parts(source, {})
        for table in source.get("tables") or ():
            if isinstance(table, dict) and isinstance(table.get("name"), str):
                found[source_key(project, source, table)] = _parts(source, table)
    return found


def _patched(value: Any, previous: Any, parsed: Any) -> Any:
    if value is _INHERIT:
        return parsed if previous is _INHERIT else None
    return value


def changes(view: Any, edits: Sequence[PlanEdit]) -> dict[SourceKey, Placement | None]:
    """Compare across files so moving a declaration keeps its manifest placement."""
    yaml_edits = [
        edit
        for edit in edits
        if edit.kind in (EditKind.SCHEMA_YML, EditKind.SEMANTIC_YML)
    ]
    if not yaml_edits:
        return {}
    project = project_name(view)
    manifest = getattr(view, "manifest", None) or {}
    packages: dict[tuple[str, str], dict[str, Any]] = {}
    for node in (manifest.get("sources") or {}).values():
        owner = node.get("package_name")
        if owner and owner != project:
            packages.setdefault((owner, node.get("source_name")), {})[
                node.get("name")
            ] = node
    before = {}
    after = {}
    files = getattr(view, "files", {})
    for edit in yaml_edits:
        before.update(
            _placements(
                getattr(files.get(edit.path), "content", None), project, packages
            )
        )
        after.update(_placements(edit.new_content, project, packages))
    changed: dict[SourceKey, Placement | None] = {}
    for key in before.keys() | after.keys():
        owner, source, table = key
        default = None if owner == project else (_INHERIT,) * 3
        if before.get(key, default) == after.get(key, default):
            continue
        if key not in after:
            changed[key] = None
            continue
        parts = after[key]
        if owner != project:
            # The manifest includes the old patch. It can supply only fields
            # that were inherited before and stay inherited after this edit.
            node = packages.get((owner, source), {}).get(table, {})
            old = before.get(key, (_INHERIT,) * 3)
            parts = (
                _patched(parts[0], old[0], node.get("database")),
                _patched(parts[1], old[1], node.get("schema")),
                _patched(parts[2], old[2], node.get("identifier")),
            )
        changed[key] = _literal(parts)
    return changed
