"""Keys under ``meta.dex`` that nothing reads where they are written (#2206).

A declaration written by hand in a project's YAML can be ignored without a
word: a misspelt key (``raw_lgo`` on a source table) is no declaration, and a
known fact in a place no reader looks (``not_future`` on a source column,
where declared facts are read on models only) is silent too. The person who
wrote the rule believes it is checked.

Nothing here is refused: an older engine has to read a project written for a
newer one, and a ``meta`` block is open by design. Each unread key is named
instead -- by ``maintain verify`` as a warning, and by ``maintain coverage``
in its declarations section -- with the file, the resource, the column and
the key. Never the value: the key's name is all either report carries, so
both are the same in values-free mode.

The known keys per placement are stated once, here, from the readers that
own them: the fields of a declaration
(:data:`~..semantic_declarations.MODEL_FIELDS` and
:data:`~..semantic_declarations.COLUMN_FIELDS`, the fields of ``Declaration``
and ``ColumnDeclaration`` a ``meta.dex`` block carries), with ``raw_log`` on
a source table, ``payload`` on a column, a metric's ``limit``, and the
markers Dex writes itself on a test it renders (``claim`` and ``monitor``).
A key known at one placement and written at another is unread there.
"""

from __future__ import annotations

from typing import Any

from ..check_cadence import MONITOR_MARKER
from ..guards.pii_meta import entry_meta
from ..manifest_paths import node_file, patch_file
from ..metric_annotations import ANNOTATION_KEYS
from ..payload_columns import FIELD as PAYLOAD_FIELD
from ..raw_log import FIELD as RAW_LOG_FIELD
from ..semantic_declarations import COLUMN_FIELDS, MODEL_FIELDS
from ..transform.claims import CLAIM_KEY

__all__ = ["KNOWN_KEYS", "unread_keys", "warning"]

#: The keys a reader knows at each placement, by placement. A seed or a
#: snapshot carries a model's declaration keys: a parent population and a
#: grain are read off either, and a column fact written there is the same
#: statement as on a model. A test carries only the markers Dex renders on
#: one it wrote.
KNOWN_KEYS: dict[str, frozenset[str]] = {
    "model": frozenset(MODEL_FIELDS),
    "model_column": frozenset(COLUMN_FIELDS) | {PAYLOAD_FIELD},
    "source_table": frozenset({RAW_LOG_FIELD}),
    "source_column": frozenset({PAYLOAD_FIELD}),
    "metric": frozenset(ANNOTATION_KEYS),
    "test": frozenset({CLAIM_KEY, MONITOR_MARKER}),
}

#: Node resource types carrying a model declaration, and the placement each
#: is reported at. The column placement is the same for all three.
_MODEL_TYPES = ("model", "seed", "snapshot")


def _label(unique_id: str, node: dict[str, Any]) -> str:
    from ..node_ids import manifest_node_label

    return manifest_node_label(unique_id, node)


def _file(node: dict[str, Any]) -> str:
    """The YAML file a node's ``meta.dex`` is written in: its properties
    file where dbt recorded one, else the file the node was parsed from."""

    return patch_file(node.get("patch_path")) or node_file(node)


def _enabled_project_node(node: Any, project: str | None) -> bool:
    """Whether ``node`` is the root project's and enabled: a package's or a
    disabled resource's keys are not this project's to fix, and coverage
    inventories neither."""

    if not isinstance(node, dict):
        return False
    if project and node.get("package_name") not in (None, project):
        return False
    config = node.get("config")
    return not (isinstance(config, dict) and config.get("enabled") is False)


def _columns(node: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
    columns = node.get("columns")
    out: list[tuple[str, dict[str, Any]]] = []
    for key, column in columns.items() if isinstance(columns, dict) else []:
        if not isinstance(column, dict):
            continue
        name = column.get("name") if isinstance(column.get("name"), str) else key
        if isinstance(name, str) and name:
            out.append((name, column))
    return out


def _unread(
    entry: dict[str, Any],
    placement: str,
    resource: str,
    resource_type: str,
    file: str,
    column: str | None = None,
) -> list[dict[str, Any]]:
    dex = entry_meta(entry).get("dex")
    if not isinstance(dex, dict):
        return []
    known = KNOWN_KEYS[placement]
    records = []
    for key in dex:
        if not isinstance(key, str) or key in known:
            continue
        record: dict[str, Any] = {
            "resource": resource,
            "resource_type": resource_type,
            "placement": placement,
        }
        if column is not None:
            record["column"] = column
        record["key"] = key
        if file:
            record["file"] = file
        records.append(record)
    return records


def unread_keys(
    manifest: dict[str, Any],
    *,
    scope: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Each key under ``meta.dex`` in ``manifest`` that no reader knows at
    that placement, in placement order: models and their columns, source
    tables and their columns, metrics, then tests.

    ``scope`` holds lowered resource names, as ``maintain verify`` takes
    them: a resource is in scope where its label (or, for a versioned model,
    its bare name) is named, a source table also where a named model reads
    it (the scope a raw log takes), and a test where the model it is
    attached to is named. ``None`` is every enabled resource of the root
    project. The manifest alone decides, so this is free and values-free:
    a record names the key, never what is under it.
    """

    project = (manifest.get("metadata") or {}).get("project_name")
    nodes: dict[str, Any] = manifest.get("nodes") or {}
    sources: dict[str, Any] = manifest.get("sources") or {}
    metrics: dict[str, Any] = manifest.get("metrics") or {}

    def named(*names: str) -> bool:
        return scope is None or any(name.lower() in scope for name in names if name)

    # The models a scope names, by unique id, so a source one of them reads
    # and a test attached to one are in scope with it.
    scoped_models = {
        uid
        for uid, node in nodes.items()
        if isinstance(node, dict)
        and node.get("resource_type") in _MODEL_TYPES
        and named(_label(uid, node), str(node.get("name") or ""))
    }
    read_sources: set[str] = set()
    if scope is not None:
        for uid in scoped_models:
            depends = nodes[uid].get("depends_on")
            parents = depends.get("nodes") if isinstance(depends, dict) else None
            read_sources.update(p for p in parents or [] if p in sources)

    records: list[dict[str, Any]] = []
    for uid, node in nodes.items():
        if not _enabled_project_node(node, project):
            continue
        resource_type = node.get("resource_type")
        if resource_type in _MODEL_TYPES:
            if uid not in scoped_models:
                continue
            label = _label(uid, node)
            file = _file(node)
            records.extend(_unread(node, "model", label, resource_type, file))
            for column, entry in _columns(node):
                records.extend(
                    _unread(entry, "model_column", label, resource_type, file, column)
                )
    for uid, node in sources.items():
        if not _enabled_project_node(node, project):
            continue
        label = f"{node.get('source_name')}.{node.get('name')}"
        if not (named(label) or uid in read_sources):
            continue
        file = _file(node)
        records.extend(_unread(node, "source_table", label, "source", file))
        for column, entry in _columns(node):
            records.extend(
                _unread(entry, "source_column", label, "source", file, column)
            )
    for uid, node in metrics.items():
        if not _enabled_project_node(node, project):
            continue
        label = str(node.get("name") or uid)
        if not named(label):
            continue
        records.extend(_unread(node, "metric", label, "metric", _file(node)))
    for uid, node in nodes.items():
        if not _enabled_project_node(node, project):
            continue
        if node.get("resource_type") != "test":
            continue
        attached = node.get("attached_node")
        if (
            scope is not None
            and attached not in scoped_models
            and not named(str(node.get("name") or ""))
        ):
            continue
        label = str(node.get("name") or uid)
        records.extend(_unread(node, "test", label, "test", _file(node)))
    # Placement order as documented above, then resource, column and key.
    order = {name: index for index, name in enumerate(KNOWN_KEYS)}
    records.sort(
        key=lambda r: (
            order[r["placement"]],
            r["resource"],
            r.get("column") or "",
            r["key"],
        )
    )
    return records


def warning(record: dict[str, Any]) -> str:
    """One unread key as ``maintain verify`` warns about it: the file, the
    resource, the column and the key, and that nothing reads it there."""

    where = record["resource"]
    if record.get("column"):
        where = f"{where}.{record['column']}"
    if record.get("file"):
        where = f"{record['file']}: {where}"
    return (
        f"{where}: meta.dex.{record['key']} is not read there, so it checks "
        "nothing; a misspelt key is no declaration, and a key Dex reads "
        "elsewhere is not read at this placement"
    )
