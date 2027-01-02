"""Who owns a failed prerequisite, and which repairs dbt supports for it (#860).

A build's completion block says a deliverable did not build and which node
stopped it. Fixing that node well takes three more facts, all of them in the
manifest: whether the project or an installed package owns it, whether the plan
under validation could have caused it, and which repair routes dbt actually has.

The options describe; ``dex transform repair`` generates the override route as a
plan (#1229), and each entry's ``next`` names it. An edit under ``dbt_packages/``
is not one of them, because the next ``dbt deps`` replaces it, and neither is a change
made only in the warehouse, because nothing reproduces it. A package model is not
always overridable either: dbt resolves ``ref('pkg', 'model')`` to the package's
own node, so disabling that node to shadow it fails to compile.

``plan_relation`` claims only what the graph can prove. ``independent`` means the
node neither is nor descends from anything the plan edits, so this plan cannot
have broken it. ``edited`` and ``downstream_of_edit`` say the plan could have, not
that it did, since dex holds no baseline run to compare with. A plan that edits a
macro, the project config or the packages can reach any node, so it is
``undetermined``, as is a build naming no plan, and so is a deletion or a schema
YAML that changes more than the nodes it names (a ``sources:`` block).

Read-only and connectionless: it reads a manifest and optional historical context
supplied by the caller. Earlier statuses never revise the graph's plan relation.
"""

from __future__ import annotations

import re
import shlex
from collections.abc import Iterable, Mapping
from pathlib import PurePosixPath
from typing import Any

import yaml

from ..edits import EditOp
from ..manifest_paths import posix
from ..node_ids import manifest_node_label, parse_label
from .global_edits import PREREQUISITE_GLOBAL_KINDS
from .plans import EditKind, PlanEdit

#: Keys of a schema YAML that only describe the nodes ``required`` already names.
#: Anything else (``sources:`` above all) can change what a model reads.
_DESCRIBING_KEYS = frozenset(
    {
        "version",
        "models",
        "seeds",
        "snapshots",
        "unit_tests",
        "semantic_models",
        "metrics",
        "saved_queries",
        "exposures",
    }
)

#: dbt's own macros and the adapters', which a project does not dispatch over the
#: way it does a package's such as ``dbt_utils``.
_INTERNAL_PACKAGES = frozenset(
    {
        "dbt",
        "dbt_postgres",
        "dbt_bigquery",
        "dbt_snowflake",
        "dbt_redshift",
        "dbt_duckdb",
        "dbt_spark",
        "dbt_databricks",
        "dbt_clickhouse",
        "clickhouse",
        "trino",
        "dbt_trino",
    }
)

#: How many entries the payload lists, and how long one dbt message may run.
MAX_PREREQUISITES = 20
_MESSAGE = 400
_NAMES = 5


def _section(manifest: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    section = manifest.get(name)
    return section if isinstance(section, Mapping) else {}


def _name_of(unique_id: str) -> str:
    """The model or node name, without a version: what an override is named."""

    parts = unique_id.split(".")
    return parts[2] if len(parts) >= 3 else unique_id


def _label(unique_id: str, node: Any) -> str:
    """The node's id (#1710): ``dim_customers.v2`` for a version, read from the
    node where it states its version and from the unique id otherwise."""

    held = node if isinstance(node, Mapping) else None
    if held is not None and held.get("version") in (None, ""):
        held = None
    return manifest_node_label(unique_id, held)


def _required_names(unique_id: str, node: Any) -> set[str]:
    """Every name a required deliverable may use for this node, lowercased: its
    node id (#1710), which is how a build requires a version (``dim_customers.v2``),
    and the file stem an edit's path gives it (``dim_customers_v2.sql``). A
    versioned model's bare base name is not one of them: it names no single node,
    so it never matches a sibling version."""

    parts = unique_id.split(".")
    if len(parts) < 3 or parts[0] == "test":
        return set()
    if parts[0] == "unit_test":
        names: set[str] = set()
        if isinstance(node, Mapping):
            name = node.get("name")
            model = node.get("model")
            if isinstance(name, str) and name:
                names.add(name.lower())
                if isinstance(model, str) and model:
                    names.add(f"{model}.{name}".lower())
        if len(parts) >= 4:
            names.add(parts[-1].lower())
            names.add(f"{parts[2]}.{parts[-1]}".lower())
        return names
    label = _label(unique_id, node)
    names = {label.lower()}
    base, version = parse_label(label)
    if version is not None:
        # dbt's own stem for a version, for a manifest that carries no path.
        names.add(f"{base}_v{version}".lower())
    path = node.get("original_file_path") if isinstance(node, Mapping) else None
    if path:
        names.add(PurePosixPath(posix(path)).stem.lower())
    return names


def _children(graph: Mapping[str, list[str]]) -> dict[str, list[str]]:
    children: dict[str, list[str]] = {}
    for node, parents in graph.items():
        for parent in parents:
            children.setdefault(parent, []).append(node)
    return children


def _reach(start: Iterable[str], edges: Mapping[str, list[str]]) -> set[str]:
    reached: set[str] = set()
    pending = list(start)
    while pending:
        current = pending.pop()
        if current in reached:
            continue
        reached.add(current)
        pending.extend(edges.get(current, ()))
    return reached


def _plan_relation(
    unique_id: str,
    graph: Mapping[str, list[str]],
    edited: set[str] | None,
) -> str:
    if edited is None or not graph:
        return "undetermined"
    if unique_id in edited:
        return "edited"
    if _reach([unique_id], graph) & edited:
        return "downstream_of_edit"
    return "independent"


def _reaches_any_node(edit: PlanEdit) -> bool:
    """Whether an edit can change a node its own path or entry does not name."""

    if edit.kind is EditKind.ORCHESTRATION_YML:
        # Not the dbt project's file (#1721): it changes no node.
        return False
    if edit.kind in PREREQUISITE_GLOBAL_KINDS or edit.op is EditOp.DELETE:
        return True
    if edit.kind is not EditKind.SCHEMA_YML:
        return False
    if edit.changed_entries is not None:
        return bool(edit.changed_entries.sources or edit.changed_entries.other)
    try:
        parsed = yaml.safe_load(edit.new_content or "")
    except yaml.YAMLError:
        return True
    return not isinstance(parsed, Mapping) or bool(set(parsed) - _DESCRIBING_KEYS)


def _edited_nodes(
    nodes: Mapping[str, Any],
    graph: Mapping[str, list[str]],
    root: str | None,
    required: list[str] | None,
    edits: list[PlanEdit] | None,
) -> set[str] | None:
    """The root project's nodes the plan edits, or None where it could reach any."""

    if edits is None or required is None:
        return None
    if any(_reaches_any_node(edit) for edit in edits):
        return None
    names = {name.lower() for name in required}
    edited = set()
    for unique_id in graph:
        parts = unique_id.split(".")
        if (
            len(parts) >= 3
            and parts[1] == root
            and names & _required_names(unique_id, nodes.get(unique_id))
        ):
            edited.add(unique_id)
    return edited


def _package_entry(node: Mapping[str, Any], install_dir: str | None) -> str | None:
    """The package YAML that documents ``node``, from its manifest ``patch_path``
    (``<package>://models/x.yml``), as a path under the project where the install
    directory is known, and as dbt writes it otherwise."""

    patch = node.get("patch_path")
    if not isinstance(patch, str) or "://" not in patch:
        return None
    package, path = patch.split("://", 1)
    if not package or not path:
        return None
    if install_dir:
        return f"{install_dir.rstrip('/')}/{package}/{posix(path)}"
    return f"{package}://{posix(path)}"


def _override_option(
    unique_id: str,
    node: Mapping[str, Any],
    nodes: Mapping[str, Any],
    install_dir: str | None = None,
) -> dict[str, Any]:
    """The ``project_override`` route for a failed package node, or why not."""

    name = str(node.get("name") or _name_of(unique_id))
    package = node.get("package_name")

    def refused(reason: str) -> dict[str, Any]:
        """The route, refused for ``reason``."""

        return {"kind": "project_override", "supported": False, "reason": reason}

    if node.get("resource_type") != "model":
        return refused(
            f"it is a {node.get('resource_type') or 'non-model node'}, and only a "
            "model can be replaced by a project model of the same name"
        )
    if node.get("language") == "python":
        return refused("it is a Python model, whose body dex cannot read to restate")
    if node.get("version") is not None:
        return refused(
            "it is a versioned model, and a same-named project model does not take "
            "over its version resolution"
        )
    readers = sorted(
        str(other.get("name") or uid)
        for uid, other in nodes.items()
        if uid != unique_id
        and isinstance(other, Mapping)
        and any(
            isinstance(ref, Mapping)
            and ref.get("name") == name
            and ref.get("package") == package
            for ref in other.get("refs") or []
        )
    )
    if readers:
        return refused(
            f"{', '.join(readers[:_NAMES])} read it as ref('{package}', '{name}'), "
            "which binds to the package's node, so disabling that node fails to "
            "compile"
        )
    how = (
        f"`dex transform repair {name}` drafts it as a plan: a project model named "
        f"{name} that restates its SQL with the repair, plus `+enabled: false` "
        f"for {name} under models.{package} in dbt_project.yml; without the "
        "disable dbt refuses two resources with one database representation"
    )
    option: dict[str, Any] = {
        "kind": "project_override",
        "supported": True,
        "repair": repair_command(name),
    }
    entry = _package_entry(node, install_dir)
    if entry is not None:
        # dbt applies the package's entry to the override, and refuses a second
        # entry the project writes for it (#1161).
        option["package_entry"] = entry
        how += (
            f". {package} documents {name} in {entry}: dbt applies that entry to "
            "the override, so the override takes no YAML entry or declaration of "
            "its own; declare the models that read it"
        )
    option["how"] = how
    return option


def repair_command(name: str) -> str:
    """The command that drafts the override of package model ``name`` (#1229)."""

    return f"dex transform repair {name}"


#: How the supported warehouses say a relation is not there, beside the
#: relation's name (#1974): DuckDB's ``Table with name x does not exist``,
#: Postgres' and Trino's ``relation "dev.x" does not exist``, Snowflake's
#: ``Object 'DEV.X' does not exist``, BigQuery's ``Table p.d.x was not
#: found`` and ``Not found: Table p:d.x``, Databricks' ``table or view
#: `d.x` cannot be found``, ClickHouse's ``Table dev.x doesn't exist``.
_MISSING_RELATION = re.compile(
    r"does not exist|doesn't exist|was not found|not found|cannot be found"
    r"|table_or_view_not_found|unknown table|no such table",
    re.IGNORECASE,
)

#: Snowflake says ``does not exist or not authorized`` for a missing object
#: and for a missing grant alike, so that wording cannot drop the repair
#: routes a grant fault needs (#1974).
_AUTHORIZATION = re.compile(
    r"not authorized|not authorised|permission|access denied"
    r"|insufficient privilege",
    re.IGNORECASE,
)

#: A suggestion names a relation the error is not about: DuckDB's ``Table
#: with name stgg does not exist! Did you mean "stg"?`` reports ``stgg``
#: missing, and only the clause before the suggestion says so.
_SUGGESTION = re.compile(r"did you mean", re.IGNORECASE)

#: ``column "stg" does not exist`` names a column that happens to share the
#: parent's name; building the parent cannot repair that reference. The
#: guard covers one optional qualifier segment (``column "rpt.stg"``).
_COLUMN_NAME = re.compile(
    r"\bcolumn\s+(?:[\"'`\[]?[A-Za-z0-9_-]+[\"'`\]]?\s*[.:]\s*)?[\"'`\[]?$",
    re.IGNORECASE,
)

#: A name after ``Referenced table`` or ``inside`` is a defect in the
#: model's SQL, not a missing relation: DuckDB's ``Referenced table "stg"
#: not found!`` is a query that aliased the table and used the old name, and
#: BigQuery's ``Name foo not found inside stg`` is a column the parent does
#: not have. Building the parent repairs neither (#1974).
_SQL_DEFECT_NAME = re.compile(
    r"\b(?:referenced\s+table|inside)\s+"
    r"(?:[\"'`\[]?[A-Za-z0-9_-]+[\"'`\]]?\s*[.:]\s*)*[\"'`\[]?$",
    re.IGNORECASE,
)

#: ClickHouse 24.3+ analyzer reports a missing relation as
#: ``Unknown table expression identifier 'dev.stg' in scope SELECT ...``,
#: placing ``unknown table`` more than 30 characters ahead of the name and
#: echoing the query right after it. Anchoring to the identifier slot
#: matches the missing table and ignores any parent named only in the
#: ``in scope`` clause (#2097).
_UNKNOWN_TABLE_EXPR = re.compile(
    r"\bunknown\s+table\s+expression\s+identifier\s+"
    r"(?:[\"'`\[]?[A-Za-z0-9_-]+[\"'`\]]?\s*[.:]\s*)*[\"'`\[]?$",
    re.IGNORECASE,
)

#: dbt prefixes node failures with the failing node and its file path
#: (``Database Error in model refunds (models/orders/refunds.sql)``).
#: Drop that header before scanning so a parent-named folder in the path
#: is not mistaken for the missing relation (#2097).
_DBT_ERROR_HEADER = re.compile(
    r"^\s*[A-Za-z][A-Za-z ]*Error\s+in\s+\w+\s+\S+\s+\([^)\r\n]+\)\s*",
    re.IGNORECASE,
)

#: Every qualifier segment before the name, outermost first:
#: ``RAW.DEV.stg``, ``proj:dev.stg`` and ``"raw"."stg"`` each carry theirs.
_QUALIFIER_CHAIN = re.compile(
    r"((?:[\"'`\[]?[A-Za-z0-9_-]+[\"'`\]]?\s*[.:]\s*)+)[\"'`\[]?$"
)


def _missing_parent(
    unique_id: str,
    message: str | None,
    graph: Mapping[str, list[str]],
    nodes: Mapping[str, Any],
) -> str | None:
    """The parent whose relation the failure says is missing, if it names one.

    A ``--for-plan`` build builds only the plan's models and reads their
    parents from dev, so a parent nobody built yet fails the child with a
    missing-relation error that is not a defect in the child's SQL (#1974).
    Only a model, seed or snapshot parent counts: a missing source is the
    loader's to land, not a dev build's to make, and an ephemeral parent
    compiles to a CTE, never a warehouse relation a build could create. The
    missing phrase must sit beside the parent's relation name, its alias
    where it has one, so a column error that merely mentions the parent does
    not claim it. The occurrence must name the relation itself:
    ``stg.shipped_at`` names a column of it, a name inside a ``Did you
    mean`` suggestion is not the
    missing relation, a name after ``Referenced table`` or ``inside`` is a
    defect in the model's SQL, and a qualified ``raw.dev.stg`` is a
    namesake where the manifest knows the parent's own database and schema.
    """

    if not message:
        return None
    message = _DBT_ERROR_HEADER.sub("", message, count=1)
    suggestion = _SUGGESTION.search(message)
    if suggestion is not None:
        message = message[: suggestion.start()]
    for parent_id in graph.get(unique_id, []):
        if not parent_id.startswith(("model.", "seed.", "snapshot.")):
            continue
        parent = nodes.get(parent_id)
        parent = parent if isinstance(parent, Mapping) else {}
        config = parent.get("config")
        if isinstance(config, Mapping) and config.get("materialized") == "ephemeral":
            continue
        # The relation is the alias where the parent has one; the model
        # name then names something else, or nothing.
        name = str(parent.get("alias") or parent.get("name") or _name_of(parent_id))
        # Outermost first, as a qualified name spells them; either may be
        # unknown, and an unknown segment cannot disprove a match.
        qualifiers = [
            str(parent[key]).lower() if parent.get(key) else None
            for key in ("database", "schema")
        ]
        for match in re.finditer(
            rf"(?<![A-Za-z0-9_-]){re.escape(name)}(?![A-Za-z0-9_-])",
            message,
            re.IGNORECASE,
        ):
            prefix = message[: match.start()]
            # ``stg.shipped_at`` is a column reference, not the relation:
            # the name is a qualifier there, not the tail.
            if re.match(r"\.[A-Za-z_\"'`\[]", message[match.end() :]):
                continue
            # ``column "stg" does not exist`` is a column sharing the
            # parent's name, and a name after ``Referenced table`` or
            # ``inside`` is a defect in the model's SQL: neither is the
            # missing relation.
            if _COLUMN_NAME.search(prefix) or _SQL_DEFECT_NAME.search(prefix):
                continue
            # Compare every qualifier segment, not only the one beside
            # the name: ``RAW.DEV.STG`` is not a parent in ``proj.dev``
            # however well its schema segment matches.
            chain = _QUALIFIER_CHAIN.search(prefix)
            if chain is not None:
                segments = re.findall(r"[A-Za-z0-9_-]+", chain.group(1))
                if any(
                    segment.lower() != qualifier
                    for segment, qualifier in zip(
                        reversed(segments), reversed(qualifiers), strict=False
                    )
                    if qualifier is not None
                ):
                    continue
            window = message[max(0, match.start() - 30) : match.end() + 50]
            if _UNKNOWN_TABLE_EXPR.search(prefix) or _MISSING_RELATION.search(window):
                return _label(parent_id, parent)
    return None


def _next(entry: Mapping[str, Any]) -> str | None:
    """The one line a truncating reader keeps: the command that repairs it."""

    if entry.get("missing_parent"):
        target = shlex.quote(str(entry.get("build_target") or "dev"))
        return f"build: dex transform build --target {target}"
    for option in entry.get("options") or ():
        if option.get("kind") == "project_override" and option.get("supported"):
            return f"repair: {option['repair']}"
    if entry.get("owner") == "project":
        return f"repair: transform plan on {entry.get('path') or entry.get('node')}"
    return None


def _dispatch_option(
    node: Mapping[str, Any], macros: Mapping[str, Any], root: str | None
) -> dict[str, Any]:
    # Walk depends_on.macros transitively: a plain wrapper that calls a
    # dispatching package macro still supports the macro_dispatch repair
    # (issue #1063). Cycle guard via seen set.
    dispatching: list[str] = []
    seen: set[str] = set()
    stack = list((node.get("depends_on") or {}).get("macros") or [])
    while stack:
        macro_id = stack.pop()
        if macro_id in seen:
            continue
        seen.add(macro_id)
        macro = macros.get(macro_id)
        if not isinstance(macro, Mapping):
            continue
        package = macro.get("package_name")
        if package in _INTERNAL_PACKAGES:
            continue
        # The project's own macro is edited directly, so it is only walked through.
        if package != root and "adapter.dispatch" in str(macro.get("macro_sql") or ""):
            dispatching.append(f"{package}.{macro.get('name')}")
        stack.extend(
            nested
            for nested in (macro.get("depends_on") or {}).get("macros") or []
            if nested not in seen
        )
    if not dispatching:
        return {
            "kind": "macro_dispatch",
            "supported": False,
            "reason": "it calls no package macro that goes through adapter.dispatch",
        }
    return {
        "kind": "macro_dispatch",
        "supported": True,
        "macros": dispatching[:_NAMES],
        "how": (
            "a project macro plus a `dispatch` search order in dbt_project.yml, "
            "where the failing logic is in one of these macros; a `dispatch` edit "
            "is classified authority_bearing and goes through admission"
        ),
    }


def _options(
    unique_id: str,
    node: Mapping[str, Any] | None,
    owner: str,
    nodes: Mapping[str, Any],
    macros: Mapping[str, Any],
    root: str | None,
    install_dir: str | None = None,
) -> list[dict[str, Any]]:
    if owner == "project":
        return [
            {
                "kind": "project_edit",
                "supported": True,
                "how": "edit it through transform plan; the project owns it",
            }
        ]
    if node is None:
        return []
    return [
        _override_option(unique_id, node, nodes, install_dir),
        _dispatch_option(node, macros, root),
        {
            "kind": "pinned_dependency",
            "supported": True,
            "how": (
                "pin a repaired revision of the package in packages.yml; a "
                "dependency source or pin edit is classified and goes through "
                "admission, and it needs a repaired revision to exist"
            ),
        },
    ]


def diagnose(
    failed: Iterable[tuple[str, str, str | None]],
    manifest: Mapping[str, Any] | None,
    *,
    required: list[str] | None = None,
    edits: list[PlanEdit] | None = None,
    previous_run: dict[str, Any] | None = None,
    install_dir: str | None = None,
    build_target: str | None = None,
) -> list[dict[str, Any]]:
    """One entry per failed node: ``(unique_id, status, message)`` in, the owner,
    plan relation, historical context, what it blocks and repair routes out.

    ``build_target`` is the target the build read its parents from, so a
    missing parent's pointer names that target rather than assuming dev:
    a project whose configured target is ``ci`` reads ``ci`` (#1974).
    """

    manifest = manifest or {}
    from .previous_build import node_context

    # Unit tests live in their own section, and they fail like any other node.
    nodes = {**_section(manifest, "nodes"), **_section(manifest, "unit_tests")}
    macros = _section(manifest, "macros")
    metadata = _section(manifest, "metadata")
    root = metadata.get("project_name")
    graph = {
        uid: list((node.get("depends_on") or {}).get("nodes") or [])
        for uid, node in nodes.items()
        if isinstance(node, Mapping)
    }
    children = _children(graph)
    edited = _edited_nodes(nodes, graph, root, required, edits)
    wanted = {name.lower(): name for name in required or []}

    out = []
    for unique_id, status, message in failed:
        parts = unique_id.split(".")
        package = parts[1] if len(parts) >= 3 else None
        node = nodes.get(unique_id)
        node = node if isinstance(node, Mapping) else None
        known = root is not None and package is not None
        owner = (
            "unknown" if not known else ("project" if package == root else "package")
        )
        blocks = sorted(
            {
                wanted[name]
                for uid in _reach([unique_id], children)
                for name in _required_names(uid, nodes.get(uid))
                if name in wanted
            }
        )
        entry: dict[str, Any] = {
            "node": _label(unique_id, node),
            "unique_id": unique_id,
            "owner": owner,
            "status": status,
            "plan_relation": _plan_relation(unique_id, graph, edited),
            "previous_run": node_context(previous_run, unique_id),
            "blocks": blocks[:MAX_PREREQUISITES],
        }
        if owner == "package":
            entry["package"] = package
        if node is not None and node.get("original_file_path"):
            entry["path"] = posix(node["original_file_path"])
        if message:
            entry["message"] = message[:_MESSAGE]
        missing_parent = _missing_parent(unique_id, message, graph, nodes)
        if missing_parent is not None:
            entry["missing_parent"] = missing_parent
            entry["build_target"] = build_target or "dev"
        if owner != "unknown":
            if missing_parent is None:
                entry["options"] = _options(
                    unique_id, node, owner, nodes, macros, root, install_dir
                )
            else:
                target = entry["build_target"]
                entry["options"] = [
                    {
                        "kind": "build_parent",
                        "supported": True,
                        "how": (
                            f"{missing_parent} is a parent of {entry['node']} and "
                            f"its relation does not exist in {target}, so this "
                            "failure is not a defect in the model's SQL: build "
                            f"{target} first (dex transform build --target "
                            f"{shlex.quote(str(target))}), then build again"
                        ),
                    }
                ]
                # Authorization wording covers a missing grant on an
                # existing parent too, and a target build does not repair
                # that: keep the usual routes beside the build (#1974).
                if message and _AUTHORIZATION.search(message):
                    entry["options"] += _options(
                        unique_id, node, owner, nodes, macros, root, install_dir
                    )
        if (pointer := _next(entry)) is not None:
            entry["next"] = pointer
        out.append(entry)
    return out
