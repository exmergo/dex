"""Where is this used: every reference to a name, and how sure dex is.

A caller renaming a column, removing a project variable, or deleting a model has
to find every use of it. A text search misses the ones that matter most, because
dbt's indirection is jinja: a ``var()`` read inside a macro body, a ``ref()``
composed from a variable, a column named only in a ``schema.yml`` test, a package
that ships a model the project shadows. Missing one is the normal outcome and the
failure is partial, so the project still compiles and the gap is found later by
somebody else.

Two properties matter more than breadth here.

**Jinja-aware.** The scan reads calls, not text, through
:func:`~..dbt_project.jinja_calls`, so a call written inside a macro counts and a
nested call is seen in its own right.

**Honest about its limits.** A reference dex cannot resolve statically is
reported as unresolved rather than dropped, and the report carries a completeness
verdict that is ``incomplete`` unless every reason to doubt it has been ruled
out. A completeness claim that is not complete is worse than no claim: it is the
one thing a caller would act on without checking.

**Which graph answers what.** This index answers for a plan not yet applied: it
reads the files as they stand, or as a plan would leave them, with no compile. The
dbt manifest answers for what runs. A plan that depends on both runs the check in
:mod:`.graph_check`, which compares this index's edges with the manifest's
``depends_on`` or an orchestrator's graph file and reports each edge on one side
only (#1714).

**The graph's nodes and edges** (#1711). Every node carries a kind, one of
:data:`GRAPH_KINDS`, and an id from :mod:`.node_ids`: a model by its label, a
seed or snapshot by its name, a source as ``source_name.table``, a semantic
model or a metric as ``semantic_model:<name>`` or ``metric:<name>``. The edges
are the ones dbt's ``depends_on.nodes`` states: each ``ref()`` and ``source()`` a
model, seed or snapshot makes (a YAML snapshot's ``relation:`` included), a
semantic model's ``model:``, a simple, cumulative or conversion metric's input
measures (an edge from the semantic model that owns each), and a ratio or
derived metric's input metrics.

**One walk, both ways** (#1712). :meth:`ReferenceIndex.above` and
:meth:`ReferenceIndex.below` walk every edge, over adjacency built once, so a
walk is linear in nodes plus edges. Both are version-aware: a ``ref()`` to a
versioned model is an edge to the version it resolves to (the latest, or the one
``v=`` pins), a version is named by its label, and the bare base name is no node.
Each answer is a :class:`Lineage`, which says whether a reference dex could not
read could change it.

Read-only and repo-only. Nothing here opens a connection, and it stays inside the
zero-extra install: ``sqlglot`` is reached lazily for column resolution and its
absence becomes a stated limit rather than a refusal.
"""

from __future__ import annotations

import ast
import csv
import logging
from collections import defaultdict, deque
from io import StringIO
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar

import yaml
from pydantic import BaseModel, Field

from . import model_versions as mv
from .dbt_project import (
    DbtProjectView,
    JinjaCall,
    _project_vars,
    jinja_calls,
    jinja_regions,
    mask_yaml_comments,
    metric_inputs,
    node_files,
    node_name,
    path_family,
    physical_column,
    semantic_yaml_entries,
    snapshot_block_owner,
    snapshot_blocks,
    yaml_documents,
)
from .dbt_project import load as load_project
from .errors import RequestError
from .node_ids import semantic_id
from .project_graph import (
    BUILT_KINDS,
    GraphEdge,
    Lineage,
    ProjectGraph,
    UnreadEdge,
)
from .results import Result, to_envelope

if TYPE_CHECKING:
    import argparse
    from collections.abc import Iterable

    from . import envelope as env
    from .engine import DexEngine

#: What a name can be used as. `model`, `seed` and `snapshot` are separate kinds
#: even though `ref()` reaches all three, because a caller renaming one needs to
#: know which it is looking at.
KINDS = (
    "model",
    "source",
    "seed",
    "snapshot",
    "macro",
    "var",
    "column",
    "semantic_model",
    "metric",
    "entity",
    "dimension",
    "measure",
)

#: What an edge is, named as ``explore lineage`` names a manifest's: a ``ref()``,
#: a ``source()``, a semantic model's ``model:``, a metric's input.
EDGE_KINDS = ("ref", "source", "semantic_model", "metric_input")

#: Jinja callees that are dbt's own and are therefore not macro references. A
#: `config()` call configures the node it sits in and names nothing; `ref`,
#: `source` and `var` are read as their own kinds above.
_BUILTIN_CALLEES = frozenset({"ref", "source", "var", "config"})

#: Statement keywords that open a definition rather than call one. `{% macro
#: foo() %}` reads as a call to `foo` to any scanner, and reporting it as a use
#: of the macro would mean every macro is used at least once by itself.
_DEFINING_KEYWORDS = ("macro", "test", "snapshot", "materialization")

RESOLVED = "resolved"
INDETERMINATE = "indeterminate"

#: The forms of a reference that is an edge of the graph: a ``ref()`` or
#: ``source()`` in SQL, Python or a YAML snapshot's ``relation:``, and a
#: metric's input. One of these dex could not read is an edge it cannot place,
#: which is what can make a walk :data:`INCOMPLETE`.
_EDGE_FORMS = frozenset(
    {
        "ref_call",
        "python_ref",
        "source_call",
        "python_source",
        "yaml_snapshot_relation",
        "metric_input_metric",
    }
)


class Reference(BaseModel):
    """One occurrence of one name in one file.

    ``kind`` is what the name is being used *as*; ``form`` is how the reference
    is *written*. They are separate because one kind arrives in several forms and
    a caller fixing them needs to know which: a column named in a ``schema.yml``
    test is edited differently from the same column selected in SQL.

    ``name`` is ``None`` exactly when ``resolution`` is ``indeterminate``: dex
    read a reference it could not resolve to a name, which is a fact about that
    call site, not about any particular target.
    """

    path: str
    line: int
    form: str
    kind: str
    name: str | None = None
    resolution: str = RESOLVED
    package: str | None = None
    note: str | None = None
    #: The node this occurrence belongs to, where the file does not say. A model's
    #: SQL file is named after its node, but a `schema.yml` holds entries for
    #: several and a semantic YAML points at one through `model:`. Lineage is
    #: answered from this, so a column documented in a shared `schema.yml` is
    #: placed in the model it documents rather than in a node called "schema".
    owner: str | None = None
    #: The package or project a two-argument `ref('x', 'm')` names first. dbt
    #: looks for `m` only there, and another dbt project (a dbt Mesh dependency)
    #: is invisible to this index, so a caller concluding that a name does not
    #: exist has to know it was qualified. Recorded only when it is a literal.
    qualifier: str | None = None
    #: The versions of a versioned model this occurrence belongs to, as labels
    #: (`dim_teams.v2`), where dex can tell (#1126). A version's file belongs to
    #: its own version, a `ref('dim_teams')` to the version it resolves to, and a
    #: column entry under the model's top-level `columns:` to every version that
    #: inherits it through `include`. ``None`` where no versioned model is
    #: involved.
    versions: list[str] | None = None


class ReferenceIndex:
    """Every reference in one project, scanned once and queried many times.

    Built from a loaded view rather than a path so it stays a pure projection
    over what the project says, and so a caller holding an already-loaded view
    (the delete guard holds one, with its own in-memory edits applied) can index
    the state it cares about rather than what is on disk.

    Installed packages are indexed too, as their own projects, because a package
    that ships a model the project shadows is a reference to that name in both
    places and reporting only one of them is how an override goes unnoticed.
    """

    def __init__(self, view: DbtProjectView, *, scan_packages: bool = True) -> None:
        self.view = view
        self.limits: list[str] = []
        #: Python models whose text dex could not read. ``dbt.ref`` reaches a
        #: model, seed, or snapshot, and ``dbt.source`` reaches a source, so
        #: those queries name the file as a limit. A var query did not miss a
        #: read by skipping the file.
        self._python_unread: list[str] = []
        self._by_name: dict[tuple[str, str], list[Reference]] = defaultdict(list)
        self._indeterminate: list[Reference] = []
        self._model_refs: dict[str, set[str]] = defaultdict(set)
        #: The same for a file that builds no node (a singular test, an analysis,
        #: a macro), by path, since one may share a model's stem. Never edges of
        #: the graph; :meth:`files_reading` answers them.
        self._file_refs: dict[str, set[str]] = defaultdict(set)
        #: The version labels each of those files reaches, by path.
        self._file_version_refs: dict[str, set[str]] = defaultdict(set)
        #: The graph's other edges (#1711), child -> parents: each ``source()``,
        #: each semantic model's ``model:``, each metric's inputs. Kept apart
        #: from ``_model_refs``, which every ``ref()`` question reads as is.
        self._graph_parents: dict[str, set[str]] = defaultdict(set)
        #: The kind of each source, semantic model and metric node, by id.
        self._graph_kinds: dict[str, str] = {}
        #: ``(parent, child)`` -> edge kind, for the edges in ``_graph_parents``.
        self._graph_edge_kinds: dict[tuple[str, str], str] = {}
        #: Semantic and metric node -> the package that declares it (``None``
        #: for the project).
        self._graph_packages: dict[str, str | None] = {}
        #: Each semantic model's measures, and the metrics read before every
        #: semantic model is known; resolved into edges once the scan is done.
        self._measure_owners: dict[str, str] = {}
        self._pending_metrics: list[tuple[str, list[str], list[str], Reference]] = []
        self._undeclared_inputs: list[tuple[str, str, str, Reference]] = []
        #: Node files (model, seed, snapshot), as the scan names their paths: a
        #: `source()` in a macro, a test or an analysis is no edge of the graph.
        self._node_paths: set[str] = set()
        #: Node -> its parents and node -> its children, every edge kind, by
        #: node id (a version by its label), built on first walk (#1712).
        #: The graph the walks read (#1713), built on first use from the scan.
        self._project_graph: ProjectGraph | None = None
        self._sqlglot_missing = False
        self._macro_args: list[tuple[str, int, str, str]] = []
        #: What each node in *this* project is, by node name. Packages are left
        #: out: the graph accessors answer questions about the project a caller
        #: can edit, and a packaged model is not one.
        self._node_kinds: dict[str, str] = {}
        #: SQL snapshot file path (package-prefixed) -> its snapshot block names
        #: when declared by ``{% snapshot %}`` blocks.
        self._file_nodes: dict[str, list[str]] = {}
        #: Names dbt resolves that no file dex edits defines: a Python model, the
        #: base name a versioned model declares in YAML, a snapshot declared in
        #: YAML. Kept out of `_by_name`, which every other query answers from,
        #: because those queries are about editable sites: a rename cannot move a
        #: `.py` file, and a removal guard keyed by kind must keep matching.
        self._declared: dict[tuple[str, str], list[Reference]] = defaultdict(list)
        #: Files and packages the scan could not read at all. Grounding uses
        #: this list to explain why it cannot rule out a missing definition;
        #: references and rewrites treat skipped YAML as an incomplete index.
        self.unread: list[str] = []
        #: Files whose SQL the column scan could not parse once its Jinja was
        #: blanked. Each also stands in ``limits`` for every existing reader.
        #: It bounds column references only: a ``var()``, ``ref()`` or macro
        #: call is found by the Jinja scan, which read these files (#1172).
        self.column_unread: list[str] = []
        #: This project's versioned models by base name, and what joins a
        #: version to the rest of the graph (#1126). No file is named after a
        #: versioned model's base name, so `ref('dim_teams')` reaches a node
        #: only through the version it resolves to: `dim_teams_v2.sql` for the
        #: latest one, or the version a `v=` pins.
        self.versions: dict[str, mv.VersionedModel] = {}
        #: Version label -> the node (file stem) that builds it.
        self._version_stems: dict[str, str] = {}
        #: Version file stem -> its label, as written and lowercased.
        self._version_labels: dict[str, str] = {}
        self._version_labels_lower: dict[str, str] = {}
        #: Version file -> its label.
        self._version_files: dict[str, str] = {}
        #: Node -> the version labels its `ref()` calls resolve to.
        self._version_refs: dict[str, set[str]] = defaultdict(set)
        #: Versioned base name -> each `path:line` whose `ref()` pins a version
        #: with an expression dex cannot read (`v=var('x')`).
        self._unread_pins: dict[str, list[str]] = defaultdict(list)
        #: Each of those ``path:line`` sites -> the node(s) that read through it,
        #: where the file does not name them (a semantic model in a YAML file, a
        #: YAML snapshot, or a SQL snapshot block). A walk places an unread pin
        #: by these nodes.
        self._unread_pin_owners: dict[str, list[str]] = defaultdict(list)
        #: Versions an unshadowed package model pins with an expression, as
        #: ``(base, site, reader)``: a limit of the walk only, never one of the
        #: project's own pins :meth:`unread_version_pins` reports (#2024).
        self._package_unread_pins: list[tuple[str, str, str]] = []

        self._scan(view, package=None)
        if scan_packages:
            self._scan_packages()
        self._resolve_metric_edges()
        self._resolve_macro_args()
        self._mark_shadowing()

    # --- querying -------------------------------------------------------------

    def kinds_of(self, name: str) -> list[str]:
        """Every kind ``name`` is used as, in :data:`KINDS` order.

        What makes ``--kind`` optional. A caller asking where ``department_name``
        is used usually does not know whether the project calls it a column, a
        var, or both, and answering only one of those is the failure this command
        exists to prevent.
        """

        kinds = [kind for kind in KINDS if self._by_name.get((kind, name))]
        if kinds or not self._is_qualified(name):
            return kinds
        if self._version_label_hits(name) is not None:
            return ["model"]
        # A dotted name is a source (`raw.orders`) as often as it is a qualified
        # column (`stg_orders.order_id`). The name as written wins; the column
        # reading is the fallback, so `raw.orders` is never answered as a column
        # called `orders` that happens to exist somewhere else.
        column = self.split_column(name)[1]
        return ["column"] if self._by_name.get(("column", column)) else []

    def references_to(self, name: str, kind: str) -> tuple[list[Reference], list[str]]:
        """Every reference to ``name`` as ``kind``, plus any limits the query adds.

        A bare column name is matched by name across the whole project and says
        so; a qualified ``model.column`` is resolved through the ``ref()`` graph,
        and occurrences of that name outside the lineage are still returned,
        marked, rather than dropped. Neither answer is silently narrowed: a
        caller who asked the imprecise question gets the imprecise answer
        labelled, which is the only version of it worth having.
        """

        if kind != "column":
            hits = list(self._by_name.get((kind, name), []))
            limits = self._python_query_limits(kind)
            label = self._version_label_hits(name) if kind == "model" else None
            if label is not None:
                hits, extra = label
                limits = [*limits, *extra]
            return hits, limits

        query_limits = (
            [
                "columns in model SQL were not read: sqlglot is not installed, so "
                "dex could not tell a column from any other identifier. Install a "
                "connector extra, or `exmergo-dex-core[sql]`, for those"
            ]
            if self._sqlglot_missing
            else []
        )
        if not self._is_qualified(name):
            return list(self._by_name.get(("column", name), [])), query_limits

        model, column = self.split_column(name)
        hits = list(self._by_name.get(("column", column), []))
        selection = self.version_selection(model)
        if selection is not None:
            versioned, labels = selection
            if not labels:
                return hits, [
                    *query_limits,
                    f"'{versioned.base}' has no version '{model.partition('.')[2]}' "
                    f"(its versions are {', '.join(versioned.labels)}), so "
                    f"'{name}' was matched by column name alone",
                ]
            roots = self.version_nodes(labels)
        elif not self._by_name.get(("model", model)) and model not in self._model_refs:
            return hits, [
                *query_limits,
                f"'{model}' is not a model in this project, so '{name}' was "
                "matched by column name alone",
            ]
        else:
            roots = {model}
        attributed, reached = self._attribute(hits, roots)
        return attributed, [*query_limits, *self.version_pin_limits(reached)]

    def spelled(self, name: str, kind: str) -> set[str]:
        """Every case the project writes ``name`` in, as ``kind``."""

        wanted = name.casefold()
        return {
            written
            for held, written in self._by_name
            if held == kind and written.casefold() == wanted
        }

    def _version_label_hits(
        self, name: str
    ) -> tuple[list[Reference], list[str]] | None:
        """Where a version label (``dim_teams.v2``) is used as a model: the file
        that builds it and the ``ref()`` calls that resolve to it. ``None`` where
        ``name`` labels no version this project declares."""

        base, v = mv.split_label(name)
        model = mv.lookup(self.versions, base) if v is not None else None
        found = model.version(v) if model is not None and v is not None else None
        if model is None or found is None:
            return None
        hits = [
            reference
            for reference in self._by_name.get(("model", model.base), [])
            if reference.versions == [found.label]
        ]
        for node in self.version_nodes([found.label]):
            hits.extend(
                reference
                for reference in self._by_name.get(("model", node), [])
                if reference.form == "definition"
            )
        return hits, self.version_pin_limits({found.label})

    def version_pin_limits(self, labels: set[str]) -> list[str]:
        """A limit for each ``ref()`` that pins a version of a model these
        versions belong to with an expression dex cannot read: it may read any
        of them, so no answer about one version is complete."""

        bases = sorted({mv.split_label(label)[0] for label in labels})
        return [
            f"{where}: a `ref()` to '{base}' pins its version with an expression "
            "dex cannot read, so dex cannot tell which version it reads"
            for base in bases
            for where in self._unread_pins.get(base, [])
        ]

    def _attribute(
        self, hits: list[Reference], roots: set[str]
    ) -> tuple[list[Reference], set[str]]:
        """Each column hit marked in or out of the lineage of ``roots``, and with
        the versions it reaches the column through; and the versions in that
        lineage.

        A hit in a YAML entry of a versioned model is placed by the versions the
        entry applies to, since the file it sits in builds none of them. Any
        other hit is placed by the node it belongs to, and attributed to each
        version in the lineage whose own lineage reaches that node.
        """

        lineage = self._files_below(roots)
        reached = {
            label: self._files_below({stem})
            for label, stem in self._version_stems.items()
            if stem in lineage
        }
        out = []
        for hit in hits:
            if hit.versions is not None and hit.form != "select_column":
                attributed = [label for label in hit.versions if label in reached]
                inside = bool(attributed)
            else:
                owner = (
                    self.reader_of(hit.path)
                    if hit.form in ("select_column", "macro_arg_column")
                    else hit.owner or node_name(hit.path)
                )
                inside = owner in lineage
                attributed = sorted(
                    label for label, nodes in reached.items() if owner in nodes
                )
            update: dict[str, Any] = {
                "note": "lineage_resolved" if inside else "same_name_elsewhere"
            }
            if attributed:
                update["versions"] = attributed
            out.append(hit.model_copy(update=update))
        return out, set(reached)

    def _files_below(self, roots: set[str]) -> set[str]:
        """``roots``, every node below them and the files that read one, a version
        by the file stem that builds it, each as :meth:`reader_of` names it."""

        found = set(roots)
        for root in roots:
            found.update(self.stem_of(node) for node in self.below(root).nodes)
        return found | self.files_reading(found)

    def split_column(self, name: str) -> tuple[str, str]:
        """``model.column`` as ``(model, column)``, reading ``dim_teams.v2.x`` as
        version ``dim_teams.v2``'s column ``x`` where ``dim_teams`` is versioned.
        """

        first, _, rest = name.partition(".")
        model = mv.lookup(self.versions, first)
        if model is not None:
            # Longest first, so `dim_teams.v1.5.x` is version 1.5's column.
            for label in sorted(model.labels, key=len, reverse=True):
                written = f"{first}.{label.partition('.')[2]}."
                if name.startswith(written):
                    return written[:-1], name[len(written) :]
        label, dot, column = rest.partition(".")
        if (
            dot
            and model is not None
            and mv.split_label(f"{first}.{label}")[1] is not None
        ):
            return f"{first}.{label}", column
        return first, rest

    def version_selection(
        self, node: str
    ) -> tuple[mv.VersionedModel, list[str]] | None:
        """The versioned model ``node`` names and the versions it selects.

        A base name (``dim_teams``) selects every version and a label
        (``dim_teams.v2``) that one, as ``--select`` does; an unknown version
        selects none. ``None`` where ``node`` names no versioned model, including
        a version's own file stem, which is an ordinary node of the graph.
        """

        base, v = mv.split_label(node)
        model = mv.lookup(self.versions, base)
        if model is None:
            return None
        if v is None:
            return model, model.labels
        found = model.version(v)
        return model, [found.label] if found else []

    def version_nodes(self, labels: list[str]) -> set[str]:
        """The nodes (file stems) that build these versions."""

        return {
            self._version_stems[label]
            for label in labels
            if label in self._version_stems
        }

    def versions_named(self, name: str, kind: str) -> list[str] | None:
        """The versions a ``model`` or qualified ``column`` query selects, or
        ``None`` where it names no versioned model."""

        if kind == "column":
            if not self._is_qualified(name):
                return None
            name = self.split_column(name)[0]
        elif kind != "model":
            return None
        selection = self.version_selection(name)
        return selection[1] if selection is not None else None

    def references_from(
        self, paths: set[str] | frozenset[str]
    ) -> tuple[list[Reference], list[Reference]]:
        """Every reference written *in* these files, resolved and indeterminate.

        The inverse of :meth:`references_to`, and the question a caller grounding
        one change asks: not "who points at this name" but "what does this file
        point at". Both halves come back, because a file whose only unread
        reference is a dynamic ``{{ ref(var('x')) }}`` has a dependency dex knows
        exists and cannot name, and dropping it would report that file as fully
        resolved.

        A definition is not a reference to itself, so the forms that only declare
        a name are excluded; what is left is what the file depends on.
        """

        wanted = set(paths)
        resolved = [
            reference
            for bucket in self._by_name.values()
            for reference in bucket
            if reference.path in wanted
            and reference.form not in ("definition", "project_yml_var")
        ]
        resolved.sort(key=lambda r: (r.path, r.line, r.kind, r.name or ""))
        indeterminate = sorted(
            (r for r in self._indeterminate if r.path in wanted),
            key=lambda r: (r.path, r.line, r.kind),
        )
        return resolved, indeterminate

    def indeterminate_for(self, kind: str) -> list[Reference]:
        """Unresolved references that could have been references of ``kind``.

        These are why a report says ``incomplete``. A ``{{ ref(var('x')) }}``
        names a model dex cannot read, so it belongs in the answer to every
        question about a model, and belongs in none about a macro.
        """

        return [ref for ref in self._indeterminate if ref.kind == kind]

    def readers_of(self, relation: str, *, packages: bool = False) -> list[str]:
        """Files in this project that read ``relation`` through ``ref()`` or
        ``source()``, sorted. ``packages`` also counts the files of installed
        packages, where the index scanned them, for a lineage question that
        crosses into a package (#1155).

        ``relation`` is matched the way a model's SQL is rendered for reading:
        by the last argument, so ``orders`` is read by ``ref('orders')``,
        ``ref('pkg', 'orders')`` and ``source('raw', 'orders')`` alike. An
        unresolved call is not here; :meth:`indeterminate_for` has it.
        """

        wanted = relation.lower()
        paths = set()
        for (kind, name), references in self._by_name.items():
            if kind == "source":
                if name.rsplit(".", 1)[-1].lower() != wanted:
                    continue
            elif name.lower() != wanted:
                continue
            paths.update(
                reference.path
                for reference in references
                if reference.form in ("ref_call", "source_call")
                and (
                    reference.package is None
                    # A package file reads for the project only where the
                    # project does not shadow the model it defines.
                    or (
                        packages
                        and not self._project_defines(
                            reference.owner or node_name(reference.path)
                        )
                    )
                )
            )
        return sorted(paths)

    # --- the walk (#1712) -----------------------------------------------------

    def above(
        self,
        node: str,
        *,
        depth: int | None = None,
        kinds: tuple[str, ...] | None = None,
    ) -> Lineage:
        """Everything ``node`` reads, transitively: the models, seeds and
        snapshots it ``ref()``s, the sources they read, and a semantic model's
        model or a metric's inputs.

        Version-aware: ``ref('dim_customers')`` reaches the latest version and
        ``ref('dim_customers', v=1)`` the first, each by its label. ``node`` may
        be a node id, a version's file stem, or a versioned model's bare name,
        which starts from every version, as ``--select`` reads it. ``depth``
        stops after that many edges (``1`` is what ``node`` reads directly);
        ``kinds`` narrows what is returned, never what the walk crosses.
        """

        return self.graph().above(node, depth=depth, kinds=kinds)

    def below(
        self,
        node: str,
        *,
        depth: int | None = None,
        kinds: tuple[str, ...] | None = None,
    ) -> Lineage:
        """Everything that reads ``node``, transitively: the models that
        ``ref()`` it, and the semantic models and metrics on those. The other
        direction from :meth:`above`, read the same way."""

        return self.graph().below(node, depth=depth, kinds=kinds)

    def node_id(self, name: str) -> str:
        """``name`` as a node of the walk: a version's file stem as its label,
        anything else as written. A versioned model's bare name is returned as
        written, and is no node."""

        label = self._version_labels.get(name)
        if label is None:
            label = self._version_labels_lower.get(name.lower())
        return label or name

    def stem_of(self, node: str) -> str:
        """The file stem that builds node ``node``: a version label's file, or
        ``node`` itself where it names no version."""

        return self._version_stems.get(node, node)

    def spellings(self, node: str) -> set[str]:
        """Every name node ``node`` answers to: itself, the file stem that
        builds it, and for a versioned model's default version its bare name,
        which a ``ref()`` without ``v=`` reaches."""

        names = {node, self.stem_of(node)}
        base, version = mv.split_label(node)
        model = mv.lookup(self.versions, base) if version is not None else None
        if model is not None and model.default_label == node:
            names.add(model.base)
        return names

    def read_by(self, reader: str, name: str) -> str | None:
        """The node ``reader``'s ``ref()`` to ``name`` reaches, read from the
        reader's own calls: for a versioned model, the one version they reach
        (a ``v=`` pin included). ``None`` where they reach none, more than one,
        or pin one dex cannot read, since no version can then be named."""

        model = mv.lookup(self.versions, name)
        if model is None:
            return self.node_id(name)
        stem = self.stem_of(self.node_id(reader))
        if any(
            stem
            in self._unread_pin_owners.get(
                site, [self.reader_of(site.rpartition(":")[0])]
            )
            for site in self._unread_pins.get(model.base, ())
        ):
            return None
        labels = [
            label for label in self._version_refs.get(stem, ()) if label in model.labels
        ]
        return labels[0] if len(labels) == 1 else None

    def edge_node(self, name: str) -> str:
        """The node a ``ref()`` to ``name`` reaches: a versioned model's bare
        name as its default version, a version's stem as its label, anything
        else as written."""

        model = mv.lookup(self.versions, name)
        if model is not None and model.default_label is not None:
            return model.default_label
        return self.node_id(name)

    def reader_of(self, path: str) -> str:
        """What the file at ``path`` is called among those that read a column:
        its stem where it builds a node, else the path itself, so a test, an
        analysis or a macro is never taken for a model of the same name."""

        if path in self._node_paths or path.endswith(".py"):
            return node_name(path)
        return path

    def files_reading(self, stems: set[str]) -> set[str]:
        """The files that ``ref()`` one of the nodes ``stems`` name and build no
        node themselves: singular tests, analyses and macros, by path.

        They are not in :meth:`below`, since nothing dbt builds reads through
        them, but a change to a column they read breaks them all the same.
        """

        return {
            path
            for path, reads in self._file_refs.items()
            for parent in reads
            for target in self._edge_targets(
                self._file_version_refs.get(path, ()),
                parent,
                mv.lookup(self.versions, parent),
            )
            if self.stem_of(target) in stems
        }

    def graph(self) -> ProjectGraph:
        """This project's graph (#1713), read from the scan and built once: the
        nodes every walk crosses, by node id, and the edges dex could not read.

        A ``ref()`` to a versioned model's bare name is an edge to the versions
        the reading node's ``ref()`` calls resolve to (#1126), so the bare name
        is never a node; a version's file stem and the bare name are aliases a
        walk starts from. A version pinned by an expression is no edge to any
        version, and is an unread edge bounded by that model's versions.
        """

        if self._project_graph is None:
            self._project_graph = self._build_graph()
        return self._project_graph

    def _build_graph(self) -> ProjectGraph:
        versioned = {base.lower(): model for base, model in self.versions.items()}
        edges: list[GraphEdge] = []
        for store in (self._model_refs, self._graph_parents):
            for child, reads in store.items():
                node = self.node_id(child)
                if node.lower() in versioned:
                    # A versioned model's unsuffixed file no version builds:
                    # dbt reads it as no model, so it reads nothing.
                    continue
                for parent in reads:
                    model = versioned.get(parent.lower()) if versioned else None
                    kind = self._graph_edge_kinds.get((parent, child), "ref")
                    edges.extend(
                        GraphEdge(target, node, kind)
                        for target in self._edge_targets(
                            self._version_refs.get(child, ()), parent, model
                        )
                        if target != node
                    )
        names = (
            {
                node
                for node in map(self.node_id, self._node_kinds)
                # The bare name of a versioned model is an alias, never a node,
                # even where an unsuffixed file no version builds is on disk.
                if node.lower() not in versioned
            }
            | set(self._graph_kinds)
            | {self.node_id(stem) for stem in self.python_models()}
            | {e.parent for e in edges}
            | {e.child for e in edges}
        )
        aliases: dict[str, list[str]] = {
            stem: [label] for stem, label in self._version_labels.items()
        }
        for model in self.versions.values():
            aliases[model.base] = list(model.labels)
            # A label is a node; as an alias it is also found in any case, as
            # a versioned model's base is.
            aliases.update((label, [label]) for label in model.labels)
        return ProjectGraph(
            {name: self.graph_kind(name) for name in names},
            edges,
            # A versioned model's unsuffixed file no version builds is no node,
            # so nothing it writes is unread lineage of one.
            unread=[
                edge
                for edge in self._unread_edges()
                if edge.node.lower() not in versioned
            ],
            aliases=aliases,
        )

    def _unread_edges(self) -> list[UnreadEdge]:
        """Every edge dex could not read, placed in the node it is written in:
        each unresolved ``ref()``, ``source()`` or metric input (a ``source()``
        only in a node's own file, where a resolved one is an edge), each
        version pinned by an expression, and each Python model not read."""

        out = [
            UnreadEdge(
                node=self.node_id(reference.owner or node_name(reference.path)),
                path=reference.path,
                line=reference.line,
                form=reference.form,
                kind=reference.kind,
            )
            for reference in self._indeterminate
            if reference.form in _EDGE_FORMS
            and (reference.form != "source_call" or reference.path in self._node_paths)
        ]
        # A pin is a node's only where that node's own file writes it, or where
        # the scan placed it (a YAML snapshot's, a semantic model's): one in a
        # macro, a test or an analysis is read by whoever calls it (#2024).
        built = self._node_paths | set(self.python_models().values())
        pins: list[tuple[str, str, str | None]] = [
            (base, site, owner)
            for base, where in sorted(self._unread_pins.items())
            for site in where
            for owner in (self._unread_pin_owners.get(site) or (None,))
        ]
        # Recorded only for a file that builds a node, so its reader is one.
        pins.extend(
            (base, site, self.node_id(reader))
            for base, site, reader in self._package_unread_pins
        )
        for base, site, owner in pins:
            model = mv.lookup(self.versions, base)
            among = frozenset(model.labels) if model is not None else frozenset()
            path, _, line = site.rpartition(":")
            if owner is None and path not in built:
                continue
            out.append(
                UnreadEdge(
                    node=owner or self.node_id(node_name(path)),
                    path=path,
                    line=int(line) if line.isdigit() else 1,
                    form="version_pin",
                    among=among,
                    note=f"{site} pins a version of '{base}' with an "
                    "expression dex cannot read",
                )
            )
        out.extend(
            UnreadEdge(
                node=self.node_id(node_name(path)),
                path=path,
                form="python_model",
                note=f"{path} is a Python model whose ref() and source() calls "
                "dex did not read",
            )
            for path in self._python_unread
        )
        return out

    def _edge_targets(
        self,
        reached: Iterable[str],
        parent: str,
        model: mv.VersionedModel | None,
    ) -> list[str]:
        """The nodes a ``ref()`` to ``parent`` reaches, for a reader whose own
        calls reach the version labels ``reached``."""

        if model is None:
            return [self.node_id(parent)]
        labels = set(model.labels)
        return sorted(label for label in reached if label in labels)

    def graph_kind(self, node: str) -> str | None:
        """The kind of graph node ``node`` is, one of :data:`GRAPH_KINDS`, or
        ``None`` where the index read no definition of it (a name a ``ref()``
        reaches that nothing in the project or its packages defines, or a
        versioned model's bare base name, which is no node)."""

        kind = (
            self._graph_kinds.get(node)
            or self._node_kinds.get(node)
            or self._node_kinds.get(self.stem_of(node))
        )
        if kind is not None:
            return kind
        for candidate in BUILT_KINDS:
            if self.declarations_of(node, (candidate,)):
                return candidate
        return None

    def graph_package(self, node: str) -> str | None:
        """The installed package that declares semantic model or metric
        ``node``, or ``None`` for the project's own (and any other node)."""

        return self._graph_packages.get(node)

    def semantic_nodes(self) -> list[tuple[str, str, str | None]]:
        """Every semantic model and metric node, as ``(id, kind, package)``,
        sorted; ``package`` is ``None`` for the project's own. A metric with no
        edge (one whose inputs nothing declares) is listed too."""

        return sorted(
            (node, kind, self._graph_packages.get(node))
            for node, kind in self._graph_kinds.items()
            if kind in ("semantic_model", "metric")
        )

    def semantic_edges(self) -> list[tuple[str, str, str, str | None]]:
        """Every edge into a semantic model or a metric, as ``(parent, child,
        edge kind, package)``, sorted. A semantic model's parent is the model it
        reads, by the version label where it reads a version of this project's
        versioned model; ``package`` is the one declaring the child, ``None``
        for the project. The graph check (:mod:`.graph_check`) compares these
        with the manifest's."""

        rows = []
        for (parent, child), kind in self._graph_edge_kinds.items():
            if self._graph_kinds.get(child) not in ("semantic_model", "metric"):
                continue
            labels = (
                sorted(self._version_refs.get(child, ()))
                if mv.lookup(self.versions, parent) is not None
                else []
            )
            package = self._graph_packages.get(child)
            rows.extend((name, child, kind, package) for name in labels or [parent])
        return sorted(rows, key=lambda row: (row[1], row[0]))

    def node_reads(self) -> list[Reference]:
        """Every resolved ``ref()`` and ``source()`` call in this project's own
        files (SQL, Python and YAML alike), in scan order. The graph check
        (:mod:`.graph_check`) reads its edges from here; a reference dex could
        not resolve is in :meth:`indeterminate_for`."""

        return [
            reference
            for references in self._by_name.values()
            for reference in references
            if reference.package is None
            and reference.form
            in (
                "ref_call",
                "source_call",
                "python_ref",
                "python_source",
                "yaml_snapshot_relation",
            )
        ]

    def project_node_kinds(self) -> dict[str, str]:
        """Each node file this project holds, by node name (its stem, or each
        block name for a SQL snapshot): ``model``, ``seed`` or ``snapshot``.
        Python models are not here (dex does not read them as files it edits);
        :meth:`python_models` has them."""

        return dict(self._node_kinds)

    def nodes_in_file(self, path: str) -> list[str]:
        """The graph node names built by ``path`` (snapshot block names when the
        file declares ``{% snapshot %}`` blocks, else its file stem)."""

        names = self._file_nodes.get(path)
        return list(names) if names else [node_name(path)]

    def python_models(self) -> dict[str, str]:
        """This project's Python models: node name -> file path."""

        return {
            name: reference.path
            for (kind, name), references in self._declared.items()
            if kind == "model"
            for reference in references
            if reference.form == "python_model" and reference.package is None
        }

    def version_label_of_file(self, path: str) -> str | None:
        """The version label a model file builds (``dim_teams.v2``), or ``None``
        for a file that builds no version."""

        return self._version_files.get(path)

    def unread_version_pins(self) -> dict[str, list[str]]:
        """Versioned base name -> each ``path:line`` whose ``ref()`` pins a
        version with an expression dex cannot read."""

        return {base: list(where) for base, where in self._unread_pins.items()}

    @property
    def python_unread(self) -> list[str]:
        """Python models whose ``ref()`` and ``source()`` calls were not read."""

        return list(self._python_unread)

    def node_kind(self, node: str) -> str | None:
        """What this project builds ``node`` as, or ``None`` if it does not.

        ``None`` covers both a name the project never defines and one only an
        installed package defines, which are the same answer to the only question
        asked of this: whether dex may propose an edit to it. A version label
        is the version's file (#1712).
        """

        return self._node_kinds.get(node) or self._node_kinds.get(self.stem_of(node))

    def _add_edge(
        self,
        path: str,
        target: str,
        *,
        package: str | None,
        source: str | None = None,
    ) -> None:
        """Record that the node ``path`` defines reads ``target`` through ``ref()``.

        A package model the project shadows with its own of the same name is
        not the node dbt builds (#1155): its edges would otherwise merge into
        the project's node, which is keyed by the same name, and claim lineage
        the project's SQL never states. The project is scanned first, so its
        nodes are known by the time a package's are read.
        """

        source = source or node_name(path)
        if source == target:
            return
        if package is not None and self._project_defines(source):
            return
        self._model_refs[source].add(target)
        self._project_graph = None

    def _add_source_edge(self, source: str, child: str, package: str | None) -> None:
        """Record that node ``child`` reads source ``source`` (#1711), with the
        shadowing rule :meth:`_add_edge` applies to a package's ``ref()``."""

        if package is not None and self._project_defines(child):
            return
        self._graph_kinds.setdefault(source, "source")
        self._add_graph_edge(source, child, "source")

    def _add_graph_edge(self, parent: str, child: str, kind: str) -> None:
        if parent == child:
            return
        self._graph_parents[child].add(parent)
        self._graph_edge_kinds.setdefault((parent, child), kind)
        self._project_graph = None

    def _project_defines(self, name: str) -> bool:
        """Whether this project, rather than an installed package, defines the
        node ``name``: a model, seed or snapshot file, or a Python model, a
        versioned model's base name or a snapshot declared in YAML (#1155).

        A package model of that name is then shadowed, so it is no node dbt
        builds, and nothing it reads or ``ref()``s is the project's lineage.
        """

        if name in self._node_kinds:
            return True
        return any(
            reference.package is None
            for kind in ("model", "seed", "snapshot")
            for reference in self._declared.get((kind, name), ())
        )

    def defined_nodes(self) -> list[str]:
        """Every model, seed and snapshot name the project or an installed
        package defines, sorted. A package node the project shadows is one
        name, as it is one node dbt builds."""

        names = set(self._node_kinds)
        for kind, name in list(self._by_name) + list(self._declared):
            if kind in ("model", "seed", "snapshot") and self.declarations_of(
                name, (kind,)
            ):
                names.add(name)
        return sorted(names)

    def package_node_kind(self, node: str) -> tuple[str, str] | None:
        """``(kind, package)`` for a node only an installed package defines.

        The counterpart of :meth:`node_kind` for a lineage question (#1155): a
        packaged model is no node dex edits, but it is one the project reads, so
        its ``ref()`` edges are walked the same way. ``None`` where the project
        defines the name itself (its override wins, a Python model or a versioned
        base name included) or nothing does, and always when the index was built
        without scanning packages.
        """

        if self._project_defines(node):
            return None
        for kind in ("model", "seed", "snapshot"):
            for reference in self.definitions_of(node, kind):
                if reference.package is not None:
                    return kind, reference.package
        return None

    def package_file_of(self, node: str) -> str | None:
        """The file an installed package defines ``node`` in, relative to the
        project, or ``None``."""

        found = self.package_node_kind(node)
        if found is None:
            return None
        for reference in self.definitions_of(node, found[0]):
            if reference.package == found[1]:
                return reference.path
        return None

    def definitions_of(self, name: str, kind: str) -> list[Reference]:
        """Every place ``name`` is *defined* as ``kind``, project and packages.

        Two definitions with a package among them is a shadow, which is why this
        does not collapse to a single answer.
        """

        return [
            reference
            for reference in self._by_name.get((kind, name), [])
            if reference.form in ("definition", "project_yml_var")
        ]

    def declarations_of(self, name: str, kinds: tuple[str, ...]) -> list[Reference]:
        """Every place dbt would find ``name`` declared as any of ``kinds``.

        Wider than :meth:`definitions_of`, which answers for the files a rename or
        a removal edits. This also counts what dbt resolves and dex does not edit:
        a Python model, a versioned model's base name, a snapshot declared in
        YAML, and the measures, dimensions and entities a semantic model declares.
        It answers "does this name exist", and keeping it a separate query is what
        lets that answer widen without moving what ``transform references``
        reports or what the rename guards match.
        """

        found: list[Reference] = []
        for kind in kinds:
            found.extend(self.definitions_of(name, kind))
            found.extend(self._declared.get((kind, name), []))
            found.extend(
                reference
                for reference in self._by_name.get((kind, name), [])
                if reference.form in ("semantic_definition", "semantic_entity_ref")
            )
        return found

    @staticmethod
    def _is_qualified(name: str) -> bool:
        return "." in name

    # --- scanning -------------------------------------------------------------

    def _record(self, reference: Reference) -> None:
        if reference.resolution == INDETERMINATE or reference.name is None:
            self._indeterminate.append(reference)
            return
        self._by_name[(reference.kind, reference.name)].append(reference)

    def _scan(
        self, view: DbtProjectView, *, package: str | None, prefix: str = ""
    ) -> None:
        nodes = node_files(view)
        self._node_paths.update(f"{prefix}{path}" for path in nodes)
        file_blocks: dict[str, list[tuple[int, str, int]]] = {}
        file_def_lines: dict[str, dict[str, int]] = {}
        file_names: dict[str, list[str]] = {}
        file_node_kinds: dict[str, str] = {}
        for raw_path in sorted(nodes):
            kind = self._node_kind(view, raw_path)
            blocks: list[tuple[int, str, int]] = []
            if kind == "snapshot" and raw_path.endswith(".sql"):
                blocks = snapshot_blocks(view.files[raw_path].content)
            if blocks:
                names = list(dict.fromkeys(name for _start, name, _line in blocks))
                def_lines: dict[str, int] = {}
                for _start, name, line in blocks:
                    def_lines.setdefault(name, line)
                file_blocks[raw_path] = blocks
                self._file_nodes[f"{prefix}{raw_path}"] = names
            else:
                names = [node_name(raw_path)]
                def_lines = {names[0]: 1}
            file_names[raw_path] = names
            file_def_lines[raw_path] = def_lines
            for name in names:
                file_node_kinds[name] = kind
        if package is None:
            self._node_kinds = dict(file_node_kinds)
            self.versions = mv.version_map(
                {raw: source.content for raw, source in view.files.items()},
                view.model_paths,
            )
            for model in self.versions.values():
                for item in model.versions:
                    if item.file is not None and item.stem is not None:
                        self._version_stems[item.label] = item.stem
                        self._version_labels[item.stem] = item.label
                        self._version_labels_lower[item.stem.lower()] = item.label
                        self._version_files[item.file] = item.label
        documents = yaml_documents(view)
        node_kinds = {
            **self._declared_node_kinds(documents),
            **file_node_kinds,
        }
        for raw_path, source in sorted(view.files.items()):
            path = f"{prefix}{raw_path}"
            family = path_family(Path(view.root), raw_path, view)
            if raw_path in nodes:
                for name in file_names[raw_path]:
                    self._record(
                        Reference(
                            path=path,
                            line=file_def_lines[raw_path].get(name, 1),
                            form="definition",
                            kind=node_kinds[name],
                            name=name,
                            package=package,
                        )
                    )
            if path.endswith(".sql"):
                self._scan_sql(
                    source.content,
                    path,
                    node_kinds,
                    package=package,
                    blocks=file_blocks.get(raw_path, ()),
                )
            elif family == "seed" and path.endswith(".csv"):
                self._scan_seed_header(source.content, path, package=package)
            elif path.endswith((".yml", ".yaml")):
                self._scan_yaml_calls(source.content, path, package=package)
        # The loader reads SQL only, so a Python model's name usually comes
        # from the file on disk. `dbt.ref` and `dbt.source` in that file are
        # reads of other nodes and are indexed here. The model itself stays a
        # declaration, because dex does not edit `.py`.
        #
        # Rename/remove guards overlay edits into ``view.files``, including
        # Python paths they deleted or rewrote. When the view carries any
        # ``.py`` entry, that set is authoritative so an in-memory plan is not
        # contradicted by the on-disk file the plan has not applied yet.
        root = Path(view.root)
        overlay_python = sorted(path for path in view.files if path.endswith(".py"))
        if overlay_python:
            for raw_path in overlay_python:
                self._scan_python_model_content(
                    view.files[raw_path].content,
                    path=f"{prefix}{raw_path}",
                    package=package,
                    node_kinds=node_kinds,
                )
        else:
            for model_path in view.model_paths:
                for python in sorted((root / model_path).rglob("*.py")):
                    self._scan_python_model(
                        python,
                        root=root,
                        prefix=prefix,
                        package=package,
                        node_kinds=node_kinds,
                    )
        self._scan_yaml(
            view, node_kinds, documents=documents, package=package, prefix=prefix
        )
        self._scan_project_vars(view, package=package, prefix=prefix)

    def _python_query_limits(self, kind: str) -> list[str]:
        if kind not in ("model", "source", "seed", "snapshot"):
            return []
        return list(self._python_unread)

    def _scan_python_model(
        self,
        python: Path,
        *,
        root: Path,
        prefix: str,
        package: str | None,
        node_kinds: dict[str, str],
    ) -> None:
        path = f"{prefix}{python.relative_to(root).as_posix()}"
        try:
            content = python.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            self._declared[("model", python.stem)].append(
                Reference(
                    path=path,
                    line=1,
                    form="python_model",
                    kind="model",
                    name=python.stem,
                    package=package,
                )
            )
            self._python_unread.append(
                f"{path}: the Python model could not be read, so its ref() and "
                "source() calls were not read"
            )
            return
        self._scan_python_model_content(
            content, path=path, package=package, node_kinds=node_kinds
        )

    def _scan_python_model_content(
        self,
        content: str,
        *,
        path: str,
        package: str | None,
        node_kinds: dict[str, str],
    ) -> None:
        stem = node_name(path)
        self._declared[("model", stem)].append(
            Reference(
                path=path,
                line=1,
                form="python_model",
                kind="model",
                name=stem,
                package=package,
            )
        )
        calls = _python_relation_calls(content)
        if calls is None:
            self._python_unread.append(
                f"{path}: the Python model could not be parsed, so its ref() and "
                "source() calls were not read"
            )
            return
        for callee, line, args, version in calls:
            self._record_python_relation(
                callee, line, args, path, node_kinds, package=package, version=version
            )

    def _record_python_relation(
        self,
        callee: str,
        line: int,
        args: tuple[str | None, ...],
        path: str,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        version: str | None = None,
    ) -> None:
        """One ``dbt.ref`` or ``dbt.source`` call, recorded like a jinja call.

        The last argument names the relation, which is the same rule
        ``_record_call`` uses for ``ref('pkg', 'model')``. An argument that is
        not a string literal leaves the call unresolved rather than dropped.
        """

        if callee == "ref":
            target = args[-1] if args else None
            self._record(
                Reference(
                    path=path,
                    line=line,
                    form="python_ref",
                    kind=node_kinds.get(target or "", "model"),
                    name=target,
                    resolution=RESOLVED if target else INDETERMINATE,
                    package=package,
                    qualifier=args[0] if target and len(args) > 1 else None,
                    versions=self._ref_versions(
                        path, line, target, version, package=package
                    ),
                )
            )
            if target:
                self._add_edge(path, target, package=package)
            return
        resolved = len(args) >= 2 and None not in args[-2:]
        self._record(
            Reference(
                path=path,
                line=line,
                form="python_source",
                kind="source",
                name=f"{args[-2]}.{args[-1]}" if resolved else None,
                resolution=RESOLVED if resolved else INDETERMINATE,
                package=package,
            )
        )
        if resolved:
            self._add_source_edge(f"{args[-2]}.{args[-1]}", node_name(path), package)

    @staticmethod
    def _node_kind(view: DbtProjectView, path: str) -> str:
        family = path_family(Path(view.root), path, view)
        return family if family in ("seed", "snapshot") else "model"

    @staticmethod
    def _declared_node_kinds(
        documents: list[tuple[dict[str, Any], str]],
    ) -> dict[str, str]:
        kinds: dict[str, str] = {}
        for parsed, _raw_path in documents:
            for key, kind, marker in (
                ("models", "model", "versions"),
                ("snapshots", "snapshot", "relation"),
            ):
                for entry in _dicts(parsed.get(key)):
                    name = entry.get("name")
                    if isinstance(name, str) and entry.get(marker):
                        kinds.setdefault(name, kind)
        return kinds

    def _scan_sql(
        self,
        content: str,
        path: str,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        blocks: list[tuple[int, str, int]] | tuple[tuple[int, str, int], ...] = (),
    ) -> None:
        regions, masked = jinja_regions(content)
        defined: set[int] = set()
        for region in regions:
            keyword = region.body.strip().lstrip("-").strip().split("(")[0].split()
            if (
                region.kind == "statement"
                and keyword
                and keyword[0] in _DEFINING_KEYWORDS
                and region.calls
            ):
                first = region.calls[0]
                defined.add(id(first))
                if keyword[0] in ("macro", "materialization", "test"):
                    self._record(
                        Reference(
                            path=path,
                            line=first.line,
                            form="definition",
                            kind="macro",
                            name=first.callee,
                            package=package,
                        )
                    )

        block_list = list(blocks)
        for region in regions:
            for call in region.calls:
                if id(call) in defined:
                    continue
                at = call.callee_span[0] if call.callee_span else region.start
                owner = snapshot_block_owner(block_list, at) if block_list else None
                self._record_call(
                    call,
                    path,
                    node_kinds,
                    package=package,
                    text=masked,
                    owner=owner,
                )

        self._scan_columns(content, path, package=package)

    def _record_call(
        self,
        call: JinjaCall,
        path: str,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        text: str = "",
        owner: str | None = None,
    ) -> None:
        if call.callee == "config":
            return
        if call.callee == "ref":
            # ref('pkg', 'model') and source('name', 'table') both name the
            # relation last, which is the rule the row-attribution renderer
            # already relies on. Reading the first argument instead is what the
            # older regex did, and it silently reported the package as the model.
            target = call.args[-1] if call.args else None
            self._record(
                Reference(
                    path=path,
                    line=call.line,
                    form="ref_call",
                    kind=node_kinds.get(target or "", "model"),
                    name=target,
                    resolution=RESOLVED if target else INDETERMINATE,
                    package=package,
                    qualifier=call.args[0] if target and len(call.args) > 1 else None,
                    owner=owner,
                    versions=self._ref_versions(
                        path,
                        call.line,
                        target,
                        _written_version(text, call),
                        package=package,
                        owner=owner,
                    ),
                )
            )
            # Only a node's own file is an edge: a ref() in a macro, a test or
            # an analysis is read by whichever node calls it, never by a node
            # named after that file, as a source() is not (#2024).
            if target and path in self._node_paths:
                self._add_edge(path, target, package=package, source=owner)
            elif target:
                self._file_refs[path].add(target)
            return
        if call.callee == "source":
            resolved = len(call.args) >= 2 and None not in call.args[-2:]
            self._record(
                Reference(
                    path=path,
                    line=call.line,
                    form="source_call",
                    kind="source",
                    name=f"{call.args[-2]}.{call.args[-1]}" if resolved else None,
                    resolution=RESOLVED if resolved else INDETERMINATE,
                    package=package,
                    owner=owner,
                )
            )
            if resolved and path in self._node_paths:
                self._add_source_edge(
                    f"{call.args[-2]}.{call.args[-1]}",
                    owner or node_name(path),
                    package,
                )
            return
        if call.callee == "var":
            target = call.args[0] if call.args else None
            self._record(
                Reference(
                    path=path,
                    line=call.line,
                    form="var_call",
                    kind="var",
                    name=target,
                    resolution=RESOLVED if target else INDETERMINATE,
                    package=package,
                )
            )
            return
        if call.callee not in _BUILTIN_CALLEES:
            self._record(
                Reference(
                    path=path,
                    line=call.line,
                    form="macro_call",
                    kind="macro",
                    name=call.callee,
                    package=package,
                )
            )
            # A macro is routinely handed a column name as a string, and that
            # string is invisible to the SQL parser because the whole call is
            # jinja. It is a use of the column all the same, and exactly the kind
            # a rename leaves behind. Held until the scan finishes, because
            # whether the string names a column is only knowable once every
            # column in the project is known.
            self._macro_args.extend(
                (path, call.line, arg, owner or node_name(path))
                for arg in call.args
                if arg
            )

    def _ref_versions(
        self,
        path: str,
        line: int,
        target: str | None,
        version: str | None,
        *,
        package: str | None,
        owner: str | None = None,
    ) -> list[str] | None:
        """The version a ``ref()`` to a versioned model resolves to, recorded as
        an edge from the node ``path`` builds to that version (#1126).

        A version pinned by an expression is no edge to any version, and it is
        not the latest either: it is recorded so every question about that
        model's versions names it as a limit. A file that builds no node keeps
        its versions apart, by path: they are no edge of a model it is named
        after (#2024).
        """

        if not target:
            return None
        if self.reader_of(path) == path and version != mv.UNREAD_VERSION:
            label = mv.ref_target(target, version, self.versions)
            if label is None:
                return None
            self._file_version_refs[path].add(label)
            return [label] if package is None else None
        reader = owner or node_name(path)
        if package is not None:
            # A package model reading this project's versioned model reaches a
            # version too (#1712): the edge, never the reported occurrence, and
            # never for a package model the project shadows (its edges are not
            # the project's lineage, as on :meth:`_add_edge`).
            if self._project_defines(reader):
                return None
            if version == mv.UNREAD_VERSION:
                model = mv.lookup(self.versions, target)
                if model is not None and self.reader_of(path) == node_name(path):
                    self._package_unread_pins.append(
                        (model.base, f"{path}:{line}", reader)
                    )
                return None
            label = mv.ref_target(target, version, self.versions)
            if label is not None:
                self._version_refs[reader].add(label)
            return None
        if version == mv.UNREAD_VERSION:
            model = mv.lookup(self.versions, target)
            if model is not None:
                site = f"{path}:{line}"
                self._unread_pins[model.base].append(site)
                if owner is not None and owner not in self._unread_pin_owners[site]:
                    self._unread_pin_owners[site].append(owner)
            return None
        label = mv.ref_target(target, version, self.versions)
        if label is None:
            return None
        self._version_refs[reader].add(label)
        return [label]

    def _resolve_metric_edges(self) -> None:
        """Each metric's inputs as edges, as dbt's ``depends_on.nodes`` states
        them (#1711): a measure (a simple, cumulative or conversion metric) is
        read from the semantic model that owns it, and an input metric (a ratio
        or derived one) is read from that metric. An input nothing declares is
        no guessed edge: :meth:`undeclared_metric_inputs` names it, a missing
        definition as a plan's grounding reports one, not an unread reference.
        """

        for node, measures, metrics, where in self._pending_metrics:
            for measure in measures:
                owner = self._measure_owners.get(measure)
                if owner is not None:
                    self._add_graph_edge(owner, node, "metric_input")
                else:
                    self._undeclared_inputs.append((node, "measure", measure, where))
            for metric in metrics:
                parent = semantic_id("metric", metric)
                if parent in self._graph_kinds:
                    self._add_graph_edge(parent, node, "metric_input")
                else:
                    self._undeclared_inputs.append((node, "metric", metric, where))
        self._pending_metrics = []

    def undeclared_metric_inputs(self) -> list[tuple[str, str, str, Reference]]:
        """Each metric input nothing declares, as ``(metric node, input kind,
        input name, where the metric is defined)``: an edge dbt would write and
        the index cannot place. dbt's parse refuses such a metric, so a project
        that parses has none."""

        return list(self._undeclared_inputs)

    def _resolve_macro_args(self) -> None:
        """Literal macro arguments that name a column the project declares.

        Name-matched by construction, and labelled that way: dex knows the string
        was passed to a macro and that the project has a column of that name, not
        that the macro uses it as one. Reporting it is still right, because the
        alternative is a rename that compiles and quietly drops a column.
        """

        for path, line, arg, owner in self._macro_args:
            column = arg.rsplit(".", 1)[-1]
            if not self._by_name.get(("column", column)):
                continue
            self._record(
                Reference(
                    path=path,
                    line=line,
                    form="macro_arg_column",
                    kind="column",
                    name=column,
                    owner=owner,
                    note="passed to a macro as a string; matched by name",
                )
            )

    def _mark_shadowing(self) -> None:
        """Name every definition that a package also supplies, on both sides.

        A project model with the same name as a packaged one shadows it, and dbt
        resolves the project's. Reporting only the winner hides the fact that the
        package still ships the loser, which is what makes an override surprising
        when somebody removes the local file.
        """

        for (kind, name), references in self._by_name.items():
            definitions = [r for r in references if r.form == "definition"]
            if len(definitions) < 2:
                continue
            packaged = [r for r in definitions if r.package]
            local = [r for r in definitions if not r.package]
            if not packaged or not local:
                continue
            names = ", ".join(sorted({str(r.package) for r in packaged}))
            for reference in local:
                reference.note = f"shadows the {kind} of the same name in {names}"
            for reference in packaged:
                reference.note = f"shadowed by this project's own {kind} '{name}'"

    def _scan_columns(self, content: str, path: str, *, package: str | None) -> None:
        """Column identifiers in one model's SQL, positioned in the original file.

        Two readers, deliberately. ``sqlglot`` says which identifiers are columns,
        which is the part a text scan cannot do; the tokenizer says where each one
        sits, which is the part the parse tree does not carry. Both run over the
        same jinja-blanked text, which preserves every offset and newline, so a
        reported line is the line in the file a human will open.
        """

        try:
            import sqlglot
            from sqlglot import expressions as exp
        except ImportError:
            self._sqlglot_missing = True
            return

        blanked = blank_jinja(content)
        # sqlglot logs a warning for each statement it falls back to parsing as
        # a bare command (an installed package's grant or user-creation macro,
        # say), and that warning would reach stderr once per file scanned.
        # A statement it cannot read is already accounted for below.
        quiet = logging.getLogger("sqlglot")
        level = quiet.level
        quiet.setLevel(logging.ERROR)
        try:
            statements = [tree for tree in sqlglot.parse(blanked) if tree is not None]
        except Exception:
            self.limits.append(column_parse_limit(path))
            self.column_unread.append(path)
            return
        finally:
            quiet.setLevel(level)
        if not statements:
            return
        if any(
            isinstance(node, exp.Command) for tree in statements for node in tree.walk()
        ):
            # sqlglot read a statement it does not know as an opaque command,
            # so the columns inside it are invisible: a limit, not an answer.
            # Every statement is checked, since a file can hold several.
            self.limits.append(column_parse_limit(path))
            self.column_unread.append(path)
            return

        columns = {
            column.name
            for tree in statements
            for column in tree.find_all(exp.Column)
            if column.name
        }
        columns |= {
            alias.alias
            for tree in statements
            for alias in tree.find_all(exp.Alias)
            if alias.alias
        }
        columns.discard(JINJA_PLACEHOLDER)
        if not columns:
            return
        try:
            tokens = sqlglot.tokenize(blanked)
        except Exception:
            return
        version = self._version_files.get(path) if package is None else None
        for token in tokens:
            if token.text in columns:
                self._record(
                    Reference(
                        path=path,
                        line=token.line,
                        form="select_column",
                        kind="column",
                        name=token.text,
                        package=package,
                        owner=node_name(path),
                        versions=[version] if version else None,
                    )
                )

    def _scan_seed_header(
        self, content: str, path: str, *, package: str | None
    ) -> None:
        """A seed's column names, from its header row and nowhere else.

        The rows below the header are project *data*, and raw data values never
        enter agent context. The header names columns, so it is the one line of a
        seed this index may read.
        """

        header = next(csv.reader(StringIO(content)), [])
        for column in header:
            if column.strip():
                self._record(
                    Reference(
                        path=path,
                        line=1,
                        form="seed_header",
                        kind="column",
                        name=column.strip(),
                        package=package,
                        owner=node_name(path),
                    )
                )

    def _scan_yaml(
        self,
        view: DbtProjectView,
        node_kinds: dict[str, str],
        *,
        documents: list[tuple[dict[str, Any], str]] | None = None,
        package: str | None,
        prefix: str = "",
    ) -> None:
        documents = documents if documents is not None else yaml_documents(view)
        for parsed, raw_path in documents:
            path = f"{prefix}{raw_path}"
            source = view.files[raw_path].content
            lines = _ScalarLines(source, self.limits, path)
            for entry in _dicts(parsed.get("models")):
                self._scan_model_entry(entry, path, lines, node_kinds, package=package)
            for entry in _dicts(parsed.get("seeds")) + _dicts(parsed.get("snapshots")):
                self._scan_model_entry(entry, path, lines, node_kinds, package=package)
            for source_entry in _dicts(parsed.get("sources")):
                self._scan_source_entry(
                    source_entry, path, lines, node_kinds, package=package
                )
            # A versioned model is `ref()`-ed by its base name, which no file is
            # named after (they are `<name>_v<n>.sql` unless `defined_in` says
            # otherwise), and a snapshot can be declared in YAML with no SQL at
            # all. In both the YAML entry is the declaration; the key that makes
            # it one is what separates it from a properties-only entry.
            for key, kind, marker in (
                ("models", "model", "versions"),
                ("snapshots", "snapshot", "relation"),
            ):
                for entry in _dicts(parsed.get(key)):
                    name = entry.get("name")
                    if isinstance(name, str) and entry.get(marker):
                        self._declared[(kind, name)].append(
                            Reference(
                                path=path,
                                line=lines.peek(name),
                                form=f"yaml_{kind}_declaration",
                                kind=kind,
                                name=name,
                                package=package,
                            )
                        )
                        if marker == "relation":
                            self._record_snapshot_relation(
                                entry, path, lines, node_kinds, package=package
                            )
        parsed_paths = {raw_path for _parsed, raw_path in documents}
        for raw_path in sorted(view.files):
            if raw_path in parsed_paths or not raw_path.endswith((".yml", ".yaml")):
                continue
            try:
                yaml.safe_load(view.files[raw_path].content)
            except yaml.YAMLError:
                self.unread.append(f"{prefix}{raw_path}")

        # One position tracker per file, so a name repeated across entries (a
        # semantic model and a metric both called `orders`) is handed out in
        # document order rather than at its first occurrence every time.
        trackers: dict[str, _ScalarLines] = {}
        ordinals: dict[tuple[str, str], int] = defaultdict(int)
        nested_under: tuple[str, str] | None = None
        scope: int | None = None
        for kind, entry, raw_path in semantic_yaml_entries(view):
            path = f"{prefix}{raw_path}"
            lines = trackers.get(raw_path)
            if lines is None:
                lines = trackers[raw_path] = _ScalarLines(
                    view.files[raw_path].content, self.limits, path
                )
            section = "semantic_models" if kind == "semantic_model" else "metrics"
            at = lines.entry(section, ordinals[(raw_path, section)])
            ordinals[(raw_path, section)] += 1
            if kind == "semantic_model":
                nested_under, scope = None, None
            if at is None and kind == "semantic_model":
                # One of dbt's latest spec, under `models:` (#1790), writes no
                # `model:`: anchored at its own entry, and so are the metrics
                # nested with it, which follow it in the reader's order.
                # Only these come after every top-level entry, so a missing
                # entry line is what marks one; the file can still write the
                # same ref() elsewhere, in a test's `to:`.
                owner = _relation_from(entry.get("model"))
                at = lines.model_entry(owner) if owner else None
                scope = lines.model_line(owner) if at is not None and owner else None
                nested_under = (raw_path, owner) if scope is not None else None
                if at is None and isinstance(entry["name"], str):
                    at = lines.take(entry["name"])
            elif (
                at is None and nested_under is not None and nested_under[0] == raw_path
            ):
                at = lines.model_entry(nested_under[1], str(entry["name"]))
            if kind == "semantic_model":
                self._scan_semantic_model(
                    entry,
                    path,
                    lines,
                    node_kinds,
                    package=package,
                    at=at,
                    scope=scope,
                )
            else:
                self._scan_metric(entry, path, lines, package=package, at=at)

    def _record_snapshot_relation(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
    ) -> None:
        """A dbt 1.9 snapshot's ``relation:`` as a source, model, seed, or snapshot.

        The key is also what makes the YAML entry a declaration. Recording only
        that declaration drops the relation the snapshot is built from, so a
        query for the source or relation it names never sees this file.
        """

        relation = entry.get("relation")
        target = _relation_from(relation)
        owner = entry.get("name") if isinstance(entry.get("name"), str) else None
        if target is None:
            if isinstance(relation, str):
                expression = relation if "{{" in relation else "{{ " + relation + " }}"
                for call in jinja_calls(expression):
                    if call.callee not in ("ref", "source"):
                        continue
                    self._record(
                        Reference(
                            path=path,
                            line=lines.peek(relation),
                            form="yaml_snapshot_relation",
                            kind="source" if call.callee == "source" else "model",
                            resolution=INDETERMINATE,
                            package=package,
                            note="snapshot relation could not be resolved statically",
                            owner=owner,
                        )
                    )
            return
        line = lines.peek(relation if isinstance(relation, str) else None)
        versions = self._snapshot_relation_versions(
            relation, target, package, site=f"{path}:{line}", owner=owner
        )
        self._record(
            Reference(
                path=path,
                line=line,
                form="yaml_snapshot_relation",
                kind="source" if "." in target else node_kinds.get(target, "model"),
                name=target,
                package=package,
                owner=owner,
                versions=versions,
            )
        )
        if owner is None or (package is not None and self._project_defines(owner)):
            return
        # The snapshot is a node of the graph like a SQL one (#1711): it reads
        # its relation as a SQL snapshot reads its `ref()` or `source()`.
        if "." in target:
            self._add_source_edge(target, owner, package)
        elif owner != target:
            self._model_refs[owner].add(target)
            self._project_graph = None
            for label in versions or ():
                self._version_refs[owner].add(label)

    def _snapshot_relation_versions(
        self,
        relation: Any,
        target: str,
        package: str | None,
        *,
        site: str,
        owner: str | None,
    ) -> list[str] | None:
        """The version a YAML snapshot's ``relation: ref(...)`` reads: the one
        its ``v=`` pins, else the latest. ``None`` where the target is not a
        versioned model of this project, or the pin names no version it has.
        A pin dex cannot read is recorded at ``site`` like a SQL one, so a walk
        through the snapshot names it."""

        if package is not None or not isinstance(relation, str):
            return None
        model = mv.lookup(self.versions, target)
        if model is None:
            return None
        expression = relation if "{{" in relation else "{{ " + relation + " }}"
        call = next((c for c in jinja_calls(expression) if c.callee == "ref"), None)
        version = _written_version(expression, call) if call is not None else None
        if version == mv.UNREAD_VERSION:
            self._unread_pins[model.base].append(site)
            if owner is not None and owner not in self._unread_pin_owners[site]:
                self._unread_pin_owners[site].append(owner)
            return None
        label = mv.ref_target(target, version, self.versions)
        # An empty list: the pin names a version the model does not have.
        return [label] if label else []

    def _scan_model_entry(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
    ) -> None:
        name = entry.get("name")
        if isinstance(name, str):
            self._record(
                Reference(
                    path=path,
                    line=lines.take(name),
                    form="yaml_model_entry",
                    kind=node_kinds.get(name, "model"),
                    name=name,
                    package=package,
                )
            )
            if mv.version_items(entry):
                self._scan_versioned_entry(
                    entry, name, path, lines, node_kinds, package=package
                )
                return
        self._scan_columns_block(
            entry,
            path,
            lines,
            node_kinds,
            package=package,
            owner=name if isinstance(name, str) else None,
        )

    def _scan_versioned_entry(
        self,
        entry: dict[str, Any],
        name: str,
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
    ) -> None:
        """The columns of a versioned model's entry, each placed in its versions.

        dbt builds each version's columns from the top-level ``columns:`` its
        ``include``/``exclude`` admits plus its own entries under ``versions:``
        (#1126). A top-level entry belongs to every version that inherits it, a
        version's own entry and tests to that version, and a name in an
        ``include`` or ``exclude`` list to the versions the top-level entry of
        that name reaches, since that is what it selects. Every occurrence keeps
        ``owner`` as the base name, which is what the YAML entry is called.
        """

        def record(column: str, form: str, versions: list[str]) -> None:
            self._record(
                Reference(
                    path=path,
                    line=lines.take(column),
                    form=form,
                    kind="column",
                    name=column,
                    package=package,
                    owner=name,
                    versions=versions,
                )
            )

        def columns(
            block: list[dict[str, Any]], versions: Any, test_versions: Any = None
        ) -> None:
            for column in block:
                column_name = column.get("name")
                if not isinstance(column_name, str):
                    continue
                reached = versions(column_name)
                record(column_name, "yaml_column", reached)
                for test in _tests_of(column):
                    self._scan_test(
                        test,
                        path,
                        lines,
                        node_kinds,
                        package=package,
                        owner=name,
                        versions=test_versions(column_name)
                        if test_versions is not None
                        else reached,
                    )

        columns(
            _dicts(entry.get("columns")),
            lambda c: mv.column_versions(entry, c),
            lambda c: mv.column_versions(entry, c, tests=True),
        )
        shared = mv.versions_inheriting_tests(entry)
        for test in _tests_of(entry):
            self._scan_test(
                test,
                path,
                lines,
                node_kinds,
                package=package,
                owner=name,
                versions=shared,
            )
        for label, item in mv.version_items(entry):
            include, exclude, _position = mv.include_exclude(item)
            for form, listed in (
                ("yaml_version_include", include if isinstance(include, list) else []),
                ("yaml_version_exclude", exclude),
            ):
                for column_name in listed:
                    if isinstance(column_name, str):
                        record(
                            column_name, form, mv.column_versions(entry, column_name)
                        )
            columns(mv.own_columns(item), lambda _c, label=label: [label])
            for test in _tests_of(item):
                self._scan_test(
                    test,
                    path,
                    lines,
                    node_kinds,
                    package=package,
                    owner=name,
                    versions=[label],
                )

    def _scan_source_entry(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
    ) -> None:
        source_name = entry.get("name")
        for table in _dicts(entry.get("tables")):
            table_name = table.get("name")
            if isinstance(source_name, str) and isinstance(table_name, str):
                self._record(
                    Reference(
                        path=path,
                        line=lines.take(table_name),
                        form="definition",
                        kind="source",
                        name=f"{source_name}.{table_name}",
                        package=package,
                    )
                )
            self._scan_columns_block(
                table,
                path,
                lines,
                node_kinds,
                package=package,
                owner=f"{source_name}.{table_name}"
                if isinstance(source_name, str) and isinstance(table_name, str)
                else None,
            )

    def _scan_columns_block(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        owner: str | None = None,
    ) -> None:
        for column in _dicts(entry.get("columns")):
            name = column.get("name")
            if not isinstance(name, str):
                continue
            self._record(
                Reference(
                    path=path,
                    line=lines.take(name),
                    form="yaml_column",
                    kind="column",
                    name=name,
                    package=package,
                    owner=owner,
                )
            )
            for test in _tests_of(column):
                self._scan_test(
                    test, path, lines, node_kinds, package=package, owner=owner
                )
        for test in _tests_of(entry):
            self._scan_test(test, path, lines, node_kinds, package=package, owner=owner)

    def _scan_test(
        self,
        test: Any,
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        owner: str | None = None,
        versions: list[str] | None = None,
    ) -> None:
        """One declared test: the generic test it invokes and the names it passes.

        A column named only here is the case a grep over model SQL misses
        entirely, which is why a test's arguments are read rather than skipped as
        configuration.

        The test's own name is a macro reference, because in dbt a generic test
        *is* a macro. A project that renames a custom generic test has to update
        every `schema.yml` invoking it, and those invocations appear nowhere else.
        """

        if isinstance(test, str):
            self._record(
                Reference(
                    path=path,
                    line=lines.take(test),
                    form="yaml_test_ref",
                    kind="macro",
                    name=test,
                    package=package,
                )
            )
            return
        if not isinstance(test, dict):
            return
        for test_name, body in test.items():
            self._record(
                Reference(
                    path=path,
                    line=lines.take(str(test_name)),
                    form="yaml_test_ref",
                    kind="macro",
                    name=str(test_name),
                    package=package,
                )
            )
            if not isinstance(body, dict):
                continue
            for key, value in body.items():
                if key == "to":
                    target = _relation_from(value)
                    if target is not None:
                        self._record(
                            Reference(
                                path=path,
                                line=lines.peek(str(value)),
                                form="yaml_relationship_to",
                                kind="source"
                                if "." in target
                                else node_kinds.get(target, "model"),
                                name=target,
                                package=package,
                            )
                        )
                    continue
                for column in _column_names(key, value):
                    self._record(
                        Reference(
                            path=path,
                            line=lines.take(column),
                            form="yaml_test_column",
                            kind="column",
                            name=column,
                            package=package,
                            owner=owner,
                            versions=versions,
                        )
                    )

    def _scan_semantic_model(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        node_kinds: dict[str, str],
        *,
        package: str | None,
        at: int | None = None,
        scope: int | None = None,
    ) -> None:
        """``scope`` is the line of the model a latest-spec semantic model sits
        under (#1790): its elements and columns are found below that line."""

        target = _relation_from(entry.get("model"))
        name = entry.get("name")
        node = (
            semantic_id("semantic_model", name)
            if isinstance(name, str) and name and _enabled(entry)
            else None
        )
        # dbt's latest spec writes no `model:` (the entry is built from the
        # model it sits under), so its line is the entry's own.
        written_model = str(entry.get("model"))
        if scope is not None:
            model_line = at or scope
        elif lines.has(written_model):
            model_line = lines.peek(written_model)
        else:
            model_line = at or lines.peek(name if isinstance(name, str) else None)
        versions = None
        if target is not None and "." not in target and package is None:
            version = mv.written_ref_version(str(entry.get("model")))
            label = mv.ref_target(target, version, self.versions)
            versions = [label] if label else None
            model = mv.lookup(self.versions, target)
            if version == mv.UNREAD_VERSION and model is not None:
                # An unread pin reads some version: every version question
                # names it, and the semantic model's edge lands on none.
                site = f"{path}:{model_line}"
                self._unread_pins[model.base].append(site)
                if node is not None and node not in self._unread_pin_owners[site]:
                    self._unread_pin_owners[site].append(node)
        if node is not None:
            self._record(
                Reference(
                    path=path,
                    line=at if at is not None else lines.take(name),
                    form="definition",
                    kind="semantic_model",
                    name=name,
                    package=package,
                )
            )
            self._graph_kinds[node] = "semantic_model"
            self._graph_packages[node] = package
            # A semantic model is a node (#1711): an edge from the model its
            # `model:` reads, by its version label where it reads a version.
            if target is not None:
                self._add_graph_edge(target, node, "semantic_model")
                for label in versions or ():
                    self._version_refs[node].add(label)
            for measure in _dicts(entry.get("measures")):
                measure_name = measure.get("name")
                if not isinstance(measure_name, str):
                    continue
                self._measure_owners.setdefault(measure_name, node)
                if measure.get("create_metric") is True:
                    # dbt makes a metric of the same name on this semantic model.
                    metric = semantic_id("metric", measure_name)
                    self._graph_kinds.setdefault(metric, "metric")
                    self._graph_packages.setdefault(metric, package)
                    self._add_graph_edge(node, metric, "metric_input")
        if target is not None:
            self._record(
                Reference(
                    path=path,
                    line=model_line,
                    form="semantic_model_ref",
                    kind="source" if "." in target else node_kinds.get(target, "model"),
                    name=target,
                    package=package,
                    versions=versions,
                )
            )
        for role, form in (
            ("entities", "semantic_entity_ref"),
            ("dimensions", "semantic_definition"),
            ("measures", "semantic_definition"),
        ):
            kind = {"entities": "entity", "dimensions": "dimension"}.get(
                role, "measure"
            )
            for item in _dicts(entry.get(role)):
                name = item.get("name")
                if not isinstance(name, str):
                    continue
                # Searched from the entry that writes the element, since the
                # model can name it earlier (`agg_time_dimension: ordered_at`).
                bound = scope
                if scope is not None and target is not None:
                    bound = lines.element_entry(target, role, name) or scope
                if bound is not None:
                    element_line = lines.after(name, bound)
                elif at:
                    element_line = lines.after(name, at + 1)
                else:
                    element_line = lines.take(name)
                self._record(
                    Reference(
                        path=path,
                        line=element_line,
                        form=form,
                        kind=kind,
                        name=name,
                        package=package,
                    )
                )
                # `physical_column` returns None for a computed expression on
                # purpose: guessing a column out of an expression would make
                # every reader over-claim. That None is *unknown*, not *absent*,
                # so it is an unresolved column reference rather than none.
                column = physical_column(item)
                self._record(
                    Reference(
                        path=path,
                        line=(
                            lines.after(column or name, bound)
                            if bound is not None
                            else lines.peek(column)
                            if column
                            else lines.peek(name)
                        ),
                        form="semantic_expr",
                        kind="column",
                        name=column,
                        resolution=RESOLVED if column else INDETERMINATE,
                        package=package,
                        owner=target,
                        note=None if column else f"computed expr on '{name}'",
                        versions=versions,
                    )
                )

    def _scan_metric(
        self,
        entry: dict[str, Any],
        path: str,
        lines: _ScalarLines,
        *,
        package: str | None,
        at: int | None = None,
    ) -> None:
        name = entry.get("name")
        definition = None
        if isinstance(name, str):
            definition = Reference(
                path=path,
                line=at if at is not None else lines.take(name),
                form="definition",
                kind="metric",
                name=name,
                package=package,
            )
            self._record(definition)
        measures, metrics = metric_inputs(entry)
        anchor = definition.line if definition is not None else 1
        if definition is not None and _enabled(entry):
            node = semantic_id("metric", str(name))
            self._graph_kinds[node] = "metric"
            self._graph_packages[node] = package
            # Its inputs become edges once every semantic model is read: a
            # measure is owned by a semantic model in any file, or a package.
            self._pending_metrics.append((node, measures, metrics, definition))
            if not measures and not metrics:
                # A metric type dex does not read (or one written with no
                # input): its edges are unknown, not absent.
                self._indeterminate.append(
                    definition.model_copy(
                        update={
                            "form": "metric_input_metric",
                            "name": None,
                            "resolution": INDETERMINATE,
                            "owner": node,
                            "note": f"dex reads no input of metric '{name}' "
                            f"(type '{entry.get('type')}')",
                        }
                    )
                )
        for measure in measures:
            self._record(
                Reference(
                    path=path,
                    line=lines.after(measure, anchor),
                    form="metric_input_measure",
                    kind="measure",
                    name=measure,
                    package=package,
                )
            )
        for metric in metrics:
            self._record(
                Reference(
                    path=path,
                    line=lines.after(metric, anchor),
                    form="metric_input_metric",
                    kind="metric",
                    name=metric,
                    package=package,
                )
            )

    def _scan_project_vars(
        self, view: DbtProjectView, *, package: str | None, prefix: str = ""
    ) -> None:
        """Declared project variables, wherever ``dbt_project.yml`` declares them.

        A var can be declared at the project root or scoped under a package or a
        model path, and a caller removing one has to remove every declaration as
        well as every read.
        """

        source = view.files.get("dbt_project.yml")
        if source is None:
            return
        try:
            parsed = yaml.safe_load(source.content)
        except yaml.YAMLError:
            self.limits.append("dbt_project.yml could not be parsed")
            return
        if not isinstance(parsed, dict):
            return
        path = f"{prefix}dbt_project.yml"
        lines = _ScalarLines(source.content, self.limits, path)
        for name in _var_names(parsed):
            self._record(
                Reference(
                    path=path,
                    line=lines.peek_key(name),
                    form="project_yml_var",
                    kind="var",
                    name=name,
                    package=package,
                )
            )

    def _scan_yaml_calls(self, content: str, path: str, *, package: str | None) -> None:
        """Index jinja var() calls written in YAML configuration.

        A static var() call in supported YAML scalar expressions is indexed with
        its exact file and line under form "var_call"; an unreadable or dynamic
        call is recorded as indeterminate so completeness claims stay honest.
        YAML comments are excluded from discovery.
        """

        masked = mask_yaml_comments(content)
        for call in jinja_calls(masked):
            if call.callee == "var":
                target = call.args[0] if call.args else None
                self._record(
                    Reference(
                        path=path,
                        line=call.line,
                        form="var_call",
                        kind="var",
                        name=target,
                        resolution=RESOLVED if target else INDETERMINATE,
                        package=package,
                    )
                )

    def _scan_packages(self) -> None:
        """Index each installed package as the project it is.

        A package is a dbt project, so the same scan applies to it unchanged.
        Loading each one through the ordinary loader means a package that
        configures its own model paths is read the way dbt reads it, rather than
        the way a hard-coded ``models/`` guess would.
        """

        root = Path(self.view.root)
        declared = any(
            (root / name).is_file() for name in ("packages.yml", "dependencies.yml")
        )
        from .transform.build import packages_dir as resolve_packages_dir

        install_root = resolve_packages_dir(root)
        try:
            install_rel = install_root.resolve().relative_to(root.resolve()).as_posix()
        except ValueError:
            # Absolute / outside-project install path: keep a stable label.
            install_rel = install_root.name or "dbt_packages"
        if declared and not install_root.is_dir():
            self.limits.append(
                "packages are declared but not installed, so package contents "
                "were not scanned; run `transform deps` first"
            )
            return
        if not install_root.is_dir():
            return
        for entry in sorted(install_root.iterdir()):
            if not (entry / "dbt_project.yml").is_file():
                continue
            prefix = f"{install_rel}/{entry.name}/"
            try:
                self._scan(
                    load_project(entry),
                    package=entry.name,
                    prefix=prefix,
                )
            except Exception:
                self.limits.append(f"package '{entry.name}' could not be read")
                self.unread.append(prefix)


class _ScalarLines:
    """Where each scalar value sits in a YAML file.

    The parsed structure says *what* a document declares and carries no
    positions; the composed node tree carries positions and is painful to walk
    structurally. Reading both and pairing them by value is what lets a finding
    name a line without rewriting every YAML reader in the engine.

    Repeated values are handed out in document order, which matches the order the
    structural walk visits them closely enough to be right in practice. Where it
    drifts, the line still points at a real occurrence of that exact scalar in
    that file, which is what a caller opening the file needs.
    """

    def __init__(self, content: str, limits: list[str], path: str) -> None:
        self._pending: dict[str, deque[int]] = defaultdict(deque)
        self._all: dict[str, list[int]] = defaultdict(list)
        self._keys: dict[str, int] = {}
        #: Section key (``metrics``) -> the line of each named entry's ``name``,
        #: in list order: where an entry sits, whatever order the sections are.
        self._entries: dict[str, list[int]] = defaultdict(list)
        #: Model name -> where dbt's latest spec writes its semantics: the
        #: model's own ``name``, the semantic model's ``name`` (or the model's)
        #: and each nested metric's.
        self._models: dict[str, tuple[int, int, dict[str, int]]] = {}
        #: (model name, role, element name) -> the first line of the entry that
        #: writes that element: a column, a derived element or a metric.
        self._elements: dict[tuple[str, str, str], int] = {}
        try:
            root = yaml.compose(content)
        except yaml.YAMLError:
            limits.append(f"{path}: positions unavailable, the YAML did not compose")
            return
        self._walk(root, is_key=False)
        if isinstance(root, yaml.MappingNode):
            for key, value in root.value:
                if isinstance(value, yaml.SequenceNode):
                    self._entries[key.value] = [
                        line
                        for item in value.value
                        if (line := _entry_line(item)) is not None
                    ]
                    if key.value == "models":
                        for item in value.value:
                            self._read_model(item)

    def _read_model(self, item: Any) -> None:
        """One ``models:`` entry's semantic lines, as :attr:`_models` keeps them."""

        if not isinstance(item, yaml.MappingNode):
            return
        fields = {k.value: v for k, v in item.value if isinstance(k, yaml.ScalarNode)}
        name = fields.get("name")
        if not isinstance(name, yaml.ScalarNode) or not name.value:
            return
        # The entry's first line, not its `name:`: a `semantic_model:` block
        # written above the name is still inside the model.
        own = item.start_mark.line + 1
        anchor = name.start_mark.line + 1
        semantic = fields.get("semantic_model")
        if isinstance(semantic, yaml.MappingNode):
            anchor = _entry_line(semantic) or anchor
        metrics = fields.get("metrics")
        nested = {}
        if isinstance(metrics, yaml.SequenceNode):
            for metric in metrics.value:
                line = _entry_line(metric)
                metric_name = _mapping_name(metric)
                if line is not None and metric_name is not None:
                    nested.setdefault(metric_name, line)
        if name.value in self._models:
            return
        self._models[name.value] = (own, anchor, nested)
        for role, element, line in _model_elements(fields):
            self._elements.setdefault((name.value, role, element), line)

    def element_entry(self, model: str, role: str, name: str) -> int | None:
        """The first line of the entry under ``model`` that writes ``name`` as
        one of its ``role`` (``entities``, ``dimensions`` or ``measures``)."""

        return self._elements.get((model, role, name))

    def model_entry(self, model: str, metric: str | None = None) -> int | None:
        """The line of the semantic model dbt's latest spec writes on ``model``,
        or of its nested ``metric``; ``None`` where the file has neither."""

        found = self._models.get(model)
        if found is None:
            return None
        return found[1] if metric is None else found[2].get(metric)

    def model_line(self, model: str) -> int | None:
        """The first line of ``model``'s entry under ``models:``."""

        found = self._models.get(model)
        return found[0] if found is not None else None

    def _walk(self, node: Any, *, is_key: bool) -> None:
        if node is None:
            return
        if isinstance(node, yaml.ScalarNode):
            line = node.start_mark.line + 1
            self._pending[node.value].append(line)
            self._all[node.value].append(line)
            if is_key:
                self._keys.setdefault(node.value, line)
            return
        if isinstance(node, yaml.SequenceNode):
            for item in node.value:
                self._walk(item, is_key=False)
            return
        if isinstance(node, yaml.MappingNode):
            for key, value in node.value:
                self._walk(key, is_key=True)
                self._walk(value, is_key=False)

    def take(self, value: str) -> int:
        """The next unclaimed line carrying ``value``, or the first one again."""

        queue = self._pending.get(value)
        if queue:
            return queue.popleft()
        return self.peek(value)

    def entry(self, section: str, ordinal: int) -> int | None:
        """The line of the ``ordinal``-th named entry of top-level list
        ``section``, or ``None`` where the file has no such entry."""

        found = self._entries.get(section, [])
        return found[ordinal] if 0 <= ordinal < len(found) else None

    def after(self, value: str, line: int) -> int:
        """The first line at or below ``line`` carrying ``value``: where an
        entry's own field sits, rather than the file's first occurrence."""

        found = [at for at in self._all.get(value, ()) if at >= line]
        return found[0] if found else self.peek(value)

    def peek(self, value: str | None) -> int:
        """A line carrying ``value`` without claiming it. ``1`` when unknown."""

        if value is None:
            return 1
        found = self._all.get(value)
        return found[0] if found else 1

    def has(self, value: str) -> bool:
        """Whether ``value`` is written in the file at all."""

        return value in self._all

    def peek_key(self, value: str) -> int:
        return self._keys.get(value, self.peek(value))


#: What :func:`blank_jinja` stands in for an interpolated value, so the
#: surrounding SQL still parses. It is never an identifier an author wrote, so
#: every reader of blanked SQL has to exclude it: reporting it as a column would
#: put a token nobody typed into a reference report and into a plan's dependency
#: graph.
JINJA_PLACEHOLDER = "_dx"


def column_parse_limit(path: str) -> str:
    """The limit a file whose SQL the column scan could not parse stands under."""

    return f"{path}: dex could not parse the SQL for columns"


def blank_jinja(content: str) -> str:
    """``content`` with every jinja region blanked, offsets and newlines intact.

    An expression leaves a short identifier behind so the surrounding SQL still
    parses where a relation or a value was interpolated; a statement leaves
    nothing, because `{% if %}` has no value and standing one in would invent a
    token the author did not write. Length is preserved either way, so a token's
    reported line and column are the file's.
    """

    regions, masked = jinja_regions(content)
    out = list(masked)
    for region in regions:
        for index in range(region.start, region.end):
            out[index] = "\n" if masked[index] == "\n" else " "
        if region.kind != "expression":
            continue
        spanning = next((c for c in region.calls if c.spans_region), None)
        if spanning is not None and spanning.callee == "config":
            # A config header is a statement about the node, not a value in the
            # query. Standing an identifier in its place puts a bare token above
            # the SELECT and nothing parses after it.
            continue
        for offset, char in enumerate(JINJA_PLACEHOLDER):
            if region.start + offset < region.end:
                out[region.start + offset] = char
    return "".join(out)


def _tests_of(entry: dict[str, Any]) -> list[Any]:
    """Declared tests under either key dbt accepts, `tests` and `data_tests`.

    Both, not the first one present: a project mid-migration between the two
    spellings carries some of each, and reading only one would drop the rest.
    """

    return [test for key in ("tests", "data_tests") for test in (entry.get(key) or [])]


def _model_elements(fields: dict[str, Any]) -> list[tuple[str, str, int]]:
    """Each semantic element a latest-spec ``models:`` entry writes, as its role,
    its name and the first line of the list item that writes it."""

    def items(node: Any) -> list[yaml.MappingNode]:
        if not isinstance(node, yaml.SequenceNode):
            return []
        return [item for item in node.value if isinstance(item, yaml.MappingNode)]

    def keys(node: Any) -> dict[str, Any]:
        if not isinstance(node, yaml.MappingNode):
            return {}
        return {k.value: v for k, v in node.value if isinstance(k, yaml.ScalarNode)}

    found: list[tuple[str, str | None, int]] = []
    for column in items(fields.get("columns")):
        written = keys(column)
        for key, role in (("entity", "entities"), ("dimension", "dimensions")):
            if key in written:
                name = _mapping_name(written[key]) or _mapping_name(column)
                found.append((role, name, column.start_mark.line + 1))
    derived = keys(fields.get("derived_semantics"))
    for role, node in (
        ("entities", derived.get("entities")),
        ("dimensions", derived.get("dimensions")),
        ("measures", fields.get("metrics")),
    ):
        found.extend(
            (role, _mapping_name(item), item.start_mark.line + 1)
            for item in items(node)
        )
    return [(role, name, line) for role, name, line in found if name is not None]


def _mapping_name(item: Any) -> str | None:
    """A mapping node's literal ``name``, if it writes one."""

    if not isinstance(item, yaml.MappingNode):
        return None
    for key, value in item.value:
        if (
            isinstance(key, yaml.ScalarNode)
            and key.value == "name"
            and isinstance(value, yaml.ScalarNode)
        ):
            return value.value or None
    return None


def _entry_line(item: Any) -> int | None:
    """Where one list entry of a YAML file sits, for the entries
    ``semantic_yaml_entries`` keeps: the line of its ``name``, or the entry's
    own first line where the name comes through a merge key (``<<: *base``),
    which the parsed entry carries and the node does not. ``None`` for an entry
    with no name, which the parse drops too."""

    if not isinstance(item, yaml.MappingNode):
        return None
    for key, value in item.value:
        if not isinstance(key, yaml.ScalarNode):
            continue
        if key.value == "name" and isinstance(value, yaml.ScalarNode) and value.value:
            return value.start_mark.line + 1
    if any(
        isinstance(key, yaml.ScalarNode) and key.tag == "tag:yaml.org,2002:merge"
        for key, _ in item.value
    ):
        return item.start_mark.line + 1
    return None


def _dicts(value: Any) -> list[dict[str, Any]]:
    return [item for item in (value or []) if isinstance(item, dict)]


def _enabled(entry: dict[str, Any]) -> bool:
    """Whether a semantic model or metric is enabled as written: dbt moves one
    whose ``config: {enabled: false}`` is a literal to its disabled nodes, so it
    is no node of the graph. An expression (a var) is read as enabled."""

    config = entry.get("config")
    return not (isinstance(config, dict) and config.get("enabled") is False)


def _python_relation_calls(
    content: str,
) -> list[tuple[str, int, tuple[str | None, ...], str | None]] | None:
    """``dbt.ref`` and ``dbt.source`` calls in one Python model.

    Each positional argument is the string literal dex read, or ``None`` when
    the argument is anything else. On ``dbt.ref``, ``v`` and ``version`` are
    dbt's version selector: the model name stays the positional argument, and a
    literal version is returned beside the arguments. Any other keyword,
    including ``**kwargs``, leaves the call unresolved. ``None`` for the whole
    list means the file did not parse, which is a different fact from a file
    that parses and names nothing.
    """

    try:
        tree = ast.parse(content)
    except SyntaxError:
        return None
    found: list[tuple[int, int, str, tuple[str | None, ...], str | None]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if not (
            isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and func.value.id == "dbt"
            and func.attr in ("ref", "source")
        ):
            continue
        versioned_ref = func.attr == "ref" and all(
            keyword.arg in {"v", "version"} for keyword in node.keywords
        )
        version = None
        if node.keywords and not versioned_ref:
            args: tuple[str | None, ...] = (None,)
        else:
            args = tuple(
                arg.value
                if isinstance(arg, ast.Constant) and isinstance(arg.value, str)
                else None
                for arg in node.args
            )
            # Both `v` and `version` on one call is left unread: dbt lets
            # `version` win, and dex does not reproduce that.
            version = next(
                (
                    mv.version_text(keyword.value.value)
                    if isinstance(keyword.value, ast.Constant)
                    and isinstance(keyword.value.value, (str, int, float))
                    and not isinstance(keyword.value.value, bool)
                    and len(node.keywords) == 1
                    else mv.UNREAD_VERSION
                    for keyword in node.keywords
                ),
                None,
            )
        found.append((node.lineno, node.col_offset, func.attr, args, version))
    found.sort(key=lambda call: (call[0], call[1]))
    return [
        (callee, line, args, version) for line, _col, callee, args, version in found
    ]


def _written_version(text: str, call: JinjaCall) -> str | None:
    """The version a jinja ``ref()`` call pins with ``v=`` or ``version=``.

    Keyword arguments are not among a call's ``args``, so the call is read as
    written, from its name to its closing parenthesis.
    """

    if call.callee != "ref" or call.callee_span is None or not text:
        return None
    start = call.callee_span[0]
    close = text.find(")", start)
    return mv.written_ref_version(text[start : close + 1 if close != -1 else None])


def _relation_from(value: Any) -> str | None:
    """A ``ref()`` / ``source()`` string as a referable name.

    Reads the call rather than the text, so the two-argument
    ``ref('package', 'model')`` form resolves to the model. The regex this
    replaces captured the package instead, which is why a semantic model or a
    relationship test pointed at a packaged model resolved to the wrong name.
    """

    if not isinstance(value, str):
        return None
    for call in jinja_calls(value if "{{" in value else "{{ " + value + " }}"):
        if call.callee == "ref" and call.args and call.args[-1]:
            return call.args[-1]
        if call.callee == "source" and len(call.args) >= 2 and None not in call.args:
            return f"{call.args[-2]}.{call.args[-1]}"
    return None


def _column_names(key: str, value: Any) -> list[str]:
    """Column names carried by one test argument.

    dbt's generic tests name columns under a handful of keys and each shape shows
    up in real projects: a bare string, a list, and the `relationships` pair.
    Anything else is configuration and contributes no column.
    """

    if key not in {"field", "column_name", "combination_of_columns", "compare_columns"}:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list):
        return [item for item in value if isinstance(item, str)]
    return []


def project_vars(view: DbtProjectView) -> dict[str, Any]:
    """Static ``vars:`` declared in ``dbt_project.yml`` for ``view``.

    Uses the mapping :func:`~..dbt_project.load` already parsed when present,
    falling back to ``view.files['dbt_project.yml']`` only for hand-built views.
    """

    if view.vars:
        return dict(view.vars)
    source = view.files.get("dbt_project.yml")
    if source is None:
        return {}
    try:
        parsed = yaml.safe_load(source.content)
    except yaml.YAMLError:
        return {}
    if not isinstance(parsed, dict):
        return {}
    project_name = parsed.get("name")
    return _project_vars(
        parsed,
        project_name if isinstance(project_name, str) else view.project_name,
    )


def _var_names(parsed: dict[str, Any]) -> list[str]:
    """Every variable name ``dbt_project.yml`` declares, at any scope."""

    found: list[str] = []

    def walk(node: Any, *, inside_vars: bool) -> None:
        if not isinstance(node, dict):
            return
        for key, value in node.items():
            if key in ("vars", "+vars") and isinstance(value, dict):
                found.extend(str(name) for name in value)
                walk(value, inside_vars=True)
                continue
            if not inside_vars:
                walk(value, inside_vars=False)

    walk(parsed, inside_vars=False)
    return found


class ReferenceReport(BaseModel):
    """What one ``transform references`` call found, and how sure it is.

    ``completeness`` is ``complete`` only when every reason to doubt the answer
    has been ruled out, which is why it is computed from ``limits`` rather than
    set. A caller acts differently on "these are all the uses" than on "these are
    the uses dex could see", and the difference has to survive being read
    quickly.
    """

    completeness: str
    limits: list[str] = Field(default_factory=list)
    indeterminate: list[Reference] = Field(default_factory=list)
    targets: list[dict[str, Any]] = Field(default_factory=list)
    notes: list[str] = Field(default_factory=list)


#: How much comes back before the payload is capped. A var read across two dozen
#: models is the ordinary case, not the pathological one, and an uncapped answer
#: to it is a payload nobody can read. `--full` lifts both; every elision is
#: counted in a note, because a truncated answer that reads as a complete one is
#: the failure this whole command exists to prevent.
MAX_OCCURRENCES = 200
MAX_FILES = 50


def find_references(
    view: DbtProjectView,
    names: list[str],
    *,
    kind: str | None = None,
    full: bool = False,
    index: ReferenceIndex | None = None,
) -> ReferenceReport:
    """Every reference to each of ``names``, with a completeness verdict.

    ``kind`` narrows; omitting it answers for every kind each name is used as,
    which is the common case because a caller asking "where is this used" usually
    knows the name and not what the project calls it.
    """

    index = index or ReferenceIndex(view)
    limits = list(index.limits)
    limits.extend(
        f"{path}: YAML could not be parsed"
        for path in index.unread
        if path.endswith((".yml", ".yaml"))
    )
    notes: list[str] = []
    targets: list[dict[str, Any]] = []
    indeterminate: list[Reference] = []
    budget = None if full else MAX_OCCURRENCES

    for name in names:
        kinds = [kind] if kind else index.kinds_of(name)
        if not kinds:
            targets.append({"name": name, "kinds": [], "found": False, "files": []})
            continue
        for one_kind in kinds:
            hits, query_limits = index.references_to(name, one_kind)
            limits.extend(query_limits)
            indeterminate.extend(index.indeterminate_for(one_kind))
            kept, elided_files, elided_hits, budget = _cap(hits, budget, full)
            versions = index.versions_named(name, one_kind)
            targets.append(
                {
                    "name": name,
                    "kind": one_kind,
                    "found": bool(hits),
                    "scope": _scope_of(name, one_kind),
                    **({"versions": versions} if versions is not None else {}),
                    "occurrence_count": len(hits),
                    "files": kept,
                }
            )
            if elided_hits:
                notes.append(
                    f"{elided_hits} occurrence(s) of '{name}' as a {one_kind} "
                    f"across {elided_files} file(s) are not listed: the payload is "
                    f"capped at {MAX_OCCURRENCES} occurrences and {MAX_FILES} "
                    "files. Pass --full to list them all"
                )

    seen: set[tuple[str, int, str]] = set()
    unique_indeterminate = []
    for reference in indeterminate:
        key = (reference.path, reference.line, reference.form)
        if key not in seen:
            seen.add(key)
            unique_indeterminate.append(reference)
    if unique_indeterminate:
        limits.append(
            f"{len(unique_indeterminate)} reference(s) could not be resolved "
            "statically and are listed under `indeterminate`; each one may or may "
            "not name what you asked about"
        )

    # Deduplicated, order preserved: one limit per reason, however many names
    # ran into it. A caller reading "sqlglot is not installed" five times learns
    # nothing the first line did not already say.
    limits = list(dict.fromkeys(limits))
    return ReferenceReport(
        completeness="complete" if not limits else "incomplete",
        limits=limits,
        indeterminate=unique_indeterminate,
        targets=targets,
        notes=notes,
    )


def _scope_of(name: str, kind: str) -> str:
    if kind != "column":
        return "exact"
    return "lineage_resolved" if "." in name else "name_matched"


def _cap(
    hits: list[Reference], budget: int | None, full: bool
) -> tuple[list[dict[str, Any]], int, int, int | None]:
    """Group occurrences by file, honouring the shared occurrence budget.

    Grouped by file because that is the unit a caller acts on: they open a file
    and fix every use in it. Names are values inside these records and never
    become JSON keys, which matters because the sanitizer that guards the
    envelope matches key names against secret-like substrings and a column
    legitimately called `access_token` would take the whole command down.
    """

    by_file: dict[str, list[Reference]] = defaultdict(list)
    for hit in hits:
        by_file[hit.path].append(hit)

    files: list[dict[str, Any]] = []
    elided_files = 0
    elided_hits = 0
    for path in sorted(by_file):
        occurrences = by_file[path]
        exhausted = budget is not None and budget <= 0
        if not full and (len(files) >= MAX_FILES or exhausted):
            elided_files += 1
            elided_hits += len(occurrences)
            continue
        take = occurrences if full or budget is None else occurrences[:budget]
        if budget is not None:
            budget -= len(take)
        elided_hits += len(occurrences) - len(take)
        files.append(
            {
                "path": path,
                "package": occurrences[0].package,
                "occurrences": [
                    {
                        "line": occurrence.line,
                        "form": occurrence.form,
                        "resolution": occurrence.resolution,
                        "note": occurrence.note,
                        **(
                            {"versions": occurrence.versions}
                            if occurrence.versions
                            else {}
                        ),
                    }
                    for occurrence in take
                ],
            }
        )
    return files, elided_files, elided_hits, budget


class ReferencesResult(Result):
    """Where a name is used, and how sure dex is that the list is complete.

    ``data()`` emits the verdict before the occurrences, and that order is the
    payload's whole point. A long answer is the ordinary case here, so it will be
    read from the top and sometimes truncated from the bottom; putting
    ``completeness`` and ``limits`` last would make the honesty the first thing
    lost.

    ``always_reports_notes`` because an empty ``notes`` is a positive statement:
    nothing was capped, so nothing is missing for that reason.
    """

    completeness: str = "incomplete"
    limits: list[str] = Field(default_factory=list)
    indeterminate: list[dict[str, Any]] = Field(default_factory=list)
    targets: list[dict[str, Any]] = Field(default_factory=list)

    always_reports_notes: ClassVar[bool] = True

    def data(self) -> dict[str, Any]:
        return {
            "completeness": self.completeness,
            "limits": self.limits,
            "indeterminate": self.indeterminate,
            "targets": self.targets,
        }


def run(
    engine: DexEngine,
    names: list[str],
    *,
    kind: str | None = None,
    full: bool = False,
    usage: bool = False,
) -> ReferencesResult:
    """``transform references``: where each of ``names`` is used.

    Repo-only and free on every connector. It reads the project's files, opens no
    connection, and needs no dialect engine, which is why the CLI routes it ahead
    of the gate the rest of the authoring surface passes through.

    ``usage`` also reports *how* each qualified column is used: the other
    models' filters, ``CASE`` conditions and aggregations over it, grouped and
    counted, which is the precedent ``transform plan`` drafts (#494). It reads
    the exploration cache, when there is one, only to expand a ``select *``.
    """

    if kind is not None and kind not in KINDS:
        raise RequestError(
            f"'{kind}' is not a kind of thing a dbt project names. "
            f"Use one of: {', '.join(KINDS)}; or omit --kind to report every "
            "kind each name is used as"
        )
    if usage:
        _check_usage_request(names, kind)
    view = load_project(engine.project_dir())
    index = ReferenceIndex(view)
    report = find_references(view, names, kind=kind, full=full, index=index)
    if usage:
        _add_usage(engine, view, index, names, report, full=full)
    return ReferencesResult(
        completeness=report.completeness,
        limits=report.limits,
        indeterminate=[
            reference.model_dump(exclude_none=True)
            for reference in report.indeterminate
        ],
        targets=report.targets,
        notes=report.notes,
    )


def _check_usage_request(names: list[str], kind: str | None) -> None:
    if kind not in (None, "column"):
        raise RequestError(
            "--usage reports how a column is used, so it takes no other --kind; "
            "drop --kind, or pass --kind column"
        )
    bare = [name for name in names if "." not in name]
    if bare:
        raise RequestError(
            f"--usage needs the relation each column belongs to, and "
            f"{', '.join(repr(n) for n in bare)} names none: write it as "
            "model.column (or source_table.column), since a column of the same "
            "name on another relation is a different column"
        )


def _add_usage(
    engine: DexEngine,
    view: DbtProjectView,
    index: ReferenceIndex,
    names: list[str],
    report: ReferenceReport,
    *,
    full: bool,
) -> None:
    """Attach each qualified column's precedent to its target, and fold the
    limits of that reading into the report's completeness."""

    from .cache import mask_overridden
    from .config import pii_override_paths
    from .storage import CacheUnreadableError, readable_cache
    from .transform.precedent import usage_of

    limits = list(report.limits)
    dialect = None
    connector = engine.connector or engine.config.connector
    if connector:
        from .adapters import get_dialect

        dialect = get_dialect(connector)
    try:
        cache = readable_cache(engine.store)
    except CacheUnreadableError:
        cache = None
    if cache is not None:
        cache = mask_overridden(cache, pii_override_paths(engine.config.pii_overrides))

    files = {path: source.content for path, source in view.files.items()}
    for name in names:
        relation, _, column = name.rpartition(".")
        relation = relation.rsplit(".", 1)[-1]
        found = usage_of(
            [(relation, column)],
            files,
            view.model_paths,
            cache,
            dialect=dialect,
            vars=view.vars,
            index=index,
            full=full,
        )[(relation, column.lower())]
        limits.extend(found.pop("limits"))
        found.pop("completeness")
        target = next(t for t in report.targets if t["name"] == name)
        target["usage"] = found
    if dialect is None and any(t["usage"]["readers"] for t in report.targets):
        limits.append(
            "no connector is configured, so model SQL was read in sqlglot's "
            "default dialect"
        )
    limits = list(dict.fromkeys(limits))
    report.limits = limits
    report.completeness = "complete" if not limits else "incomplete"


def cmd_references(args: argparse.Namespace, engine: DexEngine) -> env.Envelope:
    result = run(
        engine,
        list(args.names),
        kind=getattr(args, "kind", None),
        full=getattr(args, "full", False),
        usage=getattr(args, "usage", False),
    )
    hints = (
        {"next": 'propose the edits with `transform plan "<intent>"`'}
        if any(target.get("found") for target in result.targets)
        else None
    )
    return to_envelope(result, hints=hints)
