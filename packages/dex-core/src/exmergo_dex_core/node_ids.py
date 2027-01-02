"""One id for a project node, and every translation to and from it (#1710).

Dex reads a project node under five names: a model file's stem, a bare base
name or a version label in the reference index, a manifest unique id in code
that reads dbt's artifacts, a path or a model name in a stored plan, and a
warehouse identifier in the exploration cache. This module picks one of them and
holds every translation, so no reader spells a version, a stem or a unique id by
hand.

**The id inside a project is the format's model label.** An unversioned model is
``<name>``; a version of a versioned model is ``<name>.v<N>``, the spelling dbt
uses in its ``fqn``, in ``dbt ls`` and in ``--select``, and the key
:class:`~.project_definitions.ProjectDefinitions` already gives
``model_relations``. A format with no unique id can still supply the label, so it
is the one id every format shares. A versioned model's bare base name is never a
node: it is a *name* that resolves to the latest version for an edge (as an
unversioned ``ref()`` does) and to every version for a selection (as dbt's
``--select`` does). A source keeps ``source_name.table``.

**The join between projects is the warehouse relation**, quote-stripped and
compared case-insensitively, as the exploration cache compares identifiers. It
needs no key aligned with an orchestrator's assets.

The manifest unique id stays the key run results and the manifest
cross-reference on; reach it from a label through :meth:`NodeIds.to_unique_id`,
never by formatting one.

Nothing is guessed. A name that resolves to nothing comes back as a
:class:`Resolved` with no label and a ``reason`` code saying why:

- ``unknown_version``: the base is versioned and has no such version;
- ``unknown_model``: nothing in the project has that name;
- ``bare_name``: a versioned model's base name, asked for as one node;
- ``ambiguous_relation``: a relation two models share (two spellings that fold
  to one);
- ``not_a_model``: a unique id of a node that is not a model (a test, a seed).

Standard library and :mod:`.model_versions` only, so importing it costs nothing
on a bare install.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import PurePosixPath
from typing import Any

from . import model_versions as mv

#: The reason codes a :class:`Resolved` carries when it holds no label.
REASONS = (
    "unknown_version",
    "unknown_model",
    "bare_name",
    "ambiguous_relation",
    "not_a_model",
)

# A version segment as dbt writes one into a label: ``v`` and at least one more
# character, none of them a dot-free separator dbt never emits. Used only where
# nothing says which bases are versioned.
_VERSION_SEGMENT = re.compile(r"v[0-9][0-9A-Za-z_.\-]*")
_MODEL_SUFFIXES = (".sql", ".py")


#: The node kinds of a project's semantic layer, in the order dbt's manifest
#: lists their sections.
SEMANTIC_KINDS = ("semantic_model", "metric")


# --- spelling a label -------------------------------------------------------------


def label_of(name: str, version: Any = None) -> str:
    """The node id of model ``name`` at ``version``: ``dim_teams.v2``, or the
    bare ``name`` for an unversioned model (``version`` ``None`` or empty)."""

    if version is None or version == "":
        return name
    return f"{name}.v{mv.version_text(version)}"


def parse_label(
    text: str, versioned: Iterable[str] | None = None
) -> tuple[str, str | None]:
    """``dim_teams.v2`` -> (``dim_teams``, ``2``); anything else -> (``text``, None).

    With ``versioned``, the base names known to be versioned, a ``.v`` segment
    is a version only on one of them (case-insensitively), so a source
    ``raw.vendors`` is never read as version ``endors`` of a model ``raw``.
    Without it, the segment must look like a version dbt writes: ``v`` then a
    digit (``v2``, ``v1.5``, ``v10``). A non-numeric version (``v: beta``)
    therefore needs ``versioned`` to be read.
    """

    base, dot, rest = text.partition(".")
    if not dot or not rest.startswith("v") or len(rest) < 2:
        return text, None
    if versioned is not None:
        known = {name.lower() for name in versioned}
        return (base, rest[1:]) if base.lower() in known else (text, None)
    return (base, rest[1:]) if _VERSION_SEGMENT.fullmatch(rest) else (text, None)


def base_of(label: str, versioned: Iterable[str] | None = None) -> str:
    """The model a label names, without its version: ``dim_teams.v2`` ->
    ``dim_teams``. A label with no version is returned as it is."""

    return parse_label(label, versioned)[0]


def model_name(label: str) -> str:
    """The model a *model* node id names: ``dim_teams.v2`` -> ``dim_teams``.

    A dbt model name holds no dot, so everything before the first dot is the
    model, whatever the version is spelled (``v2``, ``v1.5``, ``vbeta``). Only
    for a name known to be a model's label: a source (``raw.vendors``) needs
    :func:`parse_label` with the versioned bases.
    """

    return label.split(".", 1)[0]


def unique_id_of(package: str, label: str) -> str:
    """The manifest unique id dbt gives model ``label`` in ``package``:
    ``model.shop.dim_teams.v2`` for a version, ``model.shop.fct_orders``
    otherwise."""

    return f"model.{package}.{label}"


def manifest_node_label(unique_id: str, node: Mapping[str, Any] | None = None) -> str:
    """dbt's own readable name for a manifest node, the one a reader scans.

    A versioned model is labelled ``<name>.v<version>``, which is how dbt spells
    it in its ``fqn``, in ``dbt ls``, and in ``--select``. The version is always
    part of the label, the latest one included: two versions of one model are
    two relations that coexist in the manifest under one ``name``, so the bare
    name cannot tell them apart. Every other node is its manifest ``name``.

    Without the node, the label is read off the unique id: ``model.<package>.
    <name>`` is at its name, a versioned model adds a ``v<N>`` segment (which
    may itself hold a dot, ``v1.5``), and a generic test
    ``test.<package>.<name>.<hash>`` ends in a content hash, so its name is the
    segment before it. Taking the last segment for everything named versioned
    models ``v2`` and warning tests ``3249b83c15``.

    For a model this is the node id; keep lookups of run results keyed on the
    unique id, which is what they cross-reference on.
    """

    if isinstance(node, Mapping):
        name = node.get("name")
        if isinstance(name, str) and name:
            if node.get("resource_type") == "model":
                return label_of(name, node.get("version"))
            return name
    parts = unique_id.split(".")
    if len(parts) < 3:
        return parts[-1] if parts else unique_id
    if parts[0] == "model" and len(parts) >= 4 and parts[3].startswith("v"):
        return f"{parts[2]}.{'.'.join(parts[3:])}"
    # A singular test is `test.<package>.<name>` like a model, so segment count
    # decides, not the resource type: a three-part id is already at its name.
    if parts[0] == "test" and len(parts) > 3:
        return parts[-2]
    return parts[-1]


def semantic_id(kind: str, name: str) -> str:
    """The node id of a semantic model or a metric: ``semantic_model:orders``,
    ``metric:revenue``. Refuses any other kind, which has an id of its own."""

    if kind not in SEMANTIC_KINDS:
        raise ValueError(f"{kind!r} is not one of {', '.join(SEMANTIC_KINDS)}")
    return f"{kind}:{name}"


def parse_semantic_id(text: str) -> tuple[str, str] | None:
    """``metric:revenue`` -> (``metric``, ``revenue``); ``None`` for any id that
    names no semantic model or metric (a model label, a source)."""

    kind, colon, name = text.partition(":")
    if not colon or kind not in SEMANTIC_KINDS or not name:
        return None
    return kind, name


def semantic_id_from_unique_id(unique_id: str) -> str | None:
    """``metric.shop.revenue`` -> ``metric:revenue``; ``None`` for a unique id of
    any other resource type."""

    parts = unique_id.split(".")
    if len(parts) < 3 or parts[0] not in SEMANTIC_KINDS:
        return None
    return semantic_id(parts[0], ".".join(parts[2:]))


def semantic_unique_id(package: str, node_id: str) -> str | None:
    """``metric:revenue`` in ``shop`` -> ``metric.shop.revenue``, the manifest
    unique id; ``None`` where ``node_id`` names no semantic node."""

    parsed = parse_semantic_id(node_id)
    if parsed is None:
        return None
    return f"{parsed[0]}.{package}.{parsed[1]}"


def strip_relation_quoting(relation: str) -> str:
    """``"db"."schema"."table"`` / `` `project.dataset.table` `` / bracketed
    forms down to plain dotted parts, matching adapter-normalized identifiers."""

    text = relation.strip()
    # BigQuery wraps the whole dotted name in one backtick pair; strip before
    # splitting so the dots become visible.
    if text.startswith("`") and text.endswith("`"):
        text = text.strip("`")
    parts = [
        part.strip().strip('"').strip("`").lstrip("[").rstrip("]")
        for part in text.split(".")
    ]
    return ".".join(part for part in parts if part)


def relation_key(relation: str) -> str:
    """How two spellings of one relation compare: quote-stripped and
    case-folded, as the exploration cache compares identifiers."""

    return strip_relation_quoting(relation).lower()


# --- the answer -------------------------------------------------------------------


@dataclass(frozen=True)
class Resolved:
    """What a name translates to: the node ids it names, or why there are none.

    ``labels`` holds one id for a translation to a single node and every
    version's id for a selection. Empty, ``reason`` is one of :data:`REASONS`
    and ``detail`` says it in words.
    """

    labels: tuple[str, ...] = ()
    reason: str | None = None
    detail: str | None = None

    @property
    def label(self) -> str | None:
        """The one node this names, or None (nothing, or several)."""

        return self.labels[0] if len(self.labels) == 1 else None

    def __bool__(self) -> bool:
        return bool(self.labels)


def _none(reason: str, detail: str) -> Resolved:
    return Resolved((), reason, detail)


def unknown_version_detail(base: str, version: str, labels: Iterable[str]) -> str:
    """The words for a version a versioned model does not have."""

    return f"'{base}' has no version '{version}' (its versions are {', '.join(labels)})"


# --- the translations -------------------------------------------------------------


@dataclass
class _Versioned:
    base: str
    labels: list[str] = field(default_factory=list)
    latest: str | None = None
    #: The ``latest_version`` a source stated, whether or not that version is
    #: a node here: a stated default that is missing is not replaced by a guess.
    stated: str | None = None


@dataclass
class NodeIds:
    """Every model node of one project, and its names in every other form.

    Build it with :meth:`from_manifest` (dbt's compiled artifact),
    :meth:`from_files` (the project's YAML and model files, with no compile),
    or :meth:`from_definitions` (a format's
    :class:`~.project_definitions.ProjectDefinitions`), and combine sources with
    :meth:`merge`. Every lookup is case-insensitive and returns the label as
    the project spells it.
    """

    _labels: dict[str, str] = field(default_factory=dict)  # lowered -> label
    _unique_ids: dict[str, str] = field(default_factory=dict)  # label -> uid
    _by_unique_id: dict[str, str] = field(default_factory=dict)  # uid -> label
    _stems: dict[str, str] = field(default_factory=dict)  # label -> stem
    _by_stem: dict[str, str] = field(default_factory=dict)  # lowered stem -> label
    _relations: dict[str, str] = field(default_factory=dict)  # label -> relation
    _by_relation: dict[str, set[str]] = field(default_factory=dict)  # key -> labels
    _versioned: dict[str, _Versioned] = field(default_factory=dict)  # lowered base

    # -- building --------------------------------------------------------------

    def add(
        self,
        name: str,
        version: Any = None,
        *,
        latest: bool = False,
        latest_version: Any = None,
        unique_id: str | None = None,
        stem: str | None = None,
        relation: str | None = None,
    ) -> str:
        """Record model ``name`` (at ``version``) and the names it is known by.

        Returns its label. A later source fills what an earlier one lacked and
        never overwrites what it stated.
        """

        label = label_of(name, version)
        lowered = label.lower()
        label = self._labels.setdefault(lowered, label)
        if version not in (None, ""):
            entry = self._versioned.setdefault(name.lower(), _Versioned(base=name))
            if label not in entry.labels:
                entry.labels.append(label)
            if latest and entry.latest is None:
                entry.latest = label
            if latest_version not in (None, "") and entry.stated is None:
                entry.stated = mv.version_text(latest_version)
        if unique_id:
            self._unique_ids.setdefault(label, unique_id)
            self._by_unique_id.setdefault(unique_id, label)
        if stem:
            self._stems.setdefault(label, stem)
            self._by_stem.setdefault(stem.lower(), label)
        if relation:
            plain = strip_relation_quoting(relation)
            # Only the relation the forward map keeps is indexed back, so a
            # relation a later source states and loses never names this node.
            if plain and self._relations.setdefault(label, plain) == plain:
                self._by_relation.setdefault(plain.lower(), set()).add(label)
        return label

    @classmethod
    def from_manifest(cls, manifest: Mapping[str, Any]) -> NodeIds:
        """Every enabled model in a dbt manifest: its unique id, file stem and
        relation (none for an ephemeral model, which builds none)."""

        ids = cls()
        nodes = manifest.get("nodes") if isinstance(manifest, Mapping) else None
        for unique_id, node in (nodes or {}).items():
            if not isinstance(node, Mapping) or node.get("resource_type") != "model":
                continue
            config = node.get("config")
            if isinstance(config, Mapping) and config.get("enabled") is False:
                continue
            name = node.get("name")
            if not isinstance(name, str) or not name:
                continue
            version = node.get("version")
            path = node.get("original_file_path") or node.get("path")
            relation = node.get("relation_name")
            ids.add(
                name,
                version,
                latest_version=node.get("latest_version"),
                latest=version not in (None, "")
                and mv.version_text(version)
                == mv.version_text(node.get("latest_version")),
                unique_id=str(unique_id),
                stem=PurePosixPath(str(path).replace("\\", "/")).stem if path else None,
                relation=relation if isinstance(relation, str) and relation else None,
            )
        ids._settle_defaults()
        return ids

    def _settle_defaults(self) -> None:
        """Give each versioned model with no stated latest version the one dbt
        resolves an unversioned ``ref()`` to: the greatest version, compared as
        numbers when every version is one (:func:`.model_versions.default_version`)."""

        for entry in self._versioned.values():
            if entry.latest is not None or entry.stated is not None:
                continue
            versions = [self._split(label)[1] for label in entry.labels]
            default = mv.default_version(
                {"versions": [{"v": v} for v in versions if v]}
            )
            if default is not None:
                entry.latest = self._labels.get(label_of(entry.base, default).lower())

    @classmethod
    def from_files(
        cls,
        files: Mapping[str, str],
        model_paths: Iterable[str] | None = None,
        *,
        package: str | None = None,
    ) -> NodeIds:
        """Every model the project's files define, read with no compile.

        A versioned model is read the way dbt reads it (:mod:`.model_versions`:
        ``defined_in``, ``latest_version`` and dbt's default ordering); every
        other model file is one unversioned node named by its stem. With
        ``package``, the project's name, each node's unique id is the one dbt
        gives it. No relation: only a compile knows where a model builds.
        """

        ids = cls()
        vmap = mv.cached_version_map(files, model_paths)
        claimed: set[str] = set()
        for base, model in vmap.items():
            for item in model.versions:
                if item.file is not None:
                    claimed.add(item.file)
                ids.add(
                    base,
                    item.v,
                    latest=item.v == model.default,
                    latest_version=model.latest_version,
                    unique_id=f"model.{package}.{base}.v{item.v}" if package else None,
                    stem=item.stem,
                )
        for stem, paths in mv.model_files(files, model_paths).items():
            if any(path in claimed for path in paths):
                continue
            if mv.lookup(vmap, stem) is not None:
                # The unsuffixed file of a versioned model that no version
                # builds: dbt reads it as no model at all.
                continue
            ids.add(
                stem,
                unique_id=f"model.{package}.{stem}" if package else None,
                stem=stem,
            )
        return ids

    @classmethod
    def from_definitions(cls, definitions: Any) -> NodeIds:
        """The models a format's ``ProjectDefinitions`` places: each label in
        ``model_relations`` with its relation, and each versioned base's latest
        version from ``version_defaults``."""

        ids = cls()
        defaults = dict(getattr(definitions, "version_defaults", None) or {})
        latest_labels = {label.lower() for label in defaults.values()}
        versioned = list(defaults)
        for label, relation in (
            getattr(definitions, "model_relations", None) or {}
        ).items():
            base, version = parse_label(label, versioned)
            ids.add(
                base,
                version,
                latest=label.lower() in latest_labels,
                relation=relation,
            )
        for base, label in defaults.items():
            _, version = parse_label(label, versioned)
            ids.add(base, version, latest=True)
        return ids

    def merge(self, other: NodeIds) -> NodeIds:
        """This project's nodes with what ``other`` adds; ``self`` wins a clash."""

        out = NodeIds()
        for source in (self, other):
            for label in source.nodes():
                base, version = source._split(label)
                entry = source._versioned.get(base.lower())
                out.add(
                    base,
                    version,
                    latest=source._is_latest(label),
                    latest_version=entry.stated if entry is not None else None,
                    unique_id=source._unique_ids.get(label),
                    stem=source._stems.get(label),
                    relation=source._relations.get(label),
                )
        return out

    # -- reading ---------------------------------------------------------------

    def nodes(self) -> list[str]:
        """Every node id, sorted. A versioned model's base name is not one."""

        return sorted(self._labels.values())

    def versioned_bases(self) -> list[str]:
        """The base names of the project's versioned models."""

        return sorted(entry.base for entry in self._versioned.values())

    def is_node(self, name: str) -> bool:
        """Whether ``name`` is one node id (a bare versioned base is not)."""

        return name.lower() in self._labels

    def _split(self, label: str) -> tuple[str, str | None]:
        return parse_label(label, self.versioned_bases())

    def _is_latest(self, label: str) -> bool:
        base, version = self._split(label)
        if version is None:
            return False
        entry = self._versioned.get(base.lower())
        return entry is not None and entry.latest == label

    def _versioned_lookup(self, name: str) -> Resolved | None:
        """``name`` read as a versioned base or a version of one, if it is."""

        base, version = self._split(name)
        entry = self._versioned.get(base.lower())
        if entry is None:
            return None
        if version is None:
            return None
        label = self._labels.get(label_of(entry.base, version).lower())
        if label is None:
            return _none(
                "unknown_version",
                unknown_version_detail(entry.base, version, entry.labels),
            )
        return Resolved((label,))

    def label(self, name: str) -> Resolved:
        """``name`` read as one node id: a label, or a version of one."""

        found = self._labels.get(name.lower())
        if found is not None:
            return Resolved((found,))
        versioned = self._versioned_lookup(name)
        if versioned is not None:
            return versioned
        entry = self._versioned.get(name.lower())
        if entry is not None:
            return _none(
                "bare_name",
                f"'{entry.base}' is a versioned model, so it names no single node "
                f"(its versions are {', '.join(entry.labels)})",
            )
        return _none("unknown_model", f"no model of this project is named '{name}'")

    def for_edge(self, name: str) -> Resolved:
        """The node a reference to ``name`` reads: a bare versioned base is its
        latest version, as an unversioned ``ref()`` resolves."""

        entry = self._versioned.get(name.lower())
        if entry is not None:
            if entry.latest is None and entry.stated is not None:
                return _none(
                    "unknown_version",
                    unknown_version_detail(entry.base, entry.stated, entry.labels)
                    + ", and it is the latest_version an unversioned reference reads",
                )
            if entry.latest is None:
                return _none(
                    "unknown_version",
                    f"'{entry.base}' declares no latest version this project could "
                    f"read (its versions are {', '.join(entry.labels)})",
                )
            return Resolved((entry.latest,))
        return self.label(name)

    def for_selection(self, name: str) -> Resolved:
        """The nodes a selection of ``name`` covers: a bare versioned base is
        every version, as dbt's ``--select`` reads it; a file stem is the node
        it builds."""

        entry = self._versioned.get(name.lower())
        if entry is not None:
            return Resolved(tuple(entry.labels))
        found = self.label(name)
        if found or found.reason == "unknown_version":
            return found
        by_stem = self.from_stem(name)
        return by_stem if by_stem else found

    def from_unique_id(self, unique_id: str) -> Resolved:
        """The node a manifest unique id names."""

        found = self._by_unique_id.get(unique_id)
        if found is not None:
            return Resolved((found,))
        kind = unique_id.split(".", 1)[0]
        if kind != "model":
            return _none("not_a_model", f"'{unique_id}' is a {kind}, not a model")
        if self._by_unique_id:
            # The source said which unique ids exist: one it did not name (another
            # package's model of the same name) is not this project's node.
            return _none("unknown_model", f"no model of this project is '{unique_id}'")
        # A source with no unique ids (the files with no package, a format's
        # definitions) can still read the label off the id.
        return self.label(manifest_node_label(unique_id))

    def to_unique_id(self, label: str) -> str | None:
        """The manifest unique id of a node, where a manifest (or ``package``)
        said what it is."""

        found = self.label(label).label
        return self._unique_ids.get(found) if found else None

    def from_stem(self, stem: str) -> Resolved:
        """The node a model file stem builds (``dim_teams_v2``, or the stem a
        version's ``defined_in`` names)."""

        name = PurePosixPath(stem.replace("\\", "/")).name
        found = self._by_stem.get(name.lower())
        if found is None and PurePosixPath(name).suffix.lower() in _MODEL_SUFFIXES:
            # A file name or path: only a model file's suffix comes off, so a
            # dotted stem (`dim_teams_v1.5`) is looked up whole.
            found = self._by_stem.get(PurePosixPath(name).stem.lower())
        if found is not None:
            return Resolved((found,))
        return _none(
            "unknown_model", f"no model of this project is built from '{stem}'"
        )

    def to_stem(self, label: str) -> str | None:
        """The stem of the file that builds a node."""

        found = self.label(label).label
        return self._stems.get(found) if found else None

    def from_relation(self, relation: str) -> Resolved:
        """The node that builds a warehouse relation, however it is quoted or
        cased."""

        labels = self._by_relation.get(relation_key(relation))
        if not labels:
            return _none(
                "unknown_model",
                f"no model of this project builds '{strip_relation_quoting(relation)}'",
            )
        if len(labels) > 1:
            return _none(
                "ambiguous_relation",
                f"'{strip_relation_quoting(relation)}' is built by "
                f"{', '.join(sorted(labels))}",
            )
        return Resolved((next(iter(labels)),))

    def to_relation(self, label: str) -> str | None:
        """The relation a node builds, quote-stripped (none for an ephemeral
        model, or where nothing compiled said where it builds)."""

        found = self.label(label).label
        return self._relations.get(found) if found else None

    def resolve(self, name: str) -> Resolved:
        """``name`` in whatever form it comes, read as one node: a label, a
        manifest unique id, a file stem, then a warehouse relation. A bare
        versioned base names no single node (``bare_name``)."""

        found = self.label(name)
        if found or found.reason in ("unknown_version", "bare_name"):
            return found
        for attempt in (
            self._by_unique_id.get(name),
            self._by_stem.get(name.lower()),
        ):
            if attempt is not None:
                return Resolved((attempt,))
        by_relation = self.from_relation(name)
        if by_relation or by_relation.reason == "ambiguous_relation":
            return by_relation
        return found
