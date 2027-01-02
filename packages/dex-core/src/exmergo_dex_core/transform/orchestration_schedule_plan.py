"""``transform plan`` derives ``dex_schedule.yml`` in the same plan (#1723).

Where orchestration is on (``orchestration.vendor``) and a plan edits the dbt
project, the schedule is derived from the project as the plan leaves it
(:mod:`..orchestration_derivation`), on the static reference index, since a
plan is not yet applied (#1714), and written as an ``orchestration_yml`` edit
of ``<orchestration.path>/dex_schedule.yml``. A payload that writes the
schedule itself is not derived over.

**Hand edits stand.** The file on disk is compared with what Dex last wrote:
the derivation recorded on the newest applied plan that derived one, else,
where no plan recorded one (the plans are scratch state, and may be gone), the
derivation of the tree as it stood before this plan. Per entry, compared as
text with its line endings, trailing comments and indentation set aside:

- an entry that reads as Dex wrote it is Dex's, and is re-derived, or removed
  where nothing derives it any more;
- an entry that reads otherwise is a hand edit: it stands, byte for byte, and
  is reported under ``data.orchestration.divergences`` where the derivation
  differs from it;
- an entry Dex wrote that is gone from the file was removed by hand, and is
  not put back (with no record of what Dex wrote, nothing shows it was
  removed, so it is added);
- an entry nothing derived is a hand-added one, and stands.

The new file is the old one with only Dex's own entries replaced, removed or
added, and Dex's own job (:mod:`.orchestration_jobs_plan`, #1725) added or
brought up to the settings by the same rule, so its comments, its other entries
and its other jobs keep their bytes;
the line endings and encoding are the edit kind's. A file whose entries are
written as one flow sequence, or whose changed entry is a flow mapping, cannot
be spliced: the derivation is reported and not written. A file the schedule
reader refuses refuses the plan, and is never overwritten.

**The project as the plan leaves it** (#1826). The compiled manifest is read
only where the plan has not superseded it: the models come from the path
families the plan's ``dbt_project.yml`` leaves; a model whose SQL, YAML entry
or project config the plan edits is read from those files, not from the
manifest's ``enabled`` or ``materialized``; a source's relation is the
manifest's only where it agrees with the source's YAML; and a hand-kept entry
naming a model the plan versions stands for the version it now builds, with no
second entry derived for it.
"""

from __future__ import annotations

import contextlib
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import yaml

from .. import orchestration_derivation as od
from ..edits import EditOp
from ..orchestration_schedule import (
    _MODEL_NAME,
    _SOURCE_NAME,
    ScheduleFileError,
    load_schedule,
)
from .materialization import (
    CONFIG_CALL,
    call_value,
    config_value,
    effective_yaml_config,
    materialized,
    project_configs,
    strip_comments,
)
from .plans import EditKind, PlanEdit, PlanError

__all__ = ["ScheduleOutcome", "derive_schedule", "now", "rewrite_entry"]

#: What the derivation reads in it: ``enabled=false``, ``materialized='ephemeral'``.
_DISABLED_ARG = re.compile(r"\benabled\s*=\s*False\b", re.IGNORECASE)
_EPHEMERAL_ARG = re.compile(r"\bmaterialized\s*=\s*['\"]ephemeral['\"]", re.IGNORECASE)
_INCREMENTAL_ARG = re.compile(
    r"\bmaterialized\s*=\s*['\"]incremental['\"]", re.IGNORECASE
)

#: The connectors whose catalog metadata Dex reads partitioning from.
PARTITION_METADATA = frozenset({"bigquery"})


def now() -> datetime:
    """The moment the coming year starts from. The one clock read; tests pin it."""

    return datetime.now(UTC)


@dataclass
class ScheduleOutcome:
    """What deriving gave the plan: the edit (or none), ``data.orchestration``,
    plan warnings, and the derivation to record on the stored plan."""

    edit: PlanEdit | None
    report: dict[str, Any]
    warnings: list[str] = field(default_factory=list)
    record: dict[str, Any] | None = None


def derive_schedule(
    engine: Any,
    view: Any,
    edits: list[PlanEdit],
    orchestration_edits: list[PlanEdit],
    *,
    catalog: Callable[[od.SourceNode], od.PartitionReading] | None = None,
) -> ScheduleOutcome | None:
    """The schedule ``edits`` give, as an ``orchestration_yml`` edit, or
    ``None`` where orchestration is off. Raises :class:`PlanError` where a
    derived entry would be refused by Dagster (naming the model) or the file
    on disk does not load."""

    from .orchestration_edits import SCHEDULE_FILE, orchestration_surface

    surface = orchestration_surface(engine.config, engine.require_repo_root("deriving"))
    if surface is None:
        return None
    path = f"{surface.path}/{SCHEDULE_FILE}"
    if any(e.path == path for e in orchestration_edits):
        # Not derived over, and read as the plan leaves it (#1724).
        from .orchestration_schedule_view import written_by_payload

        return written_by_payload(
            engine, view, edits, orchestration_edits, path, catalog=catalog
        )

    settings = _settings(engine)
    if catalog is None:
        catalog = _catalog(engine, view)
    after = _graph(view, edits)
    derivation = od.derive(after.graph, settings, catalog)

    # The file as the derivation read it, its content and the hash the plan
    # is pinned to taken from one read: a save between this read and storage
    # refuses the plan rather than being pinned as its preimage and
    # overwritten on apply (#1825).
    found, preimage = _read_pinned(surface, path)
    report: dict[str, Any] = {"schedule": path, "derived": True}
    warnings = [*after.warnings, *derivation.warnings]
    notes = [*after.notes, *derivation.notes]

    reference_kind, reference, reference_plan = _reference(engine, path)
    if found is not None:
        try:
            on_disk = load_schedule(found.content)
        except ScheduleFileError as error:
            raise PlanError(
                f"{path} does not load, so the derivation does not overwrite it: "
                f"{error}. Fix the file, or plan it yourself as an orchestration_yml "
                "edit"
            ) from None
        if reference is None:
            reference_kind = "tree_before_plan"
            baseline = od.derive(_graph(view, []).graph, settings, catalog)
            reference = {
                e.identity: _normalized("\n".join(e.lines())) for e in baseline.entries
            }
    else:
        on_disk = None
        reference_kind = "no_file"

    report["reference"] = {"kind": reference_kind}
    if reference_plan is not None:
        report["reference"]["plan_id"] = reference_plan

    refused = [
        message
        for name, message in derivation.refused.items()
        if not _hand_kept(on_disk, reference, ("model", name))
    ]
    if refused:
        raise PlanError(
            "the derived schedule would hold entries Dagster refuses: "
            + "; ".join(refused)
        )
    # An entry edited by hand stands in place of a refused one: the refusal is
    # said, and the plan goes on.
    warnings.extend(
        f"{path}: the declarations give an entry Dagster refuses, and the entry "
        f"edited by hand stands in its place: {message}"
        for name, message in sorted(derivation.refused.items())
        if _hand_kept(on_disk, reference, ("model", name))
    )

    from . import orchestration_jobs_plan as jobs_plan

    job = jobs_plan.derived_job(engine)
    job_reference = None
    if on_disk is None:
        new_text = derivation.text() + jobs_plan.jobs_block(job)
        rows = [_row(entry, derivation, "added") for entry in derivation.entries]
        divergences: list[dict[str, Any]] = []
        unwritten = None
        job_rows = [{**job.row(), "status": "added", "derived": True}]
    else:
        assert found is not None and reference is not None  # noqa: S101
        new_text, rows, divergences, unwritten = _splice(
            found.content,
            on_disk,
            reference,
            derivation,
            record=reference_kind == "last_plan",
            version_of=after.version_of,
        )
        # The job, by the entries' rule, spliced into the text they leave.
        job_reference = jobs_plan.reference_jobs(engine, path)
        new_text, job_rows, job_divergences, job_unwritten = jobs_plan.splice_jobs(
            new_text if unwritten is None else found.content,
            job,
            job_reference,
            record=reference_kind == "last_plan",
        )
        if unwritten is not None:
            new_text = found.content
            report["jobs_written"] = False
        divergences.extend(job_divergences)
        if job_unwritten is not None:
            report["jobs_written"] = False
            warnings.append(
                f"{path}: the derived job is not written, since {job_unwritten}; "
                "it is listed under data.orchestration.jobs"
            )
        if job_divergences:
            warnings.append(
                f"{path}: job {job.name} edited or removed by hand stands, and "
                "differs from what orchestration.scheduled_checks_cron and "
                "orchestration.default_schedule.tz give; listed under "
                "data.orchestration.divergences"
            )

    report["entries"] = sorted(rows, key=_row_order)
    report["divergences"] = divergences
    if notes:
        report["notes"] = notes
    entry_divergences = [d for d in divergences if d.get("kind") != "job"]
    if entry_divergences:
        warnings.append(
            f"{path}: {len(entry_divergences)} entr"
            + ("y" if len(entry_divergences) == 1 else "ies")
            + " edited by hand stand"
            + ("s" if len(entry_divergences) == 1 else "")
            + " and differ from what the declarations give; listed under "
            "data.orchestration.divergences"
        )
    warnings.extend(
        f"{path}: the hand-kept entry for model {divergence['name']} names a model "
        "the derivation gives no entry (deleted, disabled, ephemeral or refused); "
        "where the manifest lacks it, the Dex component refuses to load the file"
        for divergence in divergences
        if divergence["derived"] is None and divergence.get("kind") == "model"
    )
    edit: PlanEdit | None = None
    if unwritten is not None:
        report["written"] = False
        warnings.append(
            f"{path}: the derived changes are not written, since {unwritten}; "
            "they are listed under data.orchestration.entries"
        )
    elif found is None and not derivation.entries:
        # Nothing to schedule and no file: a plan writes no empty schedule.
        report["written"] = False
        job_rows = []
    elif found is None or new_text != found.content:
        edit = PlanEdit(
            path=path,
            kind=EditKind.ORCHESTRATION_YML,
            op=EditOp.UPSERT,
            new_content=new_text,
            old_content_hash=preimage,
        )
        report["written"] = True
    else:
        report["written"] = False
    # The rows changed first, the orphans, a trigger outside its window and the
    # probe price, read from the file as the plan leaves it (#1724).
    from .orchestration_schedule_view import complete

    warnings.extend(
        complete(
            engine,
            report,
            after.graph,
            derivation,
            (
                edit.new_content
                if edit is not None
                else (found.content if found is not None else None)
            ),
            path=path,
            now=settings.now,
            version_of=after.version_of,
            package_models=after.package_models,
            run_children=after.run_children,
            snapshots=after.snapshots,
        )
    )
    # The job's next ticks and its per-day price (#1725).
    from .declarations import post_change_files

    left = (
        edit.new_content
        if edit is not None
        else (found.content if found is not None else None)
    )

    warnings.extend(
        jobs_plan.report_jobs(
            engine,
            report,
            job_rows,
            post_change_files(view, edits),
            now=settings.now,
            edits=edits,
        )
    )
    return ScheduleOutcome(
        edit=edit,
        report=report,
        warnings=warnings,
        # What Dex wrote, for the next plan: nothing, where the derivation was
        # not written, so the last derivation written stays the reference. The
        # job is recorded as derived, so a job reading as it is Dex's next time.
        record=(
            None
            if unwritten is not None
            else {
                "schedule": path,
                "derived": _recorded(
                    derivation,
                    {
                        identity: reference[identity]
                        for identity in (("model", n) for n in derivation.refused)
                        if reference is not None and reference.get(identity)
                    },
                )
                + jobs_plan.recorded_block(left, job, job_reference),
                **_removals(on_disk, reference, reference_kind),
            }
        ),
    )


def _read_pinned(surface: Any, path: str) -> tuple[Any, str]:
    """The schedule file and the sha256 of its bytes, from one read; with no
    file, ``None`` and the absent base."""

    import hashlib

    from ..edits import content_hash
    from .orchestration_edits import CurrentFile
    from .plans import ABSENT_BASE

    if surface.read(path) is None:  # refuses what is not a file, as before
        return None, ABSENT_BASE
    try:
        raw = surface.contained(path).read_bytes()
    except FileNotFoundError:
        return None, ABSENT_BASE
    try:
        content = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise PlanError(f"'{path}' is not UTF-8 text") from None
    # As ``read_text`` gives it: universal newlines.
    content = content.replace("\r\n", "\n").replace("\r", "\n")
    found = CurrentFile(content=content, sha256=content_hash(content))
    return found, hashlib.sha256(raw).hexdigest()


def _removals(
    on_disk: Any, reference: Mapping[tuple[str, str], str] | None, kind: str
) -> dict[str, Any]:
    """The entries Dex wrote that a person removed, recorded apart from the
    derivation (#1825): each identity the last plan's record holds and the
    file does not, whether or not anything derives it now, so an entry that
    stops deriving and derives again stays removed."""

    if on_disk is None or reference is None or kind != "last_plan":
        return {}
    present = {(e.kind, e.name) for e in on_disk.entries}
    removed = [
        {"kind": identity[0], "name": identity[1], "text": text}
        for identity, text in sorted(reference.items())
        if identity not in present and identity[0] in ("model", "source")
    ]
    return {"removed": removed} if removed else {}


# --- what the derivation reads ----------------------------------------------------


def _settings(engine: Any) -> od.Settings:
    orchestration = engine.config.orchestration
    connector = engine.connector or engine.config.connector
    problem = od.zone_problem(orchestration.default_schedule.tz)
    if problem is not None:
        raise PlanError(f"orchestration.default_schedule.tz: {problem}")
    return od.Settings(
        lead_seconds=orchestration.deadline_lead_seconds,
        lag_margin_seconds=orchestration.lag_margin_seconds,
        default_cron=orchestration.default_schedule.cron,
        default_tz=orchestration.default_schedule.tz,
        now=now(),
        partition_metadata=connector in PARTITION_METADATA,
    )


def _catalog(engine: Any, view: Any) -> Callable[[od.SourceNode], od.PartitionReading]:
    """Each source's partitioning from the connector's catalog, read once and
    only where a rung needs it. A read that fails is ``unreadable``."""

    readings: dict[str, od.PartitionReading] = {}
    opened: list[Any] = []

    def read(source: od.SourceNode) -> od.PartitionReading:
        if source.relation is None:
            return od.PartitionReading(status="missing")
        if source.relation in readings:
            return readings[source.relation]
        try:
            if not opened:
                opened.append(engine._adapter("transform plan"))
            adapter = opened[0]
            reader = getattr(adapter, "partitioning", None)
            in_scope = getattr(adapter, "in_scope", None)
            namespace = source.relation.rsplit(".", 1)[0]
            if in_scope is not None and not in_scope(namespace):
                # The source allowlist is a cost boundary: a relation outside
                # it is not read, even for free metadata.
                reading = od.PartitionReading(status="outside_allowlist")
            elif reader is None:
                reading = od.PartitionReading(status="unreadable")
            else:
                raw = reader(source.relation)
                reading = od.PartitionReading(
                    status=str(raw.get("status", "unreadable")),
                    partition_kind=raw.get("partition_kind"),
                    partitioned_on=raw.get("partitioned_on"),
                    clustered_on=tuple(raw.get("clustered_on") or ()),
                )
        except Exception:
            reading = od.PartitionReading(status="unreadable")
        readings[source.relation] = reading
        return reading

    return read


@dataclass
class _Read:
    graph: od.ProjectGraph
    notes: list[str]
    warnings: list[str] = field(default_factory=list)
    #: Every model node id the project defines, disabled, ephemeral and
    #: package models included: what an entry may name and still exist.
    known_models: frozenset[str] = frozenset()
    package_models: frozenset[str] = frozenset()
    #: Every node's children, installed packages' models included, which the
    #: derivation's own graph leaves out: a ``downstream`` entry's condition
    #: reaches a project model below a package's model too.
    run_children: Mapping[str, frozenset[str]] = field(default_factory=dict)
    #: The snapshots, installed packages' included: each runs with the models
    #: below it (#2257).
    snapshots: frozenset[str] = frozenset()
    #: The models that build nothing, case-folded. A package's are known only
    #: from a manifest, so ``manifest_read`` says whether there was one.
    ephemeral: frozenset[str] = frozenset()
    manifest_read: bool = False
    #: The version label an entry's model name builds once the plan lands
    #: (a versioned model's bare name, its default version), or ``None``.
    version_of: Callable[[str], str | None] = lambda _name: None


def _graph(view: Any, edits: list[PlanEdit]) -> _Read:
    """The project ``edits`` leave, as the derivation reads it: models by node
    id (a version by its label), sources, and each node's children, ephemeral
    models contracted and disabled ones left out."""

    from .. import graph_check
    from ..dbt_project import node_files
    from .commands import _post_change_index
    from .declarations import post_change_files

    view = _proposed_view(view, edits)
    index = _post_change_index(view, edits)
    files = post_change_files(view, edits)
    side = graph_check.from_index(index)
    known_models = frozenset(
        node_id for node_id, kind, _scope in side.nodes.values() if kind == "model"
    )
    manifest = getattr(view, "manifest", None) or None
    nodes = node_files(index.view)
    superseded = _superseded(index, nodes, view, edits)
    ephemeral = _configured(index, nodes, files, manifest, "ephemeral", superseded)
    # A seed or a snapshot is an asset the schedule file has no entry for, and
    # an ephemeral model builds nothing: each is drawn through, its parents
    # joined to its children, so a consumer below one still counts above it.
    through = ephemeral | {
        key
        for key, (_id, kind, _scope) in side.nodes.items()
        if kind in ("seed", "snapshot")
    }
    # Read before the contraction: a package's model can read a project's
    # snapshot, which the contraction takes out with the edges into it.
    reads = [(p, c) for p, c, kind in side.edges if kind in ("ref", "source")]
    # By block name, a package's too where the project reads it. One behind it is
    # in the index alone.
    snapshots = {
        node_id for node_id, kind, _scope in side.nodes.values() if kind == "snapshot"
    }
    packaged = {
        name: node[0]
        for name in index.defined_nodes()
        if (node := index.package_node_kind(name))
    }
    snapshots |= {name for name, kind in packaged.items() if kind == "snapshot"}
    graph_check.contract_ephemeral(side, through, keep=set())

    disabled = _configured(index, nodes, files, manifest, "disabled", superseded)
    incremental = _configured(index, nodes, files, manifest, "incremental", superseded)
    notes: list[str] = []
    warnings: list[str] = []
    models: dict[str, od.ModelNode] = {}
    for key, (node_id, kind, scope) in sorted(side.nodes.items()):
        if kind != "model" or key in disabled:
            continue
        if scope != "project":
            notes.append(
                f"model {node_id}: an installed package's model, which the "
                "derivation reads no declaration or graph for, so it has no entry "
                "and keeps the component's own spec"
            )
            continue
        if not _MODEL_NAME.fullmatch(node_id):
            notes.append(
                f"model {node_id}: the schedule file cannot name it, so it has no entry"
            )
            continue
        models[node_id] = od.ModelNode(
            name=node_id,
            declared=_declared(files, node_id, notes),
            partitions=_partitions(files, node_id, key in incremental, warnings),
        )
    sources = _sources(files, manifest, view, edits)
    children: dict[str, set[str]] = {}
    for parent, child, _kind in side.edges:
        if child in models and (parent in models or parent in sources):
            children.setdefault(parent, set()).add(child)
    run_children: dict[str, set[str]] = {}
    # The index's own graph names a snapshot by its file, not its block, so it
    # is read only for the edges into a package's nodes, which `side` lacks.
    reads += [
        (edge.parent, edge.child)
        for edge in index.graph().edges
        if index.package_node_kind(edge.child) is not None
    ]
    for parent, child in reads:
        if child.lower() not in disabled:
            run_children.setdefault(parent, set()).add(child)
    return _Read(
        graph=od.ProjectGraph(
            models=models,
            sources={n: s for n, s in sources.items() if _SOURCE_NAME.fullmatch(n)},
            children={k: frozenset(v) for k, v in children.items()},
        ),
        notes=notes,
        warnings=warnings,
        known_models=known_models,
        package_models=frozenset(
            name for name, kind in packaged.items() if kind == "model"
        ),
        run_children={k: frozenset(v) for k, v in run_children.items()},
        snapshots=frozenset(snapshots),
        ephemeral=frozenset(ephemeral),
        manifest_read=manifest is not None,
        version_of=_version_of(files),
    )


def _version_of(files: Mapping[str, str]) -> Callable[[str], str | None]:
    """The version label a model name builds in ``files``: a versioned
    model's bare name builds its default version, as an unversioned ``ref()``
    resolves it; any other name, ``None``."""

    from .. import model_versions as mv

    vmap = mv.cached_version_map(files)

    def version_of(name: str) -> str | None:
        found = mv.lookup(vmap, name)
        return found.default_label if found is not None else None

    return version_of


#: The ``dbt_project.yml`` keys naming each path family, with dbt's defaults.
_PATH_KEYS = (
    ("model", "model-paths", "models", "model_paths"),
    ("macro", "macro-paths", "macros", "macro_paths"),
    ("snapshot", "snapshot-paths", "snapshots", "snapshot_paths"),
    ("seed", "seed-paths", "seeds", "seed_paths"),
    ("test", "test-paths", "tests", "test_paths"),
    ("analysis", "analysis-paths", "analyses", "analysis_paths"),
)


def _proposed_view(view: Any, edits: list[PlanEdit]) -> Any:
    """``view`` with the path families the plan's ``dbt_project.yml`` leaves
    (#1826): a file under a path it drops leaves the project, and one under a
    path it adds joins it, read from disk. The plan's other edits are overlaid
    later, as before. Unchanged where the plan leaves the paths alone."""

    from pathlib import Path

    from ..dbt_project import _FAMILY_SUFFIXES, PROJECT_FILE, SourceFile, content_hash

    edit = next(
        (
            e
            for e in edits
            if e.path == PROJECT_FILE
            and e.kind is not EditKind.ORCHESTRATION_YML
            and e.op is EditOp.UPSERT
            and e.new_content is not None
        ),
        None,
    )
    if edit is None:
        return view
    try:
        raw = yaml.safe_load(edit.new_content or "") or {}
    except yaml.YAMLError:
        return view
    if not isinstance(raw, dict):
        return view
    paths: dict[str, list[str]] = {}
    for _family, key, default, attribute in _PATH_KEYS:
        stated = raw.get(key, [default])
        if not isinstance(stated, list) or not all(isinstance(p, str) for p in stated):
            return view  # a value dbt would refuse: read the paths as they were
        paths[attribute] = [p.strip("/").removeprefix("./") for p in stated]
    if all(paths[a] == list(getattr(view, a)) for *_x, a in _PATH_KEYS):
        return view

    def under(path: str, configured: str) -> bool:
        if configured in (".", ""):
            return True  # the project root holds every path
        return path == configured or path.startswith(configured.rstrip("/") + "/")

    scan: dict[str, set[str]] = {}
    for family, _key, _default, attribute in _PATH_KEYS:
        for configured in paths[attribute]:
            scan.setdefault(configured, set()).update(_FAMILY_SUFFIXES[family])
    files = {
        path: source
        for path, source in view.files.items()
        if any(
            under(path, configured) and Path(path).suffix in suffixes
            for configured, suffixes in scan.items()
        )
    }
    root = Path(view.root)
    # What each folder was read for: a folder read again only for the file
    # types the plan newly admits there (a seed folder made a model folder).
    known: dict[str, set[str]] = {}
    for family, _k, _d, attribute in _PATH_KEYS:
        for configured in getattr(view, attribute):
            known.setdefault(configured, set()).update(_FAMILY_SUFFIXES[family])
    for configured, suffixes in scan.items():
        base = root / configured
        if not suffixes - known.get(configured, set()) or not base.is_dir():
            continue
        for found in sorted(base.rglob("*")):
            rel = found.relative_to(root).as_posix()
            if found.suffix not in suffixes or not found.is_file() or rel in files:
                continue
            try:
                content = found.read_text(encoding="utf-8")
            except (OSError, UnicodeError):
                continue
            files[rel] = SourceFile(
                path=rel, content=content, sha256=content_hash(content)
            )
    return view.model_copy(update={**paths, "files": files})


def _superseded(
    index: Any, nodes: Mapping[str, Any], view: Any, edits: list[PlanEdit]
) -> set[str]:
    """Node ids, case-folded, of the models whose config the plan restates:
    its edits touch the model's SQL, ``dbt_project.yml``, or a YAML file
    whose text names the model before or after. The manifest's answer for
    them predates the plan, so it is not read (#1826)."""

    from .. import model_versions as mv
    from ..dbt_project import PROJECT_FILE, node_name

    edited = {e.path: e for e in edits if e.kind is not EditKind.ORCHESTRATION_YML}
    labels = {
        path: (index.version_label_of_file(path) or node_name(path))
        for path in nodes
        if path.endswith(".sql")
    }
    if PROJECT_FILE in edited and _restates_models(view, edited[PROJECT_FILE]):
        return {label.lower() for label in labels.values()}
    texts: list[str] = []
    for path, edit in edited.items():
        if not path.endswith((".yml", ".yaml")):
            continue
        before = view.files.get(path)
        texts.append(getattr(before, "content", "") or "")
        texts.append(edit.new_content or "")
    names = set().union(*(_model_names(text) for text in texts))
    return {
        label.lower()
        for path, label in labels.items()
        if path in edited or mv.split_label(label)[0].lower() in names
    }


def _model_names(text: str) -> set[str]:
    """The model names a properties file's ``models:`` list holds, case-folded,
    whatever its layout (a flow list, a trailing comment). A file that does
    not parse names every ``name:`` it writes, so nothing it may restate is
    read from the manifest."""

    try:
        parsed = yaml.safe_load(text) or {}
    except yaml.YAMLError:
        return {
            m.group(1).lower()
            for m in re.finditer(r"name:\s*['\"]?([\w.]+)", text, re.IGNORECASE)
        }
    models = parsed.get("models") if isinstance(parsed, dict) else None
    return {
        entry["name"].lower()
        for entry in models or []
        if isinstance(entry, dict) and isinstance(entry.get("name"), str)
    }


def _restates_models(view: Any, edit: PlanEdit) -> bool:
    """Whether a ``dbt_project.yml`` edit changes its ``models:`` config or a
    path family: another key (``vars``, ``name``) restates no model's config."""

    from pathlib import Path

    from ..dbt_project import PROJECT_FILE

    if edit.op is not EditOp.UPSERT:
        return True
    try:
        before = (
            yaml.safe_load((Path(view.root) / PROJECT_FILE).read_text(encoding="utf-8"))
            or {}
        )
        after = yaml.safe_load(edit.new_content or "") or {}
    except (OSError, UnicodeError, yaml.YAMLError):
        return True
    if not isinstance(before, dict) or not isinstance(after, dict):
        return True
    keys = ["models", *(key for _f, key, _d, _a in _PATH_KEYS)]
    return any(before.get(key) != after.get(key) for key in keys)


def _partitions(
    files: Mapping[str, str], label: str, incremental: bool, warnings: list[str]
) -> tuple[tuple[str, str], ...] | None:
    """The ``partitions`` (#1738) one model's YAML declares, as the plan leaves
    it, in the schedule file's key order; ``None`` where it declares none, or
    where the model is no longer incremental (said as a warning, since the
    component would refuse to load the entry)."""

    from ..semantic_declarations import Partitions
    from .drafting import read_declared

    raw = read_declared(files, label).get("partitions")
    if raw is None:
        return None
    try:
        partitions = Partitions.model_validate(raw)
    except ValueError:
        warnings.append(
            f"model {label}: the partitions it declares do not read as a "
            "declaration, so its schedule entry carries none"
        )
        return None
    if not incremental:
        warnings.append(
            f"model {label}: it declares partitions, but dbt no longer "
            "materializes it incremental, so its schedule entry carries none; "
            "make it incremental again, or drop its partitions"
        )
        return None
    out = [("grain", partitions.grain.value), ("start", partitions.start)]
    if partitions.column is not None:
        out.append(("column", partitions.column))
    return tuple(out)


def _configured(
    index: Any,
    nodes: Mapping[str, Any],
    files: Mapping[str, str],
    manifest: Any,
    which: str,
    superseded: set[str] | frozenset[str] = frozenset(),
) -> set[str]:
    """Node ids, case-folded, of the models ``disabled`` (dbt builds nothing for
    them), ``ephemeral`` (dbt inlines them) or ``incremental`` (#1738), read
    with dbt's precedence: the
    model's own ``{{ config(...) }}`` (comments read as nothing), else its YAML
    entry's ``config``, else the folder config of ``dbt_project.yml``; and the
    manifest's own answer where one was read, for the models the plan does not
    restate (``superseded``, #1826): the manifest predates the plan."""

    from ..dbt_project import node_name
    from ..node_ids import manifest_node_label

    key, wanted = ("enabled", False) if which == "disabled" else ("materialized", which)
    pattern = {
        "disabled": _DISABLED_ARG,
        "ephemeral": _EPHEMERAL_ARG,
        "incremental": _INCREMENTAL_ARG,
    }[which]
    project = project_configs(files)
    found: set[str] = set()
    for path, source in nodes.items():
        if not path.endswith(".sql"):
            continue
        content = strip_comments(files.get(path, getattr(source, "content", "")) or "")
        label = index.version_label_of_file(path) or node_name(path)
        calls = [m.group(1) for m in CONFIG_CALL.finditer(content)]
        stated = [c for c in calls if re.search(rf"\b{key}\s*=", c, re.IGNORECASE)]
        if which == "incremental":
            # Read as the declaration check reads it, the dictionary form of
            # `config()` and a version's own config included (#1738).
            value = (
                materialized({**files, path: content}, path, node_name(path))
                == "incremental"
            )
        elif stated:
            value = bool(pattern.search(stated[-1]))
        elif any(call_value(c, key)[0] for c in calls):
            # The dictionary form, `config({'enabled': false})`: the files as
            # the plan leaves them answer before the manifest does (#1826).
            value = _setting(
                config_value({**files, path: content}, path, node_name(path), key)
            ) == _setting(wanted)
        elif key in (entry := effective_yaml_config(files, path, node_name(path))):
            value = entry[key] == wanted
        else:
            value = project(path, key) == wanted
        if value:
            found.add(label.lower())
    if isinstance(manifest, Mapping):
        if which == "disabled":
            for unique_id, nodes_of in (manifest.get("disabled") or {}).items():
                for node in nodes_of if isinstance(nodes_of, list) else []:
                    if (
                        isinstance(node, Mapping)
                        and node.get("resource_type") == "model"
                    ):
                        label = manifest_node_label(str(unique_id), dict(node))
                        if label.lower() not in superseded:
                            found.add(label.lower())
        elif which == "ephemeral":
            from .. import graph_check

            found |= graph_check.ephemeral_nodes(index, manifest)[0] - set(superseded)
    return found


def _setting(value: Any) -> str:
    """A config value as text, case-folded and unquoted: ``False``, ``false``
    and ``'false'`` read alike."""

    return str(value).strip().strip("'\"").lower()


def _declared(
    files: Mapping[str, str], label: str, notes: list[str]
) -> tuple[od.Declared, ...]:
    """The freshness declarations of one model's columns, as the plan leaves
    its YAML. A block the declaration grammar refuses is named and left out."""

    from ..semantic_declarations import Freshness
    from .drafting import read_declared

    stated = read_declared(files, label)
    out: list[od.Declared] = []
    for column, declared in sorted((stated.get("columns") or {}).items()):
        raw = declared.get("freshness") if isinstance(declared, dict) else None
        if raw is None:
            continue
        try:
            freshness = Freshness.model_validate(raw)
        except ValueError:
            notes.append(
                f"model {label}: the freshness declared on {column} does not read "
                "as a declaration, so it gives no entry"
            )
            continue
        basis = getattr(freshness.basis, "value", str(freshness.basis))
        if freshness.deadline is not None:
            hour, minute = (int(p) for p in freshness.deadline.split(":"))
            out.append(
                od.Declared(
                    kind="deadline",
                    column=str(column),
                    basis=basis,
                    deadline=(hour, minute),
                    timezone=freshness.timezone,
                    days=tuple(freshness.days) if freshness.days else None,
                    lead_seconds=freshness.lead_seconds,
                )
            )
        if freshness.max_lag_seconds is not None:
            out.append(
                od.Declared(
                    kind="lag",
                    column=str(column),
                    basis=basis,
                    lag_seconds=int(freshness.max_lag_seconds),
                )
            )
    return tuple(out)


def _sources(
    files: Mapping[str, str], manifest: Any, view: Any, edits: list[PlanEdit]
) -> dict[str, od.SourceNode]:
    """Every source table the project's YAML declares, with its
    ``loaded_at_field`` (the table's, else the source's) and its relation."""

    from .source_placement import SourceKey, changes, project_name, source_key

    changed = changes(view, edits)
    found: dict[str, od.SourceNode] = {}
    project = project_name(view)
    manifest_relations: dict[SourceKey, str] = {}
    if isinstance(manifest, Mapping):
        for node in (manifest.get("sources") or {}).values():
            if isinstance(node, Mapping) and isinstance(node.get("relation_name"), str):
                key = (
                    node.get("package_name") or project,
                    node.get("source_name"),
                    node.get("name"),
                )
                manifest_relations[key] = (
                    node["relation_name"].replace("`", "").replace('"', "")
                )
    for path in sorted(files):
        if not path.endswith((".yml", ".yaml")) or path == "dbt_project.yml":
            continue
        try:
            parsed = yaml.safe_load(files[path])
        except yaml.YAMLError:
            continue
        if not isinstance(parsed, dict):
            continue
        for source in parsed.get("sources") or []:
            if not isinstance(source, dict) or not isinstance(source.get("name"), str):
                continue
            source_field = _loaded_at(source)
            for table in source.get("tables") or []:
                if not isinstance(table, dict) or not isinstance(
                    table.get("name"), str
                ):
                    continue
                name = f"{source['name']}.{table['name']}"
                if name in found:
                    continue
                key = source_key(project, source, table)
                if key in changed:
                    parts = changed[key]
                    relation = ".".join(parts) if parts else None
                else:
                    # The manifest's only where it still agrees with the YAML
                    # (#1826): one compiled before an edit describes the old
                    # table.
                    relation = _agreeing(
                        manifest_relations.get(key), source, table
                    ) or _relation(source, table)
                found[name] = od.SourceNode(
                    name=name,
                    loaded_at_field=_loaded_at(table) or source_field,
                    relation=relation,
                    placement_unresolved=key in changed and relation is None,
                )
    return found


def _loaded_at(block: Mapping[str, Any]) -> str | None:
    config = block.get("config") if isinstance(block.get("config"), Mapping) else {}
    freshness = (
        block.get("freshness") if isinstance(block.get("freshness"), Mapping) else {}
    )
    for named in (
        block.get("loaded_at_field"),
        config.get("loaded_at_field"),
        freshness.get("loaded_at_field"),
    ):
        if isinstance(named, str) and named.strip():
            return named.strip()
    return None


def _agreeing(
    relation: str | None, source: Mapping[str, Any], table: Mapping[str, Any]
) -> str | None:
    """The manifest's relation for a source table, where it agrees with the
    YAML as the plan leaves it (#1826): its identifier, and its schema and
    database where the YAML names them, the schema defaulting to the source's
    name as dbt's does. A plan that changes them leaves the manifest
    describing the old table, so it is not read."""

    if relation is None:
        return None
    parts = [p.lower() for p in relation.split(".")]
    stated = (
        (table.get("identifier") or table.get("name"), 1),
        (source.get("schema") or source.get("dataset") or source.get("name"), 2),
        (source.get("database") or source.get("project"), 3),
    )
    for value, back in stated:
        if value is None:
            continue
        if not isinstance(value, str) or len(parts) < back:
            return None
        if parts[-back] != value.strip('"`').lower():
            return None
    return relation


def _relation(source: Mapping[str, Any], table: Mapping[str, Any]) -> str | None:
    """``database.schema.identifier`` as the source's YAML writes it, where it
    names a database; the catalog is read only for a relation named whole."""

    database = source.get("database") or source.get("project")
    schema = source.get("schema") or source.get("dataset") or source.get("name")
    identifier = table.get("identifier") or table.get("name")
    if not all(isinstance(p, str) and p for p in (database, schema, identifier)):
        return None
    return f"{database}.{schema}.{identifier}"


def _reference(
    engine: Any, path: str
) -> tuple[str, dict[tuple[str, str], str] | None, str | None]:
    """What Dex last wrote: the derivation on the newest applied plan that
    recorded one, per entry. ``None`` where no plan recorded one."""

    with contextlib.suppress(Exception):
        store = engine.require_full_store("reading the last derived schedule")
        applied = [
            plan
            for plan in store.list_plans()
            if plan.applied_at is not None
            and isinstance(plan.orchestration, dict)
            and plan.orchestration.get("schedule") == path
            and isinstance(plan.orchestration.get("derived"), str)
        ]
        if applied:
            newest = max(applied, key=lambda p: (p.applied_at, p.created_at))
            text = newest.orchestration["derived"]
            with contextlib.suppress(ScheduleFileError):
                # The entries removed by hand, recorded apart (#1825), then
                # the derivation, which wins where both name an entry.
                reference = {
                    (r["kind"], r["name"]): r["text"]
                    for r in newest.orchestration.get("removed") or []
                    if isinstance(r, dict)
                    and isinstance(r.get("kind"), str)
                    and isinstance(r.get("name"), str)
                    and isinstance(r.get("text"), str)
                }
                reference.update(
                    {
                        (e.kind, e.name): _normalized(e.text)
                        for e in load_schedule(text, recorded=True).entries
                    }
                )
                return "last_plan", reference, newest.plan_id
    return "tree_before_plan", None, None


# --- the splice -------------------------------------------------------------------


def _normalized(text: str) -> str:
    """An entry's text as compared: no BOM, LF, no trailing whitespace, no
    trailing blank or comment lines, its dash moved to column 0."""

    lines = text.replace("\ufeff", "").replace("\r\n", "\n").split("\n")
    lines = [line.rstrip() for line in lines]
    while lines and (not lines[-1].strip() or lines[-1].lstrip().startswith("#")):
        lines.pop()
    if not lines:
        return ""
    dash = len(lines[0]) - len(lines[0].lstrip())
    return "\n".join(
        line[dash:] if line[:dash].strip() == "" else line.lstrip() for line in lines
    )


def _hand_kept(
    on_disk: Any, reference: Mapping[tuple[str, str], str] | None, identity: tuple
) -> bool:
    if on_disk is None:
        return False
    for entry in on_disk.entries:
        if (entry.kind, entry.name) == identity:
            return _normalized(entry.text) != (reference or {}).get(identity)
    return False


def _row(entry: od.Entry, derivation: od.Derivation, status: str) -> dict[str, Any]:
    extra = derivation.rows.get(entry.identity, {})
    row = {**entry.row(), "status": status}
    for key in ("notes", "warnings"):
        if extra.get(key):
            row[key] = list(extra[key])
    for key in ("carried", "consumers", "probe_reason"):
        if extra.get(key):
            row[key] = extra[key]
    if extra.get("not_carried"):
        row["not_carried_detail"] = extra["not_carried"]
    return row


def _row_order(row: Mapping[str, Any]) -> tuple[int, str]:
    return (0 if "model" in row else 1, str(row.get("model") or row.get("source")))


def _splice(
    content: str,
    on_disk: Any,
    reference: Mapping[tuple[str, str], str],
    derivation: od.Derivation,
    *,
    record: bool,
    version_of: Callable[[str], str | None] = lambda _name: None,
) -> tuple[str, list[dict[str, Any]], list[dict[str, Any]], str | None]:
    """The file with Dex's own entries brought up to the derivation, its rows,
    its divergences, and why it could not be written (or ``None``).

    A hand-kept entry naming a model the plan versions (``orders``, now
    ``orders.v1`` and ``orders.v2``) builds the version its name resolves to
    (``version_of``), so it stands for that version's entry and no second
    entry is derived for the same model (#1826)."""

    derived = {e.identity: e for e in derivation.entries}
    lines = content.split("\n")
    disk = {(e.kind, e.name): e for e in on_disk.entries}
    # A hand-kept entry under a versioned model's bare name: the derived
    # entry of the version it builds is not added beside it.
    stands_for: dict[tuple[str, str], tuple[str, str]] = {}
    for identity, written in disk.items():
        if identity[0] != "model" or identity in derived:
            continue
        label = version_of(identity[1])
        target = ("model", label) if label is not None else None
        if (
            target is None
            or target not in derived
            or target in disk
            or reference.get(identity) == _normalized(written.text)
        ):
            continue
        stands_for[target] = identity
    standing = {disk_id: target for target, disk_id in stands_for.items()}
    replace: dict[tuple[str, str], od.Entry] = {}
    remove: list[tuple[str, str]] = []
    add: list[od.Entry] = []
    rows: list[dict[str, Any]] = []
    divergences: list[dict[str, Any]] = []

    for identity in sorted(set(disk) | set(derived)):
        if identity in stands_for:
            continue  # stood for by the hand-kept entry under its bare name
        if identity in standing:
            version = derived[standing[identity]]
            written = disk[identity]
            divergences.append(
                {
                    "kind": identity[0],
                    "name": identity[1],
                    "line": written.line,
                    "reason": "edited" if reference.get(identity) else "added",
                    "derived": version.row(),
                    "stands_for": version.name,
                }
            )
            rows.append(_row(version, derivation, "hand_edit_stands"))
            continue
        entry = derived.get(identity)
        written = disk.get(identity)
        mine = reference.get(identity)
        rendered = "\n".join(entry.lines()) if entry is not None else None
        if written is not None:
            text = _normalized(written.text)
            if rendered is not None and text == rendered:
                rows.append(_row(entry, derivation, "unchanged"))  # type: ignore[arg-type]
            elif mine is not None and text == mine:
                if entry is None:
                    remove.append(identity)
                else:
                    replace[identity] = entry
                    rows.append(_row(entry, derivation, "changed"))
            else:
                reason = "edited" if mine is not None else "added"
                if entry is None:
                    reason = "not_derived" if mine is None else "edited"
                divergences.append(
                    {
                        "kind": identity[0],
                        "name": identity[1],
                        "line": written.line,
                        "reason": reason,
                        "derived": entry.row() if entry is not None else None,
                    }
                )
                if entry is not None:
                    rows.append(_row(entry, derivation, "hand_edit_stands"))
        elif entry is not None:
            if record and mine is not None:
                divergences.append(
                    {
                        "kind": identity[0],
                        "name": identity[1],
                        "line": None,
                        "reason": "removed",
                        "derived": entry.row(),
                    }
                )
                rows.append(_row(entry, derivation, "hand_removal_stands"))
            else:
                add.append(entry)
                rows.append(_row(entry, derivation, "added"))

    if not (replace or remove or add):
        return content, rows, divergences, None

    root = yaml.compose(content, Loader=yaml.SafeLoader)
    entries_node = None
    entries_key = None
    for key_node, value in getattr(root, "value", []) or []:
        if getattr(key_node, "value", None) == "entries":
            entries_key, entries_node = key_node, value
    if (
        isinstance(entries_node, yaml.SequenceNode)
        and entries_node.flow_style
        and (entries_node.value)
    ):
        return (
            content,
            rows,
            divergences,
            (
                "its entries are written as one flow sequence, which a derivation "
                "cannot splice into"
            ),
        )
    for identity in [*replace, *remove]:
        if disk[identity].text.lstrip().startswith("{"):
            return (
                content,
                rows,
                divergences,
                (
                    f"the entry for {identity[0]} {identity[1]} is a flow mapping, "
                    "which a derivation cannot splice into"
                ),
            )

    # (first line index, line count, replacement lines), applied bottom up.
    operations: list[tuple[int, int, list[str]]] = []
    for identity in [*replace, *remove]:
        written = disk[identity]
        first = written.line - 1
        count = _content_lines(written.text)
        indent = len(lines[first]) - len(lines[first].lstrip())
        new = (
            [" " * indent + line for line in replace[identity].lines()]
            if identity in replace
            else []
        )
        operations.append((first, count, new))
    if add:
        if on_disk.entries:
            last = max(on_disk.entries, key=lambda e: e.line)
            at = last.line - 1 + _content_lines(last.text)
            indent = len(lines[last.line - 1]) - len(lines[last.line - 1].lstrip())
            new = [" " * indent + line for e in add for line in e.lines()]
            operations.append((at, 0, new))
        else:
            operations.append(
                _splice_empty_entries(content, lines, entries_key, entries_node, add)
            )
    for first, count, new in sorted(operations, key=lambda op: op[0], reverse=True):
        lines[first : first + count] = new
    return "\n".join(lines), rows, divergences, None


def _trailing_comment(trailing: str) -> str:
    if not trailing.strip():
        return ""
    return trailing if trailing[0].isspace() else f" {trailing}"


def _entries_value_marks(
    content: str,
    entries_key: yaml.Node,
    entries_node: yaml.Node,
) -> tuple[int, int, int]:
    """Return ``(start_line, end_line, end_column)`` for ``entries``'s written
    value node, using ``yaml.parse`` when ``entries`` is an alias so the
    referenced anchor definition is left untouched."""

    if entries_node.start_mark.line >= entries_key.start_mark.line:
        return (
            entries_node.start_mark.line,
            entries_node.end_mark.line,
            entries_node.end_mark.column,
        )
    depth = 0
    expect_root_value = False
    for event in yaml.parse(content, Loader=yaml.SafeLoader):
        if isinstance(event, yaml.ScalarEvent) and depth == 1 and not expect_root_value:
            expect_root_value = (
                event.start_mark.line == entries_key.start_mark.line
                and event.start_mark.column == entries_key.start_mark.column
            )
        elif expect_root_value and depth == 1:
            return (
                event.start_mark.line,
                event.end_mark.line,
                event.end_mark.column,
            )
        elif isinstance(event, (yaml.MappingStartEvent, yaml.SequenceStartEvent)):
            depth += 1
        elif isinstance(event, (yaml.MappingEndEvent, yaml.SequenceEndEvent)):
            depth -= 1
    return (
        entries_node.start_mark.line,
        entries_node.end_mark.line,
        entries_node.end_mark.column,
    )


def _splice_empty_entries(
    content: str,
    lines: list[str],
    entries_key: yaml.Node | None,
    entries_node: yaml.Node | None,
    add: list[od.Entry],
) -> tuple[int, int, list[str]]:
    """Splice newly derived entries into an empty (or missing) ``entries`` key,
    replacing the full YAML value span while keeping any trailing comment."""

    if entries_key is None:
        new = ["  " + line for e in add for line in e.lines()]
        at = len(lines) - 1 if lines and lines[-1] == "" else len(lines)
        return (at, 0, ["entries:", *new])
    key_line = entries_key.start_mark.line
    bom_offset = 1 if lines and lines[0].startswith("\ufeff") else 0
    key_col = entries_key.start_mark.column + (bom_offset if key_line == 0 else 0)
    prefix = lines[key_line][:key_col]
    indent = " " * entries_key.start_mark.column
    new = [f"{indent}  {line}" for e in add for line in e.lines()]
    if entries_node is None:
        return (key_line, 1, [f"{prefix}entries:", *new])
    val_start, val_end, val_end_col = _entries_value_marks(
        content, entries_key, entries_node
    )
    end_col = val_end_col + (bom_offset if val_end == 0 else 0)
    raw_end_line = lines[val_end]
    eol = "\r" if raw_end_line.endswith("\r") else ""
    trailing = raw_end_line.removesuffix("\r")[end_col:]
    comment = _trailing_comment(trailing)
    if val_start == key_line:
        return (
            key_line,
            val_end - key_line + 1,
            [f"{prefix}entries:{comment}{eol}", *new],
        )
    replacement = [f"{indent}  {comment.lstrip()}{eol}", *new] if comment else new
    return (val_start, val_end - val_start + 1, replacement)


def _content_lines(text: str) -> int:
    """How many lines of an entry's text are the entry's own: its trailing
    blank and comment lines belong to what follows."""

    lines = text.replace("\r\n", "\n").split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    while lines and (not lines[-1].strip() or lines[-1].lstrip().startswith("#")):
        lines.pop()
    return max(len(lines), 1)


def rewrite_entry(
    content: str, on_disk: Any, entry: od.Entry
) -> tuple[str, str | None]:
    """``content`` with ``entry`` in place of the entry of the same identity, or
    added after the last one where the file has none, every other byte kept,
    and why it could not be written (or ``None``). The text comes back as it
    was where the entry already reads so.

    How ``maintain diagnose`` writes the one entry a schedule repair changes
    (#1735), through the splice a derivation writes with.
    """

    written = {(e.kind, e.name): e for e in on_disk.entries}.get(entry.identity)
    reference = {entry.identity: _normalized(written.text)} if written else {}
    text, _rows, _divergences, why = _splice(
        content, on_disk, reference, od.Derivation(entries=[entry]), record=False
    )
    return text, why


# --- the schedule against its derivation, for maintain (#1736) --------------------


def entry_hash(text: str) -> str:
    """An entry's fingerprint: the sha256 of its text as compared."""

    import hashlib

    return hashlib.sha256(_normalized(text).encode("utf-8")).hexdigest()


def _recorded(derivation: od.Derivation, carried: Mapping[tuple[str, str], str]) -> str:
    """The derivation as a plan records it, for the next plan's reference.

    A declaration the derivation refuses gives no entry, yet the entry Dex
    last wrote for it is still Dex's: ``carried`` (each refused identity's
    text as the reference held it) is recorded beside the derivation, so once
    the declaration reads valid again its entry is told stale or hand-edited
    as before, never read as added by hand or restored after a hand removal.
    """

    text = derivation.text()
    if not carried:
        return text
    lines = text.rstrip("\n").split("\n")
    if lines[-1] == "entries: []":
        lines[-1] = "entries:"
    for identity in sorted(carried):
        lines.extend(f"  {line}" for line in carried[identity].split("\n"))
    return "\n".join(lines) + "\n"


@dataclass(frozen=True)
class ScheduleComparison:
    """``dex_schedule.yml`` held to what the declarations and the catalog give
    now.

    ``stale`` are the entries Dex wrote (they match the reference) that the
    derivation would now write differently, or would add or drop; each names
    the ``fields`` that differ. ``hand_edited`` are the entries that differ from
    the reference, which a person owns. ``text`` is the file with the stale
    entries re-derived and every hand edit kept, ``None`` where nothing is
    stale or the file cannot be spliced (``unwritten`` says why), and
    ``derived`` the whole derivation, recorded on a plan that writes ``text``.
    ``refused`` says, for each entry on disk whose declaration the derivation
    now refuses, that it was kept as written rather than read as dropped.
    ``sha256`` is the file's hash as it was compared (``None`` with no file):
    a plan writing ``text`` is pinned to it, so a file edited since conflicts.
    """

    path: str
    reference: str
    stale: list[dict[str, Any]]
    hand_edited: list[dict[str, Any]]
    text: str | None
    derived: str
    unwritten: str | None = None
    warnings: list[str] = field(default_factory=list)
    refused: list[str] = field(default_factory=list)
    sha256: str | None = None


def _fields(value: Any, prefix: str = "") -> dict[str, Any]:
    if isinstance(value, Mapping):
        found: dict[str, Any] = {}
        for key, item in value.items():
            found.update(_fields(item, f"{prefix}{key}."))
        return found
    return {prefix.rstrip("."): value}


def _entry_fields(text: str) -> dict[str, Any]:
    loaded: Any = None
    with contextlib.suppress(yaml.YAMLError):
        loaded = yaml.safe_load(_normalized(text))
    if isinstance(loaded, list) and len(loaded) == 1:
        loaded = loaded[0]
    return _fields(loaded) if isinstance(loaded, Mapping) else {}


def _differing(written: str, derived: str) -> list[str]:
    """The keys, dotted, whose values differ between two entries."""

    before, after = _entry_fields(written), _entry_fields(derived)
    return sorted(k for k in set(before) | set(after) if before.get(k) != after.get(k))


def compare_schedule(
    engine: Any,
    view: Any,
    *,
    fallback: Mapping[tuple[str, str], str] | None = None,
    catalog: Callable[[od.SourceNode], od.PartitionReading] | None = None,
) -> ScheduleComparison | None:
    """The schedule file on disk against the derivation of the project as it
    stands, or ``None`` where orchestration is off.

    The reference, what Dex last wrote, is the derivation the newest applied
    plan recorded (as ``transform plan`` reads it), else ``fallback``: each
    entry's :func:`entry_hash` as ``maintain snapshot`` pinned it. With neither,
    no entry can be told stale from hand-edited, and ``reference`` is ``none``.
    Raises :class:`ScheduleFileError` where the file does not load.
    """

    from .orchestration_edits import SCHEDULE_FILE, orchestration_surface

    surface = orchestration_surface(engine.config, engine.require_repo_root("reading"))
    if surface is None:
        return None
    path = f"{surface.path}/{SCHEDULE_FILE}"
    settings = _settings(engine)
    if catalog is None:
        catalog = _catalog(engine, view)
    derivation = od.derive(_graph(view, []).graph, settings, catalog)
    derived = {e.identity: e for e in derivation.entries}

    from . import orchestration_jobs_plan as jobs_plan

    job = jobs_plan.derived_job(engine)
    found = surface.read(path)
    on_disk = load_schedule(found.content) if found is not None else None
    disk = {(e.kind, e.name): e for e in on_disk.entries} if on_disk else {}

    kind, reference_texts, _plan = _reference(engine, path)
    hashes: dict[tuple[str, str], str] = {}
    if reference_texts is not None:
        hashes = {k: entry_hash(v) for k, v in reference_texts.items()}
    elif fallback is not None:
        kind, hashes = "snapshot", dict(fallback)
    else:
        kind = "none"

    stale: list[dict[str, Any]] = []
    hand: list[dict[str, Any]] = []
    kept_refused: list[str] = []
    # A declaration the derivation refuses gives no entry: the entry on disk is
    # kept and the refusal said, never read as an entry the declarations drop.
    refused = {("model", name): message for name, message in derivation.refused.items()}
    for identity, message in sorted(refused.items()):
        if identity in disk:
            kept_refused.append(
                f"{path}: the declarations give {identity[0]} {identity[1]} an "
                f"entry Dagster refuses, so its entry is kept as written: {message}"
            )
    # What Dex last wrote for each refused declaration, carried into the
    # recorded derivation: the reference's text, else the entry on disk where
    # it matches the snapshot's hash.
    carried: dict[tuple[str, str], str] = {}
    for identity in refused:
        if reference_texts is not None and reference_texts.get(identity):
            carried[identity] = reference_texts[identity]
        elif identity in disk and hashes.get(identity) == entry_hash(
            disk[identity].text
        ):
            carried[identity] = _normalized(disk[identity].text)
    for identity in sorted(set(disk) | set(derived)):
        if identity in refused:
            continue
        entry = derived.get(identity)
        written = disk.get(identity)
        rendered = "\n".join(entry.lines()) if entry is not None else None
        extra = derivation.rows.get(identity, {})
        base = {"kind": identity[0], "name": identity[1]}
        if written is not None:
            text = _normalized(written.text)
            if rendered is not None and text == rendered:
                continue
            base["line"] = written.line
            if kind == "none":
                continue
            if hashes.get(identity) == entry_hash(written.text):
                if entry is None:
                    stale.append({**base, "reason": "not_derived", "fields": []})
                else:
                    row = {
                        **base,
                        "reason": "changed",
                        "fields": _differing(written.text, rendered or ""),
                    }
                    if any(f.startswith("probe") for f in row["fields"]):
                        row["rung"] = dict(entry.probe or ()).get("rung")
                        if extra.get("probe_reason"):
                            row["probe_reason"] = extra["probe_reason"]
                    stale.append(row)
            else:
                hand.append(
                    {
                        **base,
                        "reason": "edited" if identity in hashes else "added",
                        "fields": (
                            _differing(written.text, rendered)
                            if rendered is not None
                            else []
                        ),
                    }
                )
        elif entry is not None:
            if identity in hashes:
                hand.append({**base, "line": None, "reason": "removed", "fields": []})
            elif kind == "none" and found is not None:
                # No reference says what Dex wrote: an entry the file lacks
                # may have been removed by hand, so it is not Dex's to add.
                # With no file at all, the whole derivation is written.
                continue
            else:
                stale.append(
                    {**base, "line": None, "reason": "not_written", "fields": []}
                )

    text: str | None = None
    unwritten: str | None = None
    if stale:
        if on_disk is None or found is None:
            # No file: every entry the reference holds was removed by hand and
            # stays removed.
            text = od.render_file(
                e for e in derivation.entries if e.identity not in hashes
            ) + jobs_plan.jobs_block(job)
        else:
            # The splice replaces what matches its reference: the entries the
            # comparison found Dex's own, by text, so a snapshot's hashes reach
            # it too.
            mine = {
                identity: _normalized(written.text)
                for identity, written in disk.items()
                if hashes.get(identity) == entry_hash(written.text)
                and identity not in refused
            }
            # An entry the reference holds and the file does not was removed
            # by hand: present in ``mine`` so the splice keeps it removed.
            mine.update({identity: "" for identity in hashes if identity not in disk})
            spliced, _rows, _div, unwritten = _splice(
                found.content, on_disk, mine, derivation, record=True
            )
            text = None if unwritten is not None else spliced
    # Dex's job, recorded beside the entries as a plan records it (#1725), so
    # the next plan still reads the job it wrote as Dex's.
    left = text if text is not None else (found.content if found is not None else None)
    recorded = _recorded(derivation, carried) + jobs_plan.recorded_block(
        left, job, jobs_plan.reference_jobs(engine, path)
    )
    return ScheduleComparison(
        path=path,
        reference=kind,
        stale=stale,
        hand_edited=hand,
        text=text,
        derived=recorded,
        unwritten=unwritten,
        warnings=list(derivation.warnings),
        refused=kept_refused,
        sha256=found.sha256 if found is not None else None,
    )
