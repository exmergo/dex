"""When each mapped object runs: ``dex_schedule.yml`` on the map (#1750).

``explore map`` says what an object is; the schedule file an orchestration
project applies says when it runs. This joins the two under ``--use-project``,
from the repository alone: the file is read through its one reader
(:mod:`..orchestration_schedule`), which imports no Dagster and opens no
connection.

The schedule is attached to the payload and never to the cache, for the reason a
declaration is not: the file is edited in the repository at any moment, and an
entry baked into a cached profile would outlive its removal.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..errors import DexError
from ..orchestration_schedule import SCHEDULE_FILE, ScheduleEntry, load_schedule
from . import relationships as rel_mod

if TYPE_CHECKING:
    from ..engine import DexEngine
    from ..project_definitions import ProjectDefinitions


def object_schedules(
    engine: DexEngine, defs: ProjectDefinitions, identifiers: Iterable[str]
) -> tuple[dict[str, dict[str, Any]], list[str]]:
    """The schedule of each of ``identifiers`` that has one, keyed by the lowered
    identifier, and the warnings reading the file earned.

    Empty, and free, where no project was read or the config has no
    ``orchestration`` block. The block is enough without its ``vendor``, which
    decides whether a plan derives the file, not whether there is one: the demo
    ships a schedule and leaves the vendor out. A file that cannot be read costs
    its schedules and nothing else of the map.
    """

    if not defs.present or engine.repo_root is None:
        return {}, []
    if "orchestration" not in engine.config.model_fields_set:
        return {}, []
    from ..transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(
        repo_root=Path(engine.repo_root), path=engine.config.orchestration.path
    )
    path = f"{str(surface.path).rstrip('/')}/{SCHEDULE_FILE}"
    try:
        found = surface.read(path)
        entries = load_schedule(found.content).entries if found is not None else ()
    except (DexError, OSError) as error:
        return {}, [f"{path} could not be read, so no object carries schedule: {error}"]

    known = list(identifiers)
    schedules: dict[str, dict[str, Any]] = {}
    # Models first: a source declared over a model's own table is not what builds it.
    for entry in sorted(entries, key=lambda e: e.kind != "model"):
        relation = _relation(entry, defs)
        if relation is None:
            continue
        identifier, _ambiguous = rel_mod.resolve_declared(relation, entry.name, known)
        if identifier is not None:
            schedules.setdefault(identifier.lower(), _block(entry))
    return schedules, []


def _relation(entry: ScheduleEntry, defs: ProjectDefinitions) -> str | None:
    """The relation ``entry`` is about, or None where the project names none.

    A versioned model's bare name is the version an unversioned ``ref()`` reads,
    as it is where the schedule is applied. With no compiled manifest there are
    no relations, and a name the project's files build or read stands in.
    """

    if entry.kind == "source":
        relation = defs.source_relations.get(entry.name)
    else:
        label = defs.version_defaults.get(entry.name, entry.name)
        relation = defs.model_relations.get(label)
    if relation is None and not defs.manifest_loaded:
        table = entry.name.rpartition(".")[2] if entry.kind == "source" else entry.name
        return entry.name if table.lower() in defs.built_relation_names else None
    return relation


def _block(entry: ScheduleEntry) -> dict[str, Any]:
    """``entry`` as the map shows it, holding only what the entry states."""

    block: dict[str, Any] = {"trigger": entry.trigger}
    if entry.cron is not None:
        block["cron"] = entry.cron
    if entry.tz is not None:
        block["tz"] = entry.tz
    if entry.freshness is not None:
        block["freshness"] = entry.freshness.kind
    if entry.probe is not None:
        block["probe"] = entry.probe.rung
    if entry.evidence is not None:
        block["evidence"] = dict(entry.evidence)
    return block
