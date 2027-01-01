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

if TYPE_CHECKING:
    from ..engine import DexEngine
    from ..project_definitions import ProjectDefinitions


def object_schedules(
    engine: DexEngine, defs: ProjectDefinitions, identifiers: Iterable[str]
) -> tuple[dict[str, dict[str, Any]], list[str], list[str]]:
    """The schedule of each of ``identifiers`` that has one, keyed by the lowered
    identifier, and the warnings and notes reading the file earned.

    Empty, and free, where no project was read or the config has no
    ``orchestration`` block. The block is enough without its ``vendor``, which
    decides whether a plan derives the file, not whether there is one: the demo
    ships a schedule and leaves the vendor out. A file that cannot be read costs
    its schedules and nothing else of the map.
    """

    if not defs.present or engine.repo_root is None:
        return {}, [], []
    if "orchestration" not in engine.config.model_fields_set:
        return {}, [], []
    from ..transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(
        repo_root=Path(engine.repo_root), path=engine.config.orchestration.path
    )
    path = f"{str(surface.path).rstrip('/')}/{SCHEDULE_FILE}"
    try:
        found = surface.read(path)
        entries = load_schedule(found.content).entries if found is not None else ()
    except (DexError, OSError) as error:
        warning = f"{path} could not be read, so no object carries schedule: {error}"
        return {}, [warning], []

    if entries and not defs.manifest_loaded:
        # A name alone says neither the schema nor whether a source and a model
        # of one name are the same table, so nothing is matched by it.
        warning = (
            f"{path} was read, but no object carries schedule: which relation each "
            "model builds comes from the project's compiled manifest, and there is "
            "none (run `dbt parse`)"
        )
        return {}, [warning], []

    placed, unclear = _place(entries, defs, identifiers)
    schedules: dict[str, dict[str, Any]] = {}
    warnings = [
        f"{path}: {identifier} could be {' or '.join(relations)}, so it carries "
        "no schedule"
        for identifier, relations in unclear.items()
    ]
    for key, same in placed.items():
        if len(same) == 1:
            schedules[key] = _block(same[0])
            continue
        # A versioned model's bare name beside the label of the version it means.
        named = " and ".join(entry.label for entry in same)
        warnings.append(
            f"{path}: {named} are the same relation, so it carries no schedule"
        )
    notes = []
    if entries and not placed and not unclear:
        # Without it, a project compiled for a dev schema and a map of production
        # read as "nothing is scheduled".
        notes.append(
            f"{path} has entries, but none matches an object in this map, so no "
            "object carries schedule: the project may be compiled for another "
            "database or schema"
        )
    return schedules, warnings, notes


def _place(
    entries: Iterable[ScheduleEntry],
    defs: ProjectDefinitions,
    identifiers: Iterable[str],
) -> tuple[dict[str, list[ScheduleEntry]], dict[str, list[str]]]:
    """The entries of each object by its lowered identifier, and the objects an
    entry could be about that could as well be another relation, with those
    relations.

    By full name first. A manifest's database routinely differs from the
    adapter's, so an object whose full name no model or source has is matched by
    schema and table. One that has an owner never is: two databases may hold the
    same schema and table, and the other one's schedule is not this object's.
    """

    def short(name: str) -> tuple[str, ...]:
        return tuple(name.split(".")[-2:])

    known = {identifier.lower(): identifier for identifier in identifiers}
    relations = {
        relation.lower(): relation
        for relation in (
            *defs.model_relations.values(),
            *defs.source_relations.values(),
        )
    }
    # What is left for the shorter match, on both sides.
    objects: dict[tuple[str, ...], list[str]] = {}
    for key in known.keys() - relations.keys():
        objects.setdefault(short(key), []).append(key)
    elsewhere: dict[tuple[str, ...], list[str]] = {}
    for key in sorted(relations.keys() - known.keys()):
        elsewhere.setdefault(short(key), []).append(relations[key])

    placed: dict[str, list[ScheduleEntry]] = {}
    unclear: dict[str, list[str]] = {}
    # Models first: a source declared over a model's own table is not what builds it.
    for entry in sorted(entries, key=lambda e: e.kind != "model"):
        key = (_relation(entry, defs) or "").lower()
        if key not in known:
            name = short(key)
            matches = objects.get(name, []) if len(name) == 2 else []
            if len(matches) != 1:
                continue
            key = matches[0]
            if len(elsewhere[name]) > 1:
                unclear[known[key]] = elsewhere[name]
                continue
        same = placed.setdefault(key, [])
        if not same or same[0].kind == entry.kind:
            same.append(entry)
    return placed, unclear


def _relation(entry: ScheduleEntry, defs: ProjectDefinitions) -> str | None:
    """The relation ``entry`` is about, or None where the project names none.

    A versioned model's bare name is the version an unversioned ``ref()`` reads,
    as it is where the schedule is applied.
    """

    if entry.kind == "source":
        return defs.source_relations.get(entry.name)
    label = defs.version_defaults.get(entry.name, entry.name)
    if label in defs.relation_aliases:
        return None
    return defs.model_relations.get(label)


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
