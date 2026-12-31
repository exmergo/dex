"""Which models read the path a shape finding is about (#2129).

A path that vanished breaks something only where something reads it. The models and
columns that do are in the SQL dbt compiled into the manifest, and
:func:`~..explore.lineage_columns.json_reads` finds them, so this asks nothing of the
warehouse.

There are three answers, never two. ``read`` names the readers. ``not_read`` is said
only where every model below the column could be followed. Anything else is
``not_determined`` with why, and a finding keeps the rating it had: a host that acts on
findings unattended would act on a false "nothing reads it".
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

from ..errors import PrerequisiteError
from .drift_codes import DriftCode

if TYPE_CHECKING:
    from pathlib import Path

    from ..engine import DexEngine
    from .drift import DriftFinding
    from .shape_drift import Watched

READ = "read"
NOT_READ = "not_read"
NOT_DETERMINED = "not_determined"

NO_MANIFEST = "no_manifest"
MANIFEST_STALE = "manifest_stale"
NOT_IN_PROJECT = "relation_not_in_project"
LINEAGE_UNAVAILABLE = "lineage_unavailable"

#: Readers a finding lists before counting the rest.
READERS_LISTED = 20

_WHY = {
    NO_MANIFEST: "no dbt manifest could be read; `dbt compile` writes one",
    MANIFEST_STALE: "project files changed after the dbt manifest was written; "
    "`dbt compile` writes it again",
    NOT_IN_PROJECT: "no source or model of the dbt manifest is this relation",
    LINEAGE_UNAVAILABLE: "the dbt manifest could not be read for lineage",
    "not_compiled": "a model has no compiled SQL in the dbt manifest; `dbt compile` "
    "writes it",
}


def annotate(
    engine: DexEngine, findings: list[DriftFinding], columns: Iterable[Watched]
) -> None:
    """Add ``data.readers`` to each finding, and rate a path nothing reads ``low``."""

    if not findings:
        return
    watched = {column.key: column for column in columns}
    readers = _open(engine)
    for finding in findings:
        column = watched.get((finding.identifier or "", finding.column or ""))
        if isinstance(readers, str) or column is None:
            code = readers if isinstance(readers, str) else NOT_IN_PROJECT
            found = _record([], [code])
        else:
            found = readers.of(column, finding.data["path"])
        finding.data["readers"] = found
        if found["status"] == NOT_READ:
            finding.severity = "low"
        finding.detail += _said(finding, found)


def _open(engine: DexEngine) -> _Readers | str:
    """The project's lineage, or the reason code where there is none to read."""

    from ..explore import lineage
    from ..guards.dialect import ensure_available

    try:
        ensure_available()
        manifest, path, project = lineage._manifest(engine)
        return _Readers(engine, manifest, path, project)
    except PrerequisiteError:
        return NO_MANIFEST
    except Exception:  # a manifest can be malformed in any way, and fails no check
        return LINEAGE_UNAVAILABLE


class _Readers:
    """The project's lineage, and what reads each watched column, each read once."""

    def __init__(
        self, engine: DexEngine, manifest: dict[str, Any], path: Path, project: Path
    ) -> None:
        from ..explore import lineage

        self.manifest = manifest
        self.cache = lineage._readable_cache(engine, [])
        self.seeds = lineage._seed_headers(manifest, project)
        self.stale = bool(lineage._newer_files(project, path))
        self.graph = lineage.read_graph(manifest)
        self._known: dict[tuple[str, str], Any] = {}

    def of(self, column: Watched, path: str) -> dict[str, Any]:
        from ..explore.json_shape import parse_path

        if column.key not in self._known:
            self._known[column.key] = self._read(column)
        held = self._known[column.key]
        if isinstance(held, str):
            return _record([], [held])
        readers: list[dict[str, Any]] = []
        codes: set[str] = {MANIFEST_STALE} if self.stale else set()
        passed: list[dict[str, Any]] = []
        tracer, found = held
        for reads in found:
            mine, unknown = reads.of(parse_path(path))
            readers += [self._reader(tracer, reader) for reader in mine]
            codes |= {entry.reason_code for entry in unknown}
            passed += [
                {"model": self.graph.nodes[n].label, "column": tracer.spelled(n, c)}
                for n, c in sorted(reads.passed_on)
            ]
        return _record(readers, sorted(codes), passed)

    def _reader(self, tracer: Any, reader: Any) -> dict[str, Any]:
        from ..explore.json_paths import PRESENCE
        from ..explore.json_shape import render_path

        named = reader.column is not None
        return {
            "model": self.graph.nodes[reader.node].label,
            "column": tracer.spelled(reader.node, reader.column) if named else None,
            "path": render_path(reader.path),
            "reads": reader.reads,
            "presence_only": reader.state == PRESENCE,
        }

    def _read(self, column: Watched) -> Any:
        """The lineage of one watched column, or the reason there is none."""

        from ..explore import lineage
        from ..explore.column_lineage import Read, Tracer
        from ..explore.lineage_columns import json_reads

        nodes = self._nodes(column)
        if not nodes:
            return NOT_IN_PROJECT
        profiles = lineage._profile_columns(self.graph, self.cache)
        if column.columns:
            # The catalog was just read, so a star over the relation is no unknown.
            profiles |= {uid: list(column.columns) for uid in nodes}
        try:
            tracer = Tracer(
                self.graph.nodes,
                self.graph.parents,
                adapter=lineage._adapter(self.manifest),
                seeds=self.seeds,
                profiles=profiles,
            )
            found = []
            for uid in nodes:
                tracer.read([uid])
                key = tracer.name_key(column.column, quoted=True)
                found.append(json_reads(tracer, self.graph, Read(uid, key)))
        except Exception:  # lineage never takes a drift report down with it
            return LINEAGE_UNAVAILABLE
        return tracer, found

    def _nodes(self, column: Watched) -> list[str]:
        """The manifest's nodes for the relation: a table can be declared as a source
        twice, and what reads either reads it."""

        from ..cache import match_identifier
        from ..explore.lineage import strip_relation_quoting

        declared = column.declared
        found = []
        for uid, node in self.graph.nodes.items():
            if node.kind in ("semantic_model", "metric"):
                continue
            relation = node.raw.get("relation_name")
            same = (
                isinstance(relation, str)
                and column.relation is not None
                and bool(
                    match_identifier(
                        strip_relation_quoting(relation), [column.relation]
                    )
                )
            )
            if same or (
                node.label == declared.declared_on
                and (node.kind == "source") == (declared.kind == "source")
            ):
                found.append(uid)
        return sorted(found)


def _record(
    readers: list[dict[str, Any]],
    codes: list[str],
    passed_on: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    # A relation declared as a source twice is followed from each.
    readers = [r for at, r in enumerate(readers) if r not in readers[:at]]
    passed = passed_on or []
    passed = [p for at, p in enumerate(passed) if p not in passed[:at]]
    status = READ if readers else (NOT_DETERMINED if codes else NOT_READ)
    return {
        "status": status,
        "complete": not codes,
        "reason_codes": codes,
        "count": len(readers),
        "model_count": len({reader["model"] for reader in readers}),
        "items": readers[:READERS_LISTED],
        "passed_on": passed[:READERS_LISTED],
    }


def _said(finding: DriftFinding, found: dict[str, Any]) -> str:
    """The answer in words, for a person reading the finding."""

    if found["status"] == NOT_READ:
        return ". No model of the project reads it"
    if found["status"] == NOT_DETERMINED:
        code = found["reason_codes"][0]
        why = _WHY.get(code, f"lineage could not follow a model below it ({code})")
        return f". What reads it is not determined: {why}"
    models = list(dict.fromkeys(item["model"] for item in found["items"]))
    more = f" and {left} more" if (left := found["model_count"] - 3) > 0 else ""
    return f". Read by {', '.join(models[:3])}{more}"


def advice(finding: DriftFinding) -> str | None:
    """What ``reconcile`` says of the readers, or ``None`` where they are not known."""

    found = finding.data.get("readers")
    if not isinstance(found, dict):
        return None
    if found.get("status") == NOT_READ:
        return "no model of the project reads this path, so nothing has to change"
    if found.get("status") != READ:
        return None
    names = [
        f"{i['model']}.{i['column']}" if i.get("column") else str(i["model"])
        for i in found.get("items", [])
    ]
    named = list(dict.fromkeys(names))
    # Counted off the total, since the items are capped.
    left = found.get("count", 0) - sum(name in named[:5] for name in names)
    more = f" and {left} more" if left > 0 else ""
    also = "" if found.get("complete") else ", and others may: lineage is incomplete"
    said = f"{', '.join(named[:5])}{more} read(s) this path{also}"
    if finding.code == DriftCode.PAYLOAD_PATH_ADDED:
        return said
    return f"{said}. Decide what each returns now: a cast of it is NULL or fails"


__all__ = ["NOT_DETERMINED", "NOT_READ", "READ", "advice", "annotate"]
