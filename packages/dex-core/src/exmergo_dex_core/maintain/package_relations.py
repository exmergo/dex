"""The Elementary package's relations, left out of the warehouse drift axes (#1613).

On a project that runs Elementary, every run appends to the package's history
tables, leaves some of them empty and some columns NULL, and an upgrade adds a
column. Against a baseline that pinned them, ``maintain check`` read each of
those as drift (``row_count_changed``, ``no_rows``, ``fully_null_column``,
``key_lost_uniqueness``, ``column_added``), beside the project's own findings and
shaped like them, though none is the project's to act on (#1590).

So the schema, volume and grain axes leave them out by default, as ``explore``
leaves them out of ranking (#1311, #1494): they are recognised by the one shared
recogniser, :func:`..explore.elementary.package_relations`, over the warehouse's
identifiers and the baseline's (a temp table the package dropped since the
snapshot is the package's too), confirmed by the newest manifest on disk where
one is readable, which can only give a relation back to the project. They are
taken out of the inputs before any axis plans, so nothing is scanned, described
or priced on them, and every finding that still names one is dropped. What was
left out is ``data.excluded``, in the block ``explore`` returns, and a note says
so. ``--include-elementary`` checks them with the rest.

A relation the caller names in ``<objects>`` is checked whatever it is, as
``explore profile`` reads one named. The semantic axis reads the definitions a
project declares, never the package's tables, and is left as it is.

The package's health is ``maintain incidents``'s to read: its ``sources`` entry
says whether the package is uploading, and the coverage timeline shows a run
with its hooks off as an unobserved interval.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..explore import elementary as elementary_mod
from ..explore.summary import ExcludedObjects

if TYPE_CHECKING:
    from ..engine import DexEngine
    from .drift import DriftFinding
    from .snapshot import Snapshot


@dataclass(frozen=True)
class LeftOut:
    """The package's relations one drift command left out, and the filters
    that apply it."""

    tables: elementary_mod.ElementaryTables
    lowered: frozenset[str]

    def __bool__(self) -> bool:
        return bool(self.lowered)

    def keeps(self, identifier: str | None) -> bool:
        """Whether ``identifier`` is checked: anything but a left-out relation,
        a finding that names no relation included."""

        return identifier is None or identifier.lower() not in self.lowered

    def datasets(self, datasets: list[Any]) -> list[Any]:
        return [d for d in datasets if self.keeps(d.identifier)]

    def snapshot(self, snap: Snapshot) -> Snapshot:
        """``snap`` with the left-out relations, and every join onto one, taken
        out of its warehouse baseline; the project and semantic layers as
        they are."""

        if not self:
            return snap
        warehouse = snap.warehouse.model_copy(
            update={
                "datasets": self.datasets(snap.warehouse.datasets),
                "relationships": [
                    rel
                    for rel in snap.warehouse.relationships
                    if self.keeps(rel.from_dataset) and self.keeps(rel.to_dataset)
                ],
            }
        )
        return snap.model_copy(update={"warehouse": warehouse})

    def findings(self, findings: Iterable[DriftFinding]) -> list[DriftFinding]:
        """``findings`` less any on a left-out relation: its own identifier, or
        either end of the join it reports (``from_dataset``, ``to_dataset``),
        the rule :meth:`snapshot` applies to the baseline's joins. An end that
        matched several relations is recorded as its candidates
        (``from_candidates``, ``to_candidates``), and any of them left out
        drops the finding, as the planner skips such a join."""

        def kept(finding: DriftFinding) -> bool:
            data = finding.data or {}
            ends = [finding.identifier]
            for key in ("from_dataset", "to_dataset"):
                end = data.get(key)
                if isinstance(end, str):
                    ends.append(end)
            for key in ("from_candidates", "to_candidates"):
                candidates = data.get(key)
                if isinstance(candidates, list):
                    ends.extend(c for c in candidates if isinstance(c, str))
            return all(self.keeps(end) for end in ends)

        return [f for f in findings if kept(f)]

    def excluded(self) -> ExcludedObjects:
        return self.tables.excluded()

    def note(self, command: str) -> str:
        return elementary_mod.note(
            self.tables,
            command=command,
            left_out_of="the check",
            why=(
                "their row counts, empty tables and NULL columns are the package "
                "working, not the project's drift"
            ),
            way_back="check them with the rest",
            readable=(
                "They stay readable: name one in <objects> to check it, and "
                "`maintain incidents` reads whether the package is uploading"
            ),
        )


NOTHING = LeftOut(elementary_mod.ElementaryTables(), frozenset())


def _manifest(engine: DexEngine) -> dict[str, Any] | None:
    """The newest manifest on disk, or ``None`` where there is no project or
    none is readable: the recogniser then reads the signature alone."""

    from ..errors import DexError
    from ..transform.artifact_runtime import readable_artifact_dir

    try:
        project_dir = Path(engine.project_dir())
    except (DexError, ValueError, OSError):
        return None
    path = readable_artifact_dir(project_dir) / "manifest.json"
    loaded: Any = None
    if path.is_file():
        with contextlib.suppress(OSError, ValueError):
            loaded = json.loads(path.read_text(encoding="utf-8"))
    return loaded if isinstance(loaded, dict) else None


def leave_out(
    engine: DexEngine,
    current: Iterable[str],
    snap: Snapshot,
    *,
    scope: set[str] | None = None,
    include: bool = False,
) -> LeftOut:
    """The package's relations a drift command leaves out of ``current`` (the
    warehouse's identifiers) and the baseline.

    Nothing with ``include``, and nothing with a ``scope``: a scoped command
    checks only what its names resolve to, so a package relation outside them
    is not checked anyway and one inside them was asked for. The manifest is
    opened only where the signature recognised something for it to narrow.
    """

    if include or scope is not None:
        return NOTHING
    identifiers = sorted(set(current) | {d.identifier for d in snap.warehouse.datasets})
    found = elementary_mod.package_relations(identifiers)
    if found:
        found = elementary_mod.package_relations(
            found.identifiers, manifest=_manifest(engine)
        )
    if not found:
        return NOTHING
    return LeftOut(found, found.lowered)
