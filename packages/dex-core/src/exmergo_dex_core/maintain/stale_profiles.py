"""Cached profiles a snapshot would pin after the relation moved on (#1518).

`maintain snapshot` pins the exploration cache as the warehouse baseline, and the
cache keeps a profile until something profiles that relation again. A
`transform build` that adds a column to a model it rebuilt does not, so a
snapshot taken after it pinned the profile of the relation as it was before the
build, and the next `maintain check`, which reads the live columns, reported the
columns the plan shipped as `column_added`.

Three questions are asked of the cache being pinned, all free:

- **Is each cached relation still in the warehouse?** Answered by the same
  metadata-only ``list_objects`` `maintain check`'s schema axis reads, once for
  the scopes the cache covers. A cached relation the listing does not hold is
  left out of the baseline and named, rather than pinned and then reported
  ``table_dropped`` by a `maintain check` that never had it (#1661). A catalog
  that cannot be read at all (a locked file, an unreachable warehouse)
  settles nothing: every entry stays. So does an entry whose own namespace
  lies outside the connection's committed scope: the listing never looked
  for it (#984's rule), and absence of evidence is not a drop.
- **Does its column shape still match the warehouse?** The same cheap metadata
  call `maintain check`'s schema axis reads (names, types, nullability, row and
  byte counts; no scan). A profile whose shape moved is ``schema_changed``: it
  is pinned from the metadata instead, which is what the schema and volume axes
  will compare against, and its profile-derived signals (keys, grain, distinct
  counts) are left out, because they describe a relation that no longer exists.
  The grain and cardinality axes then have no baseline for it, and the warning
  says how to give them one.
- **Was the relation rebuilt after it was profiled?** Read from the dbt runs on
  disk and Dex's node record (:func:`~..transform.artifact_runtime.building_runs`)
  joined to the manifest's relation names. A profile older than the relation's
  last successful build, whose shape still matches, is ``rebuilt_after_profile``:
  it is pinned as it was, with the row and byte counts refreshed from the
  metadata, and reported, since its distinct counts and keys may describe the
  data before the build.

None of the questions can refuse a snapshot. A connection that cannot be
opened, or a project with no manifest, leaves that question ``unchecked`` with
a reason, so a snapshot that could not look is never read as one that looked
and found nothing.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ..cache import ColumnProfile, Dataset

logger = logging.getLogger(__name__)

#: How many stale profiles an envelope lists; the rest are counted.
STALE_LIST_CAP = 25

#: The resource types whose build replaces a relation a profile may describe.
_RELATION_TYPES = frozenset({"model", "seed", "snapshot"})


@dataclass
class StaleProfile:
    """One pinned profile that no longer describes its relation, or one whose
    relation is gone from the warehouse and is not pinned at all."""

    identifier: str
    # "schema_changed" | "rebuilt_after_profile" | "relation_gone"
    reason: str
    profiled_at: str | None
    rebuilt_at: str | None = None
    columns_added: list[str] = field(default_factory=list)
    columns_dropped: list[str] = field(default_factory=list)
    columns_changed: list[str] = field(default_factory=list)
    #: A rebuilt profile's row and byte counts were replaced with the metadata's.
    #: False where no metadata could be read (no connection, or that relation's
    #: call failed), so the counts are the profile's own.
    counts_refreshed: bool = False

    def data(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "identifier": self.identifier,
            "reason": self.reason,
            "profiled_at": self.profiled_at,
            "rebuilt_at": self.rebuilt_at,
            # What the baseline holds for it now, so a reader need not infer it
            # from the reason.
            "pinned": {
                "schema_changed": "metadata",
                "rebuilt_after_profile": "profile",
                "relation_gone": "dropped",
            }[self.reason],
        }
        if self.reason == "schema_changed":
            payload["columns_added"] = self.columns_added
            payload["columns_dropped"] = self.columns_dropped
            payload["columns_changed"] = self.columns_changed
        elif self.reason == "rebuilt_after_profile":
            payload["counts_refreshed"] = self.counts_refreshed
        return payload


@dataclass
class ProfileCheck:
    """What the snapshot checked about the profiles it pinned, and what it found.

    Each half is ``checked`` or ``unchecked`` with a ``reason`` code:
    ``schema`` (``connection_unavailable``, ``metadata_read_billed``),
    ``listing`` (``connection_unavailable``, ``metadata_read_billed``,
    ``catalog_unreadable``) and ``builds`` (``no_project``, ``not_dbt``,
    ``no_manifest``).
    """

    schema_status: str = "unchecked"
    schema_reason: str | None = None
    compared: int = 0
    unreadable: int = 0
    listing_status: str = "unchecked"
    listing_reason: str | None = None
    listed: int = 0
    dropped: int = 0
    builds_status: str = "unchecked"
    builds_reason: str | None = None
    built_relations: int = 0
    #: Successful builds whose run recorded no relation and whose invocation did
    #: not write the manifest read: left out rather than guessed at.
    unattributed_builds: int = 0
    stale: list[StaleProfile] = field(default_factory=list)

    def data(self) -> dict[str, Any]:
        schema: dict[str, Any] = {"status": self.schema_status}
        if self.schema_status == "checked":
            schema["compared"] = self.compared
            schema["unreadable"] = self.unreadable
        else:
            schema["reason"] = self.schema_reason
        listing: dict[str, Any] = {"status": self.listing_status}
        if self.listing_status == "checked":
            listing["listed"] = self.listed
            listing["dropped"] = self.dropped
        else:
            listing["reason"] = self.listing_reason
        builds: dict[str, Any] = {"status": self.builds_status}
        if self.builds_status == "checked":
            builds["built_relations"] = self.built_relations
            builds["unattributed"] = self.unattributed_builds
        else:
            builds["reason"] = self.builds_reason
        listed = self.stale[:STALE_LIST_CAP]
        return {
            "schema": schema,
            "listing": listing,
            "builds": builds,
            "stale_count": len(self.stale),
            "stale": [entry.data() for entry in listed],
            "elided": len(self.stale) - len(listed),
        }

    def warnings(self, advancing: bool = False) -> list[str]:
        """What the check found, in words. ``advancing`` where only named relations
        were pinned (#2049), so pinning again names them too."""

        def again(identifiers: list[str]) -> str:
            if not advancing:
                return "`maintain snapshot`"
            flags = " ".join(f"--relation {i}" for i in identifiers[:5])
            return f"`maintain snapshot {flags}`"

        out: list[str] = []
        changed = [s.identifier for s in self.stale if s.reason == "schema_changed"]
        rebuilt_entries = [s for s in self.stale if s.reason == "rebuilt_after_profile"]
        rebuilt = [s.identifier for s in rebuilt_entries]
        gone = [s.identifier for s in self.stale if s.reason == "relation_gone"]
        if gone:
            out.append(
                f"{len(gone)} cached relation(s) are not in the warehouse's "
                f"listing ({_names(gone)}): dropped from the baseline instead "
                "of pinned, so the next `maintain check` does not report a "
                "`table_dropped` for a relation that was already gone when "
                "this snapshot was taken"
            )
        if changed:
            out.append(
                f"{len(changed)} cached profile(s) no longer match the warehouse's "
                f"columns ({_names(changed)}): pinned from the warehouse's metadata "
                "instead, so the schema and volume axes compare against the "
                "relation as it is now, and "
                + (
                    "any keys and distinct counts are the earlier baseline's"
                    if advancing
                    else "the grain and cardinality axes have no baseline for them"
                )
                + "; run `explore profile "
                f"{' '.join(changed[:5])} --refresh` and {again(changed)} again "
                "to give them one"
            )
        if rebuilt:
            refreshed = sum(1 for s in rebuilt_entries if s.counts_refreshed)
            counts = (
                "pinned with row counts refreshed from the warehouse's metadata"
                if refreshed == len(rebuilt)
                else "pinned with the row counts they were profiled with"
                if refreshed == 0
                else "pinned, with row counts refreshed where the warehouse's "
                "metadata could be read"
            )
            out.append(
                f"{len(rebuilt)} cached profile(s) predate the relation's last "
                f"successful build ({_names(rebuilt)}): {counts}, but their keys and "
                "distinct counts may describe the data before that build; run "
                f"`explore profile {' '.join(rebuilt[:5])} --refresh` and "
                f"{again(rebuilt)} again to pin the data as it is now"
            )
        if self.schema_status != "checked":
            why = (
                "reading this connection's catalog can bill, and a snapshot does "
                "not spend unasked"
                if self.schema_reason == "metadata_read_billed"
                else "the connection could not be opened"
            )
            out.append(
                "the cached profiles were pinned without comparing their columns "
                f"with the warehouse's ({why}), so a "
                "profile taken before a build changed the relation may be pinned "
                "as it was"
            )
        if self.listing_status != "checked" and self.listing_reason is not None:
            why = (
                "reading this connection's catalog can bill, and a snapshot "
                "does not spend unasked"
                if self.listing_reason == "metadata_read_billed"
                else "the connection could not be opened"
                if self.listing_reason == "connection_unavailable"
                else "the catalog could not be read"
            )
            out.append(
                "the cached profiles were pinned without the listing that "
                "tells a relation already gone from one unreadable this time "
                f"({why}), so one already out of the warehouse stays in the "
                "baseline and the next `maintain check` may report it dropped"
            )
        return out


def metadata_read_billed(engine: Any, connector: str | None) -> bool:
    """Whether reading this connection's catalog can bill.

    A Redshift Serverless workgroup wakes for it, and a connection a host
    supplies may be one; the same test the generated tests' pricing applies
    before it reads a catalog.
    """

    if connector != "redshift":
        return False
    from ..transform.test_cost import _redshift_serverless

    target = getattr(engine.config, "redshift", None)
    return _redshift_serverless(engine, target)


def _names(identifiers: list[str]) -> str:
    shown = ", ".join(identifiers[:5])
    more = len(identifiers) - 5
    return shown + (f" and {more} more" if more > 0 else "")


def _signature(columns: Any) -> list[tuple[str, str, bool]]:
    """The same (name, type, nullable) shape explore's freshness gate compares."""

    return sorted((c.name, c.data_type, c.nullable) for c in columns)


def _parse_time(text: str | None) -> datetime | None:
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


#: Connectors whose relation names are case-sensitive: two names that differ
#: only by case are two relations there, so a key must keep the case. Everywhere
#: else one relation answers to every case (DuckDB matches case-insensitively,
#: the rest fold), so the key is lowered to match a manifest's `main.Orders` to a
#: cached `main.orders`.
_CASE_SENSITIVE = frozenset({"bigquery", "clickhouse"})


def _key(connector: str | None, identifier: str) -> str:
    from ..adapters import normalize_relation

    normalized: str | None = None
    if connector:
        try:
            normalized = normalize_relation(connector, identifier)
        except ValueError:
            normalized = None
    key = normalized if normalized is not None else identifier
    return key if connector in _CASE_SENSITIVE else key.lower()


def last_builds(
    project_dir: Path, connector: str | None
) -> tuple[dict[str, str] | None, str | None, int]:
    """Each built relation's last successful build time, or why none was read.

    Keys are relation identifiers folded as :func:`_key` folds them. A node is
    counted only where a building dbt run recorded ``success`` for it; a run
    that failed or skipped the node replaced nothing. The relation is the one
    that run recorded (``relation_name`` on its result row, kept in Dex's node
    record too), so a later ``dbt parse`` for another target cannot move an
    earlier build onto a relation it never wrote. The newest manifest names it
    only for a row of the invocation that wrote that manifest; any other row
    that recorded no relation (an older dbt, or a node record written before
    Dex kept the relation) is left out and counted, the third value returned,
    since today's manifest may name another target's relation.
    """

    from ..transform.artifact_runtime import building_runs
    from .verify import _manifest_document

    try:
        manifest = _manifest_document(project_dir)
    except (OSError, ValueError):
        manifest = None
    nodes = manifest.get("nodes", {}) if manifest is not None else None
    raw_meta = manifest.get("metadata") if manifest is not None else None
    manifest_invocation = (
        raw_meta.get("invocation_id") if isinstance(raw_meta, dict) else None
    )
    from ..dbt_project import strip_relation_quoting

    relations: dict[str, str] = {}
    for uid, node in (nodes or {}).items():
        if (
            isinstance(node, dict)
            and node.get("resource_type") in _RELATION_TYPES
            and isinstance(node.get("relation_name"), str)
            and node["relation_name"]
        ):
            relations[uid] = _key(
                connector, strip_relation_quoting(node["relation_name"])
            )
    built: dict[str, str] = {}
    try:
        runs = building_runs(project_dir, include_records=True)
    except OSError:
        runs = []
    from ..transform.node_record import recorded_successes

    # Each directory's record also keeps every node's latest success, which a
    # later failed attempt replaced in both the run results and the record's
    # latest-attempt entry.
    rows: list[tuple[str, str | None, dict]] = [
        (run.generated_at, run.invocation_id, row)
        for run in runs
        for row in run.document.get("results") or []
        if run.generated_at and isinstance(row, dict)
    ]
    for directory in dict.fromkeys(run.directory for run in runs):
        rows.extend(
            (
                success["generated_at"],
                success.get("invocation_id"),
                {**success, "status": "success"},
            )
            for success in recorded_successes(directory)
        )
    unattributed: set[tuple[str, str]] = set()
    for stamp, invocation, row in rows:
        uid = str(row.get("unique_id") or "")
        if uid.split(".", 1)[0] not in _RELATION_TYPES:
            continue
        if str(row.get("status") or "").lower() != "success":
            continue
        recorded = row.get("relation_name")
        if isinstance(recorded, str) and recorded:
            relation: str | None = _key(connector, strip_relation_quoting(recorded))
        elif invocation and invocation == manifest_invocation:
            relation = relations.get(uid)
        else:
            unattributed.add((uid, stamp))
            continue
        if relation is None:
            continue
        held = built.get(relation)
        if held is None or _later(stamp, held):
            built[relation] = stamp
    if nodes is None and not built:
        return None, "no_manifest", 0
    return built, None, len(unattributed)


def _later(left: str, right: str) -> bool:
    a, b = _parse_time(left), _parse_time(right)
    if a is None or b is None:
        return left > right
    return a > b


def scope_listing(adapter: Any) -> tuple[list[Any] | None, str | None]:
    """The relations this connection lists, or why none could be read.

    The same ``list_objects`` `maintain check`'s schema axis reads: one
    metadata round-trip, free on every connector. A catalog that will not read
    settles nothing, ``(None, "catalog_unreadable")``, and every cached entry
    stays: absence of evidence is never a drop.
    """

    try:
        return adapter.list_objects(), None
    except Exception:  # an unreadable catalog settles nothing
        logger.debug("relation listing unreadable", exc_info=True)
        return None, "catalog_unreadable"


def _held_forms(listing: list[Any], connector: str | None) -> set[str]:
    """Every spelling a listed relation answers to, raw and folded.

    Cached identifiers are fully qualified, but a cache written by an older dex
    may carry the ``schema.name`` suffix or a bare name. Keeping every form
    each listed object answers to (the same forms the adapter itself matches a
    queried identifier by) means "not in the listing" is only said of a
    relation the listing truly does not hold.
    """

    forms: set[str] = set()
    for obj in listing:
        spellings = {obj.identifier}
        schema = getattr(obj, "schema", None)
        name = getattr(obj, "name", None)
        if schema and name:
            spellings.add(f"{schema}.{name}")
        if name:
            spellings.add(name)
        for spelling in spellings:
            forms.add(spelling)
            forms.add(_key(connector, spelling))
    return forms


def _in_listing(forms: set[str], connector: str | None, identifier: str) -> bool:
    return identifier in forms or _key(connector, identifier) in forms


def _held_namespaces(listing: list[Any]) -> set[str]:
    """Every namespace the listing placed at least one object in.

    Spelled the way identifiers carry it (the dotted prefix), plus the bare
    ``schema`` form, so a cached ``schema.name`` entry checks against the same
    evidence. A namespace with objects listed is provably inside the read;
    an empty one leaves no trace here and only the adapter can answer for it.
    """

    out: set[str] = set()
    for obj in listing:
        if "." in obj.identifier:
            out.add(obj.identifier.rpartition(".")[0])
        schema = getattr(obj, "schema", None)
        if schema:
            out.add(schema)
    return out


def _listing_covered(
    adapter: Any, identifier: str, held_namespaces: set[str] | None
) -> bool:
    """Whether the listing's enumeration covered this relation's namespace.

    The drop verdict needs coverage evidence — that the read enumerated the
    namespace — not scope membership, which is #984's carry-forward question
    and is not the same thing. A dataset a BigQuery caller can no longer see
    is filtered out of ``list_datasets`` while an unscoped ``in_scope`` still
    answers for it, and a ClickHouse ``in_scope`` folds ``Sales`` into a
    committed ``sales`` the inventory's case-sensitive filter did not read:
    either way "not in the listing" was missing evidence, never a drop. The
    adapter's ``listing_covered`` answers in warehouse spellings; an adapter
    without it, or one whose read of the answer fails, leaves the listed
    objects as the only coverage evidence. Uncovered means keep: absence of
    evidence is never a drop.
    """

    if "." not in identifier:
        # A bare identifier carries no namespace, so nothing says where it may
        # live: a cache written by an older dex holds one for a relation this
        # listing's scope never read, and the spellings the listing holds
        # cannot place it. Without coverage evidence the entry stays (#1661):
        # absence of evidence is never a drop.
        return False
    namespace = identifier.rpartition(".")[0]
    covered = getattr(adapter, "listing_covered", None)
    if covered is not None:
        try:
            return bool(covered(namespace))
        except Exception:  # cannot say → listed objects are the only evidence
            logger.debug("listing coverage unreadable", exc_info=True)
    return namespace in (held_namespaces or ())


def check_pinned(
    datasets: list[Dataset],
    *,
    adapter: Any | None,
    listing: list[Any] | None = None,
    builds: dict[str, str] | None,
    connector: str | None,
    check: ProfileCheck,
) -> list[Dataset]:
    """The datasets to pin, each stale profile replaced or refreshed.

    ``adapter`` is None where no connection could be opened, ``listing`` None
    where the catalog could not be listed, ``builds`` None where no build
    record could be read; ``check`` already carries the reasons and receives
    what was found.

    A caller that has no listing at all leaves ``listing`` None, which is the
    same missing evidence as a catalog that could not be read: the listing is
    what tells a relation that is gone from one that cannot be read this time,
    so without it nothing is dropped (#1661).
    """

    held = None if listing is None else _held_forms(listing, connector)
    held_namespaces = None if listing is None else _held_namespaces(listing)
    pinned: list[Dataset] = []
    for dataset in datasets:
        if (
            held is not None
            and not _in_listing(held, connector, dataset.identifier)
            and _listing_covered(adapter, dataset.identifier, held_namespaces)
        ):
            # Its namespace was inside what the listing read, and the listing
            # does not hold it: the relation is gone, not unreadable. It is
            # left out of the baseline and named, so the next `maintain check`
            # does not report it dropped since the snapshot (#1661).
            check.dropped += 1
            check.stale.append(
                StaleProfile(
                    identifier=dataset.identifier,
                    reason="relation_gone",
                    profiled_at=dataset.profiled_at,
                )
            )
            continue
        if not dataset.columns:
            # No column detail: the schema axis already skips it, and there is no
            # profile to be stale.
            pinned.append(dataset)
            continue
        meta = columns = None
        if adapter is not None:
            try:
                meta, columns = adapter.table_metadata(dataset.identifier)
            except Exception:  # an unreadable relation settles nothing
                logger.debug(
                    "metadata unreadable for %s", dataset.identifier, exc_info=True
                )
                check.unreadable += 1
            else:
                check.compared += 1
        if columns is not None and _signature(columns) != _signature(dataset.columns):
            pinned.append(
                _from_metadata(dataset, meta, columns, check, builds, connector)
            )
            continue
        rebuilt_at = _rebuilt_after(dataset, builds, connector)
        if rebuilt_at is not None:
            refreshed = dataset.model_copy(deep=True)
            if meta is not None and meta.row_count is not None:
                refreshed.row_count = meta.row_count
            if meta is not None and meta.byte_size is not None:
                refreshed.byte_size = meta.byte_size
            check.stale.append(
                StaleProfile(
                    identifier=dataset.identifier,
                    reason="rebuilt_after_profile",
                    profiled_at=dataset.profiled_at,
                    rebuilt_at=rebuilt_at,
                    counts_refreshed=meta is not None and meta.row_count is not None,
                )
            )
            pinned.append(refreshed)
            continue
        pinned.append(dataset)
    return pinned


def _rebuilt_after(
    dataset: Dataset, builds: dict[str, str] | None, connector: str | None
) -> str | None:
    if not builds:
        return None
    stamp = builds.get(_key(connector, dataset.identifier))
    if stamp is None:
        return None
    profiled = _parse_time(dataset.profiled_at)
    built = _parse_time(stamp)
    if profiled is None or built is None or built <= profiled:
        return None
    return stamp


def _from_metadata(
    dataset: Dataset,
    meta: Any,
    columns: Any,
    check: ProfileCheck,
    builds: dict[str, str] | None,
    connector: str | None,
) -> Dataset:
    old = {c.name: c for c in dataset.columns}
    new = {c.name: c for c in columns}
    check.stale.append(
        StaleProfile(
            identifier=dataset.identifier,
            reason="schema_changed",
            profiled_at=dataset.profiled_at,
            rebuilt_at=(builds or {}).get(_key(connector, dataset.identifier)),
            columns_added=sorted(new.keys() - old.keys()),
            columns_dropped=sorted(old.keys() - new.keys()),
            columns_changed=sorted(
                name
                for name in old.keys() & new.keys()
                if (old[name].data_type, old[name].nullable)
                != (new[name].data_type, new[name].nullable)
            ),
        )
    )
    return Dataset(
        identifier=dataset.identifier,
        object_type=getattr(meta, "object_type", None) or dataset.object_type,
        row_count=getattr(meta, "row_count", None),
        byte_size=getattr(meta, "byte_size", None),
        columns=[
            ColumnProfile(name=c.name, data_type=c.data_type, nullable=c.nullable)
            for c in columns
        ],
    )


def prune_relationships(
    relationships: list[Any],
    datasets: list[Dataset],
    dropped: set[str] | None = None,
) -> list[Any]:
    """The pinned joins whose columns every pinned dataset still has.

    A join measured on a column a rebuilt relation no longer carries describes
    nothing in the baseline; one on a relation with no column detail is kept,
    since unknown columns are not missing ones. ``dropped`` names the
    identifiers this snapshot left out because the warehouse no longer holds
    them: a join on one leaves with it, while an endpoint the baseline does
    not carry for any other reason is kept, since absent is not gone.
    """

    dropped = set(dropped) if dropped else set()
    columns = {d.identifier: {c.name for c in d.columns} for d in datasets}

    def present(identifier: str, names: list[str]) -> bool:
        held = columns.get(identifier)
        if held is None:
            return identifier not in dropped
        return not held or all(name in held for name in names)

    return [
        rel
        for rel in relationships
        if present(rel.from_dataset, rel.from_columns)
        and present(rel.to_dataset, rel.to_columns)
    ]
