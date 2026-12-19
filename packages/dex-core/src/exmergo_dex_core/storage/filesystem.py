"""Plain files under `.dex/` in the user's repo: the CLI's backend.

Layout (all non-secret, committed to the user's repo):

    .dex/config.yml     non-secret config (see config.py; not a store document)
    .dex/cache.json     the current DexCache (exploration artifacts)
    .dex/snapshot.json  the maintain baseline (see maintain/snapshot.py)
    .dex/drift.json     the last drift-detection report (see maintain/drift.py)
    .dex/queries.jsonl  the append-only `explore query` decision ledger
    .dex/spend.jsonl    the append-only billed-command ledger
    .dex/spend.lock     an empty file; the spend-admission lock is held on it
    .dex/cache.lock     an empty file; a cache read-merge-write holds it
    .dex/plans/*.json   the stored transform plans
    .dex/mutations/*.json  the latest `transform test --mutate` record per model

State on disk is what lets the CLI subcommands stay stateless: the agent
orchestrates multi-step flows by re-reading the cache and the dbt project between
process invocations, and the session budget survives across commands because the
spend ledger does. Both properties are why this, not
:class:`~.memory.MemoryStore`, is the CLI default.

This module is the only place in the engine that knows these file names.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..cache import DexCache
from ..errors import ConfigurationError
from .base import Document, LockScope, StoreContext, mutation_record_key, spend_total

if TYPE_CHECKING:
    from ..maintain.drift import DriftReport
    from ..maintain.snapshot import Snapshot
    from ..transform.plans import EditKind, TransformPlan

DEX_DIR = ".dex"
CACHE_FILE = "cache.json"
SNAPSHOT_FILE = "snapshot.json"
DRIFT_FILE = "drift.json"
QUERIES_FILE = "queries.jsonl"
SPEND_FILE = "spend.jsonl"
SPEND_LOCK_FILE = "spend.lock"
CACHE_LOCK_FILE = "cache.lock"
PLANS_DIR = "plans"
MUTATIONS_DIR = "mutations"

# One re-entrant lock per resolved `.dex/` path, shared by every store instance
# addressing it. The OS lock below is what serializes separate processes; this is
# what serializes threads inside one, and it is not redundant with it: a POSIX
# `flock` is held by the open file description, so two threads opening the same
# lock file each get their own and neither waits for the other.
_PROCESS_LOCKS: dict[str, threading.RLock] = {}
_PROCESS_LOCKS_GUARD = threading.Lock()


def _process_lock(key: str) -> threading.RLock:
    with _PROCESS_LOCKS_GUARD:
        lock = _PROCESS_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _PROCESS_LOCKS[key] = lock
        return lock


# Re-entrancy is tracked per thread rather than left to the RLock, because the OS
# lock is not re-entrant the way the RLock is: a second `flock` from the same
# process on a second descriptor for the same file blocks forever. So a nested
# acquisition takes the fast path and touches no descriptor at all.
_HELD = threading.local()


def _held_depths() -> dict[str, int]:
    depths = getattr(_HELD, "depths", None)
    if depths is None:
        depths = {}
        _HELD.depths = depths
    return depths


try:  # POSIX
    import fcntl

    def _lock_descriptor(handle) -> bool:
        """True when the exclusive lock was taken, False when someone holds it."""

        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            return False
        return True

    def _unlock_descriptor(handle) -> None:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

except ImportError:  # Windows
    import msvcrt

    def _lock_descriptor(handle) -> bool:
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)  # type: ignore[attr-defined]
        except OSError:
            return False
        return True

    def _unlock_descriptor(handle) -> None:
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)  # type: ignore[attr-defined]


#: Win32 access and disposition flags for :func:`_append_line`.
_FILE_APPEND_DATA = 0x0004
_FILE_SHARE_ALL = 0x0007  # read, write and delete
_OPEN_ALWAYS = 4


def _append_line(path: Path, line: str) -> None:
    """Append one whole line to ``path``, safely beside another process doing
    the same.

    POSIX ``O_APPEND`` moves to the end and writes as one step, so two
    processes' lines never land on each other. Windows' C runtime emulates it
    with a seek and then a write, and a second process writing in between is
    overwritten: a spend row lost, a day's spend under-counted. A handle opened
    with append access only (``FILE_APPEND_DATA``) has the system put every
    write at the end as one step, so each line is written through one there.
    """

    data = line.encode("utf-8")
    if sys.platform == "win32":
        import _winapi
        import msvcrt

        handle = _winapi.CreateFile(
            str(path), _FILE_APPEND_DATA, _FILE_SHARE_ALL, 0, _OPEN_ALWAYS, 0, 0
        )
        fd = msvcrt.open_osfhandle(handle, os.O_WRONLY | os.O_BINARY)
        with os.fdopen(fd, "wb", buffering=0) as stream:
            stream.write(data)
        return
    with path.open("ab", buffering=0) as stream:
        stream.write(data)


@contextmanager
def hold_file_lock(path: Path, label: str, timeout: float) -> Iterator[None]:
    """Hold an exclusive advisory lock on ``path``, re-entrant for one thread.

    The OS lock keeps processes apart and the per-path :func:`_process_lock`
    keeps threads apart; a nested acquisition on the holding thread takes the
    fast path and touches no descriptor. Holds on one thread are counted, and
    the last to end releases the lock, whichever frame took it
    (:func:`_release_file_lock`). Raises the builtin
    :class:`TimeoutError` when ``timeout`` elapses, naming ``label``. The file
    is created and never removed, for the reason :meth:`FilesystemStore.spend_lock`
    gives.
    """

    key = str(path)
    depths = _held_depths()
    if depths.get(key, 0) > 0:
        depths[key] += 1
        try:
            yield
        finally:
            _release_file_lock(key)
        return

    deadline = time.monotonic() + timeout
    process_lock = _process_lock(key)
    if not process_lock.acquire(timeout=max(timeout, 0.0)):
        raise TimeoutError(
            f"waited {timeout}s for the {label} lock at {path} and another "
            "thread still holds it"
        )
    try:
        handle = path.open("a", encoding="utf-8")
        try:
            while not _lock_descriptor(handle):
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"waited {timeout}s for the {label} lock at {path} and "
                        "another process still holds it"
                    )
                time.sleep(0.01)
        except BaseException:
            handle.close()
            raise
    except BaseException:
        process_lock.release()
        raise
    depths[key] = 1
    _held_handles()[key] = (handle, process_lock)
    try:
        yield
    finally:
        _release_file_lock(key)


def _held_handles() -> dict[str, tuple[Any, threading.RLock]]:
    handles = getattr(_HELD, "handles", None)
    if handles is None:
        handles = {}
        _HELD.handles = handles
    return handles


def _release_file_lock(key: str) -> None:
    """Drop one hold on ``key``; the hold that brings it to zero releases it.

    Counted rather than owned by the outermost frame, because holds need not
    end in the order they began: a SQLite cache lock taken inside a spend lock
    is released when that lock commits, which can be after an enclosing
    filesystem cache lock on the same file has ended. Whichever exit is last
    unlocks the file and the thread lock, so neither is released while a hold
    is still owed, and the count never goes below zero.
    """

    depths = _held_depths()
    depths[key] -= 1
    if depths[key] > 0:
        return
    depths.pop(key, None)
    handle, process_lock = _held_handles().pop(key)
    try:
        _unlock_descriptor(handle)
    finally:
        handle.close()
        process_lock.release()


_DOCUMENT_FILES = {
    Document.CACHE: CACHE_FILE,
    Document.SNAPSHOT: SNAPSHOT_FILE,
    Document.DRIFT: DRIFT_FILE,
    Document.QUERY_LOG: QUERIES_FILE,
    Document.SPEND_LOG: SPEND_FILE,
    Document.MUTATIONS: MUTATIONS_DIR,
}


class FilesystemStore:
    """Reads and writes the `.dex/` state for a given repo root.

    Its spend lock is an advisory file lock beside the ledger, so it excludes
    every process on this machine that opens the same `.dex/` and promises
    nothing across machines (``lock_scope: host``); a network filesystem's
    locking is not one dex relies on.
    """

    #: How far :meth:`spend_lock` reaches (see :class:`~.base.LockScope`).
    lock_scope = LockScope.HOST

    def __init__(self, repo_root: Path | str = "."):
        self.root = Path(repo_root)
        self.dex_dir = self.root / DEX_DIR
        self.plans_dir = self.dex_dir / PLANS_DIR

    @classmethod
    def from_context(cls, context: StoreContext) -> FilesystemStore:
        """Build from a :class:`~.base.StoreContext`: the path-shaped reference
        implementation of the construction contract.

        Both refusals below are refusals rather than quiet fallbacks, the same
        rule the connection seam applies: accepted-and-ignored is strictly worse
        than rejected, because the caller believes a setting took effect and
        nothing in the output says otherwise. Defaulting a missing root to the
        working directory would be the sharpest version of that, since it would
        write one project's exploration cache into whichever directory the
        process happened to start in.
        """

        if context.repo_root is None:
            raise ConfigurationError(
                "the filesystem store keeps state in a `.dex/` directory and so "
                "needs a repo root, and this context carries none. Point dex at a "
                "project (DexEngine.from_repo(repo_root), or the CLI's "
                "--repo-root), or select a backend that does not need one"
            )
        if context.options:
            raise ConfigurationError(
                "the filesystem store takes no options and this context carries "
                f"{', '.join(sorted(context.options))}. Its only input is the repo "
                "root; an option it silently ignored would look like a setting "
                "that took effect"
            )
        return cls(context.repo_root)

    # --- documents ------------------------------------------------------------

    def load_cache(self) -> DexCache | None:
        path = self.dex_dir / CACHE_FILE
        if not path.is_file():
            return None
        return DexCache.model_validate_json(path.read_text(encoding="utf-8"))

    def save_cache(self, cache: DexCache, *, now: datetime | None = None) -> str:
        if now is not None:
            cache.provenance.updated_at = now.isoformat()
        return self._write_document(Document.CACHE, cache.model_dump_json(indent=2))

    def load_snapshot(self) -> Snapshot | None:
        from ..maintain.snapshot import Snapshot

        path = self.dex_dir / SNAPSHOT_FILE
        if not path.is_file():
            return None
        return Snapshot.model_validate_json(path.read_text(encoding="utf-8"))

    def save_snapshot(self, snapshot: Snapshot) -> str:
        return self._write_document(
            Document.SNAPSHOT, snapshot.model_dump_json(indent=2)
        )

    def load_drift(self) -> DriftReport | None:
        from ..maintain.drift import DriftReport

        path = self.dex_dir / DRIFT_FILE
        if not path.is_file():
            return None
        return DriftReport.model_validate_json(path.read_text(encoding="utf-8"))

    def save_drift(self, report: DriftReport) -> str:
        return self._write_document(Document.DRIFT, report.model_dump_json(indent=2))

    # --- ledgers --------------------------------------------------------------

    def append_query_log(self, entry: dict) -> None:
        self._append(Document.QUERY_LOG, entry)

    def append_spend_log(self, entry: dict) -> None:
        self._append(Document.SPEND_LOG, entry)

    def spend_since(
        self,
        cutoff_iso: str,
        *,
        field: str = "billed_bytes",
        connector: str | None = None,
    ) -> float:
        path = self.dex_dir / SPEND_FILE
        if not path.is_file():
            return 0.0
        entries = []
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return spend_total(entries, cutoff_iso, field=field, connector=connector)

    def spend_entries(
        self,
        *,
        connector: str | None = None,
        limit: int = 500,
    ) -> list[dict]:
        """The tail of the ledger, oldest first (see :class:`SpendHistory`).

        The file is read whole, as ``spend_since`` already reads it whole, and
        the tail is taken after filtering rather than before: slicing the raw
        lines first would return fewer than ``limit`` of the requested
        connector's entries whenever another connector shares the ledger, which
        is exactly the multi-connector project where the per-connector scoping
        matters most.
        """

        path = self.dex_dir / SPEND_FILE
        if not path.is_file():
            return []
        entries: list[dict] = []
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(entry, dict):
                continue
            if connector is not None and entry.get("connector") != connector:
                continue
            entries.append(entry)
        return entries[-limit:] if limit > 0 else []

    @contextmanager
    def spend_lock(self, *, timeout: float = 30.0) -> Iterator[None]:
        """Serialize the spend admission across every process holding this root.

        Two locks, because the CLI runs one command per process while a host can
        run several engines in one. An advisory `flock` on `.dex/spend.lock`
        keeps processes apart; a per-path re-entrant lock keeps threads apart,
        and it is genuinely needed rather than belt-and-braces, since a POSIX
        lock belongs to the open file description and two threads opening the
        same file would each get their own and neither would wait.

        The lock file is created and never removed. Unlinking it is what would
        break this: the lock is on the inode, so a holder and a waiter that
        opened it either side of a delete would hold two different files and both
        proceed. An empty file per repo is cheaper than that failure.
        """

        self.dex_dir.mkdir(parents=True, exist_ok=True)
        with hold_file_lock(self.dex_dir / SPEND_LOCK_FILE, "spend", timeout):
            yield

    @contextmanager
    def cache_lock(self, *, timeout: float = 30.0) -> Iterator[None]:
        """Serialize a cache read-merge-write across every process holding this root.

        The same two-lock shape as :meth:`spend_lock`, on its own file
        (`.dex/cache.lock`), so a cache write never waits on a spend admission
        and the reverse. A writer holds it from re-reading the cache to saving
        the merged result, which is what stops a profile written by another
        command in between from being overwritten by a stale copy.
        """

        self.dex_dir.mkdir(parents=True, exist_ok=True)
        with hold_file_lock(self.dex_dir / CACHE_LOCK_FILE, "cache", timeout):
            yield

    # --- plans ----------------------------------------------------------------

    def save_plan(self, plan: TransformPlan) -> str:
        self.plans_dir.mkdir(parents=True, exist_ok=True)
        path = self.plans_dir / f"{plan.plan_id}.json"
        path.write_text(
            json.dumps(plan.model_dump(mode="json"), indent=2) + "\n",
            encoding="utf-8",
        )
        return str(path)

    def load_plan(self, plan_id: str) -> TransformPlan:
        from ..transform.plans import PlanNotFoundError, TransformPlan

        path = self.plans_dir / f"{plan_id}.json"
        if not path.is_file():
            raise PlanNotFoundError(
                f"no plan '{plan_id}' under {self.plans_dir}; run `transform plan` "
                "first or check the id"
            )
        return TransformPlan.model_validate_json(path.read_text(encoding="utf-8"))

    def list_plans(self) -> list[TransformPlan]:
        plans = self._read_plans()
        return sorted(plans, key=lambda p: p.created_at, reverse=True)

    def latest_plan(self, kind: EditKind | None = None) -> TransformPlan | None:
        candidates = [
            plan
            for plan in self._read_plans()
            if plan.applied_at is None
            and (kind is None or all(e.kind is kind for e in plan.edits))
        ]
        return max(candidates, key=lambda p: p.created_at, default=None)

    def _read_plans(self) -> list[TransformPlan]:
        from ..transform.plans import TransformPlan

        if not self.plans_dir.is_dir():
            return []
        return [
            TransformPlan.model_validate_json(path.read_text(encoding="utf-8"))
            for path in self.plans_dir.glob("*.json")
        ]

    # --- mutation records (#1281) ----------------------------------------------

    def save_mutation_record(self, record: dict) -> str:
        """One file per model, so two models measured at once never race on a
        shared document; each is replaced atomically."""

        directory = self.dex_dir / MUTATIONS_DIR
        directory.mkdir(parents=True, exist_ok=True)
        path = directory / f"{mutation_record_key(str(record['model_id']))}.json"
        fd, temp_path = tempfile.mkstemp(
            dir=directory, prefix=f".{path.name}.", suffix=".tmp"
        )
        temp_file = Path(temp_path)
        try:
            with open(fd, "w", encoding="utf-8") as handle:  # noqa: PTH123
                handle.write(json.dumps(record, indent=2, sort_keys=True) + "\n")
            temp_file.replace(path)
        except BaseException:
            with suppress(OSError):
                temp_file.unlink()
            raise
        return str(path)

    def load_mutation_records(self) -> dict[str, dict]:
        directory = self.dex_dir / MUTATIONS_DIR
        records: dict[str, dict] = {}
        if not directory.is_dir():
            return records
        for path in sorted(directory.glob("*.json")):
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                # A torn or hand-edited file is one model's missing record, not
                # a reason to lose every other model's.
                continue
            if isinstance(record, dict) and record.get("model_id"):
                records[str(record["model_id"])] = record
        return records

    # --- locators -------------------------------------------------------------

    def locator(self, document: Document) -> str:
        return str(self.dex_dir / _DOCUMENT_FILES[document])

    def plan_locator(self, plan_id: str) -> str:
        return str(self.plans_dir / f"{plan_id}.json")

    # --- shared write plumbing ------------------------------------------------

    def _write_document(self, document: Document, body: str) -> str:
        self.dex_dir.mkdir(parents=True, exist_ok=True)
        path = self.dex_dir / _DOCUMENT_FILES[document]
        fd, temp_path = tempfile.mkstemp(
            dir=self.dex_dir, prefix=f".{path.name}.", suffix=".tmp"
        )
        temp_file = Path(temp_path)
        try:
            with open(fd, "w", encoding="utf-8") as handle:  # noqa: PTH123
                handle.write(body + "\n")
            temp_file.replace(path)
        except BaseException:
            with suppress(OSError):
                temp_file.unlink()
            raise
        return str(path)

    def _append(self, document: Document, entry: dict) -> None:
        self.dex_dir.mkdir(parents=True, exist_ok=True)
        path = self.dex_dir / _DOCUMENT_FILES[document]
        _append_line(path, json.dumps(entry) + "\n")
