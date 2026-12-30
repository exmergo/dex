"""The dbt processes a pool's steps started on this host, as files the next
step reads (#1753). No Dagster import.

Dagster frees a failed step's slot as it records the failure, while the dbt the
step started may run on: its generator was left suspended, or its process was
killed. The slot says nothing of that dbt, so each one is recorded in the
instance's own storage folder, and a step that has its slot waits until the
recorded ones have exited (:func:`~.orchestration_pool.pool_held`).

A record names a process by its id and when it started, so an id the system
gave to another process since is not taken for dbt. It reaches as far as
process ids do: a dbt on another host, or in another container, is not seen.
"""

from __future__ import annotations

import contextlib
import hashlib
import importlib
import json
import logging
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

__all__ = ["RecordedDbt", "drain"]

_LOG = logging.getLogger(__name__)

#: How often the process that started a dbt looks whether it exited, or
#: whether a step waits for it.
_WATCH_SECONDS = 0.5

_RECORD = ".json"
#: Beside a record: a step waits for its dbt. Holds the step's run and key.
_ASKED = ".asked"


def drain(process: subprocess.Popen) -> None:
    """Read what is left of a dbt's output, which nothing else reads any more:
    dbt stops on a full pipe."""

    with contextlib.suppress(OSError, ValueError):
        while process.stdout is not None and process.stdout.read(65536):
            pass


def _host() -> str:
    """Where a process id means something: the host, and on Linux the process
    namespace, since containers may share a host's name."""

    namespace = ""
    with contextlib.suppress(OSError):
        namespace = str(Path("/proc/self/ns/pid").readlink())
    return f"{socket.gethostname()} {namespace}".strip()


def _started(pid: int) -> str | None:
    """When the process ``pid`` started, as this system tells it, or ``None``
    where none runs (one that exited and was not waited for does not run)."""

    if sys.platform == "win32":
        # Dagster depends on psutil there.
        psutil: Any = importlib.import_module("psutil")
        try:
            return str(psutil.Process(pid).create_time())
        except psutil.NoSuchProcess:
            return None
    if Path("/proc/self/stat").exists():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        except (FileNotFoundError, ProcessLookupError):
            return None
        # After the name, which may hold spaces: the state, and 19 fields on
        # the start time.
        fields = stat.rpartition(")")[2].split()
        return None if fields[0] in ("Z", "X") else fields[19]
    listed = subprocess.run(  # noqa: S603
        ["/bin/ps", "-o", "stat=,lstart=", "-p", str(pid)],
        capture_output=True,
        text=True,
        env={"LC_ALL": "C", "TZ": "UTC"},
        check=False,
    ).stdout.split()
    return None if not listed or listed[0].startswith("Z") else " ".join(listed[1:])


class RecordedDbt:
    """The dbt processes recorded for one pool of one instance."""

    def __init__(self, storage: str, pool: str) -> None:
        digest = hashlib.sha256(pool.encode("utf-8")).hexdigest()[:16]
        self._folder = Path(storage) / "dex_pools" / digest

    def add(
        self,
        run_id: str,
        step_key: str,
        process: subprocess.Popen,
        over: Callable[[], bool],
    ) -> None:
        """Record a dbt a step started, until it exits. ``over`` is whether the
        step is: read only once another step waits for this dbt."""

        started = _started(process.pid)
        if started is None:
            return
        record = self._folder / f"{uuid.uuid4().hex}{_RECORD}"
        partial = record.with_suffix(".partial")
        try:
            self._folder.mkdir(parents=True, exist_ok=True)
            partial.write_text(
                json.dumps({"host": _host(), "pid": process.pid, "started": started}),
                encoding="utf-8",
            )
            partial.replace(record)
        except OSError as error:
            _LOG.warning(
                "a step's dbt could not be recorded (%s): should the step fail "
                "while it runs, the pool's next step will not wait for it",
                type(error).__name__,
            )
            return
        threading.Thread(
            target=self._watch,
            args=(record, (run_id, step_key), process, over),
            daemon=True,
        ).start()

    def _watch(
        self,
        record: Path,
        step: tuple[str, str],
        process: subprocess.Popen,
        over: Callable[[], bool],
    ) -> None:
        drained = False
        while process.poll() is None:
            if not drained:
                asked = _read(record.with_suffix(_ASKED))
                # A later attempt of the same step says this one is over, which
                # the instance does not: a step up for retry reads as running.
                if asked is not None and (tuple(asked) == step or over()):
                    drained = True
                    drain(process)
            time.sleep(_WATCH_SECONDS)
        _remove(record)

    def running(self) -> list[Path]:
        """The records of the dbt that runs on this host now. One whose dbt
        exited is removed."""

        here, found = _host(), []
        for record in sorted(self._folder.glob(f"*{_RECORD}")):
            held = _read(record)
            if held is None or held["host"] != here:
                continue
            if _started(held["pid"]) == held["started"]:
                found.append(record)
            else:
                _remove(record)
        return found

    def ask(self, records: list[Path], run_id: str, step_key: str) -> None:
        """Tell whoever started each dbt that a step waits for it to exit."""

        for record in records:
            with contextlib.suppress(OSError):
                record.with_suffix(_ASKED).write_text(
                    json.dumps([run_id, step_key]), encoding="utf-8"
                )


def _read(path: Path) -> Any:
    """The file's JSON; ``None`` where it is gone or half written."""

    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _remove(record: Path) -> None:
    for path in (record, record.with_suffix(_ASKED)):
        with contextlib.suppress(OSError):
            path.unlink()
