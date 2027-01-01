"""``dex procedure``: the agent procedure, in the standard envelope (#502).

Routed in ``main`` before any engine is built, like ``dex config``: it opens no
connection, reads no ``.dex/config.yml``, and needs no connector extra, so an
agent with nothing but the package can get the procedure, and a harness can
get it before a project exists.

``--against-latest`` is the one form that sends a request, to read the latest
release's procedure (:mod:`.latest`, #1631).
"""

from __future__ import annotations

import argparse
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from typing import Any

from pydantic import Field

from .. import envelope as env
from ..errors import RequestError
from ..results import Result, to_envelope
from . import BEGIN, END, CopyStatus, block, check, digest, text
from .latest import ENGINE_UNKNOWN, Latest, is_older, read_latest, upgrade_hint

#: The statuses ``--against-latest`` gives a copy that matches the running
#: engine. Neither fails the check: staying on a version is a legitimate choice.
BEHIND = "behind"
UNCHECKED = "unchecked"
_PASSING = (CopyStatus.CURRENT.value, BEHIND, UNCHECKED)

#: How to place the block, stated once so the envelope and the docs agree.
PLACEMENT = (
    "Paste data.block into the repository's CLAUDE.md or AGENTS.md (or the agent "
    "config a harness hands its agent), or use dex init to install a managed "
    "procedure section while preserving other instructions. Re-run "
    "`dex procedure --check <file>` after upgrading Dex to find a stale copy."
)


def _engine_version() -> str:
    try:
        return version("exmergo-dex-core")
    except PackageNotFoundError:  # pragma: no cover - a source tree run
        return "0.0.0"


class ProcedureResult(Result):
    """The procedure text, optionally the paste-ready block, and copy checks."""

    with_block: bool = False
    copies: list[dict[str, Any]] = Field(default_factory=list)
    latest: Latest | None = None

    def data(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "text": text(),
            "digest": digest(),
            "engine_version": _engine_version(),
            "markers": {"begin": BEGIN, "end": END},
            "placement": PLACEMENT,
        }
        if self.with_block:
            data["block"] = block()
        if self.copies:
            data["copies"] = self.copies
        if self.latest is not None:
            data["latest"] = {
                "version": self.latest.version,
                "digest": self.latest.digest,
            }
            if self.latest.reason_code is not None:
                data["latest"]["reason_code"] = self.latest.reason_code
        return data


def _copy_row(path: str) -> dict[str, Any]:
    target = Path(path)
    try:
        document = target.read_text(encoding="utf-8")
    except FileNotFoundError:
        return {"path": path, "status": "absent", "detail": "no such file"}
    except (OSError, UnicodeDecodeError) as exc:
        return {"path": path, "status": "unreadable", "detail": type(exc).__name__}
    status = check(document)
    detail = {
        CopyStatus.CURRENT: "matches this engine's procedure",
        CopyStatus.STALE: "differs from this engine's procedure; paste "
        "`dex procedure --block` over the marked region",
        CopyStatus.MISSING: "carries no marked procedure; paste `dex procedure "
        "--block` into it",
        CopyStatus.MALFORMED: "its procedure markers are repeated, unpaired or out "
        "of order; keep exactly one begin and one end marker",
    }[status]
    return {"path": path, "status": status.value, "detail": detail}


def _against_latest(row: dict[str, Any], latest: Latest) -> dict[str, Any]:
    """``row``, a copy that matches this engine, read against the latest release."""

    running = _engine_version()
    if latest.version is None or latest.digest is None:
        return {
            **row,
            "status": UNCHECKED,
            "reason_code": latest.reason_code,
            "detail": "matches this engine's procedure; the latest release's "
            "could not be read, so whether it changed is not known",
        }
    if latest.digest == digest():
        return {**row, "detail": "matches this engine's and the latest release's"}
    older = is_older(running, latest.version)
    if older is None:
        return {
            **row,
            "status": UNCHECKED,
            "reason_code": ENGINE_UNKNOWN,
            "detail": "matches this engine's procedure; this engine records no "
            "version, so it cannot be placed against the latest release",
        }
    if not older:
        return row
    return {
        **row,
        "status": BEHIND,
        "detail": f"matches this engine ({running}), but {latest.version} "
        "changed the procedure",
        "engine_version": running,
        "latest_version": latest.version,
        "digest": digest(),
        "latest_digest": latest.digest,
        "upgrade": upgrade_hint(),
    }


def _latest_warning(rows: list[dict[str, Any]], latest: Latest) -> str | None:
    behind = [row for row in rows if row["status"] == BEHIND]
    if behind:
        return (
            f"dex {latest.version} changed the procedure that "
            f"{', '.join(row['path'] for row in behind)} "
            f"follow{'s' if len(behind) == 1 else ''}: to take it, "
            f"{behind[0]['upgrade']}, then paste `dex procedure --block` over the "
            "marked region. Refreshing the copy without upgrading Dex would "
            "describe commands this engine lacks"
        )
    unchecked = [row for row in rows if row["status"] == UNCHECKED]
    if unchecked:
        return (
            "whether the latest release changed the procedure was not checked "
            f"({unchecked[0]['reason_code']})"
        )
    return None


def cmd_procedure(args: argparse.Namespace) -> env.Envelope:
    """The CLI shim. ``main`` routes here before it builds an engine."""

    paths = list(getattr(args, "check", None) or [])
    copies = [_copy_row(path) for path in paths]
    latest: Latest | None = None
    warnings: list[str] = []
    if getattr(args, "against_latest", False):
        if not paths:
            raise RequestError(
                "--against-latest compares a copy with the latest release's "
                "procedure, so it needs --check <file>"
            )
        # A copy that differs from its own engine fails on that already, so only
        # one that matches it is worth a request.
        if any(row["status"] == "current" for row in copies):
            latest = read_latest()
            copies = [
                _against_latest(row, latest) if row["status"] == "current" else row
                for row in copies
            ]
            warning = _latest_warning(copies, latest)
            if warning is not None:
                warnings.append(warning)
    result = ProcedureResult(
        with_block=bool(getattr(args, "block", False)),
        copies=copies,
        latest=latest,
        warnings=warnings,
    )
    envelope = to_envelope(result)
    problems = [row for row in result.copies if row["status"] not in _PASSING]
    if not problems:
        return envelope
    # An error rather than `ok` carrying problems, so `--check` gates CI on its
    # own, as `dex config validate` does. The payload stays whole: a caller
    # reads which copies are stale and gets the text to refresh them with.
    envelope.status = env.Status.ERROR
    envelope.reason = env.Reason.REQUEST
    envelope.errors = [f"{row['path']}: {row['detail']}" for row in problems]
    return envelope
