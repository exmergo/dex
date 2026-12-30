"""The latest release's procedure, for ``dex procedure --against-latest`` (#1631).

``--check`` alone compares a copy with the engine that runs it, so a copy reads
``current`` even when a newer release changed the procedure. This module reads
the latest published version from PyPI, then that version's ``procedure.md`` at
its tag on GitHub, and compares digests. Most releases leave the procedure as it
was, so an older version alone is no finding.

Only the flag reaches this module. It sends two GET requests, under a generic
client name and with nothing about the project, and follows no redirect. A lookup
that fails is a :class:`Latest` with a ``reason_code``, never an exception.
"""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import re
import ssl
import sys
import urllib.error
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ..errors import DexError

VERSION_URL = "https://pypi.org/pypi/exmergo-dex-core/json"
PROCEDURE_URL = (
    "https://raw.githubusercontent.com/exmergo/dex/v{version}/packages/dex-core/"
    "src/exmergo_dex_core/procedure/procedure.md"
)
USER_AGENT = "dex"
TIMEOUT_SECONDS = 10.0

#: The most one answer may hold. PyPI's document lists every file of every
#: release, so it is far larger than the procedure.
MAX_RESPONSE_BYTES = 20_000_000

# Why the latest procedure is not known.
UNREACHABLE = "latest_unreachable"  # no connection: offline, a proxy, no CA bundle
REFUSED = "latest_refused"  # an answer other than 200
UNREADABLE = "latest_unreadable"  # an answer dex cannot read
ENGINE_UNKNOWN = "engine_version_unknown"  # the running engine carries no version

#: Set by the skills' ``scripts/run.py`` on the engine it starts.
ROUTE_VARIABLE = "DEX_INSTALL_ROUTE"

_RELEASE = re.compile(r"([0-9]+)\.([0-9]+)\.([0-9]+)")


class LookupFailedError(DexError):
    """Raised by a transport, carrying only a reason code."""

    def __init__(self, reason_code: str) -> None:
        super().__init__(reason_code)
        self.reason_code = reason_code


#: Reads one URL and returns its body, or raises :class:`LookupFailedError`.
Transport = Callable[[str], bytes]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def http_get(url: str) -> bytes:
    """One GET, trusting certifi's CA bundle like every other client dex runs."""

    import certifi

    request = urllib.request.Request(  # noqa: S310  (both URLs are https constants)
        url, headers={"User-Agent": USER_AGENT}
    )
    try:
        # Inside the handler: a missing or damaged CA bundle raises an OSError.
        context = ssl.create_default_context(cafile=certifi.where())
        opener = urllib.request.build_opener(
            _NoRedirect(), urllib.request.HTTPSHandler(context=context)
        )
        with opener.open(request, timeout=TIMEOUT_SECONDS) as response:
            body = response.read(MAX_RESPONSE_BYTES + 1)
            # A bounded read returns what arrived before a connection was cut,
            # without an error. ``length`` is what Content-Length still owes.
            cut_short = len(body) <= MAX_RESPONSE_BYTES and bool(response.length)
    except urllib.error.HTTPError as error:
        error.close()
        raise LookupFailedError(REFUSED) from None
    except (urllib.error.URLError, OSError, http.client.HTTPException):
        # Its text may name a proxy or a host, so none of it is kept.
        raise LookupFailedError(UNREACHABLE) from None
    if cut_short:
        raise LookupFailedError(UNREACHABLE)
    if len(body) > MAX_RESPONSE_BYTES:
        raise LookupFailedError(UNREADABLE)
    return body


@dataclass(frozen=True)
class Latest:
    """The latest release's version and procedure digest, or why they are unknown."""

    version: str | None = None
    digest: str | None = None
    reason_code: str | None = None


def read_latest(get: Transport | None = None) -> Latest:
    """Look the latest release's procedure up. Never raises."""

    get = get or http_get
    version: str | None = None
    try:
        version = _version_in(get(VERSION_URL))
        text = get(PROCEDURE_URL.format(version=version)).decode("utf-8")
        if not text.strip():
            raise LookupFailedError(UNREADABLE)
    except UnicodeDecodeError:
        return Latest(version=version, reason_code=UNREADABLE)
    except LookupFailedError as failed:
        return Latest(version=version, reason_code=failed.reason_code)
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()[:12]
    return Latest(version=version, digest=digest)


def _version_in(body: bytes) -> str:
    try:
        version = json.loads(body)["info"]["version"]
    except (ValueError, KeyError, TypeError, RecursionError):
        raise LookupFailedError(UNREADABLE) from None
    # The version goes into the next URL, so it has to be a plain release.
    if not isinstance(version, str) or _RELEASE.fullmatch(version) is None:
        raise LookupFailedError(UNREADABLE)
    return version


def is_older(running: str, latest: str) -> bool | None:
    """Whether ``running`` is an earlier release than ``latest``.

    ``None`` where the running engine records no version (``0.0.0``). A
    development build carries the next release's number, so it is not older.
    """

    found = [_RELEASE.match(version) for version in (running, latest)]
    if not all(found):
        return None
    mine, theirs = (tuple(int(part) for part in m.groups()) for m in found if m)
    if mine == (0, 0, 0):
        return None
    return mine < theirs


def upgrade_hint() -> str:
    """How this install is upgraded: the skills, a uv tool, or a package."""

    if os.environ.get(ROUTE_VARIABLE) == "skill":
        return (
            "update the Dex skills, which pin the engine (`/plugin marketplace "
            "update exmergo` for the Claude Code plugin, `npx skills add "
            "exmergo/dex` for skills installed that way)"
        )
    if (Path(sys.prefix) / "uv-receipt.toml").is_file():
        return "run `uv tool upgrade exmergo-dex-core`"
    return (
        "upgrade the exmergo-dex-core package in this environment "
        "(`pip install -U exmergo-dex-core`, or your project's own lock)"
    )
