"""Dagster's run history, read through its GraphQL API (#1731).

One reader for wherever Dagster runs: open-source Dagster and Dagster+ serve the
same GraphQL schema, and only the endpoint and the token header differ. The
endpoint is ``orchestration.instance.url``; the token, where
``orchestration.instance.token_env`` names one, is read from that environment
variable when the read runs and sent in the ``Dagster-Cloud-Api-Token`` header,
as Dagster+ expects. An unset ``token_env`` sends no token.

How it reads:

- **Read-only, with a field allowlist.** The reader sends four queries and
  nothing else: the newest runs (``runsOrError``), the executions of those runs'
  checks (``assetCheckExecutions``), and, for each run's commit, the values of
  two named tag keys (``runTagsOrError``) and which of the runs carry each
  (``runIdsOrError``). They name only a run's id, status, start and end times,
  the asset keys it selected, the checks it planned or evaluated
  (``Run.assetChecks``: an asset key and a check name each), each check
  execution's run id, status and evaluation success, and the two tag keys' values
  (:data:`FIELD_ALLOWLIST`). Never an event message, error or stack text, run
  config or any other tag. :func:`check_query` holds
  every query to the allowlist before it is sent, and refuses anything but one
  plain ``query`` operation, so a mutation, a fragment spread hiding fields or a
  directive never leaves.
- **Bounded by a run count**, never a time window, as the Elementary read is
  (#1472): :data:`DEFAULT_RUNS` by default, at most :data:`MAX_RUNS`. A read
  asking for more is cut to the bound and the cut is counted. The checks it asks
  executions for are bounded the same way (:data:`MAX_CHECKS`), in batches of
  :data:`CHECKS_PER_REQUEST` aliased fields, each asking for as many executions
  as runs were read.
- **All or nothing.** An instance that cannot be reached, a token it refuses, or
  an answer outside the schema the reader knows gives a ``reason_code``, every
  count ``unchecked`` and no runs: never an empty history and never ``0``. No
  text from the instance (an error message, a page body) is kept or quoted.
- **The token stays out.** It is a header on the request and nothing else: no
  result holds it, and no exception text reaches a result.
- **A commit comes from two named tag keys and no other tag** (#1732):
  ``dagster/git-sha`` (Dagster+) and ``dex/git-sha`` (the Dex component's stamp),
  in that precedence (:data:`COMMIT_TAG_KEYS`). ``Run.tags`` takes no argument,
  so asking for it returns every tag a run carries, which the allowlist forbids.
  The read is in two steps instead: the values those two keys hold across the
  instance (``runTagsOrError(tagKeys: ...)``, at most
  :data:`MAX_COMMIT_VALUES`), then, for each value that is a hexadecimal object
  name, which of the read's runs carry it (``runIdsOrError`` filtered by run id
  and tag, :data:`COMMITS_PER_REQUEST` values a request). A value that is no
  commit is dropped unasked and never kept. A commit read that fails, or holds
  more values than the bound, leaves every run's commit ``None`` and
  ``commits_read`` ``unchecked`` with the reason, and the runs stand: a commit
  is the run's context, not its history.

Stdlib only (``urllib``, with certifi's CA bundle), so it imports on any install;
nothing here imports Dagster.
"""

from __future__ import annotations

import http.client
import json
import os
import re
import ssl
import urllib.error
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, cast

from ..config import OrchestrationInstance
from ..errors import DexError
from ..readings import Count
from .observations import normalize_commit

__all__ = [
    "CHECKS_PER_REQUEST",
    "COMMITS_PER_REQUEST",
    "COMMIT_TAG_KEYS",
    "DEFAULT_RUNS",
    "FIELD_ALLOWLIST",
    "MAX_CHECKS",
    "MAX_COMMIT_VALUES",
    "MAX_RUNS",
    "RUNS_QUERY",
    "SOURCE",
    "TAGS_QUERY",
    "TOKEN_HEADER",
    "CheckOutcome",
    "DagsterRead",
    "DagsterRun",
    "QueryNotAllowedError",
    "Transport",
    "TransportUnreachable",
    "check_query",
    "checks_query",
    "http_post",
    "query_fields",
    "read_dagster_runs",
    "shipped_queries",
    "tagged_runs_query",
]

#: The source name a read carries.
SOURCE = "dagster"

#: Runs one read takes by default, and the most it takes. A caller may ask for
#: more than the most; the read is cut to it and the cut counted.
DEFAULT_RUNS = 20
MAX_RUNS = 2000

#: The most distinct checks one read asks executions for, and how many one
#: request asks for (one aliased ``assetCheckExecutions`` field each).
MAX_CHECKS = 500
CHECKS_PER_REQUEST = 50

#: The tag keys a run's commit is read from, in precedence: the commit Dagster+
#: records for a deployment, then the one the Dex component stamps on a run it
#: executes (:mod:`exmergo_dex_core.dagster.component`). No other tag is read.
COMMIT_TAG_KEYS: tuple[str, ...] = ("dagster/git-sha", "dex/git-sha")

#: The most distinct values those keys may hold across the instance for a
#: commit read to run, and how many one request asks about.
MAX_COMMIT_VALUES = 500
COMMITS_PER_REQUEST = 50

#: The header Dagster+ reads a user or agent token from.
TOKEN_HEADER = "Dagster-Cloud-Api-Token"  # noqa: S105 (a header name)

#: How long one request may take, and the most one answer may hold.
TIMEOUT_SECONDS = 30.0
MAX_RESPONSE_BYTES = 32 * 1024 * 1024

#: The longest asset key segment or check name a read keeps, and the longest
#: run id (Dagster's are UUIDs), as the Elementary read bounds its keys and runs.
MAX_IDENTIFIER_CHARS = 512
MAX_RUN_ID_CHARS = 128

# --- reason codes ------------------------------------------------------------------

#: No ``orchestration.instance.url``: there is no instance to read.
UNCONFIGURED = "instance_unconfigured"
#: ``token_env`` names a variable that is unset or empty where the read runs.
TOKEN_MISSING = "token_missing"  # noqa: S105 (a reason code)
#: Nothing answered: a refused connection, a timeout, a name that does not
#: resolve, or a gateway error in front of the instance.
UNREACHABLE = "unreachable"
#: The instance refused the token (HTTP 401 or 403).
TOKEN_REFUSED = "token_refused"  # noqa: S105 (a reason code)
#: The instance answered outside the schema the reader knows.
SCHEMA_UNRECOGNISED = "schema_unrecognised"
#: The instance answered with its own error type rather than runs.
INSTANCE_ERROR = "instance_error"
#: The commit tag keys hold more values across the instance than one read asks
#: about (:data:`MAX_COMMIT_VALUES`), so no commit was read rather than some.
COMMIT_VALUES_CUT = "commit_values_cut"

#: Dagster's run statuses and check execution statuses. An answer holding any
#: other is outside the schema the reader knows.
RUN_STATUSES = frozenset(
    {
        "QUEUED",
        "NOT_STARTED",
        "MANAGED",
        "STARTING",
        "STARTED",
        "SUSPENDED",
        "SUCCESS",
        "FAILURE",
        "CANCELING",
        "CANCELED",
    }
)
CHECK_STATUSES = frozenset(
    {"IN_PROGRESS", "SUCCEEDED", "FAILED", "EXECUTION_FAILED", "SKIPPED"}
)

# --- the queries -------------------------------------------------------------------

#: Every field path a query may name, from the query root. An inline fragment
#: (``... on Runs``) adds no step; an alias is read through to the field it
#: names. ``__typename`` is allowed only where it tells a union's branches apart.
FIELD_ALLOWLIST: frozenset[tuple[str, ...]] = frozenset(
    {
        ("runsOrError",),
        ("runsOrError", "__typename"),
        ("runsOrError", "results"),
        ("runsOrError", "results", "runId"),
        ("runsOrError", "results", "status"),
        ("runsOrError", "results", "startTime"),
        ("runsOrError", "results", "endTime"),
        ("runsOrError", "results", "assetSelection"),
        ("runsOrError", "results", "assetSelection", "path"),
        ("runsOrError", "results", "assetChecks"),
        ("runsOrError", "results", "assetChecks", "name"),
        ("runsOrError", "results", "assetChecks", "assetKey"),
        ("runsOrError", "results", "assetChecks", "assetKey", "path"),
        ("assetCheckExecutions",),
        ("assetCheckExecutions", "runId"),
        ("assetCheckExecutions", "status"),
        ("assetCheckExecutions", "evaluation"),
        ("assetCheckExecutions", "evaluation", "success"),
        ("runTagsOrError",),
        ("runTagsOrError", "__typename"),
        ("runTagsOrError", "tags"),
        ("runTagsOrError", "tags", "key"),
        ("runTagsOrError", "tags", "values"),
        ("runIdsOrError",),
        ("runIdsOrError", "__typename"),
        ("runIdsOrError", "results"),
    }
)

#: The newest runs, newest first, ``$limit`` of them.
RUNS_QUERY = """\
query DexDagsterRuns($limit: Int!) {
  runsOrError(limit: $limit) {
    __typename
    ... on Runs {
      results {
        runId
        status
        startTime
        endTime
        assetSelection { path }
        assetChecks { name assetKey { path } }
      }
    }
  }
}
"""


def checks_query(count: int) -> str:
    """The newest ``$limit`` executions of ``count`` checks, one aliased field
    each (``e<i>``), the asset key and check name passed as variables
    (``$k<i>``, ``$c<i>``) so no name from the instance is written into a
    query's text."""

    if type(count) is not int or count < 1:
        raise ValueError("a check query asks for at least one check")
    variables = ", ".join(
        f"$k{i}: AssetKeyInput!, $c{i}: String!" for i in range(count)
    )
    fields = "\n".join(
        f"  e{i}: assetCheckExecutions(assetKey: $k{i}, checkName: $c{i}, "
        "limit: $limit) { runId status evaluation { success } }"
        for i in range(count)
    )
    return f"query DexDagsterChecks({variables}, $limit: Int!) {{\n{fields}\n}}\n"


#: The values the commit tag keys hold across the instance, ``$limit`` of them.
#: The keys are a variable, always :data:`COMMIT_TAG_KEYS`.
TAGS_QUERY = """\
query DexDagsterCommitTags($keys: [String!]!, $limit: Int!) {
  runTagsOrError(tagKeys: $keys, limit: $limit) {
    __typename
    ... on RunTags {
      tags { key values }
    }
  }
}
"""


def tagged_runs_query(count: int) -> str:
    """Which of the runs ``$ids`` carry each of ``count`` tags, one aliased
    field each (``t<i>``), the tag's key and value passed as variables
    (``$k<i>``, ``$v<i>``)."""

    if type(count) is not int or count < 1:
        raise ValueError("a tagged-runs query asks about at least one tag")
    variables = ", ".join(f"$k{i}: String!, $v{i}: String!" for i in range(count))
    fields = "\n".join(
        f"  t{i}: runIdsOrError(filter: {{runIds: $ids, tags: [{{key: $k{i}, "
        f"value: $v{i}}}]}}, limit: $limit) {{ __typename ... on RunIds "
        "{ results } }"
        for i in range(count)
    )
    return (
        f"query DexDagsterTaggedRuns($ids: [String], $limit: Int!, {variables}) "
        f"{{\n{fields}\n}}\n"
    )


def shipped_queries() -> tuple[str, ...]:
    """Every query text the reader sends, by shape: the runs query, a check
    query and a tagged-runs query of each size a batch can take, and the tags
    query."""

    return (
        RUNS_QUERY,
        checks_query(1),
        checks_query(CHECKS_PER_REQUEST),
        TAGS_QUERY,
        tagged_runs_query(1),
        tagged_runs_query(COMMITS_PER_REQUEST),
    )


# --- the allowlist check -----------------------------------------------------------


class QueryNotAllowedError(DexError):
    """A query the reader would send names a field outside the allowlist, or is
    not one plain query. A defect in the reader, never something an instance
    can cause, so it raises rather than becoming a reason code."""


_TOKEN = re.compile(
    r"""
    (?P<skip>[\s,﻿]+|\#[^\n\r]*)
    |(?P<block>\"\"\"(?:\\\"\"\"|.)*?\"\"\")
    |(?P<string>"(?:[^"\\\n\r]|\\.)*")
    |(?P<spread>\.\.\.)
    |(?P<name>[_A-Za-z][_0-9A-Za-z]*)
    |(?P<number>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)
    |(?P<punct>[!$&()\[\]{}:=@|])
    """,
    re.VERBOSE | re.DOTALL,
)


def _tokens(text: str) -> list[tuple[str, str]]:
    tokens: list[tuple[str, str]] = []
    position = 0
    while position < len(text):
        match = _TOKEN.match(text, position)
        if match is None:
            raise QueryNotAllowedError(
                f"the query has a character GraphQL does not read at {position}"
            )
        # Every alternative is a named group, so one always matched.
        kind = cast(str, match.lastgroup)
        if kind != "skip":
            tokens.append((kind, match.group()))
        position = match.end()
    return tokens


class _Fields:
    """The field paths one GraphQL query names: a small reader of the one shape
    the reader sends, refusing anything outside it."""

    def __init__(self, text: str) -> None:
        self._tokens = _tokens(text)
        self._at = 0
        self.paths: set[tuple[str, ...]] = set()

    def _peek(self) -> tuple[str, str] | None:
        return self._tokens[self._at] if self._at < len(self._tokens) else None

    def _next(self) -> tuple[str, str]:
        token = self._peek()
        if token is None:
            raise QueryNotAllowedError("the query ends before it is complete")
        self._at += 1
        return token

    def _expect(self, value: str) -> None:
        if self._next()[1] != value:
            raise QueryNotAllowedError(
                f"the query is not one plain query: expected {value!r}"
            )

    def _skip_parentheses(self) -> None:
        self._expect("(")
        depth = 1
        while depth:
            value = self._next()[1]
            depth += {"(": 1, ")": -1}.get(value, 0)

    def document(self) -> set[tuple[str, ...]]:
        token = self._peek()
        if token is not None and token[0] == "name":
            if token[1] != "query":
                raise QueryNotAllowedError(f"only a query is sent, never a {token[1]}")
            self._next()
            following = self._peek()
            if following is not None and following[0] == "name":
                self._next()
            following = self._peek()
            if following is not None and following[1] == "(":
                self._skip_parentheses()
        self._selections(())
        if self._peek() is not None:
            raise QueryNotAllowedError(
                "a query is one operation, with no fragment or second operation"
            )
        return self.paths

    def _selections(self, prefix: tuple[str, ...]) -> None:
        self._expect("{")
        if self._peek() is not None and self._peek() == ("punct", "}"):
            raise QueryNotAllowedError("a selection names at least one field")
        while True:
            token = self._next()
            if token == ("punct", "}"):
                return
            if token[0] == "spread":
                condition = self._next()
                if condition != ("name", "on"):
                    raise QueryNotAllowedError(
                        "a fragment spread hides the fields it names"
                    )
                if self._next()[0] != "name":
                    raise QueryNotAllowedError("an inline fragment names its type")
                self._selections(prefix)
                continue
            if token[0] != "name":
                raise QueryNotAllowedError("the query is not one plain query")
            name = token[1]
            if self._peek() == ("punct", ":"):
                self._next()
                aliased = self._next()
                if aliased[0] != "name":
                    raise QueryNotAllowedError("an alias names a field")
                name = aliased[1]
            path = (*prefix, name)
            self.paths.add(path)
            following = self._peek()
            if following == ("punct", "("):
                self._skip_parentheses()
                following = self._peek()
            if following == ("punct", "@"):
                raise QueryNotAllowedError("a query the reader sends has no directive")
            if following == ("punct", "{"):
                self._selections(path)


def query_fields(text: str) -> frozenset[tuple[str, ...]]:
    """Every field path ``text`` names, from the query root. Refuses
    (:class:`QueryNotAllowedError`) anything but one plain query: a mutation, a
    subscription, a fragment spread, a directive, or text that does not read."""

    return frozenset(_Fields(text).document())


def check_query(text: str) -> None:
    """Refuse a query that names any field outside :data:`FIELD_ALLOWLIST`."""

    outside = query_fields(text) - FIELD_ALLOWLIST
    if outside:
        named = ", ".join(".".join(path) for path in sorted(outside))
        raise QueryNotAllowedError(
            f"the query names fields outside the reader's allowlist: {named}"
        )


# --- the transport -----------------------------------------------------------------


class TransportUnreachable(DexError):  # noqa: N818  (a condition, not an error type)
    """Raised by a transport when nothing answered. Its message is never read."""


#: Sends one POST and returns the status code and the body. Raises
#: :class:`TransportUnreachable` when nothing answered.
Transport = Callable[[str, bytes, Mapping[str, str], float], tuple[int, bytes]]


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect is an answer, not somewhere to send the token next."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


def _context() -> ssl.SSLContext:
    import certifi

    return ssl.create_default_context(cafile=certifi.where())


def http_post(
    url: str, body: bytes, headers: Mapping[str, str], timeout: float
) -> tuple[int, bytes]:
    """The reader's transport: one POST over ``urllib``, trusting certifi's CA
    bundle, following no redirect, reading at most :data:`MAX_RESPONSE_BYTES`
    plus one byte (so an answer past the most reads as too large)."""

    request = urllib.request.Request(  # noqa: S310  (the config admits http and https only)
        url, data=body, headers=dict(headers), method="POST"
    )
    opener = urllib.request.build_opener(
        _NoRedirect(), urllib.request.HTTPSHandler(context=_context())
    )
    try:
        with opener.open(request, timeout=timeout) as response:
            return int(response.status), response.read(MAX_RESPONSE_BYTES + 1)
    except urllib.error.HTTPError as error:
        status = int(error.code)
        error.close()
        return status, b""
    except (urllib.error.URLError, OSError, http.client.HTTPException, ValueError):
        # Its text may name the host, a proxy, or what the proxy said: none is kept.
        raise TransportUnreachable() from None


# --- what a read returns -----------------------------------------------------------


@dataclass(frozen=True)
class CheckOutcome:
    """One check a run planned or evaluated, and how its execution in that run
    ended.

    ``status`` is Dagster's (``SUCCEEDED``, ``FAILED``, ``EXECUTION_FAILED``,
    ``SKIPPED``, ``IN_PROGRESS``), or ``None`` where the executions read hold
    none for this run. ``read`` is False where the check was past the read's
    check bound, so its executions were not asked for.
    """

    asset_key: str
    check: str
    status: str | None
    read: bool = True
    success: bool | None = None  # Only an evaluation measures an outcome.

    def to_json(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "asset_key": self.asset_key,
            "check": self.check,
            "status": self.status,
        }
        if not self.read:
            out["read"] = False
        return out


@dataclass(frozen=True)
class DagsterRun:
    """One run: its id, Dagster's status, when it started and ended (UTC, either
    ``None`` while unset), the asset keys it selected (``a/b`` for the path
    ``["a", "b"]``) and the checks it planned or evaluated.

    ``asset_keys`` is ``None`` where the run names no asset selection, which in
    Dagster means every asset of its job, never that it selected none. ``Run.
    assetCheckSelection`` is not read for the same reason: it is null for a run
    that selected no check explicitly, which means every check of its assets,
    while ``Run.assetChecks`` names them.
    """

    run_id: str
    status: str
    started_at: datetime | None
    ended_at: datetime | None
    asset_keys: tuple[str, ...] | None
    checks: tuple[CheckOutcome, ...]
    #: The run's commit from :data:`COMMIT_TAG_KEYS`, lowercased, or ``None``
    #: where it carries none or the commit read did not complete.
    commit: str | None = None

    def to_json(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "status": self.status,
            "started_at": _iso(self.started_at),
            "ended_at": _iso(self.ended_at),
            "asset_keys": None if self.asset_keys is None else list(self.asset_keys),
            "checks": [check.to_json() for check in self.checks],
            "commit": self.commit,
        }


@dataclass(frozen=True)
class DagsterRead:
    """What one read returned, and how far it got.

    ``reason_code`` is ``None`` for a read that completed. Otherwise every count
    it could not take is ``unchecked`` with that code and ``runs`` is ``None``:
    a read that failed holds no history, not an empty one. ``requested`` is the
    run count asked for, ``bound`` what was asked of the instance, and ``cut``
    the difference, which is known before anything is sent.
    """

    reason_code: str | None
    runs: tuple[DagsterRun, ...] | None
    run_count: Count
    requested: int
    bound: int
    cut: Count
    checks_read: Count
    checks_cut: Count
    commits_read: Count
    source: str = field(default=SOURCE)

    def to_json(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "reason_code": self.reason_code,
            "run_count": self.run_count.to_json(),
            "requested": self.requested,
            "bound": self.bound,
            "cut": self.cut.to_json(),
            "checks_read": self.checks_read.to_json(),
            "checks_cut": self.checks_cut.to_json(),
            "commits_read": self.commits_read.to_json(),
            "runs": None if self.runs is None else [r.to_json() for r in self.runs],
        }


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.isoformat()


# --- reading -----------------------------------------------------------------------


class _Unread(DexError):  # noqa: N818  (control flow, never raised out of the reader)
    """A read that cannot complete, and its reason code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _bound(runs: Any) -> int:
    if type(runs) is not int:
        raise TypeError(f"runs is an int, not {type(runs).__name__}")
    if runs < 1:
        raise ValueError("runs is at least 1")
    return runs


def _headers(token: str | None) -> dict[str, str]:
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    if token is not None:
        headers[TOKEN_HEADER] = token
    return headers


class _Session:
    """Sends the reader's queries to one instance, each held to the allowlist
    first, and turns every way an answer can fail into a reason code."""

    def __init__(
        self, url: str, token: str | None, transport: Transport, timeout: float
    ) -> None:
        self._url = url
        self._headers = _headers(token)
        self._transport = transport
        self._timeout = timeout

    def data(self, query: str, variables: Mapping[str, Any]) -> dict[str, Any]:
        check_query(query)
        body = json.dumps({"query": query, "variables": dict(variables)}).encode()
        try:
            status, answer = self._transport(
                self._url, body, self._headers, self._timeout
            )
        except TransportUnreachable:
            raise _Unread(UNREACHABLE) from None
        if status in (401, 403):
            raise _Unread(TOKEN_REFUSED)
        if 500 <= status <= 599:
            raise _Unread(UNREACHABLE)
        if status != 200 or len(answer) > MAX_RESPONSE_BYTES:
            raise _Unread(SCHEMA_UNRECOGNISED)
        try:
            payload = json.loads(answer)
        except ValueError:
            raise _Unread(SCHEMA_UNRECOGNISED) from None
        # GraphQL's own errors (a field the schema lacks, a bad variable) are
        # the instance answering outside the schema the reader knows. Their
        # text is never read.
        if not isinstance(payload, dict) or payload.get("errors"):
            raise _Unread(SCHEMA_UNRECOGNISED)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise _Unread(SCHEMA_UNRECOGNISED)
        return data


def _identifier(value: Any, longest: int = MAX_IDENTIFIER_CHARS) -> str:
    if type(value) is not str or not value or len(value) > longest:
        raise _Unread(SCHEMA_UNRECOGNISED)
    return value


def _path(value: Any) -> tuple[str, ...]:
    if not isinstance(value, dict) or not isinstance(value.get("path"), list):
        raise _Unread(SCHEMA_UNRECOGNISED)
    path = tuple(_identifier(segment) for segment in value["path"])
    if not path:
        raise _Unread(SCHEMA_UNRECOGNISED)
    return path


def _time(value: Any) -> datetime | None:
    if value is None:
        return None
    if type(value) not in (int, float):
        raise _Unread(SCHEMA_UNRECOGNISED)
    try:
        return datetime.fromtimestamp(value, tz=UTC)
    except (OverflowError, OSError, ValueError):
        raise _Unread(SCHEMA_UNRECOGNISED) from None


def _list(value: Any) -> list[Any]:
    if value is None:
        return []
    if not isinstance(value, list):
        raise _Unread(SCHEMA_UNRECOGNISED)
    return value


@dataclass(frozen=True)
class _RawRun:
    run_id: str
    status: str
    started_at: datetime | None
    ended_at: datetime | None
    assets: tuple[tuple[str, ...], ...] | None
    checks: tuple[tuple[tuple[str, ...], str], ...]


def _raw_run(value: Any) -> _RawRun:
    if not isinstance(value, dict):
        raise _Unread(SCHEMA_UNRECOGNISED)
    status = value.get("status")
    if status not in RUN_STATUSES:
        raise _Unread(SCHEMA_UNRECOGNISED)
    checks = []
    for handle in _list(value.get("assetChecks")):
        if not isinstance(handle, dict):
            raise _Unread(SCHEMA_UNRECOGNISED)
        checks.append((_path(handle.get("assetKey")), _identifier(handle.get("name"))))
    return _RawRun(
        run_id=_identifier(value.get("runId"), MAX_RUN_ID_CHARS),
        status=status,
        started_at=_time(value.get("startTime")),
        ended_at=_time(value.get("endTime")),
        assets=(
            None
            if value.get("assetSelection") is None
            else tuple(_path(asset) for asset in _list(value["assetSelection"]))
        ),
        checks=tuple(checks),
    )


def _read_runs(session: _Session, bound: int) -> list[_RawRun]:
    data = session.data(RUNS_QUERY, {"limit": bound})
    answer = data.get("runsOrError")
    if not isinstance(answer, dict):
        raise _Unread(SCHEMA_UNRECOGNISED)
    typename = answer.get("__typename")
    if typename in ("PythonError", "InvalidPipelineRunsFilterError"):
        raise _Unread(INSTANCE_ERROR)
    if typename != "Runs" or not isinstance(answer.get("results"), list):
        raise _Unread(SCHEMA_UNRECOGNISED)
    runs = [_raw_run(run) for run in answer["results"]]
    # An instance that answers more than it was asked for, or one run twice, is
    # not the Dagster the reader knows.
    if len(runs) > bound or len({run.run_id for run in runs}) != len(runs):
        raise _Unread(SCHEMA_UNRECOGNISED)
    return runs


_Check = tuple[tuple[str, ...], str]


def _read_checks(
    session: _Session, checks: Sequence[_Check], window: set[str], limit: int
) -> dict[tuple[str, _Check], tuple[str, bool | None]]:
    """The status each check's newest executions give it in each run of the
    window. Where one run holds several executions of a check (partitions),
    the first returned, which is the newest, is kept."""

    found: dict[tuple[str, _Check], tuple[str, bool | None]] = {}
    for start in range(0, len(checks), CHECKS_PER_REQUEST):
        batch = checks[start : start + CHECKS_PER_REQUEST]
        variables: dict[str, Any] = {"limit": limit}
        for i, (path, name) in enumerate(batch):
            variables[f"k{i}"] = {"path": list(path)}
            variables[f"c{i}"] = name
        data = session.data(checks_query(len(batch)), variables)
        for i, check in enumerate(batch):
            executions = data.get(f"e{i}")
            if not isinstance(executions, list) or len(executions) > limit:
                raise _Unread(SCHEMA_UNRECOGNISED)
            for execution in executions:
                if not isinstance(execution, dict):
                    raise _Unread(SCHEMA_UNRECOGNISED)
                run_id = _identifier(execution.get("runId"), MAX_RUN_ID_CHARS)
                status = execution.get("status")
                if status not in CHECK_STATUSES:
                    raise _Unread(SCHEMA_UNRECOGNISED)
                if "evaluation" not in execution:
                    raise _Unread(SCHEMA_UNRECOGNISED)
                evaluation = execution["evaluation"]
                if evaluation is not None and (
                    not isinstance(evaluation, dict)
                    or type(evaluation.get("success")) is not bool
                ):
                    raise _Unread(SCHEMA_UNRECOGNISED)
                if run_id in window:
                    found.setdefault(
                        (run_id, check),
                        (status, None if evaluation is None else evaluation["success"]),
                    )
    return found


def _union(answer: Any, expected: str) -> dict[str, Any]:
    """One union-typed answer, held to its expected branch."""

    if not isinstance(answer, dict):
        raise _Unread(SCHEMA_UNRECOGNISED)
    typename = answer.get("__typename")
    if typename in ("PythonError", "InvalidPipelineRunsFilterError"):
        raise _Unread(INSTANCE_ERROR)
    if typename != expected:
        raise _Unread(SCHEMA_UNRECOGNISED)
    return answer


def _commit_values(session: _Session) -> list[tuple[str, str]] | None:
    """Each (key, value) the commit tag keys hold that is a commit, in key
    precedence; ``None`` where they hold more values than one read asks about."""

    data = session.data(
        TAGS_QUERY, {"keys": list(COMMIT_TAG_KEYS), "limit": MAX_COMMIT_VALUES + 1}
    )
    answer = _union(data.get("runTagsOrError"), "RunTags")
    held: dict[str, list[str]] = {}
    total = 0
    for tag in _list(answer.get("tags")):
        if not isinstance(tag, dict):
            raise _Unread(SCHEMA_UNRECOGNISED)
        key = tag.get("key")
        values = tag.get("values")
        # An instance answering for a key it was not asked about is not the
        # Dagster the reader knows.
        if key not in COMMIT_TAG_KEYS or key in held or not isinstance(values, list):
            raise _Unread(SCHEMA_UNRECOGNISED)
        if not all(type(value) is str for value in values):
            raise _Unread(SCHEMA_UNRECOGNISED)
        total += len(values)
        # A value that is no commit is dropped here, unasked about and unkept.
        held[key] = [value for value in values if normalize_commit(value)]
    if total > MAX_COMMIT_VALUES:
        return None
    return [(key, value) for key in COMMIT_TAG_KEYS for value in held.get(key, [])]


def _read_commits(session: _Session, run_ids: Sequence[str]) -> dict[str, str] | None:
    """Each run's commit, by run id, from the first of :data:`COMMIT_TAG_KEYS`
    it carries; ``None`` where the keys hold too many values to ask about."""

    pairs = _commit_values(session)
    if pairs is None:
        return None
    window = set(run_ids)
    found: dict[str, dict[str, str]] = {}
    for start in range(0, len(pairs), COMMITS_PER_REQUEST):
        batch = pairs[start : start + COMMITS_PER_REQUEST]
        variables: dict[str, Any] = {"ids": list(run_ids), "limit": len(run_ids)}
        for i, (key, value) in enumerate(batch):
            variables[f"k{i}"] = key
            variables[f"v{i}"] = value
        data = session.data(tagged_runs_query(len(batch)), variables)
        for i, (key, value) in enumerate(batch):
            answer = _union(data.get(f"t{i}"), "RunIds")
            results = answer.get("results")
            if not isinstance(results, list) or len(results) > len(run_ids):
                raise _Unread(SCHEMA_UNRECOGNISED)
            for run_id in results:
                if _identifier(run_id) not in window:
                    raise _Unread(SCHEMA_UNRECOGNISED)
                found.setdefault(run_id, {})[key] = cast(str, normalize_commit(value))
    return {
        run_id: next(keys[key] for key in COMMIT_TAG_KEYS if key in keys)
        for run_id, keys in found.items()
    }


def _asset_key(path: tuple[str, ...]) -> str:
    return "/".join(path)


def read_dagster_runs(
    instance: OrchestrationInstance,
    *,
    runs: int = DEFAULT_RUNS,
    include_checks: bool = True,
    transport: Transport | None = None,
    environ: Mapping[str, str] | None = None,
    timeout: float = TIMEOUT_SECONDS,
) -> DagsterRead:
    """Read the newest ``runs`` runs of the instance ``orchestration.instance``
    names, and the checks they selected. Deadline monitoring sets
    ``include_checks=False`` to read run timings without check executions.

    ``runs`` past :data:`MAX_RUNS` is cut to it and the cut counted. Each run's
    commit is read from :data:`COMMIT_TAG_KEYS` alone. ``environ`` is
    where the token is read from (the process environment by default), and
    ``transport`` what sends each request (:func:`http_post` by default).
    """

    requested = _bound(runs)
    bound = min(requested, MAX_RUNS)
    cut = Count(requested - bound)

    def unread(code: str) -> DagsterRead:
        return DagsterRead(
            reason_code=code,
            runs=None,
            run_count=Count.unchecked(code),
            requested=requested,
            bound=bound,
            cut=cut,
            checks_read=Count.unchecked(code),
            checks_cut=Count.unchecked(code),
            commits_read=Count.unchecked(code),
        )

    if instance.url is None:
        return unread(UNCONFIGURED)
    token: str | None = None
    if instance.token_env is not None:
        token = (os.environ if environ is None else environ).get(instance.token_env)
        if not token:
            return unread(TOKEN_MISSING)
    session = _Session(instance.url, token, transport or http_post, timeout)

    try:
        raw = _read_runs(session, bound)
        selected: list[_Check] = sorted({check for run in raw for check in run.checks})
        asked = selected[:MAX_CHECKS] if include_checks else []
        statuses = (
            _read_checks(session, asked, {run.run_id for run in raw}, len(raw))
            if asked
            else {}
        )
    except _Unread as unreadable:
        return unread(unreadable.code)

    # The commit read stands apart: one that fails leaves the runs read.
    commits: dict[str, str] = {}
    commits_read = Count(0)
    if raw:
        try:
            read = _read_commits(session, [run.run_id for run in raw])
        except _Unread as unreadable:
            commits_read = Count.unchecked(unreadable.code)
        else:
            if read is None:
                commits_read = Count.unchecked(COMMIT_VALUES_CUT)
            else:
                commits = read
                commits_read = Count(len(commits))

    asked_set = set(asked)
    read_runs = tuple(
        DagsterRun(
            run_id=run.run_id,
            status=run.status,
            started_at=run.started_at,
            ended_at=run.ended_at,
            asset_keys=(
                None
                if run.assets is None
                else tuple(_asset_key(path) for path in run.assets)
            ),
            checks=tuple(
                CheckOutcome(
                    asset_key=_asset_key(check[0]),
                    check=check[1],
                    status=statuses.get((run.run_id, check), (None, None))[0],
                    success=statuses.get((run.run_id, check), (None, None))[1],
                    read=check in asked_set,
                )
                for check in run.checks
            ),
            commit=commits.get(run.run_id),
        )
        for run in raw
    )
    return DagsterRead(
        reason_code=None,
        runs=read_runs,
        run_count=Count(len(read_runs)),
        requested=requested,
        bound=bound,
        cut=cut,
        checks_read=Count(len(asked)),
        checks_cut=Count(len(selected) - len(asked)),
        commits_read=commits_read,
    )
