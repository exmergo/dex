"""The Dagster GraphQL run-history reader (#1731), offline.

A scripted Dagster answers each query the reader sends, a real local HTTP server
records the headers it receives, and a closed port stands in for a stopped
instance. The reader is held to the fixture's real Dagster instance in
``tests/orchestration/test_dagster_reader.py``.

Each guarantee is a pair: a case built to break it, which must fail, and a case
built to hold it, which must pass.
"""

from __future__ import annotations

import json
import re
import socket
import threading
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from exmergo_dex_core.config import OrchestrationInstance
from exmergo_dex_core.maintain import dagster_runs as reader
from exmergo_dex_core.maintain.dagster_runs import (
    FIELD_ALLOWLIST,
    QueryNotAllowedError,
    TransportUnreachable,
    check_query,
    query_fields,
    read_dagster_runs,
    shipped_queries,
)
from exmergo_dex_core.readings import Count

URL = "http://dagster.test/graphql"
TOKEN_ENV = "DEX_TEST_DAGSTER_TOKEN"  # noqa: S105 (a variable name)
#: Shaped like a Dagster+ user token, so a leak would be found by its text.
TOKEN = "user:0123456789abcdef0123456789abcdef"  # noqa: S105 (a stand-in)

START = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)

#: Text a hostile or chatty instance puts where the reader must never look.
SECRET = "SELECT card_number FROM customers"  # noqa: S105 (a stand-in)


def _run(
    run_id: str,
    *,
    status: str = "SUCCESS",
    start: float | None = None,
    end: float | None = None,
    assets: Sequence[Sequence[str]] = (("shop", "orders"),),
    checks: Sequence[tuple[Sequence[str], str]] = (),
) -> dict[str, Any]:
    return {
        "runId": run_id,
        "status": status,
        "startTime": START.timestamp() if start is None else start,
        "endTime": end,
        "assetSelection": [{"path": list(path)} for path in assets],
        "assetChecks": [
            {"name": name, "assetKey": {"path": list(path)}} for path, name in checks
        ],
    }


_CHECK_FIELD = re.compile(
    r"(e\d+): assetCheckExecutions\(assetKey: \$(k\d+), checkName: \$(c\d+)"
)
_TAGGED_FIELD = re.compile(r"(t\d+): runIdsOrError\(.*?key: \$(k\d+), value: \$(v\d+)")


class FakeDagster:
    """Answers the reader's queries from scripted runs and check executions, and
    records every request it was sent."""

    def __init__(
        self,
        runs: Sequence[Mapping[str, Any]] = (),
        executions: Mapping[tuple[tuple[str, ...], str], list[dict]] | None = None,
        *,
        status: int = 200,
        body: bytes | None = None,
        runs_payload: Mapping[str, Any] | None = None,
        ignore_limit: bool = False,
        tags: Mapping[str, Mapping[str, str]] | None = None,
        tags_payload: Mapping[str, Any] | None = None,
    ) -> None:
        self.runs = list(runs)
        #: Every tag each run carries, named and unnamed, as an instance holds them.
        self.tags = {run: dict(held) for run, held in (tags or {}).items()}
        self.tags_payload = tags_payload
        self.executions = dict(executions or {})
        self.status = status
        self.body = body
        self.runs_payload = runs_payload
        self.ignore_limit = ignore_limit
        self.sent: list[dict[str, Any]] = []

    @property
    def queries(self) -> list[str]:
        return [request["body"]["query"] for request in self.sent]

    def answer(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        query, variables = payload["query"], payload.get("variables") or {}
        if "runTagsOrError" in query:
            if self.tags_payload is not None:
                return {"data": {"runTagsOrError": self.tags_payload}}
            # Dagster's answer: the distinct values of the keys asked for, across
            # every run, ordered by key and value and cut at the limit.
            pairs = sorted(
                {
                    (key, value)
                    for held in self.tags.values()
                    for key, value in held.items()
                    if key in variables["keys"]
                }
            )[: variables["limit"]]
            grouped: dict[str, list[str]] = {}
            for key, value in pairs:
                grouped.setdefault(key, []).append(value)
            tags = [{"key": k, "values": v} for k, v in grouped.items()]
            return {"data": {"runTagsOrError": {"__typename": "RunTags", "tags": tags}}}
        if "runIdsOrError" in query:
            data = {}
            for alias, key, value in _TAGGED_FIELD.findall(query):
                wanted = (variables[key], variables[value])
                found = [
                    run
                    for run in variables["ids"]
                    if self.tags.get(run, {}).get(wanted[0]) == wanted[1]
                ]
                data[alias] = {"__typename": "RunIds", "results": found}
            return {"data": data}
        if "runsOrError" in query:
            if self.runs_payload is not None:
                return {"data": {"runsOrError": self.runs_payload}}
            limit = variables["limit"]
            results = self.runs if self.ignore_limit else self.runs[:limit]
            return {"data": {"runsOrError": {"__typename": "Runs", "results": results}}}
        data = {}
        for alias, key, check in _CHECK_FIELD.findall(query):
            path = tuple(variables[key]["path"])
            found = self.executions.get((path, variables[check]), [])
            data[alias] = [
                {
                    "evaluation": {"success": row["status"] == "SUCCEEDED"}
                    if row.get("status") in ("FAILED", "SUCCEEDED")
                    else None,
                    **row,
                }
                if isinstance(row, dict)
                else row
                for row in found[: variables["limit"]]
            ]
        return {"data": data}

    def __call__(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> tuple[int, bytes]:
        payload = json.loads(body)
        self.sent.append({"url": url, "body": payload, "headers": dict(headers)})
        if self.body is not None or self.status != 200:
            return self.status, self.body or b""
        return 200, json.dumps(self.answer(payload)).encode()


def _instance(url: str | None = URL, token_env: str | None = None):
    return OrchestrationInstance(url=url, token_env=token_env)


def _read(fake: FakeDagster, **kwargs: Any) -> reader.DagsterRead:
    environ = kwargs.pop("environ", {})
    instance = kwargs.pop("instance", _instance())
    return read_dagster_runs(instance, transport=fake, environ=environ, **kwargs)


def _closed_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture
def serve():
    """Start a real HTTP server on localhost that answers as the given
    ``FakeDagster`` does and records the headers of each request:
    ``serve(fake)`` returns its URL and the headers seen."""

    servers: list[ThreadingHTTPServer] = []

    def _serve(fake: FakeDagster) -> tuple[str, list[dict[str, str]]]:
        seen: list[dict[str, str]] = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                seen.append({k.lower(): v for k, v in self.headers.items()})
                length = int(self.headers["Content-Length"])
                payload = json.loads(self.rfile.read(length))
                body = json.dumps(fake.answer(payload)).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args: Any) -> None:
                pass

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=httpd.serve_forever, daemon=True).start()
        servers.append(httpd)
        return f"http://127.0.0.1:{httpd.server_address[1]}/graphql", seen

    yield _serve
    for httpd in servers:
        httpd.shutdown()
        httpd.server_close()


@pytest.fixture
def server(serve):
    """A served instance holding one run."""

    return serve(FakeDagster([_run("r1")]))


def _everything(read: reader.DagsterRead) -> str:
    """Every rendering of a read a caller could print or log."""

    return json.dumps(read.to_json()) + repr(read) + str(read)


# --- 1. a read returns the runs the instance holds ---------------------------------


def test_a_read_returns_each_run_with_its_named_fields_only():
    fake = FakeDagster(
        [
            _run(
                "r2",
                status="FAILURE",
                start=START.timestamp() + 60,
                end=START.timestamp() + 90,
                checks=[(("stg_orders",), "not_null_stg_orders_id")],
            ),
            _run("r1", assets=[("shop", "orders"), ("stg_orders",)]),
        ],
        {
            (("stg_orders",), "not_null_stg_orders_id"): [
                {"runId": "r2", "status": "FAILED"},
                {"runId": "older", "status": "SUCCEEDED"},
            ]
        },
    )
    read = _read(fake)

    assert read.reason_code is None
    assert read.run_count == Count(2)
    assert [run.run_id for run in read.runs] == ["r2", "r1"]
    newest, oldest = read.runs
    assert newest.status == "FAILURE"
    assert newest.started_at == datetime(2026, 12, 1, 6, 1, tzinfo=UTC)
    assert newest.ended_at == datetime(2026, 12, 1, 6, 1, 30, tzinfo=UTC)
    assert newest.asset_keys == ("shop/orders",)
    assert [(c.asset_key, c.check, c.status, c.read) for c in newest.checks] == [
        ("stg_orders", "not_null_stg_orders_id", "FAILED", True)
    ]
    assert oldest.ended_at is None
    assert oldest.asset_keys == ("shop/orders", "stg_orders")
    assert oldest.checks == ()
    assert read.checks_read == Count(1)

    rendered = read.to_json()
    assert rendered["source"] == "dagster"
    assert rendered["run_count"] == 2
    assert rendered["runs"][0] == {
        "run_id": "r2",
        "status": "FAILURE",
        "started_at": "2026-12-01T06:01:00+00:00",
        "ended_at": "2026-12-01T06:01:30+00:00",
        "asset_keys": ["shop/orders"],
        "checks": [
            {
                "asset_key": "stg_orders",
                "check": "not_null_stg_orders_id",
                "status": "FAILED",
            }
        ],
        "commit": None,
    }


def test_a_selected_check_with_no_execution_in_the_window_has_no_status():
    fake = FakeDagster([_run("r1", checks=[(("stg_orders",), "unique_id")])])
    (run,) = _read(fake).runs
    assert [(c.status, c.read) for c in run.checks] == [(None, True)]


def test_executions_of_runs_outside_the_window_are_not_attributed():
    fake = FakeDagster(
        [_run("r1", checks=[(("a",), "c")])],
        {(("a",), "c"): [{"runId": "elsewhere", "status": "FAILED"}]},
    )
    (run,) = _read(fake).runs
    assert run.checks[0].status is None


# --- 2. unreachable is a reason, never an empty history ----------------------------


def test_a_stopped_instance_reads_as_unreachable_never_as_zero():
    # Built to break it: nothing listens on the port, through the real transport.
    url = f"http://127.0.0.1:{_closed_port()}/graphql"
    read = read_dagster_runs(_instance(url), environ={}, timeout=5.0)

    assert read.reason_code == "unreachable"
    assert read.run_count.to_json() == {
        "status": "unchecked",
        "reason_code": "unreachable",
    }
    assert read.run_count != Count(0)
    assert read.runs is None
    assert read.to_json()["runs"] is None
    assert read.checks_read == Count.unchecked("unreachable")


def test_a_reachable_instance_with_no_runs_counts_zero(serve):
    # Built to hold it: the same transport, an instance that answers.
    url, seen = serve(FakeDagster([]))
    read = read_dagster_runs(_instance(url), environ={}, timeout=5.0)
    assert len(seen) == 1
    assert read.reason_code is None
    assert read.run_count == Count(0)
    assert read.run_count.to_json() == 0
    assert read.runs == ()


def test_a_reachable_real_server_reads_its_runs(server):
    url, _ = server
    read = read_dagster_runs(_instance(url), environ={}, timeout=5.0)
    assert read.run_count == Count(1)
    assert [run.run_id for run in read.runs] == ["r1"]


def test_an_unconfigured_instance_sends_nothing_and_reads_nothing():
    fake = FakeDagster([_run("r1")])
    read = _read(fake, instance=_instance(url=None))
    assert fake.sent == []
    assert read.reason_code == "instance_unconfigured"
    assert read.run_count == Count.unchecked("instance_unconfigured")


@pytest.mark.parametrize(
    ("status", "body", "code"),
    [
        (401, b"", "token_refused"),
        (403, b"", "token_refused"),
        (502, b"", "unreachable"),
        (503, b"", "unreachable"),
        (404, b"", "schema_unrecognised"),
        (302, b"", "schema_unrecognised"),
        (200, b"<html>not graphql</html>", "schema_unrecognised"),
        (200, b"[]", "schema_unrecognised"),
        (200, b'{"data": null}', "schema_unrecognised"),
        (
            200,
            json.dumps(
                {"errors": [{"message": f'Cannot query field "runId": {SECRET}'}]}
            ).encode(),
            "schema_unrecognised",
        ),
    ],
)
def test_every_failed_answer_is_a_reason_code_and_never_quoted(status, body, code):
    read = _read(FakeDagster([_run("r1")], status=status, body=body))
    assert read.reason_code == code
    assert read.run_count == Count.unchecked(code)
    assert read.runs is None
    assert SECRET not in _everything(read)
    assert "html" not in _everything(read)


@pytest.mark.parametrize(
    ("payload", "code"),
    [
        (
            {"__typename": "PythonError", "message": SECRET, "stack": [SECRET]},
            "instance_error",
        ),
        ({"__typename": "InvalidPipelineRunsFilterError"}, "instance_error"),
        ({"__typename": "SomethingNew"}, "schema_unrecognised"),
        ({"__typename": "Runs"}, "schema_unrecognised"),
        ({"__typename": "Runs", "results": [{"runId": "r1"}]}, "schema_unrecognised"),
        (
            {"__typename": "Runs", "results": [_run("r1", status="EXPLODED")]},
            "schema_unrecognised",
        ),
        (
            {"__typename": "Runs", "results": [{**_run("r1"), "startTime": "noon"}]},
            "schema_unrecognised",
        ),
        (
            {"__typename": "Runs", "results": [{**_run("r1"), "runId": "x" * 300}]},
            "schema_unrecognised",
        ),
        (
            {"__typename": "Runs", "results": [_run("r1"), _run("r1")]},
            "schema_unrecognised",
        ),
    ],
)
def test_an_answer_outside_the_known_schema_refuses_the_whole_read(payload, code):
    read = _read(FakeDagster(runs_payload=payload))
    assert read.reason_code == code
    assert read.runs is None
    assert read.run_count == Count.unchecked(code)
    assert SECRET not in _everything(read)


def test_a_check_answer_outside_the_schema_refuses_the_whole_read():
    fake = FakeDagster(
        [_run("r1", checks=[(("a",), "c")])],
        {(("a",), "c"): [{"runId": "r1", "status": "MAYBE"}]},
    )
    read = _read(fake)
    assert read.reason_code == "schema_unrecognised"
    assert read.runs is None


def test_a_null_asset_selection_is_every_asset_of_the_job_not_none():
    # Dagster's null selection means the run's whole job; an empty one, none.
    fake = FakeDagster(
        [
            {**_run("r2"), "assetSelection": None, "assetChecks": None},
            {**_run("r1"), "assetSelection": [], "assetChecks": []},
        ]
    )
    every, none = _read(fake).runs
    assert every.asset_keys is None
    assert every.to_json()["asset_keys"] is None
    assert none.asset_keys == ()
    assert none.to_json()["asset_keys"] == []
    assert every.checks == none.checks == ()


# --- 3. the token is sent and never shown ------------------------------------------


def test_a_token_from_token_env_is_sent_as_dagster_plus_expects(server):
    url, seen = server
    read = read_dagster_runs(
        _instance(url, TOKEN_ENV), environ={TOKEN_ENV: TOKEN}, timeout=5.0
    )
    assert read.reason_code is None
    assert seen, "the server saw no request"
    assert all(headers["dagster-cloud-api-token"] == TOKEN for headers in seen)
    # Built to break it: the token is in hand, and appears in no rendering.
    assert TOKEN not in _everything(read)


def test_an_unset_token_env_sends_no_token(server):
    url, seen = server
    read = read_dagster_runs(_instance(url), environ={TOKEN_ENV: TOKEN}, timeout=5.0)
    assert read.reason_code is None
    assert seen
    for headers in seen:
        assert "dagster-cloud-api-token" not in headers
        assert "authorization" not in headers
        assert TOKEN not in json.dumps(headers)


def test_a_token_env_naming_an_empty_variable_sends_nothing():
    fake = FakeDagster([_run("r1")])
    for environ in ({}, {TOKEN_ENV: ""}):
        read = _read(fake, instance=_instance(token_env=TOKEN_ENV), environ=environ)
        assert read.reason_code == "token_missing"
        assert read.run_count == Count.unchecked("token_missing")
    assert fake.sent == []


def test_a_transport_failure_quoting_the_token_does_not_carry_it_out():
    def leaky(url, body, headers, timeout):
        raise TransportUnreachable(f"proxy refused {headers[reader.TOKEN_HEADER]}")

    read = read_dagster_runs(
        _instance(token_env=TOKEN_ENV), environ={TOKEN_ENV: TOKEN}, transport=leaky
    )
    assert read.reason_code == "unreachable"
    assert TOKEN not in _everything(read)


def test_a_refused_token_is_a_reason_and_the_token_stays_out():
    fake = FakeDagster(status=401, body=TOKEN.encode())
    read = _read(
        fake, instance=_instance(token_env=TOKEN_ENV), environ={TOKEN_ENV: TOKEN}
    )
    assert fake.sent[0]["headers"][reader.TOKEN_HEADER] == TOKEN
    assert read.reason_code == "token_refused"
    assert TOKEN not in _everything(read)


# --- 4. a read is bounded by a run count, and a cut is counted ---------------------


def test_asking_for_more_runs_than_the_bound_is_cut_and_counted():
    fake = FakeDagster([_run(f"r{i}") for i in range(3)])
    read = _read(fake, runs=reader.MAX_RUNS + 5)
    # Built to break it: the reader asked the instance for the bound, not more.
    assert fake.sent[0]["body"]["variables"]["limit"] == reader.MAX_RUNS
    assert read.requested == reader.MAX_RUNS + 5
    assert read.bound == reader.MAX_RUNS
    assert read.cut == Count(5)
    assert read.to_json()["cut"] == 5


def test_asking_within_the_bound_is_not_cut():
    fake = FakeDagster([_run(f"r{i}") for i in range(5)])
    read = _read(fake, runs=3)
    assert fake.sent[0]["body"]["variables"]["limit"] == 3
    assert read.bound == 3
    assert read.cut == Count(0)
    assert read.run_count == Count(3)


def test_the_default_read_is_the_default_run_count():
    fake = FakeDagster([_run("r1")])
    read = _read(fake)
    assert fake.sent[0]["body"]["variables"]["limit"] == reader.DEFAULT_RUNS
    assert read.cut == Count(0)


def test_a_cut_is_counted_even_when_the_read_fails():
    read = _read(FakeDagster(status=503), runs=reader.MAX_RUNS + 1)
    assert read.reason_code == "unreachable"
    assert read.cut == Count(1)


def test_an_instance_answering_more_runs_than_asked_is_refused():
    fake = FakeDagster([_run(f"r{i}") for i in range(5)], ignore_limit=True)
    read = _read(fake, runs=2)
    assert read.reason_code == "schema_unrecognised"
    assert read.runs is None


@pytest.mark.parametrize("runs", [0, -1, True, 2.0, "20", None])
def test_a_run_count_is_a_positive_int(runs):
    with pytest.raises((TypeError, ValueError)):
        _read(FakeDagster(), runs=runs)


def test_check_executions_are_read_in_bounded_batches_and_a_cut_is_counted(
    monkeypatch,
):
    monkeypatch.setattr(reader, "MAX_CHECKS", 3)
    monkeypatch.setattr(reader, "CHECKS_PER_REQUEST", 2)
    checks = [(("a",), f"c{i}") for i in range(4)]
    fake = FakeDagster(
        [_run("r1", checks=checks)],
        {(("a",), f"c{i}"): [{"runId": "r1", "status": "SUCCEEDED"}] for i in range(4)},
    )
    read = _read(fake, runs=1)

    check_requests = [q for q in fake.queries if "assetCheckExecutions" in q]
    assert len(check_requests) == 2
    assert all(q.count("assetCheckExecutions(") <= 2 for q in check_requests)
    assert read.checks_read == Count(3)
    assert read.checks_cut == Count(1)
    (run,) = read.runs
    assert [(c.check, c.status, c.read) for c in run.checks] == [
        ("c0", "SUCCEEDED", True),
        ("c1", "SUCCEEDED", True),
        ("c2", "SUCCEEDED", True),
        ("c3", None, False),
    ]
    for request in fake.sent:
        if "assetCheckExecutions" in request["body"]["query"]:
            assert request["body"]["variables"]["limit"] == 1


def test_a_run_with_no_checks_sends_no_check_query():
    fake = FakeDagster([_run("r1")])
    read = _read(fake)
    # The runs, then the commit tags: no check query.
    assert not any("assetCheckExecutions" in q for q in fake.queries)
    assert read.checks_read == Count(0)
    assert read.checks_cut == Count(0)


# --- 5. every query the reader sends names only allowlisted fields -----------------


def _inspect(sent: Sequence[str]) -> None:
    """Fail on any query naming a field outside the allowlist."""

    for query in sent:
        outside = query_fields(query) - FIELD_ALLOWLIST
        assert not outside, f"fields outside the allowlist: {sorted(outside)}"


def test_every_query_the_reader_sends_is_inside_the_allowlist():
    # Built to hold it: a read that exercises all four queries.
    fake = FakeDagster(
        [_run("r1", checks=[(("a",), "c")])],
        {(("a",), "c"): [{"runId": "r1", "status": "SUCCEEDED"}]},
        tags={"r1": {"dex/git-sha": "0123abcd"}},
    )
    _read(fake)
    assert len(fake.queries) == 4
    _inspect(fake.queries)
    _inspect(shipped_queries())
    for query in shipped_queries():
        check_query(query)


@pytest.mark.parametrize(
    "query",
    [
        # Built to break it: each asks for something the reader must never read.
        "query { runsOrError { ... on PythonError { message stack } } }",
        "query { runsOrError { ... on Runs { results { runId runConfigYaml } } } }",
        "query { runsOrError { ... on Runs { results { runId tags { key value } } } }"
        " }",
        "query { runsOrError { ... on Runs { results { runId: tags { key } } } } }",
        'query { logsForRun(runId: "x") { __typename } }',
        'query { assetCheckExecutions(assetKey: {path: ["a"]}, checkName: "c",'
        " limit: 1) { runId evaluation { description } } }",
    ],
)
def test_a_query_naming_a_field_outside_the_allowlist_fails_inspection(query):
    with pytest.raises(AssertionError, match="outside the allowlist"):
        _inspect([query])
    with pytest.raises(QueryNotAllowedError):
        check_query(query)


@pytest.mark.parametrize(
    "query",
    [
        "mutation { launchRun(executionParams: {}) { __typename } }",
        'subscription { pipelineRunLogs(runId: "x") { __typename } }',
        "query { runsOrError { ...Hidden } }"
        " fragment Hidden on Runs { results { runId } }",
        "query { runsOrError @include(if: true) { __typename } }",
        "query { runsOrError { __typename } } query Two { runsOrError { __typename } }",
        "query { runsOrError { __typename }",
        "query { runsOrError { } }",
        "query { runsOrError { __typename } } ~",
    ],
)
def test_anything_but_one_plain_query_is_refused(query):
    with pytest.raises(QueryNotAllowedError):
        check_query(query)


def test_the_inspection_reads_through_aliases_arguments_and_comments():
    query = (
        'query Q($limit: Int!, $c: String! = "}{ message") {\n'
        "  # stack { message }\n"
        "  runs: runsOrError(limit: $limit, filter: {statuses: [SUCCESS]}) {\n"
        "    message: __typename\n"
        "    ... on Runs { results { runId } }\n"
        "  }\n"
        "}"
    )
    assert query_fields(query) == {
        ("runsOrError",),
        ("runsOrError", "__typename"),
        ("runsOrError", "results"),
        ("runsOrError", "results", "runId"),
    }
    check_query(query)


def test_a_tampered_shipped_query_is_refused_before_anything_is_sent(monkeypatch):
    monkeypatch.setattr(
        reader,
        "RUNS_QUERY",
        reader.RUNS_QUERY.replace("runId", "runId tags { key value }", 1),
    )
    fake = FakeDagster([_run("r1")])
    with pytest.raises(QueryNotAllowedError, match="tags"):
        _read(fake)
    assert fake.sent == []


# --- commits: two named tag keys, and nothing else (#1732) ------------------------

SHA = "0123456789abcdef0123456789abcdef01234567"
OTHER_SHA = "fedcba9876543210fedcba9876543210fedcba98"
#: A value no output may hold: it sits in a tag the reader never names.
TAG_SECRET = "postgres://admin:hunter2@db.internal/prod"  # noqa: S105 (a stand-in)


def test_a_run_tagged_with_a_git_sha_carries_its_commit_and_one_without_none():
    fake = FakeDagster(
        [_run("r2"), _run("r1")],
        tags={"r2": {"dex/git-sha": SHA}, "r1": {"dagster/job": "nightly"}},
    )
    read = _read(fake)
    commits = {run.run_id: run.commit for run in read.runs}
    assert commits == {"r2": SHA, "r1": None}
    assert read.commits_read == Count(1)
    assert read.to_json()["runs"][0]["commit"] == SHA


def test_the_dagster_plus_key_is_read_and_wins_over_the_component_stamp():
    fake = FakeDagster(
        [_run("r2"), _run("r1")],
        tags={
            "r2": {"dagster/git-sha": OTHER_SHA, "dex/git-sha": SHA},
            "r1": {"dagster/git-sha": SHA.upper()},
        },
    )
    commits = {run.run_id: run.commit for run in _read(fake).runs}
    # Dagster+ records the deployed commit; a commit is lowercased.
    assert commits == {"r2": OTHER_SHA, "r1": SHA}


def test_only_the_two_named_keys_are_asked_for_and_no_other_tag_leaves_a_trace():
    # Built to break it: the run carries a sentinel under a key nobody named.
    fake = FakeDagster(
        [_run("r1")],
        tags={"r1": {"dex/git-sha": SHA, "dagster/run-config-secret": TAG_SECRET}},
    )
    read = _read(fake)
    # Built to hold it: the named tag is read; the other is nowhere.
    assert read.runs[0].commit == SHA
    asked = [
        r["body"]["variables"]["keys"]
        for r in fake.sent
        if "runTagsOrError" in r["body"]["query"]
    ]
    assert asked == [["dagster/git-sha", "dex/git-sha"]]
    assert TAG_SECRET not in json.dumps(read.to_json()) + repr(read)
    # No query names a run's tags field, which returns every tag.
    for query in fake.queries:
        assert ("runsOrError", "results", "tags") not in query_fields(query)


def test_a_named_tag_that_is_not_a_commit_is_dropped_without_a_trace():
    fake = FakeDagster(
        [_run("r1")], tags={"r1": {"dex/git-sha": "main; " + TAG_SECRET}}
    )
    read = _read(fake)
    assert read.runs[0].commit is None
    assert read.commits_read == Count(0)
    assert TAG_SECRET not in json.dumps(read.to_json()) + repr(read)
    # A value that is no commit is never asked about either.
    assert not any("runIdsOrError" in q for q in fake.queries)


def test_more_commit_values_than_the_bound_leave_commits_unchecked_not_partial(
    monkeypatch,
):
    monkeypatch.setattr(reader, "MAX_COMMIT_VALUES", 2)
    shas = [f"{i:040x}" for i in range(1, 4)]
    fake = FakeDagster(
        [_run("r1")],
        tags={f"old{i}": {"dex/git-sha": sha} for i, sha in enumerate(shas)}
        | {"r1": {"dex/git-sha": shas[0]}},
    )
    read = _read(fake)
    assert read.reason_code is None
    assert read.run_count == Count(1)
    assert read.commits_read == Count.unchecked("commit_values_cut")
    assert read.runs[0].commit is None


def test_commit_values_are_asked_about_in_batches(monkeypatch):
    monkeypatch.setattr(reader, "COMMITS_PER_REQUEST", 2)
    shas = [f"{i:040x}" for i in range(1, 6)]
    fake = FakeDagster(
        [_run(f"r{i}") for i in range(5)],
        tags={f"r{i}": {"dex/git-sha": sha} for i, sha in enumerate(shas)},
    )
    read = _read(fake)
    assert {run.run_id: run.commit for run in read.runs} == {
        f"r{i}": sha for i, sha in enumerate(shas)
    }
    assert read.commits_read == Count(5)
    assert sum("runIdsOrError" in q for q in fake.queries) == 3


@pytest.mark.parametrize(
    "tags_payload",
    [
        {"__typename": "PythonError"},
        {"__typename": "RunTags", "tags": [{"key": "dex/git-sha"}]},
        {"__typename": "RunTags", "tags": [{"key": "other", "values": [SHA]}]},
    ],
)
def test_a_commit_read_that_fails_leaves_the_runs_and_unchecks_the_commits(
    tags_payload,
):
    fake = FakeDagster(
        [_run("r1")], tags={"r1": {"dex/git-sha": SHA}}, tags_payload=tags_payload
    )
    read = _read(fake)
    assert read.reason_code is None
    assert read.run_count == Count(1)
    assert read.runs[0].commit is None
    assert read.commits_read.measured is False
    assert read.commits_read.reason_code in {"instance_error", "schema_unrecognised"}


@pytest.mark.parametrize("malformed", [{"runId": "r1"}, ["r1"], 7])
def test_a_tagged_run_id_of_the_wrong_shape_unchecks_only_the_commits(malformed):
    class Malformed(FakeDagster):
        def answer(self, payload: Mapping[str, Any]) -> dict[str, Any]:
            answer = super().answer(payload)
            if "runIdsOrError" in payload["query"]:
                for field in answer["data"].values():
                    field["results"] = [malformed]
            return answer

    fake = Malformed([_run("r1")], tags={"r1": {"dex/git-sha": SHA}})
    read = _read(fake)
    assert read.reason_code is None
    assert read.run_count == Count(1)
    assert read.runs[0].commit is None
    assert read.commits_read.reason_code == "schema_unrecognised"


def test_an_instance_with_no_run_asks_no_commit_question():
    fake = FakeDagster([])
    read = _read(fake)
    assert read.commits_read == Count(0)
    assert fake.queries and all("runTagsOrError" not in q for q in fake.queries)


@pytest.mark.parametrize("evaluation", [{}, {"success": 1}, "failed"])
def test_invalid_evaluation_refuses_history(evaluation):
    check = (("a",), "c")
    fake = FakeDagster(
        [_run("r1", checks=[check])],
        {check: [{"runId": "r1", "status": "FAILED", "evaluation": evaluation}]},
    )
    assert _read(fake).reason_code == "schema_unrecognised"


def test_deadline_read_needs_no_check_executions():
    fake = FakeDagster([_run("r1", checks=[(("a",), "c")])])
    read = _read(fake, include_checks=False)
    assert read.runs[0].run_id == "r1"
    assert not read.runs[0].checks[0].read
    assert not any("assetCheckExecutions" in query for query in fake.queries)
