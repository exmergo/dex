"""The Dagster run-history reader against a real Dagster (#1731).

The harness materializes the clean fixture twice on an instance that keeps its
history, ``dagster-webserver`` serves that instance over GraphQL, and the reader
reads it back through ``orchestration.instance.url``. Opt-in with
``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.

Each acceptance is a pair: a case built to break the guarantee, which must fail,
and a case built to hold it, which must pass.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping

import pytest

from exmergo_dex_core.config import OrchestrationInstance
from exmergo_dex_core.maintain import dagster_runs as reader
from exmergo_dex_core.maintain.dagster_runs import (
    FIELD_ALLOWLIST,
    read_dagster_runs,
    shipped_queries,
)
from exmergo_dex_core.readings import Count

from .fixture import requires_orchestration
from .harness import (
    load_definitions,
    materialize,
    persistent_instance,
    serve_instance,
)

pytestmark = requires_orchestration

#: Two runs, in the order the harness makes them: the second fails its unique
#: test at ``warn`` (the demo's double-loaded batch), so its check reads FAILED.
SELECTIONS = (["stg_orders"], ["stg_order_items"])

TOKEN_ENV = "DEX_TEST_DAGSTER_TOKEN"  # noqa: S105 (a variable name)
TOKEN = "user:0123456789abcdef0123456789abcdef"  # noqa: S105 (a stand-in)


@pytest.fixture(scope="module")
def history(built, tmp_path_factory):
    """The clean fixture materialized twice on a kept instance, then served."""

    fixture = built("clean")
    definitions = load_definitions(fixture)
    home = tmp_path_factory.mktemp("dagster-home")
    with persistent_instance(home) as instance:
        made = [materialize(definitions, select, instance) for select in SELECTIONS]
    with serve_instance(home) as served:
        yield served, made


def _instance(url: str, token_env: str | None = None) -> OrchestrationInstance:
    return OrchestrationInstance(url=url, token_env=token_env)


def _recording(sent: list[str]):
    """The reader's own transport, recording each query it sends."""

    def transport(url: str, body: bytes, headers: Mapping[str, str], timeout: float):
        sent.append(json.loads(body)["query"])
        return reader.http_post(url, body, headers, timeout)

    return transport


# --- 1. a read returns the runs the harness made -----------------------------------


def test_a_read_returns_the_runs_the_harness_made(history):
    served, made = history
    read = read_dagster_runs(_instance(served.url), runs=10, environ={})

    assert read.reason_code is None
    assert read.run_count == Count(len(made))
    # Newest first: the reverse of the order the harness made them in.
    assert [run.run_id for run in read.runs] == [m.run_id for m in reversed(made)]
    for run, materialization in zip(read.runs, reversed(made), strict=True):
        assert run.status == ("SUCCESS" if materialization.success else "FAILURE")
        assert run.started_at is not None
        assert run.ended_at is not None
        assert run.started_at <= run.ended_at
        assert set(materialization.materialized) <= set(run.asset_keys)
        outcomes = {(c.asset_key, c.check): c.status for c in run.checks if c.read}
        for evaluation in materialization.checks:
            expected = "SUCCEEDED" if evaluation.passed else "FAILED"
            assert outcomes[(evaluation.asset, evaluation.check)] == expected
    # The harness's failing test reached the reader as a failed check.
    failed = [c for run in read.runs for c in run.checks if c.status == "FAILED"]
    assert failed, "the warn-severity unique test did not read as FAILED"


# --- 2. unreachable is a reason; an instance with no runs is zero ------------------


def test_a_stopped_instance_is_unreachable_and_an_empty_one_counts_zero(
    tmp_path,
):
    with serve_instance(tmp_path / "empty-home") as served:
        # Built to hold it: the instance answers, and holds no run.
        empty = read_dagster_runs(_instance(served.url), environ={})
        assert empty.reason_code is None
        assert empty.run_count == Count(0)
        assert empty.run_count.to_json() == 0
        served.stop()
        # Built to break it: the same URL, the instance stopped.
        stopped = read_dagster_runs(_instance(served.url), environ={}, timeout=5.0)
    assert stopped.run_count.to_json() == {
        "status": "unchecked",
        "reason_code": "unreachable",
    }
    assert stopped.runs is None


# --- 3. a token is sent and never shown ---------------------------------------------


def test_a_token_reaches_an_open_source_instance_and_stays_out_of_the_read(history):
    served, made = history
    read = read_dagster_runs(
        _instance(served.url, TOKEN_ENV), runs=10, environ={TOKEN_ENV: TOKEN}
    )
    # Open-source Dagster ignores the Dagster+ header: the read is the same.
    assert read.run_count == Count(len(made))
    assert TOKEN not in json.dumps(read.to_json()) + repr(read)


# --- 4. a read asking for more than the bound is cut and counted -------------------


def test_a_read_is_bounded_by_a_run_count_and_the_cut_is_counted(history):
    served, made = history
    one = read_dagster_runs(_instance(served.url), runs=1, environ={})
    assert [run.run_id for run in one.runs] == [made[-1].run_id]
    assert one.cut == Count(0)

    over = read_dagster_runs(
        _instance(served.url), runs=reader.MAX_RUNS + 7, environ={}
    )
    assert over.bound == reader.MAX_RUNS
    assert over.cut == Count(7)
    assert over.run_count == Count(len(made))


# --- 5. every query sent names only allowlisted fields, in Dagster's schema --------


def _schema():
    from dagster_graphql.schema import create_schema

    return create_schema().graphql_schema


def _paths(selections: Iterable, prefix: tuple[str, ...] = ()) -> set[tuple[str, ...]]:
    """Every field path a query names, read with graphql-core rather than the
    reader's own parser, so the two cannot share a blind spot."""

    from graphql import FieldNode, InlineFragmentNode

    found: set[tuple[str, ...]] = set()
    for node in selections:
        if isinstance(node, FieldNode):
            path = (*prefix, node.name.value)
            found.add(path)
            if node.selection_set is not None:
                found |= _paths(node.selection_set.selections, path)
        elif isinstance(node, InlineFragmentNode):
            found |= _paths(node.selection_set.selections, prefix)
        else:
            raise AssertionError(f"a fragment spread hides fields: {node}")
    return found


def _inspect(queries: Iterable[str]) -> None:
    """Fail on a query Dagster's schema refuses, that is not a query, or that
    names a field outside the allowlist."""

    from graphql import OperationDefinitionNode, OperationType, parse, validate

    schema = _schema()
    for text in queries:
        document = parse(text)
        errors = validate(schema, document)
        assert not errors, f"Dagster's schema refuses the query: {errors}"
        (operation,) = document.definitions
        assert isinstance(operation, OperationDefinitionNode)
        assert operation.operation is OperationType.QUERY
        outside = _paths(operation.selection_set.selections) - FIELD_ALLOWLIST
        assert not outside, f"fields outside the allowlist: {sorted(outside)}"


def test_every_query_the_reader_sends_is_allowlisted_and_in_the_schema(history):
    # Built to hold it: every query a real read sent, and every shipped query.
    served, _ = history
    sent: list[str] = []
    read = read_dagster_runs(
        _instance(served.url), runs=10, environ={}, transport=_recording(sent)
    )
    assert read.reason_code is None
    assert any("runsOrError" in q for q in sent)
    assert any("assetCheckExecutions" in q for q in sent)
    _inspect(sent)
    _inspect(shipped_queries())


@pytest.mark.parametrize(
    "extra",
    [
        "tags { key value }",
        "runConfigYaml",
        "stats { ... on PythonError { message stack } }",
    ],
)
def test_a_query_with_a_field_outside_the_allowlist_fails_the_inspection(extra):
    # Built to break it: a real field of Dagster's schema the reader must not read.
    query = reader.RUNS_QUERY.replace("runId", f"runId {extra}", 1)
    with pytest.raises(AssertionError, match="outside the allowlist"):
        _inspect([query])
