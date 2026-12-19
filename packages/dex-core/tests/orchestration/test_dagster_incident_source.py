"""Dagster's run history as an incident source, against a real Dagster (#1732).

The harness materializes the ``scheduled`` fixture (the Dex component) twice on an
instance that keeps its history, with ``DAGSTER_CLOUD_GIT_SHA`` set as Dagster+
sets it, then puts a sentinel in an unnamed tag of the first run. A served
``dagster-webserver`` is read back through the shipped queries, and the read is
turned into the fold's input with the component's own graph file. Opt-in with
``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.

Each acceptance is a pair: a case built to break the guarantee, which must fail,
and a case built to hold it, which must pass.
"""

from __future__ import annotations

import json
import os

import pytest

from exmergo_dex_core.config import OrchestrationInstance
from exmergo_dex_core.maintain.dagster_incidents import GRAPH_FILE, dagster_history
from exmergo_dex_core.maintain.dagster_runs import read_dagster_runs

from .fixture import DUPLICATED_KEY_TEST, requires_orchestration
from .harness import (
    load_definitions,
    materialize,
    persistent_instance,
    serve_instance,
)

pytestmark = requires_orchestration

#: Two runs: the second fails its unique test at ``warn``.
SELECTIONS = (["stg_orders"], ["stg_order_items"])

SHA = "0123456789abcdef0123456789abcdef01234567"
#: Text an unnamed tag carries that no read may return.
SECRET = "postgres://admin:hunter2@db.internal/prod"  # noqa: S105 (a stand-in)


@pytest.fixture(scope="module")
def history(built, tmp_path_factory):
    """The Dex component's fixture materialized twice with a commit to stamp,
    then served."""

    from exmergo_dex_core.dagster.component import CLOUD_GIT_SHA_ENV

    fixture = built("scheduled")
    held = os.environ.get(CLOUD_GIT_SHA_ENV)
    os.environ[CLOUD_GIT_SHA_ENV] = SHA
    try:
        definitions = load_definitions(fixture)
        home = tmp_path_factory.mktemp("dagster-home")
        with persistent_instance(home) as instance:
            made = [materialize(definitions, select, instance) for select in SELECTIONS]
            instance.add_run_tags(made[0].run_id, {"owner": SECRET})
            tags = {m.run_id: dict(instance.get_run_by_id(m.run_id).tags) for m in made}
    finally:
        if held is None:
            os.environ.pop(CLOUD_GIT_SHA_ENV, None)
        else:
            os.environ[CLOUD_GIT_SHA_ENV] = held
    with serve_instance(home) as served:
        yield fixture, served, made, tags


def _instance(url: str) -> OrchestrationInstance:
    return OrchestrationInstance(url=url)


def test_the_component_stamps_each_run_with_its_commit_and_restores_the_env(history):
    from exmergo_dex_core.dagster.component import (
        COMMIT_TAG,
        JOB_RUN_ID_ENV,
        ORCHESTRATOR_ENV,
    )

    _, _, made, tags = history
    assert [tags[m.run_id].get(COMMIT_TAG) for m in made] == [SHA, SHA]
    # What dbt was told of its run is the step's alone.
    assert ORCHESTRATOR_ENV not in os.environ
    assert JOB_RUN_ID_ENV not in os.environ


def test_the_read_carries_the_named_commit_and_no_unnamed_tag(history):
    _, served, made, tags = history
    # Built to break it: the instance holds the sentinel on the first run.
    assert tags[made[0].run_id]["owner"] == SECRET

    read = read_dagster_runs(_instance(served.url), runs=10, environ={})

    # Built to hold it: the named tag is read, the unnamed one is not.
    assert read.reason_code is None
    assert [run.commit for run in read.runs] == [SHA, SHA]
    assert SECRET not in json.dumps(read.to_json()) + repr(read)


def test_the_failing_check_is_its_dbt_test_failing_in_the_second_run(history):
    fixture, served, made, _ = history
    read = read_dagster_runs(_instance(served.url), runs=10, environ={})
    graph = json.loads((fixture.orchestration_dir / GRAPH_FILE).read_text("utf-8"))
    manifest_path = fixture.dbt_dir / "target" / "manifest.json"
    if not manifest_path.is_file():
        pytest.skip("the fixture's dbt build left no manifest in target/")
    manifest = json.loads(manifest_path.read_text("utf-8"))

    built = dagster_history(read.runs, manifest=manifest, claims={}, graph=graph)

    assert built.unmapped == 0 and built.ambiguous == 0
    failing = [
        o
        for o in built.observations
        if o.outcome == "bad" and o.test.split(".")[2] == DUPLICATED_KEY_TEST
    ]
    assert [o.run for o in failing] == [made[1].run_id]
    assert [ref.orchestrator_commit for ref in built.history.runs] == [SHA, SHA]


@pytest.mark.parametrize("broken", [True, False])
def test_failed_model_and_failed_test_have_distinct_outcomes(tmp_path, broken):
    from exmergo_dex_core.maintain.dagster_skips import explain_skips

    from .fixture import build
    from .harness import nodes_run, run_results

    fixture = build(tmp_path, "scheduled_error")
    model = fixture.dbt_dir / "models/staging/stg_order_items.sql"
    if broken:
        model.write_text(
            model.read_text().replace("unit_price", "unit_price, missing_field")
        )
    definitions = load_definitions(fixture)
    home = tmp_path / "home"
    home.mkdir()
    before = run_results(tmp_path)
    with persistent_instance(home) as instance:
        made = materialize(definitions, ["stg_order_items"], instance)
    statuses = nodes_run(tmp_path, before)
    uid = next(uid for uid in statuses if DUPLICATED_KEY_TEST in uid)
    assert statuses[uid] == ("skipped" if broken else "fail")
    assert ("stg_order_items" in made.materialized) is not broken
    with serve_instance(home) as served:
        read = read_dagster_runs(_instance(served.url), runs=10, environ={})
    assert read.reason_code is None
    [check] = [c for c in read.runs[0].checks if c.check == DUPLICATED_KEY_TEST]
    assert check.status == ("EXECUTION_FAILED" if broken else "FAILED")
    assert check.success is (None if broken else False)
    manifest = json.loads(next(tmp_path.rglob("manifest.json")).read_text())
    history = dagster_history(read.runs, manifest=manifest, claims={})
    [observation] = [o for o in history.observations if o.test == uid]
    assert observation.outcome == ("unobserved" if broken else "bad")
    findings = {}
    explain_skips(
        fixture.dbt_dir,
        fixture.orchestration_dir,
        manifest,
        read.runs,
        history.unevaluated,
        {uid},
        history.observations,
        findings,
        [],
    )
    if broken:
        assert findings[uid].data["caused_by"] == "stg_order_items"
        assert findings[uid].data["run"]["dagster_run_id"] == made.run_id
    else:
        assert not findings
