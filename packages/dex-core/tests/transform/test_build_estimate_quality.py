"""A build's ``estimate_quality`` answers for the whole build (#1099).

BigQuery's dry run is exact for each statement it prices, but a cold dev target
leaves some nodes unpriceable, and a ``--verify`` phase can fail to price
before the build has written what it reads. The total is then a floor, and the
envelope used to label it ``exact`` anyway, the omission disclosed only in a
warning sentence. ``cost.unpriced`` now names the gap by code (``build_nodes``,
``verification``), and ``cost.estimate_quality`` follows it: ``approximate``
for a partial total, ``unknown`` for a total of zero, ``exact`` only where every
node and every phase was priced. Covered on the ask, the over-ceiling refusal,
the finished build and the library's own result.
"""

# The imported fixture is requested by name in every test, which ruff reads
# as a redefinition.
# ruff: noqa: F811

from __future__ import annotations

import importlib
import json
from pathlib import Path

import pytest
from tests.dbt_artifacts import dex_target
from tests.transform.test_build import (
    _fake_runner_factory,
    _install_fake_pricing,
    _run,
    _write_elementary_artifacts,
    bigquery_project_dir,  # noqa: F401 -- a fixture, used by name
)

from exmergo_dex_core.envelope import EstimateQuality, Paradigm

_BUDGET = 100_000_000


def _price(monkeypatch, *, confirmed: bool, **kw):
    """A BigQuery build priced by a stubbed compile, the gate declaring the
    connector's ``exact`` as the real adapter's does."""

    defaults = {
        "estimate": 5_000_000.0,
        "per_node": {"stg_customers": 5_000_000.0},
        "ceiling": _BUDGET,
    }
    return _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        confirmed=confirmed,
        estimate_quality=EstimateQuality.EXACT,
        **{**defaults, **kw},
    )


def _build(tmp_path: Path, capsys, *flags: str, budget: int = _BUDGET):
    return _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            *flags,
            "--budget",
            str(budget),
        ],
        capsys,
    )


def _serve_successful_build(project: Path, monkeypatch) -> None:
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 10_485_760},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(dex_target(project) / "run_results.json", run_results),
    )


# --- fully priced ------------------------------------------------------------


def test_a_fully_priced_build_is_exact_on_the_ask_and_after_it_runs(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _price(monkeypatch, confirmed=False)
    _rc, ask = _build(tmp_path, capsys)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["estimate_quality"] == "exact"
    assert ask["cost"]["unpriced"] is None

    _price(monkeypatch, confirmed=True)
    _serve_successful_build(bigquery_project_dir, monkeypatch)
    rc, built = _build(tmp_path, capsys, "--confirm")
    assert rc == 0, built
    assert built["cost"]["estimate_quality"] == "exact"
    assert built["cost"]["unpriced"] is None


# --- nodes the dry run could not price (a cold dev target) -------------------


def test_a_cold_target_ask_names_its_unpriced_nodes_and_is_not_exact(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _price(
        monkeypatch,
        confirmed=False,
        excluded=("not_null_stg_customers_id", "unique_stg_customers_id"),
        notes=["2 node(s) could not be priced ... the total is a partial floor"],
    )
    _rc, ask = _build(tmp_path, capsys)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["estimate"] == 5_000_000.0
    assert ask["cost"]["estimate_quality"] == "approximate"
    assert ask["cost"]["unpriced"] == ["build_nodes"]
    # The explicit warning stays: the structured verdict adds to it.
    assert any("partial floor" in n for n in ask["data"]["notes"])
    # `data.unpriced` stays the Elementary record, and there is none here.
    assert "unpriced" not in ask["data"]


def test_a_cold_target_build_reports_the_same_floor_once_it_ran(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _price(monkeypatch, confirmed=True, excluded=("not_null_stg_customers_id",))
    _serve_successful_build(bigquery_project_dir, monkeypatch)
    rc, built = _build(tmp_path, capsys, "--confirm")
    assert rc == 0, built
    assert built["status"] == "ok"
    assert built["cost"]["estimate_quality"] == "approximate"
    assert built["cost"]["unpriced"] == ["build_nodes"]
    # Settlement is untouched: the ledger still books what dbt billed.
    ledger = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    assert json.loads(ledger[-1])["billed_bytes"] == 10_485_760


def test_an_over_ceiling_refusal_on_a_floor_says_so(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _price(
        monkeypatch,
        confirmed=True,
        estimate=7_000_000.0,
        per_node={"stg_customers": 7_000_000.0},
        ceiling=5_000_000,
        excluded=("not_null_stg_customers_id",),
    )
    _rc, refused = _build(tmp_path, capsys, "--confirm", budget=5_000_000)
    assert refused["status"] == "error"
    assert refused["reason"] == "guard"
    assert refused["cost"]["estimate_quality"] == "approximate"
    assert refused["cost"]["unpriced"] == ["build_nodes"]
    message = " ".join(refused["errors"])
    assert "the estimate is a floor" in message
    assert "build_nodes" in message


def test_a_build_whose_priced_total_is_zero_is_unknown(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The #1539 reproduction: every billed node was left out, so the total of
    zero bounds nothing and only the ceiling and the per-statement cap bind."""

    _price(
        monkeypatch,
        confirmed=False,
        estimate=0.0,
        per_node={},
        excluded=("stg_customers", "not_null_stg_customers_id"),
    )
    _rc, ask = _build(tmp_path, capsys)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["estimate"] == 0.0
    assert ask["cost"]["estimate_quality"] == "unknown"
    assert ask["cost"]["unpriced"] == ["build_nodes"]


def test_a_build_with_no_estimate_stays_unknown_and_names_nothing(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Pricing that produced no number keeps its own `unknown`: there is no
    total to call a floor."""

    _price(monkeypatch, confirmed=False, estimate=None, per_node={})
    _rc, ask = _build(tmp_path, capsys)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["estimate"] is None
    assert ask["cost"]["estimate_quality"] == "unknown"
    assert ask["cost"]["unpriced"] is None


@pytest.mark.parametrize("degraded", ["nodes_left_out", "pricing_raised"])
def test_a_finished_build_says_why_it_carries_no_estimate(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch, degraded: str
):
    """What the live Redshift build reads once it ran (#2007): a total of zero
    carries `build_nodes` and the warning that names the nodes it left out, and
    pricing that could not run gives its failure in a warning. Both stay
    `unknown`, and the build still runs and settles."""

    left_out = (
        "1 node(s) could not be priced and are excluded from the estimate: "
        "stg_customers; the total is a partial floor"
    )
    if degraded == "nodes_left_out":
        _price(
            monkeypatch,
            confirmed=True,
            estimate=0.0,
            per_node={},
            excluded=("stg_customers",),
            notes=[left_out],
        )
    else:
        _price(monkeypatch, confirmed=True)
        build_module = importlib.import_module("exmergo_dex_core.transform.build")

        def refused(*_args, **_kwargs):
            raise RuntimeError("the catalog read was refused")

        monkeypatch.setattr(build_module, "compile_estimate", refused)
    _serve_successful_build(bigquery_project_dir, monkeypatch)
    rc, built = _build(tmp_path, capsys, "--confirm")
    assert rc == 0, built
    assert built["status"] == "ok"
    assert built["cost"]["estimate_quality"] == "unknown"
    if degraded == "nodes_left_out":
        assert built["cost"]["estimate"] == 0.0
        assert built["cost"]["unpriced"] == ["build_nodes"]
        assert left_out in built["warnings"], built["warnings"]
    else:
        assert built["cost"]["estimate"] is None
        assert any(
            "could not price this build upfront (RuntimeError: the catalog read" in w
            for w in built["warnings"]
        ), built["warnings"]


# --- --verify phases priced before the build ---------------------------------


_PHASES = ("price_verification", "price_declared_facts", "price_join_contract")


@pytest.mark.parametrize("failing", [None, *_PHASES])
def test_an_unpriced_verification_phase_marks_the_estimate_a_floor(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch, failing
):
    _price(monkeypatch, confirmed=False)
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    verify_module = importlib.import_module("exmergo_dex_core.transform.verify")
    monkeypatch.setattr(
        build_module, "compiled_model_ids", lambda *a: {"model.dex_test.stg"}
    )
    for phase in _PHASES:
        result = (
            (0.0, [f"could not price {phase} upfront (NotFound)"])
            if phase == failing
            else (1_000.0, [])
        )
        monkeypatch.setattr(
            verify_module, phase, lambda *a, _result=result, **k: _result
        )
    _rc, ask = _build(tmp_path, capsys, "--verify")
    assert ask["status"] == "needs_confirmation"
    if failing is None:
        assert ask["cost"]["estimate_quality"] == "exact"
        assert ask["cost"]["unpriced"] is None
        return
    assert ask["cost"]["estimate_quality"] == "approximate"
    assert ask["cost"]["unpriced"] == ["verification"]
    assert any(failing in n for n in ask["data"]["notes"])


def test_unpriced_nodes_and_verification_together_name_both(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The cold first build of #1099: its tests and its verification are both
    left out, and the codes say so in that order."""

    _price(monkeypatch, confirmed=False, excluded=("unique_stg_customers_id",))
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    verify_module = importlib.import_module("exmergo_dex_core.transform.verify")
    monkeypatch.setattr(
        build_module, "compiled_model_ids", lambda *a: {"model.dex_test.stg"}
    )
    monkeypatch.setattr(
        verify_module,
        "price_verification",
        lambda *a, **k: (0.0, ["could not price this build's verification upfront"]),
    )
    monkeypatch.setattr(verify_module, "price_declared_facts", lambda *a, **k: (0, []))
    monkeypatch.setattr(verify_module, "price_join_contract", lambda *a, **k: (0, []))
    _rc, ask = _build(tmp_path, capsys, "--verify")
    assert ask["cost"]["unpriced"] == ["build_nodes", "verification"]
    assert ask["cost"]["estimate_quality"] == "approximate"


# --- beside the Elementary package's own unpriced work (#1309) ---------------


def test_build_gaps_compose_with_the_elementary_codes(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _price(
        monkeypatch,
        confirmed=False,
        estimate=7_000_000_000.0,
        per_node={"fct": 7_000_000_000.0},
        ceiling=10_000_000_000,
        excluded=("not_null_fct_id",),
    )
    _write_elementary_artifacts(bigquery_project_dir)
    _rc, ask = _build(tmp_path, capsys, budget=10_000_000_000)
    assert ask["status"] == "needs_confirmation"
    assert ask["cost"]["unpriced"] == [
        "build_nodes",
        "elementary_hooks",
        "elementary_monitoring_tests",
    ]
    assert ask["cost"]["estimate_quality"] == "approximate"
    # The record keeps its shape: the package's work, and only that.
    assert ask["data"]["unpriced"]["package"] == "elementary"
    assert ask["data"]["unpriced"]["work"] == [
        "elementary_hooks",
        "elementary_monitoring_tests",
    ]


def test_the_elementary_floor_alone_is_no_longer_exact(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """`cost.unpriced` already called this estimate a floor (#1309); its
    quality now agrees."""

    _price(
        monkeypatch,
        confirmed=False,
        estimate=7_000_000_000.0,
        per_node={"fct": 7_000_000_000.0},
        ceiling=10_000_000_000,
    )
    _write_elementary_artifacts(bigquery_project_dir)
    _rc, ask = _build(tmp_path, capsys, budget=10_000_000_000)
    assert ask["cost"]["unpriced"] == [
        "elementary_hooks",
        "elementary_monitoring_tests",
    ]
    assert ask["cost"]["estimate_quality"] == "approximate"


# --- the library's own result ------------------------------------------------


def test_the_library_reports_the_same_verdict(
    bigquery_project_dir: Path, tmp_path: Path, monkeypatch
):
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    _price(monkeypatch, confirmed=False, excluded=("not_null_stg_customers_id",))
    engine = DexEngine(
        repo_root=tmp_path, connector="bigquery", confirmed=False, budget=_BUDGET
    )
    with pytest.raises(ConfirmationRequiredError) as raised:
        engine.build(target="dev")
    for cost in (raised.value.cost, raised.value.request.cost):
        assert cost.estimate_quality is EstimateQuality.APPROXIMATE
        assert cost.unpriced == ["build_nodes"]

    _price(monkeypatch, confirmed=True, excluded=("not_null_stg_customers_id",))
    _serve_successful_build(bigquery_project_dir, monkeypatch)
    engine = DexEngine(
        repo_root=tmp_path, connector="bigquery", confirmed=True, budget=_BUDGET
    )
    result = engine.build(target="dev")
    assert result.cost.estimate_quality is EstimateQuality.APPROXIMATE
    assert result.cost.unpriced == ["build_nodes"]


# --- the real BigQuery adapter and the real compile pricing ------------------


def test_a_cold_bigquery_dev_target_through_the_real_dry_run(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """No stubbed pricing: the BigQuery adapter declares `exact`, its dry run
    prices the staging view, and the view's test, which reads the dev dataset
    the build has not created yet, fails its dry run as BigQuery's would."""

    pytest.importorskip("google.cloud.bigquery")
    import subprocess

    from fakes.bigquery import FakeBigQueryClient, FakeTable
    from google.api_core import exceptions as api_exceptions
    from google.cloud import bigquery

    from exmergo_dex_core import connect
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.transform import dev_target

    client = FakeBigQueryClient(
        project="dex-test",
        tables=[
            FakeTable(
                project="dex-test",
                dataset_id="raw",
                table_id="customers",
                schema=[bigquery.SchemaField("id", "INTEGER")],
                num_rows=5,
                num_bytes=500,
            )
        ],
    )
    client.dry_run_error = lambda sql: (
        api_exceptions.NotFound("Not found: Dataset dex-test:dbt_dev")
        if "dbt_dev" in sql
        else None
    )

    def opener(**kwargs):
        config = kwargs["config"]
        gate = connect.new_cost_gate(
            "bigquery",
            config,
            kwargs["store"],
            budget=kwargs.get("budget"),
            confirmed=kwargs.get("confirmed", False),
            command=kwargs.get("command"),
        )
        # What `get_adapter` stamps on every gate it builds: the connector's
        # own declaration, `exact` here.
        gate.estimate_quality = BigQueryAdapter.estimate_quality
        return BigQueryAdapter(
            project="dex-test",
            cost_gate=gate,
            target=config.bigquery,
            client=client,
            principal_type="user",
        )

    monkeypatch.setattr(connect, "open_adapter", opener)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: bigquery\n"
        "dbt_project_dir: analytics\n"
        "bigquery:\n"
        "  project: dex-test\n"
        "  datasets: [raw]\n"
        "  dev_dataset: dbt_dev\n",
        encoding="utf-8",
    )
    nodes = {
        "model.dex_test.stg_customers": {
            "resource_type": "model",
            "name": "stg_customers",
            "config": {"materialized": "view"},
            "compiled_code": "select id from `dex-test`.`raw`.`customers`",
        },
        "test.dex_test.not_null_stg_customers_id": {
            "resource_type": "test",
            "name": "not_null_stg_customers_id",
            "config": {},
            "compiled_code": (
                "select id from `dex-test`.`dbt_dev`.`stg_customers` where id is null"
            ),
        },
    }
    target = dex_target(bigquery_project_dir)
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )
    build_module = importlib.import_module("exmergo_dex_core.transform.build")

    def compile_runner(timeout: float, cwd, env=None):
        def run(argv: list[str]):
            (target / "run_results.json").write_text(
                json.dumps({"results": [{"unique_id": uid} for uid in nodes]}),
                encoding="utf-8",
            )
            return subprocess.CompletedProcess(argv, 0, "", "")

        return run

    monkeypatch.setattr(build_module, "_default_runner", compile_runner)
    _rc, ask = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--budget", "100000000"],
        capsys,
    )
    assert ask["status"] == "needs_confirmation", ask
    assert ask["cost"]["unpriced"] == ["build_nodes"]
    assert ask["cost"]["estimate_quality"] == "approximate"
    assert ask["cost"]["estimate"] > 0
    assert "stg_customers" in ask["data"]["per_table_bytes"]
    assert "not_null_stg_customers_id" not in ask["data"]["per_table_bytes"]
    assert any("partial floor" in n for n in ask["data"]["notes"])
