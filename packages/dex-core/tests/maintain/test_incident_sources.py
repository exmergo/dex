"""``dex maintain incidents`` (#1472): the incidents the sources hold, in one
bounded, priced read.

Each project here is a directory holding what a dbt build leaves behind: a
``dbt_project.yml``, a manifest, and where a test runs, ``run_results.json`` and
the dbt log naming its invocation. Where the Elementary package is installed,
its own ``dbt_project.yml`` sits under ``dbt_packages/``, the manifest declares
its two tables, and a DuckDB file holds them, built column for column from the
recorded 0.26.1 layout as ``test_elementary_incidents.py`` builds them.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import dispatch
from exmergo_dex_core.config import DexConfig, PostgresTarget
from exmergo_dex_core.envelope import Paradigm
from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError, CostGate
from exmergo_dex_core.maintain import incident_sources
from exmergo_dex_core.maintain.elementary_layouts import layout_for
from exmergo_dex_core.maintain.incident_sources import (
    _allowlist_refusal,
    _Located,
)
from exmergo_dex_core.maintain.results import IncidentsResult
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.transform import elementary_schema

duckdb = pytest.importorskip("duckdb")

RELEASE = "0.26.1"
SCHEMA = "main_elementary"
START = datetime(2026, 11, 1, 0, 0, 0)

TEST = "test.shop.not_null_orders_id.abc123"
OTHER = "test.shop.not_null_customers_id.def456"

_DUCKDB_TYPES = {
    "boolean": "BOOLEAN",
    "timestamp": "TIMESTAMP",
    "int": "INTEGER",
    "bigint": "BIGINT",
    "float": "DOUBLE",
    "long_string": "VARCHAR",
    "string": "VARCHAR",
}


@dataclass(frozen=True)
class Run:
    id: str
    started: datetime
    version: str = RELEASE


@dataclass(frozen=True)
class Result:
    id: str
    run: str
    test: str = TEST
    status: str = "pass"


def _hourly(count: int, start: datetime = START) -> list[Run]:
    return [Run(f"inv-{n}", start + timedelta(hours=n)) for n in range(1, count + 1)]


def _recent(count: int) -> list[Run]:
    """Hourly runs ending within the last hour, so an open incident is not
    stale at call time."""

    now = datetime.now(UTC).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    return _hourly(count, now - timedelta(hours=count))


# --- the project ------------------------------------------------------------------


def _model(name: str, *, package: str = "shop", schema: str = "main") -> dict:
    return {
        "unique_id": f"model.{package}.{name}",
        "resource_type": "model",
        "package_name": package,
        "name": name,
        "database": "dev",
        "schema": schema,
        "config": {"enabled": True},
    }


def _test(uid: str, model: str) -> dict:
    return {
        "unique_id": uid,
        "resource_type": "test",
        "package_name": "shop",
        "config": {"enabled": True, "severity": "ERROR"},
        "depends_on": {"nodes": [f"model.shop.{model}"]},
        "attached_node": f"model.shop.{model}",
    }


def _manifest(*, elementary: bool) -> dict[str, Any]:
    nodes = {
        "model.shop.orders": _model("orders"),
        "model.shop.customers": _model("customers"),
        TEST: _test(TEST, "orders"),
        OTHER: _test(OTHER, "customers"),
    }
    if elementary:
        for table in ("dbt_invocations", "elementary_test_results"):
            node = _model(table, package="elementary", schema=SCHEMA)
            nodes[node["unique_id"]] = node
        for hook in ("on-run-start", "on-run-end"):
            uid = f"operation.elementary.elementary-{hook}-0"
            nodes[uid] = {
                "unique_id": uid,
                "resource_type": "operation",
                "package_name": "elementary",
            }
    return {
        "metadata": {"project_name": "shop", "adapter_type": "duckdb"},
        "nodes": nodes,
        "macros": {},
        "disabled": {},
    }


def _project(root: Path, *, elementary: bool = False, release: str = RELEASE) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    (root / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    target = root / "target"
    target.mkdir(exist_ok=True)
    (target / "manifest.json").write_text(json.dumps(_manifest(elementary=elementary)))
    if elementary:
        package = root / "dbt_packages" / "elementary"
        package.mkdir(parents=True, exist_ok=True)
        (package / "dbt_project.yml").write_text(
            f"name: elementary\nversion: '{release}'\n"
        )
    return root


def _run_results(
    root: Path,
    statuses: dict[str, str],
    *,
    invocation: str = "dbt-inv-1",
    at: datetime = START + timedelta(days=30),
    started: datetime | None = None,
) -> None:
    """``at`` is dbt's ``generated_at``, the run's end; ``started`` its
    ``invocation_started_at``, a minute before by default."""

    target = root / "target"
    begun = at - timedelta(minutes=1) if started is None else started
    document = {
        "metadata": {
            "invocation_id": invocation,
            "generated_at": at.strftime("%Y-%m-%dT%H:%M:%S.000000Z"),
            "invocation_started_at": begun.strftime("%Y-%m-%dT%H:%M:%S.000000Z"),
        },
        "results": [
            {"unique_id": uid, "status": status, "message": "a failing value"}
            for uid, status in statuses.items()
        ],
        "args": {"which": "build"},
    }
    # No dbt log beside it, so the adapter reads the run as found, with a note:
    # the ids here name Elementary's runs too, and are not UUID-shaped as the
    # log reader's are.
    (target / "run_results.json").write_text(json.dumps(document))


# --- Elementary's tables ------------------------------------------------------------


def _create(con, table: str) -> None:
    columns = ", ".join(
        f'"{name}" {_DUCKDB_TYPES[kind]}'
        for name, kind in layout_for(RELEASE).tables[table].columns
    )
    con.execute(f"CREATE TABLE {SCHEMA}.{table} ({columns})")


def _warehouse(path: Path, runs: Sequence[Run], results: Sequence[Result]) -> Path:
    con = duckdb.connect(str(path))
    con.execute(f"CREATE SCHEMA {SCHEMA}")
    _create(con, "dbt_invocations")
    _create(con, "elementary_test_results")
    for run in runs:
        con.execute(
            "INSERT INTO main_elementary.dbt_invocations "
            "(invocation_id, run_started_at, generated_at, created_at, command, "
            "elementary_version, git_sha, target_name) "
            "VALUES (?, ?, ?, ?, 'build', ?, ?, 'dev')",
            [
                run.id,
                run.started.strftime("%Y-%m-%d %H:%M:%S"),
                run.started.strftime("%Y-%m-%d %H:%M:%S"),
                run.started + timedelta(minutes=5),
                run.version,
                "a" * 40,
            ],
        )
    starts = {run.id: run.started for run in runs}
    for result in results:
        at = starts[result.run] + timedelta(minutes=4)
        con.execute(
            "INSERT INTO main_elementary.elementary_test_results "
            "(id, invocation_id, test_unique_id, test_execution_id, test_type, "
            "status, severity, detected_at, created_at, failures, result_rows, "
            "test_results_description) "
            "VALUES (?, ?, ?, ?, 'dbt_test', ?, 'ERROR', ?, ?, ?, ?, ?)",
            [
                result.id,
                result.run,
                result.test,
                f"{result.test}.{result.run}",
                result.status,
                at,
                at + timedelta(minutes=1),
                0 if result.status == "pass" else 1,
                '[{"id": null}]',
                "a value the test failed on",
            ],
        )
    con.close()
    return path


def _results(runs: Sequence[Run], *, failing: Sequence[str] = ()) -> list[Result]:
    bad = set(failing)
    return [
        Result(f"r-{run.id}", run.id, status="fail" if run.id in bad else "pass")
        for run in runs
    ]


def _elementary_project(
    tmp_path: Path, runs: Sequence[Run], results: Sequence[Result]
) -> tuple[Path, Path]:
    root = _project(tmp_path / "project", elementary=True)
    warehouse = _warehouse(tmp_path / "dev.duckdb", runs, results)
    return root, warehouse


def _engine(root: Path, warehouse: Path | None = None, **kwargs) -> DexEngine:
    if warehouse is None:
        warehouse = root.parent / "empty.duckdb"
        if not warehouse.exists():
            duckdb.connect(str(warehouse)).close()
    return DexEngine(
        connector="duckdb", path=str(warehouse), repo_root=str(root), **kwargs
    )


def _data(result: IncidentsResult) -> dict[str, Any]:
    return to_envelope(result).data


# --- acceptance: dbt's run results, no Elementary ---------------------------------


def test_one_failing_test_and_no_elementary_is_one_dbt_incident_of_unknown_start(
    tmp_path: Path,
):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail", OTHER: "pass"})
    data = _data(_engine(root).incidents())

    [incident] = data["incidents"]
    assert incident["opening_source"] == "dbt_run_results"
    assert incident["subject"]["key"] == TEST
    assert incident["first_observed"] == "unknown"
    assert incident["state"] == "open"
    assert data["sources"]["dbt_run_results"]["status"] == "read"
    assert data["window"]["count"] == 1
    assert data["window"]["invocations"] is None
    assert data["window"]["first"]["invocation_id"] == "dbt-inv-1"


def test_the_same_project_with_the_test_passing_returns_no_incident(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "pass", OTHER: "pass"})
    data = _data(_engine(root).incidents())

    assert data["incidents"] == []
    assert data["sources"]["dbt_run_results"]["status"] == "read"


def test_a_test_a_failed_model_skipped_is_noted_with_the_model_and_its_run(
    tmp_path: Path,
):
    # The model errors, so dbt skips its test: no incident, and a note names
    # the failed model and the run, as maintain verify's build status does.
    root = _project(tmp_path / "project")
    _run_results(root, {"model.shop.orders": "error", TEST: "skipped", OTHER: "pass"})
    data = _data(_engine(root).incidents())

    assert data["incidents"] == []
    [note] = [n for n in data["notes"] if "failed to build" in n]
    assert "'not_null_orders_id' was skipped because 'orders' failed to build" in note
    assert "dbt-inv-1" in note
    assert "its absence here is not a pass" in note


def test_a_skipped_test_outside_the_selection_is_not_noted(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {"model.shop.orders": "error", TEST: "skipped", OTHER: "pass"})
    data = _data(_engine(root).incidents(["customers"]))

    assert not [n for n in data["notes"] if "failed to build" in n]


def test_a_skip_an_elementary_pass_came_after_is_not_noted(tmp_path: Path):
    # A stale local build skipped the test; Elementary observed it pass in
    # later runs, so the skip is not the latest word on it.
    runs = _hourly(3, START + timedelta(days=31))
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {"model.shop.orders": "error", TEST: "skipped", OTHER: "pass"})
    data = _data(_engine(root, warehouse).incidents())

    assert data["incidents"] == []
    assert not [n for n in data["notes"] if "failed to build" in n]


def test_a_skip_elementary_also_skipped_later_is_still_noted(tmp_path: Path):
    # The parent keeps failing, so Elementary's later runs skip the test too: a
    # skip is no observation, and the note stays.
    runs = _hourly(3, START + timedelta(days=31))
    results = [Result(f"r-{run.id}", run.id, status="skipped") for run in runs]
    root, warehouse = _elementary_project(tmp_path, runs, results)
    _run_results(root, {"model.shop.orders": "error", TEST: "skipped", OTHER: "pass"})
    data = _data(_engine(root, warehouse).incidents())

    assert data["incidents"] == []
    [note] = [n for n in data["notes"] if "failed to build" in n]
    assert "'not_null_orders_id' was skipped because 'orders' failed to build" in note


def test_no_message_from_a_result_reaches_the_envelope(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail"})
    assert "a failing value" not in json.dumps(_data(_engine(root).incidents()))


# --- acceptance: Elementary's tables ------------------------------------------------


def test_one_failing_test_with_elementary_is_one_elementary_incident(tmp_path: Path):
    runs = _recent(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-3"])
    )
    data = _data(_engine(root, warehouse).incidents())

    [incident] = data["incidents"]
    assert incident["opening_source"] == "elementary"
    assert incident["subject"]["key"] == TEST
    assert incident["state"] == "open"
    # A pass precedes the failure in the window, so its start is known.
    assert incident["first_observed"]["run"] == "inv-3"
    assert data["sources"]["elementary"]["status"] == "read"
    assert data["sources"]["elementary"]["release"] == RELEASE


def test_the_same_project_with_elementary_and_the_test_passing_returns_none(
    tmp_path: Path,
):
    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents())

    assert data["incidents"] == []
    assert data["sources"]["elementary"]["status"] == "read"


# --- acceptance: whether the package is there ---------------------------------------


def test_with_no_package_elementary_is_missing_and_the_next_step_names_the_install(
    tmp_path: Path,
):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "pass"})
    data = _data(_engine(root).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "missing",
        "not_installed",
    )
    [step] = [s for s in data["next_steps"] if s["command"] == "dex init"]
    assert "Elementary package install" in step["purpose"]


def test_with_the_package_elementary_is_read_and_no_install_is_offered(
    tmp_path: Path,
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents())

    assert data["sources"]["elementary"]["status"] == "read"
    assert "reason_code" not in data["sources"]["elementary"]
    assert not [s for s in data["next_steps"] if s["command"] == "dex init"]


def test_a_declared_package_not_installed_points_to_transform_deps(tmp_path: Path):
    root = _project(tmp_path / "project")
    (root / "packages.yml").write_text(
        "packages:\n  - package: elementary-data/elementary\n    version: 0.26.1\n"
    )
    data = _data(_engine(root).incidents())

    assert data["sources"]["elementary"]["reason_code"] == "not_installed"
    assert data["next_steps"][0]["command"] == "dex transform deps"


# --- acceptance: the source allowlist -----------------------------------------------


def _postgres_engine(root: Path, schemas: list[str]) -> DexEngine:
    config = DexConfig(connector="postgres", postgres=PostgresTarget(schemas=schemas))
    return DexEngine(config=config, repo_root=str(root))


def test_a_schema_outside_the_allowlist_is_refused_and_never_queried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _project(tmp_path / "project", elementary=True)
    engine = _postgres_engine(root, ["analytics"])

    def no_connection(*_args, **_kwargs):
        raise AssertionError("the command opened a connection")

    monkeypatch.setattr(engine, "_adapter", no_connection)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "outside_allowlist",
    )
    command = (
        "dex config set postgres.schemas '[analytics, main_elementary]' "
        f"--comment '{elementary_schema.COMMENT}'"
    )
    assert elementary["config_set"] == command
    assert command in [s["command"] for s in data["next_steps"]]
    assert engine.store._queries == []


@pytest.mark.parametrize(
    ("connector", "allowlist"),
    [
        ("postgres", ["main_elementary"]),
        ("bigquery", ["main_elementary"]),
        ("bigquery", ["dev.main_elementary"]),
        ("snowflake", ["dev"]),
        ("databricks", ["dev"]),
    ],
)
def test_a_schema_inside_the_allowlist_is_not_refused(connector, allowlist):
    field = {
        "postgres": "schemas",
        "bigquery": "datasets",
        "snowflake": "databases",
        "databricks": "catalogs",
    }[connector]

    target = argparse.Namespace(**{field: allowlist})
    engine = argparse.Namespace(
        connector=connector,
        scopes=None,
        config=argparse.Namespace(connector=connector, **{connector: target}),
    )
    steps: list[dict[str, str]] = []
    refusal = _allowlist_refusal(engine, _Located("dev", SCHEMA), steps)
    assert refusal is None
    assert steps == []


def test_a_schema_inside_the_allowlist_is_read(tmp_path: Path):
    """DuckDB reads its whole file, so the package's schema is always inside."""

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    data = _data(engine.incidents())

    assert data["sources"]["elementary"]["status"] == "read"
    allowed = [e for e in engine.store._queries if e["decision"] == "allowed"]
    assert allowed and all(SCHEMA in e["sql"] for e in allowed)


# --- acceptance: a billed connector -------------------------------------------------


def _billed(engine: DexEngine, monkeypatch: pytest.MonkeyPatch, *, confirmed: bool):
    """The engine's DuckDB adapter, gated as a billed connector's is."""

    opened = engine._adapter

    def gated(*args, **kwargs):
        adapter = opened(*args, **kwargs)
        adapter.cost_gate = CostGate(
            paradigm=Paradigm.BYTES_SCANNED,
            ceiling=10_000_000.0 if confirmed else None,
            session_ceiling=100_000_000.0,
            session_spent=0.0,
            confirmed=confirmed,
            connector="bigquery",
            command="maintain incidents",
        )
        return adapter

    monkeypatch.setattr(engine, "_adapter", gated)


def test_a_billed_connector_without_confirm_asks_and_reads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _billed(engine, monkeypatch, confirmed=False)

    with pytest.raises(ConfirmationRequiredError) as asked:
        engine.incidents()
    assert [e for e in engine.store._queries if e["decision"] == "allowed"] == []
    # One ask for the whole read, all five statements on it, rather than the
    # first phase's three counts.
    assert asked.value.request.data["command"] == "maintain incidents"
    assert list(asked.value.request.data["per_table_bytes"]) == [
        "count invocations",
        "count result rows",
        "count result rows with no invocation",
        "read invocations",
        "read result rows",
    ]


def test_values_free_mode_refuses_the_command(tmp_path: Path):
    from exmergo_dex_core.values_free import ValuesFreeError

    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail"})
    with pytest.raises(ValuesFreeError):
        _engine(root, result_mode="values_free").incidents()


def test_the_cli_on_a_billed_connector_without_confirm_answers_needs_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _billed(engine, monkeypatch, confirmed=False)
    args = argparse.Namespace(
        group="maintain", subcommand="incidents", objects=[], invocations=None
    )

    envelope = dispatch(args, engine)
    assert envelope.status == "needs_confirmation"
    assert [e for e in engine.store._queries if e["decision"] == "allowed"] == []


def test_a_billed_connector_with_confirm_runs_the_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-2"])
    )
    engine = _engine(root, warehouse)
    _billed(engine, monkeypatch, confirmed=True)
    admitted: list[float] = []
    admit = CostGate.preflight_command

    def counted(self, estimate):
        admitted.append(estimate)
        return admit(self, estimate)

    monkeypatch.setattr(CostGate, "preflight_command", counted)

    data = _data(engine.incidents())
    assert data["sources"]["elementary"]["status"] == "read"
    assert len(data["incidents"]) == 1
    assert data["price"]["estimate"] is not None
    assert data["price"]["settled"] is not None
    assert data["price"]["settled"] == data["spend"]
    assert [e for e in engine.store._queries if e["decision"] == "allowed"]
    # The whole read once, then each of the reader's three phases through the
    # handshake it was handed, so every phase still meets the gate.
    assert len(admitted) == 4


# --- acceptance: the window ---------------------------------------------------------


def test_the_default_window_covers_at_most_twenty_invocations(tmp_path: Path):
    runs = _hourly(25)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents())

    window = data["window"]
    assert (window["invocations"], window["count"]) == (20, 20)
    assert window["first"]["invocation_id"] == "inv-6"
    assert window["last"]["invocation_id"] == "inv-25"
    assert data["sources"]["elementary"]["measure"]["invocations"] == 20
    assert data["sources"]["elementary"]["windowed"] is True


def test_fifty_invocations_cover_at_most_fifty(tmp_path: Path):
    runs = _hourly(60)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents(invocations=50))

    window = data["window"]
    assert (window["invocations"], window["count"]) == (50, 50)
    assert window["first"]["invocation_id"] == "inv-11"


def test_a_window_wider_than_the_table_reads_it_whole(tmp_path: Path):
    runs = _hourly(5)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents())

    assert data["window"]["count"] == 5
    assert data["sources"]["elementary"]["windowed"] is False


@pytest.mark.parametrize("invocations", [0, -1, 2001])
def test_a_window_outside_the_bound_is_refused(tmp_path: Path, invocations: int):
    root = _project(tmp_path / "project")
    with pytest.raises(ValueError, match="--invocations"):
        _engine(root).incidents(invocations=invocations)


# --- acceptance: the engine and the CLI agree ---------------------------------------


def test_the_engine_method_returns_what_the_cli_returns(tmp_path: Path):
    runs = _hourly(4)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-4"])
    )
    _run_results(root, {TEST: "fail"}, invocation="inv-4", at=runs[-1].started)
    library = _data(_engine(root, warehouse).incidents(["orders"], invocations=3))

    args = argparse.Namespace(
        group="maintain", subcommand="incidents", objects=["orders"], invocations=3
    )
    envelope = dispatch(args, _engine(root, warehouse))
    assert envelope.status == "ok"
    for volatile in (library, envelope.data):
        for incident in volatile["incidents"]:
            incident.pop("schedule", None)
    assert envelope.data == library


# --- one invocation order across the two sources ------------------------------------


def test_a_dbt_run_elementary_also_recorded_takes_elementary_s_place(tmp_path: Path):
    runs = _hourly(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-3"])
    )
    _run_results(root, {TEST: "fail"}, invocation="inv-3", at=runs[-1].started)
    data = _data(_engine(root, warehouse).incidents())

    [incident] = data["incidents"]
    assert incident["opening_source"] == "elementary"
    sources = {o["source"] for o in incident["observations"]}
    assert sources == {"elementary", "dbt_run_results"}
    assert data["sources"]["dbt_run_results"]["folded"] is True
    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    assert data["window"]["count"] == 3
    assert data["window"]["after_window"] == []


def test_a_dbt_run_after_the_window_is_placed_after_it(tmp_path: Path):
    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    data = _data(_engine(root, warehouse).incidents())

    [incident] = data["incidents"]
    assert incident["opening_source"] == "dbt_run_results"
    assert data["sources"]["dbt_run_results"]["placed"] == "after_window"
    # Folded after the window, and named apart: the count is Elementary's.
    assert (data["window"]["count"], data["window"]["last"]["invocation_id"]) == (
        3,
        "inv-3",
    )
    assert data["window"]["after_window"] == [
        {
            "invocation_id": "dbt-later",
            # The run's start, a minute before its generated_at in the fixture:
            # a run is dated at its start now, not at when it finished.
            "at": "2026-11-30T23:59:00+00:00",
            "sequence": 4,
        }
    ]


def test_a_dbt_run_before_the_window_is_left_out_of_the_fold(tmp_path: Path):
    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-earlier", at=START)
    data = _data(_engine(root, warehouse).incidents())

    assert data["incidents"] == []
    assert data["sources"]["dbt_run_results"]["folded"] is False
    assert data["sources"]["dbt_run_results"]["placed"] == "unplaced"
    assert data["window"]["count"] == 3


def test_a_dbt_run_that_ended_after_the_window_but_started_before_it_is_unplaced(
    tmp_path: Path,
):
    """dbt's ``generated_at`` is the run's end and Elementary's start is a
    start: a run that began before the newest run and ended after it is not
    later than it, so it gets no place after the window."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    newest = runs[-1].started
    _run_results(
        root,
        {TEST: "fail"},
        invocation="dbt-overlapping",
        at=newest + timedelta(minutes=5),
        started=newest - timedelta(minutes=5),
    )
    data = _data(_engine(root, warehouse).incidents())

    assert data["incidents"] == []
    assert data["sources"]["dbt_run_results"]["placed"] == "unplaced"


# --- the "no known start" note, by placement (#1592) ---------------------------------

#: The run-results note's fixed words, after the invocation it names: a run
#: read ``alone`` or ``unplaced`` keeps them as they are.
KNOWN_START = (
    "One invocation is all run_results.json holds, so no failure has a known "
    "start (first_observed: unknown), and every interval before it is unobserved"
)


#: The note a run placed in Elementary's order (``in_window`` or
#: ``after_window``) gives instead, for the incidents it opened alone.
ONLY_DBT = (
    "opened by dbt_run_results have no known start (first_observed: unknown): "
    "no passing run is observed before their first failure"
)


def _says_no_known_start(result: IncidentsResult) -> bool:
    return any(KNOWN_START in note for note in result.notes)


def _only_dbt_note(result: IncidentsResult) -> tuple[int, str]:
    [(at, note)] = [(i, n) for i, n in enumerate(result.notes) if ONLY_DBT in n]
    return at, note


def _no_log_note_at(result: IncidentsResult) -> int:
    [at] = [i for i, n in enumerate(result.notes) if "no dbt log was found" in n]
    return at


def test_a_run_elementary_recorded_drops_the_no_known_start_note(tmp_path: Path):
    """Placed ``in_window``, the run is one of Elementary's: the fold dates the
    failure from Elementary's runs, so the file's own note would contradict it."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-3"])
    )
    _run_results(root, {TEST: "fail"}, invocation="inv-3", at=runs[-1].started)
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    [incident] = data["incidents"]
    assert incident["first_observed"]["run"] == "inv-3"
    assert incident["first_observed"]["source"] == "elementary"
    assert not _says_no_known_start(result)
    assert not any(ONLY_DBT in note for note in result.notes)
    # The run is still named, and the source's other notes are kept.
    assert data["sources"]["dbt_run_results"]["run"]["invocation_id"] == "inv-3"
    assert any("no dbt log was found" in note for note in result.notes)


def test_a_run_elementary_recorded_keeps_the_note_for_a_test_elementary_never_saw(
    tmp_path: Path,
):
    """Elementary recorded the invocation but holds no result for this test, so
    the run opens the incident alone and its start is unknown for the note's own
    reason."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {OTHER: "fail"}, invocation="inv-3", at=runs[-1].started)
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    [incident] = data["incidents"]
    assert incident["subject"]["key"] == OTHER
    assert incident["opening_source"] == "dbt_run_results"
    assert incident["first_observed"] == "unknown"
    # Scoped to the incidents the run opened alone, and where the file's own
    # note sits in every other placement: first of the run's notes.
    assert not _says_no_known_start(result)
    at, note = _only_dbt_note(result)
    assert note.startswith("1 incident(s) ")
    assert at < _no_log_note_at(result)


def test_a_run_elementary_recorded_scopes_the_note_beside_a_dated_incident(
    tmp_path: Path,
):
    """One fold, two incidents: Elementary dates TEST, and OTHER only dbt's run
    reports. A note saying no failure has a known start would contradict TEST's
    ``first_observed``, so the note names the undated incident alone."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=["inv-3"])
    )
    _run_results(
        root, {TEST: "fail", OTHER: "fail"}, invocation="inv-3", at=runs[-1].started
    )
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    by_key = {incident["subject"]["key"]: incident for incident in data["incidents"]}
    assert set(by_key) == {TEST, OTHER}
    assert by_key[TEST]["first_observed"]["run"] == "inv-3"
    assert by_key[TEST]["first_observed"]["source"] == "elementary"
    assert by_key[OTHER]["opening_source"] == "dbt_run_results"
    assert by_key[OTHER]["first_observed"] == "unknown"
    assert not _says_no_known_start(result)
    at, note = _only_dbt_note(result)
    assert note.startswith("1 incident(s) ")
    assert at < _no_log_note_at(result)


def test_a_run_elementary_recorded_leaves_elementary_s_unknown_start_to_it(
    tmp_path: Path,
):
    """A failure in every run of Elementary's window started before it: the
    start is unknown for Elementary's retention, not for dbt's one invocation,
    so the run-results note stays out."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, _results(runs, failing=[run.id for run in runs])
    )
    _run_results(root, {TEST: "fail"}, invocation="inv-3", at=runs[-1].started)
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    [incident] = data["incidents"]
    assert incident["opening_source"] == "elementary"
    assert incident["first_observed"] == "unknown"
    assert not _says_no_known_start(result)
    assert not any(ONLY_DBT in note for note in result.notes)


def test_a_run_read_alone_keeps_the_no_known_start_note(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail"})
    result = _engine(root).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "alone"
    [incident] = data["incidents"]
    assert incident["first_observed"] == "unknown"
    assert _says_no_known_start(result)
    assert not any(ONLY_DBT in note for note in result.notes)


def test_a_run_elementary_recorded_dates_a_failure_it_opened_after_elementary_passes(
    tmp_path: Path,
):
    """Elementary saw TEST pass in inv-1 and inv-2 and holds no result for it in
    inv-3, where dbt's run fails it: the run opens the incident, and the fold
    dates it from Elementary's passes, so no note says its start is unknown."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs[:2]))
    _run_results(root, {TEST: "fail"}, invocation="inv-3", at=runs[-1].started)
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    [incident] = data["incidents"]
    assert incident["opening_source"] == "dbt_run_results"
    assert incident["first_observed"]["run"] == "inv-3"
    assert incident["first_observed"]["source"] == "dbt_run_results"
    assert not _says_no_known_start(result)
    assert not any(ONLY_DBT in note for note in result.notes)


def test_the_scoped_note_claims_no_single_invocation(tmp_path: Path):
    """dbt's run is an older invocation Elementary recorded (inv-2), where
    Elementary holds no result for TEST, and Elementary sees TEST fail later
    (inv-3). The run opens the incident with no pass before it, yet the failure
    is seen in two invocations, so the note says no pass was observed, not that
    one invocation is all there is."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(
        tmp_path, runs, [Result("r-inv-3", "inv-3", status="fail")]
    )
    _run_results(root, {TEST: "fail"}, invocation="inv-2", at=runs[1].started)
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "in_window"
    [incident] = data["incidents"]
    assert incident["opening_source"] == "dbt_run_results"
    assert incident["first_observed"] == "unknown"
    seen = {(o["source"], o["run"]) for o in incident["observations"]}
    assert {("dbt_run_results", "inv-2"), ("elementary", "inv-3")} <= seen
    _, note = _only_dbt_note(result)
    assert note.startswith("1 incident(s) ")
    assert "one invocation" not in note


def test_a_run_after_the_window_drops_the_no_known_start_note(tmp_path: Path):
    """Placed ``after_window``, the run follows Elementary's newest one in the
    same order: Elementary saw TEST pass in every run before it, so the fold
    dates the failure from the run itself, and the file's note would contradict
    that ``first_observed``."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "after_window"
    [incident] = data["incidents"]
    assert incident["opening_source"] == "dbt_run_results"
    assert incident["first_observed"]["run"] == "dbt-later"
    assert incident["first_observed"]["source"] == "dbt_run_results"
    assert not _says_no_known_start(result)
    assert not any(ONLY_DBT in note for note in result.notes)
    assert any("no dbt log was found" in note for note in result.notes)


def test_a_run_after_the_window_scopes_the_note_beside_a_dated_incident(
    tmp_path: Path,
):
    """After the window, as in it: Elementary's passes date TEST, and OTHER,
    which Elementary holds no result for, only dbt's run reports. The note
    names the undated incident alone, where the file's note would sit."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail", OTHER: "fail"}, invocation="dbt-later")
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["dbt_run_results"]["placed"] == "after_window"
    by_key = {incident["subject"]["key"]: incident for incident in data["incidents"]}
    assert set(by_key) == {TEST, OTHER}
    assert by_key[TEST]["first_observed"]["run"] == "dbt-later"
    assert by_key[OTHER]["opening_source"] == "dbt_run_results"
    assert by_key[OTHER]["first_observed"] == "unknown"
    assert not _says_no_known_start(result)
    at, note = _only_dbt_note(result)
    assert note.startswith("1 incident(s) ")
    assert at < _no_log_note_at(result)


@pytest.mark.parametrize(
    ("invocation", "placed"), [("inv-3", "in_window"), ("dbt-later", "after_window")]
)
def test_where_the_note_was_held_never_reaches_the_envelope(
    tmp_path: Path, invocation: str, placed: str
):
    """The held note's position is the read's own bookkeeping, not a field of
    the source."""

    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    at = runs[-1].started if invocation == "inv-3" else START + timedelta(days=30)
    _run_results(root, {OTHER: "fail"}, invocation=invocation, at=at)
    data = _data(_engine(root, warehouse).incidents())

    assert data["sources"]["dbt_run_results"]["placed"] == placed
    for name, source in data["sources"].items():
        assert [key for key in source if key.startswith("_")] == [], name


def test_an_unplaced_run_keeps_the_no_known_start_note(tmp_path: Path):
    runs = _hourly(3)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-earlier", at=START)
    result = _engine(root, warehouse).incidents()

    assert _data(result)["sources"]["dbt_run_results"]["placed"] == "unplaced"
    assert _says_no_known_start(result)


def test_a_later_dbt_run_never_lifts_the_count_past_the_window(tmp_path: Path):
    runs = _hourly(25)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    window = _data(_engine(root, warehouse).incidents())["window"]

    assert (window["invocations"], window["count"]) == (20, 20)
    assert [p["invocation_id"] for p in window["after_window"]] == ["dbt-later"]


def test_a_read_refused_after_it_was_priced_keeps_its_price(tmp_path: Path):
    runs = [*_hourly(2), Run("inv-old", START, version="0.20.0")]
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    data = _data(_engine(root, warehouse).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "elementary_rows_untested_release",
    )
    assert data["price"]["estimate"] == 0.0
    assert "read result rows" in data["price"]["per_statement"]


# --- the selector -------------------------------------------------------------------


def test_a_selector_keeps_only_the_named_model_s_tests(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail", OTHER: "fail"})
    data = _data(_engine(root).incidents(["customers"]))

    assert [i["subject"]["key"] for i in data["incidents"]] == [OTHER]
    assert data["scope"] == {"objects": ["customers"], "tests": 1}


def test_a_name_no_model_has_selects_nothing_and_says_so(tmp_path: Path):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail"})
    result = _engine(root).incidents(["nowhere"])

    assert result.incidents == []
    assert any("nowhere" in warning for warning in result.warnings)


# --- reading nothing is an answer ---------------------------------------------------


def test_no_manifest_is_reported_for_every_source(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    (root / "dbt_project.yml").write_text("name: shop\n")
    data = _data(_engine(root).incidents())

    assert {name: s["reason_code"] for name, s in data["sources"].items()} == {
        "elementary": "no_manifest",
        "dbt_run_results": "no_manifest",
        "dagster": "no_manifest",
    }
    assert data["incidents"] == []


def test_no_run_results_is_missing_rather_than_an_empty_history(tmp_path: Path):
    root = _project(tmp_path / "project")
    data = _data(_engine(root).incidents())

    dbt = data["sources"]["dbt_run_results"]
    assert (dbt["status"], dbt["reason_code"]) == ("missing", "no_run_results")


def test_the_command_lists_its_sources_in_their_precedence():
    assert incident_sources.SOURCES == ("elementary", "dbt_run_results", "dagster")


# --- an installed package that holds nothing to read --------------------------------


def test_a_package_whose_tables_are_not_built_is_missing(tmp_path: Path):
    root = _project(tmp_path / "project", elementary=True)
    _run_results(root, {TEST: "fail"})
    data = _data(_engine(root).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "missing",
        "tables_absent",
    )
    # The other source still answers.
    assert [i["opening_source"] for i in data["incidents"]] == ["dbt_run_results"]


def test_tables_with_no_run_yet_are_missing_rather_than_a_clean_history(
    tmp_path: Path,
):
    root, warehouse = _elementary_project(tmp_path, [], [])
    data = _data(_engine(root, warehouse).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "missing",
        "elementary_no_invocations",
    )


def test_a_package_that_does_not_upload_test_results_is_missing(tmp_path: Path):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    (root / "dbt_project.yml").write_text(
        "name: shop\nversion: '1.0'\nvars:\n  disable_tests_results: true\n"
    )
    engine = _engine(root, warehouse)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "missing",
        "not_uploading",
    )
    assert engine.store._queries == []


def test_a_package_disabled_for_the_target_is_missing(tmp_path: Path):
    root = _project(tmp_path / "project", elementary=True)
    manifest = json.loads((root / "target" / "manifest.json").read_text())
    for uid in [u for u in manifest["nodes"] if u.startswith("model.elementary.")]:
        manifest["disabled"][uid] = [manifest["nodes"].pop(uid)]
    (root / "target" / "manifest.json").write_text(json.dumps(manifest))
    data = _data(_engine(root).incidents())

    assert data["sources"]["elementary"]["reason_code"] == "disabled"


def test_a_scope_that_narrows_the_schema_out_is_refused_with_no_config_change(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    root = _project(tmp_path / "project", elementary=True)
    config = DexConfig(
        connector="postgres",
        postgres=PostgresTarget(schemas=["analytics", SCHEMA]),
    )
    engine = DexEngine(config=config, repo_root=str(root), scopes=["analytics"])
    monkeypatch.setattr(engine, "_adapter", lambda *a, **k: pytest.fail("opened"))
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "outside_allowlist",
    )
    assert "--scope" in elementary["detail"]
    assert "config_set" not in elementary
    assert not [s for s in data["next_steps"] if "config set" in s["command"]]


# --- the final pass on #1572 --------------------------------------------------------


def test_an_unavailable_connection_refuses_elementary_and_still_reads_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.errors import NoConnectorSelectedError

    root = _project(tmp_path / "project", elementary=True)
    _run_results(root, {TEST: "fail"})
    engine = _engine(root)

    def unavailable(*_args, **_kwargs):
        raise NoConnectorSelectedError("no connector is configured or inferable")

    monkeypatch.setattr(engine, "_adapter", unavailable)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "connection_unavailable",
    )
    assert data["sources"]["dbt_run_results"]["status"] == "read"
    assert [i["opening_source"] for i in data["incidents"]] == ["dbt_run_results"]


def test_an_unreadable_catalog_refuses_elementary_and_still_reads_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.errors import ConnectorError

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    engine = _engine(root, warehouse)
    opened = engine._adapter

    def no_catalog(*args, **kwargs):
        adapter = opened(*args, **kwargs)

        def refuse():
            raise ConnectorError("the catalog could not be listed")

        adapter.list_objects = refuse
        return adapter

    monkeypatch.setattr(engine, "_adapter", no_catalog)
    data = _data(engine.incidents())

    assert data["sources"]["elementary"]["reason_code"] == "catalog_unavailable"
    assert [i["opening_source"] for i in data["incidents"]] == ["dbt_run_results"]


def test_a_cost_refusal_at_the_connection_stays_the_command_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.guards.cost_guard import CeilingRequiredError

    root = _project(tmp_path / "project", elementary=True)
    _run_results(root, {TEST: "fail"})
    engine = _engine(root)

    def ceiling(*_args, **_kwargs):
        raise CeilingRequiredError("no ceiling is committed")

    monkeypatch.setattr(engine, "_adapter", ceiling)
    with pytest.raises(CeilingRequiredError):
        engine.incidents()


def test_every_statement_runs_on_the_gate_that_took_the_reservation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """The engine builds a new gate on every `_adapter` call, as `_billed`
    does, so a second acquisition would leave the reservation behind."""

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _billed(engine, monkeypatch, confirmed=True)
    gated = engine._adapter
    acquired: list[Any] = []

    def counted(*args, **kwargs):
        adapter = gated(*args, **kwargs)
        acquired.append(adapter.cost_gate)
        return adapter

    monkeypatch.setattr(engine, "_adapter", counted)
    admitted_on: list[int] = []
    admit = CostGate.preflight_command

    def on(self, estimate):
        admitted_on.append(id(self))
        return admit(self, estimate)

    monkeypatch.setattr(CostGate, "preflight_command", on)

    data = _data(engine.incidents())
    assert data["sources"]["elementary"]["status"] == "read"
    assert len(acquired) == 1
    # The whole-read reservation and each phase's admission, on one gate.
    assert len(admitted_on) == 4
    assert set(admitted_on) == {id(acquired[0])}


def test_a_claim_too_long_to_key_a_subject_falls_back_to_the_unique_id(
    tmp_path: Path,
):
    root = _project(tmp_path / "project")
    manifest = json.loads((root / "target" / "manifest.json").read_text())
    manifest["nodes"][TEST]["config"]["meta"] = {"dex": {"claim": "c" * 513}}
    (root / "target" / "manifest.json").write_text(json.dumps(manifest))
    _run_results(root, {TEST: "fail"})
    result = _engine(root).incidents()

    [incident] = _data(result)["incidents"]
    assert incident["subject"]["key"] == TEST
    assert any("longer than 512" in warning for warning in result.warnings)


def test_a_read_that_cannot_be_priced_is_never_asked_at_a_lower_price(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.explore import commands as explore_commands

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    engine = _engine(root, warehouse)

    def unpriceable(*_args, **_kwargs):
        raise RuntimeError("the dry run failed")

    monkeypatch.setattr(explore_commands, "_profile_estimate", unpriceable)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == ("refused", "unpriced")
    assert "the dry run failed" not in elementary["detail"]
    assert [e for e in engine.store._queries if e["decision"] == "allowed"] == []
    assert data["sources"]["dbt_run_results"]["status"] == "read"


def test_a_mixed_release_refusal_advises_invocations_not_since(tmp_path: Path):
    runs = [*_hourly(2), Run("inv-old", START, version="0.20.0")]
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    detail = _data(_engine(root, warehouse).incidents())["sources"]["elementary"][
        "detail"
    ]

    assert "--invocations" in detail
    assert "since" not in detail.replace("since the upgrade", "")


def test_a_reused_engine_reports_no_spend_for_a_read_of_files_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import shutil

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _billed(engine, monkeypatch, confirmed=True)
    assert engine.incidents().spend is not None

    # The same engine, and now a project with no Elementary: files alone.
    shutil.rmtree(root / "dbt_packages")
    (root / "target" / "manifest.json").write_text(
        json.dumps(_manifest(elementary=False))
    )
    _run_results(root, {TEST: "fail"})
    second = engine.incidents()

    assert second.spend is None
    assert second.price == {"estimate": None, "settled": None}


def test_a_dataset_narrowing_on_bigquery_is_held_before_any_connection():
    target = argparse.Namespace(datasets=["dev.analytics", "dev.main_elementary"])
    engine = argparse.Namespace(
        connector="bigquery",
        datasets=["dev.analytics"],
        scopes=None,
        config=argparse.Namespace(connector="bigquery", bigquery=target),
    )
    refusal = _allowlist_refusal(engine, _Located("dev", SCHEMA), [])

    assert refusal is not None
    assert refusal.reason_code == "outside_allowlist"
    assert refusal.detail is not None and "--dataset" in refusal.detail


# --- the planted-defect pass on e8739ef0 --------------------------------------------


def _estimated(
    engine: DexEngine, monkeypatch: pytest.MonkeyPatch, *, confirmed: bool
) -> None:
    """A billed gate whose adapter prices each statement 1, 2, 3, ... in the
    order asked, and whose profiles are priced at 7."""

    from exmergo_dex_core.explore import commands as explore_commands

    _billed(engine, monkeypatch, confirmed=confirmed)
    gated = engine._adapter
    asked = iter(range(1, 1000))

    def priced(*args, **kwargs):
        adapter = gated(*args, **kwargs)
        adapter.query_estimate = lambda _sql: float(next(asked))
        return adapter

    monkeypatch.setattr(engine, "_adapter", priced)
    monkeypatch.setattr(
        explore_commands,
        "_profile_estimate",
        lambda _adapter, names, **_kwargs: (
            7.0,
            {name: 7.0 / len(names) for name in names},
        ),
    )


def test_each_statement_s_estimate_and_the_profiles_reach_the_ask(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _estimated(engine, monkeypatch, confirmed=False)

    with pytest.raises(ConfirmationRequiredError) as asked:
        engine.incidents()
    data = asked.value.request.data
    lines = data["per_table_bytes"]
    assert [lines[label] for label in incident_sources._STATEMENT_LABELS] == [
        1.0,
        2.0,
        3.0,
        4.0,
        5.0,
    ]
    # The five statements and the profiles the firewall needs first, together.
    assert data["estimated_bytes"] == 1.0 + 2.0 + 3.0 + 4.0 + 5.0 + 7.0


def test_the_price_reports_each_statement_and_the_profiles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    engine = _engine(root, warehouse)
    _estimated(engine, monkeypatch, confirmed=True)

    price = _data(engine.incidents())["price"]
    assert list(price["per_statement"].values()) == [1.0, 2.0, 3.0, 4.0, 5.0]
    assert price["profile_estimate"] == 7.0
    assert price["estimate"] == 22.0


def test_only_the_declared_database_s_schema_is_read():
    """The same schema name in two databases: the manifest's database decides."""

    manifest = _manifest(elementary=True)
    located = incident_sources._declared_namespace(manifest)
    assert located == _Located("dev", SCHEMA)

    listed = [
        argparse.Namespace(identifier=f"other.{SCHEMA}.dbt_invocations"),
        argparse.Namespace(identifier=f"dev.{SCHEMA}.dbt_invocations"),
    ]
    adapter = argparse.Namespace(list_objects=lambda: listed)
    assert incident_sources._adapter_namespace(adapter, located) == f"dev.{SCHEMA}"


def test_an_installed_package_the_manifest_predates_is_not_parsed(tmp_path: Path):
    root = _project(tmp_path / "project", elementary=True)
    (root / "target" / "manifest.json").write_text(
        json.dumps(_manifest(elementary=False))
    )
    _run_results(root, {TEST: "fail"})
    data = _data(_engine(root).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "missing",
        "not_parsed",
    )
    assert "dex transform build --target dev" in [
        step["command"] for step in data["next_steps"]
    ]


def test_uploads_nobody_can_settle_are_read_and_warned_about(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    import dataclasses

    from exmergo_dex_core.transform import elementary as elementary_mod

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    read = elementary_mod.read

    def unknown(*args, **kwargs):
        runtime = read(*args, **kwargs)
        return dataclasses.replace(
            runtime, uploads={**runtime.uploads, "test_results": None}
        )

    monkeypatch.setattr(elementary_mod, "read", unknown)
    result = _engine(root, warehouse).incidents()

    assert _data(result)["sources"]["elementary"]["status"] == "read"
    assert any("test_results" in w and "is not known" in w for w in result.warnings)


def test_dbt_s_run_results_read_alone_say_they_never_close_an_incident(
    tmp_path: Path,
):
    root = _project(tmp_path / "project")
    _run_results(root, {TEST: "fail"})
    result = _engine(root).incidents()

    assert any("never a close" in note for note in result.notes)


def test_a_unit_test_attached_to_a_model_is_selected_by_its_name():
    manifest = _manifest(elementary=False)
    unit = "unit_test.shop.orders.test_orders_totals"
    manifest["unit_tests"] = {
        unit: {
            "unique_id": unit,
            "resource_type": "unit_test",
            "depends_on": {"nodes": []},
            "attached_node": "model.shop.orders",
        }
    }
    selected, unmatched = incident_sources._selected_tests(manifest, ["orders"])

    assert selected == {TEST, unit}
    assert unmatched == []


def test_a_warehouse_failure_mid_read_refuses_elementary_and_still_reads_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    from exmergo_dex_core.errors import WarehouseQueryError

    runs = _hourly(2)
    root, warehouse = _elementary_project(tmp_path, runs, _results(runs))
    _run_results(root, {TEST: "fail"}, invocation="dbt-later")
    engine = _engine(root, warehouse)
    opened = engine._adapter
    sent: list[str] = []

    def timing_out(*args, **kwargs):
        adapter = opened(*args, **kwargs)
        run_query = adapter.run_query

        def failing(sql, *a, **k):
            sent.append(sql)
            # The three counts run, then the invocation read times out.
            if len(sent) > 3:
                raise WarehouseQueryError("statement timed out, Value 'secret-7'")
            return run_query(sql, *a, **k)

        adapter.run_query = failing
        return adapter

    monkeypatch.setattr(engine, "_adapter", timing_out)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "warehouse_refused",
    )
    assert "secret-7" not in elementary["detail"]
    assert data["sources"]["dbt_run_results"]["status"] == "read"
    assert [i["opening_source"] for i in data["incidents"]] == ["dbt_run_results"]
    # Priced before the failure, so the price is kept.
    assert "read result rows" in data["price"]["per_statement"]


# --- 0.16.4, the series most installs pin (#1470) ----------------------------------

OLD = "0.16.4"


def _old_project(tmp_path: Path, *, failing: Sequence[str]) -> tuple[Path, Path]:
    runs = [Run(run.id, run.started, version=OLD) for run in _recent(3)]
    root = _project(tmp_path / "project", elementary=True, release=OLD)
    warehouse = _warehouse(
        tmp_path / "dev.duckdb", runs, _results(runs, failing=failing)
    )
    return root, warehouse


def test_a_0_16_4_project_s_failing_test_is_an_elementary_incident(tmp_path: Path):
    root, warehouse = _old_project(tmp_path, failing=["inv-3"])
    data = _data(_engine(root, warehouse).incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["release"]) == ("read", OLD)
    assert elementary["passes_unobserved"] == 0
    [incident] = data["incidents"]
    assert incident["opening_source"] == "elementary"
    assert incident["state"] == "open"
    # The tests use dbt's default thresholds, so 0.16.4's passes are passes.
    assert incident["first_observed"]["run"] == "inv-3"


def test_before_this_change_a_0_16_4_project_read_as_untested(
    tmp_path: Path, monkeypatch
):
    """The arm built to break: the reader recording 0.26.1 alone refuses the same
    project's tables with the release code and reads no row."""

    from exmergo_dex_core.maintain import elementary_layouts as layouts

    alone = {RELEASE: layouts.layouts()[RELEASE]}
    monkeypatch.setattr(layouts, "layouts", lambda: alone)
    monkeypatch.setattr(layouts, "READER_RELEASES", (RELEASE,))
    root, warehouse = _old_project(tmp_path, failing=["inv-3"])
    engine = _engine(root, warehouse)
    data = _data(engine.incidents())

    elementary = data["sources"]["elementary"]
    assert (elementary["status"], elementary["reason_code"]) == (
        "refused",
        "elementary_release_untested",
    )
    assert not [i for i in data["incidents"] if i["opening_source"] == "elementary"]
    assert list(engine.store._queries) == []


def test_a_0_16_4_pass_from_a_test_that_can_fail_at_zero_is_unobserved(
    tmp_path: Path,
):
    root, warehouse = _old_project(tmp_path, failing=["inv-3"])
    manifest = root / "target" / "manifest.json"
    document = json.loads(manifest.read_text())
    document["nodes"][TEST]["config"]["error_if"] = ">=0"
    manifest.write_text(json.dumps(document))
    result = _engine(root, warehouse).incidents()
    data = _data(result)

    assert data["sources"]["elementary"]["passes_unobserved"] == 2
    assert any("2 pass(es) read as unobserved" in w for w in result.warnings)
    [incident] = data["incidents"]
    # Both earlier passes were unobserved, so nothing dates the start.
    assert incident["first_observed"] == "unknown"


@pytest.mark.parametrize(
    ("condition", "holds"),
    [
        (None, False),
        ("!=0", False),
        ("!= 0", False),
        ("<>0", False),
        (">0", False),
        (">10", False),
        (">=1", False),
        ("=1", False),
        (">=0", True),
        ("=0", True),
        ("==0", True),
        ("<1", True),
        ("<=0", True),
        ("!=1", True),
        (">-1", True),
        ("> 0 or 1=1", True),
        ("{{ var('x') }}", True),
        ("", True),
    ],
)
def test_a_threshold_holds_at_zero_only_where_its_comparison_does(
    condition: str | None, holds: bool
):
    from exmergo_dex_core.maintain.incident_sources import holds_at_zero

    assert holds_at_zero(condition) is holds


def test_only_tests_whose_thresholds_fire_on_a_nonzero_count_mean_pass_at_zero():
    from exmergo_dex_core.maintain.incident_sources import zero_means_pass

    manifest = _manifest(elementary=False)
    manifest["nodes"][OTHER]["config"]["warn_if"] = "=0"
    manifest["nodes"][TEST]["config"].update(warn_if="!=0", error_if=">5")
    assert zero_means_pass(manifest) == {TEST}
