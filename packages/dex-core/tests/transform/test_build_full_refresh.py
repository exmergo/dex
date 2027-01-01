"""`transform build --full-refresh`: rebuild an incremental model whose logic
changed (#1015).

An incremental run only adds or merges rows, so a fixed model keeps what the
old logic wrote until it is rebuilt. These tests pin the flag through every
layer that has to agree on it: the argv dbt runs, the compile that prices it,
the summary that names what was rebuilt, and the evidence that records it.
"""

from __future__ import annotations

import importlib
import json
import subprocess
from pathlib import Path

import pytest
import yaml
from tests.transform.test_build import (
    _fake_runner_factory,
    _install_fake_pricing,
    _run,
    bigquery_project_dir,  # noqa: F401 -- a fixture, used by name
)

from exmergo_dex_core.transform.build import (
    DbtRunError,
    ProdTargetRefusedError,
    build,
    compile_estimate,
    full_refresh_nodes,
)

_NODES = {
    "model.dex_test.fct_events": {
        "resource_type": "model",
        "name": "fct_events",
        "config": {"materialized": "incremental"},
        "compiled_code": "select 1 as id",
    },
    "model.dex_test.fct_frozen": {
        "resource_type": "model",
        "name": "fct_frozen",
        "config": {"materialized": "incremental", "full_refresh": False},
        "compiled_code": "select 1 as id",
    },
    "model.dex_test.dim_users": {
        "resource_type": "model",
        "name": "dim_users",
        "config": {"materialized": "table"},
        "compiled_code": "select 1 as id",
    },
    "seed.dex_test.countries": {
        "resource_type": "seed",
        "name": "countries",
        "config": {"materialized": "seed"},
    },
    "snapshot.dex_test.users_snapshot": {
        "resource_type": "snapshot",
        "name": "users_snapshot",
        "config": {"materialized": "snapshot"},
        "compiled_code": "select 1 as id",
    },
}


def _write_artifacts(directory: Path, nodes: dict = _NODES) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )
    (directory / "run_results.json").write_text(
        json.dumps(
            {
                "results": [{"unique_id": uid, "status": "success"} for uid in nodes],
                "elapsed_time": 1.0,
            }
        ),
        encoding="utf-8",
    )


def _dbt(seen: list[list[str]]):
    """A fake dbt that writes the artifacts of a run where it was told to."""

    def runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
        seen.append(list(argv))
        _write_artifacts(Path(argv[argv.index("--target-path") + 1]))
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    return runner


def test_full_refresh_is_passed_to_dbt_build_after_the_selection(
    dbt_project_dir: Path,
):
    seen: list[list[str]] = []
    summary, _cost = build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=_dbt(seen),
        select="fct_events",
        full_refresh=True,
    )

    argv = seen[-1]
    assert argv[1] == "build"
    assert argv[-3:] == ["--select", "fct_events", "--full-refresh"]
    assert summary["success"] is True


def test_a_build_without_the_flag_never_full_refreshes(dbt_project_dir: Path):
    seen: list[list[str]] = []
    summary, _cost = build(
        dbt_project_dir, target="dev", confirmed=True, runner=_dbt(seen)
    )

    assert all("--full-refresh" not in argv for argv in seen)
    assert "full_refresh" not in summary


def test_a_full_refresh_is_still_dev_target_only(dbt_project_dir: Path):
    seen: list[list[str]] = []
    with pytest.raises(ProdTargetRefusedError):
        build(
            dbt_project_dir,
            target="prod",
            confirmed=True,
            runner=_dbt(seen),
            full_refresh=True,
        )
    assert seen == []


def test_the_summary_names_what_was_rebuilt_and_what_dbt_skipped(
    dbt_project_dir: Path,
):
    seen: list[list[str]] = []
    summary, _cost = build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=_dbt(seen),
        select="fct_events fct_frozen countries dim_users users_snapshot",
        full_refresh=True,
    )

    assert summary["full_refresh"] == {
        "requested": True,
        "models": ["fct_events"],
        "seeds": ["countries"],
        # Its own `full_refresh: false` makes dbt ignore the flag, so the rows
        # it keeps must not read as rebuilt.
        "not_refreshed": ["fct_frozen"],
        "success": True,
    }
    assert not any(
        "--full-refresh with no --select" in n for n in summary.get("notes", [])
    )


def test_an_unselected_full_refresh_warns_with_the_count(dbt_project_dir: Path):
    seen: list[list[str]] = []
    summary, _cost = build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=_dbt(seen),
        full_refresh=True,
    )

    note = next(n for n in summary["notes"] if "--full-refresh with no --select" in n)
    assert "1 incremental model and 1 seed" in note


def test_a_requested_full_refresh_skips_the_stale_seed_pre_step(
    dbt_project_dir: Path,
):
    """`dbt build --full-refresh` already rebuilds every seed it selects."""

    asked: list[list[str]] = []

    def relation_columns(names: list[str]) -> dict[str, list[str]]:
        asked.append(names)
        return {}

    seen: list[list[str]] = []
    build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=_dbt(seen),
        relation_columns=relation_columns,
        full_refresh=True,
    )

    assert asked == []
    assert [argv[1] for argv in seen] == ["build"]


def test_a_failed_full_refresh_reports_the_build_failure(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The seed pre-step's 'dbt seed --full-refresh failed' prefix is not
    borrowed for a requested refresh: the build is what failed."""

    _fake_runner_factory(monkeypatch, returncode=1, stdout="")
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "dev",
            "--full-refresh",
            "--confirm",
        ],
        capsys,
    )
    assert envelope["status"] == "error"
    assert envelope["errors"][0].startswith("dbt build failed")
    assert envelope["data"]["full_refresh"]["requested"] is True
    assert envelope["data"]["full_refresh"]["success"] is False


def test_the_cli_flag_reaches_dbt_and_the_evidence(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    calls = _fake_runner_factory(
        monkeypatch,
        on_run=lambda argv: _write_artifacts(
            Path(argv[argv.index("--target-path") + 1])
        ),
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "dev",
            "--select",
            "fct_events",
            "--full-refresh",
            "--confirm",
        ],
        capsys,
    )
    assert rc == 0, envelope
    builds = [c["argv"] for c in calls if c["argv"][1] == "build"]
    assert builds and "--full-refresh" in builds[-1]
    data = envelope["data"]
    assert data["full_refresh"]["models"] == ["fct_events"]
    assert data["evidence"]["invocation"]["full_refresh"] is True


def test_an_ordinary_build_records_no_full_refresh_in_its_evidence(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _fake_runner_factory(
        monkeypatch,
        on_run=lambda argv: _write_artifacts(
            Path(argv[argv.index("--target-path") + 1])
        ),
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["evidence"]["invocation"]["full_refresh"] is False


class _Estimator:
    dialect = "duckdb"

    def query_estimate(self, sql: str) -> float:
        return 10.0


def test_compile_estimate_compiles_the_full_rebuild(dbt_project_dir: Path):
    """`is_incremental()` renders false under `--full-refresh`, so the priced
    SQL is the full SELECT the build will run, not the batch."""

    seen: list[list[str]] = []
    artifacts = dbt_project_dir / "target" / "dex" / "dbt-test"
    total, per_node, notes, _complete, _excluded = compile_estimate(
        dbt_project_dir,
        _Estimator(),
        target="dev",
        runner=_dbt(seen),
        artifact_directory=artifacts,
        full_refresh=True,
    )

    assert seen[0][1] == "compile"
    assert "--full-refresh" in seen[0]
    assert Path(seen[0][seen[0].index("--target-path") + 1]) == artifacts
    assert any("priced as a full refresh" in n for n in notes)
    assert any("--full-refresh with no --select" in n for n in notes)
    assert total == sum(per_node.values())


def _install_package(project: Path, name: str) -> None:
    own = project / "dbt_packages" / name / "dbt_project.yml"
    own.parent.mkdir(parents=True)
    own.write_text(f'name: {name}\nversion: "0.26.1"\n', encoding="utf-8")
    macros = own.parent / "macros"
    macros.mkdir()
    (macros / "example.sql").write_text(
        "{% macro example() %}{{ return(1) }}{% endmacro %}\n", encoding="utf-8"
    )


def test_the_pricing_compile_tells_elementary_to_record_nothing(
    dbt_project_dir: Path,
):
    """A compile runs the package's hooks in the real project, and each one left
    a `compile` row in `dbt_invocations` (#1651). The build itself is a run the
    package should record, so it never carries the vars."""

    _install_package(dbt_project_dir, "elementary")
    seen: list[list[str]] = []
    compile_estimate(dbt_project_dir, _Estimator(), target="dev", runner=_dbt(seen))
    build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=_dbt(seen),
        approved_functions=frozenset({"approved_udf"}),
    )

    vars_ = {
        "edr_cli_run": True,
        "disable_dbt_invocation_autoupload": True,
    }
    assert [
        (argv[1], json.loads(argv[argv.index("--vars") + 1]))
        for argv in seen
        if "--vars" in argv
    ] == [("compile", vars_), ("compile", vars_)]
    assert seen[-1][1] == "build"


def test_the_pricing_compile_keeps_a_parse_cache_of_its_own(dbt_project_dir: Path):
    """dbt parses afresh when its vars change, so the compile that passes them and
    the build after it each find the cache they left last time."""

    _install_package(dbt_project_dir, "elementary")
    found: list[tuple[str, str | None]] = []

    def runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
        cache = Path(argv[argv.index("--target-path") + 1]) / "partial_parse.msgpack"
        kind = "pricing" if "--vars" in argv else "build"
        found.append((kind, cache.read_text("utf-8") if cache.exists() else None))
        cache.write_text(kind, encoding="utf-8")
        return _dbt([])(argv)

    for _ in range(2):
        compile_estimate(dbt_project_dir, _Estimator(), target="dev", runner=runner)
        build(dbt_project_dir, target="dev", confirmed=True, runner=runner)

    assert found[0] == ("pricing", None)
    assert all(left in (None, kind) for kind, left in found)
    assert {("pricing", "pricing"), ("build", "build")} <= set(found)


def test_a_templated_install_path_counts_as_installed(dbt_project_dir: Path):
    """Only dbt renders the path, so the directory cannot be looked into."""

    path = dbt_project_dir / "dbt_project.yml"
    path.write_text(
        path.read_text("utf-8")
        + "\npackages-install-path: \"{{ env_var('DBT_PKGS', 'x') }}\"\n",
        encoding="utf-8",
    )
    seen: list[list[str]] = []

    compile_estimate(dbt_project_dir, _Estimator(), target="dev", runner=_dbt(seen))

    assert any("--vars" in argv for argv in seen)


_QUIETED = (
    "{% if var('edr_cli_run', false) %} select 1 {% else %} select f() {% endif %}"
)
_ENABLED = {"enabled": "{{ not var('edr_cli_run', false) }}"}


@pytest.mark.parametrize(
    ("kind", "entry", "refused"),
    [
        ("nodes", {"resource_type": "model", "raw_code": _QUIETED}, True),
        ("macros", {"macro_sql": _QUIETED}, True),
        ("macros", {"macro_sql": _QUIETED, "package_name": "elementary"}, False),
        ("nodes", {"resource_type": "operation", "raw_code": _QUIETED}, False),
        ("disabled", [{"resource_type": "model", "raw_code": _QUIETED}], True),
        ("disabled", [{"raw_code": "select 1", "unrendered_config": _ENABLED}], True),
        ("nodes", {"raw_code": "select 1", "unrendered_config": _ENABLED}, True),
        ("disabled", [{"raw_code": _QUIETED, "package_name": "elementary"}], False),
    ],
)
def test_sql_that_reads_a_var_only_the_check_sets_is_refused(
    dbt_project_dir: Path, kind: str, entry: dict | list[dict], refused: bool
):
    """The check compiles with the vars and the build does not, so the SQL it
    approved would not be the SQL that runs."""

    _install_package(dbt_project_dir, "elementary")
    seen: list[list[str]] = []

    def runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
        done = _dbt(seen)(argv)
        path = Path(argv[argv.index("--target-path") + 1]) / "manifest.json"
        manifest = json.loads(path.read_text("utf-8"))
        manifest.setdefault(kind, {})["x.dex_test.reads"] = entry
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return done

    def run() -> None:
        build(
            dbt_project_dir,
            target="dev",
            confirmed=True,
            runner=runner,
            approved_functions=frozenset({"approved_udf"}),
        )

    if refused:
        with pytest.raises(DbtRunError, match=r"x\.dex_test\.reads reads the var"):
            run()
    else:
        run()
    assert ("build" in [argv[1] for argv in seen]) is not refused


def test_without_a_guard_a_var_read_costs_no_estimate(dbt_project_dir: Path):
    """No check approves the SQL here, so what it reads is no reason to refuse."""

    _install_package(dbt_project_dir, "elementary")
    seen: list[list[str]] = []

    def runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
        done = _dbt(seen)(argv)
        path = Path(argv[argv.index("--target-path") + 1]) / "manifest.json"
        manifest = json.loads(path.read_text("utf-8"))
        manifest["macros"] = {"macro.dex_test.reads": {"macro_sql": _QUIETED}}
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return done

    priced = compile_estimate(
        dbt_project_dir, _Estimator(), target="dev", runner=runner
    )

    assert priced.complete


def test_a_package_at_a_templated_path_does_not_stop_the_build(dbt_project_dir: Path):
    """Only dbt knows where its YAML is, and that is no reason to refuse it."""

    path = dbt_project_dir / "dbt_project.yml"
    path.write_text(
        path.read_text("utf-8")
        + "\npackages-install-path: \"{{ env_var('DBT_PKGS', 'x') }}\"\n",
        encoding="utf-8",
    )
    seen: list[list[str]] = []

    def runner(argv: list[str]) -> subprocess.CompletedProcess[str]:
        done = _dbt(seen)(argv)
        path = Path(argv[argv.index("--target-path") + 1]) / "manifest.json"
        manifest = json.loads(path.read_text("utf-8"))
        manifest.setdefault("disabled", {})["model.other.m"] = [
            {
                "raw_code": "select 1",
                "package_name": "other",
                "patch_path": "other://models/m.yml",
            }
        ]
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return done

    build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=runner,
        approved_functions=frozenset({"approved_udf"}),
    )

    assert seen[-1][1] == "build"


@pytest.mark.parametrize("where", ["properties", "project", "vars"])
def test_dbt_itself_shows_the_check_a_var_that_enables_a_model(
    tmp_path: Path, where: str
):
    """dbt 1.11, and 1.12 with the flag off, keeps only what a properties file
    rendered to, so the file is read. A plain ``vars:`` entry reads nothing."""

    pytest.importorskip("dbt.cli.main")
    pytest.importorskip("dbt.adapters.duckdb")
    config: dict = {
        "name": "shop",
        "version": "1.0",
        "profile": "shop",
        "flags": {"state_modified_compare_more_unrendered_values": False},
    }
    if where == "project":
        config["models"] = {"shop": {"off": {"+enabled": _ENABLED["enabled"]}}}
    if where == "vars":
        config["vars"] = {"edr_cli_run": False}
    target = {"type": "duckdb", "path": str(tmp_path / "dev.duckdb")}
    profile = {"shop": {"target": "dev", "outputs": {"dev": target}}}
    models = tmp_path / "models"
    models.mkdir()
    for path, content in (
        (tmp_path / "dbt_project.yml", config),
        (tmp_path / "profiles.yml", profile),
        (tmp_path / "packages.yml", {"packages": [{"local": "elementary"}]}),
    ):
        path.write_text(yaml.safe_dump(content), encoding="utf-8")
    for name in ("on", "off"):
        (models / f"{name}.sql").write_text("select 1 as id", encoding="utf-8")
    if where == "properties":
        (models / "off.yml").write_text(
            yaml.safe_dump({"models": [{"name": "off", "config": _ENABLED}]}),
            encoding="utf-8",
        )
    package = tmp_path / "dbt_packages" / "elementary"
    package.mkdir(parents=True)
    (package / "dbt_project.yml").write_text(
        "name: elementary\nversion: '1.0'\n", encoding="utf-8"
    )
    macros = package / "macros"
    macros.mkdir()
    (macros / "example.sql").write_text(
        "{% macro example() %}{{ return(1) }}{% endmacro %}\n", encoding="utf-8"
    )

    def run():
        return build(
            tmp_path,
            target="dev",
            confirmed=True,
            approved_functions=frozenset({"approved_udf"}),
        )

    if where == "vars":
        run()
    else:
        with pytest.raises(DbtRunError, match=r"model\.shop\.off reads the var"):
            run()


@pytest.mark.parametrize("package", [None, "dbt_utils"])
def test_the_pricing_compile_passes_no_vars_without_elementary(
    dbt_project_dir: Path, package: str | None
):
    if package:
        _install_package(dbt_project_dir, package)
    seen: list[list[str]] = []
    compile_estimate(dbt_project_dir, _Estimator(), target="dev", runner=_dbt(seen))

    assert seen
    assert not any("--vars" in argv for argv in seen)


def test_compile_estimate_without_the_flag_prices_the_batch(dbt_project_dir: Path):
    seen: list[list[str]] = []
    _total, _per_node, notes, _complete, _excluded = compile_estimate(
        dbt_project_dir,
        _Estimator(),
        target="dev",
        runner=_dbt(seen),
        artifact_directory=dbt_project_dir / "target" / "dex" / "dbt-test",
    )
    assert "--full-refresh" not in seen[0]
    assert not any("full refresh" in n for n in notes)


def test_full_refresh_nodes_reads_nothing_from_missing_artifacts(tmp_path: Path):
    assert full_refresh_nodes(tmp_path / "absent") == {
        "models": [],
        "seeds": [],
        "not_refreshed": [],
    }


def test_billed_full_refresh_prices_without_upper_bounds(
    bigquery_project_dir: Path,  # noqa: F811 -- the fixture imported above
    tmp_path: Path,
    capsys,
    monkeypatch,
):
    """A full refresh has no watermark filter left to prune, so no line is an
    upper bound, and the compile that priced it was told it is a refresh."""

    from exmergo_dex_core.envelope import Paradigm

    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=6_000_000_000.0,
        per_node={"stg_events": 6_000_000_000.0},
        confirmed=False,
        ceiling=10_000_000_000,
    )
    adapter.prunes_dynamic_bounds_at_run_time = True
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    priced: dict = {}

    def fake_estimate(project, adp, *, target, select=None, **kw):
        priced.update(kw)
        return build_module.BuildEstimate(
            6_000_000_000.0, {"stg_events": 6_000_000_000.0}, []
        )

    monkeypatch.setattr(build_module, "compile_estimate", fake_estimate)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--select",
            "stg_events",
            "--full-refresh",
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert rc == 0
    assert envelope["status"] == "needs_confirmation"
    assert priced["full_refresh"] is True
    assert "upper_bounds" not in envelope["data"]


def test_a_model_that_keeps_its_batch_filter_is_still_an_upper_bound(
    bigquery_project_dir: Path,  # noqa: F811 -- the fixture imported above
    tmp_path: Path,
    capsys,
    monkeypatch,
):
    """`full_refresh: false` keeps the incremental branch under --full-refresh,
    so that model's line is still priced unpruned and still named."""

    from tests.transform.test_build import _write_incremental_artifacts

    from exmergo_dex_core.envelope import Paradigm

    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=7_000_000_000.0,
        per_node={"stg_events": 6_000_000_000.0, "dim_customers": 1_000_000_000.0},
        confirmed=False,
        ceiling=10_000_000_000,
    )
    adapter.prunes_dynamic_bounds_at_run_time = True
    # What the compile leaves for a node that kept its watermark filter.
    _write_incremental_artifacts(bigquery_project_dir)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--full-refresh",
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert rc == 0
    assert set(envelope["data"]["upper_bounds"]) == {"stg_events"}


def test_the_billed_verify_pricing_is_told_what_the_refresh_rebuilds(
    bigquery_project_dir: Path,  # noqa: F811 -- the fixture imported above
    tmp_path: Path,
    capsys,
    monkeypatch,
):
    """The wiring #1020 depends on: the count of a rebuilt model's parent has to
    reach the one estimate the caller confirms."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"events": 1000.0},
        confirmed=False,
        ceiling=10_000_000_000,
    )
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    verify_module = importlib.import_module("exmergo_dex_core.transform.verify")
    monkeypatch.setattr(
        build_module,
        "compile_estimate",
        lambda *a, **k: build_module.BuildEstimate(1000.0, {"events": 1000.0}, []),
    )
    monkeypatch.setattr(
        build_module, "compiled_model_ids", lambda *a: {"model.p.events"}
    )
    monkeypatch.setattr(
        build_module,
        "full_refresh_nodes",
        lambda _dir: {"models": ["events"], "seeds": [], "not_refreshed": []},
    )
    seen: dict = {}

    def spy(_adapter, _project, *, scope, recomputed=()):
        seen["recomputed"] = list(recomputed)
        return 0.0, []

    monkeypatch.setattr(verify_module, "price_verification", spy)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--select",
            "events",
            "--full-refresh",
            "--verify",
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert seen["recomputed"] == ["events"]
