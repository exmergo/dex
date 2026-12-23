"""`transform build` gating: confirm handshake, prod refusal, sanitized summary."""

from __future__ import annotations

import importlib
import json
import os
import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml
from tests.dbt_artifacts import dex_target

from exmergo_dex_core.cli import main
from exmergo_dex_core.envelope import Paradigm


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    return rc, json.loads(out)


@pytest.fixture
def bigquery_project_dir(dbt_project_dir: Path) -> Path:
    """The shared dbt project, retyped to a BigQuery dev target.

    The billed-paradigm tests drive `--connector bigquery` for its cost gate, and
    the dev-target preflight now (correctly) refuses a build whose profile names a
    different adapter than the connector governing it. So the profile has to say
    what the test claims it is.
    """

    (dbt_project_dir / "profiles.yml").write_text(
        "dex_test:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: bigquery\n"
        "      method: oauth\n"
        "      project: dex-test\n"
        "      dataset: dbt_dev\n"
        "    prod:\n"
        "      type: bigquery\n"
        "      method: oauth\n"
        "      project: dex-test\n"
        "      dataset: prod\n",
        encoding="utf-8",
    )
    return dbt_project_dir


@pytest.fixture
def forbid_dbt(monkeypatch: pytest.MonkeyPatch):
    """Fail the test if the gate lets a dbt subprocess launch."""

    # importlib rather than attribute access: the transform package re-exports
    # the build *function* under the same name as the module.
    build_module = importlib.import_module("exmergo_dex_core.transform.build")

    def exploded(timeout: float, cwd):
        def run(argv: list[str]):
            raise AssertionError(f"dbt was invoked through the gate: {argv}")

        return run

    monkeypatch.setattr(build_module, "_default_runner", exploded)


def test_unconfirmed_build_on_free_local_runs_without_a_handshake_warning(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Issue #197 and #1520: a confirm handshake is emitted only where spend
    is possible. DuckDB is free, so an unconfirmed build runs rather than
    asking the caller to confirm spending nothing, and the envelope does not
    carry a warning about the skipped ask."""

    _fake_runner_factory(monkeypatch, returncode=0)
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--target", "dev"], capsys
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["cost"]["paradigm"] == "free_local"
    assert envelope["cost"]["estimate"] == 0.0
    assert not any("no confirm handshake" in w for w in envelope["warnings"])


def test_confirmed_build_on_free_local_carries_no_skipped_handshake_note(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Passing --confirm on a free connector does no harm, and nothing was
    actually skipped that is worth a note about."""

    _fake_runner_factory(monkeypatch, returncode=0)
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
    assert envelope["status"] == "ok"
    assert not any("no confirm handshake" in w for w in envelope["warnings"])


@pytest.mark.parametrize("target", ["prod", "production", "PRD", "live"])
def test_prod_target_is_refused_even_confirmed(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt, target: str
):
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            target,
            "--confirm",
            "--budget",
            "1",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "prod" in envelope["errors"][0].lower() or "dev" in envelope["errors"][0]


def test_configured_prod_target_is_still_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    dex_dir = tmp_path / ".dex"
    dex_dir.mkdir()
    (dex_dir / "config.yml").write_text("dbt_target: prod\n", encoding="utf-8")
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm"], capsys
    )
    assert rc == 1
    assert envelope["status"] == "error"


def test_the_declared_production_target_is_refused_by_name(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    """`dbt_prod_target` (#1462) is refused even where its name looks like
    nothing production and the allowlist of dev targets would take it."""

    dex_dir = tmp_path / ".dex"
    dex_dir.mkdir()
    (dex_dir / "config.yml").write_text(
        "dbt_target: ci\ndbt_prod_target: analytics\n", encoding="utf-8"
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "analytics",
            "--confirm",
        ],
        capsys,
    )
    assert rc == 1
    assert "dbt_prod_target" in envelope["errors"][0]


def test_the_guard_refuses_the_production_target_before_the_configured_one():
    from exmergo_dex_core.transform.build import (
        ProdTargetRefusedError,
        assert_dev_target,
    )

    with pytest.raises(ProdTargetRefusedError, match="dbt_prod_target"):
        assert_dev_target("Analytics", "analytics", prod="analytics")
    assert assert_dev_target("ci", "ci", prod="analytics") == "ci"


def test_non_dev_target_is_refused(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "staging",
            "--confirm",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"


def _fake_runner_factory(
    monkeypatch,
    *,
    returncode: int = 0,
    stdout: str = "",
    stderr: str = "",
    run_results_json: tuple[Path, str] | None = None,
    on_run=None,
    raise_exc: Exception | None = None,
):
    """Replace _default_runner with a recorder returning a canned dbt result.

    ``run_results_json``, when given, is written only once the fake ``run()``
    is actually invoked -- matching real dbt, which writes the artifact as
    part of running rather than beforehand (`build()` clears any stale one
    right before invocation, so pre-seeding it ahead of the call would just
    have it deleted unread).

    ``on_run(argv)``, when given, runs first on every invocation: it is how a
    fake dbt writes into a fake warehouse, the way a real build changes what
    an adapter listed before it ran.
    """

    import subprocess

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    calls: list[dict] = []

    def fake(timeout: float, cwd, env=None):
        def run(argv: list[str]):
            calls.append({"argv": argv, "cwd": cwd, "env": env})
            if on_run is not None:
                on_run(argv)
            if run_results_json is not None:
                path, content = run_results_json
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(content, encoding="utf-8")
            if raise_exc is not None:
                raise raise_exc
            return subprocess.CompletedProcess(
                args=argv, returncode=returncode, stdout=stdout, stderr=stderr
            )

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake)
    return calls


def test_build_pins_cwd_to_the_project_dir(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    calls = _fake_runner_factory(monkeypatch, returncode=0)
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
    assert len(calls) == 1
    assert Path(calls[0]["cwd"]) == dbt_project_dir


def test_build_failure_error_names_the_first_dbt_message(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    first = "Compilation Error in model kpi_x: something specific went wrong"
    huge = "Traceback (most recent call last):\n" + ("  frame line\n" * 400)
    lines = [
        json.dumps({"info": {"level": "error", "msg": first}}),
        json.dumps({"info": {"level": "error", "msg": first}}),  # duplicate
        json.dumps({"info": {"level": "error", "msg": huge}}),
    ]
    _fake_runner_factory(monkeypatch, returncode=1, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == f"dbt build failed: {first}"
    # The duplicate is gone: the first message rides in errors and appears
    # nowhere in warnings.
    assert all(first not in w for w in envelope["warnings"])
    # The traceback collapsed to its first line, capped.
    assert all(len(w) <= 450 for w in envelope["warnings"])
    assert all("frame line" not in w for w in envelope["warnings"])
    # Trimming happened, so the full-log pointer is present.
    assert any("logs" in w and "dbt.log" in w for w in envelope["warnings"])


def test_build_failure_error_skips_deprecation_warnings_for_the_real_cause(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Regression for #50: a dbt 1.11 deprecation notice logs before the real
    failure on every normally-authored project, and must not win errors[0]."""

    real_error = (
        'Database error while listing schemas in database "NOPE_MISSING_DB"\n'
        "  Database Error\n"
        "    002043 (02000): SQL compilation error:\n"
        "    Object does not exist, or operation cannot be performed."
    )
    lines = [
        json.dumps(
            {
                "info": {
                    "level": "warn",
                    "name": "PropertyMovedToConfigDeprecation",
                    "msg": "[WARNING][PropertyMovedToConfigDeprecation]: "
                    "Deprecated functionality",
                }
            }
        ),
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "MainEncounteredError",
                    "msg": real_error,
                }
            }
        ),
    ]
    _fake_runner_factory(monkeypatch, returncode=2, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == (
        "dbt build failed: Database error while listing schemas in database "
        '"NOPE_MISSING_DB"'
    )
    assert any("PropertyMovedToConfigDeprecation" in w for w in envelope["warnings"])


def test_build_failure_names_the_cause_behind_a_per_node_database_error(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Regression for #76: a per-node `Database/Runtime/Compilation Error in
    <node> (<path>)` header (dbt_common's DbtRuntimeError.__str__ shape, the
    same on every adapter) carries no cause of its own -- the real one is the
    next line. Shape confirmed against a real `dbt build --log-format json`
    failure, not hand-guessed."""

    real_error = (
        "Runtime Error in model my_model (models/staging/my_model.sql)\n"
        "  Argument 2 to JSON_VALUE must be a constant expression\n"
        "  compiled code at target/run/dex_test/models/staging/my_model.sql"
    )
    lines = [
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "LogModelResult",
                    "msg": "1 of 1 ERROR creating sql view model my_model ... "
                    "[ERROR in 0.12s]",
                }
            }
        ),
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "RunResultFailure",
                    "msg": "Failure in model my_model (models/staging/my_model.sql)",
                }
            }
        ),
        json.dumps(
            {"info": {"level": "error", "name": "RunResultError", "msg": real_error}}
        ),
    ]
    _fake_runner_factory(monkeypatch, returncode=1, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == (
        "dbt build failed: Runtime Error in model my_model "
        "(models/staging/my_model.sql): Argument 2 to JSON_VALUE must be a "
        "constant expression"
    )
    # The uninformative progress line and bare failure header are demoted to
    # warnings, not lost, and not mistaken for the cause.
    assert any("Failure in model my_model" in w for w in envelope["warnings"])
    assert any("ERROR creating" in w for w in envelope["warnings"])


def test_build_failure_names_the_cause_behind_a_whole_run_fatal(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """A whole-invocation fatal (no node ever ran) is wrapped by dbt's own
    top-level handler in "Encountered an error:", then by each nested
    exception level in a bare "<Type> Error" -- confirmed against a real `dbt
    build` failure (a division-by-zero in a profile Jinja expression)."""

    real_error = (
        "Encountered an error:\n"
        "Runtime Error\n"
        "  Compilation Error\n"
        "    Could not render {{ 1/0 }}: division by zero"
    )
    lines = [
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "MainEncounteredError",
                    "msg": real_error,
                }
            }
        ),
    ]
    _fake_runner_factory(monkeypatch, returncode=2, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == (
        "dbt build failed: Encountered an error: Could not render {{ 1/0 }}: "
        "division by zero"
    )


def test_build_failure_surfaces_validation_error_details(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Pydantic validation errors include the field and rule that failed on
    the lines following the header; keeping only the generic header left the
    cause hidden (issue #727)."""

    real_error = (
        "Encountered an error:\n"
        "1 validation error for PydanticSemanticModel\n"
        "node_relation -> relation_name\n"
        "  none is not an allowed value (type=type_error.none.not_allowed)"
    )
    lines = [
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "MainEncounteredError",
                    "msg": real_error,
                }
            }
        ),
    ]
    _fake_runner_factory(monkeypatch, returncode=2, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == (
        "dbt build failed: Encountered an error: 1 validation error for "
        "PydanticSemanticModel: node_relation -> relation_name: "
        "none is not an allowed value (type=type_error.none.not_allowed)"
    )


def test_build_failure_message_strips_ansi_color_codes(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """dbt colors console messages even under --log-format json; the escapes
    are noise once that text crosses into the JSON envelope."""

    lines = [
        json.dumps(
            {
                "info": {
                    "level": "error",
                    "name": "RunResultFailure",
                    "msg": "\x1b[31mFailure in model x (models/x.sql)\x1b[0m",
                }
            }
        ),
    ]
    _fake_runner_factory(monkeypatch, returncode=1, stdout="\n".join(lines))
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
    assert rc == 1
    assert envelope["errors"][0] == (
        "dbt build failed: Failure in model x (models/x.sql)"
    )
    assert "\x1b" not in envelope["errors"][0]


def test_build_ignores_a_stale_run_results_json_from_a_prior_invocation(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Regression for #76: a whole-invocation fatal (e.g. a Jinja context
    error) dies before dbt ever reaches node execution, so it never rewrites
    target/run_results.json. A stale one left over from a prior successful
    build must not be reported as this invocation's node results -- verified
    against real dbt behavior (its mtime is untouched by such a failure)."""

    target_dir = dex_target(dbt_project_dir)
    target_dir.mkdir(parents=True, exist_ok=True)
    (target_dir / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {
                        "unique_id": "model.dex_test.stg_customers",
                        "status": "success",
                        "execution_time": 1.23,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    # A fatal that never touches run_results.json: empty stdout, no node ever
    # ran, matching a real whole-invocation compile/parse-time crash.
    _fake_runner_factory(monkeypatch, returncode=2, stdout="")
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
    assert rc == 1
    assert envelope["data"]["nodes"] == []
    assert envelope["data"]["counts"] == {}


def test_missing_dev_db_with_sources_is_an_actionable_error(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    (dbt_project_dir / "models" / "staging" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n      - name: customers\n",
        encoding="utf-8",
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
    assert rc == 1
    assert "seed" in envelope["errors"][0]
    assert "dev.duckdb" in envelope["errors"][0]


def test_missing_dev_db_without_sources_only_warns(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _fake_runner_factory(monkeypatch, returncode=0)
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
    assert envelope["status"] == "ok"
    assert any("does not exist" in w for w in envelope["warnings"])


@pytest.mark.parametrize("function_guard", [False, True])
def test_confirmed_dev_build_runs_dbt_for_real(
    dbt_project_dir: Path, tmp_path: Path, capsys, function_guard
):
    pytest.importorskip("dbt.cli.main")
    if function_guard:
        import yaml

        config_path = tmp_path / ".dex/config.yml"
        config_path.parent.mkdir(exist_ok=True)
        config = yaml.safe_load(config_path.read_text()) if config_path.exists() else {}
        config["guards"] = {"approved_functions": ["approved_udf"]}
        config_path.write_text(yaml.safe_dump(config))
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
    assert envelope["status"] == "ok"
    assert envelope["data"]["success"] is True
    assert envelope["data"]["target"] == "dev"
    node_names = {n["name"] for n in envelope["data"]["nodes"]}
    assert "stg_customers" in node_names
    assert (
        envelope["data"]["counts"].get("success", 0)
        + envelope["data"]["counts"].get("pass", 0)
        >= 2
    )  # the model and its not_null test
    # No raw dbt log text in data: only the structured summary keys, plus the
    # typed evidence and the outcome lifted out of it.
    assert set(envelope["data"]) == {
        "target",
        "success",
        "returncode",
        "nodes",
        "counts",
        "outcome",
        "evidence",
        "verification",
        # The assumptions the built models declare (#491); empty here, since the
        # fixture project declares none.
        "decisions",
        # Where dbt wrote this build's artifacts (#1014).
        "artifact_directory",
        # The bounded lead, ahead of every unbounded list (#855).
        "completion",
    }
    assert next(iter(envelope["data"])) == "completion"
    completion = envelope["data"]["completion"]
    assert completion["outcome"] == envelope["data"]["outcome"]
    # No plan was named, so nothing says which nodes were the point.
    assert completion["deliverables"]["coverage"] == "unknown"
    # The not_null test passed, so the model's rows were checked by something.
    assert "stg_customers" in completion["assurance"]["asserted"]["names"]
    assert envelope["data"]["decisions"] == []
    # `success` is dbt's exit code; `outcome` is whether anything was validated,
    # and this run built real nodes against current artifacts.
    assert envelope["data"]["outcome"] == "validated"
    evidence = envelope["data"]["evidence"]
    assert set(evidence) == {
        "outcome",
        "invocation",
        "selection",
        "digests",
        "generated",
        "errors",
        "nodes",
        "stale_artifacts",
        "plan_drift",
    }
    # No plan was named, so there is no coverage to report and the key is absent
    # rather than empty.
    assert "coverage" not in evidence
    assert evidence["selection"]["empty"] is False
    assert "stg_customers" in evidence["selection"]["matched"]
    # Present and negative rather than absent: a build that did not verify and
    # one that verified and found nothing are different answers.
    assert envelope["data"]["verification"]["ran"] is False
    assert "--verify" in envelope["data"]["verification"]["reason"]


def test_relative_profile_path_resolves_against_project(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """A relative duckdb path in profiles.yml must land in the project dir, not
    wherever the caller's shell happened to be (the stray-database defect)."""

    pytest.importorskip("dbt.cli.main")
    (dbt_project_dir / "profiles.yml").write_text(
        "dex_test:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: duckdb\n"
        "      path: dev-rel.duckdb\n",
        encoding="utf-8",
    )
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)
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
    assert (dbt_project_dir / "dev-rel.duckdb").exists()
    assert not (elsewhere / "dev-rel.duckdb").exists()


def test_build_paths_are_absolute_from_a_relative_project_dir(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """A relative project dir must not double against the cwd we pin. dbt resolves
    --project-dir against the process cwd, and the runner pins that cwd to the
    project; a relative --project-dir would resolve to project/project and fail."""

    import subprocess

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    captured: dict = {}

    def runner(argv: list[str]):
        captured["argv"] = argv
        return subprocess.CompletedProcess(
            args=argv, returncode=0, stdout="", stderr=""
        )

    monkeypatch.chdir(tmp_path)
    summary, _cost = build_module.build(
        "analytics",  # relative to the pinned cwd (tmp_path)
        target="dev",
        confirmed=True,
        runner=runner,
    )
    assert summary["success"] is True

    argv = captured["argv"]
    project_arg = Path(argv[argv.index("--project-dir") + 1])
    profiles_arg = Path(argv[argv.index("--profiles-dir") + 1])
    assert project_arg.is_absolute()
    assert profiles_arg.is_absolute()
    assert project_arg == dbt_project_dir.resolve()
    # The doubling bug would have produced .../analytics/analytics.
    assert project_arg.parent.name != "analytics"


def test_shadow_parse_profiles_dir_is_absolute_from_a_relative_project(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """The define-time parse gate had the same doubling on --profiles-dir: its cwd
    is an absolute shadow tempdir, so a relative --profiles-dir pointing at the
    real project would resolve against the shadow and fail."""

    pytest.importorskip("dbt.cli.main")
    import subprocess

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    captured: dict = {}

    def runner(argv: list[str]):
        captured["argv"] = argv
        return subprocess.CompletedProcess(
            args=argv, returncode=0, stdout="", stderr=""
        )

    monkeypatch.chdir(tmp_path)
    result = build_module.shadow_parse("analytics", [], target="dev", runner=runner)
    assert result["available"] is True

    argv = captured["argv"]
    assert Path(argv[argv.index("--project-dir") + 1]).is_absolute()
    assert Path(argv[argv.index("--profiles-dir") + 1]).is_absolute()


def test_relative_project_dir_builds_without_path_doubling(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """End-to-end proof of the blocking defect: a config-pinned relative
    dbt_project_dir and a relative repo-root build green, no 'Path ... does not
    exist' from a doubled --project-dir."""

    pytest.importorskip("dbt.cli.main")
    dex_dir = tmp_path / ".dex"
    dex_dir.mkdir()
    (dex_dir / "config.yml").write_text(
        "dbt_project_dir: analytics\n", encoding="utf-8"
    )
    monkeypatch.chdir(tmp_path)
    rc, envelope = _run(
        ["--repo-root", ".", "transform", "build", "--target", "dev", "--confirm"],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["data"]["success"] is True


# --- billed connectors (BigQuery): the ceiling binds, spend is ledgered --------


@dataclass
class _CountResult:
    """One row of ``dex_rows_<n>`` aliases, as the batched count returns it."""

    columns: list[str]
    cells: list[list[int]]


def _install_fake_pricing(
    monkeypatch,
    *,
    connector: str,
    paradigm,
    estimate: float | None,
    per_node: dict,
    confirmed: bool,
    ceiling: float | None,
    describe=None,
    translate=None,
    notes: list[str] = (),
    store=None,
    session_ceiling: float | None = None,
    objects: list | None = None,
    query_estimate: float = 0.0,
    counts: list[int] = (),
    excluded: tuple[str, ...] = (),
    estimate_quality=None,
):
    """Make ``cmd_build`` price a billed build without a real warehouse.

    Replaces the adapter open with a fake carrying a real ``CostGate``, stubs
    ``compile_estimate`` so no dbt compile or dry-run runs, and neutralizes the
    dev-target check (which would otherwise open its own connection). Returns the
    fake adapter, whose ``.closed`` records that ``cmd_build`` closed it.

    ``excluded`` names the nodes the stubbed compile could not price, and
    ``estimate_quality`` is what the connector declares, so the build's own
    completeness verdict (#1099) is exercised over BigQuery's ``exact``.

    ``objects``/``query_estimate``/``counts`` are what a ``--verify`` run needs
    on top: the catalog the sweep resolves its relations against, the dry-run
    price of the batched count statement, and what that statement returns. A
    build that does not verify touches none of them.
    """

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.guards.cost_guard import CostGate, ledger_field, utc_day_start
    from exmergo_dex_core.transform import dev_target

    build_module = importlib.import_module("exmergo_dex_core.transform.build")

    class FakeAdapter:
        def __init__(self):
            self.paradigm = paradigm
            self.name = connector
            # With a store, the gate is wired the way `new_cost_gate` wires a
            # real one (live reader, record hook, the store's own lock) so the
            # reservation a build holds while dbt runs is exercised. Without one
            # it stays the plain snapshot gate the pricing tests want.
            self.cost_gate = CostGate(
                paradigm=paradigm,
                ceiling=ceiling,
                session_ceiling=session_ceiling,
                session_spent=(
                    0.0
                    if store is None
                    else (
                        lambda: store.spend_since(
                            utc_day_start(),
                            field=ledger_field(paradigm),
                            connector=connector,
                        )
                    )
                ),
                confirmed=confirmed,
                connector=connector,
                command="transform build",
                record=None if store is None else store.append_spend_log,
                lock=None if store is None else store.spend_lock,
            )
            self.closed = False
            self.queries: list[str] = []
            self.estimated: list[str] = []

        dialect = "bigquery"

        def query_estimate(self, sql):
            # compile_estimate is stubbed, so the only statement priced through
            # here is `--verify`'s batched row count.
            self.estimated.append(sql)
            return query_estimate

        def list_objects(self, *, include_views: bool = True):
            return list(objects or [])

        def run_query(self, sql, max_rows=None, timeout_seconds=None):
            self.queries.append(sql)
            self.cost_gate.charge(query_estimate)
            self.cost_gate.record_billed(query_estimate)
            return _CountResult(
                columns=[f"dex_rows_{i}" for i in range(len(counts))],
                cells=[list(counts)],
            )

        def close(self):
            self.closed = True

    adapter = FakeAdapter()
    if estimate_quality is not None:
        # Declared the way a real adapter declares it, on the adapter and on
        # the gate it owns (`connect` wires the second from the first).
        adapter.estimate_quality = estimate_quality
        adapter.cost_gate.estimate_quality = estimate_quality
    if describe is not None:
        adapter.describe_estimate = describe
    if translate is not None:
        adapter.compute_spend_translation = translate

    def _fake_adapter(self, command=None, **kw):
        self._adapter_instance = adapter
        return adapter

    monkeypatch.setattr(DexEngine, "_adapter", _fake_adapter)
    monkeypatch.setattr(
        build_module,
        "compile_estimate",
        lambda project, adp, *, target, select=None, **kw: build_module.BuildEstimate(
            estimate,
            dict(per_node),
            list(notes),
            complete=not excluded,
            excluded=tuple(excluded),
        ),
    )
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    return adapter


def test_billed_build_unconfirmed_needs_confirmation_with_estimate(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The build is priced upfront (a free `dbt compile` dry-run of each node),
    so the confirm handshake carries a real byte estimate, not a null."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=False,
        ceiling=100_000_000,
    )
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
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0
    assert envelope["status"] == "needs_confirmation"
    assert envelope["cost"]["paradigm"] == "bytes_scanned"
    assert envelope["cost"]["estimate"] == 5_000_000.0
    assert envelope["cost"]["ceiling"] == 100_000_000
    # BigQuery has no describe_estimate, so the default bytes payload is used.
    assert envelope["data"]["estimated_bytes"] == 5_000_000.0
    assert envelope["data"]["per_table_bytes"]["stg_customers"] == 5_000_000.0


_WATERMARKED_EVENTS = (
    "select * from `p`.`raw`.`events`\n"
    "where event_date >= (select date_sub(max(event_date), interval 3 day) "
    "from `p`.`dev`.`stg_events`)"
)


def _write_incremental_artifacts(project: Path) -> None:
    """The compile artifacts of a build with one watermarked incremental model
    beside a plain table, as `dbt compile` leaves them once the incremental
    relation exists (so its `is_incremental()` branch is rendered)."""

    nodes = {
        "model.p.stg_events": {
            "resource_type": "model",
            "name": "stg_events",
            "compiled_code": _WATERMARKED_EVENTS,
            "config": {"materialized": "incremental"},
        },
        "model.p.dim_customers": {
            "resource_type": "model",
            "name": "dim_customers",
            "compiled_code": "select * from `p`.`raw`.`customers`",
            "config": {"materialized": "table"},
        },
    }
    _write_manifest(project, nodes)
    (dex_target(project) / "run_results.json").write_text(
        json.dumps({"results": [{"unique_id": uid} for uid in nodes]}),
        encoding="utf-8",
    )


def test_billed_build_marks_a_watermarked_incremental_line_an_upper_bound(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Issue #323: a dry run cannot prune on a watermark computed by a subquery,
    so the incremental line prices the whole history while the job bills the
    window. The ask keeps the number and says which lines are upper bounds."""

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
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert rc == 0
    assert envelope["status"] == "needs_confirmation"
    # The breakdown is unchanged: an upper bound is still what to reserve.
    assert envelope["data"]["per_table_bytes"]["stg_events"] == 6_000_000_000.0
    assert set(envelope["data"]["upper_bounds"]) == {"stg_events"}
    assert "event_date" in envelope["data"]["upper_bounds"]["stg_events"]
    note = next(n for n in envelope["data"]["notes"] if "upper bounds" in n)
    assert "stg_events" in note and "6,000,000,000" in note
    assert "dim_customers" not in note


def test_over_ceiling_build_refusal_names_its_upper_bound_lines(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The refusal is what an operator acts on, so it has to tell an
    over-estimate from a genuinely expensive build (#323)."""

    from exmergo_dex_core.envelope import Paradigm

    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=7_000_000_000.0,
        per_node={"stg_events": 6_000_000_000.0, "dim_customers": 1_000_000_000.0},
        confirmed=True,
        ceiling=5_000_000_000,
    )
    adapter.prunes_dynamic_bounds_at_run_time = True
    _write_incremental_artifacts(bigquery_project_dir)
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
            "--budget",
            "5000000000",
        ],
        capsys,
    )
    assert envelope["status"] == "error"
    message = " ".join(str(e) for e in envelope["errors"])
    assert "upper bounds" in message and "stg_events" in message


def test_build_marks_no_upper_bound_where_the_estimator_prunes_dynamically(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Only a connector that says its estimate cannot prune a dynamic bound gets
    the label; elsewhere the same SQL carries no claim about its line."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=7_000_000_000.0,
        per_node={"stg_events": 6_000_000_000.0, "dim_customers": 1_000_000_000.0},
        confirmed=False,
        ceiling=10_000_000_000,
    )
    _write_incremental_artifacts(bigquery_project_dir)
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert envelope["status"] == "needs_confirmation"
    assert "upper_bounds" not in envelope["data"]


def test_billed_build_surfaces_estimate_quality_on_compute_time(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Compute-time connectors price via a heuristic; the handshake carries the
    honest `estimate_quality` label the connector's describe_estimate returns."""

    from exmergo_dex_core.envelope import Paradigm

    def describe(estimate, per_table=None):
        return {
            "estimated_seconds": estimate,
            "estimate_quality": "heuristic",
            "per_table_seconds": per_table or {},
        }

    _install_fake_pricing(
        monkeypatch,
        connector="snowflake",
        paradigm=Paradigm.COMPUTE_TIME,
        estimate=42.0,
        per_node={"stg_customers": 42.0},
        confirmed=False,
        ceiling=600,
        describe=describe,
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "snowflake",
            "transform",
            "build",
            "--target",
            "dev",
            "--budget",
            "600",
        ],
        capsys,
    )
    assert rc == 0
    assert envelope["status"] == "needs_confirmation"
    assert envelope["cost"]["paradigm"] == "compute_time"
    assert envelope["cost"]["estimate"] == 42.0
    assert envelope["data"]["estimated_seconds"] == 42.0
    assert envelope["data"]["estimate_quality"] == "heuristic"


def test_clickhouse_cloud_build_uses_compute_time_and_translates_settled_seconds(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    from exmergo_dex_core.envelope import Paradigm

    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: clickhouse\n"
        "clickhouse:\n"
        "  deployment: cloud\n"
        "  compute_unit_price_usd: 0.29846\n",
        encoding="utf-8",
    )
    _install_fake_pricing(
        monkeypatch,
        connector="clickhouse",
        paradigm=Paradigm.COMPUTE_TIME,
        estimate=1.0,
        per_node={"stg_customers": 1.0},
        confirmed=True,
        ceiling=60,
        translate=lambda seconds: {
            "compute_unit_hours_billed": seconds * 2 / 3600,
            "usd_billed": seconds * 2 / 3600 * 0.29846,
        },
    )
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 18.0,
                    "adapter_response": {},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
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
            "--budget",
            "60",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["cost"]["paradigm"] == "compute_time"
    spend = envelope["data"]["spend"]
    assert spend["seconds_billed"] == 18.0
    assert spend["compute_unit_hours_billed"] == pytest.approx(0.01)
    assert spend["usd_billed"] == pytest.approx(0.0029846)


def test_clickhouse_cloud_build_fails_closed_before_dbt_without_live_capacity(
    bigquery_project_dir: Path,
    tmp_path: Path,
    capsys,
    monkeypatch,
    forbid_dbt,
):
    from exmergo_dex_core.envelope import Paradigm

    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: clickhouse\nclickhouse:\n  deployment: cloud\n",
        encoding="utf-8",
    )

    def missing_capacity(_seconds):
        raise RuntimeError("capacity could not be proved")

    _install_fake_pricing(
        monkeypatch,
        connector="clickhouse",
        paradigm=Paradigm.COMPUTE_TIME,
        estimate=1.0,
        per_node={"stg_customers": 1.0},
        confirmed=True,
        ceiling=60,
        translate=missing_capacity,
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
            "--budget",
            "60",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["cost"]["paradigm"] == "compute_time"
    assert "capacity could not be proved" in envelope["errors"][0]


def test_billed_build_degrades_to_no_estimate_when_connection_unavailable(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch, forbid_dbt
):
    """dex discovers its own connection separately from dbt's profile, so a
    connection dex cannot open must not break a build dbt could run: pricing
    degrades to no estimate with a note, and the gate still binds."""

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform import dev_target

    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])

    def boom(self, command=None, **_kw):
        raise RuntimeError("no application default credentials")

    monkeypatch.setattr(DexEngine, "_adapter", boom)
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
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0
    assert envelope["status"] == "needs_confirmation"
    assert envelope["cost"]["estimate"] is None
    assert any("could not price" in w for w in envelope["warnings"])


def test_billed_build_without_a_budget_is_refused(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=None,
    )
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
            "--confirm",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "--budget" in envelope["errors"][0]


def test_billed_build_sums_bytes_billed_into_the_ledger(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    import json as json_mod

    from exmergo_dex_core.envelope import Paradigm

    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    target_dir = dex_target(bigquery_project_dir)
    run_results = json_mod.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 1000},
                },
                {
                    "unique_id": "model.dex_test.mart_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 2000},
                },
            ]
        }
    )
    # compile_estimate is stubbed, so the fake runner only serves the dbt build.
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(target_dir / "run_results.json", run_results),
    )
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    # The confirmed run's envelope carries the preflight estimate and the actual.
    assert envelope["cost"]["estimate"] == 5_000_000.0
    # Issue #276: spend lives at `data.spend` and nowhere else. `transform build`
    # used to also stamp a top-level `data.bytes_billed` that no other billed
    # command carried, so a caller reading that key saw a build's spend and read
    # `maintain check`'s missing key as zero.
    assert "bytes_billed" not in envelope["data"]
    assert any("maximum_bytes_billed" in w for w in envelope["warnings"])
    ledger = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    entry = json_mod.loads(ledger[-1])
    assert entry["command"] == "transform build"
    assert entry["billed_bytes"] == 3000
    # The envelope and the ledger have to agree. `stamp_spend` has no call site
    # in transform/, and a build settles outside the gate entirely (dbt runs the
    # statements, so `record_billed` never fires), so a consumer summing
    # `data.spend` across commands used to count every build as free.
    assert envelope["data"]["spend"]["bytes_billed"] == entry["billed_bytes"]
    assert envelope["data"]["spend"]["session_spent_today"] == 3000
    # Issue #278: the estimate rides into the ledger beside the settled figure,
    # so a later over-ceiling refusal on this connector can say how far the two
    # have run apart. A build is the largest billed command dex has and settles
    # outside any gate, so without this the command most likely to be refused
    # over a ceiling would have been the one contributing nothing to calibrating
    # that refusal.
    assert entry["entry"] == "settlement"
    assert entry["estimate"] == envelope["cost"]["estimate"] == 5_000_000.0
    # Issue #277 / #666: the whole row, not only the keys this test cares about.
    # A build settles its dbt run outside the gate and stamps the gate's
    # `reservation_id` when a gate exists (so a `--verify` build's dbt row and
    # verification count rows join as one command in `settled_ratios`). Pinning
    # the shape here is what keeps the next writer honest.
    assert set(entry) == {
        "at",
        "connector",
        "command",
        "entry",
        "reservation_id",
        "billed_bytes",
        "estimate",
        "job_id",
        "statement_sha256",
        "warehouse_claim",
    }
    assert entry["reservation_id"] == adapter.cost_gate.reservation_id


def test_a_billed_build_that_billed_nothing_still_reports_a_spend_of_zero(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Issue #276, the other half: a key present only sometimes is worse than one
    that never exists, so a billed connector reports `data.spend` whatever the
    build settled at. A build that billed zero and one that does not report spend
    have to be distinguishable, and `if billed:` made them identical."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    # dbt ran the node and BigQuery billed nothing for it: a cache hit, or a
    # no-op incremental. The figure is reported, so it is zero.
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 0},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
        ),
    )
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["spend"]["bytes_billed"] == 0
    assert envelope["data"]["spend"]["session_spent_today"] == 0
    entry = json.loads((tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()[-1])
    assert entry["command"] == "transform build"
    assert entry["billed_bytes"] == 0


def test_a_build_whose_statements_reported_no_billing_figure_says_so(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Statements ran and none of them reported what they billed, so the spend is
    unknown rather than zero. The key is still there (parity), its value is null
    (honesty), a note explains it, and nothing reaches the ledger: rounding an
    unknown spend down to zero is the under-report issue #276 is about."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    # No adapter_response at all: whatever this scanned, dbt is
                    # not saying.
                    "adapter_response": {},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
        ),
    )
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["spend"]["bytes_billed"] is None
    # A build's per-paradigm notes ride in `warnings`, where its cap note does.
    assert any("no billing figure" in w for w in envelope["warnings"])
    assert not (tmp_path / ".dex" / "spend.jsonl").exists()


def test_engine_settled_spend_reports_unknown_settlement_on_failed_build(
    bigquery_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #584: after a build on a connector whose dbt adapter reports no
    billing figure raises after running statements, settled_spend() reports
    unknown_settlement: true and settled: false."""
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.commands import BuildFailedError

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "error",
                    "execution_time": 1.0,
                    "adapter_response": {},
                    "message": "compilation or execution error",
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=1,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
        ),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="bigquery",
        confirmed=True,
        budget=100_000_000,
    )
    with pytest.raises(BuildFailedError):
        engine.build(target="dev")

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["unknown_settlement"] is True
    assert spend["settled"] is False
    assert spend["bytes_billed"] is None


def test_engine_settled_spend_returns_none_after_refusal_before_first_statement(
    bigquery_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #584: after a refusal that stopped before the first statement,
    settled_spend() returns None (nothing was billed)."""
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import ConfirmationRequiredError

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=False,
        ceiling=100_000_000,
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="bigquery",
        confirmed=False,
        budget=100_000_000,
    )
    with pytest.raises(ConfirmationRequiredError):
        engine.build(target="dev")

    assert engine.settled_spend() is None


def test_engine_settled_spend_reports_unknown_settlement_on_successful_build(
    bigquery_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #584: when a build succeeds on an adapter reporting no billing figure,
    settled_spend() returns the build's spend with unknown_settlement: true."""
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
        ),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="bigquery",
        confirmed=True,
        budget=100_000_000,
    )
    res = engine.build(target="dev")
    assert res.spend["unknown_settlement"] is True

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["unknown_settlement"] is True
    assert spend["settled"] is False
    assert spend["bytes_billed"] is None


def test_engine_settled_spend_reflects_build_known_spend_on_success_and_failure(
    bigquery_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #584: when a build reports a known billing figure, settled_spend()
    reports the build's spend on both success and failure."""
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.commands import BuildFailedError

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    # 1. Success case
    run_results_success = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 7500},
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results_success,
        ),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="bigquery",
        confirmed=True,
        budget=100_000_000,
    )
    res = engine.build(target="dev")
    assert res.spend["bytes_billed"] == 7500.0
    spend = engine.settled_spend()
    assert spend is not None
    assert spend["bytes_billed"] == 7500.0
    assert spend["settled"] is True
    assert spend["unknown_settlement"] is False

    # 2. Failure case
    run_results_failure = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "error",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 3200},
                    "message": "compilation error",
                }
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=1,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results_failure,
        ),
    )
    with pytest.raises(BuildFailedError):
        engine.build(target="dev")

    spend_fail = engine.settled_spend()
    assert spend_fail is not None
    assert spend_fail["bytes_billed"] == 3200.0
    assert spend_fail["settled"] is True
    assert spend_fail["unknown_settlement"] is False


def test_build_timeout_after_running_nodes_ledgers_their_seconds(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #667: when a dbt build times out after running statements, the seconds
    already spent are read from run_results.json and ledgered, and settled_spend()
    reflects them rather than treating the run as free."""
    import subprocess

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="databricks",
        paradigm=Paradigm.COMPUTE_TIME,
        estimate=60.0,
        per_node={"stg_customers": 60.0},
        confirmed=True,
        ceiling=3600,
    )
    run_results = json.dumps(
        {
            "elapsed_time": 10.0,
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 10.0,
                    "adapter_response": {},
                }
            ],
        }
    )
    _fake_runner_factory(
        monkeypatch,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
        run_results_json=(
            dex_target(dbt_project_dir) / "run_results.json",
            run_results,
        ),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="databricks",
        confirmed=True,
        budget=3600,
    )
    with pytest.raises(subprocess.TimeoutExpired):
        engine.build(target="dev")

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["seconds_billed"] == 10.0
    assert spend["settled"] is True
    assert spend["unknown_settlement"] is False

    entries = engine.store.spend_entries()
    settlement_entries = [
        e
        for e in entries
        if e.get("entry") == "settlement" and e.get("command") == "transform build"
    ]
    assert len(settlement_entries) == 1
    assert settlement_entries[0]["billed_seconds"] == 10.0


def test_build_raising_with_no_artifact_reports_unknown_settlement(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #667: when a dbt build raises without writing run_results.json,
    settled_spend() reports unknown_settlement: true and settled: false."""
    import subprocess

    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="databricks",
        paradigm=Paradigm.COMPUTE_TIME,
        estimate=60.0,
        per_node={"stg_customers": 60.0},
        confirmed=True,
        ceiling=3600,
    )
    _fake_runner_factory(
        monkeypatch,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
        run_results_json=None,
    )
    engine = DexEngine(
        repo_root=tmp_path,
        connector="databricks",
        confirmed=True,
        budget=3600,
    )
    with pytest.raises(subprocess.TimeoutExpired):
        engine.build(target="dev")

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["seconds_billed"] is None
    assert spend["settled"] is False
    assert spend["unknown_settlement"] is True
    assert engine.store.spend_entries() == []


def test_billed_build_failure_names_the_real_error_in_errors(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The failure-path envelope on the billed connector: the real dbt message
    rides in errors, not buried in warnings (guards the sanitized-failure fix on
    the bytes_scanned paradigm)."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    msg = "Database Error in model x: Access Denied on dataset dbt_dev"
    _fake_runner_factory(
        monkeypatch,
        returncode=1,
        stdout=json.dumps({"info": {"level": "error", "msg": msg}}),
    )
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert envelope["errors"][0] == f"dbt build failed: {msg}"


def test_build_env_caps_postgres_statements_via_pgoptions(monkeypatch):
    """On db-load gating the ceiling becomes a server-side statement_timeout
    injected through PGOPTIONS (the maximum_bytes_billed analogue: dbt has no
    dry-run, so the per-statement cap is the binding cost control)."""

    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.build import _build_env

    monkeypatch.delenv("PGOPTIONS", raising=False)
    env = _build_env("postgres", Paradigm.DB_LOAD, 120.0)
    assert env is not None
    assert env["PGOPTIONS"] == "-c statement_timeout=120s"

    monkeypatch.setenv("PGOPTIONS", "-c search_path=app")
    env = _build_env("postgres", Paradigm.DB_LOAD, 120.0)
    assert env["PGOPTIONS"] == "-c search_path=app -c statement_timeout=120s"

    assert _build_env("postgres", Paradigm.DB_LOAD, None) is None
    assert _build_env("postgres", Paradigm.FREE_LOCAL, 120.0) is None
    assert _build_env("postgres", Paradigm.BYTES_SCANNED, 120.0) is None


def _parent_env_with_unrelated_credentials(monkeypatch) -> None:
    monkeypatch.setenv("CLICKHOUSE_CLOUD_API_KEY", "ch-cloud-key")
    monkeypatch.setenv("GITHUB_TOKEN", "ghp_not_real")
    monkeypatch.setenv("DBT_SL_TOKEN", "sl-not-real")
    monkeypatch.setenv("PGPASSWORD", "dbt-dev-pw")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "ch-dev-pw")
    monkeypatch.setenv("DBT_INDIRECT_SELECTION", "cautious")


def _assert_withheld_and_kept(env: dict[str, str]) -> None:
    for name in ("CLICKHOUSE_CLOUD_API_KEY", "GITHUB_TOKEN", "DBT_SL_TOKEN"):
        assert name not in env, name
    # Dex-rendered profiles read warehouse credentials from this environment.
    assert env["PGPASSWORD"] == "dbt-dev-pw"
    assert env["CLICKHOUSE_PASSWORD"] == "ch-dev-pw"  # noqa: S105 (a dummy)
    assert env["DO_NOT_TRACK"] == "1"


def test_the_default_runner_never_lets_dbt_inherit_the_whole_environment(
    monkeypatch, tmp_path: Path
):
    """`parse` and `deps` reach dbt through the default runner with no env of
    their own. Inheriting would hand every macro in every installed package the
    credentials dbt never reads, readable through `env_var()`."""

    # The module, not the `build` function the package re-exports under it.
    build = importlib.import_module("exmergo_dex_core.transform.build")

    _parent_env_with_unrelated_credentials(monkeypatch)
    seen: list[dict[str, str] | None] = []
    monkeypatch.setattr(
        build.subprocess,
        "run",
        lambda argv, **kwargs: (
            seen.append(kwargs["env"]) or subprocess.CompletedProcess(argv, 0, "", "")
        ),
    )
    build._default_runner(5.0, tmp_path)(["dbt", "parse"])
    build._default_runner(5.0, tmp_path, None)(["dbt", "deps"])

    assert len(seen) == 2
    for env in seen:
        assert env is not None
        _assert_withheld_and_kept(env)
        # An ordinary dbt run keeps the user's own dbt settings.
        assert env["DBT_INDIRECT_SELECTION"] == "cautious"


@pytest.mark.parametrize("connector", ["postgres", "clickhouse"])
def test_a_capped_build_env_is_built_from_the_child_environment(monkeypatch, connector):
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.build import _build_env

    _parent_env_with_unrelated_credentials(monkeypatch)
    paradigm = Paradigm.DB_LOAD
    env = _build_env(connector, paradigm, 120.0)
    assert env is not None
    _assert_withheld_and_kept(env)
    assert _build_env(connector, paradigm, None) is None


def test_a_capped_shadow_run_keeps_its_dbt_settings_scrubbed(
    monkeypatch, dbt_project_dir: Path
):
    """The shadow run scrubs the `DBT_*` settings that change what a run means,
    then adds the cap. Merging a whole capped environment on top used to put
    every scrubbed setting back, so a capped mutation run was not isolated."""

    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.build import ShadowRun

    _parent_env_with_unrelated_credentials(monkeypatch)
    monkeypatch.delenv("PGOPTIONS", raising=False)
    shadow = ShadowRun(
        dbt_project_dir,
        target="dev",
        connector="postgres",
        paradigm=Paradigm.DB_LOAD,
        ceiling=60.0,
    )
    env = shadow._env()
    _assert_withheld_and_kept(env)
    assert "DBT_INDIRECT_SELECTION" not in env
    assert env["PGOPTIONS"] == "-c statement_timeout=60s"


def test_build_env_caps_clickhouse_statements_via_custom_settings(monkeypatch):
    """The second db-load connector caps by a different mechanism, and the cap
    is two settings rather than one.

    ClickHouse ignores PGOPTIONS entirely, so a paradigm-keyed lookup would hand
    it a libpq variable and leave the build uncapped while the envelope claimed
    otherwise. Both settings are asserted because max_execution_time alone is
    checked at block boundaries: the byte cap is what binds on a fast scan.
    """

    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform import init
    from exmergo_dex_core.transform.build import (
        _CH_SCAN_BYTES_PER_SECOND,
        _build_env,
    )

    env = _build_env("clickhouse", Paradigm.DB_LOAD, 120.0)
    assert env is not None
    assert env[init.CH_MAX_EXECUTION_TIME_ENV] == "120"
    assert env[init.CH_MAX_BYTES_TO_READ_ENV] == str(120 * _CH_SCAN_BYTES_PER_SECOND)
    assert "PGOPTIONS" not in _build_env("clickhouse", Paradigm.DB_LOAD, 120.0) or (
        env.get("PGOPTIONS") == os.environ.get("PGOPTIONS")
    )

    assert _build_env("clickhouse", Paradigm.DB_LOAD, None) is None
    assert _build_env("clickhouse", Paradigm.FREE_LOCAL, 120.0) is None


def test_build_env_caps_trino_statements_via_session_properties(monkeypatch):
    """dbt-trino sends the profile's session_properties with every statement, so
    the ceiling becomes both caps in the units Trino's properties take. The
    Postgres and ClickHouse tests above are the siblings that keep this from
    passing by a dispatch table that hands every connector the same variables."""

    from exmergo_dex_core.transform import init
    from exmergo_dex_core.transform.build import (
        _TRINO_SCAN_BYTES_PER_SECOND,
        _build_env,
    )

    env = _build_env("trino", Paradigm.DB_LOAD, 120.0)
    assert env is not None
    assert env[init.TRINO_QUERY_MAX_RUN_TIME_ENV] == "120s"
    assert env[init.TRINO_QUERY_MAX_SCAN_BYTES_ENV] == (
        f"{120 * _TRINO_SCAN_BYTES_PER_SECOND}B"
    )
    assert init.CH_MAX_EXECUTION_TIME_ENV not in env or (
        env[init.CH_MAX_EXECUTION_TIME_ENV]
        == os.environ.get(init.CH_MAX_EXECUTION_TIME_ENV)
    )
    # A sub-second ceiling is floored to one second, never rendered as 0s,
    # which Trino reads as "fail at once" rather than "unlimited".
    assert (
        _build_env("trino", Paradigm.DB_LOAD, 0.4)[init.TRINO_QUERY_MAX_RUN_TIME_ENV]
        == "1s"
    )
    assert _build_env("trino", Paradigm.DB_LOAD, None) is None
    assert _build_env("trino", Paradigm.FREE_LOCAL, 120.0) is None


def test_the_trino_byte_cap_inverts_the_estimate_s_own_rate():
    from exmergo_dex_core.adapters import trino as trino_adapter
    from exmergo_dex_core.transform.build import _TRINO_SCAN_BYTES_PER_SECOND

    assert _TRINO_SCAN_BYTES_PER_SECOND == trino_adapter._SCAN_BYTES_PER_SECOND


def test_an_uncapped_db_load_connector_gets_no_cap_and_claims_none(monkeypatch):
    """The degradation and the non-degraded path, asserted together.

    A db-load connector with no cap mechanism registered must inherit the plain
    environment rather than another connector's variable, and the build note
    must say the build was uncapped instead of naming a cap that was never
    applied. The Postgres assertion above it is the non-degraded sibling:
    without it, a dispatch table that returned None for everything would make
    this test pass while silently removing every connector's cap.
    """

    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.transform.build import _build_env
    from exmergo_dex_core.transform.commands import (
        _DB_LOAD_CAP_NOTES,
        _UNCAPPED_BUILD_NOTE,
    )

    assert _build_env("some-future-db", Paradigm.DB_LOAD, 120.0) is None
    assert _DB_LOAD_CAP_NOTES.get("some-future-db", _UNCAPPED_BUILD_NOTE) == (
        _UNCAPPED_BUILD_NOTE
    )
    # And every connector that does register a mechanism has a note describing
    # it, so the pair can never drift into claiming a cap it did not inject.
    from exmergo_dex_core.guards.execution import _BUDGET_CONTROLS
    from exmergo_dex_core.transform.build import _CAP_ENV_BUILDERS

    assert set(_CAP_ENV_BUILDERS) == set(_DB_LOAD_CAP_NOTES)
    assert set(_CAP_ENV_BUILDERS) == set(_BUDGET_CONTROLS)


def _cap_block(connector: str) -> dict:
    """The profile block a dex-rendered profile carries the cap references in."""

    from exmergo_dex_core.transform import init

    return {
        "clickhouse": {"custom_settings": init.clickhouse_custom_settings()},
        "trino": {"session_properties": init.trino_session_properties()},
    }[connector]


def _write_cap_profile(project: Path, connector: str, *, with_caps: bool) -> None:
    output = {"type": connector, "host": "localhost", "schema": "dbt_dev"}
    if with_caps:
        output.update(_cap_block(connector))
    (project / "profiles.yml").write_text(
        yaml.safe_dump({"proj": {"target": "dev", "outputs": {"dev": output}}}),
        encoding="utf-8",
    )


@pytest.mark.parametrize("connector", ["clickhouse", "trino"])
def test_the_cap_reader_the_dev_target_warning_and_the_build_note_agree(
    connector: str, tmp_path: Path
):
    """One reader decides whether a build was capped, and every place that says
    so asks it. The dev-target check used to warn that a hand-written ClickHouse
    profile could not be capped while the build note, on the same run, said the
    build had been: two answers to one question.

    Both halves are asserted, so a reader that always found the references (or
    never did) cannot pass by agreeing with itself."""

    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.envelope import Cost
    from exmergo_dex_core.storage.memory import MemoryStore
    from exmergo_dex_core.transform.commands import (
        _DB_LOAD_CAP_NOTES,
        _UNCAPPED_BUILD_NOTE,
        _shape_build_result,
    )
    from exmergo_dex_core.transform.dev_target import (
        _assert_build_cap_reachable,
        missing_cap_references,
    )

    summary = {
        "target": "dev",
        "success": True,
        "returncode": 0,
        "nodes": [],
        "counts": {},
        "messages": [],
    }
    config = DexConfig(connector=connector)
    for with_caps in (True, False):
        _write_cap_profile(tmp_path, connector, with_caps=with_caps)
        missing = missing_cap_references(tmp_path, "dev", connector)
        warnings = _assert_build_cap_reachable(tmp_path, "dev", config)
        result = _shape_build_result(
            dict(summary),
            Cost(paradigm=Paradigm.DB_LOAD, estimate=None, ceiling=60.0),
            Paradigm.DB_LOAD,
            connector,
            MemoryStore(),
            uncapped=bool(missing),
        )
        notes = [*result.warnings, *result.data().get("notes", [])]
        if with_caps:
            assert missing == [] and warnings == []
            assert _DB_LOAD_CAP_NOTES[connector] in notes
            assert _UNCAPPED_BUILD_NOTE not in notes
        else:
            assert missing and warnings
            assert _UNCAPPED_BUILD_NOTE in notes
            assert _DB_LOAD_CAP_NOTES[connector] not in notes


def test_a_connector_whose_cap_rides_the_environment_is_never_missing_references(
    tmp_path: Path,
):
    """Postgres's cap is PGOPTIONS on the dbt subprocess, which no profile can
    remove, so a profile without any cap block is still a capped build."""

    from exmergo_dex_core.transform.dev_target import missing_cap_references

    (tmp_path / "profiles.yml").write_text(
        yaml.safe_dump(
            {"p": {"target": "dev", "outputs": {"dev": {"type": "postgres"}}}}
        ),
        encoding="utf-8",
    )
    assert missing_cap_references(tmp_path, "dev", "postgres") == []
    assert missing_cap_references(tmp_path, "dev", "some-future-db") == []


def test_dev_target_check_runs_before_the_cost_gate(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    """A dev target that cannot work is refused before anyone is asked to weigh a
    budget. The preflight is free, so surfacing `needs_confirmation` for a build
    that is already doomed would be the wrong order.
    """

    (dbt_project_dir / "models" / "staging" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n      - name: customers\n",
        encoding="utf-8",
    )
    # No --confirm: the old ordering would have returned needs_confirmation here.
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--target", "dev"], capsys
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert "seed" in envelope["errors"][0]


def test_build_hands_the_dev_target_preflight_a_store_for_a_billed_connector(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The dev-target preflight degrades to a note when it cannot open, and a
    billed connector will not open without a store for its cost gate. A caller
    that forgets one therefore loses the refusal that stops a doomed build, and
    loses it quietly, so the handoff is pinned rather than inferred."""

    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        "connector: bigquery\nbigquery:\n  project: dex-test\n  dev_dataset: dbt_dev\n",
        encoding="utf-8",
    )

    probed: list[str] = []
    stores: list[object] = []

    class _Probe:
        project = "dex-test"
        name = "bigquery"

        def missing_dev_namespaces(self, dataset):
            probed.append(dataset)
            return []

        def close(self):
            pass

    def opener(*, store=None, **_kwargs):
        # Stands in for connect._require_store, so a missing store fails the
        # test the same way it failed in production.
        if store is None:
            raise ValueError("opening 'bigquery' needs a store")
        stores.append(store)
        return _Probe()

    import exmergo_dex_core.connect as connect_mod

    monkeypatch.setattr(connect_mod, "open_adapter", opener)
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    monkeypatch.setattr(
        build_module,
        "compile_estimate",
        lambda *a, **k: build_module.BuildEstimate(1.0, {}, []),
    )

    _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--target", "dev"], capsys
    )

    assert stores, "the dev-target preflight opened no connection"
    assert probed == ["dbt_dev"]


def test_prod_refusal_still_beats_the_dev_target_check(
    dbt_project_dir: Path, tmp_path: Path, capsys, forbid_dbt
):
    """Ordering, continued: a prod target is refused outright, before dex goes
    looking at whether that target happens to exist."""

    (dbt_project_dir / "models" / "staging" / "sources.yml").write_text(
        "version: 2\nsources:\n  - name: raw\n    tables:\n      - name: customers\n",
        encoding="utf-8",
    )
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--target", "prod"], capsys
    )
    assert rc == 1
    assert "prod" in envelope["errors"][0].lower()
    assert "seed" not in envelope["errors"][0]


@pytest.mark.parametrize("connector", ["duckdb", "bigquery"])
def test_public_build_refuses_partial_installation_before_pricing(
    dbt_project_dir, monkeypatch, connector
):
    from exmergo_dex_core import DexEngine, MissingPackagesError
    from exmergo_dex_core.transform import commands, dev_target
    from exmergo_dex_core.transform.build import DependencyPolicy

    (dbt_project_dir / "packages.yml").write_text(
        "packages:\n  - package: a/installed\n  - package: a/missing\n"
    )
    (dbt_project_dir / "dbt_packages/installed").mkdir(parents=True)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])

    def forbidden(*a, **k):
        pytest.fail("partial installation reached pricing or a subprocess")

    module = importlib.import_module("exmergo_dex_core.transform.build")
    monkeypatch.setattr(module, "_default_runner", forbidden)
    monkeypatch.setattr(commands, "_price_build", forbidden)
    with (
        DexEngine.from_repo(dbt_project_dir.parent, connector=connector) as engine,
        pytest.raises(MissingPackagesError) as caught,
    ):
        engine.build(dependencies=DependencyPolicy.REFUSE)
    assert [p.name for p in caught.value.packages] == ["a/missing"]


# --- compile_estimate: pricing a build from a free dbt compile dry-run --------


@pytest.mark.parametrize("connector", ["duckdb", "bigquery"])
@pytest.mark.parametrize(
    "code,reason",
    [
        ("select forbidden_udf(1)", "unapproved_function"),
        ("CALL forbidden_proc()", "stored_procedure_or_call"),
    ],
)
def test_public_build_enforces_configured_functions_before_execution(
    dbt_project_dir, monkeypatch, connector, code, reason
):
    from types import SimpleNamespace

    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.sql_guard import NotSelectOnlyError
    from exmergo_dex_core.transform import dev_target

    calls = _guard_compile_runner(monkeypatch, dbt_project_dir, code)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    adapter = SimpleNamespace(
        dialect=connector,
        paradigm=Paradigm.BYTES_SCANNED,
        query_estimate=lambda _: pytest.fail("refused SQL reached provider pricing"),
    )
    monkeypatch.setattr(DexEngine, "_adapter", lambda *a, **k: adapter)
    with DexEngine.from_repo(dbt_project_dir.parent, connector=connector) as engine:
        engine.config.guards.approved_functions = ["approved_udf"]
        with pytest.raises(NotSelectOnlyError) as caught:
            engine.build(select="guarded")
    assert caught.value.reason.value == reason
    assert "model.dex_test.guarded" in str(caught.value)
    assert calls == ["compile"]


def _guard_compile_runner(monkeypatch, project, code, *, mode="ok"):
    """Exercise the real guard with dbt artifacts produced by a controlled runner."""
    import subprocess

    module = importlib.import_module("exmergo_dex_core.transform.build")
    calls = []

    def factory(*args, **kwargs):
        def run(argv):
            command = argv[1]
            calls.append(command)
            if command == "compile":
                assert argv[argv.index("--select") + 1] == "guarded"
                if mode == "failed":
                    return subprocess.CompletedProcess(argv, 1, "", "")
                if mode != "absent":
                    target = dex_target(project)
                    target.mkdir(parents=True, exist_ok=True)
                    uid = "model.dex_test.guarded"
                    (target / "run_results.json").write_text(
                        json.dumps(
                            {"results": [{"unique_id": uid, "status": "success"}]}
                        )
                    )
                    (target / "manifest.json").write_text(
                        json.dumps(
                            {
                                "nodes": {
                                    uid: {
                                        "name": "guarded",
                                        "resource_type": "model",
                                        "compiled_code": code,
                                        "config": {},
                                    }
                                }
                            }
                        )
                    )
            else:
                assert command == "build"
                assert not (dex_target(project) / "run_results.json").exists()
            return subprocess.CompletedProcess(argv, 0, "", "")

        return run

    monkeypatch.setattr(module, "_default_runner", factory)
    return calls


@pytest.mark.parametrize("approved", [[], ["APPROVED_UDF"]])
def test_public_local_build_allows_approved_functions_and_preserves_default(
    dbt_project_dir, monkeypatch, approved
):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform import dev_target

    calls = _guard_compile_runner(
        monkeypatch, dbt_project_dir, "select approved_udf(abs(-1))"
    )
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    with DexEngine.from_repo(dbt_project_dir.parent, connector="duckdb") as engine:
        engine.config.guards.approved_functions = approved
        result = engine.build(select="guarded")
    assert result.success
    assert calls == (["compile", "build"] if approved else ["build"])


@pytest.mark.parametrize(
    "mode,code",
    [
        ("failed", "select 1"),
        ("absent", "select 1"),
        ("ok", None),
    ],
)
def test_enabled_function_guard_refuses_unavailable_compile_evidence(
    dbt_project_dir, monkeypatch, mode, code
):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.transform import dev_target

    module = importlib.import_module("exmergo_dex_core.transform.build")
    calls = _guard_compile_runner(monkeypatch, dbt_project_dir, code, mode=mode)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    with DexEngine.from_repo(dbt_project_dir.parent, connector="duckdb") as engine:
        engine.config.guards.approved_functions = ["approved_udf"]
        with pytest.raises(module.DbtRunError):
            engine.build(select="guarded")
    assert calls == ["compile"]


def _compile_runner(
    monkeypatch,
    project: Path,
    run_results: dict,
    *,
    returncode: int = 0,
    expected_env: dict[str, str] | None = None,
):
    """Fake ``_default_runner`` for compile: writes the given run_results.json on
    invocation (mirroring real dbt) and returns the requested code."""

    import subprocess

    build_module = importlib.import_module("exmergo_dex_core.transform.build")

    def fake(timeout: float, cwd, env=None):
        if expected_env is not None:
            assert env == expected_env

        def run(argv: list[str]):
            (dex_target(project)).mkdir(parents=True, exist_ok=True)
            (dex_target(project) / "run_results.json").write_text(
                json.dumps(run_results), encoding="utf-8"
            )
            return subprocess.CompletedProcess(argv, returncode, "", "")

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake)


def test_compile_estimate_forwards_statement_caps_to_dbt_compile(
    dbt_project_dir: Path, monkeypatch
):
    """The pricing compile opens the dev connection, so it needs the same
    constrained settings as the eventual build."""

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    env = {
        "DEX_CLICKHOUSE_MAX_EXECUTION_TIME": "60",
        "DEX_CLICKHOUSE_MAX_BYTES_TO_READ": str(60 * 200 * 1024 * 1024),
    }
    # dbt compile writes a manifest beside its run results.
    _write_manifest(dbt_project_dir, {})
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": []},
        expected_env=env,
    )
    total, per_node, notes, _complete, _excluded = build_mod.compile_estimate(
        dbt_project_dir, _EstimatingAdapter(), target="dev", env=env
    )
    assert (total, per_node) == (0.0, {})
    assert notes == ["no scanning build nodes to price; the estimate is zero"]


class _EstimatingAdapter:
    """Prices each SQL at a fixed cost, raising for any SQL containing ``fail``
    (standing in for a node whose dev-target input does not exist yet)."""

    def __init__(self, per_sql: float = 10.0):
        self._per_sql = per_sql

    def query_estimate(self, sql: str) -> float:
        if "fail" in sql:
            raise RuntimeError("relation not found in the dev target")
        return self._per_sql


def _write_manifest(project: Path, nodes: dict) -> None:
    (dex_target(project)).mkdir(parents=True, exist_ok=True)
    (dex_target(project) / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )


def test_compile_estimate_sums_priced_nodes_and_skips_the_unbilled_ones(
    dbt_project_dir: Path, monkeypatch
):
    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    nodes = {
        "model.p.stg_a": {
            "resource_type": "model",
            "name": "stg_a",
            "compiled_code": "select 1",
            "config": {"materialized": "view"},
        },
        "model.p.eph": {
            "resource_type": "model",
            "name": "eph",
            "compiled_code": "select 2",
            "config": {"materialized": "ephemeral"},
        },
        "snapshot.p.snap": {
            "resource_type": "snapshot",
            "name": "snap",
            "compiled_code": "select 3",
            "config": {},
        },
        "test.p.nn": {
            "resource_type": "test",
            "name": "not_null_stg_a",
            "compiled_code": "select 4",
            "config": {},
        },
        "seed.p.s": {
            "resource_type": "seed",
            "name": "s",
            "compiled_code": "",
            "config": {},
        },
        # Compiled by `dbt compile` and never built, so it has compiled SQL and
        # still issues no billed statement. Priced at zero on purpose, not by
        # accident of having no code to price.
        "analysis.p.scratch": {
            "resource_type": "analysis",
            "name": "scratch",
            "compiled_code": "select 5",
            "config": {},
        },
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    total, per_node, notes, complete, excluded = build_mod.compile_estimate(
        dbt_project_dir, _EstimatingAdapter(), target="dev"
    )
    # model(view) + snapshot + test priced at 10 each; ephemeral, seed and
    # analysis skipped.
    assert total == 30.0
    assert set(per_node) == {"stg_a", "snap", "not_null_stg_a"}
    assert notes == []
    # A node that bills nothing is not work left out: the estimate is whole.
    assert complete is True
    assert excluded == ()


def test_compile_estimate_prices_each_version_of_a_model_separately(
    dbt_project_dir: Path, monkeypatch
):
    """Two versions share a `name`, so keying the per-node estimate on it kept
    one of them and the breakdown stopped adding up to the total."""

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    nodes = {
        f"model.p.dim_customers.v{v}": {
            "resource_type": "model",
            "name": "dim_customers",
            "version": v,
            "compiled_code": f"select {v}",
            "config": {"materialized": "table"},
        }
        for v in (1, 2)
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    total, per_node, _notes, _complete, _excluded = build_mod.compile_estimate(
        dbt_project_dir, _EstimatingAdapter(), target="dev"
    )
    assert per_node == {"dim_customers.v1": 10.0, "dim_customers.v2": 10.0}
    assert total == sum(per_node.values())
    assert build_mod.compiled_model_ids(dbt_project_dir) == set(nodes)


def test_dynamic_bound_nodes_finds_an_incremental_watermark_and_nothing_else(
    dbt_project_dir: Path,
):
    """Only an incremental model whose batch filter is bounded by a subquery is
    an upper bound: a constant bound is pruned by the dry run itself, and a
    subquery bound on a full rebuild prunes nothing either way."""

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    def model(name, code, materialized):
        return {
            "resource_type": "model",
            "name": name,
            "compiled_code": code,
            "config": {"materialized": materialized},
        }

    nodes = {
        "model.p.watermarked": model("watermarked", _WATERMARKED_EVENTS, "incremental"),
        # The watermark inside a CTE, as a staging model often writes it.
        "model.p.cte_watermark": model(
            "cte_watermark",
            "with batch as (select * from `p`.`raw`.`events` e where e.loaded_at"
            " > (select max(loaded_at) from `p`.`dev`.`cte_watermark`))"
            " select * from batch",
            "incremental",
        ),
        "model.p.constant_window": model(
            "constant_window",
            "select * from `p`.`raw`.`events` "
            "where event_date >= date_sub(current_date(), interval 3 day)",
            "incremental",
        ),
        "model.p.semi_join": model(
            "semi_join",
            "select * from `p`.`raw`.`events` where id in (select id from x)",
            "incremental",
        ),
        "model.p.full_table": model("full_table", _WATERMARKED_EVENTS, "table"),
        "model.p.unparseable": model(
            "unparseable", "select from where (", "incremental"
        ),
    }
    _write_manifest(dbt_project_dir, nodes)
    (dex_target(dbt_project_dir) / "run_results.json").write_text(
        json.dumps({"results": [{"unique_id": uid} for uid in nodes]}),
        encoding="utf-8",
    )
    bounded = build_mod.dynamic_bound_nodes(dbt_project_dir, dialect="bigquery")
    assert set(bounded) == {"watermarked", "cte_watermark"}
    assert "event_date" in bounded["watermarked"]
    assert "loaded_at" in bounded["cte_watermark"]


def test_compile_estimate_skips_and_notes_unpriceable_nodes(
    dbt_project_dir: Path, monkeypatch
):
    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    nodes = {
        "model.p.stg_a": {
            "resource_type": "model",
            "name": "stg_a",
            "compiled_code": "select 1 from raw",
            "config": {"materialized": "view"},
        },
        "model.p.mart_b": {
            "resource_type": "model",
            "name": "mart_b",
            "compiled_code": "select * from fail_stg_a",  # its input is not built yet
            "config": {"materialized": "table"},
        },
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    total, per_node, notes, complete, excluded = build_mod.compile_estimate(
        dbt_project_dir, _EstimatingAdapter(), target="dev"
    )
    assert total == 10.0
    assert set(per_node) == {"stg_a"}
    assert any("could not be priced" in n and "mart_b" in n for n in notes)
    # The same, in structured form, so a caller need not read the note (#1099).
    assert complete is False
    assert excluded == ("mart_b",)


@pytest.mark.parametrize("catalog_answers", [True, False], ids=["priced", "refused"])
def test_a_redshift_node_is_priced_above_zero_or_named_unpriced(
    dbt_project_dir: Path, monkeypatch, fake_redshift_connection, catalog_answers
):
    """The live Redshift build came back with an estimate of 0.0 or none at all
    (#2007). A node Redshift prices costs at least one second on its own, so a
    zero total has to mean every node was left out, and by name: pricing reads
    the catalog, and a read the warehouse refuses leaves the node unpriced,
    never priced at zero. A provisioned cluster, so no Serverless wake is folded
    into the node's own price to hide a zero."""

    from redshift_connector import error as rs_errors

    from exmergo_dex_core.adapters.redshift import RedshiftAdapter
    from exmergo_dex_core.config import RedshiftTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    connection = fake_redshift_connection
    if not catalog_answers:
        serve = connection.cursor

        def refusing_cursor():
            cursor = serve()

            def execute(sql: str):
                raise rs_errors.OperationalError("server closed the connection")

            cursor.execute = execute
            return cursor

        monkeypatch.setattr(connection, "cursor", refusing_cursor)
    adapter = RedshiftAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.COMPUTE_TIME,
            ceiling=600.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="redshift",
            command="transform build",
        ),
        target=RedshiftTarget(),
        compute={"kind": "provisioned", "workgroup": None, "base_capacity_rpus": None},
        auth_method="password",
        clock=connection.clock,
    )
    nodes = {
        "model.p.stg_customers": {
            "resource_type": "model",
            "name": "stg_customers",
            "compiled_code": "select id from shop.customers",
            "config": {"materialized": "view"},
        }
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    estimate = build_mod.compile_estimate(dbt_project_dir, adapter, target="dev")
    if catalog_answers:
        assert set(estimate.per_node) == {"stg_customers"}
        assert estimate.per_node["stg_customers"] >= 1.0
        assert estimate.total == estimate.per_node["stg_customers"]
        assert estimate.complete is True
    else:
        assert estimate.total == 0.0
        assert estimate.per_node == {}
        assert estimate.complete is False
        assert estimate.excluded == ("stg_customers",)
        assert any("could not be priced" in n for n in estimate.notes)


def _estimate_statements(build_mod, project, monkeypatch, adapter, statements):
    nodes = {
        f"model.p.{name}": {
            "resource_type": "model",
            "name": name,
            "compiled_code": sql,
            "config": {"materialized": "view"},
        }
        for name, sql in statements.items()
    }
    _write_manifest(project, nodes)
    _compile_runner(
        monkeypatch, project, {"results": [{"unique_id": uid} for uid in nodes]}
    )
    return build_mod.compile_estimate(project, adapter, target="dev")


def test_a_postgres_plan_vouches_for_a_relation_outside_the_allowlist(
    dbt_project_dir: Path, monkeypatch, fake_pg_connection
):
    from adapters.test_connect_postgres import make_adapter
    from fakes.postgres import FakePostgresTable

    from exmergo_dex_core.config import PostgresTarget

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    fake_pg_connection.tables.append(
        FakePostgresTable(
            schema="raw",
            name="orders",
            columns=[("id", "bigint", True)],
            total_bytes=1_000_000_000,
        )
    )

    def plan_costs(sql: str):
        if "missing" in sql:
            raise RuntimeError('relation "shop.missing" does not exist')

    fake_pg_connection.plan_costs = plan_costs
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["shop"]))
    estimate = _estimate_statements(
        build_mod,
        dbt_project_dir,
        monkeypatch,
        adapter,
        {"planned": "select id from raw.orders"},
    )
    assert estimate.complete is True
    # A failed plan right after a good one falls back to the catalog check.
    estimate = _estimate_statements(
        build_mod,
        dbt_project_dir,
        monkeypatch,
        adapter,
        {
            "a_planned": "select id from raw.orders",
            "b_missing": "select id from shop.missing",
        },
    )
    assert estimate.complete is False
    (note,) = estimate.notes
    assert note.startswith("1 node(s)")
    assert "b_missing;" in note


def test_a_trino_plan_vouches_only_for_inputs_it_sized(
    dbt_project_dir: Path, monkeypatch, fake_trino_connection
):
    from adapters.test_connect_trino import make_adapter
    from fakes.trino import FakeTrinoTable

    from exmergo_dex_core.config import TrinoTarget

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    fake_trino_connection.tables.append(
        FakeTrinoTable(
            catalog="memory",
            schema="raw",
            name="orders",
            columns=[("id", "bigint", True)],
            estimate_bytes=1_000_000_000,
        )
    )
    adapter = make_adapter(
        fake_trino_connection, target=TrinoTarget(catalogs=["memory.shop"])
    )
    estimate = _estimate_statements(
        build_mod,
        dbt_project_dir,
        monkeypatch,
        adapter,
        {
            "a_sized": "select id from memory.raw.orders",
            "b_missing": "select id from memory.shop.missing",
            "c_no_stats": "select id from pg.public.accounts",
        },
    )
    assert estimate.excluded == ()
    assert estimate.complete is False
    (note,) = estimate.notes
    assert note.startswith("2 node(s)")
    assert "b_missing, c_no_stats;" in note


def test_a_catalog_that_cannot_be_listed_keeps_the_prices_and_marks_them_a_floor(
    dbt_project_dir: Path, monkeypatch
):
    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    nodes = {
        f"model.p.{name}": {
            "resource_type": "model",
            "name": name,
            "compiled_code": "select 1 from shop.customers",
            "config": {"materialized": "view"},
        }
        for name in ("a", "b")
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    listings = []

    class UnlistableAdapter(_EstimatingAdapter):
        paradigm = Paradigm.DB_LOAD
        dialect = "postgres"

        def list_objects(self):
            listings.append(1)
            raise RuntimeError("a configured schema names nothing")

    estimate = build_mod.compile_estimate(
        dbt_project_dir, UnlistableAdapter(), target="dev"
    )
    assert estimate.per_node == {"a": 10.0, "b": 10.0}
    assert estimate.total == 20.0
    assert estimate.complete is False
    assert estimate.excluded == ()
    assert len(listings) == 1


def _snowflake_adapter(connection, **target):
    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.config import SnowflakeTarget
    from exmergo_dex_core.guards.cost_guard import CostGate

    return SnowflakeAdapter(
        connection=connection,
        cost_gate=CostGate(
            paradigm=Paradigm.COMPUTE_TIME,
            ceiling=600.0,
            session_ceiling=None,
            session_spent=0.0,
            confirmed=False,
            connector="snowflake",
            command="transform build",
        ),
        target=SnowflakeTarget(warehouse="DEX_WH", **target),
        account="TESTORG-TESTACCT",
        auth_method="named_connection:key_pair",
        clock=connection.clock,
        wall_clock=connection.clock.wall,
    )


def test_a_heuristic_estimate_names_nodes_over_relations_it_has_no_metadata_for(
    dbt_project_dir: Path, monkeypatch, fake_sf_connection
):
    """A heuristic floors a relation it cannot find rather than refusing it, so
    a cold target used to read as fully priced (#1652). A CTE is no relation."""

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    queries = {
        "warm": "select id from shop.public.customers",
        "cte": "with c as (select id from shop.public.customers) select id from c",
        "cold": "select id from shop.dev.stg_customers",
        "half_cold": "select 1 from shop.public.customers, shop.dev.stg_customers",
    }
    nodes = {
        f"model.p.{name}": {
            "resource_type": "model",
            "name": name,
            "compiled_code": sql,
            "config": {"materialized": "view"},
        }
        for name, sql in queries.items()
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    estimate = build_mod.compile_estimate(
        dbt_project_dir, _snowflake_adapter(fake_sf_connection), target="dev"
    )
    # Every node keeps its price; the two cold ones make the total a floor.
    assert set(estimate.per_node) == set(queries)
    assert estimate.complete is False
    assert estimate.excluded == ()
    (note,) = estimate.notes
    assert note.startswith("2 node(s)")
    assert "cold, half_cold;" in note


@pytest.mark.parametrize(
    ("dialect", "listed", "sql", "uncataloged"),
    [
        ("postgres", "db.app.Orders", "select 1 from app.orders", True),
        ("postgres", "db.app.orders", 'select 1 from app."Orders"', True),
        ("postgres", "db.app.Orders", 'select 1 from db.app."Orders"', False),
        ("postgres", "db.app.orders", "select 1 from APP.Orders", False),
        ("snowflake", "DB.APP.ORDERS", "select 1 from db.app.orders", False),
        ("snowflake", "DB.APP.orders", "select 1 from app.orders", True),
        ("clickhouse", "app.Orders", "select 1 from app.orders", True),
        ("databricks", "db.app.orders", "select 1 from App.`Orders`", False),
    ],
)
def test_a_listed_name_matches_only_as_the_warehouse_folds_it(
    dialect, listed, sql, uncataloged
):
    from types import SimpleNamespace

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    adapter = SimpleNamespace(
        paradigm=Paradigm.DB_LOAD,
        dialect=dialect,
        list_objects=lambda: [SimpleNamespace(identifier=listed)],
    )
    assert build_mod._uncataloged_reader(adapter)(sql) is uncataloged


@pytest.mark.parametrize(
    ("sql", "uncataloged"),
    [
        (
            "select 1 from missing where exists "
            "(with missing as (select 1) select 1 from missing)",
            True,
        ),
        ("with missing as (select * from missing) select * from missing", True),
        (
            "with c as (select 1 as x) select * from "
            "(select * from c where exists (select 1 from c)) as t",
            False,
        ),
    ],
)
def test_a_cte_name_hides_a_relation_only_where_the_cte_is_in_scope(sql, uncataloged):
    from types import SimpleNamespace

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    adapter = SimpleNamespace(
        paradigm=Paradigm.DB_LOAD, dialect="postgres", list_objects=lambda: []
    )
    assert build_mod._uncataloged_reader(adapter)(sql) is uncataloged


@pytest.mark.parametrize("schema", ["DEV", "DEV_STAGING"], ids=["dev", "derived"])
@pytest.mark.parametrize("built", [True, False], ids=["warm", "cold"])
def test_build_pricing_reads_the_dev_target_to_tell_warm_from_cold(
    dbt_project_dir: Path, monkeypatch, fake_sf_connection, built, schema
):
    """The dev namespace is outside the source allowlist, so pricing has to read
    it, or a relation the last build left there reads as unbuilt (#1652)."""

    from fakes.snowflake import FakeSnowflakeTable

    from exmergo_dex_core import connect
    from exmergo_dex_core.config import DexConfig, SnowflakeTarget
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.transform import commands

    if built:
        fake_sf_connection.tables.append(
            FakeSnowflakeTable(
                database="SHOP",
                schema=schema,
                name="STG_CUSTOMERS",
                columns=[("ID", "FIXED", False)],
                rows=100,
                bytes=1_000,
            )
        )
    target = {
        "databases": ["SHOP.PUBLIC"],
        "dev_database": "SHOP",
        "dev_schema": "DEV",
    }
    monkeypatch.setattr(
        connect,
        "open_adapter",
        lambda **kw: _snowflake_adapter(fake_sf_connection, **target),
    )
    nodes = {
        "test.p.nn": {
            "resource_type": "test",
            "name": "not_null_stg_customers",
            "compiled_code": f"select id from shop.{schema}.stg_customers",  # noqa: S608
            "config": {},
        },
        "model.p.stg_customers": {
            "resource_type": "model",
            "name": "stg_customers",
            "relation_name": f"SHOP.{schema}.STG_CUSTOMERS",
        },
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": "test.p.nn"}]},
    )
    engine = DexEngine(
        connector="snowflake",
        config=DexConfig(snowflake=SnowflakeTarget(**target)),
        repo_root=dbt_project_dir.parent,
    )
    priced = commands._price_build(engine, dbt_project_dir, "dev", None)
    assert priced.unpriced == (() if built else ("build_nodes",))


def test_a_dev_schema_that_cannot_be_listed_is_priced_without_it(
    dbt_project_dir: Path, monkeypatch, fake_sf_connection
):
    from fakes.snowflake import FakeSnowflakeTable

    from exmergo_dex_core.config import DexConfig, SnowflakeTarget

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    fake_sf_connection.tables.append(
        FakeSnowflakeTable(
            database="SHOP",
            schema="DEV",
            name="STG_CUSTOMERS",
            columns=[("ID", "FIXED", False)],
        )
    )
    target = {
        "databases": ["SHOP.PUBLIC"],
        "dev_database": "SHOP",
        "dev_schema": "DEV",
    }
    adapter = _snowflake_adapter(fake_sf_connection, **target)
    show = adapter._show

    def refusing_show(sql: str):
        if sql.startswith("SHOW TABLES") and '"DEV"' in sql:
            raise RuntimeError("insufficient privileges")
        return show(sql)

    monkeypatch.setattr(adapter, "_show", refusing_show)
    adapter.read_dev_target("SHOP.DEV")
    nodes = {
        "model.p.a": {
            "resource_type": "model",
            "name": "a",
            "compiled_code": "select id from shop.public.customers",
            "config": {"materialized": "view"},
        }
    }
    _write_manifest(dbt_project_dir, nodes)
    _compile_runner(
        monkeypatch,
        dbt_project_dir,
        {"results": [{"unique_id": uid} for uid in nodes]},
    )
    config = DexConfig(snowflake=SnowflakeTarget(**target))
    estimate = build_mod.compile_estimate(
        dbt_project_dir, adapter, target="dev", dev_config=config
    )
    # The allowlisted source keeps its size-based price.
    assert estimate.excluded == ()
    assert estimate.per_node["a"] > 1.0
    assert estimate.complete is True
    assert any("could not be listed" in n for n in estimate.notes)


def test_a_failed_source_listing_is_not_blamed_on_the_dev_namespace(
    fake_pg_connection,
):
    from adapters.test_connect_postgres import make_adapter

    from exmergo_dex_core.config import PostgresTarget

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    adapter = make_adapter(fake_pg_connection, target=PostgresTarget(schemas=["typo"]))
    adapter.read_dev_target("dexdb.dev")

    (note,) = build_mod._drop_unlistable_dev_reads(adapter)

    assert note.startswith("the catalog could not be listed")


def test_a_warm_databricks_relation_is_listed_and_still_priced_at_the_floor(
    dbt_project_dir: Path, monkeypatch, fake_databricks
):
    """A Unity Catalog listing carries no byte size, so a warm target changes
    what counts as listed, not the figure."""

    from adapters.test_connect_databricks import make_adapter, warm

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")
    warm(fake_databricks)
    adapter = make_adapter(fake_databricks)
    (listed, *_) = adapter.list_objects()
    assert listed.byte_size is None

    estimate = _estimate_statements(
        build_mod,
        dbt_project_dir,
        monkeypatch,
        adapter,
        {"a": f"select 1 from {listed.identifier}"},  # noqa: S608
    )

    assert estimate.per_node == {"a": 5.0}  # the statement floor
    assert estimate.complete is True


def test_compile_estimate_without_compile_artifacts_is_not_complete(
    dbt_project_dir: Path, monkeypatch
):
    """A compile that exits zero yet leaves no run_results.json to read priced
    nothing: an empty zero, not a complete one (#1099)."""

    import subprocess

    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    def fake(timeout: float, cwd, env=None):
        return lambda argv: subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(build_mod, "_default_runner", fake)
    estimate = build_mod.compile_estimate(
        dbt_project_dir, _EstimatingAdapter(), target="dev", overhead=60.0
    )
    assert estimate.complete is False
    assert estimate.total == 60.0
    assert estimate.per_node == {build_mod.UPTIME_LINE: 60.0}
    assert any("no run_results.json" in n for n in estimate.notes)


def test_compile_estimate_raises_when_compile_fails(dbt_project_dir: Path, monkeypatch):
    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    _compile_runner(monkeypatch, dbt_project_dir, {"results": []}, returncode=1)
    with pytest.raises(build_mod.DbtRunError):
        build_mod.compile_estimate(dbt_project_dir, _EstimatingAdapter(), target="dev")


def test_compile_estimate_without_an_estimator_is_a_zero_with_a_note(
    dbt_project_dir: Path,
):
    build_mod = importlib.import_module("exmergo_dex_core.transform.build")

    estimate = build_mod.compile_estimate(dbt_project_dir, object(), target="dev")
    assert estimate.total == 0.0
    assert estimate.per_node == {}
    assert any("no estimator" in n for n in estimate.notes)
    # Nothing was priced, so the zero covers none of the build (#1099).
    assert estimate.complete is False


def test_a_failed_billed_build_still_reports_what_it_burned(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """dbt bills for the statements it ran before it stopped.

    The failure envelope is built directly rather than through `to_envelope`,
    which is what normally lifts `spend` into `data`, so this is the path most
    likely to drop the number a caller needs to size the re-run.
    """

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    msg = "Database Error in model mart_customers: Access Denied"
    run_results = json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 7000},
                },
                {
                    "unique_id": "model.dex_test.mart_customers",
                    "status": "error",
                    "execution_time": 0.1,
                    "adapter_response": {},
                },
            ]
        }
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=1,
        stdout=json.dumps({"info": {"level": "error", "msg": msg}}),
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            run_results,
        ),
    )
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    assert envelope["data"]["spend"]["bytes_billed"] == 7000
    lines = (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    assert json.loads(lines[-1])["billed_bytes"] == 7000


def test_a_billed_build_says_when_no_cumulative_cap_is_set(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The two-root field report was a `transform build` loop: seven builds, each
    individually legal because `--budget` was passed on every call, settled
    against a `session_ceiling` that the second root's config never declared."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    _fake_runner_factory(monkeypatch, returncode=0)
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert [w for w in envelope["warnings"] if "budget.session_ceiling" in w]


def test_a_billed_build_under_a_cumulative_cap_stays_quiet(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    from exmergo_dex_core.config import Budget, DexConfig, save_config
    from exmergo_dex_core.envelope import Paradigm

    save_config(
        DexConfig(connector="bigquery", budget=Budget(session_ceiling=1_000_000_000.0)),
        tmp_path,
    )
    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    _fake_runner_factory(monkeypatch, returncode=0)
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "transform",
            "build",
            "--target",
            "dev",
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert [w for w in envelope["warnings"] if "budget.session_ceiling" in w] == []


def test_a_billed_build_under_a_host_cap_alone_stays_quiet(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """#787: a host's cap bounds the day even where the file sets no ceiling, so
    the build must not say the day is unbounded."""

    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.session_cap import SESSION_CEILING_CAP_ENV

    monkeypatch.setenv(SESSION_CEILING_CAP_ENV, "1000000000")
    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
    )
    _fake_runner_factory(monkeypatch, returncode=0)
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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert [w for w in envelope["warnings"] if "budget.session_ceiling" in w] == []
    assert envelope["data"]["session_ceiling_cap"] == {
        "value": 1_000_000_000.0,
        "unit": "bytes",
        "source": "environment",
    }


def test_a_running_build_holds_its_headroom_and_gives_it_back(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The case the reservation exists for, on the command where it matters most.

    A build is the longest billed command dex has, and it settles outside the
    cost gate entirely: dbt executes the statements, so nothing reaches the
    ledger until the run finishes. For as long as it runs, its headroom used to
    look free, and a concurrent `explore profile` was admitted against a daily
    budget the build had already committed.

    The probe fires from inside the fake dbt runner, which is exactly the window
    a real build is open for.
    """

    import json as json_mod

    from exmergo_dex_core.config import Budget, DexConfig
    from exmergo_dex_core.connect import new_cost_gate
    from exmergo_dex_core.envelope import Paradigm
    from exmergo_dex_core.guards.cost_guard import OverCeilingError, utc_day_start
    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    config = DexConfig(
        connector="bigquery",
        budget=Budget(ceiling=100_000_000.0, session_ceiling=8_000_000.0),
    )
    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=5_000_000.0,
        per_node={"stg_customers": 5_000_000.0},
        confirmed=True,
        ceiling=100_000_000,
        store=store,
        session_ceiling=8_000_000.0,
    )

    refused: list[bool] = []

    def probe_while_dbt_runs():
        # A second command arriving mid-build. 5 MB is held of an 8 MB day, so a
        # 5 MB scan no longer fits, and before reservations it would have.
        concurrent = new_cost_gate(
            "bigquery", config, store, confirmed=True, command="explore profile"
        )
        try:
            concurrent.preflight_command(5_000_000.0)
        except OverCeilingError:
            refused.append(True)
        finally:
            concurrent.settle()

    target_dir = dex_target(bigquery_project_dir)
    run_results = json_mod.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 3_000_000},
                }
            ]
        }
    )
    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    import subprocess as _subprocess

    def fake(timeout: float, cwd, env=None):
        def run(argv: list[str]):
            probe_while_dbt_runs()
            target_dir.mkdir(parents=True, exist_ok=True)
            (target_dir / "run_results.json").write_text(run_results, encoding="utf-8")
            return _subprocess.CompletedProcess(args=argv, returncode=0, stdout="")

        return run

    monkeypatch.setattr(build_module, "_default_runner", fake)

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
            "--confirm",
            "--budget",
            "100000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert refused == [True], "a concurrent command was admitted against held headroom"

    # ...and the hold is given back once dbt returns, so the day settles to what
    # the build really cost rather than to what it was quoted.
    assert (
        store.spend_since(utc_day_start(), field="billed_bytes", connector="bigquery")
        == 3_000_000
    )
    assert envelope["data"]["spend"]["session_spent_today"] == 3_000_000


# --- node identity: which test warned (the field report behind --verify) ------


def _node_results(*entries: dict) -> str:
    return json.dumps({"results": list(entries)})


def test_a_warning_test_node_is_named_rather_than_hashed(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """A green build with warnings has to say which nodes warned.

    dbt's unique id for a generic test ends in a content hash, so taking the
    last segment named every test in the envelope something like `3249b83c15`.
    A caller with seventeen warnings and a suspicion that one of them is new
    had no way to tell which seventeen they were.
    """

    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(dbt_project_dir) / "run_results.json",
            _node_results(
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "success",
                    "execution_time": 1.0,
                },
                {
                    "unique_id": ("test.dex_test.not_null_stg_customers_id.3249b83c15"),
                    "status": "warn",
                    "execution_time": 0.1,
                },
            ),
        ),
    )
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm"],
        capsys,
    )
    assert rc == 0, envelope
    by_status = {n["status"]: n for n in envelope["data"]["nodes"]}
    assert by_status["warn"]["name"] == "not_null_stg_customers_id"
    assert (
        by_status["warn"]["unique_id"]
        == "test.dex_test.not_null_stg_customers_id.3249b83c15"
    )
    # A model's id has no trailing hash, so its name is untouched.
    assert by_status["success"]["name"] == "stg_customers"


def test_a_versioned_model_is_named_with_its_version(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """dbt's id for a versioned model ends in `v<N>`, so the last segment named
    it `v2`, and the manifest's `name` is shared by every version of it. The
    envelope names it the way `dbt ls` and `--select` do."""

    _write_manifest(
        dbt_project_dir,
        {
            f"model.dex_test.dim_customers.v{v}": {
                "resource_type": "model",
                "name": "dim_customers",
                "version": v,
                "latest_version": 2,
            }
            for v in (1, 2)
        },
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(dbt_project_dir) / "run_results.json",
            _node_results(
                *(
                    {
                        "unique_id": f"model.dex_test.dim_customers.v{v}",
                        "status": "success",
                        "execution_time": 1.0,
                    }
                    for v in (1, 2)
                )
            ),
        ),
    )
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm"],
        capsys,
    )
    assert rc == 0, envelope
    assert sorted(n["name"] for n in envelope["data"]["nodes"]) == [
        "dim_customers.v1",
        "dim_customers.v2",
    ]


# --- --verify: the sweep folded onto the build --------------------------------


def test_a_build_does_not_verify_unless_asked(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _fake_runner_factory(monkeypatch, returncode=0)
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm"],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["verification"] == {
        "ran": False,
        "reason": "not requested; re-run with --verify to sweep",
    }


def test_a_verified_build_reports_findings_and_stays_ok(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Findings never turn a build dbt completed into a failure.

    They ride `data.verification`, the status stays `ok`, `errors` stays empty,
    and a pointer line in `warnings` says they are there so a caller scanning
    warnings alone still learns about them.
    """

    target = dex_target(dbt_project_dir)
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "test.dex_test.relationships_orders.abc123": {
                        "name": "relationships_orders",
                        "resource_type": "test",
                    }
                }
            }
        ),
        encoding="utf-8",
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            target / "run_results.json",
            _node_results(
                {
                    "unique_id": "test.dex_test.relationships_orders.abc123",
                    "status": "warn",
                    "message": "got 12 results, configured to warn if != 0",
                    "execution_time": 0.1,
                }
            ),
        ),
    )
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm", "--verify"],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    assert envelope["errors"] == []
    verification = envelope["data"]["verification"]
    assert verification["ran"] is True
    assert verification["finding_count"] == 1
    finding = verification["findings"][0]
    assert finding["code"] == "node_warned"
    assert finding["identifier"] == "relationships_orders"
    assert any("data.verification.findings" in w for w in envelope["warnings"])


def test_a_failed_verified_build_names_the_failed_and_skipped_nodes(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The error envelope is built by hand rather than through `to_envelope`,
    so the payload has to reach it separately. A half-built project is also
    when "which node failed, and what did it take down with it" is worth most.
    """

    target = dex_target(dbt_project_dir)
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.dex_test.stg_customers": {
                        "name": "stg_customers",
                        "resource_type": "model",
                    },
                    "model.dex_test.mart_customers": {
                        "name": "mart_customers",
                        "resource_type": "model",
                        "depends_on": {"nodes": ["model.dex_test.stg_customers"]},
                    },
                }
            }
        ),
        encoding="utf-8",
    )
    _fake_runner_factory(
        monkeypatch,
        returncode=1,
        stdout=json.dumps({"info": {"level": "error", "msg": "Database Error"}}),
        run_results_json=(
            target / "run_results.json",
            _node_results(
                {
                    "unique_id": "model.dex_test.stg_customers",
                    "status": "error",
                    "message": "relation raw.customers does not exist",
                    "execution_time": 0.2,
                },
                {
                    "unique_id": "model.dex_test.mart_customers",
                    "status": "skipped",
                    "execution_time": 0.0,
                },
            ),
        ),
    )
    rc, envelope = _run(
        ["--repo-root", str(tmp_path), "transform", "build", "--confirm", "--verify"],
        capsys,
    )
    assert rc == 1
    assert envelope["status"] == "error"
    verification = envelope["data"]["verification"]
    codes = {f["code"]: f for f in verification["findings"]}
    assert set(codes) == {"node_failed", "node_skipped"}
    assert codes["node_skipped"]["data"]["caused_by"] == "stg_customers"
    # A half-built dev target is a mix of this run's output and the last one's,
    # so its row counts are not judged and the envelope says why.
    assert "did not complete" in verification["suppressed"]["row_population"]


@dataclass
class _Meta:
    """One catalog row, as `list_objects` returns it."""

    identifier: str
    row_count: int | None = None


def _verifiable_manifest(project: Path, *, materialized: str) -> None:
    """A one-model project whose driving parent is a source relation.

    The model loses every row to its join, which is the shape `row_loss` exists
    for; ``materialized`` decides whether the warehouse keeps a row count for it
    and therefore whether the sweep has anything to price.

    Writes the run results a `dbt compile` leaves behind as well as the
    manifest, because that pair is what pricing reads and the selection in it is
    what scopes the sweep. A build that follows overwrites them with its own.
    """

    target = dex_target(project)
    target.mkdir(parents=True, exist_ok=True)
    (target / "run_results.json").write_text(
        json.dumps(
            {
                "results": [
                    {"unique_id": "model.dex_test.fct_orders", "status": "success"}
                ]
            }
        ),
        encoding="utf-8",
    )
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "sources": {
                    "source.dex_test.raw.orders": {
                        "name": "orders",
                        "relation_name": "`dex-test`.`raw`.`orders`",
                    }
                },
                "nodes": {
                    "model.dex_test.fct_orders": {
                        "name": "fct_orders",
                        "resource_type": "model",
                        "relation_name": "`dex-test`.`dbt_dev`.`fct_orders`",
                        "config": {"materialized": materialized},
                        "compiled_code": (
                            "select o.id from `dex-test`.`raw`.`orders` o "
                            "join `dex-test`.`raw`.`events` e on o.id = e.order_id"
                        ),
                    }
                },
            }
        ),
        encoding="utf-8",
    )


def _built_run_results() -> str:
    return json.dumps(
        {
            "results": [
                {
                    "unique_id": "model.dex_test.fct_orders",
                    "status": "success",
                    "execution_time": 1.0,
                    "adapter_response": {"bytes_billed": 3000},
                }
            ]
        }
    )


def test_a_metered_build_does_not_verify_or_connect_unless_asked(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The safety property: no scan a caller did not ask for."""

    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"fct_orders": 1000.0},
        confirmed=True,
        ceiling=100_000.0,
        query_estimate=50_000.0,
    )
    _verifiable_manifest(bigquery_project_dir, materialized="view")
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            _built_run_results(),
        ),
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--confirm",
            "--budget",
            "100000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["data"]["verification"]["ran"] is False
    assert adapter.queries == [], "a build that was not asked to verify scanned"
    assert adapter.estimated == [], "a build that was not asked to verify priced a scan"


def test_the_upfront_estimate_covers_the_build_and_its_verification(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """One estimate, one budget, one handshake.

    The row counts are priced during the build's own pricing pass, off the
    manifest the compile wrote, so an unconfirmed `--verify` returns a single
    number that covers both phases instead of agreeing to a build and then
    being asked again about the counts that judge it.
    """

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"fct_orders": 1000.0},
        confirmed=False,
        ceiling=None,
        query_estimate=50_000.0,
    )
    _verifiable_manifest(bigquery_project_dir, materialized="view")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--verify",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "needs_confirmation"
    # The build, the row counts, and the coverage probe of its one join (#857).
    assert envelope["data"]["estimated_bytes"] == 101_000.0
    assert envelope["data"]["per_table_bytes"]["(row counts)"] == 50_000.0
    assert envelope["data"]["per_table_bytes"]["(join overlap probes)"] == 50_000.0
    assert envelope["data"]["per_table_bytes"]["fct_orders"] == 1000.0


def test_a_table_materialization_adds_no_row_count_to_the_estimate(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """A warehouse keeps a row count for a table, so nothing has to be scanned
    to judge it. A view is the case that costs, and it is dbt's default."""

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"fct_orders": 1000.0},
        confirmed=False,
        ceiling=None,
        query_estimate=50_000.0,
    )
    _verifiable_manifest(bigquery_project_dir, materialized="table")
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--verify",
        ],
        capsys,
    )
    assert rc == 0, envelope
    # Only the join's coverage probe is a scan; the table's count is metadata.
    assert envelope["data"]["estimated_bytes"] == 51_000.0
    assert "(row counts)" not in envelope["data"]["per_table_bytes"]
    assert envelope["data"]["per_table_bytes"]["(join overlap probes)"] == 50_000.0


def test_a_verified_metered_build_reports_the_count_spend_beside_the_build(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """`data.spend` is what this command billed, and the counts are part of it.

    dbt bills outside the gate and the counts bill through it, so reporting
    dbt's figure alone would under-report the command. Under-reporting is the
    one direction a cost guard must never round.

    Issue #666: both the dbt row and the verification count row carry the gate's
    `reservation_id`, so `settled_ratios` folds them into one calibration point
    against the combined estimate rather than splitting the command in two.
    """

    from exmergo_dex_core.guards.cost_guard import settled_ratios
    from exmergo_dex_core.storage import FilesystemStore

    store = FilesystemStore(tmp_path)
    adapter = _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"fct_orders": 1000.0},
        confirmed=True,
        ceiling=1_000_000.0,
        store=store,
        query_estimate=50_000.0,
        objects=[
            _Meta("dex-test.raw.orders", 1000),
            _Meta("dex-test.raw.events", 1000),
            _Meta("dex-test.dbt_dev.fct_orders", None),
        ],
        counts=[0],
    )
    _verifiable_manifest(bigquery_project_dir, materialized="view")
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            _built_run_results(),
        ),
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--verify",
            "--confirm",
            "--budget",
            "1000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    # The counts are one batched statement, and the join's coverage one more.
    assert len(adapter.queries) == 2
    assert sum("dex_cov_rows_0" in sql for sql in adapter.queries) == 1
    # 3000 from dbt, 50000 each from the two statements dex issued through
    # the gate.
    assert envelope["data"]["spend"]["bytes_billed"] == 103_000.0
    assert envelope["data"]["spend"]["session_spent_today"] == 103_000.0
    verification = envelope["data"]["verification"]
    assert verification["ran"] is True
    assert verification["scope"] == ["fct_orders"]
    assert [f["code"] for f in verification["findings"]] == ["row_loss"]

    rows = [
        json.loads(line)
        for line in (tmp_path / ".dex" / "spend.jsonl").read_text().splitlines()
    ]
    settlements = [r for r in rows if r["entry"] == "settlement"]
    assert len(settlements) == 3
    assert [r["reservation_id"] for r in settlements] == [
        adapter.cost_gate.reservation_id
    ] * 3
    assert settled_ratios(rows, connector="bigquery", field="billed_bytes") == [
        pytest.approx(103_000.0 / 101_000.0)
    ]


def test_a_verified_build_whose_dev_target_is_out_of_scope_says_so(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The metered default, before the dev-namespace fold takes effect: dbt
    writes to a dataset that is refused as a source, so a sweep that just
    compared what it could see would report nothing and look clean."""

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=1000.0,
        per_node={"fct_orders": 1000.0},
        confirmed=True,
        ceiling=1_000_000.0,
        query_estimate=0.0,
        objects=[_Meta("dex-test.raw.orders", 1000)],
    )
    _verifiable_manifest(bigquery_project_dir, materialized="table")
    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            dex_target(bigquery_project_dir) / "run_results.json",
            _built_run_results(),
        ),
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--verify",
            "--confirm",
            "--budget",
            "1000000",
        ],
        capsys,
    )
    assert rc == 0, envelope
    suppressed = envelope["data"]["verification"]["suppressed"]
    assert "outside dex's read scope" in suppressed["row_population"]


# --- a verified build reads what dbt wrote, after dbt wrote it ---------------------
#
# A real Snowflake adapter over the fake connection, opened through the engine's
# own funnel and priced by the real `compile_estimate`, with a fake dbt that writes
# into the fake warehouse when it builds. What the earlier verify tests stub
# (resolving the dev namespace, the listing the sweep judges) is the subject here.

_SF_MODEL = "model.dex_test.dim_customers"
_SF_RELATION = "DEV.DBT_DEV.DIM_CUSTOMERS"


def _sf_table(database: str, schema: str, name: str, rows: int):
    from fakes.snowflake import FakeSnowflakeTable

    return FakeSnowflakeTable(
        database=database,
        schema=schema,
        name=name,
        columns=[("ID", "FIXED", False)],
        rows=rows,
        bytes=rows * 1_000_000,
    )


@dataclass
class _SnowflakeBuild:
    connection: object
    ledger: Path
    dbt: list


def _snowflake_build(
    monkeypatch,
    project: Path,
    repo: Path,
    *,
    built_rows: int,
    rows_before: int | None = None,
    empty_dev_schema: bool = False,
    databases: tuple[str, ...] = ("RAW.PUBLIC",),
    listing_fails: bool = False,
    warehouse_state: str = "SUSPENDED",
    auto_suspend: int | None = 60,
    others_running: int = 0,
    returncode: int = 0,
    raise_exc: Exception | None = None,
    write_run_results: bool = True,
    wakes_warehouse: bool = True,
) -> _SnowflakeBuild:
    """One project, one model, and a warehouse dbt is about to write into.

    ``dim_customers`` left-joins orders onto customers, so a build that lands
    more rows than the 4 customers is a fanout. ``rows_before`` is a relation
    an earlier build left behind; without it the dev schema does not exist
    until dbt creates it, unless ``empty_dev_schema`` says it was created empty.

    dbt reports 1.5 seconds of node time spread over a 4-second run, and wakes
    the warehouse the way a real build does. ``others_running`` is other
    sessions' load, still there when the build finishes. ``wakes_warehouse``
    false stands for a build whose statements Snowflake answers without the
    warehouse, as it does a view's DDL, so a suspended warehouse stays
    suspended; only the warehouse's state is modelled, not the model that
    makes it so.
    """

    pytest.importorskip("snowflake.connector")
    from fakes.snowflake import FakeSnowflakeConnection, FakeWarehouse

    from exmergo_dex_core import connect
    from exmergo_dex_core.adapters.snowflake import SnowflakeAdapter
    from exmergo_dex_core.transform import dev_target

    tables = [
        _sf_table("RAW", "PUBLIC", "CUSTOMERS", 4),
        _sf_table("RAW", "PUBLIC", "ORDERS", 5),
    ]
    if rows_before is not None:
        tables.append(_sf_table("DEV", "DBT_DEV", "DIM_CUSTOMERS", rows_before))
    connection = FakeSnowflakeConnection(
        tables=tables,
        warehouses=[
            FakeWarehouse(
                name="DEX_WH",
                size="X-Small",
                state=warehouse_state,
                auto_suspend=auto_suspend,
                running=others_running,
            )
        ],
        empty_databases=["DEV"],
        empty_schemas=["DEV.DBT_DEV"] if empty_dev_schema else [],
    )

    def opener(**kwargs):
        config = kwargs["config"]
        adapter = SnowflakeAdapter(
            connection=connection,
            cost_gate=connect.new_cost_gate(
                "snowflake",
                config,
                kwargs["store"],
                budget=kwargs.get("budget"),
                confirmed=kwargs.get("confirmed", False),
                command=kwargs.get("command"),
            ),
            target=config.snowflake,
            account="TESTORG-TESTACCT",
            auth_method="named_connection:key_pair",
            scope_override=kwargs.get("scopes"),
            clock=connection.clock,
        )
        if listing_fails:

            def boom(*, include_views: bool = True):
                raise RuntimeError("the metadata service went away")

            adapter.list_objects = boom
        return adapter

    monkeypatch.setattr(connect, "open_adapter", opener)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])

    (repo / ".dex").mkdir(exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        "connector: snowflake\n"
        "dbt_project_dir: analytics\n"
        "snowflake:\n"
        "  connection_name: fake\n"
        "  warehouse: DEX_WH\n"
        f"  databases: [{', '.join(databases)}]\n"
        "  dev_database: DEV\n"
        "  dev_schema: DBT_DEV\n"
        "budget:\n"
        "  session_ceiling: 3600\n",
        encoding="utf-8",
    )
    target = dex_target(project)
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "sources": {
                    f"source.dex_test.raw.{name}": {
                        "name": name,
                        "relation_name": f"RAW.PUBLIC.{name.upper()}",
                    }
                    for name in ("customers", "orders")
                },
                "nodes": {
                    _SF_MODEL: {
                        "name": "dim_customers",
                        "resource_type": "model",
                        "relation_name": _SF_RELATION,
                        "config": {"materialized": "table"},
                        "compiled_code": (
                            "select c.id, o.amount from RAW.PUBLIC.CUSTOMERS c "
                            "left join RAW.PUBLIC.ORDERS o on o.customer_id = c.id"
                        ),
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    def dbt_writes(argv: list[str]) -> None:
        if "build" not in argv:
            return
        warehouse = connection.warehouses[0]
        if wakes_warehouse and warehouse.state != "STARTED":
            warehouse.state = "STARTED"
            warehouse.resumed_on = "2026-01-01T00:01:00.000-08:00"
        connection.tables[:] = [
            t for t in connection.tables if t.identifier.upper() != _SF_RELATION
        ]
        connection.tables.append(
            _sf_table("DEV", "DBT_DEV", "DIM_CUSTOMERS", built_rows)
        )

    dbt = _fake_runner_factory(
        monkeypatch,
        returncode=returncode,
        raise_exc=raise_exc,
        run_results_json=(
            (
                target / "run_results.json",
                json.dumps(
                    {
                        "elapsed_time": 4.0,
                        "results": [
                            {
                                "unique_id": _SF_MODEL,
                                "status": "success" if returncode == 0 else "error",
                                "execution_time": 1.5,
                            }
                        ],
                    }
                ),
            )
            if write_run_results
            else None
        ),
        on_run=dbt_writes,
    )
    return _SnowflakeBuild(
        connection=connection, ledger=repo / ".dex" / "spend.jsonl", dbt=dbt
    )


def _sf_build_verify(repo: Path, capsys, *flags: str, confirm: bool = True):
    argv = ["--repo-root", str(repo), *flags]
    if confirm:
        argv += ["--confirm", "--budget", "600"]
    return _run([*argv, "transform", "build", "--verify"], capsys)


def _settled_seconds(ledger: Path) -> float:
    """What the build's own settlement row ledgered: dbt bills outside the gate,
    so this row is the only record of its seconds."""

    entries = [json.loads(line) for line in ledger.read_text().splitlines()]
    return sum(
        float(e.get("billed_seconds") or 0)
        for e in entries
        if e.get("entry") == "settlement" and e.get("command") == "transform build"
    )


def test_a_first_verified_snowflake_build_judges_the_schema_it_created(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The dev schema does not exist until dbt creates it. Before, that priced
    every node at nothing (each one failed to resolve the dev namespace), and
    once dbt had built and billed, listing it raised: the envelope said `error`
    and the build's seconds never reached the ledger."""

    run = _snowflake_build(monkeypatch, dbt_project_dir, tmp_path, built_rows=6)

    rc, priced = _sf_build_verify(tmp_path, capsys, confirm=False)
    assert rc == 0, priced
    assert priced["status"] == "needs_confirmation"
    assert priced["data"]["per_table_seconds"]["dim_customers"] > 0
    assert not any("could not be priced" in n for n in priced["data"]["notes"])

    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    verification = envelope["data"]["verification"]
    assert "row_population" not in verification["suppressed"]
    fanout = [f for f in verification["findings"] if f["code"] == "row_fanout"]
    assert [(f["identifier"], f["data"]["row_count"]) for f in fanout] == [
        ("dim_customers", 6)
    ]
    assert envelope["connection"]["target"]["databases"] == [
        "RAW.PUBLIC",
        "DEV.DBT_DEV",
    ]
    # The 4-second run plus the 60-second idle tail, on a warehouse it resumed,
    # plus the coverage probe of the model's one join (#857).
    assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(64.5)
    assert _settled_seconds(run.ledger) == pytest.approx(64.5)
    # The counts came from the catalog: the only data statement is the probe.
    assert [
        "DEX_COV_ROWS_0" in stmt.sql.upper() for stmt in run.connection.data_statements
    ] == [True]


def test_a_first_verified_snowflake_build_into_an_empty_schema_judges_it(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """The schema exists and holds nothing, so before the build the listing is
    empty. Judging on that listing reported the dev target as out of scope."""

    _snowflake_build(
        monkeypatch, dbt_project_dir, tmp_path, built_rows=6, empty_dev_schema=True
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc == 0, envelope
    verification = envelope["data"]["verification"]
    assert "row_population" not in verification["suppressed"]
    assert "row_fanout" in [f["code"] for f in verification["findings"]]


@pytest.mark.parametrize(
    ("rows_before", "built_rows", "codes"),
    [(4, 6, ["row_fanout"]), (6, 4, [])],
    ids=["introduces-a-fanout", "fixes-a-fanout"],
)
def test_a_verified_rebuild_is_judged_on_the_counts_dbt_just_wrote(
    dbt_project_dir: Path,
    tmp_path: Path,
    capsys,
    monkeypatch,
    rows_before,
    built_rows,
    codes,
):
    """A table's count comes from the catalog, and the catalog was listed while
    pricing, before dbt rebuilt it. Judged on that, a rebuild that introduced a
    fanout read clean, and one that fixed it was still flagged."""

    _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        rows_before=rows_before,
        built_rows=built_rows,
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc == 0, envelope
    findings = envelope["data"]["verification"]["findings"]
    assert [f["code"] for f in findings if f["axis"] == "row_population"] == codes


def test_a_verified_build_whose_listing_fails_still_settles_and_ledgers_its_spend(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """dbt has built and billed by the time the sweep lists, so a failure there
    is a reason the sweep could not judge, never the command's result."""

    run = _snowflake_build(
        monkeypatch, dbt_project_dir, tmp_path, built_rows=6, listing_fails=True
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    reason = envelope["data"]["verification"]["suppressed"]["row_population"]
    assert reason.startswith("the relations this build wrote could not be listed")
    assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(64.0)
    assert _settled_seconds(run.ledger) == pytest.approx(64.0)


def test_a_snowflake_build_settled_without_the_uptime_model_says_it_is_a_floor():
    """Pricing degrades to no adapter when no connection opens, and then nothing
    read the warehouse, so dbt's statement time is all the settlement has. That
    figure is a floor, and a caller enforcing a ceiling against it has to know."""

    from exmergo_dex_core.envelope import Cost
    from exmergo_dex_core.storage.memory import MemoryStore
    from exmergo_dex_core.transform.commands import _shape_build_result

    summary = {
        "target": "dev",
        "success": True,
        "returncode": 0,
        "nodes": [{"unique_id": _SF_MODEL, "status": "success", "execution_time": 1.5}],
        "counts": {"success": 1},
        "messages": [],
        "elapsed_seconds": 4.0,
    }
    cost = Cost(paradigm=Paradigm.COMPUTE_TIME, estimate=None, ceiling=600.0)
    store = MemoryStore()
    result = _shape_build_result(
        summary, cost, Paradigm.COMPUTE_TIME, "snowflake", store, adapter=None
    )
    assert result.spend["seconds_billed"] == pytest.approx(1.5)
    assert any("which is a lower bound" in w for w in result.warnings)
    assert "elapsed_seconds" not in result.data()
    # Settled with no gate, so the row declares `reservation_id: null`.
    assert store.spend_entries()[0]["reservation_id"] is None


def _sf_build(repo: Path, capsys, *, confirm: bool = True):
    argv = ["--repo-root", str(repo)]
    if confirm:
        argv += ["--confirm", "--budget", "600"]
    return _run([*argv, "transform", "build"], capsys)


def _uptime_notes(envelope: dict) -> list[str]:
    return [w for w in envelope["warnings"] if "no statement reported" in w]


def test_a_build_that_resumed_the_warehouse_settles_its_uptime(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Snowflake bills uptime: the resume, the whole run, and the idle tail
    until AUTO_SUSPEND. dbt's 1.5 seconds of node time was what used to settle,
    flagged as settled."""

    run = _snowflake_build(monkeypatch, dbt_project_dir, tmp_path, built_rows=4)
    rc, priced = _sf_build(tmp_path, capsys, confirm=False)
    assert priced["status"] == "needs_confirmation"
    assert priced["data"]["per_table_seconds"]["(warehouse uptime)"] == 60
    assert any("first statement resumes it" in n for n in priced["data"]["notes"])

    rc, envelope = _sf_build(tmp_path, capsys)
    assert rc == 0, envelope
    spend = envelope["data"]["spend"]
    assert spend["seconds_billed"] == pytest.approx(64.0)
    assert spend["seconds_billed"] >= 60
    assert spend["settled"] is True
    assert spend["credits_billed"] == pytest.approx(64.0 / 3600, abs=1e-6)
    assert _settled_seconds(run.ledger) == pytest.approx(64.0)
    rows = [json.loads(line) for line in run.ledger.read_text().splitlines()]
    # The claim on the resume cycle is a zero row of its own (#664).
    settlements = [
        r for r in rows if r["entry"] == "settlement" and not r["warehouse_claim"]
    ]
    assert len(settlements) == 1, "the uptime joins dbt's row, keeping one ratio"
    assert settlements[0]["reservation_id"] == rows[0]["reservation_id"]
    [note] = _uptime_notes(envelope)
    assert "This command resumed DEX_WH" in note
    assert "elapsed_seconds" not in envelope["data"]


def test_a_build_on_a_running_warehouse_pays_its_idle_tail_and_no_minimum(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    run = _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        warehouse_state="STARTED",
        auto_suspend=10,
    )
    rc, envelope = _sf_build(tmp_path, capsys)
    assert rc == 0, envelope
    # The 4-second run and a 10-second tail; nothing was resumed.
    assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(14.0)
    assert _settled_seconds(run.ledger) == pytest.approx(14.0)
    assert "DEX_WH was already running" in _uptime_notes(envelope)[0]


def test_a_build_on_a_warehouse_others_keep_busy_charges_no_idle_tail(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        warehouse_state="STARTED",
        others_running=1,
    )
    rc, envelope = _sf_build(tmp_path, capsys)
    assert rc == 0, envelope
    # The run's own wall time, and no tail: the build is not the last user.
    assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(4.0)
    assert "no idle tail is charged" in _uptime_notes(envelope)[0]


@pytest.mark.parametrize("wakes", [True, False], ids=["woke_it", "never_woke_it"])
def test_a_build_notes_uptime_exactly_when_it_claims_the_warehouse(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch, wakes: bool
):
    """The note and the ledger's claim move together (#2007): a build that woke
    the warehouse claims it and says what the uptime added, and one Snowflake
    answered without the warehouse (the live suite's old view probe on a
    suspended warehouse) claims nothing, notes nothing and is charged dbt's own
    statement time alone, because no uptime was billed."""

    run = _snowflake_build(
        monkeypatch, dbt_project_dir, tmp_path, built_rows=4, wakes_warehouse=wakes
    )
    rc, envelope = _sf_build(tmp_path, capsys)
    assert rc == 0, envelope
    rows = [
        json.loads(line) for line in run.ledger.read_text(encoding="utf-8").splitlines()
    ]
    claims = [
        r["warehouse_claim"]
        for r in rows
        if r["command"] == "transform build" and r["warehouse_claim"]
    ]
    notes = _uptime_notes(envelope)
    assert bool(claims) is wakes, rows
    assert bool(notes) is wakes, envelope["warnings"]
    if wakes:
        assert "This command resumed DEX_WH" in notes[0]
        assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(64.0)
    else:
        assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(1.5)


def test_a_failed_build_reports_the_uptime_it_ledgered_and_counts_it_once(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    run = _snowflake_build(
        monkeypatch, dbt_project_dir, tmp_path, built_rows=4, returncode=1
    )
    rc, envelope = _sf_build(tmp_path, capsys)
    assert rc != 0
    assert envelope["status"] == "error"
    assert envelope["data"]["spend"]["seconds_billed"] == pytest.approx(64.0)
    assert _settled_seconds(run.ledger) == pytest.approx(64.0)
    rows = [json.loads(line) for line in run.ledger.read_text().splitlines()]
    assert sum(
        float(r.get("billed_seconds") or 0) for r in rows if r["entry"] == "settlement"
    ) == pytest.approx(64.0)


def test_a_verified_build_narrowed_by_a_scope_flag_still_reads_its_dev_target(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """`--scope` narrows the sources; it does not take away the build's subject."""

    _snowflake_build(
        monkeypatch, dbt_project_dir, tmp_path, built_rows=6, databases=("RAW",)
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys, "--scope", "RAW.PUBLIC")
    assert rc == 0, envelope
    verification = envelope["data"]["verification"]
    assert "row_fanout" in [f["code"] for f in verification["findings"]]
    assert envelope["connection"]["target"]["databases"] == [
        "RAW.PUBLIC",
        "DEV.DBT_DEV",
    ]


def test_a_dev_target_covered_by_the_allowlist_is_judged_on_a_first_build(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """An allowlist naming the whole dev database already covers the dev schema.
    The old fold appended the schema anyway, as text, and a first build then
    failed to resolve it."""

    _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=6,
        databases=("RAW.PUBLIC", "DEV"),
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc == 0, envelope
    assert "row_fanout" in [
        f["code"] for f in envelope["data"]["verification"]["findings"]
    ]
    assert envelope["connection"]["target"]["databases"] == ["RAW.PUBLIC", "DEV"]


def test_snowflake_build_timeout_settles_uptime_and_nodes(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #667: when a dbt build times out on Snowflake after running statements,
    its execution time is observed in the warehouse uptime model, settled alongside
    uptime overhead (resume minimum + auto-suspend tail), and ledgered."""
    import subprocess

    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    run = _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        config=load_config(tmp_path),
        store=FilesystemStore(tmp_path),
        connector="snowflake",
        confirmed=True,
        budget=3600,
    )
    with pytest.raises(subprocess.TimeoutExpired):
        engine.build(target="dev")

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["seconds_billed"] == 64.0
    assert spend["settled"] is True
    assert spend["unknown_settlement"] is False

    # 1.5s statement time + 62.5s overhead (auto-suspend tail) = 64.0s
    assert _settled_seconds(run.ledger) == 64.0


def test_snowflake_build_timeout_with_no_artifact_reports_unknown_settlement(
    dbt_project_dir: Path, tmp_path: Path, monkeypatch
):
    """Issue #667: when a dbt build times out on Snowflake before writing
    run_results.json, settled_spend() reports unknown_settlement: true and
    settled: false."""
    import subprocess

    from exmergo_dex_core.config import load_config
    from exmergo_dex_core.engine import DexEngine
    from exmergo_dex_core.storage import FilesystemStore

    run = _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        write_run_results=False,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
    )
    engine = DexEngine(
        repo_root=tmp_path,
        config=load_config(tmp_path),
        store=FilesystemStore(tmp_path),
        connector="snowflake",
        confirmed=True,
        budget=3600,
    )
    with pytest.raises(subprocess.TimeoutExpired):
        engine.build(target="dev")

    spend = engine.settled_spend()
    assert spend is not None
    assert spend["seconds_billed"] is None
    assert spend["settled"] is False
    assert spend["unknown_settlement"] is True
    assert not run.ledger.exists() or _settled_seconds(run.ledger) == 0.0


def test_cli_build_timeout_populates_envelope_spend(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """Issue #667: when transform build times out from the CLI, the error envelope
    carries data.spend with the partial settled spend or unknown_settlement."""
    import subprocess

    # 1. With run_results: carries settled spend
    _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc != 0
    assert envelope["status"] == "error"
    assert envelope["data"]["spend"]["seconds_billed"] == 64.0
    assert envelope["data"]["spend"]["settled"] is True
    assert envelope["data"]["spend"]["unknown_settlement"] is False

    # 2. Without run_results: carries unknown_settlement
    _snowflake_build(
        monkeypatch,
        dbt_project_dir,
        tmp_path,
        built_rows=4,
        write_run_results=False,
        raise_exc=subprocess.TimeoutExpired(cmd=["dbt", "build"], timeout=30),
    )
    rc, envelope = _sf_build_verify(tmp_path, capsys)
    assert rc != 0
    assert envelope["status"] == "error"
    assert envelope["data"]["spend"]["seconds_billed"] is None
    assert envelope["data"]["spend"]["settled"] is False
    assert envelope["data"]["spend"]["unknown_settlement"] is True


@pytest.mark.parametrize(
    "dataset",
    [
        # A custom `generate_schema_name` that lands outside the dev naming.
        pytest.param("marts", id="outside-the-dev-naming"),
        # dbt's default naming for `+schema: marts` (#1155).
        pytest.param("dbt_dev_marts", id="derived-from-the-dev-dataset"),
        # the layered schemas prefix form from transform init --layered-schemas (#1201).
        pytest.param("marts_dev", id="layered-schemas-prefix-form"),
    ],
)
def test_a_verified_build_whose_dev_dataset_was_never_created_says_so(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch, dataset
):
    """BigQuery prices with a dry run that never resolves the scope, and lists
    afresh each time, so a dev dataset dbt creates reads after the build. The
    one case left is a build that writes nothing into it (every model in a
    custom schema), so it is never created. That listing once raised after the
    build had billed; it is the out-of-scope suppression it should have been.

    A custom schema dbt derives from the dev dataset (``dbt_dev_marts``) is this
    target's own output, so it is read and judged instead (#1155)."""

    pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient, FakeTable
    from google.cloud import bigquery

    from exmergo_dex_core import connect
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.transform import dev_target

    def table(dataset: str, name: str, rows: int) -> FakeTable:
        return FakeTable(
            project="dex-test",
            dataset_id=dataset,
            table_id=name,
            schema=[bigquery.SchemaField("id", "INTEGER")],
            num_rows=rows,
            num_bytes=rows * 100,
        )

    client = FakeBigQueryClient(project="dex-test", tables=[table("raw", "orders", 5)])

    def opener(**kwargs):
        config = kwargs["config"]
        return BigQueryAdapter(
            project="dex-test",
            cost_gate=connect.new_cost_gate(
                "bigquery",
                config,
                kwargs["store"],
                budget=kwargs.get("budget"),
                confirmed=kwargs.get("confirmed", False),
                command=kwargs.get("command"),
            ),
            target=config.bigquery,
            client=client,
            principal_type="user",
        )

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    monkeypatch.setattr(connect, "open_adapter", opener)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    monkeypatch.setattr(
        build_module,
        "compile_estimate",
        lambda *a, **k: build_module.BuildEstimate(0.0, {}, []),
    )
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
    target = dex_target(bigquery_project_dir)
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(
        json.dumps(
            {
                "nodes": {
                    "model.dex_test.fct_orders": {
                        "name": "fct_orders",
                        "resource_type": "model",
                        "relation_name": f"`dex-test`.`{dataset}`.`fct_orders`",
                        "config": {"materialized": "table"},
                        "compiled_code": "select o.id from `dex-test`.`raw`.`orders` o",
                    }
                }
            }
        ),
        encoding="utf-8",
    )

    def dbt_writes(argv: list[str]) -> None:
        if "build" in argv:
            client.tables[f"dex-test.{dataset}.fct_orders"] = table(
                dataset, "fct_orders", 5
            )

    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(target / "run_results.json", _built_run_results()),
        on_run=dbt_writes,
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--confirm",
            "--budget",
            "1000000",
            "transform",
            "build",
            "--verify",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    verification = envelope["data"]["verification"]
    if dataset == "marts":
        reason = verification["suppressed"]["row_population"]
        assert "outside dex's read scope" in reason
        assert "custom schema" in reason
        assert "generate_schema_name" in reason
    else:
        assert "row_population" not in verification["suppressed"]
        notes = envelope["data"].get("notes") or []
        assert any(dataset in n for n in notes), notes


def test_layered_schemas_build_verification_reads_all_layers_on_warehouse(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """a warehouse project scaffolded with layered schemas gets row-population
    and declared-fact checks on staging, intermediate, and mart models, and notes
    name each namespace read (#1201)."""

    pytest.importorskip("google.cloud.bigquery")
    from fakes.bigquery import FakeBigQueryClient, FakeTable
    from google.cloud import bigquery

    from exmergo_dex_core import connect
    from exmergo_dex_core.adapters.bigquery import BigQueryAdapter
    from exmergo_dex_core.transform import dev_target

    def table(dataset: str, name: str, rows: int) -> FakeTable:
        return FakeTable(
            project="dex-test",
            dataset_id=dataset,
            table_id=name,
            schema=[bigquery.SchemaField("id", "INTEGER")],
            num_rows=rows,
            num_bytes=rows * 100,
        )

    client = FakeBigQueryClient(project="dex-test", tables=[table("raw", "orders", 5)])

    def opener(**kwargs):
        config = kwargs["config"]
        return BigQueryAdapter(
            project="dex-test",
            cost_gate=connect.new_cost_gate(
                "bigquery",
                config,
                kwargs["store"],
                budget=kwargs.get("budget"),
                confirmed=kwargs.get("confirmed", False),
                command=kwargs.get("command"),
            ),
            target=config.bigquery,
            client=client,
            principal_type="user",
        )

    build_module = importlib.import_module("exmergo_dex_core.transform.build")
    monkeypatch.setattr(connect, "open_adapter", opener)
    monkeypatch.setattr(dev_target, "check", lambda *a, **k: [])
    monkeypatch.setattr(
        build_module,
        "compile_estimate",
        lambda *a, **k: build_module.BuildEstimate(0.0, {}, []),
    )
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
    target = dex_target(bigquery_project_dir)
    target.mkdir(parents=True, exist_ok=True)

    layers = [
        ("stg_orders", "staging_dev"),
        ("int_orders", "intermediate_dev"),
        ("fct_orders", "marts_dev"),
    ]
    sources = {
        "stg_orders": "`dex-test`.`raw`.`orders`",
        "int_orders": "`dex-test`.`staging_dev`.`stg_orders`",
        "fct_orders": "`dex-test`.`intermediate_dev`.`int_orders`",
    }
    nodes = {
        f"model.dex_test.{name}": {
            "name": name,
            "resource_type": "model",
            "relation_name": f"`dex-test`.`{ds}`.`{name}`",
            "config": {
                "materialized": "table",
                "meta": {"dex": {"grain": ["id"]}},
            },
            "columns": {
                "id": {
                    "name": "id",
                    "data_type": "INT64",
                }
            },
            "compiled_code": f"select id from {sources[name]}",  # noqa: S608
        }
        for name, ds in layers
    }
    (target / "manifest.json").write_text(
        json.dumps({"nodes": nodes}), encoding="utf-8"
    )

    def dbt_writes(argv: list[str]) -> None:
        if "build" in argv:
            for name, ds in layers:
                client.tables[f"dex-test.{ds}.{name}"] = table(ds, name, 5)

    _fake_runner_factory(
        monkeypatch,
        returncode=0,
        run_results_json=(
            target / "run_results.json",
            json.dumps(
                {
                    "results": [
                        {
                            "unique_id": f"model.dex_test.{name}",
                            "status": "success",
                            "execution_time": 1.0,
                            "adapter_response": {"bytes_billed": 1000},
                        }
                        for name, _ in layers
                    ]
                }
            ),
        ),
        on_run=dbt_writes,
    )
    rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--confirm",
            "--budget",
            "1000000",
            "transform",
            "build",
            "--verify",
        ],
        capsys,
    )
    assert rc == 0, envelope
    assert envelope["status"] == "ok"
    verification = envelope["data"]["verification"]
    assert "row_population" not in verification["suppressed"]
    notes = envelope["data"].get("notes") or []
    assert any(
        "intermediate_dev" in n and "marts_dev" in n and "staging_dev" in n
        for n in notes
    ), notes


# --- ShadowRun.show ------------------------------------------------------------


def _show_runner(calls: list, *, returncode: int = 0, stdout: str = ""):
    """A dbt stand-in for the copy: writes run_results where argv says, as dbt does."""

    import subprocess

    def run(argv: list[str]):
        calls.append(argv)
        target = Path(argv[argv.index("--target-path") + 1])
        target.mkdir(parents=True, exist_ok=True)
        (target / "run_results.json").write_text(
            json.dumps(
                {
                    "results": [
                        {
                            "unique_id": "model.dex_test.dex_mutation_equivalence",
                            "status": "success",
                            "execution_time": 0.4,
                            "adapter_response": {"bytes_billed": 10485760},
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        return subprocess.CompletedProcess(
            args=argv, returncode=returncode, stdout=stdout, stderr=""
        )

    return run


def _show_node_line(rows) -> str:
    return json.dumps(
        {
            "info": {"name": "ShowNode", "level": "info", "msg": "Previewing node"},
            "data": {"node_name": "x", "preview": json.dumps(rows), "is_inline": False},
        }
    )


def test_show_runs_one_select_in_the_copy_and_reads_its_row(dbt_project_dir: Path):
    """`dbt show` executes the node's SELECT and nothing else, so it is the one
    verb that can read an aggregate back without materializing anything."""

    from exmergo_dex_core.transform.build import ShadowRun

    calls: list = []
    rows = [{"only_in_mutant": 0}]
    runner = _show_runner(calls, stdout="not json\n" + _show_node_line(rows))
    with ShadowRun(dbt_project_dir, target="dev", runner=runner) as shadow:
        summary, got = shadow.show("dex_mutation_equivalence")
        copy = shadow.shadow

    assert got == rows
    argv = calls[0]
    assert argv[1] == "show"
    assert argv[argv.index("--select") + 1] == "dex_mutation_equivalence"
    assert argv[argv.index("--limit") + 1] == "1"
    assert argv[argv.index("--output") + 1] == "json"
    assert argv[argv.index("--indirect-selection") + 1] == "eager"
    assert Path(argv[argv.index("--project-dir") + 1]) == copy
    assert summary["nodes"][0]["execution_time"] == 0.4
    assert summary["bytes_billed"] == 10485760


def test_show_carries_no_dbt_message_when_the_warehouse_refuses(dbt_project_dir: Path):
    """A warehouse error can quote the value it failed on, so a failed show
    hands back no rows and none of dbt's text."""

    from exmergo_dex_core.transform.build import ShadowRun

    leaked = json.dumps(
        {
            "info": {
                "name": "RunResultError",
                "level": "error",
                "msg": "Bad int64 value: 'someone@example.com'",
            },
            "data": {},
        }
    )
    runner = _show_runner([], returncode=1, stdout=leaked)
    with ShadowRun(dbt_project_dir, target="dev", runner=runner) as shadow:
        summary, rows = shadow.show("dex_mutation_equivalence")

    assert rows is None
    assert summary["messages"] == []
    assert "someone@example.com" not in json.dumps(summary)


@pytest.mark.parametrize(
    "stdout",
    ["", _show_node_line({"not": "a list"}), _show_node_line(["not a row"])],
)
def test_show_without_a_readable_preview_returns_no_rows(
    dbt_project_dir: Path, stdout: str
):
    from exmergo_dex_core.transform.build import ShadowRun

    runner = _show_runner([], stdout=stdout)
    with ShadowRun(dbt_project_dir, target="dev", runner=runner) as shadow:
        _summary, rows = shadow.show("dex_mutation_equivalence")
    assert rows is None


def test_a_failed_build_message_never_carries_the_value_a_cast_failed_on():
    """A model that fails on a cast fails in the warehouse's words, which quote
    the row's value; the build keeps the words and masks the value (#1070)."""

    import subprocess

    from exmergo_dex_core.transform.build import _collect_messages

    line = json.dumps(
        {
            "info": {
                "name": "RunResultError",
                "level": "error",
                "msg": "Conversion Error: Could not convert string "
                "'zq_sentinel_7' to INT32",
            },
            "data": {},
        }
    )
    completed = subprocess.CompletedProcess(
        ["dbt"], 1, stdout=line + "\n", stderr="Bad int64 value: zq_sentinel_7"
    )
    messages = _collect_messages(completed)
    assert "zq_sentinel_7" not in json.dumps(messages)
    assert any(
        "Could not convert string <value withheld> to INT32" in m for m in messages
    )
    stderr_only = _collect_messages(
        subprocess.CompletedProcess(
            ["dbt"], 1, stdout="", stderr="Bad int64 value: zq_sentinel_7"
        )
    )
    assert stderr_only == ["Bad int64 value: <value withheld>"]


def test_a_build_message_masks_a_value_that_spans_a_line_break():
    """A value holding a line break is whole on no single line, so the message
    is masked before it is split into lines (#1412)."""

    import subprocess

    from exmergo_dex_core.transform.build import _collect_messages, _failed_node

    value = "zq_sentinel_7_head\nzq_sentinel_7_tail"
    message = f"Conversion Error: Could not convert string '{value}' to INT32"
    line = json.dumps(
        {"info": {"name": "RunResultError", "level": "error", "msg": message}}
    )
    messages = _collect_messages(
        subprocess.CompletedProcess(["dbt"], 1, stdout=line + "\n", stderr="")
    )
    assert "zq_sentinel_7" not in json.dumps(messages)
    stderr_only = _collect_messages(
        subprocess.CompletedProcess(["dbt"], 1, stdout="", stderr=message)
    )
    assert "zq_sentinel_7" not in json.dumps(stderr_only)
    header = json.dumps(
        {
            "info": {
                "level": "error",
                "msg": f"Database Error in model bad (models/bad.sql)\n  {message}",
            }
        }
    )
    found = _failed_node(
        subprocess.CompletedProcess(["dbt"], 1, stdout=header, stderr="")
    )
    assert found is not None
    assert "zq_sentinel_7" not in found[1]


def _write_elementary_artifacts(project: Path) -> None:
    """A pricing compile's artifacts for a project with Elementary enabled: its
    hooks declared, an anomaly test and dbt's own test selected (#1309). The
    package is installed at a release the fixture runs, so the release decides
    nothing here (#1445)."""

    from .elementary_fixture import CURRENT_VERSION
    from .test_elementary import _built

    installed = project / "dbt_packages" / "elementary" / "dbt_project.yml"
    installed.parent.mkdir(parents=True, exist_ok=True)
    installed.write_text(
        f'name: elementary\nversion: "{CURRENT_VERSION}"\n', encoding="utf-8"
    )
    built = _built()
    built["nodes"]["model.shop.fct"].update(
        compiled_code="select 1", config={"materialized": "table"}
    )
    dex_target(project).mkdir(parents=True, exist_ok=True)
    (dex_target(project) / "manifest.json").write_text(
        json.dumps(built), encoding="utf-8"
    )
    (dex_target(project) / "run_results.json").write_text(
        json.dumps({"results": [{"unique_id": uid} for uid in built["nodes"]]}),
        encoding="utf-8",
    )


@pytest.mark.parametrize("confirmed", [False, True])
def test_a_billed_build_names_the_elementary_work_it_does_not_price(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch, confirmed
):
    """The ask, and a refusal over the ceiling, both say the estimate is a floor:
    in ``cost.unpriced`` by code, and in a warning per kind of work. The
    project's own flag is unset, so dbt keeps its own test materialization and
    no per-test extras are owed."""

    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=7_000_000_000.0,
        per_node={"fct": 7_000_000_000.0},
        confirmed=confirmed,
        ceiling=10_000_000_000 if not confirmed else 5_000_000_000,
    )
    _write_elementary_artifacts(bigquery_project_dir)
    budget = "10000000000" if not confirmed else "5000000000"
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            *(["--confirm"] if confirmed else []),
            "--budget",
            budget,
        ],
        capsys,
    )
    codes = ["elementary_hooks", "elementary_monitoring_tests"]
    assert envelope["cost"]["unpriced"] == codes
    if confirmed:
        assert envelope["status"] == "error"
        message = " ".join(str(e) for e in envelope["errors"])
        assert "the estimate is a floor" in message
        assert "elementary_hooks" in message
        return
    assert envelope["status"] == "needs_confirmation"
    assert envelope["data"]["unpriced"]["work"] == codes
    assert envelope["data"]["unpriced"]["monitoring_tests"][1] == {
        "name": "volume",
        "days_back": 14,
        "days_back_source": "default",
    }
    notes = " ".join(envelope["data"]["notes"])
    assert "on-run-start and on-run-end hooks run" in notes
    assert "volume over 14 days" in notes
    assert "test materialization" not in notes


def test_a_billed_build_without_elementary_claims_nothing_unpriced(
    bigquery_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    from exmergo_dex_core.envelope import Paradigm

    _install_fake_pricing(
        monkeypatch,
        connector="bigquery",
        paradigm=Paradigm.BYTES_SCANNED,
        estimate=7_000_000_000.0,
        per_node={"stg_events": 6_000_000_000.0, "dim_customers": 1_000_000_000.0},
        confirmed=False,
        ceiling=10_000_000_000,
    )
    _write_incremental_artifacts(bigquery_project_dir)
    _rc, envelope = _run(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "transform",
            "build",
            "--target",
            "dev",
            "--budget",
            "10000000000",
        ],
        capsys,
    )
    assert envelope["status"] == "needs_confirmation"
    assert envelope["cost"]["unpriced"] is None
    assert "unpriced" not in envelope["data"]


def test_a_build_records_each_node_it_attempted(
    dbt_project_dir: Path, tmp_path: Path, capsys, monkeypatch
):
    """#1524: the next build replaces run_results.json, so each build folds its
    statuses into Dex's node record first, for `maintain verify` to read a node
    an earlier build attempted and a later one did not."""

    from exmergo_dex_core.transform.node_record import RECORD

    invocation = "55555555-5555-5555-5555-555555555555"
    results = {
        "metadata": {
            "invocation_id": invocation,
            "generated_at": "2026-11-20T10:00:00.000000Z",
        },
        "args": {"which": "build"},
        "results": [
            {
                "unique_id": "unit_test.p.orders.week_on_week",
                "status": "pass",
                "message": "warehouse text that must not be kept",
            }
        ],
    }
    _fake_runner_factory(
        monkeypatch,
        run_results_json=(
            dex_target(dbt_project_dir) / "run_results.json",
            json.dumps(results),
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

    record = json.loads(
        (dex_target(dbt_project_dir) / RECORD).read_text(encoding="utf-8")
    )
    assert record["nodes"] == {
        "unit_test.p.orders.week_on_week": {
            "status": "pass",
            "invocation_id": invocation,
            "generated_at": "2026-11-20T10:00:00.000000Z",
            "command": "build",
        }
    }


def test_document_binding_fences_the_build(dbt_project_dir):
    import subprocess

    from exmergo_dex_core.transform.build import build

    events = []

    def observe():
        events.append("check")
        return "digest" if len(events) == 1 else None

    def run(argv):
        events.append("run")
        return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")

    summary, _ = build(
        dbt_project_dir,
        target="dev",
        confirmed=True,
        runner=run,
        document_binding=observe,
    )
    assert events == ["check", "run", "check"]
    assert summary["success"]
    assert "bound_document_digest" not in summary
    assert any("build_not_bound" in note for note in summary["notes"])
