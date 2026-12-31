"""The CI eval groups cover every eval, and the check that says so works.

CI runs the eval tests as several parallel jobs (eval_groups.py), which is the
one way an eval could stop running without anything failing. Held here, as
packages/dex-core/tests/test_ci_groups.py holds the engine's split:

- The split: every prefix names a real test file and test function, no prefix
  sits in two groups, a prefix stops at a whole test name, the longest prefix
  decides, and the catch-all takes whatever no prefix names.
- The wiring: ci.yml builds its eval matrix from eval_groups.py, runs each
  group with a report, and gates on ``check_test_groups.py verify --suite
  evals``.
- The proof: that check fails a skipped eval, a module skipped at import and a
  prefix naming no collected test, besides everything the engine's check fails.
- The time: every group's report says how long its run took, and a step of its
  job has the same script warn past five minutes and fail the job past ten.

Stdlib only except the workflow read, which needs PyYAML and so runs in the
grouped CI run, where nothing may skip.
"""

from __future__ import annotations

import ast
import json
import runpy
import subprocess
import sys
from pathlib import Path

import eval_groups
import pytest

ROOT = Path(__file__).resolve().parents[2]
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
CHECKER = ROOT / "scripts" / "check_test_groups.py"


def _prefixes() -> list[tuple[str, str]]:
    return [
        (group, prefix)
        for group, prefixes in eval_groups.GROUPS.items()
        for prefix in prefixes
    ]


# --- the split -----------------------------------------------------------------


def test_the_catch_all_exists_and_names_no_prefix():
    assert eval_groups.GROUPS[eval_groups.CATCH_ALL] == ()


def test_every_prefix_names_a_test_file_and_function():
    for group, prefix in _prefixes():
        path, _, name = prefix.partition("::")
        file = ROOT / path
        assert file.is_file() and file.name.startswith("test_"), (
            f"{group!r} prefix {prefix!r} names no test file"
        )
        name = name.split("[", 1)[0]
        if not name:
            continue
        tests = {
            node.name
            for node in ast.walk(ast.parse(file.read_text(encoding="utf-8")))
            if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef)
            and node.name.startswith("test_")
        }
        assert any(
            eval_groups.matches(f"{path}::{test}", f"{path}::{name}") for test in tests
        ), f"{group!r} prefix {prefix!r} names no test function in {path}"


def test_no_two_groups_share_a_prefix():
    owner: dict[str, str] = {}
    for group, prefix in _prefixes():
        assert prefix not in owner, (
            f"{prefix!r} is in both {owner[prefix]!r} and {group!r}"
        )
        owner[prefix] = group


def test_a_prefix_stops_at_a_whole_test_name():
    prefix = "evals/tests/test_x.py::test_a"
    assert eval_groups.matches("evals/tests/test_x.py::test_a", prefix)
    assert eval_groups.matches("evals/tests/test_x.py::test_a[p]", prefix)
    assert not eval_groups.matches("evals/tests/test_x.py::test_a_longer", prefix)
    assert eval_groups.matches("evals/tests/test_x.py::test_a", "evals/tests/test_x.py")
    assert eval_groups.matches("evals/tests/test_x.py::test_a_b", prefix + "_")


def test_the_longest_prefix_decides():
    reference = (
        "evals/tests/test_metadata.py::test_every_reference_answer_scores_perfect"
    )
    assert eval_groups.group_of(f"{reference}[share/build_product_share]") == (
        "references-a"
    )
    assert eval_groups.group_of(f"{reference}[composite_grain/build_x]") == (
        "references-b"
    )
    assert eval_groups.group_of(f"{reference}[a_fixture_added_later/task]") == (
        "references-a"
    )


def test_a_test_no_prefix_names_lands_in_the_catch_all():
    assert eval_groups.group_of("evals/tests/test_brand_new.py::test_x") == (
        eval_groups.CATCH_ALL
    )
    assert eval_groups.group_of("evals/tests/test_metadata.py::test_brand_new") == (
        eval_groups.CATCH_ALL
    )


# --- the wiring ------------------------------------------------------------------


@pytest.fixture(scope="module")
def jobs() -> dict:
    yaml = pytest.importorskip("yaml")
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def _needs(job: dict) -> list[str]:
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else needs


def _grouped_job(jobs: dict) -> tuple[str, dict]:
    grouped = [
        (name, job)
        for name, job in jobs.items()
        if "--eval-group " in json.dumps(job.get("steps", []))
    ]
    assert len(grouped) == 1, "exactly one ci.yml job runs the evals by group"
    return grouped[0]


def test_the_matrix_comes_from_eval_groups_rather_than_a_list_of_its_own(jobs):
    _, job = _grouped_job(jobs)
    groups = job["strategy"]["matrix"]["group"]
    assert isinstance(groups, str) and "fromJSON(needs." in groups
    producer = groups.split("needs.", 1)[1].split(".", 1)[0]
    assert producer in _needs(job)
    assert "check_test_groups.py matrix --suite evals" in json.dumps(
        jobs[producer]["steps"]
    )


def test_every_group_runs_every_eval_file_and_a_gate_verifies_them(jobs):
    name, job = _grouped_job(jobs)
    steps = json.dumps(job["steps"])
    # The whole eval tree, so a test file outside test_metadata.py is grouped too.
    assert "pytest evals/tests " in steps
    assert "--eval-group-report" in steps
    assert "--junitxml" in steps
    assert "upload-artifact" in steps
    gates = [
        gate
        for gate in jobs.values()
        if name in _needs(gate)
        and "check_test_groups.py verify eval-group-reports --suite evals"
        in json.dumps(gate.get("steps", []))
    ]
    assert gates, "a job that needs the eval groups runs check_test_groups.py verify"
    assert all(gate.get("if") == "${{ !cancelled() }}" for gate in gates)
    assert "evals" in jobs and jobs["evals"] in gates, (
        "the gate keeps the `evals` check name"
    )


def test_a_failed_report_upload_is_tried_once_more(jobs):
    _, job = _grouped_job(jobs)
    first, second = [
        step for step in job["steps"] if "upload-artifact" in step.get("uses", "")
    ]
    assert first["if"] == "always()"
    assert first["continue-on-error"] is True
    assert second["if"] == f"always() && steps.{first['id']}.outcome != 'success'"
    # The last try, so its failure fails the job.
    assert "continue-on-error" not in second
    assert second["uses"] == first["uses"]
    assert second["with"] == {**first["with"], "overwrite": True}


def test_the_eval_job_has_a_time_limit_over_the_one_a_group_fails_at(jobs):
    # The limit is for a run that hangs. A slow group is failed by name once
    # its tests have run past FAIL_AFTER, so the job outlasts that, with three
    # minutes for a checkout and an install on a cold cache.
    fail_after = runpy.run_path(str(CHECKER))["FAIL_AFTER"] / 60
    _, job = _grouped_job(jobs)
    assert fail_after + 3 <= job.get("timeout-minutes", 360) <= 30


def test_every_group_is_timed_after_its_tests_whatever_their_result(jobs):
    _, job = _grouped_job(jobs)
    steps = job["steps"]
    (tests,) = [i for i, s in enumerate(steps) if "--eval-group " in s.get("run", "")]
    timed = steps[tests + 1]
    assert "check_test_groups.py time " in timed.get("run", "")
    # Held to the evals' groups file, so the warning names the one to edit.
    assert timed["run"].endswith(" --suite evals")
    # A group whose tests failed is timed too, and a failure here fails the
    # job: the report uploads below run either way.
    assert timed["if"] == "always()"
    assert "continue-on-error" not in timed
    # The report read is the one this group's run wrote.
    written = steps[tests]["run"].split("--eval-group-report ", 1)[1].split()[0]
    read = timed["run"].split("check_test_groups.py time ", 1)[1].split()[0]
    assert read == written


# --- the proof -------------------------------------------------------------------


SUITE = [
    "evals/tests/test_a.py::test_one",
    "evals/tests/test_a.py::test_two",
    "evals/tests/test_b.py::test_one",
]
GROUPS = {"one": ("evals/tests/test_a.py",), "two": ()}


@pytest.fixture
def checker(monkeypatch):
    module = runpy.run_path(str(CHECKER))
    fake = {"GROUPS": GROUPS, "matches": eval_groups.matches}
    monkeypatch.setitem(module["verify"].__globals__, "_module", lambda suite: fake)
    return module


def _report(tmp_path: Path, group: str, selected: list[str], **overrides) -> None:
    report = {
        "group": group,
        "python": "3.13",
        "collected": SUITE,
        "selected": selected,
        "ran": selected,
        "skipped": [],
        **overrides,
    }
    (tmp_path / f"{group}.json").write_text(json.dumps(report), encoding="utf-8")


def test_a_clean_split_verifies(tmp_path, checker):
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", SUITE[2:])
    assert checker["verify"](tmp_path, "evals") == []


def test_a_skipped_eval_fails(tmp_path, checker):
    _report(tmp_path, "one", SUITE[:2], skipped=[SUITE[1]])
    _report(tmp_path, "two", SUITE[2:])
    problems = checker["verify"](tmp_path, "evals")
    assert any("skipped" in problem and SUITE[1] in problem for problem in problems)


def test_a_module_skipped_at_import_fails(tmp_path, checker):
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", SUITE[2:], skipped=["tests/test_metadata.py"])
    assert any("skipped" in problem for problem in checker["verify"](tmp_path, "evals"))


def test_a_prefix_naming_no_collected_test_fails(tmp_path, checker, monkeypatch):
    stale = {**GROUPS, "one": ("evals/tests/test_a.py", "evals/tests/test_gone.py")}
    fake = {"GROUPS": stale, "matches": eval_groups.matches}
    monkeypatch.setitem(checker["verify"].__globals__, "_module", lambda suite: fake)
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", SUITE[2:])
    problems = checker["verify"](tmp_path, "evals")
    assert any("test_gone.py" in problem for problem in problems)


def test_an_eval_in_no_group_fails(tmp_path, checker):
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", [])
    assert any("in no group" in p for p in checker["verify"](tmp_path, "evals"))


def test_a_group_that_never_reported_fails(tmp_path, checker):
    _report(tmp_path, "one", SUITE)
    problems = checker["verify"](tmp_path, "evals")
    assert any("'two' reported 0 times" in problem for problem in problems)


def test_the_engine_suite_still_allows_a_skip(tmp_path, checker):
    _report(tmp_path, "one", SUITE[:2], skipped=[SUITE[1]])
    _report(tmp_path, "two", SUITE[2:])
    assert checker["verify"](tmp_path, "engine") == []


def test_the_real_checker_reads_this_split():
    module = runpy.run_path(str(CHECKER))
    assert module["_groups"]("evals") == list(eval_groups.GROUPS)


# --- the time a group takes ----------------------------------------------------------


def _timed(tmp_path: Path, seconds: float) -> tuple[int, str]:
    """The real checker's verdict on an eval group that ran for ``seconds``."""

    module = runpy.run_path(str(CHECKER))
    report = {"group": "one", "python": "3.13", "seconds": seconds}
    path = tmp_path / "eval-group-one.json"
    path.write_text(json.dumps(report), encoding="utf-8")
    return module["group_time"](path, "evals")


def test_a_slow_eval_group_is_warned_and_one_past_ten_minutes_fails(tmp_path):
    code, line = _timed(tmp_path, 240.0)
    assert code == 0 and not line.startswith("::")
    code, line = _timed(tmp_path, 301.0)
    assert code == 0 and line.startswith("::warning title=Slow test group::one ran ")
    # The warning names this split's file, not the engine's.
    assert "evals/tests/eval_groups.py" in line
    code, line = _timed(tmp_path, 601.0)
    assert code == 1 and line.startswith("::error ")


def test_a_groups_report_says_how_long_its_run_took(tmp_path):
    # The real conftest, in a run of its own that only collects one small file.
    report = tmp_path / "report.json"
    subprocess.run(  # noqa: S603
        [
            sys.executable,
            *("-m", "pytest", "-q", "--collect-only", "-p", "no:cacheprovider"),
            "evals/tests/test_wrapper.py",
            *("--eval-group", eval_groups.CATCH_ALL),
            *("--eval-group-report", str(report)),
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
    )
    written = json.loads(report.read_text(encoding="utf-8"))
    assert written["group"] == eval_groups.CATCH_ALL
    assert isinstance(written["seconds"], float)
    module = runpy.run_path(str(CHECKER))
    assert 0 <= written["seconds"] < module["WARN_AFTER"]
    # And it is the report the check reads.
    assert module["group_time"](report, "evals")[0] == 0
