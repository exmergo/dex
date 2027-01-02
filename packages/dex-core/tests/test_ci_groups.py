"""The CI test groups cover the suite, and the check that says so works.

CI runs the suite as several parallel jobs (tests/ci_groups.py), which is the
one way a test could stop running without anything failing. Two things guard
against it, and both are held here:

- The split itself: every group's prefixes name real test files, no prefix
  sits in two groups, the longest matching prefix decides, and the catch-all
  takes whatever no prefix names, so a new file always lands somewhere.
- The wiring and the after-the-fact proof: ci.yml builds its matrix from
  ci_groups.py, groups and Pythons both (the Pythons for the event that
  started the run), runs each group with a report, and gates on
  scripts/check_test_groups.py, whose verdicts on an overlap, an orphan, a
  missing group, a test selected but not run, and a Python the event expects
  that sent no reports are checked against hand-built reports.

A third thing is held here since CI holds it: the time a group takes. Every
group's report says how long its run took, and a step of its job has the same
script warn past five minutes. The gate reads every report, so it is what fails a
group past ten minutes on two or more Pythons; on one Python that is a warning.
"""

from __future__ import annotations

import json
import runpy
import subprocess
import sys
from pathlib import Path

import ci_groups
import pytest
import yaml

PACKAGE = Path(__file__).resolve().parents[1]
ROOT = PACKAGE.parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
CHECKER = ROOT / "scripts" / "check_test_groups.py"


def _test_files() -> list[str]:
    return sorted(
        path.relative_to(PACKAGE).as_posix()
        for path in (PACKAGE / "tests").rglob("test_*.py")
    )


# --- the split -----------------------------------------------------------------


def test_the_catch_all_exists_and_names_no_prefix():
    assert ci_groups.GROUPS[ci_groups.CATCH_ALL] == ()


def _names_a_test(prefix: str, files: list[str]) -> bool:
    file, sep, name = prefix.partition("::")
    if not sep:
        return any(path.startswith(prefix) for path in files)
    # A test prefix names a test function its file defines, so a renamed test
    # cannot leave a group cut around nothing (and its tests in the catch-all).
    source = (PACKAGE / file).read_text(encoding="utf-8") if file in files else ""
    return f"def {name}(" in source


def test_every_prefix_names_a_test_file_and_no_two_groups_share_one():
    files = _test_files()
    owner: dict[str, str] = {}
    for group, prefixes in ci_groups.GROUPS.items():
        for prefix in prefixes:
            assert _names_a_test(prefix, files), (
                f"{group!r} prefix {prefix!r} names no test file or test"
            )
            assert prefix not in owner, (
                f"{prefix!r} is in both {owner[prefix]!r} and {group!r}"
            )
            owner[prefix] = group


def test_the_longest_prefix_decides():
    assert ci_groups.group_of("tests/transform/test_mutation_command.py") == "transform"
    assert ci_groups.group_of("tests/transform/test_build.py") == "transform-build"
    assert ci_groups.group_of("tests/transform/test_brand_new.py") == "transform"
    assert ci_groups.group_of("tests/transform/test_retirement_build.py") == (
        "transform-retirement"
    )
    assert ci_groups.group_of("tests/transform/test_retirement_plan.py") == (
        "transform-retirement-plan"
    )
    assert ci_groups.group_of("tests/transform/test_retirement_scoped.py") == (
        "transform-retirement-scoped"
    )
    assert ci_groups.group_of("tests/transform/test_retirement_scope.py") == (
        "transform-retirement"
    )
    assert ci_groups.group_of("tests/transform/test_toggle_build.py") == (
        "transform-toggle"
    )
    assert ci_groups.group_of("tests/transform/test_toggle.py") == "transform"
    # A file named whole takes no other file its name begins.
    assert ci_groups.group_of("tests/transform/test_plan.py") == "transform-plan"
    assert ci_groups.group_of("tests/transform/test_plan_id_resolution.py") == (
        "transform"
    )
    assert ci_groups.group_of("tests/maintain/test_reconcile_rename.py") == (
        "maintain-reconcile"
    )
    assert ci_groups.group_of("tests/maintain/test_snapshot_partial.py") == (
        "maintain-drift"
    )
    assert ci_groups.group_of("tests/maintain/test_brand_new.py") == "maintain"
    assert ci_groups.group_of("tests/demo/test_orchestration.py") == "demo"
    assert ci_groups.group_of("tests/guards/test_brand_new.py") == "guards"


@pytest.mark.parametrize("area", ["coverage", "equivalence", "downstream"])
def test_real_mutation_cases_run_in_separate_groups(area):
    assert ci_groups.group_of(f"tests/transform/test_mutation_{area}.py") == (
        f"mutation-{area}"
    )


def test_every_group_has_test_files():
    # A group cut test by test owns no whole file, so its test prefixes count.
    owners = {ci_groups.group_of(path) for path in _test_files()} | {
        ci_groups.group_of(prefix)
        for prefixes in ci_groups.GROUPS.values()
        for prefix in prefixes
        if "::" in prefix
    }
    assert owners == set(ci_groups.GROUPS)


def test_a_test_prefix_carves_one_test_out_of_its_file():
    toggle = "tests/transform/test_toggle_build.py"
    carved = f"{toggle}::test_compare_refuses_a_parent_that_moves_with_the_flag"
    assert ci_groups.group_of(carved) == "transform-toggle-compare"
    assert ci_groups.group_of(f"{carved}[param]") == "transform-toggle-compare"
    # Not a longer name that happens to begin with it, nor another test.
    assert ci_groups.group_of(f"{carved}_too") == "transform-toggle"
    assert ci_groups.group_of(f"{toggle}::test_refusals") == "transform-toggle"
    assert ci_groups.group_of(toggle) == "transform-toggle"


def test_a_file_no_prefix_names_lands_in_the_catch_all():
    assert ci_groups.group_of("tests/brand_new_area/test_x.py") == ci_groups.CATCH_ALL


# --- the wiring ------------------------------------------------------------------


@pytest.fixture(scope="module")
def jobs() -> dict:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]


def _needs(job: dict) -> list[str]:
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else needs


def _grouped_jobs(jobs: dict) -> list[tuple[str, dict]]:
    grouped = [
        (name, job)
        for name, job in jobs.items()
        if "--ci-group " in json.dumps(job.get("steps", []))
    ]
    assert grouped, "a ci.yml job runs the suite by group"
    return grouped


def test_the_matrix_comes_from_ci_groups_rather_than_a_list_of_its_own(jobs):
    parts = []
    for _, job in _grouped_jobs(jobs):
        groups = job["strategy"]["matrix"]["group"]
        assert isinstance(groups, str) and "fromJSON(needs." in groups
        producer, output = groups.split("needs.", 1)[1].split(".outputs.", 1)
        output = output.split(")", 1)[0].strip()
        assert producer in _needs(job)
        steps = json.dumps(jobs[producer]["steps"])
        assert "check_test_groups.py matrix --part" in steps
        parts.append(output)
    # One job per part, every part run.
    assert len(parts) == len(set(parts)) == len(ci_groups.PARTS)


def test_every_test_job_has_a_time_limit_a_slow_runner_finishes_under(jobs):
    # The limit is for a run that hangs: far under GitHub's 360-minute default,
    # so it fails in minutes. A slow runner has to finish under it, or the job
    # is cancelled before the gate can judge its time: the slow runs in #2247
    # took about five times as long as usual, so a group that takes four minutes
    # needs about twenty, and three more for a checkout and a cold-cache sync.
    for name, job in _grouped_jobs(jobs):
        assert 4 * 5 + 3 <= job.get("timeout-minutes", 360) <= 30, name


def test_every_group_is_timed_after_its_tests_whatever_their_result(jobs):
    for name, job in _grouped_jobs(jobs):
        steps = job["steps"]
        (tests,) = [i for i, s in enumerate(steps) if "--ci-group " in s.get("run", "")]
        timed = steps[tests + 1]
        assert "check_test_groups.py time " in timed.get("run", ""), name
        # A group whose tests failed is timed too, and a failure here fails
        # the job: the report uploads below run either way.
        assert timed["if"] == "always()"
        assert "continue-on-error" not in timed
        # The report read is the one this group's run wrote.
        written = steps[tests]["run"].split("--ci-group-report ", 1)[1].split()[0]
        read = timed["run"].split("check_test_groups.py time ", 1)[1].split()[0]
        assert read == written, name
        # Held as an engine group, which the gate judges: a slow one passes here.
        assert "--suite" not in timed["run"], name


def test_each_part_fits_one_matrix_and_together_they_hold_every_group():
    # Counted against every supported Python, the most any event runs.
    pythons = len(ci_groups.PYTHONS)
    by_part: dict[str, list[str]] = {}
    for group in ci_groups.GROUPS:
        by_part.setdefault(ci_groups.part_of(group), []).append(group)
    assert set(by_part) == set(ci_groups.PARTS)
    for part, groups in by_part.items():
        assert len(groups) * pythons <= ci_groups.MATRIX_LIMIT, part
    # The break case: the whole suite in one matrix, as it stood when the
    # orchestration fixture's groups joined it, is past the limit.
    assert len(ci_groups.GROUPS) * pythons > ci_groups.MATRIX_LIMIT


@pytest.mark.parametrize(
    ("event", "expected"),
    [
        ("pull_request", ci_groups.PER_PUSH),
        ("merge_group", ci_groups.PYTHONS),
        # An event the matrix does not know (a typo, a new trigger) runs every
        # Python rather than fewer, and so does a run that names none.
        ("merge-group", ci_groups.PYTHONS),
        ("push", ci_groups.PYTHONS),
        ("", ci_groups.PYTHONS),
    ],
)
def test_the_event_decides_the_pythons(capsys, event, expected):
    main = runpy.run_path(str(CHECKER))["main"]
    assert main(["matrix", "--pythons", "--event", event]) == 0
    assert json.loads(capsys.readouterr().out) == list(expected)


def test_a_push_runs_the_oldest_and_the_newest_of_every_python():
    assert (ci_groups.PYTHONS[0], ci_groups.PYTHONS[-1]) == ci_groups.PER_PUSH
    assert list(ci_groups.PYTHONS) == sorted(
        ci_groups.PYTHONS, key=lambda v: tuple(map(int, v.split(".")))
    )
    # No event runs more than every supported Python, which the limit counts.
    for event in ("pull_request", "merge_group", None):
        assert set(ci_groups.pythons_for(event)) <= set(ci_groups.PYTHONS)


def test_the_matrix_takes_its_pythons_from_the_event(jobs):
    for _, job in _grouped_jobs(jobs):
        pythons = job["strategy"]["matrix"]["python-version"]
        assert isinstance(pythons, str) and "fromJSON(needs." in pythons
        producer, output = pythons.split("needs.", 1)[1].split(".outputs.", 1)
        output = output.split(")", 1)[0].strip()
        assert producer in _needs(job)
        step = next(
            s
            for s in jobs[producer]["steps"]
            if "check_test_groups.py matrix --pythons" in s.get("run", "")
        )
        assert '--event "$EVENT"' in step["run"]
        assert step["env"]["EVENT"] == "${{ github.event_name }}"
        # And the printed list is the output the matrix reads.
        assert jobs[producer]["outputs"][output] == (
            f"${{{{ steps.{step['id']}.outputs.{output} }}}}"
        )
        assert f'echo "{output}=$' in step["run"]


def test_every_group_writes_a_report_and_a_gate_verifies_them(jobs):
    names = []
    for name, job in _grouped_jobs(jobs):
        steps = json.dumps(job["steps"])
        assert "--ci-group-report" in steps
        assert "--junitxml" in steps
        assert "upload-artifact" in steps
        names.append(name)
    gates = [
        gate
        for gate in jobs.values()
        if set(names) <= set(_needs(gate))
        and "check_test_groups.py verify" in json.dumps(gate.get("steps", []))
    ]
    assert gates, "a job that needs every grouped job runs check_test_groups.py verify"
    assert all(gate.get("if") == "${{ !cancelled() }}" for gate in gates)
    for gate in gates:
        failed = json.dumps([s.get("if", "") for s in gate["steps"]])
        assert all(f"needs.{name}.result" in failed for name in names)
        # The gate names the event, so it expects the Pythons the matrix ran.
        step = next(
            s
            for s in gate["steps"]
            if "check_test_groups.py verify" in s.get("run", "")
        )
        assert '--event "$EVENT"' in step["run"]
        assert step["env"]["EVENT"] == "${{ github.event_name }}"
        # A failed group is still named after this step fails: GitHub skips a
        # later step then, unless its condition says otherwise.
        passed = gate["steps"][gate["steps"].index(step) + 1]
        failed = " || ".join(f"needs.{name}.result != 'success'" for name in names)
        assert passed["if"] == f"${{{{ !cancelled() && ({failed}) }}}}"
        assert not any("continue-on-error" in s for s in gate["steps"])


def test_a_failed_report_upload_is_tried_once_more(jobs):
    for _, job in _grouped_jobs(jobs):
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


# --- the proof -------------------------------------------------------------------


SUITE = ["tests/a.py::t1", "tests/a.py::t2", "tests/b.py::t1", "tests/c.py::t1"]


@pytest.fixture
def checked(monkeypatch):
    """The checker's ``verify`` over two groups, expecting the event's Pythons."""

    module = runpy.run_path(str(CHECKER))
    monkeypatch.setitem(
        module["verify"].__globals__, "_groups", lambda suite="engine": ["one", "two"]
    )
    return module["verify"]


@pytest.fixture
def verify(checked, monkeypatch):
    """The same, expecting the one Python the hand-built reports below name."""

    monkeypatch.setitem(checked.__globals__, "_pythons", lambda event: ["3.13"])
    return checked


def _report(tmp_path: Path, group: str, selected: list[str], **overrides) -> None:
    report = {
        "group": group,
        "python": "3.13",
        "collected": SUITE,
        "selected": selected,
        "ran": selected,
        "seconds": 60.0,
        **overrides,
    }
    (tmp_path / f"{group}-{len(list(tmp_path.iterdir()))}.json").write_text(
        json.dumps(report), encoding="utf-8"
    )


def test_a_clean_split_verifies(tmp_path, verify):
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", SUITE[2:])
    assert verify(tmp_path) == []


def test_a_test_in_no_group_fails(tmp_path, verify):
    _report(tmp_path, "one", SUITE[:2])
    _report(tmp_path, "two", SUITE[2:3])
    assert any("in no group" in problem for problem in verify(tmp_path))


def test_a_test_in_two_groups_fails(tmp_path, verify):
    _report(tmp_path, "one", SUITE[:3])
    _report(tmp_path, "two", SUITE[2:])
    assert any("in both" in problem for problem in verify(tmp_path))


def test_a_group_that_never_reported_fails(tmp_path, verify):
    _report(tmp_path, "one", SUITE)
    assert any("'two' reported 0 times" in problem for problem in verify(tmp_path))


def test_a_test_selected_but_not_run_fails(tmp_path, verify):
    _report(tmp_path, "one", SUITE[:2], ran=SUITE[:1])
    _report(tmp_path, "two", SUITE[2:])
    assert any("did not run" in problem for problem in verify(tmp_path))


def test_groups_cut_from_different_suites_fail(tmp_path, verify):
    _report(tmp_path, "one", SUITE[:2], collected=SUITE[:3])
    _report(tmp_path, "two", SUITE[2:])
    assert any("different suite" in problem for problem in verify(tmp_path))


def test_no_reports_at_all_fails(tmp_path, verify):
    assert verify(tmp_path) != []


# --- the Pythons the event expects -------------------------------------------------


def _every_group_on(tmp_path: Path, *pythons: str) -> None:
    for python in pythons:
        _report(tmp_path, "one", SUITE[:2], python=python)
        _report(tmp_path, "two", SUITE[2:], python=python)


def _missing(problems: list[str]) -> list[str]:
    return sorted(p.split(":", 1)[0] for p in problems if "no group reported" in p)


@pytest.mark.parametrize(
    ("event", "reported", "missing"),
    [
        # A push that lost its newest Python.
        ("pull_request", ["3.11"], ["Python 3.14"]),
        # A queue run whose matrix dropped one.
        ("merge_group", ["3.11", "3.13", "3.14"], ["Python 3.12"]),
        # An event the matrix does not know expects every Python.
        ("merge-group", ["3.11", "3.14"], ["Python 3.12", "Python 3.13"]),
        ("", ["3.11", "3.14"], ["Python 3.12", "Python 3.13"]),
    ],
)
def test_an_expected_python_that_sent_no_reports_fails(
    tmp_path, checked, event, reported, missing
):
    _every_group_on(tmp_path, *reported)
    assert _missing(checked(tmp_path, event=event)) == missing


@pytest.mark.parametrize(
    ("event", "reported"),
    [
        ("pull_request", ["3.11", "3.14"]),
        ("merge_group", ["3.11", "3.12", "3.13", "3.14"]),
        # More than a push expects is checked like the rest, not refused.
        ("pull_request", ["3.11", "3.12", "3.13", "3.14"]),
        # A caller that names no event states no Pythons: os-canaries.yml
        # runs the groups on 3.14 alone and checks what reported.
        (None, ["3.14"]),
    ],
)
def test_every_expected_python_reporting_verifies(tmp_path, checked, event, reported):
    _every_group_on(tmp_path, *reported)
    assert checked(tmp_path, event=event) == []


def test_an_extra_python_is_still_held_to_the_checks(tmp_path, checked):
    _every_group_on(tmp_path, "3.11", "3.14")
    _report(tmp_path, "one", SUITE[:2], python="3.12")
    problems = checked(tmp_path, event="pull_request")
    assert any("Python 3.12: group 'two' reported 0 times" in p for p in problems)


def test_the_evals_expect_no_python(tmp_path, checked):
    # The eval groups run on one pinned Python and name no event.
    _every_group_on(tmp_path, "3.13")
    assert _missing(checked(tmp_path, "evals")) == []


# --- the time a group takes ----------------------------------------------------------


@pytest.fixture(scope="module")
def checker() -> dict:
    return runpy.run_path(str(CHECKER))


@pytest.fixture
def timed(tmp_path, checker):
    """The checker's verdict on a group whose report states ``seconds``: the
    exit code and the line it prints."""

    def _timed(seconds: float | None, suite: str = "engine") -> tuple[int, str]:
        report = {"group": "one", "python": "3.13"}
        if seconds is not None:
            report["seconds"] = seconds
        path = tmp_path / "ci-group-3.13-one.json"
        path.write_text(json.dumps(report), encoding="utf-8")
        return checker["group_time"](path, suite)

    return _timed


def test_the_limits_are_five_and_ten_minutes(checker):
    assert (checker["WARN_AFTER"], checker["FAIL_AFTER"]) == (300, 600)


def test_a_group_under_five_minutes_passes_with_no_annotation(timed, checker):
    for seconds in (180.0, checker["WARN_AFTER"]):
        code, line = timed(seconds)
        assert code == 0
        assert not line.startswith("::")
    assert "one ran for 3m00s on Python 3.13" in timed(180.0)[1]


def test_a_group_past_five_minutes_is_warned_and_still_passes(timed, checker):
    for seconds in (checker["WARN_AFTER"] + 0.1, 480.0, checker["FAIL_AFTER"]):
        code, line = timed(seconds)
        assert code == 0
        assert line.startswith("::warning title=Slow test group::one ran for ")
    # The warning names what to edit.
    assert "packages/dex-core/tests/ci_groups.py" in timed(480.0)[1]
    assert "evals/tests/eval_groups.py" in timed(480.0, "evals")[1]


def test_each_suites_line_says_what_a_slow_group_fails(timed):
    for seconds in (180.0, 480.0):
        assert "past 10m00s on two or more Pythons" in timed(seconds)[1]
        assert "two or more Pythons" not in timed(seconds, "evals")[1]
    assert "past 10m00s its job fails" in timed(480.0, "evals")[1]


def test_an_engine_group_past_ten_minutes_is_warned_and_its_job_passes(timed, checker):
    code, line = timed(checker["FAIL_AFTER"] + 0.1)
    assert code == 0
    assert line.startswith(
        "::warning title=Test group over its time limit::one ran for 10m00s on"
    )
    # One slow runner is no reason to cut the group, so the line names no file.
    assert "ci_groups.py" not in line


def test_an_eval_group_past_ten_minutes_fails_its_job(timed, checker):
    code, line = timed(checker["FAIL_AFTER"] + 0.1, "evals")
    assert code == 1
    assert line.startswith("::error title=Test group over its time limit::one ran for ")
    assert "Cut it in evals/tests/eval_groups.py" in line


def test_a_run_that_left_no_time_fails_its_job(timed, tmp_path, checker):
    # A report with no time, and no report at all: nothing says the group was
    # under the limit, so neither passes.
    for suite in ("engine", "evals"):
        code, line = timed(None, suite)
        assert code == 1 and line.startswith("::error ")
    code, line = checker["group_time"](tmp_path / "never-written.json")
    assert code == 1 and line.startswith("::error ")


def test_the_command_prints_the_verdict_and_exits_with_it(
    timed, tmp_path, checker, capsys
):
    timed(checker["FAIL_AFTER"] + 60.0)
    report = str(tmp_path / "ci-group-3.13-one.json")
    assert checker["main"](["time", report]) == 0
    assert capsys.readouterr().out.startswith("::warning ")
    assert checker["main"](["time", report, "--suite", "evals"]) == 1
    assert capsys.readouterr().out.startswith("::error ")
    timed(60.0)
    assert checker["main"](["time", report, "--suite", "evals"]) == 0
    assert "one ran for 1m00s" in capsys.readouterr().out


@pytest.fixture
def gate(tmp_path, checked, capsys):
    """The gate's own command, over both groups on every Python of ``event``:
    its exit code, its warnings and its errors. ``slow`` gives the seconds of a
    ``(group, python)``, and ``lost`` names those that sent no report."""

    def _gate(slow: dict, *, event: str = "merge_group", lost=()):
        for python in ci_groups.pythons_for(event):
            for group, selected in (("one", SUITE[:2]), ("two", SUITE[2:])):
                if (group, python) not in lost:
                    seconds = slow.get((group, python), 60.0)
                    _report(tmp_path, group, selected, python=python, seconds=seconds)
        code = checked.__globals__["main"](["verify", str(tmp_path), "--event", event])
        out, err = capsys.readouterr()
        return code, [x for x in out.splitlines() if x.startswith("::")], err

    return _gate


@pytest.mark.parametrize("event", ["pull_request", "merge_group"])
def test_a_group_slow_on_one_python_passes_the_gate_with_a_warning(gate, event):
    code, warnings, errors = gate({("one", "3.11"): 706.0}, event=event)
    assert (code, errors) == (0, "")
    (warning,) = warnings
    assert warning.startswith(
        "::warning title=Test group slow on one Python::one ran for 11m46s on"
        " Python 3.11,"
    )
    assert "ci_groups.py" not in warning


@pytest.mark.parametrize("event", ["pull_request", "merge_group"])
def test_a_group_slow_on_two_pythons_fails_the_gate(gate, event):
    slow = {("one", "3.11"): 706.0, ("one", "3.14"): 600.1}
    code, warnings, errors = gate(slow, event=event)
    assert (code, warnings) == (1, [])
    assert "group 'one' ran past the 10m00s a group may take on 2 Pythons" in errors
    assert "(11m46s on 3.11, 10m00s on 3.14)" in errors
    assert "Cut it in packages/dex-core/tests/ci_groups.py" in errors
    assert "re-run all jobs, or queue the pull request again" in errors


def test_exactly_ten_minutes_is_not_past_the_limit(gate):
    everywhere = {("one", python): 600.0 for python in ci_groups.PYTHONS}
    assert gate(everywhere) == (0, [], "")


def test_two_groups_slow_on_one_python_each_are_two_warnings(gate):
    code, warnings, errors = gate({("one", "3.11"): 700.0, ("two", "3.14"): 700.0})
    assert (code, errors) == (0, "")
    assert len(warnings) == 2


def test_two_reports_from_one_python_are_one_python(tmp_path, gate):
    # A group that reported twice fails for that, and is not slow on two Pythons.
    _report(tmp_path, "one", SUITE[:2], python="3.11", seconds=700.0)
    code, warnings, errors = gate({("one", "3.11"): 700.0})
    assert code == 1 and len(warnings) == 1
    assert "reported 2 times" in errors and "Pythons" not in errors


def test_a_slow_group_and_a_missing_one_are_both_named(gate):
    slow = {("one", "3.11"): 700.0, ("one", "3.12"): 700.0}
    code, _, errors = gate(slow, lost=[("two", "3.13")])
    assert code == 1
    assert "Python 3.13: group 'two' reported 0 times" in errors
    assert "group 'one' ran past the 10m00s" in errors


def test_a_report_with_no_time_is_not_counted_as_quick(gate):
    code, warnings, errors = gate({("one", "3.11"): None, ("one", "3.12"): 700.0})
    assert code == 1 and len(warnings) == 1
    assert "Python 3.11: group 'one' reported no time" in errors


@pytest.mark.parametrize(
    ("suite", "event"), [("engine", None), ("evals", None), ("evals", "merge_group")]
)
def test_only_the_engines_gate_judges_time(tmp_path, checked, capsys, suite, event):
    # os-canaries.yml runs on machines of their own speed, and an eval group's
    # own job has judged it.
    for python in ("3.13", "3.14"):
        _report(tmp_path, "one", SUITE[:2], python=python, seconds=700.0)
        _report(tmp_path, "two", SUITE[2:], python=python, seconds=None)
    problems = checked(tmp_path, suite, event)
    assert [p for p in problems if "names no collected test" not in p] == []
    assert "::warning" not in capsys.readouterr().out


def test_a_groups_report_says_how_long_its_run_took(tmp_path, checker):
    # The real conftest, in a run of its own that only collects one small file.
    report = tmp_path / "report.json"
    subprocess.run(  # noqa: S603
        [
            sys.executable,
            *("-m", "pytest", "-q", "--collect-only", "-p", "no:cacheprovider"),
            "tests/test_ci_time_limits.py",
            *("--ci-group", ci_groups.CATCH_ALL, "--ci-group-report", str(report)),
        ],
        cwd=PACKAGE,
        check=True,
        capture_output=True,
    )
    written = json.loads(report.read_text(encoding="utf-8"))
    assert written["group"] == ci_groups.CATCH_ALL
    assert isinstance(written["seconds"], float)
    assert 0 <= written["seconds"] < checker["WARN_AFTER"]
    # And it is the report the check reads.
    assert checker["group_time"](report)[0] == 0
