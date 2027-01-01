#!/usr/bin/env python3
"""The CI test groups, and the proof that together they ran the whole suite.

Usage:
    python scripts/check_test_groups.py matrix [--suite engine|evals]
    python scripts/check_test_groups.py matrix --part engine|orchestration
    python scripts/check_test_groups.py matrix --pythons [--event EVENT]
    python scripts/check_test_groups.py verify REPORT_DIR [--event EVENT]
    python scripts/check_test_groups.py verify REPORT_DIR --suite evals
    python scripts/check_test_groups.py matrix --suite integration
    python scripts/check_test_groups.py verify REPORT_DIR --suite integration
    python scripts/check_test_groups.py time REPORT [--suite evals]

Three suites are split this way. ``engine`` (the default) is the engine's unit
tests, grouped by packages/dex-core/tests/ci_groups.py; ``evals`` is the eval
harness's tests, grouped by evals/tests/eval_groups.py; ``integration`` is the
integration workflow's slow jobs, each its own suite, grouped by
packages/dex-core/tests/integration_groups.py.

``matrix`` prints the suite's group names as a JSON list, which ci.yml turns
into its matrix, so a group cannot exist in that file and be missing from CI.
``matrix --pythons`` prints, as a JSON list, the Pythons the engine's groups run
on for the GitHub event (``github.event_name``) that started the run: the
oldest and the newest supported for ``pull_request``, every supported one for
any other event or none (ci_groups.py's ``pythons_for``).

``verify`` reads every report a grouped run wrote (``pytest --ci-group NAME
--ci-group-report PATH``, or ``--eval-group``/``--eval-group-report`` for the
evals, searched for recursively under REPORT_DIR) and fails
unless, for the engine with ``--event``, every Python the event expects (the
same set ``matrix --pythons`` prints for it) sent reports, and, for every
Python version that reported:

  - every group reported exactly once, and nothing reported a group that does
    not exist;
  - every group collected the same suite, so the groups are cut from one whole;
  - the groups' selections do not overlap and add up to that whole suite;
  - every group ran every test it selected.

With ``--event`` it also holds the engine's groups to ``FAIL_AFTER``, across the
Pythons they ran on. A group past it on two or more Pythons fails. One past it on
a single Python gets a GitHub warning annotation, since a slow runner is the
likely cause. A report with no time fails, since nothing says its group was under
the limit. A caller that names no event (the OS canaries) has no times judged.

The ``evals`` suite is held to two more, because every eval runs in CI with
everything it needs installed and is cut test by test rather than file by file:

  - no test was skipped, and no test module was skipped at import, so an eval
    cannot pass by not running;
  - every prefix in eval_groups.py names at least one collected test, so a
    renamed eval cannot leave a group cut around nothing.

The ``integration`` suite is checked job by job rather than Python by Python
(every job runs one interpreter): ``matrix`` prints one ``JOB=<groups JSON>``
line per split job, for ``$GITHUB_OUTPUT``, and ``verify`` reads the reports a
job's groups wrote (``pytest --integration-group JOB/GROUP
--integration-group-report PATH``) and holds each job to the checks above. A
report taken by ``--collect-only`` (a job that mints a credential reports before
minting it) carries no ``ran``, so only the job's own result answers for that.
With the gate's ``needs`` context in ``NEEDS`` (``toJSON(needs)``), ``verify``
also fails a split job the gate does not wait for, and a job that succeeded
without reporting; a skipped job (a fork, where the live jobs do not run) owes
no report.

``time`` holds one group to its time, read from the report its run wrote
(``seconds``: the pytest run, from before collection to after the last
teardown, not the job's checkout and sync). Past ``WARN_AFTER`` it prints a
GitHub warning annotation naming the group and the file that cuts it. Past
``FAIL_AFTER`` an eval group gets an error annotation and exit code 1: the evals
run on one Python, so there is no other run to compare. An engine group gets a
warning, and ``verify`` judges it with its other Pythons. A run that left no
report or no time exits 1 in both. ci.yml runs it as a step of every engine and
eval group's job, after the tests, whatever their result.

Splitting the suite is the one way a test could silently stop running that a
single ``pytest`` invocation never had; this is the check that it has not.
Stdlib only, so the job running it installs nothing.
"""

from __future__ import annotations

import json
import os
import runpy
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
# Each suite's groups file, and whether it is held to the strict checks.
SUITES: dict[str, tuple[Path, bool]] = {
    "engine": (ROOT / "packages" / "dex-core" / "tests" / "ci_groups.py", False),
    "evals": (ROOT / "evals" / "tests" / "eval_groups.py", True),
    "integration": (
        ROOT / "packages" / "dex-core" / "tests" / "integration_groups.py",
        False,
    ),
}


#: Seconds of a group's pytest run past which its job carries a warning, and
#: past which it is over its limit: an eval group then fails its own job, and an
#: engine group fails the ``tests`` gate if it was on two or more Pythons. A
#: group is cut well under the first (ci_groups.py).
WARN_AFTER = 300
FAIL_AFTER = 600


def _module(suite: str) -> dict:
    return runpy.run_path(str(SUITES[suite][0]))


def _groups(suite: str = "engine") -> list[str]:
    return list(_module(suite)["GROUPS"])


def _pythons(event: str | None) -> list[str]:
    """The Pythons the engine's groups run on for ``event``, oldest first."""

    return list(_module("engine")["pythons_for"](event))


def _strict_problems(suite: str, where: str, runs: dict, whole: set[str]) -> list[str]:
    problems: list[str] = []
    skipped = set().union(*(set(run.get("skipped", [])) for run in runs.values()))
    if skipped:
        problems.append(
            f"{where}: {len(skipped)} tests or modules were skipped:" + _sample(skipped)
        )
    module = _module(suite)
    matches = module["matches"]
    problems.extend(
        f"{where}: group {group!r} prefix {prefix!r} names no collected test"
        for group, prefixes in module["GROUPS"].items()
        for prefix in prefixes
        if not any(matches(nodeid, prefix) for nodeid in whole)
    )
    return problems


def _sample(ids: set[str], limit: int = 10) -> str:
    shown = sorted(ids)[:limit]
    more = f"\n      ... and {len(ids) - limit} more" if len(ids) > limit else ""
    return "".join(f"\n      {nodeid}" for nodeid in shown) + more


def verify(
    report_dir: Path, suite_name: str = "engine", event: str | None = None
) -> list[str]:
    if suite_name == "integration":
        return _verify_integration(report_dir)
    groups = _groups(suite_name)
    reports = sorted(report_dir.rglob("*.json"))
    if not reports:
        return [f"no group reports under {report_dir}"]

    by_python: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    for path in reports:
        report = json.loads(path.read_text(encoding="utf-8"))
        by_python[report["python"]][report["group"]].append(report)

    problems: list[str] = []
    if suite_name == "engine" and event is not None:
        # A Python the matrix dropped sends nothing, so the checks below, which
        # hold each Python that reported, would never see it. A caller that
        # names no event (the OS canaries, which run one Python of their own)
        # states no Pythons, and only the ones that reported are checked.
        problems.extend(
            f"Python {python}: no group reported, though a {event!r} run expects"
            " every group on it"
            for python in _pythons(event)
            if python not in by_python
        )
    for python, by_group in sorted(by_python.items()):
        problems.extend(_verify_runs(f"Python {python}", groups, by_group, suite_name))
    if suite_name == "engine" and event is not None:
        problems.extend(_time_problems(by_python))
    return problems


def _time_problems(by_python: dict[str, dict[str, list[dict]]]) -> list[str]:
    """The engine groups past ``FAIL_AFTER`` on two or more Pythons, and the
    reports with no time. A group past it on one Python is printed as a warning.
    """

    problems: list[str] = []
    over: dict[str, dict[str, float]] = defaultdict(dict)
    for python, by_group in sorted(by_python.items()):
        for group, reports in by_group.items():
            for report in reports:
                seconds = _seconds(report)
                if seconds is None:
                    problems.append(
                        f"Python {python}: group {group!r} reported no time, so"
                        " nothing says it was under the limit"
                    )
                elif seconds > FAIL_AFTER:
                    over[group][python] = seconds
    groups_file = SUITES["engine"][0].relative_to(ROOT).as_posix()
    for group, times in over.items():
        if len(times) > 1:
            ran = ", ".join(f"{_clock(s)} on {python}" for python, s in times.items())
            problems.append(
                f"group {group!r} ran past the {_clock(FAIL_AFTER)} a group may"
                f" take on {len(times)} Pythons ({ran}). Cut it in {groups_file}."
                " If slow runners caused it, re-run all jobs, or queue the pull"
                " request again if this is a merge queue run: re-running only the"
                " failed jobs judges these same times again"
            )
            continue
        ((python, seconds),) = times.items()
        print(
            "::warning title=Test group slow on one Python::"
            f"{group} ran for {_clock(seconds)} on Python {python}, past the"
            f" {_clock(FAIL_AFTER)} a group may take. No other Python"
            " reported a time that long, so a slow runner is the likely cause and"
            " this does not fail"
        )
    return problems


def _verify_integration(report_dir: Path) -> list[str]:
    module = _module("integration")
    jobs: dict[str, dict] = module["JOBS"]
    by_job: dict[str, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    for path in sorted(report_dir.rglob("*.json")):
        report = json.loads(path.read_text(encoding="utf-8"))
        by_job[report.get("job", "")][report["group"]].append(report)

    problems = [
        f"a report for job {job!r}, which integration_groups.py does not split"
        for job in sorted(set(by_job) - set(jobs))
    ]
    needs = json.loads(os.environ["NEEDS"]) if os.environ.get("NEEDS") else None
    if needs is not None:
        problems.extend(
            f"the gate does not wait for the split job {job!r}"
            for job in jobs
            if job not in needs
        )
    for job in jobs:
        result = (needs or {}).get(job, {}).get("result")
        if job not in by_job:
            if needs is None or result not in ("skipped", None):
                problems.append(
                    f"job {job!r} ({result or 'no result'}) reported nothing"
                )
            continue
        problems.extend(
            _verify_runs(f"job {job}", list(jobs[job]), by_job[job], "integration")
        )
    if not by_job and needs is None:
        problems.append(f"no group reports under {report_dir}")
    return problems


def _verify_runs(
    where: str, groups: list[str], by_group: dict[str, list[dict]], suite_name: str
) -> list[str]:
    """Hold one set of runs (a Python version's, or a job's) to the checks."""

    problems: list[str] = []
    problems.extend(
        f"{where}: a report for {group!r}, which is not a group"
        for group in sorted(set(by_group) - set(groups), key=str)
    )
    for group in groups:
        count = len(by_group.get(group, []))
        if count != 1:
            problems.append(
                f"{where}: group {group!r} reported {count} times, not once"
            )
    runs = {group: by_group[group][0] for group in groups if by_group.get(group)}
    if not runs:
        return problems

    suites = {group: set(run["collected"]) for group, run in runs.items()}
    whole = set().union(*suites.values())
    for group, suite in suites.items():
        if suite != whole:
            problems.append(
                f"{where}: group {group!r} collected a different suite; missing:"
                + _sample(whole - suite)
            )

    owner: dict[str, str] = {}
    for group, run in runs.items():
        selected = run["selected"]
        if len(selected) != len(set(selected)):
            problems.append(f"{where}: group {group!r} selected a test twice")
        for nodeid in selected:
            if nodeid in owner:
                problems.append(
                    f"{where}: {nodeid} is in both {owner[nodeid]!r} and {group!r}"
                )
            owner.setdefault(nodeid, group)
        not_ran = set(selected) - set(run.get("ran", selected))
        if not_ran:
            problems.append(
                f"{where}: group {group!r} selected tests it did not run:"
                + _sample(not_ran)
            )

    orphans = whole - set(owner)
    if orphans:
        problems.append(
            f"{where}: {len(orphans)} collected tests are in no group:"
            + _sample(orphans)
        )
    strays = set(owner) - whole
    if strays:
        problems.append(
            f"{where}: tests selected that no group collected:" + _sample(strays)
        )
    if SUITES[suite_name][1]:
        problems.extend(_strict_problems(suite_name, where, runs, whole))
    if not problems:
        sizes = ", ".join(f"{g} {len(r['selected'])}" for g, r in runs.items())
        print(f"{where}: {len(whole)} tests, every one in exactly one group ({sizes})")
    return problems


def _clock(seconds: float) -> str:
    return f"{int(seconds) // 60}m{int(seconds) % 60:02d}s"


def _seconds(report: dict) -> float | None:
    """How long the run that wrote ``report`` took, or None where it says nothing."""

    try:
        return float(report["seconds"])
    except (ValueError, KeyError, TypeError):
        return None


def group_time(report: Path, suite: str = "engine") -> tuple[int, str]:
    """One group's time held to the limits: the exit code and the line to print.

    The line is a GitHub workflow command where the group is over a limit, so
    the job carries it as an annotation; under both it is plain text. Past
    ``FAIL_AFTER`` only an eval group fails here: an engine group runs on several
    Pythons, and the ``tests`` gate judges them together (``verify``).
    """

    groups_file = SUITES[suite][0].relative_to(ROOT).as_posix()
    try:
        written = json.loads(report.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        written = {}
    seconds = _seconds(written)
    if seconds is None:
        return 1, (
            "::error title=Test group left no time::"
            f"{report.name} holds no time for its group: the run ended before"
            " it could report, so nothing says how long it took"
        )
    group = written.get("group") or "the ungrouped run"
    ran = f"{group} ran for {_clock(seconds)} on Python {written.get('python')}"
    limit = _clock(FAIL_AFTER)
    gated = suite == "engine"
    if seconds > FAIL_AFTER and gated:
        return 0, (
            "::warning title=Test group over its time limit::"
            f"{ran}, past the {limit} a group may take. The tests gate fails if"
            " it ran that long on another Python too; if not, a slow runner is"
            " the likely cause"
        )
    if seconds > FAIL_AFTER:
        return 1, (
            "::error title=Test group over its time limit::"
            f"{ran}, past the {limit} a group may take. Cut it in {groups_file}"
        )
    pythons = " on two or more Pythons" if gated else ""
    if seconds > WARN_AFTER:
        return 0, (
            "::warning title=Slow test group::"
            f"{ran}, past the {_clock(WARN_AFTER)} a group is cut to stay"
            f" under. Move prefixes out of it in {groups_file}; past"
            f" {limit}{pythons} {'the tests gate' if gated else 'its job'} fails"
        )
    return (
        0,
        f"{ran} (warns past {_clock(WARN_AFTER)}, fails past {limit}{pythons})",
    )


def main(argv: list[str]) -> int:
    suite = "engine"
    if len(argv) >= 2 and argv[-2] == "--suite" and argv[-1] in SUITES:
        suite, argv = argv[-1], argv[:-2]
    # The engine's Pythons depend on the event; the other suites name none.
    event = None
    if len(argv) >= 2 and argv[-2] == "--event" and suite == "engine":
        event, argv = argv[-1], argv[:-2]
    if argv == ["matrix", "--pythons"] and suite == "engine":
        print(json.dumps(_pythons(event)))
        return 0
    if argv[:2] == ["matrix", "--part"] and len(argv) == 3 and suite == "engine":
        # One ci.yml job per part: a job's matrix holds at most 256 entries.
        module = _module(suite)
        if argv[2] not in module["PARTS"]:
            print(f"error: no part {argv[2]!r}", file=sys.stderr)
            return 2
        part_of = module["part_of"]
        print(json.dumps([g for g in _groups(suite) if part_of(g) == argv[2]]))
        return 0
    if argv[:1] == ["matrix"] and len(argv) == 1:
        if suite == "integration":
            # One output per split job, for integration.yml's `groups` job.
            for job, groups in _module(suite)["JOBS"].items():
                print(f"{job}={json.dumps(list(groups))}")
            return 0
        print(json.dumps(_groups(suite)))
        return 0
    if argv[:1] == ["time"] and len(argv) == 2 and suite != "integration":
        code, line = group_time(Path(argv[1]), suite)
        print(line)
        return code
    if argv[:1] == ["verify"] and len(argv) == 2:
        problems = verify(Path(argv[1]), suite, event)
        for problem in problems:
            print(f"error: {problem}", file=sys.stderr)
        return 1 if problems else 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
