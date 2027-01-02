"""What the maintain calls start and read, held against the table in
``references/host-integration.md`` (#2144).

A host runs these calls on projects it did not write, in a process holding a
warehouse credential. Each call below runs on an engine given ``config=`` and
``store=``, once to warm imports and once with process creation, environment
reads and in-process Jinja rendering recorded. A call the table marks as
starting no process, or reading no environment variable, fails here the day it
starts to.

The project is run twice: as a plain directory and as a Git repository, because
the drift detectors and ``snapshot`` stamp their result with the project's Git
revision and that is where their processes come from.
"""

from __future__ import annotations

import os
import subprocess
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.maintain.commit_history import git_env
from exmergo_dex_core.verify_claims import Cadence, verify_claims

from .test_verify_codes import _engine, _manifest, _project

#: Where dbt artifacts live, read by every call that reads the project.
TARGET_PATH = frozenset({"DBT_ENGINE_TARGET_PATH", "DBT_TARGET_PATH"})
#: What finding and running dbt adds: its profiles directory and the PATH search.
DBT = TARGET_PATH | {"DBT_PROFILES_DIR", "PATH", "PATHEXT"}


@dataclass(frozen=True)
class Row:
    """One row of the table: which program the call may start, and which
    variables it may read by name. ``copies_environment`` is the whole
    environment read to build a child's, which only a call that starts one does."""

    starts: str | None
    reads: frozenset[str] = field(default_factory=frozenset)

    @property
    def copies_environment(self) -> bool:
        return self.starts is not None


#: ``git``: read-only ``rev-parse``, ``ls-files`` and ``diff --numstat`` when the
#: project is in a Git repository, to stamp the revision; nothing otherwise.
TABLE = {
    "check": Row("git", TARGET_PATH),
    "schema_drift": Row("git", TARGET_PATH),
    "volume_drift": Row("git"),
    "grain_drift": Row("git", TARGET_PATH),
    "shape_drift": Row("git", TARGET_PATH),
    "semantic_drift": Row("git", TARGET_PATH),
    "snapshot": Row("git", TARGET_PATH),
    "reconcile": Row(None),
    # With a finding pending it loads the dbt project, as the detectors do.
    "reconcile_pending": Row(None, TARGET_PATH),
    "verify": Row("dbt", DBT),
    "coverage": Row("dbt", DBT),
    "verify_codes": Row(None, TARGET_PATH),
}


class Recorder:
    def __init__(self) -> None:
        self.processes: list[list[str]] = []
        self.reads: set[str] = set()
        self.copies = 0
        self.renders = 0

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        real_init = subprocess.Popen.__init__

        def popen_init(popen, args, *a, **k):
            self.processes.append(
                [str(x) for x in args]
                if isinstance(args, (list, tuple))
                else [str(args)]
            )
            return real_init(popen, args, *a, **k)

        monkeypatch.setattr(subprocess.Popen, "__init__", popen_init)
        for name in (
            "system",
            "posix_spawn",
            "posix_spawnp",
            "spawnv",
            "spawnve",
            "execv",
            "execve",
        ):
            if hasattr(os, name):

                def refuse(*args, _name=name, **kwargs):
                    self.processes.append([_name, *map(str, args[:2])])
                    raise AssertionError(f"os.{_name} is outside the table")

                monkeypatch.setattr(os, name, refuse)

        recorder = self

        class Environment(dict):
            def __getitem__(self, key):
                recorder.reads.add(key)
                return super().__getitem__(key)

            def get(self, key, default=None):
                recorder.reads.add(key)
                return super().get(key, default)

            def __contains__(self, key):
                recorder.reads.add(key)
                return super().__contains__(key)

            def _whole(self):
                recorder.copies += 1

            def items(self):
                self._whole()
                return super().items()

            def keys(self):
                self._whole()
                return super().keys()

            def values(self):
                self._whole()
                return super().values()

            def __iter__(self):
                self._whole()
                return super().__iter__()

            def copy(self):
                self._whole()
                return dict(super().items())

        monkeypatch.setattr(os, "environ", Environment(os.environ))

        jinja2 = pytest.importorskip("jinja2")
        real_render = jinja2.Template.render

        def render(template, *a, **k):
            self.renders += 1
            return real_render(template, *a, **k)

        monkeypatch.setattr(jinja2.Template, "render", render)


def _program(argv: list[str]) -> str:
    return Path(argv[0]).stem.lower()


#: The Git commands the revision stamp runs, all of which only read.
READ_ONLY_GIT = frozenset({"rev-parse", "ls-files", "diff"})


def _git_command(argv: list[str]) -> str:
    """The subcommand of a ``git`` argv, past ``-C <dir>``, ``-c <key=value>`` and
    other global options."""

    rest = iter(argv[1:])
    for token in rest:
        if token in {"-C", "-c"}:
            next(rest, None)
        elif not token.startswith("-"):
            return token
    return ""


def _commit(root: Path) -> None:
    for args in (
        ["init", "-q"],
        ["add", "-A"],
        [
            "-c",
            "user.name=dex",
            "-c",
            "user.email=dex@example.com",
            "commit",
            "-qm",
            "project",
        ],
    ):
        subprocess.run(  # noqa: S603
            ["git", "-C", str(root), *args],  # noqa: S607
            check=True,
            capture_output=True,
            # Without GIT_DIR and friends, so -C alone picks the repository.
            env=git_env(),
        )


def _record(monkeypatch: pytest.MonkeyPatch, run, new_engine) -> Recorder:
    """Record ``run`` as the first call of a fresh engine. A first run on an engine
    of its own warms the imports, which may read the environment once on their
    own, without hiding what the measured engine does the first time, such as
    opening its connection."""

    run(new_engine())
    engine = new_engine()
    recorder = Recorder()
    with monkeypatch.context() as patched:
        recorder.install(patched)
        run(engine)
    return recorder


def _assert_row(name: str, recorder: Recorder, *, in_repository: bool) -> None:
    row = TABLE[name]
    programs = [_program(argv) for argv in recorder.processes]
    if row.starts is None or (row.starts == "git" and not in_repository):
        assert recorder.processes == [], (name, recorder.processes)
    else:
        assert programs and set(programs) == {row.starts}, (name, recorder.processes)
    if row.starts == "git" and in_repository:
        commands = {_git_command(argv) for argv in recorder.processes}
        assert commands <= READ_ONLY_GIT, (name, sorted(commands - READ_ONLY_GIT))
        assert all(argv[1] == "-C" for argv in recorder.processes), recorder.processes
    if row.starts == "dbt":
        assert all("parse" in argv for argv in recorder.processes), recorder.processes
    assert recorder.reads <= row.reads, (name, sorted(recorder.reads - row.reads))
    if not recorder.processes:
        assert recorder.copies == 0, (
            name,
            "read the whole environment without a child",
        )
    assert recorder.renders == 0, (name, "rendered Jinja in process")


_PROJECT_CALLS = {
    "check": lambda engine: engine.check(),
    "schema_drift": lambda engine: engine.schema_drift(),
    "volume_drift": lambda engine: engine.volume_drift(),
    "grain_drift": lambda engine: engine.grain_drift(),
    "shape_drift": lambda engine: engine.shape_drift(),
    "semantic_drift": lambda engine: engine.semantic_drift(),
    "snapshot": lambda engine: engine.snapshot(),
    "reconcile": lambda engine: engine.reconcile(),
    "verify": lambda engine: engine.verify(),
    "coverage": lambda engine: engine.coverage(),
}


def test_the_table_names_every_call_the_issue_lists():
    assert set(TABLE) == set(_PROJECT_CALLS) | {"verify_codes", "reconcile_pending"}


#: Every call as a directory, and as a repository where Git can change the answer.
#: The dbt rows start only dbt either way, and each of their runs parses the
#: project twice, so they run once.
_CASES = [
    pytest.param(
        name, in_repository, id=f"{name}-{'git' if in_repository else 'directory'}"
    )
    for name in _PROJECT_CALLS
    for in_repository in (False, True)
    if not (in_repository and TABLE[name].starts == "dbt")
]


@pytest.mark.parametrize(("name", "in_repository"), _CASES)
def test_a_maintain_call_starts_and_reads_only_what_the_table_says(
    maintain_repo, monkeypatch, name, in_repository
):
    root = maintain_repo.root
    if in_repository:
        _commit(root)
    maintain_repo.snapshot()
    held = DexEngine.from_repo(root)

    def new_engine() -> DexEngine:
        return DexEngine(config=held.config, store=held.store, repo_root=root)

    if name == "reconcile":
        new_engine().check()  # reconcile plans from a drift report

    recorder = _record(monkeypatch, _PROJECT_CALLS[name], new_engine)

    _assert_row(name, recorder, in_repository=in_repository)
    if TABLE[name].starts == "git" and in_repository:
        assert recorder.processes, f"{name} stamps the revision of a repository"


@pytest.mark.parametrize("in_repository", [False, True], ids=["directory", "git"])
@pytest.mark.parametrize("cadence", list(Cadence))
def test_verify_codes_starts_nothing_and_reads_only_the_target_path(
    tmp_path, monkeypatch, cadence, in_repository
):
    manifest = _manifest()
    root, warehouse = _project(tmp_path, manifest)
    if in_repository:
        _commit(root)
    claims = verify_claims(manifest)

    recorder = _record(
        monkeypatch,
        lambda engine: engine.verify_codes(claims, cadence=cadence),
        lambda: _engine(root, warehouse),
    )

    _assert_row("verify_codes", recorder, in_repository=in_repository)


def test_the_recorder_sees_a_process_and_a_read_it_is_not_told_about(monkeypatch):
    """A control: the instruments themselves would catch the change the table
    guards against."""

    # Built before the recorder: without env=, POSIX resolves git through the live
    # os.environ, which would read PATH inside the recorded call.
    child_env = dict(os.environ)
    recorder = _record(
        monkeypatch,
        lambda _engine: (
            subprocess.run(
                ["git", "--version"],  # noqa: S607
                capture_output=True,
                check=False,
                env=child_env,
            ),
            os.environ.get("DEX_PROBE"),
            dict(os.environ.items()),
        ),
        lambda: None,
    )
    with pytest.raises(AssertionError):
        _assert_row("reconcile", recorder, in_repository=False)
    assert recorder.reads == {"DEX_PROBE"} and recorder.copies == 1


@pytest.mark.parametrize("in_repository", [False, True], ids=["directory", "git"])
def test_reconcile_with_a_pending_finding_reads_the_project_and_starts_nothing(
    maintain_repo, monkeypatch, in_repository
):
    root = maintain_repo.root
    if in_repository:
        _commit(root)
    maintain_repo.snapshot()
    maintain_repo.sql("ALTER TABLE orders ADD COLUMN coupon VARCHAR")
    held = DexEngine.from_repo(root)

    def new_engine() -> DexEngine:
        return DexEngine(config=held.config, store=held.store, repo_root=root)

    drift = new_engine().check()
    assert drift.data()["findings"], "the added column is a pending finding"

    recorder = _record(monkeypatch, lambda engine: engine.reconcile(), new_engine)

    _assert_row("reconcile_pending", recorder, in_repository=in_repository)
    assert recorder.reads == TARGET_PATH, "the dbt project's target path is read"
