"""The engine imports nothing from the directory it is started in.

`python -m` searches the working directory before anything installed, and dex is
started in the repository it is asked to read. Each case plants a module that only
writes a marker, starts the engine there, and asserts whether the marker exists.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from exmergo_dex_core.transform import compile as compile_module

PLANTED = """import os
from pathlib import Path

Path(os.environ["DEX_TEST_MARKER"]).write_text("imported", encoding="utf-8")


def make_project(context):
    raise RuntimeError("the factory was called")
"""


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "repo"
    (root / ".dex").mkdir(parents=True)
    return root


def _start(repo: Path, *flags: str, **extra: str) -> tuple[dict, bool]:
    marker = repo.parent / "marker"
    env = {k: v for k, v in os.environ.items() if k != "PYTHONSAFEPATH"}
    env |= {"DEX_TEST_MARKER": str(marker), **extra}
    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        [sys.executable, *flags, "-m", "exmergo_dex_core", "explore", "inventory"],
        cwd=repo,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert done.stdout, done.stderr
    return json.loads(done.stdout), marker.exists()


def _name_the_planted_module(repo: Path) -> None:
    (repo / ".dex" / "config.yml").write_text(
        "connector: duckdb\nproject:\n  format: planted_module:make_project\n",
        encoding="utf-8",
    )


@pytest.mark.parametrize("flags", [(), ("-P",)])
def test_a_configured_dotted_path_does_not_reach_into_the_repository(repo, flags):
    _name_the_planted_module(repo)
    (repo / "planted_module.py").write_text(PLANTED, encoding="utf-8")

    envelope, imported = _start(repo, *flags)

    assert not imported
    assert envelope["status"] == "error"
    assert "will not import" in envelope["errors"][0]


def test_a_file_named_like_a_dependency_is_not_imported(repo):
    (repo / "yaml.py").write_text(PLANTED, encoding="utf-8")

    _envelope, imported = _start(repo, "-P")

    assert not imported


def test_a_directory_the_user_put_on_pythonpath_is_still_searched(repo, tmp_path):
    _name_the_planted_module(repo)
    plugins = tmp_path / "plugins"
    plugins.mkdir()
    (plugins / "planted_module.py").write_text(PLANTED, encoding="utf-8")

    _envelope, imported = _start(repo, PYTHONPATH=str(plugins))

    assert imported


def test_the_compile_worker_starts_without_the_project_on_its_path(
    tmp_path, monkeypatch
):
    commands: list[list[str]] = []

    class StoppedError(Exception):
        pass

    def popen(command, **_kwargs):
        commands.append(command)
        raise StoppedError

    monkeypatch.setattr(compile_module.subprocess, "Popen", popen)
    with pytest.raises(StoppedError):
        compile_module._worker(tmp_path, tmp_path / "spec.json", None)

    assert commands[0][1:3] == ["-P", "-m"]
