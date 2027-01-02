"""An apply that fails part way leaves no temp file beside the target (#2164)."""

from __future__ import annotations

import errno
import importlib
import os
from pathlib import Path
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize(
    "package", ["cube", "metric_views", "semantic_views", "slayer"]
)
@pytest.mark.parametrize("failing", [1, 2], ids=["first-file", "second-file"])
def test_a_failed_write_leaves_no_temp_file(tmp_path, monkeypatch, package, failing):
    authoring = importlib.import_module(f"exmergo_dex_core.{package}.authoring")
    staged = []
    for name in ("a.yaml", "b.yaml"):
        (tmp_path / name).write_text("before", encoding="utf-8")
        edit = SimpleNamespace(path=name, new_content="after")
        staged.append((tmp_path / name, edit))
    fdopen = os.fdopen
    opened = []

    def disk_full(handle, *args, **kwargs):
        opened.append(handle)
        if len(opened) < failing:
            return fdopen(handle, *args, **kwargs)
        os.close(handle)
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(os, "fdopen", disk_full)
    with pytest.raises(OSError, match="No space left"):
        authoring._write_all(staged)

    assert len(opened) == failing
    assert {path.name: path.read_text("utf-8") for path in tmp_path.iterdir()} == {
        "a.yaml": "before",
        "b.yaml": "before",
    }


@pytest.mark.parametrize(
    "package", ["cube", "metric_views", "semantic_views", "slayer"]
)
@pytest.mark.parametrize("held", ["a.yaml", "b.yaml"])
def test_a_failed_move_leaves_no_temp_file(tmp_path, monkeypatch, package, held):
    """On Windows a move fails while another program has the target open."""
    authoring = importlib.import_module(f"exmergo_dex_core.{package}.authoring")
    staged = []
    for name in ("a.yaml", "b.yaml"):
        (tmp_path / name).write_text("before", encoding="utf-8")
        edit = SimpleNamespace(path=name, new_content="after")
        staged.append((tmp_path / name, edit))
    replace = Path.replace

    def held_open(self, target):
        if Path(target).name == held:
            raise PermissionError(errno.EACCES, "Access is denied")
        return replace(self, target)

    monkeypatch.setattr(Path, "replace", held_open)
    with pytest.raises((OSError, authoring.ProjectError), match="Access is denied"):
        authoring._write_all(staged)

    assert sorted(path.name for path in tmp_path.iterdir()) == ["a.yaml", "b.yaml"]
    assert (tmp_path / held).read_text("utf-8") == "before"
