"""Replacing a file without following a link or touching a file dex did not make."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from exmergo_dex_core import file_writes
from exmergo_dex_core.cli import main
from exmergo_dex_core.config_document import ConfigDocument
from exmergo_dex_core.errors import ConfigurationError
from exmergo_dex_core.file_writes import replace_file

posix_modes = pytest.mark.skipif(
    os.name != "posix", reason="mode bits are synthetic on Windows"
)


def _names(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.iterdir())


def _tokens(monkeypatch, *tokens: str) -> None:
    """Draw the temporary names from ``tokens``, repeating the last."""

    drawn = list(tokens)
    monkeypatch.setattr(
        file_writes.secrets,
        "token_hex",
        lambda n: drawn.pop(0) if len(drawn) > 1 else drawn[0],
    )


@pytest.mark.parametrize("existing", [True, False], ids=["existing", "new"])
def test_the_text_lands_with_its_line_endings_and_nothing_beside_it(tmp_path, existing):
    path = tmp_path / "config.yml"
    if existing:
        path.write_bytes(b"old\n")
    replace_file(path, "a\r\nb\n", newline="")
    assert path.read_bytes() == b"a\r\nb\n"
    assert _names(tmp_path) == ["config.yml"]


def test_a_taken_temporary_name_is_left_and_another_is_used(tmp_path, monkeypatch):
    path = tmp_path / "config.yml"
    taken = tmp_path / ".config.yml.aa.dex-edit"
    taken.write_text("theirs", encoding="utf-8")
    _tokens(monkeypatch, "aa", "bb")
    replace_file(path, "new")
    assert path.read_text(encoding="utf-8") == "new"
    assert taken.read_text(encoding="utf-8") == "theirs"
    assert _names(tmp_path) == [taken.name, "config.yml"]


def test_no_free_temporary_name_fails_and_takes_nothing(tmp_path, monkeypatch):
    path = tmp_path / "config.yml"
    path.write_text("old", encoding="utf-8")
    taken = tmp_path / ".config.yml.aa.dex-edit"
    taken.write_text("theirs", encoding="utf-8")
    _tokens(monkeypatch, "aa")
    with pytest.raises(FileExistsError):
        replace_file(path, "new")
    assert path.read_text(encoding="utf-8") == "old"
    assert taken.read_text(encoding="utf-8") == "theirs"


def test_a_link_at_the_temporary_name_is_not_followed(tmp_path, monkeypatch, symlinks):
    """Dangling, so ``exists()`` would call the name free."""

    path = tmp_path / "config.yml"
    planted = tmp_path / ".config.yml.aa.dex-edit"
    planted.symlink_to(tmp_path / "gone.txt")
    _tokens(monkeypatch, "aa", "bb")
    replace_file(path, "new")
    assert path.read_text(encoding="utf-8") == "new"
    assert planted.is_symlink()
    assert not (tmp_path / "gone.txt").exists()


def test_an_interrupt_just_after_the_temporary_is_made_leaves_none(
    tmp_path, monkeypatch
):
    path = tmp_path / "config.yml"
    path.write_text("old", encoding="utf-8")
    real = os.open

    def open_(name, *args, **kwargs):
        os.close(real(name, *args, **kwargs))
        raise KeyboardInterrupt

    monkeypatch.setattr(os, "open", open_)
    with pytest.raises(KeyboardInterrupt):
        replace_file(path, "new")
    monkeypatch.undo()
    assert path.read_text(encoding="utf-8") == "old"
    assert _names(tmp_path) == ["config.yml"]


@posix_modes
@pytest.mark.parametrize("mode", [0o600, 0o640, 0o664])
def test_a_replaced_file_keeps_its_mode_and_is_never_more_readable(
    tmp_path, monkeypatch, mode
):
    path = tmp_path / "config.yml"
    path.write_text("old", encoding="utf-8")
    path.chmod(mode)
    created: list[int] = []
    real = os.fdopen

    def fdopen(handle, *args, **kwargs):
        created.append(os.fstat(handle).st_mode & 0o777)
        return real(handle, *args, **kwargs)

    monkeypatch.setattr(os, "fdopen", fdopen)
    replace_file(path, "new")
    assert created == [0o600]
    assert path.stat().st_mode & 0o777 == mode


@posix_modes
@pytest.mark.parametrize(("umask", "mode"), [(0o022, 0o644), (0o077, 0o600)])
def test_a_new_file_takes_the_umasks_mode(tmp_path, umask, mode):
    previous = os.umask(umask)
    try:
        replace_file(tmp_path / "config.yml", "new")
    finally:
        os.umask(previous)
    assert (tmp_path / "config.yml").stat().st_mode & 0o777 == mode


def test_the_config_writer_refuses_a_dangling_link(tmp_path, symlinks):
    path = tmp_path / "config.yml"
    path.symlink_to(tmp_path / "gone.yml")
    with pytest.raises(ConfigurationError, match="is a symbolic link"):
        ConfigDocument("connector: duckdb\n").write(path)
    assert path.is_symlink()
    assert _names(tmp_path) == ["config.yml"]


@pytest.mark.parametrize(
    "answer", [["--session-ceiling", "5"], ["--no-session-ceiling"]]
)
def test_a_session_ceiling_answer_is_not_written_over_a_linked_config(
    tmp_path, capsys, symlinks, answer
):
    """The answer is recorded before the command it rides on runs, so nothing has
    been read or spent when it is refused."""

    (tmp_path / ".dex").mkdir()
    shared = tmp_path / "shared.yml"
    shared.write_text("connector: duckdb\n", encoding="utf-8")
    link = tmp_path / ".dex/config.yml"
    link.symlink_to(shared)
    rc = main(["--repo-root", str(tmp_path), "connect", "test", *answer])
    envelope = json.loads(capsys.readouterr().out)
    assert (rc, envelope["reason"]) == (1, "configuration")
    assert "'.dex/config.yml' is a symbolic link" in envelope["errors"][0]
    assert link.is_symlink()
    assert shared.read_text(encoding="utf-8") == "connector: duckdb\n"
