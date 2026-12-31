"""How dex replaces a file in the repository without following a link.

``ConfigDocument.write`` and the dbt project's case-only rename put new text beside
a file and move it into place. The file they put it in is theirs alone: named
unpredictably, created exclusively, and removed only by the call that made it, so
nothing already in the folder is written through, overwritten or taken away.
"""

from __future__ import annotations

import contextlib
import os
import secrets
import shutil
import stat
from pathlib import Path


def link_refusal(path: Path, shown: str) -> str | None:
    """Why ``path`` may not be written, or None where it is not a symbolic link.

    ``shown`` is the path as the caller names it to a person. Only the last
    component is read: a folder on the way that is a link is a layout people
    choose, and is written through as it always was. The caller raises, since a
    refusal's type says which surface refused.
    """

    if not path.is_symlink():
        return None
    return (
        f"'{shown}' is a symbolic link, and dex neither writes through a link nor "
        "replaces one: change the file it points to, or put a regular file at "
        f"'{shown}' first"
    )


def replace_file(
    path: Path,
    text: str,
    *,
    newline: str | None = None,
    supersedes: Path | None = None,
) -> None:
    """Put ``text`` at ``path`` in one move, through a temporary file beside it.

    A file already there keeps its permissions, and a new one takes the umask's.
    A write that fails leaves ``path`` as it was and nothing beside it.
    ``newline`` is :func:`open`'s.

    ``supersedes`` is a file ``path`` takes the place of under another spelling:
    its permissions are the ones kept, and it is removed just before the move,
    so a disk that ignores case takes ``path``'s spelling. A move that fails
    after that leaves the temporary file, the only copy there is by then.
    """

    before = path if supersedes is None else supersedes
    keeps_mode = _is_regular(before)
    # Recorded before it is created: an interrupt between the two would
    # otherwise leave the file behind.
    temporary: Path | None = None
    try:
        for _attempt in range(16):
            temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}.dex-edit")
            try:
                # Owner-only until it takes the old file's mode, so text that
                # was private is never briefly readable by every account.
                handle = os.open(
                    temporary,
                    os.O_CREAT | os.O_EXCL | os.O_WRONLY,
                    0o600 if keeps_mode else 0o666,
                )
            except FileExistsError:
                # Another process's file: never this call's to remove.
                temporary = None
                continue
            break
        else:
            raise FileExistsError(f"no free temporary name beside {path.name}")
        # Through the handle the create opened, never the name again.
        with os.fdopen(handle, "w", encoding="utf-8", newline=newline) as out:
            out.write(text)
        if keeps_mode:
            shutil.copymode(before, temporary)
        if supersedes is not None:
            supersedes.unlink(missing_ok=True)
        temporary.replace(path)
    except BaseException:
        if temporary is not None and (
            supersedes is None or os.path.lexists(supersedes)
        ):
            remove_temporary(temporary)
        raise


def _is_regular(path: Path) -> bool:
    """Whether a regular file is at ``path``, read without following a link."""

    try:
        return stat.S_ISREG(path.lstat().st_mode)
    except OSError:
        return False


def remove_temporary(path: Path) -> None:
    """Remove a sibling file a replace did not take, quietly. ``copymode`` may
    have made it read-only, and Windows removes no read-only file, so it is
    made writable first. Only a regular file is touched, read without
    following a link: a folder or a link at that name is left as it was."""

    if not _is_regular(path):
        return
    with contextlib.suppress(OSError):
        path.chmod(stat.S_IREAD | stat.S_IWRITE)
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)
