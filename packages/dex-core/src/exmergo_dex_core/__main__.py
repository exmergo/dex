"""Enables ``python -m exmergo_dex_core ...`` as the command entry point."""

from __future__ import annotations

import os
import sys


def _drop_working_directory() -> None:
    """Take the entry ``-m`` put first on the import path back off it.

    ``python -m`` searches the working directory before anything installed, and
    for dex that is the repository it was asked to read. ``-P`` and
    ``PYTHONSAFEPATH`` leave the entry out to begin with, so with either there is
    nothing to drop. Only the first entry is considered: a ``PYTHONPATH`` naming
    the same directory is the user's own choice and stays.
    """

    if sys.flags.safe_path or not sys.path:
        return
    # `os` rather than `pathlib`, which is not loaded yet and would itself be
    # looked up in the working directory first.
    if sys.path[0] in ("", os.getcwd()):  # noqa: PTH109
        del sys.path[0]


if __name__ == "__main__":
    _drop_working_directory()

    from .cli import main

    sys.exit(main())
