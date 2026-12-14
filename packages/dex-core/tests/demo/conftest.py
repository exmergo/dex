"""Fixtures for the demo on-ramp.

`dex demo` resolves its target against the run directory, which is the process
working directory unless `--repo-root` names another, because the shell is where
a person typing it expects a file to appear. Every test here therefore has to
run somewhere disposable, or the suite would leave warehouses and `.dex/`
directories in the checkout.
"""

from __future__ import annotations

import shlex
import socket
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest


@pytest.fixture(autouse=True)
def _isolated_cwd(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)


@pytest.fixture(autouse=True)
def _dagster_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    """The `[dagster]` extra reads as installed, whatever this environment has:
    the demo's next steps name its install only where it is missing (#1741), so
    every test here sees the same steps. The tests of the missing extra set the
    detection again; one test reads the environment's own."""

    from exmergo_dex_core import dagster_dependency

    monkeypatch.setattr(dagster_dependency, "missing_distributions", lambda: [])


@dataclass(frozen=True)
class RunFrom:
    """Where a demo test stands, and the argv that points the demo at ``root``.

    ``rerun`` is the suffix the printed next steps must carry to resolve the same
    root from the caller's shell, and ``spell`` turns a path under ``root`` into
    the spelling that shell resolves (a live ``--path`` is cwd-relative). Both
    use forward slashes, as the demo does on every platform.
    """

    root: Path
    prefix: tuple[str, ...]
    rerun: str

    def argv(self, *rest: str) -> list[str]:
        return [*self.prefix, *rest]

    def spell(self, relative: str) -> str:
        return relative if not self.prefix else (self.root / relative).as_posix()


@pytest.fixture(params=["inside", "outside"])
def run_from(
    request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[RunFrom]:
    """Run the demo from inside its root, or from elsewhere with ``--repo-root``.

    The two have to be indistinguishable on disk and in the envelope, apart from
    the flags the printed commands carry: `dex --repo-root R demo` is `cd R && dex
    demo`. From outside, the caller's own directory must still be empty when the
    test is done, which is the regression this exists to hold.
    """

    root = tmp_path / "project"
    root.mkdir()
    if request.param == "inside":
        monkeypatch.chdir(root)
        yield RunFrom(root=root, prefix=(), rerun="")
        return
    caller = tmp_path / "caller"
    caller.mkdir()
    monkeypatch.chdir(caller)
    yield RunFrom(
        root=root,
        prefix=("--repo-root", str(root)),
        rerun=f" --repo-root {shlex.quote(root.as_posix())}",
    )
    assert sorted(caller.rglob("*")) == [], "dex demo wrote into the caller's cwd"


#: The names a connection to this machine goes by.
LOOPBACK = frozenset({"localhost", "127.0.0.1", "::1"})


@pytest.fixture
def no_network(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    """Any socket a command opens to another machine fails the test: the demo
    promises none.

    One to this machine is refused as a closed port refuses it, without
    connecting, and recorded: ``.dex/config.yml`` names the Dagster instance
    ``dg dev`` serves on localhost (#1741), which ``maintain incidents`` asks
    for its run history, and finds unreachable when ``dg dev`` is not running.
    The fixture returns the loopback addresses asked for.

    Python's sockets only: a connection made from native code (a DuckDB
    extension autoload, say) would pass it. The demo loads no extension."""

    asked: list[tuple[str, int]] = []

    def address_of(args, kwargs) -> tuple:
        address = kwargs.get("address", args[0] if args else None)
        return address if isinstance(address, tuple) else (address,)

    def refuse(address: tuple) -> None:
        host = str(address[0]).strip("[]").lower() if address else ""
        if host in LOOPBACK:
            asked.append((host, int(address[1])))
            raise ConnectionRefusedError("refused: nothing listens there in a test")
        raise AssertionError("the demo opened a network connection")

    def connect(_self, *args, **kwargs):
        refuse(address_of(args, kwargs))

    def create_connection(*args, **kwargs):
        refuse(address_of(args, kwargs))

    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket, "create_connection", create_connection)
    return asked
