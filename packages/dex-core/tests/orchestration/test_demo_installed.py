"""The README's install, then `dex demo`, then the `dg dev` line it prints (#1897).

Every other test here runs Dagster from the development environment, whose `dg`
and `dbt` are both on `PATH`. A person following the README has neither:
`uv tool install` exposes `dex` alone. So this builds the wheel, installs it as
the README says into folders of its own, runs `dex demo` with only that bin
folder and the system's on `PATH`, and gives the printed line to a shell as it
is, adding a free port. It passes when the server's code location loads with the
demo's assets in it, not when the server answers: a location that fails to load
is served too, as a `PythonError`.

Opt-in with ``DEX_TEST_ORCHESTRATION=1``, like the rest of this folder.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import pytest

from exmergo_dex_core.demo.project import MART_MODEL

from .fixture import requires_orchestration
from .harness import _free_port

pytestmark = [
    requires_orchestration,
    pytest.mark.packaging,
    pytest.mark.skipif(os.name == "nt", reason="the line is for a POSIX shell"),
]

PACKAGE_ROOT = Path(__file__).resolve().parents[2]
LOAD_TIMEOUT_SECONDS = 150.0

_LOCATIONS = """{ workspaceOrError { __typename
  ... on PythonError { message }
  ... on Workspace { locationEntries { loadStatus locationOrLoadError { __typename
    ... on PythonError { message }
    ... on RepositoryLocation { repositories {
      assetNodes { assetKey { path } } schedules { name } sensors { name } } }
} } } } }"""


def _run(argv: list[str], env: dict[str, str], cwd: Path) -> str:
    done = subprocess.run(  # noqa: S603  (a fixed argv, no shell)
        argv, env=env, cwd=cwd, capture_output=True, text=True, timeout=600
    )
    assert done.returncode == 0, done.stderr[-3000:] + done.stdout[-3000:]
    return done.stdout


def _ask(port: int) -> dict[str, Any] | None:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/graphql",
        data=json.dumps({"query": _LOCATIONS}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=10) as response:  # noqa: S310
            return json.load(response)["data"]["workspaceOrError"]
    except (urllib.error.URLError, OSError):
        return None


def _loaded(port: int, server: subprocess.Popen, log: Path) -> dict[str, Any]:
    """The code location's answer once it has one, loaded or not."""

    deadline = time.monotonic() + LOAD_TIMEOUT_SECONDS
    while time.monotonic() < deadline and server.poll() is None:
        workspace = _ask(port)
        entries = (workspace or {}).get("locationEntries") or []
        answers = [e["locationOrLoadError"] for e in entries]
        if answers and all(answers):
            (answer,) = answers
            return answer
        time.sleep(0.5)
    raise AssertionError(f"dg dev served no location: {log.read_text()[-3000:]}")


def _stop(server: subprocess.Popen) -> None:
    """Stop the whole group: `dg dev` starts a webserver, a daemon and a code
    server, and a shell in front of them passes no signal on."""

    for sent in (signal.SIGINT, signal.SIGKILL):
        try:
            os.killpg(server.pid, sent)
        except ProcessLookupError:
            break
        try:
            server.wait(timeout=30)
        except subprocess.TimeoutExpired:
            continue
        if sent == signal.SIGINT:
            time.sleep(1)  # its children end just after it
    server.wait(timeout=30)


@pytest.mark.parametrize("upgrade", [False, True])
def test_the_printed_dg_dev_runs_after_the_readme_install(tmp_path: Path, upgrade):
    uv = shutil.which("uv")
    if uv is None:  # pragma: no cover - uv is the documented toolchain
        pytest.skip("uv is not on PATH")
    tool_bin = tmp_path / "tool bin"
    installing = {
        **os.environ,
        "UV_TOOL_DIR": str(tmp_path / "tools"),
        "UV_TOOL_BIN_DIR": str(tool_bin),
        "UV_PYTHON": sys.executable,
    }
    dist = tmp_path / "dist"
    _run(
        [uv, "build", "--wheel", "--out-dir", str(dist), str(PACKAGE_ROOT)],
        installing,
        tmp_path,
    )
    (wheel,) = dist.glob("*.whl")
    extras = "duckdb" if upgrade else "duckdb,dagster"
    _run(
        [uv, "tool", "install", f"exmergo-dex-core[{extras}] @ {wheel.as_uri()}"],
        installing,
        tmp_path,
    )
    # The premise: the tool's own commands and nothing it depends on.
    assert [p.name for p in tool_bin.iterdir()] == ["dex"]

    home = tmp_path / "home"
    home.mkdir()
    shell = {"PATH": f"{tool_bin}:/usr/bin:/bin:/usr/sbin:/sbin", "HOME": str(home)}
    assert shutil.which("dg", path=shell["PATH"]) is None
    assert shutil.which("dbt", path=shell["PATH"]) is None
    work = tmp_path / "my work"
    work.mkdir()
    demo = json.loads(_run([str(tool_bin / "dex"), "demo"], shell, work))
    commands = [step["command"] for step in demo["data"]["next_steps"]]
    installs = [c for c in commands if " install " in c]
    if upgrade:
        assert installs == ['uv tool install "exmergo-dex-core[duckdb,dagster]"']
        # Use the candidate wheel for the printed upgrade, too.
        _run(
            [
                uv,
                "tool",
                "install",
                f"exmergo-dex-core[duckdb,dagster] @ {wheel.as_uri()}",
            ],
            installing,
            tmp_path,
        )
    else:
        assert not installs, commands
    (printed,) = [c for c in commands if " dev --target-path " in c]

    port = _free_port()
    log = tmp_path / "dg-dev.log"
    with log.open("wb") as sink:
        server = subprocess.Popen(  # noqa: S603  (a fixed shell, the printed line)
            ["/bin/sh", "-c", f"{printed} --port {port}"],
            env=shell,
            cwd=work,
            stdout=sink,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
    try:
        location = _loaded(port, server, log)
    finally:
        _stop(server)

    assert location["__typename"] == "RepositoryLocation", location
    (repository,) = location["repositories"]
    assets = {"/".join(n["assetKey"]["path"]) for n in repository["assetNodes"]}
    assert {"stg_orders", "stg_order_items", "stg_shipments", MART_MODEL} <= assets
