"""``transform plan`` loads the code location with ``dg check defs`` (#1724).

Real Dagster and real dbt over the orchestration fixture: each plan here runs
``dg check defs`` in a throwaway copy of the tree the plan leaves. Opt-in with
``DEX_TEST_ORCHESTRATION=1``, as every test in this folder is. Each acceptance
is a pair: a case built to break the guarantee, which must be refused, and one
built to hold it, which must be stored.

The checks that need no Dagster (the copy, the reason, the cap, when the check
runs, the comparison fed a graph file) are in
``tests/transform/test_plan_load_check.py``.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from dataclasses import replace
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.transform import orchestration_load_check as olc
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

from .fixture import (
    SCHEDULE_TEXT,
    VERSIONED_CONSUMER,
    VERSIONED_MODEL,
    OrchestrationFixture,
    requires_orchestration,
)

pytestmark = requires_orchestration

NEW_MODEL = "stg_refunds"
NEW_ENTRY = f"  - model: {NEW_MODEL}\n    trigger: downstream\n"


def _copy(fixture: OrchestrationFixture, into: Path) -> OrchestrationFixture:
    root = into / "copy"
    shutil.copytree(fixture.root, root, ignore=shutil.ignore_patterns("*.duckdb*"))
    # The profile names the warehouse by its absolute path; the copy keeps it.
    return replace(fixture, root=root)


def _relative(fixture: OrchestrationFixture, path: Path) -> str:
    return path.relative_to(fixture.root).as_posix()


def _schedule(fixture: OrchestrationFixture, text: str) -> PlanEdit:
    return PlanEdit(
        path=_relative(fixture, fixture.schedule),
        new_content=text,
        kind=EditKind.ORCHESTRATION_YML,
    )


def _model(name: str, body: str) -> PlanEdit:
    return PlanEdit(
        path=f"models/staging/{name}.sql", new_content=body, kind=EditKind.MODEL_SQL
    )


def _plan(fixture: OrchestrationFixture, *edits: PlanEdit):
    with DexEngine.from_repo(str(fixture.root)) as engine:
        return engine.plan("load check", edits=list(edits))


def _plan_ids(fixture: OrchestrationFixture) -> set[str]:
    with DexEngine.from_repo(str(fixture.root)) as engine:
        return {plan["plan_id"] for plan in engine.plans().plans}


def _apply_eject(fixture: OrchestrationFixture) -> None:
    with DexEngine.from_repo(str(fixture.root)) as engine:
        ejected = engine.orchestration("eject")
        assert not engine.apply(ejected.plan_id).conflicts


def _set_install_deps(fixture: OrchestrationFixture, value: bool | None) -> None:
    """The component's ``project.install_deps``; ``None`` leaves it unset."""

    document = yaml.safe_load(fixture.defs_yaml.read_text("utf-8"))
    project = document["attributes"]["project"]
    project.pop("install_deps", None)
    if value is not None:
        project["install_deps"] = value
    fixture.defs_yaml.write_text(yaml.safe_dump(document, sort_keys=False), "utf-8")


def _dg_check_defs_in_place(fixture: OrchestrationFixture) -> None:
    """One load in the real tree, as a developer's `dg check defs` leaves it:
    Dagster's local state and the graph file, both from the tree as it is."""

    dg = olc.dg_executable()
    env = {k: v for k, v in os.environ.items() if k not in olc.PINNED_VARIABLES}
    env["PYTHONPATH"] = str(fixture.orchestration_dir / "src")
    done = subprocess.run(  # noqa: S603 - a fixed argv naming this venv's dg
        [str(dg), "check", "defs", "--use-active-venv"],
        cwd=fixture.orchestration_dir,
        env=env,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    assert done.returncode == 0, done.stdout + done.stderr


@pytest.fixture(scope="module")
def stale(built, tmp_path_factory):
    """A copy of the scheduled fixture under a path holding a space, loaded
    once in place, so the real tree holds a stale Dagster state and a stale
    graph file from a tree without the new model."""

    fixture = _copy(built("scheduled"), tmp_path_factory.mktemp("with space"))
    _dg_check_defs_in_place(fixture)
    states = list(fixture.orchestration_dir.rglob(olc.LOCAL_STATE_DIR))
    assert states, "the in-place load left no local state"
    graph = json.loads((fixture.orchestration_dir / olc.GRAPH_FILE).read_text("utf-8"))
    assert NEW_MODEL not in json.dumps(graph)
    return fixture


# --- a schedule naming a model the manifest lacks ------------------------------------


def test_a_schedule_naming_a_model_the_manifest_lacks_is_refused(stale):
    before = _plan_ids(stale)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(stale, _schedule(stale, SCHEDULE_TEXT + NEW_ENTRY))
    message = str(raised.value)
    assert message.startswith(
        "the code location at demo_project/orchestration does not load as the plan "
        "leaves it: "
    )
    # The component's own reason, never Dagster's stack trace.
    assert f"model {NEW_MODEL}" in message
    assert "manifest does not have" in message
    for trace in ("Stack Trace", "Traceback", 'File "', "dexl-"):
        assert trace not in message
    # Whatever an earlier test stored in the shared fixture, this call
    # stored nothing.
    assert _plan_ids(stale) == before


def test_the_same_plan_with_the_model_present_is_stored(stale, monkeypatch, tmp_path):
    """The plan adds the model the schedule names: the load reads the plan, not
    the stale state or graph the real tree holds. With Dex's own pins set in
    the plan's environment, an impostor ``dg`` first on PATH, and every
    Python socket connection the load's processes open recorded."""

    monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    monkeypatch.setenv("DEX_SESSION_CEILING_CAP", "not a cap")
    impostor = tmp_path / "bin"
    impostor.mkdir()
    marker = tmp_path / "impostor_ran"
    fake = impostor / ("dg.bat" if os.name == "nt" else "dg")
    fake.write_text(
        ("" if os.name == "nt" else "#!/bin/sh\n") + f"echo ran > {marker}\n",
        encoding="utf-8",
    )
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", str(impostor) + os.pathsep + os.environ["PATH"])
    if os.name != "nt":
        # What a PATH lookup would run. (Windows' lookup looks beside the
        # interpreter first.)
        assert shutil.which("dg") == str(fake)
    connections = tmp_path / "connections.txt"
    started = tmp_path / "observer_started.txt"
    _guard_the_network(tmp_path / "guard", connections, started, monkeypatch)

    planned = _plan(
        stale,
        _model(NEW_MODEL, "select order_id from {{ ref('stg_orders') }}\n"),
        _schedule(stale, SCHEDULE_TEXT + NEW_ENTRY),
    )
    assert planned.plan_id
    report = planned.orchestration
    assert report["load"] == {"status": "loaded", "command": "dg check defs"}
    assert report["graph_check"]["status"] in ("agree", "disagree")
    assert isinstance(report["graph_disagreements"], list)
    assert not marker.exists()
    # The observer ran in the load's processes, so an empty record is a
    # finding and not a guard that never started.
    assert started.exists() and started.read_text("utf-8").split()
    attempts = connections.read_text("utf-8").split() if connections.exists() else []
    assert attempts == [], attempts


def _guard_the_network(folder: Path, record: Path, started: Path, monkeypatch) -> None:
    """A ``sitecustomize`` every Python process the load starts imports: it
    notes its process in ``started``, and records and refuses any Python
    socket connection to an address that is not loopback. It observes Python's
    sockets, not all network activity."""

    folder.mkdir()
    (folder / "sitecustomize.py").write_text(
        "import ipaddress, os, socket\n"
        f"with open({str(started)!r}, 'a') as out:\n"
        "    out.write(str(os.getpid()) + '\\n')\n"
        "_connect = socket.socket.connect\n"
        "def _guarded(self, address):\n"
        "    host = address[0] if isinstance(address, tuple) else None\n"
        "    try:\n"
        "        loopback = host is None or ipaddress.ip_address(host).is_loopback\n"
        "    except ValueError:\n"
        "        loopback = host in ('localhost',)\n"
        "    if not loopback:\n"
        f"        with open({str(record)!r}, 'a') as out:\n"
        "            out.write(str(host) + '\\n')\n"
        "        raise OSError('network refused by the test guard')\n"
        "    return _connect(self, address)\n"
        "socket.socket.connect = _guarded\n",
        encoding="utf-8",
    )
    existing = os.environ.get("PYTHONPATH")
    monkeypatch.setenv(
        "PYTHONPATH", os.pathsep.join([str(folder), *([existing] if existing else [])])
    )


def test_a_stale_state_copied_into_the_load_is_refreshed_not_read(stale, monkeypatch):
    """Settles what the copy's exclusion of Dagster's local state guards
    against: with the stale state copied in, `dg` (which sets
    DAGSTER_IS_DEV_CLI for every command) refreshes it at load, so the plan is
    read either way. The copy leaves it out regardless."""

    skipped = tuple(n for n in olc._SKIPPED_NAMES if n != olc.LOCAL_STATE_DIR)
    monkeypatch.setattr(olc, "_SKIPPED_NAMES", skipped)
    planned = _plan(
        stale,
        _model(NEW_MODEL, "select order_id from {{ ref('stg_orders') }}\n"),
        _schedule(stale, SCHEDULE_TEXT + NEW_ENTRY),
    )
    assert planned.plan_id


# --- what the load refuses ----------------------------------------------------------


def test_a_component_refusal_on_the_dev_target_carries_its_message(built, tmp_path):
    fixture = _copy(built("dev_target"), tmp_path)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders", "select 1 as order_id\n"))
    assert "is the dev target Dex builds into" in str(raised.value)
    assert "Stack Trace" not in str(raised.value)
    # Holds (#1838): read by its code, the message is Dex's own, whole.
    assert "[dex:" not in str(raised.value)
    assert "Set `target` (for example {{ env.DBT_TARGET }})" in str(raised.value)


def test_the_same_component_on_its_own_target_loads(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    report = planned.orchestration
    assert report["load"]["status"] == "loaded"
    # The graph the component built from dbt's manifest and the one the
    # derivation read from the files agree, edge for edge, on a real project.
    assert report["graph_check"]["status"] == "agree", report["graph_disagreements"]
    assert report["graph_disagreements"] == []


def test_a_python_error_in_a_teams_defs_file_is_refused_naming_it(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    team = fixture.orchestration_dir / "src" / "dex_orchestration" / "defs" / "team"
    team.mkdir()
    (team / "defs.py").write_text(
        'import dagster as dg\n\nraise RuntimeError("the token is abc123")\n',
        encoding="utf-8",
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders", "select 1 as order_id\n"))
    message = str(raised.value)
    assert (
        "RuntimeError at demo_project/orchestration/src/dex_orchestration/defs/team/"
        "defs.py line 3" in message
    )
    assert "abc123" not in message


def test_a_teams_file_printing_the_components_prefix_writes_no_reason(built, tmp_path):
    """Breaks (#1838): team code in the code location prints the line the
    component's refusal starts with, any text after it, then fails. The
    refusal shows none of that text."""

    fixture = _copy(built("scheduled"), tmp_path)
    team = fixture.orchestration_dir / "src" / "dex_orchestration" / "defs" / "team"
    team.mkdir()
    (team / "defs.py").write_text(
        "import sys\n"
        "line = ('exmergo_dex_core.orchestration_templates.DexComponentError: '\n"
        "        'the token is abc123')\n"
        "print(line)\n"
        "print(line, file=sys.stderr)\n"
        "print(line.replace('the token', '[dex:no_such_code] the token'))\n"
        'raise RuntimeError("the token is abc123")\n',
        encoding="utf-8",
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders", "select 1 as order_id\n"))
    message = str(raised.value)
    assert "abc123" not in message
    assert (
        "RuntimeError at demo_project/orchestration/src/dex_orchestration/defs/team/"
        "defs.py line 7" in message
    )


def test_a_malformed_defs_yaml_is_refused_naming_it(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    bad = fixture.orchestration_dir / "src" / "dex_orchestration" / "defs" / "bad"
    bad.mkdir()
    (bad / "defs.yaml").write_text("type: dagster.NoSuchComponent\nattributes: {}\n")
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders", "select 1 as order_id\n"))
    assert "src/dex_orchestration/defs/bad/defs.yaml line 1" in str(raised.value)


def test_a_load_past_its_cap_is_refused_naming_it(built, tmp_path, monkeypatch):
    fixture = _copy(built("scheduled"), tmp_path)
    monkeypatch.setattr(olc, "LOAD_TIMEOUT_SECONDS", 1)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders", "select 1 as order_id\n"))
    assert "within the 1s cap" in str(raised.value)


# --- a versioned model ---------------------------------------------------------------


@pytest.fixture(scope="module")
def versioned(built, tmp_path_factory):
    """The versioned fixture with no schedule file, so the plan derives it,
    planned once with the real load; the graph file and the manifest that
    load wrote are kept."""

    fixture = _copy(built("versioned"), tmp_path_factory.mktemp("versioned"))
    fixture.schedule.unlink()
    kept: dict[str, dict] = {}
    real = olc.run_load
    monkeypatch = pytest.MonkeyPatch()

    def keeping(location: Path, scratch: Path, *, timeout: float):
        outcome = real(location, scratch, timeout=timeout)
        graph = location / olc.GRAPH_FILE
        if graph.is_file():
            kept["graph"] = json.loads(graph.read_text("utf-8"))
        manifest = location.parent / "dbt" / "target" / "manifest.json"
        if manifest.is_file():
            kept["manifest"] = manifest.read_text("utf-8")
        return outcome

    try:
        monkeypatch.setattr(olc, "run_load", keeping)
        planned = _plan(fixture, _consumer_edit())
    finally:
        monkeypatch.undo()
    return fixture, planned, kept["graph"], kept["manifest"]


def _consumer_edit() -> PlanEdit:
    return PlanEdit(
        path=f"models/marts/{VERSIONED_CONSUMER}.sql",
        new_content=(
            "select count(*) as customers, 1 as one\n"
            f"from {{{{ ref('{VERSIONED_MODEL}') }}}}\n"
        ),
        kind=EditKind.MODEL_SQL,
    )


def test_with_both_graphs_agreeing_the_versioned_project_is_stored(versioned):
    _fixture, planned, _graph, _manifest = versioned
    assert planned.plan_id
    report = planned.orchestration
    assert report["graph_check"]["status"] == "agree", report["graph_disagreements"]
    assert report["graph_disagreements"] == []
    downstream = [e["model"] for e in report["entries"] if e["trigger"] == "downstream"]
    assert f"{VERSIONED_MODEL}.v2" in downstream


def test_an_edge_planted_to_the_bare_base_name_is_listed_and_refuses(
    versioned, monkeypatch
):
    """The graph the real load wrote, with the consumer's dependency planted
    to the bare base name on the component's side."""

    fixture, _planned, graph, manifest = versioned
    planted = json.loads(json.dumps(graph))
    for asset in planted["assets"]:
        if asset["key"] == VERSIONED_CONSUMER:
            asset["deps"] = [VERSIONED_MODEL]
    planted["assets"].append({"key": VERSIONED_MODEL, "unique_id": None, "deps": []})

    def replay(location: Path, scratch: Path, *, timeout: float):
        (location / olc.GRAPH_FILE).write_text(json.dumps(planted), "utf-8")
        # The manifest the real load wrote, where its parse writes it.
        target = location.parent / "dbt" / "target"
        target.mkdir(parents=True, exist_ok=True)
        (target / "manifest.json").write_text(manifest, "utf-8")
        output = scratch / "load.out"
        output.write_bytes(b"All definitions loaded successfully.\n")
        return olc.LoadOutcome(returncode=0, timed_out=False, output=output)

    monkeypatch.setattr(olc, "run_load", replay)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _consumer_edit())
    message = str(raised.value)
    assert f"the downstream entry for model {VERSIONED_MODEL}.v2" in message
    assert f"{VERSIONED_MODEL}.v2 -> {VERSIONED_CONSUMER}" in message


# --- where no graph file is compared --------------------------------------------------


def test_a_graph_write_that_fails_after_the_load_is_not_checked(
    built, tmp_path, monkeypatch
):
    fixture = _copy(built("scheduled"), tmp_path)
    real = olc.run_load

    def blocked(location: Path, scratch: Path, *, timeout: float):
        # A folder where the component writes its graph: the write fails, and
        # the load goes on (the component tolerates it).
        (location / olc.GRAPH_FILE).mkdir()
        return real(location, scratch, timeout=timeout)

    monkeypatch.setattr(olc, "run_load", blocked)
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert planned.orchestration["load"]["status"] == "loaded"
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "graph_not_written",
    }
    assert "graph_disagreements" not in planned.orchestration


def test_a_plain_dbt_project_component_loads_and_is_not_compared(built, tmp_path):
    fixture = _copy(built("clean"), tmp_path)
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert planned.orchestration["load"]["status"] == "loaded"
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "no_dex_component",
    }


def test_an_ejected_location_loads_and_is_not_compared(built, tmp_path):
    fixture = _copy(built("scheduled"), tmp_path)
    _apply_eject(fixture)
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert planned.orchestration["load"]["status"] == "loaded"
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "ejected",
    }


# --- a project with dbt packages (round 5) ------------------------------------------


def test_a_project_with_its_package_installed_loads_with_no_dbt_deps(built, tmp_path):
    """dagster-dbt runs `dbt deps` at every load where packages are declared,
    and the load's proxies are closed. The copy's component is loaded with
    `install_deps: false`, so the load parses what `dbt_packages/` holds."""

    fixture = _copy(built("packaged"), tmp_path)
    defs = fixture.defs_yaml.read_text("utf-8")
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    report = planned.orchestration
    assert report["load"]["status"] == "loaded"
    assert report["load"]["dbt_deps"] == "not_run"
    assert report["graph_check"]["status"] == "agree", report["graph_disagreements"]
    # Nothing in the real tree changed.
    assert fixture.defs_yaml.read_text("utf-8") == defs


def _install_deps(fixture: OrchestrationFixture, value: object) -> None:
    document = yaml.safe_load(fixture.defs_yaml.read_text("utf-8"))
    document["attributes"]["project"]["install_deps"] = value
    fixture.defs_yaml.write_text(yaml.safe_dump(document, sort_keys=False), "utf-8")


def test_an_install_deps_that_is_not_a_boolean_is_refused_by_the_load(built, tmp_path):
    """The copy turns off only an absent or ``true`` ``install_deps`` (#1844).
    Any other value reaches the load as written, so the load checks what apply
    will write, and refuses it."""

    fixture = _copy(built("packaged"), tmp_path)
    _install_deps(fixture, 42)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    message = str(raised.value)
    assert message.startswith(
        "the code location at demo_project/orchestration does not load as the plan "
        "leaves it: a component file Dagster's check refuses at "
        f"{_relative(fixture, fixture.defs_yaml)}"
    ), message


@pytest.mark.parametrize("value", [True, None], ids=["true", "null"])
def test_an_install_deps_of_true_or_null_is_loaded_with_no_dbt_deps(
    built, tmp_path, value
):
    fixture = _copy(built("packaged"), tmp_path)
    _install_deps(fixture, value)
    defs = fixture.defs_yaml.read_text("utf-8")
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert planned.orchestration["load"]["status"] == "loaded"
    assert planned.orchestration["load"]["dbt_deps"] == "not_run"
    assert fixture.defs_yaml.read_text("utf-8") == defs


def test_the_same_project_with_no_package_installed_is_refused_naming_it(
    built, tmp_path
):
    fixture = _copy(built("packaged"), tmp_path)
    shutil.rmtree(fixture.dbt_dir / "dbt_packages")
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    message = str(raised.value)
    assert "dbt expects 1 declared package(s) and finds 0 installed" in message
    assert "dex transform deps" in message


@pytest.mark.parametrize("install_deps", [None, False])
def test_an_ejected_location_with_packages_loads_with_no_dbt_deps(
    built, tmp_path, install_deps
):
    """#1845: the copy does not rewrite an ejected module, so the eject itself
    writes `install_deps=False` where the component leaves it unset."""

    fixture = _copy(built("packaged"), tmp_path)
    _set_install_deps(fixture, install_deps)
    _apply_eject(fixture)
    planned = _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert planned.orchestration["load"]["status"] == "loaded"


def test_an_ejected_location_that_installs_packages_is_still_refused(built, tmp_path):
    fixture = _copy(built("packaged"), tmp_path)
    _set_install_deps(fixture, True)
    _apply_eject(fixture)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(fixture, _model("stg_orders_extra", "select 1 as order_id\n"))
    assert "install_deps=False" in str(raised.value)


def test_the_load_finds_the_dbt_beside_this_interpreter_first(tmp_path, monkeypatch):
    """#1973: a uv tool install links only `dex` onto PATH, and dagster-dbt finds
    dbt on PATH, so the load puts this interpreter's scripts folder first."""

    import sys

    monkeypatch.setenv("PATH", os.pathsep.join(["/elsewhere/bin", "/usr/bin"]))
    env = olc._environment(tmp_path, tmp_path / "home")
    assert env["PATH"].split(os.pathsep) == [
        str(Path(sys.executable).parent),
        "/elsewhere/bin",
        "/usr/bin",
    ]

    monkeypatch.delenv("PATH")
    env = olc._environment(tmp_path, tmp_path / "home")
    assert env["PATH"] == str(Path(sys.executable).parent)
