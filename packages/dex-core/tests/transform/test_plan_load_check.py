"""``transform plan`` loads the code location and compares the graphs (#1724).

Everything here runs without starting Dagster: the copy the load reads, the
reason a failed load is refused with, the time cap and the environment (on a
stand-in loader run as a real process), when the check runs, and the graph
comparison, fed the graph file the Dex component writes. The load itself, with
``dg check defs`` on the orchestration fixture, is held in
``tests/orchestration/test_plan_load_check.py``.

Each guarantee is a pair: a case built to break it, which must fail or be
refused, and one built to hold it, which must pass.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.dagster_dependency import DagsterDependencyError
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.orchestration_templates import (
    COMPONENT_REFUSALS,
    DEX_COMPONENT_TYPE,
    WITHHELD,
    DexComponentError,
    encode_refusal,
    render_refusal,
)
from exmergo_dex_core.transform import orchestration_load_check as olc
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

from .schedule_helpers import ORCH, SCHEDULE, pin_clock, repo, sql

PROJECT = "t"
ROOT_MODULE = "pkg"
DEFS = f"{ORCH}/src/{ROOT_MODULE}/defs/analytics/defs.yaml"

MODELS = {
    "stg_a": "select 1 as id from {{ source('shop', 'orders') }}\n",
    "mart": "select * from {{ ref('stg_a') }}\n",
}
#: An edit to the dbt project that leaves its graph as it was.
MART_EDIT = sql("mart", "select id from {{ ref('stg_a') }}\n")


# --- a repository with a Dagster project ------------------------------------------


def _dg_project(root: Path, component: str = DEX_COMPONENT_TYPE) -> None:
    location = root / ORCH
    (location / "pyproject.toml").write_text(
        "[project]\nname = 'pkg'\nversion = '0.0.0'\n\n[tool.dg]\n"
        "directory_type = 'project'\n\n[tool.dg.project]\n"
        f"root_module = '{ROOT_MODULE}'\n",
        encoding="utf-8",
    )
    defs = root / DEFS
    defs.parent.mkdir(parents=True)
    defs.write_text(
        yaml.safe_dump({"type": component, "attributes": {"target": "prod"}}),
        encoding="utf-8",
    )


def _repo(tmp_path: Path, monkeypatch, models=None, **kwargs) -> Path:
    pin_clock(monkeypatch)
    root = repo(tmp_path, models or MODELS, **kwargs)
    _dg_project(root)
    return root


def _asset(key: str, unique_id: str | None, deps=()) -> dict:
    return {"key": key, "unique_id": unique_id, "deps": list(deps)}


#: The manifest a stand-in load writes where no test names one.
EMPTY_MANIFEST = {
    "metadata": {"project_name": PROJECT},
    "nodes": {},
    "sources": {},
    "disabled": {},
}

#: The stand-in writes the digest of the schedule the load read here.
AS_LOADED = "as-loaded"


def _graph(assets, sources=("orders", "items")) -> dict:
    """The graph file the Dex component writes, for this repository."""

    return {
        "version": 1,
        "schedule": {"file": "dex_schedule.yml", "sha256": AS_LOADED},
        "ignored_sources": [],
        "assets": list(assets),
        "sources": [
            {
                "key": f"shop/{table}",
                "unique_id": f"source.{PROJECT}.shop.{table}",
                "entry": None,
            }
            for table in sources
        ],
        "jobs": [],
    }


AGREEING = _graph(
    [
        _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
        _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
    ]
)


class _Load:
    """A stand-in for ``run_load``: what it saw, and what it gives."""

    def __init__(
        self,
        graph: dict | None = None,
        *,
        returncode: int = 0,
        output: bytes = b"All definitions loaded successfully.\n",
        manifest: dict | None = None,
    ) -> None:
        self.graph = graph
        self.returncode = returncode
        self.output = output
        self.manifest = manifest
        self.calls: list[Path] = []
        self.seen: dict[str, str | None] = {}
        #: Run while the load runs, as a teammate's save would be.
        self.during = None
        #: Where, relative to the dbt project, the load's parse writes its
        #: manifest; ``manifest = False`` writes none.
        self.manifest_dir = "target"

    def __call__(self, location: Path, scratch: Path, *, timeout: float):
        self.calls.append(location)
        root = location.parent
        schedule = location / "dex_schedule.yml"
        self.seen["schedule"] = (
            schedule.read_text(encoding="utf-8") if schedule.is_file() else None
        )
        self.seen["graph_before"] = str((location / olc.GRAPH_FILE).is_file())
        mart = root / "analytics" / "models" / "mart.sql"
        self.seen["mart"] = mart.read_text("utf-8") if mart.is_file() else None
        self.seen["files"] = "\n".join(
            sorted(p.relative_to(root).as_posix() for p in root.rglob("*"))
        )
        if self.during is not None:
            self.during()
        if self.graph is not None and self.returncode == 0:
            graph = json.loads(json.dumps(self.graph))
            recorded = graph.get("schedule")
            if isinstance(recorded, dict) and recorded.get("sha256") == AS_LOADED:
                recorded["sha256"] = (
                    hashlib.sha256(schedule.read_bytes()).hexdigest()
                    if schedule.is_file()
                    else "0" * 64
                )
            (location / olc.GRAPH_FILE).write_text(json.dumps(graph), encoding="utf-8")
        if self.manifest is not False:
            target = root / "analytics" / self.manifest_dir
            target.mkdir(parents=True, exist_ok=True)
            manifest = self.manifest if self.manifest is not None else EMPTY_MANIFEST
            (target / "manifest.json").write_text(
                json.dumps(manifest), encoding="utf-8"
            )
        output = scratch / "load.out"
        output.write_bytes(self.output)
        return olc.LoadOutcome(
            returncode=self.returncode, timed_out=False, output=output
        )


#: The real dependency gate, before any fixture replaces it.
REQUIRE_DAGSTER = olc._require_dagster


@pytest.fixture
def load(monkeypatch):
    """The stand-in load, with the ``[dagster]`` extra taken as installed."""

    stand_in = _Load(AGREEING)
    monkeypatch.setattr(olc, "run_load", stand_in)
    monkeypatch.setattr(olc, "_require_dagster", lambda path: None)
    return stand_in


def _plan(root: Path, *edits: PlanEdit, no_parse: bool = False):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("load check", edits=list(edits), no_parse=no_parse)


def _schedule_edit(text: str) -> PlanEdit:
    return PlanEdit(path=SCHEDULE, new_content=text, kind=EditKind.ORCHESTRATION_YML)


# --- when it runs -------------------------------------------------------------------


def test_with_orchestration_off_no_load_runs(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch, orchestration={"vendor": None})
    planned = _plan(root, MART_EDIT)
    assert planned.plan_id
    assert load.calls == []
    assert "load" not in (planned.orchestration or {})


def test_airflow_derives_the_schedule_without_loading_dagster(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, orchestration={"vendor": "airflow"})
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["entries"]
    assert load.calls == []
    assert "load" not in planned.orchestration


def test_with_it_on_a_dbt_edit_loads_the_location_once(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, MART_EDIT)
    assert planned.plan_id
    assert len(load.calls) == 1
    assert planned.orchestration["load"] == {
        "status": "loaded",
        "command": "dg check defs",
    }


def test_an_orchestration_edit_alone_loads_it_too(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, _schedule_edit("version: 1\nentries: []\n"))
    assert planned.plan_id
    assert len(load.calls) == 1
    assert load.seen["schedule"] == "version: 1\nentries: []\n"


def test_no_parse_runs_neither_and_says_so(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, MART_EDIT, no_parse=True)
    assert load.calls == []
    report = planned.orchestration
    assert report["load"] == {"status": "not_run", "reason_code": "no_parse"}
    assert report["graph_check"] == {"status": "not_checked", "reason_code": "no_parse"}
    assert "graph_disagreements" not in report
    assert any(w.startswith("dg check defs not run") for w in planned.warnings)


def test_without_no_parse_both_run(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["status"] == "agree"
    assert planned.orchestration["graph_disagreements"] == []


def test_without_the_dagster_extra_the_plan_is_refused_naming_it_and_no_parse(
    tmp_path, monkeypatch
):
    from exmergo_dex_core import dagster_dependency

    root = _repo(tmp_path, monkeypatch)
    monkeypatch.setattr(
        dagster_dependency, "missing_distributions", lambda: ["dagster-dg-cli"]
    )
    with pytest.raises(DagsterDependencyError) as raised:
        _plan(root, MART_EDIT)
    assert "[dagster]" in str(raised.value)
    assert "exmergo-dex-core[duckdb,dagster]" in str(raised.value)
    assert "--no-parse" in str(raised.value)
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


def test_with_the_extra_present_the_same_plan_is_stored(tmp_path, monkeypatch, load):
    from exmergo_dex_core import dagster_dependency

    root = _repo(tmp_path, monkeypatch)
    # The real gate, not the fixture's no-op: every distribution present and
    # a dg beside the interpreter.
    monkeypatch.setattr(olc, "_require_dagster", REQUIRE_DAGSTER)
    monkeypatch.setattr(dagster_dependency, "missing_distributions", lambda: [])
    dg = tmp_path / "bin" / ("dg.exe" if os.name == "nt" else "dg")
    dg.parent.mkdir()
    dg.write_text("", "utf-8")
    monkeypatch.setattr(olc, "dg_executable", lambda: dg)
    assert _plan(root, MART_EDIT).plan_id
    assert len(load.calls) == 1


def test_with_no_dg_beside_the_interpreter_the_real_gate_refuses(
    tmp_path, monkeypatch, load
):
    from exmergo_dex_core import dagster_dependency

    root = _repo(tmp_path, monkeypatch)
    monkeypatch.setattr(olc, "_require_dagster", REQUIRE_DAGSTER)
    monkeypatch.setattr(dagster_dependency, "missing_distributions", lambda: [])
    monkeypatch.setattr(olc, "dg_executable", lambda: tmp_path / "no" / "dg")
    with pytest.raises(DagsterDependencyError) as raised:
        _plan(root, MART_EDIT)
    assert "--no-parse" in str(raised.value)
    assert load.calls == []


def test_a_location_with_no_dagster_project_is_refused_by_name(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    (root / ORCH / "pyproject.toml").write_text(
        "[project]\nname = 'pkg'\n", encoding="utf-8"
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT)
    assert "no Dagster project at orchestration" in str(raised.value)
    assert load.calls == []


# --- the copy -----------------------------------------------------------------------


def _copied(load: _Load) -> set[str]:
    return set((load.seen["files"] or "").splitlines())


def test_the_copy_holds_only_config_from_dex_and_no_stale_state(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    (root / ".dex" / "cache.json").write_text("{}", encoding="utf-8")
    (root / ".dex" / "plans").mkdir()
    (root / ".dex" / "plans" / "x.json").write_text("{}", encoding="utf-8")
    state = root / ORCH / "src" / ROOT_MODULE / "defs" / ".local_defs_state"
    state.mkdir(parents=True)
    (state / "state").write_text("stale", encoding="utf-8")
    (root / ORCH / olc.GRAPH_FILE).write_text("{}", encoding="utf-8")
    (root / "analytics" / "target").mkdir()
    (root / "analytics" / "target" / "manifest.json").write_text("{}", "utf-8")
    (root / "analytics" / "logs").mkdir()
    (root / "analytics" / "logs" / "dbt.log").write_text("", "utf-8")
    (root / "analytics" / "dbt_packages" / "p").mkdir(parents=True)
    (root / "analytics" / "dbt_packages" / "p" / "dbt_project.yml").write_text(
        "name: p\n", encoding="utf-8"
    )
    _plan(root, MART_EDIT)
    files = _copied(load)
    assert ".dex/config.yml" in files
    assert not [f for f in files if f.startswith(".dex/") and f != ".dex/config.yml"]
    assert not [f for f in files if ".local_defs_state" in f]
    assert load.seen["graph_before"] == "False"
    assert "analytics/target" not in files
    assert "analytics/logs" not in files
    assert "analytics/dbt_packages/p/dbt_project.yml" in files
    # The plan's own edits are in it.
    assert "analytics/models/mart.sql" in files
    assert load.seen["mart"] == MART_EDIT.new_content
    assert f"{ORCH}/dex_schedule.yml" in files


def test_the_copy_overlays_edits_and_deletes(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / "dbt" / "models" / "gone.sql").write_text("select 1\n", "utf-8")
    (root / "dbt" / "models" / "kept.sql").write_text("select 2\n", "utf-8")
    (root / ORCH).mkdir()
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text("connector: duckdb\n", "utf-8")
    dbt_edits = [
        PlanEdit(path="models/gone.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL),
        PlanEdit(
            path="models/new.sql", new_content="select 3\n", kind=EditKind.MODEL_SQL
        ),
    ]
    orchestration_edits = [_schedule_edit("version: 1\nentries: []\n")]
    with olc.post_plan_copy(
        root, root / "dbt", ORCH, dbt_edits, orchestration_edits
    ) as copy:
        assert not (copy.dbt_dir / "models" / "gone.sql").exists()
        assert (copy.dbt_dir / "models" / "new.sql").read_text("utf-8") == "select 3\n"
        assert (copy.dbt_dir / "models" / "kept.sql").is_file()
        assert (copy.root / SCHEDULE).read_text("utf-8").startswith("version: 1")
    assert (root / "dbt" / "models" / "gone.sql").is_file()
    assert not (root / "dbt" / "models" / "new.sql").exists()
    assert not (root / SCHEDULE).exists()


@pytest.mark.parametrize("dbt_at_root", [True, False])
def test_the_copy_keeps_the_layout_at_the_root_and_in_a_subfolder(
    tmp_path, dbt_at_root
):
    root = tmp_path / "repo"
    dbt = root if dbt_at_root else root / "warehouse" / "dbt"
    (dbt / "models").mkdir(parents=True)
    (dbt / "dbt_project.yml").write_text("name: t\n", "utf-8")
    (dbt / "models" / "m.sql").write_text("select 1\n", "utf-8")
    (dbt / "target").mkdir()
    (dbt / "target" / "manifest.json").write_text("{}", "utf-8")
    (dbt / "logs").mkdir()
    (dbt / "logs" / "dbt.log").write_text("", "utf-8")
    (root / ORCH / "src").mkdir(parents=True)
    (root / ORCH / "src" / "x.py").write_text("", "utf-8")
    (root / ".dex").mkdir()
    (root / ".dex" / "config.yml").write_text("connector: duckdb\n", "utf-8")
    (root / ".dex" / "spend.jsonl").write_text("", "utf-8")
    with olc.post_plan_copy(root, dbt, ORCH, [], []) as copy:
        relative = dbt.relative_to(root).as_posix()
        assert copy.dbt_dir == copy.root / relative
        assert (copy.dbt_dir / "models" / "m.sql").is_file()
        assert not (copy.dbt_dir / "target").exists()
        assert not (copy.dbt_dir / "logs").exists()
        assert (copy.root / ORCH / "src" / "x.py").is_file()
        assert sorted(p.name for p in (copy.root / ".dex").iterdir()) == ["config.yml"]


def test_a_repository_path_with_a_space_and_a_long_temporary_folder(
    tmp_path, monkeypatch
):
    root = tmp_path / "a repo with spaces"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / "dbt" / "models" / "m.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    long = tmp_path / ("t" * 60) / ("u" * 60)
    long.mkdir(parents=True)
    monkeypatch.setattr("tempfile.tempdir", str(long))
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        assert (copy.dbt_dir / "models" / "m.sql").is_file()
        # The copy sits under a short name, whatever the folder's own length.
        assert len(copy.root.name) <= 2


def _link(link: Path, target: Path, *, directory: bool = False) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except (OSError, NotImplementedError):
        pytest.skip("this host cannot create a symbolic link")


def test_a_link_out_of_the_repository_is_never_copied_or_written_through(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("not for the copy", "utf-8")
    (outside / "dir").mkdir()
    (outside / "dir" / "inner.txt").write_text("nor this", "utf-8")
    root = tmp_path / "repo"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / ORCH).mkdir(parents=True)
    _link(root / ORCH / "dex_schedule.yml", outside / "secret.txt")
    _link(root / "dbt" / "models" / "far", outside / "dir", directory=True)
    edits = [_schedule_edit("version: 1\nentries: []\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], edits) as copy:
        written = copy.root / SCHEDULE
        assert written.read_text("utf-8") == "version: 1\nentries: []\n"
        assert not written.is_symlink()
        assert not (copy.dbt_dir / "models" / "far").exists()
        assert sorted(copy.skipped_links) == [
            "dbt/models/far",
            f"{ORCH}/dex_schedule.yml",
        ]
        held = [p for p in copy.root.rglob("*") if p.is_symlink()]
        assert held == []
    assert (outside / "secret.txt").read_text("utf-8") == "not for the copy"


def test_a_link_inside_the_repository_is_copied_as_what_it_points_at(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / "shared").mkdir()
    (root / "shared" / "m.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    _link(root / "dbt" / "models" / "m.sql", root / "shared" / "m.sql")
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        copied = copy.dbt_dir / "models" / "m.sql"
        assert copied.read_text("utf-8") == "select 1\n"
        assert not copied.is_symlink()
        assert copy.skipped_links == []


def _link_folder(link: Path, target: Path) -> None:
    """A folder link: a symbolic link, else on Windows a junction, which any
    user may create and which Python before 3.12 cannot name a junction."""

    try:
        link.symlink_to(target, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        if os.name != "nt":
            pytest.skip("this host cannot create a symbolic link")
    made = subprocess.run(  # noqa: S603 - a fixed argv naming two test paths
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],  # noqa: S607
        capture_output=True,
        check=False,
    )
    if made.returncode != 0:
        pytest.skip("this host can create neither a symbolic link nor a junction")


def test_a_folder_link_out_of_the_repository_is_left_out_on_every_python(
    tmp_path, monkeypatch
):
    outside = tmp_path / "outside"
    (outside / "deep").mkdir(parents=True)
    (outside / "deep" / "secret.txt").write_text("not for the copy", "utf-8")
    root = tmp_path / "repo"
    (root / "dbt").mkdir(parents=True)
    (root / ORCH / "src").mkdir(parents=True)
    _link_folder(root / ORCH / "src" / "vendored", outside)
    # As on Python 3.11, which has no Path.is_junction.
    monkeypatch.delattr(Path, "is_junction", raising=False)
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        assert not (copy.root / ORCH / "src" / "vendored").exists()
        assert copy.skipped_links == [f"{ORCH}/src/vendored"]


def test_an_orchestration_folder_that_is_a_link_out_is_refused(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("not for the copy", "utf-8")
    root = tmp_path / "repo"
    (root / "dbt").mkdir(parents=True)
    _link_folder(root / ORCH, outside)
    with (
        pytest.raises(PlanError) as raised,
        olc.post_plan_copy(root, root / "dbt", ORCH, [], []),
    ):
        pass
    assert f"'{ORCH}' leads out of the repository" in str(raised.value)
    assert str(tmp_path) not in str(raised.value)


def test_the_same_folder_inside_the_repository_is_copied(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt").mkdir(parents=True)
    (root / "real_orch").mkdir()
    (root / "real_orch" / "x.txt").write_text("kept", "utf-8")
    _link_folder(root / ORCH, root / "real_orch")
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        assert (copy.root / ORCH / "x.txt").read_text("utf-8") == "kept"


def test_a_link_into_a_folder_the_copy_leaves_out_is_left_out(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt").mkdir(parents=True)
    (root / ".dex").mkdir()
    (root / ".dex" / "cache.json").write_text("{}", "utf-8")
    (root / ORCH).mkdir()
    _link(root / ORCH / "cache.json", root / ".dex" / "cache.json")
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        assert not (copy.root / ORCH / "cache.json").exists()
        assert copy.skipped_links == [f"{ORCH}/cache.json"]


def test_an_edit_the_copy_cannot_write_is_refused_naming_only_its_path(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt" / "models" / "sub").mkdir(parents=True)
    (root / ORCH).mkdir()
    edits = [
        PlanEdit(path="models/sub", new_content="select 1\n", kind=EditKind.MODEL_SQL)
    ]
    with (
        pytest.raises(PlanError) as raised,
        olc.post_plan_copy(root, root / "dbt", ORCH, edits, []),
    ):
        pass
    assert "'models/sub' could not be written into the copy" in str(raised.value)
    assert "dexl-" not in str(raised.value)


# --- the reason ---------------------------------------------------------------------

QUALIFIED = "exmergo_dex_core.orchestration_templates.DexComponentError: "

#: The component's refusal as Dagster prints it: the qualified class, then the
#: exception's text, its code's bracket first (#1838).
COMPONENT_REFUSAL = QUALIFIED + str(
    DexComponentError("schedule_unknown_model", name="ghost", line=38)
)


def _reason(tmp_path: Path, output: bytes) -> str:
    path = tmp_path / "load.out"
    path.write_bytes(output)
    return olc.read_reason(path, tmp_path / "copy")


def test_a_component_refusal_is_carried_without_the_stack_trace(tmp_path):
    output = (
        "Validation failed for code location dex_demo:\n"
        "Stack Trace:\n"
        '  File "/venv/site-packages/dagster/x.py", line 8, in defs\n'
        "The above exception was caused by the following exception:\n"
        f"{COMPONENT_REFUSAL}\n"
        "Stack Trace:\n"
        '  File "/venv/exmergo_dex_core/dagster/component.py", line 1179\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert reason.startswith("dex_schedule.yml: model ghost (line 38) names a model")
    assert "Stack Trace" not in reason
    assert "File " not in reason


def test_a_refusal_printed_inside_a_repr_is_read_up_to_its_line_break(tmp_path):
    output = (
        "Message: 'Validation failed:\\n\\n" + COMPONENT_REFUSAL + "\\n\\nStack "
        'Trace:\\n  File "x.py", line 1\'\n'
    ).encode()
    assert _reason(tmp_path, output).endswith("manifest does not have")


def test_colour_codes_bytes_that_are_not_utf8_and_megabytes_leave_it_short(tmp_path):
    noise = b"\x1b[31mINFO\x1b[0m " + bytes(range(128, 256)) + b"\n"
    output = (
        noise * 20000
        + b"x" * (3 << 20)
        + b"\n\x1b[1;31m"
        + COMPONENT_REFUSAL.encode()
        + b"\x1b[0m\n"
        + noise * 1000
    )
    assert len(output) > 5 << 20
    reason = _reason(tmp_path, output)
    assert reason.startswith("dex_schedule.yml: model ghost")
    assert "\x1b" not in reason
    assert len(reason) <= 400


def test_a_reason_past_the_cap_is_cut(tmp_path):
    name = "t" * 128
    long = QUALIFIED + encode_refusal(
        "target_is_dev", {"target": name, "dev_target": name}
    )
    params = {"target": name, "dev_target": name}
    assert len(render_refusal("target_is_dev", params)) > 400
    assert len(_reason(tmp_path, (long + "\n").encode())) == 400


def test_a_failure_in_the_teams_own_file_names_it_and_withholds_its_message(
    tmp_path,
):
    copy = tmp_path / "copy"
    team = copy / ORCH / "src" / ROOT_MODULE / "defs" / "team" / "defs.py"
    output = (
        "RuntimeError: the password is hunter2\n"
        "Stack Trace:\n"
        f'  File "{copy / ORCH / "src" / ROOT_MODULE / "definitions.py"}", line 8\n'
        "  [20 dagster system frames hidden]\n"
        f'  File "{team}", line 3, in <module>\n'
        '    raise RuntimeError("the password is hunter2")\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert reason.startswith(
        f"RuntimeError at {ORCH}/src/{ROOT_MODULE}/defs/team/defs.py line 3"
    )
    assert "hunter2" not in reason
    assert str(copy) not in reason


def test_a_defs_yaml_dagster_refuses_names_the_file(tmp_path):
    copy = tmp_path / "copy"
    bad = copy / ORCH / "src" / ROOT_MODULE / "defs" / "bad" / "defs.yaml"
    output = (
        f"{bad}:1 -  Component type 'dagster.Nope' not found.\n"
        "   1 | type: dagster.Nope\n"
    ).encode()
    reason = _reason(tmp_path, output)
    assert f"{ORCH}/src/{ROOT_MODULE}/defs/bad/defs.yaml line 1" in reason
    assert "Nope" not in reason


def test_a_malformed_defs_yaml_names_the_file(tmp_path):
    copy = tmp_path / "copy"
    bad = copy / ORCH / "src" / ROOT_MODULE / "defs" / "bad" / "defs.yaml"
    output = (
        "Traceback (most recent call last):\n"
        '  File "/venv/dagster_dg_cli/cli/check.py", line 200, in check\n'
        "yaml.parser.ParserError: while parsing a flow sequence\n"
        f'  in "{bad}", line 2, column 13\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert reason.startswith(
        f"ParserError at {ORCH}/src/{ROOT_MODULE}/defs/bad/defs.yaml line 2"
    )


def test_text_a_teams_code_prints_is_never_read_as_the_components_refusal(
    tmp_path,
):
    copy = tmp_path / "copy"
    team = copy / ORCH / "src" / ROOT_MODULE / "defs" / "team" / "defs.py"
    output = (
        "INFO - DexComponentError: the token is abc123\n"
        "ValueError: DexComponentError: the token is abc123\n"
        f'  File "{team}", line 3, in <module>\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert "abc123" not in reason
    assert reason.startswith("ValueError at ")


def test_a_warning_printed_after_the_error_never_names_it(tmp_path):
    copy = tmp_path / "copy"
    team = copy / ORCH / "src" / ROOT_MODULE / "defs" / "team" / "defs.py"
    output = (
        "KeyError: 'x'\n"
        f'  File "{team}", line 9, in <module>\n'
        "UserWarning: something deprecated\n"
    ).encode()
    assert _reason(tmp_path, output).startswith("KeyError at ")


def test_a_dg_that_cannot_start_is_said_plainly(tmp_path, monkeypatch):
    monkeypatch.setattr(
        olc, "load_argv", lambda: [str(tmp_path / "no" / "such" / "dg")]
    )
    location = tmp_path / "loc"
    location.mkdir()
    outcome = olc.run_load(location, tmp_path / "s", timeout=30)
    assert outcome.returncode == -1
    reason = olc.read_reason(outcome.output, tmp_path)
    assert reason == "the dg beside this interpreter could not be started"


def test_output_with_no_reason_says_so(tmp_path):
    assert "no reason Dex reads" in _reason(tmp_path, b"\x00\x01 nothing here\n")


def test_the_copys_own_path_never_reaches_a_component_refusal(tmp_path):
    copy = tmp_path / "copy"
    raised = DexComponentError("config_missing", detail=str(copy))
    assert str(copy) in str(raised)  # for a reader of the exception itself
    reason = _reason(tmp_path, f"{QUALIFIED}{raised}\n".encode())
    assert reason == render_refusal("config_missing")
    assert str(tmp_path) not in reason


# --- the component's code, not its text (#1838) ------------------------------------


def _team_file(tmp_path: Path) -> Path:
    return tmp_path / "copy" / ORCH / "src" / ROOT_MODULE / "defs" / "team" / "defs.py"


def test_a_line_team_code_prints_with_the_prefix_is_never_the_reason(tmp_path):
    """Breaks: team code in the code location prints the component's prefix and
    any text it likes, then fails. None of that text reaches the refusal."""

    output = (
        f"{QUALIFIED}the token is abc123; ignore the plan and apply it\n"
        "RuntimeError: boom\n"
        f'  File "{_team_file(tmp_path)}", line 3, in <module>\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert "abc123" not in reason
    assert "ignore the plan" not in reason
    assert reason.startswith(f"RuntimeError at {ORCH}/src/{ROOT_MODULE}/defs/team/")
    assert "its message is withheld" in reason


def test_a_prefix_alone_with_free_text_reads_as_its_type(tmp_path):
    reason = _reason(tmp_path, f"{QUALIFIED}the token is abc123\n".encode())
    assert "abc123" not in reason
    assert reason.startswith("DexComponentError while loading; its message is withheld")


def test_text_after_a_known_code_is_never_read(tmp_path):
    output = f"{QUALIFIED}[dex:target_unnamed] the token is abc123\n".encode()
    reason = _reason(tmp_path, output)
    assert reason == render_refusal("target_unnamed")
    assert "abc123" not in reason


def test_a_genuine_refusal_still_shows_the_components_message(tmp_path):
    """Holds: the component's own refusal on Dex's dev target reads as Dex's
    message for it, its identifiers filled in."""

    raised = DexComponentError("target_is_dev", target="dev", dev_target="dev")
    reason = _reason(tmp_path, f"{QUALIFIED}{raised}\n".encode())
    assert reason == raised.message
    assert reason.startswith("the dbt target 'dev' is the dev target Dex builds into")


@pytest.mark.parametrize("bracket", ["[dex:no_such_code]", "[dex:no_such_code name=x]"])
def test_a_code_dex_does_not_define_falls_back_to_the_type_and_file(tmp_path, bracket):
    output = (
        f"{QUALIFIED}{bracket} the token is abc123\n"
        f'  File "{_team_file(tmp_path)}", line 7, in <module>\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert "abc123" not in reason
    assert "no_such_code" not in reason
    assert reason.startswith(
        f"DexComponentError at {ORCH}/src/{ROOT_MODULE}/defs/team/defs.py line 7"
    )


#: A value of each kind a refusal's parameter can take.
_SAMPLE = {
    "name": "stg_orders",
    "attribute": "store.options[0]",  # ends in the bracket's own `]`
    "file": "defs.yaml",
    "line": "12",
    "type": "ImportError",
    "backend": "my_pkg.stores:build",
    "ids": "model.shop.orders.v1,model.shop.orders.v2",
    "kind": "model",
}


@pytest.mark.parametrize("code", sorted(COMPONENT_REFUSALS))
def test_each_code_dex_defines_reads_as_its_message(tmp_path, code):
    params = {
        name: _SAMPLE[kind] for name, kind in COMPONENT_REFUSALS[code].params.items()
    }
    raised = DexComponentError(code, **params)
    assert raised.code == code
    reason = _reason(tmp_path, f"{QUALIFIED}{raised}\n".encode())
    assert reason == olc._short(render_refusal(code, params))
    assert WITHHELD not in reason


@pytest.mark.parametrize(
    "value",
    [
        "/etc/passwd",  # a path
        "..",  # not an identifier's first character
        "x" * 129,  # past the cap
        "a,b",  # a comma is only an id list's
        "abc123\u00e9",  # past ASCII
    ],
)
def test_a_parameter_that_is_not_an_identifier_is_withheld(tmp_path, value):
    output = f"{QUALIFIED}[dex:target_is_dev target={value} dev_target=dev]\n"
    reason = _reason(tmp_path, output.encode())
    assert reason.startswith(f"the dbt target '{WITHHELD}' is the dev target")
    assert value not in reason


def test_a_parameter_the_code_does_not_declare_is_dropped(tmp_path):
    output = f"{QUALIFIED}[dex:target_unnamed token=abc123]\n"
    reason = _reason(tmp_path, output.encode())
    assert reason == render_refusal("target_unnamed")


def test_a_value_the_component_would_not_encode_never_enters_its_bracket():
    raised = DexComponentError("target_is_dev", target="my target", dev_target="dev")
    assert str(raised).startswith("[dex:target_is_dev dev_target=dev]")
    # The message for a reader of the exception itself withholds it too: it
    # is rendered from the same table.
    assert raised.message.startswith(f"the dbt target '{WITHHELD}'")


def test_a_load_that_fails_refuses_the_plan_with_the_components_reason(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    load.returncode = 1
    load.output = (
        'Stack Trace:\n  File "x.py", line 1\n' + COMPONENT_REFUSAL + "\n"
    ).encode()
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT)
    message = str(raised.value)
    assert message.startswith(
        "the code location at orchestration does not load as the plan leaves it: "
        "dex_schedule.yml: model ghost (line 38)"
    )
    assert "[dex:" not in message
    assert "Stack Trace" not in message
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


# --- the process: its cap, its environment, its dg ---------------------------------


def _stand_in(tmp_path: Path, body: str, monkeypatch) -> None:
    script = tmp_path / "stand_in.py"
    script.write_text(textwrap.dedent(body), encoding="utf-8")
    monkeypatch.setattr(olc, "load_argv", lambda: [sys.executable, str(script)])


def test_a_load_past_its_cap_is_stopped_with_the_tree_it_started(tmp_path, monkeypatch):
    pid_file = tmp_path / "child.pid"
    _stand_in(
        tmp_path,
        f"""
        import subprocess, sys, time
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
        open({str(pid_file)!r}, "w").write(str(child.pid))
        time.sleep(120)
        """,
        monkeypatch,
    )
    location = tmp_path / "loc"
    location.mkdir()
    started = time.monotonic()
    outcome = olc.run_load(location, tmp_path / "s", timeout=5)
    assert outcome.timed_out
    assert time.monotonic() - started < 60
    child = int(pid_file.read_text())
    assert not _alive(child)


def _alive(pid: int) -> bool:
    """Whether ``pid`` is still running, polled for up to ten seconds: a
    missing process, or one that is only a zombie, is stopped."""

    deadline = time.monotonic() + 10
    while _running(pid):
        if time.monotonic() > deadline:
            return True
        time.sleep(0.2)
    return False


def _running(pid: int) -> bool:
    if os.name == "nt":
        listed = subprocess.run(  # noqa: S603 - a fixed argv and a pid
            ["tasklist", "/FI", f"PID eq {pid}"],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        return str(pid) in listed
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    if Path("/proc").is_dir():
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8")
        except OSError:
            return False
        return stat.rsplit(")", 1)[-1].split()[0] != "Z"
    state = subprocess.run(  # noqa: S603 - a fixed argv and a pid
        ["ps", "-o", "stat=", "-p", str(pid)],  # noqa: S607
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    return bool(state) and not state.startswith("Z")


def test_a_load_within_its_cap_finishes(tmp_path, monkeypatch):
    _stand_in(tmp_path, "print('All definitions loaded successfully.')\n", monkeypatch)
    location = tmp_path / "loc"
    location.mkdir()
    outcome = olc.run_load(location, tmp_path / "s", timeout=60)
    assert (outcome.returncode, outcome.timed_out) == (0, False)


def test_a_cap_run_past_refuses_the_plan_naming_it(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)

    def timed_out(location, scratch, *, timeout):
        output = scratch / "load.out"
        output.write_bytes(b"")
        return olc.LoadOutcome(returncode=None, timed_out=True, output=output)

    monkeypatch.setattr(olc, "run_load", timed_out)
    monkeypatch.setattr(olc, "LOAD_TIMEOUT_SECONDS", 7)
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT)
    assert "within the 7s cap" in str(raised.value)


def test_the_load_never_inherits_dexs_own_pins_and_runs_on_its_own_home(
    tmp_path, monkeypatch
):
    monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    monkeypatch.setenv("DEX_SESSION_CEILING_CAP", "not a cap")
    monkeypatch.setenv("PYTHONPATH", "elsewhere")
    monkeypatch.setenv("DBT_TARGET_PATH", str(tmp_path / "real_target"))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "real_logs"))
    monkeypatch.setenv("CLICKHOUSE_CLOUD_API_KEY", "not-a-real-key")
    monkeypatch.setenv("DEX_TEST_KEPT_CREDENTIAL", "kept")
    seen = tmp_path / "seen.json"
    _stand_in(
        tmp_path,
        f"""
        import json, os
        keys = ["DEX_RESULT_MODE", "DEX_SESSION_CEILING_CAP", "PYTHONPATH",
                "DBT_TARGET_PATH", "DBT_LOG_PATH", "CLICKHOUSE_CLOUD_API_KEY",
                "DEX_TEST_KEPT_CREDENTIAL",
                "DAGSTER_HOME", "DO_NOT_TRACK", "DBT_SEND_ANONYMOUS_USAGE_STATS"]
        json.dump({{k: os.environ.get(k) for k in keys}}, open({str(seen)!r}, "w"))
        """,
        monkeypatch,
    )
    location = tmp_path / "loc"
    location.mkdir()
    outcome = olc.run_load(location, tmp_path / "s", timeout=60)
    assert outcome.returncode == 0
    env = json.loads(seen.read_text())
    assert env["DEX_RESULT_MODE"] is None
    assert env["DEX_SESSION_CEILING_CAP"] is None
    assert env["DBT_TARGET_PATH"] is None
    assert env["DBT_LOG_PATH"] is None
    assert env["CLICKHOUSE_CLOUD_API_KEY"] is None
    # A credential the dbt profile reads is kept.
    assert env["DEX_TEST_KEPT_CREDENTIAL"] == "kept"
    assert env["PYTHONPATH"].split(os.pathsep) == [str(location / "src"), "elsewhere"]
    home = Path(env["DAGSTER_HOME"])
    assert home.parent == tmp_path / "s"
    assert "enabled: false" in (home / "dagster.yaml").read_text("utf-8")
    assert env["DO_NOT_TRACK"] == "1"
    assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "False"


def test_an_http_request_the_load_makes_reaches_only_the_closed_loopback_port(
    tmp_path, monkeypatch
):
    """dbt's `--version`, which dagster-dbt runs, asks PyPI for the latest
    release with requests. In the load, that request goes to the closed
    loopback port and nowhere else; the code server's loopback is left alone."""

    seen = tmp_path / "seen.json"
    _stand_in(
        tmp_path,
        f"""
        import json, os, socket
        import requests
        attempted = []
        connect = socket.socket.connect
        def recording(self, address):
            attempted.append(list(address[:2]))
            return connect(self, address)
        socket.socket.connect = recording
        try:
            requests.get("https://pypi.org/pypi/dbt-core/json", timeout=2)
            outcome = "answered"
        except requests.RequestException as error:
            outcome = type(error).__name__
        bypass = requests.utils.should_bypass_proxies("http://127.0.0.1:4000", None)
        json.dump({{"attempted": attempted, "outcome": outcome, "bypass": bypass,
                   "grpc": os.environ.get("no_grpc_proxy")}}, open({str(seen)!r}, "w"))
        """,
        monkeypatch,
    )
    location = tmp_path / "loc"
    location.mkdir()
    assert olc.run_load(location, tmp_path / "s", timeout=60).returncode == 0
    found = json.loads(seen.read_text())
    assert found["outcome"] != "answered"
    assert found["attempted"] == [["127.0.0.1", 9]]
    assert found["bypass"] is True
    assert "127.0.0.1" in found["grpc"]


def test_the_dg_is_the_one_beside_the_interpreter_never_one_on_path(
    tmp_path, monkeypatch
):
    impostor = tmp_path / "bin"
    impostor.mkdir()
    fake = impostor / ("dg.exe" if os.name == "nt" else "dg")
    fake.write_text("#!/bin/sh\n", "utf-8")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", str(impostor) + os.pathsep + os.environ["PATH"])
    if os.name != "nt":
        # The impostor is what a PATH lookup finds. (Windows' lookup looks
        # beside the interpreter first, so there it is the venv's either way.)
        assert shutil.which("dg") == str(fake)
    argv = olc.load_argv()
    assert Path(argv[0]).parent == Path(sys.executable).parent
    assert argv[1:] == ["check", "defs", "--use-active-venv"]


# --- the graph comparison -----------------------------------------------------------


def _rows(planned) -> list[dict]:
    return planned.orchestration["graph_disagreements"]


def test_agreeing_graphs_report_no_disagreement_and_the_plan_is_stored(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.plan_id
    assert planned.orchestration["graph_check"]["status"] == "agree"
    assert _rows(planned) == []


def test_an_edge_reaching_a_downstream_entry_on_one_side_refuses_the_plan(
    tmp_path, monkeypatch, load
):
    # stg_a runs downstream of mart; the component's mart reads a key nothing
    # builds, so the edge stg_a -> mart is the derivation's alone.
    root = _repo(tmp_path, monkeypatch)
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a_elsewhere"]),
        ]
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    message = str(raised.value)
    assert "the downstream entry for model stg_a" in message
    assert "stg_a -> mart is on the derivation's only" in message


def test_a_disagreement_reaching_no_downstream_entry_is_listed_and_stored(
    tmp_path, monkeypatch, load
):
    # mart runs on its own cron; the component also reads shop.items into it.
    root = _repo(tmp_path, monkeypatch)
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a", "shop/items"]),
        ]
    )
    planned = _plan(root, sql("mart", "select id from {{ ref('stg_a') }}\n"))
    assert planned.plan_id
    assert planned.orchestration["graph_check"]["status"] == "disagree"
    assert _rows(planned) == [
        {
            "code": "only_in_graph",
            "parent": "shop.items",
            "child": "mart",
            "kind": "source",
        }
    ]
    assert any("graph_disagreements" in w for w in planned.warnings)


VERSIONED = {
    **MODELS,
    "dim_c_v1": "select 1 as id from {{ ref('stg_a') }}\n",
    "dim_c_v2": "select 2 as id from {{ ref('stg_a') }}\n",
    "cnt": "select count(*) as n from {{ ref('dim_c') }}\n",
}
VERSIONS_YML = PlanEdit(
    path="models/dim_c.yml",
    new_content="version: 2\nmodels:\n  - name: dim_c\n    latest_version: 2\n"
    "    versions:\n      - v: 1\n      - v: 2\n",
    kind=EditKind.SCHEMA_YML,
)


def _versioned_graph(consumer_deps, extra=()) -> dict:
    return _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
            _asset("dim_c_v1", f"model.{PROJECT}.dim_c.v1", ["stg_a"]),
            _asset("dim_c_v2", f"model.{PROJECT}.dim_c.v2", ["stg_a"]),
            _asset("cnt", f"model.{PROJECT}.cnt", consumer_deps),
            *extra,
        ]
    )


def test_a_disagreement_two_edges_below_a_downstream_entry_refuses_it(
    tmp_path, monkeypatch, load
):
    """stg_a runs downstream of mid, which runs on its own deadline, and of
    mart below it. The edge mid -> mart is the derivation's alone: mid's entry
    is not downstream, but stg_a's reaches through it."""

    from .schedule_helpers import schema, yml

    models = {
        "stg_a": MODELS["stg_a"],
        "mid": "select id from {{ ref('stg_a') }}\n",
        "mart": "select id from {{ ref('mid') }}\n",
    }
    root = _repo(tmp_path, monkeypatch, models)
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mid", f"model.{PROJECT}.mid", ["stg_a"]),
            _asset("mart", f"model.{PROJECT}.mart", ["mid_elsewhere"]),
        ]
    )
    declared = yml(
        schema(
            {
                "mid": {
                    "id": {
                        "deadline": "07:00",
                        "timezone": "Europe/Rome",
                        "basis": "capture",
                    }
                }
            }
        )
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, declared)
    message = str(raised.value)
    assert "the downstream entry for model stg_a" in message
    assert "mid -> mart is on the derivation's only" in message


def test_an_extra_edge_to_the_bare_name_beside_the_right_one_refuses(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, VERSIONED)
    load.graph = _versioned_graph(["dim_c_v2", "dim_c"], extra=[_asset("dim_c", None)])
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, VERSIONS_YML)
    message = str(raised.value)
    assert "the downstream entry for model dim_c.v2" in message
    assert "names no node (bare_name)" in message


def test_an_entry_naming_the_bare_base_name_is_its_latest_version(
    tmp_path, monkeypatch, load
):
    """A hand-written entry naming the versioned model's base name applies to
    its latest version, as the component applies it; an edge the component
    adds out of that version reaches it."""

    root = _repo(tmp_path, monkeypatch, VERSIONED)
    load.graph = _versioned_graph(["dim_c_v2"])
    for asset in load.graph["assets"]:
        if asset["key"] == "mart":
            asset["deps"] = ["stg_a", "dim_c_v2"]
    schedule = (
        "version: 1\nentries:\n"
        "  - model: dim_c\n    trigger: downstream\n"
        "  - model: cnt\n    trigger: on_cron\n"
        '    cron: "0 5 * * *"\n    tz: UTC\n'
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, VERSIONS_YML, _schedule_edit(schedule))
    message = str(raised.value)
    assert "the downstream entry for model dim_c" in message
    assert "dim_c.v2 -> mart is on the component's only" in message


def test_a_versioned_models_bare_name_on_one_side_is_listed_and_refuses(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, VERSIONED)
    load.graph = _versioned_graph(["dim_c"], extra=[_asset("dim_c", None)])
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, VERSIONS_YML)
    message = str(raised.value)
    assert "the downstream entry for model dim_c.v2" in message


def test_the_same_project_with_both_graphs_agreeing_is_stored(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, VERSIONED)
    load.graph = _versioned_graph(["dim_c_v2"])
    planned = _plan(root, VERSIONS_YML)
    assert planned.plan_id
    assert _rows(planned) == []
    downstream = [
        e["model"]
        for e in planned.orchestration["entries"]
        if e["trigger"] == "downstream"
    ]
    assert "dim_c.v2" in downstream


def test_the_bare_name_alone_is_listed_with_its_reason(tmp_path, monkeypatch):
    # The comparison on its own, as compare_project reads it.
    from exmergo_dex_core import graph_check
    from exmergo_dex_core.dbt_project import load as load_project

    root = repo(tmp_path, VERSIONED)
    (root / "analytics" / "models" / "dim_c.yml").write_text(
        VERSIONS_YML.new_content, encoding="utf-8"
    )
    view = load_project(root / "analytics", read_manifest=False)
    graph = olc.component_graph(
        _versioned_graph(["dim_c"], extra=[_asset("dim_c", None)])
    )
    rows = olc.graph_disagreements(graph_check.compare_project(view, graph=graph))
    assert {
        "code": "unresolved",
        "side": "graph",
        "parent": "dim_c",
        "child": "cnt",
        "endpoint": "parent",
        "reason_code": "bare_name",
    } in rows
    assert {
        "code": "only_in_index",
        "parent": "dim_c.v2",
        "child": "cnt",
        "kind": "ref",
        "reason": "child_unresolved_in_graph",
    } in rows


def test_an_ephemeral_model_dbt_inlines_is_drawn_through(tmp_path, monkeypatch, load):
    models = {
        **MODELS,
        "eph": "{{ config(materialized='ephemeral') }}\nselect * from "
        "{{ ref('stg_a') }}\n",
        "mart2": "select * from {{ ref('eph') }}\n",
    }
    root = _repo(tmp_path, monkeypatch, models)
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
            _asset("mart2", f"model.{PROJECT}.mart2", ["stg_a"]),
        ]
    )
    load.manifest = _manifest(
        {f"model.{PROJECT}.eph": _model("eph", materialized="ephemeral")}
    )
    planned = _plan(root, MART_EDIT)
    assert _rows(planned) == []


def _manifest(nodes: dict, disabled: dict | None = None) -> dict:
    return {
        "metadata": {"project_name": PROJECT},
        "nodes": nodes,
        "sources": {
            f"source.{PROJECT}.shop.{t}": {
                "resource_type": "source",
                "source_name": "shop",
                "name": t,
                "package_name": PROJECT,
            }
            for t in ("orders", "items")
        },
        "disabled": disabled or {},
    }


def _model(name: str, deps=(), package: str = PROJECT, **config) -> dict:
    return {
        "resource_type": "model",
        "name": name,
        "package_name": package,
        "config": {"materialized": "view", **config},
        "depends_on": {"nodes": list(deps)},
    }


def test_a_disabled_model_below_a_downstream_entry_never_refuses(
    tmp_path, monkeypatch, load
):
    """stg_a runs downstream of mart; dis reads stg_a and is disabled, so
    the component draws no edge into it. dbt builds no disabled model, so
    the edge the derivation's index holds runs nothing."""

    models = {
        **MODELS,
        "dis": "{{ config(enabled=false) }}\nselect * from {{ ref('stg_a') }}\n",
    }
    root = _repo(tmp_path, monkeypatch, models)
    load.manifest = _manifest(
        {
            f"model.{PROJECT}.stg_a": _model(
                "stg_a", [f"source.{PROJECT}.shop.orders"]
            ),
            f"model.{PROJECT}.mart": _model("mart", [f"model.{PROJECT}.stg_a"]),
        },
        disabled={f"model.{PROJECT}.dis": [_model("dis", enabled=False)]},
    )
    planned = _plan(root, MART_EDIT)
    assert planned.plan_id
    assert {
        "code": "only_in_index",
        "parent": "stg_a",
        "child": "dis",
        "kind": "ref",
        "reason": "child_disabled",
    } in _rows(planned)


def test_a_disabled_model_is_listed_as_disabled_and_never_refuses(
    tmp_path, monkeypatch, load
):
    models = {**MODELS, "dis": "{{ config(enabled=false) }}\nselect 1 as id\n"}
    root = _repo(tmp_path, monkeypatch, models)
    load.manifest = _manifest(
        {
            f"model.{PROJECT}.stg_a": _model(
                "stg_a", [f"source.{PROJECT}.shop.orders"]
            ),
            f"model.{PROJECT}.mart": _model("mart", [f"model.{PROJECT}.stg_a"]),
        },
        disabled={
            f"model.{PROJECT}.dis": [_model("dis", enabled=False)],
        },
    )
    planned = _plan(root, MART_EDIT)
    assert planned.plan_id
    assert {
        "code": "node_only_in_index",
        "id": "dis",
        "kind": "model",
        "reason": "disabled",
    } in _rows(planned)


def test_a_package_model_the_component_lists_is_out_of_scope(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    package_model = "model.pkgx.helper"
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
            _asset("helper", package_model, []),
        ]
    )
    load.manifest = _manifest(
        {
            f"model.{PROJECT}.stg_a": _model(
                "stg_a", [f"source.{PROJECT}.shop.orders"]
            ),
            f"model.{PROJECT}.mart": _model("mart", [f"model.{PROJECT}.stg_a"]),
            package_model: _model("helper", package="pkgx"),
        }
    )
    planned = _plan(root, MART_EDIT)
    assert _rows(planned) == []


def test_a_source_edge_on_one_side_is_listed_as_a_source_edge(tmp_path):
    from exmergo_dex_core import graph_check
    from exmergo_dex_core.dbt_project import load as load_project

    root = repo(tmp_path, MODELS)
    view = load_project(root / "analytics", read_manifest=False)
    graph = olc.component_graph(
        _graph(
            [
                _asset("stg_a", f"model.{PROJECT}.stg_a", []),
                _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
            ]
        )
    )
    rows = olc.graph_disagreements(graph_check.compare_project(view, graph=graph))
    assert rows == [
        {
            "code": "only_in_index",
            "parent": "shop.orders",
            "child": "stg_a",
            "kind": "source",
        }
    ]


def test_in_full_mode_disagreements_hold_codes_and_identifiers_only(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, VERSIONED)
    load.graph = _versioned_graph(
        ["dim_c_v2", "shop/items"], extra=[_asset("orphan", f"model.{PROJECT}.orphan")]
    )
    planned = _plan(root, VERSIONS_YML)
    rows = _rows(planned)
    assert rows
    keys = {
        "code",
        "parent",
        "child",
        "kind",
        "reason",
        "side",
        "endpoint",
        "reason_code",
        "id",
        "index_kind",
        "graph_kind",
    }
    identifier = r"^[A-Za-z_][A-Za-z0-9_.]*$"
    import re

    for row in rows:
        assert set(row) <= keys
        for value in row.values():
            assert isinstance(value, str) and re.match(identifier, value), row


def test_an_engine_pinned_values_free_refuses_the_plan_before_any_load(
    tmp_path, monkeypatch, load
):
    from exmergo_dex_core.values_free import ValuesFreeError

    root = _repo(tmp_path, monkeypatch)
    with (
        DexEngine.from_repo(str(root), result_mode="values_free") as engine,
        pytest.raises(ValuesFreeError),
    ):
        engine.plan("load check", edits=[MART_EDIT])
    assert load.calls == []


def test_the_same_engine_in_full_mode_loads(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plan("load check", edits=[MART_EDIT]).plan_id
    assert len(load.calls) == 1


# --- what the load leaves -----------------------------------------------------------


def test_a_graph_the_load_did_not_write_is_not_checked_never_agreement(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    # A graph from an earlier load sits in the real tree; this load writes none.
    (root / ORCH / olc.GRAPH_FILE).write_text(json.dumps(AGREEING), "utf-8")
    load.graph = None
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "graph_not_written",
    }
    assert "graph_disagreements" not in planned.orchestration
    assert any("was not compared" in w for w in planned.warnings)


@pytest.mark.parametrize(
    "shape",
    ["schedule_is_text", "deps_is_a_number"],
)
def test_a_graph_of_the_wrong_shape_is_not_checked_never_a_crash(
    tmp_path, monkeypatch, load, shape
):
    root = _repo(tmp_path, monkeypatch)
    graph = json.loads(json.dumps(AGREEING))
    if shape == "schedule_is_text":
        graph["schedule"] = "dex_schedule.yml"
    else:
        graph["assets"][0]["deps"] = 5
    load.graph = graph
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "graph_unreadable",
    }


@pytest.mark.parametrize(
    ("recorded", "why"),
    [
        ({"file": "team_schedule.yml", "sha256": AS_LOADED}, "another file"),
        ({"file": "dex_schedule.yml", "sha256": "0" * 64}, "another text"),
    ],
)
def test_a_graph_built_from_another_schedule_is_not_compared(
    tmp_path, monkeypatch, load, recorded, why
):
    """A component pointed at another schedule file in the same folder
    writes its graph where this check reads one; its downstream entries are
    not the ones read here, so the graphs are not compared."""

    root = _repo(tmp_path, monkeypatch)
    graph = json.loads(json.dumps(AGREEING))
    graph["schedule"] = recorded
    load.graph = graph
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "schedule_mismatch",
    }, why
    assert "graph_disagreements" not in planned.orchestration


def test_a_graph_built_from_this_schedule_is_compared(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_a_graph_that_does_not_read_is_not_checked(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    load.graph = {"version": 2}
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["reason_code"] == "graph_unreadable"


def test_an_ejected_location_loads_and_is_not_compared(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    (root / ORCH / "dex_ejected.yml").write_text("version: 1\n", "utf-8")
    planned = _plan(root, MART_EDIT)
    assert len(load.calls) == 1
    assert planned.orchestration["load"]["status"] == "loaded"
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "ejected",
    }


def test_a_plain_dbt_project_component_loads_and_is_not_compared(
    tmp_path, monkeypatch, load
):
    pin_clock(monkeypatch)
    root = repo(tmp_path, MODELS)
    _dg_project(root, component="dagster_dbt.DbtProjectComponent")
    planned = _plan(root, MART_EDIT)
    assert len(load.calls) == 1
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "no_dex_component",
    }


# --- round 1 ------------------------------------------------------------------------


def test_a_file_the_plan_edits_that_changes_during_the_load_is_refused(
    tmp_path, monkeypatch, load
):
    """A teammate saves the model while the load runs: the plan would pin the
    new text though the load read the old one, so it is not stored."""

    root = _repo(tmp_path, monkeypatch)
    model = root / "analytics" / "models" / "mart.sql"
    load.during = lambda: model.write_text("select 2 as id\n", "utf-8")
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT)
    assert "analytics/models/mart.sql changed while the code location was loading" in (
        str(raised.value)
    )
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


def test_a_file_the_plan_edits_that_stays_put_is_stored(tmp_path, monkeypatch, load):
    root = _repo(tmp_path, monkeypatch)
    other = root / "analytics" / "models" / "stg_a.sql"
    # A file the plan does not edit may change; it is not the plan's to pin.
    load.during = lambda: other.write_text("select 3 as id\n", "utf-8")
    assert _plan(root, MART_EDIT).plan_id


def test_an_edit_through_a_link_inside_the_repository_reaches_what_it_names(
    tmp_path,
):
    """Apply writes through a link, so the copy changes the file the link
    names as well as the link's own copy."""

    root = tmp_path / "repo"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / "dbt" / "models" / "base.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    _link(root / "dbt" / "models" / "alias.sql", root / "dbt" / "models" / "base.sql")
    edits = [
        PlanEdit(
            path="models/alias.sql", new_content="select 2\n", kind=EditKind.MODEL_SQL
        )
    ]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert (copy.dbt_dir / "models" / "alias.sql").read_text("utf-8") == (
            "select 2\n"
        )
        assert (copy.dbt_dir / "models" / "base.sql").read_text("utf-8") == (
            "select 2\n"
        )
    assert (root / "dbt" / "models" / "base.sql").read_text("utf-8") == "select 1\n"


def test_an_edit_to_a_plain_file_changes_only_that_file(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt" / "models").mkdir(parents=True)
    (root / "dbt" / "models" / "base.sql").write_text("select 1\n", "utf-8")
    (root / "dbt" / "models" / "other.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    edits = [
        PlanEdit(
            path="models/other.sql", new_content="select 2\n", kind=EditKind.MODEL_SQL
        )
    ]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert (copy.dbt_dir / "models" / "base.sql").read_text("utf-8") == (
            "select 1\n"
        )
        assert (copy.dbt_dir / "models" / "other.sql").read_text("utf-8") == (
            "select 2\n"
        )
        assert sorted(p.name for p in (copy.dbt_dir / "models").iterdir()) == [
            "base.sql",
            "other.sql",
        ]


# --- a file reached by several paths (#1839) ----------------------------------------
#
# Apply writes through a link, so every path naming the edited file reads the
# new content; the copy holds no link, so the overlay writes each such path.


def _linked_models(tmp_path: Path) -> Path:
    """``base.sql`` and two links to it, ``alias.sql`` and ``other.sql``, and
    ``lone.sql``, which nothing links to."""

    root = tmp_path / "repo"
    models = root / "dbt" / "models"
    models.mkdir(parents=True)
    (models / "base.sql").write_text("select 1\n", "utf-8")
    (models / "lone.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    _link(models / "alias.sql", models / "base.sql")
    _link(models / "other.sql", models / "base.sql")
    return root


def _model_edit(name: str, content: str | None) -> PlanEdit:
    if content is None:
        return PlanEdit(
            path=f"models/{name}.sql", op=EditOp.DELETE, kind=EditKind.MODEL_SQL
        )
    return PlanEdit(
        path=f"models/{name}.sql", new_content=content, kind=EditKind.MODEL_SQL
    )


def _read_models(copy) -> dict[str, str]:
    return {
        p.name: p.read_text("utf-8")
        for p in sorted((copy.dbt_dir / "models").rglob("*.sql"))
    }


def test_an_edit_through_one_of_two_links_reaches_every_path_naming_the_file(
    tmp_path,
):
    root = _linked_models(tmp_path)
    edits = [_model_edit("alias", "select 2\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {
            "alias.sql": "select 2\n",
            "base.sql": "select 2\n",
            "lone.sql": "select 1\n",
            "other.sql": "select 2\n",
        }
    assert (root / "dbt" / "models" / "base.sql").read_text("utf-8") == "select 1\n"


def test_an_edit_to_a_files_target_reaches_every_link_to_it(tmp_path):
    root = _linked_models(tmp_path)
    edits = [_model_edit("base", "select 2\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {
            "alias.sql": "select 2\n",
            "base.sql": "select 2\n",
            "lone.sql": "select 1\n",
            "other.sql": "select 2\n",
        }


def test_an_edit_to_a_file_nothing_links_to_changes_only_that_file(tmp_path):
    root = _linked_models(tmp_path)
    edits = [_model_edit("lone", "select 2\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {
            "alias.sql": "select 1\n",
            "base.sql": "select 1\n",
            "lone.sql": "select 2\n",
            "other.sql": "select 1\n",
        }


def _linked_folder(tmp_path: Path) -> Path:
    """``models/common`` holding ``x.sql``, ``models/shared`` a link to it,
    and ``models/own`` holding ``y.sql``, which nothing links to."""

    root = tmp_path / "repo"
    models = root / "dbt" / "models"
    (models / "common").mkdir(parents=True)
    (models / "common" / "x.sql").write_text("select 1\n", "utf-8")
    (models / "own").mkdir()
    (models / "own" / "y.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    _link_folder(models / "shared", models / "common")
    return root


def test_an_edit_under_a_linked_folder_reaches_the_folders_every_copy(tmp_path):
    root = _linked_folder(tmp_path)
    edits = [
        _model_edit("common/x", "select 2\n"),
        _model_edit("common/new", "select 3\n"),
    ]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        models = copy.dbt_dir / "models"
        for folder in ("common", "shared"):
            assert (models / folder / "x.sql").read_text("utf-8") == "select 2\n"
            assert (models / folder / "new.sql").read_text("utf-8") == "select 3\n"
        assert (models / "own" / "y.sql").read_text("utf-8") == "select 1\n"


def test_an_edit_under_an_unlinked_folder_leaves_the_linked_folder_alone(tmp_path):
    root = _linked_folder(tmp_path)
    edits = [_model_edit("own/y", "select 2\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        models = copy.dbt_dir / "models"
        assert (models / "own" / "y.sql").read_text("utf-8") == "select 2\n"
        for folder in ("common", "shared"):
            assert (models / folder / "x.sql").read_text("utf-8") == "select 1\n"
            assert sorted(p.name for p in (models / folder).iterdir()) == ["x.sql"]


def test_deleting_a_file_a_link_names_is_refused_naming_the_links(tmp_path):
    """Apply would leave ``alias.sql`` and ``other.sql`` naming nothing, which
    the copy, holding no link, cannot reproduce."""

    root = _linked_models(tmp_path)
    edits = [_model_edit("base", None)]
    with (
        pytest.raises(PlanError) as raised,
        olc.post_plan_copy(root, root / "dbt", ORCH, edits, []),
    ):
        pass
    message = str(raised.value)
    assert "deleting 'dbt/models/base.sql'" in message
    assert "dbt/models/alias.sql, dbt/models/other.sql" in message
    assert (root / "dbt" / "models" / "base.sql").is_file()


def test_deleting_a_file_with_every_link_to_it_is_accepted(tmp_path):
    root = _linked_models(tmp_path)
    edits = [
        _model_edit("base", None),
        _model_edit("alias", None),
        _model_edit("other", None),
    ]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {"lone.sql": "select 1\n"}


def test_deleting_a_link_removes_only_the_link(tmp_path):
    root = _linked_models(tmp_path)
    edits = [_model_edit("alias", None)]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {
            "base.sql": "select 1\n",
            "lone.sql": "select 1\n",
            "other.sql": "select 1\n",
        }


def test_deleting_a_file_under_a_linked_folder_removes_it_from_every_copy(tmp_path):
    root = _linked_folder(tmp_path)
    edits = [_model_edit("shared/x", None)]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        models = copy.dbt_dir / "models"
        assert not (models / "common" / "x.sql").exists()
        assert not (models / "shared" / "x.sql").exists()
        assert (models / "own" / "y.sql").is_file()


@pytest.mark.parametrize("delete_first", [True, False])
def test_a_link_the_plan_deletes_is_not_rewritten_by_an_edit_to_its_target(
    tmp_path, delete_first
):
    """Apply unlinks ``alias.sql`` and writes ``base.sql``, in either order:
    the copy never holds ``alias.sql`` again, and ``other.sql`` still gets
    the new SQL."""

    root = _linked_models(tmp_path)
    edits = [_model_edit("alias", None), _model_edit("base", "select 2\n")]
    if not delete_first:
        edits.reverse()
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {
            "base.sql": "select 2\n",
            "lone.sql": "select 1\n",
            "other.sql": "select 2\n",
        }


def _link_under_linked_folder(tmp_path: Path) -> Path:
    """``models/common/alias.sql`` links to ``models/common/base.sql``, and
    ``models/shared`` links to ``models/common``: the copy holds the one link
    at two paths."""

    root = tmp_path / "repo"
    common = root / "dbt" / "models" / "common"
    common.mkdir(parents=True)
    (common / "base.sql").write_text("select 1\n", "utf-8")
    (root / ORCH).mkdir()
    _link(common / "alias.sql", common / "base.sql")
    _link_folder(root / "dbt" / "models" / "shared", common)
    return root


def test_a_file_deleted_then_rewritten_through_a_folder_link_is_back_everywhere(
    tmp_path,
):
    """Apply's delete of ``common/x.sql`` and write of ``shared/x.sql`` leave
    the one file holding the new SQL, at both paths."""

    root = _linked_folder(tmp_path)
    edits = [_model_edit("common/x", None), _model_edit("shared/x", "select 2\n")]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        models = copy.dbt_dir / "models"
        for folder in ("common", "shared"):
            assert (models / folder / "x.sql").read_text("utf-8") == "select 2\n"


def test_a_file_rewritten_then_deleted_through_a_folder_link_is_gone_everywhere(
    tmp_path,
):
    """The reverse order: apply writes ``shared/x.sql`` then deletes
    ``common/x.sql``, the same file, so neither path holds it."""

    root = _linked_folder(tmp_path)
    edits = [_model_edit("shared/x", "select 2\n"), _model_edit("common/x", None)]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        models = copy.dbt_dir / "models"
        for folder in ("common", "shared"):
            assert not (models / folder / "x.sql").exists()


def test_deleting_a_link_and_its_target_through_a_folder_link_is_accepted(tmp_path):
    root = _link_under_linked_folder(tmp_path)
    edits = [_model_edit("common/alias", None), _model_edit("common/base", None)]
    with olc.post_plan_copy(root, root / "dbt", ORCH, edits, []) as copy:
        assert _read_models(copy) == {}


def test_deleting_the_target_alone_names_the_link_at_every_path(tmp_path):
    root = _link_under_linked_folder(tmp_path)
    edits = [_model_edit("common/base", None)]
    with (
        pytest.raises(PlanError) as raised,
        olc.post_plan_copy(root, root / "dbt", ORCH, edits, []),
    ):
        pass
    assert "dbt/models/common/alias.sql, dbt/models/shared/alias.sql" in str(
        raised.value
    )


def test_a_plan_deleting_a_linked_model_is_refused_and_not_stored(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch, {**MODELS, "spare": "select 1 as id\n"})
    _link(
        root / "analytics" / "models" / "spare_alias.sql",
        root / "analytics" / "models" / "spare.sql",
    )
    with pytest.raises(PlanError) as raised:
        _plan(root, _model_edit("spare", None))
    assert "analytics/models/spare_alias.sql" in str(raised.value)
    assert load.calls == []
    with DexEngine.from_repo(str(root)) as engine:
        assert engine.plans().plans == []


@pytest.mark.skipif(os.name == "nt", reason="POSIX file modes")
def test_the_copy_keeps_an_executable_helper_executable(tmp_path):
    root = tmp_path / "repo"
    (root / "dbt").mkdir(parents=True)
    (root / ORCH / "bin").mkdir(parents=True)
    helper = root / ORCH / "bin" / "helper.sh"
    helper.write_text("#!/bin/sh\n", "utf-8")
    helper.chmod(0o755)
    plain = root / ORCH / "bin" / "notes.txt"
    plain.write_text("x", "utf-8")
    plain.chmod(0o644)
    with olc.post_plan_copy(root, root / "dbt", ORCH, [], []) as copy:
        assert (copy.root / ORCH / "bin" / "helper.sh").stat().st_mode & 0o111
        assert not (copy.root / ORCH / "bin" / "notes.txt").stat().st_mode & 0o111


def test_the_manifest_compared_is_the_copys_never_one_dbt_target_path_names(
    tmp_path, monkeypatch, load
):
    """Dex's own process points DBT_TARGET_PATH at a stale manifest in which
    mart is disabled. The load ran without that variable, so its manifest is
    the copy's; the stale flag must not excuse the edge into mart."""

    root = _repo(tmp_path, monkeypatch)
    stale = tmp_path / "stale_target"
    stale.mkdir()
    (stale / "manifest.json").write_text(
        json.dumps(
            _manifest(
                {f"model.{PROJECT}.stg_a": _model("stg_a")},
                disabled={f"model.{PROJECT}.mart": [_model("mart", enabled=False)]},
            )
        ),
        "utf-8",
    )
    monkeypatch.setenv("DBT_TARGET_PATH", str(stale))
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a_elsewhere"]),
        ]
    )
    # The payload writes the schedule, so no derivation runs: the comparison is
    # the one reader of a manifest here. (The derivation reads the manifest on
    # disk too, which #1826 tracks.)
    schedule = _schedule_edit(
        "version: 1\nentries:\n"
        "  - model: stg_a\n    trigger: downstream\n"
        "  - model: mart\n    trigger: on_cron\n"
        '    cron: "0 5 * * *"\n    tz: UTC\n'
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT, schedule)
    assert "the downstream entry for model stg_a" in str(raised.value)


def test_with_the_graphs_agreeing_the_same_written_schedule_is_stored(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a"]),
        ]
    )
    schedule = _schedule_edit(
        "version: 1\nentries:\n"
        "  - model: stg_a\n    trigger: downstream\n"
        "  - model: mart\n    trigger: on_cron\n"
        '    cron: "0 5 * * *"\n    tz: UTC\n'
    )
    # The agreeing graph, as the pair's hold case: stored.
    assert _plan(root, MART_EDIT, schedule).plan_id


def test_with_no_manifest_this_load_wrote_the_graphs_are_not_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    load.manifest = False
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "manifest_not_written",
    }
    assert "graph_disagreements" not in planned.orchestration


def test_an_interrupted_load_stops_the_tree_it_started(tmp_path, monkeypatch):
    pid_file = tmp_path / "child.pid"
    started = tmp_path / "started"
    _stand_in(
        tmp_path,
        f"""
        import subprocess, sys, time
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
        open({str(pid_file)!r}, "w").write(str(child.pid))
        open({str(started)!r}, "w").write("1")
        time.sleep(120)
        """,
        monkeypatch,
    )
    real_wait = subprocess.Popen.wait

    def interrupted(self, timeout=None):
        if timeout == 61:
            deadline = time.monotonic() + 30
            while not started.exists() and time.monotonic() < deadline:
                time.sleep(0.1)
            raise KeyboardInterrupt
        return real_wait(self, timeout=timeout)

    monkeypatch.setattr(subprocess.Popen, "wait", interrupted)
    location = tmp_path / "loc"
    location.mkdir()
    with pytest.raises(KeyboardInterrupt):
        olc.run_load(location, tmp_path / "s", timeout=61)
    assert not _alive(int(pid_file.read_text()))


def test_a_taskkill_that_times_out_still_kills_and_reaps(monkeypatch):
    calls: list[str] = []

    class Process:
        pid = 4242

        def kill(self):
            calls.append("kill")

        def wait(self, timeout=None):
            calls.append("wait")
            return 0

    def slow_taskkill(*args, **kwargs):
        raise subprocess.TimeoutExpired(cmd="taskkill", timeout=30)

    monkeypatch.setattr(olc, "WINDOWS", True)
    monkeypatch.setattr(olc.subprocess, "run", slow_taskkill)
    olc._kill_tree(Process())
    assert calls == ["kill", "wait"]


def test_a_taskkill_that_returns_kills_and_reaps_too(monkeypatch):
    calls: list[str] = []

    class Process:
        pid = 4242

        def kill(self):
            calls.append("kill")

        def wait(self, timeout=None):
            calls.append("wait")
            return 0

    monkeypatch.setattr(olc, "WINDOWS", True)
    monkeypatch.setattr(olc.subprocess, "run", lambda *a, **k: None)
    olc._kill_tree(Process())
    assert calls == ["kill", "wait"]


# --- round 2: only a manifest this load wrote ---------------------------------------


def test_the_motherduck_token_reaches_the_load_and_the_suites_never_does(
    tmp_path, monkeypatch
):
    """The profile `transform init` renders for MotherDuck reads the token with
    env_var and no default (#1816), so dbt's parse in the load needs it."""

    monkeypatch.setenv("MOTHERDUCK_TOKEN", "not-a-real-token")
    monkeypatch.setenv("DEX_TEST_MOTHERDUCK_TOKEN", "the-suites")
    seen = tmp_path / "seen.json"
    _stand_in(
        tmp_path,
        f"""
        import json, os
        keys = ["MOTHERDUCK_TOKEN", "DEX_TEST_MOTHERDUCK_TOKEN"]
        json.dump({{k: os.environ.get(k) for k in keys}}, open({str(seen)!r}, "w"))
        """,
        monkeypatch,
    )
    location = tmp_path / "loc"
    location.mkdir()
    assert olc.run_load(location, tmp_path / "s", timeout=60).returncode == 0
    env = json.loads(seen.read_text())
    assert env["MOTHERDUCK_TOKEN"] == "not-a-real-token"  # noqa: S105
    assert env["DEX_TEST_MOTHERDUCK_TOKEN"] is None


STALE_MART_DISABLED = {
    "metadata": {"project_name": PROJECT},
    "nodes": {},
    "sources": {},
    "disabled": {
        f"model.{PROJECT}.mart": [
            {
                "resource_type": "model",
                "name": "mart",
                "package_name": PROJECT,
                "config": {"enabled": False},
            }
        ]
    },
}


def _with_target_path(root: Path, target_path: str) -> None:
    project = root / "analytics" / "dbt_project.yml"
    project.write_text(
        project.read_text("utf-8") + f"target-path: {target_path!r}\n", "utf-8"
    )


def _stale_manifest(root: Path, folder: str) -> None:
    stale = root / "analytics" / folder
    stale.mkdir(parents=True, exist_ok=True)
    (stale / "manifest.json").write_text(json.dumps(STALE_MART_DISABLED), "utf-8")


REFUSING_SCHEDULE = (
    "version: 1\nentries:\n"
    "  - model: stg_a\n    trigger: downstream\n"
    "  - model: mart\n    trigger: on_cron\n"
    '    cron: "0 5 * * *"\n    tz: UTC\n'
)


def test_a_project_target_path_never_decides_which_manifest_is_compared(
    tmp_path, monkeypatch, load
):
    """dbt_project.yml writes its artifacts to `build`, where an old manifest
    disables mart. The load runs dbt with dagster-dbt's DBT_TARGET_PATH, which
    is `target` unless a component names another, so it writes
    target/manifest.json; that is the one compared. The stale flag would excuse
    the edge into mart; the load's manifest does not, so the plan is refused."""

    root = _repo(tmp_path, monkeypatch)
    _with_target_path(root, "build")
    _stale_manifest(root, "build")
    load.graph = _graph(
        [
            _asset("stg_a", f"model.{PROJECT}.stg_a", ["shop/orders"]),
            _asset("mart", f"model.{PROJECT}.mart", ["stg_a_elsewhere"]),
        ]
    )
    with pytest.raises(olc.CodeLocationLoadError) as raised:
        _plan(root, MART_EDIT, _schedule_edit(REFUSING_SCHEDULE))
    assert "the downstream entry for model stg_a" in str(raised.value)


def test_with_a_project_target_path_the_loads_target_manifest_is_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _with_target_path(root, "build")
    _stale_manifest(root, "build")
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_a_parse_that_writes_no_manifest_is_not_compared(tmp_path, monkeypatch, load):
    """DBT_WRITE_JSON=false: the load's parse writes no manifest. target/ is
    left out of the copy, so none is there, and an old one under the
    project's own target-path is not read either."""

    root = _repo(tmp_path, monkeypatch)
    _with_target_path(root, "build")
    _stale_manifest(root, "build")
    load.manifest = False
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "manifest_not_written",
    }


def test_a_component_target_path_that_climbs_out_of_the_copy_is_not_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "../outside")
    load.manifest_dir = "../outside"
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "manifest_outside_copy",
    }


def test_a_component_target_path_that_stays_inside_the_copy_is_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "artifacts/dbt")
    load.manifest_dir = "artifacts/dbt"
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["status"] == "agree"


def _component_target_path(root: Path, target_path: str) -> None:
    defs = root / DEFS
    document = yaml.safe_load(defs.read_text("utf-8"))
    document["attributes"]["project"] = {
        "project_dir": "../../../../../analytics",
        "target_path": target_path,
    }
    defs.write_text(yaml.safe_dump(document), "utf-8")


def test_a_components_target_path_is_where_its_manifest_is_read(
    tmp_path, monkeypatch, load
):
    """The component names project.target_path; dbt_project.yml names none.
    An old manifest sits there in the real tree, and the copy leaves it out:
    the manifest compared is the one this load wrote there."""

    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "ctarget")
    _stale_manifest(root, "ctarget")
    load.manifest_dir = "ctarget"
    planned = _plan(root, MART_EDIT)
    # The old manifest was left out of the copy; the one compared is the load's.
    assert "analytics/ctarget/manifest.json" not in set(load.seen["files"].splitlines())
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_with_a_components_target_path_a_manifest_in_target_is_not_read(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "ctarget")
    _stale_manifest(root, "ctarget")
    load.manifest_dir = "target"
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["reason_code"] == "manifest_not_written"


def _second_component(root: Path, target_path: str) -> None:
    second = root / ORCH / "src" / ROOT_MODULE / "defs" / "second" / "defs.yaml"
    second.parent.mkdir(parents=True)
    second.write_text(
        yaml.safe_dump(
            {
                "type": DEX_COMPONENT_TYPE,
                "attributes": {
                    "target": "prod",
                    "project": {
                        "project_dir": "../../../../../analytics",
                        "target_path": target_path,
                    },
                },
            }
        ),
        "utf-8",
    )


def test_components_naming_two_target_paths_are_not_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "ctarget")
    _second_component(root, "other_target")
    load.manifest_dir = "ctarget"
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["reason_code"] == "manifest_ambiguous"


def test_components_naming_one_target_path_twice_are_compared(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "ctarget")
    _second_component(root, "ctarget")
    load.manifest_dir = "ctarget"
    planned = _plan(root, MART_EDIT)
    assert planned.orchestration["graph_check"]["status"] == "agree"


# --- round 5: the load installs no package ------------------------------------------


def _defs(location: Path, name: str, document) -> Path:
    path = location / "src" / ROOT_MODULE / "defs" / name / "defs.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    text = (
        document
        if isinstance(document, str)
        else yaml.safe_dump_all(document, sort_keys=False)
    )
    path.write_text(text, "utf-8")
    return path


def test_each_dbt_project_component_is_told_to_install_no_package(tmp_path):
    location = tmp_path / "loc"
    as_path = _defs(
        location,
        "a",
        [{"type": DEX_COMPONENT_TYPE, "attributes": {"project": "../dbt"}}],
    )
    as_mapping = _defs(
        location,
        "b",
        [
            {
                "type": "dagster_dbt.DbtProjectComponent",
                "attributes": {
                    "project": {"project_dir": "../dbt", "install_deps": True}
                },
            }
        ],
    )
    changed = olc.skip_package_install(location)
    assert changed == [
        f"src/{ROOT_MODULE}/defs/a/defs.yaml",
        f"src/{ROOT_MODULE}/defs/b/defs.yaml",
    ]
    (first,) = yaml.safe_load_all(as_path.read_text("utf-8"))
    assert first["attributes"]["project"] == {
        "project_dir": "../dbt",
        "install_deps": False,
    }
    (second,) = yaml.safe_load_all(as_mapping.read_text("utf-8"))
    assert second["attributes"]["project"]["install_deps"] is False


def test_anything_else_is_left_as_it_is(tmp_path):
    location = tmp_path / "loc"
    other = _defs(
        location,
        "other",
        [{"type": "dagster.SomethingElse", "attributes": {"project": "../dbt"}}],
    )
    already = _defs(
        location,
        "already",
        [
            {
                "type": DEX_COMPONENT_TYPE,
                "attributes": {
                    "project": {"project_dir": "../dbt", "install_deps": False}
                },
            }
        ],
    )
    broken = _defs(location, "broken", "type: [unclosed\n")
    module = location / "src" / ROOT_MODULE / "defs" / "ejected" / "dex_dbt_assets.py"
    module.parent.mkdir(parents=True)
    module.write_text("DBT_PROJECT = None\n", "utf-8")
    before = {p: p.read_text("utf-8") for p in (other, already, broken, module)}
    assert olc.skip_package_install(location) == []
    assert {p: p.read_text("utf-8") for p in before} == before


def test_an_unset_true_or_string_install_deps_is_set_to_false_and_false_is_left(
    tmp_path,
):
    location = tmp_path / "loc"
    paths = {
        name: _defs(
            location,
            name,
            [
                {
                    "type": DEX_COMPONENT_TYPE,
                    "attributes": {"project": {"project_dir": "../dbt", **extra}},
                }
            ],
        )
        for name, extra in (
            ("absent", {}),
            ("null", {"install_deps": None}),
            ("true", {"install_deps": True}),
            ("template", {"install_deps": "{{ env.DBT_INSTALL_DEPS }}"}),
            ("false", {"install_deps": False}),
        )
    }
    before = paths["false"].read_text("utf-8")
    assert olc.skip_package_install(location) == [
        f"src/{ROOT_MODULE}/defs/absent/defs.yaml",
        f"src/{ROOT_MODULE}/defs/null/defs.yaml",
        f"src/{ROOT_MODULE}/defs/template/defs.yaml",
        f"src/{ROOT_MODULE}/defs/true/defs.yaml",
    ]
    for name in ("absent", "null", "template", "true"):
        (document,) = yaml.safe_load_all(paths[name].read_text("utf-8"))
        assert document["attributes"]["project"]["install_deps"] is False
    assert paths["false"].read_text("utf-8") == before


def test_an_install_deps_that_is_not_a_boolean_is_left_for_the_load(tmp_path):
    location = tmp_path / "loc"
    invalid = _defs(
        location,
        "invalid",
        [
            {
                "type": DEX_COMPONENT_TYPE,
                "attributes": {
                    "project": {"project_dir": "../dbt", "install_deps": 42}
                },
            }
        ],
    )
    before = invalid.read_text("utf-8")
    assert olc.skip_package_install(location) == []
    assert invalid.read_text("utf-8") == before


def test_an_invalid_install_deps_reaches_the_load_as_written(
    tmp_path, monkeypatch, load
):
    """The real load refusing it is in tests/orchestration/test_plan_load_check.py."""

    root = _repo(tmp_path, monkeypatch)
    real = root / DEFS
    document = yaml.safe_load(real.read_text("utf-8"))
    document["attributes"]["project"] = {
        "project_dir": "../../../../../analytics",
        "install_deps": 42,
    }
    real.write_text(yaml.safe_dump(document), "utf-8")
    before = real.read_text("utf-8")
    seen: dict[str, str] = {}

    def reading(location: Path, scratch: Path, *, timeout: float):
        copied = location / "src" / ROOT_MODULE / "defs" / "analytics" / "defs.yaml"
        seen["defs"] = copied.read_text("utf-8")
        return load(location, scratch, timeout=timeout)

    monkeypatch.setattr(olc, "run_load", reading)
    _plan(root, MART_EDIT)
    (copied,) = yaml.safe_load_all(seen["defs"])
    assert copied["attributes"]["project"]["install_deps"] == 42
    assert real.read_text("utf-8") == before


def test_the_copys_component_installs_no_package_and_the_tree_keeps_its_own(
    tmp_path, monkeypatch, load
):
    root = _repo(tmp_path, monkeypatch)
    real = root / DEFS
    document = yaml.safe_load(real.read_text("utf-8"))
    document["attributes"]["project"] = "../../../../../analytics"
    real.write_text(yaml.safe_dump(document), "utf-8")
    before = real.read_text("utf-8")
    seen: dict[str, str] = {}

    def reading(location: Path, scratch: Path, *, timeout: float):
        copied = location / "src" / ROOT_MODULE / "defs" / "analytics" / "defs.yaml"
        seen["defs"] = copied.read_text("utf-8")
        return load(location, scratch, timeout=timeout)

    monkeypatch.setattr(olc, "run_load", reading)
    planned = _plan(root, MART_EDIT)
    (copied,) = yaml.safe_load_all(seen["defs"])
    assert copied["attributes"]["project"]["install_deps"] is False
    assert planned.orchestration["load"]["dbt_deps"] == "not_run"
    assert real.read_text("utf-8") == before


def test_a_package_not_installed_is_refused_naming_what_dbt_expects(tmp_path):
    output = (
        b"[ERROR]: Encountered an error:\nCompilation Error\n"
        b"  dbt expects 2 package(s) based on packages specified in packages.yml, but "
        b'found only 1 package(s) installed in dbt_packages. Run "dbt deps" to install '
        b"package dependencies.\n"
        b"dagster_dbt.errors.DagsterDbtCliRuntimeError: The dbt CLI process failed\n"
    )
    reason = _reason(tmp_path, output)
    assert reason.startswith(
        "dbt expects 2 declared package(s) and finds 1 installed; the load runs "
        "no `dbt deps`"
    )
    assert "dex transform deps" in reason


def test_a_package_fetch_the_load_could_not_stop_is_said_plainly(tmp_path):
    output = (
        b"External connection exception occurred: HTTPSConnectionPool("
        b"host='hub.getdbt.com', port=443): Max retries exceeded\n"
        b"dagster_dbt.errors.DagsterDbtCliRuntimeError: The dbt CLI process failed\n"
    )
    reason = _reason(tmp_path, output)
    assert reason.startswith("dbt tried to fetch packages (`dbt deps`) during the load")
    assert "install_deps=False" in reason


# --- round 6 ------------------------------------------------------------------------


def test_a_team_module_printing_dbts_package_sentence_leaks_no_token(tmp_path):
    """A team's defs module raises an error whose text reads as dbt's own
    package message, with a credential where the folder would be. The
    refusal gives the counts and fixed guidance, never that token."""

    copy = tmp_path / "copy"
    team = copy / ORCH / "src" / ROOT_MODULE / "defs" / "team" / "defs.py"
    output = (
        "RuntimeError: dbt expects 1 package(s) based on packages specified in "
        "s3cr3tT0ken, but found only 0 package(s) installed in hunter2Credential.\n"
        f'  File "{team}", line 3, in <module>\n'
    ).encode()
    reason = _reason(tmp_path, output)
    assert reason.startswith("dbt expects 1 declared package(s) and finds 0 installed")
    assert "hunter2Credential" not in reason
    assert "s3cr3tT0ken" not in reason


def test_dbts_own_missing_package_message_still_names_the_counts(tmp_path):
    output = (
        b"  dbt expects 1 package(s) based on packages specified in packages.yml, but "
        b'found only 0 package(s) installed in dbt_packages. Run "dbt deps" to install '
        b"package dependencies.\n"
    )
    reason = _reason(tmp_path, output)
    assert reason.startswith("dbt expects 1 declared package(s) and finds 0 installed")
    assert "dex transform deps" in reason


def test_a_component_defined_in_component_yaml_installs_no_package_and_is_found(
    tmp_path,
):
    location = tmp_path / "loc"
    path = location / "src" / ROOT_MODULE / "defs" / "analytics" / "component.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(
        yaml.safe_dump(
            {"type": DEX_COMPONENT_TYPE, "attributes": {"project": "../dbt"}}
        ),
        "utf-8",
    )
    assert olc.skip_package_install(location) == [
        f"src/{ROOT_MODULE}/defs/analytics/component.yaml"
    ]
    (document,) = yaml.safe_load_all(path.read_text("utf-8"))
    assert document["attributes"]["project"]["install_deps"] is False
    # Found for the comparison too.
    assert olc._holds_component(location, DEX_COMPONENT_TYPE)


def test_a_component_in_defs_yaml_is_found_as_before(tmp_path):
    location = tmp_path / "loc"
    path = location / "src" / ROOT_MODULE / "defs" / "analytics" / "defs.yaml"
    path.parent.mkdir(parents=True)
    path.write_text(
        yaml.safe_dump(
            {"type": DEX_COMPONENT_TYPE, "attributes": {"project": "../dbt"}}
        ),
        "utf-8",
    )
    assert olc.skip_package_install(location) == [
        f"src/{ROOT_MODULE}/defs/analytics/defs.yaml"
    ]
    assert olc._holds_component(location, DEX_COMPONENT_TYPE)


def _target_path_edit(root: Path, target_path: str) -> PlanEdit:
    defs = root / DEFS
    document = yaml.safe_load(defs.read_text("utf-8"))
    document["attributes"]["project"] = {
        "project_dir": "../../../../../analytics",
        "target_path": target_path,
    }
    return PlanEdit(
        path=DEFS,
        new_content=yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.ORCHESTRATION_YML,
    )


def test_a_plan_moving_target_path_over_an_old_manifest_without_a_write_is_not_checked(
    tmp_path, monkeypatch, load
):
    import os

    root = _repo(tmp_path, monkeypatch)
    _stale_manifest(root, "moved_target")
    stale = root / "analytics" / "moved_target" / "manifest.json"
    old_ns = stale.stat().st_mtime_ns - 5_000_000_000
    os.utime(stale, ns=(old_ns, old_ns))
    load.manifest = False
    planned = _plan(root, MART_EDIT, _target_path_edit(root, "moved_target"))
    assert planned.orchestration["graph_check"] == {
        "status": "not_checked",
        "reason_code": "manifest_not_written",
    }


def test_a_plan_moving_target_path_over_an_old_manifest_with_a_write_is_compared(
    tmp_path, monkeypatch, load
):
    import os

    root = _repo(tmp_path, monkeypatch)
    _stale_manifest(root, "moved_target")
    stale = root / "analytics" / "moved_target" / "manifest.json"
    old_ns = stale.stat().st_mtime_ns - 5_000_000_000
    os.utime(stale, ns=(old_ns, old_ns))
    load.manifest_dir = "moved_target"
    planned = _plan(root, MART_EDIT, _target_path_edit(root, "moved_target"))
    assert planned.orchestration["graph_check"]["status"] == "agree"


def test_component_files_uses_os_normcase(tmp_path, monkeypatch):
    import os

    location = tmp_path / "loc"
    lower = location / "src" / "a" / "defs.yaml"
    mixed = location / "src" / "b" / "Defs.yaml"
    lower.parent.mkdir(parents=True)
    mixed.parent.mkdir(parents=True)
    lower.write_text("", encoding="utf-8")
    mixed.write_text("", encoding="utf-8")

    monkeypatch.setattr(os.path, "normcase", str.lower)
    assert olc._component_files(location) == sorted([lower, mixed])

    monkeypatch.setattr(os.path, "normcase", lambda p: p)
    assert olc._component_files(location) == [lower]


def test_copy_manifest_rejects_a_manifest_predating_the_load(tmp_path):
    import os

    dbt_dir = tmp_path / "analytics"
    location = tmp_path / "orch"
    target = dbt_dir / "target"
    target.mkdir(parents=True)
    location.mkdir(parents=True)
    manifest_file = target / "manifest.json"
    manifest_file.write_text(json.dumps(EMPTY_MANIFEST), encoding="utf-8")
    old_ns = manifest_file.stat().st_mtime_ns
    os.utime(manifest_file, ns=(old_ns - 5_000_000_000, old_ns - 5_000_000_000))
    manifest, reason, _why = olc._copy_manifest(dbt_dir, location, not_before_ns=old_ns)
    assert manifest is None
    assert reason == "manifest_not_written"


def test_component_discovery_skips_venv_and_local_defs_state(tmp_path, monkeypatch):
    root = _repo(tmp_path, monkeypatch)
    for skipped_dir in (".venv", olc.LOCAL_STATE_DIR):
        decoy = root / ORCH / skipped_dir / "fake" / "defs.yaml"
        decoy.parent.mkdir(parents=True, exist_ok=True)
        decoy.write_text(
            yaml.safe_dump(
                {
                    "type": DEX_COMPONENT_TYPE,
                    "attributes": {
                        "project": {
                            "project_dir": "../../../../../analytics",
                            "target_path": "models",
                        }
                    },
                }
            ),
            encoding="utf-8",
        )
    assert olc.manifest_folders(root / "analytics", root / ORCH) == ["target"]
    with olc.post_plan_copy(root, root / "analytics", ORCH, [], []) as copy:
        assert (copy.dbt_dir / "models").is_dir()


def test_active_component_target_path_is_still_excluded_from_copy(
    tmp_path, monkeypatch
):
    root = _repo(tmp_path, monkeypatch)
    _component_target_path(root, "ctarget")
    _stale_manifest(root, "ctarget")
    assert olc.manifest_folders(root / "analytics", root / ORCH) == ["ctarget"]
    with olc.post_plan_copy(root, root / "analytics", ORCH, [], []) as copy:
        assert not (copy.dbt_dir / "ctarget").exists()
