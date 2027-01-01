"""The orchestration project `dex demo` writes beside its dbt project (#1741).

`dex demo` writes `demo_project/orchestration/`, a Dagster project whose one
component is Dex's dbt component, with a `dex_schedule.yml` derived from the
declarations, and `demo_project/dagster_home/`, the `DAGSTER_HOME` the printed
`dg dev` names. These tests need no Dagster: they hold what the demo writes, and
what it refuses, to the rulings the issue settled. What Dagster and dbt do with
the files is held in `tests/orchestration/test_demo_orchestration.py`.

Each guarantee is a pair: a case built to break it, which must fail, and a case
built to hold it, which must pass.
"""

from __future__ import annotations

import json
import os
import shlex
import socket
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath, PureWindowsPath

import pytest
import yaml

from exmergo_dex_core import DexEngine, dagster_dependency
from exmergo_dex_core.cli import main
from exmergo_dex_core.dagster_dependency import INSTALL_COMMAND, PIP_INSTALL_COMMAND
from exmergo_dex_core.demo import DEMO_FILENAME
from exmergo_dex_core.demo import commands as demo_commands
from exmergo_dex_core.demo import orchestration as demo_orchestration
from exmergo_dex_core.demo.orchestration import (
    DAGSTER_HOME_DIR,
    INSTANCE_URL,
    ORCHESTRATION_DIR,
    build_orchestration,
    dg_dev_command,
    orchestration_digest,
)
from exmergo_dex_core.demo.project import DEMO_DIR, PROJECT_DIR, name_left
from exmergo_dex_core.orchestration_schedule import load_schedule
from exmergo_dex_core.transform import orchestration_load_check as load_check
from exmergo_dex_core.transform import orchestration_schedule_plan as osp
from exmergo_dex_core.transform.plans import EditKind, PlanEdit

pytest.importorskip("duckdb")

#: The detection as the environment has it, read before the autouse fixture
#: in `conftest.py` replaces it for each test.
_REAL_MISSING = dagster_dependency.missing_distributions

#: The generation time and the warehouse path the orchestration digest is
#: pinned at. The profile names the warehouse by its absolute path, so the
#: digest is pinned for one; the path is spelled the same on every platform.
REFERENCE = datetime(2026, 11, 24, 12, 0, 0, tzinfo=UTC)
WAREHOUSE = Path("/demo/dex_demo.duckdb")
# If an edit moves it, re-read the rendered project, then update the value.
GOLDEN_ORCHESTRATION_DIGEST = (
    "4e2176681d1cc37fa82fefb19abae4363b961e67d35660326f4352233acc4b75"
)

SCHEDULE = f"{ORCHESTRATION_DIR}/dex_schedule.yml"
DEFS = f"{ORCHESTRATION_DIR}/src/dex_demo/defs/analytics/defs.yaml"
PROFILES = f"{ORCHESTRATION_DIR}/profiles.yml"
STAGING_YML = f"{PROJECT_DIR}/models/staging/_staging.yml"


class _Fixed(datetime):
    """``datetime`` with ``now`` pinned at :data:`REFERENCE`: the demo's one
    clock, for a test that compares what it derived."""

    @classmethod
    def now(cls, tz=None):  # type: ignore[override]
        return REFERENCE if tz is None else REFERENCE.astimezone(tz)


def _run(argv: list[str], capsys) -> dict:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one envelope line"
    payload = json.loads(out)
    assert rc == (1 if payload["status"] == "error" else 0), payload
    return payload


def _demo(root: Path, capsys) -> dict:
    payload = _run(["--repo-root", str(root), "demo"], capsys)
    assert payload["status"] == "ok", payload
    return payload


def _tree(root: Path) -> dict[str, bytes]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _step(payload: dict, needle: str) -> dict:
    [step] = [s for s in payload["data"]["next_steps"] if needle in s["command"]]
    return step


# --- what it writes, pinned ---------------------------------------------------------


def test_the_orchestration_project_is_byte_for_byte_the_documented_one():
    rendered = build_orchestration(WAREHOUSE, REFERENCE, None)
    assert orchestration_digest(rendered) == GOLDEN_ORCHESTRATION_DIGEST
    # Its own writer: nothing of it is under the dbt project, whose digest
    # moved only for the mart.
    assert not any(path.startswith(f"{PROJECT_DIR}/") for path, _ in rendered.files)


def test_a_release_pins_the_code_location_s_dependency_and_a_dev_build_does_not():
    pinned = dict(build_orchestration(WAREHOUSE, REFERENCE, "1.20.0").files)
    unpinned = dict(build_orchestration(WAREHOUSE, REFERENCE, None).files)
    pyproject = f"{ORCHESTRATION_DIR}/pyproject.toml"
    assert '"exmergo-dex-core[dagster,duckdb]==1.20.0"' in pinned[pyproject]
    assert '"exmergo-dex-core[dagster,duckdb]"' in unpinned[pyproject]


def test_the_schedule_holds_the_mart_s_deadline_and_observes_shipments(
    tmp_path: Path, capsys
):
    """The issue's Proposed: one declared deadline on a mart, and observation
    on ``shipments``, which has a ``loaded_at_field``."""

    _demo(tmp_path, capsys)
    schedule = load_schedule((tmp_path / SCHEDULE).read_text(encoding="utf-8"))
    by_name = {(e.kind, e.name): e for e in schedule.entries}
    mart = by_name[("model", "fct_landed_shipments")]
    assert (mart.trigger, mart.cron, mart.tz) == ("on_cron", "0 5 * * *", "Europe/Rome")
    assert mart.freshness is not None
    shipments = by_name[("source", "shop.shipments")]
    assert shipments.trigger == "observation"
    assert shipments.probe is not None and shipments.probe.column == "loaded_at"
    # The sources with no loaded_at_field are not observed.
    assert ("source", "shop.orders") not in by_name
    assert ("source", "shop.order_items") not in by_name


# --- B: the schedule is what `transform plan` derives -------------------------------


def _vendor_on(root: Path) -> None:
    config = root / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["orchestration"]["vendor"] = "dagster"
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def _staging_edit(root: Path) -> PlanEdit:
    """An edit of the dbt project that moves no node and no declaration: a
    description, so a plan has something to store and derives the schedule."""

    document = yaml.safe_load((root / STAGING_YML).read_text(encoding="utf-8"))
    document["models"][0]["description"] = "One row per order the shop took."
    return PlanEdit(
        path="models/staging/_staging.yml",
        new_content="version: 2\n\n" + yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.SCHEMA_YML,
    )


@pytest.fixture
def pinned_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    """The demo's clock and the plan's both read :data:`REFERENCE`."""

    monkeypatch.setattr(demo_commands, "datetime", _Fixed)
    monkeypatch.setattr(osp, "now", lambda: REFERENCE)


def test_the_written_schedule_is_what_transform_plan_derives_for_the_same_tree(
    tmp_path: Path, capsys, pinned_clock
):
    """Ruling B's guard: the demo derives the file itself, and `transform plan`
    derives the same bytes from the same tree, so the two cannot drift. With
    the file removed and orchestration on, a plan writes it afresh."""

    _demo(tmp_path, capsys)
    written = (tmp_path / SCHEDULE).read_text(encoding="utf-8")
    _vendor_on(tmp_path)
    (tmp_path / SCHEDULE).unlink()

    with DexEngine.from_repo(str(tmp_path)) as engine:
        planned = engine.plan(
            "derive the schedule", edits=[_staging_edit(tmp_path)], no_parse=True
        )
        engine.apply(planned.plan_id)

    assert planned.data()["orchestration"]["written"] is True
    assert (tmp_path / SCHEDULE).read_text(encoding="utf-8") == written


def test_the_plan_reads_the_demo_s_entries_as_its_own_and_a_hand_edit_as_one(
    tmp_path: Path, capsys, pinned_clock
):
    """With the demo's file in place, a plan finds nothing to change and no
    entry edited by hand. Planted: one entry's cron edited, which the same
    plan reports as a hand edit that stands."""

    _demo(tmp_path, capsys)
    _vendor_on(tmp_path)
    with DexEngine.from_repo(str(tmp_path)) as engine:
        report = engine.plan(
            "derive the schedule", edits=[_staging_edit(tmp_path)], no_parse=True
        ).data()["orchestration"]
    assert report["reference"]["kind"] == "tree_before_plan"
    assert report["written"] is False
    assert report["divergences"] == []

    path = tmp_path / SCHEDULE
    text = path.read_text(encoding="utf-8")
    edited = text.replace(
        'cron: "0 5 * * *"\n    tz: Europe/Rome',
        'cron: "0 4 * * *"\n    tz: Europe/Rome',
    )
    assert edited != text
    path.write_text(edited, encoding="utf-8", newline="\n")
    with DexEngine.from_repo(str(tmp_path)) as engine:
        report = engine.plan(
            "derive the schedule", edits=[_staging_edit(tmp_path)], no_parse=True
        ).data()["orchestration"]
    # Read as edited by hand, and its tick now outside the deadline's window.
    assert {(d["name"], d["reason"]) for d in report["divergences"]} == {
        ("fct_landed_shipments", "edited"),
        ("fct_landed_shipments", "outside_window"),
    }


# --- E: a later plan behaves as on main ---------------------------------------------


def _plan_data(root: Path) -> dict:
    with DexEngine.from_repo(str(root)) as engine:
        data = engine.plan(
            "describe stg_orders", edits=[_staging_edit(root)], no_parse=True
        ).data()
    # Where each tree stores its plan: the one field two trees cannot share.
    data.pop("plan_id", None)
    data.pop("plan_path", None)
    return data


def test_a_later_plan_on_the_demo_behaves_as_on_a_config_with_no_orchestration(
    tmp_path: Path, capsys, pinned_clock
):
    """The demo writes `orchestration.path` alone, no instance and no vendor,
    so a later `transform plan` is the plan the demo's config gave before it
    named an orchestration block at all: no schedule derived, no code location
    loaded. Its pair: with the vendor the next steps name, the same plan
    derives the schedule."""

    demo = tmp_path / "demo"
    bare = tmp_path / "bare"
    for root in (demo, bare):
        root.mkdir()
        _demo(root, capsys)
    config = bare / ".dex" / "config.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document.pop("orchestration")
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")

    with_block, without_block = _plan_data(demo), _plan_data(bare)
    assert "orchestration" not in with_block
    assert with_block == without_block

    _vendor_on(demo)
    assert "orchestration" in _plan_data(demo)


# --- C: the refusal, and the rollback -----------------------------------------------


def test_a_pre_existing_orchestration_folder_is_refused_before_anything_is_written(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """`demo_project/orchestration/` alone, with nothing beside it: refused
    before the warehouse is generated, and left as it was. Its pair, a clean
    directory, writes everything (the test after this one)."""

    def never(*_args, **_kwargs):
        raise AssertionError("the warehouse was generated before the refusal")

    monkeypatch.setattr(demo_commands, "generate_demo_warehouse", never)
    (tmp_path / ORCHESTRATION_DIR).mkdir(parents=True)
    (tmp_path / ORCHESTRATION_DIR / "mine.py").write_text("x = 1\n", encoding="utf-8")
    before = _tree(tmp_path)

    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert payload["reason"] == "guard"
    assert (
        f"'{(tmp_path / DEMO_DIR).as_posix()}' already exists" in payload["errors"][0]
    )
    assert _tree(tmp_path) == before
    assert sorted(p.name for p in tmp_path.iterdir()) == [DEMO_DIR]


def test_a_clean_directory_gets_every_file_the_envelope_names(tmp_path: Path, capsys):
    payload = _demo(tmp_path, capsys)
    assert sorted(_tree(tmp_path)) == sorted(payload["data"]["created"])
    for path in payload["data"]["created"]:
        if path.startswith((ORCHESTRATION_DIR, DAGSTER_HOME_DIR)):
            assert path in {d["path"] for d in payload["diffs"]}, path


@pytest.mark.parametrize("shape", ["file", "empty_folder", "link"])
def test_whatever_sits_where_the_demo_writes_is_refused_and_kept(
    tmp_path: Path, capsys, shape: str
):
    """``demo_project`` as a file, as an empty folder, and as a link to a
    folder of the user's: each refused with nothing written, each left as it
    was."""

    target = tmp_path / DEMO_DIR
    if shape == "file":
        target.write_text("mine", encoding="utf-8")
    elif shape == "empty_folder":
        target.mkdir()
    else:
        elsewhere = tmp_path / "elsewhere"
        elsewhere.mkdir()
        try:
            target.symlink_to(elsewhere, target_is_directory=True)
        except OSError:
            pytest.skip("this platform refuses symlinks without a privilege")
    before = sorted(p.name for p in tmp_path.iterdir())

    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert (payload["status"], payload["reason"]) == ("error", "guard")
    assert sorted(p.name for p in tmp_path.iterdir()) == before
    if shape == "file":
        assert target.read_text(encoding="utf-8") == "mine"
    elif shape == "link":
        assert target.is_symlink() and list((tmp_path / "elsewhere").iterdir()) == []
    else:
        assert list(target.iterdir()) == []


def test_a_second_demo_after_a_successful_one_refuses_and_changes_nothing(
    tmp_path: Path, capsys
):
    _demo(tmp_path, capsys)
    before = _tree(tmp_path)

    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert (payload["status"], payload["reason"]) == ("error", "guard")
    assert _tree(tmp_path) == before


def _orchestration_paths() -> list[str]:
    return [path for path, _ in build_orchestration(WAREHOUSE, REFERENCE, None).files]


@pytest.mark.parametrize("failing", _orchestration_paths())
def test_a_failure_in_the_orchestration_write_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys, failing: str
):
    """Ruling C: a failure writing any one orchestration file, after the dbt
    project was written, takes back the dbt project, the config and the
    warehouse too. Its pair: the same demo with no failure planted writes
    every file (`test_a_clean_directory_gets_every_file_the_envelope_names`)."""

    real_open = Path.open
    hit: list[Path] = []

    def failing_open(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.as_posix().endswith(failing):
            hit.append(self)
            raise OSError("disk full")
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert len(hit) == 1
    assert list(tmp_path.rglob("*")) == []


def test_an_interrupt_in_the_orchestration_write_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    real_open = Path.open

    def interrupted(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.name == "dex_schedule.yml":
            raise KeyboardInterrupt
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", interrupted)
    with pytest.raises(KeyboardInterrupt):
        main(["--repo-root", str(tmp_path), "demo"])
    assert list(tmp_path.rglob("*")) == []


def test_a_failure_after_every_file_is_written_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """What the demo reads once its files are written (whether the extra is
    installed, the next steps) is inside the same rollback: a failure there
    leaves nothing a second run would refuse. Its pair is any clean run."""

    def broken():
        raise RuntimeError("planted: the installed metadata does not read")

    monkeypatch.setattr(demo_commands, "extra_missing", broken)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)
    assert payload["status"] == "error"
    assert list(tmp_path.rglob("*")) == []


def test_a_failure_rendering_the_orchestration_project_leaves_nothing_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    def broken(*_args, **_kwargs):
        raise ValueError("planted")

    monkeypatch.setattr(demo_commands, "build_orchestration", broken)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)
    assert payload["status"] == "error"
    assert list(tmp_path.rglob("*")) == []


@pytest.mark.parametrize("appeared", ["orchestration", "dagster_home"])
def test_the_orchestration_writer_refuses_a_folder_that_appeared_first(
    tmp_path: Path, appeared: str
):
    """Either folder the writer owns, already there when it starts (another
    run made it since the demo checked): refused before any file is written,
    and left as it was. Its pair is the writer on a clean folder, below."""

    from exmergo_dex_core.demo.warehouse import DemoTargetExistsError

    rendered = build_orchestration(WAREHOUSE, REFERENCE, None)
    (tmp_path / DEMO_DIR / appeared).mkdir(parents=True)
    (tmp_path / DEMO_DIR / appeared / "theirs.txt").write_text("x", encoding="utf-8")

    with pytest.raises(DemoTargetExistsError, match=appeared):
        demo_orchestration.write_orchestration(tmp_path, rendered)
    assert _tree(tmp_path) == {f"{DEMO_DIR}/{appeared}/theirs.txt": b"x"}
    assert sorted(p.name for p in (tmp_path / DEMO_DIR).iterdir()) == [appeared]


def test_a_path_the_writer_could_not_take_back_is_named_on_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """A failure part way, and one written file that will not unlink: the
    error raised is the original, it names the file left behind, and every
    other file and folder is still removed."""

    rendered = build_orchestration(WAREHOUSE, REFERENCE, None)
    (tmp_path / DEMO_DIR).mkdir()
    real_open, real_unlink = Path.open, Path.unlink

    def failing_open(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.name == "dex_schedule.yml":
            raise OSError("disk full")
        return real_open(self, mode, *args, **kwargs)

    def stuck_unlink(self: Path, *args, **kwargs):
        if self.name == "pyproject.toml":
            raise PermissionError("held open")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    monkeypatch.setattr(Path, "unlink", stuck_unlink)
    with pytest.raises(OSError, match="disk full") as raised:
        demo_orchestration.write_orchestration(tmp_path, rendered)
    notes = " ".join(getattr(raised.value, "__notes__", []))
    assert f"{ORCHESTRATION_DIR}/pyproject.toml" in notes
    assert sorted(_tree(tmp_path)) == [f"{ORCHESTRATION_DIR}/pyproject.toml"]


def test_a_project_folder_the_rollback_could_not_remove_stays_the_caller_s(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """`write_project`'s own removal fails part way: the demo's folder stays
    recorded, so the demo's rollback removes it again. Its pair: a removal
    that succeeds releases it."""

    from exmergo_dex_core.demo import build_tables
    from exmergo_dex_core.demo import project as project_module
    from exmergo_dex_core.demo.elementary import seeded_runs

    project = project_module.build_project(
        build_tables(), DEMO_FILENAME, seeded_runs(REFERENCE)
    )
    real_open = Path.open

    def failing_open(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.name == "packages.yml":
            raise OSError("disk full")
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    real_unlink = Path.unlink
    for removal_works, expected in ((False, [tmp_path / DEMO_DIR]), (True, [])):

        def stuck_unlink(self: Path, *args, _works=removal_works, **kwargs):
            if not _works and self.name == "dbt_project.yml":
                raise PermissionError("held open")
            return real_unlink(self, *args, **kwargs)

        monkeypatch.setattr(Path, "unlink", stuck_unlink)
        made: list[Path] = []
        with pytest.raises(OSError, match="disk full") as raised:
            project_module.write_project(tmp_path, project, made)
        assert made == expected
        if not removal_works:
            # The path left is named in the error itself (#1898).
            assert "dbt_project.yml" in str(raised.value)
        else:
            # With every path removed, the error is exactly the original.
            assert str(raised.value) == "disk full"
        monkeypatch.setattr(Path, "unlink", real_unlink)
        for path in sorted(tmp_path.rglob("*"), reverse=True):
            path.unlink() if path.is_file() else path.rmdir()


@pytest.mark.parametrize("failing", ["defs.yaml", "dagster.yaml"])
def test_the_orchestration_writer_alone_takes_back_what_it_made(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failing: str
):
    """The writer's own rollback, called on its own: a failure part way
    removes each file and folder it made, and none it did not. Its pair: the
    same write with no failure leaves every file."""

    rendered = build_orchestration(WAREHOUSE, REFERENCE, None)
    (tmp_path / DEMO_DIR).mkdir()
    (tmp_path / DEMO_DIR / "mine.txt").write_text("mine", encoding="utf-8")
    real_open = Path.open

    def failing_open(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.name == failing:
            raise OSError("disk full")
        return real_open(self, mode, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    with pytest.raises(OSError, match="disk full"):
        demo_orchestration.write_orchestration(tmp_path, rendered)
    assert _tree(tmp_path) == {f"{DEMO_DIR}/mine.txt": b"mine"}
    assert sorted(p.name for p in (tmp_path / DEMO_DIR).iterdir()) == ["mine.txt"]

    monkeypatch.setattr(Path, "open", real_open)
    files, folders = demo_orchestration.write_orchestration(tmp_path, rendered)
    assert len(files) == len(rendered.files)
    assert sorted(_tree(tmp_path)) == sorted(
        [f"{DEMO_DIR}/mine.txt", *(path for path, _ in rendered.files)]
    )
    assert folders and all(folder.is_dir() for folder in folders)


def test_a_folder_another_run_made_inside_the_demo_s_own_is_not_where_it_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """The rollback removes the demo's folder whole only because this run
    created it: a demo refused at the project write (another run's folder
    appeared there first) removes nothing of that folder."""

    real_write = demo_commands.write_project

    def raced(root: Path, project, *args, **kwargs):
        (root / DEMO_DIR).mkdir()
        (root / DEMO_DIR / "theirs.txt").write_text("theirs", encoding="utf-8")
        return real_write(root, project, *args, **kwargs)

    monkeypatch.setattr(demo_commands, "write_project", raced)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert _tree(tmp_path) == {f"{DEMO_DIR}/theirs.txt": b"theirs"}


def test_a_foreign_orchestration_folder_survives_the_demo_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """#1898: another process writes ``demo_project/orchestration/theirs.txt``
    after this run claimed ``demo_project/``. The orchestration writer refuses
    that folder, and the outer rollback leaves it and its file, removes
    everything this run made, and names the folder left in the error. Its
    pair, the same failure with no foreign folder removing ``demo_project``
    entirely, is the failure tests above."""

    real_write = demo_commands.write_orchestration

    def raced(root: Path, orchestration):
        theirs = root / ORCHESTRATION_DIR
        theirs.mkdir()
        (theirs / "theirs.txt").write_text("theirs", encoding="utf-8")
        return real_write(root, orchestration)

    monkeypatch.setattr(demo_commands, "write_orchestration", raced)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert _tree(tmp_path) == {f"{ORCHESTRATION_DIR}/theirs.txt": b"theirs"}
    assert sorted(p.name for p in (tmp_path / DEMO_DIR).iterdir()) == ["orchestration"]
    assert ORCHESTRATION_DIR in payload["errors"][0]


def test_a_file_the_demo_rollback_cannot_remove_is_named_in_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """#1898: the rollback cannot remove a file this run made. The CLI returns
    the original error with that path named in it, and everything else this
    run made is still removed."""

    def broken():
        raise RuntimeError("planted: the installed metadata does not read")

    monkeypatch.setattr(demo_commands, "extra_missing", broken)
    real_unlink = Path.unlink

    def stuck_unlink(self: Path, *args, **kwargs):
        if self.name == "dex_schedule.yml":
            raise PermissionError("held open")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", stuck_unlink)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert "planted: the installed metadata does not read" in payload["errors"][0]
    assert "dex_schedule.yml" in payload["errors"][0]
    assert sorted(_tree(tmp_path)) == [SCHEDULE]


def test_an_errno_error_names_what_the_demo_rollback_left(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """#1898: the late failure is an OS error with an errno, whose message
    is not ``args[0]``, and one file will not unlink. The CLI error keeps
    the errno form first and still names the file left. Its pair is the
    string-message failure above."""

    def broken():
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(demo_commands, "extra_missing", broken)
    real_unlink = Path.unlink

    def stuck_unlink(self: Path, *args, **kwargs):
        if self.name == "dex_schedule.yml":
            raise PermissionError("held open")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", stuck_unlink)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert payload["errors"][0].startswith("[Errno 28] No space left on device")
    assert SCHEDULE in payload["errors"][0]
    assert sorted(_tree(tmp_path)) == [SCHEDULE]


def test_a_path_removed_on_the_demo_retry_is_not_named_as_left(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """The project write fails, one file refuses its first unlink and
    takes the demo rollback's retry, and the tree ends empty: the error
    is exactly the original, naming nothing that is already gone. Its
    pair is a file that stays stuck, named above."""

    real_open, real_unlink = Path.open, Path.unlink
    attempts = {"dbt_project.yml": 0}

    def failing_open(self: Path, mode: str = "r", *args, **kwargs):
        if mode == "x" and self.name == "packages.yml":
            raise OSError("disk full")
        return real_open(self, mode, *args, **kwargs)

    def stuck_once_unlink(self: Path, *args, **kwargs):
        if self.name == "dbt_project.yml":
            attempts["dbt_project.yml"] += 1
            if attempts["dbt_project.yml"] == 1:
                raise PermissionError("held open")
        return real_unlink(self, *args, **kwargs)

    monkeypatch.setattr(Path, "open", failing_open)
    monkeypatch.setattr(Path, "unlink", stuck_once_unlink)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert attempts["dbt_project.yml"] == 2
    assert payload["errors"] == ["disk full"]
    assert list(tmp_path.rglob("*")) == []


def test_a_foreign_file_deep_in_the_project_is_named_in_the_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """Another process writes ``demo_project/dbt/models/theirs.sql`` after
    the project is written, and a later step fails. The original error
    names no folder, so naming that file is the leftover report itself:
    everything this run made is removed and the foreign file stays. Its
    pair is the same failure with no foreign file, removing everything."""

    theirs = f"{PROJECT_DIR}/models/theirs.sql"
    real_write = demo_commands.write_orchestration

    def raced(root: Path, orchestration):
        (root / theirs).write_text("theirs", encoding="utf-8")
        return real_write(root, orchestration)

    def broken():
        raise RuntimeError("planted: the installed metadata does not read")

    monkeypatch.setattr(demo_commands, "write_orchestration", raced)
    monkeypatch.setattr(demo_commands, "extra_missing", broken)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert "planted: the installed metadata does not read" in payload["errors"][0]
    assert theirs in payload["errors"][0]
    assert _tree(tmp_path) == {theirs: b"theirs"}


def test_an_unreadable_folder_does_not_stop_the_demo_rollback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """Reading a folder back during the leftover scan raises, with a
    foreign file keeping the demo folder there to scan. The scan only
    reports, so the original error stands, the foreign file is still
    named, and the config and the warehouse are still taken back. Its
    pair is the same failure with a readable tree, above."""

    theirs = f"{PROJECT_DIR}/models/theirs.sql"
    real_write = demo_commands.write_orchestration

    def raced(root: Path, orchestration):
        (root / theirs).write_text("theirs", encoding="utf-8")
        return real_write(root, orchestration)

    def broken():
        raise RuntimeError("planted: the installed metadata does not read")

    monkeypatch.setattr(demo_commands, "write_orchestration", raced)
    monkeypatch.setattr(demo_commands, "extra_missing", broken)
    real_is_dir = Path.is_dir

    def unreadable(self: Path):
        if self.name == "orchestration":
            raise PermissionError(13, "Permission denied", str(self))
        return real_is_dir(self)

    monkeypatch.setattr(Path, "is_dir", unreadable)
    payload = _run(["--repo-root", str(tmp_path), "demo"], capsys)

    assert payload["status"] == "error"
    assert "planted: the installed metadata does not read" in payload["errors"][0]
    assert "Permission denied" not in payload["errors"][0]
    assert theirs in payload["errors"][0]
    assert _tree(tmp_path) == {theirs: b"theirs"}


def test_name_left_names_a_folder_a_longer_path_only_mentions(tmp_path: Path):
    """A message naming ``packages.yml`` has not named the ``packages``
    folder beside it, so the folder is still reported. Its pairs: a
    message naming the folder whole, and a path already gone, each leave
    the error exactly as it was."""

    folder = tmp_path / "packages"
    folder.mkdir()
    (tmp_path / "packages.yml").write_text("x", encoding="utf-8")

    error = RuntimeError(f"refused {(tmp_path / 'packages.yml').as_posix()}")
    name_left(error, [folder])
    assert "dex demo left in place" in str(error)
    assert folder.as_posix() in str(error)

    named = RuntimeError(f"refused '{folder.as_posix()}'")
    name_left(named, [folder])
    assert str(named) == f"refused '{folder.as_posix()}'"

    gone = RuntimeError("disk full")
    name_left(gone, [tmp_path / "gone"])
    assert str(gone) == "disk full"


# --- the network --------------------------------------------------------------------


def test_the_demo_and_its_incident_read_open_no_connection(
    tmp_path: Path, capsys, no_network
):
    """`dex demo` and the tour's `maintain incidents` after it ask for no
    socket at all, loopback included: the config names no instance, so the
    Dagster source reads `instance_unconfigured`. Its pair is the next test."""

    demo = _demo(tmp_path, capsys)
    config = yaml.safe_load((tmp_path / ".dex" / "config.yml").read_text("utf-8"))
    assert config["orchestration"] == {"path": ORCHESTRATION_DIR}

    command = shlex.split(_step(demo, "maintain incidents")["command"])[1:]
    data = _run(command, capsys)["data"]
    assert data["sources"]["dagster"]["reason_code"] == "instance_unconfigured"


def test_the_printed_instance_url_step_points_the_incident_read_at_dg_dev(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """The `orchestration.instance.url` step, run as printed with `--confirm`,
    at its receiver: `maintain incidents` asks that address (refused here,
    since no `dg dev` runs) and reads the Dagster source as unreachable rather
    than unconfigured. Any address but this machine's fails the test.

    A proxy the environment sets is bypassed for this machine, as a person's
    shell would, so the read reaches the stub whatever runs the suite."""

    for name in ("no_proxy", "NO_PROXY"):
        monkeypatch.setenv(name, "localhost,127.0.0.1,::1")
    asked: list[tuple[str, int]] = []

    def refuse(address) -> None:
        host = str(address[0]).lower() if isinstance(address, tuple) else ""
        if host not in ("localhost", "127.0.0.1", "::1"):
            raise AssertionError("the demo opened a network connection")
        asked.append((host, int(address[1])))
        raise ConnectionRefusedError("nothing listens there in a test")

    def connect(_socket, address, *_args, **_kwargs):
        refuse(address)

    def create_connection(address, *_args, **_kwargs):
        refuse(address)

    demo = _demo(tmp_path, capsys)
    step = shlex.split(_step(demo, "orchestration.instance.url")["command"])[1:]
    assert step[:4] == ["config", "set", "orchestration.instance.url", INSTANCE_URL]
    assert _run([*step, "--confirm"], capsys)["status"] == "ok"

    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(socket, "create_connection", create_connection)
    command = shlex.split(_step(demo, "maintain incidents")["command"])[1:]
    data = _run(command, capsys)["data"]
    assert asked and set(asked) <= {("localhost", 3000)}
    assert data["sources"]["dagster"]["reason_code"] == "unreachable"


def test_the_demo_imports_no_dagster(tmp_path: Path):
    """The demo writes the orchestration project on `[duckdb]` alone, and asks
    whether the extra is installed without importing it."""

    script = (
        "import sys\n"
        "from exmergo_dex_core.cli import main\n"
        f"rc = main(['--repo-root', {str(tmp_path)!r}, 'demo'])\n"
        "print(rc, sorted(m for m in sys.modules if m.split('.')[0] in "
        "('dagster', 'dagster_dbt', 'dagster_dg_cli', 'dbt')))\n"
    )
    out = (
        subprocess.run(  # noqa: S603  (this interpreter, a fixed script)
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        )
        .stdout.strip()
        .splitlines()[-1]
    )
    assert out == "0 []"


# --- D: without the [dagster] extra -------------------------------------------------


def test_without_the_extra_the_demo_writes_everything_and_names_the_install(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    monkeypatch.setattr(
        dagster_dependency,
        "missing_distributions",
        lambda: ["dagster", "dagster-dbt", "dagster-dg-cli"],
    )
    (tmp_path / "without").mkdir()
    without = _demo(tmp_path / "without", capsys)
    monkeypatch.setattr(dagster_dependency, "missing_distributions", lambda: [])
    (tmp_path / "with").mkdir()
    present = _demo(tmp_path / "with", capsys)

    assert sorted(_tree(tmp_path / "without")) == sorted(without["data"]["created"])
    assert without["data"]["created"] == present["data"]["created"]
    commands = [s["command"] for s in without["data"]["next_steps"]]
    install = commands.index(INSTALL_COMMAND)
    assert " dev --target-path " in commands[install + 1]
    shows = without["data"]["next_steps"][install]["shows"]
    assert "dagster, dagster-dbt, dagster-dg-cli" in shows
    assert PIP_INSTALL_COMMAND in shows
    assert any("lacks the [dagster] extra" in n for n in without["data"]["notes"])
    assert INSTALL_COMMAND not in [s["command"] for s in present["data"]["next_steps"]]
    assert not any("lacks the [dagster] extra" in n for n in present["data"]["notes"])
    # The install the demo names is the one the extra's own refusal names.
    monkeypatch.setattr(dagster_dependency, "missing_distributions", lambda: ["x"])
    with pytest.raises(dagster_dependency.DagsterDependencyError) as refused:
        dagster_dependency.ensure_available()
    assert INSTALL_COMMAND in str(refused.value)


def test_the_install_step_follows_this_environment_s_own_detection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    monkeypatch.setattr(dagster_dependency, "missing_distributions", _REAL_MISSING)
    payload = _demo(tmp_path, capsys)
    named = INSTALL_COMMAND in [s["command"] for s in payload["data"]["next_steps"]]
    assert named is bool(_REAL_MISSING())


# --- G: the dg dev line -------------------------------------------------------------


def test_dg_dev_names_the_demo_s_dagster_home_whatever_the_environment_sets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys
):
    """`DAGSTER_HOME` already set elsewhere: the printed command sets the
    demo's for its own run, and the demo writes nothing in the other one."""

    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.setenv("DAGSTER_HOME", str(elsewhere))
    root = tmp_path / "root"
    root.mkdir()

    payload = _demo(root, capsys)
    words = shlex.split(_step(payload, " dev --target-path ")["command"])

    assert words[0].startswith("PATH=")
    assert words[1].startswith("DAGSTER_HOME=")
    home = Path(words[1].removeprefix("DAGSTER_HOME="))
    assert home.is_absolute()
    assert home == (root / DAGSTER_HOME_DIR).resolve()
    assert (home / "dagster.yaml").is_file()
    assert Path(words[2]).stem == "dg"
    assert words[3:] == [
        "dev",
        "--target-path",
        (root / ORCHESTRATION_DIR).as_posix(),
    ]
    assert list(elsewhere.iterdir()) == []


def _fake_dg(folder: Path) -> Path:
    folder.mkdir(parents=True)
    dg = folder / "dg"
    dg.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$(command -v dbt)" "$DAGSTER_HOME" "$@"\n',
        encoding="utf-8",
    )
    dg.chmod(0o755)
    dbt = folder / "dbt"
    dbt.write_text("#!/bin/sh\n", encoding="utf-8")
    dbt.chmod(0o755)
    return dg


@pytest.mark.skipif(os.name == "nt", reason="runs the line through a POSIX shell")
def test_dg_dev_runs_the_dg_beside_dex_and_finds_its_dbt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """The line run by a shell whose `PATH` holds neither `dg` nor `dbt`, as
    after a `uv tool install` (#1897), with a space in every path."""

    dg = _fake_dg(tmp_path / "uv tools" / "bin")
    monkeypatch.setattr(load_check, "dg_executable", lambda: dg)
    home, location = tmp_path / "my home", tmp_path / "my project"

    done = subprocess.run(  # noqa: S603  (a fixed shell, the line under test)
        ["/bin/sh", "-c", dg_dev_command(location, home)],
        env={"PATH": "/usr/bin:/bin"},
        capture_output=True,
        text=True,
        check=True,
    )

    assert done.stdout.splitlines() == [
        str(dg.with_name("dbt")),
        str(home),
        "dev",
        "--target-path",
        str(location),
    ]


@pytest.mark.skipif(os.name == "nt", reason="reads PATH as POSIX does")
def test_dg_dev_falls_back_to_the_dg_on_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """`pip install --user` puts `dg` apart from the interpreter; with none
    anywhere, the line names where the install before it puts one."""

    beside = tmp_path / "python" / "dg"
    monkeypatch.setattr(load_check, "dg_executable", lambda: beside)
    monkeypatch.setenv("PATH", str(tmp_path / "scripts"))
    assert f" {beside} dev " in dg_dev_command(tmp_path, tmp_path)

    found = _fake_dg(tmp_path / "scripts")
    pending = dg_dev_command(tmp_path, tmp_path, install_pending=True)
    assert f" {beside} dev " in pending
    command = dg_dev_command(tmp_path, tmp_path)
    assert f" {found} dev " in command
    assert command.startswith(f'PATH={found.parent}:"$PATH" ')


def test_a_windows_drive_does_not_split_the_path_entry():
    entry = demo_orchestration._path_entry
    assert entry(PureWindowsPath("C:/Users/a b/Scripts")) == "/c/Users/a b/Scripts"
    assert entry(PurePosixPath("/opt/dex/bin")) == "/opt/dex/bin"


def test_a_path_with_spaces_and_non_ascii_round_trips_through_every_file(
    tmp_path: Path, capsys
):
    """The demo run from such a path: the profile names the warehouse by it,
    and the printed `dg dev` splits back into it, on every platform."""

    root = tmp_path / "d\u00e9mo r\u00f6\u00f6t"
    root.mkdir()
    payload = _demo(root, capsys)

    profile = yaml.safe_load((root / PROFILES).read_text(encoding="utf-8"))
    path = profile["analytics"]["outputs"]["prod"]["path"]
    assert Path(path) == (root / DEMO_FILENAME).resolve()
    assert "\\" not in path
    words = shlex.split(_step(payload, " dev --target-path ")["command"])
    assert (
        Path(words[1].removeprefix("DAGSTER_HOME="))
        == (root / DAGSTER_HOME_DIR).resolve()
    )
    assert Path(words[-1]) == root / ORCHESTRATION_DIR


def test_every_orchestration_file_is_written_with_forward_slashes_and_lf(
    tmp_path: Path, capsys
):
    """How the writer meets Windows: every path it reports and every path it
    writes into a file is spelled with forward slashes, and every file has LF
    line endings, whatever the platform."""

    payload = _demo(tmp_path, capsys)
    for path in payload["data"]["created"]:
        assert "\\" not in path
        if path.startswith((ORCHESTRATION_DIR, DAGSTER_HOME_DIR)):
            raw = (tmp_path / path).read_bytes()
            assert b"\r" not in raw, path
            assert b"\\" not in raw, path
    defs = yaml.safe_load((tmp_path / DEFS).read_text(encoding="utf-8"))
    assert defs["attributes"]["project"]["project_dir"].endswith("/../dbt")


def test_a_config_above_that_names_an_orchestration_path_is_left_alone(
    tmp_path: Path, capsys
):
    """A repository whose committed config already names `orchestration.path`:
    the demo writes its warehouse alone, names no `dg dev`, and leaves that
    config and its folder as they were. Its pair is any clean run."""

    (tmp_path / ".git").mkdir()
    (tmp_path / ".dex").mkdir()
    committed = tmp_path / ".dex" / "config.yml"
    committed.write_text(
        "connector: duckdb\nduckdb:\n  path: prod.duckdb\n"
        "orchestration:\n  vendor: dagster\n  path: orchestration\n",
        encoding="utf-8",
    )
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "scratch").mkdir()
    before = committed.read_bytes()

    payload = _run(
        ["--repo-root", str(tmp_path), "demo", "scratch/shop.duckdb"], capsys
    )

    assert payload["status"] == "ok"
    assert payload["data"]["created"] == ["scratch/shop.duckdb"]
    assert committed.read_bytes() == before
    assert list((tmp_path / "orchestration").iterdir()) == []
    assert not (tmp_path / "scratch" / DEMO_DIR).exists()
    assert not any(
        " dev --target-path " in s["command"] for s in payload["data"]["next_steps"]
    )


def test_the_next_steps_name_dg_dev_the_incident_commands_and_both_settings(
    tmp_path: Path, capsys
):
    payload = _demo(tmp_path, capsys)
    commands = [s["command"] for s in payload["data"]["next_steps"]]
    rooted = f" --repo-root {shlex.quote(tmp_path.as_posix())}"
    assert commands[-6:-4] == [
        f"dex maintain incidents{rooted}",
        f"dex maintain diagnose{rooted}",
    ]
    assert " DAGSTER_HOME=" in commands[-4]
    assert " dev --target-path " in commands[-4]
    assert commands[-3] == (
        f"dex config set orchestration.instance.url {INSTANCE_URL}{rooted}"
    )
    assert commands[-2] == f"dex config set orchestration.vendor dagster{rooted}"
    # A plan's build through Dagster reads its parents from dev (#1974).
    assert commands[-1] == f"dex transform build --target dev{rooted}"
    assert (
        INSTANCE_URL.rsplit("/", 1)[0] in _step(payload, " dev --target-path ")["shows"]
    )
    # Dagster creates the automation sensor stopped, and moves off a port that
    # is taken: both are said where the user needs them.
    assert (
        "default_automation_condition_sensor"
        in _step(payload, " dev --target-path ")["shows"]
    )
    shows = _step(payload, "orchestration.instance.url")["shows"]
    assert "port 3000" in shows and "another port" in shows
