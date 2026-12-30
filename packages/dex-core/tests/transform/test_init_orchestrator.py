"""`transform init --orchestrator dagster` (#1722): the orchestration project as
create diffs, adoption of an existing `dg` project, and `dex init`'s offer.

Every guarantee is a pair: a case built to break it, which is refused (or
caught), and a case built to hold it, which passes. Nothing here imports
Dagster; what Dagster and dbt make of the files is proved under the
orchestration fixture (`tests/orchestration/test_init_scaffold.py`).
"""

from __future__ import annotations

import errno
import hashlib
import json
import os
import re
import shlex
import signal
import sys
import tomllib
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.orchestration_schedule import (
    ScheduleFileError,
    load_schedule,
)
from exmergo_dex_core.orchestration_templates import (
    DEX_COMPONENT_TYPE,
    component_file_problems,
)
from exmergo_dex_core.transform import orchestration_init as scaffold_mod

PACKAGE_ROOT = Path(__file__).resolve().parents[2]


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    return rc, json.loads(out)


def _init(root: Path, capsys, *extra: str) -> tuple[int, dict]:
    return _run(["--repo-root", str(root), "transform", "init", *extra], capsys)


def _dbt_project(
    root: Path,
    *,
    folder: str = "analytics",
    name: str = "analytics",
    config: str | None = None,
) -> None:
    """A dbt project the repository already has, and the config naming it."""

    project = root / folder
    project.mkdir(parents=True, exist_ok=True)
    (project / "dbt_project.yml").write_text(
        f"name: {json.dumps(name)}\nprofile: analytics\n", encoding="utf-8"
    )
    (root / ".dex").mkdir(exist_ok=True)
    (root / ".dex" / "config.yml").write_text(
        config
        if config is not None
        else (
            "connector: duckdb\nduckdb:\n  path: w.duckdb\n"
            f"dbt_project_dir: {json.dumps(folder)}\n"
        ),
        encoding="utf-8",
    )


def _tree(root: Path) -> dict[str, bytes]:
    """Every file under ``root``, by its repository-relative path."""

    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in root.rglob("*")
        if p.is_file()
    }


def _defs(root: Path, envelope: dict) -> str:
    report = envelope["data"]["orchestration"]
    return (root / report["component"]).read_text(encoding="utf-8")


SCAFFOLD = (
    "orchestration/pyproject.toml",
    "orchestration/src/analytics/__init__.py",
    "orchestration/src/analytics/definitions.py",
    "orchestration/src/analytics/defs/__init__.py",
    "orchestration/src/analytics/defs/analytics/defs.yaml",
    "orchestration/dex_schedule.yml",
)


# --- the flag alone, against init on a new project (hostile 8) ----------------------


def test_the_flag_alone_scaffolds_around_the_existing_dbt_project(tmp_path, capsys):
    _dbt_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    data = envelope["data"]
    assert data["project_dir"] == "analytics"
    assert data["created"] == list(SCAFFOLD)
    assert {d["path"]: d["op"] for d in envelope["diffs"]} == dict.fromkeys(
        SCAFFOLD, "create"
    )
    after = _tree(tmp_path)
    # Only the scaffold is new; the dbt project and the config are untouched.
    assert {k: v for k, v in after.items() if k not in SCAFFOLD} == before
    report = data["orchestration"]
    assert report["mode"] == "scaffold"
    assert report["package"] == "analytics"
    assert report["schedule"] == "created"
    assert report["found"] == []
    # The connector the config commits names the dbt adapter's extra.
    assert data["connector"] == "duckdb" and data["connector_source"] == "config"
    pyproject = (tmp_path / "orchestration/pyproject.toml").read_text("utf-8")
    assert '"exmergo-dex-core[dagster,duckdb]' in pyproject


@pytest.mark.parametrize("orchestrator", [None, "dagster"])
def test_a_library_caller_scaffolds_through_the_engine(tmp_path, orchestrator):
    from exmergo_dex_core import DexEngine

    _dbt_project(tmp_path)
    with DexEngine(repo_root=tmp_path) as engine:
        if orchestrator is None:
            with pytest.raises(Exception, match="transform init needs"):
                engine.init_project("", orchestrator=orchestrator)
            assert not (tmp_path / "orchestration").exists()
            return
        result = engine.init_project("", orchestrator=orchestrator)
    assert result.orchestration["created"] == list(SCAFFOLD)
    assert all((tmp_path / rel).is_file() for rel in SCAFFOLD)


def test_the_flag_alone_with_no_dbt_project_is_refused(tmp_path, capsys):
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert envelope["reason"] == "request"
    assert "pass a name and a connector" in envelope["errors"][0]
    assert not list(tmp_path.rglob("*"))


def test_a_pinned_folder_with_no_dbt_project_is_refused(tmp_path, capsys):
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex" / "config.yml").write_text(
        "dbt_project_dir: nowhere\n", encoding="utf-8"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "names a folder with no dbt_project.yml" in envelope["errors"][0]
    assert not (tmp_path / "orchestration").exists()


@pytest.fixture
def no_warehouse(monkeypatch):
    """Init's content preflight degrades rather than opening a connection."""

    import exmergo_dex_core.connect as connect_mod

    def unreachable(**_kwargs):
        raise RuntimeError("no connection discovered")

    monkeypatch.setattr(connect_mod, "open_adapter", unreachable)


def test_a_new_project_and_its_orchestration_in_one_command(
    tmp_path, capsys, no_warehouse
):
    rc, envelope = _init(
        tmp_path,
        capsys,
        "analytics",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc == 0, envelope
    created = envelope["data"]["created"]
    assert "analytics/dbt_project.yml" in created
    assert set(SCAFFOLD) <= set(created)
    defs = yaml.safe_load(_defs(tmp_path, envelope))
    assert defs["attributes"]["project"] == "{{ context.project_root }}/../analytics"
    pyproject = tomllib.loads(
        (tmp_path / "orchestration/pyproject.toml").read_text(encoding="utf-8")
    )
    (requirement,) = pyproject["project"]["dependencies"]
    assert requirement.startswith("exmergo-dex-core[dagster,duckdb]")
    command = envelope["data"]["orchestration"]["config"]["command"]
    assert command and command in envelope["data"]["next"]


def test_a_name_on_an_existing_project_is_refused_and_writes_nothing(
    tmp_path, capsys, no_warehouse
):
    _dbt_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(
        tmp_path,
        capsys,
        "other",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc != 0
    assert "already exists" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_an_orchestration_refusal_leaves_a_new_dbt_project_unwritten(
    tmp_path, capsys, no_warehouse
):
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration" / "pyproject.toml").write_text(
        "[project]\nname = 'x'\n", encoding="utf-8"
    )
    rc, _ = _init(
        tmp_path,
        capsys,
        "analytics",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc != 0
    assert not (tmp_path / "analytics").exists()
    assert not (tmp_path / ".dex").exists()


# --- the --orchestrator value (hostile 7) ---------------------------------------------


@pytest.mark.parametrize("value", ["Dagster", "airflow", ""])
def test_only_dagster_is_accepted_and_the_refusal_names_it(tmp_path, capsys, value):
    _dbt_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", value)
    assert rc != 0
    assert envelope["reason"] == "request"
    assert envelope["errors"][0].startswith("--orchestrator takes dagster;")
    shown = "an empty value" if not value else f"'{value}'"
    assert f"; {shown} is not an orchestrator" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_dagster_is_accepted(tmp_path, capsys):
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope


def test_without_the_flag_init_writes_no_orchestration(tmp_path, capsys, no_warehouse):
    rc, envelope = _init(
        tmp_path, capsys, "analytics", "--connector", "duckdb", "--path", "w.duckdb"
    )
    assert rc == 0, envelope
    assert "orchestration" not in envelope["data"]
    assert not (tmp_path / "orchestration").exists()


# --- an existing Dagster project, and adoption (acceptance, hostile 3 and 4) ----------


def _dg_project(
    root: Path,
    folder: str = "orchestration",
    *,
    module: str = "pipelines",
    src: bool = True,
    defs_module: str | None = None,
    defs_folder: str = "defs",
    as_dg_toml: bool = False,
) -> None:
    base = root / folder
    base.mkdir(parents=True, exist_ok=True)
    project = f'root_module = "{module}"\n' + (
        f'defs_module = "{defs_module}"\n' if defs_module else ""
    )
    if as_dg_toml:
        (base / "dg.toml").write_text(
            f'directory_type = "project"\n\n[project]\n{project}', encoding="utf-8"
        )
    else:
        (base / "pyproject.toml").write_text(
            '[project]\nname = "pipelines"\n\n[tool.dg]\ndirectory_type = '
            f'"project"\n\n[tool.dg.project]\n{project}',
            encoding="utf-8",
        )
    package = base / ("src" if src else "") / module
    (package / defs_folder).mkdir(parents=True)
    (package / "__init__.py").write_text("# theirs\n", encoding="utf-8")
    (package / "definitions.py").write_text("# theirs\n", encoding="utf-8")
    (package / defs_folder / "other").mkdir()
    (package / defs_folder / "other" / "defs.yaml").write_text(
        "type: theirs.Component\n", encoding="utf-8"
    )


def _adopting(folder: str = "orchestration") -> str:
    return (
        "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
        f"orchestration:\n  path: {folder}\n"
    )


def test_an_existing_project_is_refused_naming_the_adoption_route(tmp_path, capsys):
    _dbt_project(tmp_path)
    _dg_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    message = envelope["errors"][0]
    assert "orchestration/pyproject.toml" in message
    assert "dex config set orchestration.path orchestration" in message
    assert _tree(tmp_path) == before


def test_no_existing_project_scaffolds(tmp_path, capsys):
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert (tmp_path / "orchestration/pyproject.toml").is_file()


def test_adoption_touches_only_the_new_defs_yaml(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path)
    (tmp_path / "orchestration" / "dex_schedule.yml").write_text(
        "version: 1\n", encoding="utf-8"
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    after = _tree(tmp_path)
    new = sorted(set(after) - set(before))
    assert new == ["orchestration/src/pipelines/defs/analytics/defs.yaml"]
    assert {k: after[k] for k in before} == before
    report = envelope["data"]["orchestration"]
    assert report["mode"] == "adopt"
    assert report["package"] == "pipelines"
    assert report["schedule"] == "kept"
    assert report["config"]["proposed"] == {"orchestration.vendor": "dagster"}
    assert [d["path"] for d in envelope["diffs"]] == new


@pytest.mark.parametrize("existing", ["defs.yaml", "defs.yml", "component.yaml"])
def test_adoption_never_overwrites_a_component_file(tmp_path, capsys, existing):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path)
    folder = tmp_path / "orchestration/src/pipelines/defs/analytics"
    folder.mkdir()
    (folder / existing).write_text("type: mine.Component\n", encoding="utf-8")
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert (
        f"orchestration/src/pipelines/defs/analytics/{existing} already exists"
        in envelope["errors"][0]
    )
    assert _tree(tmp_path) == before


def test_adoption_finds_the_defs_folder_as_dg_does(tmp_path, capsys):
    """No `src/`, a project file named dg.toml, and a defs module named in the
    config: the component lands where dg loads components from."""

    _dbt_project(tmp_path, config=_adopting("flows"))
    _dg_project(
        tmp_path,
        "flows",
        src=False,
        defs_module="pipelines.components",
        defs_folder="components",
        as_dg_toml=True,
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["created"] == [
        "flows/pipelines/components/analytics/defs.yaml"
    ]


def test_adoption_takes_the_definitions_folder_where_only_it_exists(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path, defs_folder="definitions")
    (tmp_path / "orchestration/src/pipelines/definitions.py").unlink()
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["created"] == [
        "orchestration/src/pipelines/definitions/analytics/defs.yaml"
    ]


def test_adoption_refuses_a_defs_module_that_is_a_file(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path, defs_module="pipelines.flat", defs_folder="unused")
    (tmp_path / "orchestration/src/pipelines/flat.py").write_text("", encoding="utf-8")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "flat.py is the project's defs module" in envelope["errors"][0]


def test_adoption_refuses_a_project_file_that_is_not_a_dg_project(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration/pyproject.toml").write_text(
        "[project]\nname = 'plain'\n", encoding="utf-8"
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "is not a dg project" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_adoption_refuses_a_dg_workspace(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path)
    pyproject = tmp_path / "orchestration/pyproject.toml"
    pyproject.write_text(
        pyproject.read_text("utf-8").replace('"project"', '"workspace"'),
        encoding="utf-8",
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "is not a dg project" in envelope["errors"][0]


def test_adoption_refuses_a_project_file_that_is_not_toml(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration/pyproject.toml").write_text(
        "[tool.dg\n", encoding="utf-8"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "cannot be read as TOML" in envelope["errors"][0]


def test_adoption_without_a_schedule_file_says_the_component_will_not_load(
    tmp_path, capsys
):
    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["orchestration"]["schedule"] == "absent"
    assert any("refuses to load until it does" in w for w in envelope["warnings"])
    assert not (tmp_path / "orchestration/dex_schedule.yml").exists()


# --- a partial earlier scaffold (hostile 5) -------------------------------------------


def test_a_partial_scaffold_keeps_what_exists_and_says_so(tmp_path, capsys):
    _dbt_project(tmp_path)
    schedule = tmp_path / "orchestration/dex_schedule.yml"
    schedule.parent.mkdir()
    edited = b"version: 1\r\nentries: []\r\n# mine\r\n"
    schedule.write_bytes(edited)
    stale = tmp_path / "orchestration/src/analytics/__init__.py"
    stale.parent.mkdir(parents=True)
    stale.write_bytes(b"STALE = True\n")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    report = envelope["data"]["orchestration"]
    assert report["found"] == [
        "orchestration/src/analytics/__init__.py",
        "orchestration/dex_schedule.yml",
    ]
    assert report["schedule"] == "kept"
    assert schedule.read_bytes() == edited
    assert stale.read_bytes() == b"STALE = True\n"
    assert set(envelope["data"]["created"]) == set(SCAFFOLD) - set(report["found"])


def test_a_clean_repository_finds_nothing(tmp_path, capsys):
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["orchestration"]["found"] == []


def test_a_partial_scaffold_with_a_component_file_is_refused(tmp_path, capsys):
    _dbt_project(tmp_path)
    folder = tmp_path / "orchestration/src/analytics/defs/analytics"
    folder.mkdir(parents=True)
    (folder / "defs.yml").write_text("type: x.Y\n", encoding="utf-8")
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "defs.yml already exists" in envelope["errors"][0]
    assert _tree(tmp_path) == before


# --- the package name (hostile 6) ----------------------------------------------


@pytest.mark.parametrize(
    ("dbt_name", "package", "reason"),
    [
        ("analytics", "analytics", None),
        ("my-Shop.v2", "my_shop_v2", "respelled"),
        ("Caf" + chr(0xE9) + "_Data", "cafe_data", "respelled"),
        (chr(0x6570) + chr(0x636E), "orchestration", "empty"),
        ("1shop", "orchestration_1shop", "leading_digit"),
        ("class", "class_orchestration", "keyword"),
        ("import", "import_orchestration", "keyword"),
        ("dagster", "dagster_orchestration", "shadows_module"),
        ("dbt", "dbt_orchestration", "shadows_module"),
        ("yaml", "yaml_orchestration", "shadows_module"),
        ("json", "json_orchestration", "shadows_module"),
        ("pytest", "pytest_orchestration", "shadows_module"),
    ],
)
def test_the_package_is_a_valid_identifier_that_shadows_nothing(
    dbt_name, package, reason
):
    import keyword

    found, why = scaffold_mod.package_name(dbt_name)
    assert (found, why) == (package, reason)
    assert found.isidentifier() and found.isascii()
    assert not keyword.iskeyword(found)
    assert found not in sys.stdlib_module_names
    assert found not in scaffold_mod.CODE_LOCATION_MODULES


@pytest.mark.parametrize("name", ["dagster", "dbt", "yaml", "exmergo_dex_core"])
def test_the_code_locations_own_modules_are_shadowed_with_nothing_installed(
    monkeypatch, name
):
    """The deployment that runs the code location has the `[dagster]` extra
    whatever the environment that scaffolds it has installed."""

    import importlib.metadata

    monkeypatch.setattr(importlib.metadata, "packages_distributions", lambda: {})
    assert scaffold_mod.package_name(name) == (
        f"{name}_orchestration",
        "shadows_module",
    )
    assert scaffold_mod.package_name("analytics") == ("analytics", None)


def test_a_renamed_package_is_reported_and_used_throughout(tmp_path, capsys):
    _dbt_project(tmp_path, name="dbt")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    report = envelope["data"]["orchestration"]
    assert report["package"] == "dbt_orchestration"
    assert report["package_renamed"] == {"from": "dbt", "reason": "shadows_module"}
    pyproject = tomllib.loads(
        (tmp_path / "orchestration/pyproject.toml").read_text(encoding="utf-8")
    )
    assert pyproject["tool"]["dg"]["project"]["root_module"] == "dbt_orchestration"
    assert (
        tmp_path / "orchestration/src/dbt_orchestration/defs/dbt_orchestration"
    ).is_dir()


def test_a_dbt_project_that_is_not_yaml_is_refused(tmp_path, capsys):
    _dbt_project(tmp_path)
    (tmp_path / "analytics/dbt_project.yml").write_text(
        "name: [unclosed\n", encoding="utf-8"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "dbt_project.yml cannot be read" in envelope["errors"][0]
    assert not (tmp_path / "orchestration").exists()


def test_a_dbt_project_with_no_name_is_refused(tmp_path, capsys):
    _dbt_project(tmp_path)
    (tmp_path / "analytics/dbt_project.yml").write_text(
        "profile: analytics\n", encoding="utf-8"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "names no project" in envelope["errors"][0]


# --- what it proposes (hostile 9) -----------------------------------------------------


def test_both_settings_are_proposed_and_never_written(tmp_path, capsys):
    _dbt_project(tmp_path)
    config = (tmp_path / ".dex/config.yml").read_bytes()
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    proposal = envelope["data"]["orchestration"]["config"]
    assert proposal["written"] == {}
    assert proposal["proposed"] == {
        "orchestration.vendor": "dagster",
        "orchestration.path": "orchestration",
    }
    assert proposal["command"] == (
        "dex config set orchestration.vendor dagster orchestration.path orchestration"
    )
    assert (tmp_path / ".dex/config.yml").read_bytes() == config
    assert proposal["command"] in envelope["data"]["next"]


def test_settings_the_config_already_writes_are_surfaced_and_not_proposed(
    tmp_path, capsys
):
    _dbt_project(
        tmp_path,
        folder="analytics",
        config=(
            "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
            "orchestration:\n  vendor: Dagster\n  path: 'pipelines/'\n"
        ),
    )
    config = (tmp_path / ".dex/config.yml").read_bytes()
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    proposal = envelope["data"]["orchestration"]["config"]
    assert proposal["written"] == {
        "orchestration.vendor": "dagster",
        "orchestration.path": "pipelines",
    }
    assert proposal["proposed"] == {}
    assert proposal["command"] is None
    assert (tmp_path / "pipelines/pyproject.toml").is_file()
    assert (tmp_path / ".dex/config.yml").read_bytes() == config


_CRLF_BOM_CONFIG = (
    chr(0xFEFF) + "connector: duckdb\r\n"
    "duckdb:\r\n"
    "  path: w.duckdb\r\n"
    "dbt_project_dir: analytics\r\n"
    "orchestration:\r\n"
    "  default_schedule:\r\n"
    "    cron: '0 5 * * *'\r\n"
    "    tz: UTC\r\n"
)


def test_a_crlf_bom_config_is_left_as_it_is_and_the_proposal_keeps_its_bytes(
    tmp_path, capsys
):
    text = _CRLF_BOM_CONFIG
    _dbt_project(tmp_path)
    (tmp_path / ".dex/config.yml").write_bytes(text.encode("utf-8"))
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert (tmp_path / ".dex/config.yml").read_bytes() == text.encode("utf-8")
    proposal = envelope["data"]["orchestration"]["config"]
    assert set(proposal["proposed"]) == {"orchestration.vendor", "orchestration.path"}
    assert proposal["by_hand"] is False
    # Taking the proposal edits the file in place: CRLF and the BOM are kept.
    argv = shlex.split(proposal["command"])[1:]
    rc, confirmed = _run(["--repo-root", str(tmp_path), *argv, "--confirm"], capsys)
    assert rc == 0, confirmed
    taken = (tmp_path / ".dex/config.yml").read_bytes().decode("utf-8")
    assert taken.startswith(chr(0xFEFF))
    assert "\n" not in taken.replace("\r\n", "")
    assert taken.startswith(text[: text.index("orchestration:")])
    from exmergo_dex_core.config import load_config

    loaded = load_config(tmp_path)
    assert loaded.orchestration.vendor == "dagster"
    assert loaded.orchestration.path == "orchestration"


def test_an_anchored_config_gets_the_keys_to_add_by_hand_and_no_command(
    tmp_path, capsys
):
    """`dex config set` refuses a config with an anchor or alias, so a command
    it would refuse is not proposed: the keys are named for a person to add."""

    text = _CRLF_BOM_CONFIG.replace("duckdb:\r\n", "duckdb: &warehouse\r\n")
    _dbt_project(tmp_path)
    (tmp_path / ".dex/config.yml").write_bytes(text.encode("utf-8"))
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    proposal = envelope["data"]["orchestration"]["config"]
    assert proposal["by_hand"] is True
    assert proposal["command"] is None
    assert any(
        "add orchestration.vendor: dagster and orchestration.path: orchestration "
        "to it by hand" in w
        for w in envelope["warnings"]
    )
    assert (tmp_path / ".dex/config.yml").read_bytes() == text.encode("utf-8")
    # What it would have proposed is what config set refuses.
    rc, refused = _run(
        [
            "--repo-root",
            str(tmp_path),
            "config",
            "set",
            "orchestration.vendor",
            "dagster",
            "--confirm",
        ],
        capsys,
    )
    assert rc != 0 and "anchor or alias" in refused["errors"][0]


def test_with_a_name_an_anchored_config_is_refused_before_anything_is_written(
    tmp_path, capsys, no_warehouse
):
    """With a name, init writes the dbt project's keys into the config, so the
    anchor guard refuses the file first, as plain `transform init` does; the
    by-hand proposal is the flag alone's."""

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(
        "connector: duckdb\nduckdb: &warehouse\n  path: w.duckdb\n",
        encoding="utf-8",
    )
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    rc, envelope = _init(tmp_path, capsys, *_COMBINED)
    assert rc != 0
    assert "anchor or alias" in envelope["errors"][0]
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


# --- orchestration.vendor where the skill wrapper receives it -------------------


def _wrapper():
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "_dex_skill_wrapper_1722",
        PACKAGE_ROOT.parents[1] / "skills" / "transform" / "scripts" / "run.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("taken", [False, True])
def test_the_proposed_vendor_selects_the_dagster_extra_once_taken(
    tmp_path, capsys, monkeypatch, taken
):
    """Until the proposal is taken the wrappers install no Dagster; once it is,
    every command in the project resolves the `[dagster]` extra."""

    (tmp_path / ".git").mkdir()
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    if taken:
        argv = shlex.split(envelope["data"]["orchestration"]["config"]["command"])
        rc, confirmed = _run(
            ["--repo-root", str(tmp_path), *argv[1:], "--confirm"], capsys
        )
        assert rc == 0, confirmed
    monkeypatch.chdir(tmp_path / "orchestration")
    wrapper = _wrapper()
    extras = wrapper._extras(["transform", "build"])
    assert ("dagster" in extras) is taken
    assert extras[0] == "duckdb"


# --- dex init's offer (hostile 10) ----------------------------------------------------


def _dex_init(root: Path, capsys) -> dict:
    rc, envelope = _run(
        [
            "--repo-root",
            str(root),
            "init",
            "analytics",
            "--mode",
            "demo",
            "--no-elementary",
            "--no-interactive",
        ],
        capsys,
    )
    assert rc == 0, envelope
    return envelope


def test_dex_init_lists_the_offer_and_writes_none_of_it(tmp_path, capsys):
    envelope = _dex_init(tmp_path, capsys)
    offer = envelope["data"]["orchestration"]
    assert offer == {
        "offer": "listed",
        "vendor": "dagster",
        "path": "orchestration",
        "command": "dex transform init --orchestrator dagster",
    }
    assert offer["command"] in [s["command"] for s in envelope["data"]["next_steps"]]
    assert not (tmp_path / "orchestration").exists()
    config = yaml.safe_load((tmp_path / ".dex/config.yml").read_text(encoding="utf-8"))
    assert "orchestration" not in config


def test_taking_dex_inits_offer_writes_the_project(tmp_path, capsys):
    envelope = _dex_init(tmp_path, capsys)
    argv = shlex.split(envelope["data"]["orchestration"]["command"])[1:]
    rc, taken = _run(["--repo-root", str(tmp_path), *argv], capsys)
    assert rc == 0, taken
    assert (tmp_path / "orchestration/pyproject.toml").is_file()
    assert (tmp_path / "orchestration/dex_schedule.yml").is_file()


def test_dex_init_offers_nothing_where_a_project_exists(tmp_path, capsys):
    _dg_project(tmp_path)
    envelope = _dex_init(tmp_path, capsys)
    assert envelope["data"]["orchestration"]["offer"] == "not_offered"
    assert envelope["data"]["orchestration"]["reason_code"] == "present"
    commands = [s["command"] for s in envelope["data"]["next_steps"]]
    assert "dex transform init --orchestrator dagster" not in commands


# --- what it writes: defs.yaml against #1787's rules (hostile 11) ---------------------


def declarative_problems(text: str) -> list[str]:
    """What keeps a component file from reading as declarative: one document,
    no tag, no anchor or alias, the Dex component's type, and only the
    templates the component admits (no credential-like variable)."""

    problems: list[str] = []
    documents = list(yaml.compose_all(text, Loader=yaml.SafeLoader))
    if len(documents) != 1:
        problems.append("documents")
    for event in yaml.parse(text, Loader=yaml.SafeLoader):
        if isinstance(event, yaml.AliasEvent) or getattr(event, "anchor", None):
            problems.append("anchor")
        tag = getattr(event, "tag", None)
        implicit = getattr(event, "implicit", True)
        explicit_tag = tag is not None and (
            implicit is False or implicit == (False, False)
        )
        if explicit_tag and not isinstance(event, yaml.DocumentStartEvent):
            problems.append("tag")
    for document in yaml.safe_load_all(text):
        if not isinstance(document, dict) or document.get("type") != DEX_COMPONENT_TYPE:
            problems.append("type")
            continue
        problems += [p.code for p in component_file_problems(document)]
    return problems


@pytest.mark.parametrize("prod", [None, "prod"])
def test_the_scaffolds_defs_yaml_reads_as_declarative(tmp_path, capsys, prod):
    config = (
        "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
    )
    if prod:
        config += f"dbt_prod_target: {prod}\n"
    _dbt_project(tmp_path, config=config)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    text = _defs(tmp_path, envelope)
    assert declarative_problems(text) == []
    target = yaml.safe_load(text)["attributes"]["target"]
    assert target == (prod or "{{ env.DBT_TARGET }}")
    assert envelope["data"]["orchestration"]["target"]["source"] == (
        "dbt_prod_target" if prod else "environment"
    )
    # Where it reads DBT_TARGET, the deployment is told to set it.
    warned = any("a deployment sets DBT_TARGET" in w for w in envelope["warnings"])
    assert warned is (prod is None)


@pytest.mark.parametrize(
    ("text", "problem"),
    [
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\n---\ntype: x\n",
            "documents",
        ),
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\nattributes:\n"
            "  target: !!str prod\n",
            "tag",
        ),
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\nattributes:\n"
            "  target: &t prod\n  project: *t\n",
            "anchor",
        ),
        ("type: dagster_dbt.DbtProjectComponent\nattributes: {}\n", "type"),
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\nattributes:\n"
            "  target: '{{ env.DBT_PASSWORD }}'\n",
            "env_name",
        ),
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\nattributes:\n"
            "  target: '{{ env.HOME }}'\n",
            "env_name",
        ),
        (
            "type: exmergo_dex_core.dagster.DexDbtProjectComponent\nattributes:\n"
            "  project: '{{ project_root }}/../dbt'\n",
            "not_allowed",
        ),
    ],
)
def test_a_component_file_off_the_rules_is_caught(text, problem):
    assert problem in declarative_problems(text)


# --- pyproject.toml against the [dagster] extra and the lock (hostile 12) ------------


def _locked() -> dict[str, str]:
    lock = tomllib.loads((PACKAGE_ROOT / "uv.lock").read_text(encoding="utf-8"))
    return {p["name"]: p.get("version") for p in lock["package"]}


def resolution_problems(pyproject_text: str, released: str | None) -> list[str]:
    """What keeps the code location's dependencies from resolving to what this
    engine's lock installs: an extra the engine does not have, a pin on another
    engine than the running release, or any other requirement the locked
    version does not satisfy."""

    from packaging.requirements import Requirement

    engine = tomllib.loads((PACKAGE_ROOT / "pyproject.toml").read_text("utf-8"))
    extras = set(engine["project"]["optional-dependencies"])
    locked = _locked()
    problems: list[str] = []
    document = tomllib.loads(pyproject_text)
    for raw in document["project"]["dependencies"]:
        requirement = Requirement(raw)
        name = requirement.name.lower().replace("_", "-")
        if name == "exmergo-dex-core":
            problems += [f"extra:{e}" for e in sorted(requirement.extras - extras)]
            if str(requirement.specifier) != (f"=={released}" if released else ""):
                problems.append("engine_pin")
            continue
        version = locked.get(name)
        if version is None or not requirement.specifier.contains(version):
            problems.append(f"unlocked:{name}")
    return problems


@pytest.mark.parametrize("released", [None, "1.19.5"])
def test_the_scaffolds_dependencies_resolve_against_the_lock(
    tmp_path, capsys, monkeypatch, released
):
    monkeypatch.setattr(scaffold_mod, "released_version", lambda: released)
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    text = (tmp_path / "orchestration/pyproject.toml").read_text(encoding="utf-8")
    assert resolution_problems(text, released) == []
    if released is None:
        assert any(
            "names exmergo-dex-core without a version" in w
            for w in envelope["warnings"]
        )


@pytest.mark.parametrize(
    ("dependencies", "problem"),
    [
        ('["exmergo-dex-core[dagster,warp]"]', "extra:warp"),
        ('["exmergo-dex-core[dagster]==0.0.1"]', "engine_pin"),
        ('["exmergo-dex-core[dagster]", "dagster==1.12.0"]', "unlocked:dagster"),
        (
            '["exmergo-dex-core[dagster]", "not-in-the-lock>=1"]',
            "unlocked:not-in-the-lock",
        ),
    ],
)
def test_a_scaffold_whose_pins_diverge_does_not_resolve(dependencies, problem):
    text = f'[project]\nname = "x"\ndependencies = {dependencies}\n'
    assert problem in resolution_problems(text, None)


def test_the_dagster_extras_own_pins_resolve_against_the_lock():
    from packaging.requirements import Requirement

    engine = tomllib.loads((PACKAGE_ROOT / "pyproject.toml").read_text("utf-8"))
    locked = _locked()
    for raw in engine["project"]["optional-dependencies"]["dagster"]:
        requirement = Requirement(raw)
        assert requirement.specifier.contains(locked[requirement.name]), raw


def test_requirement_names_the_connector_and_the_release():
    assert (
        scaffold_mod.requirement("duckdb", "1.2.3")
        == "exmergo-dex-core[dagster,duckdb]==1.2.3"
    )
    assert scaffold_mod.requirement(None, None) == "exmergo-dex-core[dagster]"


@pytest.mark.parametrize(
    ("version", "released"),
    [
        ("1.19.5", "1.19.5"),
        ("1.19.6.dev3+gabc", None),
        ("1.20.0rc1", None),
        (None, None),
        ("not a version", None),
    ],
)
def test_only_a_release_is_pinned(monkeypatch, version, released):
    import exmergo_dex_core.engine_version as engine_version

    monkeypatch.setattr(engine_version, "running_version", lambda: version)
    assert scaffold_mod.released_version() == released


def test_a_repository_with_no_connector_names_only_the_dagster_extra(tmp_path, capsys):
    _dbt_project(tmp_path, config="dbt_project_dir: analytics\n")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    text = (tmp_path / "orchestration/pyproject.toml").read_text(encoding="utf-8")
    assert '"exmergo-dex-core[dagster]' in text
    assert any("no connector is committed" in w for w in envelope["warnings"])


# --- the dbt project path, and the files' bytes (hostile 13 and 15) -------------------


@pytest.mark.parametrize(
    ("folder", "expected"),
    [
        ("analytics", "../analytics"),
        ("my dbt project", "../my dbt project"),
        (".", ".."),
    ],
)
def test_the_dbt_project_path_is_relative_to_the_project_root(
    tmp_path, capsys, folder, expected
):
    _dbt_project(tmp_path, folder=folder)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    project = yaml.safe_load(_defs(tmp_path, envelope))["attributes"]["project"]
    assert project == "{{ context.project_root }}/" + expected
    remainder = project.removeprefix("{{ context.project_root }}/")
    assert not Path(remainder).is_absolute() and not re.match(r"[A-Za-z]:", remainder)
    resolved = (tmp_path / "orchestration" / remainder).resolve()
    assert resolved == (tmp_path / folder).resolve()


def test_every_file_is_lf_and_every_path_uses_forward_slashes(tmp_path, capsys):
    _dbt_project(tmp_path, folder="models dir")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    for rel in envelope["data"]["created"]:
        assert "\\" not in rel
        data = (tmp_path / rel).read_bytes()
        assert b"\r" not in data, rel
    defs = _defs(tmp_path, envelope)
    assert "\\" not in defs
    for value in yaml.safe_load(defs)["attributes"].values():
        assert "\\" not in value


# --- the empty schedule file (hostile 14, read without Dagster) -----------------------


def test_the_empty_schedule_is_a_valid_schedule():
    schedule = load_schedule(scaffold_mod.EMPTY_SCHEDULE)
    assert schedule.entries == () and schedule.jobs == ()
    assert (
        schedule.sha256
        == hashlib.sha256(scaffold_mod.EMPTY_SCHEDULE.encode("utf-8")).hexdigest()
    )


@pytest.mark.parametrize(
    "text", ["version: 2\nentries: []\n", "entries: []\n", "# {{ x }}\nversion: 1\n"]
)
def test_a_malformed_schedule_is_refused(text):
    with pytest.raises(ScheduleFileError):
        load_schedule(text)


# --- where it writes (hostile 1 and 2) -----------------------------------------


@pytest.mark.parametrize("path", ["/abs/orchestration", "../outside", "a\\\\b", "."])
def test_an_orchestration_path_outside_the_repository_is_refused(
    tmp_path, capsys, path
):
    _dbt_project(
        tmp_path,
        config=(
            "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
            f"orchestration:\n  path: {json.dumps(path)}\n"
        ),
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert envelope["reason"] == "configuration"
    assert _tree(tmp_path) == before


def test_a_plain_relative_orchestration_path_is_written_there(tmp_path, capsys):
    _dbt_project(
        tmp_path,
        config=(
            "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
            "orchestration:\n  path: deploy/dagster\n"
        ),
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert (tmp_path / "deploy/dagster/pyproject.toml").is_file()
    defs = yaml.safe_load(_defs(tmp_path, envelope))
    assert defs["attributes"]["project"] == "{{ context.project_root }}/../../analytics"


def _symlink(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("this host cannot create a symbolic link")


@pytest.mark.parametrize("written", [False, True])
def test_an_orchestration_folder_linked_out_of_the_repository_is_refused(
    tmp_path, capsys, written
):
    repo = tmp_path / "repo"
    outside = tmp_path / "outside"
    outside.mkdir()
    config = (
        "connector: duckdb\nduckdb:\n  path: w.duckdb\ndbt_project_dir: analytics\n"
    )
    if written:
        config += "orchestration:\n  path: orchestration\n"
    _dbt_project(repo, config=config)
    _symlink(repo / "orchestration", outside)
    rc, envelope = _init(repo, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "outside the repository through a symbolic link" in envelope["errors"][0]
    assert not list(outside.iterdir())


def test_an_orchestration_folder_linked_into_dex_state_is_refused(tmp_path, capsys):
    _dbt_project(tmp_path)
    (tmp_path / ".dex" / "inner").mkdir()
    _symlink(tmp_path / "orchestration", tmp_path / ".dex" / "inner")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "inside .dex/ through a symbolic link" in envelope["errors"][0]
    assert not list((tmp_path / ".dex" / "inner").iterdir())


def test_a_folder_inside_the_project_linked_out_of_the_repository_is_refused(
    tmp_path, capsys
):
    """The folder itself is inside the repository; its `src` is a link out of
    it. Every file is checked, not only the folder."""

    repo = tmp_path / "repo"
    outside = tmp_path / "outside"
    outside.mkdir()
    _dbt_project(repo)
    (repo / "orchestration").mkdir()
    _symlink(repo / "orchestration" / "src", outside)
    before = _tree(repo)
    rc, envelope = _init(repo, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "outside the repository" in envelope["errors"][0]
    assert not list(outside.iterdir())
    assert _tree(repo) == before


def test_an_orchestration_path_that_is_a_file_is_refused(tmp_path, capsys):
    _dbt_project(tmp_path)
    (tmp_path / "orchestration").write_text("", encoding="utf-8")
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "orchestration is a file" in envelope["errors"][0]


@pytest.mark.parametrize(
    "repo", ["with spaces", "n" + chr(0xF6) + "n-" + chr(0xE4) + "scii " + chr(0x6570)]
)
def test_a_repository_at_an_awkward_path_scaffolds(tmp_path, capsys, repo):
    root = tmp_path / repo
    _dbt_project(root)
    rc, envelope = _init(root, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert all((root / rel).is_file() for rel in SCAFFOLD)


def test_a_repository_named_in_another_case_scaffolds_on_disk(tmp_path, capsys):
    root = tmp_path / "Repo"
    _dbt_project(root)
    other = tmp_path / "rEPO"
    if not other.exists():
        pytest.skip("a case-sensitive filesystem: another case is another folder")
    rc, envelope = _init(other, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert all((root / rel).is_file() for rel in SCAFFOLD)


def test_a_path_near_the_windows_limit_is_written_whole_or_not_at_all(tmp_path, capsys):
    deepest = max(len(rel) for rel in SCAFFOLD)
    room = 262 - len(str(tmp_path)) - deepest - 2
    if room < 1:
        pytest.skip("the temporary folder is already too deep")
    root = tmp_path / ("r" * min(room, 200))
    _dbt_project(root)
    rc, envelope = _init(root, capsys, "--orchestrator", "dagster")
    written = [rel for rel in SCAFFOLD if (root / rel).exists()]
    if rc == 0:
        assert written == list(SCAFFOLD)
    else:
        assert written == []
        assert "nothing of it was kept" in envelope["errors"][0]
        assert not (root / "orchestration").exists()


def test_a_write_that_fails_part_way_keeps_nothing(tmp_path, capsys):
    _dbt_project(tmp_path)
    # `defs` is a file, so the fourth file cannot be written: the three before it
    # and every folder made for them are removed again.
    blocker = tmp_path / "orchestration/src/analytics/defs"
    blocker.parent.mkdir(parents=True)
    blocker.write_text("", encoding="utf-8")
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "nothing of it was kept" in envelope["errors"][0]
    assert _tree(tmp_path) == before
    assert sorted(p.name for p in (tmp_path / "orchestration").rglob("*")) == [
        "analytics",
        "defs",
        "src",
    ]


def test_a_write_that_succeeds_keeps_everything(tmp_path, capsys):
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert all((tmp_path / rel).is_file() for rel in SCAFFOLD)


def test_a_path_too_long_is_named():
    import errno

    assert scaffold_mod._too_long(OSError(errno.ENAMETOOLONG, "File name too long"))
    assert not scaffold_mod._too_long(OSError(13, "Permission denied"))
    # Windows reports a path past its limit as a missing path (3) or a bad
    # name (206), not as ENAMETOOLONG.
    for code in (3, 206):
        windows = OSError(2, "The system cannot find the path specified")
        windows.winerror = code
        assert scaffold_mod._too_long(windows)


def test_a_refusal_names_a_link_only_where_one_is_followed(tmp_path):
    """The path as written leaves the repository: no link is involved, so the
    refusal does not blame one (the linked cases above say it does)."""

    from exmergo_dex_core.errors import RequestError

    with pytest.raises(RequestError) as caught:
        scaffold_mod._inside(tmp_path, "../elsewhere/defs.yaml")
    assert "outside the repository" in str(caught.value)
    assert "symbolic link" not in str(caught.value)


# --- with a name, the dbt project and the orchestration project are one write ---------


def test_with_a_name_a_failed_orchestration_write_keeps_the_dbt_project_unwritten(
    tmp_path, capsys, no_warehouse
):
    """The orchestration write fails at its fourth file (`defs` is a file): the
    dbt project and `.dex/config.yml` are not written either. The holding case
    is `test_a_new_project_and_its_orchestration_in_one_command`."""

    blocker = tmp_path / "orchestration/src/analytics/defs"
    blocker.parent.mkdir(parents=True)
    blocker.write_text("", encoding="utf-8")
    before = _tree(tmp_path)
    rc, envelope = _init(
        tmp_path,
        capsys,
        "analytics",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc != 0
    assert "nothing of it was kept" in envelope["errors"][0]
    assert _tree(tmp_path) == before
    assert not (tmp_path / "analytics").exists()
    assert not (tmp_path / ".dex").exists()


def test_a_dbt_project_write_that_fails_takes_the_orchestration_project_back(
    tmp_path, capsys, no_warehouse, monkeypatch
):
    from exmergo_dex_core.transform import init as init_mod

    def fails(repo_root, scaffold):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(init_mod, "write_scaffold", fails)
    rc, _ = _init(
        tmp_path,
        capsys,
        "analytics",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc != 0
    assert not (tmp_path / "orchestration").exists()


# --- with the flag alone, the flags that do nothing are refused -----------------------


@pytest.mark.parametrize("connector", ["bogus", "DuckDB"])
def test_the_flag_alone_refuses_a_connector_that_is_not_one(
    tmp_path, capsys, connector
):
    _dbt_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(
        tmp_path, capsys, "--connector", connector, "--orchestrator", "dagster"
    )
    assert rc != 0
    assert envelope["reason"] == "request"
    assert f"unknown connector '{connector}'" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_the_flag_alone_takes_a_connector_named_on_the_command(tmp_path, capsys):
    _dbt_project(tmp_path, config="dbt_project_dir: analytics\n")
    rc, envelope = _init(
        tmp_path, capsys, "--connector", "postgres", "--orchestrator", "dagster"
    )
    assert rc == 0, envelope
    assert envelope["data"]["connector_source"] == "flag"
    pyproject = (tmp_path / "orchestration/pyproject.toml").read_text("utf-8")
    assert '"exmergo-dex-core[dagster,postgres]' in pyproject


@pytest.mark.parametrize(
    "flags",
    [["--layered-schemas"], ["--in-place"], ["--layered-schemas", "--in-place"]],
)
def test_the_flag_alone_refuses_the_flags_that_shape_a_new_dbt_project(
    tmp_path, capsys, flags
):
    """The holding case is
    `test_the_flag_alone_scaffolds_around_the_existing_dbt_project`."""

    _dbt_project(tmp_path)
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster", *flags)
    assert rc != 0
    assert envelope["reason"] == "request"
    assert all(flag in envelope["errors"][0] for flag in flags)
    assert "pass a name" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_the_flag_alone_with_two_dbt_projects_says_so(tmp_path, capsys):
    for folder in ("one", "two"):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / "dbt_project.yml").write_text(
            f"name: {folder}\nprofile: {folder}\n", encoding="utf-8"
        )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "multiple dbt projects" in envelope["errors"][0]
    assert not (tmp_path / "orchestration").exists()


def test_a_blank_name_is_the_flag_alone_and_gets_its_hint(tmp_path, capsys):
    _dbt_project(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "  ", "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["created"] == list(SCAFFOLD)
    command = envelope["data"]["orchestration"]["config"]["command"]
    assert command in envelope["data"]["next"]
    assert "transform plan --scaffold" not in envelope["data"]["next"]


# --- what the folder already holds ----------------------------------------------------


def test_a_folder_with_both_project_files_is_read_from_its_dg_toml(tmp_path, capsys):
    """dg ignores pyproject.toml's [tool.dg] where a dg.toml is present."""

    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path, as_dg_toml=True)
    (tmp_path / "orchestration/pyproject.toml").write_text(
        '[project]\nname = "pipelines"\n', encoding="utf-8"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["created"] == [
        "orchestration/src/pipelines/defs/analytics/defs.yaml"
    ]


def test_adoption_reads_a_dotted_root_module_as_nested_folders(tmp_path, capsys):
    _dbt_project(tmp_path, config=_adopting())
    base = tmp_path / "orchestration"
    base.mkdir()
    (base / "pyproject.toml").write_text(
        '[tool.dg]\ndirectory_type = "project"\n\n[tool.dg.project]\n'
        'root_module = "company.pipelines"\n',
        encoding="utf-8",
    )
    (base / "src/company/pipelines/definitions").mkdir(parents=True)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert envelope["data"]["created"] == [
        "orchestration/src/company/pipelines/definitions/analytics/defs.yaml"
    ]


def test_another_python_project_is_refused_as_that_before_it_is_committed(
    tmp_path, capsys
):
    _dbt_project(tmp_path)
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration/pyproject.toml").write_text(
        "[project]\nname = 'plain'\n", encoding="utf-8"
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "is not a dg project" in envelope["errors"][0]
    assert "already exists" not in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_dex_init_says_a_folder_holding_another_project_is_occupied(tmp_path, capsys):
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration/pyproject.toml").write_text(
        "[project]\nname = 'plain'\n", encoding="utf-8"
    )
    envelope = _dex_init(tmp_path, capsys)
    offer = envelope["data"]["orchestration"]
    assert offer["offer"] == "not_offered"
    assert offer["reason_code"] == "occupied"
    assert "is not a dg project" in offer["detail"]
    commands = [s["command"] for s in envelope["data"]["next_steps"]]
    assert "dex transform init --orchestrator dagster" not in commands


# --- a library caller's own config -------------------------------------------------


def test_the_flag_alone_reads_the_config_the_engine_was_given(tmp_path):
    from exmergo_dex_core import DexEngine
    from exmergo_dex_core.config import DexConfig

    _dbt_project(tmp_path)
    given = DexConfig.model_validate(
        {
            "connector": "duckdb",
            "duckdb": {"path": "w.duckdb"},
            "dbt_project_dir": "analytics",
            "dbt_prod_target": "prod",
            "orchestration": {"path": "pipelines"},
        }
    )
    with DexEngine(config=given, repo_root=tmp_path) as engine:
        result = engine.init_project("", orchestrator="dagster")
    assert result.orchestration["path"] == "pipelines"
    assert not (tmp_path / "orchestration").exists()
    defs = yaml.safe_load(
        (tmp_path / "pipelines/src/analytics/defs/analytics/defs.yaml").read_text(
            encoding="utf-8"
        )
    )
    assert defs["attributes"]["target"] == "prod"


# --- a write that stops part way ----------------------------------------------------


def _dirs(root: Path) -> set[str]:
    return {p.relative_to(root).as_posix() for p in root.rglob("*") if p.is_dir()}


def _fails_on_call(monkeypatch, number: int, exc: BaseException) -> None:
    """Make the dbt project's ``number``-th file write raise ``exc``."""

    from exmergo_dex_core.transform import init as init_mod

    real = init_mod.write_project_file
    calls = {"n": 0}

    def write(path, content, **kwargs):
        calls["n"] += 1
        if calls["n"] == number:
            raise exc
        real(path, content, **kwargs)

    monkeypatch.setattr(init_mod, "write_project_file", write)


def test_a_dbt_write_that_fails_part_way_leaves_the_repository_as_it_was(
    tmp_path, capsys, no_warehouse, monkeypatch
):
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(
        "# ours\nconnector: duckdb\nduckdb:\n  path: w.duckdb\n", encoding="utf-8"
    )
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    _fails_on_call(monkeypatch, 3, OSError(28, "No space left on device"))
    rc, _ = _init(
        tmp_path,
        capsys,
        "analytics",
        "--connector",
        "duckdb",
        "--path",
        "w.duckdb",
        "--orchestrator",
        "dagster",
    )
    assert rc != 0
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


def test_an_interrupted_plain_init_takes_its_files_back(tmp_path, monkeypatch):
    from exmergo_dex_core.transform import init as init_mod

    before, folders = _tree(tmp_path), _dirs(tmp_path)
    _fails_on_call(monkeypatch, 2, KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders
    # A rollback with no second interrupt behaves as it always has.
    assert not getattr(raised.value, "__notes__", [])


def test_an_interrupted_orchestration_write_takes_its_files_back(tmp_path):
    from exmergo_dex_core.config import load_config

    _dbt_project(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    scaffold = scaffold_mod.prepare(
        tmp_path,
        load_config(tmp_path),
        dbt_project_dir="analytics",
        dbt_name="analytics",
        connector="duckdb",
    )

    class Interrupted(dict):
        def items(self):
            first = next(iter(dict.items(self)))
            yield first
            raise KeyboardInterrupt

    scaffold.files = Interrupted(scaffold.files)
    with pytest.raises(KeyboardInterrupt):
        scaffold_mod.write(tmp_path, scaffold)
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


# --- an interrupt between creating and recording, and a second one (#1823) -------


def _interrupt_after_mkdir(monkeypatch, name: str) -> None:
    """Raise KeyboardInterrupt just after the folder ``name`` is made, where
    a Ctrl-C landing between creating it and recording it would."""

    real = Path.mkdir
    done = {"hit": False}

    def mkdir(self, *args, **kwargs):
        result = real(self, *args, **kwargs)
        if self.name == name and not done["hit"]:
            done["hit"] = True
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(Path, "mkdir", mkdir)


def _folder_appears_before_mkdir(monkeypatch, name: str, interrupt_after=None):
    """Make folder ``name`` appear just before the writer's own ``mkdir()``
    of it, as another process making it in the meantime would, and raise
    KeyboardInterrupt just after ``interrupt_after`` is made."""

    real = Path.mkdir
    done = set()

    def mkdir(self, *args, **kwargs):
        if self.name == name and name not in done:
            done.add(name)
            real(self, *args, **kwargs)
            return real(self, *args, **kwargs)
        result = real(self, *args, **kwargs)
        if (
            interrupt_after is not None
            and self.name == interrupt_after
            and interrupt_after not in done
        ):
            done.add(interrupt_after)
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(Path, "mkdir", mkdir)


def _interrupt_after_files(scaffold, first, count=1):
    """Make the scaffold's file stream raise ``first`` after ``count``
    files, where an interrupt part way through the write would."""

    class Interrupted(dict):
        def items(self):
            entries = iter(dict.items(self))
            for _ in range(count):
                yield next(entries)
            raise first

    scaffold.files = Interrupted(scaffold.files)


def test_an_interrupt_just_after_mkdir_leaves_no_folder(tmp_path, monkeypatch):
    from exmergo_dex_core.transform import init as init_mod

    _interrupt_after_mkdir(monkeypatch, "analytics")
    with pytest.raises(KeyboardInterrupt):
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert _tree(tmp_path) == {}
    assert _dirs(tmp_path) == set()


def test_a_folder_that_existed_before_init_is_kept(tmp_path, monkeypatch):
    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / "analytics").mkdir()
    _interrupt_after_mkdir(monkeypatch, "models")
    with pytest.raises(KeyboardInterrupt):
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert _tree(tmp_path) == {}
    assert _dirs(tmp_path) == {"analytics"}


def test_a_folder_another_process_made_just_before_mkdir_is_kept(tmp_path, monkeypatch):
    """The folder appears between recording it and making it, then an
    interrupt lands later in the write: the rollback removes what this
    init made and keeps the other process's folder. Its pair is a folder
    this init made itself, removed above."""

    from exmergo_dex_core.transform import init as init_mod

    _folder_appears_before_mkdir(monkeypatch, "analytics", interrupt_after="models")
    with pytest.raises(KeyboardInterrupt):
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert _tree(tmp_path) == {}
    assert _dirs(tmp_path) == {"analytics"}


def _orchestration_scaffold(tmp_path):
    from exmergo_dex_core.config import load_config

    _dbt_project(tmp_path)
    return scaffold_mod.prepare(
        tmp_path,
        load_config(tmp_path),
        dbt_project_dir="analytics",
        dbt_name="analytics",
        connector="duckdb",
    )


def test_an_interrupt_just_after_orchestration_mkdir_leaves_no_folder(
    tmp_path, monkeypatch
):
    scaffold = _orchestration_scaffold(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    _interrupt_after_mkdir(monkeypatch, "orchestration")
    with pytest.raises(KeyboardInterrupt):
        scaffold_mod.write(tmp_path, scaffold)
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


def test_an_orchestration_folder_another_process_made_is_kept(tmp_path, monkeypatch):
    """The orchestration folder appears between recording it and making
    it, then an interrupt lands later in the write: the rollback removes
    what this write made and keeps the other process's folder. Its pair
    is a folder this write made itself, removed above."""

    scaffold = _orchestration_scaffold(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    _folder_appears_before_mkdir(monkeypatch, "orchestration", interrupt_after="src")
    with pytest.raises(KeyboardInterrupt):
        scaffold_mod.write(tmp_path, scaffold)
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders | {"orchestration"}


def test_an_interrupt_just_after_open_x_leaves_no_file(tmp_path, monkeypatch):
    scaffold = _orchestration_scaffold(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    real = Path.open
    done = {"hit": False}

    def open_(self, mode="r", *args, **kwargs):
        handle = real(self, mode, *args, **kwargs)
        if mode == "x" and not done["hit"]:
            done["hit"] = True
            handle.close()
            raise KeyboardInterrupt
        return handle

    monkeypatch.setattr(Path, "open", open_)
    with pytest.raises(KeyboardInterrupt):
        scaffold_mod.write(tmp_path, scaffold)
    assert done["hit"]
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


def test_a_file_that_existed_before_the_write_is_refused_and_kept(tmp_path):
    from exmergo_dex_core.errors import RequestError

    scaffold = _orchestration_scaffold(tmp_path)
    before = _tree(tmp_path)
    # Made after the scaffold was prepared, as another process would: the
    # write refuses it as it always has, and the rollback keeps it.
    (tmp_path / "orchestration").mkdir()
    (tmp_path / "orchestration/pyproject.toml").write_bytes(b"ours\n")
    with pytest.raises(RequestError):
        scaffold_mod.write(tmp_path, scaffold)
    assert _tree(tmp_path) == {
        **before,
        "orchestration/pyproject.toml": b"ours\n",
    }
    assert (tmp_path / "orchestration").is_dir()


def test_a_second_interrupt_during_the_rollback_still_takes_everything_back(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform import init as init_mod

    first = KeyboardInterrupt()
    _fails_on_call(monkeypatch, 2, first)
    real = Path.unlink
    done = {"hit": False}

    def unlink(self, *args, **kwargs):
        if not done["hit"]:
            done["hit"] = True
            raise KeyboardInterrupt
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert done["hit"]
    assert raised.value is first
    assert any(
        "second interrupt" in note for note in getattr(raised.value, "__notes__", [])
    )
    assert _tree(tmp_path) == {}
    assert _dirs(tmp_path) == set()


def test_a_second_ctrl_c_during_the_rollback_is_held_off(tmp_path, monkeypatch):
    """A real second Ctrl-C on every unlink of the rollback, not only the
    first: the retry alone cannot cover that, so this holds only where
    the handler is really installed. Its pair is the rollback with no
    second interrupt, above."""

    scaffold = _orchestration_scaffold(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    first = KeyboardInterrupt()
    _interrupt_after_files(scaffold, first, count=4)
    real = Path.unlink
    hits = []

    def unlink(self, *args, **kwargs):
        hits.append(self)
        signal.raise_signal(signal.SIGINT)
        return real(self, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    previous = signal.getsignal(signal.SIGINT)
    with pytest.raises(KeyboardInterrupt) as raised:
        scaffold_mod.write(tmp_path, scaffold)
    assert len(hits) == 4
    assert raised.value is first
    assert any(
        "second interrupt" in note for note in getattr(raised.value, "__notes__", [])
    )
    assert signal.getsignal(signal.SIGINT) is previous
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


def test_a_sigint_handler_python_did_not_install_is_left_alone(tmp_path, monkeypatch):
    """``signal.getsignal`` returns ``None`` for a handler Python did not
    install, as when dex runs inside another program. The rollback leaves
    it untouched instead of trying to restore ``None``, and the first
    error is the one raised. Its pair is the installed-handler rollback
    above, where the previous handler is put back."""

    from exmergo_dex_core.transform import interrupts

    scaffold = _orchestration_scaffold(tmp_path)
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    first = KeyboardInterrupt()
    _interrupt_after_files(scaffold, first)
    installed = []
    monkeypatch.setattr(interrupts.signal, "getsignal", lambda signum: None)
    monkeypatch.setattr(
        interrupts.signal,
        "signal",
        lambda signum, handler: installed.append((signum, handler)),
    )
    with pytest.raises(KeyboardInterrupt) as raised:
        scaffold_mod.write(tmp_path, scaffold)
    assert raised.value is first
    assert installed == []
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


# --- the config write, and what a rollback does to it -------------------------------

_OURS = "# ours\nconnector: duckdb\nduckdb:\n  path: w.duckdb\n"
_COMBINED = (
    "analytics",
    "--connector",
    "duckdb",
    "--path",
    "w.duckdb",
    "--orchestrator",
    "dagster",
)


_RESTORE_SUFFIX = ".dex-restore"


def _is_restore(name: str) -> bool:
    return name.startswith(".config.yml.") and name.endswith(_RESTORE_SUFFIX)


class _Writes:
    """What a fault injector saw: every file written, the restore files
    included, and each write it made fail."""

    def __init__(self) -> None:
        self.called: list[str] = []
        self.failed: list[str] = []


class _ShortHandle:
    """A file handle whose first write puts down half its bytes and raises
    ENOSPC."""

    def __init__(self, handle, name: str, writes: _Writes) -> None:
        self._handle, self._name, self._writes = handle, name, writes

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self._handle.close()
        return False

    def write(self, data):
        self._handle.write(data[: len(data) // 2])
        self._handle.flush()
        self._writes.failed.append(self._name)
        raise OSError(errno.ENOSPC, "No space left on device")


def _short_writes(monkeypatch, *names: str, restores: bool = False) -> _Writes:
    """Make ``Path.write_bytes`` on a file named one of ``names`` write half its
    bytes and raise ENOSPC, as a full disk does. With ``restores``, the same
    for any restore file, whatever its name, at the handle it is written
    through. Every write is recorded, restore files included."""

    real_write_bytes = Path.write_bytes
    real_open = os.open
    real_fdopen = os.fdopen
    writes = _Writes()
    restore_handles: dict[int, str] = {}

    def write_bytes(self, data):
        writes.called.append(self.name)
        if self.name in names:
            with self.open("wb") as handle:
                handle.write(data[: len(data) // 2])
            writes.failed.append(self.name)
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write_bytes(self, data)

    def open_(path, flags, mode=0o777, **kwargs):
        handle = real_open(path, flags, mode, **kwargs)
        if isinstance(path, (str, os.PathLike)) and _is_restore(Path(path).name):
            restore_handles[handle] = Path(path).name
            writes.called.append(Path(path).name)
        return handle

    def fdopen(handle, *args, **kwargs):
        opened = real_fdopen(handle, *args, **kwargs)
        name = restore_handles.pop(handle, None)
        if name is not None and restores:
            return _ShortHandle(opened, name, writes)
        return opened

    monkeypatch.setattr(Path, "write_bytes", write_bytes)
    monkeypatch.setattr(os, "open", open_)
    monkeypatch.setattr(os, "fdopen", fdopen)
    return writes


def _interrupted_after_the_swap(monkeypatch) -> dict[str, bytes]:
    """Raise KeyboardInterrupt just after the new config is swapped in. What
    the swap left is returned under ``"swapped"``."""

    real = Path.replace
    seen: dict[str, bytes] = {}

    def replace(self, target):
        result = real(self, target)
        if self.name == ".config.yml.dex-edit":
            seen["swapped"] = Path(target).read_bytes()
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(Path, "replace", replace)
    return seen


def _beside_the_config(root: Path) -> list[str]:
    return sorted(p.name for p in (root / ".dex").iterdir())


@pytest.mark.parametrize("existing", [True, False], ids=["existing", "new"])
def test_a_config_write_that_fails_leaves_no_trace(
    tmp_path, capsys, no_warehouse, monkeypatch, existing
):
    """The config's own write fails before the swap: an existing config keeps
    its bytes, and nothing is left beside it; a new one leaves no `.dex/`."""

    if existing:
        (tmp_path / ".dex").mkdir()
        (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    writes = _short_writes(monkeypatch, ".config.yml.dex-edit")
    rc, _ = _init(tmp_path, capsys, *_COMBINED)
    assert rc != 0
    assert writes.failed == [".config.yml.dex-edit"]
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


def test_a_config_the_failed_write_left_alone_is_not_rewritten(
    tmp_path, capsys, no_warehouse, monkeypatch
):
    """A rollback that wrote the config back would truncate it first, and a
    write that fails there (a file size limit, a full disk) would leave it cut
    short. A config that still holds its bytes is not written at all."""

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    before = _tree(tmp_path)
    writes = _short_writes(
        monkeypatch, ".config.yml.dex-edit", "config.yml", restores=True
    )
    rc, _ = _init(tmp_path, capsys, *_COMBINED)
    assert rc != 0
    assert writes.failed == [".config.yml.dex-edit"]
    assert _tree(tmp_path) == before
    assert "config.yml" not in writes.called
    assert not [name for name in writes.called if _is_restore(name)]


def test_an_init_interrupted_after_the_config_swap_puts_the_config_back(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    seen = _interrupted_after_the_swap(monkeypatch)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert seen["swapped"] != before[".dex/config.yml"]
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders
    assert not getattr(raised.value, "__notes__", [])


def test_an_interrupt_just_after_the_restore_file_is_made_leaves_none(
    tmp_path, monkeypatch
):
    """The rollback's restore file is recorded before it is created: an
    interrupt just after the create leaves no temporary beside the config,
    and the config is still put back (#1823)."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    _interrupted_after_the_swap(monkeypatch)
    real_open = os.open
    done = {"hit": False}

    def open_(path, flags, mode=0o777, **kwargs):
        handle = real_open(path, flags, mode, **kwargs)
        if _is_restore(Path(path).name) and not done["hit"]:
            done["hit"] = True
            os.close(handle)
            raise KeyboardInterrupt
        return handle

    monkeypatch.setattr(os, "open", open_)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert done["hit"]
    assert any(
        "second interrupt" in note for note in getattr(raised.value, "__notes__", [])
    )
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders
    assert _beside_the_config(tmp_path) == ["config.yml"]


def test_an_interrupt_just_after_the_restore_link_is_made_leaves_none(
    tmp_path, monkeypatch
):
    """The same window in the link restore: no temporary link is left beside
    the config, and the link is still put back (#1823)."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    link = tmp_path / ".dex/config.yml"
    _raw_symlink(link, str(tmp_path / "elsewhere.yml"))
    recorded = os.readlink(link)  # noqa: PTH115
    _interrupted_after_the_swap(monkeypatch)
    real_symlink = os.symlink
    done = {"hit": False}

    def symlink(target, path, *args, **kwargs):
        result = real_symlink(target, path, *args, **kwargs)
        if _is_restore(Path(path).name) and not done["hit"]:
            done["hit"] = True
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(os, "symlink", symlink)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert done["hit"]
    assert any(
        "second interrupt" in note for note in getattr(raised.value, "__notes__", [])
    )
    assert link.is_symlink()
    assert os.readlink(link) == recorded  # noqa: PTH115
    assert _beside_the_config(tmp_path) == ["config.yml"]
    assert not (tmp_path / "analytics").exists()


def test_a_restore_that_fails_leaves_a_whole_config_and_says_so(tmp_path, monkeypatch):
    """Putting the config back goes through a sibling file: where that fails,
    the config holds the old text or the new one, never a part of either,
    nothing is left beside it, and the error raised names the config."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    seen = _interrupted_after_the_swap(monkeypatch)
    writes = _short_writes(monkeypatch, "config.yml", restores=True)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert [name for name in writes.failed if _is_restore(name)], (
        "the restore write never failed"
    )
    config = (tmp_path / ".dex/config.yml").read_bytes()
    assert config in {_OURS.encode("utf-8"), seen["swapped"]}
    assert _beside_the_config(tmp_path) == ["config.yml"]
    notes = getattr(raised.value, "__notes__", [])
    assert any(".dex/config.yml could not be put back" in note for note in notes)
    assert not (tmp_path / "analytics").exists()


def _raw_symlink(link: Path, text: str) -> None:
    """A link whose target is ``text`` exactly, as ``os.symlink`` writes it."""

    try:
        os.symlink(text, link)  # noqa: PTH211 (the text, trailing slash kept)
    except (OSError, NotImplementedError):
        pytest.skip("this host cannot create a symbolic link")


def _same_target(read: str, made: str | Path) -> bool:
    r"""Whether ``read``, a link's target as ``os.readlink`` gives it, is the
    ``made`` one. Windows reads back an absolute target with a ``\\?\`` prefix
    and with its separators as ``\``; elsewhere the text is exact."""

    text = str(made)
    if os.name == "nt":
        read = read.removeprefix("\\\\?\\")
        text = text.replace("/", "\\")
    return read == text


@pytest.mark.parametrize("kind", ["dangling", "live", "trailing_slash"])
def test_an_init_interrupted_after_the_swap_puts_a_config_link_back(
    tmp_path, monkeypatch, kind
):
    """The swap replaces a link at the config's path with a regular file; a
    rollback puts the link back with its target's text exactly, and the file
    it points to is untouched. A trailing slash decides whether a link
    resolves, so a link to `elsewhere.yml/` stays dangling although
    `elsewhere.yml` is a file."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    target = tmp_path / "elsewhere.yml"
    if kind != "dangling":
        target.write_text(_OURS, encoding="utf-8")
    link = tmp_path / ".dex/config.yml"
    text = str(target) + ("/" if kind == "trailing_slash" else "")
    _raw_symlink(link, text)
    recorded = os.readlink(link)  # noqa: PTH115
    assert _same_target(recorded, text)
    seen = _interrupted_after_the_swap(monkeypatch)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert "swapped" in seen
    assert link.is_symlink()
    assert os.readlink(link) == recorded  # noqa: PTH115
    if kind == "live":
        assert link.read_text(encoding="utf-8") == _OURS
    elif kind == "trailing_slash":
        assert target.read_text(encoding="utf-8") == _OURS
        assert not link.exists()
    else:
        assert not target.exists()
        assert not link.exists()
    assert _beside_the_config(tmp_path) == ["config.yml"]
    assert not (tmp_path / "analytics").exists()
    assert not getattr(raised.value, "__notes__", [])


def test_a_link_restore_that_fails_leaves_nothing_beside_the_config_and_says_so(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    link = tmp_path / ".dex/config.yml"
    _file_symlink(link, tmp_path / "elsewhere.yml")
    real = Path.replace
    refused: list[str] = []

    def replace(self, target):
        if _is_restore(self.name):
            refused.append(self.name)
            raise OSError(errno.EACCES, "Permission denied")
        result = real(self, target)
        if self.name == ".config.yml.dex-edit":
            raise KeyboardInterrupt
        return result

    monkeypatch.setattr(Path, "replace", replace)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert refused, "the link restore was never attempted"
    assert _beside_the_config(tmp_path) == ["config.yml"]
    notes = getattr(raised.value, "__notes__", [])
    assert any(".dex/config.yml could not be put back" in note for note in notes)
    assert not (tmp_path / "analytics").exists()


def test_a_link_restore_never_removes_a_link_it_did_not_make(tmp_path, monkeypatch):
    """Where the link restore's name is already taken, making the link fails;
    the rollback says so and leaves what holds that name alone."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    link = tmp_path / ".dex/config.yml"
    _file_symlink(link, tmp_path / "elsewhere.yml")
    unrelated = tmp_path / "unrelated.txt"
    unrelated.write_text("KEEP\n", encoding="utf-8")
    taken = tmp_path / ".dex/.config.yml.0000000000000000.dex-restore"
    _file_symlink(taken, unrelated)
    monkeypatch.setattr(init_mod.secrets, "token_hex", lambda n: "0" * (2 * n))
    seen = _interrupted_after_the_swap(monkeypatch)
    with pytest.raises(KeyboardInterrupt) as raised:
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert "swapped" in seen
    assert taken.is_symlink()
    assert _same_target(os.readlink(taken), unrelated)  # noqa: PTH115
    assert unrelated.read_text(encoding="utf-8") == "KEEP\n"
    notes = getattr(raised.value, "__notes__", [])
    assert any(".dex/config.yml could not be put back" in note for note in notes)


def test_a_restore_never_writes_through_a_link_at_a_restore_name(tmp_path, monkeypatch):
    """A link sitting at the restore file's old fixed name is left as it is,
    and so is the file it points to; the config is put back as a regular file."""

    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_text(_OURS, encoding="utf-8")
    unrelated = tmp_path / "unrelated.txt"
    unrelated.write_text("KEEP\n", encoding="utf-8")
    planted = tmp_path / ".dex/.config.yml.dex-restore"
    _file_symlink(planted, unrelated)
    seen = _interrupted_after_the_swap(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        init_mod.init_project(
            "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path
        )
    assert "swapped" in seen
    assert unrelated.read_text(encoding="utf-8") == "KEEP\n"
    assert planted.is_symlink()
    assert _same_target(os.readlink(planted), unrelated)  # noqa: PTH115
    config = tmp_path / ".dex/config.yml"
    assert not config.is_symlink()
    assert config.read_text(encoding="utf-8") == _OURS
    assert _beside_the_config(tmp_path) == sorted(
        ["config.yml", ".config.yml.dex-restore"]
    )


@pytest.mark.parametrize("complete", [True, False], ids=["unchanged", "amended"])
def test_a_successful_init_keeps_a_crlf_bom_config_as_written(tmp_path, complete):
    from exmergo_dex_core.transform import init as init_mod

    ours = chr(0xFEFF) + _OURS.replace("\n", "\r\n")
    if complete:
        ours += "dbt_project_dir: analytics\r\ndbt_target: dev\r\n"
    (tmp_path / ".dex").mkdir()
    (tmp_path / ".dex/config.yml").write_bytes(ours.encode("utf-8"))
    init_mod.init_project("analytics", "duckdb", path="w.duckdb", repo_root=tmp_path)
    written = (tmp_path / ".dex/config.yml").read_bytes().decode("utf-8")
    if complete:
        assert written == ours
    else:
        assert written.startswith(ours)
        assert "\n" not in written.replace("\r\n", "")
        assert "dbt_project_dir: analytics\r\n" in written
    assert _beside_the_config(tmp_path) == ["config.yml"]


# --- links at a path the dbt scaffold writes ----------------------------------------


def _file_symlink(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target)
    except (OSError, NotImplementedError):
        pytest.skip("this host cannot create a symbolic link")


@pytest.mark.parametrize(
    "rel", ["analytics/dbt_project.yml", "analytics/models/staging/.gitkeep"]
)
def test_a_dangling_link_at_a_scaffold_path_is_refused_and_kept(
    tmp_path, capsys, no_warehouse, rel
):
    """A dangling link reads as absent to ``exists()``. Admitted, the write goes
    through it, and a rollback takes the person's link away."""

    link = tmp_path / rel
    link.parent.mkdir(parents=True)
    _file_symlink(link, tmp_path / "outside" / "target")
    rc, envelope = _init(
        tmp_path, capsys, "analytics", "--connector", "duckdb", "--path", "w.duckdb"
    )
    assert rc != 0
    assert "refusing to overwrite existing files" in envelope["errors"][0]
    assert rel in envelope["errors"][0]
    assert link.is_symlink()
    assert not (tmp_path / "outside").exists()


def test_a_plain_repository_scaffolds(tmp_path, capsys, no_warehouse):
    rc, envelope = _init(
        tmp_path, capsys, "analytics", "--connector", "duckdb", "--path", "w.duckdb"
    )
    assert rc == 0, envelope
    assert (tmp_path / "analytics/dbt_project.yml").is_file()
    assert (tmp_path / "analytics/models/staging/.gitkeep").is_file()


def test_a_resumed_init_skips_a_dangling_link_rather_than_writing_through_it(
    tmp_path,
):
    from exmergo_dex_core.transform import init as init_mod

    (tmp_path / "analytics").mkdir()
    (tmp_path / "analytics/dbt_project.yml").write_text(
        "name: analytics\nprofile: analytics\n", encoding="utf-8"
    )
    _file_symlink(
        tmp_path / "analytics/profiles.yml", tmp_path / "outside/profiles.yml"
    )
    scaffold = init_mod.prepare_project(
        "analytics", "duckdb", path="w.duckdb", repo_root=tmp_path, resume=True
    )
    assert "analytics/profiles.yml" not in scaffold.files
    assert "analytics/models/staging/.gitkeep" in scaffold.files


def test_a_failed_init_leaves_a_dangling_link_at_the_config_path(
    tmp_path, capsys, no_warehouse, monkeypatch
):
    """The config path is not a scaffold collision (init amends a config), so a
    dangling link there is admitted; a rollback leaves it as it found it,
    without making it again."""

    (tmp_path / ".dex").mkdir()
    link = tmp_path / ".dex/config.yml"
    _file_symlink(link, tmp_path / "elsewhere.yml")
    recorded = os.readlink(link)  # noqa: PTH115
    writes = _short_writes(monkeypatch, ".config.yml.dex-edit")
    real_symlink = os.symlink
    made: list[str] = []

    def symlink(src, dst, *args, **kwargs):
        made.append(str(dst))
        return real_symlink(src, dst, *args, **kwargs)

    monkeypatch.setattr(os, "symlink", symlink)
    rc, _ = _init(tmp_path, capsys, *_COMBINED)
    assert rc != 0
    assert writes.failed == [".config.yml.dex-edit"]
    assert link.is_symlink()
    assert os.readlink(link) == recorded  # noqa: PTH115
    assert made == []
    assert not (tmp_path / "analytics").exists()


# --- a project file whose `tool` is not a table --------------------------------------

_TOOL_NOT_A_TABLE = ["tool = []\n", 'tool = "x"\n', "tool = 1\n", "[tool]\ndg = []\n"]


def _project_file_with(root: Path, top: str) -> None:
    (root / "orchestration").mkdir()
    (root / "orchestration/pyproject.toml").write_text(
        top + "\n[project]\nname = 'plain'\n", encoding="utf-8"
    )


@pytest.mark.parametrize("top", _TOOL_NOT_A_TABLE)
def test_dex_init_says_a_project_file_whose_tool_is_not_a_table_is_occupied(
    tmp_path, capsys, top
):
    _project_file_with(tmp_path, top)
    envelope = _dex_init(tmp_path, capsys)
    offer = envelope["data"]["orchestration"]
    assert offer["reason_code"] == "occupied"
    assert "is not a dg project" in offer["detail"]


@pytest.mark.parametrize("top", _TOOL_NOT_A_TABLE)
def test_adoption_refuses_a_project_file_whose_tool_is_not_a_table(
    tmp_path, capsys, top
):
    _dbt_project(tmp_path, config=_adopting())
    _project_file_with(tmp_path, top)
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert envelope["reason"] == "request"
    assert "orchestration/pyproject.toml is not a dg project" in envelope["errors"][0]
    assert _tree(tmp_path) == before


@pytest.mark.parametrize("value", ["1", '["a"]', "{ a = 1 }"])
def test_adoption_refuses_a_dg_project_whose_defs_module_is_not_a_string(
    tmp_path, capsys, value
):
    """`defs_module` is read as a module name; any other value is refused as
    `root_module`'s is, rather than failing as it is split into folders."""

    _dbt_project(tmp_path, config=_adopting())
    _dg_project(tmp_path)
    pyproject = tmp_path / "orchestration/pyproject.toml"
    pyproject.write_text(
        pyproject.read_text(encoding="utf-8") + f"defs_module = {value}\n",
        encoding="utf-8",
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert envelope["reason"] == "request"
    assert "orchestration/pyproject.toml is not a dg project" in envelope["errors"][0]
    assert _tree(tmp_path) == before


# --- an orchestration.path inside the dbt project's paths ---------------------------

_INSIDE_MODELS = (
    "connector: duckdb\nduckdb:\n  path: w.duckdb\n"
    "orchestration:\n  path: analytics/models/orchestration\n"
)


@pytest.mark.parametrize("form", ["named", "flag_alone"])
def test_an_orchestration_path_inside_the_dbt_projects_paths_is_refused(
    tmp_path, capsys, no_warehouse, form
):
    """dbt reads any YAML under its paths, and `transform plan` refuses an
    orchestration_yml edit there, so init does not scaffold there either."""

    if form == "named":
        (tmp_path / ".dex").mkdir()
        (tmp_path / ".dex/config.yml").write_text(_INSIDE_MODELS, encoding="utf-8")
        argv = _COMBINED
    else:
        _dbt_project(tmp_path, config=_INSIDE_MODELS + "dbt_project_dir: analytics\n")
        argv = ("--orchestrator", "dagster")
    before, folders = _tree(tmp_path), _dirs(tmp_path)
    rc, envelope = _init(tmp_path, capsys, *argv)
    assert rc != 0
    assert envelope["reason"] == "request"
    error = envelope["errors"][0]
    assert "analytics/models/orchestration is inside the dbt project's model" in error
    assert "(models)" in error
    assert _tree(tmp_path) == before
    assert _dirs(tmp_path) == folders


@pytest.mark.parametrize("form", ["named", "flag_alone"])
def test_the_default_orchestration_path_beside_the_dbt_project_is_accepted(
    tmp_path, capsys, no_warehouse, form
):
    if form == "named":
        argv = _COMBINED
    else:
        _dbt_project(tmp_path)
        argv = ("--orchestrator", "dagster")
    rc, envelope = _init(tmp_path, capsys, *argv)
    assert rc == 0, envelope
    assert (tmp_path / "orchestration/pyproject.toml").is_file()


def _dbt_project_with(root: Path, paths: str, orchestration: str) -> None:
    """A dbt project at `analytics` whose dbt_project.yml writes ``paths``, and
    the config naming it and ``orchestration`` as orchestration.path."""

    _dbt_project(
        root,
        config=(
            "connector: duckdb\nduckdb:\n  path: w.duckdb\n"
            f"dbt_project_dir: analytics\norchestration:\n  path: {orchestration}\n"
        ),
    )
    (root / "analytics/dbt_project.yml").write_text(
        "name: analytics\nprofile: analytics\n" + paths, encoding="utf-8"
    )


def test_a_null_or_string_path_key_is_read_as_dbt_reads_it(tmp_path, capsys):
    """A null key is dbt's default and a string is one path, as `transform
    plan` reads them: the flag alone scaffolds beside such a project."""

    _dbt_project_with(
        tmp_path, "seed-paths:\nmodel-paths: models\n", orchestration="orchestration"
    )
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc == 0, envelope
    assert (tmp_path / "orchestration/pyproject.toml").is_file()


def test_an_orchestration_path_under_a_string_model_path_is_refused(tmp_path, capsys):
    _dbt_project_with(
        tmp_path, "model-paths: models\n", orchestration="analytics/models/orch"
    )
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    assert "inside the dbt project's model paths (models)" in envelope["errors"][0]
    assert _tree(tmp_path) == before


def test_a_dbt_path_inside_orchestration_path_is_refused_by_the_file_it_would_hold(
    tmp_path, capsys
):
    """With the dbt project's own folder as orchestration.path and `src` as its
    model path, the scaffold's package would land in dbt's model path."""

    _dbt_project_with(tmp_path, "model-paths: [src]\n", orchestration="analytics")
    before = _tree(tmp_path)
    rc, envelope = _init(tmp_path, capsys, "--orchestrator", "dagster")
    assert rc != 0
    error = envelope["errors"][0]
    assert error.startswith("analytics/src/")
    assert "inside the dbt project's model paths (src)" in error
    assert _tree(tmp_path) == before
