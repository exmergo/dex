"""``transform orchestration eject``, offline (#1751).

What the eject refuses, what it renders and how its plan is stored and applied,
with no Dagster and no dbt: the component file is read as YAML and the module
as text. That the ejected module loads the same assets and conditions as the
component is ``tests/orchestration/test_eject.py``, on the fixture.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.transform.orchestration_eject import (
    EJECTED_MODULE,
    MARKER_FILE,
    EjectError,
    read_marker,
)

COMPONENT = "src/shop_orchestration/defs/analytics"


def _repo(
    root: Path,
    attributes: dict | None = None,
    *,
    dbt_target: str | None = None,
    extra: dict[str, dict] | None = None,
) -> Path:
    config = {
        "connector": "duckdb",
        "duckdb": {"path": "shop.duckdb"},
        "orchestration": {"vendor": "dagster", "path": "orchestration"},
    }
    if dbt_target:
        config["dbt_target"] = dbt_target
    (root / ".dex").mkdir(parents=True)
    (root / ".dex" / "config.yml").write_text(yaml.safe_dump(config))
    orchestration = root / "orchestration"
    orchestration.mkdir()
    (orchestration / "pyproject.toml").write_text("[tool.dg]\n")
    (orchestration / "dex_schedule.yml").write_text("version: 1\nentries: []\n")
    components = {
        COMPONENT: attributes
        if attributes is not None
        else {
            "project": "{{ context.project_root }}/../dbt",
            "schedule": "{{ context.project_root }}/dex_schedule.yml",
            "target": "prod",
        }
    }
    components.update(extra or {})
    for folder, attrs in components.items():
        path = orchestration / folder / "defs.yaml"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            yaml.safe_dump(
                {
                    "type": "exmergo_dex_core.dagster.DexDbtProjectComponent",
                    "attributes": attrs,
                },
                sort_keys=False,
            )
        )
    return root


def _refused(root: Path, **kwargs) -> EjectError:
    with pytest.raises(EjectError) as raised:
        DexEngine.from_repo(root).orchestration("eject", **kwargs)
    return raised.value


def _module(result) -> str:
    (edit,) = [d for d in result.diffs if d["path"].endswith(EJECTED_MODULE)]
    return "".join(
        line[1:]
        for line in edit["unified"].splitlines(keepends=True)
        if line.startswith("+") and not line.startswith("+++")
    )


# the plan


def test_the_plan_deletes_the_component_file_and_writes_the_module_and_marker(
    tmp_path,
):
    root = _repo(tmp_path)
    result = DexEngine.from_repo(root).orchestration("eject")
    eject = result.data()["eject"]
    assert eject["component"] == COMPONENT
    assert result.paths == [
        f"{COMPONENT}/defs.yaml",
        f"{COMPONENT}/{EJECTED_MODULE}",
        MARKER_FILE,
    ]
    assert {item["feature"] for item in eject["not_carried"]} >= {
        "diagnosis_sensor",
        "observation_sensor",
        "graph_file",
    }
    # Nothing is written by planning.
    assert (root / "orchestration" / COMPONENT / "defs.yaml").is_file()
    assert read_marker(root / "orchestration") is None


def test_the_plan_is_stored_on_its_own_edit_target(tmp_path):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    stored = engine.require_full_store("reading").load_plan(result.plan_id)
    assert stored.edit_target == "orchestration"
    assert stored.project_dir == "orchestration"
    assert {e.kind.value for e in stored.edits} == {"orchestration_eject"}


def test_apply_replaces_the_component_file_and_marks_the_project(tmp_path):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    applied = engine.apply(result.plan_id)
    assert not applied.conflicts
    folder = root / "orchestration" / COMPONENT
    assert not (folder / "defs.yaml").exists()
    module = (folder / EJECTED_MODULE).read_text(encoding="utf-8")
    compile(module, EJECTED_MODULE, "exec")
    marker = read_marker(root / "orchestration")
    assert marker["component"] == COMPONENT
    assert marker["module"] == f"{COMPONENT}/{EJECTED_MODULE}"


def test_a_component_file_edited_after_planning_is_a_conflict_not_an_overwrite(
    tmp_path,
):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    defs = root / "orchestration" / COMPONENT / "defs.yaml"
    defs.write_text(defs.read_text() + "# a human edit\n")
    applied = engine.apply(result.plan_id)
    assert [c["path"] for c in applied.conflicts] == [f"{COMPONENT}/defs.yaml"]
    assert defs.is_file()
    assert not (defs.parent / EJECTED_MODULE).exists()


def test_a_second_eject_is_refused_once_applied(tmp_path):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    engine.apply(engine.orchestration("eject").plan_id)
    assert _refused(root).code == "already_ejected"


def test_the_cli_reports_the_plan_and_refuses_an_unknown_action(
    tmp_path, monkeypatch, capsys
):
    from exmergo_dex_core.cli import main

    root = _repo(tmp_path)
    monkeypatch.chdir(root)
    main(["transform", "orchestration", "eject"])
    ok = json.loads(capsys.readouterr().out)
    main(["transform", "orchestration", "ejekt"])
    refused = json.loads(capsys.readouterr().out)
    assert ok["status"] == "ok"
    assert ok["data"]["eject"]["module"].endswith(EJECTED_MODULE)
    assert ok["data"]["next"] == f"dex transform apply {ok['data']['plan_id']}"
    assert refused["status"] == "error"
    assert "ejekt" in refused["errors"][0]


# the rendering


def test_the_module_carries_the_translator_and_the_components_paths(tmp_path):
    module = _module(DexEngine.from_repo(_repo(tmp_path)).orchestration("eject"))
    assert "class ScheduleTranslator(DagsterDbtTranslator)" in module
    assert "@dbt_assets(" in module
    # The defs folder is four levels under the Dagster project's root, and five
    # under the repository.
    assert "PROJECT_ROOT = HERE.parents[3]" in module
    assert "REPOSITORY = HERE.parents[4]" in module
    assert "\"\".join((str(PROJECT_ROOT), '/../dbt'))" in module
    assert "'prod', dev_targets_of(DBT_PROJECT_DIR, EJECTED_DEV_TARGETS)" in module
    assert "EJECTED_DEV_TARGETS = frozenset({'dev'})" in module


def test_an_env_target_reads_the_variable_where_it_runs(tmp_path):
    root = _repo(
        tmp_path,
        {
            "project": {"project_dir": "../../../../../dbt"},
            "schedule": "{{ context.project_root }}/dex_schedule.yml",
            "target": "{{ env.DBT_TARGET }}",
        },
        dbt_target="ci",
    )
    result = DexEngine.from_repo(root).orchestration("eject")
    module = _module(result)
    assert (
        "os.environ.get('DBT_TARGET'), "
        "dev_targets_of(DBT_PROJECT_DIR, EJECTED_DEV_TARGETS)"
    ) in module
    assert "EJECTED_DEV_TARGETS = frozenset({'ci', 'dev'})" in module
    assert result.data()["eject"]["environment"] == ["DBT_TARGET"]


def test_a_store_is_named_as_not_carried(tmp_path):
    root = _repo(
        tmp_path,
        {
            "project": "../dbt",
            "schedule": "dex_schedule.yml",
            "target": "prod",
            "store": {"backend": "filesystem"},
        },
    )
    notes = DexEngine.from_repo(root).orchestration("eject").notes
    assert any("`store` is not carried" in note for note in notes)


@pytest.mark.parametrize("install_deps", [True, False])
def test_the_project_keys_pass_to_dbt_project_as_the_component_passes_them(
    tmp_path, install_deps
):
    # Only project_dir is resolved from the component's folder: dagster-dbt
    # reads target_path under the dbt project, and profiles_dir as written.
    root = _repo(
        tmp_path,
        {
            "project": {
                "project_dir": "../dbt",
                "target_path": "artifacts",
                "profiles_dir": "profiles",
                "install_deps": install_deps,
            },
            "schedule": "dex_schedule.yml",
            "target": "prod",
        },
    )
    result = DexEngine.from_repo(root).orchestration("eject")
    module = _module(result)
    assert "    target_path='artifacts',\n" in module
    assert "    profiles_dir='profiles',\n" in module
    assert f"    install_deps={install_deps!r},\n" in module
    assert not any("install_deps" in note for note in result.notes)


@pytest.mark.parametrize("grouping", [True, False])
def test_group_by_folder_is_carried_to_the_translator(tmp_path, grouping):
    root = _repo(
        tmp_path,
        {
            "project": "../dbt",
            "schedule": "dex_schedule.yml",
            "target": "prod",
            "group_by_folder": grouping,
        },
    )
    result = DexEngine.from_repo(root).orchestration("eject")
    module = _module(result)
    assert ("group_by_folder=True)" in module) is grouping
    assert "owners_and_groups" in result.data()["eject"]["carried"]


@pytest.mark.parametrize("mapped", [True, False])
def test_source_keys_are_written_into_the_translator(tmp_path, mapped):
    root = _repo(tmp_path)
    if mapped:
        config_path = root / ".dex" / "config.yml"
        config = yaml.safe_load(config_path.read_text())
        config["orchestration"]["source_keys"] = {"shop.orders": "fivetran/shop/orders"}
        config_path.write_text(yaml.safe_dump(config))
    result = DexEngine.from_repo(root).orchestration("eject")
    module = _module(result)
    written = 'source_keys={"shop.orders": ["fivetran", "shop", "orders"]}'
    assert (written in module) is mapped
    assert ("source_keys" in result.data()["eject"]["carried"]) is mapped


@pytest.mark.parametrize(
    ("op", "configured", "connector", "written"),
    [
        (None, None, "duckdb", ("dex/duckdb", 1, "connector", "connector")),
        (None, {"name": "a:b"}, "duckdb", ("a:b", 1, "config", "connector")),
        ({"pool": "own"}, {"name": "c"}, "duckdb", ("own", 1, "op", "connector")),
        (None, {"limit": 3}, "snowflake", ("dex/snowflake", 3, "connector", "config")),
        (None, None, "snowflake", ("dex/snowflake", None, "connector", None)),
    ],
)
def test_the_components_pool_is_written_into_the_module(
    tmp_path, op, configured, connector, written
):
    """The pool and its limit (#1753), as the component derives them."""

    from exmergo_dex_core.orchestration_pool import PoolPolicy

    attributes = {
        "project": "../dbt",
        "schedule": "s.yml",
        "target": "prod",
        **({"op": op} if op else {}),
    }
    root = _repo(tmp_path, attributes)
    path = root / ".dex" / "config.yml"
    config = yaml.safe_load(path.read_text())
    config["connector"] = connector
    if connector == "snowflake":
        config["snowflake"] = {"account": "a", "warehouse": "w", "database": "d"}
    if configured:
        config["orchestration"]["pool"] = configured
    path.write_text(yaml.safe_dump(config))
    result = DexEngine.from_repo(root).orchestration("eject")
    assert "concurrency_pool" in result.data()["eject"]["carried"]
    module = _module(result)
    text = module[module.index("POOL = PoolPolicy(") :]
    text = text[: text.index("\n)\n") + 2]
    names: dict = {}
    exec(text, {"PoolPolicy": PoolPolicy}, names)  # noqa: S102
    assert names["POOL"] == PoolPolicy(*written)


@pytest.mark.parametrize("enabled", [True, False])
def test_code_references_on_or_off_are_carried_to_the_translator(tmp_path, enabled):
    root = _repo(
        tmp_path,
        {
            "project": "../dbt",
            "schedule": "dex_schedule.yml",
            "target": "prod",
            "translation_settings": {"enable_code_references": enabled},
        },
    )
    module = _module(DexEngine.from_repo(root).orchestration("eject"))
    assert ("code_references=False)" in module) is not enabled


def test_any_other_translation_setting_is_refused(tmp_path):
    root = _repo(
        tmp_path,
        {
            "project": "../dbt",
            "schedule": "dex_schedule.yml",
            "target": "prod",
            "translation_settings": {"enable_asset_checks": False},
        },
    )
    assert _refused(root).code == "unsupported_attribute"


def test_a_group_by_folder_that_is_not_true_or_false_is_refused(tmp_path):
    root = _repo(
        tmp_path,
        {
            "project": "../dbt",
            "schedule": "dex_schedule.yml",
            "target": "prod",
            "group_by_folder": "yes please",
        },
    )
    assert _refused(root).code == "unsupported_attribute"


def test_a_failed_write_puts_every_file_back(tmp_path, monkeypatch):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    defs = root / "orchestration" / COMPONENT / "defs.yaml"
    before = defs.read_bytes()
    write_text = Path.write_text

    def failing(self, *args, **kwargs):
        if MARKER_FILE in self.name:
            # Part of the marker reaches the disk before the write fails.
            write_text(self, "version:", encoding="utf-8")
            raise OSError("disk full")
        return write_text(self, *args, **kwargs)

    monkeypatch.setattr(Path, "write_text", failing)
    with pytest.raises(OSError):
        engine.apply(result.plan_id)
    assert defs.read_bytes() == before
    assert not (defs.parent / EJECTED_MODULE).exists()
    assert sorted(p.name for p in (root / "orchestration").iterdir()) == sorted(
        p.name for p in (root / "orchestration").iterdir() if MARKER_FILE not in p.name
    )
    # Nothing is left half written, so the same plan applies once the disk can.
    monkeypatch.undo()
    assert engine.apply(result.plan_id).written
    assert (root / "orchestration" / MARKER_FILE).is_file()


def test_a_component_folder_swapped_for_a_symlink_after_planning_is_refused(
    tmp_path,
):
    # The same defs.yaml bytes outside the project, reached through a symlink
    # put in the component folder's place: the hashes still match, and apply
    # still writes nothing out there.
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    folder = root / "orchestration" / COMPONENT
    outside = tmp_path / "elsewhere"
    folder.rename(outside)
    try:
        folder.symlink_to(outside, target_is_directory=True)
    except OSError:
        pytest.skip("this platform cannot create a symlink here")
    with pytest.raises(EjectError) as raised:
        engine.apply(result.plan_id)
    assert raised.value.code == "linked_path"
    assert (outside / "defs.yaml").is_file()
    assert not (outside / EJECTED_MODULE).exists()


def test_a_component_file_that_changes_while_it_is_read_is_refused(
    tmp_path, monkeypatch
):
    from exmergo_dex_core.transform import orchestration_eject

    root = _repo(tmp_path)
    monkeypatch.setattr(
        orchestration_eject.OrchestrationEjectTarget,
        "pinned_hash",
        lambda self, name: "0" * 64,
    )
    assert _refused(root).code == "component_changed"


# the refusals


def test_no_component_is_refused(tmp_path):
    root = _repo(tmp_path)
    (root / "orchestration" / COMPONENT / "defs.yaml").unlink()
    assert _refused(root).code == "no_component"


def test_two_components_need_one_named(tmp_path):
    other = "src/shop_orchestration/defs/finance"
    root = _repo(
        tmp_path,
        extra={
            other: {
                "project": "../dbt",
                "schedule": "dex_schedule.yml",
                "target": "prod",
            }
        },
    )
    assert _refused(root).code == "several_components"
    result = DexEngine.from_repo(root).orchestration("eject", component=other)
    assert result.data()["eject"]["component"] == other


def test_a_flawed_component_does_not_block_naming_another(tmp_path):
    other = "src/shop_orchestration/defs/finance"
    root = _repo(tmp_path, extra={other: ["not", "a", "mapping"]})
    result = DexEngine.from_repo(root).orchestration("eject", component=COMPONENT)
    assert result.data()["eject"]["component"] == COMPONENT
    assert _refused(root, component=other).code == "unreadable_component"


def test_the_schedule_is_reported_as_the_component_names_it(tmp_path):
    named = "{{ context.project_root }}/schedules/dex_schedule.yml"
    root = _repo(
        tmp_path,
        {"project": "../dbt", "schedule": named, "target": "prod"},
    )
    result = DexEngine.from_repo(root).orchestration("eject")
    assert result.data()["eject"]["schedule"] == named
    (marker,) = [d for d in result.diffs if d["path"] == MARKER_FILE]
    assert "schedules/dex_schedule.yml" in marker["unified"]


def test_a_linked_file_in_the_project_is_never_written_through(tmp_path):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    defs = root / "orchestration" / COMPONENT / "defs.yaml"
    elsewhere = tmp_path / "elsewhere.yaml"
    elsewhere.write_bytes(defs.read_bytes())
    defs.unlink()
    try:
        defs.symlink_to(elsewhere)
    except OSError:
        pytest.skip("this platform cannot create a symlink here")
    with pytest.raises(EjectError) as raised:
        engine.apply(result.plan_id)
    assert raised.value.code == "linked_path"
    assert elsewhere.is_file()


def test_a_retry_over_an_applied_tree_settles_the_plan(tmp_path):
    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    store = engine.require_full_store("test")
    engine.apply(result.plan_id)
    # An apply that wrote every file and was not recorded.
    stored = store.load_plan(result.plan_id)
    stored.applied_at = None
    store.save_plan(stored)
    engine.apply(result.plan_id)
    assert store.load_plan(result.plan_id).applied_at is not None


@pytest.mark.parametrize(
    ("attributes", "code"),
    [
        (
            {
                "project": "../dbt",
                "schedule": "s.yml",
                "target": "prod",
                "translation": {"group_name": "x"},
            },
            "unsupported_attribute",
        ),
        (
            {
                "project": "../dbt",
                "schedule": "s.yml",
                "target": "prod",
                "cli_args": ["run"],
            },
            "unsupported_attribute",
        ),
        (
            {
                "project": "../dbt",
                "schedule": "s.yml",
                "target": "prod",
                "op": {"pool": "warehouse", "tags": {"team": "data"}},
            },
            "unsupported_attribute",
        ),
        (
            {
                "project": "../dbt",
                "schedule": "s.yml",
                "target": "prod",
                "op": {"pool": "two words"},
            },
            "unsupported_attribute",
        ),
        ({"project": "../dbt", "schedule": "s.yml"}, "no_target"),
        ({"project": "../dbt", "schedule": "s.yml", "target": "dev"}, "dev_target"),
        ({"project": "../dbt", "target": "prod"}, "no_schedule"),
        (
            {
                "project": {"project_dir": "../dbt", "target": "a"},
                "schedule": "s.yml",
                "target": "b",
            },
            "target_twice",
        ),
        (
            {
                "project": "../dbt",
                "schedule": "s.yml",
                "target": "{{ env.DAGSTER_CLOUD_API_TOKEN }}",
            },
            "template_env_name",
        ),
    ],
)
def test_what_the_component_cannot_be_written_as_is_refused(tmp_path, attributes, code):
    assert _refused(_repo(tmp_path, attributes)).code == code


def test_the_dbt_target_dex_builds_into_is_refused(tmp_path):
    root = _repo(
        tmp_path,
        {"project": "../dbt", "schedule": "s.yml", "target": "ci"},
        dbt_target="ci",
    )
    assert _refused(root).code == "dev_target"


def test_a_module_already_there_is_never_replaced(tmp_path):
    root = _repo(tmp_path)
    (root / "orchestration" / COMPONENT / EJECTED_MODULE).write_text("# ours\n")
    assert _refused(root).code == "module_exists"


# no other route writes it


def test_a_plan_document_of_an_eject_is_refused_by_the_document_apply(tmp_path):
    from exmergo_dex_core.transform.portable import PlanDocumentError

    root = _repo(tmp_path)
    engine = DexEngine.from_repo(root)
    result = engine.orchestration("eject")
    document = engine.export_plan(result.plan_id).plan
    with pytest.raises(PlanDocumentError, match="ejects an orchestration project"):
        from exmergo_dex_core.transform.portable import apply_document

        apply_document(document, root)


@pytest.mark.parametrize(
    ("path", "op"),
    [
        ("models/x.py", "upsert"),
        ("models/x.sql", "upsert"),
        ("../orchestration/x.py", "upsert"),
        ("x.py", "upsert"),
        ("dbt_project.yml", "delete"),
    ],
)
def test_the_dbt_route_refuses_the_eject_kind_wherever_it_is_put(tmp_path, path, op):
    from exmergo_dex_core.edits import EditOp
    from exmergo_dex_core.errors import DexError
    from exmergo_dex_core.storage.base import StoreContext
    from exmergo_dex_core.storage.resolver import build_store
    from exmergo_dex_core.transform import plans
    from exmergo_dex_core.transform.plans import EditKind, PlanEdit

    (tmp_path / ".dex").mkdir()
    (tmp_path / "dbt" / "models").mkdir(parents=True)
    (tmp_path / "dbt" / "dbt_project.yml").write_text(
        "name: x\nversion: '1'\nprofile: x\nmodel-paths: [models]\n"
    )
    store = build_store("filesystem", StoreContext(repo_root=str(tmp_path), options={}))
    edit = PlanEdit(
        path=path,
        op=EditOp(op),
        kind=EditKind.ORCHESTRATION_EJECT,
        new_content="x = 1\n" if op == "upsert" else None,
    )
    with pytest.raises(DexError, match="orchestration_eject"):
        plans.plan(
            "author Python",
            [edit],
            project_dir=tmp_path / "dbt",
            repo_root=tmp_path,
            store=store,
        )
