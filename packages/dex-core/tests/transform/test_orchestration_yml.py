"""The ``orchestration_yml`` edit kind, confined to ``orchestration.path`` (#1721).

Planned, stored, exported and applied like every other kind, but written into
the orchestration project beside the dbt project rather than into it. Each
acceptance is a pair: a case built to break the guarantee, which must fail, and
a case built to hold it, which must pass.
"""

from __future__ import annotations

import json
import os
import shutil
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.cli import main
from exmergo_dex_core.edits import EditOp, content_hash
from exmergo_dex_core.transform.classify import ArtifactClass, classify_content
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

ORCH = "orchestration"
DEFS = f"{ORCH}/src/x/defs/y/defs.yaml"
SCHEDULE = f"{ORCH}/dex_schedule.yml"

DEX_DEFS = """\
type: exmergo_dex_core.dagster.DexDbtProjectComponent
attributes:
  project: "{{ context.project_root }}/../analytics"
  schedule: "{{ context.project_root }}/dex_schedule.yml"
  target: "{{ env.DBT_TARGET }}"
"""

SCHEDULE_TEXT = """\
version: 1
entries:
  - model: stg_customers
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
"""


def _config(repo: Path, *, vendor: str | None = "dagster") -> None:
    document: dict = {
        "connector": "duckdb",
        "duckdb": {"path": "dev.duckdb"},
        "dbt_project_dir": "analytics",
    }
    if vendor is not None:
        document["orchestration"] = {"vendor": vendor, "path": ORCH}
    (repo / ".dex").mkdir(exist_ok=True)
    (repo / ".dex" / "config.yml").write_text(
        yaml.safe_dump(document, sort_keys=False), encoding="utf-8"
    )


@pytest.fixture(autouse=True)
def _no_load_check(monkeypatch):
    """No load check here: these repositories hold no Dagster project,
    and what they test is the edit kind, not the load. The check, `dg check
    defs` on a copy of the tree the plan leaves (#1724), has its own tests in
    tests/orchestration/test_plan_load_check.py and
    tests/transform/test_plan_load_check.py."""

    from exmergo_dex_core.transform import orchestration_load_check

    monkeypatch.setattr(
        orchestration_load_check, "check_code_location", lambda *a, **k: None
    )


@pytest.fixture
def repo(dbt_project_dir: Path) -> Path:
    root = dbt_project_dir.parent
    _config(root)
    (root / ORCH).mkdir()
    return root


def _edit(path: str, content: str | None, op: EditOp = EditOp.UPSERT) -> PlanEdit:
    return PlanEdit(
        path=path, new_content=content, op=op, kind=EditKind.ORCHESTRATION_YML
    )


def _plan(root: Path, *edits: PlanEdit):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan("orchestration", edits=list(edits))


def _apply(root: Path, plan_id: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.apply(plan_id)


# --- where it may write -------------------------------------------------------------


def test_a_defs_yaml_under_src_defs_plans(repo):
    planned = _plan(repo, _edit(DEFS, DEX_DEFS))
    assert planned.plan_id
    assert planned.paths == [DEFS]


def test_the_same_content_as_a_python_file_is_refused_by_kind(repo):
    with pytest.raises(PlanError, match="not a file an orchestration_yml edit writes"):
        _plan(repo, _edit(f"{ORCH}/src/x/defs/y/assets.py", DEX_DEFS))


@pytest.mark.parametrize(
    "path",
    [
        "analytics/dex_schedule.yml",  # outside orchestration.path
        f"{ORCH}/src/x/dex_schedule.yml",  # a schedule below the root
        f"{ORCH}/defs.yaml",  # a defs.yaml outside src/<name>/defs/
        f"{ORCH}/src/x/defs.yaml",
        f"{ORCH}/pyproject.toml",
        f"{ORCH}/src/x/defs/y/../../../../analytics/dbt_project.yml",
        f"{ORCH}\\dex_schedule.yml",
        f"/{SCHEDULE}",
    ],
)
def test_any_other_path_is_refused(repo, path):
    with pytest.raises(PlanError):
        _plan(repo, _edit(path, SCHEDULE_TEXT))


def test_the_schedule_file_at_the_root_plans(repo):
    assert _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).paths == [SCHEDULE]


def test_a_path_reached_through_a_symlink_out_of_the_path_is_refused(repo, tmp_path):
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (repo / ORCH / "src" / "x").mkdir(parents=True)
    link = repo / ORCH / "src" / "x" / "defs"
    try:
        link.symlink_to(outside, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        # A Windows account without the symlink privilege can still make a
        # directory junction, which leads out of the path the same way.
        import _winapi

        _winapi.CreateJunction(str(outside), str(link))
    with pytest.raises(PlanError, match="does not resolve to its own path"):
        _plan(repo, _edit(f"{ORCH}/src/x/defs/defs.yaml", DEX_DEFS))
    assert not (outside / "defs.yaml").exists()


def test_with_orchestration_off_the_kind_is_refused_naming_the_setting(repo):
    _config(repo, vendor=None)
    with pytest.raises(PlanError, match=r"orchestration.vendor"):
        _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))


# --- what classify reads ------------------------------------------------------------


def _class(content: str) -> ArtifactClass:
    return classify_content(content, path=DEFS).artifact_class


def test_a_component_type_naming_an_arbitrary_class_is_executable():
    content = DEX_DEFS.replace(
        "exmergo_dex_core.dagster.DexDbtProjectComponent", "my_pkg.evil.Component"
    )
    result = classify_content(content, path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_type", "my_pkg.evil.Component") in {
        (s.signal, s.detail) for s in result.signals
    }


@pytest.mark.parametrize(
    "component",
    [
        "exmergo_dex_core.dagster.DexDbtProjectComponent",
        "dagster_dbt.DbtProjectComponent",
    ],
)
def test_the_allowlisted_component_is_declarative(component):
    content = DEX_DEFS.replace(
        "exmergo_dex_core.dagster.DexDbtProjectComponent", component
    )
    assert _class(content) is ArtifactClass.DECLARATIVE


def test_a_dbt_target_read_from_the_environment_is_declarative():
    assert "{{ env.DBT_TARGET }}" in DEX_DEFS
    assert _class(DEX_DEFS) is ArtifactClass.DECLARATIVE


@pytest.mark.parametrize(
    ("template", "code"),
    [
        ("{{ env.DAGSTER_CLOUD_API_TOKEN }}", "env_name"),
        ("{{ some_function() }}", "not_allowed"),
        ("{{ env.DBT_PASSWORD }}", "env_name"),
        ("{% if true %}prod{% endif %}", "block"),
    ],
)
def test_any_other_template_is_executable(template, code):
    content = DEX_DEFS.replace("{{ env.DBT_TARGET }}", template)
    result = classify_content(content, path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_template", "attributes.target", code) in {
        (s.signal, s.where, s.detail) for s in result.signals
    }


def test_an_environment_read_outside_target_project_and_schedule_is_executable():
    content = DEX_DEFS + "  translation:\n    description: '{{ env.DBT_TARGET }}'\n"
    result = classify_content(content, path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert "env_attribute" in {s.detail for s in result.signals}


@pytest.mark.parametrize("key", ["post_processing", "template_vars_module"])
def test_a_component_file_holding_more_than_its_attributes_is_executable(key):
    content = DEX_DEFS + f"{key}: {{}}\n"
    result = classify_content(content, path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_file_key", key) in {(s.signal, s.where) for s in result.signals}


def test_a_hook_inside_an_allowlisted_component_still_counts():
    content = DEX_DEFS + "  op:\n    tags: {post-hook: 'grant select on x'}\n"
    assert _class(content) is ArtifactClass.EXECUTABLE


def test_a_schedule_file_is_declarative():
    assert (
        classify_content(SCHEDULE_TEXT, path=SCHEDULE).artifact_class
        is ArtifactClass.DECLARATIVE
    )


# --- the schedule file holds no template --------------------------------------------


def test_a_template_in_the_schedule_file_refuses_the_plan(repo):
    with pytest.raises(PlanError, match=r"line 6 holds '\{\{'"):
        _plan(
            repo,
            _edit(SCHEDULE, SCHEDULE_TEXT.replace("Europe/Rome", "{{ env.DEX_TZ }}")),
        )


def test_the_same_file_without_it_plans(repo):
    assert _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).plan_id


def test_a_file_that_is_not_yaml_refuses_the_plan(repo):
    with pytest.raises(PlanError, match="not YAML"):
        _plan(repo, _edit(SCHEDULE, "version: [1\n"))


# --- stale-file protection ---------------------------------------------------------


def test_editing_the_schedule_by_hand_after_planning_needs_confirmation(
    repo, monkeypatch, capsys
):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    changed = SCHEDULE_TEXT.replace("0 5", "0 6")
    plan_id = _plan(repo, _edit(SCHEDULE, changed)).plan_id
    hand = SCHEDULE_TEXT.replace("0 5", "30 4")
    (repo / SCHEDULE).write_text(hand, encoding="utf-8")

    monkeypatch.chdir(repo)
    main(["transform", "apply", plan_id])
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["status"] == "needs_confirmation"
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == hand


def test_an_untouched_schedule_applies(repo):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    changed = SCHEDULE_TEXT.replace("0 5", "0 6")
    plan_id = _plan(repo, _edit(SCHEDULE, changed)).plan_id
    result = _apply(repo, plan_id)
    assert result.written == [SCHEDULE]
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == changed


def test_a_plan_pins_the_file_as_it_read(repo):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    with DexEngine.from_repo(str(repo)) as engine:
        plan_id = engine.plan(
            "o", edits=[_edit(SCHEDULE, SCHEDULE_TEXT + "jobs: []\n")]
        ).plan_id
        stored = engine.export_plan(plan_id).plan
    (edit,) = stored["edits"]
    assert edit["old_content_hash"] == content_hash(SCHEDULE_TEXT)


def test_an_edit_already_on_disk_is_left_out_of_the_plan(repo):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    planned = _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))
    assert not planned.plan_id
    assert "no plan was stored" in " ".join(planned.notes)


def test_a_delete_plans_and_applies(repo):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    plan_id = _plan(repo, _edit(SCHEDULE, None, EditOp.DELETE)).plan_id
    assert _apply(repo, plan_id).written == [SCHEDULE]
    assert not (repo / SCHEDULE).exists()


# --- one plan with a model and an orchestration file --------------------------------


MART = "select 1 as id\n"


def _mixed(repo: Path) -> str:
    return _plan(
        repo,
        PlanEdit(
            path="models/staging/mart.sql",
            new_content=MART,
            kind=EditKind.MODEL_SQL,
        ),
        _edit(SCHEDULE, SCHEDULE_TEXT),
    ).plan_id


def test_a_plan_with_a_model_and_a_schedule_writes_both(repo):
    result = _apply(repo, _mixed(repo))
    assert sorted(result.written) == sorted(["models/staging/mart.sql", SCHEDULE])
    assert (repo / "analytics/models/staging/mart.sql").read_text() == MART
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == SCHEDULE_TEXT


def test_a_conflict_on_the_schedule_writes_neither(repo):
    plan_id = _mixed(repo)
    (repo / SCHEDULE).write_text("version: 1\n", encoding="utf-8")
    result = _apply(repo, plan_id)
    assert result.written == []
    assert [c["path"] for c in result.conflicts] == [SCHEDULE]
    assert not (repo / "analytics/models/staging/mart.sql").exists()


def test_a_conflict_on_the_model_writes_neither(repo):
    plan_id = _mixed(repo)
    (repo / "analytics/models/staging/mart.sql").write_text("select 2\n")
    result = _apply(repo, plan_id)
    assert result.written == []
    assert not (repo / SCHEDULE).exists()


# --- export and apply --plan-file ---------------------------------------------------


def _second_checkout(repo: Path, tmp_path: Path) -> Path:
    """The committed half of the repo: the dbt project, the orchestration
    project, and `.dex/config.yml`, with no plan store."""

    target = tmp_path / "second"
    shutil.copytree(repo / "analytics", target / "analytics")
    shutil.copytree(repo / ORCH, target / ORCH)
    (target / ".dex").mkdir(parents=True)
    shutil.copy(repo / ".dex" / "config.yml", target / ".dex" / "config.yml")
    return target


def _exported(repo: Path) -> tuple[dict, str]:
    with DexEngine.from_repo(str(repo)) as engine:
        plan_id = engine.plan("o", edits=[_edit(SCHEDULE, SCHEDULE_TEXT)]).plan_id
        exported = engine.export_plan(plan_id)
    return exported.plan, exported.digest


def test_an_exported_plan_carries_the_kind_and_applies_elsewhere(repo, tmp_path):
    document, digest = _exported(repo)
    assert [e["kind"] for e in document["edits"]] == ["orchestration_yml"]
    second = _second_checkout(repo, tmp_path)
    with DexEngine.from_repo(str(second)) as engine:
        result = engine.apply_plan_document(document, expect_digest=digest)
    assert result.written == [SCHEDULE]
    assert (second / SCHEDULE).read_text(encoding="utf-8") == SCHEDULE_TEXT


def test_a_file_edited_in_that_checkout_is_a_conflict(repo, tmp_path):
    document, digest = _exported(repo)
    second = _second_checkout(repo, tmp_path)
    (second / SCHEDULE).write_text("version: 1\n", encoding="utf-8")
    with DexEngine.from_repo(str(second)) as engine:
        result = engine.apply_plan_document(document, expect_digest=digest)
    assert result.written == []
    assert [c["path"] for c in result.conflicts] == [SCHEDULE]


def test_a_checkout_with_orchestration_off_refuses_the_document(repo, tmp_path):
    document, digest = _exported(repo)
    second = _second_checkout(repo, tmp_path)
    _config(second, vendor=None)
    with DexEngine.from_repo(str(second)) as engine, pytest.raises(PlanError):
        engine.apply_plan_document(document, expect_digest=digest)
    assert not (second / SCHEDULE).exists()


# --- the cold review ---------------------------------------------------------------


@pytest.mark.parametrize(
    "content", ["type: evil.Mod\n", "type: evil.Mod\nrequirements:\n  env: [FOO]\n"]
)
def test_a_component_file_with_no_attributes_is_still_read_by_allowlist(content):
    result = classify_content(content, path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_type", "evil.Mod") in {
        (s.signal, s.detail) for s in result.signals
    }


def test_a_type_that_is_not_a_class_name_is_executable():
    result = classify_content("type: [a, b]\nattributes: {}\n", path=DEFS)
    assert result.artifact_class is ArtifactClass.EXECUTABLE


def test_the_allowlisted_component_with_no_attributes_is_declarative():
    content = "type: exmergo_dex_core.dagster.DexDbtProjectComponent\n"
    assert _class(content) is ArtifactClass.DECLARATIVE


def test_a_conflict_on_both_sides_lists_both_before_anything_is_confirmed(repo):
    plan_id = _mixed(repo)
    (repo / SCHEDULE).write_text("version: 1\n", encoding="utf-8")
    (repo / "analytics/models/staging/mart.sql").write_text("select 2\n")
    result = _apply(repo, plan_id)
    assert result.written == []
    assert sorted(c["path"] for c in result.conflicts) == sorted(
        ["models/staging/mart.sql", SCHEDULE]
    )


def test_classify_reads_an_orchestration_delete_from_its_own_file(repo):
    (repo / ORCH / "src/x/defs/y").mkdir(parents=True)
    (repo / DEFS).write_text(DEX_DEFS, encoding="utf-8")
    plan_id = _plan(repo, _edit(DEFS, None, EditOp.DELETE)).plan_id
    with DexEngine.from_repo(str(repo)) as engine:
        (verdict,) = engine.classify(plan_id).classifications
    assert verdict.basis == "existing_content"
    assert verdict.artifact_class is ArtifactClass.DECLARATIVE


def test_grounding_answers_for_a_mixed_plan(repo):
    # A smoke test: the orchestration file is left out of the dbt view before
    # the reference index reads it, which no grounding output shows (#1721).
    # The guarantee it holds is that grounding answers at all.
    with DexEngine.from_repo(str(repo)) as engine:
        grounded = engine.ground(_mixed(repo))
    assert SCHEDULE not in str(grounded.model_dump())


@pytest.mark.parametrize(
    "path",
    [
        f"{ORCH}/./dex_schedule.yml",
        f"{ORCH}//dex_schedule.yml",
        f"{ORCH}2/dex_schedule.yml",  # a prefix that is a substring
        f"{ORCH}/src/x/defs/./y/defs.yaml",
    ],
)
def test_a_path_spelled_another_way_is_refused(repo, path):
    with pytest.raises(PlanError):
        _plan(repo, _edit(path, SCHEDULE_TEXT))


def test_two_edits_of_one_file_are_refused(repo):
    with pytest.raises(PlanError, match="two edits of this file"):
        _plan(
            repo,
            _edit(SCHEDULE, SCHEDULE_TEXT),
            _edit(SCHEDULE, SCHEDULE_TEXT + "jobs: []\n"),
        )


def _link(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        _winapi.CreateJunction(str(target), str(link))


def test_a_link_planted_after_planning_is_refused_at_apply(repo, tmp_path):
    plan_id = _plan(repo, _edit(DEFS, DEX_DEFS)).plan_id
    outside = tmp_path / "elsewhere"
    outside.mkdir()
    (repo / ORCH / "src" / "x").mkdir(parents=True)
    _link(repo / ORCH / "src" / "x" / "defs", outside)
    with pytest.raises(PlanError, match="does not resolve to its own path"):
        _apply(repo, plan_id)
    assert not list(outside.rglob("defs.yaml"))


def test_an_orchestration_path_that_leads_out_of_the_repository_is_refused(
    repo, tmp_path_factory
):
    # The fixture's repository is the test's tmp_path, so the target is made
    # in a folder of its own, outside it.
    outside = tmp_path_factory.mktemp("outside_the_repository")
    (repo / ORCH).rmdir()
    _link(repo / ORCH, outside)
    # The configuration refuses it when it loads (#1717); the surface refuses
    # it too, for a link made after the engine loaded, or a host building the
    # surface itself.
    with pytest.raises(Exception, match="leads outside the repository"):
        _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    with pytest.raises(PlanError, match="resolves outside the repository"):
        surface.contained(SCHEDULE)
    assert not (outside / "dex_schedule.yml").exists()


def test_a_forged_document_naming_a_path_outside_is_refused(repo, tmp_path):
    from exmergo_dex_core.transform.portable import plan_digest

    exported, _ = _exported(repo)
    document = (
        exported if isinstance(exported, dict) else exported.model_dump(mode="json")
    )
    document["edits"][0]["path"] = "analytics/dbt_project.yml"
    document["digest"] = plan_digest(document)
    second = _second_checkout(repo, tmp_path)
    before = (second / "analytics/dbt_project.yml").read_text(encoding="utf-8")
    with DexEngine.from_repo(str(second)) as engine, pytest.raises(PlanError):
        engine.apply_plan_document(document, expect_digest=document["digest"])
    after = (second / "analytics/dbt_project.yml").read_text(encoding="utf-8")
    assert after == before


# --- transform compare on a plan with an orchestration file ------------------------


def test_compare_answers_for_a_plan_that_also_edits_the_schedule(tmp_path):
    pytest.importorskip("dbt.adapters.duckdb")
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.storage import FilesystemStore

    root = tmp_path / "analytics"
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: p\nversion: "1.0.0"\nprofile: p\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    (root / "models/teams.sql").write_text("select 10 as team_id", encoding="utf-8")
    (root / "models/team_ids.sql").write_text(
        "select team_id from {{ ref('teams') }}", encoding="utf-8"
    )
    (tmp_path / ORCH).mkdir()
    (tmp_path / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    engine = DexEngine(
        connector="duckdb",
        path=str(tmp_path / "dev.duckdb"),
        repo_root=str(tmp_path),
        store=FilesystemStore(tmp_path),
        config=DexConfig(
            connector="duckdb",
            dbt_target="dev",
            dbt_project_dir="analytics",
            orchestration={"vendor": "dagster", "path": ORCH},
        ),
    )
    engine.build(target="dev")
    plan_id = engine.plan(
        "a refactor and its schedule",
        edits=[
            PlanEdit(
                path="models/team_ids.sql",
                new_content=(
                    "with t as (select team_id from {{ ref('teams') }})\n"
                    "select team_id from t"
                ),
                kind=EditKind.MODEL_SQL,
            ),
            _edit(SCHEDULE, SCHEDULE_TEXT + "jobs: []\n"),
        ],
    ).plan_id
    result = engine.compare(plan_id)
    assert result.status == "equivalent", result.detail


def test_an_orchestration_edit_leaves_a_builds_coverage_determined(dbt_project_dir):
    from exmergo_dex_core.transform.evidence import required_nodes

    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content="select 2 as id\n",
        kind=EditKind.MODEL_SQL,
    )
    required, basis, undetermined = required_nodes(
        [model, _edit(SCHEDULE, SCHEDULE_TEXT)], dbt_project_dir
    )
    assert not undetermined
    assert "stg_customers" in str(required)
    assert f"{SCHEDULE}: an orchestration file, building no node" in basis


# --- values YAML aliases expand (#1785's second review) ------------------------------


def _doubled(depth: int) -> str:
    """A flow list that doubles at each of ``depth`` levels of YAML aliases:
    2**depth items, from ``depth`` short anchors."""

    anchors = ["&l0 [x, x]"] + [
        f"&l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, depth)
    ]
    return f"[{', '.join(anchors)}]"


def _aliased(depth: int, *, component: bool = True) -> str:
    """A file whose `deep` value is :func:`_doubled`."""

    deep = _doubled(depth)
    if component:
        return DEX_DEFS + f"  store: {{backend: filesystem, deep: {deep}}}\n"
    return SCHEDULE_TEXT + f"jobs_note: {deep}\n"


def _within_a_second(call):
    import time

    started = time.perf_counter()
    result = call()
    assert time.perf_counter() - started < 1.0
    return result


def test_a_plan_refuses_a_defs_yaml_its_aliases_expand_past_the_bound(repo):
    with pytest.raises(PlanError, match="YAML aliases expand it past"):
        _within_a_second(lambda: _plan(repo, _edit(DEFS, _aliased(22))))


def test_a_plan_refuses_a_value_that_contains_itself(repo):
    content = DEX_DEFS + "  store: &s {backend: filesystem, again: *s}\n"
    with pytest.raises(PlanError, match="contains itself through a YAML alias"):
        _plan(repo, _edit(DEFS, content))


@pytest.mark.parametrize(
    ("key", "message"),
    [
        pytest.param("&a [*a]", "contains itself through a YAML alias", id="cycle"),
        pytest.param(_doubled(22), "YAML aliases expand it past", id="doubled-aliases"),
        pytest.param("[" * 150 + "]" * 150, "nests deeper than", id="deep"),
    ],
)
def test_a_plan_refuses_a_list_in_a_pairs_key_past_the_bounds(repo, key, message):
    content = DEX_DEFS + (
        "  store:\n"
        "    backend: filesystem\n"
        "    deep: !!pairs\n"
        f"      - ? {key}\n"
        "        : x\n"
    )

    def refused():
        with pytest.raises(PlanError, match=message):
            _plan(repo, _edit(DEFS, content))

    _within_a_second(refused)


def test_a_plan_takes_a_defs_yaml_with_a_few_aliases(repo):
    assert _plan(repo, _edit(DEFS, _aliased(5))).plan_id


def test_a_plan_stores_a_2000_model_schedule_without_aliases(repo):
    entries = "".join(
        f"  - model: m_{i}\n"
        "    trigger: on_cron\n"
        '    cron: "0 5 * * *"\n'
        "    tz: Europe/Rome\n"
        for i in range(2_000)
    )
    schedule = f"version: 1\nentries:\n{entries}"
    planned = _plan(repo, _edit(SCHEDULE, schedule))
    assert planned.plan_id
    assert planned.paths == [SCHEDULE]


def test_classify_reads_an_aliased_component_file_without_expanding_it():
    result = _within_a_second(lambda: classify_content(_aliased(22), path=DEFS))
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_template", "too_large") in {
        (s.signal, s.detail) for s in result.signals
    }


def test_classify_reads_any_other_aliased_yaml_as_unknown_without_expanding_it():
    result = _within_a_second(
        lambda: classify_content(_aliased(22, component=False), path=SCHEDULE)
    )
    assert result.artifact_class is ArtifactClass.UNKNOWN
    assert ("alias_expansion", "too_large") in {
        (s.signal, s.detail) for s in result.signals
    }


def test_classify_reads_a_few_aliases_as_any_value():
    assert _class(_aliased(5)) is ArtifactClass.DECLARATIVE


# --- CodeRabbit's review of #1787 ---------------------------------------------------


def _cli_plan(repo, monkeypatch, capsys, payload: dict) -> dict:
    path = repo / "payload.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.chdir(repo)
    main(["transform", "plan", "orchestration", "--edits-file", str(path)])
    return json.loads(capsys.readouterr().out)


def _toggled(repo) -> dict:
    """A payload whose one dbt edit is already the tree, an orchestration
    edit that is not, and a toggle contract over a model that reads the flag."""

    (repo / "analytics/models/staging/fees.sql").write_text(
        "select {% if var('fee_flag', true) %}1{% else %}0{% endif %} as fee\n",
        encoding="utf-8",
    )
    current = (repo / "analytics/models/staging/stg_customers.sql").read_text(
        encoding="utf-8"
    )
    return {
        "edits": [
            {
                "path": "models/staging/stg_customers.sql",
                "kind": "model_sql",
                "content": current,
            },
            {"path": SCHEDULE, "kind": "orchestration_yml", "content": SCHEDULE_TEXT},
        ],
        "toggle": {
            "variable": "fee_flag",
            "on_value": True,
            "off_value": False,
            "columns": ["fee"],
        },
    }


def test_a_toggle_left_with_only_orchestration_files_is_refused(
    repo, monkeypatch, capsys
):
    envelope = _cli_plan(repo, monkeypatch, capsys, _toggled(repo))
    assert envelope["status"] == "error", envelope
    assert "a toggle contract holds the dbt project's models" in json.dumps(
        envelope["errors"]
    )


def test_the_same_files_without_the_toggle_plan(repo, monkeypatch, capsys):
    payload = _toggled(repo)
    del payload["toggle"]
    envelope = _cli_plan(repo, monkeypatch, capsys, payload)
    assert envelope["status"] == "ok", envelope
    assert envelope["data"]["paths"] == [SCHEDULE]


def _orchestration_inside_models(repo) -> str:
    """Point orchestration.path inside the dbt project's model paths."""

    inside = "analytics/models/orch"
    (repo / inside).mkdir(parents=True)
    document = yaml.safe_load((repo / ".dex/config.yml").read_text(encoding="utf-8"))
    document["orchestration"]["path"] = inside
    (repo / ".dex/config.yml").write_text(yaml.safe_dump(document), encoding="utf-8")
    return inside


def test_an_orchestration_file_inside_a_dbt_path_is_refused(repo):
    inside = _orchestration_inside_models(repo)
    with pytest.raises(PlanError, match="inside the dbt project's model paths"):
        _plan(repo, _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT))


def test_an_orchestration_file_beside_the_dbt_project_plans(repo):
    assert _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).paths == [SCHEDULE]


def test_two_kinds_landing_on_one_file_are_refused(repo):
    inside = _orchestration_inside_models(repo)
    with pytest.raises(PlanError, match="are the same file"):
        _plan(
            repo,
            PlanEdit(
                path="models/orch/dex_schedule.yml",
                new_content="version: 2\n",
                kind=EditKind.SCHEMA_YML,
            ),
            _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT),
        )


def test_a_model_and_a_schedule_on_two_files_plan(repo):
    assert _mixed(repo)


def test_an_orchestration_root_that_is_a_link_is_refused(repo):
    real = repo / "real_orchestration"
    real.mkdir()
    (repo / ORCH).rmdir()
    _link(repo / ORCH, real)
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    with pytest.raises(PlanError, match="at it or a folder above it"):
        surface.contained(SCHEDULE)
    with pytest.raises(PlanError, match="at it or a folder above it"):
        _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))
    assert not (real / "dex_schedule.yml").exists()


def test_an_orchestration_root_under_a_linked_folder_is_refused(repo):
    real = repo / "real_parent"
    (real / "orchestration").mkdir(parents=True)
    _link(repo / "linked", real)
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(repo_root=repo, path="linked/orchestration")
    with pytest.raises(PlanError, match="at it or a folder above it"):
        surface.contained("linked/orchestration/dex_schedule.yml")


# --- CodeRabbit's third pass on #1787 ------------------------------------------------


def _chained(depth: int) -> str:
    """A component file whose `store` is the last of ``depth`` anchors, each a
    one-key mapping holding the one before, every anchor defined at the top
    level: ``depth`` levels deep in ``depth`` values."""

    anchors = ["holder0: &a0 {v: x}"] + [
        f"holder{i}: &a{i} {{v: *a{i - 1}}}" for i in range(1, depth)
    ]
    return "\n".join(anchors) + "\n" + DEX_DEFS + f"  store: *a{depth - 1}\n"


def test_a_plan_refuses_a_defs_yaml_nested_past_the_depth_bound(repo):
    with pytest.raises(PlanError, match="it nests deeper than 100 levels"):
        _within_a_second(lambda: _plan(repo, _edit(DEFS, _chained(600))))


def test_classify_reads_a_chain_past_the_depth_bound_as_executable():
    result = _within_a_second(lambda: classify_content(_chained(600), path=DEFS))
    assert result.artifact_class is ArtifactClass.EXECUTABLE
    assert ("component_template", "too_deep") in {
        (s.signal, s.detail) for s in result.signals
    }


def _orchestration_beside_models(repo) -> str:
    """Point orchestration.path at a folder in the dbt project that no path
    family names."""

    beside = "analytics/orch"
    (repo / beside).mkdir()
    document = yaml.safe_load((repo / ".dex/config.yml").read_text(encoding="utf-8"))
    document["orchestration"]["path"] = beside
    (repo / ".dex/config.yml").write_text(yaml.safe_dump(document), encoding="utf-8")
    return beside


def _project_yml(repo, model_paths: list[str] | None) -> PlanEdit:
    """An edit of the dbt project's dbt_project.yml naming ``model_paths``."""

    project = repo / "analytics/dbt_project.yml"
    document = yaml.safe_load(project.read_text(encoding="utf-8"))
    document["model-paths"] = model_paths
    document["vars"] = {"planned": True}
    return PlanEdit(
        path="dbt_project.yml",
        new_content=yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.PROJECT_YML,
    )


def test_a_plan_that_moves_a_dbt_path_over_the_schedule_is_refused(repo):
    beside = _orchestration_beside_models(repo)
    with pytest.raises(
        PlanError, match=r"inside the dbt project's model paths \(orch\)"
    ):
        _plan(
            repo,
            _project_yml(repo, ["models", "orch"]),
            _edit(f"{beside}/dex_schedule.yml", SCHEDULE_TEXT),
        )


def test_a_plan_that_sets_a_dbt_path_to_null_reads_dbts_default(repo):
    # dbt reads a null `model-paths` as its default, `models`.
    inside = _orchestration_inside_models(repo)
    with pytest.raises(PlanError, match=r"model paths \(models\)"):
        _plan(
            repo,
            _project_yml(repo, None),
            _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT),
        )


def test_a_plan_that_keeps_the_dbt_paths_apart_from_the_schedule_plans(repo):
    beside = _orchestration_beside_models(repo)
    planned = _plan(
        repo,
        _project_yml(repo, ["models"]),
        _edit(f"{beside}/dex_schedule.yml", SCHEDULE_TEXT),
    )
    assert sorted(planned.paths) == sorted(
        ["dbt_project.yml", f"{beside}/dex_schedule.yml"]
    )


def _ignores_case(folder: Path) -> bool:
    probe = folder / "CaseProbe"
    probe.mkdir()
    try:
        return (folder / "caseprobe").exists()
    finally:
        probe.rmdir()


def test_an_orchestration_root_spelled_in_another_case_is_refused(repo):
    """On a disk that ignores case (Windows, macOS, where `resolve()` keeps
    the requested spelling, #1942), `orchestration` would write into the
    `Orchestration` folder: refused. On one that keeps case (Linux), it is a
    folder of its own."""

    # Through a name of its own: on a casefolded Linux folder a rename that
    # changes case only finds its target is its source, and does nothing.
    (repo / ORCH).rename(repo / "orchestration-renamed")
    (repo / "orchestration-renamed").rename(repo / "Orchestration")
    listed = [entry.name for entry in repo.iterdir()]
    assert "Orchestration" in listed
    assert ORCH not in listed
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    if _ignores_case(repo):
        with pytest.raises(PlanError, match="spelled in another case than on disk"):
            surface.contained(SCHEDULE)
    else:
        assert surface.contained(SCHEDULE) == repo / SCHEDULE


def test_an_orchestration_root_spelled_as_on_disk_is_admitted(repo):
    from exmergo_dex_core.transform.orchestration_edits import OrchestrationSurface

    surface = OrchestrationSurface(repo_root=repo, path=ORCH)
    assert surface.contained(SCHEDULE) == repo / SCHEDULE


def test_a_schedule_is_not_read_for_model_versions(dbt_project_dir):
    from exmergo_dex_core.transform.evidence import required_nodes

    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content="select 2 as id\n",
        kind=EditKind.MODEL_SQL,
    )
    # `models: 5` is no model list; the plan reads a schedule's YAML for its
    # shape only, so this one plans.
    schedule = _edit(SCHEDULE, SCHEDULE_TEXT + "models: 5\n")
    required, _, undetermined = required_nodes([model, schedule], dbt_project_dir)
    assert not undetermined
    assert list(required) == ["stg_customers"]


def _deleted_defs_export(repo) -> dict:
    (repo / ORCH / "src/x/defs/y").mkdir(parents=True)
    (repo / DEFS).write_text(DEX_DEFS, encoding="utf-8")
    with DexEngine.from_repo(str(repo)) as engine:
        plan_id = engine.plan("o", edits=[_edit(DEFS, None, EditOp.DELETE)]).plan_id
        exported = engine.export_plan(plan_id)
    document = exported.plan
    return document if isinstance(document, dict) else document.model_dump(mode="json")


def test_export_reads_an_orchestration_delete_from_its_own_file(repo):
    (edit,) = _deleted_defs_export(repo)["edits"]
    assert edit["classification"]["basis"] == "existing_content"
    assert edit["classification"]["artifact_class"] == "declarative"


def test_export_does_not_read_a_dbt_file_of_the_same_name_for_it(repo):
    # The file the bug read instead, under the dbt project: a component that
    # names an arbitrary class, which would read as executable.
    shadow = repo / "analytics" / DEFS
    shadow.parent.mkdir(parents=True)
    shadow.write_text("type: evil.Mod\nattributes: {}\n", encoding="utf-8")
    (edit,) = _deleted_defs_export(repo)["edits"]
    assert edit["classification"]["artifact_class"] == "declarative"


def _compare_project(tmp_path: Path) -> DexEngine:
    """A built DuckDB project with a model named `defs`, and an orchestration
    project holding a `defs.yaml`."""

    pytest.importorskip("dbt.adapters.duckdb")
    from exmergo_dex_core.config import DexConfig
    from exmergo_dex_core.storage import FilesystemStore

    root = tmp_path / "analytics"
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: p\nversion: "1.0.0"\nprofile: p\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    (root / "models/teams.sql").write_text("select 10 as team_id", encoding="utf-8")
    (root / "models/defs.sql").write_text(
        "select team_id from {{ ref('teams') }}", encoding="utf-8"
    )
    (tmp_path / ORCH / "src/x/defs/y").mkdir(parents=True)
    (tmp_path / DEFS).write_text(DEX_DEFS, encoding="utf-8")
    engine = DexEngine(
        connector="duckdb",
        path=str(tmp_path / "dev.duckdb"),
        repo_root=str(tmp_path),
        store=FilesystemStore(tmp_path),
        config=DexConfig(
            connector="duckdb",
            dbt_target="dev",
            dbt_project_dir="analytics",
            orchestration={"vendor": "dagster", "path": ORCH},
        ),
    )
    engine.build(target="dev")
    return engine


_TEAMS = PlanEdit(
    path="models/teams.sql",
    new_content="with t as (select 10 as team_id)\nselect team_id from t",
    kind=EditKind.MODEL_SQL,
)


def test_compare_does_not_read_an_orchestration_delete_as_a_models(tmp_path):
    engine = _compare_project(tmp_path)
    plan_id = engine.plan(
        "a refactor, and a component file removed",
        edits=[_TEAMS, _edit(DEFS, None, EditOp.DELETE)],
    ).plan_id
    result = engine.compare(plan_id, model="defs")
    assert result.status == "equivalent", result.detail


def test_compare_still_reads_a_model_the_plan_deletes(tmp_path):
    engine = _compare_project(tmp_path)
    plan_id = engine.plan(
        "a refactor, and the model removed",
        edits=[
            _TEAMS,
            PlanEdit(
                path="models/defs.sql",
                new_content=None,
                op=EditOp.DELETE,
                kind=EditKind.MODEL_SQL,
            ),
        ],
    ).plan_id
    result = engine.compare(plan_id, model="defs")
    assert result.reason_code == "proposed_not_compilable", result.detail
    assert result.detail == "this plan deletes 'defs'"
