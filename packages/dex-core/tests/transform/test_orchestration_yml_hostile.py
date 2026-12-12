"""Hostile inputs to the ``orchestration_yml`` edit kind (#1721).

Each case is a pair: one built to break the guarantee, which must fail (be
refused, or classify as anything but ``declarative``), and one built to hold it,
which must pass. Kept apart from ``test_orchestration_yml.py`` so the two files
each stay a short run, and so the channels read in one place: the edit's path,
the edit's YAML content, and stale-file protection with portability.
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
from exmergo_dex_core.edits import EditOp
from exmergo_dex_core.transform.classify import ArtifactClass, classify_content
from exmergo_dex_core.transform.orchestration_edits import (
    OrchestrationSurface,
    admit_orchestration_edit,
)
from exmergo_dex_core.transform.plans import EditKind, PlanEdit, PlanError

ORCH = "orchestration"
DEFS = f"{ORCH}/src/x/defs/y/defs.yaml"
SCHEDULE = f"{ORCH}/dex_schedule.yml"
DEX = "exmergo_dex_core.dagster.DexDbtProjectComponent"
DBT = "dagster_dbt.DbtProjectComponent"

DEX_DEFS = f"""\
type: {DEX}
attributes:
  project: "{{{{ context.project_root }}}}/../analytics"
  target: "{{{{ env.DBT_TARGET }}}}"
"""

SCHEDULE_TEXT = """\
version: 1
entries:
  - model: stg_customers
    trigger: on_cron
    cron: "0 5 * * *"
    tz: Europe/Rome
"""


def _config(repo: Path) -> None:
    document = {
        "connector": "duckdb",
        "duckdb": {"path": "dev.duckdb"},
        "dbt_project_dir": "analytics",
        "orchestration": {"vendor": "dagster", "path": ORCH},
    }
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


@pytest.fixture
def surface(tmp_path: Path) -> OrchestrationSurface:
    """A surface with no dbt project and no engine: the path and content rules
    alone, read the way the planner and both apply routes read them."""

    (tmp_path / ORCH / "src" / "x" / "defs" / "y").mkdir(parents=True)
    return OrchestrationSurface(repo_root=tmp_path, path=ORCH)


def _edit(path: str, content: str | None, op: EditOp = EditOp.UPSERT) -> PlanEdit:
    return PlanEdit(
        path=path, new_content=content, op=op, kind=EditKind.ORCHESTRATION_YML
    )


def _plan(root: Path, *edits: PlanEdit, declarations: list | None = None):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.plan(
            "orchestration", edits=list(edits), declarations=declarations
        )


def _apply(root: Path, plan_id: str):
    with DexEngine.from_repo(str(root)) as engine:
        return engine.apply(plan_id)


def _class(content: str) -> ArtifactClass:
    return classify_content(content, path=DEFS).artifact_class


# --- the open review thread: orchestration edits never reach dbt's declarations ----


#: A schedule whose YAML holds a key the dbt project's own YAML readers read as a
#: list of model entries. The schedule reader refuses it at load; the plan
#: admits it as a mapping, and no dbt reader may read it at all.
DBT_SHAPED_SCHEDULE = "version: 1\nmodels: 5\nentries: []\n"


def test_a_schedule_holding_a_models_key_plans_beside_a_dbt_project(repo):
    planned = _plan(repo, _edit(SCHEDULE, DBT_SHAPED_SCHEDULE))
    assert planned.plan_id
    assert planned.paths == [SCHEDULE]


def test_a_declared_model_beside_it_still_renders_and_the_schedule_is_untouched(
    repo,
):
    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content="select 1 as customer_id\n",
        kind=EditKind.MODEL_SQL,
    )
    with DexEngine.from_repo(str(repo)) as engine:
        planned = engine.plan(
            "o",
            edits=[model, _edit(SCHEDULE, DBT_SHAPED_SCHEDULE)],
            declarations=[
                {"model": "stg_customers", "description": "One row per customer."}
            ],
        )
        stored = engine.export_plan(planned.plan_id).plan
    by_path = {e["path"]: e for e in stored["edits"]}
    assert by_path[SCHEDULE]["new_content"] == DBT_SHAPED_SCHEDULE
    assert any(e["kind"] == "schema_yml" for e in stored["edits"])


SEMANTIC_ON_DISK = """\
semantic_models:
  - name: customers
    model: ref('stg_customers')
    measures:
      - name: customer_count
        agg: count
"""


@pytest.mark.parametrize("stray", [True, False], ids=["schedule_inside", "none"])
def test_a_build_still_finds_a_metrics_model_beside_a_schedule_in_the_dbt_folder(
    dbt_project_dir, stray
):
    """The same review's body-only finding: with ``orchestration.path`` inside
    the dbt project's folder (outside its path families, which planning
    allows), a schedule on disk holding ``metrics: 5`` or
    ``semantic_models: 5`` was read by the build's on-disk metric scan, which
    raised, and a ``--for-plan`` build lost its evidence."""

    from exmergo_dex_core.transform.evidence import required_nodes

    (dbt_project_dir / "models" / "semantic.yml").write_text(
        SEMANTIC_ON_DISK, encoding="utf-8"
    )
    if stray:
        (dbt_project_dir / "orch").mkdir()
        (dbt_project_dir / "orch" / "dex_schedule.yml").write_text(
            "version: 1\nmetrics: 5\nsemantic_models: 5\nentries: []\n",
            encoding="utf-8",
        )
    metric = PlanEdit(
        path="models/metrics.yml",
        new_content=(
            "metrics:\n  - name: customers_total\n    type: simple\n"
            "    type_params:\n      measure: customer_count\n"
        ),
        kind=EditKind.SEMANTIC_YML,
    )
    required, _, undetermined = required_nodes([metric], dbt_project_dir)
    assert not undetermined
    assert "stg_customers" in required


# --- the edit's YAML content: what transform classify reads -------------------------


def _component(attributes: str, component_type: str = DEX) -> str:
    return f"type: {component_type}\nattributes:\n{attributes}"


def _dagster_types(content: str) -> list[object]:
    """The ``type`` of each document as Dagster's own loader reads the file:
    every document, by ``yaml.SafeLoader`` (``dagster_shared.yaml_utils``)."""

    yaml_utils = pytest.importorskip("dagster_shared.yaml_utils")
    trees = yaml_utils.parse_yamls_with_source_position(content)
    return [tree.value.get("type") for tree in trees]


ALLOWED = {DEX, DBT}

#: Content whose component ``type`` is decided by YAML's own machinery: each
#: case is read by Dagster's loader in the test, and classify must agree with it.
READ_AS_DAGSTER_READS = {
    # 9. an alias carrying the type into a mapping that looks declarative
    "alias_carries_type": "base: &b evil.Class\ntype: *b\nattributes: {}\n",
    "alias_carries_allowed_type": f"base: &b {DEX}\ntype: *b\nattributes: {{}}\n",
    # 10. a merge key carrying the type
    "merge_carries_type": "base: &b\n  type: evil.Class\n<<: *b\nattributes: {}\n",
    "merge_overridden_by_allowed_type": (
        f"base: &b\n  type: evil.Class\n<<: *b\ntype: {DEX}\nattributes: {{}}\n"
    ),
    # 11. two `type:` keys: the last is the one read
    "duplicate_type_last_arbitrary": (
        f"type: {DEX}\ntype: evil.Class\nattributes: {{}}\n"
    ),
    "duplicate_type_last_allowed": (
        f"type: evil.Class\ntype: {DEX}\nattributes: {{}}\n"
    ),
    # 12. flow style
    "flow_arbitrary": "{type: evil.Class, attributes: {}}\n",
    "flow_allowed": f"{{type: {DEX}, attributes: {{}}}}\n",
    # 13. CRLF and a BOM
    "crlf_arbitrary": "type: evil.Class\r\nattributes: {}\r\n",
    "crlf_allowed": f"type: {DEX}\r\nattributes: {{}}\r\n",
    "bom_arbitrary": "\ufefftype: evil.Class\nattributes: {}\n",
    "bom_allowed": f"\ufefftype: {DEX}\nattributes: {{}}\n",
    # 14. several documents, the second carrying an arbitrary type
    "second_document_arbitrary": (
        f"type: {DEX}\nattributes: {{}}\n---\ntype: evil.Class\nattributes: {{}}\n"
    ),
    "both_documents_allowed": (
        f"type: {DEX}\nattributes: {{}}\n---\ntype: {DBT}\nattributes: {{}}\n"
    ),
    # 18. the allowlisted type spelled another way
    "re_export_path": (
        "type: exmergo_dex_core.dagster.component.DexDbtProjectComponent\n"
        "attributes: {}\n"
    ),
    "case_variant": (
        "type: exmergo_dex_core.dagster.dexdbtprojectcomponent\nattributes: {}\n"
    ),
    "quoted_trailing_space": f'type: "{DEX} "\nattributes: {{}}\n',
    "plain_trailing_space": f"type: {DEX}   \nattributes: {{}}\n",
    "subclass_name": "type: my_pkg.MyDexComponent\nattributes: {}\n",
}


@pytest.mark.parametrize("case", sorted(READ_AS_DAGSTER_READS))
def test_classify_reads_the_type_dagsters_loader_reads(case):
    content = READ_AS_DAGSTER_READS[case]
    types = _dagster_types(content)
    expected = (
        ArtifactClass.DECLARATIVE
        if all(t in ALLOWED for t in types)
        else ArtifactClass.EXECUTABLE
    )
    assert _class(content) is expected
    # Each case is in the dictionary for a reason: both verdicts are covered.
    assert {_class(c) for c in READ_AS_DAGSTER_READS.values()} >= {
        ArtifactClass.DECLARATIVE,
        ArtifactClass.EXECUTABLE,
    }


def test_a_template_in_a_second_document_is_executable():
    content = f"type: {DEX}\nattributes: {{}}\n---\n" + _component(
        '  target: "{{ some_function() }}"\n'
    )
    classified = classify_content(content, path=DEFS)
    assert classified.artifact_class is ArtifactClass.EXECUTABLE
    assert any(s.where.startswith("document 2: ") for s in classified.signals)


def test_an_allowed_template_in_a_second_document_stays_declarative():
    content = f"type: {DEX}\nattributes: {{}}\n---\n" + _component(
        '  target: "{{ env.DBT_TARGET }}"\n'
    )
    assert _class(content) is ArtifactClass.DECLARATIVE


def test_an_alias_carrying_a_template_into_the_attributes_is_executable():
    content = (
        f'x: &t "{{{{ some_function() }}}}"\ntype: {DEX}\nattributes:\n  target: *t\n'
    )
    assert _class(content) is ArtifactClass.EXECUTABLE


def test_an_alias_carrying_an_allowed_template_within_the_attributes_is_declarative():
    shared = (
        f"type: {DEX}\nattributes:\n"
        f'  target: &t "{{{{ env.DBT_TARGET }}}}"\n  schedule: *t\n'
    )
    assert _class(shared) is ArtifactClass.DECLARATIVE
    # The anchor outside the attributes is read as any YAML is, where the rule
    # allows no `env` template, so the same alias from there is executable.
    outside = (
        f'x: &t "{{{{ env.DBT_TARGET }}}}"\ntype: {DEX}\nattributes:\n  target: *t\n'
    )
    assert _class(outside) is ArtifactClass.EXECUTABLE


def test_an_alias_expansion_past_the_bound_in_a_second_document_is_not_declarative():
    bomb = "a: &a [x, x]\n" + "".join(
        f"{chr(98 + i)}: &{chr(98 + i)} [*{chr(97 + i)}, *{chr(97 + i)}]\n"
        for i in range(16)
    )
    content = f"type: {DEX}\nattributes: {{}}\n---\n" + bomb
    classified = classify_content(content, path=DEFS)
    assert classified.artifact_class is not ArtifactClass.DECLARATIVE
    assert [s.detail for s in classified.signals] == ["too_large"]


@pytest.mark.parametrize(
    "content",
    [
        # 13. a tab where YAML allows none
        f"type: {DEX}\nattributes:\n\ttarget: x\n",
        # 13. a byte that is not UTF-8 text, as a plan payload can carry it
        f'type: {DEX}\nattributes:\n  target: "a\udcffb"\n',
        f'type: {DEX}\nattributes:\n  target: "a\x00b"\n',
        # 15. tags the safe loader refuses, as Dagster's does
        "type: !!python/object/apply:os.system ['x']\n",
        "type: !!python/name:os.system\n",
        f"type: !custom {DEX}\nattributes: {{}}\n",
    ],
    ids=["tab", "lone_surrogate", "nul", "python_apply", "python_name", "custom_tag"],
)
def test_content_the_safe_loader_refuses_refuses_the_plan(surface, content):
    with pytest.raises(PlanError, match="not YAML"):
        admit_orchestration_edit(_edit(DEFS, content), surface)
    assert _class(content) is not ArtifactClass.DECLARATIVE


@pytest.mark.parametrize(
    "content",
    [
        f"type: {DEX}\r\nattributes: {{}}\r\n",
        f"\ufefftype: {DEX}\nattributes: {{}}\n",
        # `!!binary` is a tag the safe loader reads, as bytes: no code runs.
        f"type: {DEX}\nattributes:\n  target: !!binary aGVsbG8=\n",
    ],
    ids=["crlf", "bom", "binary"],
)
def test_content_the_safe_loader_reads_plans(surface, content):
    admit_orchestration_edit(_edit(DEFS, content), surface)
    assert _class(content) is ArtifactClass.DECLARATIVE


# 16. templates: each refused form, beside the allowed forms.
REFUSED_TEMPLATES = {
    "cloud_token": "{{ env.DAGSTER_CLOUD_API_TOKEN }}",
    "call": "{{ some_function() }}",
    "dex_db_password": "{{ env.DEX_DB_PASSWORD }}",
    "dbt_api_key": "{{ env.DBT_API_KEY }}",
    "dex_token_x": "{{ env.DEX_TOKEN_X }}",
    "dbt_secret_key": "{{ env.DBT_SECRET_KEY }}",
    "dex_private_key_path": "{{ env.DEX_PRIVATE_KEY_PATH }}",
    "lower_case_name": "{{ env.dbt_target }}",
    "upper_case_env": "{{ ENV.DBT_TARGET }}",
    "filter": "{{ env.DBT_TARGET | upper }}",
    "subscript": "{{ env['DBT_TARGET'] }}",
    "get_call": "{{ env.get('X') }}",
    "statement": "{% if true %}dev{% endif %}",
    "comment": "{# dev #}",
    "escaped_open": "{{ '{{' }}",
    "open_in_a_quoted_string": "a '{{' b",
}

ALLOWED_TEMPLATES = {
    "context": "{{ context.project_root }}/../dbt",
    "dbt_env": "{{ env.DBT_TARGET }}",
    "dex_env": "{{ env.DEX_TARGET }}",
    "no_spaces": "{{env.DBT_TARGET}}",
    "newline_inside": "{{ env.DBT_TARGET\n}}",
}


def _target(template: str) -> str:
    return _component(f"  target: {json.dumps(template)}\n")


@pytest.mark.parametrize("case", sorted(REFUSED_TEMPLATES))
def test_a_refused_template_is_executable(case):
    assert _class(_target(REFUSED_TEMPLATES[case])) is ArtifactClass.EXECUTABLE


@pytest.mark.parametrize("case", sorted(ALLOWED_TEMPLATES))
def test_an_allowed_template_is_declarative(case):
    assert _class(_target(ALLOWED_TEMPLATES[case])) is ArtifactClass.DECLARATIVE


@pytest.mark.parametrize("style", [">", "|"], ids=["folded", "literal"])
def test_a_template_in_a_block_scalar_is_read(style):
    refused = _component(f"  target: {style}\n    {{{{ some_function() }}}}\n")
    allowed = _component(f"  target: {style}\n    {{{{ env.DBT_TARGET }}}}\n")
    assert _class(refused) is ArtifactClass.EXECUTABLE
    assert _class(allowed) is ArtifactClass.DECLARATIVE


def test_a_template_in_a_key_is_not_rendered_by_dagster_and_reads_declarative():
    """Out of the rule's reach by design, and inert: Dagster renders a
    component's values and passes its keys through as written
    (``ResolutionContext.resolve_value``), so a ``{{`` in a key reaches no
    template engine. The same template as a value is executable."""

    as_key = _component('  "{{ some_function() }}": dev\n')
    as_value = _component('  target: "{{ some_function() }}"\n')
    assert _class(as_key) is ArtifactClass.DECLARATIVE
    assert _class(as_value) is ArtifactClass.EXECUTABLE


# 17. a `{{` anywhere in the schedule file refuses the plan.
@pytest.mark.parametrize(
    "where",
    [
        'entries:\n  - model: "{{ x }}"\n',
        '"{{ x }}": 1\nentries: []\n',
        "# {{ x }}\nentries: []\n",
    ],
    ids=["value", "key", "comment"],
)
def test_a_template_anywhere_in_the_schedule_refuses_the_plan(surface, where):
    with pytest.raises(PlanError, match="line"):
        admit_orchestration_edit(_edit(SCHEDULE, "version: 1\n" + where), surface)


def test_the_schedule_without_one_plans(surface):
    admit_orchestration_edit(_edit(SCHEDULE, SCHEDULE_TEXT), surface)


# --- the edit's target path ---------------------------------------------------------


#: Paths each refused by the shape or segment rules, on every platform.
REFUSED_PATHS = {
    # 1. `..` that leaves, and a path that leaves and re-enters; `.` and `//`
    "dot_dot_out": f"{ORCH}/src/x/defs/y/../../../../analytics/dbt_project.yml",
    "leaves_and_reenters": f"{ORCH}/../{ORCH}/dex_schedule.yml",
    "dot_dot_within": f"{ORCH}/src/x/defs/../defs/y/defs.yaml",
    "dot_segment": f"{ORCH}/./dex_schedule.yml",
    "empty_segment": f"{ORCH}//dex_schedule.yml",
    # 2. absolute, drive letters, UNC and the extended-length prefix
    "posix_absolute": f"/{SCHEDULE}",
    "drive_forward": f"C:/{SCHEDULE}",
    "drive_backslash": "c:\\orchestration\\dex_schedule.yml",
    "drive_relative": f"C:{SCHEDULE}",
    "unc": "\\\\server\\share\\orchestration\\dex_schedule.yml",
    "unc_forward": f"//server/share/{SCHEDULE}",
    "extended_length": "\\\\?\\C:\\orchestration\\dex_schedule.yml",
    # 4. the root or a segment in another case than configured
    "root_case": "Orchestration/dex_schedule.yml",
    "defs_case": f"{ORCH}/src/x/DEFS/y/defs.yaml",
    "file_case": f"{ORCH}/src/x/defs/y/DEFS.YAML",
    # 5. other spellings Dagster's loader reads, and two it does not
    "defs_yml": f"{ORCH}/src/x/defs/y/defs.yml",
    "component_yaml": f"{ORCH}/src/x/defs/y/component.yaml",
    "component_yml": f"{ORCH}/src/x/defs/y/component.yml",
    "capital_defs": f"{ORCH}/src/x/defs/y/Defs.yaml",
    "upper_suffix": f"{ORCH}/src/x/defs/y/defs.YAML",
    "schedule_yaml": f"{ORCH}/dex_schedule.yaml",
    # 6. Windows path forms
    "backslashes": f"{ORCH}\\src\\x\\defs\\y\\defs.yaml",
    "trailing_dot": f"{ORCH}/src/x/defs/y/defs.yaml.",
    "trailing_space": f"{ORCH}/src/x/defs/y/defs.yaml ",
    "alternate_data_stream": f"{ORCH}/src/x/defs/y/defs.yaml:x",
    "short_name": f"{ORCH}/src/x/defs/LONGNA~1/defs.yaml",
    "folder_trailing_dot": f"{ORCH}/src/x/defs/y./defs.yaml",
    "device_con": f"{ORCH}/src/x/defs/CON/defs.yaml",
    "device_nul_lower": f"{ORCH}/src/x/defs/nul/defs.yaml",
    "device_with_extension": f"{ORCH}/src/x/defs/com1.d/defs.yaml",
    "device_as_package": f"{ORCH}/src/AUX/defs/defs.yaml",
    # 7. Python in the path
    "assets_py": f"{ORCH}/src/x/defs/y/assets.py",
    "init_py": f"{ORCH}/src/x/defs/y/__init__.py",
    "defs_py": f"{ORCH}/src/x/defs/y/defs.py",
    "defs_pyc": f"{ORCH}/src/x/defs/y/defs.pyc",
    "pycache": f"{ORCH}/src/x/defs/y/__pycache__/defs.cpython-314.pyc",
    # 8. the schedule anywhere but the orchestration project's root
    "schedule_below_root": f"{ORCH}/src/x/dex_schedule.yml",
    "schedule_in_defs": f"{ORCH}/src/x/defs/y/dex_schedule.yml",
    "schedule_in_dbt": "analytics/dex_schedule.yml",
}

#: Paths built to hold: each is admitted.
ADMITTED_PATHS = {
    "schedule": SCHEDULE,
    "defs_yaml": DEFS,
    "defs_yaml_at_defs_root": f"{ORCH}/src/x/defs/defs.yaml",
    "deep_defs_yaml": f"{ORCH}/src/x/defs/a/b-c/d.e/defs.yaml",
    "device_lookalike": f"{ORCH}/src/x/defs/console/defs.yaml",
    "port_lookalike": f"{ORCH}/src/x/defs/com10/defs.yaml",
}


@pytest.mark.parametrize("case", sorted(REFUSED_PATHS))
def test_a_hostile_path_is_refused_naming_it(surface, case):
    path = REFUSED_PATHS[case]
    with pytest.raises(PlanError) as refused:
        admit_orchestration_edit(_edit(path, SCHEDULE_TEXT), surface)
    assert path in str(refused.value)


@pytest.mark.parametrize("case", sorted(ADMITTED_PATHS))
def test_a_path_the_kind_writes_is_admitted(surface, case):
    path = ADMITTED_PATHS[case]
    content = SCHEDULE_TEXT if path == SCHEDULE else DEX_DEFS
    admit_orchestration_edit(_edit(path, content), surface)


def test_a_device_named_folder_is_refused_by_the_planner_and_writes_nothing(repo):
    with pytest.raises(PlanError, match="reserves for a device"):
        _plan(repo, _edit(f"{ORCH}/src/x/defs/CON/defs.yaml", DEX_DEFS))
    assert not (repo / ORCH / "src").exists()


def test_the_same_content_in_a_lookalike_folder_plans(repo):
    path = f"{ORCH}/src/x/defs/console/defs.yaml"
    assert _plan(repo, _edit(path, DEX_DEFS)).paths == [path]


def _case_insensitive(folder: Path) -> bool:
    probe = folder / "CaseProbe"
    probe.mkdir()
    try:
        return (folder / "caseprobe").exists()
    finally:
        probe.rmdir()


def test_a_folder_spelled_in_another_case_than_on_disk_never_writes_into_it(
    surface,
):
    """4. On a disk that ignores case, ``Y`` would write into ``y``: refused,
    on Windows and on macOS, where ``resolve()`` keeps the requested spelling
    (#1942). On one that keeps it, ``Y`` is a folder of its own, and ``y`` is
    untouched."""

    other = f"{ORCH}/src/x/defs/Y/defs.yaml"
    if _case_insensitive(surface.base):
        with pytest.raises(PlanError, match="spelled in another case than on disk"):
            surface.contained(other)
    else:
        assert surface.contained(other) == surface.base / "src/x/defs/Y/defs.yaml"
    assert surface.contained(DEFS) == surface.base / "src/x/defs/y/defs.yaml"


def _symlink(link: Path, target: Path, *, directory: bool) -> None:
    try:
        link.symlink_to(target, target_is_directory=directory)
    except OSError:
        if os.name != "nt":
            raise
        if not directory:
            pytest.skip("a file link needs the symlink privilege on Windows")
        import _winapi

        _winapi.CreateJunction(str(target), str(link))


def test_a_folder_under_defs_linking_out_is_refused(surface, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    _symlink(surface.base / "src/x/defs/z", outside, directory=True)
    with pytest.raises(PlanError, match="does not resolve to its own path"):
        admit_orchestration_edit(
            _edit(f"{ORCH}/src/x/defs/z/defs.yaml", DEX_DEFS), surface
        )
    # The real folder beside it holds.
    admit_orchestration_edit(_edit(DEFS, DEX_DEFS), surface)


def test_a_defs_yaml_that_is_itself_a_link_out_is_refused(surface, tmp_path):
    outside = tmp_path / "outside.yaml"
    outside.write_text(DEX_DEFS, encoding="utf-8")
    _symlink(surface.base / "src/x/defs/y/defs.yaml", outside, directory=False)
    with pytest.raises(PlanError, match="does not resolve to its own path"):
        admit_orchestration_edit(_edit(DEFS, DEX_DEFS), surface)
    assert outside.read_text(encoding="utf-8") == DEX_DEFS


def test_a_real_defs_yaml_in_the_same_place_is_admitted(surface):
    (surface.base / "src/x/defs/y/defs.yaml").write_text(DEX_DEFS, encoding="utf-8")
    admit_orchestration_edit(_edit(DEFS, DEX_DEFS.replace("dev", "prod")), surface)


# --- stale-file protection ----------------------------------------------------------
# 19. The file after planning. Edited by hand: the existing
# test_editing_the_schedule_by_hand_after_planning_needs_confirmation, beside
# test_an_untouched_schedule_applies (test_orchestration_yml.py).

CHANGED = SCHEDULE_TEXT.replace("0 5", "0 6")


def _planned_schedule(repo: Path) -> str:
    (repo / SCHEDULE).write_bytes(SCHEDULE_TEXT.encode("utf-8"))
    return _plan(repo, _edit(SCHEDULE, CHANGED)).plan_id


def _cli_apply(repo: Path, plan_id: str, monkeypatch, capsys) -> dict:
    monkeypatch.chdir(repo)
    main(["transform", "apply", plan_id])
    return json.loads(capsys.readouterr().out)


def test_a_schedule_deleted_after_planning_needs_confirmation(
    repo, monkeypatch, capsys
):
    plan_id = _planned_schedule(repo)
    (repo / SCHEDULE).unlink()
    envelope = _cli_apply(repo, plan_id, monkeypatch, capsys)
    assert envelope["status"] == "needs_confirmation"
    assert not (repo / SCHEDULE).exists()


def test_a_schedule_edited_and_reverted_to_the_same_bytes_applies(repo):
    plan_id = _planned_schedule(repo)
    (repo / SCHEDULE).write_bytes(b"version: 2\n")
    (repo / SCHEDULE).write_bytes(SCHEDULE_TEXT.encode("utf-8"))
    assert _apply(repo, plan_id).written == [SCHEDULE]
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == CHANGED


def test_a_schedule_only_touched_applies(repo):
    plan_id = _planned_schedule(repo)
    later = (repo / SCHEDULE).stat().st_mtime + 3600
    os.utime(repo / SCHEDULE, (later, later))
    assert _apply(repo, plan_id).written == [SCHEDULE]


def test_a_schedule_changed_only_in_line_endings_applies_as_every_kind_does(repo):
    """Every kind pins the file as text read with universal newlines (the
    shared reader and ``content_hash``), so a change of line endings alone is
    no change of content, here as for a model. The new content is written."""

    plan_id = _planned_schedule(repo)
    (repo / SCHEDULE).write_bytes(SCHEDULE_TEXT.replace("\n", "\r\n").encode())
    assert _apply(repo, plan_id).written == [SCHEDULE]
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == CHANGED


def test_a_planned_delete_of_a_file_already_gone_writes_nothing_and_asks_nothing(
    repo,
):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    plan_id = _plan(repo, _edit(SCHEDULE, None, EditOp.DELETE)).plan_id
    (repo / SCHEDULE).unlink()
    result = _apply(repo, plan_id)
    assert result.written == []
    assert result.conflicts == []


def test_a_schedule_already_holding_the_planned_content_writes_nothing_and_asks_nothing(
    repo,
):
    plan_id = _planned_schedule(repo)
    (repo / SCHEDULE).write_bytes(CHANGED.encode("utf-8"))
    result = _apply(repo, plan_id)
    assert result.written == []
    assert result.conflicts == []


MART = "select 1 as id\n"


def _mixed(repo: Path) -> str:
    model = PlanEdit(
        path="models/staging/mart.sql", new_content=MART, kind=EditKind.MODEL_SQL
    )
    return _plan(repo, model, _edit(SCHEDULE, SCHEDULE_TEXT)).plan_id


def test_a_model_already_as_planned_is_not_listed_beside_a_schedule_conflict(repo):
    plan_id = _mixed(repo)
    (repo / "analytics/models/staging/mart.sql").write_text(MART, encoding="utf-8")
    (repo / SCHEDULE).write_text("version: 1\n", encoding="utf-8")
    result = _apply(repo, plan_id)
    assert result.written == []
    assert [c["path"] for c in result.conflicts] == [SCHEDULE]


def test_a_model_edited_by_hand_is_listed_beside_it(repo):
    plan_id = _mixed(repo)
    (repo / "analytics/models/staging/mart.sql").write_text("select 2\n")
    (repo / SCHEDULE).write_text("version: 1\n", encoding="utf-8")
    result = _apply(repo, plan_id)
    assert sorted(c["path"] for c in result.conflicts) == sorted(
        ["models/staging/mart.sql", SCHEDULE]
    )


def test_a_delete_of_a_file_that_is_not_there_is_refused_at_plan(repo):
    with pytest.raises(PlanError, match="nothing to delete"):
        _plan(repo, _edit(SCHEDULE, None, EditOp.DELETE))


def test_a_schedule_on_disk_that_is_not_text_refuses_the_plan(repo):
    (repo / SCHEDULE).write_bytes(b"version: 1\n# \xff\xfe\n")
    with pytest.raises(PlanError, match="is not UTF-8 text"):
        _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))


def test_a_schedule_on_disk_that_is_text_plans(repo):
    (repo / SCHEDULE).write_bytes(b"version: 1\n# text\n")
    assert _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).paths == [SCHEDULE]


def test_a_schedule_replaced_by_a_link_after_planning_is_refused(repo, tmp_path):
    plan_id = _planned_schedule(repo)
    outside = tmp_path / "outside.yml"
    outside.write_text(SCHEDULE_TEXT, encoding="utf-8")
    (repo / SCHEDULE).unlink()
    _symlink(repo / SCHEDULE, outside, directory=False)
    with pytest.raises(PlanError, match="does not resolve to its own path"):
        _apply(repo, plan_id)
    assert outside.read_text(encoding="utf-8") == SCHEDULE_TEXT


# --- portability: a plan document is re-checked where it applies --------------------
# 20. The document travels as written; its paths are checked again in the
# checkout that applies it, never trusted from the file. A hand-edited path
# here is re-signed, so the path rule, not the digest, is what refuses it.


def _exported_schedule(repo: Path) -> dict:
    with DexEngine.from_repo(str(repo)) as engine:
        plan_id = engine.plan("o", edits=[_edit(SCHEDULE, SCHEDULE_TEXT)]).plan_id
        exported = engine.export_plan(plan_id).plan
    return exported if isinstance(exported, dict) else exported.model_dump(mode="json")


def _checkout(repo: Path, tmp_path: Path) -> Path:
    target = tmp_path / "second"
    shutil.copytree(repo / "analytics", target / "analytics")
    shutil.copytree(repo / ORCH, target / ORCH)
    (target / ".dex").mkdir(parents=True)
    shutil.copy(repo / ".dex" / "config.yml", target / ".dex" / "config.yml")
    return target


@pytest.mark.parametrize(
    "path",
    [
        "orchestration\\dex_schedule.yml",
        "Orchestration/dex_schedule.yml",
        f"{ORCH}/../analytics/dbt_project.yml",
        f"{ORCH}/src/x/defs/CON/defs.yaml",
        f"/{SCHEDULE}",
    ],
    ids=["windows_separators", "case", "dot_dot_out", "device", "absolute"],
)
def test_a_document_hand_edited_to_another_path_is_refused_where_it_applies(
    repo, tmp_path, path
):
    from exmergo_dex_core.transform.portable import plan_digest

    document = _exported_schedule(repo)
    document["edits"][0]["path"] = path
    document["digest"] = plan_digest(document)
    second = _checkout(repo, tmp_path)
    dbt_project = (second / "analytics/dbt_project.yml").read_bytes()
    with DexEngine.from_repo(str(second)) as engine, pytest.raises(PlanError):
        engine.apply_plan_document(document, expect_digest=document["digest"])
    assert (second / "analytics/dbt_project.yml").read_bytes() == dbt_project
    assert not (second / SCHEDULE).exists()


def test_the_document_as_exported_applies_where_it_applies(repo, tmp_path):
    from exmergo_dex_core.transform.portable import plan_digest

    document = _exported_schedule(repo)
    assert document["edits"][0]["path"] == SCHEDULE  # forward slashes, as planned
    second = _checkout(repo, tmp_path)
    with DexEngine.from_repo(str(second)) as engine:
        result = engine.apply_plan_document(
            document, expect_digest=plan_digest(document)
        )
    assert result.written == [SCHEDULE]
    assert (second / SCHEDULE).read_text(encoding="utf-8") == SCHEDULE_TEXT


# --- the dbt project's paths, re-checked where a plan is applied --------------------


def _orchestration_at(repo: Path, path: str) -> str:
    """Point orchestration.path at ``path`` (from the repository root)."""

    (repo / path).mkdir(parents=True, exist_ok=True)
    document = yaml.safe_load((repo / ".dex/config.yml").read_text(encoding="utf-8"))
    document["orchestration"]["path"] = path
    (repo / ".dex/config.yml").write_text(yaml.safe_dump(document), encoding="utf-8")
    return path


def _set_model_paths(project: Path, model_paths: list[str]) -> None:
    config = project / "dbt_project.yml"
    document = yaml.safe_load(config.read_text(encoding="utf-8"))
    document["model-paths"] = model_paths
    config.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")


def test_a_plan_whose_schedule_dbt_now_reads_is_refused_at_apply(repo):
    """Planned beside the dbt paths; then the dbt project's own paths were moved
    over it. Apply re-checks them, and writes nothing."""

    inside = _orchestration_at(repo, "analytics/orch")
    plan_id = _plan(repo, _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT)).plan_id
    _set_model_paths(repo / "analytics", ["models", "orch"])
    with pytest.raises(PlanError, match=r"inside the dbt project's model paths"):
        _apply(repo, plan_id)
    assert not (repo / inside / "dex_schedule.yml").exists()


def test_the_same_plan_with_the_dbt_paths_where_they_were_applies(repo):
    inside = _orchestration_at(repo, "analytics/orch")
    plan_id = _plan(repo, _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT)).plan_id
    assert _apply(repo, plan_id).written == [f"{inside}/dex_schedule.yml"]


def test_a_document_is_held_to_the_dbt_paths_of_the_checkout_that_applies_it(
    repo, tmp_path
):
    from exmergo_dex_core.transform.portable import plan_digest

    inside = _orchestration_at(repo, "analytics/orch")
    with DexEngine.from_repo(str(repo)) as engine:
        plan_id = engine.plan(
            "o", edits=[_edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT)]
        ).plan_id
        document = engine.export_plan(plan_id).plan
    second = _checkout(repo, tmp_path)
    shutil.copytree(repo / inside, second / inside, dirs_exist_ok=True)
    _set_model_paths(second / "analytics", ["models", "orch"])
    with (
        DexEngine.from_repo(str(second)) as engine,
        pytest.raises(PlanError, match=r"inside the dbt project's model paths"),
    ):
        engine.apply_plan_document(document, expect_digest=plan_digest(document))
    assert not (second / inside / "dex_schedule.yml").exists()


def _model_paths_edit(repo: Path, model_paths: object) -> PlanEdit:
    document = yaml.safe_load(
        (repo / "analytics/dbt_project.yml").read_text(encoding="utf-8")
    )
    document["model-paths"] = model_paths
    return PlanEdit(
        path="dbt_project.yml",
        new_content=yaml.safe_dump(document, sort_keys=False),
        kind=EditKind.PROJECT_YML,
    )


def test_an_unparsed_plan_moving_a_dbt_path_over_the_schedule_as_text_is_refused(
    repo,
):
    """``--no-parse`` stores a plan dbt never reads, so a ``model-paths`` written
    as one string (which dbt's parse would refuse) reaches the overlap check,
    which reads it as the one path it names."""

    inside = _orchestration_at(repo, "analytics/orch")
    with (
        DexEngine.from_repo(str(repo)) as engine,
        pytest.raises(PlanError, match=r"model paths \(orch\)"),
    ):
        engine.plan(
            "o",
            edits=[
                _model_paths_edit(repo, "orch"),
                _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT),
            ],
            no_parse=True,
        )


def test_an_unparsed_plan_keeping_it_apart_as_text_plans(repo):
    inside = _orchestration_at(repo, "analytics/orch")
    with DexEngine.from_repo(str(repo)) as engine:
        planned = engine.plan(
            "o",
            edits=[
                _model_paths_edit(repo, "models"),
                _edit(f"{inside}/dex_schedule.yml", SCHEDULE_TEXT),
            ],
            no_parse=True,
        )
    assert f"{inside}/dex_schedule.yml" in planned.paths


def _toggle_payload(repo: Path, schedule_path: str) -> dict:
    (repo / "analytics/models/staging/fees.sql").write_text(
        "select {% if var('fee_flag', true) %}1{% else %}0{% endif %} as fee\n",
        encoding="utf-8",
    )
    return {
        "edits": [
            {
                "path": "models/staging/fees.sql",
                "kind": "model_sql",
                "content": (
                    "select {% if var('fee_flag', true) %}2{% else %}0{% endif %}"
                    " as fee\n"
                ),
            },
            {
                "path": schedule_path,
                "kind": "orchestration_yml",
                "content": DBT_SHAPED_SCHEDULE,
            },
        ],
        "toggle": {
            "variable": "fee_flag",
            "on_value": True,
            "off_value": False,
            "columns": ["fee"],
        },
    }


def _cli_plan(repo: Path, monkeypatch, capsys, payload: dict) -> dict:
    path = repo / "payload.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    monkeypatch.chdir(repo)
    main(["transform", "plan", "orchestration", "--edits-file", str(path)])
    return json.loads(capsys.readouterr().out)


@pytest.mark.parametrize(
    "where", ["models", ORCH], ids=["spelled_like_a_dbt_path", "beside"]
)
def test_a_toggle_compiles_the_dbt_project_without_the_schedule(
    repo, monkeypatch, capsys, where
):
    """The toggle check compiles every model in a copy of the dbt project with
    the plan's edits written in. With orchestration.path spelled like a dbt path
    (``models``, beside the dbt project), the schedule's path read from the copy's
    root is a model properties file holding ``models: 5``, which dbt cannot
    parse; the copy holds the dbt project's edits only, wherever the schedule
    sits. The analysis also reads the dbt project as the plan leaves it, which
    never holds the schedule either."""

    from exmergo_dex_core.transform.build import ShadowRun

    written: list[str] = []
    original = ShadowRun.write

    def spy(self, rel_path: str, text: str) -> None:
        written.append(rel_path)
        original(self, rel_path, text)

    monkeypatch.setattr(ShadowRun, "write", spy)
    path = f"{_orchestration_at(repo, where)}/dex_schedule.yml"
    envelope = _cli_plan(repo, monkeypatch, capsys, _toggle_payload(repo, path))
    assert envelope["status"] == "ok", envelope
    assert path in envelope["data"]["paths"]
    # The copy took the model edit, at each proposed value, and never the schedule.
    assert written == ["models/staging/fees.sql"] * 2, written
    toggle = envelope["data"]["toggle"]
    assert "analysis_failed" not in toggle, toggle
    # Both branches compiled: a branch dbt could not compile leaves every record
    # unchecked (compile_unavailable) or contradicted (branch_compile_failed),
    # and names the failure among the limits.
    assert not any("compile" in limit for limit in toggle["limits"]), toggle
    assert "compile_unavailable" not in json.dumps(toggle)
    assert "compile_failed" not in json.dumps(toggle)
    assert toggle["limits"] == [] and toggle["completeness"] == "complete", toggle
    # The judgement ran on what dbt compiled: fees still outputs the governed
    # column with the flag off.
    (fees,) = (r for r in toggle["models"] if r["model"] == "fees")
    assert fees["finding"] == "governed_column_present_when_off", fees
    assert fees["branches"]["off"] == ["fee"], fees


def test_the_dbt_project_as_a_plan_leaves_it_never_holds_an_orchestration_file(
    repo,
):
    """Rename, remove, retirement and the toggle read the dbt project as the
    plan leaves it. An orchestration path is read from the repository root, so
    one spelled like a file of the dbt project is not that file: an upsert adds
    nothing to the project and a delete takes nothing out of it."""

    from exmergo_dex_core.dbt_project import load as load_project
    from exmergo_dex_core.transform.propagate import _project_after_edits

    view = load_project(repo / "analytics")
    kept = next(path for path in view.files if path.endswith(".yml"))
    after = _project_after_edits(
        view,
        [
            _edit("models/dex_schedule.yml", DBT_SHAPED_SCHEDULE),
            _edit(kept, None, EditOp.DELETE),
        ],
    )
    assert "models/dex_schedule.yml" not in after.files
    assert after.files[kept].content == view.files[kept].content


def test_the_files_a_declaration_reads_after_a_plan_hold_no_orchestration_file(repo):
    """Declarations read every project file as an earlier plan leaves it, YAML
    included; the orchestration project's files are not among them."""

    from exmergo_dex_core.dbt_project import load as load_project
    from exmergo_dex_core.transform.declarations import post_change_files

    view = load_project(repo / "analytics")
    kept = next(path for path in view.files if path.endswith(".yml"))
    files = post_change_files(
        view,
        [
            _edit("models/dex_schedule.yml", DBT_SHAPED_SCHEDULE),
            _edit(kept, None, EditOp.DELETE),
        ],
    )
    assert "models/dex_schedule.yml" not in files
    assert files[kept] == view.files[kept].content


def test_an_orchestration_delete_reaches_no_node_of_the_dbt_project():
    """A failed prerequisite is `independent` of a plan only where the plan's
    reach is bounded. Deleting an orchestration file changes no dbt node;
    deleting a model still can change any."""

    from exmergo_dex_core.transform.prerequisites import _reaches_any_node

    assert _reaches_any_node(_edit(SCHEDULE, None, EditOp.DELETE)) is False
    assert _reaches_any_node(_edit(SCHEDULE, SCHEDULE_TEXT)) is False
    model = PlanEdit(
        path="models/staging/stg_orders.sql",
        new_content=None,
        op=EditOp.DELETE,
        kind=EditKind.MODEL_SQL,
    )
    assert _reaches_any_node(model) is True


def test_a_schedule_in_a_folder_named_like_a_layer_leaves_its_gitkeep(repo):
    """`transform init` leaves an empty .gitkeep in each layer folder, and a
    plan writing the first file into one drops it. An orchestration.path of
    `models/intermediate` beside the dbt project in `analytics/` is not that
    folder: the schedule written there leaves the dbt project's keeper."""

    keeper = repo / "analytics/models/intermediate/.gitkeep"
    keeper.parent.mkdir(parents=True)
    keeper.write_text("", encoding="utf-8")
    path = f"{_orchestration_at(repo, 'models/intermediate')}/dex_schedule.yml"
    planned = _plan(repo, _edit(path, SCHEDULE_TEXT))
    assert planned.paths == [path]


# --- each refusal says which rule refused ---------------------------------------------


@pytest.mark.parametrize(
    "path",
    [
        f"{ORCH}\\dex_schedule.yml",
        f"/{SCHEDULE}",
        "\\\\server\\share\\orchestration\\dex_schedule.yml",
    ],
    ids=["backslash", "posix_absolute", "unc"],
)
def test_a_backslash_or_absolute_path_is_refused_as_such(surface, path):
    with pytest.raises(PlanError, match="from the repository root with forward"):
        surface.contained(path)


@pytest.mark.parametrize(
    "path",
    [
        f"{ORCH}/../{ORCH}/dex_schedule.yml",
        f"{ORCH}/./dex_schedule.yml",
        f"{ORCH}//dex_schedule.yml",
        f"{ORCH}/src/x/defs/../defs/y/defs.yaml",
    ],
    ids=["dot_dot", "dot", "empty", "dot_dot_within"],
)
def test_a_dot_or_empty_segment_is_refused_as_such(surface, path):
    with pytest.raises(PlanError, match=r"holds no '\.', '\.\.' or empty segment"):
        surface.contained(path)


def test_the_same_paths_written_plainly_are_admitted(surface):
    assert surface.contained(SCHEDULE) == surface.base / "dex_schedule.yml"
    assert surface.contained(DEFS) == surface.base / "src/x/defs/y/defs.yaml"


# --- each document is a mapping -------------------------------------------------------


@pytest.mark.parametrize(
    "content",
    ["- a\n- b\n", "just text\n", "", f"type: {DEX}\n---\n- a\n"],
    ids=["list", "scalar", "empty", "second_document_a_list"],
)
def test_a_document_that_is_not_a_mapping_refuses_the_plan(surface, content):
    with pytest.raises(PlanError, match="each document is a YAML mapping"):
        admit_orchestration_edit(_edit(DEFS, content), surface)


def test_every_document_a_mapping_plans(surface):
    admit_orchestration_edit(
        _edit(DEFS, f"type: {DEX}\nattributes: {{}}\n---\ntype: {DBT}\n"), surface
    )


# --- the dbt readers never read an orchestration file ---------------------------------


def test_a_model_delete_beside_a_schedule_holding_a_models_key_plans(repo):
    """The deletion guard reads the project as the plan leaves it; the
    schedule is not part of it, whatever keys it holds."""

    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content=None,
        op=EditOp.DELETE,
        kind=EditKind.MODEL_SQL,
    )
    planned = _plan(repo, model, _edit(SCHEDULE, DBT_SHAPED_SCHEDULE))
    assert sorted(planned.paths) == sorted([model.path, SCHEDULE])


def test_the_model_delete_alone_plans(repo):
    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content=None,
        op=EditOp.DELETE,
        kind=EditKind.MODEL_SQL,
    )
    assert _plan(repo, model).paths == [model.path]


def test_build_drift_never_reads_an_orchestration_file(dbt_project_dir):
    from exmergo_dex_core.transform.evidence import plan_drift

    assert plan_drift([_edit(SCHEDULE, SCHEDULE_TEXT)], dbt_project_dir) == []


def test_build_drift_still_reads_a_model_changed_since(dbt_project_dir):
    from exmergo_dex_core.transform.evidence import plan_drift

    model = PlanEdit(
        path="models/staging/stg_customers.sql",
        new_content="select 9 as customer_id\n",
        kind=EditKind.MODEL_SQL,
    )
    assert [d.path for d in plan_drift([model], dbt_project_dir)] == [model.path]


def test_plans_apply_without_a_format_writes_through_the_surface(repo):
    """``plans.apply`` with no ``project_format`` is dbt's own writer, the
    route a library caller takes; it writes orchestration files through the
    surface it is given, and refuses them without one."""

    from exmergo_dex_core.transform import plans as plans_mod
    from exmergo_dex_core.transform.orchestration_edits import orchestration_surface

    plan_id = _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).plan_id
    with DexEngine.from_repo(str(repo)) as engine:
        store = engine.require_full_store("applying a plan")
        with pytest.raises(PlanError, match="orchestration is off here"):
            plans_mod.apply(plan_id, repo, store=store)
        assert not (repo / SCHEDULE).exists()
        result = plans_mod.apply(
            plan_id,
            repo,
            store=store,
            orchestration=orchestration_surface(engine.config, repo),
        )
    assert result.written == [SCHEDULE]


#: A schedule whose YAML reads as dbt model properties, with a test naming a
#: model nothing defines. Admitted (a mapping); never read as dbt's.
PROPERTIES_SHAPED_SCHEDULE = """\
version: 1
entries: []
models:
  - name: stg_customers
    columns:
      - name: customer_id
        tests:
          - relationships:
              to: ref('ghost_model')
              field: customer_id
"""


def test_grounding_never_reads_a_schedule_spelled_like_a_dbt_file(repo):
    """With orchestration.path spelled like a dbt path (``models``, at the
    repository root, beside the dbt project), the schedule's path read from
    the dbt project's root would be a model properties file. Grounding reads
    the dbt project's files only."""

    where = _orchestration_at(repo, "models")
    plan_id = _plan(
        repo, _edit(f"{where}/dex_schedule.yml", PROPERTIES_SHAPED_SCHEDULE)
    ).plan_id
    with DexEngine.from_repo(str(repo)) as engine:
        grounded = engine.ground(plan_id)
    assert "ghost_model" not in json.dumps(grounded.model_dump(mode="json"))


def test_grounding_reads_the_same_yaml_as_a_dbt_properties_file(repo):
    properties = PlanEdit(
        path="models/staging/ghost.yml",
        new_content=PROPERTIES_SHAPED_SCHEDULE.replace(
            "version: 1\nentries: []\n", "version: 2\n"
        ),
        kind=EditKind.SCHEMA_YML,
    )
    with DexEngine.from_repo(str(repo)) as engine:
        # Unparsed: dbt would refuse the second entry for stg_customers, and
        # this case is about what grounding reads, not what dbt accepts.
        plan_id = engine.plan("o", edits=[properties], no_parse=True).plan_id
        grounded = engine.ground(plan_id)
    assert "ghost_model" in json.dumps(grounded.model_dump(mode="json"))


# --- classify: every document read on its own ----------------------------------------


def test_a_component_beside_an_empty_document_is_executable():
    assert _class("type: hostile.Component\n---\n") is ArtifactClass.EXECUTABLE


def test_an_allowed_component_beside_an_empty_document_stays_unknown():
    # The empty document is read as nothing, so it is not called declarative.
    assert _class(DEX_DEFS + "---\n") is ArtifactClass.UNKNOWN


@pytest.mark.parametrize("first", [True, False], ids=["bomb_first", "bomb_second"])
def test_a_component_beside_a_document_past_the_bound_is_executable(first):
    bomb, component = "a: &a [*a]\n", "type: hostile.Component\n"
    content = (bomb + "---\n" + component) if first else (component + "---\n" + bomb)
    classified = classify_content(content, path=DEFS)
    assert classified.artifact_class is ArtifactClass.EXECUTABLE
    assert {s.signal for s in classified.signals} >= {
        "alias_expansion",
        "component_type",
    }


def test_an_allowed_component_beside_a_document_past_the_bound_is_unknown():
    assert _class("a: &a [*a]\n---\n" + DEX_DEFS) is ArtifactClass.UNKNOWN


# --- YAML bounded before anything is built -------------------------------------------


def _merge_chain(levels: int) -> str:
    """Each mapping merges the one before it twice: a short file whose merged
    pairs double at every level while PyYAML builds it."""

    lines = ["l0: &l0 {a: 1, b: 2}"]
    lines += [
        f"l{i}: &l{i} {{<<: [*l{i - 1}, *l{i - 1}], k{i}: 1}}"
        for i in range(1, levels + 1)
    ]
    return "\n".join(lines) + "\n"


class _Built(Exception):  # noqa: N818 - a signal, not an error
    """Raised where PyYAML starts building a merged mapping."""


def _outcome(call) -> object:
    """What ``call`` returns or raises, read without letting a failure's
    traceback reach the report: its frames hold the YAML nodes, whose repr is
    exponential in the very chain under test, so a report would hang."""

    try:
        return call()
    except (_Built, PlanError, RecursionError) as raised:
        return raised


def test_a_chain_of_merges_is_refused_before_it_is_built(surface, monkeypatch):
    def refuse(self, node):  # pragma: no cover - reached only by the defect
        raise _Built

    monkeypatch.setattr(yaml.constructor.SafeConstructor, "flatten_mapping", refuse)
    admitted = _outcome(
        lambda: admit_orchestration_edit(_edit(DEFS, _merge_chain(40)), surface)
    )
    classified = _outcome(lambda: _class(_merge_chain(40)))
    assert type(admitted) is PlanError
    assert "past 10000 values" in str(admitted)
    assert classified is not ArtifactClass.DECLARATIVE
    assert isinstance(classified, ArtifactClass)


def test_a_short_chain_of_merges_plans(surface):
    admit_orchestration_edit(_edit(DEFS, _merge_chain(2)), surface)


def _nested(levels: int) -> str:
    return "a: " + "[" * levels + "]" * levels + "\n"


def test_nesting_past_the_parser_stack_is_refused_as_too_deep(surface):
    admitted = _outcome(
        lambda: admit_orchestration_edit(_edit(DEFS, _nested(5000)), surface)
    )
    classified = _outcome(lambda: _class(_nested(5000)))
    assert type(admitted) is PlanError
    assert "nests deeper than 100 levels" in str(admitted)
    assert classified is ArtifactClass.UNKNOWN


def test_nesting_within_the_bound_plans(surface):
    admit_orchestration_edit(_edit(DEFS, _nested(50)), surface)


# --- admission before a schedule is left out as unchanged ----------------------------

TEMPLATED_SCHEDULE = 'version: 1\nnote: "{{ x }}"\nentries: []\n'


def test_a_schedule_already_holding_a_template_is_refused_when_submitted(repo):
    (repo / SCHEDULE).write_text(TEMPLATED_SCHEDULE, encoding="utf-8")
    with pytest.raises(PlanError, match="holds '\\{\\{'"):
        _plan(repo, _edit(SCHEDULE, TEMPLATED_SCHEDULE))


def test_a_valid_schedule_already_on_disk_stores_no_plan(repo):
    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    assert not _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).plan_id


# --- orchestration.path's own segments -----------------------------------------------


def test_a_root_windows_cannot_hold_is_refused(tmp_path):
    rooted = OrchestrationSurface(repo_root=tmp_path, path="orch.")
    with pytest.raises(PlanError, match=r"'orch\.'"):
        rooted.contained("orch./dex_schedule.yml")


def test_a_root_windows_holds_is_admitted(tmp_path):
    rooted = OrchestrationSurface(repo_root=tmp_path, path="orch")
    assert rooted.contained("orch/dex_schedule.yml").name == "dex_schedule.yml"


# --- a destination that is not a file ------------------------------------------------


def test_a_folder_where_the_schedule_goes_is_refused_at_plan(repo):
    (repo / SCHEDULE).mkdir()
    with pytest.raises(PlanError, match="is not a file"):
        _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT))


def test_a_file_where_a_folder_on_the_way_goes_is_refused_at_plan(repo):
    (repo / ORCH / "src").mkdir()
    (repo / ORCH / "src" / "x").write_text("not a folder\n", encoding="utf-8")
    with pytest.raises(PlanError, match="needs the folder 'src/x'"):
        _plan(repo, _edit(DEFS, DEX_DEFS))


def test_a_folder_put_there_after_planning_refuses_with_nothing_written(repo):
    plan_id = _mixed(repo)
    (repo / SCHEDULE).mkdir()
    with pytest.raises(PlanError, match="is not a file"):
        _apply(repo, plan_id)
    assert not (repo / "analytics/models/staging/mart.sql").exists()


def test_the_same_mixed_plan_with_nothing_in_the_way_applies(repo):
    plan_id = _mixed(repo)
    assert sorted(_apply(repo, plan_id).written) == sorted(
        ["models/staging/mart.sql", SCHEDULE]
    )


# --- staged writes: a failure writes neither side ------------------------------------


def test_a_schedule_that_cannot_be_written_leaves_the_model_unwritten(
    repo, monkeypatch
):
    from exmergo_dex_core.transform import orchestration_edits

    plan_id = _mixed(repo)

    def refuse(path, content, **_):
        raise PermissionError(f"cannot write {path.name}")

    monkeypatch.setattr(orchestration_edits, "write_project_file", refuse)
    with pytest.raises(PermissionError):
        _apply(repo, plan_id)
    assert not (repo / "analytics/models/staging/mart.sql").exists()
    assert list((repo / ORCH).iterdir()) == []


def test_a_model_conflict_leaves_no_staged_schedule_behind(repo):
    plan_id = _mixed(repo)
    (repo / "analytics/models/staging/mart.sql").write_text("select 2\n")
    result = _apply(repo, plan_id)
    assert result.written == []
    assert [c["path"] for c in result.conflicts] == ["models/staging/mart.sql"]
    assert list((repo / ORCH).iterdir()) == []


def test_a_staged_delete_is_put_back_when_the_dbt_write_fails(repo, monkeypatch):
    from exmergo_dex_core import dbt_project

    (repo / SCHEDULE).write_text(SCHEDULE_TEXT, encoding="utf-8")
    model = PlanEdit(
        path="models/staging/mart.sql", new_content=MART, kind=EditKind.MODEL_SQL
    )
    plan_id = _plan(repo, model, _edit(SCHEDULE, None, EditOp.DELETE)).plan_id

    def fail(*_args, **_kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(dbt_project, "write_edits", fail)
    with pytest.raises(OSError, match="disk full"):
        _apply(repo, plan_id)
    assert (repo / SCHEDULE).read_text(encoding="utf-8") == SCHEDULE_TEXT
    assert [p.name for p in (repo / ORCH).iterdir()] == ["dex_schedule.yml"]


# --- the conflicts a stale schedule lists beside the dbt side's ----------------------


def _rename_pair(project: Path) -> list[PlanEdit]:
    from exmergo_dex_core.edits import content_hash

    old = "select 1 as id\n"
    (project / "models/staging/Mart.sql").write_text(old, encoding="utf-8")
    return [
        PlanEdit(
            path="models/staging/Mart.sql",
            op=EditOp.DELETE,
            kind=EditKind.MODEL_SQL,
            old_content_hash=content_hash(old),
        ),
        PlanEdit(
            path="models/staging/mart.sql",
            new_content="select 2 as id\n",
            kind=EditKind.MODEL_SQL,
        ),
    ]


def _case_insensitive_paths(monkeypatch, project: Path) -> None:
    """Resolve the new spelling to the file on disk, as a case-insensitive
    disk does, whatever disk the test runs on."""

    from exmergo_dex_core import dbt_project

    real = dbt_project.contained_path

    def resolve(root, rel_path, view):
        if rel_path == "models/staging/mart.sql":
            return project / "models/staging/Mart.sql"
        return real(root, rel_path, view)

    monkeypatch.setattr(dbt_project, "contained_path", resolve)


def test_a_case_only_rename_is_no_conflict_beside_a_stale_schedule(
    dbt_project_dir, monkeypatch
):
    from exmergo_dex_core.transform.orchestration_edits import dbt_conflicts

    edits = _rename_pair(dbt_project_dir)
    _case_insensitive_paths(monkeypatch, dbt_project_dir)
    assert dbt_conflicts(edits, dbt_project_dir).conflicts == []


def test_the_renamed_file_edited_by_hand_is_listed_as_the_writer_lists_it(
    dbt_project_dir, monkeypatch
):
    from exmergo_dex_core.dbt_project import write_edits
    from exmergo_dex_core.transform.orchestration_edits import dbt_conflicts

    edits = _rename_pair(dbt_project_dir)
    (dbt_project_dir / "models/staging/Mart.sql").write_text("select 9\n")
    _case_insensitive_paths(monkeypatch, dbt_project_dir)
    found = [c.path for c in dbt_conflicts(edits, dbt_project_dir).conflicts]
    written = write_edits(edits, dbt_project_dir, confirmed=False)
    assert written.written == []
    assert "models/staging/Mart.sql" in found
    assert found == [c.path for c in written.conflicts]


# --- one dbt_project.yml edit, so the paths read are the ones the plan leaves --------


def _project_edit(repo: Path, note: str) -> PlanEdit:
    text = (repo / "analytics/dbt_project.yml").read_text(encoding="utf-8")
    return PlanEdit(
        path="dbt_project.yml",
        new_content=text + f"# {note}\n",
        kind=EditKind.PROJECT_YML,
    )


def test_two_dbt_project_edits_beside_a_schedule_are_refused(repo):
    with pytest.raises(PlanError, match=r"2 edits of dbt_project\.yml"):
        _plan(
            repo,
            _project_edit(repo, "a"),
            _project_edit(repo, "b"),
            _edit(SCHEDULE, SCHEDULE_TEXT),
        )


def test_one_dbt_project_edit_beside_a_schedule_plans(repo):
    planned = _plan(repo, _project_edit(repo, "a"), _edit(SCHEDULE, SCHEDULE_TEXT))
    assert sorted(planned.paths) == sorted(["dbt_project.yml", SCHEDULE])


def test_the_dbt_paths_are_read_once_for_the_plan(repo, monkeypatch):
    from exmergo_dex_core.transform import plans as plans_mod

    calls: list[int] = []
    real = plans_mod._proposed_path_families

    def counted(view, edits):
        calls.append(1)
        return real(view, edits)

    monkeypatch.setattr(plans_mod, "_proposed_path_families", counted)
    other = f"{ORCH}/src/x/defs/z/defs.yaml"
    _plan(
        repo,
        _edit(SCHEDULE, SCHEDULE_TEXT),
        _edit(DEFS, DEX_DEFS),
        _edit(other, DEX_DEFS),
    )
    assert len(calls) == 1


# --- a credential in a store never reaches a diff ------------------------------------

SECRET = "hunter2-not-a-real-one"  # noqa: S105 - a planted value, never real


def _defs_with_store(option: str) -> str:
    return DEX_DEFS + f"  store:\n    backend: postgres\n    {option}\n"


def test_a_credential_on_disk_refuses_the_plan_without_repeating_it(repo):
    (repo / DEFS).parent.mkdir(parents=True)
    (repo / DEFS).write_text(_defs_with_store(f"password: {SECRET}"), encoding="utf-8")
    with pytest.raises(PlanError, match=r"store\.password") as refused:
        _plan(repo, _edit(DEFS, DEX_DEFS))
    assert SECRET not in str(refused.value)


def test_a_credential_proposed_refuses_the_plan_without_repeating_it(repo):
    content = _defs_with_store(f"endpoint: postgres://u:{SECRET}@h/db")
    with pytest.raises(PlanError, match="connection string") as refused:
        _plan(repo, _edit(DEFS, content))
    assert SECRET not in str(refused.value)


def test_a_connection_string_as_the_backend_refuses_the_plan_without_repeating_it(
    repo,
):
    (repo / DEFS).parent.mkdir(parents=True)
    leaked = DEX_DEFS + f"  store:\n    backend: postgres://u:{SECRET}@h/db\n"
    (repo / DEFS).write_text(leaked, encoding="utf-8")
    with pytest.raises(PlanError, match=r"store\.backend") as refused:
        _plan(repo, _edit(DEFS, DEX_DEFS))
    assert SECRET not in str(refused.value)


def test_a_store_naming_its_variable_plans_and_shows_its_diff(repo):
    planned = _plan(repo, _edit(DEFS, _defs_with_store("password_env: DEX_STORE_PW")))
    assert planned.paths == [DEFS]
    assert "DEX_STORE_PW" in json.dumps(planned.diffs)


@pytest.mark.parametrize(
    "backend", ["tenant+eu", "tenant@eu", "a++b", "tenant+", " \ttenant@eu\t "]
)
def test_a_registered_store_name_plans_and_shows_its_diff(repo, backend):
    document = yaml.safe_load(DEX_DEFS)
    document["attributes"]["store"] = {"backend": backend}
    content = yaml.safe_dump(document, sort_keys=False)
    planned = _plan(repo, _edit(DEFS, content))
    assert planned.paths == [DEFS]
    assert backend.strip() in planned.diffs[0]["unified"]


def test_a_credential_written_after_planning_refuses_the_apply(repo):
    (repo / DEFS).parent.mkdir(parents=True)
    (repo / DEFS).write_text(DEX_DEFS, encoding="utf-8")
    plan_id = _plan(repo, _edit(DEFS, DEX_DEFS.replace("analytics", "dbt"))).plan_id
    leaked = _defs_with_store(f"token: {SECRET}")
    (repo / DEFS).write_text(leaked, encoding="utf-8")
    with pytest.raises(PlanError, match=r"store\.token") as refused:
        _apply(repo, plan_id)
    assert SECRET not in str(refused.value)
    assert (repo / DEFS).read_text(encoding="utf-8") == leaked


# --- the compiled manifest is not read to place a schedule ---------------------------


def _corrupt_manifest(project: Path) -> None:
    from exmergo_dex_core.dbt_project import manifest_file

    manifest = manifest_file(project)
    manifest.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_text("{ not json", encoding="utf-8")


def test_a_corrupt_manifest_does_not_stop_a_schedule_applying(repo):
    plan_id = _plan(repo, _edit(SCHEDULE, SCHEDULE_TEXT)).plan_id
    _corrupt_manifest(repo / "analytics")
    assert _apply(repo, plan_id).written == [SCHEDULE]


def test_a_corrupt_manifest_does_not_stop_a_schedule_document_applying(repo, tmp_path):
    from exmergo_dex_core.transform.portable import plan_digest

    document = _exported_schedule(repo)
    second = _checkout(repo, tmp_path)
    _corrupt_manifest(second / "analytics")
    with DexEngine.from_repo(str(second)) as engine:
        result = engine.apply_plan_document(
            document, expect_digest=plan_digest(document)
        )
    assert result.written == [SCHEDULE]
