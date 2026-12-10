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
    "duplicate_type_last_arbitrary": f"type: {DEX}\ntype: evil.Class\nattributes: {{}}\n",
    "duplicate_type_last_allowed": f"type: evil.Class\ntype: {DEX}\nattributes: {{}}\n",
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
    assert {
        _class(c) for c in READ_AS_DAGSTER_READS.values()
    } >= {ArtifactClass.DECLARATIVE, ArtifactClass.EXECUTABLE}


def test_a_template_in_a_second_document_is_executable():
    content = (
        f"type: {DEX}\nattributes: {{}}\n---\n"
        + _component('  target: "{{ some_function() }}"\n')
    )
    classified = classify_content(content, path=DEFS)
    assert classified.artifact_class is ArtifactClass.EXECUTABLE
    assert any(s.where.startswith("document 2: ") for s in classified.signals)


def test_an_allowed_template_in_a_second_document_stays_declarative():
    content = (
        f"type: {DEX}\nattributes: {{}}\n---\n"
        + _component('  target: "{{ env.DBT_TARGET }}"\n')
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
        "entries:\n  - model: \"{{ x }}\"\n",
        "\"{{ x }}\": 1\nentries: []\n",
        "# {{ x }}\nentries: []\n",
    ],
    ids=["value", "key", "comment"],
)
def test_a_template_anywhere_in_the_schedule_refuses_the_plan(surface, where):
    with pytest.raises(PlanError, match="line"):
        admit_orchestration_edit(_edit(SCHEDULE, "version: 1\n" + where), surface)


def test_the_schedule_without_one_plans(surface):
    admit_orchestration_edit(_edit(SCHEDULE, SCHEDULE_TEXT), surface)
