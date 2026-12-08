"""The component-file rule both readers share (#1720, #1721).

``exmergo_dex_core.orchestration_templates`` is the one statement of which
templates and keys a Dex orchestration project's ``defs.yaml`` may hold: the
Dex dbt component refuses to load what it refuses, and ``transform classify``
calls it executable. Each case is a pair: the form built to break the rule,
which must be reported, and the same form held to it, which must not.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core.orchestration_templates import (
    ALLOWED_COMPONENT_TYPES,
    DEX_COMPONENT_TYPE,
    ENV_TEMPLATE_ATTRIBUTES,
    REFUSED_FILE_KEYS,
    TemplateProblem,
    attribute_problems,
    component_file_problems,
    credential_name,
    without_allowed_templates,
)

PAIRS = [
    # (case, attributes that break the rule, the problem, attributes that hold)
    (
        "a credential through env",
        {"target": "{{ env.DAGSTER_CLOUD_API_TOKEN }}"},
        TemplateProblem("target", "env_name"),
        {"target": "{{ env.DBT_TARGET }}"},
    ),
    (
        "a call",
        {"target": "{{ some_function() }}"},
        TemplateProblem("target", "not_allowed"),
        {"target": "{{ env.DBT_TARGET }}"},
    ),
    (
        "the deprecated project_root",
        {"project": "{{ project_root }}/../dbt"},
        TemplateProblem("project", "not_allowed"),
        {"project": "{{ context.project_root }}/../dbt"},
    ),
    (
        "a block",
        {"target": "{%- set x = 1 -%}prod"},
        TemplateProblem("target", "block"),
        {"target": "prod"},
    ),
    (
        "a comment",
        {"target": "prod{# why #}"},
        TemplateProblem("target", "block"),
        {"target": "prod"},
    ),
    (
        "an unclosed template",
        {"target": "{{ env.DBT_TARGET"},
        TemplateProblem("target", "unclosed"),
        {"target": "{{ env.DBT_TARGET }}"},
    ),
    (
        "a variable outside DEX_ and DBT_",
        {"target": "{{ env.HOME }}"},
        TemplateProblem("target", "env_name"),
        {"target": "{{ env.DEX_TARGET }}"},
    ),
    (
        "a DBT_ name with a credential part",
        {"target": "{{ env.DBT_DSN }}"},
        TemplateProblem("target", "env_name"),
        {"target": "{{ env.DBT_TARGET }}"},
    ),
    (
        "a DEX_ name secret_like reads",
        {"target": "{{ env.DEX_PASSWORD }}"},
        TemplateProblem("target", "env_name"),
        {"target": "{{ env.DEX_TARGET }}"},
    ),
    (
        "a lower-case name",
        {"target": "{{ env.dbt_target }}"},
        TemplateProblem("target", "env_name"),
        {"target": "{{ env.DBT_TARGET }}"},
    ),
    (
        "env outside target, project and schedule",
        {"translation": {"description": "{{ env.DBT_TARGET }}"}},
        TemplateProblem("translation.description", "env_attribute"),
        {"translation": {"description": "{{ context.project_root }}"}},
    ),
    (
        "env in a list item outside them",
        {"cli_args": ["build", "{{ env.DBT_TARGET }}"]},
        TemplateProblem("cli_args[1]", "env_attribute"),
        {"cli_args": ["build", "--target", "prod"]},
    ),
    (
        "env nested under project",
        {"project": {"project_dir": "../dbt", "target": "{{ env.DBT_PASS }}"}},
        TemplateProblem("project.target", "env_name"),
        {"project": {"project_dir": "../dbt", "target": "{{ env.DBT_TARGET }}"}},
    ),
]


@pytest.mark.parametrize(
    ("breaks", "problem"), [(p[1], p[2]) for p in PAIRS], ids=[p[0] for p in PAIRS]
)
def test_the_break_case_is_reported_where_it_is(breaks, problem):
    assert attribute_problems(breaks) == [problem]


@pytest.mark.parametrize("holds", [p[3] for p in PAIRS], ids=[p[0] for p in PAIRS])
def test_the_hold_case_is_not(holds):
    assert attribute_problems(holds) == []


def test_every_template_is_reported_in_document_order():
    attributes = {
        "target": "{{ env.DBT_TARGET }}{{ env.HOME }}",
        "schedule": "{{ context.project_root }}/{% raw %}",
    }
    assert attribute_problems(attributes) == [
        TemplateProblem("target", "env_name"),
        TemplateProblem("schedule", "block"),
    ]


def test_no_problem_carries_the_text_it_refused():
    problems = attribute_problems({"target": "{{ env.DEX_SECRET_hunter2 }}"})
    assert problems == [TemplateProblem("target", "env_name")]
    assert "hunter2" not in repr(problems)


@pytest.mark.parametrize("key", REFUSED_FILE_KEYS)
def test_a_refused_file_key_is_reported_before_the_attributes(key):
    document = {
        "type": DEX_COMPONENT_TYPE,
        key: {},
        "attributes": {"target": "{{ env.HOME }}"},
    }
    assert component_file_problems(document) == [
        TemplateProblem(key, "file_key"),
        TemplateProblem("target", "env_name"),
    ]


def test_a_file_of_type_and_attributes_alone_holds():
    document = {
        "type": DEX_COMPONENT_TYPE,
        "attributes": {
            "project": "{{ context.project_root }}/../dbt",
            "schedule": "{{ context.project_root }}/dex_schedule.yml",
            "target": "{{ env.DBT_TARGET }}",
        },
    }
    assert component_file_problems(document) == []


@pytest.mark.parametrize(
    ("name", "credential"),
    [
        ("DBT_TARGET", False),
        ("DEX_STORE_DSN", True),
        ("DBT_DATABASE_URL", True),
        ("DEX_API_KEY", True),
        ("DBT_PASS", True),
        ("DEX_AUTH_HEADER", True),
        ("DAGSTER_CLOUD_API_TOKEN", True),
        ("DBT_PROFILES_DIR", False),
    ],
)
def test_a_credential_name_is_read_by_its_parts(name, credential):
    assert credential_name(name) is credential


def test_only_the_refused_templates_survive_stripping():
    attributes = {
        "project": "{{ context.project_root }}/../dbt",
        "target": "{{ env.DBT_TARGET }}",
        "translation": {"description": "{{ node.name }} and {{ env.DBT_TARGET }}"},
        "cli_args": ["build"],
    }
    assert without_allowed_templates(attributes) == {
        "project": "/../dbt",
        "target": "",
        "translation": {"description": "{{ node.name }} and {{ env.DBT_TARGET }}"},
        "cli_args": ["build"],
    }


def test_the_allowed_types_are_dexs_component_and_dagsters_dbt_component():
    assert ALLOWED_COMPONENT_TYPES == (
        "exmergo_dex_core.dagster.DexDbtProjectComponent",
        "dagster_dbt.DbtProjectComponent",
    )
    assert ENV_TEMPLATE_ATTRIBUTES == ("target", "project", "schedule")
