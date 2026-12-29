"""The component-file rule both readers share (#1720, #1721).

``exmergo_dex_core.orchestration_templates`` is the one statement of which
templates and keys a Dex orchestration project's ``defs.yaml`` may hold: the
Dex dbt component refuses to load what it refuses, and ``transform classify``
calls it executable. Each case is a pair: the form built to break the rule,
which must be reported, and the same form held to it, which must not.
"""

from __future__ import annotations

import time

import pytest
import yaml

from exmergo_dex_core.orchestration_templates import (
    ALLOWED_COMPONENT_TYPES,
    DEX_COMPONENT_TYPE,
    ENV_TEMPLATE_ATTRIBUTES,
    MAX_EXPANDED_VALUES,
    MAX_NESTING_DEPTH,
    REFUSED_FILE_KEYS,
    TemplateProblem,
    attribute_problems,
    component_file_problems,
    credential_name,
    expansion_problem,
    load_documents,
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


# --- values YAML aliases expand (#1785's second review) ------------------------------


#: Deep enough to expand far past the bound (2**24 items), shallow enough that
#: code walking every item takes seconds rather than hours, so a regression
#: shows as a failed timing rather than a hang.
BOMB_DEPTH = 24


def _doubled(depth: int) -> str:
    """Attributes whose `deep` value doubles at each of ``depth`` levels:
    2**depth leaves, from a document of ``depth`` lines."""

    levels = ["l0: &l0 [x, x]"] + [
        f"l{i}: &l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, depth)
    ]
    return "\n".join("    " + line for line in levels)


def _component(depth: int, *, extra: str = "") -> dict:
    return yaml.safe_load(
        "type: exmergo_dex_core.dagster.DexDbtProjectComponent\n"
        + extra
        + "attributes:\n  target: prod\n  deep:\n"
        + _doubled(depth)
        + "\n"
    )


def _quick(call):
    started = time.perf_counter()
    result = call()
    assert time.perf_counter() - started < 1.0
    return result


def test_a_refused_key_is_found_before_aliased_attributes_are_read():
    document = _component(BOMB_DEPTH, extra="post_processing: {}\n")
    problems = _quick(lambda: component_file_problems(document, first=True))
    assert problems == [TemplateProblem("post_processing", "file_key")]


def test_attributes_aliased_past_the_bound_are_one_problem_found_before_any_walk():
    document = _component(BOMB_DEPTH)
    assert _quick(lambda: attribute_problems(document["attributes"])) == [
        TemplateProblem("attributes", "too_large")
    ]
    assert _quick(lambda: component_file_problems(document)) == [
        TemplateProblem("attributes", "too_large")
    ]


def test_attributes_that_contain_themselves_are_refused_as_a_cycle():
    attributes = yaml.safe_load("&a {target: prod, again: *a}\n")
    assert attributes["again"] is attributes
    assert _quick(lambda: attribute_problems(attributes)) == [
        TemplateProblem("attributes", "alias_cycle")
    ]
    assert _quick(lambda: without_allowed_templates(attributes)) is attributes


def test_aliases_within_the_bound_are_read_as_any_value():
    # 2**10 leaves is far under the bound: shared values are still read.
    attributes = _component(10)["attributes"]
    assert expansion_problem(attributes) is None
    assert attribute_problems(attributes) == []
    attributes["target"] = "{{ env.HOME }}"
    assert attribute_problems(attributes) == [TemplateProblem("target", "env_name")]


def test_stripping_aliased_attributes_past_the_bound_does_not_expand_them():
    # 2**16 items: past the bound, and small enough that a copy, the defect
    # this guards against, is cheap to make and fails the identity check.
    attributes = _component(16)["attributes"]
    assert _quick(lambda: without_allowed_templates(attributes)) is attributes


def test_the_first_problem_alone_is_returned_on_request():
    attributes = {"target": "{{ env.HOME }}", "project": "{% raw %}"}
    assert attribute_problems(attributes) == [
        TemplateProblem("target", "env_name"),
        TemplateProblem("project", "block"),
    ]
    assert attribute_problems(attributes, first=True) == [
        TemplateProblem("target", "env_name")
    ]
    document = {"post_processing": {}, "attributes": attributes}
    assert component_file_problems(document, first=True) == [
        TemplateProblem("post_processing", "file_key")
    ]


def test_the_bound_is_far_above_a_real_component_file():
    assert MAX_EXPANDED_VALUES >= 1_000


# --- many openings and no closing (#1787's review) -----------------------------------


#: Many openings make repeated searches or copies exceed a linear character
#: budget. Count the work directly so the check is independent of runner
#: speed, with and without a closing delimiter.
OPENINGS = 2_048


class TrackedText(str):
    def __new__(cls, value):
        instance = super().__new__(cls, value)
        instance.copied_chars = 0
        instance.searched_chars = 0
        return instance

    def __getitem__(self, key):
        result = super().__getitem__(key)
        if isinstance(key, slice):
            self.copied_chars += len(result)
        return result

    def find(self, sub, start=None, end=None):
        found = super().find(sub, start, end)
        if sub == "}}":
            low, high, _ = slice(start, end).indices(len(self))
            stop = high if found < 0 else found + len(sub)
            self.searched_chars += max(0, stop - low)
        return found


def test_many_unclosed_openings_are_read_in_linear_time():
    text = TrackedText("{{" * OPENINGS)
    attributes = {"target": text}
    problems = attribute_problems(attributes)
    assert len(problems) == OPENINGS
    assert set(problems) == {TemplateProblem("target", "unclosed")}
    assert without_allowed_templates(attributes) == attributes
    budget = 4 * len(text)
    assert text.copied_chars <= budget
    assert 0 < text.searched_chars <= budget


def test_many_openings_one_closing_closes_are_read_in_linear_time():
    # One `}}` closes every opening: each opening is matched in place, never
    # by copying the rest of the span (#1785 and #1787, CodeRabbit's third
    # pass).
    text = TrackedText("{{" * OPENINGS + "}}")
    attributes = {"target": text}
    problems = attribute_problems(attributes)
    assert len(problems) == OPENINGS
    assert set(problems) == {TemplateProblem("target", "not_allowed")}
    assert without_allowed_templates(attributes) == attributes
    budget = 4 * len(text)
    assert text.copied_chars <= budget
    assert 0 < text.searched_chars <= budget


def test_closed_and_unclosed_templates_keep_their_verdicts():
    text = "{{ env.DBT_TARGET }} and {{ env.HOME }} then {{ context.project_root"
    assert attribute_problems({"target": text}) == [
        TemplateProblem("target", "env_name"),
        TemplateProblem("target", "unclosed"),
    ]
    assert without_allowed_templates({"target": text}) == {
        "target": " and {{ env.HOME }} then {{ context.project_root"
    }


# --- a chain of aliases, each holding the last (#1787, CodeRabbit's third pass) ------


def _chained(depth: int) -> dict:
    """A component file whose `project` is the last of ``depth`` anchors, each
    a one-key mapping holding the one before: ``depth`` levels deep in
    ``depth`` values, every anchor defined at the top level."""

    anchors = ["holder0: &a0 {v: x}"] + [
        f"holder{i}: &a{i} {{v: *a{i - 1}}}" for i in range(1, depth)
    ]
    return yaml.safe_load(
        "\n".join(anchors) + f"\nattributes:\n  project: *a{depth - 1}\n"
    )


def test_a_chain_past_the_depth_bound_is_one_problem_found_before_any_walk():
    document = _chained(600)
    attributes = document["attributes"]
    assert _quick(lambda: attribute_problems(attributes)) == [
        TemplateProblem("attributes", "too_deep")
    ]
    # The whole document reaches each anchor at the top level first, so the
    # chain's depth is found from the heights already counted.
    assert _quick(lambda: expansion_problem(document)) == TemplateProblem(
        "", "too_deep"
    )
    assert _quick(lambda: without_allowed_templates(attributes)) is attributes


def test_a_chain_within_the_depth_bound_is_read_as_any_value():
    document = _chained(MAX_NESTING_DEPTH - 2)
    attributes = document["attributes"]
    assert expansion_problem(document) is None
    assert attribute_problems(attributes) == []
    assert without_allowed_templates(attributes) == attributes


# --- load_documents: MAX_EXPANDED_VALUES applies only when aliases are used (#2133) ---


def _schedule_entries(count: int) -> str:
    entries = "".join(
        f"  - model: m_{i}\n"
        "    trigger: on_cron\n"
        '    cron: "0 5 * * *"\n'
        "    tz: Europe/Rome\n"
        for i in range(count)
    )
    return f"version: 1\nentries:\n{entries}"


def test_load_documents_admits_a_large_schedule_without_aliases():
    [(document, problem)] = _quick(lambda: load_documents(_schedule_entries(2_000)))
    assert problem is None
    assert len(document["entries"]) == 2_000


def test_load_documents_refuses_an_alias_after_a_large_plain_section():
    text = _schedule_entries(2_000) + "shared: &s [x, x]\ncopy: *s\n"
    [(document, problem)] = _quick(lambda: load_documents(text))
    assert problem == TemplateProblem("", "too_large")
    assert document["entries"] is None


def test_load_documents_refuses_alias_free_nesting_past_the_depth_bound():
    depth = MAX_NESTING_DEPTH + 10
    text = "a: " + "[" * depth + "]" * depth + "\n"
    [(document, problem)] = _quick(lambda: load_documents(text))
    assert problem == TemplateProblem("", "too_deep")
    assert document == {"a": None}


def _doubled_flow(depth: int) -> str:
    """A flow list that doubles at each of ``depth`` levels of YAML aliases."""

    anchors = ["&l0 [x, x]"] + [
        f"&l{i} [*l{i - 1}, *l{i - 1}]" for i in range(1, depth)
    ]
    return f"[{', '.join(anchors)}]"


#: A list built as a mapping key, which only `!!pairs` and `!!omap` allow, and
#: the problem that stops it.
KEYS = [
    pytest.param("&a [*a]", "alias_cycle", id="contains-itself"),
    pytest.param(_doubled_flow(22), "too_large", id="doubled-aliases"),
    pytest.param("[" * 150 + "]" * 150, "too_deep", id="deep-without-an-alias"),
]


@pytest.mark.parametrize("tag", ["!!pairs", "!!omap"])
@pytest.mark.parametrize(("key", "code"), KEYS)
def test_load_documents_checks_a_list_built_as_a_key(tag, key, code):
    text = f"a: {tag}\n  - ? {key}\n    : x\n"
    [(document, problem)] = _quick(lambda: load_documents(text))
    assert problem == TemplateProblem("", code)
    assert document == {"a": None}


@pytest.mark.parametrize("tag", ["!!pairs", "!!omap"])
def test_load_documents_builds_a_short_list_as_a_key(tag):
    text = f"a: {tag}\n  - ? [b, c]\n    : x\n"
    [(document, problem)] = load_documents(text)
    assert problem is None
    assert document == {"a": [(["b", "c"], "x")]}
