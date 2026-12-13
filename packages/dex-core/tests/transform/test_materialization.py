"""How a model's materialization reads from the files a plan leaves (#1738).

``transform.materialization`` reads a model's config with dbt's precedence and
no dbt: its ``config()`` call (keyword or dictionary form, top-level keys only,
comments read as nothing but quoted text kept), its YAML entry (a native
version's merged with the shared one), then ``dbt_project.yml`` down to the
model's own resource path. Each case is a pair: the shape that misread, and the
plain one beside it.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core.transform.materialization import (
    call_value,
    materialized,
    strip_comments,
)

PATH = "models/marts/fct_orders.sql"
SELECT = "select 1 as order_id\n"


def _read(sql: str, **extra: str) -> str:
    return materialized({PATH: sql + SELECT, **extra}, PATH, "fct_orders")


@pytest.mark.parametrize(
    "call",
    [
        "{{ config(materialized='incremental') }}",
        "{{ config({'materialized': 'incremental'}) }}",
        "{{ config(materialized='incremental', sql_header='-- header') }}",
        "{{ config(materialized='incremental', sql_header=\"/* x */\") }}",
        "{{ config(materialized='incremental', meta={'materialized': 'table'}) }}",
        "{{ config(meta={'materialized': 'table'}, materialized='incremental') }}",
    ],
)
def test_the_call_reads_as_incremental(call):
    assert _read(call + "\n") == "incremental"


def test_a_commented_out_call_reads_as_nothing():
    assert _read("-- {{ config(materialized='incremental') }}\n") == "view"
    assert _read("{# {{ config(materialized='incremental') }} #}\n") == "view"


def test_a_nested_key_is_never_the_models_own():
    assert call_value("meta={'materialized': 'table'}", "materialized") == (
        False,
        None,
    )
    assert call_value("materialized='incremental'", "materialized") == (
        True,
        "incremental",
    )


def test_quoted_comment_markers_are_kept_as_text():
    assert strip_comments("a='-- x' -- gone\nb") == "a='-- x' \nb"
    assert strip_comments('a="/* y */" /* gone */ b') == 'a="/* y */"  b'


def test_the_models_own_resource_path_in_dbt_project_is_read():
    project = (
        "name: t\nmodels:\n  t:\n    marts:\n      +materialized: table\n"
        "      fct_orders:\n        +materialized: incremental\n"
    )
    assert _read("", **{"dbt_project.yml": project}) == "incremental"
    folder_only = "name: t\nmodels:\n  t:\n    marts:\n      +materialized: table\n"
    assert _read("", **{"dbt_project.yml": folder_only}) == "table"


@pytest.mark.parametrize(
    "call",
    [
        "{% do config(materialized='incremental') %}",
        "{%- do config(materialized='incremental') -%}",
        "{{ config(materialized='incremental') | default('') }}",
    ],
)
def test_the_do_form_and_a_filtered_call_read_as_incremental(call):
    assert _read(call + "\n") == "incremental"


def test_a_call_that_does_not_read_as_python_falls_back_to_its_text():
    assert call_value("materialized='incre' ~ 'mental'", "materialized") == (
        True,
        "incre",
    )
    assert call_value("materialized=", "materialized") == (False, None)
