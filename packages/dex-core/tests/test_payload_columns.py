"""The payload declaration (#2111): what it accepts, what a plan refuses, and how a
project's YAML, its manifest and a raw log each name a watched column."""

from __future__ import annotations

import json

import pytest
import yaml

from exmergo_dex_core import dbt_project
from exmergo_dex_core.envelope import error_for
from exmergo_dex_core.payload_columns import PayloadDeclarationError, check_document
from exmergo_dex_core.transform.plans import EditKind, PlanEdit
from exmergo_dex_core.transform.validate import validate_edit


def _source(payload, **table) -> dict:
    column = {"name": "body", "meta": {"dex": {"payload": payload}}}
    return {
        "sources": [
            {
                "name": "raw",
                "schema": "landing",
                "tables": [{"name": "events", "columns": [column], **table}],
            }
        ]
    }


@pytest.mark.parametrize("payload", [True, False, {"depth": 8}, {"map_keys": 5}, None])
def test_a_plan_accepts_true_and_the_limits(payload):
    check_document("m.yml", _source(payload))


@pytest.mark.parametrize(
    ("payload", "said"),
    [
        ("yes", "takes true"),
        ({"deep": 3}, "payload.deep is not"),
        ({"depth": 99}, "payload.depth takes 1 to 12"),
        ({"map_keys": -1}, "payload.map_keys takes 1 to 5000, not -1"),
        ({"max_paths": "9"}, "payload.max_paths takes a whole number"),
    ],
)
def test_a_plan_refuses_what_dex_cannot_read_and_names_the_key(payload, said):
    edit = PlanEdit(
        path="models/_sources.yml",
        kind=EditKind.SCHEMA_YML,
        new_content=yaml.safe_dump({"version": 2, **_source(payload)}),
    )
    with pytest.raises(PayloadDeclarationError) as refused:
        validate_edit(edit)
    assert said in str(refused.value)
    assert "models/_sources.yml: raw.events.body" in str(refused.value)
    assert error_for(refused.value).data["reason_code"] == "invalid_declaration"


@pytest.mark.parametrize(
    "document",
    [
        {"sources": [{"name": "s", "meta": {"dex": {"payload": True}}}]},
        _source(None, meta={"dex": {"payload": True}}),
        {"models": [{"name": "m", "config": {"meta": {"dex": {"payload": True}}}}]},
        {
            "seeds": [
                {
                    "name": "m",
                    "columns": [{"name": "c", "meta": {"dex": {"payload": True}}}],
                }
            ]
        },
    ],
)
def test_one_stated_where_nothing_reads_it_is_refused(document):
    with pytest.raises(PayloadDeclarationError, match="column of a source"):
        check_document("m.yml", document)


def _project(tmp_path, document, manifest=None):
    (tmp_path / "dbt_project.yml").write_text(
        "name: shop\nversion: '1'\nprofile: shop\nmodel-paths: [models]\n"
    )
    (tmp_path / "models").mkdir()
    (tmp_path / "models" / "m.yml").write_text(yaml.safe_dump(document))
    if manifest is not None:
        (tmp_path / "target").mkdir()
        (tmp_path / "target" / "manifest.json").write_text(json.dumps(manifest))
    return {
        (p.declared_on, p.column): p
        for p in dbt_project.definitions(tmp_path).payload_columns
    }


_RAW_LOG = {"key": "id", "payload": "body", "order": ["at"], "deletes": "none"}


def test_the_yaml_names_columns_of_sources_models_and_versions(tmp_path):
    column = {"name": "doc", "config": {"meta": {"dex": {"payload": {"depth": 2}}}}}
    document = {
        **_source(True),
        "models": [
            {"name": "stg", "columns": [column]},
            {"name": "dim", "columns": [column], "versions": [{"v": 1}, {"v": 2}]},
        ],
    }
    found = _project(tmp_path, document)
    assert found["raw.events", "body"].relation == "landing.events"
    assert found["stg", "doc"].kind == "model"
    assert found["stg", "doc"].limits == {"depth": 2}
    assert {on for on, _ in found} == {"raw.events", "stg", "dim.v1", "dim.v2"}


def test_a_raw_log_names_its_payload_with_no_second_statement(tmp_path):
    declared = _source(None, meta={"dex": {"raw_log": _RAW_LOG}})
    [entry] = _project(tmp_path, declared).values()
    assert (entry.declared_by, entry.append_only) == ("raw_log", True)
    assert (entry.relation, entry.column) == ("landing.events", "body")


def test_a_statement_on_a_raw_logs_payload_sets_its_limits(tmp_path):
    declared = _source({"map_keys": 9}, meta={"dex": {"raw_log": _RAW_LOG}})
    [entry] = _project(tmp_path, declared).values()
    assert entry.limits == {"map_keys": 9} and entry.append_only


def test_a_manifest_names_them_with_the_relation_it_resolved():
    column = {"name": "body", "config": {"meta": {"dex": {"payload": True}}}}
    node = {"columns": {"body": column}, "relation_name": '"db"."landing"."events_v1"'}
    found = dbt_project.payloads_from_manifest(
        {
            "sources": {
                "source.shop.raw.events": {
                    **node,
                    "resource_type": "source",
                    "source_name": "raw",
                    "name": "events",
                }
            },
            "nodes": {
                "model.shop.stg": {**node, "resource_type": "model", "name": "stg"},
                "test.shop.t": {"resource_type": "test", "name": "t"},
            },
        }
    )
    assert [(p.declared_on, p.kind, p.relation) for p in found] == [
        ("raw.events", "source", "db.landing.events_v1"),
        ("stg", "model", "db.landing.events_v1"),
    ]
