"""The raw log declaration itself (#2112): what it accepts, what it refuses and
under which code, and how a plan and a project read it."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import dbt_project
from exmergo_dex_core.envelope import error_for
from exmergo_dex_core.raw_log import (
    RawLogError,
    check_document,
    check_separation,
    document_raw_logs,
    parse_raw_log,
    unseparated,
)
from exmergo_dex_core.verify_claims import ClaimKind, raw_log_claims, verify_claims

#: The seven-column layout the request describes, every fact stated.
FULL = {
    "key": "_dex_key",
    "payload": "_dex_payload",
    "operation": "_dex_op",
    "order": [
        {"payload_path": "updated_at", "type": "timestamp"},
        "_dex_observed_at",
        "_dex_seq",
        "_dex_run_id",
    ],
    "load": "_dex_run_id",
    "loads": {
        "relation": "source('shop_raw_ledger', 'runs')",
        "id": "run_id",
        "match": {"stream": "shop.orders"},
        "started_at": "started_at",
        "complete": {"event": "committed", "complete": True},
        "full": {"refresh": "full"},
        "window": "slice",
    },
    "deletes": "absent_from_full",
    "freshness": {"max_lag": "26h"},
}


def _with(**changes) -> dict:
    """``FULL`` with each dotted path set, or left out where the value is None."""

    out = copy.deepcopy(FULL)
    for path, value in changes.items():
        *parents, name = path.split("__")
        target = out
        for parent in parents:
            target = target[parent]
        if value is None:
            target.pop(name)
        else:
            target[name] = value
    return out


def _document(declared, *, schema="shop_raw", table="orders", **entry) -> dict:
    return {
        "sources": [
            {
                "name": schema,
                "tables": [
                    {"name": table, "meta": {"dex": {"raw_log": declared}}, **entry}
                ],
            }
        ]
    }


def test_the_report_names_columns_and_never_a_literal():
    report = parse_raw_log(FULL).report()

    assert report["key"] == ["_dex_key"]
    assert report["deletes"] == "absent_from_full"
    assert report["operation"] == "_dex_op"
    assert report["order"][0] == {"payload_path": "updated_at", "type": "timestamp"}
    assert report["loads"] == {
        "relation": "shop_raw_ledger.runs",
        "id": "run_id",
        "started_at": "started_at",
        "match_columns": ["stream"],
        "complete_columns": ["event", "complete"],
        "full_columns": ["refresh"],
        "window": "slice",
    }
    for literal in ("shop.orders", "committed", "'full'", "delete'"):
        assert literal not in str(report)


def test_two_spellings_of_one_statement_are_one_declaration():
    short = parse_raw_log(FULL).canonical()
    spelled = _with(
        key=["_dex_key"],
        operation={"column": "_dex_op", "delete": ["delete"]},
        freshness={"max_lag": "1560m"},
        loads__match={"stream": ["shop.orders"]},
        loads__relation="{{ source('shop_raw_ledger', \"runs\") }}",
    )
    assert parse_raw_log(spelled).canonical() == short
    # A boolean and the number that equals it in Python are two values.
    one, true = (
        json.dumps(parse_raw_log(_with(loads__full={"refresh": value})).canonical())
        for value in (1, True)
    )
    assert one != true


def test_a_condition_may_name_a_true_column_and_a_minimal_log_needs_no_loads():
    assert parse_raw_log(_with(loads__complete="done")).loads.complete == {
        "done": (True,)
    }
    events = parse_raw_log({"key": ["a", "b"], "order": ["at"], "deletes": "none"})
    assert events.report() == {
        "key": ["a", "b"],
        "order": [{"column": "at"}],
        "deletes": "none",
    }


@pytest.mark.parametrize(
    ("declared", "code", "path"),
    [
        (_with(loads__complte="x"), "unknown_key", "raw_log.loads.complte"),
        (_with(freshness={"max_age": "1h"}), "unknown_key", "freshness.max_age"),
        (_with(order=[{"path": "x"}]), "unknown_key", "raw_log.order[0].path"),
        (_with(deletes="gone"), "invalid_value", "raw_log.deletes"),
        (_with(key=[]), "invalid_value", "raw_log.key"),
        (_with(key=None), "invalid_value", "raw_log.key is required"),
        (_with(order=[]), "invalid_value", "raw_log.order"),
        (_with(order=[{"payload_path": "x"}]), "invalid_value", "raw_log.order[0]"),
        (_with(loads__relation="raw.runs"), "invalid_value", "loads.relation"),
        (_with(loads__complete={}), "invalid_value", "loads.complete"),
        (_with(loads__complete={"at": 1.5}), "invalid_value", "loads.complete"),
        (_with(loads__started_at=None), "invalid_value", "loads.started_at"),
        (_with(freshness={"max_lag": "soon"}), "invalid_value", "freshness.max_lag"),
        ("everything", "invalid_value", "raw_log"),
        (_with(loads=None, freshness=None), "loads_required", "raw_log.deletes"),
        (
            _with(loads=None, deletes="tombstone"),
            "loads_required_for_freshness",
            "raw_log.freshness",
        ),
        (_with(load=None), "load_required", "raw_log.loads"),
        (_with(loads__full=None), "full_required", "loads.full"),
        (
            _with(loads__window=None, deletes="absent_from_slice"),
            "window_required",
            "loads.window",
        ),
        (
            _with(operation=None, deletes="tombstone"),
            "operation_required",
            "raw_log.deletes",
        ),
        (_with(payload=None), "payload_required", "raw_log.order"),
    ],
)
def test_a_declaration_dex_cannot_read_is_refused_with_its_path(declared, code, path):
    with pytest.raises(RawLogError) as refused:
        check_document("models/_sources.yml", _document(declared))

    assert refused.value.reason_code == code
    assert path in str(refused.value)
    assert "models/_sources.yml: shop_raw.orders" in str(refused.value)
    assert error_for(refused.value).data["reason_code"] == code


@pytest.mark.parametrize(
    "document",
    [
        {"sources": [{"name": "s", "meta": {"dex": {"raw_log": FULL}}}]},
        {"models": [{"name": "m", "config": {"meta": {"dex": {"raw_log": FULL}}}}]},
        _document(None, columns=[{"name": "c", "meta": {"dex": {"raw_log": FULL}}}]),
    ],
)
def test_one_stated_where_nothing_reads_it_is_refused(document):
    with pytest.raises(RawLogError) as refused:
        check_document("m.yml", document)
    assert refused.value.reason_code == "misplaced"


def test_logs_that_share_a_loads_relation_have_to_say_which_loads_are_theirs():
    def logs(*matches):
        out = []
        for index, match in enumerate(matches):
            declared = _with(loads__match=match)
            [(log, _s, _t)] = document_raw_logs(_document(declared, table=f"t{index}"))
            out.append(log)
        return out

    assert unseparated(logs(None)) == {}
    check_separation(logs({"stream": "a"}, {"stream": "b"}))
    # A name nothing resolved is not the relation another one resolved to.
    resolved, unresolved = logs(None, None)
    resolved.loads_relation = "shop_raw_ledger.runs"
    assert unseparated([resolved, unresolved]) == {}
    # An empty match says every load writes this log.
    check_separation(logs({}, {}))
    with pytest.raises(RawLogError) as refused:
        check_separation(logs({"stream": "a"}, None))
    assert refused.value.reason_code == "loads_not_separated"
    assert "shop_raw.t1" in str(refused.value)


# --- in a project -------------------------------------------------------------------


@pytest.fixture
def project(tmp_path: Path) -> Path:
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: shop\nversion: '1.0'\n")
    document = _document(FULL)
    document["sources"].append(
        {"name": "shop_raw_ledger", "schema": "ledger", "tables": [{"name": "runs"}]}
    )
    document["sources"].append(
        {
            "name": "other",
            "tables": [{"name": "bad", "meta": {"dex": {"raw_log": {"kee": 1}}}}],
        }
    )
    (tmp_path / "models" / "_sources.yml").write_text(yaml.safe_dump(document))
    return tmp_path


def test_a_project_reads_its_logs_from_yaml_and_keeps_the_unreadable_one(project):
    bad, orders = dbt_project.definitions(project).raw_logs

    assert (orders.label, orders.relation) == ("shop_raw.orders", "shop_raw.orders")
    assert orders.loads_relation == "ledger.runs"
    assert orders.path == "models/_sources.yml"
    assert bad.raw_log is None and bad.reason_code == "unknown_key"


def test_a_plan_refuses_a_bad_declaration_and_writes_nothing(project, capsys):
    from exmergo_dex_core.cli import main

    def plan(document) -> dict:
        edits = {
            "edits": [
                {
                    "path": "models/_sources.yml",
                    "kind": "schema_yml",
                    "content": document
                    if isinstance(document, str)
                    else yaml.safe_dump(document),
                }
            ]
        }
        (project / "edits.json").write_text(json.dumps(edits))
        main(
            [
                *("--repo-root", str(project), "--connector", "duckdb"),
                *("transform", "plan", "declare the log", "--no-parse"),
                *("--edits-file", str(project / "edits.json")),
            ]
        )
        return json.loads(capsys.readouterr().out)

    refused = plan(_document(_with(loads__complte="x")))
    assert refused["status"] == "error"
    assert refused["data"]["reason_code"] == "unknown_key"
    assert not (project / ".dex" / "plans").exists()

    shared = _document(_with(loads__match=None))
    shared["sources"] += _document(FULL, schema="z")["sources"]
    assert plan(shared)["data"]["reason_code"] == "loads_not_separated"

    # Another name for the same table, under a key YAML spells with an escape.
    aliased = _document(_with(loads__match=None, loads__relation="source('b', 'runs')"))
    aliased["sources"] += [
        *_document(FULL, schema="z")["sources"],
        {"name": "b", "schema": "ledger", "tables": [{"name": "runs"}]},
        {
            "name": "shop_raw_ledger",
            "schema": "ledger",
            "tables": [{"name": "runs"}],
        },
    ]
    spelled = yaml.safe_dump(aliased).replace("raw_log:", '"raw\\u005flog":')
    assert "raw_log:" not in spelled
    assert plan(spelled)["data"]["reason_code"] == "loads_not_separated"

    good = plan(_document(FULL))
    assert good["status"] == "ok", good


def test_claims_on_a_log_are_its_own_and_follow_what_it_declares():
    def manifest(declared):
        return {
            "metadata": {"project_name": "shop"},
            "nodes": {},
            "sources": {
                "source.shop.shop_raw.orders": {
                    "source_name": "shop_raw",
                    "name": "orders",
                    "package_name": "shop",
                    "meta": {"dex": {"raw_log": declared}},
                }
            },
        }

    contract, fresh = raw_log_claims(manifest(FULL))
    assert verify_claims(manifest(FULL)) == []
    assert (contract.kind, fresh.kind) == (ClaimKind.RAW_LOG, ClaimKind.LOAD_FRESHNESS)
    assert contract.model == "shop_raw.orders"

    cased = raw_log_claims(manifest(_with(loads__complete={"event": "COMMITTED"})))
    plain = raw_log_claims(manifest(_with(loads__complete={"event": "committed"})))
    assert cased[1].claim != plain[1].claim

    upper = raw_log_claims(manifest(_with(key="_DEX_KEY", loads__id="RUN_ID")))
    assert [c.claim for c in upper] == [contract.claim, fresh.claim]

    looser = raw_log_claims(manifest(_with(freshness={"max_lag": "48h"})))
    assert looser[0].claim == contract.claim and looser[1].claim != fresh.claim
    [only] = raw_log_claims(manifest({"kee": 1}))
    assert only.kind is ClaimKind.RAW_LOG


def test_loads_recorded_by_a_model_resolve_to_what_it_builds(project):
    from exmergo_dex_core.dbt_project import raw_logs_from_manifest

    declared = _with(loads__relation="ref('stg_runs')")
    (project / "models" / "_sources.yml").write_text(
        yaml.safe_dump(_document(declared))
    )
    [unbuilt] = dbt_project.definitions(project).raw_logs
    assert unbuilt.loads_relation is None

    manifest = {
        "nodes": {
            f"model.shop.stg_runs.v{version}": {
                "resource_type": "model",
                "name": "stg_runs",
                "version": version,
                "latest_version": 2,
                "relation_name": f'"db"."dev"."stg_runs_v{version}"',
            }
            for version in (1, 2)
        },
        "sources": {
            "source.shop.shop_raw.orders": {
                "source_name": "shop_raw",
                "name": "orders",
                "meta": {"dex": {"raw_log": declared}},
            }
        },
    }
    [log] = raw_logs_from_manifest(manifest)
    assert log.loads_relation == "db.dev.stg_runs_v2"
