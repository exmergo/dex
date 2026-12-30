"""The readers a shape finding names (#2129), end to end on DuckDB."""

from __future__ import annotations

import json
import os
import time

import pytest

from exmergo_dex_core import DexEngine
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.storage import FilesystemStore

from .test_shape_drift import MARKER, Events, _document

SOURCE = "source.maintain_test.raw.events"
EVENTS = "warehouse.main.events"

STG = (
    "select id, payload as raw_payload, payload->'address'->>'city' as city, "
    "cast(payload->>'amount' as double) as amount from {events}"
)


class Project(Events):
    """The watched table, with a manifest whose SQL is what dbt would compile."""

    def compile(self, models: dict[str, tuple[str, list[str]] | str]) -> None:
        nodes = {}
        for name, given in models.items():
            sql, parents = given if isinstance(given, tuple) else (given, [])
            uid = f"model.maintain_test.{name}"
            nodes[uid] = {
                "resource_type": "model",
                "name": name,
                "package_name": "maintain_test",
                "unique_id": uid,
                "relation_name": f'"dev"."main"."{name}"',
                "compiled_code": sql.format(events='"warehouse"."main"."events"'),
                "config": {"materialized": "table"},
                "columns": {},
                "depends_on": {
                    "nodes": [f"model.maintain_test.{p}" for p in parents] or [SOURCE]
                },
            }
        manifest = {
            "metadata": {"adapter_type": "duckdb", "project_name": "maintain_test"},
            "nodes": nodes,
            "sources": {
                SOURCE: {
                    "resource_type": "source",
                    "source_name": "raw",
                    "name": "events",
                    "schema": "main",
                    "database": "warehouse",
                    "identifier": "events",
                    "package_name": "maintain_test",
                    "unique_id": SOURCE,
                    "relation_name": '"warehouse"."main"."events"',
                    "columns": {
                        "payload": {
                            "name": "payload",
                            "meta": {"dex": {"payload": True}},
                        }
                    },
                }
            },
            "metrics": {},
            "semantic_models": {},
            "parent_map": {u: n["depends_on"]["nodes"] for u, n in nodes.items()},
        }
        target = self.repo.root / "target"
        target.mkdir(exist_ok=True)
        path = target / "manifest.json"
        path.write_text(json.dumps(manifest))
        # Newer than every project file, on a clock of any resolution.
        os.utime(path, (time.time() + 60, time.time() + 60))

    def by_path(self, *argv: str) -> dict[str, dict]:
        return {f["data"]["path"]: f for f in self.shape(*argv)["findings"]}


@pytest.fixture
def project(maintain_repo) -> Project:
    project = Project(maintain_repo)
    project.land(_document(i, unread=True) for i in range(1, 41))
    project.compile({"stg_events": STG})
    project.snapshot()
    return project


def _without(*keys: str, **fields) -> list[dict]:
    documents = [_document(i, unread=True, **fields) for i in range(1, 41)]
    for document in documents:
        for key in keys:
            del document[key]
    return documents


def _items(finding: dict) -> list[tuple]:
    return [
        (i["model"], i["column"], i["path"], i["reads"])
        for i in finding["data"]["readers"]["items"]
    ]


# --- acceptance -------------------------------------------------------------


def test_a_vanished_path_names_the_model_and_column_that_read_it(project):
    project.replace(_without("amount"))
    finding = project.by_path()["$.amount"]
    assert finding["data"]["readers"]["status"] == "read"
    assert finding["data"]["readers"]["complete"] is True
    assert _items(finding) == [("stg_events", "amount", "$.amount", "value")]
    assert finding["severity"] == "high"
    assert "Read by stg_events" in finding["detail"]


def test_a_vanished_parent_names_the_readers_of_the_paths_under_it(project):
    project.replace(_without("address"))
    finding = project.by_path()["$.address"]
    assert _items(finding) == [("stg_events", "city", "$.address.city", "value")]
    assert finding["severity"] == "high"


def test_a_vanished_child_names_the_reader_of_the_object_that_holds_it(project):
    project.compile(
        {"stg_events": "select payload->'address' as address from {events}"}
    )
    project.replace(_without(address={"city": "x"}))
    finding = project.by_path()["$.address.zip"]
    assert _items(finding) == [("stg_events", "address", "$.address", "value")]


def test_a_vanished_path_nothing_reads_says_so_and_is_low(project):
    project.replace(_without("unread", "plan"))
    found = project.by_path()
    for path in ("$.unread", "$.plan"):
        assert found[path]["data"]["readers"]["status"] == "not_read"
        assert found[path]["severity"] == "low"
        assert "No model of the project reads it" in found[path]["detail"]
        # The model that holds the whole document is named, and is no reader.
        assert found[path]["data"]["readers"]["passed_on"] == [
            {"model": "stg_events", "column": "raw_payload"}
        ]


def test_a_model_downstream_of_the_one_that_selects_the_column_is_named(project):
    project.compile(
        {
            "stg_events": STG,
            "fct_plans": (
                'select raw_payload->>\'plan\' as plan from "dev"."main"."stg_events"',
                ["stg_events"],
            ),
        }
    )
    project.replace(_without("plan"))
    finding = project.by_path()["$.plan"]
    assert _items(finding) == [("fct_plans", "plan", "$.plan", "value")]


def test_incomplete_lineage_is_not_determined_and_keeps_its_rating(project):
    project.compile({"stg_events": STG, "dyn": "select payload->id as x from {events}"})
    project.replace(_without("plan", "amount"))
    found = project.by_path()
    plan = found["$.plan"]["data"]["readers"]
    assert plan["status"] == "not_determined"
    assert plan["reason_codes"] == ["json_path_not_literal"]
    assert found["$.plan"]["severity"] == "high"
    assert "not determined" in found["$.plan"]["detail"]
    # One that is known to be read says so, and that there may be others.
    amount = found["$.amount"]["data"]["readers"]
    assert (amount["status"], amount["complete"]) == ("read", False)


def test_what_is_unknown_in_one_part_says_nothing_of_another(project):
    sql = "select payload->'by_user'->id as x from {events}"
    project.compile({"stg_events": sql})
    project.replace(_without("plan"))
    assert project.by_path()["$.plan"]["data"]["readers"]["status"] == "not_read"


def test_an_added_path_is_not_read(project):
    project.replace(_without(utm={"source": "x"}))
    finding = project.by_path()["$.utm"]
    assert finding["code"] == "payload_path_added"
    assert finding["data"]["readers"]["status"] == "not_read"
    assert finding["severity"] == "low"


def test_the_finding_id_does_not_move_when_a_model_starts_to_read_the_path(project):
    project.replace(_without("plan"))
    before = project.by_path()["$.plan"]
    project.compile({"stg_events": "select payload->>'plan' as plan from {events}"})
    after = project.by_path()["$.plan"]
    assert before["finding_id"] == after["finding_id"]
    assert [f["data"]["readers"]["status"] for f in (before, after)] == [
        "not_read",
        "read",
    ]
    assert [f["severity"] for f in (before, after)] == ["low", "high"]


def test_values_free_mode_names_the_same_readers(project, monkeypatch):
    project.replace(_without("plan", "amount"))
    full = project.by_path()
    monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    data = project.shape()
    assert MARKER not in json.dumps(data)
    free = {f["data"]["path"]: f for f in data["findings"]}
    assert set(free) == {"$.plan", "$.amount"}
    for path, finding in free.items():
        assert finding["data"]["readers"] == full[path]["data"]["readers"]
        assert finding["severity"] == full[path]["severity"]
        assert "withheld_fields" not in finding["data"]


# --- what makes the answer unknown ------------------------------------------


def _reasons(project) -> tuple[str, list[str], str]:
    project.replace(_without("plan"))
    finding = project.by_path()["$.plan"]
    readers = finding["data"]["readers"]
    return readers["status"], readers["reason_codes"], finding["severity"]


def test_no_manifest_is_not_determined(project):
    (project.repo.root / "target" / "manifest.json").unlink()
    assert _reasons(project) == ("not_determined", ["no_manifest"], "high")


def test_a_manifest_older_than_the_project_is_not_determined(project):
    old = time.time() - 3600
    os.utime(project.repo.root / "target" / "manifest.json", (old, old))
    assert _reasons(project) == ("not_determined", ["manifest_stale"], "high")


def test_a_manifest_dbt_parse_wrote_is_not_determined(project):
    project.compile({"stg_events": ""})
    assert _reasons(project) == ("not_determined", ["not_compiled"], "high")


def test_a_manifest_that_cannot_be_read_fails_no_check(project):
    path = project.repo.root / "target" / "manifest.json"
    path.write_text('{"nodes": [1, 2], "sources": 3}')
    os.utime(path, (time.time() + 60, time.time() + 60))
    status, _codes, severity = _reasons(project)
    assert (status, severity) == ("not_determined", "high")


def test_a_manifest_malformed_inside_a_model_fails_no_check(project):
    path = project.repo.root / "target" / "manifest.json"
    manifest = json.loads(path.read_text())
    manifest["nodes"]["model.maintain_test.stg_events"]["depends_on"]["nodes"] = 1
    path.write_text(json.dumps(manifest))
    os.utime(path, (time.time() + 60, time.time() + 60))
    assert _reasons(project) == ("not_determined", ["lineage_unavailable"], "high")


def test_the_readers_past_the_cap_are_counted(project):
    sql = "select payload->>'plan' as plan from {events}"
    project.compile({f"m{i:02d}": sql for i in range(23)})
    project.replace(_without("plan"))
    finding = project.by_path()["$.plan"]
    readers = finding["data"]["readers"]
    assert (readers["count"], readers["model_count"], len(readers["items"])) == (
        23,
        23,
        20,
    )
    assert "Read by m00, m01, m02 and 20 more" in finding["detail"]
    _rc, payload = project.dex("maintain", "reconcile", "shape")
    assert "m04.plan and 18 more read(s)" in json.dumps(payload["data"])


def test_a_table_declared_twice_names_a_reader_once(project):
    path = project.repo.root / "target" / "manifest.json"
    both = (
        "select coalesce(a.payload->>'plan', b.payload->>'plan') as plan from "
        '"dev"."main"."one" a join "dev"."main"."two" b on a.id = b.id'
    )
    copy = "select id, payload from {events}"
    project.compile({"one": copy, "two": copy, "both": (both, ["one", "two"])})
    manifest = json.loads(path.read_text())
    again = "source.maintain_test.other.events"
    manifest["sources"][again] = {
        **manifest["sources"][SOURCE],
        "source_name": "other",
        "unique_id": again,
    }
    two = "model.maintain_test.two"
    manifest["nodes"][two]["depends_on"]["nodes"] = [again]
    manifest["parent_map"][two] = [again]
    path.write_text(json.dumps(manifest))
    os.utime(path, (time.time() + 60, time.time() + 60))
    project.replace(_without("plan"))
    finding = project.by_path()["$.plan"]
    assert _items(finding) == [("both", "plan", "$.plan", "value")]


def test_a_star_over_the_watched_table_is_followed_by_its_catalog(project):
    project.compile(
        {
            "stg_events": "select * from {events}",
            "fct": (
                'select payload->>\'plan\' as plan from "dev"."main"."stg_events"',
                ["stg_events"],
            ),
        }
    )
    project.replace(_without("plan", "amount"))
    found = project.by_path()
    assert _items(found["$.plan"]) == [("fct", "plan", "$.plan", "value")]
    assert found["$.amount"]["data"]["readers"]["status"] == "not_read"


# --- the other surfaces -----------------------------------------------------


def test_check_the_cli_and_the_engine_name_the_same_readers(project):
    project.replace(_without("plan", "amount"))
    shape = project.by_path()
    rc, payload = project.dex("maintain", "check")
    assert rc == 0, payload
    checked = {
        f["data"]["path"]: f
        for f in payload["data"]["findings"]
        if f["axis"] == "shape"
    }
    engine = DexEngine(
        repo_root=str(project.repo.root), store=FilesystemStore(project.repo.root)
    )
    called = {
        f["data"]["path"]: f for f in to_envelope(engine.shape_drift()).data["findings"]
    }
    engine.close()
    assert shape == checked == called


def test_reconcile_names_the_readers(project):
    project.replace(_without("plan", "amount"))
    project.shape()
    rc, payload = project.dex("maintain", "reconcile", "shape")
    assert rc == 0, payload
    text = json.dumps(payload["data"])
    assert "stg_events.amount read(s) this path" in text
    assert "no model of the project reads this path" in text
