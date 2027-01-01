"""`maintain shape` end to end on DuckDB: what a snapshot pins, what a check reports,
and accepting part of it. The rules are in `test_shape_compare`."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import DexEngine
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.storage import FilesystemStore

MARKER = "zq7x"
_SOURCES = "models/staging/_events.yml"


def _yaml(payload: str = "true", extra: str = "") -> str:
    return (
        "version: 2\nsources:\n  - name: raw\n    schema: main\n    tables:\n"
        f"      - name: events\n{extra}        columns:\n"
        "          - name: payload\n"
        f"            config: {{meta: {{dex: {{payload: {payload}}}}}}}\n"
    )


_RAW_LOG = """\
        config:
          meta:
            dex:
              raw_log: {key: id, payload: payload, order: [id], deletes: none}
"""


def _document(i: int, **fields) -> dict:
    return {
        "id": i,
        "amount": i * 1.5,
        "plan": f"{MARKER}-plan",
        "address": {"city": f"{MARKER}-city", "zip": "1"},
        "by_user": {f"{MARKER}{i}@example.com": {"hits": i}},
        **fields,
    }


class Events:
    """The maintain repo with a landed JSON table, watched."""

    def __init__(self, repo):
        self.repo = repo
        self.dex = repo.dex
        self.at = 0
        repo.sql("CREATE TABLE events (id INTEGER, payload VARCHAR)")
        repo.edit(_SOURCES, _yaml())

    def land(self, documents) -> None:
        import duckdb

        rows = []
        for document in documents:
            self.at += 1
            text = document if isinstance(document, str) else json.dumps(document)
            rows.append((self.at, text))
        con = duckdb.connect(str(self.repo.db_path))
        con.executemany("INSERT INTO events VALUES (?, ?)", rows)
        con.close()

    def replace(self, documents) -> None:
        self.repo.sql("DELETE FROM events")
        self.land(documents)

    def shape(self, *argv: str) -> dict:
        rc, payload = self.dex("maintain", "shape", *argv)
        assert rc == 0 and payload["status"] == "ok", payload
        return payload["data"]

    def found(self, *argv: str) -> dict[str, str]:
        return {
            f["data"]["path"]: f["code"].removeprefix("payload_path_")
            for f in self.shape(*argv)["findings"]
        }

    def snapshot(self, *argv: str) -> dict:
        rc, payload = self.dex("maintain", "snapshot", *argv)
        assert rc == 0 and payload["status"] == "ok", payload
        return payload["data"]

    def pinned(self) -> dict:
        text = (self.repo.root / ".dex" / "snapshot.json").read_text()
        [shape] = json.loads(text)["warehouse"]["shapes"]
        return shape


@pytest.fixture
def events(maintain_repo) -> Events:
    events = Events(maintain_repo)
    events.land(_document(i) for i in range(1, 41))
    return events


def _coverage(data: dict) -> dict:
    [record] = data["shape_coverage"]
    return record


# --- acceptance -------------------------------------------------------------------


def test_each_change_is_reported_once_with_its_own_code_and_a_lasting_id(events):
    assert _coverage(events.snapshot())["status"] == "pinned"
    assert events.found() == {}

    changed = [_document(i, amount=str(i), utm={"source": "x"}) for i in range(1, 41)]
    for document in changed:
        del document["address"]
    events.replace(changed)

    data = events.shape()
    found = {f["data"]["path"]: f for f in data["findings"]}
    assert {p: f["code"] for p, f in found.items()} == {
        "$.address": "payload_path_dropped",
        "$.amount": "payload_path_retyped",
        "$.utm": "payload_path_added",
    }
    assert found["$.address"]["data"]["paths_below"] == [
        "$.address.city",
        "$.address.zip",
    ]
    for finding in found.values():
        assert finding["identifier"].endswith(".events")
        assert finding["column"] == "payload"
    assert data["axes_run"] == ["shape"]
    assert _coverage(data)["status"] == "compared"

    events.land([_document(99, amount="9", utm={"source": "y", "medium": "z"})])
    again = {f["data"]["path"]: f["finding_id"] for f in events.shape()["findings"]}
    assert again["$.utm"] == found["$.utm"]["finding_id"]


def test_a_map_whose_keys_changed_is_no_finding(events):
    events.snapshot()
    events.replace(
        _document(i, by_user={f"other{i}@example.com": {"hits": 1}})
        for i in range(1, 41)
    )
    assert events.found() == {}


def test_an_object_over_the_key_cap_stays_a_map_and_takes_one_read(events):
    events.repo.edit(_SOURCES, _yaml("{map_keys: 10}"))
    events.replace(_document(i, tags={f"tag{chr(96 + i)}": 1}) for i in range(1, 21))
    events.snapshot()
    assert events.pinned()["maps"] == ["$.tags"]
    # Under the cap now, and still read as the map it was pinned as.
    events.replace(_document(i, tags={"tagzz": 1}) for i in range(1, 21))
    data = events.shape()
    assert data["findings"] == [] and _coverage(data)["scan"]["reads"] == 1


def test_an_object_that_crosses_the_key_cap_is_no_finding_of_its_keys(events):
    events.repo.edit(_SOURCES, _yaml("{map_keys: 8}"))
    events.replace(_document(i, tags={f"tag{chr(97 + i % 3)}": 1}) for i in range(20))
    events.snapshot()
    events.replace(_document(i, tags={f"tag{chr(97 + i)}": 1}) for i in range(20))
    _rc, payload = events.dex("maintain", "shape")
    assert payload["data"]["findings"] == []
    assert _coverage(payload["data"])["became_maps"] == ["$.tags"]
    # A record that outgrew the cap reads the same, so it is never left unsaid.
    assert any("no longer compared key by key" in w for w in payload["warnings"])


def test_accepting_one_path_leaves_the_rest_outstanding(events):
    events.snapshot()
    events.land(_document(i, one=1, two=2) for i in range(5))
    ids = {f["data"]["path"]: f["finding_id"] for f in events.shape()["findings"]}
    assert set(ids) == {"$.one", "$.two"}

    advance = events.snapshot("--finding", ids["$.one"])["advance"]
    assert advance["accepted_findings"] == [ids["$.one"]]
    assert advance["findings_kept"] == 1
    [part] = advance["advanced"]
    assert part["kind"] == "payload_path" and part["name"].endswith(".payload $.one")
    assert part["state"] == "pinned"
    assert events.found() == {"$.two": "added"}

    events.snapshot("--finding", ids["$.two"])
    assert events.found() == {}


def test_a_column_never_pinned_says_so_and_is_not_read_as_unchanged(events):
    events.repo.edit(_SOURCES, "version: 2\n")
    data = events.snapshot()
    assert "shape_coverage" not in data
    events.repo.edit(_SOURCES, _yaml())

    rc, payload = events.dex("maintain", "shape")
    assert rc == 0
    assert _coverage(payload["data"])["status"] == "not_pinned"
    assert payload["data"]["axes_run"] == []
    assert any("never pinned" in w for w in payload["warnings"])


def test_values_free_reports_the_same_and_nothing_written_holds_a_value(events):
    events.snapshot("--values-free")
    events.replace(_document(i, plan=i) for i in range(1, 41))
    full = events.shape()
    free = events.shape("--values-free")
    assert free["findings"] == full["findings"] != []
    assert free["result_mode"] == "values_free"
    assert free["baseline"]["values"] == "none"
    assert MARKER not in json.dumps([full, free])
    for name in ("snapshot.json", "drift.json"):
        written = (events.repo.root / ".dex" / name).read_text()
        assert "$.by_user.*" in written and MARKER not in written


# --- append-only tables -----------------------------------------------------------


def test_a_log_whose_source_stopped_sending_a_field(events):
    events.repo.edit(
        _SOURCES, _yaml("false", _RAW_LOG).replace("payload: false", "role: attribute")
    )
    assert _coverage(events.snapshot())["declared_by"] == "raw_log"
    documents = [_document(i) for i in range(20)]
    for document in documents:
        del document["plan"]
    events.land(documents)

    [finding] = events.shape()["findings"]
    assert finding["code"] == "payload_path_dropped"
    assert finding["data"]["path"] == "$.plan"
    assert finding["data"]["basis"] == "added_rows" and finding["exact"] is False
    assert "none of the 20 row(s) added" in finding["detail"]

    # Accepted, it stays accepted as the log grows; so does pinning everything again.
    events.snapshot("--finding", finding["finding_id"])
    events.land(documents)
    assert events.found() == {}
    events.snapshot()
    events.land(documents)
    assert events.found() == {}


def _as_log(events) -> None:
    events.repo.edit(
        _SOURCES, _yaml("false", _RAW_LOG).replace("payload: false", "role: attribute")
    )


def test_a_field_that_turned_null_is_reported_and_accepted(events):
    events.snapshot()
    # As 1.20.5 wrote it.
    path = events.repo.root / ".dex" / "snapshot.json"
    document = json.loads(path.read_text())
    for entry in document["warehouse"]["shapes"][0]["paths"].values():
        entry.pop("stopped", None)
    path.write_text(json.dumps(document))

    events.land(_document(i, amount=None) for i in range(5))
    assert events.found() == {}
    events.land(_document(i, amount=None) for i in range(15))
    [finding] = events.shape()["findings"]
    assert (finding["code"], finding["severity"]) == ("payload_path_retyped", "high")
    data = finding["data"]
    assert data["path"] == "$.amount" and data["basis"] == "added_rows"
    assert data["expected"] == 20 and data["types_stopped"] == {"number": 20}
    assert data["types_after"] == {"number": 40, "null": 20}

    advance = events.snapshot("--finding", finding["finding_id"])["advance"]
    assert advance["accepted_findings"] == [finding["finding_id"]]
    assert events.found() == {}
    events.land(_document(i, amount=None) for i in range(60))
    assert events.found() == {}
    events.snapshot()
    events.land(_document(i, amount=None) for i in range(60))
    assert events.found() == {}


def test_one_of_two_types_that_stopped_is_reported_and_accepted(events):
    _as_log(events)
    events.replace(_document(i, amount=i if i % 2 else str(i)) for i in range(40))
    events.snapshot()
    events.land(_document(i, amount=str(i)) for i in range(40))
    [finding] = events.shape()["findings"]
    assert (finding["code"], finding["severity"]) == ("payload_path_retyped", "medium")
    assert finding["data"]["expected"] == 20
    events.snapshot("--finding", finding["finding_id"])
    events.land(_document(i, amount=str(i)) for i in range(80))
    assert events.found() == {}


@pytest.mark.parametrize("whole", [True, False])
def test_a_rare_type_is_not_reported_while_the_source_stays_the_same(events, whole):
    def rows(count: int, other):
        return [_document(i, amount=other(i) if i % 20 else "x") for i in range(count)]

    _as_log(events)
    events.replace(rows(200, lambda i: i))
    events.snapshot()
    events.land(rows(20, lambda i: None))
    [finding] = events.shape()["findings"]
    assert (finding["code"], finding["severity"]) == ("payload_path_retyped", "medium")
    assert finding["data"]["types_stopped"] == {"number": 19}
    events.snapshot(*([] if whole else ["--finding", finding["finding_id"]]))
    assert events.pinned()["paths"]["$.amount"]["stopped"] == ["number"]

    # A string comes once in twenty rows: fifty without one is no stop.
    events.land(_document(i, amount=None) for i in range(50))
    assert events.found() == {}
    events.land(_document(i, amount=None) for i in range(150))
    [finding] = events.shape()["findings"]
    assert (finding["code"], finding["severity"]) == ("payload_path_retyped", "high")
    assert finding["data"]["types_stopped"] == {"string": 10}


def test_the_types_that_stopped_are_a_known_field_in_values_free_mode(events):
    from exmergo_dex_core.values_free_conformance import _unknown_paths

    events.snapshot("--values-free")
    events.land(_document(i, amount=None) for i in range(20))
    full, free = events.shape(), events.shape("--values-free")
    [finding] = free["findings"]
    assert finding["data"]["types_stopped"] == {"number": 20}
    assert "withheld_fields" not in finding["data"]
    assert free["findings"] == full["findings"]
    # The CLI adds a hint to the payload, which the contract does not cover.
    reported = {"findings": free["findings"], "axes": free["axes"]}
    assert _unknown_paths("shape_drift", reported) == []


def test_a_field_that_returns_after_its_stop_was_accepted(events):
    _as_log(events)
    events.snapshot()
    without = [_document(i) for i in range(20)]
    for document in without:
        del document["plan"]
    events.land(without)
    [finding] = events.shape()["findings"]
    assert finding["code"] == "payload_path_dropped"
    events.snapshot("--finding", finding["finding_id"])

    events.land(_document(i) for i in range(3))
    [finding] = events.shape()["findings"]
    assert (finding["code"], finding["severity"]) == ("payload_path_added", "low")
    assert finding["data"]["path"] == "$.plan"
    assert finding["data"]["basis"] == "added_rows"
    events.snapshot("--finding", finding["finding_id"])
    assert events.found() == {}


# --- around it --------------------------------------------------------------------


def test_check_runs_the_axis_and_python_returns_what_the_cli_does(events):
    events.snapshot()
    events.land([_document(1, extra=1)])
    rc, payload = events.dex("maintain", "check")
    assert rc == 0 and "shape" in payload["data"]["axes_run"]
    assert payload["data"]["axes"]["shape"]["finding_count"] == 1
    assert _coverage(payload["data"])["status"] == "compared"

    root = events.repo.root
    engine = DexEngine(repo_root=str(root), store=FilesystemStore(root))
    python = to_envelope(engine.shape_drift()).data
    cli = events.shape()
    python["axes"]["shape"].pop("run_at")
    cli["axes"]["shape"].pop("run_at")
    cli.pop("hint")
    assert json.loads(json.dumps(python)) == cli


def test_check_says_nothing_of_the_axis_where_no_column_is_declared(maintain_repo):
    assert "shape_coverage" not in maintain_repo.snapshot()["data"]
    _rc, payload = maintain_repo.dex("maintain", "check")
    assert "shape" not in payload["data"]["axes_run"]
    assert "shape_coverage" not in payload["data"]
    _rc, payload = maintain_repo.dex("maintain", "shape")
    assert payload["data"]["shape_coverage"] == []
    assert any("meta.dex.payload" in note for note in payload["data"]["notes"])


def test_reconcile_answers_with_an_advisory_and_no_plan(events):
    events.snapshot()
    events.land([_document(1, extra=1)])
    [finding] = events.shape()["findings"]
    rc, payload = events.dex("maintain", "reconcile", "shape")
    assert rc == 0
    [proposal] = payload["data"]["proposals"]
    assert proposal["kind"] == "advisory"
    assert proposal["reason_code"] == "payload_path_undecided"
    assert finding["finding_id"] in proposal["action"]


def test_a_relation_named_reads_its_column_again_and_accepts_all_of_it(events):
    events.snapshot()
    events.land([_document(1, extra=1, more=2)])
    assert len(events.found()) == 2
    data = events.snapshot("--relation", "main.events")
    assert _coverage(data)["status"] == "pinned"
    assert data["advance"]["findings_kept"] == 0
    assert events.found() == {}


def test_another_part_advanced_leaves_the_shape_as_it_was(events):
    events.snapshot()
    before = events.pinned()
    events.land([_document(1, extra=1)])
    events.repo.sql("ALTER TABLE orders ADD COLUMN note VARCHAR")
    events.snapshot("--relation", "main.orders")
    assert events.pinned() == before
    data = events.snapshot("--project-only")
    assert _coverage(data)["status"] == "carried_forward"
    assert events.pinned() == before


def test_a_check_reads_with_the_limits_the_baseline_was_pinned_with(events):
    events.snapshot()
    events.repo.edit(_SOURCES, _yaml("{depth: 1}"))
    rc, payload = events.dex("maintain", "shape")
    assert rc == 0 and payload["data"]["findings"] == []
    assert _coverage(payload["data"])["limits_changed"] == ["depth"]
    assert any("maintain snapshot" in w for w in payload["warnings"])


@pytest.mark.parametrize(
    ("declared", "code"),
    [
        (_yaml("{deep: 3}"), "invalid_declaration"),
        (_yaml().replace("name: payload", "name: gone"), "column_not_found"),
        (_yaml().replace("name: payload", "name: id"), "column_not_text_or_json"),
        (_yaml().replace("name: events", "name: nope"), "relation_not_resolved"),
    ],
)
def test_a_column_that_cannot_be_read_says_why(events, declared, code):
    events.snapshot()
    events.repo.edit(_SOURCES, declared)
    rc, payload = events.dex("maintain", "shape")
    record = _coverage(payload["data"])
    assert rc == 0 and record["status"] == "unchecked", record
    assert record["reason_code"] == code
    assert payload["data"]["axes_run"] == []
    rc, payload = events.dex("maintain", "snapshot")
    assert rc == 0 and _coverage(payload["data"])["reason_code"] == code


def test_a_check_that_compared_nothing_of_a_column_keeps_its_open_finding(events):
    events.repo.sql("CREATE TABLE other AS SELECT * FROM events")
    events.repo.edit(
        _SOURCES,
        _yaml() + "      - name: other\n        columns:\n          - name: payload\n"
        "            config: {meta: {dex: {payload: true}}}\n",
    )
    events.snapshot()
    events.land([_document(1, extra=1)])
    [finding] = events.shape()["findings"]
    # Another column alone, then this one emptied: neither answers the finding.
    assert events.shape("main.other")["findings"] == []
    events.repo.sql("DELETE FROM events")
    events.shape()
    advance = events.snapshot("--finding", finding["finding_id"])["advance"]
    assert advance["accepted_findings"] == [finding["finding_id"]]


def test_an_aliased_model_is_read_where_it_is_built(events):
    events.repo.edit(_SOURCES, "version: 2\n")
    events.repo.edit(
        "models/staging/landed.yml",
        "version: 2\nmodels:\n  - name: landed\n    config: {alias: events}\n"
        "    columns:\n      - name: payload\n"
        "        meta: {dex: {payload: true}}\n",
    )
    assert _coverage(events.snapshot())["relation"].endswith(".events")
    events.repo.sql("CREATE TABLE landed (payload VARCHAR)")
    assert _coverage(events.snapshot())["relation"].endswith(".events")


def test_an_emptied_table_is_not_every_path_dropped(events):
    events.snapshot()
    events.repo.sql("DELETE FROM events")
    record = _coverage(events.shape())
    assert (record["status"], record["reason_code"]) == ("unchecked", "no_documents")


def test_text_that_stopped_being_json_is_reported(events):
    events.snapshot()
    events.replace(["not json"] * 40)
    [finding] = events.shape()["findings"]
    assert finding["data"]["path"] == "$"
    assert "no row" in finding["detail"]


def test_a_model_declared_again_keeps_its_payload_statement(events):
    path = "models/staging/stg_orders.yml"
    events.repo.edit(
        path,
        "version: 2\nmodels:\n  - name: stg_orders\n    columns:\n"
        "      - name: status\n"
        "        config: {meta: {dex: {payload: {depth: 2}}}}\n",
    )
    payload = {
        "edits": [
            {
                "path": "models/staging/stg_orders.sql",
                "kind": "model_sql",
                "content": "select order_id, status from {{ source('main', 'orders') }}"
                "\n",
            }
        ],
        "declarations": [
            {
                "model": "stg_orders",
                "description": "One row per order.",
                "grain": ["order_id"],
                "columns": {"status": {"role": "attribute"}},
                "assumptions": [
                    {
                        "decision": "Columns",
                        "chosen": "two",
                        "evidence": "request",
                        "detail": "asked for",
                    }
                ],
            }
        ],
    }
    edits = events.repo.root / "edits.json"
    edits.write_text(json.dumps(payload))
    rc, answer = events.dex("transform", "plan", "narrow", "--edits-file", str(edits))
    assert rc == 0, answer["errors"]
    rc, applied = events.dex("transform", "apply", answer["data"]["plan_id"])
    assert rc == 0, applied["errors"]
    [model] = yaml.safe_load((events.repo.root / path).read_text())["models"]
    [status] = [c for c in model["columns"] if c["name"] == "status"]
    assert status["config"]["meta"]["dex"] == {
        "payload": {"depth": 2},
        "role": "attribute",
    }


def test_a_model_column_is_watched_with_no_manifest(events):
    events.repo.edit(_SOURCES, "version: 2\n")
    events.repo.edit(
        "models/staging/events.yml",
        "version: 2\nmodels:\n  - name: events\n    columns:\n"
        "      - name: payload\n        meta: {dex: {payload: true}}\n",
    )
    assert _coverage(events.snapshot())["status"] == "pinned"
    assert events.found() == {}


def test_a_baseline_from_before_shapes_reads_as_never_pinned(events):
    events.snapshot()
    path: Path = events.repo.root / ".dex" / "snapshot.json"
    document = json.loads(path.read_text())
    del document["warehouse"]["shapes"]
    path.write_text(json.dumps(document))
    assert _coverage(events.shape())["status"] == "not_pinned"
