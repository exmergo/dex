"""`explore shape` on DuckDB: paths, types and presence of a JSON column, with no
value of it in the output. The shared cases are `json_shape_conformance`."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import jsonschema
import pytest

from exmergo_dex_core import RequestError, ShapeRefusedError
from exmergo_dex_core.cli import main
from exmergo_dex_core.config import DexConfig, PIIOverride
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.explore import json_shape
from exmergo_dex_core.results import to_envelope
from exmergo_dex_core.storage import MemoryStore

from .json_shape_conformance import CASES, assert_case


def _warehouse(path: Path, rows, column: str = "payload", kind: str = "VARCHAR"):
    con = duckdb.connect(str(path))
    con.execute(f'CREATE TABLE raw_log (id INTEGER, "{column}" {kind})')
    con.executemany("INSERT INTO raw_log VALUES (?, ?)", list(enumerate(rows)))
    con.close()
    return path


def _engine(path: Path, **kwargs) -> DexEngine:
    kwargs.setdefault("config", DexConfig(connector="duckdb"))
    return DexEngine(connector="duckdb", path=str(path), store=MemoryStore(), **kwargs)


def _data(path: Path, column: str = "payload", **kwargs) -> dict:
    data = to_envelope(_engine(path).shape("raw_log", column=column, **kwargs)).data
    jsonschema.validate(data, json_shape.strict_schema())
    return data


def _by_path(data: dict) -> dict[str, dict]:
    return {entry["path"]: entry for entry in data["paths"]}


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_shared_case_on_duckdb(case, tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", case.rows)
    assert_case(case, _data(path, **case.options))


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.name)
def test_a_native_json_column_answers_as_its_text_does(case, tmp_path):
    rows = [r for r in case.rows if r is None or _parses(r)]
    text = _warehouse(tmp_path / "text.duckdb", rows)
    native = _warehouse(tmp_path / "native.duckdb", rows, kind="JSON")
    for key in ("content", "counts", "paths", "elided", "withheld_fields"):
        assert _data(native, **case.options)[key] == _data(text, **case.options)[key], (
            key
        )


def _parses(text: str) -> bool:
    try:
        json.loads(text)
    except ValueError:
        return False
    return True


def test_a_field_in_one_row_of_a_thousand_is_found(tmp_path):
    rows = [
        json.dumps({"id": i, **({"rare": 1} if i == 617 else {})}) for i in range(1000)
    ]
    found = _by_path(_data(_warehouse(tmp_path / "w.duckdb", rows)))
    assert found["$.rare"]["present"] == 1
    assert found["$.id"]["present"] == 1000


def test_the_cli_and_the_python_api_return_the_same_payload(tmp_path, capsys):
    path = _warehouse(
        tmp_path / "w.duckdb",
        next(c for c in CASES if c.name == "map-inside-a-map").rows,
    )
    for mode in ([], ["--values-free"]):
        code = main(
            [
                "explore",
                "shape",
                "raw_log",
                "--column",
                "payload",
                "--map-keys",
                "5",
                "--depth",
                "4",
                "--max-paths",
                "40",
                "--connector",
                "duckdb",
                "--path",
                str(path),
                *mode,
            ]
        )
        printed = json.loads(capsys.readouterr().out)["data"]
        called = to_envelope(
            _engine(path).shape(
                "raw_log",
                column="payload",
                map_keys=5,
                depth=4,
                max_paths=40,
                result_mode="values_free" if mode else None,
            )
        ).data
        assert code == 0
        assert printed == called


def test_the_payload_is_the_same_in_both_modes(tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", CASES[0].rows)
    full = _data(path)
    withheld = _data(path, result_mode="values_free")
    assert withheld.pop("result_mode") == "values_free"
    assert withheld == full


def test_nothing_is_cached(tmp_path):
    engine = _engine(_warehouse(tmp_path / "w.duckdb", CASES[0].rows))
    engine.shape("raw_log", column="payload")
    assert engine.store.load_cache() is None


def test_a_flagged_column_is_read_and_its_flag_reported(tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", ('{"a": 1}',), column="body")
    data = _data(path, column="body")
    assert data["pii"] == {"category": "free_text", "confidence": 0.5}
    assert "$.a" in _by_path(data)

    config = DexConfig(
        connector="duckdb",
        pii_overrides=[PIIOverride(column="w.main.raw_log.body", reason="documents")],
    )
    cleared = _engine(path, config=config).shape("raw_log", column="body")
    assert cleared.pii is None
    assert any("pii_overrides" in note for note in cleared.notes)


def test_a_path_carries_the_flag_a_column_of_its_name_would(tmp_path):
    rows = (
        json.dumps(
            {
                "email": "a@b.test",
                "backup_email": ["a@b.test"],
                "phone_count": 3,
                "address": {"city": "x"},
                "email_by_id": {"17": "a@b.test"},
            }
        ),
    )
    found = _by_path(_data(_warehouse(tmp_path / "w.duckdb", rows)))
    assert found["$.email"]["pii"]["category"] == "email"
    assert found["$.backup_email[]"]["pii"]["category"] == "email"
    # An object is not a column, a count is not a phone number, and a map's values
    # have no name to judge.
    for path in ("$", "$.address", "$.phone_count", "$.email_by_id.*"):
        assert "pii" not in found[path], path


def test_a_path_named_like_a_secret_passes_the_envelope(tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", ('{"access_token": "x", "rows": [{}]}',))
    assert {"$.access_token", "$.rows[]"} <= set(_by_path(_data(path)))


@pytest.mark.parametrize(
    ("kwargs", "reason"),
    [
        ({"column": "id"}, "column_not_text_or_json"),
        ({"column": "nope"}, "column_not_found"),
    ],
)
def test_a_column_it_cannot_read_is_a_typed_refusal(tmp_path, capsys, kwargs, reason):
    path = _warehouse(tmp_path / "w.duckdb", ("{}",))
    for mode in (None, "values_free"):
        with pytest.raises(ShapeRefusedError) as refused:
            _engine(path).shape("raw_log", result_mode=mode, **kwargs)
        assert refused.value.reason_code == reason
    main(
        [
            "explore",
            "shape",
            "raw_log",
            "--column",
            kwargs["column"],
            "--connector",
            "duckdb",
            "--path",
            str(path),
        ]
    )
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["reason"] == "request"
    assert envelope["data"]["reason_code"] == reason


@pytest.mark.parametrize("kind", ["VARCHAR[]", "STRUCT(a VARCHAR)", "ENUM('TEXT')"])
def test_a_type_that_only_mentions_text_is_not_a_text_column(tmp_path, kind):
    con = duckdb.connect(str(tmp_path / "w.duckdb"))
    con.execute(f"CREATE TABLE raw_log (payload {kind})")
    con.close()
    with pytest.raises(ShapeRefusedError) as refused:
        _engine(tmp_path / "w.duckdb").shape("raw_log", column="payload")
    assert refused.value.reason_code == "column_not_text_or_json"


def test_a_connector_with_no_statement_refuses(tmp_path, monkeypatch):
    engine = _engine(_warehouse(tmp_path / "w.duckdb", ("{}",)))
    adapter = engine._adapter("explore shape")
    monkeypatch.setattr(type(adapter), "json_shape_statement", None)
    with pytest.raises(ShapeRefusedError) as refused:
        engine.shape("raw_log", column="payload")
    assert refused.value.reason_code == "unsupported_on_connector"


@pytest.mark.parametrize(
    "limits", [{"depth": 0}, {"depth": 13}, {"max_paths": 0}, {"map_keys": 5001}]
)
def test_a_limit_out_of_range_is_refused(tmp_path, limits):
    path = _warehouse(tmp_path / "w.duckdb", ("{}",))
    with pytest.raises(RequestError, match="takes 1 to"):
        _engine(path).shape("raw_log", column="payload", **limits)


def test_two_relations_are_refused(tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", ("{}",))
    with pytest.raises(RequestError, match="one relation"):
        _engine(path).shape("raw_log,raw_log", column="payload")


def test_target_dev_reads_the_file_and_prod_is_refused(tmp_path):
    path = _warehouse(tmp_path / "w.duckdb", ('{"a": 1}',))
    result = _engine(path).shape("raw_log", column="payload", target="dev")
    assert any("--target dev" in note for note in result.notes)
    with pytest.raises(Exception, match="prod"):
        _engine(path).shape("raw_log", column="payload", target="prod")


def test_a_cut_result_still_finds_the_map(tmp_path):
    """The keys of an unsettled map outnumber the rows a small path cap allows, and
    the row that names the map has to come back anyway."""

    rows = [json.dumps({"m": {f"slug-{i}": {"v": 1}}, "z": 1}) for i in range(500)]
    data = _data(_warehouse(tmp_path / "w.duckdb", rows), max_paths=5)
    assert set(_by_path(data)) == {"$", "$.m", "$.m.*", "$.m.*.v", "$.z"}
    assert data["elided"]["beyond_max_paths"] == 0


def test_the_published_schema_is_open_and_an_unknown_version_is_refused(tmp_path):
    data = _data(_warehouse(tmp_path / "w.duckdb", CASES[0].rows))
    data["added_later"] = 1
    data["content"] = "a_later_code"
    jsonschema.validate(data, json_shape.schema())
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(data, json_shape.strict_schema())
    with pytest.raises(ValueError, match="version"):
        json_shape.schema(2)


def test_a_small_path_cap_does_not_stop_the_maps_settling(tmp_path):
    document = {
        f"o{chr(97 + i // 26)}{chr(97 + i % 26)}": {f"k_{n}": 1 for n in range(101)}
        for i in range(61)
    }
    path = _warehouse(tmp_path / "w.duckdb", (json.dumps(document),))
    data = _data(path, depth=2, max_paths=1)
    assert [p["path"] for p in data["paths"]] == ["$"]
    assert data["scan"]["reads"] == 2
    assert data["elided"]["beyond_max_paths"] == 122


def test_identifier_keys_do_not_count_towards_the_cap(tmp_path):
    """A named field stays listed beside any number of keys withheld one by one."""

    days = {f"2024-01-{d:02d}": 1 for d in range(1, 29)}
    path = _warehouse(tmp_path / "w.duckdb", (json.dumps({"d": {**days, "total": 1}}),))
    found = _by_path(_data(path, map_keys=5))
    assert found["$.d.*"]["map"] == {"distinct_keys": 28, "rule": "identifier_keys"}
    assert found["$.d.total"]["present"] == 1
