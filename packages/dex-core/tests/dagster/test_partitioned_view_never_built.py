"""Unit tests for treating non-table relations as never built in partitioned runs."""

from __future__ import annotations

import ast
import json
import re
import types
import unittest
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
EJECTED = ROOT / "src" / "exmergo_dex_core" / "dagster" / "ejected.py"
MACRO = (
    ROOT
    / "src"
    / "exmergo_dex_core"
    / "transform"
    / "assets"
    / "macros"
    / "dex_relations_exist.sql"
)


class _Refused(Exception):
    pass


def _load_ejected_helpers() -> dict[str, Any]:
    tree = ast.parse(EJECTED.read_text(encoding="utf-8"))
    wanted = {"read_relations", "check_first_build", "range_text", "model_label"}
    nodes = [
        n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in wanted
    ]
    marker = "DEX_RELATIONS_EXIST"
    ns: dict[str, Any] = {
        "Any": Any,
        "Mapping": dict,
        "PartitionGroup": object,
        "PartitionedRunRefusedError": _Refused,
        "RELATIONS_MARKER": marker,
        "RELATIONS_MACRO": "dex_relations_exist",
        "_ANSWER": re.compile(
            r"^(?:\x1b\[[0-9;]*m)*(?:\d\d:\d\d:\d\d(?:\.\d+)?\s+)?"
            rf"{marker} (\{{.*\}})\s*$"
        ),
        "json": json,
        "window_vars": lambda ctx: {"min_date": "2026-01-01", "max_date": "2026-01-02"},
        "_selected_models": lambda ctx, group: list(group.unique_ids),
        "full_range": lambda defn, started: ("2026-01-01", "2026-01-10"),
        "run_started": lambda ctx: None,
        "full_refresh_refusal": lambda selected, whole: None,
        "relations_macro_defined": lambda manifest: True,
    }
    mod = ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[]))
    exec(compile(mod, str(EJECTED), "exec"), ns)
    return ns


class _FakeLog:
    def __init__(self) -> None:
        self.infos: list[str] = []
        self.warnings: list[str] = []

    def info(self, msg: str) -> None:
        self.infos.append(msg)

    def warning(self, msg: str) -> None:
        self.warnings.append(msg)


class _FakeInvocation:
    def __init__(self, payload: Any, ok: bool = True) -> None:
        self._line = f"DEX_RELATIONS_EXIST {json.dumps(payload)}"
        self._ok = ok

    def stream_raw_events(self):
        return [types.SimpleNamespace(raw_event={"info": {"msg": self._line}})]

    def is_successful(self) -> bool:
        return self._ok


class _FakeDbt:
    def __init__(self, payload: Any) -> None:
        self._payload = payload

    def cli(self, args: list[str], raise_on_error: bool = False):
        return _FakeInvocation(self._payload)


def _ctx() -> Any:
    return types.SimpleNamespace(
        assets_def=types.SimpleNamespace(partitions_def=object()),
        partition_key_range=types.SimpleNamespace(
            start="2026-01-01", end="2026-01-10"
        ),
        log=_FakeLog(),
    )


class TestPartitionedViewNeverBuilt(unittest.TestCase):
    def setUp(self) -> None:
        self.ns = _load_ejected_helpers()
        self.group = types.SimpleNamespace(unique_ids=("model.shop.fct_shipments",))
        self.manifest = {
            "nodes": {"model.shop.fct_shipments": {"name": "fct_shipments"}}
        }

    def test_shipped_macro_reports_relation_type_or_none(self) -> None:
        text = MACRO.read_text(encoding="utf-8")
        self.assertIn("dex_relations_exist v2", text)
        self.assertIn("relation.type if relation is not none else none", text)

    def test_read_relations_accepts_v2_and_v1_and_refuses_bad_shapes(self) -> None:
        rr = self.ns["read_relations"]
        v2 = {"model.a": "table", "model.b": "view", "model.c": None}
        self.assertEqual(
            rr([f"DEX_RELATIONS_EXIST {json.dumps(v2)}"], list(v2)),
            v2,
        )
        v1 = {"model.a": True, "model.b": False}
        self.assertEqual(
            rr([f"DEX_RELATIONS_EXIST {json.dumps(v1)}"], list(v1)),
            v1,
        )
        bad_payloads = [
            {"model.a": True, "model.b": "table"},
            {"model.a": ""},
            {"model.a": 1},
            {"model.a": "table"},
        ]
        for payload in bad_payloads:
            asked = ["model.a", "model.b"] if "model.b" in payload else ["model.a"]
            if payload == {"model.a": "table"}:
                asked = ["model.other"]
            with self.subTest(payload=payload):
                with self.assertRaises(_Refused):
                    rr([f"DEX_RELATIONS_EXIST {json.dumps(payload)}"], asked)

    def test_view_without_full_refresh_is_refused(self) -> None:
        ctx = _ctx()
        with self.assertRaises(_Refused) as raised:
            self.ns["check_first_build"](
                ctx,
                self.group,
                full_refresh=False,
                manifest=self.manifest,
                dbt=_FakeDbt({"model.shop.fct_shipments": "view"}),
            )
        msg = str(raised.exception)
        self.assertIn("fct_shipments", msg)
        self.assertIn("view", msg)
        self.assertIn("full_refresh: true", msg)
        self.assertIn("2026-01-01...2026-01-10", msg)

    def test_table_without_full_refresh_runs(self) -> None:
        ctx = _ctx()
        self.ns["check_first_build"](
            ctx,
            self.group,
            full_refresh=False,
            manifest=self.manifest,
            dbt=_FakeDbt({"model.shop.fct_shipments": "table"}),
        )
        self.assertEqual(ctx.log.warnings, [])

    def test_view_with_full_refresh_runs_and_logs_info(self) -> None:
        ctx = _ctx()
        self.ns["check_first_build"](
            ctx,
            self.group,
            full_refresh=True,
            manifest=self.manifest,
            dbt=_FakeDbt({"model.shop.fct_shipments": "view"}),
        )
        self.assertTrue(any("never built" in line for line in ctx.log.infos))

    def test_missing_v2_relation_keeps_no_relation_message(self) -> None:
        ctx = _ctx()
        with self.assertRaises(_Refused) as raised:
            self.ns["check_first_build"](
                ctx,
                self.group,
                full_refresh=False,
                manifest=self.manifest,
                dbt=_FakeDbt({"model.shop.fct_shipments": None}),
            )
        self.assertIn("no relation on this target", str(raised.exception))

    def test_v1_boolean_answer_keeps_behavior_and_warns(self) -> None:
        ctx_ok = _ctx()
        self.ns["check_first_build"](
            ctx_ok,
            self.group,
            full_refresh=False,
            manifest=self.manifest,
            dbt=_FakeDbt({"model.shop.fct_shipments": True}),
        )
        self.assertTrue(
            any(
                "dex transform macro dex_relations_exist" in w
                for w in ctx_ok.log.warnings
            )
        )

        ctx_missing = _ctx()
        with self.assertRaises(_Refused) as raised:
            self.ns["check_first_build"](
                ctx_missing,
                self.group,
                full_refresh=False,
                manifest=self.manifest,
                dbt=_FakeDbt({"model.shop.fct_shipments": False}),
            )
        self.assertIn("no relation on this target", str(raised.exception))
        self.assertTrue(
            any(
                "dex transform macro dex_relations_exist" in w
                for w in ctx_missing.log.warnings
            )
        )


if __name__ == "__main__":
    unittest.main()
