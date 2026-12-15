"""A superseded ``dex_freshness`` or ``dex_continuity`` is retired, not left
running (#1551).

Changing a declared lag or continuity grain renders the new test. The old one
still runs as written, so a loosened lag kept failing the build on the old
lag. The plan now takes the old test out in the same ``schema_yml`` edit that
renders its replacement, where the old test is exactly Dex's render (its claim,
nothing a person added) and the replacement is listed. Anything else is kept,
``stale``, with ``kept`` saying why, for a reviewer to settle.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core import generated_tests as gt
from exmergo_dex_core.cli import main
from exmergo_dex_core.transform import declarations as declarations_mod
from exmergo_dex_core.transform.declarations import parse_declarations, render


def _freshness(lag: str, model: str = "fct_orders", column: str = "loaded_at"):
    return {
        "model": model,
        "columns": {
            column: {"role": "time", "freshness": {"max_lag": lag, "basis": "capture"}}
        },
    }


def _continuity(grain: str, model: str = "fct_orders"):
    return {
        "model": model,
        "columns": {"ordered_at": {"role": "time", "continuity": {"grain": grain}}},
    }


def _render(content, payload, render_tests=True, **kwargs):
    [declaration] = parse_declarations([payload])
    generated: list = []
    notes: list = []
    text = render(
        content,
        declaration,
        render_tests=render_tests,
        generated=generated,
        notes=notes,
        **kwargs,
    )
    return text, generated, notes


def _entry(text: str, model: str = "fct_orders") -> dict:
    return next(e for e in yaml.safe_load(text)["models"] if e["name"] == model)


def _column_tests(node: dict, column: str, name: str) -> list:
    entry = next(c for c in node.get("columns") or [] if c.get("name") == column)
    return [
        t for t in entry.get("data_tests") or [] if isinstance(t, dict) and name in t
    ]


def _lags(text: str, model: str = "fct_orders") -> list[int]:
    return [
        t[gt.FRESHNESS]["arguments"]["max_lag_seconds"]
        for t in _column_tests(_entry(text, model), "loaded_at", gt.FRESHNESS)
    ]


def _with_old_test(text: str, lag: str) -> str:
    """``text`` (its loaded_at list last in the file) with the test Dex renders
    for ``lag`` appended to that list, as a plan before #1551 left it."""

    rendered, _, _ = _render(None, _freshness(lag))
    old = yaml.safe_dump(
        _column_tests(_entry(rendered), "loaded_at", gt.FRESHNESS), sort_keys=False
    )
    indented = "".join("          " + line + "\n" for line in old.splitlines())
    return text.rstrip("\n") + "\n" + indented


def _statuses(generated: list) -> list[tuple]:
    return sorted((g["status"], g.get("reason"), g.get("kept")) for g in generated)


# --- a lag and a grain ---------------------------------------------------------------


def test_a_loosened_lag_retires_the_two_day_test_and_a_repeat_is_stable():
    once, _, _ = _render(None, _freshness("2d"))
    twice, generated, notes = _render(once, _freshness("5000d"))

    assert _lags(twice) == [5000 * 86400]
    assert _statuses(generated) == [
        ("added", None, None),
        ("retired", "freshness_changed", None),
    ]
    assert any("held the column to its old lag" in note for note in notes)

    again, generated, notes = _render(twice, _freshness("5000d"))
    assert again == twice
    assert [g["status"] for g in generated] == ["already_listed"]
    assert notes == []


def test_a_continuity_grain_change_retires_the_daily_test():
    once, _, _ = _render(None, _continuity("day"))
    twice, generated, _ = _render(once, _continuity("week"))

    [test] = _column_tests(_entry(twice), "ordered_at", gt.CONTINUITY)
    assert test[gt.CONTINUITY]["arguments"] == {"grain": "week"}
    assert _statuses(generated) == [
        ("added", None, None),
        ("retired", "continuity_changed", None),
    ]
    again, generated, _ = _render(twice, _continuity("week"))
    assert again == twice
    assert [g["status"] for g in generated] == ["already_listed"]


def test_both_tests_left_listed_by_an_earlier_plan_are_cleaned_by_a_repeat():
    # The state #1537's dogfood left: the YAML declares 5000d and still lists
    # the two-day test beside the new one, because the plan that changed the
    # lag only warned.
    loosened, _, _ = _render(None, _freshness("5000d"))
    both = _with_old_test(loosened, "2d")
    assert sorted(_lags(both)) == [2 * 86400, 5000 * 86400]

    cleaned, generated, _ = _render(both, _freshness("5000d"))
    assert _lags(cleaned) == [5000 * 86400]
    assert _statuses(generated) == [
        ("already_listed", None, None),
        ("retired", "freshness_changed", None),
    ]


def test_a_flow_style_test_list_drops_only_the_old_test():
    content = (
        "version: 2\n"
        "models:\n"
        "  - name: fct_orders\n"
        "    columns:\n"
        "      - name: loaded_at\n"
        "        data_tests: [not_null]\n"
    )
    once, _, _ = _render(content, _freshness("2d"))
    twice, generated, _ = _render(once, _freshness("3d"))
    tests = _entry(twice)["columns"][0]["data_tests"]
    assert "not_null" in tests
    assert _lags(twice) == [3 * 86400]
    assert "retired" in [g["status"] for g in generated]


# --- what is kept, and why ----------------------------------------------------------


def test_a_test_someone_configured_is_kept_and_named_for_review():
    once, _, _ = _render(None, _freshness("2d"))
    configured = once.replace(
        "                tags:\n",
        "                severity: warn\n                tags:\n",
    )
    assert "severity: warn" in configured
    twice, generated, notes = _render(configured, _freshness("5d"))

    assert sorted(_lags(twice)) == [2 * 86400, 5 * 86400]
    assert _statuses(generated) == [
        ("added", None, None),
        ("stale", "freshness_changed", declarations_mod.KEPT_CUSTOMIZED),
    ]
    assert any("configuration dex did not write" in note for note in notes)


def test_an_edited_lag_under_the_old_claim_is_kept_as_someones_check():
    # A person changed the old test's lag in place and left Dex's claim: the
    # test no longer checks the fact its claim names, so it is theirs.
    once, _, _ = _render(None, _freshness("2d"))
    edited = once.replace("max_lag_seconds: 172800", "max_lag_seconds: 86400")
    assert edited != once
    twice, generated, _ = _render(edited, _freshness("5d"))

    assert sorted(_lags(twice)) == [86400, 5 * 86400]
    assert ("stale", "freshness_changed", declarations_mod.KEPT_CUSTOMIZED) in (
        _statuses(generated)
    )


@pytest.mark.parametrize("enabled", ["false", "\"{{ target.name == 'prod' }}\""])
def test_a_disabled_replacement_does_not_retire_the_running_test(enabled):
    # Both tests listed, the new one switched off by hand: removing the old one
    # would leave the column unchecked.
    loosened, _, _ = _render(None, _freshness("5d"))
    disabled = loosened.replace(
        "                tags:\n",
        f"                enabled: {enabled}\n                tags:\n",
    )
    both = _with_old_test(disabled, "2d")
    text, generated, notes = _render(both, _freshness("5d"))

    assert sorted(_lags(text)) == [2 * 86400, 5 * 86400]
    assert ("stale", "freshness_changed", declarations_mod.KEPT_NO_REPLACEMENT) in (
        _statuses(generated)
    )
    assert any("no generated test checks" in note for note in notes)


def test_a_hand_written_freshness_test_is_never_touched():
    content = (
        "version: 2\n"
        "models:\n"
        "  - name: fct_orders\n"
        "    columns:\n"
        "      - name: loaded_at\n"
        "        data_tests:\n"
        "          - dex_freshness:\n"
        "              arguments:\n"
        "                max_lag_seconds: 60\n"
    )
    text, generated, _ = _render(content, _freshness("5d"))
    assert sorted(_lags(text)) == [60, 5 * 86400]
    assert [g["status"] for g in generated] == ["added"]


def test_a_test_with_no_replacement_is_kept():
    # The kind switched off: nothing will check the new lag on every run, so
    # the old test is the only check left and stays for a reviewer.
    once, _, _ = _render(None, _freshness("2d"))
    twice, generated, notes = _render(
        once, _freshness("5d"), render_tests=[gt.CONTINUITY]
    )
    assert _lags(twice) == [2 * 86400]
    assert ("stale", "freshness_changed", declarations_mod.KEPT_NO_REPLACEMENT) in (
        _statuses(generated)
    )
    assert any("no generated test checks" in note for note in notes)


def test_a_lag_dropped_for_a_deadline_keeps_its_test_with_no_replacement():
    once, _, _ = _render(None, _freshness("2d"))
    deadline = {
        "model": "fct_orders",
        "columns": {
            "loaded_at": {
                "role": "time",
                "freshness": {
                    "deadline": "07:00",
                    "timezone": "UTC",
                    "basis": "capture",
                },
            }
        },
    }
    twice, generated, _ = _render(once, deadline)
    assert _lags(twice) == [2 * 86400]
    assert _statuses(generated) == [
        ("stale", "freshness_changed", declarations_mod.KEPT_NO_REPLACEMENT)
    ]


def test_a_shared_test_list_is_unshared_and_the_aliasing_column_keeps_its_test():
    once, _, _ = _render(None, _freshness("2d"))
    shared = once.replace("        data_tests:\n", "        data_tests: &shared\n")
    shared += "      - name: shipped_at\n        data_tests: *shared\n"
    twice, generated, _ = _render(shared, _freshness("5d"))
    # Rendering gives loaded_at its own list first (#1496), so the old test
    # goes from that list alone; shipped_at still holds the two-day test.
    assert _lags(twice) == [5 * 86400]
    assert ("retired", "freshness_changed", None) in _statuses(generated)
    shipped = _column_tests(_entry(twice), "shipped_at", gt.FRESHNESS)
    assert [t[gt.FRESHNESS]["arguments"]["max_lag_seconds"] for t in shipped] == [
        2 * 86400
    ]


def test_a_test_another_column_aliases_is_kept():
    once, _, _ = _render(None, _freshness("2d"))
    shared = once.replace(
        "          - dex_freshness:\n", "          - &old dex_freshness:\n"
    )
    assert "&old" in shared
    shared += "      - name: shipped_at\n        data_tests: [*old]\n"
    twice, generated, notes = _render(shared, _freshness("5d"))
    assert sorted(_lags(twice)) == [2 * 86400, 5 * 86400]
    assert ("stale", "freshness_changed", declarations_mod.KEPT_SHARED_YAML) in (
        _statuses(generated)
    )
    assert any("shared through a YAML alias" in note for note in notes)


# --- a version that overrides a shared declaration ----------------------------------

VERSIONED = (
    "version: 2\n"
    "models:\n"
    "  - name: dim_teams\n"
    "    latest_version: 1\n"
    "    columns:\n"
    "      - name: loaded_at\n"
    "    versions:\n"
    "      - v: 1\n"
    "      - v: 2\n"
)


def _version_lags(text: str, version: int) -> list[int]:
    entry = _entry(text, "dim_teams")
    item = next(v for v in entry["versions"] if v["v"] == version)
    own = [c for c in item.get("columns") or [] if c.get("name") == "loaded_at"]
    source = own[0] if own else next(c for c in entry["columns"])
    return [
        t[gt.FRESHNESS]["arguments"]["max_lag_seconds"]
        for t in source.get("data_tests") or []
        if isinstance(t, dict) and gt.FRESHNESS in t
    ]


def test_a_version_override_drops_the_test_it_inherited_and_v1_keeps_its_own():
    shared, _, _ = _render(VERSIONED, _freshness("2d", model="dim_teams"))
    overridden, generated, notes = _render(
        shared, _freshness("5d", model="dim_teams.v2")
    )

    # v2 forks the column and carries the shared test into its own entry; that
    # copy holds v2 to a lag v2 no longer declares, so it goes (it used to run
    # with no stale warning at all).
    assert _version_lags(overridden, 2) == [5 * 86400]
    assert _version_lags(overridden, 1) == [2 * 86400]
    assert _statuses(generated) == [
        ("added", None, None),
        ("retired", "freshness_changed", None),
    ]
    assert any("only dim_teams.v2 loses it" in note for note in notes)

    again, generated, _ = _render(overridden, _freshness("5d", model="dim_teams.v2"))
    assert again == overridden
    assert [g["status"] for g in generated] == ["already_listed"]


def test_changing_the_shared_lag_leaves_the_overriding_version_alone():
    shared, _, _ = _render(VERSIONED, _freshness("2d", model="dim_teams"))
    overridden, _, _ = _render(shared, _freshness("5d", model="dim_teams.v2"))
    moved, generated, _ = _render(overridden, _freshness("3d", model="dim_teams"))

    assert _version_lags(moved, 1) == [3 * 86400]
    assert _version_lags(moved, 2) == [5 * 86400]
    assert _statuses(generated) == [
        ("added", None, None),
        ("retired", "freshness_changed", None),
    ]


# --- the plan, end to end -----------------------------------------------------------


def _repo(tmp_path: Path) -> Path:
    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\nduckdb:\n  path: {tmp_path / 'dev.duckdb'}\n"
        "declarations:\n  render_tests: true\n",
        encoding="utf-8",
    )
    return tmp_path


SQL = "select 1 as order_id, current_timestamp as loaded_at\n"


def _dex(argv: list[str], capsys) -> dict:
    main(argv)
    return json.loads(capsys.readouterr().out)


def _plan(repo: Path, capsys, declaration: dict) -> dict:
    payload = repo / "edits.json"
    payload.write_text(
        json.dumps(
            {
                "edits": [
                    {
                        "path": "models/marts/fct_orders.sql",
                        "kind": "model_sql",
                        "content": SQL,
                    }
                ],
                "declarations": [declaration],
            }
        ),
        encoding="utf-8",
    )
    return _dex(
        [
            "--repo-root",
            str(repo),
            "transform",
            "plan",
            "orders",
            "--edits-file",
            str(payload),
        ],
        capsys,
    )


def _apply(repo: Path, capsys, plan_id: str) -> None:
    applied = _dex(["--repo-root", str(repo), "transform", "apply", plan_id], capsys)
    assert applied["status"] == "ok", applied["errors"]


def _schema(project: Path) -> str:
    [path] = [
        p
        for p in (project / "models" / "marts").glob("*.yml")
        if "fct_orders" in p.read_text("utf-8")
    ]
    return path.read_text("utf-8")


def test_the_plan_diff_retires_the_old_lag_and_a_repeat_plan_stores_nothing(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    repo = _repo(tmp_path)
    first = _plan(repo, capsys, _freshness("2d"))
    assert first["status"] == "ok", first["errors"]
    _apply(repo, capsys, first["data"]["plan_id"])

    loosened = _plan(repo, capsys, _freshness("5000d"))
    assert loosened["status"] == "ok", loosened["errors"]
    report = loosened["data"]["generated_tests"]
    assert report["counts"] == {"added": 1, "retired": 1}
    [retired] = [t for t in report["tests"] if t["status"] == "retired"]
    # A retired test no longer runs, so nothing prices it.
    assert "cost" not in retired
    # Replaced in place, so the plan removes no test the project checks.
    assert not (loosened["data"].get("change_scope") or {}).get("removed_tests")
    assert "max_lag_seconds: 172800" in json.dumps(loosened["diffs"])
    _apply(repo, capsys, loosened["data"]["plan_id"])
    assert _lags(_schema(dbt_project_dir)) == [5000 * 86400]

    repeat = _plan(repo, capsys, _freshness("5000d"))
    assert repeat["status"] == "ok", repeat["errors"]
    assert repeat["data"]["plan_id"] is None


def test_transform_declare_proposes_retiring_a_test_an_earlier_plan_left(
    dbt_project_dir: Path, tmp_path: Path, capsys
):
    repo = _repo(tmp_path)
    first = _plan(repo, capsys, _freshness("2d"))
    _apply(repo, capsys, first["data"]["plan_id"])
    # What the YAML held after a lag change before #1551: the new lag declared,
    # the two-day test still listed beside the new one.
    [path] = [
        p
        for p in (dbt_project_dir / "models" / "marts").glob("*.yml")
        if "fct_orders" in p.read_text("utf-8")
    ]
    loosened, _, _ = _render(path.read_text("utf-8"), _freshness("5000d"))
    path.write_text(_with_old_test(loosened, "2d"), encoding="utf-8")
    assert sorted(_lags(path.read_text("utf-8"))) == [2 * 86400, 5000 * 86400]

    declared = _dex(
        ["--repo-root", str(repo), "transform", "declare", "fct_orders"], capsys
    )
    assert declared["status"] == "ok", declared["errors"]
    [proposal] = declared["data"]["proposed"]
    [retired] = proposal["fields"]["retired_tests"]["value"]
    assert (retired["test"], retired["column"], retired["reason"]) == (
        gt.FRESHNESS,
        "loaded_at",
        "freshness_changed",
    )
    _apply(repo, capsys, declared["data"]["plan_id"])
    assert _lags(path.read_text("utf-8")) == [5000 * 86400]

    again = _dex(
        ["--repo-root", str(repo), "transform", "declare", "fct_orders"], capsys
    )
    assert again["data"]["plan_id"] is None


@pytest.mark.parametrize("payload", [_freshness("2d"), _continuity("day")])
def test_an_unchanged_declaration_retires_nothing(payload):
    once, _, _ = _render(None, payload)
    again, generated, notes = _render(once, payload)
    assert again == once
    assert not [g for g in generated if g["status"] in ("retired", "stale")]
    assert notes == []
