"""`transform compare`: one model before and after a stored plan (#856)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from exmergo_dex_core.cli import main
from exmergo_dex_core.config import DexConfig
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.storage import FilesystemStore
from exmergo_dex_core.transform.plans import EditKind, PlanEdit
from exmergo_dex_core.transform.refactor_compare import (
    _upstream_seeds,
    dev_target_locked,
    nondeterministic_expression,
)

pytestmark = pytest.mark.live_open_adapter

_ORIGINAL = """
select t.team_id, coalesce(c.event_count, 0) as event_count
from {{ ref('teams') }} t
left join {{ ref('event_counts') }} c on c.team_id = t.team_id
left join {{ ref('user_names') }} n on n.team_id = t.team_id
"""

#: The refactor from the issue: an inner join extracted as an intermediate. It
#: builds, keeps the team row, and turns the count into zero.
_INTERMEDIATE = """
select c.team_id, c.event_count
from {{ ref('event_counts') }} c
inner join {{ ref('user_names') }} n on n.team_id = c.team_id
"""
_EXTRACTED = """
select t.team_id, coalesce(i.event_count, 0) as event_count
from {{ ref('teams') }} t
left join {{ ref('int_counts') }} i on i.team_id = t.team_id
"""

_EQUIVALENT = """
with counted as (select team_id, event_count from {{ ref('event_counts') }})
select t.team_id, coalesce(c.event_count, 0) as event_count
from {{ ref('teams') }} t
left join counted c on c.team_id = t.team_id
"""


def _engine(project: Path) -> DexEngine:
    return DexEngine(
        connector="duckdb",
        path=str(project.parent / "dev.duckdb"),
        repo_root=str(project.parent),
        store=FilesystemStore(project.parent),
        config=DexConfig(
            connector="duckdb", dbt_target="dev", dbt_project_dir=project.name
        ),
    )


@pytest.fixture
def project(tmp_path: Path) -> Path:
    pytest.importorskip("dbt.adapters.duckdb")
    root = tmp_path / "analytics"
    models = root / "models"
    models.mkdir(parents=True)
    (root / "dbt_project.yml").write_text(
        'name: p\nversion: "1.0.0"\nprofile: p\nmodel-paths: ["models"]\n',
        encoding="utf-8",
    )
    (root / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        f"      path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    (models / "teams.sql").write_text("select 10 as team_id", encoding="utf-8")
    (models / "event_counts.sql").write_text(
        "select 10 as team_id, 1 as event_count", encoding="utf-8"
    )
    (models / "user_names.sql").write_text(
        "select 20 as team_id, 'someone' as user_name", encoding="utf-8"
    )
    (models / "team_activity.sql").write_text(_ORIGINAL, encoding="utf-8")
    _engine(root).build(target="dev")
    return root


def _plan(engine: DexEngine, project: Path, *edits: tuple[str, str]) -> str:
    planned = engine.plan(
        "refactor",
        edits=[
            PlanEdit(path=path, new_content=content, kind=EditKind.MODEL_SQL)
            for path, content in edits
        ],
    )
    return planned.plan_id


def test_the_issues_join_extraction_is_caught_through_a_same_plan_intermediate(
    project,
):
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/int_counts.sql", _INTERMEDIATE),
        ("models/team_activity.sql", _EXTRACTED),
    )
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "different", result.detail
    assert result.reason_code == "rows_differ"
    assert result.multiset == {
        "left_rows": 1,
        "right_rows": 1,
        "only_in_left": 1,
        "only_in_right": 1,
    }
    assert result.baseline_compiled != result.proposed_compiled
    assert result.plan_id == plan_id
    assert result.compared_at
    # int_counts was never built: it is inlined, and neither side reads it.
    assert not any("int_counts" in name for name in result.input_scope)
    assert any("event_counts" in name for name in result.input_scope)


def test_a_positive_refactor_is_equivalent_on_the_compared_inputs(project):
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    result = engine.compare(plan_id)
    assert result.status == "equivalent", result.detail
    assert result.reason_code == "equivalent_on_compared_inputs"
    assert result.model == "team_activity"


def test_no_plan_id_names_the_plan_compared(project):
    """`compare` shares the "latest unapplied" default, so it says which plan
    it picked, and an explicit id says nothing of the kind (#1103)."""

    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    picked = engine.compare()
    assert picked.status == "equivalent", picked.detail
    assert picked.plan_id == plan_id
    assert picked.resolved_plan == {
        "plan_id": plan_id,
        "intent": "refactor",
        "created_at": picked.resolved_plan["created_at"],
        "resolved_from": "latest_unapplied",
    }
    assert picked.data()["resolved_plan"]["plan_id"] == plan_id
    assert any(plan_id in w and "no plan id given" in w for w in picked.warnings)

    named = engine.compare(plan_id)
    assert named.resolved_plan is None
    assert "resolved_plan" not in named.data()
    assert not any("no plan id given" in w for w in named.warnings)


def test_a_rewritten_parent_is_inlined_on_both_sides(project):
    """The dev relation of a parent the plan edits holds the old rows, so reading
    it would compare the new model against the old parent."""

    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/event_counts.sql", "select 10 as team_id, 2 as event_count"),
    )
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "different", result.detail
    assert result.multiset["only_in_right"] == 1


def test_a_rename_needs_a_mapping_and_declares_itself_with_one(project):
    renamed = _ORIGINAL.replace("as event_count", "as events")
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", renamed))
    assert engine.compare(plan_id).reason_code == "schemas_differ"
    mapped = engine.compare(plan_id, column_mapping={"event_count": "events"})
    assert mapped.status == "equivalent", mapped.detail


def test_a_key_gives_per_key_counts(project):
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/int_counts.sql", _INTERMEDIATE),
        ("models/team_activity.sql", _EXTRACTED),
    )
    result = engine.compare(plan_id, model="team_activity", key_columns=["team_id"])
    assert result.keyed == {"only_in_left": 0, "only_in_right": 0, "changed": 1}
    assert result.key_source == "request"


def test_a_baseline_that_will_not_compile_is_not_checked(project):
    (project / "models" / "team_activity.sql").write_text(
        "select * from {{ ref('no_such_model') }}", encoding="utf-8"
    )
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    result = engine.compare(plan_id)
    assert result.status == "not_checked"
    assert result.reason_code == "baseline_not_compilable"


#: What DuckDB 2.0 under dbt-duckdb 1.11 says when dbt cannot take the write
#: lock, as `_collect_messages` hands it on: the generic header with the lock
#: line riding along. The path, executable and PID are the warehouse's words.
_LOCK_MESSAGE = (
    "[ERROR]: Encountered an error: IO Error: Could not set lock on file "
    '"/tmp/somewhere/dev.duckdb": Conflicting lock is held in '
    "/usr/local/bin/python3.14 (PID 1225953) by user root. However, you would be "
    "able to open this database in read-only mode, e.g. by using the -readonly "
    "parameter in the CLI."
)


@pytest.mark.parametrize(
    ("message", "locked"),
    [
        (_LOCK_MESSAGE, True),
        ("Conflicting lock is held in dbt (PID 7)", True),
        (
            "Compilation Error in model team_activity (models/team_activity.sql)\n"
            "  Model 'model.p.team_activity' depends on a node named 'no_such_model'",
            False,
        ),
        # Either half of DuckDB's sentence on its own, reworded around it.
        (
            'IO Error: Could not set lock on file "/tmp/dev.duckdb": another '
            "connection has it open",
            True,
        ),
        # Windows: the operating system refuses the open before DuckDB's lock.
        (
            'IO Error: Cannot open file "C:\\dev.duckdb": The process cannot '
            "access the file because it is being used by another process.\n\n"
            "File is already open in C:\\python.exe (PID 7)",
            True,
        ),
        # As dbt reports it: the first line only.
        (
            "[ERROR]: Encountered an error: IO Error: Cannot open file "
            '"C:\\dev.duckdb": The process cannot access the file because it is '
            "being used by another process.",
            True,
        ),
        # dbt's own verdict on the project wins over a lock it happens to mention.
        (
            "Compilation Error in model team_activity (models/team_activity.sql)\n"
            "  'conflicting lock' is not a defined macro",
            False,
        ),
    ],
)
def test_a_lock_conflict_is_read_from_dbts_words(message, locked):
    assert dev_target_locked(message) is locked


def test_a_dev_file_another_connection_holds_is_reported_as_locked(project, tmp_path):
    """#1378: a lock dbt cannot take is not a model that does not compile."""

    import duckdb

    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    # Planning opened the engine's own handle; released before another one with
    # DuckDB's default configuration opens the same file in this process.
    engine.close()
    held = duckdb.connect(str(tmp_path / "dev.duckdb"), read_only=True)
    try:
        result = engine.compare(plan_id)
    finally:
        held.close()
    assert result.status == "not_checked"
    assert result.reason_code == "dev_target_locked", result.detail
    assert "engine.close()" in result.detail
    # Fixed text: the warehouse named the path, the executable and the PID.
    assert str(tmp_path) not in result.detail
    assert "PID" not in result.detail
    assert "python" not in result.detail.lower()
    # It says nothing about the model, so apply has no verdict to report.
    stored = engine.require_full_store("reading the plan").load_plan(plan_id)
    assert not stored.comparisons
    # Released, the same plan compares.
    after = engine.compare(plan_id)
    assert after.status == "equivalent", after.detail


def test_a_verified_build_releases_the_dev_file_for_a_second_engine(project):
    """#1378: engine A ran `build --verify`; engine B compares without A closing."""

    first = _engine(project)
    built = first.build(target="dev", verify=True)
    assert built.success, built
    second = _engine(project)
    plan_id = _plan(second, project, ("models/team_activity.sql", _EQUIVALENT))
    result = second.compare(plan_id)
    assert result.status == "equivalent", result.detail
    assert result.reason_code == "equivalent_on_compared_inputs"


def test_an_unknown_macro_is_not_checked(project):
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/team_activity.sql", "select {{ no_such_macro() }} as team_id"),
    )
    result = engine.compare(plan_id)
    assert result.reason_code == "proposed_not_compilable"


def test_a_nondeterministic_model_is_not_checked(project):
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        (
            "models/team_activity.sql",
            _EQUIVALENT + "\nwhere random() > 0",
        ),
    )
    result = engine.compare(plan_id)
    assert result.status == "not_checked"
    assert result.reason_code == "nondeterministic_expression"


def test_an_edit_since_planning_is_not_checked(project):
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    (project / "models" / "team_activity.sql").write_text(
        _ORIGINAL + "\n-- touched\n", encoding="utf-8"
    )
    result = engine.compare(plan_id)
    assert result.reason_code == "plan_stale"
    assert "team_activity" in result.detail


def test_an_applied_plan_is_not_checked(project):
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    engine.apply(plan_id, accept_population_change="applied under test")
    result = engine.compare(plan_id)
    assert result.reason_code == "plan_applied"


def test_an_applied_plan_that_created_a_model_needs_no_model_flag(project):
    """Once applied, the created model exists and would read as a second rewrite."""

    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/int_counts.sql", _INTERMEDIATE),
        ("models/team_activity.sql", _EXTRACTED),
    )
    engine.apply(plan_id, accept_population_change="applied under test")
    result = engine.compare(plan_id)
    assert result.reason_code == "plan_applied"
    assert result.model == ""


def test_a_failed_estimate_while_profiling_carries_no_warehouse_text(monkeypatch):
    from exmergo_dex_core import command_args
    from exmergo_dex_core.config import DexConfig as Config
    from exmergo_dex_core.explore import commands as explore
    from exmergo_dex_core.guards.cost_guard import OverCeilingError
    from exmergo_dex_core.transform import refactor_compare as module
    from exmergo_dex_core.transform.multiset_compare import _NotCheckedError

    class _RefusedError(Exception):
        pass

    class _Adapter:
        def __init__(self, exc):
            self.exc = exc

        def query_estimate(self, sql):
            raise self.exc

    monkeypatch.setattr(command_args, "cost_gate", lambda adapter: object())
    monkeypatch.setattr(explore, "_profile_estimate", lambda *a, **k: (1.0, {}))

    def handshake(adapter):
        return module._profile_handshake(
            adapter, ["t"], "select 1", "select 2", None, Config()
        )

    with pytest.raises(_NotCheckedError) as caught:
        handshake(_Adapter(_RefusedError("the warehouse quoted secret-value")))
    assert caught.value.reason_code == "comparison_unreadable"
    assert caught.value.detail == "_RefusedError"

    with pytest.raises(OverCeilingError):
        handshake(_Adapter(OverCeilingError("over")))


def test_a_parent_nobody_built_is_not_checked(project, tmp_path):
    (tmp_path / "dev.duckdb").unlink()
    import duckdb

    duckdb.connect(str(tmp_path / "dev.duckdb")).close()
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    result = engine.compare(plan_id)
    assert result.status == "not_checked"
    assert result.reason_code == "inputs_unsynchronized", result.detail
    # #1058: name the exact build command with --select, not a bare transform build
    # that agents then rewrite as raw `dbt run`.
    assert "transform build --target dev --select" in result.detail, result.detail
    assert "dbt run" not in result.detail


def test_several_rewritten_models_need_a_choice(project):
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/team_activity.sql", _EQUIVALENT),
        ("models/teams.sql", "select 10 as team_id -- same"),
    )
    with pytest.raises(ValueError, match="--model"):
        engine.compare(plan_id)


def test_comparing_builds_nothing_and_leaves_the_tree_alone(project, tmp_path):
    import duckdb

    before = (project / "models" / "team_activity.sql").read_text(encoding="utf-8")
    engine = _engine(project)
    plan_id = _plan(
        engine,
        project,
        ("models/int_counts.sql", _INTERMEDIATE),
        ("models/team_activity.sql", _EXTRACTED),
    )
    engine.compare(plan_id, model="team_activity")
    assert (project / "models" / "team_activity.sql").read_text("utf-8") == before
    assert not (project / "models" / "int_counts.sql").exists()
    con = duckdb.connect(str(tmp_path / "dev.duckdb"), read_only=True)
    tables = {row[0] for row in con.execute("show tables").fetchall()}
    con.close()
    assert "int_counts" not in tables


def test_the_plan_offers_the_comparison_and_runs_nothing(project):
    engine = _engine(project)
    planned = engine.plan(
        "refactor",
        edits=[
            PlanEdit(
                path="models/team_activity.sql",
                new_content=_EQUIVALENT,
                kind=EditKind.MODEL_SQL,
            )
        ],
    )
    offer = planned.data()["refactor_comparison_offer"]
    assert offer["models"] == ["team_activity"]
    assert offer["command"].startswith(f"transform compare {planned.plan_id}")


def test_a_new_model_gets_no_offer(project):
    engine = _engine(project)
    planned = engine.plan(
        "new",
        edits=[
            PlanEdit(
                path="models/brand_new.sql",
                new_content="select 1 as id",
                kind=EditKind.MODEL_SQL,
            )
        ],
    )
    assert "refactor_comparison_offer" not in planned.data()


def test_the_cli_returns_one_envelope_with_no_rows(project, tmp_path, capsys):
    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\ndbt_target: dev\ndbt_project_dir: {project.name}\n"
        f"path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    capsys.readouterr()
    main(
        [
            "--repo-root",
            str(tmp_path),
            "--path",
            str(tmp_path / "dev.duckdb"),
            "transform",
            "compare",
            plan_id,
        ]
    )
    out = capsys.readouterr().out
    envelope = json.loads(out)
    assert envelope["status"] == "ok", envelope
    assert envelope["data"]["status"] == "equivalent"
    assert "someone" not in out


def test_a_regenerated_feature_compares_the_one_model_it_changes(
    project, tmp_path, capsys
):
    """The issue's repro (#1415): a payload re-sends an unchanged seed and
    unchanged models beside the one model it rewrites. The repeats are skipped,
    so the seed no longer blocks the comparison and the unchanged models are
    offered none."""

    seeds = project / "seeds"
    seeds.mkdir()
    (seeds / "codes.csv").write_text("code,label\n1,one\n", encoding="utf-8")
    _engine(project).build(target="dev")
    (tmp_path / ".dex").mkdir(exist_ok=True)
    (tmp_path / ".dex" / "config.yml").write_text(
        f"connector: duckdb\ndbt_target: dev\ndbt_project_dir: {project.name}\n"
        f"path: {tmp_path / 'dev.duckdb'}\n",
        encoding="utf-8",
    )
    unchanged = ["seeds/codes.csv", "models/teams.sql", "models/event_counts.sql"]
    edits = [
        {
            "path": path,
            "kind": "seed_csv" if path.endswith(".csv") else "model_sql",
            "content": (project / path).read_text(encoding="utf-8"),
        }
        for path in unchanged
    ]
    edits.append(
        {
            "path": "models/team_activity.sql",
            "kind": "model_sql",
            "content": _EQUIVALENT,
        }
    )
    payload = tmp_path / "payload.json"
    payload.write_text(json.dumps({"edits": edits}), encoding="utf-8")

    def run(*argv: str) -> dict:
        capsys.readouterr()
        main(
            [
                "--repo-root",
                str(tmp_path),
                "--path",
                str(tmp_path / "dev.duckdb"),
                *argv,
            ]
        )
        return json.loads(capsys.readouterr().out)

    planned = run("transform", "plan", "regenerate", "--edits-file", str(payload))
    assert planned["status"] == "ok", planned
    assert planned["data"]["paths"] == ["models/team_activity.sql"]
    assert (
        "3 edits match the tree and were skipped: " + ", ".join(unchanged)
        in planned["warnings"]
    )
    offer = planned["data"]["refactor_comparison_offer"]
    assert offer["models"] == ["team_activity"]
    assert [m["model"] for m in offer["per_model"]] == ["team_activity"]

    compared = run("transform", "compare", planned["data"]["plan_id"])
    assert compared["status"] == "ok", compared
    assert compared["data"]["status"] == "equivalent", compared["data"]


def test_an_accepted_type_change_still_compares_its_rows(project):
    engine = _engine(project)
    widened = _ORIGINAL.replace(
        "coalesce(c.event_count, 0) as event_count",
        "cast(coalesce(c.event_count, 0) as bigint) as event_count",
    )
    plan_id = _plan(engine, project, ("models/team_activity.sql", widened))
    assert engine.compare(plan_id).reason_code == "schemas_differ"
    result = engine.compare(plan_id, accepted_type_changes=["event_count"])
    assert result.status == "equivalent", result.detail
    assert [c["left"]["name"] for c in result.schema_diff["accepted_type_changes"]] == [
        "event_count"
    ]


def test_an_accepted_type_change_does_not_hide_a_changed_value(project):
    engine = _engine(project)
    changed = _ORIGINAL.replace(
        "coalesce(c.event_count, 0) as event_count",
        "cast(coalesce(c.event_count, 0) + 1 as bigint) as event_count",
    )
    plan_id = _plan(engine, project, ("models/team_activity.sql", changed))
    result = engine.compare(plan_id, accepted_type_changes=["event_count"])
    assert result.status == "different"
    assert result.reason_code == "rows_differ"


def test_a_type_change_across_families_cannot_be_accepted(project):
    engine = _engine(project)
    changed = _ORIGINAL.replace(
        "coalesce(c.event_count, 0) as event_count",
        "cast(coalesce(c.event_count, 0) as double) as event_count",
    )
    plan_id = _plan(engine, project, ("models/team_activity.sql", changed))
    result = engine.compare(plan_id, accepted_type_changes=["event_count"])
    assert result.status == "not_checked"
    assert result.reason_code == "invalid_type_acceptance"


def _plan_with_macro(engine, path: str, body: str) -> str:
    return engine.plan(
        "macro",
        edits=[
            PlanEdit(
                path=path,
                new_content=body,
                kind=EditKind.MACRO_SQL,
            )
        ],
    ).plan_id


def test_a_macro_edit_that_moves_an_untouched_parent_is_not_checked(project):
    """The parent's dev relation holds the old rows, so #856's unsynchronized case."""

    macros = project / "macros"
    macros.mkdir()
    (macros / "shift.sql").write_text(
        "{% macro shift() %}1{% endmacro %}", encoding="utf-8"
    )
    (project / "models" / "event_counts.sql").write_text(
        "select 10 as team_id, {{ shift() }} as event_count", encoding="utf-8"
    )
    _engine(project).build(target="dev")
    engine = _engine(project)
    plan_id = _plan_with_macro(
        engine, "macros/shift.sql", "{% macro shift() %}2{% endmacro %}"
    )
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "not_checked"
    assert result.reason_code == "inputs_unsynchronized"
    assert "event_counts" in result.detail


def test_a_project_edit_that_moves_an_untouched_parent_is_not_checked(project):
    """A ``dbt_project.yml`` edit is global as a macro edit is: a var it sets
    moves how the parent compiles, so the parent's dev relation holds the old
    rows and the comparison has no synchronized input to read."""

    (project / "models" / "event_counts.sql").write_text(
        "select 10 as team_id, {{ var('shift', 1) }} as event_count",
        encoding="utf-8",
    )
    _engine(project).build(target="dev")
    engine = _engine(project)
    before = (project / "dbt_project.yml").read_text("utf-8")
    plan_id = engine.plan(
        "project",
        edits=[
            PlanEdit(
                path="dbt_project.yml",
                new_content=before + "vars:\n  shift: 2\n",
                kind=EditKind.PROJECT_YML,
            )
        ],
    ).plan_id
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "not_checked"
    assert result.reason_code == "inputs_unsynchronized"
    assert "event_counts" in result.detail


def _through_ancestors_seen(monkeypatch) -> list[bool]:
    """Record the ``through_ancestors`` flag each baseline compile is asked for."""

    from exmergo_dex_core.transform import refactor_compare

    seen: list[bool] = []
    real = refactor_compare._compile_baseline

    def spy(
        engine, stored, project, model, target, connector, through_ancestors=False, **kw
    ):
        seen.append(through_ancestors)
        return real(
            engine, stored, project, model, target, connector, through_ancestors, **kw
        )

    monkeypatch.setattr(refactor_compare, "_compile_baseline", spy)
    return seen


def test_a_profiles_edit_beside_a_model_rewrite_is_compared_through_ancestors(
    project, monkeypatch
):
    """The comparison call site reads the profiles as global (#1614)."""

    engine = _engine(project)
    profiles = (project / "profiles.yml").read_text("utf-8")
    plan_id = engine.plan(
        "refactor",
        edits=[
            PlanEdit(
                path="profiles.yml",
                new_content=profiles + "      threads: 1\n",
                kind=EditKind.PROFILES_YML,
            ),
            PlanEdit(
                path="models/team_activity.sql",
                new_content=_EQUIVALENT,
                kind=EditKind.MODEL_SQL,
            ),
        ],
    ).plan_id
    seen = _through_ancestors_seen(monkeypatch)
    engine.compare(plan_id, model="team_activity")
    assert seen
    assert all(seen)


def test_a_model_only_rewrite_is_not_compared_through_ancestors(project, monkeypatch):
    engine = _engine(project)
    plan_id = _plan(engine, project, ("models/team_activity.sql", _EQUIVALENT))
    seen = _through_ancestors_seen(monkeypatch)
    engine.compare(plan_id, model="team_activity")
    assert seen
    assert not any(seen)


def test_a_macro_edit_that_moves_no_parent_is_compared(project):
    macros = project / "macros"
    macros.mkdir()
    (macros / "unused.sql").write_text(
        "{% macro unused() %}1{% endmacro %}", encoding="utf-8"
    )
    engine = _engine(project)
    plan_id = _plan_with_macro(
        engine, "macros/unused.sql", "{% macro unused() %}2{% endmacro %}"
    )
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "equivalent", result.detail


@pytest.mark.parametrize(
    ("sql", "found"),
    [
        ("select random() as r", "rand"),
        ("select uuid() as r", "uuid"),
        ("select now() as r", "current_timestamp"),
        ("select current_date as r", "current_date"),
        ("select 1 as a from t tablesample (10 percent)", "sample"),
        ("select 1 as a", None),
    ],
)
def test_nondeterminism_is_read_from_the_statement(sql, found):
    result = nondeterministic_expression(sql, "duckdb")
    if found is None:
        assert result is None
    else:
        assert result is not None


def _seeded(project: Path) -> DexEngine:
    """A seed under ``mart_s`` through ``int_s``, built beside the rest (#1429)."""

    (project / "seeds").mkdir()
    (project / "seeds" / "seed_s.csv").write_text("id,v\n1,a\n", encoding="utf-8")
    (project / "models" / "int_s.sql").write_text(
        "select id, v from {{ ref('seed_s') }}", encoding="utf-8"
    )
    (project / "models" / "mart_s.sql").write_text(
        "select id, v from {{ ref('int_s') }}", encoding="utf-8"
    )
    engine = _engine(project)
    engine.build(target="dev")
    return engine


def _plan_with_seed(engine: DexEngine, mart_s: str) -> str:
    """A seed edit beside a comment-only edit to a model apart from it."""

    return engine.plan(
        "refactor",
        edits=[
            PlanEdit(
                path="seeds/seed_s.csv",
                new_content="id,v\n1,b\n",
                kind=EditKind.SEED_CSV,
            ),
            PlanEdit(
                path="models/team_activity.sql",
                new_content="-- renamed\n" + _ORIGINAL,
                kind=EditKind.MODEL_SQL,
            ),
            PlanEdit(
                path="models/mart_s.sql", new_content=mart_s, kind=EditKind.MODEL_SQL
            ),
        ],
    ).plan_id


def test_a_seed_edit_does_not_block_a_model_that_does_not_read_it(project):
    """The refusal follows the model's own inputs, not the whole plan (#1429)."""

    engine = _seeded(project)
    plan_id = _plan_with_seed(engine, "select id, v from {{ ref('int_s') }}\n")
    result = engine.compare(plan_id, model="team_activity")
    assert result.status == "equivalent", result.detail
    assert any("event_counts" in name for name in result.input_scope)


def test_a_seed_edit_blocks_a_model_below_it_and_names_the_seed(project):
    engine = _seeded(project)
    plan_id = _plan_with_seed(engine, "select id, v from {{ ref('int_s') }}\n")
    result = engine.compare(plan_id, model="mart_s")
    assert result.status == "not_checked"
    assert result.reason_code == "inputs_unsynchronized"
    assert "seeds/seed_s.csv" in result.detail
    assert "mart_s" in result.detail
    assert "on its own" in result.detail


def test_a_proposal_that_stops_reading_the_seed_is_compared(project):
    """The baseline reads the rows dev holds, which are the pre-plan rows, so
    only a proposal that reads the changed seed is refused (#1429)."""

    engine = _seeded(project)
    plan_id = _plan_with_seed(engine, "select 1 as id, 'a' as v\n")
    result = engine.compare(plan_id, model="mart_s")
    assert result.status != "not_checked", result.detail


def test_a_packages_seed_at_a_project_path_is_not_the_projects():
    """A package records paths relative to itself, so its seeds/x.csv is not the
    project's (#1429); the walk still goes through package nodes."""

    def seed(package: str) -> dict:
        return {"package_name": package, "original_file_path": "seeds/codes.csv"}

    manifest = {
        "metadata": {"project_name": "p"},
        "nodes": {
            "seed.pkg.codes": seed("pkg"),
            "model.pkg.stg": {
                "package_name": "pkg",
                "depends_on": {"nodes": ["seed.p.codes"]},
            },
            "seed.p.codes": seed("p"),
        },
    }
    assert _upstream_seeds(manifest, {"depends_on": {"nodes": ["seed.pkg.codes"]}}) == (
        frozenset()
    )
    assert _upstream_seeds(manifest, {"depends_on": {"nodes": ["model.pkg.stg"]}}) == (
        frozenset({"seeds/codes.csv"})
    )
    # A manifest that names no project keeps every seed, so it refuses rather
    # than compares against stale rows.
    del manifest["metadata"]
    assert _upstream_seeds(manifest, {"depends_on": {"nodes": ["seed.pkg.codes"]}}) == (
        frozenset({"seeds/codes.csv"})
    )
