"""The commit and configuration a baseline was taken at (#2050).

Real ``git`` repositories throughout: what counts as an uncommitted change is ``git``'s
answer over the files a baseline hashes, and a stub would only repeat our reading of it.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
from pydantic import BaseModel

from exmergo_dex_core import config as config_mod
from exmergo_dex_core.config import DexConfig, load_config
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.maintain import provenance
from exmergo_dex_core.maintain.commit_history import git_env
from exmergo_dex_core.maintain.provenance import (
    ConfigurationStamp,
    Revision,
    compare_configuration,
    compare_revision,
    configuration_stamp,
    read_revision,
)
from exmergo_dex_core.storage import FilesystemStore

pytestmark = pytest.mark.skipif(shutil.which("git") is None, reason="needs git")

MODEL = "models/staging/stg_orders.sql"


def git(root: Path, *args: str) -> str:
    return subprocess.run(  # noqa: S603
        [  # noqa: S607
            "git",
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@example.com",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=True,
        env=git_env(),  # a GIT_DIR the test run inherits must never be written to
    ).stdout.strip()


def commit_all(root: Path, message: str = "work") -> str:
    git(root, "add", "-A")
    git(root, "commit", "-qm", message)
    return git(root, "rev-parse", "HEAD")


def project(root: Path) -> Path:
    """A small dbt project with one model, and no repository yet."""

    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: shop\nprofile: shop\n")
    (root / "models" / "a.sql").write_text("select 1 as id\n")
    (root / "models" / "b.sql").write_text("select 2 as id\n")
    return root


def committed(root: Path) -> Path:
    project(root)
    git(root, "init", "-q")
    commit_all(root)
    return root


def engine(root: Path | None, config: DexConfig | None = None, **kwargs) -> DexEngine:
    return DexEngine(config=config or DexConfig(), repo_root=root, **kwargs)


def uncommitted(root: Path, config: DexConfig | None = None) -> list[str]:
    revision = read_revision(engine(root, config))
    assert revision.reason is None, revision
    assert revision.uncommitted_changes is bool(revision.uncommitted_files)
    assert revision.uncommitted_file_count == len(revision.uncommitted_files)
    return revision.uncommitted_files


# --- the acceptance points, through the CLI -------------------------------------


@pytest.fixture
def repo(maintain_repo):
    root = maintain_repo.root
    (root / ".gitignore").write_text(".dex/\n*.duckdb\n", encoding="utf-8")
    git(root, "init", "-q")
    maintain_repo.commit = commit_all(root)
    return maintain_repo


def test_a_baseline_reports_the_commit_it_was_taken_at(repo):
    baseline = repo.snapshot()["data"]["baseline"]
    assert baseline["revision"] == {
        "commit": repo.commit,
        "uncommitted_changes": False,
        "uncommitted_file_count": 0,
        "uncommitted_files": [],
        "reason": None,
    }
    assert baseline["configuration"]["digest"].startswith("sha256:")

    rc, checked = repo.dex("maintain", "check")
    assert rc == 0
    held = checked["data"]["baseline"]
    assert held["revision"]["commit"] == repo.commit
    assert held["revision"]["status"] == held["configuration"]["status"] == "same"
    assert held["configuration"]["digest"] == baseline["configuration"]["digest"]


def test_a_baseline_over_uncommitted_changes_says_so(repo):
    model = repo.root / MODEL
    model.write_text(model.read_text() + "-- edited\n")
    revision = repo.snapshot()["data"]["baseline"]["revision"]
    assert revision["commit"] == repo.commit
    assert revision["uncommitted_changes"] is True
    assert revision["uncommitted_files"] == [MODEL]

    # The same commit, and yet not known to be the same project.
    _, checked = repo.dex("maintain", "schema")
    held = checked["data"]["baseline"]["revision"]
    assert (held["status"], held["status_reason"]) == (
        "unchecked",
        "uncommitted_changes",
    )


def test_another_commit_is_reported_and_never_warned_about(repo):
    """Committing the baseline itself moves HEAD, so a warning would never stop."""

    repo.snapshot()
    (repo.root / "README.md").write_text("notes\n")
    later = commit_all(repo.root)
    _, checked = repo.dex("maintain", "check")
    held = checked["data"]["baseline"]["revision"]
    assert (held["status"], held["commit"]) == ("different", repo.commit)
    assert held["current"]["commit"] == later
    assert not [w for w in checked["warnings"] if "commit" in w or "revision" in w]


def test_a_comment_keeps_the_digest_and_a_setting_changes_it(repo):
    repo.snapshot()
    path = repo.root / ".dex" / "config.yml"
    path.write_text("# a comment\n" + path.read_text())
    _, checked = repo.dex("maintain", "schema")
    assert checked["data"]["baseline"]["configuration"]["status"] == "same"

    path.write_text(path.read_text() + "maintain:\n  grain_min_rows: 7\n")
    _, checked = repo.dex("maintain", "schema")
    held = checked["data"]["baseline"]["configuration"]
    assert (held["status"], held["differs"]) == ("different", ["warehouse"])
    assert held["digest"] != held["current"]["digest"]
    assert [w for w in checked["warnings"] if "another configuration" in w]


@pytest.mark.parametrize("axis", ["check", "schema", "volume", "grain", "semantic"])
def test_an_older_baseline_reads_as_not_recorded(repo, axis):
    repo.snapshot()
    path = repo.root / ".dex" / "snapshot.json"
    stored = json.loads(path.read_text())
    del stored["revision"], stored["configuration"]
    path.write_text(json.dumps(stored))

    rc, checked = repo.dex("maintain", axis)
    assert rc == 0, checked
    held = checked["data"]["baseline"]
    for block, value in (("revision", "commit"), ("configuration", "digest")):
        assert held[block]["status"] == held[block]["reason"] == "not_recorded"
        assert held[block][value] is None
        assert held[block]["current"][value]
    assert not [w for w in checked["warnings"] if "another configuration" in w]


def test_python_and_the_cli_return_the_same_block(repo):
    cli = repo.snapshot()["data"]["baseline"]
    _, checked = repo.dex("maintain", "volume")
    with DexEngine.from_repo(repo.root) as api:
        drift = api.volume_drift().data()["baseline"]
        pinned = api.snapshot().data()["baseline"]
    for block in ("revision", "configuration"):
        assert pinned[block] == cli[block]
        assert drift[block] == checked["data"]["baseline"][block]


def test_project_only_carries_the_warehouse_part_and_renews_the_rest(repo):
    repo.snapshot()
    store = FilesystemStore(repo.root)
    before = store.load_snapshot()
    path = repo.root / ".dex" / "config.yml"
    path.write_text(
        path.read_text() + "maintain:\n  grain_min_rows: 7\ndbt_project_dir: .\n"
    )
    (repo.root / "README.md").write_text("notes\n")
    later = commit_all(repo.root)

    rc, _ = repo.dex("maintain", "snapshot", "--project-only")
    assert rc == 0
    after = store.load_snapshot()
    assert after.revision.commit == later
    assert after.configuration.warehouse == before.configuration.warehouse
    assert after.configuration.project != before.configuration.project
    _, checked = repo.dex("maintain", "schema")
    # What the carried warehouse side was read under still differs.
    assert checked["data"]["baseline"]["configuration"]["differs"] == ["warehouse"]


def test_project_only_over_an_older_baseline_does_not_claim_its_warehouse(repo):
    repo.snapshot()
    path = repo.root / ".dex" / "snapshot.json"
    stored = json.loads(path.read_text())
    del stored["revision"], stored["configuration"]
    path.write_text(json.dumps(stored))

    _, pinned = repo.dex("maintain", "snapshot", "--project-only")
    assert pinned["data"]["baseline"]["revision"]["commit"] == repo.commit
    assert pinned["data"]["baseline"]["configuration"] == {
        "digest": None,
        "reason": "carried_part_not_recorded",
    }
    _, checked = repo.dex("maintain", "schema")
    held = checked["data"]["baseline"]["configuration"]
    assert (held["status"], held["status_reason"]) == (
        "unchecked",
        "carried_part_not_recorded",
    )


def _advance_one(repo, code: str) -> dict:
    """Accept the one finding of ``code``, and the baseline a check then reports."""

    rc, checked = repo.dex("maintain", "check")
    assert rc == 0, checked
    [finding] = [f for f in checked["data"]["findings"] if f["code"] == code]
    rc, advanced = repo.dex("maintain", "snapshot", "--finding", finding["finding_id"])
    assert rc == 0, advanced
    rc, checked = repo.dex("maintain", "check")
    assert rc == 0, checked
    return checked["data"]["baseline"]


def test_advancing_a_table_keeps_what_the_project_was_taken_at(repo):
    taken = repo.snapshot()["data"]["baseline"]
    repo.sql("ALTER TABLE customers ADD COLUMN note VARCHAR")
    held = _advance_one(repo, "column_added")
    assert held["revision"]["commit"] == repo.commit
    assert held["revision"]["status"] == held["configuration"]["status"] == "same"
    assert held["configuration"]["digest"] == taken["configuration"]["digest"]


def test_advancing_a_model_no_longer_vouches_for_one_commit(repo):
    repo.snapshot()
    model = repo.root / MODEL
    before = model.read_text()
    model.write_text(before + "-- edited\n")
    held = _advance_one(repo, "model_changed")["revision"]
    assert held["commit"] == repo.commit
    assert held["uncommitted_changes"] is None
    assert (held["status"], held["reason"]) == ("unchecked", "partly_advanced")

    # Back at the commit the rest was taken at, with nothing uncommitted: the
    # baseline holds the edited model, so this must not read as the same project.
    model.write_text(before)
    rc, checked = repo.dex("maintain", "check")
    assert rc == 0, checked
    held = checked["data"]["baseline"]["revision"]
    assert held["current"]["uncommitted_changes"] is False
    assert (held["status"], held["status_reason"]) == ("unchecked", "partly_advanced")


def test_outside_a_repository_the_commit_is_null_with_a_reason(maintain_repo):
    revision = maintain_repo.snapshot()["data"]["baseline"]["revision"]
    assert revision["commit"] is revision["uncommitted_changes"] is None
    assert revision["reason"] == "not_a_repository"
    _, checked = maintain_repo.dex("maintain", "schema")
    held = checked["data"]["baseline"]["revision"]
    assert (held["status"], held["status_reason"]) == ("unchecked", "not_a_repository")


# --- what counts as an uncommitted change ---------------------------------------


def test_every_way_a_project_file_can_be_uncommitted(tmp_path):
    root = committed(tmp_path / "r")
    assert uncommitted(root) == []

    (root / "models" / "a.sql").write_text("select 3 as id\n")
    assert uncommitted(root) == ["models/a.sql"]
    git(root, "add", "-A")  # staged is not committed
    assert uncommitted(root) == ["models/a.sql"]
    commit_all(root)

    (root / "models" / "b.sql").unlink()
    assert uncommitted(root) == ["models/b.sql"]
    commit_all(root)

    (root / "models" / "new é.sql").write_text("select 1\n")
    assert uncommitted(root) == ["models/new é.sql"]
    commit_all(root)

    # Ignored by git, and hashed into the baseline all the same.
    (root / ".gitignore").write_text("scratch.sql\n")
    (root / "models" / "scratch.sql").write_text("select 1\n")
    assert uncommitted(root) == ["models/scratch.sql"]


def test_a_removed_index_entry_counts_while_the_file_is_still_there(tmp_path):
    root = committed(tmp_path / "r")
    git(root, "rm", "-q", "--cached", "models/a.sql")
    assert uncommitted(root) == ["models/a.sql"]


def test_files_a_baseline_does_not_hash_never_count(tmp_path):
    root = committed(tmp_path / "r")
    for path in (
        "README.md",
        "warehouse.duckdb",
        "profiles.yml",
        "models/notes.txt",
        "target/manifest.json",
        "target/run/models/a.sql",
        ".dex/config.yml",
    ):
        (root / path).parent.mkdir(parents=True, exist_ok=True)
        (root / path).write_text("x\n")
    assert uncommitted(root) == []


def test_configured_folders_are_followed(tmp_path):
    root = committed(tmp_path / "r")
    (root / "dbt_project.yml").write_text(
        "name: shop\nprofile: shop\nmodel-paths: [sql]\n"
    )
    (root / "sql").mkdir()
    (root / "sql" / "c.sql").write_text("select 1\n")
    (root / "models" / "a.sql").write_text("no longer a model\n")
    assert uncommitted(root) == ["dbt_project.yml", "sql/c.sql"]


def test_the_list_is_capped_and_the_count_is_not(tmp_path):
    root = committed(tmp_path / "r")
    for n in range(30):
        (root / "models" / f"m{n:02d}.sql").write_text("select 1\n")
    revision = read_revision(engine(root))
    assert revision.uncommitted_file_count == 30
    assert len(revision.uncommitted_files) == provenance.MAX_FILES


def test_a_project_in_a_subfolder_is_named_from_the_repository_root(tmp_path):
    root = tmp_path / "r"
    project(root / "analytics")
    git(root, "init", "-q")
    commit = commit_all(root)
    (root / "analytics" / "models" / "a.sql").write_text("select 9\n")
    (root / "analytics" / "models" / "b.sql").unlink()
    (root / "other.sql").write_text("select 9\n")
    revision = read_revision(engine(root))
    assert revision.commit == commit
    assert revision.uncommitted_files == [
        "analytics/models/a.sql",
        "analytics/models/b.sql",
    ]


def test_a_project_the_outer_repository_ignores_is_uncommitted(tmp_path):
    """Its commit holds none of the project, so a clean answer would be false."""

    outer = tmp_path / "outer"
    outer.mkdir()
    (outer / ".gitignore").write_text("scratch/\n")
    git(outer, "init", "-q")
    commit_all(outer)
    root = project(outer / "scratch" / "shop")
    assert uncommitted(root) == ["dbt_project.yml", "models/a.sql", "models/b.sql"]


def test_semantic_and_orchestration_files_count(tmp_path):
    root = tmp_path / "r"
    (root / "semantic").mkdir(parents=True)
    (root / "orchestration" / "defs").mkdir(parents=True)
    (root / "semantic" / "layer.yml").write_text("a: 1\n")
    (root / "semantic" / "other.yml").write_text("a: 1\n")
    (root / "orchestration" / "defs" / "defs.yaml").write_text("type: x\n")
    (root / "orchestration" / "dex_schedule.yml").write_text("version: 1\n")
    (root / "orchestration" / "code.py").write_text("x = 1\n")
    git(root, "init", "-q")
    commit_all(root)
    config = DexConfig.model_validate(
        {
            "semantic": {"vendor": "cube", "cube": {"files": ["semantic/layer.yml"]}},
            "orchestration": {"vendor": "dagster"},
        }
    )
    assert uncommitted(root, config) == []
    for path in ("semantic/layer.yml", "semantic/other.yml", "orchestration/code.py"):
        (root / path).write_text("changed: 1\n")
    (root / "orchestration" / "dex_schedule.yml").write_text("version: 2\n")
    (root / "orchestration" / "defs" / "defs.yaml").unlink()
    assert uncommitted(root, config) == [
        "orchestration/defs/defs.yaml",
        "orchestration/dex_schedule.yml",
        "semantic/layer.yml",
    ]


# --- where it cannot be read ----------------------------------------------------


def test_every_unreadable_revision_names_its_reason(tmp_path, monkeypatch):
    assert read_revision(engine(None)) == Revision(reason="no_repo_root")

    bare = project(tmp_path / "bare")
    assert read_revision(engine(bare)) == Revision(reason="not_a_repository")

    git(bare, "init", "-q")
    unborn = read_revision(engine(bare))
    assert (unborn.commit, unborn.reason) == (None, "no_commit")
    assert unborn.uncommitted_file_count == 3

    empty = tmp_path / "empty"
    empty.mkdir()
    git(empty, "init", "-q")
    (empty / "README.md").write_text("x\n")
    commit = commit_all(empty)
    assert read_revision(engine(empty)) == Revision(commit=commit, reason="no_project")

    monkeypatch.setenv("PATH", str(tmp_path / "nowhere"))
    assert read_revision(engine(bare)) == Revision(reason="git_unavailable")


def test_a_repository_named_in_the_environment_is_not_the_one_read(
    tmp_path, monkeypatch
):
    root = committed(tmp_path / "r")
    commit = git(root, "rev-parse", "HEAD")
    other = committed(tmp_path / "other")
    (other / "models" / "a.sql").write_text("select 5\n")
    commit_all(other)
    monkeypatch.setenv("GIT_DIR", str(other / ".git"))
    monkeypatch.setenv("GIT_WORK_TREE", str(other))
    assert read_revision(engine(root)).commit == commit


def test_reading_the_revision_writes_nothing(tmp_path):
    root = committed(tmp_path / "r")
    index = root / ".git" / "index"
    # A stale stat is what git would refresh. Set well in the past: a plain touch can
    # land in the second git already recorded, where it sees nothing to do.
    os.utime(root / "models" / "a.sql", (1_600_000_000, 1_600_000_000))
    before = index.read_bytes()
    assert uncommitted(root) == []
    assert index.read_bytes() == before


# --- the comparison -------------------------------------------------------------


def test_revisions_compare_as_same_only_when_both_are_known_and_clean():
    clean = Revision(commit="a" * 40, uncommitted_changes=False)
    other = Revision(commit="b" * 40, uncommitted_changes=False)
    dirty = Revision(commit="a" * 40, uncommitted_changes=True)
    unknown = Revision(commit="a" * 40, reason="no_project")
    gone = Revision(reason="not_a_repository")

    def status(taken, current):
        compared = compare_revision(taken, current)
        return compared["status"], compared["status_reason"]

    assert status(clean, clean) == ("same", None)
    assert status(clean, other) == ("different", None)
    assert status(clean, dirty) == ("unchecked", "uncommitted_changes")
    assert status(dirty, clean) == ("unchecked", "uncommitted_changes")
    assert status(clean, unknown) == ("unchecked", "no_project")
    assert status(clean, gone) == ("unchecked", "not_a_repository")
    assert status(gone, gone) == ("unchecked", "not_a_repository")
    assert status(None, clean) == ("not_recorded", None)


def test_a_digest_of_another_rule_version_is_not_compared():
    now = ConfigurationStamp.of("w", "p")
    older = now.model_copy(update={"version": 0, "warehouse": "other"})
    compared = compare_configuration(older, now)
    assert (compared["status"], compared["status_reason"]) == (
        "unchecked",
        "other_digest_version",
    )
    assert compared["differs"] == []
    assert now.carrying(older).digest is None


# --- the digest -----------------------------------------------------------------

#: A target per connector, and its allowlist setting.
ALLOWLISTS = {
    "bigquery": ({"project": "p"}, "datasets"),
    "snowflake": ({"account": "a"}, "databases"),
    "databricks": ({"host": "h"}, "catalogs"),
    "postgres": ({"host": "h"}, "schemas"),
    "redshift": ({"host": "h"}, "schemas"),
    "clickhouse": ({"host": "h"}, "databases"),
    "trino": ({"host": "h"}, "catalogs"),
    "motherduck": ({"database": "d"}, "schemas"),
}


def digest(config: dict, root: Path | None = None, **kwargs) -> str:
    built = engine(root, DexConfig.model_validate(config), **kwargs)
    return configuration_stamp(built).digest


@pytest.mark.parametrize("connector", ALLOWLISTS)
def test_the_source_allowlist_decides_the_digest(connector):
    target, field = ALLOWLISTS[connector]

    def of(entries, **kwargs):
        return digest(
            {"connector": connector, connector: {**target, field: entries}}, **kwargs
        )

    both = of(["raw", "ops"])
    assert both != of(["raw"])
    assert both != of([])
    # The same tables are read whatever the order, or a repeat.
    assert both == of(["ops", "raw", "raw"])
    # `--scope` is the allowlist in force for one command.
    assert of(["raw", "ops"], scopes=["raw"]) == of(["raw"])


def test_the_older_bigquery_flags_are_in_force_too():
    config = {"connector": "bigquery", "bigquery": {"project": "p", "datasets": ["a"]}}
    other = {"connector": "bigquery", "bigquery": {"project": "q", "datasets": ["b"]}}
    assert digest(config, project="q", datasets=["b"]) == digest(other)


def test_settings_that_change_nothing_a_check_reads_keep_the_digest():
    plain = digest({"connector": "duckdb", "duckdb": {"path": "a.duckdb"}})
    assert plain == digest(
        {
            "connector": "duckdb",
            "duckdb": {"path": "a.duckdb", "dev": "dev"},
            "budget": {"ceiling": 5},
            "query": {"max_rows": 9},
            "profile_top_n": 3,
            "pii_overrides": [{"column": "a.b.c", "reason": "public"}],
            # The orchestration defaults decide nothing while it is off.
            "orchestration": {"deadline_lead": "3h"},
            # Nor does a connector that is not the active one.
            "postgres": {"host": "h", "schemas": ["x"]},
        }
    )


def test_a_yaml_comment_and_key_order_keep_the_digest(tmp_path):
    def written(name: str, text: str) -> str:
        root = tmp_path / name
        (root / ".dex").mkdir(parents=True)
        (root / ".dex" / "config.yml").write_text(text)
        return configuration_stamp(engine(root, load_config(root))).digest

    first = written(
        "a", "connector: postgres\npostgres:\n  host: h\n  schemas: [raw]\n"
    )
    second = written(
        "b",
        "# reviewed\npostgres:\n  schemas: [raw] # sources\n  host: h\n"
        "connector: postgres\n",
    )
    assert first == second


def test_two_checkouts_of_one_repository_agree_on_the_digest(tmp_path):
    one, two = tmp_path / "one", tmp_path / "two"
    one.mkdir()
    two.mkdir()

    def of(root: Path, committed: str, **kwargs) -> str:
        return digest({"duckdb": {"path": committed}}, root, **kwargs)

    relative = of(one, "data/w.duckdb")
    assert relative == of(two, "data/w.duckdb")
    assert relative == of(two, str(two / "data" / "w.duckdb"))
    assert relative == of(one, "x.duckdb", path=str(one / "data" / "w.duckdb"))
    assert relative != of(one, str(two / "data" / "w.duckdb"))


def test_the_orchestrators_pool_never_reaches_the_digest():
    """Capping how many dbt runs go at once changes nothing a baseline read, so
    it never reads as a baseline taken under another configuration. The pair:
    a setting the schedule is derived from does."""

    def of(**orchestration) -> str:
        return digest(
            {
                "connector": "snowflake",
                "orchestration": {"vendor": "dagster", **orchestration},
            }
        )

    assert of(pool={"name": "dex/warehouse", "limit": 4}) == of()
    assert of(deadline_lead="5h") != of()


def test_a_password_in_a_host_never_reaches_the_digest():
    def of(host: str) -> str:
        return digest({"connector": "postgres", "postgres": {"host": host}})

    assert of("user:secret@h") == of("h")


#: Settings left out of the digest on purpose. A new setting fails the test below
#: until it is covered in `maintain/provenance.py` (raising its version) or listed here.
LEFT_OUT = {
    "budget",  # what a command may spend
    "cache",  # where the baseline is kept
    "cluster",  # `explore cluster` only
    "conventions",  # `transform` only
    "declarations",  # which tests are rendered
    "dbt_target",  # where dbt builds, and `maintain verify`
    "dbt_prod_target",
    "entity_affixes",  # how the map infers a join, which the baseline then holds
    "guards",
    "monitors",
    "pii_overrides",  # what a result may show
    "blob_overrides",
    "query",  # limits on `explore query`, and timeouts
    "ranking_hints",  # the order the map profiles in
    "transform",
    "auto_profile",
}
TARGET_LEFT_OUT = {
    # Where dbt builds, never what a drift command reads.
    *("dev", "dev_dataset", "dev_database", "dev_schema", "dev_catalog", "prod"),
    # Compute, price and how the connection is made.
    *("warehouse", "instance", "cooldown_seconds", "memory_limit", "threads"),
    *("credit_price_usd", "dbu_price_usd", "rpu_price_usd", "compute_unit_price_usd"),
    *("suspend_after_command", "deployment", "secure", "http_scheme", "user"),
    "max_full_profile_bytes",
}


def fields(model: type[BaseModel]) -> set[str]:
    return set(model.model_fields)


def test_every_setting_is_covered_or_left_out_on_purpose():
    connectors = set(provenance.TARGET_SETTINGS)
    top = {n for n in fields(DexConfig) if not n.startswith("profile_")}
    assert top - LEFT_OUT - connectors == {
        "connector",
        "project",
        "dbt_project_dir",
        "semantic",
        "orchestration",
        "maintain",
    }
    # Which findings are accepted decides what is reported, never what is read.
    acknowledged = {"acknowledged_findings", "acknowledged_tolerance"}
    assert fields(config_mod.MaintainConfig) - acknowledged == {"grain_min_rows"}
    assert fields(config_mod.ProjectConfig) == {"format", "options"}

    for connector, covered in provenance.TARGET_SETTINGS.items():
        target = DexConfig.model_fields[connector].annotation.__args__[0]
        assert fields(target) - TARGET_LEFT_OUT == set(covered), connector

    # `backend`, `deployment` and the hosted coordinates choose where `explore
    # semantic` reads; `maintain` reads the committed files.
    hosted = {"backend", "deployment", "host", "environment_id"}
    semantic = config_mod.SemanticConfig
    assert fields(semantic) - hosted - {"vendor"} == set(provenance.SEMANTIC_SETTINGS)
    assert set(config_mod.SEMANTIC_SOURCE_FACTORIES) == set(
        provenance.SEMANTIC_SETTINGS
    )
    for vendor, covered in provenance.SEMANTIC_SETTINGS.items():
        section = type(getattr(semantic(), vendor))
        assert fields(section) - {"url"} == set(covered), vendor

    # `pool` is how many dbt runs may go at once: no schedule is derived from it
    # and no run history is read with it.
    assert fields(config_mod.OrchestrationConfig) - {"pool"} == {
        *provenance.ORCHESTRATION_SETTINGS,
        "instance",
    }
    assert fields(config_mod.OrchestrationInstance) == {"url", "token_env"}


def test_another_project_format_is_judged_by_the_layer_it_was_read_through(tmp_path):
    """Its files are known only to the layer it names, which a command that reads none
    does not load for this."""

    from exmergo_dex_core.maintain.snapshot import TransformLayer

    class Other:
        name = "other"

    root = committed(tmp_path / "r")
    built = engine(root, project_format=Other())
    assert read_revision(built).reason == "project_files_not_read"
    assert read_revision(built).commit
    layer = TransformLayer(files={"models/a.sql": "x"})
    assert read_revision(built, layer).uncommitted_changes is False
    (root / "models" / "a.sql").write_text("select 4\n")
    (root / "models" / "b.sql").write_text("select 4\n")
    assert read_revision(built, layer).uncommitted_files == ["models/a.sql"]


def test_a_configured_folder_beside_the_project_counts(tmp_path):
    root = tmp_path / "r"
    project(root / "analytics")
    (root / "analytics" / "dbt_project.yml").write_text(
        "name: shop\nprofile: shop\nmacro-paths: [../macros]\n"
    )
    (root / "macros").mkdir()
    (root / "macros" / "m.sql").write_text("one\n")
    git(root, "init", "-q")
    commit_all(root)
    assert uncommitted(root) == []
    (root / "macros" / "m.sql").write_text("two\n")
    assert uncommitted(root) == ["macros/m.sql"]
    (root / "macros" / "m.sql").unlink()
    assert uncommitted(root) == ["macros/m.sql"]


def test_a_project_in_a_repository_of_its_own_is_not_vouched_for_by_one_commit(
    tmp_path,
):
    root = tmp_path / "r"
    inner = committed(root / "analytics")
    (root / "cube.yml").write_text("cubes: []\n")
    git(root, "init", "-q")
    git(root, "add", "cube.yml")
    git(root, "commit", "-qm", "outer")
    config = DexConfig.model_validate(
        {"semantic": {"vendor": "cube", "cube": {"files": ["cube.yml"]}}}
    )
    revision = read_revision(engine(root, config))
    assert revision.commit == git(inner, "rev-parse", "HEAD")
    assert revision.reason == "several_repositories"
    assert compare_revision(revision, revision)["status"] == "unchecked"


def test_a_folder_that_cannot_be_searched_is_a_reason_not_a_crash(
    tmp_path, monkeypatch
):
    root = committed(tmp_path / "r")

    def refused(*_args):
        raise PermissionError("no")

    monkeypatch.setattr(provenance, "_project_files", refused)
    assert read_revision(engine(root)) == Revision(reason="project_files_unreadable")


def test_a_commit_checked_out_while_the_project_was_read_is_not_recorded(
    repo, monkeypatch
):
    from exmergo_dex_core.maintain import commands

    real = commands._read_layers

    def moving(*args, **kwargs):
        layers = real(*args, **kwargs)
        (repo.root / "README.md").write_text("moved\n")
        commit_all(repo.root)
        return layers

    monkeypatch.setattr(commands, "_read_layers", moving)
    revision = repo.snapshot()["data"]["baseline"]["revision"]
    assert (revision["commit"], revision["reason"]) == (None, "commit_changed")


def test_the_allowlist_decides_the_digest_of_a_mirror_served_read(tmp_path):
    """The mirror is one file whatever was copied into it."""

    def served(schemas: list[str]) -> str:
        built = engine(
            tmp_path,
            DexConfig.model_validate(
                {
                    "connector": "motherduck",
                    "motherduck": {
                        "database": "d",
                        "schemas": schemas,
                        "read_from": "mirror",
                    },
                }
            ),
        )
        built.serve_from_mirror(required=False)
        assert built.config.connector == "duckdb"
        return configuration_stamp(built).digest

    assert served(["raw", "ops"]) == served(["ops", "raw"])
    assert served(["raw", "ops"]) != served(["raw"])
