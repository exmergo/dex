"""The `orchestration:` block of `.dex/config.yml`: where a project's
orchestration lives and the defaults a schedule is derived with.

Each guarantee is held as a pair: a case built to break it, which is refused,
and a case built to hold it, which loads. Refusals of `token_env` are checked
for the value too, because the one thing worse than refusing a token committed
to the file is repeating it.
"""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from exmergo_dex_core.cli import main
from exmergo_dex_core.config import (
    DEADLINE_LEAD_LIMIT_SECONDS,
    ORCHESTRATION_VENDORS,
    DexConfig,
    OrchestrationConfig,
)
from exmergo_dex_core.config_document import ConfigDocument, parse_value
from exmergo_dex_core.cron import valid_cron
from exmergo_dex_core.envelope import redact
from exmergo_dex_core.errors import RequestError

SKILLS = Path(__file__).resolve().parents[3] / "skills"

CONFIG = """\
# dex settings. Comments carry the reasoning.
connector: duckdb

# Dagster runs production; dex only authors it.
orchestration:
  vendor: dagster  # the one orchestrator
  default_schedule:
    cron: "0 6 * * *"   # after the loaders land
    tz: Europe/Rome
"""

#: Token shapes a person might paste where a variable's name belongs: a
#: Dagster+ user token, an AWS access key id, a hex secret, a bearer header.
TOKENS = [
    "user:0f3b9c2d4e5f60718293a4b5c6d7e8f9",
    "AKIAIOSFODNN7EXAMPLE",
    "0f3b9c2d4e5f60718293a4b5c6d7e8f9",
    "Bearer abc.def.ghi",
    "DAGSTER_9F3B9C2D4E5F60718293",
]


def _repo(root: Path, text: str = CONFIG) -> Path:
    (root / ".dex").mkdir(parents=True, exist_ok=True)
    path = root / ".dex" / "config.yml"
    path.write_text(text, encoding="utf-8")
    return path


def _run(capsys, root: Path, *argv: str) -> tuple[int, dict, str]:
    rc = main(["--repo-root", str(root), *argv])
    out = capsys.readouterr().out
    return rc, json.loads(out), out


def _orchestration(block: dict) -> OrchestrationConfig:
    return DexConfig.model_validate({"orchestration": block}).orchestration


def _refusal(block: dict) -> str:
    with pytest.raises(ValidationError) as caught:
        _orchestration(block)
    return str(caught.value)


# --- defaults -----------------------------------------------------------------


def test_with_no_block_orchestration_is_off_and_every_default_is_the_issues():
    orchestration = DexConfig().orchestration
    assert orchestration.enabled is False
    assert orchestration.model_dump() == {
        "vendor": None,
        "path": "orchestration",
        "default_schedule": {"cron": "0 5 * * *", "tz": "UTC"},
        "deadline_lead": "2h",
        "lag_margin": "2h",
        "scheduled_checks_cron": "0 3 * * *",
        "instance": {"url": None, "token_env": None},
        "observation": {"enabled": True, "minimum_interval": "15m"},
        "pool": {"name": None, "limit": None},
        "source_keys": {},
    }
    assert orchestration.deadline_lead_seconds == 7200
    assert orchestration.lag_margin_seconds == 7200
    assert orchestration.observation.minimum_interval_seconds == 900


@pytest.mark.parametrize("written", ["dagster", "Dagster", " dagster "])
def test_dagster_turns_orchestration_on_however_it_is_cased(written):
    orchestration = _orchestration({"vendor": written})
    assert (orchestration.vendor, orchestration.enabled) == ("dagster", True)


@pytest.mark.parametrize("written", ["airflow", "dagsterx", "", 3])
def test_an_orchestrator_dex_does_not_drive_is_refused(written):
    assert "orchestration.vendor must be one of dagster" in _refusal(
        {"vendor": written}
    )


# --- cron ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("written", "stored"),
    [
        ("0 5 * * *", "0 5 * * *"),
        ("*/15 9-17 * * 1-5", "*/15 9-17 * * 1-5"),
        ("0 0 1 JAN *", "0 0 1 JAN *"),
        ("30 23 * * sun,sat", "30 23 * * sun,sat"),
        ("0-59/10 * 1,15 * 7", "0-59/10 * 1,15 * 7"),
        ("0 0 5 * *", "0 0 5 * *"),
        ("0 0 5-6 * *", "0 0 5-6 * *"),
        ("0 0 * * 1-5", "0 0 * * 1-5"),
        ("  0   5 * *   *  ", "0 5 * * *"),
    ],
)
def test_a_five_field_cron_is_kept_with_single_spaces(written, stored):
    assert valid_cron("orchestration.scheduled_checks_cron", written) == stored


@pytest.mark.parametrize(
    ("written", "says"),
    [
        ("0 5 * *", "has 4 fields"),
        ("0 0 5 * * *", "has 6 fields"),
        ("@daily", "is a macro"),
        ("60 * * * *", "the minute field '60' is outside 0-59"),
        ("0 24 * * *", "the hour field '24' is outside 0-23"),
        ("0 0 0 * *", "the day of month field '0' is outside 1-31"),
        ("0 0 * 13 *", "the month field '13' is outside 1-12"),
        ("0 0 * * 8", "the day of week field '8' is outside 0-7"),
        ("0 5 * * MON#2", "the day of week field 'MON#2' is not a number"),
        ("0 5 L * *", "the day of month field 'L' is not a number"),
        ("0 5 ? * *", "the day of month field '?' is not a number"),
        ("0 5 * * FRI-MON", "range whose start is after its end"),
        (
            "5-5 0 * * *",
            "the minute field '5-5' has a range whose two ends are equal; "
            "write the single value ('5')",
        ),
        ("0 3-3 * * *", "the hour field '3-3' has a range whose two ends are equal"),
        (
            "0 0 5-5 * *",
            "the day of month field '5-5' has a range whose two ends are equal",
        ),
        ("0 0 * 3-3 *", "the month field '3-3' has a range whose two ends are equal"),
        (
            "0 0 * MAR-MAR *",
            "write the single value ('MAR')",
        ),
        (
            "0 0 * * 2-2",
            "the day of week field '2-2' has a range whose two ends are equal",
        ),
        ("5-5/2 0 * * *", "range whose two ends are equal"),
        ("0 0 5-5,10 * *", "range whose two ends are equal"),
        (
            "0 0 * MAR-3 *",
            "the month field 'MAR-3' has a range whose two ends are equal; "
            "write the single value ('MAR')",
        ),
        ("*/0 * * * *", "step that is not a whole number above zero"),
        ("*/\u0665 * * * *", "step that is not a whole number above zero"),
        ("*/\u00b2 * * * *", "step that is not a whole number above zero"),
        ("5/15 * * * *", "write the range ('5-59/15')"),
        (
            "59/5 * * * *",
            "steps from the field's maximum; write the single value ('59')",
        ),
        (
            "0 23/2 * * *",
            "steps from the field's maximum; write the single value ('23')",
        ),
        (
            "0 0 * DEC/2 *",
            "steps from the field's maximum; write the single value ('DEC')",
        ),
        ("0 0 * * 7/2", "steps from the field's maximum; write the single value ('7')"),
        ("0,,5 * * * *", "empty item"),
        ("", "is a cron expression written as text"),
    ],
)
def test_a_cron_that_is_not_five_plain_fields_is_refused_naming_its_field(
    written, says
):
    with pytest.raises(ValueError, match=r"orchestration\.scheduled_checks_cron") as e:
        valid_cron("orchestration.scheduled_checks_cron", written)
    assert says in str(e.value)


def test_both_crons_in_the_block_are_held_to_the_grammar():
    assert "orchestration.default_schedule.cron" in _refusal(
        {"default_schedule": {"cron": "0 5 * *"}}
    )
    assert "orchestration.scheduled_checks_cron" in _refusal(
        {"scheduled_checks_cron": "@hourly"}
    )
    loaded = _orchestration(
        {
            "default_schedule": {"cron": "0 7 * * 1-5"},
            "scheduled_checks_cron": "0 2 * * *",
        }
    )
    assert loaded.default_schedule.cron == "0 7 * * 1-5"
    assert loaded.scheduled_checks_cron == "0 2 * * *"


# --- time zone ----------------------------------------------------------------


@pytest.mark.parametrize(
    "zone", ["CET+1", "GMT+1:00", "Europe/Nowhere", "posix/UTC", ""]
)
def test_a_time_zone_that_is_not_an_iana_name_is_refused(zone):
    assert "orchestration.default_schedule.tz" in _refusal(
        {"default_schedule": {"tz": zone}}
    )


@pytest.mark.parametrize("zone", ["Europe/Rome", "UTC", "America/Chicago"])
def test_an_iana_time_zone_loads(zone):
    assert (
        _orchestration({"default_schedule": {"tz": zone}}).default_schedule.tz == zone
    )


# --- durations ----------------------------------------------------------------


@pytest.mark.parametrize("lead", ["24h", "1d", "1440m", "86400s", "2d", "1w"])
def test_a_deadline_lead_of_a_day_or_more_is_refused_naming_the_field(lead):
    refusal = _refusal({"deadline_lead": lead})
    assert "orchestration.deadline_lead" in refusal
    assert f"{lead} is a day or more" in refusal
    assert "Dagster refuses" in refusal


@pytest.mark.parametrize(
    ("lead", "stored", "seconds"),
    [("23h", "23h", 82800), ("120m", "2h", 7200), ("86399s", "86399s", 86399)],
)
def test_a_deadline_lead_under_a_day_loads_normalized(lead, stored, seconds):
    loaded = _orchestration({"deadline_lead": lead})
    assert (loaded.deadline_lead, loaded.deadline_lead_seconds) == (stored, seconds)
    assert seconds < DEADLINE_LEAD_LIMIT_SECONDS


@pytest.mark.parametrize("written", ["2 hours", "0h", "-1h", "2", 7200, "1.5h"])
def test_a_duration_outside_the_declarations_grammar_is_refused(written):
    assert "orchestration.deadline_lead" in _refusal({"deadline_lead": written})
    assert "orchestration.observation.minimum_interval" in _refusal(
        {"observation": {"minimum_interval": written}}
    )


def test_the_observation_interval_takes_the_same_grammar():
    loaded = _orchestration(
        {"observation": {"enabled": False, "minimum_interval": "60m"}}
    )
    assert loaded.observation.enabled is False
    assert loaded.observation.minimum_interval == "1h"
    assert loaded.observation.minimum_interval_seconds == 3600


# --- pool (#1753) --------------------------------------------------------------


def test_a_pool_name_and_limit_load_as_written():
    loaded = DexConfig.model_validate(
        {
            "connector": "snowflake",
            "orchestration": {"pool": {"name": " dex/warehouse ", "limit": 4}},
        }
    ).orchestration.pool
    assert (loaded.name, loaded.limit) == ("dex/warehouse", 4)


@pytest.mark.parametrize("limit", [0, -1, 1.5, "two", True])
def test_a_pool_limit_that_is_not_a_positive_whole_number_is_refused(limit):
    refused = _refusal({"pool": {"limit": limit}})
    assert "orchestration.pool.limit" in refused


@pytest.mark.parametrize("name", ["", "   ", "dex warehouse", "dex\twarehouse", 3])
def test_a_pool_name_that_is_not_one_word_is_refused(name):
    refused = _refusal({"pool": {"name": name}})
    assert "orchestration.pool.name" in refused


def test_a_duckdb_pool_limit_above_one_writer_is_refused():
    with pytest.raises(ValidationError) as caught:
        DexConfig.model_validate(
            {"connector": "duckdb", "orchestration": {"pool": {"limit": 2}}}
        )
    assert "takes 1 writer" in str(caught.value)
    assert (
        DexConfig.model_validate(
            {"connector": "duckdb", "orchestration": {"pool": {"limit": 1}}}
        ).orchestration.pool.limit
        == 1
    )


def test_config_set_writes_a_pool_limit_and_validate_reads_it(tmp_path, capsys):
    _repo(tmp_path)
    rc, envelope, _ = _run(
        capsys, tmp_path, "config", "set", "orchestration.pool.limit", "2"
    )
    assert envelope["status"] == "error", envelope
    rc, envelope, _ = _run(
        capsys,
        tmp_path,
        "config",
        "set",
        "orchestration.pool.limit",
        "1",
        "--confirm",
    )
    assert rc == 0, envelope
    rc, envelope, _ = _run(capsys, tmp_path, "config", "validate")
    assert rc == 0, envelope


# --- path ---------------------------------------------------------------------


@pytest.mark.parametrize(
    ("written", "says"),
    [
        ("../elsewhere", "inside the repository"),
        ("/srv/orchestration", "inside the repository"),
        ("orch/../../out", "inside the repository"),
        ("orch\\estration", "inside the repository"),
        ("orch/*", "is a pattern"),
        (".", "names the repository root"),
        ("", "an empty path"),
        (".dex/orchestration", "inside .dex/"),
        (".git/hooks", "inside .git/"),
        (".GIT/hooks", "inside .git/"),
        (".Dex/x", "inside .dex/"),
    ],
)
def test_an_orchestration_path_outside_the_repositorys_own_folders_is_refused(
    written, says
):
    refusal = _refusal({"path": written})
    assert "orchestration.path" in refusal
    assert says in refusal


@pytest.mark.parametrize(
    ("written", "stored"),
    [("orchestration", "orchestration"), ("ops/dagster/", "ops/dagster")],
)
def test_an_orchestration_path_inside_the_repository_loads(written, stored):
    assert _orchestration({"path": written}).path == stored


def test_a_path_that_leaves_the_repository_through_a_link_is_refused(
    tmp_path, symlinks
):
    repo, outside = tmp_path / "repo", tmp_path / "outside"
    outside.mkdir()
    _repo(repo, "orchestration:\n  path: linked\n")
    (repo / "linked").symlink_to(outside)
    (problem,) = ConfigDocument.read(repo / ".dex" / "config.yml").problems()
    assert (problem.kind, problem.key, problem.fatal) == (
        "invalid",
        "orchestration.path",
        True,
    )
    assert "symbolic link" in problem.message
    assert problem.line == 2

    (repo / "linked").unlink()
    (repo / "linked").symlink_to(repo / "inside", target_is_directory=True)
    (repo / "inside").mkdir()
    assert ConfigDocument.read(repo / ".dex" / "config.yml").problems() == []


@pytest.mark.parametrize(
    ("target", "says"),
    [
        (".git/hooks", "inside .git/"),
        (".dex", "inside .dex/"),
        (".", "repository root"),
    ],
    ids=["git-hooks", "dex", "root"],
)
def test_a_link_inside_the_repository_into_its_own_state_is_refused(
    tmp_path, symlinks, target, says
):
    repo = tmp_path / "repo"
    _repo(repo, "orchestration:\n  path: orch\n")
    (repo / ".git" / "hooks").mkdir(parents=True)
    (repo / "orch").symlink_to(repo / target, target_is_directory=True)
    (problem,) = ConfigDocument.read(repo / ".dex" / "config.yml").problems()
    assert (problem.kind, problem.key, problem.fatal) == (
        "invalid",
        "orchestration.path",
        True,
    )
    assert says in problem.message
    assert "symbolic link" in problem.message


def test_a_path_written_outside_is_refused_by_the_schema_not_called_a_link(tmp_path):
    _repo(tmp_path, "orchestration:\n  path: ../elsewhere\n")
    (problem,) = ConfigDocument.read(tmp_path / ".dex" / "config.yml").problems()
    assert "inside the repository" in problem.message
    assert "symbolic link" not in problem.message


# --- instance -----------------------------------------------------------------


def test_token_env_naming_a_variable_loads_and_is_not_a_credential_key(tmp_path):
    _repo(
        tmp_path,
        "orchestration:\n  instance:\n    token_env: DAGSTER_CLOUD_API_TOKEN\n",
    )
    document = ConfigDocument.read(tmp_path / ".dex" / "config.yml")
    assert document.problems() == []
    assert document.config().orchestration.instance.token_env == (
        "DAGSTER_CLOUD_API_TOKEN"  # noqa: S105 (a variable name)
    )
    (row,) = document.settings("orchestration.instance.token_env", environ={})
    assert (row.value, row.withheld) == ("DAGSTER_CLOUD_API_TOKEN", False)


@pytest.mark.parametrize("token", TOKENS)
def test_a_token_written_as_token_env_is_refused_and_never_repeated(tmp_path, token):
    _repo(tmp_path, f"orchestration:\n  instance:\n    token_env: '{token}'\n")
    problems = ConfigDocument.read(tmp_path / ".dex" / "config.yml").problems()
    # The exemption holds a variable's name only: a token there is also a
    # credential-like key, as it would be under any other name.
    assert {(p.kind, p.key) for p in problems} == {
        ("invalid", "orchestration.instance.token_env"),
        ("secret_like_key", "orchestration.instance.token_env"),
    }
    assert all(token not in p.describe() for p in problems)
    (problem,) = [p for p in problems if p.kind == "invalid"]
    assert (problem.kind, problem.key, problem.fatal) == (
        "invalid",
        "orchestration.instance.token_env",
        True,
    )
    assert "credential" in problem.message
    assert token not in problem.describe()
    assert token not in _refusal({"instance": {"token_env": token}})
    # The envelope's mask leaves the reason readable rather than eating a word.
    assert redact(problem.describe()) == problem.describe()


def test_a_credential_key_beneath_the_block_is_still_a_credential(tmp_path):
    _repo(
        tmp_path,
        "orchestration:\n  instance:\n    api_token: x\n    token_env: DEX_TOKEN\n",
    )
    problems = ConfigDocument.read(tmp_path / ".dex" / "config.yml").problems()
    assert {(p.kind, p.key) for p in problems} >= {
        ("secret_like_key", "orchestration.instance.api_token")
    }
    assert not any(p.key == "orchestration.instance.token_env" for p in problems)
    with pytest.raises(RequestError, match="'password', which reads as a credential"):
        parse_value("cache.options", "{password: hunter2}")


def test_set_writes_a_variable_name_and_refuses_a_value_hiding_a_credential():
    assert parse_value("orchestration.instance.token_env", "DEX_TOKEN") == "DEX_TOKEN"
    with pytest.raises(RequestError, match="reads as a credential"):
        parse_value("orchestration.instance.token_env", "{password: hunter2}")


@pytest.mark.parametrize(
    ("url", "says"),
    [
        ("http://user:pw@localhost:3000/graphql", "carries a user or password"),
        ("https://dagster.example.com/graphql?token=abc", "query string or fragment"),
        ("ftp://user:pw@host/graphql", "carries a user or password"),
        ("dagster.internal/graphql", "http or https URL naming a host"),
        ("http://localhost:99999/graphql", "is not a URL"),
    ],
)
def test_an_instance_url_carrying_a_secret_or_no_host_is_refused_unrepeated(url, says):
    refusal = _refusal({"instance": {"url": url}})
    assert says in refusal
    assert url not in refusal
    assert "pw" not in refusal and "abc" not in refusal


def test_an_instance_url_that_is_a_plain_api_base_loads():
    instance = _orchestration(
        {"instance": {"url": "http://localhost:3000/graphql", "token_env": None}}
    ).instance
    assert instance.url == "http://localhost:3000/graphql"


# --- the document ---------------------------------------------------------------


def test_an_unknown_key_in_the_block_warns_naming_the_key_it_was_meant_to_be(tmp_path):
    _repo(
        tmp_path,
        "orchestration:\n  deadline_led: 1h\n  default_shedule:\n    tz: UTC\n",
    )
    document = ConfigDocument.read(tmp_path / ".dex" / "config.yml")
    found = {(p.kind, p.key, p.suggestion, p.fatal) for p in document.problems()}
    assert found == {
        (
            "unknown_key",
            "orchestration.deadline_led",
            "orchestration.deadline_lead",
            False,
        ),
        (
            "unknown_key",
            "orchestration.default_shedule",
            "orchestration.default_schedule",
            False,
        ),
    }
    assert any(
        "did you mean orchestration.deadline_lead" in w for w in document.warnings()
    )


def test_a_store_in_the_block_has_no_effect_since_runs_use_the_repos_store(tmp_path):
    _repo(tmp_path, "orchestration:\n  store:\n    backend: postgres\n")
    (problem,) = ConfigDocument.read(tmp_path / ".dex" / "config.yml").problems()
    assert (problem.kind, problem.key, problem.fatal) == (
        "caller_only_key",
        "orchestration.store",
        False,
    )
    assert "the repository's own store" in problem.message
    assert "lock_scope" in problem.message
    with pytest.raises(RequestError):
        parse_value("orchestration.store", "postgres")


# --- through the CLI --------------------------------------------------------------


def test_set_writes_a_cron_in_place_keeping_every_comment(tmp_path, capsys):
    path = _repo(tmp_path)
    rc, envelope, _ = _run(
        capsys,
        tmp_path,
        "config",
        "set",
        "orchestration.default_schedule.cron",
        "0 5 * * *",
        "--confirm",
    )
    assert (rc, envelope["status"], envelope["data"]["written"]) == (0, "ok", True)
    assert path.read_text(encoding="utf-8") == CONFIG.replace(
        'cron: "0 6 * * *"', 'cron: "0 5 * * *"'
    )


def test_set_refuses_a_four_field_cron_naming_the_field_and_line(tmp_path, capsys):
    path = _repo(tmp_path)
    before = path.read_bytes()
    rc, envelope, _ = _run(
        capsys,
        tmp_path,
        "config",
        "set",
        "orchestration.default_schedule.cron",
        "0 5 * *",
    )
    assert (rc, envelope["status"]) == (1, "error")
    (error,) = envelope["errors"]
    assert "line 8: orchestration.default_schedule.cron" in error
    assert "has 4 fields" in error
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    ("key", "value", "says"),
    [
        ("orchestration.default_schedule.tz", "CET+1", "not an IANA time zone"),
        ("orchestration.deadline_lead", "24h", "24h is a day or more"),
        ("orchestration.path", "../elsewhere", "inside the repository"),
    ],
)
def test_set_refuses_each_acceptance_value_and_writes_nothing(
    tmp_path, capsys, key, value, says
):
    path = _repo(tmp_path)
    before = path.read_bytes()
    rc, envelope, _ = _run(capsys, tmp_path, "config", "set", key, value, "--confirm")
    assert (rc, envelope["status"]) == (1, "error")
    assert key in envelope["errors"][0] and says in envelope["errors"][0]
    assert path.read_bytes() == before


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("orchestration.default_schedule.tz", "America/Chicago"),
        ("orchestration.deadline_lead", "23h"),
        ("orchestration.path", "orchestration"),
        ("orchestration.instance.token_env", "DAGSTER_CLOUD_API_TOKEN"),
    ],
)
def test_set_writes_each_acceptance_value(tmp_path, capsys, key, value):
    _repo(tmp_path)
    rc, envelope, _ = _run(capsys, tmp_path, "config", "set", key, value, "--confirm")
    assert (rc, envelope["status"]) == (0, "ok")
    (change,) = envelope["data"]["changes"]
    assert (change["key"], change.get("after")) == (key, value)
    rc, envelope, _ = _run(capsys, tmp_path, "config", "get", key)
    (row,) = envelope["data"]["settings"]
    assert (row["value"], row["source"]) == (value, "file")


@pytest.mark.parametrize("token", TOKENS)
def test_set_refuses_a_token_as_token_env_and_no_output_repeats_it(
    tmp_path, capsys, token
):
    path = _repo(tmp_path)
    before = path.read_bytes()
    rc, envelope, out = _run(
        capsys, tmp_path, "config", "set", "orchestration.instance.token_env", token
    )
    assert (rc, envelope["status"]) == (1, "error")
    assert "credential" in envelope["errors"][0]
    assert token not in out
    assert path.read_bytes() == before


@pytest.mark.parametrize("token", TOKENS)
def test_get_and_validate_never_repeat_a_token_committed_as_token_env(
    tmp_path, capsys, token
):
    _repo(tmp_path, f"orchestration:\n  instance:\n    token_env: '{token}'\n")
    for verb in (["config", "get"], ["config", "validate"]):
        rc, envelope, out = _run(capsys, tmp_path, *verb)
        assert rc == 1 and envelope["reason"] == "configuration"
        assert token not in out
        assert "orchestration.instance.token_env" in out


def test_unset_removes_the_whole_block_and_its_comments_stay_above(tmp_path, capsys):
    path = _repo(tmp_path)
    rc, envelope, _ = _run(
        capsys, tmp_path, "config", "unset", "orchestration", "--confirm"
    )
    assert (rc, envelope["status"]) == (0, "ok")
    text = path.read_text(encoding="utf-8")
    assert "orchestration:" not in text and "connector: duckdb" in text
    rc, envelope, _ = _run(capsys, tmp_path, "config", "get", "orchestration.vendor")
    (row,) = envelope["data"]["settings"]
    assert (row["value"], row["source"]) == (None, "default")


# --- the skill wrappers agree ------------------------------------------------------


def _wrapper():
    spec = importlib.util.spec_from_file_location(
        "_dex_skill_wrapper_orchestration", SKILLS / "explore" / "scripts" / "run.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_vendor_the_wrappers_select_an_extra_for_is_one_the_engine_loads():
    assert _wrapper()._DAGSTER_VENDOR in ORCHESTRATION_VENDORS


def test_the_wrappers_read_the_vendor_config_set_wrote(tmp_path, capsys):
    path = _repo(tmp_path, "connector: duckdb\n")
    rc, _, _ = _run(
        capsys,
        tmp_path,
        "config",
        "set",
        "orchestration.vendor",
        "dagster",
        "--confirm",
    )
    assert rc == 0
    assert _wrapper()._orchestration_vendor_from_config(path) == "dagster"
    assert DexConfig.model_validate(
        ConfigDocument.read(path).config().model_dump()
    ).orchestration.enabled


# --- review follow-ups ---------------------------------------------------------


@pytest.mark.parametrize("token", TOKENS)
def test_a_diff_replacing_or_removing_a_token_never_shows_it(token):
    before = ConfigDocument(f"orchestration:\n  instance:\n    token_env: '{token}'\n")
    replaced = before.with_value("orchestration.instance.token_env", "DEX_TOKEN")
    removed = before.without("orchestration.instance.token_env")
    for after in (replaced, removed):
        assert token not in json.dumps(after.diff_from(before))
        assert token not in json.dumps(after.changes_from(before, ["orchestration"]))
    assert "DEX_TOKEN" in json.dumps(replaced.diff_from(before))


def test_a_diff_shows_a_variable_name_on_both_sides():
    before = ConfigDocument("orchestration:\n  instance:\n    token_env: OLD_TOKEN\n")
    after = before.with_value("orchestration.instance.token_env", "NEW_TOKEN")
    unified = json.dumps(after.diff_from(before))
    assert "OLD_TOKEN" in unified and "NEW_TOKEN" in unified


@pytest.mark.parametrize(
    "text",
    [
        "orchestration:\n  path: ' linked '\n",
        "orchestration:\n  path: linked/\n",
        "orchestration:\n  vendor: dagster\n",
    ],
    ids=["padded", "trailing-slash", "default"],
)
def test_the_link_check_holds_the_path_the_schema_keeps(tmp_path, symlinks, text):
    repo, outside = tmp_path / "repo", tmp_path / "outside"
    outside.mkdir()
    _repo(repo, text)
    name = "orchestration" if "path" not in text else "linked"
    (repo / name).symlink_to(outside)
    (problem,) = ConfigDocument.read(repo / ".dex" / "config.yml").problems()
    assert (problem.key, problem.fatal) == ("orchestration.path", True)


def test_with_no_block_a_folder_of_that_name_is_not_checked(tmp_path, symlinks):
    repo, outside = tmp_path / "repo", tmp_path / "outside"
    outside.mkdir()
    _repo(repo, "connector: duckdb\n")
    (repo / "orchestration").symlink_to(outside)
    assert ConfigDocument.read(repo / ".dex" / "config.yml").problems() == []


@pytest.mark.parametrize("token", TOKENS)
def test_a_model_built_directly_never_renders_the_token_it_refuses(token):
    from exmergo_dex_core.config import OrchestrationInstance

    with pytest.raises(ValidationError) as caught:
        OrchestrationInstance(token_env=token)
    assert token not in str(caught.value)
    with pytest.raises(ValidationError) as caught:
        OrchestrationConfig(instance={"token_env": token})
    assert token not in str(caught.value)


@pytest.mark.parametrize("margin", ["24h", "1d", "1440m", "2d"])
def test_a_lag_margin_of_a_day_or_more_is_refused_naming_the_field(margin):
    refusal = _refusal({"lag_margin": margin})
    assert "orchestration.lag_margin" in refusal
    assert "a day or more" in refusal


@pytest.mark.parametrize(
    ("margin", "stored", "seconds"), [("90m", "90m", 5400), ("120m", "2h", 7200)]
)
def test_a_lag_margin_under_a_day_loads_normalized(margin, stored, seconds):
    loaded = _orchestration({"lag_margin": margin})
    assert (loaded.lag_margin, loaded.lag_margin_seconds) == (stored, seconds)
