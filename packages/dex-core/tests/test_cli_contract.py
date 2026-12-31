"""The command contract: every subcommand prints exactly one parseable envelope
with a valid status and nothing else on stdout."""

from __future__ import annotations

import argparse
import inspect
import json
from pathlib import Path

import pytest

from exmergo_dex_core import envelope as env
from exmergo_dex_core.cli import COMMAND_SURFACE, main
from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.session_cap import SESSION_CEILING_CAP_ENV

_VALID_STATUSES = {s.value for s in env.Status}


def _all_commands() -> list[list[str]]:
    """Every (group, subcommand) pair in the surface, as argv lists.

    Commands with a required positional get a placeholder so argparse accepts
    them; with no connection target they return a valid error envelope, which
    still satisfies the contract (one parseable envelope, valid status).
    """

    argvs: list[list[str]] = []
    for group, subcommands in COMMAND_SURFACE.items():
        if subcommands:
            for sub in subcommands:
                argv = [group, sub]
                if group == "explore" and sub == "profile":
                    argv.append("some_table")
                if group == "explore" and sub == "query":
                    # A missing repo-root means no .dex cache, so the firewall
                    # refuses cleanly and nothing is written anywhere.
                    argv += ["SELECT 1", "--repo-root", "missing-dex-fixture-dir"]
                if group == "explore" and sub == "shape":
                    argv += ["some_table", "--column", "c"]
                    argv += ["--repo-root", "missing-dex-fixture-dir"]
                if group == "explore" and sub == "cluster":
                    argv += ["some_table", "--repo-root", "missing-dex-fixture-dir"]
                if group == "transform" and sub == "references":
                    argv.append("some_name")
                if group == "transform" and sub == "rename":
                    argv += ["column", "some_model.some_column", "renamed"]
                if group == "transform" and sub == "remove":
                    argv += ["var", "some_var"]
                if group == "transform" and sub == "place":
                    argv += [
                        "some_column",
                        "--targets",
                        "a,b",
                        "--expr",
                        "upper(x)",
                    ]
                if group == "semantic" and sub == "ossie":
                    argv.append("define")
                if group == "config":
                    # No config file there, so every config verb refuses cleanly
                    # and `set` has nothing it could write to.
                    if sub == "set":
                        argv += ["connector", "duckdb"]
                    if sub == "unset":
                        argv.append("budget.session_celing")
                    argv += ["--repo-root", "missing-dex-fixture-dir"]
                argvs.append(argv)
        elif group == "demo":
            # The one verb that creates a file. Pointed at a directory that does
            # not exist so the contract is exercised through its clean refusal
            # rather than by seeding a warehouse into the checkout.
            argvs.append([group, "missing-dex-fixture-dir/demo.duckdb"])
        elif group == "mirror":
            # The other verb that creates a file (#1793). With no config there it
            # refuses before any token check, open or write.
            argvs.append([group, "--repo-root", "missing-dex-fixture-dir"])
        else:
            argvs.append([group])
    return argvs


@pytest.mark.parametrize("argv", _all_commands(), ids=lambda a: " ".join(a))
def test_every_command_emits_one_valid_envelope(argv, capsys):
    # connect test needs a target; without one it returns a valid error envelope,
    # which still satisfies the contract (one parseable envelope, valid status).
    rc = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one line on stdout"
    payload = json.loads(out)
    assert payload["status"] in _VALID_STATUSES
    assert set(payload) == {
        "status",
        "data",
        "connection",
        "cost",
        "warnings",
        "diffs",
        "errors",
        "reason",
    }
    assert rc in (0, 1)


def test_removed_viz_preview_is_an_unknown_command(capsys):
    assert main(["viz", "preview"]) == 1
    captured = capsys.readouterr()
    assert "invalid choice: 'viz'" in json.loads(captured.out)["errors"][0]
    assert "invalid choice: 'viz'" in captured.err


@pytest.mark.parametrize(
    "argv,message",
    [
        (
            ["explore", "profile"],
            "dex explore profile: error: the following arguments are required: object",
        ),
        (["--bogus-flag", "explore", "map"], "unrecognized arguments: --bogus-flag"),
        (["explore"], "the following arguments are required: subcommand"),
        (["explore", "query", "--budget", "abc", "x"], "invalid float value: 'abc'"),
    ],
    ids=["missing-positional", "unknown-flag", "missing-verb", "bad-type"],
)
def test_an_argparse_refusal_prints_one_request_envelope(
    argv, message, tmp_path, capsys
):
    """An argv argparse refuses still prints exactly one envelope (#1404), so a
    host reading stdout can tell a bad argument from a crash. The usage stays on
    stderr for a person at a terminal."""

    rc = main(["--repo-root", str(tmp_path), *argv])
    captured = capsys.readouterr()
    assert rc == 1
    payload = json.loads(captured.out)
    assert payload["status"] == "error"
    assert payload["reason"] == "request"
    assert message in payload["errors"][0]
    assert "usage: dex" in captured.err


def test_an_argparse_refusal_carries_the_bare_subcommand_tip(capsys):
    assert main(["plan"]) == 1
    errors = json.loads(capsys.readouterr().out)["errors"]
    assert "invalid choice: 'plan'" in errors[0]
    assert "subcommand 'plan' is ambiguous" in errors[1]


@pytest.mark.parametrize(
    "argv",
    [
        ["semantic", "ossie", "plan", "--from-ossie", "x"],
        ["--confirm", "profile"],
    ],
    ids=["group-name", "rewritten-bare-subcommand"],
)
def test_an_argparse_refusal_tips_only_an_ambiguous_bare_subcommand(argv, capsys):
    """A group name, or a bare subcommand main already rewrote, was refused for
    some other reason; a tip there would point an agent at the wrong fix."""

    assert main(argv) == 1
    captured = capsys.readouterr()
    assert len(json.loads(captured.out)["errors"]) == 1
    assert "did you mean" not in captured.err
    assert "is ambiguous" not in captured.err


@pytest.mark.parametrize(
    "argv,pinned",
    [
        (["plan"], True),
        (["explore", "profile"], True),
        (["--values-free", "explore"], False),
        (["--values-fr", "explore"], False),
    ],
    ids=["ambiguous-verb", "missing-positional", "flag", "abbreviated-flag"],
)
def test_an_argparse_refusal_in_values_free_mode_states_the_mode(
    argv, pinned, tmp_path, monkeypatch, capsys
):
    """Every envelope a values-free process prints carries data.result_mode
    (#591), and a capped one the cap (#787), an argument refusal included."""

    if pinned:
        monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    else:
        monkeypatch.delenv("DEX_RESULT_MODE", raising=False)
    monkeypatch.setenv(SESSION_CEILING_CAP_ENV, "5")
    assert main(["--repo-root", str(tmp_path), *argv]) == 1
    data = json.loads(capsys.readouterr().out)["data"]
    assert data["result_mode"] == "values_free"
    assert "session_ceiling_cap" in data


@pytest.mark.parametrize("argv", [["--help"], ["explore", "profile", "--help"]])
def test_help_still_exits_zero_without_an_envelope(argv, capsys):
    with pytest.raises(SystemExit) as exc:
        main(argv)
    assert exc.value.code == 0
    assert capsys.readouterr().out.startswith("usage: dex")


def test_root_help_does_not_advertise_viz(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0
    assert "viz" not in capsys.readouterr().out.lower()


def test_connect_test_against_duckdb_is_ok(duckdb_file: Path, capsys):
    # The contract documents the flag AFTER the subcommand (connect test --path X).
    rc = main(["connect", "test", "--path", str(duckdb_file)])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert payload["status"] == "ok"
    assert payload["data"]["read_only"] is True
    assert payload["connection"] == {
        "connector": "duckdb",
        "target": {"path": str(duckdb_file)},
        "source": "flag",
    }


def test_connect_test_reports_how_far_the_spend_lock_reaches(duckdb_file, capsys):
    """The CLI's store is the repo's `.dex/`, whose file lock reaches every
    process on this machine and no further, so that is what it reports (#1727)."""

    # Its own repo root, bounded by a `.git` marker so discovery cannot walk up
    # to a `.dex/config.yml` (and a `cache.backend`) above the fixture.
    (duckdb_file.parent / ".git").mkdir(exist_ok=True)
    rc = main(
        [
            "--repo-root",
            str(duckdb_file.parent),
            "connect",
            "test",
            "--path",
            str(duckdb_file),
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert payload["data"]["lock_scope"] == "host"


@pytest.mark.parametrize(
    "argv_builder",
    [
        lambda f: ["--path", f, "connect", "test"],  # global flag before
        lambda f: ["connect", "test", "--path", f],  # global flag after
    ],
    ids=["flag-before-subcommand", "flag-after-subcommand"],
)
def test_global_options_work_in_either_position(argv_builder, duckdb_file, capsys):
    rc = main(argv_builder(str(duckdb_file)))
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0
    assert payload["status"] == "ok"
    assert payload["data"]["read_only"] is True


def test_connect_test_without_path_is_clean_error(capsys, tmp_path):
    rc = main(["--repo-root", str(tmp_path), "connect", "test"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "error"
    assert payload["errors"]
    assert "DBT_PROFILES_DIR" in payload["errors"][0]


def test_help_says_dbt_profiles_dir_does_not_select_the_connection(capsys):
    with pytest.raises(SystemExit) as exc:
        main(["--help"])
    assert exc.value.code == 0
    help_text = capsys.readouterr().out
    assert "DBT_PROFILES_DIR only locates dbt profiles.yml" in help_text
    assert "does not select dex's connector" in help_text


def test_committed_duckdb_target_reports_config_source(
    duckdb_file: Path, tmp_path: Path, capsys
):
    from exmergo_dex_core.config import DexConfig, DuckDBTarget, save_config

    target = duckdb_file
    save_config(
        DexConfig(connector="duckdb", duckdb=DuckDBTarget(path=target.name)),
        tmp_path,
    )

    assert main(["--repo-root", str(tmp_path), "connect", "test"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["connection"] == {
        "connector": "duckdb",
        "target": {"path": str(target)},
        "source": ".dex/config.yml",
    }


def test_a_lone_duckdb_file_in_the_run_directory_is_used_and_warned_in_the_envelope(
    capsys, tmp_path
):
    """Issue #199, end to end through the CLI: the auto-detect's warning has to
    reach the actual envelope a caller reads, not just the engine that resolved
    it, since a guess dex makes on a caller's behalf must never be silent."""

    duckdb = pytest.importorskip("duckdb")
    lone = tmp_path / "lone.duckdb"
    conn = duckdb.connect(str(lone))
    conn.execute("CREATE TABLE t (id INTEGER)")
    conn.close()

    rc = main(["--repo-root", str(tmp_path), "explore", "inventory"])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 0, payload
    assert payload["status"] == "ok"
    assert any("lone.duckdb" in w for w in payload["warnings"])
    assert payload["cost"]["paradigm"] == "free_local"
    assert payload["connection"] == {
        "connector": "duckdb",
        "target": {"path": str(lone)},
        "source": "directory-local inference",
    }


@pytest.mark.parametrize(
    "argv_builder",
    [
        lambda: ["--scope", "raw", "explore", "inventory"],
        lambda: ["explore", "inventory", "--scope", "raw"],
        lambda: ["--scope", "raw", "--scope", "staging", "explore", "inventory"],
    ],
    ids=["before-subcommand", "after-subcommand", "repeatable"],
)
def test_scope_parses_in_either_position_and_repeats(argv_builder, tmp_path, capsys):
    """`--scope` is a connection option like `--path`, so it has to work on both
    sides of the subcommand and accumulate."""

    # An explicit --connector, so this exercises scope parsing rather than the
    # no-config refusal: DuckDB has no scope, so a parsed --scope is a clean
    # refusal naming the flag, which proves argparse accepted it in this position.
    rc = main(["--repo-root", str(tmp_path), "--connector", "duckdb", *argv_builder()])
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "error"
    assert "--scope" in payload["errors"][0]


def test_scope_is_accepted_on_every_subcommand():
    """A scoping flag missing from one subcommand is how `--dataset` came to be
    silently dropped in the first place."""

    from exmergo_dex_core.cli import _build_parser

    parser = _build_parser()
    for group, subcommands in COMMAND_SURFACE.items():
        for sub in subcommands:
            argv = [group, sub, "--scope", "raw"]
            if group == "explore" and sub in {"profile", "cluster"}:
                argv.append("t")
            elif group == "explore" and sub == "query":
                argv.append("select 1")
            elif group == "explore" and sub == "shape":
                argv += ["t", "--column", "c"]
            elif group == "transform" and sub == "references":
                argv.append("some_name")
            elif group == "transform" and sub == "rename":
                argv += ["column", "m.c", "renamed"]
            elif group == "transform" and sub == "remove":
                argv += ["var", "some_var"]
            args = parser.parse_args(argv)
            assert args.scope == ["raw"], f"{group} {sub} dropped --scope"


def test_query_takes_several_statements_or_a_file():
    """`explore query`'s positional is variadic like `explore profile`'s, and zero
    of them parses so `--sql-file` can carry the batch instead. The empty call is
    refused by the shim with an envelope rather than by argparse with a usage
    string, because one envelope out is the contract."""

    from exmergo_dex_core.cli import _build_parser

    parser = _build_parser()
    assert parser.parse_args(["explore", "query", "select 1", "select 2"]).sql == [
        "select 1",
        "select 2",
    ]
    args = parser.parse_args(["explore", "query", "--sql-file", "probes.sql"])
    assert args.sql == [] and args.sql_file == "probes.sql"
    assert parser.parse_args(["explore", "query"]).sql == []


# --- selecting the storage backend ------------------------------------------------


def test_a_configured_backend_carries_state_from_one_command_to_the_next(
    duckdb_file: Path, tmp_path: Path, capsys
):
    """The point of a CLI selector: a backend dex does not ship, driving a real
    multi-step flow.

    The two commands are the whole test. `explore query` resolves every table
    reference against the cache `explore map` wrote, so the second one can only
    succeed if state actually reached the selected backend and came back out of
    it. A backend that quietly did nothing would fail here and nowhere else.
    """

    from exmergo_dex_core.config import CacheConfig, DexConfig, save_config

    from .fakes.stores import TenantStore

    TenantStore.reset()
    save_config(
        DexConfig(
            connector="duckdb",
            cache=CacheConfig(
                backend="tests.fakes.stores:tenant_store",
                options={"tenant": "acme"},
            ),
        ),
        tmp_path,
    )
    base = ["--repo-root", str(tmp_path), "--path", str(duckdb_file)]

    assert main([*base, "explore", "map"]) == 0
    mapped = json.loads(capsys.readouterr().out)
    assert mapped["status"] == "ok"
    # The locator an agent surfaces is the selected backend's, not a path.
    assert mapped["data"]["cache_path"].startswith("tenant://acme/")

    assert main([*base, "explore", "query", "select count(*) as n from customers"]) == 0
    queried = json.loads(capsys.readouterr().out)
    assert queried["status"] == "ok"
    assert queried["data"]["cells"] == [[2]]

    # And the filesystem backend was genuinely not used: only the config file the
    # test wrote is under `.dex/`.
    assert [p.name for p in (tmp_path / ".dex").iterdir()] == ["config.yml"]
    TenantStore.reset()


def test_the_cache_backend_flag_overrides_the_configured_name(
    duckdb_file: Path, tmp_path: Path, capsys
):
    from .fakes.stores import TenantStore

    TenantStore.reset()
    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "--path",
            str(duckdb_file),
            "--cache-backend",
            "tests.fakes.stores:ContextBuiltStore",
            "explore",
            "map",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    # No config file at all, so options carry no tenant and the class-shaped
    # factory raises on the missing key: what matters here is that the flag was
    # honored rather than ignored, and that it failed as one envelope.
    assert rc == 1
    assert payload["status"] == "error"
    assert "failed to build" in payload["errors"][0]
    TenantStore.reset()


def test_selecting_the_memory_backend_refuses_by_naming_the_process_boundary(
    tmp_path: Path, capsys
):
    """A `MemoryStore` behind the CLI would drop the cache between commands and
    make the tool look broken. The refusal has to explain that rather than let
    someone debug it."""

    rc = main(
        ["--repo-root", str(tmp_path), "--cache-backend", "memory", "connect", "test"]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "error"
    assert "its own process" in payload["errors"][0]


def test_an_unresolvable_backend_still_emits_exactly_one_envelope(
    tmp_path: Path, capsys
):
    """The engine is built before any command runs, and it can refuse. Every agent
    wrapper reads exactly one envelope from stdout, so a refusal there has to be
    rendered like any other rather than escaping as a traceback."""

    rc = main(
        ["--repo-root", str(tmp_path), "--cache-backend", "nope", "connect", "test"]
    )
    out = capsys.readouterr().out
    assert out.count("\n") == 1
    payload = json.loads(out)
    assert rc == 1
    assert payload["status"] == "error"
    assert "unknown cache backend" in payload["errors"][0]


# --- the cost paradigm every envelope carries ------------------------------------
#
# `cost.paradigm` names the connector the command ran against, so a caller
# reading a free command still learns what a billed one will cost in. It is
# absent when nothing selected a connector. `free_local` is DuckDB's own answer
# and never a stand-in for having nothing to say, which is the distinction a
# host branching on this field to ask "was this refusal about money?" depends on.


def test_a_duckdb_command_reports_free_local(duckdb_file: Path, capsys):
    assert main(["connect", "test", "--path", str(duckdb_file)]) == 0
    assert json.loads(capsys.readouterr().out)["cost"]["paradigm"] == "free_local"


def test_a_repo_only_command_reports_the_configured_connector(tmp_path: Path, capsys):
    """`transform plans` reads the plan store and touches no warehouse, but the
    repo is configured for BigQuery, so the next billed command bills in bytes
    and the envelope says so."""

    from exmergo_dex_core.config import DexConfig, save_config

    save_config(DexConfig(connector="bigquery"), tmp_path)
    assert main(["--repo-root", str(tmp_path), "transform", "plans"]) == 0
    assert json.loads(capsys.readouterr().out)["cost"]["paradigm"] == "bytes_scanned"


def test_a_command_with_no_connector_claims_no_paradigm(tmp_path: Path, capsys):
    # No config, no --connector, no --path: nothing chose a connector, so there
    # is no paradigm to report and the envelope must not invent one.
    assert main(["--repo-root", str(tmp_path), "connect", "test"]) == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "error"
    assert payload["cost"]["paradigm"] is None


# --- the top-level orientation (#296) --------------------------------------------
#
# `dex --help` is where a stranger's first contact lands, and a bare argparse
# flag/subcommand dump answered none of "what do the three verbs do", "how do I
# point this at data", or "what do I run first". A bare `dex` used to spend that
# same first keystroke on a useless "the following arguments are required: group".


def test_bare_invocation_shows_the_orientation_instead_of_an_argparse_error(capsys):
    assert main([]) == 0
    out = capsys.readouterr().out
    assert "required: group" not in out
    assert "explore map" in out
    assert "dex demo" in out


def test_help_names_the_three_verbs_and_the_first_command_to_run(capsys):
    with pytest.raises(SystemExit) as excinfo:
        main(["--help"])
    assert excinfo.value.code == 0
    out = capsys.readouterr().out
    for verb in ("explore", "transform", "maintain"):
        assert verb in out
    assert "dex demo" in out
    assert "dex explore map" in out


def test_every_group_carries_its_own_help_text():
    """Each group's help line renders in the top-level listing, not just its own
    --help, since that listing is the one a stranger with no prior context sees.
    `demo` already had one; #296 is every other group catching up."""

    from exmergo_dex_core.cli import _GROUP_HELP, _build_parser

    assert set(_GROUP_HELP) == set(COMMAND_SURFACE)
    # Whitespace-normalized: argparse wraps a long help string across lines.
    normalized_out = " ".join(_build_parser().format_help().split())
    for help_text in _GROUP_HELP.values():
        assert " ".join(help_text.split()) in normalized_out


def _walk_parsers(parser, path=()):
    """Yield (command path, parser) for the root and every subparser beneath it."""

    import argparse

    yield path, parser
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            for name, child in action.choices.items():
                yield from _walk_parsers(child, (*path, name))


def test_every_subcommand_and_argument_has_help():
    """`--help` is where agents look (they ran it in about half of the benchmark
    trials) and what the published CLI reference renders from, so a flag added
    without help, or a subcommand without a summary, fails here rather than
    shipping as a bare name."""

    import argparse
    import importlib.util
    import re

    from exmergo_dex_core.cli import (
        _EPILOG,
        _GROUP_HELP,
        _SUBCOMMAND_HELP,
        _build_parser,
    )

    expected = {
        (group, name) for group, names in COMMAND_SURFACE.items() for name in names
    }
    assert set(_SUBCOMMAND_HELP) == expected

    parser = _build_parser()
    gaps: list[str] = []
    for path, sub in _walk_parsers(parser):
        command = " ".join(("dex", *path))
        if path and not sub.description:
            gaps.append(f"{command}: no description")
        for action in sub._actions:
            if isinstance(action, argparse._HelpAction):
                continue
            label = action.option_strings[-1] if action.option_strings else action.dest
            if isinstance(action, argparse._SubParsersAction):
                # The groups' own lines are the orientation `dex --help` opens
                # with, held to their own test above; the 60-character budget
                # is for the subcommand lists beneath them.
                limit = 60 if path else 200
                gaps.extend(
                    f"{command} {choice.dest}: summary missing or over {limit}"
                    for choice in action._choices_actions
                    if not choice.help or len(choice.help) > limit
                )
                continue
            if not action.help or action.help == argparse.SUPPRESS:
                gaps.append(f"{command} {label}: no help")
            elif len(action.help) > 80:
                gaps.append(f"{command} {label}: help over 80 characters")
            if action.dest == "argument" and action.metavar is None:
                gaps.append(f"{command}: positional shown as 'argument'")
    assert not gaps, "\n".join(gaps)

    checker_path = Path(__file__).resolve().parents[3] / "scripts/check_no_em_dashes.py"
    if not checker_path.is_file():
        pytest.skip("em-dash checker not present outside the repository")
    spec = importlib.util.spec_from_file_location("check_no_em_dashes", checker_path)
    checker = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checker)
    # The prose, not the rendered help, and with flag names masked: help text
    # names `--scope` the way Markdown would put it in a code span, which the
    # checker skips. A dash (`first -- it`) has no letter after it and stays.
    prose = [_EPILOG, parser.description, *_GROUP_HELP.values()]
    for _, sub in _walk_parsers(parser):
        prose.append(sub.description or "")
        prose += [a.help or "" for a in sub._actions]
    prose = [re.sub(r"(?<![\w-])--(?=[a-z])", "", text) for text in prose]
    findings = [(text, f) for text in prose for f in checker.check(text)]
    assert not findings, findings


def test_a_refusal_before_the_engine_exists_reports_the_flagged_connector(
    tmp_path: Path, capsys
):
    # The store refuses while the engine is being built, so there is no engine
    # to ask. The flag is the only evidence of a connector left, and it is still
    # better than telling a host the failed BigQuery run was free and local.
    rc = main(
        [
            "--repo-root",
            str(tmp_path),
            "--connector",
            "bigquery",
            "--cache-backend",
            "nope",
            "connect",
            "test",
        ]
    )
    payload = json.loads(capsys.readouterr().out)
    assert rc == 1
    assert payload["status"] == "error"
    assert payload["cost"]["paradigm"] == "bytes_scanned"


# --- CLI/DexEngine parity (#344) --------------------------------------------
#
# `DexEngine` and the CLI are two independent surfaces over the same
# implementation (a `cmd_*` handler and its `DexEngine` sibling both call the
# same module-level function), and nothing else keeps them in step: each is
# tested through its own entry point, so a capability that exists on one and
# not the other passes both suites. `DexEngine.check()` was exactly that until
# this test existed, hard-coding no object scope while all four sibling
# detectors accepted one.
#
# A naive comparison of argparse dests against method parameters reports mostly
# false positives, because the translation between the two surfaces is
# deliberate: one generic `argument` positional is reused across several
# subcommands and means a different keyword on each; a negating flag pair
# collapses into one tri-state parameter; a `--edits-file`/`--sql-file` path
# becomes parsed content, because a library caller holds data rather than a
# path; and one subcommand can fan out to more than one method
# (`explore query` to `query`/`query_batch` by statement count, `explore
# semantic` to `semantic_list`/`semantic_values`/`semantic_query` by `mode`).
# `_TRANSLATED` marks a dest as accounted for without asserting an exact
# keyword match, for exactly these cases.
_TRANSLATED = object()

# (group, subcommand) -> either a CLI-only reason, or the method(s) it wraps
# plus every one of its own argparse dests (excluding the shared connection
# options every subcommand takes) mapped to the `DexEngine` keyword it
# expresses, or `_TRANSLATED`.
_SUBCOMMAND_PARITY: dict[tuple[str, str | None], dict] = {
    ("init", None): {
        "method": "initialize",
        "args": {
            "name": "name",
            "mode": "mode",
            "project_dir": "project_dir",
            "target": "target",
            "dev_destination": "dev_destination",
            "agent_file": "agent_files",
            "no_agent_instructions": "no_agent_instructions",
            "layered_schemas": "layered_schemas",
            "in_place": "in_place",
            "no_interactive": _TRANSLATED,
            "no_elementary": _TRANSLATED,
        },
    },
    ("connect", "test"): {"method": "connect_test", "args": {}},
    ("explore", "inventory"): {
        "method": "inventory",
        "args": {
            "rank": "rank",
            "limit": "limit",
            "all": "show_all",
            "include_elementary": "include_elementary",
        },
    },
    ("explore", "profile"): {
        "method": "profile",
        "args": {
            "objects": "objects",
            "refresh": "refresh",
            "use_project": "use_project",
            "check_cumulative": "check_cumulative",
            "target": "target",
            # --columns takes the literal "all" (argparse `choices=["all"]"),
            # translated to the engine's boolean `show_all_columns`.
            "columns": _TRANSLATED,
        },
    },
    ("explore", "relationships"): {
        "method": "relationships",
        "args": {
            "verify": "verify",
            "infer_by_overlap": "infer_by_overlap",
            "refresh": "refresh",
            "use_project": "use_project",
            "use_hosted_semantic_layer": "use_hosted_semantic_layer",
            "include_elementary": "include_elementary",
        },
    },
    ("explore", "map"): {
        "method": "map",
        "args": {
            "full": "full",
            "detail": "detail",
            "verify": "verify",
            "infer_by_overlap": "infer_by_overlap",
            "refresh": "refresh",
            "use_project": "use_project",
            "use_hosted_semantic_layer": "use_hosted_semantic_layer",
            "include_elementary": "include_elementary",
        },
    },
    ("explore", "diagram"): {
        "method": "diagram",
        "args": {"full": "full", "include_elementary": "include_elementary"},
    },
    ("explore", "lineage"): {
        "method": "lineage",
        "args": {
            "select": "select",
            "upstream": "upstream",
            "downstream": "downstream",
            "for_plan": "for_plan",
            # Read from the file into `for_plan_document`.
            "for_plan_file": _TRANSLATED,
            "compare": "compare",
            "feeds": "feeds",
            "columns": "columns",
            "column": "column",
            "json_paths": "json_paths",
            "full": "full",
        },
    },
    ("explore", "query"): {
        "method": ("query", "query_batch", "query_across"),
        "args": {
            "sql": _TRANSLATED,
            "sql_file": _TRANSLATED,
            "no_auto_profile": _TRANSLATED,
            # Comma-separated and repeatable on the CLI, a list on the engine.
            "across": "targets",
            # The dbt dev target (#1133), not an `--across` dataset.
            "target": "target",
        },
    },
    ("explore", "shape"): {
        "method": "shape",
        "args": {
            "relation": "relation",
            "column": "column",
            "depth": "depth",
            "max_paths": "max_paths",
            "map_keys": "map_keys",
            "target": "target",
        },
    },
    ("explore", "cluster"): {
        "method": "cluster",
        "args": {
            "object": "obj",
            "features": "features",
            "k": "k",
            "no_auto_profile": _TRANSLATED,
        },
    },
    ("explore", "semantic"): {
        "method": ("semantic_list", "semantic_values", "semantic_query"),
        "args": dict.fromkeys(
            [
                "mode",
                "metrics",
                "metric",
                "for_dimension",
                "search",
                "undocumented",
                "full",
                "deployed",
                "group_by",
                "where",
                "order_by",
                "grain",
                "limit",
                "local",
                "api",
            ],
            _TRANSLATED,
        ),
    },
    ("transform", "init"): {
        "method": "init_project",
        "args": {
            "argument": _TRANSLATED,
            "layered_schemas": "layered_schemas",
            "in_place": "in_place",
            "orchestrator": "orchestrator",
        },
    },
    ("transform", "plan"): {
        "method": "plan",
        "args": {
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            "scaffold": "scaffold",
            "attribute_rows": "attribute_rows",
            "no_parse": "no_parse",
        },
    },
    ("transform", "apply"): {
        # Two engine methods behind one subcommand: a stored plan by id, and a
        # plan document carried in from another checkout. `--plan-file` picks
        # which, so the flag maps to the second method's parameter.
        "method": ("apply", "apply_plan_document"),
        "args": {
            "argument": _TRANSLATED,
            "plan_file": _TRANSLATED,
            "expect_digest": "expect_digest",
            "accept_population_change": "accept_population_change",
        },
    },
    ("transform", "build"): {
        "method": "build",
        "args": {
            "target": "target",
            "select": "select",
            "verify": "verify",
            "for_plan": "for_plan",
            # Read from the file into `for_plan_document`.
            "for_plan_file": _TRANSLATED,
            # An off switch the shim turns into a DependencyPolicy value.
            "no_install_deps": _TRANSLATED,
            "cold_deps": "cold_deps",
            "full_refresh": "full_refresh",
        },
    },
    ("transform", "export"): {
        "method": "export_plan",
        "args": {"argument": _TRANSLATED},
    },
    ("transform", "ground"): {"method": "ground", "args": {"argument": _TRANSLATED}},
    ("transform", "classify"): {
        "method": "classify",
        "args": {"argument": _TRANSLATED, "edits_file": _TRANSLATED},
    },
    ("transform", "preflight"): {
        "method": "preflight",
        "args": {"target": _TRANSLATED},
    },
    ("transform", "deps"): {"method": "deps", "args": {}},
    ("transform", "plans"): {"method": "plans", "args": {}},
    ("transform", "macro"): {"method": "macro", "args": {"argument": _TRANSLATED}},
    ("transform", "references"): {
        "method": "references",
        "args": {"names": "names", "kind": "kind", "full": "full", "usage": "usage"},
    },
    ("transform", "graph-check"): {
        "method": "graph_check",
        "args": {"graph_file": "graph_file", "full": "full"},
    },
    ("transform", "orchestration"): {
        "method": "orchestration",
        "args": {"action": "action", "component": "component"},
    },
    ("transform", "rename"): {
        "method": "rename",
        "args": {
            "kind": "kind",
            "old": "old",
            "new": "new",
            "edits_file": "edits_file",
        },
    },
    ("transform", "remove"): {
        "method": "remove",
        "args": {"kind": "kind", "name": "name", "edits_file": "edits_file"},
    },
    ("transform", "place"): {
        "method": "place",
        "args": {
            "argument": _TRANSLATED,
            "targets": "targets",
            "expr": "expression",
            "explain": "explain",
        },
    },
    ("transform", "declare"): {
        "method": "declare",
        "args": {
            "objects": "models",
            # The payload file is read by the shim; the engine takes its
            # `declarations` list.
            "edits_file": _TRANSLATED,
            "limit": "limit",
            "intent": "intent",
        },
    },
    ("transform", "repair"): {"method": "repair", "args": {"nodes": "nodes"}},
    ("transform", "test"): {
        "reason": (
            "two modes on one verb: --mutate is DexEngine.test_mutations (with "
            "--check-equivalence/--no-check-equivalence collapsing into its "
            "check_equivalence tri-state and --downstream/--no-downstream into "
            "its downstream tri-state, both asserted separately), while "
            "--scaffold is reachable as "
            "exmergo_dex_core.transform.commands.test_scaffold(engine, scaffold) "
            "and is not a DexEngine method"
        ),
    },
    ("transform", "compare"): {
        "method": "compare",
        "args": {
            "plan_id": "plan_id",
            "model": "model",
            "map": "column_mapping",
            "key": "key_columns",
            "accept_type": "accepted_type_changes",
            "target": "target",
            # Both read into one JSON text: the file form is read by the shim.
            "expect": "expectation",
            "expect_file": _TRANSLATED,
        },
    },
    ("semantic", "define"): {
        "method": "semantic_define",
        "args": {
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            # Named rather than `_TRANSLATED`: the payload is parsed on the way
            # in, but it lands on a parameter that is literally `definitions`,
            # so the map can assert the engine forwards it.
            "definitions_file": "definitions",
            "no_parse": "no_parse",
        },
    },
    ("semantic", "update"): {
        "method": "semantic_update",
        "args": {
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            # Named rather than `_TRANSLATED`: the payload is parsed on the way
            # in, but it lands on a parameter that is literally `definitions`,
            # so the map can assert the engine forwards it.
            "definitions_file": "definitions",
            "no_parse": "no_parse",
        },
    },
    ("semantic", "plan"): {
        "method": "semantic_plan",
        "args": {
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            # Named rather than `_TRANSLATED`: the payload is parsed on the way
            # in, but it lands on a parameter that is literally `definitions`,
            # so the map can assert the engine forwards it.
            "definitions_file": "definitions",
            "no_parse": "no_parse",
        },
    },
    ("semantic", "ossie"): {
        "method": ("semantic_ossie", "semantic_bridge"),
        "args": {
            "mode": "mode",
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            "from_metric_view": "source",
            "name": "name",
            "into": "into",
            "dataset_metrics": "dataset_metrics",
        },
    },
    ("semantic", "slayer"): {
        "method": "semantic_slayer",
        "args": {
            "mode": "mode",
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
        },
    },
    ("semantic", "cube"): {
        "method": "semantic_cube",
        "args": {
            "mode": "mode",
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
        },
    },
    ("semantic", "databricks"): {
        "method": ("semantic_databricks", "semantic_bridge"),
        "args": {
            "mode": "mode",
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
            "from_ossie": "source",
            "fact": "fact",
            "into": "into",
        },
    },
    ("semantic", "snowflake"): {
        "method": "semantic_snowflake",
        "args": {
            "mode": "mode",
            "argument": _TRANSLATED,
            "edits_file": _TRANSLATED,
        },
    },
    ("maintain", "snapshot"): {
        "method": "snapshot",
        "args": {
            "project_only": "project_only",
            "findings": "findings",
            "relations": "relations",
        },
    },
    ("maintain", "check"): {
        "method": "check",
        "args": {"objects": "objects", "include_elementary": "include_elementary"},
    },
    ("maintain", "schema"): {
        "method": "schema_drift",
        "args": {"objects": "objects", "include_elementary": "include_elementary"},
    },
    ("maintain", "volume"): {
        "method": "volume_drift",
        "args": {"objects": "objects", "include_elementary": "include_elementary"},
    },
    ("maintain", "grain"): {
        "method": "grain_drift",
        "args": {"objects": "objects", "include_elementary": "include_elementary"},
    },
    ("maintain", "shape"): {
        "method": "shape_drift",
        "args": {"objects": "objects"},
    },
    ("maintain", "semantic"): {
        "method": "semantic_drift",
        "args": {"objects": "objects"},
    },
    ("maintain", "verify"): {
        "method": "verify",
        "args": {
            "objects": "objects",
            "target": "target",
            "api": "api",
            "local": "local",
        },
    },
    ("maintain", "coverage"): {
        "method": "coverage",
        "args": {
            "objects": "objects",
            "full": "full",
            "mutate": "mutate",
            "max_models": "max_models",
            "target": "target",
        },
    },
    ("maintain", "incidents"): {
        "method": "incidents",
        "args": {"objects": "objects", "invocations": "invocations"},
    },
    ("maintain", "diagnose"): {
        "method": "diagnose",
        "args": {"objects": "objects", "invocations": "invocations"},
    },
    ("maintain", "reconcile"): {
        "method": "reconcile",
        "args": {
            "drift_class": "drift_class",
            "findings": "findings",
            "relations": "relations",
            "renames": "renames",
        },
    },
    ("demo", None): {
        "reason": (
            "creates a warehouse file on disk via demo/warehouse.py; not a "
            "command a library caller drives through DexEngine"
        ),
    },
    ("mirror", None): {"method": "mirror", "args": {}},
    ("procedure", None): {
        "reason": (
            "package text, not an engine operation: a library caller reads "
            "exmergo_dex_core.procedure.text() / .block() / .check() directly"
        ),
    },
    ("feedback", None): {
        "reason": (
            "reports the environment and issue links, not an engine operation: "
            "a library caller reads exmergo_dex_core.feedback.environment() and "
            ".bug_link() directly"
        ),
    },
    **{
        ("config", sub): {
            "reason": (
                "reads the committed .dex/config.yml before an engine can exist "
                "(config_commands.py); a host holding a DexConfig owns its config"
            ),
        }
        for sub in ("get", "validate", "set", "unset")
    },
}

# Dests every subcommand inherits from `_sub_connection_options()`, plus
# argparse's own `-h`/`--help`: engine-construction concerns, not per-command
# capability, so they are excluded from the per-subcommand comparison.
_CONNECTION_DESTS = {
    "connector",
    "path",
    "scope",
    "project",
    "dataset",
    "repo_root",
    # Where the configuration comes from (#2143): `config=` and `config_root=` on
    # `DexEngine.from_repo`, an engine-construction concern like --repo-root.
    "config_root",
    "confirm",
    "budget",
    "help",
    # The one-time cumulative-ceiling ask's two answers (#283), on every
    # subparser via `_sub_connection_options()` same as --budget.
    "session_ceiling",
    "no_session_ceiling",
    # Values-free mode (#591): an engine-construction concern like --budget, and
    # the per-call `result_mode` keyword is the library's spelling of it.
    "values_free",
}


def _find_subparsers_action(
    parser: argparse.ArgumentParser,
) -> argparse._SubParsersAction:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    raise AssertionError(f"no subparsers action on {parser.prog}")


def _subparser(
    parser: argparse.ArgumentParser, group: str, sub: str | None
) -> argparse.ArgumentParser:
    gp = _find_subparsers_action(parser).choices[group]
    if sub is None:
        return gp
    return _find_subparsers_action(gp).choices[sub]


def _own_dests(sp: argparse.ArgumentParser) -> set[str]:
    return {a.dest for a in sp._actions if a.dest not in _CONNECTION_DESTS}


def _all_group_subcommand_pairs() -> list[tuple[str, str | None]]:
    return [
        (group, sub)
        for group, subcommands in COMMAND_SURFACE.items()
        for sub in (subcommands or [None])
    ]


@pytest.mark.parametrize(
    "pair", _all_group_subcommand_pairs(), ids=lambda p: f"{p[0]} {p[1] or ''}".strip()
)
def test_every_subcommand_is_accounted_for_in_the_parity_map(pair):
    """A subcommand missing from `_SUBCOMMAND_PARITY` is exactly the failure
    mode #344 describes: added to the CLI, and nothing notices it was never
    given (or deliberately denied) a `DexEngine` equivalent."""

    assert pair in _SUBCOMMAND_PARITY, (
        f"{pair} has no entry in _SUBCOMMAND_PARITY: add a `DexEngine` method "
        "for it, or allowlist it there with a reason"
    )


@pytest.mark.parametrize(
    "pair", list(_SUBCOMMAND_PARITY), ids=lambda p: f"{p[0]} {p[1] or ''}".strip()
)
def test_every_mapped_subcommand_has_a_real_method_with_the_stated_capability(pair):
    spec = _SUBCOMMAND_PARITY[pair]
    if "reason" in spec:
        assert spec["reason"]
        return

    methods = spec["method"]
    methods = (methods,) if isinstance(methods, str) else methods
    signatures = []
    for name in methods:
        assert hasattr(DexEngine, name), f"DexEngine has no method {name!r} for {pair}"
        signatures.append(inspect.signature(getattr(DexEngine, name)))

    parser = _build_parser_for_test()
    actual_dests = _own_dests(_subparser(parser, pair[0], pair[1]))
    mapped_dests = set(spec["args"])
    assert actual_dests == mapped_dests, (
        f"{pair}: argparse has {actual_dests}, _SUBCOMMAND_PARITY maps "
        f"{mapped_dests}. A CLI flag with no entry could be silently dropped "
        "by every DexEngine method behind this subcommand"
    )

    for dest, kwarg in spec["args"].items():
        if kwarg is _TRANSLATED:
            continue
        assert any(kwarg in sig.parameters for sig in signatures), (
            f"{pair}: dest {dest!r} maps to {kwarg!r}, which is not a parameter "
            f"of {methods}"
        )


def _build_parser_for_test() -> argparse.ArgumentParser:
    from exmergo_dex_core.cli import _build_parser

    return _build_parser()


def test_maintain_check_accepts_an_object_scope_like_its_sibling_detectors():
    """The one concrete gap #344 named: `maintain check <objects>` reached the
    CLI, and `DexEngine.check()` dropped it on the floor rather than passing it
    through like `schema_drift`/`volume_drift`/`grain_drift`/`semantic_drift`."""

    assert "objects" in inspect.signature(DexEngine.check).parameters


@pytest.mark.parametrize(
    "flags,expected",
    [([], None), (["--check-equivalence"], True), (["--no-check-equivalence"], False)],
)
def test_the_equivalence_flag_pair_reaches_the_engine_as_one_tri_state(
    flags, expected, monkeypatch
):
    """`transform test` is a reason-only parity entry, so its one negating pair
    is checked here: absent means the connector decides, and either spelling
    overrides it, all through the one engine keyword."""

    from exmergo_dex_core.cli import _build_parser
    from exmergo_dex_core.transform import commands

    args = _build_parser().parse_args(["transform", "test", "--mutate", "fct", *flags])
    assert args.check_equivalence is expected

    seen: dict = {}

    def capture(engine, model, **kwargs):
        seen.update(kwargs, model=model)
        raise ValueError("captured")

    monkeypatch.setattr(commands, "test_mutations", capture)
    commands.cmd_test(args, engine=None)
    assert seen["model"] == "fct"
    assert seen["check_equivalence"] is expected

    with pytest.raises(SystemExit):
        _build_parser().parse_args(
            [
                "transform",
                "test",
                "--mutate",
                "fct",
                "--check-equivalence",
                "--no-check-equivalence",
            ]
        )


@pytest.mark.parametrize(
    "flags,expected",
    [([], None), (["--downstream"], True), (["--no-downstream"], False)],
)
def test_the_downstream_flag_pair_reaches_the_engine_as_one_tri_state(
    flags, expected, monkeypatch
):
    """Absent means the connector decides (on where it is free, opt-in where
    it bills), and either spelling overrides it, through one engine keyword."""

    from exmergo_dex_core.cli import _build_parser
    from exmergo_dex_core.transform import commands

    args = _build_parser().parse_args(["transform", "test", "--mutate", "fct", *flags])
    assert args.downstream is expected

    seen: dict = {}

    def capture(engine, model, **kwargs):
        seen.update(kwargs, model=model)
        raise ValueError("captured")

    monkeypatch.setattr(commands, "test_mutations", capture)
    commands.cmd_test(args, engine=None)
    assert seen["downstream"] is expected

    with pytest.raises(SystemExit):
        _build_parser().parse_args(
            ["transform", "test", "--mutate", "fct", "--downstream", "--no-downstream"]
        )


def test_transform_build_select_accepts_several_values_or_quoted(monkeypatch):
    """`transform build --select` accepts multiple space-separated selectors or a
    quoted list, joining them as dbt reads them (#1061)."""

    from exmergo_dex_core.cli import _build_parser
    from exmergo_dex_core.transform import commands

    parser = _build_parser()

    # Multiple space-separated values
    args = parser.parse_args(
        [
            "transform",
            "build",
            "--select",
            "stg_accounts",
            "stg_users",
            "stg_display_names",
        ]
    )
    assert args.select == ["stg_accounts", "stg_users", "stg_display_names"]

    # Quoted string value
    args_quoted = parser.parse_args(
        ["transform", "build", "--select", "stg_accounts stg_users"]
    )
    assert args_quoted.select == ["stg_accounts stg_users"]

    # Single value
    args_single = parser.parse_args(["transform", "build", "--select", "stg_accounts"])
    assert args_single.select == ["stg_accounts"]

    # Dispatch to build joins multiple values into space-separated string
    seen: dict = {}

    def capture(engine, **kwargs):
        seen.update(kwargs)
        raise ValueError("captured")

    monkeypatch.setattr(commands, "build", capture)

    with pytest.raises(ValueError, match="captured"):
        commands.cmd_build(args, engine=None)
    assert seen["select"] == "stg_accounts stg_users stg_display_names"

    seen.clear()
    with pytest.raises(ValueError, match="captured"):
        commands.cmd_build(args_quoted, engine=None)
    assert seen["select"] == "stg_accounts stg_users"

    monkeypatch.undo()

    # Direct library call with a sequence joins values as well
    seen.clear()

    def capture_project(engine, **kwargs):
        seen.update(kwargs)
        raise ValueError("captured_project")

    monkeypatch.setattr(commands, "_build_project", capture_project)
    with pytest.raises(ValueError, match="captured_project"):
        commands.build(None, select=["stg_accounts", "stg_users"])
    assert seen["select"] == "stg_accounts stg_users"

    seen.clear()
    with pytest.raises(ValueError, match="captured_project"):
        commands.build(None, select=("stg_accounts", "stg_users"))
    assert seen["select"] == "stg_accounts stg_users"


@pytest.mark.parametrize(
    "flags",
    [
        ["--key", "a,b,c"],
        ["--key", "a", "--key", "b", "--key", "c"],
    ],
)
def test_transform_compare_accepts_comma_separated_or_repeated_keys(flags, monkeypatch):
    from exmergo_dex_core.cli import _build_parser
    from exmergo_dex_core.transform import commands, refactor_compare

    args = _build_parser().parse_args(["transform", "compare", *flags])
    seen: dict = {}

    def capture(_engine, _plan_id, **kwargs):
        seen.update(kwargs)
        raise ValueError("captured")

    monkeypatch.setattr(refactor_compare, "compare", capture)
    commands.cmd_compare(args, engine=None)
    assert seen["key_columns"] == ["a", "b", "c"]


# --- the config file, as every command reads it -----------------------------------


def _committed(root, text: str) -> None:
    (root / ".dex").mkdir(parents=True, exist_ok=True)
    (root / ".dex" / "config.yml").write_text(text, encoding="utf-8")


def test_an_invalid_config_refuses_any_command_as_configuration(tmp_path, capsys):
    """Not `request`, which reads as this call's input being wrong, and not
    pydantic's text: the setting, its line, and the verb that lists the rest."""

    _committed(
        tmp_path,
        "connector: duckdb\nduckdb:\n  path: x.duckdb\nquery:\n  max_rows: lots\n",
    )
    rc = main(["--repo-root", str(tmp_path), "connect", "test"])
    payload = json.loads(capsys.readouterr().out)
    assert (rc, payload["status"], payload["reason"]) == (1, "error", "configuration")
    assert "line 5: query.max_rows" in payload["errors"][0]
    assert "dex config validate" in payload["errors"][0]


def test_a_config_that_does_not_parse_is_configuration_not_internal(tmp_path, capsys):
    _committed(tmp_path, "connector: [\n")
    main(["--repo-root", str(tmp_path), "connect", "test"])
    payload = json.loads(capsys.readouterr().out)
    assert payload["reason"] == "configuration"


def test_an_unknown_config_key_warns_on_every_command(tmp_path, capsys, duckdb_file):
    """A typo in a setting is otherwise a setting that silently does nothing."""

    _committed(
        tmp_path,
        f"connector: duckdb\nduckdb:\n  path: {duckdb_file}\n"
        "budget:\n  session_celing: 5\n",
    )
    rc = main(["--repo-root", str(tmp_path), "connect", "test"])
    payload = json.loads(capsys.readouterr().out)
    assert (rc, payload["status"]) == (0, "ok")
    assert (
        ".dex/config.yml line 5: budget.session_celing is not a setting dex reads, "
        "so it is ignored; did you mean budget.session_ceiling?"
    ) in payload["warnings"]
