"""`dex procedure`: the agent procedure, held once in the engine (#502).

Held here:

- The command answers with no project, no `.dex/config.yml`, no connector and no
  connection, in full and values-free mode alike, because it is what an agent
  reads before any of those exist.
- `--block` is exactly what `check` accepts as current, so a pasted block is
  recognized as current.
- `--check` reports each copy's status and never echoes a file's content, and
  any copy that is not current makes the envelope an error, so it gates CI.
- The text cannot cite a command or flag the CLI does not have, and its example
  declaration parses as a real payload. A renamed flag fails here, not in an
  agent's session.
- `--against-latest` warns where a newer release changed the procedure, never
  fails for it, and is the only form that sends a request (#1631).
"""

from __future__ import annotations

import argparse
import http.server
import json
import re
import threading
from pathlib import Path

import pytest

from exmergo_dex_core import procedure
from exmergo_dex_core.cli import COMMAND_SURFACE, _build_parser, main
from exmergo_dex_core.procedure import commands
from exmergo_dex_core.procedure import latest as latest_module
from exmergo_dex_core.semantic_declarations import Evidence, parse_declarations


def _run(argv: list[str], capsys) -> tuple[int, dict]:
    code = main(argv)
    out = capsys.readouterr().out
    assert out.count("\n") == 1, "exactly one envelope on stdout"
    return code, json.loads(out)


@pytest.fixture
def bare_dir(tmp_path, monkeypatch):
    """A directory with no project, no config, and no engine allowed to exist."""

    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DEX_RESULT_MODE", raising=False)

    def refuse(*_args, **_kwargs):
        raise AssertionError("dex procedure built an engine")

    monkeypatch.setattr("exmergo_dex_core.cli.DexEngine.from_repo", refuse)
    return tmp_path


def test_it_answers_with_nothing_configured(bare_dir, capsys):
    code, envelope = _run(["procedure"], capsys)
    assert code == 0 and envelope["status"] == "ok"
    data = envelope["data"]
    assert data["text"] == procedure.text()
    assert data["digest"] == procedure.digest()
    assert data["markers"] == {"begin": procedure.BEGIN, "end": procedure.END}
    assert "block" not in data and "copies" not in data
    assert data["text"].startswith("## Procedure\n")
    assert not list(bare_dir.iterdir()), "nothing is written"


def test_values_free_mode_is_allowed_and_stated(bare_dir, capsys, monkeypatch):
    monkeypatch.setenv("DEX_RESULT_MODE", "values_free")
    code, envelope = _run(["procedure"], capsys)
    assert code == 0
    assert envelope["data"]["result_mode"] == "values_free"


def test_the_block_is_what_check_calls_current(bare_dir, capsys):
    _, envelope = _run(["procedure", "--block"], capsys)
    pasted = "# Our project\n\nSome notes.\n\n" + envelope["data"]["block"]
    assert procedure.check(pasted) is procedure.CopyStatus.CURRENT
    (bare_dir / "CLAUDE.md").write_text(pasted, encoding="utf-8")
    code, envelope = _run(["procedure", "--check", "CLAUDE.md"], capsys)
    assert code == 0
    assert envelope["data"]["copies"] == [
        {
            "path": "CLAUDE.md",
            "status": "current",
            "detail": "matches this engine's procedure",
        }
    ]


def test_check_names_every_copy_that_is_not_current_and_never_echoes_it(
    bare_dir, capsys
):
    sentinel = "SENTINEL-PROJECT-SECRET-PROSE"
    stale = procedure.block().replace("Dex works in one loop", sentinel)
    (bare_dir / "stale.md").write_text(stale, encoding="utf-8")
    (bare_dir / "missing.md").write_text(f"# notes\n{sentinel}\n", encoding="utf-8")
    (bare_dir / "twice.md").write_text(procedure.block() * 2, encoding="utf-8")
    (bare_dir / "current.md").write_text(procedure.block(), encoding="utf-8")
    argv = ["procedure"]
    for name in ("current.md", "stale.md", "missing.md", "twice.md", "absent.md"):
        argv += ["--check", name]

    code, envelope = _run(argv, capsys)

    assert code == 1
    assert envelope["status"] == "error" and envelope["reason"] == "request"
    statuses = {row["path"]: row["status"] for row in envelope["data"]["copies"]}
    assert statuses == {
        "current.md": "current",
        "stale.md": "stale",
        "missing.md": "missing",
        "twice.md": "malformed",
        "absent.md": "absent",
    }
    assert len(envelope["errors"]) == 4
    assert sentinel not in json.dumps(envelope)
    # The refusal still carries the text to refresh the copies with.
    assert envelope["data"]["text"] == procedure.text()


def test_region_and_check_agree_on_marker_edge_cases():
    body = procedure.block()
    assert procedure.region(body) == procedure.text()
    assert procedure.check(procedure.END + "\n" + procedure.BEGIN) is (
        procedure.CopyStatus.MALFORMED
    )
    assert procedure.check(procedure.BEGIN) is procedure.CopyStatus.MALFORMED
    assert procedure.check("") is procedure.CopyStatus.MISSING


def test_the_package_ships_the_text():
    text = procedure.text()
    assert text.endswith("\n") and not text.endswith("\n\n")
    assert procedure.BEGIN not in text and procedure.END not in text, (
        "the text must not contain its own markers, or every copy is malformed"
    )


# --- --against-latest: did a newer release change the rules a copy follows ---

NEWER = "99.0.0"


@pytest.fixture
def copy_file(bare_dir, monkeypatch):
    """A copy current for a 1.2.3 engine, and the URLs a run asks for."""

    monkeypatch.setattr(commands, "_engine_version", lambda: "1.2.3")
    monkeypatch.delenv(latest_module.ROUTE_VARIABLE, raising=False)
    (bare_dir / "CLAUDE.md").write_text(procedure.block(), encoding="utf-8")
    return "CLAUDE.md"


def _serve(monkeypatch, *, version: str = NEWER, text: str | None = None) -> list[str]:
    asked: list[str] = []

    def get(url: str) -> bytes:
        asked.append(url)
        if url == latest_module.VERSION_URL:
            return json.dumps({"info": {"version": version}}).encode()
        return (procedure.text() if text is None else text).encode()

    monkeypatch.setattr(latest_module, "http_get", get)
    return asked


def _against_latest(capsys, *files: str) -> tuple[int, dict]:
    argv = ["procedure", "--against-latest"]
    for file in files:
        argv += ["--check", file]
    return _run(argv, capsys)


def test_without_the_flag_nothing_is_requested(copy_file, capsys, monkeypatch):
    asked = _serve(monkeypatch, text="## Procedure\n\nNew rules.\n")
    code, envelope = _run(["procedure", "--check", copy_file], capsys)
    assert code == 0 and asked == []
    assert envelope["data"]["copies"][0]["status"] == "current"
    assert "latest" not in envelope["data"]


def test_a_changed_procedure_reads_behind_and_only_warns(
    copy_file, capsys, monkeypatch
):
    newer = "## Procedure\n\nNew rules.\n"
    asked = _serve(monkeypatch, text=newer)
    code, envelope = _against_latest(capsys, copy_file)
    assert code == 0 and envelope["status"] == "ok" and not envelope["errors"]
    (row,) = envelope["data"]["copies"]
    assert row["status"] == "behind"
    assert (row["engine_version"], row["latest_version"]) == ("1.2.3", NEWER)
    assert row["digest"] == procedure.digest()
    assert row["latest_digest"] == envelope["data"]["latest"]["digest"]
    assert row["latest_digest"] != row["digest"]
    (warning,) = envelope["warnings"]
    assert copy_file in warning and NEWER in warning and row["upgrade"] in warning
    assert asked == [
        latest_module.VERSION_URL,
        latest_module.PROCEDURE_URL.format(version=NEWER),
    ]


def test_an_older_version_alone_is_no_finding(copy_file, capsys, monkeypatch):
    _serve(monkeypatch)
    code, envelope = _against_latest(capsys, copy_file)
    assert code == 0 and not envelope["warnings"]
    assert envelope["data"]["copies"][0]["status"] == "current"
    assert envelope["data"]["latest"] == {
        "version": NEWER,
        "digest": procedure.digest(),
    }


def test_an_engine_ahead_of_the_release_is_not_behind(copy_file, capsys, monkeypatch):
    _serve(monkeypatch, version="1.2.2", text="## Procedure\n\nOld rules.\n")
    code, envelope = _against_latest(capsys, copy_file)
    assert code == 0 and not envelope["warnings"]
    assert envelope["data"]["copies"][0]["status"] == "current"


@pytest.mark.parametrize("reason", [latest_module.UNREACHABLE, latest_module.REFUSED])
def test_a_failed_lookup_is_unchecked_never_a_finding(
    copy_file, capsys, monkeypatch, reason
):
    def fail(_url: str) -> bytes:
        raise latest_module.LookupFailedError(reason)

    monkeypatch.setattr(latest_module, "http_get", fail)
    code, envelope = _against_latest(capsys, copy_file)
    assert code == 0 and envelope["status"] == "ok"
    (row,) = envelope["data"]["copies"]
    assert (row["status"], row["reason_code"]) == ("unchecked", reason)
    assert envelope["data"]["latest"]["reason_code"] == reason
    assert reason in envelope["warnings"][0]


def test_an_engine_with_no_version_is_unchecked(copy_file, capsys, monkeypatch):
    monkeypatch.setattr(commands, "_engine_version", lambda: "0.0.0")
    _serve(monkeypatch, text="## Procedure\n\nNew rules.\n")
    code, envelope = _against_latest(capsys, copy_file)
    assert code == 0
    (row,) = envelope["data"]["copies"]
    assert row["reason_code"] == latest_module.ENGINE_UNKNOWN


@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b"[]",
        b'{"info": {}}',
        b'{"info": {"version": "1.0.0/../x"}}',
        # Digits, but not the ones a tag is written with.
        '{"info": {"version": "\u0661.\u0662.\u0663"}}'.encode(),
        b"[" * 200_000,
    ],
    ids=["text", "list", "empty", "path", "other-digits", "nested"],
)
def test_an_answer_that_is_no_release_is_never_put_in_a_url(body):
    asked: list[str] = []

    def get(url: str) -> bytes:
        asked.append(url)
        return body

    found = latest_module.read_latest(get)
    assert found.reason_code == latest_module.UNREADABLE and found.digest is None
    assert asked == [latest_module.VERSION_URL]


def test_a_copy_stale_for_its_own_engine_still_fails(copy_file, capsys, monkeypatch):
    asked = _serve(monkeypatch, text="## Procedure\n\nNew rules.\n")
    stale = procedure.block().replace("Dex works in one loop", "Edited")
    Path("stale.md").write_text(stale, encoding="utf-8")
    code, envelope = _against_latest(capsys, "stale.md")
    assert code == 1 and asked == [], "it fails already, so nothing is asked"
    code, envelope = _against_latest(capsys, "stale.md", copy_file)
    assert code == 1 and len(envelope["errors"]) == 1
    statuses = [row["status"] for row in envelope["data"]["copies"]]
    assert statuses == ["stale", "behind"]


def test_the_flag_needs_a_file_to_compare(bare_dir, capsys, monkeypatch):
    asked = _serve(monkeypatch)
    code, envelope = _against_latest(capsys)
    assert code == 1 and envelope["reason"] == "request" and asked == []
    assert "--check" in envelope["errors"][0]


@pytest.mark.parametrize(("sent", "whole"), [(b"All of it", True), (b"All", False)])
def test_an_answer_cut_short_is_no_answer(sent, whole):
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", str(len(b"All of it")))
            self.end_headers()
            self.wfile.write(sent)

        def log_message(self, *args: object) -> None:
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Handler) as server:
        threading.Thread(target=server.handle_request, daemon=True).start()
        url = f"http://127.0.0.1:{server.server_port}/"
        if whole:
            assert latest_module.http_get(url) == sent
        else:
            with pytest.raises(latest_module.LookupFailedError) as failed:
                latest_module.http_get(url)
            assert failed.value.reason_code == latest_module.UNREACHABLE


@pytest.mark.parametrize("bundle", [None, "not a certificate"])
def test_an_unusable_ca_bundle_leaves_the_copy_unchecked(tmp_path, monkeypatch, bundle):
    path = tmp_path / "ca.pem"
    if bundle is not None:
        path.write_text(bundle, encoding="utf-8")
    monkeypatch.setattr("certifi.where", lambda: str(path))
    latest = latest_module.read_latest()
    assert latest == latest_module.Latest(reason_code=latest_module.UNREACHABLE)


def test_the_upgrade_hint_names_the_install_route(tmp_path, monkeypatch):
    monkeypatch.delenv(latest_module.ROUTE_VARIABLE, raising=False)
    monkeypatch.setattr(latest_module.sys, "prefix", str(tmp_path))
    assert "pip install -U exmergo-dex-core" in latest_module.upgrade_hint()
    (tmp_path / "uv-receipt.toml").write_text("", encoding="utf-8")
    assert "uv tool upgrade exmergo-dex-core" in latest_module.upgrade_hint()
    monkeypatch.setenv(latest_module.ROUTE_VARIABLE, "skill")
    assert "/plugin marketplace update exmergo" in latest_module.upgrade_hint()
    assert "npx skills add exmergo/dex" in latest_module.upgrade_hint()
    assert "pip" not in latest_module.upgrade_hint()


# --- the text cannot drift from the CLI it describes -----------------------

_BACKTICK = re.compile(r"`([^`\n]+)`")


def _subparsers(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return dict(action.choices)
    return {}


def _cited_commands() -> list[list[str]]:
    return [
        span.split()
        for span in _BACKTICK.findall(procedure.text())
        if span.startswith("dex ") and span != "dex <command>"
    ]


def test_every_cited_command_and_flag_exists():
    groups = _subparsers(_build_parser())
    cited = _cited_commands()
    assert len(cited) >= 10, "the procedure names its commands literally"
    problems: list[str] = []
    for tokens in cited:
        group = tokens[1]
        if group not in COMMAND_SURFACE:
            problems.append(f"{' '.join(tokens)}: no group {group!r}")
            continue
        parser = groups[group]
        rest = tokens[2:]
        if COMMAND_SURFACE[group] and not rest:
            continue  # the group named as a whole ("a `dex config` diff")
        if COMMAND_SURFACE[group]:
            if rest[0] not in COMMAND_SURFACE[group]:
                problems.append(f"{' '.join(tokens)}: no such subcommand")
                continue
            parser = _subparsers(parser)[rest[0]]
            rest = rest[1:]
        known = {opt for action in parser._actions for opt in action.option_strings}
        problems += [
            f"{' '.join(tokens)}: no flag {flag}"
            for flag in rest
            if flag.startswith("--") and flag not in known
        ]
    assert not problems, "\n".join(problems)


def test_the_example_declaration_is_a_valid_payload():
    match = re.search(r"```json\n(.*?)```", procedure.text(), re.DOTALL)
    assert match, "the procedure shows the payload a declaration travels in"
    payload = json.loads(match.group(1))
    assert {"edits", "declarations"} <= set(payload)
    parsed = parse_declarations(payload["declarations"])
    assert parsed and parsed[0].assumptions, "the example records an assumption"


def test_the_evidence_order_is_the_engines_tiers_strongest_first():
    text = procedure.text()
    ordered = re.findall(r"^\d\. `(\w+)`:", text, re.MULTILINE)
    assert ordered == [tier.value for tier in Evidence]


def test_the_vocabulary_it_teaches_is_the_engines():
    """An agent reading only CLAUDE.md learns the role and additivity values here
    (#492's first baseline: without them it wrote `ratio` and `count:games`), so
    they must be exactly the values the declaration parser accepts."""

    from exmergo_dex_core.semantic_declarations import Additivity, Role

    text = " ".join(procedure.text().split())
    roles = re.search(r"`role` is (.*?);", text).group(1)
    assert re.findall(r"`(\w+)`", roles) == [role.value for role in Role]
    additivity = re.search(r"`additivity` is (.*?);", text).group(1)
    assert re.findall(r"`(\w+)`", additivity) == [a.value for a in Additivity]
