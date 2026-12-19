"""The three SKILL.md bodies: procedure first, and every pointer one a skill can open.

A body enters an agent's context only when the Skill tool loads it, and its
bundled reference files are read even less, so what a body says first decides
what an agent does (#489). Four properties are held here:

- Each body opens with the procedure, delimited by markers, and the text between
  them is exactly the engine's (#502), as is the copy in `AGENTS.md`. A change
  lands in `exmergo_dex_core/procedure/procedure.md` and
  `scripts/sync_procedure.py` carries it to every copy.
- Every `${CLAUDE_SKILL_DIR}` path a skill cites exists in that skill's directory.
  A broken pointer deletes guidance rather than moving it.
- No skill cites a repository-root document as though it could open it. A skill
  installed through `npx skills add exmergo/dex` has no `references/` beside it,
  so where a policy matters the body states its consequence instead.
- Each frontmatter fits the Agent Skills specification's caps, which the strictest
  directories and agents enforce.
- No skill file cites an issue number (#1742).
"""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SKILLS = ("explore", "transform", "maintain")

# Same reasoning as test_docs_policy.py: an installed wheel has no skills/ beside it.
pytestmark = pytest.mark.skipif(
    not (ROOT / "skills").is_dir(), reason="needs a repository checkout"
)

BEGIN = "<!-- dex:procedure:begin -->"
END = "<!-- dex:procedure:end -->"

SKILL_DIR_PATH = re.compile(r"\$\{CLAUDE_SKILL_DIR\}/([\w./-]+)")
# A bare `references/x.md`, not preceded by `${CLAUDE_SKILL_DIR}/` or by a URL
# path segment. Inside a skill that names the repository's root directory.
ROOT_REFERENCE = re.compile(r"(?<![/\w])references/[\w-]+\.md")
# `#1739` (not inside a word, an HTML entity or a URL path, and not a heading
# anchor such as `#2-setup`), the qualified `exmergo/dex#1739`, and an issue
# or pull request URL.
ISSUE_NUMBER = re.compile(
    r"(?<![\w&/])#\d+(?![\w-])"
    r"|(?<![\w./:-])[\w-]+/[\w.-]+#\d+\b"
    r"|github\.com/[\w.-]+/[\w.-]+/(?:issues|pull)/\d+"
)


def body(skill: str) -> str:
    return (ROOT / "skills" / skill / "SKILL.md").read_text(encoding="utf-8")


def skill_markdown(skill: str) -> dict[Path, str]:
    directory = ROOT / "skills" / skill
    return {
        path: path.read_text(encoding="utf-8")
        for path in sorted(directory.rglob("*.md"))
    }


def procedure(text: str) -> str:
    assert text.count(BEGIN) == 1 and text.count(END) == 1, (
        "a body carries exactly one procedure section between the markers"
    )
    start, end = text.index(BEGIN), text.index(END)
    assert start < end, "the procedure's begin marker comes before its end marker"
    return text[start + len(BEGIN) : end]


@pytest.mark.parametrize("skill", SKILLS)
def test_each_body_opens_with_the_procedure(skill: str):
    text = body(skill)
    procedure(text)
    after_frontmatter = text.split("\n---\n", 1)[1]
    first_section = after_frontmatter.index("\n## ")
    assert after_frontmatter.index(BEGIN) < first_section, (
        f"skills/{skill}/SKILL.md has a section before the procedure; the "
        "procedure is what an agent must read first"
    )


@pytest.mark.parametrize("skill", SKILLS)
def test_the_frontmatter_parses_as_yaml_with_a_string_description(skill: str):
    """`npx skills install` reads the frontmatter with a strict YAML parser. A
    `description` that is an unquoted plain scalar containing `: ` reads as a
    nested mapping there, and the skill silently fails to install (the 1.0.1
    fix). The descriptions are long and edited by hand (#233), so the parse is
    held here rather than discovered by the next installer."""

    import yaml

    text = body(skill)
    assert text.startswith("---\n"), f"skills/{skill}/SKILL.md opens with frontmatter"
    frontmatter = text.split("\n---\n", 1)[0].removeprefix("---\n")
    parsed = yaml.safe_load(frontmatter)
    assert isinstance(parsed, dict), "the frontmatter is a mapping"
    assert parsed.get("name") == skill
    description = parsed.get("description")
    assert isinstance(description, str) and description.strip(), (
        f"skills/{skill}/SKILL.md's description is one string, not a mapping or empty"
    )


# The Agent Skills specification's caps, in code points (what `skills-ref validate`
# and `len()` both count).
DESCRIPTION_CAP = 1024
COMPATIBILITY_CAP = 500


@pytest.mark.parametrize("skill", SKILLS)
def test_the_frontmatter_fits_the_agent_skills_caps(skill: str):
    """The specification caps `description` at 1,024 characters and the strictest
    consumers enforce it: OpenAI's plugin portal rejects a longer one and
    awesome-copilot's `vally lint` fails it, while Codex, VS Code Copilot and
    SkillsMP cut it mid-word. Claude Code allows 1,536, so a description tuned only
    in Claude Code drifts past the cap without anything in this repo noticing.
    `compatibility` is optional and capped at 500."""

    import yaml

    frontmatter = body(skill).split("\n---\n", 1)[0].removeprefix("---\n")
    parsed = yaml.safe_load(frontmatter)
    description = parsed["description"]
    assert len(description) <= DESCRIPTION_CAP, (
        f"skills/{skill}/SKILL.md's description is {len(description)} characters; "
        f"the Agent Skills specification caps it at {DESCRIPTION_CAP}"
    )
    compatibility = parsed.get("compatibility", "")
    assert len(compatibility) <= COMPATIBILITY_CAP, (
        f"skills/{skill}/SKILL.md's compatibility is {len(compatibility)} "
        f"characters; the Agent Skills specification caps it at {COMPATIBILITY_CAP}"
    )


def test_every_procedure_copy_is_the_engines_text():
    """The procedure lives once, in the engine (#502). Every copy an agent reads
    (the three skill bodies and `AGENTS.md`) is held to it, and a failure names
    every stale copy at once rather than the first."""

    from exmergo_dex_core.procedure import text

    copies = [f"skills/{skill}/SKILL.md" for skill in SKILLS] + ["AGENTS.md"]
    stale = [
        relpath
        for relpath in copies
        if procedure((ROOT / relpath).read_text(encoding="utf-8")) != "\n" + text()
    ]
    assert not stale, (
        f"these copies of the procedure differ from the engine's text: {stale}. "
        "Edit packages/dex-core/src/exmergo_dex_core/procedure/procedure.md, then "
        "run `uv run --project packages/dex-core python scripts/sync_procedure.py`"
    )


def test_sync_procedure_writes_the_copies_with_lf_line_endings(tmp_path, monkeypatch):
    """`scripts/sync_procedure.py` refreshes a copy with `Path.write_text`, which
    on Windows translates every `\\n` to `\\r\\n` unless `newline="\\n"` is passed,
    rewriting all of `AGENTS.md` as CRLF rather than the eight lines that changed
    (#1599). `--check` and the test above read the copies back with `read_text`,
    which folds CRLF to `\\n`, so neither sees it. The translation is emulated
    here so the test holds on Linux too: a `write_text` with no `newline` writes
    CRLF, as Windows would."""

    spec = importlib.util.spec_from_file_location(
        "sync_procedure", ROOT / "scripts" / "sync_procedure.py"
    )
    sync = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sync)

    relpath = "AGENTS.md"
    current = (ROOT / relpath).read_text(encoding="utf-8")
    start, end = current.index(BEGIN) + len(BEGIN), current.index(END)
    stale = current[:start] + "\nstale\n" + current[end:]
    copy = tmp_path / relpath
    copy.write_bytes(stale.encode("utf-8"))
    monkeypatch.setattr(sync, "ROOT", tmp_path)
    monkeypatch.setattr(sync, "COPIES", (relpath,))

    posix_write_text = Path.write_text

    def windows_write_text(self, data, encoding=None, errors=None, newline=None):
        # Text mode with newline=None writes os.linesep, "\r\n" on Windows.
        if newline is None:
            data, newline = data.replace("\n", "\r\n"), "\n"
        return posix_write_text(self, data, encoding, errors, newline)

    monkeypatch.setattr(Path, "write_text", windows_write_text)

    assert sync.main([]) == 0
    written = copy.read_bytes()
    assert b"\r" not in written, "the refreshed copy keeps LF line endings"
    refreshed = current[:start] + "\n" + sync.text() + current[end:]
    assert written.decode("utf-8") == refreshed, (
        "a refresh changes only the lines between the procedure markers"
    )


@pytest.mark.parametrize("skill", SKILLS)
def test_every_cited_skill_path_exists(skill: str):
    directory = ROOT / "skills" / skill
    missing = [
        f"{path.relative_to(ROOT)}: ${{CLAUDE_SKILL_DIR}}/{target}"
        for path, text in skill_markdown(skill).items()
        for target in SKILL_DIR_PATH.findall(text)
        if not (directory / target).exists()
    ]
    assert not missing, "a skill cites a file it does not ship:\n  " + "\n  ".join(
        missing
    )


@pytest.mark.parametrize("skill", SKILLS)
def test_every_shipped_reference_is_cited_by_the_body(skill: str):
    """A reference file nothing points at is one no agent will ever open."""

    text = body(skill)
    uncited = [
        path.name
        for path in sorted((ROOT / "skills" / skill / "references").glob("*.md"))
        if f"${{CLAUDE_SKILL_DIR}}/references/{path.name}" not in text
    ]
    assert not uncited, f"skills/{skill}/SKILL.md never cites: {uncited}"


@pytest.mark.parametrize(
    ("text", "cites"),
    [
        ("(#1739)", True),
        ("see #1739.", True),
        ("exmergo/dex#1739", True),
        ("https://github.com/exmergo/dex/issues/1739", True),
        ("https://github.com/exmergo/dex/pull/1739", True),
        ("[setup](#2-setup)", False),
        ("[a](#dex_freshness-a-time-columns-freshness)", False),
        ("&#39;", False),
        ("https://example.com/docs#1739", False),
        ("https://github.com/exmergo/dex#1739", False),
    ],
)
def test_the_issue_number_pattern(text: str, cites: bool):
    assert bool(ISSUE_NUMBER.search(text)) is cites


@pytest.mark.parametrize("skill", SKILLS)
def test_no_skill_cites_an_issue_number(skill: str):
    """A skill tells an agent what to do, not when it shipped. An issue number
    gives an installed agent nothing to open and dates the text, so the history
    stays in commits and pull requests. A heading anchor holds no `#` followed
    by digits, so this catches only an issue reference."""

    offenders = [
        f"{path.relative_to(ROOT)}:{line_no}: {line.strip()}"
        for path, text in skill_markdown(skill).items()
        for line_no, line in enumerate(text.splitlines(), start=1)
        if ISSUE_NUMBER.search(line)
    ]
    assert not offenders, (
        "a skill cites an issue number. Say what the behaviour is and leave the "
        "issue to the commit and the pull request.\n  " + "\n  ".join(offenders)
    )


@pytest.mark.parametrize("skill", SKILLS)
def test_no_skill_cites_a_repository_root_document(skill: str):
    offenders = [
        f"{path.relative_to(ROOT)}:{line_no}: {line.strip()}"
        for path, text in skill_markdown(skill).items()
        for line_no, line in enumerate(text.splitlines(), start=1)
        if ROOT_REFERENCE.search(line) or "engine repository" in line
    ]
    assert not offenders, (
        "a skill cites a repository-root document it cannot open once installed. "
        "Cite a file under ${CLAUDE_SKILL_DIR}, give an absolute URL meant for a "
        "human, or state the policy's consequence instead.\n  " + "\n  ".join(offenders)
    )
