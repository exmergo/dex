"""What a code location can write into the dev build's refusal and its stdout (#1876).

Dagster's own duplicate-key refusal is named by its key; the same words raised
by a project file are that file's message, withheld like any other. What the
load writes to stdout, through ``print`` or a logging handler bound to stdout
before it (dbt's event logger), goes to stderr. No dbt and no fixture: the
errors are raised as Dagster and as a project file raise them.
"""

from __future__ import annotations

from pathlib import Path

import pytest

dg = pytest.importorskip("dagster")

from exmergo_dex_core.dagster import dev_build  # noqa: E402

HOSTILE = "Duplicate asset key: AssetKey(['words a team chose'])"


def _raised_by_project_file(project: Path, error: str) -> BaseException:
    """``error`` raised from a file under ``project``, as a team's defs module
    raises it."""

    source = project / "src" / "team" / "defs" / "team_assets.py"
    source.parent.mkdir(parents=True)
    text = f"import dagster as dg\n\nraise {error}({HOSTILE!r})\n"
    source.write_text(text, encoding="utf-8")
    try:
        exec(compile(text, str(source), "exec"), {})  # noqa: S102 - the test's own file
    except Exception as raised:
        return raised
    raise AssertionError("the project file did not raise")


def _dagsters_own_refusal() -> BaseException:
    @dg.asset(key=["stg_orders"])
    def first():
        return None

    @dg.asset(key=["stg_orders"])
    def second():
        return None

    try:
        dg.Definitions.validate_loadable(dg.Definitions(assets=[first, second]))
    except Exception as raised:
        return raised
    raise AssertionError("Dagster loaded two assets over one key")


@pytest.mark.parametrize("error", ["dg.DagsterInvalidDefinitionError", "RuntimeError"])
def test_duplicate_key_words_a_project_file_raises_are_withheld(tmp_path, error):
    raised = _raised_by_project_file(tmp_path, error)
    assert dev_build._dagster_duplicate_key(dev_build._chain(raised)) is None
    reason = dev_build._reason(raised, tmp_path)
    assert "words a team chose" not in reason
    assert "AssetKey" not in reason
    assert reason.startswith(
        f"{error.rsplit('.', 1)[-1]} at src/team/defs/team_assets.py line 3;"
    )
    assert "withheld" in reason


def test_the_words_wrapped_in_dagsters_own_error_type_are_still_withheld(tmp_path):
    # The type alone is not Dagster's refusal: where it was raised decides.
    raised = _raised_by_project_file(tmp_path, "dg.DagsterInvalidDefinitionError")
    try:
        raise dg.DagsterInvalidDefinitionError("Error loading defs") from raised
    except Exception as wrapper:
        assert dev_build._dagster_duplicate_key(dev_build._chain(wrapper)) is None


def test_dagsters_own_duplicate_key_refusal_is_named(tmp_path):
    raised = _dagsters_own_refusal()
    assert dev_build._dagster_duplicate_key(dev_build._chain(raised)) == (
        "AssetKey(['stg_orders'])"
    )
    assert dev_build._reason(raised, tmp_path) == (
        "duplicate asset key AssetKey(['stg_orders'])"
    )


def test_dagsters_refusal_behind_a_wrapper_is_named(tmp_path):
    # A component tree wraps the refusal in an error that only says where.
    inner = _dagsters_own_refusal()
    try:
        raise RuntimeError("while building defs") from inner
    except RuntimeError as outer:
        assert dev_build._reason(outer, tmp_path) == (
            "duplicate asset key AssetKey(['stg_orders'])"
        )


def test_a_virtual_environment_inside_the_project_does_not_hide_dagster(tmp_path):
    # A dg project often keeps its .venv in the project folder: Dagster is told
    # by its own package, so its refusal is named wherever it is installed.
    raised = _dagsters_own_refusal()
    dagster_root = Path(dg.__file__).resolve().parent
    assert dev_build._raised_by_dagster(raised)
    assert dev_build._reason(raised, dagster_root.parent) == (
        "duplicate asset key AssetKey(['stg_orders'])"
    )


def test_a_logging_handler_bound_to_stdout_writes_to_stderr_during_the_load(capsys):
    # dbt's event logger holds the stdout it was set up with, so a redirect of
    # sys.stdout alone lets its warnings through to the CLI's envelope.
    import logging
    import sys

    logger = logging.getLogger("dex_test_stdout_bound")
    handler = logging.StreamHandler(sys.stdout)
    logger.addHandler(handler)
    logger.propagate = False
    try:
        with dev_build._stdout_to(sys.stderr):
            logger.warning("a selector warning")
            print("a print")
        assert handler.stream is sys.stdout
        logger.warning("after the load")
    finally:
        logger.removeHandler(handler)
    captured = capsys.readouterr()
    assert "a selector warning" in captured.err
    assert "a print" in captured.err
    assert "a selector warning" not in captured.out
    assert "a print" not in captured.out
    assert "after the load" in captured.out


def test_a_file_handler_keeps_its_file(tmp_path, capsys):
    import logging
    import sys

    logger = logging.getLogger("dex_test_file_bound")
    handler = logging.FileHandler(tmp_path / "log.txt")
    logger.addHandler(handler)
    logger.propagate = False
    try:
        with dev_build._stdout_to(sys.stderr):
            logger.warning("to the file")
    finally:
        logger.removeHandler(handler)
        handler.close()
    assert "to the file" in (tmp_path / "log.txt").read_text(encoding="utf-8")
    assert "to the file" not in capsys.readouterr().err
