"""The Dex component refuses by code (#1838).

The plan's load check reads the component's refusal from ``dg check defs``'s
output, where team code in the same process can print any line. So the
component reports a code from one table and identifier-shaped parameters, and
the check shows Dex's message for that code. These hold the component to the
table: every refusal it raises names a code the table defines, the template
rule's every problem has one, and the exception survives the round trips a
host puts it through.
"""

from __future__ import annotations

import ast
import pickle
from pathlib import Path

import pytest

import exmergo_dex_core
from exmergo_dex_core.orchestration_templates import (
    COMPONENT_REFUSALS,
    DexComponentError,
    TemplateProblem,
    decode_refusal,
    encode_refusal,
    refusal_from_line,
    render_refusal,
    store_backend_problem,
    store_credential_problem,
    store_credential_refusal,
)

#: Read as text, not imported: importing it needs the `[dagster]` extra, and
#: these checks run without it.
COMPONENT_SOURCE = Path(exmergo_dex_core.__file__).parent / "dagster" / "component.py"


def _raised_codes() -> list[tuple[int, object]]:
    """The first argument of each ``DexComponentError(...)`` the component
    builds, by line."""

    tree = ast.parse(COMPONENT_SOURCE.read_text(encoding="utf-8"))
    return [
        (node.lineno, node.args[0] if node.args else None)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "DexComponentError"
    ]


def test_every_refusal_the_component_raises_names_a_code_the_table_defines():
    raised = _raised_codes()
    assert raised, "the component raises no DexComponentError"
    for line, first in raised:
        if isinstance(first, ast.Constant):
            assert first.value in COMPONENT_REFUSALS, (line, first.value)
        elif isinstance(first, ast.IfExp):
            for branch in (first.body, first.orelse):
                assert isinstance(branch, ast.Constant), line
                assert branch.value in COMPONENT_REFUSALS, (line, branch.value)
        else:
            # `_refuse` passes a TemplateProblem's code; the store passes
            # `store_credential_refusal`'s. Both are held below.
            assert ast.unparse(first) in {"code", "problem.code"}, line


def test_every_template_problem_has_a_code():
    codes = {
        "block",
        "unclosed",
        "not_allowed",
        "env_name",
        "env_attribute",
        "file_key",
        "alias_cycle",
        "too_large",
        "too_deep",
    }
    assert codes <= set(COMPONENT_REFUSALS)
    # And the shared rule's docstring names no code the table lacks.
    for code in codes:
        assert f"``{code}``" in (TemplateProblem.__doc__ or "")


def test_an_unknown_code_is_a_programming_error():
    with pytest.raises(ValueError, match="no component refusal has the code"):
        DexComponentError("the token is abc123")


def test_the_exception_reads_as_its_bracket_then_its_message():
    raised = DexComponentError("schedule_unknown_model", name="ghost", line=38)
    assert str(raised) == (
        "[dex:schedule_unknown_model name=ghost line=38] dex_schedule.yml: model "
        "ghost (line 38) names a model the dbt project's manifest does not have"
    )
    assert raised.code == "schedule_unknown_model"
    assert raised.params == {"name": "ghost", "line": "38"}


def test_detail_reaches_the_message_and_never_the_bracket():
    raised = DexComponentError(
        "freshness_refused", detail="the token is abc123", kind="model", name="x"
    )
    assert raised.message.endswith(": the token is abc123")
    assert "abc123" not in encode_refusal(raised.code, raised.params)
    shown = refusal_from_line(str(raised))
    assert shown is not None
    assert "abc123" not in shown
    assert "withheld here" in shown


def test_the_exception_survives_pickling():
    raised = DexComponentError("target_is_dev", target="dev", dev_target="dev")
    again = pickle.loads(pickle.dumps(raised))  # noqa: S301 - our own bytes
    assert isinstance(again, DexComponentError)
    assert str(again) == str(raised)
    assert again.code == raised.code


def test_decoding_reads_only_the_bracket():
    assert decode_refusal("[dex:target_unnamed] anything") == ("target_unnamed", {})
    assert decode_refusal("[dex:no_such_code]") is None
    assert decode_refusal("free text [dex:target_unnamed]") is None
    assert decode_refusal("[dex:target_unnamed]trailing") is None


@pytest.mark.parametrize(
    ("value", "code"),
    [
        ({"password": "x"}, "store_option_credential"),
        ({"dsn_env": "not a name"}, "store_option_env_name"),
        ({"path": "postgres://u:p@h/db"}, "store_option_connection_string"),
        ({"nested": [{"token": "x"}]}, "store_option_credential"),
    ],
)
def test_the_store_rule_reports_a_code_and_keeps_its_wording(value, code):
    found = store_credential_refusal(value, "store")
    assert found is not None
    assert found[0] == code
    assert store_credential_problem(value, "store") == render_refusal(*found)
    # The value itself is never in the message.
    assert "u:p@h" not in render_refusal(*found)


def test_the_backend_rule_keeps_its_wording():
    assert store_backend_problem("postgres://u:p@h/db") == render_refusal(
        "store_backend_not_a_name"
    )
    assert store_backend_problem("filesystem") is None
    assert store_backend_problem("tenant+eu") is None


def test_the_longest_id_list_the_component_writes_is_read_back():
    ids = ",".join(f"model.{'p' * 180}.m{i}" for i in range(10))
    raised = DexComponentError(
        "schedule_ambiguous_model", name="orders", line=4, ids=ids
    )
    assert f"ids={ids}" in str(raised)
    assert refusal_from_line(str(raised)) == raised.message
