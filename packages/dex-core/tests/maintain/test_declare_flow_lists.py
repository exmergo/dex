"""`maintain reconcile` drops a column from a list written on one line (#2170)."""

from __future__ import annotations

import pytest

from exmergo_dex_core.dbt_project import DbtProjectView, SourceFile
from exmergo_dex_core.maintain.declare import DeclarationEdits, Placed, _joined

PATH = "models/staging/stg_customers.yml"
HEAD = "models:\n  - name: stg_customers\n    # about the columns\n    columns: "


def _dropped(listed: str, *columns: str) -> str:
    content = f"{HEAD}{listed}\n"
    view = DbtProjectView(
        root=".",
        project_name="p",
        profile_name="p",
        files={PATH: SourceFile(path=PATH, content=content, sha256="x")},
    )
    edits = DeclarationEdits(view, None)
    placed = edits.resolve("customers")
    assert isinstance(placed, Placed), placed
    for column in columns:
        assert edits.drop_column(placed, column) is None
    [edit] = edits.edits()
    assert edit.new_content.startswith(HEAD)
    return edit.new_content.removeprefix(HEAD).removesuffix("\n")


def test_a_dropped_column_leaves_the_others_on_its_line():
    listed = "[{name: id, tests: [unique]}, {name: a}]"

    assert _dropped(listed, "a") == "[{name: id, tests: [unique]}]"


@pytest.mark.parametrize("order", [("a", "b"), ("b", "a")])
def test_two_neighbours_can_claim_one_comma(order: tuple[str, str]):
    listed = "[{name: id}, {name: a}, {name: b}]"

    assert _dropped(listed, *order) == "[{name: id}, ]"


@pytest.mark.parametrize(
    ("listed", "kept"),
    [
        (
            "[\n      {name: a}\n      ,\n      {name: b}\n      ,\n      {name: id}]",
            "[\n      {name: id}]",
        ),
        (
            "[\n      {name: a}\n      , {name: b},\n      {name: id}]",
            "[\n      \n      {name: id}]",
        ),
    ],
    ids=["commas-on-their-own-lines", "a-comma-on-both-sides"],
)
def test_two_neighbours_dropped_from_an_uneven_list(listed: str, kept: str):
    assert _dropped(listed, "a", "b") == kept


def test_only_removals_that_overlap_are_joined():
    # An insertion inside a removal, and one entry removed twice, stay as they
    # are for `splice` to refuse.
    assert _joined([(4, 9, ""), (0, 5, "")]) == [(0, 9, "")]
    assert _joined([(0, 9, ""), (4, 6, "")]) == [(0, 9, "")]
    assert _joined([(0, 5, ""), (5, 9, "")]) == [(0, 5, ""), (5, 9, "")]
    assert _joined([(0, 5, ""), (3, 3, "x")]) == [(0, 5, ""), (3, 3, "x")]
    assert _joined([(0, 5, ""), (0, 5, "")]) == [(0, 5, ""), (0, 5, "")]
