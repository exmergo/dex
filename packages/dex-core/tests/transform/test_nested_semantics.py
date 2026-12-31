"""The writer behind a definition in dbt's latest YAML spec (#2003): the layouts it
edits, the ones it refuses, and the read-back that stops a wrong edit."""

from __future__ import annotations

import pytest
import yaml

from exmergo_dex_core.transform import nested_semantics
from exmergo_dex_core.transform.validate import EditValidationError

_ORDERS = """\
version: 2

models:
  # the order fact
  - name: orders
    description: One row per order.
    semantic_model:
      enabled: true
    agg_time_dimension: ordered_at
    # one entry per column
    columns:
      - name: order_id
        description: The order key.  # stable
        data_tests: [not_null, unique]
        entity: primary
      - name: ordered_at
        granularity: day
        dimension: {type: time}
      - name: channel
        # how it was placed
        dimension: categorical
      - name: amount
        description: Order value.
    metrics:
      # money in
      - name: revenue
        type: simple
        agg: sum
        expr: amount
      # volume
      - name: order_count
        type: simple
        agg: count
        expr: order_id
      - name: aov
        type: ratio
        numerator: revenue
        denominator: order_count

  # one row per customer
  - name: customers
    description: One row per customer.
    columns:
      - name: customer_id
        data_tests: [not_null]
"""

_PATH = "models/orders.yml"

_MAX_ORDER = "name: max_order\ntype: simple\nagg: max  # the largest\nexpr: amount\n"
_CUSTOMERS = """\
semantic_model: {enabled: true}
# when they joined
agg_time_dimension: signed_up_at
columns:
  - name: customer_id
    entity:
      type: primary
      name: customer
  - {name: signed_up_at, granularity: day, dimension: {type: time}}
"""

_HEAD = "models:\n  - name: orders\n    semantic_model: true\n"
_FLOW_ENTRY = "models: [{name: orders, semantic_model: true}]\n"
_FLOW_METRICS = _HEAD + "    metrics: [{name: a, agg: sum}]\n"
_FLOW_COLUMNS = _HEAD + "    columns: [{name: id, entity: primary}]\n"
_FLOW_COLUMN = _HEAD + "    columns:\n      - {name: id, entity: primary}\n"
_DASH = "models:\n  - semantic_model: true\n    name: orders\n"


@pytest.mark.parametrize(
    ("text", "message"),
    [
        (_FLOW_ENTRY, "model 'orders' is written in flow style"),
        (_FLOW_COLUMNS, "columns of model 'orders' are written in flow style"),
        (_FLOW_COLUMN, "column 'orders.id' is written in flow style"),
        (_DASH, "'semantic_model' shares its line with the entry's dash"),
        ("models:\n  - name: other\n", "holds no entry for model 'orders'"),
    ],
)
def test_a_semantic_model_written_in_a_line_is_refused(text: str, message: str):
    with pytest.raises(EditValidationError, match="use a whole-file edit") as refused:
        nested_semantics.set_semantic_model("m.yml", text, "orders", "", {})
    assert message in str(refused.value)


def test_a_metric_list_written_in_a_line_is_refused():
    body = "name: b\nagg: sum\n"
    with pytest.raises(EditValidationError, match="is written in flow style"):
        nested_semantics.put_metric(
            "m.yml", _FLOW_ENTRY, "orders", body, yaml.safe_load(body)
        )
    with pytest.raises(EditValidationError, match="`metrics:` under the model is wri"):
        nested_semantics.put_metric(
            "m.yml", _FLOW_METRICS, "orders", body, yaml.safe_load(body)
        )
    text = _FLOW_METRICS.replace("[{name: a, agg: sum}]", "{name: a}")
    with pytest.raises(EditValidationError, match="is not a list"):
        nested_semantics.drop_metric("m.yml", text, "orders", "a")
    text = _FLOW_METRICS.replace("[{name: a, agg: sum}]", "\n      - {name: a}")
    with pytest.raises(EditValidationError, match="'b' is not a list item"):
        nested_semantics.drop_metric("m.yml", text, "orders", "b")


@pytest.mark.parametrize(
    "text",
    [
        "  metrics:\n  - name: a\n    agg: sum\n  description: x\n",
        "  metrics:\n  description: x\n",
        "  metrics:  # none yet\n  # soon\n  description: x\n",
        "  metrics: ~\n",
        "  description: x",
        "  metrics:\n  - {name: b, agg: max}\n",
    ],
    ids=["indentless", "null", "commented", "tilde", "no newline", "flow item"],
)
def test_the_layouts_people_write_are_edited(text: str):
    text = f"models:\n- name: orders\n  semantic_model: true\n{text}"
    body = "name: b\nagg: sum\ndescription: |\n  two\n\n  lines\n"
    parsed = yaml.safe_load(body)
    after = nested_semantics.put_metric("m.yml", text, "orders", body, parsed)
    entry = yaml.safe_load(after)["models"][0]
    assert entry["metrics"][-1] == parsed
    assert after.count("metrics:") == 1
    assert after.count("#") == text.count("#")
    before = yaml.safe_load(text)["models"][0]
    assert {k: v for k, v in entry.items() if k != "metrics"} == {
        k: v for k, v in before.items() if k != "metrics"
    }


@pytest.mark.parametrize("damage", ["what was sent", "the rest"])
def test_an_edit_that_landed_wrong_is_never_stored(monkeypatch, damage: str):
    """The read-back is what stands between a wrong span and the plan store."""

    real = nested_semantics.splice

    def wrong(text, edits):
        after = real(text, edits)
        if damage == "the rest":
            return after.replace("One row per order", "Two rows")
        return after.replace("agg: max", "agg: min")

    monkeypatch.setattr(nested_semantics, "splice", wrong)
    with pytest.raises(EditValidationError, match="did not write cleanly"):
        nested_semantics.put_metric(
            _PATH, _ORDERS, "orders", _MAX_ORDER, yaml.safe_load(_MAX_ORDER)
        )


def test_a_semantic_model_that_landed_wrong_is_never_stored(monkeypatch):
    parsed = yaml.safe_load(_CUSTOMERS)
    real = nested_semantics.splice
    for old, new in (
        ("agg_time_dimension: signed_up_at", "agg_time_dimension: x"),
        ("One row per customer", "x"),
    ):
        monkeypatch.setattr(
            nested_semantics,
            "splice",
            lambda text, edits, old=old, new=new: real(text, edits).replace(old, new),
        )
        with pytest.raises(EditValidationError, match="did not write cleanly"):
            nested_semantics.set_semantic_model(
                _PATH, _ORDERS, "customers", _CUSTOMERS, parsed
            )


def test_a_column_sent_over_several_lines_of_flow_yaml_is_placed():
    body = (
        "semantic_model: true\ncolumns: [\n"
        "  {name: customer_id, entity: {type: primary,\n"
        "name: customer}, dimension:\n  categorical}]\n"
    )
    parsed = yaml.safe_load(body)
    after = nested_semantics.set_semantic_model(
        _PATH, _ORDERS, "customers", body, parsed
    )
    column = yaml.safe_load(after)["models"][1]["columns"][0]
    assert column == {**parsed["columns"][0], "data_tests": ["not_null"]}


def test_a_column_that_does_not_open_with_its_name_is_placed():
    """Its first key shares the dash's line, and the dash is not part of it."""

    body = (
        "semantic_model: true\ncolumns:\n  - entity: primary\n    name: customer_id\n"
    )
    after = nested_semantics.set_semantic_model(
        _PATH, _ORDERS, "customers", body, yaml.safe_load(body)
    )
    assert after.endswith("        data_tests: [not_null]\n        entity: primary\n")


@pytest.mark.parametrize(
    "twice",
    [
        "    description: a\n    description: b\n",
        "    columns:\n      - name: id\n        quote: true\n        quote: false\n",
        "    metrics:\n      - {name: b, agg: sum, agg: max}\n",
    ],
    ids=["entry", "column", "metric"],
)
def test_a_key_written_twice_is_never_stored(twice: str):
    """YAML's parse keeps the last of the two, so the read-back would match."""

    text = _HEAD + twice
    body = "name: a\nagg: sum\n"
    with pytest.raises(EditValidationError, match="did not write cleanly"):
        nested_semantics.put_metric("m.yml", text, "orders", body, yaml.safe_load(body))


# A comment may sit at any indent, and one left of the list it is in reads, by
# indentation alone, as the end of the entry above it.
_LEFT = """\
models:
  - name: orders
    description: x
# keys
    columns:
      - name: order_id
  # the key
        data_tests: [not_null]
    semantic_model: true
    metrics:
      - name: revenue
# in cents
        agg: sum
        expr: amount
      - name: heads
        agg: count
"""


def test_a_comment_left_of_an_entry_does_not_end_it():
    after = nested_semantics.ensure_entry("m.yml", _LEFT, "customers")
    assert after == _LEFT + "  - name: customers\n"

    body = "name: revenue\nlabel: R\nagg: sum\nexpr: amount\n"
    after = nested_semantics.put_metric(
        "m.yml", _LEFT, "orders", body, yaml.safe_load(body)
    )
    assert after.count("agg: sum") == 1
    assert after.count("label: R") == 1

    after = nested_semantics.drop_metric("m.yml", _LEFT, "orders", "revenue")
    assert after == _LEFT.replace(
        "      - name: revenue\n# in cents\n        agg: sum\n        expr: amount\n",
        "",
    )

    body = "semantic_model: true\ncolumns: [{name: made_on, dimension: categorical}]\n"
    after = nested_semantics.set_semantic_model(
        "m.yml", _LEFT, "orders", body, yaml.safe_load(body)
    )
    assert after == _LEFT.replace(
        "        data_tests: [not_null]\n",
        "        data_tests: [not_null]\n      - name: made_on\n"
        "        dimension: categorical\n",
    )


def test_a_removed_key_goes_with_its_own_lines_and_comments():
    """One left of the key is still inside it, and one below its value and deeper
    than the key is a note on it. A comment at the key's indent is its neighbour's."""

    text = (
        "models:\n  - name: orders\n    semantic_model:\n# on\n      enabled: true\n"
        "      # for finance\n    # what it is\n    description: x\n"
    )
    after = nested_semantics.set_semantic_model("m.yml", text, "orders", "", {})
    assert after == (
        "models:\n  - name: orders\n    # what it is\n    description: x\n"
    )


def test_blank_lines_that_are_part_of_a_value_stay_in_it():
    """``|+`` keeps the lines after its text, so an item goes below them."""

    text = (
        _HEAD
        + "    metrics:\n      - name: a\n        description: |+\n          x\n\n\n"
    )
    body = "name: b\nagg: sum\n"
    after = nested_semantics.put_metric(
        "m.yml", text, "orders", body, yaml.safe_load(body)
    )
    assert after == text + "      - name: b\n        agg: sum\n"


def test_an_entry_that_would_land_wrong_is_never_stored(monkeypatch):
    monkeypatch.setattr(
        nested_semantics,
        "_append_item",
        lambda text, _listed, _value: text.replace(
            "    columns:", "  - name: c\n    columns:"
        ),
    )
    with pytest.raises(EditValidationError, match="an entry for model 'c' did not"):
        nested_semantics.ensure_entry("m.yml", _LEFT, "c")
    monkeypatch.setattr(
        nested_semantics, "_append_item", lambda text, _listed, _value: f"{text} - ["
    )
    with pytest.raises(EditValidationError, match="produced invalid YAML"):
        nested_semantics.ensure_entry("m.yml", _LEFT, "c")


def test_a_comment_is_placed_once_with_the_key_it_is_about():
    """Reading a definition, changing a value and sending it back must not double
    its comments, and a body sent without them must not lose the file's."""

    text = _HEAD + "    # when\n    agg_time_dimension: a  # day\n"
    for body, landed in (
        ("semantic_model: true\n# when\nagg_time_dimension: b\n", "# when"),
        ("semantic_model: true\nagg_time_dimension: b\n", "# when"),
        ("# since May\nagg_time_dimension: b\nsemantic_model: true\n", "# since May"),
    ):
        after = nested_semantics.set_semantic_model(
            "m.yml", text, "orders", body, yaml.safe_load(body)
        )
        assert after == f"{_HEAD}    {landed}\n    agg_time_dimension: b\n"

    # A key that did not change keeps the file's own lines.
    body = "semantic_model: true\n# why\nagg_time_dimension: a\n"
    after = nested_semantics.set_semantic_model(
        "m.yml", text, "orders", body, yaml.safe_load(body)
    )
    assert after == text


def test_a_refused_removal_names_the_edit_that_can_empty_a_file():
    """A semantic edit refuses a file left with no semantics."""

    with pytest.raises(EditValidationError, match="transform plan --edits-file"):
        nested_semantics.set_semantic_model("m.yml", _FLOW_ENTRY, "orders", "", {})
    with pytest.raises(EditValidationError, match="transform plan --edits-file"):
        nested_semantics.drop_metric("m.yml", _FLOW_METRICS, "orders", "a")
