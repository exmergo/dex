"""Definitions written in dbt's latest YAML spec, one at a time (#2003).

There a semantic model is a set of keys in its model's own entry, and its metrics
a list in the same entry, so each edit is held to two things: what landed is what
was sent, and every other byte of the file is where the author left it.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.transform.semantic import parse_definition_payload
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

_OLDER = """\
semantic_models:
  - name: returns
    model: ref('returns')
    entities:
      - {name: return, type: primary, expr: id}
    measures:
      - {name: returned, agg: sum, expr: amount}

metrics:
  - name: returned
    label: Returned
    type: simple
    type_params: {measure: returned}
"""

_MAX_ORDER = "name: max_order\ntype: simple\nagg: max  # the largest\nexpr: amount\n"
_DOUBLED = "name: doubled\ntype: derived\nexpr: revenue * 2\ninput_metrics: [revenue]\n"
_OLDER_DOUBLED = (
    "name: doubled\nlabel: Doubled\ntype: derived\n"
    "type_params:\n  expr: revenue * 2\n  metrics: [{name: revenue}]\n"
)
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


@pytest.fixture
def project(dbt_project_dir: Path) -> Path:
    models = dbt_project_dir / "models"
    for name in ("orders", "customers", "returns"):
        (models / f"{name}.sql").write_text("select 1 as id\n", encoding="utf-8")
    (models / "orders.yml").write_text(_ORDERS, encoding="utf-8")
    return dbt_project_dir


def _run(argv: list[str], capsys) -> dict:
    main(argv)
    return json.loads(capsys.readouterr().out)


def _plan(project: Path, capsys, *definitions: dict, mode: str = "plan", parse=False):
    payload = project.parent / "definitions.json"
    payload.write_text(json.dumps({"definitions": definitions}), encoding="utf-8")
    argv = ["--repo-root", str(project.parent), "semantic", mode, "x"]
    argv += ["--definitions-file", str(payload), *([] if parse else ["--no-parse"])]
    return _run(argv, capsys)


def _apply(project: Path, capsys, *definitions: dict, **options) -> dict:
    envelope = _plan(project, capsys, *definitions, **options)
    assert envelope["status"] == "ok", envelope["errors"]
    applied = _run(["--repo-root", str(project.parent), "transform", "apply"], capsys)
    assert applied["status"] == "ok", applied["errors"]
    return envelope


def _refused(project: Path, capsys, *definitions: dict, **options) -> str:
    before = {p: p.read_bytes() for p in project.rglob("*.yml")}
    envelope = _plan(project, capsys, *definitions, **options)
    assert envelope["status"] == "error", envelope["data"]
    assert {p: p.read_bytes() for p in project.rglob("*.yml")} == before
    (error,) = envelope["errors"]
    return error


def _metric(content: str, **entry) -> dict:
    return {"kind": "metric", "content": content, **entry}


def _model(content: str, model: str, **entry) -> dict:
    return {"kind": "semantic_model", "model": model, "content": content, **entry}


def _delete(kind: str, name: str, **entry) -> dict:
    return {"kind": kind, "op": "delete", "name": name, **entry}


def _changed(text: str, old: str, new: str) -> str:
    assert text.count(old) == 1, f"fixture must hold {old!r} once"
    return text.replace(old, new)


def _read(project: Path, path: str = _PATH) -> str:
    return (project / path).read_text(encoding="utf-8")


# --- metrics ------------------------------------------------------------------


def test_a_new_metric_goes_under_its_model_as_sent(project: Path, capsys):
    envelope = _apply(project, capsys, _metric(_MAX_ORDER, model="orders"))

    assert envelope["data"]["defined"] == ["max_order"]
    assert envelope["data"]["updated"] == []
    assert (
        f"metric 'max_order' placed in {_PATH}, under model 'orders'"
        in envelope["warnings"]
    )
    last = "        denominator: order_count\n"
    assert _read(project) == _changed(
        _ORDERS,
        last,
        last + "      - name: max_order\n        type: simple\n"
        "        agg: max  # the largest\n        expr: amount\n",
    )


def test_a_first_metric_opens_the_list(project: Path, capsys):
    """With the semantic model it needs in the same payload, in either order."""

    count = "name: customer_total\nagg: count\nexpr: customer_id\n"
    envelope = _apply(
        project,
        capsys,
        _metric(count, model="customers"),
        _model(_CUSTOMERS, "customers"),
        mode="define",
    )
    assert envelope["data"]["defined"] == ["customer_total", "customers"]
    assert _read(project).endswith(
        "    description: One row per customer.\n"
        "    semantic_model: {enabled: true}\n"
        "    # when they joined\n"
        "    agg_time_dimension: signed_up_at\n"
        "    columns:\n"
        "      - name: customer_id\n"
        "        data_tests: [not_null]\n"
        "        entity:\n"
        "          type: primary\n"
        "          name: customer\n"
        "      - name: signed_up_at\n"
        "        granularity: day\n"
        "        dimension: {type: time}\n"
        "    metrics:\n"
        "      - name: customer_total\n"
        "        agg: count\n"
        "        expr: customer_id\n"
    )


def test_an_update_replaces_the_metric_where_it_is(project: Path, capsys):
    """No model and no path: the name finds it. Its neighbours' comments stay."""

    body = "name: revenue\nlabel: Net revenue\nagg: sum\nexpr: amount\n"
    envelope = _apply(project, capsys, _metric(body), mode="update")
    assert envelope["data"]["updated"] == ["revenue"]
    assert _read(project) == _changed(
        _ORDERS,
        "      - name: revenue\n        type: simple\n        agg: sum\n",
        "      - name: revenue\n        label: Net revenue\n        agg: sum\n",
    )


def test_a_removed_metric_leaves_its_neighbours(project: Path, capsys):
    envelope = _apply(project, capsys, _delete("metric", "aov"))
    assert envelope["data"]["removed"] == ["aov"]
    assert _read(project) == _changed(
        _ORDERS,
        "      - name: aov\n        type: ratio\n        numerator: revenue\n"
        "        denominator: order_count\n",
        "",
    )


def test_the_last_metric_takes_its_key(project: Path, capsys):
    _apply(
        project,
        capsys,
        *(_delete("metric", name) for name in ("aov", "revenue", "order_count")),
    )
    start = _ORDERS.index("    metrics:\n")
    end = _ORDERS.index("\n  # one row per customer")
    assert _read(project) == _ORDERS[:start] + _ORDERS[end:]


def test_a_removed_metric_that_is_still_read_is_refused(project: Path, capsys):
    error = _refused(project, capsys, _delete("metric", "revenue"))
    assert f"metric 'aov' in {_PATH} still reads metric 'revenue'" in error


def test_a_metric_of_any_other_type_can_name_no_model(project: Path, capsys):
    """dbt takes it in the top-level ``metrics:`` too, where one that reads
    metrics of several models reads best."""

    _apply(project, capsys, _metric(_DOUBLED))
    assert _read(project).startswith(_ORDERS)
    parsed = yaml.safe_load(_read(project))
    assert parsed["metrics"] == [yaml.safe_load(_DOUBLED)]

    # From there it is updated and removed by name, like any top-level entry.
    tripled = _changed(_DOUBLED, "* 2", "* 3")
    _apply(project, capsys, _metric(tripled), mode="update")
    assert yaml.safe_load(_read(project))["metrics"] == [yaml.safe_load(tripled)]
    _apply(project, capsys, _delete("metric", "doubled"))
    assert _read(project).rstrip() == _ORDERS.rstrip()


def test_that_metric_goes_under_a_model_that_is_named(project: Path, capsys):
    _apply(project, capsys, _metric(_DOUBLED, model="orders"))
    parsed = yaml.safe_load(_read(project))
    assert "metrics" not in parsed
    assert parsed["models"][0]["metrics"][-1] == yaml.safe_load(_DOUBLED)


@pytest.mark.parametrize(
    ("definition", "message"),
    [
        (_metric(_MAX_ORDER), 'as {"kind": "metric", "model": "<model>"'),
        (_metric("name: x\nexpr: amount\n"), '"model": "<model>"'),
        (_metric(_OLDER_DOUBLED, model="orders"), "which has no type_params"),
        (
            _metric("name: aov\ntype: simple\ntype_params: {measure: x}\n"),
            "'aov' is written under model 'orders'",
        ),
        (_metric(_MAX_ORDER, model="customers"), "with no semantic_model"),
        (
            _metric(_MAX_ORDER, model="ordrs", path="models/new.yml"),
            "no model named 'ordrs' found",
        ),
        (_metric(_MAX_ORDER, model="ordrs"), "no model named 'ordrs' found"),
        (_metric(_MAX_ORDER, model="returns"), "'returns' has no YAML entry"),
        (
            _metric(_MAX_ORDER, model="orders", path="models/else.yml"),
            f"has its YAML entry in '{_PATH}'",
        ),
        (
            _metric("name: revenue\nagg: max\n", model="customers"),
            "written under model 'orders'",
        ),
        (
            _metric("name: revenue\nagg: max\n", path="models/else.yml"),
            f"is declared in '{_PATH}'",
        ),
        (_delete("metric", "revenue", model="customers"), "under model 'orders'"),
        (_delete("metric", "aov", path="models/else.yml"), "drop the path"),
        (_metric(_MAX_ORDER, model=3), "model must be the name of a dbt model"),
    ],
    ids=[
        "simple with no model",
        "untyped with no model",
        "older body under a model",
        "older body for a nested metric",
        "model with no semantic model",
        "unknown model",
        "unknown model with no path",
        "model with no entry",
        "path away from the entry",
        "update under another model",
        "update at another path",
        "removal under another model",
        "removal at another path",
        "model that is no name",
    ],
)
def test_a_metric_that_has_no_such_place_is_refused(
    project: Path, capsys, definition: dict, message: str
):
    assert message in _refused(project, capsys, definition)


# --- semantic models ----------------------------------------------------------


def test_an_update_replaces_the_semantic_keys_and_nothing_else(project: Path, capsys):
    """``channel`` is left out, so it is no dimension now; what documents the
    columns, and the keys that did not change, stay as they were written."""

    body = (
        "semantic_model: {enabled: true}\nagg_time_dimension: ordered_at\n"
        "primary_entity: order\n"
        "derived_semantics:\n  dimensions:\n"
        "    - {name: is_large, type: categorical, expr: amount > 100}\n"
        "columns:\n  - {name: order_id, entity: {type: unique}}\n"
        "  - {name: ordered_at, granularity: day, dimension: {type: time}}\n"
    )
    envelope = _apply(project, capsys, _model(body, "orders"), mode="update")
    assert envelope["data"]["updated"] == ["orders"]
    text = _changed(
        _ORDERS,
        "        entity: primary\n",
        "        entity: {type: unique}\n",
    )
    text = _changed(
        text,
        "    agg_time_dimension: ordered_at\n",
        "    agg_time_dimension: ordered_at\n    primary_entity: order\n"
        "    derived_semantics:\n      dimensions:\n"
        "        - {name: is_large, type: categorical, expr: amount > 100}\n",
    )
    text = _changed(text, "        dimension: categorical\n", "")
    assert _read(project) == text


def test_restating_a_semantic_model_changes_nothing(project: Path, capsys):
    body = (
        "semantic_model:\n  enabled: true\nagg_time_dimension: ordered_at\ncolumns:\n"
        "  - {name: channel, dimension: categorical}\n"
        "  - {name: order_id, entity: primary}\n"
        "  - {name: ordered_at, granularity: day, dimension: {type: time}}\n"
    )
    envelope = _plan(project, capsys, _model(body, "orders"))
    assert envelope["status"] == "ok", envelope["errors"]
    assert envelope["data"]["unchanged"] == ["orders"]
    assert any("this plan changes nothing" in w for w in envelope["warnings"])


def test_a_model_with_no_entry_gets_one_where_the_path_says(project: Path, capsys):
    body = "semantic_model: true\ncolumns:\n  - {name: id, entity: primary}\n"
    path = "models/returns.yml"
    _apply(project, capsys, _model(body, "returns", path=path))
    assert _read(project) == _ORDERS
    assert yaml.safe_load(_read(project, path)) == {
        "version": 2,
        "models": [
            {
                "name": "returns",
                "semantic_model": True,
                "columns": [{"name": "id", "entity": "primary"}],
            }
        ],
    }


def test_a_model_that_no_file_builds_holds_no_semantics(project: Path, capsys):
    """dbt warns about the entry and ignores what it holds."""

    (project / "models" / "customers.sql").unlink()
    error = _refused(project, capsys, _model(_CUSTOMERS, "customers"))
    assert "semantic_model 'customers': no model named 'customers' found" in error

    # Nor is what it already holds worth an update, but it can be taken out.
    (project / "models" / "orders.sql").unlink()
    update = _metric("name: revenue\nagg: max\nexpr: amount\n")
    assert "no model named 'orders' found" in _refused(project, capsys, update)
    _apply(project, capsys, _delete("metric", "aov"))
    assert "aov" not in _read(project)


@pytest.mark.parametrize("path", [None, "models/new.yml"], ids=["entry", "no entry"])
def test_a_python_model_holds_semantics(project: Path, capsys, path: str | None):
    name = "customers" if path is None else "py_customers"
    (project / "models" / "customers.sql").unlink()
    (project / "models" / f"{name}.py").write_text(
        "def model(dbt, session):\n    return session.sql('select 1 as customer_id')\n",
        encoding="utf-8",
    )
    _apply(project, capsys, _model(_CUSTOMERS, name, path=path))
    models = yaml.safe_load(_read(project, path or _PATH))["models"]
    (entry,) = (m for m in models if m["name"] == name)
    assert entry["semantic_model"] == {"enabled": True}


@pytest.mark.parametrize("state", ["installed", "not installed", "one of two"])
def test_a_packages_model_holds_semantics(project: Path, capsys, state: str):
    """dbt reads a project's entry for one. Until every package is installed nothing
    says which models there are, so that is no reason to refuse."""

    (project / "models" / "customers.sql").unlink()
    declared = "packages:\n  - {package: acme/shop, version: 1.0.0}\n"
    if state == "one of two":
        # A git package has no name to look for, so only the count tells.
        declared += "  - {git: 'https://example.com/other.git', revision: v1}\n"
    (project / "packages.yml").write_text(declared, encoding="utf-8")
    if state != "not installed":
        models = project / "dbt_packages" / "shop" / "models"
        models.mkdir(parents=True)
        (models.parent / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
        built = "customers" if state == "installed" else "carts"
        (models / f"{built}.sql").write_text("select 1 as id\n", encoding="utf-8")
    _apply(project, capsys, _model(_CUSTOMERS, "customers"))
    entry = yaml.safe_load(_read(project))["models"][1]
    assert entry["semantic_model"] == {"enabled": True}

    if state == "installed":
        error = _refused(project, capsys, _model(_CUSTOMERS, "ghost", path=_PATH))
        assert "no model named 'ghost' found" in error


def _install_shop_customers(project: Path) -> None:
    """An installed package ``shop`` that builds ``customers``, in place of the
    project's own model."""

    (project / "models" / "customers.sql").unlink()
    (project / "packages.yml").write_text(
        "packages:\n  - {package: acme/shop, version: 1.0.0}\n", encoding="utf-8"
    )
    models = project / "dbt_packages" / "shop" / "models"
    models.mkdir(parents=True)
    (models.parent / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
    (models / "customers.sql").write_text("select 1 as id\n", encoding="utf-8")


def _disable_shop_customers(project: Path) -> None:
    with (project / "dbt_project.yml").open("a", encoding="utf-8") as handle:
        handle.write("models:\n  shop:\n    customers:\n      +enabled: false\n")


@pytest.mark.parametrize("mode", ["define", "plan"])
def test_a_package_model_the_project_disables_is_refused(
    project: Path, capsys, mode: str
):
    """dbt ignores an entry for it, as it does for a model nothing builds (#2221)."""

    _install_shop_customers(project)
    _disable_shop_customers(project)
    error = _refused(project, capsys, _model(_CUSTOMERS, "customers"), mode=mode)
    assert "model 'customers' comes from package 'shop'" in error
    assert "dbt_project.yml disables it" in error

    metric = _metric("name: customer_count\nagg: count\nexpr: customer_id\n")
    error = _refused(project, capsys, {**metric, "model": "customers"}, mode=mode)
    assert "dbt_project.yml disables it" in error


def test_a_disabled_package_models_entry_still_takes_a_removal(project: Path, capsys):
    """Taking a definition out is what the refusal asks for, so it goes through."""

    _install_shop_customers(project)
    _apply(project, capsys, _model(_CUSTOMERS, "customers"))
    _disable_shop_customers(project)

    envelope = _apply(project, capsys, _delete("semantic_model", "customers"))
    assert envelope["data"]["removed"] == ["customers"]
    entry = yaml.safe_load(_read(project))["models"][1]
    assert "semantic_model" not in entry


def test_a_named_semantic_model_is_found_by_its_own_name(project: Path, capsys):
    named = _changed(_ORDERS, "      enabled: true\n", "      name: orders_sm\n")
    (project / _PATH).write_text(named, encoding="utf-8")
    body = (
        "semantic_model: {name: orders_sm}\ncolumns: [{name: amount, entity: primary}]"
    )
    envelope = _apply(project, capsys, _model(body, "orders", name="orders_sm"))
    assert envelope["data"]["updated"] == ["orders_sm"]

    # Another name would drop the one the model holds with nothing saying so.
    other = _model("semantic_model: {name: sales}\n", "orders")
    error = _refused(project, capsys, other)
    assert "already holds semantic model 'orders_sm'" in error


def test_a_removal_keeps_the_models_documentation(project: Path, capsys):
    """Its metrics go in the same payload, and what is left of the file is a
    properties file with no semantics in it, which a plan can still hold."""

    metrics = [_delete("metric", n) for n in ("revenue", "order_count", "aov")]
    envelope = _apply(project, capsys, _delete("semantic_model", "orders"), *metrics)
    assert envelope["data"]["removed"] == ["aov", "order_count", "orders", "revenue"]
    entry = yaml.safe_load(_read(project))["models"][0]
    assert entry == {
        "name": "orders",
        "description": "One row per order.",
        "columns": [
            {
                "name": "order_id",
                "description": "The order key.",
                "data_tests": ["not_null", "unique"],
            },
            {"name": "ordered_at"},
            {"name": "channel"},
            {"name": "amount", "description": "Order value."},
        ],
    }
    assert "  # the order fact\n" in _read(project)
    assert "The order key.  # stable\n" in _read(project)


def test_a_removal_that_leaves_metrics_behind_is_refused(project: Path, capsys):
    error = _refused(
        project,
        capsys,
        _delete("semantic_model", "orders"),
        _delete("metric", "aov"),
    )
    assert "'revenue', 'order_count' under model 'orders'" in error
    assert "dbt ignores such metrics without a warning" in error


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("semantic_model: true\ndescription: x\n", "not description"),
        ("semantic_model: true\nmetrics: []\n", "not metrics"),
        ("name: orders\nmodel: ref('orders')\n", "not model, name"),
        ("agg_time_dimension: ordered_at\n", "content needs `semantic_model"),
        ("semantic_model: {enabled: false}\n", "content needs `semantic_model"),
        ("semantic_model: {name: 3}\n", "needs a name that is text"),
        ("semantic_model: true\ncolumns: {a: 1}\n", "columns must be a list"),
        ("semantic_model: true\ncolumns: [a]\n", "each column needs a name"),
        (
            "semantic_model: true\ncolumns:\n"
            "  - {name: a, entity: primary}\n  - {name: a, entity: foreign}\n",
            "column 'a' is listed twice",
        ),
        (
            "semantic_model: true\ncolumns: [{name: a, data_tests: [unique]}]\n",
            "column 'a' holds only entity, dimension, granularity here, not data_tests",
        ),
        ("semantic_model: true\ncolumns: [{name: a}]\n", "and states none"),
    ],
)
def test_a_semantic_model_holds_only_its_own_keys(body: str, message: str):
    with pytest.raises(EditValidationError, match=r"definitions\[0\]") as refused:
        parse_definition_payload([_model(body, "orders")])
    assert message in str(refused.value)


def test_a_semantic_model_in_this_spec_has_to_name_its_model():
    entry = {"kind": "semantic_model", "content": "semantic_model: true\n"}
    with pytest.raises(EditValidationError, match='"model": "<model>"'):
        parse_definition_payload([entry])
    with pytest.raises(EditValidationError, match="names 'x' but the content defines"):
        parse_definition_payload([_model("semantic_model: true\n", "orders", name="x")])


def test_an_older_body_for_a_nested_semantic_model_is_refused(project: Path, capsys):
    older = {
        "kind": "semantic_model",
        "content": "name: orders\nmodel: ref('orders')\n",
    }
    error = _refused(project, capsys, older)
    assert "send its semantic keys alone, with that `model` beside" in error


def test_one_payload_holds_one_semantic_model_for_a_model(project: Path, capsys):
    error = _refused(
        project,
        capsys,
        _model("semantic_model: {name: a}\n", "customers"),
        _model("semantic_model: {name: b}\n", "customers"),
    )
    assert "names two for it: 'a' and 'b'" in error


def test_a_body_with_an_anchor_is_refused():
    """Its keys are placed one by one, and an alias would lose what it names."""

    body = (
        "semantic_model: true\ncolumns:\n"
        "  - {name: a, dimension: &d {type: time}}\n  - {name: b, dimension: *d}\n"
    )
    with pytest.raises(EditValidationError, match="uses YAML anchors or aliases"):
        parse_definition_payload([_model(body, "orders")])


def test_the_suggested_payload_is_one_that_works():
    body = "semantic_model: true\n"
    with pytest.raises(EditValidationError, match='"kind": "semantic_model", "model"'):
        parse_definition_payload([_metric(body, model="orders")])


def test_what_dbt_ignored_is_replaced_with_a_note(project: Path, capsys):
    """No read lists it, so a definition over it would pass for a new one."""

    ghost = "    metrics:\n      - {name: heads, agg: max, expr: customer_id}\n"
    (project / _PATH).write_text(_ORDERS + ghost, encoding="utf-8")
    heads = "name: heads\nagg: count\nexpr: customer_id\n"
    envelope = _plan(
        project,
        capsys,
        _model(_CUSTOMERS, "customers"),
        _metric(heads, model="customers"),
        mode="define",
    )
    assert envelope["status"] == "ok", envelope["errors"]
    (note,) = [w for w in envelope["warnings"] if "which dbt ignored" in w]
    assert note.startswith("metric 'heads' replaces what model 'customers'")

    off = _changed(_ORDERS, "enabled: true", "enabled: false")
    (project / _PATH).write_text(off, encoding="utf-8")
    envelope = _plan(project, capsys, _model("semantic_model: true\n", "orders"))
    (note,) = [w for w in envelope["warnings"] if "which dbt ignored" in w]
    assert "agg_time_dimension, column 'order_id'" in note


def test_an_ignored_metric_can_be_removed_by_naming_its_model(project: Path, capsys):
    """The way out the refusal for a metric with no semantic model gives."""

    ghost = "    metrics:\n      - {name: ghost, agg: max, expr: customer_id}\n"
    (project / _PATH).write_text(_ORDERS + ghost, encoding="utf-8")
    error = _refused(
        project, capsys, _metric("name: x\nagg: max\nexpr: a\n", model="customers")
    )
    assert "a delete for each metric that names this `model`" in error
    _apply(project, capsys, _delete("metric", "ghost", model="customers"))
    assert _read(project) == _ORDERS
    error = _refused(project, capsys, _delete("metric", "none", model="customers"))
    assert "nothing to remove" in error


def test_a_scalar_time_dimension_is_written_with_a_warning(project: Path, capsys):
    """dbt parses it and drops the granularity, so nothing else would say so."""

    body = (
        "semantic_model: true\ncolumns:\n"
        "  - {name: customer_id, entity: primary}\n"
        "  - {name: joined, granularity: day, dimension: time}\n"
    )
    envelope = _apply(project, capsys, _model(body, "customers"))
    assert any("column 'joined'" in w for w in envelope["warnings"])
    column = yaml.safe_load(_read(project))["models"][1]["columns"][1]
    assert column == {"name": "joined", "granularity": "day", "dimension": "time"}


def test_nothing_is_derived_for_a_model_the_payload_speaks_for(
    project: Path, capsys, monkeypatch
):
    """A declared mart gets a derived semantic model in the older spelling. For a
    model whose semantics this payload writes or removes, that would be a second
    one, or the one just taken out."""

    from exmergo_dex_core.transform import semantic_hook

    asked: list[set[str]] = []

    def derive(_engine, _view, edits, models, **_options):
        asked.append(set(models))
        return semantic_hook.Outcome(edits=edits)

    monkeypatch.setattr(semantic_hook, "derive", derive)
    for definition in (
        _metric(_MAX_ORDER, model="orders"),
        _metric("name: revenue\nagg: max\nexpr: amount\n"),
        _delete("metric", "aov"),
        _model("semantic_model: true\n", "orders"),
    ):
        assert _plan(project, capsys, definition)["status"] == "ok"
    assert asked == [{"customers"}] * 4


# --- the two spellings in one project -----------------------------------------


@pytest.fixture
def both(project: Path) -> Path:
    (project / "models" / "returns_semantic.yml").write_text(_OLDER, encoding="utf-8")
    return project


def test_a_new_definition_goes_to_the_file_in_its_own_spelling(both: Path, capsys):
    older = "models/returns_semantic.yml"
    _apply(both, capsys, _metric(_OLDER_DOUBLED))
    assert _read(both) == _ORDERS
    assert "name: doubled" in _read(both, older)

    before = _read(both, older)
    _apply(both, capsys, _metric(_changed(_DOUBLED, "doubled", "twice")))
    assert _read(both, older) == before
    assert yaml.safe_load(_read(both))["metrics"][0]["name"] == "twice"


def test_neither_spelling_is_started_in_a_file_of_the_other(both: Path, capsys):
    older = "models/returns_semantic.yml"
    error = _refused(both, capsys, _metric(_DOUBLED, path=older))
    assert f"{older} is written in the older spelling" in error
    assert "a path to another file" in error

    returned = "name: returned\ntype: derived\nexpr: aov\ninput_metrics: [aov]\n"
    error = _refused(both, capsys, _metric(returned))
    assert "would rewrite it in dbt's latest YAML spec" in error

    # Nor are both started in one that holds neither.
    new = "models/new.yml"
    for pair in (
        [
            _metric(_DOUBLED, path=new),
            _metric(_OLDER_DOUBLED.replace("doubled", "xs"), path=new),
        ],
        [
            _metric(_OLDER_DOUBLED.replace("doubled", "xs"), path=new),
            _metric(_DOUBLED, path=new),
        ],
    ):
        assert f"{new} is written in" in _refused(both, capsys, *pair)


def test_a_project_in_the_other_spelling_says_so(project: Path, capsys):
    error = _refused(project, capsys, _metric(_OLDER_DOUBLED))
    assert f"{_PATH} is written in dbt's latest YAML spec" in error
    assert "with its `model` beside the content" in error

    (project / _PATH).write_text(_OLDER, encoding="utf-8")
    error = _refused(project, capsys, _metric(_DOUBLED))
    assert f"{_PATH} is written in the older spelling" in error


def test_a_file_in_both_takes_either(project: Path, capsys):
    (project / _PATH).write_text(f"{_ORDERS}\n{_OLDER}", encoding="utf-8")
    _apply(
        project,
        capsys,
        _metric(_DOUBLED),
        _metric(_OLDER_DOUBLED.replace("doubled", "xs")),
    )
    parsed = yaml.safe_load(_read(project))
    assert [m["name"] for m in parsed["metrics"]] == ["returned", "doubled", "xs"]


@pytest.mark.parametrize("path", [None, _PATH], ids=["no path", "path"])
@pytest.mark.parametrize("removal_first", [True, False], ids=["first", "last"])
def test_a_file_in_both_takes_either_whatever_the_payload_removes(
    project: Path, capsys, path: str | None, removal_first: bool
):
    """One removal can take the last older entry before another arrives, and the
    order of a payload means nothing."""

    older = f"{_ORDERS}\nmetrics:\n  - " + _OLDER_DOUBLED.replace("\n", "\n    ")
    (project / _PATH).write_text(older.rstrip() + "\n", encoding="utf-8")
    renamed = _OLDER_DOUBLED.replace("doubled", "xs")
    payload = [_metric(renamed, path=path), _delete("metric", "doubled")]
    _apply(project, capsys, *(reversed(payload) if removal_first else payload))
    parsed = yaml.safe_load(_read(project))
    assert parsed["metrics"] == [yaml.safe_load(renamed)]
    assert parsed["models"] == yaml.safe_load(_ORDERS)["models"]


def test_a_definition_goes_under_a_model_whatever_else_its_file_holds(
    project: Path, capsys
):
    """dbt takes one entry per model, so there is no other file to offer."""

    documented = f"models:\n  - name: returns\n    description: x\n\n{_OLDER}"
    (project / "models" / "returns.yml").write_text(documented, encoding="utf-8")
    body = "semantic_model: {name: sent_back}\ncolumns: [{name: id, entity: primary}]\n"
    _apply(project, capsys, _model(body, "returns"))
    parsed = yaml.safe_load(_read(project, "models/returns.yml"))
    assert parsed["models"][0]["semantic_model"] == {"name": "sent_back"}
    assert parsed["semantic_models"] == yaml.safe_load(_OLDER)["semantic_models"]


def test_a_new_entry_is_not_started_in_a_file_of_the_other_spelling(both, capsys):
    older = "models/returns_semantic.yml"
    body = "semantic_model: {name: sent_back}\ncolumns: [{name: id, entity: primary}]\n"
    error = _refused(both, capsys, _model(body, "returns", path=older))
    assert f"{older} is written in the older spelling" in error
    assert "a path to another file" in error


def test_a_name_declared_twice_is_not_guessed_at(project: Path, capsys):
    twice = _ORDERS.replace(
        "        data_tests: [not_null]\n",
        "        data_tests: [not_null]\n    semantic_model: true\n    metrics:\n"
        "      - {name: revenue, agg: sum, expr: customer_id}\n",
    )
    (project / _PATH).write_text(twice, encoding="utf-8")
    error = _refused(project, capsys, _delete("metric", "revenue"))
    assert "under model 'orders'" in error
    assert "under model 'customers'" in error


def test_a_model_entry_written_twice_is_no_place_to_write(project: Path, capsys):
    (project / "models" / "again.yml").write_text(
        "models:\n  - name: customers\n", encoding="utf-8"
    )
    error = _refused(project, capsys, _model(_CUSTOMERS, "customers"))
    assert "has more than one YAML entry" in error

    # Nor is an edit of what one of the two holds.
    (project / "models" / "again.yml").write_text(
        "models:\n  - name: orders\n", encoding="utf-8"
    )
    error = _refused(project, capsys, _delete("metric", "aov"))
    assert "has more than one YAML entry" in error


def test_a_top_level_definition_does_not_move_under_a_model(both: Path, capsys):
    body = "name: returned\nagg: sum\nexpr: amount\n"
    error = _refused(both, capsys, _metric(body, model="orders"))
    assert "is declared in a top-level block" in error


# --- layouts ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("    metrics:\n      # money in\n", "    metrics:\n\t# money in\n", "tabs"),
        ("version: 2\n", "version: 2\n---\n", "more than one YAML document"),
        ("agg: sum\n", "agg: &a sum\n", "anchors or aliases"),
        (
            "    description: One row per order.\n",
            "    versions: [{v: 1}]\n",
            "model 'orders' has versions",
        ),
    ],
    ids=["tabs", "documents", "anchor", "versions"],
)
def test_a_layout_that_cannot_be_edited_safely_is_refused(
    project: Path, capsys, old: str, new: str, message: str
):
    (project / _PATH).write_text(_changed(_ORDERS, old, new), encoding="utf-8")
    error = _refused(project, capsys, _metric(_MAX_ORDER, model="orders", path=_PATH))
    assert message in error


# --- dbt's own reading --------------------------------------------------------


def test_dbt_parses_what_is_written(project: Path, capsys):
    """Every kind of write in one plan, through dbt's parse."""

    models = project / "models"
    for name, sql in {
        "spine": "select cast('2026-01-01' as date) as date_day",
        "orders": "select 1 as order_id, current_date as ordered_at, 'web' as channel, "
        "2.0 as amount",
        "customers": "select 1 as customer_id, current_date as signed_up_at",
    }.items():
        (models / f"{name}.sql").write_text(f"{sql}\n", encoding="utf-8")
    (models / "spine.yml").write_text(
        "models:\n  - name: spine\n"
        "    time_spine: {standard_granularity_column: date_day}\n"
        "    columns: [{name: date_day, granularity: day}]\n",
        encoding="utf-8",
    )
    ratio = "name: per_head\ntype: ratio\nnumerator: revenue\ndenominator: heads\n"
    envelope = _plan(
        project,
        capsys,
        _model(_CUSTOMERS, "customers"),
        _metric("name: heads\nagg: count\nexpr: customer_id\n", model="customers"),
        _metric(_MAX_ORDER, model="orders"),
        _metric(ratio),
        _delete("metric", "aov"),
        parse=True,
    )
    assert envelope["status"] == "ok", envelope["errors"]
    assert not any("dbt parse skipped" in w for w in envelope["warnings"])

    # And it is dbt that refuses what dex leaves to it.
    unknown = _metric("name: x\nagg: summ\nexpr: amount\n", model="orders")
    envelope = _plan(project, capsys, unknown, parse=True)
    assert envelope["errors"][0].startswith("dbt parse failed")
