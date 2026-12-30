"""`transform rename` / `transform remove`: the whole change, or none of it.

The first test is the issue's own acceptance case. The rest are the refusals, and
they carry the weight: this command's value is not that it can rewrite five files,
it is that it will not rewrite four of them. Each refusal is a way the reference
report can fall short of complete, and acting on a short report is the quiet
failure the whole feature exists to prevent.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from exmergo_dex_core.cli import main
from exmergo_dex_core.dbt_project import EditOp, load
from exmergo_dex_core.transform.plans import EditKind, PlanEdit
from exmergo_dex_core.transform.propagate import (
    PropagationRefusedError,
    SourceColumn,
    propagate,
)


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def project(tmp_path: Path) -> Path:
    """A chain deep enough for a rename to have somewhere to go wrong.

    `stg_orders` -> `int_orders` -> three marts, plus a `stg_customers` that
    carries a column of the same name in a different lineage. That last part is
    the point of the fixture: a project-wide rename would rewrite it, and a
    lineage-scoped one must not.
    """

    root = tmp_path / "shop"
    _write(
        root / "dbt_project.yml",
        'name: shop\nprofile: shop\nversion: "1.0"\n'
        "model-paths: [models]\n"
        "vars:\n  using_department: true\n",
    )
    _write(
        root / "models/staging/stg_orders.sql",
        "select\n"
        "    order_id,          -- the natural key\n"
        "    customer_id,\n"
        "    amount\n"
        "from {{ source('raw', 'orders') }}\n",
    )
    _write(
        root / "models/staging/stg_customers.sql",
        "select\n    order_id,\n    region\nfrom {{ source('raw', 'customers') }}\n",
    )
    _write(
        root / "models/marts/int_orders.sql",
        "select\n    o.order_id,\n    o.amount\nfrom {{ ref('stg_orders') }} o\n",
    )
    _write(
        root / "models/marts/mart_a.sql",
        "select\n    order_id,\n    amount\nfrom {{ ref('int_orders') }}\n",
    )
    _write(
        root / "models/marts/mart_b.sql",
        "select\n    order_id\nfrom {{ ref('int_orders') }}\n",
    )
    _write(
        root / "models/staging/schema.yml",
        "version: 2\n"
        "sources:\n  - name: raw\n    tables:\n      - name: orders\n"
        "      - name: customers\n"
        "models:\n"
        "  - name: stg_orders\n"
        '    description: "one row per order_id"\n'
        "    columns:\n"
        "      - name: order_id\n"
        "        description: the order_id itself\n"
        "        tests:\n          - unique\n",
    )
    return root


def _propagate(root: Path, *args, **kwargs):
    return propagate(load(root), root, *args, **kwargs)


class TestColumnRename:
    def test_a_rename_across_the_lineage_is_one_plan(self, project: Path):
        """The issue's acceptance case: every model plus the yml, together."""

        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        paths = {edit.path for edit in result.edits}
        assert paths == {
            "models/staging/stg_orders.sql",
            "models/marts/int_orders.sql",
            "models/marts/mart_a.sql",
            "models/marts/mart_b.sql",
            "models/staging/schema.yml",
        }
        assert result.sites == {"select_column": 4, "yaml_column": 1}

    def test_a_same_named_column_in_another_lineage_is_untouched(self, project: Path):
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        assert "models/staging/stg_customers.sql" not in {e.path for e in result.edits}

    def test_a_semantic_member_named_after_the_column_keeps_its_name(
        self, project: Path
    ):
        """`agg_time_dimension` and metric filters name the member, not the column."""

        semantic = (
            "semantic_models:\n"
            "  - name: orders\n"
            "    model: ref('stg_orders')\n"
            "    defaults:\n      agg_time_dimension: ordered_at\n"
            "    entities:\n"
            "      - name: order_id\n        type: primary\n"
            "    dimensions:\n"
            "      - name: ordered_at\n        type: time\n"
            "        type_params:\n          time_granularity: day\n"
            "      - {name: status, type: categorical}\n"
            "      - name: placed_at\n        type: time\n"
            "        expr: ordered_at\n"
            "        type_params:\n          time_granularity: day\n"
            "    measures:\n"
            "      - name: revenue_m\n        agg: sum\n        expr: amount\n"
            "        agg_time_dimension: ordered_at\n"
            "metrics:\n"
            "  - name: revenue\n    label: Revenue\n    type: simple\n"
            "    type_params:\n      measure: revenue_m\n"
            "    filter: \"{{ Dimension('order_id__status') }} = 'a'\"\n"
        )
        _write(project / "models/semantic.yml", semantic)
        _write(
            project / "models/staging/stg_orders.sql",
            "select order_id, ordered_at, status, amount\n"
            "from {{ source('raw', 'orders') }}\n",
        )

        for column, new, edits in (
            (
                "ordered_at",
                "placed_on",
                [
                    (
                        "      - name: ordered_at\n",
                        "      - name: ordered_at\n        expr: placed_on\n",
                    ),
                    ("        expr: ordered_at\n", "        expr: placed_on\n"),
                ],
            ),
            (
                "order_id",
                "order_key",
                [
                    (
                        "      - name: order_id\n",
                        "      - name: order_id\n        expr: order_key\n",
                    )
                ],
            ),
            ("status", "state", [("{name: status,", "{name: status, expr: state,")]),
        ):
            result = _propagate(project, "column", f"stg_orders.{column}", new)

            expected = semantic
            for before, after in edits:
                assert before in expected
                expected = expected.replace(before, after)
            yml = next(e for e in result.edits if e.path == "models/semantic.yml")
            assert yml.new_content == expected

    def test_an_added_expr_is_quoted_where_yaml_would_not_read_a_string(
        self, project: Path
    ):
        _write(
            project / "models/semantic.yml",
            "semantic_models:\n"
            "  - name: orders\n"
            "    model: ref('stg_orders')\n"
            "    entities:\n"
            '      - name: "order_id"\n        type: primary\n'
            "    dimensions:\n"
            '      - {name: "amount", type: categorical}\n',
        )

        for column, group in (("order_id", "entities"), ("amount", "dimensions")):
            result = _propagate(project, "column", f"stg_orders.{column}", "yes")

            yml = next(e for e in result.edits if e.path == "models/semantic.yml")
            model = yaml.safe_load(yml.new_content)["semantic_models"][0]
            assert model[group][0]["name"] == column
            assert model[group][0]["expr"] == "yes"

    def test_prose_that_contains_the_name_is_left_alone(self, project: Path):
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        yml = next(e for e in result.edits if e.path.endswith("schema.yml"))
        assert 'description: "one row per order_id"' in yml.new_content
        assert "description: the order_id itself" in yml.new_content
        assert "- name: order_key" in yml.new_content

    def test_comments_and_formatting_survive_byte_for_byte(self, project: Path):
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        sql = next(e for e in result.edits if e.path.endswith("stg_orders.sql"))
        assert "order_key,          -- the natural key" in sql.new_content

    def test_a_bare_column_name_is_refused_with_the_models_that_define_it(
        self, project: Path
    ):
        """A report may answer imprecisely; a rewrite may not.

        Renaming a bare name project-wide would rewrite every unrelated column
        that happens to share it, and the result would compile.
        """

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "column", "order_id", "order_key")

        assert "stg_orders.order_id" in str(exc.value)
        assert "stg_customers.order_id" in str(exc.value)

    def test_the_walk_stops_where_a_model_renames_the_column(self, project: Path):
        """`mart_a` reads a column of its own that shares the name."""

        _write(
            project / "models/marts/int_orders.sql",
            "select o.order_id as oid, o.amount from {{ ref('stg_orders') }} o\n",
        )
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        assert {e.path for e in result.edits} == {
            "models/staging/stg_orders.sql",
            "models/marts/int_orders.sql",
            "models/staging/schema.yml",
        }

    def test_a_relationship_test_names_the_column_of_the_model_it_points_at(
        self, project: Path
    ):
        _write(
            project / "models/staging/other.yml",
            "version: 2\nmodels:\n  - name: stg_customers\n    columns:\n"
            "      - name: order_id\n        tests:\n          - relationships:\n"
            "              to: ref('stg_orders')\n              field: order_id\n",
        )
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        other = next(e for e in result.edits if e.path.endswith("other.yml"))
        assert "field: order_key" in other.new_content
        assert "- name: order_id" in other.new_content

    def test_a_tests_arguments_win_over_the_keys_beside_them(self, project: Path):
        """dbt reads `amount` here, so the direct `field` names nothing."""

        _write(
            project / "models/staging/other.yml",
            "version: 2\nmodels:\n  - name: stg_customers\n    data_tests:\n"
            "      - relationships:\n          field: order_id\n          arguments:\n"
            "            to: ref('stg_orders')\n            field: amount\n",
        )
        by_id = _propagate(project, "column", "stg_orders.order_id", "order_key")
        assert not [e for e in by_id.edits if e.path.endswith("other.yml")]
        by_amount = _propagate(project, "column", "stg_orders.amount", "total")
        other = next(e for e in by_amount.edits if e.path.endswith("other.yml"))
        assert "field: total" in other.new_content


class TestNestedSemanticRename:
    """dbt's latest spec nests the semantic layer under the model (#2101)."""

    NESTED = (
        "version: 2\n"
        "models:\n"
        "  - name: stg_orders\n"
        "    semantic_model:\n      enabled: true\n"
        "    columns:\n"
        "      - name: amount\n"
        "        description: the amount itself\n"
        "    derived_semantics:\n"
        "      dimensions:\n"
        "        - name: amount_band\n          type: categorical\n"
        "          expr: amount\n"
        "      entities:\n"
        "        - name: amount_key\n          type: foreign\n          expr: amount\n"
        "    metrics:\n"
        "      - name: revenue\n        type: simple\n        agg: sum\n"
        "        expr: amount\n"
    )

    def _semantic(self, project: Path, text: str) -> None:
        _write(project / "models/staging/semantic.yml", text)

    def test_a_bare_nested_expr_is_renamed_with_its_column(self, project: Path):
        self._semantic(project, self.NESTED)

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert yml.new_content == self.NESTED.replace("amount\n", "total\n").replace(
            "expr: amount", "expr: total"
        )
        assert "description: the amount itself" in yml.new_content
        assert result.sites["semantic_expr"] == 3

    def test_a_bare_measure_expr_in_the_older_spelling_still_renames(
        self, project: Path
    ):
        self._semantic(
            project,
            "version: 2\n"
            "semantic_models:\n"
            "  - name: stg_orders\n"
            "    model: ref('stg_orders')\n"
            "    measures:\n"
            "      - name: revenue_m\n        agg: sum\n        expr: amount\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "expr: total\n" in yml.new_content
        assert result.sites["semantic_expr"] == 1

    def test_a_computed_nested_expr_refuses_and_names_each_line(self, project: Path):
        """The refusal names where each definition starts, not its ``expr``."""

        text = self.NESTED.replace(
            "expr: amount\n      entities:", "expr: amount * 2\n      entities:"
        ).replace("        expr: amount\n", "        expr: amount * 2\n")
        self._semantic(project, text)
        lines = [
            number
            for number, line in enumerate(text.splitlines(), start=1)
            if any(
                marker in line
                for marker in (
                    "- name: amount_band",
                    "- name: amount_key",
                    "- name: revenue",
                )
            )
        ]

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "column", "stg_orders.amount", "total")

        for line in lines:
            assert f"models/staging/semantic.yml:{line}" in str(exc.value)

    def test_a_block_scalar_nested_expr_keeps_its_block(self, project: Path):
        """``expr: |`` with the column below it renames in place (#2104)."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n      - name: revenue\n        type: simple\n"
            "        expr: |\n          amount\n        agg: sum\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert yml.new_content == text.replace("amount\n", "total\n")
        assert yaml.safe_load(yml.new_content)

    def test_a_simple_metric_with_no_expr_refuses_by_line(self, project: Path):
        """Its name is the column it reads, so renaming the column strands it."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n      - name: amount\n        type: simple\n"
            "        agg: sum\n"
        )
        self._semantic(project, text)
        line = max(
            number
            for number, written in enumerate(text.splitlines(), start=1)
            if written == "      - name: amount"
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "column", "stg_orders.amount", "total")

        assert f"models/staging/semantic.yml:{line}" in str(exc.value)
        assert "has no expr" in str(exc.value)

    def test_a_nested_expr_on_another_lineage_is_untouched(self, project: Path):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_customers\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
            "      - name: doubled\n        type: simple\n        agg: sum\n"
            "        expr: amount * 2\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        assert "models/staging/semantic.yml" not in {e.path for e in result.edits}

    def test_a_derived_metric_expr_names_metrics_not_columns(self, project: Path):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: amount\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
            "      - name: doubled\n        type: derived\n"
            "        expr: amount * 2\n        input_metrics: [amount]\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "        expr: total\n" in yml.new_content
        assert "        expr: amount * 2\n" in yml.new_content
        assert result.sites["semantic_expr"] == 1

    def test_a_flow_style_quoted_bare_expr_keeps_its_quoting(self, project: Path):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    columns:\n      - name: amount\n"
            '    metrics: [{name: revenue, type: simple, agg: sum, expr: "amount"}]\n',
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert 'expr: "total"' in yml.new_content

    def test_a_downstream_carriers_nested_expr_is_renamed(self, project: Path):
        _write(
            project / "models/marts/semantic.yml",
            "version: 2\nmodels:\n  - name: mart_a\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("marts/semantic.yml"))
        assert "expr: total\n" in yml.new_content

    def test_a_source_column_rename_reaches_a_nested_expr(self, project: Path):
        """`maintain reconcile` renames from the source, through the same walk."""

        self._semantic(project, self.NESTED)

        result = _propagate(
            project,
            "column",
            "amount",
            "total",
            source=SourceColumn(
                names=("raw.orders",),
                columns=lambda _source: {"order_id", "customer_id", "amount"},
            ),
        )

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert yml.new_content.count("expr: total") == 3
        assert "expr: amount" not in yml.new_content

    def test_a_computed_expr_naming_another_column_does_not_refuse(self, project: Path):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
            "      - name: weighted\n        type: simple\n        agg: sum\n"
            "        expr: quantity * 2\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "expr: total\n" in yml.new_content
        assert "expr: quantity * 2\n" in yml.new_content

    def test_a_column_entity_or_dimension_keeps_its_inherited_name(self, project: Path):
        """No explicit ``name:`` means the member is named after its column.

        Renaming the column would rename the member with it and strand
        ``agg_time_dimension`` and ``primary_entity``, which name the member.
        The member keeps its old name explicitly instead, as a member in the
        older spelling does.
        """

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: ordered_at\n"
            "    primary_entity: order_id\n"
            "    columns:\n"
            "      - name: order_id\n        entity: primary\n"
            "      - name: ordered_at\n        granularity: day\n"
            "        dimension: time\n"
            "      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert yml.new_content == text.replace(
            "- name: ordered_at\n", "- name: placed_on\n"
        ).replace("dimension: time\n", "dimension: {type: time, name: ordered_at}\n")
        assert "agg_time_dimension: ordered_at\n" in yml.new_content

        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "entity: {type: primary, name: order_id}\n" in yml.new_content
        assert "primary_entity: order_id\n" in yml.new_content

    def test_a_column_dimension_mapping_without_a_name_gains_one(self, project: Path):
        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: ordered_at\n"
            "    columns:\n"
            "      - name: ordered_at\n        granularity: day\n"
            "        dimension:\n          type: time\n"
            "      - name: amount\n"
            "        dimension: {type: categorical, expr: amount}\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "dimension:\n          name: ordered_at\n          type: time\n" in (
            yml.new_content
        )
        assert "agg_time_dimension: ordered_at\n" in yml.new_content
        assert yaml.safe_load(yml.new_content)

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "dimension: {name: amount, type: categorical, expr: total}\n" in (
            yml.new_content
        )

    def test_a_column_entity_with_an_explicit_name_is_left_alone(self, project: Path):
        """An explicit name, even the column's own, already stays put: the
        member then reads the renamed column by default."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: ordered_at\n"
            "    columns:\n"
            "      - name: order_id\n"
            "        entity: {type: primary, name: order}\n"
            "      - name: ordered_at\n        granularity: day\n"
            "        dimension: {type: time, name: ordered_at}\n"
        )
        self._semantic(project, text)

        for column, new in (("order_id", "order_key"), ("ordered_at", "placed_on")):
            result = _propagate(project, "column", f"stg_orders.{column}", new)

            yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
            assert yml.new_content == text.replace(
                f"- name: {column}\n", f"- name: {new}\n"
            )

    def test_a_column_entity_expr_renames_and_a_computed_one_refuses(
        self, project: Path
    ):
        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    columns:\n"
            "      - name: order_id\n"
            "        entity: {type: primary, name: order, expr: order_id}\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "expr: order_key}" in yml.new_content

        self._semantic(project, text.replace("expr: order_id", "expr: order_id * 2"))

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "column", "stg_orders.order_id", "order_key")

        assert "models/staging/semantic.yml:8" in str(exc.value)

    def test_a_column_dimension_on_another_lineage_is_untouched(self, project: Path):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_customers\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: amount\n"
            "    columns:\n"
            "      - name: amount\n        granularity: day\n"
            "        dimension: time\n",
        )

        result = _propagate(project, "column", "stg_orders.amount", "total")

        assert "models/staging/semantic.yml" not in {e.path for e in result.edits}

    def test_a_kept_member_name_yaml_would_not_read_as_a_string_is_quoted(
        self, project: Path
    ):
        self._semantic(
            project,
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            '    columns:\n      - name: "yes"\n'
            "        dimension: categorical\n",
        )

        result = _propagate(project, "column", "stg_orders.yes", "affirmative")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        column = yaml.safe_load(yml.new_content)["models"][0]["columns"][0]
        assert column["name"] == "affirmative"
        assert column["dimension"] == {"type": "categorical", "name": "yes"}

    def test_a_member_with_an_empty_block_scalar_name_keeps_it(self, project: Path):
        """The empty block spans its header and the newline after it.

        Replacing the whole span would pull the next key onto the name's
        line and leave YAML that does not parse.
        """

        for header in ("|", ">", "| # keep"):
            text = (
                "version: 2\nmodels:\n  - name: stg_orders\n"
                "    semantic_model:\n      enabled: true\n"
                "    agg_time_dimension: ordered_at\n"
                "    columns:\n      - name: ordered_at\n"
                "        granularity: day\n"
                f"        dimension:\n          name: {header}\n"
                "          type: time\n"
            )
            self._semantic(project, text)

            result = _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

            yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
            parsed = yaml.safe_load(yml.new_content)
            column = parsed["models"][0]["columns"][0]
            assert column["name"] == "placed_on"
            assert column["dimension"] == {"name": "ordered_at", "type": "time"}
            assert "agg_time_dimension: ordered_at\n" in yml.new_content

    def test_an_anchored_flow_member_gains_its_name_after_the_brace(
        self, project: Path
    ):
        """The node's start mark points at the anchor, not at the brace."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    columns:\n      - name: amount\n"
            "        dimension: &dim {type: categorical}\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.amount", "total")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        assert "dimension: &dim {name: amount, type: categorical}\n" in (
            yml.new_content
        )
        assert yaml.safe_load(yml.new_content)

    def test_a_block_scalar_member_keeps_its_inherited_name(self, project: Path):
        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: ordered_at\n"
            "    columns:\n      - name: ordered_at\n"
            "        granularity: day\n"
            "        dimension: >-\n          time\n"
            "      - name: amount\n"
        )
        self._semantic(project, text)

        result = _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

        yml = next(e for e in result.edits if e.path.endswith("semantic.yml"))
        parsed = yaml.safe_load(yml.new_content)
        columns = parsed["models"][0]["columns"]
        assert columns[0]["name"] == "placed_on"
        assert columns[0]["dimension"] == {"type": "time", "name": "ordered_at"}
        assert columns[1] == {"name": "amount"}
        assert "agg_time_dimension: ordered_at\n" in yml.new_content

    def test_a_shared_member_refuses_rather_than_renaming_every_reader(
        self, project: Path
    ):
        """Stating the name in the anchor would rename the member at the
        alias too, stranding the other model's ``agg_time_dimension``."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: ordered_at\n"
            "    columns:\n      - name: ordered_at\n"
            "        granularity: day\n"
            "        dimension: &dim\n          type: time\n"
            "  - name: stg_customers\n"
            "    semantic_model:\n      enabled: true\n"
            "    agg_time_dimension: signed_up_at\n"
            "    columns:\n      - name: signed_up_at\n"
            "        granularity: day\n"
            "        dimension: *dim\n"
        )
        self._semantic(project, text)

        with pytest.raises(PropagationRefusedError, match="shared through a YAML"):
            _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

        scalar = text.replace(
            "dimension: &dim\n          type: time\n", "dimension: &dim time\n"
        )
        self._semantic(project, scalar)

        with pytest.raises(PropagationRefusedError, match="shared through a YAML"):
            _propagate(project, "column", "stg_orders.ordered_at", "placed_on")

    def test_a_shared_nested_expr_refuses_rather_than_renaming_every_reader(
        self, project: Path
    ):
        """The metric ``expr`` is anchored on orders and aliased into
        customers, so renaming only orders.amount would rewrite the
        customers metric through the anchor."""

        text = (
            "version: 2\nmodels:\n  - name: stg_orders\n"
            "    semantic_model:\n      enabled: true\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: &column |-\n          amount\n"
            "  - name: stg_customers\n"
            "    semantic_model:\n      enabled: true\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: spend\n        type: simple\n        agg: sum\n"
            "        expr: *column\n"
        )
        self._semantic(project, text)

        with pytest.raises(PropagationRefusedError, match="shared through a YAML"):
            _propagate(project, "column", "stg_orders.amount", "total")


class TestSameNameInAnotherInput:
    """A rename is made by name, so every use has to be the renamed column."""

    def _join(self, project: Path, select: str, customers: str) -> None:
        _write(
            project / "models/marts/int_orders.sql",
            f"with c as (\n    {customers}\n)\nselect {select}, o.amount\n"
            "from {{ ref('stg_orders') }} o\njoin c on true\n",
        )

    @pytest.mark.parametrize(
        "select", ["o.order_id, c.order_id as other", "order_id", "c.order_id"]
    )
    def test_a_use_of_the_other_inputs_column_refuses(self, project: Path, select):
        self._join(project, select, "select * from {{ ref('stg_customers') }}")
        with pytest.raises(PropagationRefusedError, match="not shown to come from"):
            _propagate(project, "column", "stg_orders.order_id", "order_key")

    @pytest.mark.parametrize(
        ("select", "customers"),
        [
            ("o.order_id, c.region", "select * from {{ ref('stg_customers') }}"),
            ("order_id, c.region", "select region from {{ ref('stg_customers') }}"),
            ("o.order_id, c.x", "select * from {{ source('raw', 'unknown') }}"),
        ],
    )
    def test_uses_shown_to_be_the_renamed_column_are_renamed(
        self, project: Path, select, customers
    ):
        self._join(project, select, customers)
        result = _propagate(project, "column", "stg_orders.order_id", "order_key")
        sql = next(e for e in result.edits if e.path.endswith("int_orders.sql"))
        assert "order_key" in sql.new_content and "order_id" not in sql.new_content

    def test_an_unqualified_use_beside_an_unknown_input_refuses(self, project: Path):
        self._join(project, "order_id", "select * from {{ source('raw', 'unknown') }}")
        with pytest.raises(PropagationRefusedError, match="not shown to come from"):
            _propagate(project, "column", "stg_orders.order_id", "order_key")

    @pytest.mark.parametrize(
        "select", ["order_id, amount", "*, 1 as amount", "order_id, 1 as amount"]
    )
    def test_a_new_name_already_there_refuses(self, project: Path, select):
        _write(
            project / "models/marts/int_orders.sql",
            f"select {select}\nfrom {{{{ ref('stg_orders') }}}}\n",
        )
        with pytest.raises(PropagationRefusedError, match="leave two"):
            _propagate(project, "column", "stg_orders.order_id", "amount")


class TestRefusals:
    def test_an_unresolvable_reference_refuses_and_says_why_it_differs(
        self, project: Path
    ):
        """Stricter than the delete guard, deliberately.

        A dangling dynamic ref left by a delete is unsatisfiable, so that guard
        warns. The same reference in a rename's path is satisfiable by hand, so
        this refuses and the message says so.
        """

        _write(
            project / "models/marts/mart_dyn.sql",
            "select * from {{ ref(var('which')) }}\n",
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_orders", "stg_order_events")

        assert "mart_dyn.sql:1" in str(exc.value)
        assert "delete guard" in str(exc.value)

    def test_a_column_passed_to_a_macro_as_a_string_blocks_the_rename(
        self, project: Path
    ):
        """dex cannot tell a column argument from a label, so it will not choose.

        Rewriting a label changes what the project reports without changing what
        it computes, which is worse than refusing.
        """

        _write(
            project / "models/marts/mart_macro.sql",
            "select {{ cents_to_dollars('amount') }} as d\n"
            "from {{ ref('int_orders') }}\n",
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "column", "stg_orders.amount", "amount_cents")

        assert "mart_macro.sql" in str(exc.value)
        assert "as a label" in str(exc.value)

    def test_a_name_a_package_also_defines_refuses_naming_both(self, project: Path):
        """Renaming this project's copy un-shadows the package's.

        The package's model would then resolve under the old name, and dex does
        not edit installed packages, so it cannot make the other half of the
        change.
        """

        _write(project / "packages.yml", "packages:\n  - package: acme/utils\n")
        pkg = project / "dbt_packages/utils"
        _write(pkg / "dbt_project.yml", 'name: utils\nprofile: u\nversion: "1.0"\n')
        _write(pkg / "models/stg_orders.sql", "select 1 as x\n")

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_orders", "stg_order_events")

        assert "utils" in str(exc.value)
        assert "shadow" in str(exc.value)

    def test_a_name_that_is_not_used_says_so_rather_than_planning_nothing(
        self, project: Path
    ):
        with pytest.raises(PropagationRefusedError, match="nothing to change"):
            _propagate(project, "var", "no_such_var", "x")

    def test_a_semantic_kind_points_at_the_command_that_owns_it(self, project: Path):
        with pytest.raises(PropagationRefusedError, match="semantic update"):
            _propagate(project, "metric", "revenue", "total_revenue")

    def test_renaming_a_column_to_its_own_name_is_a_no_op_not_an_empty_plan(
        self, project: Path
    ):
        """`old` carries the model that scopes it and `new` never does.

        So `stg_orders.order_id` renamed to `order_id` is a no-op that a plain
        string comparison does not see, and it used to reach the plan store as a
        set of edits that all filtered out.
        """

        with pytest.raises(PropagationRefusedError, match="already its name"):
            _propagate(project, "column", "stg_orders.order_id", "order_id")

    def test_an_unparseable_python_model_blocks_relation_rename_and_remove(
        self, project: Path
    ):
        """Regression for #658: a malformed Python model may hide a relation read.

        Rename and remove for relation kinds (model, source, seed, snapshot)
        must consume the reference-query limits and refuse, while unrelated
        kinds like `var` retain their existing behavior.
        """

        _write(project / "seeds/codes.csv", "code,label\nUS,United States\n")
        _write(
            project / "snapshots/snap_orders.sql",
            "{% snapshot snap_orders %}\n"
            "select * from {{ source('raw', 'orders') }}\n"
            "{% endsnapshot %}\n",
        )
        _write(
            project / "models/marts/py_broken.py",
            'def model(dbt, session)\n    return dbt.ref("stg_orders")\n',
        )

        for kind, old, new in [
            ("model", "stg_orders", "renamed_orders"),
            ("source", "raw.orders", "raw.order_events"),
            ("seed", "codes", "country_codes"),
            ("snapshot", "snap_orders", "orders_snapshot"),
        ]:
            with pytest.raises(PropagationRefusedError) as exc:
                _propagate(project, kind, old, new)
            assert "models/marts/py_broken.py" in str(exc.value)
            assert "could not be parsed" in str(exc.value)

            with pytest.raises(PropagationRefusedError) as exc:
                _propagate(project, kind, old)
            assert "models/marts/py_broken.py" in str(exc.value)
            assert "could not be parsed" in str(exc.value)

        var_rename = _propagate(project, "var", "using_department", "dept_enabled")
        assert [edit.path for edit in var_rename.edits] == ["dbt_project.yml"]

    def test_an_unreadable_python_model_blocks_relation_rename_and_remove(
        self, project: Path, capsys
    ):
        """Regression for #658: a Python model that cannot be read as UTF-8
        refuses relation rename/remove and leaves var operations intact."""

        broken_py = project / "models/marts/py_unreadable.py"
        broken_py.parent.mkdir(parents=True, exist_ok=True)
        broken_py.write_bytes(b"\xff\xfe\x00\x00invalid utf-8")

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_orders", "renamed_orders")
        assert "models/marts/py_unreadable.py" in str(exc.value)
        assert "could not be read" in str(exc.value)

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "source", "raw.orders")
        assert "models/marts/py_unreadable.py" in str(exc.value)
        assert "could not be read" in str(exc.value)

        rc = main(
            [
                "--repo-root",
                str(project.parent),
                "transform",
                "rename",
                "model",
                "stg_orders",
                "renamed_orders",
            ]
        )
        payload = json.loads(capsys.readouterr().out)
        assert rc != 0
        assert payload["status"] == "error"
        assert "models/marts/py_unreadable.py" in json.dumps(payload["errors"])

        var_remove = _propagate(project, "var", "using_department")
        assert [edit.path for edit in var_remove.edits] == ["dbt_project.yml"]


class TestNodeRename:
    def test_a_model_rename_is_a_move_plus_every_referrer(self, project: Path):
        result = _propagate(project, "model", "stg_orders", "stg_order_events")

        by_path = {(e.path, e.op) for e in result.edits}
        assert ("models/staging/stg_orders.sql", EditOp.DELETE) in by_path
        assert ("models/staging/stg_order_events.sql", EditOp.UPSERT) in by_path
        moved = next(e for e in result.edits if e.path.endswith("stg_order_events.sql"))
        assert "order_id,          -- the natural key" in moved.new_content
        referrer = next(e for e in result.edits if e.path.endswith("int_orders.sql"))
        assert "{{ ref('stg_order_events') }}" in referrer.new_content

    def test_a_source_rename_changes_each_half_of_the_call(self, project: Path):
        result = _propagate(project, "source", "raw.orders", "landing.order_events")

        sql = next(e for e in result.edits if e.path.endswith("stg_orders.sql"))
        assert "{{ source('landing', 'order_events') }}" in sql.new_content

    def test_a_seed_rename_rewrites_refs_and_passes_the_delete_guard(
        self, project: Path
    ):
        """Regression for #628: renaming a seed must rewrite the `ref()` calls
        that read it so the plan's delete guard accepts the move."""

        from exmergo_dex_core.engine import DexEngine

        _write(project / "seeds/codes.csv", "code,label\nUS,United States\n")
        _write(
            project / "models/marts/uses_codes.sql",
            "select code, label from {{ ref('codes') }}\n",
        )

        outcome = DexEngine(repo_root=project.parent).rename(
            "seed", "codes", "country_codes"
        )
        assert outcome.plan_id
        assert set(outcome.paths) == {
            "seeds/codes.csv",
            "seeds/country_codes.csv",
            "models/marts/uses_codes.sql",
        }
        assert outcome.sites == {"definition": 1, "ref_call": 1}

        result = _propagate(project, "seed", "codes", "country_codes")
        referrer = next(
            e for e in result.edits if e.path == "models/marts/uses_codes.sql"
        )
        assert "{{ ref('country_codes') }}" in referrer.new_content

    def test_a_snapshot_rename_rewrites_refs_and_passes_the_delete_guard(
        self, project: Path
    ):
        """Regression for #628: renaming a snapshot must rewrite the `ref()`
        calls that read it so the plan's delete guard accepts the move."""

        from exmergo_dex_core.engine import DexEngine

        _write(
            project / "snapshots/snap_orders.sql",
            "{% snapshot snap_orders %}\n"
            "{{ config(unique_key='order_id', strategy='check', check_cols='all') }}\n"
            "select * from {{ source('raw', 'orders') }}\n"
            "{% endsnapshot %}\n",
        )
        _write(
            project / "models/marts/uses_snap.sql",
            "select * from {{ ref('snap_orders') }}\n",
        )

        outcome = DexEngine(repo_root=project.parent).rename(
            "snapshot", "snap_orders", "orders_snapshot"
        )
        assert outcome.plan_id
        assert set(outcome.paths) == {
            "snapshots/snap_orders.sql",
            "snapshots/orders_snapshot.sql",
            "models/marts/uses_snap.sql",
        }
        assert outcome.sites == {"definition": 1, "ref_call": 1}

        result = _propagate(project, "snapshot", "snap_orders", "orders_snapshot")
        referrer = next(
            e for e in result.edits if e.path == "models/marts/uses_snap.sql"
        )
        assert "{{ ref('orders_snapshot') }}" in referrer.new_content


class TestRemoval:
    @pytest.mark.parametrize("column", ["order_id", "amount"])
    def test_remove_scaffolded_column_edits_its_cte_projection(
        self, project: Path, column: str
    ):
        original = (
            "with renamed as (\n"
            "    select\n"
            "        order_id,\n"
            "        customer_id,\n"
            "        amount\n"
            "    from {{ source('raw', 'orders') }}\n"
            ")\n"
            "select * from renamed\n"
        )
        _write(project / "models/staging/stg_orders.sql", original)
        schema_path = project / "models/staging/schema.yml"
        _write(schema_path, schema_path.read_text() + "      - name: amount\n")
        for name in ("int_orders", "mart_a", "mart_b"):
            _write(
                project / f"models/marts/{name}.sql",
                "select customer_id from {{ ref('stg_orders') }}\n",
            )

        result = _propagate(project, "column", f"stg_orders.{column}")
        sql = next(e for e in result.edits if e.path.endswith("stg_orders.sql"))
        assert sql.new_content is not None
        if column == "order_id":
            expected = original.replace("        order_id,\n", "")
        else:
            expected = original.replace(
                "        customer_id,\n        amount\n", "        customer_id\n"
            )
        assert sql.new_content == expected
        assert not any("carries the column through" in note for note in result.notes)
        schema = next(e for e in result.edits if e.path.endswith("schema.yml"))
        assert schema.new_content is not None
        assert f"- name: {column}" not in schema.new_content

    def test_remove_scaffolded_column_refuses_other_reads(self, project: Path):
        _write(
            project / "models/staging/stg_orders.sql",
            "with renamed as (\n"
            "    select order_id, customer_id, amount\n"
            "    from {{ source('raw', 'orders') }}\n"
            ")\n"
            "select * from renamed where order_id > 0\n",
        )
        with pytest.raises(
            PropagationRefusedError, match="read by hand-written logic"
        ) as exc:
            _propagate(project, "column", "stg_orders.order_id")
        assert "where clause" in str(exc.value)

    def test_a_surviving_read_refuses_and_names_it(self, project: Path):
        """dex removes a declaration and will not invent what a read becomes.

        `{% if var('flag') %}` can be dropped or unguarded; only the caller
        knows which.
        """

        _write(
            project / "models/marts/mart_dept.sql",
            "select\n    1 as x\n    {% if var('using_department') %}\n"
            "    , 2 as y\n    {% endif %}\nfrom {{ ref('int_orders') }}\n",
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "var", "using_department")

        assert "mart_dept.sql" in str(exc.value)
        assert "--edits-file" in str(exc.value)

    def test_the_callers_read_edits_ride_in_the_same_plan(self, project: Path):
        """What makes the removal atomic without dex guessing at semantics."""

        _write(
            project / "models/marts/mart_dept.sql",
            "select\n    1 as x\n    {% if var('using_department') %}\n"
            "    , 2 as y\n    {% endif %}\nfrom {{ ref('int_orders') }}\n",
        )

        result = _propagate(
            project,
            "var",
            "using_department",
            extra_edits=[
                PlanEdit(
                    path="models/marts/mart_dept.sql",
                    new_content="select\n    1 as x,\n    2 as y\n"
                    "from {{ ref('int_orders') }}\n",
                    kind=EditKind.MODEL_SQL,
                )
            ],
        )

        paths = {edit.path for edit in result.edits}
        assert paths == {"dbt_project.yml", "models/marts/mart_dept.sql"}
        project_yml = next(e for e in result.edits if e.path == "dbt_project.yml")
        assert "using_department" not in project_yml.new_content

    def test_removing_a_column_takes_its_projection_and_its_yml_entry(
        self, project: Path
    ):
        _write(
            project / "models/marts/int_orders.sql",
            "select\n    o.amount\nfrom {{ ref('stg_orders') }} o\n",
        )
        _write(
            project / "models/marts/mart_a.sql",
            "select\n    amount\nfrom {{ ref('int_orders') }}\n",
        )
        _write(
            project / "models/marts/mart_b.sql",
            "select\n    amount\nfrom {{ ref('int_orders') }}\n",
        )

        result = _propagate(project, "column", "stg_orders.order_id")

        paths = {edit.path for edit in result.edits}
        assert paths == {"models/staging/stg_orders.sql", "models/staging/schema.yml"}
        sql = next(e for e in result.edits if e.path.endswith("stg_orders.sql"))
        assert "order_id" not in sql.new_content
        assert "customer_id" in sql.new_content

    def test_a_removed_yml_entry_takes_its_own_comment_and_not_a_header(
        self, project: Path
    ):
        """The comment directly above an entry is about it; one set apart is not."""

        _write(
            project / "models/staging/schema.yml",
            "version: 2\n"
            "models:\n"
            "  - name: stg_orders\n"
            "    columns:\n"
            "      # keys\n"
            "\n"
            "      # the natural key, reused by the legacy system\n"
            "      - name: order_id\n"
            "        tests:\n          - unique\n"
            "      - name: amount\n",
        )
        for name in ("int_orders", "mart_a", "mart_b"):
            _write(
                project / f"models/marts/{name}.sql",
                "select\n    amount\nfrom {{ ref('stg_orders') }}\n",
            )

        result = _propagate(project, "column", "stg_orders.order_id")

        schema = next(e for e in result.edits if e.path.endswith("schema.yml"))
        assert schema.new_content == (
            "version: 2\n"
            "models:\n"
            "  - name: stg_orders\n"
            "    columns:\n"
            "      # keys\n"
            "\n"
            "      - name: amount\n"
        ), schema.new_content


class TestCommandSurface:
    def test_the_command_stores_a_plan_and_reports_the_sites(
        self, project: Path, capsys
    ):
        rc = main(
            [
                "--repo-root",
                str(project.parent),
                "transform",
                "rename",
                "column",
                "stg_orders.order_id",
                "order_key",
            ]
        )
        payload = json.loads(capsys.readouterr().out)

        assert rc == 0
        assert payload["status"] == "ok"
        assert payload["data"]["change"] == "stg_orders.order_id -> order_key"
        assert payload["data"]["site_count"] == 5
        assert payload["data"]["plan_id"]

    def test_a_refusal_is_one_error_envelope_not_a_traceback(
        self, project: Path, capsys
    ):
        rc = main(
            [
                "--repo-root",
                str(project.parent),
                "transform",
                "rename",
                "column",
                "order_id",
                "order_key",
            ]
        )
        out = capsys.readouterr().out

        assert out.count("\n") == 1
        payload = json.loads(out)
        assert rc != 0
        assert payload["status"] == "error"
        assert "stg_orders.order_id" in json.dumps(payload["errors"])


class TestPythonAndYamlSnapshotReaders:
    """Regression for #657: rename/remove honor readers references already finds."""

    def test_rename_rewrites_a_yaml_snapshot_relation(self, project: Path):
        _write(
            project / "snapshots/snapshots.yml",
            "snapshots:\n  - name: orders_snapshot\n    relation: ref('stg_orders')\n",
        )

        result = _propagate(project, "model", "stg_orders", "stg_order_events")

        yml = next(e for e in result.edits if e.path == "snapshots/snapshots.yml")
        assert "ref('stg_order_events')" in yml.new_content
        assert "ref('stg_orders')" not in yml.new_content
        assert result.sites.get("yaml_snapshot_relation") == 1

    def test_remove_refuses_a_surviving_yaml_snapshot_relation(self, project: Path):
        _write(project / "models/staging/stg_isolated.sql", "select 1 as id\n")
        _write(
            project / "snapshots/snapshots.yml",
            "snapshots:\n"
            "  - name: isolated_snapshot\n"
            "    relation: ref('stg_isolated')\n",
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_isolated")

        assert "snapshots/snapshots.yml" in str(exc.value)
        assert "read(s) behind" in str(exc.value)

    def test_remove_accepts_when_the_yaml_snapshot_reader_is_edited_away(
        self, project: Path
    ):
        _write(project / "models/staging/stg_isolated.sql", "select 1 as id\n")
        _write(
            project / "snapshots/snapshots.yml",
            "snapshots:\n"
            "  - name: isolated_snapshot\n"
            "    relation: ref('stg_isolated')\n",
        )

        result = _propagate(
            project,
            "model",
            "stg_isolated",
            extra_edits=[
                PlanEdit(
                    path="snapshots/snapshots.yml",
                    new_content="snapshots:\n"
                    "  - name: isolated_snapshot\n"
                    "    relation: ref('stg_orders')\n",
                    kind=EditKind.SCHEMA_YML,
                )
            ],
        )

        paths = {edit.path for edit in result.edits}
        assert "models/staging/stg_isolated.sql" in paths
        assert "snapshots/snapshots.yml" in paths

    def test_rename_refuses_a_surviving_python_ref(self, project: Path):
        _write(
            project / "models/marts/py_orders.py",
            'def model(dbt, session):\n    return dbt.ref("stg_orders")\n',
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_orders", "stg_order_events")

        assert "py_orders.py" in str(exc.value)
        assert "Python reader" in str(exc.value)

    def test_rename_accepts_when_the_python_reader_is_updated(self, project: Path):
        _write(
            project / "models/marts/py_orders.py",
            'def model(dbt, session):\n    return dbt.ref("stg_orders")\n',
        )

        result = _propagate(
            project,
            "model",
            "stg_orders",
            "stg_order_events",
            extra_edits=[
                PlanEdit(
                    path="models/marts/py_orders.py",
                    new_content="def model(dbt, session):\n"
                    '    return dbt.ref("stg_order_events")\n',
                    kind=EditKind.MODEL_SQL,
                )
            ],
        )

        paths = {edit.path for edit in result.edits}
        assert "models/marts/py_orders.py" in paths
        assert ("models/staging/stg_orders.sql", EditOp.DELETE) in {
            (e.path, e.op) for e in result.edits
        }

    def test_remove_refuses_a_surviving_python_ref(self, project: Path):
        _write(project / "models/staging/stg_isolated.sql", "select 1 as id\n")
        _write(
            project / "models/marts/py_isolated.py",
            'def model(dbt, session):\n    return dbt.ref("stg_isolated")\n',
        )

        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "model", "stg_isolated")

        assert "py_isolated.py" in str(exc.value)


class TestYamlVarPropagation:
    def test_var_rename_rewrites_yaml_var_calls(self, project: Path):
        _write(
            project / "dbt_project.yml",
            'name: shop\nprofile: shop\nversion: "1.0"\n'
            "models:\n  shop:\n"
            "    +enabled: \"{{ var('using_department') }}\"\n"
            "vars:\n  using_department: true\n",
        )
        _write(
            project / "models/staging/schema.yml",
            "version: 2\nmodels:\n  - name: stg_orders\n    config:\n"
            "      enabled: \"{{ var('using_department') }}\"\n",
        )
        result = _propagate(project, "var", "using_department", "dept_enabled")
        edits = {e.path: e.new_content for e in result.edits}
        assert "dept_enabled: true" in edits["dbt_project.yml"]
        assert "var('dept_enabled')" in edits["dbt_project.yml"]
        assert "using_department" not in edits["dbt_project.yml"]
        assert "var('dept_enabled')" in edits["models/staging/schema.yml"]
        assert "using_department" not in edits["models/staging/schema.yml"]
        assert result.sites["project_yml_var"] == 1
        assert result.sites["var_call"] == 2

    def test_plain_var_removal_refuses_when_yaml_readers_survive(self, project: Path):
        _write(
            project / "dbt_project.yml",
            'name: shop\nprofile: shop\nversion: "1.0"\n'
            "models:\n  shop:\n"
            "    +enabled: \"{{ var('using_department') }}\"\n"
            "vars:\n  using_department: true\n",
        )
        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "var", "using_department")
        assert "dbt_project.yml" in str(exc.value)

    def test_var_rename_refuses_when_yaml_contains_dynamic_var_read(
        self, project: Path
    ):
        _write(
            project / "dbt_project.yml",
            'name: shop\nprofile: shop\nversion: "1.0"\n'
            "models:\n  shop:\n"
            '    +enabled: "{{ var(dynamic_flag) }}"\n'
            "vars:\n  using_department: true\n",
        )
        with pytest.raises(PropagationRefusedError) as exc:
            _propagate(project, "var", "using_department", "dept_enabled")
        assert "dynamic_flag" in str(exc.value) or "dbt_project.yml" in str(exc.value)

    def test_var_rename_rewrites_yaml_scalar_with_hash_and_comment(self, project: Path):
        _write(
            project / "dbt_project.yml",
            'name: shop\nprofile: shop\nversion: "1.0"\n'
            "models:\n  shop:\n"
            "    +schema: \"prefix#{{ var('using_department') }}\" # note\n"
            "vars:\n  using_department: true\n",
        )
        result = _propagate(project, "var", "using_department", "dept_enabled")
        edits = {e.path: e.new_content for e in result.edits}
        assert "prefix#{{ var('dept_enabled') }}\" # note" in edits["dbt_project.yml"]
        assert "using_department" not in edits["dbt_project.yml"]
        assert result.sites["var_call"] == 1

    def test_var_rename_rewrites_single_quoted_yaml_scalar_with_doubled_quotes(
        self, project: Path
    ):
        _write(
            project / "dbt_project.yml",
            'name: shop\nprofile: shop\nversion: "1.0"\n'
            "models:\n  shop:\n"
            "    +schema: '{{ var(''using_department'') }}'\n"
            "vars:\n  using_department: true\n",
        )
        result = _propagate(project, "var", "using_department", "dept_enabled")
        edits = {e.path: e.new_content for e in result.edits}
        assert "var(''dept_enabled'')" in edits["dbt_project.yml"]
        assert "using_department" not in edits["dbt_project.yml"]
        assert result.sites["var_call"] == 1


class TestColumnParseLimit:
    """A statement the column scan reads as an opaque command is a limit, in
    whichever statement of the file it sits."""

    @pytest.fixture
    def opaque(self, project: Path) -> Path:
        # The opaque statement comes second: the scan has to read every one.
        _write(
            project / "models/marts/mart_c.sql",
            "select order_id from {{ ref('int_orders') }};\n"
            "CREATE POLICY p ON t USING (owner_id = current_user)\n",
        )
        return project

    def test_a_later_opaque_statement_is_a_column_parse_limit(self, opaque: Path):
        from exmergo_dex_core.references import ReferenceIndex, column_parse_limit

        index = ReferenceIndex(load(opaque), scan_packages=False)

        assert "models/marts/mart_c.sql" in index.column_unread
        assert column_parse_limit("models/marts/mart_c.sql") in index.limits

    def test_a_column_rename_is_refused(self, opaque: Path):
        with pytest.raises(PropagationRefusedError, match="cannot promise"):
            _propagate(opaque, "column", "stg_orders.order_id", "order_key")


class TestFilesThatBuildNoNode:
    """A singular test, an analysis or a macro is no node of the project graph
    (#1713), and still breaks when a column it reads is renamed or removed."""

    READERS = pytest.mark.parametrize(
        ("path", "sql"),
        [
            ("tests/no_blank.sql", "select amount from {{ ref('MODEL') }}\n"),
            ("analyses/look.sql", "select amount from {{ ref('MODEL') }}\n"),
            (
                "macros/totals.sql",
                "{% macro totals() %}\nselect amount from {{ ref('MODEL') }}\n"
                "{% endmacro %}\n",
            ),
        ],
    )

    @READERS
    @pytest.mark.parametrize("model", ["stg_orders", "mart_a"])
    def test_a_rename_reaches_it(self, project: Path, path: str, sql: str, model: str):
        _write(project / path, sql.replace("MODEL", model))

        result = _propagate(project, "column", "stg_orders.amount", "total")

        edits = {edit.path: edit.new_content for edit in result.edits}
        assert "select total from" in edits[path]

    @READERS
    def test_a_removal_that_leaves_its_read_is_refused(
        self, project: Path, path: str, sql: str
    ):
        _write(project / path, sql.replace("MODEL", "mart_a"))

        with pytest.raises(PropagationRefusedError, match=path):
            _propagate(project, "column", "mart_a.amount")

    @READERS
    def test_its_read_is_attributed_to_the_model(
        self, project: Path, path: str, sql: str
    ):
        from exmergo_dex_core.references import ReferenceIndex

        _write(project / path, sql.replace("MODEL", "mart_a"))
        index = ReferenceIndex(load(project), scan_packages=False)

        notes = {
            hit.path: hit.note
            for hit in index.references_to("mart_a.amount", "column")[0]
        }
        assert notes[path] == "lineage_resolved"
        assert index.below("mart_a").nodes == frozenset()

    def test_one_reading_another_lineage_is_left_alone(self, project: Path):
        _write(
            project / "tests/no_blank.sql",
            "select order_id from {{ ref('stg_customers') }}\n",
        )

        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        assert "tests/no_blank.sql" not in {edit.path for edit in result.edits}

    @pytest.mark.parametrize(
        ("path", "wrap"),
        [
            ("tests/both.sql", "%s"),
            ("analyses/both.sql", "%s"),
            ("macros/both.sql", "{%% macro both() %%}\n%s{%% endmacro %%}\n"),
        ],
    )
    def test_one_reading_two_columns_of_the_name_refuses_the_rename(
        self, project: Path, path: str, wrap: str
    ):
        """Renaming by name would rewrite `c.order_id`, another model's column."""

        _write(
            project / path,
            wrap % "select o.order_id, c.order_id as other\n"
            "from {{ ref('stg_orders') }} o\n"
            "join {{ ref('stg_customers') }} c on o.customer_id = c.region\n",
        )

        with pytest.raises(PropagationRefusedError, match=f"{path}: 'c.order_id'"):
            _propagate(project, "column", "stg_orders.order_id", "order_key")

    @pytest.mark.parametrize("folder", ["tests", "analyses", "macros"])
    def test_one_named_after_a_model_is_not_that_model(
        self, project: Path, folder: str
    ):
        """The model of the same name reads another lineage, and is left alone."""

        _write(
            project / folder / "stg_customers.sql",
            "select order_id from {{ ref('stg_orders') }}\n",
        )

        result = _propagate(project, "column", "stg_orders.order_id", "order_key")

        paths = {edit.path for edit in result.edits}
        assert f"{folder}/stg_customers.sql" in paths
        assert "models/staging/stg_customers.sql" not in paths

    def test_a_removal_leaves_one_named_after_the_model_to_the_caller(
        self, project: Path
    ):
        """It reads the model; it is not the model the column is removed from."""

        _write(
            project / "analyses/mart_a.sql",
            "select order_id, amount from {{ ref('mart_a') }}\n",
        )

        with pytest.raises(PropagationRefusedError, match=r"analyses/mart_a\.sql"):
            _propagate(project, "column", "mart_a.amount")


@pytest.mark.parametrize(
    "schema",
    [
        "models:\n  - name: dim\n    columns:\n      - name: extra\n",
        "models:\n  - name: dim\n    versions:\n      - v: 1\n        columns:\n"
        "          - name: extra\n",
    ],
    ids=["model", "version"],
)
def test_removing_the_only_column_leaves_an_empty_list(tmp_path: Path, schema: str):
    """An empty `columns:` key parses as None, which dbt refuses."""

    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    versioned = "versions:" in schema
    model = "models/dim_v1.sql" if versioned else "models/dim.sql"
    _write(tmp_path / model, "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/schema.yml", schema)
    new_sql = PlanEdit(
        path=model, kind=EditKind.MODEL_SQL, new_content="select 1 as id\n"
    )

    target = "dim.v1.extra" if versioned else "dim.extra"
    result = _propagate(tmp_path, "column", target, extra_edits=[new_sql])

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    entry = yaml.safe_load(written.new_content)["models"][0]
    assert (entry["versions"][0] if versioned else entry)["columns"] == []


@pytest.mark.parametrize(
    ("schema", "kept"),
    [
        (
            "models:\n  - name: dim\n    columns: &cols  # keep\n      - name: extra\n",
            "columns: &cols []  # keep\n",
        ),
        (
            "models:\n  - name: dim\n    columns: [{name: extra}]\n",
            "- name: dim\n",
        ),
    ],
    ids=["anchor-and-comment", "flow"],
)
def test_emptying_a_column_list_keeps_what_surrounds_it(
    tmp_path: Path, schema: str, kept: str
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/other.sql", "select 1 as id\n")
    _write(tmp_path / "models/schema.yml", schema)
    new_sql = PlanEdit(
        path="models/dim.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )

    result = _propagate(tmp_path, "column", "dim.extra", extra_edits=[new_sql])

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    assert kept in written.new_content
    assert "extra" not in written.new_content
    yaml.safe_load(written.new_content)


def _remove_extra(root: Path, schema: str) -> str:
    _write(root / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(root / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(root / "models/other.sql", "select 1 as extra\n")
    _write(root / "models/schema.yml", schema)
    new_sql = PlanEdit(
        path="models/dim.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )
    result = _propagate(root, "column", "dim.extra", extra_edits=[new_sql])
    return next(e for e in result.edits if e.path == "models/schema.yml").new_content


def test_a_columns_key_inside_meta_is_not_a_column_list(tmp_path: Path):
    written = _remove_extra(
        tmp_path,
        "models:\n  - name: dim\n    columns:\n"
        "      - {name: extra, config: {meta: {columns: [id]}}}\n"
        "      - name: id\n",
    )

    assert yaml.safe_load(written)["models"][0]["columns"] == [{"name": "id"}]


def test_emptying_a_flow_list_keeps_its_anchor(tmp_path: Path):
    written = _remove_extra(
        tmp_path, "models:\n  - name: dim\n    columns: &cols [{name: extra}]\n"
    )

    assert "columns: &cols []\n" in written


@pytest.mark.parametrize(
    "shared",
    ["&cols\n      - name: extra\n", "&cols [{name: extra}]\n"],
    ids=["block", "flow"],
)
@pytest.mark.parametrize("names", [("dim", "other"), ("other", "dim")])
def test_emptying_a_shared_column_list_is_refused(
    tmp_path: Path, shared: str, names: tuple[str, str]
):
    """Emptying it would also change the model that only aliases it."""

    owner, reader = names
    schema = (
        f"models:\n  - name: {owner}\n    columns: {shared}"
        f"  - name: {reader}\n    columns: *cols\n"
    )

    with pytest.raises(PropagationRefusedError, match="YAML alias"):
        _remove_extra(tmp_path, schema)


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        (
            "models:\n  - name: dim\n    columns: "
            "[{name: id, data_tests: [unique]}, {name: extra}]\n",
            "models:\n  - name: dim\n    columns: [{name: id, data_tests: [unique]}]\n",
        ),
        (
            "models:\n  - {name: dim, columns: [{name: id}, {name: extra}]}\n",
            "models:\n  - {name: dim, columns: [{name: id}]}\n",
        ),
        (
            "models: [{name: dim, columns: [{name: id}, {name: extra}]}]\n",
            "models: [{name: dim, columns: [{name: id}]}]\n",
        ),
        (
            "models:\n  - name: dim\n    # about the columns\n"
            "    columns: [{name: id}, {name: extra}]\n",
            "models:\n  - name: dim\n    # about the columns\n"
            "    columns: [{name: id}]\n",
        ),
        (
            "models:\n  - name: dim\n    columns:\n"
            "      - {name: id}\n      - {name: extra}\n",
            "models:\n  - name: dim\n    columns:\n      - {name: id}\n",
        ),
        (
            "models:\n  - {name: dim, columns: [{name: extra}]}\n"
            "  - {name: other, columns: [{name: extra}]}\n",
            "models:\n  - {name: dim, columns: []}\n"
            "  - {name: other, columns: [{name: extra}]}\n",
        ),
    ],
    ids=[
        "one-line-list",
        "one-line-entry",
        "one-line-models",
        "comment-above-the-list",
        "one-line-entry-in-a-block-list",
        "only-column",
    ],
)
def test_a_column_that_shares_its_line_is_removed_alone(
    tmp_path: Path, schema: str, expected: str
):
    assert _remove_extra(tmp_path, schema) == expected


@pytest.mark.parametrize(
    ("kind", "name", "path", "before", "after"),
    [
        (
            "var",
            "b",
            "dbt_project.yml",
            "# about the vars\nvars: {a: 1, b: 2}\n",
            "# about the vars\nvars: {a: 1}\n",
        ),
        (
            "source",
            "raw.b",
            "models/sources.yml",
            "sources:\n  - name: raw\n    tables: [{name: a}, {name: b}]\n",
            "sources:\n  - name: raw\n    tables: [{name: a}]\n",
        ),
        (
            "model",
            "later",
            "models/schema.yml",
            "models: [{name: dim}, {name: later}]\n",
            "models: [{name: dim}]\n",
        ),
    ],
    ids=["var", "source", "model"],
)
def test_a_definition_that_shares_its_line_is_removed_alone(
    tmp_path: Path, kind: str, name: str, path: str, before: str, after: str
):
    project = 'name: shop\nprofile: shop\nversion: "1.0"\n'
    _write(tmp_path / "dbt_project.yml", project)
    _write(tmp_path / "models/dim.sql", "select {{ var('a', 0) }} as id\n")
    _write(tmp_path / "models/later.sql", "select 1 as id\n")
    head = project if path == "dbt_project.yml" else ""
    _write(tmp_path / path, head + before)

    result = _propagate(tmp_path, kind, name)

    written = next(e for e in result.edits if e.path == path)
    assert written.new_content == head + after


def test_a_sole_entry_makes_way_for_the_exclude_added_beside_it(tmp_path: Path):
    """`dim.v1` also runs the shared entry's test, so it gains an `exclude`."""

    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    for model in ("dim_v1", "dim_v2"):
        _write(tmp_path / f"models/{model}.sql", "select 1 as id, 2 as extra\n")
    _write(
        tmp_path / "models/schema.yml",
        "models:\n  - name: dim\n    latest_version: 1\n    columns:\n"
        "      - name: extra\n        data_tests: [not_null]\n    versions:\n"
        "      - v: 1\n        columns:\n          - name: extra\n      - v: 2\n",
    )
    new_sql = PlanEdit(
        path="models/dim_v1.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )

    result = _propagate(tmp_path, "column", "dim.v1.extra", extra_edits=[new_sql])

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    version = yaml.safe_load(written.new_content)["models"][0]["versions"][0]
    assert version["columns"] == [{"include": "all", "exclude": ["extra"]}]


def _shared_column_schema(kind: str, first: str, second: str) -> str:
    if kind == "alias":
        return (
            f"models:\n"
            f"  - name: {first}\n"
            f"    columns: &cols\n"
            f"      - name: id\n"
            f"      - name: extra\n"
            f"        description: about extra\n"
            f"  - name: {second}\n"
            f"    columns: *cols\n"
        )
    return (
        f"models:\n"
        f"  - &base\n"
        f"    name: {first}\n"
        f"    columns:\n"
        f"      - name: id\n"
        f"      - name: extra\n"
        f"        description: about extra\n"
        f"  - <<: *base\n"
        f"    name: {second}\n"
    )


@pytest.mark.parametrize("kind", ["alias", "merge"])
@pytest.mark.parametrize("order", [("dim", "other"), ("other", "dim")])
def test_removing_a_shared_column_refuses_when_other_model_is_outside_change(
    tmp_path: Path, kind: str, order: tuple[str, str]
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/other.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/schema.yml", _shared_column_schema(kind, *order))
    new_sql = PlanEdit(
        path="models/dim.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )

    with pytest.raises(PropagationRefusedError, match=r"dim.*other"):
        _propagate(tmp_path, "column", "dim.extra", extra_edits=[new_sql])


@pytest.mark.parametrize("kind", ["alias", "merge"])
@pytest.mark.parametrize("order", [("dim", "other"), ("other", "dim")])
def test_renaming_a_shared_column_refuses_when_other_model_is_outside_change(
    tmp_path: Path, kind: str, order: tuple[str, str]
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/other.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/schema.yml", _shared_column_schema(kind, *order))

    with pytest.raises(PropagationRefusedError, match=r"dim.*other"):
        _propagate(tmp_path, "column", "dim.extra", "total")


@pytest.mark.parametrize("kind", ["alias", "merge"])
@pytest.mark.parametrize("order", [("dim", "other"), ("other", "dim")])
def test_renaming_a_shared_column_succeeds_when_all_sharing_models_are_in_scope(
    tmp_path: Path, kind: str, order: tuple[str, str]
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(
        tmp_path / "models/other.sql",
        "select id, extra from {{ ref('dim') }}\n",
    )
    _write(tmp_path / "models/schema.yml", _shared_column_schema(kind, *order))

    result = _propagate(tmp_path, "column", "dim.extra", "total")

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    models = {m["name"]: m for m in yaml.safe_load(written.new_content)["models"]}
    assert [c["name"] for c in models["dim"]["columns"]] == ["id", "total"]
    assert [c["name"] for c in models["other"]["columns"]] == ["id", "total"]


def test_merge_key_with_own_columns_is_not_treated_as_sharing(tmp_path: Path):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/other.sql", "select 1 as id, 2 as extra\n")
    _write(
        tmp_path / "models/schema.yml",
        "models:\n"
        "  - &base\n"
        "    name: dim\n"
        "    columns:\n"
        "      - name: id\n"
        "      - name: extra\n"
        "  - <<: *base\n"
        "    name: other\n"
        "    columns:\n"
        "      - name: id\n"
        "      - name: extra\n",
    )

    renamed = _propagate(tmp_path, "column", "dim.extra", "total")
    written = next(e for e in renamed.edits if e.path == "models/schema.yml")
    models = {m["name"]: m for m in yaml.safe_load(written.new_content)["models"]}
    assert [c["name"] for c in models["dim"]["columns"]] == ["id", "total"]
    assert [c["name"] for c in models["other"]["columns"]] == ["id", "extra"]

    new_sql = PlanEdit(
        path="models/dim.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )
    removed = _propagate(tmp_path, "column", "dim.extra", extra_edits=[new_sql])
    written_rm = next(e for e in removed.edits if e.path == "models/schema.yml")
    models_rm = {m["name"]: m for m in yaml.safe_load(written_rm.new_content)["models"]}
    assert [c["name"] for c in models_rm["dim"]["columns"]] == ["id"]
    assert [c["name"] for c in models_rm["other"]["columns"]] == ["id", "extra"]


def test_renaming_model_referenced_in_merged_relationship_test_edits_once(
    tmp_path: Path,
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/parent.sql", "select 1 as id\n")
    _write(tmp_path / "models/dim.sql", "select 1 as parent_id\n")
    _write(tmp_path / "models/other.sql", "select 1 as parent_id\n")
    _write(
        tmp_path / "models/schema.yml",
        "models:\n"
        "  - name: parent\n"
        "  - &dim_base\n"
        "    name: dim\n"
        "    columns:\n"
        "      - name: parent_id\n"
        "        tests:\n"
        "          - relationships:\n"
        "              to: ref('parent')\n"
        "              field: id\n"
        "  - <<: *dim_base\n"
        "    name: other\n",
    )

    result = _propagate(tmp_path, "model", "parent", "parent2")

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    assert "ref('parent2')" in written.new_content
    assert "ref('parent')" not in written.new_content


def test_renaming_unrelated_model_tolerates_merged_semantic_dimension_name(
    tmp_path: Path,
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim.sql", "select 1 as id, current_date as ds\n")
    _write(tmp_path / "models/other.sql", "select 1 as id\n")
    _write(
        tmp_path / "models/schema.yml",
        "x-dim-name: &dim_name\n"
        "  name: ds\n"
        "models:\n"
        "  - name: dim\n"
        "  - name: other\n"
        "semantic_models:\n"
        "  - name: sm_dim\n"
        "    model: ref('dim')\n"
        "    dimensions:\n"
        "      - <<: *dim_name\n"
        "        type: time\n",
    )

    result = _propagate(tmp_path, "model", "other", "other2")

    written = next(e for e in result.edits if e.path == "models/schema.yml")
    assert "name: other2" in written.new_content


def test_removing_shared_column_between_two_versions_of_same_model_refuses(
    tmp_path: Path,
):
    _write(tmp_path / "dbt_project.yml", 'name: shop\nprofile: shop\nversion: "1.0"\n')
    _write(tmp_path / "models/dim_v1.sql", "select 1 as id, 2 as extra\n")
    _write(tmp_path / "models/dim_v2.sql", "select 1 as id, 2 as extra\n")
    _write(
        tmp_path / "models/schema.yml",
        "models:\n"
        "  - name: dim\n"
        "    versions:\n"
        "      - v: 1\n"
        "        columns: &vcols\n"
        "          - name: id\n"
        "          - name: extra\n"
        "      - v: 2\n"
        "        columns: *vcols\n",
    )
    new_sql = PlanEdit(
        path="models/dim_v1.sql",
        kind=EditKind.MODEL_SQL,
        new_content="select 1 as id\n",
    )

    with pytest.raises(PropagationRefusedError, match=r"dim\.v1.*dim\.v2"):
        _propagate(tmp_path, "column", "dim.v1.extra", extra_edits=[new_sql])
