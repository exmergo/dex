"""The surgical rewrite primitive: change the name, move nothing else.

Every test here is really the same assertion in a different surface: the bytes
that named the thing changed, and every other byte is where it was. That is what
makes a propagation plan reviewable, so it is what gets asserted rather than the
rewrite merely producing valid SQL.

The last group covers the post-condition, which exists because a splice at a
wrong offset produces SQL that still parses. Nothing else would catch that.
"""

from __future__ import annotations

import pytest

from exmergo_dex_core.transform.rewrite import (
    RewriteError,
    column_anchor,
    column_tests,
    column_tests_span,
    jinja_names,
    output_columns,
    prevailing_test_key,
    project_column_in_sql,
    removal_start,
    rename_column_in_sql,
    splice,
    unproject_column_in_sql,
    yaml_blocks,
    yaml_names,
)

MODEL = """{{ config(materialized='table') }}

with base as (
    select
        order_id,          -- the natural key
        amount
    from {{ ref('raw_orders') }}
)

select
    b.order_id,
    b.amount as order_id_amount,
    upper(b.status) as order_id
from base b
join {{ ref('order_id') }} o on o.order_id = b.order_id
"""


class TestColumnRename:
    def test_renames_every_column_use_and_nothing_else(self):
        result = rename_column_in_sql(MODEL, "m.sql", "order_id", "order_key")

        assert result.changed == 5
        # The comment, the config header and the indentation are byte-identical.
        assert "order_key,          -- the natural key" in result.content
        assert result.content.startswith("{{ config(materialized='table') }}")
        # A model called `order_id` is not a column called `order_id`.
        assert "{{ ref('order_id') }}" in result.content
        # A different column that merely contains the name is untouched.
        assert "as order_id_amount" in result.content

    def test_leaves_a_table_that_shares_the_column_name_alone(self):
        sql = "select order_id from order_id\n"

        result = rename_column_in_sql(sql, "m.sql", "order_id", "order_key")

        assert result.content == "select order_key from order_id\n"

    def test_a_star_carries_the_column_through_without_an_edit(self):
        result = rename_column_in_sql(
            "select * from {{ ref('x') }}\n", "m.sql", "a", "b"
        )

        assert result.star is True
        assert result.changed == 0
        assert result.content == "select * from {{ ref('x') }}\n"

    def test_a_set_operation_is_refused_rather_than_guessed_at(self):
        sql = "select a from x\nunion all\nselect b from y\n"

        with pytest.raises(RewriteError, match="set operation"):
            rename_column_in_sql(sql, "m.sql", "a", "c")

    def test_unparseable_sql_names_the_file(self):
        with pytest.raises(RewriteError, match=r"m\.sql"):
            rename_column_in_sql("select from from from\n", "m.sql", "a", "b")


class TestProjection:
    def test_adds_a_column_at_the_existing_indentation(self):
        sql = "select\n    a,\n    b\nfrom {{ ref('x') }}\n"

        result = project_column_in_sql(sql, "m.sql", "upper(a)", "shout")

        assert result.content == (
            "select\n    a,\n    b,\n    upper(a) as shout\nfrom {{ ref('x') }}\n"
        )

    def test_a_bare_passthrough_carries_no_redundant_alias(self):
        result = project_column_in_sql(
            "select a\nfrom {{ ref('x') }}\n", "m.sql", "z", "z"
        )

        assert "z\nfrom" in result.content
        assert " as z" not in result.content

    def test_a_column_already_projected_is_left_alone(self):
        sql = "select a, z from {{ ref('x') }}\n"

        assert project_column_in_sql(sql, "m.sql", "q", "z").changed == 0

    def test_an_aggregating_model_refuses_a_bare_column(self):
        """A GROUP BY makes a bare column neither grouped nor aggregated.

        Which of the two it should be is a question about the model's grain, so
        the refusal names both options rather than picking one and producing SQL
        that fails at `dbt run`.
        """

        sql = "select region, count(*) as n\nfrom {{ ref('x') }}\ngroup by region\n"

        with pytest.raises(RewriteError, match="GROUP BY"):
            project_column_in_sql(sql, "m.sql", "upper(region)", "shout")

    def test_an_aggregating_model_accepts_an_aggregate(self):
        sql = "select region, count(*) as n\nfrom {{ ref('x') }}\ngroup by region\n"

        result = project_column_in_sql(sql, "m.sql", "max(amount)", "biggest")

        assert "max(amount) as biggest" in result.content


class TestProjectionRemoval:
    SQL = "select\n    a,\n    b,          -- money\n    c\nfrom {{ ref('x') }}\n"

    @pytest.mark.parametrize(
        ("column", "expected"),
        [
            ("a", "select\n    b,          -- money\n    c\nfrom {{ ref('x') }}\n"),
            ("b", "select\n    a,\n    c\nfrom {{ ref('x') }}\n"),
            ("c", "select\n    a,\n    b          -- money\nfrom {{ ref('x') }}\n"),
        ],
    )
    def test_takes_the_column_its_comma_and_its_own_comment(self, column, expected):
        assert unproject_column_in_sql(self.SQL, "m.sql", column).content == expected

    def test_refuses_to_empty_a_model(self):
        with pytest.raises(RewriteError, match="only column"):
            unproject_column_in_sql("select a from {{ ref('x') }}\n", "m.sql", "a")


SCHEMA = """version: 2
models:
  - name: stg_orders
    description: "keyed by order_id"
    columns:
      - name: order_id
        description: the order_id column
        tests:
          - unique
      - name: amount

  - name: stg_customers
"""


class TestYaml:
    def test_a_description_containing_the_name_is_not_a_reference(self):
        """The reason this walks the structure instead of scanning the text.

        A column's description routinely contains the column's own name, and a
        rename that rewrote prose would change what the project says about itself
        without changing what it computes.
        """

        named = [n.name for n in yaml_names(SCHEMA)]

        assert named.count("order_id") == 1
        spans = [n for n in yaml_names(SCHEMA) if n.name == "order_id"]
        assert SCHEMA[spans[0].span[0] : spans[0].span[1]] == "order_id"
        assert spans[0].form == "yaml_column"

    def test_a_column_entry_ends_before_its_sibling(self):
        """PyYAML's own `end_mark` runs past a block node into the next entry.

        Trusting it makes removing one column take the column below it with it,
        in a file the reviewer sees as a single deletion.
        """

        block = next(
            b
            for b in yaml_blocks(SCHEMA)
            if b.form == "yaml_column" and b.name == "order_id"
        )

        removed = splice(SCHEMA, [(block.span[0], block.span[1], "")])

        assert "- name: amount" in removed
        assert "- name: order_id" not in removed
        assert "name: stg_customers" in removed

    def test_nested_semantic_exprs_are_read_under_their_model(self):
        """The latest spec's metrics and derived semantics (#2101).

        A bare ``expr`` is the column it names. A computed one and a simple
        metric with no ``expr`` are recorded under their own forms, so a rename
        can refuse them by line. A derived metric's ``expr`` names metrics, so
        it is not read as a column at all.
        """

        content = (
            "version: 2\n"
            "models:\n"
            "  - name: orders\n"
            "    columns:\n      - name: amount\n"
            "    derived_semantics:\n"
            "      dimensions:\n"
            "        - name: band\n          type: categorical\n"
            "          expr: amount * 2\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
            "      - name: quantity\n        type: simple\n        agg: sum\n"
            "      - name: doubled\n        type: derived\n"
            "        expr: revenue * 2\n        input_metrics: [revenue]\n"
        )

        nested = [
            (name.name, name.form, name.owner, content[name.span[0] : name.span[1]])
            for name in yaml_names(content)
            if name.form.startswith("semantic_expr")
        ]

        assert nested == [
            ("amount * 2", "semantic_expr_computed", "orders", "amount * 2"),
            ("amount", "semantic_expr", "orders", "amount"),
            ("quantity", "semantic_expr_implicit", "orders", "quantity"),
        ]

    def test_a_column_entity_or_dimension_is_read_with_its_column(self):
        """A member with no ``name:`` of its own takes the column's (#2101).

        Its occurrence carries the splice that states that name explicitly, so
        a rename keeps the member's name. An explicit ``expr`` is read beside
        it, bare or computed.
        """

        content = (
            "version: 2\n"
            "models:\n"
            "  - name: orders\n"
            "    agg_time_dimension: ordered_at\n"
            "    columns:\n"
            "      - name: order_id\n        entity: primary\n"
            "      - name: ordered_at\n        dimension: {type: time}\n"
            "      - name: amount\n"
            "        dimension: {type: categorical, expr: amount * 2}\n"
            "      - name: customer_id\n"
            "        entity: {type: foreign, name: customer, expr: customer_id}\n"
            "      - name: shipped_at\n"
            "        dimension: {name: ~, type: time}\n"
        )

        semantic = [
            (name.name, name.form, name.owner, name.keep)
            for name in yaml_names(content)
            if name.form.startswith("semantic_expr")
        ]

        assert [(name, form, owner) for name, form, owner, _keep in semantic] == [
            ("order_id", "semantic_expr", "orders"),
            ("ordered_at", "semantic_expr", "orders"),
            ("amount", "semantic_expr", "orders"),
            ("amount * 2", "semantic_expr_computed", "orders"),
            ("customer_id", "semantic_expr", "orders"),
            ("shipped_at", "semantic_expr", "orders"),
        ]
        keeps = [keep for _name, _form, _owner, keep in semantic if keep]
        assert [keep[2] for keep in keeps] == [
            "{type: primary, name: order_id}",
            "name: ordered_at, ",
            "name: amount, ",
            "shipped_at",
        ]

    def test_a_versioned_models_nested_expr_applies_to_its_versions(self):
        content = (
            "version: 2\n"
            "models:\n"
            "  - name: orders\n"
            "    latest_version: 2\n"
            "    versions:\n      - v: 1\n      - v: 2\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: amount\n"
        )

        expr = next(n for n in yaml_names(content) if n.form == "semantic_expr")

        assert expr.owner == "orders"
        assert expr.versions == ["orders.v1", "orders.v2"]

    def test_a_null_column_member_is_refused_not_given_a_type(self):
        for value in ("", " ~", " null"):
            content = (
                "version: 2\nmodels:\n  - name: orders\n"
                "    columns:\n      - name: ordered_at\n"
                f"        dimension:{value}\n"
            )

            member = next(
                n for n in yaml_names(content) if n.form.startswith("semantic_")
            )

            assert member.form == "semantic_member_shared"
            assert member.keep is None

    def test_a_versioned_columns_shared_member_is_refused(self):
        """The alias sits under a version's own ``columns:``, where the
        shared-node set must still reach the walk."""
        content = (
            "version: 2\nmodels:\n  - name: orders\n"
            "    columns:\n      - name: ordered_at\n"
            "        dimension: &dim\n          type: time\n"
            "    versions:\n      - v: 2\n        columns:\n"
            "          - name: ordered_at\n            dimension: *dim\n"
        )

        members = [n for n in yaml_names(content) if n.form.startswith("semantic_")]

        assert [n.form for n in members] == [
            "semantic_member_shared",
            "semantic_member_shared",
        ]
        assert members[1].version == "orders.v2"
        assert members[1].keep is None

    def test_a_shared_nested_expr_is_refused_not_rewritten(self):
        """An anchored ``expr`` aliased into another model is written once
        and read in both places, so neither occurrence is rewritable on
        its own: editing the anchor would rename the other model's
        metric too."""

        content = (
            "version: 2\nmodels:\n"
            "  - name: orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n        agg: sum\n"
            "        expr: &column |-\n          amount\n"
            "    derived_semantics:\n"
            "      dimensions:\n"
            "        - name: band\n          type: categorical\n"
            "          expr: &band amount\n"
            "  - name: customers\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: spend\n        type: simple\n        agg: sum\n"
            "        expr: *column\n"
            "    derived_semantics:\n"
            "      dimensions:\n"
            "        - name: band\n          type: categorical\n"
            "          expr: *band\n"
        )

        exprs = [
            (name.name, name.form, name.owner)
            for name in yaml_names(content)
            if name.form.startswith("semantic_")
        ]

        assert exprs == [
            ("amount", "semantic_member_shared", "orders"),
            ("amount", "semantic_member_shared", "orders"),
            ("amount", "semantic_member_shared", "customers"),
            ("amount", "semantic_member_shared", "customers"),
        ]

    def test_a_null_nested_expr_reads_the_column_its_name_spells(self):
        """``expr:``, ``expr: ~`` and ``expr: null`` state no expression, so
        a simple metric reads the column its name spells, as it does with
        no ``expr`` at all. Classifying the token instead would rewrite an
        unrelated ``expr: null`` when a column named ``null`` is renamed.
        """
        for value in ("", " ~", " null"):
            content = (
                "version: 2\nmodels:\n  - name: orders\n"
                "    columns:\n      - name: amount\n"
                "    metrics:\n      - name: amount\n        type: simple\n"
                f"        agg: sum\n        expr:{value}\n"
            )

            exprs = [
                (name.name, name.form, name.owner)
                for name in yaml_names(content)
                if name.form.startswith("semantic_")
            ]

            assert exprs == [("amount", "semantic_expr_implicit", "orders")]

        content = (
            "version: 2\nmodels:\n  - name: orders\n"
            "    columns:\n      - name: 'null'\n"
            "    metrics:\n      - name: revenue\n        type: simple\n"
            "        agg: sum\n        expr: null\n"
        )

        exprs = [
            (name.name, name.form)
            for name in yaml_names(content)
            if name.form.startswith("semantic_")
        ]

        assert exprs == [("revenue", "semantic_expr_implicit")]

    def test_a_merged_nested_expr_is_refused_not_rewritten(self):
        """An ``expr`` merged in from anchored defaults is written once, in
        the defaults, and read by every metric that merges them, so neither
        occurrence is rewritable on its own."""
        content = (
            "version: 2\nmodels:\n"
            "  - name: orders\n"
            "    columns:\n      - name: amount\n"
            "    meta:\n      defaults: &d {expr: amount}\n"
            "    metrics:\n      - name: revenue\n        type: simple\n"
            "        agg: sum\n        <<: *d\n"
            "  - name: customers\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n      - name: spend\n        type: simple\n"
            "        agg: sum\n        <<: *d\n"
        )

        exprs = [
            (name.name, name.form, name.owner)
            for name in yaml_names(content)
            if name.form.startswith("semantic_")
        ]

        assert exprs == [
            ("amount", "semantic_member_shared", "orders"),
            ("amount", "semantic_member_shared", "customers"),
        ]

    def test_a_merged_dimension_defaults_keep_is_refused(self):
        """A dimension whose mapping is merged in from anchored defaults has
        no locally written first key, so stating its inherited name above
        that key would state it in the defaults, for every reader."""
        content = (
            "version: 2\nmodels:\n"
            "  - name: orders\n"
            "    agg_time_dimension: ordered_at\n"
            "    meta:\n      defaults: &d\n        type: time\n"
            "    columns:\n      - name: ordered_at\n"
            "        dimension:\n          <<: *d\n"
            "  - name: customers\n"
            "    agg_time_dimension: signed_up_at\n"
            "    columns:\n      - name: signed_up_at\n"
            "        dimension:\n          <<: *d\n"
        )

        members = [
            (name.name, name.form, name.owner, name.keep)
            for name in yaml_names(content)
            if name.form.startswith("semantic_")
        ]

        assert members == [
            ("ordered_at", "semantic_member_shared", "orders", None),
            ("signed_up_at", "semantic_member_shared", "customers", None),
        ]

    def test_a_block_scalar_nested_expr_spans_only_the_column(self):
        content = (
            "version: 2\n"
            "models:\n"
            "  - name: orders\n"
            "    columns:\n      - name: amount\n"
            "    metrics:\n"
            "      - name: revenue\n        type: simple\n"
            "        expr: |\n          amount\n        agg: sum\n"
        )

        expr = next(n for n in yaml_names(content) if n.form == "semantic_expr")

        assert content[expr.span[0] : expr.span[1]] == "amount"

    def test_a_model_entry_ends_before_the_next_model(self):
        block = next(
            b
            for b in yaml_blocks(SCHEMA)
            if b.form == "yaml_model_entry" and b.name == "stg_orders"
        )

        removed = splice(SCHEMA, [(block.span[0], block.span[1], "")])

        assert "stg_orders" not in removed
        assert "stg_customers" in removed


class TestColumnDeclarations:
    """Editing one column entry inside a schema.yml, by span.

    Every case here is the same assertion as the rest of the module: the bytes
    that declared the thing changed, and every other byte is where it was. What
    makes these worth their own class is that the target is a hand-written file,
    so a comment surviving is part of the contract rather than a nicety.
    """

    FLOW = (
        "version: 2\n"
        "\n"
        "models:\n"
        "  - name: orders\n"
        "    columns:\n"
        "      # the natural key\n"
        "      - name: order_id\n"
        "        tests: [not_null]\n"
        "      - name: customer_id\n"
        "        description: who ordered\n"
        "        tests: [not_null]\n"
        "      - name: status\n"
        "\n"
    )

    BLOCK = (
        "version: 2\n"
        "models:\n"
        "  - name: orders\n"
        "    columns:\n"
        "      - name: order_id\n"
        "        tests:\n"
        "          - not_null\n"
        "          - accepted_values:\n"
        "              values: [1, 2]\n"
    )

    def _spliced(self, content, column, wanted, key="tests"):
        current = column_tests(content, "orders", column)
        span = column_tests_span(content, current, wanted, key=key)
        return content if span is None else splice(content, [span])

    def test_a_flow_list_gains_a_name_without_reflowing_its_line(self):
        out = self._spliced(self.FLOW, "order_id", ["not_null", "unique"])

        assert (
            "        tests: [not_null, "
            "{unique: {config: {meta: {disable_test_samples: true}}}}]\n"
        ) in out
        assert "      # the natural key\n" in out
        assert "        description: who ordered\n" in out

    def test_removing_the_last_test_removes_the_key_not_its_contents(self):
        out = self._spliced(self.FLOW, "customer_id", [])

        assert "tests" not in out.split("- name: customer_id")[1].split("- name:")[0]
        assert "        description: who ordered\n" in out
        assert "tests: []" not in out

    def test_a_column_with_no_test_list_gains_one_at_the_field_indent(self):
        out = self._spliced(self.FLOW, "status", ["not_null"])

        assert out.endswith(
            "      - name: status\n"
            "        tests: "
            "[{not_null: {config: {meta: {disable_test_samples: true}}}}]\n\n"
        )

    def test_two_columns_carrying_the_same_test_are_edited_independently(self):
        content = (
            "version: 2\nmodels:\n  - name: orders\n    columns:\n"
            "      - name: a\n        tests: [not_null]\n"
            "      - name: b\n        tests: [not_null]\n"
        )

        out = self._spliced(content, "b", [])

        # The reader scopes to one column's own span before it looks at a test,
        # so the identical name on the sibling is never a candidate.
        assert "      - name: a\n        tests: [not_null]\n" in out
        assert out.endswith("      - name: b\n")

    def test_a_configured_test_in_the_same_list_is_left_untouched(self):
        out = self._spliced(
            self.BLOCK, "order_id", ["not_null", "accepted_values", "unique"]
        )

        assert "          - accepted_values:\n              values: [1, 2]\n" in out
        assert (
            "          - unique:\n              config:\n                meta:\n"
            "                  disable_test_samples: true\n"
        ) in out

    def test_a_rendered_unsampled_test_is_removable_and_a_configured_one_is_not(self):
        # The flag dex renders marks the item as dex's own; any other body is
        # someone's configuration and stays (#1306).
        rendered = (
            "version: 2\nmodels:\n  - name: orders\n    columns:\n"
            "      - name: order_id\n        tests:\n          - unique\n"
            "          - not_null:\n              config:\n                meta:\n"
            "                  disable_test_samples: true\n"
        )
        configured = rendered.replace(
            "true\n", "true\n                severity: warn\n"
        )

        assert self._spliced(rendered, "order_id", ["unique"]).endswith(
            "        tests:\n          - unique\n"
        )
        assert self._spliced(configured, "order_id", ["unique"]) == configured

    def test_a_block_list_loses_only_the_item_named(self):
        out = self._spliced(self.BLOCK, "order_id", ["accepted_values"])

        assert "          - not_null\n" not in out
        assert "          - accepted_values:\n              values: [1, 2]\n" in out

    def test_a_block_list_item_removed_keeps_the_blank_line_after_it(self):
        content = (
            "version: 2\nmodels:\n  - name: orders\n    columns:\n"
            "      - name: order_id\n"
            "        tests:\n"
            "          - unique\n"
            "          - not_null\n"
            "\n"
            "      - name: status\n"
        )

        out = self._spliced(content, "order_id", ["unique"])

        # The blank line is the separator a human put between two columns, and
        # it belongs to what follows, the same as it does when an entry is removed.
        assert out == (
            "version: 2\nmodels:\n  - name: orders\n    columns:\n"
            "      - name: order_id\n"
            "        tests:\n"
            "          - unique\n"
            "\n"
            "      - name: status\n"
        ), out

    def test_a_new_column_takes_the_indent_the_file_already_uses(self):
        content = (
            "version: 2\nmodels:\n  - name: orders\n    columns:\n"
            "        - name: order_id\n"
        )

        at, indent = column_anchor(content, "orders")

        # Eight spaces here, six in the fixtures above: read from the file rather
        # than assumed, because these files are not ones dex wrote.
        assert indent == "        "
        assert splice(content, [(at, at, f"{indent}- name: discount\n")]).endswith(
            "        - name: order_id\n        - name: discount\n"
        )

    def test_a_model_declaring_no_columns_has_no_anchor(self):
        content = "version: 2\nmodels:\n  - name: orders\n"

        # No precedent to read an indent from and no contract to keep current.
        assert column_anchor(content, "orders") is None

    def test_an_insertion_lands_before_the_blank_line_that_follows(self):
        at, indent = column_anchor(self.FLOW, "orders")

        out = splice(self.FLOW, [(at, at, f"{indent}- name: discount\n")])

        assert out.endswith("      - name: status\n      - name: discount\n\n")

    def test_a_file_keeps_the_test_spelling_it_already_uses(self):
        assert prevailing_test_key(self.FLOW) == "tests"
        assert (
            prevailing_test_key(
                "models:\n  - name: orders\n    columns:\n"
                "      - name: a\n        data_tests: [not_null]\n"
                "      - name: b\n        data_tests: [not_null]\n"
            )
            == "data_tests"
        )
        # No precedent falls back to dbt's current key, which the scaffold writes.
        assert prevailing_test_key("models: []\n") == "data_tests"

    def test_a_unit_test_block_is_not_precedent_for_tests(self):
        # `unit_tests:` ends in `tests:`; counting it would let one unit-test
        # block decide the spelling of every generic test list in the file.
        content = (
            "models:\n  - name: orders\n    columns:\n      - name: a\n"
            "unit_tests:\n  - name: t\n"
        )

        assert prevailing_test_key(content) == "data_tests"

    def test_a_list_that_already_says_it_produces_no_span(self):
        current = column_tests(self.FLOW, "orders", "order_id")

        assert column_tests_span(self.FLOW, current, ["not_null"], key="tests") is None

    def test_more_than_one_change_at_a_time_is_refused(self):
        current = column_tests(self.FLOW, "orders", "order_id")

        with pytest.raises(RewriteError):
            column_tests_span(
                self.FLOW, current, ["unique", "relationships"], key="tests"
            )


def _without(content: str, name: str) -> str:
    """``content`` once the entry called ``name`` is removed from it."""

    [block] = [b for b in yaml_blocks(content, versions=True) if b.name == name]
    return splice(content, [(removal_start(content, block), block.span[1], "")])


class TestFlowStyleEntries:
    """Entries that share a line: a removal takes one and one comma (#2170)."""

    @pytest.mark.parametrize(
        ("content", "name", "expected"),
        [
            ("models: [{name: a}, {name: b}]\n", "b", "models: [{name: a}]\n"),
            ("seeds: [{name: b}, {name: a}]\n", "b", "seeds: [{name: a}]\n"),
            ("snapshots: [{name: b}]\n", "b", "snapshots: []\n"),
            ("metrics: [{name: a}, {name: b}]\n", "b", "metrics: [{name: a}]\n"),
            (
                "sources:\n  - name: raw\n    tables: [{name: a}, {name: b}]\n",
                "raw.b",
                "sources:\n  - name: raw\n    tables: [{name: a}]\n",
            ),
            (
                "models:\n  - {name: m, columns: [{name: a}, {name: b}]}\n",
                "b",
                "models:\n  - {name: m, columns: [{name: a}]}\n",
            ),
            (
                "models:\n  - name: m\n    versions:\n      - v: 1\n"
                "        columns: [{name: a}, {name: b}]\n",
                "b",
                "models:\n  - name: m\n    versions:\n      - v: 1\n"
                "        columns: [{name: a}]\n",
            ),
            ("vars: {a: 1, b: 2}\n", "b", "vars: {a: 1}\n"),
            ("vars: {b: 2}\n", "b", "vars: {}\n"),
            (
                'vars: {"a": 1, "b": [2, {x: \'y, ]\'}], c: 3}\n',
                "b",
                'vars: {"a": 1, c: 3}\n',
            ),
        ],
        ids=[
            "model",
            "seed",
            "snapshot",
            "metric",
            "source-table",
            "column",
            "version-column",
            "var",
            "only-var",
            "nested-value",
        ],
    )
    def test_every_kind_leaves_its_siblings(
        self, content: str, name: str, expected: str
    ):
        assert _without(content, name) == expected

    @pytest.mark.parametrize(
        ("listed", "expected"),
        [
            ("[{name: a}, {name: b}, {name: c}]", "[{name: a}, {name: c}]"),
            ("[{name: a}, {name: b},]", "[{name: a},]"),
            (
                "[\n  {name: a}, {name: b},\n  {name: c}\n]",
                "[\n  {name: a},\n  {name: c}\n]",
            ),
            (
                "[\n  # both\n  {name: b}, {name: c}\n]",
                "[\n  # both\n  {name: c}\n]",
            ),
            (
                "[\n# both\n{name: b}, {name: c}\n]",
                "[\n# both\n{name: c}\n]",
            ),
            (
                "[\n  {name: a}, # on a\n  # on b\n  {name: b}, # b, too\n\n"
                "  # on c\n  {name: c}\n]",
                "[\n  {name: a}, # on a\n  # on c\n  {name: c}\n]",
            ),
            (
                "[\n  {name: a}, # on a\n  {name: b}\n]",
                "[\n  {name: a}, # on a\n]",
            ),
            ("[\n  {name: a},\n  {name: b}\n]", "[\n  {name: a},\n]"),
            ("[\n  {name: a}, {name: b}\n]", "[\n  {name: a}\n]"),
            (
                "[{name: a}, # on a\n  {name: b}]",
                "[{name: a}, # on a\n  ]",
            ),
            ("[{name: a},\n  {name: b}]", "[{name: a}]"),
            (
                "[\n    {name: a}\n  , {name: b} # on b\n  # on c\n  , {name: c}\n]",
                "[\n    {name: a}\n  # on c\n  , {name: c}\n]",
            ),
            (
                "[\n  {name: a}\n  , {name: b},\n  {name: c}\n]",
                "[\n  {name: a}\n  ,\n  {name: c}\n]",
            ),
            (
                "[\n  {name: b} # x, y\n  , {name: c}\n]",
                "[\n  {name: c}\n]",
            ),
        ],
        ids=[
            "middle",
            "trailing-comma",
            "two-a-line",
            "comment-on-a-shared-line",
            "comment-on-a-shared-line-not-indented",
            "one-a-line",
            "one-a-line-last-commented",
            "one-a-line-last",
            "two-a-line-last",
            "a-comment-before-the-last",
            "closed-on-its-line",
            "comma-first",
            "a-comma-on-both-sides",
            "comma-on-the-next-line",
        ],
    )
    def test_the_layout_of_the_list_survives(self, listed: str, expected: str):
        assert _without(f"models: {listed}\n", "b") == f"models: {expected}\n"

    def test_an_alias_is_removed_where_it_is_written(self):
        """Its node carries the position of the entry it repeats."""

        content = (
            "metrics:\n  - &shared {name: b}\nmodels: [*shared, &other {name: a}]\n"
        )
        model = next(b for b in yaml_blocks(content) if b.kind == "model")

        out = splice(content, [(*model.span, "")])

        assert out == "metrics:\n  - &shared {name: b}\nmodels: [&other {name: a}]\n"

    def test_a_one_line_entry_of_a_block_list_goes_as_a_line(self):
        content = "models:\n  - {name: a}\n  # on b\n  - {name: b}\n  - {name: c}\n"

        assert _without(content, "b") == "models:\n  - {name: a}\n  - {name: c}\n"

    def test_the_last_line_of_a_file_takes_its_comment_without_a_line_break(self):
        content = "models:\n  - name: a\n  # on b\n  - name: b"

        assert _without(content, "b") == "models:\n  - name: a\n"


class TestJinja:
    SOURCE = (
        "{% macro shout(column_name) %}{{ column_name }}{% endmacro %}\n"
        "select {{ shout('amount') }} from {{ source('raw', 'orders') }}\n"
        "join {{ ref(var('other')) }} x on true\n"
    )

    def test_reports_a_definition_and_a_call_as_different_forms(self):
        forms = {(n.name, n.form) for n in jinja_names(self.SOURCE)}

        assert ("shout", "definition") in forms
        assert ("shout", "macro_call") in forms

    def test_a_source_names_each_half_separately(self):
        halves = {
            n.form: self.SOURCE[n.span[0] : n.span[1]]
            for n in jinja_names(self.SOURCE)
            if n.kind == "source"
        }

        assert halves == {"source_call_namespace": "raw", "source_call": "orders"}

    def test_an_unresolved_ref_contributes_no_name(self):
        """`{{ ref(var('x')) }}` names a model only dbt can know.

        The inner `var` is reported because it *is* resolvable; the outer `ref`
        is not, and inventing a span for it would give a rewriter somewhere to
        write a name that was never there.
        """

        names = jinja_names(self.SOURCE)

        assert not [n for n in names if n.form == "ref_call"]
        assert next(n for n in names if n.form == "var_call").name == "other"


class TestPostCondition:
    def test_a_rewrite_that_changed_the_wrong_thing_is_caught(self, monkeypatch):
        """The only thing standing between an offset bug and a plausible plan.

        A splice at a wrong offset still parses, so the guarantee cannot come
        from the rewrite succeeding. Here the splice is corrupted to disturb a
        *neighbouring* column, which is exactly the shape an off-by-one produces
        and the reason the check compares the whole output set rather than only
        the column it was asked to rename.
        """

        import exmergo_dex_core.transform.rewrite as rewrite

        real = rewrite.splice
        monkeypatch.setattr(
            rewrite,
            "splice",
            lambda content, edits: real(content, edits).replace(" b ", " zzz "),
        )

        with pytest.raises(RewriteError, match="defect in dex"):
            rewrite.rename_column_in_sql(
                "select a, b from {{ ref('x') }}\n", "m.sql", "a", "c"
            )


class TestSplice:
    def test_overlapping_edits_are_refused_rather_than_reconciled(self):
        with pytest.raises(RewriteError, match="overlapping"):
            splice("abcdef", [(0, 4, "x"), (2, 6, "y")])

    def test_edits_apply_right_to_left_so_offsets_stay_valid(self):
        assert splice("abcdef", [(0, 1, "AAA"), (4, 5, "EEE")]) == "AAAbcdEEEf"

    @pytest.mark.parametrize("order", [1, -1])
    def test_an_insertion_lands_before_a_range_that_starts_where_it_does(self, order):
        edits = [(2, 2, "+"), (2, 4, "")][::order]

        assert splice("abcdef", edits) == "ab+ef"


class TestOutputColumns:
    def test_a_star_is_unknown_not_empty(self):
        assert output_columns("select * from {{ ref('x') }}\n", "m.sql") is None

    def test_an_alias_is_the_output_name(self):
        assert output_columns("select a as b from {{ ref('x') }}\n", "m.sql") == {"b"}


# --- through_ctes: the list a trailing `select * from <cte>` mirrors -----------

SCAFFOLDED = """with source as (
    select * from {{ source('main', 'payments') }}
),

renamed as (
    select
        payment_id,
        method,
        checksum,
        cast(paid_at as timestamp(6)) as paid_at
    from source
)

select * from renamed
"""


class TestThroughCtes:
    """The dbt scaffold's shape: a final star over the CTE that names the columns.

    The outermost SELECT is a star, so without the option every edit is the
    star's no-op; with it, the edit lands in the list a person edits.
    """

    @pytest.mark.parametrize(
        ("column", "gone"),
        [
            ("payment_id", "        payment_id,\n"),
            ("checksum", "        checksum,\n"),
        ],
    )
    def test_removing_a_column_takes_its_own_line_and_nothing_else(self, column, gone):
        result = unproject_column_in_sql(SCAFFOLDED, "m.sql", column, through_ctes=True)

        assert result.changed == 1
        assert result.content == SCAFFOLDED.replace(gone, "", 1)

    def test_the_hand_written_cast_survives_a_neighbour_being_dropped(self):
        """The issue's diff: dropping `checksum` reverted the cast below it."""

        result = unproject_column_in_sql(
            SCAFFOLDED, "m.sql", "checksum", through_ctes=True
        )

        assert "cast(paid_at as timestamp(6)) as paid_at" in result.content

    def test_a_column_projected_through_its_own_cast_goes_whole(self):
        """The last projection: the cast goes, and so does the comma above it."""

        result = unproject_column_in_sql(
            SCAFFOLDED, "m.sql", "paid_at", through_ctes=True
        )

        assert result.content == SCAFFOLDED.replace(
            "        checksum,\n        cast(paid_at as timestamp(6)) as paid_at\n",
            "        checksum\n",
        )

    @pytest.mark.parametrize(
        ("edited", "named"),
        [
            ("checksum as row_checksum,", "projection 'row_checksum'"),
            ("md5(checksum) as checksum_hash,", "projection 'checksum_hash'"),
        ],
    )
    def test_a_column_read_under_another_name_is_refused_by_name(self, edited, named):
        sql = SCAFFOLDED.replace("checksum,", edited)

        with pytest.raises(RewriteError, match=named):
            unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)

    def test_a_column_a_filter_reads_is_refused(self):
        sql = SCAFFOLDED.replace(
            "    from source\n", "    from source\n    where checksum is not null\n"
        )

        with pytest.raises(RewriteError, match="where clause"):
            unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)

    def test_an_expression_reading_other_columns_too_is_refused(self):
        sql = SCAFFOLDED.replace("checksum,", "coalesce(checksum, method) as checksum,")

        with pytest.raises(RewriteError, match="also reads other columns"):
            unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)

    def test_a_literal_under_the_dropped_name_reads_nothing_and_stays(self):
        sql = SCAFFOLDED.replace("checksum,", "'n/a' as checksum,")

        result = unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)

        assert result.changed == 0 and result.content == sql

    def test_adding_a_column_appends_it_to_the_cte_list(self):
        result = project_column_in_sql(
            SCAFFOLDED, "m.sql", "discount", "discount", through_ctes=True
        )

        assert result.changed == 1
        assert result.content == SCAFFOLDED.replace(
            "as paid_at\n    from source",
            "as paid_at,\n        discount\n    from source",
        )

    @pytest.mark.parametrize(
        "edited",
        ["paid_at", "cast(paid_at as timestamp(6)) as paid_at", "paid_at as paid_on"],
    )
    def test_adding_a_column_already_brought_in_is_a_no_op(self, edited):
        """However a person spelled it: an absorbed drift proposes nothing."""

        sql = SCAFFOLDED.replace("cast(paid_at as timestamp(6)) as paid_at", edited)

        result = project_column_in_sql(
            sql, "m.sql", "paid_at", "paid_at", through_ctes=True
        )

        assert result.changed == 0 and result.content == sql

    def test_without_the_option_the_star_is_still_a_star(self):
        """`transform place` and `remove` keep what they had."""

        assert unproject_column_in_sql(SCAFFOLDED, "m.sql", "checksum").star
        assert project_column_in_sql(SCAFFOLDED, "m.sql", "d", "d").star
        assert output_columns(SCAFFOLDED, "m.sql") is None
        assert output_columns(SCAFFOLDED, "m.sql", through_ctes=True) == {
            "payment_id",
            "method",
            "checksum",
            "paid_at",
        }

    def test_a_filter_on_the_final_star_is_seen_through(self):
        """A `where` decides which rows reach the output, not which columns."""

        sql = SCAFFOLDED.replace(
            "select * from renamed\n", "select * from renamed where method = 'card'\n"
        )

        result = unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)

        assert result.changed == 1 and "checksum" not in result.content

    def test_a_star_over_a_join_is_not_followed_and_still_refuses_a_read(self):
        """The star carries both sides, so the list beneath is not the model's
        list; the CTE that names the column is still a read of it."""

        sql = SCAFFOLDED.replace(
            "select * from renamed\n",
            "select * from renamed join {{ ref('methods') }} using (method)\n",
        )

        with pytest.raises(RewriteError, match="projection 'checksum'"):
            unproject_column_in_sql(sql, "m.sql", "checksum", through_ctes=True)
        assert project_column_in_sql(sql, "m.sql", "d", "d", through_ctes=True).star
