{#- dex_relations_exist v1, scaffolded by dex (#1740).

    Whether each named model's relation exists on the current target. A
    partitioned Dagster run of the Dex component (or of a module ejected from
    it) runs this before dbt builds:

        dbt run-operation dex_relations_exist \
            --args '{unique_ids: ["model.shop.fct_events"]}'

    and reads the one line it logs, `DEX_RELATIONS_EXIST <JSON object>`, a
    true or false for each unique id it was asked about. A model whose
    relation does not exist was never built, and a first run of an
    incremental model loads its whole history, so the run refuses a partition
    range narrower than the whole definition unless it sets full_refresh.

    Catalog metadata only: adapter.get_relation reads the warehouse's catalog
    with the adapter's own quoting and case rules, at the database, schema and
    alias the manifest resolved for the model (a custom generate_schema_name
    included). No row is read, and the answer holds no value.

    Edit freely: this file is yours. Re-running
    `dex transform macro dex_relations_exist` proposes a diff back to the
    shipped version.
-#}

{% macro dex_relations_exist(unique_ids=[]) %}
    {%- set answer = {} -%}
    {%- for unique_id in unique_ids -%}
        {%- set node = graph.nodes.get(unique_id) -%}
        {%- if node is not none and node.resource_type == 'model' -%}
            {%- set relation = adapter.get_relation(
                database=node.database,
                schema=node.schema,
                identifier=node.alias
            ) -%}
            {%- do answer.update({unique_id: relation is not none}) -%}
        {%- endif -%}
    {%- endfor -%}
    {%- do log('DEX_RELATIONS_EXIST ' ~ tojson(answer), info=true) -%}
{% endmacro %}
