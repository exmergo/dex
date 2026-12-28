{#-
  dex_log_versions: the rows of an append-only log, each key's versions numbered from
  the newest. The other `dex_log_*` macros read a log through it.

  - `rows`: SQL returning `columns`, whatever `carry` names, `dex_gone` (1 for a row
    that is a delete) and one `dex_value_<n>` per entry of `settle`.
  - `key`: what identifies a record.
  - `order`: what says which version is newest, the strongest first, each greatest
    first. A NULL sorts last.
  - `settle`: the steps of `order` a row can lack, as the names `dex_settled_<n>` they
    are read by. A delete often comes with no payload, so with no version of its own,
    and sorted as it stands it would lose to the version it deletes. Such a row takes
    the newest value seen before it, going by `arrival`.
  - `arrival`: the columns that say in which order rows arrived, the strongest first.
    With none, such a row takes the newest value the key has.

  Between two versions nothing tells apart, and two rows that arrived together, a
  delete is the newer one.
-#}

{% macro dex_log_versions(rows, key, order, columns, settle=0, arrival=[], carry=[], prefer=none) -%}
select
    {{ (columns + carry) | join(', ') }},
    dex_gone,
    {%- for n in range(1, settle + 1) %}
    dex_settled_{{ n }},
    {%- endfor %}
    row_number() over (
        partition by {{ key | join(', ') }}
        order by {% for step in order %}{{ step }} desc nulls last, {% endfor %}dex_gone desc{{ ', ' ~ prefer ~ ' desc' if prefer }}
    ) as dex_version
from (
    {{ dex_log_settled(rows, key, order, columns + carry, settle, settle, arrival) }}
) as dex_settled
{%- endmacro %}

{#- `rows` with the first `step` values settled, one layer each. A value is looked for
    among the rows alike in every earlier step of the order, so a row takes the version one
    earlier row had and never a mix of two. -#}
{% macro dex_log_settled(rows, key, order, columns, step, settle, arrival) -%}
{%- if step == 0 -%}
{{ rows }}
{%- else -%}
select
        {{ columns | join(', ') }},
        {%- for n in range(1, step) %}
        dex_settled_{{ n }},
        {%- endfor %}
        {%- for n in range(step + 1, settle + 1) %}
        dex_value_{{ n }},
        {%- endfor %}
        coalesce(
            dex_value_{{ step }},
            max(dex_value_{{ step }}) over (
                partition by {{ (key + order[:order.index('dex_settled_' ~ step)]) | join(', ') }}
                {%- if arrival %}
                order by {% for by in arrival %}{{ by }} asc nulls first, {% endfor %}dex_gone asc
                rows between unbounded preceding and current row
                {%- endif %}
            )
        ) as dex_settled_{{ step }},
        dex_gone
    from (
        {{ dex_log_settled(rows, key, order, columns, step - 1, settle, arrival) }}
    ) as dex_rows
{%- endif -%}
{%- endmacro %}

{#- `settle`'s expressions as the `dex_value_<n>` columns `rows` has to return. -#}
{% macro dex_log_values(settle) -%}
    {%- for value in settle %}, {{ value }} as dex_value_{{ loop.index }}{% endfor -%}
{%- endmacro %}

{#- 1 for a row that is a delete. A NULL marker is not one. -#}
{% macro dex_log_gone(gone) -%}
    {%- if gone -%}case when {{ gone }} then 1 else 0 end{%- else -%}0{%- endif -%}
{%- endmacro %}
