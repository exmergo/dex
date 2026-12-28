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

  Between two versions nothing tells apart, a delete is the newer one.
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
    select
        {{ (columns + carry) | join(', ') }},
        {%- for n in range(1, settle + 1) %}
        coalesce(
            dex_value_{{ n }},
            max(dex_value_{{ n }}) over (
                partition by {{ key | join(', ') }}
                {%- if arrival %}
                order by {% for step in arrival %}{{ step }} asc nulls first{{ ', ' if not loop.last }}{% endfor %}
                rows between unbounded preceding and current row
                {%- endif %}
            )
        ) as dex_settled_{{ n }},
        {%- endfor %}
        dex_gone
    from (
        {{ rows }}
    ) as dex_rows
) as dex_settled
{%- endmacro %}

{#- `settle`'s expressions as the `dex_value_<n>` columns `rows` has to return. -#}
{% macro dex_log_values(settle) -%}
    {%- for value in settle %}, {{ value }} as dex_value_{{ loop.index }}{% endfor -%}
{%- endmacro %}

{#- 1 for a row that is a delete. A NULL marker is not one. -#}
{% macro dex_log_gone(gone) -%}
    {%- if gone -%}case when {{ gone }} then 1 else 0 end{%- else -%}0{%- endif -%}
{%- endmacro %}
