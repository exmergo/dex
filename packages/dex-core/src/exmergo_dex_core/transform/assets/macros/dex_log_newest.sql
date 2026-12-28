{#-
  dex_log_newest: the newest version of each key of an append-only log.

  For a log whose keys are never gone (`deletes: none`) or are gone when their
  newest row is a delete (`tombstone`). It returns a subquery holding one row per
  key, a deleted key included, so a model can flag it. Dropping it instead would let
  an older version that lands late bring the key back.

  - `key`: the columns that identify a record.
  - `order`: what says which version is newest, the strongest first, each greatest
    first. A NULL sorts last.
  - `columns`: the log's columns to return.
  - `settle`: the steps of `order` a row can lack, a name to its SQL, read in `order`
    as `dex_settled_1` and so on. The macro returns each under its name, because the
    next run reads it back from the model: a delete with no payload stays as new as
    the version it deleted. `arrival` says in which order rows came. See
    `dex_log_versions`.
  - `gone`: SQL over the log, true for a row that is a delete, or none.
  - `existing`: the model itself on an incremental run (`this`), else none. The run
    then reads the rows observed within `lookback_days` of the newest row the model
    holds, ranks them together with the rows the model holds for the same keys, and
    returns the keys whose newest version changed. An older version that lands late
    therefore never replaces a newer one.
  - `observed_at`: when the loader saw the row, which that window is measured on.
  - `lookback_days`: longer than a row can take to land after it was observed. A row
    that lands later than this is only read by a `--full-refresh`.

  `existing` has to hold every column in `columns` and `settle`, so keep them in the
  model.
-#}

{% macro dex_log_newest(log, key, order, columns, settle={}, arrival=[], gone=none, observed_at=none, existing=none, lookback_days=3) %}
{%- set held = existing is not none and observed_at is not none -%}
{%- set rows -%}
select {{ columns | join(', ') }}, 0 as dex_held, {{ dex_log_gone(gone) }} as dex_gone{{ dex_log_values(settle.values()) }}
        from {{ log }}
        {%- if held %}
        where {{ observed_at }} is null
            or {{ observed_at }} >= (
                select {{ adapter.dispatch('dex_log_days_before')('max(' ~ observed_at ~ ')', lookback_days) | trim }}
                from {{ existing }}
            )
            or (select max({{ observed_at }}) from {{ existing }}) is null
        union all
        select {{ columns | join(', ') }}, 1 as dex_held, {{ dex_log_gone(gone) }} as dex_gone{{ dex_log_values(settle.keys()) }}
        from {{ existing }}
        {%- endif %}
{%- endset -%}
(
    select {{ columns | join(', ') }}
        {%- for name in settle %}, dex_settled_{{ loop.index }} as {{ name }}{% endfor %}
    from (
        {{ dex_log_versions(rows, key, order, columns, settle | length, arrival, ['dex_held'], 'dex_held') }}
    ) as dex_ranked
    where dex_version = 1 and dex_held = 0
)
{%- endmacro %}

{% macro default__dex_log_days_before(expression, days) -%}
    {{ expression }} - interval '{{ days | int }} days'
{%- endmacro %}

{% macro bigquery__dex_log_days_before(expression, days) -%}
    {{ expression }} - interval {{ (days | int) * 24 }} hour
{%- endmacro %}

{% macro snowflake__dex_log_days_before(expression, days) -%}
    dateadd(day, -{{ days | int }}, {{ expression }})
{%- endmacro %}

{% macro databricks__dex_log_days_before(expression, days) -%}
    {{ expression }} - interval {{ days | int }} days
{%- endmacro %}

{% macro clickhouse__dex_log_days_before(expression, days) -%}
    {{ expression }} - interval {{ days | int }} day
{%- endmacro %}

{% macro trino__dex_log_days_before(expression, days) -%}
    {{ expression }} - interval '{{ days | int }}' day
{%- endmacro %}
