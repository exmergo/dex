{#-
  dex_log_latest_load: the rows of a log's latest complete load.

  For a log every load rewrites in full (`deletes: absent_from_full`, `full: true`).
  It returns a subquery holding one row per key of that load, so a key the source no
  longer has is gone. Build the model in full: a merge would keep that key.

  - `load`: the log's column holding a load's id.
  - `loads`, `load_id`, `started_at`: the relation with one row per load, or per
    event of one, its id and its start. The latest load is the one that started last.
  - `complete`: SQL over `loads`, true for this log's complete full loads.
  - `gone`: SQL over the log, true for a row that is a delete, or none. A key whose
    newest row in the load is a delete is left out.
  - `key`, `order`, `columns`, `settle`, `arrival`: as in `dex_log_newest`.

  With no complete load there are no rows.
-#}

{% macro dex_log_latest_load(log, key, order, columns, load, loads, load_id, started_at, complete, settle={}, arrival=[], gone=none) %}
{%- set rows -%}
select {{ columns | join(', ') }}, {{ dex_log_gone(gone) }} as dex_gone{{ dex_log_values(settle.values()) }}
        from {{ log }}
        where {{ load }} = (
            select {{ load_id }}
            from {{ loads }}
            where {{ complete }}
            order by {{ started_at }} desc nulls last, {{ load_id }} desc
            limit 1
        )
{%- endset -%}
(
    select {{ columns | join(', ') }}
    from (
        {{ dex_log_versions(rows, key, order, columns, settle | length, arrival) }}
    ) as dex_ranked
    where dex_version = 1 and dex_gone = 0
)
{%- endmacro %}
