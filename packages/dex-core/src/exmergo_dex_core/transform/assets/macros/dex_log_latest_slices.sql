{#-
  dex_log_latest_slices: the latest complete read of each window.

  For a log read by window (`deletes: absent_from_slice`), where a later read
  replaces every earlier one of its window. It returns a subquery holding one row per
  window and key, with the window as `slice`, so a row the source restated or withdrew
  is not counted twice.

  - `window`: the column of `loads` naming the window a load read. A load reads one.
  - `complete`: SQL over `loads`, true for this log's complete loads.
  - `slice`: the name to return the window under.
  - `existing`: the model itself on an incremental run (`this`), else none. The run
    then reads only the loads the model does not hold yet.
  - the rest: as in `dex_log_latest_load`.

  A merge on the window and the key does not remove a row the latest read no longer
  has. `dex_log_drop_superseded`, as the model's post-hook, does, also where that read
  came back empty. DuckDB, Postgres and Redshift run the two in one transaction. On
  the others a query between them sees the old rows beside the new ones.
-#}

{% macro dex_log_latest_slices(log, key, order, columns, load, loads, load_id, started_at, window, complete, slice='load_window', settle={}, arrival=[], gone=none, existing=none) %}
{%- set rows -%}
select {{ columns | join(', ') }}, dex_slice, {{ dex_log_gone(gone) }} as dex_gone{{ dex_log_values(settle.values()) }}
        from {{ log }} as dex_log
        inner join (
            {{ dex_log_slice_loads(loads, load_id, started_at, window, complete) }}
        ) as dex_reads on dex_log.{{ load }} = dex_reads.dex_load_id
        {%- if existing is not none %}
        where dex_reads.dex_load_id not in (
            select {{ load }} from {{ existing }} where {{ load }} is not null
        )
        {%- endif %}
{%- endset -%}
(
    select {{ columns | join(', ') }}, dex_slice as {{ slice }}
    from (
        {{ dex_log_versions(rows, ['dex_slice'] + key, order, columns, settle | length, arrival, ['dex_slice']) }}
    ) as dex_ranked
    where dex_version = 1 and dex_gone = 0
)
{%- endmacro %}

{#- The load each window is read from: its complete load that started last. -#}
{% macro dex_log_slice_loads(loads, load_id, started_at, window, complete) -%}
select dex_load_id, dex_slice
            from (
                select
                    {{ load_id }} as dex_load_id,
                    {{ window }} as dex_slice,
                    row_number() over (
                        partition by {{ window }}
                        order by {{ started_at }} desc nulls last, {{ load_id }} desc
                    ) as dex_read
                from {{ loads }}
                where {{ complete }} and {{ window }} is not null and {{ load_id }} is not null
            ) as dex_slice_reads
            where dex_read = 1
{%- endmacro %}

{#- Removes what earlier loads of a window left. A load can complete after the model read
    `loads` and before this runs. Its window is then left as it is, for the next run to
    replace: the window's newest load has rows in the log, and the model holds none.
    One that is empty, or holds only deletes, empties its window. -#}
{% macro dex_log_drop_superseded(model, log, load, loads, load_id, started_at, window, complete, slice='load_window', gone=none) -%}
{%- set reads = dex_log_slice_loads(loads, load_id, started_at, window, complete) -%}
delete from {{ model }}
where {{ load }} not in (
    select dex_load_id from (
            {{ reads }}
    ) as dex_reads
)
and {{ slice }} not in (
    select dex_slice from (
            {{ reads }}
    ) as dex_newer
    where dex_load_id in (
            select {{ load }} from {{ log }}
            where {{ load }} is not null and {{ dex_log_gone(gone) }} = 0
        )
        and dex_load_id not in (
            select {{ load }} from {{ model }} where {{ load }} is not null
        )
)
{%- endmacro %}
