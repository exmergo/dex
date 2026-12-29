{#-
  dex_log_still_present: the newest version of each key that is still there.

  For a log that takes full and partial loads (`deletes: absent_from_full` with a
  `full` condition). It returns a subquery holding one row per key seen since the
  latest complete full load started. Until there is one, every key is kept. Build the
  model in full: a merge would keep a key that is gone.

  - `observed_at`: when the loader saw the row. A key is seen since then where one of
    its rows was observed at or after that load's start. Without it, a key is seen
    where a load that wrote it started at or after that load did.
  - `full`: SQL over `loads`, true for this log's complete full loads.
  - `match`: SQL over `loads`, true for this log's loads, or none for all of them.
    Read only without `observed_at`.
  - the rest: as in `dex_log_latest_load`.
-#}

{% macro dex_log_still_present(log, key, order, columns, load, loads, load_id, started_at, full, match=none, settle={}, arrival=[], gone=none, observed_at=none) %}
{%- set since = 'select max(' ~ started_at ~ ') from ' ~ loads ~ ' where ' ~ full -%}
{%- set rows -%}
select
            {{ columns | join(', ') }},
            max({{ observed_at or 'dex_load_start' }}) over (partition by {{ key | join(', ') }}) as dex_last_seen,
            {{ dex_log_gone(gone) }} as dex_gone{{ dex_log_values(settle.values()) }}
        from {{ log }}
        {%- if not observed_at %} as dex_log
        left join (
            select {{ load_id }} as dex_load_id, max({{ started_at }}) as dex_load_start
            from {{ loads }}
            {%- if match %}
            where {{ match }}
            {%- endif %}
            group by {{ load_id }}
        ) as dex_starts on dex_log.{{ load }} = dex_starts.dex_load_id
        {%- endif %}
{%- endset -%}
(
    select {{ columns | join(', ') }}
    from (
        {{ dex_log_versions(rows, key, order, columns, settle | length, arrival, ['dex_last_seen']) }}
    ) as dex_ranked
    where dex_version = 1
        and dex_gone = 0
        and (dex_last_seen >= ({{ since }}) or ({{ since }}) is null)
)
{%- endmacro %}
