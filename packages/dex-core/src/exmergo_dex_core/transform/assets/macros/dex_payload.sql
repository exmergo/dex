{#-
  dex_payload: a record kept as JSON text, parsed without losing the row.

  Written by Dex into a project whose staging model reads a declared raw log.

  - `dex_payload(column)` parses the text. Text that is not JSON gives NULL and
    never an error, and a number wider than the warehouse's own does not turn the
    whole payload into NULL.
  - `dex_payload_value(payload, path, type)` reads one path of a parsed payload.
    `path` is a list of keys (`['customer', 'id']`), so a key with a dot in it is
    not two keys. `type` is `string`, `integer`, `number`, `boolean`, `date` or
    `timestamp`. A value that does not cast gives NULL. A timestamp with no offset
    is read as UTC on every warehouse, whatever the session's time zone.
  - the `dex_payload_parsed` test fails with the count of rows whose payload is
    there and did not parse. It returns a count, never a payload.

  A parsed payload is the warehouse's JSON type on DuckDB, BigQuery, Snowflake,
  Databricks and Postgres (16 or later). On Redshift, ClickHouse and Trino it stays
  text that has been checked, because their JSON types lose key case or numbers, or
  cannot be stored on every catalog.

  Override one dialect with a `<adapter>__dex_payload...` macro in the project.
-#}

{% macro dex_payload(column) -%}{{ adapter.dispatch('dex_payload')(column) | trim }}{%- endmacro %}

{% macro default__dex_payload(column) -%}
    try_cast({{ column }} as json)
{%- endmacro %}

{% macro bigquery__dex_payload(column) -%}
    safe.parse_json({{ column }}, wide_number_mode => 'round')
{%- endmacro %}

{% macro snowflake__dex_payload(column) -%}
    try_parse_json({{ column }}, 'd')
{%- endmacro %}

{#- try_parse_json ignores what follows the first value, so the text also has to
    parse where nothing may follow it. -#}
{% macro databricks__dex_payload(column) -%}
    case when try_parse_json(concat('{"d":', {{ column }}, '}')) is not null then try_parse_json({{ column }}) end
{%- endmacro %}

{% macro redshift__dex_payload(column) -%}
    case when is_valid_json({{ column }}) or is_valid_json_array({{ column }}) then {{ column }} end
{%- endmacro %}

{% macro postgres__dex_payload(column) -%}
    case when pg_input_is_valid({{ column }}, 'jsonb') then cast({{ column }} as jsonb) end
{%- endmacro %}

{% macro clickhouse__dex_payload(column) -%}
    if(isValidJSON(ifNull({{ column }}, '')), {{ column }}, null)
{%- endmacro %}

{% macro trino__dex_payload(column) -%}
    case when try(json_parse({{ column }})) is not null then {{ column }} end
{%- endmacro %}

{# --- one path of a parsed payload --- #}

{% macro dex_payload_value(payload, path, type='string') -%}
    {%- set keys = [path] if path is string else path -%}
    {%- if '"' in (keys | join('')) or '\\' in (keys | join('')) -%}
        {{ exceptions.raise_compiler_error(
            "dex_payload_value: a key holding a double quote or a backslash is spelled differently on each warehouse; read it with the warehouse's own function"
        ) }}
    {%- endif -%}
    {%- set text = adapter.dispatch('dex_payload_text')(payload, keys) | trim -%}
    {%- if type == 'string' -%}
        {{- text -}}
    {%- elif type in ('integer', 'number', 'boolean', 'date') -%}
        {{- adapter.dispatch('dex_payload_cast')(text, type) | trim -}}
    {%- elif type == 'timestamp' -%}
        {{- adapter.dispatch('dex_payload_cast')(dex_payload_zoned(text) | trim, type) | trim -}}
    {%- else -%}
        {{ exceptions.raise_compiler_error(
            "dex_payload_value takes string, integer, number, boolean, date or timestamp, not '" ~ type ~ "'"
        ) }}
    {%- endif -%}
{%- endmacro %}

{#- `$."a"."b"`, with what a key may hold escaped for the SQL literal it sits in. -#}
{% macro dex_payload_json_path(keys) -%}
    {%- set parts = ['$'] -%}
    {%- for key in keys -%}
        {%- do parts.append('."' ~ (key | replace("'", "''")) ~ '"') -%}
    {%- endfor -%}
    {{- parts | join('') -}}
{%- endmacro %}

{% macro dex_payload_key_literals(keys) -%}
    {%- set parts = [] -%}
    {%- for key in keys -%}
        {%- do parts.append("'" ~ (key | replace("'", "''")) ~ "'") -%}
    {%- endfor -%}
    {{- parts | join(', ') -}}
{%- endmacro %}

{#- `$["a"]["b"]`, the spelling Databricks and Trino read any key in. -#}
{% macro dex_payload_bracket_path(keys) -%}
    {%- set parts = ['$'] -%}
    {%- for key in keys -%}
        {%- do parts.append('["' ~ (key | replace("'", "''")) ~ '"]') -%}
    {%- endfor -%}
    {{- parts | join('') -}}
{%- endmacro %}

{% macro default__dex_payload_text(payload, keys) -%}
    json_extract_string({{ payload }}, '{{ dex_payload_json_path(keys) }}')
{%- endmacro %}

{% macro bigquery__dex_payload_text(payload, keys) -%}
    json_value({{ payload }}, '{{ dex_payload_json_path(keys) | replace("''", "\\'") }}')
{%- endmacro %}

{% macro snowflake__dex_payload_text(payload, keys) -%}
    cast(get_path({{ payload }}, '{{ dex_payload_json_path(keys)[2:] }}') as varchar)
{%- endmacro %}

{% macro databricks__dex_payload_text(payload, keys) -%}
    try_variant_get({{ payload }}, '{{ dex_payload_bracket_path(keys) | replace("''", "\\'") }}', 'string')
{%- endmacro %}

{#- An absent path and an empty string both read as NULL: Redshift returns the
    same text for the two. -#}
{% macro redshift__dex_payload_text(payload, keys) -%}
    nullif(json_extract_path_text({{ payload }}, {{ dex_payload_key_literals(keys) }}, true), '')
{%- endmacro %}

{% macro postgres__dex_payload_text(payload, keys) -%}
    ({{ payload }} #>> array[{{ dex_payload_key_literals(keys) }}])
{%- endmacro %}

{% macro clickhouse__dex_payload_text(payload, keys) -%}
    {%- set args = "ifNull(" ~ payload ~ ", ''), " ~ (dex_payload_key_literals(keys) | replace("''", "\\'")) -%}
    multiIf(JSONType({{ args }}) = 'Null', null, JSONType({{ args }}) = 'String', JSONExtractString({{ args }}), JSONExtractRaw({{ args }}))
{%- endmacro %}

{% macro trino__dex_payload_text(payload, keys) -%}
    json_extract_scalar({{ payload }}, '{{ dex_payload_bracket_path(keys) }}')
{%- endmacro %}

{#- Text that names an instant, with UTC written in where it names no offset. -#}
{% macro dex_payload_zoned(text) -%}
    case
        when {{ text }} not like '%:%' then concat({{ text }}, 'T00:00:00+00:00')
        when {{ text }} like '%Z' or {{ text }} like '%+__:__' or {{ text }} like '%:%-__:__'
            or {{ text }} like '%+____' or {{ text }} like '%:%-____'
            or {{ text }} like '%+__' or {{ text }} like '%:%-__' then {{ text }}
        else concat({{ text }}, '+00:00')
    end
{%- endmacro %}

{# --- text to a type, NULL where it does not cast --- #}

{% macro default__dex_payload_cast(text, type) -%}
    {%- set types = {'integer': 'bigint', 'number': 'double', 'timestamp': 'timestamp with time zone'} -%}
    try_cast({{ text }} as {{ types.get(type, type) }})
{%- endmacro %}

{% macro bigquery__dex_payload_cast(text, type) -%}
    {%- set types = {'integer': 'int64', 'number': 'float64', 'boolean': 'bool'} -%}
    safe_cast({{ text }} as {{ types.get(type, type) }})
{%- endmacro %}

{% macro snowflake__dex_payload_cast(text, type) -%}
    {%- if type == 'timestamp' -%}
        try_to_timestamp_tz({{ text }})
    {%- elif type == 'integer' -%}
        try_to_number({{ text }}, 38, 0)
    {%- else -%}
        try_cast({{ text }} as {{ type if type != 'number' else 'double' }})
    {%- endif -%}
{%- endmacro %}

{% macro databricks__dex_payload_cast(text, type) -%}
    {%- set types = {'integer': 'bigint', 'number': 'double'} -%}
    try_cast({{ text }} as {{ types.get(type, type) }})
{%- endmacro %}

{% macro redshift__dex_payload_cast(text, type) -%}
    {%- set types = {'integer': 'bigint', 'number': 'double precision', 'timestamp': 'timestamptz'} -%}
    {%- if type == 'boolean' -%}
        case when lower({{ text }}) = 'true' then true when lower({{ text }}) = 'false' then false end
    {%- else -%}
        try_cast({{ text }} as {{ types.get(type, type) }})
    {%- endif -%}
{%- endmacro %}

{% macro postgres__dex_payload_cast(text, type) -%}
    {%- set types = {'integer': 'bigint', 'number': 'double precision', 'timestamp': 'timestamptz'} -%}
    {%- set wanted = types.get(type, type) -%}
    case when pg_input_is_valid({{ text }}, '{{ wanted }}') then cast({{ text }} as {{ wanted }}) end
{%- endmacro %}

{% macro clickhouse__dex_payload_cast(text, type) -%}
    {%- if type == 'timestamp' -%}
        parseDateTime64BestEffortOrNull({{ text }}, 6, 'UTC')
    {%- elif type == 'boolean' -%}
        multiIf({{ text }} = 'true', true, {{ text }} = 'false', false, null)
    {%- else -%}
        {{ {'integer': 'toInt64OrNull', 'number': 'toFloat64OrNull', 'date': 'toDate32OrNull'}[type] }}({{ text }})
    {%- endif -%}
{%- endmacro %}

{% macro trino__dex_payload_cast(text, type) -%}
    {%- if type == 'timestamp' -%}
        cast(try(from_iso8601_timestamp_nanos(replace({{ text }}, ' ', 'T'))) as timestamp(6) with time zone)
    {%- else -%}
        {%- set types = {'integer': 'bigint', 'number': 'double'} -%}
        try_cast({{ text }} as {{ types.get(type, type) }})
    {%- endif -%}
{%- endmacro %}

{# --- the test --- #}

{% test dex_payload_parsed(model, column_name, payload) %}
    {{ config(fail_calc='coalesce(sum(dex_unparsed_rows), 0)') }}
select dex_unparsed_rows
from (
    select count(*) as dex_unparsed_rows
    from {{ model }}
    where {{ payload }} is not null and {{ column_name }} is null
) as dex_violations
where dex_unparsed_rows > 0
{% endtest %}
