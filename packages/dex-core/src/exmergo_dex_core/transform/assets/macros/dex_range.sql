{# Count only. Never return the offending rows, even with failure sampling. #}
{% test dex_range(model, column_name, min=none, max=none, min_inclusive=true, max_inclusive=true) %}
  {{ config(fail_calc='coalesce(sum(dex_violating_rows), 0)') }}
  {{ return(adapter.dispatch('dex_range')(model, column_name, min, max, min_inclusive, max_inclusive)) }}
{% endtest %}

{% macro default__dex_range(model, column_name, min, max, min_inclusive, max_inclusive) %}
{% set calendar = min is string or max is string %}
{% set bare = column_name | replace('"','') | replace('`','') %}
{% if execute %}
  {% for col in adapter.get_columns_in_relation(model) if col.name | lower == bare | lower %}
    {% set dtype = col.dtype | upper | trim %}
    {# Strip nested ClickHouse wrappers, preserving decimal precision. #}
    {% set layers = namespace(dtype=dtype) %}
    {% for _ in range(dtype.count('(')) %}
      {% if layers.dtype.startswith(('NULLABLE(', 'LOWCARDINALITY(')) and layers.dtype.endswith(')') %}
        {% set layers.dtype = layers.dtype.split('(', 1)[1][:-1] | trim %}
      {% endif %}
    {% endfor %}
    {% set dtype = layers.dtype %}
    {% set numeric = modules.re.match('^(U?(TINY|SMALL|MEDIUM|BIG|HUGE)?INT(EGER|[0-9]+)?|FIXED|NUMBER|BIGNUMERIC|NUMERIC|DECIMAL[0-9]*|DOUBLE( PRECISION)?|REAL|FLOAT[0-9]*)([(][0-9, ]+[)])?$', dtype) %}
    {% if (calendar and dtype not in ['DATE','DATE32']) or (not calendar and not numeric) %}
      {{ exceptions.raise_compiler_error('dex_range: incompatible column type ' ~ dtype) }}
    {% endif %}
  {% endfor %}
{% endif %}
{% set conditions = [] %}
{% for value, op, inclusive in [(min, '<', min_inclusive), (max, '>', max_inclusive)] if value is not none %}
  {% if calendar and value is string and modules.re.fullmatch('[0-9]{4}-[0-9]{2}-[0-9]{2}', value) %}
    {% set literal = "cast('" ~ value ~ "' as date)" %}
  {% elif not calendar and value is number and value is not boolean %}
    {% set literal = value | string %}
  {% else %}
    {{ exceptions.raise_compiler_error('dex_range: invalid bound') }}
  {% endif %}
  {% do conditions.append(column_name ~ ' ' ~ op ~ ('' if inclusive else '=') ~ ' ' ~ literal) %}
{% endfor %}
select dex_violating_rows from (
    select count(*) as dex_violating_rows from {{ model }}
    where {{ conditions | join(' or ') }}
) as dex_violations where dex_violating_rows > 0
{% endmacro %}
