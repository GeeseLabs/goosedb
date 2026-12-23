{% macro goosedb__date(year, month, day) -%}
  make_date({{ year }}, {{ month }}, {{ day }})
{%- endmacro %}


{% macro goosedb__dateadd(datepart, interval, from_date_or_timestamp) %}
  date_add('{{ datepart }}', {{ interval }}, {{ from_date_or_timestamp }})
{% endmacro %}


{% macro goosedb__datediff(first_date, second_date, datepart) -%}
  date_diff('{{ datepart }}', {{ first_date }}, {{ second_date }})
{%- endmacro %}


{% macro goosedb__last_day(date, datepart) -%}
  last_day({{ date }}, '{{ datepart }}')
{%- endmacro %}


{% macro goosedb__safe_cast(field, type) %}
  try_cast({{ field }} as {{ type }})
{% endmacro %}


{% macro goosedb__listagg(measure, delimiter_text, order_by_clause, limit_num) -%}
  {%- if limit_num -%}
    {{ exceptions.raise_compiler_error("listagg does not support limit_num on GooseDB") }}
  {%- endif -%}
  string_agg({{ measure }}, {{ delimiter_text }}{{ ' ' ~ order_by_clause if order_by_clause }})
{%- endmacro %}


{% macro goosedb__array_construct(inputs, data_type) -%}
  [{{ inputs | join(', ') }}]
{%- endmacro %}


{% macro goosedb__array_append(array, new_element) -%}
  array_concat({{ array }}, [{{ new_element }}])
{%- endmacro %}


{% macro goosedb__array_concat(array_1, array_2) -%}
  array_concat({{ array_1 }}, {{ array_2 }})
{%- endmacro %}
