{% macro goosedb__create_csv_table(model, agate_table) %}
  {% set types = model['config'].get('column_types', {}) %}
  {% set quote_columns = model['config'].get('quote_columns', none) %}
  {% set columns = [] %}
  {% for name in agate_table.column_names %}
    {% set type = types.get(name, adapter.convert_type(agate_table, loop.index0)) %}
    {% do columns.append(adapter.quote_seed_column(name | string, quote_columns) ~ ' ' ~ type) %}
  {% endfor %}
  {% set sql %}
    create {{ 'temporary ' if goosedb__is_memory(this) }}table {{ this.render() }} ({{ columns | join(', ') }})
  {% endset %}
  {% call statement('_') -%}
    {{ sql }}
  {%- endcall %}
  {{ return(sql) }}
{% endmacro %}


{% macro goosedb__load_csv_rows(model, agate_table) %}
  {% set columns = get_seed_column_quoted_csv(model, agate_table.column_names) %}
  {% set statements = [] %}
  {% for chunk in agate_table.rows | batch(get_batch_size()) %}
    {% set sql %}
      insert into {{ this.render() }} ({{ columns }}) values
      {% for row in chunk -%}
        (
        {%- for value in row -%}
          {#- Quoted values are cast to the column type by the insert. -#}
          {{ 'null' if value is none else goosedb__sql_literal(value | string) }}{{ ', ' if not loop.last }}
        {%- endfor -%}
        ){{ ',' if not loop.last }}
      {%- endfor %}
    {% endset %}
    {% do adapter.add_query(sql, abridge_sql_log=True) %}
    {% if loop.first %}
      {% do statements.append(sql) %}
    {% endif %}
  {% endfor %}
  {{ return(statements[0] if statements else '') }}
{% endmacro %}
