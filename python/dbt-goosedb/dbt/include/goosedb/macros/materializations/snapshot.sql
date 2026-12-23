{% macro goosedb__create_columns(relation, columns) %}
  {% if columns %}
    {% do alter_relation_add_remove_columns(relation, columns, none) %}
  {% endif %}
{% endmacro %}


{% macro goosedb__post_snapshot(staging_relation) %}
  {% do adapter.drop_relation(staging_relation) %}
{% endmacro %}


{# There is no MERGE. Rewrite the snapshot with closed records updated and new records added. #}
{% macro goosedb__snapshot_merge_sql(target, source, insert_cols) -%}
  {%- set names = config.get('snapshot_table_column_names') or get_snapshot_table_column_names() -%}
  {%- set scd_id = adapter.quote(names.dbt_scd_id or 'dbt_scd_id') -%}
  {%- set valid_to = adapter.quote(names.dbt_valid_to or 'dbt_valid_to') -%}
  {%- set current_value = config.get('dbt_valid_to_current') -%}
  {%- set columns = [] -%}
  {%- for column in adapter.get_columns_in_relation(target) -%}
    {%- do columns.append(column.quoted) -%}
  {%- endfor %}
  insert overwrite {{ target.render() }} ({{ columns | join(', ') }})
  select
    {%- for column in columns %}
    {% if column == valid_to -%}
    case
      when closed.{{ scd_id }} is not null and (
        dest.{{ valid_to }} is null
        {%- if current_value %} or dest.{{ valid_to }} = {{ current_value }}{% endif -%}
      ) then closed.{{ valid_to }}
      else dest.{{ valid_to }}
    end as {{ column }}
    {%- else -%}
    dest.{{ column }}
    {%- endif -%}
    {{ ',' if not loop.last }}
    {%- endfor %}
  from {{ target.render() }} as dest
  left join (
    select {{ scd_id }}, max({{ valid_to }}) as {{ valid_to }}
    from {{ source }}
    where dbt_change_type in ('update', 'delete')
    group by {{ scd_id }}
  ) as closed on closed.{{ scd_id }} = dest.{{ scd_id }}
  union all
  select
    {%- for column in columns %}
    {{ 'added.' ~ column if column in insert_cols else 'null' }}{{ ',' if not loop.last }}
    {%- endfor %}
  from {{ source }} as added
  where added.dbt_change_type = 'insert'
    and not exists (
      select 1 from {{ target.render() }} as present where present.{{ scd_id }} = added.{{ scd_id }}
    )
{%- endmacro %}
