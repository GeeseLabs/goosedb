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
    {% if column == scd_id -%}
    case when history.{{ scd_id }} is null then added.{{ scd_id }}
         else {{ snapshot_hash_arguments(['added.' ~ scd_id, goosedb__sql_literal(invocation_id)]) }}
    end as {{ scd_id }}
    {%- else -%}
    {{ 'added.' ~ column if column in insert_cols else 'null' }}
    {%- endif -%}
    {{ ',' if not loop.last }}
    {%- endfor %}
  from {{ source }} as added
  left join (
    select present.{{ scd_id }},
           max(case when present.{{ valid_to }} is null
               {%- if current_value %} or present.{{ valid_to }} = {{ current_value }}{% endif %}
               then 1 else 0 end) as is_open
    from {{ target.render() }} as present
    group by present.{{ scd_id }}
  ) as history on history.{{ scd_id }} = added.{{ scd_id }}
  where added.dbt_change_type = 'insert'
    and coalesce(history.is_open, 0) = 0
{%- endmacro %}
