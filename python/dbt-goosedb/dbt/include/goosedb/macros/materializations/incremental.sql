{% materialization incremental, adapter='goosedb' %}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set temp_relation = make_temp_relation(target_relation) -%}
  {%- set grant_config = config.get('grants') -%}
  {%- set on_schema_change = incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') -%}
  {%- set strategy = config.get('incremental_strategy') or 'default' -%}
  {%- set strategy_sql = adapter.get_incremental_strategy_macro(context, strategy) -%}
  {%- set staged = false -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if existing_relation is none or not existing_relation.is_table or should_full_refresh() %}
    {% if existing_relation is not none and not existing_relation.is_table %}
      {% do goosedb__drop_for_replacement(existing_relation, sql) %}
    {% endif %}
    {% set build_sql = get_create_table_as_sql(False, target_relation, sql) %}
  {% else %}
    {% set staged = true %}
    {% call statement('create_staging_table') -%}
      {{ get_create_table_as_sql(True, temp_relation, sql) }}
    {%- endcall %}
    {% set dest_columns = process_schema_changes(on_schema_change, temp_relation, target_relation)
                          or adapter.get_columns_in_relation(target_relation) %}
    {% set build_sql = strategy_sql({
        'target_relation': target_relation,
        'temp_relation': temp_relation,
        'unique_key': config.get('unique_key'),
        'dest_columns': dest_columns,
        'incremental_predicates': config.get('predicates') or config.get('incremental_predicates')
    }) %}
  {% endif %}

  {% call statement('main') -%}
    {{ build_sql }}
  {%- endcall %}

  {% if staged %}
    {% do adapter.drop_relation(temp_relation) %}
  {% endif %}

  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke(existing_relation, should_full_refresh())) %}
  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}


{% macro goosedb__get_incremental_default_sql(arg_dict) %}
  {% if arg_dict['unique_key'] %}
    {{ return(get_incremental_delete_insert_sql(arg_dict)) }}
  {% endif %}
  {{ return(get_incremental_append_sql(arg_dict)) }}
{% endmacro %}


{# INSERT must supply every target column. Columns that the new rows lack are filled with nulls. #}
{% macro goosedb__insert_columns(target, dest_columns) %}
  {%- set supplied = dest_columns | map(attribute='name') | list -%}
  {%- set columns = [] -%}
  {%- set values = [] -%}
  {%- for column in adapter.get_columns_in_relation(target) -%}
    {%- do columns.append(column.quoted) -%}
    {%- do values.append(column.quoted if column.name in supplied else 'null') -%}
  {%- endfor -%}
  {{ return({'columns': columns | join(', '), 'values': values | join(', ')}) }}
{% endmacro %}


{% macro goosedb__insert_sql(target, source, dest_columns, overwrite=false) -%}
  {%- set insert = goosedb__insert_columns(target, dest_columns) -%}
  insert {{ 'overwrite' if overwrite else 'into' }} {{ target }} ({{ insert.columns }})
  select {{ insert['values'] }}
  from {{ source }}
{%- endmacro %}


{% macro goosedb__get_incremental_append_sql(arg_dict) %}
  {{ return(goosedb__insert_sql(arg_dict['target_relation'], arg_dict['temp_relation'], arg_dict['dest_columns'])) }}
{% endmacro %}


{# There is no row-level DELETE. INSERT OVERWRITE keeps the rows that a delete would leave and
   adds the new ones in a single commit. #}
{% macro goosedb__get_delete_insert_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) -%}
  {%- set keys = [unique_key] if unique_key is string else (unique_key or []) -%}
  {%- if keys -%}
    {{ goosedb__replace_matching_rows(target, source, keys, dest_columns, incremental_predicates) }}
  {%- else -%}
    {{ goosedb__insert_sql(target, source, dest_columns) }}
  {%- endif -%}
{%- endmacro %}


{# Replace the partitions present in the new rows, or the whole table without partition_by. #}
{% macro goosedb__get_incremental_insert_overwrite_sql(arg_dict) %}
  {%- set target = arg_dict['target_relation'] -%}
  {%- set source = arg_dict['temp_relation'] -%}
  {%- set dest_columns = arg_dict['dest_columns'] -%}
  {%- if arg_dict['incremental_predicates'] -%}
    {{ exceptions.raise_compiler_error("insert_overwrite does not support incremental_predicates. Use delete+insert.") }}
  {%- endif -%}
  {%- set keys = [] -%}
  {%- for field in goosedb__partition_by() -%}
    {%- do keys.append(goosedb__partition_value(field)) -%}
  {%- endfor -%}
  {%- if keys -%}
    {{ return(goosedb__replace_matching_rows(target, source, keys, dest_columns, none, null_safe=true)) }}
  {%- endif -%}
  {{ return(goosedb__insert_sql(target, source, dest_columns, overwrite=true)) }}
{% endmacro %}


{# A SQL expression that is equal for two rows exactly when they share an Iceberg partition. #}
{% macro goosedb__partition_value(field) %}
  {%- set parts = modules.re.fullmatch('\\s*(\\w+)\\s*\\((.*)\\)\\s*', field) -%}
  {%- if not parts -%}
    {{ return(field) }}
  {%- endif -%}
  {%- set transform = parts.group(1) | lower -%}
  {%- if transform == 'identity' -%}
    {{ return(parts.group(2)) }}
  {%- elif transform in ['year', 'month', 'day', 'hour'] -%}
    {{ return("date_trunc('" ~ transform ~ "', " ~ parts.group(2) ~ ")") }}
  {%- endif -%}
  {{ exceptions.raise_compiler_error("insert_overwrite cannot match rows by the partition transform '" ~ field ~ "'. Use delete+insert with a unique_key.") }}
{% endmacro %}


{# Evaluate key expressions in separate scopes before correlating the two projections. #}
{% macro goosedb__replace_matching_rows(target, source, keys, dest_columns, predicates, null_safe=false) -%}
  {%- set insert = goosedb__insert_columns(target, dest_columns) -%}
  {%- set prefix = '__dbt_key_' ~ (invocation_id | replace('-', '')) ~ '_' -%}
  {%- set projection = [] -%}
  {%- for key in keys -%}
    {%- do projection.append(key ~ ' as ' ~ prefix ~ loop.index) -%}
  {%- endfor -%}
  insert overwrite {{ target }} ({{ insert.columns }})
  select {{ insert.columns }}
  from (select *, {{ projection | join(', ') }} from {{ target }}) as DBT_INTERNAL_DEST
  where not exists (
    select 1
    from (
      select distinct {{ projection | join(', ') }}
      from {{ source }} as DBT_INTERNAL_SOURCE
    ) as __dbt_keys
    where
      {%- for key in keys %}
      __dbt_keys.{{ prefix }}{{ loop.index }} {{ 'is not distinct from' if null_safe else '=' }} DBT_INTERNAL_DEST.{{ prefix }}{{ loop.index }}{{ ' and' if not loop.last }}
      {%- endfor %}
  )
  {%- if predicates %}
  or not coalesce(({{ ([predicates] if predicates is string else predicates) | join(') and (') }}), false)
  {%- endif %}
  union all
  select {{ insert['values'] }}
  from {{ source }}
{%- endmacro %}
