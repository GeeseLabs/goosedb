{# Relations in the built-in memory catalog are session temporaries. #}
{% macro goosedb__is_memory(relation) %}
  {{ return((relation.database or '') | lower == 'memory') }}
{% endmacro %}


{% macro goosedb__sql_literal(value) %}
  {%- if value is none -%}
    {{ return('null') }}
  {%- elif value is boolean -%}
    {{ return(value | string | lower) }}
  {%- elif value is number -%}
    {{ return(value | string) }}
  {%- endif -%}
  {{ return("'" ~ (value | string | replace("'", "''")) ~ "'") }}
{% endmacro %}


{% macro goosedb__partition_by() %}
  {% set partition_by = config.get('partition_by') or [] %}
  {{ return([partition_by] if partition_by is string else partition_by) }}
{% endmacro %}


{# PARTITION BY and WITH clauses from the model config. #}
{% macro goosedb__table_options(relation) %}
  {%- set partition_by = goosedb__partition_by() -%}
  {%- set properties = config.get('table_properties') or {} -%}
  {%- if goosedb__is_memory(relation) and (partition_by or properties) -%}
    {{ exceptions.raise_compiler_error("partition_by and table_properties need a table in a mounted catalog, but " ~ relation ~ " is in memory") }}
  {%- endif -%}
  {%- if partition_by %} partition by ({{ partition_by | join(', ') }}){% endif -%}
  {%- if properties %} with (
    {%- for key, value in properties.items() -%}
      {{ goosedb__sql_literal(key) }} = {{ goosedb__sql_literal(value) }}{{ ', ' if not loop.last }}
    {%- endfor -%}
  ){% endif -%}
{% endmacro %}


{% macro goosedb__create_table_sql(relation, sql, or_replace, options='', columns='') %}
  create {{ 'or replace ' if or_replace }}{{ 'temporary ' if goosedb__is_memory(relation) }}table {{ relation.render() }}
  {{- columns }}{{ options }} as (
    {{ sql }}
  )
{%- endmacro %}


{# CREATE TABLE AS infers NOT NULL from the first rows' expressions, which would make later
   incremental runs reject nulls. A branch of nulls without rows keeps every column nullable. #}
{% macro goosedb__nullable_query(sql) %}
  {%- set nulls = [] -%}
  {%- for column in get_column_schema_from_query(sql) -%}
    {%- do nulls.append('null') -%}
  {%- endfor -%}
  select * from (
    {{ sql }}
  ) as __dbt_source
  union all
  select {{ nulls | join(', ') }} where false
{%- endmacro %}


{% macro goosedb__make_temp_relation(base_relation, suffix) %}
  {{ return(default__make_temp_relation(base_relation, suffix ~ '_' ~ invocation_id | replace('-', ''))) }}
{% endmacro %}


{# `temporary` marks staging relations. The coordinator has no session temporaries, so outside
   the memory catalog these are ordinary tables that the materializations drop when done.
   OR REPLACE is used only for a table that exists. It is rejected where a dropped table left
   its directory behind, and an unexpected table should be an error rather than be lost. #}
{% macro goosedb__create_table_as(temporary, relation, sql) -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {%- set grows = config.get('materialized') in ['incremental', 'snapshot'] and not temporary -%}
  {%- set existing = none if temporary else load_cached_relation(relation) -%}
  {%- set contract = config.get('contract') -%}
  {%- set columns = '' -%}
  {%- if contract and contract.enforced and not temporary -%}
    {{ get_assert_columns_equivalent(sql) }}
    {%- set columns = ' ' ~ (get_table_columns_and_constraints() | trim) -%}
    {%- set sql = get_select_subquery(sql) -%}
  {%- elif grows -%}
    {%- set sql = goosedb__nullable_query(sql) -%}
  {%- endif -%}
  {{ sql_header if sql_header is not none }}
  {{ goosedb__create_table_sql(
      relation, sql,
      or_replace=(existing is not none and existing.is_table),
      options=('' if temporary else goosedb__table_options(relation)),
      columns=columns) }}
{%- endmacro %}


{% macro goosedb__create_view_as(relation, sql) -%}
  {%- set sql_header = config.get('sql_header', none) -%}
  {%- set contract = config.get('contract') -%}
  {%- if contract and contract.enforced -%}
    {{ get_assert_columns_equivalent(sql) }}
  {%- endif -%}
  {{ sql_header if sql_header is not none }}
  create or replace {{ goosedb__view_name(relation) }} as (
    {{ sql }}
  )
{%- endmacro %}


{# A temporary view takes an unqualified name and still resolves as memory.default.<name>. #}
{% macro goosedb__view_name(relation, if_exists=false) -%}
  {%- set guard = 'if exists ' if if_exists -%}
  {%- if goosedb__is_memory(relation) -%}
    temporary view {{ guard }}{{ relation.include(database=false, schema=false).render() }}
  {%- else -%}
    view {{ guard }}{{ relation.render() }}
  {%- endif -%}
{%- endmacro %}


{% macro goosedb__get_drop_sql(relation) -%}
  {%- if relation.is_view -%}
    drop {{ goosedb__view_name(relation, if_exists=true) }}
  {%- elif goosedb__is_memory(relation) -%}
    drop temporary table if exists {{ relation.render() }}
  {%- else -%}
    drop table if exists {{ relation.render() }}{{ ' purge' if target.get('purge_on_drop', true) }}
  {%- endif -%}
{%- endmacro %}


{% macro goosedb__drop_relation(relation) -%}
  {% call statement('drop_relation', auto_begin=False) -%}
    {{ get_drop_sql(relation) }}
  {%- endcall %}
{% endmacro %}


{# There is no RENAME. Copy the rows, then drop the source once the copy is committed. #}
{% macro goosedb__rename_relation(from_relation, to_relation) -%}
  {%- if from_relation.is_view -%}
    {{ exceptions.raise_compiler_error("GooseDB cannot rename the view " ~ from_relation) }}
  {%- endif -%}
  {% call statement('rename_relation') -%}
    {{ goosedb__create_table_sql(to_relation, 'select * from ' ~ from_relation.render(), or_replace=false) }}
  {%- endcall %}
  {% call statement('drop_renamed_relation') -%}
    {{ get_drop_sql(from_relation.incorporate(type='table')) }}
  {%- endcall %}
{% endmacro %}


{% macro goosedb__truncate_relation(relation) -%}
  {% call statement('truncate_relation') -%}
    insert overwrite {{ relation.render() }} select * from {{ relation.render() }} where false
  {%- endcall %}
{% endmacro %}


{% macro goosedb__list_schemas(database) -%}
  {% set schemas = [] %}
  {% for row in run_query('show schemas from ' ~ adapter.quote(database | replace('"', ''))) %}
    {% do schemas.append([row[1]]) %}
  {% endfor %}
  {{ return(schemas) }}
{% endmacro %}


{# Catalogs create a namespace with its first table. #}
{% macro goosedb__create_schema(relation) -%}
  {%- if goosedb__is_memory(relation) and relation.schema != 'default' -%}
    {{ exceptions.raise_compiler_error("The memory catalog has a single schema named default. Remove the custom schema '" ~ relation.schema ~ "' or write to a mounted catalog.") }}
  {%- endif -%}
{% endmacro %}


{# There is no DROP SCHEMA. Drop what the schema contains. Views are listed first. #}
{% macro goosedb__drop_schema(relation) -%}
  {% for database, identifier, schema, type in list_relations_without_caching(relation) %}
    {% do drop_relation(api.Relation.create(database=database, schema=schema, identifier=identifier, type=type)) %}
  {% endfor %}
{% endmacro %}


{# SHOW reports an unreadable catalog as an error, whereas information_schema leaves it out.
   An empty answer would make dbt rebuild relations that already exist. #}
{% macro goosedb__list_relations_without_caching(schema_relation) %}
  {% set location = schema_relation.without_identifier().render() %}
  {% set relations = [] %}
  {% set views = [] %}
  {% for row in run_query('show views from ' ~ location) %}
    {% do views.append(row[0]) %}
    {% do relations.append([schema_relation.database, row[0], row[1], 'view']) %}
  {% endfor %}
  {% for row in run_query('show tables from ' ~ location) if row[0] not in views %}
    {% do relations.append([schema_relation.database, row[0], row[1], 'table']) %}
  {% endfor %}
  {{ return(relations) }}
{% endmacro %}


{% macro goosedb__get_columns_in_relation(relation) -%}
  {% set columns = [] %}
  {% for row in run_query('describe ' ~ relation.render()) %}
    {% do columns.append(api.Column.from_description(row[0], row[1])) %}
  {% endfor %}
  {{ return(columns) }}
{% endmacro %}


{# There is no ALTER TABLE. Replace the table with a projection of itself in one commit. #}
{% macro goosedb__alter_column_type(relation, column_name, new_column_type) -%}
  {% set projection = [] %}
  {% for column in adapter.get_columns_in_relation(relation) %}
    {% if column.name == column_name %}
      {% do projection.append('cast(' ~ column.quoted ~ ' as ' ~ new_column_type ~ ') as ' ~ column.quoted) %}
    {% else %}
      {% do projection.append(column.quoted) %}
    {% endif %}
  {% endfor %}
  {% do goosedb__rebuild_table(relation, projection) %}
{% endmacro %}


{% macro goosedb__alter_relation_add_remove_columns(relation, add_columns=none, remove_columns=none) -%}
  {% set removed = (remove_columns or []) | map(attribute='name') | list %}
  {% set projection = [] %}
  {% for column in adapter.get_columns_in_relation(relation) if column.name not in removed %}
    {% do projection.append(column.quoted) %}
  {% endfor %}
  {% for column in add_columns or [] %}
    {% do projection.append('cast(null as ' ~ column.data_type ~ ') as ' ~ column.quoted) %}
  {% endfor %}
  {% do goosedb__rebuild_table(relation, projection) %}
{% endmacro %}


{% macro goosedb__rebuild_table(relation, projection) %}
  {% call statement('rebuild_table') -%}
    {{ goosedb__create_table_sql(
        relation,
        'select ' ~ (projection | join(', ')) ~ ' from ' ~ relation.render(),
        or_replace=true,
        options=goosedb__table_options(relation)) }}
  {%- endcall %}
{% endmacro %}


{% macro goosedb__current_timestamp() -%}
  current_timestamp
{%- endmacro %}


{% macro goosedb__snapshot_string_as_time(timestamp) -%}
  {{ return("cast('" ~ timestamp ~ "' as timestamp)") }}
{%- endmacro %}


{# The dbt version issues COMMIT before hooks that run outside a transaction, and GooseDB
   rejects transaction statements. #}
{% macro run_hooks(hooks, inside_transaction=True) %}
  {% for hook in hooks | selectattr('transaction', 'equalto', inside_transaction) %}
    {% set rendered = render(hook.get('sql')) | trim %}
    {% if rendered %}
      {% call statement(auto_begin=inside_transaction) %}
        {{ rendered }}
      {% endcall %}
    {% endif %}
  {% endfor %}
{% endmacro %}
