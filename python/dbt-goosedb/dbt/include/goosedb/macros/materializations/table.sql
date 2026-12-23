{% materialization table, adapter='goosedb' %}
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set grant_config = config.get('grants') -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if existing_relation is not none and existing_relation.is_view %}
    {% do goosedb__drop_for_replacement(existing_relation, sql) %}
  {% endif %}

  {# CREATE OR REPLACE publishes the new rows in one commit. #}
  {% call statement('main') -%}
    {{ get_create_table_as_sql(False, target_relation, sql) }}
  {%- endcall %}

  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke(existing_relation, full_refresh_mode=True)) %}
  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}
  {% do adapter.commit() %}
  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}


{# A view and a table cannot replace each other. Check the new query before the old relation goes. #}
{% macro goosedb__drop_for_replacement(relation, sql) %}
  {% do validate_sql(sql) %}
  {{ log("Dropping relation " ~ relation.render() ~ " because it is of type " ~ relation.type) }}
  {% do adapter.drop_relation(relation) %}
{% endmacro %}
