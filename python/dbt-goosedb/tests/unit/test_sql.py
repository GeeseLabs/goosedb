# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""SQL that dbt sends for a project, recorded without an engine or a server."""

import json
from secrets import token_hex
from unittest.mock import patch

import pygoose
import pytest
from dbt.cli.main import dbtRunner
from fake_session import WRITE, Session

TOKEN = token_hex()
NAMES = [("name", "u"), ("schema_name", "u")]
DESCRIBE = [("column_name", "u"), ("data_type", "u"), ("nullable", "b"), ("partition_key", "b")]


@pytest.fixture
def dbt(tmp_path):
    """Run a dbt command and return (result, SQL without the query comment)."""
    (tmp_path / "models").mkdir()
    (tmp_path / "macros").mkdir()
    (tmp_path / "dbt_project.yml").write_text(json.dumps(
        {"name": "p", "version": "1.0", "profile": "p", "config-version": 2,
         "flags": {"send_anonymous_usage_stats": False}}))
    (tmp_path / "profiles.yml").write_text(json.dumps({"p": {"target": "t", "outputs": {"t": {
        "type": "goosedb", "url": "goosedb+https://db.example.com", "token": TOKEN,
        "catalog": "lake", "schema": "main", "threads": 1}}}}))

    def run(*args, files, tables=(), views=(), replies=()):
        for name, text in files.items():
            (tmp_path / name).write_text(text)
        session = Session([
            *replies,
            ("show tables", (NAMES, [(t, "main") for t in tables])),
            ("show views", (NAMES, [(v, "main") for v in views])),
            ("show schemas", ([("catalog_name", "u"), ("schema_name", "u")], [("lake", "main")])),
            ("describe", (DESCRIBE, [("id", "BIGINT", True, False), ("Name", "VARCHAR", True, False)])),
            ("where false limit 0", ([("id", "l"), ("Name", "u")], [])),
            ("insert ", (WRITE, [(2, 1, 9, "t")])),
            ("table ", (WRITE, [(2, 1, 9, "t")])),
        ])
        with patch.object(pygoose, "connect", return_value=session):
            result = dbtRunner().invoke([*args, "--project-dir", str(tmp_path),
                                         "--profiles-dir", str(tmp_path), "--quiet"])
        # Nothing dbt writes to disk may contain the token.
        for path in [*(tmp_path / "target").rglob("*"), *(tmp_path / "logs").rglob("*")]:
            assert not path.is_file() or TOKEN.encode() not in path.read_bytes(), path
        return result, [s.split("*/ ", 1)[-1] for s in session.statements]

    return run


def writes(statements):
    return [s for s in statements if s.startswith(("create", "drop", "insert"))]


@pytest.mark.parametrize("config, state, expected", [
    ("materialized='table'", {}, ['create table "lake"."main"."m" as ( select 1 as id )']),
    ("materialized='table'", {"tables": ["m"]},
     ['create or replace table "lake"."main"."m" as ( select 1 as id )']),
    ("materialized='table'", {"views": ["m"]},
     ['drop view if exists "lake"."main"."m"', 'create table "lake"."main"."m" as ( select 1 as id )']),
    ("materialized='table', partition_by=['day(at)', 'region'], "
     "table_properties={'format_version': 2, 'comment': \"it's\", 'old': none, 'on': true}", {},
     ['create table "lake"."main"."m" partition by (day(at), region) with (\'format_version\' = 2, '
      "'comment' = 'it''s', 'old' = null, 'on' = true) as ( select 1 as id )"]),
    ("materialized='view'", {"views": ["m"]},
     ['create or replace view "lake"."main"."m" as ( select 1 as id )']),
    ("materialized='view'", {"tables": ["m"]},
     ['drop table if exists "lake"."main"."m" purge',
      'create or replace view "lake"."main"."m" as ( select 1 as id )']),
    ("materialized='incremental'", {},
     ['create table "lake"."main"."m" as ( select * from ( select 1 as id ) as __dbt_source '
      'union all select null, null where false )']),
])
def test_materializations(dbt, config, state, expected):
    model = "{{ config(" + config + ") }} select 1 as id"
    result, statements = dbt("run", files={"models/m.sql": model}, **state)
    assert result.success, result.exception or [r.message for r in result.result]
    assert writes(statements) == expected
    assert not {"begin", "commit", "rollback"} & {s.strip("; ").lower() for s in statements}


@pytest.mark.parametrize("key", [None, "__dbt_key_1"])
def test_incremental_staging_and_key_scope(dbt, tmp_path, key):
    model = "{{ config(materialized='incremental', unique_key=" + repr(key) + ") }} select 1 as __dbt_key_1"
    columns = [("__dbt_key_1", "BIGINT", True, False)]
    result, statements = dbt("run", files={"models/m.sql": model}, tables=["m", "m__dbt_tmp"],
                             replies=[("describe", (DESCRIBE, columns))])
    assert result.success, result.exception or [r.message for r in result.result]
    run = json.loads((tmp_path / "target/run_results.json").read_text())
    suffix = run["metadata"]["invocation_id"].replace("-", "")
    stage = f'"lake"."main"."m__dbt_tmp_{suffix}"'
    create, insert, drop = writes(statements)
    assert create == f"create table {stage} as ( select 1 as __dbt_key_1 )"
    assert drop == f"drop table if exists {stage} purge"
    assert insert.endswith(f'select "__dbt_key_1" from {stage}')
    if key:
        alias = f"__dbt_key_{suffix}_1"
        assert insert.count(f"{key} as {alias}") == 2
        assert f"__dbt_keys.{alias} = DBT_INTERNAL_DEST.{alias}" in insert
    else:
        assert insert.startswith('insert into "lake"."main"."m" ("__dbt_key_1")')


def test_snapshot_reactivation(dbt, tmp_path):
    (tmp_path / "snapshots").mkdir()
    snapshot = """
    {% snapshot history %}
    {{ config(target_schema='main', unique_key='id', strategy='timestamp', updated_at='at',
              invalidate_hard_deletes=true) }}
    select id, at from events
    {% endsnapshot %}
    """
    columns = [(name, dtype, True, False) for name, dtype in [
        ("id", "BIGINT"), ("at", "TIMESTAMP"), ("dbt_scd_id", "VARCHAR"),
        ("dbt_valid_from", "TIMESTAMP"), ("dbt_valid_to", "TIMESTAMP"), ("dbt_updated_at", "TIMESTAMP")]]
    result, statements = dbt("snapshot", files={"snapshots/history.sql": snapshot}, tables=["history"],
                             replies=[("describe", (DESCRIBE, columns))])
    assert result.success, result.exception or [r.message for r in result.result]
    merge, = [s for s in statements if s.startswith("insert overwrite")]
    assert 'present."dbt_valid_to" is null' in merge
    assert "coalesce(history.is_open, 0) = 0" in merge
    assert 'then added."dbt_scd_id" else md5(' in merge
    run = json.loads((tmp_path / "target/run_results.json").read_text())
    assert run["metadata"]["invocation_id"] in merge


def test_failed_check_keeps_the_table(dbt):
    result, statements = dbt(
        "run", files={"models/m.sql": "{{ config(materialized='view') }} select nope"}, tables=["m"],
        replies=[("explain", pygoose.GooseError("no column", code="invalid_sql"))])
    assert not result.success and "[invalid_sql] no column" in result.result[0].message
    assert writes(statements) == []


def test_unreadable_catalog_is_an_error(dbt):
    result, statements = dbt("run", files={"models/m.sql": "select 1 as id"},
                             replies=[("show views", pygoose.GooseError("unreachable"))])
    assert not result.success and "unreachable" in str(result.exception)
    assert writes(statements) == []


def test_maintenance_macros(dbt):
    macro = """
    {% macro probe() %}
      {% set t = api.Relation.create(database='lake', schema='main', identifier='t', type='table') %}
      {% set u = api.Relation.create(database='lake', schema='main', identifier='u', type='table') %}
      {% do truncate_relation(t) %}
      {% do rename_relation(t, u) %}
      {% do drop_relation(u.incorporate(type='view')) %}
      {% do create_schema(t) %}
      {% do drop_schema(t.without_identifier()) %}
      {% do alter_column_type(t, 'id', 'integer') %}
      {% do alter_relation_add_remove_columns(t, [api.Column.create('x', 'string')], [api.Column('id', 'BIGINT')]) %}
      {% do run_query('select ' ~ current_timestamp() ~ ', ' ~ snapshot_string_as_time('2026-01-01')) %}
    {% endmacro %}
    """
    result, statements = dbt("run-operation", "probe", files={"macros/probe.sql": macro},
                             tables=["a"], views=["v"])
    assert result.success, result.exception
    t, u = '"lake"."main"."t"', '"lake"."main"."u"'
    assert [s for s in statements if not s.startswith(("show", "describe"))] == [
        f"insert overwrite {t} select * from {t} where false",
        f"create table {u} as ( select * from {t} )",
        f"drop table if exists {t} purge",
        f"drop view if exists {u}",
        'drop view if exists "lake"."main"."v"',
        'drop table if exists "lake"."main"."a" purge',
        f'create or replace table {t} as ( select cast("id" as integer) as "id", "Name" from {t} )',
        f'create or replace table {t} as ( select "Name", cast(null as VARCHAR) as "x" from {t} )',
        "select current_timestamp, cast('2026-01-01' as timestamp)",
    ]
