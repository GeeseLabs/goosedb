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

import array
from pathlib import Path
from secrets import token_hex
from types import SimpleNamespace
from unittest import SkipTest
from unittest.mock import patch

try:
    import pytest
    import sqlalchemy as sa
except ModuleNotFoundError as error:
    raise SkipTest("Install pytest and pygoose[sqlalchemy]") from error

import pygoose
from pygoose._remote import RemoteSession
from pygoose.sqlalchemy import GooseDBDialect


@pytest.mark.parametrize("url, uri, options", [
    ("goosedb:///:memory:", ":memory:", {}),
    ("goosedb+embedded:///dir/Goosefile.toml", ":memory:", {"workspace": Path("dir/Goosefile.toml")}),
    ("goosedb:////a%20b/Goosefile.toml", ":memory:", {"workspace": Path("/a b/Goosefile.toml")}),
    ("goosedb://db:8080/", "http://db:8080", {}),
    ("goosedb+http://[::1]:8080/", "http://[::1]:8080", {}),
    ("goosedb+https://db:8443/", "https://db:8443", {}),
])
def test_entry_points(url, uri, options):
    engine = sa.create_engine(url)
    assert isinstance(engine.dialect, GooseDBDialect)
    assert engine.dialect.import_dbapi() is pygoose.dbapi
    assert engine.dialect.create_connect_args(engine.url) == ([uri], options)


def test_credentials(caplog):
    token = token_hex()
    url = "goosedb+https://db/?token=" + token
    engine = sa.create_engine(url, echo_pool="debug")
    args = engine.dialect.create_connect_args(sa.engine.make_url(url))
    with patch.object(
        RemoteSession,
        "sql",
        side_effect=lambda q, p: Result([("memory", "default")]),
    ):
        with engine.connect() as conn:
            remote = conn.connection.driver_connection
            assert remote._token() == token
            assert token not in repr((engine, engine.url, args, remote))
    engine.dispose()
    for invalid in [url + "&token=" + token, "goosedb+http:///?token=" + token,
                    "goosedb+embedded://db/?token=" + token]:
        with pytest.raises(sa.exc.ArgumentError) as caught:
            sa.create_engine(invalid)
        assert token not in str(caught.value)
    assert token not in caplog.text


class Result:
    def __init__(self, rows, cols=2):
        self.rows = rows
        width = len(rows[0]) if rows else cols
        self.schema = [SimpleNamespace(name=f"c{i}", format="u", nullable=True)
                       for i in range(width)]

    def __iter__(self):
        yield from self.rows


def test_dbapi_binary():
    assert pygoose.dbapi.Binary(b"\x80\xff") == b"\x80\xff"
    assert pygoose.dbapi.Binary(bytearray(b"\x01\x02")) == b"\x01\x02"
    assert pygoose.dbapi.Binary(memoryview(b"\xfe\x00")) == b"\xfe\x00"
    assert pygoose.dbapi.Binary(array.array("B", [0x10, 0x20])) == b"\x10\x20"
    assert pygoose.dbapi.Binary("abc") == b"abc"
    assert "Binary" in pygoose.dbapi.__all__
    with pytest.raises(TypeError):
        pygoose.dbapi.Binary(123)  # type: ignore[arg-type]

    dialect = GooseDBDialect(dbapi=pygoose.dbapi)
    bind_proc = sa.LargeBinary().bind_processor(dialect)
    assert bind_proc is not None
    assert bind_proc(b"\x80\xff") == b"\x80\xff"


def test_cursor_and_inspection():
    results = {
        "SELECT $1 + $2": [(7,)],
        "SELECT current_database(), current_schema()": [("memory", "default")],
        "SHOW SCHEMAS": [("memory", "default"), ("lake", "sales"), ("lake", "a.b")],
        "SHOW TABLES": [("orders", "default"), ("v_orders", "default")],
        "SHOW VIEWS": [("v_orders", "default")],
        'DESCRIBE "orders"': [("id", "BIGINT", False, False)],
        'SHOW TABLES FROM "memory"."default"': [("orders", "default"), ("v_orders", "default")],
        'SHOW VIEWS FROM "memory"."default"': [("v_orders", "default")],
        'DESCRIBE "memory"."default"."orders"': [("id", "BIGINT", False, False)],
        'SHOW TABLES FROM "lake"."sales"': [('a"b', "sales"), ("v", "sales")],
        'SHOW VIEWS FROM "lake"."sales"': [("v", "sales")],
        'DESCRIBE "lake"."sales"."a""b"': [
            ("price", "DECIMAL(10,2)", False, False),
            ("tags", "ARRAY<VARCHAR>", True, False),
            ("doc", "VARIANT", True, False),
        ],
        'SHOW TABLES FROM "lake"."a.b"': [("nested_tbl", "a.b"), ("nested_view", "a.b")],
        'SHOW VIEWS FROM "lake"."a.b"': [("nested_view", "a.b")],
        'DESCRIBE "lake"."a.b"."nested_tbl"': [("id", "BIGINT", False, False)],
    }
    engine = sa.create_engine("goosedb://db")
    with patch.object(RemoteSession, "sql", side_effect=lambda q, p: Result(results[q])) as sql:
        with engine.begin() as conn:
            assert conn.execute(sa.text("SELECT :a + :b"), {"b": 4, "a": 3}).scalar_one() == 7
            sql.assert_any_call("SELECT $1 + $2", (3, 4))
        inspector = sa.inspect(engine)
        schema = "lake.sales"
        assert inspector.default_schema_name == "memory.default"
        assert inspector.get_schema_names() == ["lake.a.b", schema, "memory.default"]
        assert inspector.get_table_names() == ["orders"]
        assert inspector.get_table_names("memory.default") == ["orders"]
        assert inspector.get_view_names("memory.default") == ["v_orders"]
        assert inspector.has_table("orders", "memory.default")
        assert [c["name"] for c in inspector.get_columns("orders")] == ["id"]
        assert [c["name"] for c in inspector.get_columns("orders", "memory.default")] == ["id"]
        assert inspector.get_table_names(schema) == ['a"b']
        assert inspector.get_view_names(schema) == ["v"]
        assert inspector.has_table("v", schema)
        assert not inspector.has_table("missing", schema)
        assert inspector.get_table_names("lake.a.b") == ["nested_tbl"]
        assert inspector.get_view_names("lake.a.b") == ["nested_view"]
        assert [c["name"] for c in inspector.get_columns("nested_tbl", "lake.a.b")] == ["id"]
        price, tags, doc = inspector.get_columns('a"b', schema)
        assert not price["nullable"] and (price["type"].precision, price["type"].scale) == (10, 2)
        assert tags["nullable"] and isinstance(tags["type"].item_type, sa.String)
        assert isinstance(doc["type"], sa.JSON)
        assert inspector.get_pk_constraint("v", schema)["constrained_columns"] == []
        assert inspector.get_foreign_keys("v", schema) == inspector.get_indexes("v", schema) == []
    engine.dispose()


def test_active_default_schema_isolates_memory_default():
    results = {
        "SELECT current_database(), current_schema()": [("wh", "analytics")],
        "SHOW SCHEMAS": [("memory", "default"), ("wh", "analytics")],
        'SHOW TABLES FROM "wh"."analytics"': [("fact_orders", "analytics")],
        'SHOW VIEWS FROM "wh"."analytics"': [],
        'SHOW TABLES FROM "wh"."staging"': [("stg_orders", "staging")],
        'SHOW VIEWS FROM "wh"."staging"': [],
        'SHOW TABLES FROM "memory"."default"': [("scratch", "default")],
        'SHOW VIEWS FROM "memory"."default"': [],
        'DESCRIBE "fact_orders"': [("id", "BIGINT", False, False)],
        'DESCRIBE "wh"."analytics"."fact_orders"': [("id", "BIGINT", False, False)],
        'DESCRIBE "wh"."staging"."stg_orders"': [("id", "BIGINT", False, False)],
        'DESCRIBE "memory"."default"."scratch"': [("raw", "BINARY", True, False)],
        'DESCRIBE "system"."tables"': [("table_name", "VARCHAR", False, False)],
        'DESCRIBE "information_schema"."tables"': [("table_name", "VARCHAR", False, False)],
        'DESCRIBE "pg_catalog"."pg_namespace"': [("nspname", "VARCHAR", False, False)],
    }
    engine = sa.create_engine("goosedb://db")
    with patch.object(RemoteSession, "sql", side_effect=lambda q, p: Result(results[q])):
        inspector = sa.inspect(engine)
        assert inspector.default_schema_name == "wh.analytics"
        assert inspector.get_schema_names() == ["memory.default", "wh.analytics"]
        assert inspector.get_table_names() == ["fact_orders"]
        assert inspector.get_table_names("wh.analytics") == ["fact_orders"]
        assert inspector.get_table_names("staging") == ["stg_orders"]
        assert [c["name"] for c in inspector.get_columns("stg_orders", "staging")] == ["id"]
        assert inspector.get_table_names("system") == []
        assert "tables" in inspector.get_view_names("system")
        assert inspector.has_table("tables", "system")
        assert inspector.has_table("TABLES", "SYSTEM")
        assert not inspector.has_table("missing", "system")
        assert [c["name"] for c in inspector.get_columns("tables", "system")] == ["table_name"]
        assert [c["name"] for c in inspector.get_columns("TABLES", "SYSTEM")] == ["table_name"]
        assert inspector.get_table_names("information_schema") == []
        assert "tables" in inspector.get_view_names("INFORMATION_SCHEMA")
        assert inspector.has_table("TABLES", "INFORMATION_SCHEMA")
        assert [c["name"] for c in inspector.get_columns("TABLES", "INFORMATION_SCHEMA")] == [
            "table_name"
        ]
        assert inspector.get_table_names("pg_catalog") == []
        assert "pg_namespace" in inspector.get_view_names("pg_catalog")
        assert inspector.has_table("pg_namespace", "pg_catalog")
        assert [c["name"] for c in inspector.get_columns("pg_namespace", "pg_catalog")] == [
            "nspname"
        ]
        assert inspector.get_table_names("memory.default") == ["scratch"]
        assert [c["name"] for c in inspector.get_columns("fact_orders")] == ["id"]
        assert [c["name"] for c in inspector.get_columns("fact_orders", "")] == ["id"]
        assert [c["name"] for c in inspector.get_columns("fact_orders", "wh.analytics")] == ["id"]
        raw_col = inspector.get_columns("scratch", "memory.default")[0]
        assert raw_col["name"] == "raw" and isinstance(raw_col["type"], sa.LargeBinary)
    engine.dispose()

    empty_mem_results = {
        "SELECT current_database(), current_schema()": [("memory", "default")],
        "SHOW SCHEMAS": [],
    }
    empty_engine = sa.create_engine("goosedb://db")
    with patch.object(RemoteSession, "sql", side_effect=lambda q, p: Result(empty_mem_results[q])):
        inspector = sa.inspect(empty_engine)
        assert inspector.default_schema_name == "memory.default"
        assert inspector.get_schema_names() == ["memory.default"]
    empty_engine.dispose()


@pytest.mark.skipif(pygoose._ffi.find_library_path() is None, reason="No embedded library")
def test_embedded(tmp_path):
    engine = sa.create_engine("goosedb:///:memory:")
    with engine.connect() as conn:
        assert conn.execute(sa.text("SELECT :x + :x"), {"x": 21}).scalar_one() == 42
        conn.exec_driver_sql("CREATE TEMP TABLE t (id BIGINT NOT NULL)")
        conn.exec_driver_sql(
            "CREATE TEMP TABLE b (id INT, raw BINARY); INSERT INTO b VALUES (1, X'80FF')"
        )
        assert set(sa.inspect(conn).get_table_names()) == {"b", "t"}
        b_tbl = sa.Table("b", sa.MetaData(), autoload_with=conn)
        assert conn.execute(sa.select(b_tbl.c.id).where(b_tbl.c.raw == b"\x80\xff")).fetchall() == [
            (1,)
        ]
        with pytest.raises(sa.exc.NoSuchTableError):
            sa.inspect(conn).get_columns("missing")
        live_inspector = sa.inspect(conn)
        for builtin_schema, sample_view in (
            ("system", "tables"),
            ("SYSTEM", "TABLES"),
            ("information_schema", "tables"),
            ("INFORMATION_SCHEMA", "TABLES"),
            ("pg_catalog", "pg_namespace"),
        ):
            assert live_inspector.get_table_names(builtin_schema) == []
            assert sample_view.lower() in live_inspector.get_view_names(builtin_schema)
            assert live_inspector.has_table(sample_view, builtin_schema)
            assert live_inspector.get_columns(sample_view, builtin_schema)
        region = sa.Table("region", sa.MetaData(), schema="sample.tpch", autoload_with=conn)
        assert len(conn.execute(sa.select(region)).all()) == 5
        for params in ((1,), [(1,), (2,)]):
            with pytest.raises(sa.exc.ProgrammingError) as prog_err:
                conn.exec_driver_sql("SELECT ?", params)
            assert isinstance(prog_err.value, sa.exc.DBAPIError)
            assert isinstance(prog_err.value.orig, pygoose.dbapi.ProgrammingError)
        with pytest.raises(sa.exc.DataError) as data_err:
            conn.execute(sa.text("SELECT :x"), {"x": 1 << 100})
        assert isinstance(data_err.value, sa.exc.DBAPIError)
        assert isinstance(data_err.value.orig, pygoose.dbapi.DataError)
    engine.dispose()

    goosefile = tmp_path / "Goosefile.toml"
    goosefile.write_text('[defaults]\ncatalog = "sample.tpch"\n', encoding="utf-8")
    ws_engine = sa.create_engine(f"goosedb:///{goosefile}")
    try:
        with ws_engine.connect() as conn:
            conn.exec_driver_sql("CREATE TEMP TABLE scratch (id INT)")
            inspector = sa.inspect(conn)
            assert inspector.default_schema_name == "sample.tpch"
            assert "memory.default" in inspector.get_schema_names()
            assert "sample.tpch" in inspector.get_schema_names()
            assert "default" not in inspector.get_schema_names()

            tables = inspector.get_table_names()
            assert "customer" in tables and "region" in tables and "scratch" not in tables
            assert inspector.get_table_names(schema="sample.tpch") == tables
            assert inspector.get_table_names(schema="memory.default") == ["scratch"]
            assert inspector.has_table("customer")
            assert inspector.has_table("customer", schema="sample.tpch")
            assert inspector.has_table("scratch", schema="memory.default")
            assert not inspector.has_table("missing", schema="sample.tpch")
            cols = inspector.get_columns("customer", schema="sample.tpch")
            assert [c["name"] for c in cols][:2] == ["c_custkey", "c_name"]
            with pytest.raises(sa.exc.NoSuchTableError):
                inspector.get_columns("missing", schema="sample.tpch")

            metadata = sa.MetaData()
            metadata.reflect(bind=conn, schema="sample.tpch")
            assert {f"sample.tpch.{t}" for t in tables} <= set(metadata.tables)
            count = conn.execute(
                sa.select(sa.func.count()).select_from(metadata.tables["sample.tpch.region"])
            ).scalar_one()
            assert count == 5
    finally:
        ws_engine.dispose()
