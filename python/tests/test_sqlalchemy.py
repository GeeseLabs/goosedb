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
    def __init__(self, rows):
        self.rows = rows
        self.schema = [SimpleNamespace(name=f"c{i}", format="u", nullable=True)
                       for i in range(len(rows[0]))]

    def __iter__(self):
        yield from self.rows


def test_cursor_and_inspection():
    results = {
        "SELECT $1 + $2": [(7,)],
        "SHOW SCHEMAS": [("memory", "default"), ("lake", "sales"), ("lake", "a.b")],
        "SHOW TABLES": [("orders", "sales"), ("v_orders", "sales")],
        "SHOW VIEWS": [("v_orders", "sales")],
        'DESCRIBE "orders"': [("id", "BIGINT", False, False)],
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
            sql.assert_called_once_with("SELECT $1 + $2", (3, 4))
        inspector = sa.inspect(engine)
        schema = "lake.sales"
        assert inspector.get_schema_names() == ["default", "lake.a.b", schema]
        assert inspector.get_table_names("default") == ["orders"]
        assert inspector.get_view_names("default") == ["v_orders"]
        assert inspector.has_table("orders", "default")
        assert [c["name"] for c in inspector.get_columns("orders", "default")] == ["id"]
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


@pytest.mark.skipif(pygoose._ffi.find_library_path() is None, reason="No embedded library")
def test_embedded(tmp_path):
    engine = sa.create_engine("goosedb:///:memory:")
    with engine.connect() as conn:
        assert conn.execute(sa.text("SELECT :x + :x"), {"x": 21}).scalar_one() == 42
        conn.exec_driver_sql("CREATE TEMP TABLE t (id BIGINT NOT NULL)")
        assert sa.inspect(conn).get_table_names() == ["t"]
        with pytest.raises(sa.exc.NoSuchTableError):
            sa.inspect(conn).get_columns("missing")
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
        inspector = sa.inspect(ws_engine)
        tables = inspector.get_table_names(schema="default")
        assert "customer" in tables and "region" in tables
        assert inspector.has_table("customer", schema="default")
        assert not inspector.has_table("missing", schema="default")
        cols = inspector.get_columns("customer", schema="default")
        assert [c["name"] for c in cols][:2] == ["c_custkey", "c_name"]
        with pytest.raises(sa.exc.NoSuchTableError):
            inspector.get_columns("missing", schema="default")

        metadata = sa.MetaData()
        metadata.reflect(bind=ws_engine, schema="default")
        assert {f"default.{t}" for t in tables} <= set(metadata.tables)
        with ws_engine.connect() as conn:
            count = conn.execute(
                sa.select(sa.func.count()).select_from(metadata.tables["default.region"])
            ).scalar_one()
            assert count == 5
    finally:
        ws_engine.dispose()
