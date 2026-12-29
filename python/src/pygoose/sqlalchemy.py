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

"""SQLAlchemy 2 dialect for embedded databases and HTTP coordinators."""

import re
from pathlib import Path
from urllib.parse import unquote

from sqlalchemy import exc, types
from sqlalchemy.engine import reflection
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.sql.compiler import IdentifierPreparer

from pygoose import dbapi


class _Variant(types.JSON):
    def result_processor(self, dialect, coltype):
        # pygoose already decodes variant values, including scalar strings.
        return None


_TYPES = {
    "BIGINT": types.BigInteger, "INTEGER": types.Integer, "INT": types.Integer,
    "SMALLINT": types.SmallInteger, "TINYINT": types.SmallInteger,
    "UINT8": types.SmallInteger, "UINT16": types.Integer, "UINT32": types.BigInteger,
    "UINT64": types.BigInteger, "REAL": types.REAL, "DOUBLE": types.Double,
    "VARCHAR": types.String, "BOOLEAN": types.Boolean, "DATE": types.Date,
    "TIMESTAMP": types.TIMESTAMP, "BINARY": types.LargeBinary, "VARBINARY": types.LargeBinary,
    "JSON": _Variant, "VARIANT": _Variant, "DECIMAL": types.DECIMAL,
}


def _type(name):
    name = name.strip().upper()
    if match := re.fullmatch(r"DECIMAL\((\d+),\s*(\d+)\)", name):
        return types.DECIMAL(*map(int, match.groups()))
    if name.startswith("ARRAY<") and name.endswith(">"):
        element = _type(name[6:-1])
        if isinstance(element, types.ARRAY):
            return types.ARRAY(element.item_type, dimensions=(element.dimensions or 1) + 1)
        return types.ARRAY(element)
    if name == "ARRAY":
        return types.ARRAY(types.NullType())
    return _TYPES.get(name, types.NullType)()


class _Preparer(IdentifierPreparer):
    def schema_for_object(self, obj):
        return None if obj.schema == "default" else obj.schema

    def quote_schema(self, schema, force=None):
        # Mounted schemas are exposed as catalog.schema (nested namespaces stay one schema ident).
        return ".".join(self.quote_identifier(part) for part in schema.split(".", 1))


class GooseDBDialect(DefaultDialect):
    name = "goosedb"
    driver = "pygoose"
    default_paramstyle = dbapi.paramstyle
    preparer = _Preparer
    supports_statement_cache = True
    supports_native_boolean = True
    supports_native_decimal = True
    supports_sane_rowcount = False
    supports_sane_multi_rowcount = False
    supports_empty_insert = False

    @classmethod
    def import_dbapi(cls):
        return dbapi

    @classmethod
    def engine_created(cls, engine):
        # SQLAlchemy masks passwords but renders URL query values verbatim.
        engine.url = engine.url.difference_update_query(["token"])

    def create_connect_args(self, url):
        if url.username is not None or url.password is not None or set(url.query) - {"token"}:
            raise exc.ArgumentError("Unsupported GooseDB credentials or URL options")
        transport = url.drivername.partition("+")[2]
        if url.host:
            if transport == "embedded" or url.database:
                raise exc.ArgumentError("Expected a coordinator host and optional port")
            host = f"[{url.host}]" if ":" in url.host else url.host
            port = "" if url.port is None else f":{url.port}"
            options = {}
            if "token" in url.query:
                token = url.query["token"]
                if not isinstance(token, str) or not token:
                    raise exc.ArgumentError("Expected one coordinator token")
                # Use the DB-API credential provider so repr(options) is safe.
                options["token"] = lambda: token
            return [f"{transport or 'http'}://{host}{port}"], options
        if transport in ("http", "https") or url.port is not None or url.query:
            raise exc.ArgumentError("HTTP connections require a coordinator host")
        path = url.database or ":memory:"
        return [":memory:"], {} if path == ":memory:" else {"workspace": Path(unquote(path))}

    # Each statement commits independently. Pool resets have no transaction to undo.
    def do_commit(self, dbapi_connection):
        pass

    def do_rollback(self, dbapi_connection):
        pass

    def _get_default_schema_name(self, connection):
        return "default"

    @reflection.cache
    def get_schema_names(self, connection, **kw):
        names = {"default"}
        for catalog, schema in connection.exec_driver_sql("SHOW SCHEMAS"):
            if catalog != "memory":
                names.add(f"{catalog}.{schema}")
        return sorted(names)

    def _names(self, connection, kind, schema):
        sql = f"SHOW {kind}"
        if schema and schema != "default":
            sql += " FROM " + self.identifier_preparer.quote_schema(schema)
        return connection.exec_driver_sql(sql).scalars().all()

    @reflection.cache
    def get_view_names(self, connection, schema=None, **kw):
        return self._names(connection, "VIEWS", schema)

    @reflection.cache
    def get_table_names(self, connection, schema=None, **kw):
        # SHOW TABLES includes views.
        views = set(self.get_view_names(connection, schema=schema, **kw))
        return [n for n in self._names(connection, "TABLES", schema) if n not in views]

    @reflection.cache
    def has_table(self, connection, table_name, schema=None, **kw):
        return table_name in self._names(connection, "TABLES", schema)

    @reflection.cache
    def get_columns(self, connection, table_name, schema=None, **kw):
        prep = self.identifier_preparer
        name = prep.quote_identifier(table_name)
        if schema and schema != "default":
            name = prep.quote_schema(schema) + "." + name
        try:
            rows = connection.exec_driver_sql("DESCRIBE " + name)
            return [dict(name=n, type=_type(t), nullable=nullable, default=None)
                    for n, t, nullable, partition_key in rows]
        except exc.DBAPIError as error:
            if getattr(error.orig, "code", None) == "table_not_found":
                raise exc.NoSuchTableError(table_name) from error
            raise

    def get_pk_constraint(self, connection, table_name, schema=None, **kw):
        return {"name": None, "constrained_columns": []}

    def get_foreign_keys(self, connection, table_name, schema=None, **kw):
        return []

    def get_indexes(self, connection, table_name, schema=None, **kw):
        return []
