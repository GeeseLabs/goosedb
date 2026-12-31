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

from __future__ import annotations

import ctypes as C
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import gc
import io
import os
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, localcontext
from pathlib import Path
from uuid import UUID
from unittest.mock import patch

# Run from a source checkout without an editable install.
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pygoose as goose
from pygoose import _ffi, _stream

try:
    import pyarrow as pa
except ImportError:
    pa = None

try:
    import polars as pl
except ImportError:
    pl = None


class DatabaseTest(unittest.TestCase):
    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_dictionary_and_timestamp_import(self):
        with goose.connect() as db:
            values = pa.array(["unused", "red", None, "green"]).slice(1)
            for dtype in (pa.int8(), pa.uint8(), pa.int16(), pa.uint16(),
                          pa.int32(), pa.uint32(), pa.int64(), pa.uint64()):
                indices = pa.array([0, 2, None, 0, 1], type=dtype).slice(1)
                column = pa.DictionaryArray.from_arrays(indices, values)
                db.register("codes", pa.table({"id": range(4), "color": column}))
                self.assertEqual(db.sql("SELECT color FROM codes ORDER BY id").fetchall(),
                                 [("green",), (None,), ("red",), (None,)])
            db.register("stamps", pa.table({"t": pa.array([-1], type=pa.timestamp("ns", tz="UTC"))}))
            self.assertEqual(db.sql("SELECT t FROM stamps").fetchall(),
                             [(datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc),)])
            with self.assertRaisesRegex(goose.GooseError, "microsecond range"):
                db.register("stamps", pa.table({"t": pa.array([2**63-1], type=pa.timestamp("s"))}))

    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_view_arrays_and_ipc(self):
        from pygoose._ipc import Reader
        import io
        strings = [None, "你", "a long out-of-line value", ""]
        values = [None, b"x", b"another long value", b""]
        table = pa.table({"v": pa.array(["skip"] + strings, type=pa.string_view()).slice(1),
                          "b": pa.array([b"skip"] + values, type=pa.binary_view()).slice(1)})
        with goose.connect() as db:
            db.register("views", table)
            self.assertEqual(db.sql("SELECT * FROM views").fetchall(), list(zip(strings, values)))
        data = io.BytesIO()
        with pa.ipc.new_stream(data, table.schema) as writer:
            writer.write_table(table)
        data.seek(0)
        self.assertEqual(Reader(data, lambda: None).result().fetchall(), list(zip(strings, values)))

    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_all_inline_views_without_variadic_buffers(self):
        from pygoose._frames import _pointer

        class InlineColumn:
            def __init__(self, array):
                self.array = array

            def __arrow_c_array__(self):
                schema, array = self.array.__arrow_c_array__()
                # All non-null values in this producer fit in their view descriptors.
                _pointer(array, b"arrow_array", _ffi.ArrowArray).contents.n_buffers = 2
                return schema, array

        for kind, value in [(pa.string_view(), "短"), (pa.binary_view(), b"abc")]:
            inline_column = InlineColumn(pa.array([value, None], type=kind))
            with goose.connect(memory_limit_bytes=1024*1024) as db:
                self.assertEqual(db.sql("SELECT * FROM inline_column").fetchall(), [(value,), (None,)])

    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_nested_arrow_columns(self):
        kinds = [pa.list_(pa.int64()), pa.large_list(pa.string()),
                 pa.list_(pa.int32(), 2), pa.struct([("nested", pa.list_(pa.int32()))]),
                 pa.map_(pa.int32(), pa.string())]
        samples = [[None, [1,None], []], [None, ["x",None], []], [None, [2,3], [4,None]],
                   [None, {"nested":[4,None]}, {"nested":[]}], [None, [(2,"b")], []]]
        with goose.connect() as db:
            for t,rows in zip(kinds,samples):
                for values in [pa.array(rows,type=t), pa.array(rows,type=t).slice(1)]:
                    db.register("nested",pa.table({"v":values}))
                    result = db.sql("SELECT * FROM nested").fetchall()
                    expected = values.to_pylist()
                    if pa.types.is_map(t):
                        expected = [None if item is None else {str(k):v for k,v in item} for item in expected]
                    self.assertEqual(result, [(v,) for v in expected])

    def test_public_namespace(self):
        expected = [
            "Flock",
            "GooseError",
            "Job",
            "QueryResult",
            "Relation",
            "Session",
            "connect",
            "dbapi",
            "read",
            "sql",
            "table",
            "version",
        ]
        self.assertEqual(goose.__all__, expected)
        self.assertEqual(dir(goose), sorted(expected))
        for name in expected:
            self.assertIsNotNone(getattr(goose, name))
        self.assertEqual(goose.__version__, goose.version())
        for removed in (
            "Database",
            "RemoteSession",
            "SchemaField",
            "DataError",
            "DatabaseError",
            "Error",
            "IntegrityError",
            "InterfaceError",
            "InternalError",
            "NotSupportedError",
            "OperationalError",
            "ProgrammingError",
            "Warning",
            "apilevel",
            "paramstyle",
            "threadsafety",
            "read_csv",
            "read_goose",
            "read_json",
            "read_parquet",
            "read_tsv",
            "relation",
        ):
            self.assertFalse(hasattr(goose, removed), removed)
        self.assertEqual(goose.dbapi.apilevel, "2.0")
        self.assertEqual(goose.dbapi.threadsafety, 1)
        self.assertEqual(goose.dbapi.paramstyle, "numeric_dollar")
        self.assertTrue(issubclass(goose.GooseError, goose.dbapi.DatabaseError))
        self.assertTrue(issubclass(goose.dbapi.DatabaseError, goose.dbapi.Error))
        self.assertTrue(issubclass(goose.dbapi.InterfaceError, goose.dbapi.Error))
        self.assertTrue(issubclass(goose.dbapi.ProgrammingError, goose.dbapi.DatabaseError))

    def test_version_and_library_override_errors(self):
        self.assertRegex(goose.version(), r"^\d+\.\d+\.\d+")
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp) / "missing"
            with patch.dict("os.environ", GOOSE_LIB_PATH=str(missing)):
                with self.assertRaisesRegex(goose.GooseError, "GOOSE_LIB_PATH"):
                    _ffi._library_path()
            missing.write_text("invalid shared library", encoding="utf-8")
            with patch.dict("os.environ", GOOSE_LIB_PATH=str(missing)):
                with self.assertRaisesRegex(goose.GooseError, "Could not load"):
                    _ffi.library.__wrapped__()

    def test_native_values_and_reusable_schema(self):
        with goose.connect(num_threads=2) as sandbox:
            result = sandbox.sql(
                """SELECT CAST(-128 AS TINYINT) AS i8, CAST(-32768 AS SMALLINT) AS i16,
                   CAST(255 AS UINT8) AS u8, CAST(65535 AS UINT16) AS u16,
                   CAST(4294967295 AS UINT32) AS u32, CAST(18446744073709551615 AS UINT64) AS u64,
                   X'ff00' AS raw, CAST(NULL AS VARBINARY) AS absent, X'' AS empty,
                   PARSE_JSON('{"ok":true,"tags":[1,2]}') AS meta, 'é' AS text,
                   DATE '2026-01-02' AS day, TIMESTAMP '2026-01-02 03:04:05.000006' AS moment,
                   CAST('12345678901234567890123456789.0001' AS DECIMAL(38,4)) AS cost,
                   CAST(1.25 AS REAL) AS real_value, CAST(0.5 AS DOUBLE) AS float_value,
                   FALSE AS flag, NULL AS empty_value"""
            )
            self.assertEqual([f.format for f in result.schema[:9]], list("csCSILzzz"))
            self.assertEqual(result.schema[9].metadata["ARROW:extension:name"], "goose.variant_json")
            with localcontext() as ctx:
                ctx.prec = 6
                self.assertEqual(
                    result.to_pylist(),
                    [{
                        "i8": -128, "i16": -32768,
                        "u8": 255, "u16": 65535, "u32": 4294967295, "u64": 18446744073709551615,
                        "raw": b"\xff\0", "absent": None, "empty": b"",
                        "meta": {"ok": True, "tags": [1, 2]}, "text": "é",
                        "day": date(2026, 1, 2), "moment": datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc),
                        "cost": Decimal("12345678901234567890123456789.0001"),
                        "real_value": 1.25, "float_value": 0.5, "flag": False, "empty_value": None,
                    }],
                )
            self.assertEqual(result.schema[0].name, "i8")
            with self.assertRaisesRegex(goose.GooseError, "already consumed"):
                result.fetchall()

    def test_mapping_keys_and_remaining_rows(self):
        with goose.connect() as db:
            sql = "SELECT i AS x, i+1 AS x, i+2 AS x_2 FROM generate_series(1, 2) t(i) ORDER BY i"
            result = db.sql(sql)
            self.assertEqual(result.columns, ("x", "x", "x_2"))
            self.assertEqual(result.fetchone(), (1, 2, 3))
            self.assertEqual(result.to_pylist(), [{"x": 2, "x_3": 3, "x_2": 4}])
            self.assertEqual(result.fetchall(), [])
            result = db.sql(sql)
            result.fetchmany(1)
            self.assertEqual(result.to_pydict(), {"x": [2], "x_3": [3], "x_2": [4]})
            self.assertIsNone(result.fetchone())
            self.assertEqual(db.sql("SELECT 1 AS x, 2 AS x").to_pylist(), [{"x": 1, "x_2": 2}])

    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_nullable_pandas_integers(self):
        try:
            import pandas as pd
        except ImportError:
            self.skipTest("pandas is optional")
        with goose.connect() as db:
            sql = "SELECT 9007199254740993::BIGINT AS id UNION ALL SELECT NULL"
            ids = db.sql(sql).to_pandas()["id"]
            self.assertEqual(ids.dtype, pd.Int64Dtype())
            self.assertEqual(int(ids[0]), 9007199254740993)
            self.assertIs(ids[1], pd.NA)
            self.assertEqual(db.sql(sql).to_pandas(types_mapper=pd.ArrowDtype)["id"].dtype,
                             pd.ArrowDtype(pa.int64()))
            frame = db.sql("SELECT 18446744073709551615::UBIGINT AS u, 1::UBIGINT AS n "
                           "UNION ALL SELECT NULL, 2::UBIGINT").to_pandas()
            self.assertEqual(frame.u.dtype, pd.UInt64Dtype())
            self.assertEqual(int(frame.u[0]), 18446744073709551615)
            self.assertIs(frame.u[1], pd.NA)
            self.assertEqual(str(frame.n.dtype), "uint64")

    def test_deferred_error_report(self):
        for text, code in [(b'GooseError:{"error":"failed","error_code":"overflow","category":"user"}', "overflow"),
                           (b"failed", None)]:
            stream = _ffi.ArrowArrayStream()
            buf = C.create_string_buffer(text)
            callback = type(stream.get_last_error)(lambda _: C.addressof(buf))
            stream.get_last_error = callback
            error = _stream._stream_error(stream, "fallback")
            self.assertEqual(str(error), "failed")
            self.assertEqual(error.code, code)
            self.assertEqual(error.category, "user" if code else None)

    def test_session_error_report(self):
        with goose.connect() as db:
            with self.assertRaises(goose.GooseError) as error:
                db.sql("SELECT * FROM missing_table")
            self.assertEqual(error.exception.code, "table_not_found")
            self.assertEqual(error.exception.category, "user")

    def test_c_abi_version_open_json_redaction_and_midstream_sync(self):
        lib = _ffi.library()
        self.assertEqual(lib.goose_abi_version(), 1)
        secret = "py_supersecret_99"
        with self.assertRaises(goose.GooseError) as open_err:
            goose.connect(
                workspace=(
                    '[catalogs.bad]\ntype = "iceberg"\nuri = "https://example.com/warehouse"\n'
                    f'auth = "https://alice:{secret}@example.com/auth"\n'
                )
            )
        self.assertIn("example.com/auth", str(open_err.exception))
        self.assertNotIn(secret, str(open_err.exception))
        self.assertIsNotNone(open_err.exception.code)
        with goose.connect() as db:
            with self.assertRaises(goose.GooseError) as mid_err:
                db.sql("SELECT 1 / 0").fetchall()
            self.assertIn("Division by zero", str(mid_err.exception))
            with db._borrow() as handle:
                raw_json = lib.goose_session_last_error_json(handle)
                self.assertIsNotNone(raw_json)
                self.assertIn(b"Division by zero", raw_json)

            # Statement-local Arrow stream bindings (non-empty + 0-batch) + scalar params +
            # cancellable job submission all pass through explicit GooseQueryOptions.
            local_rows = goose.sql("SELECT 10 AS x UNION ALL SELECT 25 AS x")
            empty_rows = goose.sql("SELECT 1 AS x WHERE FALSE")
            self.assertEqual(
                db.sql(
                    "SELECT SUM(x) + $k FROM local_rows UNION ALL SELECT COUNT(*) FROM empty_rows",
                    {"k": 7},
                ).fetchall(),
                [(42,), (0,)],
            )
            local_rows = goose.sql("SELECT 10 AS x UNION ALL SELECT 25 AS x")
            self.assertEqual(
                db.submit("SELECT SUM(x) + $k FROM local_rows", {"k": 7}).result().fetchall(),
                [(42,)],
            )

    def test_capsule_transfer_gc_and_partial_iteration(self):
        before = set(_stream._LIVE_STREAMS)
        with goose.connect() as sandbox:
            result = sandbox.sql("SELECT 40 AS n")
            with self.assertRaises(NotImplementedError):
                result.__arrow_c_stream__(requested_schema=object())
            self.assertIn("unconsumed", repr(result))
            capsule = result.__arrow_c_stream__()
            self.assertTrue(repr(result).endswith(" consumed>"))
            with self.assertRaisesRegex(goose.GooseError, "already consumed"):
                result.__arrow_c_stream__()
            sandbox.register("items", capsule)
            self.assertFalse(hasattr(sandbox, "execute"))
            self.assertFalse(hasattr(sandbox, "import_arrow_stream"))
            self.assertFalse(hasattr(result, "arrow"))
            self.assertTrue(callable(result.to_arrow))
            self.assertTrue(callable(result.pl))
            self.assertTrue(callable(result.df))
            self.assertEqual(sandbox.sql("SELECT n + 2 AS x FROM items").to_pydict(), {"x": [42]})
            with self.assertRaisesRegex(goose.GooseError, "already consumed"):
                sandbox.register("again", capsule)
            del capsule
            abandoned = sandbox.sql("SELECT 1").__arrow_c_stream__()
            self.assertNotEqual(set(_stream._LIVE_STREAMS), before)
            del abandoned
            gc.collect()
            self.assertEqual(set(_stream._LIVE_STREAMS), before)

            result = sandbox.sql("SELECT * FROM (VALUES (1), (2)) t(x) ORDER BY x")
            rows = iter(result)
            self.assertEqual(next(rows), (1,))
            rows.close()
            with self.assertRaisesRegex(goose.GooseError, "already consumed"):
                result.fetchall()
            self.assertEqual(sandbox.sql("SELECT 1 AS x WHERE FALSE").to_pydict(), {"x": []})

    def test_result_preview_and_bounded_table(self):
        with goose.connect() as db:
            query = "SELECT i AS n, CAST(NULL AS VARCHAR) AS label FROM generate_series(1, 3) s(i) ORDER BY i"
            result = db.sql(query)
            self.assertEqual(result.columns, ("n", "label"))
            self.assertEqual(repr(result), "<QueryResult columns=[n: int64, label: utf8] unconsumed>")
            self.assertEqual(result.fetchall(), [(1, None), (2, None), (3, None)])
            self.assertTrue(repr(result).endswith(" consumed>"))
            result = db.sql(query)
            with self.assertRaises(TypeError):
                result.format_table(True)
            with self.assertRaises(ValueError):
                result.format_table(-1)
            table = result.format_table(2)
            self.assertEqual(table, "+---+-------+\n| n | label |\n+---+-------+\n| 1 | NULL  |\n| 2 | NULL  |\n+---+-------+\n... (showing first 2 rows)")
            self.assertEqual(result.fetchmany(1), [(1, None)])
            self.assertEqual(result.fetchall(), [(2, None), (3, None)])
            self.assertEqual(db.sql("SELECT 99 AS n").fetchall(), [(99,)])
            out = io.StringIO()
            self.assertIsNone(db.sql(query).show(3, file=out))
            self.assertIn("| 3 | NULL  |", out.getvalue())
            self.assertNotIn("showing first", out.getvalue())
            self.assertIn("showing first 0 rows", db.sql(query).format_table(0))
            self.assertNotIn("showing first", db.sql("SELECT 1 AS n WHERE false").format_table(0))

    def test_parent_and_child_offsets_and_validity(self):
        values = (C.c_int32 * 5)(10, 20, 30, 40, 50)
        child_valid = (C.c_ubyte * 1)(0b10111)
        child_bufs = (C.c_void_p * 2)(C.addressof(child_valid), C.addressof(values))
        child = _ffi.ArrowArray(length=4, offset=1, null_count=1, n_buffers=2, buffers=child_bufs)
        parent_valid = (C.c_ubyte * 1)(0b11011)
        parent_bufs = (C.c_void_p * 1)(C.addressof(parent_valid))
        parent = _ffi.ArrowArray(length=3, offset=1, null_count=1, n_buffers=1, buffers=parent_bufs)
        field = _stream.SchemaField("x", "i", True, {})
        children = (C.POINTER(_ffi.ArrowArray) * 1)(C.pointer(child))
        parent.children = children
        parent.n_children = 1
        self.assertEqual(list(_stream.QueryResult._batch_rows(parent, [field])), [(30,), (None,), (50,)])
        parent.null_count = 0
        self.assertEqual(list(_stream.QueryResult._batch_rows(parent, [field], eager=True)), [(30,), (None,), (50,)])
        child.null_count = 0
        self.assertEqual(list(_stream.QueryResult._batch_rows(parent, [field], eager=True)), [(30,), (40,), (50,)])

        offsets = (C.c_int32 * 6)(0, 1, 3, 3, 6, 7)
        data = C.create_string_buffer(b"abcXYZd")
        buffers = (C.c_void_p * 3)(None, C.addressof(offsets), C.addressof(data))
        child.n_buffers, child.buffers = 3, buffers
        text = _stream.SchemaField("x", "u", False, {})
        self.assertEqual(list(_stream.QueryResult._batch_rows(parent, [text], eager=True)), [("",), ("XYZ",), ("d",)])

    def test_nullable_column_batch_preserves_decimal_and_skips_null_bytes(self):
        # Sliced input, one absent entry with invalid UTF-8 and a decimal that
        # exceeds 64 bits in each direction. Precision follows Arrow's schema.
        values = [0, -(10**37 + 10), 0, 10**37 + 20, 0]
        raw = C.create_string_buffer(b"".join(n.to_bytes(16, sys.byteorder, signed=True) for n in values))
        validity = C.c_ubyte(0b11011)
        decimals = (C.c_void_p * 2)(C.addressof(validity), C.addressof(raw))
        offsets = (C.c_int32 * 6)(0, 1, 2, 3, 4, 5)
        data = C.create_string_buffer(b"xa\xffcz")
        strings = (C.c_void_p * 3)(C.addressof(validity), C.addressof(offsets), C.addressof(data))
        text = _ffi.ArrowArray(length=4, offset=1, null_count=1, n_buffers=3, buffers=strings)
        decimal = _ffi.ArrowArray(length=4, offset=1, null_count=1, n_buffers=2, buffers=decimals)
        children = (C.POINTER(_ffi.ArrowArray) * 2)(C.pointer(text), C.pointer(decimal))
        batch = _ffi.ArrowArray(length=4, n_children=2, children=children)
        for scale in (-2, 2):
            fields = [_stream.SchemaField("s", "u", True, {}),
                      _stream.SchemaField("d", f"d:38,{scale}", True, {})]
            with localcontext() as ctx:
                ctx.prec = 2
                rows = list(_stream.QueryResult._batch_rows(batch, fields, eager=True))
            self.assertEqual([s for s, _ in rows], ["a", None, "c", "z"])
            self.assertEqual([d.as_tuple() if d is not None else None for _, d in rows],
                             [Decimal(f"{n}e{-scale}").as_tuple() if i != 2 else None
                              for i, n in enumerate(values[1:], 1)])

    def test_fetchall_types_across_nullable_columns(self):
        columns = [("bigint", "42", int), ("decimal(23,3)", "1.250", Decimal),
                   ("varchar", "'你好'", str), ("date", "'2000-01-02'", date),
                   ("timestamp", "'2000-01-02 03:04:05'", datetime),
                   ("double", "1.5", float), ("boolean", "true", bool)]
        nulls = ", ".join(f"CAST(NULL AS {sql_type})" for sql_type, _, _ in columns)
        values = ", ".join(f"CAST({literal} AS {sql_type})" for sql_type, literal, _ in columns)
        with goose.connect() as db:
            for batches in ((nulls, values, nulls), (nulls, nulls)):
                query = "SELECT * FROM (VALUES " + ", ".join(f"({row})" for row in batches) + ")"
                expected = list(db.sql(query))
                actual = db.sql(query).fetchall()
                self.assertEqual(actual, expected)
                for source, row, reference in zip(batches, actual, expected, strict=True):
                    for (_, _, expected_type), value, old in zip(columns, row, reference, strict=True):
                        self.assertIs(type(value), type(old))
                        self.assertIs(type(value), type(None) if source == nulls else expected_type)

    def test_builtin_sample_load_and_query(self):
        with goose.connect(num_threads=2) as db:
            result = db.sql("CALL load_sample('tpch', sf = 0.01)")
            self.assertEqual(
                [field.name for field in result.schema],
                ["table_name", "rows", "format", "bytes", "status"],
            )
            loaded = result.to_pylist()
            self.assertEqual(len(loaded), 8)
            for row in loaded:
                self.assertEqual(row["format"], "memory")
                self.assertEqual(row["status"], "loaded")
                self.assertGreater(row["bytes"], 0)
            self.assertEqual(
                next(row["rows"] for row in loaded if row["table_name"] == "lineitem"),
                60_000,
            )
            rows = db.sql("CALL sample_query('tpch', 6)").fetchall()
            self.assertEqual(rows, [(Decimal("1036403.0572"),)])
        with goose.connect(read_only=True) as db:
            with self.assertRaisesRegex(goose.GooseError, "(?i)read.only"):
                db.sql("CALL load_sample('tpch', sf = 0.01)")
            self.assertEqual(
                db.sql("SELECT dataset FROM sample_datasets() ORDER BY dataset").fetchall(),
                [("market",), ("telemetry",), ("tpch",)],
            )
            self.assertEqual(
                db.sql("SELECT count(*) FROM sample('tpch', 'lineitem', sf = 0.01)").fetchall(),
                [(60_000,)],
            )

    def test_memory_limit_and_spill_are_database_options(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "input.parquet"
            with goose.connect() as db:
                db.sql(f"COPY (SELECT i FROM generate_series(1,40000) AS s(i)) "
                       f"TO '{path}' WITH (FORMAT PARQUET)").fetchall()
            query = "SELECT MEDIAN(i) FROM read_parquet($path)"
            params = {"path": str(path)}
            with goose.connect(memory_limit_bytes=256 * 1024, num_threads=1) as db:
                with self.assertRaisesRegex(goose.GooseError, "(?i)memory"):
                    db.sql(query, params).fetchall()
            with goose.connect(scratch_dir=root / "scratch", memory_limit_bytes=256 * 1024,
                               num_threads=1) as db:
                self.assertEqual(db.sql(query, params).fetchall(), [(20000.5,)])
                self.assertGreater(db.progress()["spilled_bytes"], 0)

    def test_parameters_and_one_shot_stream(self):
        values = dict(s="O'Brien", n=-123, u=(1 << 64)-1, f=0.25, b=True, z=None, data=b"\x00\xff")
        query = "SELECT " + ", ".join("$" + k for k in values)
        self.assertEqual(goose.sql(query, values).fetchall(), [tuple(values.values())])
        self.assertEqual(goose.sql("SELECT $s", {"s": ""}).fetchall(), [("",)])
        self.assertEqual(goose.sql("SELECT 1; SELECT 2").fetchall(), [(2,)])
        with self.assertRaises(goose.GooseError):
            goose.sql("SELECT $missing")
        with self.assertRaises(OverflowError):
            goose.sql("SELECT $n", {"n": 1 << 64})

    def test_rich_parameters_and_cursor(self):
        stamp = datetime(1970, 1, 1, 1, tzinfo=timezone(timedelta(hours=1)))
        uid = UUID(int=42)
        with goose.connect() as db, db.cursor() as cur:
            cur.execute("SELECT $1 AS x, '$1', /* nested /* $2 */ */ $2, $3, $4, $5",
                        [Decimal("0.0010"), stamp, date(2000, 2, 29), uid, [2, None]])
            self.assertEqual(cur.description[0][0], "x")
            self.assertEqual(cur.fetchone(), (Decimal("0.0010"), "$1", datetime(1970, 1, 1, tzinfo=timezone.utc),
                                              date(2000, 2, 29), str(uid), [2, None]))
            self.assertEqual(cur.fetchall(), [])
            cur.execute("SELECT $2 + $1 AS total", (40, 2))
            self.assertEqual(cur.fetchmany(2), [(42,)])
            with self.assertRaises(goose.dbapi.ProgrammingError):
                cur.execute("SELECT $1", [])
            with self.assertRaises(goose.dbapi.ProgrammingError):
                cur.execute("SELECT ?", [1])

    @unittest.skipIf(pa is None, "optional pyarrow unavailable")
    def test_import_views_nested_and_dictionary_slices(self):
        long = "an out-of-line UTF-8 view é"
        types = [pa.int8(), pa.uint8(), pa.int16(), pa.uint16(), pa.int32(),
                 pa.uint32(), pa.int64(), pa.uint64()]
        with goose.connect() as db:
            for kind in types:
                indices = pa.array([2, 1, None, 0], type=kind).slice(1)
                dictionary = pa.array(["discard", "alpha", None, "gamma"]).slice(1)
                values = pa.DictionaryArray.from_arrays(indices, dictionary)
                db.register("entries", pa.table({"key": values}))
                self.assertEqual(db.sql("SELECT key FROM entries").fetchall(),
                                 [(None,), (None,), ("alpha",)])
            db.register("views", pa.table({
                "s": pa.array(["ignored", "a", long, None], type=pa.string_view()).slice(1),
                "b": pa.array([b"ignored", b"a", long.encode(), None], type=pa.binary_view()).slice(1),
                "t": pa.array([0, -1, 1500, None], type=pa.timestamp("ns", tz="UTC")).slice(1),
            }))
            self.assertEqual(db.sql("SELECT * FROM views").fetchall(),
                             [("a", b"a", datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=timezone.utc)),
                              (long, long.encode(), datetime(1970, 1, 1, 0, 0, 0, 1, tzinfo=timezone.utc)),
                              (None, None, None)])
            nested = pa.array([None, {"rows": [1, None]}, {"rows": []}, None],
                              type=pa.struct([("rows", pa.list_(pa.int64()))])).slice(1)
            db.register("nested", pa.table({"v": nested}))
            self.assertEqual(db.sql("SELECT v FROM nested").fetchall(),
                             [({"rows": [1, None]},), ({"rows": []},), (None,)])

    def test_native_statements_only_discover_frames_for_unbound_tables(self):
        with goose.connect() as db, patch("pygoose._caller_frame", side_effect=AssertionError("unexpected frame discovery")):
            self.assertEqual(db.sql("SELECT 1").fetchall(), [(1,)])
            self.assertEqual(db.sql("SELECT ';'; SELECT 2").fetchall(), [(2,)])
            with self.assertRaises(goose.GooseError):
                db.sql("SELECT (")

    def test_missing_table_regex_accepts_binder_spans_and_suggestions(self):
        for message, expected in (
            ("Table 'frame' not found", "frame"),
            ("Table 'frame' not found at line 1, column 15", "frame"),
            ("Table 'frame' not found. Did you mean 'frames'?", "frame"),
            ("Table 'frame' not found. Did you mean 'frames'? at line 1, column 15", "frame"),
            ("Table 'frame' not found at line 2, column 7\nSELECT * FROM frame", "frame"),
            ("Table 'frame' not found\nSELECT * FROM frame", "frame"),
        ):
            match = goose._MISSING_TABLE_RE.match(message)
            self.assertIsNotNone(match, message)
            self.assertEqual(match.group(1), expected)
        for message in (
            "Table 'frame' not found in catalog",
            "Table 'frame' not found in coordinator catalog",
            "Column 'frame' not found at line 1, column 8",
        ):
            self.assertIsNone(goose._MISSING_TABLE_RE.match(message), message)

    @unittest.skipIf(pa is None, "optional PyArrow fixture unavailable")
    def test_discover_frame_with_binder_span_and_suggestion(self):
        frame = pa.record_batch({"x": [42]})
        with goose.connect() as db:
            db.sql("CREATE TEMP TABLE frames AS SELECT 1 AS x").fetchall()
            # Binder emits "Table 'frame' not found. Did you mean 'frames'? at line 1, column 15".
            self.assertEqual(db.sql("SELECT x FROM frame").fetchall(), [(42,)])
            with self.assertRaisesRegex(
                goose.GooseError,
                r"Table 'framex' not found\. Did you mean 'frames'\? at line 1, column 15",
            ):
                db.sql("SELECT x FROM framex").fetchall()
            with self.assertRaisesRegex(
                goose.GooseError,
                r"^Table 'nope' not found at line 1, column 15$",
            ):
                db.sql("SELECT x FROM nope").fetchall()

    @unittest.skipIf(pa is None or pl is None, "optional dataframe libraries unavailable")
    def test_discover_frames_and_preview_arrow(self):
        pending = pl.LazyFrame({"x": [3, 4]})
        chunks = pa.chunked_array([[5], [8]])
        result = goose.sql("SELECT x AS n FROM pending UNION ALL SELECT value FROM chunks ORDER BY n")
        self.assertIn("showing first 1", result.format_table(1))
        self.assertIn("<td>3</td>", result._repr_html_())
        self.assertEqual(result.to_arrow().column(0).to_pylist(), [3, 4, 5, 8])
        with goose.connect() as db:
            result = db.sql("CREATE TEMP TABLE once AS SELECT 42 AS x; SELECT * FROM chunks, once")
            self.assertEqual(result.to_polars().rows(), [(5, 42), (8, 42)])

    @unittest.skipIf(pa is None, "optional PyArrow fixture unavailable")
    def test_statement_local_frame_ownership(self):
        frame = pa.record_batch({"x": [2]})
        with goose.connect(read_only=True) as db:
            before = db.sql("SHOW TABLES").fetchall()
            self.assertEqual(db.sql("SELECT x FROM frame").to_arrow().column(0).to_pylist(), [2])
            frame = pa.record_batch({"x": [3, 5]})
            self.assertEqual(db.sql("SELECT sum(x) FROM frame").fetchall(), [(8,)])
            job = db.submit("SELECT sum(x) FROM frame")
            frame = pa.record_batch({"x": [999]})
            self.assertEqual(job.result().fetchall(), [(8,)])
            self.assertEqual(db.sql("SHOW TABLES").fetchall(), before)
        with goose.connect() as db:
            for sql in ("DROP TABLE frame", "INSERT INTO frame VALUES (9)", "SELECT * FROM 'frame'"):
                with self.subTest(sql=sql), self.assertRaises(goose.GooseError):
                    db.sql(sql).fetchall()
            db.register("frame", pa.table({"x": [7]}))
            other = pa.table({"v": [1]})
            self.assertEqual(db.sql("SELECT x + v FROM frame, other").fetchall(), [(8,)])

    @unittest.skipIf(pa is None, "optional PyArrow fixture unavailable")
    def test_array_capsule_without_pyarrow_dependency(self):
        class ArrayOnly:
            def __init__(self, array):
                self.capsules = array.__arrow_c_array__()

            def __arrow_c_array__(self):
                return self.capsules

        values = ArrayOnly(pa.array([1, None, 3]).slice(1))
        records = ArrayOnly(pa.record_batch({"s": ["a", "b"]}))
        with patch.dict(sys.modules, {"pyarrow": None}):
            self.assertEqual(goose.sql("SELECT value FROM values").fetchall(), [(None,), (3,)])
            self.assertEqual(goose.sql("SELECT s FROM records").fetchall(), [("a",), ("b",)])

    @unittest.skipIf(pa is None, "optional PyArrow fixture unavailable")
    def test_discovered_stream_stops_at_remaining_session_budget(self):
        schema = pa.schema([("n", pa.int64())])
        def source(rows, pulled):
            def batches():
                for i in range(20):
                    pulled.append(i)
                    yield pa.record_batch([pa.array(range(rows), type=pa.int64())], schema=schema)
            return pa.RecordBatchReader.from_batches(schema, batches())
        with goose.connect(memory_limit_bytes=128 << 10) as db:
            pulled = []
            frames = source(32768, pulled)
            with self.assertRaisesRegex(goose.GooseError, "memory_limit_bytes"):
                db.sql("SELECT sum(n) FROM frames")
            self.assertEqual(len(pulled), 1)
            db.register("resident", pa.table({"n": pa.array(range(8192), type=pa.int64())}))
            pulled.clear()
            frames = source(4096, pulled)
            with self.assertRaisesRegex(goose.GooseError, "memory_limit_bytes"):
                db.sql("SELECT sum(n) FROM frames")
            self.assertEqual(len(pulled), 2)
            frames = pa.table({"n": [4]})
            self.assertEqual(db.sql("SELECT sum(n) FROM frames").fetchall(), [(4,)])

    def test_positional_parameters_and_cursor_lifecycle(self):
        from pygoose._params import prepare, referenced_params
        stmt = r"SELECT E'it\'s $1' AS v, arr[1:stop], $1 AS n"
        self.assertEqual(prepare(stmt, [4]), (stmt.replace("$1 AS n", " $1  AS n"), {"1": 4}))
        wrapped, _ = prepare("SELECT [$v, $v][1:stop]", {"v": date(2025, 1, 1)})
        self.assertEqual(wrapped.count("CAST($v AS DATE)"), 2)
        self.assertIn("[1:stop]", wrapped)
        # Array slice syntax with a matching param name must not be flagged as a colon placeholder.
        self.assertEqual(prepare("SELECT arr[1:stop], $stop", {"stop": 3}), ("SELECT arr[1:stop], $stop", {"stop": 3}))
        with self.assertRaises(ValueError):
            prepare("SELECT ?", [2])
        with self.assertRaises(ValueError):
            prepare("SELECT ? + $1", [2, 3])
        with self.assertRaisesRegex(ValueError, r"use '\$1'"):
            prepare("SELECT :1", [42])
        with self.assertRaisesRegex(ValueError, r"use '\$d'"):
            prepare("SELECT :d", {"d": date(2025, 1, 1)})
        with self.assertRaisesRegex(ValueError, r"use '\$d'"):
            prepare("SELECT :d", {"d": 1})
        with self.assertRaisesRegex(ValueError, r"use '\$d'"):
            referenced_params("SELECT :d", {"d": 1})
        self.assertEqual(goose.sql("SELECT 1+$1 AS result", [2]).fetchall(), [(3,)])
        with goose.connect() as db:
            with db.cursor() as cursor:
                cursor.executemany("SELECT $1 AS n", [(1,), (2,)])
                cursor.execute("SELECT $1 AS n", [3])
                self.assertEqual(cursor.fetchone(), (3,))
            with self.assertRaisesRegex(goose.GooseError, "closed"):
                with cursor:
                    pass

    def test_independent_databases_sessions_workspace_and_cancel(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            spec = root / "Goosefile"
            spec.write_text("[defaults]\ncatalog='sample.tpch'", encoding="utf-8")
            with goose.connect(scratch_dir=root / "a", workspace=spec) as a:
                b = goose.connect(scratch_dir=root / "b")
                with b.fork() as child:
                    b.close()
                    with self.assertRaisesRegex(goose.GooseError, "closed"):
                        b.fork()
                    a.register("private_rows", goose.sql("SELECT 42 AS n"))
                    self.assertEqual(a.sql("SELECT n FROM private_rows").fetchall(), [(42,)])
                    with self.assertRaises(goose.GooseError):
                        child.sql("SELECT * FROM private_rows")
                    with child.fork() as grandchild:
                        self.assertEqual(grandchild.sql("SELECT 1").fetchone(), (1,))
                    result = a.sql("SELECT * FROM lineitem")
                    a.cancel()
                    with self.assertRaises(goose.GooseError):
                        result.fetchall()
                    self.assertEqual(a.progress()["phase"], "cancelled")
                    child.apply_workspace("[defaults]\nread_only = true")
                    with self.assertRaisesRegex(goose.GooseError, "stage_execution_mode"):
                        child.apply_workspace('[defaults]\nstage_execution_mode = "batch"')
                    child.apply_workspace("[defaults]\ncatalog='sample.tpch'")
                    self.assertEqual(child.sql("SELECT count(*) FROM nation").fetchall(), [(25,)])
                    self.assertGreater(child.progress()["rows_scanned"], 0)

    def test_workspace_file_paths_follow_the_config_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = root / "config"
            config.mkdir()
            for parent, count in ((root, 1), (config, 1000)):
                with goose.connect(str(parent / "store")) as db:
                    db.sql(f"CREATE TABLE sequence_ids AS SELECT * FROM range({count})").fetchall()
            (config / "secret file.txt").write_text("test-value", encoding="utf-8")
            workspace = config / "Goosefile"
            workspace.write_text(
                '# unused path "./not-a-mount"\n'
                '[auth.api]\ntype="bearer"\ntoken.file="secret file.txt"\n'
                '[catalogs.db]\nuri="./store"\nread_only=false\n[defaults]\ncatalog="db"\n',
                encoding="utf-8",
            )
            previous = Path.cwd()
            try:
                os.chdir(root)
                with goose.connect(workspace=Path("config") / "Goosefile") as db:
                    self.assertEqual(db.sql("SELECT count(*) FROM sequence_ids").fetchall(), [(1000,)])
            finally:
                os.chdir(previous)

    def test_iceberg_workspace_uses_the_file_directory_on_open_and_apply(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            project = root / "project"
            project.mkdir()
            for parent, value in ((project, 42), (root, 99)):
                warehouse = parent / "warehouse"
                warehouse.mkdir()
                with goose.connect(workspace=f'[catalogs.lake]\ntype="iceberg"\nuri="{warehouse.as_posix()}"\nread_only=false') as db:
                    db.sql("CREATE TABLE lake.sales.trial (id BIGINT)").fetchall()
                    db.sql(f"INSERT INTO lake.sales.trial VALUES ({value})").fetchall()
            file = project / "Goosefile"
            file.write_text('[catalogs.lake]\ntype="iceberg"\nuri="./warehouse"\nread_only=false\n[defaults]\ncatalog="lake.sales"', encoding="utf-8")
            previous = Path.cwd()
            try:
                os.chdir(root)
                with goose.connect(workspace=file) as db, db.session() as session:
                    self.assertEqual(session.sql("SELECT id FROM trial").fetchall(), [(42,)])
                with goose.connect() as db:
                    db.apply_workspace(file)
                    self.assertEqual(db.sql("SELECT id FROM trial").fetchall(), [(42,)])
                with goose.connect(allow_local_paths=False) as db:
                    with self.assertRaises(goose.GooseError):
                        db.apply_workspace(file)
            finally:
                os.chdir(previous)

    def test_local_and_remote_workspace_secret_paths(self):
        from pygoose._remote import workspace_spec
        from pygoose._workspace import embedded_workspace
        import json

        dsl = ('[auth.catalog]\ntype="bearer"\ntoken.file="token"\n'
               '[auth.storage]\ntype="gcs"\ncredential_file="creds.json"\n')
        with tempfile.TemporaryDirectory() as tmp:
            config = Path(tmp).resolve()
            workspace = config / "Goosefile"
            workspace.write_text(dsl, encoding="utf-8")
            self.assertEqual(json.loads(embedded_workspace(workspace)), {"dsl": dsl, "base_dir": str(config)})
            self.assertEqual(embedded_workspace(dsl), dsl)
            self.assertEqual(json.loads(embedded_workspace({"defaults": {"catalog": "sample.tpch"}})),
                             {"defaults": {"catalog": "sample.tpch"}})
            self.assertEqual(workspace_spec(workspace), workspace_spec(dsl))

    def test_workspace_file_duplicates_are_not_interactive_edits(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "Goosefile"
            for statement in ("[defaults]\ncatalog='sample.tpch'", "[defaults]\nread_only = true"):
                repeated = f"{statement}\n{statement}"
                path.write_text(repeated, encoding="utf-8")
                with goose.connect() as local, goose.connect("http://localhost") as remote:
                    for db, error in ((local, goose.GooseError), (remote, ValueError)):
                        with self.assertRaises(error):
                            db.apply_workspace(path)
                        with self.assertRaises(error):
                            db.apply_workspace(repeated)

    def test_parameter_edges_and_workspace_paths(self):
        values = [False, -(1 << 63), (1 << 63)-1, "你好", b"", bytearray(b"hi"), memoryview(b"hi")]
        for value in values:
            with self.subTest(value=value):
                actual = goose.sql("SELECT $v", {"v": value}).fetchall()[0][0]
                self.assertEqual(actual, value)
        for value in [float("inf"), float("-inf"), float("nan")]:
            with self.subTest(value=value), self.assertRaisesRegex(ValueError, "Non-finite numeric parameter"):
                goose.sql("SELECT $v", {"v": value})
        self.assertEqual(goose.sql("SELECT 42", {}).fetchall(), [(42,)])
        with self.assertRaises(TypeError):
            goose.sql("SELECT $x", {"x": object()})
        with self.assertRaises(ValueError):
            goose.connect(num_threads=False)
        with tempfile.TemporaryDirectory() as tmp, goose.connect(allow_local_paths=False) as db:
            path = Path(tmp) / "Goosefile"
            with self.assertRaises(FileNotFoundError):
                db.apply_workspace(str(path))
            with self.assertRaises(IsADirectoryError):
                db.apply_workspace(tmp)
            path.write_text("[defaults]\ncatalog='sample.tpch'")
            db.apply_workspace(path)
            self.assertEqual(db.sql("SELECT count(*) FROM nation").fetchall(), [(25,)])
            with self.assertRaises(goose.GooseError):
                db.sql("SELECT * FROM read_csv($p)", {"p": str(path)})
        with goose.connect(read_only=True) as db, db.session(read_only=False) as session:
            with self.assertRaises(TypeError):
                goose.Session(session)
            with self.assertRaises(goose.GooseError):
                session.sql("CREATE TEMP TABLE t AS SELECT 42")

    def test_concurrent_session_cancel_and_close(self):
        query = "SELECT value FROM generate_series(1, 100000) t(value)"

        def pause():
            ready.set()
            self.assertTrue(resume.wait(8))

        # Stop just before the query relinquishes its native session borrow.
        # close() waits for that borrow, so release it on native cancellation.
        def handoff(stream):
            result = result_type(stream)
            pause()
            return result

        def cancel_and_resume(handle):
            status = cancel(handle)
            resume.set()
            return status

        def consume():
            if stage == "borrowed":
                with patch.object(goose, "QueryResult", side_effect=handoff):
                    result = session.sql(query)
            else:
                result = session.sql(query)
                if stage == "reading":
                    self.assertEqual(len(result.fetchmany(1)), 1)
                pause()
            return result.fetchall()

        result_type = goose.QueryResult
        with goose.connect(num_threads=2) as db, ThreadPoolExecutor(1) as pool:
            for action in ("cancel", "close"):
                for stage in ("borrowed", "returned", "reading"):
                    with self.subTest(action=action, stage=stage), db.session() as session:
                        ready, resume = Event(), Event()
                        if stage == "borrowed":
                            cancel = session._cancel_native
                            session._cancel_native = cancel_and_resume
                        submitted = pool.submit(consume)
                        try:
                            self.assertTrue(ready.wait(8))
                            self.assertEqual(session.progress()["phase"], "running")
                            getattr(session, action)()
                        finally:
                            resume.set()
                        with self.assertRaisesRegex(goose.GooseError, "(?i)cancel"):
                            submitted.result(8)
                        if action == "cancel":
                            self.assertEqual(session.sql("SELECT 42").fetchall(), [(42,)])
                        else:
                            session.close()
                            with self.assertRaisesRegex(goose.GooseError, "closed"):
                                session.sql("SELECT 42")

    def test_detached_results_keep_their_own_streams(self):
        with goose.connect() as db:
            with db.session() as session:
                previous = session.sql("SELECT 1")
                current = session.sql("SELECT 2")
            self.assertEqual(previous.fetchall(), [(1,)])
            with self.assertRaisesRegex(goose.GooseError, "(?i)cancel"):
                current.fetchall()
            temporary = db.session().sql("SELECT 3")
        gc.collect()
        self.assertEqual(temporary.fetchall(), [(3,)])
        self.assertEqual(goose.sql("SELECT 4").fetchall(), [(4,)])

    def test_trusted_tenant_options(self):
        with goose.connect(tenant_id="ops/acme") as s:
            self.assertEqual(s.tenant_id, "ops/acme")
            self.assertIn("tenant_id='ops/acme'", repr(s))
            self.assertEqual(s.sql("SELECT 42").fetchall(), [(42,)])
            with self.assertRaisesRegex(goose.GooseError, "in a workspace"):
                s.sql("SET goose.tenant_id = 'other'")
        with goose.connect() as s:
            self.assertEqual(s.tenant_id, "default")
        for tenant in [b"bytes", "", "a\x00b", "a b", "界", "x" * 129]:
            with self.assertRaises(ValueError):
                goose.connect(tenant_id=tenant)

    def test_options_errors_and_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp)
            with goose.connect(read_only=True, memory_limit_bytes=1024 * 1024, num_threads=2,
                               scratch_dir=scratch) as sandbox:
                self.assertIn("read_only=True", repr(sandbox))
                self.assertIn("memory_limit_bytes=1048576", repr(sandbox))
                self.assertIn("num_threads=2", repr(sandbox))
                self.assertIn(str(scratch), repr(sandbox))
                with self.assertRaisesRegex(goose.GooseError, "(?i)read.only"):
                    sandbox.sql("CREATE TABLE blocked AS SELECT 1 AS n")
                sandbox.register("host_rows", sandbox.sql("SELECT 1 AS n"))
                self.assertEqual(sandbox.sql("SELECT n FROM host_rows").fetchall(), [(1,)])
                cache = scratch / "cache"
                self.assertFalse(cache.exists() and any(cache.iterdir()))
            sandbox.close()
            with self.assertRaisesRegex(goose.GooseError, "closed"):
                sandbox.sql("SELECT 1")
        with goose.connect(memory_limit_bytes=1024) as sandbox:
            with self.assertRaisesRegex(goose.GooseError, "(?i)memory"):
                sandbox.sql(
                    "SELECT REPEAT('x', 8192) AS x FROM generate_series(1, 32) ORDER BY x"
                ).fetchall()
        with self.assertRaises(ValueError):
            goose.connect(num_threads=-1)
        with self.assertRaises(ValueError):
            goose.connect(memory_limit_bytes=1 << 64)

    @unittest.skipUnless(pa is not None, "PyArrow is optional")
    def test_pyarrow_interop_in_both_directions(self):
        with goose.connect(read_only=True) as sandbox:
            table = pa.table({
                "s8": pa.array([-128, None, 127], type=pa.int8()),
                "s16": pa.array([-32768, 0, 32767], type=pa.int16()),
                "u8": pa.array([255, 0, None], type=pa.uint8()),
                "u16": pa.array([65535, 1, 0], type=pa.uint16()),
                "u32": pa.array([4294967295, 0, 1], type=pa.uint32()),
                "u64": pa.array([18446744073709551615, 0, 7], type=pa.uint64()),
                "raw": pa.array([b"\xff", None, b""], type=pa.binary()),
                "fixed": pa.array([Decimal("1.25"), None, Decimal("-99.00")], type=pa.decimal128(8, 2)),
            })
            sandbox.register("items", table.to_reader())
            result = sandbox.sql("SELECT * FROM items ORDER BY u64")
            self.assertIn("fixed: decimal(8,2)", repr(result))
            self.assertEqual(pa.RecordBatchReader.from_stream(result).read_all(), table.sort_by("u64"))
            with self.assertRaisesRegex(goose.GooseError, "already consumed"):
                result.fetchall()

    @unittest.skipUnless(pl is not None, "Polars is optional")
    def test_polars_interop_in_both_directions(self):
        with goose.connect(read_only=True) as sandbox:
            data = pl.DataFrame({"k": [3, 1, 2], "v": [10, 20, None]})
            sandbox.register("metrics", data)
            result = sandbox.sql("SELECT k, v * 2 AS doubled FROM metrics ORDER BY k")
            self.assertIn("unconsumed", repr(result))
            actual = pl.DataFrame(result)
            self.assertEqual(actual.to_dict(as_series=False), {"k": [1, 2, 3], "doubled": [40, None, 20]})

    def test_array_reader_schema_children_move_independently(self):
        from struct import pack
        from pygoose import _frames, _ipc

        before = set(_frames._borrowed)
        metadata = pack("=ii1si3s", 1, 1, b"k", 3, b"a\0b")
        source = _ipc._schema([(b"code", "i", 2, metadata)])
        dictionary = _ipc._export(_ffi.ArrowSchema(format=b"u"), [])
        source.children[0].contents.dictionary = C.pointer(dictionary)
        array = _ipc._export(_ffi.ArrowArray(), [])
        for node in (source, dictionary, array):
            self.addCleanup(node.release, C.byref(node))

        class Producer:
            def __arrow_c_array__(self):
                return (_stream._capsule_new(C.addressof(source), b"arrow_schema", None),
                        _stream._capsule_new(C.addressof(array), b"arrow_array", None))

        reader = _frames.ArrayReader(Producer())
        first, second = _ffi.ArrowSchema(), _ffi.ArrowSchema()
        reader.get_schema(C.byref(first))
        child = first.children[0].contents
        moved = _ffi.ArrowSchema.from_buffer_copy(child)
        child.release = type(child.release)()
        first.release(C.byref(first))
        original = source.children[0].contents
        for field in ("format", "name", "metadata", "dictionary"):
            offset = getattr(_ffi.ArrowSchema, field).offset
            self.assertNotEqual(C.c_void_p.from_buffer(moved, offset).value,
                                C.c_void_p.from_buffer(original, offset).value)
        self.assertEqual((moved.format, moved.name, moved.flags), (b"i", b"code", 2))
        self.assertEqual(C.string_at(moved.metadata, len(metadata)), metadata)
        self.assertEqual(moved.dictionary.contents.format, b"u")
        moved.release(C.byref(moved))
        reader.get_schema(C.byref(second))
        reader.close()
        self.assertTrue(second.children[0].contents.release)
        self.assertTrue(second.children[0].contents.dictionary.contents.release)
        second.release(C.byref(second))
        self.assertTrue(source.children[0].contents.release)
        self.assertTrue(dictionary.release)
        self.assertEqual(set(_frames._borrowed), before)

    def test_fetchmany_invalid_size_keeps_stream_ownership(self):
        from pygoose import _ipc

        reader = _ipc.Reader.__new__(_ipc.Reader)
        reader.source, reader.fields = None, []
        result = reader.result()
        for size, error in ((-1, ValueError), (1.5, TypeError), (sys.maxsize + 1, ValueError)):
            with self.assertRaises(error):
                result.fetchmany(size)
            self.assertIsNotNone(result._stream)
        del result
        gc.collect()
        self.assertNotIn(id(reader), _ipc._owners)

    def test_register_callback_can_query_and_close_session(self):
        from concurrent.futures import Future
        from threading import Thread
        from pygoose import _ipc

        done = Future()

        def register():
            try:
                with goose.connect() as db:
                    class Reader(_ipc.Reader):
                        def __init__(self):
                            self.source, self.fields = None, []

                        def next_batch(self, out):
                            self.rows = db.sql("SELECT 42").fetchall()
                            db.close()

                    reader = Reader()
                    db.register("incoming", reader.result())
                    self.assertIsNone(db._db)
                    done.set_result(reader.rows)
            except BaseException as exc:
                done.set_exception(exc)

        Thread(target=register, daemon=True).start()
        self.assertEqual(done.result(timeout=10), [(42,)])

    def test_arrow_stream_and_reader_lifecycle_and_callback_errors(self):
        from collections import deque
        import errno
        from pygoose import _frames, _ipc

        capsule_new = _stream._capsule_new

        def make_array_owner():
            released = {"schema": 0, "array": 0}
            schema = _ffi.ArrowSchema(format=b"l", name=b"v")
            bufs = (C.c_void_p * 2)(None, None)
            array = _ffi.ArrowArray(length=0, null_count=0, offset=0, n_buffers=2, buffers=bufs)

            @_ipc._callback(_ffi.ArrowSchema, "release")
            def release_schema(ptr):
                ptr.contents.release = _ipc._callback(_ffi.ArrowSchema, "release")()
                released["schema"] += 1

            @_ipc._callback(_ffi.ArrowArray, "release")
            def release_array(ptr):
                ptr.contents.release = _ipc._callback(_ffi.ArrowArray, "release")()
                released["array"] += 1

            schema.release = release_schema
            array.release = release_array

            @C.CFUNCTYPE(None, C.c_void_p)
            def schema_destructor(cap, s=schema, byref=C.byref):
                if s.release:
                    s.release(byref(s))

            @C.CFUNCTYPE(None, C.c_void_p)
            def array_destructor(cap, a=array, byref=C.byref):
                if a.release:
                    a.release(byref(a))

            keep = (schema, array, bufs, release_schema, release_array, schema_destructor, array_destructor)
            schema_cap = capsule_new(C.addressof(schema), b"arrow_schema", schema_destructor)
            array_cap = capsule_new(C.addressof(array), b"arrow_array", array_destructor)

            class Obj:
                def __arrow_c_array__(self):
                    return schema_cap, array_cap

            return Obj(), keep, released

        # 1. Closed ArrayReader rejects get_schema and next_batch cleanly without UAF.
        obj, keep, released = make_array_owner()
        reader = _frames.ArrayReader(obj)
        del obj
        reader.close()
        gc.collect()
        self.assertEqual(released, {"schema": 1, "array": 1})
        self.assertIsNone(reader.schema_ptr)
        self.assertIsNone(reader.array_ptr)
        self.assertTrue(reader.sent)
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            reader.get_schema(C.byref(_ffi.ArrowSchema()))
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            reader.next_batch(C.byref(_ffi.ArrowArray()))

        # Normal ArrayReader stream lifecycle, then callback after release returns non-zero EINVAL.
        obj2, keep2, released2 = make_array_owner()
        stream = _frames.ArrayReader(obj2).stream()
        del obj2
        out_schema = _ffi.ArrowSchema()
        self.assertEqual(stream.get_schema(C.byref(stream), C.byref(out_schema)), 0)
        self.assertTrue(bool(out_schema.release))
        out_schema.release(C.byref(out_schema))
        out_batch = _ffi.ArrowArray()
        self.assertEqual(stream.get_next(C.byref(stream), C.byref(out_batch)), 0)
        self.assertTrue(bool(out_batch.release))
        out_batch.release(C.byref(out_batch))
        eof_batch = _ffi.ArrowArray()
        self.assertEqual(stream.get_next(C.byref(stream), C.byref(eof_batch)), 0)
        self.assertFalse(bool(eof_batch.release))
        stream.release(C.byref(stream))
        gc.collect()
        self.assertEqual(released2, {"schema": 1, "array": 1})

        # Calling stream callbacks after release (missing from _owners) must not escape KeyError or return 0.
        stale_schema = _ffi.ArrowSchema(format=b"l")
        stale_batch = _ffi.ArrowArray(length=7)
        self.assertEqual(_ipc._get_schema(C.byref(stream), C.byref(stale_schema)), errno.EINVAL)
        self.assertIsNone(stale_schema.format)
        self.assertFalse(bool(stale_schema.release))
        self.assertEqual(_ipc._get_next(C.byref(stream), C.byref(stale_batch)), errno.EINVAL)
        self.assertEqual(stale_batch.length, 0)
        self.assertFalse(bool(stale_batch.release))
        self.assertIsNone(_ipc._last_error(C.byref(stream)))
        self.assertIsNone(stream.get_last_error(C.byref(stream)))

        # 2. PrefixedReader handles NULL batch.release in close() and rejects closed/released source.
        calls = {"schema": 0, "next": 0, "release": 0, "batch_release": 0}

        @_ipc._callback(_ffi.ArrowArrayStream, "get_schema")
        def src_schema(ptr, out):
            calls["schema"] += 1
            return 0

        @_ipc._callback(_ffi.ArrowArrayStream, "get_next")
        def src_next(ptr, out):
            calls["next"] += 1
            return 0

        @_ipc._callback(_ffi.ArrowArrayStream, "release")
        def src_release(ptr):
            calls["release"] += 1
            ptr.contents.release = _ipc._callback(_ffi.ArrowArrayStream, "release")()

        @_ipc._callback(_ffi.ArrowArray, "release")
        def batch_rel(ptr):
            calls["batch_release"] += 1
            ptr.contents.release = _ipc._callback(_ffi.ArrowArray, "release")()

        src_stream = _ffi.ArrowArrayStream(get_schema=src_schema, get_next=src_next, release=src_release)
        live_batch = _ffi.ArrowArray(length=1, release=batch_rel)
        empty_batch = _ffi.ArrowArray(length=0)  # release is NULL
        prefixed = _ipc.PrefixedReader(src_stream, deque([empty_batch, live_batch]))
        prefixed.close()
        prefixed.close()
        self.assertEqual(calls["batch_release"], 1)
        self.assertEqual(calls["release"], 1)
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            prefixed.get_schema(C.byref(_ffi.ArrowSchema()))
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            prefixed.next_batch(C.byref(_ffi.ArrowArray()))
        self.assertEqual((calls["schema"], calls["next"]), (0, 0))

        # 3. TableBinding.__init__ handles a stream whose release callback clears itself before finally.
        @_ipc._callback(_ffi.ArrowSchema, "release")
        def tb_schema_release(ptr):
            ptr.contents.release = _ipc._callback(_ffi.ArrowSchema, "release")()

        @_ipc._callback(_ffi.ArrowArrayStream, "get_schema")
        def tb_get_schema(ptr, out):
            out.contents.format = b"+s"
            out.contents.release = tb_schema_release
            return 0

        @_ipc._callback(_ffi.ArrowArrayStream, "get_next")
        def tb_get_next_self_release(ptr, out):
            ptr.contents.release = _ipc._callback(_ffi.ArrowArrayStream, "release")()
            return 0

        @_ipc._callback(_ffi.ArrowArrayStream, "release")
        def tb_noop_release(ptr):
            ptr.contents.release = _ipc._callback(_ffi.ArrowArrayStream, "release")()

        self_releasing = _ffi.ArrowArrayStream(
            get_schema=tb_get_schema,
            get_next=tb_get_next_self_release,
            release=tb_noop_release,
        )
        tb_cap = capsule_new(C.addressof(self_releasing), b"arrow_array_stream", None)

        class SelfReleasingProducer:
            def __arrow_c_stream__(self):
                return tb_cap

        binding = _frames.TableBinding(SelfReleasingProducer(), remaining=None)
        binding.close()
        self.assertEqual(binding.batches, [])

        # 4. BaseException (KeyboardInterrupt / SystemExit) in _get_schema and _get_next must zero out and return non-zero.
        class FailingReader(_ipc.Reader):
            def __init__(self, exc):
                self.exc = exc
                self.interrupted = False
                self.closed = False
                self.message = C.create_string_buffer(b"initial")

            def get_schema(self, out):
                out.contents.format = b"+s"
                raise self.exc

            def next_batch(self, out):
                out.contents.length = 42
                raise self.exc

            def interrupt(self):
                self.interrupted = True

            def close(self):
                self.closed = True

        for exc, expect_interrupt in ((KeyboardInterrupt("ctrl-c"), True), (SystemExit(2), False)):
            failing = FailingReader(exc)
            f_stream = failing.stream()
            out_s = _ffi.ArrowSchema(format=b"i")
            rc_s = f_stream.get_schema(C.byref(f_stream), C.byref(out_s))
            self.assertEqual(rc_s, errno.EIO)
            self.assertIsNone(out_s.format)
            self.assertFalse(bool(out_s.release))
            self.assertEqual(failing.interrupted, expect_interrupt)
            self.assertTrue(failing.closed)

            out_a = _ffi.ArrowArray(length=99)
            rc_a = f_stream.get_next(C.byref(f_stream), C.byref(out_a))
            self.assertEqual(rc_a, errno.EIO)
            self.assertEqual(out_a.length, 0)
            self.assertFalse(bool(out_a.release))
            f_stream.release(C.byref(f_stream))

        del keep, keep2
