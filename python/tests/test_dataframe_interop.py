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

"""Contract tests for QueryResult & Relation PyArrow, Polars, and Pandas interop."""

from __future__ import annotations

import os
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pygoose as goose
from pygoose import QueryResult, Relation

try:
    import pyarrow as pa
except ImportError:
    pa = None

try:
    import polars as pl
except ImportError:
    pl = None

try:
    import pandas as pd
except ImportError:
    pd = None


class _FakeArrowType:
    def __init__(self, *, is_int: bool = False, unsigned: bool = False, bit_width: int = 64):
        self.is_int = is_int
        self.unsigned = unsigned
        self.bit_width = bit_width

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _FakeArrowType):
            return NotImplemented
        return (self.is_int, self.unsigned, self.bit_width) == (
            other.is_int,
            other.unsigned,
            other.bit_width,
        )

    def __hash__(self) -> int:
        return hash((self.is_int, self.unsigned, self.bit_width))


class _FakeArrowColumn:
    def __init__(self, col_type: _FakeArrowType, null_count: int):
        self.type = col_type
        self.null_count = null_count


class _FakeArrowTable:
    def __init__(self, columns=()):
        self.columns = list(columns)
        self.to_pandas_calls: list[dict] = []

    def to_pandas(self, **kwargs):
        self.to_pandas_calls.append(kwargs)
        return _FakePandasFrame(kwargs)


class _FakePandasSeries:
    def __init__(self, dtype=None):
        self.converted_dtype = None

    def to_numpy(self, *, dtype):
        self.converted_dtype = dtype
        return ("numpy", dtype)


class _FakeILoc:
    def __init__(self, series_by_col):
        self._series_by_col = series_by_col

    def __getitem__(self, key):
        _, col_idx = key
        return self._series_by_col[col_idx]


class _FakePandasFrame:
    def __init__(self, kwargs):
        self.kwargs = kwargs
        self.series_by_col = {0: _FakePandasSeries(), 1: _FakePandasSeries()}
        self.iloc = _FakeILoc(self.series_by_col)
        self.isetitem_calls: list[tuple[int, object]] = []

    def isetitem(self, idx: int, value: object) -> None:
        self.isetitem_calls.append((idx, value))


class _FakePandasDtype:
    def __init__(self, name: str):
        self.name = name
        self.numpy_dtype = f"np_{name.lower()}"


def _make_fake_pyarrow(table: _FakeArrowTable):
    mod = types.ModuleType("pyarrow")
    seen_sources: list[object] = []

    class _RecordBatchReader:
        @staticmethod
        def from_stream(source):
            seen_sources.append(source)
            reader = MagicMock()
            reader.read_all.return_value = table
            return reader

    types_ns = types.SimpleNamespace(
        is_integer=lambda t: t.is_int,
        is_unsigned_integer=lambda t: t.unsigned,
    )
    mod.RecordBatchReader = _RecordBatchReader
    mod.types = types_ns
    mod._seen_sources = seen_sources
    return mod


def _make_fake_polars(*, return_series: bool = False):
    mod = types.ModuleType("polars")
    seen_sources: list[object] = []

    class _FakeSeries:
        def __init__(self, source):
            self.source = source
            self.struct = types.SimpleNamespace(unnest=lambda: ("unnested", source))

    def from_arrow(source):
        seen_sources.append(source)
        if return_series:
            return _FakeSeries(source)
        return ("polars_frame", source)

    mod.Series = _FakeSeries
    mod.from_arrow = from_arrow
    mod._seen_sources = seen_sources
    return mod


def _make_fake_pandas():
    mod = types.ModuleType("pandas")
    mod.api = types.SimpleNamespace(
        types=types.SimpleNamespace(pandas_dtype=lambda name: _FakePandasDtype(name))
    )
    return mod


class _MockSession:
    def __init__(self, result):
        self.calls: list[tuple[str, object, object]] = []
        self._result = result

    def sql(self, sql, params=None, *, timeout=None):
        self.calls.append((sql, params, timeout))
        return self._result


class _StubResult(QueryResult):
    """Lightweight QueryResult subclass for pure-Python contract tests without native FFI."""

    def __init__(self):
        # Skip native stream ownership; tests exercise Python-layer interop & error paths.
        self._stream = None
        self._schema = None
        self._prefix = []
        self._prefix_rows = 0
        self._preview_error = None
        self._eof = False
        self._cursor = None
        self.capsule_requests: list[object] = []

    def __del__(self):
        pass

    def __arrow_c_stream__(self, requested_schema=None):
        if requested_schema is not None:
            raise NotImplementedError("Request a schema with SQL casts before exporting the result")
        self.capsule_requests.append(requested_schema)
        return ("capsule", id(self))


class DataFrameInteropContractTest(unittest.TestCase):
    def test_missing_dependency_hints_on_query_result_and_relation(self):
        res = _StubResult()
        sess = _MockSession(res)
        rel = Relation._from_table(sess, "events")

        # 1. Missing pyarrow -> actionable pip install pyarrow hint; Relation does not execute.
        with patch.dict(sys.modules, {"pyarrow": None}):
            with self.assertRaisesRegex(ImportError, r"pip install pyarrow"):
                res.to_arrow()
            with self.assertRaisesRegex(ImportError, r"pip install pyarrow"):
                rel.to_arrow()
            self.assertEqual(sess.calls, [])

        # 2. Missing polars -> actionable pip install polars hint; Relation does not execute.
        with patch.dict(sys.modules, {"polars": None}):
            for call in (res.pl, res.to_polars, rel.pl, rel.to_polars):
                with self.assertRaisesRegex(ImportError, r"pip install polars"):
                    call()
            self.assertEqual(sess.calls, [])

        # 3. Missing pandas only -> actionable pip install pandas hint.
        fake_pa = _make_fake_pyarrow(_FakeArrowTable())
        with patch.dict(sys.modules, {"pandas": None, "pyarrow": fake_pa}):
            for call in (res.df, res.to_pandas, rel.df, rel.to_pandas):
                with self.assertRaisesRegex(ImportError, r"pip install pandas"):
                    call()
            self.assertEqual(sess.calls, [])

        # 4. Missing pyarrow only (pandas present) -> actionable pip install pyarrow hint.
        fake_pd = _make_fake_pandas()
        with patch.dict(sys.modules, {"pandas": fake_pd, "pyarrow": None}):
            for call in (res.df, res.to_pandas, rel.df, rel.to_pandas):
                with self.assertRaisesRegex(ImportError, r"pip install pyarrow"):
                    call()
            self.assertEqual(sess.calls, [])

        # 5. Missing both pandas and pyarrow -> actionable hint naming both packages.
        with patch.dict(sys.modules, {"pandas": None, "pyarrow": None}):
            for call in (res.df, res.to_pandas, rel.df, rel.to_pandas):
                with self.assertRaisesRegex(ImportError, r"pip install pandas pyarrow"):
                    call()
            self.assertEqual(sess.calls, [])

    def test_to_arrow_pl_df_and_arrow_c_stream_delegation_with_mocks(self):
        table = _FakeArrowTable(
            columns=[
                _FakeArrowColumn(_FakeArrowType(is_int=True, unsigned=False, bit_width=64), null_count=1),
                _FakeArrowColumn(_FakeArrowType(is_int=True, unsigned=False, bit_width=64), null_count=0),
            ]
        )
        fake_pa = _make_fake_pyarrow(table)
        fake_pd = _make_fake_pandas()
        fake_pl_df = _make_fake_polars(return_series=False)
        fake_pl_series = _make_fake_polars(return_series=True)

        res = _StubResult()
        sess = _MockSession(res)
        rel = Relation._from_table(sess, "metrics")

        # __arrow_c_stream__ rejects requested_schema before Relation executes.
        with self.assertRaises(NotImplementedError):
            rel.__arrow_c_stream__(requested_schema=object())
        self.assertEqual(sess.calls, [])
        self.assertEqual(rel.__arrow_c_stream__(), ("capsule", id(res)))
        self.assertEqual(len(sess.calls), 1)
        self.assertEqual(res.capsule_requests, [None])

        # to_arrow delegates through pa.RecordBatchReader.from_stream(res) and forwards timeout.
        with patch.dict(sys.modules, {"pyarrow": fake_pa}):
            self.assertIs(res.to_arrow(), table)
            self.assertIs(rel.to_arrow(timeout=3.5), table)
            self.assertEqual(fake_pa._seen_sources, [res, res])
            self.assertEqual(sess.calls[-1][2], 3.5)

        # pl() & to_polars() work WITHOUT pyarrow installed (pure Arrow PyCapsule path).
        with patch.dict(sys.modules, {"polars": fake_pl_df, "pyarrow": None}):
            self.assertEqual(res.pl(), ("polars_frame", res))
            self.assertEqual(res.to_polars(), ("polars_frame", res))
            self.assertEqual(rel.pl(timeout=1.5), ("polars_frame", res))
            self.assertEqual(rel.to_polars(timeout=2.0), ("polars_frame", res))
            self.assertEqual(fake_pl_df._seen_sources, [res, res, res, res])
            self.assertEqual(sess.calls[-2][2], 1.5)
            self.assertEqual(sess.calls[-1][2], 2.0)

        # Polars Series struct unnest compatibility path.
        with patch.dict(sys.modules, {"polars": fake_pl_series, "pyarrow": None}):
            self.assertEqual(res.pl(), ("unnested", res))
            self.assertEqual(rel.pl(), ("unnested", res))

        # df() & to_pandas() preserve nullable integer dtypes and forward kwargs/timeout.
        with patch.dict(sys.modules, {"pandas": fake_pd, "pyarrow": fake_pa}):
            frame = res.df()
            self.assertIn("types_mapper", frame.kwargs)
            self.assertEqual(frame.isetitem_calls, [(1, ("numpy", "np_int64"))])

            custom_mapper = object()
            frame_custom = rel.df(timeout=4.0, types_mapper=custom_mapper, split_blocks=True)
            self.assertEqual(
                frame_custom.kwargs,
                {"types_mapper": custom_mapper, "split_blocks": True},
            )
            self.assertEqual(sess.calls[-1][2], 4.0)

            frame_legacy = rel.to_pandas(timeout=5.0, split_blocks=False)
            self.assertEqual(frame_legacy.kwargs["split_blocks"], False)
            self.assertEqual(sess.calls[-1][2], 5.0)


@unittest.skipIf(goose._ffi.find_library_path() is None, "Native library not built")
class DataFrameInteropNativeTest(unittest.TestCase):
    def test_failed_optional_import_leaves_query_result_unconsumed(self):
        with goose.connect() as db:
            res = db.sql("SELECT 1 AS id, 'alice' AS name")
            with patch.dict(sys.modules, {"pyarrow": None, "polars": None, "pandas": None}):
                with self.assertRaisesRegex(ImportError, r"pip install pyarrow"):
                    res.to_arrow()
                with self.assertRaisesRegex(ImportError, r"pip install polars"):
                    res.pl()
                with self.assertRaisesRegex(ImportError, r"pip install pandas pyarrow"):
                    res.df()
            # The stream must still be readable after ImportError.
            self.assertEqual(res.fetchall(), [(1, "alice")])

    def test_real_arrow_c_stream_and_installed_dataframe_exports(self):
        with goose.connect() as db:
            rel = db.table("sample.tpch.region").select("r_regionkey", "r_name").order_by("r_regionkey")
            expected = rel.to_pydict()

            # Zero-copy PyCapsule export works on both QueryResult and Relation without third-party libs.
            db.register("regions_from_result", db.sql("SELECT r_regionkey, r_name FROM sample.tpch.region"))
            db.register("regions_from_rel", rel)
            self.assertEqual(
                db.sql("SELECT r_regionkey, r_name FROM regions_from_result ORDER BY r_regionkey").to_pydict(),
                expected,
            )
            self.assertEqual(
                db.table("regions_from_rel").order_by("r_regionkey").to_pydict(),
                expected,
            )

            if pa is not None:
                self.assertEqual(
                    db.sql("SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY r_regionkey")
                    .to_arrow()
                    .to_pydict(),
                    expected,
                )
                self.assertEqual(rel.to_arrow().to_pydict(), expected)

            if pl is not None:
                self.assertEqual(
                    db.sql("SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY r_regionkey")
                    .pl()
                    .to_dict(as_series=False),
                    expected,
                )
                self.assertEqual(rel.pl().to_dict(as_series=False), expected)

            if pd is not None and pa is not None:
                df_res = db.sql(
                    "SELECT r_regionkey, r_name FROM sample.tpch.region ORDER BY r_regionkey"
                ).df()
                df_rel = rel.df()
                self.assertEqual(list(df_res["r_name"]), expected["r_name"])
                self.assertEqual(list(df_rel["r_name"]), expected["r_name"])


if __name__ == "__main__":
    unittest.main()
