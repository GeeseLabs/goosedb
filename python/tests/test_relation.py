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

"""Comprehensive tests for the pure-Python lazy pygoose.Relation query builder."""

from __future__ import annotations

import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pygoose as goose
from pygoose import Relation, dbapi
from pygoose._remote import RemoteSession
from pygoose.compute import FlockSession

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


class _MockSession:
    """Minimal recording session to test SQL compilation and session delegation offline."""

    def __init__(self, result=None):
        self.calls: list[tuple[str, object, object]] = []
        self._result = result if result is not None else MagicMock()

    def sql(self, sql, params=None, *, timeout=None):
        self.calls.append((sql, params, timeout))
        return self._result


class RelationSqlCompilationTest(unittest.TestCase):
    def test_constructors_and_safe_quoting(self):
        sess = _MockSession()
        self.assertEqual(Relation._from_table(sess, "orders").sql(), 'SELECT * FROM "orders"')
        self.assertEqual(
            Relation._from_table(sess, "lake.default.orders").sql(),
            'SELECT * FROM "lake"."default"."orders"',
        )
        self.assertEqual(
            Relation._from_table(sess, '"weird.cat"."my""table"').sql(),
            'SELECT * FROM "weird.cat"."my""table"',
        )
        # Injection attempt becomes a single safely quoted identifier.
        self.assertEqual(
            Relation._from_table(sess, "orders; DROP TABLE users").sql(),
            'SELECT * FROM "orders; DROP TABLE users"',
        )

        # Unified read() quoting, format inference (including compression & URI query/fragment),
        # explicit format overrides, Path objects, and options.
        self.assertEqual(
            goose.read(Path("it's/data.parquet"), filename=True).sql(),
            "SELECT * FROM read_parquet('it''s/data.parquet', filename = TRUE)",
        )
        self.assertEqual(
            goose.read(
                "metrics.csv",
                delimiter=";",
                header=False,
                nullstr=["", "NA"],
                columns={"id": "BIGINT", "name": "VARCHAR"},
            ).sql(),
            "SELECT * FROM read_csv('metrics.csv', delimiter = ';', header = FALSE, "
            "nullstr = ['', 'NA'], columns = {'id': 'BIGINT', 'name': 'VARCHAR'})",
        )
        self.assertEqual(
            goose.read("notes.tsv", header=True).sql(),
            "SELECT * FROM read_tsv('notes.tsv', header = TRUE)",
        )
        self.assertEqual(
            goose.read("events.jsonl", ignore_errors=True).sql(),
            "SELECT * FROM read_jsonl('events.jsonl', ignore_errors = TRUE)",
        )
        self.assertEqual(
            goose.read("events.ndjson.zst").sql(),
            "SELECT * FROM read_jsonl('events.ndjson.zst')",
        )
        self.assertEqual(
            goose.read("logs.CSV.GZ").sql(),
            "SELECT * FROM read_csv('logs.CSV.GZ')",
        )
        self.assertEqual(
            goose.read("s3://bucket/part-*.parquet?versionId=7#top").sql(),
            "SELECT * FROM read_parquet('s3://bucket/part-*.parquet?versionId=7#top')",
        )
        self.assertEqual(
            goose.read("store.goose").sql(),
            "SELECT * FROM read_goose('store.goose')",
        )
        self.assertEqual(
            goose.read("store.goose", table="events").sql(),
            "SELECT * FROM read_goose('store.goose', table = 'events')",
        )
        self.assertEqual(
            goose.read("s3://bucket/untyped_dir/", format="parquet").sql(),
            "SELECT * FROM read_parquet('s3://bucket/untyped_dir/')",
        )
        self.assertEqual(
            goose.read("data.raw", format="JSONL").sql(),
            "SELECT * FROM read_jsonl('data.raw')",
        )
        self.assertEqual(
            Relation._from_sql(sess, "SELECT 1 AS a; ").sql(),
            "SELECT 1 AS a",
        )
        self.assertTrue(repr(goose.table("orders")).startswith("Relation("))

        # Format-specific read_* and write_* methods are removed.
        for removed in ("read_parquet", "read_csv", "read_tsv", "read_json", "read_goose", "relation"):
            self.assertFalse(hasattr(goose, removed), removed)
        for removed in ("read_parquet", "read_csv", "read_tsv", "read_json", "read_goose"):
            self.assertFalse(hasattr(goose.Session, removed), removed)
        for removed in ("write_parquet", "write_csv", "write_jsonl", "write_goose"):
            self.assertFalse(hasattr(Relation, removed), removed)

    def test_invalid_inputs_rejected(self):
        sess = _MockSession()
        for bad_table in ("", "   ", "a..b", ".a", "a.", '"unclosed', "a\x00b"):
            with self.assertRaises(ValueError, msg=f"table={bad_table!r}"):
                goose.table(bad_table)
        with self.assertRaises(TypeError):
            goose.table(123)  # type: ignore[arg-type]
        for bad_path in ("", "   ", "a\x00b.parquet"):
            with self.assertRaises(ValueError):
                goose.read(bad_path)
        for ambiguous in ("data/file", "dir.csv/noext", "s3://bucket/dir/", ".parquet", "a.csv.gz.gz", "a.xml"):
            with self.assertRaisesRegex(ValueError, "Cannot infer format", msg=ambiguous):
                goose.read(ambiguous)
        with self.assertRaisesRegex(ValueError, "Unsupported read format"):
            goose.read("a.csv", format="avro")
        with self.assertRaises(TypeError):
            goose.read("a.csv", format=123)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            goose.read("a.csv", **{"bad key": True})
        with self.assertRaises(ValueError):
            Relation._from_sql(sess, "SELECT 1; SELECT 2")
        with self.assertRaises(ValueError):
            Relation._from_sql(sess, "   ")
        with self.assertRaises(ValueError):
            Relation._from_sql(sess, "SELECT $1", [1, 2])
        with self.assertRaises(ValueError):
            Relation._from_sql(sess, "SELECT :x", {"x": 1})
        with self.assertRaises(ValueError):
            Relation._from_sql(sess, "SELECT :1", [1])

        rel = Relation._from_table(sess, "t")
        with self.assertRaises(ValueError):
            rel.select()
        with self.assertRaises(ValueError):
            rel.filter("   ")
        with self.assertRaises(ValueError):
            rel.with_columns()
        with self.assertRaises(ValueError):
            rel.drop()
        with self.assertRaises(ValueError):
            rel.rename({})
        with self.assertRaises(ValueError):
            rel.rename({"a": "x", "b": "x"})
        with self.assertRaises(ValueError):
            rel.group_by("a").agg()
        with self.assertRaises(ValueError):
            rel.order_by()
        with self.assertRaises(TypeError):
            rel.limit(True)  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            rel.limit(-1)
        with self.assertRaises(ValueError):
            rel.limit(5, offset=-1)
        with self.assertRaises(TypeError):
            rel.join("not_a_relation", on="id")  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            rel.join(rel, on="id", how="bogus")
        with self.assertRaises(ValueError):
            rel.join(rel, how="inner")
        with self.assertRaises(ValueError):
            rel.join(rel, on="id", how="cross")
        with self.assertRaises(ValueError):
            rel.join(rel, left_on=["a", "b"], right_on=["x"])
        with self.assertRaises(dbapi.NotSupportedError):
            rel.summarize().filter("count > 0")
        with self.assertRaises(dbapi.NotSupportedError):
            rel.summarize().write("out.parquet")
        for bad_target in ("out/noext", "dir.parquet/file", "out.xml", "out.tsv"):
            with self.assertRaisesRegex(ValueError, "Cannot infer format", msg=bad_target):
                rel.write(bad_target)
        for bad_fmt in ("xml", "tsv"):
            with self.assertRaisesRegex(ValueError, "Unsupported write format", msg=bad_fmt):
                rel.write("out.dat", format=bad_fmt)
        with self.assertRaises(TypeError):
            rel.write("out.parquet", format=123)  # type: ignore[arg-type]
        for dup_kwargs in ({"OVERWRITE": False}, {"FORMAT": "csv"}, {"Format": None}):
            with self.subTest(dup_kwargs=dup_kwargs), self.assertRaisesRegex(ValueError, "explicit"):
                rel.write("out.parquet", **dup_kwargs)

    def test_immutability_and_chaining_sql(self):
        base = goose.table("sales")
        us = base.filter("region = 'US'").where("amount > 100")
        eu = base.filter("region = 'EU' OR region = 'UK'").filter("amount > 50")

        self.assertEqual(base.sql(), 'SELECT * FROM "sales"')
        self.assertEqual(
            us.sql(),
            "SELECT * FROM \"sales\" WHERE (region = 'US') AND (amount > 100)",
        )
        # Parentheses preserve OR precedence across chained filters.
        self.assertEqual(
            eu.sql(),
            "SELECT * FROM \"sales\" WHERE (region = 'EU' OR region = 'UK') AND (amount > 50)",
        )

        # Clean single-block SELECT for filter -> group_by().agg() -> order_by -> limit.
        agg = (
            base.filter("amount > 0")
            .group_by("region")
            .agg("SUM(amount) AS total", cnt="COUNT(*)")
            .order_by("total DESC")
            .limit(5, offset=1)
        )
        self.assertEqual(
            agg.sql(),
            'SELECT region, SUM(amount) AS total, COUNT(*) AS "cnt" FROM "sales" '
            "WHERE amount > 0 GROUP BY region ORDER BY total DESC LIMIT 5 OFFSET 1",
        )

        # Post-projection filter wraps inner query so computed aliases resolve cleanly.
        post = base.with_columns(net="price - discount").filter("net > 10")
        self.assertEqual(
            post.sql(),
            'SELECT * FROM (SELECT *, price - discount AS "net" FROM "sales") AS _q1 WHERE net > 10',
        )

        # Post-limit filter wraps inner query so LIMIT applies before WHERE.
        limited = base.order_by("amount DESC").limit(10).filter("amount > 5")
        self.assertEqual(
            limited.sql(),
            'SELECT * FROM (SELECT * FROM "sales" ORDER BY amount DESC LIMIT 10) AS _q1 WHERE amount > 5',
        )

    def test_join_cte_hoisting_and_param_collision_avoidance(self):
        sess = _MockSession()
        left = Relation._from_sql(sess, "SELECT id, v FROM a WHERE v > $1", [10])
        right = Relation._from_sql(sess, "SELECT id, w FROM b WHERE w > $1", [20])
        joined = left.join(right, on="id", how="left")

        sql = joined.sql()
        self.assertIn("WITH _cte_1 AS (SELECT id, v FROM a WHERE v > $1)", sql)
        self.assertIn("_cte_2 AS (SELECT id, w FROM b WHERE w > $2)", sql)
        self.assertIn('SELECT * FROM _cte_1 LEFT JOIN _cte_2 USING ("id")', sql)
        self.assertEqual(joined.params, {"1": 10, "2": 20})
        # Originals stay untouched.
        self.assertEqual(left.params, {"1": 10})
        self.assertEqual(right.params, {"1": 20})

        # Named parameter collisions are also renamed outside string literals.
        n1 = Relation._from_sql(sess, "SELECT id, '$x' AS tag FROM a WHERE v > $x", {"x": 1})
        n2 = Relation._from_sql(sess, "SELECT id, '$x' AS tag2 FROM b WHERE w > $x", {"x": 2})
        n_join = n1.join(n2, on="id")
        self.assertEqual(n_join.params, {"x": 1, "x_2": 2})
        self.assertIn("'$x' AS tag2 FROM b WHERE w > $x_2", n_join.sql())

        # Joining two already-joined relations renames overlapping CTEs cleanly.
        c = Relation._from_table(sess, "c")
        d = Relation._from_table(sess, "d")
        diamond = joined.join(c.join(d, on="id"), on="id")
        d_sql = diamond.sql()
        self.assertEqual(d_sql.count("WITH "), 1)
        for name in ("_cte_1", "_cte_2", "_cte_3", "_cte_4", "_cte_5", "_cte_6"):
            self.assertIn(f"{name} AS (", d_sql)

        # Reject joining relations from two distinct explicit sessions.
        other_sess = _MockSession()
        with self.assertRaisesRegex(ValueError, "different sessions"):
            Relation._from_table(sess, "a").join(Relation._from_table(other_sess, "b"), on="id")

    def test_remote_and_flock_session_parity(self):
        remote = goose.connect("http://127.0.0.1:8080")
        self.addCleanup(remote.close)
        self.assertIsInstance(remote, RemoteSession)
        rel = remote.table("lake.events").filter("score >= $min", {"min": 50}).limit(10)
        self.assertIsInstance(rel, Relation)
        self.assertEqual(
            rel.sql(),
            'SELECT * FROM "lake"."events" WHERE score >= $min LIMIT 10',
        )
        fake_res = MagicMock()
        fake_res.fetchall.return_value = [(1, 90)]
        with patch.object(remote, "sql", return_value=fake_res) as mock_sql:
            self.assertEqual(rel.fetchall(timeout=2.5), [(1, 90)])
            mock_sql.assert_called_once_with(
                'SELECT * FROM "lake"."events" WHERE score >= $min LIMIT 10',
                {"min": 50},
                timeout=2.5,
            )

        flock = goose.connect("flock://analytics", compute={"analytics": remote})
        self.addCleanup(flock.close)
        self.assertIsInstance(flock, FlockSession)
        f_rel = flock.read("s3://bucket/data.parquet").select("id", "val")
        self.assertIsInstance(f_rel, Relation)
        with patch.object(flock, "sql", return_value=fake_res) as mock_flock_sql:
            self.assertEqual(f_rel.fetchall(), [(1, 90)])
            mock_flock_sql.assert_called_once_with(
                "SELECT id, val FROM read_parquet('s3://bucket/data.parquet')",
                None,
            )


@unittest.skipIf(goose._ffi.find_library_path() is None, "Native library not built")
class RelationExecutionTest(unittest.TestCase):
    def setUp(self):
        self.db = goose.connect()
        self.addCleanup(self.db.close)
        self.db.sql(
            """
            CREATE TEMP TABLE users (id BIGINT, name VARCHAR, region VARCHAR, score DOUBLE);
            INSERT INTO users VALUES
                (1, 'Alice', 'US', 90.0),
                (2, 'Bob', 'US', 70.0),
                (3, 'Cara', 'EU', 85.0),
                (4, 'Dan', 'EU', 65.0),
                (5, 'Eve', 'APAC', NULL);
            CREATE TEMP TABLE orders (order_id BIGINT, user_id BIGINT, amount BIGINT);
            INSERT INTO orders VALUES
                (101, 1, 50),
                (102, 1, 75),
                (103, 3, 120),
                (104, 99, 10);
            """
        )

    def test_transforms_end_to_end(self):
        users = self.db.table("users")
        # Re-executing the same immutable Relation works repeatedly.
        self.assertEqual(users.order_by("id").fetchone(), (1, "Alice", "US", 90.0))
        self.assertEqual(users.order_by("id").fetchmany(2), [(1, "Alice", "US", 90.0), (2, "Bob", "US", 70.0)])

        # filter / where / with_columns / drop / rename / order_by / limit.
        transformed = (
            users.filter("score IS NOT NULL")
            .where("score >= 70.0")
            .with_columns(bonus="score + 10.0")
            .drop("region")
            .rename({"name": "user_name", "bonus": "total_score"})
            .order_by("total_score DESC", "id ASC")
            .limit(2, offset=1)
        )
        self.assertEqual(transformed.columns, ("id", "user_name", "score", "total_score"))
        self.assertEqual(
            transformed.to_pylist(),
            [
                {"id": 3, "user_name": "Cara", "score": 85.0, "total_score": 95.0},
                {"id": 2, "user_name": "Bob", "score": 70.0, "total_score": 80.0},
            ],
        )

        # group_by().agg() with positional & named aggs + aliased grouping key.
        grouped = (
            users.filter("score IS NOT NULL")
            .group_by("region")
            .agg("COUNT(*) AS n", avg_score="AVG(score)")
            .order_by("region")
        )
        self.assertEqual(
            grouped.to_pydict(),
            {"region": ["EU", "US"], "n": [2, 2], "avg_score": [75.0, 80.0]},
        )

        parity = (
            users.group_by("id % 2 AS parity")
            .agg(cnt="COUNT(*)")
            .order_by("parity")
        )
        self.assertEqual(parity.fetchall(), [(0, 2), (1, 3)])

        # distinct() and distinct(*on).
        self.assertEqual(
            users.select("region").distinct().order_by("region").fetchall(),
            [("APAC",), ("EU",), ("US",)],
        )
        self.assertEqual(
            users.filter("score IS NOT NULL")
            .order_by("region ASC", "score DESC")
            .distinct("region")
            .select("region", "name")
            .order_by("region")
            .fetchall(),
            [("EU", "Cara"), ("US", "Alice")],
        )

    def test_joins_with_cte_hoisting_and_params(self):
        u = self.db.relation("SELECT id, name FROM users WHERE id <= $cap", {"cap": 3})
        o = self.db.relation("SELECT order_id, user_id AS id, amount FROM orders WHERE amount >= $cap", {"cap": 60})
        joined = u.join(o, on="id", how="inner").order_by("order_id")
        self.assertEqual(
            joined.to_pylist(),
            [
                {"id": 1, "name": "Alice", "order_id": 102, "amount": 75},
                {"id": 3, "name": "Cara", "order_id": 103, "amount": 120},
            ],
        )

        # left_on / right_on join + left outer join + semi / anti / cross joins.
        left_join = (
            self.db.table("users")
            .select("id", "name")
            .filter("id <= 2")
            .join(
                self.db.table("orders").select("user_id", "amount"),
                left_on="id",
                right_on="user_id",
                how="left",
            )
            .order_by("id", "amount NULLS LAST")
        )
        self.assertEqual(
            left_join.fetchall(),
            [(1, "Alice", 1, 50), (1, "Alice", 1, 75), (2, "Bob", None, None)],
        )

        semi = (
            self.db.table("users")
            .select("id", "name")
            .join(self.db.table("orders").rename({"user_id": "id"}), on="id", how="semi")
            .order_by("id")
        )
        self.assertEqual(semi.fetchall(), [(1, "Alice"), (3, "Cara")])

        anti = (
            self.db.table("users")
            .select("id")
            .join(self.db.table("orders").rename({"user_id": "id"}), on="id", how="anti")
            .order_by("id")
        )
        self.assertEqual(anti.fetchall(), [(2,), (4,), (5,)])

        cross = (
            self.db.relation("SELECT 1 AS a UNION ALL SELECT 2")
            .join(self.db.relation("SELECT 'x' AS b UNION ALL SELECT 'y'"), how="cross")
            .order_by("a", "b")
        )
        self.assertEqual(cross.fetchall(), [(1, "x"), (1, "y"), (2, "x"), (2, "y")])

        # Child Session works identically to Database.
        with self.db.session() as child:
            child.sql("CREATE TEMP TABLE local_items AS SELECT 1 AS id, 'Alice' AS name")
            self.assertEqual(
                child.table("local_items").filter("id = 1").select("name").fetchone(),
                ("Alice",),
            )

    def test_summarize_describe_explain_and_display(self):
        users = self.db.table("users")
        summary = users.summarize()
        described = users.describe()
        self.assertEqual(summary.sql(), described.sql())
        rows = summary.order_by("column_name").to_pylist()
        by_col = {r["column_name"]: r for r in rows}
        self.assertEqual(set(by_col), {"id", "name", "region", "score"})
        self.assertEqual(by_col["id"]["min"], "1")
        self.assertEqual(by_col["id"]["max"], "5")
        self.assertEqual(by_col["id"]["count"], 5)
        self.assertEqual(by_col["score"]["null_percentage"], 20.0)
        self.assertEqual(len(summary.limit(2).fetchall()), 2)

        plan = users.filter("id > 2").explain()
        self.assertIn("Physical", plan)
        json_plan = json.loads(users.filter("id > 2").explain(format="json"))
        self.assertIsInstance(json_plan, dict)

        buf = io.StringIO()
        users.select("id", "name").order_by("id").show(max_rows=2, file=buf)
        rendered = buf.getvalue()
        self.assertIn("Alice", rendered)
        self.assertIn("Bob", rendered)
        self.assertIn("showing first 2 rows", rendered)
        self.assertIn("<table>", users.select("id").limit(2)._repr_html_())
        self.assertIn("Alice", users.select("name").order_by("id").format_table(max_rows=1))

    def test_arrow_c_stream_and_file_sinks_and_module_constructors(self):
        rel = self.db.table("users").select("id", "name").order_by("id")
        # Direct __arrow_c_stream__ registration works without pyarrow/polars!
        self.db.register("users_snapshot", rel)
        self.assertEqual(
            self.db.table("users_snapshot").order_by("id").fetchall(),
            [(1, "Alice"), (2, "Bob"), (3, "Cara"), (4, "Dan"), (5, "Eve")],
        )
        if pa is not None:
            pa_tbl = pa.table(rel)
            self.assertEqual(pa_tbl.to_pydict(), rel.to_pydict())
            self.assertEqual(rel.to_arrow().to_pydict(), rel.to_pydict())
        if pl is not None:
            pl_df = pl.from_arrow(rel)
            if isinstance(pl_df, pl.Series):
                pl_df = pl_df.struct.unnest()
            self.assertEqual(pl_df.to_dict(as_series=False), rel.to_pydict())
            self.assertEqual(rel.to_polars().to_dict(as_series=False), rel.to_pydict())
        if pd is not None and pa is not None:
            pdf = rel.to_pandas()
            self.assertEqual(list(pdf["name"]), ["Alice", "Bob", "Cara", "Dan", "Eve"])

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pq_path = root / "users.parquet"
            csv_path = root / "users.csv"
            tsv_path = root / "users.tsv"
            json_path = root / "users.jsonl"
            goose_path = root / "users.goose"

            rel.write(pq_path)
            with self.assertRaises(goose.GooseError):
                rel.write(pq_path, overwrite=False)
            rel.filter("id <= 3").write(pq_path, overwrite=True, compression="zstd")
            self.assertEqual(
                goose.read(pq_path).order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob"), (3, "Cara")],
            )

            rel.filter("id <= 2").write(csv_path, overwrite=True)
            self.assertEqual(
                goose.read(csv_path).order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            # Compressed .csv.gz and .jsonl.zst round-trip with automatic format inference.
            csv_gz_path = root / "users.csv.gz"
            rel.filter("id <= 2").write(csv_gz_path, overwrite=True)
            self.assertEqual(
                goose.read(csv_gz_path).order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )
            jsonl_zst_path = root / "users.jsonl.zst"
            rel.filter("id <= 2").write(jsonl_zst_path, overwrite=True)
            self.assertEqual(
                goose.read(jsonl_zst_path).select("id", "name").order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            tab_csv_path = root / "users_tab.csv"
            rel.filter("id <= 2").write(tab_csv_path, delimiter="\t", overwrite=True)
            self.assertEqual(
                goose.read(tab_csv_path, delimiter="\t").order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            tsv_path.write_text("id\tname\n1\tAlice\n2\tBob\n", encoding="utf-8")
            self.assertEqual(
                goose.read(tsv_path).order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            json_path.write_text('{"id":1,"name":"Alice"}\n{"id":2,"name":"Bob"}\n', encoding="utf-8")
            self.assertEqual(
                goose.read(json_path).select("id", "name").order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )
            jsonl_path = root / "users_out.jsonl"
            rel.filter("id <= 2").write(jsonl_path, overwrite=True)
            self.assertEqual(
                goose.read(jsonl_path).select("id", "name").order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            # Extensionless target/source with explicit format=.
            raw_path = root / "users_raw"
            rel.filter("id <= 2").write(raw_path, format="jsonl", overwrite=True)
            self.assertEqual(
                self.db.read(raw_path, format="jsonl").select("id", "name").order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob")],
            )

            rel.filter("id <= 3").write(goose_path, overwrite=True)
            self.assertEqual(
                goose.read(goose_path).order_by("id").fetchall(),
                [(1, "Alice"), (2, "Bob"), (3, "Cara")],
            )

            # Joined relation with CTEs also writes cleanly to Parquet!
            joined_path = root / "joined.parquet"
            joined = (
                self.db.table("users")
                .select("id", "name")
                .join(self.db.table("orders").rename({"user_id": "id"}), on="id")
            )
            joined.write(joined_path)
            self.assertEqual(
                goose.read(joined_path).order_by("order_id").fetchall(),
                [(1, "Alice", 101, 50), (1, "Alice", 102, 75), (3, "Cara", 103, 120)],
            )

        # Module-level pygoose.table() executes via default embedded connection.
        self.assertEqual(
            goose.table("sample.tpch.region").select("COUNT(*)").fetchone(),
            (5,),
        )

    def test_boundary_raw_ctes_special_idents_and_nested_limits(self):
        # Raw SQL with WITH CTE chains cleanly through filter, join, summarize, and schema.
        raw_cte = self.db.relation(
            "WITH base AS (SELECT id, score FROM users WHERE score >= $1) SELECT * FROM base",
            [70.0],
        )
        self.assertEqual(raw_cte.filter("id <= $max_id", {"max_id": 2}).order_by("id").fetchall(), [(1, 90.0), (2, 70.0)])
        joined_cte = raw_cte.join(
            self.db.relation("SELECT user_id AS id, amount FROM orders WHERE amount > $1", [60]),
            on="id",
        ).order_by("id")
        self.assertEqual(joined_cte.fetchall(), [(1, 90.0, 75), (3, 85.0, 120)])
        self.assertIn("column_name", raw_cte.summarize().columns)

        # Special identifiers (spaces, embedded quotes) round-trip through with_columns/rename/drop.
        weird = (
            self.db.table("users")
            .select("id")
            .with_columns({"my col": "id * 10", 'q"c': "id + 1"})
            .rename({'q"c': "next id"})
            .drop("id")
            .order_by('"my col"')
            .limit(3)
            .limit(2, offset=1)
        )
        self.assertEqual(weird.columns, ("my col", "next id"))
        self.assertEqual(weird.fetchall(), [(20, 3), (30, 4)])

        # Global aggregation (empty group_by) + post-agg filter + explain(analyze=True, verbose=True).
        total = self.db.table("users").group_by().agg(cnt="COUNT(*)").filter("cnt > 0")
        self.assertEqual(total.fetchall(), [(5,)])
        analyzed = total.explain(analyze=True, verbose=True)
        self.assertIn("Physical", analyzed)


if __name__ == "__main__":
    unittest.main()
