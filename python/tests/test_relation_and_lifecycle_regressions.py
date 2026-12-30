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

import os
import re
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call, patch

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pygoose as goose
from pygoose import _ipc, _local_workers, dbapi, flock
from pygoose._stream import SchemaField


class RelationTest(unittest.TestCase):
    def test_line_comments_end_before_generated_sql(self):
        rel = goose.table("t").filter("x > 0 -- note")
        sql = rel.group_by("x").agg(n="count(*) -- count").order_by("x -- sort").limit(2, 1).sql()
        visible = " ".join(re.sub(r"--[^\n]*", "", sql).split())
        self.assertEqual(visible, 'SELECT x, count(*) AS "n" FROM "t" WHERE x > 0 GROUP BY x ORDER BY x LIMIT 2 OFFSET 1')
        self.assertIn("-- note\n) AND (x < 3 -- end\n)", rel.filter("x < 3 -- end").sql())
        self.assertIn('-- value\n AS "v"', rel.with_columns(v="x -- value").sql())

    def test_nested_join_reserves_both_inputs_and_preserves_user_sql(self):
        a = goose.table("a").join(goose.table("b"), on="id")
        b = goose.table("_CTE_1").select("_cte_2 AS v", "id").join(goose.table("c"), on="id")
        for sql in (a.join(b, on="id").sql(), b.join(a, on="id").sql()):
            names = re.findall(r"(_cte_\d+) AS \(", sql)
            self.assertEqual(len(set(names)), 6)
            self.assertTrue(set(names).isdisjoint({"_cte_1", "_cte_2"}))
            self.assertIn('SELECT _cte_2 AS v, id FROM "_CTE_1"', sql)
        right = goose.table("x").filter("x > $1", [2]).join(goose.table("y"), on={"x": "y"})
        right = right.select("_cte_1 AS v", "x IS DISTINCT FROM _cte_2")
        joined = a.filter("id > $1", [1]).join(right, how="cross")
        sql = joined.sql()
        self.assertIn("SELECT _cte_1 AS v, x IS DISTINCT FROM _cte_2", sql)
        self.assertIn('FROM _cte_5 INNER JOIN _cte_6 ON _cte_5."x" = _cte_6."y"', sql)
        self.assertIn("WHERE x > $2", sql)
        self.assertEqual(joined.params, {"1": 1, "2": 2})


class LifecycleTest(unittest.TestCase):
    def test_ipc_partial_export(self):
        fields = [(b"a", "n", 2, b""), (b"b", "n", 2, b"")]
        batch = Mock(data=bytes(32))
        batch.field.return_value = None
        batch.number.return_value = 0
        batch.vector.side_effect = lambda i, width: [0, 16] if i == 1 else []
        export = _ipc._export
        for build in (lambda: _ipc._schema(fields), lambda: _ipc._batch(fields, batch, b"")):
            for failure in (2, 3):
                before = set(_ipc._owners)

                def fail(node, children, keep=()):
                    if mocked.call_count == failure:
                        raise KeyboardInterrupt
                    return export(node, children, keep)

                with patch.object(_ipc, "_export", side_effect=fail) as mocked:
                    with self.assertRaises(KeyboardInterrupt):
                        build()
                self.assertEqual(set(_ipc._owners), before)

    def test_failed_coordinator_setup(self):
        for target in ("queue.Queue", "Thread"):
            with patch.object(flock.subprocess, "Popen") as popen, patch.object(flock, "stop") as stop:
                with self.assertRaises(MemoryError), ExitStack() as stack:
                    stack.enter_context(patch("pygoose.flock." + target, side_effect=MemoryError))
                    flock._launch(stack, [], None)
                stop.assert_called_once_with(popen.return_value)
                popen.return_value.stderr.close.assert_called_once_with()

    def test_worker_shutdown_continues_and_retries_failures(self):
        workers = _local_workers.LocalWorkers("goose", "", ".")
        workers.children = [("a", 1), ("b", 2), ("c", 3)]
        with patch.object(_local_workers, "stop", side_effect=[OSError("first"), None, OSError("last")]) as stop:
            with self.assertRaisesRegex(OSError, "first"):
                workers.close()
            self.assertEqual(stop.call_args_list, [call(1), call(2), call(3)])
            self.assertEqual(workers.children, [("a", 1), ("c", 3)])
            stop.side_effect = None
            workers.close()
            self.assertFalse(workers.children)

    def test_variant_description_and_closed_parent(self):
        class Result:
            schema = [SchemaField("v", "u", True, {"ARROW:extension:name": "goose.variant_json"}),
                      SchemaField("s", "u", True, {})]

            def __iter__(self):
                yield ({}, "text")

        for state in ({"_handle": None}, {"_closed": True}):
            conn = SimpleNamespace(sql=lambda *args: Result())
            with dbapi.Cursor(conn) as cursor:
                cursor.execute("select v, s from t")
                self.assertEqual([d[1] for d in cursor.description], ["VARIANT", "u"])
                vars(conn).update(state)
                for action in (cursor.fetchone, cursor.fetchmany, cursor.fetchall,
                               lambda: cursor.execute("select 1"), lambda: cursor.executemany("select 1", [])):
                    with self.assertRaisesRegex(dbapi.InterfaceError, "closed"):
                        action()
