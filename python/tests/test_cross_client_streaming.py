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

import json
import os
import subprocess
import unittest
from decimal import Decimal
from urllib.request import Request, urlopen

from test_remote import _goose_binary, _start_coordinator

import pygoose


class CrossClientStreaming(unittest.TestCase):
    def test_typed_rows_in_query_order(self):
        try:
            import pyarrow as pa
        except ImportError:
            self.skipTest("requires pyarrow")
        binary = _goose_binary()
        if binary is None:
            self.skipTest("build goose or set GOOSE_BIN")
        token = "streaming-fixture"
        endpoint, stop = _start_coordinator(binary, token)
        self.addCleanup(stop)
        jobs = endpoint + "/api/v1/jobs"
        auth = {"Authorization": f"Bearer {token}"}
        names = ["id", "flag", "label", "amount"]
        env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
        with pygoose.connect() as db:
            for size in (0, 5, 8193):
                with self.subTest(size=size):
                    sql = f"""
                        SELECT i + 9007199254740993 AS id,
                               CASE WHEN i % 3 <> 0 THEN i % 2 = 0 END AS flag,
                               CASE i % 3 WHEN 0 THEN '' WHEN 1 THEN '鹅' END AS label,
                               CASE WHEN i % 4 <> 0 THEN CAST(-12.30 AS DECIMAL(9,2)) END AS amount
                        FROM range({size}) t(i) ORDER BY i DESC
                    """
                    expected = [
                        (i + 9007199254740993, i % 2 == 0 if i % 3 else None,
                         ("", "鹅", None)[i % 3], Decimal("-12.30") if i % 4 else None)
                        for i in reversed(range(size))
                    ]
                    local = db.sql(sql).fetchall()
                    ffi = db.sql(sql).to_arrow()
                    payload = json.dumps({"sql": sql, "result_mode": "stream_arrow", "wait_ms": 0})
                    submit = Request(jobs, payload.encode(), {**auth, "Content-Type": "application/json"})
                    with urlopen(submit, timeout=15) as response:
                        job = json.load(response)
                    url = f"{jobs}/{job['job_id']}/results?wait_ms=10000"
                    mime = "application/vnd.apache.arrow.stream"
                    with urlopen(Request(url, headers={**auth, "Accept": mime}), timeout=15) as response:
                        self.assertEqual(response.status, 200)
                        self.assertEqual(response.headers.get_content_type(), mime)
                        ipc = pa.ipc.open_stream(response).read_all()

                    output = subprocess.check_output(
                        [binary, "sql", "--no-workspace", "--format", "jsonl", "-c", sql],
                        env=env, timeout=30, encoding="utf-8")
                    cli = []
                    for line in output.splitlines():
                        row = json.loads(line)
                        self.assertEqual(list(row), names)
                        if row["amount"] is not None:
                            self.assertIsInstance(row["amount"], str)
                            row["amount"] = Decimal(row["amount"])
                        cli.append(tuple(row.values()))

                    for table in (ffi, ipc):
                        self.assertEqual(table.column_names, names)
                        self.assertEqual(table.schema.types, [
                            pa.int64(), pa.bool_(), pa.string(), pa.decimal128(9, 2)])
                    for client, rows in [("wheel", local), ("jsonl", cli),
                                         ("ffi", ffi.to_pylist()), ("ipc", ipc.to_pylist())]:
                        with self.subTest(client=client):
                            self.assertEqual(len(rows), size)
                            for row, want in zip(rows, expected, strict=True):
                                values = tuple(row.values()) if isinstance(row, dict) else row
                                self.assertEqual(values, want)
                                self.assertEqual(tuple(map(type, values)), tuple(map(type, want)))
