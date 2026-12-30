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

"""Regression checks for microbenchmark reporting."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.bench.microbench_report import compare_bundles, load_goose_bench_json, parse_divan_log


class BundleTest(unittest.TestCase):
    def test_divan_counters_preserve_workload_paths(self):
        log = """operators           fastest     │ slowest     │ median       │ mean        │ samples │ iters
╰─ lane_ir                      │             │              │             │         │
   ├─ eval_tile                 │             │              │             │         │
   │  ├─ dense      100 ns      │ 160 ns      │ 125 ns       │ 128 ns      │ 100     │ 102400
   │  │             640 Mitem/s │ 400 Mitem/s │ 512 Mitem/s  │ 500 Mitem/s │         │
   │  ╰─ sparse     1 µs        │ 2 µs        │ 1.25 µs      │ 1.28 µs     │ 100     │ 12800
   │                64 Mitem/s  │ 32 Mitem/s  │ 51.2 Mitem/s │ 50 Mitem/s  │         │
   ╰─ lower                     │             │              │             │         │
      ╰─ dense      1 ms        │ 1.5 ms      │ 1.2 ms       │ 1.3 ms      │ 100     │ 100
"""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "operators.txt"
            path.write_text(log)
            rows = parse_divan_log(path)
        self.assertEqual(
            [(w["name"], w["median_ms"]) for w in rows],
            [
                ("lane_ir/eval_tile/dense", 0.000125),
                ("lane_ir/eval_tile/sparse", 0.00125),
                ("lane_ir/lower/dense", 1.2),
            ],
        )

    def test_answer_identity_and_legacy_bundles(self):
        row = dict(name="q1", rows_out=1, exact_checksum="a", checksum="b",
                   float_values=[{"f64": 10.0}], median_ms=1.0)

        def bundle(**changes):
            return {"suites": {"core": {"kind": "goose-bench", "workloads": [{**row, **changes}]}}}

        for change in ({"rows_out": 2}, {"exact_checksum": "c"}, {"checksum": "d"},
                       {"float_values": [{"f64": 20.0}]}, {"checksum": None}):
            with self.subTest(change=change):
                self.assertTrue(compare_bundles(bundle(), bundle(**change), 10, 0)["checksum_mismatches"])
        with self.assertRaisesRegex(ValueError, "Missing workloads"):
            compare_bundles(bundle(), bundle(name="other"), 10, 0)

    def test_full_reports_reach_the_native_comparator(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "report.json"
            row = {"name": "q1", "median_ms": 1, "float_values": [{"f32": 3.5}]}
            for cases in ([], [row, row]):
                path.write_text(json.dumps({"workloads": cases}))
                with self.assertRaises(ValueError):
                    load_goose_bench_json(path)
            path.write_text(json.dumps({"workloads": [row], "checksum_algorithm": "xxh3-64"}))
            suite = load_goose_bench_json(path)
        bundle = {"suites": {"core": suite}}
        with patch("scripts.bench.microbench_report.subprocess.run") as run:
            run.return_value.returncode = 1
            run.return_value.stdout = '["q1"]'
            result = compare_bundles(bundle, bundle, 10, 0, Path("goose-bench"))
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), [suite, suite])
            self.assertEqual(len(result["checksum_mismatches"]), 1)
