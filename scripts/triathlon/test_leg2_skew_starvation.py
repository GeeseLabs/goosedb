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

"""Unit tests for the Leg 2 skew and zero-swap memory starvation harness."""

from __future__ import annotations

import unittest

from scripts.triathlon.cgroup_runner import build_zero_swap_docker_cmd
from scripts.triathlon.workloads import (
    CASE_ORDER,
    ScaleParams,
    _expected_join_rows,
    _expected_varlen_rows,
    _expected_wide_agg_rows,
    data_gen_statements,
    dataset_requirements,
    query_sql,
    verify_result,
)


class WorkloadMathTest(unittest.TestCase):
    def test_scale_params_and_exact_join_ground_truth(self) -> None:
        params = ScaleParams.from_scale(0.001)
        self.assertEqual(params.probe_rows % 10, 0)
        self.assertEqual(params.tail_keys % 17, 0)
        self.assertGreaterEqual(params.build_tail_rows, params.tail_keys)

        # Brute-force reference calculation for small scale to cross-check O(1) period formula.
        hot_matches = 0
        hot_weighted = 0
        hot_payload = 0
        tail_matches = 0
        tail_weighted = 0
        tail_payload = 0
        for i in range(1, params.probe_rows + 1):
            v = (i % 101) + 1
            if i % 10 < 4:
                hot_matches += 4
                hot_weighted += v * (1 + 2 + 3 + 4)
                hot_payload += 4 * (105 + 171)
            else:
                k = 1 + (i % params.tail_keys)
                w = (k % 17) + 1
                tail_matches += 1
                tail_weighted += v * w
                tail_payload += 105 + 171

        got = _expected_join_rows(params)
        self.assertEqual(
            got,
            [
                {
                    "bucket": "hot",
                    "matched_rows": hot_matches,
                    "weighted_sum": hot_weighted,
                    "total_payload_bytes": hot_payload,
                },
                {
                    "bucket": "tail",
                    "matched_rows": tail_matches,
                    "weighted_sum": tail_weighted,
                    "total_payload_bytes": tail_payload,
                },
            ],
        )
        ok, _ = verify_result("heavy_hitter_join", params, got)
        self.assertTrue(ok)
        bad = [dict(got[0], matched_rows=got[0]["matched_rows"] + 1), got[1]]
        self.assertFalse(verify_result("heavy_hitter_join", params, bad)[0])

    def test_wide_agg_and_varlen_ground_truth(self) -> None:
        params = ScaleParams.from_scale(0.001)
        # Brute-force verify wide_agg.
        groups: dict[int, set[int]] = {}
        total_amt = 0
        for i in range(1, params.agg_rows + 1):
            g = i % params.agg_groups
            d = i % params.agg_distinct_domain
            groups.setdefault(g, set()).add(d)
            total_amt += (i % 1009) + 1
        agg_exp = _expected_wide_agg_rows(params)
        self.assertEqual(agg_exp[0]["num_groups"], len(groups))
        self.assertEqual(agg_exp[0]["total_rows"], params.agg_rows)
        self.assertEqual(agg_exp[0]["total_amt"], total_amt)
        self.assertEqual(agg_exp[0]["sum_distinct_per_group"], sum(len(s) for s in groups.values()))
        self.assertTrue(verify_result("high_card_wide_agg", params, agg_exp)[0])
        self.assertTrue(verify_result("wide_agg_plain", params, agg_exp)[0])

        # Brute-force verify varlen.
        per_part = [0] * 16
        for i in range(1, params.varlen_rows + 1):
            if i % 200 == 0:
                ln = len(f"L{10000000 + i}" + "A" * 65500)
            elif i % 20 == 0:
                ln = len(f"M{10000000 + i}" + "B" * 4080)
            else:
                ln = len(f"S{10000000 + i}")
            per_part[i % 16] += ln
        varlen_exp = _expected_varlen_rows(params)
        self.assertEqual(varlen_exp[0]["total_bytes"], sum(per_part))
        self.assertEqual(varlen_exp[0]["max_part_bytes"], max(per_part))
        self.assertTrue(verify_result("varlen_sort_window", params, varlen_exp)[0])

    def test_all_cases_have_sql_and_datasets(self) -> None:
        params = ScaleParams.from_scale(0.01)
        reqs = dataset_requirements(list(CASE_ORDER))
        self.assertEqual(reqs, {"join", "wide_agg", "varlen"})
        for ds in reqs:
            stmts = data_gen_statements(ds, params, "/data")
            self.assertTrue(stmts)
            for out_file, sql in stmts:
                self.assertTrue(out_file.endswith(".parquet"))
                self.assertIn("FORMAT PARQUET", sql)
        for case in CASE_ORDER:
            sql = query_sql(case, "/data")
            self.assertIn("read_parquet('/data/", sql)

    def test_zero_swap_docker_cmd_enforces_equal_memory_and_swap(self) -> None:
        cmd = build_zero_swap_docker_cmd(
            name="test-c",
            image="ubuntu:24.04",
            mem_mib=512,
            cpus=4,
            mounts=[("/tmp/data", "/data", "ro")],
            args=["-c", "echo hi"],
        )
        self.assertIn("--memory=512m", cmd)
        self.assertIn("--memory-swap=512m", cmd)
        self.assertIn("--cpus=4", cmd)
        with self.assertRaises(ValueError):
            build_zero_swap_docker_cmd(
                name="bad", image="ubuntu:24.04", mem_mib=0, cpus=1, mounts=[]
            )


if __name__ == "__main__":
    unittest.main()
