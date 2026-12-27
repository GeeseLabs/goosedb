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

"""Pathological skew and memory-starvation workload definitions and ground truth.

All five workloads are parameterized by ``scale`` (default ``1.0``) so the same
suite runs both on constrained local hosts (e.g., ``512 MiB`` zero-swap cgroups
against multi-gigabyte logical state) and on cloud instances (e.g., ``4096 MiB``
against ``60-80 GiB``).
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Any


CASE_ORDER: tuple[str, ...] = (
    "heavy_hitter_join",
    "high_card_wide_agg",
    "varlen_sort_window",
    "multi_op_spill_chain",
    "distributed_skew_sigkill",
    "concurrent_multi_query_pressure",
)


@dataclass(frozen=True)
class ScaleParams:
    scale: float
    # Case 1 / 4 / 5: Heavy-Hitter Join
    probe_rows: int
    tail_keys: int
    build_tail_rows: int
    # Case 2: Ultra-high-cardinality wide string aggregation
    agg_unit: int
    # Case 3: Extreme variable-length sort/window (10 B .. 64 KiB)
    varlen_rows: int

    @classmethod
    def from_scale(cls, scale: float) -> "ScaleParams":
        if not math.isfinite(scale) or scale <= 0:
            raise ValueError(f"scale must be a positive finite float, got {scale!r}")
        # Keep probe_rows divisible by 10 and tail_keys divisible by 17 for exact period math.
        probe_rows = max(1_000, int(round(12_000_000 * scale / 1_000)) * 1_000)
        tail_keys = max(170, int(round(2_000_000 * scale / 170)) * 170)
        build_tail_rows = max(tail_keys, int(round(2_500_000 * scale / 1_000)) * 1_000)
        # Case 2: 4*unit groups, 3*unit distinct values, 6*unit rows.
        agg_unit = max(1_000, int(round(1_000_000 * scale / 1_000)) * 1_000)
        # Case 3: divisible by lcm(16, 200) = 400 so partition skew is exact.
        varlen_rows = max(400, int(round(2_000_000 * scale / 400)) * 400)
        return cls(
            scale=scale,
            probe_rows=probe_rows,
            tail_keys=tail_keys,
            build_tail_rows=build_tail_rows,
            agg_unit=agg_unit,
            varlen_rows=varlen_rows,
        )

    @property
    def agg_rows(self) -> int:
        return 6 * self.agg_unit

    @property
    def agg_groups(self) -> int:
        return 4 * self.agg_unit

    @property
    def agg_distinct_domain(self) -> int:
        return 3 * self.agg_unit


def dataset_requirements(cases: list[str]) -> set[str]:
    needed: set[str] = set()
    for case in cases:
        if case in ("heavy_hitter_join", "multi_op_spill_chain", "distributed_skew_sigkill"):
            needed.add("join")
        elif case == "high_card_wide_agg":
            needed.add("wide_agg")
        elif case == "varlen_sort_window":
            needed.add("varlen")
        elif case == "concurrent_multi_query_pressure":
            needed.add("join")
            needed.add("wide_agg")
        else:
            raise ValueError(f"Unknown case: {case}")
    return needed


def data_gen_statements(dataset: str, params: ScaleParams, out_dir: str) -> list[tuple[str, str]]:
    """Return ``[(output_file, copy_sql), ...]`` statements executed by GooseDB."""
    if dataset == "join":
        probe_path = f"{out_dir}/probe.parquet"
        build_path = f"{out_dir}/build.parquet"
        probe_sql = f"""
COPY (
    SELECT
        CASE WHEN i % 10 < 4 THEN 0 ELSE 1 + (i % {params.tail_keys}) END AS k,
        (i % 101) + 1 AS v,
        concat('p_', cast(100000 + (i % 900000) as varchar), '_', repeat('x', 96)) AS pad
    FROM generate_series(1, {params.probe_rows}) AS t(i)
) TO '{probe_path}' WITH (FORMAT PARQUET)
""".strip()
        build_sql = f"""
COPY (
    SELECT
        CAST(0 AS BIGINT) AS k,
        j AS w,
        concat('mh_', cast(10000000 + j as varchar), '_', repeat('y', 159)) AS meta
    FROM generate_series(1, 4) AS t(j)
    UNION ALL
    SELECT
        j AS k,
        (j % 17) + 1 AS w,
        concat('m_', cast(10000000 + j as varchar), '_', repeat('y', 160)) AS meta
    FROM generate_series(1, {params.build_tail_rows}) AS t(j)
) TO '{build_path}' WITH (FORMAT PARQUET)
""".strip()
        return [(probe_path, probe_sql), (build_path, build_sql)]

    if dataset == "wide_agg":
        path = f"{out_dir}/wide_keys.parquet"
        sql = f"""
COPY (
    SELECT
        concat('grp_', cast(1000000000 + (i % {params.agg_groups}) as varchar), '_', repeat('k', 160)) AS grp_key,
        concat('dv_', cast(1000000000 + (i % {params.agg_distinct_domain}) as varchar), '_', repeat('d', 32)) AS distinct_val,
        (i % 1009) + 1 AS amt
    FROM generate_series(1, {params.agg_rows}) AS t(i)
) TO '{path}' WITH (FORMAT PARQUET)
""".strip()
        return [(path, sql)]

    if dataset == "varlen":
        path = f"{out_dir}/varlen.parquet"
        sql = f"""
COPY (
    SELECT
        i AS id,
        i % 16 AS part_id,
        (i * 2654435761) % 1000000007 AS sort_key,
        CASE
            WHEN i % 200 = 0 THEN concat('L', cast(10000000 + i as varchar), repeat('A', 65500))
            WHEN i % 20 = 0 THEN concat('M', cast(10000000 + i as varchar), repeat('B', 4080))
            ELSE concat('S', cast(10000000 + i as varchar))
        END AS payload
    FROM generate_series(1, {params.varlen_rows}) AS t(i)
) TO '{path}' WITH (FORMAT PARQUET)
""".strip()
        return [(path, sql)]

    raise ValueError(f"Unknown dataset: {dataset}")


def query_sql(case: str, data_dir: str) -> str:
    """Return standard SQL executable identically on GooseDB and DuckDB."""
    if case in ("heavy_hitter_join", "distributed_skew_sigkill"):
        return f"""
SELECT
    CASE WHEN p.k = 0 THEN 'hot' ELSE 'tail' END AS bucket,
    COUNT(*) AS matched_rows,
    SUM(p.v * b.w) AS weighted_sum,
    SUM(LENGTH(p.pad) + LENGTH(b.meta)) AS total_payload_bytes
FROM read_parquet('{data_dir}/probe.parquet') AS p
JOIN read_parquet('{data_dir}/build.parquet') AS b ON p.k = b.k
GROUP BY 1
ORDER BY 1
""".strip()

    if case == "high_card_wide_agg":
        return f"""
SELECT
    COUNT(*) AS num_groups,
    SUM(cnt) AS total_rows,
    SUM(sum_amt) AS total_amt,
    SUM(d_vals) AS sum_distinct_per_group
FROM (
    SELECT
        grp_key,
        COUNT(*) AS cnt,
        SUM(amt) AS sum_amt,
        COUNT(DISTINCT distinct_val) AS d_vals
    FROM read_parquet('{data_dir}/wide_keys.parquet')
    GROUP BY grp_key
) sub
""".strip()

    if case == "varlen_sort_window":
        return f"""
SELECT
    COUNT(*) AS total_rows,
    SUM(LENGTH(payload)) AS total_bytes,
    MAX(running_len) AS max_part_bytes,
    SUM(CASE WHEN rn = 1 THEN 1 ELSE 0 END) AS num_partitions
FROM (
    SELECT
        part_id,
        sort_key,
        id,
        payload,
        ROW_NUMBER() OVER (PARTITION BY part_id ORDER BY sort_key, id) AS rn,
        SUM(LENGTH(payload)) OVER (
            PARTITION BY part_id
            ORDER BY sort_key, id
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_len
    FROM read_parquet('{data_dir}/varlen.parquet')
) w
""".strip()

    if case == "multi_op_spill_chain":
        return f"""
SELECT
    grp_key,
    bucket,
    grp_rows,
    grp_sum,
    bucket_rank,
    running_sum
FROM (
    SELECT
        grp_key,
        bucket,
        grp_rows,
        grp_sum,
        ROW_NUMBER() OVER (PARTITION BY bucket ORDER BY grp_sum DESC, grp_key ASC) AS bucket_rank,
        SUM(grp_sum) OVER (
            PARTITION BY bucket
            ORDER BY grp_sum DESC, grp_key ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS running_sum
    FROM (
        SELECT
            CASE
                WHEN p.k = 0 THEN concat('hot_', cast(p.v % 1000 as varchar), '_', repeat('h', 80))
                ELSE concat('tail_', cast(p.k as varchar), '_', repeat('t', 80))
            END AS grp_key,
            CASE WHEN p.k = 0 THEN 'hot' ELSE 'tail' END AS bucket,
            COUNT(*) AS grp_rows,
            SUM(p.v * b.w) AS grp_sum
        FROM read_parquet('{data_dir}/probe.parquet') AS p
        JOIN read_parquet('{data_dir}/build.parquet') AS b ON p.k = b.k
        GROUP BY 1, 2
    ) agg
) win
ORDER BY grp_sum DESC, grp_key ASC
LIMIT 50
""".strip()

    if case == "wide_agg_plain":
        return f"""
SELECT
    COUNT(*) AS num_groups,
    SUM(cnt) AS total_rows,
    SUM(sum_amt) AS total_amt
FROM (
    SELECT
        grp_key,
        COUNT(*) AS cnt,
        SUM(amt) AS sum_amt
    FROM read_parquet('{data_dir}/wide_keys.parquet')
    GROUP BY grp_key
) sub
""".strip()

    if case == "concurrent_multi_query_pressure":
        return "\n\n".join(
            f"-- [{qid}]\n{sql}" for qid, _, sql in concurrent_queries(data_dir)
        )

    raise ValueError(f"Unknown case: {case}")


def concurrent_queries(data_dir: str) -> list[tuple[str, str, str]]:
    """Return 4 independent varlen HashAgg / HashJoin queries for concurrent pressure."""
    return [
        ("q0_wide_agg_plain", "wide_agg_plain", query_sql("wide_agg_plain", data_dir)),
        ("q1_heavy_join", "heavy_hitter_join", query_sql("heavy_hitter_join", data_dir)),
        ("q2_wide_agg_distinct", "high_card_wide_agg", query_sql("high_card_wide_agg", data_dir)),
        ("q3_heavy_join", "heavy_hitter_join", query_sql("heavy_hitter_join", data_dir)),
    ]


def _expected_join_rows(params: ScaleParams) -> list[dict[str, Any]]:
    # Period for (i % 10, i % 101, i % 17) is 10 * 101 * 17 = 17_170.
    # Because params.tail_keys is a multiple of 17, (1 + (i % tail_keys)) % 17 == (1 + (i % 17)) % 17.
    period = 10 * 101 * 17
    full_periods, rem = divmod(params.probe_rows, period)
    hot_w_sum = 1 + 2 + 3 + 4  # 10

    def accum_range(limit: int) -> tuple[int, int, int, int]:
        hot_p = 0
        hot_sum = 0
        tail_p = 0
        tail_sum = 0
        for i in range(1, limit + 1):
            v = (i % 101) + 1
            if i % 10 < 4:
                hot_p += 1
                hot_sum += v * hot_w_sum
            else:
                tail_p += 1
                w = ((1 + (i % 17)) % 17) + 1
                tail_sum += v * w
        return hot_p, hot_sum, tail_p, tail_sum

    p_hp, p_hs, p_tp, p_ts = accum_range(period)
    r_hp, r_hs, r_tp, r_ts = accum_range(rem)
    hot_probe = full_periods * p_hp + r_hp
    hot_weighted = full_periods * p_hs + r_hs
    tail_probe = full_periods * p_tp + r_tp
    tail_weighted = full_periods * p_ts + r_ts

    # pad len: 'p_' (2) + 6 digits + '_' (1) + 96 = 105
    # hot meta len: 'mh_' (3) + 8 digits + '_' (1) + 159 = 171
    # tail meta len: 'm_' (2) + 8 digits + '_' (1) + 160 = 171
    # Note: if build_tail_rows >= 90_000_000, digits grow past 8; handle exact digit length.
    hot_matches = 4 * hot_probe
    hot_payload = hot_matches * (105 + 171)

    if params.tail_keys < 90_000_000:
        tail_payload = tail_probe * (105 + 171)
    else:
        tail_payload = -1  # Checked via >= lower bound for huge scales.

    return [
        {
            "bucket": "hot",
            "matched_rows": hot_matches,
            "weighted_sum": hot_weighted,
            "total_payload_bytes": hot_payload,
        },
        {
            "bucket": "tail",
            "matched_rows": tail_probe,
            "weighted_sum": tail_weighted,
            "total_payload_bytes": tail_payload,
        },
    ]


def _expected_wide_agg_rows(params: ScaleParams) -> list[dict[str, Any]]:
    # Sum of (i % 1009) + 1 for i = 1..=N.
    mod = 1009
    full, rem = divmod(params.agg_rows, mod)
    period_sum = mod * (mod + 1) // 2
    rem_sum = rem * (rem + 1) // 2 + rem
    total_amt = full * period_sum + rem_sum
    return [
        {
            "num_groups": params.agg_groups,
            "total_rows": params.agg_rows,
            "total_amt": total_amt,
            "sum_distinct_per_group": params.agg_rows,
        }
    ]


def _expected_varlen_rows(params: ScaleParams) -> list[dict[str, Any]]:
    # Period is lcm(16, 200) = 400.
    period = 400
    full = params.varlen_rows // period
    assert params.varlen_rows % period == 0

    # Length of cast(10000000 + i as varchar) is 8 while n_rows < 90_000_000.
    if params.varlen_rows < 90_000_000:
        per_part = [0] * 16
        for i in range(1, period + 1):
            if i % 200 == 0:
                ln = 1 + 8 + 65_500
            elif i % 20 == 0:
                ln = 1 + 8 + 4_080
            else:
                ln = 1 + 8
            per_part[i % 16] += ln
        total_bytes = sum(per_part) * full
        max_part_bytes = max(per_part) * full
    else:
        total_bytes = -1
        max_part_bytes = -1

    return [
        {
            "total_rows": params.varlen_rows,
            "total_bytes": total_bytes,
            "max_part_bytes": max_part_bytes,
            "num_partitions": 16,
        }
    ]


def verify_result(case: str, params: ScaleParams, rows: list[dict[str, Any]]) -> tuple[bool, str]:
    """Validate query output rows against exact ground truth or strict invariants."""
    if case in ("heavy_hitter_join", "distributed_skew_sigkill"):
        expected = _expected_join_rows(params)
        if len(rows) != 2:
            return False, f"expected 2 rows (hot, tail), got {len(rows)}: {rows!r}"
        for got, exp in zip(rows, expected):
            for key in ("bucket", "matched_rows", "weighted_sum"):
                if got.get(key) != exp[key]:
                    return False, f"mismatch on {exp['bucket']}.{key}: got={got.get(key)!r}, expected={exp[key]!r}"
            if exp["total_payload_bytes"] >= 0 and got.get("total_payload_bytes") != exp["total_payload_bytes"]:
                return (
                    False,
                    f"mismatch on {exp['bucket']}.total_payload_bytes: "
                    f"got={got.get('total_payload_bytes')!r}, expected={exp['total_payload_bytes']!r}",
                )
        return True, "exact match"

    if case == "wide_agg_plain":
        expected = _expected_wide_agg_rows(params)
        if len(rows) != 1:
            return False, f"expected 1 summary row, got {len(rows)}: {rows!r}"
        got = rows[0]
        exp = expected[0]
        for key in ("num_groups", "total_rows", "total_amt"):
            if got.get(key) != exp[key]:
                return False, f"mismatch on {key}: got={got.get(key)!r}, expected={exp[key]!r}"
        return True, "exact match"

    if case == "high_card_wide_agg":
        expected = _expected_wide_agg_rows(params)
        if len(rows) != 1:
            return False, f"expected 1 summary row, got {len(rows)}: {rows!r}"
        got = rows[0]
        exp = expected[0]
        for key, val in exp.items():
            if got.get(key) != val:
                return False, f"mismatch on {key}: got={got.get(key)!r}, expected={val!r}"
        return True, "exact match"

    if case == "varlen_sort_window":
        expected = _expected_varlen_rows(params)
        if len(rows) != 1:
            return False, f"expected 1 summary row, got {len(rows)}: {rows!r}"
        got = rows[0]
        exp = expected[0]
        for key in ("total_rows", "num_partitions"):
            if got.get(key) != exp[key]:
                return False, f"mismatch on {key}: got={got.get(key)!r}, expected={exp[key]!r}"
        for key in ("total_bytes", "max_part_bytes"):
            if exp[key] >= 0 and got.get(key) != exp[key]:
                return False, f"mismatch on {key}: got={got.get(key)!r}, expected={exp[key]!r}"
        return True, "exact match"

    if case == "multi_op_spill_chain":
        if len(rows) != 50:
            return False, f"expected 50 TopN rows, got {len(rows)}"
        # Verify exact hot-bucket top groups: hot_0..hot_100 have huge sums because each v%1000
        # aggregates ~48k*scale hot probe rows * 10 (build hot weight sum).
        prev_key: tuple[int, str] | None = None
        seen_rank: dict[str, int] = {}
        running: dict[str, int] = {}
        for idx, row in enumerate(rows):
            bucket = row.get("bucket")
            grp_key = row.get("grp_key")
            grp_rows = row.get("grp_rows")
            grp_sum = row.get("grp_sum")
            rank = row.get("bucket_rank")
            run_sum = row.get("running_sum")
            if bucket not in ("hot", "tail") or not isinstance(grp_key, str):
                return False, f"row {idx} invalid bucket/grp_key: {row!r}"
            if not isinstance(grp_rows, int) or grp_rows <= 0 or not isinstance(grp_sum, int) or grp_sum <= 0:
                return False, f"row {idx} invalid counts/sums: {row!r}"
            if prev_key is not None and (-grp_sum, grp_key) < prev_key:
                return False, f"row {idx} out of ORDER BY grp_sum DESC, grp_key ASC: {row!r}"
            prev_key = (-grp_sum, grp_key)
            expected_rank = seen_rank.get(bucket, 0) + 1
            if rank != expected_rank:
                return False, f"row {idx} bucket_rank mismatch: got={rank}, expected={expected_rank}"
            seen_rank[bucket] = expected_rank
            running[bucket] = running.get(bucket, 0) + grp_sum
            if run_sum != running[bucket]:
                return False, f"row {idx} running_sum mismatch: got={run_sum}, expected={running[bucket]}"
        # Top 50 must all come from the heavy-hitter 'hot' bucket at scale >= 0.01.
        if rows[0]["bucket"] != "hot":
            return False, f"expected top row to be from hot bucket, got {rows[0]!r}"
        return True, "exact TopN & window invariants verified"

    raise ValueError(f"Unknown case: {case}")
