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

"""Deterministic seeded generators and invariant evaluators for performance properties P1-P5."""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SYMMETRY_MAX_RATIO = 1.5
PARITY_MAX_RATIO = 2.0
MIN_CPU_UTILIZATION = 0.4
ROW_SCALE_MAX_RATIO = 8.0
WIDTH_SCALE_MAX_RATIO = 10.0
DEFAULT_MAX_RSS_MIB = 4096.0
DEFAULT_MAX_DUCKDB_RATIO = 2.0
DEFAULT_MAX_REGRESSION = 1.25


@dataclass(frozen=True)
class PropCase:
    """One executable SQL case belonging to a property group."""

    id: str
    property_id: str  # P1, P2, P3, P4, P5
    group: str
    name: str
    sql: str
    scale_factor: int = 1
    ordered: bool = True
    requires_parquet: bool = False
    parquet_rows: int = 0
    notes: str = ""
    meta: dict[str, Any] = field(default_factory=dict)


def _smoke_or_full(profile: str, smoke: int, full: int) -> int:
    return smoke if profile == "smoke" else full


def generate_p1_cases(profile: str, rng: random.Random) -> list[PropCase]:
    """P1: Algebraic and SQL rewrite symmetry (equivalent variants must match hash and stay <= 1.5x)."""
    fanout_n = _smoke_or_full(profile, 18, 55)
    # Deterministic seeded arithmetic shift keeps generated queries varied across seeds
    # without altering asymptotic cost.
    shift = rng.randint(1, 7)

    base_cte = (
        f"WITH nums AS (SELECT v + {shift} AS k, (v * v) AS v FROM generate_series(1, {fanout_n}) t(v)), "
        "t3 AS (SELECT a.k + b.k + c.k AS tag, a.v + b.v + c.v AS v "
        "FROM nums a JOIN nums b ON a.k < b.k JOIN nums c ON b.k < c.k)"
    )
    arith_variants = [
        ("eq-rhs-add", "e.v = t3.v + d.v", "e.v = t3.v + d.v"),
        ("eq-rhs-sub", "t3.v = e.v - d.v", "t3.v = e.v - d.v"),
        ("eq-lhs-add", "t3.v + d.v = e.v", "t3.v + d.v = e.v"),
        ("eq-lhs-sub", "e.v - t3.v = d.v", "e.v - t3.v = d.v"),
    ]
    cases: list[PropCase] = []
    for suffix, label, pred in arith_variants:
        cases.append(
            PropCase(
                id=f"p1-arith-{suffix}",
                property_id="P1",
                group="p1-arith-equijoin",
                name=f"Algebraic equi-join ({label})",
                sql=(
                    f"{base_cte} "
                    f"SELECT COUNT(*), COALESCE(SUM(t3.tag), 0) "
                    f"FROM t3 JOIN nums d ON d.k > {shift} JOIN nums e ON {pred}"
                ),
            )
        )

    small_n = _smoke_or_full(profile, 2_000, 100_000)
    large_n = _smoke_or_full(profile, 20_000, 2_000_000)
    mod_k = rng.randint(50, 200)
    commute_cte = (
        f"WITH a AS (SELECT v AS k, (v * 3) % {mod_k} AS x FROM generate_series(1, {small_n}) t(v)), "
        f"b AS (SELECT (v % {small_n}) + 1 AS k, (v * 7) % {mod_k} AS y FROM generate_series(1, {large_n}) t(v))"
    )
    cases.extend(
        [
            PropCase(
                id="p1-commute-small-large",
                property_id="P1",
                group="p1-join-commute",
                name="Hash join side order (small JOIN large)",
                sql=f"{commute_cte} SELECT COUNT(*), SUM(a.x + b.y) FROM a INNER JOIN b ON a.k = b.k",
            ),
            PropCase(
                id="p1-commute-large-small",
                property_id="P1",
                group="p1-join-commute",
                name="Hash join side order (large JOIN small)",
                sql=f"{commute_cte} SELECT COUNT(*), SUM(a.x + b.y) FROM b INNER JOIN a ON b.k = a.k",
            ),
        ]
    )

    tri_n = _smoke_or_full(profile, 10_000, 500_000)
    tri_cte = (
        f"WITH a AS (SELECT v AS k, v % 17 AS av FROM generate_series(1, {tri_n}) t(v)), "
        f"b AS (SELECT v AS k, v % 19 AS bv FROM generate_series(1, {tri_n}) t(v)), "
        f"c AS (SELECT v AS k, v % 23 AS cv FROM generate_series(1, {tri_n}) t(v))"
    )
    cases.extend(
        [
            PropCase(
                id="p1-join-comma",
                property_id="P1",
                group="p1-comma-vs-explicit",
                name="3-way comma join with WHERE predicates",
                sql=(
                    f"{tri_cte} SELECT COUNT(*), SUM(a.av + b.bv + c.cv) "
                    "FROM a, b, c WHERE a.k = b.k AND b.k = c.k AND a.av < 10"
                ),
            ),
            PropCase(
                id="p1-join-explicit",
                property_id="P1",
                group="p1-comma-vs-explicit",
                name="3-way explicit INNER JOIN ON",
                sql=(
                    f"{tri_cte} SELECT COUNT(*), SUM(a.av + b.bv + c.cv) "
                    "FROM a INNER JOIN b ON a.k = b.k INNER JOIN c ON b.k = c.k WHERE a.av < 10"
                ),
            ),
            PropCase(
                id="p1-pred-in-on",
                property_id="P1",
                group="p1-on-vs-where",
                name="Filter predicate inside JOIN ON",
                sql=(
                    f"{tri_cte} SELECT COUNT(*), SUM(a.av + b.bv) "
                    "FROM a INNER JOIN b ON a.k = b.k AND a.av < 8 AND b.bv < 9"
                ),
            ),
            PropCase(
                id="p1-pred-in-where",
                property_id="P1",
                group="p1-on-vs-where",
                name="Filter predicate inside WHERE",
                sql=(
                    f"{tri_cte} SELECT COUNT(*), SUM(a.av + b.bv) "
                    "FROM a INNER JOIN b ON a.k = b.k WHERE a.av < 8 AND b.bv < 9"
                ),
            ),
        ]
    )

    semi_n = _smoke_or_full(profile, 20_000, 1_000_000)
    semi_sub = _smoke_or_full(profile, 5_000, 200_000)
    semi_cte = (
        f"WITH a AS (SELECT v AS k, v % 31 AS av FROM generate_series(1, {semi_n}) t(v)), "
        f"b AS (SELECT v * 2 AS k FROM generate_series(1, {semi_sub}) t(v))"
    )
    cases.extend(
        [
            PropCase(
                id="p1-semi-in",
                property_id="P1",
                group="p1-in-vs-exists",
                name="Semi-join via IN (SELECT ...)",
                sql=f"{semi_cte} SELECT COUNT(*), SUM(a.av) FROM a WHERE a.k IN (SELECT b.k FROM b)",
            ),
            PropCase(
                id="p1-semi-exists",
                property_id="P1",
                group="p1-in-vs-exists",
                name="Semi-join via EXISTS (...)",
                sql=(
                    f"{semi_cte} SELECT COUNT(*), SUM(a.av) FROM a "
                    "WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k)"
                ),
            ),
        ]
    )
    return cases


def generate_p2_cases(profile: str, rng: random.Random) -> list[PropCase]:
    """P2: Sibling operator parity within identical distributions (max/min <= 2.0x)."""
    agg_n = _smoke_or_full(profile, 100_000, 10_000_000)
    modulus = rng.choice([50_003, 100_003, 250_007]) if profile == "full" else rng.choice([1_009, 2_003])
    cases: list[PropCase] = []

    for fn in ("COUNT", "SUM", "AVG", "MIN", "MAX"):
        cases.append(
            PropCase(
                id=f"p2-distinct-{fn.lower()}",
                property_id="P2",
                group="p2-distinct-agg",
                name=f"{fn}(DISTINCT v) on {agg_n:,} rows",
                sql=f"SELECT {fn}(DISTINCT (v % {modulus})) FROM generate_series(1, {agg_n}) t(v)",
            )
        )

    set_n = _smoke_or_full(profile, 50_000, 5_000_000)
    set_mid = set_n // 2
    for op_id, sql_op, grp in [
        ("union", "UNION", "p2-set-distinct"),
        ("intersect", "INTERSECT", "p2-set-distinct"),
        ("except", "EXCEPT", "p2-set-distinct"),
        ("union-all", "UNION ALL", "p2-set-all"),
        ("intersect-all", "INTERSECT ALL", "p2-set-all"),
        ("except-all", "EXCEPT ALL", "p2-set-all"),
    ]:
        cases.append(
            PropCase(
                id=f"p2-set-{op_id}",
                property_id="P2",
                group=grp,
                name=f"Set op {sql_op} on {set_n:,} rows",
                sql=(
                    f"SELECT COUNT(*), COALESCE(SUM(v), 0) FROM ("
                    f"SELECT v FROM generate_series(1, {set_n}) a(v) "
                    f"{sql_op} "
                    f"SELECT v FROM generate_series({set_mid}, {set_n + set_mid}) b(v)"
                    ") u"
                ),
            )
        )

    win_n = _smoke_or_full(profile, 50_000, 2_000_000)
    for w_id, w_expr in [
        ("sum", "SUM(v) OVER (ORDER BY v)"),
        ("count", "COUNT(v) OVER (ORDER BY v)"),
        ("avg", "AVG(v) OVER (ORDER BY v)"),
        ("row-number", "ROW_NUMBER() OVER (ORDER BY v)"),
        ("lag", "COALESCE(LAG(v) OVER (ORDER BY v), 0)"),
        ("lead", "COALESCE(LEAD(v) OVER (ORDER BY v), 0)"),
    ]:
        cases.append(
            PropCase(
                id=f"p2-win-{w_id}",
                property_id="P2",
                group="p2-window-functions",
                name=f"Window {w_id} on {win_n:,} rows",
                sql=(
                    f"SELECT COUNT(*), SUM(w) FROM ("
                    f"SELECT {w_expr} AS w FROM generate_series(1, {win_n}) t(v)"
                    ") sub"
                ),
            )
        )
    return cases


def generate_p3_cases(
    profile: str,
    rng: random.Random,
    parquet_path: Path | None = None,
) -> list[PropCase]:
    """P3: Multi-core parallelism utilization (cpu_avg >= 0.4 * threads in full profile)."""
    scan_n = _smoke_or_full(profile, 200_000, 10_000_000)
    fanout_n = _smoke_or_full(profile, 25, 130)  # C(130, 3) = 357,760 >= 250k intermediate rows
    pq_rows = _smoke_or_full(profile, 100_000, 10_000_000)
    salt = rng.randint(3, 19)
    pq_uri = str(parquet_path) if parquet_path is not None else "single_file_p3.parquet"
    pq_uri_esc = pq_uri.replace("'", "''")

    return [
        PropCase(
            id="p3-scan-10m",
            property_id="P3",
            group="p3-parallelism",
            name=f"Zero-I/O scan+agg ({scan_n:,} rows)",
            sql=(
                f"SELECT COUNT(*), SUM(v), SUM((v * {salt}) % 997) "
                f"FROM generate_series(1, {scan_n}) t(v) WHERE (v % 13) <> 0"
            ),
        ),
        PropCase(
            id="p3-fanout-250k",
            property_id="P3",
            group="p3-parallelism",
            name=f"Small-input 3-way fanout (N={fanout_n})",
            sql=(
                f"WITH s AS (SELECT v, (v * {salt}) % 97 AS x FROM generate_series(1, {fanout_n}) t(v)) "
                "SELECT (a.x + b.x + c.x) % 31 AS grp, COUNT(*), SUM(a.v + b.v + c.v) "
                "FROM s a JOIN s b ON a.v < b.v JOIN s c ON b.v < c.v "
                "GROUP BY grp ORDER BY grp"
            ),
        ),
        PropCase(
            id="p3-single-parquet",
            property_id="P3",
            group="p3-parallelism",
            name=f"Single-file Parquet parallel scan ({pq_rows:,} rows)",
            sql=(
                f"SELECT grp, COUNT(*), SUM(val) "
                f"FROM read_parquet('{pq_uri_esc}') "
                "WHERE val > 0 GROUP BY grp ORDER BY grp"
            ),
            requires_parquet=True,
            parquet_rows=pq_rows,
        ),
    ]


def build_wide_schema_sql(width: int) -> str:
    """Build deterministic CREATE TEMP TABLE + INSERT + SELECT SQL with `width` INT columns."""
    cols = ", ".join(f"c{i} INT" for i in range(1, width + 1))
    vals = ", ".join(str(i % 97) for i in range(1, width + 1))
    return (
        f"CREATE TEMP TABLE wide_{width} ({cols}); "
        f"INSERT INTO wide_{width} VALUES ({vals}); "
        f"SELECT c1, c{width // 2}, c{width} FROM wide_{width};"
    )


def generate_p4_cases(
    profile: str,
    rng: random.Random,
    *,
    max_width: int | None = None,
) -> list[PropCase]:
    """P4: Sub-quadratic row scaling (N -> 4N) and schema-width scaling (256 -> 16k/32k) + bounded RSS."""
    _ = rng
    base_n = _smoke_or_full(profile, 50_000, 1_000_000)
    cases: list[PropCase] = []
    for factor in (1, 4):
        n = base_n * factor
        cases.append(
            PropCase(
                id=f"p4-rows-{factor}x",
                property_id="P4",
                group="p4-row-scaling",
                name=f"Row scaling {factor}x ({n:,} rows)",
                sql=(
                    f"SELECT v % 1024 AS k, COUNT(*), SUM(v) "
                    f"FROM generate_series(1, {n}) t(v) GROUP BY k ORDER BY k LIMIT 10"
                ),
                scale_factor=factor,
            )
        )

    default_max = 1024 if profile == "smoke" else 16384
    cap = max_width if max_width is not None else default_max
    widths = [w for w in (256, 1024, 4096, 16384, 32768) if w <= cap]
    if not widths:
        widths = [256]
    for w in widths:
        cases.append(
            PropCase(
                id=f"p4-width-{w}",
                property_id="P4",
                group="p4-width-scaling",
                name=f"Wide schema DDL+INSERT+SELECT ({w} cols)",
                sql=build_wide_schema_sql(w),
                scale_factor=w,
            )
        )
    return cases


def generate_all_cases(
    profile: str,
    seed: int = 2026,
    *,
    properties: set[str] | None = None,
    parquet_path: Path | None = None,
    max_width: int | None = None,
) -> list[PropCase]:
    """Generate the deterministic property-based benchmark suite for the selected profile and seed."""
    rng = random.Random(seed)
    want = {p.upper() for p in properties} if properties else {"P1", "P2", "P3", "P4", "P5"}
    cases: list[PropCase] = []
    if "P1" in want or "P5" in want:
        cases.extend(generate_p1_cases(profile, rng))
    if "P2" in want or "P5" in want:
        cases.extend(generate_p2_cases(profile, rng))
    if "P3" in want:
        cases.extend(generate_p3_cases(profile, rng, parquet_path=parquet_path))
    if "P4" in want:
        cases.extend(generate_p4_cases(profile, rng, max_width=max_width))
    # Deduplicate if P5 was combined with P1/P2.
    deduped: list[PropCase] = []
    seen: set[str] = set()
    for c in cases:
        if c.id not in seen:
            seen.add(c.id)
            deduped.append(c)
    return deduped


def subquadratic_step_limit(step_factor: float, base_4x_limit: float) -> float:
    """Compute a strictly sub-quadratic latency ratio cap for step size `step_factor`.

    For a 4x scale step (quadratic = 16x), returns `base_4x_limit` (8.0 for rows, 10.0 for width).
    For smaller steps such as 2x (16384 -> 32768, quadratic = 4x), scales proportionally below
    `step_factor**2` so quadratic blowups are still caught cleanly.
    """
    if step_factor <= 1.0:
        return base_4x_limit
    if step_factor >= 4.0:
        return base_4x_limit * ((step_factor / 4.0) ** 2)
    # Keep strictly below quadratic (step_factor**2) while giving linear scaling headroom.
    quadratic = step_factor**2
    ratio_4x_frac = min(0.75, base_4x_limit / 16.0)
    return round(max(step_factor * 1.4, quadratic * ratio_4x_frac), 2)


def evaluate_invariants(
    records: list[dict[str, Any]],
    case_index: dict[str, PropCase],
    *,
    profile: str,
    threads: int,
    max_rss_mib: float = DEFAULT_MAX_RSS_MIB,
    max_duckdb_ratio: float = DEFAULT_MAX_DUCKDB_RATIO,
    max_regression: float = DEFAULT_MAX_REGRESSION,
) -> None:
    """Attach P1-P5 invariant assertions to case records in-place and mark violations failed."""
    # Snapshot execution-succeeded cases up front so invariant failures in P1-P4 never
    # suppress P5 checks or drop intermediate points from P4 scaling chains.
    exec_ok_ids = {r["id"] for r in records if r["status"] == "ok"}

    by_group: dict[str, list[dict[str, Any]]] = {}
    for rec in records:
        by_group.setdefault(rec["group"], []).append(rec)

    def add_assertion(rec: dict[str, Any], name: str, passed: bool, detail: str) -> None:
        rec["assertions"].append({"name": name, "passed": passed, "detail": detail})
        if not passed:
            rec["status"] = "failed"
            prefix = f"{rec['notes']}; " if rec["notes"] else ""
            rec["notes"] = f"{prefix}{name}: {detail}"

    # P1: exact result-hash equality + slow/fast latency ratio <= 1.5x per equivalence group.
    for group, group_recs in by_group.items():
        if not group.startswith("p1-"):
            continue
        ok_recs = [r for r in group_recs if r["id"] in exec_ok_ids]
        if len(ok_recs) < 2:
            continue
        hashes = {r["result_hash"] for r in ok_recs}
        hash_ok = len(hashes) == 1
        latencies = [float(r["median_ms"]) for r in ok_recs]
        min_ms = min(latencies)
        max_ms = max(latencies)
        ratio = max_ms / min_ms if min_ms > 0.0 else float("inf")
        # In smoke mode tiny sub-20ms queries are dominated by process startup noise;
        # still check exact hash equivalence and record ratio transparently.
        ratio_ok = True if profile == "smoke" else (ratio <= SYMMETRY_MAX_RATIO)
        for rec in ok_recs:
            add_assertion(
                rec,
                "p1_hash_equivalence",
                hash_ok,
                f"group={group} unique_hashes={sorted(hashes)}",
            )
            add_assertion(
                rec,
                "p1_symmetry_ratio",
                ratio_ok,
                f"group={group} slow/fast={ratio:.2f}x (limit {SYMMETRY_MAX_RATIO:.2f}x, profile={profile})",
            )

    # P2: sibling operator parity <= 2.0x within each family.
    for group, group_recs in by_group.items():
        if not group.startswith("p2-"):
            continue
        ok_recs = [r for r in group_recs if r["id"] in exec_ok_ids]
        if len(ok_recs) < 2:
            continue
        latencies = [float(r["median_ms"]) for r in ok_recs]
        min_ms = min(latencies)
        max_ms = max(latencies)
        ratio = max_ms / min_ms if min_ms > 0.0 else float("inf")
        ratio_ok = True if profile == "smoke" else (ratio <= PARITY_MAX_RATIO)
        for rec in ok_recs:
            add_assertion(
                rec,
                "p2_sibling_parity",
                ratio_ok,
                f"group={group} slow/fast={ratio:.2f}x (limit {PARITY_MAX_RATIO:.2f}x, profile={profile})",
            )

    # P3: parallelism utilization >= 0.4 * threads (full profile).
    min_cores = MIN_CPU_UTILIZATION * threads
    for rec in by_group.get("p3-parallelism", []):
        if rec["id"] not in exec_ok_ids:
            continue
        cpu = float(rec["cpu_avg_cores"])
        cpu_ok = (cpu >= min_cores) if profile == "full" else (cpu >= 0.0)
        add_assertion(
            rec,
            "p3_cpu_utilization",
            cpu_ok,
            f"cpu_avg={cpu:.2f} cores (min {min_cores:.2f} on {threads} threads, profile={profile})",
        )

    # P4: sub-quadratic row & width scaling + bounded RSS.
    for rec in records:
        if not rec["group"].startswith("p4-") or rec["id"] not in exec_ok_ids:
            continue
        rss = float(rec["peak_rss_mib"])
        add_assertion(
            rec,
            "p4_bounded_rss",
            rss <= max_rss_mib,
            f"peak_rss={rss:.1f} MiB (limit {max_rss_mib:.0f} MiB)",
        )

    for group, base_4x in (
        ("p4-row-scaling", ROW_SCALE_MAX_RATIO),
        ("p4-width-scaling", WIDTH_SCALE_MAX_RATIO),
    ):
        ok_recs = sorted(
            [r for r in by_group.get(group, []) if r["id"] in exec_ok_ids],
            key=lambda r: case_index[r["id"]].scale_factor if r["id"] in case_index else 1,
        )
        for prev, curr in zip(ok_recs, ok_recs[1:]):
            prev_scale = case_index[prev["id"]].scale_factor if prev["id"] in case_index else 1
            curr_scale = case_index[curr["id"]].scale_factor if curr["id"] in case_index else 4
            step_factor = curr_scale / prev_scale if prev_scale > 0 else 4.0
            limit = subquadratic_step_limit(step_factor, base_4x)
            p_ms = float(prev["median_ms"])
            c_ms = float(curr["median_ms"])
            step_ratio = c_ms / p_ms if p_ms > 0.0 else float("inf")
            passed = True if profile == "smoke" else (step_ratio <= limit)
            add_assertion(
                curr,
                "p4_subquadratic_scaling",
                passed,
                f"{prev['id']} -> {curr['id']} ({step_factor:.1f}x step) ratio={step_ratio:.2f}x (limit {limit:.2f}x, profile={profile})",
            )

    # P5: DuckDB reference envelope & baseline regression gate (always runs on exec_ok_ids).
    for rec in records:
        if rec["id"] not in exec_ok_ids:
            continue
        if rec["hash_match"] is False:
            add_assertion(
                rec,
                "p5_duckdb_hash_match",
                False,
                f"goose={rec['result_hash']} vs duckdb={rec['duckdb_hash']}",
            )
        if rec["ratio_vs_duckdb"] is not None:
            ratio = float(rec["ratio_vs_duckdb"])
            ok_duck = True if profile == "smoke" else (ratio <= max_duckdb_ratio)
            add_assertion(
                rec,
                "p5_duckdb_envelope",
                ok_duck,
                f"goose/duckdb={ratio:.2f}x (limit {max_duckdb_ratio:.2f}x, profile={profile})",
            )
        if rec["ratio_vs_baseline"] is not None:
            ratio = float(rec["ratio_vs_baseline"])
            ok_base = ratio <= max_regression
            add_assertion(
                rec,
                "p5_baseline_regression",
                ok_base,
                f"current/baseline={ratio:.2f}x (limit {max_regression:.2f}x)",
            )
