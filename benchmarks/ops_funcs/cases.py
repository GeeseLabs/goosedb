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

"""Deterministic per-operator and per-function benchmark cases.

Every case reads only `generate_series`, so the suite needs no data files and
every result is reproducible on any machine. Each case pins the exact result
it must return: a fast wrong answer is a failure, not a win.

`rows` is the number of input rows the query reads (both sides for joins and
set operations; candidate pairs for the cross join). `bytes` is the logical
input size: eight bytes per INT64 series value read. `expected` lists the result rows. Floating-point columns compare
with a relative tolerance of `FLOAT_RELATIVE_TOLERANCE` because parallel
drivers add terms in an arbitrary order; `approx` widens one case's tolerance
for an estimating aggregate.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

FLOAT_RELATIVE_TOLERANCE = 1e-9

# Input sizes. Small enough that the whole suite finishes in about a minute
# on a 16 vCPU machine, large enough that every case runs well past the
# fixed per-query overhead.
M = 1_000_000
N_SCAN = 100 * M
N_OP = 10 * M
N_FN = 5 * M
N_FN_HEAVY = 2 * M
INT64_BYTES = 8

TS0 = "TIMESTAMP '2020-01-01 00:00:00'"
TS_MID = "TIMESTAMP '2020-01-15 00:00:00'"


@dataclass(frozen=True)
class Case:
    id: str
    kind: str
    category: str
    name: str
    sql: str
    rows: int
    expected: list[list[Any]]
    notes: str = ""
    approx: float | None = None
    input_bytes: int | None = None

    @property
    def bytes(self) -> int:
        if self.input_bytes is not None:
            return self.input_bytes
        return self.rows * INT64_BYTES


def _series(n: int, alias: str = "t", column: str = "value") -> str:
    return f"generate_series(1, {n}) {alias}({column})"


def _str(column: str = "value") -> str:
    return f"CAST({column} AS VARCHAR)"


OPERATORS: tuple[Case, ...] = (
    # Scan & Filter
    Case(
        id="op-scan-series-sum",
        kind="operator",
        category="Scan & Filter",
        name="Series scan + SUM, 100M rows",
        sql=f"SELECT sum(value) FROM {_series(N_SCAN)}",
        rows=N_SCAN,
        expected=[[5000000050000000]],
        notes="Raw scan throughput of a generated INT64 column",
    ),
    Case(
        id="op-filter-selective-1pct",
        kind="operator",
        category="Scan & Filter",
        name="Filter, 1% selectivity, 10M rows",
        sql=f"SELECT count(*), sum(value) FROM {_series(N_OP)} WHERE value % 100 = 7",
        rows=N_OP,
        expected=[[100000, 499995700000]],
    ),
    Case(
        id="op-filter-selective-50pct",
        kind="operator",
        category="Scan & Filter",
        name="Filter, 50% selectivity, 10M rows",
        sql=f"SELECT count(*), sum(value) FROM {_series(N_OP)} WHERE value % 2 = 0",
        rows=N_OP,
        expected=[[5000000, 25000005000000]],
    ),
    Case(
        id="op-project-arithmetic",
        kind="operator",
        category="Scan & Filter",
        name="Dense integer arithmetic projection, 10M rows",
        sql=(
            "SELECT sum(value * 3 + (value % 7) * (value % 11) - value % 13) "
            f"FROM {_series(N_OP)}"
        ),
        rows=N_OP,
        expected=[[150000105000002]],
    ),
    # HashJoin
    Case(
        id="op-join-pk-1to1",
        kind="operator",
        category="HashJoin",
        name="Equi-join on unique keys, 5M x 5M",
        sql=(
            "SELECT count(*), sum(a.value) "
            f"FROM {_series(5 * M, 'a')} JOIN {_series(5 * M, 'b')} ON a.value = b.value"
        ),
        rows=10 * M,
        expected=[[5000000, 12500002500000]],
    ),
    Case(
        id="op-join-1toN-dimension",
        kind="operator",
        category="HashJoin",
        name="Fact-to-dimension join, 10M x 1K",
        sql=(
            "SELECT count(*), sum(f.value) "
            f"FROM {_series(N_OP, 'f')} JOIN generate_series(0, 999) d(k) ON f.value % 1000 = d.k"
        ),
        rows=N_OP + 1000,
        expected=[[10000000, 50000005000000]],
        notes="Small build side, every probe row matches exactly one key",
    ),
    Case(
        id="op-join-semi-in",
        kind="operator",
        category="HashJoin",
        name="Semi join (IN subquery), 10M x 500K",
        sql=(
            f"SELECT count(*) FROM {_series(N_OP, 'f')} "
            "WHERE value IN (SELECT k * 10 FROM generate_series(1, 500000) d(k))"
        ),
        rows=N_OP + 500_000,
        expected=[[500000]],
    ),
    Case(
        id="op-join-anti-not-exists",
        kind="operator",
        category="HashJoin",
        name="Anti join (NOT EXISTS), 10M x 500K",
        sql=(
            f"SELECT count(*) FROM {_series(N_OP, 'f')} "
            "WHERE NOT EXISTS (SELECT 1 FROM generate_series(1, 500000) d(k) WHERE d.k * 10 = f.value)"
        ),
        rows=N_OP + 500_000,
        expected=[[9500000]],
    ),
    # CrossJoin
    Case(
        id="op-crossjoin-residual",
        kind="operator",
        category="CrossJoin",
        name="Cross join of small inputs + residual filter, 4K x 4K",
        sql=(
            "SELECT count(*) FROM generate_series(1, 4000) a(x) "
            "CROSS JOIN generate_series(1, 4000) b(y) WHERE (x + y) % 7 = 0"
        ),
        rows=16 * M,
        input_bytes=8000 * INT64_BYTES,
        expected=[[2285713]],
        notes="8K input rows expand to 16M candidate pairs; rows counts the pairs",
    ),
    # SetOps
    Case(
        id="op-setop-intersect",
        kind="operator",
        category="SetOps",
        name="INTERSECT, 10M x 10M",
        sql=(
            f"SELECT count(*) FROM (SELECT value FROM {_series(N_OP)} "
            f"INTERSECT SELECT value * 2 FROM {_series(N_OP)}) s"
        ),
        rows=2 * N_OP,
        expected=[[5000000]],
    ),
    Case(
        id="op-setop-except",
        kind="operator",
        category="SetOps",
        name="EXCEPT, 10M x 10M",
        sql=(
            f"SELECT count(*) FROM (SELECT value FROM {_series(N_OP)} "
            f"EXCEPT SELECT value * 2 FROM {_series(N_OP)}) s"
        ),
        rows=2 * N_OP,
        expected=[[5000000]],
    ),
    Case(
        id="op-setop-union-all",
        kind="operator",
        category="SetOps",
        name="UNION ALL, 10M + 10M",
        sql=(
            f"SELECT count(*), sum(v) FROM (SELECT value v FROM {_series(N_OP)} "
            f"UNION ALL SELECT value FROM {_series(N_OP)}) s"
        ),
        rows=2 * N_OP,
        expected=[[20000000, 100000010000000]],
    ),
    Case(
        id="op-setop-union-distinct",
        kind="operator",
        category="SetOps",
        name="UNION (distinct), 10M + 10M",
        sql=(
            f"SELECT count(*) FROM (SELECT value % 5000000 v FROM {_series(N_OP)} "
            f"UNION SELECT value FROM {_series(N_OP)}) s"
        ),
        rows=2 * N_OP,
        expected=[[10000001]],
    ),
    # Aggregate
    Case(
        id="op-agg-global-sum-min-max",
        kind="operator",
        category="Aggregate",
        name="Global SUM / MIN / MAX, 10M rows",
        sql=f"SELECT sum(value), min(value), max(value) FROM {_series(N_OP)}",
        rows=N_OP,
        expected=[[50000005000000, 1, 10000000]],
    ),
    Case(
        id="op-agg-group-by-low-card",
        kind="operator",
        category="Aggregate",
        name="GROUP BY, 16 groups, 10M rows",
        sql=(
            "SELECT count(*), sum(s) FROM "
            f"(SELECT value % 16 g, sum(value) s FROM {_series(N_OP)} GROUP BY 1) x"
        ),
        rows=N_OP,
        expected=[[16, 50000005000000]],
    ),
    Case(
        id="op-agg-group-by-high-card",
        kind="operator",
        category="Aggregate",
        name="GROUP BY, 2M groups, 10M rows",
        sql=(
            "SELECT count(*), sum(s) FROM "
            f"(SELECT value % 2000000 g, sum(value) s FROM {_series(N_OP)} GROUP BY 1) x"
        ),
        rows=N_OP,
        expected=[[2000000, 50000005000000]],
    ),
    Case(
        id="op-agg-count-distinct-int",
        kind="operator",
        category="Aggregate",
        name="COUNT(DISTINCT int64), 10M unique keys",
        sql=f"SELECT count(DISTINCT value) FROM {_series(N_OP)}",
        rows=N_OP,
        expected=[[10000000]],
    ),
    Case(
        id="op-agg-count-distinct-grouped",
        kind="operator",
        category="Aggregate",
        name="Grouped COUNT(DISTINCT), 100 groups, 10M rows",
        sql=(
            "SELECT count(*), sum(c) FROM "
            f"(SELECT value % 100 g, count(DISTINCT value % 100000) c FROM {_series(N_OP)} GROUP BY 1) x"
        ),
        rows=N_OP,
        expected=[[100, 100000]],
    ),
    # Sort & TopN
    Case(
        id="op-sort-full",
        kind="operator",
        category="Sort & TopN",
        name="Full ORDER BY of 10M shuffled keys",
        sql=(
            "SELECT v FROM (SELECT (value * 7919) % 10000019 v "
            f"FROM {_series(N_OP)}) x ORDER BY v LIMIT 1 OFFSET 9999999"
        ),
        rows=N_OP,
        expected=[[10000018]],
        notes="Reading the last row of the ordered output forces a complete sort",
    ),
    Case(
        id="op-topn-limit-100",
        kind="operator",
        category="Sort & TopN",
        name="ORDER BY ... LIMIT 100 (TopN), 10M rows",
        sql=(
            "SELECT sum(v) FROM (SELECT (value * 7919) % 10000019 v "
            f"FROM {_series(N_OP)} ORDER BY v DESC LIMIT 100) x"
        ),
        rows=N_OP,
        expected=[[999996850]],
    ),
    # Window
    Case(
        id="op-window-running-sum",
        kind="operator",
        category="Window",
        name="SUM(v) OVER (ORDER BY v), 10M rows",
        sql=f"SELECT max(s) FROM (SELECT sum(value) OVER (ORDER BY value) s FROM {_series(N_OP)}) x",
        rows=N_OP,
        expected=[[50000005000000]],
        notes="Running total over one unpartitioned ordered frame",
    ),
    Case(
        id="op-window-row-number-partitioned",
        kind="operator",
        category="Window",
        name="ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...), 1K partitions",
        sql=(
            "SELECT count(*), sum(r) FROM (SELECT row_number() OVER "
            f"(PARTITION BY value % 1000 ORDER BY value) r FROM {_series(N_OP)}) x"
        ),
        rows=N_OP,
        expected=[[10000000, 50005000000]],
    ),
)


FUNCTIONS: tuple[Case, ...] = (
    # String
    Case(
        id="fn-str-substr",
        kind="function",
        category="String",
        name="substr, 5M rows",
        sql=f"SELECT sum(length(substr({_str()}, 2, 3))) FROM {_series(N_FN)}",
        rows=N_FN,
        expected=[[14998893]],
    ),
    Case(
        id="fn-str-lower-upper",
        kind="function",
        category="String",
        name="lower(upper(s)), 5M rows",
        sql=f"SELECT sum(length(lower(upper('Goose_' || {_str()})))) FROM {_series(N_FN)}",
        rows=N_FN,
        expected=[[63888896]],
    ),
    Case(
        id="fn-str-concat",
        kind="function",
        category="String",
        name="concat of four arguments, 5M rows",
        sql=(
            f"SELECT sum(length(concat('k', {_str()}, '_', {_str('value % 97')}))) "
            f"FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[53373427]],
    ),
    Case(
        id="fn-str-split-part",
        kind="function",
        category="String",
        name="split_part, 5M rows",
        sql=(
            f"SELECT sum(length(split_part('a_' || {_str()} || '_z', '_', 2))) "
            f"FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[33888896]],
    ),
    Case(
        id="fn-str-like-contains",
        kind="function",
        category="String",
        name="LIKE '%42%', 5M rows",
        sql=f"SELECT count(*) FROM {_series(N_FN)} WHERE ('user_' || {_str()}) LIKE '%42%'",
        rows=N_FN,
        expected=[[343035]],
    ),
    Case(
        id="fn-str-ilike-prefix",
        kind="function",
        category="String",
        name="ILIKE 'USER_1%', 5M rows",
        sql=f"SELECT count(*) FROM {_series(N_FN)} WHERE ('User_' || {_str()}) ILIKE 'USER_1%'",
        rows=N_FN,
        expected=[[1111111]],
    ),
    # Regex
    Case(
        id="fn-regex-matches",
        kind="function",
        category="Regex",
        name="regexp_matches, anchored pattern, 2M rows",
        sql=(
            f"SELECT count(*) FROM {_series(N_FN_HEAVY)} "
            f"WHERE regexp_matches({_str()}, '^1[0-9]*7$')"
        ),
        rows=N_FN_HEAVY,
        expected=[[111111]],
    ),
    Case(
        id="fn-regex-replace",
        kind="function",
        category="Regex",
        name="regexp_replace with capture groups, 2M rows",
        sql=(
            f"SELECT sum(CAST(regexp_replace({_str()}, '([0-9])([0-9])', '\\2\\1', 'g') AS BIGINT)) "
            f"FROM {_series(N_FN_HEAVY)}"
        ),
        rows=N_FN_HEAVY,
        expected=[[5109090109095]],
        notes="Swaps adjacent digit pairs; the sum checks every back-reference",
    ),
    # Date/Time
    Case(
        id="fn-dt-date-trunc",
        kind="function",
        category="Date/Time",
        name="date_trunc('day', ts), 5M rows",
        sql=(
            "SELECT count(DISTINCT date_trunc('day', "
            f"date_add('minute', value, {TS0}))) FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[3473]],
    ),
    Case(
        id="fn-dt-extract",
        kind="function",
        category="Date/Time",
        name="extract(hour FROM ts), 5M rows",
        sql=(
            f"SELECT sum(extract(hour FROM date_add('minute', value, {TS0}))) "
            f"FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[57497025]],
    ),
    Case(
        id="fn-dt-date-add-diff",
        kind="function",
        category="Date/Time",
        name="date_add + date_diff timestamp arithmetic, 5M rows",
        sql=(
            f"SELECT sum(date_diff('day', {TS0}, date_add('minute', value, {TS0}))) "
            f"FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[8678059152]],
    ),
    Case(
        id="fn-dt-parse-timestamp",
        kind="function",
        category="Date/Time",
        name="CAST(string AS TIMESTAMP) parsing, 2M rows",
        sql=(
            f"SELECT count(*) FROM {_series(N_FN_HEAVY)} WHERE CAST('2020-01-' || "
            f"lpad({_str('value % 28 + 1')}, 2, '0') || ' 12:00:00' AS TIMESTAMP) > {TS_MID}"
        ),
        rows=N_FN_HEAVY,
        expected=[[999995]],
    ),
    Case(
        id="fn-dt-strptime",
        kind="function",
        category="Date/Time",
        name="strptime with a format string, 2M rows",
        sql=(
            f"SELECT count(*) FROM {_series(N_FN_HEAVY)} WHERE strptime('2020-01-' || "
            f"lpad({_str('value % 28 + 1')}, 2, '0'), '%Y-%m-%d') > {TS_MID}"
        ),
        rows=N_FN_HEAVY,
        expected=[[928566]],
    ),
    # JSON
    Case(
        id="fn-json-extract-path",
        kind="function",
        category="JSON",
        name="json_extract nested path, 2M rows",
        sql=(
            "SELECT sum(length(CAST(json_extract("
            f"'{{\"a\":{{\"b\":\"' || {_str()} || '\"}}}}', '$.a.b') AS VARCHAR))) FROM {_series(N_FN_HEAVY)}"
        ),
        rows=N_FN_HEAVY,
        expected=[[12888896]],
    ),
    Case(
        id="fn-json-arrow-nested",
        kind="function",
        category="JSON",
        name="Nested subscript field access, 2M rows",
        sql=(
            "SELECT sum(length(CAST(parse_json("
            f"'{{\"a\":{{\"b\":\"' || {_str()} || '\"}}}}')['a']['b'] AS VARCHAR))) FROM {_series(N_FN_HEAVY)}"
        ),
        rows=N_FN_HEAVY,
        expected=[[12888896]],
    ),
    # Cast & Math
    Case(
        id="fn-cast-int-string-roundtrip",
        kind="function",
        category="Cast & Math",
        name="CAST int -> string -> int, 5M rows",
        sql=f"SELECT sum(CAST({_str()} AS BIGINT)) FROM {_series(N_FN)}",
        rows=N_FN,
        expected=[[12500002500000]],
    ),
    Case(
        id="fn-cast-float-decimal",
        kind="function",
        category="Cast & Math",
        name="CAST int -> double -> decimal, 5M rows",
        sql=f"SELECT sum(CAST(CAST(value AS DOUBLE) / 4 AS DECIMAL(18,2))) FROM {_series(N_FN)}",
        rows=N_FN,
        expected=[["3125000625000.00"]],
    ),
    Case(
        id="fn-math-bitwise",
        kind="function",
        category="Cast & Math",
        name="abs and bitwise &, |, #, >>, 5M rows",
        sql=(
            "SELECT sum(abs(value - 5000000) + (value & 255) + (value | 1) + (value # 3) + (value >> 2)) "
            f"FROM {_series(N_FN)}"
        ),
        rows=N_FN,
        expected=[[40625641243920]],
    ),
    Case(
        id="fn-math-transcendental",
        kind="function",
        category="Cast & Math",
        name="floor(sqrt) + ceil(ln), 5M rows",
        sql=f"SELECT sum(floor(sqrt(value)) + ceil(ln(value))) FROM {_series(N_FN)}",
        rows=N_FN,
        expected=[[7525890428.0]],
    ),
    # Aggregate functions
    Case(
        id="fn-agg-percentile-cont",
        kind="function",
        category="Aggregate",
        name="percentile_cont(0.5), 10M rows",
        sql=f"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY value) FROM {_series(N_OP)}",
        rows=N_OP,
        expected=[[5000000.5]],
    ),
    Case(
        id="fn-agg-approx-count-distinct",
        kind="function",
        category="Aggregate",
        name="approx_count_distinct, 10M rows",
        sql=f"SELECT approx_count_distinct(value) FROM {_series(N_OP)}",
        rows=N_OP,
        expected=[[10000000]],
        approx=0.02,
        notes="Estimating aggregate: accepted within 2% of the exact count",
    ),
    Case(
        id="fn-agg-string-agg",
        kind="function",
        category="Aggregate",
        name="string_agg, 1K groups, 2M rows",
        sql=(
            f"SELECT sum(length(s)) FROM (SELECT value % 1000 g, string_agg({_str()}, ',') s "
            f"FROM {_series(N_FN_HEAVY)} GROUP BY 1) x"
        ),
        rows=N_FN_HEAVY,
        expected=[[14887896]],
    ),
    Case(
        id="fn-agg-array-agg",
        kind="function",
        category="Aggregate",
        name="array_agg, 1K groups, 2M rows",
        sql=(
            "SELECT sum(array_length(a)) FROM (SELECT value % 1000 g, array_agg(value) a "
            f"FROM {_series(N_FN_HEAVY)} GROUP BY 1) x"
        ),
        rows=N_FN_HEAVY,
        expected=[[2000000]],
    ),
    # Window functions
    Case(
        id="fn-win-lag-lead",
        kind="function",
        category="Window",
        name="lag / lead with defaults, 5M rows",
        sql=(
            "SELECT sum(l1 - l2) FROM (SELECT lag(value, 1, 0) OVER (ORDER BY value) l1, "
            f"lead(value, 1, 0) OVER (ORDER BY value) l2 FROM {_series(N_FN)}) x"
        ),
        rows=N_FN,
        expected=[[-4999999]],
    ),
    Case(
        id="fn-win-rank",
        kind="function",
        category="Window",
        name="rank() with ties, 100 partitions, 5M rows",
        sql=(
            "SELECT sum(r) FROM (SELECT rank() OVER (PARTITION BY value % 100 ORDER BY value - value % 1000) r "
            f"FROM {_series(N_FN)}) x"
        ),
        rows=N_FN,
        expected=[[124980000009]],
    ),
)


def _registry_cases():
    for line in Path(__file__).with_name("registry.tsv").read_text(encoding="utf-8").splitlines():
        kind, family, key, category, sql, rows, pin = line.split("\t")
        prefix = "op" if kind == "operator" else f"fn-{family}"
        yield Case(f"{prefix}-registry-{key.lower()}", kind, category,
                   f"{family} {key}, {int(rows):,} rows", sql, int(rows), [[json.loads(pin)]])


REGISTRY_CASES = tuple(_registry_cases())
OPERATORS += tuple(c for c in REGISTRY_CASES if c.kind == "operator")
FUNCTIONS += tuple(c for c in REGISTRY_CASES if c.kind == "function")
ALL_CASES: tuple[Case, ...] = OPERATORS + FUNCTIONS
