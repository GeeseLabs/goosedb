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

"""Correctness oracle verification (exact int/str, 1e-4 float tolerance, suite-scoped ties)."""

from __future__ import annotations

import decimal
import hashlib
import math
import re
from typing import Any


def normalize_cell(val: Any, float_digits: int = 4) -> str:
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "true" if val else "false"
    if isinstance(val, int):
        return str(val)
    if isinstance(val, decimal.Decimal):
        if val == val.to_integral_value():
            return str(int(val))
        return f"{float(val):.{float_digits}f}"
    if isinstance(val, float):
        if math.isnan(val):
            return "NaN"
        if math.isinf(val):
            return "Inf" if val > 0 else "-Inf"
        return f"{val:.{float_digits}f}"
    return str(val).strip()


def normalized_rows_digest(rows: list[list[Any]], *, ordered: bool = True) -> str:
    formatted = ["|".join(normalize_cell(c) for c in row) for row in rows]
    if not ordered:
        formatted.sort()
    h = hashlib.sha256()
    for line in formatted:
        h.update(line.encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def values_equal(expected: Any, actual: Any, rel_tol: float = 1e-4, abs_tol: float = 1e-6) -> bool:
    """Compare two cell values without losing 64-bit integer or string precision."""
    if expected is None and actual is None:
        return True
    if expected is None or actual is None:
        return False
    if isinstance(expected, bool) or isinstance(actual, bool):
        return isinstance(expected, bool) and isinstance(actual, bool) and expected == actual
    # Strict exact equality for integers (preserves 64-bit hashes/IDs without float rounding).
    if isinstance(expected, int) and isinstance(actual, int):
        return expected == actual
    # Exact string equality; never coerce arbitrary strings to floats.
    if isinstance(expected, str) or isinstance(actual, str):
        return str(expected).strip() == str(actual).strip()
    # Exact Decimal comparison when both are Decimal; otherwise bounded float tolerance.
    if isinstance(expected, decimal.Decimal) and isinstance(actual, decimal.Decimal):
        if expected == actual:
            return True
        return math.isclose(float(expected), float(actual), rel_tol=rel_tol, abs_tol=abs_tol)
    if isinstance(expected, (int, float, decimal.Decimal)) and isinstance(actual, (int, float, decimal.Decimal)):
        ef = float(expected)
        af = float(actual)
        if math.isnan(ef) and math.isnan(af):
            return True
        return math.isclose(ef, af, rel_tol=rel_tol, abs_tol=abs_tol)
    return str(expected).strip() == str(actual).strip()


def _row_sort_key(row: list[Any]) -> tuple[tuple[int, str], ...]:
    return tuple((0, "") if v is None else (1, normalize_cell(v)) for v in row)


def has_top_level_order_by(sql: str) -> bool:
    """Return True iff the outermost query has a top-level ORDER BY (ignoring OVER/subqueries)."""
    depth = 0
    in_single = False
    in_double = False
    top_chars: list[str] = []
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if ch == "'" and not in_double:
            if in_single and nxt == "'":
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue
        if ch == '"' and not in_single:
            if in_double and nxt == '"':
                i += 2
                continue
            in_double = not in_double
            i += 1
            continue
        if not in_single and not in_double:
            if ch == "(":
                depth += 1
                top_chars.append(" ")
            elif ch == ")":
                depth = max(0, depth - 1)
                top_chars.append(" ")
            elif depth == 0:
                top_chars.append(ch)
        i += 1
    top_sql = "".join(top_chars).lower()
    return bool(re.search(r"\border\s+by\b", top_sql))


def compare_rows(
    expected: list[list[Any]],
    actual: list[list[Any]],
    *,
    rel_tol: float = 1e-4,
    abs_tol: float = 1e-6,
) -> None:
    if len(expected) != len(actual):
        raise ValueError(f"row count mismatch: expected {len(expected)}, got {len(actual)}")
    for ridx, (erow, arow) in enumerate(zip(expected, actual, strict=True)):
        if len(erow) != len(arow):
            raise ValueError(f"row {ridx} width mismatch: expected {len(erow)}, got {len(arow)}")
        for cidx, (ec, ac) in enumerate(zip(erow, arow, strict=True)):
            if not values_equal(ec, ac, rel_tol=rel_tol, abs_tol=abs_tol):
                raise ValueError(
                    f"mismatch at row {ridx} col {cidx}: expected {ec!r}, got {ac!r}"
                )


def verify_query_results(
    qid: str,
    sql: str,
    expected: list[list[Any]],
    actual: list[list[Any]],
    *,
    suite: str = "",
    rel_tol: float = 1e-4,
) -> str:
    """Verify query outputs with suite-scoped tie handling (TPC-H Q11, TPC-DS DS64, unordered)."""
    try:
        compare_rows(expected, actual, rel_tol=rel_tol)
        return "exact"
    except ValueError as orig_err:
        if len(expected) != len(actual):
            raise orig_err

        # TPC-H Q11 has ties on `value` without a secondary tie-breaker in ORDER BY.
        if suite == "tpch" and qid == "Q11" and expected and len(expected[0]) >= 2:
            compare_rows([[r[1]] for r in expected], [[r[1]] for r in actual], rel_tol=rel_tol)
            compare_rows(
                sorted(expected, key=lambda r: (normalize_cell(r[1]), normalize_cell(r[0]))),
                sorted(actual, key=lambda r: (normalize_cell(r[1]), normalize_cell(r[0]))),
                rel_tol=rel_tol,
            )
            return "exact_q11_tie"

        # TPC-DS DS64 orders by (product_name, store_name, cs2.s2, cs1.cnt, cs2.cnt) with ties.
        if suite == "tpcds" and qid == "DS64" and expected and len(expected[0]) >= 21:
            order_cols = (0, 1, 20, 13, 16)
            compare_rows(
                [[r[c] for c in order_cols] for r in expected],
                [[r[c] for c in order_cols] for r in actual],
                rel_tol=rel_tol,
            )
            i = 0
            n = len(expected)
            while i < n:
                key = tuple(normalize_cell(expected[i][c]) for c in order_cols)
                j = i + 1
                while j < n and tuple(normalize_cell(expected[j][c]) for c in order_cols) == key:
                    j += 1
                compare_rows(
                    sorted(expected[i:j], key=_row_sort_key),
                    sorted(actual[i:j], key=_row_sort_key),
                    rel_tol=rel_tol,
                )
                i = j
            return "exact_ds64_tie"

        if not has_top_level_order_by(sql):
            compare_rows(
                sorted(expected, key=_row_sort_key),
                sorted(actual, key=_row_sort_key),
                rel_tol=rel_tol,
            )
            return "exact_unordered"

        raise orig_err
