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

"""Split multi-statement TPC-DS queries (specifically DS39) into executable parts.

TPC-DS Query 39 contains two consecutive `WITH inv AS (...) SELECT ...;` statements.
Splitting it into `DS39a` and `DS39b` allows every SQL runner to execute and time
each statement, and `rollup_ds39_results()` aggregates them back into logical `DS39`
so TPC-DS scores cleanly out of 99 queries without double-weighting DS39 in geomean.
"""

from __future__ import annotations

import re
from typing import Any


def _strip_sql_comments(sql: str) -> str:
    """Remove `--` line comments and `/* ... */` block comments outside quoted literals."""
    out: list[str] = []
    in_single = False
    in_double = False
    in_line = False
    in_block = False
    i = 0
    n = len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if in_line:
            if ch == "\n":
                in_line = False
                out.append(ch)
            i += 1
            continue
        if in_block:
            if ch == "*" and nxt == "/":
                in_block = False
                i += 2
            else:
                i += 1
            continue
        if not in_single and not in_double:
            if ch == "-" and nxt == "-":
                in_line = True
                i += 2
                continue
            if ch == "/" and nxt == "*":
                in_block = True
                i += 2
                continue
        if ch == "'" and not in_double:
            out.append(ch)
            if in_single and nxt == "'":
                out.append(nxt)
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue
        if ch == '"' and not in_single:
            out.append(ch)
            if in_double and nxt == '"':
                out.append(nxt)
                i += 2
                continue
            in_double = not in_double
            i += 1
            continue
        out.append(ch)
        i += 1
    return "".join(out)


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL string on top-level semicolons, dropping empty/comment-only chunks."""
    stmts: list[str] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    i = 0
    n = len(sql)

    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""

        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue

        if in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append(nxt)
                in_block_comment = False
                i += 2
            else:
                i += 1
            continue

        if not in_single and not in_double:
            if ch == "-" and nxt == "-":
                buf.append(ch)
                buf.append(nxt)
                in_line_comment = True
                i += 2
                continue
            if ch == "/" and nxt == "*":
                buf.append(ch)
                buf.append(nxt)
                in_block_comment = True
                i += 2
                continue

        if ch == "'" and not in_double:
            buf.append(ch)
            if in_single and nxt == "'":
                buf.append(nxt)
                i += 2
                continue
            in_single = not in_single
            i += 1
            continue

        if ch == '"' and not in_single:
            buf.append(ch)
            if in_double and nxt == '"':
                buf.append(nxt)
                i += 2
                continue
            in_double = not in_double
            i += 1
            continue

        if ch == ";" and not in_single and not in_double:
            stmt = "".join(buf).strip()
            if _strip_sql_comments(stmt).strip():
                stmts.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    tail = "".join(buf).strip()
    if _strip_sql_comments(tail).strip():
        stmts.append(tail)
    return stmts


def normalize_tpcds_queries(queries: dict[str, str]) -> dict[str, str]:
    """Expand multi-statement TPC-DS entries (e.g. DS39 -> DS39a, DS39b) deterministically."""
    out: dict[str, str] = {}

    def sort_key(qid: str) -> tuple[int, str]:
        m = re.match(r"^[A-Za-z]+(\d+)(.*)$", qid)
        if m:
            return (int(m.group(1)), m.group(2))
        return (10**9, qid)

    for qid in sorted(queries.keys(), key=sort_key):
        stmts = split_sql_statements(queries[qid])
        if len(stmts) <= 1:
            out[qid] = stmts[0] if stmts else queries[qid].strip()
        else:
            for idx, stmt in enumerate(stmts):
                suffix = chr(ord("a") + idx)
                out[f"{qid}{suffix}"] = stmt
    return out


def rollup_ds39_results(records: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Aggregate DS39a + DS39b (or any <QID>a/<QID>b pair) back into logical DS39 (99/99)."""
    out: dict[str, dict[str, Any]] = {}
    grouped_parts: dict[str, list[tuple[str, dict[str, Any]]]] = {}
    for qid, rec in records.items():
        m = re.match(r"^(DS\d+)([a-z])$", qid)
        if m:
            grouped_parts.setdefault(m.group(1), []).append((qid, rec))
        else:
            out[qid] = rec

    for base_qid, parts in grouped_parts.items():
        parts.sort(key=lambda x: x[0])
        recs = [r for _, r in parts]
        all_ok = all(r.get("status") == "ok" and r.get("wall_s") is not None for r in recs)
        all_verified = all(bool(r.get("verified")) for r in recs)
        if all_ok:
            out[base_qid] = {
                "status": "ok",
                "verified": all_verified,
                "wall_s": sum(float(r["wall_s"]) for r in recs),
                "peak_rss_bytes": max(int(r.get("peak_rss_bytes", 0) or 0) for r in recs),
                "spill_bytes": sum(int(r.get("spill_bytes", 0) or 0) for r in recs),
                "io_read_bytes": sum(int(r.get("io_read_bytes", 0) or 0) for r in recs),
                "s3_get_requests": sum(int(r.get("s3_get_requests", 0) or 0) for r in recs),
                "rows": sum(int(r.get("rows", 0) or 0) for r in recs),
                "parts": {k: v for k, v in parts},
            }
        else:
            failed = next((r for r in recs if r.get("status") != "ok"), recs[-1])
            out[base_qid] = {
                "status": failed.get("status", "error"),
                "verified": False,
                "error": failed.get("error"),
                "wall_s": None,
                "parts": {k: v for k, v in parts},
            }
    return out
