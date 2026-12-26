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

"""Canonical 7-metric scorecard and Markdown report generator for public benchmarks."""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


def load_hardware_config() -> dict[str, Any]:
    return json.loads((CONFIG_DIR / "hardware.json").read_text())


def load_profiles_config() -> dict[str, Any]:
    return json.loads((CONFIG_DIR / "profiles.json").read_text())


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    lo = int(math.floor(rank))
    hi = min(len(ordered) - 1, lo + 1)
    frac = rank - lo
    return ordered[lo] * (1.0 - frac) + ordered[hi] * frac


def geometric_mean(values: list[float]) -> float:
    positives = [max(v, 1e-6) for v in values]
    if not positives:
        return 0.0
    return math.exp(sum(math.log(v) for v in positives) / len(positives))


def compute_suite_scorecard(
    query_records: dict[str, dict[str, Any]],
    *,
    tier_name: str,
    total_expected_queries: int | None = None,
    hourly_rate_usd: float | None = None,
    require_verified: bool = True,
) -> dict[str, Any]:
    """Compute the 7 standard public metrics from per-query result records.

    Failed, mismatched (`status="mismatch"`), OOM, or timed-out queries are excluded
    from wall-time totals and geometric mean denominators, and reported explicitly in
    `failed_queries`. By default only verified answers contribute to published
    totals. Pass require_verified=False for an exploratory timing run.
    """
    hw = load_hardware_config()
    if hourly_rate_usd is None:
        hourly_rate_usd = float(hw["tiers"][tier_name]["total_on_demand_usd_per_hr"])

    total_n = total_expected_queries if total_expected_queries is not None else len(query_records)
    ok_items: list[tuple[str, dict[str, Any]]] = []
    failed_qids: list[str] = []

    unverified_count = 0
    row_count_only = 0
    for qid, rec in sorted(query_records.items()):
        is_ok = rec.get("status") == "ok" and rec.get("wall_s") is not None
        verified = rec.get("verified") is True and rec.get("verify_mode") != "oracle_row_count"
        if is_ok and not verified:
            unverified_count += 1
            if rec.get("verify_mode") == "oracle_row_count":
                row_count_only += 1
            is_ok = not require_verified
        if is_ok:
            ok_items.append((qid, rec))
        else:
            failed_qids.append(qid)

    verified_count = len(ok_items) if require_verified else len(ok_items) - unverified_count

    walls = [float(r["wall_s"]) for _, r in ok_items]
    total_wall_s = sum(walls)
    geomean_s = geometric_mean(walls)
    p50_s = percentile(walls, 50.0)
    p90_s = percentile(walls, 90.0)
    max_s = max(walls) if walls else 0.0

    peak_rss_gib = max(
        (float(r.get("peak_rss_bytes", 0)) / (1 << 30) for _, r in ok_items),
        default=0.0,
    )
    total_spill_gib = sum(float(r.get("spill_bytes", 0)) for _, r in ok_items) / (1 << 30)
    total_read_gib = sum(float(r.get("io_read_bytes", 0)) for _, r in ok_items) / (1 << 30)
    total_s3_gets = sum(int(r.get("s3_get_requests", 0) or 0) for _, r in ok_items)
    cost_usd = (total_wall_s / 3600.0) * hourly_rate_usd

    return {
        "tier": tier_name,
        "hourly_on_demand_usd": round(hourly_rate_usd, 4),
        "completed": len(ok_items),
        "total_queries": total_n,
        "completed_label": f"{len(ok_items)}/{total_n}",
        "verified_queries": verified_count,
        "unverified_queries": unverified_count,
        "row_count_only_queries": row_count_only,
        "failed_queries": failed_qids,
        "geomean_s": round(geomean_s, 4),
        "total_wall_s": round(total_wall_s, 2),
        "p50_s": round(p50_s, 3),
        "p90_s": round(p90_s, 3),
        "max_s": round(max_s, 3),
        "peak_rss_gib": round(peak_rss_gib, 2),
        "total_spill_gib": round(total_spill_gib, 2),
        "total_read_gib": round(total_read_gib, 2),
        "total_s3_get_requests": total_s3_gets,
        "on_demand_cost_usd_per_suite": round(cost_usd, 4),
    }


def render_scorecard_markdown(title: str, rows: list[tuple[str, dict[str, Any]]]) -> str:
    """Render a side-by-side 7-metric Markdown table comparing engines or tiers."""
    lines = [
        f"## {title}",
        "",
        "| Engine / Tier | Completed | Geomean (s) | Total Wall (s) | p50 / p90 / Max (s) | Peak RSS / Spill (GiB) | Disk / S3 Read (GiB) | Cost ($/Suite) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for label, sc in rows:
        lines.append(
            f"| {label} | `{sc['completed_label']}` | `{sc['geomean_s']:.3f}` | `{sc['total_wall_s']:.2f}` | "
            f"`{sc['p50_s']:.2f} / {sc['p90_s']:.2f} / {sc['max_s']:.2f}` | "
            f"`{sc['peak_rss_gib']:.1f} / {sc['total_spill_gib']:.1f}` | "
            f"`{sc['total_read_gib']:.1f}` | `${sc['on_demand_cost_usd_per_suite']:.4f}` |"
        )
    for label, sc in rows:
        if sc.get("unverified_queries"):
            lines.append(
                f"\n{label} had {sc['unverified_queries']} unverified queries, "
                f"including {sc.get('row_count_only_queries', 0)} checked by row count alone."
            )
    return "\n".join(lines) + "\n"
