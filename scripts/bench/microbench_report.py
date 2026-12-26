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

"""Aggregate `cargo x bench` JSON reports and `divan` logs into one baseline bundle,
compare against a previous baseline, and emit a concise Markdown summary."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

UNIT_TO_MS = {
    "ns": 1e-6,
    "µs": 1e-3,
    "us": 1e-3,
    "ms": 1.0,
    "s": 1e3,
}

TIME_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(ns|µs|us|ms|s)\b")


def parse_time_ms(cell: str) -> float | None:
    m = TIME_RE.search(cell)
    if not m:
        return None
    return float(m.group(1)) * UNIT_TO_MS[m.group(2)]


def parse_divan_log(path: Path) -> list[dict[str, Any]]:
    """Parse divan tree table stdout into workload entries with median_ms."""
    entries: list[dict[str, Any]] = []
    stack: list[tuple[int, str]] = []
    for raw in path.read_text(errors="replace").splitlines():
        if "│" not in raw:
            continue
        # Divan always emits 5 trailing `│`-separated columns:
        # `tree + fastest │ slowest │ median │ mean │ samples │ iters`.
        # Splitting from the right preserves leading tree `│` box-drawing chars.
        cols = raw.rsplit("│", 5)
        if len(cols) != 6:
            continue
        first = cols[0]
        if "fastest" in first and "slowest" in cols[1]:
            continue
        # Find branch marker (`├─ `, `╰─ `) to determine depth & label
        branch_pos = -1
        for marker in ("├─ ", "╰─ "):
            pos = first.find(marker)
            if pos != -1:
                branch_pos = pos
                label_and_time = first[pos + len(marker) :]
                break
        if branch_pos == -1:
            # Top-level root row without branch prefix
            tok = first.strip()
            if tok:
                stack = [(0, tok)]
            continue

        # Split label and optional fastest time from first column
        fastest_m = TIME_RE.search(label_and_time)
        if fastest_m:
            label = label_and_time[: fastest_m.start()].strip()
        else:
            label = label_and_time.strip()
        if not label:
            continue

        depth = branch_pos + 1
        while stack and stack[-1][0] >= depth:
            stack.pop()
        stack.append((depth, label))

        median_ms = parse_time_ms(cols[2])
        min_ms = parse_time_ms(label_and_time) if fastest_m else None
        if median_ms is None:
            continue
        full_name = "/".join(name for _, name in stack)
        entries.append(
            {
                "name": full_name,
                "median_ms": round(median_ms, 6),
                "min_ms": round(min_ms, 6) if min_ms is not None else round(median_ms, 6),
                "mad_ms": 0.0,
                "rows_out": None,
                "exact_checksum": None,
                "checksum": None,
            }
        )
    return entries


def load_goose_bench_json(path: Path) -> dict[str, Any]:
    raw = json.loads(path.read_text())
    # Retain the full typed report, including manifest policies and bounded cells.
    names = [w["name"] for w in raw["workloads"]]
    if not names or len(names) != len(set(names)):
        raise ValueError(f"{path} must contain unique, non-empty workloads")
    return {**raw, "kind": "goose-bench"}


def changed_answers(base: dict[str, Any], current: dict[str, Any], binary: Path | None) -> set[str]:
    if binary is not None and "checksum_algorithm" in base:
        run = subprocess.run(
            [binary, "--check-results"], input=json.dumps([base, current]),
            text=True, capture_output=True,
        )
        if run.returncode not in (0, 1) or not run.stdout.strip():
            raise ValueError(f"Cannot compare benchmark reports: {run.stderr.strip()}")
        return set(json.loads(run.stdout))

    # Version-one bundles discarded bounded cells. Without the Rust comparator
    # and two complete reports, require exact agreement of the full checksums.
    previous = {w["name"]: w for w in base["workloads"]}
    changed = set()
    for row in current["workloads"]:
        old = previous.get(row["name"])
        if old is None:
            continue
        if (any(old.get(k) is None or old[k] != row.get(k)
                for k in ("rows_out", "exact_checksum", "checksum"))
                or ("float_values" in old and old["float_values"] != row.get("float_values"))):
            changed.add(row["name"])
    return changed


def compare_bundles(
    baseline: dict[str, Any] | None,
    current: dict[str, Any],
    max_regression_pct: float,
    min_abs_ms: float,
    goose_bench: Path | None = None,
) -> dict[str, Any]:
    suite_summaries: list[dict[str, Any]] = []
    regressions: list[dict[str, Any]] = []
    speedups: list[dict[str, Any]] = []
    checksum_mismatches: list[dict[str, Any]] = []
    per_suite_rows: dict[str, list[dict[str, Any]]] = {}

    base_suites = (baseline or {}).get("suites", {})
    missing_suites = base_suites.keys() - current["suites"].keys()
    if missing_suites:
        raise ValueError(f"Missing benchmark suites: {sorted(missing_suites)}")
    for suite_name, sdata in current["suites"].items():
        base = base_suites.get(suite_name)
        base_map = {w["name"]: w for w in (base or {}).get("workloads", [])}
        changed = set()
        if sdata["kind"] == "goose-bench" and base is not None:
            missing = base_map.keys() - {w["name"] for w in sdata["workloads"]}
            if missing:
                raise ValueError(f"Missing workloads in {suite_name}: {sorted(missing)}")
            changed = changed_answers(base, sdata, goose_bench)
        rows: list[dict[str, Any]] = []
        tot_base = 0.0
        tot_curr = 0.0
        n_reg = 0
        n_fast = 0
        n_chk = 0
        for w in sdata["workloads"]:
            curr_ms = float(w["median_ms"])
            tot_curr += curr_ms
            bw = base_map.get(w["name"])
            if bw is None:
                rows.append(
                    {
                        "suite": suite_name,
                        "name": w["name"],
                        "base_ms": None,
                        "curr_ms": curr_ms,
                        "delta_pct": None,
                        "verdict": "NEW",
                    }
                )
                continue
            base_ms = float(bw["median_ms"])
            tot_base += base_ms
            delta_pct = ((curr_ms - base_ms) / base_ms * 100.0) if base_ms > 0 else 0.0
            abs_diff = curr_ms - base_ms
            noise_band = 3.0 * (float(bw.get("mad_ms", 0.0)) + float(w.get("mad_ms", 0.0)))

            if w["name"] in changed:
                verdict = "CHECKSUM_MISMATCH"
                n_chk += 1
            elif (
                delta_pct > max_regression_pct
                and abs_diff > max(min_abs_ms, noise_band)
            ):
                verdict = "REGRESSION"
                n_reg += 1
            elif delta_pct < -10.0 and abs(abs_diff) > max(min_abs_ms, noise_band):
                verdict = "FASTER"
                n_fast += 1
            elif delta_pct > max_regression_pct:
                verdict = "NOISE"
            else:
                verdict = "OK"

            row = {
                "suite": suite_name,
                "name": w["name"],
                "base_ms": base_ms,
                "curr_ms": curr_ms,
                "delta_pct": round(delta_pct, 2),
                "verdict": verdict,
            }
            rows.append(row)
            if verdict == "CHECKSUM_MISMATCH":
                checksum_mismatches.append(row)
            elif verdict == "REGRESSION":
                regressions.append(row)
            elif verdict == "FASTER":
                speedups.append(row)

        per_suite_rows[suite_name] = rows
        tot_delta = ((tot_curr - tot_base) / tot_base * 100.0) if tot_base > 0 else None
        suite_summaries.append(
            {
                "suite": suite_name,
                "count": len(sdata["workloads"]),
                "base_total_ms": round(tot_base, 6) if tot_base > 0 else None,
                "curr_total_ms": round(tot_curr, 6),
                "delta_pct": round(tot_delta, 2) if tot_delta is not None else None,
                "regressions": n_reg,
                "speedups": n_fast,
                "checksum_mismatches": n_chk,
            }
        )

    regressions.sort(key=lambda r: -(r["delta_pct"] or 0.0))
    speedups.sort(key=lambda r: (r["delta_pct"] or 0.0))
    return {
        "base_sha": (baseline or {}).get("git_sha"),
        "curr_sha": current.get("git_sha"),
        "arch": current.get("arch"),
        "max_regression_pct": max_regression_pct,
        "suite_summaries": suite_summaries,
        "regressions": regressions,
        "speedups": speedups,
        "checksum_mismatches": checksum_mismatches,
        "per_suite_rows": per_suite_rows,
    }


def fmt_ms(v: float | None) -> str:
    if v is None:
        return "—"
    if v >= 1000.0:
        return f"{v / 1000.0:.2f}s"
    if v >= 1.0:
        return f"{v:.2f}ms"
    return f"{v * 1000.0:.1f}µs"


def fmt_delta(v: float | None) -> str:
    if v is None:
        return "—"
    return f"{v:+.1f}%"


def render_markdown(cmp: dict[str, Any], *, include_details: bool = True) -> str:
    lines: list[str] = []
    base_sha = cmp.get("base_sha") or "none (initial baseline)"
    curr_sha = cmp.get("curr_sha") or "unknown"
    arch = cmp.get("arch") or "unknown"
    lines.append(f"## Micro-Benchmark Regression Report (`{arch}`)")
    lines.append(
        f"- **Current**: `{curr_sha}` | **Baseline**: `{base_sha}` | "
        f"**Threshold**: `>{cmp['max_regression_pct']:.0f}%` (non-blocking)"
    )
    lines.append("")
    lines.append("| Suite | Workloads | Base Total | Curr Total | Delta | Regressions | Speedups | Checksum |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
    for s in cmp["suite_summaries"]:
        reg_str = f"⚠️ {s['regressions']}" if s["regressions"] else "0"
        fast_str = f"🚀 {s['speedups']}" if s["speedups"] else "0"
        chk_str = f"❌ {s['checksum_mismatches']}" if s["checksum_mismatches"] else "✅ 0"
        lines.append(
            f"| `{s['suite']}` | {s['count']} | {fmt_ms(s['base_total_ms'])} | "
            f"{fmt_ms(s['curr_total_ms'])} | {fmt_delta(s['delta_pct'])} | {reg_str} | {fast_str} | {chk_str} |"
        )
    lines.append("")

    if cmp["checksum_mismatches"]:
        lines.append("### ❌ Checksum / Row-Count Mismatches")
        lines.append("| Suite | Workload | Base | Curr | Verdict |")
        lines.append("|---|---|---:|---:|---|")
        for r in cmp["checksum_mismatches"]:
            lines.append(
                f"| `{r['suite']}` | `{r['name']}` | {fmt_ms(r['base_ms'])} | {fmt_ms(r['curr_ms'])} | {r['verdict']} |"
            )
        lines.append("")

    if cmp["regressions"]:
        cap = 30 if include_details else 15
        lines.append("### ⚠️ Detected Slowdowns (non-blocking)")
        lines.append("| Suite | Workload | Base | Curr | Delta |")
        lines.append("|---|---|---:|---:|---:|")
        for r in cmp["regressions"][:cap]:
            lines.append(
                f"| `{r['suite']}` | `{r['name']}` | {fmt_ms(r['base_ms'])} | {fmt_ms(r['curr_ms'])} | {fmt_delta(r['delta_pct'])} |"
            )
        lines.append("")

    if cmp["speedups"]:
        cap = 30 if include_details else 15
        lines.append("### 🚀 Notable Speedups (<-10%)")
        lines.append("| Suite | Workload | Base | Curr | Delta |")
        lines.append("|---|---|---:|---:|---:|")
        for r in cmp["speedups"][:cap]:
            lines.append(
                f"| `{r['suite']}` | `{r['name']}` | {fmt_ms(r['base_ms'])} | {fmt_ms(r['curr_ms'])} | {fmt_delta(r['delta_pct'])} |"
            )
        lines.append("")

    if include_details:
        for suite_name, rows in cmp["per_suite_rows"].items():
            lines.append(f"<details><summary><code>{suite_name}</code> ({len(rows)} workloads)</summary>\n")
            lines.append("| Workload | Base | Curr | Delta | Verdict |")
            lines.append("|---|---:|---:|---:|---|")
            for r in rows:
                lines.append(
                    f"| `{r['name']}` | {fmt_ms(r['base_ms'])} | {fmt_ms(r['curr_ms'])} | "
                    f"{fmt_delta(r['delta_pct'])} | {r['verdict']} |"
                )
            lines.append("\n</details>\n")

    return "\n".join(lines) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--git-sha", default="unknown")
    parser.add_argument("--arch", default="unknown")
    parser.add_argument("--suite-json", action="append", default=[], help="name=path.json (repeatable)")
    parser.add_argument("--divan-log", action="append", default=[], help="name=path.txt (repeatable)")
    parser.add_argument("--baseline", type=Path, default=None, help="Previous bundle JSON to compare against")
    parser.add_argument("--out-bundle", type=Path, required=True, help="Output unified baseline bundle JSON")
    parser.add_argument("--out-md", type=Path, default=None, help="Optional full Markdown summary path")
    parser.add_argument("--out-pr-md", type=Path, default=None, help="Optional compact PR-comment Markdown path")
    parser.add_argument("--max-regression-pct", type=float, default=15.0)
    parser.add_argument("--min-abs-ms", type=float, default=0.5)
    parser.add_argument("--goose-bench", type=Path, help="Use the native result comparator for complete reports")
    parser.add_argument("--fail-on-checksum", action="store_true")
    args = parser.parse_args()

    suites: dict[str, Any] = {}
    for spec in args.suite_json:
        name, path_s = spec.split("=", 1)
        suites[name] = load_goose_bench_json(Path(path_s))
    for spec in args.divan_log:
        name, path_s = spec.split("=", 1)
        p = Path(path_s)
        suites[name] = {"kind": "divan", "workloads": parse_divan_log(p)}

    bundle = {
        "schema_version": 2,
        "git_sha": args.git_sha,
        "arch": args.arch,
        "suites": suites,
    }
    args.out_bundle.parent.mkdir(parents=True, exist_ok=True)
    args.out_bundle.write_text(json.dumps(bundle, indent=2) + "\n")

    baseline = None
    if args.baseline is not None:
        baseline = json.loads(args.baseline.read_text())

    cmp = compare_bundles(baseline, bundle, args.max_regression_pct, args.min_abs_ms, args.goose_bench)
    md = render_markdown(cmp, include_details=True)
    if args.out_md is not None:
        args.out_md.parent.mkdir(parents=True, exist_ok=True)
        args.out_md.write_text(md)
    else:
        print(md, end="")

    if args.out_pr_md is not None:
        args.out_pr_md.parent.mkdir(parents=True, exist_ok=True)
        args.out_pr_md.write_text(render_markdown(cmp, include_details=False))

    if args.fail_on_checksum and cmp["checksum_mismatches"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
