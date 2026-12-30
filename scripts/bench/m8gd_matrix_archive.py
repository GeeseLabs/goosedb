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

"""Conditional daily AWS m8gd benchmark gate & website matrix archiver.

1. `--check-diff`: compares `HEAD` against the latest archived revision in
   `docs/.vitepress/data/m8gd-history/index.json` (or `--base-sha`) and decides
   whether perf-relevant crates changed, recommending exact `m8gd` tiers:
   - `sf100-m8gd4xl` (daily on any perf-relevant diff)
   - `sf1000-m8gd8xl` (on core exec/optimizer/ir/io/parquet/iceberg/storage/dist diff or weekly)
   - `sf1000-dist-4xm8gd4xl` (on `crates/goose-dist` changes)

2. `--import-ab`: imports 3-arm (`cand` vs `base` vs `duck`) or 2-arm (`cand` vs `duck`)
   cloud JSON receipts (TPC-H + TPC-DS) into `docs/.vitepress/data/m8gd-history/<run_id>.json`
   and rebuilds `docs/.vitepress/data/m8gd-history/index.json`.

3. `--reindex`: deterministically rebuilds `index.json` from all run files in
   `docs/.vitepress/data/m8gd-history/`.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from statistics import geometric_mean

REPO_ROOT = Path(__file__).resolve().parents[2]
MATRIX_DIR = REPO_ROOT / "docs" / ".vitepress" / "data" / "m8gd-history"

PERF_PREFIXES = (
    "crates/goose-exec/",
    "crates/goose-distributed/",
    "crates/goose-optimizer/",
    "crates/goose-ir/",
    "crates/goose-io/",
    "crates/goose-parquet/",
    "crates/goose-iceberg/",
    "crates/goose-storage/",
    "crates/goose-expr/",
    "crates/goose-types/",
    "crates/goose-dataframe/",
    "crates/goose-dist/",
)
PERF_EXACT_FILES = ("Cargo.lock", "Cargo.toml")

SF1000_TRIGGER_PREFIXES = (
    "crates/goose-exec/",
    "crates/goose-distributed/",
    "crates/goose-optimizer/",
    "crates/goose-ir/",
    "crates/goose-io/",
    "crates/goose-parquet/",
    "crates/goose-storage/",
    "crates/goose-dist/",
)
DIST_TRIGGER_PREFIXES = ("crates/goose-distributed/", "crates/goose-dist/")

HARDWARE_PROFILES: dict[str, dict] = {
    "m8gd.8xlarge": {
        "instance_type": "m8gd.8xlarge",
        "cloud": "AWS",
        "cpu": "Graviton4 (Neoverse-V2)",
        "vcpus": 32,
        "ram_gib": 128,
        "storage": "1× 1.9 TB NVMe SSD",
        "arch": "aarch64",
    },
    "m8gd.4xlarge": {
        "instance_type": "m8gd.4xlarge",
        "cloud": "AWS",
        "cpu": "Graviton4 (Neoverse-V2)",
        "vcpus": 16,
        "ram_gib": 64,
        "storage": "1× 950 GB NVMe SSD",
        "arch": "aarch64",
    },
    "i8g.4xlarge": {
        "instance_type": "i8g.4xlarge",
        "cloud": "AWS",
        "cpu": "Graviton4 (Neoverse-V2)",
        "vcpus": 16,
        "ram_gib": 128,
        "storage": "AWS Nitro Gen3 NVMe",
        "arch": "aarch64",
    },
}


def is_perf_relevant_path(path: str) -> bool:
    norm = path.strip().lstrip("./")
    if norm in PERF_EXACT_FILES:
        return True
    if any(seg in norm for seg in ("/tests/", "/benches/", "/examples/")):
        return False
    return any(norm.startswith(prefix) for prefix in PERF_PREFIXES)


def classify_changed_files(changed_files: list[str], force: bool = False) -> dict:
    perf_files = sorted({p for p in changed_files if is_perf_relevant_path(p)})
    tiers: list[str] = []
    if force or perf_files:
        tiers.append("sf100-m8gd4xl")
        if force or any(p.startswith(SF1000_TRIGGER_PREFIXES) for p in perf_files):
            tiers.append("sf1000-m8gd8xl")
        if force or any(p.startswith(DIST_TRIGGER_PREFIXES) for p in perf_files):
            tiers.append("sf1000-dist-4xm8gd4xl")
    should_run = bool(tiers)
    reason = (
        "forced by --force"
        if force
        else (
            f"{len(perf_files)} perf-relevant file(s) changed"
            if perf_files
            else "no perf-relevant crate changes; skipping cloud spend"
        )
    )
    return {
        "should_run": should_run,
        "reason": reason,
        "changed_total": len(changed_files),
        "changed_perf_files": perf_files,
        "recommended_tiers": tiers,
    }


def git_changed_files(repo_root: Path, base_sha: str, head_sha: str = "HEAD") -> list[str]:
    out = subprocess.run(
        ["git", "-C", str(repo_root), "diff", "--name-only", f"{base_sha}..{head_sha}"],
        check=True,
        capture_output=True,
        text=True,
    )
    return [line.strip() for line in out.stdout.splitlines() if line.strip()]


def git_rev_info(repo_root: Path, rev: str) -> tuple[str, str]:
    out = subprocess.run(
        ["git", "-C", str(repo_root), "log", "-1", "--format=%H\n%cI", rev],
        check=True,
        capture_output=True,
        text=True,
    )
    lines = out.stdout.strip().splitlines()
    return lines[0], lines[1]


def _pick_arm(trial: dict, key: str) -> dict | None:
    val = trial.get(key)
    return val if isinstance(val, dict) else None


def _suite_summary(rows: list[dict]) -> dict:
    both_duck = [r for r in rows if r["goose_status"] == "ok" and r["duck_status"] == "ok"]
    both_base = [r for r in rows if r["goose_status"] == "ok" and r.get("base_status") == "ok"]
    goose_ok = [r for r in rows if r["goose_status"] == "ok"]

    g_all_s = sum(r["goose_s"] for r in goose_ok)
    g_common_s = sum(r["goose_s"] for r in both_duck)
    d_common_s = sum(r["duck_s"] for r in both_duck)
    ratios_duck = [r["goose_s"] / r["duck_s"] for r in both_duck if r["duck_s"] > 0]
    duck_ooms = [r["id"] for r in rows if r["duck_status"] != "ok"]
    goose_wins = sum(1 for r in both_duck if r["goose_s"] < r["duck_s"]) + len(
        [r for r in rows if r["goose_status"] == "ok" and r["duck_status"] != "ok"]
    )
    duck_wins = sum(1 for r in both_duck if r["duck_s"] < r["goose_s"])

    out: dict = {
        "total_queries": len(rows),
        "common_queries": len(both_duck),
        "goose_ok": len(goose_ok),
        "duck_ok": len(both_duck),
        "duck_failed": duck_ooms,
        "goose_total_all_s": round(g_all_s, 2),
        "goose_total_common_s": round(g_common_s, 2),
        "duck_total_common_s": round(d_common_s, 2),
        "speedup_vs_duck": round(d_common_s / g_common_s, 3) if g_common_s > 0 else 1.0,
        "geomean_goose_over_duck": round(geometric_mean(ratios_duck), 4) if ratios_duck else 1.0,
        "goose_wins": goose_wins,
        "duck_wins": duck_wins,
        "goose_max_rss_gib": round(max((r["goose_rss_gib"] for r in goose_ok), default=0.0), 2),
        "duck_max_rss_gib": round(
            max((r["duck_rss_gib"] for r in both_duck if r["duck_rss_gib"] is not None), default=0.0),
            2,
        ),
        "goose_total_spill_gib": round(sum(r["goose_spill_gib"] for r in goose_ok), 2),
        "duck_total_spill_gib": round(
            sum(r["duck_spill_gib"] for r in both_duck if r["duck_spill_gib"] is not None), 2
        ),
    }

    if both_base:
        b_tot = sum(r["base_s"] for r in both_base)
        g_b_tot = sum(r["goose_s"] for r in both_base)
        ratios_base = [r["goose_s"] / r["base_s"] for r in both_base if r["base_s"] > 0]
        out["base_total_s"] = round(b_tot, 2)
        out["delta_vs_base_pct"] = round((g_b_tot / b_tot - 1.0) * 100.0, 2) if b_tot > 0 else 0.0
        out["geomean_vs_base"] = round(geometric_mean(ratios_base), 4) if ratios_base else 1.0
        out["faster_than_base"] = sum(1 for r in both_base if r["goose_s"] < r["base_s"])
    return out


def build_matrix_run(
    raw_files: list[Path],
    *,
    run_id: str,
    run_date: str,
    label: str | None = None,
    commit_full: str | None = None,
    commit_date: str | None = None,
    base_label: str | None = None,
) -> dict:
    raws = [json.loads(p.read_text(encoding="utf-8")) for p in raw_files]
    if not raws:
        raise ValueError("at least one raw benchmark JSON file is required")

    first = raws[0]
    scale_factor = int(first["scale_factor"])
    instance_type = str(first.get("instance_type", "m8gd.8xlarge"))
    cand_sha = str(first.get("cand_sha") or first.get("goose_revision", ""))[:8]
    base_sha = first.get("base_sha")
    if base_sha:
        base_sha = str(base_sha)[:8]
    duck_ver = str(first.get("duckdb_version", "2.0.1"))
    threads = int(first.get("threads", 32))
    memory_gib = int(first.get("memory_gib", 112))
    pairs_per_query = int(first.get("pairs_per_query", 1))

    hw = dict(
        HARDWARE_PROFILES.get(
            instance_type,
            {
                "instance_type": instance_type,
                "cloud": "AWS",
                "cpu": "Graviton4 (Neoverse-V2)",
                "vcpus": threads,
                "ram_gib": memory_gib,
                "storage": "Local NVMe SSD",
                "arch": "aarch64",
            },
        )
    )

    queries_out: list[dict] = []
    datasets_meta: dict[str, dict] = {}
    for raw in raws:
        suite = str(raw["suite"]).lower()
        dm = raw.get("dataset_manifest") or {}
        if dm:
            datasets_meta[suite] = {
                "total_gib": round(float(dm.get("total_gib", 0.0)), 1),
                "compression": dm.get("compression", "ZSTD"),
                "row_group_size": dm.get("row_group_size", 122880),
            }

        for qid, qdata in raw["queries"].items():
            trials = qdata.get("trials") or qdata.get("pairs") or []
            if not trials:
                continue
            t0 = trials[0]
            cand = _pick_arm(t0, "cand") or _pick_arm(t0, "goose")
            base = _pick_arm(t0, "base")
            duck = _pick_arm(t0, "duck")
            if not cand or not duck:
                continue

            g_ok = cand.get("status") == "ok"
            d_ok = duck.get("status") == "ok"
            b_ok = base.get("status") == "ok" if base else False

            g_s = round(float(cand["wall_s"]), 4) if g_ok else None
            d_s = round(float(duck["wall_s"]), 4) if d_ok else None
            b_s = round(float(base["wall_s"]), 4) if b_ok else None

            g_rss = round(float(cand.get("peak_rss_bytes", 0)) / (1024**3), 2) if g_ok else None
            d_rss = round(float(duck.get("peak_rss_bytes", 0)) / (1024**3), 2) if d_ok else None
            b_rss = round(float(base.get("peak_rss_bytes", 0)) / (1024**3), 2) if b_ok else None

            g_sp = round(float(cand.get("spill_bytes", 0)) / (1024**3), 2) if g_ok else None
            d_sp = round(float(duck.get("spill_bytes", 0)) / (1024**3), 2) if d_ok else None

            speedup = round(d_s / g_s, 3) if (g_ok and d_ok and g_s and g_s > 0) else None
            ratio = round(g_s / d_s, 4) if (g_ok and d_ok and d_s and d_s > 0) else None
            delta_base_pct = (
                round((g_s / b_s - 1.0) * 100.0, 2) if (g_ok and b_ok and b_s and b_s > 0) else None
            )

            duck_err = None
            if not d_ok:
                raw_err = str(duck.get("error") or "failed")
                duck_err = "OOM" if "Out of Memory" in raw_err or "OutOfMemory" in raw_err else raw_err.splitlines()[0][:80]

            row: dict = {
                "id": qid,
                "suite": suite,
                "goose_status": "ok" if g_ok else "error",
                "goose_s": g_s,
                "goose_rss_gib": g_rss,
                "goose_spill_gib": g_sp,
                "duck_status": "ok" if d_ok else ("oom" if duck_err == "OOM" else "error"),
                "duck_s": d_s,
                "duck_rss_gib": d_rss,
                "duck_spill_gib": d_sp,
                "duck_error": duck_err,
                "speedup_vs_duck": speedup,
                "ratio_vs_duck": ratio,
                "verified": bool(cand.get("verified") and (not d_ok or duck.get("verified"))),
            }
            if base is not None:
                row["base_status"] = "ok" if b_ok else "error"
                row["base_s"] = b_s
                row["base_rss_gib"] = b_rss
                row["delta_vs_base_pct"] = delta_base_pct
            queries_out.append(row)

    # Sort canonically: TPC-H Q01..Q22 then TPC-DS DS01..DS99
    def sort_key(r: dict) -> tuple[int, int, str]:
        suite_ord = 0 if r["suite"] == "tpch" else 1
        digits = "".join(ch for ch in r["id"] if ch.isdigit())
        return (suite_ord, int(digits) if digits else 0, r["id"])

    queries_out.sort(key=sort_key)

    tpch_rows = [r for r in queries_out if r["suite"] == "tpch"]
    tpcds_rows = [r for r in queries_out if r["suite"] == "tpcds"]

    summary: dict[str, dict] = {"all": _suite_summary(queries_out)}
    if tpch_rows:
        summary["tpch"] = _suite_summary(tpch_rows)
    if tpcds_rows:
        summary["tpcds"] = _suite_summary(tpcds_rows)

    return {
        "run_id": run_id,
        "label": label or f"SF{scale_factor} · {instance_type} ({cand_sha})",
        "date": run_date,
        "commit_date": commit_date or f"{run_date}T00:00:00Z",
        "scale_factor": scale_factor,
        "hardware": hw,
        "goose_revision": cand_sha,
        "goose_commit": commit_full or cand_sha,
        "base_revision": base_sha,
        "base_label": base_label or (f"Pre-refactor ({base_sha})" if base_sha else None),
        "duckdb_version": duck_ver,
        "threads": threads,
        "memory_gib": memory_gib,
        "pairs_per_query": pairs_per_query,
        "cold_cache_protocol": "sync + drop_caches=3 + mincore()==0 before every arm",
        "datasets": datasets_meta,
        "summary": summary,
        "queries": queries_out,
    }


def build_index_entry(run: dict, file_name: str) -> dict:
    s = run["summary"]["all"]
    return {
        "run_id": run["run_id"],
        "label": run["label"],
        "file": file_name,
        "date": run["date"],
        "commit_date": run["commit_date"],
        "scale_factor": run["scale_factor"],
        "instance_type": run["hardware"]["instance_type"],
        "vcpus": run["hardware"]["vcpus"],
        "ram_gib": run["hardware"]["ram_gib"],
        "goose_revision": run["goose_revision"],
        "goose_commit": run["goose_commit"],
        "base_revision": run.get("base_revision"),
        "duckdb_version": run["duckdb_version"],
        "total_queries": s["total_queries"],
        "goose_total_all_s": s["goose_total_all_s"],
        "goose_total_common_s": s["goose_total_common_s"],
        "duck_total_common_s": s["duck_total_common_s"],
        "speedup_vs_duck": s["speedup_vs_duck"],
        "geomean_goose_over_duck": s["geomean_goose_over_duck"],
        "goose_wins": s["goose_wins"],
        "duck_wins": s["duck_wins"],
        "duck_failed": s["duck_failed"],
        "goose_max_rss_gib": s["goose_max_rss_gib"],
        "duck_max_rss_gib": s["duck_max_rss_gib"],
        "goose_total_spill_gib": s["goose_total_spill_gib"],
        "duck_total_spill_gib": s["duck_total_spill_gib"],
        "delta_vs_base_pct": s.get("delta_vs_base_pct"),
    }


def write_index(matrix_dir: Path) -> dict:
    matrix_dir.mkdir(parents=True, exist_ok=True)
    entries = []
    for path in sorted(matrix_dir.glob("*.json")):
        if path.name == "index.json":
            continue
        run = json.loads(path.read_text(encoding="utf-8"))
        entries.append(build_index_entry(run, path.name))

    entries.sort(key=lambda e: (e["commit_date"], e["date"], e["run_id"]))
    index = {
        "schema_version": 1,
        "default_instance_family": "m8gd",
        "trigger_policy": {
            "perf_prefixes": list(PERF_PREFIXES),
            "perf_exact_files": list(PERF_EXACT_FILES),
            "tiers": [
                {
                    "id": "sf100-m8gd4xl",
                    "cadence": "daily-on-perf-diff",
                    "instance_type": "m8gd.4xlarge",
                    "scale_factor": 100,
                    "suites": ["tpch", "tpcds"],
                },
                {
                    "id": "sf1000-m8gd8xl",
                    "cadence": "weekly-or-core-diff",
                    "instance_type": "m8gd.8xlarge",
                    "scale_factor": 1000,
                    "suites": ["tpch", "tpcds"],
                },
                {
                    "id": "sf1000-dist-4xm8gd4xl",
                    "cadence": "on-dist-diff",
                    "instance_type": "4x m8gd.4xlarge",
                    "scale_factor": 1000,
                    "suites": ["tpch", "tpcds"],
                },
            ],
        },
        "runs": entries,
    }
    (matrix_dir / "index.json").write_text(
        json.dumps(index, indent=2) + "\n", encoding="utf-8"
    )
    return index


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--matrix-dir", type=Path, default=MATRIX_DIR)
    parser.add_argument("--check-diff", action="store_true", help="Check whether HEAD has perf-relevant changes since last archive")
    parser.add_argument("--base-sha", help="Explicit base SHA for --check-diff (defaults to latest archived run)")
    parser.add_argument("--head-sha", default="HEAD", help="Head git revision for --check-diff")
    parser.add_argument("--force", action="store_true", help="Force recommended_tiers even when no perf files changed")
    parser.add_argument("--exit-code", action="store_true", help="Return exit code 2 when --check-diff recommends skipping")

    parser.add_argument("--import-ab", nargs="+", type=Path, help="Import one or more raw cloud JSON receipts (TPC-H + TPC-DS)")
    parser.add_argument("--run-id", help="Canonical output file stem (e.g. sf1000-m8gd8xl-6dc51755)")
    parser.add_argument("--date", help="Measurement date YYYY-MM-DD")
    parser.add_argument("--label", help="Human-readable run label")
    parser.add_argument("--base-label", help="Optional label for the pre-refactor baseline arm")
    parser.add_argument("--reindex", action="store_true", help="Rebuild index.json from existing run JSONs")
    args = parser.parse_args(argv)

    if args.check_diff:
        base_sha = args.base_sha
        if not base_sha:
            idx_path = args.matrix_dir / "index.json"
            if idx_path.exists():
                idx = json.loads(idx_path.read_text(encoding="utf-8"))
                if idx.get("runs"):
                    base_sha = idx["runs"][-1]["goose_commit"]
        head_full, head_date = git_rev_info(REPO_ROOT, args.head_sha)
        if not base_sha:
            res = classify_changed_files([], force=True)
            res["reason"] = "no prior archived run found; initial baseline required"
        else:
            changed = git_changed_files(REPO_ROOT, base_sha, head_full)
            res = classify_changed_files(changed, force=args.force)
        res["base_sha"] = base_sha
        res["head_sha"] = head_full[:8]
        res["head_commit"] = head_full
        res["head_date"] = head_date
        print(json.dumps(res, indent=2))
        if args.exit_code and not res["should_run"]:
            return 2
        return 0

    if args.import_ab:
        if not args.run_id or not args.date:
            parser.error("--import-ab requires --run-id and --date")
        first = json.loads(args.import_ab[0].read_text(encoding="utf-8"))
        rev = str(first.get("cand_sha") or first.get("goose_revision", ""))
        commit_full = rev
        commit_date = f"{args.date}T00:00:00Z"
        if rev:
            try:
                commit_full, commit_date = git_rev_info(REPO_ROOT, rev)
            except subprocess.CalledProcessError:
                pass
        run = build_matrix_run(
            args.import_ab,
            run_id=args.run_id,
            run_date=args.date,
            label=args.label,
            commit_full=commit_full,
            commit_date=commit_date,
            base_label=args.base_label,
        )
        args.matrix_dir.mkdir(parents=True, exist_ok=True)
        out_path = args.matrix_dir / f"{args.run_id}.json"
        out_path.write_text(json.dumps(run, separators=(",", ":")) + "\n", encoding="utf-8")
        index = write_index(args.matrix_dir)
        print(
            f"Archived {out_path.name} ({run['summary']['all']['total_queries']}Q, "
            f"{run['summary']['all']['speedup_vs_duck']}x vs DuckDB) -> index has {len(index['runs'])} run(s)"
        )
        return 0

    if args.reindex:
        index = write_index(args.matrix_dir)
        print(f"Reindexed {args.matrix_dir / 'index.json'} ({len(index['runs'])} run(s))")
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
