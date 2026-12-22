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

"""Single-node public benchmark runner for S-32 (m8gd.8xlarge) and S-64 (m8gd.16xlarge).

Enforces the Zero-Tuning Fair Contract:
  - Passes ONLY data catalog path and local NVMe scratch directory (no manual memory/thread tuning).
  - Supports P1 Cold-NVMe (drop_caches=3 + full-path mincore==0 + fresh process + 2-round median, 3rd if >5% spread),
    P2 Hot-Memory (isolated persistent subprocess per engine + 1 warmup + post-warmup EXPLAIN compile split + 3 timed median),
    P4 Native-Goose (Parquet -> .goose v3 conversion timing/size + cold/hot read), and
    P5 Concurrency (1/8/16/32 mixed throughput & p50/p95/p99).
  - Aggregates TPC-DS DS39a + DS39b back into logical DS39 (99/99) before scorecard computation.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import gzip
import json
import os
import pickle
import resource
import shutil
import signal
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

BENCH_ROOT = Path(__file__).resolve().parent.parent
if str(BENCH_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT.parent))

from benchmarks.datasets.manifest import load_suite_queries
from benchmarks.datasets.tpcds_ds39_split import rollup_ds39_results
from benchmarks.profiles.cache import evict_and_verify_cold, list_data_files
from benchmarks.profiles.metrics import (
    compute_suite_scorecard,
    load_profiles_config,
    percentile,
    render_scorecard_markdown,
)
from benchmarks.profiles.telemetry import read_proc_io, read_vmrss_bytes
from benchmarks.verify.oracle import normalized_rows_digest, verify_query_results


def quote_sql_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def quote_sql_str(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_local_goosefile(data_dir: Path) -> str:
    return (
        '[defaults]\n'
        'catalog = "data"\n\n'
        '[catalogs.data]\n'
        'type = "directory"\n'
        f'uri = {json.dumps(str(data_dir.resolve()))}\n'
    )


def register_duckdb_directory(con: Any, data_dir: Path) -> None:
    subdirs = sorted(d for d in data_dir.iterdir() if d.is_dir() and any(d.glob("*.parquet")))
    if subdirs:
        for d in subdirs:
            glob_p = str((d / "*.parquet").resolve())
            con.execute(
                f"CREATE OR REPLACE VIEW {quote_sql_ident(d.name)} AS SELECT * FROM read_parquet({quote_sql_str(glob_p)})"
            )
    else:
        for f in sorted(data_dir.glob("*.parquet")):
            con.execute(
                f"CREATE OR REPLACE VIEW {quote_sql_ident(f.stem)} AS SELECT * FROM read_parquet({quote_sql_str(str(f.resolve()))})"
            )


def open_engine_session(
    engine: str,
    *,
    data_dir: Path,
    scratch_dir: Path,
    workspace_file: Path | None = None,
    goose_lib: str | None = None,
) -> Any:
    """Open an out-of-the-box zero-tuning session (passing ONLY data path + scratch dir)."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    if engine == "duckdb":
        import duckdb

        con = duckdb.connect(config={"temp_directory": str(scratch_dir)})
        register_duckdb_directory(con, data_dir)
        return con
    if engine == "goose":
        if goose_lib:
            os.environ["GOOSE_LIB_PATH"] = goose_lib
        import pygoose

        assert workspace_file is not None
        return pygoose.connect(workspace=workspace_file, scratch_dir=str(scratch_dir))
    raise ValueError(f"Unsupported single-node engine: {engine!r}")


def aggregate_cold_samples(samples: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregate repeated cold rounds; ANY failed/timed-out round fails the query."""
    if not samples:
        return {"status": "error", "verified": False, "error": "no sample", "wall_s": None, "rounds": []}
    failed = [s for s in samples if s.get("status") != "ok" or s.get("wall_s") is None]
    if failed:
        first_fail = failed[0]
        return {
            "status": first_fail.get("status", "error"),
            "verified": False,
            "error": first_fail.get("error"),
            "wall_s": None,
            "rounds": samples,
        }
    return {
        "status": "ok",
        "verified": False,
        "wall_s": statistics.median(float(s["wall_s"]) for s in samples),
        "peak_rss_bytes": int(max(int(s.get("peak_rss_bytes", 0)) for s in samples)),
        "spill_bytes": int(max(int(s.get("spill_bytes", 0)) for s in samples)),
        "io_read_bytes": int(statistics.median(int(s.get("io_read_bytes", 0)) for s in samples)),
        "rows": samples[0].get("rows", 0),
        "digest": samples[0].get("digest"),
        "rounds": samples,
    }


def load_external_oracle(oracle_path: Path | None) -> dict[str, list[list[Any]]]:
    if oracle_path is None or not oracle_path.exists():
        return {}
    raw_bytes = gzip.decompress(oracle_path.read_bytes()) if oracle_path.suffix == ".gz" else oracle_path.read_bytes()
    data = json.loads(raw_bytes.decode("utf-8"))
    return data if isinstance(data, dict) else {}


def execute_single_query_worker(args: argparse.Namespace) -> None:
    """Isolated child process for P1 Cold-NVMe / P4 cold execution."""
    data_dir = Path(args.data_dir).resolve()
    scratch_dir = Path(args.scratch_dir).resolve() / f"spill-{args.engine}-{args.query}-{args.round}"
    out_dir = Path(args.sample_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(scratch_dir, ignore_errors=True)
    scratch_dir.mkdir(parents=True, exist_ok=True)

    sql = Path(args.sql_file).read_text()
    files = list_data_files(data_dir, args.data_ext)
    ws_file = Path(args.workspace_file) if args.workspace_file else None
    db = open_engine_session(
        args.engine,
        data_dir=data_dir,
        scratch_dir=scratch_dir,
        workspace_file=ws_file,
        goose_lib=args.goose_lib or None,
    )

    duck_prof = out_dir / "duck-profile.json"
    if args.engine == "duckdb":
        db.execute(
            "CALL enable_profiling(metrics := ['system.total_bytes_spilled'], "
            "format := 'json', coverage := 'ALL', save_location := ?)",
            [str(duck_prof)],
        ).fetchall()

    resident_after = evict_and_verify_cold(files, require_drop_caches=not args.no_mincore)
    if args.require_mincore_zero and resident_after != 0:
        raise RuntimeError(f"Cold cache check failed: {resident_after} resident bytes remain")

    pre_rss = read_vmrss_bytes()
    io_before = read_proc_io()
    rusage_before = resource.getrusage(resource.RUSAGE_SELF)
    t0 = time.monotonic()
    err_msg: str | None = None
    rows: list[list[Any]] = []
    spill_bytes = 0
    try:
        rows = [list(r) for r in db.sql(sql).fetchall()]
        wall_s = time.monotonic() - t0
        if args.engine == "duckdb" and duck_prof.exists():
            prof = json.loads(duck_prof.read_text())
            spill_bytes = int(prof.get("system", {}).get("total_bytes_spilled", 0))
        elif args.engine == "goose":
            prog = db.progress()
            if prog.get("phase") != "succeeded":
                raise RuntimeError(f"GooseDB query failed: {prog}")
            spill_bytes = int(prog.get("spilled_bytes", 0))
    except Exception as exc:
        wall_s = time.monotonic() - t0
        err_msg = f"{type(exc).__name__}: {exc}"
    finally:
        shutil.rmtree(scratch_dir, ignore_errors=True)

    rusage_after = resource.getrusage(resource.RUSAGE_SELF)
    io_after = read_proc_io()

    if err_msg is None:
        (out_dir / "rows.pkl").write_bytes(pickle.dumps(rows))

    rec = {
        "engine": args.engine,
        "query": args.query,
        "round": args.round,
        "status": "ok" if err_msg is None else "error",
        "error": err_msg,
        "wall_s": wall_s if err_msg is None else None,
        "cpu_core_s": (rusage_after.ru_utime - rusage_before.ru_utime)
        + (rusage_after.ru_stime - rusage_before.ru_stime),
        "peak_rss_bytes": int(rusage_after.ru_maxrss * 1024),
        "pre_rss_bytes": pre_rss,
        "spill_bytes": spill_bytes,
        "io_read_bytes": max(0, io_after.get("read_bytes", 0) - io_before.get("read_bytes", 0)),
        "io_write_bytes": max(0, io_after.get("write_bytes", 0) - io_before.get("write_bytes", 0)),
        "rows": len(rows),
        "digest": normalized_rows_digest(rows) if err_msg is None else None,
        "resident_bytes_before": resident_after,
    }
    (out_dir / "result.json").write_text(json.dumps(rec, indent=2) + "\n")


def execute_hot_engine_worker(args: argparse.Namespace) -> None:
    """Isolated persistent child process for ONE engine under P2 Hot-Memory.

    Isolates VmRSS/ru_maxrss per engine and measures EXPLAIN after warmup with per-query timeout.
    """
    data_dir = Path(args.data_dir).resolve()
    scratch_dir = Path(args.scratch_dir).resolve() / f"hot-spill-{args.engine}"
    out_dir = Path(args.sample_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    queries = json.loads(Path(args.queries_file).read_text())
    ws_file = Path(args.workspace_file) if args.workspace_file else None

    db = open_engine_session(
        args.engine,
        data_dir=data_dir,
        scratch_dir=scratch_dir,
        workspace_file=ws_file,
        goose_lib=args.goose_lib or None,
    )

    timeout_s = int(args.timeout or 1800)
    warmup = int(args.warmup)
    iters = int(args.round)
    results: dict[str, dict[str, Any]] = {}
    rows_dir = out_dir / "rows"
    rows_dir.mkdir(parents=True, exist_ok=True)

    def _on_alarm(_signum: int, _frame: Any) -> None:
        raise TimeoutError(f"query exceeded {timeout_s}s")

    prev_handler = signal.signal(signal.SIGALRM, _on_alarm)
    try:
        for qid, sql in queries.items():
            try:
                last_rows: list[list[Any]] = []
                for _ in range(warmup):
                    signal.alarm(timeout_s)
                    last_rows = [list(r) for r in db.sql(sql).fetchall()]
                    signal.alarm(0)

                # Measure warm EXPLAIN compile time after metadata/table handles are warm.
                signal.alarm(timeout_s)
                t_c0 = time.monotonic()
                db.sql(f"EXPLAIN {sql}").fetchall()
                compile_s = time.monotonic() - t_c0
                signal.alarm(0)

                walls: list[float] = []
                for _ in range(iters):
                    signal.alarm(timeout_s)
                    t0 = time.monotonic()
                    last_rows = [list(r) for r in db.sql(sql).fetchall()]
                    walls.append(time.monotonic() - t0)
                    signal.alarm(0)

                (rows_dir / f"{qid}.pkl").write_bytes(pickle.dumps(last_rows))
                med = statistics.median(walls)
                rusage = resource.getrusage(resource.RUSAGE_SELF)
                results[qid] = {
                    "status": "ok",
                    "verified": False,
                    "wall_s": med,
                    "compile_s": round(compile_s, 6),
                    "execute_est_s": round(max(0.0, med - compile_s), 6),
                    "samples_s": walls,
                    "peak_rss_bytes": int(rusage.ru_maxrss * 1024),
                    "spill_bytes": 0,
                    "io_read_bytes": 0,
                    "rows": len(last_rows),
                    "digest": normalized_rows_digest(last_rows),
                }
            except TimeoutError as exc:
                signal.alarm(0)
                results[qid] = {"status": "timeout", "verified": False, "error": str(exc), "wall_s": None}
            except Exception as exc:
                signal.alarm(0)
                results[qid] = {
                    "status": "error",
                    "verified": False,
                    "error": f"{type(exc).__name__}: {exc}",
                    "wall_s": None,
                }
    finally:
        signal.alarm(0)
        signal.signal(signal.SIGALRM, prev_handler)

    (out_dir / "hot_results.json").write_text(json.dumps(results, indent=2) + "\n")


def convert_directory_to_goose(
    parquet_dir: Path,
    goose_dir: Path,
    scratch_dir: Path,
    *,
    goose_lib: str | None = None,
) -> dict[str, Any]:
    """Convert all Parquet tables in `parquet_dir` to `.goose` v3 and return timing/size stats."""
    shutil.rmtree(goose_dir, ignore_errors=True)
    goose_dir.mkdir(parents=True, exist_ok=True)
    ws_file = scratch_dir / "Goosefile-convert.toml"
    ws_file.parent.mkdir(parents=True, exist_ok=True)
    ws_file.write_text(build_local_goosefile(parquet_dir))

    db = open_engine_session(
        "goose",
        data_dir=parquet_dir,
        scratch_dir=scratch_dir / "convert-spill",
        workspace_file=ws_file,
        goose_lib=goose_lib,
    )

    tables: list[tuple[str, int]] = []
    subdirs = sorted(d for d in parquet_dir.iterdir() if d.is_dir() and any(d.glob("*.parquet")))
    if subdirs:
        for d in subdirs:
            tables.append((d.name, sum(p.stat().st_size for p in d.glob("*.parquet"))))
    else:
        for f in sorted(parquet_dir.glob("*.parquet")):
            tables.append((f.stem, f.stat().st_size))

    per_table: dict[str, dict[str, Any]] = {}
    t_all = time.monotonic()
    for tbl, pq_bytes in tables:
        dst = goose_dir / f"{tbl}.goose"
        t0 = time.monotonic()
        db.sql(
            f"COPY (SELECT * FROM {quote_sql_ident(tbl)}) TO {quote_sql_str(str(dst))} "
            f"(FORMAT GOOSE, TABLE {quote_sql_str(tbl)}, OVERWRITE true)"
        ).fetchall()
        dt = time.monotonic() - t0
        gs_bytes = dst.stat().st_size
        per_table[tbl] = {
            "wall_s": round(dt, 3),
            "parquet_bytes": pq_bytes,
            "goose_bytes": gs_bytes,
            "size_ratio": round(gs_bytes / max(1, pq_bytes), 4),
        }
    total_s = time.monotonic() - t_all
    pq_tot = sum(v["parquet_bytes"] for v in per_table.values())
    gs_tot = sum(v["goose_bytes"] for v in per_table.values())
    return {
        "total_wall_s": round(total_s, 2),
        "parquet_total_gib": round(pq_tot / (1 << 30), 3),
        "goose_total_gib": round(gs_tot / (1 << 30), 3),
        "size_ratio": round(gs_tot / max(1, pq_tot), 4),
        "tables": per_table,
    }


def _apply_verification(
    suite: str,
    queries: dict[str, str],
    results_by_engine: dict[str, dict[str, Any]],
    rows_by_qid: dict[str, dict[str, list[list[Any]]]],
    external_oracle: dict[str, list[list[Any]]],
) -> None:
    """Verify engine outputs strictly against external oracle or paired reference engine."""
    for qid, sql in queries.items():
        by_eng = rows_by_qid.get(qid, {})
        ext_ref = external_oracle.get(qid)
        ref_engine = "duckdb" if "duckdb" in by_eng else None

        for eng, rec in ((e, results_by_engine[e][qid]) for e in results_by_engine if qid in results_by_engine[e]):
            if rec.get("status") != "ok":
                rec["verified"] = False
                continue
            rows = by_eng.get(eng)
            if rows is None:
                rec["verified"] = False
                continue
            if ext_ref is not None:
                try:
                    rec["verify_mode"] = verify_query_results(qid, sql, ext_ref, rows, suite=suite)
                    rec["verified"] = True
                except Exception as exc:
                    rec["verified"] = False
                    rec["status"] = "mismatch"
                    rec["verify_error"] = str(exc)
            elif ref_engine is not None and len(by_eng) >= 2:
                if eng == ref_engine:
                    # Reference engine is marked verified once at least one peer matches it.
                    continue
                try:
                    rec["verify_mode"] = verify_query_results(qid, sql, by_eng[ref_engine], rows, suite=suite)
                    rec["verified"] = True
                    results_by_engine[ref_engine][qid]["verified"] = True
                    results_by_engine[ref_engine][qid]["verify_mode"] = "reference_parity"
                except Exception as exc:
                    rec["verified"] = False
                    rec["status"] = "mismatch"
                    rec["verify_error"] = str(exc)
            else:
                # Single engine with no external oracle must NEVER self-certify as verified.
                rec["verified"] = False
                rec["verify_mode"] = "unverified"


def run_cold_profile(
    args: argparse.Namespace,
    queries: dict[str, str],
    *,
    data_dir: Path,
    data_ext: str,
    engines: list[str],
    prof_cfg: dict[str, Any],
    external_oracle: dict[str, list[list[Any]]],
) -> dict[str, dict[str, Any]]:
    work_dir = Path(args.scratch_dir).resolve() / f"work-{args.suite}-{args.profile}"
    work_dir.mkdir(parents=True, exist_ok=True)
    ws_file = work_dir / "Goosefile.toml"
    ws_file.write_text(build_local_goosefile(data_dir))

    timeout_s = int(args.timeout or load_profiles_config()["query_timeout_s"])
    rounds_base = int(args.rounds or prof_cfg.get("timed_rounds", 2))
    spread_limit = prof_cfg.get("extra_round_if_spread_pct_gt")
    results_by_engine: dict[str, dict[str, Any]] = {eng: {} for eng in engines}
    rows_by_qid: dict[str, dict[str, list[list[Any]]]] = {}

    for idx, (qid, sql) in enumerate(queries.items(), start=1):
        sql_file = work_dir / f"{qid}.sql"
        sql_file.write_text(sql)
        engine_order = engines if idx % 2 == 1 else list(reversed(engines))

        for eng in engine_order:
            samples: list[dict[str, Any]] = []
            max_rounds = rounds_base + (1 if spread_limit is not None else 0)
            for rnd in range(1, max_rounds + 1):
                if rnd > rounds_base:
                    ok_walls = [s["wall_s"] for s in samples if s.get("status") == "ok" and s.get("wall_s") is not None]
                    if len(ok_walls) < rounds_base:
                        break
                    spread_pct = (max(ok_walls) - min(ok_walls)) / max(1e-6, min(ok_walls)) * 100.0
                    if spread_pct <= float(spread_limit):
                        break

                sdir = work_dir / "samples" / f"{qid}-{eng}-r{rnd}"
                shutil.rmtree(sdir, ignore_errors=True)
                cmd = [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--worker",
                    "--engine", eng,
                    "--query", qid,
                    "--round", str(rnd),
                    "--sql-file", str(sql_file),
                    "--data-dir", str(data_dir),
                    "--data-ext", data_ext,
                    "--scratch-dir", str(args.scratch_dir),
                    "--sample-dir", str(sdir),
                    "--workspace-file", str(ws_file),
                ]
                if args.goose_lib:
                    cmd.extend(["--goose-lib", args.goose_lib])
                if args.no_mincore:
                    cmd.append("--no-mincore")
                elif prof_cfg.get("verify_mincore_zero"):
                    cmd.append("--require-mincore-zero")
                try:
                    p = subprocess.run(cmd, timeout=timeout_s)
                    if (sdir / "result.json").exists():
                        rec = json.loads((sdir / "result.json").read_text())
                    else:
                        rec = {"status": "crash", "error": f"rc={p.returncode}", "wall_s": None}
                except subprocess.TimeoutExpired:
                    rec = {"status": "timeout", "error": f"exceeded {timeout_s}s", "wall_s": None}
                samples.append(rec)
                if rnd == 1 and (sdir / "rows.pkl").exists():
                    rows_by_qid.setdefault(qid, {})[eng] = pickle.loads((sdir / "rows.pkl").read_bytes())
                (sdir / "rows.pkl").unlink(missing_ok=True)
                if rec.get("status") != "ok":
                    break

            results_by_engine[eng][qid] = aggregate_cold_samples(samples)

    _apply_verification(args.suite, queries, results_by_engine, rows_by_qid, external_oracle)
    return results_by_engine


def run_hot_profile(
    args: argparse.Namespace,
    queries: dict[str, str],
    *,
    data_dir: Path,
    engines: list[str],
    prof_cfg: dict[str, Any],
    external_oracle: dict[str, list[list[Any]]],
) -> dict[str, dict[str, Any]]:
    work_dir = Path(args.scratch_dir).resolve() / f"work-{args.suite}-{args.profile}"
    work_dir.mkdir(parents=True, exist_ok=True)
    ws_file = work_dir / "Goosefile.toml"
    ws_file.write_text(build_local_goosefile(data_dir))
    q_file = work_dir / "queries.json"
    q_file.write_text(json.dumps(queries, indent=2) + "\n")

    warmup = int(prof_cfg.get("warmup_runs", 1))
    iters = int(args.rounds or prof_cfg.get("timed_rounds", 3))
    timeout_s = int(args.timeout or load_profiles_config()["query_timeout_s"])
    results_by_engine: dict[str, dict[str, Any]] = {}
    rows_by_qid: dict[str, dict[str, list[list[Any]]]] = {}

    for eng in engines:
        sdir = work_dir / f"hot-{eng}"
        shutil.rmtree(sdir, ignore_errors=True)
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "--hot-worker",
            "--engine", eng,
            "--queries-file", str(q_file),
            "--data-dir", str(data_dir),
            "--scratch-dir", str(args.scratch_dir),
            "--sample-dir", str(sdir),
            "--workspace-file", str(ws_file),
            "--warmup", str(warmup),
            "--round", str(iters),
            "--timeout", str(timeout_s),
        ]
        if args.goose_lib:
            cmd.extend(["--goose-lib", args.goose_lib])
        subprocess.run(cmd, check=True)
        results_by_engine[eng] = json.loads((sdir / "hot_results.json").read_text())
        for qid in queries:
            rp = sdir / "rows" / f"{qid}.pkl"
            if rp.exists():
                rows_by_qid.setdefault(qid, {})[eng] = pickle.loads(rp.read_bytes())
                rp.unlink(missing_ok=True)

    _apply_verification(args.suite, queries, results_by_engine, rows_by_qid, external_oracle)
    return results_by_engine


def run_concurrency_profile(
    args: argparse.Namespace,
    queries: dict[str, str],
    *,
    data_dir: Path,
    prof_cfg: dict[str, Any],
) -> dict[str, Any]:
    """P5 mixed concurrency sweep across configured concurrency levels."""
    work_dir = Path(args.scratch_dir).resolve() / f"work-{args.suite}-P5"
    work_dir.mkdir(parents=True, exist_ok=True)
    ws_file = work_dir / "Goosefile.toml"
    ws_file.write_text(build_local_goosefile(data_dir))
    q_list = list(queries.items())
    levels = [int(x) for x in args.concurrency.split(",")] if args.concurrency else prof_cfg["concurrency_levels"]
    duration_s = int(args.duration_s or prof_cfg["duration_s"])

    sweep: dict[str, Any] = {}
    for conc in levels:
        latencies: list[float] = []
        errors = 0
        deadline = time.monotonic() + duration_s

        def worker_loop(wid: int) -> tuple[list[float], int]:
            local_lat: list[float] = []
            local_err = 0
            db = open_engine_session(
                "goose",
                data_dir=data_dir,
                scratch_dir=work_dir / f"p5-c{conc}-w{wid}",
                workspace_file=ws_file,
                goose_lib=args.goose_lib or None,
            )
            step = wid
            while time.monotonic() < deadline:
                _, sql = q_list[step % len(q_list)]
                step += 1
                t0 = time.monotonic()
                try:
                    db.sql(sql).fetchall()
                    local_lat.append(time.monotonic() - t0)
                except Exception:
                    local_err += 1
            return local_lat, local_err

        t_start = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as ex:
            for lats, errs in ex.map(worker_loop, range(conc)):
                latencies.extend(lats)
                errors += errs
        elapsed = max(1e-6, time.monotonic() - t_start)
        sweep[f"c{conc}"] = {
            "concurrency": conc,
            "duration_s": round(elapsed, 2),
            "completed_queries": len(latencies),
            "errors": errors,
            "qps": round(len(latencies) / elapsed, 3),
            "p50_s": round(percentile(latencies, 50.0), 4),
            "p95_s": round(percentile(latencies, 95.0), 4),
            "p99_s": round(percentile(latencies, 99.0), 4),
        }
    return sweep


def main() -> None:
    ap = argparse.ArgumentParser(description="GooseDB single-node public benchmark runner (S-32 / S-64)")
    ap.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--hot-worker", action="store_true", help=argparse.SUPPRESS)
    ap.add_argument("--tier", default="S-32", choices=["S-32", "S-64"])
    ap.add_argument("--profile", default="P1", choices=["P1", "P2", "P4", "P5"])
    ap.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    ap.add_argument("--scale", default="1000")
    ap.add_argument("--data-dir", type=Path)
    ap.add_argument("--goose-data-dir", type=Path, default=None)
    ap.add_argument("--scratch-dir", type=Path, default=Path("/mnt/nvme/scratch"))
    ap.add_argument("--oracle-json", type=Path, default=None)
    ap.add_argument("--engines", default="goose,duckdb")
    ap.add_argument("--goose-lib", default="")
    ap.add_argument("--rounds", type=int, default=0)
    ap.add_argument("--timeout", type=int, default=0)
    ap.add_argument("--queries-csv", default="")
    ap.add_argument("--no-mincore", action="store_true")
    ap.add_argument("--concurrency", default="")
    ap.add_argument("--duration-s", type=int, default=0)
    ap.add_argument("--out", type=Path, default=Path("results/single_node.json"))
    # worker flags
    ap.add_argument("--engine", default="goose")
    ap.add_argument("--query", default="")
    ap.add_argument("--round", type=int, default=1)
    ap.add_argument("--warmup", type=int, default=1)
    ap.add_argument("--sql-file", default="")
    ap.add_argument("--queries-file", default="")
    ap.add_argument("--data-ext", default="parquet")
    ap.add_argument("--sample-dir", default="")
    ap.add_argument("--workspace-file", default="")
    ap.add_argument("--require-mincore-zero", action="store_true")
    args = ap.parse_args()

    if args.worker:
        execute_single_query_worker(args)
        return
    if args.hot_worker:
        execute_hot_engine_worker(args)
        return

    assert args.data_dir is not None, "--data-dir is required"
    prof_all = load_profiles_config()
    prof_cfg = prof_all["profiles"][args.profile]
    queries = load_suite_queries(args.suite, args.data_dir)
    if args.queries_csv:
        allow = {q.strip() for q in args.queries_csv.split(",") if q.strip()}
        queries = {k: v for k, v in queries.items() if k in allow}

    external_oracle = load_external_oracle(args.oracle_json)
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    logical_q_count = len(rollup_ds39_results({k: {"status": "ok", "wall_s": 0.0} for k in queries}))
    report: dict[str, Any] = {
        "tier": args.tier,
        "profile": args.profile,
        "profile_name": prof_cfg["name"],
        "suite": args.suite,
        "scale": args.scale,
        "zero_tuning": True,
        "statement_count": len(queries),
        "query_count": logical_q_count,
    }

    if args.profile == "P5":
        report["concurrency"] = run_concurrency_profile(args, queries, data_dir=args.data_dir, prof_cfg=prof_cfg)
    elif args.profile == "P4":
        gs_dir = args.goose_data_dir or (args.scratch_dir / f"{args.suite}-sf{args.scale}-goose")
        report["conversion"] = convert_directory_to_goose(
            args.data_dir, gs_dir, args.scratch_dir, goose_lib=args.goose_lib or None
        )
        per_engine = run_cold_profile(
            args,
            queries,
            data_dir=gs_dir,
            data_ext="goose",
            engines=["goose"],
            prof_cfg=prof_cfg,
            external_oracle=external_oracle,
        )
        rolled = rollup_ds39_results(per_engine["goose"]) if args.suite == "tpcds" else per_engine["goose"]
        report["engines"] = {"goose": rolled}
        report["scorecards"] = {
            "goose_native": compute_suite_scorecard(
                rolled, tier_name=args.tier, total_expected_queries=logical_q_count
            )
        }
    elif args.profile == "P2":
        per_engine = run_hot_profile(
            args, queries, data_dir=args.data_dir, engines=engines, prof_cfg=prof_cfg, external_oracle=external_oracle
        )
        rolled = {
            eng: (rollup_ds39_results(recs) if args.suite == "tpcds" else recs)
            for eng, recs in per_engine.items()
        }
        report["engines"] = rolled
        report["scorecards"] = {
            eng: compute_suite_scorecard(recs, tier_name=args.tier, total_expected_queries=logical_q_count)
            for eng, recs in rolled.items()
        }
    else:
        per_engine = run_cold_profile(
            args,
            queries,
            data_dir=args.data_dir,
            data_ext="parquet",
            engines=engines,
            prof_cfg=prof_cfg,
            external_oracle=external_oracle,
        )
        rolled = {
            eng: (rollup_ds39_results(recs) if args.suite == "tpcds" else recs)
            for eng, recs in per_engine.items()
        }
        report["engines"] = rolled
        report["scorecards"] = {
            eng: compute_suite_scorecard(recs, tier_name=args.tier, total_expected_queries=logical_q_count)
            for eng, recs in rolled.items()
        }

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    if "scorecards" in report:
        md = render_scorecard_markdown(
            f"{args.tier} · {args.suite.upper()} SF{args.scale} · {args.profile} ({prof_cfg['name']})",
            [(f"{eng} ({args.tier})", sc) for eng, sc in report["scorecards"].items()],
        )
        args.out.with_suffix(".md").write_text(md)
        print(md)


if __name__ == "__main__":
    main()
