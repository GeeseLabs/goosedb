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

"""Shared execution, hashing, S3 sync, and Schema v1 receipt helpers for GooseDB benchmarks."""

from __future__ import annotations

import hashlib
import json
import math
import os
import platform
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent

SCHEMA_VERSION = 1
VALID_ENGINES = ("goose", "duckdb", "both")
VALID_PROFILES = ("smoke", "full")
VALID_STATUSES = ("ok", "failed")

MAX_IDLE_LOAD_FRACTION = 0.25

TOP_LEVEL_KEYS = ("schema_version", "suite", "meta", "summary", "cases")
META_KEYS = (
    "git_sha",
    "date_utc",
    "hardware",
    "hardware_target",
    "threads",
    "build_profile",
    "warmup_runs",
    "measured_runs",
    "engine",
    "profile",
    "seed",
    "dataset",
)
SUMMARY_KEYS = (
    "total_cases",
    "passed",
    "failed",
    "hash_mismatches",
    "total_cold_ms",
    "total_median_ms",
    "geomean_ms",
    "duckdb_geomean_ratio",
    "baseline_regressions",
)
CASE_KEYS = (
    "id",
    "group",
    "name",
    "sql",
    "cold_ms",
    "hot_ms",
    "median_ms",
    "min_ms",
    "max_ms",
    "peak_rss_mib",
    "cpu_avg_cores",
    "row_count",
    "result_hash",
    "duckdb_cold_ms",
    "duckdb_median_ms",
    "duckdb_row_count",
    "duckdb_hash",
    "hash_match",
    "ratio_vs_duckdb",
    "ratio_vs_baseline",
    "assertions",
    "status",
    "notes",
)


class BenchError(Exception):
    """Raised when a benchmark execution, preparation, or validation step fails."""


@dataclass(frozen=True)
class RunResult:
    """Single execution outcome for one query on one engine."""

    wall_ms: float
    cpu_avg_cores: float
    peak_rss_mib: float
    row_count: int
    result_hash: str
    rows: list[list[Any]]


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_finite_number(value: Any) -> bool:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def default_goose() -> str:
    env = os.environ.get("GOOSE_BIN")
    if env:
        return env
    exe = "goose.exe" if os.name == "nt" else "goose"
    target = Path(os.environ.get("CARGO_TARGET_DIR", REPO_ROOT / "target"))
    for profile in ("release", "debug"):
        built = target / profile / exe
        if built.is_file():
            return str(built)
    on_path = shutil.which("goose")
    if on_path:
        return on_path
    return str(target / "release" / exe)


def default_duckdb_python() -> str | None:
    """Return a Python interpreter that can `import duckdb`, or None."""
    env = os.environ.get("DUCKDB_PYTHON")
    if env and Path(env).is_file():
        return env
    try:
        import duckdb  # noqa: F401

        return sys.executable
    except ImportError:
        return None


def git_sha() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short=8", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def hardware() -> str:
    return f"{os.cpu_count() or 1} vCPU {platform.machine()} {platform.system()}"


def host_load() -> float | None:
    try:
        return os.getloadavg()[0]
    except (AttributeError, OSError):
        return None


def check_host_idle(allow_busy: bool) -> None:
    load = host_load()
    cpus = os.cpu_count() or 1
    if load is None:
        return
    print(f"host load average {load:.2f} on {cpus} CPUs")
    if load > MAX_IDLE_LOAD_FRACTION * cpus and not allow_busy:
        raise BenchError(
            f"load average {load:.2f} exceeds {MAX_IDLE_LOAD_FRACTION:.0%} of {cpus} CPUs; "
            "wait for an idle host or pass --allow-busy"
        )


def drop_os_caches() -> bool:
    """Best-effort Linux page-cache drop for cold-run isolation. Returns True on success."""
    if not sys.platform.startswith("linux"):
        return False
    drop_path = Path("/proc/sys/vm/drop_caches")
    if not drop_path.exists():
        return False
    try:
        os.sync()
        drop_path.write_text("3\n", encoding="utf-8")
        return True
    except OSError:
        return False


def wait_child(proc: subprocess.Popen[bytes], timeout: float) -> tuple[int, float, float, float]:
    """Wait for a child process and return (returncode, wall_s, cpu_s, peak_rss_mib)."""
    start = time.monotonic()
    if hasattr(os, "wait4"):
        deadline = start + timeout
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() > deadline:
                proc.kill()
                proc.wait()
                raise BenchError(f"timed out after {timeout:.0f}s")
            time.sleep(0.002)
        wall = time.monotonic() - start
        proc.returncode = os.waitstatus_to_exitcode(status)
        scale = 1.0 if sys.platform == "darwin" else 1024.0
        rss_mib = usage.ru_maxrss * scale / (1024.0 * 1024.0)
        return proc.returncode, wall, usage.ru_utime + usage.ru_stime, rss_mib
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        proc.wait()
        raise BenchError(f"timed out after {timeout:.0f}s") from exc
    return proc.returncode, time.monotonic() - start, 0.0, 0.0


_DECIMAL_STR_RE = re.compile(r"^-?(?:0|[1-9]\d*)\.\d+$")


def canonicalize_value(value: Any) -> str:
    """Produce a deterministic cross-engine canonical string for one scalar cell."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "Inf" if value > 0 else "-Inf"
        if value == 0.0:
            return "0"
        if value.is_integer() and -9007199254740992.0 < value < 9007199254740992.0:
            return str(int(value))
        return f"{value:.10g}"
    if isinstance(value, str):
        if value in ("Infinity", "+Infinity", "Inf", "+Inf"):
            return "Inf"
        if value in ("-Infinity", "-Inf"):
            return "-Inf"
        if value == "NaN":
            return "NaN"
        if _DECIMAL_STR_RE.match(value):
            dec = Decimal(value)
            if dec == 0:
                return "0"
            normalized = format(dec, "f").rstrip("0").rstrip(".")
            return "0" if normalized in ("", "-0") else normalized
        # Normalize ISO timestamp separator T -> space so DuckDB and GooseDB match.
        if (
            len(value) >= 19
            and value[4:5] == "-"
            and value[7:8] == "-"
            and value[10:11] == "T"
            and value[13:14] == ":"
        ):
            return value[:10] + " " + value[11:]
        return value
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def hash_rows(rows: list[list[Any]], *, ordered: bool = True) -> tuple[int, str]:
    """Return `(row_count, sha256_prefix_16)` for canonicalized rows."""
    canon_rows = [
        "\x1f".join(canonicalize_value(cell) for cell in row)
        for row in rows
    ]
    if not ordered:
        canon_rows.sort()
    digest = hashlib.sha256()
    for line in canon_rows:
        digest.update(line.encode("utf-8"))
        digest.update(b"\x1e")
    return len(canon_rows), digest.hexdigest()[:16]


def write_goosefile_tables(path: Path, tables: dict[str, str]) -> Path:
    """Write a minimal Goosefile.toml mapping table names to Parquet paths/globs."""
    lines = ["# Auto-generated benchmark table bindings"]
    for name in sorted(tables):
        uri = tables[name].replace("\\", "\\\\").replace('"', '\\"')
        lines.append(f"[tables.{name}]")
        lines.append(f'uri = "{uri}"')
        lines.append('format = "parquet"')
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def _parse_json_objects(text: str) -> list[dict[str, Any]]:
    """Extract all top-level JSON objects from stdout, skipping non-JSON status lines."""
    stripped = text.strip()
    if not stripped:
        raise BenchError("empty JSON output from engine")
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, dict):
            return [parsed]
    except json.JSONDecodeError:
        pass
    decoder = json.JSONDecoder()
    objs: list[dict[str, Any]] = []
    idx = 0
    n = len(stripped)
    while idx < n:
        pos = stripped.find("{", idx)
        if pos == -1:
            break
        try:
            obj, end = decoder.raw_decode(stripped, pos)
            if isinstance(obj, dict):
                objs.append(obj)
            idx = end
        except json.JSONDecodeError:
            idx = pos + 1
    if not objs:
        raise BenchError(f"unparsable JSON output: {stripped[:200]!r}")
    return objs


def run_goose_sql(
    goose_bin: str,
    sql: str,
    *,
    threads: int,
    timeout: float,
    workspace: Path | None = None,
    ordered: bool = True,
    cwd: Path | None = None,
) -> RunResult:
    """Execute SQL in a fresh `goose sql` process and return timing, resource, and hash stats."""
    cmd = [
        goose_bin,
        "sql",
        "--no-config",
        "--no-agent",
        "--no-timing",
        "--format",
        "json",
        "--threads",
        str(threads),
    ]
    if workspace is not None:
        cmd.extend(["-w", str(workspace)])
    else:
        cmd.append("--no-workspace")

    # Pass SQL via a temporary file (`-f`) so wide-schema scripts (e.g. 16k-32k columns,
    # > 250 KiB) never hit Linux MAX_ARG_STRLEN / E2BIG argv limits.
    with (
        tempfile.NamedTemporaryFile(
            mode="w", suffix=".sql", encoding="utf-8", delete=True
        ) as sql_file,
        tempfile.TemporaryFile() as out,
        tempfile.TemporaryFile() as err,
    ):
        sql_file.write(sql)
        sql_file.flush()
        full_cmd = [*cmd, "-f", sql_file.name]
        try:
            proc = subprocess.Popen(
                full_cmd,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=err,
                cwd=cwd or REPO_ROOT,
            )
        except OSError as exc:
            raise BenchError(f"failed to launch goose ({goose_bin}): {exc}") from exc
        code, wall_s, cpu_s, rss_mib = wait_child(proc, timeout)
        out.seek(0)
        err.seek(0)
        stdout = out.read().decode("utf-8", "replace")
        stderr = err.read(2048).decode("utf-8", "replace")
    if code != 0:
        raise BenchError(f"goose exited with {code}: {stderr.strip()[:400]}")
    objs = _parse_json_objects(stdout)
    payload = objs[-1]
    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise BenchError(f"missing rows array in goose JSON output: {stdout[:200]!r}")
    summed_ms = sum(float(o.get("wall_ms", 0.0)) for o in objs if _is_finite_number(o.get("wall_ms")))
    wall_ms = summed_ms if summed_ms > 0.0 else max(wall_s * 1000.0, 0.001)
    cpu_cores = cpu_s / wall_s if wall_s > 0.0 else 0.0
    row_count, result_hash = hash_rows(rows, ordered=ordered)
    return RunResult(
        wall_ms=wall_ms,
        cpu_avg_cores=cpu_cores,
        peak_rss_mib=rss_mib,
        row_count=row_count,
        result_hash=result_hash,
        rows=rows,
    )


_DUCKDB_DRIVER = """
import json, sys, time
import duckdb

cfg = json.loads(sys.stdin.read())
con = duckdb.connect(":memory:")
con.execute(f"PRAGMA threads={int(cfg['threads'])}")
for name, uri in cfg.get("tables", {}).items():
    uri_esc = uri.replace("'", "''")
    con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{uri_esc}')")
setup = cfg.get("setup_sql")
if setup:
    con.execute(setup)
t0 = time.perf_counter()
res = con.execute(cfg["sql"])
raw_rows = res.fetchall() if res.description is not None else []
wall_ms = (time.perf_counter() - t0) * 1000.0

def norm(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    return str(v)

rows = [[norm(c) for c in row] for row in raw_rows]
json.dump({"wall_ms": wall_ms, "rows": rows}, sys.stdout)
"""


def run_duckdb_sql(
    sql: str,
    *,
    threads: int,
    timeout: float,
    tables: dict[str, str] | None = None,
    setup_sql: str | None = None,
    ordered: bool = True,
    duckdb_python: str | None = None,
) -> RunResult:
    """Execute SQL in an isolated DuckDB Python subprocess with wait4 accounting."""
    py = duckdb_python or default_duckdb_python()
    if not py:
        raise BenchError(
            "DuckDB Python package not found; install `duckdb` or set DUCKDB_PYTHON"
        )
    payload_in = json.dumps(
        {
            "threads": threads,
            "tables": tables or {},
            "setup_sql": setup_sql,
            "sql": sql,
        }
    ).encode("utf-8")

    with tempfile.TemporaryFile() as inp, tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        inp.write(payload_in)
        inp.seek(0)
        try:
            proc = subprocess.Popen(
                [py, "-c", _DUCKDB_DRIVER],
                stdin=inp,
                stdout=out,
                stderr=err,
                cwd=REPO_ROOT,
            )
        except OSError as exc:
            raise BenchError(f"failed to launch duckdb python ({py}): {exc}") from exc
        code, wall_s, cpu_s, rss_mib = wait_child(proc, timeout)
        out.seek(0)
        err.seek(0)
        stdout = out.read().decode("utf-8", "replace")
        stderr = err.read(2048).decode("utf-8", "replace")
    if code != 0:
        raise BenchError(f"duckdb exited with {code}: {stderr.strip()[:400]}")
    data = _parse_json_objects(stdout)[-1]
    rows = data.get("rows", [])
    wall_ms = float(data.get("wall_ms", wall_s * 1000.0))
    if wall_ms <= 0.0:
        wall_ms = max(wall_s * 1000.0, 0.001)
    cpu_cores = cpu_s / wall_s if wall_s > 0.0 else 0.0
    row_count, result_hash = hash_rows(rows, ordered=ordered)
    return RunResult(
        wall_ms=wall_ms,
        cpu_avg_cores=cpu_cores,
        peak_rss_mib=rss_mib,
        row_count=row_count,
        result_hash=result_hash,
        rows=rows,
    )


def geometric_mean(values: list[float]) -> float:
    positives = [float(v) for v in values if v is not None and float(v) > 0.0]
    if not positives:
        return 0.0
    return math.exp(sum(math.log(v) for v in positives) / len(positives))


def load_baseline_medians(path: Path) -> dict[str, float]:
    """Load `{case_id: median_ms}` from a prior Schema v1 receipt JSON file."""
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("cases"), list):
        raise BenchError(f"invalid baseline receipt: {path}")
    out: dict[str, float] = {}
    for case in data["cases"]:
        if isinstance(case, dict) and case.get("status") == "ok" and _is_finite_number(case.get("median_ms")):
            med = float(case["median_ms"])
            if med > 0.0:
                out[str(case["id"])] = med
    return out


def make_empty_case(case_id: str, group: str, name: str, sql: str, notes: str = "") -> dict[str, Any]:
    return {
        "id": case_id,
        "group": group,
        "name": name,
        "sql": sql,
        "cold_ms": 0.0,
        "hot_ms": [],
        "median_ms": 0.0,
        "min_ms": 0.0,
        "max_ms": 0.0,
        "peak_rss_mib": 0.0,
        "cpu_avg_cores": 0.0,
        "row_count": 0,
        "result_hash": "",
        "duckdb_cold_ms": None,
        "duckdb_median_ms": None,
        "duckdb_row_count": None,
        "duckdb_hash": None,
        "hash_match": None,
        "ratio_vs_duckdb": None,
        "ratio_vs_baseline": None,
        "assertions": [],
        "status": "failed",
        "notes": notes,
    }


def summarize_runs(runs: list[RunResult], cold: RunResult | None = None) -> dict[str, Any]:
    """Aggregate cold and hot RunResult measurements into canonical case fields."""
    if not runs:
        raise BenchError("at least one measured run is required")
    latencies = [r.wall_ms for r in runs]
    median_ms = round(statistics.median(latencies), 3)
    cold_ms = round(cold.wall_ms, 3) if cold is not None else round(latencies[0], 3)
    ref = runs[-1]
    return {
        "cold_ms": cold_ms,
        "hot_ms": [round(v, 3) for v in latencies],
        "median_ms": median_ms,
        "min_ms": round(min(latencies), 3),
        "max_ms": round(max(latencies), 3),
        "peak_rss_mib": round(max(r.peak_rss_mib for r in runs), 1),
        "cpu_avg_cores": round(statistics.median(r.cpu_avg_cores for r in runs), 2),
        "row_count": ref.row_count,
        "result_hash": ref.result_hash,
    }


def build_suite_receipt(
    suite: str,
    meta: dict[str, Any],
    cases: list[dict[str, Any]],
    *,
    max_regression: float = 1.25,
) -> dict[str, Any]:
    """Build and validate a canonical Schema v1 benchmark receipt."""
    passed = sum(1 for c in cases if c.get("status") == "ok")
    failed = len(cases) - passed
    hash_mismatches = sum(1 for c in cases if c.get("hash_match") is False)
    ok_cases = [c for c in cases if c.get("status") == "ok"]
    total_cold_ms = round(sum(float(c["cold_ms"]) for c in ok_cases), 2)
    total_median_ms = round(sum(float(c["median_ms"]) for c in ok_cases), 2)
    geomean_ms = round(geometric_mean([float(c["median_ms"]) for c in ok_cases]), 3)
    duck_ratios = [
        float(c["ratio_vs_duckdb"])
        for c in ok_cases
        if _is_finite_number(c.get("ratio_vs_duckdb")) and float(c["ratio_vs_duckdb"]) > 0.0
    ]
    duckdb_geomean_ratio = round(geometric_mean(duck_ratios), 3) if duck_ratios else None
    baseline_regressions = sum(
        1
        for c in cases
        if _is_finite_number(c.get("ratio_vs_baseline"))
        and float(c["ratio_vs_baseline"]) > max_regression
    )

    receipt: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "suite": suite,
        "meta": {key: meta[key] for key in META_KEYS},
        "summary": {
            "total_cases": len(cases),
            "passed": passed,
            "failed": failed,
            "hash_mismatches": hash_mismatches,
            "total_cold_ms": total_cold_ms,
            "total_median_ms": total_median_ms,
            "geomean_ms": geomean_ms,
            "duckdb_geomean_ratio": duckdb_geomean_ratio,
            "baseline_regressions": baseline_regressions,
        },
        "cases": [{key: c[key] for key in CASE_KEYS} for c in cases],
    }
    errors = validate_suite_receipt(receipt, expected_suite=suite)
    if errors:
        raise ValueError("Generated receipt failed validation: " + "; ".join(errors))
    return receipt


def validate_suite_receipt(data: Any, *, expected_suite: str | None = None) -> list[str]:
    """Validate a Schema v1 benchmark receipt. Returns error strings (empty if valid)."""
    errors: list[str] = []
    if not isinstance(data, dict):
        return ["top-level value must be a JSON object"]

    for key in TOP_LEVEL_KEYS:
        if key not in data:
            errors.append(f"missing top-level key '{key}'")
    extra_top = sorted(set(data.keys()) - set(TOP_LEVEL_KEYS))
    if extra_top:
        errors.append(f"unexpected top-level keys: {extra_top}")
    if errors:
        return errors

    if not _is_int(data["schema_version"]) or data["schema_version"] != SCHEMA_VERSION:
        errors.append(f"schema_version must be {SCHEMA_VERSION}")
    if not isinstance(data["suite"], str) or not data["suite"].strip():
        errors.append("suite must be a non-empty string")
    elif expected_suite is not None and data["suite"] != expected_suite:
        errors.append(f"suite must be '{expected_suite}'")

    meta = data["meta"]
    if not isinstance(meta, dict):
        errors.append("meta must be an object")
    else:
        for key in META_KEYS:
            if key not in meta:
                errors.append(f"missing meta.{key}")
        extra_meta = sorted(set(meta.keys()) - set(META_KEYS))
        if extra_meta:
            errors.append(f"unexpected meta keys: {extra_meta}")
        if not any(e.startswith("missing meta.") for e in errors):
            for s_key in ("git_sha", "date_utc", "hardware", "hardware_target", "build_profile", "dataset"):
                if not isinstance(meta[s_key], str) or not meta[s_key].strip():
                    errors.append(f"meta.{s_key} must be a non-empty string")
            if meta["engine"] not in VALID_ENGINES:
                errors.append(f"meta.engine must be one of {VALID_ENGINES}")
            if meta["profile"] not in VALID_PROFILES:
                errors.append(f"meta.profile must be one of {VALID_PROFILES}")
            if not _is_int(meta["threads"]) or meta["threads"] < 1:
                errors.append("meta.threads must be an integer >= 1")
            if not _is_int(meta["warmup_runs"]) or meta["warmup_runs"] < 0:
                errors.append("meta.warmup_runs must be an integer >= 0")
            if not _is_int(meta["measured_runs"]) or meta["measured_runs"] < 1:
                errors.append("meta.measured_runs must be an integer >= 1")
            if not _is_int(meta["seed"]):
                errors.append("meta.seed must be an integer")

    cases = data["cases"]
    seen_ids: set[str] = set()
    ok_count = 0
    fail_count = 0
    hash_mismatches = 0
    if not isinstance(cases, list):
        errors.append("cases must be an array")
    else:
        for idx, case in enumerate(cases):
            prefix = f"cases[{idx}]"
            if not isinstance(case, dict):
                errors.append(f"{prefix} must be an object")
                continue
            missing = [k for k in CASE_KEYS if k not in case]
            if missing:
                errors.append(f"{prefix} missing keys: {missing}")
                continue
            extra = sorted(set(case.keys()) - set(CASE_KEYS))
            if extra:
                errors.append(f"{prefix} unexpected keys: {extra}")

            cid = case["id"]
            if not isinstance(cid, str) or not cid.strip():
                errors.append(f"{prefix}.id must be a non-empty string")
            elif cid in seen_ids:
                errors.append(f"{prefix}.id duplicate '{cid}'")
            else:
                seen_ids.add(cid)

            for s_key in ("group", "name", "sql"):
                if not isinstance(case[s_key], str) or not case[s_key].strip():
                    errors.append(f"{prefix}.{s_key} must be a non-empty string")
            if not isinstance(case["notes"], str):
                errors.append(f"{prefix}.notes must be a string")
            if not isinstance(case["result_hash"], str):
                errors.append(f"{prefix}.result_hash must be a string")
            if not _is_int(case["row_count"]) or case["row_count"] < 0:
                errors.append(f"{prefix}.row_count must be an integer >= 0")

            if not isinstance(case["hot_ms"], list) or not all(
                _is_finite_number(v) and float(v) >= 0.0 for v in case["hot_ms"]
            ):
                errors.append(f"{prefix}.hot_ms must be a list of finite numbers >= 0")

            for n_key in ("cold_ms", "median_ms", "min_ms", "max_ms", "peak_rss_mib", "cpu_avg_cores"):
                if not _is_finite_number(case[n_key]) or float(case[n_key]) < 0.0:
                    errors.append(f"{prefix}.{n_key} must be a finite number >= 0")

            for opt_num in ("duckdb_cold_ms", "duckdb_median_ms", "ratio_vs_duckdb", "ratio_vs_baseline"):
                val = case[opt_num]
                if val is not None and (not _is_finite_number(val) or float(val) < 0.0):
                    errors.append(f"{prefix}.{opt_num} must be null or a finite number >= 0")
            if case["duckdb_row_count"] is not None and (
                not _is_int(case["duckdb_row_count"]) or case["duckdb_row_count"] < 0
            ):
                errors.append(f"{prefix}.duckdb_row_count must be null or integer >= 0")
            if case["duckdb_hash"] is not None and not isinstance(case["duckdb_hash"], str):
                errors.append(f"{prefix}.duckdb_hash must be null or string")
            if case["hash_match"] is not None and not isinstance(case["hash_match"], bool):
                errors.append(f"{prefix}.hash_match must be null or bool")
            if case["hash_match"] is False:
                hash_mismatches += 1

            if not isinstance(case["assertions"], list):
                errors.append(f"{prefix}.assertions must be a list")
            else:
                for a_idx, item in enumerate(case["assertions"]):
                    if (
                        not isinstance(item, dict)
                        or not isinstance(item.get("name"), str)
                        or not isinstance(item.get("passed"), bool)
                        or not isinstance(item.get("detail"), str)
                    ):
                        errors.append(
                            f"{prefix}.assertions[{a_idx}] must have {{name: str, passed: bool, detail: str}}"
                        )

            status = case["status"]
            if status not in VALID_STATUSES:
                errors.append(f"{prefix}.status must be one of {VALID_STATUSES}")
            elif status == "ok":
                ok_count += 1
                med = float(case["median_ms"])
                lo = float(case["min_ms"])
                hi = float(case["max_ms"])
                if med <= 0.0:
                    errors.append(f"{prefix}.median_ms must be > 0 for status='ok'")
                if lo > med or med > hi:
                    errors.append(f"{prefix} latency ordering violated: min={lo}, median={med}, max={hi}")
            else:
                fail_count += 1

    summary = data["summary"]
    if not isinstance(summary, dict):
        errors.append("summary must be an object")
    else:
        for key in SUMMARY_KEYS:
            if key not in summary:
                errors.append(f"missing summary.{key}")
        extra_sum = sorted(set(summary.keys()) - set(SUMMARY_KEYS))
        if extra_sum:
            errors.append(f"unexpected summary keys: {extra_sum}")
        if not any(e.startswith("missing summary.") for e in errors):
            if not _is_int(summary["total_cases"]) or (
                isinstance(cases, list) and summary["total_cases"] != len(cases)
            ):
                errors.append("summary.total_cases must match len(cases)")
            if not _is_int(summary["passed"]) or summary["passed"] != ok_count:
                errors.append("summary.passed must match count of status='ok' cases")
            if not _is_int(summary["failed"]) or summary["failed"] != fail_count:
                errors.append("summary.failed must match count of status!='ok' cases")
            if not _is_int(summary["hash_mismatches"]) or summary["hash_mismatches"] != hash_mismatches:
                errors.append("summary.hash_mismatches must match count of hash_match=false cases")
            if not _is_int(summary["baseline_regressions"]) or summary["baseline_regressions"] < 0:
                errors.append("summary.baseline_regressions must be an integer >= 0")

    return errors


def render_markdown_summary(receipt: dict[str, Any]) -> str:
    """Render a compact Markdown report for a Schema v1 benchmark receipt."""
    meta = receipt["meta"]
    summary = receipt["summary"]
    lines = [
        f"# Benchmark Receipt: `{receipt['suite']}`",
        "",
        f"- **Date (UTC)**: `{meta['date_utc']}` | **Git SHA**: `{meta['git_sha']}` | **Profile**: `{meta['profile']}`",
        f"- **Engine**: `{meta['engine']}` | **Dataset**: `{meta['dataset']}` | **Threads**: `{meta['threads']}` | **Seed**: `{meta['seed']}`",
        f"- **Host**: `{meta['hardware']}` | **Reference Target**: `{meta['hardware_target']}`",
        f"- **Result**: `{summary['passed']}/{summary['total_cases']}` passed, `{summary['failed']}` failed, `{summary['hash_mismatches']}` hash mismatches",
        f"- **Totals**: cold `{summary['total_cold_ms']:.1f} ms`, hot median sum `{summary['total_median_ms']:.1f} ms`, geomean `{summary['geomean_ms']:.2f} ms`",
    ]
    if summary["duckdb_geomean_ratio"] is not None:
        lines.append(f"- **Geomean ratio vs DuckDB**: `{summary['duckdb_geomean_ratio']:.2f}x`")
    if summary["baseline_regressions"] > 0:
        lines.append(f"- **Baseline regressions**: `{summary['baseline_regressions']}`")

    lines.extend(
        [
            "",
            "| Case | Group | Cold (ms) | Median (ms) | CPU | RSS (MiB) | DuckDB (ms) | Ratio | Hash | Status |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |",
        ]
    )
    for c in receipt["cases"]:
        duck_ms = f"{c['duckdb_median_ms']:.1f}" if c["duckdb_median_ms"] is not None else "-"
        ratio = f"{c['ratio_vs_duckdb']:.2f}x" if c["ratio_vs_duckdb"] is not None else "-"
        hash_cell = c["result_hash"] or "-"
        if c["hash_match"] is True:
            hash_cell += " ok"
        elif c["hash_match"] is False:
            hash_cell += " MISMATCH"
        lines.append(
            f"| `{c['id']}` | {c['group']} | {c['cold_ms']:.1f} | {c['median_ms']:.1f} | "
            f"{c['cpu_avg_cores']:.1f} | {c['peak_rss_mib']:.0f} | {duck_ms} | {ratio} | "
            f"`{hash_cell}` | {c['status']} |"
        )
    return "\n".join(lines) + "\n"


def build_s3_sync_cmd(
    local_path: Path,
    s3_uri: str,
    *,
    direction: str,
    single_file: bool = False,
) -> list[str]:
    """Build an `aws s3 sync` or `aws s3 cp` command for S3 dataset persistence."""
    if not s3_uri.startswith("s3://"):
        raise BenchError(f"S3 URI must start with s3://, got {s3_uri!r}")
    if direction not in ("pull", "push"):
        raise BenchError(f"direction must be 'pull' or 'push', got {direction!r}")
    src, dst = (s3_uri, str(local_path)) if direction == "pull" else (str(local_path), s3_uri)
    subcmd = "cp" if single_file else "sync"
    return ["aws", "s3", subcmd, src, dst]


def run_s3_sync(
    local_path: Path,
    s3_uri: str,
    *,
    direction: str,
    single_file: bool = False,
    dry_run: bool = False,
) -> list[str]:
    """Execute (or print in dry-run mode) an S3 sync command."""
    cmd = build_s3_sync_cmd(local_path, s3_uri, direction=direction, single_file=single_file)
    if dry_run:
        return cmd
    if not shutil.which("aws"):
        raise BenchError("`aws` CLI not found on PATH; install AWS CLI v2 to sync with S3")
    if direction == "pull":
        (local_path.parent if single_file else local_path).mkdir(parents=True, exist_ok=True)
    proc = subprocess.run(cmd, check=False)
    if proc.returncode != 0:
        raise BenchError(f"S3 {direction} failed with exit code {proc.returncode}: {' '.join(cmd)}")
    return cmd
