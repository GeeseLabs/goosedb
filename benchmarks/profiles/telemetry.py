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

"""Process, host, and Flock `/metrics` telemetry collectors and Dogfooding Health Gate."""

from __future__ import annotations

import json
import re
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# Core metrics always emitted by `goose serve` GET /metrics and referenced by
# deploy/observability/{grafana-dashboard.json,prometheus-alerts.yaml}.
CORE_OBSERVABILITY_METRICS: frozenset[str] = frozenset({
    "goose_healthy_workers",
    "goose_desired_workers",
    "goose_draining_workers",
    "goose_active_queries",
    "goose_queued_queries",
    "goose_queued_jobs",
    "goose_provisioning_jobs",
    "goose_draining",
    "goose_scale_to_zero_ready",
    "goose_queries_total",
    "goose_spill_bytes_total",
    "goose_io_queue_in_flight",
    "goose_io_queue_waiting",
})

_METRIC_NAME_RE = re.compile(r"\bgoose_[a-z0-9_]+\b")
_PROM_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?|NaN|[+-]?Inf)(?:\s+\d+)?$"
)
_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


def scrape_prometheus_metrics(
    origin: str,
    *,
    token: str | None = None,
    timeout: float = 10.0,
) -> str:
    """Fetch raw Prometheus text exposition from `GET /metrics`."""
    headers = {"Accept": "text/plain"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(f"{origin.rstrip('/')}/metrics", headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read().decode("utf-8", errors="replace")


def parse_prometheus_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """Parse Prometheus text exposition lines into `{metric_name: [(labels, value), ...]}`."""
    parsed: dict[str, list[tuple[dict[str, str], float]]] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = _PROM_LINE_RE.match(line)
        if not match:
            continue
        name, label_str, val_str = match.groups()
        labels: dict[str, str] = {}
        if label_str:
            for k, v in _LABEL_RE.findall(label_str):
                labels[k] = v.replace('\\"', '"').replace("\\\\", "\\")
        try:
            value = float(val_str)
        except ValueError:
            continue
        parsed.setdefault(name, []).append((labels, value))
    return parsed


def load_observability_metric_names(repo_root: Path | None = None) -> dict[str, set[str]]:
    """Extract all `goose_*` metric names referenced by Grafana dashboard and Prometheus alerts."""
    root = repo_root or REPO_ROOT
    obs_dir = root / "deploy/observability"
    grafana_path = obs_dir / "grafana-dashboard.json"
    alerts_path = obs_dir / "prometheus-alerts.yaml"

    grafana_metrics: set[str] = set()
    if grafana_path.is_file():
        data = json.loads(grafana_path.read_text())
        grafana_metrics = set(_METRIC_NAME_RE.findall(json.dumps(data)))

    alert_metrics: set[str] = set()
    if alerts_path.is_file():
        alert_metrics = set(_METRIC_NAME_RE.findall(alerts_path.read_text()))

    return {
        "grafana": grafana_metrics,
        "alerts": alert_metrics,
        "all": grafana_metrics | alert_metrics,
    }


def verify_observability_metrics(
    metrics_text: str,
    *,
    repo_root: Path | None = None,
    required_metrics: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    """Check that core metrics referenced in Grafana/Prometheus configs exist in `/metrics`."""
    parsed = parse_prometheus_metrics(metrics_text)
    present = set(parsed.keys())
    refs = load_observability_metric_names(repo_root)
    referenced = refs["all"]
    required = set(required_metrics) if required_metrics is not None else (
        (CORE_OBSERVABILITY_METRICS & referenced) if referenced else set(CORE_OBSERVABILITY_METRICS)
    )
    missing_core = sorted(required - present)
    matched_referenced = sorted(referenced & present)
    return {
        "present_count": len(present),
        "referenced_count": len(referenced),
        "matched_referenced": matched_referenced,
        "missing_core": missing_core,
        "passed": len(missing_core) == 0,
    }


def _sum_metric(parsed: dict[str, list[tuple[dict[str, str], float]]], name: str) -> float:
    return sum(v for _, v in parsed.get(name, []))


def summarize_metrics_delta(before_text: str, after_text: str) -> dict[str, Any]:
    """Summarize key counter and gauge deltas across a Flock benchmark suite."""
    before = parse_prometheus_metrics(before_text)
    after = parse_prometheus_metrics(after_text)
    return {
        "queries_delta": int(round(_sum_metric(after, "goose_queries_total") - _sum_metric(before, "goose_queries_total"))),
        "spill_bytes_delta": int(round(_sum_metric(after, "goose_spill_bytes_total") - _sum_metric(before, "goose_spill_bytes_total"))),
        "object_cache_l1_hits_delta": int(round(_sum_metric(after, "goose_object_cache_l1_hits") - _sum_metric(before, "goose_object_cache_l1_hits"))),
        "object_cache_l2_hits_delta": int(round(_sum_metric(after, "goose_object_cache_l2_hits") - _sum_metric(before, "goose_object_cache_l2_hits"))),
        "object_cache_l2_misses_delta": int(round(_sum_metric(after, "goose_object_cache_l2_misses") - _sum_metric(before, "goose_object_cache_l2_misses"))),
        "object_cache_inner_bytes_delta": int(round(_sum_metric(after, "goose_object_cache_inner_bytes_transferred") - _sum_metric(before, "goose_object_cache_inner_bytes_transferred"))),
        "healthy_workers_before": int(round(_sum_metric(before, "goose_healthy_workers"))),
        "healthy_workers_after": int(round(_sum_metric(after, "goose_healthy_workers"))),
        "tenants_observed": sorted({
            labels["tenant"]
            for name in ("goose_tenant_queries_total", "goose_tenant_active_queries", "goose_tenant_cpu_seconds_total")
            for labels, _ in after.get(name, [])
            if "tenant" in labels
        }),
    }


def evaluate_dogfooding_health_gate(
    *,
    unexpected_http_5xx: int = 0,
    worker_disconnects: int = 0,
    orphan_spill_count: int | None = None,
    worker_memory_budget_ok: bool | None = None,
    s64_flock_overhead_pct: float | None = None,
    max_s64_flock_overhead_pct: float = 3.0,
    metrics_coverage_ok: bool | None = None,
    upload_smoke_ok: bool | None = None,
    cli_connect_smoke_ok: bool | None = None,
) -> dict[str, Any]:
    """Compute the structured Dogfooding Health Gate verdict for a benchmark run."""
    checks: dict[str, dict[str, Any]] = {
        "zero_http_5xx": {
            "passed": unexpected_http_5xx == 0,
            "value": unexpected_http_5xx,
            "threshold": 0,
        },
        "zero_worker_disconnects": {
            "passed": worker_disconnects == 0,
            "value": worker_disconnects,
            "threshold": 0,
        },
    }
    if orphan_spill_count is not None:
        checks["zero_orphan_spill_files"] = {
            "passed": orphan_spill_count == 0,
            "value": orphan_spill_count,
            "threshold": 0,
        }
    if worker_memory_budget_ok is not None:
        checks["worker_memory_budget_78_82_pct"] = {
            "passed": bool(worker_memory_budget_ok),
            "value": bool(worker_memory_budget_ok),
            "threshold": "78%..82%",
        }
    if s64_flock_overhead_pct is not None:
        checks["s64_flock_overhead_lte_3pct"] = {
            "passed": s64_flock_overhead_pct <= max_s64_flock_overhead_pct,
            "value": round(s64_flock_overhead_pct, 3),
            "threshold": max_s64_flock_overhead_pct,
        }
    if metrics_coverage_ok is not None:
        checks["observability_metrics_present"] = {
            "passed": bool(metrics_coverage_ok),
            "value": bool(metrics_coverage_ok),
            "threshold": True,
        }
    if upload_smoke_ok is not None:
        checks["remote_upload_smoke"] = {
            "passed": bool(upload_smoke_ok),
            "value": bool(upload_smoke_ok),
            "threshold": True,
        }
    if cli_connect_smoke_ok is not None:
        checks["cli_connect_smoke"] = {
            "passed": bool(cli_connect_smoke_ok),
            "value": bool(cli_connect_smoke_ok),
            "threshold": True,
        }

    failed = [name for name, item in checks.items() if not item["passed"]]
    return {
        "passed": len(failed) == 0,
        "failed_checks": failed,
        "checks": checks,
    }


def read_vmrss_bytes() -> int:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return 0


def read_proc_io() -> dict[str, int]:
    out: dict[str, int] = {}
    try:
        for line in Path("/proc/self/io").read_text().splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                out[k.strip()] = int(v.strip())
    except OSError:
        pass
    return out


def default_network_iface() -> str:
    try:
        out = subprocess.check_output(["ip", "route", "show", "default"], text=True)
        m = re.search(r"\bdev\s+(\S+)", out)
        if m:
            return m.group(1)
    except Exception:
        pass
    return "ens5"


def read_net_bytes(iface: str | None = None) -> dict[str, int]:
    iface = iface or default_network_iface()
    base = Path(f"/sys/class/net/{iface}/statistics")
    out: dict[str, int] = {}
    for name in ("rx_bytes", "tx_bytes"):
        try:
            out[name] = int((base / name).read_text().strip())
        except OSError:
            out[name] = 0
    return out


def read_nvme_diskstats() -> dict[str, dict[str, int]]:
    out: dict[str, dict[str, int]] = {}
    try:
        for line in Path("/proc/diskstats").read_text().splitlines():
            parts = line.split()
            if len(parts) >= 14 and parts[2].startswith("nvme") and "p" not in parts[2]:
                out[parts[2]] = {
                    "read_bytes": int(parts[5]) * 512,
                    "write_bytes": int(parts[9]) * 512,
                }
    except OSError:
        pass
    return out


def extract_profile_io_and_spill(profile: dict[str, Any] | None) -> dict[str, int]:
    """Walk a GooseDB JSON execution profile and sum spill bytes, S3 requests, and bytes read."""
    totals = {
        "spill_bytes": 0,
        "s3_get_requests": 0,
        "s3_put_requests": 0,
        "bytes_read": 0,
        "shuffle_raw_bytes": 0,
        "shuffle_wire_bytes": 0,
    }
    if not isinstance(profile, dict):
        return totals

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            m = node.get("metrics") or {}
            if isinstance(m, dict):
                for k in ("spilled_bytes", "spill_bytes"):
                    if isinstance(m.get(k), (int, float)):
                        totals["spill_bytes"] += int(m[k])
                for k in ("bytes_scanned", "bytes_read", "io_read_bytes", "remote_bytes_read"):
                    if isinstance(m.get(k), (int, float)):
                        totals["bytes_read"] += int(m[k])
                for k in ("object_get_requests", "s3_get_requests", "remote_get_requests"):
                    if isinstance(m.get(k), (int, float)):
                        totals["s3_get_requests"] += int(m[k])
                for k in ("object_put_requests", "s3_put_requests"):
                    if isinstance(m.get(k), (int, float)):
                        totals["s3_put_requests"] += int(m[k])
            for ch in node.get("children") or []:
                walk(ch)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(profile)

    sh = profile.get("shuffle") or {}
    if isinstance(sh, dict):
        sources = [sh.get("omitted_counters") or {}] + [
            e.get("counters") or {} for e in (sh.get("edges") or []) if isinstance(e, dict)
        ]
        for counters in sources:
            totals["shuffle_raw_bytes"] += int(counters.get("raw_bytes", 0) or 0)
            totals["shuffle_wire_bytes"] += int(counters.get("sent_wire_bytes", 0) or 0)
            totals["s3_get_requests"] += int(
                counters.get("object_get_requests", counters.get("object_get_count", 0)) or 0
            )
            totals["s3_put_requests"] += int(
                counters.get("object_put_requests", counters.get("object_put_count", 0)) or 0
            )
    return totals
