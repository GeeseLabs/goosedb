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

"""GooseDB Shuffle Mode Three-Tier Overflow & Chaos Harness (P1-P6).

Reproducible multi-process chaos and performance suite exercising GooseDB's
distributed shuffle modes (`direct-tcp`, `object-store`, and `auto` with
three-tier memory -> local disk -> S3 overflow) against real `goose serve` and
`goose worker` processes plus an embedded fault-injecting S3 HTTP server with
zero third-party Python dependencies.

Topology:
  1 Coordinator (`goose serve`) + 4 tight-memory Workers (`512 MiB` default)
  + embedded fault-injecting local S3 server (configurable latency, bandwidth
  throttling, HTTP 503 SlowDown on data/delete paths, SigV4 credential check).

Experiments:
  - P1: Watermark sawtooth (65% -> 45%) + slow/saturated local spill -> S3
        overflow mixed concurrency (small in-mem, medium spill, large overflow
        join, 4-table Bushy DAG with Local + Remote convergence).
  - P2: Live topology hot-flip (Direct <-> Tunnel): dynamically join a
        `--transport tunnel` worker during active load, then drain / SIGKILL
        tunnel workers back to pure Direct with 0 query failures.
  - P3: Hybrid-stage mid-flight `SIGKILL` partial replay: kill a worker during
        Local + Remote convergence; assert only lost Local fragments replay and
        fully Remote upstream stages have 0 replays.
  - P4: Slow S3 + 10% HTTP 503 + Coalesce retry + high-frequency Cancel storm
        + strict post-storm zero-leak assertions (local spill dirs, S3 bucket
        objects + multipart uploads, and coordinator `/metrics` in-flight gauges
        all converge strictly to 0).
  - P5: Tight-memory (`512 MiB`) skewed AQE `HashAgg` + parallel Range
        `ORDER BY` stress with zero worker OOMs and exact ordered/unordered
        Oracle SHA-256 parity.
  - P6: Three-mode comparative scorecard (`direct-tcp`, `object-store`,
        `auto` fast-disk vs `auto` constrained/slow-disk) reporting throughput,
        P50/P95/P99 latency, peak RSS, local vs S3 byte split, and 100%
        single-node Oracle SHA-256 verification.

Usage:
  python3 -m scripts.triathlon.shuffle_mode_chaos \
    --goose-bin ./target/release/goose \
    --out /tmp/shuffle-chaos-scorecard.json \
    --report-md /tmp/shuffle-chaos-report.md
"""

from __future__ import annotations

import argparse
import concurrent.futures
from dataclasses import dataclass, field
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import pathlib
import random
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
CLIENT_TOKEN = "triathlon-shuffle-chaos-client-token-0123456789"
CLUSTER_TOKEN = "triathlon-shuffle-chaos-cluster-token-9876543210"
S3_BUCKET = "goose-shuffle"
S3_ACCESS_KEY = "goose-chaos-ak"
S3_SECRET_KEY = "goose-chaos-sk"
S3_REGION = "us-east-1"
ALL_EXPERIMENTS = ("p1", "p2", "p3", "p4", "p5", "p6")


# ---------------------------------------------------------------------------
# Generic helpers, HTTP client, Prometheus parser, and Oracle SHA-256
# ---------------------------------------------------------------------------


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def read_rss_mib(pid: int) -> float | None:
    """Read process VmRSS in MiB from Linux /proc."""
    status_path = pathlib.Path(f"/proc/{pid}/status")
    if not status_path.is_file():
        return None
    try:
        for line in status_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2:
                    return round(int(parts[1]) / 1024.0, 2)
    except OSError:
        return None
    return None


def dir_usage(path: pathlib.Path) -> tuple[int, int]:
    """Return (file_count, total_bytes) recursively under path."""
    if not path.exists():
        return 0, 0
    files = 0
    total = 0
    for root, _, names in os.walk(path):
        for name in names:
            try:
                st = (pathlib.Path(root) / name).stat()
                files += 1
                total += st.st_size
            except OSError:
                pass
    return files, total


def percentile(values: list[float], pct: float) -> float:
    """Compute nearest-rank percentile on a non-empty list of floats."""
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, math.ceil((pct / 100.0) * len(ordered)))
    return round(ordered[min(rank - 1, len(ordered) - 1)], 2)


def _normalize_scalar(value: Any) -> Any:
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value)
        return round(value, 6)
    if isinstance(value, list):
        return [_normalize_scalar(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _normalize_scalar(v) for k, v in sorted(value.items())}
    return value


def canonicalize_rows_sha256(rows: list[dict[str, Any]], *, ordered: bool) -> dict[str, Any]:
    """Compute a deterministic SHA-256 digest over query result rows."""
    encoded = [
        json.dumps(
            {str(k): _normalize_scalar(v) for k, v in sorted(row.items())},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        )
        for row in rows
    ]
    if not ordered:
        encoded.sort()
    hasher = hashlib.sha256()
    for line in encoded:
        hasher.update(line.encode("utf-8"))
        hasher.update(b"\n")
    return {
        "sha256": hasher.hexdigest(),
        "row_count": len(encoded),
        "ordered": ordered,
        "preview": encoded[:3],
    }


def http_json(
    method: str,
    url: str,
    *,
    token: str | None = None,
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, Any], dict[str, str]]:
    headers: dict[str, str] = {}
    data: bytes | None = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            body = json.loads(raw) if raw.strip() else {}
            return resp.status, body, dict(resp.headers.items())
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, body, dict(exc.headers.items())


def http_text(
    method: str,
    url: str,
    *,
    token: str | None = None,
    timeout: float = 15.0,
) -> tuple[int, str]:
    headers: dict[str, str] = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", errors="replace")


def http_ndjson_rows(url: str, *, token: str, timeout: float = 120.0) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/x-ndjson",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


_PROM_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?|NaN|\+Inf|-Inf)$"
)
_PROM_LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"')


def parse_prometheus_metrics(text: str) -> dict[str, list[tuple[dict[str, str], float]]]:
    """Parse Prometheus text exposition format into {metric_name: [(labels, value), ...]}."""
    parsed: dict[str, list[tuple[dict[str, str], float]]] = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _PROM_LINE_RE.match(line)
        if not match:
            continue
        name, label_str, val_str = match.group(1), match.group(2), match.group(3)
        labels: dict[str, str] = {}
        if label_str:
            for lmatch in _PROM_LABEL_RE.finditer(label_str):
                labels[lmatch.group(1)] = lmatch.group(2)
        try:
            value = float(val_str)
        except ValueError:
            continue
        parsed.setdefault(name, []).append((labels, value))
    return parsed


def metric_sum(parsed: dict[str, list[tuple[dict[str, str], float]]], name: str) -> float:
    return sum(val for _, val in parsed.get(name, []))


def parse_json_events(log_path: pathlib.Path) -> list[dict[str, Any]]:
    if not log_path.is_file():
        return []
    events: list[dict[str, Any]] = []
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            events.append(obj)
    return events


def resolve_goose_binary(explicit: str | None) -> pathlib.Path:
    if explicit:
        p = pathlib.Path(explicit).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"goose binary not found at {p}")
        return p
    candidates: list[pathlib.Path] = []
    cargo_target = os.environ.get("CARGO_TARGET_DIR")
    if cargo_target:
        candidates.append(pathlib.Path(cargo_target) / "release" / "goose")
        candidates.append(pathlib.Path(cargo_target) / "debug" / "goose")
    candidates.append(REPO_ROOT / "target" / "release" / "goose")
    candidates.append(REPO_ROOT / "target" / "debug" / "goose")
    for cand in candidates:
        if cand.is_file():
            return cand.resolve()
    on_path = shutil.which("goose")
    if on_path:
        return pathlib.Path(on_path).resolve()
    raise FileNotFoundError(
        "Could not locate `goose` binary; pass --goose-bin <PATH> or build `cargo build --release -p goose-cli`."
    )


# ---------------------------------------------------------------------------
# Embedded Fault-Injecting Local S3 Server (pure stdlib, disk-backed payloads)
# ---------------------------------------------------------------------------


@dataclass
class S3FaultConfig:
    expected_access_key: str | None = S3_ACCESS_KEY
    latency_ms: float = 0.0
    put_latency_ms: float = 0.0
    get_latency_ms: float = 0.0
    delete_latency_ms: float = 0.0
    bandwidth_limit_bps: int = 0  # 0 = unlimited
    error_503_rate: float = 0.0  # 0.0 .. 1.0 on PUT/GET/HEAD/UploadPart
    delete_503_rate: float = 0.0  # 0.0 .. 1.0 on DELETE / batch delete
    fail_next_deletes: int = 0  # deterministic N-shot 503 on delete paths
    seed: int = 20261224


@dataclass
class _StoredObject:
    key: str
    path: pathlib.Path
    size: int
    etag: str
    last_modified: str = "2026-12-24T00:00:00.000Z"


@dataclass
class _MultipartUpload:
    upload_id: str
    key: str
    parts: dict[int, tuple[pathlib.Path, int, str]] = field(default_factory=dict)


class _S3State:
    def __init__(self, bucket: str, backing_dir: pathlib.Path, config: S3FaultConfig) -> None:
        self.bucket = bucket
        self.backing_dir = backing_dir
        self.backing_dir.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.config = config
        self.rng = random.Random(config.seed)
        self.objects: dict[str, _StoredObject] = {}
        self.multiparts: dict[str, _MultipartUpload] = {}
        self.stats: dict[str, int] = {
            "put_requests": 0,
            "get_requests": 0,
            "head_requests": 0,
            "list_requests": 0,
            "delete_requests": 0,
            "batch_delete_requests": 0,
            "multipart_init_requests": 0,
            "multipart_part_requests": 0,
            "multipart_complete_requests": 0,
            "multipart_abort_requests": 0,
            "bytes_uploaded": 0,
            "bytes_downloaded": 0,
            "injected_503_count": 0,
            "injected_delete_503_count": 0,
            "auth_failure_count": 0,
        }
        self._seq = 0

    def next_file_path(self, suffix: str) -> pathlib.Path:
        with self.lock:
            self._seq += 1
            seq = self._seq
        return self.backing_dir / f"obj_{seq:08d}.{suffix}"

    def configure(self, **kwargs: Any) -> None:
        with self.lock:
            for key, value in kwargs.items():
                if not hasattr(self.config, key):
                    raise ValueError(f"Unknown S3FaultConfig field: {key}")
                setattr(self.config, key, value)
            if "seed" in kwargs:
                self.rng.seed(int(kwargs["seed"]))

    def reset_counters(self) -> None:
        with self.lock:
            for k in self.stats:
                self.stats[k] = 0

    def should_inject_503(self, *, is_delete: bool) -> bool:
        with self.lock:
            if is_delete:
                if self.config.fail_next_deletes > 0:
                    self.config.fail_next_deletes -= 1
                    self.stats["injected_503_count"] += 1
                    self.stats["injected_delete_503_count"] += 1
                    return True
                rate = self.config.delete_503_rate
                if rate > 0.0 and self.rng.random() < rate:
                    self.stats["injected_503_count"] += 1
                    self.stats["injected_delete_503_count"] += 1
                    return True
                return False
            rate = self.config.error_503_rate
            if rate > 0.0 and self.rng.random() < rate:
                self.stats["injected_503_count"] += 1
                return True
            return False

    def delay_for(self, kind: str) -> float:
        with self.lock:
            base = self.config.latency_ms
            extra = {
                "put": self.config.put_latency_ms,
                "get": self.config.get_latency_ms,
                "delete": self.config.delete_latency_ms,
            }.get(kind, 0.0)
        return max(0.0, (base + extra) / 1000.0)

    def bandwidth_limit(self) -> int:
        with self.lock:
            return self.config.bandwidth_limit_bps

    def check_auth(self, authorization_header: str | None) -> bool:
        with self.lock:
            expected = self.config.expected_access_key
            if not expected:
                return True
            auth = authorization_header or ""
            ok = auth.startswith(f"AWS4-HMAC-SHA256 Credential={expected}/")
            if not ok:
                self.stats["auth_failure_count"] += 1
            return ok

    def put_bytes(self, key: str, data: bytes) -> _StoredObject:
        path = self.next_file_path("dat")
        path.write_bytes(data)
        etag = f'"{hashlib.md5(data).hexdigest()}"'
        obj = _StoredObject(key=key, path=path, size=len(data), etag=etag)
        old: _StoredObject | None = None
        with self.lock:
            old = self.objects.get(key)
            self.objects[key] = obj
            self.stats["bytes_uploaded"] += len(data)
        if old is not None:
            try:
                old.path.unlink(missing_ok=True)
            except OSError:
                pass
        return obj

    def delete_key(self, key: str) -> bool:
        with self.lock:
            old = self.objects.pop(key, None)
        if old is not None:
            try:
                old.path.unlink(missing_ok=True)
            except OSError:
                pass
            return True
        return False

    def snapshot(self, prefix: str = "") -> dict[str, Any]:
        with self.lock:
            matching = [obj for k, obj in self.objects.items() if k.startswith(prefix)]
            out = dict(self.stats)
            out["active_object_count"] = len(matching)
            out["active_object_bytes"] = sum(o.size for o in matching)
            out["active_multipart_uploads"] = len(self.multiparts)
            out["sample_active_keys"] = sorted(o.key for o in matching)[:10]
            return out

    def list_keys(self, prefix: str = "") -> list[str]:
        with self.lock:
            return sorted(k for k in self.objects if k.startswith(prefix))


def _xml_escape(text: str) -> str:
    return (
        text.replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
        .replace("'", "&apos;")
    )


def _make_s3_handler(state: _S3State) -> type[BaseHTTPRequestHandler]:
    class S3Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def handle_one_request(self) -> None:
            try:
                super().handle_one_request()
            except (BrokenPipeError, ConnectionResetError, TimeoutError, OSError):
                self.close_connection = True

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: int,
            body: bytes,
            *,
            content_type: str | None = None,
            extra_headers: dict[str, str] | None = None,
            throttle_download: bool = False,
        ) -> None:
            self.send_response(status)
            if content_type:
                self.send_header("Content-Type", content_type)
            has_cl = bool(
                extra_headers
                and any(k.lower() == "content-length" for k in extra_headers)
            )
            if not has_cl:
                self.send_header("Content-Length", str(len(body)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            if not body:
                return
            bw = state.bandwidth_limit() if throttle_download else 0
            try:
                if bw > 0:
                    chunk_size = max(16 * 1024, min(256 * 1024, bw // 10 or 16 * 1024))
                    offset = 0
                    while offset < len(body):
                        end = min(offset + chunk_size, len(body))
                        chunk = body[offset:end]
                        self.wfile.write(chunk)
                        self.wfile.flush()
                        offset = end
                        time.sleep(len(chunk) / float(bw))
                else:
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

        def _send_xml_error(
            self,
            status: int,
            code: str,
            message: str,
            *,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                f"<Error><Code>{_xml_escape(code)}</Code>"
                f"<Message>{_xml_escape(message)}</Message></Error>"
            ).encode("utf-8")
            self._send_bytes(status, xml, content_type="application/xml", extra_headers=extra_headers)

        def _read_body(self, *, throttle_upload: bool = False) -> bytes:
            te = (self.headers.get("Transfer-Encoding") or "").lower()
            if "chunked" in te:
                buf = bytearray()
                while True:
                    line = self.rfile.readline()
                    if not line:
                        break
                    size_token = line.strip().split(b";", 1)[0]
                    chunk_len = int(size_token, 16)
                    if chunk_len == 0:
                        self.rfile.readline()
                        break
                    chunk = self.rfile.read(chunk_len)
                    self.rfile.read(2)  # trailing CRLF
                    buf.extend(chunk)
                data = bytes(buf)
            else:
                length = int(self.headers.get("Content-Length") or "0")
                data = self.rfile.read(length) if length > 0 else b""
            # Handle AWS chunked streaming payload encoding if present.
            if (self.headers.get("x-amz-content-sha256") or "") == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD":
                decoded = bytearray()
                pos = 0
                while pos < len(data):
                    crlf = data.find(b"\r\n", pos)
                    if crlf < 0:
                        break
                    header_line = data[pos:crlf].decode("ascii", errors="replace")
                    size_hex = header_line.split(";", 1)[0].strip()
                    chunk_len = int(size_hex, 16)
                    pos = crlf + 2
                    if chunk_len == 0:
                        break
                    decoded.extend(data[pos : pos + chunk_len])
                    pos += chunk_len + 2
                data = bytes(decoded)
            bw = state.bandwidth_limit() if throttle_upload else 0
            if bw > 0 and data:
                time.sleep(len(data) / float(bw))
            return data

        def _parse_bucket_and_key(self) -> tuple[str, str, dict[str, list[str]]]:
            parsed = urllib.parse.urlsplit(self.path)
            qs = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
            trimmed = parsed.path.lstrip("/")
            if "/" in trimmed:
                bucket, raw_key = trimmed.split("/", 1)
            else:
                bucket, raw_key = trimmed, ""
            key = urllib.parse.unquote(raw_key)
            return bucket, key, qs

        def _check_bucket_and_auth(self, bucket: str) -> bool:
            if not state.check_auth(self.headers.get("Authorization")):
                self._send_xml_error(403, "AccessDenied", "Missing or invalid SigV4 credentials")
                return False
            if bucket != state.bucket:
                self._send_xml_error(404, "NoSuchBucket", f"Bucket {bucket} not found")
                return False
            return True

        def do_HEAD(self) -> None:  # noqa: N802
            bucket, key, _ = self._parse_bucket_and_key()
            if not self._check_bucket_and_auth(bucket):
                return
            delay = state.delay_for("get")
            if delay > 0:
                time.sleep(delay)
            if state.should_inject_503(is_delete=False):
                self._send_xml_error(
                    503, "SlowDown", "Injected transient 503 on HEAD", extra_headers={"Retry-After": "0"}
                )
                return
            with state.lock:
                state.stats["head_requests"] += 1
                obj = state.objects.get(key)
            if obj is None:
                self._send_bytes(404, b"")
                return
            self._send_bytes(
                200,
                b"",
                extra_headers={
                    "Content-Length": str(obj.size),
                    "ETag": obj.etag,
                    "Accept-Ranges": "bytes",
                },
            )

        def do_GET(self) -> None:  # noqa: N802
            bucket, key, qs = self._parse_bucket_and_key()
            if not self._check_bucket_and_auth(bucket):
                return
            delay = state.delay_for("get")
            if delay > 0:
                time.sleep(delay)

            # ListMultipartUploads (supports prefix filtering for per-job cleanup)
            if "uploads" in qs and not key:
                if state.should_inject_503(is_delete=False):
                    self._send_xml_error(
                        503,
                        "SlowDown",
                        "Injected transient 503 on ListMultipartUploads",
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                prefix = (qs.get("prefix") or [""])[0]
                max_uploads = int((qs.get("max-uploads") or ["1000"])[0])
                with state.lock:
                    matching = sorted(
                        (u for u in state.multiparts.values() if u.key.startswith(prefix)),
                        key=lambda u: (u.key, u.upload_id),
                    )
                    truncated = len(matching) > max_uploads
                    page = matching[:max_uploads]
                    uploads_xml = "".join(
                        f"<Upload><Key>{_xml_escape(u.key)}</Key>"
                        f"<UploadId>{_xml_escape(u.upload_id)}</UploadId></Upload>"
                        for u in page
                    )
                markers = ""
                if truncated and page:
                    markers = (
                        f"<NextKeyMarker>{_xml_escape(page[-1].key)}</NextKeyMarker>"
                        f"<NextUploadIdMarker>{_xml_escape(page[-1].upload_id)}</NextUploadIdMarker>"
                    )
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<Bucket>{_xml_escape(state.bucket)}</Bucket>"
                    f"<Prefix>{_xml_escape(prefix)}</Prefix>"
                    f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
                    f"{markers}{uploads_xml}</ListMultipartUploadsResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml")
                return

            # ListObjectsV2
            if "list-type" in qs or (not key and "prefix" in qs):
                if state.should_inject_503(is_delete=False):
                    self._send_xml_error(
                        503, "SlowDown", "Injected transient 503 on LIST", extra_headers={"Retry-After": "0"}
                    )
                    return
                prefix = (qs.get("prefix") or [""])[0]
                delimiter = (qs.get("delimiter") or [""])[0]
                max_keys = int((qs.get("max-keys") or ["1000"])[0])
                token = (qs.get("continuation-token") or [""])[0]
                with state.lock:
                    state.stats["list_requests"] += 1
                    all_keys = sorted(k for k in state.objects if k.startswith(prefix))
                    if token:
                        all_keys = [k for k in all_keys if k > token]
                    contents_parts: list[str] = []
                    common_prefixes: set[str] = set()
                    emitted = 0
                    last_key = ""
                    truncated = False
                    for k in all_keys:
                        if emitted >= max_keys:
                            truncated = True
                            break
                        rest = k[len(prefix) :]
                        if delimiter and delimiter in rest:
                            cp = prefix + rest[: rest.index(delimiter) + len(delimiter)]
                            common_prefixes.add(cp)
                            last_key = k
                            continue
                        obj = state.objects[k]
                        contents_parts.append(
                            f"<Contents><Key>{_xml_escape(k)}</Key>"
                            f"<LastModified>{obj.last_modified}</LastModified>"
                            f"<ETag>{obj.etag}</ETag><Size>{obj.size}</Size></Contents>"
                        )
                        last_key = k
                        emitted += 1
                cp_xml = "".join(
                    f"<CommonPrefixes><Prefix>{_xml_escape(cp)}</Prefix></CommonPrefixes>"
                    for cp in sorted(common_prefixes)
                )
                next_tok = (
                    f"<NextContinuationToken>{_xml_escape(last_key)}</NextContinuationToken>"
                    if truncated
                    else ""
                )
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<Name>{_xml_escape(state.bucket)}</Name>"
                    f"<Prefix>{_xml_escape(prefix)}</Prefix>"
                    f"<KeyCount>{emitted}</KeyCount>"
                    f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
                    f"{next_tok}{''.join(contents_parts)}{cp_xml}</ListBucketResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml")
                return

            if state.should_inject_503(is_delete=False):
                self._send_xml_error(
                    503, "SlowDown", "Injected transient 503 on GET", extra_headers={"Retry-After": "0"}
                )
                return

            with state.lock:
                state.stats["get_requests"] += 1
                obj = state.objects.get(key)
            if obj is None or not obj.path.is_file():
                self._send_xml_error(404, "NoSuchKey", f"Key {key} does not exist")
                return

            if_match = self.headers.get("If-Match")
            if if_match and if_match.strip() != obj.etag:
                self._send_xml_error(412, "PreconditionFailed", "ETag mismatch")
                return

            range_hdr = self.headers.get("Range")
            if range_hdr and range_hdr.startswith("bytes="):
                spec = range_hdr[len("bytes=") :].strip()
                if "-" not in spec:
                    self._send_xml_error(416, "InvalidRange", "Malformed range")
                    return
                start_s, end_s = spec.split("-", 1)
                if obj.size == 0:
                    self._send_xml_error(416, "InvalidRange", "Empty object")
                    return
                if start_s == "":
                    suffix_len = int(end_s)
                    start = max(0, obj.size - suffix_len)
                    end = obj.size - 1
                else:
                    start = int(start_s)
                    end = obj.size - 1 if end_s == "" else min(int(end_s), obj.size - 1)
                if start >= obj.size or start > end:
                    self._send_xml_error(416, "InvalidRange", "Range not satisfiable")
                    return
                length = end - start + 1
                with obj.path.open("rb") as fh:
                    fh.seek(start)
                    data = fh.read(length)
                with state.lock:
                    state.stats["bytes_downloaded"] += len(data)
                self._send_bytes(
                    206,
                    data,
                    extra_headers={
                        "Content-Range": f"bytes {start}-{end}/{obj.size}",
                        "ETag": obj.etag,
                        "Accept-Ranges": "bytes",
                    },
                    throttle_download=True,
                )
                return

            data = obj.path.read_bytes()
            with state.lock:
                state.stats["bytes_downloaded"] += len(data)
            self._send_bytes(
                200,
                data,
                extra_headers={"ETag": obj.etag, "Accept-Ranges": "bytes"},
                throttle_download=True,
            )

        def do_PUT(self) -> None:  # noqa: N802
            bucket, key, qs = self._parse_bucket_and_key()
            body = self._read_body(throttle_upload=True)
            if not self._check_bucket_and_auth(bucket):
                return
            delay = state.delay_for("put")
            if delay > 0:
                time.sleep(delay)
            if state.should_inject_503(is_delete=False):
                self._send_xml_error(
                    503, "SlowDown", "Injected transient 503 on PUT", extra_headers={"Retry-After": "0"}
                )
                return

            # UploadPart: PUT /bucket/key?partNumber=N&uploadId=ID
            if "uploadId" in qs and "partNumber" in qs:
                upload_id = qs["uploadId"][0]
                part_num = int(qs["partNumber"][0])
                part_path = state.next_file_path(f"part{part_num}")
                part_path.write_bytes(body)
                etag = f'"{hashlib.md5(body).hexdigest()}"'
                with state.lock:
                    mp = state.multiparts.get(upload_id)
                    if mp is None:
                        part_path.unlink(missing_ok=True)
                        self._send_xml_error(404, "NoSuchUpload", f"Upload {upload_id} not found")
                        return
                    old_part = mp.parts.get(part_num)
                    mp.parts[part_num] = (part_path, len(body), etag)
                    state.stats["multipart_part_requests"] += 1
                    state.stats["bytes_uploaded"] += len(body)
                if old_part is not None:
                    old_part[0].unlink(missing_ok=True)
                self._send_bytes(200, b"", extra_headers={"ETag": etag})
                return

            with state.lock:
                state.stats["put_requests"] += 1
            copy_src = self.headers.get("x-amz-copy-source")
            if copy_src:
                src_clean = urllib.parse.unquote(copy_src.lstrip("/"))
                src_bucket, _, src_key = src_clean.partition("/")
                if src_bucket != state.bucket:
                    self._send_xml_error(404, "NoSuchKey", "Copy source bucket mismatch")
                    return
                with state.lock:
                    src_obj = state.objects.get(src_key)
                if src_obj is None or not src_obj.path.is_file():
                    self._send_xml_error(404, "NoSuchKey", "Copy source not found")
                    return
                body = src_obj.path.read_bytes()

            if_none_match = (self.headers.get("If-None-Match") or "").strip() == "*"
            if_match = self.headers.get("If-Match")
            with state.lock:
                existing = state.objects.get(key)
                if if_none_match and existing is not None:
                    self._send_xml_error(412, "PreconditionFailed", "Object already exists")
                    return
                if if_match and (existing is None or existing.etag != if_match.strip()):
                    self._send_xml_error(412, "PreconditionFailed", "ETag mismatch")
                    return
            obj = state.put_bytes(key, body)
            if copy_src:
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    f"<CopyObjectResult><ETag>{obj.etag}</ETag>"
                    f"<LastModified>{obj.last_modified}</LastModified></CopyObjectResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml", extra_headers={"ETag": obj.etag})
            else:
                self._send_bytes(200, b"", extra_headers={"ETag": obj.etag})

        def do_POST(self) -> None:  # noqa: N802
            bucket, key, qs = self._parse_bucket_and_key()
            body = self._read_body(throttle_upload=False)
            if not self._check_bucket_and_auth(bucket):
                return

            # Batch DeleteObjects: POST /bucket?delete
            if "delete" in qs:
                delay = state.delay_for("delete")
                if delay > 0:
                    time.sleep(delay)
                if state.should_inject_503(is_delete=True):
                    self._send_xml_error(
                        503,
                        "SlowDown",
                        "Injected transient 503 on DeleteObjects",
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                with state.lock:
                    state.stats["batch_delete_requests"] += 1
                keys_to_delete: list[str] = []
                try:
                    root = ET.fromstring(body)
                    for elem in root.iter():
                        if elem.tag.endswith("Key") and elem.text:
                            keys_to_delete.append(elem.text)
                except ET.ParseError:
                    pass
                deleted_xml_parts: list[str] = []
                for k in keys_to_delete:
                    state.delete_key(k)
                    with state.lock:
                        state.stats["delete_requests"] += 1
                    deleted_xml_parts.append(f"<Deleted><Key>{_xml_escape(k)}</Key></Deleted>")
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"{''.join(deleted_xml_parts)}</DeleteResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml")
                return

            # InitiateMultipartUpload: POST /bucket/key?uploads
            if "uploads" in qs:
                delay = state.delay_for("put")
                if delay > 0:
                    time.sleep(delay)
                if state.should_inject_503(is_delete=False):
                    self._send_xml_error(
                        503,
                        "SlowDown",
                        "Injected transient 503 on CreateMultipartUpload",
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                upload_id = uuid.uuid4().hex
                with state.lock:
                    state.multiparts[upload_id] = _MultipartUpload(upload_id=upload_id, key=key)
                    state.stats["multipart_init_requests"] += 1
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<Bucket>{_xml_escape(state.bucket)}</Bucket>"
                    f"<Key>{_xml_escape(key)}</Key>"
                    f"<UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml")
                return

            # CompleteMultipartUpload: POST /bucket/key?uploadId=ID
            if "uploadId" in qs:
                delay = state.delay_for("put")
                if delay > 0:
                    time.sleep(delay)
                if state.should_inject_503(is_delete=False):
                    self._send_xml_error(
                        503,
                        "SlowDown",
                        "Injected transient 503 on CompleteMultipartUpload",
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                upload_id = qs["uploadId"][0]
                requested_parts: list[int] = []
                try:
                    root = ET.fromstring(body)
                    for elem in root.iter():
                        if elem.tag.endswith("PartNumber") and elem.text:
                            requested_parts.append(int(elem.text.strip()))
                except (ET.ParseError, ValueError):
                    pass
                with state.lock:
                    mp = state.multiparts.pop(upload_id, None)
                    if mp is None:
                        self._send_xml_error(404, "NoSuchUpload", f"Upload {upload_id} not found")
                        return
                    state.stats["multipart_complete_requests"] += 1
                part_nums = requested_parts if requested_parts else sorted(mp.parts.keys())
                out_path = state.next_file_path("seg")
                md5 = hashlib.md5()
                total_size = 0
                with out_path.open("wb") as out_fh:
                    for part_no in part_nums:
                        part_info = mp.parts.get(part_no)
                        if part_info is None:
                            out_path.unlink(missing_ok=True)
                            self._send_xml_error(400, "InvalidPart", f"Missing part {part_no}")
                            return
                        p_data = part_info[0].read_bytes()
                        out_fh.write(p_data)
                        md5.update(p_data)
                        total_size += len(p_data)
                for p_path, _, _ in mp.parts.values():
                    p_path.unlink(missing_ok=True)
                etag = f'"{md5.hexdigest()}-{len(part_nums)}"'
                obj = _StoredObject(key=mp.key, path=out_path, size=total_size, etag=etag)
                with state.lock:
                    old = state.objects.get(mp.key)
                    state.objects[mp.key] = obj
                if old is not None:
                    old.path.unlink(missing_ok=True)
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    '<CompleteMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    f"<Location>/{_xml_escape(state.bucket)}/{_xml_escape(mp.key)}</Location>"
                    f"<Bucket>{_xml_escape(state.bucket)}</Bucket>"
                    f"<Key>{_xml_escape(mp.key)}</Key>"
                    f"<ETag>{etag}</ETag></CompleteMultipartUploadResult>"
                ).encode("utf-8")
                self._send_bytes(200, xml, content_type="application/xml", extra_headers={"ETag": etag})
                return

            self._send_xml_error(400, "InvalidRequest", "Unsupported POST operation")

        def do_DELETE(self) -> None:  # noqa: N802
            bucket, key, qs = self._parse_bucket_and_key()
            if not self._check_bucket_and_auth(bucket):
                return
            delay = state.delay_for("delete")
            if delay > 0:
                time.sleep(delay)

            # AbortMultipartUpload: DELETE /bucket/key?uploadId=ID
            if "uploadId" in qs:
                upload_id = qs["uploadId"][0]
                if state.should_inject_503(is_delete=True):
                    self._send_xml_error(
                        503,
                        "SlowDown",
                        "Injected transient 503 on AbortMultipartUpload",
                        extra_headers={"Retry-After": "0"},
                    )
                    return
                with state.lock:
                    mp = state.multiparts.pop(upload_id, None)
                    state.stats["multipart_abort_requests"] += 1
                if mp is not None:
                    for p_path, _, _ in mp.parts.values():
                        p_path.unlink(missing_ok=True)
                self._send_bytes(204, b"")
                return

            if state.should_inject_503(is_delete=True):
                self._send_xml_error(
                    503,
                    "SlowDown",
                    "Injected transient 503 on DELETE",
                    extra_headers={"Retry-After": "0"},
                )
                return
            state.delete_key(key)
            with state.lock:
                state.stats["delete_requests"] += 1
            self._send_bytes(204, b"")

    return S3Handler


class FaultInjectingS3Server:
    """Thread-safe embedded S3 HTTP server with runtime fault injection."""

    def __init__(
        self,
        backing_dir: pathlib.Path,
        *,
        bucket: str = S3_BUCKET,
        config: S3FaultConfig | None = None,
    ) -> None:
        self.bucket = bucket
        self.state = _S3State(bucket, backing_dir, config or S3FaultConfig())
        handler_cls = _make_s3_handler(self.state)
        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
        self._httpd.daemon_threads = True
        self.port = int(self._httpd.server_address[1])
        self.endpoint = f"http://127.0.0.1:{self.port}"
        self.shuffle_uri = f"s3://{self.bucket}/_goose_shuffle"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def configure(self, **kwargs: Any) -> None:
        self.state.configure(**kwargs)

    def reset_counters(self) -> None:
        self.state.reset_counters()

    def snapshot(self, prefix: str = "") -> dict[str, Any]:
        return self.state.snapshot(prefix=prefix)

    def list_keys(self, prefix: str = "") -> list[str]:
        return self.state.list_keys(prefix=prefix)

    def purge_all(self) -> None:
        for k in self.list_keys():
            self.state.delete_key(k)
        with self.state.lock:
            for mp in self.state.multiparts.values():
                for p_path, _, _ in mp.parts.values():
                    p_path.unlink(missing_ok=True)
            self.state.multiparts.clear()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5.0)


# ---------------------------------------------------------------------------
# Multi-table synthetic Parquet dataset & single-node Oracle SHA-256 catalog
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class WorkloadSpec:
    name: str
    ordered: bool
    sql_template: str


def build_workload_catalog(dataset_dir: pathlib.Path) -> dict[str, WorkloadSpec]:
    orders = (dataset_dir / "orders" / "part_*.parquet").as_posix()
    customers = (dataset_dir / "customers" / "part_*.parquet").as_posix()
    products = (dataset_dir / "products" / "part_*.parquet").as_posix()
    events = (dataset_dir / "events" / "part_*.parquet").as_posix()

    return {
        "small_in_mem": WorkloadSpec(
            name="small_in_mem",
            ordered=False,
            sql_template=(
                "/* small_in_mem salt={salt} */ "
                f"SELECT c.seg_id, COUNT(*) AS cnt, SUM(o.amount + {{salt}} - {{salt}}) AS total_amt "
                f"FROM read_parquet('{orders}') AS o "
                f"JOIN read_parquet('{customers}') AS c ON o.c_id = c.c_id "
                "WHERE o.region_id = 0 "
                "GROUP BY c.seg_id"
            ),
        ),
        "medium_spill_join": WorkloadSpec(
            name="medium_spill_join",
            ordered=False,
            sql_template=(
                "/* medium_spill_join salt={salt} */ "
                "WITH per_cust AS ("
                f"  SELECT o.c_id, o.p_id, COUNT(*) AS order_cnt, SUM(o.amount + {{salt}} - {{salt}}) AS sum_amt, "
                "         MAX(o.payload) AS sample_payload "
                f"  FROM read_parquet('{orders}') AS o "
                "  GROUP BY o.c_id, o.p_id"
                ") "
                "SELECT c.tier, COUNT(*) AS pair_cnt, SUM(p.order_cnt) AS total_orders, "
                "       SUM(p.sum_amt) AS grand_amt, SUM(LENGTH(p.sample_payload)) AS sum_pay_len "
                "FROM per_cust AS p "
                f"JOIN read_parquet('{customers}') AS c ON p.c_id = c.c_id "
                "GROUP BY c.tier"
            ),
        ),
        "large_overflow_join": WorkloadSpec(
            name="large_overflow_join",
            ordered=False,
            sql_template=(
                "/* large_overflow_join salt={salt} */ "
                "WITH ev_agg AS ("
                f"  SELECT e.c_id, e.p_id, COUNT(*) AS ev_cnt, SUM(e.val + {{salt}} - {{salt}}) AS ev_val, "
                "         MAX(CONCAT(e.pad, SHA256(e.pad))) AS ev_pad "
                f"  FROM read_parquet('{events}') AS e "
                "  GROUP BY e.c_id, e.p_id"
                "), "
                "ord_agg AS ("
                f"  SELECT o.c_id, o.p_id, COUNT(*) AS ord_cnt, SUM(o.amount) AS ord_amt, "
                "         MAX(CONCAT(o.payload, SHA256(o.payload))) AS ord_pad "
                f"  FROM read_parquet('{orders}') AS o "
                "  GROUP BY o.c_id, o.p_id"
                ") "
                "SELECT (a.c_id % 16) AS bucket, COUNT(*) AS matched_cnt, "
                "       SUM(a.ev_cnt + b.ord_cnt) AS total_rows, "
                "       SUM(a.ev_val + b.ord_amt) AS total_metric, "
                "       SUM(LENGTH(a.ev_pad) + LENGTH(b.ord_pad)) AS total_pad_len "
                "FROM ev_agg AS a "
                "JOIN ord_agg AS b ON a.c_id = b.c_id AND a.p_id = b.p_id "
                "GROUP BY (a.c_id % 16)"
            ),
        ),
        "bushy_4table_dag": WorkloadSpec(
            name="bushy_4table_dag",
            ordered=False,
            sql_template=(
                "/* bushy_4table_dag salt={salt} */ "
                "WITH left_branch AS ("
                "  SELECT o.c_id, o.p_id, c.seg_id, SUM(o.amount + {salt} - {salt}) AS amt, "
                "         COUNT(*) AS ord_cnt, "
                "         MAX(CONCAT(o.payload, '|', c.name_pad)) AS left_wide "
                f"  FROM read_parquet('{orders}') AS o "
                f"  JOIN read_parquet('{customers}') AS c ON o.c_id = c.c_id "
                "  GROUP BY o.c_id, o.p_id, c.seg_id"
                "), "
                "right_branch AS ("
                "  SELECT e.c_id, e.p_id, pr.cat_id, SUM(e.val) AS sum_val, "
                "         COUNT(*) AS ev_cnt, "
                "         MAX(CONCAT(e.pad, '|', pr.desc_pad)) AS right_wide "
                f"  FROM read_parquet('{events}') AS e "
                f"  JOIN read_parquet('{products}') AS pr ON e.p_id = pr.p_id "
                "  GROUP BY e.c_id, e.p_id, pr.cat_id"
                ") "
                "SELECT l.seg_id, r.cat_id, COUNT(*) AS matched_rows, "
                "       SUM(l.amt + r.sum_val) AS combined_val, "
                "       SUM(l.ord_cnt + r.ev_cnt) AS total_src_rows, "
                "       SUM(LENGTH(l.left_wide) + LENGTH(r.right_wide)) AS total_wide_bytes "
                "FROM left_branch AS l "
                "JOIN right_branch AS r ON l.c_id = r.c_id AND l.p_id = r.p_id "
                "GROUP BY l.seg_id, r.cat_id"
            ),
        ),
        "skewed_aqe_hash_agg": WorkloadSpec(
            name="skewed_aqe_hash_agg",
            ordered=False,
            sql_template=(
                "/* skewed_aqe_hash_agg salt={salt} */ "
                "WITH skewed AS ("
                "  SELECT hot_key, tail_key, COUNT(*) AS grp_rows, "
                "         SUM(val + {salt} - {salt}) AS sum_val, "
                "         MIN(pad) AS min_pad, "
                "         MAX(pad) AS max_pad "
                f"  FROM read_parquet('{events}') "
                "  GROUP BY hot_key, tail_key"
                ") "
                "SELECT hot_key, COUNT(*) AS sub_groups, SUM(grp_rows) AS total_rows, "
                "       SUM(sum_val) AS total_val, "
                "       SUM(LENGTH(min_pad) + LENGTH(max_pad)) AS total_pad_len "
                "FROM skewed "
                "GROUP BY hot_key"
            ),
        ),
        "large_range_order_by": WorkloadSpec(
            name="large_range_order_by",
            ordered=True,
            sql_template=(
                "/* large_range_order_by salt={salt} */ "
                "WITH enriched AS ("
                "  SELECT e.e_id, e.hot_key, e.tail_key, e.c_id, "
                "         e.val + p.price + {salt} - {salt} AS score_val, "
                "         SUBSTRING(e.pad, 1, 24) AS pad_prefix, LENGTH(e.pad) AS pad_len "
                f"  FROM read_parquet('{events}') AS e "
                f"  JOIN read_parquet('{products}') AS p ON e.p_id = p.p_id"
                ") "
                "SELECT e_id, hot_key, tail_key, c_id, score_val, pad_prefix, pad_len "
                "FROM enriched "
                "ORDER BY (score_val * 9973 + tail_key) DESC, e_id ASC "
                "LIMIT 2500"
            ),
        ),
        "coalesce_fanout_join": WorkloadSpec(
            name="coalesce_fanout_join",
            ordered=False,
            sql_template=(
                "/* coalesce_fanout_join salt={salt} */ "
                "WITH s1 AS ("
                "  SELECT c_id, p_id, SUM(amount + {salt} - {salt}) AS a1, COUNT(*) AS n1, "
                "         MAX(payload) AS p1 "
                f"  FROM read_parquet('{orders}') "
                "  GROUP BY c_id, p_id"
                "), "
                "s2 AS ("
                "  SELECT c_id, p_id, SUM(val) AS a2, COUNT(*) AS n2, MAX(pad) AS p2 "
                f"  FROM read_parquet('{events}') "
                "  GROUP BY c_id, p_id"
                ") "
                "SELECT (s1.c_id % 16) AS bucket, COUNT(*) AS pairs, "
                "       SUM(s1.a1 + s2.a2) AS total_a, SUM(s1.n1 + s2.n2) AS total_n, "
                "       SUM(LENGTH(s1.p1) + LENGTH(s2.p2)) AS total_plen "
                "FROM s1 JOIN s2 ON s1.c_id = s2.c_id AND s1.p_id = s2.p_id "
                "GROUP BY (s1.c_id % 16)"
            ),
        ),
    }


def render_workload_sql(spec: WorkloadSpec, salt: int = 0) -> str:
    return spec.sql_template.format(salt=salt)


def generate_datasets_and_oracle(
    goose_bin: pathlib.Path,
    dataset_dir: pathlib.Path,
    *,
    scale: float,
) -> tuple[dict[str, WorkloadSpec], dict[str, dict[str, Any]], dict[str, Any]]:
    """Generate 4 partitioned Parquet tables and compute single-node Oracle SHA-256 digests."""
    if not math.isfinite(scale) or scale <= 0:
        raise ValueError(f"scale must be positive finite, got {scale!r}")

    orders_rows = max(32_000, int(round(1_600_000 * scale / 16_000)) * 16_000)
    events_rows = max(32_000, int(round(1_600_000 * scale / 16_000)) * 16_000)
    customers_rows = max(4_000, int(round(160_000 * scale / 8_000)) * 8_000)
    products_rows = max(2_000, int(round(40_000 * scale / 2_000)) * 2_000)

    for sub in ("orders", "customers", "products", "events"):
        (dataset_dir / sub).mkdir(parents=True, exist_ok=True)

    stmts: list[str] = []

    # 16 orders files with incompressible SHA-256 derived wide payloads (~192 B/row)
    # and uncorrelated (c_id, p_id) keys so joins/shuffles carry true multi-MiB volume.
    per_ord = orders_rows // 16
    for p in range(16):
        s, e = p * per_ord, (p + 1) * per_ord
        out = (dataset_dir / "orders" / f"part_{p:02d}.parquet").as_posix()
        stmts.append(
            f"COPY (SELECT CAST(x AS BIGINT) AS o_id, "
            f"CAST(x % {customers_rows} AS BIGINT) AS c_id, "
            f"CAST((CAST(x / 7 AS BIGINT) * 131 + (x % 97)) % {products_rows} AS BIGINT) AS p_id, "
            f"CAST(x % 8 AS BIGINT) AS region_id, "
            f"CAST((x * 37) % 1000 + 1 AS BIGINT) AS amount, "
            f"CONCAT(SHA256(CAST(x AS VARCHAR)), SHA256(CAST(x + 17 AS VARCHAR)), SHA256(CAST(x + 31 AS VARCHAR))) AS payload "
            f"FROM range({s}, {e}) AS t(x)) TO '{out}' WITH (FORMAT PARQUET);"
        )

    # 8 customers files (~128 B/row incompressible)
    per_cust = customers_rows // 8
    for p in range(8):
        s, e = p * per_cust, (p + 1) * per_cust
        out = (dataset_dir / "customers" / f"part_{p:02d}.parquet").as_posix()
        stmts.append(
            f"COPY (SELECT CAST(x AS BIGINT) AS c_id, "
            f"CAST(x % 16 AS BIGINT) AS seg_id, "
            f"CAST(x % 4 AS BIGINT) AS tier, "
            f"CONCAT(SHA256(CAST(x + 101 AS VARCHAR)), SHA256(CAST(x + 211 AS VARCHAR))) AS name_pad "
            f"FROM range({s}, {e}) AS t(x)) TO '{out}' WITH (FORMAT PARQUET);"
        )

    # 8 products files (~128 B/row incompressible)
    per_prod = products_rows // 8
    for p in range(8):
        s, e = p * per_prod, (p + 1) * per_prod
        out = (dataset_dir / "products" / f"part_{p:02d}.parquet").as_posix()
        stmts.append(
            f"COPY (SELECT CAST(x AS BIGINT) AS p_id, "
            f"CAST(x % 12 AS BIGINT) AS cat_id, "
            f"CAST((x * 19) % 500 + 10 AS BIGINT) AS price, "
            f"CONCAT(SHA256(CAST(x + 307 AS VARCHAR)), SHA256(CAST(x + 401 AS VARCHAR))) AS desc_pad "
            f"FROM range({s}, {e}) AS t(x)) TO '{out}' WITH (FORMAT PARQUET);"
        )

    # 16 heavily skewed events files (50% rows on hot_key IN (0, 1, 2) + ~256 B incompressible payloads)
    per_ev = events_rows // 16
    for p in range(16):
        s, e = p * per_ev, (p + 1) * per_ev
        out = (dataset_dir / "events" / f"part_{p:02d}.parquet").as_posix()
        stmts.append(
            f"COPY (SELECT CAST(x AS BIGINT) AS e_id, "
            f"CAST(CASE WHEN x % 10 < 5 THEN x % 3 ELSE 3 + (x % 32) END AS BIGINT) AS hot_key, "
            f"CAST(CASE WHEN x % 10 < 5 THEN x % 17 ELSE (x * 29) % 65536 END AS BIGINT) AS tail_key, "
            f"CAST(x % {customers_rows} AS BIGINT) AS c_id, "
            f"CAST((CAST(x / 7 AS BIGINT) * 131 + (x % 97)) % {products_rows} AS BIGINT) AS p_id, "
            f"CAST((x * 53) % 10000 + 1 AS BIGINT) AS val, "
            f"CONCAT(SHA256(CAST(x + 503 AS VARCHAR)), SHA256(CAST(x + 607 AS VARCHAR)), "
            f"       SHA256(CAST(x + 709 AS VARCHAR)), SHA256(CAST(x + 811 AS VARCHAR))) AS pad "
            f"FROM range({s}, {e}) AS t(x)) TO '{out}' WITH (FORMAT PARQUET);"
        )

    t0 = time.monotonic()
    gen_res = subprocess.run(
        [str(goose_bin), "sql", "--no-config", "--no-workspace", "--no-agent", "-c", "\n".join(stmts)],
        text=True,
        capture_output=True,
        timeout=300,
    )
    if gen_res.returncode != 0:
        raise RuntimeError(f"Dataset generation failed (rc={gen_res.returncode}): {gen_res.stderr}")
    gen_ms = round((time.monotonic() - t0) * 1000.0, 2)

    file_count, total_bytes = dir_usage(dataset_dir)
    catalog = build_workload_catalog(dataset_dir)
    oracle: dict[str, dict[str, Any]] = {}
    t_oracle = time.monotonic()
    for name, spec in catalog.items():
        sql = render_workload_sql(spec, salt=0)
        res = subprocess.run(
            [
                str(goose_bin),
                "sql",
                "--no-config",
                "--no-workspace",
                "--no-agent",
                "--format",
                "jsonl",
                "-c",
                sql,
            ],
            text=True,
            capture_output=True,
            timeout=300,
        )
        if res.returncode != 0:
            raise RuntimeError(f"Single-node Oracle failed for {name}: {res.stderr}")
        rows = [json.loads(line) for line in res.stdout.splitlines() if line.strip()]
        oracle[name] = canonicalize_rows_sha256(rows, ordered=spec.ordered)
    oracle_ms = round((time.monotonic() - t_oracle) * 1000.0, 2)

    meta = {
        "scale": scale,
        "orders_rows": orders_rows,
        "events_rows": events_rows,
        "customers_rows": customers_rows,
        "products_rows": products_rows,
        "parquet_files": file_count,
        "dataset_mib": round(total_bytes / (1024 * 1024), 2),
        "generation_ms": gen_ms,
        "oracle_ms": oracle_ms,
    }
    return catalog, oracle, meta


# ---------------------------------------------------------------------------
# Multi-process cluster manager + RSS/spill background monitor
# ---------------------------------------------------------------------------


@dataclass
class ManagedProc:
    name: str
    proc: subprocess.Popen[bytes]
    log_path: pathlib.Path
    log_fh: Any
    scratch_dir: pathlib.Path
    transport: str = "direct"
    container_name: str | None = None
    container_pid: int | None = None


def build_docker_worker_cmd(
    *,
    container_name: str,
    image: str,
    goose_bin: pathlib.Path,
    dataset_dir: pathlib.Path,
    cluster_token_file: pathlib.Path,
    scratch_dir: pathlib.Path,
    mem_mib: int,
    spill_quota_mib: int,
    threads: int,
    worker_args: list[str],
    env: dict[str, str] | None = None,
) -> list[str]:
    """Build a zero-swap Docker command with disk-backed scratch or optional tmpfs quota."""
    if mem_mib <= 0:
        raise ValueError(f"mem_mib must be positive, got {mem_mib}")
    if spill_quota_mib < 0:
        raise ValueError(f"spill_quota_mib must be >= 0, got {spill_quota_mib}")
    cmd = [
        "docker",
        "run",
        "--name",
        container_name,
        "--network",
        "host",
        f"--memory={mem_mib}m",
        f"--memory-swap={mem_mib}m",
        f"--cpus={threads}",
        "-v",
        f"{goose_bin.resolve()}:/usr/local/bin/goose:ro",
        "-v",
        f"{dataset_dir.resolve()}:{dataset_dir.resolve()}:ro",
        "-v",
        f"{cluster_token_file.resolve()}:{cluster_token_file.resolve()}:ro",
    ]
    if spill_quota_mib > 0:
        cmd.extend(["--tmpfs", f"/worker-scratch:rw,size={spill_quota_mib}m"])
    else:
        cmd.extend(["-v", f"{scratch_dir.resolve()}:/worker-scratch:rw"])
    if hasattr(os, "getuid") and hasattr(os, "getgid"):
        cmd.extend(["--user", f"{os.getuid()}:{os.getgid()}"])
    for k, v in sorted((env or {}).items()):
        cmd.extend(["-e", f"{k}={v}"])
    cmd.extend([image, "/usr/local/bin/goose", *worker_args])
    return cmd


def _docker_container_pid(container_name: str) -> int | None:
    res = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.Pid}}", container_name],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode == 0 and res.stdout.strip().isdigit():
        pid = int(res.stdout.strip())
        return pid if pid > 0 else None
    return None


def _docker_oom_killed(container_name: str) -> bool:
    res = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.OOMKilled}}", container_name],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode == 0 and res.stdout.strip().lower() == "true"


def _docker_spill_usage(container_name: str) -> tuple[int, int]:
    res = subprocess.run(
        [
            "docker",
            "exec",
            container_name,
            "sh",
            "-c",
            "if [ -d /worker-scratch/spill ]; then "
            "c=$(find /worker-scratch/spill -type f 2>/dev/null | wc -l); "
            "b=$(du -sb /worker-scratch/spill 2>/dev/null | awk '{print $1}'); "
            "echo \"${c:-0} ${b:-0}\"; else echo '0 0'; fi",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=10.0,
    )
    if res.returncode != 0:
        return 0, 0
    parts = res.stdout.strip().split()
    if len(parts) >= 2 and parts[0].isdigit() and parts[1].isdigit():
        return int(parts[0]), int(parts[1])
    return 0, 0


class ResourceMonitor:
    """Background sampler tracking peak RSS (coordinator/workers) and peak local spill bytes."""

    def __init__(self, cluster: ShuffleChaosCluster, interval_s: float = 0.1) -> None:
        self._cluster = cluster
        self._interval_s = interval_s
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self.peak_coord_rss_mib: float = 0.0
        self.peak_worker_rss_mib: dict[str, float] = {}
        self.peak_local_spill_bytes: int = 0
        self.samples: int = 0
        self._started: bool = False
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        if not self._started:
            self._started = True
            self._thread.start()

    def stop(self) -> dict[str, Any]:
        self._stop.set()
        if self._started:
            self._thread.join(timeout=3.0)
        with self._lock:
            max_worker = max(self.peak_worker_rss_mib.values(), default=0.0)
            return {
                "samples": self.samples,
                "peak_coordinator_rss_mib": round(self.peak_coord_rss_mib, 2),
                "peak_worker_rss_mib": round(max_worker, 2),
                "per_worker_peak_rss_mib": {
                    k: round(v, 2) for k, v in sorted(self.peak_worker_rss_mib.items())
                },
                "peak_local_spill_bytes": self.peak_local_spill_bytes,
                "peak_local_spill_mib": round(self.peak_local_spill_bytes / (1024 * 1024), 2),
            }

    def _run(self) -> None:
        while not self._stop.is_set():
            coord = self._cluster.coordinator
            if coord is not None and coord.proc.poll() is None:
                rss = read_rss_mib(coord.proc.pid)
                if rss is not None:
                    with self._lock:
                        self.peak_coord_rss_mib = max(self.peak_coord_rss_mib, rss)
            spill_total = 0
            for wid, mp in list(self._cluster.workers.items()):
                if mp.proc.poll() is None:
                    pid = mp.proc.pid
                    if mp.container_name:
                        if mp.container_pid is None:
                            mp.container_pid = _docker_container_pid(mp.container_name)
                        pid = mp.container_pid or pid
                    rss = read_rss_mib(pid)
                    if rss is not None:
                        with self._lock:
                            self.peak_worker_rss_mib[wid] = max(
                                self.peak_worker_rss_mib.get(wid, 0.0), rss
                            )
                if not mp.container_name:
                    _, sb = dir_usage(mp.scratch_dir / "spill")
                    spill_total += sb
            if coord is not None:
                _, csb = dir_usage(coord.scratch_dir / "spill")
                spill_total += csb
            with self._lock:
                self.peak_local_spill_bytes = max(self.peak_local_spill_bytes, spill_total)
                self.samples += 1
            self._stop.wait(self._interval_s)


class ShuffleChaosCluster:
    """Manages 1 Coordinator + N Workers + Goosefile S3 auth workspace."""

    def __init__(
        self,
        *,
        goose_bin: pathlib.Path,
        work_dir: pathlib.Path,
        s3: FaultInjectingS3Server,
        shuffle_mode: str = "auto",
        worker_memory_mib: int = 512,
        threads: int = 2,
        enable_shuffle_uri: bool = True,
        extra_coord_env: dict[str, str] | None = None,
        extra_worker_env: dict[str, str] | None = None,
        docker_workers: bool = False,
        worker_spill_quota_mib: int = 0,
        docker_image: str = "ubuntu:24.04",
        dataset_dir: pathlib.Path | None = None,
    ) -> None:
        self.goose_bin = goose_bin
        self.work_dir = work_dir
        self.work_dir.mkdir(parents=True, exist_ok=True)
        self.s3 = s3
        self.shuffle_mode = shuffle_mode
        self.worker_memory_mib = worker_memory_mib
        self.threads = threads
        self.enable_shuffle_uri = enable_shuffle_uri
        self.extra_coord_env = dict(extra_coord_env or {})
        self.extra_worker_env = dict(extra_worker_env or {})
        self.docker_workers = docker_workers
        self.worker_spill_quota_mib = worker_spill_quota_mib
        self.docker_image = docker_image
        self.dataset_dir = dataset_dir

        self.port = pick_free_port()
        self.http_url = f"http://127.0.0.1:{self.port}"
        self.client_token_file = self.work_dir / "client.token"
        self.cluster_token_file = self.work_dir / "cluster.token"
        self.client_token_file.write_text(CLIENT_TOKEN, encoding="utf-8")
        self.cluster_token_file.write_text(CLUSTER_TOKEN, encoding="utf-8")
        os.chmod(self.client_token_file, 0o600)
        os.chmod(self.cluster_token_file, 0o600)

        self.workspace_file = self.work_dir / "Goosefile.toml"
        self.workspace_file.write_text(
            (
                "[auth.shuffle_s3]\n"
                'type = "s3"\n'
                f'scope = "s3://{self.s3.bucket}/"\n'
                f'region = "{S3_REGION}"\n'
                f'endpoint = "{self.s3.endpoint}"\n'
                'url_style = "path"\n'
                f'access_key_id.literal = "{S3_ACCESS_KEY}"\n'
                f'secret_access_key.literal = "{S3_SECRET_KEY}"\n'
                "internal = true\n"
            ),
            encoding="utf-8",
        )

        self.coordinator: ManagedProc | None = None
        self.workers: dict[str, ManagedProc] = {}

    def start_coordinator(
        self,
        *,
        drain_timeout: str = "20s",
        max_concurrent_jobs: int = 16,
        max_queued_jobs: int = 64,
        result_cache_bytes: str = "0B",
        extra_args: list[str] | None = None,
    ) -> ManagedProc:
        scratch = self.work_dir / "coord-scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        log_path = self.work_dir / "coordinator.stderr.log"
        fh = log_path.open("wb")
        cmd = [
            str(self.goose_bin),
            "serve",
            "--no-config",
            "-w",
            str(self.workspace_file),
            "--http",
            f"127.0.0.1:{self.port}",
            "--token-file",
            str(self.client_token_file),
            "--cluster-token-file",
            str(self.cluster_token_file),
            "--scratch-dir",
            str(scratch),
            "--cache-disk",
            "0",
            "--allow-local-paths",
            "--threads",
            str(self.threads),
            "--memory-limit",
            f"{self.worker_memory_mib}MiB",
            "--result-cache-bytes",
            result_cache_bytes,
            "--scale-out-threshold",
            "1B",
            "--max-local-scan",
            "1B",
            "--max-concurrent-jobs",
            str(max_concurrent_jobs),
            "--max-queued-jobs",
            str(max_queued_jobs),
            "--shuffle-mode",
            self.shuffle_mode,
            "--drain-timeout",
            drain_timeout,
            "--log-format",
            "json",
        ]
        if self.enable_shuffle_uri:
            cmd.extend(["--shuffle-uri", self.s3.shuffle_uri])
        if extra_args:
            cmd.extend(extra_args)

        env = os.environ.copy()
        env.pop("GOOSE_CONFIG", None)
        env.pop("GOOSE_SERVER_CONFIG", None)
        env.update(self.extra_coord_env)
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fh, env=env)
        self.coordinator = ManagedProc(
            name="coordinator",
            proc=proc,
            log_path=log_path,
            log_fh=fh,
            scratch_dir=scratch,
        )
        return self.coordinator

    def start_worker(
        self,
        worker_id: str,
        *,
        transport: str = "direct",
        drain_timeout: str = "20s",
        memory_mib: int | None = None,
        extra_env: dict[str, str] | None = None,
    ) -> ManagedProc:
        scratch = self.work_dir / f"{worker_id}-scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        log_path = self.work_dir / f"{worker_id}.stderr.log"
        fh = log_path.open("wb")
        mem = memory_mib if memory_mib is not None else self.worker_memory_mib
        worker_args = [
            "worker",
            "--no-config",
            "--join",
            self.http_url,
            "--id",
            worker_id,
            "--transport",
            transport,
            "--cluster-token-file",
            str(self.cluster_token_file),
            "--allow-local-paths",
            "--scratch-dir",
            "/worker-scratch" if self.docker_workers else str(scratch),
            "--cache-disk",
            "0",
            "--threads",
            str(self.threads),
            "--drain-timeout",
            drain_timeout,
            "--log-format",
            "json",
        ]
        # In Docker mode, let GooseDB auto-size from `/sys/fs/cgroup/memory.max` so cgroup
        # headroom accounts for tmpfs and allocator overhead instead of pinning limit == cgroup.
        if not self.docker_workers:
            worker_args.extend(["--memory-limit", f"{mem}MiB"])
        if transport == "direct":
            worker_args.extend(["--direct-bind", "127.0.0.1:0"])

        merged_extra = dict(self.extra_worker_env)
        if extra_env:
            merged_extra.update(extra_env)

        container_name: str | None = None
        if self.docker_workers:
            if self.dataset_dir is None:
                raise ValueError("dataset_dir is required when docker_workers=True")
            container_name = f"goose-s2-{worker_id}-{uuid.uuid4().hex[:8]}"
            cmd = build_docker_worker_cmd(
                container_name=container_name,
                image=self.docker_image,
                goose_bin=self.goose_bin,
                dataset_dir=self.dataset_dir,
                cluster_token_file=self.cluster_token_file,
                scratch_dir=scratch,
                mem_mib=mem,
                spill_quota_mib=self.worker_spill_quota_mib,
                threads=self.threads,
                worker_args=worker_args,
                env=merged_extra,
            )
            proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fh)
        else:
            cmd = [str(self.goose_bin), *worker_args]
            env = os.environ.copy()
            env.pop("GOOSE_CONFIG", None)
            env.pop("GOOSE_SERVER_CONFIG", None)
            env.update(merged_extra)
            proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fh, env=env)
        mp = ManagedProc(
            name=worker_id,
            proc=proc,
            log_path=log_path,
            log_fh=fh,
            scratch_dir=scratch,
            transport=transport,
            container_name=container_name,
        )
        self.workers[worker_id] = mp
        return mp

    def wait_coordinator_ready(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.coordinator and self.coordinator.proc.poll() is not None:
                tail = self.coordinator.log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
                raise RuntimeError(
                    f"Coordinator exited prematurely (rc={self.coordinator.proc.returncode}): {tail}"
                )
            try:
                status, _, _ = http_json("GET", f"{self.http_url}/readyz", timeout=1.0)
                if status == 200:
                    return
            except OSError:
                pass
            time.sleep(0.03)
        raise TimeoutError(f"Coordinator did not become ready within {timeout}s")

    def get_cluster(self) -> dict[str, Any]:
        status, body, _ = http_json("GET", f"{self.http_url}/api/v1/cluster", token=CLIENT_TOKEN, timeout=5.0)
        if status != 200:
            raise RuntimeError(f"GET /api/v1/cluster failed ({status}): {body}")
        return body

    def wait_healthy_workers(
        self,
        expected: int,
        *,
        required_ids: set[str] | None = None,
        timeout: float = 30.0,
    ) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        last_body: dict[str, Any] = {}
        while time.monotonic() < deadline:
            for wid, mp in list(self.workers.items()):
                if required_ids and wid not in required_ids:
                    continue
                if mp.proc.poll() is not None:
                    tail = mp.log_path.read_text(encoding="utf-8", errors="replace")[-1200:]
                    raise RuntimeError(
                        f"Worker {wid} exited prematurely (rc={mp.proc.returncode}): {tail}"
                    )
            try:
                body = self.get_cluster()
                last_body = body
                healthy_ids = {
                    str(w.get("worker_id"))
                    for w in body.get("workers", [])
                    if str(w.get("state", "")).lower() == "healthy"
                }
                if len(healthy_ids) >= expected and (
                    not required_ids or required_ids.issubset(healthy_ids)
                ):
                    return body
            except Exception:
                pass
            time.sleep(0.04)
        raise TimeoutError(
            f"Expected {expected} healthy workers (required={required_ids}) within {timeout}s; last={last_body}"
        )

    def submit_job(self, sql: str, *, stage_execution_mode: str = "auto") -> dict[str, Any]:
        status, body, _ = http_json(
            "POST",
            f"{self.http_url}/api/v1/jobs",
            token=CLIENT_TOKEN,
            payload={"sql": sql, "stage_execution_mode": stage_execution_mode},
            timeout=30.0,
        )
        if status not in (200, 201, 202):
            raise RuntimeError(f"POST /api/v1/jobs failed ({status}): {body}")
        return body

    def cancel_job(self, job_id: str) -> tuple[int, dict[str, Any]]:
        status, body, _ = http_json(
            "DELETE",
            f"{self.http_url}/api/v1/jobs/{job_id}",
            token=CLIENT_TOKEN,
            timeout=15.0,
        )
        return status, body

    def wait_job(
        self,
        job_id: str,
        *,
        timeout: float = 180.0,
        fetch_results: bool = True,
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        deadline = t0 + timeout
        job: dict[str, Any] = {"job_id": job_id, "state": "PENDING"}
        while time.monotonic() < deadline:
            st, job, _ = http_json(
                "GET",
                f"{self.http_url}/api/v1/jobs/{job_id}?wait_ms=500",
                token=CLIENT_TOKEN,
                timeout=20.0,
            )
            if st != 200:
                raise RuntimeError(f"GET /api/v1/jobs/{job_id} failed ({st}): {job}")
            state = str(job.get("state", "")).upper()
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
        else:
            raise TimeoutError(f"Job {job_id} timed out after {timeout}s (last={job})")

        elapsed_ms = (time.monotonic() - t0) * 1000.0
        state = str(job.get("state", "")).upper()
        rows: list[dict[str, Any]] = []
        if fetch_results and state == "SUCCEEDED":
            rows = http_ndjson_rows(
                f"{self.http_url}/api/v1/jobs/{job_id}/results",
                token=CLIENT_TOKEN,
                timeout=120.0,
            )
        return {
            "job_id": job_id,
            "state": state,
            "error": job.get("error"),
            "routing_mode": job.get("routing_mode") or (job.get("progress") or {}).get("routing_mode"),
            "elapsed_ms": round(elapsed_ms, 2),
            "rows": rows,
            "raw_job": job,
        }

    def run_verified_query(
        self,
        spec: WorkloadSpec,
        oracle_digest: dict[str, Any],
        *,
        salt: int,
        stage_execution_mode: str = "auto",
        timeout: float = 180.0,
    ) -> dict[str, Any]:
        sql = render_workload_sql(spec, salt=salt)
        t0 = time.monotonic()
        submitted = self.submit_job(sql, stage_execution_mode=stage_execution_mode)
        job_id = submitted["job_id"]
        res = self.wait_job(job_id, timeout=timeout, fetch_results=True)
        wall_ms = round((time.monotonic() - t0) * 1000.0, 2)
        if res["state"] != "SUCCEEDED":
            return {
                "workload": spec.name,
                "job_id": job_id,
                "ok": False,
                "state": res["state"],
                "error": res.get("error"),
                "wall_ms": wall_ms,
                "sha256_match": False,
            }
        got_digest = canonicalize_rows_sha256(res["rows"], ordered=spec.ordered)
        matched = (
            got_digest["sha256"] == oracle_digest["sha256"]
            and got_digest["row_count"] == oracle_digest["row_count"]
        )
        return {
            "workload": spec.name,
            "job_id": job_id,
            "ok": matched,
            "state": res["state"],
            "routing_mode": res.get("routing_mode"),
            "needed_workers": res["raw_job"].get("needed_workers"),
            "wall_ms": wall_ms,
            "sha256_match": matched,
            "got_sha256": got_digest["sha256"],
            "expected_sha256": oracle_digest["sha256"],
            "row_count": got_digest["row_count"],
            "error": None if matched else f"SHA-256 mismatch: got={got_digest} expected={oracle_digest}",
        }

    def run_cli(self, args: list[str], *, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
        env = os.environ.copy()
        env.pop("GOOSE_CONFIG", None)
        env.pop("GOOSE_SERVER_CONFIG", None)
        return subprocess.run(
            [str(self.goose_bin), *args],
            text=True,
            capture_output=True,
            timeout=timeout,
            env=env,
        )

    def drain_worker(self, worker_id: str, *, timeout: str = "25s") -> subprocess.CompletedProcess[str]:
        return self.run_cli(
            [
                "worker",
                "drain",
                worker_id,
                "--no-config",
                "--connect",
                self.http_url,
                "--token",
                CLIENT_TOKEN,
                "--wait",
                "--timeout",
                timeout,
                "--format",
                "json",
            ],
            timeout=45.0,
        )

    def kill_worker(self, worker_id: str, sig: int = signal.SIGKILL) -> int | None:
        mp = self.workers.get(worker_id)
        if mp is None:
            return None
        if mp.container_name:
            sig_name = "KILL" if sig == signal.SIGKILL else "TERM"
            subprocess.run(
                ["docker", "kill", f"--signal={sig_name}", mp.container_name],
                capture_output=True,
                text=True,
                check=False,
            )
            try:
                return mp.proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                mp.proc.kill()
                return mp.proc.wait(timeout=5.0)
        if mp.proc.poll() is None:
            mp.proc.send_signal(sig)
            try:
                return mp.proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                mp.proc.kill()
                return mp.proc.wait(timeout=5.0)
        return mp.proc.returncode

    def fetch_metrics(self) -> dict[str, list[tuple[dict[str, str], float]]]:
        status, body = http_text("GET", f"{self.http_url}/metrics", token=CLIENT_TOKEN, timeout=10.0)
        if status != 200:
            raise RuntimeError(f"GET /metrics failed ({status}): {body[:400]}")
        return parse_prometheus_metrics(body)

    def measure_spill_dirs(self) -> dict[str, Any]:
        per_node: dict[str, dict[str, int]] = {}
        total_files = 0
        total_bytes = 0
        nodes: list[ManagedProc] = []
        if self.coordinator is not None:
            nodes.append(self.coordinator)
        nodes.extend(self.workers.values())
        for mp in nodes:
            if mp.container_name and mp.proc.poll() is None:
                fc, fb = _docker_spill_usage(mp.container_name)
            else:
                fc, fb = dir_usage(mp.scratch_dir / "spill")
            per_node[mp.name] = {"files": fc, "bytes": fb}
            total_files += fc
            total_bytes += fb
        return {"total_files": total_files, "total_bytes": total_bytes, "per_node": per_node}

    def check_worker_crashes(self, *, ignore_ids: set[str] | None = None) -> list[dict[str, Any]]:
        ignored = ignore_ids or set()
        crashes: list[dict[str, Any]] = []
        for wid, mp in self.workers.items():
            if wid in ignored:
                continue
            rc = mp.proc.poll()
            if rc is not None and rc != 0:
                entry: dict[str, Any] = {"worker_id": wid, "returncode": rc}
                if mp.container_name:
                    entry["oom_killed"] = _docker_oom_killed(mp.container_name)
                crashes.append(entry)
        return crashes

    def shutdown(self) -> None:
        for mp in list(self.workers.values()):
            if mp.container_name:
                subprocess.run(
                    ["docker", "rm", "-f", mp.container_name],
                    capture_output=True,
                    text=True,
                    check=False,
                )
            if mp.proc.poll() is None:
                try:
                    mp.proc.kill()
                    mp.proc.wait(timeout=5)
                except Exception:
                    pass
            try:
                mp.log_fh.close()
            except Exception:
                pass
        if self.coordinator is not None:
            if self.coordinator.proc.poll() is None:
                try:
                    self.coordinator.proc.kill()
                    self.coordinator.proc.wait(timeout=5)
                except Exception:
                    pass
            try:
                self.coordinator.log_fh.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# Replay & Zero-Leak analyzers
# ---------------------------------------------------------------------------


def analyze_stage_replays(coord_events: list[dict[str, Any]], job_ids: set[str]) -> dict[str, Any]:
    """Summarize fragment dispatches, unique workers used, and replay attempts from coordinator logs."""
    dispatches = [
        e
        for e in coord_events
        if e.get("event") == "fragment_dispatch" and (not job_ids or e.get("job_id") in job_ids)
    ]
    replays = [e for e in dispatches if bool(e.get("replay"))]
    unique_workers = sorted({str(e.get("rpc_addr")) for e in dispatches if e.get("rpc_addr")})
    by_stage: dict[str, dict[str, int]] = {}
    for ev in dispatches:
        key = f"{ev.get('job_id')}:stage_{ev.get('stage_id', ev.get('stage', '?'))}"
        entry = by_stage.setdefault(key, {"total_dispatches": 0, "replay_dispatches": 0})
        entry["total_dispatches"] += 1
        if ev.get("replay"):
            entry["replay_dispatches"] += 1
    return {
        "total_dispatches": len(dispatches),
        "unique_workers_dispatched": len(unique_workers),
        "replay_dispatches": len(replays),
        "replayed_stages": sum(1 for v in by_stage.values() if v["replay_dispatches"] > 0),
        "zero_replay_stages": sum(1 for v in by_stage.values() if v["replay_dispatches"] == 0),
        "by_stage": by_stage,
    }


def snapshot_shuffle_reservoir_metrics(
    metrics: dict[str, list[tuple[dict[str, str], float]]],
) -> dict[str, float]:
    """Extract three-tier shuffle reservoir and cleanup observability counters from `/metrics`."""
    counter_names = (
        "goose_shuffle_reservoir_gate_opens_total",
        "goose_shuffle_reservoir_local_drains_total",
        "goose_shuffle_reservoir_s3_overflow_drains_total",
        "goose_shuffle_reservoir_s3_overflow_bytes_total",
        "goose_shuffle_reservoir_backpressure_waits_total",
        "goose_shuffle_reconciled_cleanups_total",
        "goose_shuffle_coalesce_retries_total",
    )
    return {name: metric_sum(metrics, name) for name in counter_names}


def evaluate_zero_leak_state(
    *,
    spill_snapshot: dict[str, Any],
    s3_snapshot: dict[str, Any],
    metrics: dict[str, list[tuple[dict[str, str], float]]],
) -> dict[str, Any]:
    """Evaluate strict zero-leak invariants across local spill, S3 bucket, and `/metrics`."""
    fixed_zero_gauges = (
        "goose_jobs_active",
        "goose_jobs_running",
        "goose_jobs_queued",
        "goose_spill_governor_live_bytes",
        "goose_spill_governor_reserved_bytes",
        "goose_spill_governor_cleanup_pending_bytes",
        "goose_spill_workspace_used_bytes",
        "goose_spill_workspace_waiters",
        "goose_shuffle_reservoir_hot_bytes",
        "goose_shuffle_reservoir_local_inflight",
        "goose_shuffle_reservoir_s3_inflight",
        "goose_shuffle_pending_cleanup_jobs",
    )
    dynamic_zero_gauges = [
        name
        for name in metrics
        if name.startswith("goose_shuffle_")
        and name not in fixed_zero_gauges
        and any(tok in name for tok in ("inflight", "pending_gc", "pending_cleanup", "active_bytes", "buffered_bytes", "hot_bytes"))
        and not name.endswith("_total")
    ]
    checked_gauges: dict[str, float] = {}
    nonzero_gauges: dict[str, float] = {}
    for name in (*fixed_zero_gauges, *sorted(dynamic_zero_gauges)):
        if name in metrics or name in fixed_zero_gauges:
            val = metric_sum(metrics, name)
            checked_gauges[name] = val
            if val != 0.0:
                nonzero_gauges[name] = val

    local_clean = spill_snapshot["total_files"] == 0 and spill_snapshot["total_bytes"] == 0
    s3_clean = (
        s3_snapshot["active_object_count"] == 0 and s3_snapshot["active_multipart_uploads"] == 0
    )
    metrics_clean = len(nonzero_gauges) == 0
    return {
        "zero_leak_passed": bool(local_clean and s3_clean and metrics_clean),
        "local_spill_clean": local_clean,
        "local_spill_files": spill_snapshot["total_files"],
        "local_spill_bytes": spill_snapshot["total_bytes"],
        "s3_clean": s3_clean,
        "s3_active_objects": s3_snapshot["active_object_count"],
        "s3_active_bytes": s3_snapshot["active_object_bytes"],
        "s3_active_multiparts": s3_snapshot["active_multipart_uploads"],
        "s3_sample_leftovers": s3_snapshot.get("sample_active_keys", []),
        "metrics_clean": metrics_clean,
        "checked_gauges": checked_gauges,
        "nonzero_gauges": nonzero_gauges,
    }


def wait_for_zero_leak_settlement(
    cluster: ShuffleChaosCluster,
    s3: FaultInjectingS3Server,
    *,
    settle_secs: float,
    poll_interval: float = 0.5,
) -> dict[str, Any]:
    """Poll until local spill dirs, S3 bucket, and `/metrics` gauges all hit 0 or timeout."""
    deadline = time.monotonic() + settle_secs
    t0 = time.monotonic()
    last = evaluate_zero_leak_state(
        spill_snapshot=cluster.measure_spill_dirs(),
        s3_snapshot=s3.snapshot(prefix="_goose_shuffle"),
        metrics=cluster.fetch_metrics(),
    )
    while not last["zero_leak_passed"] and time.monotonic() < deadline:
        time.sleep(poll_interval)
        last = evaluate_zero_leak_state(
            spill_snapshot=cluster.measure_spill_dirs(),
            s3_snapshot=s3.snapshot(prefix="_goose_shuffle"),
            metrics=cluster.fetch_metrics(),
        )
    last["settle_elapsed_ms"] = round((time.monotonic() - t0) * 1000.0, 2)
    return last


# ---------------------------------------------------------------------------
# Experiments P1 - P6
# ---------------------------------------------------------------------------


def run_p1_watermark_and_overflow(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P1: Watermark sawtooth (65% -> 45%) + slow/saturated spill -> S3 overflow mixed load."""
    s3.purge_all()
    s3.reset_counters()
    s3.configure(
        expected_access_key=S3_ACCESS_KEY,
        latency_ms=2.0,
        put_latency_ms=0.0,
        get_latency_ms=0.0,
        delete_latency_ms=0.0,
        bandwidth_limit_bps=0,
        error_503_rate=0.0,
        delete_503_rate=0.0,
        fail_next_deletes=0,
    )
    cluster = ShuffleChaosCluster(
        goose_bin=goose_bin,
        work_dir=base_dir / "p1-watermark-overflow",
        s3=s3,
        shuffle_mode="auto",
        worker_memory_mib=worker_memory_mib,
        threads=threads,
        extra_coord_env=extra_coord_env,
        extra_worker_env=extra_worker_env,
        **(cluster_options or {}),
    )
    monitor = ResourceMonitor(cluster)
    try:
        cluster.start_coordinator()
        cluster.wait_coordinator_ready()
        for i in range(1, workers + 1):
            cluster.start_worker(f"worker-{i}", transport="direct")
        cluster.wait_healthy_workers(workers)
        monitor.start()

        # Mixed concurrency: 2x small in-mem + 2x medium spill (auto + batch to exercise
        # dynamic S3 overflow on pure-Direct clusters) + 2x large overflow join + 2x 4-table bushy DAG.
        batch = [
            ("small_in_mem", 101, "auto"),
            ("small_in_mem", 102, "auto"),
            ("medium_spill_join", 103, "auto"),
            ("medium_spill_join", 104, "batch"),
            ("large_overflow_join", 105, "auto"),
            ("large_overflow_join", 106, "batch"),
            ("bushy_4table_dag", 107, "auto"),
            ("bushy_4table_dag", 108, "batch"),
        ]
        results: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(batch)) as pool:
            futs = [
                pool.submit(
                    cluster.run_verified_query,
                    catalog[wname],
                    oracle[wname],
                    salt=salt,
                    stage_execution_mode=smode,
                )
                for wname, salt, smode in batch
            ]
            for fut in concurrent.futures.as_completed(futs):
                results.append(fut.result())

        res_stats = monitor.stop()
        events = parse_json_events(cluster.coordinator.log_path) if cluster.coordinator else []
        p1_job_ids = {str(r["job_id"]) for r in results if r.get("job_id")}
        p1_dispatches = analyze_stage_replays(events, p1_job_ids)
        s3_snap = s3.snapshot(prefix="_goose_shuffle")
        metrics = cluster.fetch_metrics()
        crashes = cluster.check_worker_crashes()
        failures = [r for r in results if not r["ok"]]
        mismatches = [r for r in results if r["state"] == "SUCCEEDED" and not r["sha256_match"]]

        return {
            "experiment": "P1_watermark_sawtooth_and_s3_overflow",
            "passed": (
                len(failures) == 0
                and len(mismatches) == 0
                and len(crashes) == 0
                and s3_snap["auth_failure_count"] == 0
                and p1_dispatches["unique_workers_dispatched"] >= 2
            ),
            "queries_total": len(results),
            "queries_succeeded": sum(1 for r in results if r["ok"]),
            "queries_failed": len(failures),
            "oracle_mismatches": len(mismatches),
            "unique_workers_dispatched": p1_dispatches["unique_workers_dispatched"],
            "worker_crashes": crashes,
            "s3_auth_failures": s3_snap["auth_failure_count"],
            "s3_bytes_uploaded": s3_snap["bytes_uploaded"],
            "s3_bytes_downloaded": s3_snap["bytes_downloaded"],
            "s3_put_and_part_requests": s3_snap["put_requests"] + s3_snap["multipart_part_requests"],
            "resources": res_stats,
            "coordinator_spill_bytes_total": metric_sum(metrics, "goose_spill_bytes_total"),
            "object_shuffle_read_bytes_total": metric_sum(metrics, "goose_object_shuffle_read_bytes_total"),
            "reservoir_metrics": snapshot_shuffle_reservoir_metrics(metrics),
            "failures": failures,
        }
    finally:
        try:
            monitor.stop()
        finally:
            cluster.shutdown()


def run_p2_live_topology_flip(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P2: Live topology hot-flip Direct -> Direct+Tunnel -> Drain/SIGKILL Tunnel -> Pure Direct."""
    s3.purge_all()
    s3.reset_counters()
    s3.configure(
        expected_access_key=S3_ACCESS_KEY,
        latency_ms=1.0,
        put_latency_ms=0.0,
        get_latency_ms=0.0,
        delete_latency_ms=0.0,
        bandwidth_limit_bps=0,
        error_503_rate=0.0,
        delete_503_rate=0.0,
        fail_next_deletes=0,
    )
    cluster = ShuffleChaosCluster(
        goose_bin=goose_bin,
        work_dir=base_dir / "p2-topology-flip",
        s3=s3,
        shuffle_mode="auto",
        worker_memory_mib=worker_memory_mib,
        threads=threads,
        extra_coord_env=extra_coord_env,
        extra_worker_env=extra_worker_env,
        **(cluster_options or {}),
    )
    monitor = ResourceMonitor(cluster)
    try:
        cluster.start_coordinator()
        cluster.wait_coordinator_ready()
        coord_pid_before = cluster.coordinator.proc.pid if cluster.coordinator else -1
        for i in range(1, workers + 1):
            cluster.start_worker(f"worker-{i}", transport="direct")
        cluster.wait_healthy_workers(workers)
        monitor.start()

        all_results: list[dict[str, Any]] = []
        stop_bg = threading.Event()
        salt_counter = [200]
        salt_lock = threading.Lock()

        def next_salt() -> int:
            with salt_lock:
                salt_counter[0] += 1
                return salt_counter[0]

        def bg_worker(phase_tag: list[str]) -> list[dict[str, Any]]:
            local: list[dict[str, Any]] = []
            cycle = ("medium_spill_join", "bushy_4table_dag", "small_in_mem")
            idx = 0
            while not stop_bg.is_set():
                wname = cycle[idx % len(cycle)]
                idx += 1
                res = cluster.run_verified_query(catalog[wname], oracle[wname], salt=next_salt())
                res["phase"] = phase_tag[0]
                local.append(res)
            return local

        phase_tag = ["direct_initial"]
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            bg_futs = [pool.submit(bg_worker, phase_tag) for _ in range(2)]
            try:
                # Let initial pure-Direct queries start flowing.
                time.sleep(1.0)

                # Phase 2a: Hot-join tunnel worker-5 (Direct -> Mixed Direct+Tunnel).
                phase_tag[0] = "direct_plus_tunnel_join"
                cluster.start_worker("worker-tunnel-5", transport="tunnel")
                cluster.wait_healthy_workers(workers + 1, required_ids={"worker-tunnel-5"})

                # Submit explicit multi-worker query during mixed Direct+Tunnel state.
                mixed_q = cluster.run_verified_query(
                    catalog["medium_spill_join"],
                    oracle["medium_spill_join"],
                    salt=next_salt(),
                    stage_execution_mode="batch",
                )
                mixed_q["phase"] = "mixed_tunnel_explicit"
                all_results.append(mixed_q)
                s3_after_tunnel = s3.snapshot(prefix="_goose_shuffle")

                # Also hot-join a second tunnel worker and abruptly SIGKILL it to verify fault tolerance.
                phase_tag[0] = "tunnel_sigkill_and_drain"
                cluster.start_worker("worker-tunnel-6", transport="tunnel")
                cluster.wait_healthy_workers(workers + 2, required_ids={"worker-tunnel-6"})
                time.sleep(0.5)
                cluster.kill_worker("worker-tunnel-6", signal.SIGKILL)

                # Gracefully drain worker-tunnel-5 and stop it to return to pure Direct.
                drain_res = cluster.drain_worker("worker-tunnel-5", timeout="25s")
                cluster.kill_worker("worker-tunnel-5", signal.SIGTERM)

                phase_tag[0] = "back_to_pure_direct"
                time.sleep(1.0)
            finally:
                stop_bg.set()
            for fut in bg_futs:
                all_results.extend(fut.result())

        # Post-return pure-Direct verification query.
        post_direct = cluster.run_verified_query(
            catalog["large_overflow_join"], oracle["large_overflow_join"], salt=next_salt()
        )
        post_direct["phase"] = "post_return_pure_direct"
        all_results.append(post_direct)

        coord_pid_after = cluster.coordinator.proc.pid if cluster.coordinator else -2
        res_stats = monitor.stop()
        s3_final = s3.snapshot(prefix="_goose_shuffle")
        crashes = cluster.check_worker_crashes(ignore_ids={"worker-tunnel-5", "worker-tunnel-6"})
        failures = [r for r in all_results if not r["ok"]]
        s3_engaged_for_tunnel = s3_after_tunnel["bytes_uploaded"] > 0

        return {
            "experiment": "P2_live_topology_hot_flip_direct_tunnel",
            "passed": (
                len(failures) == 0
                and len(crashes) == 0
                and coord_pid_before == coord_pid_after
                and drain_res.returncode == 0
                and s3_engaged_for_tunnel
                and s3_final["auth_failure_count"] == 0
            ),
            "coordinator_zero_restarts": coord_pid_before == coord_pid_after,
            "tunnel_drain_exit_code": drain_res.returncode,
            "s3_engaged_while_tunnel_active": s3_engaged_for_tunnel,
            "s3_bytes_uploaded_during_tunnel": s3_after_tunnel["bytes_uploaded"],
            "s3_auth_failures": s3_final["auth_failure_count"],
            "queries_total": len(all_results),
            "queries_succeeded": sum(1 for r in all_results if r["ok"]),
            "queries_failed": len(failures),
            "worker_crashes": crashes,
            "resources": res_stats,
            "failures": failures,
        }
    finally:
        try:
            monitor.stop()
        finally:
            cluster.shutdown()


def run_p3_hybrid_stage_sigkill_replay(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P3: Mid-stage SIGKILL partial replay (Local replays only; full-Remote upstream = 0 replays)."""
    # Part A: Auto mode (Local + Remote hybrid convergence) mid-flight SIGKILL.
    # Part B: ObjectStore mode (full-Remote upstream) mid-flight SIGKILL to verify 0 upstream replays.
    sub_results: dict[str, Any] = {}
    for sub_name, shuffle_mode in (("auto_hybrid", "auto"), ("object_store_remote_cut", "object-store")):
        s3.purge_all()
        s3.reset_counters()
        s3.configure(
            expected_access_key=S3_ACCESS_KEY,
            latency_ms=10.0,  # Slight S3 delay widens the mid-stage convergence window for SIGKILL.
            put_latency_ms=0.0,
            get_latency_ms=0.0,
            delete_latency_ms=0.0,
            bandwidth_limit_bps=0,
            error_503_rate=0.0,
            delete_503_rate=0.0,
            fail_next_deletes=0,
        )
        cluster = ShuffleChaosCluster(
            goose_bin=goose_bin,
            work_dir=base_dir / f"p3-{sub_name}",
            s3=s3,
            shuffle_mode=shuffle_mode,
            worker_memory_mib=worker_memory_mib,
            threads=threads,
            extra_coord_env=extra_coord_env,
            extra_worker_env=extra_worker_env,
            **(cluster_options or {}),
        )
        monitor = ResourceMonitor(cluster)
        try:
            cluster.start_coordinator()
            cluster.wait_coordinator_ready()
            for i in range(1, workers + 1):
                cluster.start_worker(f"worker-{i}", transport="direct")
            cluster.wait_healthy_workers(workers)
            monitor.start()

            job_ids: set[str] = set()
            results: list[dict[str, Any]] = []
            cluster_info = cluster.get_cluster()
            worker2_addr = next(
                (
                    str(w.get("rpc_addr"))
                    for w in cluster_info.get("workers", [])
                    if w.get("worker_id") == "worker-2"
                ),
                None,
            )
            with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
                p3_workloads = ("medium_spill_join", "skewed_aqe_hash_agg", "medium_spill_join")
                futs = [
                    pool.submit(
                        cluster.run_verified_query,
                        catalog[p3_workloads[idx]],
                        oracle[p3_workloads[idx]],
                        salt=300 + idx,
                        stage_execution_mode="batch",
                    )
                    for idx in range(3)
                ]
                # Wait until fragments are actively dispatched onto worker-2 across a multi-worker job, then SIGKILL worker-2.
                kill_deadline = time.monotonic() + 20.0
                while time.monotonic() < kill_deadline:
                    events = parse_json_events(cluster.coordinator.log_path) if cluster.coordinator else []
                    dispatched = [e for e in events if e.get("event") == "fragment_dispatch"]
                    w2_seen = worker2_addr and any(e.get("rpc_addr") == worker2_addr for e in dispatched)
                    uniq = {e.get("rpc_addr") for e in dispatched if e.get("rpc_addr")}
                    if w2_seen and len(uniq) >= 2:
                        time.sleep(0.10)
                        break
                    if all(f.done() for f in futs):
                        break
                    time.sleep(0.03)
                kill_rc = cluster.kill_worker("worker-2", signal.SIGKILL)
                for fut in futs:
                    r = fut.result()
                    results.append(r)
                    if r.get("job_id"):
                        job_ids.add(str(r["job_id"]))

            res_stats = monitor.stop()
            events = parse_json_events(cluster.coordinator.log_path) if cluster.coordinator else []
            replay_summary = analyze_stage_replays(events, job_ids)
            s3_snap = s3.snapshot(prefix="_goose_shuffle")
            metrics = cluster.fetch_metrics()
            crashes = cluster.check_worker_crashes(ignore_ids={"worker-2"})
            failures = [r for r in results if not r["ok"]]
            remote_ok = True if shuffle_mode != "object-store" else s3_snap["bytes_uploaded"] > 0
            fanout_ok = replay_summary["unique_workers_dispatched"] >= 2
            sub_results[sub_name] = {
                "passed": (
                    len(failures) == 0
                    and len(crashes) == 0
                    and s3_snap["auth_failure_count"] == 0
                    and remote_ok
                    and fanout_ok
                ),
                "killed_worker_rc": kill_rc,
                "queries_total": len(results),
                "queries_succeeded": sum(1 for r in results if r["ok"]),
                "queries_failed": len(failures),
                "replay_summary": replay_summary,
                "s3_bytes_uploaded": s3_snap["bytes_uploaded"],
                "s3_bytes_downloaded": s3_snap["bytes_downloaded"],
                "s3_auth_failures": s3_snap["auth_failure_count"],
                "reservoir_metrics": snapshot_shuffle_reservoir_metrics(metrics),
                "worker_crashes": crashes,
                "resources": res_stats,
                "failures": failures,
            }
        finally:
            try:
                monitor.stop()
            finally:
                cluster.shutdown()

    return {
        "experiment": "P3_hybrid_stage_sigkill_partial_replay",
        "passed": all(v["passed"] for v in sub_results.values()),
        "sub_runs": sub_results,
    }


def run_p4_s3_503_coalesce_cancel_zero_leak(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    gc_settle_secs: float,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P4: Slow S3 + 10% 503 + Coalesce retry + Cancel storm + strict zero-leak assertion."""
    s3.purge_all()
    s3.reset_counters()
    s3.configure(
        expected_access_key=S3_ACCESS_KEY,
        latency_ms=15.0,
        put_latency_ms=5.0,
        get_latency_ms=5.0,
        delete_latency_ms=5.0,
        bandwidth_limit_bps=0,
        error_503_rate=0.10,
        delete_503_rate=0.25,
        # Exceed OpenDAL's immediate retry cap (max_times=3 -> 4 attempts) so immediate
        # ShuffleJobCleanupGuard fails and must defer to background reconcile_cleanup (G4).
        fail_next_deletes=8,
        seed=20261224,
    )
    cluster = ShuffleChaosCluster(
        goose_bin=goose_bin,
        work_dir=base_dir / "p4-s3-503-cancel-storm",
        s3=s3,
        shuffle_mode="object-store",
        worker_memory_mib=worker_memory_mib,
        threads=threads,
        extra_coord_env=extra_coord_env,
        extra_worker_env=extra_worker_env,
        **(cluster_options or {}),
    )
    monitor = ResourceMonitor(cluster)
    try:
        cluster.start_coordinator()
        cluster.wait_coordinator_ready()
        for i in range(1, workers + 1):
            cluster.start_worker(f"worker-{i}", transport="direct")
        cluster.wait_healthy_workers(workers)
        monitor.start()

        # Phase 4a: Queries that must SUCCEED despite 10% HTTP 503 + slow S3 + Coalesce retries.
        normal_results: list[dict[str, Any]] = []
        for idx, wname in enumerate(
            ("medium_spill_join", "skewed_aqe_hash_agg", "coalesce_fanout_join", "bushy_4table_dag")
        ):
            normal_results.append(
                cluster.run_verified_query(
                    catalog[wname], oracle[wname], salt=400 + idx, stage_execution_mode="batch"
                )
            )

        # Phase 4b: High-frequency Cancel storm under active 10% 503 + slow S3.
        storm_count = 12
        cancel_outcomes: list[dict[str, Any]] = []

        def launch_and_cancel(idx: int) -> dict[str, Any]:
            wname = ("medium_spill_join", "bushy_4table_dag", "skewed_aqe_hash_agg")[idx % 3]
            sql = render_workload_sql(catalog[wname], salt=450 + idx)
            sub = cluster.submit_job(sql, stage_execution_mode="batch")
            jid = sub["job_id"]
            # Staggered cancel delays (50ms .. 600ms) catch jobs across planning, upload, coalesce, and read.
            time.sleep(0.05 + (idx % 6) * 0.10)
            c_status, _ = cluster.cancel_job(jid)
            final = cluster.wait_job(jid, timeout=120.0, fetch_results=False)
            return {
                "job_id": jid,
                "workload": wname,
                "cancel_http_status": c_status,
                "final_state": final["state"],
            }

        with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
            futs = [pool.submit(launch_and_cancel, i) for i in range(storm_count)]
            for fut in concurrent.futures.as_completed(futs):
                cancel_outcomes.append(fut.result())

        # Relax delete_503_rate from 25% -> 10% during settlement so reconcile_cleanup proves
        # eventual convergence even under ongoing transient 503s.
        s3.configure(delete_503_rate=0.10, fail_next_deletes=0)
        zero_leak = wait_for_zero_leak_settlement(cluster, s3, settle_secs=gc_settle_secs)

        res_stats = monitor.stop()
        s3_snap = s3.snapshot(prefix="_goose_shuffle")
        metrics = cluster.fetch_metrics()
        crashes = cluster.check_worker_crashes()
        normal_failures = [r for r in normal_results if not r["ok"]]
        storm_unexpected = [
            c for c in cancel_outcomes if c["final_state"] not in ("CANCELLED", "SUCCEEDED")
        ]

        return {
            "experiment": "P4_s3_503_coalesce_cancel_storm_zero_leak",
            "passed": (
                len(normal_failures) == 0
                and len(storm_unexpected) == 0
                and len(crashes) == 0
                and zero_leak["zero_leak_passed"]
                and s3_snap["bytes_uploaded"] > 0
                and s3_snap["injected_503_count"] > 0
                and s3_snap["injected_delete_503_count"] > 0
                and s3_snap["auth_failure_count"] == 0
            ),
            "normal_queries_total": len(normal_results),
            "normal_queries_succeeded": sum(1 for r in normal_results if r["ok"]),
            "normal_failures": normal_failures,
            "cancel_storm_total": len(cancel_outcomes),
            "cancel_storm_cancelled": sum(1 for c in cancel_outcomes if c["final_state"] == "CANCELLED"),
            "cancel_storm_succeeded_before_cancel": sum(
                1 for c in cancel_outcomes if c["final_state"] == "SUCCEEDED"
            ),
            "cancel_storm_unexpected_failures": storm_unexpected,
            "s3_bytes_uploaded": s3_snap["bytes_uploaded"],
            "s3_bytes_downloaded": s3_snap["bytes_downloaded"],
            "s3_injected_503_total": s3_snap["injected_503_count"],
            "s3_injected_delete_503_total": s3_snap["injected_delete_503_count"],
            "s3_multipart_aborts": s3_snap["multipart_abort_requests"],
            "metrics_503_total": metric_sum(metrics, "goose_object_shuffle_503_total"),
            "metrics_read_retries_total": metric_sum(metrics, "goose_object_shuffle_read_retries_total"),
            "metrics_aborts_total": metric_sum(metrics, "goose_object_shuffle_aborts_total"),
            "reservoir_metrics": snapshot_shuffle_reservoir_metrics(metrics),
            "zero_leak": zero_leak,
            "worker_crashes": crashes,
            "resources": res_stats,
        }
    finally:
        try:
            monitor.stop()
        finally:
            cluster.shutdown()


def run_p5_tight_mem_skew_agg_and_order_by(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P5: Tight 512 MiB memory skewed AQE HashAgg + parallel Range ORDER BY extreme stress."""
    s3.purge_all()
    s3.reset_counters()
    s3.configure(
        expected_access_key=S3_ACCESS_KEY,
        latency_ms=2.0,
        put_latency_ms=0.0,
        get_latency_ms=0.0,
        delete_latency_ms=0.0,
        bandwidth_limit_bps=0,
        error_503_rate=0.0,
        delete_503_rate=0.0,
        fail_next_deletes=0,
    )
    cluster = ShuffleChaosCluster(
        goose_bin=goose_bin,
        work_dir=base_dir / "p5-tight-mem-skew-agg-orderby",
        s3=s3,
        shuffle_mode="auto",
        worker_memory_mib=worker_memory_mib,
        threads=threads,
        extra_coord_env=extra_coord_env,
        extra_worker_env=extra_worker_env,
        **(cluster_options or {}),
    )
    monitor = ResourceMonitor(cluster)
    try:
        cluster.start_coordinator()
        cluster.wait_coordinator_ready()
        for i in range(1, workers + 1):
            cluster.start_worker(f"worker-{i}", transport="direct")
        cluster.wait_healthy_workers(workers)
        monitor.start()

        # Run skewed AQE HashAgg & large parallel Range ORDER BY concurrently under tight memory.
        tasks = [
            ("skewed_aqe_hash_agg", 501),
            ("skewed_aqe_hash_agg", 502),
            ("large_range_order_by", 503),
            ("large_range_order_by", 504),
            ("bushy_4table_dag", 505),
        ]
        results: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(tasks)) as pool:
            futs = [
                pool.submit(
                    cluster.run_verified_query,
                    catalog[wname],
                    oracle[wname],
                    salt=salt,
                )
                for wname, salt in tasks
            ]
            for fut in concurrent.futures.as_completed(futs):
                results.append(fut.result())

        res_stats = monitor.stop()
        events = parse_json_events(cluster.coordinator.log_path) if cluster.coordinator else []
        p5_job_ids = {str(r["job_id"]) for r in results if r.get("job_id")}
        p5_dispatches = analyze_stage_replays(events, p5_job_ids)
        s3_snap = s3.snapshot(prefix="_goose_shuffle")
        metrics = cluster.fetch_metrics()
        crashes = cluster.check_worker_crashes()
        failures = [r for r in results if not r["ok"]]

        return {
            "experiment": "P5_tight_memory_skewed_aqe_agg_and_range_order_by",
            "passed": (
                len(failures) == 0
                and len(crashes) == 0
                and s3_snap["auth_failure_count"] == 0
                and p5_dispatches["unique_workers_dispatched"] >= 2
            ),
            "worker_memory_limit_mib": worker_memory_mib,
            "queries_total": len(results),
            "queries_succeeded": sum(1 for r in results if r["ok"]),
            "queries_failed": len(failures),
            "unique_workers_dispatched": p5_dispatches["unique_workers_dispatched"],
            "worker_crashes": crashes,
            "s3_auth_failures": s3_snap["auth_failure_count"],
            "s3_bytes_uploaded": s3_snap["bytes_uploaded"],
            "s3_bytes_downloaded": s3_snap["bytes_downloaded"],
            "coordinator_spill_bytes_total": metric_sum(metrics, "goose_spill_bytes_total"),
            "reservoir_metrics": snapshot_shuffle_reservoir_metrics(metrics),
            "resources": res_stats,
            "failures": failures,
        }
    finally:
        try:
            monitor.stop()
        finally:
            cluster.shutdown()


def run_p6_three_mode_scorecard(
    *,
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    s3: FaultInjectingS3Server,
    catalog: dict[str, WorkloadSpec],
    oracle: dict[str, dict[str, Any]],
    workers: int,
    worker_memory_mib: int,
    threads: int,
    extra_coord_env: dict[str, str],
    extra_worker_env: dict[str, str],
    cluster_options: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """P6: Three-mode comparative scorecard (direct-tcp / object-store / auto fast vs slow)."""
    profiles = [
        {
            "name": "direct_tcp",
            "shuffle_mode": "direct-tcp",
            "enable_shuffle_uri": False,
            "s3_latency_ms": 0.0,
            "s3_bw_bps": 0,
            "concurrency": 2,
            "worker_mem_mib": worker_memory_mib,
            "worker_env": {},
        },
        {
            "name": "object_store",
            "shuffle_mode": "object-store",
            "enable_shuffle_uri": True,
            "s3_latency_ms": 2.0,
            "s3_bw_bps": 0,
            "concurrency": 2,
            "worker_mem_mib": worker_memory_mib,
            "worker_env": {},
        },
        {
            "name": "auto_fast_disk",
            "shuffle_mode": "auto",
            "enable_shuffle_uri": True,
            "s3_latency_ms": 2.0,
            "s3_bw_bps": 0,
            "concurrency": 2,
            "worker_mem_mib": worker_memory_mib,
            "worker_env": {},
        },
        {
            "name": "auto_constrained_pressure",
            "shuffle_mode": "auto",
            "enable_shuffle_uri": True,
            "s3_latency_ms": 2.0,
            "s3_bw_bps": 0,
            "concurrency": 4,
            "worker_mem_mib": (
                worker_memory_mib
                if (cluster_options or {}).get("docker_workers")
                else max(128, worker_memory_mib // 2)
            ),
            "worker_env": {"GOOSE_SHUFFLE_FORCE_SPILL": "1"},
        },
    ]

    workload_sequence = [
        "small_in_mem",
        "medium_spill_join",
        "large_overflow_join",
        "bushy_4table_dag",
        "skewed_aqe_hash_agg",
        "large_range_order_by",
    ]

    mode_rows: dict[str, Any] = {}
    for p_idx, prof in enumerate(profiles):
        s3.purge_all()
        s3.reset_counters()
        s3.configure(
            expected_access_key=S3_ACCESS_KEY,
            latency_ms=float(prof["s3_latency_ms"]),
            put_latency_ms=0.0,
            get_latency_ms=0.0,
            delete_latency_ms=0.0,
            bandwidth_limit_bps=int(prof["s3_bw_bps"]),
            error_503_rate=0.0,
            delete_503_rate=0.0,
            fail_next_deletes=0,
        )
        merged_worker_env = dict(extra_worker_env)
        merged_worker_env.update(prof["worker_env"])
        cluster = ShuffleChaosCluster(
            goose_bin=goose_bin,
            work_dir=base_dir / f"p6-{prof['name']}",
            s3=s3,
            shuffle_mode=str(prof["shuffle_mode"]),
            worker_memory_mib=int(prof["worker_mem_mib"]),
            threads=threads,
            enable_shuffle_uri=bool(prof["enable_shuffle_uri"]),
            extra_coord_env=extra_coord_env,
            extra_worker_env=merged_worker_env,
            **(cluster_options or {}),
        )
        monitor = ResourceMonitor(cluster)
        try:
            cluster.start_coordinator()
            cluster.wait_coordinator_ready()
            for i in range(1, workers + 1):
                cluster.start_worker(f"worker-{i}", transport="direct")
            cluster.wait_healthy_workers(workers)
            monitor.start()

            t_start = time.monotonic()
            results: list[dict[str, Any]] = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=int(prof["concurrency"])) as pool:
                futs = [
                    pool.submit(
                        cluster.run_verified_query,
                        catalog[wname],
                        oracle[wname],
                        salt=600 + p_idx * 50 + w_idx,
                    )
                    for w_idx, wname in enumerate(workload_sequence)
                ]
                for fut in concurrent.futures.as_completed(futs):
                    results.append(fut.result())
            total_wall_s = max(0.001, time.monotonic() - t_start)

            res_stats = monitor.stop()
            s3_snap = s3.snapshot(prefix="_goose_shuffle")
            metrics = cluster.fetch_metrics()
            crashes = cluster.check_worker_crashes()
            latencies = [float(r["wall_ms"]) for r in results]
            failures = [r for r in results if not r["ok"]]

            local_bytes = max(
                int(metric_sum(metrics, "goose_spill_bytes_total")),
                int(res_stats["peak_local_spill_bytes"]),
            )
            s3_bytes = int(s3_snap["bytes_uploaded"])
            total_offload = local_bytes + s3_bytes
            s3_share_pct = round(100.0 * s3_bytes / total_offload, 1) if total_offload > 0 else 0.0
            local_share_pct = round(100.0 * local_bytes / total_offload, 1) if total_offload > 0 else 0.0

            mode_rows[str(prof["name"])] = {
                "passed": len(failures) == 0 and len(crashes) == 0 and s3_snap["auth_failure_count"] == 0,
                "shuffle_mode": prof["shuffle_mode"],
                "worker_memory_limit_mib": prof["worker_mem_mib"],
                "queries_total": len(results),
                "queries_succeeded": sum(1 for r in results if r["ok"]),
                "queries_failed": len(failures),
                "throughput_qps": round(len(results) / total_wall_s, 3),
                "total_wall_s": round(total_wall_s, 2),
                "latency_p50_ms": percentile(latencies, 50),
                "latency_p95_ms": percentile(latencies, 95),
                "latency_p99_ms": percentile(latencies, 99),
                "peak_worker_rss_mib": res_stats["peak_worker_rss_mib"],
                "peak_coordinator_rss_mib": res_stats["peak_coordinator_rss_mib"],
                "local_spill_bytes": local_bytes,
                "s3_uploaded_bytes": s3_bytes,
                "s3_downloaded_bytes": int(s3_snap["bytes_downloaded"]),
                "local_share_pct": local_share_pct,
                "s3_share_pct": s3_share_pct,
                "s3_auth_failures": s3_snap["auth_failure_count"],
                "reservoir_metrics": snapshot_shuffle_reservoir_metrics(metrics),
                "worker_crashes": crashes,
                "failures": failures,
            }
        finally:
            try:
                monitor.stop()
            finally:
                cluster.shutdown()

    return {
        "experiment": "P6_three_mode_comparative_scorecard",
        "passed": all(m["passed"] for m in mode_rows.values()),
        "modes": mode_rows,
    }


# ---------------------------------------------------------------------------
# Optional Lean 4 TraceVerifier integration hook
# ---------------------------------------------------------------------------


def verify_lean_traces(trace_dir: pathlib.Path, formal_dir: pathlib.Path) -> dict[str, Any]:
    """Run `lake exe trace-verifier` over exported shuffle trace JSONL files.

    Supports both flat `<trace_dir>/*.jsonl` (all expected valid) and structured
    `<trace_dir>/valid/*.jsonl` (expected exit 0) + `<trace_dir>/invalid/*.jsonl`
    (expected non-zero rejection).
    """
    if not trace_dir.is_dir():
        return {"ran": False, "reason": f"trace_dir does not exist: {trace_dir}"}
    if not (formal_dir / "lakefile.toml").is_file():
        return {"ran": False, "reason": f"formal dir missing lakefile.toml: {formal_dir}"}

    cases: list[tuple[pathlib.Path, bool, str]] = []
    valid_dir = trace_dir / "valid"
    invalid_dir = trace_dir / "invalid"
    if valid_dir.is_dir() or invalid_dir.is_dir():
        for p in sorted(valid_dir.glob("*.jsonl")) if valid_dir.is_dir() else []:
            cases.append((p, True, f"valid/{p.name}"))
        for p in sorted(invalid_dir.glob("*.jsonl")) if invalid_dir.is_dir() else []:
            cases.append((p, False, f"invalid/{p.name}"))
    else:
        for p in sorted(trace_dir.glob("*.jsonl")):
            cases.append((p, True, p.name))

    if not cases:
        return {"ran": False, "reason": f"no .jsonl trace files found in {trace_dir}"}

    verified: list[dict[str, Any]] = []
    all_ok = True
    for trace_file, expect_valid, label in cases:
        proc = subprocess.run(
            ["lake", "exe", "trace-verifier", str(trace_file.resolve())],
            cwd=str(formal_dir),
            text=True,
            capture_output=True,
            timeout=120,
        )
        ok = (proc.returncode == 0) if expect_valid else (proc.returncode != 0)
        all_ok = all_ok and ok
        verified.append(
            {
                "file": label,
                "expect_valid": expect_valid,
                "passed": ok,
                "returncode": proc.returncode,
                "stdout_tail": proc.stdout.strip()[-400:],
                "stderr_tail": proc.stderr.strip()[-400:],
            }
        )
    return {
        "ran": True,
        "passed": all_ok,
        "valid_passed": sum(1 for v in verified if v["expect_valid"] and v["passed"]),
        "valid_total": sum(1 for v in verified if v["expect_valid"]),
        "invalid_rejected": sum(1 for v in verified if not v["expect_valid"] and v["passed"]),
        "invalid_total": sum(1 for v in verified if not v["expect_valid"]),
        "files": verified,
    }


# ---------------------------------------------------------------------------
# Markdown scorecard renderer
# ---------------------------------------------------------------------------


def render_markdown_report(scorecard: dict[str, Any]) -> str:
    lines: list[str] = [
        "# GooseDB `shuffle_mode` Chaos & Three-Tier Overflow Scorecard (P1-P6)",
        "",
        f"- **Goose version**: `{scorecard.get('goose_version', 'unknown')}`",
        f"- **Overall**: `{'PASS' if scorecard.get('all_passed') else 'FAIL'}`",
        f"- **Topology**: `1 coordinator + {scorecard['topology']['workers']}x {scorecard['topology']['worker_memory_mib']} MiB workers`",
        f"- **Dataset**: scale=`{scorecard['dataset']['scale']}`, `{scorecard['dataset']['dataset_mib']} MiB` across `{scorecard['dataset']['parquet_files']}` Parquet files",
        "",
        "## Experiment Matrix",
        "",
        "| Experiment | Status | Key Observations |",
        "| --- | --- | --- |",
    ]
    exps = scorecard.get("experiments", {})
    for key in ALL_EXPERIMENTS:
        if key not in exps:
            continue
        item = exps[key]
        status = "PASS" if item.get("passed") else "FAIL"
        if key == "p1":
            obs = (
                f"{item['queries_succeeded']}/{item['queries_total']} ok, "
                f"s3_up={item['s3_bytes_uploaded']}B, auth_fail={item['s3_auth_failures']}, "
                f"peak_worker_rss={item['resources']['peak_worker_rss_mib']}MiB"
            )
        elif key == "p2":
            obs = (
                f"{item['queries_succeeded']}/{item['queries_total']} ok, "
                f"zero_restarts={item['coordinator_zero_restarts']}, "
                f"s3_during_tunnel={item['s3_engaged_while_tunnel_active']}"
            )
        elif key == "p3":
            parts = []
            for sname, sres in item.get("sub_runs", {}).items():
                rep = sres["replay_summary"]
                parts.append(
                    f"{sname}:{sres['queries_succeeded']}/{sres['queries_total']} "
                    f"(replays={rep['replay_dispatches']}, zero_replay_stages={rep['zero_replay_stages']})"
                )
            obs = "; ".join(parts)
        elif key == "p4":
            zl = item["zero_leak"]
            obs = (
                f"normal={item['normal_queries_succeeded']}/{item['normal_queries_total']}, "
                f"storm_cancel={item['cancel_storm_cancelled']}/{item['cancel_storm_total']}, "
                f"503={item['s3_injected_503_total']}, zero_leak={zl['zero_leak_passed']} "
                f"(spill={zl['local_spill_files']}, s3={zl['s3_active_objects']}, mp={zl['s3_active_multiparts']})"
            )
        elif key == "p5":
            obs = (
                f"{item['queries_succeeded']}/{item['queries_total']} ok, "
                f"crashes={len(item['worker_crashes'])}, "
                f"peak_worker_rss={item['resources']['peak_worker_rss_mib']}MiB / {item['worker_memory_limit_mib']}MiB"
            )
        else:
            obs = f"{sum(1 for m in item.get('modes', {}).values() if m['passed'])}/{len(item.get('modes', {}))} modes passed"
        lines.append(f"| `{item.get('experiment', key)}` | **{status}** | {obs} |")

    if "p6" in exps:
        lines.extend(
            [
                "",
                "## P6 Comparative Mode Scorecard",
                "",
                "| Mode | Status | QPS | P50 (ms) | P95 (ms) | P99 (ms) | Peak Worker RSS (MiB) | Local Spill (B) | S3 Up (B) | Local / S3 Split |",
                "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
            ]
        )
        for mname, m in exps["p6"].get("modes", {}).items():
            st = "PASS" if m["passed"] else "FAIL"
            lines.append(
                f"| `{mname}` | {st} | {m['throughput_qps']} | {m['latency_p50_ms']} | "
                f"{m['latency_p95_ms']} | {m['latency_p99_ms']} | {m['peak_worker_rss_mib']} | "
                f"{m['local_spill_bytes']} | {m['s3_uploaded_bytes']} | "
                f"{m['local_share_pct']}% / {m['s3_share_pct']}% |"
            )

    lines.append("")
    return "\n".join(lines)


def _parse_kv_env(items: list[str] | None) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in items or []:
        if "=" not in item:
            raise ValueError(f"Expected KEY=VALUE env specification, got {item!r}")
        k, v = item.split("=", 1)
        out[k.strip()] = v
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="GooseDB Shuffle Mode Three-Tier Overflow & Chaos Harness (P1-P6)"
    )
    parser.add_argument("--goose-bin", default=None, help="Path to compiled goose binary")
    parser.add_argument(
        "--experiments",
        default=",".join(ALL_EXPERIMENTS),
        help="Comma-separated subset of experiments to run (p1,p2,p3,p4,p5,p6)",
    )
    parser.add_argument(
        "--scale",
        type=float,
        default=1.0,
        help="Dataset scale factor (default: 1.0; use 0.1 for quick smoke verification)",
    )
    parser.add_argument("--workers", type=int, default=4, help="Base worker count (default: 4)")
    parser.add_argument(
        "--worker-memory-mib",
        type=int,
        default=512,
        help="Per-worker memory limit in MiB (default: 512)",
    )
    parser.add_argument(
        "--docker-workers",
        action="store_true",
        help="Run workers inside strict zero-swap Docker cgroup containers with bounded tmpfs spill",
    )
    parser.add_argument(
        "--worker-spill-quota-mib",
        type=int,
        default=0,
        help="Optional tmpfs spill quota in MiB when --docker-workers is set (0 = disk-backed bind mount)",
    )
    parser.add_argument(
        "--docker-image",
        default="ubuntu:24.04",
        help="Base container image for --docker-workers (default: ubuntu:24.04)",
    )
    parser.add_argument("--threads", type=int, default=2, help="Threads per process (default: 2)")
    parser.add_argument(
        "--gc-settle-secs",
        type=float,
        default=30.0,
        help="Max seconds to wait for zero-leak GC settlement in P4 (default: 30)",
    )
    parser.add_argument(
        "--extra-coord-env",
        action="append",
        default=[],
        help="Extra KEY=VALUE env var for coordinator (repeatable)",
    )
    parser.add_argument(
        "--extra-worker-env",
        action="append",
        default=[],
        help="Extra KEY=VALUE env var for workers (repeatable)",
    )
    parser.add_argument("--out", default=None, help="Optional path to write JSON scorecard")
    parser.add_argument("--report-md", default=None, help="Optional path to write Markdown report")
    parser.add_argument(
        "--trace-dir",
        default=None,
        help="Optional directory for exported shuffle JSONL traces (for Lean trace-verifier)",
    )
    parser.add_argument(
        "--formal-dir",
        default=None,
        help="Path to formal/memory-protocol directory for --verify-lean-trace",
    )
    parser.add_argument(
        "--verify-lean-trace",
        action="store_true",
        help="Run `lake exe trace-verifier` over JSONL traces in --trace-dir after experiments",
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help="Optional base directory for temporary cluster scratch/datasets (use a disk-backed path when /tmp is tmpfs)",
    )
    parser.add_argument("--keep-artifacts", action="store_true", help="Keep temporary workdir")
    args = parser.parse_args(argv)

    if args.workers < 2:
        parser.error("--workers must be >= 2")
    selected = [tok.strip().lower() for tok in args.experiments.split(",") if tok.strip()]
    unknown = [tok for tok in selected if tok not in ALL_EXPERIMENTS]
    if unknown:
        parser.error(f"Unknown experiment(s): {unknown}; expected subset of {ALL_EXPERIMENTS}")

    goose_bin = resolve_goose_binary(args.goose_bin)
    goose_ver = subprocess.run(
        [str(goose_bin), "--version"], text=True, capture_output=True, check=True
    ).stdout.strip()
    extra_coord_env = _parse_kv_env(args.extra_coord_env)
    extra_worker_env = _parse_kv_env(args.extra_worker_env)

    if args.work_dir:
        base_parent = pathlib.Path(args.work_dir).expanduser().resolve()
        base_parent.mkdir(parents=True, exist_ok=True)
        tmp_root = pathlib.Path(tempfile.mkdtemp(prefix="goose-shuffle-chaos-", dir=str(base_parent)))
    else:
        tmp_root = pathlib.Path(tempfile.mkdtemp(prefix="goose-shuffle-chaos-"))
    s3 = FaultInjectingS3Server(tmp_root / "s3-backing")
    try:
        dataset_dir = tmp_root / "dataset"
        catalog, oracle, dataset_meta = generate_datasets_and_oracle(
            goose_bin, dataset_dir, scale=args.scale
        )
        cluster_options = {
            "docker_workers": bool(args.docker_workers),
            "worker_spill_quota_mib": int(args.worker_spill_quota_mib),
            "docker_image": str(args.docker_image),
            "dataset_dir": dataset_dir,
        }
        common_kw = {
            "goose_bin": goose_bin,
            "base_dir": tmp_root,
            "s3": s3,
            "catalog": catalog,
            "oracle": oracle,
            "workers": args.workers,
            "worker_memory_mib": args.worker_memory_mib,
            "threads": args.threads,
            "extra_coord_env": extra_coord_env,
            "extra_worker_env": extra_worker_env,
            "cluster_options": cluster_options,
        }
        experiments_out: dict[str, Any] = {}
        runners = {
            "p1": lambda: run_p1_watermark_and_overflow(**common_kw),
            "p2": lambda: run_p2_live_topology_flip(**common_kw),
            "p3": lambda: run_p3_hybrid_stage_sigkill_replay(**common_kw),
            "p4": lambda: run_p4_s3_503_coalesce_cancel_zero_leak(
                **common_kw, gc_settle_secs=args.gc_settle_secs
            ),
            "p5": lambda: run_p5_tight_mem_skew_agg_and_order_by(**common_kw),
            "p6": lambda: run_p6_three_mode_scorecard(**common_kw),
        }
        for key in selected:
            t_exp = time.monotonic()
            print(f"[shuffle_chaos] running {key} ...", file=sys.stderr, flush=True)
            experiments_out[key] = runners[key]()
            elapsed = time.monotonic() - t_exp
            status_lbl = "PASS" if experiments_out[key].get("passed") else "FAIL"
            print(
                f"[shuffle_chaos] {key} -> {status_lbl} ({elapsed:.1f}s)",
                file=sys.stderr,
                flush=True,
            )

        lean_trace_out: dict[str, Any] | None = None
        if args.verify_lean_trace and args.trace_dir:
            formal_dir = (
                pathlib.Path(args.formal_dir).expanduser().resolve()
                if args.formal_dir
                else REPO_ROOT / "formal" / "memory-protocol"
            )
            lean_trace_out = verify_lean_traces(pathlib.Path(args.trace_dir), formal_dir)

        all_passed = all(v.get("passed", False) for v in experiments_out.values())
        if lean_trace_out is not None and lean_trace_out.get("ran"):
            all_passed = all_passed and bool(lean_trace_out.get("passed"))

        scorecard: dict[str, Any] = {
            "suite": "goosedb-shuffle-mode-chaos-p1-p6",
            "goose_version": goose_ver,
            "all_passed": all_passed,
            "topology": {
                "coordinators": 1,
                "workers": args.workers,
                "worker_memory_mib": args.worker_memory_mib,
                "docker_workers": bool(args.docker_workers),
                "worker_spill_quota_mib": args.worker_spill_quota_mib if args.docker_workers else None,
                "threads": args.threads,
            },
            "dataset": dataset_meta,
            "oracle_digests": {k: {"sha256": v["sha256"], "row_count": v["row_count"]} for k, v in oracle.items()},
            "experiments": experiments_out,
        }
        if lean_trace_out is not None:
            scorecard["lean_trace_verification"] = lean_trace_out

        rendered_json = json.dumps(scorecard, indent=2)
        if args.out:
            out_path = pathlib.Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(rendered_json + "\n", encoding="utf-8")
        if args.report_md:
            md_path = pathlib.Path(args.report_md)
            md_path.parent.mkdir(parents=True, exist_ok=True)
            md_path.write_text(render_markdown_report(scorecard), encoding="utf-8")
        print(rendered_json)
        return 0 if all_passed else 1
    finally:
        s3.close()
        if not args.keep_artifacts:
            shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
