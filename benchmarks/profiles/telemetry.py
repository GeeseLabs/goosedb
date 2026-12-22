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

"""Process and host telemetry collectors (RSS, disk I/O, ENA network, S3/profile counters)."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any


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
