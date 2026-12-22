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

"""AWS us-east-1 m8gd + c8g benchmark tier provisioner with strict zero-orphan guarantees.

Implements the standardized hardware contract:
  - Uniform Graviton4 m8gd compute/NVMe nodes + dedicated c8g.xlarge control plane for D-64/D-128/D-256.
  - NetworkPerformanceOptions BandwidthWeighting=network-1 for maximum S3 and inter-worker throughput.
  - Automatic mdadm RAID-0 + XFS mount at /mnt/nvme ONLY on unmounted AWS EC2 Instance Store NVMe drives.
  - Line-1 systemd TTL poweroff self-destruct + ExpiresAt tag + unconditional terminate & S3 temp wipe.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

BENCH_ROOT = Path(__file__).resolve().parent.parent
if str(BENCH_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT.parent))

from benchmarks.profiles.metrics import load_hardware_config

MAX_TTL_MIN = 120


def build_nvme_raid0_userdata(ttl_min: int, *, role: str = "worker") -> str:
    """Generate UserData with line-1 TTL poweroff and safe Instance-Store NVMe RAID-0/XFS setup."""
    if not (5 <= ttl_min <= MAX_TTL_MIN):
        raise ValueError(f"ttl_min={ttl_min} out of safe range [5, {MAX_TTL_MIN}]")
    return f"""#!/usr/bin/env bash
set -euxo pipefail
systemd-run --on-active={ttl_min}m /sbin/poweroff || (nohup bash -c "sleep $(( {ttl_min} * 60 )); /sbin/poweroff" >/dev/null 2>&1 &)
exec > /var/log/goose-bench-bootstrap.log 2>&1

apt-get update -qq
DEBIAN_FRONTEND=noninteractive apt-get install -y -qq mdadm xfsprogs curl jq python3-venv python3-pip awscli git build-essential pkg-config clang mold

mkdir -p /mnt/nvme
ROOT_SRC=$(findmnt -no SOURCE /)
ROOT_PK=$(lsblk -no PKNAME "$ROOT_SRC" 2>/dev/null | head -n 1 || true)
ROOT_DEV="${{ROOT_PK:+/dev/$ROOT_PK}}"

NVME_DEVS=()
for dev in /dev/nvme*n1; do
  [ -b "$dev" ] || continue
  [ "$dev" = "$ROOT_DEV" ] && continue
  base=$(basename "$dev")
  model=$(cat "/sys/block/$base/device/model" 2>/dev/null || true)
  case "$model" in
    *"Amazon EC2 NVMe Instance Storage"*) ;;
    *) continue ;;
  esac
  if lsblk -no MOUNTPOINT "$dev" | grep -q '[^[:space:]]'; then
    continue
  fi
  NVME_DEVS+=("$dev")
done

if [ "${{#NVME_DEVS[@]}}" -ge 2 ]; then
  mdadm --create --verbose /dev/md0 --level=0 --run --force --raid-devices="${{#NVME_DEVS[@]}}" "${{NVME_DEVS[@]}}"
  mkfs.xfs -f /dev/md0
  mount -o noatime,nodiratime /dev/md0 /mnt/nvme
elif [ "${{#NVME_DEVS[@]}}" -eq 1 ]; then
  mkfs.xfs -f "${{NVME_DEVS[0]}}"
  mount -o noatime,nodiratime "${{NVME_DEVS[0]}}" /mnt/nvme
fi

mkdir -p /mnt/nvme/data /mnt/nvme/scratch /mnt/nvme/logs /mnt/nvme/bin
chmod 777 /mnt/nvme/scratch
echo "role={role} nvme_count=${{#NVME_DEVS[@]}}" > /mnt/nvme/.ready
"""


def build_tier_launch_plan(
    tier_name: str,
    *,
    run_id: str,
    az: str = "us-east-1d",
    ttl_min: int = 90,
    spot: bool = True,
) -> dict[str, Any]:
    """Build the declarative AWS launch plan for a canonical hardware tier."""
    hw = load_hardware_config()
    if tier_name not in hw["tiers"]:
        raise ValueError(f"Unknown tier {tier_name!r}; expected one of {sorted(hw['tiers'])}")
    tier = hw["tiers"][tier_name]
    ctrl = hw["control_plane"]
    now = dt.datetime.now(dt.timezone.utc)
    expires_at = (now + dt.timedelta(minutes=ttl_min)).strftime("%Y-%m-%dT%H:%M:%SZ")

    groups: list[dict[str, Any]] = []
    if tier["has_control_node"]:
        groups.append({
            "role": "coordinator",
            "instance_type": ctrl["instance_type"],
            "count": 1,
            "arch": ctrl["arch"],
            "az": az,
            "bandwidth_weighting": None,
            "spot": spot,
            "userdata_b64": base64.b64encode(build_nvme_raid0_userdata(ttl_min, role="coordinator").encode()).decode(),
        })

    groups.append({
        "role": "worker" if tier["kind"] == "distributed" else "single_node",
        "instance_type": tier["worker_instance_type"],
        "count": int(tier["worker_count"]),
        "arch": tier["arch"],
        "az": az,
        "bandwidth_weighting": hw["bandwidth_weighting"],
        "spot": spot,
        "userdata_b64": base64.b64encode(build_nvme_raid0_userdata(ttl_min, role="worker").encode()).decode(),
    })

    return {
        "tier": tier_name,
        "run_id": run_id,
        "region": hw["region"],
        "az": az,
        "ttl_min": ttl_min,
        "expires_at": expires_at,
        "total_on_demand_usd_per_hr": tier["total_on_demand_usd_per_hr"],
        "groups": groups,
    }


def terminate_and_wipe_s3(
    *,
    profile: str,
    region: str,
    instance_ids: list[str],
    s3_temp_prefixes: list[str],
) -> None:
    """Unconditionally terminate all EC2 instances and delete temporary S3 run prefixes."""
    if instance_ids:
        subprocess.run(
            ["aws", "--profile", profile, "--region", region, "ec2", "terminate-instances", "--instance-ids", *instance_ids],
            check=False,
        )
    for uri in s3_temp_prefixes:
        subprocess.run(
            ["aws", "--profile", profile, "--region", region, "s3", "rm", uri, "--recursive", "--quiet"],
            check=False,
        )


def main() -> None:
    ap = argparse.ArgumentParser(description="AWS us-east-1 m8gd benchmark tier provisioner")
    ap.add_argument("--tier", required=True, choices=["S-32", "S-64", "D-64", "D-128", "D-256"])
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--az", default="us-east-1d")
    ap.add_argument("--ttl-min", type=int, default=90)
    ap.add_argument("--on-demand", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    plan = build_tier_launch_plan(
        args.tier,
        run_id=args.run_id,
        az=args.az,
        ttl_min=args.ttl_min,
        spot=not args.on_demand,
    )
    if args.dry_run:
        printable = {
            **plan,
            "groups": [{k: v for k, v in g.items() if k != "userdata_b64"} for g in plan["groups"]],
        }
        print(json.dumps(printable, indent=2))
        return

    raise SystemExit("Live EC2 provisioning requires passing IAM/subnet manifest; use --dry-run to inspect the tier plan.")


if __name__ == "__main__":
    main()
