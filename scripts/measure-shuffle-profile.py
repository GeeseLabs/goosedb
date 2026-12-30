#!/usr/bin/env python3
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

"""Run one isolated Linux benchmark command and summarize its distributed profile."""

import argparse
import collections
import json
import os
from pathlib import Path
import subprocess
import time


def process_cpu(pid):
    # /proc/<tgid>/stat includes every thread. comm may contain spaces or ')'.
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return fields[19], int(fields[11]) + int(fields[12])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", type=int, action="append", required=True,
                        help="coordinator or worker process ID; repeat for each process")
    parser.add_argument("--capture", type=Path, required=True, help="new goose profile output directory")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    cmd = args.command
    if cmd[:1] == ["--"]:
        cmd = cmd[1:]
    if not cmd or args.capture.exists() or len(args.pid) != len(set(args.pid)):
        parser.error("supply a capture command, a new output directory and unique process IDs")
    before = {pid: process_cpu(pid) for pid in args.pid}
    started = time.monotonic_ns()
    code = subprocess.run(cmd).returncode
    elapsed = time.monotonic_ns() - started
    after = {pid: process_cpu(pid) for pid in args.pid}
    if code:
        raise SystemExit(code)
    if any(after[p][0] != before[p][0] or after[p][1] < before[p][1] for p in args.pid):
        raise RuntimeError("process identity or clock changed during the query")
    rate = os.sysconf("SC_CLK_TCK")
    process_ns = {pid: (after[pid][1] - before[pid][1]) * 1_000_000_000 // rate for pid in args.pid}
    profile = json.loads((args.capture / "profile.json").read_text())
    result = json.loads((args.capture / "result.json").read_text())
    wall_ms = result.get("wall_ms")
    if wall_ms is None:
        wall_ms = profile["query_wall_ns"] / 1_000_000.0
    shuffle = profile.get("shuffle")
    counters = collections.Counter()
    if shuffle is not None:
        counters.update(shuffle.get("omitted_counters", {}))
        for edge in shuffle["edges"]:
            counters.update(edge["counters"])
    cpu = sum(value for key, value in counters.items() if key.endswith("_cpu_ns"))
    complete = shuffle is not None and not shuffle["missing_workers"] and not shuffle["prior_attempt_missing"]
    has_cpu = complete and not counters["unavailable_cpu_samples"]
    total = sum(process_ns.values())
    print(json.dumps({
        "wall_ms": wall_ms, "command_elapsed_ns": elapsed,
        "process_cpu_ns": process_ns, "clock_ticks_per_second": rate,
        "shuffle_profile_present": shuffle is not None, "complete": complete,
        "missing_workers": None if shuffle is None else shuffle["missing_workers"],
        "shuffle_cpu_ns": cpu if has_cpu else None,
        "shuffle_cpu_pct": 100 * cpu / total if has_cpu and total else None,
        "counters": dict(counters),
    }, sort_keys=True))


if __name__ == "__main__":
    main()
