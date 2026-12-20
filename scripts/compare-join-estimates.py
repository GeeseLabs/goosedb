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

"""Compare observed subset prices on a directory mount, its Parquet files and Iceberg snapshots.

Pass a fixture map {table: {data: local_parquet, metadata: local_metadata, snapshot: id}}
and a SQL file. The mounted directory must expose exactly those Parquet tables.
"""
import argparse
import json
import math
import re
import subprocess
from pathlib import Path


def bind(sql, tables, mode):
    bindings = []
    for name, table in sorted(tables.items()):
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", name):
            raise ValueError(f"Invalid table identifier {name!r}")
        if mode == "mounted":
            source = f'data."{name}"'
        elif mode == "parquet":
            path = str(Path(table["data"]).resolve()).replace("'", "''")
            source = f"read_parquet('{path}')"
        else:
            path = str(Path(table["metadata"]).resolve()).replace("'", "''")
            source = f"iceberg_scan('{path}', snapshot_id = {int(table['snapshot'])})"
        bindings.append(f"{name} AS (SELECT * FROM {source})")
    # The fixture and the user's query have separate CTE scopes. This also
    # preserves leading comments, recursive WITH, and aliases shadowing a table.
    return "WITH " + ", ".join(bindings) + " SELECT * FROM (\n" + sql + "\n) AS fixture_result"


def check_observation(obs, row):
    actual = obs["actual"]
    if type(actual) is not int or actual < 0 or row["cost_rows"] is None:
        raise ValueError(f"Invalid observation or unreachable subset: {obs}")
    upper = row["upper"]
    if upper is not None and actual > upper:
        raise ValueError(f"Actual {actual} exceeds the certified upper bound: {row}")
    checks = (("max_cost_ratio", "cost_rows"), ("max_q_error", "point"))
    if upper is None and not any(key in obs for key, _ in checks):
        raise ValueError(f"Observation requires a comparison limit: {obs}")
    for limit, field in checks:
        if limit not in obs:
            continue
        value = row[field]
        if value is None:
            raise ValueError(f"{limit} requires a {field} estimate: {row}")
        a, b = max(value, 1), max(actual, 1)
        ratio = max(a, b) / min(a, b)
        if not math.isfinite(obs[limit]) or not 1 <= ratio <= obs[limit]:
            raise ValueError(f"{limit} exceeded: observed ratio {ratio:g} for {obs}, {row}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tables", type=Path)
    parser.add_argument("sql", type=Path)
    parser.add_argument("--probe", required=True, type=Path,
                        help="build with cargo build -p goose-bench --example join-estimates")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--expect", type=Path, help=(
        "JSON with subset_count and optional observations. Each identifies a mode, component, "
        "mask and actual row count; limits are max_q_error or max_cost_ratio."))
    args = parser.parse_args()
    tables = json.loads(args.tables.read_text())
    roots = {Path(row["data"]).resolve().parent for row in tables.values()}
    if len(roots) != 1:
        raise ValueError("Mount comparison requires one common data directory")
    root = roots.pop()
    for name, row in tables.items():
        if Path(row["data"]).resolve() != (root / (name + ".parquet")).resolve():
            raise ValueError(f"Mount and file names disagree for {name}")
        snapshots = json.loads(Path(row["metadata"]).read_text())["snapshots"]
        if not any(s["snapshot-id"] == row["snapshot"] for s in snapshots):
            raise ValueError(f"Snapshot reference disagrees for {name}")
    args.output.mkdir(parents=True, exist_ok=True)
    sql = args.sql.read_text().strip().rstrip(";")
    expected = json.loads(args.expect.read_text()) if args.expect else {}
    traces = {}
    workspace = args.output / "workspace.toml"
    workspace.write_text("[catalogs.data]\ntype='directory'\nuri=" + json.dumps(str(root)) + "\n[defaults]\ncatalog='data'")
    for mode in ("mounted", "parquet", "iceberg"):
        bound = bind(sql, tables, mode)
        command = [args.probe.resolve(), workspace]
        limit = expected.get("profile_limits", {}).get(mode)
        if limit is not None:
            command.append("--analyze")
        report = json.loads(subprocess.run(command, input=bound, text=True,
                                          stdout=subprocess.PIPE, check=True).stdout)
        (args.output / (mode + ".json")).write_text(json.dumps(report, indent=2))
        records = report["subsets"]
        traces[mode] = {(r["component"], r["mask"]): r for r in records}
        if not records:
            raise ValueError(f"{mode}: the query produced no dynamic-programming subsets")
        if len(records) != len(traces[mode]):
            raise ValueError(f"{mode}: duplicate subset identities")
        if limit is not None:
            p = report["profile"]
            maximum, fraction = limit["max_q_error"], limit["min_match_fraction"]
            if not math.isfinite(maximum) or maximum < 1 or not 0 <= fraction <= 1:
                raise ValueError(f"{mode}: invalid profile limits: {limit}")
            if (p["max_q_error"] is None or not 1 <= p["max_q_error"] <= maximum
                    or p["matched"] < p["operators"] * fraction or p["bound_violations"]):
                raise ValueError(f"{mode}: execution profile outside limits: {p}")
    reference = traces["mounted"]
    for mode, rows in traces.items():
        if rows.keys() != reference.keys():
            raise ValueError(f"Different component or subset set for {mode}")
        signatures = set()
        for key, row in rows.items():
            columns = row["leaf_columns"]
            if columns is None:
                continue
            signature = key[0], tuple(columns)
            if signature in signatures or columns != reference[key]["leaf_columns"]:
                raise ValueError(f"{mode}: ambiguous or mismatched join leaf at {key}: {columns}")
            signatures.add(signature)

    if args.expect:
        for mode, trace in traces.items():
            if len(trace) != expected["subset_count"]:
                raise ValueError(f"{mode}: expected {expected['subset_count']} subsets, got {len(trace)}")
        for obs in expected.get("observations", []):
            if not {"mode", "component", "mask", "actual"}.issubset(obs):
                raise ValueError(f"Observation requires mode, component, mask and actual: {obs}")
            key = (obs["component"], obs["mask"])
            row = traces.get(obs["mode"], {}).get(key)
            if row is None:
                raise ValueError(f"No matching join subset for observation: {obs}")
            check_observation(obs, row)
    for mode, rows in traces.items():
        diffs = [{"component": c, "mask": m, "mounted": reference[c, m], "compared": rows[c, m]}
                 for c, m in sorted(rows) if rows[c, m] != reference[c, m]]
        print(f"{mode} subsets={len(rows)} differences={len(diffs)}")
        (args.output / (mode + ".diff.json")).write_text(json.dumps(diffs, indent=2))


if __name__ == "__main__":
    main()
