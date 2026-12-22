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

"""Standard benchmark dataset catalog, SHA-256 verification, and query loading."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from pathlib import Path
from typing import Any

from .tpcds_ds39_split import normalize_tpcds_queries

BENCH_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH_ROOT.parent
PLACEHOLDER_BUCKET = "your-benchmark-bucket"


def resolve_s3_bucket(bucket: str | None = None) -> str:
    """Resolve benchmark S3 bucket from explicit argument or GOOSE_BENCH_S3_BUCKET."""
    if bucket:
        return bucket.strip().removeprefix("s3://").rstrip("/")
    env = os.environ.get("GOOSE_BENCH_S3_BUCKET", "").strip()
    if env:
        return env.removeprefix("s3://").rstrip("/")
    return PLACEHOLDER_BUCKET


STANDARD_DATASETS: dict[str, dict[str, Any]] = {
    "tpch-sf100": {
        "suite": "tpch",
        "scale": 100,
        "expected_queries": 22,
        "parquet_prefix": "datasets/sf100/tpch",
        "goose_prefix": "datasets/sf100/tpch_goose",
    },
    "tpch-sf1000": {
        "suite": "tpch",
        "scale": 1000,
        "expected_queries": 22,
        "parquet_prefix": "datasets/sf1000/tpch",
        "goose_prefix": "datasets/sf1000/tpch_goose",
    },
    "tpcds-sf100": {
        "suite": "tpcds",
        "scale": 100,
        "expected_queries": 99,
        "parquet_prefix": "datasets/sf100/tpcds",
        "goose_prefix": "datasets/sf100/tpcds_goose",
    },
    "tpcds-sf1000": {
        "suite": "tpcds",
        "scale": 1000,
        "expected_queries": 99,
        "parquet_prefix": "datasets/sf1000/tpcds",
        "goose_prefix": "datasets/sf1000/tpcds_goose",
    },
    "tpcds-sf10000": {
        "suite": "tpcds",
        "scale": 10000,
        "expected_queries": 99,
        "parquet_prefix": "datasets/sf10000/tpcds",
        "goose_prefix": "datasets/sf10000/iceberg_goose",
    },
    "clickbench-hits": {
        "suite": "clickbench",
        "scale": 100_000_000,
        "expected_queries": 43,
        "upstream_url": "https://datasets.clickhouse.com/hits_compatible/hits.parquet",
        "parquet_prefix": "datasets/clickbench/parquet",
        "goose_prefix": "datasets/clickbench/goose",
    },
}


def dataset_s3_uri(dataset_key: str, *, fmt: str = "parquet", bucket: str | None = None) -> str:
    """Return `s3://<bucket>/<prefix>` for a standard dataset key."""
    if dataset_key not in STANDARD_DATASETS:
        raise KeyError(f"Unknown dataset key: {dataset_key!r}")
    pfx_key = "goose_prefix" if fmt == "goose" else "parquet_prefix"
    return f"s3://{resolve_s3_bucket(bucket)}/{STANDARD_DATASETS[dataset_key][pfx_key]}"


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(8 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def build_directory_manifest(data_dir: Path, ext: str = "parquet") -> dict[str, Any]:
    """Compute a deterministic SHA-256 manifest for all data files under `data_dir`."""
    data_dir = data_dir.resolve()
    files = sorted(p for p in data_dir.rglob(f"*.{ext}") if p.is_file())
    entries = []
    total_bytes = 0
    for f in files:
        sz = f.stat().st_size
        total_bytes += sz
        entries.append({
            "relpath": str(f.relative_to(data_dir)),
            "bytes": sz,
            "sha256": sha256_file(f),
        })
    digest = hashlib.sha256(
        "\n".join(f"{e['relpath']}:{e['bytes']}:{e['sha256']}" for e in entries).encode()
    ).hexdigest()
    return {
        "format": ext,
        "file_count": len(entries),
        "total_bytes": total_bytes,
        "manifest_sha256": digest,
        "files": entries,
    }


def verify_directory_manifest(data_dir: Path, manifest: dict[str, Any]) -> tuple[bool, list[str]]:
    """Verify every file listed in `manifest` matches byte length and SHA-256."""
    data_dir = data_dir.resolve()
    errors: list[str] = []
    for entry in manifest.get("files", []):
        p = data_dir / entry["relpath"]
        if not p.is_file():
            errors.append(f"missing: {entry['relpath']}")
            continue
        sz = p.stat().st_size
        if sz != int(entry["bytes"]):
            errors.append(f"size mismatch {entry['relpath']}: got {sz}, expected {entry['bytes']}")
            continue
        actual = sha256_file(p)
        if actual != entry["sha256"]:
            errors.append(f"sha256 mismatch {entry['relpath']}: got {actual}, expected {entry['sha256']}")
    return (len(errors) == 0), errors


def load_suite_queries(suite: str, data_dir: Path | None = None) -> dict[str, str]:
    """Load the full canonical query map for `tpch`, `tpcds` (with DS39a/b), or `clickbench`."""
    if suite == "clickbench":
        sql_file = BENCH_ROOT / "datasets/clickbench_queries.sql"
        lines = [line.strip().rstrip(";") for line in sql_file.read_text().splitlines() if line.strip()]
        return {f"Q{idx:02d}": sql for idx, sql in enumerate(lines)}

    if data_dir is not None:
        qpath = data_dir / "queries.json"
        if qpath.is_file():
            raw = json.loads(qpath.read_text())
            if suite == "tpcds":
                return normalize_tpcds_queries(raw)
            return dict(sorted(raw.items(), key=lambda kv: int(kv[0][1:])))

    if suite == "tpch":
        sql_dir = REPO_ROOT / "crates/goose-sample/src/tpch_sql"
        if sql_dir.is_dir():
            return {
                f"Q{idx:02d}": (sql_dir / f"q{idx:02d}.sql").read_text().strip().rstrip(";")
                for idx in range(1, 23)
            }

    raise FileNotFoundError(f"Could not locate queries for suite={suite!r} (data_dir={data_dir})")


def main() -> None:
    import argparse

    ap = argparse.ArgumentParser(description="Build or verify a benchmark dataset SHA-256 manifest")
    ap.add_argument("data_dir", type=Path)
    ap.add_argument("--ext", default="parquet")
    ap.add_argument("--write", type=Path, default=None)
    ap.add_argument("--verify", type=Path, default=None)
    args = ap.parse_args()

    if args.verify is not None:
        manifest = json.loads(args.verify.read_text())
        ok, errs = verify_directory_manifest(args.data_dir, manifest)
        if not ok:
            for e in errs:
                print(f"ERROR: {e}", file=sys.stderr)
            sys.exit(1)
        print(f"VERIFIED OK: {manifest.get('file_count', 0)} files ({manifest.get('manifest_sha256', '')[:16]})")
        return

    manifest = build_directory_manifest(args.data_dir, ext=args.ext)
    text = json.dumps(manifest, indent=2) + "\n"
    if args.write is not None:
        args.write.parent.mkdir(parents=True, exist_ok=True)
        args.write.write_text(text)
    else:
        print(text, end="")


if __name__ == "__main__":
    main()
