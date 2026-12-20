# ClickBench (43 Standard Queries)

Official 43-query ClickBench benchmark (`queries.sql`, `q00`..`q42`) aligned with the official 3-run methodology (`cold`, `hot1`, `hot2`), outputting `schema_version: 1` JSON receipts with DuckDB result-hash reconciliation.

## Reference Hardware Specification

Default target hardware matching the official ClickBench leaderboard specification:

- **Instance**: AWS `c6a.4xlarge` (**16 vCPU AMD EPYC / 32 GiB RAM / gp3 EBS**)
- **Dataset layouts**:
  - `single`: single-file `hits.parquet` (~14.8 GB, 99,997,497 rows)
  - `partitioned`: 100-part `hits_0.parquet` .. `hits_99.parquet` (recommended for parallel multi-file scans)

## Data Preparation & S3 Persistence

Prepare once on a cloud host and persist to S3 so future Spot runs sync directly without re-downloading from upstream:

```sh
# 1. Offline synthetic 105-column smoke dataset (zero downloads)
python3 benchmarks/clickbench/prepare.py --smoke --layout partitioned \
  --data-dir benchmarks/clickbench/data-smoke

# 2. Prepare full-scale 100-part dataset (normalized DATE/TIMESTAMP/UTF8) and push to S3
python3 benchmarks/clickbench/prepare.py \
  --layout partitioned \
  --data-dir /data/clickbench/partitioned \
  --s3-uri s3://<bucket>/benchmarks/clickbench/partitioned/ \
  --push

# 3. Prepare full-scale single-file hits.parquet and push to S3
python3 benchmarks/clickbench/prepare.py \
  --layout single \
  --data-dir /data/clickbench/single \
  --s3-uri s3://<bucket>/benchmarks/clickbench/single/ \
  --push

# 4. Pull full-scale dataset on a fresh c6a.4xlarge Spot instance
python3 benchmarks/clickbench/prepare.py \
  --layout partitioned \
  --data-dir /data/clickbench/partitioned \
  --s3-uri s3://<bucket>/benchmarks/clickbench/partitioned/ \
  --pull
```

## Running

```sh
# Offline smoke run (all 43 queries on synthetic data) against GooseDB + DuckDB
python3 benchmarks/clickbench/run.py --smoke --layout partitioned --engine both --allow-busy

# Full 43-query ClickBench run (cold + hot1 + hot2) with DuckDB hash check and Markdown summary
python3 benchmarks/clickbench/run.py \
  --layout partitioned \
  --data-dir /data/clickbench/partitioned \
  --engine both \
  --hot-runs 2 \
  --drop-caches \
  --out benchmarks/clickbench/results/latest.json \
  --markdown benchmarks/clickbench/results/latest.md

# Validate a receipt
python3 benchmarks/clickbench/run.py --validate benchmarks/clickbench/results/latest.json

# Unit tests
python3 -m unittest benchmarks/clickbench/test_clickbench.py
```
