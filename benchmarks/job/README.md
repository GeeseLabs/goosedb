# Join Order Benchmark (JOB / 113 IMDb Queries)

Standard 113-query Join Order Benchmark (Leis et al., VLDB 2015) over the 21-table IMDb schema (`queries/1a.sql` .. `queries/33c.sql`).

## Data Preparation

```sh
# 1. Offline synthetic 21-table Parquet dataset (smoke verification, zero downloads)
python3 benchmarks/job/prepare.py --smoke --data-dir benchmarks/job/data-smoke

# 2. Full IMDb dataset: download imdb.tgz, normalize to Parquet, and optionally cache in S3
python3 benchmarks/job/prepare.py \
  --data-dir benchmarks/job/data \
  --s3-cache s3://<bucket>/benchmarks/job/parquet/ \
  --push

# 3. Reuse cached Parquet tables on a fresh host
python3 benchmarks/job/prepare.py \
  --data-dir benchmarks/job/data \
  --s3-cache s3://<bucket>/benchmarks/job/parquet/ \
  --pull
```

## Running

```sh
# Offline smoke pass (all 113 queries on synthetic data) against GooseDB + DuckDB
python3 benchmarks/job/run.py --smoke --engine both --allow-busy

# Full 113-query IMDb benchmark with cold/hot separation, DuckDB hash verification, and Markdown report
python3 benchmarks/job/run.py \
  --data-dir benchmarks/job/data \
  --engine both \
  --warmup 1 --runs 3 \
  --out benchmarks/job/results/latest.json \
  --markdown benchmarks/job/results/latest.md

# Validate a receipt
python3 benchmarks/job/run.py --validate benchmarks/job/results/latest.json

# Unit tests
python3 -m unittest benchmarks/job/test_job.py
```
