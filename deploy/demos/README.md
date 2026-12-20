# 30-Second Local Showcase Demos

Two self-contained scripts that run locally against a single `goose` binary with zero external datasets, zero cloud accounts, and automatic cleanup on exit.

## Prerequisites

Install or build the `goose` CLI binary (or set `GOOSE_BIN=/path/to/goose`):

```sh
cargo build --locked --release -p goose-cli
export PATH="$PWD/target/release:$PATH"
```

## Demo A — Deterministic Spill ETL Under a 512 MiB Memory Limit

```sh
bash deploy/demos/spill-512m-etl.sh
```

What it proves in ~20 seconds:

- Generates 8,000,000 synthetic order rows joined with 6,000,000 customer rows (14M input rows, wide string payloads) as local Parquet.
- Executes a full `JOIN` + high-cardinality `GROUP BY` + global `ORDER BY` writing 6,000,000 sorted rows to Parquet under `--memory-limit 512M` and `--scratch-dir`.
- Activates grace-hash spill (`HashJoinExec (Inner, grace-spill)`), finishes with **0 OOM**, prints the white-box operator profile and output checksum, and removes all temporary files on exit.

## Demo B — Same SQL From Single-Node Local to a 2-Worker Cluster

```sh
bash deploy/demos/local-to-cluster.sh
```

What it proves in ~3 seconds:

- Generates a 4-partition, 2,000,000-row Parquet dataset and declares it once in a `Goosefile`.
- Executes an analytical aggregation locally in-process (`routing=LocalScaleUp`).
- Spins up 1 local coordinator (`goose serve`) + 2 local `goose worker` processes on loopback and executes the **exact same SQL** via `--connect` (`routing=DistributedCluster`).
- Verifies **100% byte-for-byte identical CSV results** via `diff -u` and cleanly terminates every background process with zero leftovers.
