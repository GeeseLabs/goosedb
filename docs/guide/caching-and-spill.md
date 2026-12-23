---
title: Memory Budgets, Cache & Spill
description: Configure per-query memory limits, two-tier object caching, and LZ4 disk spill across the goose CLI, pygoose, and stateless clusters.
---

# Memory Budgets, Cache & Spill

`goose sql` and embedded databases write nothing to local disk unless you configure `--scratch-dir` or `--cache-dir`. `goose serve` and `goose worker` can also place an object cache on [cloud instance storage](#cache-directory-selection). Every query runs inside an explicit memory budget and either spills intermediate operator state to compressed scratch files or fails cleanly with `MemoryLimitExceeded` before exhausting host RAM.

## Quick Configuration Examples

### `goose` CLI

```sh
goose sql \
  --memory-limit 2GiB \
  --scratch-dir /var/tmp/goose \
  --cache-disk 4GiB \
  --cache-memory 512MiB \
  "SELECT l_orderkey, SUM(l_extendedprice) FROM 's3://bucket/lineitem/*.parquet' GROUP BY 1"
```

### Python (`pygoose`)

```python
import pygoose

with pygoose.connect(
    workspace="./Goosefile",
    memory_limit_bytes=2 * 1024 * 1024 * 1024,  # 2 GiB
    num_threads=4,
    scratch_dir="/var/tmp/goose-py",
) as db:
    db.sql("CALL sample_query('tpch', 9)").show()
```

### Coordinator & Stateless Workers

```sh
goose serve -w /etc/goose/Goosefile --http 0.0.0.0:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --token-file /etc/goose-auth/client-token \
  --memory-limit 1GiB --scratch-dir /scratch

goose worker --join http://coordinator:8080 \
  --cluster-token-file /etc/goose-auth/cluster-token \
  --scratch-dir /scratch
```

## Scratch & Cache Directory Layout

When `--scratch-dir <DIR>` (`GOOSE_SCRATCH_DIR`) or `scratch_dir="..."` is set, GooseDB derives disposable subdirectories and writes zero durable control-plane state:

| Path | Role | Override |
| --- | --- | --- |
| `<DIR>/spill` | Per-query LZ4-compressed operator spill runs, unlinked as readers finish | `GOOSE_SCRATCH_DIR` |
| `<DIR>/cache` | Two-tier sparse object cache (skipped automatically on Linux `tmpfs`/`ramfs` unless `--cache-dir` is explicit) | `--cache-dir` / `GOOSE_CACHE_DIR` |
| `<DIR>/results` | Ephemeral oversized result buffers on `goose serve` (purged on startup) | — |

To prevent lock contention on shared hosts, CLI commands scope cache files under `<cache_dir>/<scope>/`:

- `goose sql`: `<cache_dir>/sql/`
- `goose serve`: `<cache_dir>/coordinator/`
- `goose worker`: `<cache_dir>/workers/<blake3>/`
- Embedded `pygoose` / `goose-dataframe`: `<scratch_dir>/cache/` per `Database` handle

### Cache directory selection

The first matching rule decides where the object cache goes:

1. `--cache-disk 0` (`GOOSE_CACHE_DISK=0`) disables the object cache, even with a cache or scratch directory. Use it to measure cold object storage reads.
2. `--cache-dir <DIR>` uses that directory. `--cache-dir auto` looks for instance storage and continues with rule 3 if there is none.
3. `--scratch-dir <DIR>` uses `<DIR>/cache`.
4. `goose serve` and `goose worker` look for instance storage. Other commands use no disk cache.

Each option resolves from its flag, then its environment variable, then the configuration file, before these rules apply.

Instance storage is a mounted local NVMe device that comes with a cloud instance. GooseDB recognizes it on Linux by its device model on AWS, Google Cloud and Azure, including a software RAID made only of such devices. It uses `goose-cache` at the root of the largest such volume. The volume must hold at least 32 GiB, be writable by the process and be separate from the root filesystem. Network disks, other local disks, `tmpfs` and bind mounts never qualify; name a directory on them with `--cache-dir`.

Without `--cache-disk`, a detected volume contributes at most a quarter of its capacity and at most half of the free space that remains after the spill reserve. The node logs the directory that it chose. If the cache cannot open there, the node runs without it.

## Two-Tier Object Cache

GooseDB splits cached remote objects into two sparse files so large table scans never evict hot footers or Iceberg metadata:

| Tier File | Cached Data | L1 Capacity | Managed RAM Limit | Disk Share | Block Size |
| --- | --- | --- | --- | --- | --- |
| `metadata.cache` | Parquet footers, page indexes, Iceberg manifests, Puffin deletion vectors | `cache_memory / 8` (`32 MiB` for a `256 MiB` budget) | L1 plus half of the rest (`144 MiB` for a `256 MiB` budget) | `cache_disk / 8`, clamped to `3 MiB`–`16 GiB` | `128 KiB` |
| `blocks.cache` | Columnar data chunks | `0 B` (disk-only) | The other half of the rest (`112 MiB` for a `256 MiB` budget) | `cache_disk - hot_disk` | `256 KiB` |

- **Managed RAM**: Besides L1, each tier's managed RAM holds Region write buffers, Region and index metadata, and read buffers.
- **Disk layout**: Each tier writes in Regions of a power-of-two size. It prefers at least two blocks and `1 MiB`, and goes below `1 MiB` when the tier's memory budget cannot buffer `1 MiB` Regions or its disk share cannot hold three of them (two Regions and a recovery image). A tier larger than `64 GiB` doubles its preferred Region size, up to `32 MiB`, while it would hold more than `65,536` Regions. That count is a sizing target, not a cap: a tier holds at most `1,048,576` Regions, so a tier above `32 TiB` caches at most `32 TiB`. Every tier also reserves one spare Region and room for its recovery images.
- **Threads**: Hosts with `32` or more threads append through one shard per `16` threads (up to `8`, and at most one per `8` Regions, so a tier with few Regions uses fewer shards). Each tier reads through one worker per `8` threads, at least `4` and at most `32`, so hosts get more than `4` read workers from `40` threads.
- **Small budgets**: Each append shard buffers two Regions. When a tier's topology does not fit its managed RAM limit, it halves its append shards down to one, then its read and write workers, then its Region size, down to two blocks: `512 KiB` for `blocks.cache` and `256 KiB` for `metadata.cache`. A tier whose disk share is too small for three Regions also halves its Region size, down to the same floor.
- **Defaults**: Both budgets scale with the memory capacity `M`: the cgroup limit in a container, otherwise the host's total memory. `--cache-disk` (`GOOSE_CACHE_DISK`) defaults to `M / 8`, at most `8GiB`. `--cache-memory` (`GOOSE_CACHE_MEMORY`) defaults to `M / 16` clamped to `256MiB`–`2GiB`, or `M / 4` when `M` is at most `1GiB`. A `32 GiB` host gets a `4GiB` disk and a `2GiB` memory budget, and hosts from `64 GiB` get `8GiB` and `2GiB`. Only when `M` cannot be detected do the budgets fall back to `1GiB` and `256MiB`. When even one worker per cache queue does not fit a small container's memory budget, the object cache is not installed and scans read the object store directly.
- **Consistency & singleflight**: Cache keys include the remote object version (`ETag` / generation), coalescing concurrent misses into one fetch and bypassing unversioned objects. Remote metadata leases cache up to `4,096` entries for `2 seconds` and invalidate immediately on writes.
- **Pressure fallback**: Under heavy disk I/O contention, lookups that exceed bounded admission waits fall back directly to the object store (`goose_object_cache_*_read_admission_fallbacks` on `/metrics`).

## Coordinator Result Cache

`goose serve` keeps small query results in memory and returns them without a scan when the same query runs again over unchanged data. Set the budget with `--result-cache-bytes`; `0` disables the cache.

- **Eligibility**: Only deterministic `SELECT` statements over inputs with a known version are cached. Iceberg tables use their snapshot and metadata file, objects their `ETag`, and local files their modification time and length. Volatile functions such as `NOW()`, live streams (`result_mode: "stream"`), and custom table authorizers bypass the cache.
- **Isolation**: An entry belongs to one tenant, principal, role set, access policy, and workspace. Every request is planned and authorized before the lookup.
- **Invalidation**: A changed input version misses. Any write or reload on this coordinator also clears all entries.
- **Bounds**: The least recently used entries are evicted at the budget. Results above `4MiB` are never stored.

## Memory Budgets, Cgroups & External Spill

- **80% default memory envelope (`--memory-limit` / `memory_limit_bytes`)**: When `--memory-limit` is omitted, GooseDB automatically detects usable memory capacity `M` (the Linux cgroup limit in containers, otherwise host physical RAM) and budgets **80% of `M`** for the operator memory pool (leaving 15% for the shuffle inbox envelope and headroom for the runtime and allocator). `goose sql` gets the full `80% of M` (`1` execution slot), while `goose serve` and `goose worker` share `80% of M` across concurrent slots (`20% of M` per slot at the default 4 slots).
- **Disk vs. `tmpfs` scratch in containers**: Mount a disk-backed volume (such as Kubernetes `emptyDir: {}`, not `medium: Memory`) on `--scratch-dir`. When scratch or explicit cache directories sit on Linux `tmpfs`/`ramfs`, GooseDB charges those bytes against the container's 80% RAM envelope so queries raise a typed `MemoryLimitExceeded` error (HTTP `507`) instead of triggering a kernel OOM kill.
- **LZ4 external spill & crash cleanup**: When a hash join, hash aggregation, sort, window, or `DISTINCT`/set operator reaches its memory reservation, GooseDB spills `4 MiB` LZ4-compressed, CRC32-verified chunks under `<scratch_dir>/spill/.goose-spill-<run-id>/`. Each active query holds a directory `flock` so the next startup automatically reclaims orphan files left by a `SIGKILL`.
- **Distributed OOM retry**: On `goose serve`, a read-only distributed query that hits `MemoryLimitExceeded` automatically retries once with `2×` workers (up to the healthy registered worker count).
- **Decompressed scan ceiling**: Set `--default-max-scan <SIZE>` on `goose serve` or `limits.max_scan_bytes` on `/api/v1/jobs` to cap total decompressed scan volume per query.

See [Memory and Spilling Architecture](../architecture/memory.md) for reservation internals and [CLI Subcommands, Flags & TOML](../reference/cli.md) for all byte-size flags.
