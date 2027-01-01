---
title: "9. Storage Engine, Two-Tier Cache & I/O Scheduling"
description: How goose-io unifies Workspace trust postures, explicit credentials, Iceberg CAS commits, Parquet & .goose decoding, two-tier object caching, custom FormatDrivers, and WFQ I/O admission.
---

# 9. Storage Engine, Two-Tier Cache & I/O Scheduling

In cloud analytics, CPU rarely bottlenecks a cold query—**uncontrolled I/O does**. Naive prefetching saturates network links with bytes that get discarded by filters; ambient cloud credentials (`IMDS`) leak across multi-tenant queries; uncoordinated scan bursts evict hot metadata out of local NVMe caches; and concurrent object-store retries, spill writes, and shuffle transfers fight blindly over the same disk and NIC.

GooseDB puts file, object-store, caching, credential, spill, and format-reader logic in **`goose-io`** and layers Iceberg v1–v3 lakehouse catalogs/writes, dataset sinks, `FormatDriver` SPI, and `Goosefile` workspace/mount governance in **`goose-lakehouse`**. Because these edge crates implement the storage traits consumed by `goose-exec` ([Ch. 7: Execution](./execution.md#storage-traits)), one storage boundary controls trust policies, how bytes are read and cached, and how tenants share bandwidth—while the engine core stays 100% I/O-free.

<ArchDiagram id="storage-io-pipeline" />

<a id="workspace"></a>

## Workspaces, Trust Postures & Explicit Credentials

Every data source in GooseDB enters through a declarative [`Goosefile`](../reference/workspace-dsl.md) (TOML, YAML, or JSON) parsed into a **`WorkspaceSpec`** whose `canonical_digest()` computes a deterministic BLAKE3 hash over the sorted configuration.

Before touching a single path or URL, the caller stamps the workspace with one of three **`TrustPosture`** levels:

| Posture | Used by | What it permits / blocks |
| --- | --- | --- |
| `TrustedHost` | Local CLI / embedded user | May read host environment variables and local files directly. |
| `UntrustedProject` | Local checkout of an untrusted repo | Confines all local file paths strictly inside the project root. |
| `RemoteUntrusted` | Coordinator executing client SQL | Blocks all host environment variables and local host files; checks every outbound URL against SSRF policy ([Ch. 15: Security](./security.md)). |

### Explicit Secrets & Identity Delegation

**`SecretRegistry`** matches credentials to storage paths by the **longest matching prefix** of each secret's `scope` (`workspace/aws_credentials.rs` resolves AWS signing material). Crucially, **OpenDAL's ambient credential loading is disabled—including cloud instance metadata services (IMDS).** Credentials come strictly from the active workspace or server policy, never silently from the host environment.

For federated multi-tenant catalogs, verified caller JWTs can be exchanged for short-lived table grants:

- **`auth.passthrough`**: forwards the verified identity using RFC 8693 token exchange.
- **`auth.oidc_sts`**: delegates identity through an STS token exchange.

## Mounts & Lazy Catalog Resolution

**`MountRegistry`** binds named catalogs and directories lazily on first use across four mount kinds:

- `Directory`: a local or object-store directory of files (discovering Parquet, Iceberg, CSV/TSV, JSONL, Avro, and single-table `.goose` files).
- `Iceberg` (including `cas`): registered tables and views in a CAS/Iceberg warehouse on local disk or object storage.
- `IcebergRest`: an Apache Iceberg REST catalog.
- `Sample`: built-in sample datasets generated on the fly by `SampleTableSource` using `SplitMix64` in **O(1) state per row** (zero disk footprint).

### Walkthrough: Optimistic Concurrency in Iceberg Directory Catalogs

A directory catalog lets SQL address Iceberg tables by name across either local disk or S3 using the same `type = "iceberg"` mount. Namespace records, per-table pointers, and view definitions live under `_catalog/namespaces`, `_catalog/tables`, and `_catalog/views`. Each table pointer names one immutable metadata file, so planning resolves a SQL table name to **one fixed snapshot**—subsequent commits can advance the table safely while an active scan finishes against its original revision.

What happens when two concurrent writers try to append to the same table?

1. **Atomic compare-and-swap publication:** on local disk, a writer locks a companion file, verifies its SHA-256 tag, and publishes by atomic `rename`. On S3, it issues a conditional write against the object's `ETag`. Different tables publish independently with zero contention; on the same table, only one writer wins the race.
2. **Conflict retry for appends:** a losing append reloads the new pointer and rebuilds its manifest list and snapshot atop the new parent with the next sequence number, **reusing its already-written data files**. It retries up to **five times** with backoff before failing with `CasConflict`. Before retrying or cleaning up, the writer checks whether the current revision already contains its snapshot (guarding against lost HTTP responses).
3. **Strict invariants:** table UUID, location, and column IDs (`INSERT` binds column IDs from the snapshot selected at bind time) must remain consistent and sequence numbers may never move backward. Overwrites, replacements, and appends pinned to an expected snapshot ID fail immediately on the first conflict.
4. **Safety over eager deletion:** if a conflict or lost response leaves unreferenced files under the table directory and the writer cannot prove which revision readers observe, it preserves those files rather than risking a dangling read.
5. **Legacy local tables:** a directory containing only `<namespace>/<table>/metadata/v*.metadata.json` is readable immediately; run `REGISTER TABLE` once to transfer publication to `_catalog/tables` before writing. Named `CREATE` / `CREATE TABLE AS` writes a unique metadata file before publishing the pointer.

### Iceberg REST Catalogs & AWS SigV4

For `IcebergRest`, a writer writes data files, manifests, and the manifest list under the table location, then sends one atomic catalog commit. **`RestCommit`** computes minimal metadata updates from the diff between loaded and new metadata and asserts table UUID, schema, partition spec, sort order, and snapshot refs (or non-existence for creation). On conflict, appends—and data compactions whose inputs remain live with no newer deletes—reload and rebuild reusing their written data files; a changed UUID aborts immediately. Only the coordinator holds the committing session; workers receive scoped storage credentials only.

On AWS, **`SigV4Auth`** signs the final URL, headers, and body hash using the mount's shared storage credentials, renewing once if AWS reports staleness. Error messages preserve AWS error codes while stripping raw response text so echoed request signatures never leak into logs.

## Format Readers: Parquet, Iceberg, `.goose` & Text

### Apache Parquet (`goose-parquet` + `goose-io`)

Single-file decoding lives synchronously in `goose-parquet::ParquetReader` (taking bytes, a file, or a range reader and rejecting unsupported filters cleanly). Engine scans integrate with the object store and two-tier cache to apply eight key read optimizations:

- Shares one **`PageIndexCache`** across concurrent scans.
- Reuses a fresh local snapshot of an object on a worker (`local_snapshot`) and decodes small already-resident footers in place without a second round-trip.
- Intersects fixed-width integer bounds before scanning starts.
- Walks forward through bounded page windows guided by the page index and **coalesces adjacent page runs** into single range reads.
- Preserves compressed UTF-8 payloads as **`StringView`s** bounded by their live byte footprint.
- Pushes down nested column paths written as literal object paths and **materializes nested Parquet and Iceberg columns lazily**—only after filters select surviving rows.

### Apache Iceberg (Read v1–v3, Write v2–v3)

GooseDB reads Iceberg format versions 1–3 and writes versions 2–3 (default v3), supporting logical nested field projection before physical leaf resolution, deletion vectors, `goose.write.*` table properties, compaction, and time travel.

<a id="iceberg-planning-statistics"></a>

#### Iceberg Planning Statistics

After binding, each referenced snapshot prepares column statistics once in memory for `JoinReorder` ([Ch. 5: Optimizer](./optimizer.md)):

- **Puffin Theta sketches** supply distinct-count estimates from declared properties or bounded Puffin reads.
- A single unpartitioned data manifest (`<= 256 KiB`) supplies column min/max bounds directly.
- Live data-file row sums bound scan row counts so group-key runtime filters can prove aggregate arithmetic cannot overflow before skipping groups.
- Verbose plans report any optional statistics skipped; cancellation and deadlines interrupt preparation cleanly.

### Native `.goose` Format (`goose-format` + `goose-io`)

`.goose` is GooseDB's immutable single-table columnar format (`FILE_VERSION = 1`, magic `GOOSEDB1` at both ends): a 12-byte `FileHeader`, sequential ~64 MiB immutable stripes with column zone maps, a unified `StreamSpan` directory (carrying required sidecars including `GOF1` `VarlenOffsets` split-stream blocks and advisory XXH3-64 Bloom filters / page dictionary masks), a contiguous trailing `PGI1` page-index region right before the footer, a versioned zero-copy `rkyv` `FooterEnvelope::V1(GooseFileFooter)` (LZ4-compressed past 64 KiB), and a 56-byte `FileTrailer` (fetched in a single 64 KiB tail range request on object storage that also hits trailing `PGI1` indexes on small/medium files).

Supported column encodings span `Constant`, `Plain`, `ForBitPack`, `PforFastLanes1024`, `DeltaBitPack`, `Rle`, `DictBitPack`, `AlpFloat`, `ByteStreamSplit`, `Fsst`, `SubBlocks`, and `VariantShredded`. Scans honor **`ScanByteBudget`** and restore from scan checkpoints on retry; writers guard target files with **`SinkTargetLock`** and publish atomic single-table files. Full normative binary layout: [Ch. 10: `.goose` Wire Specification](./goose-format-spec.md) and [Native `.goose` Format Reference](../reference/formats/goose-format.md).

### Text Formats, Arrow IPC & Custom `FormatDriver` SPI

- **CSV, TSV, JSON Lines** (`.gz` and `.zst` compressed) parse in parallel directly into primitive, binary, and `Variant` columns; JSONL emits sibling `Variant` leaves in a single pass per line.
- `goose_io::arrow_ipc` streams lossless Arrow IPC; `range()`, `COPY`, and `DiskSpillRuntime` ([Ch. 8: Memory](./memory.md#spilling)) live here too.
- **Custom format drivers (`crates/goose-lakehouse/src/format_spi.rs`):** embedders can register Rust formats via `FormatDriver` on `FormatRegistry` (driver name `[a-z0-9_-]`, 1–64 chars), automatically enabling `read_<driver>(...)`, `CREATE TABLE ... USING <driver>`, and `COPY` locally and across workers (`open_table` → `TableSource`, optional `magic_probe_len <= 64B` / `matches_location`, `decode_stage_source` on workers, `create_sink_writer` → `FormatSinkWriter` → `commit_sink`).

<a id="cache"></a>

## Two-Tier Object Cache & Disciplined Prefetch

`OpenDalObjectStore` fronts OpenDAL with a two-file local cache (`cache2`): **`metadata.cache`** (footers and manifests) and **`blocks.cache`** (data blocks), scoped per database host via `ContainerMemory::fork_database_host()`. Concurrent requests for the same cold block collapse into one origin fetch via **singleflight (`asyncband`)**.

Three guardrails stop caches and prefetchers from hurting latency instead of helping:

1. **Owner protection:** oversized one-off scans cannot evict resident blocks owned by the worker, and off-owner replay fragments set `allow_scan_fill = false` so recovery traffic never pollutes another worker's hot working set.
2. **Post-placement prefetch:** Parquet prefetch (`arm_morsels`) is armed *only after* scan ranges are placed onto workers; asynchronous refills (`ScanRefill`) and concurrent cache reads/fills stay strictly bounded.
3. **Revalidation on reopen:** stored object suffixes are revalidated when a cache reopens.

Configuration walkthrough: [Memory Budgets, Cache & Spill Guide](../guide/caching-and-spill.md).

<a id="io-scheduling"></a>

## I/O Scheduling: Byte-Weighted Fair Queues per Device

Every physical byte moving into or out of a node is admitted by **`HostIoScheduler`** (`goose_vector::io_scheduler`), applying the same byte-weighted WFQ discipline as `MorselThreadPool` across both synchronous and asynchronous callers—with **independent capacity pools** for five resource classes:

1. **Object-store requests** (OpenDAL acquires permits per HTTP attempt at the transport layer, releases permits during retry backoff, honors `Retry-After` and query deadlines, validates `Content-Range`, aborts interrupted multipart uploads inside the transport under a dedicated cleanup deadline, and never retries writes whose server-side effect is uncertain).
2. **Catalog and credential HTTP**.
3. **Each local block device** (cache tiers, positional reads, file sinks, native commits, and spill share one queue per device).
4. **Shuffle sends** (release network slots once transferred).
5. **Shuffle receives** (admitted separately from control traffic so a slow receiver can never stall cancellation or heartbeats; receive memory stays reserved from frame arrival through decode and handoff, and a bounded worker queue keeps bulk replies isolated from control messages).

Cached reads acquire admission only on an origin miss or metadata revalidation, footer refills pipeline concurrently as objects finish, and query deadlines propagate through every cache and prefetch wait. Live capacity, queue depth, in-flight transfers, peak concurrency, queue wait, and object-store shuffle/hedging/retry counters are exported at `/metrics`.

## Code Entry Points & Further Reading

Storage is split cleanly across **`goose-io`** (format-agnostic storage, caches, spill, and single-file format runtimes) and **`goose-lakehouse`** (workspaces, Iceberg catalogs/writes, dataset sinks, and custom format SPI):

- `crates/goose-io/src/auth_core/` (`auth.rs`, `aws_credentials.rs`, `credentials.rs`, `execution_log.rs`, `grant.rs`, `policy.rs`): storage credentials, trust/URL policies, and table grant enforcement.
- `crates/goose-io/src/store/` (`object_store.rs`, `opendal_store.rs`, `http_client.rs`, `local_io.rs`, `pread.rs`, `uring.rs`, `io_scheduler.rs`) and `crates/goose-vector/src/io_scheduler.rs`: OpenDAL transport, local positional/`io_uring` I/O, advisory locks, and `HostIoScheduler`.
- `crates/goose-io/src/cache/` (`caching.rs`, `cached_reader.rs`, `decoded_cache.rs`): two-tier `cache2` object cache, singleflight chunk readers, and unified decoded metadata, dictionary, and `.goose` view caches.
- `crates/goose-io/src/format/` (`table_source.rs`, `dataset_layout.rs`, `glob_hive.rs`, `scan_cursor.rs`, `coalesce.rs`, `stage_scan.rs`, `parquet_reader.rs`, `parquet_writer.rs`, `adaptive_encoder.rs`, `goose_db.rs`, `avro_source.rs`, `text_source.rs`, `text_stream.rs`, `range_source.rs`, `arrow_ffi.rs`, `arrow_ipc.rs`), `crates/goose-parquet/src/`, and `crates/goose-format/src/`: Parquet, native `.goose` (`FILE_VERSION = 1`), Avro, text, `range()`, and Arrow interoperability (built-in sample datasets live in `crates/goose-sample/`).
- `crates/goose-io/src/exchange_spill/` (`spill.rs`, `shuffle_store.rs`): local-disk and tiered object-store spill runtimes and distributed stage shuffle storage.
- `crates/goose-lakehouse/src/` (`iceberg/`, `sink.rs`, `workspace/`, `format_spi.rs`, `open.rs`, `location.rs`, `stage_scan.rs`, `storage_provider.rs`): `Goosefile` workspaces/mounts/secrets/delegation, Iceberg v1–v3 catalogs/readers/writers/compaction, atomic dataset sinks, custom `FormatDriver` SPI, and `IoStorageProvider`.
- Related engineering deep-dive: [Why prefetch made our queries slower](../blog/2026/prefetch.md).
- **Previous:** [← 8. Memory & External Spill](./memory.md) · **Next:** [10. `.goose` Wire Specification →](./goose-format-spec.md)
