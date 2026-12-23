# Storage and formats

Engine file, object-store and catalog access goes through `goose-io`. It implements the storage traits the engine calls (see [Execution engine](execution.md#storage-traits)), and it owns the cache, credentials and I/O scheduling. Keeping this in one crate means one place decides how bytes are read, cached and paid for, and the engine stays free of I/O dependencies.

## Workspace

A [Goosefile](../reference/workspace-dsl.md) declares catalogs, tables, views, credentials, defaults and limits in TOML, YAML or JSON. `goose_io::workspace` loads these declarations into a `WorkspaceSpec`. Its `canonical_digest()` hashes the sorted configuration with BLAKE3.

The caller selects a `TrustPosture`.

- `UntrustedProject` confines local paths to the project root.
- `TrustedHost`: a local user's workspace. It may read host environment variables and files.
- `RemoteUntrusted`: a workspace submitted to a coordinator. Host environment and files are blocked, and outbound URLs are checked against SSRF; see [Security](security.md).

## Secrets and credentials

The secret registry (`SecretRegistry`) picks the secret for a path by the longest matching prefix of the secret's `scope`. AWS credentials are resolved by `goose_io::aws_credentials`.

OpenDAL's own ambient credential loading is disabled, including the cloud instance metadata service (IMDS). Credentials come only from the workspace.

Verified JWTs can be exchanged for table grants issued by a catalog:

- `auth.passthrough` forwards the token with RFC 8693 token exchange;
- `auth.oidc_sts` delegates it through an STS token exchange.

## Mounts

A mount makes a catalog or directory visible under a name. Mounts are resolved lazily, on first use. The mount registry (`MountRegistry`) supports these kinds:

- `goose`: a `.goose` database;
- `Directory`: a directory of files;
- `Iceberg`: registered Iceberg tables in a warehouse on a local disk or in object storage;
- `IcebergRest`: an Iceberg REST catalog;
- `Sample`: generated sample data.

Sample datasets are generated on the fly by `SampleTableSource`, using the `SplitMix64` generator, which needs O(1) state per row.

### Iceberg directory catalogs

A directory catalog lets a query refer to an Iceberg table by its SQL name. The warehouse is the directory or object-store prefix that holds the registered tables. When planning a scan, GooseDB resolves the name to one metadata file, so a later commit can advance the table while the scan keeps its original revision.

Local and S3 warehouses use the same `type = "iceberg"` mount. Namespace records, table pointers and view definitions live under `_catalog/namespaces`, `_catalog/tables` and `_catalog/views`. A table pointer names an immutable metadata file. Two writers can publish different tables independently. When two writers start from the same revision of one table, only one can publish a different successor.

An append that loses this race reloads the pointer and rebuilds its manifest list and snapshot on the new parent, with the next sequence number. Its data files are reused. It publishes at most five times, waiting between attempts, and then fails with `CasConflict`. The table must keep its UUID, location and columns, and its sequence number must not move backwards. Overwrites, replacements and appends with an expected snapshot ID fail on the first conflict. Before it repeats or cleans up an attempt, the writer checks whether the current revision already holds the snapshot.

Named CREATE and CREATE TABLE AS write a unique metadata file before publishing the name. INSERT uses the column IDs of the metadata selected when the statement was bound. Readers resolve subsequent queries through the per-table pointer. A conflict or a lost publication response can leave unreferenced files under the table directory. The writer preserves those files when it cannot establish which revision readers can see. For an existing table, REGISTER transfers publication to the catalog while preserving the imported metadata and data files.

On local disk a writer locks a companion file for the object, compares its SHA-256 tag and publishes the new file by atomic rename. On S3 it uses a conditional request with the object's ETag. Reads follow the pointer, independent of any standalone version hint. A legacy local table with only `<namespace>/<table>/metadata/v*.metadata.json` is available for reads. Run `REGISTER TABLE` before writing to it.

### Iceberg REST catalogs

A writer of a REST table stores data files, manifests and the manifest list under the table location, then sends one table commit. The catalog writes the metadata file. `RestCommit` derives the metadata updates of a commit from the difference between the metadata it loaded and the metadata it publishes. The commit requires the table UUID, the current schema, partition spec and sort order, and every snapshot reference to be those of the loaded revision, or requires that the table does not exist.

When the catalog reports a conflict, an append reloads the table and rebuilds its manifest list and snapshot on the new parent. Its data files are reused. Data compaction does the same if all its inputs are still live and no newer deletes apply to them. A changed UUID ends the statement. The client session that may commit stays with the coordinator, and workers only receive storage credentials.

A catalog on AWS authenticates each request by its signature. `SigV4Auth` signs the final URL, headers and body hash with the credentials of the mount, which it shares with object storage. It renews them once when AWS reports them as stale. Error messages carry a known AWS error code but no response text, because AWS can quote the signature there.

## The native `.goose` format

`.goose` is GooseDB's immutable single-table columnar file format (`FILE_VERSION = 1`); files start and end with the magic `GOOSEDB1`. For SQL options and usage, see [Native `.goose` Format](../reference/formats/goose-format.md); for the binary wire layout, see [`.goose` Wire Specification](./goose-format-spec.md).

- Each file consists of a 12-byte `FileHeader`, sequential immutable stripes, an `rkyv` `GooseFileFooter` (optionally LZ4-compressed when larger than 64 KiB), and a 56-byte `FileTrailer`.
- On object storage, readers fetch the trailer and footer with a single 64 KiB tail range request when the footer fits within the default tail window.
- Column page encodings:
  - `Constant`, `Plain`, `ForBitPack`, and `PforFastLanes1024`;
  - `DeltaBitPack`, `Rle`, and `DictBitPack`;
  - `AlpFloat`, `ByteStreamSplit`, and `Fsst`;
  - `SubBlocks` and `Frame`.
- Data is stored in stripes targeting 64 MiB, each with column zone maps, optional XXH3-64 Bloom filters, and `PGI1` page indexes. A *zone map* stores the minimum and maximum of each column, so a scan can skip stripes that cannot match.
- A scan byte budget (`ScanByteBudget`) limits how much a statement reads. On retry, the statement restores its position from a scan checkpoint.
- A sink lock (`SinkTargetLock`) stops two writers from writing the same target.
- `.goose` tables support `OPTIMIZE`.

## Parquet

For a single file, use `goose_parquet::ParquetReader` with bytes, an open file or a range reader. Inspect the schema before passing projection ordinals and filters to `read`. It returns batches in file order and rejects unsupported filter expressions.

Engine scans use the object store and the [cache](#cache). The reader performs the following steps.

- shares one page index cache (`PageIndexCache`) across scans;
- reuses a fresh local snapshot of an object on a worker (`local_snapshot`);
- decodes the footer of a small, already-resident object in place, without a second request;
- intersects fixed-width integer bounds before the scan starts;
- reads forward through bounded page windows, using the page index;
- coalesces adjacent page runs into one read;
- keeps compressed UTF-8 payloads as `StringView`s, bounded by the live bytes they cover;
- pushes down nested column paths written as literal object paths.

Nested Parquet and Iceberg columns are materialized late: only after a filter has selected rows.

## Iceberg

GooseDB reads Iceberg format versions 1, 2, and 3, and writes versions 2 and 3 (default v3). Supported features:

- nested field projection by logical field, before physical leaf columns are resolved;
- deletion vectors;
- `goose.write.*` table properties;
- compaction;
- time travel.

### Iceberg planning statistics

After binding, each referenced table snapshot prepares its column statistics once. Two sources are used:

- A Theta sketch blob for the same snapshot can supply a distinct-count estimate. The value comes from its declared property or from bounded reads of the Puffin file.
- A single unpartitioned data manifest of at most 256 KiB can supply column ranges on its own.

Join ordering reads these statistics from memory. Execution can also bound the number of rows a scan returns, by summing the live data-file row counts from the manifest list or the loaded file entries. Group-key runtime filters use this bound to prove aggregate arithmetic cannot overflow before they skip groups.

Verbose plans report optional statistics that were skipped. Cancellation and query deadlines interrupt preparation.

## Text formats

CSV, TSV and JSON Lines files can be compressed with gzip (`.gz`) or zstd (`.zst`). Decompressed data is parsed in parallel.

The parser writes primitive, binary and `Variant` values directly into columns. In JSON Lines, sibling `Variant` leaves are emitted from one parse of the line.

## Other sources and sinks

- `goose_io::arrow_ipc` streams Arrow IPC without loss of types.
- `range()` and `COPY` are implemented here.
- Spill files are written here too; see [Memory and spilling](memory.md#spilling).

## Custom format drivers

Embedders can extend GooseDB with custom Rust table and file formats by implementing `FormatDriver` and registering it on `FormatRegistry`. A driver name (`[a-z0-9_-]`, 1–64 characters, distinct from built-in formats) works across `read_<driver>(...)`, `CREATE TABLE ... USING <driver>`, and `COPY` in both local and distributed execution.

A driver declares its name, file extensions, and `open_table`, plus optional `magic_probe_len` (up to 64 bytes) and `matches_location` hooks when extensions are ambiguous. Using the validated paths, credentials, and options in `FormatOpenContext`, `open_table` returns a `TableSource` that owns the schema, resolves projections and pushed predicates, and plans scan splits on the coordinator. Distributed scans serialize split descriptors and reconstruct worker readers through `decode_stage_source`, while streaming sources honor the scan window budget and consumer stop signals.

For writes, `create_sink_writer` returns a `FormatSinkWriter` for each part; `write_batch` consumes batches and `finish` reports row counts, byte counts, and part metadata. Local parts write to a staging path, remote parts return encoded bytes for managed upload and rollback tracking, and `commit_sink` publishes the validated parts under the format's conflict rules.

## Cache

Object-store access goes through `OpenDalObjectStore`, which pairs OpenDAL with a two-file cache (`cache2`): `metadata.cache` and `blocks.cache`. The cache is scoped per database host through `ContainerMemory::fork_database_host()`.

Concurrent requests for the same block are merged into one request (singleflight, via `asyncband`).

Cache behavior that protects warm data:

- Oversized scans cannot evict resident blocks that a worker owns.
- Replays of a fragment on a worker that does not own it do not fill the cache (`allow_scan_fill = false`).
- Asynchronous refills (`ScanRefill`) come in bounded batches, and concurrent cache reads and fills are bounded too.
- After the cache is reopened, stored object suffixes are revalidated.
- Parquet prefetch is armed (`arm_morsels`) only after scan ranges are assigned to workers.

The [caching and spill guide](../guide/caching-and-spill.md) covers configuration.

<a id="io-scheduling"></a>

## I/O scheduling

The host I/O scheduler (`goose_vector::io_scheduler::HostIoScheduler`) admits requests with byte-weighted fair sharing between tenants. It serves both synchronous and asynchronous callers.

Each of these has its own capacity:

- object-store requests;
- catalog and credential HTTP;
- each local device;
- shuffle sends;
- shuffle receives.

**Object-store transfers.** OpenDAL acquires admission per HTTP attempt, at the transport layer.

- Permits are released during retry backoff.
- `Retry-After` and query deadlines are honored.
- An interrupted multipart transfer is cancelled inside the transport, so the cleanup abort still has its upload handle. The abort has its own deadline.
- `Content-Range` bounds of responses are checked.
- Requests whose effect is uncertain, such as a write that may or may not have happened, are not retried.

**Cached reads.** A cached read takes admission only on an origin miss or a metadata revalidation.

- Footer reads are refilled concurrently as each object completes.
- Query deadlines pass through prefetch and cache waits.

**Local devices.** Cache tiers, positional reads, file sinks, native commits and spill share one queue per device.

**Shuffle.** A direct shuffle send releases its network slot once the frame is transferred. Incoming shuffle frames are admitted separately from control traffic, so a slow receiver cannot stall cancellation or heartbeats. A bounded worker queue serves bulk replies apart from control requests. Receive memory stays reserved from the frame's arrival through decoding and handoff.

**Metrics.** For each live resource, the metrics endpoint reports capacity, queued requests, transfers in flight, peak concurrency and total queue wait. It also reports counters for object-store shuffle, hedging and retries.

## Code entry points

- `crates/goose-io/src/workspace/`: Goosefile parsing and validation.
- `crates/goose-io/src/secrets.rs`, `credentials.rs`, `aws_credentials.rs`, `delegation.rs`: secrets.
- `crates/goose-io/src/mounts.rs`, `sample/`: mounts and samples.
- `crates/goose-format/src/`: portable `.goose` (`FILE_VERSION = 1`) metadata (`rkyv`), column encodings, and pruning indexes.
- `crates/goose-io/src/goose_db.rs` and `goose_db/`: `.goose` storage scan/write integration and atomic file replacement.
- `crates/goose-parquet/src/` contains the synchronous reader, schema mapping, pruning and decoding.
- `crates/goose-io/src/parquet_reader.rs` and `parquet_reader/` integrate Parquet scans with engine storage.
- `crates/goose-io/src/iceberg/`: Iceberg; `reader/statistics.rs` for planning statistics.
- `crates/goose-io/src/iceberg/directory_catalog.rs` and `directory_catalog/storage.rs` implement named revisions and conditional publication.
- `crates/goose-io/src/text_source.rs`, `text_stream.rs`: text formats.
- `crates/goose-io/src/format_spi.rs`: `FormatDriver`, `FormatSinkWriter`, and `FormatRegistry`.
- `crates/goose-io/src/opendal_store.rs`, `caching.rs`, `cached_reader.rs`: object store and cache.
- `crates/goose-vector/src/io_scheduler.rs`, `crates/goose-io/src/io_scheduler.rs`: I/O scheduling.
