# Native `.goose` Format

A `.goose` file is an immutable, single-table columnar snapshot (`FILE_VERSION = 1`, magic `GOOSEDB1`). Store related tables in separate files. A directory dataset can contain multiple part files for the same table.

> **Unstable / Excluded from v1.0**: The `.goose` format is **unstable (experimental)** and excluded from GooseDB `v1.0` stability guarantees. Its on-disk layout and write options may change before stabilization in a later release; for durable cross-version storage in `1.x`, use [Apache Iceberg or Parquet](./open-formats.md). See [v1.0 Stability & Interface Contracts](../stability.md).
>
> See the [wire specification](../../architecture/goose-format-spec.md) for the header, footer, trailer, page encodings and skip indexes.

## When to Use `.goose`

- **Portable snapshots**. Each file carries its schema, column summaries and sort keys. Readers can open a small footer with one tail read.
- **Sub-stripe selective scans**: Row-aligned pages across columns, stripe Bloom filters, page dictionary bitmaps, and FSST compressed string matching prune non-matching stripes and pages before decompression.

For open multi-engine lakehouse tables with partition evolution and concurrent external writers, prefer [Apache Iceberg or Parquet](./open-formats.md).

## Supported SQL Types

`.goose` natively stores every GooseDB SQL type without lossy casts:

| Category | Supported SQL Types | Storage Notes |
| --- | --- | --- |
| **Boolean & Null** | `Boolean`, `Null` | Packed bitmaps and zero-payload constant pages. |
| **Integers** | `Int8`..`Int64`, `UInt8`..`UInt64` | Bit-packed FOR, zigzag delta, RLE, or dictionary codes. |
| **Floating-Point** | `Float32`, `Float64` | Preserves `-0.0` and `NaN` bit patterns; supports `byte_stream_split`. |
| **Fixed-Point** | `Decimal(1..=38, s)` | 64-bit physical lanes for `p <= 18` and 128-bit lanes for `19 <= p <= 38`. |
| **Strings & Bytes** | `Utf8`, `Binary` | Dictionary, FSST symbol compression (`Utf8`), or `1 MiB` sub-block pages for large blobs. |
| **Temporal (UTC)** | `Date32`, `TimestampMicros` | Nanosecond fast path with automatic lossless microsecond `Frame` fallback outside `1677..2262`. |
| **Semi-Structured** | `Variant` | Vector frames or typed object fields with a residual frame. |

## Reading & Writing `.goose` Files

Export a query with `COPY` and read it with `read_goose`. The `.goose` suffix selects the format automatically. Both operations reject the `TABLE` option.

```sql
COPY (SELECT 42 AS id) TO './orders.goose' (FORMAT GOOSE);
SELECT * FROM read_goose('./orders.goose');
```

To replace the entire file, opt in explicitly.

```sql
COPY (SELECT 43 AS id) TO './orders.goose' (FORMAT GOOSE, OVERWRITE true);
```

### Write Options (`WITH (...)` / `COPY ... (...)`)

Use per-column `ENCODING` and `COMPRESSION` in `CREATE TABLE` or specify column overrides in the write options. Goose targets reject `PARTITION_BY`.

| Option | Default | Values & Behavior |
| --- | --- | --- |
| `overwrite` | `false` for single-file `.goose` exports | `COPY` fails if the file exists. Set `true` to replace it. |
| `profile` | `balanced` | `fast_query` (`fastquery`, `fast`), `balanced` (`default`), or `compact_archive` (`compactarchive`, `compact`, `archive`). |
| `compression` | `auto` | `auto`, `uncompressed` (`none`), `lz4`, `snappy`, `zstd`, or `zstd(1)`..`zstd(22)`. |
| `'compression.<col>'` | Table `compression` | Per-column codec override (quote mixed-case identifiers as `'compression."Col"'`). |
| `'encoding.<col>'` | `auto` | Per-column page encoding override; incompatible column types fail with `InvalidSql`. |
| `row_group_size` | `64 MiB` | Target decoded byte size per stripe. |
| `target_column_chunk_bytes` | `16 MiB` | Target byte size per column chunk. |
| `row_group_rows` | Automatic | Explicit row target per stripe (`1..=1,048,576`). |
| `page_rows` | `4,096` | Rows per aligned column page (`1..=1,048,576`). |

### Column Encodings

The writer can choose internal page encodings automatically. The following names are accepted as SQL column settings.

| `ENCODING` | Compatible SQL Column Types |
| --- | --- |
| `auto`, `plain`, `frame` | All SQL types |
| `dictionary` | All types except `Null` (up to `65,536` distinct values per stripe) |
| `for` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `delta`, `rle` | Signed/unsigned integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `byte_stream_split` | Signed/unsigned integers, `Float32`, `Float64`, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |

## Multi-Level Scan Pruning

Scans narrow I/O across three levels before materializing vectors, and verify every read page, sidecar, and page index against its IEEE CRC32 checksum:

1. **Stripes**: Footer min/max bounds, `NULL` counts, and stripe XXH3-64 Bloom filters (`=` and `IN` up to 64 literals) skip non-matching stripes without reading data pages.
2. **Pages**: Coalesced range reads use `PGI1` page min/max bounds and page-level dictionary bitmaps to fetch only surviving pages across projected columns.
3. **Encoded values**: Dictionary predicates evaluate once per stripe against the dictionary sidecar, and FSST equality or prefix `LIKE` predicates match directly on compressed symbol bytes.

## Immutability & Compaction

Single-table `.goose` files are immutable once written; to replace data use `CREATE OR REPLACE TABLE ... USING GOOSE` or `COPY ... TO 'file.goose' (FORMAT GOOSE, OVERWRITE true)`. For mutable lakehouse tables with incremental compaction, use Iceberg (`USING ICEBERG`) and `OPTIMIZE TABLE`.
