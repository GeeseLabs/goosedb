# Native `.goose` Format

`.goose` is GooseDB's single-file, multi-table columnar container format with atomic dual-root commits, page-aligned stripes, and encoded-domain predicate pushdown. Use `.goose` files for self-contained local working sets, immutable analytical snapshots, and single-object remote datasets that open in one tail range read.

> **Unstable / Excluded from v1.0**: The `.goose` format is **unstable (experimental)** and excluded from GooseDB `v1.0` stability guarantees. Its on-disk layout and write options may change before stabilization in a later release; for durable cross-version storage in `1.x`, use [Apache Iceberg or Parquet](./open-formats.md). See [v1.0 Stability & Interface Contracts](../stability.md).
>
> **Binary wire specification**: For the v2 byte layout, 80-byte root slots, `rkyv` metadata, `PGI1` page headers, skip-index bitmaps, and compatibility fixtures, see [`.goose` v2 Wire Specification](../../architecture/goose-format-spec.md).

## When to Use `.goose`

- **Single-file multi-table storage**: Bundle multiple related tables, column HyperLogLog sketches, and sort-key metadata inside one portable `.goose` file without external manifest directories.
- **Crash-safe atomic commits**: Appends, overwrites, and `DROP TABLE` publish new generations via alternating root slots (`sync_data` locally, conditional `If-Match` / `If-None-Match` writes on object stores).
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
| **Semi-Structured** | `Variant` | Binary `Variant` vector frames compressed with LZ4 by default. |

## Reading & Writing `.goose` Files

Mount a `.goose` container as a catalog in a [Workspace `Goosefile`](../workspace-dsl.md) (`catalogs.work.uri = "./app.goose"`), pass it directly to `goose ./app.goose`, scan a specific table with `read_goose('./app.goose', table = 'orders')`, or export query results with `CREATE TABLE` and `COPY ... TO`:

```sql
CREATE TABLE work.metrics (
  id BIGINT NOT NULL ENCODING 'delta',
  ts TIMESTAMP NOT NULL ENCODING 'for',
  host VARCHAR ENCODING 'dictionary',
  val DOUBLE ENCODING 'byte_stream_split' COMPRESSION 'zstd(6)'
) WITH (PROFILE = 'balanced', COMPRESSION = 'lz4', ROW_GROUP_SIZE = '64MiB');

COPY (SELECT * FROM raw_orders)
TO './exports/orders.goose' (FORMAT GOOSE, TABLE 'orders', PROFILE 'compact_archive', COMPRESSION 'zstd(6)');
```

### Write Options (`WITH (...)` / `COPY ... (...)`)

Per-column `ENCODING` and `COMPRESSION` settings persist in the table's catalog metadata across subsequent `INSERT` and `OPTIMIZE` runs (`PARTITION_BY` is not used on `.goose` tables).

| Option | Default | Values & Behavior |
| --- | --- | --- |
| `table` | Required in `COPY TO` | Target table name inside the `.goose` container file. |
| `profile` | `balanced` | `fast_query` (`fast`), `balanced` (`default`), or `compact_archive` (`compact`, `archive`). |
| `compression` | `auto` | `auto`, `uncompressed` (`none`), `lz4`, `snappy`, `zstd`, or `zstd(1)`..`zstd(22)`. |
| `'compression.<col>'` | Table `compression` | Per-column codec override (quote mixed-case identifiers as `'compression."Col"'`). |
| `'encoding.<col>'` | `auto` | Per-column page encoding override; incompatible column types fail with `InvalidSql`. |
| `target_stripe_bytes` | `64 MiB` | Target decoded byte size per stripe (`target_row_group_bytes` alias). |
| `target_column_chunk_bytes` | `16 MiB` | Target byte size per column chunk. |
| `stripe_rows` | `2,048..131,072` | Exact row cap per stripe (`1..=1,048,576`; alias `row_group_rows`). |
| `page_rows` | `4,096` | Rows per aligned column page (`1..=1,048,576`). |

### Column Encodings

With `ENCODING 'auto'`, the writer samples up to three pages per stripe and selects the smallest representation (including FSST symbol tables on repetitive `Utf8` text).

| `ENCODING` | Compatible SQL Column Types |
| --- | --- |
| `auto`, `plain`, `frame` | All SQL types |
| `dictionary` | All types except `Null` (up to `65,536` distinct values per stripe) |
| `for`, `pfor` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` (`pfor` uses 1,024-lane transposed patched frame-of-reference) |
| `delta`, `rle` | Signed/unsigned integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `alp` | `Float32`, `Float64` (lossless adaptive decimal-scaled floating-point codec) |
| `byte_stream_split` | Signed/unsigned integers, `Float32`, `Float64`, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |

## Multi-Level Scan Pruning

Scans narrow I/O across three levels before materializing vectors, and verify every read page, sidecar, and page index against its IEEE CRC32 checksum:

1. **Stripes**: Catalog min/max bounds, `NULL` counts, and stripe XXH3-64 Bloom filters (`=` and `IN` up to 64 literals) skip non-matching stripes without reading data pages.
2. **Pages**: Coalesced range reads use `PGI1` page min/max bounds and page-level dictionary bitmaps to fetch only surviving pages across projected columns.
3. **Encoded values**: Dictionary predicates evaluate once per stripe against the dictionary sidecar, and FSST equality or prefix `LIKE` predicates match directly on compressed symbol bytes.

## Compaction (`OPTIMIZE DATABASE`)

Appends, `INSERT OVERWRITE`, and `DROP TABLE` append new stripes and catalog deltas without overwriting prior generations in place. Run `OPTIMIZE DATABASE` to rewrite live tables into a compact single-snapshot file and reclaim unreachable bytes:

```sql
OPTIMIZE DATABASE (DRY_RUN);
OPTIMIZE DATABASE;
```
