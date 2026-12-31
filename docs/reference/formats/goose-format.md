---
title: Native .goose Format
description: Reference for GooseDB's single-file columnar .goose v1.0 format — supported SQL types, COPY and read_goose options, column encodings, and multi-level pruning.
---

# Native `.goose` Format

A `.goose` file is an immutable, single-table columnar snapshot (`FILE_VERSION = 1`, magic `GOOSEDB1`, `FooterEnvelope::V1`) designed for single-tail `64 KiB` metadata opening, trailing coalesced `PGI1` page indexes, separate `VarlenOffsets` streams, and sub-stripe page pruning. For binary wire layout details, see [Ch. 10: `.goose` Wire Specification](../../architecture/goose-format-spec.md).

> [!NOTE]
> **v1.0 Format Specification**
> `.goose` v1.0 (`FILE_VERSION = 1`) is finalized as a standalone zero-engine-dependency crate (`goose-format`) with versioned `FooterEnvelope` evolution. See [v1.0 Stability Policy](../stability.md) and [Open Formats](./open-formats.md) when choosing between `.goose`, Apache Parquet, and Apache Iceberg.

## Supported SQL Types

`.goose` stores every GooseDB SQL type without lossy conversions:

| Category | SQL Types | Physical Encoding Notes |
| --- | --- | --- |
| **Boolean & Null** | `Boolean`, `Null` | Bit-packed bitmaps and zero-payload constant pages. |
| **Integers** | `Int8`..`Int64`, `UInt8`..`UInt64` | Frame-of-reference (`for`) bit-packing, zigzag `delta`, `rle`, or dictionary codes. |
| **Floats** | `Float32`, `Float64` | Preserves exact `-0.0` and `NaN` bit patterns; supports ALP and `byte_stream_split`. |
| **Decimals** | `Decimal(1..=38, s)` | 64-bit physical lanes for `p <= 18`; 128-bit lanes for `19 <= p <= 38`. |
| **Strings & Bytes** | `Utf8`, `Binary` | Per-stripe dictionary, FSST compressed symbol tables (`Utf8`), or `1 MiB` blob sub-blocks. |
| **Temporal (UTC)** | `Date32`, `TimestampMicros` | 1ns Unix-nanosecond encoding (`Int64` inside `1677..2262`, widening to `Int128` with full `PageMinMax::I128` zone maps outside). |
| **Semi-Structured** | `Variant` | Shredded typed subcolumns paired with a residual binary `Variant` frame. |

## Reading & Writing `.goose` Files

```sql
COPY (SELECT * FROM sample.tpch.region) TO './region.goose' WITH (FORMAT GOOSE);
SELECT * FROM read_goose('./region.goose');

-- Replace an existing .goose file atomically
COPY (SELECT * FROM sample.tpch.region) TO './region.goose' WITH (FORMAT GOOSE, OVERWRITE TRUE);
```

### `WITH (...)` Write Options

Single-file `.goose` targets reject `PARTITION_BY`.

| Option | Default | Values & Behavior |
| --- | --- | --- |
| `overwrite` | `false` | `COPY ... TO` fails when the target `.goose` file already exists unless `OVERWRITE TRUE` is set. |
| `profile` | `balanced` | `fast_query` (`fast`), `balanced` (`default`), or `compact_archive` (`compact`, `archive`). |
| `compression` | `auto` | `auto`, `uncompressed` (`none`), `lz4`, `snappy`, `zstd`, or `zstd(1..=22)`. |
| `'compression.<col>'` | Table `compression` | Per-column codec override (`'compression."MixedCol"'` for case-sensitive names). |
| `'encoding.<col>'` | `auto` | Per-column encoding override (incompatible types fail with `invalid_sql`). |
| `row_group_size` | `64MiB` | Target decoded byte size per stripe. |
| `target_column_chunk_bytes` | `16MiB` | Target byte size per column chunk. |
| `row_group_rows` | Automatic | Explicit row count cap per stripe (`1..=1,048,576`). |
| `page_rows` | `4096` | Rows per aligned column page (`1..=1,048,576`). |

### Column Encodings

| `ENCODING` | Compatible SQL Column Types |
| --- | --- |
| `auto`, `plain` | All SQL types |
| `dictionary` | All non-`Null`, non-`Variant` types (`<= 65,536` distinct values per stripe) |
| `for` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `delta`, `rle` | Signed/unsigned integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `byte_stream_split` | Signed/unsigned integers, `Float32`, `Float64`, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |

## Three-Level Scan Pruning & Integrity

Every stripe page, dictionary sidecar, and page index carries an IEEE CRC32 checksum verified on read:

1. **Stripe pruning**: Footer min/max zone maps, `NULL` counts, and XXH3-64 Bloom filters (`=` and `IN` up to 64 literals) skip non-matching stripes before reading data pages.
2. **Page pruning**: Coalesced range reads inspect `PGI1` page min/max bounds and page dictionary bitmaps so only surviving row-aligned pages are fetched across projected columns.
3. **Compressed evaluation**: Predicates evaluate directly against stripe dictionaries and FSST symbol tables before full string decompression.
