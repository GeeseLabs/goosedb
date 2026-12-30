---
title: Native .goose Format
description: Reference for GooseDB's experimental single-file columnar .goose format — supported SQL types, COPY and read_goose options, column encodings, and multi-level pruning.
---

# Native `.goose` Format

A `.goose` file is an immutable, single-table columnar snapshot (`FILE_VERSION = 1`, magic `GOOSEDB1`) designed for single-tail `64 KiB` metadata opening and sub-stripe page pruning. For binary wire layout details, see [Ch. 10: `.goose` Wire Specification](../../architecture/goose-format-spec.md).

> [!WARNING]
> **Experimental in `v1.0`**
> The `.goose` format is excluded from GooseDB `v1.0` Tier-1 SemVer storage guarantees; its binary layout and write options may evolve in `1.x`. Use [Apache Parquet or Apache Iceberg](./open-formats.md) for durable cross-version storage. See [v1.0 Stability Policy](../stability.md).

## Supported SQL Types

`.goose` stores every GooseDB SQL type without lossy conversions:

| Category | SQL Types | Physical Encoding Notes |
| --- | --- | --- |
| **Boolean & Null** | `Boolean`, `Null` | Bit-packed bitmaps and zero-payload constant pages. |
| **Integers** | `Int8`..`Int64`, `UInt8`..`UInt64` | Frame-of-reference (`for`) bit-packing, zigzag `delta`, `rle`, or dictionary codes. |
| **Floats** | `Float32`, `Float64` | Preserves exact `-0.0` and `NaN` bit patterns; supports ALP and `byte_stream_split`. |
| **Decimals** | `Decimal(1..=38, s)` | 64-bit physical lanes for `p <= 18`; 128-bit lanes for `19 <= p <= 38`. |
| **Strings & Bytes** | `Utf8`, `Binary` | Per-stripe dictionary, FSST compressed symbol tables (`Utf8`), or `1 MiB` blob sub-blocks. |
| **Temporal (UTC)** | `Date32`, `TimestampMicros` | Nanosecond fast path with lossless microsecond frame fallback outside `1677..2262`. |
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

### Length-Only Scan Projections

New `.goose` files write a per-chunk `GLN1` length region sidecar for `Utf8` and `Binary` columns written with the standard paged encodings (`ENCODING 'frame'` chunks omit it and use the fallback path). The optimizer rewrites `LENGTH(Utf8)`, `OCTET_LENGTH`, and empty-string predicates (`col = ''` / `col <> ''`) into virtual `Int32` length projections when the raw column is not otherwise needed; the scan then reads only the length region and other projected columns, skipping the string payload, dictionary and FSST data. The sidecar is additive: older readers ignore it, and new readers fall back to decoding the raw column for `.goose` files written before length regions existed. See [Ch. 10: `.goose` Wire Specification](../../architecture/goose-format-spec.md#length-regions-gln1).

### Column Encodings

| `ENCODING` | Compatible SQL Column Types |
| --- | --- |
| `auto`, `plain`, `frame` | All SQL types |
| `dictionary` | All non-`Null` types (`<= 65,536` distinct values per stripe) |
| `for` | Signed/unsigned integers, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `delta`, `rle` | Signed/unsigned integers except `UInt64`, `Date32`, `TimestampMicros`, `Decimal(1..=18, s)` |
| `byte_stream_split` | Signed/unsigned integers, `Float32`, `Float64`, `Date32`, `TimestampMicros`, `Decimal(1..=38, s)` |

## Three-Level Scan Pruning & Integrity

Every stripe page, dictionary sidecar, and page index carries an IEEE CRC32 checksum verified on read:

1. **Stripe pruning**: Footer min/max zone maps, `NULL` counts, and XXH3-64 Bloom filters (`=` and `IN` up to 64 literals) skip non-matching stripes before reading data pages.
2. **Page pruning**: Coalesced range reads inspect `PGI1` page min/max bounds and page dictionary bitmaps so only surviving row-aligned pages are fetched across projected columns.
3. **Compressed evaluation**: Predicates evaluate directly against stripe dictionaries and FSST symbol tables before full string decompression.
4. **Length-only scans**: `LENGTH` / `OCTET_LENGTH` / empty-string projections read the CRC-verified `GLN1` length regions without materializing variable-width payloads.
