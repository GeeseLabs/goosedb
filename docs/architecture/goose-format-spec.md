---
title: "10. Native .goose Wire Specification"
description: Single-table columnar file layout, 64 KiB single-tail footer/trailer validation, 13 page encodings, skip indexes, and corruption invariants.
---

# 10. Native `.goose` Wire Specification

Parquet and Apache Iceberg are GooseDB's primary open interchange formats, yet cloud analytical workloads repeatedly hit two friction points in legacy Parquet layouts: multiple round-trips to fetch footers and page indexes over S3, and limited lightweight encodings for fast SIMD decoding on hot NVMe tiers.

`.goose` is GooseDB's portable, experimental single-table columnar format (`FILE_VERSION = 1`, magic `GOOSEDB1`) designed for **single-tail 64 KiB opening on object storage**, **zero-allocation `rkyv` footer decoding**, and **SIMD-friendly page encodings** (`PforFastLanes1024`, `AlpFloat`, `Fsst`, `VariantShredded`) with CRC32-verified corruption detection on every page. One immutable file holds one table; SQL `COPY` creates a new file by default (`OVERWRITE true` replaces atomically). See [Native `.goose` Format](../reference/formats/goose-format.md) for SQL options and [Ch. 9: Storage, Cache & I/O Scheduling](./storage.md) for scan/cache integration.

## File layout

Offsets below are half-open byte ranges. Integers are little-endian. Checksums use IEEE CRC32. The value of `FILE_VERSION` on disk is `1`.

| Offset | Contents |
| --- | --- |
| `0..8` | Magic `GOOSEDB1` |
| `8..10` | Version as `u16` |
| `10..12` | Flags as `u16`, zero |
| `12..pgi_offset` | Stripes (column data pages, required sidecars including `GOF1` `VarlenOffsets`, and advisory skip indexes) |
| `pgi_offset..footer_offset` | Contiguous `PGI1` Page Index region for all columns and stripes (column-major) |
| `footer_offset..file_len - 56` | Stored `FooterEnvelope::V1(GooseFileFooter)` |
| `file_len - 56..file_len` | Fixed `FileTrailer` |

### Trailer and opening

Offsets in this table are relative to the start of the 56-byte trailer.

| Bytes | Field |
| --- | --- |
| `0..8` | `footer_offset: u64` |
| `8..12` | `footer_comp_len: u32` (stored bytes) |
| `12..16` | `footer_uncomp_len: u32` (decoded bytes) |
| `16..20` | `footer_crc32: u32` over the stored footer |
| `20` | `footer_codec: u8` (`0` uncompressed, `1` raw LZ4 block) |
| `21` | Reserved, zero |
| `22..24` | Version as `u16` |
| `24..32` | `incompat_features: u64` |
| `32..40` | `ro_compat_features: u64` |
| `40..44` | Reserved, zero |
| `44..48` | `trailer_crc32: u32` over bytes `0..44` |
| `48..56` | Magic `GOOSEDB1` |

The default tail read covers up to 64 KiB. If the footer extends beyond that window, the reader fetches its byte range separately. The trailer decoder checks the magic, checksum, version, reserved bytes, incompatible features, codec and bounds. Both feature masks default to zero. Unknown incompatible bits prevent opening the file.

The footer starts at or after byte 12 and ends exactly at the trailer. Its decoded size is limited to 64 MiB. The writer tries LZ4 for footers larger than 64 KiB and keeps the compressed bytes only when smaller. Readers verify the stored checksum before decompression.

## Footer

The `rkyv` archive wraps `GooseFileFooter` inside a versioned zero-copy `FooterEnvelope::V1(...)` enum containing the schema, row and storage totals, a `StripeBatch`, column summaries, `WriteOptions`, key-value metadata, sort keys and extensions.

- All `PGI1` page indexes across every column and stripe are flushed contiguously right before `footer_offset`, so the initial 64 KiB tail read covers both footer and page indexes on small/medium files (zero extra I/O) and larger files can fetch them in a single contiguous Range GET.

- `SortKey` identifies a clustering column by `Field.id` along with `descending` and `nulls_first` flags.
- `TableColumnSummary` stores `null_count`, `storage_bytes`, `logical_bytes`, encoded `min_scalar` and `max_scalar`, an exact distinct count when known across stripes, and `hll_registers` (a 1,024-register HyperLogLog sketch at `p = 10`, one byte per register, merged by element-wise maximum).
- `extensions` carries optional versioned `(key, payload)` records ignored by older readers. Key `"goose.length_stats.v1"` persists exact `Utf8`/`Binary` length summaries without changing `FooterEnvelope::V1`: `version: u8 = 1`, `col_count: u32`, followed by `col_count` ascending entries `[col_idx: u32, global: LengthRange (17 B), stripe_count: u32, stripe_ranges: [LengthRange; stripe_count]]`. Files without this extension decode as unknown (`None`).
- `WriteOptions` persists advisory `profile`, default `compression`, `target_stripe_bytes`, `target_column_chunk_bytes`, `stripe_rows`, `page_rows`, and per-column `column_options`. The SQL names for `target_stripe_bytes` and `stripe_rows` are `ROW_GROUP_SIZE` and `ROW_GROUP_ROWS`.

### Stripe batches

`StripeBatch` stores `S` stripes across `C` columns as a column-major structure of arrays, where chunk `(stripe, column)` occupies index `column * S + stripe`.

| Field | Length | Contents |
| --- | --- | --- |
| `stripe_ids`, `stripe_rows` | `S` | Stripe identifiers and row counts |
| `uncompressed_len`, `logical_bytes`, `null_count` | `S * C` | Decoded page bytes, pre-decode logical budget charge, NULL row count |
| `distinct_kind`, `distinct_value` | `S * C` | `Unknown` (`0`), `Exact` (`1`), or `Approximate` (`2`) distinct count |
| `paged_data_offset`, `paged_data_len` | `S * C` | Byte span of the column chunk's pages |
| `paged_page_index` | `S * C` | 24-byte `BlockSpan` of the chunk's `PGI1` page index in the trailing contiguous region |
| `paged_page_count`, `paged_physical_type` | `S * C` | Page count and `PhysicalType` tag |
| `min_scalars`, `max_scalars` | `ScalarPool` | Stripe zone-map bounds |
| `streams` | sparse | Unified `StreamSpan { chunk_idx, kind, flags, span }` directory sorted by `(chunk_idx, kind)` |
| `chunk_metadata` | sparse | Chunk index, key and value tuples |

`BlockSpan` stores `offset: u64`, `compressed_len: u32`, `uncompressed_len: u32`, and `crc32: u32`. `StreamSpan` unifies all auxiliary chunk streams with an open wire discriminant `kind: u16` (`Dictionary = 1`, `FsstTable = 2`, `ZstdDict = 3`, `BloomFilter = 4`, `PageDictMask = 5`, `VarlenOffsets = 6`) and mutually exclusive `flags: u16` (`STREAM_FLAG_REQUIRED = 1 << 0` fail-closed vs `STREAM_FLAG_ADVISORY = 1 << 1` fail-open); unknown `REQUIRED` stream kinds fail closed, whereas unknown `ADVISORY` stream kinds are skipped forward-compatibly.

`ScalarPool` packs `N` byte slices using `offsets` (`N + 1` entries) and `data`; an empty slice denotes an omitted bound. Bound type tags are:

- `1` Boolean, `2..=5` `Int8..Int64`, `6..=9` `UInt8..UInt64`, `10` `Float32`, `11` `Float64`, `12` `Utf8`, `13` `Binary`, `14` `Date32`, `15` `i64` Unix-nanosecond timestamp, `16` `Decimal128`, `21` `i128` Unix-nanosecond wide timestamp.
- `17` (`Utf8`) and `18` (`Binary`) mark lower bounds truncated to a 64-byte prefix; truncated upper bounds increment the rightmost advanceable byte or Unicode scalar within 64 bytes under tag `12` or `13` (or omit the upper bound if none fits; legacy tags `19` and `20` are treated as unbounded).
- Bounds are omitted for columns containing NaN, `Variant` or `Null` columns, and timestamps outside the `i64` nanosecond window.

### Skip indexes

Skip indexes reside in the data region and are indexed in `StripeBatch.streams` with `STREAM_FLAG_ADVISORY`, stored uncompressed (`compressed_len == uncompressed_len`) with a CRC32 checksum. Invalid, out-of-bounds, disordered, or checksum-mismatched advisory spans are ignored without failing the scan.

| Stream kind | Written for | Entry wire layout |
| --- | --- | --- |
| `PageDictMask` (`5`) | Dictionary chunks with `>= 2` pages and `<= 4 KiB` bitmap | `rows * ceil(page_count / 8)` bytes, code-major. `rows` is the dictionary size (up to `4,096`) or a power-of-two bucket count (`>= 64`) smaller than the dictionary; code `c` maps to `c` or `c & (rows - 1)`. Bit `p % 8` of byte `row * ceil(page_count / 8) + p / 8` is set when page `p` contains that row's code. |
| `BloomFilter` (`4`) | `INTEGER`, `DATE`, `BIGINT`, `UBIGINT`, `DECIMAL`, `VARCHAR`, and `VARBINARY` chunks with `>= 1,024` non-null rows and up to `262,144` distinct values (`>= 32` for dictionary chunks, `>= 2` otherwise) | 8-byte header (`version: u8 = 1`, `hash: u8 = 1`, two zero bytes, `block_count: u32` in `1..=8,192`), followed by `block_count` 32-byte split blocks of eight `u32` words. |

Stripe Bloom filters use **XXH3-64** with seed `0` over the little-endian 64-bit integer (`INTEGER` and `DATE` sign-extended to `i64`), `u64`, `i128` decimal mantissa, or raw UTF-8/binary bytes:

- Writers allocate 10 bits per distinct value.
- Hash `h` selects split block `((h >> 32) * block_count) >> 32`.
- Word `i` (`0..8`) sets bit `((h as u32) * SALT[i]) >> 27` using wrapping `u32` multiplication and `SALT = [0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]`.

## Types

Every column pairs one of seven `PhysicalType` tags with a `GooseLogicalType` enum that reconstructs the SQL type.

| `PhysicalType` | Tag | Wire values |
| --- | --- | --- |
| `Null` | `0` | No payload |
| `Boolean` | `1` | 1-bit flags |
| `Int64` | `2` | Signed 64-bit integers |
| `UInt64` | `3` | Unsigned 64-bit integers |
| `Float64` | `4` | IEEE-754 floating-point bit patterns (`Float32` stored at native 4-byte width in `Plain`/`Constant`/`ByteStreamSplit`/`AlpFloat`; `Float64` at 8-byte width) |
| `Int128` | `5` | Signed 128-bit integers |
| `Binary` | `6` | Variable-length byte slices |

| SQL type | `PhysicalType` | `LogicalType` |
| --- | --- | --- |
| `Int8`, `Int16`, `Int32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: true }` |
| `UInt8`, `UInt16`, `UInt32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: false }` |
| `Int64` / `UInt64` | `Int64` / `UInt64` | none |
| `Float32` / `Float64` | `Float64` | `LogicalFloat { bit_width: 32 }` / none |
| `Date32` | `Int64` | `LogicalDate` (days since 1970-01-01) |
| `TimestampMicros` | `Int64` or `Int128` | `LogicalTimestamp` (`i64` Unix nanoseconds when every non-null value in the chunk fits; wide chunks widen to `Int128` `i128` Unix nanoseconds with full `PageMinMax::I128` zone maps) |
| `Decimal(p <= 18, s)` / `Decimal(p > 18, s)` | `Int64` / `Int128` | `LogicalDecimal { precision, scale }` |
| `Utf8` / `Binary` / `Variant` | `Binary` | `LogicalUtf8` / none / `LogicalVariant` |
| `Null` | `Null` | none |

`LogicalExtension { name, metadata }` degrades gracefully to its underlying physical type for readers that do not recognize `name`. `LogicalList`, `LogicalStruct`, and `LogicalMap` are reserved schema entries rejected by v1 readers.

## Paged column chunks

Every column chunk writes contiguous pages and optional required sidecars (`dict`, `fsst`, `zstd_dict`, `offsets`) inside its stripe, while all `PGI1` page indexes across the file are flushed contiguously right before the footer. All columns within a stripe align on identical page row boundaries so page pruning applies across projected columns without row-offset translation.

```text
paged_data_offset
│ page 0 │ page 1 │ … │ page n-1 │ dict? │ fsst? │ zstd_dict? │ GOF1 offsets? │ page_dict_mask? │
```

### `PGI1` page index

The page index starts with a 16-byte header followed by `page_count` variable-length entries.

| Header bytes | Field |
| --- | --- |
| `0..4` | Magic `PGI1` |
| `4..6` | `version: u16 = 1` |
| `6..8` | `fixed_entry_bytes: u16 = 26` (readers skip trailing fixed bytes added by newer minor layouts) |
| `8..10` | `incompat_flags: u16` (bit `0` is `PAGE_INDEX_INCOMPAT_SUB_BLOCKS`, bit `1` is `PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS`; any other bit fails with `DataCorruption`) |
| `10..12` | `compat_flags: u16` (ignored by v1 readers) |
| `12..16` | `page_count: u32` (must match `paged_page_count`) |

| Entry bytes | Field |
| --- | --- |
| `0..4` | `rel_offset: u32` from `paged_data_offset` |
| `4..8` | `compressed_len: u32` |
| `8..12` | `uncompressed_len: u32` (`<= 64 MiB`, except `SubBlocks`) |
| `12..16` | `crc32: u32` over stored compressed page bytes |
| `16..20` | `num_rows: u32` (`>= 1`) |
| `20..24` | `null_count: u32` |
| `24` | `PageEncoding` (`u8`) |
| `25` | `PageCodec` (`u8`) |
| `26..28` | `stats_len: u16` |
| `28..28 + stats_len` | Stats TLV records (`kind: u8`, `len: u16`, `len` payload bytes) |

Defined TLV record kinds:

- `STAT_KIND_MINMAX = 1`: bound tag (`1` `I64`, `2` `U64`, `3` `I128`, `4` `F64` bits, `5` two-byte Boolean, `6` byte strings with `truncated_flags: u8` followed by `len: u16` and up to 64 bytes per bound). Readers prune byte bounds only when neither side is flagged truncated.
- `STAT_KIND_SUB_BLOCKS = 2`: `count: u16` followed by `count` 21-byte sub-block descriptors (`rel_offset: u32`, `compressed_len: u32`, `uncompressed_len: u32`, `crc32: u32`, `num_rows: u32`, `codec: u8`).
- `STAT_KIND_LENGTH_RANGE = 3`: 17-byte exact/bounded length range for `Utf8` and `Binary` pages (`flags: u8` with bit `0` `HAS_NON_NULL`, bit `1` `ALL_ASCII`, bit `2` `EXACT`, reserved bits `3..=7` zero; `min_byte_len: u32`, `max_byte_len: u32`, `min_char_len: u32`, `max_char_len: u32`). For `Binary`, character lengths equal byte lengths and `ALL_ASCII` is `0`. Older files without this TLV decode to `None`.

### Sidecars

| Sidecar | Wire layout |
| --- | --- |
| `dict` | Stripe dictionary for `DictBitPack` pages. Integers: `count: u32` followed by `count` `i64` values. Byte strings: `count: u32` followed by `len: u32` and raw bytes per entry. |
| `fsst` | FSST symbol table: `nsyms: u8` (`<= 255`), followed by `len: u8` (`1..=8`) and symbol bytes per entry. |
| `zstd_dict` | Raw Zstandard dictionary buffer referenced by `ZstdDict` pages. |
| `offsets` (`GOF1`) | Split-stream `StreamKind::VarlenOffsets` physical block for non-dictionary variable-width (`Utf8`/`Binary`) chunks: 12-byte header (`GOF1`, `version: u16 = 1`, `flags: u8`, `reserved: u8`, `page_count: u32`), per-page 9-byte directory (`comp_len`, `uncomp_len`, `codec`), and per-page `[flags(kind, is_ascii, has_utf8_delta) + validity + FOR-bitpack byte_len + 1-bit is_ascii-gated utf8_delta]`. Data pages hold pure contiguous payload bytes; `DictBitPack`, all-Constant, and all-Null chunks emit zero offsets bytes. |

### Page wire encodings and codecs

Page encoding tags describe stored data. SQL accepts a subset of these names. The writer can choose `PforFastLanes1024` and `AlpFloat` automatically.

Each decompressed page except `SubBlocks` and `VariantShredded` begins with a 1-byte null header.

- `0`: no NULL rows (body follows immediately).
- `1`: all rows are NULL (empty body).
- `2`: mixed validity, followed by `ceil(num_rows / 8)` bitmap bytes where bit `i % 8` of byte `i / 8` is `1` for a non-null row.

Contiguous bit-packed lanes pack `bw`-bit unsigned integers LSB-first starting at bit `0` (`bw = 0` emits zero bytes).

| `PageEncoding` | Tag | Body layout after null header |
| --- | --- | --- |
| `Constant` | `0` | Single value: 4 B (`Float32`), 8 B (`Int64`/`UInt64`/`Float64`), 16 B (`Int128`), 1 B (`Boolean`), or `len: u32` + bytes (`Binary`/`Utf8`/`Variant`). Omitted when all rows are NULL (including `Null` columns). |
| `Plain` | `1` | `num_rows` fixed-width values (4 B for `Float32`, 8 B for 64-bit types, or 16 B for `Int128`), packed validity-order bits for `Boolean`, or byte strings (`min_len: u32`, `bw: u8`, bit-packed `len - min_len` lanes, concatenated bytes) for `Utf8`/`Binary`/`Variant`. |
| `ForBitPack` | `2` | `min: i64` (`u64` for `UInt64`), `bw: u8`, contiguous LSB-first `value - min` lanes. |
| `DeltaBitPack` | `3` | `first: i64`, `bw: u8`, contiguous LSB-first zigzag deltas for rows `1..num_rows`. |
| `Rle` | `4` | `runs: u32`, `values_len: u32`, run values encoded as a `ForBitPack` body, followed by `runs` LEB128 `run_len - 1` counts. |
| `DictBitPack` | `5` | `bw: u8`, contiguous LSB-first dictionary codes indexing the stripe's `dict` sidecar (up to `65,536` entries, `MAX_DICT_CARD`). |
| `Fsst` | `6` | `Plain` byte-string layout over FSST-compressed symbol streams using the chunk's `fsst` sidecar (`0xFF` escapes a literal byte). Equality and prefix `LIKE` predicates evaluate directly on encoded bytes. |
| `SubBlocks` | `8` | Concatenated sub-blocks described by `STAT_KIND_SUB_BLOCKS` (at most `1 MiB` each, `MAX_PAGE_SUB_BLOCK_BYTES`); each sub-block is an independently compressed `Plain` byte-string page with its own null header. |
| `ByteStreamSplit` | `9` | `W` byte-transposed lanes of `num_rows` bytes (`byte b` of row `r` at `b * num_rows + r`), where `W = 4` for `Float32`, `W = 8` for 64-bit types, and `W = 16` for `Int128`. |
| `PforFastLanes1024` | `10` | Patched frame-of-reference (`base: i64`, `bw: u8`, `exc_count: u16`), followed by `num_rows / 1024` 1,024-value transposed FastLanes blocks (`bw * 128` B each: 16 interleaved `u64` lanes where logical index `j` maps to lane `j % 16`, row `j / 16`) plus an LSB-first tail of `ceil((num_rows % 1024) * bw / 8)` B. When `exc_count > 0`, appends `exc_bw: u8`, `exc_count` strictly increasing `u16` row indices, and `ceil(exc_count * exc_bw / 8)` LSB-first high-bit patches (`delta >> bw`). |
| `AlpFloat` | `11` | Adaptive lossless decimal-scaled floats (`flags: u8` where `0 = f64` and `1 = f32`, `e: u8`, `f: u8` with `f <= e`, `bw: u8`, `min_enc` as 8 B `i64` or 4 B `i32`, `exc_count: u16`), followed by 16 word-interleaved bit-packed lanes over `blocks = num_rows / 16` (`16 * ceil(blocks * bw / 8)` B) plus a sequential tail (`ceil((num_rows % 16) * bw / 8)` B) for `round(v * 10^e * 10^-f) - min_enc`, then `exc_count` strictly increasing `u16` row indices and `exc_count` raw IEEE-754 8 B / 4 B exception bit patterns for any value whose reconstruction is not bit-exact. |
| `VariantShredded` | `12` | A `u8` count of typed object fields, each with a kind, name and length-prefixed body. An optional suffix stores row numbers and a residual `Plain` `Variant` page. |

| `PageCodec` | Tag | Stored payload |
| --- | --- | --- |
| `None` | `0` | Uncompressed page bytes |
| `Lz4` | `1` | Raw LZ4 block without a prepended length |
| `Zstd` | `2` | Zstandard frame (default level `3`; decoders cap window size at `2^22` B) |
| `ZstdDict` | `3` | Zstandard frame compressed with the chunk's `zstd_dict` sidecar |
| `Snappy` | `4` | Raw Snappy block |

Every compressed page must decode to `uncompressed_len` bytes and pass its `PGI1` CRC32 check before rows or aggregates are read; any mismatch returns `DataCorruption`.

## Sizing and scan invariants

Writers target 64 MiB per stripe, 16 MiB per column chunk and 4,096 rows per page. Automatic sizing caps stripes at 1,048,576 rows. `ROW_GROUP_ROWS` selects an explicit target in that range. Scans charge `logical_bytes` against the scan budget and can prune stripes, pages and encoded values.

## Implementation and verification

The header, trailer and footer are defined in `crates/goose-format/src/file.rs`. The SQL encoding choices are defined in `crates/goose-format/src/encoding.rs`. The file tests cover round trips, tail reads, footer compression, version checks, truncation and checksum failures.

```sh
cargo test -p goose-format --test goose_file
```

- `crates/goose-format/src/paged/` (`pfor.rs`, `fastlanes.rs`, `alp.rs`, `decode.rs`, `encode.rs`, `snappy.rs`): `PGI1` page index, page encodings, codecs, and packed decoders.
- `crates/goose-format/src/fsst.rs`: FSST symbol tables and compressed-domain predicates.
- `crates/goose-format/src/skip_index.rs`: page dictionary bitmaps and XXH3-64 split-block Bloom filters.
- `crates/goose-format/src/stripe.rs`: stripe buffering and flush thresholds.
- **Previous:** [← 9. Storage, Cache & I/O Scheduling](./storage.md) · **Next:** [11. Distributed Stages & Shuffle →](./distributed.md)
