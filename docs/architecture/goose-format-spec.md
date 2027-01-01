---
title: "10. Native .goose Wire Specification"
description: Formal byte-accurate specification for immutable single-table .goose files — 64 KiB single-tail footer/trailer, rkyv FooterEnvelope evolution contract, StripeBatch, PGI1, GOF1, 13 active page encodings (0..=13), FSST dictionaries, nested column trees, and fail-closed invariants.
---

# 10. Native `.goose` Wire Specification

Parquet and Apache Iceberg are GooseDB's primary open interchange formats, yet cloud analytical workloads repeatedly hit two friction points in legacy Parquet layouts: multiple round-trips to fetch footers and page indexes over S3, and limited lightweight encodings for fast SIMD decoding and sub-page random lookups on hot NVMe tiers.

`.goose` is GooseDB's portable single-table columnar format (`FILE_VERSION = 1`, magic `GOOSEDB1`) designed for **single-tail 64 KiB opening on object storage**, **zero-allocation `rkyv` footer decoding**, **algebraic-first SIMD page encodings** (`PforFastLanes1024`, `AlpFloat`, `DictRle`, `Fsst`, `VariantShredded`), **sub-page tile random access**, **native pre-order nested `Struct`/`List`/`Map` trees**, and **CRC32-verified fail-closed corruption detection on every block**. One immutable file holds one table; SQL `COPY` creates a new file by default (`OVERWRITE true` replaces atomically). See [Native `.goose` Format](../reference/formats/goose-format.md) for SQL options and [Ch. 9: Storage, Cache & I/O Scheduling](./storage.md) for scan/cache integration.

## 1. File Layout & Framing

All byte offsets below are half-open intervals `[start, end)`. Multi-byte integers are little-endian. All checksums are IEEE CRC32 (`crc32fast`). `FILE_VERSION` on disk is `1`. Minimum valid file length is `68` bytes (`FILE_HEADER_BYTES + FILE_TRAILER_BYTES`).

| Offset | Size | Contents |
| --- | --- | --- |
| `0..8` | `8 B` | Front magic `b"GOOSEDB1"` |
| `8..10` | `2 B` | `version: u16 = 1` |
| `10..12` | `2 B` | `flags: u16 = 0` (non-zero fails closed) |
| `12..pgi_offset` | variable | Sequential immutable Stripes (column data pages, required sidecars, advisory skip indexes) |
| `pgi_offset..footer_offset` | variable | Contiguous `PGI1` Page Index region for all columns and stripes (column-major) |
| `footer_offset..file_len - 56` | `>= 1 B` | Stored `FooterEnvelope::V1(GooseFileFooter)` (`rkyv`, optional raw LZ4 block) |
| `file_len - 56..file_len` | `56 B` | Fixed `FileTrailer` |

### 1.1 `FileTrailer` & Fail-Closed Opening

Offsets below are relative to the start of the 56-byte trailer at `file_len - 56`.

| Bytes | Field | Semantics |
| --- | --- | --- |
| `0..8` | `footer_offset: u64` | Byte offset of stored footer (`>= 12`) |
| `8..12` | `footer_comp_len: u32` | Stored footer byte length (`>= 1`; `footer_offset + footer_comp_len == file_len - 56`) |
| `12..16` | `footer_uncomp_len: u32` | Uncompressed `rkyv` byte length (`1..=64 MiB`, anti-zip-bomb cap) |
| `16..20` | `footer_crc32: u32` | IEEE CRC32 over `[footer_offset .. file_len - 56)` |
| `20` | `footer_codec: u8` | `0` = uncompressed, `1` = raw LZ4 block (other values fail closed) |
| `21` | `reserved: u8` | Must be `0` |
| `22..24` | `version: u16` | Must equal `FILE_VERSION` (`1`) |
| `24..32` | `incompat_features: u64` | Reader-incompatible feature bitmask (see table below) |
| `32..40` | `ro_compat_features: u64` | Read-only-compatible feature bitmask (`0` in v1) |
| `40..44` | `reserved2: u32` | Must be `0` |
| `44..48` | `trailer_crc32: u32` | IEEE CRC32 over trailer bytes `0..44` |
| `48..56` | `magic: [u8; 8]` | Must equal `b"GOOSEDB1"` |

Defined `incompat_features` bits:

| Bit | Constant | Semantics |
| --- | --- | --- |
| `1 << 0` | `FILE_INCOMPAT_NESTED_TYPES` | Set **if and only if** the file carries a nested `Struct`/`List`/`Map` schema and the `goose.nested_tree.v1` footer extension. Flat-table files **must** set `incompat_features = 0`. |
| `1 << 1..63` | Reserved | Must be `0`. Unknown bits fail closed with `DataCorruption`. |

Readers validate the tail in strict fail-closed order:
`file_len >= 68` → `magic == b"GOOSEDB1"` → `trailer_crc32` → `version == 1` → `reserved == 0 && reserved2 == 0` → `incompat_features & !SUPPORTED == 0` → `footer_codec ∈ {0, 1}` → exact `footer_offset + footer_comp_len == file_len - 56` and `footer_offset >= 12` → `1 <= footer_uncomp_len <= 64 MiB` → codec length invariants → `footer_crc32` → LZ4 decompression (if `codec == 1`) → `rkyv::access::<ArchivedFooterEnvelope>` → schema, extension, and stripe validation.

The default tail read window is `64 KiB` (`DEFAULT_TAIL_READ_BYTES`). Because all `PGI1` page indexes are flushed contiguously right before `footer_offset`, small and medium files load both the footer and every page index in a single 64 KiB Range GET (zero extra I/O); larger files fetch the remaining footer or `PGI1` region in one contiguous Range GET. Writers try LZ4 when `footer_uncomp_len > 64 KiB` and keep compressed bytes only when strictly smaller.

## 2. `FooterEnvelope` Evolution Contract

`GooseFileFooter` is wrapped in a versioned zero-copy `rkyv` enum `FooterEnvelope`:

```rust
pub enum FooterEnvelope {
    V1(GooseFileFooter),
}
```

The format evolves across four orthogonal extension layers so `FooterEnvelope::V1` and `FILE_VERSION = 1` remain wire-stable without breaking zero-copy `rkyv` access:

1. **Additive metadata (`GooseFileFooter.extensions: Vec<(String, Vec<u8>)>`)**: Versioned `(key, payload)` records. Older readers ignore unknown optional keys; required keys are paired with a `FileTrailer.incompat_features` bit so older readers fail closed cleanly.
2. **Per-chunk auxiliary streams (`StripeBatch.streams`)**: Open `kind: u16` directory with mutually exclusive `STREAM_FLAG_REQUIRED (1 << 0)` (fail-closed on unknown kind) and `STREAM_FLAG_ADVISORY (1 << 1)` (fail-open skip on unknown kind).
3. **Per-page metadata (`PGI1`)**: Self-describing `fixed_entry_bytes`, `incompat_flags` / `compat_flags`, and extensible per-page TLV stat records (`kind: u8`, `len: u16`, `payload`).
4. **Breaking footer layout (`FooterEnvelope::V2(...)`)**: Reserved strictly for changes to `GooseFileFooter` itself. `V1` archives remain readable indefinitely alongside any future variant.

### 2.1 Defined Footer Extensions

| Key | Required Flag | Payload Wire Layout |
| --- | --- | --- |
| `"goose.length_stats.v1"` | None (optional) | `version: u8 = 1`, `col_count: u32`, followed by `col_count` strictly ascending entries `[col_idx: u32, global: LengthRange (17 B), stripe_count: u32, stripe_ranges: [LengthRange; stripe_count]]`. Persists exact `Utf8`/`Binary` byte/character length ranges for metadata-only `MIN/MAX(LENGTH(...))` folding and length-interval pruning. |
| `"goose.nested_tree.v1"` | `FILE_INCOMPAT_NESTED_TYPES` (`1 << 0`) | `version: u8 = 1`, `node_count: u32` (`== schema.fields.len()`), `child_counts: [u32; node_count]` in pre-order DFS order (see [Section 5](#5-nested-column-trees-file_incompat_nested_types)). |

### 2.2 `GooseFileFooter` & `StripeBatch`

`GooseFileFooter` holds `schema: GooseSchema`, `total_rows: u64`, `total_storage_bytes: u64`, `stripes: StripeBatch`, `column_summaries: Vec<TableColumnSummary>`, `options: WriteOptions`, `metadata: BTreeMap<String, String>`, `sort_keys: Vec<SortKey>`, and `extensions: Vec<(String, Vec<u8>)>`.

- `SortKey` identifies a clustering column by `field_id: u32` plus `descending: bool` and `nulls_first: bool`.
- `TableColumnSummary` stores `null_count: u64`, `storage_bytes: u64`, `logical_bytes: u64`, encoded `min_scalar` and `max_scalar`, `exact_distinct: Option<u64>`, and `hll_registers` (1,024-register HyperLogLog at `p = 10`, one byte per register, merged by element-wise maximum).
- `WriteOptions` records advisory `profile` (`FastQuery`, `Balanced`, `CompactArchive`), default `compression`, `target_stripe_bytes`, `target_column_chunk_bytes`, `stripe_rows`, `page_rows`, and per-column `column_options`.

`StripeBatch` stores `S` stripes (`<= 1,048,576`) across `C` columns (`<= 131,072`) as a column-major structure of arrays, where chunk `(stripe, column)` occupies index `chunk_idx = column * S + stripe`:

| Field | Length | Contents |
| --- | --- | --- |
| `stripe_ids`, `stripe_rows` | `S` | Stripe identifiers and root row counts (`1..=1,048,576`) |
| `uncompressed_len`, `logical_bytes`, `null_count` | `S * C` | Decoded page bytes, logical budget bytes, NULL row count |
| `distinct_kind`, `distinct_value` | `S * C` | `Unknown` (`0`), `Exact` (`1`), or `Approximate` (`2`) distinct count |
| `paged_data_offset`, `paged_data_len` | `S * C` | Byte span of the column chunk's pages (`data_len == 0` allowed only on empty `List`/`Map` child chunks) |
| `paged_page_index` | `S * C` | 24-byte `BlockSpan` of the chunk's `PGI1` page index in `[pgi_offset..footer_offset)` |
| `paged_page_count`, `paged_physical_type` | `S * C` | Page count and `PhysicalType` tag |
| `min_scalars`, `max_scalars` | `ScalarPool` | Stripe zone-map bounds (`offsets: [u32; S*C + 1]`, `data: Vec<u8>`) |
| `streams` | sparse | `StreamSpan { chunk_idx: u32, kind: u16, flags: u16, span: BlockSpan }`, strictly sorted by `(chunk_idx, kind)` |
| `chunk_metadata` | sparse | `(chunk_idx: u32, key: String, value: String)` sorted by `chunk_idx` |

`BlockSpan` is 24 bytes: `offset: u64`, `compressed_len: u32`, `uncompressed_len: u32`, `crc32: u32`.

`StreamKind` wire discriminants:

| `StreamKind` | Tag | Flag | Purpose |
| --- | --- | --- | --- |
| `Dictionary` | `1` | `REQUIRED` (`1 << 0`) | Stripe dictionary sidecar for `DictBitPack` and `DictRle` chunks |
| `FsstTable` | `2` | `REQUIRED` (`1 << 0`) | FSST symbol table for `PageEncoding::Fsst` and `DICT_ENTRIES_FSST` dictionaries |
| `ZstdDict` | `3` | `REQUIRED` (`1 << 0`) | Raw Zstandard dictionary buffer for `PageCodec::ZstdDict` |
| `BloomFilter` | `4` | `ADVISORY` (`1 << 1`) | Uncompressed XXH3-64 split-block Bloom filter |
| `PageDictMask` | `5` | `ADVISORY` (`1 << 1`) | Uncompressed code-to-page inverted bitmap |
| `VarlenOffsets` | `6` | `REQUIRED` (`1 << 0`) | `GOF1` block: split-stream variable-width offsets (`Utf8`/`Binary`) or `ChildPageSpans` (`List`/`Map`) |

`ScalarPool` bound type tags:

- `1` Boolean, `2..=5` `Int8..Int64`, `6..=9` `UInt8..UInt64`, `10` `Float32`, `11` `Float64`, `12` `Utf8`, `13` `Binary`, `14` `Date32`, `15` `i64` Unix-nanosecond timestamp, `16` `Decimal128`, `21` `i128` Unix-nanosecond wide timestamp.
- `17` (`Utf8`) and `18` (`Binary`) mark lower bounds truncated to a 64-byte prefix; truncated upper bounds increment the rightmost advanceable byte or Unicode scalar within 64 bytes under tag `12` or `13` (or omit the upper bound if none fits; legacy tags `19`/`20` decode as unbounded).
- Bounds are omitted for columns containing NaN, `Variant`, `Null`, `Struct`/`List`/`Map` structural nodes, or timestamps outside the `i64` nanosecond window.

### 2.3 Advisory Skip Indexes

Advisory spans in `StripeBatch.streams` (`STREAM_FLAG_ADVISORY`, `compressed_len == uncompressed_len`) are validated fail-open: invalid, out-of-bounds, or checksum-mismatched advisory spans are ignored without failing the scan.

| Stream kind | Written for | Wire layout |
| --- | --- | --- |
| `PageDictMask` (`5`) | Dictionary chunks with `>= 2` pages and `<= 4 KiB` bitmap | `rows * ceil(page_count / 8)` bytes, code-major. `rows` is dictionary cardinality (`<= 4,096`) or a power-of-two bucket count (`>= 64`); code `c` maps to `c` or `c & (rows - 1)`. Bit `p % 8` of byte `row * ceil(page_count / 8) + p / 8` is `1` iff page `p` contains that code. |
| `BloomFilter` (`4`) | `Int32`/`Date32`/`Int64`/`UInt64`/`Decimal`/`Utf8`/`Binary` chunks with `>= 1,024` non-null rows and `<= 262,144` distinct values | 8-byte header (`version: u8 = 1`, `hash: u8 = 1`, `reserved: [u8; 2] = 0`, `block_count: u32` in `1..=8,192`), followed by `block_count` 32-byte split blocks of eight `u32` words. |

Bloom filters hash values with **XXH3-64** (seed `0`) over little-endian `i64` (`Int32`/`Date32` sign-extended), `u64`, `i128` decimal mantissa, or raw UTF-8/binary bytes (10 bits/distinct value): block `((h >> 32) * block_count) >> 32`, word `i ∈ 0..8` bit `((h as u32).wrapping_mul(SALT[i])) >> 27` with `SALT = [0x47b6137b, 0x44974d91, 0x8824ad5b, 0xa2b7289d, 0x705495c7, 0x2df1424b, 0x9efc4947, 0x5c6bfb31]`.

## 3. Type System

Every column pairs one of seven `PhysicalType` tags with a `GooseLogicalType`.

| `PhysicalType` | Tag | Wire storage |
| --- | --- | --- |
| `Null` | `0` | No payload |
| `Boolean` | `1` | 1-bit flags (also validity storage for `Struct` nodes) |
| `Int64` | `2` | Signed 64-bit integers |
| `UInt64` | `3` | Unsigned 64-bit integers (also per-row lengths for `List`/`Map` nodes) |
| `Float64` | `4` | IEEE-754 bit patterns (`Float32` stored at native 4-byte width; `Float64` at 8-byte width) |
| `Int128` | `5` | Signed 128-bit integers |
| `Binary` | `6` | Variable-length byte slices |

| Logical Type | `PhysicalType` | Notes |
| --- | --- | --- |
| `Int8`/`Int16`/`Int32`/`UInt8`/`UInt16`/`UInt32` | `Int64` | `GooseLogicalType::Int { bit_width, is_signed }` |
| `Int64` / `UInt64` | `Int64` / `UInt64` | `None` or `Int { bit_width: 64, .. }` |
| `Float32` / `Float64` | `Float64` | `Float { bit_width: 32 }` / `None` |
| `Date32` | `Int64` | `Date` (days since 1970-01-01) |
| `TimestampMicros` | `Int64` or `Int128` | `Timestamp { timezone: None }` (`i64` Unix ns when all chunk values fit; widens per chunk to `i128` Unix ns otherwise) |
| `Decimal(p <= 18, s)` / `Decimal(p > 18, s)` | `Int64` / `Int128` | `Decimal { precision, scale }` (`1..=38`, `0..=precision`; wide chunks may narrow to `Int64` when all values fit) |
| `Utf8` / `Binary` / `Variant` | `Binary` | `Utf8` / `None` / `Variant` |
| `Null` | `Null` | `None` |
| `Extension { name, metadata }` | underlying | Degrades to physical type when `name` is unrecognized |
| `Struct` | `Boolean` | Requires `FILE_INCOMPAT_NESTED_TYPES` + `goose.nested_tree.v1` |
| `List` / `Map` | `UInt64` | Requires `FILE_INCOMPAT_NESTED_TYPES` + `goose.nested_tree.v1` + `GOF1` `ChildPageSpans` |

## 4. Paged Column Chunks, `PGI1`, Sidecars & Encodings

Every column chunk writes contiguous pages followed by optional required sidecars (`dict`, `fsst`, `zstd_dict`, `offsets`) and advisory `page_dict_mask` inside its stripe, while all `PGI1` page indexes are flushed contiguously in `[pgi_offset..footer_offset)`. Root and `Struct` sibling columns within a stripe align on identical page row boundaries (default `PAGE_ROWS = 4,096`).

```text
paged_data_offset
│ page 0 │ page 1 │ … │ page n-1 │ dict? │ fsst? │ zstd_dict? │ GOF1 offsets? │ page_dict_mask? │
```

### 4.1 `PGI1` Page Index

16-byte header followed by `page_count` variable-length entries:

| Header bytes | Field |
| --- | --- |
| `0..4` | Magic `b"PGI1"` |
| `4..6` | `version: u16 = 1` |
| `6..8` | `fixed_entry_bytes: u16 = 26` (readers skip bytes beyond `26` for forward compatibility) |
| `8..10` | `incompat_flags: u16` (`bit 0 = SUB_BLOCKS`, `bit 1 = SPLIT_OFFSETS`; unknown bits fail closed) |
| `10..12` | `compat_flags: u16` (ignored by v1 readers) |
| `12..16` | `page_count: u32` (must equal `paged_page_count`) |

Each entry:

| Entry bytes | Field |
| --- | --- |
| `0..4` | `rel_offset: u32` relative to `paged_data_offset` |
| `4..8` | `compressed_len: u32` |
| `8..12` | `uncompressed_len: u32` (`<= 64 MiB`, except `SubBlocks`) |
| `12..16` | `crc32: u32` over stored compressed page bytes |
| `16..20` | `num_rows: u32` (`>= 1`) |
| `20..24` | `null_count: u32` (`<= num_rows`) |
| `24` | `PageEncoding` (`u8`) |
| `25` | `PageCodec` (`u8`) |
| `26..28` | `stats_len: u16` |
| `28..28 + stats_len` | Stats TLV sequence (`kind: u8`, `len: u16`, `len` payload bytes; unknown kinds skipped) |

Defined TLV stat records:

- `STAT_KIND_MINMAX = 1`: bound tag (`1` `I64`, `2` `U64`, `3` `I128`, `4` `F64` bits, `5` two-byte `Bool`, `6` byte strings with `truncated_flags: u8` + `len: u16` + up to 64 B per bound). Readers prune byte bounds only when `truncated_flags == 0`.
- `STAT_KIND_SUB_BLOCKS = 2`: `count: u16` followed by `count` 21-byte descriptors (`rel_offset: u32`, `compressed_len: u32`, `uncompressed_len: u32`, `crc32: u32`, `num_rows: u32`, `codec: u8`).
- `STAT_KIND_LENGTH_RANGE = 3`: 17-byte `LengthRange` (`flags: u8` with `bit 0 = HAS_NON_NULL`, `bit 1 = ALL_ASCII`, `bit 2 = EXACT`, `bits 3..7 = 0`; `min_byte_len: u32`, `max_byte_len: u32`, `min_char_len: u32`, `max_char_len: u32`).

### 4.2 Sidecar Wire Layouts

#### Dictionary Sidecar (`StreamKind::Dictionary = 1`)

Begins with a 4-byte little-endian `header: u32`:

| Bits | Mask | Constant | Semantics |
| --- | --- | --- | --- |
| `31` | `0x8000_0000` | `DICT_ENTRIES_ZSTD` | Body is a Zstd frame holding plain dictionary entries |
| `30` | `0x4000_0000` | `DICT_ENTRIES_FSST` | Mutually exclusive with `DICT_ENTRIES_ZSTD`. Body is `[offsets: u32 LE × (count + 1)][fsst_encoded_bytes]` decoded with the chunk's `StreamKind::FsstTable` (O(1) single-entry decode: `entry[code] = fsst_decode(&payload[offsets[code]..offsets[code + 1]])`). Valid only on `Utf8`/`Binary` chunks. |
| `29..17` | `0x3FFE_0000` | `DICT_HEADER_RESERVED_MASK` | Reserved; must be `0` (non-zero fails closed) |
| `16..0` | `0x0001_FFFF` | `DICT_HEADER_COUNT_MASK` | `count` (`1..=65,536`, `MAX_DICT_CARD`) |

Plain (and Zstd-decompressed) dictionary body:
- Integer/Date/Timestamp/narrow-Decimal columns: `count` little-endian `i64` values (`count * 8` bytes).
- `Utf8`/`Binary` columns: `count` records of `[len: u32 LE][raw bytes]`.

#### FSST Symbol Table (`StreamKind::FsstTable = 2`)

`nsyms: u8` (`0..=255`), followed by `nsyms` entries of `[len: u8 (1..=8)][symbol bytes]`. Escape byte `0xFF` in encoded streams emits the next raw byte verbatim. Shared by `PageEncoding::Fsst` and `DICT_ENTRIES_FSST`.

#### Zstd Dictionary (`StreamKind::ZstdDict = 3`)

Raw Zstandard dictionary buffer referenced by `PageCodec::ZstdDict` pages.

#### `GOF1` Block (`StreamKind::VarlenOffsets = 6`)

Begins with a 12-byte header:

| Bytes | Field |
| --- | --- |
| `0..4` | Magic `b"GOF1"` |
| `4..6` | `version: u16 = 1` |
| `6` | `flags: u8`: `bit 0` = `OFFSETS_FLAG_IS_UTF8`, `bit 1` = `OFFSETS_FLAG_CHILD_SPANS`, `bits 2..7` = `0` |
| `7` | `reserved: u8 = 0` |
| `8..12` | `page_count: u32` (must equal `paged_page_count`) |

Two mutually exclusive modes selected by `flags & OFFSETS_FLAG_CHILD_SPANS`:

1. **Split-stream variable-width offsets (`flags & (1 << 1) == 0`, `Utf8`/`Binary` chunks with `PAGE_INDEX_INCOMPAT_SPLIT_OFFSETS`)**:
   - Immediately followed by `page_count` 9-byte directory entries (`comp_len: u32`, `uncomp_len: u32`, `codec: u8`), then `page_count` compressed page records.
   - Each decompressed page record starts with `page_flags: u8`:
     - `bits 0..2`: `kind` (`0 = AllNull`, `1 = Constant`, `2 = Variable`, `3` invalid)
     - `bit 2`: `PAGE_FLAG_IS_ASCII` (`1 << 2`)
     - `bit 3`: `PAGE_FLAG_HAS_UTF8_DELTA` (`1 << 3`, byte-to-char continuation delta stream present)
     - `bit 4`: `PAGE_FLAG_TILE_PREFIX` (`1 << 4`, emitted on `Variable` pages with `num_rows > 64`)
     - `bits 5..7`: reserved (`0`)
   - `Variable` page layout: `[page_flags: u8][NullHeader][tile_prefix: u32 LE × ceil(num_rows / 64) if PAGE_FLAG_TILE_PREFIX][FOR-bitpack byte_len: (min: u32, bw: u8, packed)][FOR-bitpack utf8_delta if HAS_UTF8_DELTA]`.
   - Each `tile_prefix[t]` holds the cumulative end byte offset of 64-row tile `t` within the page's pure contiguous data payload, enabling O(1) tile seek for sub-page random fetches and 64-lane vectorized scans.
   - `DictBitPack`, `DictRle`, all-Constant, and all-Null chunks emit zero offsets bytes.
2. **Nested parent-to-child page spans (`flags == OFFSETS_FLAG_CHILD_SPANS = 1 << 1`, `List`/`Map` chunks)**:
   - Immediately followed by `(page_count + 1)` little-endian `u64` cumulative child-row offsets (`offsets[0] == 0`, monotonically non-decreasing, `offsets[page_count] == M`).
   - Parent page `p` owns child rows `[offsets[p], offsets[p + 1])`. For standard 4,096-row child pages, parent page `p` maps directly to child page range `[offsets[p] >> 12 .. (offsets[p + 1] + 4095) >> 12)` (and zero child pages when `offsets[p] == offsets[p + 1]`).

### 4.3 `NullHeader`

Every decompressed page except `SubBlocks`, `VariantShredded`, and `GOF1` split-offset data pages begins with a `NullHeader`:

- `0`: all rows valid (1 byte total; body follows immediately).
- `1`: all rows NULL (1 byte total; empty body).
- `2`: mixed validity, followed by `ceil(num_rows / 8)` bitmap bytes where bit `i % 8` of byte `i / 8` is `1` for a non-null row.

Contiguous bit-packed lanes pack `bw`-bit unsigned integers LSB-first starting at bit `0` (`bw = 0` emits zero bytes).

### 4.4 `PageEncoding` (`0..=13`) & `PageCodec` (`0..=4`)

Tag `7` is intentionally unassigned and fails closed with `DataCorruption`.

| `PageEncoding` | Tag | Body layout after `NullHeader` |
| --- | --- | --- |
| `Constant` | `0` | Single value: 4 B (`Float32`), 8 B (`Int64`/`UInt64`/`Float64`), 16 B (`Int128`), 1 B (`Boolean`), or `len: u32` + bytes (`Binary`/`Utf8`/`Variant`). Omitted when all rows are NULL (including `Null` columns). |
| `Plain` | `1` | `num_rows` fixed-width values (4 B `Float32`, 8 B 64-bit, 16 B `Int128`), validity-order bits for `Boolean`, or inline byte strings (`min_len: u32`, `bw: u8`, bit-packed `len - min_len`, concatenated bytes) when not split-offset; pure concatenated bytes when `GOF1` split-offset is active. |
| `ForBitPack` | `2` | `min: i64` (`u64` for `UInt64`), `bw: u8`, contiguous LSB-first `value - min` lanes (`num_rows` values). |
| `DeltaBitPack` | `3` | `first: i64`, `bw: u8`, contiguous LSB-first zigzag deltas for rows `1..num_rows`. |
| `Rle` | `4` | `runs: u32`, `values_len: u32`, run values as `ForBitPack`, followed by `runs` LEB128 `run_len - 1` counts. |
| `DictBitPack` | `5` | `bw: u8` (`0..=16`), contiguous LSB-first dictionary codes indexing the chunk's `dict` sidecar. |
| `Fsst` | `6` | Inline `Plain` byte-string layout (or pure concatenated FSST bytes when `GOF1` split-offset is active) over FSST symbol streams using the chunk's `fsst` sidecar. |
| `SubBlocks` | `8` | Concatenated sub-blocks described by `STAT_KIND_SUB_BLOCKS` (`<= 1 MiB` each); each sub-block is an independently compressed `Plain` byte-string slice. |
| `ByteStreamSplit` | `9` | `W` byte-transposed lanes of `num_rows` bytes (`byte b` of row `r` at `b * num_rows + r`), `W ∈ {4, 8, 16}`. |
| `PforFastLanes1024` | `10` | `base: i64`, `bw: u8`, `exc_count: u16`, followed by `num_rows / 1024` 1,024-value transposed FastLanes blocks (`bw * 128` B each; logical index `j` at lane `j % 16`, row `j / 16`) + LSB-first tail (`ceil((num_rows % 1024) * bw / 8)` B). If `exc_count > 0`, appends `exc_bw: u8`, `exc_count` strictly increasing `u16` row indices, and `ceil(exc_count * exc_bw / 8)` high-bit patches (`delta >> bw`). |
| `AlpFloat` | `11` | `flags: u8` (`0 = f64`, `1 = f32`), `e: u8`, `f: u8` (`f <= e`), `bw: u8`, `min_enc` (8 B `i64` or 4 B `i32`), `exc_count: u16`, followed by 16 word-interleaved bit-packed lanes over `num_rows / 16` blocks + sequential tail for `round(v * 10^e * 10^-f) - min_enc`, then `exc_count` strictly increasing `u16` indices and raw IEEE-754 exception bit patterns. |
| `VariantShredded` | `12` | `num_fields: u8`, followed by typed shredded column descriptors (kind, key name, length-prefixed page) and an optional residual row-index + `Plain` `Variant` suffix. |
| `DictRle` | `13` | `num_runs: u16` (`1..=512`), `code_bw: u8` (`0..=16`), `reserved: u8 = 0`, `run_ends: [u16; num_runs]` (strictly increasing exclusive end row indices, `run_ends[num_runs - 1] == num_rows`), `run_codes: packed(code_bw, num_runs)` (`ceil(num_runs * code_bw / 8)` B LSB-first). Automatically selected on dictionary pages when `num_runs <= 512` and strictly smaller than `DictBitPack`. Supports O(log `num_runs`) random access and O(1) constant-tile checks. |

| `PageCodec` | Tag | Stored payload |
| --- | --- | --- |
| `None` | `0` | Uncompressed page bytes |
| `Lz4` | `1` | Raw LZ4 block (no length prefix) |
| `Zstd` | `2` | Zstandard frame (default level `3`; decoder window cap `2^22` B) |
| `ZstdDict` | `3` | Zstandard frame compressed with chunk's `zstd_dict` sidecar |
| `Snappy` | `4` | Raw Snappy block |

### 4.5 Algebraic-First Compression Gating & Sub-Page Random Row Fetch

Under `CodecChoice::Auto` with `EncoderProfile::FastQuery` or `Balanced`, random-access algebraic encodings (`Constant`, `Plain`, `ForBitPack`, `DictBitPack`, `DictRle`, `PforFastLanes1024`, `AlpFloat`, `Fsst`) remain uncompressed (`PageCodec::None`) unless general-purpose compression shrinks the page by **both `>= 20%` and `>= 512 B`**. `CompactArchive` and explicit codecs accept any byte reduction.

Because uncompressed algebraic pages stay byte-addressable on disk, `RowFetchPlan` (`goose_format::paged`) and `GooseFile::fetch_rows` issue **64-row tile sub-page reads** coalesced within 4 KiB windows (capped at 16 MiB) instead of downloading full 4,096-row pages:

- `Plain` fixed-width / `ForBitPack` / `DictBitPack`: header + needed 64-row null words + needed 64-row tile byte spans.
- `PforFastLanes1024`: header + needed 1,024-row FastLanes blocks (+ exception suffix when `exc_count > 0`).
- `GOF1` `PAGE_FLAG_TILE_PREFIX` variable-width payloads: exact byte span `[tile_start, tile_end)` per active 64-row tile.

## 5. Nested Column Trees (`FILE_INCOMPAT_NESTED_TYPES`)

Nested Arrow schemas (`Struct`, `List`, `LargeList`, `Map`) serialize inside `FILE_VERSION = 1` without changing `FooterEnvelope::V1`:

1. `FileTrailer.incompat_features` sets `FILE_INCOMPAT_NESTED_TYPES = 1 << 0` (flat-table files keep `0`).
2. `GooseFileFooter.extensions` carries `"goose.nested_tree.v1"`: `[version: u8 = 1][node_count: u32][child_counts: u32 × node_count]`.
3. `schema.fields` lists every structural and leaf node in **pre-order DFS** order:
   - **`Struct`** (`PhysicalType::Boolean`, `child_counts[i] = k`): stores validity bits (`Constant(true)` when non-null, `NullHeader` + `Constant(true)` when nullable). Its `k` direct child subtrees immediately follow in pre-order and share identical stripe row counts and page boundaries. Unprojected `Struct` sibling subtrees incur **zero I/O**.
   - **`List`** (`PhysicalType::UInt64`, `child_counts[i] = 1`): stores non-negative per-row element counts (`0` for null lists) and a required `GOF1` `ChildPageSpans` sidecar (`OFFSETS_FLAG_CHILD_SPANS`). Its child subtree holds `M = sum(lengths)` rows in the stripe.
   - **`Map`** (`PhysicalType::UInt64`, `child_counts[i] = 2`): stores non-negative per-row entry counts (`0` for null maps) and a required `GOF1` `ChildPageSpans` sidecar. Its two child subtrees are `key` (required `nullable == false`) and `value`, each holding `M = sum(lengths)` rows in the stripe.
   - **Empty child chunks (`M == 0`)**: When all parent `List`/`Map` rows in a stripe are empty or null, descendant chunks store `page_count = 0`, `data_len = 0`, `uncompressed_len = 0`, and a 16-byte empty `PGI1`.
   - **Parent-to-child page pruning**: Given pruned parent pages `{p}`, readers consult `ChildPageSpans` to map each `p` to `[c_p, c_{p+1})` and fetch only child pages overlapping those intervals (`0` child pages when `c_p == c_{p+1}`).

## 6. Sizing, Verification & Implementation

Writers default to 64 MiB stripes, 16 MiB column chunks, and 4,096 rows per page (capped at 1,048,576 rows/stripe). Every compressed page and block span is verified with IEEE CRC32 before decoding; any mismatch, out-of-bounds span, reserved bit, or invariant violation returns `FormatErrorKind::DataCorruption`.

Key source modules (zero internal `goose-*` dependencies in `crates/goose-format`):

- `crates/goose-format/src/file.rs`: `FileHeader`, `FileTrailer`, `FooterEnvelope::V1`, `GooseContainerWriter`, `GooseFileView`.
- `crates/goose-format/src/nested_tree.rs`: `NestedTree` (`goose.nested_tree.v1`) and `ChildPageSpans` (`OFFSETS_FLAG_CHILD_SPANS`).
- `crates/goose-format/src/paged/`: `PGI1` (`index.rs`), `GOF1` (`offsets.rs`, `offsets_view.rs`), `dict_rle.rs`, `pfor.rs`, `fastlanes.rs`, `alp.rs`, `fetch_plan.rs`, `decode_bytes.rs`, `encode.rs`.
- `crates/goose-format/src/fsst.rs`, `skip_index.rs`, `length_stats.rs`, `pruning.rs`: FSST, Bloom/PageDictMask, persisted length stats, and pruning algebra.
- `crates/goose-io/src/format/goose_db/`: storage/scan bridge (`scan/fetch_rows.rs`, `nested.rs` Arrow nested read/write).

```sh
cargo test -p goose-format --test unit
cargo test -p goose-io --test unit -- goose_fetch_rows
```

- **Previous:** [← 9. Storage, Cache & I/O Scheduling](./storage.md) · **Next:** [11. Distributed Stages & Shuffle →](./distributed.md)
