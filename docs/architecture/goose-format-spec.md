---
title: .goose v2 Wire Specification
description: Byte-level v2 wire layout, root slots, rkyv catalog, page encodings, skip indexes, and compatibility corpus for the native .goose format.
---

# `.goose` v2 Wire Specification

`.goose` is GooseDB's single-file, multi-table columnar format. A file holds append-only column data, an `rkyv` 0.8 catalog, and two alternating 80-byte root slots (plus an 80-byte tail footer) that make every commit atomic. Every offset, tag, and constant on this page matches the format crate in `crates/goose-format/src/`, the storage integration in `crates/goose-io/src/goose_db/`, and the frozen fixtures in `crates/goose-format/tests/fixtures/goose_compat/`.

For SQL write options, compression profiles, and `OPTIMIZE DATABASE` commands, see [Native `.goose` Format](../reference/formats/goose-format.md); for `goose-io` architecture, see [Storage and formats](./storage.md). All integers on disk are little-endian, and every checksum is IEEE CRC32 (`crc32fast`).

## File layout

A `.goose` file consists of two 80-byte root slots at the front, an append-only data region, and, for each commit, a catalog segment followed by an 80-byte footer.

| Offset | Size | Contents |
| --- | --- | --- |
| `0..80` | 80 B | Root slot 0 (odd generations) |
| `80..160` | 80 B | Root slot 1 (even generations) |
| `160..` (`DATA_START`) | variable | Column data pages, page indexes, sidecars, skip indexes, and catalog segments |
| `catalog_offset..committed_len - 80` | `compressed_len` | Catalog segment of the committed generation |
| `committed_len - 80..committed_len` | 80 B | Footer: the committed root encoded in footer layout |

Bytes past `committed_len` are ignored. They belong to an interrupted commit or a truncated trailing write.

### Root slots

Writing a new file with its first table publishes a generation-1 snapshot, and adding a table to a previously committed empty catalog advances to the next generation. Generation `g` is written to slot `(g - 1) % 2`, keeping the previous commit intact while the new generation is published.

| Header bytes | Footer bytes | Field |
| --- | --- | --- |
| `0..8` | `72..80` | Magic `GOOSEDB1` |
| `8..10` | `60..62` | `version: u16`, always `2` |
| `10` | `62` | `catalog_codec: u8` (`0` uncompressed, `1` LZ4 block) |
| `11..16` | `63..68` | Reserved, must be zero |
| `16..24` | `44..52` | `incompat_features: u64` |
| `24..32` | `52..60` | `ro_compat_features: u64` |
| `32..40` | `0..8` | `generation: u64`, starts at `1` |
| `40..48` | `8..16` | `committed_len: u64` |
| `48..56` | `16..24` | `catalog_offset: u64` |
| `56..64` | `24..32` | `compressed_len: u64` of the stored catalog segment |
| `64..72` | `32..40` | `uncompressed_len: u64` of the `rkyv` catalog |
| `72..76` | `40..44` | `catalog_crc32: u32` over the stored catalog bytes |
| `76..80` | `68..72` | Root CRC32 over every preceding byte of the root |

The header starts with `GOOSEDB1` so readers identify the format from offset zero. The footer ends with `GOOSEDB1` so a suffix read identifies a complete commit from the tail.

A root is valid when `generation > 0`, `catalog_offset >= 160`, `catalog_offset + compressed_len + 80 == committed_len <= file length`, and `0 < uncompressed_len <= 64 MiB`. With `catalog_codec = 0`, the stored length equals `uncompressed_len`; with `catalog_codec = 1`, it is at most the LZ4 block bound for `uncompressed_len`.

### Opening and feature negotiation

A local reader decodes both root slots and selects the valid root with the highest generation.

- A slot whose magic or root CRC fails is treated as torn or unwritten, and the reader falls back to the other slot.
- A slot whose CRC passes but which carries an unknown `version`, unknown `catalog_codec`, non-zero reserved byte, unknown `incompat_features` bit, or invalid byte bounds fails immediately with `DataCorruption`. The reader never rolls back to an older generation across a valid-CRC incompatible root.
- Unknown `ro_compat_features` bits permit reads, while appends, overwrites, and `DROP TABLE` fail with `InvalidSql` and leave the file unchanged.

v2 readers define no active feature bits in either mask. Bit `0` of `incompat_features` (`INCOMPAT_FEATURE_OUT_OF_LINE_BLOBS`) is reserved for out-of-line large values in `StripeBatch.blob_spans`; no v2 writer sets it.

A remote open fetches up to the last `512 KiB` (`REMOTE_TAIL_BYTES`). When the store supports suffix range requests (`ObjectStore::try_read_suffix`), one suffix `GET` returns both the tail bytes and the object length without a preceding `HEAD`. Otherwise the reader issues one `HEAD` followed by a tail range `GET`. When the catalog segment fits inside that 512 KiB window, opening completes in a single data transfer; larger catalogs, delta base segments, or missing footers issue additional bounded range reads.

### Commits

A local commit appends data pages, the catalog segment, and the 80-byte footer, then calls `sync_data`. Next, it writes the updated 80-byte root into its alternating header slot and calls `sync_data` a second time. Remote commits upload the new object with conditional publication (`write_if_match`, or `write_if_not_exists` when creating the object).

## Catalog

The catalog is a 16-byte-prefixed `rkyv` 0.8 archive (`magic = b"GSDB"`, table/stripe/field count guards) with root type `CatalogSegment`, defined in `crates/goose-format/src/catalog.rs`. Readers copy raw bytes into 16-byte-aligned immutable storage (`AlignedVec<16>`), validate bounds and `bytecheck` invariants once on open, and read archived metadata fields zero-copy in place.

### Segments and delta chains

Each `CatalogSegment` is either a full snapshot or an incremental delta.

- A snapshot lists every live table in `tables`.
- A delta references its predecessor in `base` (`CatalogSegmentRef` with offset, byte lengths, CRC32, and codec) and carries `ops`.
- Delta operation tags are `PutTable` (`1`), `DropTable` (`2`), and `AppendStripes` (`3`). `AppendStripes` attaches a `StripeBatch`, merged column summaries, and updated row and byte totals to an existing table.

Appends write delta segments until the chain reaches `16` deltas (`MAX_CATALOG_DELTA_CHAIN`) or `64 MiB` of cumulative uncompressed catalog bytes. The next commit writes a full checkpoint snapshot at depth `0`.

### Catalog compression

Catalog segments up to `64 KiB` stay uncompressed (`catalog_codec = 0`) so small opens skip decompression. Larger segments use one LZ4 block (`catalog_codec = 1`) when LZ4 saves at least 15% of the uncompressed size; otherwise they remain uncompressed.

### Tables

`TableEntry` records the table name, `Schema`, `next_stripe_id`, `total_rows`, `total_storage_bytes`, a `StripeBatch`, per-column `TableColumnSummary` entries, `TableWriteOptions`, key-value `metadata`, and `sort_keys`.

- `SortKey` identifies a clustering column by `Field.id` along with `descending` and `nulls_first` flags.
- `TableColumnSummary` stores `null_count`, `storage_bytes`, `logical_bytes`, encoded `min_scalar` and `max_scalar`, an exact distinct count when known across stripes, and `hll_registers` (a 1,024-register HyperLogLog sketch at `p = 10`, one byte per register, merged by element-wise maximum).
- `TableWriteOptions` persists advisory `profile`, default `compression`, `target_stripe_bytes`, `target_column_chunk_bytes`, `stripe_rows`, `page_rows`, and per-column `column_options`. Readers always trust the page row counts recorded in `PGI1`.

### Stripe batches

`StripeBatch` stores `S` stripes across `C` columns as a column-major structure of arrays, where chunk `(stripe, column)` occupies index `column * S + stripe`.

| Field | Length | Contents |
| --- | --- | --- |
| `stripe_ids`, `stripe_rows` | `S` | Stripe identifiers and row counts |
| `uncompressed_len`, `logical_bytes`, `null_count` | `S * C` | Decoded page bytes, pre-decode logical budget charge, NULL row count |
| `distinct_kind`, `distinct_value` | `S * C` | `Unknown` (`0`), `Exact` (`1`), or `Approximate` (`2`) distinct count |
| `paged_data_offset`, `paged_data_len` | `S * C` | Byte span of the column chunk's pages |
| `paged_page_index` | `S * C` | 24-byte `BlockSpan` of the chunk's `PGI1` page index |
| `paged_page_count`, `paged_physical_type` | `S * C` | Page count and `PhysicalType` tag |
| `min_scalars`, `max_scalars` | `PackedBytePool` | Stripe zone-map bounds |
| `dict_spans`, `fsst_spans`, `zstd_dict_spans` | sparse | `IndexedBlockSpan` sidecars sorted by chunk index |
| `blob_spans` | sparse | Reserved; never written in v2 |
| `chunk_metadata` | sparse | `IndexedKeyValue` entries sorted by chunk index |
| `bloom_spans`, `page_dict_mask_spans` | sparse | Optional skip-index spans |

`BlockSpan` stores `offset: u64`, `compressed_len: u32`, `uncompressed_len: u32`, and `crc32: u32`. `IndexedBlockSpan` pairs `chunk_idx: u32` with `span: BlockSpan`.

`PackedBytePool` packs `N` byte slices using `offsets` (`N + 1` entries) and `data`; an empty slice denotes an omitted bound. Bound type tags are:

- `1` Boolean, `2..=5` `Int8..Int64`, `6..=9` `UInt8..UInt64`, `10` `Float32`, `11` `Float64`, `12` `Utf8`, `13` `Binary`, `14` `Date32`, `15` Unix-nanosecond timestamp, `16` `Decimal128`.
- `17` (`Utf8`) and `18` (`Binary`) mark lower bounds truncated to a 64-byte prefix; truncated upper bounds increment the rightmost advanceable byte or Unicode scalar within 64 bytes under tag `12` or `13` (or omit the upper bound if none fits; legacy tags `19` and `20` are treated as unbounded).
- Bounds are omitted for columns containing NaN, `Variant` or `Null` columns, and timestamps outside the `i64` nanosecond window.

### Skip indexes

Skip indexes reside in the data region so catalog size scales only with schema width and stripe count. Both `page_dict_mask_spans` and `bloom_spans` are sparse `IndexedBlockSpan` vectors stored uncompressed (`compressed_len == uncompressed_len`) with a CRC32 checksum. Invalid, out-of-bounds, or checksum-mismatched skip-index spans are ignored without failing the scan.

| Field | Written for | Entry wire layout |
| --- | --- | --- |
| `page_dict_mask_spans` | Dictionary chunks with `>= 2` pages and `<= 4 KiB` bitmap | `rows * ceil(page_count / 8)` bytes, code-major. `rows` is the dictionary size (up to `4,096`) or a power-of-two bucket count (`>= 64`) smaller than the dictionary; code `c` maps to `c` or `c & (rows - 1)`. Bit `p % 8` of byte `row * ceil(page_count / 8) + p / 8` is set when page `p` contains that row's code. |
| `bloom_spans` | `INTEGER`, `DATE`, `BIGINT`, `UBIGINT`, `DECIMAL`, `VARCHAR`, and `VARBINARY` chunks with `>= 1,024` non-null rows and up to `262,144` distinct values (`>= 32` for dictionary chunks, `>= 2` otherwise) | 8-byte header (`version: u8 = 1`, `hash: u8 = 1`, two zero bytes, `block_count: u32` in `1..=8,192`), followed by `block_count` 32-byte split blocks of eight `u32` words. |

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
| `Float64` | `4` | IEEE-754 binary64 bit patterns (`Float32` widened on `Plain`/`Constant` pages, native width in `AlpFloat`) |
| `Int128` | `5` | Signed 128-bit integers |
| `Binary` | `6` | Variable-length byte slices |

| SQL type | `PhysicalType` | `LogicalType` |
| --- | --- | --- |
| `Int8`, `Int16`, `Int32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: true }` |
| `UInt8`, `UInt16`, `UInt32` | `Int64` | `LogicalInt { bit_width: 8/16/32, is_signed: false }` |
| `Int64` / `UInt64` | `Int64` / `UInt64` | none |
| `Float32` / `Float64` | `Float64` | `LogicalFloat { bit_width: 32 }` / none |
| `Date32` | `Int64` | `LogicalDate` (days since 1970-01-01) |
| `TimestampMicros` | `Int64` | `LogicalTimestamp` (Unix nanoseconds; out-of-range chunks fall back to microsecond `Frame` pages without stripe bounds) |
| `Decimal(p <= 18, s)` / `Decimal(p > 18, s)` | `Int64` / `Int128` | `LogicalDecimal { precision, scale }` |
| `Utf8` / `Binary` / `Variant` | `Binary` | `LogicalUtf8` / none / `LogicalVariant` |
| `Null` | `Null` | none |

`LogicalExtension { name, metadata }` degrades gracefully to its underlying physical type for readers that do not recognize `name`. `LogicalList`, `LogicalStruct`, and `LogicalMap` are reserved schema entries rejected by v1 readers.

## Paged column chunks

Every column chunk writes contiguous pages, optional uncompressed sidecars, and a trailing `PGI1` page index. All columns within a stripe align on identical page row boundaries so page pruning applies across projected columns without row-offset translation.

```text
paged_data_offset
│ page 0 │ page 1 │ … │ page n-1 │ dict? │ fsst? │ zstd_dict? │ PGI1 page index │
```

### `PGI1` page index

The page index starts with a 16-byte header followed by `page_count` variable-length entries.

| Header bytes | Field |
| --- | --- |
| `0..4` | Magic `PGI1` |
| `4..6` | `version: u16 = 1` |
| `6..8` | `fixed_entry_bytes: u16 = 26` (readers skip trailing fixed bytes added by newer minor layouts) |
| `8..10` | `incompat_flags: u16` (bit `0` is `PAGE_INDEX_INCOMPAT_SUB_BLOCKS`; any other bit fails with `DataCorruption`) |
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

### Sidecars

| Sidecar | Wire layout |
| --- | --- |
| `dict` | Stripe dictionary for `DictBitPack` pages. Integers: `count: u32` followed by `count` `i64` values. Byte strings: `count: u32` followed by `len: u32` and raw bytes per entry. |
| `fsst` | FSST symbol table: `nsyms: u8` (`<= 255`), followed by `len: u8` (`1..=8`) and symbol bytes per entry. |
| `zstd_dict` | Raw Zstandard dictionary buffer referenced by `ZstdDict` pages. |

### Page wire encodings and codecs

Every decompressed page except `Frame` and `SubBlocks` begins with a 1-byte null header:

- `0`: no NULL rows (body follows immediately).
- `1`: all rows are NULL (empty body).
- `2`: mixed validity, followed by `ceil(num_rows / 8)` bitmap bytes where bit `i % 8` of byte `i / 8` is `1` for a non-null row.

Contiguous bit-packed lanes pack `bw`-bit unsigned integers LSB-first starting at bit `0` (`bw = 0` emits zero bytes).

| `PageEncoding` | Tag | Body layout after null header |
| --- | --- | --- |
| `Constant` | `0` | Single value: 8 B (`Int64`/`UInt64`/`Float64`), 16 B (`Int128`), 1 B (`Boolean`), or `len: u32` + bytes (`Binary`). Omitted when all rows are NULL. |
| `Plain` | `1` | `num_rows` fixed-width values (8 B, or 16 B for `Int128`), packed validity-order bits for `Boolean`, or byte strings (`min_len: u32`, `bw: u8`, bit-packed `len - min_len` lanes, concatenated bytes). |
| `ForBitPack` | `2` | `min: i64` (`u64` for `UInt64`), `bw: u8`, contiguous LSB-first `value - min` lanes. |
| `DeltaBitPack` | `3` | `first: i64`, `bw: u8`, contiguous LSB-first zigzag deltas for rows `1..num_rows`. |
| `Rle` | `4` | `runs: u32`, `values_len: u32`, run values encoded as a `ForBitPack` body, followed by `runs` LEB128 `run_len - 1` counts. |
| `DictBitPack` | `5` | `bw: u8`, contiguous LSB-first dictionary codes indexing the stripe's `dict` sidecar (up to `4,096` entries, `MAX_DICT_CARD`). |
| `Fsst` | `6` | `Plain` byte-string layout over FSST-compressed symbol streams using the chunk's `fsst` sidecar (`0xFF` escapes a literal byte). Equality and prefix `LIKE` predicates evaluate directly on encoded bytes. |
| `Frame` | `7` | Single-column `GooseFrame` vector payload carrying its own validity bitmap (no outer null header). |
| `SubBlocks` | `8` | Concatenated sub-blocks described by `STAT_KIND_SUB_BLOCKS` (at most `1 MiB` each, `MAX_PAGE_SUB_BLOCK_BYTES`); each sub-block is an independently compressed `Plain` byte-string page with its own null header. |
| `ByteStreamSplit` | `9` | `W` byte-transposed lanes of `num_rows` bytes (`byte b` of row `r` at `b * num_rows + r`), where `W = 8` for 64-bit types and `W = 16` for `Int128`. |
| `PforFastLanes1024` | `10` | Patched frame-of-reference (`base: i64`, `bw: u8`, `exc_count: u16`), followed by `num_rows / 1024` 1,024-value transposed FastLanes blocks (`bw * 128` B each: 16 interleaved `u64` lanes where logical index `j` maps to lane `j % 16`, row `j / 16`) plus an LSB-first tail of `ceil((num_rows % 1024) * bw / 8)` B. When `exc_count > 0`, appends `exc_bw: u8`, `exc_count` strictly increasing `u16` row indices, and `ceil(exc_count * exc_bw / 8)` LSB-first high-bit patches (`delta >> bw`). |
| `AlpFloat` | `11` | Adaptive lossless decimal-scaled floats (`flags: u8` where `0 = f64` and `1 = f32`, `e: u8`, `f: u8` with `f <= e`, `bw: u8`, `min_enc` as 8 B `i64` or 4 B `i32`, `exc_count: u16`), followed by 16 word-interleaved bit-packed lanes over `blocks = num_rows / 16` (`16 * ceil(blocks * bw / 8)` B) plus a sequential tail (`ceil((num_rows % 16) * bw / 8)` B) for `round(v * 10^e * 10^-f) - min_enc`, then `exc_count` strictly increasing `u16` row indices and `exc_count` raw IEEE-754 8 B / 4 B exception bit patterns for any value whose reconstruction is not bit-exact. |

| `PageCodec` | Tag | Stored payload |
| --- | --- | --- |
| `None` | `0` | Uncompressed page bytes |
| `Lz4` | `1` | Raw LZ4 block without a prepended length |
| `Zstd` | `2` | Zstandard frame (default level `3`; decoders cap window size at `2^22` B) |
| `ZstdDict` | `3` | Zstandard frame compressed with the chunk's `zstd_dict` sidecar |
| `Snappy` | `4` | Raw Snappy block |

Every compressed page must decode to `uncompressed_len` bytes and pass its `PGI1` CRC32 check before rows or aggregates are read; any mismatch returns `DataCorruption`.

## Sizing and scan invariants

Writers target `64 MiB` stripes (`ROW_GROUP_SIZE`), `16 MiB` column chunks (`TARGET_COLUMN_CHUNK_BYTES`), `4,096`-row pages (`page_rows`), and `2,048..=131,072` rows per auto-flushed stripe (up to `1,048,576` with explicit `ROW_GROUP_ROWS`). Before allocating decode buffers, scans charge each chunk's `logical_bytes` against `ScanByteBudget` (`max_scan_bytes`) and prune at three levels: catalog stripe zone maps and XXH3-64 Bloom filters, `PGI1` page bounds and `page_dict_mask_spans` bitmaps, and encoded-domain row filters (dictionary masks, FSST byte comparisons, and packed FastLanes/FOR kernels).

## Compatibility corpus

`crates/goose-format/tests/fixtures/goose_compat/` stores frozen `.goose` v2 binary fixtures verified by `crates/goose-format/src/compat_corpus.rs` and `crates/goose-io/src/goose_db/compat_corpus.rs`. The suite asserts decoded rows alongside exact on-disk layout invariants: root slots, catalog codec, delta chain depth, sort keys, HyperLogLog registers, page encodings, codecs, sidecars, and CRC32 checksums.

| Fixture | Verified wire features |
| --- | --- |
| `v2_all_types.goose` | All SQL types, NaN and `-0.0`, in-range and out-of-range timestamps, narrow and wide decimals, >64 B strings, `Variant`, all-NULL pages |
| `v2_encodings_codecs.goose` | Page encodings, every `PageCodec`, and `dict`, `fsst`, and `zstd_dict` sidecars in 128-row pages |
| `v2_sub_blocks.goose` | `SubBlocks` pages and `PAGE_INDEX_INCOMPAT_SUB_BLOCKS` |
| `v2_catalog_lifecycle.goose` | Empty table, multi-stripe appends, sort keys, HLL sketches, and a three-delta catalog chain |
| `v2_checkpoint_lz4_catalog.goose` | Full checkpoint snapshot after a delta chain with `catalog_codec = 1` |
| `v99_unknown_version.goose` | Rejected with `DataCorruption` on an unknown root version |
| `v2_unknown_incompat.goose` | Rejected with `DataCorruption` when generation 2 sets an unknown `incompat_features` bit |
| `v2_unknown_ro_compat.goose` | Readable, while mutating DDL/DML fails on an unknown `ro_compat_features` bit |
| `v2_unknown_pgi1_incompat.goose` | Opens catalog, then rejects scanning on an unknown `PGI1` incompatible flag |

Never regenerate an existing fixture to mask a layout change. Extend the corpus writer only when adding a new fixture, then run:

```sh
GOOSE_REGENERATE_COMPAT_CORPUS=1 cargo test -p goose-io --lib compat_corpus
```

## Code entry points

- `crates/goose-io/src/goose_db.rs` and `goose_db/{root.rs,write.rs,scan/}`: root slots, atomic commits, tail opens, `OPTIMIZE`, and scan cursors.
- `crates/goose-format/src/catalog.rs`: `rkyv` v2 catalog schema, `bytecheck` verification, snapshots, and delta chains.
- `crates/goose-format/src/paged/` (`pfor.rs`, `fastlanes.rs`, `alp.rs`, `decode.rs`, `encode.rs`, `snappy.rs`): `PGI1` page index, page encodings, codecs, and packed decoders.
- `crates/goose-format/src/fsst.rs`: FSST symbol tables and compressed-domain predicates.
- `crates/goose-format/src/skip_index.rs`: page dictionary bitmaps and XXH3-64 split-block Bloom filters.
- `crates/goose-format/src/stripe.rs`: stripe buffering and flush thresholds.
- `crates/goose-format/src/compat_corpus.rs` and `crates/goose-io/src/goose_db/compat_corpus.rs`: frozen v2 wire-compatibility tests.
