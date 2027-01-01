// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::Cursor;

use bytes::Bytes;
use goose_format::catalog::EncoderProfile;
use goose_format::encoding::CodecChoice;
use goose_format::encoding::ColumnCodec;
use goose_format::paged::ByteFetchRange;
use goose_format::paged::DictBitPackPage;
use goose_format::paged::FETCH_COALESCE_GAP_BYTES;
use goose_format::paged::ForBitPackPage;
use goose_format::paged::OffsetsBlock;
use goose_format::paged::OffsetsBlockBuilder;
use goose_format::paged::PAGE_FLAG_TILE_PREFIX;
use goose_format::paged::PageCodec;
use goose_format::paged::PageCompressionPolicy;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageFetchStrategy;
use goose_format::paged::PageLayout;
use goose_format::paged::PageMinMax;
use goose_format::paged::PageSink;
use goose_format::paged::PforPage;
use goose_format::paged::PlainFixedPage;
use goose_format::paged::StripeDecomp;
use goose_format::paged::coalesce_fetch_ranges;
use goose_format::paged::encode_dict_codes_body;
use goose_format::paged::encode_i64_for_body;
use goose_format::paged::encode_null_header_with;
use goose_format::paged::encode_pfor_body;
use goose_format::paged::plan_page_fetch;
use goose_format::paged::resolve_stripe_rows;
use goose_format::schema::PhysicalType;

#[test]
fn page_sink_compress_gates_algebraic_first_and_preserves_explicit_and_archival() {
    let mut cur = Cursor::new(Vec::<u8>::new());
    // Construct a 1,600-byte payload whose first 1,350 bytes are incompressible noise and last
    // 250 bytes are zeros: LZ4 shrinks it by ~230 bytes (~14.4%), which passes Streaming (5%/128B)
    // and Aggressive (< raw), but fails AlgebraicFirst random-access (20%/512B).
    let mut raw = Vec::with_capacity(1600);
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    for _ in 0..1350 {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1);
        raw.push((x >> 56) as u8);
    }
    raw.resize(1600, 0);

    let auto_fast = PageSink::new(&mut cur, 4096, 4096, 3)
        .unwrap()
        .with_compression_policy(PageCompressionPolicy::from_options(
            CodecChoice::Auto,
            EncoderProfile::FastQuery,
        ));
    let alg = auto_fast
        .compress(&raw, PageEncoding::ForBitPack, PageCodec::Lz4)
        .unwrap();
    assert_eq!(alg.codec, PageCodec::None);

    let streaming = auto_fast
        .compress(&raw, PageEncoding::Plain, PageCodec::Lz4)
        .unwrap();
    assert_eq!(streaming.codec, PageCodec::Lz4);

    // Highly compressible algebraic page (>= 20% and >= 512 B saved) DOES accept compression.
    let zero_page = vec![0u8; 2048];
    let alg_big = auto_fast
        .compress(&zero_page, PageEncoding::ForBitPack, PageCodec::Lz4)
        .unwrap();
    assert_eq!(alg_big.codec, PageCodec::Lz4);

    // CompactArchive and explicit codecs stay aggressive even on the 14.4% reduction page.
    let archival = PageSink::new(&mut cur, 4096, 4096, 3)
        .unwrap()
        .with_compression_policy(PageCompressionPolicy::from_options(
            CodecChoice::Auto,
            EncoderProfile::CompactArchive,
        ));
    assert_eq!(
        archival
            .compress(&raw, PageEncoding::ForBitPack, PageCodec::Lz4)
            .unwrap()
            .codec,
        PageCodec::Lz4
    );

    let explicit = PageSink::new(&mut cur, 4096, 4096, 3)
        .unwrap()
        .with_compression_policy(PageCompressionPolicy::from_options(
            CodecChoice::Explicit(ColumnCodec::Lz4),
            EncoderProfile::FastQuery,
        ));
    assert_eq!(
        explicit
            .compress(&raw, PageEncoding::ForBitPack, PageCodec::Lz4)
            .unwrap()
            .codec,
        PageCodec::Lz4
    );
}

#[test]
fn gof1_tile_prefix_checkpoints_roundtrip_legacy_compat_and_corruption() {
    let rows: Vec<Option<String>> = (0..260)
        .map(|i| {
            if i % 17 == 0 {
                None
            } else if i % 13 == 0 {
                Some(format!("héllo-{i}-🌍"))
            } else {
                Some(format!("v{i:04}_payload_{}", "x".repeat(i % 9)))
            }
        })
        .collect();
    let null_count = rows.iter().filter(|r| r.is_none()).count() as u32;

    let mut builder = OffsetsBlockBuilder::new(true, 1, PageCodec::None, 3);
    builder
        .push_variable(
            rows.len(),
            true,
            |i| rows[i].is_some(),
            |i| rows[i].as_deref().unwrap_or("").as_bytes(),
        )
        .unwrap();
    let encoded = builder.finish().unwrap();
    let block = OffsetsBlock::decode(Bytes::from(encoded.clone()), 1, true).unwrap();

    let mut decomp = PageDecompressor::new(None).unwrap();
    let mut ctx = StripeDecomp::new();
    let view = block
        .view_page(0, rows.len(), &mut decomp, &mut ctx)
        .unwrap();
    assert!(view.has_tile_prefix());

    // Verify exact O(1) tile byte ranges and single-row byte spans against ground truth.
    let mut expected_off = 0u32;
    let mut tile_end_expected = Vec::new();
    for (i, r) in rows.iter().enumerate() {
        let len = r.as_ref().map_or(0u32, |s| s.len() as u32);
        let span = view.row_byte_span(i).unwrap();
        if r.is_none() {
            assert_eq!(span, None);
        } else {
            assert_eq!(span, Some((expected_off, expected_off + len)));
        }
        expected_off += len;
        if (i + 1) % 64 == 0 || i + 1 == rows.len() {
            tile_end_expected.push(expected_off);
        }
    }
    for (t, &end) in tile_end_expected.iter().enumerate() {
        let start = if t == 0 { 0 } else { tile_end_expected[t - 1] };
        assert_eq!(view.tile_byte_range(t), Some((start, end)));
        let mut lens = [0u32; 64];
        let (ts, cnt) = view.decode_tile_lengths(t, &mut lens).unwrap();
        assert_eq!(ts, Some(start));
        let expected_cnt = (rows.len() - t * 64).min(64);
        assert_eq!(cnt, expected_cnt);
        let sum: u32 = lens[..cnt].iter().sum();
        assert_eq!(sum, end - start);
    }
    let span_199 = view.row_byte_span(199).unwrap();

    // Verify full decode_page also validates checkpoints cleanly.
    let mut tmp = Vec::new();
    let decoded = block
        .decode_page(0, rows.len(), null_count, &mut decomp, &mut ctx, &mut tmp)
        .unwrap();
    assert_eq!(decoded.num_rows, rows.len());

    // Verify legacy GOF1 record WITHOUT PAGE_FLAG_TILE_PREFIX stays 100% readable:
    // Strip PAGE_FLAG_TILE_PREFIX bit and the num_tiles*4 checkpoint bytes from page 0.
    let dir_off = 12usize;
    let payload_off = dir_off + 9;
    let num_tiles = rows.len().div_ceil(64);
    let null_hdr_len = 1 + rows.len().div_ceil(8);
    let mut legacy_page = Vec::new();
    let orig_page = &encoded[payload_off..];
    assert_ne!(orig_page[0] & PAGE_FLAG_TILE_PREFIX, 0);
    legacy_page.push(orig_page[0] & !PAGE_FLAG_TILE_PREFIX);
    legacy_page.extend_from_slice(&orig_page[1..1 + null_hdr_len]);
    legacy_page.extend_from_slice(&orig_page[1 + null_hdr_len + num_tiles * 4..]);
    let mut legacy = Vec::new();
    legacy.extend_from_slice(&encoded[..dir_off]);
    let legacy_len = legacy_page.len() as u32;
    legacy.extend_from_slice(&legacy_len.to_le_bytes());
    legacy.extend_from_slice(&legacy_len.to_le_bytes());
    legacy.push(PageCodec::None as u8);
    legacy.extend_from_slice(&legacy_page);
    let legacy_block = OffsetsBlock::decode(Bytes::from(legacy), 1, true).unwrap();
    let legacy_view = legacy_block
        .view_page(0, rows.len(), &mut decomp, &mut ctx)
        .unwrap();
    assert!(!legacy_view.has_tile_prefix());
    assert_eq!(legacy_view.tile_byte_range(0), None);
    assert_eq!(legacy_view.row_byte_span(199).unwrap(), span_199);

    // Corruption test: corrupt a checkpoint byte and confirm decode_page rejects it.
    let mut corrupted = encoded.clone();
    let cp_byte = payload_off + 1 + null_hdr_len;
    corrupted[cp_byte] ^= 0x01;
    let bad_block = OffsetsBlock::decode(Bytes::from(corrupted), 1, true).unwrap();
    assert!(
        bad_block
            .decode_page(0, rows.len(), null_count, &mut decomp, &mut ctx, &mut tmp)
            .is_err()
    );
}

#[test]
fn borrowed_tile_views_skip_dead_tiles_and_patch_pfor_exceptions() {
    let n = 4096usize;
    let mut vals: Vec<i64> = (0..n as i64).map(|i| 1_000 + (i % 97)).collect();
    // Inject outliers across multiple 1,024-row blocks to trigger PFOR exceptions.
    vals[65] = 1_000_000_000;
    vals[1090] = 2_000_000_000;
    vals[4095] = 3_000_000_000;

    // 1. PforPage + PforExceptionCursor
    let mut pfor_raw = Vec::new();
    encode_null_header_with(n, true, |i| i % 11 != 0, &mut pfor_raw);
    encode_pfor_body(&vals, |i| i % 11 != 0, &mut pfor_raw);
    let (nulls, pfor) = PforPage::parse_with_nulls(&pfor_raw, n).unwrap();
    let mut cursor = pfor.exception_cursor();
    let mut tile_out = [0i64; 64];
    for tile_idx in [1usize, 17, 63] {
        let valid_word = nulls.tile_validity_word(tile_idx, n);
        let cnt = pfor.unpack_tile_i64_with_cursor(tile_idx, &mut cursor, &mut tile_out);
        assert_eq!(cnt, 64);
        for (lane, &decoded_val) in tile_out.iter().enumerate() {
            let row = tile_idx * 64 + lane;
            let expected_valid = row % 11 != 0;
            assert_eq!((valid_word & (1u64 << lane)) != 0, expected_valid);
            if expected_valid {
                assert_eq!(decoded_val, vals[row]);
                assert_eq!(pfor.get_i64(row), vals[row]);
            }
        }
    }

    // 2. ForBitPackPage
    let mut for_raw = Vec::new();
    encode_null_header_with(n, false, |_| true, &mut for_raw);
    encode_i64_for_body(&vals, |_| true, &mut for_raw);
    let for_page = ForBitPackPage::parse(&for_raw, n).unwrap();
    let cnt = for_page.unpack_tile_i64(17, &mut tile_out);
    assert_eq!(cnt, 64);
    assert_eq!(&tile_out[..], &vals[17 * 64..18 * 64]);
    assert_eq!(for_page.get_i64(1090), vals[1090]);

    // 3. DictBitPackPage
    let codes: Vec<u32> = (0..n as u32).map(|i| i % 19).collect();
    let mut dict_raw = Vec::new();
    encode_null_header_with(n, false, |_| true, &mut dict_raw);
    encode_dict_codes_body(&codes, &mut dict_raw);
    let dict_page = DictBitPackPage::parse(&dict_raw, n, 19).unwrap();
    let mut code_tile = [0u32; 64];
    assert_eq!(dict_page.unpack_tile_codes(33, &mut code_tile).unwrap(), 64);
    assert_eq!(&code_tile[..], &codes[33 * 64..34 * 64]);
    assert_eq!(dict_page.get_code(33 * 64 + 7).unwrap(), codes[33 * 64 + 7]);

    // 4. PlainFixedPage
    let mut plain_raw = Vec::new();
    encode_null_header_with(n, false, |_| true, &mut plain_raw);
    for &v in &vals {
        plain_raw.extend_from_slice(&v.to_le_bytes());
    }
    let plain_page = PlainFixedPage::parse(&plain_raw, n, 8).unwrap();
    assert_eq!(
        i64::from_le_bytes(plain_page.row_bytes(1090).try_into().unwrap()),
        vals[1090]
    );
}

#[test]
fn row_fetch_plan_resolves_stripes_plans_subpage_and_coalesces_4kib() {
    let groups = resolve_stripe_rows(&[0, 5, 4096, 10_000, 10_001], &[4096, 6000, 5000]).unwrap();
    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].stripe_idx, 0);
    assert_eq!(groups[0].items.len(), 2);
    assert_eq!(groups[1].stripe_idx, 1);
    assert_eq!(groups[1].items.len(), 3);
    assert_eq!(groups[1].items[0].local_row, 0);
    assert_eq!(groups[1].items[2].local_row, 5905);

    // Unsorted and out-of-bounds row IDs are rejected.
    assert!(resolve_stripe_rows(&[10, 5], &[100]).is_err());
    assert!(resolve_stripe_rows(&[100], &[100]).is_err());

    // Uncompressed 4096-row ForBitPack page (bw=16 -> 8192 bytes payload + 10 header = 8202 B):
    // fetching 1 row in tile 50 selects ForBitPackSubPage with just header + 1 tile (137 B vs 8202
    // B).
    let entry = PageEntry {
        rel_offset: 1024,
        compressed_len: 1 + 9 + 4096 * 2,
        uncompressed_len: 1 + 9 + 4096 * 2,
        crc32: 0,
        num_rows: 4096,
        null_count: 0,
        layout: PageLayout::Single {
            encoding: PageEncoding::ForBitPack,
            codec: PageCodec::None,
        },
        min_max: PageMinMax::None,
        length_range: None,
    };
    let plan = plan_page_fetch(
        4096,
        0,
        &entry,
        PhysicalType::Int64,
        &[(0, 50 * 64 + 3)],
        1u64 << 50,
        None,
    )
    .unwrap();
    let PageFetchStrategy::ForBitPackSubPage {
        bit_width,
        tile_ranges,
        ..
    } = plan.strategy
    else {
        panic!("expected ForBitPackSubPage, got {:?}", plan.strategy);
    };
    assert_eq!(bit_width, 16);
    assert_eq!(tile_ranges.len(), 1);
    assert_eq!(tile_ranges[0].0, 50);
    assert_eq!(tile_ranges[0].1.len, 128);

    // 4 KiB coalescing merges ranges <= 4096 B apart and splits ranges > 4096 B apart.
    let windows = coalesce_fetch_ranges(
        &[
            ByteFetchRange { offset: 0, len: 64 },
            ByteFetchRange {
                offset: 3000,
                len: 128,
            },
            ByteFetchRange {
                offset: 20_000,
                len: 128,
            },
        ],
        FETCH_COALESCE_GAP_BYTES,
        1 << 20,
    )
    .unwrap();
    assert_eq!(windows.len(), 2);
    assert_eq!((windows[0].offset, windows[0].len), (0, 3128));
    assert_eq!((windows[1].offset, windows[1].len), (20_000, 128));
}
