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

use std::collections::BTreeMap;
use std::io::Cursor;

use goose_format::ChildPageSpans;
use goose_format::EncoderProfile;
use goose_format::FormatErrorKind;
use goose_format::NestedTree;
use goose_format::OFFSETS_FLAG_CHILD_SPANS;
use goose_format::encoding::CodecChoice;
use goose_format::encoding::EncodingChoice;
use goose_format::fsst::FsstTable;
use goose_format::paged::BitSlice;
use goose_format::paged::ByteSliceAccessor;
use goose_format::paged::ColumnInput;
use goose_format::paged::DICT_ENTRIES_FSST;
use goose_format::paged::DICT_ENTRIES_ZSTD;
use goose_format::paged::DictBytesView;
use goose_format::paged::DictRlePage;
use goose_format::paged::DictSidecarEncoding;
use goose_format::paged::MAX_DICT_RLE_RUNS;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageIndex;
use goose_format::paged::SelectionWords;
use goose_format::paged::StripeDecomp;
use goose_format::paged::decode_dict_header_kind;
use goose_format::paged::write_paged_column;
use goose_format::schema::GooseField;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::GooseSchema;
use goose_format::schema::PhysicalType;

struct VecBytesAccessor(Vec<Vec<u8>>);

impl ByteSliceAccessor for VecBytesAccessor {
    fn get(&self, row: usize) -> &[u8] {
        &self.0[row]
    }
}

fn utf8_field(id: u32, name: &str, nullable: bool) -> GooseField {
    GooseField {
        id,
        name: name.to_owned(),
        physical_type: PhysicalType::Binary,
        logical_type: GooseLogicalType::Utf8,
        nullable,
        metadata: BTreeMap::new(),
    }
}

fn i64_field(id: u32, name: &str, nullable: bool) -> GooseField {
    GooseField {
        id,
        name: name.to_owned(),
        physical_type: PhysicalType::Int64,
        logical_type: GooseLogicalType::None,
        nullable,
        metadata: BTreeMap::new(),
    }
}

#[test]
fn dict_rle_selected_for_clustered_runs_and_random_access_matches() {
    // 4,096 rows partitioned into 32 runs of 128 rows each -> 32 <= 512 runs -> DictRle.
    let n = 4_096usize;
    let mut vals = Vec::with_capacity(n);
    for run in 0..32u64 {
        for _ in 0..128 {
            vals.push(format!("region-cluster-{run:02}").into_bytes());
        }
    }
    let acc = VecBytesAccessor(vals);
    let field = utf8_field(1, "region", false);
    let input = ColumnInput::Utf8 {
        len: n,
        nulls: None,
        get: &acc,
    };
    let mut buf = Cursor::new(Vec::new());
    let res = write_paged_column(
        &mut buf,
        &field,
        &input,
        EncodingChoice::Dictionary,
        CodecChoice::Auto,
        EncoderProfile::Balanced,
        4_096,
    )
    .unwrap();
    let pgi = PageIndex::decode(
        &res.page_index_bytes,
        res.meta.page_count,
        res.meta.data_len,
    )
    .unwrap();
    assert_eq!(pgi.pages.len(), 1);
    let entry = &pgi.pages[0];
    assert_eq!(entry.encoding(), PageEncoding::DictRle);

    let data = buf.into_inner();
    let p_start = (res.meta.data_offset + u64::from(entry.rel_offset)) as usize;
    let p_bytes = &data[p_start..p_start + entry.compressed_len as usize];
    let mut decomp = PageDecompressor::new(None).unwrap();
    let mut ctx = StripeDecomp::default();
    let raw = decomp
        .decompress(
            p_bytes,
            entry.uncompressed_len as usize,
            entry.codec(),
            &mut ctx,
        )
        .unwrap();
    let page = DictRlePage::parse(raw, n, 32).unwrap();
    assert_eq!(page.num_runs(), 32);

    // Every 64-row tile lies completely inside one 128-row run -> O(1) constant tile!
    for tile in 0..64usize {
        assert_eq!(page.tile_constant_code(tile), Some((tile / 2) as u32));
        let mut tile_codes = [0u32; 64];
        page.unpack_tile_codes(tile, &mut tile_codes);
        assert!(tile_codes.iter().all(|&c| c == (tile / 2) as u32));
    }

    // Random point lookup and selective decode.
    for r in [0usize, 1, 127, 128, 129, 2047, 2048, 4095] {
        assert_eq!(page.get_code(r), (r / 128) as u32);
    }
    let mut all = vec![0u32; n];
    page.decode_all_into(&mut all);
    for (r, &code) in all.iter().enumerate() {
        assert_eq!(code, (r / 128) as u32);
    }
    let sel_rows = [3u32, 127, 128, 511, 512, 4095];
    let mut sel_out = vec![0u32; sel_rows.len()];
    page.decode_selected_into(&sel_rows, &mut sel_out);
    for (&r, &c) in sel_rows.iter().zip(&sel_out) {
        assert_eq!(c, r / 128);
    }

    // Predicate mask: match runs 1 and 5 only.
    let mut mask = vec![false; 32];
    mask[1] = true;
    mask[5] = true;
    let words = page.select_matching_words(&mask, None, None, None);
    let SelectionWords::Words { words, len } = words else {
        panic!("expected partial SelectionWords::Words");
    };
    assert_eq!(len, n);
    let bs = BitSlice::from_raw_parts(&words, 0, len);
    for r in 0..n {
        let expect = matches!(r / 128, 1 | 5);
        assert_eq!(bs.is_set(r), expect, "mismatch at row {r}");
    }
}

#[test]
fn dict_rle_rejects_corrupt_headers_and_runs() {
    // Truncated header.
    assert_eq!(
        DictRlePage::parse_body(&[1, 0], 10, 4).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
    // num_runs == 0.
    assert_eq!(
        DictRlePage::parse_body(&[0, 0, 0, 0], 10, 4)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );
    // num_runs > MAX_DICT_RLE_RUNS.
    let too_many = (MAX_DICT_RLE_RUNS as u16 + 1).to_le_bytes();
    assert_eq!(
        DictRlePage::parse_body(&[too_many[0], too_many[1], 0, 0], 4096, 4)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );
    // Non-zero reserved byte.
    assert_eq!(
        DictRlePage::parse_body(&[1, 0, 0, 1, 10, 0], 10, 4)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );
    // Non-monotonic run_ends.
    let mut bad_ends = vec![2, 0, 0, 0];
    bad_ends.extend_from_slice(&5u16.to_le_bytes());
    bad_ends.extend_from_slice(&5u16.to_le_bytes());
    assert_eq!(
        DictRlePage::parse_body(&bad_ends, 10, 4).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
    // Last run_end != num_rows.
    let mut short_end = vec![1, 0, 0, 0];
    short_end.extend_from_slice(&9u16.to_le_bytes());
    assert_eq!(
        DictRlePage::parse_body(&short_end, 10, 4).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
}

#[test]
fn fsst_compressed_dictionary_sidecar_round_trip_and_corruption_checks() {
    // 128 distinct long repetitive URLs (> 4 KiB payload) repeated across 4,096 rows ->
    // dictionary sidecar selects DICT_ENTRIES_FSST alongside StreamKind::FsstTable.
    let distinct: Vec<Vec<u8>> = (0..128usize)
        .map(|i| {
            format!(
                "https://storage.geeselabs.example.com/warehouse/production/events/year=2027/month=01/partition={i:04}/part-00000.goose"
            )
            .into_bytes()
        })
        .collect();
    let mut rows = Vec::with_capacity(4_096);
    for i in 0..4_096usize {
        rows.push(distinct[i % distinct.len()].clone());
    }
    let acc = VecBytesAccessor(rows);
    let field = utf8_field(1, "uri", false);
    let input = ColumnInput::Utf8 {
        len: 4_096,
        nulls: None,
        get: &acc,
    };
    let mut buf = Cursor::new(Vec::new());
    let res = write_paged_column(
        &mut buf,
        &field,
        &input,
        EncodingChoice::Dictionary,
        CodecChoice::Auto,
        EncoderProfile::Balanced,
        4_096,
    )
    .unwrap();
    let data = buf.into_inner();
    let dict_span = res.meta.dict.expect("dict span");
    let dict_bytes = &data
        [dict_span.offset as usize..dict_span.offset as usize + dict_span.compressed_len as usize];
    let header_word = u32::from_le_bytes(dict_bytes[0..4].try_into().unwrap());
    assert_ne!(
        header_word & DICT_ENTRIES_FSST,
        0,
        "expected DICT_ENTRIES_FSST to win on repetitive long URLs"
    );
    assert_eq!(header_word & DICT_ENTRIES_ZSTD, 0);

    let fsst_span = res
        .meta
        .fsst
        .expect("DICT_ENTRIES_FSST must emit StreamKind::FsstTable");
    let fsst_bytes = &data
        [fsst_span.offset as usize..fsst_span.offset as usize + fsst_span.compressed_len as usize];
    let fsst = FsstTable::deserialize(fsst_bytes).unwrap();

    let (count, enc, _body) = decode_dict_header_kind(dict_bytes).unwrap();
    assert_eq!(count, distinct.len());
    assert_eq!(enc, DictSidecarEncoding::Fsst);

    // Verify O(1) random single-entry decode via DictBytesView.
    let view = DictBytesView::parse(dict_bytes, true).unwrap();
    assert_eq!(view.len(), distinct.len());
    let mut scratch = Vec::new();
    for (code, expected) in distinct.iter().enumerate() {
        let got = view.decode_entry(code, Some(&fsst), &mut scratch).unwrap();
        assert_eq!(got, Some(expected.as_slice()));
    }
    // Missing FSST table fails closed.
    assert_eq!(
        view.decode_entry(0, None, &mut scratch).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // Mutually exclusive flags ZSTD | FSST fail closed.
    let bad_both = (DICT_ENTRIES_ZSTD | DICT_ENTRIES_FSST | 1u32).to_le_bytes();
    assert_eq!(
        decode_dict_header_kind(&bad_both).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
    // Reserved bit in 0x3FFE_0000 fails closed.
    let bad_reserved = ((1u32 << 20) | 1u32).to_le_bytes();
    assert_eq!(
        decode_dict_header_kind(&bad_reserved).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
}

#[test]
fn nested_tree_and_child_page_spans_round_trip_and_validation() {
    let schema = GooseSchema {
        fields: vec![
            i64_field(1, "id", false),
            GooseField {
                id: 2,
                name: "user".to_owned(),
                physical_type: PhysicalType::Boolean,
                logical_type: GooseLogicalType::Struct,
                nullable: true,
                metadata: BTreeMap::new(),
            },
            utf8_field(3, "name", true),
            GooseField {
                id: 4,
                name: "tags".to_owned(),
                physical_type: PhysicalType::UInt64,
                logical_type: GooseLogicalType::List,
                nullable: true,
                metadata: BTreeMap::new(),
            },
            utf8_field(5, "item", true),
            GooseField {
                id: 6,
                name: "attrs".to_owned(),
                physical_type: PhysicalType::UInt64,
                logical_type: GooseLogicalType::Map,
                nullable: true,
                metadata: BTreeMap::new(),
            },
            utf8_field(7, "key", false),
            i64_field(8, "value", true),
        ],
        metadata: BTreeMap::new(),
    };
    schema.validate().unwrap();
    let tree = NestedTree::from_child_counts(vec![0, 2, 0, 1, 0, 2, 0, 0], &schema).unwrap();
    let encoded = tree.encode();
    let decoded = NestedTree::decode(&encoded, &schema).unwrap();
    assert_eq!(decoded, tree);
    assert_eq!(decoded.roots(), &[0, 1, 5]);
    assert_eq!(decoded.children(1), vec![2, 3]);
    assert_eq!(decoded.children(3), vec![4]);
    assert_eq!(decoded.children(5), vec![6, 7]);
    assert_eq!(decoded.subtree_range(1), 1..5);
    assert!(!decoded.is_variable_length_descendant(2));
    assert!(!decoded.is_variable_length_descendant(3));
    assert!(decoded.is_variable_length_descendant(4));
    assert!(decoded.is_variable_length_descendant(6));
    assert!(decoded.is_variable_length_descendant(7));

    // Reject nullable Map key.
    let mut bad_map = schema.clone();
    bad_map.fields[6].nullable = true;
    assert_eq!(
        NestedTree::from_child_counts(vec![0, 2, 0, 1, 0, 2, 0, 0], &bad_map)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // Reject wrong List child count.
    assert_eq!(
        NestedTree::from_child_counts(vec![0, 2, 0, 2, 0, 2, 0, 0], &schema)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // ChildPageSpans round-trip and exact [c_p >> 12 .. (c_{p+1} + 4095) >> 12) mapping.
    let spans = ChildPageSpans::new(vec![0, 4_096, 4_096, 12_289]).unwrap();
    let raw = spans.encode().unwrap();
    assert_eq!(raw[6], OFFSETS_FLAG_CHILD_SPANS);
    let parsed = ChildPageSpans::decode(&raw, 3).unwrap();
    assert_eq!(parsed, spans);
    assert_eq!(parsed.child_row_range(0), Some((0, 4_096)));
    assert_eq!(parsed.child_page_range(0, 4_096), Some(0..1));
    assert_eq!(parsed.child_page_range(1, 4_096), Some(0..0));
    assert_eq!(parsed.child_page_range(2, 4_096), Some(1..4));

    // Corrupt non-monotonic ChildPageSpans rejected.
    assert_eq!(
        ChildPageSpans::new(vec![0, 100, 99]).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );
}

#[test]
fn zonemap_upper_bound_saturation_omits_bound_for_64b_all_ff_and_max_unicode() {
    use goose_format::schema::FormatScalar;
    use goose_format::test_utils::decode_scalar_bound;
    use goose_format::test_utils::encode_scalar_bound;

    // 65 bytes of 0xFF: lower bound truncates to 64B prefix; upper bound saturates and is omitted.
    let bin_ff = FormatScalar::Binary(vec![0xFFu8; 65]);
    let lo_bin = encode_scalar_bound(&bin_ff, false).unwrap();
    let hi_bin = encode_scalar_bound(&bin_ff, true).unwrap();
    assert!(matches!(
        decode_scalar_bound(&lo_bin, false).unwrap(),
        Some(FormatScalar::Binary(b)) if b == vec![0xFFu8; 64]
    ));
    assert!(hi_bin.is_empty());
    assert_eq!(decode_scalar_bound(&hi_bin, true).unwrap(), None);

    // 17 repetitions of U+10FFFF (68 UTF-8 bytes, 16 chars in 64B prefix): upper bound saturates.
    let utf8_max = FormatScalar::Utf8("\u{10FFFF}".repeat(17));
    let lo_str = encode_scalar_bound(&utf8_max, false).unwrap();
    let hi_str = encode_scalar_bound(&utf8_max, true).unwrap();
    assert!(matches!(
        decode_scalar_bound(&lo_str, false).unwrap(),
        Some(FormatScalar::Utf8(s)) if s == "\u{10FFFF}".repeat(16)
    ));
    assert!(hi_str.is_empty());
    assert_eq!(decode_scalar_bound(&hi_str, true).unwrap(), None);
}
