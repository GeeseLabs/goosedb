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

use goose_format::EncoderProfile;
use goose_format::FormatErrorKind;
use goose_format::LENGTH_RANGE_PAYLOAD_BYTES;
use goose_format::LENGTH_STATS_EXTENSION_KEY;
use goose_format::LengthRange;
use goose_format::WriteOptions;
use goose_format::encoding::CodecChoice;
use goose_format::encoding::EncodingChoice;
use goose_format::file::GooseContainerWriter;
use goose_format::file::GooseFileView;
use goose_format::paged::BitSlice;
use goose_format::paged::ByteSliceAccessor;
use goose_format::paged::ColumnInput;
use goose_format::paged::PageCodec;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageIndex;
use goose_format::paged::PageLayout;
use goose_format::paged::PageMinMax;
use goose_format::paged::WriteColOpts;
use goose_format::paged::write_bytes_column_with_pgi;
use goose_format::schema::GooseField;
use goose_format::schema::GooseLogicalType;
use goose_format::schema::GooseSchema;
use goose_format::schema::PhysicalType;
use goose_format::stripe::StripeOptions;
use goose_format::stripe::StripeSizing;
use goose_format::stripe::write_stripe_columns;

struct SliceAccessor<'a>(&'a [Vec<u8>]);

impl ByteSliceAccessor for SliceAccessor<'_> {
    fn get(&self, row: usize) -> &[u8] {
        &self.0[row]
    }
}

fn bit_words(valid: &[bool]) -> Vec<u64> {
    let mut words = vec![0u64; valid.len().div_ceil(64)];
    for (i, &v) in valid.iter().enumerate() {
        if v {
            words[i / 64] |= 1u64 << (i % 64);
        }
    }
    words
}

fn expected_range(rows: &[Option<&[u8]>], is_utf8: bool) -> LengthRange {
    let mut min_b = u32::MAX;
    let mut max_b = 0u32;
    let mut min_c = u32::MAX;
    let mut max_c = 0u32;
    let mut any = false;
    let mut all_ascii = is_utf8;
    for row in rows.iter().flatten() {
        any = true;
        let b = row.len() as u32;
        let c = if is_utf8 {
            std::str::from_utf8(row).unwrap().chars().count() as u32
        } else {
            b
        };
        all_ascii &= is_utf8 && row.is_ascii();
        min_b = min_b.min(b);
        max_b = max_b.max(b);
        min_c = min_c.min(c);
        max_c = max_c.max(c);
    }
    if any {
        LengthRange::from_bounds(min_b, max_b, min_c, max_c, all_ascii)
    } else {
        LengthRange::all_null(is_utf8)
    }
}

#[test]
fn pgi1_length_range_roundtrips_across_all_bytes_encodings_and_unicode() {
    type TestCase = (
        &'static str,
        bool,
        EncodingChoice,
        usize,
        Vec<Option<Vec<u8>>>,
    );
    let cases: Vec<TestCase> = vec![
        // Plain UTF-8 with empty string, ASCII, multibyte (é=2B/1C, 中=3B/1C, 😀=4B/1C), NULL
        (
            "plain_utf8_unicode",
            true,
            EncodingChoice::Plain,
            4,
            vec![
                Some(b"".to_vec()),
                Some("é".as_bytes().to_vec()),
                None,
                Some("中😀".as_bytes().to_vec()),
                Some(b"ascii".to_vec()),
                Some(b"ascii-long".to_vec()),
                Some(b"a".to_vec()),
                Some(b"ab".to_vec()),
            ],
        ),
        // Constant & AllNull pages
        (
            "const_and_all_null",
            true,
            EncodingChoice::Auto,
            4,
            vec![
                None,
                None,
                None,
                None,
                Some("café".as_bytes().to_vec()),
                Some("café".as_bytes().to_vec()),
                None,
                Some("café".as_bytes().to_vec()),
            ],
        ),
        // DictBitPack with multibyte UTF-8 and mixed ASCII page
        (
            "dict_utf8",
            true,
            EncodingChoice::Dictionary,
            16,
            (0..64)
                .map(|i| {
                    if i % 7 == 0 {
                        None
                    } else if i < 16 {
                        Some(format!("k{}", i % 3).into_bytes())
                    } else {
                        Some(
                            match i % 4 {
                                0 => "",
                                1 => "é",
                                2 => "中文",
                                _ => "🚀🔥",
                            }
                            .as_bytes()
                            .to_vec(),
                        )
                    }
                })
                .collect(),
        ),
        // Binary with non-UTF-8 raw bytes (char_len == byte_len, all_ascii == false)
        (
            "binary_raw",
            false,
            EncodingChoice::Plain,
            4,
            vec![
                Some(vec![0xFF, 0x80, 0xFE]),
                Some(vec![]),
                None,
                Some(vec![0x01, 0x02, 0x03, 0x04, 0x05]),
            ],
        ),
        // FSST patterned UTF-8 strings
        (
            "fsst_utf8",
            true,
            EncodingChoice::Auto,
            256,
            (0..1_200)
                .map(|i| {
                    if i % 19 == 0 {
                        None
                    } else {
                        Some(
                            format!(
                                "https://service-{}.example.org/v1/traces/{:08x}/{}",
                                i % 13,
                                i,
                                if i >= 512 { "日本" } else { "ok" }
                            )
                            .into_bytes(),
                        )
                    }
                })
                .collect(),
        ),
        // SubBlocks (>1 MiB page)
        (
            "sub_blocks_utf8",
            true,
            EncodingChoice::Plain,
            4,
            vec![
                Some(vec![b'a'; 700_000]),
                Some("é".repeat(300_000).into_bytes()),
                None,
                Some(b"tiny".to_vec()),
            ],
        ),
    ];

    for (label, is_utf8, encoding_choice, page_rows, rows) in cases {
        let valid: Vec<bool> = rows.iter().map(Option::is_some).collect();
        let words = bit_words(&valid);
        let nulls = valid
            .iter()
            .any(|&v| !v)
            .then(|| BitSlice::from_raw_parts(&words, 0, rows.len()));
        let raw_vecs: Vec<Vec<u8>> = rows.iter().map(|r| r.clone().unwrap_or_default()).collect();
        let logical_bytes: u64 = raw_vecs.iter().map(|v| v.len() as u64 + 16).sum();
        let mut buf = Cursor::new(Vec::new());
        let res = write_bytes_column_with_pgi(
            &mut buf,
            rows.len(),
            |i| raw_vecs[i].as_slice(),
            is_utf8,
            nulls,
            WriteColOpts {
                logical_bytes,
                encoding_choice,
                codec_choice: CodecChoice::Auto,
                profile: EncoderProfile::Balanced,
                page_rows,
            },
        )
        .unwrap_or_else(|e| panic!("{label}: {e}"));

        let idx = PageIndex::decode(
            &res.page_index_bytes,
            res.meta.page_count,
            res.meta.data_len,
        )
        .unwrap();
        if label == "sub_blocks_utf8" {
            assert_eq!(idx.pages[0].encoding(), PageEncoding::SubBlocks);
        }
        let mut expected_stripe = LengthRange::all_null(is_utf8);
        for (p_idx, entry) in idx.pages.iter().enumerate() {
            let start = p_idx * page_rows;
            let end = (start + page_rows).min(rows.len());
            let slice_refs: Vec<Option<&[u8]>> =
                rows[start..end].iter().map(|o| o.as_deref()).collect();
            let exp = expected_range(&slice_refs, is_utf8);
            assert_eq!(entry.length_range, Some(exp), "{label} page {p_idx}");
            expected_stripe = expected_stripe.merge(exp);
        }
        assert_eq!(res.length_range, Some(expected_stripe), "{label} stripe");
    }
}

#[test]
fn pgi1_length_range_backward_compat_and_fail_closed_validation() {
    // Old PGI1 without STAT_KIND_LENGTH_RANGE decodes length_range = None.
    let old_idx = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 16,
            uncompressed_len: 16,
            crc32: 1,
            num_rows: 10,
            null_count: 2,
            layout: PageLayout::Single {
                encoding: PageEncoding::Plain,
                codec: PageCodec::None,
            },
            min_max: PageMinMax::None,
            length_range: None,
        }],
        split_offsets: false,
    };
    let old_bytes = old_idx.encode().unwrap();
    let decoded_old = PageIndex::decode(&old_bytes, 1, 16).unwrap();
    assert_eq!(decoded_old.pages[0].length_range, None);

    // Unknown TLV kind alongside STAT_KIND_LENGTH_RANGE is skipped cleanly.
    let with_lr = PageIndex {
        pages: vec![PageEntry {
            length_range: Some(LengthRange::from_bounds(1, 5, 1, 4, false)),
            ..old_idx.pages[0].clone()
        }],
        split_offsets: false,
    };
    let mut with_unknown = with_lr.encode().unwrap();
    // Append unknown TLV kind=99, len=3, payload=[1,2,3] to page 0's stats block.
    let stats_len_off = 16 + 26;
    let orig_stats_len = u16::from_le_bytes(
        with_unknown[stats_len_off..stats_len_off + 2]
            .try_into()
            .unwrap(),
    );
    let new_stats_len = orig_stats_len + 6;
    with_unknown[stats_len_off..stats_len_off + 2].copy_from_slice(&new_stats_len.to_le_bytes());
    with_unknown.extend_from_slice(&[99, 3, 0, 1, 2, 3]);
    let decoded_unknown = PageIndex::decode(&with_unknown, 1, 16).unwrap();
    assert_eq!(
        decoded_unknown.pages[0].length_range,
        Some(LengthRange::from_bounds(1, 5, 1, 4, false))
    );

    // Duplicate STAT_KIND_LENGTH_RANGE is rejected.
    let mut dup = with_lr.encode().unwrap();
    let dup_tlv = dup[stats_len_off + 2..].to_vec();
    let dup_len = (dup_tlv.len() * 2) as u16;
    dup[stats_len_off..stats_len_off + 2].copy_from_slice(&dup_len.to_le_bytes());
    dup.extend_from_slice(&dup_tlv);
    assert_eq!(
        PageIndex::decode(&dup, 1, 16).unwrap_err().kind,
        FormatErrorKind::DataCorruption
    );

    // Corrupt LengthRange payloads fail closed.
    let bad_payloads: Vec<Vec<u8>> = vec![
        vec![0u8; 16], // truncated
        vec![0u8; 18], // trailing byte
        {
            let mut b = vec![0u8; LENGTH_RANGE_PAYLOAD_BYTES];
            b[0] = 0x80; // reserved bit
            b
        },
        {
            // all-null with non-zero bound
            let mut b = vec![0u8; LENGTH_RANGE_PAYLOAD_BYTES];
            b[0] = 0b100;
            b[1] = 1;
            b
        },
        {
            // min_byte > max_byte
            let mut b = Vec::new();
            LengthRange::from_bounds(5, 3, 1, 2, false).encode_payload(&mut b);
            b
        },
        {
            // min_char > min_byte
            let mut b = Vec::new();
            LengthRange::from_bounds(2, 5, 3, 4, false).encode_payload(&mut b);
            b
        },
        {
            // all_ascii but char != byte
            let mut b = Vec::new();
            LengthRange::from_bounds(2, 5, 2, 4, true).encode_payload(&mut b);
            b
        },
    ];
    for bad in bad_payloads {
        assert_eq!(
            LengthRange::decode_payload(&bad).unwrap_err().kind,
            FormatErrorKind::DataCorruption
        );
    }

    // Mismatch between page null_count == num_rows and has_non_null = true is rejected.
    let bad_null_mismatch = PageIndex {
        pages: vec![PageEntry {
            null_count: 10,
            length_range: Some(LengthRange::from_bounds(1, 5, 1, 5, true)),
            ..old_idx.pages[0].clone()
        }],
        split_offsets: false,
    };
    assert_eq!(
        PageIndex::decode(&bad_null_mismatch.encode().unwrap(), 1, 16)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );
}

fn make_test_schema() -> GooseSchema {
    GooseSchema {
        fields: vec![
            GooseField {
                id: 1,
                name: "id".into(),
                physical_type: PhysicalType::Int64,
                logical_type: GooseLogicalType::None,
                nullable: false,
                metadata: BTreeMap::new(),
            },
            GooseField {
                id: 2,
                name: "s".into(),
                physical_type: PhysicalType::Binary,
                logical_type: GooseLogicalType::Utf8,
                nullable: true,
                metadata: BTreeMap::new(),
            },
            GooseField {
                id: 3,
                name: "b".into(),
                physical_type: PhysicalType::Binary,
                logical_type: GooseLogicalType::None,
                nullable: true,
                metadata: BTreeMap::new(),
            },
        ],
        metadata: BTreeMap::new(),
    }
}

#[test]
fn footer_length_stats_extension_tail_read_select_stripes_and_zero_row() {
    let schema = make_test_schema();
    let write_opts = WriteOptions::default();
    let stripe_opts = StripeOptions {
        profile: EncoderProfile::Balanced,
        codec: CodecChoice::Auto,
        column_options: BTreeMap::new(),
        sizing: StripeSizing::default(),
        page_rows: 4096,
    };

    // 1. Zero-row file still carries exact empty length stats for Utf8 & Binary (not Int64).
    let empty_writer = GooseContainerWriter::new(
        Cursor::new(Vec::new()),
        schema.clone(),
        write_opts.clone(),
        Vec::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let (empty_cur, _) = empty_writer.finish().unwrap();
    let empty_view = GooseFileView::open_bytes(&empty_cur.into_inner()).unwrap();
    assert_eq!(empty_view.column_summaries[0].length_range.known(), None);
    assert_eq!(
        empty_view.column_summaries[1].length_range.known(),
        Some(LengthRange::all_null(true))
    );
    assert_eq!(
        empty_view.column_summaries[2].length_range.known(),
        Some(LengthRange::all_null(false))
    );

    // 2. Multi-stripe file: stripe 0 all-null for `s`, stripe 1 has >64B UTF-8 & multibyte chars.
    let mut writer = GooseContainerWriter::new(
        Cursor::new(Vec::new()),
        schema.clone(),
        write_opts,
        Vec::new(),
        BTreeMap::new(),
    )
    .unwrap();

    // Stripe 0: s = [NULL, NULL], b = [0xFF, 0x00 0x01 0x02]
    {
        let ids = [1i64, 2];
        let s_vecs = vec![Vec::new(), Vec::new()];
        let s_acc = SliceAccessor(&s_vecs);
        let s_null_words = bit_words(&[false, false]);
        let b_vecs = vec![vec![0xFF], vec![0x00, 0x01, 0x02]];
        let b_acc = SliceAccessor(&b_vecs);
        let cols = [
            ColumnInput::Int64 {
                values: &ids,
                nulls: None,
            },
            ColumnInput::Utf8 {
                len: 2,
                nulls: Some(BitSlice::from_raw_parts(&s_null_words, 0, 2)),
                get: &s_acc,
            },
            ColumnInput::Binary {
                len: 2,
                nulls: None,
                get: &b_acc,
            },
        ];
        let (out, table) = writer.parts_mut();
        let written = write_stripe_columns(out, &schema, 2, &cols, &stripe_opts, 1, None).unwrap();
        table
            .push_stripe(written.meta, &written.hlls, written.page_indexes)
            .unwrap();
    }

    // Stripe 1: s = ["é", "a"*100] (>64B truncates PageMinMax::Bytes, length stats stay exact!)
    let long_ascii = "a".repeat(100);
    {
        let ids = [3i64, 4];
        let s_vecs = vec!["é".as_bytes().to_vec(), long_ascii.as_bytes().to_vec()];
        let s_acc = SliceAccessor(&s_vecs);
        let b_vecs = vec![Vec::new(), Vec::new()];
        let b_acc = SliceAccessor(&b_vecs);
        let b_null_words = bit_words(&[false, false]);
        let cols = [
            ColumnInput::Int64 {
                values: &ids,
                nulls: None,
            },
            ColumnInput::Utf8 {
                len: 2,
                nulls: None,
                get: &s_acc,
            },
            ColumnInput::Binary {
                len: 2,
                nulls: Some(BitSlice::from_raw_parts(&b_null_words, 0, 2)),
                get: &b_acc,
            },
        ];
        let (out, table) = writer.parts_mut();
        let written = write_stripe_columns(out, &schema, 2, &cols, &stripe_opts, 1, None).unwrap();
        table
            .push_stripe(written.meta, &written.hlls, written.page_indexes)
            .unwrap();
    }

    let (cur, _) = writer.finish().unwrap();
    let bytes = cur.into_inner();
    let view = GooseFileView::open_bytes(&bytes).unwrap();
    assert_eq!(view.column_summaries[0].length_range.known(), None);
    assert_eq!(
        view.column_summaries[1].length_range.known(),
        Some(LengthRange::from_bounds(2, 100, 1, 100, false))
    );
    assert_eq!(
        view.column_summaries[2].length_range.known(),
        Some(LengthRange::from_bounds(1, 3, 1, 3, false))
    );
    assert_eq!(
        view.stripe_length_range(0, 1),
        Some(LengthRange::all_null(true))
    );
    assert_eq!(
        view.stripe_length_range(1, 1),
        Some(LengthRange::from_bounds(2, 100, 1, 100, false))
    );

    // The length summary must reflect only the selected stripes.
    let only_s0 = view.select_stripes(&[(0, 1)]).unwrap();
    assert_eq!(
        only_s0.column_summaries[1].length_range.known(),
        Some(LengthRange::all_null(true))
    );
    assert_eq!(
        only_s0.column_summaries[2].length_range.known(),
        Some(LengthRange::from_bounds(1, 3, 1, 3, false))
    );
    let only_s1 = view.select_stripes(&[(1, 2)]).unwrap();
    assert_eq!(
        only_s1.column_summaries[1].length_range.known(),
        Some(LengthRange::from_bounds(2, 100, 1, 100, false))
    );
    assert_eq!(
        only_s1.column_summaries[2].length_range.known(),
        Some(LengthRange::all_null(false))
    );

    // Verify extension key is present in archived footer.
    let has_ext = view
        .archived_footer()
        .extensions
        .iter()
        .any(|kv| kv.0.as_str() == LENGTH_STATS_EXTENSION_KEY);
    assert!(has_ext);
}

#[test]
fn footer_length_stats_extension_old_file_fallback_and_corruption_matrix() {
    use goose_format::file::FILE_TRAILER_BYTES;
    use goose_format::file::FileTrailer;
    use goose_format::file::GooseFileView;

    let schema = make_test_schema();
    let write_opts = WriteOptions::default();
    let stripe_opts = StripeOptions {
        profile: EncoderProfile::Balanced,
        codec: CodecChoice::Auto,
        column_options: BTreeMap::new(),
        sizing: StripeSizing::default(),
        page_rows: 4096,
    };
    let mut writer = GooseContainerWriter::new(
        Cursor::new(Vec::new()),
        schema.clone(),
        write_opts,
        Vec::new(),
        BTreeMap::new(),
    )
    .unwrap();
    let ids = [1i64, 2];
    let s_vecs = vec![b"hi".to_vec(), "中文".as_bytes().to_vec()];
    let s_acc = SliceAccessor(&s_vecs);
    let b_vecs = vec![vec![0x01], vec![0x01, 0x02]];
    let b_acc = SliceAccessor(&b_vecs);
    let cols = [
        ColumnInput::Int64 {
            values: &ids,
            nulls: None,
        },
        ColumnInput::Utf8 {
            len: 2,
            nulls: None,
            get: &s_acc,
        },
        ColumnInput::Binary {
            len: 2,
            nulls: None,
            get: &b_acc,
        },
    ];
    let (out, table) = writer.parts_mut();
    let written = write_stripe_columns(out, &schema, 2, &cols, &stripe_opts, 1, None).unwrap();
    table
        .push_stripe(written.meta, &written.hlls, written.page_indexes)
        .unwrap();
    let (cur, _) = writer.finish().unwrap();
    let orig_bytes = cur.into_inner();
    let orig_view = GooseFileView::open_bytes(&orig_bytes).unwrap();
    let raw_footer = orig_view.raw_footer_bytes().to_vec();
    let data_end = orig_view.trailer.footer_offset;

    // Locate the raw extension key in the uncompressed rkyv footer and mutate the key name to
    // simulate an older file lacking `goose.length_stats.v1` (while keeping rkyv layout valid).
    let key_bytes = LENGTH_STATS_EXTENSION_KEY.as_bytes();
    let key_pos = raw_footer
        .windows(key_bytes.len())
        .position(|w| w == key_bytes)
        .expect("extension key in raw footer");
    let mut old_footer = raw_footer.clone();
    old_footer[key_pos..key_pos + key_bytes.len()].copy_from_slice(b"goose.unknown_ext_.v0");
    let old_view = GooseFileView::from_footer_bytes(&old_footer, data_end).unwrap();
    assert_eq!(old_view.column_summaries[1].length_range.known(), None);
    assert_eq!(old_view.column_summaries[2].length_range.known(), None);
    assert_eq!(old_view.stripe_length_range(0, 1), None);

    // Corrupting the extension payload (e.g. bad version byte or global/stripe mismatch) fails
    // closed.
    let ext_payload = orig_view
        .archived_footer()
        .extensions
        .iter()
        .find(|kv| kv.0.as_str() == LENGTH_STATS_EXTENSION_KEY)
        .unwrap()
        .1
        .as_slice()
        .to_vec();
    let val_pos = raw_footer
        .windows(ext_payload.len())
        .position(|w| w == ext_payload.as_slice())
        .expect("extension payload in raw footer");

    // 1. Bad version byte (1 -> 2).
    let mut bad_ver = raw_footer.clone();
    bad_ver[val_pos] = 2;
    assert_eq!(
        GooseFileView::from_footer_bytes(&bad_ver, data_end)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // 2. Global min_byte_len disagrees with stripe min_byte_len (2 -> 1).
    let mut bad_global = raw_footer.clone();
    // layout: [ver:1][col_count:4][col_idx:4][flags:1][min_b:4]...
    bad_global[val_pos + 10..val_pos + 14].copy_from_slice(&1u32.to_le_bytes());
    assert_eq!(
        GooseFileView::from_footer_bytes(&bad_global, data_end)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // 3. Unsupported column index (col 0 = Int64).
    let mut bad_col = raw_footer.clone();
    bad_col[val_pos + 5..val_pos + 9].copy_from_slice(&0u32.to_le_bytes());
    assert_eq!(
        GooseFileView::from_footer_bytes(&bad_col, data_end)
            .unwrap_err()
            .kind,
        FormatErrorKind::DataCorruption
    );

    // Confirm real tail-only read (`open_from_tail` with failing `read_range`) succeeds in 1 fetch.
    let tail_start = orig_bytes.len().saturating_sub(64 * 1024);
    let tail_view = GooseFileView::open_from_tail(
        orig_bytes.len() as u64,
        &orig_bytes[tail_start..],
        |_, _| unreachable!("small file footer fits in single tail fetch"),
    )
    .unwrap();
    assert_eq!(
        tail_view.column_summaries[1].length_range.known(),
        Some(LengthRange::from_bounds(2, 6, 2, 2, false))
    );
    let _ = (FILE_TRAILER_BYTES, FileTrailer::decode);
}

#[test]
fn length_range_and_empty_string_pruning_soundness_matrix() {
    use goose_format::pruning::FormatCmpOp;
    use goose_format::pruning::FormatPredicate;
    use goose_format::pruning::FormatScalarRef;
    use goose_format::pruning::empty_string_pruned_by_length_range;
    use goose_format::pruning::length_range_pruned_by_predicates;

    // Multibyte UTF-8 page: values like "é" (2B/1C) .. "中文" (6B/2C), 1 null out of 10 rows.
    let lr = LengthRange::from_bounds(2, 6, 1, 2, false);
    // ByteLen range [2, 6]:
    assert!(length_range_pruned_by_predicates(
        lr,
        1,
        10,
        false,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Int32(1),
        }]
    ));
    assert!(!length_range_pruned_by_predicates(
        lr,
        1,
        10,
        false,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Int32(2),
        }]
    ));
    // CharLen range [1, 2]: byte_len 3..6 must NOT prevent CharLen = 1, and CharLen = 3 prunes!
    assert!(!length_range_pruned_by_predicates(
        lr,
        1,
        10,
        true,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Int32(1),
        }]
    ));
    assert!(length_range_pruned_by_predicates(
        lr,
        1,
        10,
        true,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Int32(3),
        }]
    ));
    // Negative length predicate always prunes!
    assert!(length_range_pruned_by_predicates(
        lr,
        1,
        10,
        true,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Lt,
            lit: FormatScalarRef::Int32(0),
        }]
    ));
    // IS NULL does NOT prune when null_count > 0, DOES prune when null_count == 0.
    assert!(!length_range_pruned_by_predicates(
        lr,
        1,
        10,
        true,
        &[FormatPredicate::IsNull]
    ));
    assert!(length_range_pruned_by_predicates(
        lr,
        0,
        10,
        true,
        &[FormatPredicate::IsNull]
    ));
    // Non-exact range NEVER prunes via length bounds!
    let inexact = LengthRange { exact: false, ..lr };
    assert!(!length_range_pruned_by_predicates(
        inexact,
        1,
        10,
        true,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Int32(99),
        }]
    ));
    // Empty-string pruning on Full column even when PageMinMax::Bytes is truncated:
    assert!(empty_string_pruned_by_length_range(
        lr,
        1,
        10,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Eq,
            lit: FormatScalarRef::Utf8(""),
        }]
    ));
    assert!(!empty_string_pruned_by_length_range(
        lr,
        1,
        10,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::NotEq,
            lit: FormatScalarRef::Utf8(""),
        }]
    ));
    let all_empty = LengthRange::from_bounds(0, 0, 0, 0, true);
    assert!(empty_string_pruned_by_length_range(
        all_empty,
        0,
        10,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::NotEq,
            lit: FormatScalarRef::Utf8(""),
        }]
    ));
    assert!(empty_string_pruned_by_length_range(
        all_empty,
        0,
        10,
        &[FormatPredicate::Cmp {
            op: FormatCmpOp::Gt,
            lit: FormatScalarRef::Utf8(""),
        }]
    ));
}
