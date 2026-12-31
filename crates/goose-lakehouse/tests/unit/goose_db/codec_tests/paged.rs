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

mod tests {
    use std::io::Cursor;

    use goose_format::EncoderProfile;
    use goose_format::paged::BitSlice;
    use goose_format::paged::PAGE_ROWS;
    use goose_format::paged::PageCodec;
    use goose_format::paged::PageDecompressor;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageEntry;
    use goose_format::paged::PageIndex;
    use goose_format::paged::PageLayout;
    use goose_format::paged::PageMinMax;
    use goose_format::paged::PagedColumnMeta;
    use goose_format::paged::StripeDecomp;
    use goose_format::paged::SubBlockEntry;
    use goose_format::paged::WriteColOpts;
    use goose_format::paged::encode_null_header_with;
    use goose_format::paged::write_u64_column_with_pgi;
    use goose_format::schema::FormatScalar;
    use goose_format::schema::PhysicalType;
    use goose_format::test_utils::CodecChoice;
    use goose_format::test_utils::ColumnCodec;
    use goose_format::test_utils::DEFAULT_ZSTD_LEVEL;
    use goose_format::test_utils::EncodingChoice;
    use goose_format::test_utils::compress_page;
    use goose_format::test_utils::encode_utf8_plain_body;
    use goose_format::test_utils::pack_u64_lanes;
    use goose_function::predicate::EarlyPredicate;
    use goose_function::predicate::eval_early_predicates;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
    use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
    use goose_lakehouse::test_utils::goose_db::codec::PagePredicates;
    use goose_lakehouse::test_utils::goose_db::codec::SharedDict;
    use goose_lakehouse::test_utils::goose_db::codec::decode_byte_stream_split;
    use goose_lakehouse::test_utils::goose_db::codec::decode_page;
    use goose_lakehouse::test_utils::goose_db::codec::decode_page_selected;
    use goose_lakehouse::test_utils::goose_db::codec::decode_sub_blocks;
    use goose_lakehouse::test_utils::goose_db::codec::eval_page_predicates;
    use goose_lakehouse::test_utils::goose_db::codec::int_kind_from_data_type;
    use goose_lakehouse::test_utils::goose_db::codec::page_pruned_by_predicates;
    use goose_lakehouse::test_utils::goose_db::codec::precompute_dict_pred_mask;
    use goose_lakehouse::test_utils::goose_db::codec::write_paged_column;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    /// Decodes every page of a written column, through both the full and selective decoders.
    fn decode_column(
        bytes: &[u8],
        meta: &PagedColumnMeta,
        field: &Field,
        active_rows: &[u32],
    ) -> (Vec<PageEncoding>, Vec<ScalarValue>, Vec<ScalarValue>) {
        let span = meta.page_index;
        let start = span.offset as usize;
        let index = PageIndex::decode(
            &bytes[start..start + span.compressed_len as usize],
            meta.page_count,
            meta.data_len,
        )
        .unwrap();
        let mut decomp = PageDecompressor::new(None).unwrap();
        let mut ctx = StripeDecomp::new();
        let mut scratch = PageDecodeScratch::new();
        let offsets = meta.offsets.map(|span| {
            let raw = bytes::Bytes::copy_from_slice(
                &bytes
                    [span.offset as usize..(span.offset + u64::from(span.compressed_len)) as usize],
            );
            goose_format::paged::OffsetsBlock::decode(
                raw,
                meta.page_count,
                field.data_type == DataType::Utf8,
            )
            .unwrap()
        });
        let (mut encodings, mut full, mut selected) = (Vec::new(), Vec::new(), Vec::new());
        for (page_idx, entry) in index.pages.iter().enumerate() {
            let page_offsets = offsets.as_ref().map(|ob| {
                ob.decode_page(
                    page_idx,
                    entry.num_rows as usize,
                    entry.null_count,
                    &mut decomp,
                    &mut ctx,
                    &mut scratch.tmp_u64,
                )
                .unwrap()
            });
            let decode_ctx = ColumnDecodeContext {
                field,
                physical_type: meta.physical_type,
                emit_narrow_i64: false,
                dict: None,
                fsst: None,
                page_offsets: page_offsets.as_ref(),
            };
            let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
            let stored = &bytes[start..start + entry.compressed_len as usize];
            assert_eq!(crc32fast::hash(stored), entry.crc32);
            let raw = decomp
                .decompress(
                    stored,
                    entry.uncompressed_len as usize,
                    entry.codec(),
                    &mut ctx,
                )
                .unwrap()
                .to_vec();
            encodings.push(entry.encoding());
            let page = decode_page(&raw, entry, decode_ctx, &mut scratch).unwrap();
            full.extend((0..page.len()).map(|r| page.get_scalar(r)));
            let page =
                decode_page_selected(&raw, entry, decode_ctx, active_rows, &mut scratch).unwrap();
            selected.extend((0..page.len()).map(|r| page.get_scalar(r)));
        }
        (encodings, full, selected)
    }

    #[test]
    fn plain_u64_pages_round_trip_through_full_and_selective_decoders() {
        let field = Field::new("u", DataType::UInt64, true);
        let validity = [true, true, true, false, true, true];
        let nulls = Bitmap::from_bools(&validity);
        let expect = |vals: &[u64]| -> Vec<ScalarValue> {
            vals.iter()
                .zip(validity)
                .map(|(&v, valid)| {
                    if valid {
                        ScalarValue::UInt64(v)
                    } else {
                        ScalarValue::Null(DataType::UInt64)
                    }
                })
                .collect()
        };
        let wide = [0, u64::MAX, 7, 3, u64::MAX - 1, 1 << 63];
        let narrow = [10, 12, 11, 0, 15, 13];
        let active = [1u32, 3, 4];
        for (vals, choice, codec, encoding) in [
            // A page whose range needs all 64 bits is stored plain even when not requested.
            (
                wide,
                EncodingChoice::Auto,
                CodecChoice::default(),
                PageEncoding::Plain,
            ),
            (
                wide,
                EncodingChoice::Plain,
                CodecChoice::Explicit(ColumnCodec::Lz4),
                PageEncoding::Plain,
            ),
            (
                narrow,
                EncodingChoice::Plain,
                CodecChoice::default(),
                PageEncoding::Plain,
            ),
            (
                narrow,
                EncodingChoice::Auto,
                CodecChoice::default(),
                PageEncoding::ForBitPack,
            ),
            (
                wide,
                EncodingChoice::ByteStreamSplit,
                CodecChoice::default(),
                PageEncoding::ByteStreamSplit,
            ),
        ] {
            let mut out = std::io::Cursor::new(vec![0u8; 16]);
            out.set_position(16);
            let (nw, nb, nl) = nulls.raw_parts();
            let written = write_u64_column_with_pgi(
                &mut out,
                &vals,
                Some(BitSlice::from_raw_parts(nw, nb, nl)),
                WriteColOpts {
                    logical_bytes: 48,
                    encoding_choice: choice,
                    codec_choice: codec,
                    profile: EncoderProfile::default(),
                    page_rows: 4096,
                },
            )
            .unwrap();
            let (encodings, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &active);
            assert_eq!(encodings, [encoding], "{vals:?} {choice:?}");
            let expected = expect(&vals);
            assert_eq!(full, expected);
            let expected_selected: Vec<_> = active
                .iter()
                .map(|&r| expected[r as usize].clone())
                .collect();
            assert_eq!(selected, expected_selected);
            let valid = vals
                .iter()
                .zip(validity)
                .filter(|(_, ok)| *ok)
                .map(|(v, _)| *v);
            assert_eq!(written.min, valid.clone().min().map(FormatScalar::UInt64));
            assert_eq!(written.max, valid.max().map(FormatScalar::UInt64));
        }
    }

    #[test]
    fn byte_stream_split_pages_round_trip_every_lane_width() {
        let cases: Vec<(DataType, Vec<ScalarValue>)> = vec![
            (
                DataType::Int8,
                vec![
                    ScalarValue::Int8(-128),
                    ScalarValue::Int8(127),
                    ScalarValue::Int8(5),
                ],
            ),
            (
                DataType::Int32,
                vec![
                    ScalarValue::Int32(i32::MIN),
                    ScalarValue::Int32(i32::MAX),
                    ScalarValue::Int32(0),
                ],
            ),
            (
                DataType::Int64,
                vec![
                    ScalarValue::Int64(i64::MIN),
                    ScalarValue::Int64(i64::MAX),
                    ScalarValue::Int64(-1),
                ],
            ),
            (
                DataType::UInt32,
                vec![
                    ScalarValue::UInt32(u32::MAX),
                    ScalarValue::UInt32(1),
                    ScalarValue::UInt32(9),
                ],
            ),
            (
                DataType::UInt64,
                vec![
                    ScalarValue::UInt64(u64::MAX),
                    ScalarValue::UInt64(0),
                    ScalarValue::UInt64(1 << 63),
                ],
            ),
            (
                DataType::Float32,
                vec![
                    ScalarValue::Float32(-0.0),
                    ScalarValue::Float32(f32::NAN),
                    ScalarValue::Float32(1.5),
                ],
            ),
            (
                DataType::Float64,
                vec![
                    ScalarValue::Float64(f64::from_bits(0x7ff8_0000_0000_0003)),
                    ScalarValue::Float64(f64::NEG_INFINITY),
                    ScalarValue::Float64(-0.0),
                ],
            ),
            (
                DataType::Date32,
                vec![
                    ScalarValue::Date32(-719_162),
                    ScalarValue::Date32(2_932_896),
                    ScalarValue::Date32(0),
                ],
            ),
            (
                DataType::TimestampMicros,
                vec![
                    ScalarValue::TimestampMicros(-9_000_000_000_000_000),
                    ScalarValue::TimestampMicros(9_000_000_000_000_000),
                    ScalarValue::TimestampMicros(1),
                ],
            ),
            (
                DataType::Decimal(12, 2),
                vec![
                    ScalarValue::Decimal128(-999_999_999_999, 12, 2),
                    ScalarValue::Decimal128(43, 12, 2),
                    ScalarValue::Decimal128(0, 12, 2),
                ],
            ),
            (
                DataType::Decimal(38, 4),
                vec![
                    ScalarValue::Decimal128(-(10i128.pow(37)), 38, 4),
                    ScalarValue::Decimal128(10i128.pow(37) + 7, 38, 4),
                    ScalarValue::Decimal128(-1, 38, 4),
                ],
            ),
        ];
        let active = [0u32, 1];
        for (ty, values) in cases {
            // Two pages of 4 and 2 rows; neither page is constant and the first holds a NULL.
            let scalars = vec![
                values[0].clone(),
                ScalarValue::Null(ty.clone()),
                values[1].clone(),
                values[2].clone(),
                values[1].clone(),
                values[0].clone(),
            ];
            let vector = Vector::from_scalars(&ty, &scalars).unwrap();
            let field = Field::new("v", ty.clone(), true);
            let mut out = std::io::Cursor::new(vec![0u8; 16]);
            out.set_position(16);
            let written = write_paged_column(
                &mut out,
                &field,
                &vector,
                EncodingChoice::ByteStreamSplit,
                CodecChoice::default(),
                EncoderProfile::default(),
                4,
            )
            .unwrap();
            let lane_width = if written.meta.physical_type == PhysicalType::Int128 {
                16
            } else {
                8
            };
            assert_eq!(
                lane_width == 16,
                matches!(ty, DataType::Decimal(38, _)),
                "{ty}"
            );
            let (encodings, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &active);
            assert_eq!(encodings, [PageEncoding::ByteStreamSplit; 2], "{ty}");
            let debug = |v: &[ScalarValue]| format!("{v:?}");
            assert_eq!(debug(&full), debug(&scalars), "{ty}");
            let expected_selected: Vec<_> = [0usize, 1, 4, 5]
                .iter()
                .map(|&r| scalars[r].clone())
                .collect();
            assert_eq!(debug(&selected), debug(&expected_selected), "{ty}");
        }
        let truncated = decode_byte_stream_split(
            &[0u8; 15],
            2,
            None,
            &DataType::Int64,
            int_kind_from_data_type(&DataType::Int64),
            None,
        );
        assert_eq!(
            truncated.err().unwrap().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }

    #[test]
    fn dict_mask_ignores_predicates_that_can_select_nulls() {
        let dict = Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(1), ScalarValue::Int64(2)],
        )
        .unwrap();
        let cmp = |op| EarlyPredicate::Cmp {
            op,
            lit: ScalarValue::Int64(9),
        };
        assert_eq!(
            precompute_dict_pred_mask(&dict, &[cmp(BinaryOp::Eq)]).unwrap(),
            Some(vec![false, false])
        );
        for preds in [
            vec![EarlyPredicate::IsNull],
            vec![cmp(BinaryOp::IsNotDistinctFrom)],
            vec![cmp(BinaryOp::IsDistinctFrom)],
            vec![cmp(BinaryOp::Eq), cmp(BinaryOp::IsDistinctFrom)],
        ] {
            assert_eq!(precompute_dict_pred_mask(&dict, &preds).unwrap(), None);
        }
    }

    /// Writes a `DictBitPack` page of `codes` packed at exactly `bw` bits.
    fn dict_bitpack_page(codes: &[u64], bw: u8, nulls: Option<&Bitmap>) -> (PageEntry, Vec<u8>) {
        let mut raw = Vec::new();
        let null_count = encode_null_header_with(
            codes.len(),
            nulls.is_some(),
            |i| nulls.is_none_or(|b| b.is_set(i)),
            &mut raw,
        );
        raw.push(bw);
        pack_u64_lanes(codes, bw, &mut raw);
        let entry = PageEntry {
            rel_offset: 0,
            compressed_len: raw.len() as u32,
            uncompressed_len: raw.len() as u32,
            crc32: crc32fast::hash(&raw),
            num_rows: codes.len() as u32,
            null_count,
            layout: PageLayout::Single {
                encoding: PageEncoding::DictBitPack,
                codec: PageCodec::None,
            },
            min_max: PageMinMax::None,
            length_range: None,
        };
        (entry, raw)
    }

    #[test]
    fn narrow_decimal_predicates_compare_scaled_values_before_projection() {
        let field = Field::new("v", DataType::Decimal(12, 2), false);
        let values = [125, 12_500].map(|v| ScalarValue::Decimal128(v, 12, 2));
        let dict =
            SharedDict::from_vector(Vector::from_scalars(&field.data_type, &values).unwrap());
        let ctx = ColumnDecodeContext {
            field: &field,
            physical_type: goose_format::schema::PhysicalType::Int64,
            emit_narrow_i64: true,
            dict: Some(&dict),
            fsst: None,
            page_offsets: None,
        };
        let preds = [EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit: values[0].clone(),
        }];
        let mask = precompute_dict_pred_mask(dict.vector(), &preds).unwrap();
        let (entry, raw) = dict_bitpack_page(&[1, 0, 1, 1, 1, 1, 1, 1], 1, None);
        let sparse = SelectivityVector::from_sorted_u32_indices(8, &[1]);
        let mut scratch = PageDecodeScratch::new();
        for dict_match_mask in [None, mask.as_deref()] {
            for need_output_vector in [false, true] {
                let eval = PagePredicates {
                    preds: &preds,
                    dict_match_mask,
                    initial_active: Some(&sparse),
                    need_output_vector,
                };
                let (sel, out) =
                    eval_page_predicates(&raw, &entry, ctx, eval, &mut scratch).unwrap();
                assert_eq!(sel.to_indices(), [1]);
                assert_eq!(
                    out.map(|v| v.get_scalar(1)),
                    need_output_vector.then_some(ScalarValue::Int64(125))
                );
            }
        }
    }

    #[test]
    fn dict_mask_selection_matches_rows_for_every_code_width() {
        let field = Field::new("k", DataType::Int64, true);
        let mut scratch = PageDecodeScratch::new();
        let mut state = 0x0dd5_eed5_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let pred = [EarlyPredicate::IsNotNull];
        for bw in [0u8, 1, 2, 3, 4, 5, 6, 7, 8, 12, 16] {
            let span = 1usize << bw;
            // A dictionary that every `bw`-bit code indexes, one that only some do, and (for narrow
            // codes) one larger than 64 entries.
            let mut dict_lens = vec![span, span - span / 3, 300.max(span)];
            dict_lens.sort_unstable();
            dict_lens.dedup();
            for dict_len in dict_lens {
                let dict = SharedDict::from_vector(
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..dict_len as i64)
                            .map(ScalarValue::Int64)
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                );
                let mask: Vec<bool> = (0..dict_len).map(|_| next() % 3 == 0).collect();
                for num_rows in [PAGE_ROWS, 1_000] {
                    let valid_codes = dict_len.min(span) as u64;
                    let codes: Vec<u64> = (0..num_rows).map(|_| next() % valid_codes).collect();
                    let validity: Vec<bool> = (0..num_rows).map(|i| i % 7 != 3).collect();
                    let null_bitmap = Bitmap::from_bools(&validity);
                    let dense = SelectivityVector::from_bitmap(Bitmap::from_bools(
                        &(0..num_rows).map(|i| i % 3 != 0).collect::<Vec<_>>(),
                    ));
                    let sparse = SelectivityVector::from_bitmap(Bitmap::from_bools(
                        &(0..num_rows).map(|i| i % 11 == 0).collect::<Vec<_>>(),
                    ));
                    let decode_ctx = ColumnDecodeContext {
                        field: &field,
                        physical_type: goose_format::schema::PhysicalType::Int64,
                        emit_narrow_i64: false,
                        dict: Some(&dict),
                        fsst: None,
                        page_offsets: None,
                    };
                    for nulls in [None, Some(&null_bitmap)] {
                        let (entry, raw) = dict_bitpack_page(&codes, bw, nulls);
                        for active in [None, Some(&dense), Some(&sparse)] {
                            for need_output in [false, true] {
                                let (sel, vec) = eval_page_predicates(
                                    &raw,
                                    &entry,
                                    decode_ctx,
                                    PagePredicates {
                                        preds: &pred,
                                        dict_match_mask: Some(&mask),
                                        initial_active: active,
                                        need_output_vector: need_output,
                                    },
                                    &mut scratch,
                                )
                                .unwrap();
                                let expected: Vec<bool> = (0..num_rows)
                                    .map(|i| {
                                        active.is_none_or(|a| a.is_selected(i))
                                            && nulls.is_none_or(|n| n.is_set(i))
                                            && mask[codes[i] as usize]
                                    })
                                    .collect();
                                let got: Vec<bool> =
                                    (0..num_rows).map(|i| sel.is_selected(i)).collect();
                                let case = format!(
                                    "bw {bw} dict {dict_len} rows {num_rows} nulls {} active {} \
                                     output {need_output}",
                                    nulls.is_some(),
                                    active.map_or(0, SelectivityVector::active_count),
                                );
                                assert_eq!(got, expected, "{case}");
                                assert_eq!(
                                    vec.is_some(),
                                    need_output && got.contains(&true),
                                    "{case}"
                                );
                                if let Some(vec) = vec {
                                    for i in (0..num_rows).filter(|&i| expected[i]) {
                                        assert_eq!(
                                            vec.get_scalar(i),
                                            ScalarValue::Int64(codes[i] as i64),
                                            "{case}"
                                        );
                                    }
                                }
                            }
                        }
                    }

                    // A code past the dictionary is corruption, whether or not the mask selects it.
                    if dict_len < span {
                        let mut bad = codes.clone();
                        bad[num_rows - 2] = dict_len as u64;
                        let (entry, raw) = dict_bitpack_page(&bad, bw, None);
                        for need_output in [false, true] {
                            let err = eval_page_predicates(
                                &raw,
                                &entry,
                                decode_ctx,
                                PagePredicates {
                                    preds: &pred,
                                    dict_match_mask: Some(&mask),
                                    initial_active: None,
                                    need_output_vector: need_output,
                                },
                                &mut scratch,
                            )
                            .err()
                            .unwrap();
                            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
                        }
                    }
                }
            }
        }

        // Constant code pages select every active valid row when code 0 matches, and none
        // otherwise.
        let dict = SharedDict::from_vector(
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
        );
        let decode_ctx = ColumnDecodeContext {
            field: &field,
            physical_type: goose_format::schema::PhysicalType::Int64,
            emit_narrow_i64: false,
            dict: Some(&dict),
            fsst: None,
            page_offsets: None,
        };
        let (entry, raw) = dict_bitpack_page(&[0; 100], 0, None);
        for (mask, expected) in [(vec![true], 100), (vec![false], 0)] {
            let (sel, _) = eval_page_predicates(
                &raw,
                &entry,
                decode_ctx,
                PagePredicates {
                    preds: &pred,
                    dict_match_mask: Some(&mask),
                    initial_active: None,
                    need_output_vector: false,
                },
                &mut scratch,
            )
            .unwrap();
            assert_eq!(sel.active_count(), expected);
        }
    }

    #[test]
    fn snappy_pages_require_the_exact_decoded_length() {
        let raw: Vec<u8> = (0..4096u32).map(|i| (i % 7) as u8).collect();
        let compressed = compress_page(&raw, PageCodec::Snappy, DEFAULT_ZSTD_LEVEL, None).unwrap();
        let mut decomp = PageDecompressor::new(None).unwrap();
        let mut ctx = StripeDecomp::new();
        let got = decomp
            .decompress(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
            .unwrap();
        assert_eq!(got, raw.as_slice());
        let owned = decomp
            .decompress_owned(&compressed, raw.len(), PageCodec::Snappy, &mut ctx)
            .unwrap();
        assert_eq!(owned, raw);
        for wrong in [raw.len() - 1, raw.len() + 1] {
            let err = decomp
                .decompress(&compressed, wrong, PageCodec::Snappy, &mut ctx)
                .err()
                .unwrap();
            assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);
        }
    }

    #[test]
    fn zstd_dict_sub_blocks_decode_with_the_column_dictionary() {
        let field = Field::new("s", DataType::Utf8, true);
        let dict = b"goose sub-block payload shared by every row of the column ".repeat(32);
        let rows: Vec<Option<String>> = (0..5)
            .map(|i| (i != 2).then(|| format!("goose sub-block payload row {i}")))
            .collect();
        let validity: Vec<bool> = rows.iter().map(Option::is_some).collect();
        let nulls = Bitmap::from_bools(&validity);
        let mut payload = Vec::new();
        let mut sub_blocks = Vec::new();
        for (start, len) in [(0usize, 3usize), (3, 2)] {
            let mut raw = Vec::new();
            let _ = encode_null_header_with(len, true, |i| nulls.is_set(start + i), &mut raw);
            encode_utf8_plain_body(
                len,
                |i| rows[start + i].as_deref().map(str::as_bytes),
                &mut raw,
            );
            let compressed =
                compress_page(&raw, PageCodec::ZstdDict, DEFAULT_ZSTD_LEVEL, Some(&dict)).unwrap();
            sub_blocks.push(SubBlockEntry {
                rel_offset: payload.len() as u32,
                compressed_len: compressed.len() as u32,
                uncompressed_len: raw.len() as u32,
                crc32: crc32fast::hash(&compressed),
                num_rows: len as u32,
                codec: PageCodec::ZstdDict,
            });
            payload.extend_from_slice(&compressed);
        }
        let entry = PageEntry {
            rel_offset: 0,
            compressed_len: payload.len() as u32,
            uncompressed_len: sub_blocks.iter().map(|sb| sb.uncompressed_len).sum(),
            crc32: crc32fast::hash(&payload),
            num_rows: rows.len() as u32,
            null_count: 1,
            layout: PageLayout::SubBlocks(sub_blocks.into_boxed_slice()),
            min_max: PageMinMax::None,
            length_range: None,
        };
        let expected: Vec<ScalarValue> = rows
            .iter()
            .map(|row| match row {
                Some(s) => ScalarValue::Utf8(s.clone()),
                None => ScalarValue::Null(DataType::Utf8),
            })
            .collect();

        let mut decomp = PageDecompressor::new(Some(&dict)).unwrap();
        let mut ctx = StripeDecomp::new();
        let mut scratch = PageDecodeScratch::new();
        // The pooled state is reused across pages without carrying anything between them.
        for _ in 0..2 {
            let page = decode_sub_blocks(
                &payload,
                &entry,
                &field,
                None,
                &mut decomp,
                &mut ctx,
                &mut scratch,
            )
            .unwrap();
            let got: Vec<_> = (0..page.len()).map(|r| page.get_scalar(r)).collect();
            assert_eq!(got, expected);
        }

        let mut without_dict = PageDecompressor::new(None).unwrap();
        let error = decode_sub_blocks(
            &payload,
            &entry,
            &field,
            None,
            &mut without_dict,
            &mut ctx,
            &mut scratch,
        )
        .err()
        .unwrap();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
        let truncated = decode_sub_blocks(
            &payload[..payload.len() - 1],
            &entry,
            &field,
            None,
            &mut decomp,
            &mut ctx,
            &mut scratch,
        )
        .err()
        .unwrap();
        assert_eq!(truncated.code, goose_ir::ErrorCode::DataCorruption);
    }

    // =============================================================================
    // Patched frame-of-reference pages
    // =============================================================================

    const INT_KINDS: [DataType; 10] = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Decimal(18, 2),
    ];

    /// High-cardinality integers of `ty` with a wide outlier every 500 rows and, when `nullable`,
    /// a NULL every 9 rows.
    fn int_scalars(ty: &DataType, n: usize, nullable: bool, seed: u64) -> Vec<ScalarValue> {
        let mut state = seed | 1;
        (0..n)
            .map(|i| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let r = state;
                let outlier = i % 500 == 3;
                if nullable && i % 9 == 4 {
                    return ScalarValue::Null(ty.clone());
                }
                match ty {
                    DataType::Int8 => {
                        ScalarValue::Int8(if outlier { i8::MIN } else { (r % 100) as i8 })
                    }
                    DataType::Int16 => ScalarValue::Int16(if outlier {
                        i16::MAX
                    } else {
                        (r % 3_000) as i16
                    }),
                    DataType::Int32 => ScalarValue::Int32(if outlier {
                        i32::MIN
                    } else {
                        (r % 100_000) as i32
                    }),
                    DataType::Int64 => ScalarValue::Int64(if outlier {
                        i64::MAX / 4
                    } else {
                        (r % 100_000) as i64
                    }),
                    DataType::UInt8 => {
                        ScalarValue::UInt8(if outlier { u8::MAX } else { (r % 100) as u8 })
                    }
                    DataType::UInt16 => ScalarValue::UInt16(if outlier {
                        u16::MAX
                    } else {
                        (r % 3_000) as u16
                    }),
                    DataType::UInt32 => ScalarValue::UInt32(if outlier {
                        u32::MAX
                    } else {
                        (r % 100_000) as u32
                    }),
                    DataType::Date32 => ScalarValue::Date32(if outlier {
                        2_900_000
                    } else {
                        18_000 + (r % 3_000) as i32
                    }),
                    DataType::TimestampMicros => ScalarValue::TimestampMicros(if outlier {
                        9_000_000_000_000_000
                    } else {
                        1_700_000_000_000_000 + (r % 1_000_000_000) as i64
                    }),
                    _ => ScalarValue::Decimal128(
                        if outlier {
                            10i128.pow(17)
                        } else {
                            i128::from(r % 1_000_000)
                        },
                        18,
                        2,
                    ),
                }
            })
            .collect()
    }

    /// Writes one column with the given encoding selection.
    fn write_auto_column(
        field: &Field,
        scalars: &[ScalarValue],
        page_rows: usize,
        choice: EncodingChoice,
    ) -> (Vec<u8>, PagedColumnMeta) {
        let vector = Vector::from_scalars(&field.data_type, scalars).unwrap();
        let mut out = std::io::Cursor::new(vec![0u8; 16]);
        out.set_position(16);
        let written = write_paged_column(
            &mut out,
            field,
            &vector,
            choice,
            CodecChoice::default(),
            EncoderProfile::default(),
            page_rows,
        )
        .unwrap();
        (out.into_inner(), written.meta)
    }

    /// The uncompressed bytes of every page of a written column.
    fn column_pages(bytes: &[u8], meta: &PagedColumnMeta) -> Vec<(PageEntry, Vec<u8>)> {
        let span = meta.page_index;
        let start = span.offset as usize;
        let index = PageIndex::decode(
            &bytes[start..start + span.compressed_len as usize],
            meta.page_count,
            meta.data_len,
        )
        .unwrap();
        let mut decomp = PageDecompressor::new(None).unwrap();
        let mut ctx = StripeDecomp::new();
        index
            .pages
            .into_iter()
            .map(|entry| {
                let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
                let stored = &bytes[start..start + entry.compressed_len as usize];
                let raw = decomp
                    .decompress(
                        stored,
                        entry.uncompressed_len as usize,
                        entry.codec(),
                        &mut ctx,
                    )
                    .unwrap()
                    .to_vec();
                (entry, raw)
            })
            .collect()
    }

    #[test]
    fn pfor_pages_round_trip_every_int_kind_through_full_and_selective_decoders() {
        let active = [0u32, 1, 17, 500, 903];
        for ty in &INT_KINDS {
            for nullable in [false, true] {
                for (n, page_rows) in [
                    (1_024, 4_096),
                    (1_025, 4_096),
                    (4_096, 4_096),
                    (5_000, 4_096),
                    (5_000, 65_536),
                ] {
                    let field = Field::new("v", ty.clone(), nullable);
                    let scalars = int_scalars(ty, n, nullable, n as u64);
                    let (bytes, meta) =
                        write_auto_column(&field, &scalars, page_rows, EncodingChoice::Auto);
                    let (encodings, full, selected) = decode_column(&bytes, &meta, &field, &active);
                    let label = format!("{ty} nullable={nullable} n={n} page_rows={page_rows}");
                    assert_eq!(full, scalars, "{label}");
                    let want: Vec<ScalarValue> = (0..n)
                        .step_by(page_rows)
                        .flat_map(|p| active.iter().map(move |&a| p + a as usize))
                        .map(|r| scalars[r].clone())
                        .collect();
                    assert_eq!(selected, want, "{label}");
                    let pfor = encodings.contains(&PageEncoding::PforFastLanes1024);
                    if !matches!(ty, DataType::Int8 | DataType::UInt8) {
                        assert!(pfor, "{label}: {encodings:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn pfor_shrinks_outlier_pages_more_than_four_times() {
        let field = Field::new("v", DataType::Int64, false);
        let scalars: Vec<ScalarValue> = (0..4_096i64)
            .map(|i| {
                ScalarValue::Int64(if i % 683 == 5 {
                    i64::MAX / 2
                } else {
                    i * 37 % 100
                })
            })
            .collect();
        let (pfor_bytes, pfor) = write_auto_column(&field, &scalars, 4_096, EncodingChoice::Auto);
        let (for_bytes, plain_for) =
            write_auto_column(&field, &scalars, 4_096, EncodingChoice::ForBitPack);
        assert!(
            plain_for.data_len > 4 * pfor.data_len,
            "{} vs {}",
            plain_for.data_len,
            pfor.data_len
        );
        for (bytes, meta, encoding) in [
            (&pfor_bytes, &pfor, PageEncoding::PforFastLanes1024),
            (&for_bytes, &plain_for, PageEncoding::ForBitPack),
        ] {
            let (encodings, full, selected) = decode_column(bytes, meta, &field, &[5, 688, 4_095]);
            assert_eq!(encodings, [encoding]);
            assert_eq!(full, scalars);
            assert_eq!(
                selected,
                [
                    scalars[5].clone(),
                    scalars[688].clone(),
                    scalars[4_095].clone()
                ]
            );
        }
    }

    #[test]
    fn small_chunks_never_emit_pfor() {
        let field = Field::new("v", DataType::Int64, true);
        let small = int_scalars(&DataType::Int64, 1_023, true, 5);
        let (bytes, meta) = write_auto_column(&field, &small, 4_096, EncodingChoice::Auto);
        let (encodings, full, _) = decode_column(&bytes, &meta, &field, &[0]);
        assert!(
            !encodings.contains(&PageEncoding::PforFastLanes1024),
            "{encodings:?}"
        );
        assert_eq!(full, small);
    }

    #[test]
    fn pfor_page_predicates_match_decoded_evaluation() {
        let field = Field::new("v", DataType::Int32, true);
        let scalars = int_scalars(&DataType::Int32, 5_000, true, 11);
        let (bytes, meta) = write_auto_column(&field, &scalars, 4_096, EncodingChoice::Auto);
        let lit = ScalarValue::Int32;
        let mut cases: Vec<Vec<EarlyPredicate>> = [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ]
        .into_iter()
        .flat_map(|op| {
            [i32::MIN, -1, 0, 5_000, 99_999, i32::MAX]
                .map(|v| vec![EarlyPredicate::Cmp { op, lit: lit(v) }])
        })
        .collect();
        cases.push(vec![EarlyPredicate::InSet(vec![
            lit(i32::MIN),
            lit(7),
            lit(42),
        ])]);
        cases.push(vec![EarlyPredicate::Between {
            low: lit(100),
            high: lit(200),
        }]);
        cases.push(vec![
            EarlyPredicate::IsNotNull,
            EarlyPredicate::Cmp {
                op: BinaryOp::Lt,
                lit: lit(50_000),
            },
        ]);
        let mut scratch = PageDecodeScratch::new();
        let pages = column_pages(&bytes, &meta);
        assert!(
            pages
                .iter()
                .all(|(entry, _)| entry.encoding() == PageEncoding::PforFastLanes1024)
        );
        let decode_ctx = ColumnDecodeContext {
            field: &field,
            physical_type: goose_format::schema::PhysicalType::Int64,
            emit_narrow_i64: false,
            dict: None,
            fsst: None,
            page_offsets: None,
        };
        for (entry, raw) in &pages {
            let page = decode_page(raw, entry, decode_ctx, &mut scratch).unwrap();
            let rows = entry.num_rows as usize;
            let sparse = SelectivityVector::from_bitmap(Bitmap::from_bools(
                &(0..rows).map(|i| i % 13 == 0).collect::<Vec<_>>(),
            ));
            for preds in &cases {
                for initial in [None, Some(&sparse)] {
                    for need in [false, true] {
                        let (sel, vec) = eval_page_predicates(
                            raw,
                            entry,
                            decode_ctx,
                            PagePredicates {
                                preds,
                                dict_match_mask: None,
                                initial_active: initial,
                                need_output_vector: need,
                            },
                            &mut scratch,
                        )
                        .unwrap();
                        let want = eval_early_predicates(preds, &page, initial).unwrap();
                        assert_eq!(sel.to_indices(), want.to_indices(), "{preds:?}");
                        if let Some(vec) = vec {
                            assert_eq!(vec.len(), rows);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn alp_float_column_round_trip() {
        // Direct column encoding check for AlpFloat on Float64 and Float32.
        let f64_field = Field::new("p64", DataType::Float64, true);
        let f64_vals: Vec<ScalarValue> = (0..4_096)
            .map(|i| {
                if i % 53 == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else if i == 17 {
                    ScalarValue::Float64(-0.0)
                } else if i == 513 {
                    ScalarValue::Float64(f64::INFINITY)
                } else {
                    ScalarValue::Float64((i * 19 % 50_000) as f64 / 100.0)
                }
            })
            .collect();
        let (alp_bytes, alp_meta) =
            write_auto_column(&f64_field, &f64_vals, 4_096, EncodingChoice::Auto);
        let (_plain_bytes, plain_meta) =
            write_auto_column(&f64_field, &f64_vals, 4_096, EncodingChoice::Plain);
        assert!(
            plain_meta.data_len > 2 * alp_meta.data_len,
            "{} vs {}",
            plain_meta.data_len,
            alp_meta.data_len
        );
        let (encs, full, selected) =
            decode_column(&alp_bytes, &alp_meta, &f64_field, &[0, 17, 513, 4_095]);
        assert_eq!(encs, [PageEncoding::AlpFloat]);
        assert_eq!(full.len(), f64_vals.len());
        if let ScalarValue::Float64(v) = full[17] {
            assert_eq!(v.to_bits(), (-0.0f64).to_bits());
        } else {
            panic!("expected Float64 at row 17");
        }
        assert_eq!(selected.len(), 4);
    }

    #[test]
    fn wide_decimal_chunks_take_integer_encodings_when_values_fit_i64() {
        let ty = DataType::Decimal(38, 2);
        let field = Field::new("amount", ty.clone(), true);
        let dec = |v: i128| ScalarValue::Decimal128(v, 38, 2);
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let fitting: Vec<ScalarValue> = (0..8_192)
            .map(|r| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if r % 97 == 0 {
                    ScalarValue::Null(ty.clone())
                } else {
                    dec(i128::from(state % 10_000_000))
                }
            })
            .collect();
        let mut overflowing = fitting.clone();
        overflowing[5_000] = dec(i128::from(i64::MAX) + 1);
        let bounds = vec![
            dec(i128::from(i64::MIN)),
            dec(i128::from(i64::MAX)),
            ScalarValue::Null(ty.clone()),
            dec(-1),
        ];
        let cases = [
            ("fitting", &fitting, PhysicalType::Int64),
            ("overflowing", &overflowing, PhysicalType::Int128),
            ("bounds", &bounds, PhysicalType::Int64),
        ];
        for (name, scalars, physical_type) in cases {
            let vector = Vector::from_scalars(&ty, scalars).unwrap();
            let mut out = std::io::Cursor::new(vec![0u8; 16]);
            out.set_position(16);
            let written = write_paged_column(
                &mut out,
                &field,
                &vector,
                EncodingChoice::Auto,
                CodecChoice::default(),
                EncoderProfile::default(),
                PAGE_ROWS,
            )
            .unwrap();
            assert_eq!(written.meta.physical_type, physical_type, "{name}");
            // Page-relative rows selected from every page.
            let active = [0u32, 1, 3];
            let (encodings, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &active);
            assert_eq!(full, *scalars, "{name}");
            let expected: Vec<_> = (0..scalars.len())
                .step_by(PAGE_ROWS)
                .flat_map(|page| active.iter().map(move |&r| page + r as usize))
                .map(|r| scalars[r].clone())
                .collect();
            assert_eq!(selected, expected, "{name}");
            let values = || {
                scalars.iter().filter_map(|v| match v {
                    ScalarValue::Decimal128(v, ..) => Some(*v),
                    _ => None,
                })
            };
            assert_eq!(
                written.min,
                values().min().map(|v| FormatScalar::Decimal128(v, 38, 2)),
                "{name}"
            );
            assert_eq!(
                written.max,
                values().max().map(|v| FormatScalar::Decimal128(v, 38, 2)),
                "{name}"
            );
            if name == "fitting" {
                assert!(
                    encodings.iter().all(|e| matches!(
                        e,
                        PageEncoding::ForBitPack | PageEncoding::PforFastLanes1024
                    )),
                    "{name}: {encodings:?}"
                );
                // 24-bit values bit-pack well below the 16 bytes of a wide lane.
                assert!(written.meta.data_len < 8_192 * 4, "{name}");
            }
        }
    }

    #[test]
    fn float32_pages_keep_native_4_byte_width() {
        let field = Field::new("f", DataType::Float32, true);
        let n = 512usize;
        let non_const: Vec<ScalarValue> = (0..n)
            .map(|i| {
                if i == 7 {
                    ScalarValue::Null(DataType::Float32)
                } else {
                    ScalarValue::Float32(f32::from_bits(
                        0x3f80_0000u32.wrapping_add(i as u32 * 131),
                    ))
                }
            })
            .collect();
        let vec_non_const = Vector::from_scalars(&DataType::Float32, &non_const).unwrap();
        let null_hdr_bytes = 1 + n.div_ceil(8);
        let expected_4b = null_hdr_bytes + n * 4;
        for (choice, expected_enc) in [
            (EncodingChoice::Plain, PageEncoding::Plain),
            (
                EncodingChoice::ByteStreamSplit,
                PageEncoding::ByteStreamSplit,
            ),
        ] {
            let mut out = Cursor::new(Vec::new());
            let written = write_paged_column(
                &mut out,
                &field,
                &vec_non_const,
                choice,
                CodecChoice::Explicit(ColumnCodec::Uncompressed),
                EncoderProfile::default(),
                PAGE_ROWS,
            )
            .unwrap();
            let pages = column_pages(out.get_ref(), &written.meta);
            assert_eq!(pages.len(), 1);
            assert_eq!(pages[0].0.encoding(), expected_enc);
            assert_eq!(
                pages[0].0.uncompressed_len as usize, expected_4b,
                "{choice:?} must store 4 bytes/row for Float32"
            );
            let (_, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &[0, 7, 15, 511]);
            assert_eq!(full, non_const);
            assert_eq!(
                selected,
                vec![
                    non_const[0].clone(),
                    non_const[7].clone(),
                    non_const[15].clone(),
                    non_const[511].clone(),
                ]
            );
        }

        // Constant Float32 page stores 1-byte null header + 4-byte f32 payload.
        let const_vec = Vector::new_constant(ScalarValue::Float32(-0.0f32), 64);
        let mut out = Cursor::new(Vec::new());
        let written = write_paged_column(
            &mut out,
            &field,
            &const_vec,
            EncodingChoice::Plain,
            CodecChoice::Explicit(ColumnCodec::Uncompressed),
            EncoderProfile::default(),
            PAGE_ROWS,
        )
        .unwrap();
        let pages = column_pages(out.get_ref(), &written.meta);
        assert_eq!(pages[0].0.encoding(), PageEncoding::Constant);
        assert_eq!(pages[0].0.uncompressed_len, 1 + 4);
        let (_, full, _) = decode_column(out.get_ref(), &written.meta, &field, &[0, 63]);
        assert!(matches!(full[0], ScalarValue::Float32(v) if v.to_bits() == (-0.0f32).to_bits()));
    }

    #[test]
    fn wide_timestamps_route_to_int128_with_zone_maps_and_roundtrip() {
        let field = Field::new("ts", DataType::TimestampMicros, true);
        let limit = i64::MAX / 1_000;
        let wide_lo = -limit - 10_000_000;
        let wide_hi = limit + 10_000_000;
        let rows: Vec<ScalarValue> = (0..128)
            .map(|i| match i {
                0 => ScalarValue::TimestampMicros(wide_lo),
                1 => ScalarValue::Null(DataType::TimestampMicros),
                64 => ScalarValue::TimestampMicros(0),
                127 => ScalarValue::TimestampMicros(wide_hi),
                _ => ScalarValue::TimestampMicros(wide_lo + (i as i64) * 1_000),
            })
            .collect();
        let vector = Vector::from_scalars(&DataType::TimestampMicros, &rows).unwrap();
        for (choice, expected_enc) in [
            (EncodingChoice::Auto, PageEncoding::Plain),
            (
                EncodingChoice::ByteStreamSplit,
                PageEncoding::ByteStreamSplit,
            ),
        ] {
            let mut out = Cursor::new(Vec::new());
            let written = write_paged_column(
                &mut out,
                &field,
                &vector,
                choice,
                CodecChoice::Explicit(ColumnCodec::Uncompressed),
                EncoderProfile::default(),
                PAGE_ROWS,
            )
            .unwrap();
            assert_eq!(
                written.meta.physical_type,
                goose_format::schema::PhysicalType::Int128
            );
            assert_eq!(written.min, Some(FormatScalar::TimestampMicros(wide_lo)));
            assert_eq!(written.max, Some(FormatScalar::TimestampMicros(wide_hi)));
            let pages = column_pages(out.get_ref(), &written.meta);
            assert_eq!(pages[0].0.encoding(), expected_enc);
            assert_eq!(
                pages[0].0.min_max,
                PageMinMax::I128(i128::from(wide_lo) * 1_000, i128::from(wide_hi) * 1_000)
            );
            assert!(page_pruned_by_predicates(
                &pages[0].0,
                &DataType::TimestampMicros,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::Gt,
                    lit: ScalarValue::TimestampMicros(wide_hi),
                }]
            ));
            assert!(!page_pruned_by_predicates(
                &pages[0].0,
                &DataType::TimestampMicros,
                &[EarlyPredicate::Cmp {
                    op: BinaryOp::Eq,
                    lit: ScalarValue::TimestampMicros(wide_hi),
                }]
            ));
            let (_, full, selected) =
                decode_column(out.get_ref(), &written.meta, &field, &[0, 1, 64, 127]);
            assert_eq!(full, rows);
            assert_eq!(
                selected,
                vec![
                    rows[0].clone(),
                    rows[1].clone(),
                    rows[64].clone(),
                    rows[127].clone(),
                ]
            );
        }

        // Constant wide timestamp page also uses Int128 and roundtrips cleanly.
        let const_ts = Vector::new_constant(ScalarValue::TimestampMicros(wide_hi), 32);
        let mut out = Cursor::new(Vec::new());
        let written = write_paged_column(
            &mut out,
            &field,
            &const_ts,
            EncodingChoice::Auto,
            CodecChoice::default(),
            EncoderProfile::default(),
            PAGE_ROWS,
        )
        .unwrap();
        assert_eq!(
            written.meta.physical_type,
            goose_format::schema::PhysicalType::Int128
        );
        let (encodings, full, _) = decode_column(out.get_ref(), &written.meta, &field, &[0, 31]);
        assert_eq!(encodings, vec![PageEncoding::Constant]);
        assert_eq!(full, vec![ScalarValue::TimestampMicros(wide_hi); 32]);
    }

    #[test]
    fn frame_encoding_option_is_rejected_and_null_uses_constant() {
        assert!(EncodingChoice::parse(Some("frame")).is_err());

        let field = Field::new("n", DataType::Null, true);
        let vector = Vector::new_null(DataType::Null, 100);
        let mut out = Cursor::new(Vec::new());
        let written = write_paged_column(
            &mut out,
            &field,
            &vector,
            EncodingChoice::Auto,
            CodecChoice::default(),
            EncoderProfile::default(),
            PAGE_ROWS,
        )
        .unwrap();
        assert_eq!(
            written.meta.physical_type,
            goose_format::schema::PhysicalType::Null
        );
        let (encodings, full, selected) =
            decode_column(out.get_ref(), &written.meta, &field, &[0, 50, 99]);
        assert_eq!(encodings, vec![PageEncoding::Constant]);
        assert_eq!(full, vec![ScalarValue::Null(DataType::Null); 100]);
        assert_eq!(selected, vec![ScalarValue::Null(DataType::Null); 3]);
    }

    #[test]
    fn table_hll_add_bytes_uses_xxh3_and_estimates_accurately() {
        let mut hll = goose_format::schema::TableHll::new();
        for i in 0..20_000u64 {
            let s = format!("key-{i:08x}-suffix");
            hll.add_bytes(s.as_bytes());
        }
        let est = goose_format::schema::TableHll::estimate_slice(&hll.regs).unwrap();
        assert!(
            (16_000..=24_000).contains(&est),
            "expected XXH3 TableHll estimate near 20,000, got {est}"
        );
    }
}
