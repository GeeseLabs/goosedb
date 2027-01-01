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

    use goose_format::catalog::EncoderProfile;
    use goose_format::fsst::FsstTable;
    use goose_format::paged::PAGE_ROWS;
    use goose_format::paged::PageCodec;
    use goose_format::paged::PageDecompressor;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageEntry;
    use goose_format::paged::PageIndex;
    use goose_format::paged::StripeDecomp;
    use goose_format::paged::WriteColOpts;
    use goose_format::paged::encode_plain_page;
    use goose_format::paged::write_bytes_column_with_pgi;
    use goose_format::skip_index::pages_with_selected_codes;
    use goose_format::stripe::DistinctCount;
    use goose_format::test_utils::CodecChoice;
    use goose_format::test_utils::DEFAULT_ZSTD_LEVEL;
    use goose_format::test_utils::EncodingChoice;
    use goose_format::test_utils::compress_page;
    use goose_format::test_utils::dict_pays_off;
    use goose_format::test_utils::dict_prefix_too_distinct;
    use goose_format::test_utils::encode_dict_sidecar;
    use goose_format::test_utils::sample_page_ranges;
    use goose_format::test_utils::spread_sample_too_distinct;
    use goose_function::predicate::EarlyPredicate;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
    use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
    use goose_lakehouse::test_utils::goose_db::codec::PagePredicates;
    use goose_lakehouse::test_utils::goose_db::codec::PagedColumnWriteResult;
    use goose_lakehouse::test_utils::goose_db::codec::SharedDict;
    use goose_lakehouse::test_utils::goose_db::codec::decode_dict_vector;
    use goose_lakehouse::test_utils::goose_db::codec::decode_dict_vector_with_fsst;
    use goose_lakehouse::test_utils::goose_db::codec::decode_page;
    use goose_lakehouse::test_utils::goose_db::codec::eval_page_predicates;
    use goose_lakehouse::test_utils::goose_db::codec::precompute_dict_pred_mask;
    use goose_vector::Vector;

    struct Written {
        bytes: Vec<u8>,
        result: PagedColumnWriteResult,
        data_type: DataType,
    }

    impl Written {
        fn span(&self, span: &goose_format::stripe::BlockSpan) -> &[u8] {
            let start = span.offset as usize;
            &self.bytes[start..start + span.compressed_len as usize]
        }

        fn pages(&self) -> Vec<PageEntry> {
            let meta = &self.result.meta;
            PageIndex::decode(self.span(&meta.page_index), meta.page_count, meta.data_len)
                .unwrap()
                .pages
        }

        fn dict(&self) -> Option<Vector> {
            let span = self.result.meta.dict.as_ref()?;
            let fsst = self.fsst();
            Some(
                decode_dict_vector_with_fsst(
                    self.span(span),
                    &self.data_type,
                    false,
                    fsst.as_ref(),
                )
                .unwrap(),
            )
        }

        fn fsst(&self) -> Option<FsstTable> {
            let span = self.result.meta.fsst.as_ref()?;
            Some(FsstTable::deserialize(self.span(span)).unwrap())
        }

        /// Decompressed bytes of every page.
        fn raw_pages(&self) -> Vec<(PageEntry, Vec<u8>)> {
            let meta = &self.result.meta;
            let zstd_dict = meta.zstd_dict.as_ref().map(|s| self.span(s));
            let mut decomp = PageDecompressor::new(zstd_dict).unwrap();
            let mut ctx = StripeDecomp::new();
            self.pages()
                .into_iter()
                .map(|entry| {
                    let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
                    let stored = &self.bytes[start..start + entry.compressed_len as usize];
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
                    (entry, raw)
                })
                .collect()
        }

        /// Every row, decoded page by page.
        fn rows(&self) -> Vec<Vec<u8>> {
            let field = Field::new("s", self.data_type.clone(), false);
            let dict = self.dict().map(SharedDict::from_vector);
            let fsst = self.fsst();
            let offsets = self.result.meta.offsets.as_ref().map(|span| {
                let raw = bytes::Bytes::copy_from_slice(self.span(span));
                goose_format::paged::OffsetsBlock::decode(
                    raw,
                    self.result.meta.page_count,
                    self.data_type == DataType::Utf8,
                )
                .unwrap()
            });
            let mut decomp = PageDecompressor::new(None).unwrap();
            let mut dctx = StripeDecomp::new();
            let mut scratch = PageDecodeScratch::new();
            let mut rows = Vec::new();
            for (page_idx, (entry, raw)) in self.raw_pages().into_iter().enumerate() {
                let page_offsets = offsets.as_ref().map(|ob| {
                    ob.decode_page(
                        page_idx,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut decomp,
                        &mut dctx,
                        &mut scratch.tmp_u64,
                    )
                    .unwrap()
                });
                let ctx = ColumnDecodeContext {
                    field: &field,
                    physical_type: goose_format::schema::PhysicalType::Binary,
                    emit_narrow_i64: false,
                    dict: dict.as_ref(),
                    fsst: fsst.as_ref(),
                    page_offsets: page_offsets.as_ref(),
                };
                let page = decode_page(&raw, &entry, ctx, &mut scratch).unwrap();
                rows.extend((0..page.len()).map(|r| match page.get_scalar(r) {
                    ScalarValue::Utf8(s) => s.into_bytes(),
                    ScalarValue::Binary(b) => b,
                    other => panic!("unexpected {other:?}"),
                }));
            }
            rows
        }

        /// Distinct `(encoding, codec)` pairs of the pages, in first-use order.
        fn page_kinds(&self) -> Vec<(PageEncoding, PageCodec)> {
            let mut kinds = Vec::new();
            for p in self.pages() {
                if !kinds.contains(&(p.encoding(), p.codec())) {
                    kinds.push((p.encoding(), p.codec()));
                }
            }
            kinds
        }
    }

    fn bytes_of<T: AsRef<[u8]>>(rows: &[T]) -> Vec<Vec<u8>> {
        rows.iter().map(|r| r.as_ref().to_vec()).collect()
    }

    fn write_utf8(rows: &[String], page_rows: usize) -> Written {
        write_column(rows, true, page_rows)
    }

    fn write_column<T: AsRef<[u8]>>(rows: &[T], is_utf8: bool, page_rows: usize) -> Written {
        let mut out = Cursor::new(vec![0u8; 16]);
        out.set_position(16);
        let logical_bytes = rows.iter().map(|s| s.as_ref().len() as u64 + 16).sum();
        let result = write_bytes_column_with_pgi(
            &mut out,
            rows.len(),
            |i| rows[i].as_ref(),
            is_utf8,
            None,
            WriteColOpts {
                logical_bytes,
                encoding_choice: EncodingChoice::Auto,
                codec_choice: CodecChoice::Auto,
                profile: EncoderProfile::default(),
                page_rows,
            },
        )
        .unwrap();
        Written {
            bytes: out.into_inner(),
            result,
            data_type: if is_utf8 {
                DataType::Utf8
            } else {
                DataType::Binary
            },
        }
    }

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    #[test]
    fn dictionary_heuristics_keep_medium_cardinality_and_reject_unique_prefixes() {
        // A 512-row prefix only rejects near-unique values in small stripes.
        assert!(dict_prefix_too_distinct(512, 481, 8_192));
        assert!(!dict_prefix_too_distinct(512, 481, 65_536));
        assert!(!dict_prefix_too_distinct(512, 300, 8_192));
        // At 4,096 rows: mostly distinct values in a small stripe, or almost no repeats at all.
        assert!(dict_prefix_too_distinct(4_096, 3_100, 16_384));
        assert!(!dict_prefix_too_distinct(4_096, 3_100, 65_536));
        assert!(dict_prefix_too_distinct(4_096, 4_080, 262_144));
        assert!(!dict_prefix_too_distinct(4_096, 3_968, 262_144));
        assert!(!dict_prefix_too_distinct(1_000, 1_000, 8_192));

        // 12,000 entries over 65,536 rows of 15 bytes: 228 KB of entries + 115 KB of codes.
        let sidecar = 4 + 12_000 * 19;
        assert!(dict_pays_off(12_000, sidecar, 65_536, 65_536, 65_536 * 15));
        // The same entries cover too few rows to save bytes, unless the sidecar compresses.
        assert!(!dict_pays_off(12_000, sidecar, 24_000, 24_000, 24_000 * 10));
        assert!(dict_pays_off(
            12_000,
            sidecar / 4,
            24_000,
            24_000,
            24_000 * 10
        ));
        // More than one entry per two rows is never accepted.
        assert!(!dict_pays_off(12_000, 0, 23_999, 65_536, 1 << 30));
        // Small dictionaries are accepted on cardinality alone.
        assert!(dict_pays_off(4_096, sidecar, 8_192, 8_192, 0));
    }

    #[test]
    fn large_dictionary_sidecars_are_compressed_and_validated() {
        // 10,000 clerk names: 190 KB of raw entries.
        let names: Vec<String> = (0..10_000)
            .map(|k| format!("Clerk#{:09}", k * 7 + 1))
            .collect();
        let entries: Vec<&[u8]> = names.iter().map(String::as_bytes).collect();
        let raw = encode_dict_sidecar(&entries, None).unwrap();
        let packed = encode_dict_sidecar(&entries, Some(DEFAULT_ZSTD_LEVEL)).unwrap();
        assert_eq!(raw.len(), 4 + 10_000 * 19);
        assert!(
            packed.len() * 4 < raw.len(),
            "{} of {}",
            packed.len(),
            raw.len()
        );
        let expect: Vec<ScalarValue> = names.iter().cloned().map(ScalarValue::Utf8).collect();
        for bytes in [&raw, &packed] {
            let dict = decode_dict_vector(bytes, &DataType::Utf8, false).unwrap();
            assert_eq!(
                (0..dict.len())
                    .map(|i| dict.get_scalar(i))
                    .collect::<Vec<_>>(),
                expect
            );
        }

        // Small or incompressible dictionaries stay inline.
        assert_eq!(
            encode_dict_sidecar(&entries[..100], Some(DEFAULT_ZSTD_LEVEL)).unwrap(),
            encode_dict_sidecar(&entries[..100], None).unwrap()
        );
        let mut state = 0x7a11_u64;
        let noise: Vec<Vec<u8>> = (0..1_000)
            .map(|_| {
                (0..8)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let noise: Vec<&[u8]> = noise.iter().map(Vec::as_slice).collect();
        assert_eq!(
            encode_dict_sidecar(&noise, Some(DEFAULT_ZSTD_LEVEL)).unwrap(),
            encode_dict_sidecar(&noise, None).unwrap()
        );

        // A truncated frame, a wrong or oversized declared length, and a missing length fail.
        let with_raw_len = |len: u32| {
            let mut b = packed.clone();
            b[4..8].copy_from_slice(&len.to_le_bytes());
            b
        };
        let declared = u32::from_le_bytes(packed[4..8].try_into().unwrap());
        for bad in [
            packed[..packed.len() - 9].to_vec(),
            with_raw_len(declared + 1),
            with_raw_len(declared - 1),
            with_raw_len(u32::MAX),
            packed[..6].to_vec(),
        ] {
            let err = decode_dict_vector(&bad, &DataType::Utf8, false)
                .err()
                .unwrap();
            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        }

        // A written clerk column stores the FSST random-access compressed sidecar under Balanced
        // and the ZSTD archival sidecar under CompactArchive, reading back every row verbatim.
        let rows: Vec<String> = (0..65_536)
            .map(|i| names[(i * 37) % 10_000].clone())
            .collect();
        let written = write_utf8(&rows, PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::DictBitPack, PageCodec::None)]
        );
        let span = written.result.meta.dict.as_ref().unwrap();
        assert!((span.compressed_len as usize) * 100 <= raw.len() * 85);
        assert!(written.fsst().is_some());
        assert_eq!(written.dict().unwrap().len(), 10_000);
        assert_eq!(written.rows(), bytes_of(&rows));

        let mut archival_out = Cursor::new(vec![0u8; 16]);
        archival_out.set_position(16);
        let logical_bytes = rows.iter().map(|s| s.len() as u64 + 16).sum();
        let archival_res = write_bytes_column_with_pgi(
            &mut archival_out,
            rows.len(),
            |i| rows[i].as_bytes(),
            true,
            None,
            WriteColOpts {
                logical_bytes,
                encoding_choice: EncodingChoice::Auto,
                codec_choice: CodecChoice::Auto,
                profile: EncoderProfile::CompactArchive,
                page_rows: PAGE_ROWS,
            },
        )
        .unwrap();
        let archival_span = archival_res.meta.dict.as_ref().unwrap();
        assert!((archival_span.compressed_len as usize) * 4 < raw.len());
    }

    #[test]
    fn unique_prefixes_keep_a_dictionary_when_values_repeat_later_in_the_stripe() {
        const ROWS: usize = 131_072;
        const DISTINCT: usize = 40_000;
        // 7,919 is coprime to 40,000, so the first 40,000 rows are distinct and the rest repeat.
        let mid: Vec<String> = (0..ROWS)
            .map(|i| format!("mid-{:08}", (i * 7_919) % DISTINCT))
            .collect();
        let unique: Vec<String> = (0..ROWS)
            .map(|i| format!("{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)))
            .collect();
        // Both 4,096-row prefixes are unique; only the spread sample tells them apart.
        assert!(dict_prefix_too_distinct(4_096, 4_096, ROWS));
        assert!(!spread_sample_too_distinct(
            ROWS,
            &|i| mid[i].as_bytes(),
            |_| true,
        ));
        assert!(spread_sample_too_distinct(
            ROWS,
            &|i| unique[i].as_bytes(),
            |_| true,
        ));

        let written = write_utf8(&mid, PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::DictBitPack, PageCodec::None)]
        );
        assert_eq!(
            written.result.distinct_count,
            Some(DistinctCount::Exact(DISTINCT as u64))
        );
        assert_eq!(written.rows(), bytes_of(&mid));

        let written = write_utf8(&unique, PAGE_ROWS);
        assert!(written.result.meta.dict.is_none());
        assert_eq!(written.rows(), bytes_of(&unique));
    }

    #[test]
    fn medium_cardinality_strings_use_a_dictionary_with_bucketed_page_masks() {
        const ROWS: usize = 65_536;
        const DISTINCT: usize = 12_000;
        let value = |k: usize| format!("Part#{k:06}|LG BOX|Brand#{}", k % 55);
        // Every value at least five times, in random order.
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut shuffled: Vec<String> = (0..ROWS).map(|i| value(i % DISTINCT)).collect();
        for i in (1..ROWS).rev() {
            shuffled.swap(i, (xorshift(&mut state) % (i as u64 + 1)) as usize);
        }
        // Each value in one run of five or six adjacent rows.
        let clustered: Vec<String> = (0..ROWS).map(|i| value(i * DISTINCT / ROWS)).collect();

        for rows in [&shuffled, &clustered] {
            let written = write_utf8(rows, PAGE_ROWS);
            assert_eq!(
                written.page_kinds(),
                [(PageEncoding::DictBitPack, PageCodec::None)]
            );
            let dict = written.dict().unwrap();
            assert_eq!(dict.len(), DISTINCT);
            assert_eq!(
                written.result.distinct_count,
                Some(DistinctCount::Exact(DISTINCT as u64))
            );
            assert_eq!(written.rows(), bytes_of(rows));
            // 16 pages need two bitmap bytes per row, so 12,000 codes share 2,048 buckets.
            let masks = written.result.page_dict_masks.clone().unwrap();
            assert_eq!(masks.len(), 2_048 * 2);
        }

        // In clustered data the bucketed bitmap skips most pages for an equality predicate and
        // never skips a page holding the value.
        let written = write_utf8(&clustered, PAGE_ROWS);
        let dict = written.dict().unwrap();
        let masks = written.result.page_dict_masks.clone().unwrap();
        for k in (0..DISTINCT).step_by(331) {
            let target = value(k);
            let pred = EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Utf8(target.clone()),
            };
            let selected = precompute_dict_pred_mask(&dict, &[pred]).unwrap().unwrap();
            let pages = pages_with_selected_codes(&masks, &selected, 16).unwrap();
            for (row, s) in clustered.iter().enumerate() {
                if *s == target {
                    assert!(pages[row / PAGE_ROWS], "{target} row {row}");
                }
            }
            let read = pages.iter().filter(|&&p| p).count();
            assert!(read <= 8, "{target} reads {read} of 16 pages");
        }
    }

    #[test]
    fn near_unique_strings_skip_the_dictionary() {
        for rows in [8_192usize, 65_536] {
            let values: Vec<String> = (0..rows)
                .map(|i| format!("{:016x}", (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)))
                .collect();
            let written = write_utf8(&values, PAGE_ROWS);
            assert!(written.result.meta.dict.is_none(), "{rows}");
            assert!(written.result.page_dict_masks.is_none(), "{rows}");
            assert_eq!(written.rows(), bytes_of(&values));
        }
    }

    #[test]
    fn compressible_patterned_strings_choose_fsst_with_encoded_domain_predicates() {
        const WORDS: [&str; 32] = [
            "furious", "careful", "quickly", "blithe", "regular", "express", "pending", "final",
            "ironic", "special", "deposit", "package", "request", "account", "even", "silent",
            "bold", "unusual", "slyly", "fluffy", "ruthless", "idle", "busy", "daring", "AIR",
            "RAIL", "SHIP", "TRUCK", "MAIL", "FOB", "BUILDING", "MACHINE",
        ];
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let rows: Vec<String> = (0..16_384usize)
            .map(|i| {
                let mut row = format!("Customer#{:09}", i * 7);
                for _ in 0..6 {
                    row.push('|');
                    row.push_str(WORDS[(xorshift(&mut state) % 32) as usize]);
                }
                row
            })
            .collect();

        // Zstd shrinks the sampled pages more than 3.125x, which used to rule out FSST.
        let (mut plain, mut zstd) = (0usize, 0usize);
        for (st, ln) in sample_page_ranges(rows.len(), PAGE_ROWS) {
            let mut buf = Vec::new();
            encode_plain_page(st, ln, None, &|i| Some(rows[i].as_bytes()), &mut buf);
            plain += buf.len();
            zstd += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        assert!(zstd * 100 < plain * 32, "zstd {zstd} of plain {plain}");

        let written = write_utf8(&rows, PAGE_ROWS);
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::Fsst, PageCodec::None)]
        );
        assert_eq!(written.rows(), bytes_of(&rows));

        let field = Field::new("s", DataType::Utf8, false);
        let tbl = written.fsst().unwrap();
        let mut scratch = PageDecodeScratch::new();
        let target = rows[5_000].clone();
        let preds = [
            (
                EarlyPredicate::Like("Customer#0001%".into()),
                "Customer#0001",
            ),
            (
                EarlyPredicate::Cmp {
                    op: BinaryOp::Eq,
                    lit: ScalarValue::Utf8(target.clone()),
                },
                target.as_str(),
            ),
        ];
        let offsets = written.result.meta.offsets.as_ref().map(|span| {
            let raw = bytes::Bytes::copy_from_slice(written.span(span));
            goose_format::paged::OffsetsBlock::decode(raw, written.result.meta.page_count, true)
                .unwrap()
        });
        let mut off_decomp = PageDecompressor::new(None).unwrap();
        let mut off_dctx = StripeDecomp::new();
        for (pred, needle) in &preds {
            let mut matched = Vec::new();
            let page_preds = PagePredicates {
                preds: std::slice::from_ref(pred),
                dict_match_mask: None,
                initial_active: None,
                need_output_vector: false,
            };
            for (page, (entry, raw)) in written.raw_pages().into_iter().enumerate() {
                let page_offsets = offsets.as_ref().map(|ob| {
                    ob.decode_page(
                        page,
                        entry.num_rows as usize,
                        entry.null_count,
                        &mut off_decomp,
                        &mut off_dctx,
                        &mut scratch.tmp_u64,
                    )
                    .unwrap()
                });
                let decode_ctx = ColumnDecodeContext {
                    field: &field,
                    physical_type: goose_format::schema::PhysicalType::Binary,
                    emit_narrow_i64: false,
                    dict: None,
                    fsst: Some(&tbl),
                    page_offsets: page_offsets.as_ref(),
                };
                let (sel, _) =
                    eval_page_predicates(&raw, &entry, decode_ctx, page_preds, &mut scratch)
                        .unwrap();
                let base = page * PAGE_ROWS;
                matched.extend(
                    (0..entry.num_rows as usize)
                        .filter(|&r| sel.is_selected(r))
                        .map(|r| base + r),
                );
            }
            let expected: Vec<usize> = (0..rows.len())
                .filter(|&i| match pred {
                    EarlyPredicate::Like(_) => rows[i].starts_with(needle),
                    _ => rows[i] == *needle,
                })
                .collect();
            assert!(!expected.is_empty());
            assert_eq!(matched, expected, "{pred:?}");
        }
    }

    #[test]
    fn small_structured_pages_train_a_zstd_dictionary() {
        // Binary records: one of 16 random 96-byte templates, eight random bytes and a sequence
        // number. Each 64-row page alone spends most of its Zstd output on the templates' first
        // copies.
        let mut state = 0x1234_5678_9abc_def1u64;
        let templates: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                (0..12)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let rows: Vec<Vec<u8>> = (0..4_096u32)
            .map(|i| {
                let r = xorshift(&mut state);
                let mut row = vec![0x0a, 0x60];
                row.extend_from_slice(&templates[(r % 16) as usize]);
                row.extend_from_slice(&xorshift(&mut state).to_le_bytes());
                row.extend_from_slice(&i.to_le_bytes());
                row
            })
            .collect();
        let page_rows = 64;
        let written = write_column(&rows, false, page_rows);
        let meta = &written.result.meta;
        assert!(meta.zstd_dict.is_some());
        assert!(meta.fsst.is_none() && meta.dict.is_none());
        let kinds = written.page_kinds();
        assert!(kinds.contains(&(PageEncoding::Plain, PageCodec::ZstdDict)));
        assert!(kinds.iter().all(|&(e, c)| e == PageEncoding::Plain
            && matches!(c, PageCodec::ZstdDict | PageCodec::None)));
        assert_eq!(written.rows(), rows);

        // The pages and their dictionary are smaller than per-page Zstd of the same rows.
        let mut zstd_bytes = 0usize;
        let mut buf = Vec::new();
        for st in (0..rows.len()).step_by(page_rows) {
            let ln = (rows.len() - st).min(page_rows);
            encode_plain_page(st, ln, None, &|i| Some(rows[i].as_slice()), &mut buf);
            zstd_bytes += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        let dict_len = u64::from(meta.zstd_dict.as_ref().unwrap().compressed_len);
        assert!(
            meta.data_len + dict_len < zstd_bytes as u64,
            "{} + {dict_len} vs {zstd_bytes}",
            meta.data_len
        );

        // Pages cannot be read without the column dictionary.
        let entry = written
            .pages()
            .into_iter()
            .find(|p| p.codec() == PageCodec::ZstdDict)
            .unwrap();
        let start = (meta.data_offset + u64::from(entry.rel_offset)) as usize;
        let stored = &written.bytes[start..start + entry.compressed_len as usize];
        let err = PageDecompressor::new(None)
            .unwrap()
            .decompress(
                stored,
                entry.uncompressed_len as usize,
                entry.codec(),
                &mut StripeDecomp::new(),
            )
            .err()
            .unwrap();
        assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);
    }

    #[test]
    fn url_log_pages_train_a_column_dictionary_when_it_beats_per_page_zstd() {
        // About 80-byte request lines: 24 hosts and 1,000 paths of random letters, with a random
        // id per row. Each 4,096-row page (330 KB) pays Zstd for the first copy of most paths.
        let mut state = 0x0001_u64;
        let word = |state: &mut u64, len: usize| -> String {
            (0..len)
                .map(|_| char::from(b'a' + (xorshift(state) % 26) as u8))
                .collect()
        };
        let hosts: Vec<String> = (0..24)
            .map(|_| {
                format!(
                    "{}.{}.example.com",
                    word(&mut state, 6),
                    word(&mut state, 4)
                )
            })
            .collect();
        let paths: Vec<String> = (0..1_000)
            .map(|_| {
                let (a, b, c) = (
                    word(&mut state, 5),
                    word(&mut state, 8),
                    word(&mut state, 6),
                );
                format!("/{a}/{b}/{c}")
            })
            .collect();
        const METHODS: [&str; 4] = ["GET", "GET", "POST", "PUT"];
        const STATUS: [u16; 5] = [200, 200, 200, 304, 404];
        let rows: Vec<String> = (0..16 * PAGE_ROWS)
            .map(|_| {
                let r = xorshift(&mut state);
                format!(
                    "{} https://{}{}?id={:x}&p={} {}",
                    METHODS[(r % 4) as usize],
                    hosts[((r >> 8) % 24) as usize],
                    paths[((r >> 16) % 1_000) as usize],
                    xorshift(&mut state) as u32,
                    (r >> 40) % 50,
                    STATUS[((r >> 50) % 5) as usize],
                )
            })
            .collect();

        let written = write_utf8(&rows, PAGE_ROWS);
        let meta = &written.result.meta;
        assert!(meta.fsst.is_none() && meta.dict.is_none());
        assert!(
            written
                .page_kinds()
                .contains(&(PageEncoding::Plain, PageCodec::ZstdDict))
        );
        assert_eq!(written.rows(), bytes_of(&rows));

        // The pages and their dictionary take under 95% of per-page Zstd of the same rows.
        let mut zstd_bytes = 0usize;
        let mut buf = Vec::new();
        for st in (0..rows.len()).step_by(PAGE_ROWS) {
            encode_plain_page(st, PAGE_ROWS, None, &|i| Some(rows[i].as_bytes()), &mut buf);
            zstd_bytes += compress_page(&buf, PageCodec::Zstd, DEFAULT_ZSTD_LEVEL, None)
                .unwrap()
                .len();
        }
        let dict_len = u64::from(meta.zstd_dict.as_ref().unwrap().compressed_len);
        assert!(
            (meta.data_len + dict_len) * 100 < zstd_bytes as u64 * 95,
            "{} + {dict_len} vs {zstd_bytes}",
            meta.data_len
        );
    }

    #[test]
    fn large_pages_keep_per_page_zstd() {
        // 4,096-row pages of these records give Zstd enough history on their own, so a trained
        // column dictionary does not save enough on held-out pages to be kept.
        let mut state = 0x0bad_5eed_u64;
        let templates: Vec<Vec<u8>> = (0..16)
            .map(|_| {
                (0..12)
                    .flat_map(|_| xorshift(&mut state).to_le_bytes())
                    .collect()
            })
            .collect();
        let rows: Vec<Vec<u8>> = (0..16_384u32)
            .map(|i| {
                let mut row = templates[(xorshift(&mut state) % 16) as usize].clone();
                row.extend_from_slice(&xorshift(&mut state).to_le_bytes());
                row.extend_from_slice(&i.to_le_bytes());
                row
            })
            .collect();
        let written = write_column(&rows, false, PAGE_ROWS);
        assert!(written.result.meta.zstd_dict.is_none());
        assert_eq!(
            written.page_kinds(),
            [(PageEncoding::Plain, PageCodec::Zstd)]
        );
        assert_eq!(written.rows(), rows);
    }
}
