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

use std::sync::Arc;

use goose_io::parquet_decoder::MorselWindow;
use goose_io::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::parse_date32;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;

use crate::common::TestDir;
use crate::common::sample_batch;

#[test]
fn test_native_decoder_plain_dict_or_inset_and_streaming_writer() {
    let dir = TestDir::new("native_dec_stream");

    // 1. StreamingParquetWriter spanning multiple batches & row groups + nullable strings/ints
    let stream_path = dir.join("streamed.parquet");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("city", DataType::Utf8, true),
        Field::new("val", DataType::Float64, true),
    ]);
    let mut writer = StreamingParquetWriter::new(&stream_path, &schema, 300).unwrap();
    for chunk_idx in 0..4 {
        let start = chunk_idx * 150;
        let ids: Vec<ScalarValue> = (0..150).map(|i| ScalarValue::Int32(start + i)).collect();
        let cities: Vec<ScalarValue> = (0..150)
            .map(|i| {
                let g = start + i;
                if g % 9 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else if g % 3 == 0 {
                    ScalarValue::Utf8("CHINA    1".into())
                } else if g % 3 == 1 {
                    ScalarValue::Utf8("CHINA    2".into())
                } else {
                    ScalarValue::Utf8("UNITED KI1".into())
                }
            })
            .collect();
        let vals: Vec<ScalarValue> = (0..150)
            .map(|i| {
                if i % 5 == 0 {
                    ScalarValue::Null(DataType::Float64)
                } else {
                    ScalarValue::Float64((start + i) as f64 * 0.5)
                }
            })
            .collect();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int32, &ids).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &cities).unwrap(),
                Vector::from_scalars(&DataType::Float64, &vals).unwrap(),
            ],
        )
        .unwrap();
        writer.write_batch(&batch).unwrap();
    }
    writer.finish().unwrap();

    let src = ParquetTableSource::open("streamed", vec![stream_path]).unwrap();
    assert_eq!(
        src.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(600)
    );

    // 2. Test OR-chain -> InSet dictionary filter + RuntimeFilter + sparse payload gather + sub-RG
    //    morsels
    let rf =
        RuntimeFilter::from_i64_keys("id", &[3, 4, 9, 299, 301, 450, 598]).with_selectivity(0.02);
    let or_filter = col("city")
        .eq(lit("CHINA    1"))
        .or(col("city").eq(lit("CHINA    2")));
    let (morsels, _) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[or_filter], 128).with_runtime_filters(&[rf]),
        )
        .unwrap();
    let mut got_ids = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, 64).unwrap() {
            let comp = b.compact();
            for r in 0..comp.num_rows {
                if let ScalarValue::Int32(id) = comp.get_row(r)[0] {
                    got_ids.push(id as i64);
                }
            }
        }
    }
    // 3 -> CHINA 1 (kept), 4 -> CHINA 2 (kept), 9 -> null city (excluded),
    // 299 -> UNITED KI1 (excluded), 301 -> CHINA 2 (kept), 450 -> null city (excluded), 598 ->
    // CHINA 2 (kept)
    assert_eq!(got_ids, vec![3, 4, 301, 598]);

    // 3. Test row-group dictionary short-circuit when no dict entry matches predicate
    let impossible = col("city").eq(lit("NONEXISTENT_CITY"));
    let (m2, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[impossible], 200))
        .unwrap();
    let rows2: usize = m2
        .iter()
        .flat_map(|m| src.read_morsel(m, 64).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(rows2, 0);

    // 4. Test PLAIN-encoded multi-page Parquet without dictionary encoding
    let plain_path = dir.join("plain_nopage_dict.parquet");
    // Write PLAIN pages directly using parquet crate SerializedFileWriter
    {
        use parquet::column::writer::ColumnWriter;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let msg = Arc::new(
            parse_message_type("message r { REQUIRED INT32 k; OPTIONAL DOUBLE v; }").unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_data_page_row_count_limit(75)
                .build(),
        );
        let file = std::fs::File::create(&plain_path).unwrap();
        let mut fw = SerializedFileWriter::new(file, msg, props).unwrap();
        let mut rgw = fw.next_row_group().unwrap();
        {
            let mut colw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int32ColumnWriter(w) = colw.untyped() {
                let ks: Vec<i32> = (0..250).collect();
                w.write_batch(&ks, None, None).unwrap();
            }
            colw.close().unwrap();
        }
        {
            let mut colw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::DoubleColumnWriter(w) = colw.untyped() {
                let mut defs = Vec::with_capacity(250);
                let mut vs = Vec::new();
                for i in 0..250 {
                    if i % 4 == 0 {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        vs.push(i as f64 * 2.0);
                    }
                }
                w.write_batch(&vs, Some(&defs), None).unwrap();
            }
            colw.close().unwrap();
        }
        rgw.close().unwrap();
        fw.close().unwrap();
    }
    let plain_src = ParquetTableSource::open("plain", vec![plain_path]).unwrap();
    let plain_filter = col("k").gte(lit(100_i32)).and(col("k").lt(lit(110_i32)));
    let (pm, _) = plain_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[plain_filter],
            90,
        ))
        .unwrap();
    let mut got_kv = Vec::new();
    for m in &pm {
        for b in plain_src.read_morsel(m, 32).unwrap() {
            let comp = b.compact();
            for r in 0..comp.num_rows {
                let row = comp.get_row(r);
                let ScalarValue::Int32(k) = row[0] else {
                    panic!("expected Int32");
                };
                got_kv.push((k as i64, row[1].clone()));
            }
        }
    }
    assert_eq!(got_kv.len(), 10);
    assert!(got_kv[0].1.is_null()); // k=100 -> i%4 == 0 -> null
    assert_eq!(got_kv[1], (101, ScalarValue::Float64(202.0)));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_rle_hybrid_decoder_all_bit_widths_and_mixed_runs() {
    use goose_io::parquet_decoder::test_utils::decode_rle_hybrid_u32;

    // bit_width = 0
    let mut out = Vec::new();
    decode_rle_hybrid_u32(&[], 0, 17, &mut out).unwrap();
    assert_eq!(out, vec![0u32; 17]);

    // Test every bit width 1..=32 across single-group, multi-group, non-multiple-of-8, and
    // mixed RLE+bitpacked
    for bw in 1u8..=32 {
        let mask: u32 = if bw == 32 { u32::MAX } else { (1u32 << bw) - 1 };
        let mut expected = Vec::new();
        let mut stream = Vec::new();

        // Run 1: RLE repeated run (len 11)
        let rep_val = (0xA5A5_5A5A_u32) & mask;
        encode_rle_run(rep_val, 11, bw, &mut stream);
        expected.extend(std::iter::repeat_n(rep_val, 11));

        // Run 2: bit-packed run of 24 values (3 groups)
        let bp1: Vec<u32> = (0..24u32)
            .map(|i| i.wrapping_mul(2654435761).wrapping_add(i) & mask)
            .collect();
        encode_bitpacked_run(&bp1, bw, &mut stream);
        expected.extend_from_slice(&bp1);

        // Run 3: RLE repeated run (len 5)
        let rep2 = (0x1234_5678_u32) & mask;
        encode_rle_run(rep2, 5, bw, &mut stream);
        expected.extend(std::iter::repeat_n(rep2, 5));

        // Run 4: partial final bit-packed run (13 values inside 2 groups)
        let bp2: Vec<u32> = (0..13u32).map(|i| (i * 17 + 3) & mask).collect();
        encode_bitpacked_run(&bp2, bw, &mut stream);
        expected.extend_from_slice(&bp2);

        decode_rle_hybrid_u32(&stream, bw, expected.len(), &mut out).unwrap();
        assert_eq!(out, expected, "mismatch at bit_width={bw}");

        // Also test truncated trailing padding (last unused bits stripped from final group)
        let mut trunc = Vec::new();
        let partial = &bp1[..3];
        encode_bitpacked_run(partial, bw, &mut trunc);
        let min_bytes = 1 + (3 * bw as usize).div_ceil(8);
        trunc.truncate(min_bytes);
        decode_rle_hybrid_u32(&trunc, bw, 3, &mut out).unwrap();
        assert_eq!(out, partial, "truncated-padding mismatch at bit_width={bw}");
    }
}

#[test]
fn test_plain_in_place_filtering_and_sparse_gather_all_types() {
    use goose_ir::BinaryOp;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("plain_inplace");
    let path = dir.join("plain_all.parquet");
    let total = 350usize;

    {
        let msg = Arc::new(
            parse_message_type(
                "message r {
                    REQUIRED INT32 c_i32;
                    REQUIRED INT64 c_i64;
                    REQUIRED FLOAT c_f32;
                    OPTIONAL DOUBLE c_f64;
                    REQUIRED BYTE_ARRAY c_str (UTF8);
                }",
            )
            .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_data_page_row_count_limit(60)
                .build(),
        );
        let file = std::fs::File::create(&path).unwrap();
        let mut fw = SerializedFileWriter::new(file, msg, props).unwrap();
        let mut rgw = fw.next_row_group().unwrap();
        // col 0: i32
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int32ColumnWriter(w) = cw.untyped() {
                let vals: Vec<i32> = (0..total as i32).map(|i| i * 3 - 50).collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        // col 1: i64 (wide values for bloom filter testing)
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(w) = cw.untyped() {
                let vals: Vec<i64> = (0..total as i64).map(|i| i * 100_000).collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        // col 2: f32
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::FloatColumnWriter(w) = cw.untyped() {
                let vals: Vec<f32> = (0..total).map(|i| i as f32 * 0.25).collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        // col 3: optional f64
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::DoubleColumnWriter(w) = cw.untyped() {
                let mut defs = Vec::with_capacity(total);
                let mut vals = Vec::new();
                for i in 0..total {
                    if i % 5 == 0 {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        vals.push(i as f64 * 1.5);
                    }
                }
                w.write_batch(&vals, Some(&defs), None).unwrap();
            }
            cw.close().unwrap();
        }
        // col 4: utf8
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::ByteArrayColumnWriter(w) = cw.untyped() {
                let vals: Vec<ByteArray> = (0..total)
                    .map(|i| ByteArray::from(format!("row_{i:04}").as_str()))
                    .collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        rgw.close().unwrap();
        fw.close().unwrap();
    }

    let pread = PreadFile::open(&path).unwrap();
    let reader = SerializedFileReader::new(pread.clone()).unwrap();
    let rg_meta = reader.metadata().row_group(0);

    // 1. Dense PLAIN filter on i32 with Between + InSet
    let preds_i32 = vec![
        EarlyPredicate::Between {
            low: ScalarValue::Int32(10),
            high: ScalarValue::Int32(250),
        },
        EarlyPredicate::InSet(vec![
            ScalarValue::Int32(10),
            ScalarValue::Int32(100),
            ScalarValue::Int32(190),
            ScalarValue::Int32(250),
        ]),
    ];
    // i * 3 - 50 in {10, 100, 190, 250} => i in {20, 50, 80, 100}
    let (act1, cached1) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        0,
        &DataType::Int32,
        MorselWindow {
            start: 0,
            rows: total,
            active: None,
        },
        &preds_i32,
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(act1, vec![20, 50, 80, 100]);

    // 2. Sparse PLAIN filter on i64 with wide-span Bloom RuntimeFilter (span > 4_194_304)
    let rf_bloom = RuntimeFilter::from_i64_keys("c_i64", &[2_000_000, 10_000_000, 34_000_000]);
    let (act2, cached2) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        1,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: total,
            active: Some(&act1),
        },
        &[EarlyPredicate::Runtime(rf_bloom)],
        true,
    )
    .unwrap()
    .unwrap();
    assert!(act2.contains(&20));
    assert!(act2.contains(&100));

    // 3. Narrow cached1 down to act2 and verify values match
    let v1 = cached1.unwrap().narrow_to(&act2, &DataType::Int32).unwrap();
    let v2 = cached2.unwrap().narrow_to(&act2, &DataType::Int64).unwrap();
    assert_eq!(v1.len(), act2.len());
    assert_eq!(v2.len(), act2.len());
    for (idx, &row) in act2.iter().enumerate() {
        assert_eq!(v1.get_scalar(idx), ScalarValue::Int32(row as i32 * 3 - 50));
        assert_eq!(v2.get_scalar(idx), ScalarValue::Int64(row as i64 * 100_000));
    }

    // 4. Sparse PLAIN filter on f32 with Cmp (keep_values=false verifies discard path)
    let (act3, cached3) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        2,
        &DataType::Float32,
        MorselWindow {
            start: 0,
            rows: total,
            active: Some(&[0, 4, 10, 200, 349]),
        },
        &[EarlyPredicate::Cmp {
            op: BinaryOp::GtEq,
            lit: ScalarValue::Float32(50.0),
        }],
        false,
    )
    .unwrap()
    .unwrap();
    assert_eq!(act3, vec![200, 349]);
    assert!(cached3.is_none());

    // 5. Sparse & dense PLAIN gather on f32 and nullable f64 (spanning multiple pages with skips)
    let sparse_rows = vec![1u32, 5, 250, 349];
    let g_f32 = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        2,
        &DataType::Float32,
        MorselWindow {
            start: 0,
            rows: total,
            active: Some(&sparse_rows),
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(g_f32.get_scalar(0), ScalarValue::Float32(0.25));
    assert_eq!(g_f32.get_scalar(2), ScalarValue::Float32(62.5));
    assert_eq!(g_f32.get_scalar(3), ScalarValue::Float32(349.0 * 0.25));

    let g_f64 = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        3,
        &DataType::Float64,
        MorselWindow {
            start: 0,
            rows: total,
            active: Some(&sparse_rows),
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(g_f64.get_scalar(0), ScalarValue::Float64(1.5));
    assert!(g_f64.get_scalar(1).is_null()); // row 5 % 5 == 0
    assert!(g_f64.get_scalar(2).is_null()); // row 250 % 5 == 0
    assert_eq!(g_f64.get_scalar(3), ScalarValue::Float64(349.0 * 1.5));

    // Dense sub-morsel PLAIN gather
    let dense_i64 = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        1,
        &DataType::Int64,
        MorselWindow {
            start: 55,
            rows: 120,
            active: None,
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(dense_i64.len(), 120);
    for i in 0..120 {
        assert_eq!(
            dense_i64.get_scalar(i),
            ScalarValue::Int64((55 + i) as i64 * 100_000)
        );
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_giant_dict_lazy_sparse_and_mixed_dict_plain_fallback() {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("dict_lazy_mixed");

    // Part A: Large dictionary (2000 distinct i64s, 11-bit RLE_DICTIONARY across multiple
    // pages)
    let giant_path = dir.join("giant_dict.parquet");
    let n_rows = 2000usize;
    {
        let msg = Arc::new(
            parse_message_type(
                "message r { REQUIRED INT64 k1; REQUIRED INT64 k2; REQUIRED INT64 val; }",
            )
            .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(true)
                .set_dictionary_page_size_limit(1024 * 1024)
                .set_data_page_row_count_limit(300)
                .build(),
        );
        let file = std::fs::File::create(&giant_path).unwrap();
        let mut fw = SerializedFileWriter::new(file, msg, props).unwrap();
        let mut rgw = fw.next_row_group().unwrap();
        for col_i in 0..3 {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(w) = cw.untyped() {
                let vals: Vec<i64> = match col_i {
                    0 => (0..n_rows as i64).map(|i| i + 1).collect(),
                    1 => (0..n_rows as i64).map(|i| (i * 7) % 1500 + 10).collect(),
                    _ => (0..n_rows as i64).map(|i| i * 100).collect(),
                };
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        rgw.close().unwrap();
        fw.close().unwrap();
    }

    let pread = PreadFile::open(&giant_path).unwrap();
    let reader = SerializedFileReader::new(pread.clone()).unwrap();
    let rg_meta = reader.metadata().row_group(0);

    // Stage 1 (dense fused RLE-dict filter -> RawFixedDict cached col)
    let rf1 = RuntimeFilter::from_i64_keys(
        "k1",
        &(1..=n_rows as i64)
            .filter(|x| x % 25 == 0)
            .collect::<Vec<_>>(),
    );
    let (act1, cached1) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        0,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: n_rows,
            active: None,
        },
        &[EarlyPredicate::Runtime(rf1)],
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(act1.len(), 80); // 2000 / 25

    // Stage 2 (sparse active_in.len()*2 = 160 < 1500 dict -> lazy active-only raw dict + sparse
    // RLE!)
    let target_k2s: Vec<i64> = [0usize, 10, 25, 50, 79]
        .iter()
        .map(|&idx| (act1[idx] as i64 * 7) % 1500 + 10)
        .collect();
    let rf2 = RuntimeFilter::from_i64_keys("k2", &target_k2s);
    let (act2, cached2) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        1,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: n_rows,
            active: Some(&act1),
        },
        &[EarlyPredicate::Runtime(rf2)],
        true,
    )
    .unwrap()
    .unwrap();

    let expected_act2: Vec<u32> = act1
        .iter()
        .copied()
        .filter(|&r| {
            let k2 = (r as i64 * 7) % 1500 + 10;
            target_k2s.contains(&k2)
        })
        .collect();
    assert!(!expected_act2.is_empty());
    assert_eq!(act2, expected_act2);

    let v1 = cached1.unwrap().narrow_to(&act2, &DataType::Int64).unwrap();
    let v2 = cached2.unwrap().narrow_to(&act2, &DataType::Int64).unwrap();
    let v3 = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        2,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: n_rows,
            active: Some(&act2),
        },
    )
    .unwrap()
    .unwrap();
    for (i, &r) in act2.iter().enumerate() {
        assert_eq!(v1.get_scalar(i), ScalarValue::Int64(r as i64 + 1));
        assert_eq!(
            v2.get_scalar(i),
            ScalarValue::Int64((r as i64 * 7) % 1500 + 10)
        );
        assert_eq!(v3.get_scalar(i), ScalarValue::Int64(r as i64 * 100));
    }

    // Part B: Mixed RLE_DICTIONARY + PLAIN fallback in the same column chunk
    let mixed_path = dir.join("mixed_fallback.parquet");
    let m_rows = 400usize;
    {
        let msg = Arc::new(
            parse_message_type("message r { REQUIRED INT64 num; REQUIRED BYTE_ARRAY tag (UTF8); }")
                .unwrap(),
        );
        // Tiny dictionary page size (128 bytes) forces early pages to be RLE_DICTIONARY and
        // subsequent pages to fall back to PLAIN!
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(true)
                .set_dictionary_page_size_limit(128)
                .set_data_page_row_count_limit(40)
                .build(),
        );
        let file = std::fs::File::create(&mixed_path).unwrap();
        let mut fw = SerializedFileWriter::new(file, msg, props).unwrap();
        let mut rgw = fw.next_row_group().unwrap();
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(w) = cw.untyped() {
                let vals: Vec<i64> = (0..m_rows as i64).collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::ByteArrayColumnWriter(w) = cw.untyped() {
                let vals: Vec<ByteArray> = (0..m_rows)
                    .map(|i| ByteArray::from(format!("tag_{i:04}").as_str()))
                    .collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        rgw.close().unwrap();
        fw.close().unwrap();
    }

    let m_pread = PreadFile::open(&mixed_path).unwrap();
    let m_reader = SerializedFileReader::new(m_pread.clone()).unwrap();
    let m_rg = m_reader.metadata().row_group(0);

    let mixed_group = m_reader.get_row_group(0).unwrap();
    for col_idx in 0..2 {
        let mut pages = mixed_group.get_column_page_reader(col_idx).unwrap();
        let mut dict = false;
        let mut plain = false;
        while let Some(page) = pages.get_next_page().unwrap() {
            if let parquet::column::page::Page::DataPage { encoding, .. } = page {
                dict |= encoding == parquet::basic::Encoding::RLE_DICTIONARY;
                plain |= encoding == parquet::basic::Encoding::PLAIN;
            }
        }
        assert!(
            dict && plain,
            "column {col_idx} must exercise both encodings"
        );
    }

    // Filter spanning both dictionary pages (low rows) and PLAIN fallback pages (high rows)
    let (m_act, m_cached) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &m_pread,
        m_rg,
        0,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: m_rows,
            active: None,
        },
        &[EarlyPredicate::InSet(vec![
            ScalarValue::Int64(5),
            ScalarValue::Int64(10),
            ScalarValue::Int64(200),
            ScalarValue::Int64(399),
        ])],
        true,
    )
    .unwrap()
    .unwrap();
    assert_eq!(m_act, vec![5, 10, 200, 399]);
    let mv = m_cached
        .unwrap()
        .narrow_to(&m_act, &DataType::Int64)
        .unwrap();
    for (i, &r) in m_act.iter().enumerate() {
        assert_eq!(mv.get_scalar(i), ScalarValue::Int64(r as i64));
    }

    // Gather payload spanning both dictionary and PLAIN fallback pages (both i64 and Utf8!)
    let g_num = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &m_pread,
        m_rg,
        0,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: m_rows,
            active: Some(&m_act),
        },
    )
    .unwrap()
    .unwrap();
    let g_tag = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &m_pread,
        m_rg,
        1,
        &DataType::Utf8,
        MorselWindow {
            start: 0,
            rows: m_rows,
            active: Some(&m_act),
        },
    )
    .unwrap()
    .unwrap();
    for (i, &r) in m_act.iter().enumerate() {
        assert_eq!(g_num.get_scalar(i), ScalarValue::Int64(r as i64));
        assert_eq!(
            g_tag.get_scalar(i),
            ScalarValue::Utf8(format!("tag_{r:04}"))
        );
    }

    // Dense gather across mixed dict + PLAIN fallback
    let g_num_all = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &m_pread,
        m_rg,
        0,
        &DataType::Int64,
        MorselWindow {
            start: 0,
            rows: m_rows,
            active: None,
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(g_num_all.len(), m_rows);
    for i in 0..m_rows {
        assert_eq!(g_num_all.get_scalar(i), ScalarValue::Int64(i as i64));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_generality_audit_fixes_types_rf_density_date32_and_sparse_dict() {
    let dir = TestDir::new("generality_fixes");

    // 2. Adversarial sparse keys [0, 33_554_432] must fall back to Bloom (no 4 MiB bitset)
    let sparse_i32 = RuntimeFilter::from_i32_keys("k", &[0, 33_554_432]);
    assert!(!sparse_i32.is_exact());
    assert!(matches!(
        sparse_i32.kind,
        RuntimeFilterKind::Int {
            width: goose_vector::IntFilterWidth::Int32,
            membership: goose_vector::IntMembership::Bloom(_),
            ..
        }
    ));
    let sparse_i64 = RuntimeFilter::from_i64_keys("k", &[0, 33_554_432]);
    assert!(!sparse_i64.is_exact());
    assert!(matches!(
        sparse_i64.kind,
        RuntimeFilterKind::Int {
            width: goose_vector::IntFilterWidth::Int64,
            membership: goose_vector::IntMembership::Bloom(_),
            ..
        }
    ));
    // Small span (<= 65_536) and dense wide span still get exact bitset
    let small_exact = RuntimeFilter::from_i32_keys("k", &[10, 50_000]);
    assert!(small_exact.is_exact());
    // The span of 159,968 fits the density limit of 5,000 × 64.
    let dense_keys: Vec<i64> = (0..5_000).map(|i| i * 32).collect();
    let dense_exact = RuntimeFilter::from_i64_keys("k", &dense_keys);
    assert!(dense_exact.is_exact());

    // 3. Date32 RuntimeFilter prunes Parquet row groups via zone maps
    let d_path = dir.join("date32_rf.parquet");
    let (schema, b93) = sample_batch(0, 200, "1993-05-01", false);
    let (_, b96) = sample_batch(200, 200, "1996-06-15", false);
    write_parquet_file(&d_path, &schema, &[b93, b96], 200).unwrap();
    let src = ParquetTableSource::open("d32", vec![d_path]).unwrap();
    let d96 = parse_date32("1996-06-15").unwrap();
    // Works BOTH with from_date32_keys AND with plain from_i32_keys via schema-aware zone map!
    for rf in [
        RuntimeFilter::from_date32_keys("shipdate", &[d96]),
        RuntimeFilter::from_i32_keys("shipdate", &[d96]),
    ] {
        let (morsels, stats) = src
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(None, &[], 200).with_runtime_filters(&[rf]),
            )
            .unwrap();
        assert_eq!(stats.total_row_groups, 2);
        assert_eq!(
            stats.pruned_row_groups, 1,
            "Date32 RF must prune 1993 row group"
        );
        assert_eq!(morsels.len(), 1);
    }

    // Nominal string width cannot predict a run of wide values. The byte target
    // still splits groups, including when the whole input arrives in one batch.
    let schema = Schema::new(vec![Field::new("wide", DataType::Utf8, true)]);
    let values: Vec<_> = (0..128)
        .map(|i| {
            if i % 3 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("{i:04}_{}", "x".repeat(4096)))
            }
        })
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
    )
    .unwrap();
    let cfg = AdaptiveEncoderConfig {
        compression_override: Some("none".into()),
        target_row_group_bytes: 32 * 1024,
        ..Default::default()
    };
    let path = dir.join("wide.parquet");
    let result = write_adaptive_parquet_file(&path, &schema, &[batch], cfg).unwrap();
    assert_eq!(result.encode_report.columns[0].encoding, "DELTA_BYTE_ARRAY");
    let src = ParquetTableSource::open("wide", vec![path]).unwrap();
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 512))
        .unwrap();
    assert!(stats.total_row_groups > 1);
    let actual: Vec<_> = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 64).unwrap())
        .flat_map(|b| {
            (0..b.num_rows)
                .map(|i| b.column(0).get_scalar(i))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(actual, values);

    let _ = std::fs::remove_dir_all(&dir);
}

fn encode_varint(mut v: u64, dst: &mut Vec<u8>) {
    loop {
        let mut b = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        dst.push(b);
        if v == 0 {
            break;
        }
    }
}

fn encode_bitpacked_run(vals: &[u32], bw: u8, dst: &mut Vec<u8>) {
    let num_groups = vals.len().div_ceil(8);
    encode_varint(((num_groups as u64) << 1) | 1, dst);
    let bw_u = bw as usize;
    let total_bits = num_groups * 8 * bw_u;
    let total_bytes = total_bits / 8;
    let start = dst.len();
    dst.resize(start + total_bytes, 0);
    for (i, &val) in vals.iter().enumerate() {
        let mut v = val as u64;
        let bit_off = i * bw_u;
        for b in 0..bw_u {
            if (v & 1) != 0 {
                let pos = bit_off + b;
                dst[start + (pos >> 3)] |= 1u8 << (pos & 7);
            }
            v >>= 1;
        }
    }
}

fn encode_rle_run(val: u32, run_len: usize, bw: u8, dst: &mut Vec<u8>) {
    encode_varint((run_len as u64) << 1, dst);
    let byte_width = (bw as usize).div_ceil(8);
    for i in 0..byte_width {
        dst.push(((val >> (8 * i)) & 0xFF) as u8);
    }
}

#[test]
fn parquet_converted_scalars_agree_across_plain_dictionary_and_fallback_pages() {
    use parquet::basic::Compression;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::FixedLenByteArray;
    use parquet::data_type::Int96;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("parquet_converted_scalars");
    let scalar_fields = "
           REQUIRED INT64 ms (TIMESTAMP_MILLIS);
           REQUIRED INT64 ns (TIMESTAMP(NANOS,false));
           REQUIRED INT96 legacy;
           REQUIRED INT32 time_ms (TIME(MILLIS,false));
           REQUIRED INT64 time_us (TIME(MICROS,false));
           REQUIRED INT64 time_ns (TIME(NANOS,false));
           REQUIRED FIXED_LEN_BYTE_ARRAY(16) uuid (UUID);
           REQUIRED FIXED_LEN_BYTE_ARRAY(2) half (FLOAT16);";
    let ty = [
        DataType::TimestampMicros,
        DataType::TimestampMicros,
        DataType::TimestampMicros,
        DataType::Int64,
        DataType::Int64,
        DataType::Int64,
        DataType::Utf8,
        DataType::Float32,
    ];
    let mut before = Int96::new();
    before.set_data(1_999, 0, 2_440_587);
    let mut future = Int96::new();
    future.set_data(3_000, 0, 2_600_000);
    let uuid = [
        FixedLenByteArray::from((0..16).collect::<Vec<u8>>()),
        FixedLenByteArray::from(vec![255; 16]),
    ];
    for (case, compression, dictionary) in [
        ("plain", Compression::UNCOMPRESSED, false),
        ("dictionary", Compression::UNCOMPRESSED, true),
        ("gzip", Compression::GZIP(Default::default()), false),
        ("lz4", Compression::LZ4_RAW, false),
        ("brotli", Compression::BROTLI(Default::default()), false),
        ("mixed_nested", Compression::UNCOMPRESSED, false),
    ] {
        let nested = case == "mixed_nested";
        let extra_fields = if nested {
            "REQUIRED GROUP nested { REQUIRED INT32 tag; }"
        } else {
            ""
        };
        let schema = Arc::new(
            parse_message_type(&format!(
                "message root {{ {scalar_fields} {extra_fields} }}"
            ))
            .unwrap(),
        );
        let path = dir.join(format!("{case}.parquet"));
        let properties = Arc::new(
            WriterProperties::builder()
                .set_compression(compression)
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        let mut file = SerializedFileWriter::new(
            std::fs::File::create(&path).unwrap(),
            Arc::clone(&schema),
            properties,
        )
        .unwrap();
        let mut rg = file.next_row_group().unwrap();
        for index in 0..ty.len() + usize::from(nested) {
            let mut col = rg.next_column().unwrap().unwrap();
            match col.untyped() {
                ColumnWriter::Int64ColumnWriter(writer) => {
                    let values = match index {
                        0 => [-1, 2],
                        1 => [-1, 1_999],
                        4 => [7_005, 8_006],
                        5 => [7_005_999, 8_006_001],
                        _ => unreachable!(),
                    };
                    writer.write_batch(&values, None, None).unwrap();
                }
                ColumnWriter::Int32ColumnWriter(writer) => {
                    writer.write_batch(&[7, 8], None, None).unwrap();
                }
                ColumnWriter::Int96ColumnWriter(writer) => {
                    writer.write_batch(&[before, future], None, None).unwrap();
                }
                ColumnWriter::FixedLenByteArrayColumnWriter(writer) => {
                    let halves = [
                        FixedLenByteArray::from(0x0001_u16.to_le_bytes().to_vec()),
                        FixedLenByteArray::from(0x8000_u16.to_le_bytes().to_vec()),
                    ];
                    writer
                        .write_batch(if index == 6 { &uuid } else { &halves }, None, None)
                        .unwrap();
                }
                _ => unreachable!(),
            }
            col.close().unwrap();
        }
        rg.close().unwrap();
        file.close().unwrap();

        let source = ParquetTableSource::open(case, vec![path.clone()]).unwrap();
        assert_eq!(
            source.schema().fields[..ty.len()]
                .iter()
                .map(|f| f.data_type.clone())
                .collect::<Vec<_>>(),
            ty
        );
        if nested {
            assert_eq!(source.schema().field(ty.len()).data_type, DataType::Variant);
        }
        let collect = |filters: &[goose_ir::Expr]| {
            let (morsels, _) = source
                .plan_morsels(goose_vector::ScanPlanRequest::new(None, filters, 16))
                .unwrap();
            morsels
                .iter()
                .flat_map(|m| source.read_morsel(m, 16).unwrap())
                .flat_map(|batch| {
                    let batch = batch.compact();
                    (0..batch.num_rows).map(move |row| batch.get_row(row))
                })
                .collect::<Vec<_>>()
        };
        let rows = collect(&[]);
        let expected = [
            vec![
                ScalarValue::TimestampMicros(-1_000),
                ScalarValue::TimestampMicros(-1),
                ScalarValue::TimestampMicros(-86_399_999_999),
                ScalarValue::Int64(7_000),
                ScalarValue::Int64(7_005),
                ScalarValue::Int64(7_005),
                ScalarValue::Utf8("00010203-0405-0607-0809-0a0b0c0d0e0f".into()),
                ScalarValue::Float32(2.0_f32.powi(-24)),
            ],
            vec![
                ScalarValue::TimestampMicros(2_000),
                ScalarValue::TimestampMicros(1),
                ScalarValue::TimestampMicros((2_600_000 - 2_440_588) * 86_400_000_000 + 3),
                ScalarValue::Int64(8_000),
                ScalarValue::Int64(8_006),
                ScalarValue::Int64(8_006),
                ScalarValue::Utf8("ffffffff-ffff-ffff-ffff-ffffffffffff".into()),
                ScalarValue::Float32(-0.0),
            ],
        ];
        assert_eq!(
            rows.iter().map(|row| &row[..ty.len()]).collect::<Vec<_>>(),
            expected.iter().map(Vec::as_slice).collect::<Vec<_>>(),
            "{case}"
        );
        let ScalarValue::Float32(zero) = rows[1][7] else {
            panic!("expected f32")
        };
        assert!(zero.is_sign_negative());
        assert_eq!(
            collect(&[col("ms").eq(lit(ScalarValue::TimestampMicros(2_000)))])
                .iter()
                .map(|row| &row[..ty.len()])
                .collect::<Vec<_>>(),
            [expected[1].as_slice()]
        );

        let file = SerializedFileReader::new(PreadFile::open(&path).unwrap()).unwrap();
        let rg = file.metadata().row_group(0);
        let stats = goose_io::test_utils::parquet_reader::extract_rg_stats(rg, source.schema());
        assert_eq!(
            stats[0].as_ref().unwrap().min,
            Some(ScalarValue::TimestampMicros(-1_000))
        );
        let int96_stats = stats[2].as_ref().unwrap();
        assert_eq!(int96_stats.min, None);
        assert_eq!(int96_stats.max, None);
        assert_eq!(stats[6].as_ref().unwrap().max, Some(expected[1][6].clone()));
    }
}

#[test]
fn parquet_unsupported_types_are_rejected_only_when_referenced() {
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("parquet_lazy_types");
    let path = dir.join("types.parquet");
    let schema = Arc::new(
        parse_message_type(
            "message root {
           REQUIRED INT32 good;
           REQUIRED BYTE_ARRAY bad (BSON);
           OPTIONAL INT32 mystery (UNKNOWN);
           REQUIRED INT64 overflow_ts (TIMESTAMP_MILLIS);
         }",
        )
        .unwrap(),
    );
    let mut file = SerializedFileWriter::new(
        std::fs::File::create(&path).unwrap(),
        schema,
        Arc::new(WriterProperties::builder().build()),
    )
    .unwrap();
    let mut rg = file.next_row_group().unwrap();
    for index in 0..4 {
        let mut col = rg.next_column().unwrap().unwrap();
        match col.untyped() {
            ColumnWriter::Int32ColumnWriter(writer) if index == 0 => {
                writer.write_batch(&[42], None, None).unwrap();
            }
            ColumnWriter::ByteArrayColumnWriter(writer) => {
                writer
                    .write_batch(&[ByteArray::from(vec![0, 1])], None, None)
                    .unwrap();
            }
            ColumnWriter::Int32ColumnWriter(writer) => {
                writer.write_batch(&[], Some(&[0]), None).unwrap();
            }
            ColumnWriter::Int64ColumnWriter(writer) => {
                writer.write_batch(&[i64::MAX], None, None).unwrap();
            }
            _ => unreachable!(),
        }
        col.close().unwrap();
    }
    rg.close().unwrap();
    file.close().unwrap();

    let source = ParquetTableSource::open("lazy", vec![path]).unwrap();
    assert_eq!(source.schema().field(1).data_type, DataType::Null);
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0, 2]), &[], 32))
        .unwrap();
    let result = source.read_morsel(&morsels[0], 32).unwrap();
    assert_eq!(
        result[0].get_row(0),
        vec![ScalarValue::Int32(42), ScalarValue::Null(DataType::Null)]
    );
    let (empty, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], 32))
        .unwrap();
    assert_eq!(source.read_morsel(&empty[0], 32).unwrap()[0].num_rows, 1);
    for projection in [None, Some(&[1][..])] {
        let err = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(projection, &[], 32))
            .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
        assert!(err.message.contains("Bson"));
    }
    let filter = goose_ir::Expr::IsNull(Box::new(col("bad")));
    assert!(
        source
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[0]),
                &[filter],
                32
            ))
            .is_err()
    );
    let (overflow, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[3]), &[], 32))
        .unwrap();
    let err = source.read_morsel(&overflow[0], 32).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn sparse_byte_dictionary_gathers_utf8_binary_and_nulls_and_checks_unused_entries() {
    use goose_io::parquet_decoder::test_utils::gather_payload_column;
    use parquet::basic::Compression;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let dir = TestDir::new("sparse-byte-payload");
    let value = |i: usize| match i % 8 {
        0 => String::new(),
        1 => "same".to_owned(),
        _ => format!("城市 🐟 {i:04} {}", "x".repeat(120)),
    };
    for (codec, name) in [
        (Compression::UNCOMPRESSED, "plain"),
        (Compression::ZSTD(Default::default()), "zstd"),
    ] {
        let path = dir.join(format!("{name}.parquet"));
        let schema=Arc::new(parse_message_type("message r { OPTIONAL BYTE_ARRAY text (UTF8); OPTIONAL BYTE_ARRAY raw; OPTIONAL BYTE_ARRAY bad (UTF8); }").unwrap());
        let props = WriterProperties::builder()
            .set_compression(codec)
            .set_dictionary_enabled(true)
            .set_data_page_row_count_limit(64)
            .set_write_batch_size(64)
            .build();
        let mut file = SerializedFileWriter::new(
            std::fs::File::create(&path).unwrap(),
            schema,
            Arc::new(props),
        )
        .unwrap();
        let mut rg = file.next_row_group().unwrap();
        let levels = (0..1024)
            .map(|r| i16::from(r % 19 != 0))
            .collect::<Vec<_>>();
        for col in 0..3 {
            let mut column = rg.next_column().unwrap().unwrap();
            let ColumnWriter::ByteArrayColumnWriter(writer) = column.untyped() else {
                unreachable!()
            };
            let values = (0..1024)
                .filter(|&r| levels[r] != 0)
                .map(|r| {
                    let mut bytes = value(r).into_bytes();
                    if col == 1 {
                        bytes.push(255);
                    }
                    if col == 2 && r == 42 {
                        bytes = vec![255];
                    }
                    ByteArray::from(bytes)
                })
                .collect::<Vec<_>>();
            writer.write_batch(&values, Some(&levels), None).unwrap();
            column.close().unwrap();
        }
        rg.close().unwrap();
        file.close().unwrap();
        let source = PreadFile::open(&path).unwrap();
        let file = SerializedFileReader::new(source.clone()).unwrap();
        let rg = file.metadata().row_group(0);
        let selected = [0, 1, 8, 9, 19, 27, 63, 64, 72, 575, 1022];
        let gather = |i, dt: &DataType| {
            gather_payload_column(
                &source,
                rg,
                i,
                dt,
                MorselWindow {
                    start: 0,
                    rows: 1024,
                    active: Some(&selected),
                },
            )
        };
        for (col, dt) in [(0, DataType::Utf8), (1, DataType::Binary)] {
            let vector = gather(col, &dt).unwrap().unwrap();
            for (idx, &r) in selected.iter().enumerate() {
                let expected = if levels[r as usize] == 0 {
                    ScalarValue::Null(dt.clone())
                } else if col == 0 {
                    ScalarValue::Utf8(value(r as usize))
                } else {
                    let mut bytes = value(r as usize).into_bytes();
                    bytes.push(255);
                    ScalarValue::Binary(bytes)
                };
                assert_eq!(vector.get_scalar(idx), expected);
            }
        }
        assert!(
            gather(2, &DataType::Utf8).is_err(),
            "an unselected invalid UTF-8 entry in {name} should fail"
        );
    }
}
