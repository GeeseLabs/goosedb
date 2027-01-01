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

use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_io::*;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

use crate::common::TestDir;
use crate::common::sample_batch;

#[test]
fn test_parquet_round_trip_sub_rg_morsels_and_pruning() {
    let dir = TestDir::new("parquet");
    let file_path = dir.join("test.parquet");
    let (schema, b1) = sample_batch(0, 500, "1993-05-01", true);
    let (_, b2) = sample_batch(500, 500, "1994-06-15", true);
    write_parquet_file(&file_path, &schema, &[b1, b2], 500).unwrap();

    let src = ParquetTableSource::open("test", vec![file_path]).unwrap();
    assert_eq!(src.schema().len(), 5);

    // Sub-RG morsels (250 rows each) with column projection [0, 2]
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0, 2]), &[], 250))
        .unwrap();
    assert_eq!(stats.total_row_groups, 2);
    assert_eq!(stats.pruned_row_groups, 0);
    assert_eq!(morsels.len(), 4);

    let mut total_rows = 0;
    for m in &morsels {
        let batches = src.read_morsel(m, 100).unwrap();
        for b in batches {
            assert_eq!(b.schema.len(), 2);
            total_rows += b.active_rows();
        }
    }
    assert_eq!(total_rows, 1000);

    // Filter id >= 600 must prune the first row group (0..499)!
    let (pruned_morsels, pruned_stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[col("id").gte(lit(600_i64))],
            250,
        ))
        .unwrap();
    assert_eq!(pruned_stats.total_row_groups, 2);
    assert_eq!(pruned_stats.pruned_row_groups, 1);
    assert_eq!(pruned_morsels.len(), 2);

    // Zero-column projection (COUNT(*))
    let (cnt_morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], 500))
        .unwrap();
    let cnt_rows: usize = cnt_morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 128).unwrap())
        .map(|b| b.active_rows())
        .sum();
    assert_eq!(cnt_rows, 1000);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn exact_parquet_predicates_filter_unprojected_nullable_values() {
    let dir = TestDir::new("exact_nullable");
    for high in [
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::UInt32(u32::MAX),
        ScalarValue::Int8(i8::MIN),
        ScalarValue::UInt8(u8::MAX),
        ScalarValue::Int16(i16::MIN),
        ScalarValue::UInt16(u16::MAX),
        ScalarValue::Binary(vec![0, 255]),
    ] {
        let dt = high.data_type();
        let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
        let low = match &dt {
            DataType::Binary => ScalarValue::Binary(vec![0]),
            _ => ScalarValue::from_integer(0, &dt).unwrap(),
        };
        let values = [
            low,
            high.clone(),
            ScalarValue::Null(dt.clone()),
            high.clone(),
        ];
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&dt, &values).unwrap()],
        )
        .unwrap();
        let path = dir.join("values.parquet");
        write_parquet_file(&path, &schema, &[batch], 4).unwrap();
        let table = ParquetTableSource::open("t", vec![path]).unwrap();
        for (filter, expected) in [
            (col("k").eq(lit(high)), 2),
            (Expr::IsNull(Box::new(col("k"))), 1),
            (Expr::IsNotNull(Box::new(col("k"))), 3),
        ] {
            assert!(table.supports_exact_filter(&filter), "{dt}");
            let (morsels, _) = table
                .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[filter], 2))
                .unwrap();
            let count: usize = morsels
                .iter()
                .flat_map(|m| table.read_morsel(m, 2).unwrap())
                .map(|b| {
                    assert!(b.columns.is_empty());
                    b.active_rows()
                })
                .sum();
            assert_eq!(count, expected, "{dt}");
        }
    }
}

#[test]
fn unprojected_decimal_and_timestamp_exact_filters_match_physical_integer_pages() {
    use parquet::basic::Type as Physical;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    let dir = TestDir::new("decimal_rf");
    let path = dir.join("values.parquet");
    let types = [
        DataType::Int32,
        DataType::Decimal(7, 2),
        DataType::Decimal(16, 3),
        DataType::TimestampMicros,
    ];
    let names = ["id", "small", "large", "time"];
    let schema = Schema::new(
        names
            .iter()
            .zip(&types)
            .map(|(name, ty)| Field::new(*name, ty.clone(), true))
            .collect(),
    );
    let value = |ty: &DataType, x: i32| match ty {
        DataType::Int32 => ScalarValue::Int32(x),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(x.into(), *p, *s),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(x.into()),
        _ => unreachable!(),
    };
    let columns = types
        .iter()
        .enumerate()
        .map(|(j, ty)| {
            let vals = (0..200)
                .map(|i| {
                    if j == 0 {
                        value(ty, i)
                    } else if i % 11 == 0 {
                        ScalarValue::Null(ty.clone())
                    } else {
                        value(ty, i % 13 - 7)
                    }
                })
                .collect::<Vec<_>>();
            Vector::from_scalars(ty, &vals).unwrap()
        })
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    write_parquet_file(&path, &schema, &[batch], 100).unwrap();
    let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
    assert_eq!(
        reader.metadata().row_group(0).column(1).column_type(),
        Physical::INT32
    );
    assert_eq!(
        reader.metadata().row_group(0).column(2).column_type(),
        Physical::INT64
    );
    let table = ParquetTableSource::open("values", vec![path]).unwrap();
    let expected = (0..200)
        .filter(|i| i % 11 != 0 && [-5, 2].contains(&(i % 13 - 7)))
        .map(ScalarValue::Int32)
        .collect::<Vec<_>>();
    for (name, ty) in names.iter().zip(&types).skip(1) {
        let keys = Vector::from_scalars(
            ty,
            &[value(ty, -5), value(ty, 2), ScalarValue::Null(ty.clone())],
        )
        .unwrap()
        .to_flat();
        let rf = RuntimeFilter::from_key_vectors(name, ty, &[keys]).unwrap();
        assert!(table.supports_exact_runtime_filter(&rf));
        let zone = rf.to_zone_map_expr();
        let goose_ir::Expr::Between { low, high, .. } = &zone else {
            panic!("expected typed bounds")
        };
        assert_eq!(
            (low.as_ref(), high.as_ref()),
            (&lit(value(ty, -5)), &lit(value(ty, 2)))
        );
        let (morsels, _) = table
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 43).with_runtime_filters(&[rf]),
            )
            .unwrap();
        let mut result = vec![];
        for m in &morsels {
            for b in table.read_morsel(m, 13).unwrap() {
                let b = b.compact();
                for r in 0..b.num_rows {
                    result.push(b.column(0).get_scalar(r));
                }
            }
        }
        assert_eq!(result, expected, "{name}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn test_runtime_filters_and_late_materialization() {
    let dir = TestDir::new("late_mat");
    let file_path = dir.join("late_mat.parquet");
    let (schema, b1) = sample_batch(0, 500, "1993-05-01", true);
    let (_, b2) = sample_batch(500, 500, "1996-06-15", true);
    write_parquet_file(&file_path, &schema, &[b1, b2], 500).unwrap();

    let src = ParquetTableSource::open("lm", vec![file_path]).unwrap();
    assert_eq!(
        src.estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(1000)
    );

    // Exact bitset runtime filter matching only a few IDs inside RG 1 (skipping chunks &
    // payload columns)
    let rf = RuntimeFilter::from_i64_keys("id", &[502, 750, 999]);
    let (morsels, stats) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(
                Some(&[0, 1, 2, 3]),
                &[col("id").gte(lit(501_i64))],
                500,
            )
            .with_runtime_filters(&[rf]),
        )
        .unwrap();
    assert_eq!(stats.pruned_row_groups, 1);
    assert_eq!(morsels.len(), 1);

    // batch_size=64 forces multiple 64-row chunks where several chunks are completely empty
    // (skipping payload!)
    let batches = src.read_morsel(&morsels[0], 64).unwrap();
    let mut matched_ids = Vec::new();
    for b in batches {
        let compacted = b.compact();
        for r in 0..compacted.num_rows {
            matched_ids.push(compacted.get_row(r)[0].clone());
        }
    }
    assert_eq!(
        matched_ids,
        vec![
            ScalarValue::Int64(502),
            ScalarValue::Int64(750),
            ScalarValue::Int64(999),
        ]
    );

    // Wide span (>262_144) triggers BloomFilter fallback cleanly
    let rf_bloom = RuntimeFilter::from_i64_keys("id", &[10, 500_000, 1_000_000]);
    let v_test = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(10),
            ScalarValue::Int64(42),
            ScalarValue::Int64(500_000),
        ],
    )
    .unwrap();
    let sel = rf_bloom.eval_on_vector(&v_test, None);
    assert!(sel.is_selected(0));
    assert!(sel.is_selected(2));

    // String runtime filter
    let rf_str = RuntimeFilter::from_str_keys("flag", ["A"].into_iter());
    let s_vec = Vector::from_scalars(
        &DataType::Utf8,
        &[ScalarValue::Utf8("A".into()), ScalarValue::Utf8("Z".into())],
    )
    .unwrap();
    let s_sel = rf_str.eval_on_vector(&s_vec, None);
    assert!(s_sel.is_selected(0));
    assert!(!s_sel.is_selected(1));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_adaptive_encoder_decisions_and_roundtrip_all_profiles() {
    let dir = TestDir::new("adaptive_enc");
    let n = 4_000usize;
    let schema = Schema::new(vec![
        Field::new("pk_id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("rep_note", DataType::Utf8, true),
        Field::new("rand_hash", DataType::Int64, false),
        Field::new("metric", DataType::Float64, false),
        Field::new("flag", DataType::Boolean, false),
    ]);

    // Deterministic hash_u64 PRNG for genuinely incompressible 64-bit integers
    let mut state: u64 = 0x1234_5678_9ABC_DEF0;
    let mut next_u64 = || -> u64 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    let regions = ["AMERICA", "ASIA", "EUROPE", "AFRICA", "MIDDLE EAST"];
    let pk_ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let region_vals: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(regions[i % regions.len()].to_string()))
        .collect();
    let rep_notes: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 10 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!(
                    "standard_fulfillment_warehouse_region_payload_segment_{:02}_repeated_text_aaaaabbbbbccccc",
                    i % 8
                ))
            }
        })
        .collect();
    let rand_hashes: Vec<ScalarValue> = (0..n)
        .map(|_| ScalarValue::Int64(next_u64() as i64))
        .collect();
    let metrics: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Float64((i as f64) * 1.37 + 0.125))
        .collect();
    let flags: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Boolean(i % 3 == 0)).collect();

    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &pk_ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &region_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &rep_notes).unwrap(),
            Vector::from_scalars(&DataType::Int64, &rand_hashes).unwrap(),
            Vector::from_scalars(&DataType::Float64, &metrics).unwrap(),
            Vector::from_scalars(&DataType::Boolean, &flags).unwrap(),
        ],
    )
    .unwrap();

    let mut sizes = std::collections::HashMap::new();
    for profile in [
        EncoderProfile::FastQuery,
        EncoderProfile::Balanced,
        EncoderProfile::CompactArchive,
    ] {
        let path = dir.join(format!("adaptive_{}.parquet", profile.as_str()));
        let cfg = AdaptiveEncoderConfig::with_profile(profile);
        let summary =
            write_adaptive_parquet_file(&path, &schema, std::slice::from_ref(&batch), cfg).unwrap();
        assert_eq!(summary.rows_written, n as u64);
        assert!(summary.bytes_written > 0);
        sizes.insert(profile.as_str(), summary.bytes_written);

        let rep = &summary.encode_report;
        // Verify report round-trips through serde_json
        let json = serde_json::to_string(rep).unwrap();
        let rep2: ParquetEncodeReport = serde_json::from_str(&json).unwrap();
        assert_eq!(rep2.chosen_row_group_rows, rep.chosen_row_group_rows);
        assert_eq!(rep.chosen_row_group_rows % 4_096, 0);

        let dec = |name: &str| -> &ColumnEncodeDecision {
            rep.columns.iter().find(|c| c.column == name).unwrap()
        };

        let (codec, stats) = if profile == EncoderProfile::FastQuery {
            ("SNAPPY", "CHUNK")
        } else {
            ("ZSTD(3)", "PAGE")
        };
        for name in ["region", "rep_note"] {
            assert!(dec(name).dictionary_enabled);
            assert_eq!(dec(name).encoding, "RLE_DICTIONARY");
            assert_eq!(dec(name).compression, codec);
            assert_eq!(dec(name).statistics, stats);
        }
        for name in ["pk_id", "rand_hash", "metric"] {
            assert!(!dec(name).dictionary_enabled);
            assert_eq!(dec(name).statistics, stats);
        }
        assert_eq!(dec("rand_hash").compression, "UNCOMPRESSED");
        assert_eq!(dec("pk_id").encoding, "DELTA_BINARY_PACKED");
        assert_eq!(
            dec("metric").encoding,
            if profile == EncoderProfile::FastQuery {
                "PLAIN"
            } else {
                "BYTE_STREAM_SPLIT"
            }
        );

        // Boolean: dictionary disabled
        assert!(!dec("flag").dictionary_enabled);

        // Round-trip read via ParquetTableSource (full + filtered)
        let src = ParquetTableSource::open("rt", vec![path]).unwrap();
        assert_eq!(
            src.estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            Some(n as u64)
        );
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        let mut read_rows = 0usize;
        for m in &morsels {
            for b in src.read_morsel(m, 512).unwrap() {
                let c = b.compact();
                for r in 0..c.num_rows {
                    let global = read_rows + r;
                    assert_eq!(c.column(0).get_scalar(r), pk_ids[global]);
                    assert_eq!(c.column(1).get_scalar(r), region_vals[global]);
                    assert_eq!(c.column(2).get_scalar(r), rep_notes[global]);
                    assert_eq!(c.column(3).get_scalar(r), rand_hashes[global]);
                    assert_eq!(c.column(4).get_scalar(r), metrics[global]);
                    assert_eq!(c.column(5).get_scalar(r), flags[global]);
                }
                read_rows += c.num_rows;
            }
        }
        assert_eq!(read_rows, n);

        // Filtered query on ZSTD/SNAPPY/CompactArchive output
        let filter = col("region")
            .eq(lit("ASIA"))
            .and(col("pk_id").lt(lit(100_i64)));
        let (fm, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[0, 1]),
                &[filter],
                512,
            ))
            .unwrap();
        let filtered_cnt: usize = fm
            .iter()
            .flat_map(|m| src.read_morsel(m, 128).unwrap())
            .map(|b| b.active_rows())
            .sum();
        assert_eq!(filtered_cnt, 20); // 1, 6, 11, ..., 96 -> 20 rows
    }

    // CompactArchive should be smaller than FastQuery on this mixed workload
    assert!(sizes["compact_archive"] <= sizes["fast_query"]);

    // 0-row AdaptiveParquetWriter must write a valid empty Parquet file with schema
    let empty_path = dir.join("empty.parquet");
    let empty_summary =
        AdaptiveParquetWriter::new(&empty_path, &schema, AdaptiveEncoderConfig::default())
            .unwrap()
            .finish()
            .unwrap();
    assert_eq!(empty_summary.rows_written, 0);
    let empty_src = ParquetTableSource::open("empty", vec![empty_path]).unwrap();
    assert_eq!(empty_src.schema().len(), schema.len());
    assert_eq!(
        empty_src
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(0)
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_zstd_native_fast_page_scanner_filter_and_gather() {
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;

    let dir = TestDir::new("zstd_native_scanner");
    let path = dir.join("zstd_native.parquet");
    let n = 1_500usize;
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
    ]);
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let cities: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 10 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("CITY_{}", i % 4))
            }
        })
        .collect();
    let scores: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64(i as f64 * 2.5)
            }
        })
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &cities).unwrap(),
            Vector::from_scalars(&DataType::Float64, &scores).unwrap(),
        ],
    )
    .unwrap();

    let mut cfg = AdaptiveEncoderConfig::with_profile(EncoderProfile::Balanced);
    cfg.compression_override = Some("ZSTD(3)".to_string());
    write_adaptive_parquet_file(&path, &schema, &[batch], cfg).unwrap();

    let pread = PreadFile::open(&path).unwrap();
    let reader = SerializedFileReader::new(pread.clone()).unwrap();
    let rg_meta = reader.metadata().row_group(0);

    // Verify native FastPageScanner handles ZSTD(3) directly (returns Some, not fallback None!)
    let (act1, cached1) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        1,
        &DataType::Utf8,
        goose_io::parquet_decoder::MorselWindow {
            start: 0,
            rows: n,
            active: None,
        },
        &[EarlyPredicate::InSet(vec![ScalarValue::Utf8(
            "CITY_1".into(),
        )])],
        true,
    )
    .unwrap()
    .expect("ZSTD dictionary column must use native FastPageScanner");
    assert!(!act1.is_empty());

    let (act2, cached2) = goose_io::parquet_decoder::test_utils::filter_column_morsel(
        &pread,
        rg_meta,
        0,
        &DataType::Int64,
        goose_io::parquet_decoder::MorselWindow {
            start: 0,
            rows: n,
            active: Some(&act1),
        },
        &[EarlyPredicate::Between {
            low: ScalarValue::Int64(200),
            high: ScalarValue::Int64(250),
        }],
        true,
    )
    .unwrap()
    .expect("ZSTD PLAIN column must use native FastPageScanner");

    let v_city = cached1.unwrap().narrow_to(&act2, &DataType::Utf8).unwrap();
    let v_id = cached2.unwrap().narrow_to(&act2, &DataType::Int64).unwrap();
    let v_score = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        2,
        &DataType::Float64,
        goose_io::parquet_decoder::MorselWindow {
            start: 0,
            rows: n,
            active: Some(&act2),
        },
    )
    .unwrap()
    .expect("ZSTD payload gather must use native FastPageScanner");

    let expected_rows: Vec<usize> = (200..=250).filter(|&i| i % 10 != 0 && i % 4 == 1).collect();
    assert_eq!(act2.len(), expected_rows.len());
    for (idx, &r) in expected_rows.iter().enumerate() {
        assert_eq!(v_id.get_scalar(idx), ScalarValue::Int64(r as i64));
        assert_eq!(v_city.get_scalar(idx), ScalarValue::Utf8("CITY_1".into()));
        assert_eq!(v_score.get_scalar(idx), scores[r]);
    }

    // Also test deferred ZSTD dictionary gather (city is dict-encoded, gathered directly as
    // payload!)
    let g_city = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &pread,
        rg_meta,
        1,
        &DataType::Utf8,
        goose_io::parquet_decoder::MorselWindow {
            start: 500,
            rows: 500,
            active: Some(&[1u32, 11, 250, 499]),
        },
    )
    .unwrap()
    .expect("ZSTD deferred dict payload gather must use native FastPageScanner");
    for (idx, &local_r) in [1usize, 11, 250, 499].iter().enumerate() {
        assert_eq!(g_city.get_scalar(idx), cities[500 + local_r]);
    }

    // Also test multi-page ZSTD with skipped leading pages + deferred dictionary
    let mp_path = dir.join("zstd_multipage.parquet");
    {
        use parquet::basic::Compression;
        use parquet::basic::ZstdLevel;
        use parquet::column::writer::ColumnWriter;
        use parquet::data_type::ByteArray;
        use parquet::file::properties::WriterProperties;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let msg =
            Arc::new(parse_message_type("message r { REQUIRED BYTE_ARRAY tag (UTF8); }").unwrap());
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
                .set_dictionary_enabled(true)
                .set_data_page_row_count_limit(100)
                .build(),
        );
        let file = std::fs::File::create(&mp_path).unwrap();
        let mut fw = SerializedFileWriter::new(file, msg, props).unwrap();
        let mut rgw = fw.next_row_group().unwrap();
        {
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::ByteArrayColumnWriter(w) = cw.untyped() {
                let vals: Vec<ByteArray> = (0..500)
                    .map(|i| ByteArray::from(format!("TAG_{}", i % 5).as_str()))
                    .collect();
                w.write_batch(&vals, None, None).unwrap();
            }
            cw.close().unwrap();
        }
        rgw.close().unwrap();
        fw.close().unwrap();
    }
    let mp_pread = PreadFile::open(&mp_path).unwrap();
    let mp_reader = SerializedFileReader::new(mp_pread.clone()).unwrap();
    let mp_rg = mp_reader.metadata().row_group(0);
    // Morsel starts at row 350 -> skips pages 0..3 without decompressing, then triggers
    // deferred dict!
    let g_mp = goose_io::parquet_decoder::test_utils::gather_payload_column(
        &mp_pread,
        mp_rg,
        0,
        &DataType::Utf8,
        goose_io::parquet_decoder::MorselWindow {
            start: 350,
            rows: 150,
            active: Some(&[0u32, 17, 149]),
        },
    )
    .unwrap()
    .expect("Multi-page skipped ZSTD deferred dict must use native FastPageScanner");
    assert_eq!(g_mp.get_scalar(0), ScalarValue::Utf8("TAG_0".into()));
    assert_eq!(g_mp.get_scalar(1), ScalarValue::Utf8("TAG_2".into()));
    assert_eq!(g_mp.get_scalar(2), ScalarValue::Utf8("TAG_4".into()));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn parquet_stage_scan_preserves_nonzero_estimates_for_unloaded_hive_files() {
    let dir = TestDir::new("parquet_stage_estimates");
    let hive_root = dir.join("hive_tbl");
    let part_a = hive_root.join("part=a");
    let part_b = hive_root.join("part=b");
    std::fs::create_dir_all(&part_a).unwrap();
    std::fs::create_dir_all(&part_b).unwrap();

    let phys_schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let batch_a = RowVector::new(
        Arc::new(phys_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &[1, 2, 3].map(ScalarValue::Int64)).unwrap()],
    )
    .unwrap();
    let batch_b = RowVector::new(
        Arc::new(phys_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[10, 20, 30, 40].map(ScalarValue::Int64))
                .unwrap(),
        ],
    )
    .unwrap();
    let file_a = part_a.join("f0.parquet");
    let file_b = part_b.join("f1.parquet");
    write_parquet_file(&file_a, &phys_schema, &[batch_a], 1024).unwrap();
    write_parquet_file(&file_b, &phys_schema, &[batch_b], 1024).unwrap();

    // 1. Hive-partitioned Parquet source: file 0 (`part=a`) is eagerly loaded for schema inference;
    //    file 1 (`part=b`) remains unloaded (`lazy_files[1].loaded.get().is_none()`).
    let hive_src = ParquetTableSource::open_locations(
        "hive_tbl",
        vec![hive_root.to_string_lossy().into_owned()],
        StorageCredentials::default(),
    )
    .unwrap();

    // Filter `part = 'b'` drops loaded file 0 and keeps ONLY unloaded file 1!
    let filter_b = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: ColumnId(0),
            qualifier: None,
            name: "part".into(),
            data_type: DataType::Utf8,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Utf8("b".into()))),
        data_type: DataType::Boolean,
    };
    let payload = hive_src
        .encode_stage_source(&[filter_b])
        .unwrap()
        .expect("ParquetTableSource must encode stage scan");
    let decoded = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "hive_tbl",
        hive_src.schema(),
        &payload,
        Vec::new(),
    )
    .unwrap();
    assert!(
        decoded
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value)
            .is_some_and(|r| r > 0),
        "Unloaded surviving Hive file must preserve non-zero estimated_row_count(); got {:?}",
        decoded
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value)
    );
    assert!(
        decoded.estimated_size_bytes().is_some_and(|b| b > 0),
        "Unloaded surviving Hive file must preserve non-zero estimated_size_bytes(); got {:?}",
        decoded.estimated_size_bytes()
    );

    // 2. Plain local Parquet source (without process_cache()) must preserve exact row & byte
    //    estimates across stage scan serialization.
    let plain_a = dir.join("plain-a.parquet");
    let plain_b = dir.join("plain-b.parquet");
    std::fs::copy(file_a, &plain_a).unwrap();
    std::fs::copy(&file_b, &plain_b).unwrap();
    let plain_src = ParquetTableSource::open("plain_tbl", vec![plain_a.clone(), plain_b]).unwrap();
    let expected_rows = plain_src
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value)
        .unwrap();
    let expected_bytes = plain_src.estimated_size_bytes().unwrap();
    let plain_payload = plain_src
        .encode_stage_source(&[])
        .unwrap()
        .expect("Plain ParquetTableSource must encode stage scan");
    let plain_decoded = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "plain_tbl",
        plain_src.schema(),
        &plain_payload,
        Vec::new(),
    )
    .unwrap();
    assert_eq!(
        plain_decoded
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(expected_rows)
    );
    assert_eq!(plain_decoded.estimated_size_bytes(), Some(expected_bytes));
    assert_eq!(plain_decoded.row_count_upper_bound(), Some(expected_rows));
    assert!(plain_decoded.column_stats("v").is_some());

    // The same stage descriptor must reopen a replaced local file on the next job.
    std::fs::rename(file_b, plain_a).unwrap();
    let replaced = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "plain_tbl",
        plain_src.schema(),
        &plain_payload,
        Vec::new(),
    )
    .unwrap();
    assert_eq!(replaced.row_count_upper_bound(), Some(8));
    assert_eq!(plain_decoded.row_count_upper_bound(), Some(7));
}

#[test]
fn explicit_column_encodings_roundtrip_and_match_parquet_metadata() {
    use parquet::basic::Compression;
    use parquet::basic::Encoding;
    use parquet::basic::PageType;
    use parquet::file::reader::FileReader;
    use parquet::file::reader::SerializedFileReader;
    use parquet::file::serialized_reader::ReadOptionsBuilder;
    let dir = TestDir::new("explicit_column_options");
    let path = dir.join("columns.parquet");
    let cases = [
        (
            "id.a",
            DataType::Int64,
            ScalarValue::Int64(43),
            "delta",
            Encoding::DELTA_BINARY_PACKED,
        ),
        (
            "price",
            DataType::Decimal(18, 2),
            ScalarValue::Decimal128(111, 18, 2),
            "delta",
            Encoding::DELTA_BINARY_PACKED,
        ),
        (
            "wide",
            DataType::Decimal(19, 2),
            ScalarValue::Decimal128(111, 19, 2),
            "delta_byte_array",
            Encoding::DELTA_BYTE_ARRAY,
        ),
        (
            "label",
            DataType::Utf8,
            ScalarValue::Utf8("repeat".into()),
            "dictionary",
            Encoding::RLE_DICTIONARY,
        ),
        (
            "amount",
            DataType::Float64,
            ScalarValue::Float64(0.5),
            "byte_stream_split",
            Encoding::BYTE_STREAM_SPLIT,
        ),
        (
            "flag",
            DataType::Boolean,
            ScalarValue::Boolean(true),
            "rle",
            Encoding::RLE,
        ),
        (
            "note",
            DataType::Utf8,
            ScalarValue::Utf8("text".into()),
            "delta_length_byte_array",
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
        ),
        (
            "payload",
            DataType::Binary,
            ScalarValue::Binary(vec![0, 255, 7]),
            "delta_byte_array",
            Encoding::DELTA_BYTE_ARRAY,
        ),
        (
            "plain",
            DataType::Int16,
            ScalarValue::Int16(123),
            "plain",
            Encoding::PLAIN,
        ),
    ];
    let schema = Schema::new(
        cases
            .iter()
            .map(|(name, ty, ..)| Field::new(*name, ty.clone(), true))
            .collect(),
    );
    let mut options = goose_ir::SinkOptions::default().with_compression("none");
    let mut columns = Vec::new();
    for (name, ty, val, encoding, _) in &cases {
        options = options.with_column_encoding(*name, *encoding);
        let values = vec![val.clone(), ScalarValue::Null(ty.clone()), val.clone()];
        columns.push(Vector::from_scalars(ty, &values).unwrap());
    }
    options = options.with_column_compression("id.a", "snappy");
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    let cfg = AdaptiveEncoderConfig::from_sink_options(&options);
    write_adaptive_parquet_file(&path, &schema, std::slice::from_ref(&batch), cfg).unwrap();
    let reader = SerializedFileReader::new_with_options(
        std::fs::File::open(&path).unwrap(),
        ReadOptionsBuilder::new()
            .with_encoding_stats_as_mask(false)
            .build(),
    )
    .unwrap();
    for (idx, (name, _, _, _, encoding)) in cases.iter().enumerate() {
        let chunk = reader.metadata().row_group(0).column(idx);
        assert!(
            chunk.page_encoding_stats().unwrap().iter().any(|stat| {
                matches!(stat.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2)
                    && stat.encoding == *encoding
                    && stat.count > 0
            }),
            "{name} data page encoding {encoding}"
        );
        assert_eq!(
            chunk.dictionary_page_offset().is_some(),
            *encoding == Encoding::RLE_DICTIONARY,
            "{name}"
        );
        assert_eq!(
            chunk.compression(),
            if idx == 0 {
                Compression::SNAPPY
            } else {
                Compression::UNCOMPRESSED
            }
        );
    }
    let source = ParquetTableSource::open("decoded", vec![path]).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let decoded = source.read_morsel(&morsels[0], 1024).unwrap();
    for row in 0..3 {
        assert_eq!(decoded[0].get_row(row), batch.get_row(row));
    }
}

#[test]
fn parquet_column_options_validate_schema_and_legacy_task_json() {
    let mut old = serde_json::to_value(AdaptiveEncoderConfig::default()).unwrap();
    for key in ["column_encodings", "column_compressions"] {
        old.as_object_mut().unwrap().remove(key);
    }
    let cfg: AdaptiveEncoderConfig = serde_json::from_value(old).unwrap();
    assert!(cfg.column_encodings.is_empty() && cfg.column_compressions.is_empty());
    for (ty, enc) in [
        (DataType::Boolean, "dictionary"),
        (DataType::Null, "auto"),
        (DataType::Decimal(19, 2), "delta"),
        (DataType::Decimal(18, 2), "delta_byte_array"),
        (DataType::Int64, "delta_length_byte_array"),
        (DataType::Utf8, "byte_stream_split"),
        (DataType::UInt32, "rle"),
        (DataType::Int32, "unknown"),
    ] {
        let schema = Schema::new(vec![Field::new("id", ty, true)]);
        let opts = goose_ir::SinkOptions::default().with_column_encoding("id", enc);
        let error = AdaptiveEncoderConfig::from_sink_options(&opts)
            .validate_for_schema(&schema)
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    }
    let schema = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
    for opts in [
        goose_ir::SinkOptions::default().with_compression("zstd(0)"),
        goose_ir::SinkOptions::default().with_column_compression("id", "zstd(23)"),
        goose_ir::SinkOptions::default().with_column_encoding("missing", "plain"),
    ] {
        assert_eq!(
            AdaptiveEncoderConfig::from_sink_options(&opts)
                .validate_for_schema(&schema)
                .unwrap_err()
                .code,
            goose_ir::ErrorCode::InvalidSql
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_parquet_and_stage_scans_leave_process_cache_unopened() {
    let context = goose_ir::GlobalContext::isolated().build();
    let _guard = context.enter();
    let dir = TestDir::new("local_parquet_bypasses_process_cache");
    let parquet_path = dir.join("sales.parquet");
    let hive_dir = dir.join("part=a");
    std::fs::create_dir_all(&hive_dir).unwrap();
    let hive_path = hive_dir.join("part.parquet");
    let (schema, batch) = sample_batch(0, 3, "2026-01-01", true);
    write_parquet_file(&parquet_path, &schema, std::slice::from_ref(&batch), 128).unwrap();
    write_parquet_file(&hive_path, &schema, &[batch], 128).unwrap();

    let cache_dir = dir.join("cache");
    let settings = goose_io::CacheSettings {
        cache_dir: Some(cache_dir.clone()),
        cache_disk_bytes: 128 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let cache = Arc::new(
        goose_io::CachingObjectStore::open_for_host(
            Arc::clone(&host),
            &cache_dir,
            &settings,
            Arc::new(goose_io::LocalFileStore::default()),
        )
        .await
        .unwrap(),
    );
    let io = goose_io::IoGlobalContext::of(&host);
    goose_io::caching::install_process_cache_in(&io, cache.clone()).unwrap();

    // 1. Direct local ParquetTableSource::open.
    let src = ParquetTableSource::open("sales", vec![parquet_path.clone()]).unwrap();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let rows: usize = morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 1024).unwrap())
        .map(|b| b.num_rows)
        .sum();
    assert_eq!(rows, 3);

    // 2. Local Hive-partitioned directory via open_locations.
    let hive_src = ParquetTableSource::open_locations(
        "hive_sales",
        vec![
            dir.path()
                .join("part=*/*.parquet")
                .to_string_lossy()
                .into_owned(),
        ],
        StorageCredentials::default(),
    )
    .unwrap();
    let (hmorsels, _) = hive_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let hrows: usize = hmorsels
        .iter()
        .flat_map(|m| hive_src.read_morsel(m, 1024).unwrap())
        .map(|b| b.num_rows)
        .sum();
    assert_eq!(hrows, 3);

    // 3. Distributed worker stage scan decode (ParquetTableSource::from_stage_scan).
    let payload = src
        .encode_stage_source(&[])
        .unwrap()
        .expect("local stage scan payload");
    let decoded = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "sales",
        src.schema(),
        &payload,
        Vec::new(),
    )
    .unwrap();
    let (dmorsels, _) = decoded
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    let drows: usize = dmorsels
        .iter()
        .flat_map(|m| decoded.read_morsel(m, 1024).unwrap())
        .map(|b| b.num_rows)
        .sum();
    assert_eq!(drows, 3);

    let stats = cache.stats().unwrap();
    assert_eq!(stats.startup_mode, "Unopened");
    assert_eq!(stats.peak_disk_bytes, 0);
    assert!(!cache_dir.exists(), "local scans must not open disk cache");

    goose_io::caching::close_process_cache_in(&io)
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_snapshot_reuses_and_invalidates_on_in_place_rewrite_with_process_cache() {
    let context = goose_ir::GlobalContext::isolated().build();
    let _guard = context.enter();
    let dir = TestDir::new("local_snapshot_rewrite_with_process_cache");
    let parquet_path = dir.join("orders.parquet");
    let (schema, batch_v1) = sample_batch(10, 3, "2026-01-01", true);
    write_parquet_file(&parquet_path, &schema, std::slice::from_ref(&batch_v1), 128).unwrap();

    let cache_dir = dir.join("cache");
    let settings = goose_io::CacheSettings {
        cache_dir: Some(cache_dir.clone()),
        cache_disk_bytes: 128 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let cache = Arc::new(
        goose_io::CachingObjectStore::open_for_host(
            Arc::clone(&host),
            &cache_dir,
            &settings,
            Arc::new(goose_io::LocalFileStore::default()),
        )
        .await
        .unwrap(),
    );
    let io = goose_io::IoGlobalContext::of(&host);
    goose_io::caching::install_process_cache_in(&io, cache.clone()).unwrap();

    let read_all_rows = |src: &dyn TableSource| -> Vec<Vec<goose_ir::ScalarValue>> {
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1024))
            .unwrap();
        let mut rows = Vec::new();
        for m in &morsels {
            for b in src.read_morsel(m, 1024).unwrap() {
                for r in 0..b.num_rows {
                    rows.push(b.get_row(r));
                }
            }
        }
        rows
    };

    let open_shared_parquet = || {
        goose_lakehouse::BuiltinFileFormat::Parquet
            .open(
                "orders",
                &parquet_path.to_string_lossy(),
                StorageCredentials::default(),
                None,
                None,
                goose_io::TextScanOptions::default(),
            )
            .unwrap()
    };

    // Open twice via both FileFormat::Parquet::open and stage scan decode while remote process
    // cache is installed: repeated opens hit the local snapshot cache (same Arc on Unix) and
    // never open process_cache.
    let shared1 = open_shared_parquet();
    let shared2 = open_shared_parquet();
    #[cfg(unix)]
    assert!(
        Arc::ptr_eq(&shared1, &shared2),
        "repeated local Parquet opens should reuse the version-checked snapshot even with process_cache installed"
    );
    let payload_v1 = shared1
        .encode_stage_source(&[])
        .unwrap()
        .expect("local stage scan payload");
    let dec1 = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "orders",
        shared1.schema(),
        &payload_v1,
        vec![],
    )
    .unwrap();
    let dec2 = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "orders",
        shared1.schema(),
        &payload_v1,
        vec![],
    )
    .unwrap();
    #[cfg(unix)]
    assert!(
        Arc::ptr_eq(&dec1, &dec2),
        "repeated local stage scans should reuse the version-checked snapshot even with process_cache installed"
    );
    let rows_v1 = read_all_rows(dec1.as_ref());
    assert_eq!(rows_v1.len(), 3);
    assert_eq!(rows_v1[0], batch_v1.get_row(0));

    // Rewrite the local Parquet file IN PLACE (same pathname and inode, new contents).
    let (_, batch_v2) = sample_batch(500, 4, "2026-02-02", false);
    let staging_v2 = dir.join("orders_v2.tmp.parquet");
    write_parquet_file(&staging_v2, &schema, std::slice::from_ref(&batch_v2), 128).unwrap();
    let bytes_v2 = std::fs::read(&staging_v2).unwrap();
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .open(&parquet_path)
            .unwrap();
        f.write_all(&bytes_v2).unwrap();
        f.sync_all().unwrap();
    }

    // Re-open via both FileFormat::Parquet::open (ParquetListing::open_shared) and stage scan
    // decode: the snapshot must detect the version change and return the new rows.
    let reopened = open_shared_parquet();
    let rows_v2 = read_all_rows(reopened.as_ref());
    assert_eq!(rows_v2.len(), 4);
    for (r, row) in rows_v2.iter().enumerate() {
        assert_eq!(*row, batch_v2.get_row(r));
    }
    let payload_v2 = reopened
        .encode_stage_source(&[])
        .unwrap()
        .expect("local stage scan payload v2");
    let dec_v2 = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "orders",
        reopened.schema(),
        &payload_v2,
        vec![],
    )
    .unwrap();
    let dec_rows_v2 = read_all_rows(dec_v2.as_ref());
    assert_eq!(dec_rows_v2, rows_v2);

    // Also replace via atomic rename (new inode, same row count).
    let (_, batch_v3) = sample_batch(900, 4, "2026-03-03", true);
    let staging_v3 = dir.join("orders_v3.tmp.parquet");
    write_parquet_file(&staging_v3, &schema, std::slice::from_ref(&batch_v3), 128).unwrap();
    std::fs::rename(&staging_v3, &parquet_path).unwrap();

    let reopened_v3 = open_shared_parquet();
    let rows_v3 = read_all_rows(reopened_v3.as_ref());
    assert_eq!(rows_v3.len(), 4);
    for (r, row) in rows_v3.iter().enumerate() {
        assert_eq!(*row, batch_v3.get_row(r));
    }

    let stats = cache.stats().unwrap();
    assert_eq!(stats.startup_mode, "Unopened");
    assert_eq!(stats.peak_disk_bytes, 0);
    assert!(!cache_dir.exists(), "local scans must not open disk cache");

    goose_io::caching::close_process_cache_in(&io)
        .await
        .unwrap();
}
