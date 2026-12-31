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

use goose_lakehouse::test_utils::iceberg::partition::MICROS_PER_DAY;
use goose_lakehouse::test_utils::iceberg::writer::ParquetFooterStatsTestExt;
use goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write;
use goose_lakehouse::test_utils::iceberg::writer::stats::compute_data_file_stats;

use super::*;

#[test]
fn staged_goose_time_requires_complete_bounds_within_one_day() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("clock", DataType::Int64, true)]);
    let long = iceberg_schema_for_write(&schema, &[1]).unwrap();
    let mut time = long.clone();
    time.fields[0].ty = "time".into();
    let stage = |name: &str, values| {
        let path = dir.path().join(name);
        write_single(&path, &schema, &[batch(&schema, &[values])]);
        path
    };
    let reject = |path: &Path| {
        compute_data_file_stats(path, &schema, &long).unwrap();
        let error = compute_data_file_stats(path, &schema, &time).unwrap_err();
        assert_eq!(error.code, ErrorCode::DataCorruption);
        assert!(error.message.contains("within one day"), "{error}");
    };
    reject(&stage("negative.goose", vec![ScalarValue::Int64(-1)]));
    reject(&stage(
        "next.goose",
        vec![ScalarValue::Int64(MICROS_PER_DAY)],
    ));

    let null = ScalarValue::Null(DataType::Int64);
    let all_null = stage("null.goose", vec![null.clone()]);
    let stats = compute_data_file_stats(&all_null, &schema, &time).unwrap();
    assert_eq!(stats.null_value_counts_ref()[&1], 1);

    let path = stage(
        "bounds.goose",
        vec![
            ScalarValue::Int64(0),
            null,
            ScalarValue::Int64(MICROS_PER_DAY - 1),
        ],
    );
    let stats = compute_data_file_stats(&path, &schema, &time).unwrap();
    assert_eq!(stats.lower_bounds_ref()[&1], 0_i64.to_le_bytes());
    assert_eq!(
        stats.upper_bounds_ref()[&1],
        (MICROS_PER_DAY - 1).to_le_bytes()
    );

    // Keep the non-null rows and omit one or both bounds from the staged footer.
    for (min_missing, max_missing) in [(true, false), (false, true), (true, true)] {
        rewrite_v3_footer(&path, |f| {
            let summary = &mut f.column_summaries[0];
            if min_missing {
                summary.min = SummaryBound::Incomplete;
            }
            if max_missing {
                summary.max = SummaryBound::Incomplete;
            }
        });
        reject(&path);
    }
}

#[test]
fn fuzz_corrupted_rkyv_footer_never_panics() {
    let mut seed = 0xCAFE_BABE_1234_5678u64;
    let mut next_u64 = || -> u64 {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };

    // Build one valid v3 rkyv footer to mutate as well as pure random payloads.
    let (schema, data) = compat_corpus_schema_and_batch();
    let dir = tempfile::tempdir().unwrap();
    let seed_path = dir.path().join("seed.goose");
    write_single(&seed_path, &schema, &[data]);
    let raw_file = std::fs::read(&seed_path).unwrap();
    let file = inspect(&seed_path);
    let data_end = file.view().trailer.footer_offset as usize;
    let valid_footer = raw_file[data_end..raw_file.len() - FILE_TRAILER_BYTES].to_vec();

    // 1. Pure random byte slices fed to `GooseFileView::from_footer_bytes`.
    for _ in 0..200usize {
        let len = (next_u64() as usize) % 512;
        let mut buf = vec![0u8; len];
        for b in &mut buf {
            *b = (next_u64() & 0xFF) as u8;
        }
        if let Err(err) = GooseFileView::from_footer_bytes(&buf, data_end as u64) {
            assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);
        }
    }

    // 2. Single- and multi-byte mutations + truncations of a valid v3 footer, exercising full
    //    `GooseFileView::open_bytes` past CRC validation (never panics!).
    for i in 0..300usize {
        let mut mutated = valid_footer.clone();
        match i % 3 {
            0 => {
                let new_len = (next_u64() as usize) % mutated.len().max(1);
                mutated.truncate(new_len);
            }
            1 => {
                let flips = 1 + (next_u64() as usize % 4);
                for _ in 0..flips {
                    let pos = (next_u64() as usize) % mutated.len();
                    mutated[pos] ^= (1u8 << ((next_u64() as u8) & 7)) | 0x01;
                }
            }
            _ => {
                if mutated.len() >= 12 {
                    let pos = 8 + ((next_u64() as usize) % (mutated.len() - 12));
                    let v: u32 = if i % 2 == 0 { u32::MAX } else { 0 };
                    mutated[pos..pos + 4].copy_from_slice(&v.to_le_bytes());
                }
            }
        }
        if mutated.is_empty() {
            continue;
        }
        let trailer = FileTrailer {
            footer_offset: data_end as u64,
            footer_comp_len: mutated.len() as u32,
            footer_uncomp_len: mutated.len() as u32,
            footer_crc32: crc32fast::hash(&mutated),
            footer_codec: FOOTER_CODEC_NONE,
            version: FILE_VERSION,
            incompat_features: SUPPORTED_FILE_INCOMPAT_FEATURES,
            ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
        };
        let mut image = raw_file[..data_end].to_vec();
        image.extend_from_slice(&mutated);
        image.extend_from_slice(&trailer.encode());
        if let Err(err) = GooseFileView::open_bytes(&image) {
            assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);
        }
    }
}

#[test]
fn long_scalar_bounds_enclose_the_original() {
    use goose_format::schema::FormatScalar;
    use goose_lakehouse::goose_format::test_utils::decode_scalar_bound;
    use goose_lakehouse::goose_format::test_utils::encode_scalar_bound;

    let check = |value: FormatScalar, expected: Option<FormatScalar>| {
        let bound = |upper| {
            let encoded = encode_scalar_bound(&value, upper).unwrap();
            assert!(encoded.len() <= 65);
            decode_scalar_bound(&encoded, upper).unwrap()
        };
        assert!(
            bound(false)
                .unwrap()
                .partial_cmp_bound(&value)
                .is_some_and(|o| o.is_le())
        );
        assert_eq!(bound(true), expected);
        assert!(
            expected.is_none_or(|upper| upper.partial_cmp_bound(&value).is_some_and(|o| o.is_gt()))
        );
    };
    for (prefix, end, successor) in [
        (
            "a".repeat(61),
            "\u{d7ff}",
            Some(format!("{}\u{e000}", "a".repeat(61))),
        ),
        ("a".repeat(63), "é", Some(format!("{}b", "a".repeat(62)))),
        (
            "a".repeat(63),
            "\u{7f}",
            Some(format!("{}b", "a".repeat(62))),
        ),
        (
            "a".repeat(60),
            "\u{10ffff}",
            Some(format!("{}b", "a".repeat(59))),
        ),
        ("\u{10ffff}".repeat(16), "", None),
    ] {
        check(
            FormatScalar::Utf8(format!("{prefix}{end}tail")),
            successor.map(FormatScalar::Utf8),
        );
    }
    let mut bytes = vec![0xff; 65];
    check(FormatScalar::Binary(bytes.clone()), None);
    bytes[60] = 7;
    let mut upper = bytes[..61].to_vec();
    upper[60] = 8;
    check(
        FormatScalar::Binary(bytes),
        Some(FormatScalar::Binary(upper)),
    );
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("binary.goose");
    let schema = Schema::new(vec![Field::new("b", DataType::Binary, false)]);
    let value = ScalarValue::Binary(vec![7; 65]);
    let data = batch(&schema, &[vec![value.clone()]]);
    write_single(&path, &schema, &[data]);
    let src = inspect(&path).open_table("t");
    let eq = |v| goose_ir::col("b").eq(Expr::Literal(v));
    assert_eq!(
        scan_values(&src, &[eq(ScalarValue::Binary(vec![8]))], 0)
            .1
            .pruned_files,
        1
    );
    assert_eq!(scan_values(&src, &[eq(value.clone())], 0).0, [value]);
    // Legacy upper tags contain unincremented prefixes.
    for tag in [19, 20] {
        assert_eq!(decode_scalar_bound(&[tag, b'z'], true).unwrap(), None);
    }
}

#[test]
fn truncated_string_bounds_unknown_scalar_tag_and_nan_summary_completeness() {
    use goose_format::schema::FormatScalar;
    use goose_lakehouse::goose_format::test_utils::MAX_SCALAR_BYTES_LEN;
    use goose_lakehouse::goose_format::test_utils::decode_scalar_bound;
    use goose_lakehouse::goose_format::test_utils::encode_scalar_bound;

    // 1. Unknown future scalar tag returns Ok(None) (conservative skip-pruning) instead of error.
    assert_eq!(decode_scalar_bound(&[0xEE, 1, 2, 3], false).unwrap(), None);
    assert_eq!(decode_scalar_bound(&[0xEE, 1, 2, 3], true).unwrap(), None);

    // 2. Strings > 64 bytes cap encoded bound length at <= 65 bytes (1 tag + 64B prefix), preserve
    //    a sound lower bound on min, and round max up.
    let long_a = "a".repeat(200);
    let long_z = "z".repeat(200);
    let enc_min = encode_scalar_bound(&FormatScalar::Utf8(long_a.clone()), false).unwrap();
    let enc_max = encode_scalar_bound(&FormatScalar::Utf8(long_z.clone()), true).unwrap();
    assert!(enc_min.len() <= 1 + MAX_SCALAR_BYTES_LEN);
    assert!(enc_max.len() <= 1 + MAX_SCALAR_BYTES_LEN);
    assert_eq!(
        decode_scalar_bound(&enc_min, false).unwrap(),
        Some(FormatScalar::Utf8("a".repeat(MAX_SCALAR_BYTES_LEN)))
    );
    let expected_max_str = format!("{}{{", "z".repeat(63));
    let expected_max_fmt = Some(FormatScalar::Utf8(expected_max_str.clone()));
    let expected_max = Some(ScalarValue::Utf8(expected_max_str));
    assert_eq!(
        decode_scalar_bound(&enc_max, true).unwrap(),
        expected_max_fmt
    );

    // 3. Multi-stripe delta append with long max followed by short max must NOT overwrite max!
    let dir = tempfile::tempdir().unwrap();
    let spath = dir.path().join("long_str.goose");
    let sschema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let b1 = batch(
        &sschema,
        &[vec![
            ScalarValue::Utf8(long_a),
            ScalarValue::Utf8(long_z.clone()),
        ]],
    );
    let b2 = batch(
        &sschema,
        &[vec![
            ScalarValue::Utf8("b".into()),
            ScalarValue::Utf8("c".into()),
        ]],
    );
    write_multi_stripe(&spath, &sschema, &[b1, b2], GooseWriteOptions::default());
    let db = inspect(&spath);
    let summary = &db.view().column_summaries[0];
    assert!(summary.min_value().is_some());
    assert_eq!(summary.max_value().cloned(), expected_max_fmt);
    let src = db.open_table("t");
    assert_eq!(src.column_stats("s").unwrap().max_value, expected_max);
    let (_, stats) = scan_values(&src, &[goose_ir::col("s").eq(utf8_lit("zzzz~"))], 0);
    assert_eq!(stats.pruned_files, 2);

    // 4. NaN stripe poisons table-level min/max so optimizer never prunes valid values on that
    //    stripe, and non-all-null NaN column must never report Exact(0) distinct count.
    let fpath = dir.path().join("nan_summary.goose");
    let fschema = Schema::new(vec![Field::new("f", DataType::Float64, false)]);
    let fb1 = batch(
        &fschema,
        &[vec![ScalarValue::Float64(1.0), ScalarValue::Float64(2.0)]],
    );
    let fb2 = batch(
        &fschema,
        &[vec![
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Float64(100.0),
        ]],
    );
    write_multi_stripe(&fpath, &fschema, &[fb1, fb2], GooseWriteOptions::default());
    let fsrc = inspect(&fpath).open_table("t");
    let fst = fsrc.column_stats("f").unwrap();
    assert!(fst.min_value.is_none());
    assert!(fst.max_value.is_none());
    assert!(
        !matches!(
            fst.distinct_count,
            Some(goose_ir::stats::Estimate::Exact { value: 0, .. })
        ),
        "non-all-null NaN column must never report Exact(0)"
    );
    let filt = goose_ir::col("f").gt(Expr::Literal(ScalarValue::Float64(50.0)));
    let (morsels, _) = fsrc
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filt], 4096))
        .unwrap();
    let mut found = Vec::new();
    for m in &morsels {
        for rv in fsrc.read_morsel(m, 4096).unwrap() {
            for r in 0..rv.num_rows {
                found.push(rv.column(0).get_scalar(r));
            }
        }
    }
    assert!(
        found.contains(&ScalarValue::Float64(100.0)),
        "stripe with NaN must not be pruned when querying f > 50.0 (got {found:?})"
    );
}

#[test]
fn large_binary_sub_blocks_byte_capped_stripes_pruning_and_projection() {
    use goose_vector::BinaryViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large_blobs.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, false),
    ]));
    // 70 rows x 1 MiB binary (70 MiB total) -> auto-splits into byte-capped stripes (63 + 7 <= 64
    // MiB) and `PageEncoding::SubBlocks` (each sub-block ~1 MiB).
    let n_rows = 70usize;
    let blob_len = 1 << 20;
    let mut ids = goose_vector::MutableBuffer::<i64>::with_capacity(n_rows);
    ids.resize(n_rows, 0);
    let mut bv = BinaryViewBuilder::with_capacity_and_bytes(n_rows, n_rows * blob_len);
    let mut blob_buf = vec![0u8; blob_len];
    for i in 0..n_rows {
        ids.as_mut_slice()[i] = i as i64;
        // Deterministic incompressible-ish pattern with row tag at start & end.
        for (j, byte) in blob_buf.iter_mut().enumerate() {
            *byte = ((i * 31 + j * 17) & 0xFF) as u8;
        }
        blob_buf[0..8].copy_from_slice(&(i as u64).to_le_bytes());
        bv.try_append(&blob_buf).unwrap();
    }
    let rv = RowVector::new(
        schema.clone(),
        vec![
            goose_vector::Vector::Flat(goose_vector::FlatVector::Int64 {
                values: ids.freeze(),
                nulls: None,
            }),
            goose_vector::Vector::Flat(bv.finish()),
        ],
    )
    .unwrap();
    write_single(&path, &schema, &[rv]);

    let db = inspect(&path);
    let tv = db.view();
    assert!(
        tv.num_stripes() >= 2,
        "40 MiB large-binary table should auto-split into multiple byte-capped stripes (got {})",
        tv.num_stripes()
    );

    // Verify PGI1 contains `PageEncoding::SubBlocks` with <= ~1 MiB (+ header) sub-blocks.
    let sv0 = tv.stripe(0).unwrap();
    let blob_pm = sv0.column(1).unwrap().paged_meta().unwrap();
    let file_bytes = std::fs::read(&path).unwrap();
    let pi_s = blob_pm.page_index.offset as usize;
    let pi_e = pi_s + blob_pm.page_index.compressed_len as usize;
    let pi = PageIndex::decode(
        &file_bytes[pi_s..pi_e],
        blob_pm.page_count,
        blob_pm.data_len,
    )
    .unwrap();
    assert_eq!(pi.pages[0].encoding(), PageEncoding::SubBlocks);
    assert!(pi.pages[0].sub_blocks().len() > 1);
    for sb in pi.pages[0].sub_blocks() {
        assert!(sb.num_rows >= 1);
        assert!(sb.uncompressed_len <= (2 << 20));
    }

    // 1. Point lookup `WHERE id = 23` reads ONLY the single matching ~1 MiB sub-block!
    let src = db.open_table("blobs");
    let pred = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(23)));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[pred], 4096))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let out = src.read_morsel(&morsels[0], 4096).unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].num_rows, 1);
    assert_eq!(out[0].column(0).get_scalar(0), ScalarValue::Int64(23));
    if let ScalarValue::Binary(got_blob) = out[0].column(1).get_scalar(0) {
        assert_eq!(got_blob.len(), blob_len);
        assert_eq!(&got_blob[0..8], &23u64.to_le_bytes());
    } else {
        panic!("expected binary scalar");
    }
    let pt_metrics = src.scan_metrics();
    assert!(
        pt_metrics.bytes_read < (4 << 20),
        "point lookup on 40 MiB blob table should read ~1 MiB, got {} bytes",
        pt_metrics.bytes_read
    );

    // 2. Projection excluding `blob` (`SELECT id`) never reads the blob column at all!
    let src_proj = db.open_table("blobs");
    let (pmorsels, _) = src_proj
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4096))
        .unwrap();
    let mut count = 0usize;
    for m in &pmorsels {
        for b in src_proj.read_morsel(m, 4096).unwrap() {
            count += b.num_rows;
        }
    }
    assert_eq!(count, n_rows);
    let proj_metrics = src_proj.scan_metrics();
    assert!(
        proj_metrics.bytes_read < (512 << 10),
        "id-only projection should never read blobs, got {} bytes",
        proj_metrics.bytes_read
    );
}

#[test]
fn overlapping_stripes_report_true_bounds_and_corrupt_lz4_trailer_never_overflows() {
    // 1. Corrupt LZ4 trailer with `footer_uncomp_len = u32::MAX` must return DataCorruption (no
    //    overflow!).
    let bad_trailer = FileTrailer {
        footer_offset: DATA_START,
        footer_comp_len: 16,
        footer_uncomp_len: u32::MAX,
        footer_crc32: 0,
        footer_codec: FOOTER_CODEC_LZ4,
        version: FILE_VERSION,
        incompat_features: 0,
        ro_compat_features: 0,
    };
    let encoded = bad_trailer.encode();
    let file_len = DATA_START + 16 + FILE_TRAILER_BYTES as u64;
    assert_eq!(
        FileTrailer::decode(&encoded, file_len).unwrap_err().kind,
        goose_format::FormatErrorKind::DataCorruption
    );

    // 2. Overlapping stripes expose their true overlapping bounds so grouping/ranges detects
    //    overlap and falls back cleanly instead of assuming disjointness.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("overlap.goose");
    let s1 = ints(&(1..=100).collect::<Vec<_>>());
    let s2 = ints(&(50..=150).collect::<Vec<_>>());
    let s1_schema = s1.schema.clone();
    write_multi_stripe(&path, &s1_schema, &[s1, s2], GooseWriteOptions::default());
    let src = inspect(&path).open_table("k");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();
    assert_eq!(morsels.len(), 2);
    let b0 = src.replayable_integer_bounds(&morsels[0], 0).unwrap();
    let b1 = src.replayable_integer_bounds(&morsels[1], 0).unwrap();
    assert_eq!(b0, (1, 100));
    assert_eq!(b1, (50, 150));
    assert!(
        b1.0 <= b0.1,
        "overlapping stripes must retain overlapping bounds"
    );
}

#[test]
fn minimal_64bit_physical_types_and_sort_keys_roundtrip() {
    use goose_format::schema::PhysicalType;
    use goose_lakehouse::goose_format::catalog::SortKey;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("minimal_types.goose");
    let schema = Schema::new(vec![
        Field::new("i8", DataType::Int8, false),
        Field::new("i16", DataType::Int16, false),
        Field::new("i32", DataType::Int32, false),
        Field::new("i64", DataType::Int64, false),
        Field::new("u8", DataType::UInt8, false),
        Field::new("u16", DataType::UInt16, false),
        Field::new("u32", DataType::UInt32, false),
        Field::new("u64", DataType::UInt64, false),
        Field::new("f32", DataType::Float32, false),
        Field::new("f64", DataType::Float64, false),
        Field::new("d", DataType::Date32, false),
        Field::new("ts", DataType::TimestampMicros, false),
        Field::new("dec64", DataType::Decimal(12, 2), false),
        Field::new("dec128", DataType::Decimal(30, 4), false),
        Field::new("b", DataType::Boolean, false),
        Field::new("s", DataType::Utf8, false),
        Field::new("bin", DataType::Binary, false),
    ]);
    let data = batch(
        &schema,
        &[
            vec![ScalarValue::Int8(-5), ScalarValue::Int8(120)],
            vec![ScalarValue::Int16(-1000), ScalarValue::Int16(2000)],
            vec![ScalarValue::Int32(-100_000), ScalarValue::Int32(200_000)],
            vec![
                ScalarValue::Int64(-1_000_000_000),
                ScalarValue::Int64(9_000_000_000),
            ],
            vec![ScalarValue::UInt8(0), ScalarValue::UInt8(255)],
            vec![ScalarValue::UInt16(0), ScalarValue::UInt16(65_535)],
            vec![ScalarValue::UInt32(0), ScalarValue::UInt32(u32::MAX)],
            vec![ScalarValue::UInt64(0), ScalarValue::UInt64(u64::MAX)],
            vec![ScalarValue::Float32(-1.5), ScalarValue::Float32(3.25)],
            vec![ScalarValue::Float64(-1e12), ScalarValue::Float64(2.5e12)],
            vec![ScalarValue::Date32(19_000), ScalarValue::Date32(19_500)],
            vec![
                ScalarValue::TimestampMicros(1_700_000_000_000_000),
                ScalarValue::TimestampMicros(1_700_000_001_000_000),
            ],
            vec![
                ScalarValue::Decimal128(12345, 12, 2),
                ScalarValue::Decimal128(-99999, 12, 2),
            ],
            vec![
                ScalarValue::Decimal128(10i128.pow(25), 30, 4),
                ScalarValue::Decimal128(-10i128.pow(25), 30, 4),
            ],
            vec![ScalarValue::Boolean(false), ScalarValue::Boolean(true)],
            vec![
                ScalarValue::Utf8("alpha".into()),
                ScalarValue::Utf8("omega".into()),
            ],
            vec![
                ScalarValue::Binary(vec![0, 1, 2]),
                ScalarValue::Binary(vec![3, 4, 5]),
            ],
        ],
    );
    let opts = GooseWriteOptions {
        page_rows: Some(1024),
        ..Default::default()
    };
    write_goose_file(
        &path,
        &schema,
        std::slice::from_ref(&data),
        opts,
        &[GooseSortKey::asc("i64")],
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let reopened = inspect(&path);
    let view = reopened.view();
    assert_eq!(view.options.page_rows, Some(1024));
    assert_eq!(
        view.sort_keys,
        vec![SortKey {
            field_id: 4,
            descending: false,
            nulls_first: false
        }]
    );
    // Every field uses only the 7 minimal physical types!
    for f in &view.schema.fields {
        assert!(matches!(
            f.physical_type,
            PhysicalType::Null
                | PhysicalType::Boolean
                | PhysicalType::Int64
                | PhysicalType::UInt64
                | PhysicalType::Float64
                | PhysicalType::Int128
                | PhysicalType::Binary
        ));
    }
    let got = scan(&reopened.open_table("all_types"));
    assert_eq!(got, std::slice::from_ref(&data));
}

#[test]
fn sub_blocks_reject_aliasing_duplicates_and_oom() {
    use goose_lakehouse::goose_format::paged::PageCodec;
    use goose_lakehouse::goose_format::paged::PageEntry;
    use goose_lakehouse::goose_format::paged::PageLayout;
    use goose_lakehouse::goose_format::paged::PageMinMax;
    use goose_lakehouse::goose_format::paged::SubBlockEntry;

    // 1. SubBlocks with aliased/overlapping offsets must be rejected by PageIndex::decode.
    let aliased = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 32,
            uncompressed_len: 64,
            crc32: 0,
            num_rows: 4,
            null_count: 0,
            layout: PageLayout::SubBlocks(
                vec![
                    SubBlockEntry {
                        rel_offset: 0,
                        compressed_len: 32,
                        uncompressed_len: 32,
                        crc32: 0,
                        num_rows: 2,
                        codec: PageCodec::None,
                    },
                    SubBlockEntry {
                        rel_offset: 0, // overlaps sub-block 0!
                        compressed_len: 32,
                        uncompressed_len: 32,
                        crc32: 0,
                        num_rows: 2,
                        codec: PageCodec::None,
                    },
                ]
                .into_boxed_slice(),
            ),
            min_max: PageMinMax::None,
            length_range: None,
        }],
        split_offsets: false,
    };
    let err = PageIndex::decode(&aliased.encode().unwrap(), 1, 32).unwrap_err();
    assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);

    // 2. SubBlocks exceeding total uncompressed cap (> 128 MiB) must be rejected.
    let oom_bomb = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 96,
            uncompressed_len: u32::MAX,
            crc32: 0,
            num_rows: 3,
            null_count: 0,
            layout: PageLayout::SubBlocks(
                vec![
                    SubBlockEntry {
                        rel_offset: 0,
                        compressed_len: 32,
                        uncompressed_len: 60 << 20,
                        crc32: 0,
                        num_rows: 1,
                        codec: PageCodec::Zstd,
                    },
                    SubBlockEntry {
                        rel_offset: 32,
                        compressed_len: 32,
                        uncompressed_len: 60 << 20,
                        crc32: 0,
                        num_rows: 1,
                        codec: PageCodec::Zstd,
                    },
                    SubBlockEntry {
                        rel_offset: 64,
                        compressed_len: 32,
                        uncompressed_len: 60 << 20,
                        crc32: 0,
                        num_rows: 1,
                        codec: PageCodec::Zstd,
                    },
                ]
                .into_boxed_slice(),
            ),
            min_max: PageMinMax::None,
            length_range: None,
        }],
        split_offsets: false,
    };
    let err = PageIndex::decode(&oom_bomb.encode().unwrap(), 1, 96).unwrap_err();
    assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);

    // 3. Duplicate STAT_KIND_SUB_BLOCKS TLV record must be rejected.
    let valid_sb = PageIndex {
        pages: vec![PageEntry {
            rel_offset: 0,
            compressed_len: 16,
            uncompressed_len: 16,
            crc32: 0,
            num_rows: 2,
            null_count: 0,
            layout: PageLayout::SubBlocks(
                vec![SubBlockEntry {
                    rel_offset: 0,
                    compressed_len: 16,
                    uncompressed_len: 16,
                    crc32: 0,
                    num_rows: 2,
                    codec: PageCodec::None,
                }]
                .into_boxed_slice(),
            ),
            min_max: PageMinMax::None,
            length_range: None,
        }],
        split_offsets: false,
    }
    .encode()
    .unwrap();
    let stats_len_off = 16 + 26;
    let orig_tlv = &valid_sb[stats_len_off + 2..];
    let mut dup_sb = valid_sb[..stats_len_off].to_vec();
    dup_sb.extend_from_slice(&((orig_tlv.len() * 2) as u16).to_le_bytes());
    dup_sb.extend_from_slice(orig_tlv);
    dup_sb.extend_from_slice(orig_tlv);
    let err = PageIndex::decode(&dup_sb, 1, 16).unwrap_err();
    assert_eq!(err.kind, goose_format::FormatErrorKind::DataCorruption);
}

#[test]
#[ignore = "4 GiB (4096 x 1 MiB) large-binary RSS/sub-block verification — run manually with --ignored --nocapture"]
fn bench_4096_x_1mib_large_binary_sub_blocks() {
    use goose_vector::BinaryViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("blobs_4096_1mib.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, false),
    ]));
    let total_rows = 4_096usize;
    let batch_rows = 64usize;
    let blob_len = 1 << 20;
    let mut blob_buf = vec![0u8; blob_len];
    {
        let mut writer =
            GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
        for chunk_start in (0..total_rows).step_by(batch_rows) {
            let n = (total_rows - chunk_start).min(batch_rows);
            let mut ids = goose_vector::MutableBuffer::<i64>::with_capacity(n);
            ids.resize(n, 0);
            let mut bv = BinaryViewBuilder::with_capacity_and_bytes(n, n * blob_len);
            for j in 0..n {
                let i = chunk_start + j;
                ids.as_mut_slice()[j] = i as i64;
                blob_buf[0..8].copy_from_slice(&(i as u64).to_le_bytes());
                blob_buf[blob_len - 8..blob_len].copy_from_slice(&(i as u64).to_le_bytes());
                bv.try_append(&blob_buf).unwrap();
            }
            let rv = RowVector::new(
                schema.clone(),
                vec![
                    goose_vector::Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: ids.freeze(),
                        nulls: None,
                    }),
                    goose_vector::Vector::Flat(bv.finish()),
                ],
            )
            .unwrap();
            writer.write_batch(&rv).unwrap();
        }
        writer.finish().unwrap();
    }

    let db = inspect(&path);
    let tv = db.view();
    let file_len = std::fs::metadata(&path).unwrap().len();
    let src = db.open_table("blobs");
    let pred = goose_ir::col("id").eq(Expr::Literal(ScalarValue::Int64(2048)));
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[pred], 4096))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let out = src.read_morsel(&morsels[0], 4096).unwrap();
    assert_eq!(out[0].num_rows, 1);
    let pt = src.scan_metrics();

    let src_id = db.open_table("blobs");
    let (id_morsels, _) = src_id
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 4096))
        .unwrap();
    let mut rows_seen = 0usize;
    for m in &id_morsels {
        for b in src_id.read_morsel(m, 4096).unwrap() {
            rows_seen += b.num_rows;
        }
    }
    assert_eq!(rows_seen, total_rows);
    let id_m = src_id.scan_metrics();
    eprintln!(
        "4096x1MiB: file={} MiB, stripes={}, point_lookup_bytes_read={} KiB, id_proj_bytes_read={} KiB",
        file_len >> 20,
        tv.num_stripes(),
        pt.bytes_read >> 10,
        id_m.bytes_read >> 10,
    );
    assert!(pt.bytes_read < (4 << 20));
    assert!(id_m.bytes_read < (2 << 20));
}
