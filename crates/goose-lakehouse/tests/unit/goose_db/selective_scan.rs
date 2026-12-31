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

use super::*;

#[test]
fn high_selectivity_scan_preserves_selection_and_utf8_dict_while_flattening_decimal() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("high_sel.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("dt", DataType::Int32, false),
        Field::new("flag", DataType::Utf8, false),
        Field::new("disc", DataType::Decimal(15, 2), false),
    ]));
    let rows = 8_192usize;
    let dts: Vec<i32> = (0..rows as i32).map(|i| i % 100).collect();
    let mut flags = StringViewBuilder::with_capacity(rows);
    let mut discs = Vec::with_capacity(rows);
    for i in 0..rows {
        flags
            .try_append_str(match i % 3 {
                0 => "A",
                1 => "N",
                _ => "R",
            })
            .unwrap();
        discs.push(i128::from((i % 11) as i64));
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&dts),
                nulls: None,
            }),
            Vector::Flat(flags.finish()),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&discs),
                precision: 15,
                scale: 2,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    write_single(&path, &schema, &[batch]);

    let db = inspect(&path);
    let src = db.open_table("lineitem");
    // 95% selectivity (dt < 95): must emit zero-copy SelectionVector, keep Utf8 as Dictionary,
    // and materialize Decimal128 to Flat so fused_decimal kernels stay on their dense fast path.
    let filter_high = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "dt".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(95))),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[1, 2]),
            &[filter_high],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut high_batches = Vec::new();
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            high_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    assert!(!high_batches.is_empty());
    let high_rows: usize = high_batches.iter().map(RowVector::active_rows).sum();
    let expected_high = dts.iter().filter(|&&v| v < 95).count();
    assert_eq!(high_rows, expected_high);
    assert!(
        high_batches.iter().any(|b| b.selection.is_some()),
        "high-selectivity filtered scan should preserve SelectionVector without compacting"
    );
    for b in &high_batches {
        assert!(
            matches!(b.column(0), Vector::Dictionary(_)),
            "low-cardinality Utf8 column should stay DictionaryVector"
        );
        assert!(
            matches!(b.column(1), Vector::Flat(FlatVector::Decimal128 { .. })),
            "Decimal128 column should materialize to FlatVector::Decimal128"
        );
    }

    // 5% selectivity (dt < 5): sparse pages (<25%) must still compact and produce exact rows.
    let filter_low = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "dt".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(5))),
        data_type: DataType::Boolean,
    };
    let (morsels_low, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[1, 2]),
            &[filter_low],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut low_batches = Vec::new();
    for m in &morsels_low {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            low_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    let low_rows: usize = low_batches.iter().map(RowVector::active_rows).sum();
    let expected_low = dts.iter().filter(|&&v| v < 5).count();
    assert_eq!(low_rows, expected_low);
    assert!(low_batches.iter().all(|b| b.selection.is_none()));
}

#[test]
fn sparse_selective_decode_matches_full_decode_across_encodings_and_nulls() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::MutableBitmap;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sparse_sel.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("filter_key", DataType::Int32, false),
        Field::new("filter_dict", DataType::Utf8, false),
        Field::new("for_i64", DataType::Int64, true),
        Field::new("for_dec", DataType::Decimal(15, 2), true),
        Field::new("for_u64", DataType::UInt64, false),
        Field::new("dict_str", DataType::Utf8, true),
        Field::new("dict_dec", DataType::Decimal(15, 2), false),
        Field::new("fsst_str", DataType::Utf8, true),
        Field::new("plain_f64", DataType::Float64, true),
        Field::new("plain_bool", DataType::Boolean, true),
        Field::new("const_i64", DataType::Int64, false),
    ]));
    let rows = 8_500usize;
    let mut filter_keys = Vec::with_capacity(rows);
    let mut filter_dicts = StringViewBuilder::with_capacity(rows);
    let mut for_i64s = Vec::with_capacity(rows);
    let mut for_i64_nulls = MutableBitmap::with_capacity(rows);
    let mut for_decs = Vec::with_capacity(rows);
    let mut for_dec_nulls = MutableBitmap::with_capacity(rows);
    let mut for_u64s = Vec::with_capacity(rows);
    let mut dict_strs = StringViewBuilder::with_capacity(rows);
    let mut dict_decs = Vec::with_capacity(rows);
    let mut fsst_strs = StringViewBuilder::with_capacity(rows);
    let mut plain_f64s = Vec::with_capacity(rows);
    let mut plain_f64_nulls = MutableBitmap::with_capacity(rows);
    let mut plain_bools = MutableBitmap::with_capacity(rows);
    let mut plain_bool_nulls = MutableBitmap::with_capacity(rows);
    let mut const_i64s = Vec::with_capacity(rows);

    for i in 0..rows {
        filter_keys.push((i % 100) as i32);
        filter_dicts
            .try_append_str(match i % 3 {
                0 => "MAIL",
                1 => "SHIP",
                _ => "AIR",
            })
            .unwrap();
        let is_valid = i % 7 != 0;
        for_i64_nulls.push(is_valid);
        for_i64s.push(10_000 + ((i * 37) % 50_000) as i64);
        for_dec_nulls.push(i % 11 != 0);
        for_decs.push(i128::from(100_000 + ((i * 19) % 90_000) as i64));
        for_u64s.push(1_000_000 + ((i * 13) % 40_000) as u64);
        if i % 9 == 0 {
            dict_strs.append_null();
        } else {
            dict_strs
                .try_append_str(match i % 4 {
                    0 => "URGENT",
                    1 => "HIGH",
                    2 => "MEDIUM",
                    _ => "LOW",
                })
                .unwrap();
        }
        dict_decs.push(i128::from((i % 11) as i64));
        if i % 13 == 0 {
            fsst_strs.append_null();
        } else if i % 5 == 0 {
            fsst_strs.try_append_str("tiny").unwrap();
        } else if i % 17 == 0 {
            fsst_strs
                .try_append_str(&format!("café résumé special order comment #{i:05}"))
                .unwrap();
        } else {
            fsst_strs
                .try_append_str(&format!(
                    "furiously regular packages wake carefully along special requests #{i:05}"
                ))
                .unwrap();
        }
        plain_f64_nulls.push(i % 5 != 0);
        plain_f64s.push((i as f64) * 1.25 + 0.5);
        plain_bool_nulls.push(i % 6 != 0);
        plain_bools.push(i % 2 == 0);
        const_i64s.push(42);
    }

    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int32 {
                values: AlignedBuffer::from_slice(&filter_keys),
                nulls: None,
            }),
            Vector::Flat(filter_dicts.finish()),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&for_i64s),
                nulls: Some(for_i64_nulls.freeze()),
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&for_decs),
                precision: 15,
                scale: 2,
                nulls: Some(for_dec_nulls.freeze()),
            }),
            Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(&for_u64s),
                nulls: None,
            }),
            Vector::Flat(dict_strs.finish()),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&dict_decs),
                precision: 15,
                scale: 2,
                nulls: None,
            }),
            Vector::Flat(fsst_strs.finish()),
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&plain_f64s),
                nulls: Some(plain_f64_nulls.freeze()),
            }),
            Vector::Flat(FlatVector::Boolean {
                values: plain_bools.freeze(),
                nulls: Some(plain_bool_nulls.freeze()),
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&const_i64s),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    write_single(&path, &schema, std::slice::from_ref(&batch));

    let db = inspect(&path);
    let src = db.open_table("mixed");
    // ~1.3% selectivity across two predicates (filter_key < 4 AND filter_dict = 'MAIL'),
    // projecting BOTH a filter column (`filter_dict`) and every payload encoding.
    let f1 = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "filter_key".into(),
            data_type: DataType::Int32,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int32(4))),
        data_type: DataType::Boolean,
    };
    let f2 = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "filter_dict".into(),
            data_type: DataType::Utf8,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Utf8("MAIL".into()))),
        data_type: DataType::Boolean,
    };
    let proj: Vec<usize> = (1..schema.len()).collect();
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&proj),
            &[f1, f2],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut out_batches = Vec::new();
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            assert!(
                b.selection.is_none(),
                "sparse selective decode should emit dense batches directly"
            );
            out_batches.push(b);
            Ok(true)
        })
        .unwrap();
    }
    let expected_indices: Vec<usize> = (0..rows)
        .filter(|&i| filter_keys[i] < 4 && i % 3 == 0)
        .collect();
    let mut actual_row = 0usize;
    for b in &out_batches {
        for r in 0..b.num_rows {
            let src_idx = expected_indices[actual_row];
            for (out_c, &src_c) in proj.iter().enumerate() {
                assert_eq!(
                    b.column(out_c).get_scalar(r),
                    batch.column(src_c).get_scalar(src_idx),
                    "mismatch at filtered row {actual_row} (src={src_idx}) col={src_c}"
                );
            }
            actual_row += 1;
        }
    }
    assert_eq!(actual_row, expected_indices.len());
}

#[test]
fn fsst_zero_alloc_deserialize_and_direct_like_not_like_pushdown() {
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fsst_like.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_comment", DataType::Utf8, true),
    ]));
    let rows = 4_500usize;
    let mut keys = Vec::with_capacity(rows);
    let mut comments = StringViewBuilder::with_capacity(rows);
    let mut expected_like = Vec::new();
    let mut expected_not_like = Vec::new();
    for i in 0..rows {
        let k = (i as i64) + 1;
        keys.push(k);
        if i % 29 == 0 {
            comments.append_null();
        } else if i % 17 == 0 {
            let s = format!("unusual special pending requests for order #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_like.push(k);
        } else if i % 23 == 0 {
            let s = format!("café special naïve requests #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_like.push(k);
        } else if i % 31 == 0 {
            comments.try_append_str("short").unwrap();
            expected_not_like.push(k);
        } else {
            let s = format!("regularly slyly ironic accounts wake carefully #{i:05}");
            comments.try_append_str(&s).unwrap();
            expected_not_like.push(k);
        }
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            }),
            Vector::Flat(comments.finish()),
        ],
    )
    .unwrap();
    write_single(&path, &schema, &[batch]);

    let db = inspect(&path);
    let src = db.open_table("orders");
    let col_expr = || Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "o_comment".into(),
        data_type: DataType::Utf8,
    };

    // Unprojected LIKE '%special%requests%' hits eval_fsst_like_page (negated=false).
    let like = Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            col_expr(),
            Expr::Literal(ScalarValue::Utf8("%special%requests%".into())),
        ],
        data_type: DataType::Boolean,
    };
    // Unprojected NOT LIKE '%special%requests%' (Q13 pattern) hits eval_fsst_like_page.
    let not_like = Expr::UnaryExpr {
        op: goose_ir::UnaryOp::Not,
        expr: Box::new(like.clone()),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            &[not_like],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut got_not_like = Vec::new();
    for m in &morsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_not_like.push(v);
                }
            }
        }
    }
    assert_eq!(got_not_like, expected_not_like);

    let (morsels_like, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            std::slice::from_ref(&like),
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut got_like = Vec::new();
    for m in &morsels_like {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_like.push(v);
                }
            }
        }
    }
    assert_eq!(got_like, expected_like);

    // Projected LIKE '%special%requests%' verifies full decode + residual evaluation parity.
    let (morsels_proj, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0, 1]),
            &[like],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut got_proj = Vec::new();
    for m in &morsels_proj {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_proj.push(v);
                }
            }
        }
    }
    assert_eq!(got_proj, expected_like);

    // Direct FsstTable::deserialize roundtrip without encoder tables: encode_one +
    // eval_fsst_eq_page and invalid UTF-8 corruption rejection.
    let samples: Vec<&[u8]> = (0..128)
        .map(|i| {
            if i % 2 == 0 {
                b"regularly slyly ironic accounts wake carefully".as_slice()
            } else {
                b"unusual special pending requests for order".as_slice()
            }
        })
        .collect();
    let trained = fsst::FsstTable::train(&samples).expect("FSST train");
    let raw_tbl = trained.serialize();
    let deser = fsst::FsstTable::deserialize(&raw_tbl).expect("FSST deserialize");
    let mut body = Vec::new();
    let rows_in = [
        b"unusual special pending requests for order".as_slice(),
        b"regularly slyly ironic accounts wake carefully".as_slice(),
    ];
    goose_format::test_utils::encode_utf8_fsst_rows(
        rows_in.len(),
        |i| Some(rows_in[i]),
        &trained,
        &mut body,
    );
    let mut tmp = Vec::new();
    let eq_sel = goose_lakehouse::test_utils::goose_db::codec::eval_fsst_eq_page(
        goose_lakehouse::test_utils::goose_db::codec::FsstPageRef {
            body: &body,
            num_rows: rows_in.len(),
            nulls: None,
            initial_active: None,
            fsst: &deser,
        },
        rows_in[0],
        &mut tmp,
    )
    .unwrap();
    assert!(eq_sel.is_selected(0));
    assert!(!eq_sel.is_selected(1));

    // Invalid UTF-8 bytes encoded in FSST must return DataCorruption on decode & LIKE.
    let mut bad_body = Vec::new();
    let bad_rows = [b"\xFF\xFEinvalid".as_slice()];
    goose_format::test_utils::encode_utf8_fsst_rows(
        1,
        |i| Some(bad_rows[i]),
        &trained,
        &mut bad_body,
    );
    let err = goose_lakehouse::test_utils::goose_db::codec::decode_utf8_fsst_to_vector(
        &bad_body, 1, None, &deser, &mut tmp,
    )
    .expect_err("invalid UTF-8 must error");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    let mut scratch = PageDecodeScratch::new();
    let like_err = goose_lakehouse::test_utils::goose_db::codec::eval_fsst_like_page(
        goose_lakehouse::test_utils::goose_db::codec::FsstPageRef {
            body: &bad_body,
            num_rows: 1,
            nulls: None,
            initial_active: None,
            fsst: &deser,
        },
        "%invalid%",
        false,
        &mut scratch,
    )
    .expect_err("invalid UTF-8 in LIKE must error");
    assert_eq!(like_err.code, ErrorCode::DataCorruption);
}

#[test]
fn sub_stripe_page_morsels_preserve_exact_rows_metrics_and_bounds() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("sub_stripe.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    // 65,536 rows = 1 stripe of 16 aligned 4,096-row pages.
    let rows = 65_536usize;
    let keys: Vec<i64> = (0..rows as i64).collect();
    let mut tags = StringViewBuilder::with_capacity(rows);
    for i in 0..rows {
        tags.try_append_str(&format!("row-payload-{i:06}-alpha"))
            .unwrap();
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&keys),
                nulls: None,
            }),
            Vector::Flat(tags.finish()),
        ],
    )
    .unwrap();
    write_single(&path, &schema, std::slice::from_ref(&batch));

    let db = inspect(&path);
    // 1. Unfiltered 8-driver scan splits the 16-page stripe across drivers with exact rows &
    //    non-double-counted `total_pages`, and suppresses `replayable_integer_bounds`.
    let src_1 = db.open_table("items");
    let (m1, _) = src_1
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS).with_drivers(1),
        )
        .unwrap();
    assert_eq!(m1.len(), 1);
    assert!(src_1.replayable_integer_bounds(&m1[0], 0).is_some());

    let src_1_unfiltered = db.open_table("items");
    let (m1_u, _) = src_1_unfiltered
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS).with_drivers(1),
        )
        .unwrap();
    for m in &m1_u {
        let _ = src_1_unfiltered.read_morsel(m, READ_BATCH_ROWS).unwrap();
    }
    let bytes_1_unfiltered = src_1_unfiltered.scan_metrics().bytes_read;

    let src_8 = db.open_table("items");
    let (m8, _) = src_8
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS).with_drivers(8),
        )
        .unwrap();
    assert!(
        m8.len() >= 8,
        "expected sub-stripe splitting for 8 drivers, got {} morsels",
        m8.len()
    );
    for m in &m8 {
        assert!(
            src_8.replayable_integer_bounds(m, 0).is_none(),
            "sub-stripe morsels must not report overlapping stripe integer bounds"
        );
    }
    let mut got_keys = Vec::with_capacity(rows);
    let mut got_len_sum = 0usize;
    for m in &m8 {
        for b in src_8.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_keys.push(v);
                }
                if let ScalarValue::Utf8(s) = b.column(1).get_scalar(r) {
                    got_len_sum += s.len();
                }
            }
        }
    }
    assert_eq!(got_keys, keys);
    assert_eq!(got_len_sum, rows * "row-payload-000000-alpha".len());
    assert_eq!(src_8.scan_metrics().total_pages, 16);
    assert!(
        src_8.scan_metrics().bytes_read <= bytes_1_unfiltered,
        "sub-stripe morsels must share stripe metadata without I/O amplification: 8d={} > 1d={}",
        src_8.scan_metrics().bytes_read,
        bytes_1_unfiltered
    );
    // Verify the last sibling morsel clears `SharedStripeMeta` eagerly so prefetched column
    // buffers are released before the full scan's morsel vector drops.
    if let Some(gm) = m8[0].downcast_custom::<GooseMorsel>()
        && let Some(shared) = gm.shared_meta()
    {
        assert_eq!(shared.remaining_morsels.load(Ordering::Acquire), 0);
        assert!(
            shared.cols.lock().iter().all(|slot| slot.is_none()),
            "SharedStripeMeta should release cached columns once all sibling morsels finish"
        );
    }

    // 2. Filtered range scan (`k < 10_000`) splits and preserves exact rows & pruned_pages.
    let range_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(10_000))),
        data_type: DataType::Boolean,
    };
    let src_f1 = db.open_table("items");
    let (mf1, _) = src_f1
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(
                None,
                std::slice::from_ref(&range_pred),
                READ_BATCH_ROWS,
            )
            .with_drivers(1),
        )
        .unwrap();
    let mut rows_f1 = 0usize;
    for m in &mf1 {
        for b in src_f1.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            rows_f1 += b.active_rows();
        }
    }
    let src_f8 = db.open_table("items");
    let (mf8, _) = src_f8
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(
                None,
                std::slice::from_ref(&range_pred),
                READ_BATCH_ROWS,
            )
            .with_drivers(8),
        )
        .unwrap();
    assert!(mf8.len() >= 8);
    let mut got_f8 = Vec::new();
    for m in &mf8 {
        for b in src_f8.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                if let ScalarValue::Int64(v) = b.column(0).get_scalar(r) {
                    got_f8.push(v);
                }
            }
        }
    }
    assert_eq!(rows_f1, 10_000);
    assert_eq!(got_f8, (0..10_000i64).collect::<Vec<_>>());
    assert_eq!(src_f8.scan_metrics().total_pages, 16);
    assert_eq!(
        src_f8.scan_metrics().pruned_pages,
        src_f1.scan_metrics().pruned_pages
    );
    assert!(
        src_f8.scan_metrics().bytes_read <= src_f1.scan_metrics().bytes_read,
        "filtered sub-stripe morsels must not amplify metadata reads: 8d={} > 1d={}",
        src_f8.scan_metrics().bytes_read,
        src_f1.scan_metrics().bytes_read
    );

    // 3. Single-stripe equality point lookup stays 1 morsel even with 8 drivers.
    let eq_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(12_345))),
        data_type: DataType::Boolean,
    };
    let src_eq = db.open_table("items");
    let (meq, _) = src_eq
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[eq_pred], READ_BATCH_ROWS).with_drivers(8),
        )
        .unwrap();
    assert_eq!(
        meq.len(),
        1,
        "single-stripe equality point lookup should not multiply metadata reads across drivers"
    );
}

#[test]
fn plain_bytes_zero_copy_owned_and_selective_decode_handles_utf8_nulls_and_corruption() {
    use goose_ir::BinaryOp;
    use goose_vector::BinaryViewBuilder;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("strings.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("fixed_ascii", DataType::Utf8, false),
        Field::new("fixed_inline", DataType::Utf8, false),
        Field::new("var_utf8", DataType::Utf8, false),
        Field::new("nullable_utf8", DataType::Utf8, true),
        Field::new("bin_col", DataType::Binary, true),
    ]));

    // Exceeds MAX_DICT_CARD (4096) so every string/binary column encodes as Plain + Zstd.
    let rows = 10_000usize;
    let ids: Vec<i64> = (0..rows as i64).collect();
    let mut fixed_ascii = StringViewBuilder::with_capacity(rows);
    let mut fixed_inline = StringViewBuilder::with_capacity(rows);
    let mut var_utf8 = StringViewBuilder::with_capacity(rows);
    let mut nullable_utf8 = StringViewBuilder::with_capacity(rows);
    let mut bin_col = BinaryViewBuilder::with_capacity(rows);

    let mut exp_fixed_ascii = Vec::with_capacity(rows);
    let mut exp_fixed_inline = Vec::with_capacity(rows);
    let mut exp_var_utf8 = Vec::with_capacity(rows);
    let mut exp_nullable_utf8 = Vec::with_capacity(rows);
    let mut exp_bin = Vec::with_capacity(rows);

    for i in 0..rows {
        let fa = format!("Clerk#{i:09}"); // fixed 15 bytes (> INLINE_MAX)
        let fi = format!("K{i:06}"); // fixed 7 bytes (<= INLINE_MAX)
        let vu = if i % 3 == 0 {
            format!("short-{i}")
        } else if i % 3 == 1 {
            format!("日本語-café-🚀-row-{i:06}-payload")
        } else {
            format!("ascii-long-comment-row-{i:06}-extra-text")
        };
        fixed_ascii.try_append_str(&fa).unwrap();
        fixed_inline.try_append_str(&fi).unwrap();
        var_utf8.try_append_str(&vu).unwrap();
        exp_fixed_ascii.push(fa);
        exp_fixed_inline.push(fi);
        exp_var_utf8.push(vu);

        if i % 7 == 0 {
            nullable_utf8.append_null();
            exp_nullable_utf8.push(None);
            bin_col.append_null();
            exp_bin.push(None);
        } else {
            let nu = format!("über-nullable-row-{i:05}");
            nullable_utf8.try_append_str(&nu).unwrap();
            exp_nullable_utf8.push(Some(nu));
            let b = vec![
                (i & 0xff) as u8,
                0xff,
                0xfe,
                0x00,
                ((i >> 8) & 0xff) as u8,
                1,
                2,
                3,
                4,
                5,
                6,
                7,
                8,
                9,
            ];
            bin_col.try_append(&b).unwrap();
            exp_bin.push(Some(b));
        }
    }

    let batch = RowVector::new_with_rows(
        schema.clone(),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: ids.into(),
                nulls: None,
            }),
            Vector::Flat(fixed_ascii.finish()),
            Vector::Flat(fixed_inline.finish()),
            Vector::Flat(var_utf8.finish()),
            Vector::Flat(nullable_utf8.finish()),
            Vector::Flat(bin_col.finish()),
        ],
        rows,
    )
    .unwrap();

    write_single(&path, &schema, &[batch]);

    // 1. Full scan exercises zero-copy `decode_v2_plain_bytes_owned` + pooled `V2StripeDecomp`.
    let db = inspect(&path);
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut seen = 0usize;
    for m in &morsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            for r in 0..b.num_rows {
                let idx = seen;
                assert_eq!(
                    b.column(1).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_ascii[idx].clone())
                );
                assert_eq!(
                    b.column(2).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_inline[idx].clone())
                );
                assert_eq!(
                    b.column(3).get_scalar(r),
                    ScalarValue::Utf8(exp_var_utf8[idx].clone())
                );
                match &exp_nullable_utf8[idx] {
                    Some(s) => assert_eq!(b.column(4).get_scalar(r), ScalarValue::Utf8(s.clone())),
                    None => assert!(b.column(4).is_null(r)),
                }
                match &exp_bin[idx] {
                    Some(v) => {
                        assert_eq!(b.column(5).get_scalar(r), ScalarValue::Binary(v.clone()))
                    }
                    None => assert!(b.column(5).is_null(r)),
                }
                seen += 1;
            }
        }
    }
    assert_eq!(seen, rows);

    // 2. Sparse (<25%) filtered scan exercises `decode_plain_bytes_selected_to_vector`.
    let sparse_pred = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(250))),
        data_type: DataType::Boolean,
    };
    let (fmorsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[sparse_pred],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut sparse_seen = 0usize;
    for m in &fmorsels {
        for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
            let b = b.compact();
            for r in 0..b.num_rows {
                let ScalarValue::Int64(id) = b.column(0).get_scalar(r) else {
                    panic!("expected Int64 id");
                };
                let idx = id as usize;
                assert_eq!(
                    b.column(1).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_ascii[idx].clone())
                );
                assert_eq!(
                    b.column(2).get_scalar(r),
                    ScalarValue::Utf8(exp_fixed_inline[idx].clone())
                );
                assert_eq!(
                    b.column(3).get_scalar(r),
                    ScalarValue::Utf8(exp_var_utf8[idx].clone())
                );
                match &exp_nullable_utf8[idx] {
                    Some(s) => assert_eq!(b.column(4).get_scalar(r), ScalarValue::Utf8(s.clone())),
                    None => assert!(b.column(4).is_null(r)),
                }
                match &exp_bin[idx] {
                    Some(v) => {
                        assert_eq!(b.column(5).get_scalar(r), ScalarValue::Binary(v.clone()))
                    }
                    None => assert!(b.column(5).is_null(r)),
                }
                sparse_seen += 1;
            }
        }
    }
    assert_eq!(sparse_seen, 250);

    // 3. Whole-page valid UTF-8 whose row boundary splits a multi-byte char must be rejected.
    // "é" is [0xC3, 0xA9]; split into two 1-byte rows [0xC3] and [0xA9].
    let mut bad_raw = Vec::new();
    bad_raw.push(0u8); // null header: no nulls
    bad_raw.extend_from_slice(&1u32.to_le_bytes()); // min_l = 1
    bad_raw.push(0u8); // bw = 0 (fixed length 1)
    bad_raw.extend_from_slice("é".as_bytes());
    let mut scratch = PageDecodeScratch::new();
    let err = decode_plain_bytes_owned(bad_raw, 2, &DataType::Utf8, &mut scratch).unwrap_err();
    assert!(
        err.to_string().contains("Invalid UTF-8"),
        "expected split multi-byte UTF-8 rejection, got: {err}"
    );
}

#[test]
fn ndv_exact_parity_and_sorted_stripe_binary_search_pruning() {
    use goose_ir::BinaryOp;
    use goose_ir::stats::Estimate;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    // 1. Single-stripe small dimension table: unique Int64 reports Upper(25), unique Utf8 reports
    //    None (matching Parquet without HLL Capped(24,25) undercount), and low-cardinality column
    //    reports Exact(5).
    let dir = tempfile::tempdir().unwrap();
    let dim_path = dir.path().join("dim.goose");
    let dim_schema = Arc::new(Schema::new(vec![
        Field::new("n_key", DataType::Int64, false),
        Field::new("n_name", DataType::Utf8, false),
        Field::new("n_region", DataType::Utf8, false),
    ]));
    let mut names = StringViewBuilder::with_capacity(25);
    let mut regions = StringViewBuilder::with_capacity(25);
    for i in 0..25 {
        names.try_append_str(&format!("NATION_{i:02}")).unwrap();
        regions
            .try_append_str(&format!("REGION_{}", i % 5))
            .unwrap();
    }
    let dim_batch = RowVector::new_with_rows(
        dim_schema.clone(),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: (0..25i64).collect::<Vec<_>>().into(),
                nulls: None,
            }),
            Vector::Flat(names.finish()),
            Vector::Flat(regions.finish()),
        ],
        25,
    )
    .unwrap();
    write_single(&dim_path, &dim_schema, &[dim_batch]);
    let dim_src = inspect(&dim_path).open_table("nation");
    assert!(
        matches!(
            dim_src.distinct_estimate("n_key"),
            Some(Estimate::Upper { limit: 25, .. })
        ),
        "expected Upper(25) for unique n_key, got {:?}",
        dim_src.distinct_estimate("n_key")
    );
    assert!(
        dim_src.distinct_estimate("n_name").is_none(),
        "expected None for unique non-dict string n_name, got {:?}",
        dim_src.distinct_estimate("n_name")
    );
    assert!(
        matches!(
            dim_src.distinct_estimate("n_region"),
            Some(Estimate::Exact { value: 5, .. })
        ),
        "expected Exact(5) for single-stripe dict n_region, got {:?}",
        dim_src.distinct_estimate("n_region")
    );

    // 2. Multi-stripe table (12 stripes): sorted key with boundary-shared value, full-domain FK,
    //    and near-unique string column.
    let fact_path = dir.path().join("fact.goose");
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("fk", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let num_stripes = 12usize;
    let rows_per_stripe = 1_000usize;
    let mut fact_batches = Vec::with_capacity(num_stripes);
    for s in 0..num_stripes {
        // Deliberately overlap the boundary value `s * 1000` between stripe s-1 and stripe s.
        let mut ks = Vec::with_capacity(rows_per_stripe);
        let mut fks = Vec::with_capacity(rows_per_stripe);
        let mut tags = StringViewBuilder::with_capacity(rows_per_stripe);
        for r in 0..rows_per_stripe {
            let k = if r == 0 && s > 0 {
                (s * rows_per_stripe - 1) as i64
            } else {
                (s * rows_per_stripe + r) as i64
            };
            ks.push(k);
            fks.push((r % 25) as i64);
            tags.try_append_str(&format!("unique-payload-{s:02}-{r:04}"))
                .unwrap();
        }
        let b = RowVector::new_with_rows(
            fact_schema.clone(),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: ks.into(),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: fks.into(),
                    nulls: None,
                }),
                Vector::Flat(tags.finish()),
            ],
            rows_per_stripe,
        )
        .unwrap();
        fact_batches.push(b);
    }
    write_multi_stripe(
        &fact_path,
        &fact_schema,
        &fact_batches,
        GooseWriteOptions::default(),
    );

    let fact_src = inspect(&fact_path).open_table("fact");
    // Multi-stripe FK in 0..25 reports Exact(25) or Capped(25,25); near-unique string returns None.
    assert!(
        matches!(
            fact_src.distinct_estimate("fk"),
            Some(
                Estimate::Exact { value: 25, .. }
                    | Estimate::Capped {
                        point: 25,
                        limit: 25,
                        ..
                    }
            )
        ),
        "expected Exact(25) or Capped(25,25) for full-span multi-stripe fk, got {:?}",
        fact_src.distinct_estimate("fk")
    );
    assert!(
        fact_src.distinct_estimate("tag").is_none(),
        "expected None for near-unique multi-stripe string tag, got {:?}",
        fact_src.distinct_estimate("tag")
    );
    assert!(
        fact_src.sorted_stripe_bounds(0).is_some(),
        "expected SortedStripeBounds for monotonic key column k"
    );
    assert!(
        fact_src.sorted_stripe_bounds(1).is_none(),
        "expected no SortedStripeBounds for unsorted cyclic fk column"
    );

    let k_col = || {
        Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "k".into(),
            data_type: DataType::Int64,
        })
    };
    let count_rows = |filters: &[Expr]| -> (usize, usize) {
        let src = inspect(&fact_path).open_table("fact");
        let (ms, stats) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(&[0]),
                filters,
                READ_BATCH_ROWS,
            ))
            .unwrap();
        let mut rows = 0usize;
        for m in &ms {
            for b in src.read_morsel(m, READ_BATCH_ROWS).unwrap() {
                rows += b.active_rows();
            }
        }
        (rows, stats.pruned_files)
    };

    // Interior point lookup: hits exactly 1 stripe, prunes 11.
    let eq_mid = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(5_500))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_mid]), (1, 11));

    // Boundary-shared key (appears as last row of stripe 2 AND first row of stripe 3):
    // binary search must retain BOTH stripes and return 2 matching rows.
    let eq_boundary = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(2_999))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_boundary]), (2, 10));

    // Out-of-range point lookup & contradictory predicates prune all 12 stripes in O(log S).
    let eq_oob = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(999_999))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[eq_oob]), (0, 12));

    let gt_500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(500))),
        data_type: DataType::Boolean,
    };
    let lt_400 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(400))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[gt_500, lt_400]), (0, 12));

    // Range lookup spanning 2 stripes.
    let ge_4500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::GtEq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(4_500))),
        data_type: DataType::Boolean,
    };
    let lt_5500 = Expr::BinaryExpr {
        left: k_col(),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(5_500))),
        data_type: DataType::Boolean,
    };
    assert_eq!(count_rows(&[ge_4500, lt_5500]), (1_000, 10));
}

#[test]
fn persisted_length_ranges_prune_stripes_and_pages_before_offsets_dict_or_payload_io() {
    use goose_ir::BinaryOp;
    use goose_ir::ColumnProjection;
    use goose_ir::Expr;
    use goose_ir::ScanField;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("length_prune.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("d", DataType::Utf8, true),
    ]);

    // Write 2 stripes with 2 pages each (page_rows = 64):
    // - Stripe 0:
    //   - page 0: short multibyte UTF-8 ("é" = 2B/1C, "中" = 3B/1C, NULL on i%8==0)
    //   - page 1: medium ASCII ("m" * 20 = 20B/20C)
    // - Stripe 1:
    //   - page 0: long ASCII ("z" * 80 = 80B/80C — >64B truncates PageMinMax::Bytes)
    //   - page 1: all NULL
    let make_stripe = |id_base: i64, p0: Vec<ScalarValue>, p1: Vec<ScalarValue>| {
        let mut s_vals = p0;
        s_vals.extend(p1);
        let ids: Vec<ScalarValue> = (0..s_vals.len())
            .map(|i| ScalarValue::Int64(id_base + i as i64))
            .collect();
        // Low-cardinality dictionary column `d`: stripe 0 has 1-char "a"/"b", stripe 1 has 10-char.
        let d_vals: Vec<ScalarValue> = (0..s_vals.len())
            .map(|i| {
                if id_base == 0 {
                    ScalarValue::Utf8(if i % 2 == 0 { "a" } else { "b" }.into())
                } else {
                    ScalarValue::Utf8(
                        if i % 2 == 0 {
                            "0123456789"
                        } else {
                            "abcdefghij"
                        }
                        .into(),
                    )
                }
            })
            .collect();
        batch(&schema, &[ids, s_vals, d_vals])
    };

    let s0_p0: Vec<ScalarValue> = (0..64)
        .map(|i| {
            if i % 8 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8("é".into()) // 2 bytes, 1 char
            } else {
                ScalarValue::Utf8("中".into()) // 3 bytes, 1 char
            }
        })
        .collect();
    let s0_p1: Vec<ScalarValue> = (0..64)
        .map(|i| ScalarValue::Utf8(format!("{:020}", i))) // 20 bytes, 20 chars
        .collect();
    let s1_p0: Vec<ScalarValue> = (0..64)
        .map(|i| ScalarValue::Utf8(format!("{:080}", i))) // 80 bytes, 80 chars
        .collect();
    let s1_p1: Vec<ScalarValue> = vec![ScalarValue::Null(DataType::Utf8); 64];

    let b0 = make_stripe(0, s0_p0, s0_p1);
    let b1 = make_stripe(128, s1_p0, s1_p1);
    let opts = GooseWriteOptions {
        page_rows: Some(64),
        ..GooseWriteOptions::default()
    };
    write_multi_stripe(&path, &schema, &[b0, b1], opts);

    let db = inspect(&path);
    let run_len_query =
        |src: &GooseTableSource, col_idx: usize, proj: ColumnProjection, pred: Expr| {
            let sf = ScanField {
                col: col_idx,
                projection: proj,
                id: goose_ir::next_column_id(),
            };
            let derived_name = sf
                .projection
                .field_for(src.schema().field(col_idx), "t", sf.id)
                .unwrap()
                .name;
            let filter = match &pred {
                Expr::BinaryExpr { op, right, .. } => Expr::BinaryExpr {
                    left: Box::new(goose_ir::col(&derived_name)),
                    op: *op,
                    right: right.clone(),
                    data_type: DataType::Boolean,
                },
                other => other.clone(),
            };
            let scan_fields = [
                ScanField {
                    col: 0,
                    projection: ColumnProjection::Full,
                    id: goose_ir::next_column_id(),
                },
                sf,
            ];
            let req = goose_vector::ScanPlanRequest::new(None, std::slice::from_ref(&filter), 4096)
                .with_scan_fields(Some(&scan_fields));
            let (morsels, stats) = src.plan_morsels(req).unwrap();
            let rows: usize = morsels
                .iter()
                .flat_map(|m| src.read_morsel(m, 4096).unwrap())
                .map(|b| b.active_rows())
                .sum();
            (rows, stats, src.scan_metrics())
        };

    // 1. Disjoint stripe & page gap query: CharLen = 50 matches 0 rows across both stripes! Stripe
    //    0 pruned via cached PGI1/stripe bounds, Stripe 1 pruned via cached PGI1 -> 0 bytes I/O!
    let src_gap = db.open_table("t");
    let (rows, stats, metrics) = run_len_query(
        &src_gap,
        1,
        ColumnProjection::CharLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(50))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows, 0);
    assert_eq!(stats.pruned_files, 2);
    assert_eq!(metrics.stripes_pruned_by_length, 2);
    assert_eq!(metrics.bytes_read, 0);

    // 2. Multibyte UTF-8 ByteLen vs CharLen differential soundness: "é" (2B/1C, 24 rows) and "中"
    //    (3B/1C, 32 rows) -> 56 rows have CharLen = 1, 0 have CharLen = 2, and 24 rows have ByteLen
    //    = 2!
    let src_char1 = db.open_table("t");
    let (rows, _, metrics) = run_len_query(
        &src_char1,
        1,
        ColumnProjection::CharLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(1))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows, 56);
    assert_eq!(metrics.stripes_pruned_by_length, 1); // stripe 1 pruned at stripe level!
    assert!(metrics.pages_pruned_by_length >= 3); // stripe 1 (2 pages) + stripe 0 page 1!

    let src_char2 = db.open_table("t");
    let (rows, _, metrics) = run_len_query(
        &src_char2,
        1,
        ColumnProjection::CharLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(2))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows, 0);
    assert_eq!(metrics.bytes_read, 0);

    let src_byte2 = db.open_table("t");
    let (rows, _, _) = run_len_query(
        &src_byte2,
        1,
        ColumnProjection::ByteLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(2))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows, 24); // "é" is 2 bytes, 1 char (32 even rows minus 8 i%8==0 nulls = 24)!

    // 3. Dictionary column `d`: CharLen = 10 prunes stripe 0 with zero dict/payload I/O!
    let src_dict = db.open_table("t");
    let (rows, _, metrics) = run_len_query(
        &src_dict,
        2,
        ColumnProjection::CharLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(10))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows, 128);
    assert_eq!(metrics.stripes_pruned_by_length, 1);

    // 4. Full-column `s = ''` prunes both stripes (even stripe 1 whose >64B PageMinMax is
    //    truncated!)
    let src_empty = db.open_table("t");
    let filter_empty = goose_ir::col("s").eq(Expr::Literal(ScalarValue::Utf8(String::new())));
    let (morsels, stats) = src_empty
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            &[filter_empty],
            4096,
        ))
        .unwrap();
    assert!(morsels.is_empty());
    assert_eq!(stats.pruned_files, 2);
    assert_eq!(src_empty.scan_metrics().bytes_read, 0);

    // 5. Old-file fallback (strip `goose.length_stats.v1` from footer) returns exact same rows.
    let old_path = dir.path().join("length_prune_old.goose");
    std::fs::copy(&path, &old_path).unwrap();
    rewrite_v3_footer(&old_path, |_| {});
    let old_src = inspect(&old_path).open_table("t");
    let (rows_old, _, _) = run_len_query(
        &old_src,
        1,
        ColumnProjection::ByteLen,
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col("x")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int32(2))),
            data_type: DataType::Boolean,
        },
    );
    assert_eq!(rows_old, 24);
}
