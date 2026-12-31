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
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::goose_db::GooseFile;
use goose_lakehouse::goose_db::GooseWriteOptions;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::test_utils::goose_db::scan::cursor::WIDE_DECIMAL_RADIX;
use goose_lakehouse::test_utils::goose_db::scan::with_goose_delete_positions;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::unit::goose_db::batch;
use crate::unit::goose_db::inspect;
use crate::unit::goose_db::write_multi_stripe;

#[test]
fn roaring64_deletion_vectors_skip_deleted_pages_and_mask_pushed_aggregates_and_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("dv_test.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Decimal(15, 2), false),
    ]);
    let n = 10_000usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let vals: Vec<i128> = (0..n as i128).map(|i| (i + 1) * 100).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&ids),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&vals),
                precision: 15,
                scale: 2,
                nulls: None,
            }),
        ],
    )
    .unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        &[batch],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let db =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 4096))
        .unwrap();

    // Delete the entire first 4096-row page plus every 7th row in the remaining pages.
    let mut dv = roaring::RoaringTreemap::new();
    for r in 0..4096u64 {
        dv.insert(r);
    }
    for r in 4096..n as u64 {
        if r % 7 == 0 {
            dv.insert(r);
        }
    }
    let dv = Arc::new(dv);
    let mut expected_count = 0u64;
    let mut expected_sum = 0i128;
    for (r, &v) in vals.iter().enumerate() {
        if !dv.contains(r as u64) {
            expected_count += 1;
            expected_sum += v;
        }
    }

    // 1. Row-scan cursor with DV
    let mut live_rows = 0usize;
    let mut row_sum = 0i128;
    for m in &morsels {
        let dm = with_goose_delete_positions(m, Arc::clone(&dv)).unwrap();
        let mut cur = src
            .open_morsel_cursor(&dm, 1024, usize::MAX)
            .unwrap()
            .expect("goose cursor");
        loop {
            match cur.poll_next_batch().unwrap() {
                MorselPoll::Done => break,
                MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                MorselPoll::Batch(b) => {
                    let c = b.compact();
                    live_rows += c.num_rows;
                    for r in 0..c.num_rows {
                        let ScalarValue::Decimal128(v, _, _) = c.columns[1].get_scalar(r) else {
                            unreachable!()
                        };
                        row_sum += v;
                    }
                }
            }
        }
    }
    assert_eq!(live_rows as u64, expected_count);
    assert_eq!(row_sum, expected_sum);

    // 2. Pushed-aggregate cursor (`COUNT(*)`, `SUM(v)`) with DV
    let partial_schema = Arc::new(Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_cnt", DataType::Int64, false),
        Field::new("sum_lo", DataType::Decimal(38, 2), false),
        Field::new("sum_hi", DataType::Decimal(38, 0), false),
    ]));
    let aggs = [
        ScanAggSpec {
            op: ScanAggOp::CountStar,
            state_kind: ScanAggStateKind::CountI64,
        },
        ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 1 },
            state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
        },
    ];
    let mut agg_cnt = 0i64;
    let mut agg_sum = 0i128;
    for m in &morsels {
        let dm = with_goose_delete_positions(m, Arc::clone(&dv))
            .unwrap()
            .with_pushed_aggregates(&aggs, Arc::clone(&partial_schema))
            .expect("pushed agg morsel");
        let mut cur = src
            .open_morsel_cursor(&dm, 1024, usize::MAX)
            .unwrap()
            .expect("goose cursor");
        loop {
            match cur.poll_next_batch().unwrap() {
                MorselPoll::Done => break,
                MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
                MorselPoll::Batch(b) => {
                    let c = b.compact();
                    for r in 0..c.num_rows {
                        let ScalarValue::Int64(k) = c.columns[0].get_scalar(r) else {
                            unreachable!()
                        };
                        let ScalarValue::Decimal128(lo, _, _) = c.columns[2].get_scalar(r) else {
                            unreachable!()
                        };
                        let ScalarValue::Decimal128(hi, _, _) = c.columns[3].get_scalar(r) else {
                            unreachable!()
                        };
                        agg_cnt += k;
                        agg_sum += hi * WIDE_DECIMAL_RADIX + lo;
                    }
                }
            }
        }
    }
    assert_eq!(agg_cnt as u64, expected_count);
    assert_eq!(agg_sum, expected_sum);
}

fn drain(cur: &mut Box<dyn MorselBatchCursor>) -> Vec<RowVector> {
    let mut out = Vec::new();
    loop {
        match cur.poll_next_batch().unwrap() {
            MorselPoll::Done => return out,
            MorselPoll::PendingIo { .. } => panic!("local cursor must not pend"),
            MorselPoll::Batch(b) => out.push(b.compact()),
        }
    }
}

fn decimal_at(v: &Vector, r: usize) -> i128 {
    let ScalarValue::Decimal128(x, _, _) = v.get_scalar(r) else {
        unreachable!()
    };
    x
}

#[test]
fn pushed_products_carry_across_pages_before_cancellation() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("sum.goose");
    let ty = DataType::Decimal(18, 0);
    let schema = Schema::new(vec![
        Field::new("a", ty.clone(), false),
        Field::new("b", ty.clone(), false),
    ]);
    let k = 999_999_999_999_999_999_i128;
    let column = |split| {
        let values: Vec<_> = (0..8192)
            .map(|i| ScalarValue::Decimal128(if i < split { k } else { -k }, 18, 0))
            .collect();
        Vector::from_scalars(&ty, &values).unwrap()
    };
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column(8192), column(4096)]).unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        &[batch],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let db =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 8192))
        .unwrap();
    let spec = ScanAggSpec {
        op: ScanAggOp::SumAdjustedProduct {
            left_slot: 0,
            right_slot: 1,
            right_adj: None,
        },
        state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 0 },
    };
    let partial = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("lo", DataType::Decimal(38, 0), false),
        Field::new("hi", DataType::Decimal(38, 0), false),
    ]));
    let (mut total, mut low, mut high) = (0, 0, 0);
    for m in morsels {
        let m = with_goose_delete_positions(&m, Arc::new([8191].into_iter().collect())).unwrap();
        let m = m
            .with_pushed_aggregates(std::slice::from_ref(&spec), partial.clone())
            .unwrap();
        let mut cursor = src
            .open_morsel_cursor(&m, 512, usize::MAX)
            .unwrap()
            .unwrap();
        for b in drain(&mut cursor) {
            let ScalarValue::Int64(n) = b.column(0).get_scalar(0) else {
                unreachable!()
            };
            total += n;
            low += decimal_at(b.column(1), 0);
            high += decimal_at(b.column(2), 0);
        }
    }
    // Equal positive and negative halves cancel except for the deleted final row.
    assert_eq!(high * WIDE_DECIMAL_RADIX + low, k * k);
    assert_eq!(total, 8191);
}

#[test]
fn filter_column_feeding_projection_or_pushed_aggregate_is_read_once() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("q06.goose");
    let schema = Schema::new(vec![
        Field::new("price", DataType::Decimal(15, 2), false),
        Field::new("discount", DataType::Decimal(15, 2), true),
    ]);
    let n = 3 * 4096 + 700;
    let prices: Vec<i128> = (0..n as i128).map(|i| 90_000 + (i * 37) % 10_000).collect();
    let discounts: Vec<i128> = (0..n as i128).map(|i| i % 11).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 13 != 4).collect();
    let decimal = |values: &[i128], nulls| {
        Vector::Flat(FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(values),
            precision: 15,
            scale: 2,
            nulls,
        })
    };
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            decimal(&prices, None),
            decimal(&discounts, Some(goose_vector::Bitmap::from_bools(&valid))),
        ],
    )
    .unwrap();
    GooseFile::write_batches(
        &path,
        &schema,
        &[batch],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let db =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();

    // `discount BETWEEN 0.05 AND 0.07` keeps part of every page, so no page is certified.
    let filter = goose_ir::Expr::Between {
        expr: Box::new(goose_ir::col("discount")),
        negated: false,
        low: Box::new(goose_ir::Expr::Literal(ScalarValue::Decimal128(5, 15, 2))),
        high: Box::new(goose_ir::Expr::Literal(ScalarValue::Decimal128(7, 15, 2))),
    };
    let kept: Vec<usize> = (0..n)
        .filter(|&i| valid[i] && (5..=7).contains(&discounts[i]))
        .collect();
    let wide = |scale| {
        [
            Field::new("cnt", DataType::Int64, false),
            Field::new("lo", DataType::Decimal(38, scale), false),
            Field::new("hi", DataType::Decimal(38, 0), false),
        ]
    };
    let run_agg = |projection: &[usize], aggs: &[ScanAggSpec], scales: &[i8]| {
        let src = db.open_table("t");
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                Some(projection),
                std::slice::from_ref(&filter),
                4096,
            ))
            .unwrap();
        let partial = Arc::new(Schema::new(
            scales.iter().flat_map(|&s| wide(s)).collect::<Vec<_>>(),
        ));
        let mut sums = vec![0i128; aggs.len()];
        for m in &morsels {
            let pm = m
                .with_pushed_aggregates(aggs, Arc::clone(&partial))
                .expect("pushed aggregate morsel");
            let mut cur = src
                .open_morsel_cursor(&pm, 1024, usize::MAX)
                .unwrap()
                .unwrap();
            for b in drain(&mut cur) {
                for (agg_i, sum) in sums.iter_mut().enumerate() {
                    let lo = decimal_at(&b.columns[agg_i * 3 + 1], 0);
                    let hi = decimal_at(&b.columns[agg_i * 3 + 2], 0);
                    *sum += hi * WIDE_DECIMAL_RADIX + lo;
                }
            }
        }
        (sums, src.scan_metrics().bytes_read)
    };

    // `SUM(price * discount)` and `SUM(discount)` reuse the pages the filter stage read.
    let (sums, agg_bytes) = run_agg(
        &[0, 1],
        &[
            ScanAggSpec {
                op: ScanAggOp::SumAdjustedProduct {
                    left_slot: 0,
                    right_slot: 1,
                    right_adj: None,
                },
                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 4 },
            },
            ScanAggSpec {
                op: ScanAggOp::SumCol { output_slot: 1 },
                state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
            },
        ],
        &[4, 2],
    );
    let product: i128 = kept.iter().map(|&i| prices[i] * discounts[i]).sum();
    let discount_sum: i128 = kept.iter().map(|&i| discounts[i]).sum();
    assert_eq!(sums, [product, discount_sum]);

    // The same scan with `discount` as a pure filter column reads its pages exactly once.
    let (price_sum, filter_only_bytes) = run_agg(
        &[0],
        &[ScanAggSpec {
            op: ScanAggOp::SumCol { output_slot: 0 },
            state_kind: ScanAggStateKind::WideDecimalSum3 { scale: 2 },
        }],
        &[2],
    );
    assert_eq!(price_sum, [kept.iter().map(|&i| prices[i]).sum::<i128>()]);
    assert_eq!(agg_bytes, filter_only_bytes);

    // A projected filter column keeps the filter-stage selection and decodes each page once.
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0, 1]),
            std::slice::from_ref(&filter),
            4096,
        ))
        .unwrap();
    let mut rows = Vec::new();
    for m in &morsels {
        let mut cur = src
            .open_morsel_cursor(m, 1024, usize::MAX)
            .unwrap()
            .unwrap();
        for b in drain(&mut cur) {
            for r in 0..b.num_rows {
                rows.push((decimal_at(&b.columns[0], r), decimal_at(&b.columns[1], r)));
            }
        }
    }
    let expected: Vec<(i128, i128)> = kept.iter().map(|&i| (prices[i], discounts[i])).collect();
    assert_eq!(rows, expected);
    assert_eq!(src.scan_metrics().bytes_read, filter_only_bytes);
}

#[test]
fn multi_page_utf8_dict_scan_shares_dict_arc_across_pages_and_decodes_small_large_dict_and_fsst() {
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::StringViewBuilder;

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("shared_dict_pages.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("flag", DataType::Utf8, false),
        Field::new("big_tag", DataType::Utf8, false),
        Field::new("comment", DataType::Utf8, false),
    ]);

    // 20,000 rows in one stripe = 5 pages (4 x 4096 + 3616):
    // - `flag`: 3 distinct short strings (serialized dict << 4096 B, lock-free local decode)
    // - `big_tag`: 240 distinct 32-byte strings (serialized dict > 4096 B, decoded_cache path)
    // - `comment`: unique per-row repetitive phrases (FSST encoding path, lock-free deserialize)
    let n = 20_000usize;
    let ids: Vec<i64> = (0..n as i64).collect();
    let flags_vocab = ["A", "N", "R"];
    let big_vocab: Vec<String> = (0..240)
        .map(|k| format!("category_tag_bucket_{k:04}_payload_v1"))
        .collect();

    let mut flag_b = StringViewBuilder::with_capacity(n);
    let mut big_b = StringViewBuilder::with_capacity(n);
    let mut comment_b = StringViewBuilder::with_capacity(n);
    for i in 0..n {
        flag_b.append_str(flags_vocab[i % flags_vocab.len()]);
        big_b.append_str(&big_vocab[i % big_vocab.len()]);
        comment_b.append_str(&format!(
            "order delivery note for customer region_{:02} item_{i:06} confirmed",
            i % 17
        ));
    }
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&ids),
                nulls: None,
            }),
            Vector::Flat(flag_b.finish()),
            Vector::Flat(big_b.finish()),
            Vector::Flat(comment_b.finish()),
        ],
    )
    .unwrap();
    let opts = GooseWriteOptions {
        stripe_rows: Some(n),
        ..GooseWriteOptions::default()
    };
    GooseFile::write_batches(&path, &schema, &[batch], opts, SinkWriteMode::Overwrite).unwrap();

    let db =
        GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap();
    let drain_batches = |src: &dyn TableSource, filters: &[goose_ir::Expr]| -> Vec<RowVector> {
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, filters, 4096))
            .unwrap();
        let mut out = Vec::new();
        for m in &morsels {
            let mut cur = src
                .open_morsel_cursor(m, 4096, usize::MAX)
                .unwrap()
                .unwrap();
            loop {
                match cur.poll_next_batch().unwrap() {
                    MorselPoll::Batch(b) => out.push(b),
                    MorselPoll::PendingIo { .. } => panic!("local scan must not pend"),
                    MorselPoll::Done => break,
                }
            }
        }
        out
    };

    // 1. Unfiltered multi-page scan: every page shares the exact same Arc<FlatVector> per dict col.
    let src = db.open_table("t");
    let batches = drain_batches(&src, &[]);
    assert!(batches.len() >= 4, "expected multi-page scan batches");
    let mut first_flag_arc: Option<Arc<FlatVector>> = None;
    let mut first_big_arc: Option<Arc<FlatVector>> = None;
    let mut seen_rows = 0usize;
    for b in &batches {
        let Vector::Dictionary(d_flag) = &b.columns[1] else {
            panic!("expected DictionaryVector for small Utf8 dict column `flag`");
        };
        let Vector::Dictionary(d_big) = &b.columns[2] else {
            panic!("expected DictionaryVector for large Utf8 dict column `big_tag`");
        };
        match &first_flag_arc {
            Some(prev) => assert!(
                Arc::ptr_eq(prev, &d_flag.values),
                "flag pages within a stripe must share one Arc<FlatVector>"
            ),
            None => first_flag_arc = Some(Arc::clone(&d_flag.values)),
        }
        match &first_big_arc {
            Some(prev) => assert!(
                Arc::ptr_eq(prev, &d_big.values),
                "big_tag pages within a stripe must share one Arc<FlatVector>"
            ),
            None => first_big_arc = Some(Arc::clone(&d_big.values)),
        }
        for r in 0..b.num_rows {
            let idx = seen_rows + r;
            assert_eq!(b.columns[0].get_scalar(r), ScalarValue::Int64(idx as i64));
            assert_eq!(
                b.columns[1].get_scalar(r),
                ScalarValue::Utf8(flags_vocab[idx % flags_vocab.len()].into())
            );
            assert_eq!(
                b.columns[2].get_scalar(r),
                ScalarValue::Utf8(big_vocab[idx % big_vocab.len()].clone())
            );
            assert_eq!(
                b.columns[3].get_scalar(r),
                ScalarValue::Utf8(format!(
                    "order delivery note for customer region_{:02} item_{idx:06} confirmed",
                    idx % 17
                ))
            );
        }
        seen_rows += b.num_rows;
    }
    assert_eq!(seen_rows, n);

    // 2. Filtered scan on `flag` (filter-stage eval_v2_page_predicates) preserves shared Arc across
    //    pages and decodes exact rows on both small dict, large dict, and FSST columns.
    let src2 = db.open_table("t");
    let filtered = drain_batches(&src2, &[col("flag").eq(lit("R"))]);
    assert!(filtered.len() >= 4, "expected multi-page filtered batches");
    let mut filter_flag_arc: Option<Arc<FlatVector>> = None;
    let mut filter_big_arc: Option<Arc<FlatVector>> = None;
    let mut filtered_rows = 0usize;
    for b in &filtered {
        if let Vector::Dictionary(d_flag) = &b.columns[1] {
            match &filter_flag_arc {
                Some(prev) => assert!(Arc::ptr_eq(prev, &d_flag.values)),
                None => filter_flag_arc = Some(Arc::clone(&d_flag.values)),
            }
        }
        if let Vector::Dictionary(d_big) = &b.columns[2] {
            match &filter_big_arc {
                Some(prev) => assert!(Arc::ptr_eq(prev, &d_big.values)),
                None => filter_big_arc = Some(Arc::clone(&d_big.values)),
            }
        }
        for r in 0..b.num_rows {
            if b.selection.as_ref().is_some_and(|s| !s.is_selected(r)) {
                continue;
            }
            let ScalarValue::Int64(id) = b.columns[0].get_scalar(r) else {
                panic!("expected Int64 id");
            };
            let idx = id as usize;
            assert_eq!(idx % 3, 2);
            assert_eq!(b.columns[1].get_scalar(r), ScalarValue::Utf8("R".into()));
            assert_eq!(
                b.columns[2].get_scalar(r),
                ScalarValue::Utf8(big_vocab[idx % big_vocab.len()].clone())
            );
            filtered_rows += 1;
        }
    }
    assert_eq!(filtered_rows, (0..n).filter(|i| i % 3 == 2).count());
    assert!(filter_flag_arc.is_some());
    assert!(filter_big_arc.is_some());
}

#[test]
fn pushed_min_max_length_sub_column_aggregates_use_pgi1_metadata_and_fall_back_on_filters_or_deletes()
 {
    use goose_ir::ColumnProjection;
    use goose_ir::ScanField;
    use goose_vector::ScanAggOp;
    use goose_vector::ScanAggSpec;
    use goose_vector::ScanAggStateKind;
    use roaring::RoaringTreemap;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("pushed_len_agg.goose");
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
        Field::new("d", DataType::Utf8, true),
    ]);

    let rows_s = [
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8("é".into()),           // 2B / 1C
        ScalarValue::Utf8("中文😀".into()),      // 10B / 3C
        ScalarValue::Utf8("abcdef".into()),      // 6B / 6C
        ScalarValue::Utf8("".into()),            // 0B / 0C
        ScalarValue::Utf8("hello world".into()), // 11B / 11C
    ];
    // Repeat to 128 rows across 2 pages (page_rows = 64).
    let n = 128usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let s_col: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i == 0 {
                ScalarValue::Utf8("".into()) // sole 0-len row at row 0 (for delete test!)
            } else if i == 1 {
                ScalarValue::Utf8("é".into()) // 2B / 1C
            } else if i == 65 {
                ScalarValue::Utf8("中文😀".repeat(5)) // 50B / 15C
            } else {
                rows_s[1 + (i % (rows_s.len() - 1))].clone()
            }
        })
        .collect();
    // Dictionary column `d`: 3 distinct values of lengths 2, 4, 9.
    let d_col: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(
                match i % 3 {
                    0 => "ab",
                    1 => "éé", // 4B / 2C
                    _ => "123456789",
                }
                .into(),
            )
        })
        .collect();
    let b = batch(&schema, &[ids, s_col.clone(), d_col]);
    write_multi_stripe(
        &path,
        &schema,
        &[b],
        GooseWriteOptions {
            page_rows: Some(64),
            ..GooseWriteOptions::default()
        },
    );

    let db = inspect(&path);
    let scan_fields = [
        ScanField {
            col: 1,
            projection: ColumnProjection::ByteLen,
            id: goose_ir::next_column_id(),
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: goose_ir::next_column_id(),
        },
        ScanField {
            col: 2,
            projection: ColumnProjection::CharLen,
            id: goose_ir::next_column_id(),
        },
    ];
    let aggs = [
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 0 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MaxCol { output_slot: 0 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 1 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MaxCol { output_slot: 1 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 2 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MaxCol { output_slot: 2 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
    ];
    let partial = Arc::new(Schema::new(vec![
        Field::new("min_b", DataType::Int32, true),
        Field::new("max_b", DataType::Int32, true),
        Field::new("min_c", DataType::Int32, true),
        Field::new("max_c", DataType::Int32, true),
        Field::new("min_d", DataType::Int32, true),
        Field::new("max_d", DataType::Int32, true),
    ]));

    // 1. Unfiltered pushed MIN/MAX on ByteLen & CharLen (split-offsets + DictBitPack): 100%
    //    answered from cached PGI1 LengthRange with ZERO offsets/dict/payload bytes read!
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 4096)
                .with_scan_fields(Some(&scan_fields)),
        )
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let pm = morsels[0]
        .with_pushed_aggregates(&aggs, Arc::clone(&partial))
        .expect("length sub-column pushed agg");
    let mut cur = src
        .open_morsel_cursor(&pm, 1024, usize::MAX)
        .unwrap()
        .unwrap();
    let batches = drain(&mut cur);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].get_row(0),
        vec![
            ScalarValue::Int32(0),  // min_b ("")
            ScalarValue::Int32(50), // max_b ("中文😀"*5)
            ScalarValue::Int32(0),  // min_c ("")
            ScalarValue::Int32(15), // max_c ("中文😀"*5)
            ScalarValue::Int32(2),  // min_d ("ab" / "éé" both 2 chars)
            ScalarValue::Int32(9),  // max_d ("123456789")
        ]
    );
    assert_eq!(src.scan_metrics().bytes_read, 0);

    // 2. Filtered pushed MIN/MAX (id >= 64 excludes row 0..63, keeps page 1 only) falls back
    //    cleanly.
    let src_f = db.open_table("t");
    let filter = col("id").gte(lit(64i64));
    let (morsels_f, _) = src_f
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[filter], 4096)
                .with_scan_fields(Some(&scan_fields)),
        )
        .unwrap();
    let pm_f = morsels_f[0]
        .with_pushed_aggregates(&aggs, Arc::clone(&partial))
        .expect("filtered length sub-column pushed agg");
    let mut cur_f = src_f
        .open_morsel_cursor(&pm_f, 1024, usize::MAX)
        .unwrap()
        .unwrap();
    let batches_f = drain(&mut cur_f);
    assert_eq!(batches_f.len(), 1);
    let expected_p1: Vec<&str> = s_col[64..]
        .iter()
        .filter_map(|v| match v {
            ScalarValue::Utf8(s) => Some(s.as_str()),
            _ => None,
        })
        .collect();
    let exp_min_b = expected_p1.iter().map(|s| s.len() as i32).min().unwrap();
    let exp_max_b = expected_p1.iter().map(|s| s.len() as i32).max().unwrap();
    let exp_min_c = expected_p1
        .iter()
        .map(|s| s.chars().count() as i32)
        .min()
        .unwrap();
    let exp_max_c = expected_p1
        .iter()
        .map(|s| s.chars().count() as i32)
        .max()
        .unwrap();
    assert_eq!(
        batches_f[0].get_row(0)[0..4],
        [
            ScalarValue::Int32(exp_min_b),
            ScalarValue::Int32(exp_max_b),
            ScalarValue::Int32(exp_min_c),
            ScalarValue::Int32(exp_max_c),
        ]
    );

    // 3. Deletion vector deleting row 0 (and all other "" rows) forces fallback and raises
    //    min_b/min_c!
    let mut deleted = RoaringTreemap::new();
    for (i, v) in s_col.iter().enumerate() {
        if matches!(v, ScalarValue::Utf8(s) if s.is_empty()) {
            deleted.insert(i as u64);
        }
    }
    let src_del = db.open_table("t");
    let (morsels_d, _) = src_del
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], 4096)
                .with_scan_fields(Some(&scan_fields)),
        )
        .unwrap();
    let pm_d = morsels_d[0]
        .with_pushed_aggregates(&aggs, Arc::clone(&partial))
        .unwrap();
    let pm_d = with_goose_delete_positions(&pm_d, Arc::new(deleted)).unwrap();
    let mut cur_d = src_del
        .open_morsel_cursor(&pm_d, 1024, usize::MAX)
        .unwrap()
        .unwrap();
    let batches_d = drain(&mut cur_d);
    assert_eq!(batches_d[0].get_row(0)[0], ScalarValue::Int32(2)); // "é" is now min byte len!
    assert_eq!(batches_d[0].get_row(0)[2], ScalarValue::Int32(1)); // "é" is now min char len!
}
