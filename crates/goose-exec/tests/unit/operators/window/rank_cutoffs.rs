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

use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::test_utils::operators::window::WindowKeys;
use goose_exec::test_utils::operators::window::rank_cutoffs::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Vector;

fn filter(
    batch: RowVector,
    expr: &WindowExpr,
    k: usize,
    pool: Option<&Arc<MemoryPool>>,
    state: &mut Option<Box<PartitionCutoffs>>,
) -> exn::Result<RowVector, ExecError> {
    filter_compiled(batch, expr, &WindowKeys::default(), k, pool, state)
}

#[test]
fn previous_batches_keep_ties_new_partitions_nulls_and_selected_rows() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("category", DataType::Utf8, true),
        Field::new("score", DataType::Decimal(12, 2), true),
    ]));
    let batch = |values: &[(Option<&str>, Option<i128>)]| {
        let keys = values
            .iter()
            .map(|(k, _)| {
                k.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                    ScalarValue::Utf8(s.to_owned())
                })
            })
            .collect::<Vec<_>>();
        let scores = values
            .iter()
            .map(|(_, s)| {
                s.map_or(ScalarValue::Null(DataType::Decimal(12, 2)), |n| {
                    ScalarValue::Decimal128(n, 12, 2)
                })
            })
            .collect::<Vec<_>>();
        RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &keys).unwrap(),
                Vector::from_scalars(&DataType::Decimal(12, 2), &scores).unwrap(),
            ],
        )
        .unwrap()
    };
    let rank = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("category")],
        order_by: vec![SortExpr::new(col("score"), false, true)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let pool = MemoryPool::new(1 << 20);
    let mut state = None;
    let first = batch(&[
        (Some("a"), Some(10)),
        (Some("a"), Some(9)),
        (Some("a"), Some(999)),
        (None, Some(7)),
        (None, Some(6)),
    ])
    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
        true, true, false, true, true,
    ])));
    assert_eq!(
        filter(first, &rank, 2, Some(&pool), &mut state)
            .unwrap()
            .active_rows(),
        4
    );
    let next = batch(&[
        (Some("a"), Some(8)),
        (Some("a"), Some(9)),
        (Some("b"), Some(-90)),
        (None, Some(5)),
        (None, Some(6)),
        (Some("a"), None),
        (Some("a long partition name"), Some(-99)),
    ]);
    let expected = next.take(&[1, 2, 4, 5, 6]);
    let out = filter(next.clone(), &rank, 2, Some(&pool), &mut state).unwrap();
    let rows = |b: &RowVector| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>();
    assert_eq!(rows(&out), rows(&expected));
    drop(state);
    assert_eq!(pool.reserved_bytes(), 0);
    let mut no_state = None;
    let small_pool = MemoryPool::new(1);
    assert_eq!(
        rows(&filter(next.clone(), &rank, 2, Some(&small_pool), &mut no_state).unwrap()),
        rows(&next)
    );
    assert!(no_state.is_none());
}

#[test]
fn colliding_short_views_do_not_share_cutoffs() {
    let mut state = PartitionCutoffs::new(None, 1).unwrap();
    // Equal lengths and identical four-byte prefixes select one home bucket.
    for i in 0..PROBES + 1 {
        let key = StringView::new_inline(format!("same{i}").as_bytes());
        assert!(state.keep(&key, 100 - i as i128, 1));
        for s in &mut state.slots {
            s.boundary.publish(1);
        }
    }
    for i in 0..PROBES {
        let key = StringView::new_inline(format!("same{i}").as_bytes());
        assert!(state.keep(&key, 100 - i as i128, 1));
        assert!(!state.keep(&key, 99 - i as i128, 1));
    }
    assert!(state.keep(&StringView::new_inline(b"same4"), -100, 1));
}

#[test]
fn dictionary_and_constant_partition_columns_filter_rows_identically_to_flat() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("category", DataType::Utf8, true),
        Field::new("score", DataType::Decimal(12, 2), true),
    ]));
    let dict_labels = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("Sports".into()),
                ScalarValue::Utf8("Books".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("a very long out of line category".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let mk_scores = |vals: &[Option<i128>]| {
        Vector::from_scalars(
            &DataType::Decimal(12, 2),
            &vals
                .iter()
                .map(|v| {
                    v.map_or(ScalarValue::Null(DataType::Decimal(12, 2)), |n| {
                        ScalarValue::Decimal128(n, 12, 2)
                    })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let rank = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("category")],
        order_by: vec![SortExpr::new(col("score"), false, true)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let pool = MemoryPool::new(1 << 20);
    let mut dict_state = None;
    let mut flat_state = None;

    // First batch seeds top-2 cutoffs for "Sports" (100, 90) and NULL (70, 60 via inner & outer
    // NULL).
    let first_dict = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 0, 2, 0]),
                values: Arc::clone(&dict_labels),
                nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
            }),
            mk_scores(&[Some(100), Some(90), Some(70), Some(60)]),
        ],
    )
    .unwrap();
    let first_flat = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(first_dict.column(0).to_flat()),
            first_dict.column(1).clone(),
        ],
    )
    .unwrap();
    assert_eq!(
        filter(first_dict, &rank, 2, Some(&pool), &mut dict_state)
            .unwrap()
            .active_rows(),
        4
    );
    assert_eq!(
        filter(first_flat, &rank, 2, Some(&pool), &mut flat_state)
            .unwrap()
            .active_rows(),
        4
    );

    // Second batch: strictly worse "Sports" (50) and NULL (40 inner, 30 outer) MUST be dropped,
    // while ties (90, 60), unseen partition "Books" (-10), NULL score, and out-of-line label
    // stay.
    let next_dict = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Dictionary(goose_vector::DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 0, 1, 2, 0, 2, 0, 3]),
                values: Arc::clone(&dict_labels),
                nulls: Some(Bitmap::from_bools(&[
                    true, true, true, true, false, true, true, true,
                ])),
            }),
            mk_scores(&[
                Some(50),
                Some(90),
                Some(-10),
                Some(40),
                Some(30),
                Some(60),
                None,
                Some(-99),
            ]),
        ],
    )
    .unwrap();
    let next_flat = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(next_dict.column(0).to_flat()),
            next_dict.column(1).clone(),
        ],
    )
    .unwrap();
    let out_dict = filter(next_dict.clone(), &rank, 2, Some(&pool), &mut dict_state).unwrap();
    let out_flat = filter(next_flat, &rank, 2, Some(&pool), &mut flat_state).unwrap();
    let rows = |b: &RowVector| b.active_indices().map(|r| b.get_row(r)).collect::<Vec<_>>();
    assert_eq!(
        out_dict.active_rows(),
        5,
        "Dictionary partition column must actively filter strictly worse rows"
    );
    assert_eq!(rows(&out_dict), rows(&out_flat));

    // Constant NULL batch (e.g. rollup grand-total level) must also filter strictly worse rows.
    let const_null = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::new_constant(ScalarValue::Null(DataType::Utf8), 3),
            mk_scores(&[Some(10), Some(60), Some(80)]),
        ],
    )
    .unwrap();
    let out_null = filter(const_null, &rank, 2, Some(&pool), &mut dict_state).unwrap();
    assert_eq!(out_null.active_rows(), 2);

    drop((dict_state, flat_state));
    assert_eq!(pool.reserved_bytes(), 0);
}
