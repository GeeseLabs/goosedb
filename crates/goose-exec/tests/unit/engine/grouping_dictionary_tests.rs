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

use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;

use super::rollup::UnifiedRollupInput;
use super::*;
use crate::operators::hash_agg::decode_dict_column;

#[test]
fn dictionary_parallelism_uses_independent_columns_for_long_labels() {
    let text = |s: &str| {
        Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(s.to_owned())]).unwrap()
    };
    let short = text("north");
    let long = text("an out-of-line string");
    let rows = PARALLEL_ENCODE_MIN_ROWS;
    let split =
        |n, drivers, cols: &[&Vector]| split_dictionary_rows(n, drivers, cols.iter().copied());
    assert!(!split(rows - 1, 4, &[&short]));
    assert!(!split(rows, 1, &[&long]));
    assert!(split(rows, 4, &[&long]));
    assert!(split(rows, 4, &[&short, &short]));
    assert!(!split(rows, 4, &[&short, &long]));
    assert!(!split(2 * rows - 1, 4, &[&long, &long]));
    assert!(split(2 * rows, 4, &[&long, &long]));
    assert!(split(2 * rows, 2, &[&short, &long, &long]));
}

#[test]
fn decoded_batches_share_labels_and_preserve_values_through_disk_spill() {
    use goose_ir::Field;

    let long = ScalarValue::Utf8("z".repeat(8192));
    let text = [
        long,
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Utf8(String::new()),
    ];
    let input = Vector::from_scalars(&DataType::Utf8, &text).unwrap();
    let codes = [
        ScalarValue::UInt8(0),
        ScalarValue::Null(DataType::UInt8),
        ScalarValue::UInt8(1),
    ];
    let schema = Schema::new(vec![
        Field::new("label", DataType::Utf8, true),
        Field::new("sum", DataType::Int64, false),
    ]);
    let mut id_schema = schema.clone();
    id_schema.fields[0].data_type = DataType::UInt8;
    let id_schema = Arc::new(id_schema);
    let config = goose_exec::ExecutionConfig::default();
    let catalog = Default::default();
    let rows = 126;
    let mut first_charge = 0;
    for batches in [1, 2, 12] {
        let pool = goose_exec::MemoryPool::new(64 << 10);
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            )));
        let metrics = OperatorMetrics::new_arc();
        let encoded = encode(&input, 2, false, Some(pool.clone())).unwrap();
        assert_eq!(encoded.code_type, DataType::UInt8);
        let mut dictionaries = vec![GroupDictionary {
            input_slot: 0,
            group_slot: 0,
            code_type: encoded.code_type,
            description: String::new(),
            labels: encoded.labels,
            _reservation: encoded.reservation,
        }];
        let batch = |index: usize| {
            let ids: Vec<_> = codes.iter().cycle().take(rows).cloned().collect();
            let sums: Vec<_> = (index * rows..(index + 1) * rows)
                .map(|i| ScalarValue::Int64(i as i64))
                .collect();
            RowVector::new_with_rows(
                id_schema.clone(),
                vec![
                    Vector::from_scalars(&DataType::UInt8, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &sums).unwrap(),
                ],
                rows,
            )
            .unwrap()
        };
        let stream = BatchStream::from_references((0..batches).map(batch).collect());
        let output = decode_all(&mut dictionaries, stream, &schema, &ctx, &metrics).unwrap();
        drop(dictionaries);
        let charged = pool.reserved_bytes();
        if batches == 1 {
            first_charge = charged;
        } else if batches == 2 {
            // A second copy of the 8 KiB label alone would exceed this delta.
            assert!((first_charge + 1..first_charge + 8192).contains(&charged));
        }
        assert_eq!(metrics.snapshot().spilled_bytes > 0, batches == 12);
        let mut count = 0;
        while let Some(batch) = output.next_batch().unwrap() {
            assert_eq!(batch.schema.as_ref(), &schema);
            for i in batch.active_indices() {
                assert_eq!(batch.columns[0].get_scalar(i), text[count % text.len()]);
                assert_eq!(
                    batch.columns[1].get_scalar(i),
                    ScalarValue::Int64(count as i64)
                );
                count += 1;
            }
        }
        assert_eq!(count, rows * batches);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn preserves_nulls_and_full_string_equality_under_a_distinct_limit() {
    let labels = [
        "shared prefix alpha",
        "shared prefix beta",
        "",
        "shared prefix alpha",
    ];
    let mut rows: Vec<_> = labels
        .iter()
        .map(|s| ScalarValue::Utf8((*s).into()))
        .collect();
    rows.insert(1, ScalarValue::Null(DataType::Utf8));
    let input = Vector::from_scalars(&DataType::Utf8, &rows).unwrap();
    let pool = goose_exec::MemoryPool::new(1 << 20);
    assert!(encode(&input, 2, false, Some(pool.clone())).is_none());
    assert_eq!(pool.reserved_bytes(), 0);
    let encoded = encode(&input, 3, false, Some(pool.clone())).unwrap();
    assert_eq!(encoded.code_type, DataType::UInt8);
    assert_eq!(encoded.labels.len(), 3);
    let decoded = decode_dict_column(&encoded.codes, &Arc::new(encoded.labels)).unwrap();
    for (i, value) in rows.into_iter().enumerate() {
        assert_eq!(decoded.get_scalar(i), value);
    }
    drop(encoded.reservation);
    assert_eq!(pool.reserved_bytes(), 0);
    let tight = goose_exec::MemoryPool::new(1);
    assert!(encode(&input, 3, false, Some(tight.clone())).is_none());
    assert_eq!(tight.reserved_bytes(), 0);
    let short = Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("abc".into())]).unwrap();
    assert!(encode(&short, 1, true, None).is_none());
    let inline =
        Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8("Electronics".into())]).unwrap();
    assert!(encode(&inline, 1, false, None).is_none());
    let encoded_inline = encode(&inline, 1, true, Some(pool.clone())).unwrap();
    assert_eq!(encoded_inline.code_type, DataType::UInt8);
    drop(encoded_inline.reservation);
    assert_eq!(pool.reserved_bytes(), 0);
    // 257 distinct values must select UInt16 rather than truncating to UInt8.
    let wide: Vec<_> = (0..257)
        .map(|i| ScalarValue::Utf8(format!("category-{i:04}")))
        .collect();
    let wide_vec = Vector::from_scalars(&DataType::Utf8, &wide).unwrap();
    let encoded_wide = encode(&wide_vec, 257, true, Some(pool.clone())).unwrap();
    assert_eq!(encoded_wide.code_type, DataType::UInt16);
    let decoded_wide =
        decode_dict_column(&encoded_wide.codes, &Arc::new(encoded_wide.labels)).unwrap();
    for (i, value) in wide.into_iter().enumerate() {
        assert_eq!(decoded_wide.get_scalar(i), value);
    }
    drop(encoded_wide.reservation);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn flat_dictionary_and_constant_inputs_encode_identically() {
    use goose_vector::AlignedBuffer;

    fn assert_encoded_eq(a: &EncodedColumn, b: &EncodedColumn) {
        assert_eq!(a.code_type, b.code_type);
        assert_eq!(a.codes.len(), b.codes.len());
        for i in 0..a.codes.len() {
            assert_eq!(
                a.codes.get_scalar(i),
                b.codes.get_scalar(i),
                "code mismatch at row {i}"
            );
        }
        assert_eq!(a.labels.len(), b.labels.len());
        for i in 0..a.labels.len() {
            assert_eq!(
                a.labels.get_scalar(i),
                b.labels.get_scalar(i),
                "label mismatch at entry {i}"
            );
        }
    }

    let pool = goose_exec::MemoryPool::new(4 << 20);

    // 1. Dictionary with duplicate entries, inner NULL, outer NULL (with OOB index), and an
    //    unreferenced long out-of-line entry.
    let dict_values = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("ought".into()),
                ScalarValue::Utf8("able".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("ought".into()), // duplicate label in dictionary
                ScalarValue::Utf8("unreferenced_very_long_out_of_line_string".into()),
                ScalarValue::Utf8("bar".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let logical_rows = vec![
        ScalarValue::Utf8("ought".into()),
        ScalarValue::Null(DataType::Utf8), // outer NULL
        ScalarValue::Utf8("able".into()),
        ScalarValue::Null(DataType::Utf8), // inner NULL
        ScalarValue::Utf8("ought".into()), // via duplicate dict entry 3
        ScalarValue::Utf8("bar".into()),
        ScalarValue::Utf8("able".into()),
    ];
    let flat = Vector::from_scalars(&DataType::Utf8, &logical_rows).unwrap();
    let mut outer_nulls = MutableBitmap::with_capacity(logical_rows.len());
    for i in 0..logical_rows.len() {
        outer_nulls.push(i != 1);
    }
    let dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&[0u32, 999_999, 1, 2, 3, 5, 1]),
        values: Arc::clone(&dict_values),
        nulls: Some(outer_nulls.freeze()),
    });

    // Unreferenced out-of-line entry must not trigger encoding when allow_inline=false.
    assert!(encode(&flat, 8, false, Some(pool.clone())).is_none());
    assert!(encode(&dict, 8, false, Some(pool.clone())).is_none());
    assert_eq!(pool.reserved_bytes(), 0);

    // With allow_inline=true, Flat and Dictionary must produce identical codes and labels.
    let enc_flat = encode(&flat, 8, true, Some(pool.clone())).unwrap();
    let enc_dict = encode(&dict, 8, true, Some(pool.clone())).unwrap();
    assert_encoded_eq(&enc_flat, &enc_dict);
    assert_eq!(enc_dict.code_type, DataType::UInt8);
    assert_eq!(enc_dict.labels.len(), 3);
    drop((enc_flat, enc_dict));
    assert_eq!(pool.reserved_bytes(), 0);

    // Distinct limit exceeded must reject both identically and release reservation.
    assert!(encode(&flat, 2, true, Some(pool.clone())).is_none());
    assert!(encode(&dict, 2, true, Some(pool.clone())).is_none());
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. Dictionary with >256 distinct out-of-line values (UInt16 narrowing) + no inner nulls.
    let wide_labels: Vec<_> = (0..260)
        .map(|i| ScalarValue::Utf8(format!("wide_out_of_line_label_{i:04}")))
        .collect();
    let wide_dict_vals = Arc::new(
        Vector::from_scalars(&DataType::Utf8, &wide_labels)
            .unwrap()
            .to_flat(),
    );
    let wide_indices: Vec<u32> = (0..520).map(|i| (i % 260) as u32).collect();
    let wide_logical: Vec<_> = wide_indices
        .iter()
        .map(|&i| wide_labels[i as usize].clone())
        .collect();
    let wide_flat = Vector::from_scalars(&DataType::Utf8, &wide_logical).unwrap();
    let wide_dict = Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&wide_indices),
        values: wide_dict_vals,
        nulls: None,
    });
    let enc_wf = encode(&wide_flat, 300, false, Some(pool.clone())).unwrap();
    let enc_wd = encode(&wide_dict, 300, false, Some(pool.clone())).unwrap();
    assert_encoded_eq(&enc_wf, &enc_wd);
    assert_eq!(enc_wd.code_type, DataType::UInt16);
    drop((enc_wf, enc_wd));
    assert_eq!(pool.reserved_bytes(), 0);

    // 3. Constant vs Flat vs 1-entry Dictionary (inline >3B "Unknown" and out-of-line).
    for (text, allow_inline, expected_some) in [
        ("Unknown", true, true),
        ("Unknown", false, false),
        ("abc", true, false),
        ("out_of_line_constant_company_name", false, true),
    ] {
        let len = 17;
        let flat_c =
            Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8(text.into()); len])
                .unwrap();
        let dict_c = Vector::Dictionary(DictionaryVector {
            indices: AlignedBuffer::from_slice(&vec![0u32; len]),
            values: Arc::new(
                Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(text.into())])
                    .unwrap()
                    .to_flat(),
            ),
            nulls: None,
        });
        let const_c = Vector::new_constant(ScalarValue::Utf8(text.into()), len);
        let rf = encode(&flat_c, 4, allow_inline, Some(pool.clone()));
        let rd = encode(&dict_c, 4, allow_inline, Some(pool.clone()));
        let rc = encode(&const_c, 4, allow_inline, Some(pool.clone()));
        assert_eq!(rf.is_some(), expected_some);
        assert_eq!(rd.is_some(), expected_some);
        assert_eq!(rc.is_some(), expected_some);
        if let (Some(a), Some(b), Some(c)) = (rf, rd, rc) {
            assert_encoded_eq(&a, &b);
            assert_encoded_eq(&a, &c);
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // Constant NULL and tight memory limit must reject cleanly with 0 leaked bytes.
    let const_null = Vector::new_null(DataType::Utf8, 8);
    assert!(encode(&const_null, 4, true, Some(pool.clone())).is_none());
    let tight = goose_exec::MemoryPool::new(1);
    assert!(encode(&dict, 8, true, Some(tight.clone())).is_none());
    let const_ool = Vector::new_constant(
        ScalarValue::Utf8("out_of_line_constant_company_name".into()),
        16,
    );
    assert!(encode(&const_ool, 4, false, Some(tight.clone())).is_none());
    assert_eq!(tight.reserved_bytes(), 0);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn incremental_label_builder_grows_above_initial_cap_and_bounds_tight_pools() {
    // 1. Growing beyond the 1,024-entry initial scratch cap encodes accurately into UInt16.
    let pool = goose_exec::MemoryPool::new(8 << 20);
    let distinct = 1_500usize;
    let rows: Vec<_> = (0..distinct * 2)
        .map(|i| ScalarValue::Utf8(format!("incremental_growth_label_{:06}", i % distinct)))
        .collect();
    let flat = Vector::from_scalars(&DataType::Utf8, &rows).unwrap();
    let enc = encode(&flat, distinct, false, Some(pool.clone())).unwrap();
    assert_eq!(enc.code_type, DataType::UInt16);
    assert_eq!(enc.labels.len(), distinct);
    let before_share = pool.reserved_bytes();
    let mut label_bytes = 0usize;
    enc.labels
        .visit_allocations(&mut |_, size| label_bytes += size);
    assert!(label_bytes > 32 * 1024);
    let shared_batch = RowVector::new(
        Arc::new(Schema::new(vec![goose_ir::Field::new(
            "s",
            DataType::Utf8,
            true,
        )])),
        vec![Vector::Dictionary(DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1u32]),
            values: Arc::new(enc.labels.to_flat()),
            nulls: None,
        })],
    )
    .unwrap();
    let shared_charge =
        crate::spill_buffer::charge_batch(&shared_batch, Some(pool.clone()), "RollupOut", None)
            .unwrap();
    // Sharing `enc.labels` into an output batch must not double-charge the label slabs.
    assert!(
        pool.reserved_bytes().saturating_sub(before_share) < label_bytes / 4,
        "label slabs were double-charged: before={} after={} label_bytes={}",
        before_share,
        pool.reserved_bytes(),
        label_bytes
    );
    drop(shared_charge);
    drop(shared_batch);
    for (r, expected) in rows.iter().enumerate() {
        let ScalarValue::UInt16(code) = enc.codes.get_scalar(r) else {
            panic!("expected UInt16 code");
        };
        assert_eq!(enc.labels.get_scalar(usize::from(code)), *expected);
    }
    drop(enc);
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. Low-cardinality column with a large max_labels ceiling must succeed in a tight pool
    //    instead of eagerly reserving scratch for all `max_labels`.
    let low_rows: Vec<_> = (0..4_096)
        .map(|i| ScalarValue::Utf8(format!("low_cardinality_category_{:02}", i % 10)))
        .collect();
    let low_flat = Vector::from_scalars(&DataType::Utf8, &low_rows).unwrap();
    let tight_pool = goose_exec::MemoryPool::new(192 * 1024);
    let enc = encode(&low_flat, 200_000, false, Some(tight_pool.clone())).unwrap();
    assert_eq!(enc.code_type, DataType::UInt8);
    assert_eq!(enc.labels.len(), 10);
    drop(enc);
    assert_eq!(tight_pool.reserved_bytes(), 0);
}

#[test]
fn drain_and_unify_rollup_input_handles_multi_dict_flat_tail_nulls_and_tight_pool() {
    let schema = Schema::new(vec![
        goose_ir::Field::new("cat", DataType::Utf8, true),
        goose_ir::Field::new("amt", DataType::Int64, false),
    ])
    .with_global_ids();
    let cat = goose_ir::col_ref(schema.field(0));
    let amt = goose_ir::col_ref(schema.field(1));
    let schema_arc = Arc::new(schema.clone());
    let projections = vec![
        vec![cat, amt.clone()],
        vec![Expr::Literal(ScalarValue::Null(DataType::Utf8)), amt],
    ];
    let defaults = vec![vec![ScalarValue::Null(DataType::Utf8)]];

    // Batch 1: remote compacted dictionary A with outer null + inner null in d.values.
    let dict_a_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("category_out_of_line_alpha".into()),
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Utf8("category_out_of_line_beta".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let b1 = RowVector::new(
        Arc::clone(&schema_arc),
        vec![
            Vector::Dictionary(DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1, 2, 99]),
                values: dict_a_vals,
                nulls: Some(Bitmap::from_bools(&[true, true, true, false])),
            }),
            Vector::from_scalars(&DataType::Int64, &[1, 2, 3, 4].map(ScalarValue::Int64)).unwrap(),
        ],
    )
    .unwrap();

    // Batch 2: separate dictionary B overlapping with A plus a new label.
    let dict_b_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("category_out_of_line_beta".into()),
                ScalarValue::Utf8("category_out_of_line_gamma".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let b2 = RowVector::new(
        Arc::clone(&schema_arc),
        vec![
            Vector::Dictionary(DictionaryVector {
                indices: goose_vector::AlignedBuffer::from_slice(&[1u32, 0]),
                values: dict_b_vals,
                nulls: None,
            }),
            Vector::from_scalars(&DataType::Int64, &[5, 6].map(ScalarValue::Int64)).unwrap(),
        ],
    )
    .unwrap();

    // Batch 3: flat tail batch (e.g. small high-uniqueness tail chunk).
    let b3 = RowVector::new(
        Arc::clone(&schema_arc),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("category_out_of_line_alpha".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("category_out_of_line_delta".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(&DataType::Int64, &[7, 8, 9].map(ScalarValue::Int64)).unwrap(),
        ],
    )
    .unwrap();

    let catalog = std::collections::HashMap::new();
    let config = goose_exec::ExecutionConfig::default();
    let pool = goose_exec::MemoryPool::new(8 << 20);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(Arc::clone(&pool));
    let metrics = OperatorMetrics::new_arc();
    let source = BatchStream::from_references(vec![b1.clone(), b2.clone(), b3.clone()]);

    let UnifiedRollupInput {
        stream,
        schema: unified_schema,
        decode_slots,
        reservations,
    } = drain_and_unify_rollup_input(source, &schema, &projections, 1, &defaults, &ctx, &metrics)
        .unwrap();

    assert_eq!(stream.num_batches(), 3);
    assert_eq!(stream.num_rows(), 9);
    assert_eq!(unified_schema.fields[0].data_type, DataType::UInt8);
    let labels = decode_slots[0].as_ref().expect("unified labels");
    assert_eq!(labels.len(), 4);

    let mut recovered = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        assert_eq!(batch.column(0).data_type(), DataType::UInt8);
        let decoded = decode_dict_column(batch.column(0), labels).unwrap();
        for r in 0..batch.num_rows {
            recovered.push((decoded.get_scalar(r), batch.column(1).get_scalar(r)));
        }
    }
    let expected = vec![
        (
            ScalarValue::Utf8("category_out_of_line_alpha".into()),
            ScalarValue::Int64(1),
        ),
        (ScalarValue::Null(DataType::Utf8), ScalarValue::Int64(2)),
        (
            ScalarValue::Utf8("category_out_of_line_beta".into()),
            ScalarValue::Int64(3),
        ),
        (ScalarValue::Null(DataType::Utf8), ScalarValue::Int64(4)),
        (
            ScalarValue::Utf8("category_out_of_line_gamma".into()),
            ScalarValue::Int64(5),
        ),
        (
            ScalarValue::Utf8("category_out_of_line_beta".into()),
            ScalarValue::Int64(6),
        ),
        (
            ScalarValue::Utf8("category_out_of_line_alpha".into()),
            ScalarValue::Int64(7),
        ),
        (ScalarValue::Null(DataType::Utf8), ScalarValue::Int64(8)),
        (
            ScalarValue::Utf8("category_out_of_line_delta".into()),
            ScalarValue::Int64(9),
        ),
    ];
    assert_eq!(recovered, expected);
    drop(stream);
    drop(decode_slots);
    drop(reservations);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn row_filters_after_the_join_encode_only_unread_payloads() {
    use std::collections::BTreeMap;

    use goose_ir::BinaryOp;
    use goose_ir::Field;
    use goose_ir::UnaryOp;
    use goose_ir::binary;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_ir::next_column_id;
    use goose_ir::sum;
    use goose_ir::unary;

    let field = |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
    let fk = field("fk", DataType::Int32);
    let units = field("units", DataType::Int64);
    let dk = field("dk", DataType::Int32);
    let label = field("label", DataType::Utf8);
    let labels = [
        "long label alpha",
        "long label bravo",
        "long label charlie",
        "long label delta",
    ];
    let fact_rows = 4096;
    let fact = PhysicalPlan::Values {
        schema: Schema::new(vec![fk.clone(), units.clone()]),
        rows: (0..fact_rows)
            .map(|r| {
                vec![
                    ScalarValue::Int32(r % 32),
                    ScalarValue::Int64(i64::from(r % 7)),
                ]
            })
            .collect(),
    };
    let dim = PhysicalPlan::Values {
        schema: Schema::new(vec![dk.clone(), label.clone()]),
        rows: (0..32)
            .map(|k| {
                vec![
                    ScalarValue::Int32(k),
                    ScalarValue::Utf8(labels[k as usize % 4].into()),
                ]
            })
            .collect(),
    };
    let join_schema = Schema::new(vec![fk.clone(), units.clone(), dk.clone(), label.clone()]);
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(fact),
        right: Box::new(dim),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&fk), col_ref(&dk))],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema.clone(),
        output_projection: None,
    };
    let filter = |predicate| PhysicalPlan::Filter {
        input: Box::new(join.clone()),
        predicate,
    };
    // The executor fuses `NOT <mark>` over a mark join into a NOT IN probe selection.
    let not_in = |probe: &Field, value: ScalarValue| {
        let member = field("member", probe.data_type.clone());
        let mark = field("mark", DataType::Boolean);
        let mut schema = join_schema.clone();
        schema.fields.push(mark.clone());
        PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(join.clone()),
                right: Box::new(PhysicalPlan::Values {
                    schema: Schema::new(vec![member.clone()]),
                    rows: vec![vec![value]],
                }),
                join_type: JoinType::LeftMarkIn,
                on: vec![(col_ref(probe), col_ref(&member))],
                null_equals_null: vec![false],
                filter: None,
                schema,
                output_projection: None,
            }),
            predicate: unary(UnaryOp::Not, col_ref(&mark)),
        }
    };
    let alpha = || ScalarValue::Utf8(labels[0].into());
    let composite = |left: PhysicalPlan, reads_label: bool| {
        let k1 = field("k1", DataType::Int32);
        let k2 = field("k2", DataType::Int64);
        let dim_schema = Schema::new(vec![k1.clone(), k2.clone(), label.clone()]);
        let origin = matches!(left, PhysicalPlan::Values { .. });
        let mut schema = left.schema();
        schema.fields.extend([k1.clone(), k2.clone()]);
        if origin {
            schema.fields.push(label.clone());
        }
        let right_schema = if origin {
            dim_schema
        } else {
            Schema::new(vec![k1.clone(), k2.clone()])
        };
        let joined = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(left),
            right: Box::new(PhysicalPlan::Values {
                schema: right_schema,
                rows: (0..32)
                    .map(|k| {
                        let mut row =
                            vec![ScalarValue::Int32(k), ScalarValue::Int64(i64::from(k % 2))];
                        if origin {
                            row.push(ScalarValue::Utf8(labels[k as usize % 4].into()));
                        }
                        row
                    })
                    .collect(),
            }),
            join_type: JoinType::Inner,
            on: vec![
                (col_ref(&fk), col_ref(&k1)),
                (col_ref(&units), col_ref(&k2)),
            ],
            null_equals_null: vec![false, false],
            filter: None,
            schema,
            output_projection: None,
        };
        let flag = if reads_label {
            binary(col_ref(&label), BinaryOp::NotEq, lit(alpha()))
        } else {
            binary(col_ref(&units), BinaryOp::Gt, lit(0_i64))
        };
        PhysicalPlan::Project {
            input: Box::new(joined),
            exprs: vec![col_ref(&label), col_ref(&units), flag],
            schema: Schema::new(vec![
                label.clone(),
                units.clone(),
                field("flag", DataType::Boolean),
            ]),
        }
    };
    let PhysicalPlan::HashJoin { left, .. } = &join else {
        unreachable!()
    };
    type RowKeepFn = fn(i32, i64, &str) -> bool;
    let keep_composite: RowKeepFn = |key, units, _| units == i64::from(key % 2);
    let cases: [(PhysicalPlan, bool, RowKeepFn); 7] = [
        (
            composite(left.as_ref().clone(), false),
            true,
            keep_composite,
        ),
        (composite(join.clone(), false), true, keep_composite),
        (composite(join.clone(), true), false, keep_composite),
        (
            filter(binary(
                col_ref(&units),
                BinaryOp::Gt,
                lit(ScalarValue::Int64(0)),
            )),
            true,
            |_, units, _| units > 0,
        ),
        (
            filter(binary(col_ref(&label), BinaryOp::NotEq, lit(alpha()))),
            false,
            |_, _, label| label != "long label alpha",
        ),
        (not_in(&fk, ScalarValue::Int32(5)), true, |key, _, _| {
            key != 5
        }),
        (not_in(&label, alpha()), false, |_, _, label| {
            label != "long label alpha"
        }),
    ];
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    for (input, encoded, keep) in cases {
        let mut agg = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(input),
            group_exprs: vec![col_ref(&label)],
            aggr_exprs: vec![sum(col_ref(&units))],
            mode: HashAggMode::Single,
            schema: Schema::new(vec![label.clone(), field("total", DataType::Int64)]),
        };
        goose_exec::planner::grouping::prepare(&mut agg, &catalog);
        let (batches, profile) = crate::engine::execute_physical_plan(&agg, &ctx).unwrap();
        let tree = profile.format_tree();
        assert_eq!(
            tree.contains("dictionary group key=label"),
            encoded,
            "{tree}"
        );
        let mut actual = BTreeMap::new();
        for batch in &batches {
            for i in batch.active_indices() {
                let row = batch.get_row(i);
                let (ScalarValue::Utf8(text), ScalarValue::Int64(total)) = (&row[0], &row[1])
                else {
                    panic!("expected a label and a total, got {row:?}");
                };
                assert!(actual.insert(text.clone(), *total).is_none());
            }
        }
        let mut expected = BTreeMap::new();
        for r in 0..fact_rows {
            let (key, units) = (r % 32, i64::from(r % 7));
            let text = labels[key as usize % 4];
            if keep(key, units, text) {
                *expected.entry(text.to_owned()).or_insert(0) += units;
            }
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn parallel_utf8_encode_matches_serial_across_widths_nulls_and_overflow() {
    let rows = PARALLEL_ENCODE_MIN_ROWS + 4_321;
    let build_col = |distinct: usize, prefix: &str| {
        let scalars: Vec<ScalarValue> = (0..rows)
            .map(|i| {
                if i % 17 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("{prefix}{:04}", i % distinct))
                }
            })
            .collect();
        Vector::from_scalars(&DataType::Utf8, &scalars).unwrap()
    };

    // Case 1: <= 256 distinct out-of-line strings -> UInt8, exact parity with serial.
    let col_u8 = build_col(32, "STANDARD ANODIZED ");
    let serial_u8 = encode_with_drivers(&col_u8, 256, true, None, 1).unwrap();
    let par_u8 = encode_with_drivers(&col_u8, 256, true, None, 4).unwrap();
    assert_eq!(par_u8.code_type, DataType::UInt8);
    assert_eq!(par_u8.code_type, serial_u8.code_type);
    assert_eq!(par_u8.labels.len(), serial_u8.labels.len());
    for i in [0, 1, 17, 16_383, 16_384, 32_768, rows - 1] {
        let s_val = match serial_u8.codes.get_scalar(i) {
            ScalarValue::Null(_) => ScalarValue::Null(DataType::Utf8),
            ScalarValue::UInt8(c) => serial_u8.labels.get_scalar(c as usize),
            other => panic!("unexpected {other:?}"),
        };
        let p_val = match par_u8.codes.get_scalar(i) {
            ScalarValue::Null(_) => ScalarValue::Null(DataType::Utf8),
            ScalarValue::UInt8(c) => par_u8.labels.get_scalar(c as usize),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(p_val, s_val, "row {i}");
    }

    // Case 2: 300 distinct out-of-line strings -> UInt16, exact parity with serial.
    let col_u16 = build_col(300, "ECONOMY BURNISHED ");
    let serial_u16 = encode_with_drivers(&col_u16, 1024, true, None, 1).unwrap();
    let par_u16 = encode_with_drivers(&col_u16, 1024, true, None, 4).unwrap();
    assert_eq!(par_u16.code_type, DataType::UInt16);
    assert_eq!(par_u16.labels.len(), serial_u16.labels.len());
    for i in [0, 1, 17, 299, 16_385, rows - 1] {
        let s_val = match serial_u16.codes.get_scalar(i) {
            ScalarValue::Null(_) => ScalarValue::Null(DataType::Utf8),
            ScalarValue::UInt16(c) => serial_u16.labels.get_scalar(c as usize),
            other => panic!("unexpected {other:?}"),
        };
        let p_val = match par_u16.codes.get_scalar(i) {
            ScalarValue::Null(_) => ScalarValue::Null(DataType::Utf8),
            ScalarValue::UInt16(c) => par_u16.labels.get_scalar(c as usize),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(p_val, s_val, "row {i}");
    }

    // Case 3: Distinct count exceeds max_labels -> aborts cleanly and returns None.
    assert!(encode_with_drivers(&col_u16, 64, true, None, 4).is_none());

    // Case 4: All short-inline strings (<= PACKED_INLINE_STR_MAX bytes) -> bails out in width
    // pre-scan with zero code allocation.
    let short_scalars: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("a{:02}", i % 16)))
        .collect();
    let col_short = Vector::from_scalars(&DataType::Utf8, &short_scalars).unwrap();
    assert!(encode_with_drivers(&col_short, 256, true, None, 4).is_none());
}

#[test]
fn dictionary_parallelism_keeps_dictionary_vectors_on_column_parallel_path() {
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("alpha_label".into()),
                ScalarValue::Utf8("beta_label".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let dict_col = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1u32]),
        values: dict_vals,
        nulls: None,
    });
    assert!(!split_dictionary_rows(
        PARALLEL_ENCODE_MIN_ROWS * 4,
        4,
        [&dict_col, &dict_col].into_iter(),
    ));
}

#[test]
fn pre_aggregated_probe_below_join_declines_oversized_build_dictionary() {
    use std::collections::BTreeSet;

    use goose_ir::Field;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;

    let field = |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
    let fk = field("fk", DataType::Int32);
    let day = field("day", DataType::Int32);
    let dk = field("dk", DataType::Int32);
    let label = field("label", DataType::Utf8);

    // 4,096 raw fact rows collapse to 32 distinct (fk, day) pairs before joining a 64-row
    // dimension table. Raw fact rows (4,096) exceed 4 * 64, but the materialized pre-agg
    // emits only 32 rows (< 4 * 64), so dictionary encoding must NOT fire.
    let fact = PhysicalPlan::Values {
        schema: Schema::new(vec![fk.clone(), day.clone()]),
        rows: (0..4096)
            .map(|r| vec![ScalarValue::Int32(r % 16), ScalarValue::Int32((r / 16) % 2)])
            .collect(),
    };
    let pre_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(fact),
        group_exprs: vec![col_ref(&fk), col_ref(&day)],
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![fk.clone(), day.clone()]),
    };
    let dim = PhysicalPlan::Values {
        schema: Schema::new(vec![dk.clone(), label.clone()]),
        rows: (0..64)
            .map(|k| {
                vec![
                    ScalarValue::Int32(k),
                    ScalarValue::Utf8(format!("dimension_label_{:02}", k % 8)),
                ]
            })
            .collect(),
    };
    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(pre_agg),
        right: Box::new(dim),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&fk), col_ref(&dk))],
        null_equals_null: vec![false],
        filter: None,
        schema: Schema::new(vec![fk.clone(), day.clone(), dk.clone(), label.clone()]),
        output_projection: None,
    };
    let mut top_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(join),
        group_exprs: vec![col_ref(&label), col_ref(&day)],
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![label.clone(), day.clone()]),
    };

    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let catalog = Default::default();
    goose_exec::planner::grouping::prepare(&mut top_agg, &catalog);
    let ctx = ExecutionContext::local(&config, &catalog);
    let (batches, profile) = crate::engine::execute_physical_plan(&top_agg, &ctx).unwrap();
    let tree = profile.format_tree();
    assert!(
        !tree.contains("dictionary group key=label"),
        "expected materialized pre-agg (32 rows) to decline encoding 64-row build:\n{tree}"
    );
    let mut actual = BTreeSet::new();
    for batch in &batches {
        for i in batch.active_indices() {
            let row = batch.get_row(i);
            let (ScalarValue::Utf8(text), ScalarValue::Int32(d)) = (&row[0], &row[1]) else {
                panic!("unexpected row {row:?}");
            };
            actual.insert((text.clone(), *d));
        }
    }
    let expected: BTreeSet<_> = (0..16)
        .flat_map(|k| (0..2).map(move |d| (format!("dimension_label_{:02}", k % 8), d)))
        .collect();
    assert_eq!(actual, expected);
}
