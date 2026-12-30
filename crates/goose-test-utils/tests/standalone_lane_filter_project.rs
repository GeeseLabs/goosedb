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

//! End-to-end differential tests and release A/B benchmark for standalone `FilterOp` /
//! `ProjectOp` `LaneProgram` 64-lane evaluation and branchless LUT selection compaction.

use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::filter::FilterOp;
use goose_exec::test_utils::operators::project::ProjectOp;
use goose_exec::test_utils::operators::project::eval_lane_outputs;
use goose_exec::test_utils::primitives::compact::compact_tile_mask;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::lit;
use goose_session::SessionContext;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn norm_cell(v: V) -> (V, bool) {
    match v {
        V::Float64(f) if f == 0.0 && f.is_sign_negative() => (V::Float64(0.0), true),
        V::Float32(f) if f == 0.0 && f.is_sign_negative() => (V::Float32(0.0), true),
        other => (other, false),
    }
}

fn run_sql_mode(
    sql: &str,
    table: &str,
    batch: RowVector,
    batch_size: usize,
    compaction_threshold: f64,
    primitives_on: bool,
) -> Result<Vec<Vec<(V, bool)>>, ErrorCode> {
    let global = GlobalContext::isolated()
        .env(
            "GOOSE_EXEC_PRIMITIVES",
            if primitives_on { "1" } else { "0" },
        )
        .build();
    let _guard = global.enter();
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(batch_size)
        .with_morsel_size(batch_size.max(64));
    cfg.compaction_threshold = compaction_threshold;
    let mut ctx = SessionContext::with_config(cfg);
    ctx.register_memory(table, (*batch.schema).clone(), vec![batch]);
    let logical = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&logical).unwrap();
    let (out, _) = ctx.execute_logical_plan(optimized).map_err(|e| e.code)?;
    let mut rows = Vec::new();
    for b in out {
        for r in b.active_indices() {
            rows.push(b.get_row(r).into_iter().map(norm_cell).collect());
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

fn build_rich_batch(n: usize) -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal(12, 2), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("dict_k", DataType::Int64, true),
        Field::nullable("price", DataType::Decimal(8, 2)),
    ]));

    let id: Vec<V> = (0..n).map(|i| V::Int64(i as i64)).collect();
    let a: Vec<V> = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                V::Null(DataType::Int64)
            } else {
                V::Int64((i as i64 % 37) - 12)
            }
        })
        .collect();
    let b: Vec<V> = (0..n)
        .map(|i| {
            if i % 13 == 0 {
                V::Null(DataType::Int64)
            } else {
                V::Int64((i as i64 % 19) - 5)
            }
        })
        .collect();
    let f: Vec<V> = (0..n)
        .map(|i| match i % 7 {
            0 => V::Null(DataType::Float64),
            1 => V::Float64(-0.0),
            2 => V::Float64(0.0),
            3 => V::Float64(f64::NAN),
            _ => V::Float64((i as f64) * 0.25 - 10.0),
        })
        .collect();
    let d: Vec<V> = (0..n)
        .map(|i| {
            if i % 9 == 0 {
                V::Null(DataType::Decimal(12, 2))
            } else {
                V::Decimal128(((i as i128 % 200) - 50) * 105, 12, 2)
            }
        })
        .collect();
    let s: Vec<V> = (0..n)
        .map(|i| {
            if i % 8 == 0 {
                V::Null(DataType::Utf8)
            } else {
                V::Utf8(format!("wide_payload_row_{i:05}_suffix"))
            }
        })
        .collect();
    let dict_vals = Vector::from_scalars(
        &DataType::Int64,
        &[V::Int64(10), V::Int64(20), V::Int64(30), V::Int64(40)],
    )
    .unwrap()
    .to_flat();
    let dict_indices: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();
    let dict_k = Vector::Dictionary(DictionaryVector {
        values: Arc::new(dict_vals),
        indices: AlignedBuffer::from_slice(&dict_indices),
        nulls: None,
    });

    // Repeated narrow coefficients, with NULLs both in the dictionary and on rows.
    let price = Vector::from_dictionary(
        AlignedBuffer::from_fn(n, |i| (i % 3) as u32),
        Vector::from_scalars(
            &DataType::Int64,
            &[V::Int64(-2), V::Null(DataType::Int64), V::Int64(3)],
        )
        .unwrap(),
        Some(Bitmap::from_bools(
            &(0..n).map(|i| i % 7 != 0).collect::<Vec<_>>(),
        )),
    )
    .unwrap();

    RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &id).unwrap(),
            Vector::from_scalars(&DataType::Int64, &a).unwrap(),
            Vector::from_scalars(&DataType::Int64, &b).unwrap(),
            Vector::from_scalars(&DataType::Float64, &f).unwrap(),
            Vector::from_scalars(&DataType::Decimal(12, 2), &d).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &s).unwrap(),
            dict_k,
            price,
        ],
    )
    .unwrap()
}

#[test]
fn standalone_lane_filter_and_project_match_baseline_across_shapes() {
    let queries = [
        // Pure primitive compound filter + multi-column CSE projection + wide Utf8 & Dict
        // passthrough
        "SELECT id, a * 2 + b, (a * 2 + b) * 3 - a, d + 1.25, f * 2.0 + 1.0, s, dict_k
         FROM t
         WHERE a >= -5 AND b BETWEEN -3 AND 10 AND (a * 2 + b) > -4",
        // Mixed LaneOut + Fallback string expression (CONCAT) + CASE WHEN + NULL handling
        "SELECT id,
                CASE WHEN a IS NULL THEN -1 WHEN a > 0 THEN a * b ELSE a - b END,
                CONCAT(s, '_tag'),
                d * 2,
                f >= 0.0
         FROM t
         WHERE id % 3 <> 1 AND (a IS NOT NULL OR b > 0)",
        // Guarded fallible filter (`b <> 0` before `100 DIV b`) + guarded CASE projection
        "SELECT id,
                CASE WHEN b <> 0 THEN 100 DIV b ELSE 0 END,
                CAST(a AS DOUBLE) + f
         FROM t
         WHERE b <> 0 AND 100 DIV b >= -20",
        // Dictionary column used inside compound arithmetic filter & projection
        "SELECT id, dict_k * 2 + a, dict_k + 1
         FROM t
         WHERE dict_k >= 20 AND dict_k + a > 15",
        "SELECT price AS p, price AS q, id + 1 FROM t WHERE id % 3 <> 2",
        // Unconditional error parity: active lane division by zero must match exact error code
        "SELECT id, 100 DIV (a - a) FROM t WHERE a IS NOT NULL",
    ];

    for n in [0usize, 1, 63, 64, 65, 129, 300] {
        let batch = build_rich_batch(n);
        for batch_size in [64usize, 130] {
            for compaction in [0.0, 1.0] {
                for sql in queries {
                    let prim = run_sql_mode(sql, "t", batch.clone(), batch_size, compaction, true);
                    let base = run_sql_mode(sql, "t", batch.clone(), batch_size, compaction, false);
                    assert_eq!(
                        prim, base,
                        "standalone LaneProgram mismatch: n={n} batch_size={batch_size} compaction={compaction} sql={sql}"
                    );
                }
            }
        }
    }
}

#[test]
fn repeated_lane_outputs_share_values_and_validity() {
    let global = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build();
    let _guard = global.enter();
    let input = Arc::new(Schema::new(vec![
        Field::nullable("x", DataType::Int64).with_id(ColumnId(1)),
    ]));
    let x = goose_ir::col_ref(input.field(0));
    let next = x.clone() + lit(1i64);
    let exprs = vec![next.clone(), next.clone() * lit(2i64), next];
    let output = Schema::from_fields(
        ["next", "twice", "again"].map(|name| Field::nullable(name, DataType::Int64)),
    );
    let project = ProjectOp::new_compiled(
        exprs.clone(),
        &input,
        Arc::new(output.clone()),
        OperatorMetrics::new_arc(),
    );
    let cfg = ExecutionConfig::default().with_num_drivers(1);
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&cfg, &catalog);

    for (n, stride, skip_tile) in [
        (63usize, 1, None),
        (64, 1, None),
        (65, 1, None),
        (65, 8, None),
        (193, 1, Some(0)),
        (193, 1, Some(1)),
        (193, 1, Some(3)),
        (4095, 1, None),
        (4096, 1, None),
        (4097, 1, None),
        (4096, 1, Some(1)),
    ] {
        let active = |i: usize| i.is_multiple_of(stride) && Some(i / 64) != skip_tile;
        // Inactive inputs would overflow if either operator evaluated them.
        let values: Vec<_> = (0..n)
            .map(|i| {
                if !active(i) {
                    V::Int64(i64::MAX)
                } else if i.is_multiple_of(11) {
                    V::Null(DataType::Int64)
                } else {
                    V::Int64((1 << 53) + i as i64)
                }
            })
            .collect();
        let indices: Vec<_> = (0..n).filter(|&i| active(i)).collect();
        let batch = RowVector::new(
            input.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        if skip_tile.is_some() {
            assert_eq!(
                project.process(batch.clone()).unwrap_err().code,
                ErrorCode::Overflow
            );
        }
        let selected = batch.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &(0..n).map(active).collect::<Vec<_>>(),
        )));
        let direct = eval_lane_outputs(&project, &selected)
            .expect("masked arithmetic should stay in the lane program")
            .unwrap();
        let standalone = project.process(selected).unwrap();
        assert_eq!(standalone.num_rows, n);
        assert!(standalone.active_indices().eq(indices.iter().copied()));

        let plan = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Values {
                    schema: (*input).clone(),
                    rows: values.iter().map(|v| vec![v.clone()]).collect(),
                }),
                predicate: x.clone().lt(lit(i64::MAX)).or(goose_ir::is_null(x.clone())),
            }),
            exprs: exprs.clone(),
            schema: output.clone(),
        };
        let (batches, _) = execute_physical_plan(&plan, &ctx).unwrap();
        for out in std::iter::once(&standalone).chain(&batches) {
            let first = out.column(0).storage_identity().unwrap();
            assert_eq!(out.column(2).storage_identity(), Some(first));
        }
        let mut filtered = batches
            .iter()
            .flat_map(|b| b.active_indices().map(move |r| b.get_row(r)));
        for i in indices {
            let expected = [1, 2, 1].map(|scale| match &values[i] {
                V::Int64(v) => V::Int64((v + 1) * scale),
                _ => V::Null(DataType::Int64),
            });
            assert_eq!(standalone.get_row(i), expected);
            assert_eq!(filtered.next().unwrap(), expected);
            for (col, value) in direct.iter().zip(expected) {
                assert_eq!(col.get_scalar(i), value);
            }
        }
        assert_eq!(filtered.next(), None);
    }
}

#[test]
fn narrow_decimal_aliases_reserve_one_widened_buffer() {
    let _guard = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build()
        .enter();
    let decimal = DataType::Decimal(8, 2);
    let schema = Arc::new(Schema::from_fields([
        Field::new("d", decimal.clone(), true),
        Field::new("x", DataType::Int64, false),
    ]));
    let d = goose_ir::col_ref(schema.field(0));
    let project = ProjectOp::new_compiled(
        vec![
            d.clone(),
            d,
            goose_ir::col_ref(schema.field(1)) + lit(1_i64),
        ],
        &schema,
        Arc::new(Schema::from_fields([
            Field::new("a", decimal.clone(), true),
            Field::new("b", decimal, true),
            Field::new("next", DataType::Int64, false),
        ])),
        OperatorMetrics::new_arc(),
    );
    let coefficients = |len| {
        Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(len, |i| i as i64),
            nulls: None,
        })
    };
    // A masked sentinel needs a new validity bitmap only when flattened.
    // At 4,095 rows the extra entry still fits the same slab as the rows.
    for (n, entries, flatten) in [
        (4096usize, 2048, false),
        (4096, 2049, false),
        (4095, 4096, false),
        (4096, 8193, true),
    ] {
        let lane_bytes = MutableBuffer::<i64>::allocation_bytes_for_capacity(n)
            + MutableBuffer::<u64>::allocation_bytes_for_capacity(n.div_ceil(64));
        let sparse = entries > n;
        let dictionary = Vector::from_dictionary(
            AlignedBuffer::from_fn(n, |i| {
                if sparse && i == 0 {
                    u32::MAX
                } else {
                    (i % entries) as u32
                }
            }),
            coefficients(entries),
            sparse.then(|| Bitmap::from_bools(&(0..n).map(|i| i != 0).collect::<Vec<_>>())),
        )
        .unwrap();
        let batch = RowVector::new(schema.clone(), vec![dictionary, coefficients(n)]).unwrap();
        let count = if flatten { n } else { entries };
        let bytes = lane_bytes
            + MutableBuffer::<i128>::allocation_bytes_for_capacity(count)
            + if flatten {
                MutableBuffer::<u64>::allocation_bytes_for_capacity(n.div_ceil(64))
            } else {
                0
            };
        for limit in [bytes - 1, bytes] {
            let pool = goose_exec::MemoryPool::new(limit);
            let scope = goose_vector::eval_memory::EvalMemoryScope::enter(pool.clone());
            let result = eval_lane_outputs(&project, &batch).expect("mixed lane projection");
            if limit < bytes {
                assert!(
                    result.is_err_and(|e| e.code == ErrorCode::MemoryLimitExceeded),
                    "entries={entries} limit={limit}"
                );
            } else {
                let cols = result.unwrap();
                assert_eq!(pool.peak_bytes(), bytes);
                let id = cols[0].storage_identity().unwrap();
                assert_eq!(cols[1].storage_identity(), Some(id));
                assert_eq!(cols[0].is_null(0), sparse);
                assert_eq!(matches!(cols[0], Vector::Flat(_)), flatten);
                let last = entries.min(n) - 1;
                assert_eq!(cols[0].get_scalar(last), V::Decimal128(last as i128, 8, 2));
                assert_eq!(cols[2].get_scalar(n - 1), V::Int64(n as i64));
            }
            drop(scope);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn mixed_projection_restores_the_active_mask_after_case_fallback() {
    let global = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build();
    let _guard = global.enter();
    let batch = build_rich_batch(129);
    let col = |idx| goose_ir::col_ref(batch.schema.field(idx));
    // Lowering reaches the THEN mask before encountering the unsupported Utf8 load.
    let case = Expr::Case {
        operand: None,
        when_then: vec![(col(0).lt(lit(64i64)), Expr::IsNull(Box::new(col(5))))],
        else_expr: Some(Box::new(lit(false))),
        data_type: DataType::Boolean,
    };
    let project = ProjectOp::new(
        vec![
            case,
            lit(V::Null(DataType::Null)),
            col(6),
            col(0) + lit(1i64),
            col(0).lt(lit(64i64)),
            col(7),
            col(7),
        ],
        Arc::new(Schema::new(vec![
            Field::new("missing", DataType::Boolean, false),
            Field::new("empty", DataType::Int64, true),
            batch.schema.field(6).clone(),
            Field::new("next", DataType::Int64, false),
            Field::new("first_tile", DataType::Boolean, false),
            Field::nullable("p", DataType::Decimal(8, 2)),
            Field::nullable("q", DataType::Decimal(8, 2)),
        ])),
        OperatorMetrics::new_arc(),
    );
    for stride in [2, 8] {
        let indices = (0..batch.num_rows as u32)
            .step_by(stride)
            .collect::<Vec<_>>();
        let sel = SelectivityVector::from_sorted_u32_indices(batch.num_rows, &indices);
        let selected = batch.clone().with_selection(sel);
        let out = project.process(selected.clone()).unwrap();
        let lanes = eval_lane_outputs(&project, &selected)
            .expect("mixed projection should execute its lane region")
            .unwrap();
        assert_eq!(out.num_rows, batch.num_rows);
        assert!(out.active_indices().eq(indices.iter().map(|&r| r as usize)));
        assert_eq!(out.columns[1].data_type(), DataType::Int64);
        assert!(matches!(out.columns[2], Vector::Dictionary(_)));
        let price = out.column(5).storage_identity().unwrap();
        assert_eq!(out.column(6).storage_identity(), Some(price));
        for r in out.active_indices() {
            assert_eq!(
                out.get_row(r),
                lanes.iter().map(|v| v.get_scalar(r)).collect::<Vec<_>>()
            );
            assert_eq!(
                out.columns[0].get_scalar(r),
                V::Boolean(r < 64 && batch.columns[5].get_scalar(r).is_null())
            );
            assert_eq!(out.columns[1].get_scalar(r), V::Null(DataType::Int64));
            assert_eq!(out.columns[2].get_scalar(r), batch.columns[6].get_scalar(r));
            assert_eq!(out.columns[3].get_scalar(r), V::Int64(r as i64 + 1));
            assert_eq!(out.columns[4].get_scalar(r), V::Boolean(r < 64));
            let expected = match batch.column(7).get_scalar(r) {
                V::Int64(v) => V::Decimal128(i128::from(v), 8, 2),
                V::Null(_) => V::Null(DataType::Decimal(8, 2)),
                other => panic!("unexpected coefficient {other:?}"),
            };
            assert_eq!(out.column(5).get_scalar(r), expected);
        }
    }
}

#[test]
fn standalone_lane_project_preserves_lazy_selection_and_isolates_dead_lanes() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("d", DataType::Int64, false),
        Field::new("wide", DataType::Utf8, false),
    ]));
    let n = 256usize;
    let id = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&(0..n as i64).collect::<Vec<_>>()),
        nulls: None,
    });
    // Row 0..128 have d == 0 (dead lanes after filter); row 128..256 have d > 0 (active).
    let d_vals: Vec<i64> = (0..n)
        .map(|i| if i < 128 { 0 } else { (i as i64) - 127 })
        .collect();
    let d = Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&d_vals),
        nulls: None,
    });
    let wide = Vector::from_scalars(
        &DataType::Utf8,
        &(0..n)
            .map(|i| V::Utf8(format!("wide_passthrough_payload_{i:04}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let batch = RowVector::new(Arc::clone(&schema), vec![id, d, wide]).unwrap();

    let col = |idx: usize| goose_ir::col_ref(schema.field(idx));

    // Standalone FilterOp with compaction_threshold = 0.0 preserves lazy selection.
    let pred = Expr::BinaryExpr {
        left: Box::new(col(1)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(V::Int64(0))),
        data_type: DataType::Boolean,
    };
    let filter_op = FilterOp::new_compiled(pred, &schema, 0.0, OperatorMetrics::new_arc());
    let filtered = filter_op.process(batch).unwrap().expect("active rows");
    assert!(filtered.selection.is_some());
    assert_eq!(filtered.active_rows(), 128);

    // Standalone ProjectOp evaluates `1000 DIV d` only on active lanes (no dead-lane DivByZero)
    // and preserves lazy selection without compacting `wide`.
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("q", DataType::Int64, false),
        Field::new("wide", DataType::Utf8, false),
    ]));
    let exprs = vec![
        col(0),
        Expr::BinaryExpr {
            left: Box::new(Expr::Literal(V::Int64(1000))),
            op: BinaryOp::IntDiv,
            right: Box::new(col(1)),
            data_type: DataType::Int64,
        },
        col(2),
    ];
    let project_op = ProjectOp::new_compiled(
        exprs,
        &schema,
        Arc::clone(&out_schema),
        OperatorMetrics::new_arc(),
    );
    let projected = project_op.process(filtered).unwrap();
    assert!(
        projected.selection.is_some(),
        "LaneProjectEval must preserve lazy SelectionVector without eager compact()"
    );
    assert_eq!(projected.num_rows, n);
    assert_eq!(projected.active_rows(), 128);
    for (k, r) in projected.active_indices().enumerate() {
        assert_eq!(r, 128 + k);
        assert_eq!(
            projected.columns[1].get_scalar(r),
            V::Int64(1000 / (k as i64 + 1))
        );
    }
}

#[test]
fn compact_tile_mask_lut_matches_scalar_reference() {
    // Exhaustively check all 256 8-bit masks placed in each of the 8 byte positions plus dense
    // pseudo-random 64-bit masks across all tile lengths 1..=64.
    let mut out = vec![0u32; 64];
    for byte_pos in 0..8usize {
        for pat in 0u64..256 {
            let word = pat << (byte_pos * 8);
            let got_n = compact_tile_mask(word, 1000, 64, &mut out, 0);
            let expected: Vec<u32> = (0..64u32)
                .filter(|&bit| ((word >> bit) & 1) != 0)
                .map(|bit| 1000 + bit)
                .collect();
            assert_eq!(&out[..got_n], expected.as_slice());
        }
    }

    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for tile_len in [0usize, 1, 7, 8, 9, 31, 63, 64] {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        for word in [0u64, u64::MAX, state] {
            let got_n = compact_tile_mask(word, 500, tile_len, &mut out, 0);
            let expected: Vec<u32> = (0..tile_len as u32)
                .filter(|&bit| ((word >> bit) & 1) != 0)
                .map(|bit| 500 + bit)
                .collect();
            assert_eq!(
                &out[..got_n],
                expected.as_slice(),
                "mismatch for tile_len={tile_len}"
            );
        }
    }
}

#[test]
fn standalone_lane_expr_cache_distinguishes_qualified_and_distinct_column_ids() {
    // 1. Qualified `a.b` vs unqualified `"a.b"` share identical `Display` text (`(a.b + 1)`),
    // yet must never share a DAG node.
    let dummy_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let dummy_batch = RowVector::new(
        dummy_schema,
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[1i64]),
            nulls: None,
        })],
    )
    .unwrap();
    let sql = r#"SELECT a.b + 1, "a.b" + 1 FROM (SELECT 10 AS b, 20 AS "a.b") AS a"#;
    let prim = run_sql_mode(sql, "dummy", dummy_batch.clone(), 64, 0.0, true).unwrap();
    let base = run_sql_mode(sql, "dummy", dummy_batch, 64, 0.0, false).unwrap();
    assert_eq!(prim, base);
    assert_eq!(
        prim,
        vec![vec![(V::Int64(11), false), (V::Int64(21), false)]]
    );

    // 2. Two columns with the exact same name `"x"` and distinct `ColumnId`s must not collide.
    let schema = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(goose_ir::ColumnId(10)),
        Field::new("x", DataType::Int64, false).with_id(goose_ir::ColumnId(20)),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[100i64, 200]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[5i64, 6]),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("c1", DataType::Int64, false),
        Field::new("c2", DataType::Int64, false),
    ]));
    let exprs = vec![
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col_ref(schema.field(0))),
            op: BinaryOp::Add,
            right: Box::new(Expr::Literal(V::Int64(1))),
            data_type: DataType::Int64,
        },
        Expr::BinaryExpr {
            left: Box::new(goose_ir::col_ref(schema.field(1))),
            op: BinaryOp::Add,
            right: Box::new(Expr::Literal(V::Int64(1))),
            data_type: DataType::Int64,
        },
    ];
    let project_op =
        ProjectOp::new_compiled(exprs, &schema, out_schema, OperatorMetrics::new_arc());
    let projected = project_op.process(batch).unwrap();
    assert_eq!(projected.columns[0].get_scalar(0), V::Int64(101));
    assert_eq!(projected.columns[0].get_scalar(1), V::Int64(201));
    assert_eq!(projected.columns[1].get_scalar(0), V::Int64(6));
    assert_eq!(projected.columns[1].get_scalar(1), V::Int64(7));
}

#[test]
fn standalone_lane_cast_bigint_to_decimal38_high_scale_overflows() {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    // 1.5e13 * 10^25 = 1.5e38 < i128::MAX (~1.7014e38), yet exceeds DECIMAL(38, 25) max (< 10^38).
    let overflow_batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[15_000_000_000_000i64]),
            nulls: None,
        })],
    )
    .unwrap();
    let sql = "SELECT CAST(v AS DECIMAL(38, 25)) FROM t";
    let prim_err = run_sql_mode(sql, "t", overflow_batch.clone(), 64, 0.0, true).unwrap_err();
    let base_err = run_sql_mode(sql, "t", overflow_batch, 64, 0.0, false).unwrap_err();
    assert_eq!(prim_err, base_err);

    // Boundary just below 10^38 (`9_999_999_999_999 * 10^25`) must succeed identically.
    let ok_batch = RowVector::new(
        schema,
        vec![Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[9_999_999_999_999i64, -9_999_999_999_999]),
            nulls: None,
        })],
    )
    .unwrap();
    let prim_ok = run_sql_mode(sql, "t", ok_batch.clone(), 64, 0.0, true).unwrap();
    let base_ok = run_sql_mode(sql, "t", ok_batch, 64, 0.0, false).unwrap();
    assert_eq!(prim_ok, base_ok);
}

#[test]
#[ignore = "Release A/B benchmark for standalone Filter+Project LaneProgram throughput"]
fn bench_standalone_lane_filter_project_ab() {
    let n = 1_000_000usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("c", DataType::Int64, false),
        Field::new("f1", DataType::Float64, false),
        Field::new("f2", DataType::Float64, false),
    ]));
    let a: Vec<i64> = (0..n).map(|i| (i as i64 % 1000) - 200).collect();
    let b: Vec<i64> = (0..n).map(|i| (i as i64 % 500) + 1).collect();
    let c: Vec<i64> = (0..n).map(|i| (i as i64 % 73) - 10).collect();
    let f1: Vec<f64> = (0..n).map(|i| (i % 1000) as f64 * 0.125).collect();
    let f2: Vec<f64> = (0..n).map(|i| (i % 200) as f64 * 0.01 + 1.0).collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&a),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&b),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&c),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&f1),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&f2),
                nulls: None,
            }),
        ],
    )
    .unwrap();

    let cases = [
        (
            "MED_SEL_62PCT",
            "SELECT a * 2 + b, (a * 2 + b) * 3 - c, f1 * f2 + f1, CASE WHEN c > 0 THEN a + b ELSE a - b END
             FROM t
             WHERE a >= -100 AND a < 600 AND b > 50 AND (a + b) * 2 > c * 5",
        ),
        (
            "SPARSE_SEL_5PCT",
            "SELECT a * 2 + b, (a * 2 + b) * 3 - c, f1 * f2 + f1, CASE WHEN c > 0 THEN a + b ELSE a - b END
             FROM t
             WHERE a >= 0 AND a < 100 AND b > 250 AND (a + b) > 300",
        ),
        (
            "DENSE_CSE_PROJ",
            "SELECT a * 2 + b, (a * 2 + b) * 3 - c, (a * 2 + b) + (f1 * f2), f1 * f2 + f1, CASE WHEN c > 0 THEN a + b ELSE a - b END
             FROM t",
        ),
    ];

    for (label, sql) in cases {
        let measure = |primitives_on: bool| {
            let global = GlobalContext::isolated()
                .env(
                    "GOOSE_EXEC_PRIMITIVES",
                    if primitives_on { "1" } else { "0" },
                )
                .build();
            let _guard = global.enter();
            let cfg = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(4096)
                .with_morsel_size(4096);
            let mut ctx = SessionContext::with_config(cfg);
            ctx.register_memory("t", (*batch.schema).clone(), vec![batch.clone()]);
            let logical = ctx.query_logical_plan(sql).unwrap();
            let optimized = ctx.optimize_logical(&logical).unwrap();
            let (warm, _) = ctx.execute_logical_plan(optimized.clone()).unwrap();
            let rows: usize = warm.iter().map(RowVector::active_rows).sum();
            let mut times = Vec::new();
            for _ in 0..7 {
                let t0 = fastant::Instant::now();
                let (out, _) = ctx.execute_logical_plan(optimized.clone()).unwrap();
                let cnt: usize = out.iter().map(RowVector::active_rows).sum();
                assert_eq!(cnt, rows);
                times.push(t0.elapsed().as_secs_f64() * 1000.0);
            }
            times.sort_by(f64::total_cmp);
            let values = warm
                .iter()
                .flat_map(|b| {
                    b.active_indices()
                        .map(|r| b.get_row(r).into_iter().map(norm_cell).collect::<Vec<_>>())
                })
                .collect::<Vec<_>>();
            (times[times.len() / 2], values)
        };

        let (base_ms, base_rows) = measure(false);
        let (prim_ms, prim_rows) = measure(true);
        assert_eq!(base_rows, prim_rows, "{label}");
        let prim_rows = prim_rows.len();
        eprintln!(
            "STANDALONE_FILTER_PROJECT_1M[{label}]: baseline={base_ms:.2}ms lane_program={prim_ms:.2}ms speedup={:.2}x rows={prim_rows}",
            base_ms / prim_ms
        );
    }
}
