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

//! End-to-end and kernel verification for lazy selection preservation, dictionary-preserving
//! arithmetic/deduplication/EXISTS, 64-lane branchless overflow detection, multi-literal LIKE,
//! in-place CASE scattering, and adaptive conjunctive/disjunctive filter reordering.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::OperatorMetrics;
use goose_exec::test_utils::operators::project::ProjectOp;
use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn eval_binary_arith_masked(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, goose_function::FunctionError> {
    FuncRegistry::get().eval_binary(op, lhs, rhs, active, &DataType::Null)
}

fn vec_scalars(v: &Vector) -> Vec<V> {
    (0..v.len()).map(|i| v.get_scalar(i)).collect()
}

fn run_sql_batches(
    sql: &str,
    tables: Vec<(&str, RowVector)>,
    batch_size: usize,
    compaction_threshold: f64,
) -> Result<Vec<RowVector>, ErrorCode> {
    let mut config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(batch_size);
    config.compaction_threshold = compaction_threshold;
    let mut ctx = SessionContext::with_config(config);
    for (name, batch) in tables {
        ctx.register_memory(name, (*batch.schema).clone(), vec![batch]);
    }
    let bound = ctx.query_logical_plan(sql).unwrap();
    let optimized = ctx.optimize_logical(&bound).unwrap();
    let (batches, _) = ctx
        .execute_logical_plan(optimized)
        .map_err(|err| err.code)?;
    Ok(batches)
}

fn collect_sorted_rows(batches: &[RowVector]) -> Vec<Vec<V>> {
    let mut rows = Vec::new();
    for batch in batches {
        for i in batch.active_indices() {
            rows.push(batch.get_row(i));
        }
    }
    rows.sort_unstable();
    rows
}

fn dict_vector(values: Vector, indices: Vec<u32>, nulls: Option<Bitmap>) -> Vector {
    Vector::Dictionary(DictionaryVector {
        indices: AlignedBuffer::from_slice(&indices),
        values: Arc::new(values.to_flat()),
        nulls,
    })
}

#[test]
fn project_preserves_lazy_selection_and_isolates_dead_lane_errors() {
    let n = 256usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("wide_s", DataType::Utf8, false),
        Field::new("wide_i", DataType::Int64, false),
    ]));
    // Only ~12% of rows have k != 0; dead lanes hold 0 and would fail 100 DIV k or overflow.
    let k_vals: Vec<V> = (0..n)
        .map(|i| {
            if i % 8 == 0 {
                V::Int64((i as i64 / 8) + 1)
            } else {
                V::Int64(0)
            }
        })
        .collect();
    let s_vals: Vec<V> = (0..n)
        .map(|i| V::Utf8(format!("wide_payload_column_value_{i:05}")))
        .collect();
    let i_vals: Vec<V> = (0..n).map(|i| V::Int64(i as i64 * 1000)).collect();

    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &k_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i_vals).unwrap(),
        ],
    )
    .unwrap();

    // Direct ProjectOp check: sparse selection + fallible arithmetic + CAST preserves lazy
    // selection (no eager compact) and zero-copy shares pass-through wide string buffers!
    let active_indices: Vec<u32> = (0..n as u32).filter(|&i| i % 8 == 0).collect();
    let sparse_batch = batch
        .clone()
        .with_selection(SelectivityVector::from_sorted_u32_indices(
            n,
            &active_indices,
        ));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("wide_s", DataType::Utf8, false),
        Field::new("wide_i", DataType::Int64, false),
        Field::new("k_plus", DataType::Int64, false),
        Field::new("k_f64", DataType::Float64, false),
        Field::new("k_div", DataType::Int64, false),
    ]));
    let col = |idx: usize| goose_ir::col_ref(sparse_batch.schema.field(idx));
    let proj = ProjectOp::new_compiled(
        vec![
            col(1),
            col(2),
            Expr::BinaryExpr {
                left: Box::new(col(0)),
                op: BinaryOp::Add,
                right: Box::new(Expr::Literal(V::Int64(10))),
                data_type: DataType::Int64,
            },
            Expr::Cast {
                expr: Box::new(col(0)),
                data_type: DataType::Float64,
            },
            Expr::BinaryExpr {
                left: Box::new(Expr::Literal(V::Int64(1000))),
                op: BinaryOp::IntDiv,
                right: Box::new(col(0)),
                data_type: DataType::Int64,
            },
        ],
        &sparse_batch.schema,
        out_schema,
        OperatorMetrics::new_arc(),
    );
    let projected = proj.process(sparse_batch.clone()).unwrap();
    assert!(
        projected.selection.is_some(),
        "ProjectOp must preserve lazy selection instead of eagerly compacting pass-through columns"
    );
    assert_eq!(projected.num_rows, n);
    assert_eq!(projected.active_rows(), n / 8);
    if let (
        Vector::Flat(FlatVector::Utf8 { buffers: in_b, .. }),
        Vector::Flat(FlatVector::Utf8 { buffers: out_b, .. }),
    ) = (sparse_batch.column(1), projected.column(0))
    {
        assert!(
            Arc::ptr_eq(in_b, out_b),
            "pass-through wide Utf8 column must be zero-copy Arc-shared"
        );
    }

    // End-to-end SQL parity + active-lane error check.
    let sql = "SELECT wide_s, wide_i, k + 10, CAST(k AS DOUBLE), 1000 DIV k FROM t WHERE k <> 0";
    let batches = run_sql_batches(sql, vec![("t", batch.clone())], n, 0.0).unwrap();
    let rows = collect_sorted_rows(&batches);
    assert_eq!(rows.len(), n / 8);

    let ref_batches = run_sql_batches(sql, vec![("t", batch.clone())], 1, 1.0).unwrap();
    assert_eq!(rows, collect_sorted_rows(&ref_batches));

    // Active-lane error must still trigger exact error code.
    let err = run_sql_batches(
        "SELECT wide_s, 1000 DIV k FROM t WHERE k >= 0",
        vec![("t", batch)],
        n,
        0.0,
    )
    .unwrap_err();
    assert_eq!(err, ErrorCode::DivisionByZero);
}

#[test]
fn dictionary_arith_and_sparse_active_and_64lane_overflow() {
    // 1. Dictionary-preserving arithmetic: Dict op Const, Const op Dict, same-codes Dict op Dict,
    // and unary neg/abs/bit_not.
    let dict_vals = Vector::from_scalars(
        &DataType::Int64,
        &[
            V::Int64(-15),
            V::Int64(0),
            V::Int64(7),
            V::Null(DataType::Int64),
            V::Int64(42),
        ],
    )
    .unwrap();
    let indices: Vec<u32> = (0..200).map(|i| (i % 5) as u32).collect();
    let d_vec = dict_vector(dict_vals, indices, None);
    let f_vec = Vector::Flat(d_vec.to_flat());
    let c_vec = Vector::new_constant(V::Int64(3), 200);

    for op in [
        BinaryOp::Add,
        BinaryOp::Sub,
        BinaryOp::Mul,
        BinaryOp::BitAnd,
        BinaryOp::BitOr,
        BinaryOp::BitXor,
    ] {
        let dc = eval_binary_arith_masked(op, &d_vec, &c_vec, None).unwrap();
        assert!(
            matches!(dc, Vector::Dictionary(_)),
            "Dict {op:?} Const should stay dictionary-encoded"
        );
        let fc = eval_binary_arith_masked(op, &f_vec, &c_vec, None).unwrap();
        assert_eq!(vec_scalars(&dc), vec_scalars(&fc));

        let cd = eval_binary_arith_masked(op, &c_vec, &d_vec, None).unwrap();
        assert!(
            matches!(cd, Vector::Dictionary(_)),
            "Const {op:?} Dict should stay dictionary-encoded"
        );
        let cf = eval_binary_arith_masked(op, &c_vec, &f_vec, None).unwrap();
        assert_eq!(vec_scalars(&cd), vec_scalars(&cf));

        // Same-code-buffer Dict op Dict (like `(d + 1) * (d - 2)`).
        let dd = eval_binary_arith_masked(op, &d_vec, &d_vec, None).unwrap();
        assert!(
            matches!(dd, Vector::Dictionary(_)),
            "Same-codes Dict {op:?} Dict should stay dictionary-encoded"
        );
        let ff = eval_binary_arith_masked(op, &f_vec, &f_vec, None).unwrap();
        assert_eq!(vec_scalars(&dd), vec_scalars(&ff));
    }

    let reg = FuncRegistry::get();
    for (dict_res, flat_res) in [
        (
            reg.eval_unary(UnaryOp::Neg, &d_vec, None, &DataType::Int64)
                .unwrap(),
            reg.eval_unary(UnaryOp::Neg, &f_vec, None, &DataType::Int64)
                .unwrap(),
        ),
        (
            reg.eval_scalar(
                ScalarFunc::Abs,
                &[&d_vec],
                None,
                &DataType::Int64,
                d_vec.len(),
            )
            .unwrap(),
            reg.eval_scalar(
                ScalarFunc::Abs,
                &[&f_vec],
                None,
                &DataType::Int64,
                f_vec.len(),
            )
            .unwrap(),
        ),
        (
            reg.eval_unary(UnaryOp::BitNot, &d_vec, None, &DataType::Int64)
                .unwrap(),
            reg.eval_unary(UnaryOp::BitNot, &f_vec, None, &DataType::Int64)
                .unwrap(),
        ),
    ] {
        assert!(matches!(dict_res, Vector::Dictionary(_)));
        assert_eq!(vec_scalars(&dict_res), vec_scalars(&flat_res));
    }

    // 2. Sparse active mask (<= 25% active) skips dead lanes with overflowing/div0 values.
    let len = 256usize;
    let lhs = Vector::from_scalars(
        &DataType::Int64,
        &(0..len)
            .map(|i| {
                if i % 16 == 3 {
                    V::Int64(i as i64 * 10)
                } else {
                    V::Int64(i64::MAX)
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let rhs = Vector::from_scalars(
        &DataType::Int64,
        &(0..len)
            .map(|i| {
                if i % 16 == 3 {
                    V::Int64(5)
                } else {
                    V::Int64(0)
                }
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let active_rows: Vec<u32> = (3..len).step_by(16).map(|i| i as u32).collect();
    let sel = SelectivityVector::from_sorted_u32_indices(len, &active_rows);
    let add_sparse = eval_binary_arith_masked(
        BinaryOp::Add,
        &lhs,
        &Vector::new_constant(V::Int64(7), len),
        Some(&sel),
    )
    .unwrap();
    let div_sparse = eval_binary_arith_masked(BinaryOp::IntDiv, &lhs, &rhs, Some(&sel)).unwrap();
    for i in (3..len).step_by(16) {
        assert_eq!(add_sparse.get_scalar(i), V::Int64(i as i64 * 10 + 7));
        assert_eq!(div_sparse.get_scalar(i), V::Int64((i as i64 * 10) / 5));
    }

    // 3. 64-lane branchless overflow detection across all 8 integer types (2 full tiles + 7 tail).
    let n = 135usize;
    macro_rules! check_int_overflow {
        ($dt:expr, $variant:ident, $ty:ty, $max:expr, $one:expr) => {{
            // Valid non-overflowing batch.
            let a_ok = Vector::from_scalars(
                &$dt,
                &(0..n)
                    .map(|i| V::$variant((i % 7) as $ty))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let b_ok = Vector::from_scalars(
                &$dt,
                &(0..n)
                    .map(|i| V::$variant(((i + 3) % 7) as $ty))
                    .collect::<Vec<_>>(),
            )
            .unwrap();
            let sum = eval_binary_arith_masked(BinaryOp::Add, &a_ok, &b_ok, None).unwrap();
            for i in 0..n {
                assert_eq!(
                    sum.get_scalar(i),
                    V::$variant((i % 7) as $ty + ((i + 3) % 7) as $ty)
                );
            }

            // Overflow at lane 0 (tile 0), lane 73 (tile 1), and lane 134 (tail) for both Add and
            // Sub.
            for bad_lane in [0usize, 73, 134] {
                let mut vals = vec![$one; n];
                vals[bad_lane] = $max;
                let a = Vector::Flat(FlatVector::$variant {
                    values: AlignedBuffer::from_slice(&vals),
                    nulls: None,
                });
                let b = Vector::new_constant(V::$variant($one), n);
                let b_flat = Vector::Flat(FlatVector::$variant {
                    values: AlignedBuffer::from_slice(&vec![$one; n]),
                    nulls: None,
                });
                let err = eval_binary_arith_masked(BinaryOp::Add, &a, &b, None).unwrap_err();
                assert_eq!(err.code, ErrorCode::Overflow);
                let err_ss =
                    eval_binary_arith_masked(BinaryOp::Add, &a, &b_flat, None).unwrap_err();
                assert_eq!(err_ss.code, ErrorCode::Overflow);

                // If bad_lane is NULL, Add overflow must be masked off cleanly.
                let mut valid = MutableBitmap::new_all_set(n);
                valid.unset(bad_lane);
                let a_null = Vector::Flat(FlatVector::$variant {
                    values: AlignedBuffer::from_slice(&vals),
                    nulls: Some(valid.freeze()),
                });
                let ok = eval_binary_arith_masked(BinaryOp::Add, &a_null, &b, None).unwrap();
                assert_eq!(ok.get_scalar(bad_lane), V::Null($dt));
                let ok_ss =
                    eval_binary_arith_masked(BinaryOp::Add, &a_null, &b_flat, None).unwrap();
                assert_eq!(ok_ss.get_scalar(bad_lane), V::Null($dt));

                // Sub underflow: MIN - 1 (signed) or 0 - 1 (unsigned).
                let mut sub_vals = vec![$one; n];
                sub_vals[bad_lane] = <$ty>::MIN;
                let sub_a = Vector::Flat(FlatVector::$variant {
                    values: AlignedBuffer::from_slice(&sub_vals),
                    nulls: None,
                });
                let sub_err =
                    eval_binary_arith_masked(BinaryOp::Sub, &sub_a, &b, None).unwrap_err();
                assert_eq!(sub_err.code, ErrorCode::Overflow);
                let sub_err_ss =
                    eval_binary_arith_masked(BinaryOp::Sub, &sub_a, &b_flat, None).unwrap_err();
                assert_eq!(sub_err_ss.code, ErrorCode::Overflow);
                let mut sub_valid = MutableBitmap::new_all_set(n);
                sub_valid.unset(bad_lane);
                let sub_null = Vector::Flat(FlatVector::$variant {
                    values: AlignedBuffer::from_slice(&sub_vals),
                    nulls: Some(sub_valid.freeze()),
                });
                let sub_ok = eval_binary_arith_masked(BinaryOp::Sub, &sub_null, &b, None).unwrap();
                assert_eq!(sub_ok.get_scalar(bad_lane), V::Null($dt));
                let sub_ok_ss =
                    eval_binary_arith_masked(BinaryOp::Sub, &sub_null, &b_flat, None).unwrap();
                assert_eq!(sub_ok_ss.get_scalar(bad_lane), V::Null($dt));
            }
        }};
    }

    check_int_overflow!(DataType::Int8, Int8, i8, i8::MAX, 1i8);
    check_int_overflow!(DataType::Int16, Int16, i16, i16::MAX, 1i16);
    check_int_overflow!(DataType::Int32, Int32, i32, i32::MAX, 1i32);
    check_int_overflow!(DataType::Int64, Int64, i64, i64::MAX, 1i64);
    check_int_overflow!(DataType::UInt8, UInt8, u8, u8::MAX, 1u8);
    check_int_overflow!(DataType::UInt16, UInt16, u16, u16::MAX, 1u16);
    check_int_overflow!(DataType::UInt32, UInt32, u32, u32::MAX, 1u32);
    check_int_overflow!(DataType::UInt64, UInt64, u64, u64::MAX, 1u64);
}

#[test]
fn dict_fastpaths_for_set_ops_semi_filter_and_exists() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, false),
    ]));
    let l_dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            V::Utf8("alpha".into()),
            V::Utf8("beta".into()),
            V::Utf8("gamma".into()),
            V::Null(DataType::Utf8),
            V::Utf8("delta_long_string_value_0123456789".into()),
        ],
    )
    .unwrap();
    let r_dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            V::Utf8("beta".into()),
            V::Utf8("delta_long_string_value_0123456789".into()),
            V::Null(DataType::Utf8),
            V::Utf8("omega".into()),
        ],
    )
    .unwrap();

    let l_indices: Vec<u32> = (0..300).map(|i| (i * 7 % 5) as u32).collect();
    let r_indices: Vec<u32> = (0..180).map(|i| (i * 3 % 4) as u32).collect();

    let l_dict = dict_vector(l_dict_vals.clone(), l_indices.clone(), None);
    let r_dict = dict_vector(r_dict_vals.clone(), r_indices.clone(), None);
    let l_flat = Vector::Flat(l_dict.to_flat());
    let r_flat = Vector::Flat(r_dict.to_flat());

    let l_v = Vector::from_scalars(
        &DataType::Int64,
        &(0..300).map(|i| V::Int64(i as i64)).collect::<Vec<_>>(),
    )
    .unwrap();
    let r_v = Vector::from_scalars(
        &DataType::Int64,
        &(0..180).map(|i| V::Int64(i as i64)).collect::<Vec<_>>(),
    )
    .unwrap();

    let make_batch = |k: Vector, v: Vector| RowVector::new(schema.clone(), vec![k, v]).unwrap();

    let queries = [
        "SELECT k FROM l INTERSECT SELECT k FROM r",
        "SELECT k FROM l INTERSECT ALL SELECT k FROM r",
        "SELECT k FROM l EXCEPT SELECT k FROM r",
        "SELECT k FROM l EXCEPT ALL SELECT k FROM r",
        "SELECT DISTINCT k FROM l",
        "SELECT l.v, l.k FROM l WHERE EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "SELECT l.v, l.k FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.k = l.k)",
        "SELECT l.v, l.k FROM l WHERE l.k IN (SELECT r.k FROM r)",
    ];

    for sql in queries {
        let dict_rows = collect_sorted_rows(
            &run_sql_batches(
                sql,
                vec![
                    ("l", make_batch(l_dict.clone(), l_v.clone())),
                    ("r", make_batch(r_dict.clone(), r_v.clone())),
                ],
                64,
                0.0,
            )
            .unwrap(),
        );
        let flat_rows = collect_sorted_rows(
            &run_sql_batches(
                sql,
                vec![
                    ("l", make_batch(l_flat.clone(), l_v.clone())),
                    ("r", make_batch(r_flat.clone(), r_v.clone())),
                ],
                64,
                0.0,
            )
            .unwrap(),
        );
        assert_eq!(dict_rows, flat_rows, "mismatch for sql: {sql}");
    }
}

#[test]
fn swar_like_multi_literal_and_multi_slot_cache() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    let samples = [
        Some(""),
        Some("alpha_beta_gamma"),
        Some("pre_middle_one_middle_two_suf"),
        Some("pre_middle_two_middle_one_suf"),
        Some("abc"),
        Some("abbc"),
        Some("0123456789abcdef_needle_0123456789abcdef"),
        Some("日本語のテスト文字列_中核_末尾"),
        Some("a_b_c_d"),
        Some("a_b%c"),
        None,
    ];
    let id_col = Vector::from_scalars(
        &DataType::Int64,
        &(0..samples.len())
            .map(|i| V::Int64(i as i64))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let s_col = Vector::from_scalars(
        &DataType::Utf8,
        &samples
            .iter()
            .map(|s| match s {
                Some(v) => V::Utf8((*v).to_owned()),
                None => V::Null(DataType::Utf8),
            })
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let flat_batch = RowVector::new(schema.clone(), vec![id_col.clone(), s_col.clone()]).unwrap();
    let dict_batch = RowVector::new(
        schema,
        vec![
            id_col,
            dict_vector(s_col, (0..samples.len() as u32).collect(), None),
        ],
    )
    .unwrap();

    // Exercises multi-literal (%a%b%c%, pre%mid%suf, overlapping ab%bc, UTF-8),
    // SWAR contains (>8B haystack), plus 6 distinct regex-backed `_` patterns in one query.
    let sql = "SELECT id,
                      s LIKE '%alpha%beta%gamma%',
                      s LIKE 'pre%middle_one%middle_two%suf',
                      s LIKE 'ab%bc',
                      s LIKE '%needle%',
                      s LIKE '%日本%中核%末尾',
                      s LIKE 'a_b_c_d',
                      s LIKE 'a!_b!%c' ESCAPE '!',
                      s LIKE '_lpha%',
                      s LIKE '%_beta_%',
                      s LIKE '__c',
                      s LIKE '___c',
                      s LIKE '0123_5678%',
                      s LIKE '%0123_5678%'
               FROM t";

    let flat_rows =
        collect_sorted_rows(&run_sql_batches(sql, vec![("t", flat_batch)], 4, 0.0).unwrap());
    let dict_rows =
        collect_sorted_rows(&run_sql_batches(sql, vec![("t", dict_batch)], 4, 0.0).unwrap());
    assert_eq!(flat_rows, dict_rows);

    let row = |id: i64| flat_rows.iter().find(|r| r[0] == V::Int64(id)).unwrap();
    assert_eq!(row(1)[1], V::Boolean(true)); // alpha_beta_gamma LIKE %alpha%beta%gamma%
    assert_eq!(row(2)[2], V::Boolean(true)); // pre_middle_one_middle_two_suf
    assert_eq!(row(3)[2], V::Boolean(false)); // wrong order: middle_two before middle_one
    assert_eq!(row(4)[3], V::Boolean(false)); // "abc" does NOT match "ab%bc"
    assert_eq!(row(5)[3], V::Boolean(true)); // "abbc" DOES match "ab%bc"
    assert_eq!(row(6)[4], V::Boolean(true)); // long haystack SWAR contains
    assert_eq!(row(7)[5], V::Boolean(true)); // UTF-8 multi-literal
    assert_eq!(row(8)[6], V::Boolean(true)); // a_b_c_d
    assert_eq!(row(9)[7], V::Boolean(true)); // ESCAPE '!'
    assert_eq!(row(10)[1], V::Null(DataType::Boolean)); // NULL propagation
}

#[test]
fn case_when_in_place_scatter_and_simple_case_selection() {
    let n = 192usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal(12, 2), true),
    ]));

    let make_batch = |dict: bool| {
        let id = Vector::from_scalars(
            &DataType::Int64,
            &(0..n).map(|i| V::Int64(i as i64)).collect::<Vec<_>>(),
        )
        .unwrap();
        let k_raw = Vector::from_scalars(
            &DataType::Int64,
            &(0..n)
                .map(|i| {
                    if i % 13 == 0 {
                        V::Null(DataType::Int64)
                    } else {
                        V::Int64((i % 5) as i64)
                    }
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let s_raw = Vector::from_scalars(
            &DataType::Utf8,
            &(0..n)
                .map(|i| match i % 6 {
                    0 => V::Null(DataType::Utf8),
                    1 => V::Utf8("short".into()),
                    2 => V::Utf8("inline12byte".into()),
                    3 => V::Utf8(format!("out_of_line_payload_branch_a_{i:04}")),
                    4 => V::Utf8(format!("out_of_line_payload_branch_b_{i:04}")),
                    _ => V::Utf8("".into()),
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let f_raw = Vector::from_scalars(
            &DataType::Float64,
            &(0..n)
                .map(|i| match i % 4 {
                    0 => V::Float64(-0.0),
                    1 => V::Float64(1.5 * i as f64),
                    2 => V::Null(DataType::Float64),
                    _ => V::Float64(f64::NAN),
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let d_raw = Vector::from_scalars(
            &DataType::Decimal(12, 2),
            &(0..n)
                .map(|i| {
                    if i % 7 == 0 {
                        V::Null(DataType::Decimal(12, 2))
                    } else {
                        V::Decimal128(i as i128 * 125, 12, 2)
                    }
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();

        let wrap = |v: Vector| {
            if dict {
                dict_vector(v, (0..n as u32).collect(), None)
            } else {
                v
            }
        };
        RowVector::new(
            schema.clone(),
            vec![id, wrap(k_raw), wrap(s_raw), wrap(f_raw), wrap(d_raw)],
        )
        .unwrap()
    };

    // Exercises:
    // 1. Simple CASE with unreachable fallible branch (`WHEN 999 THEN 100 DIV 0`) and guarded `DIV
    //    k`
    // 2. General CASE across Int64, Boolean, Float64, Decimal(12,2), Utf8 (inline + out-of-line +
    //    const + NULL)
    let sql = "SELECT id,
                      CASE k WHEN 0 THEN 0 WHEN 999 THEN 100 DIV 0 WHEN 1 THEN 100 DIV k ELSE k * 10 END,
                      CASE WHEN k IS NULL THEN NULL WHEN k = 0 THEN TRUE WHEN k = 1 THEN FALSE ELSE id % 2 = 0 END,
                      CASE WHEN k = 0 THEN f WHEN k = 1 THEN -f WHEN k = 2 THEN 0.0 ELSE NULL END,
                      CASE WHEN k = 0 THEN d + 1 WHEN k = 1 THEN d * 2 ELSE NULL END,
                      CASE WHEN k IS NULL THEN 'null_case_out_of_line_constant'
                           WHEN k = 0 THEN s
                           WHEN k = 1 THEN 'tiny'
                           WHEN k = 2 THEN CONCAT(s, '_suffix_out_of_line')
                           ELSE NULL END
               FROM t WHERE id % 3 <> 1";

    let ref_rows =
        collect_sorted_rows(&run_sql_batches(sql, vec![("t", make_batch(false))], 1, 1.0).unwrap());
    for size in [7, 64, 192] {
        for dict in [false, true] {
            let got = collect_sorted_rows(
                &run_sql_batches(sql, vec![("t", make_batch(dict))], size, 0.0).unwrap(),
            );
            assert_eq!(got, ref_rows, "CASE mismatch for size={size}, dict={dict}");
        }
    }
}

#[test]
fn adaptive_filter_reordering_preserves_results_and_fallible_barriers() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    // 40 batches * 256 rows = 10_240 rows to exercise warmup, periodic sampling, and reordering.
    let n = 10_240usize;
    let id: Vec<V> = (0..n).map(|i| V::Int64(i as i64)).collect();
    // `a` passes 100% of rows on first 10_000 rows, then holds 0 on the final 240 rows!
    let a: Vec<V> = (0..n)
        .map(|i| V::Int64(if i < 10_000 { (i % 50) as i64 + 1 } else { 0 }))
        .collect();
    // `b = 7` eliminates ~98% of rows immediately.
    let b: Vec<V> = (0..n).map(|i| V::Int64((i % 50) as i64)).collect();
    let s: Vec<V> = (0..n)
        .map(|i| V::Utf8(format!("prefix_{:04}_middle_suffix", i % 64)))
        .collect();

    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &id).unwrap(),
            Vector::from_scalars(&DataType::Int64, &a).unwrap(),
            Vector::from_scalars(&DataType::Int64, &b).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &s).unwrap(),
        ],
    )
    .unwrap();

    // 1. Infallible AND & OR predicates across 40 batches: exact match against batch_size=1.
    for sql in [
        "SELECT id FROM t WHERE s LIKE '%middle%' AND a >= 0 AND b = 7",
        "SELECT id FROM t WHERE s LIKE '%never_matches%' OR b = 7 OR a = 0",
    ] {
        let got = collect_sorted_rows(
            &run_sql_batches(sql, vec![("t", batch.clone())], 256, 0.0).unwrap(),
        );
        let expected =
            collect_sorted_rows(&run_sql_batches(sql, vec![("t", batch.clone())], 1, 1.0).unwrap());
        assert_eq!(got, expected, "adaptive filter mismatch for {sql}");
    }

    // 2. Fallible guard barrier: `a <> 0` passes 100% for the first 39 batches while
    // `100 DIV a = 2` eliminates ~98%, then batch 40 has `a = 0`.
    // Adaptive reordering MUST NOT reorder `100 DIV a = 2` ahead of `a <> 0`!
    let guarded_sql = "SELECT id FROM t WHERE a <> 0 AND 100 DIV a = 2";
    let got = collect_sorted_rows(
        &run_sql_batches(guarded_sql, vec![("t", batch.clone())], 256, 0.0).unwrap(),
    );
    let expected =
        collect_sorted_rows(&run_sql_batches(guarded_sql, vec![("t", batch)], 1, 1.0).unwrap());
    assert_eq!(got, expected);
    assert!(!got.is_empty());
}

#[test]
fn swar_like_no_borrow_false_positives_mixed_except_and_concurrent_adaptive_order() {
    // 1. SWAR zero-byte borrow-propagation regression (`'`' ^ 'a' == 0x01` and `'c' ^ 'b' ==
    //    0x01`).
    let s_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let s_batch = RowVector::new(
        Arc::clone(&s_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[V::Int64(0), V::Int64(1), V::Int64(2), V::Int64(3)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    V::Utf8("a`bxxxxxx".into()),
                    V::Utf8("xabcxxxxx".into()),
                    V::Utf8("01234567ab".into()),
                    V::Utf8("01234567abb".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let like_rows = collect_sorted_rows(
        &run_sql_batches(
            "SELECT id, s LIKE '%ab%', s LIKE '%abb%' FROM t",
            vec![("t", s_batch)],
            4,
            0.0,
        )
        .unwrap(),
    );
    let r = |id: i64| like_rows.iter().find(|row| row[0] == V::Int64(id)).unwrap();
    assert_eq!(r(0)[1], V::Boolean(false)); // 'a`bxxxxxx' MUST NOT match '%ab%'
    assert_eq!(r(1)[2], V::Boolean(false)); // 'xabcxxxxx' MUST NOT match '%abb%'
    assert_eq!(r(2)[1], V::Boolean(true)); // '01234567ab' matches '%ab%'
    assert_eq!(r(3)[2], V::Boolean(true)); // '01234567abb' matches '%abb%'

    // 2. Mixed Flat + Dictionary left batches in `EXCEPT` must deduplicate across batch encodings.
    let k_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)]));
    let left_flat = RowVector::new(
        Arc::clone(&k_schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    V::Utf8("alpha".into()),
                    V::Utf8("beta".into()),
                    V::Utf8("alpha".into()),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            V::Utf8("alpha".into()),
            V::Utf8("gamma".into()),
            V::Utf8("beta".into()),
        ],
    )
    .unwrap();
    let left_dict = RowVector::new(
        Arc::clone(&k_schema),
        vec![dict_vector(dict_vals, vec![0, 1, 2, 0, 1, 0, 2, 1], None)],
    )
    .unwrap();
    let right_batch = RowVector::new(
        Arc::clone(&k_schema),
        vec![Vector::from_scalars(&DataType::Utf8, &[V::Utf8("beta".into())]).unwrap()],
    )
    .unwrap();
    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(64);
    cfg.compaction_threshold = 0.0;
    let mut ctx = SessionContext::with_config(cfg);
    ctx.register_memory("l", (*k_schema).clone(), vec![left_flat, left_dict]);
    ctx.register_memory("r", (*k_schema).clone(), vec![right_batch]);
    let bound = ctx
        .query_logical_plan("SELECT k FROM l EXCEPT SELECT k FROM r")
        .unwrap();
    let opt = ctx.optimize_logical(&bound).unwrap();
    let (batches, _) = ctx.execute_logical_plan(opt).unwrap();
    let except_rows = collect_sorted_rows(&batches);
    assert_eq!(
        except_rows,
        vec![vec![V::Utf8("alpha".into())], vec![V::Utf8("gamma".into())]],
        "mixed Flat + Dictionary EXCEPT must deduplicate keys emitted in earlier Flat batches"
    );

    // 3. Multi-threaded concurrent AdaptiveOrder stress test (8 drivers sharing one FilterOp
    // across 160+ batches): verify zero torn permutations (exact match on both AND and OR).
    let mt_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let batches_mt: Vec<RowVector> = (0..160usize)
        .map(|bi| {
            let n = 64usize;
            let base = (bi * n) as i64;
            RowVector::new(
                Arc::clone(&mt_schema),
                vec![
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..n)
                            .map(|i| V::Int64(base + i as i64))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..n)
                            .map(|i| V::Int64(((bi + i) % 10) as i64))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(0..n)
                            .map(|i| V::Int64(((bi * 3 + i) % 25) as i64))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &(0..n)
                            .map(|i| V::Utf8(format!("rec_{:03}_mid_end", (bi + i) % 32)))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
        })
        .collect();

    for sql in [
        "SELECT id FROM t WHERE s LIKE '%mid%' AND a >= 2 AND b = 5",
        "SELECT id FROM t WHERE s LIKE '%nope%' OR a = 9 OR b = 5",
    ] {
        let mut cfg_1 = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(64);
        cfg_1.compaction_threshold = 0.0;
        let mut ctx_1 = SessionContext::with_config(cfg_1);
        ctx_1.register_memory("t", (*mt_schema).clone(), batches_mt.clone());
        let b1 = ctx_1.query_logical_plan(sql).unwrap();
        let o1 = ctx_1.optimize_logical(&b1).unwrap();
        let ref_rows = collect_sorted_rows(&ctx_1.execute_logical_plan(o1).unwrap().0);

        let mut cfg_8 = ExecutionConfig::default()
            .with_num_drivers(8)
            .with_batch_size(64);
        cfg_8.compaction_threshold = 0.0;
        let mut ctx_8 = SessionContext::with_config(cfg_8);
        ctx_8.register_memory("t", (*mt_schema).clone(), batches_mt.clone());
        let b8 = ctx_8.query_logical_plan(sql).unwrap();
        let o8 = ctx_8.optimize_logical(&b8).unwrap();
        let par_rows = collect_sorted_rows(&ctx_8.execute_logical_plan(o8).unwrap().0);

        assert_eq!(
            par_rows, ref_rows,
            "8-driver concurrent AdaptiveOrder mismatch for {sql}"
        );
    }
}
