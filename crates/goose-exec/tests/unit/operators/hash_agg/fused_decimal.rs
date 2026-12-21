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

use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::filtered;
use goose_exec::test_utils::operators::hash_agg::fused_decimal::*;
use goose_exec::test_utils::operators::hash_agg::numeric::NumericAcc;
use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
use goose_exec::test_utils::operators::hash_agg::slot::ColumnarAccs;
use goose_exec::test_utils::operators::hash_agg::slot::typed::TypedAccCol;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn dec_vec(values: Vec<i128>, precision: u8, scale: i8, nulls: Option<Bitmap>) -> Vector {
    Vector::Flat(FlatVector::Decimal128 {
        values: values.into(),
        precision,
        scale,
        nulls,
    })
}

fn q01_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("q", DataType::Decimal(15, 2), true),
        Field::new("ep", DataType::Decimal(15, 2), true),
        Field::new("d", DataType::Decimal(15, 2), true),
        Field::new("t", DataType::Decimal(15, 2), true),
    ]))
}

fn q01_specs(schema: &Schema) -> Arc<Vec<AggSpec>> {
    let one = lit(ScalarValue::Decimal128(100, 15, 2));
    let one_minus_d_dt = goose_ir::decimal::arithmetic_type(
        &DataType::Decimal(15, 2),
        BinaryOp::Sub,
        &DataType::Decimal(15, 2),
    )
    .unwrap();
    let one_minus_d = Expr::BinaryExpr {
        left: Box::new(one.clone()),
        op: BinaryOp::Sub,
        right: Box::new(col("d")),
        data_type: one_minus_d_dt.clone(),
    };
    let one_plus_t_dt = goose_ir::decimal::arithmetic_type(
        &DataType::Decimal(15, 2),
        BinaryOp::Add,
        &DataType::Decimal(15, 2),
    )
    .unwrap();
    let one_plus_t = Expr::BinaryExpr {
        left: Box::new(one),
        op: BinaryOp::Add,
        right: Box::new(col("t")),
        data_type: one_plus_t_dt.clone(),
    };
    let disc_price_dt = goose_ir::decimal::arithmetic_type(
        &DataType::Decimal(15, 2),
        BinaryOp::Mul,
        &one_minus_d_dt,
    )
    .unwrap();
    let disc_price = Expr::BinaryExpr {
        left: Box::new(col("ep")),
        op: BinaryOp::Mul,
        right: Box::new(one_minus_d),
        data_type: disc_price_dt.clone(),
    };
    let charge_dt =
        goose_ir::decimal::arithmetic_type(&disc_price_dt, BinaryOp::Mul, &one_plus_t_dt).unwrap();
    let charge = Expr::BinaryExpr {
        left: Box::new(disc_price.clone()),
        op: BinaryOp::Mul,
        right: Box::new(one_plus_t),
        data_type: charge_dt,
    };
    let agg = |func: AggFunc, arg: Option<Expr>| Expr::Aggregate {
        func,
        args: arg.into_iter().collect(),
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Null,
        ignore_nulls: false,
        limit: None,
    };
    let exprs = [
        agg(AggFunc::Sum, Some(col("q"))),
        agg(AggFunc::Sum, Some(col("ep"))),
        agg(AggFunc::Sum, Some(disc_price)),
        agg(AggFunc::Sum, Some(charge)),
        agg(AggFunc::Avg, Some(col("q"))),
        agg(AggFunc::Avg, Some(col("ep"))),
        agg(AggFunc::Avg, Some(col("d"))),
        agg(AggFunc::Count, None),
    ];
    Arc::new(
        exprs
            .iter()
            .map(|e| AggSpec::from_expr(e, schema).unwrap())
            .collect(),
    )
}

fn emit_scalars(accs: &ColumnarAccs, num_groups: usize) -> Vec<Vec<ScalarValue>> {
    accs.emit_columns(0, num_groups, HashAggMode::Single)
        .unwrap()
        .into_iter()
        .map(|c| (0..c.len()).map(|i| c.get_scalar(i)).collect())
        .collect()
}

#[test]
fn fused_q01_matches_fallback_across_chunks_selection_and_global() {
    let schema = q01_schema();
    let specs = q01_specs(&schema);
    let plan = FusedDecimalPlan::compile(&specs).expect("Q01 specs should compile");

    // > CHUNK_ROWS (4096) rows including negative values and exact mag_bits boundaries.
    let n = 5000usize;
    let q: Vec<i128> = (0..n).map(|i| ((i as i128 % 50) + 1) * 100).collect();
    let ep: Vec<i128> = (0..n)
        .map(|i| {
            if i == 0 {
                -(1i128 << 27)
            } else if i == 1 {
                (1i128 << 27) - 1
            } else {
                ((i as i128 % 9000) + 100) * 100
            }
        })
        .collect();
    let d: Vec<i128> = (0..n)
        .map(|i| {
            if i == 2 {
                -(1i128 << 11)
            } else {
                i as i128 % 11
            }
        })
        .collect();
    let t: Vec<i128> = (0..n).map(|i| i as i128 % 9).collect();
    let gids: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();

    let dense_batch = RowVector::new(
        schema.clone(),
        vec![
            dec_vec(q.clone(), 15, 2, None),
            dec_vec(ep.clone(), 15, 2, None),
            dec_vec(d.clone(), 15, 2, None),
            dec_vec(t.clone(), 15, 2, None),
        ],
    )
    .unwrap();

    // 1. Dense grouped (4 groups, > 4096 rows)
    let mut fused_acc = ColumnarAccs::new(specs.clone());
    let mut ref_acc = ColumnarAccs::new(specs.clone());
    for _ in 0..4 {
        fused_acc.push_group();
        ref_acc.push_group();
    }
    assert!(try_update(
        &plan,
        &mut fused_acc,
        4,
        &dense_batch,
        Some(&gids),
        &[],
        n
    ));
    let ref_args = filtered::arguments(&specs, &dense_batch).unwrap();
    filtered::update(&mut ref_acc, n, Some(&gids), &[], &ref_args);
    assert_eq!(emit_scalars(&fused_acc, 4), emit_scalars(&ref_acc, 4));

    // 2. Sparse filtered batch (active subset)
    let mask_bools: Vec<bool> = (0..n).map(|i| i % 3 != 0).collect();
    let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(&mask_bools));
    let rows: Vec<usize> = sel.iter_selected().collect();
    let sparse_gids: Vec<u32> = rows.iter().map(|&r| (r % 4) as u32).collect();
    let sparse_batch = dense_batch.clone().with_selection(sel);

    let mut fused_sparse = ColumnarAccs::new(specs.clone());
    let mut ref_sparse = ColumnarAccs::new(specs.clone());
    for _ in 0..4 {
        fused_sparse.push_group();
        ref_sparse.push_group();
    }
    assert!(try_update(
        &plan,
        &mut fused_sparse,
        4,
        &sparse_batch,
        Some(&sparse_gids),
        &rows,
        rows.len(),
    ));
    let ref_sparse_args = filtered::arguments(&specs, &sparse_batch).unwrap();
    filtered::update(
        &mut ref_sparse,
        rows.len(),
        Some(&sparse_gids),
        &rows,
        &ref_sparse_args,
    );
    assert_eq!(emit_scalars(&fused_sparse, 4), emit_scalars(&ref_sparse, 4));

    // 3. Global (gids = None)
    let mut fused_global = ColumnarAccs::new(specs.clone());
    let mut ref_global = ColumnarAccs::new(specs.clone());
    fused_global.push_group();
    ref_global.push_group();
    assert!(try_update(
        &plan,
        &mut fused_global,
        1,
        &dense_batch,
        None,
        &[],
        n
    ));
    filtered::update(&mut ref_global, n, None, &[], &ref_args);
    assert_eq!(emit_scalars(&fused_global, 1), emit_scalars(&ref_global, 1));
}

#[test]
fn fused_plan_bails_atomically_on_nulls_wide_values_and_prefix_wrap() {
    let schema = q01_schema();
    let specs = q01_specs(&schema);
    let plan = FusedDecimalPlan::compile(&specs).expect("Q01 specs should compile");

    let make_accs = || {
        let mut a = ColumnarAccs::new(specs.clone());
        a.push_group();
        a
    };

    // 1. NULL in input -> returns false with accumulators untouched.
    let nulls = Some(Bitmap::from_bools(&[true, false, true]));
    let null_batch = RowVector::new(
        schema.clone(),
        vec![
            dec_vec(vec![100, 200, 300], 15, 2, None),
            dec_vec(vec![1000, 2000, 3000], 15, 2, nulls),
            dec_vec(vec![5, 5, 5], 15, 2, None),
            dec_vec(vec![2, 2, 2], 15, 2, None),
        ],
    )
    .unwrap();
    let mut acc = make_accs();
    let before = emit_scalars(&acc, 1);
    assert!(!try_update(&plan, &mut acc, 1, &null_batch, None, &[], 3));
    assert_eq!(emit_scalars(&acc, 1), before);

    // 2. Wide value exceeding 2^27 on ep -> returns false with accumulators untouched.
    let wide_batch = RowVector::new(
        schema.clone(),
        vec![
            dec_vec(vec![100, 200], 15, 2, None),
            dec_vec(vec![1000, 1i128 << 28], 15, 2, None),
            dec_vec(vec![5, 5], 15, 2, None),
            dec_vec(vec![2, 2], 15, 2, None),
        ],
    )
    .unwrap();
    let mut acc = make_accs();
    assert!(!try_update(&plan, &mut acc, 1, &wide_batch, None, &[], 2));
    assert_eq!(emit_scalars(&acc, 1), before);

    // 3. DecimalSum prefix-wrap guard near i128::MAX -> returns false atomically.
    let mut near_max = make_accs();
    near_max.cols[0].add_scalar_at(0, &ScalarValue::Decimal128(i128::MAX - 50, 15, 2));
    let cancel_batch = RowVector::new(
        schema.clone(),
        vec![
            dec_vec(vec![100, -100], 15, 2, None),
            dec_vec(vec![1000, 1000], 15, 2, None),
            dec_vec(vec![5, 5], 15, 2, None),
            dec_vec(vec![2, 2], 15, 2, None),
        ],
    )
    .unwrap();
    assert!(!try_update(
        &plan,
        &mut near_max,
        1,
        &cancel_batch,
        None,
        &[],
        2
    ));
    assert!(matches!(
        &near_max.cols[0],
        TypedAccCol::Numeric(NumericAcc::DecimalSum { sums, flags })
            if sums.as_slice() == [i128::MAX - 50] && flags.as_slice() == [1]
    ));
    assert!(matches!(
        &near_max.cols[7],
        TypedAccCol::Count(counts) if counts.as_slice() == [0]
    ));

    // 4. Standalone 1-step with reversed operand order `(d - 1) * ep` matches fallback.
    let one = lit(ScalarValue::Decimal128(100, 15, 2));
    let d_minus_one_dt = goose_ir::decimal::arithmetic_type(
        &DataType::Decimal(15, 2),
        BinaryOp::Sub,
        &DataType::Decimal(15, 2),
    )
    .unwrap();
    let d_minus_one = Expr::BinaryExpr {
        left: Box::new(col("d")),
        op: BinaryOp::Sub,
        right: Box::new(one),
        data_type: d_minus_one_dt.clone(),
    };
    let rev_prod_dt = goose_ir::decimal::arithmetic_type(
        &d_minus_one_dt,
        BinaryOp::Mul,
        &DataType::Decimal(15, 2),
    )
    .unwrap();
    let rev_prod = Expr::BinaryExpr {
        left: Box::new(d_minus_one),
        op: BinaryOp::Mul,
        right: Box::new(col("ep")),
        data_type: rev_prod_dt,
    };
    let s1_specs = Arc::new(vec![
        AggSpec::from_expr(
            &Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![rev_prod],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Null,
                ignore_nulls: false,
                limit: None,
            },
            &schema,
        )
        .unwrap(),
        AggSpec::from_expr(
            &Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![binary(
                    col("ep"),
                    BinaryOp::Mul,
                    lit(ScalarValue::Decimal128(100, 15, 2)),
                )],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Null,
                ignore_nulls: false,
                limit: None,
            },
            &schema,
        )
        .unwrap(),
    ]);
    // Second spec is `ep * 1` (no AdjOperand), so compile rejects cleanly.
    assert!(FusedDecimalPlan::compile(&s1_specs).is_none());

    let s1_only = Arc::new(vec![s1_specs[0].clone()]);
    let s1_plan = FusedDecimalPlan::compile(&s1_only).expect("1-step reversed should compile");
    let mut f1 = ColumnarAccs::new(s1_only.clone());
    let mut r1 = ColumnarAccs::new(s1_only.clone());
    f1.push_group();
    r1.push_group();
    assert!(try_update(
        &s1_plan,
        &mut f1,
        1,
        &cancel_batch,
        None,
        &[],
        2
    ));
    let r1_args = filtered::arguments(&s1_only, &cancel_batch).unwrap();
    filtered::update(&mut r1, 2, None, &[], &r1_args);
    assert_eq!(emit_scalars(&f1, 1), emit_scalars(&r1, 1));
}

#[derive(Clone, Copy, Debug)]
enum Enc {
    Dense128,
    Dense64,
    Dict128,
    Dict64,
}

/// Encode `DECIMAL(15, 2)` coefficients. A dictionary gets an extra entry that
/// no row references and that no fused bound admits.
fn encode(values: &[i128], enc: Enc) -> Vector {
    let narrow = |v: &[i128]| -> Vec<i64> { v.iter().map(|&x| x as i64).collect() };
    match enc {
        Enc::Dense128 => dec_vec(values.to_vec(), 15, 2, None),
        Enc::Dense64 => Vector::Flat(FlatVector::Int64 {
            values: narrow(values).into(),
            nulls: None,
        }),
        Enc::Dict128 | Enc::Dict64 => {
            let mut entries = values.to_vec();
            entries.sort_unstable();
            entries.dedup();
            let codes: Vec<u32> = values
                .iter()
                .map(|v| entries.binary_search(v).unwrap() as u32)
                .collect();
            let inner = if matches!(enc, Enc::Dict128) {
                entries.insert(0, 10_i128.pow(20));
                Vector::Flat(FlatVector::Decimal128 {
                    values: entries.into(),
                    precision: 38,
                    scale: 2,
                    nulls: None,
                })
            } else {
                entries.insert(0, i128::from(i64::MIN));
                Vector::Flat(FlatVector::Int64 {
                    values: narrow(&entries).into(),
                    nulls: None,
                })
            };
            // Entry 0 is the unreferenced one.
            let codes: Vec<u32> = codes.into_iter().map(|c| c + 1).collect();
            Vector::Dictionary(DictionaryVector {
                indices: codes.into(),
                values: Arc::new(inner.to_flat()),
                nulls: None,
            })
        }
    }
}

fn step1_specs(schema: &Schema) -> Arc<Vec<AggSpec>> {
    let dt = DataType::Decimal(15, 2);
    let one_minus_d_dt = goose_ir::decimal::arithmetic_type(&dt, BinaryOp::Sub, &dt).unwrap();
    let disc_price_dt =
        goose_ir::decimal::arithmetic_type(&dt, BinaryOp::Mul, &one_minus_d_dt).unwrap();
    let disc_price = Expr::BinaryExpr {
        left: Box::new(col("ep")),
        op: BinaryOp::Mul,
        right: Box::new(Expr::BinaryExpr {
            left: Box::new(lit(ScalarValue::Decimal128(100, 15, 2))),
            op: BinaryOp::Sub,
            right: Box::new(col("d")),
            data_type: one_minus_d_dt,
        }),
        data_type: disc_price_dt,
    };
    let agg = |func: AggFunc, arg: Option<Expr>| Expr::Aggregate {
        func,
        args: arg.into_iter().collect(),
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Null,
        ignore_nulls: false,
        limit: None,
    };
    let exprs = [
        agg(AggFunc::Sum, Some(disc_price)),
        agg(AggFunc::Sum, Some(col("q"))),
        agg(AggFunc::Avg, Some(col("t"))),
        agg(AggFunc::Count, None),
    ];
    Arc::new(
        exprs
            .iter()
            .map(|e| AggSpec::from_expr(e, schema).unwrap())
            .collect(),
    )
}

/// Runs the fused update on `encoded` for dense grouped, selected grouped and
/// global inputs, and compares each with the general path on `reference`.
fn assert_fused_matches(specs: &Arc<Vec<AggSpec>>, encoded: &RowVector, reference: &RowVector) {
    let plan = FusedDecimalPlan::compile(specs).expect("specs should compile");
    let n = reference.num_rows;
    let accs = |groups: usize| {
        let mut a = ColumnarAccs::new(specs.clone());
        for _ in 0..groups {
            a.push_group();
        }
        a
    };
    let gids: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();
    let mask: Vec<bool> = (0..n).map(|i| i % 3 != 0).collect();
    let sel = SelectivityVector::from_bitmap(Bitmap::from_bools(&mask));
    let rows: Vec<usize> = sel.iter_selected().collect();
    let sparse_gids: Vec<u32> = rows.iter().map(|&r| (r % 4) as u32).collect();
    // (groups, group ids, selected rows, uses a selection)
    type Case<'a> = (usize, Option<&'a [u32]>, &'a [usize], bool);
    let cases: [Case<'_>; 4] = [
        (4, Some(gids.as_slice()), &[][..], false),
        (4, Some(sparse_gids.as_slice()), rows.as_slice(), true),
        (1, None, &[][..], false),
        (1, None, rows.as_slice(), true),
    ];
    for (groups, case_gids, case_rows, sparse) in cases {
        let (encoded, reference) = if sparse {
            (
                encoded.clone().with_selection(sel.clone()),
                reference.clone().with_selection(sel.clone()),
            )
        } else {
            (encoded.clone(), reference.clone())
        };
        let count = if case_rows.is_empty() {
            n
        } else {
            case_rows.len()
        };
        let mut fused = accs(groups);
        assert!(try_update(
            &plan, &mut fused, groups, &encoded, case_gids, case_rows, count
        ));
        let mut expected = accs(groups);
        let args = filtered::arguments(specs, &reference).unwrap();
        filtered::update(&mut expected, count, case_gids, case_rows, &args);
        assert_eq!(
            emit_scalars(&fused, groups),
            emit_scalars(&expected, groups),
            "groups {groups} sparse {sparse}"
        );
    }
}

fn q01_columns(n: usize) -> [Vec<i128>; 4] {
    let q = (0..n).map(|i| ((i as i128 % 50) + 1) * 100).collect();
    let ep = (0..n)
        .map(|i| match i {
            0 => -(1i128 << 27),
            1 => (1i128 << 27) - 1,
            _ => ((i as i128 % 9000) + 100) * 100,
        })
        .collect();
    let d = (0..n)
        .map(|i| {
            if i == 2 {
                -(1i128 << 11)
            } else {
                i as i128 % 11
            }
        })
        .collect();
    let t = (0..n).map(|i| i as i128 % 9).collect();
    [q, ep, d, t]
}

// Exercise the kernel directly with deliberately wider dictionary entries
// and out-of-range coefficients that do not match the logical schema.
fn encoded_batch(schema: Arc<Schema>, columns: Vec<Vector>) -> RowVector {
    RowVector {
        schema,
        num_rows: columns[0].len(),
        columns,
        selection: None,
    }
}

#[test]
fn fused_plans_read_narrow_dictionary_and_mixed_encodings_like_decimal128() {
    let schema = q01_schema();
    let n = 5000usize;
    let columns = q01_columns(n);
    let batch = |encs: [Enc; 4]| {
        encoded_batch(
            schema.clone(),
            columns
                .iter()
                .zip(encs)
                .map(|(values, enc)| encode(values, enc))
                .collect(),
        )
    };
    let reference = batch([Enc::Dense128; 4]);
    let combos = [
        [Enc::Dense64; 4],
        [Enc::Dict128; 4],
        [Enc::Dict64; 4],
        [Enc::Dense64, Enc::Dense64, Enc::Dict64, Enc::Dict64],
        [Enc::Dense128, Enc::Dense64, Enc::Dict128, Enc::Dict64],
        [Enc::Dict64, Enc::Dict128, Enc::Dense64, Enc::Dense128],
    ];
    for specs in [q01_specs(&schema), step1_specs(&schema)] {
        for encs in combos {
            assert_fused_matches(&specs, &batch(encs), &reference);
        }
    }

    // Broadcast discount and tax, as a 128-bit decimal and a 64-bit decimal.
    let mut constant = columns.clone();
    constant[2] = vec![6; n];
    constant[3] = vec![-8; n];
    let reference = RowVector::new(
        schema.clone(),
        constant
            .iter()
            .map(|v| dec_vec(v.clone(), 15, 2, None))
            .collect(),
    )
    .unwrap();
    let broadcast = |value: ScalarValue| Vector::Constant(ConstantVector::new(value, n));
    let encoded = RowVector::new(
        schema.clone(),
        vec![
            encode(&constant[0], Enc::Dense64),
            encode(&constant[1], Enc::Dict64),
            broadcast(ScalarValue::Decimal128(6, 15, 2)),
            broadcast(ScalarValue::Int64(-8)),
        ],
    )
    .unwrap();
    for specs in [q01_specs(&schema), step1_specs(&schema)] {
        assert_fused_matches(&specs, &encoded, &reference);
    }
}

#[test]
fn fused_plans_reject_wide_referenced_narrow_values_atomically() {
    let schema = q01_schema();
    let specs = q01_specs(&schema);
    let plan = FusedDecimalPlan::compile(&specs).unwrap();
    let n = 64usize;
    let [q, ep, d, t] = q01_columns(n);
    let attempt = |cols: Vec<Vector>| {
        let batch = encoded_batch(schema.clone(), cols);
        let mut acc = ColumnarAccs::new(specs.clone());
        acc.push_group();
        let before = emit_scalars(&acc, 1);
        let applied = try_update(&plan, &mut acc, 1, &batch, None, &[], n);
        if !applied {
            assert_eq!(emit_scalars(&acc, 1), before);
        }
        applied
    };
    let base = || {
        vec![
            encode(&q, Enc::Dense64),
            encode(&ep, Enc::Dense64),
            encode(&d, Enc::Dict64),
            encode(&t, Enc::Dict128),
        ]
    };
    assert!(attempt(base()));

    // A dense 64-bit price above 2^27.
    let mut wide_ep = ep.clone();
    wide_ep[40] = 1 << 28;
    let mut cols = base();
    cols[1] = encode(&wide_ep, Enc::Dense64);
    assert!(!attempt(cols));

    // A referenced dictionary discount above 2^11, in either entry width.
    let mut wide_d = d.clone();
    wide_d[13] = 1 << 12;
    for enc in [Enc::Dict64, Enc::Dict128] {
        let mut cols = base();
        cols[2] = encode(&wide_d, enc);
        assert!(!attempt(cols));
    }

    // A broadcast tax above 2^11, and one that does not fit 64 bits.
    for value in [
        ScalarValue::Int64(1 << 12),
        ScalarValue::Decimal128(1 << 70, 38, 2),
    ] {
        let mut cols = base();
        cols[3] = Vector::Constant(ConstantVector::new(value, n));
        assert!(!attempt(cols));
    }

    // NULL dictionary rows and a 64-bit column whose field is not a narrow
    // decimal are not read.
    let mut cols = base();
    let Vector::Dictionary(dict) = &cols[2] else {
        unreachable!()
    };
    let mut nulls = vec![true; n];
    nulls[3] = false;
    cols[2] = Vector::Dictionary(DictionaryVector {
        nulls: Some(Bitmap::from_bools(&nulls)),
        ..dict.clone()
    });
    assert!(!attempt(cols));
    let wide_schema = Arc::new(Schema::new(vec![
        Field::new("q", DataType::Decimal(15, 2), true),
        Field::new("ep", DataType::Decimal(15, 2), true),
        Field::new("d", DataType::Decimal(15, 2), true),
        Field::new("t", DataType::Decimal(19, 2), true),
    ]));
    let batch = encoded_batch(
        wide_schema,
        vec![
            encode(&q, Enc::Dense64),
            encode(&ep, Enc::Dense64),
            encode(&d, Enc::Dense64),
            encode(&t, Enc::Dense64),
        ],
    );
    let mut acc = ColumnarAccs::new(specs.clone());
    acc.push_group();
    assert!(!try_update(&plan, &mut acc, 1, &batch, None, &[], n));
}
