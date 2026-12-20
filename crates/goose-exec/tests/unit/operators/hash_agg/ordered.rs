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

use goose_exec::test_utils::operators::hash_agg::ordered::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_ir::col;

fn sort_expr(asc: bool) -> SortExpr {
    SortExpr {
        expr: col("x"),
        asc,
        nulls_first: false,
    }
}

#[test]
fn mode_state_tie_breaks_merges_and_roundtrips_wire() {
    // Int64 tie-break: ASC picks smaller value, DESC picks larger value.
    for asc in [true, false] {
        let mut a = ModeState::new(&DataType::Int64, sort_expr(asc));
        let mut b = ModeState::new(&DataType::Int64, sort_expr(asc));
        a.add_i64(20, 1);
        a.add_i64(10, 2);
        b.add_i64(20, 1);
        b.add_i64(30, 1);
        let mut via_merge = a.clone();
        via_merge.merge(&b);
        let mut via_wire = ModeState::new(&DataType::Int64, sort_expr(asc));
        via_wire.merge_encoded(&a.encode()).unwrap();
        via_wire.merge_encoded(&b.encode()).unwrap();
        let expected = ScalarValue::Int64(if asc { 10 } else { 20 });
        assert_eq!(via_merge.finish(&DataType::Int64), expected);
        assert_eq!(via_wire.finish(&DataType::Int64), expected);
    }

    // Float64: -0.0 and +0.0 coalesce into one bucket, retaining -0.0 via total_cmp.
    let mut f_a = ModeState::new(&DataType::Float64, sort_expr(true));
    let mut f_b = ModeState::new(&DataType::Float64, sort_expr(true));
    f_a.add_f64(0.0, 1);
    f_a.add_f64(1.0, 1);
    f_b.add_f64(-0.0, 1);
    f_b.add_f64(f64::NAN, 1);
    f_a.merge(&f_b);
    let ScalarValue::Float64(got) = f_a.finish(&DataType::Float64) else {
        panic!("expected Float64 mode");
    };
    assert_eq!(got.to_bits(), (-0.0_f64).to_bits());

    // Utf8 borrowed lookup, merge, wire roundtrip, and DESC tie-break.
    let mut s_a = ModeState::new(&DataType::Utf8, sort_expr(false));
    let mut s_b = ModeState::new(&DataType::Utf8, sort_expr(false));
    s_a.add_str("alpha", 2);
    s_a.add_str("beta", 1);
    s_b.add_str("beta", 1);
    s_b.add_scalar(ScalarValue::Null(DataType::Utf8));
    let mut s_wire = ModeState::new(&DataType::Utf8, sort_expr(false));
    s_wire.merge_encoded(&s_a.encode()).unwrap();
    s_wire.merge_encoded(&s_b.encode()).unwrap();
    assert_eq!(
        s_wire.finish(&DataType::Utf8),
        ScalarValue::Utf8("beta".to_string())
    );

    // Generic (Decimal128) parity + promotion safety.
    let dec_ty = DataType::Decimal(10, 2);
    let mut g = ModeState::new(&dec_ty, sort_expr(true));
    g.add_scalar(ScalarValue::Decimal128(500, 10, 2));
    g.add_scalar(ScalarValue::Decimal128(200, 10, 2));
    g.add_scalar(ScalarValue::Decimal128(200, 10, 2));
    let mut g_wire = ModeState::new(&dec_ty, sort_expr(true));
    g_wire.merge_encoded(&g.encode()).unwrap();
    assert_eq!(g_wire.finish(&dec_ty), ScalarValue::Decimal128(200, 10, 2));
}

#[test]
fn percentile_disc_matches_sorted_reference_across_types_and_directions() {
    let quantiles = [0.0, 0.25, 0.5, 0.75, 1.0];
    let ints = [42_i64, -7, 13, 42, 0, 99, -7, 5];
    for asc in [true, false] {
        let mut reference = ints.to_vec();
        reference.sort_unstable_by(|a, b| if asc { a.cmp(b) } else { b.cmp(a) });
        for q in quantiles {
            let mut a = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
            let mut b = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
            for &v in &ints[..4] {
                a.add_i64(v);
            }
            for &v in &ints[4..] {
                b.add_i64(v);
            }
            let mut merged = a.clone();
            merged.merge(&b);
            let mut wire = PercentileDiscState::new(&DataType::Int64, sort_expr(asc), Some(q));
            wire.merge_encoded(&a.encode()).unwrap();
            wire.merge_encoded(&b.encode()).unwrap();
            let expected = ScalarValue::Int64(reference[discrete_index(reference.len(), q)]);
            assert_eq!(merged.finish(&DataType::Int64), expected);
            assert_eq!(wire.finish(&DataType::Int64), expected);
        }
    }

    // Float64 with -0.0, +0.0, NaN and DESC ordering.
    let floats = [1.5_f64, -0.0, f64::NAN, 0.0, -2.5];
    let mut f_state = PercentileDiscState::new(&DataType::Float64, sort_expr(false), Some(0.0));
    for &v in &floats {
        f_state.add_f64(v);
    }
    let ScalarValue::Float64(first_desc) = f_state.finish(&DataType::Float64) else {
        panic!("expected Float64");
    };
    assert!(first_desc.is_nan());

    // Generic Utf8 with wire roundtrip.
    let mut s = PercentileDiscState::new(&DataType::Utf8, sort_expr(true), Some(0.5));
    for word in ["delta", "alpha", "charlie", "bravo"] {
        s.add_scalar(ScalarValue::Utf8(word.to_string()));
    }
    let mut s_wire = PercentileDiscState::new(&DataType::Utf8, sort_expr(true), Some(0.5));
    s_wire.merge_encoded(&s.encode()).unwrap();
    assert_eq!(
        s_wire.finish(&DataType::Utf8),
        ScalarValue::Utf8("bravo".to_string())
    );
}

#[test]
fn flattened_ordered_collection_preserves_multi_key_sort_and_wire_roundtrip() {
    let order: Arc<[SortExpr]> = Arc::from([
        SortExpr {
            expr: Expr::Literal(ScalarValue::Int64(0)),
            asc: true,
            nulls_first: false,
        },
        SortExpr {
            expr: Expr::Literal(ScalarValue::Int64(0)),
            asc: false,
            nulls_first: true,
        },
    ]);
    let mut a = OrderedCollection::new(order.clone(), None, false, None);
    let mut b = OrderedCollection::new(order.clone(), None, false, None);
    a.push(
        ScalarValue::Utf8("k1_low".to_string()),
        Some(ScalarValue::Utf8("|".to_string())),
        vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
    );
    a.push(
        ScalarValue::Utf8("k1_high".to_string()),
        Some(ScalarValue::Utf8("|".to_string())),
        vec![ScalarValue::Int64(1), ScalarValue::Int64(50)],
    );
    b.push(
        ScalarValue::Utf8("k1_null".to_string()),
        Some(ScalarValue::Utf8("|".to_string())),
        vec![ScalarValue::Int64(1), ScalarValue::Null(DataType::Int64)],
    );
    b.push(
        ScalarValue::Utf8("k2".to_string()),
        Some(ScalarValue::Utf8("|".to_string())),
        vec![ScalarValue::Int64(2), ScalarValue::Int64(5)],
    );
    let mut merged = OrderedCollection::new(order, None, false, None);
    merged.merge_encoded(&a.encode()).unwrap();
    merged.merge_encoded(&b.encode()).unwrap();
    assert_eq!(
        merged.finish(AggFunc::StringAgg, &DataType::Utf8).unwrap(),
        ScalarValue::Utf8("k1_null|k1_high|k1_low|k2".to_string())
    );
}
