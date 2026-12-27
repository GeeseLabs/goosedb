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

use goose_exec::test_utils::operators::hash_agg::moments::*;
use goose_ir::AggFunc;
use goose_ir::ScalarValue;

#[test]
fn partial_states_align_distinct_exact_origins_and_read_floating_states() {
    let mut left = Moments::default();
    let mut right = Moments::default();
    let x = ScalarValue::Int64(1 << 53);
    let next = ScalarValue::Int64((1 << 53) + 1);
    let y = ScalarValue::Decimal128(999999999999999999999998, 25, 2);
    let smaller = ScalarValue::Decimal128(999999999999999999999996, 25, 2);
    left.add_values(&x, &y);
    right.add_values(&next, &smaller);
    let mut merged = Moments::decode(&left.encode()).unwrap();
    let partial = Moments::decode(&right.encode()).unwrap();
    assert!(merged.merge(&partial));
    assert_eq!(merged.finish(AggFunc::VarPop), Some(0.25));
    // The two points are perfectly anti-correlated; the fixed two-state merge and
    // `xy / sqrt(xx) / sqrt(yy)` round to one ULP above -1.
    assert_eq!(merged.finish(AggFunc::Corr), Some(-0.9999999999999999));
    let mut floating = Moments::default();
    floating.add(1.0, 2.0);
    let bytes = floating.encode();
    assert_eq!(bytes.len(), 48);
    assert_eq!(
        Moments::decode(&bytes).unwrap().finish(AggFunc::VarPop),
        Some(0.0)
    );
}

#[test]
fn higher_moments_merge_partial_states_with_exact_origins() {
    for (func, expected) in [
        (AggFunc::SkewnessSamp, 1.0076822196708368),
        (AggFunc::SkewnessPop, 0.5817856007845573),
        (AggFunc::KurtosisSamp, -0.49881023200475916),
        (AggFunc::KurtosisPop, -1.2665080309339678),
    ] {
        let mut merged = Moments::new(func);
        for pair in [[5, 11], [0, 0]] {
            let mut part = Moments::new(func);
            for offset in pair {
                let x = ScalarValue::Int64((1 << 53) + offset);
                assert!(part.add_values(&x, &x));
            }
            let bytes = part.encode();
            assert!(Moments::decode_for(func, &bytes[..bytes.len() - 1]).is_err());
            assert!(merged.merge(&Moments::decode_for(func, &bytes).unwrap()));
        }
        assert_eq!(merged.finish(func), Some(expected));
    }
}

#[test]
fn merging_singletons_keeps_large_representable_variance() {
    let mut left = Moments::default();
    let mut right = Moments::default();
    left.add(-8e153, -8e153);
    right.add(8e153, 8e153);
    assert!(left.merge(&right));
    let variance = left.finish(AggFunc::VarPop).unwrap();
    assert_eq!(variance, 6.4e307);
}

#[test]
fn corr_propagates_nan_and_returns_null_on_finite_zero_variance() {
    let mut nan_state = Moments::default();
    nan_state.add(1.0, 2.0);
    nan_state.add(f64::NAN, 3.0);
    assert!(
        nan_state.finish(AggFunc::Corr).is_some_and(f64::is_nan),
        "CORR must propagate NaN instead of turning it into NULL"
    );

    let mut inf_state = Moments::default();
    inf_state.add(1.0, 2.0);
    inf_state.add(f64::INFINITY, 3.0);
    assert!(
        inf_state.finish(AggFunc::Corr).is_some_and(f64::is_nan),
        "CORR with +Inf variance must propagate NaN"
    );

    let mut zero_var = Moments::default();
    zero_var.add(5.0, 1.0);
    zero_var.add(5.0, 2.0);
    assert_eq!(zero_var.finish(AggFunc::Corr), None);
}
