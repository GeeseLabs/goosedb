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

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::scalar_fn;

#[test]
fn floating_literals_preserve_their_bits() {
    for [positive, negative, nan] in [
        [
            ScalarValue::Float32(0.0),
            ScalarValue::Float32(-0.0),
            ScalarValue::Float32(f32::NAN),
        ],
        [
            ScalarValue::Float64(0.0),
            ScalarValue::Float64(-0.0),
            ScalarValue::Float64(f64::NAN),
        ],
    ] {
        assert_eq!(positive, negative);
        let mut literals = HashSet::new();
        assert!(literals.insert(Expr::Literal(positive)));
        assert!(literals.insert(Expr::Literal(negative)));
        assert!(literals.insert(Expr::Literal(nan.clone())));
        assert!(!literals.insert(Expr::Literal(nan)));
    }
}

#[test]
fn structural_keys_preserve_float_bits_under_nested_operators() {
    let mut keys = HashSet::new();
    for bits in [0, 1 << 63, 0x7ff8_0000_0000_0001, 0x7ff8_0000_0000_0002] {
        let key = || {
            binary(
                col("v"),
                BinaryOp::Div,
                Expr::Literal(ScalarValue::Float64(f64::from_bits(bits))),
            )
        };
        assert!(keys.insert(key()));
        assert!(keys.contains(&key()));
        assert_eq!(key(), key().clone());
    }
}

#[test]
fn determinism_checks_the_entire_list() {
    let mut expr = Expr::InList {
        expr: Box::new(col("x")),
        list: vec![col("y"), col("z")],
        negated: false,
    };
    assert!(expr.is_deterministic_scalar());
    if let Expr::InList { list, .. } = &mut expr {
        list.push(scalar_fn(ScalarFunc::Random, vec![]));
    }
    assert!(!expr.is_deterministic_scalar());
}
