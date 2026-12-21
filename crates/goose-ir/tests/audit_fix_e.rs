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

use goose_ir::Expr;
use goose_ir::ScalarValue;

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
