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

use goose_ir::{DataType, Expr, ExprEffects, ExternalScalarRef, Fallibility, Volatility, lit};

fn call() -> Expr {
    Expr::ExternalScalar {
        udf: Box::new(ExternalScalarRef {
            id: goose_ir::FunctionId::new("test", "TEST_DOUBLE", 1),
            payload: vec![42, 37],
            argument_types: vec![DataType::Int64],
            return_type: DataType::Int64,
            volatility: Volatility::Immutable,
            fallibility: Fallibility::Infallible,
            nullable: false,
            null_handling: goose_ir::NullHandling::Strict,
        }),
        args: vec![lit(3i64)],
    }
}

#[test]
fn portable_identity_and_effects() {
    assert!(std::mem::size_of::<Expr>() <= 80);
    let e = call();
    assert_eq!(e.to_string(), "test.TEST_DOUBLE@1(3)");
    assert!(format!("{e:?}").contains("[42, 37]"));
    let props = e.properties_with(None, false, &|_| true, None);
    assert!(props.effects.contains(ExprEffects::EXTERNAL));
    assert!(props.is_infallible());
    assert!(
        !props.can_cse()
            && !props.can_speculate()
            && !props.can_reorder()
            && !props.can_constant_fold()
    );
    let mut changed = e.clone();
    let Expr::ExternalScalar { udf, .. } = &mut changed else {
        unreachable!()
    };
    udf.payload[0] += 1;
    assert_ne!(e, changed);
    assert!(!goose_ir::ErrorCode::Conflict.is_retryable());
    assert!(!goose_ir::ErrorCode::Conflict.is_try_recoverable());
}

#[test]
fn descriptor_limits() {
    let mut e = call();
    let Expr::ExternalScalar { udf, .. } = &mut e else {
        unreachable!()
    };
    udf.payload.resize(4096, 0);
    udf.id.name = "A".repeat(64);
    udf.argument_types = vec![DataType::Boolean; 16];
    assert!(udf.valid());
    udf.payload.push(1);
    assert!(!udf.valid());
    udf.payload.clear();
    udf.argument_types.push(DataType::Int8);
    assert!(!udf.valid());
    udf.argument_types = vec![DataType::Variant];
    assert!(!udf.valid());
    udf.argument_types.clear();
    udf.id.version = 0;
    assert!(!udf.valid());
    udf.id.version = 1;
    udf.id.namespace = "b".repeat(64);
    assert!(udf.valid());
    for name in ["", "_FOO", "é", "1X", "X.", &"A".repeat(65)] {
        udf.id.name = name.into();
        assert!(!udf.valid());
        udf.id.name = "ok".into();
        udf.id.namespace = name.into();
        assert!(!udf.valid());
        udf.id.namespace = "ns".into();
    }
    for (p, s) in [(0, 0), (39, 2), (8, 9), (5, -1)] {
        udf.return_type = DataType::Decimal(p, s);
        assert!(!udf.valid());
    }
}

#[test]
fn strict_nullability_combines_argument_and_kernel_contracts() {
    let schema = goose_ir::Schema::empty();
    for handling in [
        goose_ir::NullHandling::Strict,
        goose_ir::NullHandling::CalledOnNullInput,
    ] {
        for nullable in [true, false] {
            let mut expr = call();
            let Expr::ExternalScalar { udf, .. } = &mut expr else {
                unreachable!()
            };
            udf.null_handling = handling;
            udf.nullable = nullable;
            assert_eq!(expr.nullable(&schema), nullable);
            let Expr::ExternalScalar { args, .. } = &mut expr else {
                unreachable!()
            };
            args[0] = Expr::Literal(goose_ir::ScalarValue::Null(DataType::Int64));
            assert_eq!(
                expr.nullable(&schema),
                nullable || handling == goose_ir::NullHandling::Strict
            );
        }
    }
}
