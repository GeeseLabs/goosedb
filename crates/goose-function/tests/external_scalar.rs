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
use std::sync::atomic::{AtomicUsize, Ordering};

use goose_function::{eval_expr_range, type_check, type_check_with, udf::*};
use goose_ir::{DataType, ErrorCode, Expr, Fallibility, Schema, UntypedExpr, Volatility, lit};

struct TestFn {
    id: FunctionId,
    signatures: Vec<ResolvedSignature>,
    binds: AtomicUsize,
}

impl ScalarUdf for TestFn {
    fn id(&self) -> FunctionId {
        self.id.clone()
    }
    fn signatures(&self) -> &[ResolvedSignature] {
        &self.signatures
    }
    fn bind(&self, args: &[UdfArg]) -> Result<Vec<u8>, UdfError> {
        self.binds.fetch_add(1, Ordering::SeqCst);
        assert!(args[0].constant.is_some());
        if self.id.name == "TEST_OVERSIZE" {
            return Ok(vec![7; 4097]);
        }
        Ok(vec![7])
    }
    fn restore(
        &self,
        _: &[DataType],
        payload: &[u8],
    ) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError> {
        assert!(payload.len() <= 4096);
        if payload != [7] {
            return Err(UdfError::Fatal(UdfFatalError::InvalidPayload(
                "bad test payload".into(),
            )));
        }
        Ok((
            UdfFacts {
                return_type: DataType::Int64,
                volatility: Volatility::Stable,
                fallibility: Fallibility::Infallible,
                nullable: true,
                null_handling: goose_ir::NullHandling::Strict,
            },
            Arc::new(NoEval),
        ))
    }
}

struct NoEval;
impl BoundUdf for NoEval {
    fn create_state(&self, _: &DriverContext) -> Result<Box<dyn UdfState>, UdfError> {
        panic!("planning invoked external code")
    }
}

fn function(name: &str) -> Arc<TestFn> {
    Arc::new(TestFn {
        id: FunctionId::new("test", name, 1),
        signatures: vec![ResolvedSignature {
            argument_types: vec![DataType::Int64],
        }],
        binds: AtomicUsize::new(0),
    })
}

#[test]
fn startup_rejects_collisions() {
    let mut builder = UdfRegistry::builder();
    let f = function("TEST_FN");
    builder.register_scalar(f.clone()).unwrap();
    assert!(builder.register_scalar(f.clone()).is_err());
    assert!(
        builder
            .bind_sql_name("missing", FunctionId::new("test", "missing", 1))
            .is_err()
    );
    builder.bind_sql_name("my_call", f.id()).unwrap();
    assert!(builder.bind_sql_name("MY_CALL", f.id()).is_err());
    for alias in goose_function::FuncRegistry::get().sql_function_names() {
        assert!(builder.bind_sql_name(&alias, f.id()).is_err(), "{alias}");
    }
    for name in [
        "A-B",
        "9bad",
        "COUNT",
        "READ_PARQUET",
        "ICEBERG_HISTORY",
        "IF",
        "MOD",
        "RANDOM",
        "LENGTH",
        "CHAR_LENGTH",
        "ROW_NUMBER",
        "CURRENT_DATE",
        "TRY",
        "COALESCE",
    ] {
        assert!(builder.bind_sql_name(name, f.id()).is_err(), "{name}");
    }
    assert!(builder.register_scalar(function("invalid.id")).is_err());
}

#[test]
fn recheck_retains_payload_and_restoration_checks_every_fact() {
    let f = function("TEST_FN");
    let mut builder = UdfRegistry::builder();
    builder.register_scalar(f.clone()).unwrap();
    let reg = builder.build();
    let schema = Schema::empty();
    let raw = UntypedExpr::ExternalScalar {
        id: f.id(),
        args: vec![lit(1i64).into()],
    };
    let mut call = type_check_with(raw, &schema, &reg).unwrap();
    for _ in 0..3 {
        call = type_check(call.into(), &schema).unwrap();
    }
    assert_eq!(f.binds.load(Ordering::SeqCst), 1);
    assert!(eval_expr_range(&call, &schema, &[]).is_none());
    assert!(!goose_function::stats::can_prune_with_stats(
        std::slice::from_ref(&call),
        &schema,
        |_| None
    ));
    let Expr::ExternalScalar { udf, .. } = &call else {
        unreachable!()
    };
    reg.restore(udf, "w1").unwrap();
    for i in 0..7 {
        let mut bad = udf.clone();
        match i {
            0 => bad.return_type = DataType::Boolean,
            1 => bad.volatility = Volatility::Immutable,
            2 => bad.fallibility = Fallibility::Fallible,
            3 => bad.nullable = false,
            4 => bad.null_handling = NullHandling::CalledOnNullInput,
            5 => bad.argument_types[0] = DataType::Int32,
            _ => bad.id.version += 1,
        }
        assert_eq!(
            reg.restore(&bad, "w1").err().unwrap().code,
            ErrorCode::Conflict
        );
    }
    let mut bad = udf.clone();
    bad.payload.clear();
    assert_eq!(
        reg.restore(&bad, "w1").err().unwrap().code,
        ErrorCode::DataCorruption
    );
    let invalid = UntypedExpr::BoundExternal {
        descriptor: udf.clone(),
        args: vec![lit(true).into()],
    };
    assert_eq!(
        type_check(invalid, &schema).unwrap_err().code,
        ErrorCode::Internal
    );
}

#[test]
fn invalid_signatures_and_bind_outputs_are_rejected() {
    for types in [vec![DataType::Int64; 17], vec![DataType::Variant]] {
        let mut f = function("TEST_SIG");
        Arc::get_mut(&mut f).unwrap().signatures[0].argument_types = types;
        assert!(UdfRegistry::builder().register_scalar(f).is_err());
    }
    let f = function("TEST_OVERSIZE");
    let mut builder = UdfRegistry::builder();
    builder.register_scalar(f.clone()).unwrap();
    let raw = UntypedExpr::ExternalScalar {
        id: f.id(),
        args: vec![lit(1i64).into()],
    };
    assert_eq!(
        type_check_with(raw, &Schema::empty(), &builder.build())
            .unwrap_err()
            .code,
        ErrorCode::Internal
    );
}

#[test]
fn namespaces_bind_independently_and_restore_without_sql_names() {
    let mut coordinator = UdfRegistry::builder();
    let mut worker = UdfRegistry::builder();
    for ns in ["ns_a", "ns_b"] {
        let mut f = function("fn");
        Arc::get_mut(&mut f).unwrap().id.namespace = ns.into();
        coordinator.register_scalar(f.clone()).unwrap();
        coordinator.bind_sql_name(ns, f.id()).unwrap();
        worker.register_scalar(f).unwrap();
    }
    let coordinator = coordinator.build();
    let worker = worker.build();
    for ns in ["ns_a", "ns_b"] {
        let id = coordinator.sql_binding(ns).unwrap().clone();
        assert_eq!(id, FunctionId::new(ns, "fn", 1));
        let raw = UntypedExpr::ExternalScalar {
            id,
            args: vec![lit(1i64).into()],
        };
        let Expr::ExternalScalar { udf, .. } =
            &type_check_with(raw, &Schema::empty(), &coordinator).unwrap()
        else {
            unreachable!()
        };
        assert!(worker.sql_binding(ns).is_none());
        worker.restore(udf, "worker").unwrap();
    }
}

#[test]
fn only_value_errors_are_recoverable() {
    for err in [
        UdfValueError::InvalidArgument,
        UdfValueError::InvalidCast,
        UdfValueError::DivisionByZero,
        UdfValueError::Overflow,
    ] {
        let mapped = goose_function::FunctionError::from(UdfError::Value(err("test".into())));
        assert!(mapped.code.is_try_recoverable());
    }
    for err in [
        UdfFatalError::InvalidPayload,
        UdfFatalError::IncompatibleVersion,
        UdfFatalError::ContractViolation,
        UdfFatalError::Cancelled,
        UdfFatalError::ResourceExhausted,
    ] {
        let mapped = goose_function::FunctionError::from(UdfError::Fatal(err("test".into())));
        assert!(!mapped.code.is_try_recoverable());
    }
}
