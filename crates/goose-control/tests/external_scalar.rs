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

use goose_control::result_cache::{plan_fingerprint, plan_is_deterministic};
use goose_control::{ControlPlane, ControlPlaneConfig, ResultCacheConfig};
use goose_exec::udf::*;
use goose_ir::{
    DataType, Expr, ExternalScalarRef, Fallibility, Field, LogicalPlan, NullHandling, Schema,
    Volatility,
};
use goose_vector::Vector;
use std::sync::Arc;

fn call(volatility: Volatility) -> Expr {
    Expr::ExternalScalar {
        udf: Box::new(ExternalScalarRef {
            id: goose_ir::FunctionId::new("test", "TEST_COUNTER", 1),
            payload: vec![4],
            argument_types: vec![],
            return_type: DataType::Int64,
            volatility,
            fallibility: Fallibility::Infallible,
            nullable: false,
            null_handling: goose_ir::NullHandling::Strict,
        }),
        args: vec![],
    }
}

fn project(expr: Expr) -> LogicalPlan {
    LogicalPlan::Project {
        input: Box::new(LogicalPlan::one_row()),
        exprs: vec![expr],
        schema: Schema::new(vec![Field::new("x", DataType::Int64, false)]),
    }
}

#[test]
fn cache_eligibility_and_full_descriptor_identity() {
    let expr = call(Volatility::Immutable);
    assert!(plan_is_deterministic(&project(expr.clone())));
    for volatility in [Volatility::Stable, Volatility::Volatile] {
        assert!(!plan_is_deterministic(&project(call(volatility))));
    }
    let key = plan_fingerprint(project(expr.clone()));
    assert_eq!(key, plan_fingerprint(project(expr.clone())));
    for change in 0..5 {
        let mut changed = expr.clone();
        let Expr::ExternalScalar { udf, .. } = &mut changed else {
            unreachable!()
        };
        match change {
            0 => udf.id.version += 1,
            1 => udf.payload.push(0),
            2 => udf.null_handling = NullHandling::CalledOnNullInput,
            3 => udf.fallibility = Fallibility::Fallible,
            _ => udf.nullable = true,
        }
        assert_ne!(key, plan_fingerprint(project(changed)));
    }
}

struct TestConstant(&'static str, Volatility, [ResolvedSignature; 1]);
impl ScalarUdf for TestConstant {
    fn id(&self) -> FunctionId {
        FunctionId::new("test", self.0, 1)
    }
    fn signatures(&self) -> &[ResolvedSignature] {
        &self.2
    }
    fn bind(&self, _: &[UdfArg]) -> Result<Vec<u8>, UdfError> {
        Ok(vec![])
    }
    fn restore(&self, _: &[DataType], _: &[u8]) -> Result<(UdfFacts, Arc<dyn BoundUdf>), UdfError> {
        Ok((
            UdfFacts {
                return_type: DataType::Int64,
                volatility: self.1,
                fallibility: Fallibility::Infallible,
                nullable: false,
                null_handling: goose_ir::NullHandling::Strict,
            },
            Arc::new(Constant),
        ))
    }
}
struct Constant;
impl BoundUdf for Constant {
    fn create_state(&self, _: &DriverContext) -> Result<Box<dyn UdfState>, UdfError> {
        Ok(Box::new(Constant))
    }
}
impl UdfState for Constant {
    fn invoke(
        &mut self,
        batch: &ScalarBatch<'_>,
        _ctx: &EvalContext<'_>,
    ) -> Result<Vector, UdfError> {
        let rows = batch.rows();
        Ok(Vector::new_constant(goose_ir::ScalarValue::Int64(7), rows))
    }
}
#[test]
fn session_and_control_share_registry_and_cache_only_immutable_calls() {
    let cases = [
        ("TEST_FIXED", Volatility::Immutable),
        ("TEST_STABLE", Volatility::Stable),
        ("TEST_VOLATILE", Volatility::Volatile),
    ];
    let functions: Vec<_> = cases
        .into_iter()
        .map(|(name, v)| {
            Arc::new(TestConstant(
                name,
                v,
                [ResolvedSignature {
                    argument_types: vec![],
                }],
            )) as Arc<dyn ScalarUdf>
        })
        .collect();
    let mut builder = UdfRegistry::builder();
    for f in functions {
        let id = f.id();
        builder.register_scalar(f).unwrap();
        builder.bind_sql_name(&id.name, id.clone()).unwrap();
    }
    let control = ControlPlane::new(ControlPlaneConfig {
        udf_registry: Arc::new(builder.build()),
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    for (name, v) in cases {
        let sql = format!("SELECT {name}() AS x");
        let before = control.result_cache_stats();
        for _ in 0..2 {
            let result = control.execute_sql(&sql, Some(10)).unwrap();
            assert_eq!(result.rows, vec![vec![serde_json::json!(7)]]);
        }
        let after = control.result_cache_stats();
        assert_eq!(
            after.hits - before.hits,
            u64::from(v == Volatility::Immutable),
            "{sql}"
        );
        assert_eq!(
            after.bypasses - before.bypasses,
            if v == Volatility::Immutable { 0 } else { 2 },
            "{sql}"
        );
    }
}
