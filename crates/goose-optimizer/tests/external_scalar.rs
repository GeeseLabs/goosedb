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

use goose_ir::{
    ColumnId, CteDef, DataType, Expr, ExternalScalarRef, Fallibility, Field, LogicalPlan, Schema,
    TableScanSpec, Volatility, col_ref, lit,
};
use goose_optimizer::rules::{InlineCte, PredicatePushdown, RedundantElimination};
use goose_optimizer::{Optimizer, OptimizerRule, TraceOptions};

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

fn field(name: &str, id: u32) -> Field {
    Field::new(name, DataType::Int64, false).with_id(ColumnId(id))
}

fn project(external: bool) -> LogicalPlan {
    let x = field("x", 1);
    let value = if external {
        call(Volatility::Volatile)
    } else {
        lit(7i64)
    };
    LogicalPlan::Project {
        exprs: vec![col_ref(&x), value],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            Schema::new(vec![x]),
        ))),
        schema: Schema::new(vec![field("a", 2), field("b", 3)]),
    }
}

fn trace(plan: LogicalPlan, rule: impl OptimizerRule + 'static, changed: bool) -> String {
    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("all");
    let result = Optimizer::with_rules(vec![Box::new(rule)], 1)
        .optimize_with_trace_options(plan, None, &options)
        .unwrap();
    let rendered = result.render_trace(&options);
    assert!(!result.has_verify_errors(), "{rendered}");
    assert_eq!(
        result.trace.iter().any(|p| p.changed),
        changed,
        "{rendered}"
    );
    rendered
}

#[test]
fn pushdown_requires_a_safe_sibling() {
    for (external, expected) in [
        (false, include_str!("snapshots/external_pushdown.txt")),
        (true, include_str!("snapshots/external_barrier.txt")),
    ] {
        let plan = LogicalPlan::Filter {
            input: Box::new(project(external)),
            predicate: col_ref(&field("a", 2)).gt(lit(0i64)),
        };
        let rendered = trace(plan, PredicatePushdown, !external);
        assert_eq!(rendered.trim(), expected.trim());
    }
}

#[test]
fn merge_and_inline_cannot_duplicate_a_counter() {
    let b = col_ref(&field("b", 3));
    let plan = LogicalPlan::Project {
        exprs: vec![b.clone(), b],
        input: Box::new(project(true)),
        schema: Schema::new(vec![field("u", 4), field("v", 5)]),
    };
    let merge = trace(plan, RedundantElimination, false);
    let reference = |id| LogicalPlan::CteRef {
        id: 1,
        schema: Schema::new(vec![field("a", id), field("b", id + 1)]),
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            plan: project(true),
            materialized: false,
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![reference(10), reference(20)],
            schema: Schema::new(vec![field("a", 10), field("b", 11)]),
        }),
    };
    let inline = trace(plan, InlineCte, false);
    assert_eq!(
        merge.trim(),
        include_str!("snapshots/external_merge.txt").trim()
    );
    assert_eq!(
        inline.trim(),
        include_str!("snapshots/external_inline.txt").trim()
    );
}
