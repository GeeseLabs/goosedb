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

//! End-to-end SQL transform-trace behavior tests backing `cargo x trace-opt`.

use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_session::SessionContext;

#[test]
fn sql_transform_trace_records_facts_verification_and_physical_plan() {
    let mut ctx = SessionContext::new();
    ctx.execute_etl_sql("CREATE TEMP TABLE items (id INT, grp INT, price INT)")
        .unwrap();
    ctx.execute_etl_sql("INSERT INTO items VALUES (1, 10, 50), (2, 10, 80)")
        .unwrap();

    let bound = ctx
        .query_logical_plan("SELECT id, price FROM items WHERE grp = 10 AND price >= 50")
        .unwrap();
    ctx.prepare_statistics(&bound).unwrap();

    let options = TraceOptions::default()
        .with_facts(true)
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not("JoinReductions");
    let result = Optimizer::new()
        .optimize_with_trace_options((*bound).clone(), Some(&ctx), &options)
        .unwrap();
    assert!(!result.has_verify_errors());

    let rendered = result.render_trace(&options);
    assert!(rendered.contains("== Initial Logical Plan == [verify: ok]"));
    assert!(rendered.contains("PredicatePushdown (APPLIED) [verify: ok]"));
    assert!(rendered.contains("JoinReductions (unchanged) -- why-not: no Join nodes in plan"));
    assert!(rendered.contains("facts:"));
    assert!(rendered.contains("== Final Logical Plan == [verify: ok]"));

    let physical = ctx
        .physical_plan_display_for_optimized(&result.plan, 1)
        .unwrap();
    assert!(physical.contains("MorselScanExec: items"), "{physical}");
}
