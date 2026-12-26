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

use goose_control::ControlPlane;
use goose_control::planning::*;

#[test]
fn estimation_skips_plan_text_and_rule_trace() {
    let control = ControlPlane::new(Default::default());
    let sql = "EXPLAIN VERBOSE SELECT 1 + 1";
    let PreparedStatement::Plan(prepared) = control
        .prepare_sql_for_test(sql, PlanCapture::None)
        .unwrap()
    else {
        panic!("expected a query plan");
    };
    assert!(prepared.logical_tree.is_none());
    assert!(prepared.optimized.trace.is_none());
}

#[test]
fn binding_defers_only_dynamic_pivot_discovery() {
    let control = ControlPlane::new(Default::default());
    for sql in [
        "WITH pivot_events AS (SELECT 'pivot' AS msg) SELECT msg FROM pivot_events",
        "PIVOT (VALUES ('blue', 1)) t(k,v) ON k IN ('blue') USING SUM(v)",
        "UNPIVOT (VALUES (1,10,20)) t(id,a,b) ON a,b INTO NAME field VALUE metric",
        "EXPLAIN PIVOT (VALUES ('blue', 1)) t(k,v) ON k USING SUM(v)",
    ] {
        assert!(
            control
                .try_prepare_sql_for_test(sql, PlanCapture::Trees, false)
                .unwrap()
                .is_some(),
            "{sql}"
        );
    }
    for sql in [
        "PIVOT (VALUES ('blue', 1)) t(k,v) ON k USING SUM(v)",
        "SELECT * FROM (VALUES ('blue', 1)) t(k,v) PIVOT(SUM(v) FOR k IN (ANY))",
    ] {
        assert!(
            control
                .try_prepare_sql_for_test(sql, PlanCapture::Trees, false)
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
}
