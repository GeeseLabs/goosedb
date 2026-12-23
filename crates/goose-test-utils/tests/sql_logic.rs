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

#[path = "common/known_violations.rs"]
mod known_violations;
#[path = "common/sql_logic.rs"]
mod sql_logic;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::register_tpch_memory;
use sql_logic::run_standard_suite;
use sql_logic::run_suite;
use sql_logic::slt_tests;

#[test]
fn sqllogictest_optimizer_plans() {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    register_tpch_memory(&mut ctx, 1000);
    let dir = TestDir::new("slt_plans");
    run_suite(&mut ctx, dir.path(), "rbo.slt");
}

fn run_locally(name: &str) {
    run_standard_suite(ExecutionConfig::default().with_num_drivers(1), None, name);
}

fn run_in_parallel(name: &str) {
    run_standard_suite(ExecutionConfig::default().with_num_drivers(4), None, name);
}

mod sqllogictest_local {
    super::slt_tests!(super::run_locally);
}

mod sqllogictest_parallel {
    super::slt_tests!(super::run_in_parallel);
}

/// Each tolerated defect still breaks verification after the named rule. Remove the entry
/// from `known_violations.rs` and its query here once the rule is fixed.
#[test]
fn known_rule_violations_still_reproduce() {
    use goose_optimizer::Optimizer;
    use goose_optimizer::verify::Phase;
    use goose_optimizer::verify::verify_plan;

    known_violations::register();
    let reproducers = ["WITH t(day,d) AS (VALUES ('year',DATE '2019-04-27')) \
         SELECT DATE_ADD(\"day\",2,d)=DATE '2021-04-27' FROM t"];
    assert_eq!(
        known_violations::KNOWN_RULE_VIOLATIONS.len(),
        reproducers.len()
    );
    let ctx = SessionContext::new();
    for (known, sql) in known_violations::KNOWN_RULE_VIOLATIONS
        .iter()
        .zip(reproducers)
    {
        let bound = ctx.query_logical_plan(sql).unwrap();
        verify_plan(&bound, Phase::Bound).unwrap();
        let mut first = None;
        Optimizer::new()
            .optimize_with_observer((*bound).clone(), None, |_, rule, changed, plan| {
                if changed
                    && first.is_none()
                    && let Err(error) = verify_plan(plan, Phase::Bound)
                {
                    first = Some((rule, error.to_string()));
                }
            })
            .unwrap();
        let (rule, error) = first.unwrap_or_else(|| panic!("{known:?} no longer reproduces"));
        assert!(
            rule == known.rule && error.contains(known.error),
            "{known:?} became {rule}: {error}"
        );
    }
}
