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

#[path = "common/sql_logic.rs"]
mod sql_logic;

use goose_exec::ExecutionConfig;
use goose_session::SessionContext;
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

/// Regression test: substituting a constant into literal-sensitive scalar functions
/// (such as `DATE_ADD(unit, n, d)`) must never alter the derived expression type.
#[test]
fn literal_sensitive_date_add_verifies_after_every_optimizer_pass() {
    use goose_optimizer::Optimizer;
    use goose_optimizer::verify::Phase;
    use goose_optimizer::verify::verify_plan;

    let sql = "WITH t(day,d) AS (VALUES ('year',DATE '2019-04-27')) \
         SELECT DATE_ADD(\"day\",2,d)=DATE '2021-04-27' FROM t";
    let ctx = SessionContext::new();
    let bound = ctx.query_logical_plan(sql).unwrap();
    verify_plan(&bound, Phase::Bound).unwrap();
    let optimized = Optimizer::new()
        .optimize_with_observer((*bound).clone(), None, |_, rule, changed, plan| {
            if changed {
                verify_plan(plan, Phase::Bound)
                    .unwrap_or_else(|e| panic!("rule {rule} produced invalid plan: {e}"));
            }
        })
        .unwrap();
    verify_plan(&optimized, Phase::Optimized).unwrap();
}

#[test]
fn select_version_and_translate_sql_regressions() {
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::ScalarValue;
    use goose_test_utils::sql_fixture::SqlFixture;

    for drivers in [1usize, 4] {
        let ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(drivers));

        // Explicit `SELECT version()` end-to-end contract.
        let version_df = ctx.fixture_query("SELECT version()").unwrap();
        assert_eq!(version_df.schema().len(), 1);
        assert_eq!(version_df.schema().field(0).data_type, DataType::Utf8);
        let version_batches = version_df.collect().unwrap();
        assert_eq!(version_batches.len(), 1);
        assert_eq!(version_batches[0].num_rows, 1);
        let ScalarValue::Utf8(version_text) = version_batches[0].column(0).get_scalar(0) else {
            panic!("SELECT version() must return non-null Utf8");
        };
        assert!(!version_text.is_empty());
        assert!(
            version_text.contains(goose_function::PG_COMPAT_SERVER_VERSION),
            "version string {version_text:?} missing server version constant"
        );
        assert!(
            version_text.contains(env!("CARGO_PKG_VERSION")),
            "version string {version_text:?} missing package version"
        );
        assert!(
            version_text.contains("GooseDB"),
            "version string {version_text:?} missing GooseDB identifier"
        );

        let aliased = ctx
            .fixture_query("SELECT version() AS v, LENGTH(version()) > 0, version() IS NOT NULL")
            .unwrap();
        assert_eq!(aliased.schema().field(0).name, "v");
        let aliased_rows = aliased.collect().unwrap();
        assert_eq!(
            aliased_rows[0].column(0).get_scalar(0),
            ScalarValue::Utf8(version_text.clone())
        );
        assert_eq!(
            aliased_rows[0].column(1).get_scalar(0),
            ScalarValue::Boolean(true)
        );
        assert_eq!(
            aliased_rows[0].column(2).get_scalar(0),
            ScalarValue::Boolean(true)
        );

        let Err(bad_version) = ctx.fixture_query("SELECT version(1)") else {
            panic!("expected InvalidSql for SELECT version(1)");
        };
        assert_eq!(bad_version.code, ErrorCode::InvalidSql);

        // End-to-end `translate(...)` query matching the benchmark registry probe pin.
        let pin_df = ctx
            .fixture_query(
                "SELECT sum(length(translate(CAST(d AS VARCHAR), '23', 'a'))) \
                 FROM (SELECT value % 10 AS d FROM generate_series(1, 100000) t(value)) digits",
            )
            .unwrap();
        let pin_batches = pin_df.collect().unwrap();
        assert_eq!(
            pin_batches[0].column(0).get_scalar(0),
            ScalarValue::Int64(90_000)
        );
    }
}
