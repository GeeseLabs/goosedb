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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_exec::ExecutionConfig;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;

#[test]
fn explicit_host_clock_governs_session_statement_time_without_entering_host() {
    // 2020-01-02 03:04:05.000006 UTC = 18_263 * 86_400 + 3 * 3_600 + 4 * 60 + 5 seconds.
    const FIXED_MICROS: i64 = 1_577_934_245_000_006;
    const AMBIENT_MICROS: i64 = 946_598_400_000_000;

    let explicit_host = GlobalContext::isolated().unix_micros(FIXED_MICROS).build();
    let mut session = SessionContext::with_config_for_host(
        ExecutionConfig::default(),
        Arc::clone(&explicit_host),
    );

    // Direct SchemaProvider binding without `explicit_host.enter()` (even while a different
    // ambient GlobalContext is entered on the thread) must read `session`'s explicit host clock.
    {
        let ambient_host = GlobalContext::isolated()
            .unix_micros(AMBIENT_MICROS)
            .build();
        let _ambient_guard = ambient_host.enter();

        assert_eq!(
            SchemaProvider::statement_time(&session),
            UNIX_EPOCH + Duration::from_micros(FIXED_MICROS as u64),
        );

        let SqlStatement::Query(plan) =
            goose_sql::sql_to_plan("SELECT CURRENT_TIMESTAMP, NOW()", &session).unwrap()
        else {
            panic!("expected bound query plan");
        };
        let mut bound_micros = Vec::new();
        plan.any_expr(&mut |expr| {
            if let Expr::Literal(ScalarValue::TimestampMicros(us)) = expr {
                bound_micros.push(*us);
            }
            false
        });
        assert_eq!(bound_micros, vec![FIXED_MICROS, FIXED_MICROS]);
    }

    // End-to-end SQL execution without calling `explicit_host.enter()` on the caller thread
    // must reflect the explicit host's fixed date and timestamp.
    let SqlOutput::Rows { batches, .. } = session
        .execute_etl_sql(
            "SELECT CAST(CURRENT_DATE AS VARCHAR), CAST(CURRENT_TIMESTAMP AS BIGINT), CAST(NOW() AS BIGINT)",
        )
        .unwrap()
    else {
        panic!("expected query rows");
    };
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.num_rows, 1);
    assert_eq!(
        batch.columns[0].get_scalar(0),
        ScalarValue::Utf8("2020-01-02".to_owned()),
    );
    assert_eq!(
        batch.columns[1].get_scalar(0),
        ScalarValue::Int64(FIXED_MICROS),
    );
    assert_eq!(
        batch.columns[2].get_scalar(0),
        ScalarValue::Int64(FIXED_MICROS),
    );
}
