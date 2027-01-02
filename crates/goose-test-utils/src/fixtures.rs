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

use goose_dataframe::DataFrameError;
use goose_dataframe::Database;
use goose_dataframe::QueryStream;
use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;
use goose_exec::PhysicalPlan;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_session::context::StatementPlan;
pub use goose_test_kit::fixtures::*;
use goose_vector::RowVector;
use goose_vector::WorkerStorageProvider;

use crate::comparison::ColumnPolicy;
use crate::comparison::ResultPolicy;
use crate::comparison::RowOrder;
use crate::comparison::compare_rows;
use crate::comparison::compare_schemas;

/// Internal query handle over public `goose-dataframe` APIs so `goose-test-utils` does not
/// require `goose-dataframe/test-utils` in default normal builds.
pub(crate) struct SessionQuery<'a> {
    ctx: &'a SessionContext,
    sql: String,
    plan: StatementPlan<LogicalPlan>,
}

impl<'a> SessionQuery<'a> {
    pub(crate) fn new(ctx: &'a SessionContext, sql: &str) -> exn::Result<Self, DataFrameError> {
        Ok(Self {
            ctx,
            sql: sql.to_owned(),
            plan: ctx.query_logical_plan(sql)?,
        })
    }

    pub(crate) fn logical_plan(&self) -> &LogicalPlan {
        &self.plan
    }

    pub(crate) fn schema(&self) -> Schema {
        self.plan.schema()
    }

    pub(crate) fn optimized_plan(&self) -> exn::Result<StatementPlan<LogicalPlan>, DataFrameError> {
        self.ctx.optimize_logical(&self.plan)
    }

    pub(crate) fn physical_plan(&self) -> exn::Result<StatementPlan<PhysicalPlan>, DataFrameError> {
        self.ctx.physical_query_plan(&self.plan)
    }

    pub(crate) fn explain_analyze(&self) -> exn::Result<String, DataFrameError> {
        let output = Database::from_context(self.ctx.fork())
            .session(Default::default())?
            .query(&format!("EXPLAIN ANALYZE {}", self.sql), &[])?
            .into_sql_output()?;
        match output {
            SqlOutput::Explain(s) => Ok(s),
            SqlOutput::Rows { .. } => {
                exn::bail!(DataFrameError::internal("Expected EXPLAIN output"))
            }
        }
    }

    pub(crate) fn execute_stream(&self) -> exn::Result<QueryStream, DataFrameError> {
        Database::from_context(self.ctx.fork())
            .session(Default::default())?
            .query(&self.sql, &[])
    }

    pub(crate) fn collect(&self) -> exn::Result<Vec<RowVector>, DataFrameError> {
        Ok(self.execute_stream()?.collect_with_profile()?.0)
    }
}

pub fn new_test_session(memory_limit_bytes: usize) -> SessionContext {
    let host = goose_ir::GlobalContext::isolated().build();
    let config = ExecutionConfig::for_host(&host).with_memory_limit_bytes(Some(memory_limit_bytes));
    SessionContext::with_config_for_host(config, host)
}

pub fn row_policy(ordered: bool) -> ResultPolicy {
    if ordered {
        ResultPolicy::ordered()
    } else {
        ResultPolicy::unordered()
    }
}

pub fn output_to_rows(
    output: SqlOutput,
) -> exn::Result<Vec<Vec<ScalarValue>>, crate::TestUtilError> {
    match output {
        SqlOutput::Rows {
            batches, schema, ..
        } => concat_batches_to_rows(Arc::new(schema), &batches)
            .map_err(crate::TestUtilError::from_vector),
        SqlOutput::Explain(text) => exn::bail!(crate::TestUtilError::internal(format!(
            "Expected row output, got EXPLAIN:\n{text}"
        ))),
    }
}

pub fn exec_query_rows(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<Vec<Vec<ScalarValue>>, crate::TestUtilError> {
    Ok(query_rows(ctx, sql)?.rows)
}

/// Executes a bound logical plan directly through `PhysicalPlanner` without running the
/// logical optimizer.
pub fn exec_unoptimized_rows(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<Vec<Vec<ScalarValue>>, crate::TestUtilError> {
    let statement = ctx
        .query_logical_plan(sql)
        .map_err(crate::TestUtilError::from_dataframe)?;
    let catalog = ctx
        .catalog_for_plan_tables(&statement.referenced_tables(), false)
        .map_err(crate::TestUtilError::from_dataframe)?;
    let physical = goose_exec::PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx))
        .plan(&statement)
        .map_err(|e| {
            let code = e.code;
            let message = e.message.clone();
            e.raise(crate::TestUtilError::new(code, message))
        })?;
    let schema = statement.schema();
    let (batches, _) = ctx
        .execute_physical(StatementPlan::standalone(&physical))
        .map_err(crate::TestUtilError::from_dataframe)?;
    concat_batches_to_rows(Arc::new(schema), &batches).map_err(crate::TestUtilError::from_vector)
}

/// Deterministic 64-bit FNV-1a checksum over lossless canonical row text.
pub fn compute_result_checksum(rows: &[Vec<ScalarValue>], ordered: bool) -> u64 {
    let formatted = if ordered {
        format_rows(rows.to_vec())
    } else {
        normalize_rows(rows.to_vec())
    };
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for row in &formatted {
        for cell in row {
            for &byte in cell.as_bytes() {
                hash ^= u64::from(byte);
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
            hash ^= 0x1f;
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0x1e;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

pub fn collect_formatted(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let rows = collect_rows(ctx, sql);
    if rows.order == RowOrder::Ordered {
        format_rows(rows.rows)
    } else {
        normalize_rows(rows.rows)
    }
}

/// Typed rows of one query with the schema and row order its plan guarantees.
#[derive(Debug, Clone)]
pub struct QueryRows {
    pub schema: Schema,
    pub rows: Vec<Vec<ScalarValue>>,
    pub order: RowOrder,
}

impl QueryRows {
    /// The exact policy for this result: positional when the plan orders rows, otherwise a
    /// typed multiset.
    pub fn policy(&self) -> ResultPolicy {
        ResultPolicy::new(self.order)
    }
}

fn plan_order(plan: &LogicalPlan) -> RowOrder {
    if plan_is_ordered(plan) {
        RowOrder::Ordered
    } else {
        RowOrder::Unordered
    }
}

pub fn collect_rows(ctx: &SessionContext, sql: &str) -> QueryRows {
    match query_rows(ctx, sql) {
        Ok(rows) => rows,
        Err(err) => panic!("{sql}: {err}"),
    }
}

fn query_rows(ctx: &SessionContext, sql: &str) -> exn::Result<QueryRows, crate::TestUtilError> {
    let df = SessionQuery::new(ctx, sql).map_err(crate::TestUtilError::from_dataframe)?;
    let stream = df
        .execute_stream()
        .map_err(crate::TestUtilError::from_dataframe)?;
    let schema = stream.schema().clone();
    let (batches, _) = stream
        .collect_with_profile()
        .map_err(crate::TestUtilError::from_dataframe)?;
    let rows = concat_batches_to_rows(Arc::new(schema.clone()), &batches)
        .map_err(crate::TestUtilError::from_vector)?;
    Ok(QueryRows {
        schema,
        rows,
        order: plan_order(df.logical_plan()),
    })
}

/// Panics unless both contexts return the same schema and exactly equal rows for `sql`,
/// except for the bounded columns of `columns`.
#[track_caller]
pub fn assert_same_results(
    expected: &SessionContext,
    actual: &SessionContext,
    sql: &str,
    columns: &[ColumnPolicy],
) {
    let (expected, actual) = (collect_rows(expected, sql), collect_rows(actual, sql));
    let policy = with_columns(expected.policy(), columns);
    let checked = compare_schemas(&expected.schema, &actual.schema)
        .and_then(|()| compare_rows(&expected.rows, &actual.rows, &policy));
    if let Err(err) = checked {
        panic!("result mismatch for {sql}: {err}");
    }
}

fn with_columns(policy: ResultPolicy, columns: &[ColumnPolicy]) -> ResultPolicy {
    columns.iter().fold(policy, |policy, column| {
        policy.with_column(column.column, column.comparison)
    })
}

/// Compare each execution to the row interpreter on the original logical plan with exact
/// typed equality.
pub fn compare_with_oracle(
    reference: &SessionContext,
    contexts: &[&SessionContext],
    sql: &str,
) -> exn::Result<(), crate::TestUtilError> {
    compare_with_oracle_under(reference, contexts, sql, &[])
}

/// [`compare_with_oracle`] with explicit bounded comparisons for the listed float columns.
pub fn compare_with_oracle_under(
    reference: &SessionContext,
    contexts: &[&SessionContext],
    sql: &str,
    columns: &[ColumnPolicy],
) -> exn::Result<(), crate::TestUtilError> {
    let query = SessionQuery::new(reference, sql).map_err(crate::TestUtilError::from_dataframe)?;
    let plan = query.logical_plan();
    let schema = plan.schema();
    let expected = crate::eval_oracle(plan, reference)?;
    let policy = with_columns(ResultPolicy::new(plan_order(plan)), columns);
    for ctx in contexts {
        let actual = query_rows(ctx, sql)?;
        let checked = compare_schemas(&schema, &actual.schema)
            .and_then(|()| compare_rows(&expected, &actual.rows, &policy));
        if let Err(err) = checked {
            exn::bail!(crate::TestUtilError::new(
                err.code,
                format!(
                    "Oracle mismatch with {:?} and {} drivers for {sql}\n{}",
                    ctx.config().execution_mode,
                    ctx.config().num_drivers,
                    err.message
                )
            ));
        }
    }
    Ok(())
}

/// An isolated group of workers serving TCP requests on ephemeral ports.
pub struct TestWorkerCluster(Vec<WorkerNode>);

impl TestWorkerCluster {
    pub fn start(count: usize, config: &ExecutionConfig) -> Self {
        Self::spawn(count, |_| {
            WorkerNode::start("127.0.0.1:0", config.clone()).unwrap()
        })
    }

    pub fn with_storage(
        count: usize,
        config: &ExecutionConfig,
        storage: &Arc<dyn WorkerStorageProvider>,
    ) -> Self {
        Self::spawn(count, |_| {
            WorkerNode::start_with_storage("127.0.0.1:0", config.clone(), Arc::clone(storage))
                .unwrap()
        })
    }

    fn spawn(count: usize, start: impl FnMut(usize) -> WorkerNode) -> Self {
        Self((0..count).map(start).collect())
    }

    pub fn addresses(&self) -> Vec<String> {
        self.0.iter().map(WorkerNode::addr).collect()
    }
}
