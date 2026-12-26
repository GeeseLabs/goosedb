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

use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::runtime::SplitMix64;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::VectorError;
use goose_vector::WorkerStorageProvider;

use crate::comparison::ColumnPolicy;
use crate::comparison::ResultPolicy;
use crate::comparison::RowOrder;
use crate::comparison::canonical_text;
use crate::comparison::compare_rows;
use crate::comparison::compare_schemas;
use crate::sql_fixture::SqlFixture;

/// Uniquely named directory under the system temporary directory. Dropping it removes the
/// directory and its contents, including when a test panics.
pub struct TestDir(tempfile::TempDir);

impl TestDir {
    /// Creates `goose-{label}-XXXXXX`; the random suffix keeps concurrent tests apart.
    pub fn new(label: &str) -> Self {
        Self(
            tempfile::Builder::new()
                .prefix(&format!("goose-{label}-"))
                .tempdir()
                .unwrap(),
        )
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

impl Deref for TestDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        self.path()
    }
}

/// Deterministic SplitMix64 PRNG shared across test generators and benchmark drivers.
pub struct SplitMixRng(SplitMix64);

impl SplitMixRng {
    pub fn new(seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let _ = rng.next_u64();
        Self(rng)
    }

    pub fn from_raw_seed(seed: u64) -> Self {
        Self(SplitMix64::new(seed))
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.0.next_u64()
    }

    #[inline]
    pub fn gen_range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + (self.next_u64() % (hi - lo))
    }
}

pub fn i32_col(buf: MutableBuffer<i32>) -> Vector {
    Vector::Flat(FlatVector::Int32 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn i64_col(buf: MutableBuffer<i64>) -> Vector {
    Vector::Flat(FlatVector::Int64 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn f64_col(buf: MutableBuffer<f64>) -> Vector {
    Vector::Flat(FlatVector::Float64 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn date32_col(buf: MutableBuffer<i32>) -> Vector {
    Vector::Flat(FlatVector::Date32 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn str_col(builder: StringViewBuilder) -> Vector {
    Vector::Flat(builder.finish())
}

pub fn row_batch(schema: &Schema, cols: &[Vec<ScalarValue>]) -> RowVector {
    assert_eq!(schema.fields.len(), cols.len());
    let vectors = schema
        .fields
        .iter()
        .zip(cols)
        .map(|(f, vals)| Vector::from_scalars(&f.data_type, vals).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

/// Extracts active rows from `batches` without concatenating or repacking columns.
pub fn batches_to_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let total: usize = batches.iter().map(RowVector::active_rows).sum();
    let mut rows = Vec::with_capacity(total);
    for batch in batches {
        rows.extend(batch.active_indices().map(|row| batch.get_row(row)));
    }
    rows
}

pub fn concat_batches_to_rows(
    schema: Arc<Schema>,
    batches: &[RowVector],
) -> exn::Result<Vec<Vec<ScalarValue>>, VectorError> {
    for batch in batches {
        if batch.active_rows() == 0 {
            continue;
        }
        if batch.columns.len() != schema.len() {
            exn::bail!(VectorError::type_mismatch(format!(
                "Cannot extract rows from a batch with {} columns into a schema with {} columns",
                batch.columns.len(),
                schema.len(),
            )));
        }
    }
    Ok(batches_to_rows(batches))
}

/// Lossless canonical text of each value (see [`canonical_text`]). Equal text means equal
/// SQL values of the same column, so callers may compare it exactly; it is never rounded.
pub fn format_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(canonical_text).collect())
        .collect()
}

pub fn plan_is_ordered(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { .. } => true,
        LogicalPlan::WithCtes { body, .. } => plan_is_ordered(body),
        LogicalPlan::Limit { input, .. } | LogicalPlan::Project { input, .. } => {
            plan_is_ordered(input)
        }
        _ => false,
    }
}

pub fn normalize_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    let mut formatted = format_rows(rows);
    formatted.sort();
    formatted
}

pub fn normalize_for_plan(
    plan: &goose_ir::LogicalPlan,
    rows: Vec<Vec<ScalarValue>>,
) -> Vec<Vec<String>> {
    if plan_is_ordered(plan) {
        format_rows(rows)
    } else {
        normalize_rows(rows)
    }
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
    let df = ctx
        .fixture_query(sql)
        .map_err(crate::TestUtilError::from_dataframe)?;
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
    let query = reference
        .fixture_query(sql)
        .map_err(crate::TestUtilError::from_dataframe)?;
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
