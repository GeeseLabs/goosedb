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

//! Executes the same SQL against a fixture catalog through the embedding API and
//! exposes its logical plan separately for the differential oracle.

use goose_exec::ExecutionProfile;
use goose_exec::PhysicalPlan;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_session::StatementPlan;
use goose_vector::RowVector;

use crate::DataFrameError;
use crate::Database;
use crate::QueryStream;

pub struct FixtureQuery<'a> {
    pub ctx: &'a SessionContext,
    pub sql: String,
    plan: StatementPlan<LogicalPlan>,
}

pub trait SqlFixture {
    fn fixture_query(&self, sql: &str) -> exn::Result<FixtureQuery<'_>, DataFrameError>;
    fn fixture_table(&self, name: &str) -> exn::Result<FixtureQuery<'_>, DataFrameError>;
    fn fixture_output(&self, sql: &str) -> exn::Result<SqlOutput, DataFrameError>;
}

impl SqlFixture for SessionContext {
    fn fixture_query(&self, sql: &str) -> exn::Result<FixtureQuery<'_>, DataFrameError> {
        Ok(FixtureQuery {
            ctx: self,
            sql: sql.to_owned(),
            plan: self.query_logical_plan(sql)?,
        })
    }

    fn fixture_table(&self, name: &str) -> exn::Result<FixtureQuery<'_>, DataFrameError> {
        let target = if let Some(rel) = goose_ir::RelationRef::parse(name) {
            rel.parts()
                .iter()
                .map(|part| format!("\"{}\"", part.replace('"', "\"\"")))
                .collect::<Vec<_>>()
                .join(".")
        } else {
            format!("\"{}\"", name.replace('"', "\"\""))
        };
        self.fixture_query(&format!("SELECT * FROM {target}"))
    }

    fn fixture_output(&self, sql: &str) -> exn::Result<SqlOutput, DataFrameError> {
        Database::from_context(self.fork())
            .session(Default::default())?
            .query(sql, &[])?
            .into_sql_output()
    }
}

impl FixtureQuery<'_> {
    pub fn logical_plan(&self) -> &LogicalPlan {
        &self.plan
    }

    pub fn schema(&self) -> Schema {
        self.plan.schema()
    }

    pub fn optimized_plan(&self) -> exn::Result<StatementPlan<LogicalPlan>, DataFrameError> {
        self.ctx.optimize_logical(&self.plan)
    }

    pub fn physical_plan(&self) -> exn::Result<StatementPlan<PhysicalPlan>, DataFrameError> {
        self.ctx.physical_query_plan(&self.plan)
    }

    pub fn explain(&self) -> exn::Result<String, DataFrameError> {
        self.explain_sql("EXPLAIN")
    }

    pub fn explain_analyze(&self) -> exn::Result<String, DataFrameError> {
        self.explain_sql("EXPLAIN ANALYZE")
    }

    fn explain_sql(&self, prefix: &str) -> exn::Result<String, DataFrameError> {
        match self.ctx.fixture_output(&format!("{prefix} {}", self.sql))? {
            SqlOutput::Explain(s) => Ok(s),
            SqlOutput::Rows { .. } => {
                exn::bail!(DataFrameError::internal("Expected EXPLAIN output"))
            }
        }
    }

    pub fn execute_stream(&self) -> exn::Result<QueryStream, DataFrameError> {
        Database::from_context(self.ctx.fork())
            .session(Default::default())?
            .query(&self.sql, &[])
    }

    pub fn collect(&self) -> exn::Result<Vec<RowVector>, DataFrameError> {
        Ok(self.collect_with_profile()?.0)
    }

    pub fn collect_with_profile(
        &self,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        self.execute_stream()?.collect_with_profile()
    }

    pub fn into_arrow_c_stream(self) -> exn::Result<goose_io::ArrowArrayStream, DataFrameError> {
        self.execute_stream()?.into_arrow_c_stream()
    }
}
