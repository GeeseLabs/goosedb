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

use goose_exec::ExecutionProfile;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;

use super::SessionContext;
use crate::error::DataFrameError;
use crate::stream::PlannedQuery;

impl SessionContext {
    pub(crate) fn validate_memory_batch(
        batch: &RowVector,
        schema: &Schema,
    ) -> exn::Result<(), DataFrameError> {
        batch
            .validate_schema(schema)
            .map_err(|e| DataFrameError::new(e.code, e.message.clone()))?;
        for (field, column) in schema.fields.iter().zip(&batch.columns) {
            if !field.nullable
                && column.may_have_nulls()
                && batch.active_indices().any(|row| column.is_null(row))
            {
                exn::bail!(DataFrameError::type_mismatch(format!(
                    "Non-nullable column '{}' contains NULL",
                    field.name
                )));
            }
        }
        Ok(())
    }

    pub(super) fn write_temp_table(
        &mut self,
        name: &str,
        schema: Schema,
        batches: Vec<RowVector>,
        mode: goose_ir::SinkWriteMode,
    ) -> exn::Result<String, DataFrameError> {
        use goose_ir::SinkWriteMode;
        let canonical = self.memory_relation_leaf(name).unwrap_or(name).to_owned();
        let mut staged: Vec<RowVector> = Vec::new();
        if let Some(existing) = self.catalog.get(&canonical) {
            if mode == SinkWriteMode::ErrorIfExists {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Table '{canonical}' already exists"
                )));
            }
            if self
                .sink_targets
                .get(&canonical)
                .is_none_or(|t| t.format != SinkFormat::Memory)
            {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Table '{canonical}' is not a TEMP table"
                )));
            }
            if mode == SinkWriteMode::Append {
                let source = existing
                    .as_any()
                    .downcast_ref::<MemoryTableSource>()
                    .ok_or_else(|| DataFrameError::invalid_sql("Invalid TEMP table source"))?;
                if !source.schema().same_layout(&schema) {
                    exn::bail!(DataFrameError::invalid_sql(
                        "TEMP append schema does not match the table"
                    ));
                }
                staged.extend_from_slice(source.batches());
            }
        }
        for batch in batches {
            Self::validate_memory_batch(&batch, &schema).map_err(|_| {
                DataFrameError::invalid_sql("TEMP data does not match the table schema")
            })?;
            staged.push(batch.into_compact());
        }
        let source = MemoryTableSource::new(&canonical, schema, staged);
        self.check_memory_table_size(&canonical, source.batches())?;
        let target = SinkTableTarget {
            path: format!("memory://{canonical}"),
            format: SinkFormat::Memory,
            partition_by: Vec::new(),
            options: Default::default(),
        };
        self.register_table_with_sink_target(&canonical, Arc::new(source), Some(target));
        Ok(canonical)
    }

    pub(crate) fn check_memory_table_size(
        &self,
        name: &str,
        batches: &[RowVector],
    ) -> exn::Result<(), DataFrameError> {
        let mut check = self.memory_table_budget(name);
        for batch in batches {
            check(batch).map_err(DataFrameError::from_io)?;
        }
        Ok(())
    }

    fn retained_table_allocations(&self, omit: &str) -> (usize, std::collections::HashSet<usize>) {
        let mut used = 0usize;
        let mut seen = std::collections::HashSet::new();
        for (name, source) in &self.catalog {
            if name == omit {
                continue;
            }
            if let Some(table) = source.as_any().downcast_ref::<MemoryTableSource>() {
                for batch in table.batches() {
                    batch.visit_allocations(|ptr, bytes| {
                        if seen.insert(ptr) {
                            used = used.saturating_add(bytes);
                        }
                    });
                }
            }
        }
        (used, seen)
    }

    pub(crate) fn remaining_table_bytes(&self) -> Option<usize> {
        self.config
            .memory_limit_bytes
            .map(|limit| limit.saturating_sub(self.retained_table_allocations("").0))
    }

    pub(crate) fn memory_table_budget(
        &self,
        name: &str,
    ) -> impl FnMut(&RowVector) -> exn::Result<(), goose_io::IoError> + use<> {
        let limit = self.config.memory_limit_bytes;
        let (mut used, mut seen) = limit
            .map(|_| self.retained_table_allocations(name))
            .unwrap_or_default();
        move |batch| {
            if let Some(limit) = limit {
                batch.visit_allocations(|ptr, bytes| {
                    if seen.insert(ptr) {
                        used = used.saturating_add(bytes);
                    }
                });
                if used > limit {
                    exn::bail!(goose_io::IoError::new(
                        goose_ir::ErrorCode::MemoryLimitExceeded,
                        format!(
                            "Memory tables retain {used} bytes, exceeding memory_limit_bytes {limit}"
                        )
                    ));
                }
            }
            Ok(())
        }
    }

    /// Materializes the result of a TEMP CTAS or INSERT and returns its sink summary.
    pub fn commit_temp_sink(
        &mut self,
        spec: &SinkSpec,
        schema: Schema,
        batches: Vec<RowVector>,
    ) -> exn::Result<(String, goose_vector::SinkCommitInfo), DataFrameError> {
        let name = spec
            .table_name
            .as_deref()
            .ok_or_else(|| DataFrameError::invalid_sql("Missing TEMP target name"))?;
        let rows = batches.iter().map(|b| b.active_rows() as u64).sum();
        let bytes = batches.iter().map(|b| b.decoded_bytes() as u64).sum();
        let canonical = self.write_temp_table(name, schema, batches, spec.write_mode)?;
        Ok((
            canonical,
            goose_vector::SinkCommitInfo {
                target_path: spec.target_path.clone(),
                format: SinkFormat::Memory,
                write_mode: spec.write_mode,
                rows_written: rows,
                files_written: 0,
                bytes_written: bytes,
                output_files: Vec::new(),
                snapshot_id: None,
                format_version: None,
                detail_summary: None,
                payload: None,
            },
        ))
    }

    pub(super) fn execute_temp_input(
        &mut self,
        plan: LogicalPlan,
        spec: &SinkSpec,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let df = PlannedQuery {
            ctx: self,
            plan,
            sink: None,
        };
        let schema = df.schema();
        let (batches, mut profile) = df.collect_with_profile(None)?;
        let (_, info) = self.commit_temp_sink(spec, schema, batches)?;
        let summary =
            goose_exec::sink_summary_to_batch(&info).map_err(DataFrameError::from_exec)?;
        profile.sink_summary = Some(info);
        Ok((vec![summary], profile))
    }
}
