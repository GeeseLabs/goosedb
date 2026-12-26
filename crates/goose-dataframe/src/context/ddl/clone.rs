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

//! Zero-copy Iceberg `CREATE TABLE ... CLONE` execution.

use goose_sql::SchemaProvider;

use crate::context::SessionContext;
use crate::context::runtime::IcebergTargetMode;
use crate::error::DataFrameError;

impl SessionContext {
    pub(super) fn execute_clone_table_ddl(
        &mut self,
        name: &str,
        source: &str,
        time_travel: Option<&goose_sql::TimeTravel>,
        location: &str,
        options: &goose_ir::SinkOptions,
        conflict: goose_sql::CreateConflict,
    ) -> exn::Result<String, DataFrameError> {
        let or_replace = conflict == goose_sql::CreateConflict::Replace;
        let if_not_exists = conflict == goose_sql::CreateConflict::Ignore;
        let resolved = self
            .resolve_iceberg_target(source, IcebergTargetMode::ReadClone)?
            .ok_or_else(|| DataFrameError::table_not_found(self.missing_table_message(source)))?;
        let src_location = if resolved.catalog.is_some() {
            resolved.location.as_str()
        } else {
            resolved
                .metadata_location
                .as_deref()
                .unwrap_or(resolved.location.as_str())
        };
        if location.is_empty() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "CREATE TABLE '{name}' CLONE requires a concrete destination location"
            )));
        }
        let dst_creds = self
            .credentials_for_sink(location, Some(name))
            .map_err(DataFrameError::from_io)?;
        if if_not_exists {
            if options.iceberg_catalog.is_some() {
                if self
                    .mounted_table(name)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
                {
                    return Ok(format!("Table '{name}' already exists; skipped"));
                }
            } else if goose_io::IcebergTableSource::open_location(
                name,
                location,
                None,
                dst_creds.clone(),
            )
            .is_ok()
            {
                self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
        }
        let selector = match time_travel {
            None => match resolved.pinned_snapshot_id {
                Some(id) => goose_io::IcebergSnapshotSelector::SnapshotId(id),
                None => goose_io::IcebergSnapshotSelector::Current,
            },
            Some(goose_sql::TimeTravel::SnapshotId(id)) => {
                goose_io::IcebergSnapshotSelector::SnapshotId(*id)
            }
            Some(goose_sql::TimeTravel::TimestampMs(ts)) => {
                goose_io::IcebergSnapshotSelector::TimestampMs(*ts)
            }
            Some(goose_sql::TimeTravel::Branch(branch)) => {
                goose_io::IcebergSnapshotSelector::Branch(branch.clone())
            }
            Some(goose_sql::TimeTravel::Tag(tag)) => {
                goose_io::IcebergSnapshotSelector::Tag(tag.clone())
            }
        };
        // A zero-copy clone must publish a retention tag on the source.
        self.validate_write_mount(Some(source))?;
        self.validate_write_location(src_location)?;
        let req = goose_io::IcebergCloneRequest {
            selector,
            replace: or_replace,
            target_catalog: options.iceberg_catalog.as_deref().cloned(),
            write_origin: self.write_origin.clone(),
        };
        let report = match goose_io::clone_iceberg_table(
            src_location,
            resolved.catalog,
            &resolved.credentials,
            location,
            &dst_creds,
            req,
        ) {
            Ok(report) => report,
            Err(err) if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict => {
                if options.iceberg_catalog.is_some() {
                    if self
                        .mounted_table(name)
                        .map_err(DataFrameError::from_io)?
                        .is_some()
                    {
                        return Ok(format!("Table '{name}' already exists; skipped"));
                    }
                    return Err(DataFrameError::from_io(err));
                }
                self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        };
        self.storage_committed(location);
        if options.iceberg_catalog.is_none() {
            self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
        }
        Ok(format!(
            "Cloned table '{name}' from '{source}' ({} rows)",
            report.cloned_rows
        ))
    }
}
