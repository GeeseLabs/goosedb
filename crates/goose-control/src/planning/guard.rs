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

//! Statement authorization, table/location access guards, and `goose_scan://` URI extraction.

use goose_ir::ErrorCode;
use goose_session::SessionContext;
use goose_session::context::is_builtin_metadata_table;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

use crate::ControlError;
use crate::ControlPlane;
use crate::TableAccess;
use crate::authz;
use crate::catalog::CatalogState;
use crate::planning::schema_provider::PivotDiscovery;

/// Parses `goose_scan://<kind>?...` and returns `(is_iceberg_table_ref, uris)` where
/// `is_iceberg_table_ref` is true for `iceberg_snapshot`, `iceberg_metadata`,
/// `iceberg_{snapshots,history,files,manifests,partitions}`, and `iceberg_diff` scans whose
/// `uri=` parameter may reference a registered or mounted catalog table.
pub(crate) fn extract_goose_scan_uris(name: &str) -> Option<(bool, Vec<String>)> {
    let (kind, query) = name
        .strip_prefix("goose_scan://")
        .and_then(|s| s.split_once('?'))?;
    let is_iceberg_ref = matches!(
        kind,
        "iceberg_snapshot"
            | "iceberg_metadata"
            | "iceberg_snapshots"
            | "iceberg_history"
            | "iceberg_files"
            | "iceberg_manifests"
            | "iceberg_partitions"
            | "iceberg_diff"
    );
    let uris = query
        .split('&')
        .filter_map(|p| p.split_once('='))
        .filter(|&(key, _)| goose_io::percent::decode_lossy(key) == "uri")
        .map(|(_, value)| goose_io::percent::decode_lossy(value))
        .collect();
    Some((is_iceberg_ref, uris))
}

impl ControlPlane {
    pub(crate) fn query_source_names(&self, sql: &str) -> Vec<String> {
        let state = self.catalog.read_state();
        if !self.principal.scopes.contains("query:read")
            || (state.session.table_stamps().is_empty()
                && state.session.workspace_digest().is_none())
        {
            return Vec::new();
        }
        let raw = match sql_to_plan(sql, &self.schema_provider(&state, PivotDiscovery::Reject)) {
            Ok(
                SqlStatement::Query(plan)
                | SqlStatement::Sink { input: plan, .. }
                | SqlStatement::Delete { plan, .. }
                | SqlStatement::Update { plan, .. }
                | SqlStatement::Merge { plan, .. },
            ) => plan.referenced_tables(),
            Ok(SqlStatement::CloneTable { source, .. }) => state.session.relation_sources(&source),
            Ok(_) => Vec::new(),
            Err(_) => goose_sql::statement_sources(sql)
                .map(|parsed| {
                    parsed
                        .sources
                        .into_iter()
                        .filter_map(|src| match src {
                            goose_sql::StatementSource::Table(parts) => {
                                Some(goose_ir::RelationRef::format_parts(
                                    parts.iter().map(String::as_str),
                                ))
                            }
                            _ => None,
                        })
                        .flat_map(|name| state.session.relation_sources(&name))
                        .collect()
                })
                .unwrap_or_default(),
        };
        let mut names = Vec::with_capacity(raw.len());
        for name in raw {
            if let Some((true, uris)) = extract_goose_scan_uris(&name) {
                for uri in uris {
                    if !uri.is_empty() && !uri.starts_with("goose_scan://") {
                        names.push(uri);
                    }
                }
            }
            names.push(name);
        }
        names
    }

    pub(crate) fn check_location(
        &self,
        session: &SessionContext,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        self.check_resource(session, location, None, location, access)
    }

    pub(crate) fn check_output(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
    ) -> exn::Result<(), ControlError> {
        self.check_output_access(session, name, location, TableAccess::Write)
    }

    pub(crate) fn check_maintain_output(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
    ) -> exn::Result<(), ControlError> {
        self.check_output_access(session, name, location, TableAccess::Maintain)
    }

    fn check_output_access(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let mount = name
            .and_then(|n| session.runtime_mount_for_table(n))
            .map(|mounted| mounted.mount);
        // A catalog that has yet to assign the location stands for it. The assigned one is
        // checked before the first write.
        let location = match mount {
            Some(mount) if location.is_empty() => &mount.source,
            _ => location,
        };
        self.check_resource(
            session,
            name.unwrap_or(location),
            mount.map(|mount| mount.alias.as_str()),
            location,
            access,
        )
    }

    pub(crate) fn check_resource(
        &self,
        session: &SessionContext,
        name: &str,
        alias: Option<&str>,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let location = location.trim();
        self.authorize_table(access, name, alias, Some(location))?;
        for root in self.internal_storage_roots() {
            if authz::matches_location(&root, location) {
                exn::bail!(ControlError::access_denied(
                    "Access to coordinator internal storage is denied"
                ));
            }
        }
        let host = self.operator_runtime();
        let local = session.runtime_context();
        // Unlike the denial checks, glob overlap alone never grants access.
        if alias.is_none()
            && goose_io::is_remote_uri(location)
            && self.has_table_policy()
            && !host
                .mounts()
                .iter()
                .chain(local.mounts().iter())
                .any(|mount| {
                    goose_session::context::location_within_directory(&mount.source, location)
                })
        {
            exn::bail!(ControlError::access_denied(
                "Remote URI outside configured mounts"
            ));
        }
        if matches!(access, TableAccess::Write | TableAccess::Maintain) {
            for mount in host.mounts().iter().chain(local.mounts().iter()) {
                if mount.read_only && authz::matches_location(&mount.source, location) {
                    let verb = if access == TableAccess::Maintain {
                        "optimize"
                    } else {
                        "write into"
                    };
                    exn::bail!(ControlError::access_denied(format!(
                        "Cannot {verb} read-only mount '{}'",
                        mount.alias
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn check_table_location(
        &self,
        state: &CatalogState,
        name: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let session = &state.session;
        if let Some((is_iceberg_ref, uris)) = extract_goose_scan_uris(name) {
            for uri in uris {
                if is_iceberg_ref && !uri.starts_with("goose_scan://") {
                    self.check_table_location(state, &uri, access)?;
                } else {
                    self.check_resource(session, name, None, &uri, access)?;
                }
            }
            return Ok(());
        }
        // These views belong to no catalog, whatever the default one is. Each lists only what
        // the caller may see.
        if access == TableAccess::Select && is_builtin_metadata_table(name) {
            return Ok(());
        }
        let mount = session
            .runtime_mount_for_table(name)
            .map(|mounted| mounted.mount);
        let alias = mount.map(|mount| mount.alias.as_str());
        if let Some(locations) = session.external_locations(name) {
            for uri in locations {
                self.check_resource(session, name, None, uri, access)?;
            }
            return Ok(());
        }
        let canonical = session.canonical_registered_name(name).unwrap_or(name);
        if let Some(record) = state.session.table_stamp(canonical) {
            if canonical != name {
                self.check_resource(session, name, alias, &record.location, access)?;
            }
            return self.check_resource(session, canonical, alias, &record.location, access);
        }
        if let Some(path) = session.registered_table_location(canonical) {
            if canonical != name {
                self.check_resource(session, name, alias, path, access)?;
            }
            return self.check_resource(session, canonical, alias, path, access);
        }
        if let Some(mount) = mount {
            self.check_resource(session, name, alias, &mount.source, access)?;
            if let Some(path) = session.default_table_location(name) {
                self.check_resource(session, name, alias, &path, access)?;
            }
            return Ok(());
        }
        self.check_location(session, name, access)
    }

    /// Schema DDL needs write access to the schema by its qualified name.
    fn authorize_schema(
        &self,
        state: &CatalogState,
        name: &[String],
    ) -> exn::Result<(), ControlError> {
        let runtime = state.session.runtime_context();
        let (alias, schema) = match name {
            [alias, schema] => (Some(alias.as_str()), schema),
            [schema] => (runtime.database(), schema),
            // Execution rejects any other form.
            _ => return Ok(()),
        };
        let Some(mount) = alias.and_then(|alias| runtime.mounts().resolve(alias)) else {
            return Ok(());
        };
        self.check_resource(
            &state.session,
            &format!("{}.{schema}", mount.alias),
            Some(&mount.alias),
            &mount.source,
            TableAccess::Write,
        )
    }

    pub(crate) fn authorize_statement(
        &self,
        state: &CatalogState,
        stmt: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        let (target, _) = stmt.explain_target();
        match target {
            SqlStatement::Query(plan) | SqlStatement::Sink { input: plan, .. } => {
                if let SqlStatement::Sink { spec, .. } = target {
                    self.check_output(
                        &state.session,
                        spec.table_name.as_deref(),
                        &spec.target_path,
                    )?;
                }
                for name in plan.referenced_tables() {
                    self.check_table_location(state, &name, TableAccess::Select)?;
                }
            }
            SqlStatement::DescribeTable { table_name } => {
                self.check_table_location(state, table_name, TableAccess::Select)?
            }
            SqlStatement::DescribeQuery { plan } => {
                for name in plan.referenced_tables() {
                    self.check_table_location(state, &name, TableAccess::Select)?;
                }
            }
            SqlStatement::CreateView { name, input, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                for source in input.referenced_tables() {
                    self.check_table_location(state, &source, TableAccess::Select)?;
                }
            }
            SqlStatement::DropView { name, .. }
            | SqlStatement::DropTable { name, .. }
            | SqlStatement::TruncateTable { name, .. }
            | SqlStatement::CreateTable { name, .. }
            | SqlStatement::AlterTable { name, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?
            }
            SqlStatement::CloneTable { name, source, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                self.check_table_location(state, source, TableAccess::Select)?;
            }
            SqlStatement::Delete { table, plan, .. }
            | SqlStatement::Update { table, plan, .. }
            | SqlStatement::Merge { table, plan, .. } => {
                self.check_table_location(state, table, TableAccess::Write)?;
                for source in plan.referenced_tables() {
                    self.check_table_location(state, &source, TableAccess::Select)?;
                }
            }
            SqlStatement::RenameTable { name, new_name } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                let renamed = state.session.renamed_table(name, new_name);
                self.check_table_location(state, &renamed, TableAccess::Write)?;
            }
            SqlStatement::CreateSchema { name, .. } | SqlStatement::DropSchema { name, .. } => {
                self.authorize_schema(state, name)?;
                if let SqlStatement::DropSchema { cascade: true, .. } = stmt {
                    let objects = state
                        .session
                        .schema_objects(name)
                        .map_err(ControlError::from_dataframe)?;
                    for object in objects {
                        self.check_table_location(state, &object, TableAccess::Write)?;
                    }
                }
            }
            SqlStatement::Context(command) => {
                use goose_sql::ContextStatement;
                let runtime = state.session.runtime_context();
                let alias = match command.as_ref() {
                    ContextStatement::RegisterTable { name, .. } => {
                        let relation =
                            goose_ir::RelationRef::format_parts(name.iter().map(String::as_str));
                        self.check_table_location(state, &relation, TableAccess::Write)?;
                        None
                    }
                    ContextStatement::Optimize {
                        target: Some(goose_sql::ContextTarget::Location(path)),
                        ..
                    } => {
                        self.check_location(&state.session, path, TableAccess::Maintain)?;
                        None
                    }
                    ContextStatement::Optimize {
                        target: Some(goose_sql::ContextTarget::Name(parts)),
                        ..
                    } => {
                        let relation =
                            goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
                        self.check_table_location(state, &relation, TableAccess::Maintain)?;
                        None
                    }
                    ContextStatement::Optimize { target: None, .. } => runtime.database(),
                    ContextStatement::Use { database, .. } => Some(database.as_str()),
                    _ => None,
                };
                if let Some(mount) = alias.and_then(|a| runtime.mounts().resolve(a)) {
                    let access = if matches!(command.as_ref(), ContextStatement::Optimize { .. }) {
                        TableAccess::Maintain
                    } else {
                        TableAccess::Show
                    };
                    self.check_resource(
                        &state.session,
                        &mount.alias,
                        Some(&mount.alias),
                        &mount.source,
                        access,
                    )?;
                }
            }
            _ => {}
        }
        if !self.principal.scopes.contains("query:read")
            && match target {
                SqlStatement::Query(plan)
                | SqlStatement::Sink { input: plan, .. }
                | SqlStatement::Delete { plan, .. }
                | SqlStatement::Update { plan, .. }
                | SqlStatement::Merge { plan, .. } => !plan.referenced_tables().is_empty(),
                SqlStatement::CloneTable { .. } => true,
                _ => false,
            }
        {
            return Err(
                ControlError::access_denied("Reading a source table requires query:read").into(),
            );
        }
        Ok(())
    }

    pub(crate) fn check_job_statement(
        &self,
        sql: &str,
        read_only: bool,
    ) -> exn::Result<(), ControlError> {
        // Reject access violations and ambiguous serve outputs before allocating a job.
        let scopes = &self.principal.scopes;
        if read_only
            && scopes.contains("query:read")
            && !self.has_table_policy()
            && self.internal_storage_roots().is_empty()
        {
            return Ok(());
        }
        let state = self.catalog.read_state();
        let provider = self.schema_provider(&state, PivotDiscovery::Reject);
        match sql_to_plan(sql, &provider) {
            Ok(stmt) => {
                self.authorize_statement(&state, &stmt)?;
                self.validate_statement_output(&state.session, &stmt)
            }
            Err(err) if err.code == ErrorCode::AccessDenied => Err(ControlError::from_sql(err)),
            _ => Ok(()),
        }
    }
}
