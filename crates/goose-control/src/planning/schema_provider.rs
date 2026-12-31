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

//! Authorized `SchemaProvider` adapter bridging SQL binding with control-plane policies.

use std::path::Path;

use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_session::SessionContext;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;

use crate::ControlPlane;
use crate::TableAccess;
use crate::TableKind;
use crate::catalog::CatalogState;

pub(crate) enum PivotDiscovery<'a> {
    Execute,
    Reject,
    Defer(&'a std::cell::Cell<bool>),
}

pub(crate) struct ControlSchemaProvider<'a> {
    pub(crate) control: &'a ControlPlane,
    pub(crate) session: &'a SessionContext,
    pub(crate) state: &'a CatalogState,
    pub(crate) warehouse_dir: Option<&'a Path>,
    pub(crate) warehouse_location: Option<&'a str>,
    pub(crate) pivot_discovery: PivotDiscovery<'a>,
    pub(crate) query_read: bool,
    /// Set for statements about to run. Previews never change a catalog.
    pub(crate) create_namespaces: bool,
}

impl ControlSchemaProvider<'_> {
    fn check_source(&self, name: &str) -> exn::Result<(), goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Select)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()).into())
    }
}

impl SchemaProvider for ControlSchemaProvider<'_> {
    fn allow_temp_view_local_sources(&self) -> bool {
        self.session.allow_temp_view_local_sources()
    }

    fn bind_catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<goose_ir::LogicalPlan>, goose_sql::SqlError> {
        self.validate_source_read()?;
        let plan = self.session.bind_catalog_definition(name, sql)?;
        if let Some(plan) = &plan {
            for source in plan.referenced_tables() {
                self.check_source(&source)?;
            }
        }
        Ok(plan)
    }

    fn candidate_table_names(&self, scope: &[String]) -> Vec<String> {
        if !self.query_read {
            return Vec::new();
        }
        self.session.candidate_table_names(scope)
    }

    fn validate_source_read(&self) -> exn::Result<(), goose_sql::SqlError> {
        if self.query_read {
            Ok(())
        } else {
            Err(goose_sql::SqlError::new(
                ErrorCode::AccessDenied,
                "Reading a source table requires query:read",
            )
            .into())
        }
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        self.session.sample_query(dataset, query_nr)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        self.session.sample_dataset_tables(dataset)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Write)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session.validate_table_write(name, temporary)
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.session.has_custom_format(name)
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.check_source(name).ok()?;
        self.session.table_schema(name)
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.catalog_table_exists(name)
    }

    fn binding_schema(
        &self,
        name: &str,
        scan: bool,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.binding_schema(name, scan, binder)
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.table_schema_checked(name)
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.table_scan_schema_checked(name)
    }

    fn resolve_table_function(
        &self,
        spec: &goose_sql::TableFunctionSpec,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let key = SessionContext::table_function_source_key(spec)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.check_source(&key)?;
        self.session.resolve_table_function(spec)
    }

    fn resolve_sample_fallback_table(
        &self,
        dataset: &str,
        table: &str,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let name = format!("sample.{dataset}.{table}");
        self.check_source(&name)?;
        self.session.resolve_sample_fallback_table(dataset, table)
    }

    fn expand_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.session.expand_views(plan, binder)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<goose_ir::ScalarValue>, goose_sql::SqlError> {
        match self.pivot_discovery {
            PivotDiscovery::Execute => return self.session.discover_pivot_values(plan),
            PivotDiscovery::Defer(requested) => requested.set(true),
            PivotDiscovery::Reject => {}
        }
        exn::bail!(goose_sql::SqlError::invalid_sql(
            "The output columns of a dynamic PIVOT require execution",
        ));
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_target_checked(name).ok().flatten()
    }

    fn sink_target_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_sql::SqlError> {
        Ok(self.resolve_write_target(name)?.into_target())
    }

    fn resolve_write_target(
        &self,
        name: &str,
    ) -> exn::Result<goose_sql::SinkResolution, goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Write)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        let rec = self.state.table_record(name);
        if let Some(rec) = rec {
            if rec.kind == TableKind::Temp {
                return self.session.resolve_write_target(name);
            }
            if self.session.external_locations(name).is_some()
                || matches!(rec.registration, crate::catalog::Registration::Other)
                || rec.pinned_snapshot_id().is_some()
                || (rec.kind == TableKind::Iceberg
                    && rec.location.trim_end_matches('/').ends_with(".json"))
            {
                return Ok(goose_sql::SinkResolution::ExistingNonWritable);
            }
            // Only the session registration knows whether the source owns a writable root.
            return self.session.resolve_write_target(&rec.name);
        }
        self.session.resolve_write_target(name)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.session.default_table_format().or_else(|| {
            self.warehouse_location
                .filter(|loc| {
                    !goose_sample::is_sample_uri(loc)
                        && goose_lakehouse::goose_db::is_goose_location(loc)
                })
                .map(|_| SinkFormat::Goose)
        })
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        if self.session.runtime_mount_for_table(name).is_some() {
            return self.session.default_table_format_for(name);
        }
        self.default_table_format()
    }

    fn goose_table_for_overwrite(
        &self,
        name: &str,
        location: &str,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        self.control
            .check_output(self.session, Some(name), location)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session.goose_table_for_overwrite(name, location)
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        self.control
            .check_output(self.session, Some(name), location)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session
            .iceberg_catalog_for_create(name, location, format, replace)
    }

    fn cas_generic_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::CasGenericCatalogWrite>, goose_sql::SqlError> {
        self.control
            .check_output(self.session, Some(name), location)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session
            .cas_generic_catalog_for_create(name, location, format, replace)
    }

    fn supports_catalog_table_properties(&self, name: &str) -> bool {
        self.session.supports_catalog_table_properties(name)
    }

    fn new_table_location(
        &self,
        name: &str,
        has_query: bool,
        create_namespace: bool,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        if self.session.runtime_mount_for_table(name).is_some() {
            return self.session.new_table_location(
                name,
                has_query,
                create_namespace && self.create_namespaces,
            );
        }
        Ok(self.default_table_location(name))
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        if self.session.runtime_mount_for_table(name).is_some()
            || self.session.runtime_context().database().is_some()
        {
            return self.session.default_table_location(name);
        }
        if let Some(loc) = self
            .warehouse_location
            .filter(|loc| !goose_sample::is_sample_uri(loc))
        {
            if self.default_table_format() == Some(SinkFormat::Goose) {
                return Some(loc.to_owned());
            }
            let trimmed = loc.trim_end_matches('/');
            return Some(format!("{trimmed}/{name}"));
        }
        self.warehouse_dir
            .map(|dir| dir.join(name).to_string_lossy().into_owned())
    }

    fn current_user(&self) -> String {
        if let Some(user) = self.session.explicit_current_user() {
            return user.to_owned();
        }
        if !self.control.principal.subject.is_empty() {
            return self.control.principal.subject.clone();
        }
        self.session.current_user_name()
    }

    fn server_version(&self) -> String {
        self.session.server_version()
    }

    fn current_settings(&self) -> Vec<(String, String)> {
        self.session.current_settings()
    }

    fn is_session_read_only(&self) -> bool {
        self.session.is_session_read_only()
    }

    fn statement_time(&self) -> std::time::SystemTime {
        goose_sql::SchemaProvider::statement_time(self.session)
    }

    fn session_timeout_ms(&self) -> Option<u64> {
        self.session.session_timeout_ms()
    }

    fn resolve_show_scope(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        default_to_session: bool,
    ) -> exn::Result<(Option<String>, Option<String>), goose_sql::SqlError> {
        let runtime = self.session.runtime_context();
        if let Some(alias) = catalog {
            if let Some(mount) = runtime.mounts().resolve(alias) {
                self.control
                    .check_resource(
                        self.session,
                        &mount.alias,
                        Some(&mount.alias),
                        &mount.source,
                        TableAccess::Show,
                    )
                    .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
            }
            return self.session.resolve_show_scope_for_control(
                Some(alias),
                schema,
                default_to_session,
            );
        }
        if !default_to_session {
            return Ok((None, None));
        }
        if let Some(alias) = runtime.database()
            && !self.control.may_show_catalog_in(&runtime, alias)
        {
            return Ok((Some("memory".to_owned()), None));
        }
        self.session
            .resolve_show_scope_for_control(None, schema, true)
    }

    fn relation_identity(
        &self,
        name: &str,
    ) -> exn::Result<Option<[String; 3]>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.relation_identity_for_control(name)
    }
}

impl ControlPlane {
    pub(crate) fn schema_provider<'a>(
        &'a self,
        state: &'a CatalogState,
        pivot_discovery: PivotDiscovery<'a>,
    ) -> ControlSchemaProvider<'a> {
        ControlSchemaProvider {
            control: self,
            session: &state.session,
            state,
            warehouse_dir: self.warehouse_dir.as_deref(),
            warehouse_location: self.warehouse_location.as_deref(),
            pivot_discovery,
            query_read: self.principal.scopes.contains("query:read"),
            create_namespaces: false,
        }
    }
}
