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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_lakehouse::mounts::MountKind;
use goose_sample::SampleDataset;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::TableStorageOwnership;
use crate::context::metadata::format_ir_data_type;
use crate::context::runtime::MetadataScanKind;
use crate::context::runtime::rows_batch;

/// Built-in read-only metadata namespaces (`information_schema`, `system`, and `pg_catalog`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BuiltinMetadataSchema {
    InformationSchema,
    System,
    PgCatalog,
}

impl BuiltinMetadataSchema {
    pub const fn readonly_error(self) -> &'static str {
        match self {
            Self::InformationSchema => "The information_schema is read-only",
            Self::System => "The system catalog is read-only",
            Self::PgCatalog => "The pg_catalog schema is read-only",
        }
    }
}

/// Identifies the built-in metadata schema when `name` is a 2-part `<schema>.<view>` reference.
///
/// Reserving 2-part `information_schema.<view>`, `system.<view>`, and `pg_catalog.<view>` names
/// prevents any user mount aliased with those names from shadowing built-in metadata views while
/// still allowing 3-part `<mount>.<namespace>.<table>` references against such a mount.
pub fn builtin_metadata_schema(name: &str) -> Option<BuiltinMetadataSchema> {
    let rel = goose_ir::RelationRef::parse(name)?;
    let [schema, table] = rel.parts() else {
        return None;
    };
    if table.is_empty() {
        return None;
    }
    if schema.eq_ignore_ascii_case("information_schema") {
        Some(BuiltinMetadataSchema::InformationSchema)
    } else if schema.eq_ignore_ascii_case("system") {
        Some(BuiltinMetadataSchema::System)
    } else if schema.eq_ignore_ascii_case("pg_catalog") {
        Some(BuiltinMetadataSchema::PgCatalog)
    } else {
        None
    }
}

/// Returns whether `name` belongs to a built-in read-only metadata schema (`information_schema` or
/// `system`).
pub fn is_builtin_metadata_table(name: &str) -> bool {
    builtin_metadata_schema(name).is_some()
}

pub(crate) fn builtin_metadata_readonly_error(name: &str) -> Option<&'static str> {
    builtin_metadata_schema(name).map(BuiltinMetadataSchema::readonly_error)
}

/// Equality filter hints pushed onto a `system.*` or `information_schema.*` scan.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct MetadataScanScope {
    pub catalog: Option<String>,
    pub schema: Option<String>,
}

impl MetadataScanScope {
    fn from_spec(spec: &TableScanSpec) -> Self {
        fn collect_eq(expr: &Expr, out: &mut MetadataScanScope) {
            match expr {
                Expr::BinaryExpr {
                    left,
                    op: BinaryOp::And,
                    right,
                    ..
                } => {
                    collect_eq(left, out);
                    collect_eq(right, out);
                }
                Expr::BinaryExpr {
                    left,
                    op: BinaryOp::Eq,
                    right,
                    ..
                } => match (left.as_ref(), right.as_ref()) {
                    (Expr::Column { name, .. }, Expr::Literal(ScalarValue::Utf8(val)))
                    | (Expr::Literal(ScalarValue::Utf8(val)), Expr::Column { name, .. }) => {
                        match name.as_str() {
                            "catalog_name" | "table_catalog" => out.catalog = Some(val.clone()),
                            "schema_name" | "table_schema" | "schemaname" => {
                                out.schema = Some(val.clone())
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                },
                _ => {}
            }
        }
        let mut scope = Self::default();
        for filter in &spec.filters {
            collect_eq(filter, &mut scope);
        }
        scope
    }

    fn merge(&mut self, other: Self) {
        if self.catalog != other.catalog {
            self.catalog = None;
            self.schema = None;
        } else if self.schema != other.schema {
            self.schema = None;
        }
    }
}

fn record_metadata_scope(spec: &TableScanSpec, scopes: &mut HashMap<String, MetadataScanScope>) {
    if InformationView::named(&spec.table_name).is_none() {
        return;
    }
    let scope = MetadataScanScope::from_spec(spec);
    scopes
        .entry(spec.table_name.clone())
        .and_modify(|existing| existing.merge(scope.clone()))
        .or_insert(scope);
}
/// Thin alias kept for callers within `crate::context` (such as `metadata.rs` and `sandbox.rs`).
pub(crate) fn is_information_schema_table(name: &str) -> bool {
    is_builtin_metadata_table(name)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BuiltinMetadataView {
    InfoSchemata,
    InfoTables,
    InfoViews,
    InfoColumns,
    SystemCatalogs,
    SystemSchemas,
    SystemTables,
    SystemViews,
    SystemColumns,
    SystemTableProperties,
    SystemSettings,
    SystemFunctions,
    PgNamespace,
    PgType,
    PgClass,
    PgAttribute,
    PgTables,
    PgViews,
    PgAm,
    PgIndex,
    PgDescription,
    PgAttrdef,
    PgConstraint,
}

pub(crate) type InformationView = BuiltinMetadataView;

impl BuiltinMetadataView {
    pub(crate) const ALL: &'static [Self] = &[
        Self::InfoSchemata,
        Self::InfoTables,
        Self::InfoViews,
        Self::InfoColumns,
        Self::SystemCatalogs,
        Self::SystemSchemas,
        Self::SystemTables,
        Self::SystemViews,
        Self::SystemColumns,
        Self::SystemTableProperties,
        Self::SystemSettings,
        Self::SystemFunctions,
        Self::PgNamespace,
        Self::PgType,
        Self::PgClass,
        Self::PgAttribute,
        Self::PgTables,
        Self::PgViews,
        Self::PgAm,
        Self::PgIndex,
        Self::PgDescription,
        Self::PgAttrdef,
        Self::PgConstraint,
    ];

    pub(crate) const fn qualified_name(self) -> &'static str {
        match self {
            Self::InfoSchemata => "information_schema.schemata",
            Self::InfoTables => "information_schema.tables",
            Self::InfoViews => "information_schema.views",
            Self::InfoColumns => "information_schema.columns",
            Self::SystemCatalogs => "system.catalogs",
            Self::SystemSchemas => "system.schemas",
            Self::SystemTables => "system.tables",
            Self::SystemViews => "system.views",
            Self::SystemColumns => "system.columns",
            Self::SystemTableProperties => "system.table_properties",
            Self::SystemSettings => "system.settings",
            Self::SystemFunctions => "system.functions",
            Self::PgNamespace => "pg_catalog.pg_namespace",
            Self::PgType => "pg_catalog.pg_type",
            Self::PgClass => "pg_catalog.pg_class",
            Self::PgAttribute => "pg_catalog.pg_attribute",
            Self::PgTables => "pg_catalog.pg_tables",
            Self::PgViews => "pg_catalog.pg_views",
            Self::PgAm => "pg_catalog.pg_am",
            Self::PgIndex => "pg_catalog.pg_index",
            Self::PgDescription => "pg_catalog.pg_description",
            Self::PgAttrdef => "pg_catalog.pg_attrdef",
            Self::PgConstraint => "pg_catalog.pg_constraint",
        }
    }

    pub(crate) fn named(name: &str) -> Option<Self> {
        // The SQL binder folds unquoted identifiers.
        if let Some(view) = name.strip_prefix("information_schema.") {
            return match view {
                "schemata" => Some(Self::InfoSchemata),
                "tables" => Some(Self::InfoTables),
                "views" => Some(Self::InfoViews),
                "columns" => Some(Self::InfoColumns),
                _ => None,
            };
        }
        if let Some(view) = name.strip_prefix("pg_catalog.") {
            return match view {
                "pg_namespace" => Some(Self::PgNamespace),
                "pg_type" => Some(Self::PgType),
                "pg_class" => Some(Self::PgClass),
                "pg_attribute" => Some(Self::PgAttribute),
                "pg_tables" => Some(Self::PgTables),
                "pg_views" => Some(Self::PgViews),
                "pg_am" => Some(Self::PgAm),
                "pg_index" => Some(Self::PgIndex),
                "pg_description" => Some(Self::PgDescription),
                "pg_attrdef" => Some(Self::PgAttrdef),
                "pg_constraint" => Some(Self::PgConstraint),
                _ => None,
            };
        }
        match name.strip_prefix("system.")? {
            "catalogs" => Some(Self::SystemCatalogs),
            "schemas" => Some(Self::SystemSchemas),
            "tables" => Some(Self::SystemTables),
            "views" => Some(Self::SystemViews),
            "columns" => Some(Self::SystemColumns),
            "table_properties" => Some(Self::SystemTableProperties),
            "settings" => Some(Self::SystemSettings),
            "functions" => Some(Self::SystemFunctions),
            _ => None,
        }
    }

    pub(crate) fn schema(self) -> Schema {
        if let Some(schema) = goose_sql::system_table_schema(self.qualified_name()) {
            return schema;
        }
        let cols: &[(&str, DataType)] = match self {
            Self::InfoSchemata => &[
                ("catalog_name", DataType::Utf8),
                ("schema_name", DataType::Utf8),
            ],
            Self::InfoTables | Self::InfoViews => &[
                ("table_catalog", DataType::Utf8),
                ("table_schema", DataType::Utf8),
                ("table_name", DataType::Utf8),
                ("table_type", DataType::Utf8),
            ],
            Self::InfoColumns => &[
                ("table_catalog", DataType::Utf8),
                ("table_schema", DataType::Utf8),
                ("table_name", DataType::Utf8),
                ("column_name", DataType::Utf8),
                ("ordinal_position", DataType::Int64),
                ("data_type", DataType::Utf8),
                ("is_nullable", DataType::Utf8),
            ],
            _ => unreachable!("system.* schemas are defined in goose_sql::system_table_schema"),
        };
        Schema::new(
            cols.iter()
                .map(|(name, dt)| Field::new(*name, dt.clone(), false))
                .collect(),
        )
    }

    pub(crate) fn snapshot(
        self,
        ctx: &SessionContext,
        name: &str,
        scope: &MetadataScanScope,
    ) -> exn::Result<MemoryTableSource, DataFrameError> {
        let rows = match self {
            Self::InfoSchemata | Self::SystemSchemas => {
                schemas_rows(ctx, scope.catalog.as_deref())?
            }
            Self::InfoTables => tables_or_views_rows(ctx, false, false, scope)?,
            Self::InfoViews => tables_or_views_rows(ctx, true, false, scope)?,
            Self::InfoColumns | Self::SystemColumns => columns_rows(ctx, scope)?,
            Self::SystemCatalogs => crate::context::system_schema::catalogs_rows(ctx),
            Self::SystemTables => tables_or_views_rows(ctx, false, true, scope)?,
            Self::SystemViews => crate::context::system_schema::views_rows(ctx, scope)?,
            Self::SystemTableProperties => {
                crate::context::system_schema::table_properties_rows(ctx, scope)?
            }
            Self::SystemSettings => crate::context::system_schema::settings_rows(ctx),
            Self::SystemFunctions => crate::context::system_schema::functions_rows(),
            Self::PgNamespace => crate::context::system_schema::pg_namespace_rows(ctx)?,
            Self::PgType => crate::context::system_schema::pg_type_rows(),
            Self::PgClass => crate::context::system_schema::pg_class_rows(ctx)?,
            Self::PgAttribute => crate::context::system_schema::pg_attribute_rows(ctx)?,
            Self::PgTables => crate::context::system_schema::pg_tables_rows(ctx, scope)?,
            Self::PgViews => crate::context::system_schema::pg_views_rows(ctx, scope)?,
            Self::PgAm => crate::context::system_schema::pg_am_rows(),
            Self::PgIndex | Self::PgDescription | Self::PgAttrdef | Self::PgConstraint => {
                Vec::new()
            }
        };
        let schema = self.schema();
        let batch = rows_batch(&schema, rows)?;
        Ok(MemoryTableSource::new(name, schema, vec![batch]))
    }
}

fn schemas_rows(
    ctx: &SessionContext,
    database: Option<&str>,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let mut rows = Vec::new();
    for (catalog, schema) in ctx.catalog_schemas(database)? {
        rows.push(vec![ScalarValue::Utf8(catalog), ScalarValue::Utf8(schema)]);
    }
    Ok(rows)
}

pub(crate) fn relation_coordinates<'a>(
    ctx: &'a SessionContext,
    parts: &'a [String],
) -> Option<(&'a str, String, &'a str, &'a [String])> {
    let (table, path) = parts.split_last()?;
    let (catalog, namespace) = match path.split_first() {
        Some((catalog, [])) => (catalog.as_str(), ctx.root_schema(catalog).to_owned()),
        Some((catalog, namespaces)) => (catalog.as_str(), namespaces.join(".")),
        None => ("memory", "default".to_owned()),
    };
    Some((catalog, namespace, table.as_str(), path))
}

fn tables_or_views_rows(
    ctx: &SessionContext,
    views_only: bool,
    include_system_columns: bool,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let text = ScalarValue::Utf8;
    let kind = if views_only {
        MetadataScanKind::ViewsOnly
    } else {
        MetadataScanKind::RelationsOnly
    };
    let metadata =
        ctx.catalog_metadata_scoped(scope.catalog.as_deref(), scope.schema.as_deref(), kind)?;
    let mut rows = Vec::with_capacity(metadata.tables.len());
    for (parts, _schema) in metadata.tables {
        let Some((catalog, namespace, table, path)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        let is_view = metadata.views.contains(&parts);
        if views_only && !is_view {
            continue;
        }
        let target = path
            .is_empty()
            .then(|| ctx.registered_target(table))
            .flatten();
        let temporary = !is_view
            && path.is_empty()
            && target
                .as_ref()
                .is_some_and(|t| t.format == goose_ir::SinkFormat::Memory);
        let table_type = if is_view {
            "VIEW"
        } else if temporary {
            "LOCAL TEMPORARY"
        } else {
            "BASE TABLE"
        };
        let mut row = vec![
            text(catalog.to_owned()),
            text(namespace),
            text(table.to_owned()),
            text(table_type.into()),
        ];
        if include_system_columns {
            let (format, read_only) = crate::context::system_schema::table_format_and_read_only(
                ctx,
                &parts,
                path,
                table,
                is_view,
                target.as_ref(),
            );
            row.push(text(format));
            row.push(ScalarValue::Boolean(read_only));
        }
        rows.push(row);
    }
    Ok(rows)
}

fn columns_rows(
    ctx: &SessionContext,
    scope: &MetadataScanScope,
) -> exn::Result<Vec<Vec<ScalarValue>>, DataFrameError> {
    let text = ScalarValue::Utf8;
    let mut rows = Vec::new();
    let metadata = ctx.catalog_metadata_scoped(
        scope.catalog.as_deref(),
        scope.schema.as_deref(),
        MetadataScanKind::WithSchemas,
    )?;
    for (parts, schema) in metadata.tables {
        let Some((catalog, namespace, table, _)) = relation_coordinates(ctx, &parts) else {
            continue;
        };
        for (index, field) in schema.fields().iter().enumerate() {
            rows.push(vec![
                text(catalog.to_owned()),
                text(namespace.clone()),
                text(table.to_owned()),
                text(field.name.clone()),
                ScalarValue::Int64(index as i64 + 1),
                text(format_ir_data_type(&field.data_type)),
                text(if field.nullable { "YES" } else { "NO" }.into()),
            ]);
        }
    }
    Ok(rows)
}

impl SessionContext {
    /// Returns a query-local catalog containing just the referenced metadata views, passing any
    /// pushed `catalog_name` / `schema_name` equality filters down to metadata enumeration.
    pub fn catalog_for_logical_plan(
        &self,
        plan: &LogicalPlan,
        schema_only: bool,
    ) -> exn::Result<HashMap<String, Arc<dyn TableSource>>, DataFrameError> {
        fn collect(plan: &LogicalPlan, scopes: &mut HashMap<String, MetadataScanScope>) {
            let _ = plan.try_visit(&mut |node| -> Result<(), ()> {
                if let LogicalPlan::TableScan(spec) = node {
                    record_metadata_scope(spec, scopes);
                }
                node.any_direct_expr(&mut |expr| {
                    match expr {
                        Expr::ScalarSubquery(sub)
                        | Expr::InSubquery { subquery: sub, .. }
                        | Expr::Exists { subquery: sub, .. } => collect(sub, scopes),
                        _ => {}
                    }
                    false
                });
                Ok(())
            });
        }
        let mut scopes = HashMap::new();
        if !schema_only {
            collect(plan, &mut scopes);
        }
        self.catalog_for_plan_tables_scoped(&plan.referenced_tables(), schema_only, &scopes)
    }

    pub(crate) fn catalog_for_physical_plan(
        &self,
        plan: &goose_exec::PhysicalPlan,
        schema_only: bool,
    ) -> exn::Result<HashMap<String, Arc<dyn TableSource>>, DataFrameError> {
        let mut names = plan.base_tables();
        names.sort_unstable();
        names.dedup();
        let mut scopes = HashMap::new();
        if !schema_only {
            plan.visit(&mut |node| {
                if let goose_exec::PhysicalPlan::Scan { spec } = node {
                    record_metadata_scope(spec, &mut scopes);
                }
            });
        }
        self.catalog_for_plan_tables_scoped(&names, schema_only, &scopes)
    }

    /// Pins only the sources and metadata views referenced by this plan.
    /// Schema-only planning never enumerates a mount.
    pub fn catalog_for_plan_tables(
        &self,
        tables: &[String],
        schema_only: bool,
    ) -> exn::Result<HashMap<String, Arc<dyn TableSource>>, DataFrameError> {
        self.catalog_for_plan_tables_scoped(tables, schema_only, &HashMap::new())
    }

    fn catalog_for_plan_tables_scoped(
        &self,
        tables: &[String],
        schema_only: bool,
        scopes: &HashMap<String, MetadataScanScope>,
    ) -> exn::Result<HashMap<String, Arc<dyn TableSource>>, DataFrameError> {
        let default_scope = MetadataScanScope::default();
        let mut catalog: HashMap<String, Arc<dyn TableSource>> =
            HashMap::with_capacity(tables.len());
        for name in tables {
            if let Some(view) = InformationView::named(name) {
                let source = if schema_only {
                    MemoryTableSource::new(name, view.schema(), Vec::new())
                } else {
                    let scope = scopes.get(name).unwrap_or(&default_scope);
                    view.snapshot(self, name, scope)?
                };
                catalog.insert(name.clone(), Arc::new(source));
            } else if let Some(source) = self.resident_source(name) {
                self.check_registered_source_policy(name, source.as_ref())
                    .map_err(DataFrameError::from_io)?;
                catalog.insert(name.clone(), source);
            } else if self.workspace_digest().is_some()
                && let Some(source) = self
                    .resolve_adhoc_uri_source_checked(name)
                    .map_err(DataFrameError::from_io)?
            {
                catalog.insert(name.clone(), source);
            }
        }
        Ok(catalog)
    }

    // Preserve the conventional root label unless the directory namespace
    // itself uses that name. An empty namespace can only denote the root.
    pub(crate) fn root_schema(&self, catalog: &str) -> &'static str {
        if self
            .runtime
            .mounts()
            .resolve(catalog)
            .and_then(|mount| self.active_directory_namespace(mount))
            == Some("default")
        {
            ""
        } else {
            "default"
        }
    }

    pub(crate) fn catalog_schemas(
        &self,
        database: Option<&str>,
    ) -> exn::Result<BTreeSet<(String, String)>, DataFrameError> {
        let mut schemas = BTreeSet::new();
        let mounts = self.runtime.mounts();
        for mount in mounts
            .catalogs()
            .filter(|m| database.is_none_or(|db| db == m.alias) && self.visible_mount(m))
        {
            let namespaces = (|| {
                mount.check_caller(self.caller.as_ref())?;
                Ok(match mount.kind {
                    MountKind::Iceberg => {
                        let catalog =
                            goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                                self.global_context(),
                                &mount.source,
                                self.mount_credentials(mount, &mount.source)?,
                            )?;
                        catalog
                            .list_all_namespaces()?
                            .into_iter()
                            .map(|parts| parts.join("."))
                            .collect()
                    }
                    MountKind::IcebergRest => {
                        let client =
                            mount.rest_client_for(self.runtime.secrets(), self.caller.as_ref())?;
                        goose_io::run_io_on(self.global_context(), async move {
                            client.list_namespaces().await
                        })?
                        .into_iter()
                        .map(|parts| parts.join("."))
                        .collect()
                    }
                    MountKind::Sample if mount.sample().is_none() => SampleDataset::ALL
                        .into_iter()
                        .map(|d| d.as_str().to_owned())
                        .collect(),
                    _ => self
                        .metadata_namespaces(mount)
                        .map(|namespace| {
                            namespace
                                .unwrap_or_else(|| self.root_schema(&mount.alias))
                                .to_owned()
                        })
                        .collect::<Vec<_>>(),
                })
            })();
            match namespaces {
                Ok(names) => schemas.extend(names.into_iter().map(|ns| (mount.alias.clone(), ns))),
                Err(error) if database.is_some() => return Err(DataFrameError::from_io(error)),
                Err(_) => continue,
            }
        }
        if database.is_none_or(|db| db.eq_ignore_ascii_case("memory"))
            && (self.views().any(|(name, _)| self.visible_table(name))
                || self.table_storage.iter().any(|(name, storage)| {
                    self.visible_table(name)
                        && (matches!(storage, TableStorageOwnership::Memory)
                            || self.runtime_mount_for_table(name).is_none())
                }))
        {
            schemas.insert(("memory".into(), "default".into()));
        }
        Ok(schemas)
    }
}
