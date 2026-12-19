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

use goose_io::iceberg::CreateViewRequest;
use goose_io::iceberg::ReplaceViewRequest;
use goose_io::iceberg::ViewMetadata;
use goose_io::iceberg::ViewRepresentation;
use goose_io::iceberg::rest_client::IcebergRestClient;
use goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_plan_exprs_infallible;
use goose_ir::transform_plan_up_infallible;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_sql::StatementSource;
use goose_sql::StatementSources;

use super::*;

const PINNED_COLUMNS: &str = "goose.view.columns";
const MANAGED_BY: &str = "goose.managed_by";

#[derive(Clone)]
pub(super) struct TempView {
    pinned: bool,
    sql: String,
    pub(super) schema: Schema,
    database: Option<String>,
    namespace: Option<String>,
}

fn optional_endpoint(error: &IoError) -> bool {
    error.code == ErrorCode::TableNotFound
        || ["405", "501"].iter().any(|status| {
            error
                .to_string()
                .contains(&format!("Iceberg REST returned HTTP {status}"))
        })
}

enum Store {
    Directory(Box<DirectoryCatalog>),
    S3(Box<S3CasCatalogAdapter>),
    Rest(Box<IcebergRestClient>),
}

impl Store {
    fn load(
        &self,
        id: &TableIdentifier,
    ) -> exn::Result<Option<(ViewMetadata, Option<String>)>, IoError> {
        let loaded = match self {
            Self::Directory(c) => c.load_view(id)?,
            Self::S3(c) => c.load_view(&id.namespace, &id.name)?,
            Self::Rest(c) => {
                let c = c.clone();
                let id = id.clone();
                return match goose_io::run_io(async move {
                    c.load_view(&id.namespace.join("\x1f"), &id.name).await
                }) {
                    Ok(v) => Ok(Some((v.metadata, Some(v.metadata_location)))),
                    Err(e) if optional_endpoint(&e) => Ok(None),
                    Err(e) => Err(e),
                };
            }
        };
        Ok(loaded.map(|v| (v.metadata, v.etag)))
    }
    fn publish(
        self,
        id: TableIdentifier,
        req: CreateViewRequest,
        etag: Option<String>,
    ) -> exn::Result<(), IoError> {
        if let Some(tag) = etag {
            let mut r = ReplaceViewRequest::new(
                req.schema,
                req.representations,
                req.default_namespace,
                req.timestamp_ms,
            )
            .with_expected_etag(tag);
            r.default_catalog = req.default_catalog;
            r.properties = Some(req.properties);
            match self {
                Self::Directory(c) => {
                    c.replace_view(&id, r)?;
                }
                Self::S3(c) => {
                    c.replace_view(&id.namespace, &id.name, r)?;
                }
                Self::Rest(c) => {
                    goose_io::run_io(async move {
                        c.replace_view(&id.namespace.join("\x1f"), &id.name, r)
                            .await
                    })?;
                }
            }
        } else {
            match self {
                Self::Directory(c) => {
                    c.create_view(&id, req)?;
                }
                Self::S3(c) => {
                    c.ensure_namespace_path(&id.namespace)?;
                    c.create_view(&id.namespace, &id.name, req)?;
                }
                Self::Rest(c) => {
                    goose_io::run_io(async move {
                        c.create_view(&id.namespace.join("\x1f"), &id.name, req)
                            .await
                    })?;
                }
            }
        }
        Ok(())
    }
    fn remove(self, id: TableIdentifier) -> exn::Result<(), IoError> {
        match self {
            Self::Directory(c) => c.drop_view(&id),
            Self::S3(c) => c.drop_view(&id.namespace, &id.name),
            Self::Rest(c) => {
                goose_io::run_io(
                    async move { c.drop_view(&id.namespace.join("\x1f"), &id.name).await },
                )
            }
        }
    }
}

impl SessionContext {
    pub(in crate::context) fn check_owner(
        &self,
        name: &str,
        owner: Option<&str>,
    ) -> exn::Result<(), IoError> {
        let properties = owner
            .map(|o| (MANAGED_BY.into(), o.to_owned()))
            .into_iter()
            .collect();
        goose_io::iceberg::ownership::check_table_write(name, &properties, &self.write_origin)
    }

    pub(in crate::context) fn catalog_mutation(
        &self,
        name: &str,
        m: &MountSpec,
        ns: Option<&str>,
        leaf: &str,
        drop_table: bool,
        purge: bool,
    ) -> exn::Result<Option<String>, IoError> {
        let id = directory_table_id(ns, leaf);
        let Some(store) = self.view_store(m)? else {
            return Ok(None);
        };
        if store.load(&id)?.is_some() {
            exn::bail!(IoError::invalid_sql(format!(
                "'{name}' is a view, use DROP VIEW"
            )));
        }
        match store {
            Store::Directory(c) => {
                let Some((table, rev)) = c.lookup(&id)? else {
                    return Ok(None);
                };
                let path = &rev.metadata_location;
                self.location_policy().check_read_path(path)?;
                use goose_io::iceberg::IcebergTableMetadata;
                let md = if goose_io::is_remote_uri(path) {
                    let store: Arc<dyn goose_io::ObjectStore> =
                        Arc::new(goose_io::OpenDalObjectStore::from_uri(
                            path,
                            self.mount_credentials(m, &m.source)?,
                        )?);
                    IcebergTableMetadata::load_from_store(&store, path)?
                } else {
                    IcebergTableMetadata::load_from_file(&goose_io::local_path_from_location(
                        path,
                    )?)?
                };
                goose_io::iceberg::ownership::check_table_write(
                    name,
                    &md.properties,
                    &self.write_origin,
                )?;
                if drop_table {
                    if purge {
                        exn::bail!(IoError::invalid_sql(
                            "PURGE is unsupported for directory catalog tables"
                        ));
                    }
                    c.drop_table(&table, &rev, &goose_io::new_run_id())?;
                    return Ok(Some(md.location));
                }
            }
            Store::Rest(c) => {
                let response = match goose_io::run_io(async move {
                    c.load_table(&id.namespace.join("\x1f"), &id.name).await
                }) {
                    Ok(response) => response,
                    Err(e) if e.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(e) => return Err(e),
                };
                self.check_owner(
                    name,
                    response
                        .metadata
                        .as_ref()
                        .and_then(|md| md.pointer("/properties/goose.managed_by"))
                        .and_then(|o| o.as_str()),
                )?;
                if drop_table {
                    exn::bail!(IoError::invalid_sql(
                        "REST catalog does not support DROP TABLE"
                    ));
                }
            }
            Store::S3(_) => {}
        }
        Ok(None)
    }
    fn view_store(&self, m: &MountSpec) -> exn::Result<Option<Store>, IoError> {
        m.check_caller(self.caller.as_ref())?;
        Ok(Some(match m.kind {
            MountKind::IcebergDirectory => Store::Directory(Box::new(DirectoryCatalog::open(
                &m.source,
                self.mount_credentials(m, &m.source)?,
            )?)),
            MountKind::IcebergS3 => Store::S3(Box::new(S3CasCatalogAdapter::open(
                &m.source,
                self.mount_credentials(m, &m.source)?,
            )?)),
            MountKind::IcebergRest => Store::Rest(Box::new(
                m.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?,
            )),
            _ => return Ok(None),
        }))
    }
    pub(in crate::context) fn catalog_views(
        &self,
        db: &str,
        ns: Option<&str>,
    ) -> exn::Result<Vec<(String, String)>, DataFrameError> {
        let mount = self
            .runtime
            .mounts
            .resolve(db)
            .ok_or_else(|| DataFrameError::table_not_found("Database is not attached"))?;
        let mut names = BTreeSet::new();
        if let Some(store) = self.view_store(mount).map_err(DataFrameError::from_io)? {
            let ids = match &store {
                Store::Directory(c) if ns.is_none() => {
                    c.list_all_views().map_err(DataFrameError::from_io)?
                }
                Store::S3(c) if ns.is_none() => {
                    c.list_all_views().map_err(DataFrameError::from_io)?
                }
                _ => {
                    let spaces = if let Some(n) = ns {
                        vec![n.to_owned()]
                    } else {
                        self.catalog_schemas(Some(db))?
                            .into_iter()
                            .map(|(_, n)| n.replace('.', "\x1f"))
                            .collect()
                    };
                    let mut ids = Vec::new();
                    for n in spaces {
                        let parts = directory_table_id(Some(&n), "").namespace;
                        let rows = match &store {
                            Store::Directory(c) => c.list_views(&parts),
                            Store::S3(c) => c.list_views(&parts),
                            Store::Rest(c) => {
                                let c = c.clone();
                                goose_io::run_io(async move { c.list_views(&n).await })
                                    .map(|ids| ids.into_iter().map(|id| id.name).collect())
                            }
                        }
                        .map_err(DataFrameError::from_io)?;
                        ids.extend(rows.into_iter().map(|name| (parts.clone(), name)));
                    }
                    ids
                }
            };
            for (parts, name) in ids {
                let n = parts.join("\x1f");
                if self.visible_table(&format!("{db}.{}.{name}", parts.join("."))) {
                    names.insert((name, n));
                }
            }
        }
        Ok(names.into_iter().collect())
    }
    pub(in crate::context) fn list_sql_views(
        &self,
        db: &str,
        ns: Option<&str>,
    ) -> exn::Result<Vec<(String, String)>, DataFrameError> {
        let mut names = self.catalog_views(db, ns)?;
        if self.runtime.database() == Some(db)
            && ns.is_none_or(|s| Some(s) == self.runtime.namespace())
        {
            for (name, _) in self.views().filter(|(name, _)| self.visible_table(name)) {
                names.push((
                    name.clone(),
                    self.runtime.namespace().unwrap_or_default().into(),
                ));
            }
        }
        names.sort();
        Ok(names)
    }
    fn checked_view_plan(&self, name: &str, sql: &str) -> exn::Result<LogicalPlan, DataFrameError> {
        if sql.trim().is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Missing view query SQL"));
        }
        let sources = StatementSources::for_view(sql, |candidate| {
            self.registered_source(candidate).is_some() || self.view_schema(candidate).is_some()
        })
        .map_err(DataFrameError::from_sql)?;
        for source in sources.sources {
            if match source {
                StatementSource::Local => true,
                StatementSource::Table(parts) => parts.iter().any(|p| p.contains(['/', '\\', ':'])),
                _ => false,
            } {
                exn::bail!(DataFrameError::access_denied(
                    "SQL views must read named relations"
                ));
            }
        }
        let plan = self.bind_view_query(name, sql, &SqlBinder::new(self))?;
        for source in plan.referenced_tables() {
            if self.registered_source(&source).is_none()
                && let Some((m, ns, leaf)) = self.runtime_mount_for_table(&source)
            {
                let qualified = match ns {
                    Some(n) => format!("{}.{n}.{leaf}", m.alias),
                    None => format!("{}.{leaf}", m.alias),
                };
                if !self.visible_table(&qualified) {
                    exn::bail!(DataFrameError::access_denied("View source access denied"));
                }
            }
        }
        Ok(plan)
    }
    pub(in crate::context) fn catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<LogicalPlan>, DataFrameError> {
        let Some((m, ns, leaf)) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        let namespace = directory_table_id(ns, leaf).namespace.join("\x1f");
        let key = format!("{}.{namespace}.{leaf}", m.alias);
        let child = self.view_scope(&key, Some(m.alias.clone()), Some(namespace), true)?;
        let plan = child.checked_view_plan(name, sql)?;
        Ok(Some(child.qualify_view_scans(plan)))
    }
    fn view_scope(
        &self,
        key: &str,
        db: Option<String>,
        ns: Option<String>,
        catalog: bool,
    ) -> exn::Result<Self, DataFrameError> {
        let mut child = self.fork();
        let rt = Arc::make_mut(&mut child.runtime);
        rt.bound_dependencies = Default::default();
        if !rt.expanding.insert(key.to_string()) || rt.expanding.len() > 64 {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "View dependency cycle or excessive nesting at '{key}'"
            )));
        }
        rt.database = db;
        rt.namespace = ns;
        if catalog {
            // A persisted definition never inherits session or workspace relations.
            rt.temp_views.clear();
            rt.bound = None;
            child.catalog.clear();
            child.sink_targets.clear();
            child.inherited_tables.clear();
        }
        Ok(child)
    }
    pub(in crate::context) fn dynamic_view(
        &self,
        name: &str,
    ) -> exn::Result<Option<LogicalPlan>, DataFrameError> {
        if self.runtime.expanding.is_empty() {
            return self.bind_dynamic_view(name);
        }
        // Schema lookup and scan replacement must agree on the same definition.
        if let Some(plan) = self.runtime.bound_dependencies.lock().get(name) {
            return Ok(plan.clone());
        }
        let plan = self.bind_dynamic_view(name)?;
        self.runtime
            .bound_dependencies
            .lock()
            .insert(name.to_string(), plan.clone());
        Ok(plan)
    }

    fn bind_dynamic_view(&self, name: &str) -> exn::Result<Option<LogicalPlan>, DataFrameError> {
        if self.registered_source(name).is_some()
            || crate::context::is_information_schema_table(name)
        {
            return Ok(None);
        }
        let (child, sql, metadata) = if let Some(view) = self.runtime.temp_views.get(name) {
            (
                self.view_scope(name, view.database.clone(), view.namespace.clone(), false)?,
                view.sql.clone(),
                None,
            )
        } else {
            let Some((m, ns, leaf)) = self.runtime_mount_for_table(name) else {
                return Ok(None);
            };
            if self
                .resolve_adhoc_uri_source_checked(name)
                .map_err(DataFrameError::from_io)?
                .is_some()
            {
                return Ok(None);
            }
            let Some(store) = self.view_store(m).map_err(DataFrameError::from_io)? else {
                return Ok(None);
            };
            let id = directory_table_id(ns, leaf);
            let Some((md, _)) = store.load(&id).map_err(DataFrameError::from_io)? else {
                return Ok(None);
            };
            if !self.visible_table(name) {
                exn::bail!(DataFrameError::access_denied("View access denied"));
            }
            let ver = md
                .current_version()
                .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
            let sql = match (md.sql_for_dialect("goose"), ver.representations.as_slice()) {
                (Some(sql), _) => sql,
                (None, [ViewRepresentation::Sql { sql, .. }]) => sql,
                _ => exn::bail!(DataFrameError::invalid_sql(format!(
                    "Ambiguous view dialects: {:?}",
                    ver.representations
                        .iter()
                        .map(|ViewRepresentation::Sql { dialect, .. }| dialect)
                        .collect::<Vec<_>>()
                ))),
            };
            let key = format!("{}.{}.{leaf}", m.alias, id.namespace.join("\x1f"));
            let child = self.view_scope(
                &key,
                Some(
                    ver.default_catalog
                        .clone()
                        .unwrap_or_else(|| m.alias.clone()),
                ),
                Some(ver.default_namespace.join("\x1f")),
                true,
            )?;
            (child, sql.to_owned(), Some(md))
        };
        let mut plan = child.checked_view_plan(name, &sql)?;
        if metadata.is_none() {
            child.expand_workspace_views(&mut plan, &SqlBinder::new(&child))?;
        }
        child.expand_dynamic_views(&mut plan)?;
        let plan = child.qualify_view_scans(plan);
        let schema = plan.schema();
        // A stored schema supplies names only. The current plan owns types and nullability.
        let (aliases, pinned): (Vec<_>, bool) = if let Some(md) = metadata {
            let expected = md
                .current_schema()
                .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
            (
                expected.fields.iter().map(|f| f.name.clone()).collect(),
                md.properties
                    .get(PINNED_COLUMNS)
                    .is_some_and(|v| v == "pinned"),
            )
        } else {
            let view = &self.runtime.temp_views[name];
            (
                view.schema
                    .fields()
                    .iter()
                    .map(|f| f.name.clone())
                    .collect(),
                view.pinned,
            )
        };
        if aliases.len() != schema.len() {
            if pinned {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "View '{name}' column list no longer matches the query; re-create the view"
                )));
            }
            return Ok(Some(plan));
        }
        let mut fields = schema.fields().to_vec();
        for (f, n) in fields.iter_mut().zip(aliases) {
            f.name = n;
        }
        Ok(Some(LogicalPlan::Project {
            exprs: schema.fields().iter().map(goose_ir::col_ref).collect(),
            schema: Schema::new(fields),
            input: Box::new(plan),
        }))
    }
    fn qualify_view_scans(&self, plan: LogicalPlan) -> LogicalPlan {
        transform_plan_up_infallible(plan, &mut |mut node| {
            if let LogicalPlan::TableScan(scan) = &mut node
                && self.registered_source(&scan.table_name).is_none()
                && let Some((m, ns, leaf)) = self.runtime_mount_for_table(&scan.table_name)
            {
                if !matches!(
                    m.kind,
                    MountKind::IcebergS3 | MountKind::IcebergDirectory | MountKind::IcebergRest
                ) {
                    return Transformed::no(node);
                }
                scan.table_name = match ns {
                    Some(n) => format!("{}.{n}.{leaf}", m.alias),
                    None => format!("{}.{leaf}", m.alias),
                };
                return Transformed::yes(node);
            }
            transform_plan_exprs_infallible(node, &mut |expr| {
                transform_expr_up_infallible(expr, &mut |mut e| match &mut e {
                    Expr::ScalarSubquery(q)
                    | Expr::InSubquery { subquery: q, .. }
                    | Expr::Exists { subquery: q, .. } => {
                        **q = self.qualify_view_scans(q.take());
                        Transformed::yes(e)
                    }
                    _ => Transformed::no(e),
                })
            })
        })
        .data
    }
    pub(in crate::context) fn expand_dynamic_views(
        &self,
        plan: &mut LogicalPlan,
    ) -> exn::Result<(), DataFrameError> {
        let mut defs = Vec::new();
        let mut names = BTreeMap::new();
        for name in plan.referenced_tables() {
            if let Some(inner) = self.dynamic_view(&name)? {
                // Nested views must not overwrite the outer definition during optimization.
                static NEXT_VIEW: std::sync::atomic::AtomicU64 =
                    std::sync::atomic::AtomicU64::new(1u64 << 62);
                let id = NEXT_VIEW.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                names.insert(name, (id, inner.schema()));
                defs.push(goose_ir::CteDef {
                    id,
                    plan: inner,
                    materialized: false,
                });
            }
        }
        if !defs.is_empty() {
            fn validate(
                plan: &LogicalPlan,
                names: &BTreeMap<String, (u64, Schema)>,
            ) -> exn::Result<(), DataFrameError> {
                plan.try_visit(&mut |node| {
                    if let LogicalPlan::TableScan(scan) = node
                        && let Some((_, schema)) = names.get(&scan.table_name)
                        && !crate::context::same_columns(&scan.schema, schema)
                    {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "View '{}' changed during binding; retry the query",
                            scan.table_name
                        )));
                    }
                    let mut result = Ok(());
                    node.any_direct_expr(&mut |expr| {
                        if let Expr::ScalarSubquery(q)
                        | Expr::InSubquery { subquery: q, .. }
                        | Expr::Exists { subquery: q, .. } = expr
                        {
                            result = validate(q, names);
                        }
                        result.is_err()
                    });
                    result
                })
            }
            validate(plan, &names)?;
            *plan = LogicalPlan::WithCtes {
                ctes: defs,
                body: Box::new(workspace::views::replace_scans(plan.take(), &names)),
            };
        }
        Ok(())
    }
    pub(in crate::context) fn execute_view(
        &mut self,
        statement: SqlStatement,
    ) -> exn::Result<String, DataFrameError> {
        let mut properties = std::collections::BTreeMap::new();
        let (name, temp, conditional, replace, create) = match statement {
            SqlStatement::CreateView {
                view,
                query_sql,
                properties: options,
                ..
            } => {
                let name = view
                    .name
                    .0
                    .iter()
                    .map(|id| {
                        if id.quote_style.is_none() {
                            id.value.to_ascii_lowercase()
                        } else {
                            id.value.clone()
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(".");
                let cols = view.columns.map(|cols| {
                    cols.into_iter()
                        .map(|id| {
                            if id.quote_style.is_none() {
                                id.value.to_ascii_lowercase()
                            } else {
                                id.value
                            }
                        })
                        .collect::<Vec<_>>()
                });
                (
                    name,
                    view.temporary,
                    view.if_not_exists,
                    view.or_replace,
                    Some((query_sql, cols, options)),
                )
            }
            SqlStatement::DropView {
                name,
                temporary,
                if_exists,
            } => (name, temporary, if_exists, false, None),
            _ => unreachable!(),
        };
        let exists = || DataFrameError::invalid_sql(format!("Relation '{name}' already exists"));
        let missing = || DataFrameError::table_not_found(format!("View '{name}' does not exist"));
        let unchanged = format!("Skipped view '{name}'");
        let dropped = format!("Dropped view '{name}'");
        let created = format!("Created view '{name}'");
        let mut target = None;
        let mut expected = None;
        let mut key = name.clone();
        let temp = temp
            || (create.is_none()
                && !name.contains('.')
                && self.runtime.temp_views.contains_key(&name));
        let mut db = self.runtime.database.clone();
        let mut ns = self.runtime.namespace.clone();
        if temp {
            if name.contains('.') {
                exn::bail!(DataFrameError::invalid_sql(
                    "TEMP VIEW requires an unqualified name"
                ));
            }
            if create.is_some() && self.registered_source(&name).is_some() {
                exn::bail!(exists());
            }
            if create.is_none() {
                if Arc::make_mut(&mut self.runtime)
                    .temp_views
                    .remove(&name)
                    .is_some()
                {
                    return Ok(dropped);
                }
                if conditional {
                    return Ok(unchanged);
                }
                exn::bail!(missing());
            }
            if self.runtime.temp_views.contains_key(&name) {
                if conditional {
                    return Ok(unchanged);
                }
                if !replace {
                    exn::bail!(exists());
                }
            }
        } else {
            let no_catalog = || {
                DataFrameError::invalid_sql(format!(
                    "VIEW '{name}' needs a writable catalog mount; mount a catalog or use CREATE TEMP VIEW"
                ))
            };
            let Some((m, namespace, leaf)) = self.runtime.name_parts(&name) else {
                if create.is_none() && conditional {
                    return Ok(unchanged);
                }
                exn::bail!(no_catalog());
            };
            if m.read_only {
                exn::bail!(DataFrameError::access_denied(
                    "Cannot modify a read-only catalog"
                ));
            }
            let store = self
                .view_store(m)
                .map_err(DataFrameError::from_io)?
                .ok_or_else(no_catalog)?;
            let id = directory_table_id(namespace, leaf);
            if create.is_some()
                && self
                    .mounted_table(&name)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
            {
                exn::bail!(exists());
            }
            let current = store.load(&id).map_err(DataFrameError::from_io)?;
            if let Some((md, _)) = &current
                && (create.is_none() || replace)
            {
                self.check_owner(&name, md.properties.get(MANAGED_BY).map(String::as_str))
                    .map_err(DataFrameError::from_io)?;
            }
            if create.is_none() {
                if current.is_some() {
                    store.remove(id).map_err(DataFrameError::from_io)?;
                    return Ok(dropped);
                }
                if self
                    .mounted_table(&name)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "'{name}' is a table, use DROP TABLE"
                    )));
                }
                if conditional {
                    return Ok(unchanged);
                }
                exn::bail!(missing());
            }
            if let Some((md, tag)) = current {
                properties = md.properties;
                if conditional {
                    return Ok(unchanged);
                }
                if !replace {
                    exn::bail!(exists());
                }
                expected =
                    Some(tag.ok_or_else(|| DataFrameError::invalid_sql("Missing view version"))?);
            }
            db = Some(m.alias.clone());
            ns = Some(id.namespace.join("\x1f"));
            key = format!("{}.{}.{leaf}", m.alias, id.namespace.join("\x1f"));
            target = Some((store, id, m.alias.clone()));
        }
        let Some((sql, cols, options)) = create else {
            exn::bail!(missing())
        };
        let pinned = cols.is_some();
        properties.extend(options);
        // Recompute the marker from the replacement definition, even for an inherited key.
        properties.remove(PINNED_COLUMNS);
        if pinned {
            properties.insert(PINNED_COLUMNS.into(), "pinned".into());
        }
        if !temp && let goose_ir::WriteOriginWire::Managed(owner) = &self.write_origin {
            let stored = properties
                .entry(MANAGED_BY.into())
                .or_insert_with(|| owner.clone());
            if stored != owner {
                exn::bail!(DataFrameError::access_denied(
                    "View owner does not match write origin"
                ));
            }
        }
        let child = self.view_scope(&key, db.clone(), ns.clone(), !temp)?;
        let mut plan = child.checked_view_plan(&name, &sql)?;
        child.expand_dynamic_views(&mut plan)?;
        let plan = child.qualify_view_scans(plan);
        for source in plan.referenced_tables() {
            if !child.visible_table(&source) {
                exn::bail!(DataFrameError::access_denied("View source access denied"));
            }
        }
        let mut fields = plan.schema().fields().to_vec();
        if let Some(cols) = cols {
            if cols.len() != fields.len() {
                exn::bail!(DataFrameError::invalid_sql("View column count mismatch"));
            }
            for (field, col) in fields.iter_mut().zip(cols) {
                field.name = col;
            }
        }
        let mut seen = BTreeSet::new();
        if fields.iter().any(|f| !seen.insert(f.name.clone())) {
            exn::bail!(DataFrameError::invalid_sql("Duplicate view column"));
        }
        let schema = Schema::new(fields);
        if let Some((store, id, alias)) = target {
            let schema = goose_io::iceberg::writer::ir_schema_to_iceberg_spec_schema(&schema)
                .map_err(DataFrameError::from_io)?;
            let now = goose_ir::GlobalContext::current()
                .now_system_time()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64;
            let req = CreateViewRequest::new(
                schema,
                vec![ViewRepresentation::goose_sql(sql)],
                id.namespace.clone(),
                now,
            )
            .with_default_catalog(alias)
            .with_properties(properties);
            store
                .publish(id, req, expected)
                .map_err(DataFrameError::from_io)?;
        } else {
            Arc::make_mut(&mut self.runtime).temp_views.insert(
                name.clone(),
                TempView {
                    pinned,
                    sql,
                    schema: schema.with_qualifier(&name),
                    database: db,
                    namespace: ns,
                },
            );
        }
        Ok(created)
    }
}
