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

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Transformed;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_plan_exprs_infallible;
use goose_ir::transform_plan_up_infallible;
use goose_lakehouse::iceberg::CreateViewRequest;
use goose_lakehouse::iceberg::ReplaceViewRequest;
use goose_lakehouse::iceberg::ViewMetadata;
use goose_lakehouse::iceberg::ViewRepresentation;
use goose_lakehouse::iceberg::rest_client::IcebergRestClient;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_sql::StatementSource;
use goose_sql::StatementSources;

use crate::context::runtime::*;

const PINNED_COLUMNS: &str = "goose.view.columns";
pub(crate) const MANAGED_BY: &str = "goose.managed_by";

#[derive(Clone)]
pub(crate) struct TempView {
    pinned: bool,
    sql: String,
    pub(crate) schema: Schema,
    database: Option<String>,
    namespace: Option<String>,
}

/// Whether the catalog has no such endpoint, or no such object.
pub(crate) fn optional_endpoint(error: &IoError) -> bool {
    error.code == ErrorCode::TableNotFound
        || ["405", "501"].iter().any(|status| {
            error
                .to_string()
                .contains(&format!("Iceberg REST returned HTTP {status}"))
        })
}

#[derive(Clone)]
pub(crate) enum Store {
    Cas(Box<S3CasCatalogAdapter>),
    Rest(Box<IcebergRestClient>),
}

impl Store {
    pub(crate) fn load(
        &self,
        host: &Arc<goose_ir::GlobalContext>,
        id: &TableIdentifier,
    ) -> exn::Result<Option<(ViewMetadata, Option<String>)>, IoError> {
        let loaded = match self {
            Self::Cas(c) => c.load_view(&id.namespace, &id.name)?,
            // This catalog has no views and no endpoint to look them up.
            Self::Rest(c) if c.is_s3_tables() => return Ok(None),
            Self::Rest(c) => {
                let c = c.clone();
                let id = id.clone();
                return match goose_io::run_io_on(host, async move {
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
        host: &Arc<goose_ir::GlobalContext>,
        id: TableIdentifier,
        req: CreateViewRequest,
        etag: Option<String>,
        origin: &goose_ir::WriteOriginWire,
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
                Self::Cas(c) => {
                    c.replace_view_with_origin(&id.namespace, &id.name, r, origin)?;
                }
                Self::Rest(c) => {
                    goose_io::run_io_on(host, async move {
                        c.replace_view(&id.namespace.join("\x1f"), &id.name, r)
                            .await
                    })?;
                }
            }
        } else {
            match self {
                Self::Cas(c) => {
                    c.ensure_namespace_path(&id.namespace)?;
                    c.create_view_with_origin(&id.namespace, &id.name, req, origin)?;
                }
                Self::Rest(c) => {
                    goose_io::run_io_on(host, async move {
                        c.create_view(&id.namespace.join("\x1f"), &id.name, req)
                            .await
                    })?;
                }
            }
        }
        Ok(())
    }
    pub(crate) fn remove(
        self,
        host: &Arc<goose_ir::GlobalContext>,
        id: TableIdentifier,
        etag: Option<String>,
        origin: &goose_ir::WriteOriginWire,
    ) -> exn::Result<(), IoError> {
        match self {
            Self::Cas(c) => c.drop_view_if_match_with_origin(
                &id.namespace,
                &id.name,
                etag.as_deref()
                    .ok_or_else(|| IoError::cas_conflict("Missing view revision"))?,
                origin,
            ),
            Self::Rest(c) => goose_io::run_io_on(host, async move {
                c.drop_view(&id.namespace.join("\x1f"), &id.name).await
            }),
        }
    }
}

struct ViewDefinition {
    key: String,
    sql: String,
    database: Option<String>,
    namespace: Option<String>,
    temporary: bool,
    columns: Option<(Vec<String>, bool)>,
}

#[derive(Default)]
pub(crate) struct ViewWalk {
    active: HashSet<String>,
    failed: HashMap<String, DataFrameError>,
}

struct ViewFrame {
    view: ViewDefinition,
    pending: Vec<String>,
    dependencies: Vec<(String, String)>,
}

pub(crate) struct CatalogViewProperties {
    pub(crate) schema_name: String,
    pub(crate) view_name: String,
    pub(crate) properties: BTreeMap<String, String>,
}

impl SessionContext {
    pub(crate) fn check_owner(&self, name: &str, owner: Option<&str>) -> exn::Result<(), IoError> {
        let properties = owner
            .map(|o| (MANAGED_BY.into(), o.to_owned()))
            .into_iter()
            .collect();
        goose_lakehouse::governance::check_managed_write(name, &properties, &self.write_origin)
    }

    /// Checks that a catalog table is not a view and may be changed by this session. With
    /// `drop_table`, whose value requests a purge, also drops a REST table and returns its
    /// location.
    pub(crate) fn catalog_mutation(
        &self,
        name: &str,
        mounted: &MountedRelation<'_>,
        drop_table: Option<bool>,
    ) -> exn::Result<Option<String>, IoError> {
        let m = mounted.mount;
        let Some(store) = self.view_store(m)? else {
            return Ok(None);
        };
        let ids = mounted.read_table_ids();
        for id in &ids {
            if store.load(self.global_context(), id)?.is_some() {
                exn::bail!(IoError::invalid_sql(format!(
                    "'{name}' is a view, use DROP VIEW"
                )));
            }
        }
        match store {
            Store::Rest(client) => {
                for id in ids {
                    let rest = RestTable::new((*client).clone(), id.namespace, id.name);
                    let Some(loaded) = rest.load()? else {
                        continue;
                    };
                    let owner = loaded.metadata.properties.get(MANAGED_BY);
                    self.check_owner(name, owner.map(String::as_str))?;
                    if let Some(purge) = drop_table
                        && rest.drop_table(purge)?
                    {
                        return Ok(Some(loaded.metadata.location));
                    }
                    return Ok(None);
                }
            }
            Store::Cas(_) => {}
        }
        Ok(None)
    }
    pub(crate) fn view_store(&self, m: &MountSpec) -> exn::Result<Option<Store>, IoError> {
        m.check_caller(self.caller.as_ref())?;
        Ok(Some(match m.kind {
            MountKind::Iceberg => Store::Cas(Box::new(S3CasCatalogAdapter::open_for_global(
                self.global_context(),
                &m.source,
                self.mount_credentials(m, &m.source)?,
            )?)),
            MountKind::IcebergRest => Store::Rest(Box::new(
                m.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?,
            )),
            _ => return Ok(None),
        }))
    }
    pub(crate) fn catalog_views(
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
            if ns.is_some_and(|n| n.split('\x1f').any(str::is_empty)) {
                return Ok(Vec::new());
            }
            if matches!(&store, Store::Rest(c) if c.is_s3_tables()) {
                return Ok(Vec::new());
            }
            let ids = match &store {
                Store::Cas(c) if ns.is_none() => {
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
                        let ns_parts = [n.clone()];
                        let parts = directory_table_id(Some(&ns_parts), "").namespace;
                        let rows = match &store {
                            Store::Cas(c) => c.list_views(&parts),
                            Store::Rest(c) => {
                                let c = c.clone();
                                match goose_io::run_io_on(self.global_context(), async move {
                                    c.list_views(&n).await
                                }) {
                                    Ok(ids) => Ok(ids.into_iter().map(|id| id.name).collect()),
                                    Err(e) if optional_endpoint(&e) => Ok(Vec::new()),
                                    Err(e) => Err(e),
                                }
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
                let qualified = format!("{db}.{}.{name}", parts.join("."));
                if self.visible_in_mount(mount, &qualified) {
                    names.insert((name, n));
                }
            }
        }
        Ok(names.into_iter().collect())
    }
    pub(crate) fn catalog_view_properties(
        &self,
        db: &str,
    ) -> exn::Result<Vec<CatalogViewProperties>, DataFrameError> {
        let mount = self
            .runtime
            .mounts
            .resolve(db)
            .ok_or_else(|| DataFrameError::table_not_found("Database is not attached"))?;
        let entries = self.catalog_views(db, None)?;
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let Some(store) = self.view_store(mount).map_err(DataFrameError::from_io)? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for (name, ns) in entries {
            if ns.is_empty() {
                continue;
            }
            let ns_parts = [ns.clone()];
            let id = directory_table_id(Some(&ns_parts), &name);
            let Ok(Some((md, _))) = store.load(self.global_context(), &id) else {
                continue;
            };
            if !md.properties.is_empty() {
                out.push(CatalogViewProperties {
                    schema_name: ns.replace('\x1f', "."),
                    view_name: name,
                    properties: md.properties,
                });
            }
        }
        Ok(out)
    }
    fn view_sources(&self, sql: &str, temporary: bool) -> exn::Result<Vec<String>, DataFrameError> {
        if sql.trim().is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Missing view query SQL"));
        }
        let sources = StatementSources::for_view(sql, |candidate| {
            self.registered_source(candidate).is_some() || self.view_schema(candidate).is_some()
        })
        .map_err(DataFrameError::from_sql)?;
        let allow_local = temporary && self.temp_view_allows_local_sources();
        if !allow_local {
            for source in &sources.sources {
                if match source {
                    StatementSource::Local => true,
                    StatementSource::Table(parts) => {
                        parts.iter().any(|p| p.contains(['/', '\\', ':']))
                    }
                    _ => false,
                } {
                    let message = if temporary {
                        "CREATE TEMP VIEW cannot access local paths or table functions when local access is restricted"
                    } else {
                        "SQL views must read named relations"
                    };
                    exn::bail!(DataFrameError::access_denied(message));
                }
            }
        }
        Ok(sources
            .sources
            .into_iter()
            .filter_map(|source| match source {
                StatementSource::Table(parts) => Some(parts.join(".")),
                _ => None,
            })
            .flat_map(|name| {
                if self.workspace_view_schema(&name).is_some() {
                    self.relation_sources(&name)
                } else {
                    vec![name]
                }
            })
            .collect())
    }

    pub(crate) fn catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<LogicalPlan>, DataFrameError> {
        let Some(mounted) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        let namespace = mounted.table_id().namespace.join("\x1f");
        let key = format!("{}.{namespace}.{}", mounted.mount.alias, mounted.table);
        self.bind_definition(ViewDefinition {
            key,
            sql: sql.to_owned(),
            database: Some(mounted.mount.alias.clone()),
            namespace: Some(namespace),
            temporary: false,
            columns: None,
        })
        .map(Some)
    }

    fn bind_definition(&self, view: ViewDefinition) -> exn::Result<LogicalPlan, DataFrameError> {
        let binder = SqlBinder::new(self);
        self.bind_view_graph(view, &binder, &mut ViewWalk::default())?;
        let mut ctes = binder.take_view_definitions();
        let plan = ctes.pop().expect("root bound last").plan;
        Ok(if ctes.is_empty() {
            plan
        } else {
            LogicalPlan::WithCtes {
                ctes,
                body: Box::new(plan),
            }
        })
    }

    pub(crate) fn dynamic_view(
        &self,
        name: &str,
    ) -> exn::Result<Option<LogicalPlan>, DataFrameError> {
        let Some((_, Some(view))) = self.lookup_view(name, &SqlBinder::new(self))? else {
            return Ok(None);
        };
        self.bind_definition(view).map(Some)
    }

    pub(crate) fn dynamic_view_schema(
        &self,
        name: &str,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<Option<Schema>, DataFrameError> {
        if let Some(schemas) = &self.runtime.bound_dependencies {
            return Ok(schemas.get(name).map(|(_, schema)| schema.clone()));
        }
        Ok(self.resolve_view(name, binder)?.map(|(_, schema)| schema))
    }

    fn resolve_view(
        &self,
        name: &str,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<Option<(u64, Schema)>, DataFrameError> {
        let Some((key, view)) = self.lookup_view(name, binder)? else {
            return Ok(None);
        };
        if let Some(view) = view {
            self.bind_view_graph(view, binder, &mut ViewWalk::default())?;
        }
        Ok(binder.bound_view(&key).map(|(id, schema, _)| (id, schema)))
    }

    // A hit returns the canonical identity without loading the definition again.
    fn lookup_view(
        &self,
        name: &str,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<Option<(String, Option<ViewDefinition>)>, DataFrameError> {
        if self.registered_source(name).is_some() || crate::context::is_builtin_metadata_table(name)
        {
            return Ok(None);
        }
        let temp_key = if self.runtime.temp_views.contains_key(name) {
            Some(name)
        } else {
            self.memory_relation_leaf(name)
                .filter(|leaf| self.runtime.temp_views.contains_key(*leaf))
        };
        if let Some(key) = temp_key
            && let Some(view) = self.runtime.temp_views.get(key)
        {
            let definition = (!binder.has_bound_view(key)).then(|| ViewDefinition {
                key: key.to_owned(),
                sql: view.sql.clone(),
                database: view.database.clone(),
                namespace: view.namespace.clone(),
                temporary: true,
                columns: Some((
                    view.schema
                        .fields()
                        .iter()
                        .map(|f| f.name.clone())
                        .collect(),
                    view.pinned,
                )),
            });
            return Ok(Some((key.to_owned(), definition)));
        }
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        self.lookup_catalog_view(&mounted, name, binder, false)
    }

    pub(crate) fn catalog_view_schema(
        &self,
        m: &MountSpec,
        ns: &str,
        leaf: &str,
        name: &str,
        binder: &SqlBinder<'_>,
        walk: &mut ViewWalk,
    ) -> exn::Result<Option<Schema>, DataFrameError> {
        let mounted = MountedRelation {
            mount: m,
            namespace: Some(ns.split('\x1f').map(str::to_owned).collect()),
            table: leaf.to_owned(),
        };
        let Some((key, view)) = self.lookup_catalog_view(&mounted, name, binder, true)? else {
            return Ok(None);
        };
        if let Some(view) = view {
            self.bind_view_graph(view, binder, walk)
                .inspect_err(|error| {
                    // Every unfinished ancestor depends on the failed definition.
                    for key in walk.active.drain() {
                        walk.failed.insert(key, (**error).clone());
                    }
                })?;
        }
        Ok(binder.bound_view(&key).map(|(_, schema, _)| schema))
    }

    fn load_catalog_view_metadata(
        &self,
        m: &MountSpec,
        id: &TableIdentifier,
    ) -> exn::Result<Option<ViewMetadata>, IoError> {
        let Some(store) = self.view_store(m)? else {
            return Ok(None);
        };
        Ok(store.load(self.global_context(), id)?.map(|(md, _)| md))
    }

    pub(crate) fn catalog_view_exists(&self, name: &str) -> exn::Result<bool, IoError> {
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(false);
        };
        let m = mounted.mount;
        if !matches!(m.kind, MountKind::Iceberg | MountKind::IcebergRest) {
            return Ok(false);
        }
        let mut found_id = None;
        for id in mounted.read_table_ids() {
            if self.load_catalog_view_metadata(m, &id)?.is_some() {
                found_id = Some(id);
                break;
            }
        }
        let Some(id) = found_id else {
            return Ok(false);
        };
        let qualified = format!("{}.{}.{}", m.alias, id.namespace.join("."), id.name);
        if !self.visible_table(name) || !self.visible_in_mount(m, &qualified) {
            exn::bail!(IoError::access_denied("View access denied"));
        }
        Ok(true)
    }

    fn lookup_catalog_view(
        &self,
        mounted: &MountedRelation<'_>,
        display_name: &str,
        binder: &SqlBinder<'_>,
        listed: bool,
    ) -> exn::Result<Option<(String, Option<ViewDefinition>)>, DataFrameError> {
        let m = mounted.mount;
        if !matches!(m.kind, MountKind::Iceberg | MountKind::IcebergRest) {
            return Ok(None);
        }
        let ids = mounted.read_table_ids();
        let primary_key = format!(
            "{}.{}.{}",
            m.alias,
            ids[0].namespace.join("\x1f"),
            ids[0].name
        );
        let cached_key = ids
            .iter()
            .map(|id| format!("{}.{}.{}", m.alias, id.namespace.join("\x1f"), id.name))
            .find(|k| binder.has_bound_view(k));
        if !listed
            && cached_key.is_none()
            && self
                .resolve_adhoc_uri_source_checked(display_name)
                .map_err(DataFrameError::from_io)?
                .is_some()
        {
            return Ok(None);
        }
        if let Some(key) = cached_key {
            let qualified = format!("{}.{}.{}", m.alias, mounted.display_schema(), mounted.table);
            if !self.visible_table(display_name) || !self.visible_in_mount(m, &qualified) {
                exn::bail!(DataFrameError::access_denied("View access denied"));
            }
            return Ok(Some((key, None)));
        }
        let mut loaded = None;
        for id in ids {
            if let Some(md) = self
                .load_catalog_view_metadata(m, &id)
                .map_err(DataFrameError::from_io)?
            {
                loaded = Some((id, md));
                break;
            }
        }
        let Some((id, md)) = loaded else {
            let qualified = format!("{}.{}.{}", m.alias, mounted.display_schema(), mounted.table);
            if !self.visible_table(display_name) || !self.visible_in_mount(m, &qualified) {
                exn::bail!(DataFrameError::access_denied("View access denied"));
            }
            let _ = primary_key;
            return Ok(None);
        };
        let key = format!("{}.{}.{}", m.alias, id.namespace.join("\x1f"), id.name);
        let qualified = format!("{}.{}.{}", m.alias, id.namespace.join("."), id.name);
        if !self.visible_table(display_name) || !self.visible_in_mount(m, &qualified) {
            exn::bail!(DataFrameError::access_denied("View access denied"));
        }
        let ver = md
            .current_version()
            .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
        let sql = match (md.sql_for_dialect("goose"), ver.representations.as_slice()) {
            (Some(sql), _) => sql.to_owned(),
            (None, [ViewRepresentation::Sql { sql, .. }]) => sql.clone(),
            _ => exn::bail!(DataFrameError::invalid_sql(format!(
                "Ambiguous view dialects: {:?}",
                ver.representations
                    .iter()
                    .map(|ViewRepresentation::Sql { dialect, .. }| dialect)
                    .collect::<Vec<_>>()
            ))),
        };
        let default_catalog = ver
            .default_catalog
            .as_deref()
            .filter(|cat| self.runtime.mounts.resolve(cat).is_some())
            .unwrap_or(&m.alias)
            .to_owned();
        let schema = md
            .current_schema()
            .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
        let aliases = schema.fields.iter().map(|f| f.name.clone()).collect();
        let pinned = md
            .properties
            .get(PINNED_COLUMNS)
            .is_some_and(|v| v == "pinned");
        Ok(Some((
            key.clone(),
            Some(ViewDefinition {
                key,
                sql,
                database: Some(default_catalog),
                namespace: Some(ver.default_namespace.join("\x1f")),
                temporary: false,
                columns: Some((aliases, pinned)),
            }),
        )))
    }

    /// Only the worklist grows with nesting. Reuse one isolated scope of each
    /// kind, and give the SQL binder only the schemas of completed children.
    fn bind_view_graph(
        &self,
        root: ViewDefinition,
        binder: &SqlBinder<'_>,
        walk: &mut ViewWalk,
    ) -> exn::Result<(), DataFrameError> {
        const MAX_DEPTH: usize = 64;
        let invalid = |key: &str| {
            DataFrameError::invalid_sql(format!(
                "View dependency cycle or excessive nesting at '{key}'"
            ))
        };
        let mut scopes = [None, None];
        let mut stack: Vec<ViewFrame> = Vec::new();
        let mut next = Some(root);
        loop {
            let view = next
                .as_ref()
                .or_else(|| stack.last().map(|frame| &frame.view));
            let Some(view) = view else { break };
            let child = scopes[usize::from(view.temporary)].get_or_insert_with(|| {
                let mut child = self.fork();
                let rt = Arc::make_mut(&mut child.runtime);
                rt.set_current_user(Some(binder.current_user().to_owned()));
                if !view.temporary {
                    // Persisted definitions never inherit session or workspace relations.
                    rt.temp_views.clear();
                    rt.bound = None;
                    child.catalog.clear();
                    child.sink_targets.clear();
                    child.inherited_tables.clear();
                }
                child
            });
            child.clear_adhoc_sources();
            let rt = Arc::make_mut(&mut child.runtime);
            rt.database.clone_from(&view.database);
            rt.namespace.clone_from(&view.namespace);
            if let Some(view) = next.take() {
                if let Some(error) = walk.failed.get(&view.key) {
                    return Err(error.clone().into());
                }
                if !walk.active.insert(view.key.clone()) {
                    exn::bail!(invalid(&view.key));
                }
                let pending = child.view_sources(&view.sql, view.temporary)?;
                stack.push(ViewFrame {
                    view,
                    pending,
                    dependencies: Vec::new(),
                });
            }
            let frame = stack.last_mut().expect("active view");
            if let Some(name) = frame.pending.pop() {
                if let Some((key, definition)) = child.lookup_view(&name, binder)? {
                    frame.dependencies.push((name, key));
                    next = definition;
                }
                continue;
            }
            let ViewFrame {
                view, dependencies, ..
            } = stack.pop().expect("completed view");
            let mut depth = 1;
            let mut names = BTreeMap::new();
            for (name, key) in dependencies {
                let (id, schema, height) = binder.bound_view(&key).expect("bound dependency");
                depth = depth.max(height + 1);
                names.insert(name, (id, schema));
            }
            if depth > MAX_DEPTH {
                exn::bail!(invalid(&view.key));
            }
            Arc::make_mut(&mut child.runtime).bound_dependencies = Some(names);
            let mut plan = child.bind_view_query(&view.key, &view.sql, binder)?;
            if view.temporary {
                child.expand_workspace_views(&mut plan, binder)?;
            }
            let names = child
                .runtime
                .bound_dependencies
                .as_ref()
                .expect("view scope");
            let plan = workspace::views::replace_scans(plan, names);
            let plan = child.qualify_view_scans(plan);
            for source in plan.referenced_tables() {
                if !child.visible_table(&source) {
                    exn::bail!(DataFrameError::access_denied("View source access denied"));
                }
            }
            if view.temporary {
                let child_adhoc = child.adhoc_sources.read();
                if !child_adhoc.is_empty() {
                    let mut parent_adhoc = self.adhoc_sources.write();
                    for (k, v) in child_adhoc.iter() {
                        crate::context::scan_uri::cache_adhoc_source(
                            &mut parent_adhoc,
                            k,
                            Arc::clone(v),
                        );
                    }
                }
            }
            let plan = if let Some((aliases, pinned)) = view.columns {
                Self::view_columns(&view.key, plan, aliases, pinned)?
            } else {
                plan
            };
            let id = (1u64 << 62) | goose_ir::GlobalContext::next_opaque_id();
            walk.active.remove(&view.key);
            binder.record_view(
                view.key,
                depth,
                goose_ir::CteDef {
                    id,
                    plan,
                    materialized: false,
                },
            );
        }
        Ok(())
    }

    fn view_columns(
        name: &str,
        plan: LogicalPlan,
        aliases: Vec<String>,
        pinned: bool,
    ) -> exn::Result<LogicalPlan, DataFrameError> {
        let schema = plan.schema();
        // A stored schema supplies names only. The current plan owns types and nullability.
        if aliases.len() != schema.len() {
            if pinned {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "View '{name}' column list no longer matches the query; re-create the view"
                )));
            }
            return Ok(plan);
        }
        let mut fields = schema.fields().to_vec();
        for (f, n) in fields.iter_mut().zip(aliases) {
            f.name = n;
        }
        Ok(LogicalPlan::Project {
            exprs: schema.fields().iter().map(goose_ir::col_ref).collect(),
            schema: Schema::new(fields),
            input: Box::new(plan),
        })
    }
    fn qualify_view_scans(&self, plan: LogicalPlan) -> LogicalPlan {
        transform_plan_up_infallible(plan, &mut |mut node| {
            if let LogicalPlan::TableScan(scan) = &mut node
                && self.registered_source(&scan.table_name).is_none()
                && let Some(mounted) = self.runtime_mount_for_table(&scan.table_name)
            {
                if !matches!(
                    mounted.mount.kind,
                    MountKind::Iceberg | MountKind::IcebergRest
                ) {
                    return Transformed::no(node);
                }
                scan.table_name = mounted.qualified_name();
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
    pub(crate) fn expand_dynamic_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<(), DataFrameError> {
        let mut names = BTreeMap::new();
        for name in plan.referenced_tables() {
            if let Some(bound) = self.resolve_view(&name, binder)? {
                names.insert(name, bound);
            }
        }
        if !names.is_empty() {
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
                ctes: binder.take_view_definitions(),
                body: Box::new(workspace::views::replace_scans(plan.take(), &names)),
            };
        }
        Ok(())
    }
    pub(crate) fn execute_view(
        &mut self,
        statement: SqlStatement,
    ) -> exn::Result<String, DataFrameError> {
        let mut properties = std::collections::BTreeMap::new();
        let (name, temp, conditional, replace, create) = match statement {
            SqlStatement::CreateView {
                name,
                columns,
                temporary,
                conflict,
                properties: options,
                query_sql,
                ..
            } => (
                name,
                temporary,
                conflict == goose_sql::CreateConflict::Ignore,
                conflict == goose_sql::CreateConflict::Replace,
                Some((query_sql, columns, options)),
            ),
            SqlStatement::DropView {
                name,
                temporary,
                if_exists,
            } => (name, temporary, if_exists, false, None),
            _ => unreachable!(),
        };
        if let Some(message) = crate::context::builtin_metadata_readonly_error(&name) {
            exn::bail!(DataFrameError::invalid_sql(message));
        }
        let exists = || DataFrameError::invalid_sql(format!("Relation '{name}' already exists"));
        let missing = || DataFrameError::table_not_found(format!("View '{name}' does not exist"));
        let unchanged = format!("Skipped view '{name}'");
        let dropped = format!("Dropped view '{name}'");
        let created = format!("Created view '{name}'");
        let mut target = None;
        let mut expected = None;
        let key;
        let memory_leaf = self.memory_relation_leaf(&name).map(str::to_owned);
        let temp_target = memory_leaf.as_deref().unwrap_or(&name);
        let temp = temp
            || (create.is_none()
                && (!name.contains('.') || memory_leaf.is_some())
                && self.runtime.temp_views.contains_key(temp_target));
        let mut db = self.runtime.database.clone();
        let mut ns = self.runtime.namespace.clone();
        if temp {
            if name.contains('.') && memory_leaf.is_none() {
                exn::bail!(DataFrameError::invalid_sql(
                    "TEMP VIEW requires an unqualified name"
                ));
            }
            let target_name = temp_target.to_owned();
            key = target_name.clone();
            if create.is_some() && self.registered_source(&target_name).is_some() {
                exn::bail!(exists());
            }
            if create.is_none() {
                if Arc::make_mut(&mut self.runtime)
                    .temp_views
                    .remove(&target_name)
                    .is_some()
                {
                    return Ok(dropped);
                }
                if conditional {
                    return Ok(unchanged);
                }
                exn::bail!(missing());
            }
            if self.runtime.temp_views.contains_key(&target_name) {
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
            let Some(mounted) = self.runtime.name_parts(&name) else {
                if create.is_none() && conditional {
                    return Ok(unchanged);
                }
                exn::bail!(no_catalog());
            };
            let m = mounted.mount;
            if m.read_only {
                exn::bail!(DataFrameError::access_denied(format!(
                    "Cannot write into read-only catalog '{}'",
                    m.alias
                )));
            }
            let store = self
                .view_store(m)
                .map_err(DataFrameError::from_io)?
                .ok_or_else(no_catalog)?;
            let mut id = mounted.table_id();
            if create.is_some()
                && self
                    .mounted_table(&name)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
            {
                exn::bail!(exists());
            }
            let mut current = store
                .load(self.global_context(), &id)
                .map_err(DataFrameError::from_io)?;
            if current.is_none()
                && create.is_none()
                && let Some(fallback) = mounted.fallback_table_id()
            {
                current = store
                    .load(self.global_context(), &fallback)
                    .map_err(DataFrameError::from_io)?;
                if current.is_some() {
                    id = fallback;
                }
            }
            if let Some((md, _)) = &current
                && (create.is_none() || replace)
            {
                self.check_owner(&name, md.properties.get(MANAGED_BY).map(String::as_str))
                    .map_err(DataFrameError::from_io)?;
            }
            if create.is_none() {
                if let Some((_, etag)) = current {
                    store
                        .remove(self.global_context(), id, etag, &self.write_origin)
                        .map_err(DataFrameError::from_io)?;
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
            key = format!("{}.{}.{}", m.alias, id.namespace.join("\x1f"), id.name);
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
        if !temp {
            if let goose_ir::WriteOriginWire::Managed(owner) = &self.write_origin {
                let stored = properties
                    .entry(MANAGED_BY.into())
                    .or_insert_with(|| owner.clone());
                if stored != owner {
                    exn::bail!(DataFrameError::access_denied(
                        "View owner does not match write origin"
                    ));
                }
            }
            self.check_owner(&name, properties.get(MANAGED_BY).map(String::as_str))
                .map_err(DataFrameError::from_io)?;
        }
        let plan = self.bind_definition(ViewDefinition {
            key: key.clone(),
            sql: sql.clone(),
            database: db.clone(),
            namespace: ns.clone(),
            temporary: temp,
            columns: None,
        })?;
        let mut fields = plan.schema().fields;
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
        let schema = Schema::new(fields.into_vec());
        if let Some((store, id, alias)) = target {
            let schema =
                goose_lakehouse::iceberg::writer::ir_schema_to_iceberg_spec_schema(&schema)
                    .map_err(DataFrameError::from_io)?;
            let now = self
                .global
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
                .publish(self.global_context(), id, req, expected, &self.write_origin)
                .map_err(DataFrameError::from_io)?;
        } else {
            let schema = schema.with_qualifier(&key);
            Arc::make_mut(&mut self.runtime).temp_views.insert(
                key,
                TempView {
                    pinned,
                    sql,
                    schema,
                    database: db,
                    namespace: ns,
                },
            );
        }
        Ok(created)
    }
}
