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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_io::workspace::CatalogSpec;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::CteDef;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_plan_exprs_infallible;
use goose_ir::transform_plan_up_infallible;
use goose_sql::RemoteRewriteContext;
use goose_sql::SchemaProvider;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_sql::StatementSource;
use goose_sql::StatementSources;

use super::RemoteView;
use super::SessionContext;
use crate::DataFrameError;
use crate::context::same_columns;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedRemoteSources {
    pub(crate) endpoint: String,
    pub(crate) auth: Option<String>,
    pub(crate) read_only_catalog: Option<String>,
}

/// Classifies a statement's or view's referenced sources into either local execution (`Ok(None)`)
/// or a single remote compute target (`Ok(Some(..))`), rejecting cross-target or local+remote
/// mixes.
pub(crate) fn resolve_remote_sources(
    spec: &WorkspaceSpec,
    sources: &[StatementSource],
    remote_views: &[RemoteView],
    is_session_table: impl Fn(&str) -> bool,
    is_local_single_name: impl Fn(&str) -> bool,
    err_prefix: &str,
) -> exn::Result<Option<ResolvedRemoteSources>, DataFrameError> {
    let default_catalog = spec
        .defaults
        .catalog
        .as_deref()
        .and_then(|db| db.split('.').next());
    let mut local = false;
    let mut target_route: Option<(String, Option<String>)> = None;
    let mut read_only_catalog: Option<String> = None;

    for source in sources {
        let mut matched_remote: Option<(String, Option<String>, Option<String>)> = None;
        if let StatementSource::Table(parts) = source
            && let [single] = parts.as_slice()
            && !is_session_table(single)
            && let Some(rv) = remote_views
                .iter()
                .find(|v| v.name == *single || v.name.eq_ignore_ascii_case(single))
        {
            matched_remote = Some((
                rv.endpoint.clone(),
                rv.auth.clone(),
                rv.read_only_catalog.clone(),
            ));
        }
        if matched_remote.is_none() {
            // Session tables shadow the default catalog. Explicit mount names
            // take precedence over namespaces of the default catalog.
            let catalog = match source {
                StatementSource::Local => None,
                StatementSource::Catalog(cat) => cat.as_deref().or(default_catalog),
                StatementSource::Table(parts) => match parts.as_slice() {
                    [single]
                        if is_local_single_name(single) || single.contains(['/', '\\', ':']) =>
                    {
                        None
                    }
                    [_] => default_catalog,
                    [cat, _]
                        if cat.eq_ignore_ascii_case("information_schema")
                            || cat.eq_ignore_ascii_case("system")
                            || cat.eq_ignore_ascii_case("pg_catalog")
                            || cat == "sample" =>
                    {
                        None
                    }
                    [cat, _] if !spec.catalogs.contains_key(cat) => default_catalog,
                    [cat, _] | [cat, _, _] => Some(cat.as_str()),
                    _ => None,
                },
            };
            if let Some((cat_name, binding, (endpoint, auth))) = catalog.and_then(|cat| {
                let binding = spec.catalogs.get(cat)?;
                Some((cat, binding, binding.remote_target()?))
            }) {
                matched_remote = Some((
                    endpoint.trim_end_matches('/').to_owned(),
                    auth.filter(|a| *a != "none").map(str::to_owned),
                    binding.is_read_only().then(|| cat_name.to_owned()),
                ));
            }
        }
        let Some((endpoint, auth, ro_cat)) = matched_remote else {
            local = true;
            continue;
        };
        if let Some(ro) = ro_cat {
            read_only_catalog = Some(ro);
        }
        let key = (endpoint, auth);
        if target_route
            .replace(key.clone())
            .is_some_and(|existing| existing != key)
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "{err_prefix}Query spans multiple remote catalog targets. Run each part separately"
            )));
        }
    }

    let Some((endpoint, auth)) = target_route else {
        return Ok(None);
    };
    if local {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "{err_prefix}Query mixes local and remote sources. No data was transferred. Run each part separately"
        )));
    }
    Ok(Some(ResolvedRemoteSources {
        endpoint,
        auth,
        read_only_catalog,
    }))
}

#[derive(Clone)]
pub(super) struct View {
    sql: String,
    dependencies: BTreeMap<String, Schema>,
    id: u64,
    cached_plan: Option<LogicalPlan>,
    schema: Schema,
}

// View spans refer to the declaration SQL. Keep its line and column in the
// message and never remap those byte offsets into the caller's SQL.
fn view_error(name: &str, error: exn::Exn<goose_sql::SqlError>) -> exn::Exn<DataFrameError> {
    let diagnostic = DataFrameError::new(error.code, format!("views.{name}.sql: {}", *error));
    error.raise(diagnostic)
}

pub(super) fn dependency_order(
    session: &SessionContext,
    spec: &WorkspaceSpec,
    posture: &TrustPosture,
    mounted: impl Fn(&str) -> bool,
) -> exn::Result<Vec<String>, DataFrameError> {
    let mut pending = BTreeMap::new();
    let mut consumers = BTreeMap::<_, Vec<_>>::new();
    let mut ready = Vec::new();
    for (name, view) in &spec.views {
        let sources = StatementSources::for_view(&view.sql, |candidate| {
            spec.views.contains_key(candidate)
                || spec.tables.contains_key(candidate)
                || session.independent_table(candidate)
                || (spec.views.contains_key(&candidate.to_ascii_lowercase()) && mounted(candidate))
        })
        .map_err(|error| view_error(name, error))?;
        let mut count = 0;
        for source in sources.sources {
            let local = match &source {
                StatementSource::Local => true,
                StatementSource::Table(parts) => {
                    parts.iter().any(|part| part.contains(['/', '\\', ':']))
                }
                StatementSource::Catalog(_) => false,
            };
            if local && *posture != TrustPosture::TrustedHost {
                exn::bail!(DataFrameError::access_denied(format!(
                    "views.{name}.sql: Untrusted views must read named relations"
                )));
            }
            match source {
                StatementSource::Table(parts)
                    if parts.len() == 1 && spec.views.contains_key(&parts[0]) =>
                {
                    consumers.entry(parts[0].clone()).or_default().push(name);
                    count += 1;
                }
                _ => {}
            }
        }
        if count == 0 {
            ready.push(name);
        }
        pending.insert(name, count);
    }
    let mut order = Vec::new();
    while let Some(name) = ready.pop() {
        order.push(name.clone());
        for consumer in consumers.remove(name).unwrap_or_default() {
            let count = pending.get_mut(consumer).unwrap();
            *count -= 1;
            if *count == 0 {
                ready.push(consumer);
            }
        }
    }
    if order.len() != spec.views.len() {
        exn::bail!(DataFrameError::invalid_sql(format!(
            "Workspace view dependency cycle involving {}",
            pending
                .iter()
                .filter(|(_, count)| **count != 0)
                .map(|(name, _)| format!("views.{name}"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    Ok(order)
}

impl SessionContext {
    pub(in crate::context::runtime) fn bind_view_query(
        &self,
        name: &str,
        sql: &str,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<LogicalPlan, DataFrameError> {
        let statement = binder
            .bind_view(sql, self)
            .map_err(|error| view_error(name, error))?;
        match statement {
            SqlStatement::Query(plan) => Ok(plan),
            SqlStatement::Sink { .. } => exn::bail!(DataFrameError::invalid_sql(
                "Workspace views cannot write data"
            )),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Workspace views require a single read-only query"
            )),
        }
    }

    fn dependency_schema(&self, view: &str, source: &str) -> exn::Result<Schema, DataFrameError> {
        if self.registered_source(source).is_some()
            && let Some(filter) = &self.catalog_filter
            && !filter(source, None, self.registered_table_location(source), true)
        {
            exn::bail!(DataFrameError::access_denied(format!(
                "views.{view}.sql: View source access denied"
            )));
        }
        self.table_scan_schema_checked(source)
            .map_err(|error| view_error(view, error))?
            .ok_or_else(|| {
                DataFrameError::table_not_found(format!("views.{view}.sql: Missing dependency"))
                    .into()
            })
    }

    pub(super) fn bind_views(
        &mut self,
        spec: &WorkspaceSpec,
        order: Vec<String>,
    ) -> exn::Result<(), DataFrameError> {
        let has_remote_catalogs = spec
            .catalogs
            .values()
            .any(|catalog| catalog.remote_target().is_some());
        let known_catalogs: BTreeSet<String> = spec.catalogs.keys().cloned().collect();
        for (index, name) in order.into_iter().enumerate() {
            let sql = spec.views[&name].sql.clone();
            if has_remote_catalogs
                && let Some(remote_view) =
                    self.classify_remote_view(spec, &name, &sql, &known_catalogs)?
            {
                self.bound_mut().remote_views.push(remote_view);
                continue;
            }
            let binder = SqlBinder::new(self);
            let plan = self.bind_view_query(&name, &sql, &binder)?;
            let cacheable = binder.view_plan_cacheable();
            let mut dependencies = BTreeMap::new();
            for source in plan.referenced_tables() {
                let schema = self.dependency_schema(&name, &source)?;
                dependencies.insert(source, schema);
            }
            // SQL allocates low IDs. Keep one definition per view, in dependency order,
            // even if many consumers share a nested view.
            let schema = plan.schema().with_qualifier(&name);
            self.bound_mut().views.insert(
                name,
                View {
                    sql,
                    dependencies,
                    id: (1_u64 << 63) + index as u64,
                    cached_plan: cacheable.then_some(plan),
                    schema,
                },
            );
        }
        Ok(())
    }

    fn classify_remote_view(
        &self,
        spec: &WorkspaceSpec,
        name: &str,
        sql: &str,
        known_catalogs: &BTreeSet<String>,
    ) -> exn::Result<Option<RemoteView>, DataFrameError> {
        let bound = self.runtime.bound.as_deref();
        let sources = StatementSources::for_view(sql, |candidate| {
            spec.views.contains_key(candidate)
                || spec.tables.contains_key(candidate)
                || self.independent_table(candidate)
        })
        .map_err(|error| view_error(name, error))?;
        let remote_views = bound.map_or(&[][..], |b| b.remote_views.as_slice());
        let Some(ResolvedRemoteSources {
            endpoint,
            auth,
            read_only_catalog,
        }) = resolve_remote_sources(
            spec,
            &sources.sources,
            remote_views,
            |single| self.catalog().contains_key(single),
            |single| {
                self.catalog().contains_key(single)
                    || spec.tables.contains_key(single)
                    || bound.is_some_and(|b| b.views.contains_key(single))
            },
            &format!("views.{name}.sql: "),
        )?
        else {
            return Ok(None);
        };

        let default_db = spec.defaults.catalog.as_deref().filter(|db| {
            let cat = db.split('.').next().unwrap_or_default();
            spec.catalogs
                .get(cat)
                .and_then(CatalogSpec::remote_target)
                .is_some_and(|(ep, a)| {
                    ep.trim_end_matches('/') == endpoint
                        && a.filter(|n| *n != "none") == auth.as_deref()
                })
        });
        let session_tables: BTreeSet<String> = self.catalog().keys().cloned().collect();
        let remote_views_map: BTreeMap<String, String> = bound
            .map(|b| {
                b.remote_views
                    .iter()
                    .filter(|v| v.endpoint == endpoint && v.auth == auth)
                    .map(|v| (v.name.clone(), v.sql.clone()))
                    .collect()
            })
            .unwrap_or_default();
        let prepared = goose_sql::prepare_remote_sql(
            sql,
            &RemoteRewriteContext {
                default_db,
                known_catalogs,
                session_tables: &session_tables,
                remote_views: &remote_views_map,
            },
        )
        .map_err(|error| view_error(name, error))?;

        Ok(Some(RemoteView {
            name: name.to_owned(),
            sql: prepared.sql,
            endpoint,
            auth,
            read_only_catalog,
        }))
    }

    pub fn remote_views(&self) -> &[RemoteView] {
        self.runtime
            .bound
            .as_deref()
            .map_or(&[], |bound| bound.remote_views.as_slice())
    }

    fn current_view_plan(
        &self,
        name: &str,
        view: &View,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<LogicalPlan, DataFrameError> {
        let mut changed = false;
        for (source, expected) in &view.dependencies {
            let actual = self.dependency_schema(name, source)?;
            changed |= !same_columns(expected, &actual);
        }
        if !changed && let Some(plan) = &view.cached_plan {
            return Ok(plan.clone());
        }

        // The enclosing statement has already bound against the published view schema.
        // A fresh plan may change input positions, but must preserve that contract.
        let incompatible = || {
            DataFrameError::type_mismatch(format!(
                "views.{name}.sql: Dependency schema changed. Reapply the workspace."
            ))
        };
        let plan = self
            .bind_view_query(name, &view.sql, binder)
            .map_err(|error| {
                if matches!(
                    error.code,
                    ErrorCode::InvalidSql | ErrorCode::TypeMismatch | ErrorCode::AmbiguousColumn
                ) {
                    error.raise(incompatible())
                } else {
                    error
                }
            })?;
        // An unnamed expression can derive its label from a timestamp literal.
        // With unchanged inputs, retain the published names at the scan boundary.
        let output = plan.schema();
        let compatible = if changed {
            same_columns(&view.schema, &output)
        } else {
            view.schema
                .fields()
                .iter()
                .map(|f| (&f.data_type, f.nullable))
                .eq(output.fields().iter().map(|f| (&f.data_type, f.nullable)))
        };
        if !compatible || !plan.referenced_tables().iter().eq(view.dependencies.keys()) {
            exn::bail!(incompatible());
        }
        Ok(plan)
    }

    pub fn views(&self) -> impl Iterator<Item = (&String, &Schema)> {
        self.runtime
            .temp_views
            .iter()
            .map(|(k, view)| (k, &view.schema))
            .chain(self.runtime.bound.iter().flat_map(|w| {
                w.views
                    .iter()
                    .filter(|(name, _)| {
                        self.registered_source(name).is_none()
                            && !self.runtime.temp_views.contains_key(*name)
                    })
                    .map(|(name, v)| (name, &v.schema))
            }))
    }

    /// Resolve a direct relation reference through the bound view graph, without
    /// executing discovery queries or expanding shared subgraphs repeatedly.
    pub fn relation_sources(&self, name: &str) -> Vec<String> {
        let mut pending = vec![name];
        let mut visited = BTreeSet::new();
        let mut sources = Vec::new();
        while let Some(name) = pending.pop() {
            if !visited.insert(name) {
                continue;
            }
            if self.registered_source(name).is_none()
                && let Some(view) = self.runtime.bound.as_ref().and_then(|w| w.views.get(name))
            {
                pending.extend(view.dependencies.keys().map(String::as_str));
            } else {
                sources.push(name.to_owned());
            }
        }
        sources
    }

    pub fn view_schema(&self, name: &str) -> Option<&Schema> {
        if self.registered_source(name).is_some() {
            return None;
        }
        if let Some(view) = self.runtime.temp_views.get(name) {
            return Some(&view.schema);
        }
        if let Some(leaf) = self.memory_relation_leaf(name)
            && let Some(view) = self.runtime.temp_views.get(leaf)
        {
            return Some(&view.schema);
        }
        self.workspace_view_schema(name)
    }

    // SQL views must be rebound before planning a scan, including temporary views.
    pub(in crate::context) fn workspace_view_schema(&self, name: &str) -> Option<&Schema> {
        if self.registered_source(name).is_some() || self.runtime.temp_views.contains_key(name) {
            return None;
        }
        let views = &self.runtime.bound.as_ref()?.views;
        if let Some(view) = views.get(name) {
            return Some(&view.schema);
        }
        let leaf = self.memory_relation_leaf(name)?;
        if self.runtime.temp_views.contains_key(leaf) {
            return None;
        }
        Some(&views.get(leaf)?.schema)
    }

    pub(in crate::context) fn expand_workspace_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &SqlBinder<'_>,
    ) -> exn::Result<(), DataFrameError> {
        let Some(workspace) = self.runtime.bound.as_ref().filter(|w| !w.views.is_empty()) else {
            return Ok(());
        };
        let body = plan;
        let mut pending = body.referenced_tables();
        let mut needed: BTreeMap<u64, (String, _, Vec<String>)> = BTreeMap::new();
        while let Some(name) = pending.pop() {
            let lookup = if workspace.views.contains_key(&name) {
                name.as_str()
            } else if let Some(leaf) = self.memory_relation_leaf(&name)
                && workspace.views.contains_key(leaf)
            {
                leaf
            } else {
                continue;
            };
            if self.registered_source(&name).is_none()
                && !self.runtime.temp_views.contains_key(lookup)
                && let Some(view) = workspace.views.get(lookup)
            {
                match needed.entry(view.id) {
                    std::collections::btree_map::Entry::Vacant(slot) => {
                        slot.insert((lookup.to_owned(), view, vec![name]));
                        pending.extend(view.dependencies.keys().cloned());
                    }
                    std::collections::btree_map::Entry::Occupied(mut slot) => {
                        if !slot.get().2.contains(&name) {
                            slot.get_mut().2.push(name);
                        }
                    }
                }
            }
        }
        if needed.is_empty() {
            return Ok(());
        }

        // Resolve dependencies first so every reference uses the current definition's IDs.
        let mut resolved = BTreeMap::new();
        let mut defs = Vec::with_capacity(needed.len());
        for (id, (canonical, view, aliases)) in needed {
            let plan = replace_scans(self.current_view_plan(&canonical, view, binder)?, &resolved);
            let schema = plan.schema();
            for alias in aliases {
                resolved.insert(alias, (id, schema.clone()));
            }
            resolved.entry(canonical).or_insert((id, schema));
            defs.push(CteDef {
                id,
                plan,
                materialized: false,
            });
        }
        let mut rewritten = replace_scans(body.take(), &resolved);
        if let LogicalPlan::WithCtes { ctes, .. } = &mut rewritten {
            defs.append(ctes);
            *ctes = defs;
        } else {
            rewritten = LogicalPlan::WithCtes {
                ctes: defs,
                body: Box::new(rewritten),
            };
        }
        *body = rewritten;
        Ok(())
    }
}

pub(in crate::context::runtime) fn replace_scans(
    plan: LogicalPlan,
    views: &BTreeMap<String, (u64, Schema)>,
) -> LogicalPlan {
    transform_plan_up_infallible(plan, &mut |node| {
        if let LogicalPlan::TableScan(scan) = &node
            && let Some((id, schema)) = views.get(&scan.table_name)
        {
            // Each occurrence has fresh column IDs assigned by the SQL binder.
            let exprs = schema.fields().iter().map(goose_ir::col_ref).collect();
            return Transformed::yes(LogicalPlan::Project {
                input: Box::new(LogicalPlan::CteRef {
                    id: *id,
                    schema: schema.clone(),
                }),
                exprs,
                schema: scan.projected_schema(),
            });
        }
        transform_plan_exprs_infallible(node, &mut |expr| {
            transform_expr_up_infallible(expr, &mut |mut e| match &mut e {
                Expr::ScalarSubquery(subquery)
                | Expr::InSubquery { subquery, .. }
                | Expr::Exists { subquery, .. } => {
                    **subquery = replace_scans(subquery.take(), views);
                    Transformed::yes(e)
                }
                _ => Transformed::no(e),
            })
        })
    })
    .data
}
