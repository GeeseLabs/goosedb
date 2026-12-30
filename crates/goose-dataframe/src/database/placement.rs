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

//! Decide where to bind an entire statement before resolving any physical table.

use std::sync::Arc;

use goose_exec::ExecutionProfile;
use goose_io::workspace::RemoteRoute;
use goose_io::workspace::WorkspaceSpec;
use goose_session::RecordBatchStream;
use goose_session::SessionContext;
use goose_session::context::ResolvedRemoteSources;
use goose_session::context::resolve_remote_sources;

use crate::DataFrameError;
use crate::database::QueryState;
use crate::database::QueryStream;
use crate::database::Session;

/// EXPLAIN PLACEMENT belongs to the client session. It never runs the target SQL.
pub(crate) fn explain_target(sql: &str) -> Option<&str> {
    let mut rest = goose_sql::strip_leading_sql_comments(sql);
    for keyword in ["explain", "placement"] {
        let (word, tail) = rest.split_at_checked(keyword.len())?;
        if !word.eq_ignore_ascii_case(keyword)
            || tail.starts_with(|c: char| c.is_alphanumeric() || c == '_')
        {
            return None;
        }
        rest = goose_sql::strip_leading_sql_comments(tail);
    }
    Some(rest)
}

impl Session {
    /// Return the remote compute binding or None for local execution.
    /// The caller owns the HTTP transport and credentials.
    #[doc(hidden)]
    pub fn remote_route(&self, sql: &str) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
        resolve(&self.ctx.lock(), sql)
    }

    /// Prepare SQL and the wire `WorkspaceSpec` for a resolved remote route:
    /// expands deferred remote workspace views and qualifies unqualified references
    /// using `defaults.catalog` so standard queries do not require `workspace:override`.
    #[doc(hidden)]
    pub fn prepare_remote_sql(
        &self,
        sql: &str,
        route: &RemoteRoute,
    ) -> exn::Result<(String, WorkspaceSpec), DataFrameError> {
        let ctx = self.ctx.lock();
        let spec = ctx.workspace();
        let known_catalogs: std::collections::BTreeSet<String> =
            spec.catalogs.keys().cloned().collect();
        let session_tables: std::collections::BTreeSet<String> =
            ctx.catalog().keys().cloned().collect();
        let remote_views: std::collections::BTreeMap<String, String> = ctx
            .remote_views()
            .iter()
            .filter(|v| v.endpoint == route.endpoint && v.auth == route.auth)
            .map(|v| (v.name.clone(), v.sql.clone()))
            .collect();
        let prepared = goose_sql::prepare_remote_sql(
            sql,
            &goose_sql::RemoteRewriteContext {
                default_db: route.workspace.defaults.catalog.as_deref(),
                known_catalogs: &known_catalogs,
                session_tables: &session_tables,
                remote_views: &remote_views,
            },
        )
        .map_err(DataFrameError::from_sql)?;
        let mut wire_workspace = route.workspace.clone();
        if prepared.default_db_applied {
            wire_workspace.defaults.catalog = None;
        }
        Ok((prepared.sql, wire_workspace))
    }

    pub(crate) fn explain_placement(
        &self,
        target: &str,
    ) -> exn::Result<QueryStream, DataFrameError> {
        if target.is_empty() {
            exn::bail!(DataFrameError::invalid_sql(
                "Missing statement after EXPLAIN PLACEMENT"
            ));
        }
        let ctx = self.ctx.lock();
        let route = resolve(&ctx, target)?;
        let json = WorkspaceSpec::placement_json(route.as_ref());
        let (batches, schema) = goose_session::context::single_utf8_batch("placement", &json)?;
        // Introspection must not interrupt a prior query or replace its progress.
        let state = Arc::new(QueryState::default());
        *state.stream.lock() = Some(RecordBatchStream::collected(
            schema.clone(),
            batches,
            ExecutionProfile::default(),
        ));
        Ok(QueryStream {
            tracks_progress: false,
            tenant: ctx.tenant().clone(),
            pool: ctx.config.memory_limit_bytes.map_or_else(
                goose_exec::MemoryPool::unbounded,
                goose_exec::MemoryPool::new,
            ),
            schema,
            finished: false,
            profile: None,
            explain: None,
            db: self.db.clone(),
            state,
        })
    }
}

pub(crate) fn resolve(
    ctx: &SessionContext,
    sql: &str,
) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
    let spec = ctx.workspace();
    if !spec.catalogs.values().any(|m| m.remote_target().is_some()) || explain_target(sql).is_some()
    {
        return Ok(None);
    }
    let sources = goose_sql::statement_sources(sql).map_err(DataFrameError::from_sql)?;
    let Some(ResolvedRemoteSources {
        endpoint,
        auth,
        read_only_catalog,
    }) = resolve_remote_sources(
        spec,
        &sources.sources,
        ctx.remote_views(),
        |name| ctx.catalog().contains_key(name),
        |name| ctx.catalog().contains_key(name),
        "",
    )?
    else {
        return Ok(None);
    };
    if !sources.read_only {
        if ctx.is_read_only() {
            exn::bail!(DataFrameError::access_denied(
                "The session or workspace is read-only"
            ));
        }
        if let Some(name) = read_only_catalog {
            exn::bail!(DataFrameError::access_denied(format!(
                "Remote catalog '{name}' is read-only. Set read_only = false on [catalogs.{name}] to allow writes"
            )));
        }
    }
    Ok(Some(spec.remote_route(&endpoint, auth.as_deref())))
}
