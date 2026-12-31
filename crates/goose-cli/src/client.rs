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

//! Remote coordinator client, job submission/polling, session state, and catalog caching.

mod http;
mod stream;

use std::collections::BTreeMap;
use std::io;
use std::io::IsTerminal;
use std::io::Write;

use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;
use reqwest::Client;
use reqwest::Method;
use reqwest::Url;
use serde_json::Value;
use serde_json::json;

#[cfg(feature = "test-utils")]
pub use self::http::fetch_oauth2_token;
#[cfg(feature = "test-utils")]
pub use self::http::parse_http_error;
use crate::config::CoordinatorTarget;
use crate::error::CliError;
use crate::repl;

const CATALOG_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(500);
const CATALOG_BACKOFF_MS: i64 = 5_000;

#[derive(Default)]
enum CatalogCacheState {
    #[default]
    Empty,
    Ready(repl::CatalogSnapshot),
    BackoffUntilMs(i64),
}

pub struct RemoteCatalogCache {
    pub(crate) remote: Remote,
    runtime: tokio::runtime::Handle,
    timeout: std::time::Duration,
    state: std::cell::RefCell<CatalogCacheState>,
}

impl RemoteCatalogCache {
    pub(crate) fn new(remote: Remote, runtime: &tokio::runtime::Handle) -> Self {
        Self::with_timeout(remote, runtime, CATALOG_TIMEOUT)
    }

    pub fn with_timeout(
        remote: Remote,
        runtime: &tokio::runtime::Handle,
        timeout: std::time::Duration,
    ) -> Self {
        Self {
            remote,
            runtime: runtime.clone(),
            timeout,
            state: std::cell::RefCell::new(CatalogCacheState::Empty),
        }
    }

    pub fn snapshot(&self, ctx: &goose_ir::GlobalContext) -> repl::CatalogSnapshot {
        let now_ms = ctx.now_unix_millis();
        match &*self.state.borrow() {
            CatalogCacheState::Ready(snapshot) => return snapshot.clone(),
            CatalogCacheState::BackoffUntilMs(until) if now_ms < *until => {
                return repl::CatalogSnapshot::default();
            }
            CatalogCacheState::Empty | CatalogCacheState::BackoffUntilMs(_) => {}
        }
        let fetched = self.runtime.block_on(async {
            tokio::time::timeout(
                self.timeout,
                self.remote
                    .query_ephemeral(repl::REMOTE_DISCOVERY_SQL, true),
            )
            .await
        });
        match fetched {
            Ok(Ok(response)) => {
                let snapshot = repl::CatalogSnapshot::remote(&response);
                self.state
                    .replace(CatalogCacheState::Ready(snapshot.clone()));
                snapshot
            }
            Ok(Err(_)) | Err(_) => {
                self.state.replace(CatalogCacheState::BackoffUntilMs(
                    now_ms.saturating_add(CATALOG_BACKOFF_MS),
                ));
                repl::CatalogSnapshot::default()
            }
        }
    }

    pub fn reset(&self) {
        self.state.replace(CatalogCacheState::Empty);
    }
}

pub struct JobRef {
    pub id: String,
    pub coordinator: Option<String>,
}

impl From<String> for JobRef {
    fn from(id: String) -> Self {
        Self {
            id,
            coordinator: None,
        }
    }
}

pub(crate) enum RemoteStructuredOutcome {
    Output(Box<crate::output::QueryOutput>),
    Message(String),
}

#[derive(Clone)]
pub struct Remote {
    pub(crate) ctx: std::sync::Arc<goose_ir::GlobalContext>,
    pub(crate) http: Client,
    pub(crate) base: String,
    pub(crate) token: Option<String>,
    workspace: WorkspaceSpec,
    baseline: WorkspaceSpec,
    layers: crate::workspace::SessionSettings,
    max_recursion_depth: Option<u64>,
    stage_execution_mode: Option<crate::config::StageExecutionModeArg>,
    job_options: JobOptions,
    active_catalog: Option<String>,
    active_namespace: Option<String>,
    remote_catalogs: std::collections::BTreeSet<String>,
}

/// Per-invocation job submission options from `--write-origin` and `--idempotency-key`.
#[derive(Clone, Debug, Default)]
pub(crate) struct JobOptions {
    pub write_origin: Option<crate::cli::WriteOriginArg>,
    pub idempotency_key: Option<String>,
}

pub(crate) fn coordinator_url(endpoint: &str) -> exn::Result<Url, CliError> {
    let url = Url::parse(endpoint).map_err(|_| CliError::invalid_arg("Invalid coordinator URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(CliError::invalid_arg(
            "Expected an HTTP(S) endpoint without embedded credentials, query, or fragment",
        )
        .into());
    }
    Ok(url)
}

impl Remote {
    pub(crate) fn from_target(
        ctx: &std::sync::Arc<goose_ir::GlobalContext>,
        target: &CoordinatorTarget,
    ) -> exn::Result<Self, CliError> {
        Self::from_endpoint_and_token(ctx, &target.endpoint, target.token.clone())
    }

    pub(crate) async fn from_workspace_route(
        ctx: &std::sync::Arc<goose_ir::GlobalContext>,
        endpoint: &str,
        auth_name: Option<&str>,
        spec: &WorkspaceSpec,
        posture: &WorkspacePosture,
    ) -> exn::Result<Self, CliError> {
        let Some(name) = auth_name.filter(|name| *name != "none") else {
            return Self::from_endpoint_and_token(ctx, endpoint, None);
        };
        let auth_spec = spec
            .auth
            .get(name)
            .ok_or_else(|| CliError::invalid_arg(format!("Undefined auth reference '{name}'")))?;
        let Some(secret) = goose_io::workspace::compile_auth(name, auth_spec, posture)
            .map_err(CliError::from_io)?
        else {
            exn::bail!(CliError::invalid_arg(format!(
                "Remote catalog auth '{name}' must use type 'bearer' or 'oauth2'"
            )));
        };
        let auth = secret.rest_auth(endpoint).map_err(CliError::from_io)?;
        let token = match auth {
            goose_io::iceberg::rest_client::RestCatalogAuth::None => None,
            goose_io::iceberg::rest_client::RestCatalogAuth::Bearer(token) => Some(token),
            goose_io::iceberg::rest_client::RestCatalogAuth::BearerFile(path) => {
                Some(crate::config::read_token(ctx, &path)?)
            }
            goose_io::iceberg::rest_client::RestCatalogAuth::OAuth2(creds) => {
                Some(http::fetch_oauth2_token(&creds).await?)
            }
            goose_io::iceberg::rest_client::RestCatalogAuth::SigV4(_) => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Remote catalog auth '{name}' must use type 'bearer' or 'oauth2'"
                )))
            }
        };
        Self::from_endpoint_and_token(ctx, endpoint, token)
    }

    pub fn from_endpoint_and_token(
        ctx: &std::sync::Arc<goose_ir::GlobalContext>,
        endpoint: &str,
        token: Option<String>,
    ) -> exn::Result<Self, CliError> {
        let url = coordinator_url(endpoint)?;
        let http = goose_io::build_http_client(|| {
            Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(15))
                .read_timeout(std::time::Duration::from_secs(30))
        })
        .map_err(|e| CliError::transport(e.to_string()))?;
        Ok(Self {
            ctx: std::sync::Arc::clone(ctx),
            http,
            base: url.as_str().trim_end_matches('/').into(),
            token,
            workspace: WorkspaceSpec::default(),
            baseline: Default::default(),
            layers: Default::default(),
            max_recursion_depth: None,
            stage_execution_mode: None,
            job_options: JobOptions::default(),
            active_catalog: None,
            active_namespace: None,
            remote_catalogs: std::collections::BTreeSet::new(),
        })
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.base
    }

    pub(crate) fn with_job_options(mut self, options: JobOptions) -> Self {
        self.job_options = options;
        self
    }

    pub(crate) fn take_idempotency_key(&mut self) -> Option<String> {
        self.job_options.idempotency_key.take()
    }

    pub(crate) fn set_idempotency_key(&mut self, key: Option<String>) {
        self.job_options.idempotency_key = key;
    }

    pub(crate) fn with_stage_execution_mode(
        mut self,
        mode: Option<crate::config::StageExecutionModeArg>,
    ) -> Self {
        self.stage_execution_mode = mode;
        self
    }

    pub fn with_workspace(mut self, spec: WorkspaceSpec) -> exn::Result<Self, CliError> {
        spec.validate_resources(WorkspacePosture::RemoteUntrusted)
            .map_err(CliError::from_io)?;
        self.layers.baseline = spec.defaults.clone();
        self.baseline = spec.clone();
        self.sync_active_catalog_from_workspace(&spec);
        self.workspace = spec;
        Ok(self)
    }

    fn sync_active_catalog_from_workspace(&mut self, spec: &WorkspaceSpec) {
        if let Some(selected) = spec.defaults.catalog.as_deref() {
            let (cat, ns) = selected
                .split_once('.')
                .map_or((selected, None), |(c, n)| (c, Some(n)));
            self.active_catalog = Some(cat.to_owned());
            self.active_namespace = ns.map(str::to_owned);
        } else {
            self.active_catalog = None;
            self.active_namespace = None;
        }
    }

    pub(crate) fn active_catalog_display(&self) -> Option<String> {
        let cat = self.active_catalog.as_deref()?;
        Some(match self.active_namespace.as_deref() {
            Some(ns) => format!("{cat}.{ns}"),
            None => cat.to_owned(),
        })
    }

    async fn try_handle_session_command(
        &mut self,
        sql: &str,
    ) -> exn::Result<Option<String>, CliError> {
        use goose_control::ContextStatement;
        let (database, namespace) = match goose_control::parse_context_sql(sql) {
            Ok(Some(ContextStatement::SetRecursionDepth(limit))) => {
                self.max_recursion_depth = limit;
                return Ok(Some(String::new()));
            }
            Ok(Some(ContextStatement::Use {
                database,
                namespace,
            })) => (database, namespace),
            _ => return Ok(None),
        };
        if database.eq_ignore_ascii_case("memory") {
            let ns = namespace.filter(|n| !n.eq_ignore_ascii_case("default"));
            self.workspace.defaults.catalog = None;
            self.active_catalog = None;
            self.active_namespace = ns.clone();
            let display = match ns {
                Some(ns) => format!("memory.{ns}"),
                None => "memory".to_owned(),
            };
            return Ok(Some(format!("Active catalog: {display}\n")));
        }
        if let Some(ws_cat) = self
            .workspace
            .catalogs
            .keys()
            .find(|cat| cat.eq_ignore_ascii_case(&database))
            .cloned()
        {
            let target = match &namespace {
                Some(ns) => format!("{ws_cat}.{ns}"),
                None => ws_cat.clone(),
            };
            let mut next = self.workspace.clone();
            next.defaults.catalog = Some(target.clone());
            self.call(
                Method::POST,
                "/api/v1/query",
                Some(&json!({"sql": "SELECT 1", "dry_run": true, "workspace": &next})),
            )
            .await?;
            self.workspace = next;
            self.active_catalog = Some(ws_cat);
            self.active_namespace = namespace;
            return Ok(Some(format!("Active catalog: {target}\n")));
        }
        // Validate against remote catalogs exposed by `system.catalogs`.
        let catalogs_resp = self
            .query_ephemeral(
                "SELECT catalog_name, catalog_type FROM system.catalogs ORDER BY catalog_name",
                false,
            )
            .await?;
        let server_catalogs: Vec<String> = catalogs_resp["rows"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|row| {
                let name = row.get(0)?.as_str()?;
                let kind = row.get(1).and_then(Value::as_str).unwrap_or("");
                (!name.eq_ignore_ascii_case("memory") && !kind.eq_ignore_ascii_case("memory"))
                    .then(|| name.to_owned())
            })
            .collect();
        self.remote_catalogs = server_catalogs
            .iter()
            .map(|cat| cat.to_ascii_lowercase())
            .collect();
        let matched = server_catalogs
            .iter()
            .find(|cat| cat.eq_ignore_ascii_case(&database))
            .cloned();
        let Some(canonical_cat) = matched else {
            let avail: Vec<&str> = server_catalogs.iter().map(String::as_str).collect();
            let hint = if avail.is_empty() {
                String::new()
            } else {
                format!(" (available: {})", avail.join(", "))
            };
            exn::bail!(CliError::invalid_arg(format!(
                "Catalog '{database}' does not exist on {}{hint}",
                self.label()
            )));
        };
        let display = match &namespace {
            Some(ns) => format!("{canonical_cat}.{ns}"),
            None => canonical_cat.clone(),
        };
        self.workspace.defaults.catalog = None;
        self.active_catalog = Some(canonical_cat);
        self.active_namespace = namespace;
        Ok(Some(format!("Active catalog: {display}\n")))
    }

    fn scan_progress(p: &Value) -> goose_dataframe::ExecutionProgressSnapshot {
        let n = |key: &str| p[key].as_u64().unwrap_or(0);
        let mut snap = goose_dataframe::ExecutionProgressSnapshot::new(
            p["phase"].as_str().unwrap_or("running").to_owned(),
        );
        snap.cpu = p["cpu_ns"].as_u64().zip(p["cpu_capacity"].as_u64());
        snap.current_stage = n("current_stage");
        snap.total_stages = n("total_stages");
        snap.splits_done = n("splits_done");
        snap.splits_total = n("splits_total");
        snap.rows_scanned = n("rows_scanned");
        snap.bytes_scanned = n("bytes_scanned");
        snap.spilled_bytes = n("spilled_bytes");
        snap.completed_scan_bytes = n("completed_scan_bytes");
        snap.planned_scan_bytes = p["planned_scan_bytes"].as_u64();
        snap
    }

    async fn wait_with_progress(
        &self,
        reference: &JobRef,
        wait_ms: u64,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_progress: &mut dyn FnMut(&goose_dataframe::ExecutionProgressSnapshot, u64, bool),
    ) -> exn::Result<Value, CliError> {
        let mut terminal = false;
        self.wait_with_progress_tracked(reference, wait_ms, cancel, on_progress, &mut terminal)
            .await
    }

    async fn wait_with_progress_tracked(
        &self,
        reference: &JobRef,
        wait_ms: u64,
        cancel: Option<&std::sync::atomic::AtomicBool>,
        on_progress: &mut dyn FnMut(&goose_dataframe::ExecutionProgressSnapshot, u64, bool),
        confirmed_terminal: &mut bool,
    ) -> exn::Result<Value, CliError> {
        loop {
            if cancel.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                *confirmed_terminal = self.cancel_interrupted_job(reference).await;
                exn::bail!(CliError::interrupted());
            }
            let j = self
                .call_on(
                    Method::GET,
                    &format!("/api/v1/jobs/{}?wait_ms={wait_ms}", reference.id),
                    None,
                    reference.coordinator.as_deref(),
                )
                .await?;
            match j["state"].as_str() {
                Some("SUCCEEDED") => {
                    *confirmed_terminal = true;
                    on_progress(&Self::scan_progress(&j["progress"]), 0, true);
                    return Ok(j);
                }
                Some(state @ ("FAILED" | "CANCELLED")) => {
                    *confirmed_terminal = true;
                    let fallback = if state == "CANCELLED" {
                        goose_ir::ErrorCode::Cancelled
                    } else {
                        goose_ir::ErrorCode::Internal
                    };
                    let code = j["error_code"]
                        .as_str()
                        .and_then(goose_ir::ErrorCode::from_str_name)
                        .unwrap_or(fallback);
                    return Err(
                        CliError::new(code, j["error"].as_str().unwrap_or("Job failed"))
                            .with_remote_location(&j)
                            .with_remote_detail(&j)
                            .into(),
                    );
                }
                Some("QUEUED" | "RUNNING") => {
                    on_progress(
                        &Self::scan_progress(&j["progress"]),
                        j["needed_workers"].as_u64().unwrap_or(0),
                        false,
                    );
                }
                _ => return Err(CliError::internal("Unknown job state").into()),
            }
            Self::poll_delay(0).await;
        }
    }

    pub(crate) async fn poll_delay(retry: u32) {
        tokio::time::sleep(std::time::Duration::from_millis(100 << retry)).await;
    }

    pub async fn wait(&self, reference: &JobRef, color: bool) -> exn::Result<Value, CliError> {
        let mut terminal = false;
        self.wait_tracked(reference, color, &mut terminal).await
    }

    pub(crate) async fn wait_tracked(
        &self,
        reference: &JobRef,
        color: bool,
        confirmed_terminal: &mut bool,
    ) -> exn::Result<Value, CliError> {
        let mut progress = repl::ProgressLine::new(&self.ctx, color);
        let wait_ms = if progress.enabled() { 150 } else { 1000 };
        let record = self
            .wait_with_progress_tracked(
                reference,
                wait_ms,
                None,
                &mut |snap, workers, done| {
                    if progress.enabled() {
                        if done {
                            progress.finish(snap);
                        } else {
                            progress.update_remote(snap, workers);
                        }
                    }
                },
                confirmed_terminal,
            )
            .await?;
        Ok(record)
    }

    pub async fn query(
        &mut self,
        sql: &str,
        options: &repl::ReplSettings,
    ) -> exn::Result<(), CliError> {
        let mut interrupt = repl::Interrupt::new()?;
        let stdout = io::stdout();
        let mut settings = options.clone();
        settings.render.terminal = stdout.is_terminal();
        let mut out = io::BufWriter::with_capacity(64 * 1024, stdout);
        let elapsed = self
            .query_timed(sql, &settings, &mut out, Some(&mut interrupt))
            .await?;
        out.flush().map_err(repl::output_error)?;
        options.report_time(elapsed)
    }

    pub async fn query_timed(
        &mut self,
        sql: &str,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        if self.edit_workspace(sql, &mut *out).await?
            || self.try_handle_session_command(sql).await?.is_some()
        {
            return Ok(None);
        }
        self.query_timed_with_inputs(
            sql,
            &crate::sql::InputBindings::default(),
            None,
            settings,
            out,
            interrupt,
        )
        .await
    }

    async fn edit_workspace(
        &mut self,
        sql: &str,
        mut out: impl Write,
    ) -> exn::Result<bool, CliError> {
        let current = &self.workspace;
        let mut layers = self.layers.clone();
        let mut proposed = None;
        if crate::workspace::edit(
            &self.ctx,
            sql,
            crate::workspace::WorkspaceEditState {
                current,
                baseline: &self.baseline,
                layers: &mut layers,
                posture: WorkspacePosture::RemoteUntrusted,
            },
            &mut out,
            |spec| {
                proposed = Some(spec);
                Ok(())
            },
        )? {
            if let Some(key) = sql
                .trim()
                .trim_end_matches(';')
                .trim_end()
                .strip_prefix(".settings")
                && matches!(key.trim(), "" | "stage_execution_mode")
            {
                let validated = self
                    .call(
                        Method::POST,
                        "/api/v1/query",
                        Some(&json!({"sql": "SELECT 1", "dry_run": true, "workspace": current})),
                    )
                    .await?;
                let mode = validated["default_stage_execution_mode"]
                    .as_str()
                    .unwrap_or("(unspecified)");
                writeln!(out, "stage_execution_mode = {mode} (coordinator)")
                    .map_err(crate::repl::output_error)?;
            }
            if let Some(spec) = proposed {
                self.call(
                    Method::POST,
                    "/api/v1/query",
                    Some(&json!({"sql": "SELECT 1", "dry_run": true, "workspace": &spec})),
                )
                .await?;
                if spec.defaults.catalog != self.workspace.defaults.catalog
                    || sql
                        .trim_start()
                        .get(..".workspace".len())
                        .is_some_and(|p| p.eq_ignore_ascii_case(".workspace"))
                {
                    self.sync_active_catalog_from_workspace(&spec);
                }
                self.workspace = spec;
                self.layers = layers;
            }
            return Ok(true);
        }
        Ok(false)
    }

    pub async fn submit(&self, sql: &str) -> exn::Result<JobRef, CliError> {
        self.submit_with_inputs(sql, &crate::sql::InputBindings::default(), None)
            .await
    }

    pub(crate) async fn submit_with_inputs(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
    ) -> exn::Result<JobRef, CliError> {
        self.submit_with_inputs_and_idempotency(sql, inputs, coordinator_id, None)
            .await
    }

    pub(crate) async fn submit_with_inputs_and_idempotency(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> exn::Result<JobRef, CliError> {
        self.submit_detached_with_idempotency(sql, inputs, coordinator_id, idempotency_key)
            .await
            .map(|(mut reference, state)| {
                if let Some(state) = state {
                    reference.coordinator = Some(state);
                }
                reference
            })
    }

    fn prepare_sql_for_active_catalog(&self, sql: &str) -> (String, bool) {
        if self.workspace.defaults.catalog.is_some() {
            return (sql.to_owned(), false);
        }
        let Some(active_db) = self.active_catalog_display() else {
            return (sql.to_owned(), false);
        };
        let mut known_catalogs = self.remote_catalogs.clone();
        for cat in self.workspace.catalogs.keys() {
            known_catalogs.insert(cat.to_ascii_lowercase());
        }
        known_catalogs.insert("memory".to_owned());
        known_catalogs.insert("sample".to_owned());
        let empty_session_tables = std::collections::BTreeSet::new();
        let empty_views = BTreeMap::new();
        let ctx = goose_control::RemoteRewriteContext {
            default_db: Some(active_db.as_str()),
            known_catalogs: &known_catalogs,
            session_tables: &empty_session_tables,
            remote_views: &empty_views,
        };
        let ranges = goose_control::split_sql_statement_ranges(sql);
        if ranges.is_empty() {
            return (sql.to_owned(), false);
        }
        let mut out = sql.to_owned();
        let mut all_applied = true;
        for range in ranges.into_iter().rev() {
            if let Ok(prepared) = goose_control::prepare_remote_sql(&sql[range.clone()], &ctx) {
                all_applied &= prepared.default_db_applied;
                out.replace_range(range, &prepared.sql);
            }
        }
        (out, !all_applied)
    }

    /// Submits without waiting and also returns the durable state ID when the server reports one.
    #[expect(dead_code, reason = "used by unit tests and convenience callers")]
    pub(crate) async fn submit_detached(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
    ) -> exn::Result<(JobRef, Option<String>), CliError> {
        self.submit_detached_with_idempotency(sql, inputs, coordinator_id, None)
            .await
    }

    pub(crate) async fn submit_detached_with_idempotency(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> exn::Result<(JobRef, Option<String>), CliError> {
        let (effective_sql, needs_workspace_default) = self.prepare_sql_for_active_catalog(sql);
        let mut body = json!({"sql": effective_sql, "wait_ms": 0});
        if needs_workspace_default && let Some(active_db) = self.active_catalog_display() {
            let mut ws = self.workspace.clone();
            ws.defaults.catalog = Some(active_db);
            body["workspace"] = json!(ws);
        } else if self.workspace != WorkspaceSpec::default() {
            body["workspace"] = json!(self.workspace);
        }
        if !inputs.is_empty() {
            body["inputs"] = inputs.to_wire_json();
        }
        if let Some(key) = idempotency_key {
            body["idempotency_key"] = json!(key);
        }
        self.submit_body(body, coordinator_id).await
    }

    pub(crate) async fn query_ephemeral(
        &self,
        sql: &str,
        include_workspace: bool,
    ) -> exn::Result<Value, CliError> {
        let mut body = json!({
            "sql": sql,
            "ephemeral": true,
            "max_rows": 10_000,
        });
        if include_workspace && self.workspace != WorkspaceSpec::default() {
            body["workspace"] = json!(self.workspace);
        }
        let mut resp = self
            .call(Method::POST, "/api/v1/query", Some(&body))
            .await?;
        if matches!(resp["state"].as_str(), Some("QUEUED" | "RUNNING")) {
            let job_id = resp["job_id"]
                .as_str()
                .filter(|id| goose_control::jobs::is_valid_job_id(id))
                .ok_or_else(|| CliError::internal("Missing or invalid job ID"))?
                .to_owned();
            let coordinator = resp["next"]["headers"]["X-Goose-Coordinator-Id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let job_ref = JobRef {
                id: job_id.clone(),
                coordinator: coordinator.clone(),
            };
            let _ = self
                .wait_with_progress(&job_ref, 500, None, &mut |_, _, _| {})
                .await?;
            let mut all_rows = Vec::new();
            let mut offset = 0usize;
            loop {
                let page = self
                    .call_on(
                        Method::GET,
                        &format!("/api/v1/jobs/{job_id}/results?offset={offset}&limit=10000"),
                        None,
                        coordinator.as_deref(),
                    )
                    .await?;
                if let Some(rows) = page["rows"].as_array() {
                    all_rows.extend_from_slice(rows);
                }
                match page["next_offset"].as_u64() {
                    Some(next) if page["has_more"].as_bool() == Some(true) => {
                        offset = usize::try_from(next).unwrap_or(usize::MAX);
                    }
                    _ => break,
                }
            }
            return Ok(json!({ "rows": all_rows }));
        }
        if resp["truncated"].as_bool() == Some(true) {
            let mut all_rows = resp["rows"].as_array().cloned().unwrap_or_default();
            let mut next_path = resp["next"]["url"].as_str().map(str::to_owned);
            let coordinator = resp["next"]["headers"]["X-Goose-Coordinator-Id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            while let Some(path) = next_path.take() {
                let page = self
                    .call_on(Method::GET, &path, None, coordinator.as_deref())
                    .await?;
                if let Some(rows) = page["rows"].as_array() {
                    all_rows.extend_from_slice(rows);
                }
                if page["has_more"].as_bool() == Some(true)
                    && let Some(next_offset) = page["next_offset"].as_u64()
                    && let Some((prefix, _)) = path.split_once('?')
                {
                    next_path = Some(format!("{prefix}?offset={next_offset}&limit=10000"));
                }
            }
            resp["rows"] = Value::Array(all_rows);
            resp["truncated"] = json!(false);
        }
        Ok(resp)
    }

    /// Executes an `ephemeral: true` read-only query via `POST /api/v1/query` and decodes the full
    /// typed result stream as `RowVector` batches without polluting `GET /api/v1/jobs` history.
    pub(crate) async fn query_ephemeral_batches_tracked(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator: Option<&str>,
        confirmed_terminal: &mut bool,
    ) -> exn::Result<(goose_ir::Schema, Vec<goose_vector::RowVector>), CliError> {
        *confirmed_terminal = false;
        let (effective_sql, needs_workspace_default) = self.prepare_sql_for_active_catalog(sql);
        let mut body = json!({
            "sql": effective_sql,
            "ephemeral": true,
            "max_rows": 1,
        });
        if needs_workspace_default && let Some(active_db) = self.active_catalog_display() {
            let mut ws = self.workspace.clone();
            ws.defaults.catalog = Some(active_db);
            body["workspace"] = json!(ws);
        } else if self.workspace != WorkspaceSpec::default() {
            body["workspace"] = json!(self.workspace);
        }
        if !inputs.is_empty() {
            body["inputs"] = inputs.to_wire_json();
        }
        if let Some(mode) = self.stage_execution_mode {
            body["stage_execution_mode"] = json!(mode.as_str());
        }
        let resp = match self
            .call_on(Method::POST, "/api/v1/query", Some(&body), coordinator)
            .await
        {
            Ok(resp) => resp,
            Err(err) => {
                if Self::is_definite_pre_creation_rejection(&err)
                    || matches!(
                        err.code,
                        goose_ir::ErrorCode::AuthRequired
                            | goose_ir::ErrorCode::MemoryLimitExceeded
                            | goose_ir::ErrorCode::Cancelled
                            | goose_ir::ErrorCode::Timeout
                            | goose_ir::ErrorCode::Expired
                    )
                {
                    *confirmed_terminal = true;
                }
                return Err(err);
            }
        };
        let job_id = resp["job_id"]
            .as_str()
            .filter(|id| goose_control::jobs::is_valid_job_id(id))
            .ok_or_else(|| CliError::internal("Missing or invalid job ID"))?
            .to_owned();
        let effective_coord = coordinator.map(str::to_owned).or_else(|| {
            resp["next"]["headers"]["X-Goose-Coordinator-Id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
        let job_ref = JobRef {
            id: job_id,
            coordinator: effective_coord.clone(),
        };
        if matches!(resp["state"].as_str(), Some("QUEUED" | "RUNNING")) {
            let _ = self
                .wait_with_progress_tracked(
                    &job_ref,
                    500,
                    None,
                    &mut |_, _, _| {},
                    confirmed_terminal,
                )
                .await?;
        } else {
            *confirmed_terminal = true;
        }
        let stream = self
            .fetch_results(&job_ref, None, effective_coord.as_deref())
            .await?;
        Self::decode_arrow_response(stream).await
    }

    pub(crate) async fn query_page(
        &self,
        sql: &str,
        max_scan_bytes: Option<u64>,
        limit: usize,
    ) -> exn::Result<crate::output::QueryOutput, CliError> {
        let body = json!({"sql":sql,"wait_ms":0,"limits":{"max_scan_bytes":max_scan_bytes}});
        let (job, _) = self.submit_body(body, None).await?;
        let record = self
            .wait_with_progress(&job, 1000, None, &mut |_, _, _| {})
            .await?;
        let (output, ..) = self
            .decode_job_output(&job, Some((0, limit)), record)
            .await?;
        Ok(output)
    }

    async fn submit_body(
        &self,
        mut body: Value,
        coordinator_id: Option<&str>,
    ) -> exn::Result<(JobRef, Option<String>), CliError> {
        if let Some(limit) = self.max_recursion_depth {
            body["limits"]["max_recursion_depth"] = json!(limit);
        }
        if let Some(mode) = self.stage_execution_mode
            && body.get("stage_execution_mode").is_none()
        {
            body["stage_execution_mode"] = json!(mode.as_str());
        }
        if let Some(origin) = &self.job_options.write_origin {
            body["write_origin"] = origin.to_json();
        }
        // A caller-chosen key replaces the key derived for staged uploads.
        if let Some(key) = &self.job_options.idempotency_key {
            body["idempotency_key"] = json!(key);
        }
        let record = self
            .call_on(Method::POST, "/api/v1/jobs", Some(&body), coordinator_id)
            .await?;
        let reference = JobRef {
            id: record["job_id"]
                .as_str()
                .filter(|id| goose_control::jobs::is_valid_job_id(id))
                .ok_or_else(|| CliError::internal("Missing or invalid job ID"))?
                .to_owned(),
            coordinator: record["coordinator_id"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
        };
        let state = record["state_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok((reference, state))
    }

    /// Returns true only when the server definitively rejected job submission before creating a job
    /// (as opposed to a transport, timeout, or 5xx error where server state is unknown).
    pub(crate) fn is_definite_pre_creation_rejection(err: &CliError) -> bool {
        matches!(
            err.code,
            goose_ir::ErrorCode::InvalidRequest
                | goose_ir::ErrorCode::InvalidSql
                | goose_ir::ErrorCode::AccessDenied
                | goose_ir::ErrorCode::TableNotFound
                | goose_ir::ErrorCode::Conflict
                | goose_ir::ErrorCode::QuotaExceeded
        )
    }

    pub(crate) async fn query_timed_with_inputs(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        let mut confirmed_terminal = false;
        self.query_timed_with_inputs_tracked(
            sql,
            inputs,
            coordinator_id,
            None,
            settings,
            out,
            interrupt,
            &mut confirmed_terminal,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal tracked remote query entry point"
    )]
    pub(crate) async fn query_timed_with_inputs_tracked(
        &self,
        sql: &str,
        inputs: &crate::sql::InputBindings,
        coordinator_id: Option<&str>,
        idempotency_key: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
        confirmed_terminal: &mut bool,
    ) -> exn::Result<Option<f64>, CliError> {
        *confirmed_terminal = false;
        let submitted =
            self.submit_with_inputs_and_idempotency(sql, inputs, coordinator_id, idempotency_key);
        tokio::pin!(submitted);
        let Some(interrupt) = interrupt else {
            let reference = match submitted.await {
                Ok(reference) => reference,
                Err(err) => {
                    if Self::is_definite_pre_creation_rejection(&err) {
                        *confirmed_terminal = true;
                    }
                    return Err(err);
                }
            };
            return self
                .render_waited_job_tracked(&reference, Some(sql), settings, out, confirmed_terminal)
                .await;
        };
        let reference = tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                // Reservation can already have reached the server. Give the immediate
                // submission response time to deliver its ID so the job can be cancelled.
                if let Ok(Ok(reference)) = tokio::time::timeout(
                    std::time::Duration::from_secs(2), &mut submitted
                ).await {
                    *confirmed_terminal = self.cancel_interrupted_job(&reference).await;
                }
                exn::bail!(CliError::interrupted());
            }
            response = &mut submitted => match response {
                Ok(reference) => reference,
                Err(err) => {
                    if Self::is_definite_pre_creation_rejection(&err) {
                        *confirmed_terminal = true;
                    }
                    return Err(err);
                }
            },
        };

        tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                *confirmed_terminal = self.cancel_interrupted_job(&reference).await;
                exn::bail!(CliError::interrupted());
            }
            result = self.render_waited_job_tracked(
                &reference,
                Some(sql),
                settings,
                out,
                confirmed_terminal,
            ) => result,
        }
    }

    async fn cancel_interrupted_job(&self, reference: &JobRef) -> bool {
        let path = format!("/api/v1/jobs/{}", reference.id);
        match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.call_on(
                Method::DELETE,
                &path,
                None,
                reference.coordinator.as_deref(),
            ),
        )
        .await
        {
            Ok(Ok(record)) => matches!(
                record["state"].as_str(),
                Some("SUCCEEDED" | "FAILED" | "CANCELLED")
            ),
            _ => false,
        }
    }

    pub(crate) async fn execute_structured(
        &mut self,
        sql: &str,
        cancel: &std::sync::atomic::AtomicBool,
        on_progress: &mut dyn FnMut(&goose_dataframe::ExecutionProgressSnapshot, u64, bool),
    ) -> exn::Result<RemoteStructuredOutcome, CliError> {
        let mut buf = Vec::new();
        if self.edit_workspace(sql, &mut buf).await? {
            return Ok(RemoteStructuredOutcome::Message(
                String::from_utf8_lossy(&buf).into_owned(),
            ));
        }
        if let Some(msg) = self.try_handle_session_command(sql).await? {
            return Ok(RemoteStructuredOutcome::Message(msg));
        }
        if cancel.load(std::sync::atomic::Ordering::Acquire) {
            exn::bail!(CliError::interrupted());
        }
        let reference = self.submit(sql).await?;
        let waited = self
            .wait_with_progress(&reference, 150, Some(cancel), on_progress)
            .await?;
        let (result, _, _, _) = self.decode_job_output(&reference, None, waited).await?;
        Ok(RemoteStructuredOutcome::Output(Box::new(result)))
    }

    /// Names the coordinator in result footers: `flock <name>` for a live local Flock,
    /// otherwise the endpoint host.
    pub(crate) fn display_name(&self) -> String {
        crate::flock::name_for_endpoint(&self.ctx, &self.base)
            .map_or_else(|| self.label().to_owned(), |name| format!("flock {name}"))
    }

    pub(crate) fn label(&self) -> &str {
        self.base
            .split_once("://")
            .map_or(&self.base, |(_, host)| host)
    }

    pub(crate) fn workspace(&self) -> &WorkspaceSpec {
        &self.workspace
    }

    pub(crate) async fn check_connection(&self) -> exn::Result<(), CliError> {
        self.call(Method::GET, "/api/v1/jobs?limit=1", None).await?;
        Ok(())
    }

    pub(crate) async fn check_sql(&self, sql: &str) -> exn::Result<(), CliError> {
        let reference = self.submit(sql).await?;
        self.wait(&reference, false).await?;
        Ok(())
    }
}
