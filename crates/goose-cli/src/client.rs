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

    pub fn snapshot(&self) -> repl::CatalogSnapshot {
        let now_ms = goose_ir::GlobalContext::current().now_unix_millis();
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
                self.remote.call(Method::GET, "/api/v1/tables", None),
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

const COORDINATOR_HEADER: &str = "X-Goose-Coordinator-Id";
const STATE_HEADER: &str = "X-Goose-State-Id";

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

fn check_affinity(
    response: &reqwest::Response,
    coordinator: Option<&str>,
) -> exn::Result<(), CliError> {
    let Some(expected) = coordinator else {
        return Ok(());
    };
    let active_state = response
        .headers()
        .get(STATE_HEADER)
        .filter(|v| !v.is_empty());
    let active_coordinator = response
        .headers()
        .get(COORDINATOR_HEADER)
        .filter(|v| !v.is_empty());
    if active_state.is_some_and(|actual| actual == expected)
        || active_coordinator.is_some_and(|actual| actual == expected)
    {
        return Ok(());
    }
    if let Some(actual) = active_state.or(active_coordinator) {
        let active = actual.to_str().unwrap_or("<non-utf8>");
        exn::bail!(CliError::transport(format!(
            "HTTP 409: Coordinator changed while accessing a job (expected '{expected}', active '{active}'). Re-run the query on the active coordinator or check 'goose flock status'."
        )));
    }
    Ok(())
}

pub(crate) enum RemoteStructuredOutcome {
    Output(Box<crate::output::QueryOutput>),
    Message(String),
}

#[derive(Clone)]
pub struct Remote {
    http: Client,
    base: String,
    token: Option<String>,
    workspace: WorkspaceSpec,
    baseline: WorkspaceSpec,
    layers: crate::workspace::SessionSettings,
    max_recursion_depth: Option<u64>,
    active_catalog: Option<String>,
    active_namespace: Option<String>,
    remote_catalogs: std::collections::BTreeSet<String>,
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
    pub fn from_target(target: &CoordinatorTarget) -> exn::Result<Self, CliError> {
        Self::from_endpoint_and_token(&target.endpoint, target.token.clone())
    }

    pub async fn from_workspace_route(
        endpoint: &str,
        auth_name: Option<&str>,
        spec: &WorkspaceSpec,
        posture: &WorkspacePosture,
    ) -> exn::Result<Self, CliError> {
        let Some(name) = auth_name.filter(|name| *name != "none") else {
            return Self::from_endpoint_and_token(endpoint, None);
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
                Some(crate::config::read_token(&path)?)
            }
            goose_io::iceberg::rest_client::RestCatalogAuth::OAuth2(creds) => {
                Some(fetch_oauth2_token(&creds).await?)
            }
            goose_io::iceberg::rest_client::RestCatalogAuth::SigV4(_) => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Remote catalog auth '{name}' must use type 'bearer' or 'oauth2'"
                )))
            }
        };
        Self::from_endpoint_and_token(endpoint, token)
    }

    pub fn from_endpoint_and_token(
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
            http,
            base: url.as_str().trim_end_matches('/').into(),
            token,
            workspace: WorkspaceSpec::default(),
            baseline: Default::default(),
            layers: Default::default(),
            max_recursion_depth: None,
            active_catalog: None,
            active_namespace: None,
            remote_catalogs: std::collections::BTreeSet::new(),
        })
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
                "/api/v1/workspaces/validate",
                Some(&json!(&next)),
            )
            .await?;
            self.workspace = next;
            self.active_catalog = Some(ws_cat);
            self.active_namespace = namespace;
            return Ok(Some(format!("Active catalog: {target}\n")));
        }
        // Validate against remote catalogs exposed by `/api/v1/tables`.
        let tables = self.call(Method::GET, "/api/v1/tables", None).await?;
        let snapshot = repl::CatalogSnapshot::remote(&tables);
        self.remote_catalogs = snapshot
            .catalogs()
            .iter()
            .map(|cat| cat.to_ascii_lowercase())
            .collect();
        let matched = snapshot
            .catalogs()
            .iter()
            .find(|cat| cat.eq_ignore_ascii_case(&database))
            .cloned();
        let Some(canonical_cat) = matched else {
            let avail: Vec<&str> = snapshot.catalogs().iter().map(String::as_str).collect();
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

    pub(crate) async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> exn::Result<Value, CliError> {
        self.call_on(method, path, body, None).await
    }

    pub async fn call_on(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        coordinator: Option<&str>,
    ) -> exn::Result<Value, CliError> {
        let job_path = path
            .split('?')
            .next()
            .and_then(|p| p.strip_prefix("/api/v1/jobs/"))
            .filter(|_| method == Method::GET);
        let status_id = job_path.filter(|id| goose_control::jobs::is_valid_job_id(id));
        let results = job_path
            .and_then(|p| p.strip_suffix("/results"))
            .is_some_and(goose_control::jobs::is_valid_job_id);
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(b) = body {
            req = req.json(b);
        }
        self.send(req, coordinator, status_id, results).await
    }

    pub(crate) async fn upload(
        &self,
        file: std::fs::File,
        format: &str,
        coordinator: Option<&str>,
    ) -> exn::Result<(String, String), CliError> {
        // Uploads can legitimately outlive the control client's response deadline.
        let http = goose_io::build_http_client(|| {
            Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(15))
        })
        .map_err(|e| request_error(&self.base, e))?;
        let req = http
            .post(format!("{}/api/v1/uploads?format={format}", self.base))
            .body(tokio::fs::File::from_std(file));
        let record = self.send(req, coordinator, None, false).await?;
        let id = record["upload_id"]
            .as_str()
            .filter(|id| id.starts_with("upl_") && goose_control::jobs::is_valid_job_id(id))
            .ok_or_else(|| CliError::transport("Invalid upload ID"))?;
        let owner = record["coordinator_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CliError::transport("Missing upload coordinator"))?;
        Ok((id.into(), owner.into()))
    }

    async fn send(
        &self,
        mut req: reqwest::RequestBuilder,
        coordinator: Option<&str>,
        status_id: Option<&str>,
        results: bool,
    ) -> exn::Result<Value, CliError> {
        if let Some(coordinator) = coordinator {
            req = req.header(COORDINATOR_HEADER, coordinator);
        }
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        // Only job status GETs can be replayed. Keep affinity and authentication
        // on every attempt and surface the final response through the normal parser.
        if let Some(id) = status_id {
            for retry in 0..3 {
                let Some(attempt) = req.try_clone() else {
                    break;
                };
                if let Some(record) = self
                    .send_once(attempt, coordinator, Some(id), results, true)
                    .await?
                {
                    return Ok(record);
                }
                Self::poll_delay(retry).await;
            }
        }
        Ok(self
            .send_once(req, coordinator, status_id, results, false)
            .await?
            .expect("final attempt cannot request a retry"))
    }

    async fn send_once(
        &self,
        req: reqwest::RequestBuilder,
        coordinator: Option<&str>,
        status_id: Option<&str>,
        results: bool,
        retry: bool,
    ) -> exn::Result<Option<Value>, CliError> {
        let mut response = match req.send().await {
            Err(e) if retry && (e.is_timeout() || e.is_connect() || e.is_request()) => {
                return Ok(None);
            }
            Err(e) => return Err(request_error(&self.base, e).into()),
            Ok(response) => response,
        };
        let status = response.status();
        if retry && status.is_server_error() {
            return Ok(None);
        }
        if status != reqwest::StatusCode::OK || (status_id.is_none() && !results) {
            check_affinity(&response, coordinator)?;
        }
        let limit = if status.is_success() {
            64 * 1024 * 1024
        } else {
            16 * 1024
        };
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if chunk.len() <= limit - body.len() => {
                    body.extend_from_slice(&chunk)
                }
                Ok(Some(chunk)) if !status.is_success() => {
                    body.extend_from_slice(&chunk[..limit - body.len()]);
                    break;
                }
                Ok(Some(_)) => exn::bail!(CliError::transport(
                    "Coordinator response exceeds the size limit"
                )),
                Ok(None) => break,
                Err(_) if !status.is_success() => break,
                Err(_) if retry => return Ok(None),
                Err(error) => {
                    return Err(request_error(&self.base, error).into());
                }
            }
        }
        let json = serde_json::from_slice::<Value>(&body);
        if !status.is_success() {
            return Err(parse_http_error(status, &body, None).into());
        }
        if body.is_empty() && status.as_u16() == 204 {
            return Ok(Some(Value::Null));
        }
        let record = json
            .map_err(|_| CliError::transport(format!("Invalid JSON response (HTTP {status})")))?;
        if let Some(id) = status_id
            && record["job_id"].as_str() != Some(id)
        {
            exn::bail!(CliError::transport(
                "Unexpected job ID from the coordinator"
            ));
        }
        Ok(Some(record))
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
        loop {
            if cancel.is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire)) {
                self.cancel_interrupted_job(reference).await;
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
                    on_progress(&Self::scan_progress(&j["progress"]), 0, true);
                    return Ok(j);
                }
                Some(state @ ("FAILED" | "CANCELLED")) => {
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

    async fn poll_delay(retry: u32) {
        tokio::time::sleep(std::time::Duration::from_millis(100 << retry)).await;
    }

    pub async fn wait(&self, reference: &JobRef, color: bool) -> exn::Result<Value, CliError> {
        let mut progress = repl::ProgressLine::new(color);
        let wait_ms = if progress.enabled() { 150 } else { 1000 };
        let record = self
            .wait_with_progress(reference, wait_ms, None, &mut |snap, workers, done| {
                if progress.enabled() {
                    if done {
                        progress.finish(snap);
                    } else {
                        progress.update_remote(snap, workers);
                    }
                }
            })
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
        self.run_query(sql, settings, out, interrupt).await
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
            sql,
            current,
            &self.baseline,
            &mut layers,
            WorkspacePosture::RemoteUntrusted,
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
                && current.defaults.stage_execution_mode.is_none()
            {
                let validated = self
                    .call(
                        Method::POST,
                        "/api/v1/workspaces/validate",
                        Some(&json!(current)),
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
                    "/api/v1/workspaces/validate",
                    Some(&json!(&spec)),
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
        self.submit_with_inputs(sql, &std::collections::BTreeMap::new(), None)
            .await
    }

    pub(crate) async fn submit_with_inputs(
        &self,
        sql: &str,
        inputs: &std::collections::BTreeMap<String, String>,
        coordinator_id: Option<&str>,
    ) -> exn::Result<JobRef, CliError> {
        self.submit_detached(sql, inputs, coordinator_id)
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
        let empty_views = std::collections::BTreeMap::new();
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
    pub(crate) async fn submit_detached(
        &self,
        sql: &str,
        inputs: &std::collections::BTreeMap<String, String>,
        coordinator_id: Option<&str>,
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
            body["inputs"] = json!(inputs);
        }
        self.submit_body(body, coordinator_id).await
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

    /// Waits for a job and reads its whole retained result, refusing streams over `max_bytes`.
    pub(crate) async fn download(
        &self,
        reference: &JobRef,
        max_bytes: u64,
    ) -> exn::Result<(Value, goose_ir::Schema, Vec<goose_vector::RowVector>), CliError> {
        let record = self.wait(reference, false).await?;
        let coordinator = reference
            .coordinator
            .as_deref()
            .or_else(|| record["state_id"].as_str().filter(|s| !s.is_empty()))
            .or_else(|| record["coordinator_id"].as_str().filter(|s| !s.is_empty()));
        let mut response = self.fetch_results(reference, None, coordinator).await?;
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?
        {
            if body.len() as u64 + chunk.len() as u64 > max_bytes {
                exn::bail!(CliError::invalid_arg(format!(
                    "Job result exceeds the local cache budget of {max_bytes} bytes. Aggregate or add LIMIT on the coordinator, or raise --cache-disk."
                )));
            }
            body.extend_from_slice(&chunk);
        }
        // The body is already bounded by the cache budget; decode it in place.
        let (schema, batches) =
            goose_io::arrow_ipc::decode_batches_from_arrow_ipc(io::Cursor::new(body))
                .map_err(CliError::from_io)?;
        Ok((record, schema, batches))
    }

    pub(crate) async fn query_timed_with_inputs(
        &self,
        sql: &str,
        inputs: &std::collections::BTreeMap<String, String>,
        coordinator_id: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        let submitted = self.submit_with_inputs(sql, inputs, coordinator_id);
        tokio::pin!(submitted);
        let Some(interrupt) = interrupt else {
            let reference = submitted.await?;
            return self
                .render_waited_job(&reference, Some(sql), settings, out)
                .await;
        };
        let reference = tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                if let Ok(Ok(reference)) = tokio::time::timeout(
                    std::time::Duration::from_secs(2), &mut submitted
                ).await {
                    self.cancel_interrupted_job(&reference).await;
                }
                exn::bail!(CliError::interrupted());
            }
            response = &mut submitted => response?,
        };

        tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                self.cancel_interrupted_job(&reference).await;
                exn::bail!(CliError::interrupted());
            }
            result = self.render_waited_job(&reference, Some(sql), settings, out) => result,
        }
    }

    async fn run_query(
        &self,
        sql: &str,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
        interrupt: Option<&mut repl::Interrupt>,
    ) -> exn::Result<Option<f64>, CliError> {
        let submitted = self.submit(sql);
        tokio::pin!(submitted);
        let Some(interrupt) = interrupt else {
            let reference = submitted.await?;
            return self
                .render_waited_job(&reference, Some(sql), settings, out)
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
                    self.cancel_interrupted_job(&reference).await;
                }
                exn::bail!(CliError::interrupted());
            }
            response = &mut submitted => response?,
        };

        tokio::select! {
            biased;
            received = interrupt.recv() => {
                received?;
                self.cancel_interrupted_job(&reference).await;
                exn::bail!(CliError::interrupted());
            }
            result = self.render_waited_job(&reference, Some(sql), settings, out) => result,
        }
    }

    async fn cancel_interrupted_job(&self, reference: &JobRef) {
        let path = format!("/api/v1/jobs/{}", reference.id);
        let _ = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            self.call_on(
                Method::DELETE,
                &path,
                None,
                reference.coordinator.as_deref(),
            ),
        )
        .await;
    }

    pub(crate) async fn render_waited_job(
        &self,
        reference: &JobRef,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        self.render_job_results(reference, None, submitted_sql, settings, out)
            .await
    }

    pub(crate) async fn render_preview(
        &self,
        reference: &JobRef,
        offset: usize,
        limit: usize,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        self.render_job_results(reference, Some((offset, limit)), None, settings, out)
            .await
    }

    pub async fn fetch_results(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        coordinator: Option<&str>,
    ) -> exn::Result<reqwest::Response, CliError> {
        let url = match page {
            Some((offset, limit)) => format!(
                "{}/api/v1/jobs/{}/results?offset={offset}&limit={limit}",
                self.base, reference.id
            ),
            None => format!("{}/api/v1/jobs/{}/results", self.base, reference.id),
        };
        let mut request = self
            .http
            .get(url)
            .header("Accept", "application/vnd.apache.arrow.stream");
        if let Some(id) = coordinator {
            request = request.header(COORDINATOR_HEADER, id);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let mut response = request
            .send()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?;
        if response.status() != reqwest::StatusCode::OK {
            check_affinity(&response, coordinator)?;
        }
        if !response.status().is_success() {
            let status = response.status();
            let mut err_body = Vec::new();
            while let Ok(Some(chunk)) = response.chunk().await {
                let remaining = (64 * 1024usize).saturating_sub(err_body.len());
                if remaining == 0 {
                    break;
                }
                err_body.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
            }
            let fallback = if status == reqwest::StatusCode::GONE {
                "Job results expired"
            } else {
                "Cannot fetch job results"
            };
            let mut err = parse_http_error(status, &err_body, Some(fallback));
            if status == reqwest::StatusCode::GONE && !err.message.contains("Job results expired") {
                err.message = format!("Job results expired ({})", err.message);
            }
            return Err(err.into());
        }
        Ok(response)
    }

    async fn decode_job_output(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        waited: Value,
    ) -> exn::Result<(crate::output::QueryOutput, usize, String, String), CliError> {
        let waited_state = waited["state_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut job: goose_control::JobRecord = serde_json::from_value(waited)
            .map_err(|e| CliError::transport(format!("Invalid job metadata: {e}")))?;
        let coordinator = reference
            .coordinator
            .as_deref()
            .or(waited_state.as_deref())
            .or_else(|| (!job.coordinator_id.is_empty()).then_some(job.coordinator_id.as_str()));
        let mut response = self.fetch_results(reference, page, coordinator).await?;
        // Bridge the asynchronous HTTP body to the blocking Arrow reader with bounded backpressure.
        let bridge = std::sync::Arc::new(BodyBridge::new(2));
        let reader_bridge = std::sync::Arc::clone(&bridge);
        struct CloseOnDrop(std::sync::Arc<BodyBridge>);
        impl Drop for CloseOnDrop {
            fn drop(&mut self) {
                self.0.close();
            }
        }
        let producer = CloseOnDrop(bridge.clone());
        let decode = tokio::task::spawn_blocking(move || {
            let _guard = CloseOnDrop(std::sync::Arc::clone(&reader_bridge));
            goose_io::arrow_ipc::decode_batches_from_arrow_ipc(BodyReader {
                bridge: reader_bridge,
                chunk: std::io::Cursor::new(Vec::new()),
            })
        });
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| CliError::transport(e.without_url().to_string()))?
        {
            if !bridge.push(chunk.to_vec()).await {
                break;
            }
        }
        drop(producer);
        let (schema, batches) = decode
            .await
            .map_err(|e| CliError::internal(e.to_string()))?
            .map_err(CliError::from_io)?;
        let total_job_rows = job.total_rows;
        let job_coordinator = job.coordinator_id.clone();
        let stored_sql = std::mem::take(&mut job.sql);
        let result = crate::output::QueryOutput::from(job.into_query_response(schema, batches));
        Ok((result, total_job_rows, job_coordinator, stored_sql))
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

    async fn render_job_results(
        &self,
        reference: &JobRef,
        page: Option<(usize, usize)>,
        submitted_sql: Option<&str>,
        settings: &repl::ReplSettings,
        out: &mut dyn Write,
    ) -> exn::Result<Option<f64>, CliError> {
        let waited = self.wait(reference, settings.editor.color).await?;
        let (result, total_job_rows, job_coordinator, stored_sql) =
            self.decode_job_output(reference, page, waited).await?;
        if let Some((offset, limit)) = page
            && settings.render.format == crate::cli::OutputFormat::Json
        {
            let (cols, rows, returned_rows, _) =
                goose_control::batches_to_json_rows(&result.schema, &result.batches, usize::MAX);
            let has_more = offset.saturating_add(returned_rows) < total_job_rows;
            let payload = serde_json::json!({
                "job_id": reference.id,
                "coordinator_id": job_coordinator,
                "offset": offset,
                "limit": limit,
                "returned_rows": returned_rows,
                "total_rows": returned_rows,
                "total_job_rows": total_job_rows,
                "has_more": has_more,
                "wall_ms": result.wall_ms,
                "columns": cols,
                "rows": rows,
            });
            writeln!(
                out,
                "{}",
                serde_json::to_string_pretty(&payload)
                    .map_err(|e| CliError::internal(e.to_string()))?
            )
            .map_err(repl::output_error)?;
            return Ok(Some(result.wall_ms));
        }
        settings
            .render
            .render_and_export(
                &result,
                submitted_sql.unwrap_or(&stored_sql),
                settings.profile,
                Some((out, settings.explain)),
            )
            .map_err(repl::output_error)?;
        Ok(Some(result.wall_ms))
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

type BodyQueue = (
    std::collections::VecDeque<(Vec<u8>, asyncband::semaphore::OwnedSemaphorePermit)>,
    bool,
);

struct BodyBridge {
    slots: std::sync::Arc<asyncband::semaphore::Semaphore>,
    closed: asyncband::event::ManualResetEvent,
    queue: parking_lot::Mutex<BodyQueue>,
    ready: parking_lot::Condvar,
}

impl BodyBridge {
    fn new(capacity: usize) -> Self {
        Self {
            slots: std::sync::Arc::new(asyncband::semaphore::Semaphore::new(capacity)),
            closed: asyncband::event::ManualResetEvent::new(),
            queue: parking_lot::Mutex::new((std::collections::VecDeque::new(), false)),
            ready: parking_lot::Condvar::new(),
        }
    }

    async fn push(&self, chunk: Vec<u8>) -> bool {
        let permit = tokio::select! {
            biased;
            () = self.closed.wait() => return false,
            p = std::sync::Arc::clone(&self.slots).acquire_owned(1) => p,
        };
        let mut guard = self.queue.lock();
        if guard.1 {
            return false;
        }
        guard.0.push_back((chunk, permit));
        drop(guard);
        self.ready.notify_one();
        true
    }

    fn close(&self) {
        self.queue.lock().1 = true;
        self.closed.set();
        self.ready.notify_all();
    }

    fn pop_blocking(&self) -> Option<Vec<u8>> {
        let mut guard = self.queue.lock();
        loop {
            if let Some((chunk, permit)) = guard.0.pop_front() {
                drop(guard);
                drop(permit);
                return Some(chunk);
            }
            if guard.1 {
                return None;
            }
            self.ready.wait(&mut guard);
        }
    }
}

struct BodyReader {
    bridge: std::sync::Arc<BodyBridge>,
    chunk: std::io::Cursor<Vec<u8>>,
}
impl io::Read for BodyReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let n = self.chunk.read(buf)?;
            if n > 0 {
                return Ok(n);
            }
            let Some(chunk) = self.bridge.pop_blocking() else {
                return Ok(0);
            };
            self.chunk = std::io::Cursor::new(chunk);
        }
    }
}

fn request_error(base: &str, error: reqwest::Error) -> CliError {
    use std::error::Error as _;

    let endpoint = goose_io::redact_uri(base);
    let is_connect = error.is_connect();
    let is_timeout = error.is_timeout();
    let mut cause = None;
    let mut current = error.source();
    while let Some(source) = current {
        cause = Some(source.to_string());
        current = source.source();
    }
    let summary = error.without_url().to_string();
    let detail = match cause {
        Some(root) if !root.is_empty() => format!("{summary}: {root}"),
        _ => summary,
    };
    if is_connect {
        CliError::transport(format!("Cannot connect to {endpoint}: {detail}"))
    } else if is_timeout {
        CliError::transport(format!("Request to {endpoint} timed out: {detail}"))
    } else {
        CliError::transport(format!("Request to {endpoint} failed: {detail}"))
    }
}

pub fn parse_http_error(
    status: reqwest::StatusCode,
    body: &[u8],
    fallback: Option<&str>,
) -> CliError {
    const MAX_HTTP_ERROR_SNIPPET_CHARS: usize = 2048;
    let parsed = serde_json::from_slice::<Value>(body).ok();
    let code = parsed.as_ref().and_then(|value| {
        value["error"]["code"]
            .as_str()
            .or_else(|| value["error_code"].as_str())
    });
    let detail = parsed.as_ref().and_then(|value| {
        value["error"]["message"]
            .as_str()
            .or_else(|| value["error"].as_str())
    });
    let raw = String::from_utf8_lossy(body);
    let detail = detail.unwrap_or(raw.trim());
    let detail = goose_io::redact_uri_in_text(detail);
    let snippet: String = detail
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_HTTP_ERROR_SNIPPET_CHARS)
        .collect();
    let message = if !snippet.is_empty() {
        format!("HTTP {status}: {snippet}")
    } else if let Some(fallback) = fallback {
        fallback.to_owned()
    } else {
        format!("HTTP {status}")
    };
    let mut err = CliError::from_code_or_status(code, status.as_u16(), message);
    if status.as_u16() == 403 && snippet.contains("Local path is outside the configured roots") {
        err.message.push_str("\nHint: file paths inside remote SQL resolve on the server; bind local files with '--input <name>=<local_path>' or run 'goose copy <local_path> <target_table>'.");
    }
    if let Some(body) = parsed.as_ref() {
        err = err.with_remote_location(body).with_remote_detail(body);
    }
    err
}

fn percent_encode_form(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                use std::fmt::Write as _;
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

async fn fetch_oauth2_token(
    creds: &goose_io::iceberg::rest_client::OAuthClientCredentials,
) -> exn::Result<String, CliError> {
    let token_url = creds
        .token_endpoint
        .as_deref()
        .ok_or_else(|| CliError::invalid_arg("OAuth2 auth requires token_url"))?;
    let mut form = format!(
        "grant_type=client_credentials&client_id={}&client_secret={}",
        percent_encode_form(&creds.client_id),
        percent_encode_form(&creds.client_secret)
    );
    if let Some(scope) = creds.scope.as_deref() {
        form.push_str("&scope=");
        form.push_str(&percent_encode_form(scope));
    }
    if let Some(audience) = creds.audience.as_deref() {
        form.push_str("&audience=");
        form.push_str(&percent_encode_form(audience));
    }
    let http = goose_io::build_http_client(|| {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(15))
            .read_timeout(std::time::Duration::from_secs(30))
    })
    .map_err(|e| CliError::transport(format!("Could not create HTTP client: {e}")))?;
    let response = http
        .post(token_url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form)
        .send()
        .await
        .map_err(|e| CliError::transport(format!("OAuth2 token request failed: {e}")))?;
    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(|e| CliError::transport(format!("Could not read OAuth2 response: {e}")))?;
    if !status.is_success() {
        exn::bail!(parse_http_error(
            status,
            &body,
            Some("OAuth2 token request failed")
        ));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|e| CliError::transport(format!("Invalid OAuth2 token response: {e}")))?;
    parsed
        .get("access_token")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| CliError::transport("OAuth2 token response missing access_token").into())
}
