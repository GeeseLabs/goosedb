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

//! One client connection: startup, authentication and the simple and extended query flows.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown::ShutdownWatch;
use serde_json::Value;
use serde_json::json;
use tokio::net::TcpStream;

use super::ActiveCommand;
use super::CancelKey;
use super::Registration;
use super::Shared;
use super::cancel_job;
use super::commands::Command;
use super::commands::Probe;
use super::commands::Settings;
use super::commands::TRANSACTION_READ_ONLY;
use super::protocol::Fault;
use super::protocol::Formats;
use super::protocol::MAX_FRAME_BYTES;
use super::protocol::Message;
use super::protocol::PgError;
use super::protocol::Wire;
use super::protocol::put_message;
use super::protocol::put_text;
use super::types;
use super::types::Column;
use crate::ControlError;
use crate::ControlPlane;
use crate::JobRecord;
use crate::JobRequest;
use crate::JobState;
use crate::http_protocol::spawn_checked;
use crate::http_server::http_timeout;
use crate::http_server::jobs::failed_job_error;
use crate::http_server::jobs::spawn_chunk_producer;
use crate::jobs::PageError;
use crate::jobs::live::ResultChunk;

const PROTOCOL_3_0: i32 = 3 << 16;
const CANCEL_REQUEST: i32 = 80_877_102;
const SSL_REQUEST: i32 = 80_877_103;
const GSS_REQUEST: i32 = 80_877_104;
const MAX_PASSWORD_BYTES: usize = 64 << 10;
/// Statements or portals one session may keep.
const MAX_PREPARED: usize = 1024;
/// SQL text and parameter values one session may keep.
const MAX_RETAINED_BYTES: usize = 32 << 20;
const ROW_CHUNK_BYTES: usize = 64 << 10;
const JOB_POLL: Duration = Duration::from_secs(30);

pub(super) async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<Shared>,
    shutdown: ShutdownWatch,
) {
    let mut wire = Wire::new(stream);
    let startup = http_timeout(connect(&mut wire, &shared, peer))
        .await
        .unwrap_or_else(|_| Err(PgError::new("08006", "Connection startup timed out").into()));
    let outcome = match startup {
        Ok(None) => return,
        Ok(Some(client)) => match shared.sessions.clone().try_acquire_owned(1) {
            Some(_permit) => {
                let mut session = Session::new(&mut wire, &shared, client);
                session.run(&shutdown).await
            }
            None => Err(PgError::new("53300", "Too many client connections").into()),
        },
        Err(fault) => Err(fault),
    };
    match outcome {
        Ok(()) => {}
        Err(Fault::Io(e)) => log::debug!("PostgreSQL connection from {peer} ended: {e}"),
        Err(Fault::Error(err) | Fault::Fatal(err)) => {
            wire.error(&err, true);
            wire.close().await;
        }
    }
}

struct Client {
    user: String,
    database: String,
    settings: Settings,
    /// The `Authorization` header value equivalent to the password.
    bearer: Option<String>,
}

/// Negotiates the protocol and authenticates. Returns `None` after a cancel request.
async fn connect(
    wire: &mut Wire,
    shared: &Shared,
    peer: SocketAddr,
) -> Result<Option<Client>, Fault> {
    let mut refused = Vec::new();
    let (version, mut packet) = loop {
        let mut packet = wire.startup().await?;
        match packet.int32()? {
            code @ (SSL_REQUEST | GSS_REQUEST) if !refused.contains(&code) => {
                refused.push(code);
                wire.raw(b"N");
                wire.flush().await?;
            }
            CANCEL_REQUEST => {
                let key = CancelKey {
                    pid: packet.int32()?,
                    secret: packet.int32()?,
                };
                shared.cancel(key).await;
                return Ok(None);
            }
            version if version >> 16 == PROTOCOL_3_0 >> 16 => break (version, packet),
            _ => return Err(PgError::new("0A000", "Expected protocol version 3.0").into()),
        }
    };

    let mut user = String::new();
    let mut database = String::new();
    let mut settings = Settings::default();
    let mut unknown = Vec::new();
    loop {
        let name = packet.text()?;
        if name.is_empty() {
            break;
        }
        let value = packet.text()?;
        match name.as_str() {
            "user" => user = value,
            "database" => database = value,
            "options" => {
                for (name, value) in option_settings(&value) {
                    settings.set(name, Some(value))?;
                }
            }
            "replication" if !matches!(value.as_str(), "false" | "off" | "no" | "0") => {
                return Err(PgError::new("0A000", "Replication is not supported").into());
            }
            _ if name.starts_with("_pq_.") => unknown.push(name),
            _ => {
                settings.set(&name, Some(&value))?;
            }
        }
    }
    if user.is_empty() {
        return Err(PgError::new("28000", "Startup requires a user name").into());
    }
    if database.is_empty() {
        database.clone_from(&user);
    }
    if version != PROTOCOL_3_0 || !unknown.is_empty() {
        wire.send(b'v', |out| {
            out.extend_from_slice(&PROTOCOL_3_0.to_be_bytes());
            out.extend_from_slice(&(unknown.len() as i32).to_be_bytes());
            for name in &unknown {
                put_text(out, name);
            }
        });
    }

    let mut bearer = None;
    if shared.control.auth_state().requires_auth() {
        wire.send(b'R', |out| out.extend_from_slice(&3_i32.to_be_bytes()));
        wire.flush().await?;
        let (kind, mut message) = wire.message(MAX_PASSWORD_BYTES).await?;
        if kind != b'p' {
            return Err(PgError::protocol("Expected a password message").into());
        }
        bearer = Some(format!("Bearer {}", message.text()?));
    }
    // The user name is not checked: the token alone identifies the principal.
    if let Err(err) = authorize(&shared.control, bearer.as_deref()).await {
        let source = peer.ip().to_string();
        log::warn!("pg_auth_denied source={source}");
        goose_io::execution_log::warning("pg_auth_denied", || json!({"source": source}));
        return Err(err.into());
    }
    Ok(Some(Client {
        user,
        database,
        settings,
        bearer,
    }))
}

/// Settings given as `-c name=value` or `--name=value` in the startup `options`.
fn option_settings(options: &str) -> impl Iterator<Item = (&str, &str)> {
    options.split_whitespace().filter_map(|word| {
        word.strip_prefix("--")
            .or_else(|| word.strip_prefix("-c"))
            .unwrap_or(word)
            .split_once('=')
    })
}

/// Verifies the credential against the current server configuration and returns a control
/// plane scoped to its principal and tenant.
async fn authorize(control: &ControlPlane, bearer: Option<&str>) -> Result<ControlPlane, PgError> {
    let plane = control.request_snapshot();
    let auth = plane.auth_state();
    let Some((mut principal, caller)) = auth.caller(bearer).await else {
        return Err(PgError::new("28P01", "Password authentication failed"));
    };
    if !["query:read", "query:maintain", "query:write"]
        .iter()
        .any(|scope| principal.scopes.contains(*scope))
    {
        return Err(PgError::new(
            "42501",
            "Requires query:read, query:maintain, or query:write",
        ));
    }
    let tenant = if auth.requires_auth() {
        crate::parse_tenant(Some(&principal.tenant)).map_err(|e| PgError::from(&e))?
    } else {
        plane.tenant()
    };
    plane.apply_workspace_quota(&mut principal);
    principal.tenant = tenant.id().into();
    let mut scoped = plane.with_tenant(tenant);
    scoped.caller = caller;
    scoped.principal = Arc::new(principal);
    Ok(scoped)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Transaction {
    Idle,
    Open,
    Failed,
}

#[derive(Clone)]
enum Statement {
    Empty,
    Session(Command),
    Query,
}

#[derive(Clone)]
struct Prepared {
    statement: Statement,
    sql: Arc<str>,
    /// Types declared by the client, where 0 leaves the type open.
    declared: Vec<u32>,
    parameters: Vec<u32>,
    /// Result columns once described; empty for a statement that returns no rows.
    described: Option<Arc<Vec<Column>>>,
    /// The client was told the parameter types, so they no longer change.
    announced: bool,
}

struct Portal {
    prepared: Prepared,
    values: BTreeMap<String, Value>,
    value_bytes: usize,
    formats: Formats,
    results: Option<Results>,
}

/// A finished job whose rows are sent by one or more Execute messages.
struct Results {
    job: JobRecord,
    /// Absent for a statement that changes data.
    columns: Option<Vec<Column>>,
    tag: String,
    sent: usize,
}

struct Session<'a> {
    wire: &'a mut Wire,
    shared: &'a Arc<Shared>,
    client: Client,
    registration: Registration,
    transaction: Transaction,
    read_only_transaction: bool,
    /// Session settings without the active SET LOCAL overrides.
    persistent: Option<Settings>,
    savepoints: Vec<(String, Settings, Option<Settings>)>,
    /// Authorization for the current request, dropped when the session becomes ready.
    plane: Option<ControlPlane>,
    /// Connection-level monotonic session sandbox (never relaxed by ROLLBACK/RESET/DISCARD).
    sandbox: goose_dataframe::context::SessionSandbox,
    statements: HashMap<String, Prepared>,
    portals: HashMap<String, Portal>,
    /// Extended-protocol messages are ignored after an error until the next Sync.
    skip_to_sync: bool,
}

impl<'a> Session<'a> {
    fn new(wire: &'a mut Wire, shared: &'a Arc<Shared>, client: Client) -> Self {
        Self {
            wire,
            shared,
            client,
            registration: shared.register(),
            transaction: Transaction::Idle,
            read_only_transaction: false,
            persistent: None,
            savepoints: Vec::new(),
            plane: None,
            sandbox: goose_dataframe::context::SessionSandbox::default(),
            statements: HashMap::new(),
            portals: HashMap::new(),
            skip_to_sync: false,
        }
    }

    async fn run(&mut self, shutdown: &ShutdownWatch) -> Result<(), Fault> {
        self.wire
            .send(b'R', |out| out.extend_from_slice(&0_i32.to_be_bytes()));
        for (name, value) in self.client.settings.reported() {
            self.wire.parameter_status(name, value);
        }
        let key = self.registration.key;
        self.wire.send(b'K', |out| {
            out.extend_from_slice(&key.pid.to_be_bytes());
            out.extend_from_slice(&key.secret.to_be_bytes());
        });
        self.ready();
        loop {
            self.wire.flush_before_read().await?;
            tokio::select! {
                biased;
                _ = shutdown.shutdown_requested() => {
                    return Err(PgError::new("57P01", "The server is shutting down").into());
                }
                ready = self.wire.ready() => ready?,
            }
            let (kind, message) = self.wire.message(MAX_FRAME_BYTES).await?;
            if kind == b'X' {
                self.wire.flush().await?;
                return Ok(());
            }
            if self.skip_to_sync && kind != b'S' {
                continue;
            }
            // Shutdown and idle exit wait for this request and its results.
            let _request = self.shared.control.job_requests.begin();
            let outcome = self.dispatch(kind, message).await;
            if let Err(fault) = outcome {
                let Fault::Error(err) = fault else {
                    return Err(fault);
                };
                self.wire.error(&err, false);
                if self.transaction == Transaction::Open {
                    self.transaction = Transaction::Failed;
                }
                self.skip_to_sync = kind != b'Q';
            }
            if matches!(kind, b'Q' | b'S') {
                self.ready();
            }
            // The guard must cover the final bytes of the response.
            self.wire.flush_before_read().await?;
        }
    }

    fn ready(&mut self) {
        self.skip_to_sync = false;
        self.plane = None;
        let status = match self.transaction {
            Transaction::Idle => {
                self.portals.clear();
                b'I'
            }
            Transaction::Open => b'T',
            Transaction::Failed => b'E',
        };
        self.wire.send(b'Z', |out| out.push(status));
    }

    async fn dispatch(&mut self, kind: u8, mut message: Message) -> Result<(), Fault> {
        match kind {
            b'Q' => {
                let sql = message.text()?;
                self.simple_query(&sql).await
            }
            b'P' => self.parse(message),
            b'B' => self.bind(message).await,
            b'D' => self.describe(message).await,
            b'E' => {
                let name = message.text()?;
                let limit = usize::try_from(message.int32()?).unwrap_or(0);
                self.execute(&name, limit).await
            }
            b'C' => {
                let (target, name) = (message.byte()?, message.text()?);
                match target {
                    b'S' => drop(self.statements.remove(&name)),
                    b'P' => drop(self.portals.remove(&name)),
                    _ => return Err(PgError::protocol("Invalid Close target").into()),
                }
                self.wire.send(b'3', |_| {});
                Ok(())
            }
            b'H' => Ok(self.wire.flush().await?),
            b'S' => Ok(()),
            // Leftovers of a COPY the client believed to be in progress.
            b'd' | b'c' | b'f' => Ok(()),
            _ => Err(Fault::Fatal(PgError::protocol(format!(
                "Unsupported message type 0x{kind:02x}"
            )))),
        }
    }

    async fn simple_query(&mut self, sql: &str) -> Result<(), Fault> {
        self.statements.remove("");
        self.portals.remove("");
        let ranges = goose_sql::split_sql_statement_ranges(sql);
        if ranges.is_empty() {
            self.wire.send(b'I', |_| {});
        }
        // Statements run and commit one at a time; an error skips the rest.
        for range in ranges {
            let start = range.start;
            self.simple_statement(&sql[range])
                .await
                .map_err(|fault| fault.locate(sql, start))?;
        }
        Ok(())
    }

    async fn simple_statement(&mut self, sql: &str) -> Result<(), Fault> {
        let command = Command::parse(sql);
        self.check_transaction(command.as_ref())?;
        let formats = Formats::default();
        if let Some(command) = command {
            let columns: Vec<Column> = command.columns().into_iter().map(Column::text).collect();
            if !columns.is_empty() {
                self.wire.row_description(&columns, &formats);
            }
            return self.session_command(&command);
        }
        let active = self.registration.begin();
        let mut results = self.submit(&active, sql, BTreeMap::new()).await?;
        if let Some(columns) = &results.columns {
            self.wire.row_description(columns, &formats);
        }
        self.send_results(&active, &mut results, 0, &formats).await
    }

    fn check_transaction(&self, command: Option<&Command>) -> Result<(), PgError> {
        if self.transaction == Transaction::Failed
            && !matches!(
                command,
                Some(Command::Commit | Command::Rollback | Command::RollbackTo(_))
            )
        {
            return Err(PgError::new(
                "25P02",
                "The transaction failed; statements are ignored until ROLLBACK",
            ));
        }
        Ok(())
    }

    fn end_transaction(&mut self) {
        if let Some(settings) = self.persistent.take() {
            self.restore_settings(settings);
        }
        self.transaction = Transaction::Idle;
        self.read_only_transaction = false;
        self.savepoints.clear();
        self.portals.clear();
    }

    fn savepoint(&self, name: &str) -> Result<usize, PgError> {
        self.savepoints
            .iter()
            .rposition(|(s, ..)| s == name)
            .ok_or_else(|| PgError::new("3B001", "The savepoint does not exist"))
    }

    fn restore_settings(&mut self, mut settings: Settings) {
        settings.clamp_to_sandbox(&self.sandbox);
        for (name, value) in settings.reported() {
            if self.client.settings.get(name) != value {
                self.wire.parameter_status(name, value);
            }
        }
        self.client.settings = settings;
    }

    fn change_setting(
        &mut self,
        name: &str,
        value: Option<&str>,
        local: bool,
    ) -> Result<(), PgError> {
        if local {
            if self.transaction == Transaction::Idle {
                self.client
                    .settings
                    .clone()
                    .set_with_sandbox(name, value, &self.sandbox)?;
                return Ok(());
            }
            self.persistent
                .get_or_insert_with(|| self.client.settings.clone());
        } else if let Some(settings) = &mut self.persistent {
            settings.set_with_sandbox(name, value, &self.sandbox)?;
        }
        if let Some(name) = self
            .client
            .settings
            .set_with_sandbox(name, value, &self.sandbox)?
        {
            let value = self.client.settings.get(name).to_owned();
            self.wire.parameter_status(name, &value);
        }
        Ok(())
    }

    fn session_command(&mut self, command: &Command) -> Result<(), Fault> {
        let mut tag = command.tag();
        match command {
            Command::Begin { read_only } => {
                self.transaction = Transaction::Open;
                self.read_only_transaction |= *read_only;
            }
            Command::Commit => {
                if self.transaction == Transaction::Failed {
                    tag = Command::Rollback.tag();
                }
                self.end_transaction();
            }
            Command::Rollback => self.end_transaction(),
            Command::Savepoint(name) => {
                if self.transaction == Transaction::Idle {
                    return Err(PgError::new(
                        "25P01",
                        "SAVEPOINT can only be used in a transaction block",
                    )
                    .into());
                }
                if self.savepoints.len() >= MAX_PREPARED {
                    return Err(PgError::new("53400", "Too many savepoints").into());
                }
                self.savepoints.push((
                    name.clone(),
                    self.client.settings.clone(),
                    self.persistent.clone(),
                ));
            }
            Command::Release(name) => self.savepoints.truncate(self.savepoint(name)?),
            Command::RollbackTo(name) => {
                let index = self.savepoint(name)?;
                self.savepoints.truncate(index + 1);
                self.persistent = self.savepoints[index].2.clone();
                self.restore_settings(self.savepoints[index].1.clone());
                self.transaction = Transaction::Open;
            }
            Command::SetTransaction { read_only } => {
                if *read_only == Some(false) && self.sandbox.read_only {
                    return Err(PgError::new(
                        "42501",
                        "Cannot disable read-only mode under active session sandbox",
                    )
                    .into());
                }
                if self.transaction == Transaction::Open {
                    self.read_only_transaction = read_only.unwrap_or(self.read_only_transaction);
                }
            }
            Command::Set { name, value, local } => {
                self.change_setting(name, value.as_deref(), *local)?
            }
            Command::ResetAll => self.reset_settings()?,
            Command::DiscardAll => {
                if self.transaction != Transaction::Idle {
                    return Err(PgError::new(
                        "25001",
                        "DISCARD ALL cannot run inside a transaction block",
                    )
                    .into());
                }
                self.statements.clear();
                self.portals.clear();
                self.reset_settings()?;
            }
            Command::Deallocate(None) => self.statements.clear(),
            Command::Deallocate(Some(name)) => {
                if self.statements.remove(name).is_none() {
                    return Err(unknown_statement().into());
                }
            }
            Command::Show(_) | Command::Constant(_) => {
                let values = self.probe_row(command);
                self.wire.send(b'D', |out| {
                    out.extend_from_slice(&(values.len() as i16).to_be_bytes());
                    for value in values {
                        out.extend_from_slice(&(value.len() as i32).to_be_bytes());
                        out.extend_from_slice(value.as_bytes());
                    }
                });
            }
            Command::Nothing(_) | Command::TypeLookup => {}
        }
        self.wire.complete(tag);
        Ok(())
    }

    fn reset_settings(&mut self) -> Result<(), PgError> {
        let mut next = Settings::default();
        next.clamp_to_sandbox(&self.sandbox);
        if let Some(persistent) = &mut self.persistent {
            *persistent = next.clone();
        }
        self.restore_settings(next);
        Ok(())
    }

    fn probe_value(&self, probe: Probe) -> String {
        match probe {
            Probe::Version => format!(
                "PostgreSQL {} on goose",
                self.client.settings.get("server_version")
            ),
            Probe::Database => self.client.database.clone(),
            Probe::Schema => "main".to_owned(),
            Probe::User => self.client.user.clone(),
            Probe::Unlock => String::new(),
        }
    }

    fn probe_row(&self, command: &Command) -> Vec<String> {
        match command {
            Command::Show(TRANSACTION_READ_ONLY) => {
                let read_only = self.read_only_transaction
                    || self.client.settings.read_only
                    || self.sandbox.read_only;
                vec![if read_only { "on" } else { "off" }.to_owned()]
            }
            Command::Show(name) => vec![self.client.settings.get(name).to_owned()],
            Command::Constant(probes) => probes
                .iter()
                .map(|col| self.probe_value(col.probe))
                .collect(),
            _ => Vec::new(),
        }
    }

    async fn plane(&mut self) -> Result<ControlPlane, Fault> {
        if let Some(plane) = &self.plane {
            if plane.is_draining() {
                self.plane = None;
                return Err(Fault::Fatal(PgError::new(
                    "57P01",
                    "The server is shutting down",
                )));
            }
            let caller_expired = plane.caller.as_ref().is_some_and(|c| c.is_expired());
            if !caller_expired && self.shared.control.is_generation_current(plane) {
                return Ok(plane.clone());
            }
            self.plane = None;
        }
        // A token revoked by a reload, or a JWT that expired, ends the session.
        let plane = authorize(&self.shared.control, self.client.bearer.as_deref())
            .await
            .map_err(Fault::Fatal)?;
        if plane.is_draining() {
            return Err(Fault::Fatal(PgError::new(
                "57P01",
                "The server is shutting down",
            )));
        }
        plane.cluster.touch_activity();
        Ok(self.plane.insert(plane).clone())
    }

    /// Why this session may not change data now. The control plane enforces server read-only
    /// mode itself; checking here gives clients the SQLSTATE they expect.
    fn write_refusal(&self, plane: &ControlPlane) -> Option<PgError> {
        if plane.jobs.options.read_only {
            Some(PgError::new(
                "25006",
                "Server is running in read-only mode; only read-only queries are allowed",
            ))
        } else if self.read_only_transaction
            || self.client.settings.read_only
            || self.sandbox.read_only
        {
            Some(PgError::new(
                "25006",
                "Cannot change data in a read-only transaction",
            ))
        } else if self.transaction != Transaction::Idle {
            Some(PgError::new(
                "0A000",
                "Cannot change data inside a transaction block because it could not be rolled back; enable autocommit",
            ))
        } else {
            None
        }
    }

    fn freeze_persistent_settings_into(
        &self,
        sandbox: &mut goose_dataframe::context::SessionSandbox,
    ) {
        sandbox.read_only |= self.client.settings.read_only;
        sandbox.timeout_ms = sandbox
            .timeout_ms
            .into_iter()
            .chain(self.client.settings.timeout_ms)
            .min();
        sandbox.max_recursion_depth = sandbox
            .max_recursion_depth
            .into_iter()
            .chain(self.client.settings.max_recursion_depth.filter(|&v| v > 0))
            .min();
    }

    fn request(
        &self,
        refusal: Option<&PgError>,
        sql: &str,
        params: BTreeMap<String, Value>,
    ) -> JobRequest {
        let mut request = JobRequest::sql(sql);
        request.params = params;
        request.read_only = refusal.is_some() || self.sandbox.read_only;
        request.sandbox = self.sandbox;
        if matches!(
            goose_sql::parse_context_sql(sql),
            Ok(Some(goose_sql::ContextStatement::SetSandbox(
                goose_sql::SandboxUpdate::Lock(true)
            )))
        ) {
            self.freeze_persistent_settings_into(&mut request.sandbox);
        }
        request.limits.timeout_ms = self
            .client
            .settings
            .timeout_ms
            .into_iter()
            .chain(self.sandbox.timeout_ms)
            .min();
        request.limits.max_scan_bytes = self.sandbox.max_scan_bytes;
        request.limits.memory_limit = self.sandbox.max_memory_bytes;
        request.limits.max_recursion_depth = self
            .client
            .settings
            .max_recursion_depth
            .into_iter()
            .chain(self.sandbox.max_recursion_depth)
            .min();
        request
    }

    fn absorb_sandbox(&mut self, updated: goose_dataframe::context::SessionSandbox) {
        self.sandbox.merge(updated);
        if self.sandbox.locked {
            let mut frozen = self.sandbox;
            self.freeze_persistent_settings_into(&mut frozen);
            self.sandbox = frozen;
        }
        self.client.settings.clamp_to_sandbox(&self.sandbox);
        if let Some(persistent) = &mut self.persistent {
            persistent.clamp_to_sandbox(&self.sandbox);
        }
    }

    /// Runs one statement as a job and waits for it to finish.
    async fn submit(
        &mut self,
        active: &ActiveCommand,
        sql: &str,
        params: BTreeMap<String, Value>,
    ) -> Result<Results, Fault> {
        let plane = self.plane().await?;
        let mut refusal = self.write_refusal(&plane);
        let sandbox_out = Arc::new(parking_lot::Mutex::new(self.sandbox));
        let mut request = self.request(refusal.as_ref(), sql, params);
        request.sandbox_out = Some(sandbox_out.clone());
        let control = plane.clone();
        let submitted = spawn_checked("Query submission failed", move || {
            let access = Access::classify(&request)?;
            if request.read_only && access.is_write() {
                return Ok(None);
            }
            let job = control.jobs.submit(control.clone(), request)?;
            Ok(Some((access, job)))
        });
        let Some((access, mut job)) = submitted.await? else {
            return Err(refusal.take().unwrap_or_else(PgError::cancelled).into());
        };
        let id = job.job_id.clone();
        if active.started(&id) {
            cancel_job(plane.jobs.clone(), id.clone()).await;
        }
        while !job.state.terminal() {
            job = tokio::select! {
                job = plane.jobs.wait(&id, JOB_POLL) => {
                    job.ok_or_else(|| exn::Exn::new(ControlError::expired("Job expired")))?
                }
                // Dropping `active` cancels the job.
                () = self.wire.disconnected() => {
                    return Err(Fault::Io(ErrorKind::ConnectionAborted.into()));
                }
            };
        }
        active.finished();
        let updated_sandbox = *sandbox_out.lock();
        self.absorb_sandbox(updated_sandbox);
        if job.state != JobState::Succeeded {
            if active.cancelled() {
                return Err(PgError::cancelled().into());
            }
            return Err(PgError::from(&failed_job_error(&job, "Query failed")).into());
        }
        let columns = match access {
            Access::Read => {
                let schema = crate::jobs::logical_schema(&job.columns)
                    .map_err(|e| exn::Exn::new(ControlError::from(e)))?;
                Some(types::columns(&schema))
            }
            Access::WriteReturningRows if !job.columns.is_empty() => {
                let schema = crate::jobs::logical_schema(&job.columns)
                    .map_err(|e| exn::Exn::new(ControlError::from(e)))?;
                Some(types::columns(&schema))
            }
            Access::Write | Access::WriteReturningRows => None,
        };
        Ok(Results {
            tag: write_tag(sql, &job),
            job,
            columns,
            sent: 0,
        })
    }

    /// Sends up to `limit` rows, or all of them when `limit` is 0.
    async fn send_results(
        &mut self,
        active: &ActiveCommand,
        results: &mut Results,
        limit: usize,
        formats: &Formats,
    ) -> Result<(), Fault> {
        let Some(columns) = &results.columns else {
            self.wire.complete(&results.tag);
            return Ok(());
        };
        let left = results.job.total_rows - results.sent;
        let count = if limit == 0 { left } else { left.min(limit) };
        if count > 0 {
            let jobs = self.plane().await?.jobs.clone();
            let (job, offset) = (results.job.clone(), results.sent);
            let binary: Vec<bool> = (0..columns.len()).map(|i| formats.binary(i)).collect();
            let mut chunks = spawn_chunk_producer(move |mut out| {
                let mut rows = Vec::with_capacity(ROW_CHUNK_BYTES);
                let failed = |e: std::io::Error| PageError::Io(e.to_string());
                jobs.data(&job)?.visit(offset, count, |batch| {
                    for row in 0..batch.num_rows {
                        put_message(&mut rows, b'D', |out| {
                            out.extend_from_slice(&(binary.len() as u16).to_be_bytes());
                            for (column, binary) in batch.columns.iter().zip(&binary) {
                                types::encode(out, &column.get_scalar(row), *binary);
                            }
                        });
                        if rows.len() >= ROW_CHUNK_BYTES {
                            out.write_all(&rows).map_err(failed)?;
                            rows.clear();
                        }
                    }
                    Ok(())
                })?;
                out.write_all(&rows).map_err(failed)
            });
            while let Ok(chunk) = chunks.recv().await {
                let (ResultChunk::Data(rows) | ResultChunk::Final(rows)) =
                    chunk.map_err(|e| exn::Exn::new(ControlError::internal(e.to_string())))?;
                if active.cancelled() {
                    return Err(PgError::cancelled().into());
                }
                self.wire.raw(&rows);
                self.wire.flush_if_full().await?;
            }
            results.sent += count;
        }
        if limit > 0 && count == limit {
            self.wire.send(b's', |_| {});
        } else {
            self.wire.complete(&format!("SELECT {count}"));
        }
        Ok(())
    }

    fn check_capacity(&self, entries: usize, bytes: usize) -> Result<(), PgError> {
        let statements = self.statements.values().map(|s| s.sql.len());
        let portals = self
            .portals
            .values()
            .map(|p| p.prepared.sql.len() + p.value_bytes);
        if entries >= MAX_PREPARED
            || statements.chain(portals).sum::<usize>() + bytes > MAX_RETAINED_BYTES
        {
            return Err(PgError::new(
                "53400",
                "Too many open prepared statements or portals; close some of them",
            ));
        }
        Ok(())
    }

    fn parse(&mut self, mut message: Message) -> Result<(), Fault> {
        let (name, sql) = (message.text()?, message.text()?);
        let mut declared = Vec::new();
        for _ in 0..message.count()? {
            declared.push(message.int32()? as u32);
        }
        if name.is_empty() {
            self.statements.remove("");
        } else if self.statements.contains_key(&name) {
            return Err(PgError::new("42P05", "The prepared statement already exists").into());
        }
        self.check_capacity(self.statements.len(), sql.len())?;
        let ranges = goose_sql::split_sql_statement_ranges(&sql);
        let statement = match ranges.as_slice() {
            [] => Statement::Empty,
            [_] => Command::parse(&sql).map_or(Statement::Query, Statement::Session),
            _ => {
                return Err(PgError::new(
                    "42601",
                    "A prepared statement must contain a single command",
                )
                .into());
            }
        };
        if !matches!(statement, Statement::Empty) {
            let command = match &statement {
                Statement::Session(command) => Some(command),
                _ => None,
            };
            self.check_transaction(command)?;
            let used = goose_sql::max_positional_parameter(&sql)
                .map_err(|e| Fault::from(ControlError::from_sql(e)).locate(&sql, 0))?;
            if used > usize::from(u16::MAX) {
                return Err(PgError::new("54023", "Too many parameters").into());
            }
            declared.resize(used.max(declared.len()), 0);
        }
        let prepared = Prepared {
            statement,
            sql: sql.into(),
            parameters: declared.clone(),
            declared,
            described: None,
            announced: false,
        };
        self.statements.insert(name, prepared);
        self.wire.send(b'1', |_| {});
        Ok(())
    }

    /// Resolves open parameter types and the result columns without running the statement.
    async fn resolve(&mut self, prepared: &mut Prepared) -> Result<(), Fault> {
        if prepared.described.is_some() {
            return Ok(());
        }
        if !matches!(prepared.statement, Statement::Query) {
            let columns = match &prepared.statement {
                Statement::Session(command) => {
                    command.columns().into_iter().map(Column::text).collect()
                }
                _ => Vec::new(),
            };
            prepared.described = Some(Arc::new(columns));
            return Ok(());
        }
        self.check_transaction(None)?;
        let active = self.registration.begin();
        let row_counts = goose_sql::row_count_parameters(&prepared.sql);
        if prepared.parameters.contains(&0) {
            self.infer_parameters(&active, &prepared.sql, &mut prepared.parameters)
                .await?;
        }
        // Bare NULLs bind anywhere, so each open type is found independently of the others.
        let mut values = BTreeMap::new();
        for (i, oid) in prepared.parameters.iter_mut().enumerate() {
            let value = if row_counts.contains(&(i + 1)) && *oid == 0 {
                *oid = types::INT8;
                json!(1)
            } else if row_counts.contains(&(i + 1))
                && matches!(*oid, types::INT2 | types::INT4 | types::INT8)
            {
                json!(1)
            } else if *oid == 0 {
                Value::Null
            } else {
                types::placeholder(*oid)?
            };
            values.insert((i + 1).to_string(), value);
        }
        for i in 0..prepared.parameters.len() {
            if prepared.parameters[i] != 0 {
                continue;
            }
            for oid in types::INFERRED {
                values.insert((i + 1).to_string(), types::placeholder(oid)?);
                match self.preview(&active, &prepared.sql, values.clone()).await {
                    Ok(_) => {
                        prepared.parameters[i] = oid;
                        break;
                    }
                    Err(Fault::Error(err)) if err.is_typing() => {}
                    Err(fault) => return Err(fault.locate(&prepared.sql, 0)),
                }
            }
            if prepared.parameters[i] == 0 {
                // Report the failure below with the type that was tried first.
                let [first, ..] = types::INFERRED;
                prepared.parameters[i] = first;
                values.insert((i + 1).to_string(), types::placeholder(first)?);
            }
        }
        let mut columns = self
            .preview(&active, &prepared.sql, values)
            .await
            .map_err(|fault| fault.locate(&prepared.sql, 0))?;
        if !prepared.parameters.is_empty() {
            // The precision of a decimal can depend on the values bound later.
            for column in &mut columns {
                column.modifier = -1;
            }
        }
        prepared.described = Some(Arc::new(columns));
        Ok(())
    }

    /// Prefer explicit casts and unambiguous column types over trial binding. A typed
    /// text NULL can be cast to almost anything, even when a binary value cannot.
    async fn infer_parameters(
        &mut self,
        active: &ActiveCommand,
        sql: &str,
        parameters: &mut [u32],
    ) -> Result<(), Fault> {
        // NUL cannot occur in a wire SQL string. Mark only lexer-recognized parameters
        // so quoted text and comments cannot supply spurious type hints.
        let marked =
            goose_sql::bind_positional_literals(sql, |index| Ok(format!("\0{}\0", index - 1)))
                .map_err(ControlError::from_sql)?;
        let parts: Vec<_> = marked.split('\0').collect();
        let uses = || {
            parts.windows(3).step_by(2).map(|p| {
                let i = p[1].parse::<usize>().expect("marked parameter index");
                (i, p[0], p[2])
            })
        };
        for (i, before, after) in uses() {
            if parameters[i] == 0
                && let Some(oid) = cast_hint(before, after)
            {
                parameters[i] = oid;
            }
        }
        if !parameters.contains(&0) {
            return Ok(());
        }
        let Ok(sources) = goose_sql::statement_sources(sql) else {
            return Ok(());
        };
        let [goose_sql::StatementSource::Table(path)] = sources.sources.as_slice() else {
            return Ok(());
        };
        let table = path
            .iter()
            .map(|s| format!("\"{}\"", s.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(".");
        let schema = format!("SELECT * FROM {table}");
        let columns = match self.preview(active, &schema, BTreeMap::new()).await {
            Ok(columns) => columns,
            // A write-only principal may still be able to prepare the original statement.
            Err(Fault::Error(_)) => return Ok(()),
            Err(fault) => return Err(fault),
        };
        if goose_sql::strip_leading_sql_comments(sql)
            .split_whitespace()
            .next()
            .is_some_and(|s| s.eq_ignore_ascii_case("insert"))
        {
            insert_hints(&marked, &columns, parameters);
        } else {
            for (i, before, after) in uses() {
                if parameters[i] == 0
                    && let Some(name) = comparison_column(before, after)
                    && let Some(oid) = column_oid(&columns, name)
                {
                    parameters[i] = oid;
                }
            }
        }
        Ok(())
    }

    /// Plans a statement and returns its result columns.
    async fn preview(
        &mut self,
        active: &ActiveCommand,
        sql: &str,
        params: BTreeMap<String, Value>,
    ) -> Result<Vec<Column>, Fault> {
        let plane = self.plane().await?;
        let mut refusal = self.write_refusal(&plane);
        let request = self.request(refusal.as_ref(), sql, params);
        let planned = spawn_checked("Query planning failed", move || {
            let access = Access::classify(&request)?;
            if request.read_only && access.is_write() {
                return Ok(None);
            }
            let preview = plane.jobs.dry_run(&plane, request)?;
            Ok(Some(match access {
                Access::Read => types::columns(&preview.schema),
                Access::WriteReturningRows if !preview.schema.fields.is_empty() => {
                    types::columns(&preview.schema)
                }
                Access::Write | Access::WriteReturningRows => Vec::new(),
            }))
        });
        let planned = tokio::select! {
            res = planned => res?,
            () = self.wire.disconnected() => {
                return Err(Fault::Io(ErrorKind::ConnectionAborted.into()));
            }
        };
        if active.cancelled() {
            return Err(PgError::cancelled().into());
        }
        planned.ok_or_else(|| refusal.take().unwrap_or_else(PgError::cancelled).into())
    }

    async fn bind(&mut self, mut message: Message) -> Result<(), Fault> {
        let _ = self.plane().await?;
        let (portal, name) = (message.text()?, message.text()?);
        let mut prepared = self
            .statements
            .get(&name)
            .cloned()
            .ok_or_else(unknown_statement)?;
        if portal.is_empty() {
            self.portals.remove("");
        } else if self.portals.contains_key(&portal) {
            return Err(PgError::new("42P03", "The portal already exists").into());
        }
        let formats = Formats::read(&mut message)?;
        let count = message.count()?;
        if count != prepared.parameters.len() || !formats.accepts(count) {
            return Err(PgError::protocol(format!(
                "The statement takes {} parameters but {count} were bound",
                prepared.parameters.len()
            ))
            .into());
        }
        if prepared.parameters.contains(&0) {
            self.resolve(&mut prepared).await?;
            self.statements.insert(name, prepared.clone());
        }
        let row_counts = goose_sql::row_count_parameters(&prepared.sql);
        let mut values = BTreeMap::new();
        let mut value_bytes = 0;
        for i in 0..count {
            let raw = message.value()?;
            let binary = formats.binary(i);
            let mut oid = prepared.parameters[i];
            if prepared.declared[i] == 0 && !prepared.announced && !binary {
                let refined = types::refine_inferred(oid, raw.as_deref());
                if refined != oid {
                    oid = refined;
                    prepared.parameters[i] = refined;
                    prepared.described = None;
                }
            }
            value_bytes += raw.as_ref().map_or(0, |raw| raw.len());
            let mut value = types::decode_parameter(oid, binary, raw.as_deref())?;
            if row_counts.contains(&(i + 1))
                && (prepared.declared[i] == 0
                    || matches!(oid, types::INT2 | types::INT4 | types::INT8))
            {
                value = types::row_count(value);
            }
            values.insert((i + 1).to_string(), value);
        }
        crate::jobs::bind_params("", &values).map_err(|e| PgError::from(&*e).with_code("22P02"))?;
        self.check_capacity(self.portals.len(), prepared.sql.len() + value_bytes)?;
        let formats = Formats::read(&mut message)?;
        self.portals.insert(
            portal,
            Portal {
                prepared,
                values,
                value_bytes,
                formats,
                results: None,
            },
        );
        self.wire.send(b'2', |_| {});
        Ok(())
    }

    async fn describe(&mut self, mut message: Message) -> Result<(), Fault> {
        let (target, name) = (message.byte()?, message.text()?);
        let (columns, formats) = match target {
            b'S' => {
                let mut prepared = self
                    .statements
                    .get(&name)
                    .cloned()
                    .ok_or_else(unknown_statement)?;
                self.resolve(&mut prepared).await?;
                prepared.announced = true;
                let types = prepared.parameters.clone();
                let columns = prepared.described.clone();
                self.statements.insert(name, prepared);
                self.wire.send(b't', |out| {
                    out.extend_from_slice(&(types.len() as u16).to_be_bytes());
                    for oid in types {
                        out.extend_from_slice(&oid.to_be_bytes());
                    }
                });
                (columns, Formats::default())
            }
            b'P' => {
                let mut portal = self.portals.remove(&name).ok_or_else(unknown_portal)?;
                self.resolve(&mut portal.prepared).await?;
                let columns = portal.prepared.described.clone();
                let formats = portal.formats.clone();
                self.portals.insert(name, portal);
                (columns, formats)
            }
            _ => return Err(PgError::protocol("Invalid Describe target").into()),
        };
        match columns {
            Some(columns) if !columns.is_empty() => {
                check_formats(&formats, columns.len())?;
                self.wire.row_description(&columns, &formats);
            }
            _ => self.wire.send(b'n', |_| {}),
        }
        Ok(())
    }

    async fn execute(&mut self, name: &str, limit: usize) -> Result<(), Fault> {
        // A portal whose execution fails is not put back.
        let mut portal = self.portals.remove(name).ok_or_else(unknown_portal)?;
        match &portal.prepared.statement {
            Statement::Empty => {
                self.wire.send(b'I', |_| {});
                return Ok(());
            }
            Statement::Session(command) => {
                self.check_transaction(Some(command))?;
                return self.session_command(command);
            }
            Statement::Query => self.check_transaction(None)?,
        }
        let sql = portal.prepared.sql.clone();
        let active = self.registration.begin();
        let mut results = match portal.results.take() {
            Some(results) if results.columns.is_some() => results,
            Some(_) => return Err(PgError::new("55000", "The portal has already run").into()),
            None => self
                .submit(&active, &sql, std::mem::take(&mut portal.values))
                .await
                .map_err(|fault| fault.locate(&sql, 0))?,
        };
        if let Some(columns) = &results.columns {
            check_formats(&portal.formats, columns.len())?;
            let types = |columns: &[Column]| columns.iter().map(|c| c.oid).collect::<Vec<_>>();
            if let Some(described) = &portal.prepared.described
                && types(described) != types(columns)
            {
                return Err(PgError::new(
                    "0A000",
                    "The result columns changed after the statement was described; prepare it again",
                )
                .into());
            }
        }
        self.send_results(&active, &mut results, limit, &portal.formats)
            .await?;
        portal.results = Some(results);
        self.portals.insert(name.to_owned(), portal);
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
    WriteReturningRows,
}

impl Access {
    fn is_write(self) -> bool {
        !matches!(self, Self::Read)
    }

    /// Invalid SQL counts as a read, and the job then reports the error.
    fn classify(request: &JobRequest) -> exn::Result<Self, ControlError> {
        let sql = crate::jobs::bind_params(&request.sql, &request.params)?;
        let write = goose_sql::validate_read_only_sql(&sql).is_err()
            && goose_sql::validate_sql_syntax(&sql).is_ok();
        Ok(if !write {
            Self::Read
        } else if goose_sql::sql_write_returns_rows(&sql) {
            Self::WriteReturningRows
        } else {
            Self::Write
        })
    }
}

fn check_formats(formats: &Formats, columns: usize) -> Result<(), PgError> {
    if formats.accepts(columns) {
        Ok(())
    } else {
        Err(PgError::protocol(format!(
            "Expected 0, 1 or {columns} result format codes"
        )))
    }
}

fn unknown_statement() -> PgError {
    PgError::new("26000", "The prepared statement does not exist")
}

fn unknown_portal() -> PgError {
    PgError::new("34000", "The portal does not exist")
}

/// The completion tag of a statement that changes data.
fn write_tag(sql: &str, job: &JobRecord) -> String {
    let rows = job.sink_summary.as_ref().map_or(0, |s| s.rows_written);
    let mut words = goose_sql::strip_leading_sql_comments(sql)
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
        .map(str::to_ascii_uppercase);
    let verb = words.next().unwrap_or_default();
    match verb.as_str() {
        "INSERT" => format!("INSERT 0 {rows}"),
        "COPY" => format!("COPY {rows}"),
        "CREATE" | "DROP" | "ALTER" => {
            let object = words
                .find(|word| !matches!(word.as_str(), "OR" | "REPLACE" | "TEMP" | "TEMPORARY"))
                .unwrap_or_default();
            format!("{verb} {object}")
        }
        _ => verb,
    }
}

fn column_oid(columns: &[Column], name: &str) -> Option<u32> {
    let name = name.trim().trim_matches('"');
    columns
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(name))
        .map(|c| c.oid)
}

fn comparison_column<'a>(before: &'a str, after: &'a str) -> Option<&'a str> {
    let op = ['=', '<', '>', '!'];
    let boundary = |c: char| c.is_whitespace() || matches!(c, ',' | '(' | ')' | ';');
    let before = before.trim_end();
    let after = after.trim_start();
    let column = if before.ends_with(op) {
        before
            .trim_end_matches(op)
            .trim_end()
            .rsplit(boundary)
            .next()?
    } else if after.starts_with(op) {
        after
            .trim_start_matches(op)
            .trim_start()
            .split(boundary)
            .next()?
    } else {
        return None;
    };
    column.rsplit('.').next()
}

/// Match direct VALUES fields by position while respecting quotes, comments and nested parens.
fn insert_hints(marked: &str, columns: &[Column], parameters: &mut [u32]) {
    let Some((head, rows)) = split_top_level_values(marked) else {
        return;
    };
    let head_lists = parenthesized_lists(head);
    let targets: Vec<_> = match head_lists.as_slice() {
        [names, ..] => names.iter().map(|name| column_oid(columns, name)).collect(),
        [] => columns.iter().map(|c| Some(c.oid)).collect(),
    };
    for fields in parenthesized_lists(rows) {
        if fields.len() != targets.len() {
            continue;
        }
        for (field, target) in fields.into_iter().zip(&targets) {
            if let Some(index) = field
                .trim()
                .strip_prefix('\0')
                .and_then(|s| s.strip_suffix('\0'))
                && let Ok(i) = index.parse::<usize>()
                && parameters[i] == 0
                && let Some(oid) = target
            {
                parameters[i] = *oid;
            }
        }
    }
}

fn skip_quoted_or_comment(bytes: &[u8], mut i: usize) -> Option<usize> {
    match bytes.get(i)? {
        q @ (b'\'' | b'"' | b'`') => {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == *q {
                    i += 1;
                    if bytes.get(i) == Some(q) {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            Some(i)
        }
        b'-' if bytes.get(i + 1) == Some(&b'-') => {
            i += 2;
            while i < bytes.len() && !matches!(bytes[i], b'\n' | b'\r') {
                i += 1;
            }
            Some(i)
        }
        b'/' if bytes.get(i + 1) == Some(&b'*') => {
            i += 2;
            let mut depth = 1usize;
            while i + 1 < bytes.len() && depth > 0 {
                match &bytes[i..i + 2] {
                    b"/*" => {
                        depth += 1;
                        i += 2;
                    }
                    b"*/" => {
                        depth -= 1;
                        i += 2;
                    }
                    _ => i += 1,
                }
            }
            Some(i)
        }
        _ => None,
    }
}

fn split_top_level_values(sql: &str) -> Option<(&str, &str)> {
    let bytes = sql.as_bytes();
    let mut i = 0;
    let mut depth = 0usize;
    while i < bytes.len() {
        if let Some(next) = skip_quoted_or_comment(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            b if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'_' | b'$'))
                {
                    i += 1;
                }
                if sql[start..i].eq_ignore_ascii_case("VALUES") {
                    return Some((&sql[..start], &sql[i..]));
                }
            }
            _ => i += 1,
        }
    }
    None
}

fn parenthesized_lists(sql: &str) -> Vec<Vec<&str>> {
    let bytes = sql.as_bytes();
    let mut lists = Vec::new();
    let mut current = Vec::new();
    let mut item_start = 0usize;
    let mut depth = 0usize;
    let mut i = 0;
    while i < bytes.len() {
        if let Some(next) = skip_quoted_or_comment(bytes, i) {
            i = next;
            continue;
        }
        match bytes[i] {
            b'(' => {
                depth += 1;
                if depth == 1 {
                    current.clear();
                    item_start = i + 1;
                }
                i += 1;
            }
            b',' if depth == 1 => {
                current.push(&sql[item_start..i]);
                item_start = i + 1;
                i += 1;
            }
            b')' if depth > 0 => {
                if depth == 1 {
                    current.push(&sql[item_start..i]);
                    lists.push(std::mem::take(&mut current));
                }
                depth -= 1;
                i += 1;
            }
            _ => i += 1,
        }
    }
    lists
}

fn cast_hint(mut before: &str, mut after: &str) -> Option<u32> {
    loop {
        let next_after = goose_sql::strip_leading_sql_comments(after);
        if let Some(rest_after) = next_after.strip_prefix(')')
            && let Some(rest_before) = before.trim_end().strip_suffix('(')
        {
            before = rest_before;
            after = rest_after;
        } else {
            after = next_after;
            break;
        }
    }
    let ty = if let Some(name) = after.strip_prefix("::") {
        name
    } else {
        let function = before.trim_end().strip_suffix('(')?.trim_end();
        let function = function
            .rsplit(|c: char| !c.is_alphanumeric() && c != '_')
            .next()?;
        if !matches!(function.to_ascii_uppercase().as_str(), "CAST" | "TRY_CAST") {
            return None;
        }
        let rest = after.get(2..)?;
        if !after[..2].eq_ignore_ascii_case("as")
            || rest
                .chars()
                .next()
                .is_none_or(|c| c.is_alphanumeric() || c == '_')
        {
            return None;
        }
        rest
    };
    types::cast_oid(
        goose_sql::strip_leading_sql_comments(ty)
            .split(|c: char| !c.is_ascii_alphanumeric())
            .next()?,
    )
}
