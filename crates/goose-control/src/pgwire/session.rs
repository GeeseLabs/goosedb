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

//! One client connection: simple and extended query flows, transaction state, and portals.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::io::ErrorKind;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use asyncband::shutdown::ShutdownWatch;
use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use serde_json::Value;
use tokio::net::TcpStream;

use super::ActiveCommand;
use super::Registration;
use super::Shared;
use super::cancel_job;
use super::commands::Command;
use super::commands::DEFINITIONS;
use super::commands::Probe;
use super::commands::Settings;
use super::commands::TRANSACTION_READ_ONLY;
use super::commands::primary_schema_from_search_path;
use super::prepare::Access;
use super::prepare::check_formats;
use super::prepare::unknown_portal;
use super::prepare::unknown_statement;
use super::prepare::write_tag;
use super::protocol::Fault;
use super::protocol::Formats;
use super::protocol::MAX_FRAME_BYTES;
use super::protocol::Message;
use super::protocol::PgError;
use super::protocol::Wire;
use super::protocol::put_message;
use super::startup::Client;
use super::startup::authorize;
use super::startup::connect;
use super::types;
use super::types::Column;
use crate::ControlError;
use crate::ControlPlane;
use crate::JobManager;
use crate::JobRecord;
use crate::JobRequest;
use crate::JobState;
use crate::http_protocol::spawn_checked;
use crate::http_server::http_timeout;
use crate::http_server::jobs::failed_job_error;
use crate::http_server::jobs::spawn_chunk_producer;
use crate::jobs::PageError;
use crate::jobs::ResultData;
use crate::jobs::SessionNamespace;
use crate::jobs::live::ResultChunk;

/// Statements or portals one session may keep.
pub(super) const MAX_PREPARED: usize = 1024;
// Allow two default inline results per session and eight such sessions process-wide.
const MAX_PINNED_BYTES: usize = 32 << 20;
static PORTAL_POOL: LazyLock<Arc<MemoryPool>> =
    LazyLock::new(|| MemoryPool::new(8 * MAX_PINNED_BYTES));
const ROW_CHUNK_BYTES: usize = 64 << 10;
const JOB_POLL: Duration = Duration::from_secs(30);

pub(super) async fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    shared: Arc<Shared>,
    shutdown: ShutdownWatch,
) {
    let mut wire = Wire::new(stream);
    let startup = http_timeout(crate::http_server::box_future(connect(
        &mut wire, &shared, peer,
    )))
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

#[derive(Clone)]
struct SessionStateSnapshot {
    settings: Settings,
    session_use: Option<SessionNamespace>,
}

impl SessionStateSnapshot {
    fn capture(client: &Client, session_use: &Option<SessionNamespace>) -> Self {
        Self {
            settings: client.settings.clone(),
            session_use: session_use.clone(),
        }
    }
}

struct Savepoint {
    name: String,
    state: SessionStateSnapshot,
    persistent: Option<SessionStateSnapshot>,
}

enum TransactionState {
    Idle,
    InBlock {
        failed: bool,
        read_only: bool,
        before: Box<SessionStateSnapshot>,
        /// Session state without the active SET LOCAL overrides.
        persistent: Option<SessionStateSnapshot>,
        savepoints: Vec<Savepoint>,
    },
}

#[derive(Clone)]
pub(super) enum Statement {
    Empty,
    Session(Command),
    Query,
}

#[derive(Clone)]
pub(super) struct Prepared {
    pub(super) statement: Statement,
    pub(super) sql: Arc<str>,
    /// Types declared by the client, where 0 leaves the type open.
    pub(super) declared: Vec<u32>,
    pub(super) parameters: Vec<u32>,
    /// Result columns once described; empty for a statement that returns no rows.
    pub(super) described: Option<Arc<Vec<Column>>>,
    /// The client was told the parameter types, so they no longer change.
    pub(super) announced: bool,
}

pub(super) struct Portal {
    pub(super) prepared: Prepared,
    pub(super) values: BTreeMap<String, Value>,
    pub(super) value_bytes: usize,
    pub(super) formats: Formats,
    pub(super) results: Option<Results>,
}

/// A finished job whose rows are sent by one or more Execute messages.
pub(super) struct Results {
    total_rows: usize,
    source: Option<RowSource>,
    /// Absent for a statement that changes data.
    columns: Option<Vec<Column>>,
    tag: String,
    sent: usize,
}

enum RowSource {
    Fresh(Box<JobRecord>),
    Suspended(Arc<PinnedResult>),
}

/// Keep the charge with the reader even if the client disconnects during encoding.
struct PinnedResult {
    data: ResultData,
    reservation: MemoryReservation,
}

pub(super) struct Session<'a> {
    pub(super) wire: &'a mut Wire,
    shared: &'a Arc<Shared>,
    client: Client,
    pub(super) registration: Registration,
    transaction: TransactionState,
    /// Authorization for the current request, dropped when the session becomes ready.
    plane: Option<ControlPlane>,
    /// Connection-level monotonic session sandbox (never relaxed by ROLLBACK/RESET/DISCARD).
    sandbox: goose_dataframe::context::SessionSandbox,
    /// Stateful `(catalog, schema)` selected via SQL `USE` in this PGWire session.
    session_use: Option<SessionNamespace>,
    pub(super) statements: HashMap<String, Prepared>,
    pub(super) portals: HashMap<String, Portal>,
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
            transaction: TransactionState::Idle,
            plane: None,
            sandbox: goose_dataframe::context::SessionSandbox::default(),
            session_use: None,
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
            let outcome = crate::http_server::box_future(self.dispatch(kind, message)).await;
            if let Err(fault) = outcome {
                let Fault::Error(err) = fault else {
                    return Err(fault);
                };
                self.wire.error(&err, false);
                self.portals.clear();
                if let TransactionState::InBlock { failed, .. } = &mut self.transaction {
                    *failed = true;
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
            TransactionState::Idle => {
                self.portals.clear();
                b'I'
            }
            TransactionState::InBlock { failed: false, .. } => b'T',
            TransactionState::InBlock { failed: true, .. } => b'E',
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
            return self.session_command(&command).await;
        }
        let active = self.registration.begin();
        let mut results = self.submit(&active, sql, BTreeMap::new()).await?;
        if let Some(columns) = &results.columns {
            self.wire.row_description(columns, &formats);
        }
        self.send_results(&active, &mut results, 0, &formats).await
    }

    pub(super) fn check_transaction(&self, command: Option<&Command>) -> Result<(), PgError> {
        if matches!(
            self.transaction,
            TransactionState::InBlock { failed: true, .. }
        ) && !matches!(
            command,
            Some(Command::Commit | Command::Rollback | Command::RollbackTo(_))
        ) {
            return Err(PgError::new(
                "25P02",
                "The transaction failed; statements are ignored until ROLLBACK",
            ));
        }
        Ok(())
    }

    fn is_read_only_transaction(&self) -> bool {
        matches!(
            self.transaction,
            TransactionState::InBlock {
                read_only: true,
                ..
            }
        )
    }

    fn end_transaction(&mut self, command: &Command) -> &'static str {
        self.portals.clear();
        if let TransactionState::InBlock {
            failed,
            before,
            persistent,
            ..
        } = std::mem::replace(&mut self.transaction, TransactionState::Idle)
        {
            if failed || matches!(command, Command::Rollback) {
                self.restore_state(*before);
                return Command::Rollback.tag();
            }
            if let Some(state) = persistent {
                self.restore_state(state);
            }
        }
        command.tag()
    }

    fn restore_state(&mut self, state: SessionStateSnapshot) {
        self.session_use = state.session_use;
        self.restore_settings(state.settings);
    }

    fn savepoint(&self, name: &str) -> Result<usize, PgError> {
        let TransactionState::InBlock { savepoints, .. } = &self.transaction else {
            return Err(PgError::new("3B001", "The savepoint does not exist"));
        };
        savepoints
            .iter()
            .rposition(|sp| sp.name == name)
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
        let workspace = name
            .eq_ignore_ascii_case("search_path")
            .then(|| self.shared.control.baseline());
        let user = self.effective_user();
        let apply = |settings: &mut Settings, selected: &mut Option<SessionNamespace>| {
            let report = settings.set_with_sandbox(name, value, &self.sandbox)?;
            // A new path may recover a removed mount. Memory only has the default schema.
            if let Some(workspace) = &workspace
                && let Some(catalog) = selected.as_ref().and_then(|s| s.catalog.as_deref())
                && workspace.runtime.mounts().resolve(catalog).is_none()
                && (workspace.runtime.database().is_some()
                    || settings.explicit("search_path").is_none_or(|path| {
                        primary_schema_from_search_path(path, &user).eq_ignore_ascii_case("default")
                    }))
            {
                *selected = None;
            }
            Ok::<_, PgError>(report)
        };
        match &mut self.transaction {
            TransactionState::Idle if local => {
                self.client
                    .settings
                    .clone()
                    .set_with_sandbox(name, value, &self.sandbox)?;
                return Ok(());
            }
            TransactionState::InBlock { persistent, .. } if local => {
                persistent.get_or_insert_with(|| {
                    SessionStateSnapshot::capture(&self.client, &self.session_use)
                });
            }
            TransactionState::InBlock {
                persistent: Some(state),
                ..
            } => {
                apply(&mut state.settings, &mut state.session_use)?;
            }
            _ => {}
        }
        if let Some(name) = apply(&mut self.client.settings, &mut self.session_use)? {
            self.wire
                .parameter_status(name, self.client.settings.get(name));
        }
        Ok(())
    }

    async fn session_command(&mut self, command: &Command) -> Result<(), Fault> {
        let mut tag = command.tag();
        match command {
            Command::Begin { read_only } => match &mut self.transaction {
                TransactionState::Idle => {
                    self.transaction = TransactionState::InBlock {
                        failed: false,
                        read_only: *read_only,
                        before: Box::new(SessionStateSnapshot::capture(
                            &self.client,
                            &self.session_use,
                        )),
                        persistent: None,
                        savepoints: Vec::new(),
                    };
                }
                TransactionState::InBlock {
                    failed,
                    read_only: tx_read_only,
                    ..
                } => {
                    *failed = false;
                    *tx_read_only |= *read_only;
                }
            },
            Command::Commit | Command::Rollback => tag = self.end_transaction(command),
            Command::Savepoint(name) => {
                let TransactionState::InBlock {
                    persistent,
                    savepoints,
                    ..
                } = &mut self.transaction
                else {
                    return Err(PgError::new(
                        "25P01",
                        "SAVEPOINT can only be used in a transaction block",
                    )
                    .into());
                };
                if savepoints.len() >= MAX_PREPARED {
                    return Err(PgError::new("53400", "Too many savepoints").into());
                }
                savepoints.push(Savepoint {
                    name: name.clone(),
                    state: SessionStateSnapshot::capture(&self.client, &self.session_use),
                    persistent: persistent.clone(),
                });
            }
            Command::Release(name) => {
                let index = self.savepoint(name)?;
                if let TransactionState::InBlock { savepoints, .. } = &mut self.transaction {
                    savepoints.truncate(index);
                }
            }
            Command::RollbackTo(name) => {
                let index = self.savepoint(name)?;
                let restored = match &mut self.transaction {
                    TransactionState::InBlock {
                        failed,
                        persistent,
                        savepoints,
                        ..
                    } => {
                        savepoints.truncate(index + 1);
                        *persistent = savepoints[index].persistent.clone();
                        *failed = false;
                        savepoints[index].state.clone()
                    }
                    TransactionState::Idle => {
                        unreachable!("savepoint exists only inside a transaction block")
                    }
                };
                self.restore_state(restored);
            }
            Command::SetTransaction { read_only } => {
                if *read_only == Some(false) && self.sandbox.read_only {
                    return Err(PgError::new(
                        "42501",
                        "Cannot disable read-only mode under active session sandbox",
                    )
                    .into());
                }
                if let TransactionState::InBlock {
                    failed: false,
                    read_only: tx_read_only,
                    ..
                } = &mut self.transaction
                    && let Some(ro) = *read_only
                {
                    *tx_read_only = ro;
                }
            }
            Command::Set { name, value, local } => {
                self.change_setting(name, value.as_deref(), *local)?
            }
            Command::ResetAll => self.reset_settings()?,
            Command::DiscardAll => {
                if !matches!(self.transaction, TransactionState::Idle) {
                    return Err(PgError::new(
                        "25001",
                        "DISCARD ALL cannot run inside a transaction block",
                    )
                    .into());
                }
                self.statements.clear();
                self.portals.clear();
                self.session_use = None;
                self.reset_settings()?;
            }
            Command::Deallocate(None) => self.statements.clear(),
            Command::Deallocate(Some(name)) => {
                if self.statements.remove(name).is_none() {
                    return Err(unknown_statement().into());
                }
            }
            Command::Show(_) | Command::ShowAll | Command::Constant(_) => {
                // The visible default schema depends on the caller.
                self.plane().await?;
                for values in self.probe_rows(command) {
                    self.wire.send(b'D', |out| {
                        out.extend_from_slice(&(values.len() as i16).to_be_bytes());
                        for value in values {
                            out.extend_from_slice(&(value.len() as i32).to_be_bytes());
                            out.extend_from_slice(value.as_bytes());
                        }
                    });
                }
            }
            Command::Nothing(_) | Command::TypeLookup => {}
        }
        self.wire.complete(tag);
        Ok(())
    }

    fn reset_settings(&mut self) -> Result<(), PgError> {
        let mut next = Settings::default();
        next.clamp_to_sandbox(&self.sandbox);
        if let TransactionState::InBlock {
            persistent: Some(persistent),
            ..
        } = &mut self.transaction
        {
            persistent.settings = next.clone();
        }
        self.restore_settings(next);
        Ok(())
    }

    fn default_catalog_and_schema(&self) -> (Option<String>, String) {
        if let Some(selected) = &self.session_use {
            return (
                selected.catalog.clone(),
                selected
                    .schema
                    .clone()
                    .unwrap_or_else(|| "default".to_owned()),
            );
        }
        let Some(control) = self.plane.as_ref() else {
            return (None, "default".to_owned());
        };
        let baseline = control.baseline();
        let session = control.catalog.read_session().runtime_context();
        let rt = &baseline.runtime;
        let configured =
            rt.database().is_some() || rt.namespace().is_some() || rt.workspace().is_some();
        let rt = if configured { rt } else { &session };
        // The configured schema names a tenant's data, so only those who may see it learn of it.
        let hidden = rt
            .database()
            .is_some_and(|catalog| !control.may_show_catalog_in(rt, catalog));
        if hidden {
            return (None, "default".to_owned());
        }
        (
            rt.database().map(str::to_owned),
            rt.namespace().unwrap_or("default").to_owned(),
        )
    }

    fn active_search_path(&self) -> String {
        match self.client.settings.explicit("search_path") {
            Some(explicit) => explicit.to_owned(),
            None => self.default_catalog_and_schema().1,
        }
    }

    fn active_schema(&self) -> String {
        let (catalog, default_schema) = self.default_catalog_and_schema();
        if catalog
            .as_deref()
            .is_none_or(|c| c.eq_ignore_ascii_case("memory"))
        {
            return default_schema;
        }
        match self.client.settings.explicit("search_path") {
            Some(explicit) => primary_schema_from_search_path(explicit, &self.effective_user()),
            None => default_schema,
        }
    }

    fn active_database(&self) -> String {
        if let Some(catalog) = self.default_catalog_and_schema().0 {
            return catalog;
        }
        if self.session_use.is_some() {
            return "memory".to_owned();
        }
        if let Some(control) = self.plane.as_ref() {
            let baseline = control.baseline();
            let session = control.catalog.read_session().runtime_context();
            let rt = &baseline.runtime;
            let configured =
                rt.database().is_some() || rt.namespace().is_some() || rt.workspace().is_some();
            let rt = if configured { rt } else { &session };
            if rt
                .database()
                .is_some_and(|catalog| !control.may_show_catalog_in(rt, catalog))
            {
                return "memory".to_owned();
            }
        }
        self.client.database.clone()
    }

    fn setting_value(&self, name: &str) -> String {
        match name {
            TRANSACTION_READ_ONLY => {
                let read_only = self.is_read_only_transaction()
                    || self.client.settings.read_only
                    || self.sandbox.read_only;
                if read_only { "on" } else { "off" }.to_owned()
            }
            "search_path" => self.active_search_path(),
            other => self.client.settings.get(other).to_owned(),
        }
    }

    fn effective_user(&self) -> String {
        if let Some(plane) = self.plane.as_ref()
            && plane.auth_state().requires_auth()
            && !plane.principal.subject.is_empty()
        {
            return plane.principal.subject.clone();
        }
        self.client.user.clone()
    }

    fn probe_value(&self, probe: Probe) -> String {
        match probe {
            Probe::Version => format!(
                "PostgreSQL {} on goose",
                self.client.settings.get("server_version")
            ),
            Probe::Database => self.active_database(),
            Probe::Schema => self.active_schema(),
            Probe::User => self.effective_user(),
            Probe::Unlock => String::new(),
        }
    }

    fn probe_rows(&self, command: &Command) -> Vec<Vec<String>> {
        match command {
            Command::Show(name) => vec![vec![self.setting_value(name)]],
            Command::ShowAll => DEFINITIONS
                .iter()
                .map(|def| {
                    vec![
                        def.name.to_owned(),
                        self.setting_value(def.name),
                        def.description.to_owned(),
                    ]
                })
                .collect(),
            Command::Constant(probes) => vec![
                probes
                    .iter()
                    .map(|col| self.probe_value(col.probe))
                    .collect(),
            ],
            _ => Vec::new(),
        }
    }

    pub(super) async fn plane(&mut self) -> Result<ControlPlane, Fault> {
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
    pub(super) fn write_refusal(&self, plane: &ControlPlane) -> Option<PgError> {
        if plane.jobs.options.read_only {
            Some(PgError::new(
                "25006",
                "Server is running in read-only mode; only read-only queries are allowed",
            ))
        } else if self.is_read_only_transaction()
            || self.client.settings.read_only
            || self.sandbox.read_only
        {
            Some(PgError::new(
                "25006",
                "Cannot change data in a read-only transaction",
            ))
        } else if !matches!(self.transaction, TransactionState::Idle) {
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

    pub(super) fn request(
        &self,
        refusal: Option<&PgError>,
        sql: &str,
        params: BTreeMap<String, Value>,
    ) -> JobRequest {
        let mut request = JobRequest::sql(sql);
        request.params = params;
        request.read_only = refusal.is_some() || self.sandbox.read_only;
        request.sandbox = self.sandbox;
        let stripped = goose_sql::strip_leading_sql_comments(sql);
        if stripped.len() <= 2048
            && stripped
                .get(..3)
                .is_some_and(|p| p.eq_ignore_ascii_case("SET"))
            && matches!(
                goose_sql::parse_context_sql(stripped),
                Ok(Some(goose_sql::ContextStatement::SetSandbox(
                    goose_sql::SandboxUpdate::Lock(true)
                )))
            )
        {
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
        let requires_auth = self
            .plane
            .as_ref()
            .is_some_and(|plane| plane.auth_state().requires_auth());
        if !requires_auth && !self.client.user.is_empty() {
            request.session_user = Some(self.client.user.clone());
        }
        // A new USE must be able to replace a missing catalog, including during Describe.
        if stripped
            .get(..3)
            .is_some_and(|p| p.eq_ignore_ascii_case("USE"))
            && matches!(
                goose_sql::parse_context_sql(stripped),
                Ok(Some(goose_sql::ContextStatement::Use { .. }))
            )
        {
            request.session_namespace_out = Some(Arc::new(parking_lot::Mutex::new(
                SessionNamespace::default(),
            )));
        } else if self.session_use.is_some()
            || self.client.settings.explicit("search_path").is_some()
        {
            let (catalog, _) = self.default_catalog_and_schema();
            let schema = self.active_schema();
            let namespace =
                (!schema.is_empty() && !schema.eq_ignore_ascii_case("default")).then_some(schema);
            request.session_namespace = Some(SessionNamespace {
                catalog,
                schema: namespace,
            });
        }
        request
    }

    fn absorb_use(&mut self, selected: SessionNamespace) {
        if let TransactionState::InBlock {
            persistent: Some(persistent),
            ..
        } = &mut self.transaction
        {
            persistent.session_use = Some(selected.clone());
            persistent.settings.clear_explicit("search_path");
        }
        self.session_use = Some(selected);
        self.client.settings.clear_explicit("search_path");
    }

    fn absorb_sandbox(&mut self, updated: goose_dataframe::context::SessionSandbox) {
        self.sandbox.merge(updated);
        if self.sandbox.locked {
            let mut frozen = self.sandbox;
            self.freeze_persistent_settings_into(&mut frozen);
            self.sandbox = frozen;
        }
        self.client.settings.clamp_to_sandbox(&self.sandbox);
        if let TransactionState::InBlock {
            persistent: Some(persistent),
            ..
        } = &mut self.transaction
        {
            persistent.settings.clamp_to_sandbox(&self.sandbox);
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
        let namespace_out = request.session_namespace_out.clone();
        enum SubmitCancelState {
            Pending,
            Bound(String),
            Abandoned,
        }
        struct SubmitCancelGuard {
            state: Arc<parking_lot::Mutex<SubmitCancelState>>,
            jobs: Arc<crate::JobManager>,
        }
        impl Drop for SubmitCancelGuard {
            fn drop(&mut self) {
                let mut st = self.state.lock();
                if let SubmitCancelState::Bound(id) =
                    std::mem::replace(&mut *st, SubmitCancelState::Abandoned)
                {
                    drop(st);
                    let jobs = self.jobs.clone();
                    crate::submit_control_cancel(move || {
                        if let Err(e) = jobs.cancel_job(&id) {
                            log::warn!("Cancelling abandoned PostgreSQL query {id}: {e}");
                        }
                    });
                }
            }
        }

        let shared = active.shared.clone();
        let key = active.key;
        let submit_state = Arc::new(parking_lot::Mutex::new(SubmitCancelState::Pending));
        let cancel_guard = SubmitCancelGuard {
            state: Arc::clone(&submit_state),
            jobs: plane.jobs.clone(),
        };
        let submit_state_bg = Arc::clone(&submit_state);
        let control = plane.clone();
        let submitted = spawn_checked("Query submission failed", move || {
            let access = Access::classify(&request)?;
            if request.read_only && access.is_write() {
                return Ok(None);
            }
            if matches!(*submit_state_bg.lock(), SubmitCancelState::Abandoned) {
                return Ok(None);
            }
            let job = control.jobs.submit(control.clone(), request)?;
            let id = job.job_id.clone();
            let should_cancel = {
                let mut st = submit_state_bg.lock();
                if matches!(*st, SubmitCancelState::Abandoned) {
                    true
                } else {
                    *st = SubmitCancelState::Bound(id.clone());
                    let mut running = shared.running.lock();
                    match running.get_mut(&key) {
                        Some(super::Running::Active {
                            cancelled,
                            job: slot,
                        }) => {
                            *slot = Some(id.clone());
                            *cancelled
                        }
                        _ => true,
                    }
                }
            };
            if should_cancel {
                let jobs = control.jobs.clone();
                crate::submit_control_cancel(move || {
                    if let Err(e) = jobs.cancel_job(&id) {
                        log::warn!("Cancelling abandoned PostgreSQL query {id}: {e}");
                    }
                });
            }
            Ok(Some((access, job)))
        });
        let submitted_outcome = tokio::select! {
            res = submitted => res?,
            () = self.wire.disconnected() => {
                return Err(Fault::Io(ErrorKind::ConnectionAborted.into()));
            }
        };
        *submit_state.lock() = SubmitCancelState::Abandoned;
        drop(cancel_guard);
        let Some((access, mut job)) = submitted_outcome else {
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
        if let Some(namespace_out) = namespace_out {
            let selected = namespace_out.lock().clone();
            self.absorb_use(selected);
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
            total_rows: job.total_rows,
            source: (job.total_rows > 0 && columns.is_some())
                .then(|| RowSource::Fresh(Box::new(job))),
            columns,
            sent: 0,
        })
    }

    async fn pin_result(
        &self,
        jobs: Arc<JobManager>,
        job: JobRecord,
    ) -> Result<Arc<PinnedResult>, Fault> {
        let (data, bytes) = spawn_checked("Opening portal result failed", move || {
            let data = jobs.data(&job).map_err(ControlError::from)?;
            let bytes = data.retained_bytes();
            Ok((data, bytes))
        })
        .await?;
        let used: usize = self
            .portals
            .values()
            .filter_map(|portal| match portal.results.as_ref()?.source.as_ref()? {
                RowSource::Suspended(pin) => Some(pin.reservation.bytes()),
                RowSource::Fresh(_) => None,
            })
            .sum();
        let limit = || PgError::new("53400", "Portal result retention limit exceeded");
        let bytes = bytes
            .filter(|&n| n > 0 && n <= MAX_PINNED_BYTES - used)
            .ok_or_else(limit)?;
        let mut reservation = MemoryReservation::new(Some(PORTAL_POOL.clone()), "PgWire portal");
        reservation.try_grow(bytes).map_err(|_| limit())?;
        Ok(Arc::new(PinnedResult { data, reservation }))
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
        let left = results.total_rows - results.sent;
        let count = if limit == 0 { left } else { left.min(limit) };
        if let Some(mut source) = results.source.take() {
            let jobs = self.plane().await?.jobs.clone();
            if count < left {
                let pin = match source {
                    RowSource::Fresh(job) => self.pin_result(jobs.clone(), *job).await?,
                    RowSource::Suspended(pin) => pin,
                };
                results.source = Some(RowSource::Suspended(pin.clone()));
                source = RowSource::Suspended(pin);
            }
            let offset = results.sent;
            let binary: Vec<bool> = (0..columns.len()).map(|i| formats.binary(i)).collect();
            let mut chunks = spawn_chunk_producer(move |mut out| {
                let mut rows = Vec::with_capacity(ROW_CHUNK_BYTES);
                let failed = |e: std::io::Error| PageError::Io(e.to_string());
                let data = match &source {
                    RowSource::Fresh(job) => &jobs.data(job)?,
                    RowSource::Suspended(pin) => &pin.data,
                };
                data.visit(offset, count, |batch| {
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
                return self.session_command(command).await;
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
