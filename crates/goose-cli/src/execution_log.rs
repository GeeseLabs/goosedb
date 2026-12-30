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

use goose_io::execution_log::TARGET;
use goose_io::execution_log::event;
use logforth::filter::rustlog::RustLogFilterBuilder;
use serde_json::json;

use crate::cli::LogFormatArg;
use crate::cli::LogLevelArg;
use crate::error::CliError;

#[derive(Debug)]
struct DaemonLayout;

impl logforth::Layout for DaemonLayout {
    fn format(
        &self,
        record: &logforth::record::Record,
        diags: &[Box<dyn logforth::Diagnostic>],
    ) -> Result<Vec<u8>, logforth::Error> {
        if record.target() == TARGET {
            return Ok(record.payload().to_string().into_bytes());
        }
        logforth::layout::PlainTextLayout::default().format(record, diags)
    }
}

struct JsonLogLayout {
    ctx: std::sync::Arc<goose_ir::GlobalContext>,
}

impl std::fmt::Debug for JsonLogLayout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JsonLogLayout").finish()
    }
}

pub fn format_log_record_json(
    level: &str,
    target: &str,
    message: &str,
    timestamp_ms: u64,
) -> Vec<u8> {
    if target == TARGET {
        return message.as_bytes().to_vec();
    }
    serde_json::to_vec(&json!({
        "timestamp_ms": timestamp_ms,
        "level": level,
        "target": target,
        "message": message,
    }))
    .unwrap_or_else(|_| message.as_bytes().to_vec())
}

fn now_ms(ctx: &goose_ir::GlobalContext) -> u64 {
    ctx.now_system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl logforth::Layout for JsonLogLayout {
    fn format(
        &self,
        record: &logforth::record::Record,
        _diags: &[Box<dyn logforth::Diagnostic>],
    ) -> Result<Vec<u8>, logforth::Error> {
        let level_str = record.level().to_string();
        Ok(format_log_record_json(
            &level_str,
            record.target(),
            &record.payload().to_string(),
            now_ms(&self.ctx),
        ))
    }
}

#[derive(Debug)]
struct ExplicitLevelFilter {
    min_level: logforth::record::Level,
}

impl logforth::Filter for ExplicitLevelFilter {
    fn enabled(
        &self,
        criteria: &logforth::record::FilterCriteria,
        _diags: &[Box<dyn logforth::Diagnostic>],
    ) -> logforth::filter::FilterResult {
        // `logforth::record::Level` orders by severity (`Trace < Debug < Info < Warn < Error`).
        if criteria.level() >= self.min_level {
            logforth::filter::FilterResult::Neutral
        } else {
            logforth::filter::FilterResult::Reject
        }
    }
}

fn to_logforth_level(level: LogLevelArg) -> logforth::record::Level {
    match level {
        LogLevelArg::Error => logforth::record::Level::Error,
        LogLevelArg::Warn => logforth::record::Level::Warn,
        LogLevelArg::Info => logforth::record::Level::Info,
        LogLevelArg::Debug => logforth::record::Level::Debug,
        LogLevelArg::Trace => logforth::record::Level::Trace,
    }
}

pub fn resolve_log_config(
    ctx: &goose_ir::GlobalContext,
    level: Option<LogLevelArg>,
    format: Option<LogFormatArg>,
) -> exn::Result<(Option<LogLevelArg>, LogFormatArg), CliError> {
    let resolved_level = match level {
        Some(lvl) => Some(lvl),
        None => match ctx.env_var("GOOSE_LOG_LEVEL") {
            Some(raw) if !raw.trim().is_empty() => Some(LogLevelArg::parse_env(&raw)?),
            _ => None,
        },
    };
    let resolved_format = match format {
        Some(fmt) => fmt,
        None => match ctx.env_var("GOOSE_LOG_FORMAT") {
            Some(raw) if !raw.trim().is_empty() => LogFormatArg::parse_env(&raw)?,
            _ => LogFormatArg::Text,
        },
    };
    Ok((resolved_level, resolved_format))
}

/// Console output configuration resolved from `--log-format` / `--log-level` (and env vars).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConsoleLog {
    pub(crate) format: LogFormatArg,
    pub(crate) level: Option<LogLevelArg>,
}

impl Default for ConsoleLog {
    fn default() -> Self {
        Self {
            format: LogFormatArg::Text,
            level: None,
        }
    }
}

impl ConsoleLog {
    pub(crate) fn is_json(self) -> bool {
        self.format == LogFormatArg::Json
    }

    fn admits_level(self, level: log::Level) -> bool {
        match self.level {
            Some(limit) => LogLevelArg::from(level) <= limit,
            None => true,
        }
    }

    /// Whether plain text of this importance may go to the terminal. JSON logs admit none, so that
    /// every line parses.
    pub(crate) fn shows_text(self, level: log::Level) -> bool {
        !self.is_json() && self.admits_level(level)
    }

    /// Tells the operator about a lifecycle change, as a JSON log object when `--log-format json`
    /// is active and as a plain line on stderr otherwise.
    pub(crate) fn notice(
        self,
        ctx: &goose_ir::GlobalContext,
        level: log::Level,
        text: std::fmt::Arguments<'_>,
    ) {
        if !self.admits_level(level) {
            return;
        }
        if self.is_json() {
            let message = text.to_string();
            let line =
                format_log_record_json(level.as_str(), module_path!(), &message, now_ms(ctx));
            let _ = crate::output::stderr_line(format_args!("{}", String::from_utf8_lossy(&line)));
        } else {
            let _ = crate::output::stderr_line(text);
        }
    }

    /// Prints a line that the operator asked for, whatever the log level.
    pub(crate) fn answer(self, ctx: &goose_ir::GlobalContext, text: &str) {
        if self.is_json() {
            let line = format_log_record_json("INFO", module_path!(), text, now_ms(ctx));
            let _ = crate::output::stderr_line(format_args!("{}", String::from_utf8_lossy(&line)));
        } else {
            let _ = crate::output::stderr_line(format_args!("{text}"));
        }
    }
}

pub(crate) fn install(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    level: Option<LogLevelArg>,
    format: Option<LogFormatArg>,
    daemon: bool,
) -> exn::Result<ConsoleLog, CliError> {
    let (level, format) = resolve_log_config(ctx, level, format)?;
    let console = ConsoleLog { format, level };
    let default_spec = if daemon {
        "warn,goose_execution=info"
    } else {
        "off"
    };
    match (format, level) {
        (LogFormatArg::Json, Some(lvl)) => {
            let _ = logforth::starter_log::stderr()
                .layout(JsonLogLayout {
                    ctx: std::sync::Arc::clone(ctx),
                })
                .filter(ExplicitLevelFilter {
                    min_level: to_logforth_level(lvl),
                })
                .try_apply();
        }
        (LogFormatArg::Json, None) => {
            let _ = logforth::starter_log::stderr()
                .layout(JsonLogLayout {
                    ctx: std::sync::Arc::clone(ctx),
                })
                .filter(RustLogFilterBuilder::from_default_env_or(default_spec).build())
                .try_apply();
        }
        (LogFormatArg::Text, Some(lvl)) => {
            let _ = logforth::starter_log::stderr()
                .layout(DaemonLayout)
                .filter(ExplicitLevelFilter {
                    min_level: to_logforth_level(lvl),
                })
                .try_apply();
        }
        (LogFormatArg::Text, None) => {
            let _ = logforth::starter_log::stderr()
                .layout(DaemonLayout)
                .filter(RustLogFilterBuilder::from_default_env_or(default_spec).build())
                .try_apply();
        }
    }
    Ok(console)
}

pub(crate) struct StartupMemory {
    pub limit: Option<usize>,
    pub stage: Option<usize>,
    pub shuffle: Option<usize>,
    pub worker_pool: Option<usize>,
}

pub(crate) struct StartupNetwork<'a> {
    pub listen_addr: Option<&'a str>,
    pub coordinator_url: Option<&'a str>,
    pub rpc_addr: Option<&'a str>,
}

pub(crate) fn startup(
    role: &str,
    worker: Option<&str>,
    threads: usize,
    memory: impl FnOnce() -> StartupMemory,
    scratch: Option<&std::path::Path>,
    network: StartupNetwork<'_>,
) {
    event("startup", || {
        #[cfg(unix)]
        let limits = {
            let mut limits = std::mem::MaybeUninit::<libc::rlimit>::uninit();
            // SAFETY: getrlimit initializes the provided struct on success.
            unsafe {
                (libc::getrlimit(libc::RLIMIT_NOFILE, limits.as_mut_ptr()) == 0).then(|| {
                    let limit = limits.assume_init();
                    [limit.rlim_cur, limit.rlim_max]
                })
            }
        };
        #[cfg(not(unix))]
        let limits: Option<[u64; 2]> = None;
        let memory = memory();
        json!({
            "role": role,
            "version": goose_control::ENGINE_VERSION,
            "engine_version": goose_control::ENGINE_VERSION,
            "git_sha": goose_control::GIT_SHA,
            "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
            "listen_addr": network.listen_addr,
            "coordinator_url": network.coordinator_url,
            "rpc_addr": network.rpc_addr,
            "scratch_dir": scratch,
            "scratch_free_bytes": scratch.and_then(free_bytes),
            "worker_id": worker,
            "pid": std::process::id(),
            "threads": threads,
            "memory_limit_bytes": memory.limit,
            "stage_memory_limit_bytes": memory.stage,
            "shuffle_pool_limit_bytes": memory.shuffle,
            "worker_pool_limit_bytes": memory.worker_pool,
            "fd_soft_limit": limits.map(|v| v[0]),
            "fd_hard_limit": limits.map(|v| v[1])
        })
    });
}

#[cfg(unix)]
fn free_bytes(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    // The configured directory can be created lazily on first spill.
    let root = path
        .ancestors()
        .find(|p| p.exists())
        .unwrap_or(std::path::Path::new("."));
    let path = std::ffi::CString::new(root.as_os_str().as_bytes()).ok()?;
    let mut stat = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: the path is NUL terminated; statvfs initializes stat on success.
    let stat = unsafe {
        if libc::statvfs(path.as_ptr(), stat.as_mut_ptr()) != 0 {
            return None;
        }
        stat.assume_init()
    };
    u64::try_from(u128::from(stat.f_bavail) * u128::from(stat.f_frsize)).ok()
}

#[cfg(not(unix))]
fn free_bytes(_: &std::path::Path) -> Option<u64> {
    None
}

/// Linux exposes the current descriptor count as the size of /proc/self/fd.
/// Sample once per process and update only currently active fragments.
#[cfg(target_os = "linux")]
type FdPeak = std::sync::Arc<std::sync::atomic::AtomicU64>;

#[cfg(target_os = "linux")]
fn count_fds() -> u64 {
    let path = "/proc/self/fd";
    let size = std::fs::metadata(path).map_or(0, |info| info.len());
    if size > 0 {
        return size;
    }
    // Older kernels return zero for st_size. Exclude read_dir's own descriptor.
    std::fs::read_dir(path)
        .and_then(|mut entries| entries.try_fold(0u64, |n, entry| entry.map(|_| n + 1)))
        .map_or(0, |n| n.saturating_sub(1))
}

#[cfg(target_os = "linux")]
fn start_fd_sampler(
    clock: std::sync::Arc<goose_ir::GlobalContext>,
) -> std::io::Result<std::sync::mpsc::Sender<std::sync::Weak<std::sync::atomic::AtomicU64>>> {
    use std::sync::atomic::Ordering;
    use std::sync::mpsc::RecvTimeoutError;
    use std::sync::mpsc::channel;
    let (sender, receiver) = channel::<std::sync::Weak<std::sync::atomic::AtomicU64>>();
    std::thread::Builder::new()
        .name("goose-fd-samples".into())
        .spawn(move || {
            let mut active = Vec::new();
            loop {
                if active.is_empty() {
                    let Ok(peak) = receiver.recv() else { return };
                    active.push(peak);
                }
                let until = clock.monotonic_ns().saturating_add(100_000_000);
                loop {
                    let remaining = until.saturating_sub(clock.monotonic_ns());
                    match receiver.recv_timeout(std::time::Duration::from_nanos(remaining)) {
                        Ok(peak) => active.push(peak),
                        Err(RecvTimeoutError::Timeout) => break,
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                    if clock.monotonic_ns() >= until {
                        break;
                    }
                }
                let count = count_fds();
                active.retain(|weak| {
                    if let Some(peak) = weak.upgrade() {
                        peak.fetch_max(count, Ordering::Relaxed);
                        true
                    } else {
                        false
                    }
                });
            }
        })?;
    Ok(sender)
}

pub(crate) fn observe(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    worker: String,
) -> goose_exec::distributed::cluster::FragmentObserver {
    use goose_exec::distributed::protocol::WireMessage;
    #[cfg(target_os = "linux")]
    let samples = start_fd_sampler(std::sync::Arc::clone(ctx)).ok();
    let clock = std::sync::Arc::clone(ctx);
    Box::new(move |execution, stage, fragment, attempt| {
        let worker = worker.clone();
        let clock = std::sync::Arc::clone(&clock);
        let start_ns = clock.monotonic_ns();
        #[cfg(target_os = "linux")]
        let fd = samples.as_ref().and_then(|sender| {
            let peak = FdPeak::new(std::sync::atomic::AtomicU64::new(count_fds()));
            sender.send(std::sync::Arc::downgrade(&peak)).ok()?;
            Some(peak)
        });
        let fields = move || {
            json!({"worker_id":worker, "execution_id":execution, "stage":stage,
            "fragment":fragment,"attempt":attempt})
        };
        event("fragment_started", &fields);
        Box::new(move |reply| {
            event("fragment_finished", || {
                let mut fields = fields();
                fields["elapsed_us"] = json!(clock.monotonic_ns().saturating_sub(start_ns) / 1_000);
                #[cfg(target_os = "linux")]
                let peak = fd
                    .map(|p| {
                        p.load(std::sync::atomic::Ordering::Relaxed)
                            .max(count_fds())
                    })
                    .filter(|count| *count > 0);
                #[cfg(not(target_os = "linux"))]
                let peak: Option<u64> = None;
                fields["sampled_process_fd_peak"] = json!(peak);
                match reply {
                    WireMessage::StageResult {
                        profile,
                        peak_memory_bytes,
                        ..
                    }
                    | WireMessage::SinkStageResult {
                        profile,
                        peak_memory_bytes,
                        ..
                    } => {
                        fields["outcome"] = json!("completed");
                        fields["rows_out"] = json!(profile.metrics.rows_out);
                        fields["output_bytes"] = json!(profile.metrics.output_bytes);
                        fields["spilled_bytes"] =
                            json!(profile.sum_metric(|node| node.metrics.spilled_bytes));
                        fields["bytes_scanned"] =
                            json!(profile.sum_metric(|node| node.metrics.bytes_scanned));
                        fields["peak_memory_bytes"] = json!(peak_memory_bytes);
                    }
                    WireMessage::Error { code, message, .. } => {
                        fields["outcome"] = json!("failed");
                        fields["error_code"] = json!(code.as_str());
                        fields["errno"] = json!(goose_io::execution_log::os_errno(message));
                        fields["file_category"] = json!(
                            ["sender_retained_frame", "receiver_batch", "operator_spill"]
                                .into_iter()
                                .find(
                                    |category| message.ends_with(&format!("[resource={category}]"))
                                )
                        );
                    }
                    _ => fields["outcome"] = json!("unexpected_reply"),
                }
                fields
            })
        })
    })
}
