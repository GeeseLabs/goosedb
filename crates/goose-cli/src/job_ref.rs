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

//! Local job references and the client-side cache of retained remote results.
//!
//! A reference names a remote job without repeating connection flags:
//!
//! - `job_…` — a bare job ID;
//! - `<connection>:job_…` — a job submitted through a named connection or Flock;
//! - `@last` — the most recent detached submission on this machine;
//! - `@<tag>` — the most recent detached submission recorded with `--tag <tag>`.
//!
//! `goose sql --detach` appends one line per submission to `recent_jobs.jsonl`
//! next to the Flock registry. Results fetched for local use are stored as
//! read-only `.goose` files under `<cache_dir>/jobs/<state_id>/<job_id>.goose`
//! and evicted least recently used first within the disk cache budget.

use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::time::SystemTime;

use serde::Deserialize;
use serde::Serialize;

use crate::error::CliError;

/// Reserved tag naming the most recent detached submission.
pub const LAST: &str = "last";
/// Goosefile table URI scheme for a cached job result, as in `uri = "job:@last"`.
pub const TABLE_URI_PREFIX: &str = "job:";
const RECENT_FILE: &str = "recent_jobs.jsonl";
const RECENT_KEEP: usize = 1000;
const RECENT_COMPACT_AT: usize = 2 * RECENT_KEEP;

/// One detached submission remembered for later references.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecentJob {
    pub job_id: String,
    /// Named connection or Flock that accepted the job. Absent for ad-hoc endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compute: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_id: Option<String>,
    #[serde(default)]
    pub submitted_at_ms: u64,
}

impl RecentJob {
    /// The reference printed after a detached submission.
    pub fn reference(&self) -> String {
        match &self.compute {
            Some(compute) => format!("{compute}:{}", self.job_id),
            None => self.job_id.clone(),
        }
    }

    /// Preferred affinity scope for follow-up requests: the durable state ID
    /// survives object-store coordinator restarts; otherwise the coordinator ID.
    pub fn affinity(&self) -> Option<&str> {
        self.state_id
            .as_deref()
            .filter(|s| !s.is_empty())
            .or_else(|| self.coordinator_id.as_deref().filter(|s| !s.is_empty()))
    }
}

/// A parsed job reference before it is matched against local history.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JobSpec {
    Id(String),
    Qualified { compute: String, id: String },
    Tag(String),
}

impl JobSpec {
    pub fn parse(raw: &str) -> exn::Result<Self, CliError> {
        let raw = raw.trim();
        if let Some(tag) = raw.strip_prefix('@') {
            return Ok(Self::Tag(tag_name(tag)?.to_owned()));
        }
        if let Some((compute, id)) = raw.rsplit_once(':') {
            if !is_compute_target(compute) || !goose_control::jobs::is_valid_job_id(id) {
                exn::bail!(invalid_reference(raw));
            }
            return Ok(Self::Qualified {
                compute: compute.to_owned(),
                id: id.to_owned(),
            });
        }
        if goose_control::jobs::is_valid_job_id(raw) {
            return Ok(Self::Id(raw.to_owned()));
        }
        exn::bail!(invalid_reference(raw))
    }

    /// Whether this text is written in reference syntax rather than as a plain job ID.
    pub fn is_reference_syntax(raw: &str) -> bool {
        matches!(Self::parse(raw), Ok(Self::Tag(_) | Self::Qualified { .. }))
    }
}

fn invalid_reference(raw: &str) -> CliError {
    let shown: String = raw.chars().take(80).collect();
    CliError::invalid_arg(format!(
        "Invalid job reference '{shown}'. Expected a job ID, <connection>:<job_id>, @last or @<tag>"
    ))
}

/// Validates a `--tag` value: a lowercase identifier other than the reserved `last`.
pub fn tag_name(tag: &str) -> exn::Result<&str, CliError> {
    if tag == LAST || is_compute_name(tag) {
        return Ok(tag);
    }
    exn::bail!(CliError::invalid_arg(format!(
        "Invalid job tag '{}'. Expected a lowercase identifier ([a-z][a-z0-9_-]{{0,62}})",
        tag.chars().take(80).collect::<String>()
    )))
}

fn is_compute_name(name: &str) -> bool {
    name.len() <= 63
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

fn is_compute_target(name: &str) -> bool {
    is_compute_name(name) || name.strip_prefix("flock://").is_some_and(is_compute_name)
}

/// Identifiers that are safe as a single cache path component.
fn is_scope(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && !id.starts_with('.')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

/// Root of per-user client state: `$XDG_CACHE_HOME/goose` or `~/.cache/goose`.
pub fn client_state_root() -> PathBuf {
    if let Some(cache) = crate::config::non_empty_env("XDG_CACHE_HOME") {
        return PathBuf::from(cache).join("goose");
    }
    if let Some(home) = crate::config::non_empty_env("HOME") {
        return PathBuf::from(home).join(".cache").join("goose");
    }
    std::env::temp_dir().join("goose")
}

/// `$GOOSE_FLOCK_DIR/../recent_jobs.jsonl`, defaulting beside the Flock registry.
pub fn recent_jobs_path() -> PathBuf {
    if let Some(dir) = crate::config::non_empty_env("GOOSE_FLOCK_DIR") {
        let dir = PathBuf::from(dir);
        if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
            return parent.join(RECENT_FILE);
        }
        return dir.join(RECENT_FILE);
    }
    client_state_root().join(RECENT_FILE)
}

fn now_ms() -> u64 {
    u64::try_from(goose_ir::GlobalContext::current().now_unix_millis()).unwrap_or(0)
}

fn private_dir(path: &Path) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)
}

fn open_private(path: &Path, options: &mut fs::OpenOptions) -> io::Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

/// Appends a detached submission to the local history. History is advisory:
/// callers report a failure as a warning rather than failing the submission.
pub fn record(path: &Path, mut job: RecentJob) -> io::Result<()> {
    if job.submitted_at_ms == 0 {
        job.submitted_at_ms = now_ms();
    }
    if let Some(parent) = path.parent() {
        private_dir(parent)?;
    }
    let mut line = serde_json::to_vec(&job).map_err(io::Error::other)?;
    line.push(b'\n');
    // One write of a short line in append mode keeps concurrent submitters from interleaving.
    open_private(path, fs::OpenOptions::new().create(true).append(true))?.write_all(&line)?;
    let entries = load(path)?;
    if entries.len() >= RECENT_COMPACT_AT {
        let mut text = Vec::new();
        for entry in &entries[entries.len() - RECENT_KEEP..] {
            serde_json::to_writer(&mut text, entry).map_err(io::Error::other)?;
            text.push(b'\n');
        }
        let staged = path.with_extension(format!("jsonl.{}", goose_io::new_run_id()));
        open_private(&staged, fs::OpenOptions::new().create_new(true).write(true))?
            .write_all(&text)?;
        fs::rename(&staged, path)?;
    }
    Ok(())
}

/// Reads the history oldest first, skipping lines this version does not understand.
pub fn load(path: &Path) -> io::Result<Vec<RecentJob>> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    Ok(text
        .lines()
        .filter_map(|line| serde_json::from_str::<RecentJob>(line).ok())
        .filter(|job| goose_control::jobs::is_valid_job_id(&job.job_id))
        .collect())
}

/// Matches a reference against local history. Bare IDs and qualified references
/// resolve without history; history only adds the coordinator and state identity.
pub fn resolve(spec: &JobSpec, history: &[RecentJob]) -> exn::Result<RecentJob, CliError> {
    let newest =
        |pred: &dyn Fn(&RecentJob) -> bool| history.iter().rev().find(|j| pred(j)).cloned();
    match spec {
        JobSpec::Id(id) => Ok(newest(&|j| j.job_id == *id).unwrap_or_else(|| RecentJob {
            job_id: id.clone(),
            ..Default::default()
        })),
        JobSpec::Qualified { compute, id } => Ok(newest(&|j| {
            j.job_id == *id && j.compute.as_deref() == Some(compute.as_str())
        })
        .unwrap_or_else(|| RecentJob {
            job_id: id.clone(),
            compute: Some(compute.clone()),
            ..Default::default()
        })),
        JobSpec::Tag(tag) if tag == LAST => newest(&|_| true).ok_or_else(|| {
            CliError::invalid_arg(
                "No recent detached job. Submit one with goose sql --detach first.",
            )
            .into()
        }),
        JobSpec::Tag(tag) => {
            newest(&|j| j.tag.as_deref() == Some(tag.as_str())).ok_or_else(|| {
                CliError::invalid_arg(format!(
                    "No recent detached job tagged '{tag}'. Submit one with goose sql --detach --tag {tag}."
                ))
                .into()
            })
        }
    }
}

/// Parses and resolves a reference against the history file.
pub fn lookup(raw: &str) -> exn::Result<RecentJob, CliError> {
    let spec = JobSpec::parse(raw)?;
    let history = match spec {
        JobSpec::Id(_) | JobSpec::Qualified { .. } => load(&recent_jobs_path()).unwrap_or_default(),
        JobSpec::Tag(_) => load(&recent_jobs_path()).map_err(CliError::from_output)?,
    };
    resolve(&spec, &history)
}

/// Finds `job('<ref>')` calls outside strings and comments, returning their byte
/// ranges and unquoted references. Scripts that do not tokenize are left to the parser.
pub fn job_function_calls(sql: &str) -> Vec<(std::ops::Range<usize>, String)> {
    use goose_parser::Kind;
    let Ok(tokens) = goose_parser::lex(sql) else {
        return Vec::new();
    };
    let tokens: Vec<_> = tokens
        .into_iter()
        .filter(|t| t.kind != Kind::Trivia)
        .collect();
    tokens
        .windows(4)
        .enumerate()
        .filter_map(|(idx, w)| {
            let [name, open, arg, close] = w else {
                return None;
            };
            if idx > 0 && tokens[idx - 1].text == "." {
                return None;
            }
            let call = name.kind == Kind::Word
                && name.text.eq_ignore_ascii_case("job")
                && open.text == "("
                && arg.kind == Kind::String
                && close.text == ")";
            let inner = arg.text.strip_prefix('\'')?.strip_suffix('\'')?;
            call.then(|| (name.span.start..close.span.end, inner.replace("''", "'")))
        })
        .collect()
}

/// Client-side cache of retained remote results as `.goose` files.
#[derive(Clone, Debug)]
pub struct ResultCache {
    root: PathBuf,
    budget: u64,
}

impl ResultCache {
    /// Uses `<cache_dir>/jobs`, or `jobs` under the client state root without a cache directory.
    pub fn new(settings: &goose_io::CacheSettings) -> Self {
        let base = settings.cache_dir.clone().unwrap_or_else(client_state_root);
        Self {
            root: base.join("jobs"),
            budget: settings.cache_disk_bytes,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn with_root(root: PathBuf, budget: u64) -> Self {
        Self { root, budget }
    }

    pub fn budget(&self) -> u64 {
        self.budget
    }

    /// The state that owns a job: the durable state ID, else the coordinator ID.
    pub fn scope(job: &RecentJob) -> Option<&str> {
        job.state_id
            .as_deref()
            .filter(|s| is_scope(s))
            .or_else(|| job.coordinator_id.as_deref().filter(|s| is_scope(s)))
    }

    /// Finds a cached result and marks it recently used.
    pub fn get(&self, job: &RecentJob) -> Option<PathBuf> {
        if !goose_control::jobs::is_valid_job_id(&job.job_id) {
            return None;
        }
        let file = format!("{}.goose", job.job_id);
        let found = match Self::scope(job) {
            Some(scope) => Some(self.root.join(scope).join(&file)).filter(|p| p.is_file()),
            // Job IDs are unique per state; without a scope accept the newest copy.
            None => fs::read_dir(&self.root)
                .ok()?
                .filter_map(Result::ok)
                .map(|e| e.path().join(&file))
                .filter(|p| p.is_file())
                .max_by_key(|p| modified(p)),
        }?;
        if let Ok(f) = fs::File::options().append(true).open(&found) {
            let _ =
                f.set_modified(SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(now_ms()));
        }
        Some(found)
    }

    /// Atomically publishes a result, then evicts least recently used entries over budget.
    pub fn put(
        &self,
        scope: &str,
        job_id: &str,
        schema: &goose_ir::Schema,
        batches: &[goose_vector::RowVector],
    ) -> exn::Result<PathBuf, CliError> {
        if !is_scope(scope) || !goose_control::jobs::is_valid_job_id(job_id) {
            exn::bail!(CliError::internal("Invalid job cache key"));
        }
        let dir = self.root.join(scope);
        private_dir(&dir).map_err(CliError::from_output)?;
        let dest = dir.join(format!("{job_id}.goose"));
        let staged = dir.join(format!(".{job_id}.{}.tmp", goose_io::new_run_id()));
        let written = goose_io::write_goose_file(
            &staged,
            schema,
            batches,
            Default::default(),
            &[],
            goose_io::SinkWriteMode::Overwrite,
        )
        .map_err(CliError::from_io)
        .and_then(|_| {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&staged, fs::Permissions::from_mode(0o600))
                    .map_err(CliError::from_output)?;
            }
            fs::File::open(&staged)
                .and_then(|f| f.sync_all())
                .map_err(CliError::from_output)?;
            fs::rename(&staged, &dest).map_err(CliError::from_output)?;
            Ok(())
        });
        if written.is_err() {
            let _ = fs::remove_file(&staged);
        }
        written?;
        self.evict(&dest);
        Ok(dest)
    }

    /// Removes the least recently used files until the cache fits its budget.
    /// The entry just written is kept even when it alone exceeds the budget.
    pub fn evict(&self, keep: &Path) {
        let Ok(scopes) = fs::read_dir(&self.root) else {
            return;
        };
        let mut files: Vec<(SystemTime, u64, PathBuf)> = scopes
            .filter_map(Result::ok)
            .filter_map(|scope| fs::read_dir(scope.path()).ok())
            .flatten()
            .filter_map(Result::ok)
            .filter(|e| e.path().extension().is_some_and(|x| x == "goose"))
            .filter_map(|e| {
                let meta = e.metadata().ok()?;
                meta.is_file().then(|| {
                    (
                        meta.modified().unwrap_or(SystemTime::UNIX_EPOCH),
                        meta.len(),
                        e.path(),
                    )
                })
            })
            .collect();
        let mut total: u64 = files.iter().map(|(_, len, _)| len).sum();
        files.sort();
        for (_, len, path) in files {
            if total <= self.budget {
                break;
            }
            if path != keep && fs::remove_file(&path).is_ok() {
                total = total.saturating_sub(len);
            }
        }
    }
}

fn modified(path: &Path) -> SystemTime {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH)
}
