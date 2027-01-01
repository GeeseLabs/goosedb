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

// The build scripts also load global.rs by path, which changes the child module directory.
#[path = "runtime/mod.rs"]
mod simulation;
use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::future::Future;
use std::hash::BuildHasher;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::OnceLock;
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use runtime::Clock;
use runtime::EntropyDomain;
use runtime::SimRuntime;

#[derive(Clone, Copy)]
enum HostMode {
    System,
    Hermetic,
}

// Gather the live operations in one place so the rest of the workspace can use
// the same configuration and make deterministic overrides in tests.
#[expect(
    clippy::disallowed_methods,
    clippy::disallowed_types,
    reason = "GlobalContext is the sole host OS boundary"
)]
impl HostMode {
    fn env(self, key: &OsStr) -> Option<OsString> {
        match self {
            Self::System => std::env::var_os(key),
            Self::Hermetic => None,
        }
    }

    fn now(self) -> SystemTime {
        match self {
            Self::System => SystemTime::now(),
            Self::Hermetic => UNIX_EPOCH,
        }
    }

    /// Elapsed time is not a host input, so isolated contexts read it too:
    /// deadlines must expire even when wall-clock time is fixed.
    fn monotonic_ns(self) -> u64 {
        static ORIGIN: LazyLock<std::time::Instant> = LazyLock::new(std::time::Instant::now);
        // Start at 1 so a reading is never mistaken for an unset deadline.
        u64::try_from(ORIGIN.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .saturating_add(1)
    }

    fn entropy(self, domain: EntropyDomain) -> u64 {
        std::hash::RandomState::new().hash_one(domain)
    }

    fn parallelism(self) -> usize {
        match self {
            Self::System => std::thread::available_parallelism().map_or(8, |value| value.get()),
            Self::Hermetic => 1,
        }
    }

    fn read(self, path: &Path) -> io::Result<Vec<u8>> {
        match self {
            Self::System => std::fs::read(path),
            Self::Hermetic => Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!(
                    "Host file is outside the isolated context: {}",
                    path.display()
                ),
            )),
        }
    }

    fn is_file(self, path: &Path) -> bool {
        matches!(self, Self::System) && path.is_file()
    }

    fn read_limited(self, path: &Path, limit: usize) -> io::Result<Vec<u8>> {
        if matches!(self, Self::Hermetic) {
            return self.read(path);
        }
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(limit as u64)
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CgroupMount {
    mount_root: String,
    mount_point: String,
}

#[derive(Default)]
struct CgroupMounts {
    v2: Vec<CgroupMount>,
    v1_cpu: Vec<CgroupMount>,
    v1_memory: Vec<CgroupMount>,
}

fn unescape_mountinfo_field(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && bytes[i + 1..i + 4]
                .iter()
                .all(|b| (b'0'..=b'7').contains(b))
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_proc_mountinfo_cgroups(raw: &str) -> CgroupMounts {
    let mut mounts = CgroupMounts::default();
    for line in raw.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let mut left_fields = left.split_whitespace();
        let Some(mount_root_raw) = left_fields.nth(3) else {
            continue;
        };
        let Some(mount_point_raw) = left_fields.next() else {
            continue;
        };

        let mut right_fields = right.split_whitespace();
        let Some(fs_type @ ("cgroup" | "cgroup2")) = right_fields.next() else {
            continue;
        };
        let Some(_) = right_fields.next() else {
            continue;
        };
        let super_opts = right_fields.next().unwrap_or("");

        let mount = CgroupMount {
            mount_root: unescape_mountinfo_field(mount_root_raw),
            mount_point: unescape_mountinfo_field(mount_point_raw),
        };
        if fs_type == "cgroup2" {
            mounts.v2.push(mount);
        } else {
            let mut has_cpu = false;
            let mut has_mem = false;
            for opt in super_opts.split(',') {
                match opt {
                    "cpu" => has_cpu = true,
                    "memory" => has_mem = true,
                    _ => {}
                }
            }
            if has_cpu {
                mounts.v1_cpu.push(mount.clone());
            }
            if has_mem {
                mounts.v1_memory.push(mount);
            }
        }
    }
    mounts
}

fn split_cgroup_segments(path: &str) -> Vec<&str> {
    path.split('/')
        .filter(|seg| !seg.is_empty() && *seg != "." && *seg != "..")
        .collect()
}

fn cgroup_ancestor_dirs_from_segments(mount_point: &str, rel_parts: &[&str]) -> Vec<PathBuf> {
    let base = PathBuf::from(mount_point);
    let mut dirs = Vec::with_capacity(rel_parts.len() + 1);
    for depth in (0..=rel_parts.len()).rev() {
        let mut dir = base.clone();
        for seg in &rel_parts[..depth] {
            dir.push(seg);
        }
        dirs.push(dir);
    }
    dirs
}

/// Candidate ancestor chains (leaf-first up to `mount_point`) for a `/proc/self/cgroup`
/// entry against one `/proc/self/mountinfo` cgroup mount.
///
/// When `rel` starts with `mount_root` (standard host root `"/"` or `--cgroupns=host`
/// bind-mounted subtree), strip `mount_root` first. If `mount_root` is non-root and
/// `rel` is already namespace-relative (container cgroup namespace), also allow probing
/// `rel` under `mount_point`, guarded by leaf existence and exact PID membership.
fn candidate_cgroup_ancestors(mount: &CgroupMount, rel: &str) -> Vec<Vec<PathBuf>> {
    let root_parts = split_cgroup_segments(&mount.mount_root);
    let rel_parts = split_cgroup_segments(rel);
    let mut candidates = Vec::new();
    if let Some(stripped) = rel_parts.strip_prefix(root_parts.as_slice()) {
        candidates.push(cgroup_ancestor_dirs_from_segments(
            &mount.mount_point,
            stripped,
        ));
    }
    if !root_parts.is_empty() {
        candidates.push(cgroup_ancestor_dirs_from_segments(
            &mount.mount_point,
            &rel_parts,
        ));
    }
    candidates
}

/// Parses `/proc/self/cgroup` into `(v2_unified_rel, v1_memory_rel, v1_cpu_rel)`.
fn parse_proc_cgroup_paths(raw: &str) -> (Option<String>, Option<String>, Option<String>) {
    let mut v2 = None;
    let mut v1_mem = None;
    let mut v1_cpu = None;
    for line in raw.lines() {
        let mut fields = line.splitn(3, ':');
        let Some(id) = fields.next() else {
            continue;
        };
        let Some(controllers) = fields.next() else {
            continue;
        };
        let Some(path) = fields.next() else {
            continue;
        };
        let path = path.trim_end_matches('\r');
        if id == "0" && controllers.is_empty() {
            v2 = Some(path.to_owned());
        } else {
            for ctrl in controllers.split(',') {
                match ctrl {
                    "memory" => v1_mem = Some(path.to_owned()),
                    "cpu" => v1_cpu = Some(path.to_owned()),
                    _ => {}
                }
            }
        }
    }
    (v2, v1_mem, v1_cpu)
}

/// Parses a Linux cgroup v2 `cpu.max` file (`"$MAX $PERIOD"`), rounding fractional cores up.
fn parse_cgroup_v2_cpu_max(raw: &str) -> Option<usize> {
    let mut parts = raw.split_whitespace();
    let quota_str = parts.next()?;
    if quota_str.eq_ignore_ascii_case("max") {
        return None;
    }
    let quota = quota_str.parse::<u64>().ok()?;
    let period = parts.next()?.parse::<u64>().ok()?;
    if quota == 0 || period == 0 {
        return None;
    }
    let cores = quota.div_ceil(period).max(1);
    usize::try_from(cores).ok()
}

/// Parses Linux cgroup v1 `cpu.cfs_quota_us` and `cpu.cfs_period_us`, rounding fractional cores up.
fn parse_cgroup_v1_cpu_quota(quota_raw: &str, period_raw: &str) -> Option<usize> {
    let quota = quota_raw.trim().parse::<i64>().ok()?;
    let period = period_raw.trim().parse::<i64>().ok()?;
    if quota <= 0 || period <= 0 {
        return None;
    }
    let cores = (quota as u64).div_ceil(period as u64).max(1);
    usize::try_from(cores).ok()
}

// Linux and Darwin's 64-bit POSIX ABIs use two consecutive signed longs for timespec.
// Keep the platform clock and its ABI here alongside the other host observations.
#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn native_clock_ns(clock: i32) -> Option<u64> {
    use std::ffi::c_int;
    use std::ffi::c_long;
    #[repr(C)]
    struct Timespec {
        seconds: c_long,
        nanoseconds: c_long,
    }
    unsafe extern "C" {
        fn clock_gettime(id: c_int, time: *mut Timespec) -> c_int;
    }
    let mut time = Timespec {
        seconds: 0,
        nanoseconds: 0,
    };
    // SAFETY: time is a writable, aligned timespec for the target C ABI.
    (unsafe { clock_gettime(clock, &mut time) } == 0)
        .then(|| time.seconds as u64 * 1_000_000_000 + time.nanoseconds as u64)
}

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn native_thread_cpu_ns() -> Option<u64> {
    #[cfg(target_os = "linux")]
    const THREAD_CPU: i32 = 3;
    #[cfg(target_os = "macos")]
    const THREAD_CPU: i32 = 16;
    native_clock_ns(THREAD_CPU)
}

#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
)))]
fn native_thread_cpu_ns() -> Option<u64> {
    None
}

#[cfg(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
))]
fn native_open_file_limit() -> Option<usize> {
    use std::ffi::c_int;
    #[cfg(target_os = "linux")]
    const RLIMIT_NOFILE: c_int = 7;
    #[cfg(target_os = "macos")]
    const RLIMIT_NOFILE: c_int = 8;
    #[repr(C)]
    struct Rlimit {
        cur: u64,
        max: u64,
    }
    unsafe extern "C" {
        fn getrlimit(resource: c_int, rlp: *mut Rlimit) -> c_int;
    }
    let mut limit = Rlimit { cur: 0, max: 0 };
    // SAFETY: limit is a writable, aligned rlimit for the target 64-bit POSIX C ABI.
    if unsafe { getrlimit(RLIMIT_NOFILE, &mut limit) } != 0 || limit.cur == 0 {
        return None;
    }
    Some(usize::try_from(limit.cur).unwrap_or(usize::MAX))
}

#[cfg(not(all(
    target_pointer_width = "64",
    any(target_os = "linux", target_os = "macos")
)))]
fn native_open_file_limit() -> Option<usize> {
    None
}

fn parse_proc_open_file_limit(raw: &str) -> Option<usize> {
    for line in raw.lines() {
        if let Some(rest) = line.strip_prefix("Max open files")
            && let Some(soft) = rest.split_whitespace().next()
        {
            if soft.eq_ignore_ascii_case("unlimited") {
                return Some(usize::MAX);
            }
            if let Ok(limit) = soft.parse::<usize>()
                && limit > 0
            {
                return Some(limit);
            }
        }
    }
    None
}

pub(crate) fn parse_cgroup_limit(raw: &str) -> Option<usize> {
    let value = raw.trim().parse::<u64>().ok()?;
    if value == 0 || value >= 1 << 60 {
        return None;
    }
    usize::try_from(value).ok()
}

/// Explicit host configuration and lazily initialized per-context services.
type RssProbe = Arc<dyn Fn() -> Option<usize> + Send + Sync>;
type PurgeHook = Arc<dyn Fn() + Send + Sync>;

static ALLOCATOR_PURGE_HOOK: OnceLock<fn()> = OnceLock::new();
const UNSET_PURGE_NS: u64 = u64::MAX;

/// Registers the process-wide allocator dirty-page purge hook (e.g. jemalloc `arena.<all>.purge`).
pub fn register_allocator_purge_hook(hook: fn()) {
    let _ = ALLOCATOR_PURGE_HOOK.set(hook);
}

#[cfg(target_os = "linux")]
fn native_page_size() -> usize {
    use std::ffi::c_int;
    use std::ffi::c_long;
    // `_SC_PAGESIZE` is 30 across Linux x86_64/aarch64 glibc and musl.
    const SC_PAGESIZE: c_int = 30;
    unsafe extern "C" {
        fn sysconf(name: c_int) -> c_long;
    }
    // SAFETY: `sysconf(_SC_PAGESIZE)` is a read-only POSIX query returning OS page size.
    let size = unsafe { sysconf(SC_PAGESIZE) };
    usize::try_from(size)
        .ok()
        .filter(|&v| v > 0)
        .unwrap_or(4096)
}

/// Parses Linux `/proc/self/statm` (`size resident shared ...`) into anonymous RSS bytes
/// (`resident.saturating_sub(shared) * page_size`), excluding kernel-reclaimable file-backed
/// executable and shared-library pages so read-only mappings do not crowd out heap headroom.
/// Falls back to `resident * page_size` if the third (`shared`) column is missing or malformed.
#[cfg(target_os = "linux")]
fn parse_proc_statm_rss_bytes(statm: &str, page_size: usize) -> Option<usize> {
    let mut fields = statm.split_whitespace();
    let _size = fields.next()?;
    let resident_pages = fields.next()?.parse::<usize>().ok()?;
    let shared_pages = fields
        .next()
        .and_then(|field| field.parse::<usize>().ok())
        .unwrap_or(0);
    resident_pages
        .saturating_sub(shared_pages)
        .checked_mul(page_size)
}

pub struct GlobalContext {
    host: HostMode,
    env: HashMap<OsString, Option<OsString>>,
    home: Option<PathBuf>,
    working_dir: Option<PathBuf>,
    clock: Option<SystemTime>,
    monotonic: Option<Arc<dyn Clock>>,
    simulation: Option<Arc<SimRuntime>>,
    parallelism: Option<usize>,
    cgroup_limit: Option<Option<usize>>,
    open_file_limit: Option<Option<usize>>,
    process_rss_probe: Option<RssProbe>,
    allocator_purge: Option<PurgeHook>,
    last_allocator_purge_ns: Arc<AtomicU64>,
    files: HashMap<PathBuf, Vec<u8>>,
    cached_parallelism: OnceLock<usize>,
    cached_cgroup_limit: OnceLock<Option<usize>>,
    cached_memory_capacity: OnceLock<Option<usize>>,
    services: runtime::InstanceServices,
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<GlobalContext>>> = const { RefCell::new(None) };
}

/// Restores the previous context when dropped on the entering thread.
#[must_use]
pub struct GlobalContextGuard(
    Option<Arc<GlobalContext>>,
    std::marker::PhantomData<std::rc::Rc<()>>,
);

impl Drop for GlobalContextGuard {
    fn drop(&mut self) {
        CURRENT.with(|current| current.replace(self.0.take()));
    }
}

impl GlobalContext {
    /// Process-unique even when independent hosts use identical clocks and entropy.
    pub fn next_opaque_id() -> u64 {
        static NEXT_OPAQUE_ID: AtomicU64 = AtomicU64::new(0);
        NEXT_OPAQUE_ID
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1)
    }

    /// Derives a database instance with fresh caches and metrics under this runtime.
    pub fn fork_instance(&self) -> Arc<Self> {
        Arc::new(Self {
            host: self.host,
            env: self.env.clone(),
            home: self.home.clone(),
            working_dir: self.working_dir.clone(),
            clock: self.clock,
            monotonic: self.monotonic.clone(),
            simulation: self.simulation.clone(),
            parallelism: self.parallelism,
            cgroup_limit: self.cgroup_limit,
            open_file_limit: self.open_file_limit,
            process_rss_probe: self.process_rss_probe.clone(),
            allocator_purge: self.allocator_purge.clone(),
            last_allocator_purge_ns: Arc::clone(&self.last_allocator_purge_ns),
            files: self.files.clone(),
            cached_parallelism: OnceLock::new(),
            cached_cgroup_limit: OnceLock::new(),
            cached_memory_capacity: OnceLock::new(),
            services: self.services.fork(),
        })
    }

    /// Context active on this thread, or the private unentered fallback context.
    pub fn current() -> Arc<Self> {
        static UNENTERED_FALLBACK: OnceLock<Arc<GlobalContext>> = OnceLock::new();
        CURRENT.with(|current| {
            current.borrow().clone().unwrap_or_else(|| {
                UNENTERED_FALLBACK
                    .get_or_init(|| {
                        GlobalContextBuilder::new(HostMode::System, Default::default()).build()
                    })
                    .clone()
            })
        })
    }

    /// Returns the lexically entered context on this thread, if any, without
    /// consulting any process-wide ambient fallback.
    pub fn entered() -> Option<Arc<Self>> {
        CURRENT.with(|current| current.borrow().clone())
    }

    /// Enters a context for a synchronous scope.
    pub fn enter(self: &Arc<Self>) -> GlobalContextGuard {
        GlobalContextGuard(
            CURRENT.with(|current| current.replace(Some(self.clone()))),
            std::marker::PhantomData,
        )
    }

    /// Enters a context on every poll, including after an executor moves the future.
    pub fn scope<F: Future>(self: &Arc<Self>, future: F) -> WithGlobalContext<F> {
        WithGlobalContext {
            ctx: self.clone(),
            future: Box::pin(future),
        }
    }

    /// Uses the host unless a setting is explicitly overridden.
    pub fn builder_from_host() -> GlobalContextBuilder {
        GlobalContextBuilder::new(HostMode::System, Self::current().services.fork())
    }

    /// Uses only configured host inputs and fixed defaults.
    pub fn isolated() -> GlobalContextBuilder {
        GlobalContextBuilder::new(HostMode::Hermetic, Self::current().services.fork())
    }

    /// Returns true when this context was constructed with [`GlobalContext::isolated`]
    /// so ambient host files and link-local metadata probes remain disabled.
    pub fn is_isolated(&self) -> bool {
        matches!(self.host, HostMode::Hermetic)
    }

    pub fn env_var_os(&self, key: impl AsRef<OsStr>) -> Option<OsString> {
        let key = key.as_ref();
        match self.env.get(key) {
            Some(value) => value.clone(),
            None => self.host.env(key),
        }
    }

    pub fn env_var(&self, key: impl AsRef<OsStr>) -> Option<String> {
        self.env_var_os(key)?.into_string().ok()
    }

    pub fn non_empty_env(&self, key: impl AsRef<OsStr>) -> Option<String> {
        self.env_var(key).filter(|value| !value.trim().is_empty())
    }

    pub fn home_dir(&self) -> Option<PathBuf> {
        self.home.clone().or_else(|| {
            let key = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            self.env_var_os(key)
                .filter(|value| !value.is_empty())
                .map(PathBuf::from)
        })
    }

    /// Resolves a data path without opening the target or following symlinks.
    pub fn absolute_path(&self, path: impl AsRef<Path>) -> io::Result<PathBuf> {
        let path = path.as_ref();
        if path.is_absolute() {
            return Ok(path.to_owned());
        }
        if path.as_os_str().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Empty data path",
            ));
        }
        if let Some(base) = &self.working_dir {
            let absolute = base.join(path);
            if !base.is_absolute() || !absolute.is_absolute() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Working directory must be absolute",
                ));
            }
            return Ok(absolute);
        }
        match self.host {
            HostMode::System => std::path::absolute(path),
            HostMode::Hermetic => Err(io::Error::new(
                io::ErrorKind::NotFound,
                "No working directory configured for relative paths",
            )),
        }
    }

    /// Wall-clock time. Under a simulation runtime it is the fixed start time (or the
    /// Unix epoch) plus elapsed virtual time.
    pub fn now_system_time(&self) -> SystemTime {
        if let Some(runtime) = &self.simulation {
            let start = self.clock.unwrap_or(UNIX_EPOCH);
            // Virtual time is at most `u64::MAX` nanoseconds (about 584 years). A platform
            // that cannot represent the sum has no meaningful wall-clock answer.
            return start
                .checked_add(Duration::from_nanos(runtime.now_ns()))
                .expect("virtual time exceeds the platform's wall-clock range");
        }
        self.clock.unwrap_or_else(|| self.host.now())
    }

    /// Monotonic nanoseconds on the process's real host clock.
    pub fn host_monotonic_ns() -> u64 {
        HostMode::System.monotonic_ns()
    }

    /// Monotonic nanoseconds for deadlines and timeouts. Unlike
    /// [`now_system_time`](Self::now_system_time), it advances under a fixed wall clock.
    /// A simulation runtime is the only clock while installed, so deadlines and the
    /// cooperative scheduler always read the same virtual time.
    pub fn monotonic_ns(&self) -> u64 {
        if let Some(runtime) = &self.simulation {
            return runtime.now_ns();
        }
        match &self.monotonic {
            Some(clock) => clock.now_ns(),
            None => self.host.monotonic_ns(),
        }
    }

    /// The simulation runtime installed on this context, if any.
    pub fn simulation(&self) -> Option<&Arc<SimRuntime>> {
        self.simulation.as_ref()
    }

    /// A 64-bit value from `domain`: seeded under a simulation runtime, otherwise
    /// drawn from host randomness.
    pub fn entropy_u64(&self, domain: EntropyDomain) -> u64 {
        match &self.simulation {
            Some(runtime) => runtime.next_u64(domain),
            None => self.host.entropy(domain),
        }
    }

    pub fn now_unix_secs(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000_000_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_millis(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_micros(&self) -> i64 {
        self.now_unix_nanos()
            .div_euclid(1_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    }

    pub fn now_unix_nanos(&self) -> i128 {
        match self.now_system_time().duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_nanos() as i128,
            Err(error) => -(error.duration().as_nanos() as i128),
        }
    }

    /// CPU time consumed by the calling thread when provided by this host. Under a
    /// simulation runtime every logical driver runs on one thread, so this is virtual
    /// time and never the host's thread clock.
    pub fn thread_cpu_time_ns(&self) -> Option<u64> {
        if let Some(runtime) = &self.simulation {
            return Some(runtime.now_ns());
        }
        if matches!(self.host, HostMode::Hermetic) {
            return None;
        }
        native_thread_cpu_ns()
    }

    fn host_dir_exists(&self, dir: &Path) -> bool {
        let norm = normalized_path(dir);
        if self
            .files
            .keys()
            .any(|k| k != &norm && k.starts_with(&norm))
        {
            return true;
        }
        matches!(self.host, HostMode::System) && norm.is_dir()
    }

    fn pid_listed_in_file(&self, path: &Path, pid_str: &str) -> bool {
        self.read_host_to_string(path)
            .is_ok_and(|raw| raw.lines().any(|line| line.trim() == pid_str))
    }

    fn verify_v2_pid_membership(&self, ancestors: &[PathBuf], pid_str: &str) -> bool {
        let Some(leaf) = ancestors.first() else {
            return false;
        };
        if !self.host_dir_exists(leaf) {
            return false;
        }
        if self.pid_listed_in_file(&leaf.join("cgroup.procs"), pid_str) {
            return true;
        }
        if self
            .read_host_to_string(leaf.join("cgroup.type"))
            .is_ok_and(|raw| raw.trim() == "threaded")
        {
            for ancestor in ancestors.iter().skip(1) {
                if self
                    .read_host_to_string(ancestor.join("cgroup.type"))
                    .is_ok_and(|raw| raw.trim() == "threaded")
                {
                    continue;
                }
                return self.pid_listed_in_file(&ancestor.join("cgroup.procs"), pid_str);
            }
        }
        false
    }

    fn verify_v1_pid_membership(&self, ancestors: &[PathBuf], pid_str: &str) -> bool {
        let Some(leaf) = ancestors.first() else {
            return false;
        };
        if !self.host_dir_exists(leaf) {
            return false;
        }
        self.pid_listed_in_file(&leaf.join("cgroup.procs"), pid_str)
            || self.pid_listed_in_file(&leaf.join("tasks"), pid_str)
    }

    fn resolve_cgroup_mounts(&self) -> CgroupMounts {
        if let Ok(raw) = self.read_host_to_string("/proc/self/mountinfo") {
            return parse_proc_mountinfo_cgroups(&raw);
        }
        CgroupMounts {
            v2: vec![CgroupMount {
                mount_root: "/".to_owned(),
                mount_point: "/sys/fs/cgroup".to_owned(),
            }],
            v1_cpu: vec![
                CgroupMount {
                    mount_root: "/".to_owned(),
                    mount_point: "/sys/fs/cgroup/cpu".to_owned(),
                },
                CgroupMount {
                    mount_root: "/".to_owned(),
                    mount_point: "/sys/fs/cgroup/cpu,cpuacct".to_owned(),
                },
            ],
            v1_memory: vec![CgroupMount {
                mount_root: "/".to_owned(),
                mount_point: "/sys/fs/cgroup/memory".to_owned(),
            }],
        }
    }

    fn probe_cgroup_min(
        &self,
        select_v1_rel: fn(Option<String>, Option<String>) -> Option<String>,
        select_v1_mounts: fn(&CgroupMounts) -> &[CgroupMount],
        read_v2: impl Fn(&Path) -> Option<usize>,
        read_v1: impl Fn(&Path) -> Option<usize>,
    ) -> Option<usize> {
        let has_override = !self.files.is_empty();
        if !has_override && (matches!(self.host, HostMode::Hermetic) || !cfg!(target_os = "linux"))
        {
            return None;
        }
        let cgroup_raw = self.read_host_to_string("/proc/self/cgroup").ok()?;
        let (v2_rel, v1_mem_rel, v1_cpu_rel) = parse_proc_cgroup_paths(&cgroup_raw);
        let v1_rel = select_v1_rel(v1_mem_rel, v1_cpu_rel);
        if v2_rel.is_none() && v1_rel.is_none() {
            return None;
        }
        let mounts = self.resolve_cgroup_mounts();
        let pid_str = std::process::id().to_string();

        let mut min_limit: Option<usize> = None;
        let mut observe = |limit: Option<usize>| {
            if let Some(v) = limit.filter(|&n| n > 0) {
                min_limit = Some(min_limit.map_or(v, |prev| prev.min(v)));
            }
        };

        if let Some(rel) = v2_rel.as_deref() {
            for mount in &mounts.v2 {
                for ancestors in candidate_cgroup_ancestors(mount, rel) {
                    if !self.verify_v2_pid_membership(&ancestors, &pid_str) {
                        continue;
                    }
                    for dir in &ancestors {
                        observe(read_v2(dir));
                    }
                }
            }
        }
        if let Some(rel) = v1_rel.as_deref() {
            for mount in select_v1_mounts(&mounts) {
                for ancestors in candidate_cgroup_ancestors(mount, rel) {
                    if !self.verify_v1_pid_membership(&ancestors, &pid_str) {
                        continue;
                    }
                    for dir in &ancestors {
                        observe(read_v1(dir));
                    }
                }
            }
        }
        min_limit
    }

    fn probe_cgroup_cpu_limit(&self) -> Option<usize> {
        self.probe_cgroup_min(
            |_, v1_cpu| v1_cpu,
            |mounts| &mounts.v1_cpu,
            |dir| {
                self.read_host_to_string(dir.join("cpu.max"))
                    .ok()
                    .and_then(|raw| parse_cgroup_v2_cpu_max(&raw))
            },
            |dir| {
                let quota = self
                    .read_host_to_string(dir.join("cpu.cfs_quota_us"))
                    .ok()?;
                let period = self
                    .read_host_to_string(dir.join("cpu.cfs_period_us"))
                    .ok()?;
                parse_cgroup_v1_cpu_quota(&quota, &period)
            },
        )
    }

    fn probe_cgroup_memory_limit(&self) -> Option<usize> {
        self.probe_cgroup_min(
            |v1_mem, _| v1_mem,
            |mounts| &mounts.v1_memory,
            |dir| {
                self.read_host_to_string(dir.join("memory.max"))
                    .ok()
                    .and_then(|raw| parse_cgroup_limit(&raw))
            },
            |dir| {
                let local = self
                    .read_host_to_string(dir.join("memory.limit_in_bytes"))
                    .ok()
                    .and_then(|raw| parse_cgroup_limit(&raw));
                // A bind mount can hide the ancestor that enforces the effective limit.
                let inherited = self
                    .read_host_to_string(dir.join("memory.stat"))
                    .ok()
                    .and_then(|raw| {
                        raw.lines()
                            .filter_map(|line| line.split_once(char::is_whitespace))
                            .find(|(key, _)| *key == "hierarchical_memory_limit")
                            .and_then(|(_, value)| parse_cgroup_limit(value))
                    });
                local.into_iter().chain(inherited).min()
            },
        )
    }

    pub fn available_parallelism(&self) -> usize {
        *self.cached_parallelism.get_or_init(|| {
            let base = self
                .parallelism
                .unwrap_or_else(|| self.host.parallelism())
                .max(1);
            match self.probe_cgroup_cpu_limit() {
                Some(quota) => base.min(quota).max(1),
                None => base,
            }
        })
    }

    pub fn cgroup_memory_limit_bytes(&self) -> Option<usize> {
        *self.cached_cgroup_limit.get_or_init(|| {
            self.cgroup_limit
                .unwrap_or_else(|| self.probe_cgroup_memory_limit())
        })
    }

    /// Process soft open-file descriptor limit (`RLIMIT_NOFILE`) when provided by this host.
    pub fn open_file_limit(&self) -> Option<usize> {
        if let Some(limit) = self.open_file_limit {
            return limit;
        }
        if let Some(bytes) = self.host_file_override(Path::new("/proc/self/limits"))
            && let Ok(text) = std::str::from_utf8(bytes)
        {
            return parse_proc_open_file_limit(text);
        }
        if matches!(self.host, HostMode::Hermetic) {
            return None;
        }
        native_open_file_limit()
    }

    /// Usable machine capacity (`min(cgroup_memory_max, host_MemTotal)` when both exist)
    /// for sizing default execution and shuffle memory budgets.
    pub fn memory_capacity_bytes(&self) -> Option<usize> {
        *self
            .cached_memory_capacity
            .get_or_init(|| self.probe_memory_capacity_bytes())
    }

    /// Default per-process execution memory budget (`80%` of usable host/cgroup capacity).
    pub fn default_memory_limit_bytes(&self) -> Option<usize> {
        self.memory_capacity_bytes()
            .map(|bytes| bytes / 100 * 80 + bytes % 100 * 80 / 100)
    }

    /// Current anonymous resident set size (`RssAnon`, excluding file-backed shared pages)
    /// of this process in bytes, when available.
    pub fn process_rss_bytes(&self) -> Option<usize> {
        if let Some(probe) = &self.process_rss_probe {
            return probe();
        }
        #[cfg(target_os = "linux")]
        {
            let statm = self.read_host_to_string("/proc/self/statm").ok()?;
            parse_proc_statm_rss_bytes(&statm, native_page_size())
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    fn has_allocator_purge_hook(&self) -> bool {
        self.allocator_purge.is_some()
            || (!matches!(self.host, HostMode::Hermetic) && ALLOCATOR_PURGE_HOOK.get().is_some())
    }

    /// Attempts to return unused dirty allocator pages to the OS.
    pub fn purge_allocator_dirty_pages(&self) -> bool {
        if let Some(hook) = &self.allocator_purge {
            hook();
            return true;
        }
        if matches!(self.host, HostMode::Hermetic) {
            return false;
        }
        if let Some(hook) = ALLOCATOR_PURGE_HOOK.get() {
            hook();
            return true;
        }
        false
    }

    /// Rate-limited variant of [`Self::purge_allocator_dirty_pages`] that enforces at least
    /// `cooldown_ns` between allocator purges across all callers sharing this context.
    pub fn purge_allocator_dirty_pages_with_cooldown(&self, now_ns: u64, cooldown_ns: u64) -> bool {
        if !self.has_allocator_purge_hook() {
            return false;
        }
        let prev = self.last_allocator_purge_ns.load(Ordering::Acquire);
        if prev != UNSET_PURGE_NS && now_ns.saturating_sub(prev) < cooldown_ns {
            return false;
        }
        if self
            .last_allocator_purge_ns
            .compare_exchange(prev, now_ns, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return false;
        }
        self.purge_allocator_dirty_pages()
    }

    fn probe_memory_capacity_bytes(&self) -> Option<usize> {
        let cgroup = self.cgroup_memory_limit_bytes();
        let host = self.probe_host_memory_bytes();
        match (cgroup, host) {
            (Some(cg), Some(ram)) => Some(cg.min(ram)),
            (Some(cg), None) => Some(cg),
            (None, Some(ram)) => Some(ram),
            (None, None) => None,
        }
    }

    fn probe_host_memory_bytes(&self) -> Option<usize> {
        #[cfg(target_os = "linux")]
        {
            let info = self.read_host_to_string("/proc/meminfo").ok()?;
            let value = info
                .lines()
                .find_map(|line| line.strip_prefix("MemTotal:"))?;
            value
                .trim()
                .strip_suffix("kB")?
                .trim()
                .parse::<usize>()
                .ok()?
                .checked_mul(1024)
        }
        #[cfg(target_os = "macos")]
        {
            if matches!(self.host, HostMode::Hermetic) {
                return None;
            }
            use std::ffi::c_char;
            use std::ffi::c_int;
            use std::ffi::c_void;
            unsafe extern "C" {
                fn sysctlbyname(
                    name: *const c_char,
                    out: *mut c_void,
                    size: *mut usize,
                    input: *mut c_void,
                    input_size: usize,
                ) -> c_int;
            }
            let mut bytes = 0_u64;
            let mut size = size_of_val(&bytes);
            // SAFETY: hw.memsize returns a uint64_t. The writable buffer and size match,
            // and the null input requests a read-only lookup.
            let status = unsafe {
                sysctlbyname(
                    c"hw.memsize".as_ptr(),
                    std::ptr::from_mut(&mut bytes).cast(),
                    &mut size,
                    std::ptr::null_mut(),
                    0,
                )
            };
            (status == 0 && size == size_of_val(&bytes) && bytes > 0)
                .then(|| usize::try_from(bytes).ok())
                .flatten()
        }
        #[cfg(target_os = "windows")]
        {
            if matches!(self.host, HostMode::Hermetic) {
                return None;
            }
            #[repr(C)]
            struct MemoryStatusEx {
                length: u32,
                memory_load: u32,
                total_phys: u64,
                avail_phys: u64,
                total_page_file: u64,
                avail_page_file: u64,
                total_virtual: u64,
                avail_virtual: u64,
                avail_extended_virtual: u64,
            }
            #[link(name = "kernel32")]
            unsafe extern "system" {
                fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
            }
            let mut status = MemoryStatusEx {
                length: size_of::<MemoryStatusEx>() as u32,
                memory_load: 0,
                total_phys: 0,
                avail_phys: 0,
                total_page_file: 0,
                avail_page_file: 0,
                total_virtual: 0,
                avail_virtual: 0,
                avail_extended_virtual: 0,
            };
            // SAFETY: status has dwLength initialized to size_of::<MemoryStatusEx>().
            (unsafe { GlobalMemoryStatusEx(&mut status) } != 0 && status.total_phys > 0)
                .then(|| usize::try_from(status.total_phys).ok())
                .flatten()
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
        {
            None
        }
    }

    fn host_file_override(&self, path: &Path) -> Option<&[u8]> {
        if self.files.is_empty() {
            return None;
        }
        self.files
            .get(path)
            .or_else(|| self.files.get(&normalized_path(path)))
            .map(Vec::as_slice)
    }

    /// Distinguish a missing optional host file from an unreadable path.
    pub fn host_file_regular_status(&self, path: &Path) -> io::Result<bool> {
        if self.host_file_override(path).is_some() {
            return Ok(true);
        }
        match self.host {
            HostMode::Hermetic => Err(io::ErrorKind::NotFound.into()),
            HostMode::System => std::fs::metadata(path).map(|m| m.is_file()),
        }
    }

    pub fn host_file_is_regular(&self, path: impl AsRef<Path>) -> bool {
        let path = path.as_ref();
        self.host_file_override(path).is_some() || self.host.is_file(path)
    }

    /// Reads at most `limit` bytes from a host configuration file.
    pub fn read_host_file_limited(
        &self,
        path: impl AsRef<Path>,
        limit: usize,
    ) -> io::Result<Vec<u8>> {
        let path = path.as_ref();
        match self.host_file_override(path) {
            Some(bytes) => Ok(bytes[..limit.min(bytes.len())].to_vec()),
            None => self.host.read_limited(path, limit),
        }
    }

    pub fn read_host_file(&self, path: impl AsRef<Path>) -> io::Result<Vec<u8>> {
        let path = path.as_ref();
        match self.host_file_override(path) {
            Some(bytes) => Ok(bytes.to_vec()),
            None => self.host.read(path),
        }
    }

    /// Creates a new user-requested file without replacing an existing path.
    pub fn create_host_file(&self, path: &Path, contents: &[u8]) -> io::Result<()> {
        if matches!(self.host, HostMode::Hermetic) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "Host writes are disabled",
            ));
        }
        std::fs::File::create_new(path)?.write_all(contents)
    }

    pub fn read_host_to_string(&self, path: impl AsRef<Path>) -> io::Result<String> {
        String::from_utf8(self.read_host_file(path)?)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
    }

    /// Shared pools see the root's sizing facts, never another instance's host inputs.
    pub fn runtime_service<T: runtime::GlobalService>(&self) -> Arc<T> {
        let root = &self.services.runtime;
        let slot = (T::SLOT)(root);
        slot.get_or_init(|| T::new(root.limits.get().expect("runtime initialized at build")))
    }

    /// Compatibility name for callers deriving an instance.
    pub fn fork_extensions(&self) -> Arc<Self> {
        self.fork_instance()
    }

    pub fn extension<T: runtime::Service>(&self) -> Option<Arc<T>> {
        (T::SLOT)(&self.services).get()
    }

    pub fn extension_or_init<T: runtime::Service>(&self, init: impl FnOnce(&Self) -> T) -> Arc<T> {
        self.service_or_init(init)
    }

    pub fn service_or_init<T: runtime::Service>(&self, init: impl FnOnce(&Self) -> T) -> Arc<T> {
        (T::SLOT)(&self.services).get_or_init(|| init(self))
    }

    pub fn set_extension<T: runtime::Service>(&self, value: Arc<T>) {
        let slot = (T::SLOT)(&self.services);
        let previous = slot
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace(value);
        drop(previous);
    }
}

/// Host runtime and the fixed service bindings implemented by downstream crates.
pub mod runtime {
    use std::sync::Arc;
    use std::sync::OnceLock;

    pub use crate::global::Slot;
    pub use crate::global::simulation::*;

    /// Each downstream type selects one field at compile time. The host cannot
    /// depend on the crates that define those concrete types.
    pub type ServiceSlot = fn(&InstanceServices) -> &Slot;

    pub trait Service: Send + Sync + 'static {
        const SLOT: ServiceSlot;
    }

    pub struct RuntimeLimits {
        pub cores: usize,
        pub memory: Option<usize>,
        pub open_files: Option<usize>,
    }

    pub trait GlobalService: Send + Sync + 'static {
        const SLOT: fn(&GlobalServices) -> &Slot;
        fn new(limits: &RuntimeLimits) -> Self;
    }

    #[derive(Default)]
    pub struct GlobalServices {
        pub(crate) limits: OnceLock<RuntimeLimits>,
        pub io: Slot,
        pub lakehouse: Slot,
        pub exec: Slot,
        pub distributed: Slot,
    }

    #[derive(Default)]
    pub struct InstanceServices {
        pub(crate) runtime: Arc<GlobalServices>,
        pub io: Slot,
        pub lakehouse: Slot,
        pub exec: Slot,
        pub distributed: Slot,
        pub scheduler: Slot,
        pub memory: Slot,
        pub flow_sink: Slot,
        pub result_workers: Slot,
        pub text_samples: Slot,
        pub admission: Slot,
        pub refresh_helpers: Slot,
        pub worker_cpu: Slot,
        pub planning_totals: Slot,
    }

    impl InstanceServices {
        pub(crate) fn fork(&self) -> Self {
            Self {
                runtime: self.runtime.clone(),
                ..Self::default()
            }
        }
    }
}

#[derive(Default)]
pub struct Slot(RwLock<Option<Arc<dyn Any + Send + Sync>>>);

impl Slot {
    fn get_or_init<T: Send + Sync + 'static>(&self, init: impl FnOnce() -> T) -> Arc<T> {
        if let Some(value) = self.get() {
            return value;
        }
        // Constructors can request other services. Run them outside the lock.
        let value = Arc::new(init());
        let mut guard = self
            .0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let selected = guard.get_or_insert_with(|| value.clone()).clone();
        selected
            .downcast()
            .expect("service slot has a single owner")
    }

    fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>> {
        let value = self
            .0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()?;
        Some(value.downcast().expect("service slot has a single owner"))
    }
}

fn normalized_path(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir
                if matches!(
                    normalized.components().next_back(),
                    Some(Component::Normal(_))
                ) =>
            {
                normalized.pop();
            }
            Component::ParentDir if normalized.has_root() => {}
            component => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

/// Per-poll context scope that can move with its inner future.
pub struct WithGlobalContext<F> {
    ctx: Arc<GlobalContext>,
    future: Pin<Box<F>>,
}

impl<F: Future> Future for WithGlobalContext<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _context = self.ctx.enter();
        self.future.as_mut().poll(cx)
    }
}

/// Builds a host-backed or isolated global context.
pub struct GlobalContextBuilder(GlobalContext);

impl GlobalContextBuilder {
    fn new(host: HostMode, services: runtime::InstanceServices) -> Self {
        Self(GlobalContext {
            host,
            env: HashMap::new(),
            home: None,
            working_dir: None,
            clock: None,
            monotonic: None,
            simulation: None,
            parallelism: None,
            cgroup_limit: None,
            open_file_limit: None,
            process_rss_probe: None,
            allocator_purge: None,
            last_allocator_purge_ns: Arc::new(AtomicU64::new(UNSET_PURGE_NS)),
            files: HashMap::new(),
            cached_parallelism: OnceLock::new(),
            cached_cgroup_limit: OnceLock::new(),
            cached_memory_capacity: OnceLock::new(),
            services,
        })
    }

    /// Own the runtime pools instead of inheriting them from the enclosing host.
    pub fn independent_runtime(mut self) -> Self {
        self.0.services = runtime::InstanceServices::default();
        self
    }

    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), Some(value.into()));
        self
    }

    pub fn unset_env(mut self, key: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), None);
        self
    }

    pub fn home_dir(mut self, home: PathBuf) -> Self {
        self.0.home = Some(home);
        self
    }

    /// Sets the absolute base for relative data paths, including in forked sessions.
    pub fn working_dir(mut self, path: PathBuf) -> Self {
        self.0.working_dir = Some(path);
        self
    }

    pub fn fixed_time(mut self, clock: SystemTime) -> Self {
        self.0.clock = Some(clock);
        self
    }

    pub fn unix_micros(self, micros: i64) -> Self {
        let offset = Duration::from_micros(micros.unsigned_abs());
        self.fixed_time(if micros < 0 {
            UNIX_EPOCH - offset
        } else {
            UNIX_EPOCH + offset
        })
    }

    /// Replaces the monotonic clock used for deadlines and timeouts. A simulation
    /// runtime, if one is installed, takes precedence regardless of call order.
    pub fn monotonic_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.0.monotonic = Some(clock);
        self
    }

    /// Runs every component that reads this context under `runtime`: virtual time,
    /// seeded entropy and hashing, and the cooperative single-thread scheduler.
    pub fn simulation(mut self, runtime: Arc<SimRuntime>) -> Self {
        self.0.simulation = Some(runtime);
        self
    }

    pub fn parallelism(mut self, parallelism: usize) -> Self {
        self.0.parallelism = Some(parallelism);
        self
    }

    pub fn cgroup_memory_limit_bytes(mut self, limit: Option<usize>) -> Self {
        self.0.cgroup_limit = Some(limit);
        self
    }

    pub fn open_file_limit(mut self, limit: Option<usize>) -> Self {
        self.0.open_file_limit = Some(limit.filter(|&v| v > 0));
        self
    }

    pub fn process_rss_probe(
        mut self,
        probe: Arc<dyn Fn() -> Option<usize> + Send + Sync>,
    ) -> Self {
        self.0.process_rss_probe = Some(probe);
        self
    }

    pub fn allocator_purge_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.0.allocator_purge = Some(hook);
        self
    }

    pub fn host_file(mut self, path: impl AsRef<Path>, bytes: impl Into<Vec<u8>>) -> Self {
        self.0
            .files
            .insert(normalized_path(path.as_ref()), bytes.into());
        self
    }

    pub fn build(self) -> Arc<GlobalContext> {
        self.0
            .services
            .runtime
            .limits
            .get_or_init(|| runtime::RuntimeLimits {
                cores: self.0.available_parallelism(),
                memory: self.0.memory_capacity_bytes(),
                open_files: self.0.open_file_limit(),
            });
        Arc::new(self.0)
    }
}

/// Deterministic counter-based sampling used by seeded SQL random values and generated data.
/// The SplitMix64 permutation is part of the reproducible sample sequence.
pub const fn sample_bits(counter: u64) -> u64 {
    runtime::SplitMix64::mix(counter)
}
