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

use std::io::IsTerminal;

use crate::cli;
use crate::cli::Command;
use crate::cli::ConfigCommand;
use crate::completions;
use crate::config;
use crate::convert;
use crate::diff;
use crate::execution_log;
use crate::flock;
use crate::inspect;
use crate::job;
use crate::profile;
use crate::serve;
use crate::sql;
use crate::ui;
use crate::worker;
use crate::workspace_tools;

/// Linux rejects a descriptor hard limit above this ceiling, even when the inherited
/// hard limit reports `RLIM_INFINITY`.
#[cfg(target_os = "linux")]
pub const NR_OPEN_PATH: &str = "/proc/sys/fs/nr_open";

/// Parses the kernel's per-process descriptor ceiling. Malformed text yields `None`.
#[cfg(any(target_os = "linux", feature = "test-utils"))]
pub fn parse_nr_open<T: std::str::FromStr>(text: &str) -> Option<T> {
    text.trim().parse().ok()
}

/// Reads the kernel descriptor ceiling through the host boundary, or `None` when the file
/// is unreadable or malformed.
#[cfg(target_os = "linux")]
pub fn nr_open_ceiling() -> Option<libc::rlim_t> {
    goose_ir::GlobalContext::current()
        .read_host_to_string(NR_OPEN_PATH)
        .ok()
        .and_then(|text| parse_nr_open(&text))
}

/// Returns the `(soft, hard)` descriptor limits to request, or `None` when the inherited
/// soft limit already reaches the attainable target.
///
/// The soft limit rises to `desired`, bounded by the hard limit and by the kernel ceiling
/// when one is known. The hard limit is lowered to that ceiling because the kernel rejects
/// any hard limit above it.
#[cfg(any(unix, feature = "test-utils"))]
pub fn clamp_nofile_target<T: Ord + Copy>(
    cur: T,
    max: T,
    desired: T,
    nr_open: Option<T>,
) -> Option<(T, T)> {
    let hard = nr_open.map_or(max, |ceiling| max.min(ceiling));
    let soft = desired.min(hard);
    (cur < soft).then_some((soft, hard))
}

#[cfg(unix)]
fn raise_file_limit() {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: limit points to writable storage of the required type.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        eprintln!(
            "Warning: cannot read file descriptor limit: {}",
            std::io::Error::last_os_error()
        );
        return;
    }
    let previous = limit.rlim_cur;
    let desired = limit.rlim_max;
    #[cfg(target_os = "macos")]
    let desired = {
        let mut maximum: libc::c_int = 0;
        let mut size = std::mem::size_of_val(&maximum);
        // SAFETY: the read-only sysctl writes one integer to the supplied buffer.
        let rc = unsafe {
            libc::sysctlbyname(
                c"kern.maxfilesperproc".as_ptr(),
                (&raw mut maximum).cast(),
                &mut size,
                std::ptr::null_mut(),
                0,
            )
        };
        if rc != 0 || maximum <= 0 {
            eprintln!(
                "Warning: could not read kern.maxfilesperproc; keeping inherited file descriptor limit {previous}"
            );
            return;
        }
        desired.min(maximum as libc::rlim_t)
    };
    #[cfg(target_os = "linux")]
    let ceiling = nr_open_ceiling();
    #[cfg(not(target_os = "linux"))]
    let ceiling = None;
    if let Some((soft, hard)) = clamp_nofile_target(previous, limit.rlim_max, desired, ceiling) {
        let requested = libc::rlimit {
            rlim_cur: soft,
            rlim_max: hard,
        };
        // SAFETY: requested holds a soft limit no greater than its hard limit, and the hard
        // limit never exceeds the inherited one.
        if unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &requested) } != 0 {
            eprintln!(
                "Warning: cannot raise file descriptor limit from {previous} to {soft}: {}",
                std::io::Error::last_os_error()
            );
            return;
        }
        limit = requested;
    }
    eprintln!(
        "File descriptor limit: soft={}, hard={} (inherited soft={previous})",
        limit.rlim_cur, limit.rlim_max
    );
}

pub fn main() {
    goose_dataframe::register_allocator_purge_hook();
    let cli = match cli::parse_cli_from(std::env::args_os()) {
        Ok(c) => c,
        Err(e) => e.exit(),
    };

    let is_daemon = matches!(
        &cli.command,
        Command::Serve(_) | Command::Flock(cli::FlockCommand::ServeInternal { .. })
    ) || matches!(&cli.command, Command::Worker(w) if w.command.is_none());

    if let Err(err) = execution_log::install(cli.log_level, cli.log_format, is_daemon) {
        eprintln!("error: {err}");
        std::process::exit(1);
    }

    if let Command::Workspace(args) = &cli.command {
        std::process::exit(workspace_tools::run(args));
    }
    if let Command::Completions(args) = cli.command {
        match completions::run(args) {
            Ok(()) => return,
            Err(e) if e.is_broken_pipe() => return,
            Err(e) => {
                eprintln!("error: {e}");
                std::process::exit(1);
            }
        }
    }
    if let Command::Perf(args) = &cli.command {
        if let Err(error) = profile::run(args) {
            eprintln!("error: {error}");
            std::process::exit(1);
        }
        return;
    }
    #[cfg(unix)]
    if is_daemon || matches!(cli.command, Command::Ui(_)) {
        raise_file_limit();
    }
    let agent_mode = cli::effective_agent_mode(&cli.command);
    let control_threads = goose_ir::GlobalContext::current()
        .available_parallelism()
        .clamp(1, 8);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(control_threads)
        .enable_all()
        .build()
        .expect("Failed to create Tokio runtime");

    let is_diff = matches!(cli.command, Command::Diff(_));
    let exit_code = rt.block_on(async {
        let res: exn::Result<i32, crate::error::CliError> = match cli.command {
            Command::Workspace(_) | Command::Perf(_) | Command::Completions(_) => {
                unreachable!("handled before runtime startup")
            }
            Command::Inspect(args) => inspect::run(args).await.map(|()| 0),
            Command::Convert(args) => convert::run(args).await.map(|()| 0),
            Command::Diff(args) => diff::run(args).await.map(|outcome| match outcome {
                diff::DiffOutcome::Identical => 0,
                diff::DiffOutcome::Different => 1,
            }),
            Command::Mcp(args) => crate::mcp::run(args).await.map(|()| 0),
            Command::Job(args) => job::run(args).await.map(|()| 0),
            Command::Flock(cmd) => flock::handle_command(cmd).await.map(|()| 0),
            Command::Sql(args) => sql::run(*args).await.map(|()| 0),
            Command::Copy(args) => sql::copy(*args).await.map(|()| 0),
            Command::Ui(args) => ui::run(*args).await.map(|()| 0),
            Command::Serve(args) => serve::run(*args).await.map(|()| 0),
            Command::Worker(args) => worker::run(args).await.map(|()| 0),
            Command::Config(ConfigCommand::Show(opts)) => config::client::ClientSettings::resolve(
                &opts,
                std::io::stdin().is_terminal() && std::io::stdout().is_terminal(),
                true,
            )
            .and_then(|settings| settings.show(std::io::stdout().lock()))
            .map(|()| 0),
            Command::Config(ConfigCommand::Export(args)) => config::export::run(*args).map(|()| 0),
        };
        let error_code = if is_diff { 2 } else { 1 };
        match res {
            Ok(code) => code,
            Err(e) if e.is_broken_pipe() => 0,
            Err(e) if e.is_interrupted() => 130,
            Err(e) if e.reported => error_code,
            Err(e) => {
                if agent_mode {
                    eprintln!("{}", crate::diagnostic::format_agent_error(&e));
                } else {
                    let show_trace = goose_ir::GlobalContext::current()
                        .env_var("GOOSE_ERROR_TRACE")
                        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
                    if show_trace {
                        eprintln!("{}", e.format_trace());
                    } else {
                        eprintln!("error: {e}");
                    }
                }
                error_code
            }
        }
    });

    if exit_code != 0 {
        std::process::exit(exit_code);
    }
}
