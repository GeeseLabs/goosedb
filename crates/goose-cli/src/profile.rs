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

//! Local query sampling and remote coordinator profile capture.
mod clocks;
mod counters;
pub(crate) mod export;
pub(crate) mod memory;
pub(crate) mod recorder;
pub(crate) mod samples;
pub(crate) mod scheduler;
use std::ffi::OsString;
use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;

pub(super) use recorder::capture_id;
pub(super) use recorder::finish;
pub(super) use recorder::start;

const CAPTURE_DIR: &str = "GOOSE_PROFILE_CAPTURE_DIR";

#[derive(clap::Args, Debug)]
#[command(args_conflicts_with_subcommands = true, subcommand_negates_reqs = true)]
pub struct Args {
    #[command(subcommand)]
    command: Option<ProfileCommand>,
    /// One SQL statement
    #[arg(required_unless_present = "file", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the query from a file
    #[arg(long, short)]
    file: Option<PathBuf>,
    /// New directory for this capture
    #[arg(long, required = true)]
    out: Option<PathBuf>,
    /// Also write a static vector image of the query timeline and sampled CPU stacks.
    #[arg(long)]
    svg: bool,
    /// Sample process RSS and jemalloc statistics on a background thread aligned with the query
    /// timeline.
    #[arg(long, conflicts_with = "connect")]
    memory: bool,
    /// Memory sampling interval in milliseconds (default 15, clamped to 5..=1000).
    #[arg(
        long,
        value_name = "MS",
        requires = "memory",
        conflicts_with = "connect"
    )]
    memory_interval_ms: Option<u64>,
    /// Omit SQL text and SQL details in operator labels from the report.
    #[arg(long)]
    no_sql: bool,
    /// Collect a remote coordinator's operator tree and per-worker shuffle measurements
    /// (http(s)://URL, flock://<name>, or [connection.<name>]).
    #[arg(long, value_name = "TARGET", conflicts_with_all = ["threads", "memory_limit", "scratch_dir", "svg"])]
    connect: Option<String>,
    /// Read a declarative workspace from a file or URI
    #[arg(short = 'w', long, value_name = "PATH_OR_URI")]
    workspace: Option<String>,
    #[arg(long)]
    threads: Option<usize>,
    /// Per-query execution memory limit (e.g. 512MiB, 4GiB)
    #[arg(long, value_name = "SIZE")]
    memory_limit: Option<crate::config::ByteSize>,
    #[arg(long)]
    scratch_dir: Option<PathBuf>,
}

#[derive(clap::Subcommand, Debug)]
enum ProfileCommand {
    /// Open an existing capture directory or .gprof.jsonl profile and export HTML, .gprof.jsonl, or
    /// SVG.
    Export {
        /// Directory containing a saved query capture, or a .gprof.jsonl profile file.
        capture: PathBuf,
        /// Destination file (.html, .gprof.jsonl, or .svg).
        #[arg(long)]
        out: PathBuf,
        /// Omit SQL text and SQL details in operator labels.
        #[arg(long)]
        no_sql: bool,
        /// Maximum output size for .gprof.jsonl export (e.g. 2MiB, 16MiB; default 16MiB).
        #[arg(long, value_name = "SIZE")]
        max_bytes: Option<crate::config::ByteSize>,
    },
}

pub(super) fn capture_path() -> Option<PathBuf> {
    goose_ir::GlobalContext::current()
        .env_var_os(CAPTURE_DIR)
        .map(PathBuf::from)
}

pub(crate) fn run(args: &Args) -> io::Result<()> {
    if let Some(ProfileCommand::Export {
        capture,
        out,
        no_sql,
        max_bytes,
    }) = &args.command
    {
        return export::from_capture_with_budget(
            capture,
            out,
            *no_sql,
            max_bytes
                .map(|b| b.as_u64() as usize)
                .unwrap_or(goose_control::profile_v1::DEFAULT_MAX_BYTES),
        );
    }
    let out = args
        .out
        .as_ref()
        .ok_or_else(|| io::Error::other("missing capture directory"))?;
    fs::create_dir(out).map_err(|err| {
        if err.kind() == io::ErrorKind::AlreadyExists {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!("capture directory '{}' already exists", out.display()),
            )
        } else {
            io::Error::new(
                err.kind(),
                format!("cannot create capture directory '{}': {err}", out.display()),
            )
        }
    })?;
    let out = out.canonicalize()?;
    let exe = std::env::current_exe()?;
    let mut sql_args: Vec<OsString> = ["sql", "--format", "json", "--perf"].map(Into::into).into();
    if args.connect.is_none()
        || args
            .connect
            .as_deref()
            .is_some_and(|t| t.starts_with("http://") || t.starts_with("https://"))
    {
        sql_args.insert(1, "--no-config".into());
    }
    match &args.workspace {
        Some(path) => sql_args.extend(["--workspace".into(), path.into()]),
        None => sql_args.push("--no-workspace".into()),
    }
    if let Some(count) = args.threads {
        sql_args.extend(["--threads".into(), count.to_string().into()]);
    }
    if let Some(limit) = args.memory_limit {
        sql_args.extend(["--memory-limit".into(), limit.to_string().into()]);
    }
    if let Some(scratch) = &args.scratch_dir {
        sql_args.extend(["--scratch-dir".into(), scratch.into()]);
    }
    if let Some(file) = &args.file {
        sql_args.extend(["--file".into(), file.as_os_str().to_owned()]);
    } else if let Some(sql) = &args.sql {
        sql_args.extend(["--command".into(), sql.into()]);
    }
    if let Some(target) = &args.connect {
        sql_args.extend(["--connect".into(), target.into()]);
        let status = Command::new(exe)
            .args(sql_args)
            .env(CAPTURE_DIR, &out)
            .stdout(Stdio::from(fs::File::create(out.join("result.json"))?))
            .status()?;
        if !status.success() {
            return Err(io::Error::other("distributed query capture failed"));
        }
        #[derive(serde::Deserialize)]
        struct ResultProfile {
            query_id: String,
            wall_ms: f64,
            profile: Option<goose_control::ProfileNodeDto>,
        }
        let result: ResultProfile = serde_json::from_reader(std::io::BufReader::new(
            fs::File::open(out.join("result.json"))?,
        ))?;
        let mut tree = result.profile;
        let shuffle = tree.as_mut().and_then(|root| root.shuffle.take());
        serde_json::to_writer(
            fs::File::create(out.join("profile.json"))?,
            &serde_json::json!({
                "kind": "distributed", "query_id": result.query_id, "wall_ms": result.wall_ms, "operators": tree, "shuffle": shuffle
            }),
        )?;
        if !args.no_sql {
            if let Some(sql) = &args.sql {
                fs::write(out.join("query.sql"), sql)?;
            } else if let Some(file) = &args.file {
                fs::copy(file, out.join("query.sql"))?;
            }
        }
        if let Err(error) =
            export::from_capture(&out, &out.join("profile.gprof.jsonl"), args.no_sql)
        {
            writeln!(
                io::stderr(),
                "warning: could not export goose-profile-v1: {error}"
            )?;
        }
        if let Err(error) = export::from_capture(&out, &out.join("profile.html"), args.no_sql) {
            writeln!(
                io::stderr(),
                "warning: could not export offline report: {error}"
            )?;
        }
        return Ok(());
    }
    let cpu = out.join("cpu.json");
    let configure_capture_env = |command: &mut Command| {
        command
            .env(CAPTURE_DIR, &out)
            .env(
                "GOOSE_PROFILE_SAVE_SQL",
                if args.no_sql { "0" } else { "1" },
            )
            .env_remove("GOOSE_CONNECT")
            .env_remove("GOOSE_CONFIG")
            .env_remove(memory::ENABLE_ENV)
            .env_remove(memory::INTERVAL_MS_ENV);
        if args.memory {
            command.env(memory::ENABLE_ENV, "1");
            if let Some(ms) = args.memory_interval_ms {
                command.env(memory::INTERVAL_MS_ENV, ms.to_string());
            }
        }
    };
    let run_operator_only = || -> io::Result<std::process::ExitStatus> {
        let _ = fs::remove_file(out.join("cpu.data"));
        let _ = fs::remove_file(&cpu);
        let mut fallback = Command::new(&exe);
        fallback.args(&sql_args);
        configure_capture_env(&mut fallback);
        fallback
            .stdout(Stdio::from(fs::File::create(out.join("result.json"))?))
            .status()
    };
    let mut sampled_cpu = true;
    let status = if cfg!(target_os = "linux") || cfg!(target_os = "macos") {
        let mut cmd;
        let sampler_name;
        if cfg!(target_os = "linux") {
            // A VM may advertise cycles while counting none. cpu-clock samples
            // on-CPU stacks without relying on the virtual PMU.
            sampler_name = "perf";
            cmd = Command::new("perf");
            cmd.args([
                "record",
                "-q",
                "--timestamp-boundary",
                "-k",
                "mono",
                "-F",
                "199",
                "-e",
                "cpu-clock:u",
                "--call-graph",
                "dwarf,8192",
                "-o",
            ])
            .arg(out.join("cpu.data"))
            .arg("--");
        } else {
            sampler_name = "samply";
            cmd = Command::new("samply");
            cmd.args([
                "record",
                "--save-only",
                "--unstable-presymbolicate",
                "--rate",
                "199",
                "-o",
            ])
            .arg(&cpu)
            .arg("--");
        }
        cmd.arg(&exe).args(&sql_args);
        configure_capture_env(&mut cmd);
        match cmd
            .stdout(Stdio::from(fs::File::create(out.join("result.json"))?))
            .status()
        {
            Ok(status) if status.success() && out.join("trace.json").is_file() => status,
            Ok(status) => {
                sampled_cpu = false;
                writeln!(
                    io::stderr(),
                    "warning: CPU sampler '{sampler_name}' could not capture samples ({status}); continuing with operator-only profile"
                )?;
                run_operator_only()?
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                ) =>
            {
                sampled_cpu = false;
                let reason = if err.kind() == io::ErrorKind::NotFound {
                    format!("was not found in PATH (install '{sampler_name}' for CPU flame graphs)")
                } else {
                    format!("could not be executed ({err})")
                };
                writeln!(
                    io::stderr(),
                    "warning: CPU sampler '{sampler_name}' {reason}; continuing with operator-only profile"
                )?;
                run_operator_only()?
            }
            Err(err) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!("could not run CPU sampler '{sampler_name}': {err}"),
                ));
            }
        }
    } else {
        sampled_cpu = false;
        writeln!(
            io::stderr(),
            "warning: CPU sampling is unavailable on this platform; continuing with operator-only profile"
        )?;
        run_operator_only()?
    };
    if !status.success() || !out.join("trace.json").is_file() {
        return Err(io::Error::other(format!(
            "query capture did not complete ({status})"
        )));
    }
    let mut has_cpu_json = cpu.is_file();
    if sampled_cpu && cfg!(target_os = "linux") {
        match Command::new("samply")
            .args(["import", "--save-only", "--unstable-presymbolicate", "-o"])
            .arg(&cpu)
            .arg(out.join("cpu.data"))
            .status()
        {
            Ok(status) if status.success() => {
                has_cpu_json = true;
            }
            Ok(status) => {
                return Err(io::Error::other(format!(
                    "converting CPU samples with 'samply' failed ({status})"
                )));
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                writeln!(
                    io::stderr(),
                    "warning: 'samply' was not found in PATH; skipping CPU flame graph conversion (raw perf data saved at {})",
                    out.join("cpu.data").display()
                )?;
            }
            Err(err) => {
                return Err(io::Error::new(
                    err.kind(),
                    format!("could not run 'samply' to convert CPU samples: {err}"),
                ));
            }
        }
    }
    if has_cpu_json {
        samples::clip(&out)?;
    }
    finish_reports(&out, args.no_sql, args.svg, io::stderr().lock())
}

pub fn finish_reports(out: &Path, no_sql: bool, svg: bool, mut log: impl Write) -> io::Result<()> {
    writeln!(log, "Timeline: {}", out.join("trace.json").display())?;
    let cpu_path = out.join("cpu.json");
    if cpu_path.is_file() {
        writeln!(log, "CPU flame graph: samply load {}", cpu_path.display())?;
    } else if out.join("cpu.data").is_file() {
        writeln!(
            log,
            "Raw perf data: {} (install samply to convert to cpu.json)",
            out.join("cpu.data").display()
        )?;
    } else {
        writeln!(
            log,
            "CPU flame graph: skipped (operator-only profile; CPU sampler unavailable)"
        )?;
    }
    let mem_path = out.join("memory.json");
    if mem_path.is_file() {
        writeln!(log, "Memory timeline: {}", mem_path.display())?;
    }
    let heap_path = out.join(memory::HEAP_PEAK_FILENAME);
    if heap_path.is_file() {
        writeln!(log, "Peak heap dump: {}", heap_path.display())?;
    }
    for (name, label) in [
        ("profile.gprof.jsonl", "Profile (v1)"),
        ("profile.html", "HTML report"),
        ("profile.svg", "SVG report"),
    ] {
        if name == "profile.svg" && !svg {
            continue;
        }
        let path = out.join(name);
        match export::from_capture(out, &path, no_sql) {
            Ok(()) => writeln!(log, "{label}: {}", path.display())?,
            Err(error) => writeln!(log, "warning: could not export {}: {error}", path.display())?,
        }
    }
    Ok(())
}
