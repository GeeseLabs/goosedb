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

//! Query execution timeline recording and profile/flamegraph artifact export (`--perf-out`).

pub(crate) mod export;
pub(crate) mod memory;
pub(crate) mod recorder;
pub(crate) mod samples;
pub(crate) mod scheduler;
pub(crate) mod sys;

#[cfg(feature = "test-utils")]
use std::io;
#[cfg(feature = "test-utils")]
use std::io::Write;
#[cfg(feature = "test-utils")]
use std::path::Path;
use std::path::PathBuf;

pub(crate) use recorder::capture_id;
pub(crate) use recorder::finish;
pub(crate) use recorder::start;

const CAPTURE_DIR: &str = "GOOSE_PROFILE_CAPTURE_DIR";

pub(crate) fn capture_path() -> Option<PathBuf> {
    goose_ir::GlobalContext::current()
        .env_var_os(CAPTURE_DIR)
        .map(PathBuf::from)
}

#[cfg(feature = "test-utils")]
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
