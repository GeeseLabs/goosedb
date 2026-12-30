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

//! Match the sampler clock and keep only stacks observed during this SQL execution.
use std::fs::File;
use std::io::BufRead;
use std::io::BufReader;
use std::io::BufWriter;
use std::io::Write;
use std::io::{self};
use std::path::Path;
use std::process::Command;
use std::process::Stdio;

use serde_json::Value;
use serde_json::json;

fn invalid(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

// perf script prints the raw clock in seconds with nine decimal places. The
// timestamp-boundary header in perf.data uses the first sample as the time
// origin for samply import. The human-readable perf header truncates it.
fn perf_origin(data: &Path) -> io::Result<f64> {
    let mut child = Command::new("perf")
        .args(["script", "--ns", "-F", "time", "-i"])
        .arg(data)
        .stdout(Stdio::piped())
        .spawn()?;
    let mut line = String::new();
    let read = BufReader::new(child.stdout.take().expect("piped stdout")).read_line(&mut line);
    let _ = child.kill();
    child.wait()?;
    read?;
    let seconds = line
        .trim()
        .trim_end_matches(':')
        .parse::<f64>()
        .map_err(|_| invalid("missing first perf sample timestamp"))?;
    Ok(seconds * 1_000.0)
}

/// Parses a `samply import` PID/TID field, accepting either a JSON integer, a numeric string
/// (`"3787571"`), or a Linux exec-generation string (`"3787571.1"`).
pub(crate) fn parse_samply_id(field: &Value) -> Option<u64> {
    if let Some(n) = field.as_u64() {
        return Some(n);
    }
    let s = field.as_str()?;
    match s.split_once('.') {
        Some((head, gen_suffix)) => {
            if gen_suffix.is_empty() || !gen_suffix.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            head.parse().ok()
        }
        None => s.parse().ok(),
    }
}

pub fn id(field: &Value) -> Option<u64> {
    parse_samply_id(field)
}

pub fn retain_samples(samples: &mut Value, start: f64, end: f64) -> io::Result<(usize, usize)> {
    let table = samples
        .as_object_mut()
        .ok_or_else(|| invalid("missing sample table"))?;
    let times = table
        .get("time")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("missing sample times"))?;
    let keep: Vec<bool> = times
        .iter()
        .map(|value| {
            let t = value
                .as_f64()
                .ok_or_else(|| invalid("invalid sample time"))?;
            Ok(start <= t && t < end)
        })
        .collect::<io::Result<_>>()?;
    let kept = keep.iter().filter(|v| **v).count();
    for field in table.values_mut().filter_map(Value::as_array_mut) {
        if field.len() != keep.len() {
            return Err(invalid("misaligned samply sample table"));
        }
        let mut selected = keep.iter();
        field.retain(|_| *selected.next().expect("checked table length"));
    }
    // A thread's first CPU delta can cover time before query entry. Keep its
    // sampled stack but leave that CPU delta unknown.
    if let Some(first) = table
        .get_mut("threadCPUDelta")
        .and_then(Value::as_array_mut)
        .and_then(|v| v.first_mut())
    {
        *first = Value::Null;
    }
    table.insert("length".into(), json!(kept));
    Ok((kept, keep.len() - kept))
}

pub(crate) fn clip(dir: &Path) -> io::Result<()> {
    let path = dir.join("cpu.json");
    let mut cpu: Value = serde_json::from_reader(BufReader::new(File::open(&path)?))?;
    let query: Value =
        serde_json::from_reader(BufReader::new(File::open(dir.join("profile.json"))?))?;
    let pid = query["pid"]
        .as_u64()
        .ok_or_else(|| invalid("missing query process"))?;
    let (origin, clock) = if cfg!(target_os = "linux") {
        (perf_origin(&dir.join("cpu.data"))?, "monotonic_ns")
    } else {
        (
            cpu["meta"]["startTime"]
                .as_f64()
                .ok_or_else(|| invalid("missing sample clock origin"))?,
            "unix_ns",
        )
    };
    let boundary = |key: &str| -> io::Result<f64> {
        Ok(query[key][clock]
            .as_u64()
            .ok_or_else(|| invalid("missing query clock anchor"))? as f64
            / 1_000_000.0
            - origin)
    };
    let (start, end) = (boundary("clock_start")?, boundary("clock_end")?);
    if end < start {
        return Err(invalid("query clock moved backwards"));
    }
    let mut counts = Vec::new();
    let threads = cpu["threads"]
        .as_array_mut()
        .ok_or_else(|| invalid("missing samply threads"))?;
    for thread in threads {
        let matches = id(&thread["pid"]) == Some(pid);
        let (kept, removed) = retain_samples(
            &mut thread["samples"],
            if matches { start } else { end },
            end,
        )?;
        counts.push(json!({"tid":id(&thread["tid"]),"name":thread["name"],"retained":kept,"excluded":removed}));
    }
    let tmp = dir.join("cpu.query.tmp");
    let mut writer = BufWriter::new(File::create(&tmp)?);
    serde_json::to_writer(&mut writer, &cpu)?;
    writer.flush()?;
    std::fs::rename(tmp, path)?;
    serde_json::to_writer(
        File::create(dir.join("sample-window.json"))?,
        &json!({
            "query_id":query["query_id"],"pid":pid,"clock":clock,"origin_ms":origin,
            "start_ms":start,"end_ms":end,"threads":counts
        }),
    )?;
    Ok(())
}
