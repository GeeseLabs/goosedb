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

//! Parse jemalloc `heap_v2` profile dumps (`heap-peak.prof`), symbolize frame addresses, and emit
//! a flamegraph `Chart` matching the CPU flamegraph format.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::io;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;

use crate::profile::export::charts::Bar;
use crate::profile::export::charts::Chart;
use crate::profile::export::charts::Lane;

#[derive(Debug, Clone)]
struct Mapping {
    start: u64,
    end: u64,
    file_offset: u64,
    path: String,
}

#[derive(Debug, Clone)]
struct HeapStack {
    /// Leaf-first raw instruction addresses as emitted by jemalloc `@ ...`.
    addrs: Vec<u64>,
    inuse_bytes: u64,
}

#[derive(Debug, Default)]
struct ParsedHeap {
    /// Mean sample period in bytes from `heap_v2/<period>` (e.g. `524288` for
    /// `lg_prof_sample:19`).
    sample_period: Option<u64>,
    stacks: Vec<HeapStack>,
    mappings: Vec<Mapping>,
}

/// Applies jemalloc / `jeprof` geometric-sampling unbiasing so small allocations sampled at
/// `lg_prof_sample` are scaled accurately alongside large (`>= sample_period`) allocations.
pub fn unbias_sampled_bytes(inuse_objs: u64, inuse_bytes: u64, sample_period: Option<u64>) -> u64 {
    let Some(period) = sample_period.filter(|&p| p > 0) else {
        return inuse_bytes;
    };
    if inuse_objs == 0 || inuse_bytes == 0 {
        return 0;
    }
    let avg = inuse_bytes as f64 / inuse_objs as f64;
    let ratio = avg / period as f64;
    // Exact probability that at least one byte of an allocation of size `avg` is sampled under
    // Poisson sampling with mean interval `period` is `1 - exp(-avg / period)`.
    let prob = -(-ratio).exp_m1();
    if prob <= 0.0 || !prob.is_finite() {
        return inuse_bytes;
    }
    (inuse_bytes as f64 / prob).round() as u64
}

fn parse_hex(tok: &str) -> Option<u64> {
    let hex = tok
        .strip_prefix("0x")
        .or_else(|| tok.strip_prefix("0X"))
        .unwrap_or(tok);
    u64::from_str_radix(hex, 16).ok()
}

fn parse_heap_v2(text: &str) -> io::Result<ParsedHeap> {
    let mut parsed = ParsedHeap::default();
    let mut in_maps = false;
    let mut current_addrs: Option<Vec<u64>> = None;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(rest) = line.strip_prefix("heap_v2/") {
            parsed.sample_period = rest.trim().parse::<u64>().ok();
            continue;
        }
        if line == "MAPPED_LIBRARIES:" {
            in_maps = true;
            current_addrs = None;
            continue;
        }
        if in_maps {
            // `/proc/self/maps` format: `start-end perms offset dev inode pathname`
            let mut parts = line.split_ascii_whitespace();
            let Some(range) = parts.next() else {
                continue;
            };
            let Some((start_s, end_s)) = range.split_once('-') else {
                continue;
            };
            let (Some(start), Some(end)) = (parse_hex(start_s), parse_hex(end_s)) else {
                continue;
            };
            let Some(_perms) = parts.next() else {
                continue;
            };
            let Some(offset_s) = parts.next() else {
                continue;
            };
            let Some(file_offset) = parse_hex(offset_s) else {
                continue;
            };
            let Some(_dev) = parts.next() else { continue };
            let Some(_inode) = parts.next() else { continue };
            let Some(path) = parts.next() else { continue };
            if path.starts_with('/') {
                parsed.mappings.push(Mapping {
                    start,
                    end,
                    file_offset,
                    path: path.to_owned(),
                });
            }
            continue;
        }

        if let Some(rest) = line.strip_prefix('@') {
            let addrs: Vec<u64> = rest
                .split_ascii_whitespace()
                .filter_map(parse_hex)
                .collect();
            current_addrs = (!addrs.is_empty()).then_some(addrs);
            continue;
        }

        if let Some(rest) = line.strip_prefix("t*:")
            && let Some(addrs) = current_addrs.take()
        {
            // Format: `t*: <inuse_objs>: <inuse_bytes> [<alloc_objs>: <alloc_bytes>]`
            let before_bracket = rest.split('[').next().unwrap_or(rest);
            let mut fields = before_bracket.split(':');
            let objs = fields.next().and_then(|s| s.trim().parse::<u64>().ok());
            if let Some(bytes_str) = fields.next()
                && let Ok(raw_bytes) = bytes_str.trim().parse::<u64>()
                && raw_bytes > 0
            {
                let inuse_bytes =
                    unbias_sampled_bytes(objs.unwrap_or(1), raw_bytes, parsed.sample_period);
                parsed.stacks.push(HeapStack { addrs, inuse_bytes });
            }
        }
    }

    Ok(parsed)
}

/// Computes the ELF load bias (`min(start - file_offset)`) per mapped binary so modern multi-LOAD
/// PIE binaries and shared libraries resolve addresses consistently with `llvm-symbolizer` and
/// `addr2line`.
fn compute_load_biases(mappings: &[Mapping]) -> BTreeMap<String, u64> {
    let mut biases: BTreeMap<String, u64> = BTreeMap::new();
    for m in mappings {
        if let Some(bias) = m.start.checked_sub(m.file_offset) {
            biases
                .entry(m.path.clone())
                .and_modify(|cur| *cur = (*cur).min(bias))
                .or_insert(bias);
        }
    }
    biases
}

fn resolve_module<'a>(
    addr: u64,
    mappings: &'a [Mapping],
    biases: &BTreeMap<String, u64>,
) -> Option<(&'a str, u64)> {
    let m = mappings.iter().find(|m| addr >= m.start && addr < m.end)?;
    let bias = biases
        .get(&m.path)
        .copied()
        .unwrap_or(m.start.saturating_sub(m.file_offset));
    Some((m.path.as_str(), addr.saturating_sub(bias)))
}

fn basename(path: &str) -> &str {
    Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(path)
}

/// Runs an external symbolizer (`llvm-symbolizer` or `addr2line`) by staging all offsets into an
/// anonymous temporary file for `stdin` so stdout can be drained directly via `wait_with_output`
/// without pipe deadlocks on large dumps or zombie leaks on early errors.
pub fn run_symbolizer(program: &str, args: &[&str], offsets: &[u64]) -> Option<String> {
    let mut input = tempfile::tempfile().ok()?;
    for &off in offsets {
        writeln!(input, "0x{off:x}").ok()?;
    }
    input.flush().ok()?;
    input.seek(SeekFrom::Start(0)).ok()?;
    let child = Command::new(program)
        .args(args)
        .stdin(Stdio::from(input))
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let output = child.wait_with_output().ok()?;
    if !output.status.success() {
        return None;
    }
    String::from_utf8(output.stdout).ok()
}

fn symbolize_with_llvm(binary: &str, offsets: &[u64]) -> Option<Vec<String>> {
    let stdout = run_symbolizer(
        "llvm-symbolizer",
        &[
            "--demangle",
            "--inlines=false",
            "--functions=short",
            "-e",
            binary,
        ],
        offsets,
    )?;
    // Each address produces 2+ lines separated by a blank line: function name, file:line, blank.
    let mut names = Vec::with_capacity(offsets.len());
    for block in stdout.split("\n\n") {
        let func = block.lines().next().map(str::trim).unwrap_or("");
        if !func.is_empty() {
            names.push(func.to_owned());
        }
    }
    (names.len() == offsets.len()).then_some(names)
}

fn symbolize_with_addr2line(binary: &str, offsets: &[u64]) -> Option<Vec<String>> {
    let stdout = run_symbolizer("addr2line", &["-e", binary, "-f", "-C"], offsets)?;
    let lines: Vec<&str> = stdout.lines().collect();
    if lines.len() < offsets.len() * 2 {
        return None;
    }
    let mut names = Vec::with_capacity(offsets.len());
    for i in 0..offsets.len() {
        names.push(lines[i * 2].trim().to_owned());
    }
    Some(names)
}

fn truncate_symbol(name: &str, max_chars: usize) -> String {
    let mut chars = name.chars();
    let head: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        format!("{head}…")
    } else {
        head
    }
}

fn symbolize_addresses(parsed: &ParsedHeap) -> BTreeMap<u64, String> {
    let biases = compute_load_biases(&parsed.mappings);
    let mut by_bin: BTreeMap<String, BTreeSet<(u64, u64)>> = BTreeMap::new();
    let mut resolved = BTreeMap::new();

    for stack in &parsed.stacks {
        for &addr in &stack.addrs {
            if resolved.contains_key(&addr) {
                continue;
            }
            if let Some((path, rel)) = resolve_module(addr, &parsed.mappings, &biases) {
                by_bin
                    .entry(path.to_owned())
                    .or_default()
                    .insert((addr, rel));
            } else {
                resolved.insert(addr, format!("0x{addr:x}"));
            }
        }
    }

    for (bin, pairs) in by_bin {
        let base = basename(&bin).to_owned();
        let pairs: Vec<(u64, u64)> = pairs.into_iter().collect();
        let offsets: Vec<u64> = pairs.iter().map(|&(_, rel)| rel).collect();
        let symbols = if Path::new(&bin).is_file() {
            symbolize_with_llvm(&bin, &offsets).or_else(|| symbolize_with_addr2line(&bin, &offsets))
        } else {
            None
        };
        match symbols {
            Some(names) => {
                for ((addr, rel), name) in pairs.into_iter().zip(names) {
                    let label = if name.is_empty() || name == "??" {
                        format!("{base} · 0x{rel:x}")
                    } else {
                        format!("{base} · {}", truncate_symbol(&name, 200))
                    };
                    resolved.insert(addr, label);
                }
            }
            None => {
                for (addr, rel) in pairs {
                    resolved.insert(addr, format!("{base} · 0x{rel:x}"));
                }
            }
        }
    }
    resolved
}

#[derive(Default)]
struct Node {
    bytes: u64,
    children: BTreeMap<String, Node>,
}

pub(crate) fn flame_from_file(path: &Path) -> io::Result<Chart> {
    let text = std::fs::read_to_string(path)?;
    flame_from_str(&text)
}

pub fn flame_from_str(text: &str) -> io::Result<Chart> {
    let parsed = parse_heap_v2(text)?;
    let symbols = symbolize_addresses(&parsed);
    let mut root = Node::default();
    for stack in &parsed.stacks {
        let mut node = &mut root;
        node.bytes = node.bytes.saturating_add(stack.inuse_bytes);
        // jemalloc lists frames leaf-first; reverse so frame 1 is the root of the flamegraph.
        for &addr in stack.addrs.iter().rev() {
            let name = symbols
                .get(&addr)
                .cloned()
                .unwrap_or_else(|| format!("0x{addr:x}"));
            node = node.children.entry(name).or_default();
            node.bytes = node.bytes.saturating_add(stack.inuse_bytes);
        }
    }

    let extent = root.bytes as f64;
    let mut lanes = Vec::<Lane>::new();
    let mut stack = vec![(&root, 0usize, 0u64)];
    while let Some((parent, depth, mut start)) = stack.pop() {
        if parent.children.is_empty() {
            continue;
        }
        if lanes.len() <= depth {
            lanes.push(Lane {
                name: format!("Frame {}", depth + 1),
                bars: Vec::new(),
            });
        }
        for (name, node) in &parent.children {
            lanes[depth].bars.push(Bar {
                start: start as f64,
                width: node.bytes as f64,
                label: name.clone(),
                category: "heap".into(),
                ..Bar::default()
            });
            stack.push((node, depth + 1, start));
            start = start.saturating_add(node.bytes);
        }
    }
    for lane in &mut lanes {
        lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
    }
    Ok(Chart {
        title: "Sampled heap stacks (peak in-use)",
        unit: "bytes",
        extent,
        lanes,
    })
}
