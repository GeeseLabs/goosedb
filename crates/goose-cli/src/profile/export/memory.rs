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

//! Build an aligned memory timeline report and peak-operator attribution from `memory.json`.

use std::io;
use std::path::Path;

use serde::Serialize;

use crate::profile::export::timeline;
use crate::profile::export::timeline::ActiveOperator;
use crate::profile::memory::HeapDumpInfo;
use crate::profile::memory::MemoryCapture;
use crate::profile::memory::MemorySample;

/// Threshold above which `VmHWM` vs sampled peak RSS warns that a short peak may have fallen
/// between periodic samples.
const VM_HWM_WARNING_RATIO: f64 = 1.05;

#[derive(Debug, Serialize)]
pub struct MemoryReport {
    pub(crate) interval_ms: u64,
    pub(crate) extent_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) vm_hwm_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) sampled_peak_rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vm_hwm_gap_pct: Option<f64>,
    pub between_samples_warning: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) heap_dump: Option<HeapDumpInfo>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peak_rss: Option<MemoryPeak>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) peak_allocated: Option<MemoryPeak>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) peak_resident: Option<MemoryPeak>,
    pub(crate) samples: Vec<MemoryPoint>,
}

#[derive(Debug, Serialize)]
pub struct MemoryPeak {
    pub t_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) active_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) retained_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mapped_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub breakdown: Option<RssBreakdown>,
    pub active_operators: Vec<ActiveOperator>,
}

/// Four-way decomposition of OS RSS at a sample point when both OS RSS and jemalloc stats exist:
/// - `allocated_bytes`: live allocations tracked by jemalloc (`stats.allocated`)
/// - `slab_overhead_bytes`: jemalloc size-class / page internal fragmentation (`active -
///   allocated`)
/// - `dirty_pages_bytes`: jemalloc dirty/muzzy pages not yet purged back to the OS (`resident -
///   active`)
/// - `non_jemalloc_rss_bytes`: OS RSS outside jemalloc (`rss - resident`), including executable
///   text/data, thread stacks, glibc/libc allocations, mmap'd file pages, and foreign Arrow buffers
/// - `retained_bytes`: virtual extents retained by jemalloc (`stats.retained`, not necessarily RSS)
#[derive(Debug, Serialize)]
pub struct RssBreakdown {
    pub allocated_bytes: u64,
    pub slab_overhead_bytes: u64,
    pub dirty_pages_bytes: u64,
    pub non_jemalloc_rss_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) retained_bytes: Option<u64>,
}

#[derive(Debug, Serialize)]
pub(crate) struct MemoryPoint {
    pub(crate) t_us: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) rss_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) allocated_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) active_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) resident_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) retained_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) mapped_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) top_ops: Vec<String>,
}

fn breakdown_for(sample: &MemorySample) -> Option<RssBreakdown> {
    let rss = sample.rss_bytes?;
    let allocated = sample.allocated_bytes?;
    let active = sample.active_bytes?;
    let resident = sample.resident_bytes?;
    Some(RssBreakdown {
        allocated_bytes: allocated,
        slab_overhead_bytes: active.saturating_sub(allocated),
        dirty_pages_bytes: resident.saturating_sub(active),
        non_jemalloc_rss_bytes: rss.saturating_sub(resident),
        retained_bytes: sample.retained_bytes,
    })
}

fn format_op_brief(op: &ActiveOperator) -> String {
    match &op.phase {
        Some(phase) => format!("{} / {} ({}t)", op.operator, phase, op.threads),
        None if op.state == "compute" => format!("{} ({}t)", op.operator, op.threads),
        None => format!("{} [{}] ({}t)", op.operator, op.state, op.threads),
    }
}

fn build_peak(sample: &MemorySample, active_operators: Vec<ActiveOperator>) -> MemoryPeak {
    MemoryPeak {
        t_us: sample.t_ns as f64 / 1000.0,
        rss_bytes: sample.rss_bytes,
        allocated_bytes: sample.allocated_bytes,
        active_bytes: sample.active_bytes,
        resident_bytes: sample.resident_bytes,
        retained_bytes: sample.retained_bytes,
        mapped_bytes: sample.mapped_bytes,
        breakdown: breakdown_for(sample),
        active_operators,
    }
}

/// Returns the earliest sample index achieving the maximum value (first-peak tie-breaking), so a
/// post-peak plateau (e.g. jemalloc dirty pages staying flat after operators finish) attributes to
/// the moment memory actually reached its peak.
fn first_max_index(
    samples: &[MemorySample],
    get: impl Fn(&MemorySample) -> Option<u64>,
) -> Option<usize> {
    let mut best: Option<(usize, u64)> = None;
    for (i, s) in samples.iter().enumerate() {
        if let Some(v) = get(s)
            && best.is_none_or(|(_, max_v)| v > max_v)
        {
            best = Some((i, v));
        }
    }
    best.map(|(i, _)| i)
}

pub fn build_report(
    capture: MemoryCapture,
    expected_pid: u64,
    timeline_extent_us: f64,
    trace_path: &Path,
) -> io::Result<MemoryReport> {
    if capture.pid != expected_pid {
        return Err(io::Error::other(
            "memory.json belongs to a different process",
        ));
    }
    let mut samples = capture.samples;
    samples.sort_by_key(|s| s.t_ns);
    let timestamps_us: Vec<f64> = samples.iter().map(|s| s.t_ns as f64 / 1000.0).collect();
    let active_by_sample = if trace_path.is_file() && !timestamps_us.is_empty() {
        timeline::sample_active_operators(trace_path, expected_pid, &timestamps_us)?
    } else {
        vec![Vec::new(); timestamps_us.len()]
    };

    let peak_rss_idx = first_max_index(&samples, |s| s.rss_bytes);
    let peak_allocated_idx = first_max_index(&samples, |s| s.allocated_bytes);
    let peak_resident_idx = first_max_index(&samples, |s| s.resident_bytes);

    let sampled_peak_rss_bytes = peak_rss_idx.and_then(|i| samples[i].rss_bytes);
    let (vm_hwm_gap_pct, between_samples_warning) =
        match (capture.vm_hwm_bytes, sampled_peak_rss_bytes) {
            (Some(hwm), Some(sampled)) if sampled > 0 => {
                if hwm > sampled {
                    let gap_pct = (hwm - sampled) as f64 * 100.0 / sampled as f64;
                    let warn = (hwm as f64) > (sampled as f64) * VM_HWM_WARNING_RATIO;
                    (Some(gap_pct), warn)
                } else {
                    (Some(0.0), false)
                }
            }
            _ => (None, false),
        };

    let peak_rss = peak_rss_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));
    let peak_allocated =
        peak_allocated_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));
    let peak_resident =
        peak_resident_idx.map(|i| build_peak(&samples[i], active_by_sample[i].clone()));

    let max_sample_us = timestamps_us.last().copied().unwrap_or(0.0);
    let extent_us = timeline_extent_us.max(max_sample_us);

    let points = samples
        .into_iter()
        .zip(active_by_sample)
        .map(|(s, ops)| {
            let top_ops = ops.iter().take(3).map(format_op_brief).collect();
            MemoryPoint {
                t_us: s.t_ns as f64 / 1000.0,
                rss_bytes: s.rss_bytes,
                allocated_bytes: s.allocated_bytes,
                active_bytes: s.active_bytes,
                resident_bytes: s.resident_bytes,
                retained_bytes: s.retained_bytes,
                mapped_bytes: s.mapped_bytes,
                top_ops,
            }
        })
        .collect();

    Ok(MemoryReport {
        interval_ms: capture.interval_ms,
        extent_us,
        vm_hwm_bytes: capture.vm_hwm_bytes,
        sampled_peak_rss_bytes,
        vm_hwm_gap_pct,
        between_samples_warning,
        heap_dump: capture.heap_dump,
        peak_rss,
        peak_allocated,
        peak_resident,
        samples: points,
    })
}
