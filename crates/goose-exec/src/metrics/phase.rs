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

//! Exclusive timings for work outside a fused block. Each run belongs to
//! one OS thread. The task clock folds per-thread intervals at a fork.

use std::sync::Arc;

use goose_ir::GlobalContext;
use goose_ir::task_path::OperatorTimer;
use goose_ir::task_path::Sample;
use goose_ir::task_path::Wait;

use super::OperatorMetrics;

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    Source,
    Build,
    Probe,
    Ingest,
    Finalize,
    Merge,
    Exchange,
}

/// Sums of exclusive driver intervals, including the wall intervals spent
/// waiting. An absent CPU reading means that phase was never executed or
/// at least one contributing thread had no CPU clock.
#[derive(Debug, Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PhaseTimes {
    pub wall_time_ns: u64,
    pub self_cpu_ns: Option<u64>,
    pub build_cpu_ns: Option<u64>,
    pub probe_cpu_ns: Option<u64>,
    pub ingest_cpu_ns: Option<u64>,
    pub finalize_cpu_ns: Option<u64>,
    pub merge_cpu_ns: Option<u64>,
    pub source_cpu_ns: Option<u64>,
    pub exchange_cpu_ns: Option<u64>,
    pub wait_input_ns: u64,
    pub wait_credit_ns: u64,
    pub wait_spill_ns: u64,
    pub wait_scan_io_ns: u64,
    pub wait_pool_queue_ns: u64,
    pub wait_exchange_finish_ns: u64,
    pub wait_stage_setup_ns: u64,
    // Distinguish an unobserved phase from an observed interval with
    // missing thread CPU data when folding worker replicas.
    missing_cpu: u8,
}

impl PhaseTimes {
    /// All measured intervals in nanoseconds. Missing CPU readings stay absent.
    pub fn fields(&self) -> impl Iterator<Item = (&'static str, u64)> {
        [
            ("wall_time_ns", Some(self.wall_time_ns)),
            ("self_cpu_ns", self.self_cpu_ns),
            ("source_cpu_ns", self.source_cpu_ns),
            ("build_cpu_ns", self.build_cpu_ns),
            ("probe_cpu_ns", self.probe_cpu_ns),
            ("ingest_cpu_ns", self.ingest_cpu_ns),
            ("finalize_cpu_ns", self.finalize_cpu_ns),
            ("merge_cpu_ns", self.merge_cpu_ns),
            ("exchange_cpu_ns", self.exchange_cpu_ns),
            ("wait_input_ns", Some(self.wait_input_ns)),
            ("wait_credit_ns", Some(self.wait_credit_ns)),
            ("wait_spill_ns", Some(self.wait_spill_ns)),
            ("wait_scan_io_ns", Some(self.wait_scan_io_ns)),
            ("wait_pool_queue_ns", Some(self.wait_pool_queue_ns)),
            (
                "wait_exchange_finish_ns",
                Some(self.wait_exchange_finish_ns),
            ),
            ("wait_stage_setup_ns", Some(self.wait_stage_setup_ns)),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.map(|ns| (name, ns)))
    }

    pub(super) fn render(&self, node: &mut goose_ir::display::ExplainNode, rows: u64) {
        let mut has_wait = false;
        for (field, ns) in self.fields() {
            if field.starts_with("wait_") {
                if ns == 0 {
                    continue;
                }
                has_wait = true;
            }
            let key = if field == "wall_time_ns" {
                "wall"
            } else {
                field.trim_end_matches("_ns")
            };
            node.metric(&format!("{key}_ms"), format!("{:.3}", ns as f64 / 1e6));
        }
        if !has_wait {
            node.metric("wait_ms", 0);
        }
        if let Some(cpu) = self.self_cpu_ns
            && rows != 0
        {
            node.metric("cpu_per_row_ns", format!("{:.2}", cpu as f64 / rows as f64));
        }
    }

    fn cpu(&mut self, phase: Phase) -> &mut Option<u64> {
        match phase {
            Phase::Source => &mut self.source_cpu_ns,
            Phase::Build => &mut self.build_cpu_ns,
            Phase::Probe => &mut self.probe_cpu_ns,
            Phase::Ingest => &mut self.ingest_cpu_ns,
            Phase::Finalize => &mut self.finalize_cpu_ns,
            Phase::Merge => &mut self.merge_cpu_ns,
            Phase::Exchange => &mut self.exchange_cpu_ns,
        }
    }

    fn record(&mut self, phase: Phase, wall: u64, cpu: Option<u64>, waits: Sample) {
        self.wall_time_ns = self.wall_time_ns.saturating_add(wall);
        if cpu.is_none() {
            self.missing_cpu |= 1 << phase as u8;
        }
        if self.missing_cpu & (1 << phase as u8) == 0 {
            add(self.cpu(phase), cpu);
        } else {
            *self.cpu(phase) = None;
        }
        if self.missing_cpu == 0 {
            add(&mut self.self_cpu_ns, cpu);
        } else {
            self.self_cpu_ns = None;
        }
        self.record_waits(waits);
    }
    fn record_waits(&mut self, waits: Sample) {
        self.wait_input_ns += waits.phases[1];
        self.wait_credit_ns += waits.phases[2];
        self.wait_spill_ns += waits.phases[3];
        self.wait_scan_io_ns += waits.breakdown.scan_io_ns;
        self.wait_pool_queue_ns += waits.breakdown.pool_queue_wait_ns;
        self.wait_exchange_finish_ns += waits.breakdown.exchange_finish_ns;
        self.wait_stage_setup_ns += waits.breakdown.stage_setup_ns;
    }

    pub(super) fn merge_from(&mut self, other: &Self) {
        self.missing_cpu |= other.missing_cpu;
        if self.missing_cpu == 0 {
            add(&mut self.self_cpu_ns, other.self_cpu_ns);
        } else {
            self.self_cpu_ns = None;
        }
        let mut other = other.clone();
        for kind in [
            Phase::Source,
            Phase::Build,
            Phase::Probe,
            Phase::Ingest,
            Phase::Finalize,
            Phase::Merge,
            Phase::Exchange,
        ] {
            if self.missing_cpu & (1 << kind as u8) == 0 {
                add(self.cpu(kind), *other.cpu(kind));
            } else {
                *self.cpu(kind) = None;
            }
        }
        self.wall_time_ns = self.wall_time_ns.saturating_add(other.wall_time_ns);
        self.wait_input_ns = self.wait_input_ns.saturating_add(other.wait_input_ns);
        self.wait_credit_ns = self.wait_credit_ns.saturating_add(other.wait_credit_ns);
        self.wait_spill_ns = self.wait_spill_ns.saturating_add(other.wait_spill_ns);
        self.wait_scan_io_ns = self.wait_scan_io_ns.saturating_add(other.wait_scan_io_ns);
        self.wait_pool_queue_ns = self
            .wait_pool_queue_ns
            .saturating_add(other.wait_pool_queue_ns);
        self.wait_exchange_finish_ns = self
            .wait_exchange_finish_ns
            .saturating_add(other.wait_exchange_finish_ns);
        self.wait_stage_setup_ns = self
            .wait_stage_setup_ns
            .saturating_add(other.wait_stage_setup_ns);
    }
}

fn add(total: &mut Option<u64>, increment: Option<u64>) {
    if let Some(ns) = increment {
        *total = Some(total.unwrap_or_default().saturating_add(ns));
    }
}

#[must_use]
pub(crate) struct Guard {
    metrics: Arc<OperatorMetrics>,
    phase: Phase,
    timer: Option<OperatorTimer>,
}
impl Drop for Guard {
    fn drop(&mut self) {
        let time = self.timer.take().expect("active timer").finish();
        self.metrics.phases.lock().get_or_insert_default().record(
            self.phase,
            time.wall_ns,
            time.cpu_ns,
            time.waits,
        );
    }
}
impl OperatorMetrics {
    pub(crate) fn phase(
        self: &Arc<Self>,
        phase: Phase,
        host: Option<&Arc<GlobalContext>>,
    ) -> Guard {
        Guard {
            metrics: self.clone(),
            phase,
            timer: Some(OperatorTimer::begin(
                host.cloned().or_else(crate::pool::try_active_driver_host),
            )),
        }
    }
    pub(crate) fn record_wait(&self, reason: Wait, elapsed: u64) {
        let mut waits = Sample::default();
        waits.add_wait(reason, elapsed);
        let mut phases = self.phases.lock();
        let phase = phases.get_or_insert_default();
        phase.wall_time_ns = phase.wall_time_ns.saturating_add(elapsed);
        phase.record_waits(waits);
    }
}
