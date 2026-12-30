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

//! Collect exclusive thread intervals in the isolated SQL process.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::sync::OnceLock;

use goose_ir::timeline::Activity;
use goose_ir::timeline::DriverInterval;
use goose_ir::timeline::Event;
use goose_ir::timeline::Observer;
use goose_ir::timeline::OperatorContext;
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::json;

// A full buffer stops retaining intervals. Totals still include all transitions.
const MAX_INTERVALS: usize = 1_000_000;
const FLUSH_AT: usize = 1024;

static CAPTURE: OnceLock<Capture> = OnceLock::new();
thread_local! {
    static LANE: RefCell<Lane> = RefCell::new(Lane::default());
}

struct Capture {
    clock_start: crate::profile::sys::Clock,
    scheduler_start: crate::profile::scheduler::Snapshot,
    origin_ns: u64,
    counters: Option<crate::profile::sys::Counts>,
    memory: Mutex<Option<crate::profile::memory::Sampler>>,
    data: Mutex<Data>,
}
#[derive(Default)]
struct Data {
    threads: Vec<(String, Option<u64>)>,
    intervals: Vec<(usize, Interval)>,
    totals: BTreeMap<(usize, Label), Total>,
    drivers: Vec<DriverInterval>,
    parked: BTreeMap<usize, u64>,
    stopped: bool,
    driver_totals: BTreeMap<(usize, usize, &'static str), u64>,
    dropped: u64,
    first_dropped_ns: Option<u64>,
}
impl Data {
    fn end_park(&mut self, tid: usize, end: u64) {
        // No begin event means the worker was already waiting when capture began.
        let start = self.parked.remove(&tid).unwrap_or(0);
        let duration = end.saturating_sub(start);
        let label = Label {
            state: "scheduler idle",
            operator: "worker",
            ..Default::default()
        };
        let total = self.totals.entry((tid, label)).or_default();
        total.wall_ns += duration;
        total.missing_cpu = true;
        if self.drivers.len() + self.intervals.len() < MAX_INTERVALS {
            self.intervals.push((
                tid,
                Interval {
                    frame: Frame {
                        label,
                        morsel: None,
                        ..Frame::default()
                    },
                    start,
                    duration,
                },
            ));
        } else {
            self.note_drop(start);
        }
    }
    fn note_drop(&mut self, at: u64) {
        self.first_dropped_ns = Some(self.first_dropped_ns.map_or(at, |old| at.min(old)));
        self.dropped += 1;
    }
}
#[derive(Clone, Copy, Default, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Label {
    state: &'static str,
    operator: &'static str,
    instance: Option<u64>,
    phase: Option<&'static str>,
    pipeline: usize,
    driver: usize,
}
#[derive(Clone, Copy, Default)]
struct Frame {
    rows_in: usize,
    rows_out: usize,
    bytes: Option<usize>,
    label: Label,
    morsel: Option<u64>,
}
#[derive(Default, Serialize)]
struct Total {
    wall_ns: u64,
    cpu_ns: Option<u64>,
    missing_cpu: bool,
    input_rows: u64,
    output_rows: u64,
    output_bytes: u64,
}
#[derive(Clone, Copy)]
struct Tick {
    wall: u64,
    cpu: Option<u64>,
}
struct Interval {
    frame: Frame,
    start: u64,
    duration: u64,
}
#[derive(Default)]
struct Lane {
    tid: Option<usize>,
    stack: Vec<Frame>,
    previous: Option<Tick>,
    intervals: Vec<Interval>,
    totals: BTreeMap<Label, Total>,
}

pub fn start() -> Result<(), &'static str> {
    let scheduler_start = crate::profile::scheduler::Snapshot::read();
    let origin_ns = goose_ir::GlobalContext::current().monotonic_ns();
    let memory = crate::profile::memory::Sampler::start(origin_ns)
        .map_err(|_| "could not start memory sampler thread")?;
    CAPTURE
        .set(Capture {
            scheduler_start,
            clock_start: crate::profile::sys::Clock::now(),
            origin_ns,
            counters: crate::profile::sys::read_counts(),
            memory: Mutex::new(memory),
            data: Mutex::default(),
        })
        .map_err(|_| "a capture is already active")?;
    // The calibration run measures process counters over the same SQL boundary
    // with event collection disabled. Both runs still use an isolated child.
    if goose_ir::GlobalContext::current()
        .env_var_os("GOOSE_PROFILE_COUNTERS_ONLY")
        .is_none()
    {
        goose_ir::timeline::install(Observer {
            event: record,
            current_operator,
            operator_cost,
            timestamp: || {
                let origin_ns = CAPTURE.get().expect("capture installed").origin_ns;
                goose_ir::GlobalContext::current()
                    .monotonic_ns()
                    .saturating_sub(origin_ns)
            },
        })
        .map_err(|_| "a trace observer is already installed")?;
    }
    Ok(())
}

pub fn current_operator() -> Option<OperatorContext> {
    LANE.with_borrow(|lane| {
        let label = lane.stack.last()?.label;
        if label.state != "compute" {
            return None;
        }
        Some(OperatorContext {
            name: label.operator,
            instance: label.instance?,
            phase: label.phase,
        })
    })
}

fn record(event: Event) {
    let capture = CAPTURE.get().expect("observer installed after capture");
    if let Event::DriverInterval(span) = event {
        if span.from_ns >= span.to_ns {
            return;
        }
        let mut data = capture.data.lock();
        *data
            .driver_totals
            .entry((span.pipeline, span.driver, span.state))
            .or_default() += span.to_ns - span.from_ns;
        if data.drivers.len() + data.intervals.len() < MAX_INTERVALS {
            data.drivers.push(span);
        } else {
            data.note_drop(span.from_ns);
        }
        return;
    }
    LANE.with_borrow_mut(|lane| {
        if let Event::Output { rows, bytes } = event {
            if let Some(frame) = lane.stack.last_mut() {
                frame.rows_out += rows;
                if let Some(n) = bytes {
                    *frame.bytes.get_or_insert(0) += n;
                }
                let total = lane.totals.entry(frame.label).or_default();
                total.output_rows += rows as u64;
                total.output_bytes += bytes.unwrap_or(0) as u64;
            }
            return;
        }
        let tid = *lane.tid.get_or_insert_with(|| {
            let mut d = capture.data.lock();
            let id = d.threads.len();
            d.threads.push((
                std::thread::current().name().unwrap_or("worker").to_owned(),
                crate::profile::sys::tid(),
            ));
            id
        });
        if let Event::WorkerPark { at, entering } = event {
            let mut data = capture.data.lock();
            if !data.stopped {
                if entering {
                    data.parked.insert(tid, at);
                } else {
                    data.end_park(tid, at);
                }
            }
            return;
        }
        let clock = goose_ir::GlobalContext::current();
        let tick = Tick {
            wall: clock.monotonic_ns().saturating_sub(capture.origin_ns),
            cpu: clock.thread_cpu_time_ns(),
        };
        if let (Some(frame), Some(last)) = (lane.stack.last_mut(), lane.previous) {
            let duration = tick.wall.saturating_sub(last.wall);
            let total = lane.totals.entry(frame.label).or_default();
            total.wall_ns += duration;
            if let Some(delta) = tick
                .cpu
                .zip(last.cpu)
                .and_then(|(now, before)| now.checked_sub(before))
            {
                *total.cpu_ns.get_or_insert(0) += delta;
            } else {
                total.missing_cpu = true;
            }
            lane.intervals.push(Interval {
                frame: *frame,
                start: last.wall,
                duration,
            });
            frame.rows_in = 0;
            frame.rows_out = 0;
            frame.bytes = None;
        }
        match event {
            Event::Output { .. } | Event::WorkerPark { .. } | Event::DriverInterval(_) => {
                unreachable!()
            }
            Event::Leave => {
                lane.stack.pop().expect("trace span on its original thread");
            }
            Event::Enter(action) => {
                let mut frame = lane.stack.last().copied().unwrap_or(Frame {
                    label: Label {
                        state: "unattributed",
                        operator: "execution",
                        ..Default::default()
                    },
                    ..Frame::default()
                });
                match action {
                    Activity::Query => frame.label.operator = "query",
                    Activity::Morsel { id } => frame.morsel = Some(id),
                    Activity::Driver {
                        pipeline,
                        driver,
                        owner,
                    } => {
                        frame.label.pipeline = pipeline;
                        frame.label.driver = driver;
                        // A helper may run unrelated work on this thread. Only the
                        // submitting scope can identify the operator that owns it.
                        frame.morsel = None;
                        frame.label.operator = owner.map_or("driver", |ctx| ctx.name);
                        frame.label.instance = owner.map(|ctx| ctx.instance);
                        frame.label.phase = owner.and_then(|ctx| ctx.phase);
                        frame.label.state = if owner.is_some() {
                            "compute"
                        } else {
                            "unattributed"
                        };
                    }
                    Activity::Compute {
                        operator,
                        instance,
                        rows,
                    } => {
                        frame.rows_in = rows;
                        frame.label.operator = operator;
                        frame.label.instance = instance;
                        frame.label.phase = None;
                        frame.label.state = "compute";
                        lane.totals.entry(frame.label).or_default().input_rows += rows as u64;
                    }
                    Activity::Phase(phase) => frame.label.phase = Some(phase),
                    Activity::Wait(reason) => frame.label.state = reason,
                    Activity::Spill => frame.label.state = "spill",
                }
                lane.stack.push(frame);
            }
        }
        lane.previous = Some(tick);
        if lane.stack.is_empty() || lane.intervals.len() >= FLUSH_AT {
            let mut d = capture.data.lock();
            let room = MAX_INTERVALS.saturating_sub(d.intervals.len() + d.drivers.len());
            for (i, interval) in lane.intervals.drain(..).enumerate() {
                if i < room {
                    d.intervals.push((tid, interval));
                } else {
                    d.note_drop(interval.start);
                }
            }
            for (label, value) in std::mem::take(&mut lane.totals) {
                let total = d.totals.entry((tid, label)).or_default();
                total.wall_ns += value.wall_ns;
                if let Some(ns) = value.cpu_ns {
                    *total.cpu_ns.get_or_insert(0) += ns;
                }
                total.missing_cpu |= value.missing_cpu;
                total.input_rows += value.input_rows;
                total.output_rows += value.output_rows;
                total.output_bytes += value.output_bytes;
            }
        }
    });
}

fn operator_cost(id: u64) -> Option<goose_ir::timeline::OperatorCost> {
    let capture = CAPTURE.get()?;
    let mut cost = goose_ir::timeline::OperatorCost::default();
    let mut seen = false;
    let mut missing = false;
    let mut add = |label: &Label, total: &Total| {
        if label.instance != Some(id) {
            return;
        }
        seen = true;
        if matches!(label.state, "compute" | "spill") {
            missing |= total.missing_cpu;
            if let Some(ns) = total.cpu_ns {
                *cost.self_cpu_ns.get_or_insert(0) += ns;
            }
        } else {
            *cost.waits_ns.entry(label.state).or_default() += total.wall_ns;
        }
    };
    for ((_, label), total) in &capture.data.lock().totals {
        add(label, total);
    }
    LANE.with_borrow(|lane| {
        for (label, total) in &lane.totals {
            add(label, total);
        }
    });
    if missing {
        cost.self_cpu_ns = None;
    }
    seen.then_some(cost)
}

pub(crate) fn capture_id() -> Option<String> {
    CAPTURE
        .get()
        .map(|capture| format!("{}-{}", std::process::id(), capture.clock_start.unix_ns))
}

pub(crate) fn finish(
    dir: &Path,
    shuffle: Option<&goose_control::ShuffleProfileDto>,
) -> io::Result<()> {
    let capture = CAPTURE.get().expect("capture started");
    if let Some(sampler) = capture.memory.lock().take() {
        sampler.finish(dir)?;
    }
    let clock_end = crate::profile::sys::Clock::now();
    let counters = crate::profile::sys::read_counts()
        .zip(capture.counters)
        .and_then(|(end, start)| end.since(start));
    let query_wall_ns = goose_ir::GlobalContext::current()
        .monotonic_ns()
        .saturating_sub(capture.origin_ns);
    let scheduler_end = crate::profile::scheduler::Snapshot::read();
    let pid = std::process::id();
    let driver_pid = pid ^ (1 << 30);
    let mut data = capture.data.lock();
    data.stopped = true;
    let parked: Vec<_> = data.parked.keys().copied().collect();
    for tid in parked {
        data.end_park(tid, query_wall_ns);
    }
    let thread_id = |index: usize| data.threads[index].1.unwrap_or(index as u64);
    let threads: Vec<_> = data
        .threads
        .iter()
        .enumerate()
        .map(|(index, (name, tid))| {
            let scheduler = scheduler_end.thread_since(&capture.scheduler_start, *tid);
            json!({"tid":thread_id(index),"os_tid":tid,"name":name,"scheduler":scheduler})
        })
        .collect();
    let mut trace = BufWriter::new(File::create(dir.join("trace.json"))?);
    write!(trace, "{{\"displayTimeUnit\":\"ns\",\"traceEvents\":[")?;
    let query_id = format!("{}-{}", pid, capture.clock_start.unix_ns);
    let mut first = true;
    let mut event = |value| -> io::Result<()> {
        if !std::mem::take(&mut first) {
            trace.write_all(b",")?;
        }
        serde_json::to_writer(&mut trace, &value)?;
        Ok(())
    };
    event(
        json!({"ph":"M","name":"process_name","pid":pid,"tid":0,"args":{"name":format!("SQL {query_id}")}}),
    )?;
    event(
        json!({"ph":"M","name":"process_name","pid":driver_pid,"tid":0,"args":{"name":"Logical drivers"}}),
    )?;
    for (index, (name, _)) in data.threads.iter().enumerate() {
        let tid = thread_id(index);
        event(json!({"ph":"M","name":"thread_name","pid":pid,"tid":tid,"args":{"name":name}}))?;
    }
    for (tid, interval) in &data.intervals {
        let label = interval.frame.label;
        event(
            json!({"ph":"X","name":label.operator,"cat":label.state,"pid":pid,"tid":thread_id(*tid),
            "ts":interval.start as f64 / 1000.0,"dur":interval.duration as f64 / 1000.0,
            "args":{"state":label.state,"operator_id":label.instance,"phase":label.phase,"pipeline":label.pipeline,"driver":label.driver,"morsel":interval.frame.morsel,"input_rows":interval.frame.rows_in,"output_rows":interval.frame.rows_out,"output_bytes":interval.frame.bytes}}),
        )?;
    }
    let mut driver_tracks = BTreeMap::new();
    for span in &data.drivers {
        let next = driver_tracks.len();
        let id = *driver_tracks
            .entry((span.pipeline, span.driver))
            .or_insert(next);
        event(
            json!({"ph":"X","name":span.state,"cat":"driver","pid":driver_pid,"tid":id,
            "ts":span.from_ns as f64 / 1000.0,"dur":(span.to_ns-span.from_ns) as f64 / 1000.0,
            "args":{"pipeline":span.pipeline,"driver":span.driver}}),
        )?;
    }
    for ((pipeline, driver), tid) in driver_tracks {
        event(
            json!({"ph":"M","name":"thread_name","pid":driver_pid,"tid":tid,
            "args":{"name":format!("Pipeline {pipeline} / driver {driver}")}}),
        )?;
    }
    let driver_totals: Vec<_> = data.driver_totals.iter().map(|((pipeline, driver, state), ns)|
        json!({"pipeline":pipeline,"driver":driver,"state":state,"wall_ns":ns})).collect();
    write!(
        trace,
        "],\"dropped\":{},\"firstDroppedNs\":{}}}",
        data.dropped,
        serde_json::to_string(&data.first_dropped_ns)?
    )?;
    trace.flush()?;
    let groups = data.totals.iter().map(|((tid, label), t)| {
        let cpu = t.cpu_ns.filter(|_| !t.missing_cpu);
        let reports_output = label.state == "compute" && matches!(label.operator, "Scan" | "UniqueGroup" | "Expand" | "Unnest" | "RuntimeFilter" | "Filter" | "Project" | "HashJoinProbe" | "NotIn" | "CandidateJoin" | "ElidedJoinProject" | "RowNumbers" | "Limit");
        let denominator = if label.operator == "Scan" { t.output_rows } else { t.input_rows };
        json!({"tid":thread_id(*tid),"pipeline":label.pipeline,"driver":label.driver,"operator":label.operator,"operator_id":label.instance,"phase":label.phase,
               "state":label.state,"wall_ns":t.wall_ns,"thread_cpu_ns":cpu,"input_rows":t.input_rows,
               "output_rows":reports_output.then_some(t.output_rows),
               "output_bytes":(label.operator == "Scan" && label.state == "compute").then_some(t.output_bytes),
               "cpu_ns_per_row":cpu.filter(|_| denominator != 0).map(|ns| ns as f64 / denominator as f64)})
    }).collect::<Vec<_>>();
    let mut out = BufWriter::new(File::create(dir.join("profile.json"))?);
    serde_json::to_writer(
        &mut out,
        &json!({"shuffle":shuffle,"pid":pid,"query_id":query_id,"clock_start":capture.clock_start,"clock_end":clock_end,"threads":threads,"query_wall_ns":query_wall_ns,"process_counters":counters,
        "host_vcpu_steal":scheduler_end.steal_since(&capture.scheduler_start),
        "groups":groups,"driver_intervals":driver_totals,"dropped_intervals":data.dropped,
        "first_dropped_ns":data.first_dropped_ns}),
    )?;
    out.flush()
}

#[cfg(feature = "test-utils")]
pub fn recorded_input_rows(instance: u64) -> u64 {
    let data = CAPTURE.get().unwrap().data.lock();
    data.totals
        .iter()
        .filter(|((_, label), _)| label.instance == Some(instance))
        .map(|(_, cost)| cost.input_rows)
        .sum()
}
