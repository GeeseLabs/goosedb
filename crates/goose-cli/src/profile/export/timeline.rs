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

use std::collections::BTreeMap;
use std::fmt;
use std::io;

use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::de::SeqAccess;
use serde::de::Visitor;

use crate::profile::export::charts::Bar;
use crate::profile::export::charts::Chart;
use crate::profile::export::charts::Lane;

#[derive(Default, Deserialize, Serialize)]
pub struct Details {
    #[serde(
        default,
        deserialize_with = "instance",
        skip_serializing_if = "Option::is_none"
    )]
    operator_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_rows: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    morsel: Option<u64>,
    pipeline: Option<u64>,
    driver: Option<u64>,
}

pub(crate) fn instance<'de, D: Deserializer<'de>>(de: D) -> Result<Option<String>, D::Error> {
    Ok(Option::<u64>::deserialize(de)?.map(|id| id.to_string()))
}

#[derive(Deserialize)]
struct Event {
    name: String,
    ph: String,
    pid: u64,
    tid: u64,
    cat: Option<String>,
    ts: Option<f64>,
    dur: Option<f64>,
    #[serde(default)]
    args: Args,
}

#[derive(Default, Deserialize)]
struct Args {
    name: Option<String>,
    phase: Option<String>,
    #[serde(flatten)]
    details: Details,
}

#[derive(Default, Serialize)]
pub struct Bucket {
    pub count: u64,
    // Sum of exclusive interval durations in microseconds, not the displayed time range.
    pub states: BTreeMap<String, f64>,
}

impl Bucket {
    fn add(&mut self, bar: &mut Bar) {
        if let Some(previous) = bar.bucket.take() {
            self.count += previous.count;
            for (state, us) in previous.states {
                *self.states.entry(state).or_default() += us;
            }
        } else {
            self.count += 1;
            let state = if bar.category == "driver" {
                &bar.label
            } else {
                &bar.category
            };
            *self.states.entry(state.clone()).or_default() += bar.width;
        }
    }
}

// Intervals belong to the window containing their start; their full duration counts exactly once.
pub fn compact(lane: &mut Lane, window: f64) {
    lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
    let mut output: Vec<Bar> = Vec::new();
    for mut bar in lane.bars.drain(..) {
        if let Some(last) = output
            .last_mut()
            .filter(|old| (old.start / window).floor() == (bar.start / window).floor())
        {
            let end = (last.start + last.width).max(bar.start + bar.width);
            let mut bucket = last.bucket.take().unwrap_or_else(|| {
                let mut bucket = Bucket::default();
                bucket.add(last);
                bucket
            });
            bucket.add(&mut bar);
            last.width = end - last.start;
            last.label = format!("{} intervals", bucket.count);
            last.category = "grouped".into();
            last.details = None;
            last.bucket = Some(bucket);
        } else {
            output.push(bar);
        }
    }
    lane.bars = output;
}

#[derive(Default)]
struct Tracks {
    lanes: BTreeMap<(u64, u64), Lane>,
    capture: Option<(u64, String)>,
    extent: f64,
    window: f64,
    raw_bytes: usize,
    pending: usize,
}

impl Tracks {
    fn push(&mut self, event: Event, scratch: &mut Vec<u8>) -> io::Result<()> {
        let key = (event.pid, event.tid);
        if event.ph == "M" {
            if let Some(name) = event.args.name {
                if event.name == "thread_name" {
                    self.lanes.entry(key).or_default().name = name;
                } else if let Some(id) = name
                    .strip_prefix("SQL ")
                    .filter(|_| event.name == "process_name")
                {
                    if self
                        .capture
                        .as_ref()
                        .is_some_and(|(pid, old)| *pid != event.pid || old != id)
                    {
                        return Err(io::Error::other(
                            "trace contains conflicting capture identities",
                        ));
                    }
                    self.capture = Some((event.pid, id.into()));
                }
            }
            return Ok(());
        }
        if event.ph != "X" {
            return Ok(());
        }
        let (Some(start), Some(width)) = (event.ts, event.dur) else {
            return Err(io::Error::other("trace interval lacks start or duration"));
        };
        if start < 0.0 || width < 0.0 || !(start + width).is_finite() {
            return Err(io::Error::other("invalid trace interval"));
        }
        self.extent = self.extent.max(start + width);
        let label = match event.args.phase {
            Some(phase) => format!("{} / {phase}", event.name),
            None => event.name,
        };
        let bar = Bar {
            start,
            width,
            label,
            category: event.cat.unwrap_or_default(),
            details: Some(event.args.details),
            bucket: None,
        };
        if self.window == 0.0 {
            scratch.clear();
            serde_json::to_writer(&mut *scratch, &bar)?;
            self.raw_bytes = self.raw_bytes.saturating_add(scratch.len());
        }
        self.lanes.entry(key).or_default().bars.push(bar);
        self.pending += 1;
        if self.window == 0.0 && self.raw_bytes > crate::profile::export::LIMIT {
            self.window = initial_window(self.extent);
        }
        if self.window > 0.0 && self.pending >= 32_768 {
            self.fold();
        }
        Ok(())
    }

    fn fold(&mut self) {
        loop {
            for lane in self.lanes.values_mut() {
                compact(lane, self.window);
            }
            let count: usize = self.lanes.values().map(|lane| lane.bars.len()).sum();
            if count <= 32_768 || self.window > self.extent {
                break;
            }
            self.window *= 2.0;
        }
        self.pending = 0;
    }
}

fn initial_window(extent: f64) -> f64 {
    2_f64
        .powf((extent.max(1.0) / 1024.0).log2().ceil())
        .max(1.0)
}

pub(crate) fn coarsen(chart: &mut Chart, window: &mut f64) -> bool {
    if *window > chart.extent {
        return false;
    }
    *window = if *window == 0.0 {
        initial_window(chart.extent)
    } else {
        *window * 2.0
    };
    for lane in &mut chart.lanes {
        compact(lane, *window);
    }
    true
}

#[derive(Deserialize)]
pub(crate) struct Trace {
    #[serde(rename = "traceEvents", deserialize_with = "events")]
    tracks: Tracks,
    #[serde(default)]
    pub(crate) dropped: u64,
}

impl Trace {
    pub(crate) fn chart(mut self, pid: u64, id: &str, wall_us: f64) -> io::Result<(Chart, f64)> {
        if self
            .tracks
            .capture
            .as_ref()
            .is_some_and(|(p, q)| *p != pid || q != id)
            || self
                .tracks
                .lanes
                .keys()
                .any(|(p, _)| *p != pid && *p != (pid ^ (1 << 30)))
        {
            return Err(io::Error::other(
                "trace.json and profile.json identify different captures or processes",
            ));
        }
        if self.tracks.window > 0.0 {
            self.tracks.fold();
        }
        let mut lanes = Vec::new();
        for ((_, tid), mut lane) in self.tracks.lanes {
            if lane.bars.is_empty() {
                continue;
            }
            lane.name = if lane.name.is_empty() {
                format!("Thread {tid}")
            } else {
                format!("{} ({tid})", lane.name)
            };
            lane.bars.sort_by(|a, b| a.start.total_cmp(&b.start));
            lanes.push(lane);
        }
        Ok((
            Chart {
                title: "Execution timeline",
                unit: "µs",
                extent: self.tracks.extent.max(wall_us),
                lanes,
            },
            self.tracks.window,
        ))
    }
}

fn events<'de, D: Deserializer<'de>>(de: D) -> Result<Tracks, D::Error> {
    struct Events;
    impl<'de> Visitor<'de> for Events {
        type Value = Tracks;
        fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
            out.write_str("an array of trace events")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Tracks, A::Error> {
            let mut tracks = Tracks::default();
            let mut scratch = Vec::new();
            while let Some(event) = seq.next_element::<Event>()? {
                tracks
                    .push(event, &mut scratch)
                    .map_err(serde::de::Error::custom)?;
            }
            Ok(tracks)
        }
    }
    de.deserialize_seq(Events)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ActiveOperator {
    pub operator: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) operator_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    pub(crate) state: String,
    pub threads: usize,
}

type ActiveKey = (String, Option<String>, Option<String>, String);

/// Streams `trace.json` once without retaining events and returns the active worker operators
/// overlapping each sorted timestamp in `timestamps_us`.
///
/// When a sample lands inside a brief pipeline barrier (`scheduler idle` across workers) so no
/// operator is active at the exact instant `t_us`, falls back to operators that ran during the
/// preceding sampling interval `[prev_t_us, t_us]` ranked by overlapping core time.
pub(crate) fn sample_active_operators(
    trace_path: &std::path::Path,
    target_pid: u64,
    timestamps_us: &[f64],
) -> io::Result<Vec<Vec<ActiveOperator>>> {
    if timestamps_us.is_empty() {
        return Ok(Vec::new());
    }
    let file = std::fs::File::open(trace_path)?;
    let mut de = serde_json::Deserializer::from_reader(std::io::BufReader::new(file));

    #[derive(Default)]
    struct SlotAccum {
        exact: BTreeMap<ActiveKey, usize>,
        // Window fallback `[prev_t_us, t_us]`: `(core_us, distinct_tids)`
        window: BTreeMap<ActiveKey, (f64, std::collections::BTreeSet<u64>)>,
    }

    struct TraceFile<'a> {
        target_pid: u64,
        timestamps_us: &'a [f64],
        slots: Vec<SlotAccum>,
    }

    struct EventsSeed<'a> {
        target_pid: u64,
        timestamps_us: &'a [f64],
        slots: &'a mut [SlotAccum],
    }

    impl<'de> serde::de::DeserializeSeed<'de> for EventsSeed<'_> {
        type Value = ();
        fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
            struct EventsVisitor<'a> {
                target_pid: u64,
                timestamps_us: &'a [f64],
                slots: &'a mut [SlotAccum],
            }
            impl<'de> Visitor<'de> for EventsVisitor<'_> {
                type Value = ();
                fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                    out.write_str("a sequence of trace events")
                }
                fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
                    while let Some(event) = seq.next_element::<Event>()? {
                        if event.ph != "X" || event.pid != self.target_pid {
                            continue;
                        }
                        let (Some(start), Some(width)) = (event.ts, event.dur) else {
                            continue;
                        };
                        let end = start + width;
                        if !start.is_finite() || !end.is_finite() || width < 0.0 {
                            continue;
                        }
                        let state = event.cat.unwrap_or_default();
                        if matches!(state.as_str(), "scheduler idle" | "unattributed") {
                            continue;
                        }
                        let exact_lo = self.timestamps_us.partition_point(|&t| t < start);
                        let exact_hi = self.timestamps_us.partition_point(|&t| t <= end);
                        // Window `[prev_t, t]` overlaps `[start, end]` iff `t >= start` and
                        // `prev_t <= end`. Because `timestamps_us` is sorted, `prev_t <= end`
                        // holds for all `idx <= exact_hi` (clamped to `len`).
                        let win_hi = (exact_hi + 1).min(self.timestamps_us.len());
                        if exact_lo >= win_hi {
                            continue;
                        }
                        let key = (
                            event.name,
                            event.args.details.operator_id,
                            event.args.phase,
                            state,
                        );
                        for slot in &mut self.slots[exact_lo..exact_hi] {
                            *slot.exact.entry(key.clone()).or_insert(0) += 1;
                        }
                        for (offset, slot) in self.slots[exact_lo..win_hi].iter_mut().enumerate() {
                            let idx = exact_lo + offset;
                            let win_start = if idx == 0 {
                                0.0
                            } else {
                                self.timestamps_us[idx - 1]
                            };
                            let win_end = self.timestamps_us[idx];
                            let overlap = end.min(win_end) - start.max(win_start);
                            if overlap > 0.0 {
                                let entry = slot.window.entry(key.clone()).or_default();
                                entry.0 += overlap;
                                entry.1.insert(event.tid);
                            }
                        }
                    }
                    Ok(())
                }
            }
            deserializer.deserialize_seq(EventsVisitor {
                target_pid: self.target_pid,
                timestamps_us: self.timestamps_us,
                slots: self.slots,
            })
        }
    }

    impl<'de> serde::de::DeserializeSeed<'de> for TraceFile<'_> {
        type Value = Vec<SlotAccum>;
        fn deserialize<D: Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            struct MapVisitor<'a>(TraceFile<'a>);
            impl<'de> Visitor<'de> for MapVisitor<'_> {
                type Value = Vec<SlotAccum>;
                fn expecting(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
                    out.write_str("a trace.json object")
                }
                fn visit_map<A: serde::de::MapAccess<'de>>(
                    mut self,
                    mut map: A,
                ) -> Result<Self::Value, A::Error> {
                    while let Some(key) = map.next_key::<String>()? {
                        if key == "traceEvents" {
                            map.next_value_seed(EventsSeed {
                                target_pid: self.0.target_pid,
                                timestamps_us: self.0.timestamps_us,
                                slots: &mut self.0.slots,
                            })?;
                        } else {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                    Ok(self.0.slots)
                }
            }
            deserializer.deserialize_map(MapVisitor(self))
        }
    }

    let mut slots = Vec::with_capacity(timestamps_us.len());
    slots.resize_with(timestamps_us.len(), SlotAccum::default);
    let slots = serde::de::DeserializeSeed::deserialize(
        TraceFile {
            target_pid,
            timestamps_us,
            slots,
        },
        &mut de,
    )
    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let state_rank = |s: &str| match s {
        "compute" => 0u8,
        "spill" => 1u8,
        _ => 2u8,
    };

    Ok(slots
        .into_iter()
        .map(|slot| {
            if !slot.exact.is_empty() {
                let mut ops: Vec<ActiveOperator> = slot
                    .exact
                    .into_iter()
                    .map(
                        |((operator, operator_id, phase, state), threads)| ActiveOperator {
                            operator,
                            operator_id,
                            phase,
                            state,
                            threads,
                        },
                    )
                    .collect();
                ops.sort_by(|a, b| {
                    state_rank(&a.state)
                        .cmp(&state_rank(&b.state))
                        .then_with(|| b.threads.cmp(&a.threads))
                        .then_with(|| a.operator.cmp(&b.operator))
                        .then_with(|| a.phase.cmp(&b.phase))
                });
                ops
            } else {
                let mut weighted: Vec<(f64, ActiveOperator)> = slot
                    .window
                    .into_iter()
                    .map(|((operator, operator_id, phase, state), (core_us, tids))| {
                        (
                            core_us,
                            ActiveOperator {
                                operator,
                                operator_id,
                                phase,
                                state,
                                threads: tids.len(),
                            },
                        )
                    })
                    .collect();
                weighted.sort_by(|(wa, a), (wb, b)| {
                    state_rank(&a.state)
                        .cmp(&state_rank(&b.state))
                        .then_with(|| wb.total_cmp(wa))
                        .then_with(|| b.threads.cmp(&a.threads))
                        .then_with(|| a.operator.cmp(&b.operator))
                });
                weighted.into_iter().map(|(_, op)| op).collect()
            }
        })
        .collect())
}
