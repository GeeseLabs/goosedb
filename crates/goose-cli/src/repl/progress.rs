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

use std::collections::VecDeque;
use std::io;
use std::io::IsTerminal;
use std::io::Write;
use std::time::Duration;

use goose_dataframe::ExecutionProgressSnapshot;

const FIRST: Duration = Duration::from_secs(2);
const WINDOW: Duration = Duration::from_secs(1);
const INTERVAL: Duration = Duration::from_millis(100);
const CLEAR: &str = "\r\x1b[2K";

#[derive(Clone, Copy, Default)]
struct Sample {
    elapsed: Duration,
    rows: u64,
    bytes: u64,
}

// Two half-second samples share one four-dot-high Braille cell.
pub const CPU_STEP: Duration = Duration::from_millis(500);
const CPU_COLUMNS: usize = 16;

#[derive(Default)]
pub struct CpuWindow {
    last: Option<(Duration, Option<(u64, u64)>)>,
    // CPU readings at exact half-second boundaries. Two form one interval.
    edges: VecDeque<Option<(u64, u64)>>,
}

impl CpuWindow {
    pub fn observe(&mut self, elapsed: Duration, cpu: Option<(u64, u64)>) {
        let previous = self.last.replace((elapsed, cpu));
        let Some((then, prior)) = previous else {
            return;
        };
        let tick = |t: Duration| t.as_millis() / CPU_STEP.as_millis();
        let end = tick(elapsed);
        let first = (tick(then) + 1).max(end.saturating_sub(CPU_COLUMNS as u128));
        for edge in first..=end {
            let point = prior.zip(cpu).and_then(|((old, capacity), (new, cores))| {
                if new < old || capacity != cores || cores == 0 || elapsed - then > WINDOW {
                    return None;
                }
                let offset = edge * CPU_STEP.as_nanos() - then.as_nanos();
                let delta = (new - old) as u128 * offset / (elapsed - then).as_nanos();
                Some((old + delta as u64, capacity))
            });
            if self.edges.len() == CPU_COLUMNS + 1 {
                self.edges.pop_front();
            }
            self.edges.push_back(point);
        }
    }

    fn interval(&self, index: usize) -> Option<(f64, u64)> {
        let (start, cores) = self.edges.get(index).copied().flatten()?;
        let (end, next_cores) = self.edges.get(index + 1).copied().flatten()?;
        (cores > 0 && cores == next_cores && end >= start)
            .then(|| ((end - start) as f64 / CPU_STEP.as_nanos() as f64, cores))
    }

    pub fn dots(&self) -> String {
        const LEFT: [u32; 5] = [0, 0x40, 0x44, 0x46, 0x47];
        const RIGHT: [u32; 5] = [0, 0x80, 0xa0, 0xb0, 0xb8];
        let padding = (CPU_COLUMNS + 1).saturating_sub(self.edges.len());
        let level = |col: usize| {
            col.checked_sub(padding)
                .and_then(|i| self.interval(i))
                .map_or(0, |(used, cores)| {
                    (4.0 * used / cores as f64).ceil().clamp(0., 4.) as usize
                })
        };
        (0..CPU_COLUMNS)
            .step_by(2)
            .map(|i| {
                let dots = LEFT[level(i)] | RIGHT[level(i + 1)];
                if dots == 0 {
                    ' '
                } else {
                    char::from_u32(0x2800 + dots).expect("Braille")
                }
            })
            .collect()
    }

    pub fn reading(&self) -> Option<String> {
        let latest = self.latest_utilization();
        let reading = match (latest, self.last) {
            (Some((used, cores)), Some((_, Some(_)))) => format!("{used:.1}/{cores}"),
            _ if self.edges.iter().any(Option::is_some) => "—".to_owned(),
            _ => return None,
        };
        Some(reading)
    }

    pub(crate) fn latest_utilization(&self) -> Option<(f64, u64)> {
        self.edges
            .len()
            .checked_sub(2)
            .and_then(|i| self.interval(i))
    }
}

#[derive(Default)]
pub struct DisplayState {
    samples: VecDeque<Sample>,
    cpu: CpuWindow,
    pub requested_workers: u64,
}

impl DisplayState {
    pub fn line(
        &mut self,
        elapsed: Duration,
        p: &ExecutionProgressSnapshot,
        finished: bool,
        styled: bool,
        width: usize,
    ) -> Option<String> {
        if !finished
            && self
                .samples
                .back()
                .is_some_and(|s| elapsed.saturating_sub(s.elapsed) < INTERVAL)
        {
            return None;
        }
        let now = Sample {
            elapsed,
            rows: p.rows_scanned,
            bytes: p.bytes_scanned,
        };
        self.cpu.observe(elapsed, p.cpu);
        if self.samples.is_empty() {
            self.samples.push_back(Sample::default());
        }
        let cutoff = elapsed.saturating_sub(WINDOW);
        while self.samples.get(1).is_some_and(|s| s.elapsed <= cutoff) {
            self.samples.pop_front();
        }
        self.samples.push_back(now);
        let first = self.samples[0];
        let second = self.samples[1];
        // Interpolate only the interval straddling the edge of the one-second window.
        let fraction = cutoff.saturating_sub(first.elapsed).as_secs_f64()
            / second
                .elapsed
                .saturating_sub(first.elapsed)
                .as_secs_f64()
                .max(f64::EPSILON);
        let rate = |count: fn(Sample) -> u64| {
            if finished {
                count(now) as f64 / elapsed.as_secs_f64()
            } else {
                (count(now).saturating_sub(count(first)) as f64
                    - count(second).saturating_sub(count(first)) as f64 * fraction)
                    .max(0.0)
                    / (elapsed - cutoff).as_secs_f64()
            }
        };
        let bytes_per_second = rate(|s| s.bytes);
        if elapsed <= FIRST {
            return None;
        }
        let time = format_elapsed_clock(elapsed, false);
        if !finished && p.phase == "queued" {
            let label = if self.requested_workers == 0 {
                "queued"
            } else {
                "waiting for worker slots"
            };
            return Some(format!("{time}  {label}").chars().take(width).collect());
        }
        let finishing = p
            .planned_scan_bytes
            .is_some_and(|n| n > 0 && p.completed_scan_bytes >= n);
        let position = if finished {
            if p.completed_scan_bytes > 0 && p.completed_scan_bytes != p.bytes_scanned {
                format!(
                    "✓ {time}  io {} (decoded {})",
                    crate::output::bytes(p.completed_scan_bytes),
                    crate::output::bytes(p.bytes_scanned)
                )
            } else {
                format!(
                    "✓ {time}  scanned {}",
                    crate::output::bytes(p.bytes_scanned)
                )
            }
        } else if finishing {
            format!("{time}  finishing")
        } else if let Some(percent) = scan_percent(p) {
            format!("{time}  scan {percent:>3}%")
        } else {
            format!("{time}  read {}", crate::output::bytes(p.bytes_scanned))
        };
        // Execution discovers stages as it goes. Only the terminal snapshot has the final count.
        let stage = if finished {
            format!("stage {}/{}", p.current_stage, p.total_stages)
        } else {
            format!("stage {}", p.current_stage)
        };
        let speed = if finishing && !finished {
            "—".to_owned()
        } else {
            let speed = decimal_rate(bytes_per_second / 1e6);
            if finished {
                format!("avg {speed:>4} MB/s")
            } else {
                format!("{speed:>4} MB/s")
            }
        };
        let rows = (!finishing && !finished).then(|| {
            let rows = compact_rate(rate(|s| s.rows));
            format!("{rows:>5} rows/s")
        });
        let cpu = if finished {
            p.cpu.filter(|&(_, cores)| cores > 0).map(|(ns, cores)| {
                format!(
                    "cpu avg {:.1}/{cores}",
                    ns as f64 / elapsed.as_nanos() as f64
                )
            })
        } else {
            self.cpu.reading().map(|reading| format!("cpu {reading}"))
        };
        let dots = (styled && !finished && cpu.is_some()).then(|| self.cpu.dots());
        Some(
            LineFields {
                position: &position,
                stage: &stage,
                cpu: cpu.as_deref(),
                dots: dots.as_deref(),
                speed: &speed,
                rows: rows.as_deref(),
            }
            .render(width, styled, finished),
        )
    }
}

fn scan_percent(p: &ExecutionProgressSnapshot) -> Option<u64> {
    let total = p.planned_scan_bytes.filter(|&n| n > 0)?;
    Some(((u128::from(p.completed_scan_bytes) * 100 / u128::from(total)).min(99)) as u64)
}

pub(crate) fn format_elapsed_clock(elapsed: Duration, zero_pad_minutes: bool) -> String {
    let secs = elapsed.as_secs();
    if secs >= 3600 {
        format!("{}:{:02}:{:02}", secs / 3600, (secs / 60) % 60, secs % 60)
    } else if zero_pad_minutes {
        format!("{:02}:{:02}", secs / 60, secs % 60)
    } else {
        format!("{:2}:{:02}", secs / 60, secs % 60)
    }
}

fn decimal_rate(n: f64) -> String {
    let precision = if n >= 100.0 {
        0
    } else if n >= 10.0 {
        1
    } else {
        2
    };
    format!("{n:.precision$}")
}

pub(crate) fn compact_rate(mut n: f64) -> String {
    for unit in ["", "k", "M", "G", "T"] {
        if n < 1000.0 || unit == "T" {
            return format!("{}{unit}", decimal_rate(n));
        }
        n /= 1000.0;
    }
    unreachable!()
}

pub struct LineFields<'a> {
    pub position: &'a str,
    pub stage: &'a str,
    pub cpu: Option<&'a str>,
    pub dots: Option<&'a str>,
    pub speed: &'a str,
    pub rows: Option<&'a str>,
}

impl LineFields<'_> {
    pub fn render(self, width: usize, styled: bool, finished: bool) -> String {
        let Self {
            position,
            stage,
            cpu,
            dots,
            speed,
            rows,
        } = self;
        // Build and measure plain text first. ANSI escapes take no terminal columns.
        let cpu_dots = cpu
            .zip(dots)
            .map(|(cpu, dots)| format!("cpu {dots} {}", &cpu[4..]));
        let mut parts = if finished {
            [Some(position), Some(speed), cpu, Some(stage), None]
        } else {
            [
                Some(position),
                Some(stage),
                cpu_dots.as_deref().or(cpu),
                Some(speed),
                rows,
            ]
        };
        let visible_width = |parts: &[Option<&str>]| {
            let fields = parts.iter().flatten();
            fields.clone().map(|s| s.chars().count()).sum::<usize>()
                + 2 * fields.count().saturating_sub(1)
        };
        let order = if finished { [4, 3, 2, 1] } else { [4, 1, 2, 3] };
        for i in order {
            if visible_width(&parts) <= width {
                break;
            }
            parts[i] = if i == 2 && !finished { cpu } else { None };
        }
        if visible_width(&parts) > width {
            parts[2] = None;
        }
        let plain = parts.into_iter().flatten().collect::<Vec<_>>().join("  ");
        let visible: String = plain.chars().take(width).collect();
        if !styled {
            return visible;
        }
        if finished {
            return format!("\x1b[32m{visible}\x1b[0m");
        }
        let mut painted = visible.replace("finishing", "\x1b[33mfinishing\x1b[0m");
        for label in ["scan", "read", "stage", "cpu", "—"] {
            painted = painted.replace(label, &format!("\x1b[2m{label}\x1b[0m"));
        }
        if let Some(dots) = dots.filter(|s| !s.trim().is_empty()) {
            painted = painted.replace(dots, &format!("\x1b[36m{dots}\x1b[0m"));
        }
        painted
    }
}

pub(crate) struct ProgressLine {
    enabled: bool,
    styled: bool,
    started_ns: u64,
    visible: bool,
    display: DisplayState,
}

impl ProgressLine {
    pub(crate) fn new(color: bool) -> Self {
        let global = goose_ir::GlobalContext::current();
        Self {
            enabled: io::stderr().is_terminal(),
            styled: color
                && crate::repl::color_enabled()
                && global.env_var("TERM").as_deref() != Some("dumb"),
            started_ns: global.monotonic_ns(),
            visible: false,
            display: DisplayState::default(),
        }
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled
    }

    pub(crate) fn update(&mut self, progress: &ExecutionProgressSnapshot) {
        self.draw(progress, false);
    }

    pub(crate) fn update_remote(&mut self, progress: &ExecutionProgressSnapshot, workers: u64) {
        self.display.requested_workers = workers;
        self.update(progress);
    }

    pub(crate) fn finish(&mut self, progress: &ExecutionProgressSnapshot) {
        self.draw(progress, true);
    }

    fn draw(&mut self, progress: &ExecutionProgressSnapshot, finished: bool) {
        if !self.enabled {
            return;
        }
        let elapsed = Duration::from_nanos(
            goose_ir::GlobalContext::current()
                .monotonic_ns()
                .saturating_sub(self.started_ns),
        );
        let width = crate::output::tty_columns(true, true, 80).saturating_sub(1);
        let Some(line) = self
            .display
            .line(elapsed, progress, finished, self.styled, width)
        else {
            return;
        };
        let mut stderr = io::stderr().lock();
        let _ = write!(stderr, "{CLEAR}{line}");
        if finished {
            let _ = writeln!(stderr);
        }
        let _ = stderr.flush();
        self.visible = !finished;
    }
}

impl Drop for ProgressLine {
    fn drop(&mut self) {
        if self.visible {
            let mut stderr = io::stderr().lock();
            let _ = stderr.write_all(CLEAR.as_bytes());
            let _ = stderr.flush();
        }
    }
}
