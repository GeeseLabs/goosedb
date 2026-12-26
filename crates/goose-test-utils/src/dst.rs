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

//! Single-seed deterministic simulation runs.
//!
//! Each scenario runs on the calling thread inside an isolated [`GlobalContext`] with a
//! [`SimRuntime`]: virtual time, seeded scheduling, seeded hashing, and seeded faults.
//! A run returns a [`Report`] whose trace digest covers every scheduling decision and
//! whose result digest covers the typed results. A failed invariant, deadlock, or
//! livelock returns a [`FailureReport`] with the seed and scenario; a registered
//! [`Scenario`] also reports the `goose-dst` command that replays it. Each run starts
//! with no [`QueryDeadline`], so a caller's host-clock deadline never meets virtual time.
//! When a run ends, by success, failure, or panic, its pending timers are cleared, so
//! nothing a timer action captured outlives the run.

pub mod runner;
mod scenarios;

use std::any::Any;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::runtime::FailureKind;
use goose_ir::runtime::SimConfig;
use goose_ir::runtime::SimFailure;
use goose_ir::runtime::SimRuntime;
use goose_vector::QueryDeadline;
pub use scenarios::Scenario;

/// Wall-clock start of every simulated run, so timestamps never depend on the host.
const START_UNIX_MICROS: i64 = 1_767_225_600_000_000;
/// Logical parallelism reported by the simulated host.
const PARALLELISM: usize = 16;

/// The outcome of a successful run. Equal seeds give equal reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Report {
    pub seed: u64,
    pub scenario: &'static str,
    pub virtual_ns: u64,
    pub events: u64,
    pub faults: u64,
    pub trace_digest: u64,
    pub result_digest: u64,
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "seed={} scenario={} virtual_ns={} events={} faults={} trace_digest={:016x} result_digest={:016x}",
            self.seed,
            self.scenario,
            self.virtual_ns,
            self.events,
            self.faults,
            self.trace_digest,
            self.result_digest
        )
    }
}

/// Why a scenario body stopped before returning its result digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScenarioError {
    /// A checked property did not hold.
    Invariant(String),
    /// A query failed with an engine error; `message` names the SQL.
    Query { code: ErrorCode, message: String },
    /// The simulation runtime stopped the run, for example on a deadlock.
    Simulation(Box<SimFailure>),
}

impl fmt::Display for ScenarioError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invariant(invariant) => f.write_str(invariant),
            Self::Query { code, message } => write!(f, "query failed [{code:?}]: {message}"),
            Self::Simulation(failure) => write!(f, "simulation stopped: {failure}"),
        }
    }
}

impl std::error::Error for ScenarioError {}

/// A structured failure with everything needed to replay it.
///
/// Only a registered [`Scenario`] can be replayed by `goose-dst`, so only its report
/// prints a `replay=` command. A custom [`run_with`] body prints `replay=none` with the
/// reason instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureReport {
    pub scenario: &'static str,
    /// The registered scenario that failed, or `None` for a custom [`run_with`] body.
    pub registered: Option<Scenario>,
    /// The engine error code when the body stopped on a failed query.
    pub error_code: Option<ErrorCode>,
    pub failure: SimFailure,
}

impl FailureReport {
    /// The `goose-dst` command that replays this failure, if its scenario is registered.
    pub fn replay_command(&self) -> Option<String> {
        self.registered.map(|scenario| {
            format!(
                "GOOSE_DST_SEED={} GOOSE_DST_SCENARIO={} cargo run -p goose-test-utils --bin goose-dst",
                self.failure.seed,
                scenario.name()
            )
        })
    }
}

impl fmt::Display for FailureReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let failure = &self.failure;
        writeln!(f, "seed={}", failure.seed)?;
        writeln!(f, "scenario={}", self.scenario)?;
        writeln!(f, "kind={}", failure.kind.name())?;
        writeln!(f, "virtual_ns={}", failure.virtual_ns)?;
        match failure.event {
            Some(event) => writeln!(f, "event={event}")?,
            None => writeln!(f, "event=none")?,
        }
        writeln!(f, "fault={}", failure.fault.unwrap_or("none"))?;
        writeln!(f, "invariant={}", failure.invariant)?;
        if let Some(code) = self.error_code {
            writeln!(f, "error_code={code}")?;
        }
        writeln!(f, "trace_digest={:016x}", failure.trace_digest)?;
        for line in &failure.diagnostics {
            writeln!(f, "diagnostic={line}")?;
        }
        match self.replay_command() {
            Some(command) => write!(f, "replay={command}"),
            None => write!(
                f,
                "replay=none (custom scenario {} is not registered with goose-dst)",
                self.scenario
            ),
        }
    }
}

/// Checks a scenario invariant inside a simulated run.
pub(crate) fn ensure(
    condition: bool,
    invariant: impl FnOnce() -> String,
) -> Result<(), ScenarioError> {
    if condition {
        Ok(())
    } else {
        Err(ScenarioError::Invariant(invariant()))
    }
}

/// Folds 64-bit words into a stable digest.
pub(crate) fn fold(digest: u64, word: u64) -> u64 {
    goose_ir::runtime::SplitMix64::mix(digest ^ word)
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

/// Runs a custom `body` on the calling thread under a fresh simulation runtime.
/// `body` returns the result digest or why it stopped. The failure report of a
/// custom body has no replay command, because `goose-dst` cannot rerun it.
pub fn run_with(
    scenario: &'static str,
    config: SimConfig,
    body: impl FnOnce(&Arc<SimRuntime>) -> Result<u64, ScenarioError>,
) -> Result<Report, Box<FailureReport>> {
    simulate(scenario, None, config, body)
}

/// Runs one scenario for `seed`.
pub fn run(seed: u64, scenario: Scenario) -> Result<Report, Box<FailureReport>> {
    simulate(
        scenario.name(),
        Some(scenario),
        scenario.config(seed),
        |runtime| scenario.execute(runtime),
    )
}

/// Clears the runtime's pending timers when a run ends, including by unwinding, so a
/// timer action that captured the runtime, a context, or a reservation never outlives
/// the run in a reference cycle.
struct ClearPendingTimers<'a>(&'a SimRuntime);

impl Drop for ClearPendingTimers<'_> {
    fn drop(&mut self) {
        self.0.clear_pending_timers();
    }
}

fn simulate(
    scenario: &'static str,
    registered: Option<Scenario>,
    config: SimConfig,
    body: impl FnOnce(&Arc<SimRuntime>) -> Result<u64, ScenarioError>,
) -> Result<Report, Box<FailureReport>> {
    let seed = config.seed;
    let runtime = SimRuntime::new(config);
    let context = GlobalContext::isolated()
        .unix_micros(START_UNIX_MICROS)
        .parallelism(PARALLELISM)
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    // A caller's deadline counts host milliseconds; never compare it with virtual time.
    // The guard restores the caller's deadline before the host context returns.
    let _deadline = QueryDeadline::default().replace();
    // Declared last, so on an unwinding body the timers are cleared first, inside the
    // simulated context.
    let _clear = ClearPendingTimers(&runtime);
    // A finished body clears its timers before the report is read, inside the panic
    // boundary, so whatever their drops record or fail belongs to this run's report.
    let outcome = catch_unwind(AssertUnwindSafe(|| {
        let outcome = body(&runtime);
        runtime.clear_pending_timers();
        outcome
    }));
    let mut error_code = None;
    let failure = match outcome {
        Ok(Ok(result_digest)) => match runtime.failure() {
            None => {
                return Ok(Report {
                    seed,
                    scenario,
                    virtual_ns: runtime.now_ns(),
                    events: runtime.events_recorded(),
                    faults: runtime.faults_fired(),
                    trace_digest: runtime.trace_digest(),
                    result_digest,
                });
            }
            // A failure that the body recovered from still fails the run.
            Some(failure) => failure,
        },
        // A deadlock or livelock inside a query surfaces as a query error; report the cause.
        Ok(Err(error)) => {
            if let ScenarioError::Query { code, .. } = &error {
                error_code = Some(*code);
            }
            runtime.failure().unwrap_or_else(|| match error {
                ScenarioError::Simulation(failure) => *failure,
                error => runtime.fail(FailureKind::Invariant, error.to_string(), Vec::new()),
            })
        }
        Err(payload) => match payload.downcast::<SimFailure>() {
            Ok(failure) => *failure,
            Err(payload) => runtime.failure().unwrap_or_else(|| {
                runtime.fail(
                    FailureKind::Invariant,
                    format!("panic: {}", panic_message(payload.as_ref())),
                    Vec::new(),
                )
            }),
        },
    };
    Err(Box::new(FailureReport {
        scenario,
        registered,
        error_code,
        failure,
    }))
}
