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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::runtime::EventKind;
use goose_ir::runtime::FailureKind;
use goose_ir::runtime::SimConfig;
use goose_ir::runtime::SimEvent;
use goose_test_utils::dst;
use goose_test_utils::dst::FailureReport;
use goose_test_utils::dst::Scenario;
use goose_test_utils::dst::ScenarioError;
use goose_test_utils::dst::runner::Options;
use goose_test_utils::dst::runner::OptionsError;
use goose_test_utils::dst::runner::options;
use goose_test_utils::dst::runner::run;
use goose_vector::QueryDeadline;

const CHILD: &str = "GOOSE_DST_TEST_CHILD";
const RUNS: usize = 100;

fn all_scenarios(seed: u64) -> Vec<String> {
    run(&Options::new(seed, 1, Scenario::ALL.to_vec()).unwrap())
        .unwrap_or_else(|(_, failure)| panic!("{failure}"))
}

#[test]
fn the_last_seed_runs_every_scenario() {
    let lines = all_scenarios(u64::MAX);
    assert_eq!(lines.len(), Scenario::ALL.len());
    for (line, scenario) in lines.iter().zip(Scenario::ALL) {
        let prefix = format!("seed={} scenario={} ", u64::MAX, scenario.name());
        assert!(line.starts_with(&prefix), "{line}");
    }
}

#[test]
fn seed_ranges_past_the_last_seed_are_rejected() {
    let parse = |seed: &str, seeds: &str| {
        let host = GlobalContext::isolated()
            .env("GOOSE_DST_SEED", seed)
            .env("GOOSE_DST_SEEDS", seeds)
            .env("GOOSE_DST_SCENARIO", "timers")
            .build();
        options(&host).map(|options| options.seeds)
    };
    let max = u64::MAX;
    assert_eq!(parse(&max.to_string(), "1"), Ok(max..=max));
    assert_eq!(parse(&max.to_string(), "0"), Ok(max..=max));
    assert_eq!(parse(&(max - 2).to_string(), "3"), Ok(max - 2..=max));
    let error = parse(&(max - 2).to_string(), "4").unwrap_err();
    assert_eq!(
        error,
        OptionsError::SeedRangeOverflow {
            seed: max - 2,
            seeds: 4
        }
    );
    assert!(
        error.to_string().contains("passes the last seed"),
        "{error}"
    );
    assert_eq!(
        parse("x", "1").unwrap_err(),
        OptionsError::NotUnsigned {
            key: "GOOSE_DST_SEED",
            raw: "x".to_owned()
        }
    );
}

#[test]
fn runs_replace_the_callers_deadline_and_restore_it() {
    let host = QueryDeadline::after_ms(Some(5));
    let _host = host.enter();
    assert_eq!(QueryDeadline::current(), host);
    let report = dst::run_with("deadline", SimConfig::new(1), |_| {
        if QueryDeadline::current() == QueryDeadline::default() {
            Ok(0)
        } else {
            Err(ScenarioError::Invariant(format!(
                "the run inherited {:?}",
                QueryDeadline::current()
            )))
        }
    });
    assert!(report.is_ok(), "{}", report.unwrap_err());
    assert_eq!(QueryDeadline::current(), host);
    // An unwinding body also restores the caller's deadline.
    let failure = dst::run_with("deadline", SimConfig::new(1), |_| panic!("boom")).unwrap_err();
    assert!(
        failure.failure.invariant.contains("panic: boom"),
        "{failure}"
    );
    assert_eq!(QueryDeadline::current(), host);
}

#[test]
fn every_scenario_passes_and_replays_in_process() {
    let first = all_scenarios(42);
    assert_eq!(first.len(), Scenario::ALL.len());
    assert_eq!(all_scenarios(42), first);
    assert_ne!(all_scenarios(43), first);
    for _ in 0..RUNS {
        for scenario in [Scenario::Morsels, Scenario::Timers] {
            assert_eq!(dst::run(7, scenario), dst::run(7, scenario));
        }
    }
}

/// Prints the report lines for the seed in the environment when run as a child.
#[test]
fn child_report() {
    let host = GlobalContext::current();
    if host.env_var_os(CHILD).is_none() {
        return;
    }
    let seed = host
        .non_empty_env("GOOSE_DST_SEED")
        .unwrap()
        .parse()
        .unwrap();
    for line in all_scenarios(seed) {
        println!("REPORT {line}");
    }
}

#[test]
fn fresh_processes_replay_bit_identical_traces_and_results() {
    let host = GlobalContext::current();
    if host.env_var_os(CHILD).is_some() {
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let reports = |seed: u64| {
        let output = std::process::Command::new(&exe)
            .args([
                "--exact",
                "dst::child_report",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .env("GOOSE_DST_SEED", seed.to_string())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines: Vec<_> = stdout
            .lines()
            // The test harness may print its own status before a line.
            .filter_map(|line| line.split_once("REPORT ").map(|(_, report)| report))
            .map(str::to_owned)
            .collect();
        assert_eq!(lines.len(), Scenario::ALL.len(), "{stdout}");
        lines
    };
    let first = reports(42);
    assert_eq!(first, all_scenarios(42), "a child matches this process");
    for _ in 1..RUNS {
        assert_eq!(reports(42), first);
    }
}

#[test]
fn failures_report_the_replay_fields() {
    let config = SimConfig::new(9).max_events(1_000);
    let failure = dst::run_with("polling", config, |runtime| {
        runtime
            .record(SimEvent::new(EventKind::Workload, "probe", 1))
            .unwrap();
        let pool = goose_exec::pool::MorselThreadPool::simulated(runtime.clone(), 2);
        pool.scope_quanta(2, &|_| (), &|_, (), _| {
            goose_exec::pool::QuantumStep::Blocked((), goose_exec::pool::DriverBlock::scan_io(None))
        });
        Ok(0)
    })
    .unwrap_err();
    // A polled source keeps a timer, so this run exhausts the event budget.
    assert_eq!(failure.failure.kind, FailureKind::Livelock);
    let text = failure.to_string();
    for field in [
        "seed=9\n",
        "scenario=polling\n",
        "kind=livelock\n",
        "virtual_ns=",
        "event=",
        "fault=none\n",
        "invariant=event budget",
        "trace_digest=",
        "replay=none (custom scenario polling is not registered with goose-dst)",
    ] {
        assert!(text.contains(field), "{field}: {text}");
    }
    assert_eq!(failure.registered, None);
    assert_eq!(failure.replay_command(), None);
    assert!(!text.contains("GOOSE_DST_SCENARIO"), "{text}");

    let failure = dst::run_with("invariant", SimConfig::new(3), |_| {
        Err(ScenarioError::Invariant(
            "expected 1 row, found 2".to_owned(),
        ))
    })
    .unwrap_err();
    assert_eq!(failure.failure.kind, FailureKind::Invariant);
    assert_eq!(failure.error_code, None);
    let text = failure.to_string();
    assert!(text.contains("invariant=expected 1 row, found 2"), "{text}");
    assert!(!text.contains("error_code="), "{text}");

    let failure = dst::run_with("query", SimConfig::new(4), |_| {
        Err(ScenarioError::Query {
            code: ErrorCode::MemoryLimitExceeded,
            message: "SELECT 1: over budget".to_owned(),
        })
    })
    .unwrap_err();
    assert_eq!(failure.failure.kind, FailureKind::Invariant);
    assert_eq!(failure.error_code, Some(ErrorCode::MemoryLimitExceeded));
    let text = failure.to_string();
    assert!(
        text.contains(
            "invariant=query failed [MemoryLimitExceeded]: SELECT 1: over budget\n\
             error_code=memory_limit_exceeded\n"
        ),
        "{text}"
    );
}

/// Counts drops of whatever a timer action captured.
struct Captured(Arc<AtomicUsize>);

impl Drop for Captured {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn a_finished_run_leaves_no_pending_timers_or_captured_state() {
    type Body = fn(&Arc<goose_ir::runtime::SimRuntime>) -> Result<u64, ScenarioError>;
    let failing: Body = |_| Err(ScenarioError::Invariant("stopped early".to_owned()));
    let panicking: Body = |_| panic!("boom");
    let passing: Body = |_| Ok(0);
    for (name, finish) in [
        ("failing", failing),
        ("panicking", panicking),
        ("passing", passing),
    ] {
        let drops = Arc::new(AtomicUsize::new(0));
        let mut weak = None;
        let outcome = dst::run_with(name, SimConfig::new(5), |runtime| {
            weak = Some(Arc::downgrade(runtime));
            let captured = Captured(drops.clone());
            // The action holds the runtime and the simulated context: a strong cycle
            // through the runtime's timer wheel until the run clears it.
            let (held, context) = (runtime.clone(), GlobalContext::current());
            runtime.schedule_after(
                1_000,
                SimEvent::new(EventKind::Timer, "held", 0),
                move |_| drop((captured, held, context)),
            );
            assert_eq!(runtime.pending_events(), 1);
            finish(runtime)
        });
        assert_eq!(outcome.is_ok(), name == "passing", "{name}");
        assert_eq!(
            drops.load(Ordering::Relaxed),
            1,
            "{name}: the captured state was dropped"
        );
        assert!(
            weak.unwrap().upgrade().is_none(),
            "{name}: the runtime outlived its run"
        );
    }
}

/// Fails the run when dropped, as a captured invariant check might.
struct FailOnDrop(std::sync::Weak<goose_ir::runtime::SimRuntime>);

impl Drop for FailOnDrop {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.upgrade() {
            let _ = runtime.fail(
                FailureKind::Invariant,
                "a pending timer was dropped",
                Vec::new(),
            );
        }
    }
}

#[test]
fn a_failure_while_clearing_timers_belongs_to_the_report() {
    let failure = dst::run_with("teardown", SimConfig::new(6), |runtime| {
        let guard = FailOnDrop(Arc::downgrade(runtime));
        runtime.schedule_after(
            1_000,
            SimEvent::new(EventKind::Timer, "held", 0),
            move |_| drop(guard),
        );
        Ok(0)
    })
    .unwrap_err();
    assert_eq!(failure.failure.kind, FailureKind::Invariant);
    assert_eq!(failure.failure.invariant, "a pending timer was dropped");
}

#[test]
fn registered_failures_report_the_replay_command() {
    let custom = dst::run_with("sql", SimConfig::new(11), |_| {
        Err(ScenarioError::Invariant("rows differ".to_owned()))
    })
    .unwrap_err();
    // A custom body never claims a registered name's replay command.
    assert!(custom.to_string().contains("replay=none"), "{custom}");
    let registered = FailureReport {
        scenario: Scenario::Sql.name(),
        registered: Some(Scenario::Sql),
        error_code: None,
        failure: custom.failure,
    };
    let command =
        "GOOSE_DST_SEED=11 GOOSE_DST_SCENARIO=sql cargo run -p goose-test-utils --bin goose-dst";
    assert_eq!(registered.replay_command().as_deref(), Some(command));
    let text = registered.to_string();
    assert!(text.ends_with(&format!("\nreplay={command}")), "{text}");
    assert!(text.contains("scenario=sql\n"), "{text}");
}
