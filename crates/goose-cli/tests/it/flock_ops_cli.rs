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

//! Operator-facing lifecycle of local Flocks, coordinators and workers.

use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::time::Duration;

use fastant::Instant;
use serde_json::Value;

use crate::common::CliFixture;
use crate::common::ServerGuard;
use crate::common::clear_agent_env;
use crate::common::start_server;

// Still running in a debug build when the coordinator is told to stop.
const SLOW_SQL: &str = "SELECT count(*) FROM range(0, 10000000) t(x) WHERE sqrt(x) >= 0";

fn goose(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env("HOME", home)
        .env("GOOSE_FLOCK_DIR", home.join("flocks"))
        .env_remove("RUST_LOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_TOKEN")
        .current_dir(home);
    clear_agent_env(&mut cmd);
    cmd
}

fn run(home: &Path, args: &[&str]) -> Output {
    goose(home).args(args).output().unwrap()
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn get(url: &str, path: &str) -> String {
    let response = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(goose_control::http_request(
            "GET",
            &format!("{url}{path}"),
            None,
            &[],
        ))
        .unwrap();
    String::from_utf8(response.body).unwrap()
}

fn wait_until(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn flock_down_lets_a_running_query_finish_and_keeps_its_log() {
    let home = CliFixture::new();
    let up = run(
        &home.0,
        &[
            "flock",
            "up",
            "ops",
            "--threads",
            "1",
            "--memory-limit",
            "128MiB",
        ],
    );
    assert!(up.status.success(), "{}", stderr(&up));
    let log = home.0.join("flocks").join("ops.log");

    let query = goose(&home.0)
        .args([
            "--connect",
            "flock://ops",
            "--format",
            "csv",
            "--no-header",
            SLOW_SQL,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_until("the query to start", || {
        std::fs::read_to_string(&log).is_ok_and(|text| text.contains("scheduling_decision"))
    });
    let down = run(&home.0, &["flock", "down", "ops"]);
    assert!(down.status.success(), "{}", stderr(&down));
    let query = query.wait_with_output().unwrap();
    assert!(query.status.success(), "{}", stderr(&query));
    assert_eq!(String::from_utf8_lossy(&query.stdout).trim(), "10000000");

    let text = std::fs::read_to_string(&log).unwrap();
    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["event"] == "startup" && e["role"] == "flock"),
        "{text}"
    );
    assert!(
        events
            .iter()
            .any(|e| e["event"] == "shutdown" && e["reason"] == "flock_down"),
        "{text}"
    );

    let gone = run(&home.0, &["--connect", "flock://ops", "SELECT 1"]);
    assert!(!gone.status.success());
    let message = stderr(&gone);
    assert!(message.contains("goose flock up ops"), "{message}");
    assert!(message.contains(log.to_str().unwrap()), "{message}");
}

#[cfg(unix)]
#[test]
fn worker_survives_a_reload_signal_meant_for_the_coordinator() {
    let home = CliFixture::new();
    let (_server, url) = start_server(goose(&home.0), &["--threads", "1"]);
    let mut worker = ServerGuard(
        goose(&home.0)
            .args(["worker", "--join", &url, "--id", "hup", "--threads", "1"])
            .args(["--memory-limit", "128MiB"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    wait_until("the worker to register", || {
        get(&url, "/api/v1/cluster").contains("\"hup\"")
    });
    let pid = worker.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-HUP", &pid])
            .status()
            .unwrap()
            .success()
    );
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        worker.0.try_wait().unwrap().is_none(),
        "SIGHUP stopped the worker"
    );
}

#[cfg(unix)]
#[test]
fn coordinator_shutdown_delivers_the_result_of_a_running_query() {
    let home = CliFixture::new();
    let (mut server, url) = start_server(goose(&home.0), &["--threads", "1"]);
    let query = goose(&home.0)
        .args([
            "--connect",
            &url,
            "--format",
            "csv",
            "--no-header",
            SLOW_SQL,
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_until("the query to start", || {
        get(&url, "/api/v1/jobs").contains("job_id")
    });
    let pid = server.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let query = query.wait_with_output().unwrap();
    assert!(query.status.success(), "{}", stderr(&query));
    assert_eq!(String::from_utf8_lossy(&query.stdout).trim(), "10000000");
    assert!(server.0.wait().unwrap().success());
}

#[cfg(unix)]
#[test]
fn flock_drains_cleanly_on_sigterm_and_cleans_up_state() {
    let home = CliFixture::new();
    let up = run(
        &home.0,
        &[
            "flock",
            "up",
            "sigtest",
            "--workers",
            "1",
            "--threads",
            "1",
            "--memory-limit",
            "128MiB",
        ],
    );
    assert!(up.status.success(), "{}", stderr(&up));
    let state_dir = home.0.join("flocks").join("sigtest");
    let state: Value =
        serde_json::from_str(&std::fs::read_to_string(state_dir.join("state.json")).unwrap())
            .unwrap();
    let pid = state["pid"].as_u64().unwrap().to_string();

    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );

    wait_until("flock state directory cleanup on SIGTERM", || {
        !state_dir.exists()
    });

    let log = std::fs::read_to_string(home.0.join("flocks").join("sigtest.log")).unwrap();
    let events: Vec<Value> = log
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert!(
        events
            .iter()
            .any(|e| e["event"] == "shutdown" && e["reason"] == "signal"),
        "expected graceful signal shutdown log event: {log}"
    );
}
