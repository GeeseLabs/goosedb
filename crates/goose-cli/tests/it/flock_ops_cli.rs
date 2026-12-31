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

//! Operator-facing lifecycle of coordinators and workers.

use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::time::Duration;

use fastant::Instant;

use crate::common::CliFixture;
use crate::common::ServerGuard;
use crate::common::clear_agent_env;
use crate::common::start_server;

// Still running in a debug build when the coordinator is told to stop.
const SLOW_SQL: &str = "SELECT count(*) FROM range(0, 10000000) t(x) WHERE sqrt(x) >= 0";

fn goose(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env("HOME", home)
        .env_remove("RUST_LOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_TOKEN")
        .current_dir(home);
    clear_agent_env(&mut cmd);
    cmd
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
            "-c",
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
