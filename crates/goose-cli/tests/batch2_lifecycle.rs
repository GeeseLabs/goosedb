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

#[path = "it/common.rs"]
mod common;

use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::process::Command;
use std::time::Duration;

use common::CliFixture;
use common::start_server;

fn goose(home: &CliFixture) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env("HOME", &home.0)
        .env("GOOSE_FLOCK_DIR", home.0.join("flocks"))
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN");
    common::clear_agent_env(&mut cmd);
    cmd
}

#[cfg(unix)]
fn terminate(server: &common::ServerGuard) {
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(server.0.id().to_string())
            .status()
            .unwrap()
            .success()
    );
}

#[cfg(unix)]
#[tokio::test]
async fn sigterm_releases_unattached_arrow() {
    let home = CliFixture::new();
    let (mut server, url) = start_server(goose(&home), &["--drain-timeout-secs", "1"]);
    let response = goose_control::http_post_json(
        &format!("{url}/api/v1/jobs"),
        &serde_json::json!({"sql":"SELECT 1","result_mode":"stream_arrow","wait_ms":100}),
    )
    .await
    .unwrap();
    let job: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(job["state"], "RUNNING", "{job}");
    terminate(&server);
    let start = fastant::Instant::now();
    while server.0.try_wait().unwrap().is_none() {
        assert!(start.elapsed() < Duration::from_secs(5), "drain hung");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(server.0.wait().unwrap().success());
}

fn upload(args: &[&str], interrupt: impl FnOnce(&common::ServerGuard)) {
    let home = CliFixture::new();
    let mut cmd = goose(&home);
    cmd.env("GOOSE_SCRATCH_DIR", &home.0);
    let (server, url) = start_server(cmd, args);
    let mut socket = TcpStream::connect(url.strip_prefix("http://").unwrap()).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(6)))
        .unwrap();
    socket.write_all(b"POST /api/v1/uploads?format=csv HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nExpect: 100-continue\r\n\r\n").unwrap();
    let mut ack = [0; 25];
    socket.read_exact(&mut ack).unwrap();
    assert_eq!(&ack, b"HTTP/1.1 100 Continue\r\n\r\n");
    socket.write_all(b"3\r\nid\n\r\n").unwrap();
    interrupt(&server);
    socket.write_all(b"2\r\n1\n\r\n0\r\n\r\n").unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 201"), "{response}");
}

#[test]
fn idle_exit_waits_for_upload() {
    upload(&["--idle-exit", "1", "--drain-timeout-secs", "1"], |_| {
        std::thread::sleep(Duration::from_millis(2500))
    });
}

#[cfg(unix)]
#[test]
fn sigterm_drains_upload() {
    upload(&["--drain-timeout-secs", "5"], |server| {
        terminate(server);
        std::thread::sleep(Duration::from_millis(1500));
    });
}

#[test]
fn concurrent_flock_up_has_one_owner() {
    let home = CliFixture::new();
    let start = || {
        goose(&home)
            .args([
                "flock",
                "up",
                "pair",
                "--threads",
                "1",
                "--memory-limit",
                "128MiB",
                "--format",
                "json",
            ])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let children = [start(), start()];
    let results = children.map(|child| child.wait_with_output().unwrap());
    let state = std::fs::read(home.0.join("flocks/pair/state.json"));
    common::pipe(goose(&home), &["flock", "down", "pair"], "");
    let winners: Vec<_> = results.iter().filter(|r| r.status.success()).collect();
    assert_eq!(winners.len(), 1, "{results:?}");
    let live: serde_json::Value = serde_json::from_slice(&state.unwrap()).unwrap();
    let winner: serde_json::Value = serde_json::from_slice(&winners[0].stdout).unwrap();
    assert_eq!(live["pid"], winner["pid"]);
}
