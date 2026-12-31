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

use std::io::BufRead;
use std::io::BufReader;
use std::process::Command;
use std::process::Stdio;
use std::sync::mpsc;
use std::time::Duration;

use fastant::Instant;
use serde_json::Value;

use crate::common::CliFixture;
use crate::common::ServerGuard;

struct LineStream {
    rx: mpsc::Receiver<String>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl LineStream {
    fn spawn<R: std::io::Read + Send + 'static>(reader: R) -> Self {
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let mut reader = BufReader::new(reader);
            let mut line = String::new();
            while let Ok(n) = reader.read_line(&mut line) {
                if n == 0 {
                    break;
                }
                if tx.send(std::mem::take(&mut line)).is_err() {
                    break;
                }
            }
        });
        Self {
            rx,
            handle: Some(handle),
        }
    }

    fn next_line(&self, deadline: Instant) -> Option<String> {
        let remaining = deadline.checked_duration_since(Instant::now())?;
        self.rx.recv_timeout(remaining).ok()
    }

    fn drain_in_background(
        mut self,
        mut collected: Vec<String>,
    ) -> std::thread::JoinHandle<Vec<String>> {
        let reader_handle = self.handle.take();
        let rx = self.rx;
        std::thread::spawn(move || {
            while let Ok(line) = rx.recv() {
                collected.push(line);
            }
            if let Some(handle) = reader_handle {
                let _ = handle.join();
            }
            collected
        })
    }
}

/// Returns the lines up to the first one that contains `needle`, failing after a real timeout.
fn wait_for_line(stream: &LineStream, needle: &str, timeout: Duration) -> Vec<String> {
    let deadline = Instant::now() + timeout;
    let mut lines = Vec::new();
    while let Some(line) = stream.next_line(deadline) {
        let found = line.contains(needle);
        lines.push(line);
        if found {
            return lines;
        }
    }
    panic!("timed out waiting for '{needle}' in process output: {lines:?}");
}

#[test]
fn cli_version_includes_git_sha() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let out = Command::new(bin)
        .arg("--version")
        .output()
        .expect("run goose --version");
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains(goose_control::BUILD_VERSION),
        "expected '{}' in stdout: {stdout}",
        goose_control::BUILD_VERSION
    );
}

#[test]
fn cli_worker_ops_end_to_end_and_structured_json_logs() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();
    let token = "ops-secret-token-xyz987";
    let cluster_token = "ops-cluster-secret-abc321";

    // Write cluster token file shared between coordinator and worker (separate from client token).
    let cluster_token_path = fixture.0.join("cluster.tok");
    std::fs::write(&cluster_token_path, format!("{cluster_token}\n")).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&cluster_token_path, std::fs::Permissions::from_mode(0o600))
            .unwrap();
    }

    // Start coordinator with JSON logs at info level, client bearer auth, and separate cluster
    // auth.
    let mut server_cmd = Command::new(bin);
    server_cmd
        .env("HOME", &fixture.0)
        .env_remove("RUST_LOG")
        .env_remove("GOOSE_LOG_LEVEL")
        .env_remove("GOOSE_LOG_FORMAT")
        .args([
            "serve",
            "--http",
            "127.0.0.1:0",
            "--token",
            token,
            "--cluster-token-file",
            cluster_token_path.to_str().unwrap(),
            "--log-level",
            "info",
            "--log-format",
            "json",
            "--drain-timeout-secs",
            "5",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut server_guard = ServerGuard(server_cmd.spawn().expect("spawn goose serve"));
    let server = &mut server_guard.0;
    let mut server_stdout = server.stdout.take().expect("server stdout");
    let server_stdout_handle = std::thread::spawn(move || {
        let mut out = String::new();
        let _ = std::io::Read::read_to_string(&mut server_stdout, &mut out);
        out
    });
    let server_stderr = LineStream::spawn(server.stderr.take().expect("server stderr"));

    let mut coord_url = String::new();
    let mut server_log_lines = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while let Some(line) = server_stderr.next_line(deadline) {
        let event: Value = serde_json::from_str(&line).expect("every log line is JSON");
        if event["event"] == "startup" {
            coord_url = format!("http://{}", event["listen_addr"].as_str().unwrap());
        }
        server_log_lines.push(line);
        if !coord_url.is_empty() {
            break;
        }
    }
    assert!(
        !coord_url.is_empty(),
        "failed to find coordinator URL before timeout: {server_log_lines:?}"
    );

    // Drain remaining server stderr asynchronously so the pipe never blocks.
    let server_stderr_handle = server_stderr.drain_in_background(server_log_lines);

    // Start worker with JSON logs via env vars.
    let mut worker_cmd = Command::new(bin);
    worker_cmd
        .env("HOME", &fixture.0)
        .env_remove("RUST_LOG")
        .env("GOOSE_LOG_LEVEL", "info")
        .env("GOOSE_LOG_FORMAT", "json")
        .args([
            "worker",
            "--join",
            &coord_url,
            "--cluster-token-file",
            cluster_token_path.to_str().unwrap(),
            "--id",
            "ops-worker-1",
            "--threads",
            "1",
            "--drain-timeout-secs",
            "5",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut worker_guard = ServerGuard(worker_cmd.spawn().expect("spawn goose worker"));
    let worker = &mut worker_guard.0;
    let mut worker_stdout = worker.stdout.take().expect("worker stdout");
    let worker_stdout_handle = std::thread::spawn(move || {
        let mut out = String::new();
        let _ = std::io::Read::read_to_string(&mut worker_stdout, &mut out);
        out
    });
    let worker_stderr = LineStream::spawn(worker.stderr.take().expect("worker stderr"));
    let started = wait_for_line(
        &worker_stderr,
        "Goose worker started: worker_id=ops-worker-1",
        Duration::from_secs(15),
    );
    let worker_stderr_handle = worker_stderr.drain_in_background(started);

    // 0. `goose flock status --format json` & `--format table`
    let status_json = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "status",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "--format",
            "json",
        ])
        .output()
        .expect("run goose flock status --format json");
    assert!(
        status_json.status.success(),
        "status json failed: {}",
        String::from_utf8_lossy(&status_json.stderr)
    );
    let parsed_status: Value =
        serde_json::from_slice(&status_json.stdout).expect("valid flock status JSON");
    assert_eq!(
        parsed_status["engine_version"],
        goose_control::ENGINE_VERSION
    );
    assert_eq!(parsed_status["metrics"]["healthy_workers"], 1);
    assert_eq!(parsed_status["metrics"]["draining_workers"], 0);

    let status_table = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "status",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "--format",
            "table",
        ])
        .output()
        .expect("run goose flock status --format table");
    assert!(status_table.status.success());
    let status_out = String::from_utf8_lossy(&status_table.stdout);
    assert!(status_out.contains("Coordinator   :"), "{status_out}");
    assert!(status_out.contains("1 healthy"), "{status_out}");

    // 1. `goose flock workers --format json`
    let list_json = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "workers",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "--format",
            "json",
        ])
        .output()
        .expect("run goose flock workers --format json");
    assert!(
        list_json.status.success(),
        "list json failed: {}",
        String::from_utf8_lossy(&list_json.stderr)
    );
    let parsed_list: Value =
        serde_json::from_slice(&list_json.stdout).expect("valid flock workers JSON");
    assert_eq!(parsed_list["engine_version"], goose_control::ENGINE_VERSION);
    assert_eq!(parsed_list["git_sha"], goose_control::GIT_SHA);
    assert_eq!(
        parsed_list["protocol_version"],
        goose_control::WORKER_PROTOCOL_VERSION
    );
    let workers = parsed_list["workers"].as_array().unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0]["worker_id"], "ops-worker-1");
    assert_eq!(workers[0]["state"], "Healthy");
    assert_eq!(workers[0]["active_tasks"], 0);
    assert_eq!(workers[0]["engine_version"], goose_control::ENGINE_VERSION);
    assert_eq!(workers[0]["git_sha"], goose_control::GIT_SHA);
    assert!(workers[0]["heartbeat_age_ms"].is_u64());

    // 2. `goose flock workers --format table`
    let list_table = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "workers",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "--format",
            "table",
        ])
        .output()
        .expect("run goose flock workers --format table");
    assert!(list_table.status.success());
    let table_out = String::from_utf8_lossy(&list_table.stdout);
    assert!(table_out.contains("WORKER_ID"), "{table_out}");
    assert!(table_out.contains("HEARTBEAT_AGE"), "{table_out}");
    assert!(table_out.contains("ops-worker-1"), "{table_out}");
    assert!(table_out.contains(goose_control::GIT_SHA), "{table_out}");

    // 3. `goose flock drain ops-worker-1 --wait --timeout 10s --format json`
    let drain = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "drain",
            "ops-worker-1",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "--wait",
            "--timeout",
            "10s",
            "--format",
            "json",
        ])
        .output()
        .expect("run goose flock drain");
    assert!(
        drain.status.success(),
        "drain failed: {}",
        String::from_utf8_lossy(&drain.stderr)
    );
    let drain_val: Value = serde_json::from_slice(&drain.stdout).unwrap();
    assert_eq!(drain_val["state"], "Draining");
    assert_eq!(drain_val["releasable"], true);

    // 4. `goose flock undrain ops-worker-1 --format json` + idempotent repeat
    for _ in 0..2 {
        let undrain = crate::common::goose_bin()
            .env("HOME", &fixture.0)
            .args([
                "flock",
                "undrain",
                "ops-worker-1",
                "--no-config",
                "--connect",
                &coord_url,
                "--token",
                token,
                "--format",
                "json",
            ])
            .output()
            .expect("run goose flock undrain");
        assert!(
            undrain.status.success(),
            "undrain failed: {}",
            String::from_utf8_lossy(&undrain.stderr)
        );
        let undrain_val: Value = serde_json::from_slice(&undrain.stdout).unwrap();
        assert_eq!(undrain_val["state"], "Healthy");
    }

    // 5. Negative error paths: unknown worker (404), invalid ID, missing --connect, wrong token
    //    (401).
    let missing_drain = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "drain",
            "no-such-worker",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
        ])
        .output()
        .unwrap();
    assert!(!missing_drain.status.success());

    let missing_undrain = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "undrain",
            "no-such-worker",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
        ])
        .output()
        .unwrap();
    assert!(!missing_undrain.status.success());

    for bad_id in ["bad/worker", ".", ".."] {
        let invalid_id = crate::common::goose_bin()
            .env("HOME", &fixture.0)
            .args([
                "flock",
                "drain",
                bad_id,
                "--no-config",
                "--connect",
                &coord_url,
                "--token",
                token,
            ])
            .output()
            .unwrap();
        assert!(
            !invalid_id.status.success(),
            "expected rejection for {bad_id}"
        );
    }

    let missing_connect = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .env_remove("GOOSE_CONNECT")
        .args(["flock", "workers", "--no-config"])
        .output()
        .unwrap();
    assert!(!missing_connect.status.success());

    // Wrong token triggers HTTP 401 audit log (must redact secret token).
    let bad_secret = "LEAK_TEST_BAD_BEARER_SECRET_999";
    let unauth = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "flock",
            "workers",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            bad_secret,
        ])
        .output()
        .unwrap();
    assert!(!unauth.status.success());

    // 6. Execute SQL job containing a sensitive literal and verify lifecycle logs omit SQL secrets.
    let sql_secret = "SQL_SECRET_MARKER_DO_NOT_LOG_888";
    let sql_ok = crate::common::goose_bin()
        .env("HOME", &fixture.0)
        .args([
            "sql",
            "--no-config",
            "--connect",
            &coord_url,
            "--token",
            token,
            "-c",
            &format!("SELECT '{sql_secret}' AS secret_val"),
        ])
        .output()
        .unwrap();
    assert!(
        sql_ok.status.success(),
        "remote sql failed: {}",
        String::from_utf8_lossy(&sql_ok.stderr)
    );

    // 7. Send SIGTERM to worker and coordinator, verify graceful exit + structured JSON logs.
    #[cfg(unix)]
    {
        // SAFETY: sending SIGTERM to our own child process PID.
        unsafe {
            libc::kill(worker.id() as libc::pid_t, libc::SIGTERM);
        }
        let status = worker.wait().expect("wait worker");
        assert!(status.success(), "worker did not exit cleanly: {status:?}");

        // SAFETY: sending SIGTERM to our own child process PID.
        unsafe {
            libc::kill(server.id() as libc::pid_t, libc::SIGTERM);
        }
        let s_status = server.wait().expect("wait server");
        assert!(
            s_status.success(),
            "server did not exit cleanly: {s_status:?}"
        );
    }
    #[cfg(not(unix))]
    {
        let _ = worker.kill();
        let _ = worker.wait();
        let _ = server.kill();
        let _ = server.wait();
    }

    let worker_stdout = worker_stdout_handle.join().unwrap();
    let server_stdout = server_stdout_handle.join().unwrap();
    assert!(
        worker_stdout.is_empty(),
        "worker leaked plain stdout under --log-format json: {worker_stdout:?}"
    );
    assert!(
        server_stdout.is_empty(),
        "coordinator leaked plain stdout under --log-format json: {server_stdout:?}"
    );

    let worker_logs = worker_stderr_handle.join().unwrap();
    let server_logs = server_stderr_handle.join().unwrap();

    // Verify zero credential/secret leakage across all worker and coordinator logs.
    let all_worker_text = worker_logs.join("");
    let all_server_text = server_logs.join("");
    assert!(
        !all_worker_text.contains(token),
        "token leaked in worker logs"
    );
    assert!(
        !all_server_text.contains(token),
        "token leaked in server logs"
    );
    assert!(
        !all_worker_text.contains(cluster_token),
        "cluster token leaked in worker logs"
    );
    assert!(
        !all_server_text.contains(cluster_token),
        "cluster token leaked in server logs"
    );
    assert!(
        !all_server_text.contains(bad_secret),
        "bad bearer token leaked in server audit logs"
    );
    assert!(
        !all_server_text.contains(sql_secret),
        "SQL literal leaked in server job lifecycle logs"
    );

    // Verify EVERY non-empty stderr line from worker & coordinator parses as valid JSON.
    let worker_json_events: Vec<Value> = worker_logs
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .map(|l| {
            serde_json::from_str::<Value>(l)
                .unwrap_or_else(|e| panic!("worker emitted non-JSON stderr line {l:?}: {e}"))
        })
        .collect();
    assert!(
        worker_json_events
            .iter()
            .any(|v| v["event"] == "startup" && v["git_sha"] == goose_control::GIT_SHA),
        "missing worker startup JSON event: {worker_logs:?}"
    );
    #[cfg(unix)]
    {
        assert!(
            worker_json_events
                .iter()
                .any(|v| v["event"] == "worker_shutdown_signal"),
            "missing worker_shutdown_signal JSON event: {worker_logs:?}"
        );
        assert!(
            worker_json_events
                .iter()
                .any(|v| v["event"] == "worker_drain_completed"),
            "missing worker_drain_completed JSON event: {worker_logs:?}"
        );
        assert!(
            worker_json_events
                .iter()
                .any(|v| v["event"] == "worker_stopped"),
            "missing worker_stopped JSON event: {worker_logs:?}"
        );
    }

    let server_json_events: Vec<Value> = server_logs
        .iter()
        .map(|l| l.trim())
        .filter(|l| !l.is_empty())
        .map(|l| {
            serde_json::from_str::<Value>(l)
                .unwrap_or_else(|e| panic!("coordinator emitted non-JSON stderr line {l:?}: {e}"))
        })
        .collect();
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "startup" && v["git_sha"] == goose_control::GIT_SHA),
        "missing coordinator startup JSON event: {server_logs:?}"
    );
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "http_auth_denied" && v["http_status"] == 401),
        "missing http_auth_denied 401 audit log: {server_logs:?}"
    );
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "job_submitted"),
        "missing job_submitted event: {server_logs:?}"
    );
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "job_finished"),
        "missing job_finished event: {server_logs:?}"
    );
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "worker_drained"),
        "missing worker_drained event: {server_logs:?}"
    );
    assert!(
        server_json_events
            .iter()
            .any(|v| v["event"] == "worker_undrained"),
        "missing worker_undrained event: {server_logs:?}"
    );
    // Also verify standard `log::info!` / `log::warn!` records were formatted as JSON objects
    // and that `--log-level info` filtered out DEBUG/TRACE noise (e.g. mio::poll).
    assert!(
        !server_json_events
            .iter()
            .any(|v| matches!(v["level"].as_str(), Some("DEBUG" | "TRACE"))),
        "DEBUG/TRACE leaked under --log-level info: {server_logs:?}"
    );
    assert!(
        server_json_events.iter().any(|v| {
            v.get("target").is_some()
                && v["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("Goose coordinator started"))
        }),
        "missing JSON-formatted log::info! coordinator startup record: {server_logs:?}"
    );
}

#[cfg(unix)]
#[test]
fn worker_readiness_banner_redacts_coordinator_credentials() {
    use std::io::Write;
    use std::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut request_line = String::new();
            if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
                continue;
            }
            let mut content_len = 0usize;
            loop {
                let mut hdr = String::new();
                if reader.read_line(&mut hdr).unwrap_or(0) == 0 || hdr == "\r\n" {
                    break;
                }
                if let Some((k, v)) = hdr.split_once(':')
                    && k.eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
            if content_len > 0 {
                let mut sink = vec![0u8; content_len];
                let _ = std::io::Read::read_exact(&mut reader, &mut sink);
            }
            let (status, body, stop) = if request_line.contains("/register") {
                ("200 OK", r#"{"generation":"1"}"#, false)
            } else if request_line.contains("/drain") {
                ("200 OK", r#"{"releasable":true}"#, true)
            } else if request_line.contains("/heartbeat") {
                ("200 OK", r#"{"state":"Healthy"}"#, false)
            } else {
                ("404 Not Found", r#"{"error":"not found"}"#, false)
            };
            let reply = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let mut writer = stream;
            let _ = writer.write_all(reply.as_bytes());
            if stop {
                break;
            }
        }
    });

    let fixture = CliFixture::new();
    let join_url = format!("http://{addr}/?token=query-secret");
    let mut worker = ServerGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .env("HOME", &fixture.0)
            .env_remove("RUST_LOG")
            .env_remove("GOOSE_LOG_LEVEL")
            .env_remove("GOOSE_LOG_FORMAT")
            .env_remove("GOOSE_TOKEN")
            .env_remove("GOOSE_CLUSTER_TOKEN_FILE")
            .args([
                "worker",
                "--join",
                &join_url,
                "--id",
                "redacted-banner",
                "--threads",
                "1",
                "--memory-limit",
                "128MiB",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn goose worker"),
    );

    let stdout = LineStream::spawn(worker.0.stdout.take().expect("worker stdout"));
    let lines = wait_for_line(
        &stdout,
        "Goose worker 'redacted-banner' started",
        Duration::from_secs(15),
    );
    let banner = lines.last().cloned().unwrap_or_default();
    assert!(
        banner.contains("Goose worker 'redacted-banner' started"),
        "missing readiness banner: {banner}"
    );
    assert!(
        banner.contains(&format!("http://{addr}")),
        "missing coordinator host in banner: {banner}"
    );
    assert!(
        !banner.contains("query-secret") && !banner.contains("?token="),
        "worker readiness banner leaked query secret: {banner}"
    );

    let pid = worker.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let status = worker.0.wait().expect("wait worker");
    assert!(status.success(), "worker failed clean drain: {status:?}");
    let _ = server.join();
}
