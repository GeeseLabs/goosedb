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

use std::process::Command;

use crate::common::CliFixture;
use crate::common::start_server;

#[test]
fn cli_idle_exit_secs_exits_cleanly_zero() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let output = Command::new(bin)
        .env_remove("RUST_LOG")
        .args([
            "serve",
            "--http",
            "127.0.0.1:0",
            "--idle-exit",
            "1",
            "--drain-timeout-secs",
            "5",
        ])
        .output()
        .expect("spawn goose serve --idle-exit 1");
    let startup = String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["event"] == "startup")
        .expect("structured startup event");
    assert_eq!(startup["role"], "serve");
    assert_eq!(startup["level"], "INFO");
    for key in ["job_id", "stage", "fragment", "attempt", "worker_id"] {
        assert!(startup.get(key).is_some_and(serde_json::Value::is_null));
    }
    #[cfg(unix)]
    assert!(
        startup["fd_soft_limit"].as_u64().unwrap() <= startup["fd_hard_limit"].as_u64().unwrap()
    );
    assert!(
        output.status.success(),
        "goose serve --idle-exit 1 failed: status={:?}, stderr={}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn cli_worker_direct_by_default_honors_goose_idle_exit_secs() {
    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();
    let mut server = Command::new(bin);
    server.env("HOME", &fixture.0);
    let (srv, url) = start_server(server, &[]);

    // Direct TCP worker by default, exiting cleanly via
    // `GOOSE_IDLE_EXIT_SECS=1`.
    let worker_out = Command::new(bin)
        .env_remove("RUST_LOG")
        .env("GOOSE_IDLE_EXIT_SECS", "1")
        .env("POD_IP", "192.0.2.1")
        .args([
            "worker",
            "--join",
            &url,
            "--id",
            "direct-idle-worker",
            "--memory-limit",
            "128MiB",
            "--threads",
            "2",
        ])
        .output()
        .expect("run goose worker direct-by-default");

    drop(srv);

    let startup = String::from_utf8_lossy(&worker_out.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["event"] == "startup")
        .expect("worker startup event");
    let root = startup["worker_pool_limit_bytes"]
        .as_u64()
        .unwrap_or(u64::MAX);
    assert_eq!(startup["stage_memory_limit_bytes"], root.min(128 << 20));
    assert!(
        startup["shuffle_pool_limit_bytes"]
            .as_u64()
            .is_some_and(|n| n > 0 && n <= root)
    );

    assert!(
        worker_out.status.success(),
        "goose worker --join (direct by default + GOOSE_IDLE_EXIT_SECS=1) failed: status={:?}, stderr={}",
        worker_out.status,
        String::from_utf8_lossy(&worker_out.stderr)
    );
}

#[cfg(unix)]
#[test]
fn cli_worker_banner_reports_auto_memory_pool_and_sigterm_self_drains() {
    use std::io::BufRead;
    use std::io::BufReader;
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    use std::process::Stdio;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let bin = env!("CARGO_BIN_EXE_goose");
    let fixture = CliFixture::new();

    for (worker_id, release_after_polls, drain_timeout_arg, expect_timeout_msg) in [
        ("sigterm-drain-worker", 2usize, "5s", false),
        ("sigterm-timeout-worker", usize::MAX, "1s", true),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let url = format!("http://{addr}");
        let drain_calls = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let drain_calls_srv = Arc::clone(&drain_calls);
        let stop_srv = Arc::clone(&stop);
        listener.set_nonblocking(true).unwrap();

        let server_thread = std::thread::spawn(move || {
            while !stop_srv.load(Ordering::Acquire) {
                let Ok((mut stream, _)) = listener.accept() else {
                    std::thread::sleep(std::time::Duration::from_millis(10));
                    continue;
                };
                let _ = stream.set_nonblocking(false);
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                    continue;
                }
                let mut content_len = 0usize;
                loop {
                    let mut hdr = String::new();
                    if reader.read_line(&mut hdr).unwrap_or(0) == 0 || hdr == "\r\n" || hdr == "\n"
                    {
                        break;
                    }
                    if let Some((k, v)) = hdr.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
                if content_len > 0 {
                    let mut body = vec![0u8; content_len];
                    let _ = reader.read_exact(&mut body);
                }
                let path = req_line.split_whitespace().nth(1).unwrap_or("");
                let (status, resp_body) = if path == "/api/v1/internal/worker/bootstrap" {
                    (
                        "200 OK",
                        format!(r#"{{"coordinator_http_url":"http://{addr}"}}"#),
                    )
                } else if path == "/api/v1/internal/worker/register" {
                    ("200 OK", r#"{"generation":"1"}"#.to_owned())
                } else if path == "/api/v1/internal/worker/heartbeat" {
                    ("200 OK", r#"{"state":"healthy"}"#.to_owned())
                } else if path == format!("/api/v1/internal/worker/{worker_id}/drain") {
                    let n = drain_calls_srv.fetch_add(1, Ordering::AcqRel) + 1;
                    let releasable = n >= release_after_polls;
                    ("200 OK", format!(r#"{{"releasable":{releasable}}}"#))
                } else {
                    ("404 Not Found", r#"{"error":"not found"}"#.to_owned())
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
            }
        });

        // Omit `--memory-limit` so the worker auto-estimates its memory pool.
        let mut child = Command::new(bin)
            .env("HOME", &fixture.0)
            .env("GOOSE_NO_CONFIG", "true")
            .env_remove("RUST_LOG")
            .env_remove("GOOSE_MEMORY_LIMIT")
            .args([
                "worker",
                "--join",
                &url,
                "--id",
                worker_id,
                "--drain-timeout",
                drain_timeout_arg,
                "--threads",
                "1",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose worker");

        let mut stdout_reader = BufReader::new(child.stdout.take().unwrap());
        let mut banner = String::new();
        stdout_reader.read_line(&mut banner).unwrap();
        assert!(
            banner.contains("Goose worker")
                && banner.contains("memory=")
                && !banner.contains("memory=unlimited"),
            "worker startup banner should report effective auto-estimated memory pool, got: {banner}"
        );

        let status = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .expect("send SIGTERM to worker");
        assert!(status.success());

        let out = child.wait_with_output().unwrap();
        stop.store(true, Ordering::Release);
        server_thread.join().unwrap();

        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            out.status.success(),
            "worker {worker_id} should exit cleanly after SIGTERM drain: status={:?}, stderr={stderr}",
            out.status
        );
        let calls = drain_calls.load(Ordering::Acquire);
        assert!(
            calls >= 2,
            "worker {worker_id} should call POST /api/v1/internal/worker/{worker_id}/drain and poll; got {calls} calls, stderr={stderr}"
        );
        if expect_timeout_msg {
            assert!(
                stderr.contains("drain timed out"),
                "expected timeout notice for {worker_id}, stderr={stderr}"
            );
        } else {
            assert!(
                !stderr.contains("drain timed out"),
                "did not expect timeout for {worker_id}, stderr={stderr}"
            );
        }
    }
}
