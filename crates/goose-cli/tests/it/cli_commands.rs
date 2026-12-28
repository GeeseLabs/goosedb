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
use std::time::Duration;

use goose_cli::test_utils::cli::OutputFormat;
use goose_cli::test_utils::client::Remote;
use goose_cli::test_utils::error::CliError;
use goose_cli::test_utils::repl::ReplSettings;
use goose_cli::test_utils::tui::BackendEvent;
use goose_cli::test_utils::tui::WorkbenchApp;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::timeout;

fn inspect() -> (tempfile::TempDir, Command) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("rows.csv"), "id\n1\n2\n3\n").unwrap();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(dir.path())
        .args(["inspect", "rows.csv", "--max-scan-rows", "2"]);
    (dir, cmd)
}

#[test]
fn inspect_marks_scanned_prefix() {
    let (_dir, mut cmd) = inspect();
    let output = cmd.output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(
        text.contains("at least 2 rows") && text.contains("statistics truncated"),
        "{text}"
    );
}

#[cfg(unix)]
#[test]
fn inspect_json_accepts_closed_pipe() {
    let (_dir, mut cmd) = inspect();
    let (read, write) = std::io::pipe().unwrap();
    drop(read);
    assert!(
        cmd.args(["--format", "json"])
            .stdout(write)
            .status()
            .unwrap()
            .success()
    );
}

#[test]
fn tui_interactive_errors_do_not_poison_clean_exit() {
    let settings = ReplSettings::new(OutputFormat::Table, false, false, true);
    let mut app = WorkbenchApp::new(
        String::new(),
        String::new(),
        vec![],
        Default::default(),
        settings,
        None,
    );
    for error in [
        CliError::interrupted(),
        CliError::invalid_arg("first"),
        CliError::internal("second"),
    ] {
        app.handle_backend_event(BackendEvent::SqlError(error.into()), 0);
    }
    assert_eq!(app.status, goose_cli::test_utils::tui::StatusKind::Error);
    app.editor.set_text("\\q");
    app.submit_editor(false, 1);
    assert!(app.should_quit);
    assert!(app.exit_result().is_ok());
}

async fn respond_capture_bytes(
    server: &TcpListener,
    request: &str,
    content_type: &str,
    body: &[u8],
) -> String {
    let (mut socket, _) = server.accept().await.unwrap();
    let mut buf = Vec::new();
    let end: &[u8] = if request.starts_with("POST") {
        if request.contains("uploads") {
            b"0\r\n\r\n"
        } else {
            b"}"
        }
    } else {
        b"\r\n\r\n"
    };
    while !buf.ends_with(end) {
        assert_ne!(socket.read_buf(&mut buf).await.unwrap(), 0);
    }
    assert!(
        buf.starts_with(request.as_bytes()),
        "expected {request}, got {}",
        String::from_utf8_lossy(&buf)
    );
    // An empty body deliberately ends before its declared length.
    let len = body.len().max(1);
    let head = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nX-Goose-Coordinator-Id: one\r\nConnection: close\r\nContent-Length: {len}\r\n\r\n"
    );
    socket.write_all(head.as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
    String::from_utf8_lossy(&buf).into_owned()
}

async fn respond_capture(server: &TcpListener, request: &str, body: &str) -> String {
    respond_capture_bytes(server, request, "application/json", body.as_bytes()).await
}

async fn respond(server: &TcpListener, request: &str, body: &str) {
    let _ = respond_capture(server, request, body).await;
}

#[test]
fn interrupted_download_releases_decoder() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let result = rt.block_on(async {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let mut remote = Remote::from_endpoint_and_token(&endpoint, None).unwrap();
        let settings = ReplSettings::new(OutputFormat::Table, false, false, false);
        let serve = async {
            let job = r#"{"job_id":"job_1","state":"SUCCEEDED","sql":"select 1","params":{},"needed_workers":1,"submitted_at_ms":0,"wall_ms":1,"total_rows":1,"bytes_scanned":0,"pruned_row_groups":0,"pruned_files":0,"schema":[],"rbo_trace":[]}"#;
            respond(&server, "POST /api/v1/jobs", job).await;
            respond(&server, "GET /api/v1/jobs/job_1?", job).await;
            respond(&server, "GET /api/v1/jobs/job_1/results", "").await;
        };
        timeout(Duration::from_secs(10), async {
            let mut out = Vec::new();
            let (_, result) = tokio::join!(serve, remote.query_timed("select 1", &settings, &mut out, None));
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Transport);
            // Only one blocking thread. This cannot finish until the Arrow reader exits.
            tokio::task::spawn_blocking(|| ()).await.unwrap();
        }).await
    });
    rt.shutdown_background();
    result.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn copy_interrupt_cancels_and_releases_upload() {
    let dir = tempfile::tempdir().unwrap();
    let csv = b"id\n1\n";
    std::fs::write(dir.path().join("in.csv"), csv).unwrap();
    let expected_sha = {
        let mut h = goose_control::StreamingSha256::new();
        h.update(csv);
        h.finalize_hex()
    };
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_goose"))
        .current_dir(dir.path())
        .args(["copy", "in.csv", "dest", "--connect", &endpoint])
        .spawn()
        .unwrap();
    let result = timeout(Duration::from_secs(10), async {
        let upload_req = respond_capture(
            &server,
            "POST /api/v1/uploads",
            &format!(r#"{{"upload_id":"upl_1","coordinator_id":"one","sha256":"{expected_sha}"}}"#),
        )
        .await;
        assert!(
            upload_req
                .to_ascii_lowercase()
                .contains(&format!("x-content-sha256: {expected_sha}")),
            "upload missing X-Content-SHA256 header: {upload_req}"
        );
        let job_req = respond_capture(&server, "POST /api/v1/jobs", r#"{"job_id":"job_1"}"#).await;
        assert!(
            job_req.contains("\"idempotency_key\":\"upl-"),
            "Phase 2 commit job missing deterministic idempotency_key: {job_req}"
        );
        let (_poll, _) = server.accept().await.unwrap();
        // SAFETY: the signal targets our still-owned child during the job poll.
        unsafe {
            libc::kill(child.id() as i32, libc::SIGINT);
        }
        respond(
            &server,
            "DELETE /api/v1/jobs/job_1",
            r#"{"job_id":"job_1","state":"CANCELLED"}"#,
        )
        .await;
        respond(&server, "DELETE /api/v1/uploads/upl_1", "{}").await;
        while child.try_wait().unwrap().is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if result.is_err() {
        let _ = child.kill();
    }
    assert_eq!(child.wait().unwrap().code(), Some(130));
}

#[tokio::test]
async fn copy_two_phase_preserves_upload_on_unknown_poll_error_and_deletes_on_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let csv = b"id,v\n1,42\n";
    std::fs::write(dir.path().join("in.csv"), csv).unwrap();
    let expected_sha = {
        let mut h = goose_control::StreamingSha256::new();
        h.update(csv);
        h.finalize_hex()
    };

    // 1. Confirmed terminal SUCCEEDED releases staged upload and sends SHA-256 + idempotency_key.
    let server_ok = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint_ok = format!("http://{}", server_ok.local_addr().unwrap());
    let mut child_ok = Command::new(env!("CARGO_BIN_EXE_goose"))
        .current_dir(dir.path())
        .args(["copy", "in.csv", "dest", "--connect", &endpoint_ok])
        .spawn()
        .unwrap();
    let ok_job = r#"{"job_id":"job_ok","state":"SUCCEEDED","sql":"COPY","params":{},"needed_workers":1,"submitted_at_ms":0,"wall_ms":1,"total_rows":0,"bytes_scanned":0,"pruned_row_groups":0,"pruned_files":0,"schema":[],"rbo_trace":[]}"#;
    timeout(Duration::from_secs(10), async {
        let upload_req = respond_capture(
            &server_ok,
            "POST /api/v1/uploads",
            &format!(
                r#"{{"upload_id":"upl_ok","coordinator_id":"one","sha256":"{expected_sha}"}}"#
            ),
        )
        .await;
        assert!(
            upload_req
                .to_ascii_lowercase()
                .contains(&format!("x-content-sha256: {expected_sha}")),
            "{upload_req}"
        );
        let job_req = respond_capture(&server_ok, "POST /api/v1/jobs", ok_job).await;
        assert!(job_req.contains("\"idempotency_key\":\"upl-"), "{job_req}");
        respond(&server_ok, "GET /api/v1/jobs/job_ok?", ok_job).await;
        let empty_arrow =
            goose_io::arrow_ipc::encode_batches_to_arrow_ipc(&goose_ir::Schema::new(vec![]), &[])
                .unwrap();
        let _ = respond_capture_bytes(
            &server_ok,
            "GET /api/v1/jobs/job_ok/results",
            "application/vnd.apache.arrow.stream",
            &empty_arrow,
        )
        .await;
        respond(&server_ok, "DELETE /api/v1/uploads/upl_ok", "{}").await;
    })
    .await
    .unwrap();
    let status_ok = tokio::task::spawn_blocking(move || child_ok.wait().unwrap())
        .await
        .unwrap();
    assert!(status_ok.success(), "expected copy success: {status_ok}");

    // 2. Unknown transport drop during poll must NOT call DELETE /api/v1/uploads/{id}!
    let server_drop = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint_drop = format!("http://{}", server_drop.local_addr().unwrap());
    let mut child_drop = Command::new(env!("CARGO_BIN_EXE_goose"))
        .current_dir(dir.path())
        .args(["copy", "in.csv", "dest", "--connect", &endpoint_drop])
        .spawn()
        .unwrap();
    let deleted_upload = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let deleted_flag = deleted_upload.clone();
    let serve_drop = tokio::spawn(async move {
        respond(
            &server_drop,
            "POST /api/v1/uploads",
            &format!(
                r#"{{"upload_id":"upl_keep","coordinator_id":"one","sha256":"{expected_sha}"}}"#
            ),
        )
        .await;
        respond(
            &server_drop,
            "POST /api/v1/jobs",
            r#"{"job_id":"job_pending","state":"RUNNING"}"#,
        )
        .await;
        // Abruptly close the poll connection and watch for any subsequent DELETE /api/v1/uploads.
        loop {
            let Ok((mut socket, _)) = server_drop.accept().await else {
                break;
            };
            let mut peek = [0u8; 256];
            if let Ok(n) = socket.read(&mut peek).await {
                let req = String::from_utf8_lossy(&peek[..n]);
                if req.starts_with("DELETE /api/v1/uploads/") {
                    deleted_flag.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            drop(socket);
        }
    });
    let status_drop = tokio::task::spawn_blocking(move || child_drop.wait().unwrap())
        .await
        .unwrap();
    serve_drop.abort();
    assert!(
        !status_drop.success(),
        "copy should fail when poll drops connection"
    );
    assert!(
        !deleted_upload.load(std::sync::atomic::Ordering::SeqCst),
        "staged upload must NOT be deleted when job outcome is unknown!"
    );
}
