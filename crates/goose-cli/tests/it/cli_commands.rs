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
fn tui_returns_first_sql_error() {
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
    let error = app.exit_result().unwrap_err();
    assert_eq!(error.message, "first");
    assert!(error.reported);
}

async fn respond(server: &TcpListener, request: &str, body: &str) {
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
    assert!(buf.starts_with(request.as_bytes()), "{request}");
    // An empty body deliberately ends before its declared length.
    let len = body.len().max(1);
    let response = format!(
        "HTTP/1.1 200 OK\r\nX-Goose-Coordinator-Id: one\r\nConnection: close\r\nContent-Length: {len}\r\n\r\n{body}"
    );
    socket.write_all(response.as_bytes()).await.unwrap();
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
    std::fs::write(dir.path().join("in.csv"), "id\n1\n").unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let mut child = Command::new(env!("CARGO_BIN_EXE_goose"))
        .current_dir(dir.path())
        .args(["copy", "in.csv", "dest", "--connect", &endpoint])
        .spawn()
        .unwrap();
    let result = timeout(Duration::from_secs(10), async {
        respond(
            &server,
            "POST /api/v1/uploads",
            r#"{"upload_id":"upl_1","coordinator_id":"one"}"#,
        )
        .await;
        respond(&server, "POST /api/v1/jobs", r#"{"job_id":"job_1"}"#).await;
        let (_poll, _) = server.accept().await.unwrap();
        // SAFETY: the signal targets our still-owned child during the job poll.
        unsafe {
            libc::kill(child.id() as i32, libc::SIGINT);
        }
        respond(&server, "DELETE /api/v1/jobs/job_1", "{}").await;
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
