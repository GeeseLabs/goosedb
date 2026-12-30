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
    let ctx = goose_ir::GlobalContext::isolated().build();
    let settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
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

#[test]
fn tui_renders_intermediate_multi_statement_outputs_and_preserves_last_grid() {
    use std::sync::Arc;

    use goose_cli::test_utils::output::QueryOutput;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let make_output = |col: &str, val: i64| -> Arc<QueryOutput> {
        let schema = Arc::new(Schema::new(vec![Field::new(col, DataType::Int64, false)]));
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(val)]).unwrap()],
        )
        .unwrap();
        Arc::new(QueryOutput {
            query_id: String::new(),
            wall_ms: 0.1,
            schema: (*schema).clone(),
            batches: vec![batch],
            routing_mode: goose_control::RoutingMode::LocalScaleUp,
            total_rows: 1,
            bytes_scanned: 0,
            io_bytes: None,
            pruned_files: 0,
            file_counts_incomplete: false,
            pruned_row_groups: 0,
            plans: String::new(),
            profile: None,
            sink_summary: None,
            explain_text: None,
        })
    };

    let render_screen = |app: &mut WorkbenchApp| -> String {
        let backend = ratatui::backend::TestBackend::new(80, 48);
        let mut terminal = ratatui::Terminal::new(backend).unwrap();
        terminal.draw(|frame| app.render(frame)).unwrap();
        let buf = terminal.backend().buffer();
        let mut screen = String::new();
        for y in 0..buf.area.height {
            for x in 0..buf.area.width {
                screen.push_str(buf[(x, y)].symbol());
            }
            screen.push('\n');
        }
        screen
    };

    let ctx = goose_ir::GlobalContext::isolated().build();
    let settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, true);
    let mut app = WorkbenchApp::new(
        "local".into(),
        "memory".into(),
        vec!["memory".into()],
        Default::default(),
        settings,
        None,
    );

    // Emit intermediate message + expanded card + normal table + final table.
    app.handle_backend_event(
        BackendEvent::StatementMessage {
            text: "Prepared sample".into(),
        },
        1,
    );
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 111 AS exp_col".into(),
            output: make_output("exp_col", 111),
            table_pattern: None,
            plan_only: false,
            expanded: true,
        },
        2,
    );
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 222 AS b".into(),
            output: make_output("b", 222),
            table_pattern: None,
            plan_only: false,
            expanded: false,
        },
        3,
    );
    app.handle_backend_event(
        BackendEvent::QueryFinished {
            sql: "SELECT 333 AS c".into(),
            output: make_output("c", 333),
            table_pattern: None,
            plan_only: false,
            catalog: None,
            connection_label: "local".into(),
            catalogs: vec!["memory".into()],
        },
        4,
    );

    let screen = render_screen(&mut app);
    let p_msg = screen
        .find("Prepared sample")
        .expect("statement message must render");
    let p_exp = screen
        .find("──[ Row 1 ]──")
        .expect("expanded \\G intermediate statement must render as card");
    let p_111 = screen.find("111").expect("first table must render");
    let p_222 = screen.find("222").expect("second table must render");
    let p_333 = screen.find("333").expect("final table must render");
    assert!(
        p_msg < p_exp && p_exp < p_111 && p_111 < p_222 && p_222 < p_333,
        "outputs must render in statement order:\n{screen}"
    );
    assert!(!app.is_running(), "final QueryFinished must mark app ready");
    assert_eq!(app.last_sql, "SELECT 333 AS c");

    // Opening ^O Inspector shows the last statement's result (`333`, column `c`).
    app.handle_key(
        crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::Char('o'),
            crossterm::event::KeyModifiers::CONTROL,
        ),
        5,
    );
    let inspector_screen = render_screen(&mut app);
    assert!(
        inspector_screen.contains("333"),
        "^O inspector must display the final statement's result:\n{inspector_screen}"
    );
    app.handle_key(
        crossterm::event::KeyEvent::new(
            crossterm::event::KeyCode::Esc,
            crossterm::event::KeyModifiers::NONE,
        ),
        6,
    );

    // Mid-batch error preserves prior StatementOutput in transcript and active grid.
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 444 AS kept".into(),
            output: make_output("kept", 444),
            table_pattern: None,
            plan_only: false,
            expanded: false,
        },
        7,
    );
    app.handle_backend_event(
        BackendEvent::SqlError(CliError::invalid_arg("boom_mid_batch").into()),
        8,
    );
    let screen2 = render_screen(&mut app);
    let p_444 = screen2.find("444").expect("pre-error table must render");
    let p_err = screen2
        .find("boom_mid_batch")
        .expect("mid-batch error must render");
    assert!(
        p_444 < p_err,
        "pre-error output must precede error:\n{screen2}"
    );
    assert_eq!(app.last_sql, "SELECT 444 AS kept");

    // Mid-batch Ctrl+C cancellation preserves prior output and records Cancelled status.
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 555 AS before_cancel".into(),
            output: make_output("before_cancel", 555),
            table_pattern: None,
            plan_only: false,
            expanded: false,
        },
        9,
    );
    app.handle_backend_event(BackendEvent::SqlError(CliError::interrupted().into()), 10);
    assert_eq!(
        app.status,
        goose_cli::test_utils::tui::StatusKind::Cancelled
    );
    assert_eq!(app.last_sql, "SELECT 555 AS before_cancel");
}

async fn respond_capture_bytes(
    server: &TcpListener,
    request: &str,
    content_type: &str,
    body: &[u8],
) -> String {
    let (mut socket, _) = server.accept().await.unwrap();
    let mut buf = Vec::new();
    let end: &[u8] = if request.starts_with("POST") || request.starts_with("PATCH") {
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

#[tokio::test]
async fn worker_drain_wait_checks_liveness_generation_and_deadline() {
    let patch = "PATCH /api/v1/workers/w";
    let initial = r#"{"worker_id":"w","state":"Draining","generation":"1","active_tasks":2,"releasable":false}"#;
    for (state, generation, active, error) in [
        ("Offline", "1", 2, "offline with 2 in-flight tasks"),
        ("Offline", "2", 0, "registration changed"),
        ("Draining", "1", 0, ""),
        ("stalled", "1", 2, "Timed out"),
    ] {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", server.local_addr().unwrap());
        let child = tokio::task::spawn_blocking(move || {
            Command::new(env!("CARGO_BIN_EXE_goose"))
                .args([
                    "worker",
                    "drain",
                    "w",
                    "-C",
                    &endpoint,
                    "--wait",
                    "--timeout",
                    "1s",
                ])
                .output()
                .unwrap()
        });
        timeout(Duration::from_secs(5), async {
            respond(&server, patch, initial).await;
            let _stalled = if state == "stalled" {
                Some(server.accept().await.unwrap())
            } else {
                let cluster = serde_json::json!({"workers":[{"worker_id":"w","state":state,"generation":generation,"active_tasks":active}]});
                respond(&server, "GET /api/v1/cluster", &cluster.to_string()).await;
                if error.is_empty() {
                    let req = respond_capture(&server, patch, r#"{"generation":"1","state":"Draining","active_tasks":0,"releasable":true}"#).await;
                    assert!(req.contains(r#""generation":"1""#));
                }
                None
            };
            let out = child.await.unwrap();
            let stderr = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.success(), error.is_empty(), "{stderr}");
            assert!(stderr.contains(error), "{stderr}");
        }).await.unwrap();
    }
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
        let ctx = goose_ir::GlobalContext::isolated().build();
        let mut remote = Remote::from_endpoint_and_token(&ctx, &endpoint, None).unwrap();
        let settings = ReplSettings::new(&ctx, OutputFormat::Table, false, false, false);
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
