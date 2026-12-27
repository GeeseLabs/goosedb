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
    let settings = ReplSettings::new(OutputFormat::Box, false, false, true);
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
            pruned_files: 0,
            file_counts_incomplete: false,
            pruned_row_groups: 0,
            plans: String::new(),
            profile: None,
            sink_summary: None,
            explain_text: None,
        })
    };

    let settings = ReplSettings::new(OutputFormat::Box, false, false, true);
    let mut app = WorkbenchApp::new(
        "local".into(),
        "memory".into(),
        vec!["memory".into()],
        Default::default(),
        settings,
        None,
    );

    // Emit intermediate message + two intermediate tables + final table.
    app.handle_backend_event(
        BackendEvent::StatementMessage {
            text: "Prepared sample".into(),
        },
        1,
    );
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 111 AS a".into(),
            output: make_output("a", 111),
            table_pattern: None,
            plan_only: false,
        },
        2,
    );
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 222 AS b".into(),
            output: make_output("b", 222),
            table_pattern: None,
            plan_only: false,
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

    // Render into a ratatui TestBackend and verify all 4 statement results appear in order.
    let backend = ratatui::backend::TestBackend::new(80, 40);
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
    let p_msg = screen
        .find("Prepared sample")
        .expect("statement message must render");
    let p_111 = screen.find("111").expect("first table must render");
    let p_222 = screen.find("222").expect("second table must render");
    let p_333 = screen.find("333").expect("final table must render");
    assert!(
        p_msg < p_111 && p_111 < p_222 && p_222 < p_333,
        "outputs must render in statement order:\n{screen}"
    );
    assert!(!app.is_running(), "final QueryFinished must mark app ready");

    // Mid-batch error preserves prior StatementOutput in transcript and grid.
    app.handle_backend_event(
        BackendEvent::StatementOutput {
            sql: "SELECT 444 AS kept".into(),
            output: make_output("kept", 444),
            table_pattern: None,
            plan_only: false,
        },
        5,
    );
    app.handle_backend_event(
        BackendEvent::SqlError(CliError::invalid_arg("boom_mid_batch").into()),
        6,
    );
    terminal.draw(|frame| app.render(frame)).unwrap();
    let buf = terminal.backend().buffer();
    let mut screen2 = String::new();
    for y in 0..buf.area.height {
        for x in 0..buf.area.width {
            screen2.push_str(buf[(x, y)].symbol());
        }
        screen2.push('\n');
    }
    let p_444 = screen2.find("444").expect("pre-error table must render");
    let p_err = screen2
        .find("boom_mid_batch")
        .expect("mid-batch error must render");
    assert!(
        p_444 < p_err,
        "pre-error output must precede error:\n{screen2}"
    );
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
        let settings = ReplSettings::new(OutputFormat::Box, false, false, false);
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
