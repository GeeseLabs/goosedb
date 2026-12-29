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

use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::process::Output;
use std::process::Stdio;
use std::time::Duration;

use goose_control::http_post_json;
use goose_control::http_request;
use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::ServerGuard;
use crate::common::start_server;
use crate::common::start_server_with_logs;

fn command(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.env("HOME", home)
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_CATALOG");
    crate::common::clear_agent_env(&mut cmd);
    cmd
}

async fn result_rows(url: &str, job: &Value) -> Value {
    let id = job["job_id"].as_str().unwrap();
    let result = http_request(
        "GET",
        &format!("{url}/{id}/results"),
        None,
        &[("Accept", "application/json")],
    )
    .await
    .unwrap();
    serde_json::from_slice::<Value>(&result.body).unwrap()["rows"].take()
}

fn checked_output(output: Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn local_scan_samples_reach_sql_and_cli_profiles() {
    let home = CliFixture::new();
    let path = home.0.join("profile.csv");
    std::fs::write(&path, "qty\n1\n2\n3\n").unwrap();
    let sql = format!("SELECT SUM(qty) FROM '{}'", path.display());
    let run = |args: &[&str]| checked_output(command(&home.0).args(args).output().unwrap());
    let output = run(&["sql", "--no-workspace", "--perf", "--format", "json", &sql]);
    let json: Value = serde_json::from_str(&output).unwrap();
    fn scan(node: &Value) -> Option<&Value> {
        node["metrics"]
            .get("scan_timing")
            .or_else(|| node["children"].as_array()?.iter().find_map(scan))
    }
    let measurement = scan(&json["profile"]).unwrap();
    assert!(measurement["read_intervals"].as_u64().unwrap() > 0);
    assert!(
        measurement["cpu_samples"].as_u64().unwrap()
            + measurement["unavailable_samples"].as_u64().unwrap()
            > 0
    );
    assert_eq!(
        measurement["sampled_source_cpu_ms"].is_number(),
        measurement["cpu_samples"].as_u64().unwrap() > 0
    );
    assert!(measurement["claim_calls"].as_u64().unwrap() > 0);
    assert_eq!(json["rows"], json!([[6]]));
    let explain = run(&[
        "sql",
        "--no-workspace",
        "-c",
        &format!("EXPLAIN ANALYZE FORMAT JSON {sql}"),
    ]);
    let profile: Value = serde_json::from_str(&explain).unwrap();
    assert_eq!(profile["metrics"]["output_rows"], "1");
}

#[tokio::test]
async fn detached_job_can_be_observed_and_read_from_another_client() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(command(&home.0), &[]);
    let run = |args: &[&str]| {
        checked_output(
            command(&home.0)
                .env("GOOSE_CONNECT", &endpoint)
                .args(args)
                .output()
                .unwrap(),
        )
    };
    let job_id = run(&["sql", "--detach", "SELECT 42 AS n /* ; */; -- done"]);
    let id = job_id.trim();
    assert!(id.starts_with("job_"));
    let wait: Value = serde_json::from_str(&run(&["job", "--no-config", "wait", id])).unwrap();
    assert_eq!(wait["state"], "SUCCEEDED");
    assert_eq!(wait["job_id"], id);
    let status: Value = serde_json::from_str(&run(&[
        "job",
        "show",
        id,
        "--no-config",
        "--connect",
        &endpoint,
    ]))
    .unwrap();
    assert_eq!(status["job_id"], id);
    let list: Value = serde_json::from_str(&run(&["job", "ls"])).unwrap();
    assert!(
        list["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|j| j["job_id"] == id)
    );
    assert_eq!(
        run(&["job", "result", id, "--format", "jsonl"]).trim(),
        r#"{"n":42}"#
    );
    let pending = run(&[
        "sql",
        "--detach",
        "SELECT SUM(a.i * b.i) FROM range(100000) a(i) CROSS JOIN range(100000) b(i)",
    ]);
    let cancelled: Value = serde_json::from_str(&run(&["job", "cancel", pending.trim()])).unwrap();
    assert_eq!(cancelled["job_id"], pending.trim());
    let mut waiter = ServerGuard(
        command(&home.0)
            .env("GOOSE_CONNECT", &endpoint)
            .args(["job", "wait", pending.trim()])
            .spawn()
            .unwrap(),
    );
    let status = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if let Some(status) = waiter.0.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("job wait did not exit within 60 seconds of cancellation");
    assert!(!status.success());
    let terminal: Value = serde_json::from_str(&run(&["job", "show", pending.trim()])).unwrap();
    assert_eq!(terminal["state"], "CANCELLED");
    // A local invocation cannot submit or inspect a remote job.
    for args in [vec!["sql", "--detach", "SELECT 1"], vec!["job", "show", id]] {
        let output = command(&home.0)
            .env("GOOSE_NO_CONFIG", "1")
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains("coordinator")
        );
    }
}

#[test]
fn detach_rejects_empty_and_multi_statement_scripts_before_submission() {
    let home = CliFixture::new();
    let path = home.0.join("queries.sql");
    for script in ["-- comment only", "SELECT ';'; SELECT 2"] {
        std::fs::write(&path, script).unwrap();
        for via_stdin in [false, true] {
            let mut cmd = command(&home.0);
            cmd.args([
                "sql",
                "--no-config",
                "--connect",
                "http://127.0.0.1:1",
                "--detach",
            ]);
            if via_stdin {
                cmd.stdin(std::fs::File::open(&path).unwrap());
            } else {
                cmd.arg("-f").arg(&path);
            }
            let output = cmd.output().unwrap();
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            let err = String::from_utf8(output.stderr).unwrap();
            assert!(
                err.contains("--detach requires exactly one SQL statement"),
                "{err}"
            );
        }
    }
}

#[tokio::test]
async fn job_result_reports_expiry_after_result_file_is_removed() {
    let home = CliFixture::new();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &["--scratch-dir", home.0.to_str().unwrap()],
    );
    let submitted = http_post_json(
        &format!("{endpoint}/api/v1/jobs"),
        &json!({"sql":"SELECT 42", "result_mode":"spill_parquet"}),
    )
    .await
    .unwrap();
    let job: Value = serde_json::from_slice(&submitted.body).unwrap();
    let id = job["job_id"].as_str().unwrap().to_string();
    let run = |op| {
        command(&home.0)
            .env("GOOSE_CONNECT", &endpoint)
            .args(["job", op, &id])
            .output()
            .unwrap()
    };
    let record: Value = serde_json::from_str(&checked_output(run("wait"))).unwrap();
    let file = Path::new(record["result_uri"].as_str().unwrap())
        .canonicalize()
        .unwrap();
    assert!(file.starts_with(home.0.canonicalize().unwrap()));
    std::fs::remove_file(file).unwrap();
    let output = run("result");
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let err = String::from_utf8(output.stderr).unwrap();
    assert!(err.contains("Job results expired"), "{err}");
}

#[tokio::test]
async fn remote_workspace_selects_operator_mount_for_durable_ddl() {
    let home = CliFixture::new();
    let warehouse = home.0.join("warehouse");
    std::fs::create_dir(&warehouse).unwrap();
    let startup = home.0.join("Goosefile");
    std::fs::write(&startup, "[defaults]\ncatalog='main'").unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[warehouse.to_str().unwrap()]);
    let output = checked_output(
        command(&home.0)
            .args([
                "sql",
                "--connect",
                &endpoint,
                "-w",
                startup.to_str().unwrap(),
                "-c",
                "CREATE TABLE seeded USING GOOSE AS SELECT 7 AS n; SELECT n FROM seeded; SELECT n FROM seeded;",
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap(),
    );
    let rows = output
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(&rows[1..], &[json!({"n":7}), json!({"n":7})]);
}

#[tokio::test]
async fn remote_sql_sends_workspace_with_each_job() {
    let home = CliFixture::new();
    let data = home.0.join("warehouse");
    std::fs::create_dir(&data).unwrap();
    std::fs::write(data.join("items.csv"), "id\n42\n").unwrap();
    let startup = home.0.join("client.toml");
    std::fs::write(
        &startup,
        r#"[auth.client_demo]
type="bearer"
token.literal="sample-value"
[catalogs.example]
type="sample"
dataset="tpch""#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[data.to_str().unwrap()]);

    let mut cli = ServerGuard(
        command(&home.0)
            .args([
                "--connect",
                &endpoint,
                "sql",
                "--format",
                "jsonl",
                "--workspace",
                startup.to_str().unwrap(),
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let sql = "use main;\nSELECT * FROM items;\nSHOW CATALOGS;\n.quit\n";
    let mut input = cli.0.stdin.take().unwrap();
    input.write_all(sql.as_bytes()).unwrap();
    drop(input);
    let mut output = String::new();
    std::io::Read::read_to_string(&mut cli.0.stdout.take().unwrap(), &mut output).unwrap();
    assert!(cli.0.wait().unwrap().success());
    let rows: Vec<Value> = output
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    assert!(rows.iter().any(|row| row == &json!({"id":42})), "{output}");
    assert!(
        rows.iter()
            .any(|row| row["name"] == "example" || row["catalog_name"] == "example"),
        "{output}"
    );
    assert!(!output.contains("sample-value"));
    let global = http_post_json(
        &format!("{endpoint}/api/v1/jobs"),
        &json!({"sql":"SHOW CATALOGS"}),
    )
    .await
    .unwrap();
    assert!(
        !result_rows(
            &format!("{endpoint}/api/v1/jobs"),
            &serde_json::from_slice(&global.body).unwrap()
        )
        .await
        .to_string()
        .contains("example")
    );
    let local = checked_output(
        command(&home.0)
            .env("GOOSE_WORKSPACE", &startup)
            .args(["sql", "-c", ".workspace show"])
            .output()
            .unwrap(),
    );
    assert!(local.contains("client_demo") && !local.contains("sample-value"));
}

async fn api(method: &str, url: &str, payload: Value, status: u16) -> Value {
    let body = (!payload.is_null()).then(|| payload.to_string());
    let reply = http_request(method, url, body.as_deref().map(str::as_bytes), &[])
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(reply.status, status, "{method} {url}: {json}");
    if let Some(tag) = json["etag"].as_str() {
        assert_eq!(reply.headers["etag"], format!(r#""{tag}""#));
    }
    json
}

#[tokio::test]
async fn serve_job_history_never_limits_admission() {
    let home = CliFixture::new();
    let args = ["--max-concurrent-jobs", "1", "--max-queued-jobs", "200"];
    let (_server, endpoint) = start_server(command(&home.0), &args);
    let jobs = format!("{endpoint}/api/v1/jobs");
    // An unattached stream holds the only execution slot until cancelled.
    let submit = async || {
        let req = json!({"sql":"SELECT 1","result_mode":"stream_arrow","wait_ms":0});
        let job = api("POST", &jobs, req, 202).await;
        format!("{jobs}/{}", job["job_id"].as_str().unwrap())
    };
    let first = submit().await;
    for count in [200, 200, 3] {
        let mut queued = Vec::new();
        for _ in 0..count {
            queued.push(submit().await);
        }
        if count == 200 {
            let body = api("POST", &jobs, json!({"sql":"SELECT 2"}), 429).await;
            assert_eq!(body["error"]["code"], "quota_exceeded", "{body}");
        }
        for url in queued {
            api("DELETE", &url, Value::Null, 200).await;
        }
    }
    let list = format!("{jobs}?limit=1");
    let total = async || api("GET", &list, Value::Null, 200).await["total_count"].take();
    assert_eq!(total().await, 403); // 2 * (1 + 200) terminal jobs plus the active stream
    api("DELETE", &first, Value::Null, 200).await;
    let done = api("GET", &format!("{first}?wait_ms=5000"), Value::Null, 200).await;
    assert_eq!(done["state"], "CANCELLED");
    assert_eq!(total().await, 402);
}

#[tokio::test]
async fn serve_workspace_switch_moves_catalog_and_watcher_together() {
    let home = CliFixture::new();
    let config = home.0.join("goose.toml");
    let select = |path: &Path| {
        let text = format!("[server]\nworkspace = '{}'\n", path.display());
        std::fs::write(&config, text).unwrap();
    };
    let spec = |name: &str| format!("[catalogs.{name}]\ntype='sample'\ndataset='market'\n");
    let a = home.0.join("ws_a.toml");
    let b = home.0.join("ws_b.toml");
    let bad = home.0.join("ws_bad.toml");
    std::fs::write(&a, spec("original")).unwrap();
    std::fs::write(&b, spec("second")).unwrap();
    std::fs::write(&bad, "[").unwrap();
    select(&a);
    let args = ["--config", config.to_str().unwrap(), "--watch"];
    let (_server, endpoint) = start_server(command(&home.0), &args);
    let reload = format!("{endpoint}/api/v1/cluster/reload");
    let jobs = format!("{endpoint}/api/v1/jobs");
    let catalogs = async || {
        let job = api("POST", &jobs, json!({"sql":"SHOW CATALOGS"}), 200).await;
        result_rows(&jobs, &job).await
    };
    let has = |rows: &Value, name: &str| rows.as_array().unwrap().iter().any(|r| r[0] == name);
    assert!(has(&catalogs().await, "original"));
    api(
        "GET",
        &format!("{endpoint}/api/v1/workspace"),
        Value::Null,
        404,
    )
    .await;

    select(&b);
    api("POST", &reload, json!({}), 200).await;
    assert!(has(&catalogs().await, "second"));

    select(&bad);
    api("POST", &reload, json!({}), 400).await;
    assert!(has(&catalogs().await, "second"));

    std::fs::write(&b, spec("watched_b")).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = catalogs().await;
            if has(&rows, "watched_b") {
                break;
            }
            assert!(has(&rows, "second"));
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn serve_applies_workspace_limits_across_reload() {
    let home = CliFixture::new();
    let path = home.0.join("Goosefile.toml");
    let configure = |limits: &str| {
        let spec = format!("[limits]\n{limits}\n[tables.t]\nuri = 'data.csv'");
        std::fs::write(&path, spec).unwrap();
    };
    std::fs::write(home.0.join("data.csv"), "n\n1\n2\n").unwrap();
    configure("max_scan = '1B'");
    let (_server, endpoint) = start_server(command(&home.0), &["-w", path.to_str().unwrap()]);
    let url = format!("{endpoint}/api/v1/query");
    let query = json!({"sql":"SELECT n FROM t ORDER BY n","limits":{"max_scan_bytes":10000000}});
    let reload = async |limits: &str| {
        configure(limits);
        let url = format!("{endpoint}/api/v1/cluster/reload");
        let reply = http_post_json(&url, &json!({})).await.unwrap();
        assert_eq!(
            reply.status,
            200,
            "{}",
            String::from_utf8_lossy(&reply.body)
        );
    };
    let error = async |payload: &Value| {
        let reply = http_post_json(&url, payload).await.unwrap();
        let body: Value = serde_json::from_slice(&reply.body).unwrap();
        body["error"]["code"].clone()
    };
    assert_eq!(error(&query).await, "quota_exceeded");
    reload("memory = '1B'").await;
    assert_eq!(error(&query).await, "memory_limit_exceeded");
    reload("timeout = '1ms'").await;
    let slow = json!({"sql":"SELECT sum(i % 13) FROM generate_series(1,10000000) AS t(i)"});
    let job = http_post_json(&format!("{endpoint}/api/v1/jobs"), &slow)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&job.body).unwrap();
    assert_eq!(body["error_code"], "timeout", "{body}");
    reload("max_scan = '1MiB'").await;
    let allowed = http_post_json(&url, &query).await.unwrap();
    assert_eq!(
        allowed.status,
        200,
        "{}",
        String::from_utf8_lossy(&allowed.body)
    );
}

#[cfg(unix)]
fn signal(child: &ServerGuard, signal: &str) {
    assert!(
        Command::new("kill")
            .args([signal, &child.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
}

#[cfg(unix)]
fn write_file_atomically(path: &Path, content: &str) {
    let tmp = path.with_extension("toml.tmp");
    std::fs::write(&tmp, content).unwrap();
    std::fs::rename(&tmp, path).unwrap();
}

#[cfg(unix)]
fn wait_for_log(logs: &std::sync::mpsc::Receiver<String>, needle: &str, timeout: Duration) {
    let clock = goose_ir::GlobalContext::current();
    let deadline_ns = clock
        .monotonic_ns()
        .saturating_add(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX));
    let mut seen = Vec::new();
    loop {
        let remaining_ns = deadline_ns.saturating_sub(clock.monotonic_ns());
        if remaining_ns == 0 {
            break;
        }
        match logs.recv_timeout(Duration::from_nanos(remaining_ns)) {
            Ok(line) => {
                if line.contains(needle) {
                    return;
                }
                seen.push(line);
            }
            Err(_) => break,
        }
    }
    panic!(
        "Timed out waiting for server log containing {needle:?}; saw:\n{}",
        seen.join("\n")
    );
}

#[cfg(unix)]
#[tokio::test]
async fn server_reloads_workspace_atomically_and_allows_a_fresh_confined_database() {
    let home = CliFixture::new();
    let data = home.0.join("fresh_db");
    std::fs::create_dir(&data).unwrap();
    let init = home.0.join("initial.toml");
    let bootstrap = |name| {
        format!(
            r#"[defaults]
catalog="db"
[catalogs.db]
type="directory"
uri='{}'
read_only=false
[catalogs.{name}]
type="sample"
dataset="market""#,
            data.display()
        )
    };
    write_file_atomically(&init, &bootstrap("original"));
    let (server, endpoint, logs) =
        start_server_with_logs(command(&home.0), &["-w", init.to_str().unwrap()]);
    let query = format!("{endpoint}/api/v1/jobs");
    let response = http_post_json(
        &query,
        &json!({"sql":"CREATE TABLE items USING GOOSE AS SELECT 42 AS id"}),
    )
    .await
    .unwrap();
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    let response = http_post_json(&query, &json!({"sql":"SELECT id FROM items"}))
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result_rows(&query, &body).await[0][0], 42);

    // Swap in an invalid workspace atomically and wait for SIGHUP rejection to complete before
    // replacing the file, avoiding both truncated reads and coalesced signals.
    write_file_atomically(&init, "[defaults]\ncatalog='missing'");
    signal(&server, "-HUP");
    wait_for_log(
        &logs,
        "Configuration reload (sighup) rejected",
        Duration::from_secs(5),
    );
    let response = http_post_json(&query, &json!({"sql":"SELECT id FROM items"}))
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    let body: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(result_rows(&query, &body).await[0][0], 42);

    // Atomically replace with the new workspace and verify concurrent `SHOW CATALOGS` queries
    // only ever see either the complete old or complete new generation (never an empty gap).
    write_file_atomically(&init, &bootstrap("reloaded"));
    let stop_reader = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_stop = std::sync::Arc::clone(&stop_reader);
    let reader_query = query.clone();
    let concurrent_reader = tokio::spawn(async move {
        while !reader_stop.load(std::sync::atomic::Ordering::Acquire) {
            let response = http_post_json(&reader_query, &json!({"sql":"SHOW CATALOGS"}))
                .await
                .unwrap();
            assert_eq!(response.status, 200);
            let body: Value = serde_json::from_slice(&response.body).unwrap();
            let page = result_rows(&reader_query, &body).await;
            let rows = page.as_array().unwrap();
            let has_old = rows.iter().any(|r| r[0] == "original");
            let has_new = rows.iter().any(|r| r[0] == "reloaded");
            assert!(
                has_old ^ has_new,
                "SHOW CATALOGS must observe exactly one atomic generation, got: {page}"
            );
        }
    });

    signal(&server, "-HUP");
    let mut published = false;
    for _ in 0..100 {
        let response = http_post_json(&query, &json!({"sql":"SHOW CATALOGS"}))
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&response.body).unwrap();
        let page = result_rows(&query, &body).await;
        let rows = page.as_array().unwrap();
        if rows.iter().any(|r| r[0] == "reloaded") {
            assert!(
                !rows.iter().any(|r| r[0] == "original"),
                "reloaded generation must not mix old and new catalogs: {page}"
            );
            published = true;
            break;
        }
        assert!(
            rows.iter().any(|r| r[0] == "original"),
            "expected original catalog before reload completes, got: {page}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop_reader.store(true, std::sync::atomic::Ordering::Release);
    concurrent_reader.await.unwrap();
    assert!(published, "Reload did not publish the new startup context");
    wait_for_log(
        &logs,
        "\"event\":\"configuration_reloaded\"",
        Duration::from_secs(5),
    );
}

#[cfg(unix)]
#[tokio::test]
async fn control_c_cancels_remote_sql_job() {
    let home = CliFixture::new();
    let data = home.0.join("warehouse");
    std::fs::create_dir(&data).unwrap();
    let csv = "n\n".to_owned() + &(1..=700).map(|i| format!("{i}\n")).collect::<String>();
    std::fs::write(data.join("numbers.csv"), csv).unwrap();
    let (_server, endpoint) = start_server(command(&home.0), &[data.to_str().unwrap()]);
    let sql =
        "SELECT SUM(a.n * b.n * c.n) FROM numbers a CROSS JOIN numbers b CROSS JOIN numbers c";
    let mut cli = ServerGuard(
        command(&home.0)
            .args(["sql", "--connect", &endpoint, "-c", sql])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut id = None;
    for _ in 0..100 {
        let jobs = http_request(
            "GET",
            &format!("{endpoint}/api/v1/jobs?state=running"),
            None,
            &[],
        )
        .await
        .unwrap();
        let jobs: Value = serde_json::from_slice(&jobs.body).unwrap();
        id = jobs["jobs"]
            .as_array()
            .unwrap()
            .iter()
            .find(|job| job["sql"] == sql)
            .and_then(|job| job["job_id"].as_str())
            .map(str::to_owned);
        if id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let id = id.expect("Remote execution never entered running state");
    signal(&cli, "-INT");
    assert_eq!(cli.0.wait().unwrap().code(), Some(130));
    let result = http_request(
        "GET",
        &format!("{endpoint}/api/v1/jobs/{id}?wait_ms=2000"),
        None,
        &[],
    )
    .await
    .unwrap();
    let result: Value = serde_json::from_slice(&result.body).unwrap();
    assert_eq!(result["state"], "CANCELLED");
}

#[tokio::test]
async fn remote_temp_mutations_fail_and_local_temp_tables_work() {
    let fixture = CliFixture::new();
    let (_server, endpoint) = start_server(command(&fixture.0), &[]);
    for sql in [
        "CREATE TEMP TABLE t AS SELECT 1",
        "CREATE OR REPLACE TEMPORARY TABLE t (n BIGINT)",
        "DROP TEMP TABLE IF EXISTS t",
        "CALL load_sample('tpch')",
        "EXPLAIN ANALYZE CREATE TEMP TABLE t AS SELECT 1",
        "CALL load_sample('tpch',sf=0,temp=true)",
        "CALL load_sample('telemetry',sf=0,format='memory')",
    ] {
        let output = command(&fixture.0)
            .args(["sql", "--connect", &endpoint, "-c", sql])
            .output()
            .unwrap();
        assert!(!output.status.success(), "{sql}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("Stateless"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let local = checked_output(
        command(&fixture.0)
            .args([
                "sql",
                "-c",
                "CREATE TEMP TABLE t AS SELECT 1 AS n; SELECT n FROM t",
                "--format",
                "jsonl",
            ])
            .output()
            .unwrap(),
    );
    assert!(local.contains(r#""n":1"#));
}

#[test]
fn remote_sql_loads_only_an_explicit_workspace() {
    let home = CliFixture::new();
    std::fs::write(
        home.0.join("Goosefile"),
        r#"[catalogs.work]
type="directory"
uri="./app_dir"
read_only=false"#,
    )
    .unwrap();
    let mut server = command(&home.0);
    server.current_dir(&home.0);
    let (_server, endpoint) = start_server(server, &[]);
    for via_env in [false, true] {
        let mut remote = command(&home.0);
        remote.current_dir(&home.0);
        if via_env {
            remote.env("GOOSE_CONNECT", &endpoint);
        } else {
            remote.args(["--connect", &endpoint]);
        }
        checked_output(remote.arg("SHOW CATALOGS").output().unwrap());
    }
    for via_env in [false, true] {
        let mut remote = command(&home.0);
        remote.current_dir(&home.0).args(["--connect", &endpoint]);
        if via_env {
            remote.env("GOOSE_WORKSPACE", "./Goosefile");
        } else {
            remote.args(["-w", "./Goosefile"]);
        }
        let output = remote.arg("SHOW CATALOGS").output().unwrap();
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.to_lowercase().contains("local"), "{error}");
    }
    let banner = command(&home.0)
        .current_dir(&home.0)
        .args(["serve", "--listen", "127.0.0.1:0", "--idle-exit", "1"])
        .output()
        .unwrap();
    assert!(banner.status.success());
    assert!(
        String::from_utf8_lossy(&banner.stderr)
            .contains("Workspace Hint     : ./Goosefile detected (pass -w Goosefile to load it)")
    );
}

#[tokio::test]
async fn serve_writes_to_shared_targets_with_a_worker_in_a_different_directory() {
    let project = CliFixture::new();
    let coordinator = project.0.join("coordinator");
    let config = coordinator.join("config");
    let worker = project.0.join("worker");
    std::fs::create_dir_all(config.join("store")).unwrap();
    std::fs::create_dir(&worker).unwrap();
    std::fs::write(
        config.join("Goosefile"),
        "[catalogs.db]\ntype='directory'\nuri='./store'\nread_only=false\n[defaults]\ncatalog='db'",
    )
    .unwrap();
    let input = project.0.join("input.jsonl");
    std::fs::write(&input, "{\"id\":7}\n{\"id\":9}\n").unwrap();

    let mut serve = command(&project.0);
    serve.current_dir(&coordinator);
    let (_server, endpoint) = start_server(
        serve,
        &[
            "-w",
            "config/Goosefile",
            "--scale-out-threshold",
            "1",
            "--allow-local-paths",
            "--threads",
            "2",
        ],
    );
    let _worker = ServerGuard(
        command(&project.0)
            .current_dir(&worker)
            .args([
                "worker",
                "--join",
                &endpoint,
                "--id",
                "project-worker",
                "--allow-local-paths",
                "--threads",
                "2",
            ])
            .spawn()
            .unwrap(),
    );
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let reply = http_request("GET", &format!("{endpoint}/api/v1/cluster"), None, &[])
                .await
                .unwrap();
            let cluster: Value = serde_json::from_slice(&reply.body).unwrap();
            if cluster["metrics"]["healthy_workers"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker did not join");

    let optimize_target = coordinator.join("relative_iceberg");
    checked_output(
        command(&project.0)
            .current_dir(&coordinator)
            .args([
                "-c",
                &format!(
                    "CREATE TABLE preserved USING ICEBERG LOCATION '{}' AS SELECT 42 AS id",
                    optimize_target.display()
                ),
            ])
            .output()
            .unwrap(),
    );
    let jobs = format!("{endpoint}/api/v1/jobs");
    for sql in [
        "COPY (SELECT 1 AS n) TO 'memory://out.parquet' WITH (FORMAT PARQUET)",
        "CALL load_sample('tpch', sf = 0.01, table = 'region', location = './dbgen.goose')",
        "CALL load_sample('telemetry', sf = 0.01, table = 'users', location = './sample.goose')",
        "OPTIMIZE TABLE './relative_iceberg'",
        "COPY (SELECT 1 AS id) TO './new-rel.goose' WITH (FORMAT GOOSE)",
        "CREATE TABLE new_rel (id BIGINT) LOCATION './schema-rel.goose'",
    ] {
        let response = http_post_json(&jobs, &json!({"sql":sql, "wait_ms":0}))
            .await
            .unwrap();
        let error: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 400, "{error}");
        assert_eq!(error["error"]["code"], "invalid_sql");
        assert!(
            error["error"]["message"]
                .as_str()
                .unwrap()
                .contains("absolute shared path"),
            "{error}"
        );
    }

    let response = http_request("GET", &jobs, None, &[]).await.unwrap();
    assert_eq!(response.status, 200);
    let queue: Value = serde_json::from_slice(&response.body).unwrap();
    assert_eq!(queue["total_count"], 0, "{queue}");

    let query = |sql: &str| {
        let out = command(&project.0)
            .args(["--connect", &endpoint, "--format", "json", sql])
            .output()
            .unwrap();
        serde_json::from_str::<Value>(&checked_output(out)).unwrap()
    };
    let source = format!("SELECT id FROM read_jsonl('{}')", input.display());
    let shared = coordinator.join("shared.goose");
    let copied = query(&format!(
        "COPY ({source}) TO '{}' WITH (FORMAT GOOSE)",
        shared.display()
    ));
    assert_eq!(copied["routing_mode"], "DistributedCluster", "{copied}");
    assert_eq!(copied["sink_summary"]["rows_written"], 2);
    assert_eq!(
        query(&format!(
            "SELECT id FROM '{}' ORDER BY id",
            shared.display()
        ))["rows"],
        json!([[7], [9]])
    );
    let created = query(&format!("CREATE TABLE events USING GOOSE AS {source}"));
    assert_eq!(created["routing_mode"], "DistributedCluster", "{created}");
    assert_eq!(
        query("SELECT id FROM events ORDER BY id")["rows"],
        json!([[7], [9]])
    );
    assert!(config.join("store").join("events").is_dir());
    for dir in [&coordinator, &worker] {
        for name in [
            "new-rel.goose",
            "schema-rel.goose",
            "store.goose",
            "dbgen.goose",
            "sample.goose",
            "memory:",
        ] {
            assert!(
                !dir.join(name).exists(),
                "unexpected target in {dir:?}: {name}"
            );
        }
    }
}

#[tokio::test]
async fn authenticated_jobs_use_worker_memory_unless_a_caller_or_job_ceiling_applies() {
    let fixture = CliFixture::new();
    let input = fixture.0.join("stage-input.jsonl");
    std::fs::write(&input, "{\"id\":7}\n{\"id\":9}\n").unwrap();
    let key = fixture.0.join("cluster-key");
    std::fs::write(&key, "stage-rpc-fixture").unwrap();
    let config = fixture.0.join("server.toml");
    std::fs::write(
        &config,
        r#"
[[auth.tokens]]
subject = "reader"
tenant = "team"
token = "stage-reader-fixture"
scopes = ["query:read","cluster:admin"]
quota = { max_concurrency = 2 }
[[auth.tokens]]
subject = "limited-reader"
tenant = "team"
token = "limited-reader-fixture"
scopes = ["query:read"]
quota = { max_memory = "640MiB" }
"#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        command(&fixture.0),
        &[
            "--config",
            config.to_str().unwrap(),
            "--cluster-token-file",
            key.to_str().unwrap(),
            "--memory-limit",
            "128MiB",
            // The repeated query must reach the worker each time.
            "--result-cache-bytes",
            "0",
            "--scale-out-threshold",
            "1B",
            "--allow-local-paths",
            "--threads",
            "1",
        ],
    );
    let _worker = ServerGuard(
        command(&fixture.0)
            .args([
                "worker",
                "--join",
                &endpoint,
                "--cluster-token-file",
                key.to_str().unwrap(),
                "--allow-local-paths",
                "--threads",
                "1",
                "--id",
                "budget-worker",
                "--memory-limit",
                "1280MiB",
            ])
            .spawn()
            .unwrap(),
    );
    let jobs = format!("{endpoint}/api/v1/jobs");
    let cluster = format!("{endpoint}/api/v1/cluster");
    let reader = ("Authorization", "Bearer stage-reader-fixture");
    let limited = ("Authorization", "Bearer limited-reader-fixture");
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let reply = http_request("GET", &cluster, None, &[reader])
                .await
                .unwrap();
            assert_eq!(reply.status, 200);
            let body: Value = serde_json::from_slice(&reply.body).unwrap();
            if body["metrics"]["healthy_workers"] == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("worker did not join");
    let sql = format!(
        "SELECT id FROM read_jsonl('{}') ORDER BY id",
        input.display()
    );
    const MIB: u64 = 1024 * 1024;
    for (caller, limit, dispatched, effective) in [
        (reader, None, None, 1280),
        (limited, None, Some(640), 640),
        (reader, Some(384), Some(384), 384),
    ] {
        let mut body = json!({"sql":sql, "wait_ms":10000});
        if let Some(mib) = limit {
            body["limits"] = json!({"memory_limit": mib * MIB});
        }
        let bytes = serde_json::to_vec(&body).unwrap();
        let response = http_request(
            "POST",
            &jobs,
            Some(&bytes),
            &[caller, ("Content-Type", "application/json")],
        )
        .await
        .unwrap();
        let record: Value = serde_json::from_slice(&response.body).unwrap();
        assert_eq!(response.status, 200, "{record}");
        assert_eq!(record["routing_mode"], "DistributedCluster", "{record}");
        let stages = record["profile"]["stage_memory"].as_array().unwrap();
        assert!(!stages.is_empty());
        for stage in stages {
            assert_eq!(
                stage["dispatched_bytes"],
                json!(dispatched.map(|n| n * MIB))
            );
            assert_eq!(stage["effective_bytes"], json!([effective * MIB]));
        }
        let id = record["job_id"].as_str().unwrap();
        let result = http_request(
            "GET",
            &format!("{jobs}/{id}/results"),
            None,
            &[caller, ("Accept", "application/json")],
        )
        .await
        .unwrap();
        let data: Value = serde_json::from_slice(&result.body).unwrap();
        assert_eq!(data["rows"], json!([[7], [9]]));
    }
}

#[test]
fn flock_profiles_and_client_rejects_removed_size_flags() {
    let home = CliFixture::new();
    let run = |args: &[&str]| {
        command(&home.0)
            .env_remove("GOOSE_CONNECT")
            .current_dir(&home.0)
            .args(args)
            .output()
            .unwrap()
    };
    let details: Value = serde_json::from_str(&checked_output(run(&[
        "flock",
        "profiles",
        "--format",
        "json",
        "--threads",
        "1",
        "--memory-limit",
        "128MiB",
    ])))
    .unwrap();
    assert_eq!(details["resolved"]["threads"], 1);
    assert_eq!(details["resolved"]["memory_bytes"], 128 << 20);
    assert_eq!(details["resolved"]["workers"], 0);
    assert!(!details["profiles"].as_array().unwrap().is_empty());

    // Client SQL commands must not accept sizing flags; capacity belongs to Flock management.
    for options in [
        &["--size", "XS", "SELECT 1"][..],
        &["--max-nodes", "2", "SELECT 1"],
        &["flock", "profiles", "--node-size", "unknown"],
        &["flock", "profiles", "--profile", "small"],
        &["flock", "profiles", "--min-workers", "1"],
        &["flock", "profiles", "--max-workers", "1"],
    ] {
        assert!(!run(options).status.success(), "{options:?}");
    }
}

#[test]
fn managed_local_flock_supports_join_detach_preview_inputs_and_leave() {
    let home = CliFixture::new();
    let run = |args: &[&str]| {
        command(&home.0)
            .env_remove("GOOSE_CONNECT")
            .current_dir(&home.0)
            .args(args)
            .output()
            .unwrap()
    };
    let started: Value = serde_json::from_str(&checked_output(run(&[
        "flock",
        "up",
        "analytics-pool",
        "--threads",
        "1",
        "--memory-limit",
        "128MiB",
        "--idle-exit",
        "30s",
        "--format",
        "json",
    ])))
    .unwrap();
    let coordinator_id = started["coordinator_id"].as_str().unwrap().to_owned();
    assert_eq!(started["name"], "analytics-pool");
    assert_eq!(started["state"], "Running");
    assert_eq!(started["threads"], 1);
    assert_eq!(started["memory_bytes"], 128 << 20);
    assert_eq!(started["workers"], 0);

    let listed: Value =
        serde_json::from_str(&checked_output(run(&["flock", "ls", "--format", "json"]))).unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 1);
    assert_eq!(listed[0]["name"], "analytics-pool");

    let status: Value = serde_json::from_str(&checked_output(run(&[
        "flock",
        "status",
        "analytics-pool",
        "--format",
        "json",
    ])))
    .unwrap();
    assert_eq!(status["coordinator_id"], coordinator_id);
    assert_eq!(status["workers"], 0);
    assert_eq!(status["configured_workers"], 0);

    // EXPLAIN PLACEMENT works cleanly when targeting a Flock directly.
    let explain: Value = serde_json::from_str(&checked_output(run(&[
        "--connect",
        "flock://analytics-pool",
        "EXPLAIN PLACEMENT SELECT 1",
    ])))
    .unwrap();
    let flock_endpoint = explain["endpoint"].as_str().unwrap().to_owned();
    assert!(flock_endpoint.starts_with("http://"), "{explain}");

    // Self-contained Goosefile remote catalog routes directly via endpoint without config.toml.
    let client_ws = home.0.join("client.toml");
    std::fs::write(
        &client_ws,
        format!("[catalogs.lake]\ntype='remote'\nendpoint='{flock_endpoint}'\n"),
    )
    .unwrap();
    let ws_out = checked_output(run(&[
        "-w",
        client_ws.to_str().unwrap(),
        "EXPLAIN PLACEMENT SELECT * FROM lake.items",
    ]));
    assert!(ws_out.contains(&flock_endpoint), "{ws_out}");

    std::fs::write(
        &client_ws,
        format!("[catalogs.lake]\ntype='remote'\nendpoint='{flock_endpoint}'\nread_only=false\n"),
    )
    .unwrap();
    let placement = checked_output(run(&[
        "-w",
        client_ws.to_str().unwrap(),
        "EXPLAIN PLACEMENT CREATE TABLE lake.items AS SELECT 1 AS id",
    ]));
    assert!(placement.contains(&flock_endpoint), "{placement}");

    // Join the Flock with --connect flock://..., detach with --format json, preview a bounded page,
    // verify compact job show, coordinator affinity rejection, and remote chaining via --input.
    let detached: Value = serde_json::from_str(&checked_output(run(&[
        "--connect",
        "flock://analytics-pool",
        "--detach",
        "--format",
        "json",
        "SELECT x, x * 2 AS doubled FROM range(0, 20) t(x) ORDER BY x",
    ])))
    .unwrap();
    let job_id = detached["job_id"].as_str().unwrap().to_string();
    let job_ref = detached["ref"].as_str().unwrap().to_string();
    assert_eq!(job_ref, format!("flock://analytics-pool:{job_id}"));
    assert_eq!(detached["coordinator_id"], coordinator_id);

    // Passing the qualified flock://<name>:<job_id> ref verbatim to `goose job result` works
    // without repeating --connect.
    let result_by_ref = checked_output(run(&["job", "result", &job_ref, "--format", "jsonl"]));
    let result_rows: Vec<Value> = result_by_ref
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(result_rows.len(), 20);
    assert_eq!(result_rows[0], json!({"x": 0, "doubled": 0}));
    assert_eq!(result_rows[19], json!({"x": 19, "doubled": 38}));

    // Compact `goose job wait` omits bulky plans/profiles by default.
    let compact_wait: Value = serde_json::from_str(&checked_output(run(&[
        "job",
        "--connect",
        "flock://analytics-pool",
        "--coordinator-id",
        &coordinator_id,
        "wait",
        &job_id,
    ])))
    .unwrap();
    assert!(compact_wait.get("logical_plan").is_none());
    assert!(compact_wait.get("profile").is_none());

    // JSON result pagination includes offset, limit, total_job_rows, has_more.
    let preview_json: Value = serde_json::from_str(&checked_output(run(&[
        "job",
        "--connect",
        "flock://analytics-pool",
        "--coordinator-id",
        &coordinator_id,
        "result",
        &job_id,
        "--offset",
        "2",
        "--limit",
        "3",
        "--format",
        "json",
    ])))
    .unwrap();
    assert_eq!(preview_json["offset"], 2);
    assert_eq!(preview_json["limit"], 3);
    assert_eq!(preview_json["returned_rows"], 3);
    assert_eq!(preview_json["total_job_rows"], 20);
    assert_eq!(preview_json["has_more"], true);
    assert_eq!(preview_json["rows"].as_array().unwrap().len(), 3);

    // Wrong coordinator ID must be rejected cleanly with HTTP 409 details.
    let bad = run(&[
        "job",
        "--connect",
        "flock://analytics-pool",
        "--coordinator-id",
        "wrong-coordinator",
        "show",
        &job_id,
    ]);
    assert!(!bad.status.success());

    let input_arg = format!("prior={job_id}");
    let followup_out = checked_output(run(&[
        "--connect",
        "flock://analytics-pool",
        "--input",
        &input_arg,
        "--coordinator-id",
        &coordinator_id,
        "--format",
        "jsonl",
        "SELECT count(*) AS n, sum(doubled) AS total FROM prior",
    ]));
    let followup: Value = serde_json::from_str(followup_out.trim()).unwrap();
    assert_eq!(followup, json!({"n": 20, "total": 380}));

    let stopped: Value = serde_json::from_str(&checked_output(run(&[
        "flock",
        "down",
        "analytics-pool",
        "--format",
        "json",
    ])))
    .unwrap();
    assert_eq!(stopped["state"], "Stopped");
    let after: Value =
        serde_json::from_str(&checked_output(run(&["flock", "ls", "--format", "json"]))).unwrap();
    assert_eq!(after.as_array().unwrap().len(), 0);
}

#[cfg(unix)]
#[tokio::test]
async fn sighup_rotates_client_and_cluster_token_files() {
    let home = CliFixture::new();
    let client = home.0.join("client");
    let cluster = home.0.join("cluster");
    std::fs::write(&client, "client-old").unwrap();
    std::fs::write(&cluster, "worker-old").unwrap();
    let (server, endpoint) = start_server(
        command(&home.0),
        &[
            "--token-file",
            client.to_str().unwrap(),
            "--cluster-token-file",
            cluster.to_str().unwrap(),
        ],
    );
    let status = async |path: &str, token: &str| {
        let header = format!("Bearer {token}");
        http_request(
            "GET",
            &format!("{endpoint}/api/v1/{path}"),
            None,
            &[("Authorization", &header)],
        )
        .await
        .unwrap()
        .status
    };
    let worker = "internal/worker/bootstrap";
    assert_eq!(status("cluster", "client-old").await, 200);
    assert_eq!(status(worker, "worker-new").await, 401);
    std::fs::write(
        &client,
        "client-new
",
    )
    .unwrap();
    std::fs::write(
        &cluster,
        "worker-new
# retiring
worker-old
",
    )
    .unwrap();
    signal(&server, "-HUP");
    for _ in 0..100 {
        if status("cluster", "client-new").await == 200 {
            assert_eq!(status("cluster", "client-old").await, 401);
            assert_eq!(status(worker, "worker-old").await, 200);
            assert_eq!(status(worker, "worker-new").await, 200);
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("SIGHUP did not publish the rotated credentials");
}

#[tokio::test]
async fn reload_publishes_workspace_and_both_credential_sets_together() {
    let home = CliFixture::new();
    let config = home.0.join("server.toml");
    let workspace = home.0.join("Goosefile");
    let primary = home.0.join("primary");
    let secondary = home.0.join("secondary");
    let settings = |key: &str, files: &str| {
        format!(
            r#"
[auth]
cluster_token_files = {files}
[[auth.tokens]]
token = "{key}"
subject = "ops"
tenant = "team"
scopes = ["query:read","query:write","workspace:override","notebook:read","notebook:write","cluster:admin"]
"#
        )
    };
    std::fs::write(&config, settings("client-a", r#"["primary"]"#)).unwrap();
    std::fs::write(&primary, "worker-a\n").unwrap();
    std::fs::write(
        &workspace,
        r#"[catalogs.original]
type="sample"
dataset="market""#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        command(&home.0),
        &[
            "--config",
            config.to_str().unwrap(),
            "-w",
            workspace.to_str().unwrap(),
        ],
    );
    let reload = format!("{endpoint}/api/v1/cluster/reload");
    let query_url = format!("{endpoint}/api/v1/query");
    let retired_tables = format!("{endpoint}/api/v1/tables");
    let bootstrap = format!("{endpoint}/api/v1/internal/worker/bootstrap");
    let client_a = [("Authorization", "Bearer client-a")];
    let client_b = [("Authorization", "Bearer client-b")];
    let client_a_json = [
        ("Authorization", "Bearer client-a"),
        ("Content-Type", "application/json"),
    ];
    let client_b_json = [
        ("Authorization", "Bearer client-b"),
        ("Content-Type", "application/json"),
    ];
    let catalogs_query = br#"{"sql":"SELECT catalog_name FROM system.catalogs ORDER BY catalog_name","ephemeral":true}"#;
    let worker_a = [("Authorization", "Bearer worker-a")];
    let worker_b = [("Authorization", "Bearer worker-b")];
    std::fs::write(&config, settings("client-b", r#"["primary","secondary"]"#)).unwrap();
    std::fs::write(&primary, "# primary\r\n\r\nworker-b\r\nworker-a\r\n").unwrap();
    std::fs::write(&secondary, "invalid credential").unwrap();
    std::fs::write(
        &workspace,
        r#"[catalogs.updated]
type="sample"
dataset="market""#,
    )
    .unwrap();
    assert_eq!(
        http_request("POST", &reload, None, &client_a)
            .await
            .unwrap()
            .status,
        400
    );
    std::fs::write(&secondary, "worker-c").unwrap();
    let valid = settings("client-b", r#"["primary","secondary"]"#);
    std::fs::write(&config, valid.replace("query:read", "unknown:scope")).unwrap();
    let bad_scope = http_request("POST", &reload, None, &client_a)
        .await
        .unwrap();
    assert_eq!(bad_scope.status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&bad_scope.body).unwrap()["error"]["code"],
        "invalid_request"
    );
    std::fs::write(&config, valid).unwrap();
    std::fs::write(&workspace, "[defaults]\ncatalog='missing'").unwrap();
    let bad_ws = http_request("POST", &reload, None, &client_a)
        .await
        .unwrap();
    assert_eq!(bad_ws.status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&bad_ws.body).unwrap()["error"]["code"],
        "invalid_request"
    );
    assert_eq!(
        http_request("GET", &retired_tables, None, &client_a)
            .await
            .unwrap()
            .status,
        404
    );
    let old = http_request("POST", &query_url, Some(catalogs_query), &client_a_json)
        .await
        .unwrap();
    assert_eq!(old.status, 200);
    assert!(
        serde_json::from_slice::<Value>(&old.body).unwrap()["rows"]
            .as_array()
            .unwrap()
            .contains(&json!(["original"]))
    );
    assert_eq!(
        http_request("POST", &query_url, Some(catalogs_query), &client_b_json)
            .await
            .unwrap()
            .status,
        401
    );
    assert_eq!(
        http_request("GET", &bootstrap, None, &worker_b)
            .await
            .unwrap()
            .status,
        401
    );

    std::fs::write(
        &workspace,
        r#"[catalogs.updated]
type="sample"
dataset="market""#,
    )
    .unwrap();
    let bad_body = http_request("POST", &reload, Some(br#"{"unexpected":true}"#), &client_a)
        .await
        .unwrap();
    assert_eq!(bad_body.status, 400);
    assert_eq!(
        serde_json::from_slice::<Value>(&bad_body.body).unwrap()["error"]["code"],
        "invalid_request"
    );
    let response = http_request("POST", &reload, Some(b"{}"), &client_a)
        .await
        .unwrap();
    assert_eq!(response.status, 200);
    assert_eq!(
        serde_json::from_slice::<Value>(&response.body).unwrap(),
        json!({"reloaded":true,"mounts":1,"static_tokens":1,"cluster_tokens":3})
    );
    assert_eq!(
        http_request("POST", &query_url, Some(catalogs_query), &client_a_json)
            .await
            .unwrap()
            .status,
        401
    );
    let current = http_request("POST", &query_url, Some(catalogs_query), &client_b_json)
        .await
        .unwrap();
    assert_eq!(current.status, 200);
    assert!(
        serde_json::from_slice::<Value>(&current.body).unwrap()["rows"]
            .as_array()
            .unwrap()
            .contains(&json!(["updated"]))
    );
    for headers in [
        &worker_a,
        &worker_b,
        &[("Authorization", "Bearer worker-c")],
    ] {
        assert_eq!(
            http_request("GET", &bootstrap, None, headers)
                .await
                .unwrap()
                .status,
            200
        );
    }
    std::fs::write(&primary, "worker-b").unwrap();
    std::fs::write(&config, settings("client-b", r#"["primary"]"#)).unwrap();
    assert_eq!(
        http_request("POST", &reload, None, &client_b)
            .await
            .unwrap()
            .status,
        200
    );
    assert_eq!(
        http_request("GET", &bootstrap, None, &worker_a)
            .await
            .unwrap()
            .status,
        401
    );
    assert_eq!(
        http_request("GET", &bootstrap, None, &worker_b)
            .await
            .unwrap()
            .status,
        200
    );
}

#[tokio::test]
async fn job_references_route_follow_up_queries_and_cache_results_locally() {
    let home = CliFixture::new();
    let (server, endpoint) = start_server(command(&home.0), &[]);
    let config = home.0.join("client.toml");
    std::fs::write(
        &config,
        format!("[connection.sg]\nendpoint = \"{endpoint}\"\n"),
    )
    .unwrap();
    let config = config.to_str().unwrap();
    let run = |args: &[&str]| {
        checked_output(
            command(&home.0)
                .current_dir(&home.0)
                .args(args)
                .output()
                .unwrap(),
        )
    };
    let printed = run(&[
        "sql",
        "--config",
        config,
        "--connect",
        "sg",
        "--detach",
        "--tag",
        "answer",
        "SELECT 42 AS n",
    ]);
    let reference = printed.trim();
    let id = reference.strip_prefix("sg:").expect(reference);
    assert!(id.starts_with("job_"));
    let history = std::fs::read_to_string(home.0.join(".cache/goose/recent_jobs.jsonl")).unwrap();
    let entry: Value = serde_json::from_str(history.lines().last().unwrap()).unwrap();
    assert_eq!(entry["job_id"], id);
    assert_eq!(entry["compute"], "sg");
    assert_eq!(entry["tag"], "answer");
    assert!(!history.contains("SELECT"));

    // The reference carries the connection, so no --connect is needed.
    let wait: Value =
        serde_json::from_str(&run(&["job", "--config", config, "wait", reference])).unwrap();
    assert_eq!(wait["state"], "SUCCEEDED");
    assert_eq!(
        run(&[
            "job", "--config", config, "result", "@answer", "--format", "jsonl"
        ])
        .trim(),
        r#"{"n":42}"#
    );
    assert_eq!(
        run(&[
            "sql",
            "--config",
            config,
            "--connect",
            "sg",
            "--input",
            "prior=@last",
            "--format",
            "jsonl",
            "SELECT n + 1 AS m FROM prior",
        ])
        .trim(),
        r#"{"m":43}"#
    );
    assert_eq!(
        run(&[
            "sql",
            "--config",
            config,
            "--connect",
            "sg",
            "--input",
            "prior=@answer",
            "--format",
            "jsonl",
            "SELECT n * 2 AS d FROM prior",
        ])
        .trim(),
        r#"{"d":84}"#
    );

    // A reference to another connection is rejected rather than silently rerouted.
    let output = command(&home.0)
        .args([
            "job",
            "--config",
            config,
            "--connect",
            &endpoint,
            "show",
            "@answer",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("connection 'sg'"));

    // `job result -o <path>` downloads the result to a local file (`.goose` and `.csv`).
    let saved_goose = home.0.join("answer.goose");
    let saved_csv = home.0.join("answer.csv");
    run(&[
        "job",
        "--config",
        config,
        "result",
        "@answer",
        "-o",
        saved_goose.to_str().unwrap(),
    ]);
    assert!(saved_goose.is_file());
    run(&[
        "job",
        "--config",
        config,
        "result",
        reference,
        "-o",
        saved_csv.to_str().unwrap(),
    ]);
    assert_eq!(std::fs::read_to_string(&saved_csv).unwrap(), "n\n42\n");

    let local = |args: &[&str]| {
        let mut full = vec!["sql", "--config", config, "--format", "jsonl"];
        full.extend_from_slice(args);
        run(&full).trim().to_owned()
    };
    // First local `job('@answer')` call caches into `~/.cache/goose/jobs/<scope>/<id>.goose`.
    assert_eq!(
        local(&["--no-workspace", "-c", "SELECT n FROM job('@answer')"]),
        r#"{"n":42}"#
    );

    // Cached results stay queryable locally after the coordinator is gone.
    drop(server);
    std::fs::write(
        home.0.join("Goosefile.toml"),
        "[tables.answer]\nuri = \"job:@answer\"\n",
    )
    .unwrap();
    let check = run(&[
        "workspace",
        "check",
        "--online",
        "--config",
        config,
        "--format",
        "json",
    ]);
    assert_eq!(
        serde_json::from_str::<Value>(&check).unwrap()["valid"],
        true
    );
    assert_eq!(
        local(&["--no-workspace", "-c", "SELECT n FROM job('@answer')"]),
        r#"{"n":42}"#
    );
    assert_eq!(
        local(&[
            "--no-workspace",
            "-c",
            &format!("SELECT n FROM '{}'", saved_goose.display()),
        ]),
        r#"{"n":42}"#
    );
    assert_eq!(
        local(&[
            "--no-workspace",
            "--input",
            &format!("a={reference}"),
            "-c",
            "SELECT n FROM a"
        ]),
        r#"{"n":42}"#
    );
    assert_eq!(
        local(&[
            "-w",
            "Goosefile.toml",
            "-c",
            "SELECT n + 0 AS n FROM answer"
        ]),
        r#"{"n":42}"#
    );
    let output = command(&home.0)
        .args([
            "sql",
            "--no-workspace",
            "-c",
            "SELECT * FROM job('@missing')",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("tagged 'missing'"));
}

#[tokio::test]
async fn server_inline_auth_catalog_policies_enforce_deny_by_default_and_hot_reload() {
    let home = CliFixture::new();
    let finance_dir = home.0.join("finance");
    let marketing_dir = home.0.join("marketing");
    std::fs::create_dir_all(&finance_dir).unwrap();
    std::fs::create_dir_all(&marketing_dir).unwrap();
    std::fs::write(finance_dir.join("ledger.jsonl"), "{\"amount\":42}\n").unwrap();
    std::fs::write(marketing_dir.join("clicks.jsonl"), "{\"clicks\":7}\n").unwrap();

    let ws_path = home.0.join("Goosefile.toml");
    std::fs::write(
        &ws_path,
        format!(
            "[catalogs.finance]\ntype = \"directory\"\nuri = {}\n\n[catalogs.marketing]\ntype = \"directory\"\nuri = {}\n",
            json!(finance_dir),
            json!(marketing_dir),
        ),
    )
    .unwrap();
    let server_toml = home.0.join("server.toml");
    let render_server_toml = |extra_catalogs: &str| {
        format!(
            r#"
[server]
workspace = "./Goosefile.toml"

[auth]
default_deny = true

[auth.catalogs.finance]
allow_roles = ["analyst"]
{extra_catalogs}

[[auth.tokens]]
subject = "analyst-user"
tenant = "default"
token = "analyst-secret-token"
roles = ["analyst"]
scopes = ["query:read"]

[[auth.tokens]]
subject = "ops-admin"
tenant = "default"
token = "admin-secret-token"
roles = []
scopes = ["cluster:admin", "query:read"]
"#
        )
    };
    std::fs::write(&server_toml, render_server_toml("")).unwrap();

    let (_server, endpoint) = start_server(
        command(&home.0),
        &["--config", server_toml.to_str().unwrap()],
    );
    let query_url = format!("{endpoint}/api/v1/query");
    let reload_url = format!("{endpoint}/api/v1/cluster/reload");
    let list_catalogs = || async {
        let resp = http_request(
            "POST",
            &query_url,
            Some(
                br#"{"sql":"SELECT catalog_name FROM system.catalogs WHERE catalog_type <> 'memory' ORDER BY catalog_name","ephemeral":true}"#,
            ),
            &[
                ("Authorization", "Bearer analyst-secret-token"),
                ("Content-Type", "application/json"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            resp.status,
            200,
            "{:?}",
            String::from_utf8_lossy(&resp.body)
        );
        let body: Value = serde_json::from_slice(&resp.body).unwrap();
        body["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r.get(0)?.as_str().map(str::to_owned))
            .collect::<Vec<_>>()
    };

    // 1. Deny-by-default: analyst sees ONLY `finance` (neither `marketing` nor `sample`).
    assert_eq!(list_catalogs().await, vec!["finance".to_owned()]);

    // 2. Add a second inline catalog policy under `[auth.catalogs]` and hot-reload.
    std::fs::write(
        &server_toml,
        render_server_toml("\n[auth.catalogs.marketing]\nallow_roles = [\"analyst\"]\n"),
    )
    .unwrap();
    let reload = http_request(
        "POST",
        &reload_url,
        Some(b"{}"),
        &[
            ("Authorization", "Bearer admin-secret-token"),
            ("Content-Type", "application/json"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        reload.status,
        200,
        "{:?}",
        String::from_utf8_lossy(&reload.body)
    );

    assert_eq!(
        list_catalogs().await,
        vec!["finance".to_owned(), "marketing".to_owned()]
    );

    // 3. Removed `[access]` section or `auth.policies_dir` fails reload atomically without
    //    disrupting live traffic.
    for bad_cfg in [
        render_server_toml("\n[access.catalogs.marketing]\nallow_roles = [\"other\"]\n"),
        render_server_toml("\n[auth]\npolicies_dir = \"./policies.d\"\n"),
    ] {
        std::fs::write(&server_toml, bad_cfg).unwrap();
        let bad_reload = http_request(
            "POST",
            &reload_url,
            Some(b"{}"),
            &[
                ("Authorization", "Bearer admin-secret-token"),
                ("Content-Type", "application/json"),
            ],
        )
        .await
        .unwrap();
        assert_eq!(
            bad_reload.status,
            400,
            "{:?}",
            String::from_utf8_lossy(&bad_reload.body)
        );
    }

    assert_eq!(
        list_catalogs().await,
        vec!["finance".to_owned(), "marketing".to_owned()]
    );

    // 4. Implicit `./goose.toml` in CWD is not loaded (4-layer precedence).
    let project_dir = home.0.join("untrusted-repo");
    std::fs::create_dir_all(&project_dir).unwrap();
    std::fs::write(
        project_dir.join("goose.toml"),
        "[access.catalogs.finance]\nallow_roles = [\"analyst\"]\n",
    )
    .unwrap();
    let ignored_project = command(&home.0)
        .current_dir(&project_dir)
        .env_remove("GOOSE_NO_CONFIG")
        .env_remove("GOOSE_CONFIG")
        .args(["sql", "-c", "SELECT 1"])
        .output()
        .unwrap();
    assert!(
        ignored_project.status.success(),
        "CWD ./goose.toml must not be implicitly loaded: {ignored_project:?}"
    );
}
