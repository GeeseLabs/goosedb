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
use std::time::Duration;

use serde_json::Value;
use serde_json::json;

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn goose_ui_starts_loopback_discovers_files_and_runs_queries() {
    let dir = tempfile::tempdir().unwrap();
    let sales_csv = dir.path().join("sales.csv");
    std::fs::write(&sales_csv, "region,amount\neast,100\nwest,250\neast,50\n").unwrap();

    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .args(["ui"])
            .arg(dir.path())
            .args(["--port", "0", "--no-open", "--memory-limit", "512MiB"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose ui"),
    );

    let stderr = child.0.stderr.take().expect("stderr piped");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix("URL        :") {
                let _ = tx.send(rest.trim().to_owned());
            }
            line.clear();
        }
    });

    let url = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for goose ui startup URL");
    assert!(
        url.starts_with("http://127.0.0.1:") && url.ends_with('/'),
        "goose ui must bind strictly to 127.0.0.1 loopback, got: {url}"
    );
    let base = url.trim_end_matches('/');

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();

        // 1. Embedded Web UI served on /
        let html = client.get(&url).send().await.unwrap();
        assert_eq!(html.status(), 200);
        let html_body = html.text().await.unwrap();
        assert!(html_body.contains("<!doctype html>") || html_body.contains("<!DOCTYPE html>"));

        // 2. `/api/v1/local-files` and `/api/v1/tables` are removed (return 404); files are
        //    mounted in catalog `local` and introspected via `system.tables`.
        for retired in ["/api/v1/local-files", "/api/v1/tables"] {
            let resp = client.get(format!("{base}{retired}")).send().await.unwrap();
            assert_eq!(resp.status(), 404, "{retired}");
        }

        let tables: Value = client
            .post(format!("{base}/api/v1/query"))
            .json(&json!({
                "sql": "SELECT catalog_name, table_name FROM system.tables WHERE catalog_name = 'local'",
                "ephemeral": true
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let has_sales = tables["rows"].as_array().is_some_and(|rows| {
            rows.iter()
                .any(|r| r.get(1).and_then(Value::as_str) == Some("sales"))
        });
        assert!(has_sales, "expected local.sales in system.tables: {tables}");
        let sales_path = sales_csv.canonicalize().unwrap();
        let sales_path = sales_path.to_str().unwrap();

        // 3. Cluster status reports local ui mode + 512M memory limit
        let cluster: Value = client
            .get(format!("{base}/api/v1/cluster"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cluster["mode"], "ui");
        assert_eq!(cluster["workers"].as_array().unwrap().len(), 0);
        assert_eq!(cluster["sandbox"]["memory_limit_bytes"], 512 * 1024 * 1024);
        assert_eq!(cluster["sandbox"]["scratch_enabled"], true);
        assert_eq!(cluster["ui_focus"]["catalog"], "local");

        // 4. Execute SQL aggregation + verify plan & profile returned
        let job: Value = client
            .post(format!("{base}/api/v1/jobs"))
            .json(&json!({
                "sql": format!(
                    "SELECT region, SUM(amount) AS total FROM '{}' GROUP BY region ORDER BY region",
                    sales_path
                ),
                "wait_ms": 5000
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(job["state"], "SUCCEEDED", "query failed: {job}");
        assert_eq!(job["total_rows"], 2);
        assert!(job["physical_plan"].as_str().is_some_and(|p| !p.is_empty()));
        assert!(job["profile"].is_object());

        // 5. Execute DESCRIBE and SUMMARIZE on discovered file
        let desc: Value = client
            .post(format!("{base}/api/v1/jobs"))
            .json(&json!({
                "sql": format!("DESCRIBE '{}'", sales_path),
                "wait_ms": 5000
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(desc["state"], "SUCCEEDED", "describe failed: {desc}");
        assert_eq!(desc["total_rows"], 2);

        let summ: Value = client
            .post(format!("{base}/api/v1/jobs"))
            .json(&json!({
                "sql": format!("SUMMARIZE SELECT * FROM '{}'", sales_path),
                "wait_ms": 5000
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(summ["state"], "SUCCEEDED", "summarize failed: {summ}");
        assert_eq!(summ["total_rows"], 2);
    });

    drop(child);
    let _ = reader_thread.join();
}

#[test]
fn goose_ui_catalog_mounts_existing_and_creates_new_local_directory() {
    let dir = tempfile::tempdir().unwrap();
    let warehouse = dir.path().join("my_warehouse");

    // 1. Non-existent local directory passed to `--catalog` is created and mounted like `serve`.
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .args(["ui", "--catalog"])
            .arg(&warehouse)
            .args(["--port", "0", "--no-open"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose ui --catalog"),
    );

    let stderr = child.0.stderr.take().expect("stderr piped");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix("URL        :") {
                let _ = tx.send(rest.trim().to_owned());
            }
            line.clear();
        }
    });

    let url = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for goose ui --catalog startup URL");
    let base = url.trim_end_matches('/');
    assert!(
        warehouse.is_dir(),
        "new --catalog directory must be created"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let create: Value = client
            .post(format!("{base}/api/v1/jobs"))
            .json(&json!({
                "sql": "CREATE TABLE catalog_items USING GOOSE AS SELECT 42 AS id",
                "wait_ms": 5000
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(create["state"], "SUCCEEDED", "{create}");
    });
    drop(child);
    let _ = reader_thread.join();

    // 2. Restarting `goose ui --catalog` on the existing warehouse directory exposes the table.
    let mut child2 = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .args(["ui", "--catalog"])
            .arg(&warehouse)
            .args(["--port", "0", "--no-open"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose ui --catalog existing"),
    );
    let stderr2 = child2.0.stderr.take().expect("stderr piped");
    let (tx2, rx2) = std::sync::mpsc::channel::<String>();
    let reader2 = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr2);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix("URL        :") {
                let _ = tx2.send(rest.trim().to_owned());
            }
            line.clear();
        }
    });
    let url2 = rx2
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for second goose ui --catalog URL");
    let base2 = url2.trim_end_matches('/');
    rt.block_on(async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let tables: Value = client
            .post(format!("{base2}/api/v1/query"))
            .json(&json!({
                "sql": "SELECT table_name FROM system.tables",
                "ephemeral": true
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let names: Vec<&str> = tables["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|r| r.get(0)?.as_str())
            .collect();
        assert!(
            names
                .iter()
                .any(|n| *n == "catalog_items" || n.ends_with(".catalog_items")),
            "mounted --catalog directory must expose catalog_items in system.tables: {tables}"
        );
    });
    drop(child2);
    let _ = reader2.join();
}

#[test]
fn goose_ui_rejects_external_host_binding_flag() {
    let out = Command::new(env!("CARGO_BIN_EXE_goose"))
        .args(["ui", "--host", "0.0.0.0", "--no-open"])
        .output()
        .expect("run goose ui --host");
    assert!(
        !out.status.success(),
        "goose ui must not expose a --host flag for 0.0.0.0 binding"
    );
}

#[cfg(unix)]
#[test]
fn goose_ui_drains_cleanly_on_immediate_sigterm() {
    let dir = tempfile::tempdir().unwrap();
    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .args(["ui"])
            .arg(dir.path())
            .args(["--port", "0", "--no-open"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose ui"),
    );

    let stderr = child.0.stderr.take().expect("stderr piped");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix("URL        :") {
                let _ = tx.send(rest.trim().to_owned());
            }
            line.clear();
        }
    });

    let _url = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for goose ui startup URL");
    let pid = child.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let status = child.0.wait().expect("wait goose ui");
    let _ = reader_thread.join();
    assert!(
        status.success(),
        "goose ui must exit cleanly on immediate SIGTERM after URL banner, got {status:?}"
    );
}

#[cfg(unix)]
#[test]
fn goose_ui_focuses_single_file_prefills_sql_and_cleans_temp_scratch_on_exit() {
    let dir = tempfile::tempdir().unwrap();
    let tmp_root = dir.path().join("tmp_spill");
    std::fs::create_dir_all(&tmp_root).unwrap();
    let sales_csv = dir.path().join("sales.csv");
    std::fs::write(&sales_csv, "region,amount\neast,100\nwest,250\neast,50\n").unwrap();

    let mut child = ChildGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .args(["ui"])
            .arg(&sales_csv)
            .args(["--port", "0", "--no-open"])
            .env("TMPDIR", &tmp_root)
            .env_remove("GOOSE_SCRATCH_DIR")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn goose ui on single file"),
    );

    let stderr = child.0.stderr.take().expect("stderr piped");
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader_thread = std::thread::spawn(move || {
        let mut reader = BufReader::new(stderr);
        let mut line = String::new();
        while reader.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix("URL        :") {
                let _ = tx.send(rest.trim().to_owned());
            }
            line.clear();
        }
    });

    let url = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for goose ui startup URL");
    let base = url.trim_end_matches('/');

    let active_scratch: Vec<String> = std::fs::read_dir(&tmp_root)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("goose-ui-scratch-"))
        .collect();
    assert_eq!(
        active_scratch.len(),
        1,
        "expected one temporary scratch dir while running: {active_scratch:?}"
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let cluster: Value = client
            .get(format!("{base}/api/v1/cluster"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(cluster["sandbox"]["scratch_enabled"], true);
        assert_eq!(cluster["ui_focus"]["label"], "sales.csv");
        assert_eq!(cluster["ui_focus"]["catalog"], "local");
        assert_eq!(cluster["ui_focus"]["table"], "sales");
        let focus_sql = cluster["ui_focus"]["sql"]
            .as_str()
            .expect("ui_focus.sql must be present for single file");
        assert!(
            focus_sql.starts_with("SELECT *\nFROM '") && focus_sql.ends_with("'\nLIMIT 100;"),
            "{focus_sql}"
        );

        let job: Value = client
            .post(format!("{base}/api/v1/jobs"))
            .json(&json!({ "sql": focus_sql, "wait_ms": 5000 }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(job["state"], "SUCCEEDED", "{job}");
        assert_eq!(job["total_rows"], 3);
    });

    let pid = child.0.id().to_string();
    assert!(
        Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .unwrap()
            .success()
    );
    let status = child.0.wait().expect("wait goose ui");
    let _ = reader_thread.join();
    assert!(status.success(), "clean exit expected: {status:?}");

    let leftovers: Vec<String> = std::fs::read_dir(&tmp_root)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("goose-ui-scratch-"))
        .collect();
    assert!(
        leftovers.is_empty(),
        "temp scratch dir must be cleaned up on exit: {leftovers:?}"
    );
}
