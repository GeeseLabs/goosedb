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
use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use fastant::Instant;
use goose_control::RemoteWorkspaceSource;
use goose_control::WorkspaceLoad;
use goose_control::WorkspaceSource;
use serde_json::Value;
use serde_json::json;

struct ChildGuard(std::process::Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn goose_bin() -> &'static str {
    env!("CARGO_BIN_EXE_goose")
}

fn spawn_and_wait_url(
    args: &[&str],
    cwd: &Path,
    envs: &[(&str, &str)],
    prefix: &str,
) -> (ChildGuard, String, std::thread::JoinHandle<()>) {
    let mut cmd = Command::new(goose_bin());
    cmd.current_dir(cwd)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let mut child = ChildGuard(cmd.spawn().expect("spawn goose"));
    let stderr = child.0.stderr.take().expect("stderr piped");
    let prefix_owned = prefix.to_owned();
    let (tx, rx) = std::sync::mpsc::channel::<String>();
    let reader = std::thread::spawn(move || {
        let mut buf = BufReader::new(stderr);
        let mut line = String::new();
        while buf.read_line(&mut line).unwrap_or(0) > 0 {
            if let Some(rest) = line.trim().strip_prefix(&prefix_owned) {
                let _ = tx.send(rest.trim().trim_end_matches('/').to_owned());
            }
            line.clear();
        }
    });
    let url = rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for server URL");
    (child, url, reader)
}

async fn wait_for_catalog(
    client: &reqwest::Client,
    base: &str,
    token: Option<&str>,
    catalog: &str,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let mut req = client.get(format!("{base}/api/v1/tables"));
        if let Some(tok) = token {
            req = req.bearer_auth(tok);
        }
        if let Ok(resp) = req.send().await
            && resp.status() == 200
            && let Ok(val) = resp.json::<Value>().await
            && val["catalogs"].get(catalog).is_some()
        {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    false
}

#[test]
fn serve_reload_reports_restart_required_fields_and_workspace_reload_cli_works() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("goose.toml");
    let ws_path = dir.path().join("Goosefile.toml");
    let tok_path = dir.path().join("admin.token");
    std::fs::write(&tok_path, "secret-admin-token\n").unwrap();

    let cfg_v1 = format!(
        r#"[server]
http = "127.0.0.1:0"
read_only = false
drain_timeout = "10s"
auto_compact = false

[auth]
token_file = "{}"

[execution]
threads = 2
"#,
        tok_path.display()
    );
    std::fs::write(&cfg_path, &cfg_v1).unwrap();
    std::fs::write(
        &ws_path,
        "[catalogs.initial]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();

    let (_child, base, _reader) = spawn_and_wait_url(
        &[
            "serve",
            "--no-config",
            "--config",
            cfg_path.to_str().unwrap(),
            "-w",
            ws_path.to_str().unwrap(),
        ],
        dir.path(),
        &[],
        "Console & HTTP API :",
    );

    // Edit goose.toml with startup-only field changes + update Goosefile.toml.
    let cfg_v2 = format!(
        r#"[server]
http = "127.0.0.1:19999"
read_only = true
drain_timeout = "30s"
idle_exit = "120s"
result_cache_bytes = 0
auto_compact = true

[auth]
token_file = "{}"

[execution]
threads = 4
"#,
        tok_path.display()
    );
    std::fs::write(&cfg_path, &cfg_v2).unwrap();
    std::fs::write(
        &ws_path,
        "[catalogs.reloaded]\ntype = \"sample\"\ndataset = \"market\"\n",
    )
    .unwrap();

    // 1. Run `goose workspace reload --connect ... --token ... --format json`.
    let out_json = Command::new(goose_bin())
        .args([
            "workspace",
            "reload",
            "--connect",
            &base,
            "--token",
            "secret-admin-token",
            "--format",
            "json",
        ])
        .output()
        .expect("run workspace reload json");
    assert!(
        out_json.status.success(),
        "reload json failed: stderr={}",
        String::from_utf8_lossy(&out_json.stderr)
    );
    let summary: Value = serde_json::from_slice(&out_json.stdout).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 1);
    let fields: Vec<&str> = summary["restart_required_fields"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(Value::as_str)
        .collect();
    for expected in [
        "server.http",
        "server.read_only",
        "server.drain_timeout",
        "server.idle_exit",
        "server.result_cache_bytes",
        "server.auto_compact",
        "execution.threads",
    ] {
        assert!(
            fields.contains(&expected),
            "missing {expected} in restart_required_fields: {fields:?}"
        );
    }
    assert!(
        summary["warnings"]
            .as_array()
            .is_some_and(|w| !w.is_empty()),
        "expected restart warning: {summary}"
    );

    // 2. Text mode displays summary and restart warning.
    let out_text = Command::new(goose_bin())
        .args([
            "workspace",
            "reload",
            "-C",
            &base,
            "--token",
            "secret-admin-token",
        ])
        .output()
        .expect("run workspace reload text");
    assert!(out_text.status.success());
    let stdout = String::from_utf8_lossy(&out_text.stdout);
    assert!(stdout.contains("Reloaded coordinator configuration"));
    assert!(stdout.contains("Restart required"));
    assert!(stdout.contains("server.read_only"));

    // 3. `--agent` outputs valid JSON on both success and auth failure.
    let out_agent_err = Command::new(goose_bin())
        .args([
            "workspace",
            "reload",
            "--connect",
            &base,
            "--token",
            "wrong-token",
            "--agent",
        ])
        .output()
        .expect("run workspace reload agent error");
    assert!(!out_agent_err.status.success());
    let err_json: Value = serde_json::from_slice(&out_agent_err.stdout).unwrap();
    assert_eq!(err_json["reloaded"], false);
    assert!(err_json["error"]["message"].is_string());

    // 4. Security downgrade in goose.toml blocks PUT /api/v1/workspace before writing disk.
    let cfg_no_auth = "[server]\nhttp = \"127.0.0.1:0\"\n";
    std::fs::write(&cfg_path, cfg_no_auth).unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::new();
        let doc: Value = client
            .get(format!("{base}/api/v1/workspace"))
            .bearer_auth("secret-admin-token")
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let etag = doc["etag"].as_str().unwrap();
        let resp = client
            .put(format!("{base}/api/v1/workspace"))
            .bearer_auth("secret-admin-token")
            .json(&json!({
                "content": "[catalogs.should_not_save]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
                "expected_etag": etag,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400);
        let disk = std::fs::read_to_string(&ws_path).unwrap();
        assert!(disk.contains("catalogs.reloaded"));
        assert!(!disk.contains("should_not_save"));
    });
}

#[test]
fn serve_watch_auto_reloads_valid_changes_and_survives_invalid_toml_and_symlink_swap() {
    let dir = tempfile::tempdir().unwrap();
    let v1_path = dir.path().join("v1.toml");
    let v2_path = dir.path().join("v2.toml");
    let link_path = dir.path().join("Goosefile.toml");
    std::fs::write(
        &v1_path,
        "[catalogs.first]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();
    std::fs::write(
        &v2_path,
        "[catalogs.swapped]\ntype = \"sample\"\ndataset = \"market\"\n",
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&v1_path, &link_path).unwrap();
    #[cfg(not(unix))]
    std::fs::copy(&v1_path, &link_path).unwrap();

    let (_child, base, _reader) = spawn_and_wait_url(
        &[
            "serve",
            "--no-config",
            "--http",
            "127.0.0.1:0",
            "-w",
            link_path.to_str().unwrap(),
            "--watch",
        ],
        dir.path(),
        &[],
        "Console & HTTP API :",
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::new();
        assert!(wait_for_catalog(&client, &base, None, "first", Duration::from_secs(5)).await);

        // 1. Write invalid TOML: service stays healthy and preserves `first`.
        std::fs::write(&v1_path, "[catalogs.broken\ntype = ???").unwrap();
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let tables: Value = client
            .get(format!("{base}/api/v1/tables"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert!(
            tables["catalogs"].get("first").is_some(),
            "invalid TOML must keep previous valid configuration: {tables}"
        );

        // 2. Atomic symlink swap (or overwrite on non-unix) auto-reloads `swapped`.
        #[cfg(unix)]
        {
            let tmp_link = dir.path().join(".Goosefile.toml.next");
            std::os::unix::fs::symlink(&v2_path, &tmp_link).unwrap();
            std::fs::rename(&tmp_link, &link_path).unwrap();
        }
        #[cfg(not(unix))]
        std::fs::copy(&v2_path, &link_path).unwrap();

        assert!(
            wait_for_catalog(&client, &base, None, "swapped", Duration::from_secs(6)).await,
            "expected --watch to auto-reload catalog `swapped`"
        );
    });
}

#[test]
fn ui_supports_reload_sighup_watch_and_workspace_api() {
    let dir = tempfile::tempdir().unwrap();
    let ws_path = dir.path().join("Goosefile.toml");
    std::fs::write(
        &ws_path,
        "[catalogs.ui_one]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();

    let (child, base, _reader) = spawn_and_wait_url(
        &[
            "ui",
            dir.path().to_str().unwrap(),
            "--no-config",
            "--no-open",
            "--port",
            "0",
            "-w",
            ws_path.to_str().unwrap(),
            "--watch",
        ],
        dir.path(),
        &[],
        "URL        :",
    );

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::new();
        assert!(wait_for_catalog(&client, &base, None, "ui_one", Duration::from_secs(5)).await);

        // 1. POST /api/v1/cluster/reload succeeds (never 409 "Server reload is not configured").
        let reload_resp = client
            .post(format!("{base}/api/v1/cluster/reload"))
            .json(&json!({}))
            .send()
            .await
            .unwrap();
        assert_eq!(reload_resp.status(), 200);
        let summary: Value = reload_resp.json().await.unwrap();
        assert_eq!(summary["reloaded"], true);
        assert_eq!(summary["mounts"], 1);

        // 2. GET + PUT /api/v1/workspace online save-and-reload.
        let doc: Value = client
            .get(format!("{base}/api/v1/workspace"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(doc["editable"], true);
        let etag = doc["etag"].as_str().unwrap();
        let save_resp = client
            .put(format!("{base}/api/v1/workspace"))
            .json(&json!({
                "content": "[catalogs.ui_two]\ntype = \"sample\"\ndataset = \"market\"\n",
                "expected_etag": etag,
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(save_resp.status(), 200);
        assert!(wait_for_catalog(&client, &base, None, "ui_two", Duration::from_secs(5)).await);

        // 3. --watch picks up external disk edit.
        std::fs::write(
            &ws_path,
            "[catalogs.ui_watch]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
        )
        .unwrap();
        assert!(wait_for_catalog(&client, &base, None, "ui_watch", Duration::from_secs(6)).await);

        // 4. SIGHUP reload works on Unix.
        #[cfg(unix)]
        {
            std::fs::write(
                &ws_path,
                "[catalogs.ui_hup]\ntype = \"sample\"\ndataset = \"market\"\n",
            )
            .unwrap();
            let pid = child.0.id() as libc::pid_t;
            // SAFETY: sending SIGHUP to our own spawned child process.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGHUP) }, 0);
            assert!(wait_for_catalog(&client, &base, None, "ui_hup", Duration::from_secs(5)).await);
        }
        let _ = &child;
    });
}

#[test]
fn flock_up_supports_reload_workspace_cli_sighup_and_watch() {
    let dir = tempfile::tempdir().unwrap();
    let flock_dir = dir.path().join("flocks");
    let ws_path = dir.path().join("Goosefile.toml");
    std::fs::write(
        &ws_path,
        "[catalogs.flock_one]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
    )
    .unwrap();

    let flock_name = "reloadtest";
    let up = Command::new(goose_bin())
        .env("GOOSE_FLOCK_DIR", &flock_dir)
        .args([
            "flock",
            "up",
            flock_name,
            "--workers",
            "0",
            "--idle-exit",
            "60s",
            "-w",
            ws_path.to_str().unwrap(),
            "--watch",
            "--format",
            "json",
        ])
        .output()
        .expect("run flock up");
    assert!(
        up.status.success(),
        "flock up failed: {}",
        String::from_utf8_lossy(&up.stderr)
    );
    let record: Value = serde_json::from_slice(&up.stdout).unwrap();
    let endpoint = record["endpoint"].as_str().unwrap().to_owned();
    let pid = record["pid"].as_u64().unwrap() as i32;
    let reader_token = std::fs::read_to_string(flock_dir.join(flock_name).join("reader.token"))
        .unwrap()
        .trim()
        .to_owned();
    let admin_token = std::fs::read_to_string(flock_dir.join(flock_name).join("admin.token"))
        .unwrap()
        .trim()
        .to_owned();

    // Ensure teardown even on assertion failure.
    struct FlockCleanup {
        dir: std::path::PathBuf,
        name: String,
    }
    impl Drop for FlockCleanup {
        fn drop(&mut self) {
            let _ = Command::new(goose_bin())
                .env("GOOSE_FLOCK_DIR", &self.dir)
                .args(["flock", "down", &self.name])
                .output();
        }
    }
    let _cleanup = FlockCleanup {
        dir: flock_dir.clone(),
        name: flock_name.to_owned(),
    };

    // 1. `goose workspace reload --connect flock://reloadtest --format json` succeeds!
    std::fs::write(
        &ws_path,
        "[catalogs.flock_two]\ntype = \"sample\"\ndataset = \"market\"\n",
    )
    .unwrap();
    let reload_cli = Command::new(goose_bin())
        .env("GOOSE_FLOCK_DIR", &flock_dir)
        .args([
            "workspace",
            "reload",
            "--connect",
            &format!("flock://{flock_name}"),
            "--format",
            "json",
        ])
        .output()
        .expect("workspace reload flock");
    assert!(
        reload_cli.status.success(),
        "workspace reload flock failed: stdout={} stderr={}",
        String::from_utf8_lossy(&reload_cli.stdout),
        String::from_utf8_lossy(&reload_cli.stderr)
    );
    let summary: Value = serde_json::from_slice(&reload_cli.stdout).unwrap();
    assert_eq!(summary["reloaded"], true);
    assert_eq!(summary["mounts"], 1);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let client = reqwest::Client::new();
        assert!(
            wait_for_catalog(
                &client,
                &endpoint,
                Some(&reader_token),
                "flock_two",
                Duration::from_secs(5),
            )
            .await
        );

        // Verify GET /api/v1/workspace works with admin token on managed flock.
        let ws_doc: Value = client
            .get(format!("{endpoint}/api/v1/workspace"))
            .bearer_auth(&admin_token)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(ws_doc["editable"], true);
        assert_eq!(ws_doc["path_basename"], "Goosefile.toml");

        // 2. --watch auto-reloads disk change on flock.
        std::fs::write(
            &ws_path,
            "[catalogs.flock_watch]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = 0.01\n",
        )
        .unwrap();
        assert!(
            wait_for_catalog(
                &client,
                &endpoint,
                Some(&reader_token),
                "flock_watch",
                Duration::from_secs(6),
            )
            .await
        );

        // 3. SIGHUP triggers reload on managed flock daemon (no longer ignored).
        #[cfg(unix)]
        {
            std::fs::write(
                &ws_path,
                "[catalogs.flock_hup]\ntype = \"sample\"\ndataset = \"market\"\n",
            )
            .unwrap();
            // SAFETY: sending SIGHUP to the managed flock daemon we started.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGHUP) }, 0);
            assert!(
                wait_for_catalog(
                    &client,
                    &endpoint,
                    Some(&reader_token),
                    "flock_hup",
                    Duration::from_secs(5),
                )
                .await
            );
        }
    });
}

#[test]
fn s3_workspace_watch_uses_conditional_get_and_reloads_catalog() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let auth = dir.path().join("bootstrap.toml");
    std::fs::write(
        &auth,
        format!(
            r#"[auth.config]
type = "s3"
scope = "s3://fixture/"
endpoint = "http://{addr}"
region = "us-east-1"
url_style = "path"
access_key_id.literal = "fixture"
secret_access_key.literal = "fixture"
"#
        ),
    )
    .unwrap();

    // s1 enforces conditional PUT but ignores If-None-Match on GET.
    let server = std::thread::spawn(move || {
        for (status, tag, body) in [
            ("304 Not Modified", "v1", ""),
            (
                "200 OK",
                "v1",
                "[catalogs.first]\ntype='sample'\ndataset='market'",
            ),
            ("304 Not Modified", "v1", ""),
            (
                "200 OK",
                "v2",
                "[catalogs.second]\ntype='sample'\ndataset='market'",
            ),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            let mut lines = BufReader::new(&stream).lines().map(Result::unwrap);
            assert!(
                lines
                    .next()
                    .unwrap()
                    .starts_with("GET /fixture/Goosefile.toml ")
            );
            let mut conditional = false;
            for header in lines.take_while(|line| !line.is_empty()) {
                conditional |= header.eq_ignore_ascii_case("if-none-match: \"v1\"");
            }
            assert_eq!(conditional, !body.contains("first"));
            write!(stream, "HTTP/1.1 {status}\r\nETag: \"{tag}\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });
    let http = RemoteWorkspaceSource::new(
        &format!("http://{addr}/fixture/Goosefile.toml"),
        Default::default(),
        false,
    )
    .unwrap();
    assert!(!http.is_writable());
    assert_eq!(
        http.load_if_changed(Some("v1")).unwrap(),
        WorkspaceLoad::Unchanged
    );
    let (_child, base, _reader) = spawn_and_wait_url(
        &[
            "serve",
            "--no-config",
            "--http",
            "127.0.0.1:0",
            "--workspace",
            "s3://fixture/Goosefile.toml",
            "--watch",
        ],
        dir.path(),
        &[("GOOSE_WORKSPACE_AUTH_FILE", auth.to_str().unwrap())],
        "Console & HTTP API :",
    );
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let client = reqwest::Client::new();
            assert!(wait_for_catalog(&client, &base, None, "first", Duration::from_secs(4)).await);
            assert!(
                wait_for_catalog(&client, &base, None, "second", Duration::from_secs(16)).await
            );
        });
    server.join().unwrap();
}
