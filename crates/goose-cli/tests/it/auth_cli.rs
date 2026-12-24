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
use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use crate::common::CliFixture;
use crate::common::ServerGuard;

fn goose(dir: &Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_goose"));
    c.env_clear().current_dir(dir).env("HOME", dir);
    c
}

#[test]
fn loopback_rejects_blank_environment_credentials() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("blank"), " \n").unwrap();
    for (key, value) in [
        ("GOOSE_TOKEN", ""),
        ("GOOSE_TOKEN", " \t"),
        ("GOOSE_TOKEN_FILE", ""),
        ("GOOSE_TOKEN_FILE", "blank"),
    ] {
        let result = goose(&home.0)
            .env(key, value)
            .args(["serve", "--http", "127.0.0.1:0", "--idle-exit", "1"])
            .output()
            .unwrap();
        assert!(!result.status.success());
        let message = String::from_utf8_lossy(&result.stderr);
        assert!(
            message.contains(key) || message.contains("credential file"),
            "{message}"
        );
    }
}

#[test]
fn non_loopback_requires_an_explicit_authentication_choice() {
    let home = CliFixture::new();
    for flags in [
        &[][..],
        &["--dev-token", "--insecure-no-auth"],
        &["--dev-token", "--token", "test-client"],
    ] {
        let result = goose(&home.0)
            .args(["serve", "--http", "0.0.0.0:0", "--idle-exit", "1"])
            .args(flags)
            .output()
            .unwrap();
        assert!(!result.status.success());
        let diagnostic = String::from_utf8_lossy(&result.stderr);
        assert!(
            diagnostic.contains("Non-loopback HTTP")
                || diagnostic.contains("Choose one client authentication mode")
                || diagnostic.contains("cannot be used with")
        );
        assert!(!String::from_utf8_lossy(&result.stderr).contains("test-client"));
    }
    let result = goose(&home.0)
        .env("GOOSE_INSECURE_NO_AUTH", "true")
        .args(["serve", "--http", "0.0.0.0:0", "--idle-exit", "1"])
        .output()
        .unwrap();
    assert!(result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("WARN: --insecure-no-auth"));
}

#[tokio::test]
async fn ephemeral_token_unlocks_sql_and_repl_while_worker_rpc_uses_its_own_file() {
    let home = CliFixture::new();
    std::fs::write(home.0.join("cluster-key"), "worker-test-fixture\n").unwrap();
    let mut server = ServerGuard(
        goose(&home.0)
            .args([
                "serve",
                "--http",
                "0.0.0.0:0",
                "--dev-token",
                "--cluster-token-file",
                "cluster-key",
            ])
            .env("POD_IP", "127.0.0.1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stderr = server.0.stderr.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut log = Vec::new();
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = tx.send(line.clone());
            log.push(line);
        }
        log
    });
    let mut secret = String::new();
    let mut base = String::new();
    while secret.is_empty() || base.is_empty() {
        let line = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("server startup");
        if let Some(s) = line.strip_prefix("Goose temporary client token: ") {
            secret = s.to_owned();
        }
        if let Some(s) = line.trim().strip_prefix("Console & HTTP API : ") {
            base = s.trim_end_matches('/').replace("0.0.0.0", "127.0.0.1");
        }
    }
    let sql = goose(&home.0)
        .args([
            "sql",
            "--connect",
            &base,
            "--token",
            &secret,
            "-c",
            "SELECT 37 AS answer",
            "--format",
            "jsonl",
        ])
        .output()
        .unwrap();
    assert!(
        sql.status.success(),
        "{}",
        String::from_utf8_lossy(&sql.stderr).replace(&secret, "[redacted]")
    );
    assert_eq!(
        String::from_utf8_lossy(&sql.stdout).trim(),
        r#"{"answer":37}"#
    );
    let failed = goose(&home.0)
        .args([
            "sql",
            "--connect",
            &base,
            "--token",
            &secret,
            "-c",
            "SELECT CAST('bad' AS BIGINT) AS password_fixture",
        ])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let mut repl = ServerGuard(
        goose(&home.0)
            .args(["sql", "--no-workspace", "--format", "jsonl"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    writeln!(
        repl.0.stdin.take().unwrap(),
        ".connect {base} --token {secret}\nSELECT 38 AS answer;"
    )
    .unwrap();
    let mut repl_out = String::new();
    let mut repl_err = String::new();
    std::io::Read::read_to_string(&mut repl.0.stdout.take().unwrap(), &mut repl_out).unwrap();
    std::io::Read::read_to_string(&mut repl.0.stderr.take().unwrap(), &mut repl_err).unwrap();
    assert!(repl.0.wait().unwrap().success());
    assert!(repl_out.contains(r#"{"answer":38}"#));
    for data in [
        sql.stdout.as_slice(),
        sql.stderr.as_slice(),
        repl_out.as_bytes(),
        repl_err.as_bytes(),
    ] {
        assert!(!String::from_utf8_lossy(data).contains(&secret));
    }
    for credential in [&secret[..], "mismatched-worker-fixture"] {
        let response = goose_control::http_request(
            "GET",
            &format!("{base}/api/v1/internal/worker/bootstrap"),
            None,
            &[("Authorization", &format!("Bearer {credential}"))],
        )
        .await
        .unwrap();
        assert_eq!(response.status, 401);
        assert!(!String::from_utf8_lossy(&response.body).contains(credential));
    }
    let valid = goose(&home.0)
        .args([
            "worker",
            "--join",
            &base,
            "--cluster-token-file",
            "cluster-key",
            "--idle-exit",
            "1",
            "--id",
            "test-worker",
        ])
        .output()
        .unwrap();
    assert!(
        valid.status.success(),
        "worker failed: {}",
        String::from_utf8_lossy(&valid.stderr)
            .replace(&secret, "[redacted]")
            .replace("worker-test-fixture", "[redacted]")
    );
    for (path, token, status) in [
        ("/api/v1/internal/worker/bootstrap", secret.as_str(), 401),
        ("/api/v1/jobs", "worker-test-fixture", 401),
        (
            "/api/v1/internal/worker/bootstrap",
            "worker-test-fixture",
            200,
        ),
    ] {
        let auth = format!("Bearer {token}");
        assert_eq!(
            goose_control::http_request(
                "GET",
                &format!("{base}{path}"),
                None,
                &[("Authorization", &auth)]
            )
            .await
            .unwrap()
            .status,
            status
        );
    }
    server.0.kill().unwrap();
    let mut stdout = String::new();
    std::io::Read::read_to_string(&mut server.0.stdout.take().unwrap(), &mut stdout).unwrap();
    assert!(!stdout.contains(&secret));
    let log = reader.join().unwrap();
    assert_eq!(log.iter().filter(|l| l.contains(&secret)).count(), 1);
    let event = log
        .iter()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|event| event["event"] == "job_failed")
        .expect("failed query log");
    assert_eq!(event["sql_preview"], "[redacted]");
    assert!(
        event["reason"]
            .as_str()
            .is_some_and(|s| !s.is_empty() && s.len() <= 512)
    );
}
