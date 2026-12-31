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

use std::path::Path;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use crate::common::CliFixture;
use crate::common::ServerGuard;
use crate::common::clear_agent_env;
use crate::common::pipe;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_FORMAT")
        .env_remove("GOOSE_TIMING");
    clear_agent_env(&mut cmd);
    cmd
}

fn ok(root: &Path, args: &[&str]) -> String {
    let out = goose(root).args(args).output().unwrap();
    assert!(
        out.status.success(),
        "args={args:?}\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

#[test]
fn bare_non_tty_prints_usage_and_typos_suggest_subcommands() {
    let home = CliFixture::new();

    // Bare `goose` with empty non-TTY stdin prints usage to stderr and exits 0.
    let bare = goose(&home.0).output().unwrap();
    assert!(bare.status.success());
    let bare_err = String::from_utf8_lossy(&bare.stderr);
    assert!(bare_err.contains("Usage: goose"), "{bare_err}");
    assert!(bare_err.contains("goose --help"), "{bare_err}");

    // Piped SQL still executes directly without printing usage.
    let piped = pipe(goose(&home.0), &[], "SELECT 7 AS n;\n");
    assert!(piped.contains('7'), "{piped}");

    // Mistyped subcommands surface clap's spelling suggestion.
    let typo = goose(&home.0).arg("serv").output().unwrap();
    assert!(!typo.status.success());
    let typo_err = String::from_utf8_lossy(&typo.stderr);
    assert!(typo_err.contains("'serve'"), "{typo_err}");
}

#[test]
fn new_warehouse_directory_creates_on_first_query_and_missing_goose_explains_directory_model() {
    let home = CliFixture::new();
    let warehouse = home.0.join("fresh_warehouse");
    assert!(!warehouse.exists());

    let create_out = ok(
        &home.0,
        &[
            warehouse.to_str().unwrap(),
            "CREATE TABLE items AS SELECT 1 AS id, 'ok' AS status; SELECT id, status FROM items",
            "--format",
            "jsonl",
        ],
    );
    assert!(warehouse.is_dir(), "expected new warehouse directory");
    assert_eq!(
        create_out.lines().last(),
        Some(r#"{"id":1,"status":"ok"}"#),
        "{create_out}"
    );

    let read_back = ok(
        &home.0,
        &[
            "sql",
            warehouse.to_str().unwrap(),
            "-c",
            "SELECT count(*) AS n FROM items",
            "--format",
            "jsonl",
        ],
    );
    assert_eq!(read_back.trim(), r#"{"n":1}"#);

    // Passing a missing `.goose` path as a warehouse explains that warehouses are directories.
    let missing_goose = home.0.join("not_a_warehouse.goose");
    let err = goose(&home.0)
        .args([missing_goose.to_str().unwrap(), "SELECT 1"])
        .output()
        .unwrap();
    assert!(!err.status.success());
    let stderr = String::from_utf8_lossy(&err.stderr);
    assert!(
        stderr.contains("must be a directory; a .goose file holds one table"),
        "{stderr}"
    );
}

#[test]
fn same_sql_runs_locally_and_on_a_local_flock_with_placement_summaries() {
    let home = CliFixture::new();
    let data = home.0.join("sales.csv");
    std::fs::write(&data, "region,amount\neast,10\nwest,20\neast,30\n").unwrap();
    let wh_dir = home.0.join("wh_data");
    std::fs::create_dir_all(&wh_dir).unwrap();
    let goosefile = home.0.join("Goosefile.toml");
    std::fs::write(
        &goosefile,
        format!(
            "[catalogs.wh]\ntype = \"directory\"\nuri = \"{}\"\nread_only = false\n",
            wh_dir.display()
        ),
    )
    .unwrap();

    // Create a table in the local warehouse directory so both local and Flock queries share it.
    let load_sql = format!(
        "CREATE TABLE wh.sales AS SELECT * FROM read_csv('{}')",
        data.display()
    );
    let _ = ok(
        &home.0,
        &["-w", goosefile.to_str().unwrap(), "-c", &load_sql],
    );

    let sql = "SELECT region, SUM(amount) AS total FROM wh.sales GROUP BY region ORDER BY region";
    let local_out = goose(&home.0)
        .args([
            "-w",
            goosefile.to_str().unwrap(),
            "--agent",
            "--format",
            "jsonl",
            "-c",
            sql,
        ])
        .output()
        .unwrap();
    assert!(
        local_out.status.success(),
        "{}",
        String::from_utf8_lossy(&local_out.stderr)
    );
    let local_rows = String::from_utf8(local_out.stdout).unwrap();
    let local_err = String::from_utf8(local_out.stderr).unwrap();
    assert!(local_err.contains("placement=local"), "{local_err}");

    // Start a coordinator + 1 worker with low scale-out thresholds to exercise worker placement
    // reporting.
    let (_srv, url) = start_server(
        goose(&home.0),
        &[
            "--threads",
            "1",
            "--scale-out-threshold",
            "1B",
            "--max-local-scan",
            "1B",
            "--result-cache-bytes",
            "0",
            "--allow-local-paths",
            "-w",
            goosefile.to_str().unwrap(),
        ],
    );
    let mut worker = ServerGuard(
        goose(&home.0)
            .args([
                "--log-level",
                "info",
                "worker",
                "--join",
                &url,
                "--id",
                "first-run-w1",
                "--threads",
                "1",
                "--allow-local-paths",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let worker_stderr = worker.0.stderr.take().unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        use std::io::BufRead as _;
        let mut ready_tx = Some(ready_tx);
        for line in std::io::BufReader::new(worker_stderr)
            .lines()
            .map_while(Result::ok)
        {
            if line.contains("Goose worker started: worker_id=first-run-w1")
                && let Some(tx) = ready_tx.take()
            {
                let _ = tx.send(());
            }
        }
    });
    ready_rx
        .recv_timeout(Duration::from_secs(15))
        .expect("timed out waiting for worker registration");

    let remote_out = goose(&home.0)
        .args(["-C", &url, "--agent", "--format", "jsonl", "-c", sql])
        .output()
        .unwrap();
    let remote_expanded = goose(&home.0)
        .args(["-C", &url, "-x", "-c", sql])
        .output()
        .unwrap();

    assert!(
        remote_out.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_out.stderr)
    );
    let remote_rows = String::from_utf8(remote_out.stdout).unwrap();
    assert_eq!(remote_rows, local_rows);
    let host_label = url.strip_prefix("http://").unwrap_or(&url);
    let remote_err = String::from_utf8(remote_out.stderr).unwrap();
    assert!(
        remote_err.contains(&format!("placement={host_label} (1 worker)")),
        "{remote_err}"
    );
    assert!(
        remote_expanded.status.success(),
        "{}",
        String::from_utf8_lossy(&remote_expanded.stderr)
    );
    let expanded_text = String::from_utf8(remote_expanded.stdout).unwrap();
    assert!(
        expanded_text.contains(&format!(" · {host_label} (1 worker)")),
        "{expanded_text}"
    );
}

#[test]
fn remote_sandbox_denial_includes_copy_pasteable_grant_and_input_fix() {
    let home = CliFixture::new();
    let secret_dir = CliFixture::new();
    let outside = secret_dir.0.join("local.csv");
    std::fs::write(&outside, "id\n1\n").unwrap();

    let mut srv_cmd = goose(&home.0);
    srv_cmd.arg("--no-config");
    let (_srv, url) = start_server(srv_cmd, &[]);

    let sql = format!("SELECT * FROM read_csv('{}')", outside.display());
    let human = goose(&home.0)
        .args(["sql", "-C", &url, "-c", &sql])
        .output()
        .unwrap();
    assert!(!human.status.success());
    let human_err = String::from_utf8_lossy(&human.stderr);
    assert!(
        human_err.contains("goose serve --grant \"r:"),
        "{human_err}"
    );
    assert!(
        human_err.contains("--input data=<local_path>"),
        "{human_err}"
    );

    let agent = goose(&home.0)
        .args(["sql", "-C", &url, "--agent", "-c", &sql])
        .output()
        .unwrap();
    assert!(!agent.status.success());
    let agent_err = String::from_utf8_lossy(&agent.stderr);
    let parsed: serde_json::Value = serde_json::from_str(agent_err.trim()).unwrap();
    let hint = parsed["error"]["hint"].as_str().unwrap_or_default();
    assert!(hint.contains("goose serve --grant \"r:"), "{parsed}");
    assert!(hint.contains("--input data=<local_path>"), "{parsed}");
}
