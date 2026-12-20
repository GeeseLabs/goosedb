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

//! First-run contract: the commands a new user types first must keep working.

use std::path::Path;
use std::process::Command;
use std::process::Output;

use crate::common::CliFixture;

fn goose(home: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    cmd.current_dir(home)
        .env("HOME", home)
        .env("GOOSE_FLOCK_DIR", home.join("flocks"))
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_ENDPOINT")
        .env_remove("GOOSE_TOKEN")
        .env_remove("GOOSE_WAREHOUSE")
        .env_remove("GOOSE_CONNECTION");
    crate::common::clear_agent_env(&mut cmd);
    cmd
}

fn run(home: &Path, args: &[&str]) -> Output {
    goose(home).args(args).output().unwrap()
}

fn ok(home: &Path, args: &[&str]) -> String {
    let out = run(home, args);
    assert!(
        out.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

fn fails_with(home: &Path, args: &[&str], needle: &str) {
    let out = run(home, args);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "{args:?} succeeded");
    assert!(stderr.contains(needle), "{args:?}: {stderr}");
}

/// Splits one help example into arguments, honoring double quotes.
fn words(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quoted = false;
    for c in line.chars() {
        match c {
            '"' => quoted = !quoted,
            c if c.is_whitespace() && !quoted => {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
            }
            c => word.push(c),
        }
    }
    if !word.is_empty() {
        words.push(word);
    }
    words
}

#[test]
fn help_examples_parse_and_local_ones_run() {
    let home = CliFixture::new();
    let help = ok(&home.0, &["--help"]);
    let examples: Vec<_> = help
        .split_once("Examples:")
        .expect("help lists examples")
        .1
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("goose "))
        .collect();
    assert!(!examples.is_empty(), "{help}");
    for example in examples {
        let args = words(example);
        assert_eq!(args[0], "goose");
        let parsed = goose_cli::test_utils::cli::parse_cli_from(args.iter());
        assert!(parsed.is_ok(), "{example}: {}", parsed.err().unwrap());
        // Examples that need no server, Flock, file or terminal must succeed as written.
        if example.contains("SELECT 1") && !example.contains("--flock") {
            ok(
                &home.0,
                &args[1..].iter().map(String::as_str).collect::<Vec<_>>(),
            );
        }
    }
    let warehouse = ok(
        &home.0,
        &["./warehouse", "CREATE TABLE t AS SELECT 42 AS n"],
    );
    assert!(warehouse.contains("rows_written"), "{warehouse}");
    let read = ok(
        &home.0,
        &["./warehouse", "SELECT n FROM t", "--format", "jsonl"],
    );
    assert_eq!(read.trim(), r#"{"n":42}"#);
}

#[test]
fn first_mistakes_get_actionable_errors() {
    let home = CliFixture::new();
    fails_with(&home.0, &["serv"], "'serve'");
    fails_with(&home.0, &["SELEC 1"], "SELECT");
    fails_with(
        &home.0,
        &["missing.goose", "SELECT 1"],
        "must be a directory",
    );
    // A new warehouse directory works before SQL supplied with -c.
    ok(
        &home.0,
        &["sql", "./fresh", "-c", "CREATE TABLE t AS SELECT 1 AS x"],
    );
    assert!(home.0.join("fresh").is_dir());

    ok(
        &home.0,
        &["COPY (SELECT 1 AS x) TO './one.parquet' (FORMAT PARQUET)"],
    );
    let inspect = ok(&home.0, &["inspect", "./one.parquet"]);
    assert_eq!(inspect.matches("(1 rows)").count(), 1, "{inspect}");
}

#[test]
fn same_sql_runs_locally_and_on_a_local_flock() {
    let home = CliFixture::new();
    std::fs::create_dir(home.0.join("data")).unwrap();
    ok(
        &home.0,
        &["COPY (SELECT x FROM range(0, 1000) t(x)) TO './data/events.parquet' (FORMAT PARQUET)"],
    );
    ok(
        &home.0,
        &["COPY (SELECT 1 AS x) TO './outside.parquet' (FORMAT PARQUET)"],
    );
    // Data reaches compute through a named catalog, so the SQL is the same in both places.
    std::fs::write(
        home.0.join("Goosefile.toml"),
        "[catalogs.lake]\nuri = \"./data\"\n",
    )
    .unwrap();
    let sql = "SELECT COUNT(*) AS n, SUM(x) AS s FROM lake.events";
    let local = ok(&home.0, &["--format", "jsonl", sql]);
    let footer = ok(&home.0, &["--format", "box", sql]);
    assert!(footer.contains(" · local"), "{footer}");

    // A tiny scan limit makes every query lease the resident worker.
    ok(
        &home.0,
        &[
            "flock",
            "up",
            "first-run",
            "-w",
            "Goosefile.toml",
            "--threads",
            "1",
            "--min-workers",
            "1",
            "--max-workers",
            "1",
            "--max-local-scan",
            "1",
            "--idle-secs",
            "60",
        ],
    );
    let remote = ok(&home.0, &["--flock", "first-run", "--format", "jsonl", sql]);
    let footer = ok(&home.0, &["--flock", "first-run", "--format", "box", sql]);
    let out = run(
        &home.0,
        &[
            "--flock",
            "first-run",
            "SELECT COUNT(*) FROM './outside.parquet'",
        ],
    );
    ok(&home.0, &["flock", "down", "first-run"]);

    assert_eq!(remote, local);
    assert!(footer.contains(" · flock first-run (1 worker)"), "{footer}");
    // A file outside the Flock's catalogs is not addressable; the error says what to do.
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("declare the data as a catalog"), "{stderr}");
}
