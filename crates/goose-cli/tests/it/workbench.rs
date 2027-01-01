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

use std::fs;
use std::path::Path;
use std::process::Command;
use std::process::Output;

use serde_json::Value;
use serde_json::json;

use crate::common::CliFixture;
use crate::common::start_server;

fn goose(root: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_goose"));
    command
        .current_dir(root)
        .env("HOME", root)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN");
    crate::common::clear_agent_env(&mut command);
    command
}

fn run(root: &Path, args: &[&str]) -> Output {
    let output = goose(root).args(args).output().unwrap();
    assert!(
        output.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn report(root: &Path, args: &[&str]) -> Value {
    serde_json::from_slice(&run(root, args).stdout).unwrap()
}

#[test]
fn markdown_preview_honors_max_rows_and_rejects_removed_flags() {
    let home = CliFixture::new();
    let root = &home.0;
    let sql = "SELECT i AS n FROM generate_series(1, 105) s(i) ORDER BY i";
    let output = run(
        root,
        &["--format", "markdown", "--max-rows", "50", "-c", sql],
    );
    let text = String::from_utf8(output.stdout).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "| n    |", "{text}");
    assert_eq!(lines[26], "|   25 |", "{text}");
    assert_eq!(lines[27], "| ·    |", "{text}");
    assert_eq!(lines.last().copied(), Some("|  105 |"), "{text}");
    assert_eq!(lines.len(), 53, "{text}");
    assert!(
        !goose(root)
            .args(["--agent", "-c", "SELECT 77"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !goose(root)
            .args(["--format", "agent", "-c", "SELECT 77"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !goose(root)
            .args(["--evidence-out", "proof", "-c", "SELECT 77"])
            .output()
            .unwrap()
            .status
            .success()
    );
    let empty = report(
        root,
        &["--format", "json", "-c", "SELECT 1 AS n WHERE false"],
    );
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(empty["total_rows"], 0);
}

#[test]
fn scratch_results_are_reusable_by_id_and_file() {
    let home = CliFixture::new();
    let root = &home.0;
    fs::write(root.join("team's.csv"), "id\n1\n2\n3\n").unwrap();
    let first = report(
        root,
        &[
            "--format",
            "json",
            "--scratch-dir",
            "drafts",
            "--input",
            "sales=team's.csv",
            "--param",
            "min=2",
            "-c",
            "SELECT id FROM sales WHERE id >= $min ORDER BY id",
        ],
    );
    assert_eq!(first["rows"], json!([[2], [3]]));
    let id = first["scratch_id"].as_str().unwrap();
    let file = format!("drafts/{id}.goose");
    assert!(root.join(&file).is_file());
    let second = report(
        root,
        &[
            "--format",
            "json",
            "--scratch-dir",
            "drafts",
            "--input",
            &format!("a={id}"),
            "--input",
            &format!("b={file}"),
            "-c",
            "SELECT SUM(a.id) AS n FROM a JOIN b ON a.id=b.id",
        ],
    );
    assert_eq!(second["rows"], json!([[5]]));
    assert_ne!(first["scratch_id"], second["scratch_id"]);
    let third = report(
        root,
        &[
            "--format",
            "json",
            "--input",
            &format!("prev={file}"),
            "-c",
            "SELECT count(*) AS n FROM prev",
        ],
    );
    assert_eq!(third["rows"], json!([[2]]));
    assert!(third.get("scratch_id").is_none());
    let implicit = goose(root)
        .env("GOOSE_SCRATCH_DIR", "implicit")
        .args(["-c", "SELECT 42 AS id"])
        .output()
        .unwrap();
    assert!(implicit.status.success());
    assert!(
        !root
            .join("implicit")
            .read_dir()
            .into_iter()
            .flatten()
            .flatten()
            .any(|e| e.path().extension().is_some_and(|ext| ext == "goose"))
    );
}

#[test]
fn named_values_are_literal_and_reusable_across_script_statements() {
    let home = CliFixture::new();
    let root = &home.0;
    let sql = "-- $ignored\nSELECT $n+1 AS x, $label AS label; SELECT $n*2 AS x, '$n' AS label, $flag AS flag, $absent AS absent";
    fs::write(root.join("batch.sql"), sql).unwrap();
    let label = "O'Brien; SELECT 999 --";
    for source in [["-f", "batch.sql"], ["-c", sql]] {
        let run = run(
            root,
            &[
                "--format",
                "json",
                "--param",
                "n=7",
                "--param",
                &format!("label={label}"),
                "--param",
                "flag=true",
                "--param",
                "absent=null",
                source[0],
                source[1],
            ],
        );
        let rows: Vec<Value> = String::from_utf8(run.stdout)
            .unwrap()
            .lines()
            .map(|s| serde_json::from_str(s).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["rows"], json!([[8, label]]));
        assert_eq!(rows[1]["rows"], json!([[14, "$n", true, null]]));
        assert!(rows.iter().all(|r| r["wall_ms"].is_number()));
    }
    for arg in ["bad", "n=3", "n=[1]", "password=sample"] {
        let out = goose(root)
            .args(["--param", "n=1", "--param", arg, "-c", "SELECT $n"])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{arg}");
    }
    let out = goose(root)
        .args(["--param", "n=1", "-c", "SELECT $n; SELECT $missing"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(out.stdout.is_empty());
}

#[test]
fn draft_paths_are_checked_and_filtered_results_are_printed_without_saving() {
    let home = CliFixture::new();
    let root = &home.0;
    fs::write(root.join("input.csv"), "label\nBearer example-canary\n").unwrap();
    fs::create_dir(root.join("drafts")).unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(root, root.join("alias")).unwrap();
    for (dir, input, sql) in [
        ("drafts", "t=../input.csv", "SELECT 1"),
        ("drafts", "t=alias/input.csv", "SELECT 1"),
        ("drafts/../proof", "t=input.csv", "SELECT 1"),
        ("alias/proof", "t=input.csv", "SELECT 1"),
        ("drafts", "t=no_such_id", "SELECT * FROM t"),
    ] {
        let out = goose(root)
            .args(["--scratch-dir", dir, "--input", input, "-c", sql])
            .output()
            .unwrap();
        assert!(!out.status.success(), "{dir} {input} {sql}");
        assert!(out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("example-canary"));
    }
    for sql in ["SELECT * FROM t", "SELECT 'example-canary' AS password"] {
        let out = run(
            root,
            &[
                "--format",
                "json",
                "--scratch-dir",
                "drafts",
                "--input",
                "t=input.csv",
                "-c",
                sql,
            ],
        );
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(
            doc["rows"][0][0]
                .as_str()
                .unwrap()
                .contains("example-canary")
        );
        assert!(doc.get("scratch_id").is_none());
        let warning = String::from_utf8(out.stderr).unwrap();
        assert!(warning.contains("warning: scratch result skipped"));
        assert!(!warning.contains("example-canary"));
    }
    assert!(!root.join("proof").exists());
    assert!(
        !root
            .join("drafts")
            .read_dir()
            .unwrap()
            .flatten()
            .any(|e| e.path().is_file())
    );
}

#[cfg(unix)]
#[test]
fn symlinks_escaping_the_working_directory_are_rejected() {
    let home = CliFixture::new();
    let root = &home.0;
    std::os::unix::fs::symlink("/", root.join("evil")).unwrap();
    fs::write(root.join("input.csv"), "id\n1\n2\n").unwrap();
    let scratch = goose(root)
        .args([
            "--scratch-dir",
            "evil/tmp/goose-evil-drafts",
            "-c",
            "SELECT 1",
        ])
        .output()
        .unwrap();
    assert!(!scratch.status.success());
    assert!(
        String::from_utf8_lossy(&scratch.stderr).contains("Symlink in local path"),
        "{}",
        String::from_utf8_lossy(&scratch.stderr)
    );
    let input = goose(root)
        .args(["--input", "t=evil/etc/hostname", "-c", "SELECT * FROM t"])
        .output()
        .unwrap();
    assert!(!input.status.success());
    assert!(
        String::from_utf8_lossy(&input.stderr).contains("Invalid local input path"),
        "{}",
        String::from_utf8_lossy(&input.stderr)
    );
}

#[test]
fn remote_job_can_feed_multiple_parameterized_queries() {
    let home = CliFixture::new();
    let root = &home.0;
    let (_server, endpoint) = start_server(goose(root), &[]);
    let first = report(
        root,
        &[
            "--connect",
            &endpoint,
            "--format",
            "json",
            "-c",
            "SELECT 5 AS n",
        ],
    );
    let id = first["query_id"].as_str().unwrap();
    let out = run(
        root,
        &[
            "--connect",
            &endpoint,
            "--input",
            &format!("prior={id}"),
            "--format",
            "json",
            "--param",
            "x=2",
            "-c",
            "SELECT n+$x AS v FROM prior; SELECT n*$x AS v FROM prior",
        ],
    );
    let rows: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["rows"], json!([[7]]));
    assert_eq!(rows[1]["rows"], json!([[10]]));
}

#[test]
fn remote_json_response_omits_connection_configuration() {
    let home = CliFixture::new();
    let root = &home.0;
    let (_server, endpoint) = start_server(goose(root), &["--token", "fixture-only"]);
    let result = report(
        root,
        &[
            "--connect",
            &endpoint,
            "--token",
            "fixture-only",
            "--format",
            "json",
            "-c",
            "SELECT 42 AS answer",
        ],
    );
    assert_eq!(result["rows"], json!([[42]]));
    let text = serde_json::to_string(&result).unwrap();
    assert!(!text.contains("fixture-only"));
    assert!(!text.contains(&endpoint));
}

#[test]
fn piped_tsv_and_jsonl_preserve_full_untruncated_values() {
    let home = CliFixture::new();
    let root = &home.0;

    let piped_out = run(root, &["-c", "SELECT repeat('a', 2048) AS blob"]);
    let piped_text = String::from_utf8(piped_out.stdout).unwrap();
    assert_eq!(piped_text, format!("{}\n", "a".repeat(2048)));
    assert!(piped_out.stderr.is_empty());

    let full_out = run(
        root,
        &[
            "--format",
            "jsonl",
            "-c",
            "SELECT repeat('a', 2048) AS blob",
        ],
    );
    let full_rows = String::from_utf8(full_out.stdout).unwrap();
    assert!(full_rows.contains(&"a".repeat(2048)));
}

#[test]
fn remote_use_switches_to_server_catalog_and_routes_unqualified_queries() {
    let home = CliFixture::new();
    let root = &home.0;
    let server_ws = root.join("server.toml");
    fs::write(
        &server_ws,
        r#"
version = 1
[catalogs.srv_tpch]
type = "sample"
dataset = "tpch"
sf = 0.01
"#,
    )
    .unwrap();
    let (_server, endpoint) = start_server(
        goose(root),
        &["--token", "fixture-only", "-w", server_ws.to_str().unwrap()],
    );

    // Connect with a client workspace that initially defaults to a different catalog (`cli_cat`),
    // then `USE srv_tpch` to switch to the server-mounted catalog and query `region` unqualified.
    let client_ws = root.join("client.toml");
    fs::write(
        &client_ws,
        r#"
version = 1
[defaults]
catalog = "cli_cat"
[catalogs.cli_cat]
type = "sample"
dataset = "market"
sf = 0.01
"#,
    )
    .unwrap();
    let out = run(
        root,
        &[
            "--connect",
            &endpoint,
            "--token",
            "fixture-only",
            "-w",
            client_ws.to_str().unwrap(),
            "--format",
            "jsonl",
            "-c",
            "USE srv_tpch; SELECT COUNT(*) AS n FROM region;",
        ],
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    let rows: Vec<Value> = stdout
        .lines()
        .map(|line| {
            serde_json::from_str(line)
                .unwrap_or_else(|err| panic!("expected clean jsonl stdout, got {stdout:?}: {err}"))
        })
        .collect();
    assert_eq!(
        rows,
        vec![json!({"n": 5})],
        "expected unqualified `region` query to resolve against `srv_tpch` after `SET stage_execution_mode`, got: {stdout}"
    );
}

#[test]
fn remote_sql_rejects_local_resources_before_connecting() {
    let home = CliFixture::new();
    for (flag, value) in [
        ("--threads", "1"),
        ("--memory-limit", "1GiB"),
        ("--cache-dir", "cache"),
        ("--cache-memory", "1MiB"),
        ("--cache-disk", "1GiB"),
    ] {
        let out = goose(&home.0)
            .args([
                "--connect",
                "http://127.0.0.1:1",
                flag,
                value,
                "-c",
                "SELECT 1",
            ])
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && err.contains(flag) && err.contains("--connect"),
            "{err}"
        );
    }
}

#[cfg(unix)]
#[test]
fn interactive_tui_runs_and_renders_multiple_statements_in_order() {
    let home = CliFixture::new();
    let py = r#"
import errno, fcntl, os, pty, re, select, signal, struct, subprocess, sys, termios, time

ANSI_CSI_RE = re.compile(rb"\x1b\[[0-9;?]*[ -/]*[@-~]")
ANSI_OSC_RE = re.compile(rb"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")

def strip_ansi(raw: bytes) -> bytes:
    return ANSI_OSC_RE.sub(b"", ANSI_CSI_RE.sub(b"", raw))

def respond(fd, chunk):
    for _ in range(chunk.count(b"\x1b]11;?")):
        os.write(fd, b"\x1b]11;rgb:faf9/f9f8/f6f5\x07")
    for _ in range(chunk.count(b"\x1b[6n")):
        os.write(fd, b"\x1b[1;1R")

# The progress line can contain the same digits as a result, e.g. 988k rows/s.
def find_cell(output, value):
    edge = "│".encode()
    match = re.search(edge + rb" *" + re.escape(value) + rb" *" + edge, output)
    return match.start() if match else -1

def wait_for(fd, marker, transcript, start, timeout=20, after=None, find=bytes.find):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        haystack = strip_ansi(bytes(transcript[start:]))
        search = haystack
        if after is not None:
            pos = haystack.find(after)
            search = haystack[pos + len(after):] if pos >= 0 else b""
        if find(search, marker) >= 0:
            return haystack
        if select.select([fd], [], [], 0.05)[0]:
            try:
                chunk = os.read(fd, 65536)
            except BlockingIOError:
                continue
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                break
            if not chunk:
                break
            respond(fd, chunk)
            transcript.extend(chunk)
    raise AssertionError(
        f"timed out waiting for {marker!r}; got:\n"
        f"{strip_ansi(bytes(transcript[start:])).decode('utf-8', errors='replace')}"
    )

master, slave = pty.openpty()
os.set_blocking(master, False)
fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 100, 0, 0))

env = os.environ.copy()
env["TERM"] = "xterm-256color"
proc = subprocess.Popen(
    [sys.argv[1]],
    stdin=slave,
    stdout=slave,
    stderr=slave,
    env=env,
    close_fds=True,
    start_new_session=True,
)
os.close(slave)
transcript = bytearray()
try:
    wait_for(master, b"GooseDB", transcript, 0)

    # 1. Single-line multi-statement submission renders every result in order.
    mark1 = len(transcript)
    os.write(master, b"select 100+11 as a; select 200+22 as b; select 300+33 as c;\r")
    out1 = wait_for(master, b"333", transcript, mark1, find=find_cell)
    p1, p2, p3 = find_cell(out1, b"111"), find_cell(out1, b"222"), find_cell(out1, b"333")
    assert 0 <= p1 < p2 < p3, f"expected 111 < 222 < 333, got:\n{out1.decode('utf-8', errors='replace')}"

    # 2. Multi-line bracketed paste renders every statement in order.
    mark2 = len(transcript)
    os.write(master, b"\x1b[200~select 400+44 as p1;\nselect 500+55 as p2;\x1b[201~\r")
    out2 = wait_for(master, b"555", transcript, mark2, find=find_cell)
    p4, p5 = find_cell(out2, b"444"), find_cell(out2, b"555")
    assert 0 <= p4 < p5, f"expected 444 < 555, got:\n{out2.decode('utf-8', errors='replace')}"

    # 3. Quotes, dollar quotes, nested comments, and per-statement \G stay intact.
    mark3 = len(transcript)
    os.write(
        master,
        b"select 'a;b' as q, $$c\\Gd$$ as d /* /* ; */ */\\G select 600+66 as box_after;\r",
    )
    out3 = wait_for(master, b"666", transcript, mark3, find=find_cell)
    p_rec = out3.find(b"Row 1")
    p_666 = find_cell(out3, b"666")
    assert 0 <= p_rec < p_666 and b"a;b" in out3 and b"c\\Gd" in out3, (
        f"expected expanded card before box table:\n{out3.decode('utf-8', errors='replace')}"
    )

    # 4. Mid-batch error preserves earlier output and stops subsequent statements.
    mark4 = len(transcript)
    os.write(master, b"select 700+77 as ok_first; select 1/0; select 800+88 as skipped_after;\r")
    out4 = wait_for(master, b"Division by zero", transcript, mark4)
    assert find_cell(out4, b"777") >= 0, f"expected 777 before error:\n{out4.decode('utf-8', errors='replace')}"
    assert find_cell(out4, b"888") == -1, f"statement after error must not run:\n{out4.decode('utf-8', errors='replace')}"

    # 5. DDL + INSERT + SELECT in one multi-statement submission.
    mark5 = len(transcript)
    os.write(
        master,
        b"CREATE TEMP TABLE t_multi(x INT); INSERT INTO t_multi VALUES (900+9); SELECT x FROM t_multi;\r",
    )
    wait_for(master, b"909", transcript, mark5, find=find_cell)

    # 6. Ctrl+C mid-batch preserves completed earlier output and skips remaining statements.
    mark6 = len(transcript)
    os.write(
        master,
        b"select 950+5 as ok_before_cancel; "
        b"select sum((a.v + b.v) % 7) from generate_series(1, 50000) a(v) cross join generate_series(1, 50000) b(v); "
        b"select 980+8 as skipped_after_cancel;\r",
    )
    wait_for(master, b"955", transcript, mark6, find=find_cell)
    os.write(master, b"\x03")
    wait_for(master, b"Query cancelled.", transcript, mark6)
    out6 = wait_for(master, "local ❯".encode(), transcript, mark6, after=b"Query cancelled.")
    assert find_cell(out6, b"955") >= 0, f"expected 955 before cancel:\n{out6.decode('utf-8', errors='replace')}"
    assert find_cell(out6, b"988") == -1, f"statement after Ctrl+C must not run:\n{out6.decode('utf-8', errors='replace')}"

    os.write(master, b".quit\r")
    deadline = time.monotonic() + 10
    eof = False
    while proc.poll() is None:
        assert time.monotonic() < deadline, (
            f"timed out waiting for goose to exit after .quit; tail:\n"
            f"{strip_ansi(bytes(transcript[-1000:])).decode('utf-8', errors='replace')}"
        )
        if not eof and select.select([master], [], [], 0.05)[0]:
            try:
                chunk = os.read(master, 65536)
            except BlockingIOError:
                continue
            except OSError as err:
                if err.errno != errno.EIO:
                    raise
                chunk = b""
            if chunk:
                respond(master, chunk)
                transcript.extend(chunk)
            else:
                eof = True
        elif eof:
            time.sleep(0.01)
    assert proc.returncode == 0, (
        f"expected clean exit after .quit, got rc={proc.returncode}; tail:\n"
        f"{strip_ansi(bytes(transcript[-1000:])).decode('utf-8', errors='replace')}"
    )
finally:
    if proc.poll() is None:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=5)
    os.close(master)
"#;
    let mut py_cmd = Command::new("python3");
    crate::common::clear_agent_env(&mut py_cmd);
    let out = py_cmd
        .args(["-c", py, env!("CARGO_BIN_EXE_goose")])
        .current_dir(&home.0)
        .env("HOME", &home.0)
        .env("GOOSE_NO_CONFIG", "true")
        .env_remove("GOOSE_WORKSPACE")
        .env_remove("GOOSE_CATALOG")
        .env_remove("GOOSE_CONNECT")
        .env_remove("GOOSE_TOKEN")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "PTY multi-statement test failed:\nstdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn input_alias_elides_project_for_sub_column_pushed_agg_and_metadata_fold() {
    let home = CliFixture::new();
    let root = &home.0;
    let file = root.join("t.goose");
    let file_str = file.to_string_lossy().to_string();

    let copy = goose(root)
        .args([
            "-c",
            &format!(
                "COPY (SELECT i AS id, repeat('x', 10) AS s FROM range(1000) r(i)) \
                 TO '{file_str}' WITH (FORMAT GOOSE, OVERWRITE TRUE)"
            ),
        ])
        .output()
        .unwrap();
    assert!(
        copy.status.success(),
        "COPY failed:\nstderr={}",
        String::from_utf8_lossy(&copy.stderr)
    );

    let run_explain = |args: &[&str]| -> String {
        let out = goose(root).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "EXPLAIN failed for {args:?}:\nstderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    };

    let input_arg = format!("t={file_str}");

    // 1. SubColumnProjection (`s:CharLen`) and zero ProjectExec under `--input`.
    let explain_len = run_explain(&[
        "--input",
        &input_arg,
        "-c",
        "EXPLAIN SELECT AVG(LENGTH(s)) FROM t",
    ]);
    assert!(
        explain_len.contains("s:CharLen") && !explain_len.contains("ProjectExec"),
        "expected s:CharLen without ProjectExec under --input:\n{explain_len}"
    );

    // 2. Filtered numeric MIN/MAX keeps HashAggExec directly over MorselScanExec (no ProjectExec).
    let explain_filtered_agg = run_explain(&[
        "--input",
        &input_arg,
        "-c",
        "EXPLAIN SELECT MIN(id), MAX(id) FROM t WHERE id % 2 = 0",
    ]);
    assert!(
        explain_filtered_agg.contains("HashAggExec")
            && explain_filtered_agg.contains("MorselScanExec")
            && !explain_filtered_agg.contains("ProjectExec"),
        "expected direct HashAggExec -> MorselScanExec without ProjectExec:\n{explain_filtered_agg}"
    );

    // 3. Unfiltered COUNT(*) + numeric MIN/MAX folds straight to ValuesExec (0 scan morsels).
    let explain_folded = run_explain(&[
        "--input",
        &input_arg,
        "-c",
        "EXPLAIN SELECT MIN(id), MAX(id), COUNT(*) FROM t",
    ]);
    assert!(
        explain_folded.contains("ValuesExec")
            && !explain_folded.contains("MorselScanExec")
            && !explain_folded.contains("ProjectExec"),
        "expected metadata ValuesExec fold without scan or ProjectExec:\n{explain_folded}"
    );
    let res = report(
        root,
        &[
            "--format",
            "json",
            "--input",
            &input_arg,
            "-c",
            "SELECT MIN(id), MAX(id), COUNT(*) FROM t",
        ],
    );
    assert_eq!(res["rows"], json!([[0, 999, 1000]]));
}
