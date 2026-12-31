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
use std::path::PathBuf;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

pub fn clear_agent_env(cmd: &mut Command) {
    cmd.env_remove("GOOSE_AGENT_MODE");
    for var in [
        "AI_AGENT",
        "CLAUDECODE",
        "CLAUDE_CODE",
        "CODEX_CI",
        "CODEX_SANDBOX",
        "CURSOR_AGENT",
        "ANTIGRAVITY_AGENT",
        "WINDSURF_AGENT",
        "OPENCODE",
        "AIDER",
    ] {
        cmd.env_remove(var);
    }
}

pub fn goose_bin() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
    clear_agent_env(&mut cmd);
    cmd
}

pub struct CliFixture(pub PathBuf);
impl CliFixture {
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(goose_io::new_run_id());
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for CliFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub struct ServerGuard(pub Child);
impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub fn start_server(command: Command, args: &[&str]) -> (ServerGuard, String) {
    let (server, url, _logs) = start_server_with_logs(command, args);
    (server, url)
}

pub fn start_server_with_logs(
    mut command: Command,
    args: &[&str],
) -> (ServerGuard, String, std::sync::mpsc::Receiver<String>) {
    let mut server = ServerGuard(
        command
            .args(["serve", "--http", "127.0.0.1:0"])
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let stderr = server.0.stderr.take().unwrap();
    let (ready, endpoint) = std::sync::mpsc::channel();
    let (log_tx, log_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut ready = Some(ready);
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            eprintln!("{line}");
            let _ = log_tx.send(line.clone());
            let Some(url) = line.trim_start().strip_prefix("Console & HTTP API : ") else {
                continue;
            };
            if let Some(ready) = ready.take() {
                let _ = ready.send(url.trim_end_matches('/').to_owned());
            }
        }
    });
    let url = endpoint
        .recv_timeout(Duration::from_secs(5))
        .expect("Server did not announce its HTTP endpoint");
    (server, url, log_rx)
}

pub fn pipe(mut cmd: Command, args: &[&str], input: &str) -> String {
    let mut child = cmd
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(input.as_bytes())
        .unwrap();
    let result = child.wait_with_output().unwrap();
    assert!(
        result.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&result.stdout),
        String::from_utf8_lossy(&result.stderr),
    );
    String::from_utf8(result.stdout).unwrap()
}
