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

//! The PostgreSQL listener as started by `goose serve` and `goose flock up`.

use std::io::BufRead;
use std::io::BufReader;
use std::io::Read;
use std::io::Write;
use std::net::TcpStream;
use std::process::Command;
use std::process::Stdio;
use std::time::Duration;

use crate::common::CliFixture;
use crate::common::ServerGuard;

/// Starts a session and returns the first message kind together with its code.
fn greet(addr: &str) -> (TcpStream, u8, i32) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let body = b"\0\x03\0\0user\0ada\0\0";
    stream
        .write_all(&(body.len() as i32 + 4).to_be_bytes())
        .unwrap();
    stream.write_all(body).unwrap();
    let mut head = [0; 9];
    stream.read_exact(&mut head).unwrap();
    let code = i32::from_be_bytes(head[5..].try_into().unwrap());
    (stream, head[0], code)
}

#[cfg(unix)]
#[test]
fn serve_announces_the_pg_port_and_stops_on_sigterm() {
    for connected in [false, true] {
        check_shutdown(connected);
    }
}

#[cfg(unix)]
fn check_shutdown(connected: bool) {
    let mut server = ServerGuard(
        Command::new(env!("CARGO_BIN_EXE_goose"))
            .env_remove("RUST_LOG")
            .env("GOOSE_PG_PORT", "1")
            .args(["serve", "--http", "127.0.0.1:0", "--pg-port", "0"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut stderr = BufReader::new(server.0.stderr.take().unwrap()).lines();
    let addr = stderr
        .by_ref()
        .map_while(Result::ok)
        .find_map(|line| {
            line.split_once("PostgreSQL clients : ")
                .map(|p| p.1.to_owned())
        })
        .expect("the server announces its PostgreSQL address");
    let session = connected.then(|| {
        let (session, kind, code) = greet(&addr);
        assert_eq!((kind, code), (b'R', 0));
        session
    });

    // Signal immediately at readiness, without first spawning another process.
    // SAFETY: this is our own child and it has not been reaped.
    let sent = unsafe { libc::kill(server.0.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(sent, 0);
    let log = std::thread::spawn(move || stderr.map_while(Result::ok).count());
    if let Some(mut session) = session {
        let mut rest = Vec::new();
        session.read_to_end(&mut rest).unwrap();
        let code = b"C57P01\0";
        assert!(rest.windows(code.len()).any(|w| w == code), "{rest:?}");
    }
    let status = server.0.wait().unwrap();
    assert!(status.success(), "connected={connected}, exit={status}");
    log.join().unwrap();
}

#[test]
fn flock_up_reports_its_pg_address() {
    let home = CliFixture::new();
    let flock = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_goose"))
            .env("HOME", &home.0)
            .env("GOOSE_FLOCK_DIR", home.0.join("flocks"))
            .args(["flock"])
            .args(args)
            .args(["pg", "--format", "json"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    let up = flock(&["up", "--threads", "1", "--pg-port", "0"]);
    let addr = up["pg_addr"].as_str().unwrap().to_owned();
    // A Flock always authenticates its clients.
    let (_session, kind, code) = greet(&addr);
    let status = flock(&["status"]);
    flock(&["down"]);
    assert_eq!((kind, code), (b'R', 3));
    assert_eq!(status["pg_addr"], addr.as_str());
}
