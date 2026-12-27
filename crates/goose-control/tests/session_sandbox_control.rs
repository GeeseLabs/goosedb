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

use std::sync::Arc;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::MemoryJobStore;
use goose_control::PgWireServer;
use goose_control::ResultCacheConfig;
use goose_ir::ErrorCode;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

#[test]
fn control_plane_enforces_sandbox_deescalation_and_lock() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("data.csv");
    std::fs::write(
        &csv,
        "id,val\n1,aaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n2,bbbbbbbbbbbbbbbbbbbbbbbbbbbbbb\n",
    )
    .unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..ControlPlaneConfig::default()
    });

    // 1. SHOW SETTINGS works and returns all 8 session settings; legacy SHOW sandbox is rejected.
    assert!(
        control
            .execute_sql("SHOW sandbox", None)
            .unwrap_err()
            .message
            .contains("SHOW SETTINGS")
    );
    let res = control.execute_sql("SHOW SETTINGS", None).unwrap();
    assert_eq!(res.total_rows, 8);

    // 2. De-escalate to read-only + deny-local + lock, then verify writes, local scans, and
    //    unlocking all fail closed with AccessDenied.
    control
        .execute_sql("SET sandbox_read_only = true", None)
        .unwrap();
    let write_err = control
        .execute_sql("CREATE TABLE blocked (x INT)", None)
        .unwrap_err();
    assert_eq!(write_err.code, ErrorCode::AccessDenied, "{write_err}");

    control
        .execute_sql("SET sandbox_deny_local = true", None)
        .unwrap();
    let local_err = control
        .execute_sql(&format!("SELECT * FROM '{}'", csv.display()), None)
        .unwrap_err();
    assert_eq!(local_err.code, ErrorCode::AccessDenied, "{local_err}");

    control
        .execute_sql("SET sandbox_lock = true", None)
        .unwrap();
    let unlock_err = control
        .execute_sql("SET sandbox_lock = false", None)
        .unwrap_err();
    assert_eq!(unlock_err.code, ErrorCode::AccessDenied, "{unlock_err}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sandbox_limits_bypass_uncapped_result_cache() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("cached.csv");
    let mut payload = String::from("id,body\n");
    for i in 0..200 {
        payload.push_str(&format!("{i},zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\n"));
    }
    std::fs::write(&csv, payload).unwrap();

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        result_cache: ResultCacheConfig::enabled(),
        ..ControlPlaneConfig::default()
    });
    let scan_sql = format!("SELECT COUNT(*) FROM '{}'", csv.display());

    // 1. Warm the result cache while uncapped and confirm a genuine cache hit.
    let first = control.execute_sql(&scan_sql, Some(10)).unwrap();
    assert!(!first.result_cache_hit);
    let second = control.execute_sql(&scan_sql, Some(10)).unwrap();
    assert!(
        second.result_cache_hit,
        "expected result cache hit before sandbox tightening; stats={:?}",
        control.result_cache_stats()
    );

    // 2. Also warm a recursive CTE on the same ControlPlane.
    let rec_sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 50) SELECT MAX(n) FROM t";
    control.execute_sql(rec_sql, Some(10)).unwrap();
    let hits_before = control.result_cache_stats().hits;

    // 3. Tighten sandbox_max_scan_bytes + sandbox_max_recursion_depth and seal; re-running both
    //    cached queries MUST bypass the uncapped result cache and fail under the sandbox!
    control
        .execute_sql("SET sandbox_max_scan_bytes = 64", None)
        .unwrap();
    control
        .execute_sql("SET sandbox_max_recursion_depth = 5", None)
        .unwrap();
    control
        .execute_sql("SET sandbox_lock = true", None)
        .unwrap();

    let scan_err = control.execute_sql(&scan_sql, Some(10)).unwrap_err();
    assert!(
        scan_err.message.contains("max_scan_bytes"),
        "expected max_scan_bytes failure instead of cached result, got: {scan_err}"
    );
    let rec_err = control.execute_sql(rec_sql, Some(10)).unwrap_err();
    assert!(
        rec_err.message.to_ascii_lowercase().contains("recursion"),
        "expected recursion depth failure instead of cached result, got: {rec_err}"
    );
    assert_eq!(
        control.result_cache_stats().hits,
        hits_before,
        "sandboxed queries must never serve uncapped result cache hits"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

async fn pg_send_startup(stream: &mut TcpStream) {
    let mut payload = Vec::new();
    payload.extend_from_slice(&(3_i32 << 16).to_be_bytes());
    payload.extend_from_slice(b"user\0sandbox\0\0");
    let len = (payload.len() + 4) as i32;
    stream.write_all(&len.to_be_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    let _ = pg_read_until_ready(stream).await;
}

async fn pg_query(stream: &mut TcpStream, sql: &str) -> (bool, Vec<Vec<String>>, String) {
    let mut payload = sql.as_bytes().to_vec();
    payload.push(0);
    let len = (payload.len() + 4) as i32;
    stream.write_all(b"Q").await.unwrap();
    stream.write_all(&len.to_be_bytes()).await.unwrap();
    stream.write_all(&payload).await.unwrap();
    pg_read_until_ready(stream).await
}

async fn pg_read_until_ready(stream: &mut TcpStream) -> (bool, Vec<Vec<String>>, String) {
    let mut had_error = false;
    let mut rows = Vec::new();
    let mut err_msg = String::new();
    loop {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).await.unwrap();
        let kind = hdr[0];
        let len = i32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize - 4;
        let mut body = vec![0u8; len];
        stream.read_exact(&mut body).await.unwrap();
        match kind {
            b'D' => {
                let cols = i16::from_be_bytes([body[0], body[1]]) as usize;
                let mut pos = 2;
                let mut row = Vec::with_capacity(cols);
                for _ in 0..cols {
                    let flen = i32::from_be_bytes([
                        body[pos],
                        body[pos + 1],
                        body[pos + 2],
                        body[pos + 3],
                    ]);
                    pos += 4;
                    if flen < 0 {
                        row.push("NULL".into());
                    } else {
                        let end = pos + flen as usize;
                        row.push(String::from_utf8_lossy(&body[pos..end]).into_owned());
                        pos = end;
                    }
                }
                rows.push(row);
            }
            b'E' => {
                had_error = true;
                err_msg.push_str(&String::from_utf8_lossy(&body));
            }
            b'Z' => return (had_error, rows, err_msg),
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_persists_connection_sandbox_and_blocks_quoted_reset_and_discard() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        ..ControlPlaneConfig::default()
    })
    .with_job_store(Arc::new(MemoryJobStore::new(100)), Default::default())
    .unwrap();

    let server = PgWireServer::bind("127.0.0.1:0".parse().unwrap(), control)
        .await
        .unwrap();
    let addr = server.local_addr();
    let (shutdown, guard) = asyncband::shutdown::new();
    let task = tokio::spawn(server.serve(guard.watch()));

    let mut stream = TcpStream::connect(addr).await.unwrap();
    pg_send_startup(&mut stream).await;

    // 1. Multi-statement SimpleQuery: sandbox_read_only + sandbox_lock MUST persist and block
    //    CREATE TABLE in the same message AND across subsequent messages.
    let (had_err, _, err_msg) = pg_query(
        &mut stream,
        "SET sandbox_read_only = true; SET sandbox_lock = true; CREATE TABLE pwned (x INT)",
    )
    .await;
    assert!(
        had_err,
        "expected CREATE TABLE to fail under sandbox_read_only"
    );
    assert!(
        err_msg.to_ascii_lowercase().contains("read-only"),
        "unexpected error: {err_msg}"
    );

    // 2. Subsequent SHOW SETTINGS reflects persisted connection-level locked state.
    let (had_err, rows, err_msg) = pg_query(&mut stream, "SHOW SETTINGS").await;
    assert!(!had_err, "SHOW SETTINGS failed: {err_msg}");
    assert!(
        rows.iter()
            .any(|r| r.len() == 5 && r[0] == "sandbox_read_only" && r[1] == "true" && r[3] == "t"),
        "expected sandbox_read_only=true locked=t, got: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|r| r.len() == 5 && r[0] == "sandbox_lock" && r[1] == "true" && r[3] == "t"),
        "expected sandbox_lock=true locked=t, got: {rows:?}"
    );

    // 3. Quoted RESET "sandbox_lock" and GUC relaxation attempts MUST fail.
    for sql in [
        "RESET \"sandbox_lock\"",
        "RESET sandbox_read_only",
        "SET sandbox_lock = false",
        "SET default_transaction_read_only = off",
        "SET statement_timeout = 0",
        "SET max_recursion_depth = 9999",
    ] {
        let (had_err, _, msg) = pg_query(&mut stream, sql).await;
        assert!(
            had_err,
            "expected {sql} to fail under locked sandbox, got: {msg}"
        );
    }

    // 4. RESET ALL and DISCARD ALL must never weaken the connection-level sandbox.
    for sql in ["RESET ALL", "DISCARD ALL"] {
        let (had_err, _, msg) = pg_query(&mut stream, sql).await;
        assert!(!had_err, "{sql} failed unexpectedly: {msg}");
    }
    let (had_err, _, _) = pg_query(&mut stream, "CREATE TABLE pwned2 (x INT)").await;
    assert!(
        had_err,
        "CREATE TABLE succeeded after RESET ALL / DISCARD ALL"
    );

    let (had_err, rows, err_msg) = pg_query(&mut stream, "SHOW SETTINGS").await;
    assert!(!had_err, "SHOW SETTINGS failed: {err_msg}");
    assert!(
        rows.iter()
            .any(|r| r.len() == 5 && r[0] == "sandbox_read_only" && r[1] == "true" && r[3] == "t"),
        "sandbox_read_only did not survive RESET ALL / DISCARD ALL: {rows:?}"
    );

    // 5. Fresh connection: SET standard GUCs then SET sandbox_lock = true MUST freeze those
    //    existing GUCs so RESET ALL / DISCARD ALL cannot relax them.
    let mut stream2 = TcpStream::connect(addr).await.unwrap();
    pg_send_startup(&mut stream2).await;
    let (had_err, rows, err_msg) = pg_query(
        &mut stream2,
        "SET default_transaction_read_only = on; SET statement_timeout = '50ms'; SET max_recursion_depth = 5; SET sandbox_lock = true; SHOW SETTINGS",
    )
    .await;
    assert!(!had_err, "locking existing GUCs failed: {err_msg}");
    assert!(
        rows.iter()
            .any(|r| r.len() == 5 && r[0] == "sandbox_read_only" && r[1] == "true" && r[3] == "t"),
        "expected locked sandbox_read_only=true, got: {rows:?}"
    );
    assert!(
        rows.iter()
            .any(|r| r.len() == 5 && r[0] == "sandbox_timeout_ms" && r[1] == "50" && r[3] == "t"),
        "expected locked sandbox_timeout_ms=50, got: {rows:?}"
    );
    assert!(
        rows.iter().any(|r| r.len() == 5
            && r[0] == "sandbox_max_recursion_depth"
            && r[1] == "5"
            && r[3] == "t"),
        "expected locked sandbox_max_recursion_depth=5, got: {rows:?}"
    );
    for sql in ["RESET ALL", "DISCARD ALL"] {
        let (had_err, _, msg) = pg_query(&mut stream2, sql).await;
        assert!(!had_err, "{sql} failed unexpectedly: {msg}");
    }
    let (had_err, _, _) = pg_query(&mut stream2, "CREATE TABLE pwned3 (x INT)").await;
    assert!(
        had_err,
        "CREATE TABLE succeeded after locking default_transaction_read_only + RESET ALL"
    );
    let (had_err, _, _) = pg_query(
        &mut stream2,
        "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 50) SELECT MAX(n) FROM t",
    )
    .await;
    assert!(
        had_err,
        "depth-50 recursion succeeded after locking max_recursion_depth=5 + RESET ALL"
    );

    drop(stream2);
    drop(stream);
    shutdown.request_shutdown();
    let _ = task.await;
}
