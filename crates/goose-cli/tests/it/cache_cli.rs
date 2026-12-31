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

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

use crate::common::CliFixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_sql_reopens_warm_object_caches_with_clean_stdio() {
    let fixture = CliFixture::new();
    let parquet = fixture.0.join("events.parquet");
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let rows: Vec<_> = (1..=1000).map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &rows).unwrap();
    let batch = RowVector::new(schema.clone(), vec![column]).unwrap();
    goose_io::write_parquet_file(&parquet, &schema, &[batch], 256).unwrap();
    let payload = std::fs::read(parquet).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let remote = format!(
        "http://{}/events.parquet?fixture=1",
        listener.local_addr().unwrap()
    );
    let gets = Arc::new(AtomicUsize::new(0));
    let origin_gets = Arc::clone(&gets);
    let server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let payload = payload.clone();
            let gets = Arc::clone(&origin_gets);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut chunk = [0; 1024];
                while !request.ends_with(b"\r\n\r\n") {
                    let Ok(n) = stream.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 || request.len() > 8192 {
                        return;
                    }
                    request.extend_from_slice(&chunk[..n]);
                }
                let head = request.starts_with(b"HEAD ");
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"fixture-v1\"\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                if stream.write_all(header.as_bytes()).await.is_ok() && !head {
                    gets.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.write_all(&payload).await;
                }
            });
        }
    });

    let sql = format!("SELECT SUM(n) AS total FROM read_parquet('{remote}')");
    let cache = fixture.0.join("cache");
    let cache_subdir = "sql";
    for (enabled, warm) in [(false, false), (true, false), (true, true)] {
        let before = gets.load(Ordering::SeqCst);
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_goose"));
        cmd.args(["--threads", "2"])
            .current_dir(&fixture.0)
            .env_remove("GOOSE_CONNECT")
            .env_remove("GOOSE_CATALOG")
            .env_remove("GOOSE_WORKSPACE")
            .env_remove("GOOSE_CACHE_DIR")
            .env_remove("GOOSE_SCRATCH_DIR");
        crate::common::clear_agent_env(&mut cmd);
        if enabled {
            cmd.arg("--cache-dir").arg(&cache).args([
                "--cache-disk",
                "64MiB",
                "--cache-memory",
                "96MiB",
            ]);
        }
        let output = cmd
            .args(["--format", "jsonl", "-c", &sql])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            output.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result, json!({"total": 500500}));
        let count = gets.load(Ordering::SeqCst) - before;
        if !enabled {
            assert!(!cache.join(cache_subdir).exists());
        } else {
            assert!(cache.join(cache_subdir).is_dir());
        }
        if warm {
            assert_eq!(count, 0, "warm {cache_subdir} fetched the object again");
        } else {
            assert!(count > 0, "cold {cache_subdir} did not reach the origin");
        }
    }
    server.abort();
}
