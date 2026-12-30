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
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

struct Client {
    stream: TcpStream,
    _shutdown: asyncband::shutdown::Shutdown,
}

impl Client {
    async fn connect(setup: Option<&str>) -> Self {
        let control = ControlPlane::new(ControlPlaneConfig {
            mode: "serve".into(),
            allow_local_paths: true,
            num_threads: 2,
            ..Default::default()
        })
        .with_job_store(Arc::new(MemoryJobStore::new(50)), Default::default())
        .unwrap();
        if let Some(sql) = setup {
            control.execute_sql(sql, None).unwrap();
        }
        let server = PgWireServer::bind("127.0.0.1:0".parse().unwrap(), control)
            .await
            .unwrap();
        let addr = server.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        tokio::spawn(server.serve(guard.watch()));
        let mut client = Self {
            stream: TcpStream::connect(addr).await.unwrap(),
            _shutdown: shutdown,
        };
        client.send(0, b"\0\x03\0\0user\0ada\0\0").await;
        client.replies().await;
        client
    }

    async fn send(&mut self, kind: u8, data: &[u8]) {
        if kind != 0 {
            self.stream.write_u8(kind).await.unwrap();
        }
        self.stream.write_u32(4 + data.len() as u32).await.unwrap();
        self.stream.write_all(data).await.unwrap();
    }

    async fn replies(&mut self) -> Vec<(u8, Vec<u8>)> {
        let mut replies = Vec::new();
        loop {
            let kind = self.stream.read_u8().await.unwrap();
            let mut data = vec![0; self.stream.read_u32().await.unwrap() as usize - 4];
            self.stream.read_exact(&mut data).await.unwrap();
            replies.push((kind, data));
            if kind == b'Z' {
                return replies;
            }
        }
    }

    async fn query(&mut self, sql: &str, kind: u8) -> Vec<u8> {
        self.send(b'Q', format!("{sql}\0").as_bytes()).await;
        let replies = self.replies().await;
        replies
            .iter()
            .find(|r| r.0 == kind)
            .unwrap_or_else(|| panic!("{sql}: {replies:?}"))
            .1
            .clone()
    }
}

#[tokio::test]
async fn comments_and_probes() {
    let mut client = Client::connect(None).await;
    for (sql, status) in [
        ("BEGIN /*trace*/;", "T"),
        ("SELECT * FROM missing_table", "E"),
        ("ROLLBACK /* outer /*nested*/ */ --done", "I"),
        ("START/**/TRANSACTION --note\n READ ONLY", "T"),
        ("END /*done*/", "I"),
    ] {
        assert_eq!(client.query(sql, b'Z').await, status.as_bytes(), "{sql}");
    }
    for sql in [
        "SELECT 'pg_type to_regtype(' AS msg",
        "SELECT E'pg_type to_regtype('",
        "SELECT $tag$pg_type to_regtype($tag$",
        "SELECT 'pg_type to_regtype(' AS \"pg_type to_regtype(\"",
        "SELECT 'pg_type to_regtype(' /* pg_type to_regtype( */",
    ] {
        assert_eq!(&client.query(sql, b'D').await[6..], b"pg_type to_regtype(");
    }
    assert!(
        client.query("SELECT version() \"雪\"", b'T').await[2..].starts_with("雪\0".as_bytes())
    );
    client
        .query("SET/**/application_name = 'a--b/*c*/' /*x*/", b'C')
        .await;
    assert_eq!(
        &client.query("SHOW/**/application_name", b'D').await[6..],
        b"a--b/*c*/"
    );
    let probe = "SELECT oid FROM pg_type WHERE oid = to_regtype/**/('x')";
    assert_eq!(client.query(probe, b'C').await, b"SELECT 0\0");

    // Single-quoted GUC lists accept non-SQL identifier payloads without re-lexing as SQL.
    for (set_sql, expected) in [
        ("SET search_path = 'my-schema'", "\"my-schema\""),
        ("SET search_path = '2026_q1'", "\"2026_q1\""),
        ("SET search_path = 'a--b'", "\"a--b\""),
        (
            "SET search_path = 'my-schema, 2026_q1, \"My--Schema\", a--b'",
            "\"my-schema\", \"2026_q1\", \"My--Schema\", \"a--b\"",
        ),
    ] {
        assert_eq!(client.query(set_sql, b'C').await, b"SET\0", "{set_sql}");
        assert_eq!(
            &client.query("SHOW search_path", b'D').await[6..],
            expected.as_bytes(),
            "{set_sql}"
        );
    }
    // Unquoted duration literals work on SET statements while invalid SQL queries still error.
    for (set_sql, expected) in [
        ("SET statement_timeout = 500ms", "500ms"),
        ("SET SESSION statement_timeout TO 2s /* note */;", "2s"),
        ("SET statement_timeout = 1min", "1min"),
    ] {
        assert_eq!(client.query(set_sql, b'C').await, b"SET\0", "{set_sql}");
        assert_eq!(
            &client.query("SHOW statement_timeout", b'D').await[6..],
            expected.as_bytes(),
            "{set_sql}"
        );
    }
    assert!(!client.query("SELECT 500ms", b'E').await.is_empty());
}

#[tokio::test]
async fn write_counts() {
    let dir = tempfile::tempdir().unwrap();
    let create = format!(
        "CREATE TABLE items USING ICEBERG LOCATION '{}' AS SELECT 1 AS id UNION ALL SELECT 2",
        dir.path().join("items").display()
    );
    let mut client = Client::connect(Some(&create)).await;
    for (sql, tag) in [
        ("UPDATE items SET id = id + 1", "UPDATE 2"),
        ("DELETE FROM items WHERE id = 1", "DELETE 0"),
        ("DELETE FROM items WHERE id = 2", "DELETE 1"),
        (
            "MERGE INTO items t USING (SELECT 4 AS id) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id) VALUES (s.id)",
            "MERGE 1",
        ),
    ] {
        assert_eq!(client.query(sql, b'C').await, format!("{tag}\0").as_bytes());
    }
}

#[tokio::test]
async fn names_and_inferred_type_vectors_share_the_portal_budget() {
    let mut client = Client::connect(None).await;
    let name = "x".repeat(15 << 20);
    client
        .send(b'P', format!("{name}\0SELECT 1\0\0\0").as_bytes())
        .await;
    client.send(b'P', b"s\0SELECT 1\0\0\0").await;
    client
        .send(b'B', format!("{name}\0s\0\0\0\0\0\0\0").as_bytes())
        .await;
    // The final name fits, but the two 65,535-element OID vectors do not.
    client
        .send(
            b'P',
            format!("{}\0SELECT $65535\0\0\0", "y".repeat(1800 << 10)).as_bytes(),
        )
        .await;
    client.send(b'S', &[]).await;
    let replies = client.replies().await;
    assert_eq!(replies.iter().map(|r| r.0).collect::<Vec<_>>(), b"112EZ");
    assert!(replies[3].1.windows(6).any(|w| w == b"C53400"));
}
