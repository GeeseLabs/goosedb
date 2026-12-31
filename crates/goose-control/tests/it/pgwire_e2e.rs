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

//! Speaks PostgreSQL protocol 3.0 to the listener over TCP, without a client library.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::AuthState;
use goose_control::BearerToken;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobOptions;
use goose_control::JobState;
use goose_control::JobStoreTier;
use goose_control::MemoryJobStore;
use goose_control::PgWireServer;
use goose_control::jobs::Authenticator;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::common::test_dir::TestDir;
use crate::jobs_http::register_paced_source;

const V3: i32 = 3 << 16;
const SSL: i32 = 80_877_103;
const CANCEL: i32 = 80_877_102;
const PATIENCE: Duration = Duration::from_secs(20);

struct Server {
    addr: std::net::SocketAddr,
    control: ControlPlane,
    shutdown: asyncband::shutdown::Shutdown,
    task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
}

impl Server {
    async fn start(control: ControlPlane) -> Self {
        let server = PgWireServer::bind("127.0.0.1:0".parse().unwrap(), control.clone())
            .await
            .unwrap();
        let addr = server.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        let task = tokio::spawn(server.serve(guard.watch()));
        Self {
            addr,
            control,
            shutdown,
            task,
        }
    }

    async fn client(&self) -> Client {
        self.login("").await
    }

    async fn login(&self, password: &str) -> Client {
        let mut client = Client::open(self.addr).await;
        let replies = client.start(V3, &[("user", "ada")], password).await;
        assert_eq!(kinds(&replies).last(), Some(&'Z'), "{replies:?}");
        client.key = replies
            .iter()
            .find(|r| r.kind == 'K')
            .map(|r| r.body.clone())
            .unwrap();
        client
    }
}

fn plane(config: ControlPlaneConfig, options: JobOptions) -> ControlPlane {
    ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 2,
        ..config
    })
    .with_job_store(Arc::new(MemoryJobStore::new(100)), options)
    .unwrap()
}

fn open_plane() -> ControlPlane {
    plane(Default::default(), Default::default())
}

fn principal(subject: &str, scopes: &[&str]) -> Principal {
    Principal {
        subject: subject.into(),
        tenant: "blue".into(),
        scopes: scopes.iter().map(|s| s.to_string()).collect(),
        ..Principal::operator()
    }
}

fn tokens(entries: Vec<(&str, Principal)>) -> Authenticator {
    let mut table = StaticTokens::default();
    for (token, principal) in entries {
        table.add(token, principal).unwrap();
    }
    Authenticator::Static(table)
}

#[derive(Debug, Clone, PartialEq)]
struct Reply {
    kind: char,
    body: Vec<u8>,
}

impl Reply {
    /// The value of an error field, such as `C` for the SQLSTATE.
    fn field(&self, code: char) -> Option<String> {
        assert_eq!(self.kind, 'E', "{self:?}");
        self.body
            .split(|b| *b == 0)
            .filter(|f| !f.is_empty())
            .find(|f| f[0] == code as u8)
            .map(|f| String::from_utf8(f[1..].to_vec()).unwrap())
    }

    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body)
            .trim_end_matches('\0')
            .replace('\0', "=")
    }

    fn values(&self) -> Vec<Option<Vec<u8>>> {
        assert_eq!(self.kind, 'D');
        let mut rest = &self.body[2..];
        let mut values = Vec::new();
        while !rest.is_empty() {
            let length = i32::from_be_bytes(rest[..4].try_into().unwrap());
            rest = &rest[4..];
            values.push((length >= 0).then(|| rest[..length as usize].to_vec()));
            rest = &rest[length.max(0) as usize..];
        }
        assert_eq!(
            values.len(),
            usize::from(u16::from_be_bytes([self.body[0], self.body[1]]))
        );
        values
    }

    /// `name:oid:modifier:format` for every described column.
    fn columns(&self) -> Vec<String> {
        assert_eq!(self.kind, 'T', "{self:?}");
        let mut rest = &self.body[2..];
        let mut columns = Vec::new();
        while !rest.is_empty() {
            let end = rest.iter().position(|b| *b == 0).unwrap();
            let name = String::from_utf8(rest[..end].to_vec()).unwrap();
            let fixed = &rest[end + 1..];
            let oid = u32::from_be_bytes(fixed[6..10].try_into().unwrap());
            let modifier = i32::from_be_bytes(fixed[12..16].try_into().unwrap());
            columns.push(format!("{name}:{oid}:{modifier}:{}", fixed[17]));
            rest = &fixed[18..];
        }
        columns
    }
}

fn kinds(replies: &[Reply]) -> Vec<char> {
    replies.iter().map(|r| r.kind).collect()
}

fn rows(replies: &[Reply]) -> Vec<Vec<String>> {
    replies
        .iter()
        .filter(|r| r.kind == 'D')
        .map(|r| {
            r.values()
                .into_iter()
                .map(|v| v.map_or("NULL".into(), |v| String::from_utf8(v).unwrap()))
                .collect()
        })
        .collect()
}

fn sqlstate(replies: &[Reply]) -> String {
    let error = replies.iter().find(|r| r.kind == 'E');
    error
        .unwrap_or_else(|| panic!("expected an error: {replies:?}"))
        .field('C')
        .unwrap()
}

fn status(replies: &[Reply]) -> char {
    let last = replies.last().unwrap();
    assert_eq!(last.kind, 'Z', "{replies:?}");
    last.body[0] as char
}

fn cstr(text: &str) -> Vec<u8> {
    [text.as_bytes(), &[0]].concat()
}

fn frame(kind: char, body: &[u8]) -> Vec<u8> {
    let length = (body.len() as i32 + 4).to_be_bytes();
    [&[kind as u8], &length[..], body].concat()
}

fn parse(name: &str, sql: &str, types: &[u32]) -> Vec<u8> {
    let mut body = [cstr(name), cstr(sql)].concat();
    body.extend((types.len() as u16).to_be_bytes());
    body.extend(types.iter().flat_map(|t| t.to_be_bytes()));
    frame('P', &body)
}

/// Binds the unnamed portal. `binary` applies to every parameter and result column.
fn bind(statement: &str, values: &[Option<&[u8]>], binary: bool) -> Vec<u8> {
    bind_portal("", statement, values, binary)
}

fn bind_portal(portal: &str, statement: &str, values: &[Option<&[u8]>], binary: bool) -> Vec<u8> {
    let mut body = [cstr(portal), cstr(statement)].concat();
    let format = [0, 1, 0, u8::from(binary)];
    body.extend(format);
    body.extend((values.len() as u16).to_be_bytes());
    for value in values {
        body.extend(value.map_or(-1, |v| v.len() as i32).to_be_bytes());
        body.extend(value.unwrap_or_default());
    }
    body.extend(format);
    frame('B', &body)
}

fn describe(target: char, name: &str) -> Vec<u8> {
    frame('D', &[&[target as u8], &cstr(name)[..]].concat())
}

fn execute(limit: i32) -> Vec<u8> {
    fetch("", limit)
}

fn fetch(portal: &str, limit: i32) -> Vec<u8> {
    frame('E', &[&cstr(portal)[..], &limit.to_be_bytes()].concat())
}

fn sync() -> Vec<u8> {
    frame('S', &[])
}

struct Client {
    stream: TcpStream,
    key: Vec<u8>,
}

impl Client {
    async fn open(addr: std::net::SocketAddr) -> Self {
        Self {
            stream: TcpStream::connect(addr).await.unwrap(),
            key: Vec::new(),
        }
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.unwrap();
    }

    async fn packet(&mut self, code: i32, body: &[u8]) {
        let length = (body.len() as i32 + 8).to_be_bytes();
        self.send(&[&length[..], &code.to_be_bytes(), body].concat())
            .await;
    }

    /// Sends a startup packet and answers a password request. Reads until the server is
    /// ready or closes the connection.
    async fn start(&mut self, version: i32, params: &[(&str, &str)], password: &str) -> Vec<Reply> {
        let mut body: Vec<u8> = params
            .iter()
            .flat_map(|(k, v)| [cstr(k), cstr(v)].concat())
            .collect();
        body.push(0);
        self.packet(version, &body).await;
        let mut replies = Vec::new();
        while let Some(reply) = self.reply().await {
            if reply.kind == 'R' && reply.body == 3_i32.to_be_bytes() {
                self.send(&frame('p', &cstr(password))).await;
            }
            replies.push(reply);
            if replies.last().unwrap().kind == 'Z' {
                break;
            }
        }
        replies
    }

    /// The next message, or `None` once the server has closed the connection.
    async fn reply(&mut self) -> Option<Reply> {
        let read = async {
            let kind = self.stream.read_u8().await.ok()?;
            let length = self.stream.read_i32().await.unwrap();
            let mut body = vec![0; length as usize - 4];
            self.stream.read_exact(&mut body).await.unwrap();
            Some(Reply {
                kind: kind as char,
                body,
            })
        };
        tokio::time::timeout(PATIENCE, read)
            .await
            .expect("no reply from the server")
    }

    async fn until_ready(&mut self) -> Vec<Reply> {
        let mut replies = Vec::new();
        while replies.last().is_none_or(|r: &Reply| r.kind != 'Z') {
            let reply = self.reply().await;
            replies.push(reply.unwrap_or_else(|| panic!("closed after {replies:?}")));
        }
        replies
    }

    async fn query(&mut self, sql: &str) -> Vec<Reply> {
        self.send(&frame('Q', &cstr(sql))).await;
        self.until_ready().await
    }

    async fn batch(&mut self, messages: &[Vec<u8>]) -> Vec<Reply> {
        self.send(&messages.concat()).await;
        self.until_ready().await
    }

    /// Asserts that the server reported a fatal error and closed the connection.
    async fn closed_with(&mut self, code: &str) {
        let error = self.reply().await.expect("an error before the close");
        assert_eq!(error.field('C').as_deref(), Some(code), "{error:?}");
        assert_eq!(error.field('S').as_deref(), Some("FATAL"));
        assert_eq!(self.reply().await, None);
    }
}

#[tokio::test]
async fn startup_negotiates_encryption_versions_and_settings() {
    let server = Server::start(open_plane()).await;
    let mut client = Client::open(server.addr).await;
    for code in [SSL, SSL + 1] {
        client.packet(code, &[]).await;
        assert_eq!(client.stream.read_u8().await.unwrap(), b'N');
    }
    let params = [("user", "ada"), ("application_name", "suite")];
    let replies = client.start(V3, &params, "").await;
    assert_eq!(replies[0].body, 0_i32.to_be_bytes());
    let settings: Vec<_> = replies
        .iter()
        .filter(|r| r.kind == 'S')
        .map(Reply::text)
        .collect();
    for expected in [
        "client_encoding=UTF8",
        "standard_conforming_strings=on",
        "DateStyle=ISO, MDY",
        "application_name=suite",
    ] {
        assert!(settings.iter().any(|s| s == expected), "{settings:?}");
    }
    assert!(settings.iter().any(|s| s.starts_with("server_version=")));
    assert_eq!(replies[replies.len() - 2].kind, 'K');
    assert_eq!(status(&replies), 'I');

    // A newer minor version continues with 3.0. Options apply session settings.
    let mut newer = Client::open(server.addr).await;
    let params = [
        ("user", "ada"),
        ("_pq_.extra", "1"),
        ("options", "-c default_transaction_read_only=on"),
    ];
    let replies = newer.start(V3 + 2, &params, "").await;
    assert_eq!(replies[0].kind, 'v');
    assert_eq!(status(&replies), 'I');
    let replies = newer.query("CREATE VIEW v AS SELECT 1 AS x").await;
    assert_eq!(sqlstate(&replies), "25006");

    for (version, params, code) in [
        (2 << 16, vec![("user", "ada")], "0A000"),
        (V3, vec![("client_encoding", "'utf-8'")], "28000"),
        (
            V3,
            vec![("user", "a"), ("client_encoding", "LATIN1")],
            "22023",
        ),
        (
            V3,
            vec![("user", "a"), ("replication", "database")],
            "0A000",
        ),
    ] {
        let mut client = Client::open(server.addr).await;
        let replies = client.start(version, &params, "").await;
        assert_eq!(kinds(&replies), ['E'], "{params:?}");
        assert_eq!(sqlstate(&replies), code);
    }

    // Shutdown tells idle clients and ends the listener.
    server.shutdown.request_shutdown();
    client.closed_with("57P01").await;
    server.task.await.unwrap().unwrap();
    assert!(TcpStream::connect(server.addr).await.is_err());
}

#[tokio::test]
async fn authentication_scopes_and_read_only_mode_are_enforced() {
    let options = JobOptions {
        authenticator: Some(tokens(vec![
            ("reader", principal("r", &["query:read"])),
            ("writer", principal("w", &["query:read", "query:write"])),
            ("metrics", principal("m", &["metrics:read"])),
        ])),
        cluster_auth: BearerToken::new("worker-key".into()).unwrap().into(),
        ..Default::default()
    };
    let server = Server::start(plane(Default::default(), options)).await;
    for (password, code) in [
        ("wrong", "28P01"),
        ("", "28P01"),
        ("worker-key", "28P01"),
        ("metrics", "42501"),
    ] {
        let mut client = Client::open(server.addr).await;
        let replies = client.start(V3, &[("user", "r")], password).await;
        assert_eq!(kinds(&replies), ['R', 'E'], "{password}");
        assert_eq!(sqlstate(&replies), code, "{password}");
        assert!(!format!("{replies:?}").contains("wrong"));
    }
    // A query sent instead of the password is refused.
    let mut client = Client::open(server.addr).await;
    client
        .packet(V3, &[cstr("user"), cstr("r"), vec![0]].concat())
        .await;
    client.send(&frame('Q', &cstr("SELECT 1"))).await;
    assert_eq!(client.reply().await.unwrap().kind, 'R');
    client.closed_with("08P01").await;

    let view = "CREATE VIEW v AS SELECT 1 AS x";
    let mut reader = server.login("reader").await;
    assert_eq!(rows(&reader.query("SELECT 41 + 1").await), [["42"]]);
    assert_eq!(sqlstate(&reader.query(view).await), "42501");
    let job = &server.control.jobs.store.list(None, 10)[0];
    assert_eq!(
        (job.tenant_id.as_str(), job.owner_subject.as_str()),
        ("blue", "r")
    );

    // Removing a token ends the sessions that used it at their next request.
    let auth = AuthState {
        authenticator: Some(tokens(vec![("next", principal("n", &["query:read"]))])),
        cluster_auth: BearerToken::new("worker-key".into()).unwrap().into(),
        ..Default::default()
    };
    server
        .control
        .reload_server(None, &Default::default(), auth, None)
        .unwrap();
    reader.send(&frame('Q', &cstr("SELECT 1"))).await;
    reader.closed_with("28P01").await;
    assert_eq!(
        rows(&server.login("next").await.query("SELECT 1").await),
        [["1"]]
    );

    let options = JobOptions {
        read_only: true,
        auth: Some(BearerToken::new("secret".into()).unwrap()),
        ..Default::default()
    };
    let server = Server::start(plane(Default::default(), options)).await;
    let mut client = server.login("secret").await;
    for sql in [
        view,
        "CREATE TABLE t (a INT)",
        "DROP TABLE IF EXISTS t",
        "INSERT INTO t VALUES (1)",
        "COPY (SELECT 1 AS a) TO 'out.parquet'",
    ] {
        assert_eq!(sqlstate(&client.query(sql).await), "25006", "{sql}");
        let messages = [
            parse("", sql, &[]),
            bind("", &[], false),
            execute(0),
            sync(),
        ];
        assert_eq!(sqlstate(&client.batch(&messages).await), "25006", "{sql}");
    }
    assert_eq!(rows(&client.query("SELECT 1").await), [["1"]]);

    let open = PgWireServer::bind("0.0.0.0:0".parse().unwrap(), open_plane()).await;
    assert!(open.is_err(), "an open listener must stay on loopback");
}

const TYPES: &str = "SELECT CAST(7 AS SMALLINT) AS i2, CAST(-5 AS INT) AS i4, \
    CAST(9007199254740993 AS BIGINT) AS i8, CAST(1.5 AS REAL) AS f4, CAST(0.1 AS DOUBLE) AS f8, \
    CAST('ü' AS VARCHAR) AS s, TRUE AS b, DATE '2024-02-29' AS d, \
    TIMESTAMP '1999-12-31 23:59:59.25' AS ts, CAST(-12345.6700 AS DECIMAL(12,4)) AS n, \
    X'00ff' AS bin, CAST(NULL AS INT) AS missing";

#[tokio::test]
async fn simple_queries_encode_types_and_recover_from_errors() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    let replies = client.query(TYPES).await;
    assert_eq!(kinds(&replies), ['T', 'D', 'C', 'Z']);
    let modifier = ((12 << 16) | 4) + 4;
    assert_eq!(
        replies[0].columns(),
        [
            "i2:21:-1:0",
            "i4:23:-1:0",
            "i8:20:-1:0",
            "f4:700:-1:0",
            "f8:701:-1:0",
            "s:25:-1:0",
            "b:16:-1:0",
            "d:1082:-1:0",
            "ts:1184:-1:0",
            &format!("n:1700:{modifier}:0"),
            "bin:17:-1:0",
            "missing:23:-1:0",
        ]
    );
    assert_eq!(
        rows(&replies),
        [[
            "7",
            "-5",
            "9007199254740993",
            "1.5",
            "0.1",
            "ü",
            "t",
            "2024-02-29",
            "1999-12-31 23:59:59.25+00",
            "-12345.6700",
            "\\x00ff",
            "NULL",
        ]]
    );
    assert_eq!(replies[2].text(), "SELECT 1");

    let floats = "SELECT CAST('NaN' AS DOUBLE), CAST('-Infinity' AS DOUBLE), 1e300, FALSE";
    assert_eq!(
        rows(&client.query(floats).await),
        [["NaN", "-Infinity", "1e300", "f"]]
    );

    for empty in ["", " ; ", "-- nothing"] {
        assert_eq!(kinds(&client.query(empty).await), ['I', 'Z'], "{empty:?}");
    }
    let replies = client
        .query("SELECT 1; SELECT 'a;b' AS s; SELECT 3 WHERE FALSE")
        .await;
    assert_eq!(
        kinds(&replies),
        ['T', 'D', 'C', 'T', 'D', 'C', 'T', 'C', 'Z']
    );
    assert_eq!(rows(&replies), [["1"], ["a;b"]]);

    // The position counts characters across the whole query string.
    let sql = "SELECT 'é'; SELECT nope FROM (SELECT 1 AS a) t; SELECT 2";
    let replies = client.query(sql).await;
    assert_eq!(kinds(&replies), ['T', 'D', 'C', 'E', 'Z']);
    let position = replies[3].field('P').unwrap().parse::<usize>().unwrap();
    let at: String = sql.chars().skip(position - 1).take(4).collect();
    assert_eq!(at, "nope");
    assert_eq!(sqlstate(&replies), "42703");
    for (sql, code) in [
        ("SELEC 1", "42601"),
        ("SELECT * FROM absent", "42P01"),
        ("SELECT 'a' + 1", "42804"),
        ("SELECT 'unterminated", "42601"),
        ("CREATE TEMP TABLE t AS SELECT 1 AS a", "42601"),
    ] {
        let replies = client.query(sql).await;
        assert_eq!(sqlstate(&replies), code, "{sql}: {replies:?}");
        assert_eq!(status(&replies), 'I');
        assert_eq!(rows(&client.query("SELECT 1").await), [["1"]]);
    }

    // Results larger than one chunk arrive complete and in order.
    let many = "SELECT i FROM generate_series(1, 50000) AS t(i) ORDER BY i";
    let replies = client.query(many).await;
    let values: Vec<i64> = rows(&replies)
        .iter()
        .map(|r| r[0].parse().unwrap())
        .collect();
    assert!(values.into_iter().eq(1..=50_000));
    assert_eq!(replies[replies.len() - 2].text(), "SELECT 50000");
}

#[tokio::test]
async fn extended_queries_bind_text_and_binary_parameters() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    let sum = "SELECT $1 + $2 AS total";
    let messages = [
        parse("", sum, &[23, 23]),
        bind("", &[Some(b"40"), Some(b"2")], false),
        describe('P', ""),
        execute(0),
        sync(),
    ];
    let replies = client.batch(&messages).await;
    assert_eq!(kinds(&replies), ['1', '2', 'T', 'D', 'C', 'Z']);
    assert_eq!(replies[2].columns(), ["total:23:-1:0"]);
    assert_eq!(rows(&replies), [["42"]]);

    // A named statement is described before binding, then reused in binary.
    let messages = [parse("sum", sum, &[20, 20]), describe('S', "sum"), sync()];
    let replies = client.batch(&messages).await;
    assert_eq!(kinds(&replies), ['1', 't', 'T', 'Z']);
    assert_eq!(replies[1].body, [0, 2, 0, 0, 0, 20, 0, 0, 0, 20]);
    for (a, b) in [(1_i64, 2_i64), (-9_000_000_000, 1)] {
        let values = [a.to_be_bytes(), b.to_be_bytes()];
        let values = [Some(&values[0][..]), Some(&values[1][..])];
        let replies = client
            .batch(&[bind("sum", &values, true), execute(0), sync()])
            .await;
        assert_eq!(replies[1].values(), [Some((a + b).to_be_bytes().to_vec())]);
    }

    // Every supported type reads back unchanged, in both formats.
    let day = 8_825_i32.to_be_bytes();
    let time = (-750_000_i64).to_be_bytes();
    let half_f4 = 1.5_f32.to_be_bytes();
    let half = 0.5_f64.to_be_bytes();
    // -12345.67 as base-10000 groups with two decimal digits.
    let number = [0, 3, 0, 1, 0x40, 0, 0, 2, 0, 1, 9, 0x29, 0x1a, 0x2c];
    let cases: [(u32, &str, &[u8]); 10] = [
        (16, "t", &[1]),
        (21, "-3", &[0xff, 0xfd]),
        (700, "1.5", &half_f4),
        (701, "0.5", &half),
        (25, "it's $1", b"it's $1"),
        (17, "\\x00ff", &[0, 0xff]),
        (1082, "2024-02-29", &day),
        (1184, "1999-12-31 23:59:59.25+00", &time),
        (1700, "-12345.67", &number),
        (23, "-2147483648", &[0x80, 0, 0, 0]),
    ];
    for (oid, text, binary) in cases {
        for (value, format) in [(text.as_bytes(), false), (binary, true)] {
            let messages = [
                parse("", "SELECT $1 AS v", &[oid]),
                bind("", &[Some(value)], format),
                describe('P', ""),
                execute(0),
                sync(),
            ];
            let replies = client.batch(&messages).await;
            assert_eq!(kinds(&replies), ['1', '2', 'T', 'D', 'C', 'Z'], "{oid}");
            let column = format!("v:{oid}:-1:{}", u8::from(format));
            assert_eq!(replies[2].columns(), [column]);
            assert_eq!(replies[3].values(), [Some(value.to_vec())], "{oid}");
        }
        let messages = [
            parse("", "SELECT $1 AS v", &[oid]),
            bind("", &[None], true),
            execute(0),
            sync(),
        ];
        assert_eq!(client.batch(&messages).await[2].values(), [None], "{oid}");
    }

    // Types the client leaves open are found from how each parameter is used.
    let sql = "SELECT s, i FROM (SELECT 'a' AS s, 1 AS i UNION ALL SELECT 'b', 2) t \
        WHERE s = $1 AND i < $2 ORDER BY i LIMIT $3";
    let messages = [parse("open", sql, &[]), describe('S', "open"), sync()];
    let replies = client.batch(&messages).await;
    assert_eq!(kinds(&replies), ['1', 't', 'T', 'Z'], "{replies:?}");
    assert_eq!(
        replies[1].body[2..],
        [0, 0, 0, 25, 0, 0, 0, 20, 0, 0, 0, 20]
    );
    let values: [Option<&[u8]>; 3] = [Some(b"b"), Some(b"2.5"), Some(b"5")];
    let open = |values| [bind("open", values, false), execute(0), sync()];
    // The client was told that $2 is an integer.
    assert_eq!(sqlstate(&client.batch(&open(&values)).await), "22P02");
    let values: [Option<&[u8]>; 3] = [Some(b"b"), Some(b"3"), Some(b"5")];
    assert_eq!(rows(&client.batch(&open(&values)).await), [["b", "2"]]);

    // Otherwise the text of the value refines the type.
    let messages = [
        parse("", "SELECT $1 * 2 AS v", &[]),
        bind("", &[Some(b"2.5")], false),
        describe('P', ""),
        execute(0),
        sync(),
    ];
    let replies = client.batch(&messages).await;
    assert_eq!(replies[2].columns(), ["v:1700:-1:0"]);
    assert_eq!(rows(&replies), [["5.0"]]);
    // Drivers append their UTC offset to dates and to timestamps without a time zone.
    let sql = "SELECT 1 WHERE TIMESTAMP '2025-01-01 09:30:00' = $1 AND DATE '2025-01-01' = $2";
    let values: [Option<&[u8]>; 2] = [Some(b"2025-01-01 09:30:00+08"), Some(b"2025-01-01 +08")];
    for types in [&[][..], &[1114, 1082]] {
        let messages = [
            parse("", sql, types),
            bind("", &values, false),
            execute(0),
            sync(),
        ];
        assert_eq!(rows(&client.batch(&messages).await), [["1"]]);
    }

    // Text DATE round-trips BC dates and 5-digit years while strictly rejecting trailing garbage.
    for valid_date in [
        "2025-01-01 BC",
        "0001-01-01 BC",
        "0002-01-01 BC",
        "10000-01-01",
        "10000-01-01 BC",
    ] {
        let messages = [
            parse("", "SELECT $1 AS d", &[1082]),
            bind("", &[Some(valid_date.as_bytes())], false),
            describe('P', ""),
            execute(0),
            sync(),
        ];
        let replies = client.batch(&messages).await;
        assert_eq!(
            kinds(&replies),
            ['1', '2', 'T', 'D', 'C', 'Z'],
            "{valid_date}"
        );
        assert_eq!(replies[2].columns(), ["d:1082:-1:0"]);
        assert_eq!(rows(&replies), [[valid_date]]);
    }
    for invalid_date in [
        "2025-01-01garbage",
        "2025-01-01 garbage",
        "0000-01-01",
        "0000-01-01 BC",
        "0000-01-01 AD",
        "2025-02-29",
        "2025-01-01 +99:00",
    ] {
        let messages = [
            parse("", "SELECT $1 AS d", &[1082]),
            bind("", &[Some(invalid_date.as_bytes())], false),
            execute(0),
            sync(),
        ];
        assert_eq!(
            sqlstate(&client.batch(&messages).await),
            "22P02",
            "{invalid_date}"
        );
    }

    // DML and empty statements describe as returning no rows.
    let messages = [
        parse("", "", &[]),
        bind("", &[], false),
        describe('P', ""),
        execute(0),
        sync(),
    ];
    let replies = client.batch(&messages).await;
    assert_eq!(kinds(&replies), ['1', '2', 'n', 'I', 'Z']);
}

#[tokio::test]
async fn binary_casts_and_utc_timestamps() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    let sql = r"SELECT '\x00ff41'::bytea, '\X00 ff 41'::bytea, '\x'::bytea, 'abc'::bytea,
        TIMESTAMPTZ '2024-07-01 14:00:00+02' AS ts,
        TIMESTAMPTZ '0000-06-15 12:30:00.123456Z' AS bc_ts";
    let replies = client.query(sql).await;
    assert_eq!(
        rows(&replies),
        [[
            r"\x00ff41",
            r"\x00ff41",
            r"\x",
            r"\x616263",
            "2024-07-01 12:00:00+00",
            "0001-06-15 12:30:00.123456+00 BC",
        ]],
        "{replies:?}"
    );
    assert_eq!(replies[0].columns()[4], "ts:1184:-1:0");
    assert_eq!(replies[0].columns()[5], "bc_ts:1184:-1:0");
    let sql = r"SELECT v::bytea, (v::variant)::bytea FROM (VALUES ('\xFF'), ('z')) t(v) ORDER BY v";
    assert_eq!(
        rows(&client.query(sql).await),
        [[r"\xff", r"\xff"], [r"\x7a", r"\x7a"]]
    );
    for bad in [r"\x0", r"\Xgg", r"\x0 1"] {
        let replies = client.query(&format!("SELECT '{bad}'::bytea")).await;
        assert!(
            matches!(sqlstate(&replies).as_str(), "42601" | "42804"),
            "{replies:?}"
        );
    }
}

#[tokio::test]
async fn describe_casts_before_binding() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    let sql = "SELECT ($1)::bigint, CAST(($2) AS int4), TRY_CAST($3 AS date), $4::timestamp,
        $5::timestamptz, $6::float8, $7::numeric(5,2), $8::bool, $9::bytea, $10::json, $11::jsonb,
        $12, '$12::int' /* $12::date */ -- $12::bigint\n";
    let oids: [u32; 12] = [20, 23, 1082, 1184, 1184, 701, 1700, 16, 17, 114, 3802, 25];
    let replies = client
        .batch(&[parse("casts", sql, &[0]), describe('S', "casts"), sync()])
        .await;
    assert_eq!(kinds(&replies), ['1', 't', 'T', 'Z'], "{replies:?}");
    assert_eq!(replies[1].body[2..], oids.map(u32::to_be_bytes).concat());
    let values: [&[u8]; 12] = [
        &42_i64.to_be_bytes(),
        &7_i32.to_be_bytes(),
        &0_i32.to_be_bytes(),
        &0_i64.to_be_bytes(),
        &0_i64.to_be_bytes(),
        &1.5_f64.to_be_bytes(),
        &[0, 1, 0, 0, 0, 0, 0, 2, 0, 5],
        &[1],
        &[0, 255],
        br#"{"a":1}"#,
        b"\x01{\"b\":2}",
        b"text",
    ];
    let replies = client
        .batch(&[bind("casts", &values.map(Some), true), execute(0), sync()])
        .await;
    assert_eq!(kinds(&replies), ['2', 'D', 'C', 'Z'], "{replies:?}");
    let mut expected = values.map(|value| Some(value.to_vec()));
    expected[10] = Some(values[10][1..].to_vec());
    assert_eq!(replies[1].values()[..12], expected);
}

#[tokio::test]
async fn table_parameters_json_and_constraints() {
    let dir = TestDir::new("pgwire-params");
    let control = plane(
        ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        },
        Default::default(),
    );
    control
        .reload_workspace(Some(dir.path().to_str().unwrap()), None)
        .unwrap();
    let server = Server::start(control).await;
    let mut client = server.client().await;
    let create = "CREATE TABLE metric_values (id INT NOT NULL, j JSON) USING GOOSE";
    let replies = client.query(create).await;
    assert_eq!(kinds(&replies), ['C', 'Z'], "{replies:?}");
    assert_eq!(sqlstate(&client.query(create).await), "42P07");
    assert_eq!(
        sqlstate(
            &client
                .query("INSERT INTO metric_values (id, nope) VALUES (1, NULL)")
                .await
        ),
        "42703"
    );
    let insert = "INSERT INTO metric_values (j, id) VALUES ($1, $2)";
    let replies = client
        .batch(&[parse("add", insert, &[]), describe('S', "add"), sync()])
        .await;
    assert_eq!(kinds(&replies), ['1', 't', 'n', 'Z'], "{replies:?}");
    assert_eq!(replies[1].body[2..], [0, 0, 0, 114, 0, 0, 0, 23]);
    for (oid, binary, value) in [
        (
            114,
            false,
            &br#"{"a":1,"author":"O'Reilly'; DROP TABLE metric_values; --"}"#[..],
        ),
        (3802, true, &b"\x01{\"a\":1,\"author\":\"O'Reilly\"}"[..]),
    ] {
        let id = 1_i32.to_be_bytes();
        let replies = client
            .batch(&[
                parse("", insert, &[oid, 23]),
                bind(
                    "",
                    &[Some(value), Some(if binary { &id } else { b"1" })],
                    binary,
                ),
                execute(0),
                sync(),
            ])
            .await;
        assert_eq!(kinds(&replies), ['1', '2', 'C', 'Z'], "{replies:?}");
    }
    let sql = "SELECT variant_typeof(j), j['a'], CAST(j['author'] AS VARCHAR) FROM metric_values WHERE id = $1 ORDER BY CAST(j['author'] AS VARCHAR)";
    let replies = client
        .batch(&[
            parse("", sql, &[]),
            describe('S', ""),
            bind("", &[Some(b"1")], false),
            execute(0),
            sync(),
        ])
        .await;
    assert_eq!(replies[1].body, [0, 1, 0, 0, 0, 23], "{replies:?}");
    assert_eq!(
        rows(&replies),
        [
            ["object", "1", "O'Reilly"],
            ["object", "1", "O'Reilly'; DROP TABLE metric_values; --"],
        ]
    );
    let replies = client
        .batch(&[
            parse("", "SELECT $1", &[3802]),
            bind("", &[Some(b"{bad}")], false),
            sync(),
        ])
        .await;
    assert_eq!(sqlstate(&replies), "22P02");
    let replies = client
        .query("INSERT INTO metric_values VALUES (NULL, NULL)")
        .await;
    assert_eq!(sqlstate(&replies), "23502", "{replies:?}");
}

#[tokio::test]
async fn set_local_restores_session_settings() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    client
        .query("SET application_name = 'base'; SET LOCAL application_name = 'ignored'")
        .await;
    assert_eq!(
        rows(&client.query("SHOW application_name").await),
        [["base"]]
    );
    let recursive = "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n<3)
                     SELECT SUM(n) FROM r";
    client.query("SET max_recursion_depth = 2").await;
    assert!(client.query(recursive).await.iter().any(|m| m.kind == 'E'));
    client
        .query("BEGIN; SET LOCAL max_recursion_depth = 3")
        .await;
    assert_eq!(rows(&client.query(recursive).await), [["6"]]);
    assert_eq!(
        rows(&client.query("COMMIT; SHOW max_recursion_depth").await),
        [["2"]]
    );
    client.query("RESET max_recursion_depth").await;
    assert_eq!(rows(&client.query(recursive).await), [["6"]]);
    for end in ["COMMIT", "ROLLBACK"] {
        let sql = "BEGIN; SET LOCAL application_name = 'first'; SAVEPOINT s;
            SET LOCAL application_name = 'second'; ROLLBACK TO s; SHOW application_name;
            SET LOCAL statement_timeout = '10s'; SHOW statement_timeout";
        assert_eq!(rows(&client.query(sql).await), [["first"], ["10s"]]);
        let replies = client.query(end).await;
        assert_eq!(replies[0].text(), "application_name=base");
        assert_eq!(
            rows(
                &client
                    .query("SHOW application_name; SHOW statement_timeout")
                    .await
            ),
            [["base"], ["0"]]
        );
    }
}

#[tokio::test]
async fn extended_errors_skip_to_sync_and_portals_page_rows() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    let one = || bind("", &[], false);
    for (messages, code) in [
        (vec![parse("", "SELECT 1; SELECT 2", &[])], "42601"),
        (vec![parse("", "SELEC 1", &[]), one(), execute(0)], "42601"),
        (vec![bind("gone", &[], false)], "26000"),
        (vec![execute(0)], "34000"),
        (vec![describe('S', "gone")], "26000"),
        (vec![parse("", "SELECT $1", &[23]), one()], "08P01"),
        (
            vec![
                parse("", "SELECT $1", &[23]),
                bind("", &[Some(b"x")], false),
            ],
            "22P02",
        ),
        (
            vec![parse("", "SELECT $1", &[23]), bind("", &[Some(b"x")], true)],
            "22P03",
        ),
        (
            vec![
                parse("", "SELECT $1", &[600]),
                bind("", &[Some(b"x")], false),
            ],
            "0A000",
        ),
        (vec![parse("", "SELECT $70000", &[])], "54023"),
        (vec![frame('B', b"\0")], "08P01"),
        (vec![frame('P', b"unterminated")], "08P01"),
    ] {
        // The messages between the error and Sync are ignored.
        let mut batch = messages.clone();
        batch.extend([parse("", "SELECT 9", &[]), one(), execute(0), sync()]);
        let replies = client.batch(&batch).await;
        assert_eq!(sqlstate(&replies), code, "{replies:?}");
        assert!(rows(&replies).is_empty());
        assert_eq!(kinds(&replies).iter().filter(|k| **k == 'E').count(), 1);
    }

    let duplicate = [
        parse("p", "SELECT 1", &[]),
        parse("p", "SELECT 2", &[]),
        sync(),
    ];
    assert_eq!(sqlstate(&client.batch(&duplicate).await), "42P05");
    let close = [frame('C', b"Sp\0"), parse("p", "SELECT 2", &[]), sync()];
    assert_eq!(kinds(&client.batch(&close).await), ['3', '1', 'Z']);

    // Fetching in pages requires a transaction to keep the portal open across Sync.
    client.query("BEGIN").await;
    let series = "SELECT i FROM generate_series(1, 5) AS t(i) ORDER BY i";
    let first = [parse("", series, &[]), one(), execute(2), sync()];
    let replies = client.batch(&first).await;
    assert_eq!(kinds(&replies), ['1', '2', 'D', 'D', 's', 'Z']);
    let replies = client
        .batch(&[execute(2), execute(2), execute(0), sync()])
        .await;
    assert_eq!(kinds(&replies), ['D', 'D', 's', 'D', 'C', 'C', 'Z']);
    assert_eq!(rows(&replies), [["3"], ["4"], ["5"]]);
    client.query("COMMIT").await;
    assert_eq!(
        sqlstate(&client.batch(&[execute(0), sync()]).await),
        "34000"
    );

    // Flush delivers replies without ending the batch.
    client
        .send(&[parse("", "SELECT 1", &[]), frame('H', &[])].concat())
        .await;
    assert_eq!(client.reply().await.unwrap().kind, '1');
    client.batch(&[sync()]).await;
}

#[tokio::test]
async fn suspended_portals_follow_independent_cursors_after_lru_eviction() {
    let server = Server::start(plane(
        Default::default(),
        JobOptions {
            max_cached_result_bytes: 64 << 10,
            ..Default::default()
        },
    ))
    .await;
    let mut client = server.client().await;
    let mut other = server.client().await;
    let jobs = &server.control.jobs;
    let cache = jobs.results_for_test();
    client.query("BEGIN").await;
    let mut cursors = Vec::new();
    for (name, start) in [("a", 1), ("b", 101), ("c", 201)] {
        let end = start + 30;
        let sql = format!("SELECT i FROM generate_series({start}, {end}) t(i) ORDER BY i");
        let replies = client
            .batch(&[
                parse("", &sql, &[]),
                bind_portal(name, "", &[], false),
                fetch(name, 1),
                sync(),
            ])
            .await;
        assert_eq!(rows(&replies), [[start.to_string()]]);
        let id = jobs.store.list(None, 1).pop().unwrap().job_id;
        let weak = Arc::downgrade(&cache.cached(&id).unwrap());
        cursors.push((name, start + 1, end, id, weak));
    }
    // A second session writes more than a cache's worth of integer vectors.
    for _ in 0..10 {
        let replies = other
            .batch(&[
                parse("", "SELECT i FROM generate_series(1, 2048) t(i)", &[]),
                bind("", &[], false),
                execute(1),
                sync(),
            ])
            .await;
        assert_eq!(kinds(&replies), ['1', '2', 'D', 's', 'Z']);
    }
    for (_, _, _, id, weak) in &cursors {
        assert!(cache.cached(id).is_none());
        assert!(weak.upgrade().is_some());
    }

    let mut seed = 43u32;
    while !cursors.is_empty() {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        let index = seed as usize % cursors.len();
        let (name, next, end, _, weak) = &mut cursors[index];
        let limit = 1 + (seed >> 16) as i32 % 7;
        let stop = (*next + limit).min(*end + 1);
        let replies = client.batch(&[fetch(name, limit), sync()]).await;
        let expected: Vec<_> = (*next..stop).map(|i| [i.to_string()]).collect();
        assert_eq!(rows(&replies), expected);
        *next = stop;
        if stop > *end || seed.is_multiple_of(11) {
            if stop <= *end {
                let close = frame('C', &[b"P", &cstr(name)[..]].concat());
                assert_eq!(kinds(&client.batch(&[close, sync()]).await), ['3', 'Z']);
            }
            assert!(weak.upgrade().is_none());
            cursors.swap_remove(index);
        }
    }
}

#[tokio::test]
async fn spilled_portal_lifetime_after_job_eviction() {
    let dir = TestDir::new("portal-spill");
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        ..Default::default()
    })
    .with_job_store(
        Arc::new(MemoryJobStore::new(1)),
        JobOptions {
            job_store_tier: JobStoreTier::Scratch,
            scratch_dir: Some(dir.path().to_owned()),
            max_inline_result_bytes: 0,
            ..Default::default()
        },
    )
    .unwrap();
    let server = Server::start(control).await;
    let mut other = server.client().await;
    let jobs = &server.control.jobs;
    for action in [
        "close",
        "exact",
        "all",
        "COMMIT",
        "ROLLBACK",
        "disconnect",
        "error",
        "sync",
        "DISCARD ALL",
    ] {
        let mut client = server.client().await;
        if !matches!(action, "sync" | "DISCARD ALL") {
            assert_eq!(status(&client.query("BEGIN").await), 'T');
        }
        let start = [
            parse(
                "",
                "SELECT i FROM generate_series(1, 3) t(i) ORDER BY i",
                &[],
            ),
            bind_portal("p", "", &[], false),
            fetch("p", 1),
            frame('H', &[]),
        ];
        client.send(&start.concat()).await;
        for kind in ['1', '2', 'D', 's'] {
            assert_eq!(client.reply().await.unwrap().kind, kind);
        }
        let job = jobs.store.list(None, 1).pop().unwrap();
        let path = std::path::Path::new(job.result_uri.as_ref().unwrap());
        assert_eq!(rows(&other.query("SELECT 9").await), [["9"]]);
        assert!(!jobs.store.contains(&job.job_id));
        jobs.results_for_test().prune_expired_files(&*jobs.store);
        assert!(path.exists(), "{action}");
        match action {
            "close" => assert_eq!(
                kinds(&client.batch(&[frame('C', b"Pp\0"), sync()]).await),
                ['3', 'Z']
            ),
            "exact" | "all" => {
                let limit = if action == "exact" { 2 } else { 0 };
                assert_eq!(
                    rows(&client.batch(&[fetch("p", limit), sync()]).await),
                    [["2"], ["3"]]
                );
            }
            "disconnect" => {
                client.stream.shutdown().await.unwrap();
                assert!(client.reply().await.is_none());
            }
            "error" => assert_eq!(
                sqlstate(&client.batch(&[execute(0), sync()]).await),
                "34000"
            ),
            "sync" => assert_eq!(status(&client.batch(&[sync()]).await), 'I'),
            sql => assert_eq!(status(&client.query(sql).await), 'I'),
        }
        assert!(!path.exists(), "{action}");
    }
}

#[tokio::test]
async fn portal_budget_rejects_before_sending_a_partial_page() {
    let server = Server::start(open_plane()).await;
    let mut client = server.client().await;
    client.query("BEGIN").await;
    let sql = "SELECT i FROM generate_series(1, 750000) t(i)";
    client.batch(&[parse("series", sql, &[]), sync()]).await;
    for i in 0..8 {
        let name = i.to_string();
        let replies = client
            .batch(&[
                bind_portal(&name, "series", &[], false),
                fetch(&name, 1),
                sync(),
            ])
            .await;
        if status(&replies) == 'E' {
            assert!(i > 0, "{replies:?}");
            assert_eq!(sqlstate(&replies), "53400");
            assert!(rows(&replies).is_empty());
            return;
        }
        assert_eq!(kinds(&replies), ['2', 'D', 's', 'Z']);
    }
    panic!("suspended results exceeded the session budget");
}

#[tokio::test]
async fn transactions_and_driver_probes_do_not_hide_writes() {
    let dir = TestDir::new("pgwire-transactions");
    let config = ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    };
    let server = Server::start(plane(config, Default::default())).await;
    let mut client = server.client().await;
    for (sql, value) in [
        ("SHOW transaction_isolation", "read committed"),
        ("show transaction isolation level", "read committed"),
        ("SHOW standard_conforming_strings;", "on"),
        ("SHOW search_path", "default"),
        ("SELECT current_schema()", "default"),
        ("/* probe */ SELECT pg_catalog.current_database()", "ada"),
    ] {
        let replies = client.query(sql).await;
        assert_eq!(kinds(&replies), ['T', 'D', 'C', 'Z'], "{sql}");
        assert_eq!(rows(&replies), [[value]], "{sql}");
    }
    let version = rows(&client.query("select pg_catalog.version()").await);
    assert!(
        version[0][0].starts_with("PostgreSQL 15.0 (GooseDB "),
        "{version:?}"
    );
    let multi = client
        .query("SELECT current_database(), current_schema(), version()")
        .await;
    assert_eq!(kinds(&multi), ['T', 'D', 'C', 'Z']);
    let multi_rows = rows(&multi);
    assert_eq!(multi_rows.len(), 1);
    assert_eq!(multi_rows[0][0], "ada");
    assert_eq!(multi_rows[0][1], "default");
    assert!(
        multi_rows[0][2].starts_with("PostgreSQL 15.0 (GooseDB "),
        "{multi_rows:?}"
    );
    let aliased = client
        .query("SELECT pg_catalog.current_database() AS db, current_schema() s, current_user AS \"User\"")
        .await;
    assert_eq!(kinds(&aliased), ['T', 'D', 'C', 'Z']);
    assert_eq!(rows(&aliased), [["ada", "default", "ada"]]);
    let desc = &aliased[0].body;
    assert_eq!(i16::from_be_bytes([desc[0], desc[1]]), 3);
    assert!(desc.windows(3).any(|w| w == b"db\0"));
    assert!(desc.windows(2).any(|w| w == b"s\0"));
    assert!(desc.windows(5).any(|w| w == b"User\0"));
    let named_probes = client
        .query("SELECT session_user, user, current_catalog")
        .await;
    assert_eq!(kinds(&named_probes), ['T', 'D', 'C', 'Z']);
    assert_eq!(rows(&named_probes), [["ada", "ada", "ada"]]);
    // Engine-evaluated SQL shares the same PGWire session user SSOT as fast probes.
    let general_user = client
        .query("SELECT current_user, session_user, pg_catalog.current_user WHERE true")
        .await;
    assert_eq!(rows(&general_user), [["ada", "ada", "ada"]]);
    let named_desc = &named_probes[0].body;
    assert_eq!(i16::from_be_bytes([named_desc[0], named_desc[1]]), 3);
    assert!(named_desc.windows(13).any(|w| w == b"session_user\0"));
    assert!(named_desc.windows(5).any(|w| w == b"user\0"));
    assert!(named_desc.windows(16).any(|w| w == b"current_catalog\0"));
    for temp_view_sql in [
        "CREATE TEMP VIEW w AS SELECT 1",
        "DROP TEMP VIEW IF EXISTS w",
    ] {
        let replies = client.query(temp_view_sql).await;
        assert_eq!(sqlstate(&replies), "42601", "{temp_view_sql}");
        let msg = replies[0].field('M').unwrap();
        assert!(
            msg.contains("CREATE VIEW (on a writable catalog mount)"),
            "{temp_view_sql}: {msg}"
        );
    }
    for view_sql in ["CREATE VIEW w AS SELECT 1", "DROP VIEW w"] {
        let replies = client.query(view_sql).await;
        assert_eq!(sqlstate(&replies), "42601", "{view_sql}");
        let msg = replies[0].field('M').unwrap();
        assert!(
            msg.contains("needs a writable catalog mount; mount a catalog"),
            "{view_sql}: {msg}"
        );
        assert!(!msg.contains("CREATE TEMP VIEW"), "{view_sql}: {msg}");
    }
    for table_sql in ["CREATE TABLE t (a INT)", "CREATE TABLE t AS SELECT 1"] {
        let replies = client.query(table_sql).await;
        assert_eq!(sqlstate(&replies), "42601", "{table_sql}");
        let msg = replies[0].field('M').unwrap();
        assert!(
            msg.contains(
                "needs a storage target. Configure --catalog <dir> or specify LOCATION '<path>'"
            ),
            "{table_sql}: {msg}"
        );
        assert!(!msg.contains("CREATE TEMP TABLE"), "{table_sql}: {msg}");
    }
    let copy_mem = client
        .query("COPY (SELECT 1) TO '/tmp/unused.parquet' WITH (FORMAT MEMORY)")
        .await;
    assert_eq!(sqlstate(&copy_mem), "42601");
    let copy_mem_msg = copy_mem[0].field('M').unwrap();
    assert!(
        copy_mem_msg.contains("COPY requires a persistent output format"),
        "{copy_mem_msg}"
    );
    assert!(
        !copy_mem_msg.contains("CREATE TEMP TABLE"),
        "{copy_mem_msg}"
    );
    let ctas_mem = client
        .query(
            "CREATE TABLE t WITH (format = 'memory', location = '/tmp/unused.parquet') AS SELECT 1",
        )
        .await;
    assert_eq!(sqlstate(&ctas_mem), "42601");
    let ctas_mem_msg = ctas_mem[0].field('M').unwrap();
    assert!(
        ctas_mem_msg.contains("Stateless serve does not persist temporary tables or views"),
        "{ctas_mem_msg}"
    );
    assert!(
        !ctas_mem_msg.contains("Use CREATE TEMP TABLE"),
        "{ctas_mem_msg}"
    );
    for (sql, tag) in [
        ("SET extra_float_digits = 3", "SET"),
        ("SET some.unknown TO 'x'", "SET"),
        ("SET TIME ZONE 'Europe/Paris'", "SET"),
        ("RESET ALL", "RESET"),
        ("DISCARD ALL", "DISCARD ALL"),
        ("DEALLOCATE ALL", "DEALLOCATE"),
        (
            "SELECT oid FROM pg_type WHERE typname = 'hstore'",
            "SELECT 0",
        ),
    ] {
        let replies = client.query(sql).await;
        let tags: Vec<_> = replies.iter().filter(|r| r.kind == 'C').collect();
        assert_eq!(tags[0].text(), tag, "{sql}");
    }
    let replies = client.query("SET application_name TO 'it''s'").await;
    assert_eq!(kinds(&replies), ['S', 'C', 'Z']);
    assert_eq!(replies[0].text(), "application_name=it's");
    for sql in ["SET client_encoding = LATIN1", "SET DateStyle TO 'German'"] {
        assert_eq!(sqlstate(&client.query(sql).await), "22023", "{sql}");
    }

    let path = dir.path().join("rows.parquet");
    let copy = format!(
        "COPY (SELECT 1 AS a UNION ALL SELECT 2) TO '{}'",
        path.display()
    );
    assert_eq!(status(&client.query("BEGIN").await), 'T');
    assert_eq!(rows(&client.query("SELECT 1").await), [["1"]]);
    // A write could not be rolled back, so it is refused and the transaction fails.
    let replies = client.query(&copy).await;
    assert_eq!(
        (sqlstate(&replies).as_str(), status(&replies)),
        ("0A000", 'E')
    );
    assert!(!path.exists());
    assert_eq!(sqlstate(&client.query("SELECT 1").await), "25P02");
    let replies = client.query("COMMIT").await;
    assert_eq!(
        (replies[0].text().as_str(), status(&replies)),
        ("ROLLBACK", 'I')
    );

    // Returning to a savepoint revives a failed transaction.
    assert_eq!(sqlstate(&client.query("SAVEPOINT a").await), "25P01");
    client.query("BEGIN; SAVEPOINT a; SAVEPOINT b").await;
    assert_eq!(status(&client.query("SELECT nope").await), 'E');
    assert_eq!(
        status(&client.query("ROLLBACK TO SAVEPOINT \"a\"").await),
        'T'
    );
    assert_eq!(sqlstate(&client.query("RELEASE b").await), "3B001");
    client.query("ROLLBACK").await;

    client
        .query("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        .await;
    assert_eq!(
        rows(&client.query("SHOW transaction_read_only").await),
        [["on"]]
    );
    assert_eq!(sqlstate(&client.query(&copy).await), "25006");
    client.query("ROLLBACK").await;

    let replies = client.query(&copy).await;
    assert_eq!(kinds(&replies), ['C', 'Z'], "{replies:?}");
    assert_eq!(replies[0].text(), "COPY 2");
    assert!(path.exists());
    let count = format!("SELECT COUNT(*) FROM '{}'", path.display());
    assert_eq!(rows(&client.query(&count).await), [["2"]]);
    let messages = [parse("", &count, &[]), describe('S', ""), sync()];
    assert_eq!(
        client.batch(&messages).await[2].columns()[0]
            .split(':')
            .nth(1),
        Some("20")
    );
}

/// Waits until `count` jobs are queued or running.
async fn active_jobs(control: &ControlPlane, count: usize) {
    let wait = async {
        while control.jobs.active_job_count() != count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(PATIENCE, wait)
        .await
        .expect("job count");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnect_cancels_with_full_pipeline_and_unread_socket_data() {
    let control = open_plane();
    register_paced_source(&control);
    let server = Server::start(control.clone()).await;
    for extra in [0, 8192] {
        let mut client = server.client().await;
        client.send(&frame('Q', &cstr("SELECT n FROM paced"))).await;
        active_jobs(&control, 1).await;
        // Include the tag, length and NUL in the 64 KiB boundary.
        let next = format!("SELECT 1{}", " ".repeat((64 << 10) + extra - 14));
        client.send(&frame('Q', &cstr(&next))).await;
        client.stream.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), active_jobs(&control, 0))
            .await
            .expect("full pipeline masked TCP EOF");
        assert_eq!(
            control.jobs.store.list(None, 1)[0].state,
            JobState::Cancelled
        );
    }
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn running_queries_stop_on_cancel_timeout_disconnect_and_limits() {
    let mut limited = principal("limited", &["query:read"]);
    limited.quota.max_scan_bytes = Some(1);
    let options = JobOptions {
        authenticator: Some(tokens(vec![
            ("limited", limited),
            ("free", principal("free", &["query:read"])),
        ])),
        ..Default::default()
    };
    let control = plane(Default::default(), options);
    let source = register_paced_source(&control);
    let server = Server::start(control.clone()).await;
    let slow = "SELECT n FROM paced";
    let mut limited = server.login("limited").await;
    assert_eq!(sqlstate(&limited.query(slow).await), "53400");
    assert_eq!(source.reads.load(Ordering::Relaxed), 0);

    let mut client = server.login("free").await;
    let mut other = server.login("free").await;
    client.send(&frame('Q', &cstr(slow))).await;
    active_jobs(&control, 1).await;
    // A wrong secret does nothing and is indistinguishable from success.
    let mut forged = client.key.clone();
    forged[7] ^= 1;
    for key in [forged, other.key.clone()] {
        let mut request = Client::open(server.addr).await;
        request.packet(CANCEL, &key).await;
        assert_eq!(request.reply().await, None);
    }
    assert_eq!(control.jobs.active_job_count(), 1);
    let mut request = Client::open(server.addr).await;
    request.packet(CANCEL, &client.key).await;
    let replies = client.until_ready().await;
    assert_eq!(sqlstate(&replies), "57014", "{replies:?}");
    assert_eq!(rows(&client.query("SELECT 1").await), [["1"]]);

    client.query("SET statement_timeout = '200ms'").await;
    assert_eq!(sqlstate(&client.query(slow).await), "57014");
    active_jobs(&control, 0).await;

    other.send(&frame('Q', &cstr(slow))).await;
    active_jobs(&control, 1).await;
    drop(other);
    active_jobs(&control, 0).await;

    // Shutdown stops a query that the coordinator did not drain.
    let mut last = server.login("free").await;
    last.send(&frame('Q', &cstr(slow))).await;
    active_jobs(&control, 1).await;
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
    active_jobs(&control, 0).await;
}

#[tokio::test]
async fn malformed_and_oversized_frames_close_only_their_connection() {
    let server = Server::start(open_plane()).await;
    let mut healthy = server.client().await;
    let too_long = (16_i32 << 20) + 1;
    for length in [too_long, i32::MAX, 3, 0, -1] {
        let mut client = server.client().await;
        client
            .send(&[b"Q", &length.to_be_bytes()[..]].concat())
            .await;
        client.closed_with("08P01").await;
    }
    for length in [10_001_i32, 7, -1, 0x4745_5420] {
        let mut client = Client::open(server.addr).await;
        client.send(&length.to_be_bytes()).await;
        client.closed_with("08P01").await;
    }
    let mut client = server.client().await;
    client.send(&frame('?', &[])).await;
    client.closed_with("08P01").await;

    // The largest accepted frame is read in full.
    let comment = "x".repeat((16 << 20) - 4 - 1 - "SELECT 5 -- ".len());
    let replies = healthy.query(&format!("SELECT 5 -- {comment}")).await;
    assert_eq!(rows(&replies), [["5"]]);

    // A peer that disappears mid-frame leaves the listener serving others.
    let mut client = server.client().await;
    client.send(b"Q\0\0\x01\0SEL").await;
    drop(client);
    healthy.send(&frame('X', &[])).await;
    assert_eq!(healthy.reply().await, None);
    assert_eq!(
        rows(&server.client().await.query("SELECT 1").await),
        [["1"]]
    );
}

#[tokio::test]
async fn pgwire_liveness_flush_reload_quotas_lexer_params_and_explain_dml() {
    // 1. Lexer-based row_count_parameters ignores SQL comments/strings and preserves explicit
    // non-integer OIDs (e.g. TEXT `"00123"` stays `"00123"`).
    assert_eq!(
        goose_sql::row_count_parameters(
            "SELECT $1 AS code -- LIMIT $1\n/* OFFSET $1 */ FROM (SELECT 'LIMIT $1' AS s) LIMIT $2 OFFSET $3"
        ),
        vec![2, 3]
    );

    let dir = tempfile::tempdir().unwrap();
    let table_loc = dir.path().join("events_iceberg");
    let options = JobOptions {
        authenticator: Some(tokens(vec![
            ("ro", principal("ro", &["query:read"])),
            ("rw", principal("rw", &["query:read", "query:write"])),
        ])),
        ..Default::default()
    };
    let control = plane(
        ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        },
        options,
    );
    let _source = register_paced_source(&control);
    let server = Server::start(control.clone()).await;

    // Extended query with `-- LIMIT $1` comment and explicit TEXT OID (25) must keep `"00123"`.
    let mut rw = server.login("rw").await;
    let commented_sql = "SELECT $1 AS code -- LIMIT $1";
    let replies = rw
        .batch(&[
            parse("", commented_sql, &[25]),
            bind("", &[Some(b"00123")], false),
            describe('P', ""),
            execute(0),
            sync(),
        ])
        .await;
    assert_eq!(rows(&replies), [["00123"]], "{replies:?}");

    // 2. Write-authorized `EXPLAIN DELETE` and `OPTIMIZE TABLE` stream plan/summary rows via
    // PGWire, while read-only sessions still reject `EXPLAIN DELETE` / `EXPLAIN ANALYZE DELETE`
    // (avoiding external side effects such as REST catalog `stage-create` during `EXPLAIN`).
    let create_sql = format!(
        "CREATE TABLE ev USING ICEBERG LOCATION '{}' AS SELECT 1 AS id",
        table_loc.display()
    );
    control.execute_sql(&create_sql, None).unwrap();

    let explain_del = rw.query("EXPLAIN DELETE FROM ev WHERE id = 1").await;
    assert!(
        !rows(&explain_del).is_empty(),
        "write-authorized EXPLAIN DELETE must return plan rows via PGWire: {explain_del:?}"
    );
    let mut ro = server.login("ro").await;
    for denied_sql in [
        "EXPLAIN DELETE FROM ev WHERE id = 1",
        "EXPLAIN ANALYZE DELETE FROM ev WHERE id = 1",
    ] {
        let denied = ro.query(denied_sql).await;
        assert_eq!(
            sqlstate(&denied),
            "42501",
            "read-only {denied_sql} must be denied: {denied:?}"
        );
    }

    let opt_replies = rw.query("OPTIMIZE TABLE ev").await;
    assert!(
        !rows(&opt_replies).is_empty(),
        "OPTIMIZE TABLE must return summary rows via PGWire: {opt_replies:?}"
    );

    // 3. Monotonic recursion depth clamp: restricted/read-only client cannot disable recursion
    // limit via `SET max_recursion_depth = 0`, raise it to `u64::MAX`, or bypass via inline
    // script `SET max_recursion_depth = 0; WITH RECURSIVE ...`.
    for set_sql in [
        "SET max_recursion_depth = 0",
        "SET max_recursion_depth = 18446744073709551615",
    ] {
        ro.query(set_sql).await;
        let infinite = ro
            .query(
                "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 20000) SELECT MAX(n) FROM r",
            )
            .await;
        assert!(
            infinite.iter().any(|r| r.kind == 'E'),
            "restricted session after `{set_sql}` must still hit recursion ceiling: {infinite:?}"
        );
    }
    let script_bypass = ro
        .query("SET max_recursion_depth = 0; WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 20000) SELECT MAX(n) FROM r")
        .await;
    assert!(
        script_bypass.iter().any(|r| r.kind == 'E'),
        "inline script SET max_recursion_depth = 0 must not bypass recursion ceiling: {script_bypass:?}"
    );

    // 4a. Pipelining `[Query("SELECT 1"), Terminate]` in one write without closing the socket
    // must complete `SELECT 1` and return its rows before closing (no false abort).
    let mut pipelined = server.login("ro").await;
    let mut pipe_bytes = frame('Q', &cstr("SELECT 1"));
    pipe_bytes.extend_from_slice(&frame('X', &[]));
    pipelined.send(&pipe_bytes).await;
    let mut pipe_replies = Vec::new();
    while let Some(reply) = pipelined.reply().await {
        let done = reply.kind == 'Z';
        pipe_replies.push(reply);
        if done {
            break;
        }
    }
    assert_eq!(rows(&pipe_replies), [["1"]], "{pipe_replies:?}");

    // 4b. Sending PGWire `Terminate ('X')` AND closing the write half (EOF) while a slow query
    // is running must cancel the job promptly instead of sleeping forever in `peek`.
    let mut victim = server.login("ro").await;
    victim.send(&frame('Q', &cstr("SELECT n FROM paced"))).await;
    active_jobs(&control, 1).await;
    victim.send(&frame('X', &[])).await;
    drop(victim);
    active_jobs(&control, 0).await;

    // 5. Pipelined `Flush ('H')` without `Sync ('S')` must still observe server drain /
    // generation updates rather than pinning the initial `ControlPlane` forever.
    let mut flusher = server.login("ro").await;
    let flush = frame('H', &[]);
    let mut first = Vec::new();
    first.extend_from_slice(&parse("s1", "SELECT 1", &[]));
    first.extend_from_slice(&bind("s1", &[], false));
    first.extend_from_slice(&execute(0));
    first.extend_from_slice(&flush);
    flusher.send(&first).await;
    loop {
        let reply = flusher.reply().await.expect("expected Flush reply");
        if reply.kind == 'C' {
            break;
        }
    }
    control.begin_drain();
    let mut second = Vec::new();
    second.extend_from_slice(&bind("s1", &[], false));
    second.extend_from_slice(&execute(0));
    second.extend_from_slice(&flush);
    flusher.send(&second).await;
    flusher.closed_with("57P01").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_disconnect_during_submit_cancels_submitted_job_without_orphan() {
    let control = plane(Default::default(), Default::default());
    let _paced = register_paced_source(&control);
    let server = Server::start(control.clone()).await;

    let mut client = server.client().await;
    // Send a Simple Query against the paced table and immediately disconnect TCP
    // while submission/execution is in flight.
    client.send(&frame('Q', &cstr("SELECT n FROM paced"))).await;
    drop(client);

    // Every submitted job must be cancelled cleanly so no orphaned active job remains.
    let deadline = fastant::Instant::now() + Duration::from_secs(5);
    while control.jobs.active_job_count() > 0 {
        assert!(
            fastant::Instant::now() < deadline,
            "disconnected PGWire client left an orphaned active job"
        );
        tokio::task::yield_now().await;
    }

    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

async fn lake_server(name: &str) -> (TestDir, Server) {
    let dir = TestDir::new(name);
    let uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(dir.path()).unwrap();
    let ws = goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
        "[catalogs.lake]\ntype = \"iceberg\"\nuri = \"{uri}\"\nread_only = false\n"
    ))
    .unwrap();
    let config = ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    };
    let control = plane(config, Default::default());
    control.reload_workspace(None, Some(&ws)).unwrap();
    (dir, Server::start(control).await)
}

#[tokio::test]
async fn transaction_boundaries_restore_settings_and_use_together() {
    let (_dir, server) = lake_server("pgwire-transaction").await;
    let mut client = server.client().await;
    let probe = "SELECT current_database(), current_schema()";
    let engine = "SELECT current_database(), current_schema(), 1";
    for end in ["ROLLBACK", "COMMIT"] {
        let sql = "BEGIN; SET search_path = staging; SHOW search_path";
        assert_eq!(rows(&client.query(sql).await), [["staging"]]);
        if end == "COMMIT" {
            assert_eq!(status(&client.query("SELECT nope").await), 'E');
        }
        assert_eq!(client.query(end).await[0].text(), "ROLLBACK");
        assert_eq!(rows(&client.query("SHOW search_path").await), [["default"]]);
        assert_eq!(rows(&client.query(probe).await), [["ada", "default"]]);
    }
    for end in ["ROLLBACK", "ROLLBACK TO s; COMMIT"] {
        let sql = "SET search_path = analytics; BEGIN; SAVEPOINT s; USE lake.staging";
        assert_eq!(rows(&client.query(sql).await), [["lake", "staging"]]);
        assert_eq!(
            rows(&client.query(engine).await),
            [["lake", "staging", "1"]]
        );
        assert_eq!(status(&client.query(end).await), 'I');
        assert_eq!(
            rows(&client.query("SHOW search_path").await),
            [["analytics"]]
        );
        assert_eq!(rows(&client.query(probe).await), [["ada", "default"]]);
        client.query("RESET search_path").await;
        assert_eq!(rows(&client.query("SHOW search_path").await), [["default"]]);
        assert_eq!(
            rows(&client.query(engine).await),
            [["memory", "default", "1"]]
        );
    }
    let sql = "BEGIN; USE lake.staging; SET search_path = analytics;
               SET LOCAL search_path = staging; COMMIT";
    assert_eq!(status(&client.query(sql).await), 'I');
    assert_eq!(
        rows(&client.query(engine).await),
        [["lake", "analytics", "1"]]
    );
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn removed_mount_blocks_queries_until_explicit_reselection() {
    let (_dir, server) = lake_server("pgwire-removed-mount").await;
    let mut client = server.client().await;
    let mut other = server.client().await;
    for session in [&mut client, &mut other] {
        assert_eq!(
            rows(&session.query("USE lake.staging").await),
            [["lake", "staging"]]
        );
    }
    server.control.reload_workspace(None, None).unwrap();
    for sql in [
        "SELECT * FROM orders",
        "INSERT INTO orders VALUES (1)",
        "UPDATE orders SET id = 2",
        "SELECT current_database(), 1",
    ] {
        let replies = client.query(sql).await;
        let message = replies[0].field('M').unwrap();
        assert!(
            message.contains("Catalog 'lake' does not exist"),
            "{sql}: {message}"
        );
    }
    let sql = "USE memory; SELECT current_database(), 1";
    assert_eq!(
        rows(&client.query(sql).await),
        [["memory", "default"], ["memory", "1"]]
    );
    let sql = "SET search_path = 'default'; SELECT current_database(), 1";
    assert_eq!(rows(&other.query(sql).await), [["memory", "1"]]);
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn duplicate_schema_and_table_return_non_retryable_sqlstates() {
    let (_dir, server) = lake_server("pgwire-duplicates").await;
    let mut client = server.client().await;

    for (sql, code) in [
        ("CREATE SCHEMA lake.s", "42P06"),
        ("CREATE SCHEMA lake.\"non-nullable\"", "42P06"),
        ("CREATE SCHEMA lake.\"concurrent\"", "42P06"),
        (
            "CREATE TABLE lake.s.t (id BIGINT NOT NULL, note VARCHAR)",
            "42P07",
        ),
    ] {
        assert_eq!(kinds(&client.query(sql).await), ['C', 'Z'], "{sql}");
        let replies = client.query(sql).await;
        assert_eq!(sqlstate(&replies), code, "{sql}: {replies:?}");
    }
    // Omitting a required NOT NULL column maps to 23502 (not_null_violation), not 42601.
    let missing_not_null = client
        .query("INSERT INTO lake.s.t (note) VALUES ('ok')")
        .await;
    assert_eq!(
        sqlstate(&missing_not_null),
        "23502",
        "missing NOT NULL column: {missing_not_null:?}"
    );
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_denied_default_catalog_stays_hidden_and_metadata_views_stay_open() {
    let dir = TestDir::new("pgwire-denied-default");
    let config = ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    };
    let roles = |role: &str| Principal {
        roles: [role.to_owned()].into_iter().collect(),
        ..principal(role, &["query:read"])
    };
    let options = JobOptions {
        authenticator: Some(tokens(vec![
            ("member", roles("finance")),
            ("outsider", roles("sales")),
        ])),
        ..Default::default()
    };
    let control = plane(config, options);
    let ws = goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
        "[defaults]\ncatalog = \"finance.payroll\"\n\
         [catalogs.finance]\ntype = \"iceberg\"\nuri = \"{}\"\nread_only = false\n",
        goose_lakehouse::iceberg::metadata::path_to_file_uri(dir.path()).unwrap()
    ))
    .unwrap();
    control.reload_workspace(None, Some(&ws)).unwrap();
    for sql in [
        "CREATE SCHEMA finance.payroll",
        "CREATE TABLE finance.payroll.salaries (id BIGINT)",
    ] {
        control.session_overlay().execute_sql(sql, None).unwrap();
    }
    let rule = goose_control::CatalogAccessRule {
        allow_roles: vec!["finance".into()],
        ..Default::default()
    };
    control.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        [("finance".to_owned(), rule)].into(),
    )));
    let server = Server::start(control).await;
    for (token, subject, catalog, schema, tables) in [
        ("member", "finance", "finance", "payroll", "1"),
        ("outsider", "sales", "memory", "default", "0"),
    ] {
        let mut client = server.login(token).await;
        // Authenticated PGWire sessions must report the authenticated token principal rather than
        // the unverified startup `user` ("ada") in both fast probes and engine-evaluated SQL.
        for sql in ["SELECT current_user", "SELECT session_user"] {
            assert_eq!(
                rows(&client.query(sql).await),
                [[subject]],
                "{token}: {sql}"
            );
        }
        assert_eq!(
            rows(
                &client
                    .query("SELECT current_user, session_user, pg_catalog.current_user WHERE true")
                    .await
            ),
            [[subject, subject, subject]],
            "{token}: authenticated general SQL current_user"
        );
        assert_eq!(
            rows(&client.query("SELECT current_catalog").await),
            [[catalog]],
            "{token}: SELECT current_catalog"
        );
        for sql in ["SHOW search_path", "SELECT current_schema()"] {
            assert_eq!(rows(&client.query(sql).await), [[schema]], "{token}: {sql}");
        }
        // Engine-evaluated queries must share the same hidden default catalog/schema boundary.
        assert_eq!(
            rows(&client.query("SELECT current_schema(), 1").await),
            [[schema, "1"]],
            "{token}: SELECT current_schema(), 1"
        );
        assert_eq!(
            rows(&client.query("SELECT current_database(), 1").await),
            [[catalog, "1"]],
            "{token}: SELECT current_database(), 1"
        );
        for view in ["system.tables", "information_schema.tables"] {
            let sql = format!("SELECT COUNT(*) FROM {view} WHERE table_name = 'salaries'");
            let replies = client.query(&sql).await;
            assert_eq!(rows(&replies), [[tables]], "{token}: {view}: {replies:?}");
        }
        let replies = client
            .query("SELECT nspname FROM pg_catalog.pg_namespace")
            .await;
        assert!(kinds(&replies).contains(&'C'), "{token}: {replies:?}");
        let replies = client.query("SELECT * FROM salaries").await;
        assert_eq!(
            kinds(&replies).contains(&'E'),
            token == "outsider",
            "{replies:?}"
        );
    }
    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}

#[tokio::test]
async fn pgwire_bi_schema_search_path_quoted_gucs_datestyle_and_show_all() {
    // 1. Default memory session: current_schema() and search_path are "default" (never "main") and
    //    `SELECT * FROM <current_schema>.<table>` resolves registered memory tables.
    let mem_control = open_plane();
    let mem_schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "id",
        goose_ir::DataType::Int64,
        false,
    )]);
    let mem_batch = goose_vector::RowVector::new(
        Arc::new(mem_schema.clone()),
        vec![
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int64,
                &[goose_ir::ScalarValue::Int64(7)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    mem_control.catalog.register_custom_table(
        "mem_items",
        Arc::new(goose_io::MemoryTableSource::new(
            "mem_items",
            mem_schema,
            vec![mem_batch],
        )),
    );
    let mem_server = Server::start(mem_control).await;
    let mut mem_client = mem_server.client().await;
    assert_eq!(
        rows(&mem_client.query("SELECT current_schema()").await),
        [["default"]]
    );
    assert_eq!(
        rows(&mem_client.query("SHOW search_path").await),
        [["default"]]
    );
    assert_eq!(
        rows(&mem_client.query("SHOW \"search_path\"").await),
        [["default"]]
    );
    assert_eq!(
        rows(&mem_client.query("SELECT id FROM default.mem_items").await),
        [["7"]]
    );
    assert_eq!(
        rows(
            &mem_client
                .query("SELECT id FROM \"default\".mem_items")
                .await
        ),
        [["7"]]
    );
    mem_server.shutdown.request_shutdown();
    mem_server.task.await.unwrap().unwrap();

    // 2. Workspace with `[defaults] catalog = "lake.analytics"` + `USE` + `SET [LOCAL]
    //    search_path`.
    let dir = TestDir::new("pgwire-bi-schema");
    let wh_uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(dir.path()).unwrap();
    let ws = goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
        r#"[defaults]
catalog = "lake.analytics"

[catalogs.lake]
type = "iceberg"
uri = "{wh_uri}"
read_only = false
"#
    ))
    .unwrap();
    let control = plane(
        ControlPlaneConfig {
            allow_local_paths: true,
            ..Default::default()
        },
        Default::default(),
    );
    control.reload_workspace(None, Some(&ws)).unwrap();
    for setup_sql in [
        "CREATE SCHEMA lake.analytics",
        "CREATE SCHEMA lake.staging",
        "CREATE SCHEMA lake.default",
        "CREATE TABLE lake.analytics.orders (id BIGINT)",
        "INSERT INTO lake.analytics.orders VALUES (101)",
        "CREATE TABLE lake.staging.orders (id BIGINT)",
        "INSERT INTO lake.staging.orders VALUES (202)",
        "CREATE TABLE lake.default.root_tbl (id BIGINT)",
        "INSERT INTO lake.default.root_tbl VALUES (303)",
    ] {
        control
            .session_overlay()
            .execute_sql(setup_sql, None)
            .unwrap();
    }

    let server = Server::start(control).await;
    let mut client = server.client().await;

    // Fresh session inherits `[defaults].catalog = "lake.analytics"`.
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["analytics"]]
    );
    assert_eq!(
        rows(&client.query("SHOW search_path").await),
        [["analytics"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["101"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM analytics.orders").await),
        [["101"]]
    );

    // Extended query protocol Describe + Execute also resolves against active session schema.
    let ext_replies = client
        .batch(&[
            parse("q_ord", "SELECT id FROM orders WHERE id = $1", &[]),
            describe('S', "q_ord"),
            bind("q_ord", &[Some(b"101")], false),
            execute(0),
            sync(),
        ])
        .await;
    assert_eq!(rows(&ext_replies), [["101"]], "{ext_replies:?}");

    // `SET search_path` (including `$user` skip and multi-arg list) aligns `current_schema()`,
    // `SHOW search_path`, and SQL table resolution.
    client
        .query("SET \"search_path\" TO \"$user\", 'staging', 'default'")
        .await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["staging"]]
    );
    assert_eq!(
        rows(&client.query("SHOW \"search_path\"").await),
        [["\"$user\", staging, default"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["202"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM staging.orders").await),
        [["202"]]
    );

    // Explicitly setting `search_path = 'default'` overrides `[defaults].catalog =
    // "lake.analytics"`.
    client.query("SET search_path = 'default'").await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["default"]]
    );
    assert_eq!(rows(&client.query("SHOW search_path").await), [["default"]]);
    assert_eq!(
        rows(&client.query("SELECT id FROM root_tbl").await),
        [["303"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM default.root_tbl").await),
        [["303"]]
    );

    // `SET LOCAL search_path` scopes to the transaction block and rolls back cleanly.
    client
        .query("BEGIN; SET LOCAL \"search_path\" = 'staging'")
        .await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["staging"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["202"]]
    );
    client.query("ROLLBACK").await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["default"]]
    );

    // `RESET "search_path"` restores the session's `[defaults].catalog` schema (`analytics`).
    client.query("RESET \"search_path\"").await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["analytics"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["101"]]
    );

    // `USE` updates the stateful PGWire session catalog & schema; failed `USE` preserves state.
    let use_staging = client.query("USE lake.staging").await;
    assert_eq!(rows(&use_staging), [["lake", "staging"]]);
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["staging"]]
    );
    assert_eq!(rows(&client.query("SHOW search_path").await), [["staging"]]);
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["202"]]
    );

    let bad_use = client.query("USE no_such_catalog.foo").await;
    assert!(bad_use.iter().any(|r| r.kind == 'E'), "{bad_use:?}");
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["staging"]]
    );

    let use_lake = client.query("USE lake").await;
    assert_eq!(rows(&use_lake), [["lake", "default"]]);
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["default"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM root_tbl").await),
        [["303"]]
    );

    let use_mem = client.query("USE memory").await;
    assert_eq!(rows(&use_mem), [["memory", "default"]]);
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["default"]]
    );
    client.query("SET search_path = \"$user\"").await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["default"]]
    );
    assert_eq!(
        rows(&client.query("SELECT current_schema(), 1").await),
        [["default", "1"]]
    );

    // `DISCARD ALL` restores the server baseline (`lake.analytics`).
    client.query("DISCARD ALL").await;
    assert_eq!(
        rows(&client.query("SELECT current_schema()").await),
        [["analytics"]]
    );
    assert_eq!(
        rows(&client.query("SELECT id FROM orders").await),
        [["101"]]
    );

    // 3. Multi-argument `DateStyle` + double-quoted GUC identifiers (`SET`, `SHOW`, `RESET`).
    for (set_sql, expected) in [
        ("SET DateStyle = 'ISO', 'MDY'", "ISO, MDY"),
        ("SET DateStyle TO 'ISO', 'DMY'", "ISO, DMY"),
        ("SET \"DateStyle\" = 'ISO', 'YMD'", "ISO, YMD"),
        ("SET \"DateStyle\" = 'MDY', 'ISO'", "ISO, MDY"),
        ("SET \"DateStyle\" = 'ISO, DMY'", "ISO, DMY"),
        ("SET DateStyle = 'YMD'", "ISO, YMD"),
        ("SET DateStyle = 'ISO'", "ISO, YMD"),
    ] {
        let replies = client.query(set_sql).await;
        assert!(
            !replies.iter().any(|r| r.kind == 'E'),
            "{set_sql}: {replies:?}"
        );
        assert_eq!(
            rows(&client.query("SHOW \"DateStyle\"").await),
            [[expected]],
            "{set_sql}"
        );
    }
    // Negative DateStyle & search_path boundary matrix: rejected with 22023 without mutating state.
    for invalid_set in [
        "SET DateStyle = 'Postgres'",
        "SET DateStyle = 'Postgres', 'MDY'",
        "SET DateStyle = 'SQL', 'DMY'",
        "SET DateStyle = 'German', 'DMY'",
        "SET DateStyle = 'ISO', 'BOGUS'",
        "SET DateStyle = 'ISO', 'MDY', 'DMY'",
        "SET DateStyle = ''",
        "SET DateStyle = 'ISO', ''",
        "SET search_path = '\"\"'",
        "SET search_path = 'analytics', ''",
    ] {
        let replies = client.query(invalid_set).await;
        assert_eq!(sqlstate(&replies), "22023", "{invalid_set}: {replies:?}");
    }
    assert_eq!(
        rows(&client.query("SHOW \"DateStyle\"").await),
        [["ISO, YMD"]]
    );
    let reset_ds = client.query("RESET \"DateStyle\"").await;
    assert!(
        reset_ds
            .iter()
            .any(|r| r.kind == 'S' && r.text() == "DateStyle=ISO, MDY"),
        "{reset_ds:?}"
    );
    assert_eq!(rows(&client.query("SHOW DateStyle").await), [["ISO, MDY"]]);

    let set_tz = client.query("SET \"TimeZone\" = 'UTC'").await;
    assert!(!set_tz.iter().any(|r| r.kind == 'E'));
    assert_eq!(rows(&client.query("SHOW \"TimeZone\"").await), [["UTC"]]);
    assert!(
        !client
            .query("RESET \"TimeZone\"")
            .await
            .iter()
            .any(|r| r.kind == 'E')
    );

    let set_app = client.query("SET \"application_name\" = 'DBeaver'").await;
    assert!(
        set_app
            .iter()
            .any(|r| r.kind == 'S' && r.text() == "application_name=DBeaver"),
        "{set_app:?}"
    );
    assert_eq!(
        rows(&client.query("SHOW \"application_name\"").await),
        [["DBeaver"]]
    );
    // Single-quoted `'DEFAULT'` is a literal string value, whereas unquoted `DEFAULT` resets.
    client.query("SET \"application_name\" = 'DEFAULT'").await;
    assert_eq!(
        rows(&client.query("SHOW \"application_name\"").await),
        [["DEFAULT"]]
    );
    client.query("SET \"application_name\" = DEFAULT").await;
    assert_eq!(
        rows(&client.query("SHOW \"application_name\"").await),
        [[""]]
    );
    client.query("SET \"application_name\" = 'DBeaver'").await;

    // 4. `SHOW ALL` returns `(name, setting, description)` across simple and extended protocols.
    client.query("BEGIN READ ONLY").await;
    let show_all = client.query("/* BI probe */ SHOW ALL;").await;
    assert_eq!(
        show_all[0].columns(),
        ["name:25:-1:0", "setting:25:-1:0", "description:25:-1:0"]
    );
    let all_rows = rows(&show_all);
    assert!(all_rows.len() >= 19, "{all_rows:?}");
    let by_name: std::collections::BTreeMap<&str, (&str, &str)> = all_rows
        .iter()
        .map(|r| {
            assert_eq!(r.len(), 3);
            assert!(!r[0].is_empty() && !r[2].is_empty(), "{r:?}");
            (r[0].as_str(), (r[1].as_str(), r[2].as_str()))
        })
        .collect();
    assert_eq!(by_name.get("DateStyle").map(|v| v.0), Some("ISO, MDY"));
    assert_eq!(by_name.get("TimeZone").map(|v| v.0), Some("UTC"));
    assert_eq!(
        by_name.get("application_name").map(|v| v.0),
        Some("DBeaver")
    );
    assert_eq!(by_name.get("search_path").map(|v| v.0), Some("analytics"));
    assert_eq!(
        by_name.get("transaction_read_only").map(|v| v.0),
        Some("on")
    );
    assert_eq!(
        show_all
            .iter()
            .find(|r| r.kind == 'C')
            .map(Reply::text)
            .as_deref(),
        Some("SHOW")
    );

    let ext_show_all = client
        .batch(&[
            parse("all_gucs", "SHOW ALL", &[]),
            describe('S', "all_gucs"),
            bind("all_gucs", &[], false),
            execute(0),
            sync(),
        ])
        .await;
    assert_eq!(rows(&ext_show_all), all_rows);
    client.query("ROLLBACK").await;

    // 5. Double-quoted GUC names cannot bypass monotonic session sandbox restrictions.
    client.query("SET sandbox_read_only = true").await;
    for bypass in [
        "SET \"sandbox_read_only\" = false",
        "RESET \"sandbox_read_only\"",
        "SET \"default_transaction_read_only\" = 'off'",
    ] {
        let denied = client.query(bypass).await;
        assert_eq!(sqlstate(&denied), "42501", "{bypass}: {denied:?}");
    }

    server.shutdown.request_shutdown();
    server.task.await.unwrap().unwrap();
}
