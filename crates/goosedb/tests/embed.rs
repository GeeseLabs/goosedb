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

use goosedb::Database;
use goosedb::DatabaseOptions;
use goosedb::Error;
use goosedb::ExecutionProgressSnapshot;
use goosedb::QueryStream;
use goosedb::Result;
use goosedb::Session;
use goosedb::SessionOptions;

fn run_select_sum(session: &Session) -> Result<(usize, ExecutionProgressSnapshot)> {
    let mut stream: QueryStream =
        session.query("SELECT SUM(x) AS total FROM range(1, 11) t(x)", &[])?;
    let mut total_rows = 0;
    while let Some(batch) = stream.next_batch()? {
        total_rows += batch.active_rows();
    }
    Ok((total_rows, session.progress()))
}

#[test]
fn minimal_facade_opens_queries_and_enforces_read_only() {
    let db = Database::open(":memory:", DatabaseOptions::default()).unwrap();
    let session = db.session(SessionOptions::default()).unwrap();
    let (rows, snapshot) = run_select_sum(&session).unwrap();
    assert_eq!(rows, 1);
    assert_eq!(snapshot.phase, "succeeded");

    let ro = db
        .session(SessionOptions {
            read_only: true,
            ..Default::default()
        })
        .unwrap();
    let err: exn::Exn<Error> = ro
        .query("CREATE TEMP TABLE blocked AS SELECT 1 AS x", &[])
        .err()
        .expect("read-only session must reject writes");
    assert!(
        err.message.to_ascii_lowercase().contains("read-only")
            || err.message.to_ascii_lowercase().contains("read only"),
        "{err:?}"
    );
}
