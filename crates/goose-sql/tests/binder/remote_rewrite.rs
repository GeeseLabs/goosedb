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

//! Rewriting SQL for a remote coordinator.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use goose_sql::PreparedRemoteSql;
use goose_sql::RemoteRewriteContext;
use goose_sql::prepare_remote_sql;

fn rewrite(sql: &str) -> PreparedRemoteSql {
    let catalogs = BTreeSet::from(["raw".to_owned()]);
    let tables = BTreeSet::new();
    let views = BTreeMap::new();
    prepare_remote_sql(
        sql,
        &RemoteRewriteContext {
            default_db: Some("raw.sales"),
            known_catalogs: &catalogs,
            session_tables: &tables,
            remote_views: &views,
        },
    )
    .unwrap_or_else(|error| panic!("{sql:?}: {error:?}"))
}

/// The added FROM clause must land before trailing comments, not inside them.
#[test]
fn show_statements_stay_qualified_before_trailing_comments() {
    for (sql, expected) in [
        ("SHOW TABLES", r#"SHOW TABLES FROM "raw"."sales""#),
        ("SHOW TABLES ;; ", r#"SHOW TABLES FROM "raw"."sales" ;; "#),
        (
            "SHOW TABLES -- all of them",
            r#"SHOW TABLES FROM "raw"."sales" -- all of them"#,
        ),
        (
            "SHOW VIEWS; -- done",
            r#"SHOW VIEWS FROM "raw"."sales"; -- done"#,
        ),
        (
            "SHOW TABLES /* c */;",
            r#"SHOW TABLES FROM "raw"."sales" /* c */;"#,
        ),
        (
            "SHOW SCHEMAS -- catalogs\n",
            "SHOW SCHEMAS FROM \"raw\" -- catalogs\n",
        ),
    ] {
        let prepared = rewrite(sql);
        assert_eq!(prepared.sql, expected, "{sql:?}");
        assert!(prepared.default_db_applied, "{sql:?}");
    }
}
