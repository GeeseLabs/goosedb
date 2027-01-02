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

use goose_io::LocationPolicy;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_session::SessionContext;
use goose_session::SqlOutput;

fn show_sandbox_map(
    ctx: &mut SessionContext,
) -> std::collections::BTreeMap<String, (String, bool)> {
    assert!(
        ctx.execute_etl_sql("SHOW sandbox")
            .unwrap_err()
            .message
            .contains("SHOW SETTINGS")
    );
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql("SHOW SETTINGS").unwrap() else {
        panic!("expected rows");
    };
    let mut out = std::collections::BTreeMap::new();
    for b in batches {
        for row in b.active_indices() {
            let ScalarValue::Utf8(k) = b.column(0).get_scalar(row) else {
                panic!("expected setting name");
            };
            let ScalarValue::Utf8(v) = b.column(1).get_scalar(row) else {
                panic!("expected setting value");
            };
            let ScalarValue::Boolean(locked) = b.column(3).get_scalar(row) else {
                panic!("expected locked bool");
            };
            out.insert(k, (v, locked));
        }
    }
    out
}

#[test]
fn sandbox_monotonic_deescalation_and_lock_seal_prevent_relaxation() {
    let mut ctx = SessionContext::new();

    // 1. Tighten numeric ceilings monotonically.
    ctx.execute_etl_sql("SET sandbox_max_scan_bytes = '10MiB'")
        .unwrap();
    ctx.execute_etl_sql("SET sandbox_max_scan_bytes = '4MiB'")
        .unwrap();
    // Raising above current ceiling fails closed with AccessDenied.
    let err = ctx
        .execute_etl_sql("SET sandbox_max_scan_bytes = '8MiB'")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied, "{err}");

    ctx.execute_etl_sql("SET sandbox_max_memory = '128MiB'")
        .unwrap();
    assert_eq!(ctx.config().memory_limit_bytes, Some(128 * 1024 * 1024));
    ctx.execute_etl_sql("SET sandbox_max_memory = '64MiB'")
        .unwrap();
    assert_eq!(ctx.config().memory_limit_bytes, Some(64 * 1024 * 1024));
    assert_eq!(
        ctx.execute_etl_sql("SET sandbox_max_memory = '96MiB'")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    ctx.execute_etl_sql("SET sandbox_timeout_ms = '10s'")
        .unwrap();
    ctx.execute_etl_sql("SET sandbox_timeout_ms = 2500")
        .unwrap();
    assert_eq!(
        ctx.execute_etl_sql("SET sandbox_timeout_ms = 5000")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    ctx.execute_etl_sql("SET sandbox_max_recursion_depth = 32")
        .unwrap();
    assert_eq!(ctx.config().max_recursion_iterations, 32);
    // Raising via either sandbox_max_recursion_depth or standard SET/RESET max_recursion_depth
    // fails.
    assert_eq!(
        ctx.execute_etl_sql("SET sandbox_max_recursion_depth = 64")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    assert_eq!(
        ctx.execute_etl_sql("SET max_recursion_depth = 64")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    assert_eq!(
        ctx.execute_etl_sql("SET max_recursion_depth = 0")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    assert_eq!(
        ctx.execute_etl_sql("RESET max_recursion_depth")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );

    // 2. RESET / DEFAULT on any sandbox setting ALWAYS fails closed.
    for sql in [
        "RESET sandbox_max_scan_bytes",
        "SET sandbox_max_scan_bytes = DEFAULT",
        "RESET sandbox_lock",
        "SET sandbox_read_only = DEFAULT",
    ] {
        let e = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(e.code, ErrorCode::AccessDenied, "{sql}: {e}");
    }

    // 3. Latch read-only and verify DDL/DML are immediately rejected and cannot be re-enabled.
    ctx.execute_etl_sql("SET sandbox_read_only = true").unwrap();
    assert!(ctx.is_read_only());
    assert_eq!(
        ctx.execute_etl_sql("SET sandbox_read_only = false")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    assert_eq!(
        ctx.execute_etl_sql("CREATE TABLE forbidden (id INT)")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    // Read-only session can still inspect SHOW sandbox and seal via SET sandbox_lock = true!
    ctx.execute_etl_sql("SET sandbox_lock = true").unwrap();

    // 4. Once locked, unlocking and ANY modification (even tightening) fail closed with
    //    AccessDenied.
    for sql in [
        "SET sandbox_lock = false",
        "SET sandbox_deny_local = true",
        "SET sandbox_max_scan_bytes = '1MiB'",
        "SET max_recursion_depth = 16",
    ] {
        let e = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(e.code, ErrorCode::AccessDenied, "{sql}: {e}");
    }

    let state = show_sandbox_map(&mut ctx);
    assert_eq!(state["sandbox_read_only"], ("true".into(), true));
    assert_eq!(
        state["sandbox_max_scan_bytes"],
        ((4 * 1024 * 1024).to_string(), true)
    );
    assert_eq!(
        state["sandbox_max_memory"],
        ((64 * 1024 * 1024).to_string(), true)
    );
    assert_eq!(state["sandbox_timeout_ms"], ("2500".into(), true));
    assert_eq!(state["sandbox_max_recursion_depth"], ("32".into(), true));
    assert_eq!(state["sandbox_lock"], ("true".into(), true));

    // 5. Forked child sessions inherit the locked sandbox state.
    let mut forked = ctx.fork();
    assert!(forked.is_read_only());
    assert_eq!(
        forked
            .execute_etl_sql("SET sandbox_lock = false")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
}

#[test]
fn sandbox_deny_local_and_max_scan_bytes_enforce_runtime_isolation() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("sample.csv");
    let mut payload = String::from("id,body\n");
    for i in 0..200 {
        payload.push_str(&format!("{i},xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n"));
    }
    std::fs::write(&csv, payload).unwrap();

    // Start with an explicit local read grant for `dir`.
    let policy = LocationPolicy::confined(Vec::new()).with_grants(vec![
        LocationGrant::parse(&format!("r:{}", dir.display())).unwrap(),
    ]);
    let mut ctx = SessionContext::new().with_location_policy(policy);

    // 1. Before de-escalation, reading `csv` succeeds.
    ctx.execute_etl_sql(&format!("SELECT COUNT(*) FROM '{}'", csv.display()))
        .unwrap();

    // 2. Setting a tiny sandbox_max_scan_bytes in a multi-statement script enforces scan budget!
    let scan_err = ctx
        .execute_etl_sql(&format!(
            "SET sandbox_max_scan_bytes = 64; SELECT COUNT(*) FROM '{}'",
            csv.display()
        ))
        .unwrap_err();
    assert!(
        scan_err.message.contains("max_scan_bytes"),
        "expected max_scan_bytes violation, got: {scan_err}"
    );

    // 3. Setting sandbox_deny_local = true strips BOTH confined roots AND local grants!
    let mut ctx2 = SessionContext::new().with_location_policy(
        LocationPolicy::confined(Vec::new()).with_grants(vec![
            LocationGrant::parse(&format!("r:{}", dir.display())).unwrap(),
        ]),
    );
    ctx2.execute_etl_sql("SET sandbox_deny_local = true")
        .unwrap();
    assert_eq!(
        ctx2.execute_etl_sql("SET sandbox_deny_local = false")
            .unwrap_err()
            .code,
        ErrorCode::AccessDenied
    );
    let deny_err = ctx2
        .execute_etl_sql(&format!("SELECT COUNT(*) FROM '{}'", csv.display()))
        .unwrap_err();
    assert_eq!(deny_err.code, ErrorCode::AccessDenied, "{deny_err}");

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn sandbox_deny_local_blocks_preregistered_local_tables_views_and_iceberg_metadata() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("secret.csv");
    std::fs::write(&csv, "id,secret\n1,top_secret\n2,classified\n").unwrap();
    let ice_dir = dir.join("secret_ice");

    let mut ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    ctx.register_location("secret_csv", csv.to_str().unwrap())
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW secret_view AS SELECT * FROM secret_csv")
        .unwrap();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE secret_ice (id INT, note VARCHAR) USING ICEBERG LOCATION '{}'",
        ice_dir.display()
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO secret_ice VALUES (1, 'alpha')")
        .unwrap();

    // Sanity: pre-registered local tables and Iceberg metadata are readable before de-escalation.
    ctx.execute_etl_sql("SELECT COUNT(*) FROM secret_csv")
        .unwrap();
    ctx.execute_etl_sql("SELECT COUNT(*) FROM secret_view")
        .unwrap();
    ctx.execute_etl_sql("SELECT COUNT(*) FROM secret_ice")
        .unwrap();
    ctx.execute_etl_sql("SELECT COUNT(*) FROM iceberg_snapshots('secret_ice')")
        .unwrap();

    // De-escalate and seal.
    ctx.execute_etl_sql("SET sandbox_deny_local = true; SET sandbox_lock = true")
        .unwrap();

    for sql in [
        "SELECT * FROM secret_csv",
        "SELECT * FROM secret_view",
        "SELECT * FROM secret_ice",
        "SELECT * FROM iceberg_snapshots('secret_ice')",
        "DESCRIBE secret_csv",
        "DESCRIBE secret_view",
        "DESCRIBE secret_ice",
        "DESCRIBE SELECT * FROM secret_csv",
        "DESCRIBE (SELECT * FROM secret_view)",
        "DESCRIBE WITH c AS (SELECT * FROM secret_ice) SELECT * FROM c",
    ] {
        let err = ctx.execute_etl_sql(sql).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{sql}: {err}");
    }

    // information_schema.columns and SHOW TABLES must not leak denied local tables or views.
    let SqlOutput::Rows { batches, .. } = ctx
        .execute_etl_sql("SELECT table_name FROM information_schema.columns")
        .unwrap()
    else {
        panic!("expected rows");
    };
    for batch in batches {
        for row in batch.active_indices() {
            if let ScalarValue::Utf8(name) = batch.column(0).get_scalar(row) {
                assert!(
                    !matches!(name.as_str(), "secret_csv" | "secret_ice" | "secret_view"),
                    "information_schema.columns leaked denied local table '{name}'"
                );
            }
        }
    }
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql("SHOW TABLES").unwrap() else {
        panic!("expected rows");
    };
    for batch in batches {
        for row in batch.active_indices() {
            if let ScalarValue::Utf8(name) = batch.column(0).get_scalar(row) {
                assert!(
                    !matches!(name.as_str(), "secret_csv" | "secret_ice"),
                    "SHOW TABLES leaked denied local table '{name}'"
                );
            }
        }
    }

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn embedded_database_session_enforces_sandbox_scan_bytes_and_timeout() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let csv = dir.join("big.csv");
    let mut payload = String::from("id,body\n");
    for i in 0..300 {
        payload.push_str(&format!("{i},yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy\n"));
    }
    std::fs::write(&csv, payload).unwrap();

    let ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    let db = goose_dataframe::Database::from_context(ctx);
    let session = db
        .session(goose_dataframe::SessionOptions::default())
        .unwrap();

    // Multi-statement script sets sandbox_max_scan_bytes then immediately queries a local CSV.
    let err = match session.execute_sql_script(&format!(
        "SET sandbox_max_scan_bytes = 64; SELECT COUNT(*) FROM '{}'",
        csv.display()
    )) {
        Ok(stream) => stream.collect::<exn::Result<Vec<_>, _>>().unwrap_err(),
        Err(e) => e,
    };
    assert!(
        err.message.contains("max_scan_bytes"),
        "expected max_scan_bytes failure from embedded Session::execute_sql_script, got: {err}"
    );

    // Subsequent call on the same embedded session inherits the monotonic sandbox limit on DESCRIBE
    // and SELECT alike.
    let err = match session.query(&format!("SELECT COUNT(*) FROM '{}'", csv.display()), &[]) {
        Ok(s) => s.collect::<exn::Result<Vec<_>, _>>().unwrap_err(),
        Err(e) => e,
    };
    assert!(
        err.message.contains("max_scan_bytes"),
        "expected persisted max_scan_bytes failure from embedded Session::query, got: {err}"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn grant_only_location_policy_opens_local_iceberg_and_blocks_hint_symlink_escape() {
    let dir = tempfile::tempdir().unwrap();
    let granted = dir.path().join("granted");
    let outside = dir.path().join("outside");
    let tbl_dir = granted.join("tbl");
    let secret_tbl_dir = outside.join("secret_tbl");
    std::fs::create_dir_all(&granted).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let mut seed = SessionContext::new().with_location_policy(LocationPolicy::default());
    for (name, path) in [("t_ok", &tbl_dir), ("t_out", &secret_tbl_dir)] {
        seed.execute_etl_sql(&format!(
            "CREATE TABLE {name} (id INT, note VARCHAR) USING ICEBERG LOCATION '{}'",
            path.display()
        ))
        .unwrap();
        seed.execute_etl_sql(&format!("INSERT INTO {name} VALUES (1, 'a'), (2, 'b')"))
            .unwrap();
    }

    for mode in ["r", "m"] {
        let policy = LocationPolicy::confined(Vec::new()).with_grants(vec![
            LocationGrant::parse(&format!("{mode}:{}", granted.display())).unwrap(),
        ]);
        let mut ctx = SessionContext::new().with_location_policy(policy);
        let SqlOutput::Rows { batches, .. } = ctx
            .execute_etl_sql(&format!(
                "SELECT id FROM read_iceberg('{}') ORDER BY id",
                tbl_dir.display()
            ))
            .unwrap_or_else(|e| panic!("mode `{mode}:` must read granted Iceberg table: {e}"))
        else {
            panic!("expected rows");
        };
        let ids: Vec<ScalarValue> = batches
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.column(0).get_scalar(i)))
            .collect();
        assert_eq!(ids, vec![ScalarValue::Int32(1), ScalarValue::Int32(2)]);

        let gf = format!(
            "version = 1\n[tables.granted_tbl]\nformat = \"iceberg\"\nuri = \"{}\"\n",
            tbl_dir.display()
        );
        let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&gf).unwrap();
        ctx.apply_workspace(&spec, goose_lakehouse::workspace::TrustPosture::TrustedHost)
            .unwrap_or_else(|e| {
                panic!("mode `{mode}:` apply_workspace must bind granted Iceberg: {e}")
            });
        ctx.execute_etl_sql("SELECT COUNT(*) FROM granted_tbl")
            .unwrap();

        let outside_err = ctx
            .execute_etl_sql(&format!(
                "SELECT * FROM read_iceberg('{}')",
                secret_tbl_dir.display()
            ))
            .unwrap_err();
        assert_eq!(outside_err.code, ErrorCode::AccessDenied, "{outside_err}");
    }

    #[cfg(unix)]
    {
        let escaped_hint = outside.join("escaped-version-hint.text");
        std::fs::write(&escaped_hint, "1\n").unwrap();
        let hint_link = tbl_dir.join("metadata").join("version-hint.text");
        let _ = std::fs::remove_file(&hint_link);
        std::os::unix::fs::symlink(&escaped_hint, &hint_link).unwrap();

        let policy = LocationPolicy::confined(Vec::new()).with_grants(vec![
            LocationGrant::parse(&format!("r:{}", granted.display())).unwrap(),
        ]);
        let mut ctx = SessionContext::new().with_location_policy(policy);
        let escape_err = ctx
            .execute_etl_sql(&format!(
                "SELECT * FROM read_iceberg('{}')",
                tbl_dir.display()
            ))
            .unwrap_err();
        assert_eq!(
            escape_err.code,
            ErrorCode::AccessDenied,
            "symlinked version-hint.text escaping grant must be rejected: {escape_err}"
        );
    }
}

#[test]
fn sandbox_deny_local_preserves_in_memory_temp_table_and_view_access() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("probe.csv");
    std::fs::write(&csv, "a,b\n1,2\n").unwrap();
    let out_csv = dir.path().join("out.csv");

    let mut ctx = SessionContext::new().with_location_policy(LocationPolicy::default());
    ctx.execute_etl_sql("CREATE TEMP TABLE mem_t AS SELECT 7 AS x")
        .unwrap();
    ctx.execute_etl_sql("CREATE TEMP VIEW mem_v AS SELECT x + 1 AS y FROM mem_t")
        .unwrap();
    ctx.execute_etl_sql(&format!("SELECT * FROM '{}'", csv.display()))
        .unwrap();

    ctx.execute_etl_sql("SET sandbox_deny_local = true")
        .unwrap();
    ctx.execute_etl_sql("SET sandbox_lock = true").unwrap();

    let mut forked = ctx.fork();
    for sess in [&mut ctx, &mut forked] {
        let SqlOutput::Rows { batches, .. } = sess
            .execute_etl_sql("SELECT x FROM mem_t")
            .expect("sandbox_deny_local must still allow in-memory TEMP TABLE")
        else {
            panic!("expected rows");
        };
        assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(7)]);

        let SqlOutput::Rows { batches, .. } = sess
            .execute_etl_sql("SELECT y FROM mem_v")
            .expect("sandbox_deny_local must still allow TEMP VIEW over TEMP TABLE")
        else {
            panic!("expected rows");
        };
        assert_eq!(batches[0].get_row(0), vec![ScalarValue::Int64(8)]);

        let read_err = sess
            .execute_etl_sql(&format!("SELECT * FROM '{}'", csv.display()))
            .unwrap_err();
        assert_eq!(read_err.code, ErrorCode::AccessDenied, "{read_err}");

        let copy_err = sess
            .execute_etl_sql(&format!(
                "COPY (SELECT * FROM mem_t) TO '{}' WITH (FORMAT CSV)",
                out_csv.display()
            ))
            .unwrap_err();
        assert_eq!(copy_err.code, ErrorCode::AccessDenied, "{copy_err}");
    }
}
