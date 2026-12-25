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

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_io::LocationPolicy;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;

fn show_sandbox_map(
    ctx: &mut SessionContext,
) -> std::collections::BTreeMap<String, (String, bool)> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql("SHOW sandbox").unwrap() else {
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
            let ScalarValue::Boolean(locked) = b.column(2).get_scalar(row) else {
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
