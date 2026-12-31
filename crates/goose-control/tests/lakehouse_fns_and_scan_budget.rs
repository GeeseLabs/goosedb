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

//! RBAC authorization tests for `iceberg_{snapshots,files,manifests,partitions,history}`
//! across catalog, registered-table, and path boundaries, plus Tier-1 resource error code
//! and remediation hint tests for decompressed `ScanByteBudget` (`max_scan_bytes`).

use std::collections::BTreeMap;
use std::sync::Arc;

use goose_control::CatalogAccessPolicy;
use goose_control::CatalogAccessRule;
use goose_control::CatalogPolicyAuthorizer;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::TableAccess;
use goose_control::TableAuthorizer;
use goose_control::TableResource;
use goose_control::error::ErrorEnvelope;
use goose_io::auth::Principal;
use goose_ir::ErrorCode;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::SessionContext;
use goose_vector::ScanByteBudget;

const METADATA_FUNCTIONS: [&str; 5] = [
    "iceberg_snapshots",
    "iceberg_files",
    "iceberg_manifests",
    "iceberg_partitions",
    "iceberg_history",
];

#[test]
fn lakehouse_metadata_functions_enforce_catalog_registered_and_path_rbac() {
    let dir = tempfile::tempdir().unwrap();
    let pub_wh = dir.path().join("public_wh");
    let sec_wh = dir.path().join("secret_wh");
    let reg_sec = dir.path().join("reg_secret");
    let unmounted = dir.path().join("unmounted_orders");
    std::fs::create_dir_all(&pub_wh).unwrap();
    std::fs::create_dir_all(&sec_wh).unwrap();

    let pub_uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(&pub_wh).unwrap();
    let sec_uri = goose_lakehouse::iceberg::metadata::path_to_file_uri(&sec_wh).unwrap();
    let ws_toml = format!(
        r#"[defaults]
catalog = "public_lake"

[catalogs.public_lake]
type = "iceberg"
uri = "{pub_uri}"
read_only = false

[catalogs.secret_lake]
type = "iceberg"
uri = "{sec_uri}"
read_only = false
"#
    );

    let base_control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    for sql in [
        format!(
            "CREATE TABLE reg_secret (id BIGINT) USING iceberg LOCATION '{}'",
            reg_sec.display()
        ),
        "INSERT INTO reg_secret VALUES (7)".to_owned(),
        format!(
            "CREATE TABLE unmounted_tbl (id BIGINT) USING iceberg LOCATION '{}'",
            unmounted.display()
        ),
        "INSERT INTO unmounted_tbl VALUES (8)".to_owned(),
    ] {
        base_control.execute_sql(&sql, None).unwrap();
    }

    let admin = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    admin
        .apply_workspace(
            &WorkspaceSpec::parse(&ws_toml).unwrap(),
            TrustPosture::TrustedHost,
        )
        .unwrap();
    for sql in [
        "CREATE SCHEMA public_lake.core",
        "CREATE TABLE public_lake.core.orders (id BIGINT)",
        "INSERT INTO public_lake.core.orders VALUES (1), (2)",
        "CREATE SCHEMA secret_lake.core",
        "CREATE TABLE secret_lake.core.orders (id BIGINT)",
        "INSERT INTO secret_lake.core.orders VALUES (99)",
    ] {
        admin.execute_sql(sql, None).unwrap();
    }

    // 1. Denied catalog & direct storage prefix under CatalogPolicyAuthorizer (non-admin analyst).
    let mut rules = BTreeMap::new();
    rules.insert(
        "public_lake".to_owned(),
        CatalogAccessRule {
            public: false,
            allow_roles: vec!["analyst".to_owned()],
            maintain_roles: Vec::new(),
            write_roles: Vec::new(),
        },
    );
    rules.insert("secret_lake".to_owned(), CatalogAccessRule::default());
    let runtime = admin.catalog.read_session().runtime_context();
    let cat_authz = Arc::new(CatalogPolicyAuthorizer::new(
        runtime,
        Arc::new(CatalogAccessPolicy::deny_by_default(rules)),
    ));

    let mut analyst_principal = Principal::operator();
    analyst_principal.scopes = ["query:read".to_owned()].into();
    analyst_principal.roles = ["analyst".to_owned()].into();

    let mut analyst = admin.clone().with_table_authorizer(cat_authz);
    *analyst.principal_mut_for_test() = Arc::new(analyst_principal);

    // Find the physical table directory inside secret_wh to test direct-path exfiltration too.
    let secret_table_dir = sec_wh.join("core").join("orders");
    let secret_dir_escaped = secret_table_dir.to_string_lossy().replace('\'', "''");

    for fn_name in METADATA_FUNCTIONS {
        // Allowed catalog succeeds both fully qualified and default-catalog-relative.
        let ok_fq = analyst
            .execute_sql(
                &format!("SELECT COUNT(*) FROM {fn_name}('public_lake.core.orders')"),
                Some(10),
            )
            .unwrap();
        assert_eq!(ok_fq.rows.len(), 1, "{fn_name} public_lake.core.orders");

        let ok_rel = analyst
            .execute_sql(
                &format!("SELECT COUNT(*) FROM {fn_name}('core.orders')"),
                Some(10),
            )
            .unwrap();
        assert_eq!(ok_rel.rows.len(), 1, "{fn_name} core.orders");

        // Denied catalog fails closed by catalog name AND by physical path under secret_wh.
        for denied_target in ["secret_lake.core.orders", secret_dir_escaped.as_str()] {
            let sql = format!("SELECT * FROM {fn_name}('{denied_target}')");
            let err = analyst.execute_sql(&sql, Some(10)).unwrap_err();
            assert_eq!(err.code, ErrorCode::AccessDenied, "{sql}: {err}");
        }
    }

    // 2. Denied registered table (both bare and `memory.default.<name>`) & denied local path when
    //    local paths are confined (`allow_local_paths: false`).
    struct DenyRegSecretAndUnmounted {
        denied_prefix: String,
    }
    impl TableAuthorizer for DenyRegSecretAndUnmounted {
        fn authorize(
            &self,
            _principal: &Principal,
            access: TableAccess,
            resource: &TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            if access == TableAccess::Select
                && (resource.table_name == "reg_secret"
                    || resource
                        .location
                        .is_some_and(|loc| loc.starts_with(&self.denied_prefix)))
            {
                exn::bail!(ControlError::access_denied("denied by table policy"));
            }
            Ok(())
        }
    }

    let guarded = base_control
        .clone()
        .with_table_authorizer(Arc::new(DenyRegSecretAndUnmounted {
            denied_prefix: unmounted.to_string_lossy().into_owned(),
        }));
    let unmounted_escaped = unmounted.to_string_lossy().replace('\'', "''");

    let no_local = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: false,
        ..Default::default()
    });

    for fn_name in METADATA_FUNCTIONS {
        for target in [
            "reg_secret",
            "memory.default.reg_secret",
            unmounted_escaped.as_str(),
        ] {
            let sql = format!("SELECT * FROM {fn_name}('{target}')");
            let err = guarded.execute_sql(&sql, Some(10)).unwrap_err();
            assert_eq!(err.code, ErrorCode::AccessDenied, "{sql}: {err}");
        }

        // Server with `allow_local_paths: false` denies ad-hoc local path reads on all 5 functions.
        let sql = format!("SELECT * FROM {fn_name}('{unmounted_escaped}')");
        let err = no_local.execute_sql(&sql, Some(10)).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{sql}: {err}");
    }
    // Nonexistent target returns TableNotFound (never DataCorruption or host CWD path).
    let missing_err = base_control
        .execute_sql(
            "SELECT * FROM iceberg_snapshots('no_such_orders_tbl')",
            Some(10),
        )
        .unwrap_err();
    assert_eq!(missing_err.code, ErrorCode::TableNotFound, "{missing_err}");
}

#[test]
fn decompressed_scan_budget_maps_to_quota_exceeded_with_remediation_hint() {
    let dir = tempfile::tempdir().unwrap();
    let csv = dir.path().join("events.csv");
    let csv_escaped = csv.to_string_lossy().replace('\'', "''");
    std::fs::write(&csv, format!("v\n{}", "12345678\n".repeat(1000))).unwrap();
    let sql = format!("SELECT SUM(v) FROM read_csv('{csv_escaped}')");

    // 1. Direct `ScanByteBudget` -> `IoError` code is `QuotaExceeded` (NOT `InvalidSql`).
    let unit_budget = ScanByteBudget::new(Some(16));
    let io_err = unit_budget.lease_up_to(32, 32).unwrap_err();
    assert_eq!(io_err.code, ErrorCode::QuotaExceeded);
    assert_eq!(
        io_err.message,
        "Decompressed scan exceeds max_scan_bytes 16"
    );

    // 2. `SessionContext` (`DataFrameError`) preserves `QuotaExceeded` with clean `message` and
    //    dedicated `hint()`.
    let mut ctx = SessionContext::new();
    ctx.apply_workspace(
        &WorkspaceSpec::parse("[limits]\nmax_scan = 64\n").unwrap(),
        TrustPosture::TrustedHost,
    )
    .unwrap();
    let df_err = ctx.execute_etl_sql(&sql).unwrap_err();
    assert_eq!(df_err.code, ErrorCode::QuotaExceeded, "{df_err:?}");
    assert_eq!(
        df_err.message,
        "Decompressed scan exceeds max_scan_bytes 64"
    );
    let df_hint = df_err.hint().expect("DataFrameError scan budget hint");
    assert!(df_hint.contains("limits.max_scan"), "{df_hint}");

    // 3. `ControlPlane` (`ControlError` + HTTP `ErrorEnvelope`) maps to `QuotaExceeded` (HTTP 429)
    //    with clean `message` and structured `hint` (never recommending nonexistent
    //    --max-scan-bytes).
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        ..Default::default()
    });
    let ctrl_err = {
        let budget = ScanByteBudget::new(Some(64));
        let _scope = budget.enter();
        control.execute_sql(&sql, None).unwrap_err()
    };
    assert_eq!(ctrl_err.code, ErrorCode::QuotaExceeded, "{ctrl_err:?}");
    assert_eq!(
        ctrl_err.message,
        "Decompressed scan exceeds max_scan_bytes 64"
    );
    assert_eq!(ctrl_err.code.http_status(), 429);
    let expected_hint = "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml (or --default-max-scan on 'goose serve' / SET sandbox_max_scan_bytes), or select a larger --profile.";
    assert!(!expected_hint.contains("--max-scan-bytes"));
    assert_eq!(ctrl_err.hint(), Some(expected_hint));
    let envelope = ErrorEnvelope::from_control_error(ctrl_err.code.http_status(), &ctrl_err);
    assert_eq!(envelope.code, "quota_exceeded");
    assert_eq!(
        envelope.message,
        "Decompressed scan exceeds max_scan_bytes 64"
    );
    assert_eq!(envelope.hint.as_deref(), Some(expected_hint));
    assert_eq!(envelope.next_action.as_deref(), Some(expected_hint));
}
