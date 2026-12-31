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

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::authz::*;
use goose_io::auth::Principal;
use goose_lakehouse::workspace::WorkspaceSpec;

#[test]
fn custom_policy_filters_catalog_and_checks_sources_and_sinks() {
    struct Policy;
    impl TableAuthorizer for Policy {
        fn authorize(
            &self,
            _: &Principal,
            access: TableAccess,
            resource: &TableResource<'_>,
        ) -> exn::Result<(), ControlError> {
            let denied = match access {
                TableAccess::Show | TableAccess::Select => {
                    resource.table_name == "sample.tpch.orders"
                }
                TableAccess::Write | TableAccess::Maintain => {
                    resource.location == Some("s3://corp/out.parquet")
                }
            };
            if denied {
                exn::bail!(ControlError::access_denied("Denied by test policy"));
            }
            Ok(())
        }
    }
    let control = ControlPlane::new(Default::default())
        .with_table_authorizer(Arc::new(Policy))
        .session_overlay();
    let view = control.catalog_view();
    let sample = &view.catalogs["sample"];
    assert!(sample.iter().any(|name| name == "sample.tpch.customer"));
    assert!(!sample.iter().any(|name| name == "sample.tpch.orders"));
    for sql in [
        "SELECT * FROM sample.tpch.orders",
        "COPY (SELECT 1 AS id) TO 's3://corp/out.parquet'",
    ] {
        let err = control.describe_sql_schema(sql).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{sql}: {err}");
    }
}

#[test]
fn role_checks_apply_to_every_matching_root_and_respect_component_boundaries() {
    let control = ControlPlane::new(Default::default());
    let spec = WorkspaceSpec::parse(
        r#"[catalogs.finance]
type="directory"
uri="s3://corp/finance"
read_only=false
[catalogs.audits]
type="directory"
uri="s3://corp/finance/audits"
read_only=false
[catalogs.exports]
type="directory"
uri="s3://corp/exports"
read_only=false"#,
    )
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(CatalogAccessPolicy::deny_by_default(
        [
            (
                "finance".into(),
                CatalogAccessRule {
                    public: false,
                    allow_roles: vec!["analyst".into()],
                    maintain_roles: Vec::new(),
                    write_roles: vec!["writer".into()],
                },
            ),
            (
                "audits".into(),
                CatalogAccessRule {
                    public: false,
                    allow_roles: vec!["auditor".into()],
                    maintain_roles: Vec::new(),
                    write_roles: vec!["auditor".into()],
                },
            ),
            (
                "exports".into(),
                CatalogAccessRule {
                    public: true,
                    allow_roles: Vec::new(),
                    maintain_roles: Vec::new(),
                    write_roles: vec!["writer".into()],
                },
            ),
        ]
        .into_iter()
        .collect(),
    )));
    let policy = control.table_policy_for_test();
    let permits = |roles: &[&str], access, path: &str| {
        let mut principal = Principal::operator();
        principal.scopes.remove("cluster:admin");
        principal.roles = roles.iter().map(|r| r.to_string()).collect();
        policy
            .authorize(
                &principal,
                access,
                &TableResource {
                    table_name: "t",
                    mount_alias: None,
                    location: Some(path),
                },
            )
            .is_ok()
    };
    let root = "s3://corp/finance";
    for access in [TableAccess::Select, TableAccess::Show] {
        assert!(permits(&["writer"], access, root));
        assert!(permits(&["analyst"], access, root));
        assert!(!permits(&[], access, "s3://corp/finance/ledger"));
        assert!(!permits(&[], access, "s3://corp/*/ledger.parquet"));
        assert!(permits(&[], access, "s3://corp/finance_public"));
        assert!(permits(&[], access, "s3://corp/exports"));
    }
    assert!(!permits(&["analyst"], TableAccess::Write, root));
    assert!(permits(&["writer"], TableAccess::Write, root));
    assert!(!permits(&[], TableAccess::Write, "s3://corp/exports"));
    assert!(!permits(
        &["writer"],
        TableAccess::Write,
        "s3://corp/finance/audits"
    ));
    assert!(permits(
        &["writer", "auditor"],
        TableAccess::Write,
        "s3://corp/finance/audits"
    ));
    assert!(
        policy
            .authorize(
                &Principal::operator(),
                TableAccess::Write,
                &TableResource {
                    table_name: "t",
                    mount_alias: Some("finance"),
                    location: None
                }
            )
            .is_ok()
    );
}

#[test]
fn deny_by_default_hides_unlisted_catalogs_including_sample() {
    let control = ControlPlane::new(Default::default());
    let spec = WorkspaceSpec::parse(
        r#"[catalogs.finance]
type="directory"
uri="s3://corp/finance"
[catalogs.hr]
type="directory"
uri="s3://corp/hr""#,
    )
    .unwrap();
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(CatalogAccessPolicy::deny_by_default(
        [(
            "finance".into(),
            CatalogAccessRule {
                public: false,
                allow_roles: vec!["analyst".into()],
                maintain_roles: Vec::new(),
                write_roles: Vec::new(),
            },
        )]
        .into_iter()
        .collect(),
    )));
    let policy = control.table_policy_for_test();
    let mut analyst = Principal::operator();
    analyst.scopes.remove("cluster:admin");
    analyst.roles = vec!["analyst".into()];

    // Granted catalog is visible and readable.
    assert!(
        policy
            .authorize(
                &analyst,
                TableAccess::Show,
                &TableResource {
                    table_name: "finance",
                    mount_alias: Some("finance"),
                    location: Some("s3://corp/finance"),
                },
            )
            .is_ok()
    );
    // An explicit empty writer list never inherits reader permissions.
    assert!(
        policy
            .authorize(
                &analyst,
                TableAccess::Write,
                &TableResource {
                    table_name: "finance",
                    mount_alias: Some("finance"),
                    location: None,
                }
            )
            .is_err()
    );
    // Unlisted mounted catalog and built-in `sample` catalog are denied by default.
    for (alias, loc) in [("hr", "s3://corp/hr"), ("sample", "sample://*")] {
        assert!(
            policy
                .authorize(
                    &analyst,
                    TableAccess::Show,
                    &TableResource {
                        table_name: alias,
                        mount_alias: Some(alias),
                        location: Some(loc),
                    },
                )
                .is_err(),
            "{alias} must be denied by default"
        );
    }
    // Admin scope bypasses catalog role checks.
    assert!(
        policy
            .authorize(
                &Principal::operator(),
                TableAccess::Show,
                &TableResource {
                    table_name: "hr",
                    mount_alias: Some("hr"),
                    location: Some("s3://corp/hr"),
                },
            )
            .is_ok()
    );
}

#[test]
fn unauthorized_write_to_read_only_mount_does_not_leak_read_only_status() {
    let dir = tempfile::tempdir().unwrap();
    let marketing = dir.path().join("marketing");
    std::fs::create_dir_all(&marketing).unwrap();
    let spec = goose_lakehouse::workspace::WorkspaceSpec::parse(&format!(
        r#"version = 1
[catalogs.marketing]
type = "directory"
uri = '{}'
read_only = true"#,
        marketing.display()
    ))
    .unwrap();
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        allowed_local_roots: vec![dir.path().to_owned()],
        ..Default::default()
    });
    control.reload_workspace(None, Some(&spec)).unwrap();
    control.set_access_policy(Some(CatalogAccessPolicy::deny_by_default(
        [(
            "marketing".into(),
            CatalogAccessRule {
                public: false,
                allow_roles: vec!["marketing_reader".into()],
                maintain_roles: Vec::new(),
                write_roles: vec!["marketing_writer".into()],
            },
        )]
        .into_iter()
        .collect(),
    )));

    let mut outsider = Principal::operator();
    outsider.scopes.remove("cluster:admin");
    outsider.roles = vec!["analyst".into()];
    let err = control
        .authorize_table_for_test(
            outsider,
            TableAccess::Write,
            "marketing.events",
            Some("marketing"),
            None,
        )
        .unwrap_err();
    assert!(
        err.message.contains("Catalog role required"),
        "expected role denial before read-only check, got: {err}"
    );

    let mut writer = Principal::operator();
    writer.scopes.remove("cluster:admin");
    writer.roles = vec!["marketing_writer".into()];
    let err = control
        .authorize_table_for_test(
            writer,
            TableAccess::Write,
            "marketing.events",
            Some("marketing"),
            None,
        )
        .unwrap_err();
    assert!(
        err.message.contains("read-only"),
        "authorized writer should hit read-only mount error, got: {err}"
    );
}
