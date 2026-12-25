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

use goose_io::HttpUrlPolicy;
use goose_io::LocationPolicy;
use goose_io::policy::GrantMode;
use goose_io::policy::LocationGrant;
use goose_ir::ErrorCode;

#[test]
fn location_grant_parses_modes_and_rejects_malformed_specs() {
    let r = LocationGrant::parse("r:s3://My-Bucket/raw/*").unwrap();
    assert_eq!(r.mode, GrantMode::Read);
    assert_eq!(r.to_string(), "r:s3://my-bucket/raw/*");

    let m = LocationGrant::parse("maintain:gs://Analytics-Bucket/lake/**").unwrap();
    assert_eq!(m.mode, GrantMode::Maintain);
    assert_eq!(m.to_string(), "m:gs://Analytics-Bucket/lake/*");

    let rw = LocationGrant::parse("RW:abfss://cont@acct.dfs.core.windows.net/warehouse/*").unwrap();
    assert_eq!(rw.mode, GrantMode::ReadWrite);
    assert_eq!(rw.to_string(), "rw:az://cont@acct/warehouse/*");

    for bad in [
        "",
        "s3://bucket/prefix",
        "admin:s3://bucket/prefix",
        "r:",
        "r:s3://",
        "r:s3:///",
        "r:s3://bucket/*/nested",
        "r:s3://bucket/a/../secret/*",
        "r:s3://bucket/a/%2e%2e/secret/*",
        "r:https://example.com/public/../admin/*",
        "r:https://example.com/public/%2e%2e/admin/*",
        "r:s3://bucket/path?token=secret",
        "r:s3://bucket/path#frag",
        "r:http:///missing-host",
        "r:file://",
    ] {
        assert!(
            LocationGrant::parse(bad).is_err(),
            "expected invalid grant spec to fail: {bad:?}"
        );
    }
}

#[test]
fn remote_grants_enforce_mode_segment_boundary_azure_account_and_denial_precedence() {
    let grants = vec![
        LocationGrant::parse("r:s3://lake/raw/*").unwrap(),
        LocationGrant::parse("m:s3://lake/curated/*").unwrap(),
        LocationGrant::parse("rw:s3://lake/out/*").unwrap(),
        LocationGrant::parse("r:abfss://cont@acct-a.dfs.core.windows.net/data/*").unwrap(),
        LocationGrant::parse("r:http://169.254.169.254/*").unwrap(),
    ];
    let policy = LocationPolicy::confined(Vec::new())
        .with_grants(grants)
        .with_denied_remote_prefixes(vec!["s3://lake/out/_goose_shuffle".to_owned()]);

    // Read-only prefix: read OK, maintain & write denied with actionable hints.
    assert!(policy.check_read_path("s3://lake/raw/a.parquet").is_ok());
    let err = policy
        .check_maintain_path("s3://lake/raw/a.parquet")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(
        err.message.contains("--grant \"m:s3://lake/raw/*\""),
        "{}",
        err.message
    );
    let err = policy
        .check_write_path("s3://lake/raw/a.parquet")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(
        err.message.contains("--grant \"rw:s3://lake/raw/*\""),
        "{}",
        err.message
    );

    // Maintain prefix: read & maintain OK, logical write denied.
    assert!(
        policy
            .check_read_path("s3://lake/curated/t/data/0.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_maintain_path("s3://lake/curated/t/data/0.parquet")
            .is_ok()
    );
    let err = policy
        .check_write_path("s3://lake/curated/t/data/0.parquet")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(
        err.message
            .contains("--grant \"rw:s3://lake/curated/t/data/*\""),
        "{}",
        err.message
    );

    // Read-write prefix: all 3 OK except internal denied prefix ALWAYS wins.
    assert!(
        policy
            .check_write_path("s3://lake/out/part-0.parquet")
            .is_ok()
    );
    let err = policy
        .check_read_path("s3://lake/out/_goose_shuffle/stage.bin")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(err.message.contains("internal storage"), "{}", err.message);

    // Segment boundary & parent traversal cannot escape.
    for denied in [
        "s3://lake/raw2/a.parquet",
        "s3://lake/raw/../secret/a.parquet",
        "s3://lake/raw/%2e%2e/secret/a.parquet",
        "s3://other-bucket/a.parquet",
    ] {
        let err = policy.check_read_path(denied).unwrap_err();
        assert_eq!(err.code, ErrorCode::AccessDenied, "{denied}");
        assert!(
            err.message.contains("--grant \"r:"),
            "{denied}: {}",
            err.message
        );
    }

    // Azure allow-grant fails closed when account is missing or different.
    assert!(
        policy
            .check_read_path("az://cont@acct-a/data/part.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_read_path("az://cont/data/part.parquet")
            .is_err()
    );
    assert!(
        policy
            .check_read_path("abfss://cont@acct-b.dfs.core.windows.net/data/part.parquet")
            .is_err()
    );

    // HttpUrlPolicy IMDS block ALWAYS overrides any remote grant.
    let err = policy
        .check_read_path("http://169.254.169.254/latest/meta-data")
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert_eq!(
        policy.http,
        HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    );
}

#[cfg(unix)]
#[test]
fn local_grants_enforce_modes_symlink_confinement_and_denial_precedence() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let ro_dir = root.join("readonly");
    let maint_dir = root.join("maintain");
    let rw_dir = root.join("readwrite");
    let secret_dir = rw_dir.join("internal_scratch");
    let outside = root.join("outside");
    for dir in [&ro_dir, &maint_dir, &rw_dir, &secret_dir, &outside] {
        std::fs::create_dir_all(dir).unwrap();
    }
    std::fs::write(ro_dir.join("in.csv"), b"a\n1\n").unwrap();
    std::fs::write(outside.join("secret.csv"), b"a\n9\n").unwrap();
    std::os::unix::fs::symlink(outside.join("secret.csv"), rw_dir.join("escape.csv")).unwrap();

    let grants = vec![
        LocationGrant::parse(&format!("r:{}", ro_dir.display())).unwrap(),
        LocationGrant::parse(&format!("m:{}", maint_dir.display())).unwrap(),
        LocationGrant::parse(&format!("rw:{}", rw_dir.display())).unwrap(),
    ];
    let policy = LocationPolicy::confined(Vec::new())
        .with_grants(grants)
        .with_denied_local_roots(vec![secret_dir.clone()]);

    // r: allows read (including glob) and denies write/maintain with actionable hint.
    assert!(
        policy
            .check_read_path(ro_dir.join("in.csv").to_str().unwrap())
            .is_ok()
    );
    assert!(
        policy
            .check_read_path(ro_dir.join("*.csv").to_str().unwrap())
            .is_ok()
    );
    let err = policy
        .check_write_path(ro_dir.join("new.csv").to_str().unwrap())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::AccessDenied);
    assert!(
        err.message.contains("outside the configured roots"),
        "{}",
        err.message
    );
    assert!(err.message.contains("--grant \"rw:"), "{}", err.message);

    // m: allows read + maintain, denies logical write.
    assert!(
        policy
            .check_read_path(maint_dir.join("part.parquet").to_str().unwrap())
            .is_ok()
    );
    assert!(
        policy
            .check_maintain_path(maint_dir.join("part.parquet").to_str().unwrap())
            .is_ok()
    );
    assert!(
        policy
            .check_write_path(maint_dir.join("part.parquet").to_str().unwrap())
            .is_err()
    );

    // rw: allows read/maintain/write inside rw_dir, blocks symlink escape & denied internal dir.
    assert!(
        policy
            .check_write_path(rw_dir.join("ok.parquet").to_str().unwrap())
            .is_ok()
    );
    assert!(
        policy
            .check_read_path(rw_dir.join("escape.csv").to_str().unwrap())
            .is_err()
    );
    assert!(
        policy
            .check_write_path(rw_dir.join("escape.csv").to_str().unwrap())
            .is_err()
    );
    assert!(
        policy
            .check_write_path(secret_dir.join("spill.bin").to_str().unwrap())
            .is_err()
    );

    // Symlink escape diagnostic never reveals the resolved outside path.
    let err = policy
        .check_read_path(rw_dir.join("escape.csv").to_str().unwrap())
        .unwrap_err();
    assert!(
        !err.message.contains(&outside.display().to_string()),
        "error leaked symlink target: {}",
        err.message
    );

    // RBAC excluded local root blocks access even under a broad parent rw: grant,
    // regardless of whether exclude_local_grant_roots is called before or after with_grants.
    let mut rbac_policy = policy.clone();
    rbac_policy.exclude_local_grant_roots(std::slice::from_ref(&rw_dir));
    assert!(
        rbac_policy
            .check_read_path(rw_dir.join("ok.parquet").to_str().unwrap())
            .is_err()
    );
    assert!(
        rbac_policy
            .check_write_path(rw_dir.join("ok.parquet").to_str().unwrap())
            .is_err()
    );

    let mut pre_excluded = LocationPolicy::confined(Vec::new());
    pre_excluded.exclude_local_grant_roots(std::slice::from_ref(&rw_dir));
    let pre_excluded = pre_excluded.with_grants(vec![
        LocationGrant::parse(&format!("rw:{}", rw_dir.display())).unwrap(),
    ]);
    assert!(
        pre_excluded
            .check_read_path(rw_dir.join("ok.parquet").to_str().unwrap())
            .is_err()
    );

    // P1-2: file:// query/fragment secrets never leak into denial hints, and abfss:// preserves
    // `container@account`.
    let file_err = policy
        .check_concrete_read_path("file:///data/warehouse?token=SECRET#frag")
        .unwrap_err();
    assert!(!file_err.message.contains("SECRET"), "{}", file_err.message);
    assert!(!file_err.message.contains("frag"), "{}", file_err.message);

    let strict_remote = LocationPolicy::confined(Vec::new()).with_strict_remote_grants(Vec::new());
    let az_err = strict_remote
        .check_read_path("abfss://cont@acct.dfs.core.windows.net/data/p.parquet")
        .unwrap_err();
    assert!(
        az_err
            .message
            .contains("--grant \"r:az://cont@acct/data/*\""),
        "{}",
        az_err.message
    );

    // P0-1: inherit_remote_grants intersects (never unions) remote allow-lists.
    let parent_wide = LocationPolicy::confined(Vec::new())
        .with_grants(vec![LocationGrant::parse("rw:s3://lake/*").unwrap()]);
    let mut deny_all = LocationPolicy::confined(Vec::new()).with_strict_remote_grants(Vec::new());
    deny_all.inherit_remote_grants(&parent_wide);
    assert!(deny_all.check_read_path("s3://lake/a.parquet").is_err());

    let mut narrower = LocationPolicy::confined(Vec::new())
        .with_grants(vec![LocationGrant::parse("r:s3://lake/sub/*").unwrap()]);
    narrower.inherit_remote_grants(&parent_wide);
    assert!(narrower.check_read_path("s3://lake/sub/a.parquet").is_ok());
    assert!(
        narrower
            .check_write_path("s3://lake/sub/a.parquet")
            .is_err()
    );
    assert!(
        narrower
            .check_read_path("s3://lake/other/a.parquet")
            .is_err()
    );

    let parent_sub = LocationPolicy::confined(Vec::new())
        .with_grants(vec![LocationGrant::parse("m:s3://lake/sub/*").unwrap()]);
    let mut child_wide = LocationPolicy::confined(Vec::new())
        .with_grants(vec![LocationGrant::parse("rw:s3://lake/*").unwrap()]);
    child_wide.inherit_remote_grants(&parent_sub);
    assert!(
        child_wide
            .check_maintain_path("s3://lake/sub/a.parquet")
            .is_ok()
    );
    assert!(
        child_wide
            .check_write_path("s3://lake/sub/a.parquet")
            .is_err()
    );
    assert!(
        child_wide
            .check_read_path("s3://lake/other/a.parquet")
            .is_err()
    );

    std::fs::remove_dir_all(root).unwrap();
}
