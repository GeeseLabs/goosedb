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

use goose_lakehouse::test_utils::location::parquet_member;

#[test]
fn flat_parquet_ownership_requires_a_complete_generated_part_name() {
    let run = goose_io::new_run_id();
    for suffix in ["w0-d0-00000", "w0-a42-d1-00000", "w12-d34-100000", "00000"] {
        assert!(parquet_member(&format!("part-{run}-{suffix}.parquet")));
    }
    for stem in [
        "data-orders",
        "part-customers",
        "0000notes",
        "part-custom-w0-d0-00000",
        "part-ff-ff-2-w0-d0-0",
        "part-ff-ff-2-wx-d0-00000",
        "part-ff-ff-2-w0-a01-d0-00000",
        "part-ff-ff-2-w0-a-d0-00000",
        "part-ff-ff-2-w0-d0-00000-extra",
        "part-ff-ff-2-00001",
    ] {
        assert!(!parquet_member(&format!("{stem}.parquet")), "{stem}");
    }
    for name in [
        ".archive=1/orders.parquet",
        "__HIVE_DEFAULT_PARTITION__=1/orders.parquet",
        "bucket=/.private.parquet",
        "bucket=/_private.parquet",
    ] {
        assert!(!parquet_member(name));
    }
    assert!(parquet_member("_archive=1/orders.parquet"));
    assert!(parquet_member("_dt=2026-01-01/part-0.parquet"));
    assert!(parquet_member("bucket=foo.goose/part.parquet"));
    assert!(!parquet_member("bucket=/db.goose.tmp.parquet"));
}

#[test]
fn confined_local_ancestor_check_denies_traversing_outside_sandbox() {
    let dir = tempfile::tempdir().unwrap();
    let sandbox = dir.path().join("sandbox");
    let hive_root = sandbox.join("dt=2026-01-01");
    std::fs::create_dir_all(&hive_root).unwrap();

    let creds = goose_io::credentials::StorageCredentials::default().with_location_policy(
        goose_io::LocationPolicy::confined(vec![hive_root.canonicalize().unwrap()]),
    );

    let target = hive_root.join("part-0.parquet");
    let err =
        goose_lakehouse::validate_dataset_ancestors(&target.to_string_lossy(), &creds).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{err}");

    // Single-file `.parq` discovery stays consistent with directory discovery.
    let single_parq = hive_root.join("sample.parq");
    std::fs::write(&single_parq, b"placeholder").unwrap();
    assert_eq!(
        goose_lakehouse::discover_parquet_files(&single_parq).unwrap(),
        vec![single_parq]
    );
}

#[test]
fn grant_only_local_ancestor_check_honors_local_grants() {
    let dir = tempfile::tempdir().unwrap();
    let granted = dir.path().join("granted");
    let hive_dir = granted.join("dt=2026-01-01");
    let outside = dir.path().join("outside").join("dt=2026-01-01");
    std::fs::create_dir_all(&hive_dir).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let grant =
        goose_io::policy::LocationGrant::parse(&format!("rw:{}", granted.display())).unwrap();
    let creds = goose_io::credentials::StorageCredentials::default().with_location_policy(
        goose_io::LocationPolicy::confined(Vec::new()).with_grants(vec![grant]),
    );

    let allowed_target = hive_dir.join("part-0.parquet");
    goose_lakehouse::validate_dataset_ancestors(&allowed_target.to_string_lossy(), &creds)
        .expect("grant-only local policy must permit ancestor validation inside grant");

    let denied_target = outside.join("part-0.parquet");
    let err = goose_lakehouse::validate_dataset_ancestors(&denied_target.to_string_lossy(), &creds)
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{err}");
}
