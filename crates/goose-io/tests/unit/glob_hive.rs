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

use std::path::Path;

use goose_io::glob_hive::*;
use goose_io::test_utils::glob_hive::*;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

#[test]
fn relative_files_and_glob_roots_are_portable() {
    for path in ["Cargo.toml", "src/*.rs", "src"] {
        let files = expand_locations_with_roots(
            &[path.to_owned()],
            &Default::default(),
            Some(|s: &str| s.ends_with(".rs")),
        )
        .unwrap();
        assert!(!files.is_empty());
        assert!(files.iter().all(|f| {
            Path::new(&f.uri).is_absolute()
                && f.scan_root
                    .as_deref()
                    .is_none_or(|root| Path::new(root).is_absolute())
        }));
    }
}

#[test]
fn relative_globs_follow_the_active_context() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    for name in ["first", "second"] {
        let sub = root.join(name);
        std::fs::create_dir_all(&sub).unwrap();
        let file = sub.join("sample.csv");
        std::fs::write(&file, name).unwrap();
        let context = goose_ir::GlobalContext::isolated().working_dir(sub).build();
        let _scope = context.fork_extensions().enter();
        let found = expand_locations_with_roots(
            &["*.csv".to_owned()],
            &Default::default(),
            None::<fn(&str) -> bool>,
        )
        .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(Path::new(&found[0].uri), file);
        assert_eq!(std::fs::read_to_string(&found[0].uri).unwrap(), name);
    }
    let _scope = goose_ir::GlobalContext::isolated().build().enter();
    assert!(absolute_local_path("sample.csv").is_err());
    assert_eq!(absolute_local_path(root.to_str().unwrap()).unwrap(), root);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn glob_matches_wildcards_and_doublestar() {
    assert!(glob_matches("*.parquet", "part-0.parquet"));
    assert!(!glob_matches("*.parquet", "a/part-0.parquet"));
    assert!(glob_matches("**/*.parquet", "part-0.parquet"));
    assert!(glob_matches("**/*.parquet", "dt=2026-11-24/part-0.parquet"));
    assert!(glob_matches(
        "dt=2026-11-?/*.parquet",
        "dt=2026-11-5/a.parquet"
    ));
    assert!(!glob_matches(
        "dt=2026-11-?/*.parquet",
        "dt=2026-11-25/a.parquet"
    ));
    assert!(glob_matches("a/**/c/*.jsonl", "a/b1/b2/c/events.jsonl"));
    assert!(glob_matches("a/**/c/*.jsonl", "a/c/events.jsonl"));
}

#[test]
fn split_glob_root_handles_cloud_and_local() {
    assert_eq!(
        split_glob_root("s3://bucket/logs/dt=2026-11-*/*.parquet"),
        ("s3://bucket/logs".into(), "dt=2026-11-*/*.parquet".into())
    );
    assert_eq!(
        split_glob_root("/tmp/lake/**/*.jsonl"),
        ("/tmp/lake".into(), "**/*.jsonl".into())
    );
    assert_eq!(
        split_glob_root("raw/*.jsonl"),
        ("raw".into(), "*.jsonl".into())
    );
    // Unix keeps backslashes literal in filenames.
    assert_eq!(
        split_local_glob_root_for(r"/tmp/a\b/*.csv", false),
        (r"/tmp/a\b".into(), "*.csv".into())
    );
    // Windows path handling across verbatim, UNC, drive, drive-relative, and multibyte inputs.
    assert!(!contains_glob_for(r"\\?\C:\Users\runner\table.goose", true));
    assert!(!contains_glob_for(
        r"\\?\UNC\server\share\table.goose",
        true
    ));
    assert!(contains_glob_for(r"\\?\C:\Users\runner\*.csv", true));
    assert_eq!(
        split_local_glob_root_for(r"C:\Users\runner\tmp/*/*.csv", true),
        (r"C:\Users\runner\tmp".into(), "*/*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"C:\*.csv", true),
        (r"C:\".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for("C:*.csv", true),
        ("C:".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for("C:", true),
        ("C:".into(), "".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"\\?\C:\Users\runner\*.csv", true),
        (r"\\?\C:\Users\runner".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"\\?\C:\*.csv", true),
        (r"\\?\C:\".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"\\?\éé\*.csv", true),
        (r"\\?\éé".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"\\server\share\logs\*.parquet", true),
        (r"\\server\share\logs".into(), "*.parquet".into())
    );
    assert_eq!(
        split_local_glob_root_for("//server/share/*.csv", true),
        ("//server/share".into(), "*.csv".into())
    );
    assert_eq!(
        split_local_glob_root_for(r"\\server\sh*\*.csv", true),
        (r"\\server".into(), "sh*/*.csv".into())
    );
    assert_eq!(
        extract_relative_dir_segments_for(
            r"C:\Users\runner\tmp\part=keep\rows.csv",
            Some(r"C:\Users\runner\tmp"),
            true
        ),
        vec!["part=keep"]
    );
    assert_eq!(
        extract_relative_dir_segments_for(r"C:part=keep\rows.csv", Some("C:"), true),
        vec!["part=keep"]
    );
    assert_eq!(
        extract_relative_dir_segments_for(
            r"\\?\C:\Users\runner\tmp\part=keep\rows.csv",
            Some(r"\\?\C:\Users\runner\tmp"),
            true
        ),
        vec!["part=keep"]
    );
}

#[test]
fn discover_hive_partitions_infers_types_decodes_and_skips_collisions() {
    let phys = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, true),
    ]);
    let files = vec![
        ExpandedFile {
            uri: "s3://b/root/dt=2026-11-24/city=San%20Jose/shard=1/region=us/a.parquet".into(),
            scan_root: Some("s3://b/root".into()),
        },
        ExpandedFile {
            uri: "s3://b/root/dt=2026-11-25/city=__HIVE_DEFAULT_PARTITION__/shard=2/region=eu/b.parquet".into(),
            scan_root: Some("s3://b/root".into()),
        },
    ];
    let spec = discover_hive_partitions(&files, &phys);
    assert_eq!(spec.fields.len(), 3); // region skipped (collision with physical schema)
    assert_eq!(spec.fields[0].name, "dt");
    assert_eq!(spec.fields[0].data_type, DataType::Date32);
    assert!(!spec.fields[0].nullable);

    assert_eq!(spec.fields[1].name, "city");
    assert_eq!(spec.fields[1].data_type, DataType::Utf8);
    assert!(spec.fields[1].nullable);
    assert_eq!(
        spec.per_file_values[0][1],
        ScalarValue::Utf8("San Jose".into())
    );
    assert!(spec.per_file_values[1][1].is_null());

    assert_eq!(spec.fields[2].name, "shard");
    assert_eq!(spec.fields[2].data_type, DataType::Int64);
    assert_eq!(spec.per_file_values[0][2], ScalarValue::Int64(1));
    assert_eq!(spec.per_file_values[1][2], ScalarValue::Int64(2));
}

#[test]
fn hive_components_decode_once_after_removing_remote_uri_escapes() {
    for (part, expected) in [
        ("a%2Fb%3Dc+", Some("a/b=c+")),
        ("%2520", Some("%20")),
        ("100%25", Some("100%")),
        ("broken%2", Some("broken%2")),
        ("%5F_HIVE_DEFAULT_PARTITION__", Some(HIVE_DEFAULT_PARTITION)),
        (HIVE_DEFAULT_PARTITION, None),
    ] {
        let local = format!("city%20name={part}/part.parquet");
        let files = [
            ExpandedFile {
                uri: format!("root/{local}"),
                scan_root: Some("root".into()),
            },
            ExpandedFile {
                uri: goose_io::opendal_store::child_uri("s3://b/root", &local),
                scan_root: Some("s3://b/root".into()),
            },
        ];
        let spec = discover_hive_partitions(&files, &Schema::new(vec![]));
        assert_eq!(spec.fields.len(), 1);
        assert_eq!(spec.fields[0].name, "city name");
        let value = expected.map_or(ScalarValue::Null(DataType::Utf8), |s| {
            ScalarValue::Utf8(s.into())
        });
        assert_eq!(
            spec.per_file_values,
            vec![vec![value.clone()], vec![value]],
            "{part}"
        );
    }
}

#[test]
fn hive_null_partition_pruning_handles_casts_and_empty_in_lists() {
    use goose_ir::BinaryOp;
    let phys = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let files = vec![
        ExpandedFile {
            uri: "s3://b/root/shard=1/a.parquet".into(),
            scan_root: Some("s3://b/root".into()),
        },
        ExpandedFile {
            uri: "s3://b/root/shard=__HIVE_DEFAULT_PARTITION__/b.parquet".into(),
            scan_root: Some("s3://b/root".into()),
        },
    ];
    let spec = discover_hive_partitions(&files, &phys);
    let mut all_fields = phys.fields.clone();
    all_fields.extend(spec.fields.clone());
    let full_schema = Schema::new(all_fields.into_vec());
    let shard_col = goose_ir::col("shard");

    // `CAST(shard AS DOUBLE) = 1.5` MUST prune the NULL partition file (file 1).
    let cast_eq = Expr::BinaryExpr {
        left: Box::new(Expr::Cast {
            expr: Box::new(shard_col.clone()),
            data_type: DataType::Float64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Float64(1.5))),
        data_type: DataType::Boolean,
    };
    assert!(spec.can_prune_file(1, &full_schema, 1, &[cast_eq]));

    // `shard NOT IN ()` is TRUE even for NULL -> MUST NOT prune file 1!
    let not_in_empty = Expr::InList {
        expr: Box::new(shard_col.clone()),
        list: vec![],
        negated: true,
    };
    assert!(!spec.can_prune_file(1, &full_schema, 1, &[not_in_empty]));

    // `shard IN ()` is FALSE even for NULL -> prunes file 1.
    let in_empty = Expr::InList {
        expr: Box::new(shard_col.clone()),
        list: vec![],
        negated: false,
    };
    assert!(spec.can_prune_file(1, &full_schema, 1, &[in_empty]));

    // `shard NOT IN (1, 2)` is UNKNOWN for NULL -> prunes file 1.
    let not_in_nonempty = Expr::InList {
        expr: Box::new(shard_col),
        list: vec![
            Expr::Literal(ScalarValue::Int64(1)),
            Expr::Literal(ScalarValue::Int64(2)),
        ],
        negated: true,
    };
    assert!(spec.can_prune_file(1, &full_schema, 1, &[not_in_nonempty]));
}

#[test]
fn parquet_extension_ssot_recognizes_pq_and_parq_across_local_and_remote_uris() {
    for path in [
        "sales.parquet",
        "sales.parq",
        "sales.pq",
        "sales.PQ",
        "./pq_dir/sales.pq",
        "s3://bucket/sales.pq",
        "s3://bucket/sales.pq?versionId=1#frag",
        "file:///tmp/sales.parq",
    ] {
        assert!(
            goose_io::glob_hive::is_parquet_extension(path),
            "expected parquet ext for {path}"
        );
        assert!(
            goose_io::glob_hive::is_supported_data_extension(path),
            "expected supported data ext for {path}"
        );
    }
    for non_parquet in [
        "pq",
        "parquet",
        "s3://bucket/pq",
        "s3://bucket/dir.pq/",
        "./dir.pq/",
        "s3://bucket/dir.v1/pq",
        "sales.csv",
    ] {
        assert!(
            !goose_io::glob_hive::is_parquet_extension(non_parquet),
            "expected non-parquet for {non_parquet}"
        );
    }
}
