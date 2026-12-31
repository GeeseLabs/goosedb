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

//! Pure unit and property tests for `goose_io::dataset_layout` (`sans-IO`).

use std::collections::BTreeMap;

use goose_io::dataset_layout::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::Schema;

#[test]
fn entry_classification_separates_hive_foreign_control_benign_locks_and_unknowns() {
    // Valid Hive partition directories, including underscore-prefixed columns.
    for dir in [
        "dt=2026-01-01",
        "_dt=2026-01-01",
        "_tenant=alpha",
        "__custom=1",
        "bucket=",
        "region=San%20Jose",
        "ts=2026-01-01T12%3A30%3A00",
        "city=__HIVE_DEFAULT_PARTITION__",
    ] {
        assert!(is_hive_partition_dir(dir), "{dir}");
        assert!(!should_skip_on_read(dir, true), "{dir}");
        assert_eq!(
            classify_entry(dir, true, false, Some("parquet")),
            DatasetEntryKind::HivePartitionDir,
            "{dir}"
        );
    }

    // Foreign table-format control directories: strictly fail-closed.
    for control in ["_delta_log", ".hoodie", "_spark_metadata", ".git"] {
        assert!(is_foreign_table_control_dir(control), "{control}");
        assert!(!is_hive_partition_dir(control), "{control}");
        assert!(should_skip_on_read(control, true), "{control}");
        assert_eq!(
            classify_entry(control, true, false, Some("parquet")),
            DatasetEntryKind::ForeignTableControlDir,
            "{control}"
        );
        assert!(
            classify_relative_entry(&format!("{control}/000000.json"), false, "parquet")
                .blocks_destructive_write(),
            "{control}"
        );
    }
    assert_eq!(
        classify_relative_entry("metadata/v1.metadata.json", false, "parquet"),
        DatasetEntryKind::ForeignTableControlDir
    );
    assert_eq!(
        classify_relative_entry("metadata", true, "parquet"),
        DatasetEntryKind::ForeignTableControlDir
    );

    // Benign foreign engine sidecars: ignored on read, sweepable on verified overwrite/purge.
    for (name, is_dir) in [
        ("_SUCCESS", false),
        ("_metadata", false),
        ("_common_metadata", false),
        ("_committed_123456", false),
        ("_started_123456", false),
        ("._SUCCESS.crc", false),
        (".part-00000.parquet.crc", false),
        ("part-00000.parquet._COPYING_", false),
        ("dt=2026-01-01_$folder$", false),
        ("dt=2026-01-01_$folder$", true),
        (".DS_Store", false),
        ("._part-00000.parquet", false),
        ("_temporary", true),
    ] {
        assert!(is_foreign_benign_sidecar(name, is_dir), "{name}");
        assert!(should_skip_on_read(name, is_dir), "{name}");
        assert!(!is_hive_partition_dir(name), "{name}");
        let kind = classify_entry(name, is_dir, false, Some("parquet"));
        assert_eq!(kind, DatasetEntryKind::ForeignBenignSidecar, "{name}");
        assert!(kind.is_sweepable_sidecar(), "{name}");
        assert!(!kind.blocks_destructive_write(), "{name}");
    }
    assert_eq!(
        classify_relative_entry("_temporary/0/task_0/part-00000.parquet", false, "parquet"),
        DatasetEntryKind::ForeignBenignSidecar
    );
    assert_eq!(
        classify_relative_entry("dt=2026-01-01/._SUCCESS.crc", false, "parquet"),
        DatasetEntryKind::ForeignBenignSidecar
    );

    // Goose lock sidecars: skipped on read, sweepable on cleanup.
    for lock in [".table.json.lock", ".events.lock", ".goose-lock-events"] {
        assert!(is_goose_lock_sidecar(lock, false), "{lock}");
        assert!(should_skip_on_read(lock, false), "{lock}");
        assert_eq!(
            classify_entry(lock, false, false, Some("parquet")),
            DatasetEntryKind::GooseLockSidecar,
            "{lock}"
        );
    }

    // ForeignUnknown entries: strictly fail-closed on destructive writes.
    for (rel, is_dir) in [
        ("notes.txt", false),
        ("orders.parquet", false),
        (".archive=1", true),
        ("__HIVE_DEFAULT_PARTITION__=1", true),
        ("dt=2026-01-01/.private.parquet", false),
        ("dt=2026-01-01/_private.parquet", false),
        ("dt=2026-01-01/notes.txt", false),
        ("unpartitioned_sub/part-0.parquet", false),
    ] {
        let kind = classify_relative_entry(rel, is_dir, "parquet");
        assert_eq!(kind, DatasetEntryKind::ForeignUnknown, "{rel}");
        assert!(kind.blocks_destructive_write(), "{rel}");
    }

    // Owned data files: Goose generated root parts, Spark 5-digit root parts, and any non-hidden
    // part inside a Hive partition directory.
    let run = goose_io::new_run_id();
    assert_eq!(
        classify_relative_entry(&format!("part-{run}-w0-d0-00000.parquet"), false, "parquet"),
        DatasetEntryKind::DataFile
    );
    assert_eq!(
        classify_relative_entry("part-00000-4b3a9b1e-c000.snappy.parquet", false, "parquet"),
        DatasetEntryKind::DataFile
    );
    assert_eq!(
        classify_relative_entry("_dt=2026-01-01/part-0.parquet", false, "parquet"),
        DatasetEntryKind::DataFile
    );
}

#[test]
fn hive_escape_and_parse_cover_special_chars_null_sentinel_and_remote_double_encoding() {
    // NULL sentinel round-trips to None, while literal sentinel string is escaped with %5F.
    assert_eq!(escape_hive_partition_value(None), HIVE_DEFAULT_PARTITION);
    assert_eq!(
        parse_hive_segment(&format!("p={HIVE_DEFAULT_PARTITION}"), false),
        Some(("p".into(), None))
    );
    let escaped_literal = escape_hive_partition_value(Some(HIVE_DEFAULT_PARTITION));
    assert_eq!(escaped_literal, "%5F_HIVE_DEFAULT_PARTITION__");
    assert_eq!(
        parse_hive_segment(&format!("p={escaped_literal}"), false),
        Some(("p".into(), Some(HIVE_DEFAULT_PARTITION.into())))
    );

    // Underscore-prefixed key and special characters: colon, slash, equals, percent, space,
    // control chars, and UTF-8.
    let cases = [
        ("_dt", "2026-01-01 12:34:56"),
        ("_tenant", "org/sub=val%100"),
        ("city", "北京/上海 2026"),
        ("ctrl", "a\tb\nc\x00d\x1Fe\x7Ff"),
        ("plus", "a+b=c"),
    ];
    for (key, val) in cases {
        let seg = format!(
            "{}={}",
            escape_hive_path_name(key),
            escape_hive_partition_value(Some(val))
        );
        assert!(is_hive_partition_dir(&seg), "{seg}");
        assert_eq!(
            parse_hive_segment(&seg, false),
            Some((key.to_owned(), Some(val.to_owned()))),
            "{key}={val}"
        );
        // Remote URI encoding layer (% -> %25) must decode once to the exact same value.
        let remote_seg = seg.replace('%', "%25");
        assert_eq!(
            parse_hive_segment(&remote_seg, true),
            Some((key.to_owned(), Some(val.to_owned()))),
            "remote {key}={val}"
        );
    }

    // Invalid keys are rejected; empty value `k=` is distinct from NULL, `%FF` stays verbatim,
    // and embedded `=` splits on the first `=`.
    assert_eq!(parse_hive_segment(".hidden=1", false), None);
    assert_eq!(
        parse_hive_segment(&format!("{HIVE_DEFAULT_PARTITION}=1"), false),
        None
    );
    assert_eq!(parse_hive_segment("dt=2026_$folder$", false), None);
    assert_eq!(
        parse_hive_segment("k=", false),
        Some(("k".into(), Some(String::new())))
    );
    assert_eq!(
        parse_hive_segment("k=a=b", false),
        Some(("k".into(), Some("a=b".into())))
    );
    assert_eq!(
        parse_hive_segment("k=%FF", false),
        Some(("k".into(), Some("%FF".into())))
    );
    assert_eq!(
        parse_hive_segment("k=x%20y%oops", false),
        Some(("k".into(), Some("x y%oops".into())))
    );
    assert!(is_benign_folder_marker("p=A_$folder$", false, 0));
    assert!(!is_benign_folder_marker("p=A_$folder$", false, 5));
    assert!(!is_benign_folder_marker("p=A_$folder$", true, 0));
    assert!(!is_foreign_benign_sidecar("_committed_non_numeric", false));
    assert!(is_foreign_benign_sidecar("_committed_12345", false));
    assert!(matches_dataset_extension("parq", "parquet"));
}

#[test]
fn partition_layout_encoding_cas_properties_and_append_schema_contract() {
    let s_with_p = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, true),
    ]);
    let s_without_p = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let keys = vec!["p".to_owned()];

    assert_eq!(
        detect_partition_encoding(&[&s_with_p, &s_with_p], &keys),
        Some(PartitionColumnEncoding::InFileAndPath)
    );
    assert_eq!(
        detect_partition_encoding(&[&s_without_p, &s_without_p], &keys),
        Some(PartitionColumnEncoding::PathOnlyHive)
    );
    assert_eq!(
        detect_partition_encoding(&[&s_without_p, &s_with_p], &keys),
        Some(PartitionColumnEncoding::Mixed)
    );

    // CAS property serialization and merge order.
    let encoded = encode_cas_partition_columns(&["dt".into(), "region".into()]).unwrap();
    let mut props = BTreeMap::new();
    props.insert(CAS_PARTITION_COLUMNS_PROPERTY.to_owned(), encoded);
    let decoded = decode_cas_partition_columns(&props);
    assert_eq!(decoded, vec!["dt", "region"]);

    let merged = PartitionLayoutSpec::merge(
        &decoded,
        &["REGION".into(), "_tenant".into()],
        Some(PartitionColumnEncoding::InFileAndPath),
    );
    assert_eq!(merged.columns, vec!["dt", "region", "_tenant"]);

    // PathOnlyHive append: validates non-partition physical schema and strips partition col in
    // file.
    let path_only = PartitionLayoutSpec {
        columns: vec!["p".into()],
        encoding: Some(PartitionColumnEncoding::PathOnlyHive),
    };
    let decision = validate_append_schema(
        &s_with_p,
        &s_without_p,
        &path_only,
        &s_with_p,
        &[],
        "Parquet",
    )
    .unwrap();
    assert_eq!(decision.effective_partition_by, vec!["p"]);
    assert!(decision.strip_partition_columns_in_file);

    // Schema mismatch must surface ErrorCode::TypeMismatch (never DataCorruption).
    let wrong_schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("p", DataType::Utf8, true),
    ]);
    let err = validate_append_schema(
        &s_with_p,
        &s_without_p,
        &path_only,
        &wrong_schema,
        &["p".into()],
        "Parquet",
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");

    // Missing partition column fails with TypeMismatch.
    let err = validate_append_schema(
        &s_with_p,
        &s_without_p,
        &path_only,
        &s_without_p,
        &[],
        "Parquet",
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::TypeMismatch, "{err}");

    // Partition column type mismatch must fail with TypeMismatch for both PathOnlyHive and Mixed.
    let int_part_logical = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Int64, true),
    ]);
    let str_part_incoming = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, true),
    ]);
    for encoding in [
        PartitionColumnEncoding::PathOnlyHive,
        PartitionColumnEncoding::Mixed,
    ] {
        let layout = PartitionLayoutSpec {
            columns: vec!["p".into()],
            encoding: Some(encoding),
        };
        let err = validate_append_schema(
            &int_part_logical,
            &s_without_p,
            &layout,
            &str_part_incoming,
            &[],
            "Parquet",
        )
        .unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch, "{encoding:?}: {err}");
    }

    // Ancestor dataset check truth table.
    assert!(!ancestor_has_existing_dataset(false, false, false));
    assert!(ancestor_has_existing_dataset(true, false, false));
    assert!(ancestor_has_existing_dataset(false, true, false));
    assert!(ancestor_has_existing_dataset(false, false, true));
}

#[test]
fn hive_path_escape_roundtrip_property_over_seeded_corpus() {
    const KEY_ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_";
    const VAL_CHARS: &[char] = &[
        'a', 'Z', '0', '-', '_', '.', ':', '/', '=', '%', ' ', '+', '\t', '\n', '\0', '\x1F',
        '\x7F', '?', '#', '*', '\\', '"', '北', '京', '🦆',
    ];
    let mut state: u64 = 0x5EED_1205_1206_CAFE;
    let mut next_u64 = || -> u64 {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };

    for _ in 0..512 {
        let key_len = (next_u64() as usize % 12) + 1;
        let mut key = String::with_capacity(key_len);
        for i in 0..key_len {
            let idx = next_u64() as usize % KEY_ALPHABET.len();
            let ch = KEY_ALPHABET[idx] as char;
            if i == 0 && ch.is_ascii_digit() {
                key.push('_');
            } else {
                key.push(ch);
            }
        }
        if key == HIVE_DEFAULT_PARTITION {
            key.push('x');
        }
        let val_len = (next_u64() as usize % 24) + 1;
        let mut val = String::with_capacity(val_len);
        for _ in 0..val_len {
            let idx = next_u64() as usize % VAL_CHARS.len();
            val.push(VAL_CHARS[idx]);
        }

        let encoded_key = escape_hive_path_name(&key);
        let encoded_val = escape_hive_partition_value(Some(&val));
        let seg = format!("{encoded_key}={encoded_val}");
        assert!(is_hive_partition_dir(&seg), "seg={seg}");
        assert!(!should_skip_on_read(&seg, true), "seg={seg}");
        assert_eq!(
            parse_hive_segment(&seg, false),
            Some((key.clone(), Some(val.clone()))),
            "local seg={seg}"
        );
        let remote_seg = seg.replace('%', "%25");
        assert_eq!(
            parse_hive_segment(&remote_seg, true),
            Some((key, Some(val))),
            "remote seg={remote_seg}"
        );
    }
}

#[test]
fn canonical_extensions_sink_inference_and_reserved_cas_properties_agree() {
    use goose_io::dataset_layout::DATA_FILE_EXTENSIONS;
    use goose_io::dataset_layout::DIRECTORY_CATALOG_EXTENSIONS;
    use goose_io::dataset_layout::is_directory_catalog_extension;
    use goose_io::dataset_layout::is_reserved_generic_table_property;
    use goose_ir::SinkFormat;
    use goose_ir::SinkSpec;
    use goose_ir::SinkWriteMode;
    use goose_lakehouse::IoStorageProvider;
    use goose_lakehouse::iceberg::s3_cas_catalog::CAS_MANAGED_LOCATION_PROPERTY;
    use goose_vector::SinkRuntime;

    for ext in [
        "parquet", "parq", "pq", "csv", "tsv", "jsonl", "ndjson", "goose",
    ] {
        assert!(DATA_FILE_EXTENSIONS.contains(&ext), "{ext}");
        assert!(DIRECTORY_CATALOG_EXTENSIONS.contains(&ext), "{ext}");
        assert!(is_directory_catalog_extension(ext), "{ext}");
        assert!(
            is_directory_catalog_extension(&ext.to_ascii_uppercase()),
            "{ext}"
        );
    }
    assert!(DATA_FILE_EXTENSIONS.contains(&"avro"));
    assert!(DATA_FILE_EXTENSIONS.contains(&"json"));
    assert!(!is_directory_catalog_extension("json"));

    for path in [
        "out.parquet",
        "out.parq",
        "out.PARQ",
        "out.pq",
        "s3://b/k.parq?v=1",
    ] {
        assert_eq!(
            SinkFormat::infer_from_path(path),
            Some(SinkFormat::Parquet),
            "{path}"
        );
    }

    let provider = IoStorageProvider::with_credentials(Default::default());
    for path in ["out.parquet", "out.parq", "out.pq"] {
        let spec = SinkSpec::new(path, SinkFormat::Parquet, SinkWriteMode::Overwrite);
        assert!(spec.is_single_file_target(), "{path}");
        assert!(provider.is_single_file_target(&spec), "{path}");
    }
    let gz_csv = SinkSpec::new("out.csv.gz", SinkFormat::Csv, SinkWriteMode::Overwrite);
    assert!(gz_csv.is_single_file_target());
    assert!(provider.is_single_file_target(&gz_csv));
    let dir_spec = SinkSpec::new("out_dir", SinkFormat::Parquet, SinkWriteMode::Overwrite);
    assert!(!provider.is_single_file_target(&dir_spec));

    assert!(is_reserved_generic_table_property(
        CAS_PARTITION_COLUMNS_PROPERTY
    ));
    assert!(is_reserved_generic_table_property(
        CAS_MANAGED_LOCATION_PROPERTY
    ));
    assert!(!is_reserved_generic_table_property("goose.managed_by"));
    assert!(!is_reserved_generic_table_property("team"));
}
