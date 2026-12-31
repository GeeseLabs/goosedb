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

use goose_exec::ExecutionConfig;
use goose_io::OpenDalObjectStore;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::*;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::plan::IcebergTemporalType;
use goose_lakehouse::IcebergTableMetadata;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::iceberg::manifest::read_manifest_file_from_store;
use goose_lakehouse::iceberg::manifest::read_manifest_list_from_store;
use goose_lakehouse::iceberg::manifest::write_manifest_file_to_bytes;
use goose_lakehouse::iceberg::manifest::write_manifest_list_to_bytes;
use goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store;
use goose_lakehouse::iceberg::metadata::resolve_iceberg_location;
use goose_lakehouse::workspace::TrustPosture;
use goose_session::SessionContext;
use goose_session::SqlOutput;

fn rows(ctx: &mut SessionContext, query: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(query).unwrap() else {
        panic!("expected rows from {query}");
    };
    batches
        .iter()
        .flat_map(|batch| (0..batch.num_rows).map(|i| batch.get_row(i)))
        .collect()
}

/// Exercise the same SQL and inspect the actual Avro partition tuples on both stores.
pub(super) fn check_transforms(root: &str, credentials: StorageCredentials) {
    let location = format!("{root}/events");
    let session = || {
        SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1))
            .with_storage_credentials(credentials.clone())
    };
    let mut ctx = session();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE events (seq INT, i INT, n BIGINT, d DATE, ts TIMESTAMP, t TIME,
            amount DECIMAL(9,2), label VARCHAR, data BINARY)
         USING ICEBERG LOCATION '{location}' WITH (format_version = 2)
         PARTITION BY (month(d), month(ts), day(d), day(ts),
            bucket(31, i), bucket(31, n), bucket(31, d), bucket(31, ts), bucket(31, t),
            bucket(31, amount), bucket(31, label), bucket(31, data),
            truncate(10, i), truncate(10, n), truncate(50, amount),
            truncate(2, label), truncate(2, data))"
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO events VALUES
         (1, 34, 34, DATE '2017-11-16', TIMESTAMP '2017-11-16 22:31:08', 81068000000, 14.20, 'iceberg', X'00010203'),
         (2, -1, -11, DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999', 0, -10.65, '雪💧abc', X'ff0031'),
         (4, 34, 34, DATE '2017-11-16', TIMESTAMP '2017-11-16 22:31:08', 81068000000, 14.20, 'iceberg', X'00010203')"
    ).unwrap();

    // Reopen to ensure that appends take their transforms and source IDs from metadata.
    let mut ctx = session();
    ctx.register_iceberg_location("events", &location, None, credentials.clone())
        .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO events VALUES (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
    )
    .unwrap();
    let all = rows(&mut ctx, "SELECT * FROM events ORDER BY seq");
    assert_eq!(all.len(), 4);
    assert_eq!(all[3][0], Int32(4));
    assert_eq!(all[3][1..], all[0][1..]);
    assert_eq!(
        all[0],
        [
            Int32(1),
            Int32(34),
            Int64(34),
            Date32(17486),
            TimestampMicros(1_510_871_468_000_000),
            Int64(81_068_000_000),
            Decimal128(1420, 9, 2),
            Utf8("iceberg".into()),
            Binary(vec![0, 1, 2, 3])
        ]
    );
    assert_eq!(
        all[1],
        [
            Int32(2),
            Int32(-1),
            Int64(-11),
            Date32(-1),
            TimestampMicros(-1),
            Int64(0),
            Decimal128(-1065, 9, 2),
            Utf8("雪💧abc".into()),
            Binary(vec![255, 0, 49])
        ]
    );
    assert_eq!(all[2][0], Int32(3));
    assert!(all[2][1..].iter().all(ScalarValue::is_null));
    for (predicate, ids) in [
        (
            "d = DATE '2017-11-16' AND i = 34 AND label = 'iceberg'",
            &[1, 4][..],
        ),
        (
            "ts < TIMESTAMP '1970-01-01 00:00:00' AND n = -11 AND amount = -10.65",
            &[2],
        ),
        ("label = '雪💧abc' AND data = X'ff0031'", &[2]),
        ("ts IS NULL AND i IS NULL AND label IS NULL", &[3]),
    ] {
        assert_eq!(
            rows(
                &mut ctx,
                &format!("SELECT seq FROM events WHERE {predicate} ORDER BY seq")
            ),
            ids.iter().map(|&id| vec![Int32(id)]).collect::<Vec<_>>(),
            "{predicate}"
        );
    }
    let metadata = load_metadata(&location, &credentials);
    assert_eq!(metadata.format_version, 2);
    assert_eq!(metadata.partition_specs.len(), 1);
    let spec = metadata.active_partition_spec().unwrap().unwrap();
    let expected = [
        (4, "month", Int32(574), Int32(-1)),
        (5, "month", Int32(574), Int32(-1)),
        (4, "day", Date32(17486), Date32(-1)),
        (5, "day", Date32(17486), Date32(-1)),
        (2, "bucket[31]", Int32(1), Int32(13)),
        (3, "bucket[31]", Int32(1), Int32(0)),
        (4, "bucket[31]", Int32(5), Int32(13)),
        (5, "bucket[31]", Int32(5), Int32(13)),
        (6, "bucket[31]", Int32(25), Int32(20)),
        (7, "bucket[31]", Int32(7), Int32(27)),
        (8, "bucket[31]", Int32(29), Int32(12)),
        (9, "bucket[31]", Int32(0), Int32(3)),
        (2, "truncate[10]", Int32(30), Int32(-10)),
        (3, "truncate[10]", Int64(30), Int64(-20)),
        (
            7,
            "truncate[50]",
            Decimal128(1400, 9, 2),
            Decimal128(-1100, 9, 2),
        ),
        (8, "truncate[2]", Utf8("ic".into()), Utf8("雪💧".into())),
        (9, "truncate[2]", Binary(vec![0, 1]), Binary(vec![255, 0])),
    ];
    assert_eq!(
        metadata.current_schema().unwrap().fields[5]
            .ty
            .as_primitive(),
        Some("time")
    );
    assert_eq!(spec.fields.len(), expected.len());
    for (field, (id, transform, ..)) in spec.fields.iter().zip(&expected) {
        assert_eq!(
            (field.source_id, field.transform.as_str()),
            (Some(*id), *transform)
        );
    }

    let store = goose_io::open_store_for_location(&location, credentials.clone()).unwrap();
    let resolve =
        |key: &str| resolve_iceberg_location(Path::new(&location), Some(&metadata.location), key);
    let snapshot = metadata.resolve_snapshot(None).unwrap().unwrap();
    let manifests =
        read_manifest_list_from_store(&store, &resolve(&snapshot.manifest_list)).unwrap();
    let mut found = Vec::new();
    for manifest in manifests {
        let files =
            read_manifest_file_from_store(&store, &resolve(&manifest.manifest_path)).unwrap();
        for entry in files {
            let tuple = entry.data_file.partition;
            assert_eq!(tuple.len(), expected.len());
            let group = match tuple["d_month"] {
                Some(Int32(574)) => 1,
                Some(Int32(-1)) => 2,
                None => 3,
                _ => panic!("unexpected month partition"),
            };
            found.push((group, entry.data_file.record_count));
            for (field, (_, _, first, second)) in spec.fields.iter().zip(&expected) {
                let value = match group {
                    1 => Some(first),
                    2 => Some(second),
                    _ => None,
                };
                assert_eq!(
                    tuple[&field.name].as_ref(),
                    value,
                    "group {group}, {field:?}"
                );
            }
        }
    }
    found.sort_unstable();
    assert_eq!(found, [(1, 2), (2, 1), (3, 1)]);
    let source =
        IcebergTableSource::open_location("events", &location, None, credentials.clone()).unwrap();
    let filter = col("label").eq(lit(Utf8("iceberg".into())));
    let (morsels, stats) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filter], 100))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    assert!(stats.pruned_files > 0);

    ctx.execute_etl_sql(&format!(
        "CREATE TABLE copy_events USING ICEBERG LOCATION '{root}/copy_events'
         PARTITION BY (day(ts), bucket(16, i), truncate(2, label))
         AS SELECT ts, i, label FROM events"
    ))
    .unwrap();
    ctx.execute_etl_sql("INSERT INTO copy_events SELECT ts, i, label FROM events WHERE i = 34")
        .unwrap();
    assert_eq!(
        rows(
            &mut ctx,
            "SELECT i FROM copy_events WHERE label = 'iceberg'"
        ),
        vec![vec![Int32(34)]; 4]
    );
    check_pruning(&mut ctx, root, &credentials);
    check_hive_values(&mut ctx, root, &credentials);
    check_temporal_files(root, &credentials);
    if !goose_io::is_remote_uri(root) {
        check_read_only_specs(root);
        check_supported_spec_conflict(root);
    }
}

fn load_metadata(location: &str, credentials: &StorageCredentials) -> IcebergTableMetadata {
    if goose_io::is_remote_uri(location) {
        let store = OpenDalObjectStore::from_uri(location, credentials.clone()).unwrap();
        find_latest_metadata_location_in_store(&store, location)
            .unwrap()
            .unwrap()
            .2
    } else {
        IcebergTableMetadata::load_from_table_dir(Path::new(location)).unwrap()
    }
}

fn write_fixture(path: &str, data: Vec<u8>, credentials: &StorageCredentials) {
    if goose_io::is_remote_uri(path) {
        let store = OpenDalObjectStore::from_uri(path, credentials.clone()).unwrap();
        let path = path.to_owned();
        goose_io::run_io(async move { store.write_all(&path, data).await }).unwrap();
    } else {
        std::fs::write(path, data).unwrap();
    }
}

fn check_pruning(ctx: &mut SessionContext, root: &str, credentials: &StorageCredentials) {
    let location = format!("{root}/pruning");
    ctx.execute_etl_sql(&format!(
        r#"CREATE TABLE pruning ("event date" DATE, ts TIMESTAMP, id INT, label VARCHAR)
           USING ICEBERG LOCATION '{location}' WITH (format_version = 2)
           PARTITION BY (month("event date"), day(ts), bucket(31, id), truncate(2, label))"#
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO pruning VALUES
         (DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00', 34, 'ab-one'),
         (DATE '1970-01-17', TIMESTAMP '1970-01-01 12:00:00', 34, 'ab-two'),
         (DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59', -1, 'xy-three')",
    )
    .unwrap();

    // Publish a separate fixture with no file bounds or manifest summaries. Each
    // single-column filter can discard a file only through its partition tuple.
    let mut metadata = load_metadata(&location, credentials);
    let spec = metadata.active_partition_spec().unwrap().unwrap();
    assert_eq!(spec.fields[0].name, "event date_month");
    let store = goose_io::open_store_for_location(&location, credentials.clone()).unwrap();
    let resolve =
        |key: &str| resolve_iceberg_location(Path::new(&location), Some(&metadata.location), key);
    let snapshot = metadata.resolve_snapshot(None).unwrap().unwrap();
    let mut manifests =
        read_manifest_list_from_store(&store, &resolve(&snapshot.manifest_list)).unwrap();
    assert_eq!(manifests.len(), 1);
    let manifest = &mut manifests[0];
    let mut entries =
        read_manifest_file_from_store(&store, &resolve(&manifest.manifest_path)).unwrap();
    assert_eq!(entries.len(), 2);
    for entry in &mut entries {
        let file = &mut entry.data_file;
        assert!(file.partition.contains_key("event date_month"));
        file.lower_bounds.clear();
        file.upper_bounds.clear();
        file.null_value_counts.clear();
        file.nan_value_counts.clear();
        file.value_counts.clear();
    }
    let data =
        write_manifest_file_to_bytes(metadata.current_schema().unwrap(), Some(spec), &entries, 2)
            .unwrap();
    manifest.manifest_path = format!("{location}/metadata/no-stats.avro");
    manifest.manifest_length = data.len() as i64;
    manifest.partitions = None;
    write_fixture(&manifest.manifest_path, data, credentials);
    let list = write_manifest_list_to_bytes(
        &manifests,
        2,
        snapshot.snapshot_id,
        snapshot.parent_snapshot_id,
        snapshot.sequence_number.try_into().unwrap(),
    )
    .unwrap();
    let list_path = format!("{location}/metadata/no-stats-list.avro");
    write_fixture(&list_path, list, credentials);
    metadata.snapshots.last_mut().unwrap().manifest_list = list_path;
    let pinned = format!("{location}/metadata/no-stats.json");
    write_fixture(&pinned, serde_json::to_vec(&metadata).unwrap(), credentials);

    let src =
        IcebergTableSource::open_location("pruning", &pinned, None, credentials.clone()).unwrap();
    assert!(
        src.try_data_files()
            .unwrap()
            .iter()
            .all(|f| f.lower_bounds.is_empty() && f.upper_bounds.is_empty())
    );
    for (name, value) in [
        ("event date", Date32(0)),
        ("ts", TimestampMicros(0)),
        ("id", Int32(34)),
        ("label", Utf8("ab-one".into())),
    ] {
        let filter = col(name).eq(lit(value));
        let (parts, stats) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[filter], 1024))
            .unwrap();
        assert_eq!((stats.total_files, stats.pruned_files), (2, 1), "{name}");
        assert_eq!(parts.len(), 1, "{name}");
        let matching = src.read_morsel(&parts[0], 1024).unwrap();
        assert!(
            matching.iter().any(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows).any(|i| batch.get_row(i)[3] == Utf8("ab-one".into()))
            }),
            "{name}"
        );
    }
}

fn check_hive_values(ctx: &mut SessionContext, root: &str, credentials: &StorageCredentials) {
    let location = format!("{root}/hive_values");
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE hive_values (id INT, label VARCHAR) USING ICEBERG LOCATION '{location}'
         PARTITION BY (identity(label))"
    ))
    .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO hive_values VALUES (1, 'a/b'), (2, 'a%b'), (3, 'a=b'),
         (4, '__HIVE_DEFAULT_PARTITION__'), (5, NULL)",
    )
    .unwrap();
    let src =
        IcebergTableSource::open_location("hive_values", &location, None, credentials.clone())
            .unwrap();
    let files = src.try_data_files().unwrap();
    assert_eq!(files.len(), 5);
    let actual = rows(ctx, "SELECT label FROM hive_values ORDER BY id");
    for (index, (text, encoded)) in [
        (Some("a/b"), "a%252Fb"),
        (Some("a%b"), "a%2525b"),
        (Some("a=b"), "a%253Db"),
        (
            Some("__HIVE_DEFAULT_PARTITION__"),
            "%255F_HIVE_DEFAULT_PARTITION__",
        ),
        (None, "__HIVE_DEFAULT_PARTITION__"),
    ]
    .into_iter()
    .enumerate()
    {
        // The URI escapes the percent sign in each encoded directory component.
        let component = format!("/label={encoded}/");
        let file = files
            .iter()
            .find(|file| file.file_path.contains(&component))
            .unwrap();
        let expected = text.map(|s| Utf8(s.into()));
        assert_eq!(file.partition["label"], expected);
        assert_eq!(
            actual[index][0],
            expected.unwrap_or(Null(goose_ir::DataType::Utf8))
        );
    }
}

#[test]
fn explicit_ctas_enforces_not_null_partition_before_publishing() {
    let root = tempfile::tempdir().unwrap();
    let table = root.path().join("clocks");
    let mut ctx = SessionContext::new();
    let error = ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE clocks (clock TIME) USING ICEBERG LOCATION '{}'
             PARTITION BY (clock TIME NOT NULL) AS SELECT CAST(NULL AS BIGINT) AS clock",
            table.display()
        ))
        .unwrap_err();
    assert!(error.to_string().contains("non-nullable"), "{error}");
    assert!(!table.join("metadata").exists());
}

#[test]
fn schema_only_create_keeps_not_null_from_either_declaration() {
    for (column, partition) in [
        ("clock TIME", "clock TIME NOT NULL"),
        ("clock TIME NOT NULL", "clock TIME"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let table = root.path().join("clocks");
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE clocks ({column}) USING ICEBERG LOCATION '{}'
             PARTITION BY ({partition})",
            table.display()
        ))
        .unwrap();
        let metadata = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
        let schema = metadata.current_schema().unwrap();
        assert_eq!(schema.fields.len(), 1);
        let field = &schema.fields[0];
        assert_eq!(field.name, "clock");
        assert_eq!(field.ty.as_primitive(), Some("time"));
        assert!(field.required, "{column}, {partition}");
    }
}

#[test]
fn inferred_ctas_enforces_not_null_partition_before_publishing() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    ctx.apply_workspace_text(
        &format!(
            "[defaults]\ncatalog='lake'\n[catalogs.lake]\ntype='directory'\nuri={}\nread_only=false",
            serde_json::to_string(root.path()).unwrap()
        ),
        TrustPosture::TrustedHost,
    )
    .unwrap();
    let error = ctx
        .execute_etl_sql(
            "CREATE TABLE clocks USING ICEBERG PARTITION BY (clock TIME NOT NULL)
             AS SELECT CAST(NULL AS BIGINT) AS clock",
        )
        .unwrap_err();
    assert!(error.to_string().contains("non-nullable"), "{error}");
    let table = root.path().join("clocks");
    assert!(!table.join("metadata").exists());

    // A nullable expression can still produce a valid row for a required field.
    ctx.execute_etl_sql(
        "CREATE TABLE clocks USING ICEBERG PARTITION BY (clock TIME NOT NULL)
         AS SELECT NULLIF(CAST(1 AS BIGINT), CAST(2 AS BIGINT)) AS clock",
    )
    .unwrap();
    let metadata = IcebergTableMetadata::load_from_table_dir(&table).unwrap();
    let field = &metadata.current_schema().unwrap().fields[0];
    assert!(field.required);
    assert_eq!(field.ty.as_primitive(), Some("time"));
    assert_eq!(rows(&mut ctx, "SELECT clock FROM clocks"), [vec![Int64(1)]]);
}

#[test]
fn inferred_ctas_enforces_partition_time_and_rejects_negative_values() {
    let root = tempfile::tempdir().unwrap();
    let mut ctx = SessionContext::new();
    let create = |name: &str, value: i64| {
        let path = root.path().join(name);
        format!(
            "CREATE TABLE {name} USING ICEBERG LOCATION '{}' PARTITION BY (clock TIME)
             AS SELECT CAST({value} AS BIGINT) AS clock",
            path.display()
        )
    };
    let error = ctx
        .execute_etl_sql(&create("invalid_clock", -1))
        .unwrap_err();
    assert!(error.to_string().contains("within one day"), "{error}");
    assert!(!root.path().join("invalid_clock/metadata").exists());

    ctx.execute_etl_sql(&create("valid_clock", 0)).unwrap();
    let table =
        IcebergTableMetadata::load_from_table_dir(&root.path().join("valid_clock")).unwrap();
    assert_eq!(
        table.current_schema().unwrap().fields[0].ty.as_primitive(),
        Some("time")
    );
    assert_eq!(
        rows(&mut ctx, "SELECT clock FROM valid_clock"),
        [vec![Int64(0)]]
    );
}

fn check_temporal_files(root: &str, credentials: &StorageCredentials) {
    let location = format!("{root}/clocks");
    let session = || {
        SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1))
            .with_storage_credentials(credentials.clone())
    };
    let mut ctx = session();
    ctx.execute_etl_sql(&format!(
        "CREATE TABLE clocks (t TIME, instant TIMESTAMPTZ, local_ts TIMESTAMP)
         USING ICEBERG LOCATION '{location}' WITH (data_format = 'parquet')
         AS SELECT 45296000000 AS t, TIMESTAMP '1970-01-01 00:00:01' AS instant,
                   TIMESTAMP '1970-01-01 00:00:01' AS local_ts"
    ))
    .unwrap();
    let inspect = |count| {
        let src = IcebergTableSource::open_location("clocks", &location, None, credentials.clone())
            .unwrap();
        let files = src.try_data_files().unwrap();
        assert_eq!(files.len(), count);
        for file in files {
            let columns = src.parquet_column_temporal_types(&file.file_path).unwrap();
            assert_eq!(
                &columns[..3],
                [
                    (1, Some(IcebergTemporalType::Time)),
                    (2, Some(IcebergTemporalType::Timestamptz)),
                    (3, Some(IcebergTemporalType::Timestamp)),
                ],
                "{}",
                file.file_path
            );
        }
        src.current_snapshot_id().unwrap()
    };
    inspect(1);
    let mut ctx = session();
    ctx.register_iceberg_location("clocks", &location, None, credentials.clone())
        .unwrap();
    ctx.execute_etl_sql(
        "INSERT INTO clocks VALUES (1, TIMESTAMP '1969-12-31 23:59:59', TIMESTAMP '1969-12-31 23:59:59')"
    ).unwrap();
    let appended = inspect(2);
    ctx.execute_etl_sql("OPTIMIZE TABLE clocks WITH (DATA, FORCE)")
        .unwrap();
    assert_ne!(inspect(1), appended);
    assert_eq!(
        rows(
            &mut ctx,
            "SELECT t, instant, local_ts FROM clocks ORDER BY t"
        ),
        [
            vec![
                Int64(1),
                TimestampMicros(-1_000_000),
                TimestampMicros(-1_000_000)
            ],
            vec![
                Int64(45_296_000_000),
                TimestampMicros(1_000_000),
                TimestampMicros(1_000_000)
            ],
        ]
    );

    ctx.execute_etl_sql(&format!(
        "CREATE OR REPLACE TABLE clocks (t TIME, instant TIMESTAMP, local_ts TIMESTAMP)
         USING ICEBERG LOCATION '{location}' WITH (data_format = 'parquet')
         AS SELECT 1 AS t, TIMESTAMP '1970-01-01 00:00:02' AS instant,
                   TIMESTAMP '1970-01-01 00:00:03' AS local_ts"
    ))
    .unwrap();
    let metadata = load_metadata(&location, credentials);
    let instant = &metadata.current_schema().unwrap().fields[1];
    assert_eq!(instant.ty.as_primitive(), Some("timestamp"));
    let src =
        IcebergTableSource::open_location("clocks", &location, None, credentials.clone()).unwrap();
    let files = src.try_data_files().unwrap();
    assert_eq!(files.len(), 1);
    let columns = src
        .parquet_column_temporal_types(&files[0].file_path)
        .unwrap();
    assert_eq!(
        columns[1],
        (instant.id, Some(IcebergTemporalType::Timestamp))
    );
}

fn check_supported_spec_conflict(root: &str) {
    let location = format!("{root}/changed_buckets");
    let mut stale = SessionContext::new();
    stale
        .execute_etl_sql(&format!(
            "CREATE TABLE changed_buckets (id INT) USING ICEBERG LOCATION '{location}'
         PARTITION BY (bucket(4, id)) AS SELECT 7 AS id"
        ))
        .unwrap();
    let mut current = SessionContext::new();
    current
        .execute_etl_sql(&format!(
            "CREATE OR REPLACE TABLE changed_buckets (id INT) USING ICEBERG LOCATION '{location}'
         PARTITION BY (bucket(8, id)) AS SELECT 8 AS id"
        ))
        .unwrap();
    let metadata = load_metadata(&location, &StorageCredentials::default());
    assert_eq!(metadata.default_spec_id, 1);
    assert_eq!(
        metadata.active_partition_spec().unwrap().unwrap().fields[0].transform,
        "bucket[8]"
    );
    for mode in ["INTO", "OVERWRITE"] {
        let sql = format!("INSERT {mode} changed_buckets SELECT 9 AS id");
        let error = stale.execute_etl_sql(&sql).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("partition spec changed from 0 to 1"),
            "{sql}: {error}"
        );
    }
    let after = load_metadata(&location, &StorageCredentials::default());
    assert_eq!(after.current_snapshot_id, metadata.current_snapshot_id);
    assert_eq!(after.default_spec_id, 1);
}

fn check_read_only_specs(root: &str) {
    for (name, transform, original_layout) in [
        ("void_spec", "void", ""),
        ("unknown_spec", "unknown[3]", "PARTITION BY (bucket(4, id))"),
    ] {
        let location = format!("{root}/{name}");
        let mut ctx = SessionContext::new();
        ctx.execute_etl_sql(&format!(
            "CREATE TABLE {name} (id INT) USING ICEBERG LOCATION '{location}' {original_layout}
             AS SELECT 7 AS id"
        ))
        .unwrap();
        let mut metadata = load_metadata(&location, &StorageCredentials::default());
        let snapshot = metadata.current_snapshot_id;
        // Keep the data under the original spec and activate an unsupported spec.
        metadata
            .partition_specs
            .push(goose_lakehouse::iceberg::metadata::PartitionSpec {
                spec_id: 1,
                fields: vec![goose_lakehouse::iceberg::metadata::PartitionField {
                    source_id: Some(1),
                    source_ids: None,
                    field_id: 1001,
                    name: "new_part".into(),
                    transform: transform.into(),
                }],
            });
        metadata.default_spec_id = 1;
        metadata
            .extra
            .insert("last-partition-id".into(), 1001.into());
        let (_, path) = goose_lakehouse::iceberg::metadata::find_latest_metadata_file_with_version(
            &Path::new(&location).join("metadata"),
        )
        .unwrap();
        std::fs::write(path, serde_json::to_vec(&metadata).unwrap()).unwrap();
        let mut reopened = SessionContext::new();
        reopened
            .register_iceberg_location(name, &location, None, Default::default())
            .unwrap();
        let query = format!("SELECT id FROM {name}");
        assert_eq!(rows(&mut reopened, &query), [vec![Int32(7)]]);
        for mode in ["INTO", "OVERWRITE"] {
            let sql = format!("INSERT {mode} {name} SELECT 8 AS id");
            let error = reopened.execute_etl_sql(&sql).unwrap_err();
            assert!(
                error.to_string().contains("writable sink target"),
                "{sql}: {error}"
            );
            // A sink bound before the spec change must also fail during commit.
            let error = ctx.execute_etl_sql(&sql).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("unsupported Iceberg partition spec"),
                "{sql}: {error}"
            );
        }
        let after = load_metadata(&location, &StorageCredentials::default());
        assert_eq!(after.current_snapshot_id, snapshot);
        assert_eq!(after.default_spec_id, 1);
        assert_eq!(rows(&mut reopened, &query), [vec![Int32(7)]]);
    }
}

#[test]
fn unicode_truncate_key_bounds_directory_component_and_explain_shows_transforms() {
    let dir = std::env::temp_dir().join(format!(
        "iceberg_unicode_truncate_{}",
        goose_io::new_run_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let location = dir.join("uni").to_string_lossy().into_owned();
    let mut ctx = SessionContext::new();
    let thirty_snow = "雪".repeat(30);
    let ctas = format!(
        "CREATE TABLE uni USING ICEBERG LOCATION '{location}' \
         PARTITION BY (truncate(30, label), bucket(8, id)) \
         AS SELECT 1 AS id, '{thirty_snow}' AS label"
    );
    let goose_session::SqlOutput::Explain(plan_text) =
        ctx.execute_etl_sql(&format!("EXPLAIN {ctas}")).unwrap()
    else {
        panic!("expected EXPLAIN output");
    };
    assert!(
        plan_text.contains("truncate[30](label)") && plan_text.contains("bucket[8](id)"),
        "EXPLAIN must show transformed partition layout, got:\n{plan_text}"
    );
    ctx.execute_etl_sql(&ctas).unwrap();
    assert_eq!(
        rows(&mut ctx, "SELECT id, label FROM uni"),
        vec![vec![
            goose_ir::ScalarValue::Int64(1),
            goose_ir::ScalarValue::Utf8(thirty_snow.clone())
        ]]
    );
    // Verify the logical partition tuple in manifest metadata retains the full 30-char Unicode key.
    let metadata = load_metadata(&location, &StorageCredentials::default());
    let snap = metadata.resolve_snapshot(None).unwrap().unwrap();
    let store =
        goose_io::open_store_for_location(&location, StorageCredentials::default()).unwrap();
    let resolve =
        |key: &str| resolve_iceberg_location(Path::new(&location), Some(&metadata.location), key);
    let manifests = read_manifest_list_from_store(&store, &resolve(&snap.manifest_list)).unwrap();
    let entries =
        read_manifest_file_from_store(&store, &resolve(&manifests[0].manifest_path)).unwrap();
    let spec = metadata.active_partition_spec().unwrap().unwrap();
    let trunc_field = &spec.fields[0].name;
    assert_eq!(
        entries[0].data_file.partition.get(trunc_field),
        Some(&Some(goose_ir::ScalarValue::Utf8(thirty_snow)))
    );
    let _ = std::fs::remove_dir_all(&dir);
}
