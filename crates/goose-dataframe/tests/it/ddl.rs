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

use goose_ir::LogicalPlan;
use goose_ir::SinkSpec;
use goose_sql::SqlStatement;

use crate::WorkspaceTestExt;
use crate::prelude::*;
use crate::sql_fixture::SqlFixture;

#[test]
fn read_only_local_mount_rejects_optimize_by_location() {
    let root = std::env::temp_dir().join(format!("goose-read-only-{}", goose_io::new_run_id()));
    let table = root.join("ref").join("events");
    let mut writer = SessionContext::new();
    writer
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT) LOCATION '{}'; INSERT INTO events VALUES (1); INSERT INTO events VALUES (2)",
            table.display()
        ))
        .unwrap();
    let metadata = || {
        let mut names = std::fs::read_dir(table.join("metadata"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect::<Vec<_>>();
        names.sort();
        names
    };
    let before = metadata();
    let optimize = format!("OPTIMIZE TABLE '{}'", table.display());

    let mut reader = SessionContext::new();
    reader
        .edit_workspace(&format!(
            r#"[catalogs.reference]
type="directory"
uri="{}"
read_only=true"#,
            root.join("ref").to_string_lossy().replace('\\', "\\\\")
        ))
        .unwrap();
    let error = reader.execute_etl_sql(&optimize).unwrap_err();
    assert!(
        error.message.contains("read-only mount"),
        "{}",
        error.message
    );
    assert_eq!(metadata(), before);

    // The same statement succeeds without the read-only mount.
    writer.execute_etl_sql(&optimize).unwrap();
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn iceberg_sql_create_insert_ctas_and_optimize_with_goose_data_files() {
    use crate::sql_fixture::SqlFixture;

    let root = std::env::temp_dir().join(format!("goose-iceberg-goose-{}", goose_io::new_run_id()));
    let empty_tbl = root.join("events");
    let ctas_tbl = root.join("events_ctas");
    let mut session = SessionContext::new();
    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events(id BIGINT, label VARCHAR) USING ICEBERG LOCATION '{}' OPTIONS (\"write.format.default\" = 'goose', encoding.id = 'for', encoding.label = 'dictionary');
             INSERT INTO events VALUES (1, 'alpha'), (2, 'beta');
             INSERT INTO events VALUES (3, 'gamma');",
            empty_tbl.display()
        ))
        .unwrap();

    fn count_data_files(dir: &std::path::Path) -> (usize, usize) {
        let mut goose_cnt = 0usize;
        let mut parquet_cnt = 0usize;
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                let (g, p) = count_data_files(&path);
                goose_cnt += g;
                parquet_cnt += p;
            } else {
                let name = path.file_name().unwrap().to_string_lossy();
                if name.ends_with(".goose") {
                    goose_cnt += 1;
                } else if name.ends_with(".parquet") {
                    parquet_cnt += 1;
                }
            }
        }
        (goose_cnt, parquet_cnt)
    }
    let goose_files = |dir: &std::path::Path| count_data_files(&dir.join("data"));

    let (g0, p0) = goose_files(&empty_tbl);
    assert!(
        g0 >= 2,
        "expected >= 2 .goose files before optimize, got {g0}"
    );
    assert_eq!(p0, 0, "expected 0 .parquet files, got {p0}");

    session
        .execute_etl_sql(&format!("OPTIMIZE TABLE '{}'", empty_tbl.display()))
        .unwrap();

    session
        .execute_etl_sql(&format!(
            "CREATE TABLE events_ctas USING ICEBERG LOCATION '{}' OPTIONS (DATA_FORMAT = 'goose') AS SELECT id, label FROM events WHERE id >= 2",
            ctas_tbl.display()
        ))
        .unwrap();
    let (g1, p1) = goose_files(&ctas_tbl);
    assert_eq!((g1, p1), (1, 0));

    let batches = session
        .fixture_query("SELECT id, label FROM events_ctas ORDER BY id")
        .unwrap()
        .collect()
        .unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, 2);

    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn csv_sql_options_preserve_codes_and_pad_short_rows() {
    let path = std::env::temp_dir().join(format!("{}.csv", goose_io::new_run_id()));
    std::fs::write(&path, b"code,label\n001,\"a\\\"b\"\n002\n").unwrap();
    let sql = format!(
        r"SELECT code, label FROM read_csv('{}', header=true, all_varchar=true, sample_size=1, escape='\\', null_padding=true) ORDER BY code",
        path.display()
    );
    let ctx = SessionContext::new();
    let batches = ctx.fixture_query(&sql).unwrap().collect().unwrap();
    let rows: Vec<_> = batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
        .collect();
    use goose_ir::ScalarValue;
    assert_eq!(
        rows,
        [
            vec![
                ScalarValue::Utf8("001".into()),
                ScalarValue::Utf8("a\"b".into())
            ],
            vec![
                ScalarValue::Utf8("002".into()),
                ScalarValue::Null(goose_ir::DataType::Utf8)
            ],
        ]
    );
    std::fs::remove_file(path).unwrap();
}

#[test]
fn read_only_mount_rejects_named_ddl_and_sink_at_unrelated_locations() {
    let mut session = SessionContext::new();
    session
        .apply_workspace_text(
            r#"[catalogs.mounted]
type="directory"
uri="/unused/catalog"
read_only=true"#,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    let location = "/unused/elsewhere";
    let name = "mounted.table".to_owned();
    let ddl = SqlStatement::CreateTable {
        name: name.clone(),
        temporary: false,
        schema: Schema::empty(),
        partition_by: Vec::new(),
        location: location.into(),
        format: SinkFormat::Iceberg,
        format_version: 3,
        options: Default::default(),
        or_replace: false,
        if_not_exists: false,
    };
    let mut spec = SinkSpec::new(
        location,
        SinkFormat::Parquet,
        goose_ir::SinkWriteMode::Overwrite,
    );
    spec.table_name = Some(name);
    let sink = SqlStatement::Sink {
        input: LogicalPlan::empty(Schema::empty()),
        spec: Box::new(spec.clone()),
    };
    for statement in [&ddl, &sink] {
        let error = session.validate_statement_location(statement).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
        assert!(error.message.contains("read-only mount"));
    }
    assert!(
        session
            .validate_sink_write_for_test(&spec, &Schema::empty())
            .unwrap_err()
            .message
            .contains("read-only mount")
    );
    spec.format = SinkFormat::Memory;
    assert!(
        session
            .validate_sink_write_for_test(&spec, &Schema::empty())
            .is_ok()
    );
}

#[test]
fn read_only_remote_mount_rejects_every_spelling_of_its_locations() {
    let mut session = SessionContext::new();
    session
        .apply_workspace_text(
            r#"[catalogs.archive]
type="directory"
uri="s3://corp/ro"
read_only=true"#,
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    for location in [
        "s3://corp/ro",
        "s3://corp/ro/x.parquet",
        "s3a://corp/ro/x.parquet",
        "s3n://corp/ro/x.parquet",
        "S3://corp/ro/x.parquet",
        "s3://corp//ro/x.parquet",
        "s3://corp/r%6F/x.parquet",
    ] {
        let error = session
            .validate_write_location_for_test(location)
            .unwrap_err();
        assert!(
            error.message.contains("read-only mount"),
            "{location}: {}",
            error.message
        );
    }
    for location in ["s3://corp/rw/x.parquet", "s3://corp/ro-sibling/x.parquet"] {
        session.validate_write_location_for_test(location).unwrap();
    }
    let error = session
        .execute_etl_sql("COPY (SELECT 1 AS a) TO 's3a://corp/ro/x.parquet'")
        .unwrap_err();
    assert!(
        error.message.contains("read-only mount"),
        "{}",
        error.message
    );
}
