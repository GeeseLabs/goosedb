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

#[path = "../../../goose-lakehouse/tests/it/format_spi/bcol.rs"]
mod bcol;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bcol::BcolDriver;
use bcol::dataset;
use bcol::encode_file;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::LocationPolicy;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_lakehouse::FormatRegistry;
use goose_lakehouse::IoStorageProvider;
use goose_lakehouse::SinkFormat;
use goose_session::SessionContext;
use goose_vector::RowVector;

use crate::sql_fixture::SqlFixture;
use crate::test_dir::TestDir;
use crate::worker_fixture::start_worker;

fn rows(batches: Vec<RowVector>) -> Vec<Vec<ScalarValue>> {
    batches
        .into_iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows).map(move |index| batch.get_row(index))
        })
        .collect()
}

trait FormatScan {
    fn scan_format(
        &self,
        format: &str,
        location: &str,
    ) -> exn::Result<crate::sql_fixture::FixtureQuery<'_>, goose_dataframe::DataFrameError>;
    fn scan_with_options(
        &self,
        format: &str,
        location: &str,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<crate::sql_fixture::FixtureQuery<'_>, goose_dataframe::DataFrameError>;
}
impl FormatScan for SessionContext {
    fn scan_format(
        &self,
        format: &str,
        location: &str,
    ) -> exn::Result<crate::sql_fixture::FixtureQuery<'_>, goose_dataframe::DataFrameError> {
        self.scan_with_options(format, location, &BTreeMap::new())
    }
    fn scan_with_options(
        &self,
        format: &str,
        location: &str,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<crate::sql_fixture::FixtureQuery<'_>, goose_dataframe::DataFrameError> {
        let key = goose_session::context::scan_uri_key_for_test(format, location, options)
            .map_err(|e| goose_dataframe::DataFrameError::new(e.code, e.message.clone()))?;
        self.fixture_table(&key)
    }
}
trait FormatCopy {
    fn copy_to(
        &self,
        format: &str,
        path: impl AsRef<std::path::Path>,
        options: BTreeMap<String, String>,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError>;
    fn copy_with_config(
        &self,
        config: goose_lakehouse::SinkConfig,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError>;
    fn copy_sql(
        &self,
        format: &str,
        path: &str,
        overwrite: bool,
        size: Option<u64>,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError>;
}
impl FormatCopy for crate::sql_fixture::FixtureQuery<'_> {
    fn copy_to(
        &self,
        format: &str,
        path: impl AsRef<std::path::Path>,
        options: BTreeMap<String, String>,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError> {
        self.copy_sql(
            format,
            &path.as_ref().to_string_lossy(),
            true,
            None,
            &options,
        )
    }
    fn copy_with_config(
        &self,
        config: goose_lakehouse::SinkConfig,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError> {
        let overwrite = match config.write_mode {
            goose_lakehouse::SinkWriteMode::Overwrite => true,
            goose_lakehouse::SinkWriteMode::ErrorIfExists => false,
            goose_lakehouse::SinkWriteMode::Append => {
                panic!("COPY TO does not support append; use INSERT INTO on a table")
            }
        };
        self.copy_sql(
            config.custom_driver().unwrap(),
            &config.target_location(),
            overwrite,
            Some(config.max_file_size_bytes),
            &config.custom_options,
        )
    }
    fn copy_sql(
        &self,
        format: &str,
        path: &str,
        overwrite: bool,
        size: Option<u64>,
        options: &BTreeMap<String, String>,
    ) -> exn::Result<goose_lakehouse::SinkCommitSummary, goose_dataframe::DataFrameError> {
        let mut opts = format!("FORMAT '{format}', OVERWRITE {overwrite}");
        if let Some(size) = size {
            opts.push_str(&format!(", MAX_FILE_SIZE {size}"));
        }
        for (k, v) in options {
            opts.push_str(&format!(
                ", \"{}\" '{}'",
                k.replace('"', "\"\""),
                v.replace('\'', "''")
            ));
        }
        let sql = format!(
            "COPY ({}) TO '{}' WITH ({opts})",
            self.sql,
            path.replace('\'', "''")
        );
        let out = self.ctx.fixture_output(&sql)?;
        Ok(out.sink_summary().unwrap().clone())
    }
}

#[test]
fn session_formats_are_inherited_and_copy_on_write() {
    let dir = TestDir::new("bcol-session");
    let path = dir.path().join("input.bcol");
    let (schema, batches) = dataset(2, 16);
    std::fs::write(&path, encode_file(&schema, &batches).unwrap()).unwrap();
    let path = path.to_str().unwrap();
    let driver = Arc::new(BcolDriver::default());
    let mut session = SessionContext::new();
    session.register_format_driver(driver.clone()).unwrap();
    let mut fork = session.fork();
    let unrelated = SessionContext::new();
    assert!(unrelated.format_driver("bcol").is_none());
    assert!(unrelated.scan_format("bcol", path).is_err());
    assert_eq!(
        rows(session.fixture_table(path).unwrap().collect().unwrap()).len(),
        32
    );
    assert!(fork.unregister_format_driver("bcol").is_some());
    assert!(fork.fixture_table(path).is_err());
    assert_eq!(
        rows(
            session
                .scan_format("bcol", path)
                .unwrap()
                .collect()
                .unwrap()
        )
        .len(),
        32
    );

    // An attached directory discovers registered extensions and opens them through the same SPI.
    session
        .apply_workspace_text(
            &format!(
                r#"[catalogs.files]
type="directory"
uri='{}'
read_only=false"#,
                dir.path().display()
            ),
            goose_lakehouse::workspace::TrustPosture::TrustedHost,
        )
        .unwrap();
    assert_eq!(
        session.list_mounted_tables("files", None).unwrap(),
        vec![("input".into(), "default".into())]
    );
    assert_eq!(
        rows(
            session
                .fixture_table("files.input")
                .unwrap()
                .collect()
                .unwrap()
        )
        .len(),
        32
    );

    let uri = format!("goose_scan://bcol?uri={path}");
    assert_eq!(
        rows(session.fixture_table(&uri).unwrap().collect().unwrap()).len(),
        32
    );
    assert!(session.scan_format("bcol", "stdin").is_err());
}

#[test]
fn dataframe_custom_writer_round_trip_and_write_policy() {
    let allowed = TestDir::new("bcol-write");
    let denied = TestDir::new("bcol-write-denied");
    let location = allowed.path().join("result.bcol");
    let denied_path = denied.path().join("blocked.bcol");
    let (schema, batches) = dataset(3, 32);
    let mut ctx = SessionContext::new().with_location_policy(LocationPolicy::confined(vec![
        allowed.path().canonicalize().unwrap(),
    ]));
    ctx.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    ctx.register_memory("input", schema, batches);

    let sql = "SELECT id, value, extra FROM input ORDER BY id";
    let df = ctx.fixture_query(sql).unwrap();
    let oracle = rows(df.collect().unwrap());
    let failure = df
        .copy_to("bcol", &denied_path, BTreeMap::new())
        .unwrap_err();
    assert_eq!(failure.code, ErrorCode::AccessDenied);
    assert!(!denied_path.exists());
    let failure = ctx
        .fork()
        .with_read_only(true)
        .fixture_query(sql)
        .unwrap()
        .copy_to("bcol", &location, BTreeMap::new())
        .unwrap_err();
    assert_eq!(failure.code, ErrorCode::AccessDenied);
    assert!(!location.exists());

    let outcome = df.copy_to("bcol", &location, BTreeMap::new()).unwrap();
    assert_eq!(outcome.format, SinkFormat::Custom("bcol".into()));
    assert_eq!(outcome.custom_driver(), Some("bcol"));
    assert_eq!(outcome.rows_written, 96);
    assert_eq!(outcome.files_written, 1);
    assert_eq!(outcome.output_files, vec![location.clone()]);
    assert_eq!(
        rows(
            ctx.scan_format("bcol", location.to_str().unwrap())
                .unwrap()
                .collect()
                .unwrap()
        ),
        oracle
    );

    let empty = allowed.path().join("empty.bcol");
    let summary = ctx
        .fixture_query("SELECT * FROM input LIMIT 0")
        .unwrap()
        .copy_to("bcol", &empty, BTreeMap::new())
        .unwrap();
    assert_eq!(summary.rows_written, 0);
    assert!(
        rows(
            ctx.scan_format("bcol", empty.to_str().unwrap())
                .unwrap()
                .collect()
                .unwrap()
        )
        .is_empty()
    );
}

#[test]
fn distributed_custom_stage_scans_two_stateless_workers() {
    let fixture = TestDir::new("bcol-distributed");
    let path = fixture.path().join("input.bcol");
    let (schema, batches) = dataset(8, 256);
    std::fs::write(&path, encode_file(&schema, &batches).unwrap()).unwrap();
    let path = path.to_str().unwrap();

    let workers = ExecutionConfig {
        num_drivers: 2,
        batch_size: 128,
        morsel_size: 256,
        aqe_target_stage_bytes_per_worker: 1024,
        aqe_enabled: false,
        ..ExecutionConfig::default()
    };
    let start = || {
        let driver = Arc::new(BcolDriver::default());
        let registry = Arc::new(FormatRegistry::default());
        registry.register(driver.clone()).unwrap();
        let worker = start_worker(
            workers.clone(),
            Arc::new(IoStorageProvider::default().with_format_registry(registry)),
        );
        (worker, driver)
    };
    let (w1, d1) = start();
    let (w2, d2) = start();
    let mut dist = SessionContext::with_config(ExecutionConfig {
        execution_mode: ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        },
        ..workers.clone()
    });
    let coordinator = Arc::new(BcolDriver::default());
    dist.register_format_driver(coordinator.clone()).unwrap();
    dist.register_format("custom", "bcol", path).unwrap();

    let mut oracle = SessionContext::with_config(workers);
    oracle.register_memory("custom", schema, batches);
    let query = "SELECT id, value FROM custom WHERE id >= 1024 ORDER BY id";
    let expected = rows(oracle.fixture_query(query).unwrap().collect().unwrap());
    let actual = rows(dist.fixture_query(query).unwrap().collect().unwrap());
    assert_eq!(expected.len(), 1024);
    assert_eq!(actual, expected);
    assert_eq!(coordinator.decodes.load(Ordering::Relaxed), 0);
    assert!(d1.decodes.load(Ordering::Relaxed) > 0);
    assert!(d2.decodes.load(Ordering::Relaxed) > 0);
    assert_eq!(d1.opens.load(Ordering::Relaxed), 0);
    assert_eq!(d2.opens.load(Ordering::Relaxed), 0);

    let options = BTreeMap::from([("write_label".to_owned(), "provisioned".to_owned())]);
    let result_path = fixture.path().join("output");
    let mut sink_cfg = goose_lakehouse::SinkConfig::new(&result_path)
        .with_custom_driver("bcol")
        .with_custom_options(options.clone());
    sink_cfg.max_file_size_bytes = 16 * 1024;
    let outcome = dist
        .fixture_table("custom")
        .unwrap()
        .copy_with_config(sink_cfg)
        .unwrap();
    assert_eq!(outcome.custom_driver(), Some("bcol"));
    assert_eq!(outcome.rows_written, 2048);
    assert!(outcome.files_written > 1);
    assert_eq!(coordinator.writes.load(Ordering::Relaxed), 0);
    assert_eq!(coordinator.commits.load(Ordering::Relaxed), 1);
    assert_eq!(*coordinator.last_commit_options.lock().unwrap(), options);
    assert!(d1.writes.load(Ordering::Relaxed) + d2.writes.load(Ordering::Relaxed) > 0);
    for driver in [&d1, &d2] {
        if driver.writes.load(Ordering::Relaxed) > 0 {
            assert_eq!(*driver.last_write_options.lock().unwrap(), options);
        }
        assert_eq!(driver.commits.load(Ordering::Relaxed), 0);
    }
    oracle
        .register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    oracle
        .register_format("output", "bcol", result_path.to_str().unwrap())
        .unwrap();
    assert_eq!(
        rows(
            oracle
                .fixture_query("SELECT id, value FROM output WHERE id >= 1024 ORDER BY id")
                .unwrap()
                .collect()
                .unwrap()
        ),
        expected
    );

    let prior_writes = d1.writes.load(Ordering::Relaxed) + d2.writes.load(Ordering::Relaxed);
    let single = fixture.path().join("output.PARQUET");
    let outcome = dist
        .fixture_table("custom")
        .unwrap()
        .copy_to("bcol", &single, options)
        .unwrap();
    assert_eq!(outcome.rows_written, 2048);
    assert_eq!(outcome.output_files, std::slice::from_ref(&single));
    assert!(single.is_file());
    assert_eq!(coordinator.writes.load(Ordering::Relaxed), 0);
    assert_eq!(coordinator.commits.load(Ordering::Relaxed), 2);
    assert_eq!(
        d1.writes.load(Ordering::Relaxed) + d2.writes.load(Ordering::Relaxed),
        prior_writes + 1
    );
}

#[test]
fn sql_custom_scan_copy_and_ctas_preserve_format_options() {
    let dir = TestDir::new("bcol-sql");
    let source = dir.path().join("source.bcol");
    let target = dir.path().join("archive");
    let copy = dir.path().join("copied.bcol");
    let (schema, batches) = dataset(2, 4);
    std::fs::write(&source, encode_file(&schema, &batches).unwrap()).unwrap();
    let source = source.display();
    let target = target.display();
    let copy = copy.display();
    let driver = Arc::new(BcolDriver::default());
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(driver.clone()).unwrap();

    let result = ctx
        .fixture_query(&format!(
            "SELECT id FROM read_bcol('{source}', read_label = 'source') ORDER BY id"
        ))
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(rows(result).len(), 8);
    assert_eq!(
        driver
            .last_open_options
            .lock()
            .unwrap()
            .get("read_label")
            .map(String::as_str),
        Some("source")
    );
    assert_eq!(
        ctx.fixture_query(&format!("SELECT * FROM read_missing('{source}')"))
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidSql
    );

    ctx.fixture_output(&format!(
        "COPY (SELECT * FROM read_bcol('{source}')) TO '{copy}' WITH (FORMAT bcol, write_label 'copy')"
    ))
    .unwrap();
    assert_eq!(
        driver
            .last_write_options
            .lock()
            .unwrap()
            .get("write_label")
            .map(String::as_str),
        Some("copy")
    );
    assert_eq!(
        driver
            .last_commit_options
            .lock()
            .unwrap()
            .get("write_label")
            .map(String::as_str),
        Some("copy")
    );
    ctx.execute_etl_sql(&format!("CREATE TABLE archive USING bcol LOCATION '{target}' AS SELECT * FROM read_bcol('{source}') WHERE id < 2")).unwrap();
    ctx.execute_etl_sql(&format!(
        "COPY archive FROM '{copy}' WITH (FORMAT bcol, read_label 'copy source')"
    ))
    .unwrap();
    assert_eq!(
        rows(
            ctx.fixture_query("SELECT COUNT(*) FROM archive")
                .unwrap()
                .collect()
                .unwrap()
        ),
        vec![vec![ScalarValue::Int64(10)]]
    );
}

#[test]
fn builtin_write_format_and_same_session_overwrite_observe_fresh_rows() {
    let dir = TestDir::new("spi-overwrite");
    let custom = dir.path().join("data.bcol");
    let builtin = dir.path().join("data.parquet");
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();

    let original = ctx.fixture_query("SELECT CAST(5 AS BIGINT) AS id").unwrap();
    assert_eq!(
        original
            .copy_to("parquet", &builtin, BTreeMap::new())
            .unwrap()
            .format,
        SinkFormat::Parquet,
    );
    assert_eq!(
        rows(
            ctx.scan_format("parquet", builtin.to_str().unwrap())
                .unwrap()
                .collect()
                .unwrap()
        ),
        vec![vec![ScalarValue::Int64(5)]],
    );
    original.copy_to("bcol", &custom, BTreeMap::new()).unwrap();

    let session = goose_dataframe::Database::from_context(ctx)
        .session(Default::default())
        .unwrap();
    let read = format!("SELECT id FROM read_bcol('{}')", custom.display());
    let scanned = || {
        rows(
            session
                .query(&read, &[])
                .unwrap()
                .collect_with_profile()
                .unwrap()
                .0,
        )
    };
    assert_eq!(scanned(), vec![vec![ScalarValue::Int64(5)]]);
    session
        .query(
            &format!(
                "COPY (SELECT CAST(11 AS BIGINT) AS id) TO '{}' WITH (FORMAT bcol, OVERWRITE true)",
                custom.display()
            ),
            &[],
        )
        .unwrap()
        .collect_with_profile()
        .unwrap();
    assert_eq!(scanned(), vec![vec![ScalarValue::Int64(11)]]);
}

#[test]
fn file_uri_custom_sinks_preserve_directory_modes() {
    use goose_lakehouse::SinkConfig;
    use goose_lakehouse::SinkWriteMode;

    let dir = TestDir::new("spi-file-uri");
    let file = dir.path().join("single file.bcol");
    let directory = dir.path().join("directory dataset");
    let file_uri = |path: &std::path::Path| {
        format!(
            "file://localhost{}",
            path.to_string_lossy().replace(' ', "%20")
        )
    };
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    let first = ctx.fixture_query("SELECT CAST(1 AS BIGINT) AS id").unwrap();

    let summary = first
        .copy_to("bcol", file_uri(&file), BTreeMap::new())
        .unwrap();
    assert_eq!(summary.output_files, vec![file.clone()]);
    assert_eq!(
        rows(
            ctx.scan_format("bcol", &file_uri(&file))
                .unwrap()
                .collect()
                .unwrap()
        ),
        vec![vec![ScalarValue::Int64(1)]],
    );
    let config = |mode| {
        let mut config = SinkConfig::new(file_uri(&directory)).with_custom_driver("bcol");
        config.write_mode = mode;
        config
    };
    let first_outcome = ctx
        .execute_etl_sql(&format!(
            "CREATE TABLE bcol_dir USING bcol LOCATION '{}' AS SELECT CAST(1 AS BIGINT) AS id",
            file_uri(&directory)
        ))
        .unwrap()
        .sink_summary()
        .unwrap()
        .clone();
    let second_outcome = ctx
        .execute_etl_sql("INSERT INTO bcol_dir SELECT CAST(2 AS BIGINT) AS id")
        .unwrap()
        .sink_summary()
        .unwrap()
        .clone();
    assert_ne!(first_outcome.output_files, second_outcome.output_files);
    assert!(first_outcome.output_files[0].is_file());
    assert!(second_outcome.output_files[0].is_file());
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 2);

    let first = ctx.fixture_query("SELECT CAST(1 AS BIGINT) AS id").unwrap();
    let second = ctx.fixture_query("SELECT CAST(2 AS BIGINT) AS id").unwrap();
    let error = first
        .copy_with_config(config(SinkWriteMode::ErrorIfExists))
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::CasConflict);
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 2);
    let outcome = second
        .copy_with_config(config(SinkWriteMode::Overwrite))
        .unwrap();
    assert_eq!(std::fs::read_dir(&directory).unwrap().count(), 1);
    assert_eq!(
        rows(
            ctx.scan_format("bcol", outcome.output_files[0].to_str().unwrap())
                .unwrap()
                .collect()
                .unwrap()
        ),
        vec![vec![ScalarValue::Int64(2)]],
    );
}

#[test]
fn custom_write_unwind_removes_staging_and_preserves_target() {
    use std::panic::AssertUnwindSafe;
    use std::panic::catch_unwind;

    let dir = TestDir::new("spi-sink-unwind");
    let path = dir.path().join("protected.bcol");
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    let source = ctx.fixture_query("SELECT CAST(1 AS BIGINT) AS id").unwrap();
    source.copy_to("bcol", &path, BTreeMap::new()).unwrap();
    let committed = std::fs::read(&path).unwrap();
    for point in ["write", "commit"] {
        let options = BTreeMap::from([("panic".to_owned(), point.to_owned())]);
        let handle = catch_unwind(AssertUnwindSafe(|| source.copy_to("bcol", &path, options)));
        assert!(handle.is_err(), "fixture should panic during {point}");
        assert_eq!(std::fs::read(&path).unwrap(), committed);
        let entries: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        assert_eq!(entries, vec![path.clone()]);
    }
}

#[test]
fn strict_scan_uri_decoding_rejects_invalid_and_ambiguous_options() {
    let dir = TestDir::new("spi-uri-decode");
    let path = dir.path().join("amp&name.bcol");
    let (schema, batches) = dataset(2, 3);
    std::fs::write(&path, encode_file(&schema, &batches).unwrap()).unwrap();
    let driver = Arc::new(BcolDriver::default());
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(driver.clone()).unwrap();

    for query in [
        "uri=%",
        "uri=%FF",
        "uri=fixture&%75ri=duplicate",
        "uri=fixture&&option=x",
        "uri=fixture&option=%QA",
        "uri=fixture&=empty",
        "uri=%20",
        "option=value",
    ] {
        let uri = format!("goose_scan://bcol?{query}");
        let error = ctx.inspect_adhoc_location(&uri).err().unwrap();
        assert_eq!(error.code, ErrorCode::InvalidSql, "{query}");
    }
    let error = ctx
        .scan_with_options(
            "bcol",
            path.to_str().unwrap(),
            &BTreeMap::from([("uri".into(), "explicit-path-must-win".into())]),
        )
        .err()
        .unwrap();
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert_eq!(driver.opens.load(Ordering::Relaxed), 0);

    let uri = format!(
        "goose_scan://bcol?uri={}",
        path.to_string_lossy().replace('&', "%26")
    );
    assert_eq!(
        rows(ctx.fixture_table(&uri).unwrap().collect().unwrap()).len(),
        6
    );
}

#[test]
fn custom_ddl_guards_external_if_not_exists_adhoc_explain_and_option_bounds() {
    let dir = TestDir::new("spi-ddl-hardening");
    let existing = dir.path().join("existing.bcol");
    let mut ctx = SessionContext::new();
    ctx.register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();

    ctx.fixture_output(&format!(
        "COPY (SELECT CAST(42 AS BIGINT) AS id) TO '{}' WITH (FORMAT bcol)",
        existing.display()
    ))
    .unwrap();
    let baseline = std::fs::read(&existing).unwrap();

    // CREATE EXTERNAL TABLE fails closed without touching existing data on disk.
    for sql in [
        format!(
            "CREATE EXTERNAL TABLE ext1 (id BIGINT) STORED AS bcol LOCATION '{}'",
            existing.display()
        ),
        format!(
            "CREATE EXTERNAL TABLE ext2 (id BIGINT) USING bcol LOCATION '{}'",
            existing.display()
        ),
        format!(
            "CREATE OR REPLACE EXTERNAL TABLE ext3 (id BIGINT) USING bcol LOCATION '{}'",
            existing.display()
        ),
    ] {
        assert_eq!(
            ctx.execute_etl_sql(&sql).unwrap_err().code,
            ErrorCode::InvalidSql
        );
    }
    assert_eq!(std::fs::read(&existing).unwrap(), baseline);

    // SessionContext::sql rejects empty custom-format CREATE TABLE DDL without mutating disk.
    let ddl_path = dir.path().join("via_sql.bcol");
    assert_eq!(
        ctx.fixture_query(&format!(
            "CREATE TABLE via_sql (id BIGINT) USING bcol LOCATION '{}'",
            ddl_path.display()
        ))
        .err()
        .unwrap()
        .code,
        ErrorCode::InvalidSql
    );
    assert!(!ddl_path.exists());

    // CREATE TABLE IF NOT EXISTS in a fresh session registers an existing custom file intact.
    let mut fresh = SessionContext::new();
    fresh
        .register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    fresh
        .execute_etl_sql(&format!(
            "CREATE TABLE IF NOT EXISTS restored (id BIGINT) USING bcol LOCATION '{}'",
            existing.display()
        ))
        .unwrap();
    assert_eq!(
        rows(
            fresh
                .fixture_query("SELECT id FROM restored")
                .unwrap()
                .collect()
                .unwrap()
        ),
        vec![vec![ScalarValue::Int64(42)]]
    );

    let mut reader_ctx = SessionContext::new();
    reader_ctx
        .register_format_driver(Arc::new(BcolDriver::default()))
        .unwrap();
    let session = goose_dataframe::Database::from_context(reader_ctx)
        .session(Default::default())
        .unwrap();
    let query = |sql: String| {
        session
            .query(&sql, &[])
            .unwrap()
            .collect_with_profile()
            .unwrap()
            .0
    };
    query(format!(
        "EXPLAIN SELECT id FROM read_bcol('{}')",
        existing.display()
    ));
    query(format!(
        "COPY (SELECT id FROM (VALUES (1), (2), (3)) AS v(id)) TO '{}' WITH (FORMAT bcol, OVERWRITE true)",
        existing.display()
    ));
    assert_eq!(
        rows(query(format!(
            "SELECT id FROM read_bcol('{}') ORDER BY id",
            existing.display()
        ))),
        vec![
            vec![ScalarValue::Int64(1)],
            vec![ScalarValue::Int64(2)],
            vec![ScalarValue::Int64(3)]
        ]
    );
    // Option bounds are enforced symmetrically upfront with InvalidSql.
    assert_eq!(
        ctx.fixture_query("SELECT CAST(1 AS BIGINT) AS id")
            .unwrap()
            .copy_to(
                "bcol",
                dir.path().join("bad_key.bcol"),
                BTreeMap::from([("".into(), "x".into())]),
            )
            .unwrap_err()
            .code,
        ErrorCode::InvalidSql
    );
    let oversized = "x".repeat(goose_ir::SinkOptions::MAX_FORMAT_OPTION_VALUE_BYTES + 1);
    assert_eq!(
        ctx.fixture_output(&format!(
            "COPY (SELECT CAST(1 AS BIGINT) AS id) TO '{}' WITH (FORMAT bcol, meta '{oversized}')",
            dir.path().join("oversized.bcol").display()
        ))
        .unwrap_err()
        .code,
        ErrorCode::InvalidSql
    );
}
