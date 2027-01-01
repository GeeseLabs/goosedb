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

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::Ordering;

use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_ir::SinkFormat as IrSinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode as IrSinkWriteMode;
use goose_lakehouse::iceberg::writer::IcebergTableWriter;
use goose_lakehouse::sink::*;
use goose_lakehouse::test_utils::sink::lock::lock_sink_target;
use goose_lakehouse::test_utils::sink::*;

#[test]
fn sink_receipts_redact_remote_urls_and_preserve_local_paths() {
    let summary = SinkCommitSummary {
        target_path: PathBuf::from("s3://archive/table?view=sample-value"),
        format: SinkFormat::Parquet,
        write_mode: SinkWriteMode::Append,
        rows_written: 2,
        files_written: 2,
        bytes_written: 16,
        output_files: vec![
            PathBuf::from("https://sample-user@store.example/part?view=sample-value"),
            PathBuf::from("local/part?literal.parquet"),
        ],
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    };
    let info = summary.to_commit_info();
    assert_eq!(info.target_path, "s3://archive/table");
    assert_eq!(
        info.output_files,
        ["https://store.example/part", "local/part?literal.parquet"]
    );
    let serialized = serde_json::to_value(SinkCommitSummary::from_commit_info(&info)).unwrap();
    assert_eq!(serialized["target_path"], "s3://archive/table");
    assert_eq!(
        serialized["output_files"],
        serde_json::json!(info.output_files)
    );
}

#[test]
fn direct_native_sink_applies_encoder_column_overrides() {
    let mut config = SinkConfig::new("sample.goose");
    config.format = SinkFormat::Goose;
    config
        .encoder
        .column_encodings
        .insert("id".into(), "delta".into());
    config
        .encoder
        .column_compressions
        .insert("id".into(), "zstd".into());
    let options = config.goose_write_options();
    let column = &options.column_options["id"];
    assert_eq!(column.encoding.as_deref(), Some("delta"));
    assert_eq!(column.compression.as_deref(), Some("zstd"));
    assert_eq!(options.target_stripe_bytes, None);
    assert_eq!(options.target_column_chunk_bytes, None);
}

#[test]
fn empty_columnar_sinks_reject_invalid_options_before_publication() {
    let target = std::env::temp_dir().join(new_run_id());
    let schema = Schema::new(vec![goose_ir::Field::new("label", DataType::Utf8, true)]);
    for format in [SinkFormat::Parquet, SinkFormat::Iceberg] {
        let mut config = SinkConfig::new(&target);
        config.format = format;
        config
            .encoder
            .column_encodings
            .insert("label".into(), "delta".into());
        assert_eq!(
            prepare_remote_sink(&config, &schema).unwrap_err().code,
            goose_ir::ErrorCode::InvalidSql
        );
        let error = DriverSinkWriter::new(config.clone(), schema.clone(), &target, 0, 0)
            .err()
            .expect("writer must validate before receiving any rows");
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
        for mode in [SinkWriteMode::Overwrite, SinkWriteMode::ErrorIfExists] {
            config.write_mode = mode;
            assert_eq!(
                commit_sink(&config, &schema, Vec::new()).unwrap_err().code,
                goose_ir::ErrorCode::InvalidSql
            );
        }
    }
    let options = goose_ir::SinkOptions::default().with_column_compression("missing", "snappy");
    for location in [target.to_str().unwrap(), "s3://unused/invalid-options"] {
        let error = IcebergTableWriter::commit_parquet_files_location_with_options(
            location,
            &schema,
            &[],
            &[],
            SinkWriteMode::Overwrite,
            &options,
            &StorageCredentials::default(),
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    }
    assert!(!target.exists());
}

#[test]
fn custom_sink_config_and_receipts_retain_driver_and_options() {
    let spec = SinkSpec {
        target_path: "s3://sample-bucket/data.bcol".into(),
        table_name: None,
        format: IrSinkFormat::from_str_or_custom("bcol").unwrap(),
        write_mode: IrSinkWriteMode::Overwrite,
        partition_by: Vec::new(),
        options: goose_ir::SinkOptions {
            format_options: BTreeMap::from([("tag".into(), "example".into())]),
            ..Default::default()
        },
    };
    let config = sink_spec_to_config(&spec);
    assert_eq!(config.format, SinkFormat::Custom("bcol".into()));
    assert_eq!(config.custom_driver(), Some("bcol"));
    assert_eq!(config.custom_options, spec.options.format_options);
    let summary = SinkCommitSummary {
        target_path: config.target_path,
        format: config.format,
        write_mode: config.write_mode,
        rows_written: 4,
        files_written: 1,
        bytes_written: 64,
        output_files: Vec::new(),
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    };
    let mut info = summary.to_commit_info();
    assert_eq!(info.format, spec.format);
    assert_eq!(
        SinkCommitSummary::from_commit_info(&info).custom_driver(),
        Some("bcol")
    );
    info.payload = None;
    let from_wire = SinkCommitSummary::from_commit_info(&info);
    assert_eq!(from_wire.format, SinkFormat::Custom("bcol".into()));
    assert_eq!(from_wire.custom_driver(), Some("bcol"));
    assert_eq!(from_wire.rows_written, 4);
}

#[test]
fn overwrite_accepts_only_matching_files_and_hive_directories() {
    let root = std::env::temp_dir().join(new_run_id());
    std::fs::create_dir(&root).unwrap();
    let schema = Schema::new(vec![goose_ir::Field::new("id", DataType::Int64, false)]);
    for (format, extension) in [
        (SinkFormat::Parquet, "parquet"),
        (SinkFormat::Csv, "csv"),
        (SinkFormat::Jsonl, "jsonl"),
    ] {
        let target = root.join(extension);
        let data = target.join("id=1").join(format!("part.{extension}"));
        std::fs::create_dir_all(data.parent().unwrap()).unwrap();
        std::fs::write(&data, b"data").unwrap();
        for reserved in ["metadata", "attachments"] {
            let directory = target.join(reserved);
            std::fs::create_dir(&directory).unwrap();
            let cfg = SinkConfig {
                format: format.clone(),
                ..SinkConfig::new(&target)
            };
            assert!(
                commit_sink(&cfg, &schema, Vec::new()).is_err(),
                "{extension}/{reserved}"
            );
            assert!(directory.is_dir());
            assert!(!root.join(format!(".goose-lock-{extension}")).exists());
            std::fs::remove_dir(&directory).unwrap();
        }
        let notes = target.join("notes.txt");
        std::fs::write(&notes, b"keep me").unwrap();
        let cfg = SinkConfig {
            format,
            ..SinkConfig::new(&target)
        };
        assert!(commit_sink(&cfg, &schema, Vec::new()).is_err());
        assert_eq!(std::fs::read(&notes).unwrap(), b"keep me");
        std::fs::remove_file(notes).unwrap();
        #[cfg(unix)]
        {
            let link = target.join(format!("linked.{extension}"));
            std::os::unix::fs::symlink(&data, &link).unwrap();
            assert!(commit_sink(&cfg, &schema, Vec::new()).is_err());
            std::fs::remove_file(link).unwrap();
        }
        let summary = commit_sink(&cfg, &schema, Vec::new()).unwrap();
        assert_eq!(summary.output_files.len(), 1);
        assert!(!data.exists());
        assert!(!root.join(format!(".goose-lock-{extension}")).exists());
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn overwrite_conflicts_with_append_since_stage_allocation() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("dataset");
    let schema = Schema::new(vec![goose_ir::Field::new("id", DataType::Int64, false)]);
    let mut config = SinkConfig::new(&target);
    commit_sink(&config, &schema, vec![]).unwrap();
    let stage = staging_dir_for(&target, &new_run_id());
    config.write_mode = SinkWriteMode::Append;
    let mut append = DriverSinkWriter::new(
        config.clone(),
        schema.clone(),
        staging_dir_for(&target, &new_run_id()),
        0,
        0,
    )
    .unwrap();
    let col =
        goose_vector::Vector::from_scalars(&DataType::Int64, &[goose_ir::ScalarValue::Int64(-1)])
            .unwrap();
    append
        .write_batch(&goose_vector::RowVector::new(schema.clone().into(), vec![col]).unwrap())
        .unwrap();
    let appended = commit_sink(&config, &schema, vec![append.finish().unwrap()]).unwrap();
    config.write_mode = SinkWriteMode::Overwrite;
    let writer = DriverSinkWriter::new(config.clone(), schema.clone(), stage, 0, 0).unwrap();
    let err = commit_sink(&config, &schema, vec![writer.finish().unwrap()]).unwrap_err();
    assert!(err.message.contains("Concurrent modification"));
    assert!(appended.output_files[0].is_file());
}

#[test]
fn queued_publishers_reacquire_the_current_inode() {
    let root = std::env::temp_dir().join(new_run_id());
    std::fs::create_dir(&root).unwrap();
    let target = root.join("table");
    let active = std::sync::atomic::AtomicUsize::new(0);
    let first = lock_sink_target(&target).unwrap();
    let gate = std::sync::Barrier::new(9);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let gate = &gate;
            let active = &active;
            let target = &target;
            scope.spawn(move || {
                gate.wait();
                for _ in 0..10 {
                    let _lock = lock_sink_target(target).unwrap();
                    assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
                    std::thread::yield_now();
                    assert_eq!(active.fetch_sub(1, Ordering::SeqCst), 1);
                }
            });
        }
        gate.wait();
        // Ownership follows the guard, even when publication finishes on another thread.
        scope.spawn(move || drop(first));
    });
    assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    std::fs::remove_dir(root).unwrap();
}

#[test]
fn commit_rechecks_enclosing_table_after_sink_preparation() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("data/snapshot");
    let config = SinkConfig::new(&target);
    let schema = Schema::new(vec![goose_ir::Field::new("id", DataType::Int64, false)]);
    prepare_remote_sink(&config, &schema).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    let part = target.join("part.parquet");
    std::fs::write(&part, b"preserve").unwrap();
    let metadata = root.path().join("metadata");
    std::fs::create_dir(&metadata).unwrap();
    std::fs::write(metadata.join("v1.metadata.json"), b"{}").unwrap();
    let error = commit_sink(&config, &schema, Vec::new()).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::InvalidSql);
    assert_eq!(std::fs::read(part).unwrap(), b"preserve");
}

mod goose_memory_tests {
    use std::io::Cursor;
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::IoError;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_lakehouse::goose_db::GooseWriteOptions;
    use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
    use goose_lakehouse::sink::*;
    use goose_lakehouse::test_utils::goose_db::GooseFragment;
    use goose_lakehouse::test_utils::sink::*;
    use goose_vector::RowVector;
    use goose_vector::SinkMemoryReservation;
    use goose_vector::SinkMemoryReservations;
    use goose_vector::Vector;

    /// One reservation of a test pool; dropping it returns its bytes.
    struct Charge {
        used: Arc<AtomicUsize>,
        bytes: usize,
        limit: usize,
    }

    impl Charge {
        fn resize(&mut self, bytes: usize) -> exn::Result<(), IoError> {
            let others = self.used.load(Ordering::Acquire) - self.bytes;
            if others.saturating_add(bytes) > self.limit {
                exn::bail!(IoError::new(
                    ErrorCode::MemoryLimitExceeded,
                    "test pool exhausted"
                ));
            }
            self.used.store(others + bytes, Ordering::Release);
            self.bytes = bytes;
            Ok(())
        }
    }

    impl Drop for Charge {
        fn drop(&mut self) {
            self.used.fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }

    /// A pool of `limit` bytes and the bytes its reservations currently hold.
    fn pool(limit: usize, target_work_bytes: usize) -> (SinkMemoryReservations, Arc<AtomicUsize>) {
        let used = Arc::new(AtomicUsize::new(0));
        let shared = Arc::clone(&used);
        let create = Arc::new(move || -> SinkMemoryReservation {
            let mut charge = Charge {
                used: Arc::clone(&shared),
                bytes: 0,
                limit,
            };
            Box::new(move |bytes| charge.resize(bytes))
        });
        let reservations = SinkMemoryReservations {
            create,
            target_work_bytes,
        };
        (reservations, used)
    }

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ])
    }

    /// 8,192 rows of partition `p` whose values do not compress.
    fn rows(p: i64, seed: u64) -> RowVector {
        let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let values: Vec<i64> = (0..8_192)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as i64
            })
            .collect();
        let columns = vec![
            Vector::new_constant(ScalarValue::Int64(p), values.len()),
            Vector::from_scalars(
                &DataType::Int64,
                &values
                    .into_iter()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ];
        RowVector::new(Arc::new(schema()), columns).unwrap()
    }

    fn in_memory_part(schema: &Schema) -> GooseFragment<Cursor<Vec<u8>>> {
        GooseFragment::new(
            Cursor::new(Vec::new()),
            schema,
            &GooseWriteOptions::default(),
        )
        .unwrap()
    }

    #[test]
    fn goose_bytes_part_charges_buffered_stripe_and_output_then_releases() {
        let schema = schema();
        let (make, used) = pool(usize::MAX / 2, 64 << 20);
        let mut part = in_memory_part(&schema);
        let mut memory = GooseMemory::new(&make, &schema).unwrap();
        assert_eq!(used.load(Ordering::Acquire), memory.fixed);

        let batch = rows(1, 1);
        let written = memory
            .write(&mut part, &batch, true, &mut || Ok(false))
            .unwrap();
        assert_eq!(written, batch.num_rows);
        // The buffered stripe is charged with the copies made while encoding it.
        assert_eq!(part.pending_bytes(), 8_192 * 16);
        assert_eq!(
            used.load(Ordering::Acquire),
            memory.retained(&part) + 8_192 * 16 * GOOSE_STRIPE_ENCODE_COPIES
        );

        memory.flush(&mut part, true).unwrap();
        let output = part.output().retained_bytes();
        assert!(output >= 8_192 * 8);
        assert_eq!(used.load(Ordering::Acquire), memory.retained(&part));
        assert!(memory.retained(&part) >= output);

        drop(memory);
        assert_eq!(used.load(Ordering::Acquire), 0);
        let (_, rows_written, _) = part.finish().unwrap();
        assert_eq!(rows_written, 8_192);
    }

    #[test]
    fn goose_bytes_part_rolls_or_fails_cleanly_when_the_pool_is_tight() {
        let schema = schema();
        let limit = 1 << 20;
        let (make, used) = pool(limit, 64 << 20);
        let mut part = in_memory_part(&schema);
        let mut memory = GooseMemory::new(&make, &schema).unwrap();

        // A shard writes until its encoded output fills the pool, then asks to roll.
        let mut written = 0;
        for seed in 1.. {
            let batch = rows(0, seed);
            let n = memory
                .write(&mut part, &batch, true, &mut || Ok(false))
                .unwrap();
            written += n;
            assert!(used.load(Ordering::Acquire) <= limit);
            if n < batch.num_rows || memory.should_roll(&part) {
                break;
            }
            assert!(seed < 64, "a full part never asked to roll");
        }
        assert!(part.stripe_count() > 0);

        // A single-file target cannot roll, so it fails with the pool's error instead.
        let error = (1..64)
            .find_map(|seed| {
                memory
                    .write(&mut part, &rows(0, 100 + seed), false, &mut || Ok(false))
                    .err()
            })
            .expect("the pool must run out");
        assert_eq!(error.code, ErrorCode::MemoryLimitExceeded);
        assert!(used.load(Ordering::Acquire) <= limit);
        drop(memory);
        assert_eq!(used.load(Ordering::Acquire), 0);
        assert!(written > 0);
    }

    #[test]
    fn text_and_parquet_release_idle_parts_before_exhausting_the_pool() {
        let dir = tempfile::tempdir().unwrap();
        for format in [SinkFormat::Csv, SinkFormat::Parquet] {
            let target = dir.path().join(format!("{format:?}"));
            let mut config = SinkConfig::new(&target);
            config.format = format;
            config.partition_by = vec!["p".into()];
            let (make, used) = pool(1 << 20, 1 << 20);
            let stage = staging_dir_for(&target, &new_run_id());
            let mut writer = DriverSinkWriter::new(config, schema(), stage, 0, 0).unwrap();
            writer.set_memory_reservations(make);
            for p in (0..20).chain([0]) {
                writer
                    .write_batch(&rows(p, p as u64 + 1).slice(0, 4096))
                    .unwrap();
                assert!((1..=1 << 20).contains(&used.load(Ordering::Acquire)));
            }
            let result = writer.finish().unwrap();
            assert_eq!(result.rows_written, 21 * 4096);
            assert!(result.staged_files.len() > 20);
            assert_eq!(used.load(Ordering::Acquire), 0);
        }
    }

    #[test]
    fn partitioned_goose_sink_evicts_idle_parts_under_pool_pressure() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("table");
        let schema = schema();
        let mut config = SinkConfig::new(&target);
        config.format = SinkFormat::Iceberg;
        config.partition_by = vec!["p".into()];
        let config = config.with_iceberg_data_format(IcebergDataFormat::Goose);
        // Eight partitions each buffer a 128 KiB stripe charged three times: 3 MiB in all.
        let limit = 2 << 20;
        let (make, used) = pool(limit, 64 << 20);
        let stage = staging_dir_for(&target, &new_run_id());
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), stage, 0, 0).unwrap();
        writer.set_memory_reservations(make);
        for round in 0..4 {
            for p in 0..8 {
                writer
                    .write_batch(&rows(p, round * 8 + p as u64 + 1))
                    .unwrap();
                assert!(used.load(Ordering::Acquire) <= limit);
            }
        }
        let outcome = writer.finish().unwrap();
        assert_eq!(used.load(Ordering::Acquire), 0);
        assert_eq!(outcome.rows_written, 4 * 8 * 8_192);
        assert!(
            outcome.staged_files.len() > 8,
            "pressure closes parts early"
        );
        let summary = commit_sink(&config, &schema, vec![outcome]).unwrap();
        assert_eq!(summary.rows_written, 4 * 8 * 8_192);
    }

    #[test]
    fn open_part_writer_relieves_pressure_when_headroom_is_below_goose_fixed_charge() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("table");
        let schema = schema();
        let mut config = SinkConfig::new(&target);
        config.format = SinkFormat::Iceberg;
        config.partition_by = vec!["p".into()];
        let config = config.with_iceberg_data_format(IcebergDataFormat::Goose);

        let (probe_make, _) = pool(64 << 20, 64 << 20);
        let fixed = GooseMemory::new(&probe_make, &schema).unwrap().fixed;
        // Leave strictly less than `fixed` bytes of headroom after partition 0 buffers one batch.
        let one_part_charge = fixed + 8_192 * 16 * GOOSE_STRIPE_ENCODE_COPIES;
        let limit = one_part_charge + fixed / 2;
        let (make, used) = pool(limit, 64 << 20);

        let stage = staging_dir_for(&target, &new_run_id());
        let mut writer =
            DriverSinkWriter::new(config.clone(), schema.clone(), stage.clone(), 0, 0).unwrap();
        writer.set_memory_reservations(make);

        writer.write_batch(&rows(0, 1)).unwrap();
        assert_eq!(used.load(Ordering::Acquire), one_part_charge);
        assert!(limit - used.load(Ordering::Acquire) < fixed);

        // Opening partition 1 must close partition 0 first rather than failing or leaking a file.
        writer.write_batch(&rows(1, 2)).unwrap();
        assert!(used.load(Ordering::Acquire) <= limit);

        let outcome = writer.finish().unwrap();
        assert_eq!(used.load(Ordering::Acquire), 0);
        assert_eq!(outcome.rows_written, 2 * 8_192);
        assert_eq!(outcome.staged_files.len(), 2);
        for staged in &outcome.staged_files {
            assert!(
                staged.bytes_written > 0,
                "no empty local part file should be created"
            );
        }

        let summary = commit_sink(&config, &schema, vec![outcome]).unwrap();
        assert_eq!(summary.rows_written, 2 * 8_192);
    }
}

mod iceberg_layout_tests {
    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::IoError;
    use goose_io::new_run_id;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_lakehouse::iceberg::metadata::IcebergDataFormat;
    use goose_lakehouse::sink::SinkWriteMode;
    use goose_lakehouse::test_utils::sink::IcebergLayoutKey;
    use goose_lakehouse::test_utils::sink::shared_iceberg_write_layout;

    fn key(run_id: &str) -> Option<IcebergLayoutKey> {
        Some(IcebergLayoutKey {
            run_id: run_id.to_owned(),
            target: "s3://fixture/table".to_owned(),
            write_mode: SinkWriteMode::Append,
            requested: None,
            temporal_columns: Default::default(),
            base_spec: None,
            schema: Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        })
    }

    #[test]
    fn drivers_of_one_run_resolve_the_iceberg_layout_once() {
        const DRIVERS: usize = 16;
        let host = goose_ir::GlobalContext::builder_from_host().build();
        let _main_host_guard = host.enter();
        let run_id = new_run_id();
        let resolutions = AtomicUsize::new(0);
        let start = Barrier::new(DRIVERS);
        let resolve = || {
            resolutions.fetch_add(1, Ordering::Relaxed);
            let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
            let ice =
                goose_lakehouse::test_utils::iceberg::writer::schema::iceberg_schema_for_write(
                    &schema,
                    &[1],
                )?;
            Ok((std::sync::Arc::new(ice), IcebergDataFormat::Goose))
        };
        std::thread::scope(|scope| {
            for _ in 0..DRIVERS {
                scope.spawn(|| {
                    let _host_guard = host.enter();
                    start.wait();
                    let layout = shared_iceberg_write_layout(key(&run_id), resolve).unwrap();
                    assert_eq!(layout.0.fields[0].id, 1);
                    assert_eq!(layout.1, IcebergDataFormat::Goose);
                });
            }
        });
        assert_eq!(resolutions.load(Ordering::Relaxed), 1);

        // A failed resolution is retried, and a writer without a run ID resolves its own.
        let failing = new_run_id();
        let fail = || Err(IoError::transport("fixture metadata unavailable").into());
        assert!(shared_iceberg_write_layout(key(&failing), fail).is_err());
        shared_iceberg_write_layout(key(&failing), resolve).unwrap();
        shared_iceberg_write_layout(key(&failing), resolve).unwrap();
        shared_iceberg_write_layout(None, resolve).unwrap();
        shared_iceberg_write_layout(key(""), resolve).unwrap();
        assert_eq!(resolutions.load(Ordering::Relaxed), 4);
    }
}

#[test]
fn typed_csv_and_iceberg_sink_configs_keep_custom_options_empty_and_roundtrip_json() {
    let csv_opts = goose_ir::CsvSinkOptions {
        delimiter: b'|',
        header: false,
        quote: b'\'',
    };
    let mut csv_spec = SinkSpec::new("/tmp/typed.csv", IrSinkFormat::Csv, IrSinkWriteMode::Append);
    csv_spec.options.csv = csv_opts;
    let csv_cfg = sink_spec_to_config(&csv_spec);
    assert_eq!(csv_cfg.csv, csv_opts);
    assert!(csv_cfg.custom_options.is_empty());
    let csv_json = serde_json::to_string(&csv_cfg).unwrap();
    let decoded_csv: SinkConfig = serde_json::from_str(&csv_json).unwrap();
    assert_eq!(decoded_csv.csv, csv_opts);
    assert!(decoded_csv.custom_options.is_empty());

    let mut invalid_csv_val: serde_json::Value = serde_json::from_str(&csv_json).unwrap();
    invalid_csv_val["csv"]["quote"] = serde_json::json!(b'|');
    assert!(serde_json::from_value::<SinkConfig>(invalid_csv_val).is_err());

    let mut ice_spec = SinkSpec::new(
        "/tmp/typed_ice",
        IrSinkFormat::Iceberg,
        IrSinkWriteMode::Overwrite,
    );
    ice_spec.options.iceberg_data_format = Some(goose_ir::IcebergDataFormat::Goose);
    let ice_cfg = sink_spec_to_config(&ice_spec);
    assert_eq!(
        ice_cfg.iceberg_data_format,
        Some(goose_ir::IcebergDataFormat::Goose)
    );
    assert!(ice_cfg.custom_options.is_empty());
    let ice_json = serde_json::to_string(&ice_cfg).unwrap();
    let decoded_ice: SinkConfig = serde_json::from_str(&ice_json).unwrap();
    assert_eq!(
        decoded_ice.iceberg_data_format,
        Some(goose_ir::IcebergDataFormat::Goose)
    );
    assert!(decoded_ice.custom_options.is_empty());

    let mut invalid_ice_val: serde_json::Value = serde_json::from_str(&ice_json).unwrap();
    invalid_ice_val["iceberg_data_format"] = serde_json::json!("orc");
    assert!(serde_json::from_value::<SinkConfig>(invalid_ice_val).is_err());
}
