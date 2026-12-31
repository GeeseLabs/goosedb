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
use std::sync::Arc;

use goose_format::file::GooseFileView;
use goose_format::fsst;
use goose_format::paged;
use goose_io::IoError;
use goose_io::ObjectStoreScanOptions;
use goose_io::credentials::StorageCredentials;
use goose_io::object_store::ObjectStore;
use goose_ir::Schema;
use goose_lakehouse::sink::SinkWriteMode;
use goose_lakehouse::test_utils::goose_db::GooseFragment;
use goose_vector::RowVector;
mod codec_tests;
mod format_bounds;
mod pages;
mod remote;
mod selective_scan;
mod skip_indexes;
mod stage;

use std::collections::BTreeMap;
use std::io::Cursor;
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_format::catalog::MergedColumnSummary;
use goose_format::catalog::SortKey;
use goose_format::catalog::SummaryBound;
use goose_format::catalog::WriteOptions;
use goose_format::file::DEFAULT_TAIL_READ_BYTES;
use goose_format::file::FILE_TRAILER_BYTES;
use goose_format::file::FILE_VERSION;
use goose_format::file::FileTrailer;
use goose_format::paged::PageCodec;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageIndex;
use goose_format::schema::GooseSchema;
use goose_format::stripe::BlockSpan;
use goose_format::stripe::ColumnChunkMeta;
use goose_format::test_utils::DATA_START;
use goose_format::test_utils::FOOTER_CODEC_LZ4;
use goose_format::test_utils::FOOTER_CODEC_NONE;
use goose_format::test_utils::GooseFileFooter;
use goose_format::test_utils::SUPPORTED_FILE_INCOMPAT_FEATURES;
use goose_format::test_utils::SUPPORTED_FILE_RO_COMPAT_FEATURES;
use goose_format::test_utils::StripeMeta;
use goose_format::test_utils::StripeOptions;
use goose_format::test_utils::StripeSizing;
use goose_io::ObjectStoreScanMode;
use goose_io::object_store::SimulatedObjectStore;
use goose_io::object_store::SimulatedObjectStoreConfig;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_lakehouse::goose_db::*;
use goose_lakehouse::goose_format::paged::PagedColumnMeta;
use goose_lakehouse::goose_format::test_utils::CodecChoice;
use goose_lakehouse::goose_format::test_utils::EncodingChoice;
use goose_lakehouse::sink::DriverSinkWriter;
use goose_lakehouse::sink::SinkConfig;
use goose_lakehouse::sink::SinkFormat;
use goose_lakehouse::sink::commit_sink;
use goose_lakehouse::sink::new_run_id;
use goose_lakehouse::sink::staging_dir_for;
use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
use goose_lakehouse::test_utils::goose_db::codec::decode_plain_bytes_owned;
use goose_lakehouse::test_utils::goose_db::codec::page_pruned_by_predicates;
use goose_lakehouse::test_utils::goose_db::codec::write_stripe;
use goose_lakehouse::test_utils::goose_db::codec::write_stripe_with_threads;
use goose_lakehouse::test_utils::goose_db::scan::GooseMorsel;
use goose_lakehouse::test_utils::goose_db::scan::SharedStripeMeta;
use goose_lakehouse::test_utils::goose_db::scan::check_coalesce_whole_col;
use goose_lakehouse::test_utils::goose_db::scan::slice_coalesced_paged_col;
use goose_lakehouse::test_utils::goose_db::*;
use goose_vector::GooseFrame;
use goose_vector::RuntimeFilter;
use goose_vector::ScanByteBudget;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

const READ_BATCH_ROWS: usize = 65_536;

fn batch(schema: &Schema, columns: &[Vec<ScalarValue>]) -> RowVector {
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(f, col)| Vector::from_scalars(&f.data_type, col).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

fn ints(values: &[i64]) -> RowVector {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    batch(
        &schema,
        &[values.iter().copied().map(ScalarValue::Int64).collect()],
    )
}

fn inspect(path: &Path) -> GooseFile {
    GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default()).unwrap()
}

fn write_single(path: &Path, schema: &Schema, batches: &[RowVector]) -> GooseWriteSummary {
    write_goose_file(
        path,
        schema,
        batches,
        GooseWriteOptions::default(),
        &[],
        SinkWriteMode::Overwrite,
    )
    .unwrap()
}

/// Writes each batch in `batches` as a separate stripe inside one immutable v3 `.goose` file.
fn write_multi_stripe(
    path: &Path,
    schema: &Schema,
    batches: &[RowVector],
    options: GooseWriteOptions,
) -> GooseWriteSummary {
    let mut writer = GooseFileWriter::create(path, schema, options).unwrap();
    for b in batches {
        writer.write_batch(b).unwrap();
        writer.flush_stripe().unwrap();
    }
    writer.finish().unwrap()
}

struct EditableFooter {
    schema: GooseSchema,
    stripes: Vec<StripeMeta>,
    column_summaries: Vec<MergedColumnSummary>,
    options: WriteOptions,
    metadata: BTreeMap<String, String>,
    sort_keys: Vec<SortKey>,
}

/// Rewrites the v3 footer and trailer of `path` while keeping its `[0 .. footer_offset)` data
/// bytes intact.
fn rewrite_v3_footer(path: &Path, edit: impl FnOnce(&mut EditableFooter)) {
    let file = inspect(path);
    let view = file.view();
    let data_end = view.trailer.footer_offset as usize;
    let raw = std::fs::read(path).unwrap();
    let stripes: Vec<StripeMeta> = (0..view.num_stripes())
        .map(|i| {
            goose_format::test_utils::stripe_to_owned_meta(view.stripe(i).unwrap(), &view.schema)
                .unwrap()
        })
        .collect();
    let mut state = EditableFooter {
        schema: view.schema.clone(),
        stripes,
        column_summaries: view.column_summaries.clone(),
        options: view.options.clone(),
        metadata: view.metadata.clone(),
        sort_keys: view.sort_keys.clone(),
    };
    edit(&mut state);
    let footer = GooseFileFooter::from_owned_stripes_with_schema(
        state.schema,
        &state.stripes,
        &state.column_summaries,
        state.options,
        state.metadata,
        state.sort_keys,
    )
    .unwrap();
    let (payload, codec, uncomp_len, crc) = footer.encode_payload().unwrap();
    let trailer = FileTrailer {
        footer_offset: data_end as u64,
        footer_comp_len: payload.len() as u32,
        footer_uncomp_len: uncomp_len,
        footer_crc32: crc,
        footer_codec: codec,
        version: FILE_VERSION,
        incompat_features: SUPPORTED_FILE_INCOMPAT_FEATURES,
        ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
    };
    let mut out = raw[..data_end].to_vec();
    out.extend_from_slice(&payload);
    out.extend_from_slice(&trailer.encode());
    std::fs::write(path, out).unwrap();
}

/// Replaces the uncompressed v3 footer of `path` with raw `rkyv` bytes and a freshly sealed
/// trailer.
fn rewrite_v3_raw_footer(path: &Path, raw_footer: &[u8]) {
    let file = inspect(path);
    let data_end = file.view().trailer.footer_offset as usize;
    let image = std::fs::read(path).unwrap();
    let trailer = FileTrailer {
        footer_offset: data_end as u64,
        footer_comp_len: raw_footer.len() as u32,
        footer_uncomp_len: raw_footer.len() as u32,
        footer_crc32: crc32fast::hash(raw_footer),
        footer_codec: FOOTER_CODEC_NONE,
        version: FILE_VERSION,
        incompat_features: SUPPORTED_FILE_INCOMPAT_FEATURES,
        ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
    };
    let mut out = image[..data_end].to_vec();
    out.extend_from_slice(raw_footer);
    out.extend_from_slice(&trailer.encode());
    std::fs::write(path, out).unwrap();
}

fn scan(source: &GooseTableSource) -> Vec<RowVector> {
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    morsels
        .iter()
        .flat_map(|m| source.read_morsel(m, READ_BATCH_ROWS).unwrap())
        .collect()
}

#[test]
fn opening_an_existing_file_is_lock_free_and_rejects_append() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("existing.goose");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    write_single(&path, &schema, &[]);
    let file = inspect(&path);
    assert_eq!(file.total_rows(), 0);
    assert_eq!(file.format_version(), FILE_VERSION);
    let err = GooseFile::write_batches(
        &path,
        &schema,
        &[ints(&[1])],
        GooseWriteOptions::default(),
        SinkWriteMode::Append,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
}

#[test]
fn all_types_nulls_and_empty_files() {
    let values = [
        ScalarValue::Boolean(true),
        ScalarValue::Int32(-3),
        ScalarValue::Int64(500_000_000_000),
        ScalarValue::Float32(-1.5),
        ScalarValue::Float64(3.25),
        ScalarValue::Utf8("long aligned UTF-8 🦀".into()),
        ScalarValue::Date32(5_124),
        ScalarValue::TimestampMicros(1_000_000_000_000),
        ScalarValue::Decimal128(-12_345, 8, 2),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":[2,null]}"#).unwrap()),
        ScalarValue::Null(DataType::Null),
    ];
    let schema = Schema::new(
        values
            .iter()
            .enumerate()
            .map(|(i, value)| Field::new(format!("v{i}"), value.data_type(), true))
            .collect(),
    );
    let columns: Vec<_> = values
        .iter()
        .map(|v| vec![v.clone(), ScalarValue::Null(v.data_type())])
        .collect();
    let data = batch(&schema, &columns);
    let dir = tempfile::tempdir().unwrap();
    let rows_path = dir.path().join("rows.goose");
    let empty_path = dir.path().join("empty.goose");
    write_single(&rows_path, &schema, std::slice::from_ref(&data));
    write_single(&empty_path, &schema, &[]);
    let rows_file = inspect(&rows_path);
    let empty_file = inspect(&empty_path);
    assert_eq!(rows_file.schema(), &schema);
    assert_eq!(empty_file.schema(), &schema);
    assert_eq!(scan(&rows_file.open_table("rows")), vec![data]);
    assert!(scan(&empty_file.open_table("empty")).is_empty());
}

#[test]
fn file_writer_replaces_an_existing_file_only_after_finish() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("atomic.goose");
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let write = |values: &[i64], finish: bool| {
        let mut writer =
            GooseFileWriter::create(&path, &schema, GooseWriteOptions::default()).unwrap();
        writer.write_batch(&ints(values)).unwrap();
        if finish {
            writer.finish().unwrap();
        }
    };
    let entries = || {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    };
    let rows = || scan(&inspect(&path).open_table("rows"));

    write(&[1, 2, 3], true);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(rows(), vec![ints(&[1, 2, 3])]);
    assert_eq!(entries(), ["atomic.goose"]);

    // A writer abandoned mid-write never touches the published file.
    write(&[7; 4096], false);
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(rows(), vec![ints(&[1, 2, 3])]);
    assert_eq!(entries(), ["atomic.goose"]);
    let missing = GooseSortKey {
        column: "missing".into(),
        descending: false,
        nulls_first: false,
    };
    assert!(
        GooseFileWriter::create_with_options(
            &path,
            &schema,
            GooseWriteOptions::default(),
            &[missing],
            SinkWriteMode::Overwrite,
        )
        .is_err()
    );
    assert_eq!(std::fs::read(&path).unwrap(), original);
    assert_eq!(entries(), ["atomic.goose"]);

    // ErrorIfExists refuses to overwrite an existing file.
    let conflict = GooseFileWriter::create_with_options(
        &path,
        &schema,
        GooseWriteOptions::default(),
        &[],
        SinkWriteMode::ErrorIfExists,
    )
    .err()
    .unwrap();
    assert_eq!(conflict.code, ErrorCode::CasConflict);

    // A finished writer replaces the file, and readers observe the new contents.
    write(&[4, 5], true);
    assert_eq!(rows(), vec![ints(&[4, 5])]);
    assert_eq!(entries(), ["atomic.goose"]);
}

#[test]
fn projected_remote_ranges_and_stage_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote.goose");
    let key = path.to_string_lossy();
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let batches: Vec<RowVector> = [1, 8]
        .into_iter()
        .map(|id| {
            batch(
                &schema,
                &[
                    vec![ScalarValue::Int64(id)],
                    vec![ScalarValue::Utf8("payload".repeat(10))],
                ],
            )
        })
        .collect();
    write_multi_stripe(&path, &schema, &batches, GooseWriteOptions::default());
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..Default::default()
    }));
    let file = GooseFile::open_with_store(&key, store.clone()).unwrap();
    let metrics = store.metrics().unwrap();
    assert_eq!(metrics.snapshot().get_requests, 1);
    let source = file.open_table("data");
    let filter = goose_ir::col("id").gt(Expr::Literal(ScalarValue::Int64(5)));
    let (morsels, plan) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&[0]),
            std::slice::from_ref(&filter),
            READ_BATCH_ROWS,
        ))
        .unwrap();
    assert_eq!((plan.total_files, plan.pruned_files), (2, 1));
    let before = metrics.snapshot();
    let output = source.read_morsel(&morsels[0], 1).unwrap();
    assert_eq!(output[0].get_row(0), vec![ScalarValue::Int64(8)]);
    let after = metrics.snapshot();
    assert_eq!(after.get_requests - before.get_requests, 1);
    let pgi_bytes = file
        .view()
        .stripe(1)
        .unwrap()
        .column(0)
        .unwrap()
        .page_index_bytes();
    assert_eq!(
        after.bytes_transferred - before.bytes_transferred,
        plan.bytes_scanned - pgi_bytes
    );

    let encoded = source.encode_stage_source(&[filter]).unwrap().unwrap();
    let reopened = goose_lakehouse::test_utils::stage_scan::decode_stage_source(
        "data",
        &schema,
        &encoded,
        vec![],
    )
    .unwrap();
    let (_, stats) = reopened
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    assert_eq!((stats.total_files, stats.pruned_files), (2, 1));
}

#[test]
fn immutable_v3_file_rejects_trailing_garbage_and_corrupt_trailer() {
    let context = goose_ir::GlobalContext::builder_from_host()
        .cgroup_memory_limit_bytes(None)
        .build();
    let _guard = context.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("immutable.goose");
    let first = ints(&[1, 2]);
    write_single(&path, &first.schema, std::slice::from_ref(&first));
    assert_eq!(scan(&inspect(&path).open_table("data")), vec![first]);

    // Trailing garbage invalidates the tail trailer immediately.
    let original = std::fs::read(&path).unwrap();
    let mut with_garbage = original.clone();
    with_garbage.extend_from_slice(b"partial write");
    std::fs::write(&path, &with_garbage).unwrap();
    let err = GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default())
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // Same-length in-place trailer corruption invalidates the local footer cache even when
    // filesystem mtime ticks do not advance.
    std::fs::write(&path, &original).unwrap();
    let _warmed = inspect(&path);
    let mut corrupt = original;
    let tail_pos = corrupt.len() - FILE_TRAILER_BYTES;
    corrupt[tail_pos] ^= 0xFF;
    std::fs::write(&path, &corrupt).unwrap();
    let err = GooseFile::open_location(&path.to_string_lossy(), StorageCredentials::default())
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn directory_dataset_sink_commits_and_appends_multiple_goose_parts() {
    let dir = tempfile::tempdir().unwrap();
    let dataset = dir.path().join("dataset");
    let first = ints(&[1, 2]);
    let second = ints(&[3, 4]);
    let mut config = SinkConfig::new(&dataset);
    config.format = SinkFormat::Goose;
    config.write_mode = SinkWriteMode::Overwrite;
    let staging = staging_dir_for(&dataset, &new_run_id());
    let mut one =
        DriverSinkWriter::new(config.clone(), (*first.schema).clone(), &staging, 0, 0).unwrap();
    let mut two =
        DriverSinkWriter::new(config.clone(), (*first.schema).clone(), &staging, 1, 0).unwrap();
    one.write_batch(&first).unwrap();
    two.write_batch(&second).unwrap();
    let summary = commit_sink(
        &config,
        &first.schema,
        vec![two.finish().unwrap(), one.finish().unwrap()],
    )
    .unwrap();
    assert_eq!(summary.rows_written, 4);
    assert_eq!(summary.files_written, 2);

    // Appending into the same directory adds a third `part-*.goose` file.
    let third = ints(&[5, 6]);
    config.write_mode = SinkWriteMode::Append;
    let staging2 = staging_dir_for(&dataset, &new_run_id());
    let mut three =
        DriverSinkWriter::new(config.clone(), (*third.schema).clone(), &staging2, 0, 0).unwrap();
    three.write_batch(&third).unwrap();
    let summary2 = commit_sink(&config, &third.schema, vec![three.finish().unwrap()]).unwrap();
    assert_eq!(summary2.rows_written, 2);

    let mut files: Vec<String> = std::fs::read_dir(&dataset)
        .unwrap()
        .map(|e| e.unwrap().path().to_string_lossy().into_owned())
        .filter(|p| p.ends_with(".goose"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 3);
    let source =
        GooseTableSource::open_locations("dataset", files, StorageCredentials::default()).unwrap();
    let mut got: Vec<i64> = scanned_rows(&source)
        .into_iter()
        .map(|row| match row[0] {
            ScalarValue::Int64(v) => v,
            _ => panic!("expected int64"),
        })
        .collect();
    got.sort();
    assert_eq!(got, vec![1, 2, 3, 4, 5, 6]);
}

#[test]
fn nan_is_not_a_zone_map_bound() {
    let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
    let values = batch(
        &schema,
        &[vec![
            ScalarValue::Float64(2.0),
            ScalarValue::Float64(f64::NAN),
        ]],
    );
    let mut out = Cursor::new(Vec::new());
    out.set_position(DATA_START);
    let (stripe, _) = write_stripe(&mut out, &schema, &values, &StripeOptions::default()).unwrap();
    assert!(stripe.columns[0].min.is_none());
    assert!(stripe.columns[0].max.is_none());
}

/// Reads and decodes the `PGI1` page index of one column chunk from a local file.
fn read_page_index(path: &Path, chunk: &ColumnChunkMeta) -> PageIndex {
    let bytes = std::fs::read(path).unwrap();
    let span = chunk.paged.page_index;
    let start = span.offset as usize;
    let raw = &bytes[start..start + span.compressed_len as usize];
    span.verify(raw).unwrap();
    PageIndex::decode(raw, chunk.paged.page_count, chunk.paged.data_len).unwrap()
}

/// Writes `data` as one `.goose` file with per-column `(encoding, compression)` options.
fn write_with_options(
    path: &Path,
    data: &RowVector,
    columns: &[(&str, Option<&str>, Option<&str>)],
) -> GooseFile {
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &data.schema,
        &GooseWriteOptions {
            column_options: columns
                .iter()
                .map(|(name, encoding, compression)| {
                    (
                        (*name).to_owned(),
                        GooseColumnWriteOptions {
                            encoding: encoding.map(str::to_owned),
                            compression: compression.map(str::to_owned),
                        },
                    )
                })
                .collect(),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(data).unwrap();
    std::fs::write(path, fragment.finish().unwrap().0.into_inner()).unwrap();
    inspect(path)
}

/// Every row of `file`, in order.
fn table_rows(file: &GooseFile) -> Vec<Vec<ScalarValue>> {
    scan(&file.open_table("data"))
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            (0..batch.num_rows)
                .map(|row| batch.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn rows_of(data: &RowVector) -> Vec<Vec<ScalarValue>> {
    (0..data.num_rows).map(|row| data.get_row(row)).collect()
}

fn first_chunk(file: &GooseFile, column: usize) -> ColumnChunkMeta {
    file.view()
        .stripe(0)
        .unwrap()
        .column(column)
        .unwrap()
        .to_owned_meta()
        .unwrap()
}

#[test]
fn explicit_codecs_write_paged_pages_and_check_page_crc() {
    for (name, codec) in [
        ("uncompressed", PageCodec::None),
        ("lz4", PageCodec::Lz4),
        ("snappy", PageCodec::Snappy),
        ("zstd(1)", PageCodec::Zstd),
        ("zstd", PageCodec::Zstd),
        ("zstd(22)", PageCodec::Zstd),
    ] {
        for encoding in ["plain", "byte_stream_split"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("codec.goose");
            let data = ints(&(0..16384).map(|n| n / 8).collect::<Vec<_>>());
            let db = write_with_options(&path, &data, &[("id", Some(encoding), Some(name))]);
            let chunk = first_chunk(&db, 0);
            let index = read_page_index(&path, &chunk);
            let expected_encoding = match encoding {
                "plain" => PageEncoding::Plain,
                _ => PageEncoding::ByteStreamSplit,
            };
            assert_eq!(index.pages.len(), 4, "{name} {encoding}");
            for page in &index.pages {
                assert_eq!(page.encoding(), expected_encoding, "{name} {encoding}");
                assert_eq!(page.codec(), codec, "{name} {encoding}");
            }
            assert_eq!(table_rows(&db), rows_of(&data));

            let mut bytes = std::fs::read(&path).unwrap();
            bytes[chunk.paged.data_offset as usize] ^= 0x80;
            std::fs::write(&path, bytes).unwrap();
            let corrupted = inspect(&path).open_table("data");
            let (morsels, _) = corrupted
                .plan_morsels(goose_vector::ScanPlanRequest::new(
                    None,
                    &[],
                    READ_BATCH_ROWS,
                ))
                .unwrap();
            let err = corrupted
                .read_morsel(&morsels[0], READ_BATCH_ROWS)
                .unwrap_err();
            assert_eq!(err.code, goose_ir::ErrorCode::DataCorruption);
            assert!(err.message.contains("page checksum"), "{}", err.message);
        }
    }
    for name in ["gzip", "zstd(0)", "zstd(23)", "zstd(-1)", "zstd(2.5)"] {
        let err = CodecChoice::parse(Some(name)).err().unwrap();
        assert_eq!(err.kind, goose_format::FormatErrorKind::InvalidInput);
    }
}

#[test]
fn zstd_level_reaches_page_compressor() {
    let dir = tempfile::tempdir().unwrap();
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let text: Vec<ScalarValue> = (0..8192)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            ScalarValue::Utf8(format!("goose-{:x}-row", state % 50_000))
        })
        .collect();
    let data = one_column(DataType::Utf8, text);
    let sizes: Vec<u64> = ["zstd(1)", "zstd(19)"]
        .into_iter()
        .map(|codec| {
            let path = dir.path().join(format!("{codec}.goose"));
            let db = write_with_options(&path, &data, &[("v", Some("plain"), Some(codec))]);
            let chunk = first_chunk(&db, 0);
            assert!(
                read_page_index(&path, &chunk)
                    .pages
                    .iter()
                    .all(|page| page.codec() == PageCodec::Zstd)
            );
            assert_eq!(table_rows(&db), rows_of(&data));
            chunk.paged.data_len
        })
        .collect();
    assert_ne!(sizes[0], sizes[1], "zstd levels must change the page bytes");
}

fn one_column(ty: DataType, data: Vec<ScalarValue>) -> RowVector {
    let schema = Schema::new(vec![Field::new("v", ty, true)]);
    batch(&schema, &[data])
}

fn mount_frame(payload: &[u8]) -> RowVector {
    GooseFrame::mount_slab(goose_vector::AlignedSlab::from_slice(payload)).unwrap()
}

#[test]
fn wide_timestamps_and_high_cardinality_hll_stats_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let limit = i64::MAX / 1_000;
    let wide_lo = -limit - 5_000_000;
    let wide_hi = limit + 5_000_000;
    let ts_data = one_column(
        DataType::TimestampMicros,
        vec![
            ScalarValue::TimestampMicros(wide_hi),
            ScalarValue::Null(DataType::TimestampMicros),
            ScalarValue::TimestampMicros(wide_lo),
            ScalarValue::TimestampMicros(0),
        ],
    );
    let ts_path = dir.path().join("wide_ts.goose");
    let db = write_with_options(&ts_path, &ts_data, &[("v", Some("auto"), None)]);
    let chunk = first_chunk(&db, 0);
    assert_eq!(
        chunk.paged.physical_type,
        goose_format::schema::PhysicalType::Int128
    );
    assert_eq!(
        chunk.min.clone().zip(chunk.max.clone()),
        Some((
            goose_format::schema::FormatScalar::TimestampMicros(wide_lo),
            goose_format::schema::FormatScalar::TimestampMicros(wide_hi),
        ))
    );
    let got = RowVector::concat(ts_data.schema.clone(), &scan(&db.open_table("data"))).unwrap();
    for row in 0..ts_data.num_rows {
        assert_eq!(got.get_row(row), ts_data.get_row(row));
    }

    // Regression guard: multi-stripe high-cardinality (> 4,096 distinct) columns retain HLL NDV
    // estimates instead of dropping HLL at the old 4,096 threshold.
    let n_rows = 40_000usize;
    let n_distinct = 10_000usize;
    let vals: Vec<ScalarValue> = (0..n_rows)
        .map(|i| ScalarValue::Utf8(format!("user_{:05}", i % n_distinct)))
        .collect();
    let hll_data = one_column(DataType::Utf8, vals);
    let hll_path = dir.path().join("hll_gt_4096.goose");
    let mut frag = GooseFragment::new(
        Cursor::new(Vec::new()),
        &hll_data.schema,
        &GooseWriteOptions {
            stripe_rows: Some(20_000),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    frag.write_batch(&hll_data).unwrap();
    std::fs::write(&hll_path, frag.finish().unwrap().0.into_inner()).unwrap();
    let hll_db = inspect(&hll_path);
    let table = hll_db.open_table("data");
    let stats = table.column_stats("v").expect("column stats");
    match stats.distinct_count {
        Some(goose_ir::stats::Estimate::Capped { point, .. }) => {
            assert!(
                (7_500..=12_500).contains(&point),
                "expected HLL NDV estimate near 10,000, got {point}"
            );
        }
        other => panic!("expected Capped HLL estimate for >4,096 NDV column, got {other:?}"),
    }
}

#[test]
fn integer_encodings_only_accept_int64_backed_types() {
    for (ty, accepted) in [
        (
            DataType::Int32,
            ["for", "delta", "rle", "byte_stream_split"].as_slice(),
        ),
        (
            DataType::Decimal(12, 2),
            &["for", "delta", "rle", "byte_stream_split"],
        ),
        (DataType::UInt64, &["for", "byte_stream_split"]),
        (DataType::Float32, &["byte_stream_split"]),
        (DataType::Decimal(38, 4), &["byte_stream_split"]),
        (DataType::Utf8, &[]),
        (DataType::Binary, &[]),
        (DataType::Boolean, &[]),
    ] {
        for name in ["for", "delta", "rle", "byte_stream_split"] {
            let options = GooseWriteOptions {
                column_options: [(
                    "v".into(),
                    GooseColumnWriteOptions {
                        encoding: Some(name.into()),
                        compression: None,
                    },
                )]
                .into(),
                ..GooseWriteOptions::default()
            };
            let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
            let result = options.validate_for_schema(&schema);
            assert_eq!(result.is_ok(), accepted.contains(&name), "{ty} {name}");
            if let Err(err) = result {
                assert_eq!(err.code, goose_ir::ErrorCode::InvalidSql);
            }
        }
    }
}

#[test]
fn explicit_integer_encodings_write_their_page_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let values: Vec<i64> = (0..8192).map(|n| -1_000_000_000 - (n % 700) * 3).collect();
    let data = ints(&values);
    for (name, expected) in [
        ("for", PageEncoding::ForBitPack),
        ("delta", PageEncoding::DeltaBitPack),
        ("rle", PageEncoding::Rle),
        ("byte_stream_split", PageEncoding::ByteStreamSplit),
        ("plain", PageEncoding::Plain),
        ("dictionary", PageEncoding::DictBitPack),
    ] {
        let path = dir.path().join(format!("{name}.goose"));
        let db = write_with_options(&path, &data, &[("id", Some(name), None)]);
        let index = read_page_index(&path, &first_chunk(&db, 0));
        assert!(
            index.pages.iter().all(|page| page.encoding() == expected),
            "{name}: {:?}",
            index.pages.iter().map(|p| p.encoding()).collect::<Vec<_>>()
        );
        assert_eq!(table_rows(&db), rows_of(&data));
    }
}

#[test]
fn nested_variant_column_frame_reads_only_complete_payloads() {
    let value =
        goose_ir::variant::parse_json(r#"{"city":["Zürich",null],"values":[1,2]}"#).unwrap();
    let batch = one_column(DataType::Variant, vec![ScalarValue::Variant(value); 3]);
    let raw = GooseFrame::encode_batch(&batch);
    assert_eq!(mount_frame(&raw), batch);
    for size in 0..raw.len() {
        let partial = goose_vector::AlignedSlab::from_slice(&raw[..size]);
        assert_eq!(
            GooseFrame::mount_slab(partial).unwrap_err().code,
            goose_ir::ErrorCode::DataCorruption
        );
    }
}

/// Writes a two-column table whose `flag` pages follow `pages` (one entry per 4,096-row page:
/// `Some(values)` cycles the values with every 7th row NULL, `None` is an all-NULL page).
fn dict_mask_table(path: &Path, pages: &[Option<&[&str]>]) -> (GooseFile, usize) {
    let schema = Schema::new(vec![
        Field::new("flag", DataType::Utf8, true),
        Field::new("id", DataType::Int64, false),
    ]);
    let mut flags = Vec::new();
    let mut nulls = 0;
    for page in pages {
        for row in 0..paged::PAGE_ROWS {
            match page {
                Some(values) if values.len() == 1 || row % 7 != 0 => {
                    flags.push(ScalarValue::Utf8(values[row % values.len()].into()));
                }
                _ => {
                    nulls += 1;
                    flags.push(ScalarValue::Null(DataType::Utf8));
                }
            }
        }
    }
    let ids = (0..flags.len() as i64).map(ScalarValue::Int64).collect();
    let data = batch(&schema, &[flags, ids]);
    (write_with_options(path, &data, &[]), nulls)
}

fn flag_column() -> Expr {
    Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "flag".into(),
        data_type: DataType::Utf8,
    }
}

fn like(pattern: &str) -> Expr {
    Expr::ScalarFunction {
        func: goose_ir::ScalarFunc::Like,
        args: vec![
            flag_column(),
            Expr::Literal(ScalarValue::Utf8(pattern.into())),
        ],
        data_type: DataType::Boolean,
    }
}

/// Scans `filter` over a remote reader and returns `(active rows, NULL flags among them,
/// bytes fetched, pruned pages)`.
fn remote_dict_scan(path: &Path, filter: Expr) -> (usize, usize, u64, u64) {
    let store = Arc::new(SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 0.0,
        ttfb_jitter_ms: 0.0,
        per_stream_mb_s: 0.0,
        total_bandwidth_mb_s: 0.0,
        ..Default::default()
    }));
    let file = GooseFile::open_with_store(&path.to_string_lossy(), store.clone()).unwrap();
    // Serial reads keep speculative cross-stripe prefetch out of the measured requests.
    let source = file
        .open_table("data")
        .with_scan_options(goose_io::ObjectStoreScanOptions {
            mode: goose_io::ObjectStoreScanMode::NaiveSerial,
            ..Default::default()
        });
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            std::slice::from_ref(&filter),
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let metrics = store.metrics().unwrap();
    let before = metrics.snapshot();
    let (mut rows, mut null_rows) = (0, 0);
    for morsel in &morsels {
        for batch in source.read_morsel(morsel, READ_BATCH_ROWS).unwrap() {
            let batch = batch.compact();
            rows += batch.num_rows;
            null_rows += (0..batch.num_rows)
                .filter(|&r| batch.column(0).is_null(r))
                .count();
        }
    }
    let fetched = metrics.snapshot().bytes_transferred - before.bytes_transferred;
    (rows, null_rows, fetched, source.scan_metrics().pruned_pages)
}

#[test]
fn all_false_dictionary_mask_skips_every_data_page() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dict.goose");
    let cycle: &[&str] = &["AIR", "RAIL", "SHIP"];
    let (db, nulls) = dict_mask_table(&path, &[Some(cycle); 4]);
    let flag = first_chunk(&db, 0);
    let index = read_page_index(&path, &flag);
    assert!(
        index
            .pages
            .iter()
            .all(|p| p.encoding() == PageEncoding::DictBitPack)
    );
    let dict = flag.paged.dict.expect("dictionary sidecar");
    let mask = flag.page_dict_mask.expect("page dict mask");

    // No dictionary value matches, so only the dictionary and page-dict bitmap of `flag` are read
    // (`PGI1` is already served from the initial 64 KiB tail open; zero data pages and zero bytes
    // from adjacent unprojected columns).
    let (rows, _, fetched, pruned) = remote_dict_scan(&path, like("%X%"));
    assert_eq!((rows, pruned), (0, 4));
    assert_eq!(
        fetched,
        u64::from(dict.compressed_len) + u64::from(mask.compressed_len)
    );

    // Predicates that can select NULL rows never use the mask.
    let (rows, null_rows, _, _) = remote_dict_scan(&path, goose_ir::is_null(flag_column()));
    assert_eq!((rows, null_rows), (nulls, nulls));
    let not_distinct_null = Expr::BinaryExpr {
        left: Box::new(flag_column()),
        op: goose_ir::BinaryOp::IsNotDistinctFrom,
        right: Box::new(Expr::Literal(ScalarValue::Null(DataType::Utf8))),
        data_type: DataType::Boolean,
    };
    let (_, null_rows, _, _) = remote_dict_scan(&path, not_distinct_null);
    assert_eq!(null_rows, nulls);
    let air = (0..paged::PAGE_ROWS)
        .filter(|row| row % 7 != 0 && row % 3 == 0)
        .count();
    let (rows, _, _, _) = remote_dict_scan(&path, like("%IR"));
    assert_eq!(rows, 4 * air);
}

#[test]
fn all_false_dictionary_mask_keeps_non_dictionary_pages() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed.goose");
    let cycle: &[&str] = &["AIR", "RAIL", "SHIP"];
    let (db, nulls) = dict_mask_table(&path, &[Some(&["SHIP"]), Some(cycle), None, Some(cycle)]);
    let flag = first_chunk(&db, 0);
    let index = read_page_index(&path, &flag);
    let encodings: Vec<_> = index.pages.iter().map(|p| p.encoding()).collect();
    assert_eq!(
        encodings,
        [
            PageEncoding::Constant,
            PageEncoding::DictBitPack,
            PageEncoding::Constant,
            PageEncoding::DictBitPack
        ]
    );
    assert_eq!(index.pages[2].null_count, index.pages[2].num_rows);

    // The constant page is read and evaluated; the dictionary and all-NULL pages are skipped, and
    // `PGI1` is served from the initial 64 KiB tail open.
    let (rows, _, fetched, pruned) = remote_dict_scan(&path, like("%X%"));
    assert_eq!((rows, pruned), (0, 3));
    let meta = u64::from(flag.paged.dict.unwrap().compressed_len)
        + u64::from(flag.page_dict_mask.unwrap().compressed_len);
    assert_eq!(fetched, meta + u64::from(index.pages[0].compressed_len));

    let (rows, _, _, _) = remote_dict_scan(&path, like("SH%"));
    assert!(rows > paged::PAGE_ROWS);
    let (rows, null_rows, _, _) = remote_dict_scan(&path, goose_ir::is_null(flag_column()));
    assert_eq!((rows, null_rows), (nulls, nulls));
}

#[test]
fn compact_encodings_charge_logical_bytes_before_decode() {
    for name in ["rle", "for", "plain"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("budget.goose");
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let vector = Vector::new_constant(ScalarValue::Int64(42), 40_000);
        let data = RowVector::new(schema.clone(), vec![vector]).unwrap();
        let mut fragment = GooseFragment::new(
            Cursor::new(Vec::new()),
            &schema,
            &GooseWriteOptions {
                column_options: [(
                    "id".into(),
                    GooseColumnWriteOptions {
                        encoding: Some(name.into()),
                        ..Default::default()
                    },
                )]
                .into(),
                compression: Some("lz4".into()),
                ..GooseWriteOptions::default()
            },
        )
        .unwrap();
        fragment.write_batch(&data).unwrap();
        std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();

        let db = inspect(&path);
        let chunk = db.view().stripe(0).unwrap().column(0).unwrap();
        assert!(
            chunk.uncompressed_len() < 4096,
            "{name}: {}",
            chunk.uncompressed_len()
        );
        assert_eq!(chunk.logical_bytes(), 320_000);
        let src = db.open_table("data");
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                None,
                &[],
                READ_BATCH_ROWS,
            ))
            .unwrap();
        assert!(
            src.read_morsel_streaming(&morsels[0], READ_BATCH_ROWS, 4096, &mut |_| panic!(
                "over budget"
            ))
            .is_err()
        );
        let budget = ScanByteBudget::new(Some(4096));
        let _scope = budget.enter();
        let err = src.read_morsel(&morsels[0], READ_BATCH_ROWS).unwrap_err();
        assert!(err.message.contains("max_scan_bytes"));
    }

    // Multi-page stripe whose total logical bytes exceed `max_window_bytes` must still stream
    // cleanly when each decoded page fits within the window.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("multi_page_window.goose");
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let rows = 16_384usize; // 4 pages of 4,096 rows = 131,072 logical bytes, 32,768 B/page
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&(0..rows as i64).collect::<Vec<_>>()),
            nulls: None,
        })],
    )
    .unwrap();
    write_single(&path, &schema, std::slice::from_ref(&batch));
    let db = inspect(&path);
    let src = db.open_table("t");
    let (morsels, _) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    let mut streamed_rows = 0usize;
    src.read_morsel_streaming(&morsels[0], READ_BATCH_ROWS, 65_536, &mut |b| {
        streamed_rows += b.active_rows();
        Ok(true)
    })
    .unwrap();
    assert_eq!(streamed_rows, rows);
}

#[test]
fn adaptive_stripes_use_payload_size_and_preserve_exact_row_counts() {
    let dir = tempfile::tempdir().unwrap();
    let make_const = |ty: DataType, value, rows| {
        let schema = Arc::new(Schema::new(vec![Field::new("v", ty, false)]));
        RowVector::new(schema, vec![Vector::new_constant(value, rows)]).unwrap()
    };
    let stripe_rows = |name: &str, data: &RowVector| {
        let path = dir.path().join(format!("{name}.goose"));
        write_single(&path, &data.schema, std::slice::from_ref(data));
        let file = inspect(&path);
        let view = file.view();
        (0..view.num_stripes())
            .map(|i| view.stripe(i).unwrap().num_rows())
            .collect::<Vec<_>>()
    };
    // Narrow rows stay far below the byte targets, so only the row ceiling closes a stripe.
    let narrow = make_const(DataType::Int32, ScalarValue::Int32(4), 2 * 1_048_576 + 9);
    let wide = make_const(DataType::Utf8, ScalarValue::Utf8("a".repeat(8192)), 6000);
    let huge = make_const(DataType::Utf8, ScalarValue::Utf8("b".repeat(1 << 20)), 70);
    let value = goose_ir::variant::parse_json(&format!("\"{}\"", "c".repeat(8192))).unwrap();
    let variant = make_const(DataType::Variant, ScalarValue::Variant(value), 6000);
    assert_eq!(stripe_rows("narrow", &narrow), [1_048_576, 1_048_576, 9]);
    assert_eq!(stripe_rows("wide", &wide), [2048, 2048, 1904]);
    assert_eq!(stripe_rows("huge", &huge), [63, 7]);
    assert_eq!(stripe_rows("variant", &variant), [2048, 2048, 1904]);

    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &narrow.schema,
        &GooseWriteOptions {
            stripe_rows: Some(100_000),
            ..GooseWriteOptions::default()
        },
    )
    .unwrap();
    fragment.write_batch(&narrow.slice(0, 150_000)).unwrap();
    fragment
        .write_batch(&narrow.slice(150_000, 112_153))
        .unwrap();
    let path = dir.path().join("exact.goose");
    std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();
    let file = inspect(&path);
    let view = file.view();
    let rows: Vec<_> = (0..view.num_stripes())
        .map(|i| view.stripe(i).unwrap().num_rows())
        .collect();
    assert_eq!(rows, [100_000, 100_000, 62_153]);
    assert!(
        StripeSizing::default()
            .with_exact_rows(Some(1_048_577))
            .is_err()
    );
}

#[test]
fn native_types_round_trip_in_goose_encodings() {
    let binary = |byte| ScalarValue::Binary(vec![byte; 17]);
    let cases = [
        (
            DataType::Int8,
            ScalarValue::Int8(-128),
            ScalarValue::Int8(127),
        ),
        (
            DataType::Int16,
            ScalarValue::Int16(-32_768),
            ScalarValue::Int16(32_767),
        ),
        (
            DataType::UInt8,
            ScalarValue::UInt8(0),
            ScalarValue::UInt8(u8::MAX),
        ),
        (
            DataType::UInt16,
            ScalarValue::UInt16(0),
            ScalarValue::UInt16(u16::MAX),
        ),
        (
            DataType::UInt32,
            ScalarValue::UInt32(0),
            ScalarValue::UInt32(u32::MAX),
        ),
        (
            DataType::UInt64,
            ScalarValue::UInt64(u64::MAX - 100),
            ScalarValue::UInt64(u64::MAX),
        ),
        (DataType::Binary, binary(255), binary(128)),
    ];
    let dir = tempfile::tempdir().unwrap();
    for (ty, min, max) in cases {
        let schema = Schema::new(vec![Field::new("v", ty.clone(), true)]);
        let mut values = vec![min; 96];
        values.extend(vec![ScalarValue::Null(ty.clone()); 64]);
        values.extend(vec![max; 96]);
        let expected = batch(&schema, &[values]);
        let encodings = [
            "plain",
            "dictionary",
            "rle",
            "for",
            "delta",
            "byte_stream_split",
        ]
        .into_iter()
        .filter(|name| {
            let field = goose_lakehouse::test_utils::goose_db::codec::goose_field_from_ir(
                1,
                &Field::new("v", ty.clone(), true),
            );
            EncodingChoice::parse(Some(name))
                .unwrap()
                .compatible(&field)
        });
        for encoding in encodings {
            let mut fragment = GooseFragment::new(
                Cursor::new(Vec::new()),
                &schema,
                &GooseWriteOptions {
                    column_options: [(
                        "v".into(),
                        GooseColumnWriteOptions {
                            encoding: Some(encoding.into()),
                            ..Default::default()
                        },
                    )]
                    .into(),
                    ..Default::default()
                },
            )
            .unwrap();
            fragment.write_batch(&expected).unwrap();
            let path = dir.path().join("encoded.goose");
            std::fs::write(&path, fragment.finish().unwrap().0.into_inner()).unwrap();
            let src = inspect(&path).open_table("data");
            assert_eq!(src.schema(), &schema);
            let (morsels, _) = src
                .plan_morsels(goose_vector::ScanPlanRequest::new(
                    None,
                    &[],
                    READ_BATCH_ROWS,
                ))
                .unwrap();
            let actual = src.read_morsel(&morsels[0], READ_BATCH_ROWS).unwrap();
            for row in 0..expected.num_rows {
                assert_eq!(
                    actual[0].get_row(row),
                    expected.get_row(row),
                    "{ty} {encoding} row {row}"
                );
            }
        }
    }
}

fn compat_corpus_schema_and_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k32", DataType::Int32, true),
        Field::new("d", DataType::Date32, false),
        Field::new("amt", DataType::Decimal(12, 2), true),
        Field::new("score", DataType::Float64, true),
        Field::new("flag", DataType::Boolean, false),
        Field::new("label", DataType::Utf8, true),
        Field::new("raw", DataType::Binary, true),
    ]);
    let n = 64usize;
    let id = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let k32 = (0..n)
        .map(|i| {
            if i % 7 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i as i32) * 3 - 50)
            }
        })
        .collect();
    let d = (0..n)
        .map(|i| ScalarValue::Date32(19_000 + i as i32))
        .collect();
    let amt = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                ScalarValue::Null(DataType::Decimal(12, 2))
            } else {
                ScalarValue::Decimal128((i as i128) * 125 - 1000, 12, 2)
            }
        })
        .collect();
    let score = (0..n)
        .map(|i| {
            if i % 9 == 0 {
                ScalarValue::Null(DataType::Float64)
            } else {
                ScalarValue::Float64((i as f64) * 0.5 - 10.0)
            }
        })
        .collect();
    let flag = (0..n).map(|i| ScalarValue::Boolean(i % 2 == 0)).collect();
    let label = (0..n)
        .map(|i| {
            if i % 13 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8(format!("k{i}"))
            } else {
                ScalarValue::Utf8(format!("https://service.goose.internal/v2/items/{i:06}"))
            }
        })
        .collect();
    let raw = (0..n)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Binary)
            } else {
                ScalarValue::Binary(vec![(i as u8), (i.wrapping_mul(7)) as u8, 0xAB, 0xCD])
            }
        })
        .collect();
    let data = batch(&schema, &[id, k32, d, amt, score, flag, label, raw]);
    (schema, data)
}

fn scanned_rows(source: &GooseTableSource) -> Vec<Vec<ScalarValue>> {
    scan(source)
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|row| dense.get_row(row))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Scans `filters` and returns the selected values of output column `col` and the plan stats.
fn scan_values(
    src: &GooseTableSource,
    filters: &[Expr],
    col: usize,
) -> (Vec<ScalarValue>, ScanPlanStats) {
    let (morsels, stats) = src
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, filters, 4096))
        .unwrap();
    let mut out = Vec::new();
    for b in morsels
        .iter()
        .flat_map(|m| src.read_morsel(m, 4096).unwrap())
    {
        for r in 0..b.num_rows {
            if b.selection.as_ref().is_none_or(|s| s.is_selected(r)) {
                out.push(b.column(col).get_scalar(r));
            }
        }
    }
    (out, stats)
}

fn utf8_lit(s: &str) -> Expr {
    Expr::Literal(ScalarValue::Utf8(s.into()))
}

#[test]
fn parallel_stripe_encoding_matches_sequential_bytes_and_round_trips() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int32, true),
        Field::new("day", DataType::Date32, false),
        Field::new("price", DataType::Decimal(12, 2), false),
        Field::new("name", DataType::Utf8, true),
        Field::new("cat", DataType::Utf8, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("score", DataType::Float64, false),
    ]);
    let rows = 20_000i64;
    let columns: Vec<Vec<ScalarValue>> = vec![
        (0..rows).map(ScalarValue::Int64).collect(),
        (0..rows)
            .map(|i| {
                if i % 13 == 0 {
                    ScalarValue::Null(DataType::Int32)
                } else {
                    ScalarValue::Int32((i * 7_919 % 100_003) as i32)
                }
            })
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Date32(9_000 + (i / 10) as i32))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Decimal128(i128::from(i * 37 % 1_000_000), 12, 2))
            .collect(),
        (0..rows)
            .map(|i| {
                if i % 17 == 0 {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("customer-{:09}", i * 31 % 50_000))
                }
            })
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Utf8(["AIR", "RAIL", "SHIP", "TRUCK"][(i % 4) as usize].into()))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Boolean(i % 3 == 0))
            .collect(),
        (0..rows)
            .map(|i| ScalarValue::Float64(i as f64 * 0.25))
            .collect(),
    ];
    let data = batch(&schema, &columns);
    let options = StripeOptions::default();
    let encode = |schema: &Schema, threads: usize| {
        let mut out = Cursor::new(Vec::new());
        out.seek(SeekFrom::Start(DATA_START)).unwrap();
        write_stripe_with_threads(&mut out, schema, &data, &options, threads).map(|(meta, hlls)| {
            let hlls: Vec<_> = hlls.into_iter().map(|h| h.map(|h| h.regs)).collect();
            (out.into_inner(), format!("{meta:?}"), hlls)
        })
    };
    let sequential = encode(&schema, 1).unwrap();
    assert!(sequential.1.contains("bloom: Some"));
    for threads in [2, 3, 8, 64] {
        assert!(encode(&schema, threads).unwrap() == sequential, "{threads}");
    }

    // The first failing column in column order reports the error.
    let mut bad = schema.clone();
    bad.fields[2].data_type = DataType::Int64;
    bad.fields[6].data_type = DataType::Int64;
    let message = |threads| encode(&bad, threads).unwrap_err().message.clone();
    let expected = message(1);
    assert!(expected.contains("'day'"), "{expected}");
    for threads in [2, 8] {
        assert_eq!(message(threads), expected);
    }

    // Stripes encoded on four threads read back every row.
    let ctx = goose_ir::GlobalContext::builder_from_host()
        .parallelism(4)
        .build();
    let _guard = ctx.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("parallel.goose");
    let options = GooseWriteOptions {
        stripe_rows: Some(8_192),
        ..GooseWriteOptions::default()
    };
    let mut writer = GooseFileWriter::create(&path, &schema, options).unwrap();
    for start in (0..rows as usize).step_by(5_000) {
        let len = 5_000.min(rows as usize - start);
        writer.write_batch(&data.slice(start, len)).unwrap();
    }
    writer.finish().unwrap();
    let file = inspect(&path);
    assert_eq!(file.view().num_stripes(), 3);
    let expected: Vec<Vec<ScalarValue>> = (0..data.num_rows).map(|r| data.get_row(r)).collect();
    assert_eq!(scanned_rows(&file.open_table("t")), expected);
}

#[test]
fn wide_decimal_tables_narrow_fitting_chunks_and_keep_exact_values() {
    use goose_format::schema::PhysicalType;

    let dir = tempfile::tempdir().unwrap();
    let ty = DataType::Decimal(38, 2);
    let schema = Schema::new(vec![Field::new("amount", ty.clone(), true)]);
    let dec = |v: i128| ScalarValue::Decimal128(v, 38, 2);
    let fitting: Vec<ScalarValue> = (0..10_000i128)
        .map(|r| {
            if r % 89 == 0 {
                ScalarValue::Null(ty.clone())
            } else {
                dec((r * 7_919) % 1_000_000)
            }
        })
        .collect();
    let mut overflowing = fitting.clone();
    overflowing[1] = dec(-(10i128.pow(30)));
    let column = Expr::Column {
        id: Default::default(),
        qualifier: None,
        name: "amount".into(),
        data_type: ty.clone(),
    };
    let cmp = |op, v| Expr::BinaryExpr {
        left: Box::new(column.clone()),
        op,
        right: Box::new(Expr::Literal(dec(v))),
        data_type: DataType::Boolean,
    };
    for (name, values, physical_type) in [
        ("fitting", &fitting, PhysicalType::Int64),
        ("overflowing", &overflowing, PhysicalType::Int128),
    ] {
        let path = dir.path().join(format!("{name}.goose"));
        write_single(
            &path,
            &schema,
            &[batch(&schema, std::slice::from_ref(values))],
        );
        let db = inspect(&path);
        assert_eq!(
            first_chunk(&db, 0).paged.physical_type,
            physical_type,
            "{name}"
        );
        let src = db.open_table("data");
        let rows: Vec<ScalarValue> = scanned_rows(&src)
            .into_iter()
            .map(|mut row| row.remove(0))
            .collect();
        assert_eq!(rows, *values, "{name}");
        let matching = |keep: fn(i128) -> bool| -> Vec<ScalarValue> {
            values
                .iter()
                .filter(|v| match v {
                    ScalarValue::Decimal128(d, ..) => keep(d.to_owned()),
                    _ => false,
                })
                .cloned()
                .collect()
        };
        // Literals beyond `i64` must not be truncated against narrowed chunks.
        const BIG: i128 = 10i128.pow(30);
        type Keep = fn(i128) -> bool;
        let cases: [(Expr, Keep); 4] = [
            (cmp(goose_ir::BinaryOp::GtEq, 500_000), |v| v >= 500_000),
            (cmp(goose_ir::BinaryOp::Lt, BIG), |v| v < BIG),
            (cmp(goose_ir::BinaryOp::Gt, -BIG), |v| v > -BIG),
            (cmp(goose_ir::BinaryOp::Gt, BIG), |_| false),
        ];
        for (filter, keep) in cases {
            let (got, _) = scan_values(&src, std::slice::from_ref(&filter), 0);
            assert_eq!(got, matching(keep), "{name}: {filter:?}");
        }
    }
}

#[test]
fn goose_fragments_count_buffered_rows_toward_their_size() {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let mut fragment = GooseFragment::new(
        Cursor::new(Vec::new()),
        &schema,
        &GooseWriteOptions::default(),
    )
    .unwrap();
    let start = fragment.estimated_bytes_written();
    fragment
        .write_batch(&ints(&(0..10_000).collect::<Vec<_>>()))
        .unwrap();
    assert_eq!(fragment.stripe_count(), 0);
    assert_eq!(fragment.pending_bytes(), 80_000);
    assert_eq!(fragment.estimated_bytes_written(), start + 80_000);
    fragment.flush_stripe().unwrap();
    assert_eq!((fragment.stripe_count(), fragment.pending_bytes()), (1, 0));
    assert_eq!(
        fragment.estimated_bytes_written(),
        fragment.output().get_ref().len() as u64
    );
}

mod scan_coalesce;
mod scan_cursor;
mod scan_packed_exec;
mod scan_table_source;
