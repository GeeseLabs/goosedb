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

#[path = "common/simulated_store.rs"]
mod simulated_store;

use std::path::Path;
use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_schema::DataType as ArrowType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use fastant::Instant;
use goose_io::CustomMorsel;
use goose_io::ObjectStore;
use goose_io::ParquetMorsel;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::writer::IcebergCommitMode;
use goose_lakehouse::iceberg::writer::IcebergStagedFile;
use goose_vector::ScanAggOp;
use goose_vector::ScanAggSpec;
use goose_vector::ScanAggStateKind;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;

const ROWS: usize = 65536;

fn write_groups(path: &Path, groups: usize, stats: EnabledStatistics) {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", ArrowType::Int64, true),
        ArrowField::new("empty_col", ArrowType::Int64, true),
    ]));
    let props = WriterProperties::builder()
        .set_statistics_enabled(stats)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(
        std::fs::File::create(path).unwrap(),
        schema.clone(),
        Some(props),
    )
    .unwrap();
    for g in 0..groups {
        let values = (0..ROWS).map(|i| (!i.is_multiple_of(4)).then_some((g * ROWS + i) as i64));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter(values)),
                Arc::new(Int64Array::new_null(ROWS)),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
}

fn count(op: ScanAggOp) -> ScanAggSpec {
    ScanAggSpec {
        op,
        state_kind: ScanAggStateKind::CountI64,
    }
}

fn bound(op: ScanAggOp, output_type: DataType) -> ScanAggSpec {
    ScanAggSpec {
        op,
        state_kind: ScanAggStateKind::MinMaxScalar { output_type },
    }
}

fn partial_schema(n: usize) -> Arc<Schema> {
    Arc::new(Schema::new(
        (0..n)
            .map(|i| Field::new(format!("p{i}"), DataType::Int64, true))
            .collect(),
    ))
}

fn check_groups(source: &dyn TableSource) {
    let aggs = [
        count(ScanAggOp::CountStar),
        count(ScanAggOp::CountCol { output_slot: 1 }),
        count(ScanAggOp::CountCol { output_slot: 0 }),
        bound(ScanAggOp::MinCol { output_slot: 1 }, DataType::Int64),
        bound(ScanAggOp::MaxCol { output_slot: 1 }, DataType::Int64),
        bound(ScanAggOp::MinCol { output_slot: 0 }, DataType::Int64),
        bound(ScanAggOp::MaxCol { output_slot: 0 }, DataType::Int64),
    ];
    let (original, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1, 0]), &[], ROWS))
        .unwrap();
    assert_eq!(original.len(), 2);
    let pushed = original
        .iter()
        .map(|m| {
            m.with_pushed_aggregates(&aggs, partial_schema(aggs.len()))
                .unwrap()
        })
        .collect::<Vec<_>>();
    source.arm_morsels(&pushed);
    for (i, m) in pushed.iter().enumerate() {
        assert_eq!(m.planned_scan_bytes(), Some(0));
        let batch = source.read_morsel(m, 1024).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].num_rows, 1);
        let start = (i * ROWS) as i64;
        let n = ROWS as i64;
        use ScalarValue::Int64;
        use ScalarValue::Null;
        assert_eq!(
            batch[0].get_row(0),
            [
                Int64(n),
                Int64(n * 3 / 4),
                Int64(0),
                Int64(start + 1),
                Int64(start + n - 1),
                Null(DataType::Int64),
                Null(DataType::Int64)
            ]
        );
    }
}

#[test]
fn parquet_and_identity_iceberg_emit_exact_partial_rows() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("groups.parquet");
    write_groups(&file, 2, EnabledStatistics::Chunk);
    let store = Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let source = ParquetTableSource::open_with_object_store(
        "p",
        vec![file.clone()],
        store.clone(),
        Default::default(),
    )
    .unwrap();
    let metrics = store.metrics().unwrap();
    let before = metrics.snapshot();
    check_groups(&source);
    let after = metrics.snapshot();
    assert_eq!(before.get_requests, after.get_requests);
    assert_eq!(before.bytes_transferred, after.bytes_transferred);
    let table = dir.path().canonicalize().unwrap().join("tbl");
    let staged = IcebergStagedFile {
        bytes_written: file.metadata().unwrap().len(),
        staged_path: file,
        relative_name: "groups.parquet".into(),
        partition_values: Default::default(),
        rows_written: 2 * ROWS as u64,
        remote_uri: None,
        precomputed_stats: None,
    };
    IcebergTableWriter::commit_parquet_files(
        &table,
        source.schema(),
        &[],
        &[staged],
        IcebergCommitMode::Overwrite,
        2,
    )
    .unwrap();
    check_groups(&IcebergTableSource::open("i", table, None).unwrap());
}

#[test]
fn whole_group_and_statistics_are_required() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("groups.parquet");
    write_groups(&file, 1, EnabledStatistics::Chunk);
    let source = ParquetTableSource::open("p", vec![file]).unwrap();
    let spec = [count(ScanAggOp::CountCol { output_slot: 0 })];
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], ROWS))
        .unwrap();
    let original = morsels[0].downcast_custom::<ParquetMorsel>().unwrap();
    assert!(
        original
            .with_pushed_aggregates(&spec, partial_schema(1))
            .is_some()
    );
    let declined =
        |m: ParquetMorsel| assert!(m.with_pushed_aggregates(&spec, partial_schema(1)).is_none());
    let mut m = original.clone();
    m.delete_positions = Some(Arc::new(
        goose_io::table_source::SortedRowDeleteMask::from_unsorted(vec![1_u64]),
    ));
    declined(m);
    let mut m = original.clone();
    m.struct_leaf_paths = Some(Arc::default());
    declined(m);
    let mut m = original.clone();
    m.scan_filters = Arc::new(vec![col("id").eq(lit(1_i64))]);
    declined(m);
    let mut m = original.clone();
    m.runtime_filters = Arc::new(vec![RuntimeFilter::from_i64_range("id", 1, 4, 0.01)]);
    declined(m);
    let mut m = original.clone();
    m.exactness = None;
    let min = bound(ScanAggOp::MinCol { output_slot: 0 }, DataType::Int64);
    assert!(
        m.with_pushed_aggregates(&[spec[0].clone(), min], partial_schema(2))
            .is_none()
    );
    // A virtual filename requires schema alignment even for an aggregate on id.
    let (aligned, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0, 2]), &[], ROWS))
        .unwrap();
    assert!(
        aligned[0]
            .with_pushed_aggregates(&spec, partial_schema(1))
            .is_none()
    );
    let (parts, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], ROWS / 4))
        .unwrap();
    assert!(parts.len() > 1);
    for part in parts {
        assert!(
            part.with_pushed_aggregates(&spec, partial_schema(1))
                .is_none()
        );
    }
    let missing = dir.path().join("missing.parquet");
    write_groups(&missing, 1, EnabledStatistics::None);
    let source = ParquetTableSource::open("p", vec![missing]).unwrap();
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], ROWS))
        .unwrap();
    assert!(
        morsels[0]
            .with_pushed_aggregates(&spec, partial_schema(1))
            .is_none()
    );
}

#[test]
fn text_bounds_must_be_exact() {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "s",
        ArrowType::Utf8,
        false,
    )]));
    let data = Arc::new(StringArray::from(vec!["apricot", "peach"]));
    let batch = RecordBatch::try_new(schema.clone(), vec![data]).unwrap();
    for limit in [Some(2), None] {
        let props = WriterProperties::builder()
            .set_statistics_truncate_length(limit)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let source =
            ParquetTableSource::from_bytes("p", writer.into_inner().unwrap().into()).unwrap();
        let (morsels, _) = source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], ROWS))
            .unwrap();
        let spec = [bound(ScanAggOp::MinCol { output_slot: 0 }, DataType::Utf8)];
        let partial = Arc::new(Schema::new(vec![Field::new("m", DataType::Utf8, true)]));
        let pushed = morsels[0].with_pushed_aggregates(&spec, partial);
        if limit.is_some() {
            assert!(pushed.is_none());
        } else {
            let rows = source.read_morsel(&pushed.unwrap(), 1024).unwrap();
            assert_eq!(rows[0].get_row(0), [ScalarValue::Utf8("apricot".into())]);
        }
    }
}

#[test]
#[ignore = "release scan throughput comparison"]
fn count_column_throughput() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("count.parquet");
    let groups = 16;
    write_groups(&file, groups, EnabledStatistics::Chunk);
    let store = Arc::new(SimulatedObjectStore::new(simulated_store::unthrottled()));
    let source = ParquetTableSource::open_with_object_store(
        "p",
        vec![file],
        store.clone(),
        Default::default(),
    )
    .unwrap();
    let spec = [count(ScanAggOp::CountCol { output_slot: 0 })];
    let schema = partial_schema(1);
    for pushed in [false, true] {
        let metrics = store.metrics().unwrap();
        metrics.reset();
        let start = Instant::now();
        let repeats = 10;
        for _ in 0..repeats {
            let (mut splits, _) = source
                .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], ROWS))
                .unwrap();
            if pushed {
                splits = splits
                    .iter()
                    .map(|m| m.with_pushed_aggregates(&spec, schema.clone()).unwrap())
                    .collect();
            }
            source.arm_morsels(&splits);
            let mut count = 0;
            for split in &splits {
                for batch in source.read_morsel(split, 4096).unwrap() {
                    let col = &batch.columns[0];
                    count += if pushed {
                        let ScalarValue::Int64(n) = col.get_scalar(0) else {
                            panic!()
                        };
                        n as usize
                    } else {
                        (0..batch.num_rows).filter(|&i| !col.is_null(i)).count()
                    };
                }
            }
            assert_eq!(count, groups * ROWS / 4 * 3);
        }
        let elapsed = start.elapsed();
        let io = metrics.snapshot();
        assert_eq!(io.get_requests == 0, pushed);
        assert_eq!(io.bytes_transferred == 0, pushed);
        eprintln!(
            "pushed={pushed} rows={} elapsed={elapsed:?} rows/s={:.0} requests={} bytes={}",
            groups * ROWS * repeats,
            (groups * ROWS * repeats) as f64 / elapsed.as_secs_f64(),
            io.get_requests,
            io.bytes_transferred
        );
    }
}
