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

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_ir::ErrorCode;
use goose_sample::*;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;
use goose_vector::TableSource;

#[test]
fn validates_virtual_mount_sources_and_scale() {
    assert!(is_sample_uri(" SaMpLe://tpch"));
    let spec = SampleMountSpec::from_uri("SaMpLe://TPCH?scale_factor=0.1&seed=42").unwrap();
    assert_eq!(spec.dataset, SampleDataset::Tpch);
    assert_eq!(spec.scale_factor, 0.1);
    assert_eq!(spec.seed, 42);
    for source in [
        "sample://tpch?",
        "sample://tpch/foo",
        "sample://tpch?sf=NaN",
        "sample://tpch?sf=inf",
        "sample://tpch?sf=-1",
        "sample://tpch?sf=1001",
        "sample://tpch?sf=1&scale_factor=1",
        "sample://tpch?token=123",
        "sample://tpch?sf= 0.1",
        "sample://unknown",
    ] {
        assert!(SampleMountSpec::from_uri(source).is_err(), "{source}");
    }
    for dataset in SampleDataset::ALL {
        for table in dataset.tables() {
            let source = SampleTableSource::new(table, dataset, table, 0.0, 0).unwrap();
            assert_eq!(
                source
                    .estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value),
                Some(0)
            );
            assert!(
                source
                    .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
                    .unwrap()
                    .0
                    .is_empty()
            );
        }
    }
}

#[test]
fn zero_scale_serializes_identically_with_either_sign() {
    let positive = SampleMountSpec::from_uri("sample://tpch?sf=0").unwrap();
    let negative = SampleMountSpec::from_uri("sample://tpch?sf=-0").unwrap();
    assert_eq!(negative.scale_factor.to_bits(), 0.0_f64.to_bits());
    assert_eq!(positive.uri(), negative.uri());

    let positive_source = positive.open("orders", "orders").unwrap();
    let negative_source = SampleTableSource::new(
        "orders",
        SampleDataset::Tpch,
        "orders",
        -0.0,
        DEFAULT_SAMPLE_SEED,
    )
    .unwrap();
    assert_eq!(
        negative_source
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(0)
    );
    assert_eq!(
        positive_source.encode_stage_source(&[]).unwrap(),
        negative_source.encode_stage_source(&[]).unwrap()
    );
}

#[test]
fn sample_stage_preserves_scale_at_a_row_rounding_boundary() {
    let sf = 0.10000233333333333;
    let source = SampleTableSource::new("orders", SampleDataset::Tpch, "orders", sf, 1).unwrap();
    let payload = source.encode_stage_source(&[]).unwrap().unwrap();
    let worker = decode_stage_source("orders", &payload).unwrap();
    assert_eq!(source.generated_rows(), 150_004);
    assert_eq!(worker.estimated_row_count(), source.estimated_row_count());
    assert_eq!(worker.encode_stage_source(&[]).unwrap().unwrap(), payload);
}

#[test]
fn sample_stage_accepts_legacy_numeric_scale() {
    let json = br#"{"Sample":{"dataset":"tpch","table":"orders","scale_factor":0.5,"seed":1}}"#;
    let mut body = (json.len() as u32).to_le_bytes().to_vec();
    body.extend_from_slice(json);
    let worker = decode_stage_source_body("orders", &body).unwrap();
    assert_eq!(
        worker.estimated_row_count().unwrap().costing_value(),
        750_000
    );
}

#[test]
fn sample_projection_budgets_and_stage_roundtrip() {
    let source = SampleTableSource::new(
        "orders",
        SampleDataset::Tpch,
        "orders",
        0.01,
        DEFAULT_SAMPLE_SEED,
    )
    .unwrap();
    assert!(
        source
            .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[99]), &[], 64))
            .is_err()
    );
    assert!(
        source
            .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 1))
            .unwrap()
            .0
            .len()
            <= 4096
    );

    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], 64))
        .unwrap();
    let budget = ScanByteBudget::new(Some(0));
    {
        let _guard = budget.enter();
        let rows = source.read_morsel(&morsels[0], 256).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].num_rows, 64);
        assert!(rows[0].columns.is_empty());
    }
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 7))
        .unwrap();
    {
        let _guard = budget.enter();
        assert!(source.read_morsel(&morsels[2], 256).is_err());
    }
    {
        let _guard = QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            source.read_morsel(&morsels[2], 256).unwrap_err().code,
            ErrorCode::Timeout
        );
    }
    {
        let _guard = ScanByteBudget::default()
            .with_cancellation(Arc::new(AtomicBool::new(true)))
            .enter();
        assert_eq!(
            source.read_morsel(&morsels[2], 256).unwrap_err().code,
            ErrorCode::Cancelled
        );
    }
    let payload = source.encode_stage_source(&[]).unwrap().unwrap();
    assert_eq!(payload[0], STAGE_SCAN_FORMAT_VERSION);
    assert_eq!(payload[1], SAMPLE_STAGE_SCAN_KIND);
    let worker = decode_stage_source("orders", &payload).unwrap();
    let (on_worker, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[0]), &[], 14))
        .unwrap();
    let expected = source.read_morsel(&morsels[2], 7).unwrap();
    let mut actual = Vec::new();
    worker
        .read_morsel_streaming(&on_worker[1], 256, 8, &mut |batch| {
            assert_eq!(batch.num_rows, 1);
            actual.push(batch.columns[0].get_scalar(0));
            Ok(actual.len() < 7)
        })
        .unwrap();
    assert_eq!(
        actual,
        (0..7)
            .map(|i| expected[0].columns[0].get_scalar(i))
            .collect::<Vec<_>>()
    );
    assert!(worker.as_any().is::<SampleTableSource>());
}

fn metadata_rows(source: &SampleMetadataSource) -> Vec<Vec<goose_ir::ScalarValue>> {
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 5))
        .unwrap();
    morsels
        .iter()
        .flat_map(|morsel| source.read_morsel(morsel, 3).unwrap())
        .flat_map(|batch| (0..batch.num_rows).map(move |row| batch.get_row(row)))
        .collect()
}

#[test]
fn metadata_constructors_and_lookup_agree() {
    use goose_ir::ScalarValue;

    let datasets = metadata_rows(&SampleMetadataSource::datasets("datasets"));
    let expected = [
        (SampleDataset::Tpch, 8_660_030, 22),
        (SampleDataset::Telemetry, 1_300_000, 4),
        (SampleDataset::Market, 1_250_064, 4),
    ];
    assert_eq!(datasets.len(), expected.len());
    let tpch = metadata_rows(&SampleMetadataSource::tpch_queries("tpch_queries"));
    assert_eq!(tpch.len(), 22);
    for (row, (dataset, rows_at_sf1, query_count)) in datasets.iter().zip(expected) {
        let name = dataset.as_str();
        assert_eq!(
            row,
            &[
                ScalarValue::Utf8(name.into()),
                ScalarValue::Utf8(sample_dataset_tables(name).unwrap().join(", ")),
                ScalarValue::Float64(0.01),
                ScalarValue::Int64(rows_at_sf1),
                ScalarValue::Utf8(dataset.description().into()),
            ],
        );
        let queries = metadata_rows(&SampleMetadataSource::queries("queries", Some(dataset)));
        assert_eq!(queries.len(), query_count);
        for (index, row) in queries.iter().enumerate() {
            let number = index as i32 + 1;
            assert_eq!(row[0], ScalarValue::Utf8(name.into()));
            assert_eq!(row[1], ScalarValue::Int32(number));
            assert!(matches!(&row[2], ScalarValue::Utf8(title) if !title.is_empty()));
            let sql = lookup_sample_query(&name.to_ascii_uppercase(), number).unwrap();
            assert_eq!(row[3], ScalarValue::Utf8(sql.into()));
            if dataset == SampleDataset::Tpch {
                assert_eq!(tpch[index], [row[1].clone(), row[3].clone()]);
            }
        }
        for bad in [i32::MIN, -1, 0, query_count as i32 + 1, i32::MAX] {
            assert!(lookup_sample_query(name, bad).is_err());
        }
    }
    assert!(lookup_sample_query("unknown", 1).is_err());
    assert!(sample_dataset_tables("unknown").is_err());
}

#[test]
fn metadata_preserves_order_and_projection_on_workers() {
    let source = SampleMetadataSource::queries("queries", None);
    let descriptor = source.encode_stage_source(&[]).unwrap().unwrap();
    let worker = decode_stage_source(source.name(), &descriptor).unwrap();
    assert_eq!(
        worker
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value),
        Some(30)
    );
    let (morsels, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[1, 0]), &[], 100))
        .unwrap();
    let rows = worker.read_morsel(&morsels[0], 100).unwrap();
    assert_eq!(rows[0].schema.field(0).name, "query_nr");
    assert_eq!(rows[0].columns[0].get_scalar(21).to_string(), "22");
    assert_eq!(rows[0].columns[0].get_scalar(22).to_string(), "1");
    assert_eq!(rows[0].columns[1].get_scalar(26).to_string(), "market");

    let (morsels, _) = worker
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(&[]), &[], 100))
        .unwrap();
    let budget = ScanByteBudget::new(Some(0));
    let _guard = budget.enter();
    let rows = worker.read_morsel(&morsels[0], 100).unwrap();
    assert_eq!(rows[0].num_rows, 30);
    assert!(rows[0].columns.is_empty());
}
