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

use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::filter::*;
use goose_vector::BloomFilter;
use goose_vector::runtime_filter::IntFilterWidth;
use goose_vector::runtime_filter::IntMembership;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;

#[test]
fn covered_range_only_runtime_filters_are_row_group_tautologies() {
    let int32 = DataType::Int32;
    let stats = |lo: i32, hi: i32| ColumnStats {
        min: Some(ScalarValue::Int32(lo)),
        max: Some(ScalarValue::Int32(hi)),
        null_count: Some(0),
        nan_count: None,
    };
    let runtime = |rf: &RuntimeFilter| EarlyPredicate::Runtime(rf.clone());
    let range = RuntimeFilter::from_i32_range("k", 0, 100, 0.5);
    let inside = stats(10, 90);
    assert!(is_rg_tautology(
        &runtime(&range),
        &int32,
        true,
        Some(&inside)
    ));
    let whole = stats(0, 100);
    assert!(is_rg_tautology(
        &runtime(&range),
        &int32,
        true,
        Some(&whole)
    ));
    // A NULL never passes the filter.
    assert!(!is_rg_tautology(
        &runtime(&range),
        &int32,
        false,
        Some(&inside)
    ));
    for (lo, hi) in [(-1, 90), (10, 101), (-5, 105)] {
        assert!(!is_rg_tautology(
            &runtime(&range),
            &int32,
            true,
            Some(&stats(lo, hi))
        ));
    }
    assert!(!is_rg_tautology(&runtime(&range), &int32, true, None));

    let mut bloom = range.clone();
    bloom.kind = RuntimeFilterKind::Int {
        width: IntFilterWidth::Int32,
        min: 0,
        max: 100,
        membership: IntMembership::Bloom(Arc::new(BloomFilter::from_blocks(Arc::new(vec![
            u64::MAX;
            8
        ])))),
    };
    assert!(!is_rg_tautology(
        &runtime(&bloom),
        &int32,
        true,
        Some(&inside)
    ));
    let keys: Vec<i32> = (0..=100).collect();
    let exact = RuntimeFilter::from_i32_keys("k", &keys);
    assert!(matches!(
        exact.kind,
        RuntimeFilterKind::Int {
            width: IntFilterWidth::Int32,
            membership: IntMembership::Exact(_),
            ..
        }
    ));
    assert!(!is_rg_tautology(
        &runtime(&exact),
        &int32,
        true,
        Some(&inside)
    ));
    let mut empty = range.clone();
    empty.kind = RuntimeFilterKind::Empty;
    assert!(!is_rg_tautology(
        &runtime(&empty),
        &int32,
        true,
        Some(&inside)
    ));

    // A wider filter covers a narrower column.
    let wide = RuntimeFilter::from_i64_range("k", -(1 << 40), 1 << 40, 0.5);
    assert!(is_rg_tautology(
        &runtime(&wide),
        &int32,
        true,
        Some(&inside)
    ));
    let int64 = ColumnStats {
        min: Some(ScalarValue::Int64(-(1 << 40))),
        max: Some(ScalarValue::Int64(1 << 40)),
        null_count: Some(0),
        nan_count: None,
    };
    assert!(is_rg_tautology(
        &runtime(&wide),
        &DataType::Int64,
        true,
        Some(&int64)
    ));
    let narrow = RuntimeFilter::from_i64_range("k", 0, 1 << 40, 0.5);
    assert!(!is_rg_tautology(
        &runtime(&narrow),
        &DataType::Int64,
        true,
        Some(&int64)
    ));

    // Unscaled decimal bounds need the column's scale.
    let decimal = DataType::Decimal(10, 2);
    let cents = ColumnStats {
        min: Some(ScalarValue::Decimal128(1_000, 10, 2)),
        max: Some(ScalarValue::Decimal128(9_000, 10, 2)),
        null_count: Some(0),
        nan_count: None,
    };
    let scaled = RuntimeFilter::from_int_domain("k", &decimal, 0, 10_000, None, 0.5).unwrap();
    assert!(is_rg_tautology(
        &runtime(&scaled),
        &decimal,
        true,
        Some(&cents)
    ));
    let untagged = RuntimeFilter::from_i64_range("k", 0, 10_000, 0.5);
    assert!(!is_rg_tautology(
        &runtime(&untagged),
        &decimal,
        true,
        Some(&cents)
    ));
}

#[test]
fn intra_column_stage_sorts_more_selective_runtime_filter_first() {
    use parquet::data_type::Int64Type;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let pq_schema = Arc::new(parse_message_type("message m { REQUIRED INT64 k; }").unwrap());
    let mut buf = Vec::new();
    {
        let mut w =
            SerializedFileWriter::new(&mut buf, pq_schema, Arc::new(WriterProperties::default()))
                .unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut col = rg.next_column().unwrap().unwrap();
        let vals: Vec<i64> = (0..1000).collect();
        col.typed::<Int64Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        col.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&bytes::Bytes::from(buf))
        .unwrap();
    let schema = Schema::new(vec![goose_ir::Field::new("k", DataType::Int64, false)]);
    let keys_wide: Vec<i64> = (0..600).collect();
    let keys_tight: Vec<i64> = (0..40).collect();
    let rf_wide = RuntimeFilter::from_i64_keys("k", &keys_wide).with_selectivity(0.60);
    let rf_tight = RuntimeFilter::from_i64_keys("k", &keys_tight).with_selectivity(0.04);

    let stages = collect_early_stages(
        &[0],
        &schema,
        meta.row_group(0),
        Some(meta.file_metadata()),
        &[rf_wide, rf_tight],
        &[],
    );
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0].preds.len(), 2);
    let EarlyPredicate::Runtime(first) = &stages[0].preds[0] else {
        panic!("expected runtime filter first");
    };
    assert_eq!(first.estimated_selectivity, 0.04);
}
