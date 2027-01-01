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

#[test]
fn adaptive_filter_feedback_throttles_resamples_recovers_and_bails_out_dict_probes() {
    let fb = AdaptiveFilterFeedback::new(2);

    // 1. Out-of-bounds column indices and zero-row records are safe no-ops.
    assert!(!fb.should_skip_advisory(99));
    assert!(!fb.should_skip_dict_first(99));
    assert_eq!(fb.observed_pass_rate(99), None);
    assert_eq!(fb.cost_per_eliminated_ns(99), None);
    fb.record_dict_probe(99, false);
    fb.record(99, 100_000, 10, 1_000, true);
    fb.record(0, 0, 0, 500, true);
    assert_eq!(fb.observed_pass_rate(0), None);
    assert_eq!(fb.cost_per_eliminated_ns(0), None);

    // 2. Below REORDER_WARMUP_ROWS (65,536): metrics stay `None`.
    fb.record(0, 32_768, 16_384, 4_096, true);
    assert_eq!(fb.observed_pass_rate(0), None);
    assert_eq!(fb.cost_per_eliminated_ns(0), None);

    // Reaching 65,536 rows exposes exact power-of-two pass rate (0.5) and scaled cost/eliminated.
    fb.record(0, 32_768, 16_384, 4_096, true);
    assert_eq!(fb.observed_pass_rate(0), Some(0.5));
    // 8192 ns * 1024 / 32768 eliminated = 256.
    assert_eq!(fb.cost_per_eliminated_ns(0), Some(256));
    assert!(!fb.should_skip_advisory(0));

    // 3. Zero eliminated rows (`rows_out >= rows_in`) saturates cleanly to `u64::MAX / 2` without
    //    throttling when `can_disable_advisory = false`.
    fb.record(1, 131_072, 131_072, 0, false);
    assert_eq!(fb.observed_pass_rate(1), Some(1.0));
    assert_eq!(fb.cost_per_eliminated_ns(1), Some(u64::MAX / 2));
    assert!(!fb.should_skip_advisory(1));

    // 4. High pass rate (>= 88% across >= 131,072 rows) with `can_disable_advisory = true`
    //    throttles column 1, while allowing 1-in-16 periodic re-sampling morsels through.
    fb.record(1, 131_072, 122_880, 1_000, true); // halving decay + 93.75% pass rate
    let skipped: Vec<bool> = (0..16).map(|_| fb.should_skip_advisory(1)).collect();
    assert_eq!(skipped[..15], [true; 15]);
    assert!(!skipped[15], "16th call must re-sample advisory filter");

    // 5. Selective re-sample (< 88% pass rate) immediately unthrottles and resets sample window.
    fb.record(1, 65_536, 8_192, 2_048, true); // 12.5% pass rate
    assert!(!fb.should_skip_advisory(1));
    assert_eq!(fb.observed_pass_rate(1), Some(0.125));

    // 6. Dictionary-first probe bailout disables only after DICT_BAILOUT_PROBES consecutive misses.
    for _ in 0..(AdaptiveFilterFeedback::DICT_BAILOUT_PROBES - 1) {
        fb.record_dict_probe(0, false);
        assert!(!fb.should_skip_dict_first(0));
    }
    fb.record_dict_probe(0, false);
    assert!(fb.should_skip_dict_first(0));

    // A single pruning hit prevents dictionary-first bailout on column 1.
    fb.record_dict_probe(1, true);
    for _ in 0..(AdaptiveFilterFeedback::DICT_BAILOUT_PROBES + 4) {
        fb.record_dict_probe(1, false);
    }
    assert!(!fb.should_skip_dict_first(1));
}

#[test]
fn adaptive_filter_feedback_sparse_defer_bailout_respects_25pct_threshold_and_bounds() {
    use goose_parquet::filter::sparse_meets_savings_threshold;

    // 1. Single-source 25% wire-byte savings threshold boundary & overflow safety.
    assert!(!sparse_meets_savings_threshold(0, 0));
    assert!(sparse_meets_savings_threshold(100, 75));
    assert!(!sparse_meets_savings_threshold(100, 76));
    assert!(!sparse_meets_savings_threshold(100, 100));
    assert!(!sparse_meets_savings_threshold(100, 120));
    assert!(sparse_meets_savings_threshold(u64::MAX, 0));
    assert!(!sparse_meets_savings_threshold(u64::MAX, u64::MAX));

    let fb = AdaptiveFilterFeedback::new(3);

    // 2. Out-of-bounds and zero-byte probes are safe no-ops.
    assert!(!fb.should_skip_sparse_defer(99));
    fb.record_sparse_probe(99, 1_000, 1_000);
    for _ in 0..(AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES + 2) {
        fb.record_sparse_probe(0, 0, 0);
    }
    assert!(!fb.should_skip_sparse_defer(0));

    // 3. Unproductive probes (< 25% savings) trip bailout right at SPARSE_BAILOUT_PROBES.
    for _ in 0..(AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES - 1) {
        fb.record_sparse_probe(0, 1_000, 1_000);
        assert!(!fb.should_skip_sparse_defer(0));
    }
    fb.record_sparse_probe(0, 1_000, 800); // cumulative saved = 200 / 4000 = 5% < 25%
    assert!(fb.should_skip_sparse_defer(0));

    // 4. Clustered probes saving >= 25% stay active (exact 25% boundary does not bail out).
    for _ in 0..(AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES + 4) {
        fb.record_sparse_probe(1, 1_000, 750);
        assert!(!fb.should_skip_sparse_defer(1));
    }

    // 5. Initially productive column that later turns unordered bails out once cumulative savings
    //    drop strictly below 25%.
    fb.record_sparse_probe(2, 1_000, 500); // 50%
    fb.record_sparse_probe(2, 1_000, 500); // 50%
    fb.record_sparse_probe(2, 1_000, 1_000); // 33.3%
    fb.record_sparse_probe(2, 1_000, 1_000); // 25.0% -> stays active
    assert!(!fb.should_skip_sparse_defer(2));
    fb.record_sparse_probe(2, 1_000, 1_000); // 20.0% < 25% -> bails out
    assert!(fb.should_skip_sparse_defer(2));
}

#[test]
fn adaptive_filter_feedback_tracks_end_to_end_morsel_survival_and_sparse_verdict() {
    let fb = AdaptiveFilterFeedback::new(2);

    // Zero-row morsels are no-ops.
    fb.record_morsel_outcome(0, 0);
    assert_eq!(fb.morsels_completed(), 0);
    assert_eq!(fb.morsels_with_survivors(), 0);
    assert_eq!(fb.observed_morsel_pass_rate(), None);

    // Below REORDER_WARMUP_ROWS: pass rate stays None while morsel counters advance.
    fb.record_morsel_outcome(32_768, 0);
    assert_eq!(fb.morsels_completed(), 1);
    assert_eq!(fb.morsels_with_survivors(), 0);
    assert_eq!(fb.observed_morsel_pass_rate(), None);

    // Reaching REORDER_WARMUP_ROWS publishes exact cumulative survival rate (128 / 65536 = 2^-9).
    fb.record_morsel_outcome(32_768, 128);
    assert_eq!(fb.morsels_completed(), 2);
    assert_eq!(fb.morsels_with_survivors(), 1);
    assert_eq!(fb.observed_morsel_pass_rate(), Some(128.0 / 65_536.0));

    // Out-of-range rows_out clamps defensively to rows_in (<= 1.0).
    let clamped = AdaptiveFilterFeedback::new(1);
    clamped.record_morsel_outcome(AdaptiveFilterFeedback::REORDER_WARMUP_ROWS, u64::MAX);
    assert_eq!(clamped.observed_morsel_pass_rate(), Some(1.0));

    // Sparse probe verdict becomes true at SPARSE_BAILOUT_PROBES for both productive and
    // unproductive columns, while out-of-bounds remains false.
    assert!(!fb.has_sparse_probe_verdict(99));
    for _ in 0..(AdaptiveFilterFeedback::SPARSE_BAILOUT_PROBES - 1) {
        fb.record_sparse_probe(0, 1_000, 1_000);
        fb.record_sparse_probe(1, 1_000, 500);
        assert!(!fb.has_sparse_probe_verdict(0));
        assert!(!fb.has_sparse_probe_verdict(1));
    }
    fb.record_sparse_probe(0, 1_000, 1_000);
    fb.record_sparse_probe(1, 1_000, 500);
    assert!(fb.has_sparse_probe_verdict(0));
    assert!(fb.should_skip_sparse_defer(0));
    assert!(fb.has_sparse_probe_verdict(1));
    assert!(!fb.should_skip_sparse_defer(1));
}

#[test]
fn parquet_error_to_io_preserves_nested_typed_io_errors_and_maps_corruption() {
    use goose_ir::ErrorCode;
    use goose_parquet::IoError;
    use goose_parquet::parquet_error_to_io;
    use parquet::errors::ParquetError;

    // Nested `std::io::Error` wrapping `IoError` (`Cancelled`) preserves `ErrorCode::Cancelled`.
    let inner_cancel = std::io::Error::other(IoError::new(
        ErrorCode::Cancelled,
        "scan cancelled mid-page",
    ));
    let wrapped_cancel = ParquetError::External(Box::new(inner_cancel));
    let mapped_cancel = parquet_error_to_io(wrapped_cancel);
    assert_eq!(mapped_cancel.code, ErrorCode::Cancelled);
    assert!(mapped_cancel.message.contains("scan cancelled mid-page"));

    // Direct `ParquetError::External(Box<IoError>)` also unwraps without losing error code.
    let direct =
        ParquetError::External(Box::new(IoError::new(ErrorCode::Timeout, "read timed out")));
    let mapped_direct = parquet_error_to_io(direct);
    assert_eq!(mapped_direct.code, ErrorCode::Timeout);

    // Untyped Parquet format errors map to `ErrorCode::DataCorruption`.
    let corrupt = parquet_error_to_io(ParquetError::General("bad thrift header".to_owned()));
    assert_eq!(corrupt.code, ErrorCode::DataCorruption);
    assert!(corrupt.message.contains("bad thrift header"));
}

#[test]
fn typed_column_id_and_slot_addressing_bypass_column_name_lookups() {
    use goose_ir::ColumnId;
    use goose_ir::Field;
    use goose_ir::col_with_id;
    use goose_ir::lit;

    let id_a = ColumnId(101);
    let id_b = ColumnId(202);
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(id_a),
        Field::new("x", DataType::Int64, false).with_id(id_b),
    ]);

    // Bound ColumnId resolves slot 1 even when `column_name` is stale or duplicated.
    let keys = [-1_000_000i64, 5, 1_000_000];
    let rf_by_id = RuntimeFilter::from_i64_keys("stale_alias", &keys).with_column_id(id_b);
    assert_eq!(rf_by_id.resolve_index(&schema), Some(1));
    assert!(rf_by_id.same_target(&RuntimeFilter::empty("other_name").with_column_id(id_b)));
    assert!(!rf_by_id.same_target(&RuntimeFilter::empty("stale_alias").with_column_id(id_a)));

    let sparse = SparseRowGroups::new(&schema, std::slice::from_ref(&rf_by_id));
    let stats_hit = ColumnStats {
        min: Some(ScalarValue::Int64(5)),
        max: Some(ScalarValue::Int64(5)),
        null_count: Some(0),
        nan_count: Some(0),
    };
    let stats_gap = ColumnStats {
        min: Some(ScalarValue::Int64(100)),
        max: Some(ScalarValue::Int64(500)),
        null_count: Some(0),
        nan_count: Some(0),
    };
    // Slot 0 has gap, slot 1 has hit -> rf_by_id targets slot 1 so row group survives.
    assert!(!sparse.excludes(&[Some(stats_gap.clone()), Some(stats_hit.clone())]));
    // Slot 1 has gap -> rf_by_id prunes the row group.
    assert!(sparse.excludes(&[Some(stats_hit), Some(stats_gap)]));

    // `expr_only_uses_schema` checks bound ColumnId without falling back to name matches.
    let bound_present = col_with_id(id_b, None, "renamed", DataType::Int64).eq(lit(5i64));
    let bound_missing = col_with_id(ColumnId(999), None, "x", DataType::Int64).eq(lit(5i64));
    assert!(expr_only_uses_schema(&bound_present, &schema));
    assert!(!expr_only_uses_schema(&bound_missing, &schema));

    // Direct target_slot resolves in O(1) and overrides string lookup.
    let rf_by_slot = RuntimeFilter::empty("unused").with_target_slot(1);
    assert_eq!(rf_by_slot.resolve_index(&schema), Some(1));

    // Bound expressions and runtime filters still resolve against an unbound physical file schema.
    let physical = Schema::new(vec![Field::new("seq", DataType::Int64, false)]);
    let bound_physical_expr = col_with_id(ColumnId(77), None, "seq", DataType::Int64).lt(lit(100));
    assert!(expr_only_uses_schema(&bound_physical_expr, &physical));
    let bound_physical_rf = RuntimeFilter::empty("seq").with_column_id(ColumnId(77));
    assert_eq!(bound_physical_rf.resolve_index(&physical), Some(0));
}
