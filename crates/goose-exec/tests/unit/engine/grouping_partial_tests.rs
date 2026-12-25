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

use goose_exec::ExecutionConfig;
use goose_exec::test_utils::ext::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_vector::Vector;

use super::*;

#[test]
fn chao1_predicts_high_uniqueness_separates_high_card_from_medium_and_clustered() {
    // DS67-like: 16,384-row probe from ~60M distinct groups across 6.9M worker rows -> bypass.
    assert!(chao1_predicts_high_uniqueness(
        16_384,
        16_382,
        16_380,
        2,
        6_900_000.0
    ));
    // Zero duplicates observed (`f2 == 0`): bias-corrected Chao1 -> bypass.
    assert!(chao1_predicts_high_uniqueness(
        16_384,
        16_384,
        16_384,
        0,
        6_900_000.0
    ));
    // Birthday-paradox trap: 500k true groups over 6.9M rows looks ~98.4% unique in 16k rows,
    // but f2 ≈ 264 exposes D_hat ≈ 500k -> u_pred ≈ 0.072 -> must NOT bypass.
    assert!(!chao1_predicts_high_uniqueness(
        16_384,
        16_118,
        15_852,
        264,
        6_900_000.0
    ));
    // DS04-like: 2M true groups over 6.9M rows -> f2 ≈ 66 -> D_hat ≈ 2.0M -> u_pred ≈ 0.28 ->
    // NO.
    assert!(!chao1_predicts_high_uniqueness(
        16_384,
        16_317,
        16_250,
        66,
        6_900_000.0
    ));
    // Clustered key: u_sample = 0.25 -> rejected immediately.
    assert!(!chao1_predicts_high_uniqueness(
        16_384,
        4_096,
        0,
        0,
        6_900_000.0
    ));
    // Too few probe rows -> conservative NO.
    assert!(!chao1_predicts_high_uniqueness(
        4_096, 4_096, 4_096, 0, 500_000.0
    ));
}

#[test]
fn project_raw_to_partial_matches_partial_hash_agg_through_final_for_all_supported_aggs() {
    let in_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("dec_v", DataType::Decimal(27, 2), true),
        Field::new("int_v", DataType::Int64, true),
        Field::new("flt_v", DataType::Float64, true),
        Field::new("str_v", DataType::Utf8, true),
        Field::new("bool_v", DataType::Boolean, true),
    ]));
    let huge = 25_000_000_000_000_000_000i128; // > WideDecimal::RADIX (10^19)
    let batch = RowVector::new(
        Arc::clone(&in_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(27, 2),
                &[
                    ScalarValue::Decimal128(12345, 27, 2),
                    ScalarValue::Decimal128(-5000, 27, 2),
                    ScalarValue::Decimal128(huge, 27, 2),
                    ScalarValue::Null(DataType::Decimal(27, 2)),
                    ScalarValue::Null(DataType::Decimal(27, 2)),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(-40),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(7),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(1.5),
                    ScalarValue::Float64(2.5),
                    ScalarValue::Null(DataType::Float64),
                    ScalarValue::Float64(-3.0),
                    ScalarValue::Null(DataType::Float64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("b".into()),
                    ScalarValue::Utf8("a".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("z".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Boolean(false),
                    ScalarValue::Boolean(true),
                    ScalarValue::Null(DataType::Boolean),
                    ScalarValue::Null(DataType::Boolean),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let agg = |func: AggFunc, arg: Option<&str>, data_type: DataType| Expr::Aggregate {
        func,
        args: arg.into_iter().map(goose_ir::col).collect(),
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type,
        ignore_nulls: false,
        limit: None,
    };
    let aggr_exprs = vec![
        agg(AggFunc::Count, None, DataType::Int64),
        agg(AggFunc::Count, Some("int_v"), DataType::Int64),
        agg(AggFunc::Sum, Some("dec_v"), DataType::Decimal(38, 2)),
        agg(AggFunc::Avg, Some("dec_v"), DataType::Float64),
        agg(AggFunc::Sum, Some("int_v"), DataType::Int64),
        agg(AggFunc::Avg, Some("int_v"), DataType::Float64),
        agg(AggFunc::Sum, Some("flt_v"), DataType::Float64),
        agg(AggFunc::Avg, Some("flt_v"), DataType::Float64),
        agg(AggFunc::Min, Some("int_v"), DataType::Int64),
        agg(AggFunc::Max, Some("str_v"), DataType::Utf8),
        agg(AggFunc::BoolAnd, Some("bool_v"), DataType::Boolean),
        agg(AggFunc::BoolOr, Some("bool_v"), DataType::Boolean),
    ];
    let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
    let mut final_fields = vec![Field::new("k", DataType::Int64, false)];
    for (i, e) in aggr_exprs.iter().enumerate() {
        let spec = crate::operators::hash_agg::AggSpec::from_expr(e, &in_schema).unwrap();
        partial_fields.extend(spec.partial_fields(i));
        final_fields.push(Field::new(format!("a{i}"), spec.output_type.clone(), true));
    }
    let partial_schema = Arc::new(Schema::new(partial_fields));
    let final_schema = Arc::new(Schema::new(final_fields));
    let group_exprs = vec![goose_ir::col("k")];

    let partial_exec = HashAggExec::new(
        group_exprs.clone(),
        &aggr_exprs,
        &in_schema,
        HashAggMode::Partial,
        Arc::clone(&partial_schema),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(partial_exec.can_bypass_partial());

    let bypassed = partial_exec
        .project_raw_to_partial(&batch, &partial_schema, |_, c| Ok(c))
        .unwrap();

    let mut p_state = partial_exec.new_driver_state();
    partial_exec.ingest_batch(&mut p_state, &batch).unwrap();
    let mut p_res = MemoryReservation::new(None, "test_partial");
    let mut ref_partials = Vec::new();
    p_state
        .for_each_batch(
            &partial_exec,
            &partial_schema,
            &HashAggMode::Partial,
            1024,
            &mut p_res,
            |b, _| {
                ref_partials.push(b);
                Ok(())
            },
        )
        .unwrap();

    let run_final = |batches: Vec<RowVector>| -> Vec<Vec<ScalarValue>> {
        let final_exec = HashAggExec::new(
            group_exprs.clone(),
            &aggr_exprs,
            &partial_schema,
            HashAggMode::Final,
            Arc::clone(&final_schema),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let mut f_state = final_exec.new_driver_state();
        for b in batches {
            final_exec.ingest_batch(&mut f_state, &b).unwrap();
        }
        let mut f_res = MemoryReservation::new(None, "test_final");
        let mut out = Vec::new();
        f_state
            .for_each_batch(
                &final_exec,
                &final_schema,
                &HashAggMode::Final,
                1024,
                &mut f_res,
                |b, _| {
                    out.push(b);
                    Ok(())
                },
            )
            .unwrap();
        let mut rows = Vec::new();
        for b in out {
            for r in 0..b.num_rows {
                rows.push(b.get_row(r));
            }
        }
        rows.sort_by_key(|r| match r[0] {
            ScalarValue::Int64(v) => v,
            _ => unreachable!(),
        });
        rows
    };

    let expected = run_final(ref_partials);
    let actual = run_final(vec![bypassed]);
    assert_eq!(actual, expected);
}

#[test]
fn strided_probe_morsel_indices_covers_full_shard_evenly_and_deterministically() {
    let idx80 = strided_probe_morsel_indices(80, PARTIAL_BYPASS_MAX_PROBE_MORSELS);
    assert_eq!(
        idx80,
        vec![0, 10, 20, 30, 40, 50, 60, 70, 1, 11, 21, 31, 41, 51, 61, 71]
    );
    assert_eq!(
        strided_probe_morsel_indices(4, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
        vec![0, 1, 2, 3]
    );
    assert_eq!(
        strided_probe_morsel_indices(2, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
        vec![0, 1]
    );
    assert_eq!(
        strided_probe_morsel_indices(0, PARTIAL_BYPASS_MAX_PROBE_MORSELS),
        Vec::<usize>::new()
    );
}

#[test]
fn strided_probe_bypasses_date_sorted_shard_and_leaves_morsels_intact() {
    use std::sync::atomic::AtomicUsize;

    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    // 32 morsels × 10,000 rows = 320,000 rows ordered by month (0..8).
    // Each month has 40,000 rows drawn from 38,000 distinct keys (~95% global uniqueness across
    // all 8 months = ~304,000 distinct groups, matching date-sorted fact tables grouped by
    // month). A leading-prefix 16,384-row probe sees only month 0 (Chao1 ≈ 38,000 → 12%
    // predicted uniqueness → false reject), whereas the 8-slot strided probe samples
    // all 8 months evenly (Chao1 ≈ 304,000 → ~95% predicted uniqueness → bypass).
    let schema = Arc::new(Schema::new(vec![
        Field::new("month", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let morsel_rows = 10_000usize;
    let num_morsels = 32usize;
    let mut batches = Vec::with_capacity(num_morsels);
    for m in 0..num_morsels {
        let month = (m / 4) as i64;
        let month_offset = (m % 4) * morsel_rows;
        let mut months = Vec::with_capacity(morsel_rows);
        let mut keys = Vec::with_capacity(morsel_rows);
        let mut vals = Vec::with_capacity(morsel_rows);
        for r in 0..morsel_rows {
            months.push(ScalarValue::Int64(month));
            // Deterministic pseudo-random key in 0..38_000 within each month.
            let idx = (month_offset + r) as u64;
            let key = (idx.wrapping_mul(2_654_435_761) >> 16) % 38_000;
            keys.push(ScalarValue::Int64(key as i64));
            vals.push(ScalarValue::Int64(1));
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &months).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let table = Arc::new(MemoryTableSource::new(
        "sorted_sales",
        schema.as_ref().clone(),
        batches,
    ));
    let (morsels, _) = table
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], morsel_rows))
        .unwrap();
    assert_eq!(morsels.len(), num_morsels);

    let aggr_exprs = vec![Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![goose_ir::col("v")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    }];
    let mut partial_fields = vec![
        Field::new("month", DataType::Int64, false),
        Field::new("k", DataType::Int64, false),
    ];
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_exprs[0], &schema).unwrap();
    partial_fields.extend(spec.partial_fields(0));
    let partial_schema = Arc::new(Schema::new(partial_fields));
    let agg_exec = HashAggExec::new(
        vec![goose_ir::col("month"), goose_ir::col("k")],
        &aggr_exprs,
        &schema,
        HashAggMode::Partial,
        Arc::clone(&partial_schema),
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(agg_exec.can_bypass_partial());

    let source = PipelineSource::Table {
        source: table.clone() as Arc<dyn TableSource>,
        morsels: ScanMorsels::Fixed(morsels),
        output_schema: Arc::clone(&schema),
        infallible_filters: true,
        metrics: OperatorMetrics::new_arc(),
        name: "MorselScanExec (sorted_sales)".into(),
        scan_table: "sorted_sales".into(),
        rf_meta: Default::default(),
        scan_pass: None,
        topn: None,
    };
    let cfg = ExecutionConfig::default().with_batch_size(2_048);
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let mut dicts = Vec::new();
    let step =
        try_bypass_partial_for_shuffle(&agg_exec, &mut dicts, &partial_schema, &source, &[], &ctx)
            .unwrap();
    assert!(
        matches!(step, Some(StreamStep::PartialPassthrough { .. })),
        "strided probe must bypass date-sorted high-cardinality shard"
    );
    // Verify `fixed` morsels remain completely intact and re-reading covers 100% of rows once.
    let PipelineSource::Table {
        morsels: ScanMorsels::Fixed(fixed),
        ..
    } = &source
    else {
        unreachable!();
    };
    assert_eq!(fixed.len(), num_morsels);
    let total_re_read = AtomicUsize::new(0);
    for m in fixed {
        table
            .read_morsel_streaming(m, 4_096, usize::MAX, &mut |b| {
                total_re_read.fetch_add(b.num_rows, std::sync::atomic::Ordering::Relaxed);
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(
        total_re_read.load(std::sync::atomic::Ordering::Relaxed),
        num_morsels * morsel_rows
    );
}

#[test]
fn strided_probe_caps_raw_rows_on_low_selectivity_and_rejects_medium_cardinality() {
    use std::any::Any;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    struct CountingSource {
        inner: MemoryTableSource,
        raw_rows_read: Arc<AtomicUsize>,
    }
    impl TableSource for CountingSource {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
        fn read_morsel_streaming(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
            headroom: usize,
            emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
        ) -> exn::Result<(), IoError> {
            let counter = Arc::clone(&self.raw_rows_read);
            self.inner
                .read_morsel_streaming(morsel, batch_size, headroom, &mut |batch| {
                    counter.fetch_add(batch.active_rows(), Ordering::Relaxed);
                    emit(batch)
                })
        }
    }

    // 16 morsels × 32,768 rows = 524,288 rows; filter passes only 0.5% (~2,600 rows total).
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let morsel_rows = 32_768usize;
    let num_morsels = 16usize;
    let mut batches = Vec::with_capacity(num_morsels);
    for m in 0..num_morsels {
        let ks: Vec<_> = (0..morsel_rows)
            .map(|r| ScalarValue::Int64((m * morsel_rows + r) as i64))
            .collect();
        let vs: Vec<_> = (0..morsel_rows)
            .map(|r| ScalarValue::Int64((r % 200) as i64))
            .collect();
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let raw_read = Arc::new(AtomicUsize::new(0));
    let counting = Arc::new(CountingSource {
        inner: MemoryTableSource::new("sparse", schema.as_ref().clone(), batches),
        raw_rows_read: Arc::clone(&raw_read),
    });
    let (morsels, _) = counting
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], morsel_rows))
        .unwrap();
    let aggr_exprs = vec![Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    }];
    let mut partial_fields = vec![Field::new("k", DataType::Int64, false)];
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&aggr_exprs[0], &schema).unwrap();
    partial_fields.extend(spec.partial_fields(0));
    let partial_schema = Arc::new(Schema::new(partial_fields));
    let agg_exec = HashAggExec::new(
        vec![goose_ir::col("k")],
        &aggr_exprs,
        &schema,
        HashAggMode::Partial,
        Arc::clone(&partial_schema),
        2,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(agg_exec.can_bypass_partial());
    let source = PipelineSource::Table {
        source: counting as Arc<dyn TableSource>,
        morsels: ScanMorsels::Fixed(morsels),
        output_schema: Arc::clone(&schema),
        infallible_filters: true,
        metrics: OperatorMetrics::new_arc(),
        name: "MorselScanExec (sparse)".into(),
        scan_table: "sparse".into(),
        rf_meta: Default::default(),
        scan_pass: None,
        topn: None,
    };
    let filter_step = StreamStep::Filter {
        op: crate::operators::filter::FilterOp::new(
            goose_ir::col("v").eq(goose_ir::lit(0i64)),
            0.5,
            OperatorMetrics::new_arc(),
        ),
        name: "FilterExec".into(),
    };
    let cfg = ExecutionConfig::default().with_batch_size(4_096);
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let mut dicts = Vec::new();
    let step = try_bypass_partial_for_shuffle(
        &agg_exec,
        &mut dicts,
        &partial_schema,
        &source,
        &[filter_step],
        &ctx,
    )
    .unwrap();
    assert!(step.is_none(), "low-selectivity scan must not bypass");
    let read = raw_read.load(Ordering::Relaxed);
    assert!(read > 0, "probe must actually read raw rows");
    assert!(
        read <= PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS + 4_096,
        "single-threaded probe read {read} raw rows, exceeding cap {}",
        PARTIAL_BYPASS_MAX_PROBE_RAW_ROWS
    );
}

#[test]
fn streaming_partial_driver_cap_scales_with_memory_capacity() {
    let cases: &[(Option<usize>, usize)] = &[
        (Some(256 << 20), 32 << 20),
        (Some(2 << 30), 32 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(8 << 30), 128 << 20),
        #[cfg(target_pointer_width = "64")]
        (Some(16 << 30), 256 << 20),
        (None, 64 << 20),
    ];
    for &(capacity, cap) in cases {
        let _guard = goose_ir::GlobalContext::isolated()
            .cgroup_memory_limit_bytes(capacity)
            .build()
            .enter();
        assert_eq!(streaming_partial_driver_cap(), cap);
    }
}

#[test]
fn streaming_partial_caps_its_table_and_flushes_under_pool_pressure() {
    use goose_exec::memory_pool::MemoryPool;

    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(None)
        .build();
    let _host = host.enter();
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let count = goose_ir::count_star();
    let spec = crate::operators::hash_agg::AggSpec::from_expr(&count, &schema).unwrap();
    let mut fields = vec![Field::new("k", DataType::Int64, false)];
    fields.extend(spec.partial_fields(0));
    let exec = Arc::new(
        HashAggExec::new(
            vec![goose_ir::col("k")],
            &[count],
            &schema,
            HashAggMode::Partial,
            Arc::new(Schema::new(fields)),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );
    let schema = Arc::new(schema);
    let keys = |start: i64| {
        let values: Vec<_> = (start..start + 1000).map(ScalarValue::Int64).collect();
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap()
    };
    let cfg = ExecutionConfig::default();
    let catalog = std::collections::HashMap::new();
    let emitted = Arc::new(parking_lot::Mutex::new(0usize));
    let sink = |pool: &Arc<MemoryPool>| {
        let emitted = emitted.clone();
        PhysicalPullSink::for_output(
            Arc::new(move |batch: RowVector| {
                *emitted.lock() += batch.active_rows();
                Ok(())
            }),
            pool.clone(),
            Arc::default(),
        )
    };

    // A large worker budget no longer lets each driver hold half of it.
    let large = MemoryPool::new(1 << 40);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(large.clone());
    let output = sink(&large);
    let agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 4, &ctx);
    assert_eq!(agg.soft_limit, streaming_partial_driver_cap());
    drop(agg);

    let pool = MemoryPool::new(64 << 20);
    let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
    let output = sink(&pool);
    let mut agg = DriverPartialAgg::new(exec.clone(), PartialSink::Pull(&output), 1, &ctx);
    assert_eq!(agg.soft_limit, 32 << 20);
    agg.ingest(&keys(0), &ctx).unwrap();
    assert!(agg.state.has_groups());
    assert_eq!(*emitted.lock(), 0);
    // A sibling operator leaves less than a quarter of the pool free.
    let mut sibling = MemoryReservation::new(Some(pool.clone()), "sibling");
    sibling
        .try_grow(pool.available_bytes() - pool.limit_bytes() / 4 + 1)
        .unwrap();
    agg.ingest(&keys(1000), &ctx).unwrap();
    assert!(!agg.state.has_groups());
    assert_eq!(*emitted.lock(), 2000);
    drop((agg, sibling));
    assert_eq!(pool.reserved_bytes(), 0);
}
