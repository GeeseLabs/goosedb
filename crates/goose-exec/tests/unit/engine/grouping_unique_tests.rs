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

use goose_exec::ProfileHashAggMode as AggProfile;
use goose_exec::ProfileOperatorKind as Kind;
use goose_ir::Field;
use goose_vector::Bitmap;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;

use super::*;

#[test]
fn unique_group_step_finalizes_only_selected_rows_and_nulls() {
    let config = goose_exec::ExecutionConfig::default();
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let batch = |values: &[Option<i64>]| {
        let values = values
            .iter()
            .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect::<Vec<_>>();
        RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap()
    };
    let palette = batch(&[Some(i64::MAX), Some(i64::MIN)]);
    let keys = Vector::Dictionary(goose_vector::DictionaryVector {
        values: Arc::new(palette.column(0).to_flat()),
        indices: goose_vector::AlignedBuffer::from_slice(&[1, u32::MAX, 0]),
        nulls: Some(Bitmap::from_bools(&[true, false, true])),
    });
    let live = RowVector::new(schema.clone(), vec![keys])
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
            true, true, false,
        ])));
    let metrics = Arc::new(OperatorMetrics::default());
    let child = ExecutionProfileNode {
        kind: Kind::Project,
        rf_meta: Default::default(),
        operator: "Project".into(),
        metrics: metrics.snapshot(),
        children: vec![],
    };
    let agg = HashAggExec::new(
        vec![goose_ir::col("k")],
        &[],
        &schema,
        HashAggMode::Final,
        schema.clone(),
        1,
        metrics,
    )
    .unwrap();
    let source = PipelineSource::replay(
        BatchStream::from_references(vec![live]),
        (*schema).clone(),
        child,
    );
    let step = StreamStep::UniqueGroup {
        agg: Arc::new(agg),
        kind: Kind::HashAgg(AggProfile::Final),
        name: "HashAggExec (unique-passthrough)".into(),
    };
    let result =
        run_decomposed_pipeline(source, vec![step], false, PipelineSinkKind::Collect, &ctx)
            .unwrap();
    let GlobalSinkResult::Batches(out) = result.sink_result else {
        unreachable!()
    };
    assert_eq!(out.num_rows(), 2);
    assert_eq!(
        (
            result.profile.metrics.rows_in,
            result.profile.metrics.rows_out
        ),
        (2, 2)
    );
}

#[test]
fn view_unique_check_declines_row_counts_beyond_u32_row_ids() {
    let config = goose_exec::ExecutionConfig::default();
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog);
    // `row + 1` of the last row would wrap to the empty-slot marker, so the
    // check must decline before reading a single row.
    for num_rows in [u32::MAX as usize, u32::MAX as usize + 1, usize::MAX] {
        let result = verify_view_slice_unique(
            num_rows,
            None,
            |_| unreachable!("no row is hashed"),
            |_, _| unreachable!("no row is compared"),
            &ctx,
        )
        .unwrap();
        assert_eq!(result, BuildColUniqueCheck::Unsupported);
    }
}

#[test]
fn verify_build_column_unique_handles_utf8_int_dict_nulls_and_duplicates() {
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(4);
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog);

    // 1. Parallel Utf8 (> 4096 rows) with 1 NULL -> Unique.
    let n = 6000usize;
    let mut utf8_vals: Vec<ScalarValue> = (0..n - 1)
        .map(|i| ScalarValue::Utf8(format!("CUST-{i:08}-PAYLOAD")))
        .collect();
    utf8_vals.push(ScalarValue::Null(DataType::Utf8));
    let vec_unique = Vector::from_scalars(&DataType::Utf8, &utf8_vals).unwrap();
    assert_eq!(
        verify_build_column_unique(&vec_unique, n, &ctx).unwrap(),
        BuildColUniqueCheck::Unique
    );

    // 2. Duplicate Utf8 beyond prefix boundary -> Duplicate.
    let mut utf8_dup = utf8_vals.clone();
    utf8_dup[5500] = utf8_vals[100].clone();
    let vec_dup = Vector::from_scalars(&DataType::Utf8, &utf8_dup).unwrap();
    assert_eq!(
        verify_build_column_unique(&vec_dup, n, &ctx).unwrap(),
        BuildColUniqueCheck::Duplicate
    );

    // 3. Multiple NULLs in Utf8 beyond prefix boundary -> MultipleNulls.
    let mut utf8_nulls = utf8_vals.clone();
    utf8_nulls[5000] = ScalarValue::Null(DataType::Utf8);
    let vec_nulls = Vector::from_scalars(&DataType::Utf8, &utf8_nulls).unwrap();
    assert_eq!(
        verify_build_column_unique(&vec_nulls, n, &ctx).unwrap(),
        BuildColUniqueCheck::MultipleNulls
    );

    // 4. Parallel Int64 (> 4096 rows): unique, duplicate, and >1 NULL.
    let int_vals: Vec<ScalarValue> = (0..n as i64).map(ScalarValue::Int64).collect();
    let vec_int = Vector::from_scalars(&DataType::Int64, &int_vals).unwrap();
    assert_eq!(
        verify_build_column_unique(&vec_int, n, &ctx).unwrap(),
        BuildColUniqueCheck::Unique
    );
    let mut int_dup = int_vals.clone();
    int_dup[5999] = ScalarValue::Int64(42);
    let vec_int_dup = Vector::from_scalars(&DataType::Int64, &int_dup).unwrap();
    assert_eq!(
        verify_build_column_unique(&vec_int_dup, n, &ctx).unwrap(),
        BuildColUniqueCheck::Duplicate
    );

    // 5. Dictionary with distinct codes holding equal strings -> Duplicate.
    let dict_vals = Arc::new(
        Vector::from_scalars(
            &DataType::Utf8,
            &[
                ScalarValue::Utf8("same".into()),
                ScalarValue::Utf8("same".into()),
            ],
        )
        .unwrap()
        .to_flat(),
    );
    let dict_vec = Vector::Dictionary(goose_vector::DictionaryVector {
        values: dict_vals,
        indices: goose_vector::AlignedBuffer::from_slice(&[0, 1]),
        nulls: None,
    });
    assert_eq!(
        verify_build_column_unique(&dict_vec, 2, &ctx).unwrap(),
        BuildColUniqueCheck::Duplicate
    );

    // 6. Constant vector with >= 2 rows.
    assert_eq!(
        verify_build_column_unique(
            &Vector::new_constant(ScalarValue::Utf8("x".into()), 3),
            3,
            &ctx
        )
        .unwrap(),
        BuildColUniqueCheck::Duplicate
    );
    assert_eq!(
        verify_build_column_unique(
            &Vector::new_constant(ScalarValue::Null(DataType::Utf8), 2),
            2,
            &ctx
        )
        .unwrap(),
        BuildColUniqueCheck::MultipleNulls
    );
}

#[test]
fn final_agg_build_col_unique_bypass_proves_and_falls_back_soundly() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;

    let make_field =
        |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
    let collect_profile_ops = |node: &ExecutionProfileNode| -> Vec<String> {
        let mut out = Vec::new();
        fn walk(n: &ExecutionProfileNode, out: &mut Vec<String>) {
            out.push(n.operator.clone());
            for ch in &n.children {
                walk(ch, out);
            }
        }
        walk(node, &mut out);
        out
    };
    type OutRow = (Option<String>, i32, i64);
    let collect_results = |batches: &[RowVector]| -> Vec<OutRow> {
        let mut rows = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let id = match b.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s),
                    other => panic!("unexpected id {other:?}"),
                };
                let yr = match b.column(1).get_scalar(r) {
                    ScalarValue::Int32(v) => v,
                    other => panic!("unexpected yr {other:?}"),
                };
                let sum = match b.column(2).get_scalar(r) {
                    ScalarValue::Float64(v) => v as i64,
                    other => panic!("unexpected sum {other:?}"),
                };
                rows.push((id, yr, sum));
            }
        }
        rows.sort();
        rows
    };

    // Helper builds: Partial HashAgg(sk, yr -> SUM(amt)) -> Join(customer) -> Project(id, yr,
    // sum) -> Final HashAgg(id, yr -> SUM(amt)).
    let run_shape = |join_type: JoinType,
                     fact_rows: Vec<(i32, i32, i64)>,
                     dim_rows: Vec<(i32, Option<String>)>|
     -> (Vec<OutRow>, Vec<String>) {
        let f_sk = make_field("ss_customer_sk", DataType::Int32);
        let f_yr = make_field("d_year", DataType::Int32);
        let f_amt = make_field("amt", DataType::Float64);
        let fact_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), f_amt.clone()]);

        let d_sk = make_field("c_customer_sk", DataType::Int32);
        let d_id = make_field("c_customer_id", DataType::Utf8);
        let dim_schema = Schema::new(vec![d_sk.clone(), d_id.clone()]);

        let p_sum = make_field("partial_sum", DataType::Float64);
        let partial_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), p_sum.clone()]);

        let join_schema = Schema::new(vec![
            f_sk.clone(),
            f_yr.clone(),
            p_sum.clone(),
            d_sk.clone(),
            d_id.clone(),
        ]);
        let proj_schema = Schema::new(vec![d_id.clone(), f_yr.clone(), p_sum.clone()]);
        let final_sum = make_field("total", DataType::Float64);
        let final_schema = Schema::new(vec![d_id.clone(), f_yr.clone(), final_sum]);

        let sum_expr = goose_ir::sum(col_ref(&f_amt));
        let partial_plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Values {
                schema: fact_schema,
                rows: fact_rows
                    .into_iter()
                    .map(|(sk, yr, amt)| {
                        vec![
                            ScalarValue::Int32(sk),
                            ScalarValue::Int32(yr),
                            ScalarValue::Float64(amt as f64),
                        ]
                    })
                    .collect(),
            }),
            group_exprs: vec![col_ref(&f_sk), col_ref(&f_yr)],
            aggr_exprs: vec![sum_expr.clone()],
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: partial_schema,
        };
        let dim_plan = PhysicalPlan::Values {
            schema: dim_schema,
            rows: dim_rows
                .into_iter()
                .map(|(sk, id)| {
                    vec![
                        ScalarValue::Int32(sk),
                        id.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                    ]
                })
                .collect(),
        };
        let join_plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(partial_plan),
            right: Box::new(dim_plan),
            join_type,
            on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema,
            output_projection: None,
        };
        let proj_plan = PhysicalPlan::Project {
            input: Box::new(join_plan),
            exprs: vec![col_ref(&d_id), col_ref(&f_yr), col_ref(&p_sum)],
            schema: proj_schema,
        };
        let mut final_plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(proj_plan),
            group_exprs: vec![col_ref(&d_id), col_ref(&f_yr)],
            aggr_exprs: vec![sum_expr],
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: final_schema,
        };

        let cfg = goose_exec::ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(256 * 1024 * 1024));
        let catalog = std::collections::HashMap::new();
        goose_exec::planner::grouping::prepare(&mut final_plan, &catalog);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = crate::engine::execute_physical_plan(&final_plan, &ctx).unwrap();
        (
            collect_results(&batches),
            collect_profile_ops(profile.root.as_ref().unwrap()),
        )
    };

    // Case 1: Positive Inner join with > 4096 unique build rows + 1 NULL ->
    // unique_bypass=proved.
    let mut dim_large: Vec<(i32, Option<String>)> = (1..=5000)
        .map(|sk| (sk, Some(format!("C{sk:06}"))))
        .collect();
    dim_large.push((5001, None));
    let fact_pos = vec![
        (1, 2001, 10),
        (1, 2001, 15),
        (1, 2002, 7),
        (5001, 2001, 100),
        (5001, 2001, 23),
    ];
    let (rows, ops) = run_shape(JoinType::Inner, fact_pos, dim_large);
    assert_eq!(
        rows,
        vec![
            (None, 2001, 123),
            (Some("C000001".into()), 2001, 25),
            (Some("C000001".into()), 2002, 7),
        ]
    );
    assert!(
        ops.iter().any(|op| op.contains("unique_bypass=proved")),
        "expected unique_bypass=proved in profile ops: {ops:?}"
    );

    // Case 2: Counterexample — duplicate c_customer_id on build side -> fallback(duplicate) and
    // merge!
    let dim_dup_id = vec![
        (1, Some("DUP".into())),
        (2, Some("DUP".into())),
        (3, Some("UNIQ".into())),
    ];
    let fact_dup = vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)];
    let (rows, ops) = run_shape(JoinType::Inner, fact_dup, dim_dup_id);
    assert_eq!(
        rows,
        vec![
            (Some("DUP".into()), 2001, 30),
            (Some("UNIQ".into()), 2001, 5),
        ]
    );
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
        "expected fallback(duplicate) in profile ops: {ops:?}"
    );

    // Case 3: Counterexample — >= 2 NULL c_customer_id on build side -> fallback(nulls>1) and
    // merge!
    let dim_two_nulls = vec![(1, None), (2, None), (3, Some("OK".into()))];
    let fact_nulls = vec![(1, 2001, 11), (2, 2001, 22), (3, 2001, 33)];
    let (rows, ops) = run_shape(JoinType::Inner, fact_nulls, dim_two_nulls);
    assert_eq!(rows, vec![(None, 2001, 33), (Some("OK".into()), 2001, 33)]);
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=fallback(nulls>1)")),
        "expected fallback(nulls>1) in profile ops: {ops:?}"
    );

    // Case 4: Counterexample — Left join with unmatched probe rows producing multiple NULLs
    // must NEVER bypass and must merge unmatched rows into one NULL group!
    let dim_small = vec![(1, Some("C1".into()))];
    let fact_left = vec![(1, 2001, 10), (99, 2001, 40), (100, 2001, 60)];
    let (rows, ops) = run_shape(JoinType::Left, fact_left, dim_small);
    assert_eq!(rows, vec![(None, 2001, 100), (Some("C1".into()), 2001, 10)]);
    assert!(
        ops.iter().all(|op| !op.contains("unique_bypass=proved")),
        "Left join must never take unique_bypass=proved: {ops:?}"
    );

    // Case 5: Counterexample — non-unique build join key c_customer_sk must NEVER bypass!
    let dim_dup_sk = vec![(1, Some("A".into())), (1, Some("B".into()))];
    let fact_dup_sk = vec![(1, 2001, 7)];
    let (rows, ops) = run_shape(JoinType::Inner, fact_dup_sk, dim_dup_sk);
    assert_eq!(
        rows,
        vec![(Some("A".into()), 2001, 7), (Some("B".into()), 2001, 7)]
    );
    assert!(
        ops.iter().all(|op| !op.contains("unique_bypass=proved")),
        "non-unique build join key must never take unique_bypass=proved: {ops:?}"
    );

    // Case 6: Counterexample — first 4,096 build rows are all distinct (passes prefix
    // pre-check and enters the full parallel 2-phase hash scan), then a late duplicate
    // appears at row 5,000. Must abort mid-scan, fall back cleanly to normal Final
    // HashAgg (`fallback(duplicate)`), and merge both sk rows into one exact sum.
    let mut dim_late_dup: Vec<(i32, Option<String>)> = (1..=5000)
        .map(|sk| (sk, Some(format!("LATE-{sk:06}"))))
        .collect();
    dim_late_dup[4999].1 = Some("LATE-000100".into()); // duplicates sk=100 after row 4,096
    let fact_late_dup = vec![(100, 2001, 40), (5000, 2001, 60), (4999, 2001, 15)];
    let (rows, ops) = run_shape(JoinType::Inner, fact_late_dup, dim_late_dup);
    assert_eq!(
        rows,
        vec![
            (Some("LATE-000100".into()), 2001, 100),
            (Some("LATE-004999".into()), 2001, 15),
        ]
    );
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
        "late duplicate past prefix must fall back cleanly: {ops:?}"
    );

    // Case 7: Counterexample — first 4,096 build rows have only 1 NULL, then a 2nd NULL
    // appears at row 5,000 (past prefix pre-check). Must fall back cleanly to normal Final
    // HashAgg (`fallback(nulls>1)`) and merge both NULL rows accurately.
    let mut dim_late_null: Vec<(i32, Option<String>)> = (1..=5000)
        .map(|sk| (sk, Some(format!("N-{sk:06}"))))
        .collect();
    dim_late_null[50].1 = None;
    dim_late_null[4999].1 = None;
    let fact_late_null = vec![(51, 2001, 13), (5000, 2001, 29), (1, 2001, 7)];
    let (rows, ops) = run_shape(JoinType::Inner, fact_late_null, dim_late_null);
    assert_eq!(
        rows,
        vec![(None, 2001, 42), (Some("N-000001".into()), 2001, 7)]
    );
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=fallback(nulls>1)")),
        "late 2nd NULL past prefix must fall back cleanly: {ops:?}"
    );
}

#[test]
fn speculative_unique_bypass_prunes_dead_scan_cols_and_falls_back_soundly() {
    use std::sync::Mutex;

    use goose_ir::TableScanSpec;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    struct RecordingDimTable {
        inner: MemoryTableSource,
        recorded_projections: Arc<Mutex<Vec<Option<Vec<usize>>>>>,
    }

    impl TableSource for RecordingDimTable {
        fn as_any(&self) -> &dyn std::any::Any {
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
        fn supports_unprojected_filters(&self) -> bool {
            true
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            self.recorded_projections
                .lock()
                .unwrap()
                .push(req.projection.map(|p| p.to_vec()));
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            target_batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            self.inner.read_morsel(morsel, target_batch_size)
        }
    }

    let make_field =
        |name: &str, dt: DataType| Field::new(name, dt, true).with_id(next_column_id());
    let collect_profile_ops = |node: &ExecutionProfileNode| -> Vec<String> {
        let mut out = Vec::new();
        fn walk(n: &ExecutionProfileNode, out: &mut Vec<String>) {
            out.push(n.operator.clone());
            for ch in &n.children {
                walk(ch, out);
            }
        }
        walk(node, &mut out);
        out
    };
    type OutRow = (Option<String>, i32, i64);
    let collect_results = |batches: &[RowVector], include_id: bool| -> Vec<OutRow> {
        let mut rows = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let (id, yr_col, sum_col) = if include_id {
                    let id = match b.column(0).get_scalar(r) {
                        ScalarValue::Null(_) => None,
                        ScalarValue::Utf8(s) => Some(s),
                        other => panic!("unexpected id {other:?}"),
                    };
                    (id, 1, 2)
                } else {
                    (None, 0, 1)
                };
                let yr = match b.column(yr_col).get_scalar(r) {
                    ScalarValue::Int32(v) => v,
                    other => panic!("unexpected yr {other:?}"),
                };
                let sum = match b.column(sum_col).get_scalar(r) {
                    ScalarValue::Float64(v) => v as i64,
                    other => panic!("unexpected sum {other:?}"),
                };
                rows.push((id, yr, sum));
            }
        }
        rows.sort();
        rows
    };

    // Dim rows: (sk, id, first_name, email)
    let run_case = |fact_rows: Vec<(i32, i32, i64)>,
                    dim_rows: Vec<(i32, Option<&str>, &str, &str)>,
                    project_id: bool|
     -> (Vec<OutRow>, Vec<String>, Vec<Option<Vec<usize>>>) {
        let f_sk = make_field("ss_customer_sk", DataType::Int32);
        let f_yr = make_field("d_year", DataType::Int32);
        let f_amt = make_field("amt", DataType::Float64);
        let fact_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), f_amt.clone()]);

        let d_sk = make_field("c_customer_sk", DataType::Int32);
        let d_id = make_field("c_customer_id", DataType::Utf8);
        let d_first = make_field("c_first_name", DataType::Utf8);
        let d_email = make_field("c_email_address", DataType::Utf8);
        let dim_schema = Schema::new(vec![
            d_sk.clone(),
            d_id.clone(),
            d_first.clone(),
            d_email.clone(),
        ]);

        let num_dim = dim_rows.len();
        let sk_vec = Vector::from_scalars(
            &DataType::Int32,
            &dim_rows
                .iter()
                .map(|(sk, _, _, _)| ScalarValue::Int32(*sk))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let id_vec = Vector::from_scalars(
            &DataType::Utf8,
            &dim_rows
                .iter()
                .map(|(_, id, _, _)| {
                    id.map_or(ScalarValue::Null(DataType::Utf8), |s| {
                        ScalarValue::Utf8(s.into())
                    })
                })
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let first_vec = Vector::from_scalars(
            &DataType::Utf8,
            &dim_rows
                .iter()
                .map(|(_, _, f, _)| ScalarValue::Utf8((*f).into()))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let email_vec = Vector::from_scalars(
            &DataType::Utf8,
            &dim_rows
                .iter()
                .map(|(_, _, _, e)| ScalarValue::Utf8((*e).into()))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let dim_batch = RowVector::new_with_rows(
            Arc::new(dim_schema.clone()),
            vec![sk_vec, id_vec, first_vec, email_vec],
            num_dim,
        )
        .unwrap();

        let recorded = Arc::new(Mutex::new(Vec::new()));
        let table: Arc<dyn TableSource> = Arc::new(RecordingDimTable {
            inner: MemoryTableSource::new(
                "recording_customer",
                dim_schema.clone(),
                vec![dim_batch],
            ),
            recorded_projections: Arc::clone(&recorded),
        });

        let p_sum = make_field("partial_sum", DataType::Float64);
        let partial_schema = Schema::new(vec![f_sk.clone(), f_yr.clone(), p_sum.clone()]);
        let join_schema = Schema::new(vec![
            f_sk.clone(),
            f_yr.clone(),
            p_sum.clone(),
            d_sk.clone(),
            d_id.clone(),
            d_first.clone(),
            d_email.clone(),
        ]);
        let inner_proj_schema = Schema::new(vec![
            d_id.clone(),
            d_first.clone(),
            d_email.clone(),
            f_yr.clone(),
            p_sum.clone(),
        ]);
        let final_sum = make_field("total", DataType::Float64);
        let final_schema = Schema::new(vec![
            d_id.clone(),
            d_first.clone(),
            d_email.clone(),
            f_yr.clone(),
            final_sum.clone(),
        ]);

        let sum_expr = goose_ir::sum(col_ref(&f_amt));
        let partial_plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Values {
                schema: fact_schema,
                rows: fact_rows
                    .into_iter()
                    .map(|(sk, yr, amt)| {
                        vec![
                            ScalarValue::Int32(sk),
                            ScalarValue::Int32(yr),
                            ScalarValue::Float64(amt as f64),
                        ]
                    })
                    .collect(),
            }),
            group_exprs: vec![col_ref(&f_sk), col_ref(&f_yr)],
            aggr_exprs: vec![sum_expr.clone()],
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: partial_schema,
        };
        let mut dim_spec = TableScanSpec::new("recording_customer", dim_schema);
        dim_spec.projection = Some(vec![0, 1, 2, 3]);
        let dim_scan = PhysicalPlan::Scan { spec: dim_spec };
        let join_plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(partial_plan),
            right: Box::new(dim_scan),
            join_type: JoinType::Inner,
            on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
            null_equals_null: vec![false],
            filter: None,
            schema: join_schema,
            output_projection: None,
        };
        let inner_proj = PhysicalPlan::Project {
            input: Box::new(join_plan),
            exprs: vec![
                col_ref(&d_id),
                col_ref(&d_first),
                col_ref(&d_email),
                col_ref(&f_yr),
                col_ref(&p_sum),
            ],
            schema: inner_proj_schema,
        };
        let final_plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(inner_proj),
            group_exprs: vec![
                col_ref(&d_id),
                col_ref(&d_first),
                col_ref(&d_email),
                col_ref(&f_yr),
            ],
            aggr_exprs: vec![sum_expr],
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: final_schema,
        };
        // Outer Project drops dead group keys c_first_name and c_email_address (and optionally
        // c_customer_id).
        let (outer_exprs, outer_schema) = if project_id {
            (
                vec![col_ref(&d_id), col_ref(&f_yr), col_ref(&final_sum)],
                Schema::new(vec![d_id.clone(), f_yr.clone(), final_sum.clone()]),
            )
        } else {
            (
                vec![col_ref(&f_yr), col_ref(&final_sum)],
                Schema::new(vec![f_yr.clone(), final_sum.clone()]),
            )
        };
        let mut top_plan = PhysicalPlan::Project {
            input: Box::new(final_plan),
            exprs: outer_exprs,
            schema: outer_schema,
        };

        let cfg = goose_exec::ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(Some(256 * 1024 * 1024));
        let catalog = std::collections::HashMap::from([("recording_customer".into(), table)]);
        goose_exec::planner::grouping::prepare(&mut top_plan, &catalog);
        let ctx = ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = crate::engine::execute_physical_plan(&top_plan, &ctx).unwrap();
        let projs = recorded.lock().unwrap().clone();
        (
            collect_results(&batches, project_id),
            collect_profile_ops(profile.root.as_ref().unwrap()),
            projs,
        )
    };

    // Case 1: Unique c_customer_id -> speculative pruning drops c_first_name (2) and
    // c_email_address (3) from the TableSource scan projection and proves unique_bypass.
    let (rows, ops, projs) = run_case(
        vec![(1, 2001, 10), (1, 2001, 15), (2, 2002, 7)],
        vec![
            (1, Some("C1"), "Alice", "a@example.com"),
            (2, Some("C2"), "Bob", "b@example.com"),
            (3, None, "NullId", "n@example.com"),
        ],
        true,
    );
    assert_eq!(
        rows,
        vec![(Some("C1".into()), 2001, 25), (Some("C2".into()), 2002, 7)]
    );
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=proved") && op.contains("pruned_cols=")),
        "expected speculative pruned unique_bypass=proved: {ops:?}"
    );
    assert_eq!(
        projs,
        vec![Some(vec![0, 1])],
        "dead columns (2, 3) must never be requested from TableSource"
    );

    // Case 2: Duplicate c_customer_id with DISTINCT dead c_email_address -> speculative
    // attempt falls back cleanly to unpruned scan so distinct emails stay separate groups.
    let (rows, _ops, projs) = run_case(
        vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)],
        vec![
            (1, Some("DUP"), "Same", "a@example.com"),
            (2, Some("DUP"), "Same", "b@example.com"),
            (3, Some("UNIQ"), "Other", "c@example.com"),
        ],
        true,
    );
    assert_eq!(
        rows,
        vec![
            (Some("DUP".into()), 2001, 10),
            (Some("DUP".into()), 2001, 20),
            (Some("UNIQ".into()), 2001, 5),
        ]
    );
    assert_eq!(
        projs,
        vec![Some(vec![0, 1]), Some(vec![0, 1, 2, 3])],
        "expected speculative pruned scan followed by full unpruned fallback scan"
    );

    // Case 3: Duplicate c_customer_id AND duplicate dead columns -> fallback merges groups.
    let (rows, ops, _projs) = run_case(
        vec![(1, 2001, 10), (2, 2001, 20), (3, 2001, 5)],
        vec![
            (1, Some("DUP"), "Same", "same@example.com"),
            (2, Some("DUP"), "Same", "same@example.com"),
            (3, Some("UNIQ"), "Other", "c@example.com"),
        ],
        true,
    );
    assert_eq!(
        rows,
        vec![
            (Some("DUP".into()), 2001, 30),
            (Some("UNIQ".into()), 2001, 5),
        ]
    );
    assert!(
        ops.iter()
            .any(|op| op.contains("unique_bypass=fallback(duplicate)")),
        "expected fallback(duplicate) when all build keys have duplicates: {ops:?}"
    );

    // Case 4: >1 NULL in c_customer_id with distinct dead c_email_address -> fallback keeps
    // them as separate groups rather than merging them.
    let (rows, _ops, projs) = run_case(
        vec![(1, 2001, 11), (2, 2001, 22), (3, 2001, 33)],
        vec![
            (1, None, "NullA", "a@example.com"),
            (2, None, "NullB", "b@example.com"),
            (3, Some("OK"), "Ok", "c@example.com"),
        ],
        true,
    );
    assert_eq!(
        rows,
        vec![
            (None, 2001, 11),
            (None, 2001, 22),
            (Some("OK".into()), 2001, 33),
        ]
    );
    assert_eq!(projs, vec![Some(vec![0, 1]), Some(vec![0, 1, 2, 3])]);

    // Case 5: Outer Project drops ALL build columns (including c_customer_id) -> static
    // eligibility check declines speculation up front (single scan, zero wasted work).
    let (rows, _ops, projs) = run_case(
        vec![(1, 2001, 10), (2, 2001, 20)],
        vec![
            (1, Some("C1"), "Alice", "a@example.com"),
            (2, Some("C2"), "Bob", "b@example.com"),
        ],
        false,
    );
    assert_eq!(rows, vec![(None, 2001, 10), (None, 2001, 20)]);
    assert_eq!(
        projs,
        vec![Some(vec![0, 1, 2, 3])],
        "static pre-check must skip speculation when no build key survives"
    );
}

#[test]
fn unique_group_finalizes_signed_limbs_only_for_selected_rows() {
    use goose_ir::ScalarValue::Int64;
    use goose_ir::ScalarValue::Null;
    let input = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::nullable("lo", DataType::Int64),
        Field::nullable("hi", DataType::Int64),
    ])
    .with_global_ids();
    let output = Arc::new(
        Schema::from_fields([
            input.field(0).clone(),
            Field::nullable("s", DataType::Int64),
        ])
        .with_global_ids(),
    );
    let rows = goose_test_kit::fixtures::row_batch(
        &input,
        &[
            vec![Int64(1), Int64(2), Int64(3), Int64(4)],
            vec![Int64(-3), Int64(10), Null(DataType::Int64), Int64(7)],
            vec![Int64(-1), Int64(1), Null(DataType::Int64), Int64(0)],
        ],
    );
    for max in [1, usize::MAX] {
        for include_overflow in [false, true] {
            let config = goose_exec::ExecutionConfig {
                max_fused_steps: max,
                ..Default::default()
            };
            let tables = std::collections::HashMap::new();
            let ctx = ExecutionContext::local(&config, &tables);
            let batch =
                rows.clone()
                    .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&[
                        true,
                        include_overflow,
                        true,
                        true,
                    ])));
            let metrics = OperatorMetrics::new_arc();
            let source = PipelineSource::replay(
                BatchStream::from_references(vec![batch]),
                input.clone(),
                ExecutionProfileNode {
                    kind: Kind::Project,
                    rf_meta: Default::default(),
                    operator: "Source".into(),
                    metrics: metrics.snapshot(),
                    children: vec![],
                },
            );
            let agg = HashAggExec::new(
                vec![goose_ir::col_ref(input.field(0))],
                &[goose_ir::sum(goose_ir::col_ref(input.field(1)))],
                &input,
                HashAggMode::Final,
                output.clone(),
                1,
                metrics,
            )
            .unwrap();
            let step = StreamStep::UniqueGroup {
                agg: Arc::new(agg),
                kind: Kind::HashAgg(AggProfile::Final),
                name: "UniqueGroup".into(),
            };
            let result =
                run_decomposed_pipeline(source, vec![step], false, PipelineSinkKind::Collect, &ctx);
            if include_overflow {
                assert_eq!(result.err().unwrap().code, goose_ir::ErrorCode::Overflow);
                continue;
            }
            let GlobalSinkResult::Batches(out) = result.unwrap().sink_result else {
                unreachable!()
            };
            let mut actual = Vec::new();
            while let Some(batch) = out.next_batch().unwrap() {
                actual.extend(goose_test_kit::fixtures::batches_to_rows(&[batch]));
            }
            assert_eq!(
                actual,
                vec![
                    vec![Int64(1), Int64(-3)],
                    vec![Int64(3), Null(DataType::Int64)],
                    vec![Int64(4), Int64(7)]
                ]
            );
        }
    }
}
