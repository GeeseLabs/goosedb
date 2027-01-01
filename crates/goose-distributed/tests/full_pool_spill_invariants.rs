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

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::FrameBound;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_test_kit::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

fn scan(name: &str, schema: &Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    }
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    for batch in batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            out.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
        }
    }
    out
}

fn make_dataset(schema: &Schema, start: i64, rows: usize, pad_len: usize) -> Vec<RowVector> {
    let mut batches = Vec::new();
    let chunk_size = 50usize;
    for chunk in 0..(rows / chunk_size) {
        let mut ks = Vec::with_capacity(chunk_size);
        let mut vs = Vec::with_capacity(chunk_size);
        let mut ps = Vec::with_capacity(chunk_size);
        for i in 0..chunk_size {
            let id = start + (chunk * chunk_size + i) as i64;
            ks.push(ScalarValue::Int64(id % 97));
            vs.push(ScalarValue::Int64((id * 17) % 1009));
            ps.push(ScalarValue::Utf8(format!(
                "p_{id:05}_{}",
                "x".repeat(pad_len)
            )));
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &ps).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    batches
}

fn run_spill_invariant(
    label: &str,
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    ordered: bool,
    limits: &[usize],
) {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(50);
    let ref_ctx = ExecutionContext::local(&cfg, catalog);
    let (ref_batches, _) = execute_physical_plan(plan, &ref_ctx).unwrap();
    let expected = collect_rows(&ref_batches);
    let policy = if ordered {
        ResultPolicy::ordered()
    } else {
        ResultPolicy::unordered()
    };

    let mut observed_spill_success = false;
    for &limit in limits {
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
        let pool = MemoryPool::new(limit);
        let ctx = ExecutionContext::local(&cfg, catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(Arc::clone(&spill));

        let result: Result<Vec<RowVector>, _> =
            execute_physical_plan_stream(plan, &ctx).and_then(|stream| stream.collect());
        match result {
            Ok(batches) => {
                let actual = collect_rows(&batches);
                compare_rows(&expected, &actual, &policy)
                    .unwrap_or_else(|e| panic!("{label} limit={limit} result mismatch: {e}"));
                if spill.bytes_spilled() > 0 {
                    observed_spill_success = true;
                }
            }
            Err(err) => {
                assert_eq!(
                    err.code,
                    ErrorCode::MemoryLimitExceeded,
                    "{label} limit={limit} failed with non-OOM error: {err}"
                );
            }
        }
        assert!(
            pool.peak_bytes() <= pool.limit_bytes(),
            "{label} limit={limit} exceeded pool cap: peak={} > limit={}",
            pool.peak_bytes(),
            pool.limit_bytes()
        );
        drop(spill);
        assert_eq!(
            pool.reserved_bytes(),
            0,
            "{label} limit={limit} leaked {} reserved bytes",
            pool.reserved_bytes()
        );
    }
    assert!(
        observed_spill_success,
        "{label} never succeeded while spilling across limits {limits:?}"
    );
}

#[test]
fn all_spilling_operators_preserve_oracle_and_zero_leak_under_tight_pools() {
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
        Field::new("lp", DataType::Utf8, false),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
        Field::new("rp", DataType::Utf8, false),
    ])
    .with_global_ids();

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l",
                left_schema.clone(),
                make_dataset(&left_schema, 0, 900, 320),
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r",
                right_schema.clone(),
                make_dataset(&right_schema, 450, 900, 320),
            )) as Arc<dyn TableSource>,
        ),
    ]);

    let limits = [64 * 1024, 192 * 1024, 384 * 1024];

    // 1. Sort (external merge sort)
    let sort_plan = PhysicalPlan::Sort {
        input: Box::new(scan("l", &left_schema)),
        exprs: vec![
            SortExpr::new(col_ref(left_schema.field(0)), true, false),
            SortExpr::new(col_ref(left_schema.field(1)), false, false),
            SortExpr::new(col_ref(left_schema.field(2)), true, false),
        ],
    };
    run_spill_invariant("Sort", &sort_plan, &catalog, true, &limits);

    // 2. HashAgg (grouped aggregate with wide string key forcing external partition spill)
    let agg_schema = Schema::new(vec![
        Field::new("lp", DataType::Utf8, false),
        Field::new("sum_lv", DataType::Int64, true),
    ]);
    let agg_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan("l", &left_schema)),
        group_exprs: vec![col_ref(left_schema.field(2))],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col_ref(left_schema.field(1))],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        mode: HashAggMode::Single,
        schema: agg_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };
    run_spill_invariant("HashAgg", &agg_plan, &catalog, false, &limits);

    // 3. HashJoin (Grace hash join spill)
    let join_schema = Schema::new(
        left_schema
            .fields
            .iter()
            .chain(right_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let join_plan = PhysicalPlan::HashJoin {
        left: Box::new(scan("l", &left_schema)),
        right: Box::new(scan("r", &right_schema)),
        on: vec![(
            col_ref(left_schema.field(0)),
            col_ref(right_schema.field(0)),
        )],
        join_type: JoinType::Inner,
        filter: None,
        schema: join_schema,
        output_projection: None,
        null_equals_null: vec![false],
        build_side: goose_exec::planner::BuildSide::Right,
    };
    run_spill_invariant("HashJoin", &join_plan, &catalog, false, &limits);

    // 4. Window (spilled partition sort + sliding frame)
    let mut win_fields = left_schema.fields.clone();
    win_fields.push(Field::new("w_sum", DataType::Int64, true));
    let win_schema = Schema::new(win_fields.into_vec());
    let win_plan = PhysicalPlan::Window {
        input: Box::new(scan("l", &left_schema)),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Sum,
            args: vec![col_ref(left_schema.field(1))],
            partition_by: vec![col_ref(left_schema.field(0))],
            order_by: vec![SortExpr::new(col_ref(left_schema.field(1)), true, false)],
            frame: Some(WindowFrame::Rows {
                start: FrameBound::Preceding(8),
                end: FrameBound::CurrentRow,
            }),
            ignore_nulls: false,
            filter: None,
            data_type: DataType::Int64,
        }],
        partition_limit: None,
        partial: false,
        schema: win_schema,
    };
    run_spill_invariant("Window", &win_plan, &catalog, false, &limits);

    // 5. Lowered INTERSECT (null-safe LeftSemi join + deduplicating HashAgg)
    let set_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(scan("l", &left_schema)),
            right: Box::new(scan("r", &right_schema)),
            on: left_schema
                .fields
                .iter()
                .zip(&right_schema.fields)
                .map(|(l, r)| (col_ref(l), col_ref(r)))
                .collect(),
            join_type: JoinType::LeftSemi,
            filter: None,
            schema: left_schema.clone(),
            output_projection: None,
            null_equals_null: vec![true; left_schema.len()],
            build_side: goose_exec::planner::BuildSide::Right,
        }),
        group_exprs: left_schema.fields.iter().map(col_ref).collect(),
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: left_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };
    run_spill_invariant("SetOperation", &set_plan, &catalog, false, &limits);
}

// ============================================================================
// F4: Reservation-Fault, Adversarial Morsel, Spill & Cancel Differential Fuzzer
// ============================================================================

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    fn gen_bool(&mut self, pct: usize) -> bool {
        self.gen_range(100) < pct
    }

    fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.gen_range(i + 1);
            slice.swap(i, j);
        }
    }
}

/// Custom `TableSource` emitting pre-sliced adversarial morsels (including empty batches,
/// 1-row/boundary sizes, sparse poisoned `SelectivityVector`s, optional permuted emission,
/// and deterministic mid-flight cancellation after the `k`-th morsel read).
struct AdversarialMorselSource {
    name: String,
    schema: Schema,
    batches: Arc<Vec<RowVector>>,
    morsel_order: Vec<usize>,
    cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    cancel_after: Option<usize>,
    reads: std::sync::atomic::AtomicUsize,
}

impl AdversarialMorselSource {
    fn new(
        name: &str,
        schema: Schema,
        batches: Vec<RowVector>,
        morsel_order: Vec<usize>,
        cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
        cancel_after: Option<usize>,
    ) -> Self {
        Self {
            name: name.to_owned(),
            schema,
            batches: Arc::new(batches),
            morsel_order,
            cancel_flag,
            cancel_after,
            reads: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl TableSource for AdversarialMorselSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(
            self.batches
                .iter()
                .map(|b| b.approx_memory_bytes() as u64)
                .sum(),
        )
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<
        (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
        goose_vector::IoError,
    > {
        let proj = req.projection.map(|p| p.to_vec());
        let morsels = self
            .morsel_order
            .iter()
            .map(|&idx| {
                goose_vector::IoMorsel::Memory(goose_vector::MemoryMorsel {
                    batches: Arc::clone(&self.batches),
                    batch_idx: idx,
                    offset: 0,
                    len: self.batches[idx].num_rows,
                    projection: proj.clone(),
                    full_schema: self.schema.clone(),
                })
            })
            .collect();
        let stats = goose_vector::ScanPlanStats {
            total_files: 1,
            total_row_groups: self.batches.len(),
            bytes_scanned: self.estimated_size_bytes().unwrap_or(0),
            ..Default::default()
        };
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
        let read_no = self.reads.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if let (Some(flag), Some(after)) = (&self.cancel_flag, self.cancel_after)
            && read_no >= after
        {
            flag.store(true, std::sync::atomic::Ordering::Release);
        }
        let goose_vector::IoMorsel::Memory(m) = morsel else {
            return Err(goose_vector::IoError::internal("expected MemoryMorsel").into());
        };
        let batch = &self.batches[m.batch_idx];
        let projected = match &m.projection {
            Some(indices) => {
                let proj_schema = Arc::new(
                    m.full_schema
                        .project(indices)
                        .map_err(goose_vector::IoError::from)?,
                );
                let cols = indices.iter().map(|&i| batch.columns[i].clone()).collect();
                let rv = RowVector::new_with_rows(proj_schema, cols, batch.num_rows)
                    .map_err(goose_vector::IoError::from_vector)?;
                match &batch.selection {
                    Some(sel) => rv.with_selection(sel.clone()),
                    None => rv,
                }
            }
            None => batch.clone(),
        };
        Ok(vec![projected])
    }
}

#[derive(Clone, Copy, Debug)]
enum DataProfile {
    ExtremeSkew,
    AllNullKeys,
    MixedNullsAndDups,
    WideStrings,
    EdgeEmptyOrTiny,
}

fn build_rows(
    rng: &mut SplitMix64,
    profile: DataProfile,
    n_rows: usize,
    key_domain: i64,
    pad_len: usize,
) -> Vec<[ScalarValue; 4]> {
    let mut rows = Vec::with_capacity(n_rows);
    for i in 0..n_rows {
        let f = match rng.gen_range(12) {
            0 => ScalarValue::Null(DataType::Float64),
            1 => ScalarValue::Float64(-0.0),
            2 => ScalarValue::Float64(0.0),
            3 => ScalarValue::Float64(f64::NAN),
            4 => ScalarValue::Float64(f64::INFINITY),
            5 => ScalarValue::Float64(f64::NEG_INFINITY),
            _ => ScalarValue::Float64(((rng.gen_range(21) as i64) - 10) as f64 * 0.5),
        };
        let (k, v, s) = match profile {
            DataProfile::ExtremeSkew => {
                let k = if rng.gen_bool(88) {
                    ScalarValue::Int64(0)
                } else if rng.gen_bool(15) {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(rng.gen_range(key_domain.max(1) as usize) as i64)
                };
                let v = ScalarValue::Int64((rng.next_u64() as i64) % 64);
                let s = if rng.gen_bool(75) {
                    ScalarValue::Utf8(format!("hot_{}", "a".repeat(pad_len)))
                } else {
                    ScalarValue::Utf8(format!("k{i}_{}", "b".repeat(pad_len / 2)))
                };
                (k, v, s)
            }
            DataProfile::AllNullKeys => {
                let k = ScalarValue::Null(DataType::Int64);
                let v = if rng.gen_bool(50) {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i as i64) % 19 - 9)
                };
                let s = if rng.gen_bool(80) {
                    ScalarValue::Null(DataType::Utf8)
                } else {
                    ScalarValue::Utf8(format!("n{i}_{}", "z".repeat(pad_len)))
                };
                (k, v, s)
            }
            DataProfile::MixedNullsAndDups => {
                let k = if rng.gen_bool(20) {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(rng.gen_range(key_domain.max(1) as usize) as i64 - 2)
                };
                let v = if rng.gen_bool(15) {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(rng.gen_range(24) as i64 - 12)
                };
                let s = if rng.gen_bool(20) {
                    ScalarValue::Null(DataType::Utf8)
                } else if rng.gen_bool(50) {
                    // Inline short string (<= 12 bytes)
                    ScalarValue::Utf8(format!("s{}", rng.gen_range(16)))
                } else {
                    // Out-of-line wide string (> 12 bytes)
                    ScalarValue::Utf8(format!(
                        "wide_{:03}_{}",
                        rng.gen_range(16),
                        "w".repeat(pad_len)
                    ))
                };
                (k, v, s)
            }
            DataProfile::WideStrings => {
                let k = ScalarValue::Int64(rng.gen_range(key_domain.max(1) as usize) as i64);
                let v = ScalarValue::Int64((i as i64 * 31) % 251);
                let s = ScalarValue::Utf8(format!("wide_{i:04}_{}", "x".repeat(pad_len.max(64))));
                (k, v, s)
            }
            DataProfile::EdgeEmptyOrTiny => {
                let k = if i.is_multiple_of(2) {
                    ScalarValue::Int64(1)
                } else {
                    ScalarValue::Null(DataType::Int64)
                };
                let v = ScalarValue::Int64(i as i64);
                let s = ScalarValue::Utf8(format!("t{i}"));
                (k, v, s)
            }
        };
        rows.push([k, v, s, f]);
    }
    rows
}

fn rows_to_contiguous_batch(schema: &Schema, rows: &[[ScalarValue; 4]]) -> Vec<RowVector> {
    if rows.is_empty() {
        return Vec::new();
    }
    let ks: Vec<_> = rows.iter().map(|r| r[0].clone()).collect();
    let vs: Vec<_> = rows.iter().map(|r| r[1].clone()).collect();
    let ss: Vec<_> = rows.iter().map(|r| r[2].clone()).collect();
    let fs: Vec<_> = rows.iter().map(|r| r[3].clone()).collect();
    vec![
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
                Vector::from_scalars(&DataType::Float64, &fs).unwrap(),
            ],
        )
        .unwrap(),
    ]
}

fn encode_adversarial_column(
    rng: &mut SplitMix64,
    dt: &DataType,
    scalars: &[ScalarValue],
) -> Vector {
    if scalars.is_empty() {
        return Vector::from_scalars(dt, scalars).unwrap();
    }
    let all_same = scalars.iter().all(|v| match (v, &scalars[0]) {
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.to_bits() == b.to_bits(),
        (a, b) => a == b,
    });
    if all_same && rng.gen_bool(55) {
        return Vector::new_constant(scalars[0].clone(), scalars.len());
    }
    if rng.gen_bool(35) {
        // Dictionary-encode with an extra poisoned unused entry at index 0 to catch off-by-one
        // dictionary indexing bugs, and alternate outer `DictionaryVector.nulls` vs inner nulls.
        let use_outer_nulls = rng.gen_bool(50);
        let mut dict_vals = Vec::with_capacity(scalars.len() + 1);
        let poison = match dt {
            DataType::Int64 => ScalarValue::Int64(i64::MIN + 7),
            DataType::Utf8 => ScalarValue::Utf8("POISON_UNUSED_DICT_ENTRY".into()),
            DataType::Float64 => ScalarValue::Float64(-999_999.25),
            _ => ScalarValue::Null(dt.clone()),
        };
        dict_vals.push(poison);
        let mut indices_vec = Vec::with_capacity(scalars.len());
        let mut null_bits = Vec::with_capacity(scalars.len());
        let mut has_outer_null = false;
        for val in scalars {
            if use_outer_nulls && matches!(val, ScalarValue::Null(_)) {
                indices_vec.push(0); // points to poison entry, masked by outer null bitmap!
                null_bits.push(false);
                has_outer_null = true;
            } else {
                let pos = dict_vals.iter().skip(1).position(|d| match (d, val) {
                    (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                        a.to_bits() == b.to_bits()
                    }
                    (a, b) => a == b,
                });
                let code = match pos {
                    Some(p) => (p + 1) as u32,
                    None => {
                        let c = dict_vals.len() as u32;
                        dict_vals.push(val.clone());
                        c
                    }
                };
                indices_vec.push(code);
                null_bits.push(true);
            }
        }
        let indices = goose_vector::AlignedBuffer::<u32>::from_slice(&indices_vec);
        let flat = match Vector::from_scalars(dt, &dict_vals).unwrap() {
            Vector::Flat(f) => f,
            other => other.to_flat(),
        };
        let nulls = has_outer_null.then(|| goose_vector::Bitmap::from_bools(&null_bits));
        return Vector::Dictionary(goose_vector::DictionaryVector {
            indices,
            values: Arc::new(flat),
            nulls,
        });
    }
    Vector::from_scalars(dt, scalars).unwrap()
}

fn slice_adversarial_batches(
    rng: &mut SplitMix64,
    schema: &Schema,
    rows: &[[ScalarValue; 4]],
) -> (Vec<RowVector>, Vec<usize>) {
    const BOUNDARY_SIZES: [usize; 8] = [0, 1, 2, 7, 13, 63, 257, 2048];
    let mut batches = Vec::new();
    let mut cursor = 0usize;
    // Always lead with an optional 0-row batch on some seeds to test empty-batch handling.
    if rng.gen_bool(45) {
        batches.push(RowVector::empty(Arc::new(schema.clone())));
    }
    while cursor < rows.len() {
        let size = BOUNDARY_SIZES[rng.gen_range(BOUNDARY_SIZES.len())];
        if size == 0 {
            batches.push(RowVector::empty(Arc::new(schema.clone())));
            continue;
        }
        let end = (cursor + size).min(rows.len());
        let slice = &rows[cursor..end];
        cursor = end;
        // Inject sparse poisoned SelectivityVector on ~45% of non-empty batches so dead lanes
        // hold extreme/poisoned values that must never leak into operator state or output.
        if rng.gen_bool(45) && !slice.is_empty() {
            let mut ks = Vec::with_capacity(slice.len() * 2);
            let mut vs = Vec::with_capacity(slice.len() * 2);
            let mut ss = Vec::with_capacity(slice.len() * 2);
            let mut fs = Vec::with_capacity(slice.len() * 2);
            let mut active = Vec::with_capacity(slice.len());
            for row in slice {
                if rng.gen_bool(50) {
                    // Poisoned dead lane
                    ks.push(ScalarValue::Int64(i64::MIN));
                    vs.push(ScalarValue::Int64(i64::MAX));
                    ss.push(ScalarValue::Utf8("POISON_DEAD_LANE_DO_NOT_READ".into()));
                    fs.push(ScalarValue::Float64(f64::NAN));
                }
                active.push(ks.len() as u32);
                ks.push(row[0].clone());
                vs.push(row[1].clone());
                ss.push(row[2].clone());
                fs.push(row[3].clone());
            }
            if rng.gen_bool(50) {
                ks.push(ScalarValue::Null(DataType::Int64));
                vs.push(ScalarValue::Int64(0));
                ss.push(ScalarValue::Utf8("POISON_TAIL".into()));
                fs.push(ScalarValue::Float64(f64::NEG_INFINITY));
            }
            let total = ks.len();
            let batch = RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    encode_adversarial_column(rng, &DataType::Int64, &ks),
                    encode_adversarial_column(rng, &DataType::Int64, &vs),
                    encode_adversarial_column(rng, &DataType::Utf8, &ss),
                    encode_adversarial_column(rng, &DataType::Float64, &fs),
                ],
            )
            .unwrap()
            .with_selection(goose_vector::SelectivityVector::from_sorted_u32_indices(
                total, &active,
            ));
            batches.push(batch);
        } else {
            let ks: Vec<_> = slice.iter().map(|r| r[0].clone()).collect();
            let vs: Vec<_> = slice.iter().map(|r| r[1].clone()).collect();
            let ss: Vec<_> = slice.iter().map(|r| r[2].clone()).collect();
            let fs: Vec<_> = slice.iter().map(|r| r[3].clone()).collect();
            batches.push(
                RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        encode_adversarial_column(rng, &DataType::Int64, &ks),
                        encode_adversarial_column(rng, &DataType::Int64, &vs),
                        encode_adversarial_column(rng, &DataType::Utf8, &ss),
                        encode_adversarial_column(rng, &DataType::Float64, &fs),
                    ],
                )
                .unwrap(),
            );
        }
    }
    if rng.gen_bool(35) {
        batches.push(RowVector::empty(Arc::new(schema.clone())));
    }
    let mut order: Vec<usize> = (0..batches.len()).collect();
    if rng.gen_bool(70) {
        rng.shuffle(&mut order);
    }
    (batches, order)
}

fn count_files_recursive(dir: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut count = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            count += count_files_recursive(&path);
        } else {
            count += 1;
        }
    }
    count
}

fn cmp_scalar_exact(a: &ScalarValue, b: &ScalarValue) -> std::cmp::Ordering {
    fn tag(v: &ScalarValue) -> u8 {
        match v {
            ScalarValue::Null(_) => 0,
            ScalarValue::Boolean(_) => 1,
            ScalarValue::Int64(_) => 2,
            ScalarValue::Float64(_) => 3,
            ScalarValue::Utf8(_) => 4,
            ScalarValue::Variant(_) => 5,
            _ => 6,
        }
    }
    fn canon_f64(x: f64) -> u64 {
        if x.is_nan() {
            f64::NAN.to_bits()
        } else if x == 0.0 {
            0.0f64.to_bits()
        } else {
            x.to_bits()
        }
    }
    tag(a).cmp(&tag(b)).then_with(|| match (a, b) {
        (ScalarValue::Null(_), ScalarValue::Null(_)) => std::cmp::Ordering::Equal,
        (ScalarValue::Boolean(x), ScalarValue::Boolean(y)) => x.cmp(y),
        (ScalarValue::Int64(x), ScalarValue::Int64(y)) => x.cmp(y),
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => {
            if x.is_nan() && y.is_nan() {
                std::cmp::Ordering::Equal
            } else if x.is_nan() {
                std::cmp::Ordering::Greater
            } else if y.is_nan() {
                std::cmp::Ordering::Less
            } else {
                let cx = if *x == 0.0 { 0.0 } else { *x };
                let cy = if *y == 0.0 { 0.0 } else { *y };
                cx.total_cmp(&cy)
                    .then_with(|| canon_f64(*x).cmp(&canon_f64(*y)))
            }
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => x.cmp(y),
        (ScalarValue::Variant(x), ScalarValue::Variant(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => format!("{a:?}").cmp(&format!("{b:?}")),
    })
}

fn cmp_row_exact(a: &[ScalarValue], b: &[ScalarValue]) -> std::cmp::Ordering {
    a.len().cmp(&b.len()).then_with(|| {
        for (x, y) in a.iter().zip(b.iter()) {
            let ord = cmp_scalar_exact(x, y);
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    })
}

fn compare_exact_rows(
    expected: &[Vec<ScalarValue>],
    actual: &[Vec<ScalarValue>],
    ordered: bool,
) -> Result<(), String> {
    if expected.len() != actual.len() {
        return Err(format!(
            "row count mismatch: expected {}, actual {}",
            expected.len(),
            actual.len()
        ));
    }
    if ordered {
        for (idx, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
            if cmp_row_exact(e, a) != std::cmp::Ordering::Equal {
                return Err(format!("row {idx} mismatch: expected {e:?}, actual {a:?}"));
            }
        }
        return Ok(());
    }
    let mut e_idx: Vec<usize> = (0..expected.len()).collect();
    let mut a_idx: Vec<usize> = (0..actual.len()).collect();
    e_idx.sort_unstable_by(|&i, &j| cmp_row_exact(&expected[i], &expected[j]));
    a_idx.sort_unstable_by(|&i, &j| cmp_row_exact(&actual[i], &actual[j]));
    for (pos, (&ei, &ai)) in e_idx.iter().zip(a_idx.iter()).enumerate() {
        if cmp_row_exact(&expected[ei], &actual[ai]) != std::cmp::Ordering::Equal {
            return Err(format!(
                "sorted row {pos} mismatch: expected {:?}, actual {:?}",
                expected[ei], actual[ai]
            ));
        }
    }
    Ok(())
}

fn replay_header(seed: u64, detail: &str) -> String {
    format!(
        "replay=GOOSE_EXEC_FUZZ_SEED={seed} GOOSE_EXEC_FUZZ_SEEDS=1 cargo test --locked -p goose-distributed --test full_pool_spill_invariants f4_exec_reservation_fault_and_morsel_spill_fuzzer -- --exact --nocapture\n{detail}"
    )
}

#[derive(Default)]
struct F4Stats {
    total: u64,
    ok: u64,
    ok_spilled: u64,
    spilled_runs: u64,
    spill_files: u64,
    spilled_bytes: u64,
    oom: u64,
    cancelled: u64,
    shuffle_runs: u64,
}

fn run_shuffle_partition_store_seed(seed: u64, rng: &mut SplitMix64, stats: &mut F4Stats) {
    use goose_distributed::partition_store::AttemptSpec;
    use goose_distributed::partition_store::FetchChunkRequest;
    use goose_distributed::partition_store::FetchStatus;
    use goose_distributed::partition_store::LocalFetchItem;
    use goose_distributed::partition_store::ShufflePartitionStore;
    use goose_distributed::shuffle_reservoir::ShuffleReservoirConfig;
    use goose_vector::encode_row_vector_chunk;

    let num_partitions = [1u16, 2, 4, 8][rng.gen_range(4)];
    let consume_once = rng.gen_bool(50);
    let force_spill = rng.gen_bool(40);
    let limit = [8 * 1024, 16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024][rng.gen_range(5)];
    let fault_ppm = [0u32, 0, 10_000, 50_000, 150_000][rng.gen_range(5)];
    let do_cancel = rng.gen_bool(25);
    let do_discard = !do_cancel && rng.gen_bool(20);
    let steps = 6 + rng.gen_range(20);
    let pad_len = [0usize, 16, 128, 384][rng.gen_range(4)];

    let detail = format!(
        "scenario=ShufflePartitionStore parts={num_partitions} consume_once={consume_once} \
         force_spill={force_spill} limit={limit} fault_ppm={fault_ppm} cancel={do_cancel} \
         discard={do_discard} steps={steps} pad={pad_len}"
    );

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ]));
    let spill_dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> =
        Arc::new(DiskSpillRuntime::new(spill_dir.path().to_path_buf()));

    let mut sim_cfg = goose_ir::runtime::SimConfig::new(seed);
    if fault_ppm > 0 {
        sim_cfg = sim_cfg.fault(goose_ir::runtime::FaultPoint::MemoryReserve, fault_ppm);
    }
    let ctx = goose_ir::GlobalContext::isolated()
        .simulation(goose_ir::runtime::SimRuntime::new(sim_cfg))
        .build();
    let _entered = ctx.enter();
    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&ctx));

    let pool = MemoryPool::new(limit);
    let rcfg = ShuffleReservoirConfig::with_limits(limit, u64::MAX, 1, 1);
    let store = ShufflePartitionStore::with_reservoir_config(pool.clone(), force_spill, rcfg);
    let job_id = 10_000 + seed;
    let attempt_id = 1;
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    store.open_job(job_id);

    let writer = store
        .begin_attempt_with(AttemptSpec {
            job_id,
            attempt_id,
            producer_id: 0,
            num_partitions,
            consume_once,
            spill: Some(spill.clone()),
            overflow_store: None,
            cancelled: cancelled.clone(),
        })
        .unwrap();

    let mut expected_per_part: Vec<Vec<(Option<i64>, Option<String>)>> =
        vec![Vec::new(); usize::from(num_partitions)];
    let mut pipelined_got: Vec<Vec<(Option<i64>, Option<String>)>> =
        vec![Vec::new(); usize::from(num_partitions)];
    let mut pipelined_cursors: Vec<u64> = vec![0u64; usize::from(num_partitions)];
    let do_pipelined = !do_cancel && !do_discard && rng.gen_bool(45);
    let mut aborted = false;

    for step in 0..steps {
        if do_cancel && step == steps / 2 {
            cancelled.store(true, std::sync::atomic::Ordering::Release);
            store.cancel_job(job_id);
            aborted = true;
            break;
        }
        let part = rng.gen_range(usize::from(num_partitions)) as u16;
        let n = [0usize, 1, 5, 19, 64][rng.gen_range(5)];
        let mut ks = Vec::with_capacity(n);
        let mut ss = Vec::with_capacity(n);
        let mut pairs = Vec::with_capacity(n);
        for j in 0..n {
            if rng.gen_bool(20) {
                ks.push(ScalarValue::Null(DataType::Int64));
                ss.push(ScalarValue::Null(DataType::Utf8));
                pairs.push((None, None));
            } else {
                let kv = (step as i64) * 1000 + j as i64;
                let sv = format!("shuf_{kv}_{}", "p".repeat(pad_len));
                ks.push(ScalarValue::Int64(kv));
                ss.push(ScalarValue::Utf8(sv.clone()));
                pairs.push((Some(kv), Some(sv)));
            }
        }
        let batch = if n == 0 {
            RowVector::empty(Arc::clone(&schema))
        } else {
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
                ],
            )
            .unwrap()
        };
        let use_local = rng.gen_bool(50);
        let push_res = if use_local {
            match writer.try_append_local_rows(part, &batch) {
                Ok(true) => Ok(()),
                Ok(false) => {
                    let wire = Arc::new(encode_row_vector_chunk(&[batch]));
                    writer.append_wire_outcome(part, wire).map(|_| ())
                }
                Err(e) => Err(e),
            }
        } else {
            let wire = Arc::new(encode_row_vector_chunk(&[batch]));
            writer.append_wire_outcome(part, wire).map(|_| ())
        };
        match push_res {
            Ok(()) => {
                expected_per_part[usize::from(part)].extend(pairs);
            }
            Err(err) => {
                assert!(
                    matches!(
                        err.code,
                        ErrorCode::MemoryLimitExceeded | ErrorCode::Cancelled
                    ),
                    "{}\nunexpected ShufflePartitionStore push error: {err}",
                    replay_header(seed, &detail)
                );
                aborted = true;
                break;
            }
        }
        if rng.gen_bool(30) {
            let _ = store.evict_hot(job_id, limit / 2, spill.as_ref(), cancelled.as_ref());
        }
        // Pipelined-over-pull: read readable hot chunks BEFORE seal()!
        if do_pipelined && rng.gen_bool(40) {
            let p_idx = usize::from(part);
            if let Ok(local_resp) = store.fetch_local(FetchChunkRequest {
                job_id,
                exchange_id: 1,
                attempt_id,
                partition_id: part,
                byte_offset: pipelined_cursors[p_idx],
                end_offset: u64::MAX,
                max_bytes: 64 * 1024,
                wait_ms: 0,
                pipelined: true,
            }) {
                for item in local_resp.items {
                    match item {
                        LocalFetchItem::Wire(chunk) => {
                            let batches = goose_distributed::decode_wire_chunk(&chunk)
                                .unwrap_or_else(|e| {
                                    panic!(
                                        "{}\npipelined wire decode failed: {e}",
                                        replay_header(seed, &detail)
                                    )
                                });
                            for b in batches {
                                let d = b.compact();
                                for r in 0..d.num_rows {
                                    let k = match d.columns[0].get_scalar(r) {
                                        ScalarValue::Int64(v) => Some(v),
                                        ScalarValue::Null(_) => None,
                                        other => panic!("unexpected key: {other:?}"),
                                    };
                                    let s = match d.columns[1].get_scalar(r) {
                                        ScalarValue::Utf8(v) => Some(v),
                                        ScalarValue::Null(_) => None,
                                        other => panic!("unexpected str: {other:?}"),
                                    };
                                    pipelined_got[p_idx].push((k, s));
                                }
                            }
                        }
                        LocalFetchItem::Rows(b) => {
                            let d = b.compact();
                            for r in 0..d.num_rows {
                                let k = match d.columns[0].get_scalar(r) {
                                    ScalarValue::Int64(v) => Some(v),
                                    ScalarValue::Null(_) => None,
                                    other => panic!("unexpected key: {other:?}"),
                                };
                                let s = match d.columns[1].get_scalar(r) {
                                    ScalarValue::Utf8(v) => Some(v),
                                    ScalarValue::Null(_) => None,
                                    other => panic!("unexpected str: {other:?}"),
                                };
                                pipelined_got[p_idx].push((k, s));
                            }
                        }
                    }
                }
                pipelined_cursors[p_idx] = local_resp.next_offset;
            }
        }
    }

    if aborted {
        drop(writer);
    } else if do_discard {
        drop(writer);
        store.discard_attempt(job_id, attempt_id);
    } else {
        let total: usize = expected_per_part.iter().map(Vec::len).sum();
        writer.add_rows(total as u64);
        match writer.seal() {
            Ok(table) => {
                // Read every partition back (either continuing from pipelined pre-seal cursor,
                // OR multi-slice exact byte-range skew slicing), alternating `fetch_local` and
                // `fetch_chunks` wire path, and assert exact payload parity!
                let slice_mode = !do_pipelined && !consume_once && rng.gen_bool(50);
                let use_wire_rpc = rng.gen_bool(50);
                for part in 0..num_partitions {
                    let p_idx = usize::from(part);
                    let total_bytes = table.partition_bytes[p_idx];
                    let ranges: Vec<(u64, u64)> = if do_pipelined {
                        vec![(pipelined_cursors[p_idx], u64::MAX)]
                    } else if slice_mode && total_bytes > 16 {
                        let k = 2 + rng.gen_range(3); // 2..=4 slices
                        let mut cuts = vec![0u64];
                        for i in 1..k {
                            cuts.push(total_bytes * (i as u64) / (k as u64));
                        }
                        cuts.push(u64::MAX);
                        cuts.windows(2).map(|w| (w[0], w[1])).collect()
                    } else {
                        vec![(0u64, u64::MAX)]
                    };
                    let mut got = if do_pipelined {
                        std::mem::take(&mut pipelined_got[p_idx])
                    } else {
                        Vec::new()
                    };
                    let mut fetch_aborted = false;
                    for (start_off, end_off) in ranges {
                        let mut cursor = start_off;
                        let mut retries = 0u32;
                        loop {
                            let req = FetchChunkRequest {
                                job_id,
                                exchange_id: 1,
                                attempt_id,
                                partition_id: part,
                                byte_offset: cursor,
                                end_offset: end_off,
                                max_bytes: 256 * 1024,
                                wait_ms: 0,
                                pipelined: false,
                            };
                            let step_res: Result<(u64, FetchStatus), _> = if use_wire_rpc {
                                store.fetch_chunks(req).map(|wire_resp| {
                                    for chunk in &wire_resp.chunks {
                                        let batches = goose_distributed::decode_wire_chunk(chunk)
                                            .unwrap_or_else(|e| {
                                                panic!(
                                                    "{}\nwire decode failed: {e}",
                                                    replay_header(seed, &detail)
                                                )
                                            });
                                        for b in batches {
                                            let d = b.compact();
                                            for r in 0..d.num_rows {
                                                let k = match d.columns[0].get_scalar(r) {
                                                    ScalarValue::Int64(v) => Some(v),
                                                    ScalarValue::Null(_) => None,
                                                    other => panic!("unexpected key: {other:?}"),
                                                };
                                                let s = match d.columns[1].get_scalar(r) {
                                                    ScalarValue::Utf8(v) => Some(v),
                                                    ScalarValue::Null(_) => None,
                                                    other => panic!("unexpected str: {other:?}"),
                                                };
                                                got.push((k, s));
                                            }
                                        }
                                    }
                                    (wire_resp.next_offset, wire_resp.status)
                                })
                            } else {
                                store.fetch_local(req).map(|local_resp| {
                                    for item in local_resp.items {
                                        match item {
                                            LocalFetchItem::Wire(chunk) => {
                                                let batches =
                                                    goose_distributed::decode_wire_chunk(&chunk)
                                                        .unwrap_or_else(|e| {
                                                            panic!(
                                                                "{}\nwire decode failed: {e}",
                                                                replay_header(seed, &detail)
                                                            )
                                                        });
                                                for b in batches {
                                                    let d = b.compact();
                                                    for r in 0..d.num_rows {
                                                        let k = match d.columns[0].get_scalar(r) {
                                                            ScalarValue::Int64(v) => Some(v),
                                                            ScalarValue::Null(_) => None,
                                                            other => {
                                                                panic!("unexpected key: {other:?}")
                                                            }
                                                        };
                                                        let s = match d.columns[1].get_scalar(r) {
                                                            ScalarValue::Utf8(v) => Some(v),
                                                            ScalarValue::Null(_) => None,
                                                            other => {
                                                                panic!("unexpected str: {other:?}")
                                                            }
                                                        };
                                                        got.push((k, s));
                                                    }
                                                }
                                            }
                                            LocalFetchItem::Rows(b) => {
                                                let d = b.compact();
                                                for r in 0..d.num_rows {
                                                    let k = match d.columns[0].get_scalar(r) {
                                                        ScalarValue::Int64(v) => Some(v),
                                                        ScalarValue::Null(_) => None,
                                                        other => {
                                                            panic!("unexpected key: {other:?}")
                                                        }
                                                    };
                                                    let s = match d.columns[1].get_scalar(r) {
                                                        ScalarValue::Utf8(v) => Some(v),
                                                        ScalarValue::Null(_) => None,
                                                        other => {
                                                            panic!("unexpected str: {other:?}")
                                                        }
                                                    };
                                                    got.push((k, s));
                                                }
                                            }
                                        }
                                    }
                                    (local_resp.next_offset, local_resp.status)
                                })
                            };
                            match step_res {
                                Ok((next_off, status)) => {
                                    cursor = next_off;
                                    if status == FetchStatus::Eof {
                                        break;
                                    }
                                }
                                Err(err) => {
                                    assert!(
                                        matches!(
                                            err.code,
                                            ErrorCode::MemoryLimitExceeded | ErrorCode::Cancelled
                                        ),
                                        "{}\nunexpected fetch error (wire={use_wire_rpc}): {err}",
                                        replay_header(seed, &detail)
                                    );
                                    // Retry once at the same cursor to verify failed fetches
                                    // never drop chunks before materialization commits!
                                    if err.code == ErrorCode::MemoryLimitExceeded && retries < 2 {
                                        retries += 1;
                                        continue;
                                    }
                                    fetch_aborted = true;
                                    break;
                                }
                            }
                        }
                        if fetch_aborted {
                            break;
                        }
                    }
                    if !fetch_aborted {
                        assert_eq!(
                            got,
                            expected_per_part[usize::from(part)],
                            "{}\npartition {part} data mismatch (slice_mode={slice_mode}, wire={use_wire_rpc})",
                            replay_header(seed, &detail)
                        );
                    }
                }
            }
            Err(err) => {
                assert!(
                    matches!(
                        err.code,
                        ErrorCode::MemoryLimitExceeded | ErrorCode::Cancelled
                    ),
                    "{}\nunexpected seal error: {err}",
                    replay_header(seed, &detail)
                );
            }
        }
    }

    store.clear_job(job_id);
    drop(store);
    stats.shuffle_runs += 1;
    let files = spill.files_created();
    let bytes = spill.bytes_spilled();
    if files > 0 || bytes > 0 {
        stats.spilled_runs += 1;
        stats.spill_files += files;
        stats.spilled_bytes += bytes;
    }
    assert_eq!(
        spill.live_bytes(),
        0,
        "{}\nShufflePartitionStore leaked {} live spill bytes",
        replay_header(seed, &detail),
        spill.live_bytes()
    );
    drop(spill);
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "{}\nShufflePartitionStore leaked {} reserved bytes",
        replay_header(seed, &detail),
        pool.reserved_bytes()
    );
    let orphans = count_files_recursive(spill_dir.path());
    assert_eq!(
        orphans,
        0,
        "{}\nShufflePartitionStore left {orphans} orphan spill files",
        replay_header(seed, &detail)
    );
}

fn run_operator_fuzz_seed(seed: u64, stats: &mut F4Stats) {
    stats.total += 1;
    let mut rng = SplitMix64::new(seed);
    let op_kind = rng.gen_range(9);
    if op_kind == 7 {
        run_shuffle_partition_store_seed(seed, &mut rng, stats);
        return;
    }

    let profile = match rng.gen_range(5) {
        0 => DataProfile::ExtremeSkew,
        1 => DataProfile::AllNullKeys,
        2 => DataProfile::MixedNullsAndDups,
        3 => DataProfile::WideStrings,
        _ => DataProfile::EdgeEmptyOrTiny,
    };
    let pad_len = [0usize, 16, 96, 384, 768][rng.gen_range(5)];
    let (l_rows_n, r_rows_n) = match profile {
        DataProfile::EdgeEmptyOrTiny => ([0, 1, 3][rng.gen_range(3)], [0, 1, 3][rng.gen_range(3)]),
        _ => (96 + rng.gen_range(320), 64 + rng.gen_range(240)),
    };
    let key_domain = [3i64, 11, 37, 128][rng.gen_range(4)];

    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lv", DataType::Int64, true),
        Field::new("ls", DataType::Utf8, true),
        Field::new("lf", DataType::Float64, true),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, true),
        Field::new("rv", DataType::Int64, true),
        Field::new("rs", DataType::Utf8, true),
        Field::new("rf", DataType::Float64, true),
    ])
    .with_global_ids();

    let l_rows = build_rows(&mut rng, profile, l_rows_n, key_domain, pad_len);
    let mut r_rows = build_rows(&mut rng, profile, r_rows_n, key_domain, pad_len);
    // For AsofJoin, make right-side `rv` strictly unique per row so backward/forward match is
    // uniquely determined regardless of input morsel permutation.
    let use_asof = op_kind == 2 && rng.gen_bool(35);
    if use_asof {
        for (i, row) in r_rows.iter_mut().enumerate() {
            if !matches!(row[1], ScalarValue::Null(_)) {
                row[1] = ScalarValue::Int64((i as i64) * 3 - 500);
            }
        }
    }

    let (scenario_name, plan, ordered) = match op_kind {
        // 0: HashJoin across all 7 join types, optional output_projection, null_equals_null,
        // residual filter
        0 => {
            let join_type = [
                JoinType::Inner,
                JoinType::Left,
                JoinType::Right,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
                JoinType::LeftMark,
            ][rng.gen_range(7)];
            let build_side = goose_exec::planner::BuildSide::Right;
            let null_eq = rng.gen_bool(40);
            let key_mode = rng.gen_range(4); // 0=Int64, 1=Utf8, 2=(Int64, Utf8), 3=Float64
            let with_filter = rng.gen_bool(35);
            let with_proj = rng.gen_bool(30)
                && !matches!(
                    join_type,
                    JoinType::LeftSemi | JoinType::LeftAnti | JoinType::LeftMark
                );
            let (on, null_equals_null) = match key_mode {
                0 => (
                    vec![(
                        col_ref(left_schema.field(0)),
                        col_ref(right_schema.field(0)),
                    )],
                    vec![null_eq],
                ),
                1 => (
                    vec![(
                        col_ref(left_schema.field(2)),
                        col_ref(right_schema.field(2)),
                    )],
                    vec![null_eq],
                ),
                2 => (
                    vec![
                        (
                            col_ref(left_schema.field(0)),
                            col_ref(right_schema.field(0)),
                        ),
                        (
                            col_ref(left_schema.field(2)),
                            col_ref(right_schema.field(2)),
                        ),
                    ],
                    vec![null_eq, rng.gen_bool(40)],
                ),
                _ => (
                    vec![(
                        col_ref(left_schema.field(3)),
                        col_ref(right_schema.field(3)),
                    )],
                    vec![null_eq],
                ),
            };
            let filter = with_filter
                .then(|| col_ref(left_schema.field(1)).lt(col_ref(right_schema.field(1))));
            let (schema, output_projection) = if with_proj {
                (
                    Schema::new(vec![
                        left_schema.field(0).clone(),
                        left_schema.field(2).clone(),
                        right_schema.field(1).clone(),
                    ]),
                    Some((vec![0, 2], vec![1])),
                )
            } else {
                let s = match join_type {
                    JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
                    JoinType::LeftMark => {
                        let mut fs = left_schema.fields.clone().into_vec();
                        fs.push(Field::new("__mark", DataType::Boolean, true));
                        Schema::new(fs)
                    }
                    _ => Schema::new(
                        left_schema
                            .fields
                            .iter()
                            .chain(right_schema.fields.iter())
                            .cloned()
                            .collect(),
                    ),
                };
                (s, None)
            };
            let label = format!(
                "HashJoin({join_type:?},key={key_mode},null_eq={null_eq},filter={with_filter},proj={with_proj})"
            );
            let plan = PhysicalPlan::HashJoin {
                left: Box::new(scan("l", &left_schema)),
                right: Box::new(scan("r", &right_schema)),
                on,
                join_type,
                filter,
                schema,
                output_projection,
                null_equals_null,
                build_side,
            };
            (label, plan, false)
        }
        // 1: SortMergeJoin (pre-sorted left and right inputs on join key, optional residual filter)
        1 => {
            let join_type = [
                JoinType::Inner,
                JoinType::Left,
                JoinType::Right,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
            ][rng.gen_range(6)];
            let null_eq = rng.gen_bool(35);
            let asc = rng.gen_bool(50);
            let nulls_first = rng.gen_bool(50);
            let with_filter = rng.gen_bool(35);
            let left_sorted = PhysicalPlan::Sort {
                input: Box::new(scan("l", &left_schema)),
                exprs: vec![SortExpr::new(
                    col_ref(left_schema.field(0)),
                    asc,
                    nulls_first,
                )],
            };
            let right_sorted = PhysicalPlan::Sort {
                input: Box::new(scan("r", &right_schema)),
                exprs: vec![SortExpr::new(
                    col_ref(right_schema.field(0)),
                    asc,
                    nulls_first,
                )],
            };
            let schema = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
                _ => Schema::new(
                    left_schema
                        .fields
                        .iter()
                        .chain(right_schema.fields.iter())
                        .cloned()
                        .collect(),
                ),
            };
            let filter = with_filter
                .then(|| col_ref(left_schema.field(1)).lte(col_ref(right_schema.field(1))));
            let plan = PhysicalPlan::HashJoin {
                left: Box::new(left_sorted),
                right: Box::new(right_sorted),
                on: vec![(
                    col_ref(left_schema.field(0)),
                    col_ref(right_schema.field(0)),
                )],
                join_type,
                filter,
                schema,
                output_projection: None,
                null_equals_null: vec![null_eq],
                build_side: goose_exec::planner::BuildSide::Right,
            };
            (
                format!(
                    "SortMergeJoin({join_type:?},asc={asc},nf={nulls_first},null_eq={null_eq},filter={with_filter})"
                ),
                plan,
                false,
            )
        }
        // 2: RangeJoin / IEJoin / AsofJoin
        2 if use_asof => {
            let join_type = if rng.gen_bool(50) {
                goose_ir::AsofJoinType::Inner
            } else {
                goose_ir::AsofJoinType::Left
            };
            let match_op = [
                goose_ir::AsofMatchOp::GtEq,
                goose_ir::AsofMatchOp::Gt,
                goose_ir::AsofMatchOp::LtEq,
                goose_ir::AsofMatchOp::Lt,
            ][rng.gen_range(4)];
            let with_equi = rng.gen_bool(70);
            let on = if with_equi {
                vec![(
                    col_ref(left_schema.field(0)),
                    col_ref(right_schema.field(0)),
                )]
            } else {
                vec![]
            };
            let schema = Schema::new(
                left_schema
                    .fields
                    .iter()
                    .chain(right_schema.fields.iter())
                    .cloned()
                    .collect(),
            );
            let plan = PhysicalPlan::AsofJoin {
                left: Box::new(scan("l", &left_schema)),
                right: Box::new(scan("r", &right_schema)),
                join_type,
                on,
                left_time: col_ref(left_schema.field(1)),
                right_time: col_ref(right_schema.field(1)),
                match_op,
                schema,
                output_projection: None,
            };
            (
                format!("AsofJoin({join_type:?},{match_op:?},equi={with_equi})"),
                plan,
                false,
            )
        }
        2 => {
            let join_type = [
                JoinType::Inner,
                JoinType::Left,
                JoinType::Right,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
            ][rng.gen_range(6)];
            let pure_ineq = rng.gen_bool(50);
            let (on, null_equals_null, filter) = if pure_ineq {
                (
                    Vec::new(),
                    Vec::new(),
                    Some(
                        col_ref(left_schema.field(0))
                            .lte(col_ref(right_schema.field(0)))
                            .and(col_ref(left_schema.field(1)).gt(col_ref(right_schema.field(1)))),
                    ),
                )
            } else {
                (
                    vec![(
                        col_ref(left_schema.field(0)),
                        col_ref(right_schema.field(0)),
                    )],
                    vec![false],
                    Some(col_ref(left_schema.field(1)).lte(col_ref(right_schema.field(1)))),
                )
            };
            let schema = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => left_schema.clone(),
                _ => Schema::new(
                    left_schema
                        .fields
                        .iter()
                        .chain(right_schema.fields.iter())
                        .cloned()
                        .collect(),
                ),
            };
            let plan = PhysicalPlan::HashJoin {
                left: Box::new(scan("l", &left_schema)),
                right: Box::new(scan("r", &right_schema)),
                on,
                join_type,
                filter,
                schema,
                output_projection: None,
                null_equals_null,
                build_side: goose_exec::planner::BuildSide::Right,
            };
            (
                format!("RangeIEJoin({join_type:?},pure_ineq={pure_ineq})"),
                plan,
                false,
            )
        }
        // 3: HashAgg (grouped + DISTINCT + two-phase Partial/Final + FILTER + complex states +
        // Float64 keys)
        3 => {
            let variant = rng.gen_range(7);
            match variant {
                0 => {
                    // Single-phase grouped with SUM + COUNT(DISTINCT) + FILTERed SUM
                    let agg_schema = Schema::new(vec![
                        Field::new("lk", DataType::Int64, true),
                        Field::new("ls", DataType::Utf8, true),
                        Field::new("sum_v", DataType::Int64, true),
                        Field::new("cnt_distinct_v", DataType::Int64, false),
                        Field::new("sum_pos_v", DataType::Int64, true),
                    ]);
                    let plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![
                            col_ref(left_schema.field(0)),
                            col_ref(left_schema.field(2)),
                        ],
                        aggr_exprs: vec![
                            Expr::Aggregate {
                                func: AggFunc::Sum,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Count,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: true,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Sum,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: false,
                                order_by: vec![],
                                filter: Some(Box::new(
                                    col_ref(left_schema.field(1))
                                        .gt(Expr::Literal(ScalarValue::Int64(0))),
                                )),
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                        ],
                        mode: HashAggMode::Single,
                        schema: agg_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    (
                        "HashAgg(Single,Sum+CountDistinct+Filter)".into(),
                        plan,
                        false,
                    )
                }
                1 => {
                    // Pure DISTINCT via PhysicalPlan::Distinct (partial -> final)
                    let partial = PhysicalPlan::Distinct {
                        partial: true,
                        input: Box::new(scan("l", &left_schema)),
                    };
                    let final_plan = PhysicalPlan::Distinct {
                        partial: false,
                        input: Box::new(partial),
                    };
                    ("Distinct(Partial+Final)".into(), final_plan, false)
                }
                2 => {
                    // Two-phase Partial -> Final grouped HashAgg
                    let partial_schema = Schema::new(vec![
                        Field::new("ls", DataType::Utf8, true),
                        Field::new("sum_v", DataType::Int64, true),
                        Field::new("cnt_v", DataType::Int64, false),
                    ])
                    .with_global_ids();
                    let final_schema = Schema::new(vec![
                        Field::new("ls", DataType::Utf8, true),
                        Field::new("sum_v", DataType::Int64, true),
                        Field::new("cnt_v", DataType::Int64, false),
                    ]);
                    let aggrs = vec![
                        Expr::Aggregate {
                            func: AggFunc::Sum,
                            args: vec![col_ref(left_schema.field(1))],
                            distinct: false,
                            order_by: vec![],
                            filter: None,
                            data_type: DataType::Int64,
                            ignore_nulls: false,
                            limit: None,
                        },
                        Expr::Aggregate {
                            func: AggFunc::Count,
                            args: vec![col_ref(left_schema.field(1))],
                            distinct: false,
                            order_by: vec![],
                            filter: None,
                            data_type: DataType::Int64,
                            ignore_nulls: false,
                            limit: None,
                        },
                    ];
                    let partial = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![col_ref(left_schema.field(2))],
                        aggr_exprs: aggrs,
                        mode: HashAggMode::Partial,
                        schema: partial_schema.clone(),
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    let final_plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(partial),
                        group_exprs: vec![col_ref(partial_schema.field(0))],
                        aggr_exprs: vec![
                            Expr::Aggregate {
                                func: AggFunc::Sum,
                                args: vec![col_ref(partial_schema.field(1))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Count,
                                args: vec![col_ref(partial_schema.field(2))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                        ],
                        mode: HashAggMode::Final,
                        schema: final_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    ("HashAgg(Partial+Final)".into(), final_plan, false)
                }
                3 => {
                    // Pure GROUP BY without aggregates (including Float64 key for -0.0/NaN!)
                    let agg_schema = Schema::new(vec![
                        Field::new("lk", DataType::Int64, true),
                        Field::new("ls", DataType::Utf8, true),
                        Field::new("lf", DataType::Float64, true),
                    ]);
                    let plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![
                            col_ref(left_schema.field(0)),
                            col_ref(left_schema.field(2)),
                            col_ref(left_schema.field(3)),
                        ],
                        aggr_exprs: vec![],
                        mode: HashAggMode::Single,
                        schema: agg_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    ("HashAgg(GroupOnly+Float64)".into(), plan, false)
                }
                4 => {
                    // Complex spilling aggregate states: StringAgg(ORDER BY) + ArrayAgg(ORDER BY) +
                    // Median
                    let agg_schema = Schema::new(vec![
                        Field::new("lk", DataType::Int64, true),
                        Field::new("sagg", DataType::Utf8, true),
                        Field::new("aagg", DataType::Variant, true),
                        Field::new("med", DataType::Float64, true),
                    ]);
                    let plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![col_ref(left_schema.field(0))],
                        aggr_exprs: vec![
                            Expr::Aggregate {
                                func: AggFunc::StringAgg,
                                args: vec![
                                    col_ref(left_schema.field(2)),
                                    Expr::Literal(ScalarValue::Utf8(",".into())),
                                ],
                                distinct: false,
                                order_by: vec![
                                    SortExpr::new(col_ref(left_schema.field(1)), true, false),
                                    SortExpr::new(col_ref(left_schema.field(2)), true, false),
                                ],
                                filter: None,
                                data_type: DataType::Utf8,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::ArrayAgg,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: false,
                                order_by: vec![
                                    SortExpr::new(col_ref(left_schema.field(1)), true, false),
                                    SortExpr::new(col_ref(left_schema.field(2)), true, false),
                                ],
                                filter: None,
                                data_type: DataType::Variant,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Median,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Float64,
                                ignore_nulls: false,
                                limit: None,
                            },
                        ],
                        mode: HashAggMode::Single,
                        schema: agg_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    ("HashAgg(StringAgg+ArrayAgg+Median)".into(), plan, false)
                }
                5 => {
                    // Float64 GROUP BY with SUM(lv) + COUNT(DISTINCT lf) + BOOL_AND/BOOL_OR
                    let agg_schema = Schema::new(vec![
                        Field::new("lf", DataType::Float64, true),
                        Field::new("sum_v", DataType::Int64, true),
                        Field::new("cnt_d_f", DataType::Int64, false),
                        Field::new("band", DataType::Boolean, true),
                    ]);
                    let plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![col_ref(left_schema.field(3))],
                        aggr_exprs: vec![
                            Expr::Aggregate {
                                func: AggFunc::Sum,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Count,
                                args: vec![col_ref(left_schema.field(3))],
                                distinct: true,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::BoolAnd,
                                args: vec![
                                    col_ref(left_schema.field(1))
                                        .gt(Expr::Literal(ScalarValue::Int64(0))),
                                ],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Boolean,
                                ignore_nulls: false,
                                limit: None,
                            },
                        ],
                        mode: HashAggMode::Single,
                        schema: agg_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    ("HashAgg(Float64Group+BoolAnd)".into(), plan, false)
                }
                _ => {
                    // Global ungrouped aggregate with SUM(DISTINCT) + MIN(Utf8) + MAX(Int64)
                    let agg_schema = Schema::new(vec![
                        Field::new("sum_distinct_v", DataType::Int64, true),
                        Field::new("min_s", DataType::Utf8, true),
                        Field::new("max_k", DataType::Int64, true),
                    ]);
                    let plan = PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        input: Box::new(scan("l", &left_schema)),
                        group_exprs: vec![],
                        aggr_exprs: vec![
                            Expr::Aggregate {
                                func: AggFunc::Sum,
                                args: vec![col_ref(left_schema.field(1))],
                                distinct: true,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Min,
                                args: vec![col_ref(left_schema.field(2))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Utf8,
                                ignore_nulls: false,
                                limit: None,
                            },
                            Expr::Aggregate {
                                func: AggFunc::Max,
                                args: vec![col_ref(left_schema.field(0))],
                                distinct: false,
                                order_by: vec![],
                                filter: None,
                                data_type: DataType::Int64,
                                ignore_nulls: false,
                                limit: None,
                            },
                        ],
                        mode: HashAggMode::Single,
                        schema: agg_schema,
                        default_groups: vec![],
                        default_key_positions: vec![],
                    };
                    ("HashAgg(Global,SumDistinct+MinStr+Max)".into(), plan, false)
                }
            }
        }
        // 4: Window (RANK / DENSE_RANK / ROW_NUMBER+partition_limit / sliding SUM /
        // LAG+LEAD+FIRST_VALUE / multi-window)
        4 => {
            let asc = rng.gen_bool(50);
            let nf = rng.gen_bool(50);
            let variant = rng.gen_range(5);
            let mut win_fields = left_schema.fields.clone().into_vec();
            let (wexprs, partition_limit, label) = match variant {
                0 => {
                    win_fields.push(Field::new("rk", DataType::Int64, false));
                    (
                        vec![WindowExpr {
                            func: WindowFunc::Rank,
                            args: vec![],
                            partition_by: vec![col_ref(left_schema.field(0))],
                            order_by: vec![SortExpr::new(col_ref(left_schema.field(1)), asc, nf)],
                            frame: None,
                            ignore_nulls: false,
                            filter: None,
                            data_type: DataType::Int64,
                        }],
                        None,
                        format!("Window(Rank,asc={asc},nf={nf})"),
                    )
                }
                1 => {
                    win_fields.push(Field::new("rn", DataType::Int64, false));
                    let plim = [1usize, 3, 8][rng.gen_range(3)];
                    (
                        vec![WindowExpr {
                            func: WindowFunc::RowNumber,
                            args: vec![],
                            partition_by: vec![col_ref(left_schema.field(0))],
                            order_by: vec![
                                SortExpr::new(col_ref(left_schema.field(1)), asc, nf),
                                SortExpr::new(col_ref(left_schema.field(2)), !asc, !nf),
                                SortExpr::new(col_ref(left_schema.field(3)), asc, nf),
                            ],
                            frame: None,
                            ignore_nulls: false,
                            filter: None,
                            data_type: DataType::Int64,
                        }],
                        Some(plim),
                        format!("Window(RowNumber,plim={plim},asc={asc},nf={nf})"),
                    )
                }
                2 => {
                    win_fields.push(Field::new("wsum", DataType::Int64, true));
                    let prec = [1u64, 4, 16][rng.gen_range(3)];
                    (
                        vec![WindowExpr {
                            func: WindowFunc::Sum,
                            args: vec![col_ref(left_schema.field(1))],
                            partition_by: vec![col_ref(left_schema.field(0))],
                            order_by: vec![
                                SortExpr::new(col_ref(left_schema.field(1)), asc, nf),
                                SortExpr::new(col_ref(left_schema.field(2)), !asc, !nf),
                                SortExpr::new(col_ref(left_schema.field(3)), asc, nf),
                            ],
                            frame: Some(WindowFrame::Rows {
                                start: FrameBound::Preceding(prec),
                                end: FrameBound::CurrentRow,
                            }),
                            ignore_nulls: false,
                            filter: None,
                            data_type: DataType::Int64,
                        }],
                        None,
                        format!("Window(SumRows({prec}),asc={asc},nf={nf})"),
                    )
                }
                3 => {
                    // LAG + FIRST_VALUE with ignore_nulls over total order within partition
                    let ignore_nulls = rng.gen_bool(50);
                    win_fields.push(Field::new("lag_v", DataType::Int64, true));
                    win_fields.push(Field::new("fv_s", DataType::Utf8, true));
                    let ord = vec![
                        SortExpr::new(col_ref(left_schema.field(1)), asc, nf),
                        SortExpr::new(col_ref(left_schema.field(2)), asc, nf),
                        SortExpr::new(col_ref(left_schema.field(3)), asc, nf),
                    ];
                    (
                        vec![
                            WindowExpr {
                                func: WindowFunc::Lag,
                                args: vec![
                                    col_ref(left_schema.field(1)),
                                    Expr::Literal(ScalarValue::Int64(2)),
                                ],
                                partition_by: vec![col_ref(left_schema.field(0))],
                                order_by: ord.clone(),
                                frame: None,
                                ignore_nulls,
                                filter: None,
                                data_type: DataType::Int64,
                            },
                            WindowExpr {
                                func: WindowFunc::FirstValue,
                                args: vec![col_ref(left_schema.field(2))],
                                partition_by: vec![col_ref(left_schema.field(0))],
                                order_by: ord,
                                frame: Some(WindowFrame::Rows {
                                    start: FrameBound::UnboundedPreceding,
                                    end: FrameBound::CurrentRow,
                                }),
                                ignore_nulls,
                                filter: None,
                                data_type: DataType::Utf8,
                            },
                        ],
                        None,
                        format!("Window(Lag+FirstValue,ign_null={ignore_nulls},asc={asc},nf={nf})"),
                    )
                }
                _ => {
                    // Two distinct window expressions in one Window node (different
                    // partition/order)
                    win_fields.push(Field::new("drk", DataType::Int64, false));
                    win_fields.push(Field::new("wcnt", DataType::Int64, false));
                    (
                        vec![
                            WindowExpr {
                                func: WindowFunc::DenseRank,
                                args: vec![],
                                partition_by: vec![col_ref(left_schema.field(0))],
                                order_by: vec![SortExpr::new(
                                    col_ref(left_schema.field(1)),
                                    asc,
                                    nf,
                                )],
                                frame: None,
                                ignore_nulls: false,
                                filter: None,
                                data_type: DataType::Int64,
                            },
                            WindowExpr {
                                func: WindowFunc::Count,
                                args: vec![col_ref(left_schema.field(1))],
                                partition_by: vec![col_ref(left_schema.field(2))],
                                order_by: vec![SortExpr::new(
                                    col_ref(left_schema.field(0)),
                                    !asc,
                                    !nf,
                                )],
                                frame: Some(WindowFrame::Range {
                                    start: FrameBound::UnboundedPreceding,
                                    end: FrameBound::CurrentRow,
                                }),
                                ignore_nulls: false,
                                filter: None,
                                data_type: DataType::Int64,
                            },
                        ],
                        None,
                        format!("Window(Multi:DenseRank+RangeCount,asc={asc},nf={nf})"),
                    )
                }
            };
            let plan = PhysicalPlan::Window {
                input: Box::new(scan("l", &left_schema)),
                window_exprs: wexprs,
                partition_limit,
                partial: false,
                schema: Schema::new(win_fields),
            };
            (label, plan, false)
        }
        // 5: TopN & Sort
        5 => {
            let asc0 = rng.gen_bool(50);
            let nf0 = rng.gen_bool(50);
            let asc1 = rng.gen_bool(50);
            let nf1 = rng.gen_bool(50);
            let exprs = vec![
                SortExpr::new(col_ref(left_schema.field(0)), asc0, nf0),
                SortExpr::new(col_ref(left_schema.field(3)), asc1, nf1),
                SortExpr::new(col_ref(left_schema.field(2)), asc1, nf1),
                SortExpr::new(col_ref(left_schema.field(1)), true, false),
            ];
            if rng.gen_bool(65) {
                let fetch = [0usize, 1, 5, 31, 150][rng.gen_range(5)];
                let skip = [0usize, 0, 1, 7][rng.gen_range(4)];
                let topn = PhysicalPlan::TopN {
                    input: Box::new(scan("l", &left_schema)),
                    exprs,
                    fetch: fetch + skip,
                };
                let plan = if skip > 0 {
                    PhysicalPlan::Limit {
                        input: Box::new(topn),
                        skip,
                        fetch: Some(fetch),
                    }
                } else {
                    topn
                };
                (format!("TopN(fetch={fetch},skip={skip})"), plan, true)
            } else {
                let plan = PhysicalPlan::Sort {
                    input: Box::new(scan("l", &left_schema)),
                    exprs,
                };
                ("Sort(3col)".into(), plan, true)
            }
        }
        // 6: RecursiveUnion (UNION ALL & UNION DISTINCT with deterministic TopN base)
        6 => {
            let distinct = rng.gen_bool(55);
            let max_iter = if distinct { 8 } else { 4 };
            let rec_id = 777u64;
            let rec_schema = Schema::new(vec![
                Field::new("node", DataType::Int64, true),
                Field::new("depth", DataType::Int64, true),
                Field::new("tag", DataType::Utf8, true),
            ])
            .with_global_ids();
            // Deterministic base via TopN over all 3 columns so morsel permutation cannot alter
            // seed set.
            let base = PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::TopN {
                    input: Box::new(scan("l", &left_schema)),
                    exprs: vec![
                        SortExpr::new(col_ref(left_schema.field(0)), true, false),
                        SortExpr::new(col_ref(left_schema.field(1)), true, false),
                        SortExpr::new(col_ref(left_schema.field(2)), true, false),
                        SortExpr::new(col_ref(left_schema.field(3)), true, false),
                    ],
                    fetch: 12,
                }),
                exprs: vec![
                    col_ref(left_schema.field(0)),
                    Expr::Literal(ScalarValue::Int64(0)),
                    col_ref(left_schema.field(2)),
                ],
                schema: rec_schema.clone(),
            };
            let cte_ref = PhysicalPlan::CteRef {
                id: rec_id,
                schema: rec_schema.clone(),
                partitioning: None,
            };
            let join_schema = Schema::new(
                rec_schema
                    .fields
                    .iter()
                    .chain(right_schema.fields.iter())
                    .cloned()
                    .collect(),
            );
            let joined =
                PhysicalPlan::HashJoin {
                    left: Box::new(cte_ref),
                    right: Box::new(scan("r", &right_schema)),
                    on: vec![(col_ref(rec_schema.field(0)), col_ref(right_schema.field(0)))],
                    join_type: JoinType::Inner,
                    filter: Some(col_ref(rec_schema.field(1)).lt(Expr::Literal(
                        ScalarValue::Int64(if distinct { 5 } else { 2 }),
                    ))),
                    schema: join_schema,
                    output_projection: None,
                    null_equals_null: vec![false],
                    build_side: goose_exec::planner::BuildSide::Right,
                };
            let step = PhysicalPlan::Project {
                input: Box::new(joined),
                exprs: vec![
                    col_ref(right_schema.field(1)),
                    Expr::BinaryExpr {
                        left: Box::new(col_ref(rec_schema.field(1))),
                        op: goose_ir::BinaryOp::Add,
                        right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
                        data_type: DataType::Int64,
                    },
                    col_ref(right_schema.field(2)),
                ],
                schema: rec_schema.clone(),
            };
            let plan = PhysicalPlan::RecursiveUnion {
                id: rec_id,
                base: Box::new(base),
                step: Box::new(step),
                distinct,
                max_iterations: max_iter,
                schema: rec_schema,
            };
            (
                format!("RecursiveUnion(distinct={distinct},max_iter={max_iter})"),
                plan,
                false,
            )
        }
        // 8: Multi-operator concurrent spill pipeline (HashJoin -> HashAgg -> TopN OR WithCtes
        // diamond)
        _ if rng.gen_bool(40) => {
            let cte_id = 42u64;
            let cte_schema = Schema::new(vec![
                Field::new("ck", DataType::Int64, true),
                Field::new("cs", DataType::Utf8, true),
                Field::new("sum_v", DataType::Int64, true),
            ])
            .with_global_ids();
            let cte_def = PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(scan("l", &left_schema)),
                group_exprs: vec![col_ref(left_schema.field(0)), col_ref(left_schema.field(2))],
                aggr_exprs: vec![Expr::Aggregate {
                    func: AggFunc::Sum,
                    args: vec![col_ref(left_schema.field(1))],
                    distinct: false,
                    order_by: vec![],
                    filter: None,
                    data_type: DataType::Int64,
                    ignore_nulls: false,
                    limit: None,
                }],
                mode: HashAggMode::Single,
                schema: cte_schema.clone(),
                default_groups: vec![],
                default_key_positions: vec![],
            };
            let right_cte_schema = Schema::new(vec![
                Field::new("ck2", DataType::Int64, true),
                Field::new("cs2", DataType::Utf8, true),
                Field::new("sum_v2", DataType::Int64, true),
            ])
            .with_global_ids();
            let left_ref = PhysicalPlan::CteRef {
                id: cte_id,
                schema: cte_schema.clone(),
                partitioning: None,
            };
            let right_ref = PhysicalPlan::CteRef {
                id: cte_id,
                schema: right_cte_schema.clone(),
                partitioning: None,
            };
            let join_schema = Schema::new(
                cte_schema
                    .fields
                    .iter()
                    .chain(right_cte_schema.fields.iter())
                    .cloned()
                    .collect(),
            );
            let body = PhysicalPlan::HashJoin {
                left: Box::new(left_ref),
                right: Box::new(right_ref),
                on: vec![(
                    col_ref(cte_schema.field(0)),
                    col_ref(right_cte_schema.field(0)),
                )],
                join_type: JoinType::Inner,
                filter: None,
                schema: join_schema,
                output_projection: None,
                null_equals_null: vec![true],
                build_side: goose_exec::planner::BuildSide::Right,
            };
            let plan = PhysicalPlan::WithCtes {
                ctes: vec![goose_exec::planner::PhysicalCteDef {
                    id: cte_id,
                    plan: cte_def,
                }],
                body: Box::new(body),
            };
            ("WithCtes(Agg->SelfJoin)".into(), plan, false)
        }
        _ => {
            let join_type = if rng.gen_bool(50) {
                JoinType::Inner
            } else {
                JoinType::Left
            };
            let join_schema = Schema::new(
                left_schema
                    .fields
                    .iter()
                    .chain(right_schema.fields.iter())
                    .cloned()
                    .collect(),
            )
            .with_global_ids();
            let join = PhysicalPlan::HashJoin {
                left: Box::new(scan("l", &left_schema)),
                right: Box::new(scan("r", &right_schema)),
                on: vec![(
                    col_ref(left_schema.field(0)),
                    col_ref(right_schema.field(0)),
                )],
                join_type,
                filter: None,
                schema: join_schema.clone(),
                output_projection: None,
                null_equals_null: vec![false],
                build_side: goose_exec::planner::BuildSide::Right,
            };
            let agg_schema = Schema::new(vec![
                Field::new("lk", DataType::Int64, true),
                Field::new("rs", DataType::Utf8, true),
                Field::new("sum_lv", DataType::Int64, true),
                Field::new("cnt_rv", DataType::Int64, false),
            ])
            .with_global_ids();
            let agg = PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(join),
                group_exprs: vec![col_ref(join_schema.field(0)), col_ref(join_schema.field(6))],
                aggr_exprs: vec![
                    Expr::Aggregate {
                        func: AggFunc::Sum,
                        args: vec![col_ref(join_schema.field(1))],
                        distinct: false,
                        order_by: vec![],
                        filter: None,
                        data_type: DataType::Int64,
                        ignore_nulls: false,
                        limit: None,
                    },
                    Expr::Aggregate {
                        func: AggFunc::Count,
                        args: vec![col_ref(join_schema.field(5))],
                        distinct: false,
                        order_by: vec![],
                        filter: None,
                        data_type: DataType::Int64,
                        ignore_nulls: false,
                        limit: None,
                    },
                ],
                mode: HashAggMode::Single,
                schema: agg_schema.clone(),
                default_groups: vec![],
                default_key_positions: vec![],
            };
            let fetch = [5usize, 25, 100][rng.gen_range(3)];
            let topn = PhysicalPlan::TopN {
                input: Box::new(agg),
                exprs: vec![
                    SortExpr::new(col_ref(agg_schema.field(2)), false, false),
                    SortExpr::new(col_ref(agg_schema.field(0)), true, false),
                    SortExpr::new(col_ref(agg_schema.field(1)), true, false),
                ],
                fetch,
            };
            (
                format!("Pipeline(HashJoin({join_type:?})->HashAgg->TopN({fetch}))"),
                topn,
                true,
            )
        }
    };

    // 1. Reference execution: unlimited memory, 1 driver, contiguous single batch per table.
    let ref_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l",
                left_schema.clone(),
                rows_to_contiguous_batch(&left_schema, &l_rows),
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r",
                right_schema.clone(),
                rows_to_contiguous_batch(&right_schema, &r_rows),
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let ref_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(2048);
    let ref_ctx = ExecutionContext::local(&ref_cfg, &ref_catalog);
    let ref_result = execute_physical_plan(&plan, &ref_ctx).map(|(b, _)| collect_rows(&b));

    // 2. Adversarial execution: fragmented/poisoned/permuted morsels + micro-budget +
    //    fault/cancel/early-drop.
    let regime = rng.gen_range(4); // 0=micro-budget spill, 1=MemoryReserve faults, 2=mid-flight cancel, 3=early stream drop
    let drivers = [1usize, 2, 4][rng.gen_range(3)];
    let limit = if regime == 0 {
        // Favor tight budgets where operators actually spill to disk AND run to completion!
        [
            16 * 1024,
            24 * 1024,
            32 * 1024,
            48 * 1024,
            64 * 1024,
            96 * 1024,
            128 * 1024,
            192 * 1024,
        ][rng.gen_range(8)]
    } else {
        [4 * 1024, 16 * 1024, 32 * 1024, 64 * 1024, 128 * 1024][rng.gen_range(5)]
    };
    let fault_ppm = if regime == 1 {
        [5_000u32, 20_000, 80_000, 200_000][rng.gen_range(4)]
    } else {
        0
    };
    let cancel_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cancel_after = (regime == 2).then(|| rng.gen_range(4));
    let early_drop_after = (regime == 3).then(|| rng.gen_range(3));

    let (l_adv_batches, l_order) = slice_adversarial_batches(&mut rng, &left_schema, &l_rows);
    let (r_adv_batches, r_order) = slice_adversarial_batches(&mut rng, &right_schema, &r_rows);
    let adv_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(AdversarialMorselSource::new(
                "l",
                left_schema,
                l_adv_batches,
                l_order,
                Some(cancel_flag.clone()),
                cancel_after,
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(AdversarialMorselSource::new(
                "r",
                right_schema,
                r_adv_batches,
                r_order,
                Some(cancel_flag.clone()),
                cancel_after.map(|k| k + 1),
            )) as Arc<dyn TableSource>,
        ),
    ]);

    let detail = format!(
        "scenario={scenario_name} profile={profile:?} rows=({l_rows_n},{r_rows_n}) pad={pad_len} \
         regime={regime} drivers={drivers} limit={limit} fault_ppm={fault_ppm} cancel_after={cancel_after:?}"
    );

    let spill_dir = tempfile::tempdir().unwrap();
    let spill: Arc<dyn SpillRuntime> =
        Arc::new(DiskSpillRuntime::new(spill_dir.path().to_path_buf()));
    let pool = MemoryPool::new(limit);
    let adv_cfg = ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_batch_size([7usize, 32, 128][rng.gen_range(3)]);

    let adv_result: Option<Result<Vec<RowVector>, _>> = {
        let mut sim_cfg = goose_ir::runtime::SimConfig::new(seed);
        if fault_ppm > 0 {
            sim_cfg = sim_cfg.fault(goose_ir::runtime::FaultPoint::MemoryReserve, fault_ppm);
        }
        let gctx = goose_ir::GlobalContext::isolated()
            .simulation(goose_ir::runtime::SimRuntime::new(sim_cfg))
            .build();
        let _entered = gctx.enter();
        let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&gctx));

        let mut exec_ctx = ExecutionContext::local(&adv_cfg, &adv_catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(Arc::clone(&spill));
        if regime == 2 {
            exec_ctx = exec_ctx.with_shared_cancelled(Arc::clone(&cancel_flag));
        }
        if let Some(take_n) = early_drop_after {
            match execute_physical_plan_stream(&plan, &exec_ctx) {
                Ok(mut stream) => {
                    let mut early_err = None;
                    for _ in 0..take_n {
                        match stream.next() {
                            Some(Ok(_)) => {}
                            Some(Err(err)) => {
                                early_err = Some(err);
                                break;
                            }
                            None => break,
                        }
                    }
                    drop(stream);
                    early_err.map(Err)
                }
                Err(err) => Some(Err(err)),
            }
        } else {
            Some(execute_physical_plan_stream(&plan, &exec_ctx).and_then(|s| s.collect()))
        }
    };

    // Axiom 1: Result & error parity + peak cap invariant.
    let mut completed_ok = false;
    match (&ref_result, adv_result) {
        (_, None) => {
            // Early stream drop: verify zero leaks and peak cap only.
            assert!(
                pool.peak_bytes() <= pool.limit_bytes(),
                "{}\npool cap exceeded on early stream drop: peak={} > limit={}",
                replay_header(seed, &detail),
                pool.peak_bytes(),
                pool.limit_bytes()
            );
        }
        (Ok(expected), Some(Ok(batches))) => {
            completed_ok = true;
            stats.ok += 1;
            let actual = collect_rows(&batches);
            compare_exact_rows(expected, &actual, ordered).unwrap_or_else(|e| {
                panic!(
                    "{}\nresult mismatch vs unlimited contiguous reference: {e}",
                    replay_header(seed, &detail)
                )
            });
            assert!(
                pool.peak_bytes() <= pool.limit_bytes(),
                "{}\npool cap exceeded: peak={} > limit={}",
                replay_header(seed, &detail),
                pool.peak_bytes(),
                pool.limit_bytes()
            );
        }
        (Ok(_), Some(Err(err))) => {
            if err.code == ErrorCode::Cancelled {
                stats.cancelled += 1;
            } else if err.code == ErrorCode::MemoryLimitExceeded {
                stats.oom += 1;
            }
            let allowed = if regime == 2 {
                matches!(
                    err.code,
                    ErrorCode::Cancelled | ErrorCode::MemoryLimitExceeded
                )
            } else {
                err.code == ErrorCode::MemoryLimitExceeded
            };
            assert!(
                allowed,
                "{}\nunexpected execution error (code={:?}): {err}",
                replay_header(seed, &detail),
                err.code
            );
        }
        (Err(ref_err), Some(Ok(_))) => {
            panic!(
                "{}\nreference errored ({:?}: {ref_err}) but adversarial run succeeded!",
                replay_header(seed, &detail),
                ref_err.code
            );
        }
        (Err(ref_err), Some(Err(adv_err))) => {
            let allowed = adv_err.code == ref_err.code
                || adv_err.code == ErrorCode::MemoryLimitExceeded
                || (regime == 2 && adv_err.code == ErrorCode::Cancelled);
            assert!(
                allowed,
                "{}\nerror mismatch: ref={:?}, adv={:?} ({adv_err})",
                replay_header(seed, &detail),
                ref_err.code,
                adv_err.code
            );
        }
    }

    let files = spill.files_created();
    let bytes = spill.bytes_spilled();
    if files > 0 || bytes > 0 {
        stats.spilled_runs += 1;
        if completed_ok {
            stats.ok_spilled += 1;
        }
        stats.spill_files += files;
        stats.spilled_bytes += bytes;
    }
    assert_eq!(
        spill.live_bytes(),
        0,
        "{}\noperator leaked {} live spill bytes",
        replay_header(seed, &detail),
        spill.live_bytes()
    );

    // Axiom 2: Zero reserved byte leak after dropping stream and spill runtime.
    drop(spill);
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "{}\nmemory pool leaked {} reserved bytes",
        replay_header(seed, &detail),
        pool.reserved_bytes()
    );

    // Axiom 3: Zero orphan spill files left on disk.
    let orphans = count_files_recursive(spill_dir.path());
    assert_eq!(
        orphans,
        0,
        "{}\nleft {orphans} orphan spill files in {:?}",
        replay_header(seed, &detail),
        spill_dir.path()
    );
}

#[test]
fn consume_once_fetch_failure_preserves_chunks_for_retry() {
    use goose_distributed::partition_store::AttemptSpec;
    use goose_distributed::partition_store::FetchChunkRequest;
    use goose_distributed::partition_store::FetchStatus;
    use goose_distributed::partition_store::LocalFetchItem;
    use goose_distributed::partition_store::ShufflePartitionStore;
    use goose_distributed::shuffle_reservoir::ShuffleReservoirConfig;
    use goose_vector::encode_row_vector_chunk;

    // Shrunk regression for GitHub #1114: both `fetch_local` and `fetch_chunks` (at EOF) on a
    // `consume_once` attempt must NOT reclaim `[byte_offset, next_offset)` before
    // `materialize_wire_chunks` succeeds; otherwise a retry after `MemoryLimitExceeded` silently
    // loses rows.
    for use_local_fetch in [true, false] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("s", DataType::Utf8, false),
        ]));
        let ks: Vec<_> = (0..32i64).map(ScalarValue::Int64).collect();
        let ss: Vec<_> = (0..32i64)
            .map(|i| ScalarValue::Utf8(format!("payload_{i:02}_{}", "x".repeat(64))))
            .collect();
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
            ],
        )
        .unwrap();
        let wire = Arc::new(encode_row_vector_chunk(&[batch]));

        let spill_dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(spill_dir.path().to_path_buf()));
        let pool = MemoryPool::new(64 * 1024);
        let rcfg = ShuffleReservoirConfig::with_limits(64 * 1024, u64::MAX, 1, 1);
        let store = ShufflePartitionStore::with_reservoir_config(pool.clone(), true, rcfg);
        let job_id = if use_local_fetch { 91_114 } else { 91_115 };
        let attempt_id = 1;
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        store.open_job(job_id);

        let writer = store
            .begin_attempt_with(AttemptSpec {
                job_id,
                attempt_id,
                producer_id: 0,
                num_partitions: 1,
                consume_once: true,
                spill: Some(spill.clone()),
                overflow_store: None,
                cancelled: cancelled.clone(),
            })
            .unwrap();
        writer.append_wire_outcome(0, wire).unwrap();
        writer.add_rows(32);
        writer.seal().unwrap();

        let req = FetchChunkRequest {
            job_id,
            exchange_id: 1,
            attempt_id,
            partition_id: 0,
            byte_offset: 0,
            end_offset: u64::MAX,
            max_bytes: 256 * 1024,
            wait_ms: 0,
            pipelined: false,
        };

        // 1. Force 100% `MemoryReserve` refusal during replay materialization.
        {
            let sim = goose_ir::GlobalContext::isolated()
                .simulation(goose_ir::runtime::SimRuntime::new(
                    goose_ir::runtime::SimConfig::new(1114)
                        .fault(goose_ir::runtime::FaultPoint::MemoryReserve, 1_000_000),
                ))
                .build();
            let _entered = sim.enter();
            let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&sim));
            let err = if use_local_fetch {
                store.fetch_local(req).unwrap_err()
            } else {
                store.fetch_chunks(req).unwrap_err()
            };
            assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
        }

        // 2. Retry at the exact same `byte_offset = 0` without fault injection: all 32 rows must
        //    still be intact and returned!
        let mut got_rows = 0usize;
        if use_local_fetch {
            let resp = store.fetch_local(req).unwrap();
            assert_eq!(resp.status, FetchStatus::Eof);
            for item in resp.items {
                match item {
                    LocalFetchItem::Wire(chunk) => {
                        for b in goose_distributed::decode_wire_chunk(&chunk).unwrap() {
                            got_rows += b.active_rows();
                        }
                    }
                    LocalFetchItem::Rows(b) => got_rows += b.active_rows(),
                }
            }
        } else {
            let resp = store.fetch_chunks(req).unwrap();
            assert_eq!(resp.status, FetchStatus::Eof);
            for chunk in &resp.chunks {
                for b in goose_distributed::decode_wire_chunk(chunk).unwrap() {
                    got_rows += b.active_rows();
                }
            }
        }
        assert_eq!(
            got_rows, 32,
            "use_local_fetch={use_local_fetch}: retry after failed consume_once fetch lost rows"
        );

        store.clear_job(job_id);
        drop(store);
        assert_eq!(spill.live_bytes(), 0);
        drop(spill);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(count_files_recursive(spill_dir.path()), 0);
    }
}

#[test]
fn clear_job_waits_for_background_drain_handle_release() {
    use goose_distributed::partition_store::AttemptSpec;
    use goose_distributed::partition_store::ShufflePartitionStore;
    use goose_distributed::shuffle_reservoir::ShuffleReservoirConfig;
    use goose_vector::encode_row_vector_chunk;

    // Regression for GitHub #1117: background async drain tasks must drop their strong
    // `AttemptPartitions`, `ShufflePartitionStore`, and `SpillRuntime` handles BEFORE signaling
    // `drain_done_cv`, so `spill.live_bytes()` and `pool.reserved_bytes()` are immediately 0 once
    // `ShuffleAttemptWriter::drop` + `clear_job` return.
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let ks: Vec<_> = (0..16i64).map(ScalarValue::Int64).collect();
    let ss: Vec<_> = (0..16i64)
        .map(|i| ScalarValue::Utf8(format!("drain_{i:02}_{}", "p".repeat(384))))
        .collect();
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &ss).unwrap(),
        ],
    )
    .unwrap();
    let wire = Arc::new(encode_row_vector_chunk(&[batch]));

    for iter in 0..24u64 {
        let spill_dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(spill_dir.path().to_path_buf()));
        let pool = MemoryPool::new(8 * 1024);
        let rcfg = ShuffleReservoirConfig::with_limits(8 * 1024, u64::MAX, 1, 1);
        let store = ShufflePartitionStore::with_reservoir_config(pool.clone(), false, rcfg);
        let job_id = 91_117 + iter;
        let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        store.open_job(job_id);

        let writer = store
            .begin_attempt_with(AttemptSpec {
                job_id,
                attempt_id: 1,
                producer_id: 0,
                num_partitions: 4,
                consume_once: false,
                spill: Some(spill.clone()),
                overflow_store: None,
                cancelled: cancelled.clone(),
            })
            .unwrap();
        for p in 0..4u16 {
            let _ = writer.append_wire_outcome(p, Arc::clone(&wire));
        }
        cancelled.store(true, std::sync::atomic::Ordering::Release);
        store.cancel_job(job_id);
        drop(writer);
        store.clear_job(job_id);
        drop(store);

        assert_eq!(
            spill.live_bytes(),
            0,
            "iter={iter}: spill.live_bytes() non-zero immediately after clear_job + drop(store)"
        );
        drop(spill);
        assert_eq!(pool.reserved_bytes(), 0);
        assert_eq!(count_files_recursive(spill_dir.path()), 0);
    }
}

#[test]
fn f4_exec_reservation_fault_and_morsel_spill_fuzzer() {
    let gctx = goose_ir::GlobalContext::current();
    let start_seed: u64 = gctx
        .env_var("GOOSE_EXEC_FUZZ_SEED")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let seeds: u64 = gctx
        .env_var("GOOSE_EXEC_FUZZ_SEEDS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(64);
    let mut stats = F4Stats::default();
    let trace = gctx.env_var_os("GOOSE_EXEC_FUZZ_TRACE").is_some();
    for offset in 0..seeds {
        let seed = start_seed.wrapping_add(offset);
        if trace {
            eprintln!("[F4] seed={seed}");
        }
        run_operator_fuzz_seed(seed, &mut stats);
    }
    eprintln!(
        "[F4 summary] seeds={} ok={} ok_spilled={} oom={} cancelled={} shuffle={} spilled_runs={} spill_files={} spilled_bytes={}",
        stats.total,
        stats.ok,
        stats.ok_spilled,
        stats.oom,
        stats.cancelled,
        stats.shuffle_runs,
        stats.spilled_runs,
        stats.spill_files,
        stats.spilled_bytes,
    );
    if seeds >= 64 {
        assert!(
            stats.spilled_runs > 0,
            "F4 fuzzer expected real disk spill runs across {seeds} seeds, got 0"
        );
        assert!(
            stats.cancelled > 0,
            "F4 fuzzer expected real mid-flight cancellations across {seeds} seeds, got 0"
        );
    }
}

#[test]
fn spilled_grace_join_to_agg_streams_without_spill_boundary_and_coalesces_frames_regression_1104() {
    use goose_exec::test_utils::memory_pool::MemoryReservation;
    use goose_exec::test_utils::metrics::OperatorMetrics;
    use goose_exec::test_utils::operators::hash_join::spill::GracePartitionWriters;

    fn count_files(dir: &std::path::Path) -> usize {
        if !dir.exists() {
            return 0;
        }
        let mut total = 0usize;
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    total += count_files(&p);
                } else {
                    total += 1;
                }
            }
        }
        total
    }

    // 1. Verify GraceJoin -> spillable HashAgg streams directly without writing redundant
    //    `SpillBoundary` files, preserves exact oracle output, and leaves zero leaks/orphans.
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("grp", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("lpad", DataType::Utf8, false).with_id(goose_ir::next_column_id()),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("rval", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        Field::new("rpad", DataType::Utf8, false).with_id(goose_ir::next_column_id()),
    ]);

    let l_rows = 12_000usize;
    let r_rows = 8_000usize;
    let l_ks: Vec<_> = (0..l_rows as i64)
        .map(|i| ScalarValue::Int64(i % 6_000))
        .collect();
    let l_grps: Vec<_> = (0..l_rows as i64)
        .map(|i| ScalarValue::Int64(i % 25))
        .collect();
    let l_pads: Vec<_> = (0..l_rows)
        .map(|i| ScalarValue::Utf8(format!("left-payload-{i:06}-{}", "x".repeat(48))))
        .collect();
    let left_batch = RowVector::new(
        Arc::new(left_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &l_ks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &l_grps).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &l_pads).unwrap(),
        ],
    )
    .expect("left batch");

    let r_ks: Vec<_> = (0..r_rows as i64)
        .map(|i| ScalarValue::Int64((i * 3) % 6_000))
        .collect();
    let r_vals: Vec<_> = (0..r_rows as i64)
        .map(|i| ScalarValue::Int64((i % 100) + 1))
        .collect();
    let r_pads: Vec<_> = (0..r_rows)
        .map(|i| ScalarValue::Utf8(format!("right-payload-{i:06}-{}", "y".repeat(48))))
        .collect();
    let right_batch = RowVector::new(
        Arc::new(right_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &r_ks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &r_vals).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &r_pads).unwrap(),
        ],
    )
    .expect("right batch");

    let mut catalog = HashMap::new();
    catalog.insert(
        "fact_l".to_string(),
        Arc::new(MemoryTableSource::new(
            "fact_l",
            left_schema.clone(),
            vec![left_batch],
        )) as Arc<dyn TableSource>,
    );
    catalog.insert(
        "dim_r".to_string(),
        Arc::new(MemoryTableSource::new(
            "dim_r",
            right_schema.clone(),
            vec![right_batch],
        )) as Arc<dyn TableSource>,
    );

    let join_schema = left_schema.merge(&right_schema);
    let agg_schema = Schema::new(vec![
        left_schema.field(1).clone(),
        Field::new("sum_rval", DataType::Int64, true).with_id(goose_ir::next_column_id()),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(scan("fact_l", &left_schema)),
            right: Box::new(scan("dim_r", &right_schema)),
            on: vec![(
                col_ref(left_schema.field(0)),
                col_ref(right_schema.field(0)),
            )],
            join_type: JoinType::Inner,
            filter: None,
            schema: join_schema,
            output_projection: None,
            null_equals_null: vec![false],
            build_side: goose_exec::planner::BuildSide::Right,
        }),
        group_exprs: vec![col_ref(left_schema.field(1))],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col_ref(right_schema.field(1))],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        mode: HashAggMode::Single,
        schema: agg_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };

    let oracle_cfg = ExecutionConfig::default().with_num_drivers(2);
    let oracle_ctx = ExecutionContext::local(&oracle_cfg, &catalog);
    let (oracle_batches, _) =
        execute_physical_plan(&plan, &oracle_ctx).expect("unconstrained oracle");
    let expected = collect_rows(&oracle_batches);

    let tmp = tempfile::tempdir().expect("tempdir");
    let spill_dir = tmp.path().join("spill_1104");
    let spill = Arc::new(DiskSpillRuntime::new(spill_dir.clone()));
    let pool = MemoryPool::new(512 * 1024);
    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(512)
        .with_morsel_size(1024);
    let spill_ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill) as Arc<dyn SpillRuntime>);
    let (actual_batches, _) =
        execute_physical_plan(&plan, &spill_ctx).expect("spilled Grace->HashAgg");
    let actual = collect_rows(&actual_batches);
    compare_rows(&expected, &actual, &ResultPolicy::unordered())
        .expect("spilled Grace->HashAgg parity mismatch");
    assert_eq!(pool.reserved_bytes(), 0, "MemoryPool reservation leak");
    assert!(
        spill.bytes_spilled() > 0,
        "expected Grace join to spill under 512 KiB pool"
    );
    // 64 build + 64 probe = at most 128 Grace partition files; zero extra `SpillBoundary` files.
    assert!(
        spill.files_created() <= 128,
        "expected direct Grace->HashAgg streaming without extra SpillBoundary files, got {} files",
        spill.files_created()
    );
    drop(spill_ctx);
    drop(spill);
    assert_eq!(count_files(&spill_dir), 0, "orphan spill files remained");

    // 2. Verify `GracePartitionWriters` coalesces slices under tight pool headroom (>= limit/16)
    //    rather than collapsing to 1-row frames per slice.
    let writer_tmp = tempfile::tempdir().expect("writer tempdir");
    let writer_spill: Arc<dyn SpillRuntime> =
        Arc::new(DiskSpillRuntime::new(writer_tmp.path().join("w")));
    let w_pool = MemoryPool::new(2 * 1024 * 1024);
    // Occupy 60% of the pool (leaving > 1/4 staging headroom) and verify radix slices coalesce
    // into full frames without leaking reservations.
    let mut blocker = MemoryReservation::new(Some(Arc::clone(&w_pool)), "Blocker");
    blocker
        .try_grow(1200 * 1024)
        .expect("reserve 60% of 2 MiB pool");
    let writers = GracePartitionWriters::new(
        "coalesce_1104",
        vec![col_ref(left_schema.field(0))],
        writer_spill,
        OperatorMetrics::new_arc(),
        0,
        16,
    )
    .with_memory_pool(Some(Arc::clone(&w_pool)))
    .with_drivers(2);
    let grp_col: Vec<_> = (0..1024i64).map(ScalarValue::Int64).collect();
    let pad_col = vec![ScalarValue::Utf8("pad".to_string()); 1024];
    for chunk in 0..8usize {
        let base = (chunk * 1024) as i64;
        let k_col: Vec<_> = (base..base + 1024).map(ScalarValue::Int64).collect();
        let b = RowVector::new(
            Arc::new(left_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &k_col).unwrap(),
                Vector::from_scalars(&DataType::Int64, &grp_col).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &pad_col).unwrap(),
            ],
        )
        .expect("chunk");
        writers.write_batch(b).expect("write chunk");
    }
    let readers = writers.finish().expect("finish writers");
    let total_frames: usize = readers.iter().flatten().map(|r| r.num_batches()).sum();
    // 8 batches * 16 partitions = 128 uncoalesced slices; with staging headroom active above
    // the 1/4 pool threshold, frames coalesce dramatically (< 64 frames total).
    assert!(
        total_frames < 64,
        "expected coalesced spill frames under 60%-occupied pool, got {total_frames} frames"
    );
    drop(readers);
    drop(blocker);
    assert_eq!(w_pool.reserved_bytes(), 0);
}
