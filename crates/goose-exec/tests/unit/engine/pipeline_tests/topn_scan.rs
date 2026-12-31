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

//! Global TopN over Parquet scans: splits ordered by their statistics, skipped once the
//! shared cutoff excludes them, with results identical to a full sort.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::ProfileOperatorKind;
use goose_exec::config::ExecutionConfig;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::execute_physical_plan;
use crate::engine::pipeline::source::build_scan_source;
use crate::engine::steps::PipelineSource;
use crate::operators::sort::TopNCutoff;
use crate::operators::sort::compare_scalars_with_sort;
use crate::planner::PhysicalPlan;

const ROWS: i64 = 20_000;
const GROUP_ROWS: usize = 1_000;
const SEQ: usize = 0;
const K: usize = 1;
const GRP: usize = 2;
const F: usize = 3;
const S: usize = 4;

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("seq", DataType::Int64, false).with_id(goose_ir::ColumnId(1)),
        Field::new("k", DataType::Int64, true).with_id(goose_ir::ColumnId(2)),
        Field::new("grp", DataType::Int64, false).with_id(goose_ir::ColumnId(3)),
        Field::new("f", DataType::Float64, true).with_id(goose_ir::ColumnId(4)),
        Field::new("s", DataType::Utf8, false).with_id(goose_ir::ColumnId(5)),
        Field::new("payload", DataType::Utf8, false).with_id(goose_ir::ColumnId(6)),
    ])
}

fn row(seq: i64) -> Vec<ScalarValue> {
    let k = if seq % 1_009 == 7 {
        ScalarValue::Null(DataType::Int64)
    } else {
        ScalarValue::Int64(seq)
    };
    let f = match seq {
        _ if seq % 1_013 == 5 => ScalarValue::Float64(f64::NAN),
        _ if seq % 1_019 == 11 => ScalarValue::Null(DataType::Float64),
        _ => ScalarValue::Float64(seq as f64 * 0.5),
    };
    vec![
        ScalarValue::Int64(seq),
        k,
        ScalarValue::Int64(seq / 100),
        f,
        ScalarValue::Utf8(format!("{seq:08}")),
        ScalarValue::Utf8(format!("payload-{seq}")),
    ]
}

/// Two Parquet files of ascending or shuffled rows, 1,000 rows per row group, removed when
/// the returned directory guard drops.
fn table(
    shuffled: bool,
) -> (
    tempfile::TempDir,
    Arc<dyn TableSource>,
    Vec<Vec<ScalarValue>>,
) {
    let schema = schema();
    let mut seqs: Vec<i64> = (0..ROWS).collect();
    if shuffled {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        for i in (1..seqs.len()).rev() {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            seqs.swap(i, (state >> 33) as usize % (i + 1));
        }
    }
    let rows: Vec<_> = seqs.iter().map(|&seq| row(seq)).collect();
    let dir = tempfile::tempdir().unwrap();
    let mut paths = Vec::new();
    for (index, part) in rows.chunks(rows.len() / 2).enumerate() {
        let columns = schema
            .fields
            .iter()
            .enumerate()
            .map(|(c, field)| {
                let values: Vec<_> = part.iter().map(|r| r[c].clone()).collect();
                Vector::from_scalars(&field.data_type, &values).unwrap()
            })
            .collect();
        let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
        let path = dir.path().join(format!("part-{index}.parquet"));
        goose_io::write_parquet_file(&path, &schema, &[batch], GROUP_ROWS).unwrap();
        paths.push(path);
    }
    let source = goose_io::ParquetTableSource::open("logs", paths).unwrap();
    (dir, Arc::new(source), rows)
}

struct Case {
    order: Vec<(usize, bool, bool)>,
    filter: bool,
    skip: usize,
    fetch: usize,
}

fn sort_exprs(order: &[(usize, bool, bool)]) -> Vec<SortExpr> {
    let schema = schema();
    order
        .iter()
        .map(|&(c, asc, nulls_first)| SortExpr::new(col_ref(schema.field(c)), asc, nulls_first))
        .collect()
}

fn plan(case: &Case) -> PhysicalPlan {
    let schema = schema();
    let mut input = PhysicalPlan::Scan {
        spec: TableScanSpec::new("logs", schema.clone()),
    };
    if case.filter {
        input = PhysicalPlan::Filter {
            input: Box::new(input),
            predicate: col_ref(schema.field(SEQ)).lt(lit(15_000_i64)),
        };
    }
    // Reorder the columns so the scan column of the primary key differs from its output slot.
    let exprs = (0..schema.len()).rev().map(|c| col_ref(schema.field(c)));
    let input = PhysicalPlan::Project {
        input: Box::new(input),
        exprs: exprs.collect(),
        schema: Schema::new(schema.fields.iter().rev().cloned().collect()),
    };
    let topn = PhysicalPlan::TopN {
        input: Box::new(input),
        exprs: sort_exprs(&case.order),
        fetch: case.skip + case.fetch,
    };
    if case.skip == 0 {
        topn
    } else {
        PhysicalPlan::Limit {
            input: Box::new(topn),
            skip: case.skip,
            fetch: Some(case.fetch),
        }
    }
}

/// The sort keys of the expected page. Ties may pick different rows, so rows are compared by
/// their keys and checked against the table separately.
fn expected(rows: &[Vec<ScalarValue>], case: &Case) -> Vec<Vec<ScalarValue>> {
    let exprs = sort_exprs(&case.order);
    let mut kept: Vec<_> = rows
        .iter()
        .filter(|r| !case.filter || matches!(r[SEQ], ScalarValue::Int64(seq) if seq < 15_000))
        .collect();
    let cmp = |a: &&Vec<ScalarValue>, b: &&Vec<ScalarValue>| {
        case.order
            .iter()
            .zip(&exprs)
            .map(|(&(c, _, _), e)| compare_scalars_with_sort(&a[c], &b[c], e))
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal)
    };
    kept.sort_by(cmp);
    kept.iter()
        .skip(case.skip)
        .take(case.fetch)
        .map(|r| keys(r, case))
        .collect()
}

fn keys(row: &[ScalarValue], case: &Case) -> Vec<ScalarValue> {
    case.order.iter().map(|&(c, _, _)| row[c].clone()).collect()
}

fn same(a: &[Vec<ScalarValue>], b: &[Vec<ScalarValue>]) -> bool {
    let value = |v: &ScalarValue| match v {
        ScalarValue::Float64(f) if f.is_nan() => "NaN".to_owned(),
        v => format!("{v:?}"),
    };
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| x.iter().map(value).eq(y.iter().map(value)))
}

fn run(
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    cfg: &ExecutionConfig,
    case: &Case,
    spill: Option<&std::path::Path>,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let mut ctx = ExecutionContext::local(cfg, catalog);
    if let Some(dir) = spill {
        ctx = ctx.with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(dir)));
    }
    let (batches, profile) = execute_physical_plan(&plan(case), &ctx).unwrap();
    let width = schema().len();
    let mut out = Vec::new();
    for batch in batches {
        let batch = batch.compact();
        for r in 0..batch.num_rows {
            // The projection reversed the columns.
            let mut values: Vec<_> = (0..width).map(|c| batch.column(c).get_scalar(r)).collect();
            values.reverse();
            let ScalarValue::Int64(seq) = values[SEQ] else {
                panic!("seq {values:?}")
            };
            assert!(same(&[values.clone()], &[row(seq)]), "{values:?}");
            out.push(keys(&values, case));
        }
    }
    (out, profile)
}

fn find<'a>(
    node: &'a ExecutionProfileNode,
    pick: &dyn Fn(&ProfileOperatorKind) -> bool,
) -> Option<&'a ExecutionProfileNode> {
    if pick(&node.kind) {
        return Some(node);
    }
    node.children.iter().find_map(|child| find(child, pick))
}

fn topn_node(profile: &ExecutionProfile) -> &ExecutionProfileNode {
    find(profile.root.as_ref().unwrap(), &|k| {
        matches!(k, ProfileOperatorKind::TopN)
    })
    .expect("TopN profile")
}

fn scan_node(profile: &ExecutionProfile) -> &ExecutionProfileNode {
    find(profile.root.as_ref().unwrap(), &|k| {
        matches!(k, ProfileOperatorKind::Scan { .. })
    })
    .expect("scan profile")
}

fn catalog(source: Arc<dyn TableSource>) -> HashMap<String, Arc<dyn TableSource>> {
    [("logs".to_string(), source)].into_iter().collect()
}

fn config(drivers: usize) -> ExecutionConfig {
    ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_morsel_size(GROUP_ROWS)
        .with_batch_size(256)
}

/// `ORDER BY seq DESC LIMIT 50` over ascending files reads the last row group first and
/// skips the others, copying at most `fetch` rows per ingested batch.
#[test]
fn topn_scan_reads_best_row_groups_first_and_skips_dominated_ones() {
    let (_dir, source, rows) = table(false);
    let catalog = catalog(source);
    let case = Case {
        order: vec![(SEQ, false, false)],
        filter: false,
        skip: 0,
        fetch: 50,
    };
    for drivers in [1, 4] {
        let (got, profile) = run(&catalog, &config(drivers), &case, None);
        assert!(same(&got, &expected(&rows, &case)), "{drivers}: {got:?}");
        let topn = topn_node(&profile);
        let counters = topn.metrics.topn;
        let groups = ROWS as u64 / GROUP_ROWS as u64;
        let scanned = scan_node(&profile).metrics.rows_out;
        if drivers == 1 {
            // The best row group publishes the cutoff that excludes every other one.
            assert!(counters.pruned_splits >= groups - 1, "{counters:?}");
            assert!(scanned <= GROUP_ROWS as u64, "scanned {scanned}");
        } else {
            // Drivers start on separate splits and may steal a peer's better splits before
            // that peer publishes, so only a share of the groups is guaranteed to be skipped.
            assert!(counters.pruned_splits >= groups / 2, "{counters:?}");
            assert!(scanned <= ROWS as u64 / 2, "scanned {scanned}");
        }
        let batches = topn.metrics.batches_in;
        assert!(counters.payload_copies <= batches * 50, "{counters:?}");
        assert!(
            counters.replacements < counters.payload_copies,
            "{counters:?}"
        );
        assert!(counters.comparisons > 0 && counters.ingest_ns > 0 && counters.merge_ns > 0);
        assert!(topn.metrics.wall_time_ns >= counters.ingest_ns);
        let tree = profile.format_tree();
        assert!(
            tree.contains("topn_pruned_splits=") && tree.contains("payload_copies="),
            "{tree}"
        );
    }
}

/// Every order, NULL placement, NaN, tie, filter and offset returns the rows of a full sort,
/// whether the files are ascending or shuffled.
#[test]
fn topn_scan_matches_full_sort_across_orders_filters_and_offsets() {
    let orders = [
        vec![(K, false, false)],
        vec![(K, true, true)],
        vec![(K, false, true)],
        vec![(K, true, false)],
        vec![(GRP, true, false), (SEQ, false, false)],
        vec![(GRP, false, false), (SEQ, true, false)],
        vec![(F, false, false)],
        vec![(F, true, true)],
        vec![(F, true, false)],
        vec![(S, false, false)],
    ];
    for shuffled in [false, true] {
        let (_dir, source, rows) = table(shuffled);
        let catalog = catalog(source);
        for order in &orders {
            for (filter, skip) in [(false, 0), (true, 0), (false, 30), (true, 1_200)] {
                let case = Case {
                    order: order.clone(),
                    filter,
                    skip,
                    fetch: 40,
                };
                let want = expected(&rows, &case);
                for drivers in [1, 3] {
                    let (got, _) = run(&catalog, &config(drivers), &case, None);
                    assert!(
                        same(&got, &want),
                        "shuffled={shuffled} order={order:?} filter={filter} skip={skip} drivers={drivers}\n{got:?}\n{want:?}"
                    );
                }
            }
        }
    }
}

/// A TopN that exceeds its memory budget spills its candidates and sorts externally, with
/// the same rows as the in-memory heap. One driver and a `fetch` far above the budget make
/// the switch to the spill fallback certain.
#[test]
fn topn_scan_spill_fallback_preserves_results_under_low_memory() {
    let (_dir, source, rows) = table(false);
    let catalog = catalog(source);
    let spill = tempfile::tempdir().unwrap();
    let case = Case {
        order: vec![(SEQ, false, false), (K, true, false)],
        filter: true,
        skip: 100,
        fetch: 10_000,
    };
    let cfg = config(1).with_memory_limit_bytes(Some(2 << 20));
    let (got, profile) = run(&catalog, &cfg, &case, Some(spill.path()));
    assert!(same(&got, &expected(&rows, &case)));
    assert!(
        profile.aggregate_spilled_bytes() > 0,
        "{}",
        profile.format_tree()
    );
}

fn binary(left: Expr, op: BinaryOp, right: Expr, data_type: DataType) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(left),
        op,
        right: Box::new(right),
        data_type,
    }
}

/// `10 DIV (seq - divisor)`, which fails on the row whose `seq` equals `divisor`.
fn quotient(divisor: i64) -> Expr {
    let seq = col_ref(schema().field(SEQ));
    let shifted = binary(seq, BinaryOp::Sub, lit(divisor), DataType::Int64);
    binary(lit(10_i64), BinaryOp::IntDiv, shifted, DataType::Int64)
}

/// `10 DIV (seq - divisor) >= -100`, true on every row but the failing one.
fn fallible_filter(divisor: i64) -> Expr {
    binary(
        quotient(divisor),
        BinaryOp::GtEq,
        lit(-100_i64),
        DataType::Boolean,
    )
}

/// `ORDER BY seq DESC LIMIT 50` over ascending files, with a fallible expression in the
/// scan's own filters, a pipeline filter, a projection or a secondary sort key.
fn fallible_plan(place: &str, divisor: i64) -> PhysicalPlan {
    let schema = schema();
    let seq = col_ref(schema.field(SEQ));
    let mut input = PhysicalPlan::Scan {
        spec: TableScanSpec::new("logs", schema.clone()),
    };
    let mut exprs = vec![SortExpr::new(seq.clone(), false, false)];
    match place {
        "scan filter" => {
            let mut spec = TableScanSpec::new("logs", schema.clone());
            spec.filters.push(fallible_filter(divisor));
            input = PhysicalPlan::Scan { spec };
        }
        "filter" => {
            input = PhysicalPlan::Filter {
                input: Box::new(input),
                predicate: fallible_filter(divisor),
            };
        }
        "project" => {
            input = PhysicalPlan::Project {
                input: Box::new(input),
                exprs: vec![seq, quotient(divisor)],
                schema: Schema::new(vec![
                    schema.field(SEQ).clone(),
                    Field::new("q", DataType::Int64, true),
                ]),
            };
        }
        "sort key" => exprs.push(SortExpr::new(quotient(divisor), true, false)),
        _ => unreachable!(),
    }
    PhysicalPlan::TopN {
        input: Box::new(input),
        exprs,
        fetch: 50,
    }
}

/// A split skipped by the cutoff would also skip its rows' errors. A fallible pipeline
/// filter, projection or sort key therefore disables split pruning, and the error is
/// raised even though the failing row lies in a split whose statistics are dominated.
#[test]
fn topn_scan_never_skips_splits_that_could_raise_errors() {
    let (_dir, source, _) = table(false);
    let catalog = catalog(source);
    for place in ["filter", "project", "sort key"] {
        for drivers in [1, 4] {
            let cfg = config(drivers);
            let ctx = ExecutionContext::local(&cfg, &catalog);
            // Row 5 sits in the first row group, which the cutoff would skip.
            let result = execute_physical_plan(&fallible_plan(place, 5), &ctx);
            let Err(error) = result else {
                panic!("{place} with {drivers} drivers suppressed the division by zero");
            };
            assert!(
                format!("{error:?}").to_lowercase().contains("zero"),
                "{place}: {error:?}"
            );
            // The same plan without a failing row still disables pruning.
            let (_, profile) = execute_physical_plan(&fallible_plan(place, -1), &ctx).unwrap();
            assert_eq!(topn_node(&profile).metrics.topn.pruned_splits, 0, "{place}");
        }
    }
}

/// The scan's own filters are gated like pipeline steps. Parquet applies only simple scan
/// filters and leaves the rest to the plan, so the gate is checked where the scan is
/// built: a fallible scan filter leaves the TopN unattached and no split is skipped, while
/// an infallible one keeps pruning on.
#[test]
fn topn_scan_filters_must_be_infallible_to_prune() {
    let (_dir, source, _) = table(false);
    let catalog = catalog(source);
    let cfg = config(1);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let schema = schema();
    let order = [SortExpr::new(col_ref(schema.field(SEQ)), false, false)];
    let cutoff = TopNCutoff::new(&order, 50, None).unwrap();
    let attached = |filter: Expr| {
        let mut spec = TableScanSpec::new("logs", schema.clone());
        spec.filters.push(filter);
        let PipelineSource::Table { topn, .. } =
            build_scan_source(&spec, &mut vec![], vec![], Some(&cutoff), &ctx).unwrap()
        else {
            panic!("expected a table scan");
        };
        topn.is_some()
    };
    assert!(!attached(fallible_filter(5)));
    assert!(attached(col_ref(schema.field(SEQ)).lt(lit(15_000_i64))));

    let (_, profile) = execute_physical_plan(&fallible_plan("scan filter", -1), &ctx).unwrap();
    assert_eq!(topn_node(&profile).metrics.topn.pruned_splits, 0);
}

/// Ranking far more than 256 splits checks for cancellation at least every 256 splits in
/// every phase: ranking, sorting, merging, building read-ahead checks and moving splits.
/// A schedule cancelled at any of those checks keeps every split.
#[test]
fn topn_scan_schedule_checks_cancellation_every_256_splits() {
    use goose_vector::IoMorsel;
    use goose_vector::ScanMorsels;

    let schema = Schema::new(vec![Field::new("seq", DataType::Int64, false)]).with_global_ids();
    let rows: i64 = 1_200;
    let values: Vec<_> = (0..rows)
        .map(|i| ScalarValue::Int64((i * 7_919) % rows))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
    )
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("many.parquet");
    goose_io::write_parquet_file(&path, &schema, &[batch], 2).unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(goose_io::ParquetTableSource::open("many", vec![path]).unwrap());
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        [("many".to_string(), Arc::clone(&source))]
            .into_iter()
            .collect();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_morsel_size(2)
        .with_batch_size(256);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let order = [SortExpr::new(col_ref(schema.field(0)), false, false)];
    let cutoff = TopNCutoff::new(&order, 10, None).unwrap();
    let spec = TableScanSpec::new("many", schema.clone());
    let PipelineSource::Table {
        topn: Some(topn),
        morsels: ScanMorsels::Fixed(planned),
        ..
    } = build_scan_source(&spec, &mut vec![], vec![], Some(&cutoff), &ctx).unwrap()
    else {
        panic!("expected a ranked table scan");
    };
    let splits = planned.len();
    assert!(splits > 2 * 256, "{splits} splits");
    let lows = |morsels: &[IoMorsel]| {
        let mut lows: Vec<String> = morsels
            .iter()
            .map(|m| format!("{:?}", source.split_sort_bounds(m, 0, &mut |_| true)))
            .collect();
        lows.sort_unstable();
        lows
    };
    let expected = lows(&planned);

    let calls = std::cell::Cell::new(0usize);
    let mut ranked = planned.clone();
    let checks = topn
        .schedule(source.as_ref(), &mut ranked, None, &|| {
            calls.set(calls.get() + 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(checks.len(), splits);
    assert_eq!(lows(&ranked), expected);
    let total = calls.get();
    // Ranking, ordering, two merge passes and the checks each touch every split.
    assert!(
        total >= 5 * splits / 256,
        "{total} checks for {splits} splits"
    );
    for stop in 1..=total {
        calls.set(0);
        let mut cancelled = planned.clone();
        let error = topn
            .schedule(source.as_ref(), &mut cancelled, None, &|| {
                calls.set(calls.get() + 1);
                if calls.get() == stop {
                    exn::bail!(goose_exec::error::ExecError::cancelled("stop"));
                }
                Ok(())
            })
            .err()
            .unwrap();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert_eq!(calls.get(), stop);
        assert_eq!(lows(&cancelled), expected, "cancelled at check {stop}");
    }
}
