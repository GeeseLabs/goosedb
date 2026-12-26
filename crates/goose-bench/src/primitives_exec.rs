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

//! Single-driver physical work baselines. Each sweep reuses one plan and catalog.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionProfileNode;
use goose_exec::FastPath;
use goose_exec::PhysicalPlan;
use goose_exec::ProfileOperatorKind as Kind;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_io::DiskSpillRuntime;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_test_utils::fixtures::TestDir;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde::Deserialize;
use serde::Serialize;

#[cfg(feature = "bench-internals")]
use crate::adaptive::ComponentBench;
use crate::adaptive::MIB;
#[cfg(feature = "bench-internals")]
use crate::adaptive::POOLS;
use crate::adaptive::PoolRegime;
use crate::adaptive::PoolRegime::Ample;
use crate::adaptive::PoolRegime::Medium;
use crate::adaptive::PoolRegime::Tight;
use crate::adaptive::PoolRegime::Unbounded;
#[cfg(feature = "bench-internals")]
use crate::adaptive::Utf8AggPageBench;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecPrimitiveSnapshot {
    pub primitive_id: String,
    pub regime: String,
    pub input_rows: usize,
    pub output_rows: usize,
    pub batches_emitted: usize,
    pub pool_peak_bytes: usize,
    pub spilled_bytes: usize,
    pub spill_events_or_runs: usize,
    /// Decoded build bytes, heap replacements, sort input batches, fixpoint steps or arena pages.
    pub operator_specific_work: usize,
    /// Join matches or Grace files, pruned candidates, sort runs or output batches,
    /// recursive working rows, or aggregation tables owning pages.
    pub branch_hits: usize,
}

const BATCH: usize = 256;
// An odd stride permutes the power-of-two key domains without an RNG.
const STRIDE: usize = 7919;

fn session() -> SessionContext {
    SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(1)
            .with_morsel_size(BATCH)
            .with_batch_size(BATCH)
            .with_disabled_fast_paths([FastPath::JoinElidedExactFilter].into_iter().collect()),
    )
}

fn find<'a>(node: &'a ExecutionProfileNode, kind: &Kind) -> Option<&'a ExecutionProfileNode> {
    if node.kind == *kind {
        Some(node)
    } else {
        node.children.iter().find_map(|child| find(child, kind))
    }
}

fn sweep(
    ctx: &SessionContext,
    plan: &PhysicalPlan,
    kind: Kind,
    id: &str,
    pools: &[PoolRegime],
    counters: impl Fn(&ExecutionProfileNode) -> (usize, usize),
) -> Vec<ExecPrimitiveSnapshot> {
    let mut reference = None;
    let mut records = Vec::with_capacity(pools.len());
    for &regime in pools {
        let pool = regime.pool();
        let spill_dir = TestDir::new("primitives-exec-spill");
        let exec = ExecutionContext::local(ctx.config(), ctx.catalog())
            .with_memory_pool(pool.clone())
            .with_spill_runtime(Arc::new(DiskSpillRuntime::new(
                spill_dir.path().to_path_buf(),
            )));
        // Pull sorted rows directly to keep the result collector out of the heap budget.
        let ordered = matches!(kind, Kind::Sort | Kind::TopN);
        let (batches, profile) = if ordered {
            let mut stream = execute_physical_plan_stream(plan, &exec).unwrap();
            let batches = stream.by_ref().collect::<Result<Vec<_>, _>>().unwrap();
            (batches, stream.profile().unwrap().clone())
        } else {
            execute_physical_plan(plan, &exec).unwrap()
        };
        let node = find(profile.root.as_ref().unwrap(), &kind)
            .unwrap_or_else(|| panic!("{}", profile.format_tree()));
        let (work, hits) = counters(node);
        if matches!(regime, Ample(_) | Unbounded) {
            assert_eq!(profile.spilled_bytes, 0, "{id}");
        }
        assert!(hits > 0, "{id} {regime:?}");
        // Canonicalize only unordered results. Keep duplicates and hash every column.
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| batch.active_indices().map(|i| batch.get_row(i)))
            .collect();
        if ordered {
            assert!(
                rows.iter()
                    .enumerate()
                    .all(|(i, row)| row[0] == ScalarValue::Int64(i as i64))
            );
        } else {
            rows.sort_unstable();
        }
        let mut checksum = DefaultHasher::new();
        rows.hash(&mut checksum);
        let result = (rows.len(), checksum.finish());
        assert_eq!(*reference.get_or_insert(result), result, "{id}");
        assert_eq!(node.metrics.rows_out as usize, rows.len());
        drop(batches);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        records.push(ExecPrimitiveSnapshot {
            primitive_id: id.into(),
            regime: format!("{regime:?}"),
            input_rows: node
                .children
                .iter()
                .map(|child| child.metrics.rows_out as usize)
                .sum(),
            output_rows: rows.len(),
            batches_emitted: node.metrics.batches_out as usize,
            pool_peak_bytes: pool.peak_bytes(),
            spilled_bytes: profile.spilled_bytes as usize,
            spill_events_or_runs: profile.spill_files as usize,
            operator_specific_work: work,
            branch_hits: hits,
        });
    }
    records
}

// Feed independent slabs so the charged build footprint includes the full payload.
fn scan(ctx: &mut SessionContext, name: &str, keys: &[usize], width: usize) -> Box<PhysicalPlan> {
    let mut fields = vec![Field::new(name, DataType::Int64, false)];
    if width > 0 {
        fields.push(Field::new("payload", DataType::Utf8, false));
    }
    let schema = Arc::new(Schema::new(fields));
    let batches = keys
        .chunks(BATCH)
        .map(|chunk| {
            let ints: Vec<_> = chunk
                .iter()
                .map(|&k| ScalarValue::Int64(k as i64))
                .collect();
            let mut columns = vec![Vector::from_scalars(&DataType::Int64, &ints).unwrap()];
            if width > 0 {
                let strings: Vec<_> = chunk
                    .iter()
                    .map(|k| ScalarValue::Utf8(format!("{k:0width$}")))
                    .collect();
                columns.push(Vector::from_scalars(&DataType::Utf8, &strings).unwrap());
            }
            RowVector::new(schema.clone(), columns).unwrap()
        })
        .collect();
    ctx.register_memory(name, (*schema).clone(), batches);
    Box::new(PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, (*schema).clone()),
    })
}

fn join(left: Box<PhysicalPlan>, right: Box<PhysicalPlan>, join_type: JoinType) -> PhysicalPlan {
    let mut schema = left.schema();
    if join_type == JoinType::Inner {
        schema.fields.extend(right.schema().fields);
    }
    PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left,
        right,
        join_type,
        on: vec![(col("p"), col("k"))],
        filter: None,
        schema,
        null_equals_null: vec![],
        output_projection: None,
    }
}

pub struct HashJoinRegimeBench;

impl HashJoinRegimeBench {
    pub fn snapshots(quick: bool) -> Vec<ExecPrimitiveSnapshot> {
        let _host = GlobalContext::isolated().parallelism(1).build().enter();
        // The full wide build carries 128 MiB of payload alone.
        let n = if quick { 4096 } else { 1 << 19 };
        let keys: Vec<_> = (0..n).collect();
        let mut out = Vec::new();
        // Stratified quantiles of the discrete Zipf(1) CDF.
        let mut sum = 0.0;
        let cdf: Vec<_> = (1..=n)
            .map(|k| {
                sum += 1.0 / k as f64;
                sum
            })
            .collect();
        for skew in ["uniform", "zipf"] {
            let probe: Vec<_> = (0..n / 4)
                .map(|i| {
                    let rank = i * STRIDE % n;
                    if skew == "uniform" {
                        rank
                    } else {
                        cdf.partition_point(|&p| p < sum * (rank as f64 + 0.5) / n as f64)
                    }
                })
                .collect();
            for join_type in [JoinType::Inner, JoinType::LeftSemi] {
                for width in [16, 256] {
                    let mut ctx = session();
                    let left = scan(&mut ctx, "p", &probe, 0);
                    let right = scan(&mut ctx, "k", &keys, width);
                    let plan = join(left, right, join_type);
                    let id = format!("join/{join_type:?}/{skew}/{width}");
                    // Allow half the payload and 24 bytes of key and view per build row.
                    let pools = [Tight(n * (width / 2 + 24)), Ample(n * 1024)];
                    out.extend(sweep(&ctx, &plan, Kind::HashJoin, &id, &pools, |node| {
                        assert!(node.operator.starts_with("HashJoinExec"));
                        assert!(!node.rf_meta.elided_exact_rf);
                        let build = node.children[1].metrics.rows_out as usize;
                        assert_eq!(build, n);
                        assert_eq!(node.metrics.rows_out as usize, probe.len());
                        assert_eq!(
                            node.operator.contains("grace-spill"),
                            node.metrics.spill_files > 0
                        );
                        let hits = if node.metrics.spill_files > 0 {
                            node.metrics.spill_files
                        } else {
                            node.metrics.rows_out
                        };
                        (build * (width + 8), hits as usize)
                    }));
                }
            }
        }
        let mut ctx = session();
        let distinct = |input| {
            Box::new(PhysicalPlan::Distinct {
                input,
                partial: false,
            })
        };
        let left = distinct(scan(&mut ctx, "p", &keys, 0));
        let right = distinct(scan(&mut ctx, "k", &keys, 0));
        // Pure deduplication on both sides enables the co-partitioned radix join.
        let plan = join(left, right, JoinType::LeftSemi);
        out.extend(sweep(
            &ctx,
            &plan,
            Kind::HashJoin,
            "join/co-partitioned",
            &[Unbounded],
            |node| {
                assert!(
                    node.operator.contains("co-partitioned"),
                    "{}",
                    node.operator
                );
                (
                    node.children[1].metrics.rows_out as usize * 8,
                    node.metrics.rows_out as usize,
                )
            },
        ));
        out
    }
}

pub struct SortTopNRegimeBench;

impl SortTopNRegimeBench {
    pub fn snapshots() -> Vec<ExecPrimitiveSnapshot> {
        let _host = GlobalContext::isolated().parallelism(1).build().enter();
        let mut ctx = session();
        let n = 8192;
        let keys: Vec<_> = (0..n).map(|i| i * STRIDE % n).collect();
        let input = scan(&mut ctx, "k", &keys, 16);
        let key = SortExpr::new(col("k"), true, false);
        let top = PhysicalPlan::TopN {
            input: input.clone(),
            exprs: vec![key.clone()],
            fetch: 32,
        };
        let sort = PhysicalPlan::Sort {
            input,
            exprs: vec![key, SortExpr::new(col("payload"), true, false)],
        };
        let pools = [Tight(MIB / 4), Medium(MIB / 2), Ample(8 * MIB)];
        let mut out = sweep(
            &ctx,
            &top,
            Kind::TopN,
            "topn",
            &[Tight(64 << 10), Ample(MIB / 4)],
            |node| {
                let top = node.metrics.topn;
                assert_eq!(node.metrics.rows_in as usize, n);
                assert!(top.payload_copies < node.metrics.rows_in);
                assert!(top.comparisons > 0 && top.replacements > 0);
                (top.replacements as usize, n - top.payload_copies as usize)
            },
        );
        out.extend(sweep(&ctx, &sort, Kind::Sort, "sort", &pools, |node| {
            (
                node.metrics.batches_in as usize,
                if node.metrics.spilled_bytes > 0 {
                    node.metrics.spill_files as usize
                } else {
                    node.metrics.batches_out as usize
                },
            )
        }));
        out
    }
}

pub struct RecursiveCteFixpointBench;

impl RecursiveCteFixpointBench {
    pub fn snapshots() -> Vec<ExecPrimitiveSnapshot> {
        let _host = GlobalContext::isolated().parallelism(1).build().enter();
        let ctx = session();
        let mut out = Vec::new();
        for (graph, edges) in [
            ("chain", "(0,1),(1,2),(2,3),(3,4)"),
            ("dag", "(0,1),(0,2),(1,3),(2,3),(3,4),(3,5),(4,6),(5,6)"),
        ] {
            for (union, bound) in [("UNION", ""), ("UNION ALL", "WHERE r.d < 4")] {
                let sql = format!(
                    "WITH RECURSIVE reach(v,d) AS (
                    SELECT 0,0 {union}
                    SELECT e.dst,r.d+1 FROM reach r JOIN (VALUES {edges}) e(src,dst)
                    ON r.v=e.src {bound}) SELECT v,d FROM reach"
                );
                let logical = ctx.query_logical_plan(&sql).unwrap();
                let plan = ctx.physical_query_plan(&logical).unwrap();
                out.extend(sweep(
                    &ctx,
                    &plan,
                    Kind::Union,
                    &format!("cte/{graph}/{union}"),
                    &[Tight(12 << 10), Ample(MIB)],
                    |node| {
                        // The profile exposes the fixpoint count only in the operator label.
                        let iterations = node
                            .operator
                            .strip_prefix("RecursiveUnionExec (iterations=")
                            .unwrap()
                            .strip_suffix(')')
                            .unwrap()
                            .parse()
                            .unwrap();
                        let delta = node.children[1].sum_metric(|n| match n.kind {
                            Kind::CteScan { .. } => n.metrics.rows_out,
                            _ => 0,
                        });
                        (iterations, delta as usize)
                    },
                ));
            }
        }
        out
    }
}

#[cfg(feature = "bench-internals")]
pub fn utf8_snapshots() -> Vec<ExecPrimitiveSnapshot> {
    let _host = GlobalContext::isolated().parallelism(1).build().enter();
    let mut out = Vec::new();
    for high in [false, true] {
        let bench = Utf8AggPageBench::new(high, true, 512);
        for regime in POOLS {
            let pool = regime.pool();
            let output = bench.run(&pool);
            let batches_emitted = output.0.len();
            let hits = output.1.iter().filter(|&&pages| pages > 0).count();
            assert!(hits > 0);
            let work = bench.measure_work(output, &pool);
            assert_eq!(pool.reserved_bytes(), 0);
            assert!(pool.peak_bytes() <= pool.limit_bytes());
            out.push(ExecPrimitiveSnapshot {
                primitive_id: if high { "utf8/high" } else { "utf8/low" }.into(),
                regime: format!("{regime:?}"),
                input_rows: bench.rows(),
                output_rows: work.output_groups,
                batches_emitted,
                pool_peak_bytes: work.pool_peak_bytes,
                spilled_bytes: 0,
                spill_events_or_runs: 0,
                operator_specific_work: work.owned_arena_pages,
                branch_hits: hits,
            });
        }
    }
    out
}
