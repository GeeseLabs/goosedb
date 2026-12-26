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

//! Single-driver physical work sweeps. The last pool in each sweep is the timing reference.

use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use goose_exec::execute_physical_plan;
use goose_exec::expr_compile::CompiledProgram;
use goose_exec::expr_compile::ExprCompiler;
use goose_io::AdaptiveEncoderConfig;
use goose_io::DriverSinkWriter;
use goose_io::EarlyPredicate;
use goose_io::IoError;
use goose_io::ParquetTableSource;
use goose_io::SinkConfig;
use goose_io::SinkDriverWriter;
use goose_io::test_utils::parquet_reader::CachedParquetFileTestExt;
use goose_io::test_utils::parquet_reader::bloom;
use goose_io::write_adaptive_parquet_file;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::TestDir;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SinkMemoryReservations;
use goose_vector::StringViewBuilder;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::bitmap::SelectedIter;
use goose_vector::eval_memory::EvalMemoryScope;
use serde::Deserialize;
use serde::Serialize;

use crate::adaptive::POOLS;
use crate::adaptive::PoolRegime;

const MIB: usize = 1 << 20;
const CHUNK: usize = 64 << 10;
const SCAN_POOLS: [PoolRegime; 3] = [POOLS[0], POOLS[5], PoolRegime::Unbounded];

/// Counts at the measured boundary. Unused counters are zero. Memory inputs are
/// growth requests, and reservation_ops counts successful pool charges after
/// slack reuse. Writer hits count rows sampled under the checked codec decision.
/// Scan units are row groups, plus indexed pages inside surviving groups.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrimitiveWorkSnapshot {
    pub primitive_id: String,
    pub regime: String,
    pub input_rows: usize,
    pub output_rows: usize,
    pub batches_emitted: usize,
    pub pool_peak_bytes: usize,
    pub owned_arena_pages: usize,
    pub reservation_ops: usize,
    pub dict_materializations: usize,
    pub pruned_units: usize,
    pub decoded_units: usize,
    pub spilled_bytes: usize,
    pub branch_hits: usize,
}

pub struct PrimitiveMeasurement {
    pub work: PrimitiveWorkSnapshot,
    pub median_ms: f64,
    pub rows_per_sec: f64,
    pub relative_throughput: f64,
}

fn sweep(
    results: &mut Vec<PrimitiveMeasurement>,
    samples: usize,
    regimes: &[PoolRegime],
    id: &str,
    shape: &str,
    mut run: impl FnMut(&Arc<MemoryPool>) -> (PrimitiveWorkSnapshot, Duration),
) {
    let start = results.len();
    for &regime in regimes {
        let (name, limit) = match regime {
            PoolRegime::Tight(n) => ("tight", n),
            PoolRegime::Medium(n) => ("medium", n),
            PoolRegime::Ample(n) => ("ample", n),
            PoolRegime::Unbounded => ("unbounded", usize::MAX),
        };
        let mut times = Vec::with_capacity(samples);
        let mut baseline = None;
        for _ in 0..samples {
            let pool = MemoryPool::new(limit);
            let (work, elapsed) = run(&pool);
            assert_eq!(pool.reserved_bytes(), 0);
            assert!(work.pool_peak_bytes <= limit);
            assert!(work.branch_hits > 0, "{id}/{shape} {regime:?}");
            if let Some(first) = &baseline {
                assert_eq!(first, &work);
            } else {
                baseline = Some(work);
            }
            times.push(elapsed.as_secs_f64());
        }
        let mut work = baseline.unwrap();
        work.primitive_id = id.into();
        work.regime = if limit == usize::MAX {
            name.to_owned()
        } else {
            format!("{name}_{}m", limit / MIB)
        };
        work.regime.push_str(shape);
        times.sort_unstable_by(f64::total_cmp);
        let seconds = (times[(samples - 1) / 2] + times[samples / 2]) / 2.0;
        results.push(PrimitiveMeasurement {
            median_ms: seconds * 1000.0,
            rows_per_sec: work.input_rows as f64 / seconds,
            relative_throughput: 0.0,
            work,
        });
    }
    let reference = results.last().unwrap().rows_per_sec;
    for result in &mut results[start..] {
        result.relative_throughput = result.rows_per_sec / reference;
    }
}

struct MemoryPoolRegimeBench;

impl MemoryPoolRegimeBench {
    fn run(pool: &Arc<MemoryPool>) -> (PrimitiveWorkSnapshot, Duration) {
        let reserve = || MemoryReservation::new(Some(pool.clone()), "growth");
        let mut work = PrimitiveWorkSnapshot::default();
        let start = Instant::now();
        {
            let mut consumers = [(); 4].map(|_| reserve());
            // Round-robin geometric growth followed by a steady stream of small requests.
            for bytes in (0..5).map(|step| CHUNK << step).chain([CHUNK; 128]) {
                for consumer in &mut consumers {
                    let before = pool.reserved_bytes();
                    consumer.try_grow(bytes).unwrap();
                    work.input_rows += 1;
                    work.reservation_ops += usize::from(pool.reserved_bytes() > before);
                }
            }
            assert!(work.reservation_ops < work.input_rows);
            assert!(consumers.iter().all(|r| r.bytes() == consumers[0].bytes()));
        }
        // Leave exactly four chunks free on tight pools. The fourth small grow
        // requests slack, then retries at the exact shortfall under pressure.
        let mut pressure = reserve();
        let target = pool.limit_bytes().min(256 * MIB);
        pressure.try_grow(target - 4 * CHUNK).unwrap();
        let mut probe = reserve();
        for _ in 0..4 {
            probe.try_grow(CHUNK).unwrap();
        }
        work.input_rows += 5;
        work.reservation_ops += 5;
        work.output_rows = work.input_rows;
        let elapsed = start.elapsed();
        let held = pool.reserved_bytes();
        assert_eq!(probe.bytes(), 4 * CHUNK);
        if target == pool.limit_bytes() {
            assert_eq!(
                probe.try_grow(1).unwrap_err().code,
                ErrorCode::MemoryLimitExceeded
            );
            assert_eq!(pool.reserved_bytes(), held);
            assert_eq!(probe.bytes(), 4 * CHUNK);
            work.branch_hits = usize::from(held == target);
        } else {
            work.branch_hits = usize::from(held == target + CHUNK);
        }
        work.pool_peak_bytes = pool.peak_bytes();
        (work, elapsed)
    }
}

fn ints(rows: usize, f: impl FnMut(usize) -> i64) -> Vector {
    Vector::Flat(FlatVector::Int64 {
        values: AlignedBuffer::from_fn(rows, f),
        nulls: None,
    })
}

const ROWS: usize = 65_536;
const BATCH: usize = 4096;

struct VectorDictEvalBench {
    batches: Vec<RowVector>,
    filter: CompiledProgram,
    project: CompiledProgram,
    dictionary: bool,
}

impl VectorDictEvalBench {
    fn new(ndv: usize, stride: usize, dictionary: bool) -> Self {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, false),
            Field::new("bucket", DataType::Int64, false),
            Field::new("offset_value", DataType::Int64, false),
        ]));
        let filter =
            ExprCompiler::compile_filter(&col("bucket").eq(lit(0_i64)), &schema, None).unwrap();
        let project = ExprCompiler::compile(
            &[
                scalar_fn(ScalarFunc::Upper, vec![col("s")]),
                col("bucket") + col("offset_value"),
            ],
            &schema,
            None,
        )
        .unwrap();
        let batches = (0..ROWS)
            .step_by(BATCH)
            .map(|start| {
                let code = |i: usize| {
                    if ndv == 32 {
                        (start + i) / 32 % ndv
                    } else {
                        (start + i) % ndv
                    }
                };
                let entries = if dictionary { ndv.min(BATCH) } else { BATCH };
                let mut strings = StringViewBuilder::with_capacity_and_bytes(entries, 0);
                for i in 0..entries {
                    let key = if dictionary {
                        (start + i) % ndv
                    } else {
                        code(i)
                    };
                    strings.append_str(&format!("v{key}"));
                }
                let mut s = Vector::Flat(strings.finish());
                if dictionary {
                    s = Vector::from_dictionary(
                        AlignedBuffer::from_fn(BATCH, |i| (code(i) % entries) as u32),
                        s,
                        None,
                    )
                    .unwrap();
                }
                RowVector::new(
                    schema.clone(),
                    vec![
                        s,
                        ints(BATCH, |i| ((start + i) % stride) as i64),
                        Vector::new_constant(ScalarValue::Int64(start as i64 + 1), BATCH),
                    ],
                )
                .unwrap()
            })
            .collect();
        Self {
            batches,
            filter,
            project,
            dictionary,
        }
    }

    fn run(&self, pool: &Arc<MemoryPool>) -> (PrimitiveWorkSnapshot, Duration, u64) {
        let mut work = PrimitiveWorkSnapshot::default();
        let mut hash = DefaultHasher::new();
        let mut elapsed = Duration::ZERO;
        #[cfg(debug_assertions)]
        let before = goose_vector::vector::dictionary_flatten_count();
        for batch in &self.batches {
            let _scope = EvalMemoryScope::enter(pool.clone());
            let start = Instant::now();
            let mask = self.filter.eval_filter(batch).unwrap();
            let out = self.project.eval_with_active(batch, Some(&mask)).unwrap();
            elapsed += start.elapsed();
            work.input_rows += batch.num_rows;
            work.output_rows += mask.active_count();
            work.batches_emitted += 1;
            if self.dictionary {
                work.branch_hits +=
                    usize::from(matches!(&out[0], Vector::Dictionary(d) if d.values.len() <= 32));
            } else {
                work.branch_hits += usize::from(matches!(
                    mask.iter_selected(),
                    SelectedIter::Indices(_) | SelectedIter::Bits(_)
                ));
            }
            for row in mask.iter_selected() {
                out[0].get_scalar(row).hash(&mut hash);
                out[1].get_scalar(row).hash(&mut hash);
            }
        }
        #[cfg(debug_assertions)]
        {
            work.dict_materializations = goose_vector::vector::dictionary_flatten_count() - before;
        }
        work.pool_peak_bytes = pool.peak_bytes();
        (work, elapsed, hash.finish())
    }
}

// A PLAIN i64 key spans multiple 128 KiB data pages in each group.
const GROUP: usize = 20_480;

struct ParquetAdaptiveScanBench {
    data: RowVector,
    source: Arc<ParquetTableSource>,
    _dir: TestDir,
}

impl ParquetAdaptiveScanBench {
    fn new() -> Self {
        let dir = TestDir::new("primitives");
        let path = dir.join("indexed.parquet");
        let schema = Arc::new(Schema::new(
            ["k", "tag", "lookup", "payload"]
                .map(|name| Field::new(name, DataType::Int64, false))
                .into(),
        ));
        let n = 2 * GROUP;
        // Each group covers the same key range with opposite parity, so zone
        // maps cannot reject the other group for a point lookup.
        let mut rng = SplitMixRng::new(42);
        let data = RowVector::new(
            schema.clone(),
            vec![
                ints(n, |i| i as i64),
                ints(n, |i| (i % 32) as i64),
                ints(n, |i| (2 * (37 * i % GROUP) + i / GROUP) as i64),
                ints(n, |_| rng.next_u64() as i64),
            ],
        )
        .unwrap();
        // Emergency writers omit indexes. Reuse one indexed layout across
        // all scan limits so the reader and writer sweeps are independent.
        let config = AdaptiveEncoderConfig {
            row_group_rows_override: Some(GROUP),
            column_encodings: [("k".into(), "plain".into())].into(),
            ..Default::default()
        };
        write_adaptive_parquet_file(&path, &schema, std::slice::from_ref(&data), config).unwrap();
        let source = Arc::new(ParquetTableSource::open("t", vec![path]).unwrap());
        assert_eq!(source.files()[0].metadata.num_row_groups(), 2);
        Self {
            data,
            source,
            _dir: dir,
        }
    }

    fn write(&self, pool: &Arc<MemoryPool>) -> (PrimitiveWorkSnapshot, Duration) {
        let dir = TestDir::new("sample");
        let data = self.data.slice(0, BATCH);
        let path = dir.join("sample.parquet");
        let stage = goose_io::staging_dir_for(&path, "bench");
        let mut writer =
            DriverSinkWriter::new(SinkConfig::new(path), (*data.schema).clone(), &stage, 0, 0)
                .unwrap();
        // Model a small per-writer share under contention. With four columns
        // the 64 KiB budget falls below the encoder's per-column threshold.
        let tight = pool.limit_bytes() == 128 * MIB;
        let owner = pool.clone();
        writer.set_memory_reservations(SinkMemoryReservations {
            target_work_bytes: if tight { CHUNK } else { 32 * MIB },
            create: Arc::new(move || {
                let mut charge = MemoryReservation::new(Some(owner.clone()), "writer");
                Box::new(move |size| {
                    charge
                        .try_resize(size)
                        .map_err(|e| IoError::new(e.code, e.message.clone()).into())
                })
            }),
        });
        let start = Instant::now();
        writer.write_batch(&data).unwrap();
        let outcome = writer.finish().unwrap();
        let elapsed = start.elapsed();
        goose_io::cleanup_staging_dir(&stage);
        let report = outcome.staged_files[0]
            .encode_report
            .as_ref()
            .expect("parquet sink emits an adaptive encode report");
        assert_eq!(report.rows_written as usize, BATCH);
        let payload = &report.columns[3];
        if tight {
            assert!(report.sample_rows_analyzed < 256);
            assert!(payload.reason.contains("dict=off(memory limit)"));
            assert_eq!(payload.compression, "ZSTD(3)");
        } else {
            assert_eq!(report.sample_rows_analyzed, 2048);
            assert!(report.columns[1].dictionary_enabled);
            assert_eq!(payload.compression, "UNCOMPRESSED");
        }
        (
            PrimitiveWorkSnapshot {
                input_rows: BATCH,
                output_rows: report.rows_written as usize,
                pool_peak_bytes: pool.peak_bytes(),
                branch_hits: report.sample_rows_analyzed,
                ..Default::default()
            },
            elapsed,
        )
    }

    fn scan(&self, pool: &Arc<MemoryPool>, case: &str) -> (PrimitiveWorkSnapshot, Duration) {
        let config = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_morsel_size(GROUP)
            .with_memory_limit_bytes(pool.is_bounded().then_some(pool.limit_bytes()));
        let mut ctx = SessionContext::with_config(config);
        ctx.register_table("t", self.source.clone());
        let (sql, expected) = match case {
            "/point" => ("select k from t where lookup = 20000", 1),
            "/range" => ("select k from t where k < 32", 32),
            "/projection" => ("select tag from t where k >= 20480", GROUP),
            _ => unreachable!(),
        };
        let logical = ctx.query_logical_plan(sql).unwrap();
        let plan = ctx.physical_query_plan(&logical).unwrap();
        let exec =
            ExecutionContext::local(ctx.config(), ctx.catalog()).with_memory_pool(pool.clone());
        let start = Instant::now();
        let (batches, profile) = execute_physical_plan(&plan, &exec).unwrap();
        let elapsed = start.elapsed();
        assert_eq!(pool.peak_bytes(), profile.peak_memory_bytes as usize);
        let mut actual = Vec::new();
        for batch in &batches {
            for i in batch.active_indices() {
                let ScalarValue::Int64(v) = batch.column(0).get_scalar(i) else {
                    unreachable!()
                };
                actual.push(v);
            }
        }
        assert_eq!(actual.len(), expected);
        let file = &self.source.files()[0];
        let pruned = profile.aggregate_pruned_row_groups() as usize;
        assert_eq!(pruned, 1);
        let mut work = PrimitiveWorkSnapshot {
            input_rows: self.data.num_rows,
            output_rows: actual.len(),
            batches_emitted: batches.len(),
            pool_peak_bytes: profile.peak_memory_bytes as usize,
            spilled_bytes: profile.aggregate_spilled_bytes() as usize,
            pruned_units: pruned,
            decoded_units: file.metadata.num_row_groups() - pruned,
            ..Default::default()
        };
        // A group fits in one morsel. Check that the profile agrees with the footer.
        let decoded = profile
            .root
            .as_ref()
            .unwrap()
            .sum_metric(|node| node.metrics.morsels_processed);
        assert_eq!(decoded as usize, work.decoded_units);
        match case {
            "/point" => {
                assert_eq!(
                    self.data.column(2).get_scalar(actual[0] as usize),
                    ScalarValue::Int64(20000)
                );
                let state = bloom::BloomProbeState::for_columns(4);
                let tests = [(
                    2,
                    vec![EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: ScalarValue::Int64(20000),
                    }],
                )];
                assert!(
                    bloom::excludes(file, 1, &tests, None, Default::default(), &state).unwrap()
                );
                work.branch_hits = state.pruned(2);
            }
            "/range" => {
                assert!(!file.index_cache_ref().is_empty());
                assert!(actual.into_iter().eq(0..32));
                // Profiles count groups only. Inspect the same predicate's
                // ColumnIndex mask and OffsetIndex intervals for page counts.
                let tests = [(
                    0,
                    vec![EarlyPredicate::Cmp {
                        op: BinaryOp::Lt,
                        lit: ScalarValue::Int64(32),
                    }],
                )];
                let plan = file
                    .plan_pages(0, &[0], &tests, None, Default::default(), None)
                    .unwrap()
                    .unwrap();
                let pages = &plan.columns[&0];
                work.branch_hits = pages
                    .iter()
                    .filter(|p| !plan.intersects(p.rows.clone()))
                    .count();
                work.pruned_units += work.branch_hits;
                work.decoded_units = pages.len() - work.branch_hits;
                let (morsels, _) = self
                    .source
                    .plan_morsels(goose_vector::ScanPlanRequest::new(
                        Some(&[0]),
                        &[col("k").lt(lit(32_i64))],
                        GROUP,
                    ))
                    .unwrap();
                assert_eq!(
                    morsels.iter().map(|m| m.estimated_rows()).sum::<usize>(),
                    plan.rows.iter().map(|r| r.len()).sum::<usize>()
                );
            }
            _ => {
                assert!(actual.into_iter().eq((0..GROUP as i64).map(|i| i % 32)));
                let group = file.metadata.row_group(1);
                let bytes = profile.aggregate_bytes_scanned();
                assert!(bytes > 0);
                work.branch_hits = usize::from(bytes < group.column(3).compressed_size() as u64);
            }
        }
        (work, elapsed)
    }
}

/// Run one sample for a CI snapshot or several for median throughput.
/// Every repetition must match the first physical counters exactly.
pub fn measure(samples: usize) -> Vec<PrimitiveMeasurement> {
    assert!(samples > 0);
    let _host = GlobalContext::isolated().parallelism(1).build().enter();
    let mut results = Vec::new();
    sweep(
        &mut results,
        samples,
        &POOLS,
        "memory_pool",
        "",
        MemoryPoolRegimeBench::run,
    );
    for (ndv, stride, shape) in [
        (32, 2, "/dict32_50pct"),
        (32768, 100, "/flat32768_1pct"),
        (32768, 2, "/flat32768_50pct"),
    ] {
        let dictionary = ndv == 32;
        let control = MemoryPool::unbounded();
        let (_, _, reference) = VectorDictEvalBench::new(ndv, stride, !dictionary).run(&control);
        assert_eq!(control.reserved_bytes(), 0);
        let bench = VectorDictEvalBench::new(ndv, stride, dictionary);
        sweep(
            &mut results,
            samples,
            &POOLS,
            "vector_eval",
            shape,
            |pool| {
                let (work, time, checksum) = bench.run(pool);
                assert_eq!(checksum, reference);
                assert_eq!(work.batches_emitted, ROWS / BATCH);
                assert_eq!(work.output_rows, ROWS.div_ceil(stride));
                (work, time)
            },
        );
    }
    let bench = ParquetAdaptiveScanBench::new();
    sweep(
        &mut results,
        samples,
        &SCAN_POOLS,
        "parquet_writer",
        "",
        |pool| bench.write(pool),
    );
    for case in ["/point", "/range", "/projection"] {
        sweep(
            &mut results,
            samples,
            &SCAN_POOLS,
            "parquet_scan",
            case,
            |pool| bench.scan(pool, case),
        );
    }
    results
}
