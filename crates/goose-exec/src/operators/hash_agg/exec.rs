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
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;

use fastant::Instant;
use goose_function::hash_vector;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringView;
use goose_vector::Vector;

use super::adaptive::AdaptiveState;
use super::adaptive::DriverAggState;
use super::adaptive::TARGET_LOCAL_L2_BYTES;
use super::adaptive::scatter_partition_rows;
use super::filtered;
use super::packed;
use super::shared;
use super::slot::AggSlot;
use super::slot::AggSpec;
use super::slot::ColumnarAccs;
use super::slot::HashAggMode;
use super::table::KeyColReader;
use super::table::ResolvedKeyVec;
use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::partition_batch;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

fn key_entry_bytes(dt: &DataType) -> usize {
    match dt {
        DataType::Null => 0,
        DataType::Boolean | DataType::Int8 | DataType::UInt8 => 1,
        DataType::Int16 | DataType::UInt16 => 2,
        DataType::Int32 | DataType::UInt32 | DataType::Date32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::UInt64 | DataType::TimestampMicros | DataType::Float64 => 8,
        DataType::Decimal(..) => 16,
        DataType::Utf8 | DataType::Binary => 32,
        DataType::Variant => 48,
        _ => dt.nominal_byte_width(),
    }
}

fn agg_entry_bytes(spec: &AggSpec) -> usize {
    if spec.distinct {
        return 64;
    }
    match spec.func {
        AggFunc::Count => 8,
        AggFunc::Sum if spec.wide_decimal_sum => 40,
        AggFunc::Sum => match spec.output_type {
            DataType::Float32 | DataType::Float64 => 9,
            _ => 17,
        },
        AggFunc::Avg if matches!(spec.input_type, DataType::Decimal(..)) => 40,
        AggFunc::Avg if spec.has_int_avg_state() => 24,
        AggFunc::Avg => 16,
        AggFunc::StddevSamp => 24,
        AggFunc::StddevSampCentered if spec.has_int_centered_stddev_state() => 32,
        AggFunc::Min | AggFunc::Max => key_entry_bytes(&spec.output_type).max(8) + 1,
        AggFunc::ApproxCountDistinct => 1 << spec.hll_precision(),
        _ => 64,
    }
}

pub fn est_agg_entry_bytes(key_types: &[DataType], agg_specs: &[AggSpec]) -> usize {
    // 16 bytes base accounts for open-addressing slot (~6 B at 0.7 load) + stored 8 B hash.
    let keys: usize = key_types.iter().map(key_entry_bytes).sum();
    let accs: usize = agg_specs.iter().map(agg_entry_bytes).sum();
    16usize.saturating_add(keys).saturating_add(accs)
}

/// Estimated logical bytes per group in an `AggHashTable`,
/// derived from the concrete `GroupKeyStore` layout (stored key width, stored hash, packed key
/// word for multi-column fixed keys), accumulator columns, and open-addressing slots.
pub(in crate::operators) fn est_table_logical_entry_bytes(
    key_types: &[DataType],
    agg_specs: &[AggSpec],
) -> usize {
    let accs: usize = agg_specs.iter().map(agg_entry_bytes).sum();
    if key_types.len() == 1 && super::table::integral_group_key(&key_types[0]) {
        // `I64KeyStore`: 8 B i64 key + ~8 B slots (no stored `hashes` Vec).
        16usize.saturating_add(accs)
    } else if key_types.len() == 1 && matches!(key_types[0], DataType::Utf8) {
        // `Utf8KeyStore`: 16 B StringView + 8 B hash + ~16 B avg arena + ~8 B slots.
        48usize.saturating_add(accs)
    } else {
        // `RowKeyStore`: key columns + 8 B hash + ~8 B slots + 8 B packed word for fixed keys.
        let keys: usize = key_types.iter().map(key_entry_bytes).sum();
        let packed = if key_types.len() >= 2
            && key_types.iter().all(|dt| {
                matches!(
                    dt,
                    DataType::Boolean
                        | DataType::Int8
                        | DataType::UInt8
                        | DataType::Int16
                        | DataType::UInt16
                        | DataType::Int32
                        | DataType::UInt32
                        | DataType::Date32
                        | DataType::Float32
                        | DataType::Int64
                        | DataType::UInt64
                        | DataType::TimestampMicros
                        | DataType::Float64
                )
            }) {
            8usize
        } else {
            0usize
        };
        16usize
            .saturating_add(keys)
            .saturating_add(packed)
            .saturating_add(accs)
    }
}

pub fn compute_local_spill_threshold(entry_bytes: usize) -> usize {
    (TARGET_LOCAL_L2_BYTES / entry_bytes.max(16)).clamp(1_024, 16_384)
}

fn stage_col_cost_bytes(dt: &DataType) -> usize {
    match dt {
        // Account for 16 B StringView plus slab resolution / out-of-line comparison cost.
        DataType::Utf8 | DataType::Binary => 48,
        DataType::Variant => 64,
        _ => key_entry_bytes(dt),
    }
}

fn est_radix_stage_row_bytes(key_types: &[DataType], arg_types: &[Option<DataType>]) -> usize {
    let store_hashes = shared::radix_stage_needs_hashes(key_types);
    let keys: usize = key_types.iter().map(stage_col_cost_bytes).sum();
    let args: usize = arg_types.iter().flatten().map(stage_col_cost_bytes).sum();
    keys.saturating_add(args)
        .saturating_add(if store_hashes { 8 } else { 0 })
}

/// Default per-driver input rows observed in `Partitioned` before evaluating the
/// one-shot radix transition gate. Overridable via `GOOSE_HASH_AGG_RADIX_MIN_ROWS`
/// for threshold sweeps.
pub const DEFAULT_MIN_RADIX_DECISION_ROWS: usize = 16_384;

/// Default minimum observed uniqueness (`groups / rows_seen`) required to switch
/// from `Partitioned` into lock-free `Radix` staging. Overridable via
/// `GOOSE_HASH_AGG_RADIX_MIN_UNIQUE` for threshold sweeps.
pub(super) const DEFAULT_RADIX_MIN_UNIQUE_RATIO: f64 = 0.75;

/// Minimum rows and uniqueness for immediate Radix fast-exit on near-unique streams
/// (`rows_seen >= 1_024 && u >= 0.95`), avoiding unnecessary `Partitioned` / `SavedLocal`
/// build-and-split work on wide-key high-cardinality inputs (which overflow `Local`'s L2
/// budget in ~1K–4K rows) while keeping medium-NDV streams in the full observation window.
/// Overridable via `GOOSE_HASH_AGG_RADIX_FAST_UNIQUE`.
/// Initial partition fanout when a driver promotes from `Local` into `Partitioned`.
/// Small and medium aggregations stay at 8–16 partitions instead of allocating
/// `drivers * 64` per-driver tables up front; large aggregations expand smoothly to
/// `HashAggExec::num_partitions`.
const INITIAL_PARTITIONED_FANOUT: usize = 8;
const MID_PARTITIONED_FANOUT: usize = 16;
const PARTITIONED_EXPAND_TO_MID_GROUPS: usize = 16_384;
const PARTITIONED_EXPAND_TO_FULL_GROUPS: usize = 65_536;

pub(super) const DEFAULT_RADIX_FAST_ROWS: usize = 1_024;
pub(super) const DEFAULT_RADIX_FAST_UNIQUE_RATIO: f64 = 0.95;

const MAX_RADIX_DECISION_ROWS: usize = 1_048_576;

fn resolve_radix_decision_thresholds() -> (usize, f64, f64) {
    let ctx = goose_ir::GlobalContext::current();
    let min_rows = ctx
        .env_var("GOOSE_HASH_AGG_RADIX_MIN_ROWS")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MIN_RADIX_DECISION_ROWS)
        .min(MAX_RADIX_DECISION_ROWS);
    let min_unique = ctx
        .env_var("GOOSE_HASH_AGG_RADIX_MIN_UNIQUE")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .unwrap_or(DEFAULT_RADIX_MIN_UNIQUE_RATIO)
        .clamp(0.0, 1.0);
    let fast_unique = ctx
        .env_var("GOOSE_HASH_AGG_RADIX_FAST_UNIQUE")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .unwrap_or(DEFAULT_RADIX_FAST_UNIQUE_RATIO)
        .clamp(0.0, 1.01);
    (min_rows, min_unique, fast_unique)
}

/// Decides between lock-free radix staging (`true`) and per-driver partitioned pre-aggregation
/// (`false`) by comparing per-input-row extra memory traffic:
/// - `Radix` writes and re-reads each raw input row through staging buffers (`2 * stage_row_bytes`)
///   before probing a single L2-resident partition table.
/// - `Partitioned` inserts `u` partial groups per input row into per-driver tables (`u *
///   (entry_bytes + 64)` including cache-line probe misses) and merges the `(D - 1) / D` peer
///   copies in Phase 2 (`((D - 1) / D) * u * (2 * entry_bytes + 64)`).
#[cfg(feature = "test-utils")]
pub fn should_use_radix_scatter(
    groups: usize,
    rows_seen: usize,
    stage_row_bytes: usize,
    entry_bytes: usize,
    num_drivers: usize,
) -> bool {
    should_use_radix_scatter_with_threshold(
        groups,
        rows_seen,
        stage_row_bytes,
        entry_bytes,
        num_drivers,
        DEFAULT_RADIX_MIN_UNIQUE_RATIO,
    )
}

pub(super) fn should_use_radix_scatter_with_threshold(
    groups: usize,
    rows_seen: usize,
    stage_row_bytes: usize,
    entry_bytes: usize,
    num_drivers: usize,
    min_unique_ratio: f64,
) -> bool {
    if num_drivers <= 1 || rows_seen == 0 {
        return false;
    }
    let u = (groups as f64) / (rows_seen as f64);
    // Radix stages 100% of raw input rows (risking multi-GB RSS when an early window
    // later collapses into repeated groups). Only abandon in-place pre-aggregation
    // when observed uniqueness exceeds the configured threshold.
    if u < min_unique_ratio {
        return false;
    }
    let entry = entry_bytes.max(16) as f64;
    let peer_frac = (num_drivers - 1) as f64 / (num_drivers as f64);
    let partitioned_extra = u * ((entry + 64.0) + peer_frac * (2.0 * entry + 64.0));
    // Include 256-way scatter write (64 B) plus Phase-2 re-probe (48 B) cache-line
    // penalties per staged row to match the 64 B random-access unit on Partitioned.
    let radix_extra = (stage_row_bytes.max(8) as f64) * 2.0 + 112.0;
    partitioned_extra >= radix_extra
}

pub(in crate::operators) enum IngestValues {
    Final(Vec<Vector>),
    Raw {
        args: Vec<filtered::Argument>,
        /// Whether ARG_MIN / ARG_MAX may allocate their reserved ranking scratch.
        rank_args: bool,
    },
}

impl IngestValues {
    pub(in crate::operators) fn update_accs(
        &self,
        accs: &mut ColumnarAccs,
        gids: &[u32],
        rows: &[usize],
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Final(partials) => accs.merge_partials(gids, rows, partials),
            Self::Raw { args, rank_args } => {
                filtered::update_with(accs, gids.len(), Some(gids), rows, args, *rank_args);
                Ok(())
            }
        }
    }
}

/// Shared coordinator for adaptive morsel-driven local & partitioned HashAggregation.
#[derive(Clone)]
pub struct HashAggExec {
    pub(in crate::operators) memory_pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    use_radix: bool,
    keep_radix_for_spill: bool,
    radix_partitions: usize,
    radix_drivers: usize,
    radix_stage_row_bytes: usize,
    radix_min_decision_rows: usize,
    radix_min_unique_ratio: f64,
    radix_fast_unique_ratio: f64,
    radix_probe_budget: usize,
    radix_finalize_stats: Arc<shared::RadixFinalizeStats>,
    radix_arg_types: Vec<Option<DataType>>,
    local_spill_threshold: usize,
    pub est_entry_bytes: usize,
    pub group_exprs: Vec<Expr>,
    pub compiled_groups: OnceLock<Option<CompiledProgram>>,
    pub(crate) positional_groups: bool,
    pub agg_specs: Arc<Vec<AggSpec>>,
    pub prepared_args: Option<filtered::PreparedArguments>,
    pub mode: HashAggMode,
    pub output_schema: Arc<Schema>,
    pub num_partitions: usize,
    pub key_types: Vec<DataType>,
    pub metrics: Arc<OperatorMetrics>,
    pub(crate) fast_paths: FastPathSwitches,
    pub(crate) perfect_domain: Option<super::perfect::PerfectDomainSpec>,
    pub(crate) perfect_int_bounds: Option<Vec<Option<(i128, i128)>>>,
    pub(crate) allow_dynamic_perfect_dict: bool,
    pub(crate) used_perfect_hash: Arc<std::sync::atomic::AtomicBool>,
}

/// Prepared aggregation shared by the component and operator benchmarks.
pub struct Aggregation {
    pub(super) exec: HashAggExec,
    pub(super) pool: Option<Arc<crate::MemoryPool>>,
}

impl HashAggMode {
    /// Replay a single grouping component without adaptive promotion or parallel scheduling.
    #[doc(hidden)]
    pub fn utf8_aggregation(
        self,
        schema: &Arc<Schema>,
        pool: Arc<crate::MemoryPool>,
        drivers: usize,
        partitions: usize,
    ) -> exn::Result<Aggregation, ExecError> {
        if schema.fields.len() != 1 || schema.fields[0].data_type != DataType::Utf8 {
            exn::bail!(ExecError::type_mismatch(
                "expected one UTF-8 grouping column"
            ));
        }
        let mut exec = HashAggExec::new(
            vec![goose_ir::col(&schema.fields[0].name)],
            &[],
            schema,
            self,
            schema.clone(),
            partitions,
            OperatorMetrics::new_arc(),
        )?
        .with_memory_pool(Some(&pool));
        exec.enable_shared_partitions(schema, drivers, None, false);
        Ok(Aggregation {
            exec,
            pool: Some(pool),
        })
    }
}

impl Aggregation {
    /// Count copied pages including the live tail just before emission resets each arena.
    pub fn replay_utf8(
        &self,
        batches: &[RowVector],
    ) -> exn::Result<(Vec<RowVector>, Vec<u32>), ExecError> {
        let mut state = self.exec.new_driver_state();
        if self.exec.num_partitions > 1 {
            state.force_promote(self.exec.num_partitions);
        }
        let mut budget = MemoryReservation::new(self.pool.clone(), "benchmark");
        for batch in batches {
            self.exec.ingest_batch_impl(
                &mut state,
                batch,
                false,
                false,
                false,
                Some(&mut budget),
            )?;
            state.charge_to(&mut budget)?;
        }
        state.finish_ingest(&mut budget)?;
        let DriverAggState::Utf8(utf8) = &state else {
            exn::bail!(ExecError::type_mismatch("expected a UTF-8 table"));
        };
        let pages = super::index_budget::tables(utf8)
            .iter()
            .map(|table| {
                let arena = &table.keys.arena;
                arena.owned_pages() + u32::from(!arena.tail.is_empty())
            })
            .collect();
        let output = self.exec.finalize_parallel(vec![state], 1, 4096)?;
        Ok((output, pages))
    }
}

/// Admission denial leaves all accumulator values intact; callers may spill and replay this batch.
pub enum Ingest {
    Applied,
    Denied(exn::Exn<ExecError>),
}
impl Ingest {
    fn complete(self) -> exn::Result<(), ExecError> {
        match self {
            Self::Applied => Ok(()),
            Self::Denied(error) => Err(error),
        }
    }
}

impl HashAggExec {
    pub fn rewrite_inputs(&mut self, mut rewrite: impl FnMut(&mut Expr)) {
        self.group_exprs.iter_mut().for_each(&mut rewrite);
        for spec in Arc::make_mut(&mut self.agg_specs) {
            spec.arg_expr
                .iter_mut()
                .chain(&mut spec.extra_arg)
                .chain(&mut spec.filter_expr)
                .for_each(&mut rewrite);
            for order in Arc::make_mut(&mut spec.order_by) {
                rewrite(&mut order.expr);
            }
        }
        self.compiled_groups = OnceLock::new();
        self.prepared_args =
            filtered::PreparedArguments::compile(&self.agg_specs, self.group_exprs.is_empty());
    }

    pub(crate) fn recompile_inputs(&mut self, input_schema: &Schema) {
        self.compiled_groups = if self.mode != HashAggMode::Final && !self.group_exprs.is_empty() {
            OnceLock::from(ExprCompiler::compile(&self.group_exprs, input_schema, None).ok())
        } else {
            OnceLock::new()
        };
        self.prepared_args = if self.mode == HashAggMode::Final {
            None
        } else {
            filtered::PreparedArguments::compile_with_schema(
                &self.agg_specs,
                self.group_exprs.is_empty(),
                Some(input_schema),
            )
        };
    }

    pub fn eval_group_exprs(&self, batch: &RowVector) -> exn::Result<Vec<Vector>, ExecError> {
        if self.group_exprs.is_empty() {
            return Ok(Vec::new());
        }
        let compiled = self.compiled_groups.get_or_init(|| {
            ExprCompiler::compile_arc(&self.group_exprs, Arc::clone(&batch.schema), None).ok()
        });
        if let Some(result) = compiled
            .as_ref()
            .and_then(|program| program.try_eval_trusted(batch))
        {
            return result;
        }
        self.group_exprs
            .iter()
            .map(|g| eval_expr(g, batch))
            .collect()
    }

    pub fn with_memory_pool(mut self, pool: Option<&Arc<crate::memory_pool::MemoryPool>>) -> Self {
        self.memory_pool = pool.filter(|p| p.is_bounded()).cloned();
        self
    }

    pub(crate) fn with_fast_paths(mut self, fast_paths: &FastPathSwitches) -> Self {
        self.fast_paths = fast_paths.clone();
        self
    }

    pub(super) fn memory_limit(&self) -> Option<usize> {
        self.memory_pool.as_ref().map(|pool| pool.limit_bytes())
    }

    pub(super) fn check_payloads(
        &self,
        columns: &[Vector],
        batch: &RowVector,
        kind: &str,
    ) -> exn::Result<(), ExecError> {
        if let Some(limit) = self.memory_limit() {
            for column in columns {
                if let Some(bytes) = column
                    .oversized_payload(limit, batch.selection.as_ref())
                    .map_err(ExecError::from_vector)?
                {
                    exn::bail!(ExecError::memory_limit_exceeded(format!(
                        "HashAgg {kind} needs {bytes} bytes for one value, query limit is {limit} bytes"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Complete empty grouping sets after all morsels have been merged. Route
    /// potential defaults with the same vector hashing code as real group keys.
    pub fn append_missing_groups(
        &self,
        batches: BatchStream,
        out: &mut SpillableBatchBuffer,
        defaults: &[Vec<ScalarValue>],
        positions: &[usize],
        shard: Option<(usize, usize)>,
        virtual_buckets: Option<(usize, &[u16])>,
    ) -> exn::Result<(), ExecError> {
        if self.mode == HashAggMode::Partial {
            return Err(exn::Exn::new(ExecError::internal(
                "Partial aggregate cannot synthesize default groups",
            )));
        }
        let (worker, n) = shard.unwrap_or((0, 1));
        let width = self.group_exprs.len();
        if width == 0
            || self.output_schema.len() != width + self.agg_specs.len()
            || defaults.iter().any(|key| key.len() != width)
        {
            return Err(exn::Exn::new(ExecError::invalid_sql(
                "Invalid aggregate default grouping width",
            )));
        }
        let schema = Arc::new(Schema::new(self.output_schema.fields[..width].to_vec()));
        let cols = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let values = defaults
                    .iter()
                    .map(|key| key[i].clone())
                    .collect::<Vec<_>>();
                Vector::from_scalars(&f.data_type, &values).map_err(ExecError::from_vector)
            })
            .collect::<exn::Result<Vec<_>, ExecError>>()?;
        let keys = RowVector::new_with_rows(schema.clone(), cols, defaults.len())
            .map_err(ExecError::from_vector)?;
        let group_keys = schema
            .fields
            .iter()
            .map(goose_ir::col_ref)
            .collect::<Vec<_>>();
        let hash_keys = if positions.is_empty() {
            group_keys
        } else {
            positions
                .iter()
                .map(|&i| {
                    group_keys
                        .get(i)
                        .cloned()
                        .ok_or_else(|| ExecError::internal("Default group owner key out of range"))
                })
                .collect::<Result<_, _>>()?
        };
        let (num_buckets, is_owned): (usize, Box<dyn Fn(usize) -> bool + '_>) =
            if let Some((m, assigned)) = virtual_buckets {
                (m.max(1), Box::new(move |b| assigned.contains(&(b as u16))))
            } else {
                (n, Box::new(move |b| b == worker))
            };
        let by = Partitioning::Hash(hash_keys, num_buckets);
        let buckets = partition_batch(keys.clone(), &by, num_buckets, &AtomicUsize::new(0))?;
        let mut missing = TableSet::default();
        for (b, bucket_keys) in buckets {
            if is_owned(b) {
                for i in 0..bucket_keys.num_rows {
                    missing.insert(bucket_keys.get_row(i));
                }
            }
        }
        let null_prefix = defaults
            .iter()
            .all(|k| k[..width - 1].iter().all(ScalarValue::is_null));
        while let Some(batch) = batches.next_batch()? {
            if !missing.is_empty() {
                for row in batch.active_indices() {
                    if null_prefix && batch.columns[..width - 1].iter().any(|v| !v.is_null(row)) {
                        continue;
                    }
                    let key = batch.columns[..width]
                        .iter()
                        .map(|v| v.get_scalar(row))
                        .collect::<Vec<_>>();
                    missing.remove(&key);
                    if missing.is_empty() {
                        break;
                    }
                }
            }
            out.push(batch)?;
        }
        if missing.is_empty() {
            return Ok(());
        }
        let selected = (0..keys.num_rows)
            .filter(|&i| missing.contains(&keys.get_row(i)))
            .map(|i| i as u32)
            .collect::<Vec<_>>();
        let mut batch = keys.take(&selected);
        for spec in self.agg_specs.iter() {
            let value = AggSlot::new(spec).finalize(&spec.output_type)?;
            batch
                .columns
                .push(Vector::new_constant(value, selected.len()));
        }
        batch.schema = self.output_schema.clone();
        if crate::flow::is_active() {
            self.metrics.add_output_bytes(batch.decoded_bytes() as u64);
        }
        self.metrics.add_rows_out(batch.num_rows as u64);
        self.metrics.add_batches_out(1);
        out.push(batch)
    }

    pub fn new(
        group_exprs: Vec<Expr>,
        aggr_exprs: &[Expr],
        input_schema: &Schema,
        mode: HashAggMode,
        output_schema: Arc<Schema>,
        num_partitions: usize,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        let key_types = group_exprs
            .iter()
            .map(|g| g.data_type(input_schema))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ExecError::from)?;
        let agg_specs = if mode == HashAggMode::Final {
            let mut partial_col_idx = group_exprs.len();
            aggr_exprs
                .iter()
                .enumerate()
                .map(|(ai, a)| {
                    let out_dt = output_schema
                        .fields
                        .get(group_exprs.len() + ai)
                        .map(|f| f.data_type.clone())
                        .unwrap_or(DataType::Float64);
                    let spec = AggSpec::from_final_expr(a, input_schema, partial_col_idx, out_dt)?;
                    partial_col_idx += spec.partial_col_count();
                    Ok(spec)
                })
                .collect::<exn::Result<Vec<_>, _>>()?
        } else {
            aggr_exprs
                .iter()
                .map(|a| AggSpec::from_expr(a, input_schema))
                .collect::<Result<Vec<_>, _>>()?
        };
        let est_entry_bytes = est_agg_entry_bytes(&key_types, &agg_specs);
        let local_spill_threshold = compute_local_spill_threshold(est_entry_bytes);
        let agg_specs = Arc::new(agg_specs);
        let compiled_groups = if mode != HashAggMode::Final && !group_exprs.is_empty() {
            OnceLock::from(ExprCompiler::compile(&group_exprs, input_schema, None).ok())
        } else {
            OnceLock::new()
        };
        let prepared_args = if mode == HashAggMode::Final {
            None
        } else {
            filtered::PreparedArguments::compile_with_schema(
                &agg_specs,
                group_exprs.is_empty(),
                Some(input_schema),
            )
        };
        Ok(Self {
            memory_pool: None,
            use_radix: false,
            keep_radix_for_spill: false,
            radix_partitions: 0,
            radix_drivers: 1,
            radix_stage_row_bytes: 0,
            radix_min_decision_rows: DEFAULT_MIN_RADIX_DECISION_ROWS,
            radix_min_unique_ratio: DEFAULT_RADIX_MIN_UNIQUE_RATIO,
            radix_fast_unique_ratio: DEFAULT_RADIX_FAST_UNIQUE_RATIO,
            radix_probe_budget: usize::MAX,
            radix_finalize_stats: Arc::new(shared::RadixFinalizeStats::default()),
            radix_arg_types: Vec::new(),
            local_spill_threshold,
            est_entry_bytes,
            positional_groups: false,
            group_exprs,
            compiled_groups,
            agg_specs,
            prepared_args,
            mode,
            output_schema,
            num_partitions: num_partitions.max(1).next_power_of_two(),
            key_types,
            metrics,
            fast_paths: FastPathSwitches::default(),
            perfect_domain: None,
            perfect_int_bounds: None,
            allow_dynamic_perfect_dict: false,
            used_perfect_hash: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    /// Configures multi-column small-domain perfect-hash aggregation (`domain_size <= 65,536`).
    pub(crate) fn set_perfect_domain(
        &mut self,
        static_domain: Option<super::perfect::PerfectDomainSpec>,
        int_bounds: Option<Vec<Option<(i128, i128)>>>,
        allow_dynamic_dict: bool,
    ) {
        self.perfect_domain = static_domain;
        self.perfect_int_bounds = int_bounds;
        self.allow_dynamic_perfect_dict = allow_dynamic_dict;
    }

    /// Evaluates group keys and aggregate inputs for streaming operators like `OrderedAgg`.
    pub(in crate::operators) fn prepare_ingest_values(
        &self,
        batch: &RowVector,
        final_stage: bool,
    ) -> exn::Result<(Vec<Vector>, IngestValues), ExecError> {
        let num_keys = self.group_exprs.len();
        let key_vecs = if final_stage || self.positional_groups {
            batch.columns[..num_keys].to_vec()
        } else {
            self.eval_group_exprs(batch)?
        };
        self.check_payloads(&key_vecs, batch, "group key")?;
        let values_in = if final_stage {
            IngestValues::Final(
                batch.columns[num_keys..]
                    .iter()
                    .map(|v| match v {
                        Vector::Flat(_) | Vector::Constant(_) => v.clone(),
                        _ => Vector::Flat(v.to_flat()),
                    })
                    .collect(),
            )
        } else {
            IngestValues::Raw {
                args: filtered::arguments_for_execution(
                    &self.agg_specs,
                    batch,
                    self.prepared_args.as_ref(),
                    true,
                )?,
                rank_args: true,
            }
        };
        Ok((key_vecs, values_in))
    }

    /// Returns true if this `HashAggMode::Final` operator can finalize incoming partial-aggregate
    /// batches 1:1 (bypassing hashing) when upstream uniqueness proves every row already belongs
    /// to a distinct final group.
    pub(crate) fn can_finalize_unique_partial(&self, input_schema: &Schema) -> bool {
        if self.mode != HashAggMode::Final || self.group_exprs.is_empty() {
            return false;
        }
        let num_keys = self.group_exprs.len();
        if self.output_schema.len() != num_keys + self.agg_specs.len() {
            return false;
        }
        for (i, expr) in self.group_exprs.iter().enumerate() {
            let Expr::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            else {
                return false;
            };
            if input_schema.resolve_column(*id, qualifier.as_deref(), name) != Some(i) {
                return false;
            }
            if input_schema.field(i).data_type != self.output_schema.field(i).data_type {
                return false;
            }
        }
        let mut pos = num_keys;
        for (ai, spec) in self.agg_specs.iter().enumerate() {
            if !spec.capabilities().unique_partial_direct_finalize {
                return false;
            }
            let width = spec.partial_col_count();
            if pos + width > input_schema.len() {
                return false;
            }
            let out_dt = &self.output_schema.field(num_keys + ai).data_type;
            if spec.output_type != *out_dt {
                return false;
            }
            if spec.has_int_centered_stddev_state() {
                if input_schema.field(pos).data_type != DataType::Int64
                    || input_schema.field(pos + 1).data_type != DataType::Int64
                    || input_schema.field(pos + 2).data_type != DataType::Float64
                    || input_schema.field(pos + 3).data_type != DataType::Float64
                {
                    return false;
                }
            } else if spec.func.uses_moments() {
                if input_schema.field(pos).data_type != DataType::Binary {
                    return false;
                }
            } else if width == 1 && input_schema.field(pos).data_type != *out_dt {
                return false;
            }
            pos += width;
        }
        pos == input_schema.len()
    }

    /// Finalizes one batch of already-uniquely-grouped partial aggregate states into the
    /// final output schema without building or probing a hash table.
    pub(crate) fn finalize_unique_partial_batch(
        &self,
        batch: &RowVector,
    ) -> exn::Result<RowVector, ExecError> {
        let compact;
        let src = if batch.selection.is_some() {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        let num_keys = self.group_exprs.len();
        let mut cols = Vec::with_capacity(self.output_schema.len());
        for col in src.columns.iter().take(num_keys) {
            cols.push(col.clone());
        }
        let mut pos = num_keys;
        for spec in self.agg_specs.iter() {
            let width = spec.partial_col_count();
            cols.push(spec.finalize_partial_column(&src.columns[pos..pos + width])?);
            pos += width;
        }
        RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, src.num_rows)
            .map_err(ExecError::from_vector)
    }

    /// Returns true if this `HashAggMode::Partial` operator can bypass partial hash-table
    /// aggregation by projecting each input row 1:1 into its partial-state columns.
    pub fn can_bypass_partial(&self) -> bool {
        if self.mode != HashAggMode::Partial
            || self.group_exprs.is_empty()
            || self.positional_groups
        {
            return false;
        }
        let expected_cols = self.group_exprs.len()
            + self
                .agg_specs
                .iter()
                .map(|s| s.partial_col_count())
                .sum::<usize>();
        expected_cols == self.output_schema.len()
            && self.agg_specs.iter().all(|s| s.can_project_raw_partial())
    }

    /// Projects one raw input batch 1:1 into `HashAggMode::Partial` output batches without
    /// building or probing a partial hash table. `decode_group` lets callers restore
    /// dictionary-encoded join build keys as zero-copy `Vector::Dictionary` columns.
    pub fn project_raw_to_partial(
        &self,
        batch: &RowVector,
        output_schema: &Arc<Schema>,
        decode_group: impl Fn(usize, Vector) -> exn::Result<Vector, ExecError>,
    ) -> exn::Result<RowVector, ExecError> {
        let compact;
        let src = if batch.selection.is_some() {
            compact = batch.compact();
            &compact
        } else {
            batch
        };
        if src.num_rows == 0 {
            return Ok(RowVector::empty(Arc::clone(output_schema)));
        }
        let mut cols = Vec::with_capacity(output_schema.len());
        for (i, v) in self.eval_group_exprs(src)?.into_iter().enumerate() {
            cols.push(decode_group(i, v)?);
        }
        for spec in self.agg_specs.iter() {
            cols.extend(spec.project_raw_partial_columns(src)?);
        }
        RowVector::new_with_rows(Arc::clone(output_schema), cols, src.num_rows)
            .map_err(ExecError::from_vector)
    }

    /// Enables lock-free two-phase radix-partitioned aggregation (256 partitions) for
    /// multi-driver in-memory runs whose arguments are ordinary (non-conditional, non-distinct).
    pub fn enable_shared_partitions(
        &mut self,
        input_schema: &Schema,
        num_drivers: usize,
        memory_limit_bytes: Option<usize>,
        spill_available: bool,
    ) {
        if num_drivers <= 1
            || self.group_exprs.is_empty()
            || !matches!(
                self.mode,
                HashAggMode::Single | HashAggMode::Partial | HashAggMode::Final
            )
        {
            return;
        }
        // Record driver concurrency before radix eligibility checks so non-radix
        // multi-driver aggregations (e.g. FILTER / DISTINCT / MEDIAN) also divide
        // bounded-pool arena and perfect-hash budgets across active drivers.
        self.radix_drivers = num_drivers;
        let final_stage = self.mode == HashAggMode::Final;
        if !self.fast_paths.enabled(FastPath::AggRadix)
            || self.agg_specs.iter().any(|s| {
                !s.supports_radix_staging(final_stage)
                    || (!final_stage
                        && (s.distinct || s.filter_expr.is_some() || s.conditional().is_some()))
            })
        {
            return;
        }
        self.radix_arg_types = shared::compute_arg_types(
            &self.agg_specs,
            final_stage,
            input_schema,
            self.group_exprs.len(),
        );
        self.radix_stage_row_bytes =
            est_radix_stage_row_bytes(&self.key_types, &self.radix_arg_types);
        self.radix_partitions = shared::compute_radix_partitions(
            num_drivers,
            self.radix_stage_row_bytes,
            memory_limit_bytes,
        );
        (
            self.radix_min_decision_rows,
            self.radix_min_unique_ratio,
            self.radix_fast_unique_ratio,
        ) = resolve_radix_decision_thresholds();
        self.radix_probe_budget = memory_limit_bytes
            .filter(|&l| l < usize::MAX)
            .map_or(usize::MAX, |l| (l / (num_drivers.max(1) * 8)).max(1));
        self.use_radix = true;
        self.keep_radix_for_spill = spill_available && self.memory_pool.is_some();
    }

    /// Returns true when a single integral group key has a certified upper bound on
    /// distinct groups small enough that per-driver `Partitioned` aggregation fits
    /// comfortably in memory (and within `limit / 4` under bounded pools so tight-memory
    /// spill retains raw `Radix` staging).
    pub(crate) fn prefers_partitioned_for_bounded_domain(
        &self,
        certified_max_groups: usize,
        num_drivers: usize,
        memory_limit_bytes: Option<usize>,
    ) -> bool {
        const SMALL_DOMAIN_MAX_GROUPS: usize = 262_144;
        const SMALL_DOMAIN_MAX_PER_DRIVER_BYTES: usize = 16 * 1024 * 1024;
        if num_drivers <= 1
            || self.group_exprs.len() != 1
            || certified_max_groups == 0
            || certified_max_groups > SMALL_DOMAIN_MAX_GROUPS
            || !self
                .key_types
                .first()
                .is_some_and(super::table::integral_group_key)
        {
            return false;
        }
        let logical_entry = est_table_logical_entry_bytes(&self.key_types, &self.agg_specs);
        let alloc_entry = logical_entry.saturating_mul(3) / 2;
        let Some(per_driver_bytes) = certified_max_groups.checked_mul(alloc_entry) else {
            return false;
        };
        if per_driver_bytes > SMALL_DOMAIN_MAX_PER_DRIVER_BYTES {
            return false;
        }
        let Some(total_bytes) = per_driver_bytes.checked_mul(num_drivers) else {
            return false;
        };
        memory_limit_bytes
            .filter(|&l| l < usize::MAX)
            .is_none_or(|limit| total_bytes <= limit / 4)
    }

    #[cfg(feature = "test-utils")]
    pub fn uses_radix(&self) -> bool {
        self.use_radix
    }

    /// Returns whether this `HashAggExec` is configured for multi-driver radix partitioning.
    pub(crate) fn radix_enabled(&self) -> bool {
        self.use_radix
    }

    /// Returns whether this `HashAggExec` has a statically certified multi-column small-domain
    /// direct-indexed perfect hash layout (`domain_size <= 65,536`) or dynamic dictionary-key
    /// perfect-hash detection enabled.
    pub(crate) fn allows_perfect_hash(&self) -> bool {
        self.perfect_domain.is_some() || self.allow_dynamic_perfect_dict
    }

    /// Returns whether baseline `HashAggExec` has a compiled grouped fused-decimal fast path
    /// (e.g. TPC-H Q01 `dictionary_pairs` + `FusedDecimalPlan`).
    pub(crate) fn has_grouped_fused_decimal_fast_path(&self) -> bool {
        !self.group_exprs.is_empty()
            && self.fast_paths.enabled(FastPath::AggFusedDecimal)
            && self
                .prepared_args
                .as_ref()
                .and_then(|p| p.fused_decimal_plan(&self.agg_specs))
                .is_some()
    }

    /// A materialized rollup level knows how many active rows it will ingest before
    /// its drivers choose their first bucket. Keep small levels in local tables.
    pub fn size_rollup_partitions(&mut self, rows: usize, workers: usize) {
        if !self.use_radix {
            return;
        }
        let partitions = self.rollup_partition_count(rows, workers);
        self.radix_partitions = partitions;
        self.num_partitions = self.num_partitions.min(partitions);
        self.use_radix = partitions > 1;
    }

    fn rollup_partition_count(&self, rows: usize, workers: usize) -> usize {
        // A full partition amortizes scattering pieces and merging driver tables.
        const TARGET_ROWS: usize = 16_384;
        // Concurrent tables also need room for rehashing and output. Retain the
        // existing fanout ceiling, which accounts for the cost of bucket metadata.
        let rows_per_partition = self.memory_pool.as_ref().map_or(TARGET_ROWS, |pool| {
            let workspace = pool.available_bytes() / workers.max(1) / 2;
            (workspace / self.est_entry_bytes.max(self.radix_stage_row_bytes).max(1))
                .clamp(1, TARGET_ROWS)
        });
        rows.div_ceil(rows_per_partition)
            .clamp(1, self.radix_partitions)
            .next_power_of_two()
    }

    pub fn new_driver_state(&self) -> DriverAggState {
        self.new_driver_state_inner(true)
    }

    /// Creates a fresh per-partition state for spill replay, intentionally skipping upfront
    /// fixed-domain `PerfectAggState` allocation so tight-memory spill partitions only pay for
    /// the groups actually present in that partition.
    pub(crate) fn new_spill_partition_state(&self) -> DriverAggState {
        self.new_driver_state_inner(false)
    }

    fn new_driver_state_inner(&self, allow_perfect: bool) -> DriverAggState {
        if self.group_exprs.is_empty() {
            let mut accs = ColumnarAccs::new(Arc::clone(&self.agg_specs));
            accs.push_group();
            return DriverAggState::Global {
                accs,
                has_rows: false,
            };
        }
        if self.key_types.len() == 1 {
            match &self.key_types[0] {
                dt if super::table::integral_group_key(dt) => {
                    return DriverAggState::I64(AdaptiveState::new_local(
                        &self.key_types[0],
                        Arc::clone(&self.agg_specs),
                    ));
                }
                DataType::Utf8 => {
                    return DriverAggState::Utf8(AdaptiveState::new_local(
                        &(),
                        Arc::clone(&self.agg_specs),
                    ));
                }
                _ => {}
            }
        }
        if allow_perfect && let Some(spec) = &self.perfect_domain {
            self.used_perfect_hash
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let bound_dicts = vec![None; spec.cols.len()];
            return DriverAggState::Perfect(Box::new(super::perfect::PerfectAggState::new(
                spec.clone(),
                bound_dicts,
                Arc::clone(&self.agg_specs),
            )));
        }
        DriverAggState::Row(AdaptiveState::new_local(
            &self.key_types,
            Arc::clone(&self.agg_specs),
        ))
    }

    /// DISTINCT and holistic aggregates replay input values when their accumulators exceed the
    /// budget.
    pub(crate) fn needs_raw_spill(&self) -> bool {
        self.mode == HashAggMode::Single
            && self
                .agg_specs
                .iter()
                .any(|s| s.capabilities().needs_raw_spill)
    }

    pub(crate) fn can_streaming_partial_flush(&self) -> bool {
        self.mode == HashAggMode::Partial
            && self
                .agg_specs
                .iter()
                .all(|s| s.capabilities().streaming_partial_flush)
    }

    pub(crate) fn partial_accumulates_multiple_values(&self) -> bool {
        self.agg_specs
            .iter()
            .any(|s| s.capabilities().partial_accumulates_multiple_values)
    }

    pub(crate) fn ingest_streaming_partial(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: &mut MemoryReservation,
    ) -> exn::Result<Ingest, ExecError> {
        debug_assert!(!self.use_radix && self.can_streaming_partial_flush());
        // An over-budget input slice can be retried after discarding its table.
        self.try_ingest_batch(state, batch, false, false, false, Some(retained))
    }

    pub(crate) fn can_spill(&self) -> bool {
        if self.needs_raw_spill() {
            return true;
        }
        if self.group_exprs.is_empty()
            || !matches!(
                self.mode,
                HashAggMode::Single | HashAggMode::Final | HashAggMode::Partial
            )
        {
            return false;
        }
        self.agg_specs
            .iter()
            .all(|s| s.capabilities().spillable_partial_state)
    }

    /// Schema of intermediate partial-state batches spilled to disk and re-ingested in Phase 2.
    pub fn partial_state_schema(&self) -> Arc<Schema> {
        let mut fields = Vec::with_capacity(self.key_types.len() + self.agg_specs.len() * 3);
        for (i, dt) in self.key_types.iter().enumerate() {
            fields.push(Field::new(format!("__g{i}"), dt.clone(), true));
        }
        for (ai, spec) in self.agg_specs.iter().enumerate() {
            fields.extend(spec.partial_fields(ai));
        }
        Arc::new(Schema::new(fields))
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        self.ingest_driver_batch(state, batch, None)
    }

    #[cfg(any(feature = "test-utils", feature = "bench-internals"))]
    pub fn ingest_driver_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(
            state,
            batch,
            self.mode == HashAggMode::Final,
            true,
            true,
            retained,
        )
    }

    /// Ingests a spilled partial-state batch during Phase 2 without double-counting input metrics
    /// or promoting the single-partition hash table.
    pub fn ingest_partial_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(state, batch, true, false, false, retained)
    }

    fn ingest_i64(
        &self,
        adaptive: &mut AdaptiveState<super::table::I64KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        adaptive.check_group_capacity(active_n)?;
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        match adaptive {
            AdaptiveState::Local {
                table,
                gids_buf,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                table.probe_integer_batch(flat, None, active_indices, gids_buf);
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    flat.nulls(),
                    false,
                    num_parts,
                );
                for ((table, gids), rows) in partitions.iter_mut().zip(part_gids).zip(part_rows) {
                    if !rows.is_empty() {
                        table.probe_integer_batch(flat, Some(hash_buf), rows, gids);
                        values_in.update_accs(&mut table.accs, gids, rows)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn ingest_utf8(
        &self,
        adaptive: &mut AdaptiveState<super::table::Utf8KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        adaptive.check_group_capacity(active_n)?;
        let large_slab_headroom = super::table::StringArena::headroom(self.memory_pool.as_deref());
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        let FlatVector::Utf8 { nulls, .. } = flat else {
            unreachable!()
        };
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                table.probe_utf8_batch(
                    flat,
                    hash_buf,
                    (!active_indices.is_empty()).then_some(active_indices),
                    true,
                    large_slab_headroom,
                    self.radix_drivers.max(1),
                    gids_buf,
                );
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    nulls.as_ref(),
                    false,
                    num_parts,
                );
                for p in 0..num_parts {
                    let rows = &part_rows[p];
                    if rows.is_empty() {
                        continue;
                    }
                    let tbl = &mut partitions[p];
                    let gids = &mut part_gids[p];
                    tbl.probe_utf8_batch(
                        flat,
                        hash_buf,
                        Some(rows),
                        p == 0,
                        large_slab_headroom,
                        self.radix_drivers.max(1).saturating_mul(num_parts),
                        gids,
                    );
                    values_in.update_accs(&mut tbl.accs, gids, rows)?;
                }
                Ok(())
            }
        }
    }

    fn ingest_row(
        &self,
        adaptive: &mut AdaptiveState<super::table::RowKeyStore>,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let active_n = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        adaptive.check_group_capacity(active_n)?;
        if let AdaptiveState::Local {
            table,
            gids_buf,
            rows_seen,
            ..
        } = adaptive
            && self.fast_paths.enabled(FastPath::AggDictionaryPairs)
            && table
                .dictionary_pairs(key_vecs, active_indices, active_n, gids_buf)
                .is_some()
        {
            self.fast_paths.record(FastPath::AggDictionaryPairs);
            *rows_seen += active_n;
            return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
        }
        let resolved: Vec<ResolvedKeyVec<'_>> =
            key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                let static_layout = packed::Layout::static_fixed(&self.key_types);
                let reuse = table.keys.batch_scratch.take();
                let packed = if let Some(layout) = static_layout {
                    let batch = packed::Packed::batch_static(layout, &readers, num_rows, reuse);
                    batch.fill_hashes(hash_buf);
                    Some(batch)
                } else {
                    hash_buf.resize(num_rows, 0);
                    for (ki, kv) in key_vecs.iter().enumerate() {
                        goose_function::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                    }
                    packed::Packed::batch(
                        std::slice::from_ref(table),
                        &readers,
                        hash_buf.len(),
                        reuse,
                    )
                };
                table.keys.prepare_batch_readers(
                    &readers,
                    super::table::StringArena::headroom(self.memory_pool.as_deref()),
                );
                gids_buf.clear();
                gids_buf.reserve(active_n);
                if packed.is_none() {
                    table.reserve_probe_slots(retained.as_deref_mut());
                }
                table.probe_batch(
                    packed.as_ref(),
                    &readers,
                    hash_buf,
                    active_indices,
                    gids_buf,
                );
                table.keys.batch_scratch = packed;
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                let static_layout = packed::Layout::static_fixed(&self.key_types);
                let reuse = partitions[0].keys.batch_scratch.take();
                let packed = if let Some(layout) = static_layout {
                    let batch = packed::Packed::batch_static(layout, &readers, num_rows, reuse);
                    batch.fill_hashes(hash_buf);
                    Some(batch)
                } else {
                    hash_buf.resize(num_rows, 0);
                    for (ki, kv) in key_vecs.iter().enumerate() {
                        goose_function::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                    }
                    packed::Packed::batch(partitions, &readers, hash_buf.len(), reuse)
                };
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    None,
                    false,
                    num_parts,
                );
                for p in 0..num_parts {
                    if !part_rows[p].is_empty() {
                        part_gids[p].clear();
                        partitions[p].keys.prepare_batch_readers(
                            &readers,
                            super::table::StringArena::headroom(self.memory_pool.as_deref()),
                        );
                        if packed.is_none() {
                            partitions[p].reserve_probe_slots(retained.as_deref_mut());
                        }
                        partitions[p].probe_batch(
                            packed.as_ref(),
                            &readers,
                            hash_buf,
                            &part_rows[p],
                            &mut part_gids[p],
                        );
                        values_in.update_accs(
                            &mut partitions[p].accs,
                            &part_gids[p],
                            &part_rows[p],
                        )?;
                    }
                }
                partitions[0].keys.batch_scratch = packed;
                Ok(())
            }
        }
    }

    fn ingest_radix(
        &self,
        state: &mut DriverAggState,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
        values_in: IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let DriverAggState::Radix(stage) = state else {
            unreachable!()
        };
        let arg_vecs: Vec<Option<Vector>> = match values_in {
            IngestValues::Final(partials) => partials.into_iter().map(Some).collect(),
            IngestValues::Raw { args, .. } => args
                .into_iter()
                .map(|a| match a {
                    filtered::Argument::Ordinary(v) => v,
                    filtered::Argument::Extended {
                        selected: None,
                        value,
                        extra: None,
                        order_keys,
                    } if order_keys.is_empty() => match value {
                        filtered::Value::Column(vector) => Some(vector),
                        filtered::Value::Literal(v) => Some(Vector::new_constant(v, num_rows)),
                        filtered::Value::Compact { .. } => {
                            unreachable!("a compact argument requires a selection")
                        }
                    },
                    _ => unreachable!("unsupported radix argument"),
                })
                .collect(),
        };
        if !packed::fill_static_hashes_with_scratch(
            &self.key_types,
            key_vecs,
            &mut stage.hash_buf,
            &mut stage.packed_scratch,
        ) {
            stage.hash_buf.resize(num_rows, 0);
            for (ki, kv) in key_vecs.iter().enumerate() {
                goose_function::hash_key_column(kv, &mut stage.hash_buf, ki, key_vecs.len());
            }
        }
        stage.scatter_batch(key_vecs, &arg_vecs, active_indices, num_rows)?;
        // Bounded external aggregation can flush these raw pieces directly. An
        // eager duplicate-tail fold would build a second table before spill admission.
        if !self.keep_radix_for_spill && stage.duplicate_tail(active_indices) {
            let staged = std::mem::replace(state, self.new_driver_state());
            let partial = self.partial_state_schema();
            let params = shared::RadixFinalizeParams {
                pool: None,
                spill: None,
                stats: None,
                key_types: &self.key_types,
                specs: &self.agg_specs,
                radix_partitions: self.radix_partitions,
                num_drivers: 1,
                sink: None,
                output_schema: &partial,
                mode: &HashAggMode::Partial,
                batch_size: 1024,
            };
            let batches = shared::finalize_radix(vec![staged], &params)?;
            for batch in batches {
                self.ingest_partial_batch(state, &batch, retained.as_deref_mut())?;
            }
            state.promote_if_needed(self.initial_partition_count(), 0);
            state.mark_radix_decided();
        }
        Ok(())
    }

    #[inline]
    pub fn initial_partition_count(&self) -> usize {
        // DISTINCT and holistic aggregates hold per-group heap state (e.g., distinct sets):
        // keep full fanout on promotion to avoid moving sets during repartitioning or shrinking
        // Phase-2 merge parallelism.
        if self
            .agg_specs
            .iter()
            .any(|s| s.capabilities().needs_raw_spill)
        {
            return self.num_partitions;
        }
        self.num_partitions.min(INITIAL_PARTITIONED_FANOUT)
    }

    fn maybe_expand_partitions(&self, state: &mut DriverAggState) {
        let stats = match state {
            DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            _ => None,
        };
        let Some((cur_parts, groups)) = stats else {
            return;
        };
        if cur_parts >= self.num_partitions {
            return;
        }
        if self.memory_pool.as_ref().is_some_and(|p| {
            if !p.is_bounded() {
                return false;
            }
            let available = p.available_bytes();
            available < TARGET_LOCAL_L2_BYTES * 4
                || (available < p.limit_bytes() / 2 && available < state.approx_memory_bytes())
        }) {
            return;
        }
        let target = if groups >= PARTITIONED_EXPAND_TO_FULL_GROUPS {
            self.num_partitions
        } else if cur_parts < MID_PARTITIONED_FANOUT
            && self.num_partitions >= MID_PARTITIONED_FANOUT
            && groups >= PARTITIONED_EXPAND_TO_MID_GROUPS
        {
            MID_PARTITIONED_FANOUT
        } else {
            return;
        };
        state.repartition_to(target);
    }

    #[inline]
    fn is_fast_radix_candidate(&self, groups: usize, rows_seen: usize) -> bool {
        rows_seen >= DEFAULT_RADIX_FAST_ROWS
            && self.radix_min_decision_rows > 0
            && (groups as f64) / (rows_seen as f64) >= self.radix_fast_unique_ratio
    }

    pub fn radix_finalize_note(&self) -> Option<String> {
        self.radix_finalize_stats.note()
    }

    pub(in crate::operators) fn radix_finalize_stats(&self) -> &shared::RadixFinalizeStats {
        &self.radix_finalize_stats
    }

    pub(crate) fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    pub(crate) fn radix_partitions_count(&self) -> usize {
        self.radix_partitions
    }

    pub(crate) fn supports_copartitioned_radix(&self) -> bool {
        !self.group_exprs.is_empty()
            && !self.needs_raw_spill()
            && self
                .agg_specs
                .iter()
                .all(|s| s.supports_radix_staging(false))
    }

    pub(crate) fn set_shared_radix_partitions(&mut self, partitions: usize) {
        let partitions = partitions.max(2).next_power_of_two();
        self.radix_partitions = partitions;
        self.num_partitions = self.num_partitions.min(partitions).max(1);
    }

    fn maybe_promote_or_radix(&self, state: &mut DriverAggState, final_stage: bool) {
        if !self.use_radix {
            state.promote_if_needed(self.initial_partition_count(), self.local_spill_threshold);
            self.maybe_expand_partitions(state);
            return;
        }
        // Step 1: exit Local once L2 budget or group threshold is exceeded (or earlier
        // under a tight memory limit if uniqueness already justifies Radix).
        let local_stats = match state {
            DriverAggState::I64(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            _ => None,
        };
        if let Some((groups, rows_seen)) = local_stats {
            let mem = state.approx_memory_bytes();
            let exceeds_local = groups > self.local_spill_threshold || mem > TARGET_LOCAL_L2_BYTES;
            let hit_budget = mem >= self.radix_probe_budget;
            if !exceeds_local && !hit_budget {
                return;
            }
            if rows_seen >= self.radix_min_decision_rows
                || hit_budget
                || self.is_fast_radix_candidate(groups, rows_seen)
            {
                if should_use_radix_scatter_with_threshold(
                    groups,
                    rows_seen,
                    self.radix_stage_row_bytes,
                    self.est_entry_bytes,
                    self.radix_drivers,
                    self.radix_min_unique_ratio,
                ) {
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let saved = match std::mem::replace(state, placeholder) {
                        DriverAggState::I64(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::I64(vec![table])
                        }
                        DriverAggState::Utf8(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::Utf8(vec![table])
                        }
                        DriverAggState::Row(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::Row(vec![table])
                        }
                        _ => unreachable!(),
                    };
                    self.fast_paths.record(FastPath::AggRadix);
                    *state = DriverAggState::Radix(Box::new(shared::DriverRadixStage::new(
                        saved,
                        rows_seen,
                        &self.key_types,
                        &self.radix_arg_types,
                        final_stage,
                        self.radix_partitions,
                    )));
                    return;
                }
                if !exceeds_local {
                    // Low-cardinality query under a tight pool: keep it compact in Local.
                    return;
                }
                state.force_promote(self.initial_partition_count());
                state.mark_radix_decided();
                self.maybe_expand_partitions(state);
                return;
            }
            state.force_promote(self.initial_partition_count());
        }

        // Step 2: one-shot radix decision gate inside Partitioned once enough rows
        // have been observed (or memory reaches radix_probe_budget).
        let part_stats = match state {
            DriverAggState::I64(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            DriverAggState::Utf8(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            DriverAggState::Row(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            _ => None,
        };
        if let Some((groups, rows_seen)) = part_stats {
            if rows_seen < self.radix_min_decision_rows
                && state.approx_memory_bytes() < self.radix_probe_budget
                && !self.is_fast_radix_candidate(groups, rows_seen)
            {
                return;
            }
            if !should_use_radix_scatter_with_threshold(
                groups,
                rows_seen,
                self.radix_stage_row_bytes,
                self.est_entry_bytes,
                self.radix_drivers,
                self.radix_min_unique_ratio,
            ) {
                state.mark_radix_decided();
                self.maybe_expand_partitions(state);
                return;
            }
            let placeholder = DriverAggState::Global {
                accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                has_rows: false,
            };
            let saved = match std::mem::replace(state, placeholder) {
                DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::I64(partitions)
                }
                DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::Utf8(partitions)
                }
                DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::Row(partitions)
                }
                _ => unreachable!(),
            };
            self.fast_paths.record(FastPath::AggRadix);
            *state = DriverAggState::Radix(Box::new(shared::DriverRadixStage::new(
                saved,
                rows_seen,
                &self.key_types,
                &self.radix_arg_types,
                final_stage,
                self.radix_partitions,
            )));
            return;
        }

        self.maybe_expand_partitions(state);
    }

    pub fn ingest_batch_impl(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        final_stage: bool,
        record_input_metrics: bool,
        allow_promote: bool,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.try_ingest_batch(
            state,
            batch,
            final_stage,
            record_input_metrics,
            allow_promote,
            retained,
        )?
        .complete()
    }

    pub fn try_ingest_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        final_stage: bool,
        record_input_metrics: bool,
        allow_promote: bool,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<Ingest, ExecError> {
        let t0 = Instant::now();
        let active_n = batch.active_rows();
        if record_input_metrics {
            self.metrics.add_rows_in(active_n as u64);
            self.metrics.add_batches_in(1);
        }
        if active_n == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Ingest::Applied);
        }

        let num_keys = self.group_exprs.len();
        let key_vecs = if final_stage || self.positional_groups {
            batch.columns[..num_keys].to_vec()
        } else {
            self.eval_group_exprs(batch)?
        };
        self.check_payloads(&key_vecs, batch, "group key")?;

        // Dynamic first-batch activation of multi-column dictionary perfect hash (e.g. TPC-H Q01
        // `GROUP BY returnflag, linestatus`) BEFORE `index_budget::admit` so adaptive `SlotCredit`
        // is never borrowed for a state that transitions to `Perfect`.
        if !final_stage
            && self.allow_dynamic_perfect_dict
            && self.key_types.len() >= 2
            && matches!(
                state,
                DriverAggState::Row(AdaptiveState::Local { table, rows_seen: 0, .. })
                    if table.num_groups == 0
            )
            && let Some((spec, bound_dicts)) =
                super::perfect::PerfectDomainSpec::try_from_batch_dictionaries(
                    &self.key_types,
                    self.perfect_int_bounds.as_deref().unwrap_or(&[]),
                    &key_vecs,
                )
            && self.memory_pool.as_ref().is_none_or(|p| {
                let per_driver = spec.domain_size.saturating_mul(size_of::<u32>());
                let total = per_driver.saturating_mul(self.radix_drivers.max(1));
                total <= p.limit_bytes() / 4
            })
        {
            let perfect = super::perfect::PerfectAggState::new(
                spec,
                bound_dicts,
                Arc::clone(&self.agg_specs),
            );
            let initial_bytes = perfect.approx_memory_bytes();
            let fits = match retained.as_deref_mut() {
                Some(res) if res.pool().is_some() => res.try_resize(initial_bytes).is_ok(),
                _ => true,
            };
            if fits {
                self.used_perfect_hash
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                *state = DriverAggState::Perfect(Box::new(perfect));
            }
        }

        // Pre-admit validation for `DriverAggState::Perfect`:
        // - If all active rows fit the perfect-hash domain, reserve expected growth in `retained`
        //   before mutating any group state (returning `Ingest::Denied` on memory pressure).
        // - If any row falls outside static bounds or carries a different dictionary, upgrade
        //   losslessly to `DriverAggState::Row` right here BEFORE `index_budget::admit`, so all
        //   prior groups remain safely in `*state` and any subsequent memory limit error returns
        //   `Ingest::Denied` for normal spill-and-retry without dropping accumulated groups.
        let mut perfect_prepacked = false;
        let mut precomputed_active_indices: Option<Vec<usize>> = None;
        let mut index_charge = None;
        if let DriverAggState::Perfect(perfect) = state {
            let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
            if let Some(res) = retained.as_deref_mut()
                && res.pool().is_some()
            {
                if sparse.is_some() {
                    let mut charge =
                        MemoryReservation::new(res.pool().cloned(), "HashAggRowIndices");
                    if let Err(error) = charge.try_grow(active_n.saturating_mul(size_of::<usize>()))
                    {
                        return Ok(Ingest::Denied(error));
                    }
                    index_charge = Some(charge);
                }
                if let Err(error) = perfect.reserve_probe(active_n, res) {
                    return Ok(Ingest::Denied(error));
                }
            }
            let mut active_indices = Vec::new();
            if let Some(selected) = sparse {
                active_indices.reserve_exact(active_n);
                active_indices.extend(selected.iter_selected());
            }
            match perfect.try_pack_slots(&key_vecs, &active_indices, batch.num_rows) {
                Ok(()) => {
                    if let Some(res) = retained.as_deref_mut()
                        && res.pool().is_some()
                    {
                        let target =
                            perfect.estimated_bytes_after_packed_slots(self.est_entry_bytes);
                        if let Err(error) = res.try_resize(target) {
                            perfect.release_probe(res);
                            return Ok(Ingest::Denied(error));
                        }
                    }
                    perfect_prepacked = true;
                    if sparse.is_some() {
                        precomputed_active_indices = Some(active_indices);
                    }
                }
                Err(_) => {
                    // The row path admits its own selection with the slot credit.
                    drop(active_indices);
                    index_charge = None;
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let DriverAggState::Perfect(prev) = std::mem::replace(state, placeholder)
                    else {
                        unreachable!()
                    };
                    let row_state = prev.into_row_state(self.memory_pool.as_deref())?;
                    *state = DriverAggState::Row(row_state);
                    if let Some(res) = retained.as_deref_mut()
                        && res.pool().is_some()
                        && let Err(error) = state.charge_to(res)
                    {
                        return Ok(Ingest::Denied(error));
                    }
                }
            }
        }

        let _varlen_credit =
            match self.admit_varlen_keys(state, &key_vecs, batch, retained.as_deref()) {
                Ok(credit) => credit,
                Err(error) => return Ok(Ingest::Denied(error)),
            };
        let mut credit =
            match super::index_budget::admit(state, &key_vecs, batch, retained.as_deref_mut()) {
                Ok(credit) => credit,
                Err(error) => return Ok(Ingest::Denied(error)),
            };
        let result = self.ingest_admitted(
            state,
            batch,
            &key_vecs,
            final_stage,
            perfect_prepacked,
            precomputed_active_indices,
            retained.as_deref_mut(),
            index_charge
                .as_mut()
                .or_else(|| credit.as_mut().map(|c| &mut c.charge)),
        );
        if let Some(credit) = credit {
            credit.settle(state, retained.expect("metered index"))?;
        }
        drop(_varlen_credit);
        result?;
        if allow_promote {
            self.maybe_promote_or_radix(state, final_stage);
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Ingest::Applied)
    }

    /// Pre-admits out-of-line variable-length key payload bytes before `ingest_admitted`
    /// inserts into `StringArena` / `RowTupleStore`.
    ///
    /// - Fast-path skips per-row scanning and `SharedSlabs` locking whenever the pool has ample
    ///   headroom (`available >= limit / 2`) and an O(1) column-slab upper bound fits comfortably
    ///   inside `available / 4`.
    /// - Shares slab accounting (`SharedSlabs`) ONLY for flat `Utf8` columns eligible for zero-copy
    ///   `StringArena` adoption; non-adoptable columns (`Variant`, `Binary`, `Constant`,
    ///   `Dictionary`) are always reserved as private copy bytes.
    /// - On tight budgets, falls back to exact unseen distinct bytes so duplicate-heavy batches
    ///   never suffer false rejections while wide unique batches spill or subdivide before
    ///   allocating.
    fn admit_varlen_keys(
        &self,
        state: &DriverAggState,
        key_vecs: &[Vector],
        batch: &RowVector,
        retained: Option<&MemoryReservation>,
    ) -> exn::Result<Option<MemoryReservation>, ExecError> {
        let Some(pool) = retained.and_then(|r| r.pool().filter(|p| p.is_bounded()).cloned()) else {
            return Ok(None);
        };
        if !matches!(state, DriverAggState::Utf8(_) | DriverAggState::Row(_))
            || !self
                .key_types
                .iter()
                .any(|dt| matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant))
        {
            return Ok(None);
        }
        let available = pool.available_bytes();
        if available >= pool.limit_bytes() / 2
            && o1_varlen_key_upper_bound(key_vecs, &self.key_types, batch.active_rows())
                <= available / 4
        {
            return Ok(None);
        }
        let (adoptable_bound, private_copy_bound) =
            batch_varlen_key_bytes(key_vecs, &self.key_types, batch);
        let upper_bound = adoptable_bound.saturating_add(private_copy_bound);
        if upper_bound == 0 {
            return Ok(None);
        }
        let mut credit = MemoryReservation::new(Some(pool.clone()), "HashAggVarlenKeys");
        // Only flat Utf8 columns can be adopted zero-copy by `StringArena` / `RowTupleStore`.
        // Variant, Binary, Constant, and Dictionary columns copy into arena storage and must
        // always be reserved as private bytes alongside any adoptable Utf8 slabs.
        let mut adoptable_slabs = crate::memory_pool::SharedSlabs::default();
        if adoptable_bound > 0 {
            for (col, dt) in key_vecs.iter().zip(&self.key_types) {
                if matches!(dt, DataType::Utf8)
                    && matches!(col, Vector::Flat(FlatVector::Utf8 { .. }))
                {
                    col.visit_allocations(&mut |id, size| {
                        adoptable_slabs.insert((id, size), size);
                    });
                }
            }
        }
        let slabs_total: usize = adoptable_slabs.values().copied().sum();
        let can_adopt = !adoptable_slabs.is_empty() && slabs_total <= available / 4;
        let fast_ok = if can_adopt {
            credit
                .resize_state(private_copy_bound, adoptable_slabs)
                .is_ok()
        } else {
            credit.try_grow(upper_bound).is_ok()
        };
        if fast_ok {
            return Ok(Some(credit));
        }
        let exact = exact_new_varlen_key_bytes(state, key_vecs, &self.key_types, batch);
        if exact > 0 {
            credit.try_grow(exact)?;
        }
        Ok(Some(credit))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Admitted batch ingestion carries state, pre-evaluated keys, prepacked flag, and reservations"
    )]
    fn ingest_admitted(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        key_vecs: &[Vector],
        final_stage: bool,
        perfect_prepacked: bool,
        precomputed_active_indices: Option<Vec<usize>>,
        mut retained: Option<&mut MemoryReservation>,
        credit: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let active_n = batch.active_rows();
        if active_n == 0 {
            return Ok(());
        }
        // These arrays die before the driver measures its retained table. Split
        // after admitting the entire input so a rejected index never leaves a consumed prefix.
        let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
        let scratch_per_row = usize::from(sparse.is_some()) * size_of::<usize>()
            + usize::from(final_stage && matches!(state, DriverAggState::Global { .. }))
                * size_of::<u32>();
        let row_scratch = active_n.saturating_mul(scratch_per_row);
        let mut transient = if let Some(credit) = credit {
            let mut reserved = MemoryReservation::new(credit.pool().cloned(), "HashAggRowIndices");
            reserved.take_charge(credit, row_scratch)?;
            reserved
        } else {
            MemoryReservation::new(self.memory_pool.clone(), "HashAggRowIndices")
        };
        if let Err(error) = transient.try_resize(row_scratch) {
            if batch.num_rows <= 1 {
                return Err(error);
            }
            let mid = batch.num_rows / 2;
            for (offset, len) in [(0, mid), (mid, batch.num_rows - mid)] {
                let keys = key_vecs
                    .iter()
                    .map(|v| v.slice(offset, len))
                    .collect::<Vec<_>>();
                self.ingest_admitted(
                    state,
                    &batch.slice(offset, len),
                    &keys,
                    final_stage,
                    false,
                    None,
                    retained.as_deref_mut(),
                    None,
                )?;
            }
            return Ok(());
        }
        // ARG_MIN / ARG_MAX ranking scratch is optional: when the pool refuses
        // it, they update row at a time without any scratch, and only retained
        // state growth can ask the caller to spill.
        let grouped = !matches!(state, DriverAggState::Global { .. });
        let rank_args = final_stage
            || transient
                .try_grow(filtered::arg_scratch_bytes(
                    &self.agg_specs,
                    active_n,
                    grouped,
                ))
                .is_ok();
        let active_indices = if let Some(indices) = precomputed_active_indices {
            indices
        } else {
            let mut indices = Vec::new();
            if let Some(selected) = sparse {
                indices.reserve_exact(active_n);
                indices.extend(selected.iter_selected());
            }
            indices
        };

        if !final_stage
            && self.fast_paths.enabled(FastPath::AggFusedDecimal)
            && let Some(fused) = self
                .prepared_args
                .as_ref()
                .and_then(|p| p.fused_decimal_plan(&self.agg_specs))
        {
            match state {
                DriverAggState::Global { accs, has_rows } => {
                    if super::fused_decimal::try_update(
                        fused,
                        accs,
                        1,
                        batch,
                        None,
                        &active_indices,
                        active_n,
                    ) {
                        self.fast_paths.record(FastPath::AggFusedDecimal);
                        *has_rows = true;
                        return Ok(());
                    }
                }
                DriverAggState::Perfect(perfect) => {
                    let probed = if perfect_prepacked {
                        perfect.commit_packed_slots();
                        true
                    } else {
                        perfect
                            .try_probe_batch(key_vecs, &active_indices, batch.num_rows)
                            .is_ok()
                    };
                    if probed {
                        let num_groups = perfect.num_groups();
                        if super::fused_decimal::try_update(
                            fused,
                            &mut perfect.accs,
                            num_groups,
                            batch,
                            Some(perfect.gids_buf.as_slice()),
                            &active_indices,
                            active_n,
                        ) {
                            self.fast_paths.record(FastPath::AggFusedDecimal);
                            return Ok(());
                        }
                        let args = filtered::arguments_for_execution(
                            &self.agg_specs,
                            batch,
                            self.prepared_args.as_ref(),
                            true,
                        )?;
                        filtered::update_with(
                            &mut perfect.accs,
                            active_n,
                            Some(&perfect.gids_buf),
                            &active_indices,
                            &args,
                            rank_args,
                        );
                        return Ok(());
                    }
                }
                DriverAggState::Row(AdaptiveState::Local {
                    table,
                    gids_buf,
                    rows_seen,
                    ..
                }) => {
                    if table
                        .dictionary_pairs(key_vecs, &active_indices, active_n, gids_buf)
                        .is_some()
                    {
                        let num_groups = table.num_groups;
                        if super::fused_decimal::try_update(
                            fused,
                            &mut table.accs,
                            num_groups,
                            batch,
                            Some(gids_buf.as_slice()),
                            &active_indices,
                            active_n,
                        ) {
                            self.fast_paths.record(FastPath::AggFusedDecimal);
                            *rows_seen += active_n;
                            return Ok(());
                        }
                        let args = filtered::arguments_for_execution(
                            &self.agg_specs,
                            batch,
                            self.prepared_args.as_ref(),
                            true,
                        )?;
                        *rows_seen += active_n;
                        filtered::update_with(
                            &mut table.accs,
                            active_n,
                            Some(gids_buf),
                            &active_indices,
                            &args,
                            rank_args,
                        );
                        return Ok(());
                    }
                }
                _ => {}
            }
        }

        let num_keys = key_vecs.len();
        let raw_radix = matches!(state, DriverAggState::Radix(_));
        let values_in = if final_stage {
            IngestValues::Final(
                batch.columns[num_keys..]
                    .iter()
                    .map(|v| match v {
                        Vector::Flat(_) | Vector::Constant(_) => v.clone(),
                        _ => Vector::Flat(v.to_flat()),
                    })
                    .collect(),
            )
        } else {
            IngestValues::Raw {
                args: filtered::arguments_for_execution(
                    &self.agg_specs,
                    batch,
                    self.prepared_args.as_ref().filter(|_| match state {
                        DriverAggState::Global { accs, .. } => {
                            super::shifted_sum::has_headroom(accs, active_n)
                        }
                        DriverAggState::Radix(_) => false,
                        _ => true,
                    }),
                    !raw_radix,
                )?,
                rank_args,
            }
        };
        let collapsed_key_slot: [Vector; 1];
        let mut values_in = values_in;
        let (eff_keys, eff_active_indices, eff_active_n, eff_num_rows) = if !final_stage
            && num_keys == 1
            && matches!(state, DriverAggState::I64(_) | DriverAggState::Radix(_))
            && super::table::integral_group_key(&self.key_types[0])
            && let IngestValues::Raw { args, rank_args } = &values_in
            && let Some((ckey, cargs, n_runs)) = super::run_collapse::try_collapse_i64_runs(
                &key_vecs[0],
                &self.agg_specs,
                args,
                &active_indices,
                active_n,
            ) {
            let rank_args = *rank_args;
            values_in = IngestValues::Raw {
                args: cargs,
                rank_args,
            };
            collapsed_key_slot = [ckey];
            (collapsed_key_slot.as_slice(), &[][..], n_runs, n_runs)
        } else {
            (
                key_vecs,
                active_indices.as_slice(),
                active_n,
                batch.num_rows,
            )
        };
        match state {
            DriverAggState::Global { accs, has_rows } => {
                *has_rows = true;
                let active_count = if active_indices.is_empty() {
                    batch.num_rows
                } else {
                    active_indices.len()
                };
                match &values_in {
                    IngestValues::Final(partials) => {
                        accs.merge_partials(&vec![0; active_count], &active_indices, partials)?;
                    }
                    IngestValues::Raw { args, rank_args } => {
                        filtered::update_with(
                            accs,
                            active_count,
                            None,
                            &active_indices,
                            args,
                            *rank_args,
                        );
                    }
                }
            }
            DriverAggState::I64(adaptive) => {
                self.ingest_i64(
                    adaptive,
                    &eff_keys[0],
                    eff_active_n,
                    eff_active_indices,
                    eff_num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Utf8(adaptive) => {
                self.ingest_utf8(
                    adaptive,
                    &key_vecs[0],
                    active_n,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Row(adaptive) => {
                // A metered index may grow early only against its owner's live reservation.
                // Unmetered callers can use the batch scratch without charging a pool.
                let slot_charge = retained
                    .as_deref_mut()
                    .or_else(|| self.memory_pool.is_none().then_some(&mut transient));
                self.ingest_row(
                    adaptive,
                    key_vecs,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                    slot_charge,
                )?;
            }
            DriverAggState::Perfect(perfect) => {
                if perfect_prepacked {
                    perfect.commit_packed_slots();
                    values_in.update_accs(&mut perfect.accs, &perfect.gids_buf, &active_indices)?;
                } else if perfect
                    .try_probe_batch(key_vecs, &active_indices, batch.num_rows)
                    .is_ok()
                {
                    values_in.update_accs(&mut perfect.accs, &perfect.gids_buf, &active_indices)?;
                } else {
                    // Fallback if a recursive half-split ever encounters an out-of-range row.
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let DriverAggState::Perfect(prev) = std::mem::replace(state, placeholder)
                    else {
                        unreachable!()
                    };
                    let row_state = prev.into_row_state(self.memory_pool.as_deref())?;
                    *state = DriverAggState::Row(row_state);
                    let DriverAggState::Row(adaptive) = state else {
                        unreachable!()
                    };
                    let slot_charge = retained
                        .as_deref_mut()
                        .or_else(|| self.memory_pool.is_none().then_some(&mut transient));
                    self.ingest_row(
                        adaptive,
                        key_vecs,
                        &active_indices,
                        batch.num_rows,
                        &values_in,
                        slot_charge,
                    )?;
                }
            }
            DriverAggState::Radix(_) => {
                self.ingest_radix(
                    state,
                    eff_keys,
                    eff_active_indices,
                    eff_num_rows,
                    values_in,
                    retained,
                )?;
            }
        }

        Ok(())
    }

    /// Merges all driver states (directly when low-cardinality unpartitioned, or in parallel
    /// across partition morsels when any driver spilled) and emits output `RowVector` batches.
    pub fn finalize_parallel(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let t0 = Instant::now();
        let batches = self.finalize_batches(driver_states, num_drivers, batch_size)?;
        if crate::flow::is_active() {
            self.metrics
                .add_output_bytes(batches.iter().map(|b| b.decoded_bytes() as u64).sum());
        }
        self.metrics
            .add_rows_out(batches.iter().map(|b| b.num_rows as u64).sum());
        self.metrics.add_batches_out(batches.len() as u64);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(batches)
    }

    pub(super) fn finalize_batches(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finalize_with_sink(driver_states, num_drivers, batch_size, None)
    }

    pub(super) fn finalize_radix(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::memory_pool::MemoryPool>>,
        spill: Option<&super::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let params = shared::RadixFinalizeParams {
            pool,
            spill,
            stats: Some(&self.radix_finalize_stats),
            key_types: &self.key_types,
            specs: &self.agg_specs,
            radix_partitions: self.radix_partitions,
            num_drivers,
            sink,
            output_schema: &self.output_schema,
            mode: &self.mode,
            batch_size,
        };
        shared::finalize_radix(driver_states, &params)
    }

    pub(crate) fn finalize_with_sink(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finish_groups(
            driver_states,
            num_drivers,
            batch_size,
            sink,
            self.memory_pool.as_ref(),
            None,
        )
    }

    pub fn finish_groups(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<super::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::MemoryPool>>,
        spill: Option<&super::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        if self.group_exprs.is_empty() {
            let mut merged = ColumnarAccs::new(Arc::clone(&self.agg_specs));
            merged.push_group();
            for st in driver_states {
                let DriverAggState::Global { accs, .. } = st else {
                    unreachable!()
                };
                merged.merge_group_from(0, &accs, 0);
            }
            let cols = merged.emit_columns(0, 1, self.mode.clone())?;
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            if let Some(consume) = sink {
                return Ok(consume(batch)?.into_iter().collect());
            }
            return Ok(vec![batch]);
        }

        if driver_states.is_empty() {
            return Ok(vec![]);
        }

        // Fast O(num_groups) direct-index merge when all drivers stayed in compatible Perfect
        // hash states and no donor spilled; otherwise losslessly convert any Perfect states to
        // Row states before merging through the standard Radix / Adaptive finalizer.
        let mut driver_states = driver_states;
        if driver_states
            .iter()
            .any(|st| matches!(st, DriverAggState::Perfect(_)))
        {
            let all_perfect = driver_states
                .iter()
                .all(|st| matches!(st, DriverAggState::Perfect(_)));
            let no_spill = spill.is_none_or(|s| !s.has_spilled());
            if all_perfect && no_spill {
                let perfects: Vec<Box<super::perfect::PerfectAggState>> = driver_states
                    .into_iter()
                    .map(|st| match st {
                        DriverAggState::Perfect(p) => p,
                        _ => unreachable!(),
                    })
                    .collect();
                let mut iter = perfects.iter().filter(|p| p.has_groups());
                let compatible = match iter.next() {
                    None => true,
                    Some(first) => iter.all(|other| first.compatible_with(other)),
                };
                if compatible {
                    let mut non_empty: Vec<Box<super::perfect::PerfectAggState>> =
                        perfects.into_iter().filter(|p| p.has_groups()).collect();
                    if non_empty.is_empty() {
                        return Ok(vec![]);
                    }
                    let mut base = non_empty.swap_remove(0);
                    for other in non_empty {
                        let ok = base.merge_from(&other);
                        debug_assert!(ok);
                    }
                    let batches = base.emit_batches(&self.output_schema, &self.mode, batch_size)?;
                    if let Some(consume) = sink {
                        let mut out = Vec::new();
                        for b in batches {
                            if let Some(kept) = consume(b)? {
                                out.push(kept);
                            }
                        }
                        return Ok(out);
                    }
                    return Ok(batches);
                }
                // Incompatible dictionaries across drivers: reconstruct `driver_states` and
                // migrate losslessly to `Row`.
                driver_states = perfects.into_iter().map(DriverAggState::Perfect).collect();
            }
            let mut converted = Vec::with_capacity(driver_states.len());
            for st in driver_states {
                match st {
                    DriverAggState::Perfect(p) => {
                        let row = p.into_row_state(self.memory_pool.as_deref())?;
                        converted.push(DriverAggState::Row(row));
                    }
                    other => converted.push(other),
                }
            }
            driver_states = converted;
        }

        let out_batches = if driver_states
            .iter()
            .any(|st| matches!(st, DriverAggState::Radix(_)))
        {
            self.finalize_radix(driver_states, num_drivers, batch_size, sink, pool, spill)?
        } else {
            macro_rules! finalize_variant {
                ($variant:ident) => {
                    AdaptiveState::finalize_all(
                        driver_states
                            .into_iter()
                            .map(|st| match st {
                                DriverAggState::$variant(s) => s,
                                _ => unreachable!(),
                            })
                            .collect(),
                        self,
                        spill,
                        num_drivers,
                        batch_size,
                        sink,
                    )?
                };
            }
            match driver_states.first() {
                Some(DriverAggState::I64(_)) => finalize_variant!(I64),
                Some(DriverAggState::Utf8(_)) => finalize_variant!(Utf8),
                Some(DriverAggState::Row(_)) => finalize_variant!(Row),
                _ => unreachable!(),
            }
        };

        Ok(out_batches)
    }
}

fn flat_out_of_line_row_bytes(flat: &FlatVector, row: usize) -> usize {
    match flat {
        FlatVector::Utf8 { views, nulls, .. } => {
            if nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                return 0;
            }
            let len = views[row].len as usize;
            if len > StringView::INLINE_MAX { len } else { 0 }
        }
        FlatVector::Binary { views, nulls, .. } => {
            if nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                return 0;
            }
            let len = views[row].0.len as usize;
            if len > StringView::INLINE_MAX { len } else { 0 }
        }
        FlatVector::Variant { slices, nulls, .. } => {
            if nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                return 0;
            }
            let len = slices[row].len as usize;
            if len > StringView::INLINE_MAX { len } else { 0 }
        }
        _ => 0,
    }
}

fn col_varlen_row_bytes(col: &Vector, row: usize) -> usize {
    match col {
        Vector::Flat(flat) => flat_out_of_line_row_bytes(flat, row),
        Vector::Dictionary(dict) => {
            if dict.nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                return 0;
            }
            let idx = dict.indices[row] as usize;
            flat_out_of_line_row_bytes(&dict.values, idx)
        }
        Vector::Constant(c) => match c.value() {
            ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => s.len(),
            ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => b.len(),
            ScalarValue::Variant(v) if v.as_bytes().len() > StringView::INLINE_MAX => {
                v.as_bytes().len()
            }
            _ => 0,
        },
    }
}

/// O(1)-per-buffer conservative upper bound on variable-length key bytes in a batch,
/// used to skip per-row scanning and `SharedSlabs` locking when pool headroom is ample.
fn o1_varlen_key_upper_bound(
    key_vecs: &[Vector],
    key_types: &[DataType],
    active_n: usize,
) -> usize {
    if active_n == 0 {
        return 0;
    }
    let single_key = key_vecs.len() == 1;
    let mut total = 0usize;
    for (col, dt) in key_vecs.iter().zip(key_types) {
        if !matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant) {
            continue;
        }
        let col_bound = match col {
            Vector::Constant(_) => {
                let single = col_varlen_row_bytes(col, 0);
                if single_key {
                    single
                } else {
                    single.saturating_mul(active_n)
                }
            }
            Vector::Dictionary(_) if !single_key => {
                // Multi-column dictionary keys may copy a wide dictionary entry per active row.
                let mut dict_bytes = 0usize;
                col.visit_allocations(&mut |_, size| dict_bytes = dict_bytes.saturating_add(size));
                dict_bytes.saturating_mul(active_n)
            }
            _ => {
                let mut slab_bytes = 0usize;
                col.visit_allocations(&mut |_, size| slab_bytes = slab_bytes.saturating_add(size));
                slab_bytes
            }
        };
        total = total.saturating_add(col_bound);
    }
    total
}

/// Returns `(adoptable_utf8_bytes, private_copy_bytes)` across all variable-length key columns.
fn batch_varlen_key_bytes(
    key_vecs: &[Vector],
    key_types: &[DataType],
    batch: &RowVector,
) -> (usize, usize) {
    let active_n = batch.active_rows();
    if active_n == 0 {
        return (0, 0);
    }
    let single_key = key_vecs.len() == 1;
    let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
    let mut adoptable = 0usize;
    let mut private_copy = 0usize;
    for (col, dt) in key_vecs.iter().zip(key_types) {
        if !matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant) {
            continue;
        }
        let is_adoptable_utf8 =
            matches!(dt, DataType::Utf8) && matches!(col, Vector::Flat(FlatVector::Utf8 { .. }));
        let col_bytes = match col {
            Vector::Constant(_) => {
                let single = col_varlen_row_bytes(col, 0);
                if single_key {
                    single
                } else {
                    single.saturating_mul(active_n)
                }
            }
            Vector::Dictionary(dict) if single_key && dict.values.len() <= active_n => {
                let mut sum = 0usize;
                for i in 0..dict.values.len() {
                    sum = sum.saturating_add(flat_out_of_line_row_bytes(&dict.values, i));
                }
                sum
            }
            _ => {
                let mut sum = 0usize;
                match sparse {
                    Some(sel) => {
                        for row in sel.iter_selected() {
                            sum = sum.saturating_add(col_varlen_row_bytes(col, row));
                        }
                    }
                    None => {
                        for row in 0..batch.num_rows {
                            sum = sum.saturating_add(col_varlen_row_bytes(col, row));
                        }
                    }
                }
                sum
            }
        };
        if is_adoptable_utf8 {
            adoptable = adoptable.saturating_add(col_bytes);
        } else {
            private_copy = private_copy.saturating_add(col_bytes);
        }
    }
    (adoptable, private_copy)
}

fn exact_new_varlen_key_bytes(
    state: &DriverAggState,
    key_vecs: &[Vector],
    key_types: &[DataType],
    batch: &RowVector,
) -> usize {
    fn scan<K: super::table::GroupKeyStore>(
        adaptive: &AdaptiveState<K>,
        key_vecs: &[Vector],
        key_types: &[DataType],
        batch: &RowVector,
    ) -> usize {
        let tables = super::index_budget::tables(adaptive);
        let mask = tables.len().saturating_sub(1);
        let static_layout = tables.first().and_then(|t| t.keys.static_packed_layout());
        let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
        let mut seen_hashes = TableSet::default();
        let mut total = 0usize;
        let mut inspect_row = |row: usize| {
            let mut row_bytes = 0usize;
            for (col, dt) in key_vecs.iter().zip(key_types) {
                if matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant) {
                    row_bytes = row_bytes.saturating_add(col_varlen_row_bytes(col, row));
                }
            }
            if row_bytes == 0 {
                return;
            }
            if K::SEPARATE_NULL && key_vecs[0].is_null(row) {
                return;
            }
            let hash = match static_layout.as_ref() {
                Some(layout) => layout.hash_input_row(key_vecs, row),
                None => goose_function::hash_key_row(key_vecs, row),
            };
            if !seen_hashes.insert(hash) {
                return;
            }
            let part = if mask == 0 {
                0
            } else {
                ((hash >> 48) as usize) & mask
            };
            let table = &tables[part];
            if !table.contains_key(hash, |gid| table.keys.equals_input(gid, key_vecs, row)) {
                total = total.saturating_add(row_bytes);
            }
        };
        match sparse {
            Some(sel) => {
                for row in sel.iter_selected() {
                    inspect_row(row);
                }
            }
            None => {
                for row in 0..batch.num_rows {
                    inspect_row(row);
                }
            }
        }
        total
    }

    match state {
        DriverAggState::Utf8(s) => scan(s, key_vecs, key_types, batch),
        DriverAggState::Row(s) => scan(s, key_vecs, key_types, batch),
        _ => 0,
    }
}
