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

mod finalize;
mod ingest;

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;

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

use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_expr;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::partition_batch;
use crate::operators::hash_agg::adaptive::AdaptiveState;
use crate::operators::hash_agg::adaptive::DriverAggState;
use crate::operators::hash_agg::adaptive::TARGET_LOCAL_L2_BYTES;
use crate::operators::hash_agg::filtered;
use crate::operators::hash_agg::numeric::wide_decimal::DECIMAL_LIMBS_BYTES;
use crate::operators::hash_agg::shared;
use crate::operators::hash_agg::slot::AggSlot;
use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::ColumnarAccs;
use crate::operators::hash_agg::slot::HashAggMode;
use crate::primitives::radix_scatter::group_partition;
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

pub(crate) fn agg_entry_bytes(spec: &AggSpec) -> usize {
    if spec.distinct {
        return 64;
    }
    match spec.func {
        AggFunc::Count => 8,
        AggFunc::Sum if spec.wide_decimal_sum => DECIMAL_LIMBS_BYTES,
        AggFunc::Sum => match spec.output_type {
            DataType::Float32 | DataType::Float64 => 9,
            _ => 17,
        },
        AggFunc::Avg if matches!(spec.input_type, DataType::Decimal(..)) => DECIMAL_LIMBS_BYTES,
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
pub(crate) fn est_table_logical_entry_bytes(
    key_types: &[DataType],
    agg_specs: &[AggSpec],
) -> usize {
    let accs: usize = agg_specs.iter().map(agg_entry_bytes).sum();
    if key_types.len() == 1 && crate::operators::hash_agg::table::integral_group_key(&key_types[0])
    {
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
pub(crate) const DEFAULT_RADIX_MIN_UNIQUE_RATIO: f64 = 0.75;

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

pub(crate) const DEFAULT_RADIX_FAST_ROWS: usize = 1_024;
pub(crate) const DEFAULT_RADIX_FAST_UNIQUE_RATIO: f64 = 0.95;

const MAX_RADIX_DECISION_ROWS: usize = 1_048_576;

pub(crate) fn resolve_radix_decision_thresholds(
    host: &goose_ir::GlobalContext,
) -> (usize, f64, f64) {
    let min_rows = host
        .env_var("GOOSE_HASH_AGG_RADIX_MIN_ROWS")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_MIN_RADIX_DECISION_ROWS)
        .min(MAX_RADIX_DECISION_ROWS);
    let min_unique = host
        .env_var("GOOSE_HASH_AGG_RADIX_MIN_UNIQUE")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| v.is_finite())
        .unwrap_or(DEFAULT_RADIX_MIN_UNIQUE_RATIO)
        .clamp(0.0, 1.0);
    let fast_unique = host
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

pub(crate) fn should_use_radix_scatter_with_threshold(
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

/// A resident donor has already evaluated its arguments. Only its unpacked
/// keys participate in admission. The source groups remain live until commit.
#[derive(Clone, Copy)]
pub(crate) enum IngestSource<'a> {
    Rows,
    Partial,
    Groups {
        accs: &'a ColumnarAccs,
        first: usize,
    },
}

impl IngestSource<'_> {
    fn final_stage(self) -> bool {
        !matches!(self, Self::Rows)
    }

    fn offset(self, offset: usize) -> Self {
        match self {
            Self::Groups { accs, first } => Self::Groups {
                accs,
                first: first + offset,
            },
            other => other,
        }
    }
}

pub(crate) enum IngestValues<'a> {
    Groups {
        accs: &'a ColumnarAccs,
        first: usize,
    },
    Final(Cow<'a, [Vector]>),
    Raw {
        args: Vec<filtered::Argument>,
        /// Whether ARG_MIN / ARG_MAX may allocate their reserved ranking scratch.
        rank_args: bool,
    },
}

impl<'a> IngestValues<'a> {
    /// Partial decoders accept both flat and constant vectors. Dictionary
    /// indices have to be resolved before a decoder can read a physical row.
    fn partials(columns: &'a [Vector]) -> exn::Result<Self, ExecError> {
        let mut values = Cow::Borrowed(columns);
        for (i, column) in columns.iter().enumerate() {
            if let Vector::Dictionary(_) = column {
                let flat = column.try_to_flat().map_err(ExecError::from_vector)?;
                values.to_mut()[i] = Vector::Flat(flat);
            }
        }
        Ok(Self::Final(values))
    }

    pub(crate) fn update_accs(
        &self,
        accs: &mut ColumnarAccs,
        gids: &[u32],
        rows: &[usize],
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Groups { accs: src, first } => accs.merge_resident(gids, rows, src, *first),
            Self::Final(partials) => accs.merge_partials(gids, rows, partials),
            Self::Raw { args, rank_args } => {
                filtered::update_with(accs, gids.len(), Some(gids), rows, args, *rank_args);
                Ok(())
            }
        }
    }
}

/// Configuration for multi-driver lock-free radix staging when enabled on `HashAggExec`.
#[derive(Clone)]
pub(crate) struct RadixConfig {
    pub(crate) keep_for_spill: bool,
    pub(crate) partitions: usize,
    pub(crate) stage_row_bytes: usize,
    pub(crate) min_decision_rows: usize,
    pub(crate) min_unique_ratio: f64,
    pub(crate) fast_unique_ratio: f64,
    pub(crate) probe_budget: usize,
    pub(crate) arg_types: Vec<Option<DataType>>,
}

/// Configuration and runtime usage flag for small-domain perfect-hash aggregation.
#[derive(Clone)]
pub(crate) struct PerfectConfig {
    pub(crate) domain: Option<crate::operators::hash_agg::perfect::PerfectDomainSpec>,
    pub(crate) int_bounds: Option<Vec<Option<(i128, i128)>>>,
    pub(crate) allow_dynamic_dict: bool,
    pub(crate) used: Arc<std::sync::atomic::AtomicBool>,
}

impl Default for PerfectConfig {
    fn default() -> Self {
        Self {
            domain: None,
            int_bounds: None,
            allow_dynamic_dict: false,
            used: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }
}

/// Shared coordinator for adaptive morsel-driven local & partitioned HashAggregation.
#[derive(Clone)]
pub struct HashAggExec {
    pub(crate) memory_pool: Option<Arc<crate::memory_pool::MemoryPool>>,
    pub(crate) radix: Option<RadixConfig>,
    pub(crate) configured_drivers: usize,
    pub(crate) radix_finalize_stats: Arc<shared::RadixFinalizeStats>,
    pub(crate) local_spill_threshold: usize,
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
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) fast_paths: FastPathSwitches,
    pub(crate) perfect: PerfectConfig,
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

pub(crate) struct AdmitFlags<'a> {
    pub(crate) source: IngestSource<'a>,
    pub(crate) perfect_prepacked: bool,
    pub(crate) precomputed_active_indices: Option<Vec<usize>>,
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
        if let Some(host) = pool.and_then(|p| p.host()) {
            self.host = Arc::clone(host);
        }
        self.memory_pool = pool.filter(|p| p.is_bounded()).cloned();
        self
    }

    pub(crate) fn with_fast_paths(mut self, fast_paths: &FastPathSwitches) -> Self {
        self.fast_paths = fast_paths.clone();
        self
    }

    pub(crate) fn memory_limit(&self) -> Option<usize> {
        self.memory_pool.as_ref().map(|pool| pool.limit_bytes())
    }

    pub(crate) fn check_payloads(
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
            radix: None,
            configured_drivers: 1,
            radix_finalize_stats: Arc::new(shared::RadixFinalizeStats::default()),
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
            host: crate::memory_pool::MemoryPool::resolve_host(None),
            fast_paths: FastPathSwitches::default(),
            perfect: PerfectConfig::default(),
        })
    }

    /// Configures multi-column small-domain perfect-hash aggregation (`domain_size <= 65,536`).
    pub(crate) fn set_perfect_domain(
        &mut self,
        static_domain: Option<crate::operators::hash_agg::perfect::PerfectDomainSpec>,
        int_bounds: Option<Vec<Option<(i128, i128)>>>,
        allow_dynamic_dict: bool,
    ) {
        self.perfect.domain = static_domain;
        self.perfect.int_bounds = int_bounds;
        self.perfect.allow_dynamic_dict = allow_dynamic_dict;
    }

    pub(crate) fn used_perfect_hash(&self) -> bool {
        self.perfect.used.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Partial frames already carry the grouping expressions in their
    /// leading columns. Positional inputs obey the same layout.
    fn ingest_keys<'a>(
        &self,
        batch: &'a RowVector,
        final_stage: bool,
    ) -> exn::Result<Cow<'a, [Vector]>, ExecError> {
        let keys = if final_stage || self.positional_groups {
            Cow::Borrowed(
                batch
                    .columns
                    .get(..self.group_exprs.len())
                    .ok_or_else(|| ExecError::internal("Missing positional aggregate key"))?,
            )
        } else {
            Cow::Owned(self.eval_group_exprs(batch)?)
        };
        self.check_payloads(&keys, batch, "group key")?;
        Ok(keys)
    }

    /// Evaluates group keys and aggregate inputs for streaming operators like `OrderedAgg`.
    pub(crate) fn prepare_ingest_values<'a>(
        &self,
        batch: &'a RowVector,
        final_stage: bool,
    ) -> exn::Result<(Cow<'a, [Vector]>, IngestValues<'a>), ExecError> {
        let key_vecs = self.ingest_keys(batch, final_stage)?;
        let values_in = if final_stage {
            IngestValues::partials(&batch.columns[key_vecs.len()..])?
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
        self.configured_drivers = num_drivers;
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
        let arg_types = shared::compute_arg_types(
            &self.agg_specs,
            final_stage,
            input_schema,
            self.group_exprs.len(),
        );
        let stage_row_bytes = est_radix_stage_row_bytes(&self.key_types, &arg_types);
        let partitions =
            shared::compute_radix_partitions(num_drivers, stage_row_bytes, memory_limit_bytes);
        let (min_decision_rows, min_unique_ratio, fast_unique_ratio) =
            resolve_radix_decision_thresholds(&self.host);
        let probe_budget = memory_limit_bytes
            .filter(|&l| l < usize::MAX)
            .map_or(usize::MAX, |l| (l / (num_drivers.max(1) * 8)).max(1));
        self.radix = Some(RadixConfig {
            keep_for_spill: spill_available && self.memory_pool.is_some(),
            partitions,
            stage_row_bytes,
            min_decision_rows,
            min_unique_ratio,
            fast_unique_ratio,
            probe_budget,
            arg_types,
        });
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
                .is_some_and(crate::operators::hash_agg::table::integral_group_key)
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
        self.radix.is_some()
    }

    /// Returns whether this `HashAggExec` has a statically certified multi-column small-domain
    /// direct-indexed perfect hash layout (`domain_size <= 65,536`) or dynamic dictionary-key
    /// perfect-hash detection enabled.
    pub(crate) fn allows_perfect_hash(&self) -> bool {
        self.perfect.domain.is_some() || self.perfect.allow_dynamic_dict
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
        let Some(radix) = &self.radix else {
            return;
        };
        let partitions = self.rollup_partition_count(radix, rows, workers);
        self.num_partitions = self.num_partitions.min(partitions);
        if partitions > 1 {
            self.radix.as_mut().unwrap().partitions = partitions;
        } else {
            self.radix = None;
        }
    }

    fn rollup_partition_count(&self, radix: &RadixConfig, rows: usize, workers: usize) -> usize {
        // A full partition amortizes scattering pieces and merging driver tables.
        const TARGET_ROWS: usize = 16_384;
        // Concurrent tables also need room for rehashing and output. Retain the
        // existing fanout ceiling, which accounts for the cost of bucket metadata.
        let rows_per_partition = self.memory_pool.as_ref().map_or(TARGET_ROWS, |pool| {
            let workspace = pool.available_bytes() / workers.max(1) / 2;
            (workspace / self.est_entry_bytes.max(radix.stage_row_bytes).max(1))
                .clamp(1, TARGET_ROWS)
        });
        rows.div_ceil(rows_per_partition)
            .clamp(1, radix.partitions)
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
                dt if crate::operators::hash_agg::table::integral_group_key(dt) => {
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
        if allow_perfect && let Some(spec) = &self.perfect.domain {
            self.perfect
                .used
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let bound_dicts = vec![None; spec.cols.len()];
            return DriverAggState::Perfect(Box::new(
                crate::operators::hash_agg::perfect::PerfectAggState::new(
                    spec.clone(),
                    bound_dicts,
                    Arc::clone(&self.agg_specs),
                ),
            ));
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
        debug_assert!(self.radix.is_none() && self.can_streaming_partial_flush());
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

    pub(crate) fn partial_key_fields(&self) -> impl Iterator<Item = Field> {
        self.key_types
            .iter()
            .enumerate()
            .map(|(i, dt)| Field::new(format!("__g{i}"), dt.clone(), true))
    }

    /// Schema of intermediate partial-state batches spilled to disk and re-ingested in Phase 2.
    pub fn partial_state_schema(&self) -> Arc<Schema> {
        let mut fields = Vec::with_capacity(self.key_types.len() + self.agg_specs.len() * 3);
        fields.extend(self.partial_key_fields());
        for (ai, spec) in self.agg_specs.iter().enumerate() {
            fields.extend(spec.partial_fields(ai));
        }
        Arc::new(Schema::new(fields))
    }
}

pub(crate) fn flat_out_of_line_row_bytes(flat: &FlatVector, row: usize) -> usize {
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

pub(crate) fn col_varlen_row_bytes(col: &Vector, row: usize) -> usize {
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
pub(crate) fn o1_varlen_key_upper_bound(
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
pub(crate) fn batch_varlen_key_bytes(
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

pub(crate) fn exact_new_varlen_key_bytes(
    state: &DriverAggState,
    key_vecs: &[Vector],
    key_types: &[DataType],
    batch: &RowVector,
) -> usize {
    fn scan<K: crate::operators::hash_agg::table::GroupKeyStore>(
        adaptive: &AdaptiveState<K>,
        key_vecs: &[Vector],
        key_types: &[DataType],
        batch: &RowVector,
    ) -> usize {
        let tables = crate::operators::hash_agg::index_budget::tables(adaptive);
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
            let part = group_partition(hash, tables.len());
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
