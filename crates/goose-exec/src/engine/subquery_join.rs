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

//! Engine orchestration for subquery joins (`LeftMark`, `LeftMarkIn`, `Single`),
//! including Grace-spill fallback and fused uncorrelated `NOT IN` membership filtering.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::execute_node_stream;
use crate::engine::execute_uncorrelated_single_build;
use crate::error::ExecError;
use crate::expr_compile::KeyPrograms;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join;
pub(crate) use crate::operators::not_in::Membership as NotInMembership;
use crate::operators::not_in::NotInBuildSpec;
use crate::operators::ordering::concat_batches;
use crate::operators::subquery_join;
use crate::operators::subquery_join::BuildDomainFacts;
use crate::operators::subquery_join::SubqueryJoinSpec;
use crate::planner::PhysicalPlan;
use crate::planner::cardinality::plan_base_rows;
use crate::planner::filter_lineage::FusedNotInPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::charge_batch;

/// Engine wiring for fusing a consumed, uncorrelated NOT IN mark into a probe-side selection.
pub(crate) struct NotInSpec<'a> {
    pub(crate) left: &'a PhysicalPlan,
    pub(crate) right: &'a PhysicalPlan,
    probe: usize,
    member: usize,
    schema: &'a Schema,
}

impl<'a> NotInSpec<'a> {
    pub(crate) fn new(plan: &'a PhysicalPlan) -> Option<Self> {
        let matched = FusedNotInPlan::match_plan(plan)?;
        Some(Self {
            left: matched.left,
            right: matched.right,
            probe: matched.probe,
            member: matched.member,
            schema: matched.schema,
        })
    }

    /// Rejects in-memory `NOT IN` fusion when a spill runtime is active under a bounded memory
    /// pool that cannot comfortably fit the membership build, allowing execution to fall through
    /// to `execute_subquery_join` Grace spill.
    pub(crate) fn admitted(&self, ctx: &ExecutionContext<'_>) -> bool {
        if ctx.spill_runtime.is_none() {
            return true;
        }
        let Some(pool) = ctx.memory_pool.as_ref() else {
            return true;
        };
        if !pool.is_bounded() {
            return true;
        }
        let row_bytes = self.right.schema().nominal_row_bytes().max(64);
        plan_base_rows(self.right, ctx.catalog).is_some_and(|rows| {
            (rows as usize).saturating_mul(row_bytes) <= pool.available_bytes() / 2
        })
    }

    pub(crate) fn build(
        self,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<NotInMembership, ExecError> {
        let (stream, right_profile) =
            execute_node_stream(self.right, &ctx.child(0).child(1), &mut None)?;
        let filter_metrics = OperatorMetrics::new_arc();
        ctx.register_operator(&filter_metrics);
        let metrics = OperatorMetrics::new_join();
        ctx.child(0).register_operator(&metrics);
        let ctx = &ctx.for_operator(&metrics);
        let start = ProfileStart::now();
        let (batch, _batch_charge) =
            collect_subquery_build(stream, Arc::new(self.right.schema()), None, &metrics, ctx)?;
        let global_facts = match self.right {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                ctx.exchange_membership_facts.get(exchange_id).copied()
            }
            _ => None,
        };
        let membership = NotInMembership::build_from_batch(NotInBuildSpec {
            batch: &batch,
            filter_metrics,
            member_slot: self.member,
            probe: self.probe,
            schema: Arc::new(self.schema.clone()),
            num_drivers: ctx.config.num_drivers,
            memory_pool: ctx.memory_pool.clone(),
            metrics: Arc::clone(&metrics),
            fast_paths: &ctx.config.fast_paths,
            right_profile,
            global_facts,
        })?;
        metrics.add_wall_ns(start.elapsed_ns());
        Ok(membership)
    }
}

fn subquery_key_vector_has_null(vec: &goose_vector::Vector) -> bool {
    match vec {
        goose_vector::Vector::Flat(f) => f.nulls().is_some_and(|bm| bm.count_ones() < f.len()),
        goose_vector::Vector::Constant(c) => c.len > 0 && c.value().is_null(),
        goose_vector::Vector::Dictionary(d) => {
            if d.nulls
                .as_ref()
                .is_some_and(|bm| bm.count_ones() < d.indices.len())
            {
                return true;
            }
            if let Some(vnulls) = d.values.nulls() {
                for (i, &idx) in d.indices.iter().enumerate() {
                    if d.nulls.as_ref().is_none_or(|bm| bm.is_set(i))
                        && !vnulls.is_set(idx as usize)
                    {
                        return true;
                    }
                }
            }
            false
        }
    }
}

struct SubqueryFactTracker<'a> {
    track_uncorrelated_mark_in: bool,
    key_col_index: Option<usize>,
    key_expr: Option<&'a Expr>,
    key_programs: Option<KeyPrograms>,
    total_rows: usize,
    saw_null_key: bool,
}

impl<'a> SubqueryFactTracker<'a> {
    fn new(
        join_type: JoinType,
        build_keys: &'a [Expr],
        right_schema: &Arc<Schema>,
        pool: Option<&Arc<MemoryPool>>,
    ) -> Self {
        let track_uncorrelated_mark_in = join_type == JoinType::LeftMarkIn && build_keys.len() == 1;
        let key_expr = track_uncorrelated_mark_in.then(|| &build_keys[0]);
        let key_col_index =
            key_expr.and_then(|e| crate::planner::filter_lineage::column_index(e, right_schema));
        let key_programs = key_expr
            .filter(|_| key_col_index.is_none())
            .map(|e| KeyPrograms::new(std::slice::from_ref(e), right_schema).with_pool(pool));
        Self {
            track_uncorrelated_mark_in,
            key_col_index,
            key_expr,
            key_programs,
            total_rows: 0,
            saw_null_key: false,
        }
    }

    fn observe_batch(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let active = batch.active_rows();
        if active == 0 {
            return Ok(());
        }
        self.total_rows = self.total_rows.saturating_add(active);
        if !self.track_uncorrelated_mark_in || self.saw_null_key {
            return Ok(());
        }
        let compact = batch.compact();
        if let Some(col_idx) = self.key_col_index {
            if let Some(col) = compact.columns.get(col_idx)
                && subquery_key_vector_has_null(col)
            {
                self.saw_null_key = true;
            }
        } else if let (Some(expr), Some(progs)) = (self.key_expr, &self.key_programs) {
            let key_vec = progs.eval_one(0, expr, &compact)?;
            if subquery_key_vector_has_null(&key_vec) {
                self.saw_null_key = true;
            }
        }
        Ok(())
    }

    fn finish(&self, global_facts: Option<BuildDomainFacts>) -> Option<BuildDomainFacts> {
        if !self.track_uncorrelated_mark_in {
            return None;
        }
        Some(global_facts.unwrap_or_else(|| {
            BuildDomainFacts::from_counts(self.total_rows == 0, self.saw_null_key)
        }))
    }
}

struct SpilledSubqueryBuild {
    build_readers: Vec<Option<Box<dyn goose_vector::SpillFileReader>>>,
    subquery_facts: Option<BuildDomainFacts>,
}

enum SubqueryBuildOutcome {
    InMemory(RowVector, MemoryReservation),
    Spilled(SpilledSubqueryBuild),
}

struct SubqueryBuildConfig<'a> {
    right_schema: Arc<Schema>,
    join_type: JoinType,
    build_keys: &'a [Expr],
    max_rows: Option<usize>,
    can_spill: bool,
    global_facts: Option<BuildDomainFacts>,
    metrics: &'a Arc<OperatorMetrics>,
}

fn adopt_or_charge_batch(
    batch: &RowVector,
    existing_charge: Option<MemoryReservation>,
    pool: &Option<Arc<MemoryPool>>,
    label: &'static str,
) -> exn::Result<MemoryReservation, ExecError> {
    let same_pool = existing_charge.as_ref().is_some_and(|c| {
        c.pool()
            .is_some_and(|p| pool.as_ref().is_some_and(|cur| p.same_budget(cur)))
    });
    if same_pool {
        Ok(existing_charge.expect("checked is_some"))
    } else {
        drop(existing_charge);
        charge_batch(batch, pool.clone(), label, None)
    }
}

fn collect_subquery_build(
    build: BatchStream,
    right_schema: Arc<Schema>,
    max_rows: Option<usize>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(RowVector, MemoryReservation), ExecError> {
    let cfg = SubqueryBuildConfig {
        right_schema,
        join_type: JoinType::LeftMark,
        build_keys: &[],
        max_rows,
        can_spill: false,
        global_facts: None,
        metrics,
    };
    match collect_subquery_build_or_spill(build, &cfg, ctx)? {
        SubqueryBuildOutcome::InMemory(batch, charge) => Ok((batch, charge)),
        SubqueryBuildOutcome::Spilled(_) => {
            unreachable!("collect_subquery_build disables spill")
        }
    }
}

fn spill_subquery_build_batches(
    buffered: Vec<RowVector>,
    remaining: Option<&BatchStream>,
    cfg: &SubqueryBuildConfig<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SpilledSubqueryBuild, ExecError> {
    let spill_rt = Arc::clone(
        ctx.spill_runtime
            .as_ref()
            .expect("can_spill requires SpillRuntime"),
    );
    let buffered_bytes: usize = buffered.iter().map(RowVector::approx_memory_bytes).sum();
    let num_parts = crate::primitives::radix_scatter::choose_level1_fanout(
        buffered_bytes,
        ctx.memory_pool.as_deref(),
        ctx.config.num_drivers,
    );
    let part_keys = hash_join::spill::grace_partition_keys(cfg.join_type, cfg.build_keys).to_vec();
    let writers = hash_join::spill::GracePartitionWriters::new(
        "grace_subquery_build",
        part_keys,
        spill_rt,
        Arc::clone(cfg.metrics),
        0,
        num_parts,
    )
    .with_memory_pool(ctx.memory_pool.clone())
    .with_drivers(ctx.config.num_drivers);

    let mut tracker = SubqueryFactTracker::new(
        cfg.join_type,
        cfg.build_keys,
        &cfg.right_schema,
        ctx.memory_pool.as_ref(),
    );
    let check = || ctx.check_cancelled();
    for batch in buffered {
        if batch.active_rows() == 0 {
            continue;
        }
        tracker.observe_batch(&batch)?;
        writers.write_batch_checking(batch, &check)?;
    }
    if let Some(stream) = remaining {
        while let Some((batch, existing_charge)) = stream.next_batch_preserving_charge(&check)? {
            drop(existing_charge);
            let rows = batch.active_rows();
            if rows == 0 {
                continue;
            }
            cfg.metrics.add_batches_in(1);
            cfg.metrics.add_rows_in(rows as u64);
            tracker.observe_batch(&batch)?;
            writers.write_batch_checking(batch, &check)?;
        }
    }
    let build_readers = writers.finish()?;
    let subquery_facts = tracker.finish(cfg.global_facts);
    Ok(SpilledSubqueryBuild {
        build_readers,
        subquery_facts,
    })
}

fn collect_subquery_build_or_spill(
    build: BatchStream,
    cfg: &SubqueryBuildConfig<'_>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SubqueryBuildOutcome, ExecError> {
    let mut batches = Vec::new();
    let mut charges = Vec::new();
    let mut collected = 0usize;
    let check = || ctx.check_cancelled();
    while let Some((mut batch, existing_charge)) = build.next_batch_preserving_charge(&check)? {
        let active = batch.active_rows();
        if active == 0 {
            continue;
        }
        if let Some(limit) = cfg.max_rows {
            let remaining = limit.saturating_sub(collected);
            if remaining == 0 {
                break;
            }
            if active > remaining {
                batch = batch.compact().slice(0, remaining);
            }
        }
        let rows = batch.active_rows();
        cfg.metrics.add_batches_in(1);
        cfg.metrics.add_rows_in(rows as u64);
        collected = collected.saturating_add(rows);
        match adopt_or_charge_batch(
            &batch,
            existing_charge,
            &ctx.memory_pool,
            "SubqueryJoinBuild",
        ) {
            Ok(charge) => {
                batches.push(batch);
                charges.push(charge);
            }
            Err(err) if cfg.can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                drop(charges);
                batches.push(batch);
                let spilled = spill_subquery_build_batches(batches, Some(&build), cfg, ctx)?;
                return Ok(SubqueryBuildOutcome::Spilled(spilled));
            }
            Err(err) => return Err(err),
        }
        if cfg.max_rows.is_some_and(|limit| collected >= limit) {
            break;
        }
    }
    let mut concat_charge = MemoryReservation::new(ctx.memory_pool.clone(), "SubqueryJoinConcat");
    if batches.len() > 1 {
        // Concatenation shares string payloads but allocates fresh flat columns.
        let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
        let bytes = cfg
            .right_schema
            .fields
            .iter()
            .map(|field| match field.data_type {
                DataType::Boolean => rows.div_ceil(8),
                DataType::Null => 0,
                DataType::Utf8 | DataType::Binary => {
                    rows.saturating_mul(size_of::<goose_vector::StringView>())
                }
                DataType::Variant => rows.saturating_mul(size_of::<goose_vector::VariantSlice>()),
                ref dtype => rows.saturating_mul(dtype.nominal_byte_width()),
            })
            .fold(0usize, usize::saturating_add);
        if let Err(err) = concat_charge.try_grow(bytes) {
            if cfg.can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                drop(charges);
                drop(concat_charge);
                let spilled = spill_subquery_build_batches(batches, None, cfg, ctx)?;
                return Ok(SubqueryBuildOutcome::Spilled(spilled));
            }
            return Err(err);
        }
    }
    let batch = concat_batches(
        Arc::clone(&cfg.right_schema),
        &batches,
        ctx.config.num_drivers,
    )?;
    match charge_batch(
        &batch,
        ctx.memory_pool.clone(),
        "SubqueryJoinBuild",
        Some(&mut concat_charge),
    ) {
        Ok(charge) => Ok(SubqueryBuildOutcome::InMemory(batch, charge)),
        Err(err) if cfg.can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
            drop(charges);
            drop(concat_charge);
            drop(batches);
            let spilled = spill_subquery_build_batches(vec![batch], None, cfg, ctx)?;
            Ok(SubqueryBuildOutcome::Spilled(spilled))
        }
        Err(err) => Err(err),
    }
}

struct GraceSubqueryPlan {
    left_schema: Arc<Schema>,
    right_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    join_type: JoinType,
    probe_keys: Vec<Expr>,
    build_keys: Vec<Expr>,
    null_equals_null: Vec<bool>,
    filter: Option<Expr>,
    output_projection: Option<(Vec<usize>, Vec<usize>)>,
    metrics: Arc<OperatorMetrics>,
    lp: ExecutionProfileNode,
    rp: ExecutionProfileNode,
}

fn execute_subquery_grace_spill(
    initial_probe: Vec<RowVector>,
    probe: BatchStream,
    spilled: SpilledSubqueryBuild,
    prior_output: Option<SpillableBatchBuffer>,
    plan: GraceSubqueryPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let spill_rt = Arc::clone(
        ctx.spill_runtime
            .as_ref()
            .expect("Grace subquery spill requires SpillRuntime"),
    );
    let probe_part_keys =
        hash_join::spill::grace_partition_keys(plan.join_type, &plan.probe_keys).to_vec();
    let probe_writers = hash_join::spill::GracePartitionWriters::new(
        "grace_subquery_probe",
        probe_part_keys,
        Arc::clone(&spill_rt),
        Arc::clone(&plan.metrics),
        0,
        spilled.build_readers.len(),
    )
    .with_memory_pool(ctx.memory_pool.clone())
    .with_drivers(ctx.config.num_drivers);

    let check = || ctx.check_cancelled();
    for batch in initial_probe {
        if batch.active_rows() == 0 {
            continue;
        }
        probe_writers.write_batch_checking(batch, &check)?;
    }
    while let Some((batch, existing_charge)) = probe.next_batch_preserving_charge(&check)? {
        drop(existing_charge);
        let rows = batch.active_rows();
        if rows == 0 {
            continue;
        }
        plan.metrics.add_batches_in(1);
        plan.metrics.add_rows_in(rows as u64);
        probe_writers.write_batch_checking(batch, &check)?;
    }
    let probe_readers = probe_writers.finish()?;

    let partitions: Vec<_> = spilled
        .build_readers
        .into_iter()
        .zip(probe_readers)
        .filter(|(b, p)| b.is_some() || p.is_some())
        .collect();
    let join_type = plan.join_type;
    let grace = hash_join::spill::GraceSource {
        partitions: Vec::new(),
        join_type,
        probe_schema: plan.left_schema,
        build_schema: plan.right_schema,
        output_schema: plan.output_schema,
        probe_keys: plan.probe_keys.into(),
        build_keys: plan.build_keys.into(),
        null_equals_null: plan.null_equals_null,
        residual_filter: plan.filter,
        output_projection: plan.output_projection,
        subquery_facts: spilled.subquery_facts,
        metrics: Arc::clone(&plan.metrics),
        spill_runtime: spill_rt,
    };
    let part_ctx = hash_join::spill::GracePartitionContext {
        batch_size: ctx.config.batch_size,
        num_drivers: ctx.config.num_drivers,
        memory_pool: ctx.memory_pool.clone(),
        cancelled: ctx.effective_cancelled(),
        parent_cancelled: ctx.parent_cancelled,
        fast_paths: &ctx.config.fast_paths,
    };
    let mut output = prior_output.unwrap_or_else(|| {
        SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&plan.metrics),
            "SubqueryJoinOutput",
        )
    });
    let mut emit = |batch: RowVector| -> exn::Result<(), ExecError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        output.extend(vec![batch])
    };
    for partition in partitions {
        let _ = grace.push_partition(partition, &part_ctx, false, &mut emit)?;
    }
    let result = output.finish()?;
    Ok((
        result,
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: plan.metrics.join_id,
                ..Default::default()
            },
            operator: format!("{join_type} (grace-spill)"),
            metrics: plan.metrics.snapshot(),
            children: vec![plan.lp, plan.rp],
        },
    ))
}

fn flush_subquery_output_for_grace(
    output: SpillableBatchBuffer,
    prior_batches_out: u64,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SpillableBatchBuffer, ExecError> {
    if prior_batches_out == 0 || output.is_spilling() {
        return Ok(output);
    }
    // Spill already-emitted in-memory probe batches to disk before Grace partitioning so they
    // do not pin `MemoryPool` headroom during build/probe spill writers.
    let prior_stream = output.finish()?;
    let mut spilled = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(metrics),
        "SubqueryJoinOutput",
    )
    .spill_output(true);
    let check = || ctx.check_cancelled();
    while let Some((batch, charge)) = prior_stream.next_batch_preserving_charge(&check)? {
        drop(charge);
        spilled.push(batch)?;
    }
    Ok(spilled)
}

pub(crate) fn execute_subquery_join(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        output_projection,
        schema,
        ..
    } = plan
    else {
        unreachable!()
    };
    let (mut probe, lp) = execute_node_stream(left, &ctx.child(0), sink_summary)?;
    if crate::engine::pipeline::decompose::should_short_circuit_empty_join_side(
        *join_type,
        crate::planner::guards::JoinEmptySide::Left,
        right,
        &mut probe,
        ctx,
    )? {
        let metrics = OperatorMetrics::new_join();
        ctx.register_operator(&metrics);
        return Ok((
            BatchStream::default(),
            ExecutionProfileNode {
                kind: Kind::HashJoin,
                rf_meta: RfMeta {
                    join_id: metrics.join_id,
                    ..Default::default()
                },
                operator: format!("HashJoinExec ({join_type})"),
                metrics: metrics.snapshot(),
                children: vec![lp],
            },
        ));
    }
    let uncorrelated_single = *join_type == JoinType::Single && on.is_empty() && filter.is_none();
    let (build, rp) = if uncorrelated_single {
        execute_uncorrelated_single_build(right, &ctx.child(1), sink_summary)?
    } else {
        execute_node_stream(right, &ctx.child(1), sink_summary)?
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let start = ProfileStart::now();
    let left_schema = Arc::new(left.schema());
    let right_schema = Arc::new(right.schema());
    let (probe_keys, build_keys): (Vec<Expr>, Vec<Expr>) = on.iter().cloned().unzip();
    let global_facts = crate::planner::can_partition_uncorrelated_mark_in(
        *join_type,
        on,
        filter.as_ref(),
        null_equals_null,
    )
    .then(|| match right.as_ref() {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            ctx.exchange_membership_facts.get(exchange_id).copied()
        }
        _ => None,
    })
    .flatten();
    let can_spill = !uncorrelated_single
        && ctx.spill_runtime.is_some()
        && hash_join::spill::can_grace_spill(
            *join_type,
            on,
            filter.as_ref(),
            &left_schema,
            &right_schema,
            &probe_keys,
            &build_keys,
        );
    let build_cfg = SubqueryBuildConfig {
        right_schema: Arc::clone(&right_schema),
        join_type: *join_type,
        build_keys: &build_keys,
        max_rows: uncorrelated_single.then_some(2),
        can_spill,
        global_facts,
        metrics: &metrics,
    };
    let make_grace_plan = |lp, rp| GraceSubqueryPlan {
        left_schema: Arc::clone(&left_schema),
        right_schema: Arc::clone(&right_schema),
        output_schema: Arc::new(schema.clone()),
        join_type: *join_type,
        probe_keys: probe_keys.clone(),
        build_keys: build_keys.clone(),
        null_equals_null: null_equals_null.clone(),
        filter: filter.clone(),
        output_projection: output_projection.clone(),
        metrics: Arc::clone(&metrics),
        lp,
        rp,
    };

    let (build, build_charge) = match collect_subquery_build_or_spill(build, &build_cfg, ctx)? {
        SubqueryBuildOutcome::InMemory(batch, charge) => (batch, charge),
        SubqueryBuildOutcome::Spilled(spilled) => {
            return execute_subquery_grace_spill(
                Vec::new(),
                probe,
                spilled,
                None,
                make_grace_plan(lp, rp),
                ctx,
            );
        }
    };
    let spill_build_and_fallback = |build: RowVector,
                                    initial_probe: Vec<RowVector>,
                                    probe: BatchStream,
                                    prior_output: Option<SpillableBatchBuffer>,
                                    prior_counts: Option<(u64, u64)>,
                                    lp,
                                    rp| {
        let prior_output = prior_output
            .map(|out| {
                let (pb, pr) = prior_counts.unwrap_or((0, 0));
                let flushed = flush_subquery_output_for_grace(out, pb, &metrics, ctx)?;
                if pb > 0 {
                    metrics.add_batches_out(pb);
                    metrics.add_rows_out(pr);
                }
                Ok::<_, exn::Exn<ExecError>>(flushed)
            })
            .transpose()?;
        let spilled = spill_subquery_build_batches(vec![build], None, &build_cfg, ctx)?;
        execute_subquery_grace_spill(
            initial_probe,
            probe,
            spilled,
            prior_output,
            make_grace_plan(lp, rp),
            ctx,
        )
    };

    let join = match subquery_join::SubqueryJoin::build(SubqueryJoinSpec {
        left: &left_schema,
        right: &build,
        kind: *join_type,
        on,
        null_equals_null,
        residual: filter.as_ref(),
        schema: Arc::new(schema.clone()),
        drivers: ctx.config.num_drivers,
        batch_size: ctx.config.batch_size,
        memory: ctx.memory_pool.clone(),
        fast_paths: &ctx.config.fast_paths,
        global_facts,
    }) {
        Ok(join) => join,
        Err(err)
            if can_spill
                && matches!(
                    err.code,
                    goose_ir::ErrorCode::MemoryLimitExceeded | goose_ir::ErrorCode::Overflow
                ) =>
        {
            drop(build_charge);
            return spill_build_and_fallback(build, Vec::new(), probe, None, None, lp, rp);
        }
        Err(err) => return Err(err),
    };
    let mut output = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "SubqueryJoinOutput",
    );
    let mut prior_batches_out = 0u64;
    let mut prior_rows_out = 0u64;
    loop {
        let mut batches = Vec::new();
        let mut charges = Vec::new();
        let mut probe_oom = false;
        for _ in 0..ctx.config.num_drivers.max(1) {
            let Some((batch, existing_charge)) =
                probe.next_batch_preserving_charge(&|| ctx.check_cancelled())?
            else {
                break;
            };
            metrics.add_batches_in(1);
            metrics.add_rows_in(batch.active_rows() as u64);
            match adopt_or_charge_batch(
                &batch,
                existing_charge,
                &ctx.memory_pool,
                "SubqueryJoinProbe",
            ) {
                Ok(charge) => {
                    batches.push(batch);
                    charges.push(charge);
                }
                Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    batches.push(batch);
                    probe_oom = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        if probe_oom {
            drop(charges);
            drop(join);
            drop(build_charge);
            return spill_build_and_fallback(
                build,
                batches,
                probe,
                Some(output),
                Some((prior_batches_out, prior_rows_out)),
                lp,
                rp,
            );
        }
        if batches.is_empty() {
            break;
        }
        match join.probe(&batches) {
            Ok(out) => {
                for b in &out {
                    if b.active_rows() > 0 {
                        prior_batches_out += 1;
                        prior_rows_out += b.active_rows() as u64;
                    }
                }
                output.extend(out)?;
            }
            Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                drop(charges);
                drop(join);
                drop(build_charge);
                return spill_build_and_fallback(
                    build,
                    batches,
                    probe,
                    Some(output),
                    Some((prior_batches_out, prior_rows_out)),
                    lp,
                    rp,
                );
            }
            Err(err) => return Err(err),
        }
    }
    let result = output.finish()?;
    metrics.add_batches_out(result.num_batches() as u64);
    metrics.add_rows_out(result.num_rows() as u64);
    metrics.add_wall_ns(start.elapsed_ns());
    Ok((
        result,
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: metrics.join_id,
                ..Default::default()
            },
            operator: join_type.to_string(),
            metrics: metrics.snapshot(),
            children: vec![lp, rp],
        },
    ))
}
