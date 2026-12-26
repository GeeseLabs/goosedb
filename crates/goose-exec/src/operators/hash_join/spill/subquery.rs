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

//! Spilled LeftMark / LeftMarkIn / Single subquery partition join execution.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::Vector;

use super::super::NULL_ROW_SENTINEL;
use super::super::assemble::projected_batch;
use super::super::assemble::take_with_null_sentinel;
use super::super::lookup::Lookup;
use super::super::lookup::equal_value;
use super::check_cancelled;
use super::partition::RepartitionInput;
use super::partition::pack_build_chunk;
/// Fallback input bytes packed into one chunked-join table when neither a memory pool nor host
/// memory capacity is available.
use super::partition::repartition_partition_with_facts;
use super::partition::sample_build_skew;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::KeyPrograms;
use crate::operators::hash_join::spill::Emit;
use crate::operators::hash_join::spill::GraceJoinParams;
use crate::operators::hash_join::spill::JoinPartition;
use crate::operators::hash_join::spill::ensure_subquery_spill_supported;
use crate::operators::hash_join::spill::grace_partition_keys;
use crate::operators::hash_join::spill::partition_scratch;
use crate::operators::hash_join::spill::unpooled_chunk_bytes;
use crate::operators::subquery_join::BuildDomainFacts;
use crate::operators::subquery_join::ResidualProjection;
use crate::primitives::radix_scatter::SkewDecision;

fn single_scalar_type(params: &GraceJoinParams<'_>) -> exn::Result<DataType, ExecError> {
    params
        .output_schema
        .fields
        .last()
        .map(|f| f.data_type.clone())
        .ok_or_else(|| exn::Exn::new(ExecError::internal("Missing Single join output column")))
}

fn emit_subquery_batch(
    probe: &RowVector,
    trailing: Vector,
    params: &GraceJoinParams<'_>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let n = probe.num_rows;
    if n == 0 {
        return Ok(());
    }
    let batch = if let Some(proj) = params.output_projection.as_ref() {
        projected_batch(
            &params.output_schema,
            n,
            Some(proj),
            params.probe_schema.len(),
            Some(1),
            |i| probe.columns[i].clone(),
            |_| trailing.clone(),
        )?
    } else {
        let mut cols = Vec::with_capacity(probe.columns.len() + 1);
        cols.extend(probe.columns.iter().cloned());
        cols.push(trailing);
        RowVector::new_with_rows(Arc::clone(&params.output_schema), cols, n)
            .map_err(ExecError::from_vector)?
    };
    params.metrics.add_rows_out(n as u64);
    params.metrics.add_batches_out(1);
    out(batch)
}

fn build_mark_vector(matched: &[bool], unknown: Option<&[bool]>) -> Vector {
    let n = matched.len();
    match unknown {
        None => Vector::Flat(FlatVector::Boolean {
            values: Bitmap::from_bools(matched),
            nulls: None,
        }),
        Some(unk) => {
            let mut vals = MutableBitmap::with_capacity(n);
            let mut nulls = MutableBitmap::with_capacity(n);
            let mut any_null = false;
            for i in 0..n {
                if matched[i] {
                    vals.push(true);
                    nulls.push(true);
                } else if unk[i] {
                    vals.push(false);
                    nulls.push(false);
                    any_null = true;
                } else {
                    vals.push(false);
                    nulls.push(true);
                }
            }
            Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls: any_null.then(|| nulls.freeze()),
            })
        }
    }
}

fn emit_subquery_empty_build(
    probe_reader: Box<dyn SpillFileReader>,
    params: &GraceJoinParams<'_>,
    facts: Option<BuildDomainFacts>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    let t0 = goose_ir::GlobalContext::current().monotonic_ns();
    let uncorrelated_in = params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
    let probe_programs =
        uncorrelated_in.then(|| KeyPrograms::new(&params.probe_keys, &params.probe_schema));
    let scalar_dt = (params.join_type == JoinType::Single)
        .then(|| single_scalar_type(params))
        .transpose()?;
    params.read_batches(probe_reader.as_ref(), 0, |raw_probe| {
        let p = raw_probe.compact();
        let n = p.num_rows;
        if n == 0 {
            return Ok(());
        }
        params.metrics.add_rows_in(n as u64);
        let trailing = match params.join_type {
            JoinType::LeftMark => Vector::new_constant(ScalarValue::Boolean(false), n),
            JoinType::Single => {
                Vector::new_null(scalar_dt.clone().expect("scalar type checked"), n)
            }
            JoinType::LeftMarkIn => {
                if !uncorrelated_in || facts.is_none_or(BuildDomainFacts::is_empty) {
                    Vector::new_constant(ScalarValue::Boolean(false), n)
                } else if facts.is_some_and(BuildDomainFacts::has_null) {
                    Vector::new_null(DataType::Boolean, n)
                } else {
                    let key_vecs = probe_programs
                        .as_ref()
                        .expect("probe programs compiled")
                        .eval(&params.probe_keys, &p)?;
                    let flat = key_vecs[0].to_flat();
                    let matched = vec![false; n];
                    let unknown: Vec<bool> = (0..n).map(|r| flat.is_null(r)).collect();
                    build_mark_vector(&matched, Some(&unknown))
                }
            }
            _ => unreachable!(),
        };
        emit_subquery_batch(&p, trailing, params, out)
    })?;
    params.metrics.add_wall_ns(
        goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(t0),
    );
    Ok(())
}

struct SubqueryPartitionTable<'a> {
    build: RowVector,
    build_keys_flat: Vec<FlatVector>,
    domain_len: usize,
    lookup: Lookup,
    local_build_has_null: bool,
    residual: Option<ResidualProjection<'a>>,
    _charge: MemoryReservation,
}

struct SubqueryProbeOut<'a> {
    matched: &'a mut [bool],
    unknown: Option<&'a mut [bool]>,
    chunk_single_ids: Option<&'a mut [u32]>,
}

impl<'a> SubqueryPartitionTable<'a> {
    fn build(
        batches: Vec<RowVector>,
        params: &'a GraceJoinParams<'a>,
        load_res: &mut MemoryReservation,
    ) -> exn::Result<Self, ExecError> {
        ensure_subquery_spill_supported(params)?;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryBuild");
        let build = match batches.len() {
            0 => RowVector::empty(Arc::clone(&params.build_schema)),
            1 => batches.into_iter().next().unwrap().compact(),
            _ => {
                let compact: Vec<RowVector> = batches.into_iter().map(|b| b.compact()).collect();
                let est = crate::memory_pool::estimate_batches_bytes(&compact);
                charge.try_grow(est)?;
                RowVector::concat(Arc::clone(&params.build_schema), &compact)
                    .map_err(ExecError::from_vector)?
            }
        };
        let build_bytes = build.approx_memory_bytes();
        load_res.clear();
        charge.try_resize(build_bytes)?;

        let build_programs = KeyPrograms::new(&params.build_keys, &params.build_schema)
            .with_pool(params.memory_pool.as_ref());
        let build_key_vecs = build_programs.eval(&params.build_keys, &build)?;
        let build_keys_flat: Vec<FlatVector> =
            build_key_vecs.into_iter().map(|v| v.to_flat()).collect();

        let local_build_has_null = build_keys_flat
            .last()
            .is_some_and(|k| k.nulls().is_some_and(|bm| bm.count_ones() < k.len()));

        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        let domain_len = if params.join_type == JoinType::LeftMarkIn && !uncorrelated_in {
            params.build_keys.len() - 1
        } else {
            params.build_keys.len()
        };
        let lookup_keys = build_keys_flat[..domain_len].to_vec();
        let lookup_null_eq: Vec<bool> = if uncorrelated_in {
            vec![false]
        } else {
            params
                .null_equals_null
                .iter()
                .copied()
                .take(domain_len)
                .collect()
        };
        let base_bytes = charge.bytes();
        let lookup = Lookup::build_reserved(
            lookup_keys,
            build.num_rows,
            params.drivers,
            super::super::direct_memory_budget_from_pool(params.memory_pool.as_ref()),
            &lookup_null_eq,
            |extra| charge.try_resize(base_bytes.saturating_add(extra)),
            params.fast_paths,
        )?;
        let residual = params
            .residual_filter
            .as_ref()
            .map(|flt| ResidualProjection::new(flt, &params.probe_schema, &params.build_schema))
            .transpose()?;
        Ok(Self {
            build,
            build_keys_flat,
            domain_len,
            lookup,
            local_build_has_null,
            residual,
            _charge: charge,
        })
    }

    fn eval_residual_pairs(
        &self,
        probe: &RowVector,
        cand_p: &[u32],
        cand_b: &[u32],
    ) -> exn::Result<Vec<(u32, u32)>, ExecError> {
        let Some(residual) = &self.residual else {
            return Ok(Vec::new());
        };
        if cand_p.is_empty() {
            return Ok(Vec::new());
        }
        let sel = residual.eval_pairs(probe, &self.build, cand_p, cand_b)?;
        let mut out = Vec::with_capacity(sel.active_count());
        for idx in sel.iter_selected() {
            out.push((cand_p[idx], cand_b[idx]));
        }
        Ok(out)
    }

    /// Probes `probe` against this build table chunk and updates `matched` / `unknown` /
    /// `chunk_single_ids` in place.
    fn probe_into_state(
        &self,
        probe: &RowVector,
        probe_programs: &KeyPrograms,
        params: &GraceJoinParams<'_>,
        facts: Option<BuildDomainFacts>,
        out: SubqueryProbeOut<'_>,
    ) -> exn::Result<(), ExecError> {
        let SubqueryProbeOut {
            matched,
            mut unknown,
            mut chunk_single_ids,
        } = out;
        let n = probe.num_rows;
        if n == 0 {
            return Ok(());
        }
        let probe_key_vecs = probe_programs.eval(&params.probe_keys, probe)?;
        let probe_keys_flat: Vec<FlatVector> =
            probe_key_vecs.into_iter().map(|v| v.to_flat()).collect();

        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        let effective_empty = facts.map_or(self.build.num_rows == 0, BuildDomainFacts::is_empty);

        if uncorrelated_in && effective_empty {
            return Ok(());
        }

        let mut h64 = Vec::new();
        let mut h128 = Vec::new();
        let probe_handle = self.lookup.probe(
            &probe_keys_flat[..self.domain_len],
            n,
            (&mut h64, &mut h128),
        );

        let has_residual = self.residual.is_some();
        let mut cand_p = Vec::new();
        let mut cand_b = Vec::new();

        let flush_residual = |cand_p: &mut Vec<u32>,
                              cand_b: &mut Vec<u32>,
                              matched: &mut [bool],
                              unknown: &mut Option<&mut [bool]>,
                              chunk_single_ids: &mut Option<&mut [u32]>|
         -> exn::Result<(), ExecError> {
            if !has_residual || cand_p.is_empty() {
                return Ok(());
            }
            let qualifying = self.eval_residual_pairs(probe, cand_p, cand_b)?;
            cand_p.clear();
            cand_b.clear();
            for (pr, br) in qualifying {
                let r = pr as usize;
                match params.join_type {
                    JoinType::LeftMark => {
                        matched[r] = true;
                    }
                    JoinType::Single => {
                        if matched[r] {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                        matched[r] = true;
                        if let Some(ids) = chunk_single_ids.as_deref_mut() {
                            ids[r] = br;
                        }
                    }
                    JoinType::LeftMarkIn => {
                        if matched[r] {
                            continue;
                        }
                        if uncorrelated_in {
                            matched[r] = true;
                        } else {
                            let pm = &probe_keys_flat[self.domain_len];
                            let bm = &self.build_keys_flat[self.domain_len];
                            if pm.is_null(r) || bm.is_null(br as usize) {
                                if let Some(u) = unknown.as_deref_mut() {
                                    u[r] = true;
                                }
                            } else if equal_value(pm, r, bm, br as usize) {
                                matched[r] = true;
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }
            Ok(())
        };

        let cand_cap = params.batch_size.max(256);
        let mut dup_err = false;
        for r in 0..n {
            if uncorrelated_in && probe_keys_flat[0].is_null(r) {
                if let Some(u) = unknown.as_deref_mut() {
                    u[r] = true;
                }
                continue;
            }
            if matched[r] && params.join_type != JoinType::Single {
                continue;
            }
            if has_residual {
                probe_handle.visit(r, |br| {
                    cand_p.push(r as u32);
                    cand_b.push(br);
                    true
                });
                if cand_p.len() >= cand_cap {
                    flush_residual(
                        &mut cand_p,
                        &mut cand_b,
                        matched,
                        &mut unknown,
                        &mut chunk_single_ids,
                    )?;
                }
            } else {
                match params.join_type {
                    JoinType::LeftMark => {
                        if probe_handle.contains(r) {
                            matched[r] = true;
                        }
                    }
                    JoinType::Single => {
                        probe_handle.visit(r, |br| {
                            if matched[r] {
                                dup_err = true;
                                return false;
                            }
                            matched[r] = true;
                            if let Some(ids) = chunk_single_ids.as_deref_mut() {
                                ids[r] = br;
                            }
                            true
                        });
                        if dup_err {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                    }
                    JoinType::LeftMarkIn => {
                        if uncorrelated_in {
                            if probe_handle.contains(r) {
                                matched[r] = true;
                            } else if facts
                                .map_or(self.local_build_has_null, BuildDomainFacts::has_null)
                                && let Some(u) = unknown.as_deref_mut()
                            {
                                u[r] = true;
                            }
                        } else {
                            let pm = &probe_keys_flat[self.domain_len];
                            let bm = &self.build_keys_flat[self.domain_len];
                            let p_null = pm.is_null(r);
                            probe_handle.visit(r, |br| {
                                if p_null {
                                    if let Some(u) = unknown.as_deref_mut() {
                                        u[r] = true;
                                    }
                                    return false;
                                }
                                if bm.is_null(br as usize) {
                                    if let Some(u) = unknown.as_deref_mut() {
                                        u[r] = true;
                                    }
                                    return true;
                                }
                                if equal_value(pm, r, bm, br as usize) {
                                    matched[r] = true;
                                    return false;
                                }
                                true
                            });
                        }
                    }
                    _ => unreachable!(),
                }
            }
        }
        flush_residual(
            &mut cand_p,
            &mut cand_b,
            matched,
            &mut unknown,
            &mut chunk_single_ids,
        )?;
        Ok(())
    }
}

fn merge_single_payload(
    prev: Option<&Vector>,
    build_col: &Vector,
    chunk_row_ids: &[u32],
    dt: &DataType,
) -> exn::Result<Vector, ExecError> {
    let n = chunk_row_ids.len();
    let Some(prev_vec) = prev else {
        return Ok(take_with_null_sentinel(build_col, chunk_row_ids, dt));
    };
    if chunk_row_ids.iter().all(|&id| id == NULL_ROW_SENTINEL) {
        return Ok(prev_vec.clone());
    }
    let chunk_vec = take_with_null_sentinel(build_col, chunk_row_ids, dt);
    let col_schema = Arc::new(Schema::new(vec![Field::new("s", dt.clone(), true)]));
    let b0 = RowVector::new_with_rows(Arc::clone(&col_schema), vec![prev_vec.clone()], n)
        .map_err(ExecError::from_vector)?;
    let b1 = RowVector::new_with_rows(Arc::clone(&col_schema), vec![chunk_vec], n)
        .map_err(ExecError::from_vector)?;
    let both = RowVector::concat(col_schema, &[b0, b1]).map_err(ExecError::from_vector)?;
    let pick: Vec<u32> = chunk_row_ids
        .iter()
        .enumerate()
        .map(|(r, &id)| {
            if id == NULL_ROW_SENTINEL {
                r as u32
            } else {
                (n + r) as u32
            }
        })
        .collect();
    Ok(both.columns[0].take(&pick))
}

pub(super) fn execute_subquery_partition(
    build_opt: Option<Box<dyn SpillFileReader>>,
    probe_opt: Option<Box<dyn SpillFileReader>>,
    depth: u8,
    parallel: bool,
    params: &GraceJoinParams<'_>,
    facts: Option<BuildDomainFacts>,
    out_batches: &mut Emit<'_>,
) -> exn::Result<Option<JoinPartition>, ExecError> {
    ensure_subquery_spill_supported(params)?;
    match (build_opt, probe_opt) {
        (None, None) | (Some(_), None) => Ok(None),
        (None, Some(probe_reader)) => {
            emit_subquery_empty_build(probe_reader, params, facts, out_batches)?;
            Ok(None)
        }
        (Some(build_reader), Some(probe_reader)) => {
            let mut part_build = Vec::new();
            let mut load_res =
                MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryLoad");
            let mut overflow_next_idx: Option<usize> = None;

            for idx in 0..build_reader.num_batches() {
                check_cancelled(params.cancelled, params.parent_cancelled)?;
                let batch = build_reader.read_batch(idx).map_err(ExecError::from_io)?;
                if batch.num_rows == 0 {
                    continue;
                }
                let bytes = batch.approx_memory_bytes();
                match load_res.try_grow(bytes) {
                    Ok(()) => part_build.push(batch),
                    Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                        part_build.push(batch);
                        overflow_next_idx = Some(idx + 1);
                        break;
                    }
                    Err(err) => return Err(err),
                }
            }

            let table = if overflow_next_idx.is_none() {
                match SubqueryPartitionTable::build(
                    std::mem::take(&mut part_build),
                    params,
                    &mut load_res,
                ) {
                    Ok(t) => Some(t),
                    Err(err)
                        if matches!(
                            err.code,
                            ErrorCode::MemoryLimitExceeded | ErrorCode::Overflow
                        ) =>
                    {
                        load_res.clear();
                        overflow_next_idx = Some(0);
                        None
                    }
                    Err(err) => return Err(err),
                }
            } else {
                None
            };

            let Some(table) = table else {
                if parallel {
                    return Ok(Some((Some(build_reader), Some(probe_reader))));
                }
                let part_keys = grace_partition_keys(params.join_type, &params.build_keys);
                let observed = crate::memory_pool::estimate_batches_bytes(&part_build);
                let skew_report = if !part_build.is_empty() {
                    sample_build_skew(&part_build, &params.build_schema, part_keys)
                } else {
                    let mut sample_batches = Vec::new();
                    for idx in 0..build_reader.num_batches().min(4) {
                        if let Ok(b) = build_reader.read_batch(idx) {
                            sample_batches.push(b);
                        }
                    }
                    sample_build_skew(&sample_batches, &params.build_schema, part_keys)
                };
                match skew_report.decide(depth, observed, params.memory_pool.as_deref(), None) {
                    SkewDecision::ChunkedFallback(_) => {
                        part_build.clear();
                        drop(load_res);
                        chunked_subquery_join(
                            &*build_reader,
                            &*probe_reader,
                            params,
                            facts,
                            out_batches,
                        )?;
                        return Ok(None);
                    }
                    SkewDecision::Repartition { next_depth, fanout } => {
                        if let Some(pool) = &params.memory_pool
                            && pool.available_bytes() < partition_scratch(1, fanout)
                        {
                            part_build.clear();
                            load_res.clear();
                            overflow_next_idx = Some(0);
                        }
                        let remaining = overflow_next_idx.map(|next| (build_reader, next));
                        repartition_partition_with_facts(
                            RepartitionInput {
                                buffered_build: part_build,
                                remaining_build: remaining,
                                probe_reader,
                                next_depth,
                                parts: fanout,
                                facts,
                                input_charge: load_res,
                            },
                            params,
                            out_batches,
                        )?;
                        return Ok(None);
                    }
                }
            };

            drop(load_res);
            drop(build_reader);

            let t0 = goose_ir::GlobalContext::current().monotonic_ns();
            let probe_programs = KeyPrograms::new(&params.probe_keys, &params.probe_schema)
                .with_pool(params.memory_pool.as_ref());
            let scalar_dt = (params.join_type == JoinType::Single)
                .then(|| single_scalar_type(params))
                .transpose()?;
            params.read_batches(probe_reader.as_ref(), 0, |raw_probe| {
                let p = raw_probe.compact();
                let n = p.num_rows;
                if n == 0 {
                    return Ok(());
                }
                params.metrics.add_rows_in(n as u64);
                let mut matched = vec![false; n];
                let mut unknown =
                    (params.join_type == JoinType::LeftMarkIn).then(|| vec![false; n]);
                let mut single_ids =
                    (params.join_type == JoinType::Single).then(|| vec![NULL_ROW_SENTINEL; n]);
                table.probe_into_state(
                    &p,
                    &probe_programs,
                    params,
                    facts,
                    SubqueryProbeOut {
                        matched: &mut matched,
                        unknown: unknown.as_deref_mut(),
                        chunk_single_ids: single_ids.as_deref_mut(),
                    },
                )?;
                let trailing = match params.join_type {
                    JoinType::LeftMark => build_mark_vector(&matched, None),
                    JoinType::LeftMarkIn => build_mark_vector(&matched, unknown.as_deref()),
                    JoinType::Single => {
                        let dt = scalar_dt.as_ref().expect("scalar type checked");
                        let col = table.build.columns.first().ok_or_else(|| {
                            ExecError::internal("Missing scalar payload column on Single build")
                        })?;
                        take_with_null_sentinel(col, single_ids.as_deref().unwrap(), dt)
                    }
                    _ => unreachable!(),
                };
                emit_subquery_batch(&p, trailing, params, out_batches)
            })?;
            params.metrics.add_wall_ns(
                goose_ir::GlobalContext::current()
                    .monotonic_ns()
                    .saturating_sub(t0),
            );
            Ok(None)
        }
    }
}

/// Chunked streaming fallback for spilled `LeftMark`, `LeftMarkIn`, and `Single` joins.
///
/// Packs bounded build chunks, tracks per-probe-row state (`matched`, optional `unknown` or
/// `Single` scalar payload) across chunks in temporary spill files, enforces cross-chunk
/// `Single` cardinality errors immediately, and releases 100% of reservations on exit,
/// error, or cancellation.
pub fn chunked_subquery_join(
    build: &dyn SpillFileReader,
    probe: &dyn SpillFileReader,
    params: &GraceJoinParams<'_>,
    facts: Option<BuildDomainFacts>,
    out: &mut Emit<'_>,
) -> exn::Result<(), ExecError> {
    ensure_subquery_spill_supported(params)?;
    let scalar_dt = (params.join_type == JoinType::Single)
        .then(|| single_scalar_type(params))
        .transpose()?;
    let state_schema = match params.join_type {
        JoinType::LeftMark => Arc::new(Schema::new(vec![Field::new(
            "matched",
            DataType::Boolean,
            false,
        )])),
        JoinType::LeftMarkIn => Arc::new(Schema::new(vec![
            Field::new("matched", DataType::Boolean, false),
            Field::new("unknown", DataType::Boolean, false),
        ])),
        JoinType::Single => Arc::new(Schema::new(vec![
            Field::new("matched", DataType::Boolean, false),
            Field::new(
                "payload",
                scalar_dt.clone().expect("scalar type checked"),
                true,
            ),
        ])),
        _ => unreachable!(),
    };
    let probe_programs = KeyPrograms::new(&params.probe_keys, &params.probe_schema)
        .with_pool(params.memory_pool.as_ref());

    let probe_reserve = (0..probe.num_batches())
        .filter_map(|pi| {
            let frame = probe.decoded_batch_bytes(pi)?;
            let rows = probe.batch_rows(pi).unwrap_or(0);
            Some(frame.saturating_add(rows.saturating_mul(size_of::<u32>() * 2)))
        })
        .max()
        .unwrap_or(0);

    let mut state_reader: Option<Box<dyn SpillFileReader>> = None;
    let mut built = false;
    let mut cursor = (0usize, 0usize);
    let mut row_limit = super::super::EMPTY_BUCKET as usize;

    loop {
        check_cancelled(params.cancelled, params.parent_cancelled)?;
        let budget = params
            .memory_pool
            .as_deref()
            .filter(|pool| pool.is_bounded())
            .map_or_else(unpooled_chunk_bytes, |pool| {
                pool.available_bytes().saturating_sub(probe_reserve) / 3
            });
        let start = cursor;
        let mut charge = MemoryReservation::new(params.memory_pool.clone(), "GraceSubqueryChunk");
        let mut rows = 0usize;
        let table = pack_build_chunk(
            build,
            params,
            &mut cursor,
            row_limit,
            budget,
            &mut charge,
            &mut rows,
        )
        .and_then(|pieces| {
            if pieces.is_empty() {
                return Ok(None);
            }
            SubqueryPartitionTable::build(pieces, params, &mut charge).map(Some)
        });
        let table = match table {
            Ok(Some(t)) => t,
            Ok(None) => break,
            Err(e) if e.code == ErrorCode::MemoryLimitExceeded && rows > 1 => {
                row_limit = rows.div_ceil(2);
                cursor = start;
                continue;
            }
            Err(e) => return Err(e),
        };
        drop(charge);
        let last = cursor.0 == build.num_batches();
        let mut next_state_writer = if !last {
            params.metrics.add_spill_files(1);
            Some(
                params
                    .spill_runtime
                    .create_spill_file("grace_subquery_state")
                    .map_err(ExecError::from_io)?,
            )
        } else {
            None
        };

        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?.compact();
            let n = p.num_rows;
            let prev_batch = state_reader
                .as_ref()
                .map(|r| r.read_batch(pi).map_err(ExecError::from_io))
                .transpose()?;
            let mut matched = if let Some(prev) = &prev_batch {
                let FlatVector::Boolean { values, .. } = prev.column(0).to_flat() else {
                    unreachable!()
                };
                (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
            } else {
                vec![false; n]
            };
            let mut unknown = (params.join_type == JoinType::LeftMarkIn).then(|| {
                if let Some(prev) = &prev_batch {
                    let FlatVector::Boolean { values, .. } = prev.column(1).to_flat() else {
                        unreachable!()
                    };
                    (0..n).map(|i| values.is_set(i)).collect::<Vec<_>>()
                } else {
                    vec![false; n]
                }
            });
            let mut chunk_single_ids =
                (params.join_type == JoinType::Single).then(|| vec![NULL_ROW_SENTINEL; n]);

            table.probe_into_state(
                &p,
                &probe_programs,
                params,
                facts,
                SubqueryProbeOut {
                    matched: &mut matched,
                    unknown: unknown.as_deref_mut(),
                    chunk_single_ids: chunk_single_ids.as_deref_mut(),
                },
            )?;

            let merged_single = if params.join_type == JoinType::Single {
                let dt = scalar_dt.as_ref().expect("scalar type checked");
                let build_col = table.build.columns.first().ok_or_else(|| {
                    ExecError::internal("Missing scalar payload column on Single build")
                })?;
                let prev_payload = prev_batch.as_ref().map(|b| &b.columns[1]);
                Some(merge_single_payload(
                    prev_payload,
                    build_col,
                    chunk_single_ids.as_deref().unwrap(),
                    dt,
                )?)
            } else {
                None
            };

            if let Some(writer) = next_state_writer.as_mut() {
                let state_cols = match params.join_type {
                    JoinType::LeftMark => vec![Vector::Flat(FlatVector::Boolean {
                        values: Bitmap::from_bools(&matched),
                        nulls: None,
                    })],
                    JoinType::LeftMarkIn => vec![
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(&matched),
                            nulls: None,
                        }),
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(unknown.as_deref().unwrap()),
                            nulls: None,
                        }),
                    ],
                    JoinType::Single => vec![
                        Vector::Flat(FlatVector::Boolean {
                            values: Bitmap::from_bools(&matched),
                            nulls: None,
                        }),
                        merged_single.unwrap(),
                    ],
                    _ => unreachable!(),
                };
                let state_batch =
                    RowVector::new_with_rows(Arc::clone(&state_schema), state_cols, n)
                        .map_err(ExecError::from_vector)?;
                let written = writer
                    .write_batch(&state_batch)
                    .map_err(ExecError::from_io)?;
                params.metrics.add_spilled_bytes(written);
            } else {
                let trailing = match params.join_type {
                    JoinType::LeftMark => build_mark_vector(&matched, None),
                    JoinType::LeftMarkIn => build_mark_vector(&matched, unknown.as_deref()),
                    JoinType::Single => merged_single.unwrap(),
                    _ => unreachable!(),
                };
                emit_subquery_batch(&p, trailing, params, out)?;
            }
        }
        state_reader = next_state_writer
            .map(|w| w.finish().map_err(ExecError::from_io))
            .transpose()?;
        built = true;
    }

    // Settle probe rows if the build had zero active rows or trailing empty frames.
    if state_reader.is_some() || !built {
        let uncorrelated_in =
            params.join_type == JoinType::LeftMarkIn && params.build_keys.len() == 1;
        for pi in 0..probe.num_batches() {
            check_cancelled(params.cancelled, params.parent_cancelled)?;
            let p = probe.read_batch(pi).map_err(ExecError::from_io)?.compact();
            let n = p.num_rows;
            if n == 0 {
                continue;
            }
            let trailing = if let Some(reader) = &state_reader {
                let prev = reader.read_batch(pi).map_err(ExecError::from_io)?;
                match params.join_type {
                    JoinType::LeftMark => prev.columns[0].clone(),
                    JoinType::LeftMarkIn => {
                        let FlatVector::Boolean { values: m_bits, .. } = prev.column(0).to_flat()
                        else {
                            unreachable!()
                        };
                        let FlatVector::Boolean { values: u_bits, .. } = prev.column(1).to_flat()
                        else {
                            unreachable!()
                        };
                        let matched: Vec<bool> = (0..n).map(|i| m_bits.is_set(i)).collect();
                        let unknown: Vec<bool> = (0..n).map(|i| u_bits.is_set(i)).collect();
                        build_mark_vector(&matched, Some(&unknown))
                    }
                    JoinType::Single => prev.columns[1].clone(),
                    _ => unreachable!(),
                }
            } else {
                match params.join_type {
                    JoinType::LeftMark => Vector::new_constant(ScalarValue::Boolean(false), n),
                    JoinType::Single => {
                        Vector::new_null(scalar_dt.clone().expect("scalar type checked"), n)
                    }
                    JoinType::LeftMarkIn => {
                        if !uncorrelated_in || facts.is_none_or(BuildDomainFacts::is_empty) {
                            Vector::new_constant(ScalarValue::Boolean(false), n)
                        } else if facts.is_some_and(BuildDomainFacts::has_null) {
                            Vector::new_null(DataType::Boolean, n)
                        } else {
                            let key_vecs = probe_programs.eval(&params.probe_keys, &p)?;
                            let flat = key_vecs[0].to_flat();
                            let matched = vec![false; n];
                            let unknown: Vec<bool> = (0..n).map(|r| flat.is_null(r)).collect();
                            build_mark_vector(&matched, Some(&unknown))
                        }
                    }
                    _ => unreachable!(),
                }
            };
            emit_subquery_batch(&p, trailing, params, out)?;
        }
    }
    Ok(())
}
