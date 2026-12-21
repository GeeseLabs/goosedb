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

//! The final equality of an IN mark is tested inside its correlated domain.
//! An empty domain, a missing member, and a NULL member have distinct results.
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::exchange::CompiledKeys;
use super::hash_join::lookup::KeyScratch;
use super::hash_join::lookup::Lookup;
use super::hash_join::lookup::LookupUse;
use super::hash_join::lookup::Probe;
use super::hash_join::lookup::equal_value;
use super::hash_join::take_with_null_sentinel;
use crate::config::FastPath;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::expr_compile::CompiledProgram;
use crate::expr_compile::ExprCompiler;
use crate::expr_eval::eval_filter;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::pool::MorselThreadPool;

pub struct ResidualProjection<'a> {
    predicate: &'a Expr,
    schema: Arc<Schema>,
    compiled: Option<CompiledProgram>,
    pub left_filter_cols: Vec<usize>,
    pub right_filter_cols: Vec<usize>,
    fallible: bool,
}

impl<'a> ResidualProjection<'a> {
    pub fn new(predicate: &'a Expr, left: &Schema, right: &Schema) -> exn::Result<Self, ExecError> {
        let combined = left.merge(right);
        let mut keys = HashSet::new();
        predicate.referenced_ids_in(&combined, &mut keys);
        let columns = |schema: &Schema| {
            schema
                .fields
                .iter()
                .enumerate()
                .filter_map(|(index, field)| keys.contains(&field.column_id()).then_some(index))
                .collect::<Vec<_>>()
        };
        let left_filter_cols = columns(left);
        let right_filter_cols = columns(right);
        let positions = left_filter_cols
            .iter()
            .copied()
            .chain(right_filter_cols.iter().map(|index| left.len() + index))
            .collect::<Vec<_>>();
        let schema = Arc::new(combined.project(&positions).map_err(ExecError::from)?);
        let compiled = ExprCompiler::compile_filter_arc(predicate, Arc::clone(&schema), None).ok();
        let fallible = !goose_function::expr_is_infallible(predicate, Some(&schema));
        Ok(Self {
            predicate,
            schema,
            compiled,
            left_filter_cols,
            right_filter_cols,
            fallible,
        })
    }
}

pub struct Membership {
    _null_rows_charge: MemoryReservation,
    pub index: Lookup,
    pub null_domains: Option<Lookup>,
    pub null_rows: Vec<u32>,
}

pub struct Candidates<'a> {
    left: &'a RowVector,
    right: &'a RowVector,
    residual: Option<&'a ResidualProjection<'a>>,
    chunk_limit: usize,
    rows: Vec<u32>,
    repeated: Vec<u32>,
}

impl Candidates<'_> {
    fn visit_qualifying(
        &mut self,
        domain: &Probe<'_>,
        left_row: usize,
        row_map: Option<&[u32]>,
        mut visit: impl FnMut(u32) -> bool,
    ) -> exn::Result<(), ExecError> {
        let map = |row| row_map.map_or(row, |map| map[row as usize]);
        let Some(projection) = self.residual else {
            domain.visit(left_row, |row| visit(map(row)));
            return Ok(());
        };
        let mut result = Ok(true);
        domain.visit(left_row, |right_row| {
            self.rows.push(map(right_row));
            if self.rows.len() == self.chunk_limit {
                result = self.apply(projection, left_row, &mut visit);
                self.rows.clear();
            }
            matches!(result, Ok(true))
        });
        if result? && !self.rows.is_empty() {
            self.apply(projection, left_row, &mut visit)?;
            self.rows.clear();
        }
        Ok(())
    }

    fn apply(
        &mut self,
        projection: &ResidualProjection<'_>,
        left_row: usize,
        visit: &mut impl FnMut(u32) -> bool,
    ) -> exn::Result<bool, ExecError> {
        self.repeated.resize(self.rows.len(), left_row as u32);
        self.repeated.fill(left_row as u32);
        let columns = projection
            .left_filter_cols
            .iter()
            .map(|&column| self.left.column(column).take(&self.repeated))
            .chain(
                projection
                    .right_filter_cols
                    .iter()
                    .map(|&column| self.right.column(column).take(&self.rows)),
            )
            .collect();
        let pairs = RowVector::new_with_rows(projection.schema.clone(), columns, self.rows.len())
            .map_err(ExecError::from_vector)?;
        let selected = match projection
            .compiled
            .as_ref()
            .and_then(|program| program.try_eval_filter_trusted(&pairs, None))
        {
            Some(result) => result?,
            None => eval_filter(projection.predicate, &pairs)?,
        };
        Ok(self
            .rows
            .iter()
            .copied()
            .enumerate()
            .filter_map(|(pos, row)| selected.is_selected(pos).then_some(row))
            .all(visit))
    }

    fn any(
        &mut self,
        domain: &Probe<'_>,
        row: usize,
        row_map: Option<&[u32]>,
    ) -> exn::Result<bool, ExecError> {
        if self.residual.is_none() {
            return Ok(domain.contains(row));
        }
        let mut found = false;
        self.visit_qualifying(domain, row, row_map, |_| {
            found = true;
            false
        })?;
        Ok(found)
    }
}

/// Globally reduced facts for an uncorrelated hash-partitioned `LeftMarkIn` build.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct MembershipFacts {
    /// True only if every build partition across all workers was empty.
    pub right_is_empty: bool,
    /// True if any build partition across any worker observed a NULL membership key.
    pub right_has_null: bool,
}

pub struct SubqueryJoin<'a> {
    right: &'a RowVector,
    kind: JoinType,
    on: &'a [(Expr, Expr)],
    probe_keys: CompiledKeys,
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
    pub build: Vec<FlatVector>,
    domain_len: usize,
    pub domain: Lookup,
    pub membership: Option<Membership>,
    global_facts: Option<MembershipFacts>,
    residual: Option<ResidualProjection<'a>>,
    fast_paths: FastPathSwitches,
    _charges: Vec<MemoryReservation>,
}

pub fn key_slabs(keys: &[FlatVector]) -> SharedSlabs {
    let mut slabs = SharedSlabs::default();
    for key in keys {
        key.visit_allocations(&mut |id, bytes| {
            slabs.insert((id, bytes), bytes);
        });
    }
    slabs
}

pub(crate) fn reserved_lookup(
    keys: Vec<FlatVector>,
    rows: usize,
    drivers: usize,
    memory: Option<Arc<MemoryPool>>,
    donor: Option<&mut MemoryReservation>,
    fast_paths: &FastPathSwitches,
) -> exn::Result<(Lookup, MemoryReservation), ExecError> {
    lookup_for(
        keys,
        rows,
        drivers,
        memory,
        donor,
        LookupUse::Rows(&[]),
        fast_paths,
    )
}

fn lookup_for(
    keys: Vec<FlatVector>,
    rows: usize,
    drivers: usize,
    memory: Option<Arc<MemoryPool>>,
    donor: Option<&mut MemoryReservation>,
    usage: LookupUse<'_>,
    fast_paths: &FastPathSwitches,
) -> exn::Result<(Lookup, MemoryReservation), ExecError> {
    let mut charge = MemoryReservation::new(memory.clone(), "SubqueryJoinLookup");
    let slabs = key_slabs(&keys);
    let key_bytes = slabs.values().sum::<usize>();
    charge.charge_batch(0, slabs, donor)?;
    let index = Lookup::build_for(
        keys,
        rows,
        drivers,
        super::hash_join::direct_memory_budget_from_pool(memory.as_ref()),
        usage,
        fast_paths,
        |total| charge.try_resize(total.saturating_sub(key_bytes)),
    )?;
    // A bitmap does not retain key slabs. Its complete size is already reserved.
    if index.int_bitset_info().is_none() {
        charge.try_resize(index.approx_memory_bytes().saturating_sub(key_bytes))?;
    }
    Ok((index, charge))
}

pub(crate) fn is_fixed_width_scalar_type(dt: &goose_ir::DataType) -> bool {
    match dt {
        goose_ir::DataType::Null
        | goose_ir::DataType::Boolean
        | goose_ir::DataType::Int8
        | goose_ir::DataType::Int16
        | goose_ir::DataType::Int32
        | goose_ir::DataType::Int64
        | goose_ir::DataType::UInt8
        | goose_ir::DataType::UInt16
        | goose_ir::DataType::UInt32
        | goose_ir::DataType::UInt64
        | goose_ir::DataType::Float32
        | goose_ir::DataType::Float64
        | goose_ir::DataType::Decimal(..)
        | goose_ir::DataType::Date32
        | goose_ir::DataType::TimestampMicros => true,
        goose_ir::DataType::Utf8 | goose_ir::DataType::Binary | goose_ir::DataType::Variant => {
            false
        }
    }
}

pub(crate) fn single_scalar_value(
    right: &RowVector,
    schema: &Schema,
) -> exn::Result<goose_ir::ScalarValue, ExecError> {
    let dt = &schema
        .fields
        .last()
        .ok_or_else(|| ExecError::internal("Missing subquery output"))?
        .data_type;
    let column = right
        .columns
        .first()
        .ok_or_else(|| ExecError::internal("Missing scalar payload"))?;
    let row = if right.active_rows() == 1 {
        if right.selection.is_some() {
            let compact = right.compact();
            return Ok(take_with_null_sentinel(&compact.columns[0], &[0], dt).get_scalar(0));
        }
        0u32
    } else {
        u32::MAX
    };
    Ok(take_with_null_sentinel(column, &[row], dt).get_scalar(0))
}

impl<'a> SubqueryJoin<'a> {
    #[expect(
        clippy::too_many_arguments,
        reason = "The join binds the input schemas, keys, predicates and execution resources"
    )]
    pub fn build(
        left: &Schema,
        right: &'a RowVector,
        kind: JoinType,
        on: &'a [(Expr, Expr)],
        residual: Option<&'a Expr>,
        schema: Arc<Schema>,
        drivers: usize,
        batch_size: usize,
        memory: Option<Arc<MemoryPool>>,
        fast_paths: &FastPathSwitches,
        global_facts: Option<MembershipFacts>,
    ) -> exn::Result<Self, ExecError> {
        let pool = MorselThreadPool::global();
        let drivers = drivers.max(1);
        let domain_len = match kind {
            JoinType::LeftMarkIn => on
                .len()
                .checked_sub(1)
                .ok_or_else(|| ExecError::internal("IN mark requires membership keys"))?,
            JoinType::Single | JoinType::LeftMark => on.len(),
            _ => {
                return Err(exn::Exn::new(ExecError::internal(
                    "Expected mark or scalar join",
                )));
            }
        };
        let build_keys_compiled =
            CompiledKeys::new(on.iter().map(|(_, r)| r.clone()).collect(), &right.schema);
        let exists_only_single_key =
            kind == JoinType::LeftMark && residual.is_none() && on.len() == 1;
        let build = pool
            .map(on.len(), drivers, |i| {
                build_keys_compiled.eval_one(i, right).map(|v| {
                    if exists_only_single_key
                        && let Vector::Dictionary(dict) = &v
                        && dict.values.len() < right.num_rows
                    {
                        // Existence checks only depend on unique referenced dictionary entries;
                        // avoid flattening duplicate build rows.
                        let dict_len = dict.values.len();
                        let mut seen = vec![0u64; dict_len.div_ceil(64)];
                        let mut used = Vec::new();
                        for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                            if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                                continue;
                            }
                            let c = code as usize;
                            if c < dict_len {
                                let bit = 1u64 << (c & 63);
                                if (seen[c >> 6] & bit) == 0 {
                                    seen[c >> 6] |= bit;
                                    used.push(code);
                                }
                            }
                        }
                        return dict.values.take(&used);
                    }
                    v.to_flat()
                })
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        let probe_keys = CompiledKeys::new(
            on.iter().map(|(l, _)| l.clone()).collect(),
            &Arc::new(left.clone()),
        );
        let mut build_keys = MemoryReservation::new(memory.clone(), "SubqueryJoinKeys");
        build_keys.sync_shared_slabs(key_slabs(&build))?;
        // An unfiltered EXISTS only calls contains(). Scalar joins and residual
        // predicates need row IDs, and IN must distinguish NULL from an empty domain.
        let usage = if kind == JoinType::LeftMark
            && residual.is_none()
            && let ([(probe, _)], [key]) = (on, build.as_slice())
            && probe.data_type(left).ok() == Some(key.data_type())
        {
            LookupUse::Exists
        } else {
            LookupUse::Rows(&[])
        };
        let domain_rows = if exists_only_single_key {
            build[0].len()
        } else {
            right.num_rows
        };
        let (domain, domain_charge) = lookup_for(
            build[..domain_len].to_vec(),
            domain_rows,
            drivers,
            memory.clone(),
            None,
            usage,
            fast_paths,
        )?;
        let mut charges = vec![build_keys, domain_charge];
        let mut lookup = |keys, rows| {
            let (index, charge) =
                reserved_lookup(keys, rows, drivers, memory.clone(), None, fast_paths)?;
            charges.push(charge);
            Ok::<_, exn::Exn<ExecError>>(index)
        };
        let residual = residual
            .filter(|predicate| !crate::planner::is_unfiltered_membership(Some(predicate)))
            .map(|predicate| ResidualProjection::new(predicate, left, &right.schema))
            .transpose()?;
        // An infallible residual can only affect matching or NULL members. Fallible
        // residuals must also see nonmatching members in the correlated domain.
        let membership = if kind == JoinType::LeftMarkIn
            && !global_facts.is_some_and(|f| f.right_is_empty)
            && residual
                .as_ref()
                .is_none_or(|projection| !projection.fallible)
            && fast_paths.select(FastPath::JoinInMembershipIndex)
        {
            let mut null_rows_charge =
                MemoryReservation::new(memory.clone(), "SubqueryJoinNullRows");
            let mut nulls = Vec::new();
            if global_facts.is_none()
                && let Some(valid) = build[domain_len].nulls()
            {
                let count = right.num_rows - valid.count_ones();
                null_rows_charge.try_grow(count * size_of::<u32>())?;
                nulls.reserve_exact(count);
                nulls.extend(
                    (0..right.num_rows)
                        .filter(|&row| !valid.is_set(row))
                        .map(|row| row as u32),
                );
            }
            let null_domains = if nulls.is_empty() {
                None
            } else {
                Some(lookup(
                    build[..domain_len].iter().map(|v| v.take(&nulls)).collect(),
                    nulls.len(),
                )?)
            };
            Some(Membership {
                index: lookup(build.clone(), right.num_rows)?,
                _null_rows_charge: null_rows_charge,
                null_domains,
                null_rows: nulls,
            })
        } else {
            None
        };

        Ok(Self {
            right,
            kind,
            on,
            probe_keys,
            schema,
            drivers,
            batch_size,
            build,
            domain_len,
            domain,
            membership,
            global_facts,
            residual,
            fast_paths: fast_paths.clone(),
            _charges: charges,
        })
    }

    pub fn probe(&self, left: &[RowVector]) -> exn::Result<Vec<RowVector>, ExecError> {
        if self.kind == JoinType::Single
            && self.on.is_empty()
            && self.residual.is_none()
            && self
                .schema
                .fields
                .last()
                .is_some_and(|f| is_fixed_width_scalar_type(&f.data_type))
            && self.fast_paths.select(FastPath::JoinScalarConstant)
        {
            let right_rows = self.right.active_rows();
            let has_left_rows = left.iter().any(|b| b.active_rows() > 0);
            if right_rows > 1 && has_left_rows {
                exn::bail!(ExecError::invalid_sql(
                    "Scalar subquery returned more than one row"
                ));
            }
            let scalar = single_scalar_value(self.right, &self.schema)?;
            let mut out = Vec::with_capacity(left.len());
            for b in left {
                if b.num_rows == 0 {
                    continue;
                }
                let mut columns = b.columns.clone();
                columns.push(Vector::new_constant(scalar.clone(), b.num_rows));
                out.push(RowVector {
                    schema: self.schema.clone(),
                    columns,
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                });
            }
            return Ok(out);
        }
        if self.kind == JoinType::LeftMarkIn && self.global_facts.is_some_and(|f| f.right_is_empty)
        {
            let mut out = Vec::with_capacity(left.len());
            for b in left {
                if b.num_rows == 0 {
                    continue;
                }
                let mut columns = b.columns.clone();
                columns.push(Vector::new_constant(
                    goose_ir::ScalarValue::Boolean(false),
                    b.num_rows,
                ));
                out.push(RowVector {
                    schema: self.schema.clone(),
                    columns,
                    num_rows: b.num_rows,
                    selection: b.selection.clone(),
                });
            }
            return Ok(out);
        }
        let domain_len = self.domain_len;
        let pool = MorselThreadPool::global();
        let size = self.batch_size.max(1);
        let mut pieces = Vec::new();
        for b in left {
            for offset in (0..b.num_rows).step_by(size) {
                pieces.push(b.slice(offset, size.min(b.num_rows - offset)));
            }
        }
        pool.map(pieces.len(), self.drivers, |i| {
            let batch = pieces[i].compact();
            let n = batch.num_rows;
            let raw_keys = self.probe_keys.eval(&batch)?;
            // Fast path for unfiltered single-key EXISTS on a dictionary probe column:
            // probe the smaller dictionary values array once instead of flattening `n` rows.
            if self.kind == JoinType::LeftMark
                && self.residual.is_none()
                && self.membership.is_none()
                && raw_keys.len() == 1
                && let Vector::Dictionary(dict) = &raw_keys[0]
                && dict.values.len() < n
            {
                let dict_len = dict.values.len();
                let dict_key = [(*dict.values).clone()];
                let mut d = KeyScratch::default();
                let probe = self.domain.probe(&dict_key, dict_len, d.buffers());
                let mut code_hits = vec![false; dict_len];
                for (code, slot) in code_hits.iter_mut().enumerate() {
                    *slot = probe.contains(code);
                }
                let mut values = MutableBitmap::with_capacity(n);
                for (row, &code) in dict.indices.as_slice().iter().enumerate() {
                    let hit = !dict.nulls.as_ref().is_some_and(|m| !m.is_set(row))
                        && code_hits[code as usize];
                    values.push(hit);
                }
                let mut columns = batch.columns;
                columns.push(Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    nulls: None,
                    len: n,
                }));
                return RowVector::new_with_rows(self.schema.clone(), columns, n)
                    .map_err(ExecError::from_vector);
            }
            let keys = raw_keys
                .into_iter()
                .map(|v| v.to_flat())
                .collect::<Vec<_>>();
            let (mut d, mut m, mut u) = (
                KeyScratch::default(),
                KeyScratch::default(),
                KeyScratch::default(),
            );
            let domain = self.domain.probe(&keys[..domain_len], n, d.buffers());
            let members = self.membership.as_ref().map(|membership| {
                (
                    membership.index.probe(&keys, n, m.buffers()),
                    membership
                        .null_domains
                        .as_ref()
                        .map(|v| v.probe(&keys[..domain_len], n, u.buffers())),
                    membership.null_rows.as_slice(),
                )
            });
            let mut values = MutableBitmap::with_capacity(n);
            let mut validity = MutableBitmap::with_capacity(n);
            let mut payload = Vec::new();
            let mut candidates = Candidates {
                left: &batch,
                right: self.right,
                residual: self.residual.as_ref(),
                chunk_limit: size,
                rows: Vec::new(),
                repeated: Vec::new(),
            };
            for row in 0..n {
                let (mark, valid) = match self.kind {
                    JoinType::LeftMark => (candidates.any(&domain, row, None)?, true),
                    JoinType::Single => {
                        let mut first = None;
                        let mut duplicate = false;
                        candidates.visit_qualifying(&domain, row, None, |matched| {
                            if first.is_some() {
                                duplicate = true;
                                false
                            } else {
                                first = Some(matched);
                                true
                            }
                        })?;
                        if duplicate {
                            exn::bail!(ExecError::invalid_sql(
                                "Scalar subquery returned more than one row"
                            ));
                        }
                        payload.push(first.unwrap_or(u32::MAX));
                        continue;
                    }
                    JoinType::LeftMarkIn => {
                        let probe = &keys[domain_len];
                        if let Some(facts) = self.global_facts {
                            if facts.right_is_empty {
                                (false, true)
                            } else if probe.is_null(row) {
                                (false, false)
                            } else if let Some((set, _, _)) = &members {
                                if candidates.any(set, row, None)? {
                                    (true, true)
                                } else {
                                    (false, !facts.right_has_null)
                                }
                            } else {
                                let member = &self.build[domain_len];
                                let mut matched = false;
                                candidates.visit_qualifying(&domain, row, None, |r| {
                                    matched = equal_value(probe, row, member, r as usize);
                                    !matched
                                })?;
                                (matched, matched || !facts.right_has_null)
                            }
                        } else if probe.is_null(row) {
                            (false, !candidates.any(&domain, row, None)?)
                        } else if let Some((set, null_domains, null_rows)) = &members {
                            if candidates.any(set, row, None)? {
                                (true, true)
                            } else {
                                let unknown = if let Some(set) = null_domains.as_ref() {
                                    candidates.any(set, row, Some(null_rows))?
                                } else {
                                    false
                                };
                                (false, !unknown)
                            }
                        } else {
                            let member = &self.build[domain_len];
                            let mut unknown = false;
                            let mut matched = false;
                            candidates.visit_qualifying(&domain, row, None, |r| {
                                unknown |= member.is_null(r as usize);
                                matched = equal_value(probe, row, member, r as usize);
                                !matched
                            })?;
                            (matched, matched || !unknown)
                        }
                    }
                    _ => unreachable!(),
                };
                values.push(mark);
                validity.push(valid);
            }
            let column = if self.kind == JoinType::Single {
                let dt = &self
                    .schema
                    .fields
                    .last()
                    .ok_or_else(|| ExecError::internal("Missing subquery output"))?
                    .data_type;
                let column = self
                    .right
                    .columns
                    .first()
                    .ok_or_else(|| ExecError::internal("Missing scalar payload"))?;
                let v = take_with_null_sentinel(column, &payload, dt);
                if *dt == goose_ir::DataType::Null {
                    v
                } else {
                    Vector::Flat(v.to_flat())
                }
            } else {
                let valid = validity.freeze();
                Vector::Flat(FlatVector::Boolean {
                    values: values.freeze(),
                    len: n,
                    nulls: (!valid.all_set()).then_some(valid),
                })
            };
            let mut columns = batch.columns;
            columns.push(column);
            RowVector::new_with_rows(self.schema.clone(), columns, n)
                .map_err(ExecError::from_vector)
        })
        .into_iter()
        .collect()
    }
}

#[cfg(feature = "test-utils")]
#[expect(
    clippy::too_many_arguments,
    reason = "Tests exercise all join parameters"
)]
pub fn execute(
    left: Vec<RowVector>,
    right: &RowVector,
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    schema: Arc<Schema>,
    drivers: usize,
    batch_size: usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let Some(first) = left.first() else {
        return Ok(Vec::new());
    };
    SubqueryJoin::build(
        &first.schema,
        right,
        kind,
        on,
        residual,
        schema,
        drivers,
        batch_size,
        None,
        &FastPathSwitches::default(),
        None,
    )?
    .probe(&left)
}
