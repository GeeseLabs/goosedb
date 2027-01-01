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

//! Stage-specific non-expanding probes. The build is immutable at this
//! point, including its duplicate proof, column pruning and key layout.

use std::ops::Range;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col_ref;

use crate::FastPath;
use crate::engine::steps::StreamStep;
use crate::expr_compile::ExprCompiler;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::lookup::Storage;
use crate::operators::not_in::State;
use crate::primitives::lane_ir::LaneLowerer;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::allocation::PhysReg;
use crate::primitives::lane_ir::lower::EnvSlot;

#[derive(Debug)]
pub(super) enum ProbeKey {
    Empty,
    Singleton,
    /// Direct or salted single integer.
    Word(Reg),
    ProbeBitset64(Reg),
    /// Preserve packed and generic key domains prepared at morsel entry.
    Columns(Box<[usize]>),
    Candidate(Reg, Reg),
    NonNull(Reg),
    Pass,
    Reject,
}

impl ProbeKey {
    fn lower(
        keys: &[Expr],
        schema: &Schema,
        lowerer: &mut LaneLowerer,
        index: &Lookup,
        direct: bool,
    ) -> Option<Self> {
        if index.is_empty_storage() {
            return Some(Self::Empty);
        }
        if let [key] = keys
            && (direct || !index.is_direct_int())
        {
            let int = index.single_integer_type();
            let domain = match &index.storage {
                Storage::IntBitset { dt, .. } => Some(dt),
                _ => int.as_ref(),
            };
            if let Some(dt) = domain {
                let val = lowerer.probe_key(key, schema)?;
                if &val.data_type == dt {
                    return Some(if int.is_some() {
                        Self::Word(val.reg)
                    } else {
                        Self::ProbeBitset64(val.reg)
                    });
                }
            }
        }
        let columns = keys
            .iter()
            .map(|expr| {
                let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = expr
                else {
                    return None;
                };
                let slot = schema.resolve_column(*id, qualifier.as_deref(), name)?;
                let EnvSlot::BaseCol { base_slot, .. } = lowerer.env.get(slot)? else {
                    return None;
                };
                Some(*base_slot)
            })
            .collect::<Option<Box<[_]>>>()?;
        Some(Self::Columns(columns))
    }

    fn registers(&mut self, mut visit: impl FnMut(&mut Reg)) {
        match self {
            Self::Word(r) | Self::ProbeBitset64(r) | Self::NonNull(r) => visit(r),
            Self::Candidate(k, v) => {
                visit(k);
                visit(v);
            }
            _ => {}
        }
    }
}

#[derive(Debug)]
pub(super) struct ProbePlan {
    pub step: usize,
    pub key: ProbeKey,
    pub residual: Range<usize>,
    pub slot: Option<Reg>,
    pub dictionary_column: Option<usize>,
}

impl ProbePlan {
    pub fn keeps_build(&self, steps: &[StreamStep]) -> bool {
        self.slot.is_some()
            && matches!(&steps[self.step],
            StreamStep::HashJoinProbe { table, .. }
                if !matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti))
    }

    pub fn eligible(step: &StreamStep) -> bool {
        match step {
            StreamStep::HashJoinProbe {
                table,
                residual_filter,
                ..
            } => {
                table.range.is_none()
                    && match table.join_type {
                        JoinType::LeftSemi | JoinType::LeftAnti => {
                            residual_filter.is_none() || !table.has_duplicate_keys
                        }
                        JoinType::Inner
                        | JoinType::Cross
                        | JoinType::Right
                        | JoinType::Full
                        | JoinType::Left
                        | JoinType::RightSemi => !table.has_duplicate_keys,
                        _ => false,
                    }
            }
            StreamStep::NotIn(_)
            | StreamStep::CandidateJoin(_)
            | StreamStep::ElidedJoinProject { .. } => true,
            _ => false,
        }
    }

    pub fn lower(
        step: usize,
        op: &StreamStep,
        lowerer: &mut LaneLowerer,
        schema: &mut Arc<Schema>,
        tables: &mut Vec<Arc<HashJoinTable>>,
        external: &mut Vec<(usize, Reg)>,
    ) -> Option<Self> {
        let mut slot = None;
        let mut dictionary_column = None;
        let start;
        let mut key = match op {
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                output_schema,
                output_projection,
                residual_filter,
                ..
            } => {
                let table_id = u16::try_from(tables.len()).ok()?;
                tables.push(Arc::clone(table));
                let key = if probe_keys.is_empty() {
                    if table.build_batch.num_rows == 0 {
                        ProbeKey::Empty
                    } else {
                        ProbeKey::Singleton
                    }
                } else if let Some(index) = table.index.as_ref() {
                    if let [
                        Expr::Column {
                            id,
                            qualifier,
                            name,
                            ..
                        },
                    ] = &probe_keys[..]
                        && let Some(i) = schema.resolve_column(*id, qualifier.as_deref(), name)
                        && let Some(EnvSlot::BaseCol { base_slot, .. }) = lowerer.env.get(i)
                    {
                        dictionary_column = Some(*base_slot);
                    }
                    ProbeKey::lower(
                        probe_keys,
                        schema,
                        lowerer,
                        index,
                        table.fast_paths.enabled(FastPath::JoinDirectProbe),
                    )?
                } else {
                    ProbeKey::Empty
                };
                start = lowerer.insts_len();
                let handle = lowerer.build_slot()?;
                slot = Some(handle);
                let build = &table.build_batch.schema;
                let singleton = matches!(key, ProbeKey::Singleton)
                    && residual_filter.is_none()
                    && matches!(
                        table.join_type,
                        JoinType::Cross | JoinType::Inner | JoinType::Left
                    );
                let right = |i: usize| -> Option<EnvSlot> {
                    let data_type = build.fields.get(i)?.data_type.clone();
                    if singleton {
                        let value = table.gather_field(i, &[0]).ok()?.get_scalar(0);
                        return Some(EnvSlot::Constant { value, data_type });
                    }
                    if matches!(key, ProbeKey::Empty) {
                        return Some(EnvSlot::Constant {
                            value: ScalarValue::Null(data_type.clone()),
                            data_type,
                        });
                    }
                    Some(EnvSlot::Build {
                        table_id,
                        slot: handle,
                        field: u16::try_from(i).ok()?,
                        data_type,
                    })
                };
                let left = lowerer.env.clone();
                if let Some(predicate) = residual_filter {
                    let input = schema.merge(build);
                    let mut bindings = left.clone();
                    for i in 0..build.len() {
                        bindings.push(right(i)?);
                    }
                    lowerer.rebind(bindings);
                    let bound = ExprCompiler::compile_filter(predicate, &input, None).ok()?;
                    lowerer.lower_bound_filter(&bound, &input)?;
                    // A residual may reject a left row that will re-enter
                    // with a NULL build handle. Its masked loads do not
                    // dominate subsequent expressions over those lanes.
                    lowerer.reset_loads(false);
                }
                let mut env = Vec::with_capacity(output_schema.len());
                if let Some((l, r)) = output_projection {
                    for &i in l {
                        env.push(left.get(i)?.clone());
                    }
                    for &i in r {
                        let pos = if let Some(map) = &table.right_col_map {
                            *map.get(i)?
                        } else {
                            i
                        };
                        env.push(right(pos)?);
                    }
                } else {
                    if table.join_type != JoinType::RightSemi {
                        env.extend(left);
                    }
                    if !matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        for i in 0..build.len() {
                            env.push(right(i)?);
                        }
                    }
                }
                if env.len() != output_schema.len() {
                    return None;
                }
                lowerer.rebind(env);
                *schema = output_schema.clone();
                if singleton {
                    slot = None;
                    ProbeKey::Pass
                } else {
                    key
                }
            }
            StreamStep::NotIn(op) => {
                let key = match &op.state {
                    State::Empty => ProbeKey::Pass,
                    State::ContainsNull => ProbeKey::Reject,
                    State::NonEmptyNoKeys => {
                        ProbeKey::NonNull(lowerer.probe_column(op.probe_slot())?.reg)
                    }
                    State::Keys(domain) => {
                        let col = col_ref(schema.field(op.probe_slot()));
                        ProbeKey::lower(&[col], schema, lowerer, &domain.0, true)?
                    }
                };
                let mut env = std::mem::take(&mut lowerer.env);
                env.push(EnvSlot::Constant {
                    value: ScalarValue::Boolean(false),
                    data_type: DataType::Boolean,
                });
                lowerer.rebind(env);
                *schema = Arc::new(op.output_schema().clone());
                start = lowerer.insts_len();
                key
            }
            StreamStep::CandidateJoin(join) => {
                let (k, v, projection) = join.columns();
                let key =
                    ProbeKey::Candidate(lowerer.probe_column(k)?.reg, lowerer.probe_column(v)?.reg);
                project(lowerer, projection)?;
                *schema = join.output_schema().clone();
                start = lowerer.insts_len();
                key
            }
            _ => return None,
        };
        let end = lowerer.insts_len();
        key.registers(|r| external.push((start, *r)));
        if let Some(r) = slot {
            external.extend([(start, r), (end, r)]);
        }
        Some(Self {
            dictionary_column,
            step,
            key,
            residual: start..end,
            slot,
        })
    }

    pub fn relocate(&mut self, map: &[PhysReg]) {
        let relocate = |reg: &mut Reg| *reg = map[usize::from(reg.0)].into();
        self.key.registers(relocate);
        if let Some(r) = &mut self.slot {
            relocate(r);
        }
    }

    pub fn index<'a>(&self, steps: &'a [StreamStep]) -> Option<&'a Lookup> {
        match &steps[self.step] {
            StreamStep::HashJoinProbe { table, .. } => table.index.as_ref(),
            StreamStep::NotIn(op) => match &op.state {
                State::Keys(v) => Some(&v.0),
                _ => None,
            },
            _ => None,
        }
    }
}

pub(super) fn project(lowerer: &mut LaneLowerer, slots: Option<&[usize]>) -> Option<()> {
    let env = if let Some(slots) = slots {
        slots
            .iter()
            .map(|&i| lowerer.env.get(i).cloned())
            .collect::<Option<_>>()?
    } else {
        std::mem::take(&mut lowerer.env)
    };
    lowerer.rebind(env);
    Some(())
}
