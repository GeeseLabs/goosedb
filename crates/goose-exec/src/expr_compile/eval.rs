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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::BinaryOpEntry;
use goose_function::ScalarFuncEntry;
use goose_function::select_boolean;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::QueryDeadline;
use goose_vector::StringViewBuilder;
use goose_vector::eval_memory::EvalScratchGuard;

use super::dag::Block;
use super::dag::DagNode;
use super::dag::Op;
use super::*;

pub type Value = Vector;
type Mask<'a> = Option<&'a SelectivityVector>;

#[derive(Clone, Copy)]
pub struct Frame<'a> {
    pub batch: &'a RowVector,
    pub slots: Option<&'a [usize]>,
    pub preserve_dictionaries: bool,
}

impl<'a> Frame<'a> {
    pub(super) fn index(self, slot: usize) -> usize {
        self.slots
            .map_or(slot, |s| s.binary_search(&slot).expect("projected slot"))
    }

    pub(super) fn column(self, slot: usize) -> &'a Value {
        self.batch.column(self.index(slot))
    }
}

pub(crate) fn literal_vector(value: &ScalarValue, len: usize) -> exn::Result<Vector, ExecError> {
    let bytes = match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    };
    goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
    Ok(Vector::new_constant(value.clone(), len))
}

fn copy_try_rows(
    values: &Vector,
    rows: &[u32],
    out: &mut [ScalarValue],
    out_guard: &mut EvalScratchGuard,
) -> exn::Result<(), ExecError> {
    for (i, &row) in rows.iter().enumerate() {
        // Peel dictionaries without cloning constant payloads. NULL
        // rows already have a typed placeholder in the recovery buffer.
        let Some(decoded) = values.decoded_row(i) else {
            continue;
        };
        let bytes = match decoded {
            goose_vector::DecodedRow::Constant(sv) => match sv {
                ScalarValue::Utf8(s) => s.len(),
                ScalarValue::Binary(b) => b.len(),
                ScalarValue::Variant(v) => v.as_bytes().len(),
                _ => 0,
            },
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, index) => {
                views[index].len as usize
            }
            goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, index) => {
                views[index].0.len as usize
            }
            goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, index) => {
                slices[index].len as usize
            }
            goose_vector::DecodedRow::Flat(_, _) => 0,
        };
        out_guard
            .try_reserve_additional(bytes)
            .map_err(ExecError::from_vector)?;
        out[row as usize] = match decoded {
            goose_vector::DecodedRow::Flat(flat, index) => flat.get_scalar(index),
            goose_vector::DecodedRow::Constant(sv) => sv.clone(),
        };
    }
    Ok(())
}

/// Admit the decoded concat peak before materializing any branch. Reordering
/// shares its slabs and arena, so only their retained payload outlives concat.
fn assemble_case(
    target: &DataType,
    parts: &[Vector],
    order: &[u32],
) -> exn::Result<Vector, ExecError> {
    let mut scratch = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active() {
        scratch
            .try_reserve_total(crate::operators::window::concat_workspace_bytes(parts))
            .map_err(ExecError::from_vector)?;
    }
    let vectors: Vec<_> = parts.iter().collect();
    let joined = Vector::concat(target, &vectors).map_err(ExecError::from_vector)?;
    if joined.len() == order.len() && matches!(&joined, Vector::Constant(_)) {
        scratch.transfer_to_scope();
        return Ok(joined);
    }
    let out = joined
        .gather_with_indices(order, &mut None)
        .map_err(ExecError::from_vector)?;
    let retained = match &out {
        Vector::Flat(FlatVector::Variant { arena, .. }) => arena.len(),
        Vector::Flat(FlatVector::Utf8 { .. } | FlatVector::Binary { .. }) => parts
            .iter()
            .map(crate::operators::window::peeled_constant_payload_bytes)
            .sum(),
        _ => 0,
    };
    drop(joined);
    scratch
        .try_resize(retained)
        .map_err(ExecError::from_vector)?;
    scratch.transfer_to_scope();
    Ok(out)
}

pub(crate) fn widen_column(input: &Value, ty: &DataType) -> exn::Result<Value, ExecError> {
    let DataType::Decimal(precision, scale) = *ty else {
        return Ok(input.clone());
    };
    Ok(match input {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => {
            goose_vector::eval_memory::try_reserve_eval_bytes(
                values.len().saturating_mul(size_of::<i128>()),
            )
            .map_err(ExecError::from_vector)?;
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_fn(values.len(), |i| i128::from(values[i])),
                precision,
                scale,
                nulls: nulls.clone(),
            })
        }
        Vector::Constant(c) => match *c.value() {
            ScalarValue::Int64(v) => Vector::new_constant(
                ScalarValue::Decimal128(i128::from(v), precision, scale),
                c.len,
            ),
            ScalarValue::Null(DataType::Int64) => Vector::new_null(ty.clone(), c.len),
            _ => input.clone(),
        },
        Vector::Dictionary(d) if d.values.data_type() == DataType::Int64 => {
            let widened = widen_column(&d.values.to_vector(), ty)?;
            Vector::from_dictionary(d.indices.clone(), widened, d.nulls.clone())
                .map_err(ExecError::from_vector)?
        }
        _ => input.clone(),
    })
}

pub fn bitmap_bytes(len: usize) -> usize {
    len.div_ceil(64) * size_of::<u64>()
}

pub fn selection_alloc(sel: &SelectivityVector) -> Option<(usize, usize)> {
    let mut info = None;
    sel.visit_allocations(|ptr, n| {
        if info.is_none() {
            info = Some((ptr, n));
        }
    });
    info
}

pub fn binary(
    entry: &BinaryOpEntry,
    l: &Vector,
    r: &Vector,
    active: Mask<'_>,
    ty: &DataType,
) -> exn::Result<Vector, ExecError> {
    (entry.eval)(entry.op, l, r, active, ty).map_err(ExecError::from_function)
}

fn logical_decode_bytes(v: &Vector, bits: usize) -> usize {
    match v {
        Vector::Constant(c) => bits * (1 + usize::from(c.value().is_null())),
        _ => v.dictionary_decode_bytes(bits),
    }
}

pub fn scalar(
    entry: &ScalarFuncEntry,
    args: &[Value],
    active: Mask<'_>,
    ty: &DataType,
    n: usize,
    preserve_dictionaries: bool,
) -> exn::Result<Vector, ExecError> {
    let refs: Vec<_> = args.iter().collect();
    if let [Vector::Dictionary(dict), rest @ ..] = refs.as_slice()
        && let Some(out) = if preserve_dictionaries {
            entry.eval_dictionary_any_density(dict, rest, active, ty)
        } else {
            entry.eval_dictionary(dict, rest, active, ty)
        }
        .map_err(ExecError::from_function)?
    {
        return Ok(out);
    }
    // Only kernels which materialize dictionary lanes need decode scratch.
    // LENGTH and case conversion read the original lanes even on dense fallback.
    let mut decoded = EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active()
        && !active.is_some_and(SelectivityVector::is_empty_selection)
    {
        use ScalarFunc::*;
        let flatten = match entry.func {
            Hex | Round => true,
            Abs => !ty.is_unsigned_integer(),
            ExtractYear => active.is_none() && refs[0].data_type() == DataType::Date32,
            ParseJson | TryParseJson => {
                refs[0].data_type() == DataType::Utf8 && refs[0].broadcast_value().is_none()
            }
            VariantTypeof | ArrayLength | ObjectKeys | IsNullValue => {
                refs[0].broadcast_value().is_none()
            }
            _ => false,
        };
        if flatten {
            for input in &refs {
                decoded
                    .try_reserve_additional(input.dictionary_decode_bytes(bitmap_bytes(n)))
                    .map_err(ExecError::from_vector)?;
            }
        }
    }
    // String kernels can apply a selection internally. Defer that step for
    // broadcasts until the scalar result tells us whether codes are needed.
    let variable_mask = ty.is_variable_width()
        && entry.func != ScalarFunc::NullIf
        && active.is_some_and(|m| !m.is_all_selected() && !m.is_empty_selection());
    let defer_mask = variable_mask
        && *ty != DataType::Variant
        && refs.iter().all(|v| matches!(v, Vector::Constant(_)));
    let kernel_active = if defer_mask { None } else { active };
    let mut out = (entry.eval)(&refs, kernel_active, ty, n).map_err(ExecError::from_function)?;
    let apply_mask = match &out {
        Vector::Constant(c) => !c.value().is_null(),
        _ => defer_mask,
    };
    if apply_mask {
        if variable_mask {
            goose_vector::eval_memory::try_reserve_eval_bytes(out.cast_workspace(ty, true))
                .map_err(ExecError::from_vector)?;
        }
        out = out
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(ExecError::from_vector)?;
    }
    Ok(out)
}

struct RunRollback {
    mark: usize,
    armed: bool,
}

impl RunRollback {
    fn enter() -> Self {
        Self {
            mark: goose_vector::eval_memory::held_bytes(),
            armed: goose_vector::eval_memory::is_active(),
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for RunRollback {
    fn drop(&mut self) {
        if self.armed {
            let now = goose_vector::eval_memory::held_bytes();
            goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(self.mark));
        }
    }
}

#[derive(Default)]
struct SlotCharge {
    allocs: Vec<usize>,
    orphan: usize,
    scratch: EvalScratchGuard,
}

pub struct LiveAllocations {
    external: HashSet<usize>,
    // Allocation id -> (number of live slots, share of the original charge).
    live: HashMap<usize, (usize, usize)>,
    scratch: EvalScratchGuard,
}

impl LiveAllocations {
    // Include hash table control bytes, load factor and power-of-two rounding.
    fn table_bytes<T>(entries: usize) -> usize {
        if entries == 0 {
            return 0;
        }
        let buckets = (entries * 8).div_ceil(7).max(4).next_power_of_two();
        buckets * (size_of::<T>() + 1) + 16
    }

    pub fn new(
        frame: Frame<'_>,
        used_slots: &[usize],
        active: Mask<'_>,
    ) -> exn::Result<Self, ExecError> {
        let mask = active.and_then(SelectivityVector::bitmap);
        let mut count = usize::from(mask.is_some());
        for &slot in used_slots {
            frame.column(slot).visit_allocations(&mut |_, _| count += 1);
        }
        let mut scratch = EvalScratchGuard::default();
        scratch
            .try_reserve_total(Self::table_bytes::<usize>(count))
            .map_err(ExecError::from_vector)?;
        let mut external = HashSet::with_capacity(count);
        if let Some(mask) = mask {
            mask.visit_allocation(&mut |id, _| {
                external.insert(id);
            });
        }
        for &slot in used_slots {
            frame.column(slot).visit_allocations(&mut |id, _| {
                external.insert(id);
            });
        }
        Ok(Self {
            external,
            live: HashMap::new(),
            scratch,
        })
    }

    fn retain(
        &mut self,
        value: &Vector,
        mut delta: usize,
        fixed: Option<EvalScratchGuard>,
    ) -> exn::Result<SlotCharge, ExecError> {
        let mut charge = SlotCharge::default();
        let outer = std::ptr::from_ref(value) as usize;
        if self.external.contains(&outer) {
            charge.orphan = delta;
            return Ok(charge);
        }
        let mut count = 0;
        value.visit_allocations(&mut |id, _| {
            if id != outer && !self.external.contains(&id) {
                count += 1;
            }
        });
        let mut temp = EvalScratchGuard::default();
        temp.try_reserve_total(
            Self::table_bytes::<usize>(count) + count * size_of::<(usize, usize)>(),
        )
        .map_err(ExecError::from_vector)?;
        charge
            .scratch
            .try_reserve_total(count * size_of::<usize>())
            .map_err(ExecError::from_vector)?;
        charge.allocs.reserve_exact(count);
        let mut new = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        value.visit_allocations(&mut |id, bytes| {
            if id == outer || self.external.contains(&id) || !seen.insert(id) {
                return;
            }
            charge.allocs.push(id);
            if let Some((refs, _)) = self.live.get_mut(&id) {
                *refs += 1;
            } else {
                new.push((id, bytes));
            }
        });
        // Only transfer the portion of the fixed-width workspace that became
        // new storage. Aliases and buffers metered by their builders already
        // have an owner.
        if let Some(mut fixed) = fixed {
            let bytes = new
                .iter()
                .fold(0usize, |sum, (_, n)| sum.saturating_add(*n));
            fixed
                .try_resize(bytes.saturating_sub(delta))
                .map_err(ExecError::from_vector)?;
            fixed.transfer_to_scope();
            delta = delta.max(bytes);
        }
        // Assign rounding residue to the largest buffer, never to a tiny shared index.
        if let Some(&(largest, _)) = new.iter().max_by_key(|(_, bytes)| *bytes) {
            let capacity = self.live.len() + new.len();
            if capacity > self.live.capacity() {
                self.scratch
                    .try_reserve_total(
                        Self::table_bytes::<usize>(self.external.capacity())
                            + Self::table_bytes::<(usize, usize, usize)>(capacity),
                    )
                    .map_err(ExecError::from_vector)?;
                self.live.reserve(new.len());
            }
            let total = new
                .iter()
                .map(|&(_, bytes)| bytes as u128)
                .sum::<u128>()
                .max(1);
            let mut remaining = delta;
            for (id, bytes) in new {
                let share = (delta as u128 * bytes as u128 / total) as usize;
                remaining -= share;
                self.live.insert(id, (1, share));
            }
            self.live.get_mut(&largest).unwrap().1 += remaining;
        } else {
            charge.orphan = delta;
        }
        Ok(charge)
    }

    fn release(&mut self, charge: SlotCharge) -> usize {
        let mut freed = charge.orphan;
        for id in charge.allocs {
            let (refs, _) = self.live.get_mut(&id).unwrap();
            *refs -= 1;
            if *refs == 0 {
                freed += self.live.remove(&id).unwrap().1;
            }
        }
        freed
    }
}

struct Slot {
    remaining: u32,
    value: Option<Value>,
    charge: SlotCharge,
}

impl Slot {
    fn consume(&mut self) -> Value {
        self.remaining -= 1;
        if self.remaining == 0 {
            self.value.take().unwrap()
        } else {
            self.value.as_ref().unwrap().clone()
        }
    }
}

impl DagBlock {
    pub fn eval(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Vec<Value>, ExecError> {
        let effective = resolve_active(batch, active)?;
        let result = self.run(
            Frame {
                batch,
                slots: None,
                preserve_dictionaries,
            },
            effective.as_deref(),
        );
        // Slots borrow the resolved mask. An intersection is owned by this
        // invocation and survives only if an output shares its validity.
        if goose_vector::eval_memory::is_active()
            && let Some(Cow::Owned(mask)) = effective
            && let Some((ptr, bytes)) = selection_alloc(&mask)
        {
            let mut retained = false;
            if let Ok(columns) = &result {
                for column in columns {
                    column.visit_allocations(&mut |id, _| retained |= id == ptr);
                }
            }
            if !retained {
                drop(mask);
                goose_vector::eval_memory::release_eval_bytes(bytes);
            }
        }
        result
    }

    pub(super) fn one(
        &self,
        batch: &RowVector,
        active: Mask<'_>,
        preserve_dictionaries: bool,
    ) -> exn::Result<Value, ExecError> {
        Ok(self
            .eval(batch, active, preserve_dictionaries)?
            .pop()
            .expect("single expression block"))
    }

    pub fn value(&self, frame: Frame<'_>, active: Mask<'_>) -> exn::Result<Value, ExecError> {
        Ok(self
            .run(frame, active)?
            .pop()
            .expect("single expression block"))
    }

    #[stacksafe::stacksafe]
    pub(super) fn run(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
    ) -> exn::Result<Vec<Value>, ExecError> {
        // Declared before `slots`/`args` so on any error return, `slots` and `args` drop
        // first and `rollback` releases all bytes reserved by this failed invocation.
        let mut rollback = RunRollback::enter();
        let mut slots: Vec<Slot> = Vec::with_capacity(self.nodes.len());
        let mut args = Vec::new();
        // Leaf-only blocks whose every node feeds an output never retire an
        // intermediate slot, so tracking live allocations would only charge
        // scratch overhead without ever freeing bytes mid-run.
        let needs_live_tracking = rollback.armed
            && self.nodes.iter().any(|n| {
                !n.inputs.is_empty()
                    || n.uses == 0
                    || matches!(n.op.as_ref(), Op::ShortPrefixIn(..))
            });
        let mut allocations = needs_live_tracking
            .then(|| LiveAllocations::new(frame, &self.used_slots, active))
            .transpose()?;
        for node in &self.nodes {
            for &id in &node.inputs {
                args.push(slots[id].consume());
            }
            let before = goose_vector::eval_memory::held_bytes();
            let mut fixed = EvalScratchGuard::default();
            let value = if allocations.is_some() {
                node.eval_admitted(frame, active, &mut args, &mut fixed)?
            } else {
                node.eval(frame, active, &mut args)?
            };
            let mut slot = Slot {
                remaining: node.uses,
                value: Some(value),
                charge: SlotCharge::default(),
            };
            if let Some(allocations) = &mut allocations {
                // Register aliases before retiring inputs, even if a later node
                // still has a use of the original slot.
                let delta = goose_vector::eval_memory::held_bytes().saturating_sub(before);
                // NULLIF can retain a new validity bitmap on a borrowed string.
                let metered = !node.output_type.is_variable_width()
                    || node.is_nullif()
                    || matches!(node.op.as_ref(), Op::Cast(_));
                slot.charge = allocations.retain(
                    slot.value.as_ref().unwrap(),
                    delta,
                    metered.then_some(fixed),
                )?;
                let mut freed = 0;
                for (&id, arg) in node.inputs.iter().zip(args.drain(..)) {
                    if slots[id].remaining == 0 {
                        let mut charge = std::mem::take(&mut slots[id].charge);
                        if slot
                            .value
                            .as_ref()
                            .is_some_and(|out| out.shares_storage(&arg))
                        {
                            slot.charge.orphan += std::mem::take(&mut charge.orphan);
                        }
                        freed += allocations.release(charge);
                    }
                }
                if node.uses == 0 {
                    slot.value = None;
                    freed += allocations.release(std::mem::take(&mut slot.charge));
                }
                goose_vector::eval_memory::release_eval_bytes(freed);
            } else {
                args.clear();
            }
            slots.push(slot);
        }
        let outputs = self.outputs.iter().map(|&id| slots[id].consume()).collect();
        rollback.disarm();
        Ok(outputs)
    }

    pub(super) fn on_rows(&self, frame: Frame<'_>, rows: &[u32]) -> exn::Result<Value, ExecError> {
        if rows.len() == frame.batch.num_rows {
            return self.value(frame, None);
        }
        let indices: Vec<_> = self.used_slots.iter().map(|&i| frame.index(i)).collect();
        let batch = frame
            .batch
            .gather_selected(&indices, rows)
            .map_err(ExecError::from_vector)?;
        self.value(
            Frame {
                batch: &batch,
                slots: Some(&self.used_slots),
                preserve_dictionaries: frame.preserve_dictionaries,
            },
            None,
        )
    }

    fn try_eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        ty: &DataType,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        if n == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
            return Ok(Vector::new_null(ty.clone(), n));
        }
        match self.value(frame, active) {
            Err(err) if err.code.is_try_recoverable() => {}
            other => return other,
        }
        let active_len = active.map_or(n, SelectivityVector::active_count);
        let mut out_guard = goose_vector::eval_memory::EvalScratchGuard::default();
        let workspace = active_len
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(n.saturating_mul(std::mem::size_of::<ScalarValue>()));
        out_guard
            .try_reserve_total(workspace)
            .map_err(ExecError::from_vector)?;
        let rows = active.unwrap_or(&SelectivityVector::all(n)).to_indices();
        let mut out = vec![ScalarValue::Null(ty.clone()); n];
        self.recover(
            frame,
            &rows,
            &mut out,
            &mut out_guard,
            QueryDeadline::current(),
            rows.len() == n,
        )?;
        Vector::from_scalars(ty, &out).map_err(ExecError::from_vector)
    }

    fn recover(
        &self,
        frame: Frame<'_>,
        rows: &[u32],
        out: &mut [ScalarValue],
        out_guard: &mut goose_vector::eval_memory::EvalScratchGuard,
        deadline: QueryDeadline,
        known_failed: bool,
    ) -> exn::Result<(), ExecError> {
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline exceeded"));
        }
        if !known_failed {
            let mark = goose_vector::eval_memory::held_bytes();
            match self.on_rows(frame, rows) {
                Ok(values) => {
                    copy_try_rows(&values, rows, out, out_guard)?;
                    drop(values);
                    let now = goose_vector::eval_memory::held_bytes();
                    goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                    return Ok(());
                }
                Err(err) if err.code.is_try_recoverable() => {
                    let now = goose_vector::eval_memory::held_bytes();
                    goose_vector::eval_memory::release_eval_bytes(now.saturating_sub(mark));
                }
                Err(err) => return Err(err),
            }
        }
        if rows.len() > 1 {
            let (left, right) = rows.split_at(rows.len() / 2);
            self.recover(frame, left, out, out_guard, deadline, false)?;
            self.recover(frame, right, out, out_guard, deadline, false)?;
        }
        Ok(())
    }
}

impl DagNode {
    fn is_nullif(&self) -> bool {
        matches!(self.op.as_ref(), Op::ScalarFn(entry) if entry.func == ScalarFunc::NullIf)
    }

    fn eval_admitted(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        args: &mut Vec<Value>,
        fixed: &mut EvalScratchGuard,
    ) -> exn::Result<Value, ExecError> {
        // Dictionary-vs-constant native arithmetic can evaluate on entries and reuse
        // the existing codes, applying any partial active mask only to dictionary validity.
        if let Op::Binary(entry) = self.op.as_ref()
            && entry.op.is_arithmetic()
            && let (Vector::Dictionary(dict), Vector::Constant(_))
            | (Vector::Constant(_), Vector::Dictionary(dict)) = (&args[0], &args[1])
            && dict.values.len() < dict.indices.len()
            && goose_ir::decimal::arithmetic_type(
                &args[0].data_type(),
                entry.op,
                &args[1].data_type(),
            )
            .as_ref()
                == Some(&self.output_type)
        {
            let entries = dict.values.len();
            let bytes = entries
                .saturating_mul(self.output_type.nominal_byte_width())
                .saturating_add(bitmap_bytes(entries));
            // Broadcasts stay scalar. A widening cast of the varying operand
            // can coexist with the result. Fixed-point and integer division
            // read native coefficients without a cast buffer.
            let cast_entries = dict.values.data_type() != self.output_type
                && !matches!(self.output_type, DataType::Decimal(..))
                && !(entry.op == BinaryOp::Div && args.iter().all(|v| v.data_type().is_integer()));
            let partial_mask_bytes =
                if dict.nulls.is_some() && active.is_some_and(|m| !m.is_all_selected()) {
                    bitmap_bytes(frame.batch.num_rows)
                } else {
                    0
                };
            let workspace = if cast_entries {
                bytes.saturating_mul(2)
            } else {
                bytes
            }
            .saturating_add(partial_mask_bytes);
            fixed
                .try_resize(workspace)
                .map_err(ExecError::from_vector)?;
            if let Some(value) =
                goose_function::kernels::eval_dictionary_broadcast(&args[0], entry.op, &args[1])
            {
                let masked = if let Some(mask) = active
                    .filter(|m| !m.is_all_selected())
                    .and_then(SelectivityVector::bitmap)
                {
                    value
                        .with_active_rows(Some(mask))
                        .map_err(ExecError::from_vector)?
                } else {
                    value
                };
                return Ok(masked);
            }
            // An unused or inactive entry may fail. Admit dense evaluation before
            // retrying on referenced rows, preserving their error order.
        }
        fixed
            .try_resize(self.fixed_workspace(frame, active, args))
            .map_err(ExecError::from_vector)?;
        self.eval(frame, active, args)
    }

    // Dense primitive kernels allocate their data and validity directly.
    // Nested blocks, gathers and variable-width builders admit their own
    // storage. A borrowed column needs no workspace.
    fn fixed_workspace(&self, frame: Frame<'_>, active: Mask<'_>, args: &[Value]) -> usize {
        let ty = &self.output_type;
        let n = frame.batch.num_rows;
        let bits = bitmap_bytes(n);
        let partial_active = active.is_some_and(|m| !m.is_all_selected());
        if let Op::Cast(_) = self.op.as_ref() {
            return if active.is_some_and(SelectivityVector::is_empty_selection) {
                0
            } else {
                args[0].cast_workspace(ty, partial_active)
            };
        }
        if ty.is_variable_width() && !self.is_nullif() {
            return 0;
        }
        let all_constants = || args.iter().all(|v| matches!(v, Vector::Constant(_)));
        match self.op.as_ref() {
            Op::Literal(_) | Op::Column(_) | Op::Case { .. } | Op::Try(_) => return 0,
            Op::NullIfValidity(_) if all_constants() => {
                return bits * usize::from(partial_active);
            }
            Op::NullIfValidity(_) => return 3 * bits,
            Op::Binary(entry) if entry.op.is_distinct_comparison() && all_constants() => {
                return if partial_active { 2 * bits } else { 0 };
            }
            Op::IsNull(negated) => {
                if !args[0].may_have_nulls() {
                    return 0;
                }
                let borrowed = matches!(&args[0], Vector::Flat(_));
                return bits * (usize::from(!borrowed) + usize::from(!*negated));
            }
            // Lower and upper comparisons plus their conjunction, each
            // with values and validity. A guard needs two selection masks.
            Op::Between { .. } => return 6 * bits,
            Op::Guard(..) => return 4 * bits,
            Op::AdjustedDecimalProduct(_) => {
                return n.saturating_mul(size_of::<i128>()).saturating_add(bits);
            }
            Op::LiteralIn(set) => return set.projection_workspace(&args[0], active),
            Op::Coalesce(..) if !args[0].may_have_nulls() => {
                return args[0].cast_workspace(ty, partial_active);
            }
            Op::InList(_) | Op::ShortPrefixIn(..) => return 2 * bits,
            _ => {}
        }
        if self.is_nullif() && matches!(&args[0], Vector::Constant(c) if c.value().is_null()) {
            return 0;
        }
        if all_constants() {
            return if !partial_active {
                0
            } else if *ty == DataType::Boolean {
                bits
            } else {
                n.saturating_mul(size_of::<u32>())
            };
        }
        if self.is_nullif() {
            // Equality overlaps the keep mask. Nullable comparisons can
            // also materialize validity before intersecting the two.
            return bits * (2 + usize::from(args.iter().any(|v| v.may_have_nulls())));
        }
        let borrows_decimal_dictionary = |v: &Vector| -> bool {
            match v {
                Vector::Dictionary(d)
                    if d.indices
                        .as_slice()
                        .iter()
                        .all(|&idx| (idx as usize) < d.values.len()) =>
                {
                    match d.values.as_ref() {
                        FlatVector::Decimal128 { .. } => true,
                        FlatVector::Int64 { .. } => !partial_active,
                        _ => false,
                    }
                }
                _ => false,
            }
        };
        let data = if *ty == DataType::Boolean {
            bits
        } else {
            n.saturating_mul(ty.nominal_byte_width())
        };
        let (out_nulls, decoded_operands) = match self.op.as_ref() {
            Op::Binary(entry) if entry.op.is_arithmetic() || entry.op.is_bitwise() => {
                let decimal = matches!(ty, DataType::Decimal(..));
                // True division reads native integer coefficients. Integer DIV
                // and the ordinary primitive kernels first cast to a common type.
                let integer_division =
                    entry.op == BinaryOp::Div && args.iter().all(|v| v.data_type().is_integer());
                let native_division = matches!(entry.op, BinaryOp::IntDiv | BinaryOp::Div)
                    && args
                        .iter()
                        .all(|v| goose_ir::decimal::parts(&v.data_type()).is_some());
                let masked_cast = partial_active && !native_division;
                // Sparse decimal evaluation converts integer inputs before
                // running the fixed-point loop. Dense native kernels read
                // coefficients directly, including integer division.
                let decimal_cast = decimal
                    && !native_division
                    && (goose_ir::decimal::arithmetic_type(
                        &args[0].data_type(),
                        entry.op,
                        &args[1].data_type(),
                    )
                    .as_ref()
                        != Some(ty)
                        || partial_active
                            && (args.iter().any(|v| matches!(v, Vector::Dictionary(_)))
                                || active.is_some_and(|m| m.active_count() < n.div_ceil(2))));
                let fused_div = entry.op == BinaryOp::Div
                    && (!partial_active || native_division)
                    && matches!(&args[1], Vector::Constant(_))
                    && matches!(&args[0], Vector::Flat(FlatVector::Decimal128 { values, .. })
                        if goose_function::kernels::decimal_magnitude_bound(values.as_slice()) <= i64::MAX as u128);
                let decoded = args
                    .iter()
                    .map(|v| {
                        if decimal_cast && v.data_type().is_integer() {
                            return if matches!(v, Vector::Constant(_)) {
                                v.cast_workspace(ty, partial_active)
                            } else {
                                data.saturating_add(bits)
                            };
                        }
                        if fused_div || (decimal && borrows_decimal_dictionary(v)) {
                            return 0;
                        }
                        if decimal || integer_division || v.data_type() == *ty {
                            return v.dictionary_decode_bytes(bits);
                        }
                        if matches!(v, Vector::Constant(_)) && !masked_cast {
                            return 0;
                        }
                        let cast = v.cast_workspace(ty, masked_cast);
                        // A cast that preserves codes must still be decoded at the
                        // promoted width for the primitive slice loop.
                        if matches!(v, Vector::Dictionary(d) if d.values.len() < n)
                            || matches!(v, Vector::Constant(_))
                        {
                            cast.saturating_add(data).saturating_add(bits)
                        } else {
                            cast
                        }
                    })
                    .fold(0usize, usize::saturating_add);
                (bits, decoded)
            }
            Op::Binary(entry) if matches!(entry.op, BinaryOp::And | BinaryOp::Or) => {
                let out_nulls = if partial_active || args.iter().any(|v| v.may_have_nulls()) {
                    bits
                } else {
                    0
                };
                let decoded = args
                    .iter()
                    .map(|v| logical_decode_bytes(v, bits))
                    .fold(0usize, usize::saturating_add);
                (out_nulls, decoded)
            }
            Op::Unary(_) => {
                let out_nulls =
                    if *ty == DataType::Boolean && !partial_active && !args[0].may_have_nulls() {
                        0
                    } else {
                        bits
                    };
                let decoded = args[0].dictionary_decode_bytes(bits);
                (out_nulls, decoded)
            }
            _ => (bits, 0),
        };
        data.saturating_add(out_nulls)
            .saturating_add(decoded_operands)
    }

    pub fn eval(
        &self,
        frame: Frame<'_>,
        active: Mask<'_>,
        args: &mut Vec<Value>,
    ) -> exn::Result<Value, ExecError> {
        let n = frame.batch.num_rows;
        let ty = &self.output_type;
        let bitmap = active.and_then(SelectivityVector::bitmap);
        let result = match self.op.as_ref() {
            Op::Column(i) => return widen_column(frame.column(*i), ty),
            Op::Literal(v) => literal_vector(v, n)?,
            Op::Cast(try_cast) => {
                let cast = if *try_cast {
                    goose_function::cast::eval_try_cast
                } else {
                    goose_function::cast::eval_cast
                };
                cast(&args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Unary(entry) => {
                (entry.eval)(entry.op, &args[0], active, ty).map_err(ExecError::from_function)?
            }
            Op::Binary(entry) => binary(entry, &args[0], &args[1], active, ty)?,
            Op::IsNull(negated) => goose_function::eval_is_null(&args[0], *negated),
            Op::NullIfValidity(negated) => {
                let valid = if let (Vector::Constant(left), Vector::Constant(right)) =
                    (&args[0], &args[1])
                {
                    // Inactive rows are NULL. A non-null constant result
                    // therefore has exactly the active mask as its validity.
                    let is_null = left.value().is_null()
                        || left
                            .value()
                            .sql_partial_cmp(right.value())
                            .is_some_and(|o| o.is_eq());
                    let Some(mask) = bitmap.filter(|_| !is_null) else {
                        return Ok(Vector::new_constant(
                            ScalarValue::Boolean(is_null != *negated),
                            n,
                        ));
                    };
                    mask.clone()
                } else {
                    let mut keep =
                        goose_function::registry::nullif_keep(&args[0], &args[1], active)
                            .map_err(ExecError::from_function)?;
                    if let Some(valid) = args[0].null_bitmap() {
                        keep = keep.intersect(&SelectivityVector::from_bitmap(valid));
                    }
                    keep.into_bitmap()
                };
                Vector::Flat(FlatVector::Boolean {
                    values: if *negated { valid } else { valid.bitwise_not() },
                    nulls: None,
                    len: n,
                })
            }
            Op::Between { ge, le, and, not } => {
                let lower = binary(ge, &args[0], &args[1], active, ty)?;
                let upper = binary(le, &args[0], &args[2], active, ty)?;
                let out = binary(and, &lower, &upper, active, ty)?;
                if let Some(entry) = not {
                    (entry.eval)(entry.op, &out, active, ty).map_err(ExecError::from_function)?
                } else {
                    out
                }
            }
            Op::ScalarFn(entry) => scalar(entry, args, active, ty, n, frame.preserve_dictionaries)?,
            Op::VariantFieldPath(fields, text) => {
                goose_function::variant::eval_variant_field_path(&args[0], fields, *text, active)
                    .map_err(ExecError::from_function)?
            }
            Op::AdjustedDecimalProduct(a) => {
                let factor = &args[0];
                let input = &args[1];
                if let Some(v) = goose_function::kernels::try_adjusted_decimal_product_selected(
                    factor,
                    input,
                    &a.literal,
                    (a.inner.op, a.left_constant),
                    &a.inner_type,
                    ty,
                    bitmap,
                ) {
                    return Ok(v);
                }
                let literal = Vector::new_constant(a.literal.clone(), n);
                let (l, r) = if a.left_constant {
                    (&literal, input)
                } else {
                    (input, &literal)
                };
                // The unfused adjustment stays live until multiplication finishes.
                let mut intermediate = EvalScratchGuard::default();
                let bytes = if matches!(input, Vector::Constant(_)) {
                    input.cast_workspace(&a.inner_type, bitmap.is_some())
                } else {
                    n.saturating_mul(a.inner_type.nominal_byte_width())
                        .saturating_add(bitmap_bytes(n))
                };
                intermediate
                    .try_reserve_total(bytes)
                    .map_err(ExecError::from_vector)?;
                let adjusted = binary(a.inner, l, r, active, &a.inner_type)?;
                let (l, r) = if a.factor_first {
                    (factor, &adjusted)
                } else {
                    (&adjusted, factor)
                };
                binary(a.mul, l, r, active, ty)?
            }
            Op::InList(negated) => dynamic_in(args, *negated, active, n),
            Op::LiteralIn(set) => set.eval_vector(&args[0], active),
            Op::ShortPrefixIn(prefix, fallback) => {
                let result = if frame.slots.is_none() {
                    prefix.eval_vector(frame.batch)
                } else {
                    prefix.eval_input(frame.column(prefix.slot))
                };
                let Some(out) = result else {
                    return fallback.value(frame, active);
                };
                out
            }
            Op::CompiledLike(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::CompiledRegex(matcher) => matcher
                .eval(&args[0], active)
                .map_err(ExecError::from_function)?,
            Op::Guard(entry, right) => {
                let settled = select_boolean(&args[0], entry.op == BinaryOp::Or, active)
                    .map_err(ExecError::from_vector)?;
                let remaining = active
                    .unwrap_or(&SelectivityVector::all(n))
                    .difference(&settled);
                drop(settled);
                if remaining.is_empty_selection() {
                    return Vector::new_constant(ScalarValue::Boolean(entry.op == BinaryOp::Or), n)
                        .with_active_rows(bitmap)
                        .map_err(ExecError::from_vector);
                }
                // The logical kernel builds fresh result words, so no RHS
                // storage survives the combination.
                let _rhs_memory = RunRollback::enter();
                let rhs = right.value(frame, Some(&remaining))?;
                let mut decoded = EvalScratchGuard::default();
                if !matches!((&args[0], &rhs), (Vector::Constant(_), Vector::Constant(_))) {
                    let bits = bitmap_bytes(n);
                    decoded
                        .try_reserve_total(
                            logical_decode_bytes(&args[0], bits)
                                .saturating_add(logical_decode_bytes(&rhs, bits)),
                        )
                        .map_err(ExecError::from_vector)?;
                }
                binary(entry, &args[0], &rhs, active, ty)?
            }
            Op::Coalesce(entry, rest) => {
                let mut remaining = active.cloned().unwrap_or_else(|| SelectivityVector::all(n));
                for arg in rest {
                    let Some(valid) = args.last().unwrap().null_bitmap() else {
                        break;
                    };
                    remaining = remaining.difference(&SelectivityVector::from_bitmap(valid));
                    if remaining.is_empty_selection() {
                        break;
                    }
                    args.push(arg.value(frame, Some(&remaining))?);
                }
                scalar(entry, args, active, ty, n, frame.preserve_dictionaries)?
            }
            Op::Try(block) => return block.try_eval(frame, active, ty),
            Op::Case {
                operand,
                branches,
                otherwise,
                simple,
            } => {
                if let Some(filter) = simple
                    && let Ok(selected) = filter.eval_frame(frame, active)
                {
                    return simple_case(
                        frame,
                        ty,
                        &branches[0].1,
                        otherwise.as_ref(),
                        active,
                        selected,
                    );
                }
                return case(
                    frame,
                    ty,
                    operand.as_ref(),
                    branches,
                    otherwise.as_ref(),
                    active,
                );
            }
        };
        Ok(result)
    }
}

fn dynamic_in(args: &[Value], negated: bool, active: Mask<'_>, n: usize) -> Vector {
    super::matchers::boolean(n, |r| {
        if active.is_some_and(|a| !a.is_selected(r)) || args[0].is_null(r) {
            return None;
        }
        let value = args[0].get_scalar(r);
        let mut result = Some(negated);
        for arg in &args[1..] {
            let item = arg.get_scalar(r);
            if item.is_null() {
                result = None;
            } else if value.sql_partial_cmp(&item).is_some_and(|o| o.is_eq()) {
                return Some(!negated);
            }
        }
        result
    })
}

fn simple_case(
    frame: Frame<'_>,
    ty: &DataType,
    then: &Block,
    otherwise: Option<&Block>,
    active: Mask<'_>,
    selected: SelectivityVector,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let mask = active.and_then(SelectivityVector::bitmap);
    if selected.is_empty_selection() {
        let other = match otherwise {
            Some(b) => b.value(frame, active)?,
            None => return Ok(Vector::new_null(ty.clone(), n)),
        };
        if mask.is_some_and(|m| m.any_set() && !m.all_set()) {
            goose_vector::eval_memory::try_reserve_eval_bytes(other.cast_workspace(ty, true))
                .map_err(ExecError::from_vector)?;
        }
        return other
            .clone()
            .with_active_rows(mask)
            .map_err(ExecError::from_vector);
    }
    // Evaluate `then` strictly on `selected` rows rather than the full `active` set.
    let value = then.value(frame, Some(&selected))?;
    if selected.is_all_selected() {
        return Ok(value);
    }
    let Some(other_block) = otherwise else {
        let bytes = value.cast_workspace(ty, true);
        goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
        return value
            .clone()
            .with_active_rows(selected.bitmap())
            .map_err(ExecError::from_vector);
    };
    let other = other_block.value(frame, active)?;
    if other.is_null(0) {
        let bytes = value.cast_workspace(ty, true);
        goose_vector::eval_memory::try_reserve_eval_bytes(bytes).map_err(ExecError::from_vector)?;
        return value
            .clone()
            .with_active_rows(selected.bitmap())
            .map_err(ExecError::from_vector);
    }
    let mask = selected.into_bitmap();
    let active = active.and_then(SelectivityVector::bitmap);
    let mut scratch = EvalScratchGuard::default();
    let bits = bitmap_bytes(n);
    let validity_bytes = if value.may_have_nulls() { bits } else { 0 };
    let data = match ty {
        DataType::Boolean => bits,
        _ if ty.is_variable_width() => 0, // The view builder admits its own output.
        _ => n.saturating_mul(ty.nominal_byte_width()),
    };
    goose_vector::eval_memory::try_reserve_eval_bytes(data.saturating_add(validity_bytes))
        .map_err(ExecError::from_vector)?;
    // Flattening and transient bitmap complements coexist with the output.
    scratch
        .try_reserve_total(
            crate::operators::window::flatten_workspace_bytes(&value).saturating_add(
                if validity_bytes != 0 || *ty == DataType::Boolean {
                    bits
                } else {
                    0
                },
            ),
        )
        .map_err(ExecError::from_vector)?;
    let mut result = value.try_to_flat_shared().map_err(ExecError::from_vector)?;
    let validity = result.nulls().map(|n| n.bitwise_or(&mask.bitwise_not()));
    let validity = goose_vector::bitmap::combine_nulls(validity.as_ref(), active);
    let len = n;
    let other = other.get_scalar(0);
    macro_rules! select_values {
        ($values:expr, $fallback:expr) => {{
            let mut out = MutableBuffer::with_capacity(len);
            for (r, &v) in $values.as_slice().iter().enumerate() {
                out.push(if mask.is_set(r) { v } else { $fallback });
            }
            *$values = out.freeze();
        }};
    }
    goose_vector::match_primitive_types!(|Kind, Prim|
        match (&mut result, other) {
            #((FlatVector::Kind { values, .. }, ScalarValue::Kind(v)) => select_values!(values, v),)*
            (FlatVector::Decimal128 { values, .. }, ScalarValue::Decimal128(v, ..)) => {
                select_values!(values, v)
            }
            (FlatVector::Boolean { values, .. }, ScalarValue::Boolean(v)) => {
                *values = if v {
                    values.bitwise_or(&mask.bitwise_not())
                } else {
                    values.bitwise_and(&mask)
                };
            }
            (FlatVector::Utf8 { views, buffers, .. }, ScalarValue::Utf8(v)) => {
                let mut out =
                    StringViewBuilder::try_with_capacity(len).map_err(ExecError::from_vector)?;
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append_str(if mask.is_set(r) {
                            views[r].as_str(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Vector::Flat(out.finish()));
            }
            (FlatVector::Binary { views, buffers, .. }, ScalarValue::Binary(v)) => {
                let mut out = goose_vector::BinaryViewBuilder::try_with_capacity(len)
                    .map_err(ExecError::from_vector)?;
                for r in 0..len {
                    if validity.as_ref().is_some_and(|n| !n.is_set(r)) {
                        out.append_null();
                    } else {
                        out.try_append(if mask.is_set(r) {
                            views[r].0.as_bytes(buffers)
                        } else {
                            &v
                        })
                        .map_err(ExecError::from_vector)?;
                    }
                }
                return Ok(Vector::Flat(out.finish()));
            }
            _ => exn::bail!(ExecError::internal("Unexpected simple CASE branch type")),
        }
    );
    Ok(Vector::Flat(result.with_validity(validity)))
}

/// Pre-allocated in-place target buffer for general `CASE WHEN`, eliminating per-branch
/// `Vector::concat` and second `gather_with_indices` permutation copies.
enum CaseTarget {
    Boolean {
        values: MutableBitmap,
        valid: MutableBitmap,
        len: usize,
    },
    Int8 {
        values: MutableBuffer<i8>,
        valid: MutableBitmap,
    },
    Int16 {
        values: MutableBuffer<i16>,
        valid: MutableBitmap,
    },
    Int32 {
        values: MutableBuffer<i32>,
        valid: MutableBitmap,
    },
    Int64 {
        values: MutableBuffer<i64>,
        valid: MutableBitmap,
    },
    UInt8 {
        values: MutableBuffer<u8>,
        valid: MutableBitmap,
    },
    UInt16 {
        values: MutableBuffer<u16>,
        valid: MutableBitmap,
    },
    UInt32 {
        values: MutableBuffer<u32>,
        valid: MutableBitmap,
    },
    UInt64 {
        values: MutableBuffer<u64>,
        valid: MutableBitmap,
    },
    Float32 {
        values: MutableBuffer<f32>,
        valid: MutableBitmap,
    },
    Float64 {
        values: MutableBuffer<f64>,
        valid: MutableBitmap,
    },
    Date32 {
        values: MutableBuffer<i32>,
        valid: MutableBitmap,
    },
    TimestampMicros {
        values: MutableBuffer<i64>,
        valid: MutableBitmap,
    },
    Decimal128 {
        values: MutableBuffer<i128>,
        valid: MutableBitmap,
        precision: u8,
        scale: i8,
    },
    Utf8 {
        views: MutableBuffer<goose_vector::StringView>,
        buffers: Vec<goose_vector::StringBuffer>,
        valid: MutableBitmap,
    },
    Binary {
        views: MutableBuffer<goose_vector::BinaryView>,
        buffers: Vec<goose_vector::StringBuffer>,
        valid: MutableBitmap,
    },
}

impl CaseTarget {
    fn supports(target: &DataType) -> bool {
        matches!(
            target,
            DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
                | DataType::Date32
                | DataType::TimestampMicros
                | DataType::Decimal(..)
                | DataType::Utf8
                | DataType::Binary
        )
    }

    fn try_new(target: &DataType, n: usize) -> exn::Result<Self, ExecError> {
        let bits = bitmap_bytes(n);
        let data_bytes = match target {
            DataType::Boolean => bits,
            DataType::Utf8 | DataType::Binary => {
                n.saturating_mul(size_of::<goose_vector::StringView>())
            }
            _ => n.saturating_mul(target.nominal_byte_width()),
        };
        goose_vector::eval_memory::try_reserve_eval_bytes(data_bytes.saturating_add(bits))
            .map_err(ExecError::from_vector)?;
        let valid = MutableBitmap::new_all_unset(n);
        Ok(match *target {
            DataType::Boolean => Self::Boolean {
                values: MutableBitmap::new_all_unset(n),
                valid,
                len: n,
            },
            DataType::Int8 => Self::Int8 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Int16 => Self::Int16 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Int32 => Self::Int32 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Int64 => Self::Int64 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::UInt8 => Self::UInt8 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::UInt16 => Self::UInt16 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::UInt32 => Self::UInt32 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::UInt64 => Self::UInt64 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Float32 => Self::Float32 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Float64 => Self::Float64 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Date32 => Self::Date32 {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::zeroed(n),
                valid,
            },
            DataType::Decimal(precision, scale) => Self::Decimal128 {
                values: MutableBuffer::zeroed(n),
                valid,
                precision,
                scale,
            },
            DataType::Utf8 => Self::Utf8 {
                views: MutableBuffer::zeroed(n),
                buffers: Vec::new(),
                valid,
            },
            DataType::Binary => Self::Binary {
                views: MutableBuffer::zeroed(n),
                buffers: Vec::new(),
                valid,
            },
            _ => unreachable!("CaseTarget::supports checked"),
        })
    }

    fn is_fixed_width(&self) -> bool {
        !matches!(self, Self::Utf8 { .. } | Self::Binary { .. })
    }

    /// Scatters `src` (length `rows.len()`) directly into target positions `rows`.
    fn scatter(&mut self, rows: &[u32], src: &Vector) -> exn::Result<(), ExecError> {
        debug_assert_eq!(rows.len(), src.len());
        macro_rules! scatter_prim {
            ($dst:expr, $valid:expr, $kind:ident) => {{
                let slice = $dst.as_mut_slice();
                match src {
                    Vector::Constant(c) => {
                        if let ScalarValue::$kind(v) = *c.value() {
                            for &r in rows {
                                let idx = r as usize;
                                slice[idx] = v;
                                $valid.set(idx);
                            }
                        }
                    }
                    Vector::Flat(FlatVector::$kind { values, nulls }) => {
                        let sv = values.as_slice();
                        match nulls {
                            None => {
                                for (i, &r) in rows.iter().enumerate() {
                                    let idx = r as usize;
                                    slice[idx] = sv[i];
                                    $valid.set(idx);
                                }
                            }
                            Some(n) => {
                                for (i, &r) in rows.iter().enumerate() {
                                    if n.is_set(i) {
                                        let idx = r as usize;
                                        slice[idx] = sv[i];
                                        $valid.set(idx);
                                    }
                                }
                            }
                        }
                    }
                    Vector::Dictionary(d) => {
                        let FlatVector::$kind { values, nulls: vn } = d.values.as_ref() else {
                            exn::bail!(ExecError::internal("Mismatched CASE branch dictionary"));
                        };
                        let sv = values.as_slice();
                        let codes = d.indices.as_slice();
                        for (i, &r) in rows.iter().enumerate() {
                            if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let code = codes[i] as usize;
                            if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                continue;
                            }
                            let idx = r as usize;
                            slice[idx] = sv[code];
                            $valid.set(idx);
                        }
                    }
                    _ => exn::bail!(ExecError::internal("Mismatched CASE branch type")),
                }
            }};
        }

        match self {
            Self::Boolean { values, valid, .. } => match src {
                Vector::Constant(c) => {
                    if let ScalarValue::Boolean(b) = *c.value() {
                        for &r in rows {
                            let idx = r as usize;
                            if b {
                                values.set(idx);
                            }
                            valid.set(idx);
                        }
                    }
                }
                Vector::Flat(FlatVector::Boolean {
                    values: sv, nulls, ..
                }) => {
                    for (i, &r) in rows.iter().enumerate() {
                        if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                            let idx = r as usize;
                            if sv.is_set(i) {
                                values.set(idx);
                            }
                            valid.set(idx);
                        }
                    }
                }
                Vector::Dictionary(d) => {
                    let FlatVector::Boolean {
                        values: sv,
                        nulls: vn,
                        ..
                    } = d.values.as_ref()
                    else {
                        exn::bail!(ExecError::internal("Mismatched CASE Boolean dictionary"));
                    };
                    let codes = d.indices.as_slice();
                    for (i, &r) in rows.iter().enumerate() {
                        if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                            continue;
                        }
                        let code = codes[i] as usize;
                        if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                            continue;
                        }
                        let idx = r as usize;
                        if sv.is_set(code) {
                            values.set(idx);
                        }
                        valid.set(idx);
                    }
                }
                _ => exn::bail!(ExecError::internal("Mismatched CASE Boolean branch")),
            },
            Self::Int8 { values, valid } => scatter_prim!(values, valid, Int8),
            Self::Int16 { values, valid } => scatter_prim!(values, valid, Int16),
            Self::Int32 { values, valid } => scatter_prim!(values, valid, Int32),
            Self::Int64 { values, valid } => scatter_prim!(values, valid, Int64),
            Self::UInt8 { values, valid } => scatter_prim!(values, valid, UInt8),
            Self::UInt16 { values, valid } => scatter_prim!(values, valid, UInt16),
            Self::UInt32 { values, valid } => scatter_prim!(values, valid, UInt32),
            Self::UInt64 { values, valid } => scatter_prim!(values, valid, UInt64),
            Self::Float32 { values, valid } => scatter_prim!(values, valid, Float32),
            Self::Float64 { values, valid } => scatter_prim!(values, valid, Float64),
            Self::Date32 { values, valid } => scatter_prim!(values, valid, Date32),
            Self::TimestampMicros { values, valid } => {
                scatter_prim!(values, valid, TimestampMicros)
            }
            Self::Decimal128 { values, valid, .. } => {
                let slice = values.as_mut_slice();
                match src {
                    Vector::Constant(c) => {
                        if let ScalarValue::Decimal128(v, ..) = *c.value() {
                            for &r in rows {
                                let idx = r as usize;
                                slice[idx] = v;
                                valid.set(idx);
                            }
                        }
                    }
                    Vector::Flat(FlatVector::Decimal128 {
                        values: sv, nulls, ..
                    }) => {
                        let s = sv.as_slice();
                        for (i, &r) in rows.iter().enumerate() {
                            if nulls.as_ref().is_none_or(|n| n.is_set(i)) {
                                let idx = r as usize;
                                slice[idx] = s[i];
                                valid.set(idx);
                            }
                        }
                    }
                    Vector::Dictionary(d) => {
                        let FlatVector::Decimal128 {
                            values: sv,
                            nulls: vn,
                            ..
                        } = d.values.as_ref()
                        else {
                            exn::bail!(ExecError::internal("Mismatched CASE Decimal dictionary"));
                        };
                        let s = sv.as_slice();
                        let codes = d.indices.as_slice();
                        for (i, &r) in rows.iter().enumerate() {
                            if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let code = codes[i] as usize;
                            if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                continue;
                            }
                            let idx = r as usize;
                            slice[idx] = s[code];
                            valid.set(idx);
                        }
                    }
                    _ => exn::bail!(ExecError::internal("Mismatched CASE Decimal branch")),
                }
            }
            Self::Utf8 {
                views,
                buffers,
                valid,
            } => {
                let dst = views.as_mut_slice();
                match src {
                    Vector::Constant(c) => {
                        if let ScalarValue::Utf8(s) = c.value() {
                            let bytes = s.as_bytes();
                            let view = if bytes.len() <= goose_vector::StringView::INLINE_MAX {
                                goose_vector::StringView::new_inline(bytes)
                            } else {
                                goose_vector::eval_memory::try_reserve_eval_bytes(bytes.len())
                                    .map_err(ExecError::from_vector)?;
                                let buf_idx = u32::try_from(buffers.len()).map_err(|_| {
                                    ExecError::internal("CASE Utf8 buffer index overflow")
                                })?;
                                buffers.push(goose_vector::StringBuffer::from(bytes.to_vec()));
                                goose_vector::StringView::new_out_of_line(bytes, buf_idx, 0)
                            };
                            for &r in rows {
                                let idx = r as usize;
                                dst[idx] = view;
                                valid.set(idx);
                            }
                        }
                    }
                    Vector::Flat(FlatVector::Utf8 {
                        views: sv,
                        buffers: sb,
                        nulls,
                    }) => {
                        let base_buf = u32::try_from(buffers.len())
                            .map_err(|_| ExecError::internal("CASE Utf8 buffer index overflow"))?;
                        let mut remap_needed = false;
                        for (i, &r) in rows.iter().enumerate() {
                            if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let mut v = sv[i];
                            if !v.is_inline() {
                                remap_needed = true;
                                let (old_buf, _) = v.out_of_line_loc();
                                v.set_buf_idx(base_buf + old_buf);
                            }
                            let idx = r as usize;
                            dst[idx] = v;
                            valid.set(idx);
                        }
                        if remap_needed {
                            goose_vector::eval_memory::try_reserve_eval_bytes(
                                sb.len()
                                    .saturating_mul(size_of::<goose_vector::StringBuffer>()),
                            )
                            .map_err(ExecError::from_vector)?;
                            buffers.extend(sb.iter().cloned());
                        }
                    }
                    Vector::Dictionary(d) => {
                        let FlatVector::Utf8 {
                            views: sv,
                            buffers: sb,
                            nulls: vn,
                        } = d.values.as_ref()
                        else {
                            exn::bail!(ExecError::internal("Mismatched CASE Utf8 dictionary"));
                        };
                        let base_buf = u32::try_from(buffers.len())
                            .map_err(|_| ExecError::internal("CASE Utf8 buffer index overflow"))?;
                        let mut remap_needed = false;
                        let codes = d.indices.as_slice();
                        for (i, &r) in rows.iter().enumerate() {
                            if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let code = codes[i] as usize;
                            if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                continue;
                            }
                            let mut v = sv[code];
                            if !v.is_inline() {
                                remap_needed = true;
                                let (old_buf, _) = v.out_of_line_loc();
                                v.set_buf_idx(base_buf + old_buf);
                            }
                            let idx = r as usize;
                            dst[idx] = v;
                            valid.set(idx);
                        }
                        if remap_needed {
                            goose_vector::eval_memory::try_reserve_eval_bytes(
                                sb.len()
                                    .saturating_mul(size_of::<goose_vector::StringBuffer>()),
                            )
                            .map_err(ExecError::from_vector)?;
                            buffers.extend(sb.iter().cloned());
                        }
                    }
                    _ => exn::bail!(ExecError::internal("Mismatched CASE Utf8 branch")),
                }
            }
            Self::Binary {
                views,
                buffers,
                valid,
            } => {
                let dst = views.as_mut_slice();
                match src {
                    Vector::Constant(c) => {
                        if let ScalarValue::Binary(bytes) = c.value() {
                            let view = if bytes.len() <= goose_vector::StringView::INLINE_MAX {
                                goose_vector::BinaryView::from(
                                    goose_vector::StringView::new_inline(bytes),
                                )
                            } else {
                                goose_vector::eval_memory::try_reserve_eval_bytes(bytes.len())
                                    .map_err(ExecError::from_vector)?;
                                let buf_idx = u32::try_from(buffers.len()).map_err(|_| {
                                    ExecError::internal("CASE Binary buffer index overflow")
                                })?;
                                buffers.push(goose_vector::StringBuffer::from(bytes.clone()));
                                goose_vector::BinaryView::from(
                                    goose_vector::StringView::new_out_of_line(bytes, buf_idx, 0),
                                )
                            };
                            for &r in rows {
                                let idx = r as usize;
                                dst[idx] = view;
                                valid.set(idx);
                            }
                        }
                    }
                    Vector::Flat(FlatVector::Binary {
                        views: sv,
                        buffers: sb,
                        nulls,
                    }) => {
                        let base_buf = u32::try_from(buffers.len()).map_err(|_| {
                            ExecError::internal("CASE Binary buffer index overflow")
                        })?;
                        let mut remap_needed = false;
                        for (i, &r) in rows.iter().enumerate() {
                            if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let mut v = sv[i].0;
                            if !v.is_inline() {
                                remap_needed = true;
                                let (old_buf, _) = v.out_of_line_loc();
                                v.set_buf_idx(base_buf + old_buf);
                            }
                            let idx = r as usize;
                            dst[idx] = goose_vector::BinaryView::from(v);
                            valid.set(idx);
                        }
                        if remap_needed {
                            goose_vector::eval_memory::try_reserve_eval_bytes(
                                sb.len()
                                    .saturating_mul(size_of::<goose_vector::StringBuffer>()),
                            )
                            .map_err(ExecError::from_vector)?;
                            buffers.extend(sb.iter().cloned());
                        }
                    }
                    Vector::Dictionary(d) => {
                        let FlatVector::Binary {
                            views: sv,
                            buffers: sb,
                            nulls: vn,
                        } = d.values.as_ref()
                        else {
                            exn::bail!(ExecError::internal("Mismatched CASE Binary dictionary"));
                        };
                        let base_buf = u32::try_from(buffers.len()).map_err(|_| {
                            ExecError::internal("CASE Binary buffer index overflow")
                        })?;
                        let mut remap_needed = false;
                        let codes = d.indices.as_slice();
                        for (i, &r) in rows.iter().enumerate() {
                            if d.nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                                continue;
                            }
                            let code = codes[i] as usize;
                            if vn.as_ref().is_some_and(|n| !n.is_set(code)) {
                                continue;
                            }
                            let mut v = sv[code].0;
                            if !v.is_inline() {
                                remap_needed = true;
                                let (old_buf, _) = v.out_of_line_loc();
                                v.set_buf_idx(base_buf + old_buf);
                            }
                            let idx = r as usize;
                            dst[idx] = goose_vector::BinaryView::from(v);
                            valid.set(idx);
                        }
                        if remap_needed {
                            goose_vector::eval_memory::try_reserve_eval_bytes(
                                sb.len()
                                    .saturating_mul(size_of::<goose_vector::StringBuffer>()),
                            )
                            .map_err(ExecError::from_vector)?;
                            buffers.extend(sb.iter().cloned());
                        }
                    }
                    _ => exn::bail!(ExecError::internal("Mismatched CASE Binary branch")),
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Vector {
        let finalize_nulls = |valid: MutableBitmap| {
            let bm = valid.freeze();
            if bm.all_set() { None } else { Some(bm) }
        };
        Vector::Flat(match self {
            Self::Boolean { values, valid, len } => FlatVector::Boolean {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
                len,
            },
            Self::Int8 { values, valid } => FlatVector::Int8 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Int16 { values, valid } => FlatVector::Int16 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Int32 { values, valid } => FlatVector::Int32 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Int64 { values, valid } => FlatVector::Int64 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::UInt8 { values, valid } => FlatVector::UInt8 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::UInt16 { values, valid } => FlatVector::UInt16 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::UInt32 { values, valid } => FlatVector::UInt32 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::UInt64 { values, valid } => FlatVector::UInt64 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Float32 { values, valid } => FlatVector::Float32 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Float64 { values, valid } => FlatVector::Float64 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Date32 { values, valid } => FlatVector::Date32 {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::TimestampMicros { values, valid } => FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls: finalize_nulls(valid),
            },
            Self::Decimal128 {
                values,
                valid,
                precision,
                scale,
            } => FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls: finalize_nulls(valid),
            },
            Self::Utf8 {
                views,
                buffers,
                valid,
            } => FlatVector::Utf8 {
                views: views.freeze(),
                buffers: Arc::new(buffers),
                nulls: finalize_nulls(valid),
            },
            Self::Binary {
                views,
                buffers,
                valid,
            } => FlatVector::Binary {
                views: views.freeze(),
                buffers: Arc::new(buffers),
                nulls: finalize_nulls(valid),
            },
        })
    }
}

pub fn case(
    frame: Frame<'_>,
    target: &DataType,
    operand: Option<&Block>,
    branches: &[(Block, Block)],
    otherwise: Option<&Block>,
    active: Mask<'_>,
) -> exn::Result<Value, ExecError> {
    let n = frame.batch.num_rows;
    let use_in_place = CaseTarget::supports(target);
    let mut scratch = EvalScratchGuard::default();
    let index_lists = if use_in_place { 2 } else { 3 } + usize::from(operand.is_some());
    scratch
        .try_reserve_total(
            n.saturating_mul(index_lists * size_of::<u32>())
                .saturating_add(bitmap_bytes(n).saturating_mul(4)),
        )
        .map_err(ExecError::from_vector)?;
    let mut remaining = active
        .cloned()
        .map_or_else(|| Bitmap::new_all_set(n), SelectivityVector::into_bitmap);
    let eval = |block: &Block, rows: &[u32]| block.on_rows(frame, rows);
    let indices = |bits: &Bitmap| {
        let mut rows = Vec::with_capacity(bits.count_ones());
        rows.extend(bits.iter_set_bits().map(|r| r as u32));
        rows
    };
    let operand_mark = goose_vector::eval_memory::held_bytes();
    let mut base = match operand {
        Some(e) if remaining.any_set() => Some(eval(e, &indices(&remaining))?),
        _ => None,
    };
    let mut operand_bytes = goose_vector::eval_memory::held_bytes().saturating_sub(operand_mark);
    let mut replacement_bytes = if matches!(base.as_ref(), Some(Vector::Flat(f)) if !f.data_type().is_variable_width())
    {
        std::mem::take(&mut operand_bytes)
    } else {
        0
    };

    // Fast path: in-place target buffer scatter (zero concat / zero second gather).
    let mut writer: Option<CaseTarget> = None;
    let mut single_full: Option<Vector> = None;
    // Fallback path for Variant / nested types not handled by `CaseTarget`.
    let mut order = if use_in_place {
        Vec::new()
    } else {
        vec![u32::MAX; n]
    };
    let mut parts = Vec::new();
    let mut written = 0u32;

    let mut assign = |value: &Block, rows: &[u32]| -> exn::Result<(), ExecError> {
        if rows.is_empty() {
            return Ok(());
        }
        if use_in_place {
            if writer.is_none() && rows.len() == n {
                let v = eval(value, rows)?;
                let v = if v.data_type() == *target {
                    v
                } else {
                    goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
                };
                single_full = Some(v);
                written = n as u32;
                return Ok(());
            }
            if writer.is_none() {
                writer = Some(CaseTarget::try_new(target, n)?);
            }
            let target_buf = writer.as_mut().unwrap();
            let mark = goose_vector::eval_memory::held_bytes();
            let v = eval(value, rows)?;
            let v = if v.data_type() == *target {
                v
            } else {
                goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
            };
            target_buf.scatter(rows, &v)?;
            let fixed = target_buf.is_fixed_width();
            drop(v);
            if fixed {
                goose_vector::eval_memory::release_eval_bytes(
                    goose_vector::eval_memory::held_bytes().saturating_sub(mark),
                );
            }
            written += rows.len() as u32;
            return Ok(());
        }
        let v = eval(value, rows)?;
        let v = if v.data_type() == *target {
            v
        } else {
            goose_function::cast_vector(&v, target).map_err(ExecError::from_vector)?
        };
        for &r in rows {
            order[r as usize] = written;
            written += 1;
        }
        parts.push(v);
        Ok(())
    };

    for (when, then) in branches {
        if !remaining.any_set() {
            break;
        }
        let pending = indices(&remaining);
        let mark = goose_vector::eval_memory::held_bytes();
        let value = eval(when, &pending)?;
        let mut matched = Vec::with_capacity(pending.len());
        let mut rest = MutableBitmap::new_all_unset(n);
        let mut base_rest = Vec::with_capacity(if base.is_some() { pending.len() } else { 0 });
        let comparison = base
            .as_ref()
            .and_then(|v| {
                goose_function::eval_cmp_selection_with_active(
                    v,
                    goose_ir::BinaryOp::Eq,
                    &value,
                    None,
                )
                .ok()
            })
            .map(|s| s.into_bitmap());
        let bools = if base.is_none() {
            Some(value.to_flat())
        } else {
            None
        };
        for (i, &row) in pending.iter().enumerate() {
            let yes = match (&comparison, &bools) {
                (Some(mask), _) => mask.is_set(i),
                (_, Some(FlatVector::Boolean { values, nulls, .. })) => {
                    values.is_set(i) && nulls.as_ref().is_none_or(|n| n.is_set(i))
                }
                _ => base.as_ref().is_some_and(|v| {
                    v.get_scalar(i)
                        .sql_partial_cmp(&value.get_scalar(i))
                        .is_some_and(|o| o.is_eq())
                }),
            };
            if !yes {
                rest.set(row as usize);
            }
            if yes {
                matched.push(row);
            } else if base.is_some() {
                base_rest.push(i as u32);
            }
        }
        drop((comparison, bools, value));
        goose_vector::eval_memory::release_eval_bytes(
            goose_vector::eval_memory::held_bytes().saturating_sub(mark),
        );
        assign(then, &matched)?;
        remaining = rest.freeze();
        if let Some(v) = &mut base
            && !matched.is_empty()
            && !base_rest.is_empty()
        {
            let mark = goose_vector::eval_memory::held_bytes();
            *v = v
                .gather_with_indices(&base_rest, &mut None)
                .map_err(ExecError::from_vector)?;
            let bytes = goose_vector::eval_memory::held_bytes().saturating_sub(mark);
            goose_vector::eval_memory::release_eval_bytes(replacement_bytes);
            replacement_bytes = bytes;
        }
    }
    drop(base);
    goose_vector::eval_memory::release_eval_bytes(operand_bytes.saturating_add(replacement_bytes));
    if let Some(value) = otherwise {
        assign(value, &indices(&remaining))?;
    }
    if use_in_place {
        if let Some(full) = single_full {
            return Ok(full);
        }
        return Ok(match writer {
            Some(w) => w.finish(),
            None => Vector::new_null(target.clone(), n),
        });
    }
    if parts.is_empty() {
        return Ok(Vector::new_null(target.clone(), n));
    }
    if parts.len() == 1 && written as usize == n {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != n {
        parts.push(Vector::new_null(target.clone(), 1));
        for v in &mut order {
            if *v == u32::MAX {
                *v = written;
            }
        }
    }
    assemble_case(target, &parts, &order)
}
