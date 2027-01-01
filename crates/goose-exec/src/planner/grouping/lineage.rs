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

//! Structural column lineage from a grouping input's source to its group keys.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::properties::column_slot;

use crate::planner::properties::join_input_slots;

/// How one pipeline step or plan node maps its input columns to its output columns.
pub(crate) enum Hop<'a, T> {
    /// Every column stays in place.
    Keep,
    /// A computed column carries no value. Without `allow_computed` it ends the trace.
    Project {
        exprs: &'a [Expr],
        output: &'a Schema,
        allow_computed: bool,
    },
    /// The listed input slots, or all of them.
    Select {
        slots: Option<&'a [usize]>,
        output: &'a Schema,
    },
    /// Probe columns followed by build columns, before `projection`.
    Probe {
        probe: &'a Schema,
        projection: Option<&'a (Vec<usize>, Vec<usize>)>,
        output: &'a Schema,
        /// Values of the build columns. Missing slots carry none.
        build: Vec<Option<T>>,
    },
}

/// The value of every column of `schema`, holding its own slot.
pub(crate) fn slots(schema: &Schema) -> Vec<Option<usize>> {
    (0..schema.len()).map(Some).collect()
}

/// Carries a value per column of `schema` through `steps` and returns the output schema with
/// the value each output column carries. `enter` sees the schema and values before each step.
/// It returns `None` to end the trace at a step the caller cannot see through.
pub(crate) fn trace<'a, S, T: Copy>(
    steps: impl IntoIterator<Item = S>,
    mut schema: &'a Schema,
    mut columns: Vec<Option<T>>,
    mut enter: impl FnMut(S, &'a Schema, &[Option<T>]) -> Option<Hop<'a, T>>,
) -> Option<(&'a Schema, Vec<Option<T>>)> {
    for step in steps {
        let hop = enter(step, schema, &columns)?;
        let carried = |slot: usize| columns.get(slot).copied().flatten();
        (columns, schema) = match hop {
            Hop::Keep => continue,
            Hop::Project {
                exprs,
                output,
                allow_computed,
            } => {
                let next = exprs
                    .iter()
                    .map(|expr| match column_slot(expr, schema) {
                        Some(slot) => Some(carried(slot)),
                        None => allow_computed.then_some(None),
                    })
                    .collect::<Option<_>>()?;
                (next, output)
            }
            Hop::Select { slots, output } => {
                let next = match slots {
                    Some(slots) => slots.iter().map(|&slot| carried(slot)).collect(),
                    None => columns,
                };
                (next, output)
            }
            Hop::Probe {
                probe,
                projection,
                output,
                build,
            } => {
                let next = (0..output.len())
                    .map(
                        |slot| match join_input_slots(slot, probe.len(), projection) {
                            (Some(left), _) => carried(left),
                            (None, right) => build.get(right?).copied().flatten(),
                        },
                    )
                    .collect();
                (next, output)
            }
        };
    }
    Some((schema, columns))
}

/// Slot of a bare probe key whose values compare losslessly with an integer build key.
pub(crate) fn integer_probe_slot(
    probe: &Expr,
    probe_schema: &Schema,
    build_type: &DataType,
) -> Option<usize> {
    column_slot(probe, probe_schema).filter(|&slot| {
        let ty = &probe_schema.field(slot).data_type;
        ty == build_type
            || matches!(
                (ty, build_type),
                (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32)
            )
    })
}

/// Whether `dt` can be indexed by a single-integer hash join lookup layout.
pub(crate) fn is_single_int_key_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Date32
            | DataType::TimestampMicros
    )
}

/// Static structural check for a single-integer inner `HashJoin` plan node whose build key can
/// stand in for an equal, losslessly comparable probe column once runtime uniqueness is verified.
pub(crate) fn single_integer_inner_plan_keys(
    join_type: JoinType,
    on: &[(Expr, Expr)],
    null_equals_null: &[bool],
    probe_schema: &Schema,
    build_schema: &Schema,
) -> Option<(usize, Option<usize>)> {
    if join_type != JoinType::Inner || null_equals_null.first().copied().unwrap_or(false) {
        return None;
    }
    let [(probe, build)] = on else {
        return None;
    };
    let build_key = column_slot(build, build_schema)?;
    let build_type = &build_schema.field(build_key).data_type;
    if !is_single_int_key_type(build_type) {
        return None;
    }
    Some((
        build_key,
        integer_probe_slot(probe, probe_schema, build_type),
    ))
}
