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

//! Replace the scan under an ungrouped MIN/MAX with the endpoints its source proves.
//!
//! Two witness rows hold the smallest and the largest value of each aggregated column.
//! MIN and MAX over them equal MIN and MAX over the whole scan, so the ordinary
//! single or partial aggregate runs unchanged without decoding a data page.

use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::ColumnEndpoints;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::GroupingRequest;
use super::bare_column_index;
use crate::ProfileOperatorKind as Kind;
use crate::engine::ExecutionContext;
use crate::engine::steps::PipelineSource;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::SpillableBatchBuffer;

/// Returns a source of witness rows when every aggregate is a plain MIN or MAX of a
/// scanned column and the table proves each column's endpoints for an unfiltered scan.
pub fn witness_source(
    req: &GroupingRequest<'_, '_>,
    runtime_filters: &[RuntimeFilter],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Option<PipelineSource<'static>>, ExecError> {
    let PhysicalPlan::Scan { spec } = req.input else {
        return Ok(None);
    };
    // A distributed worker opens only the footers of the files it owns. Proving the
    // whole table there would read every footer on every worker.
    if ctx.worker_shard.is_some()
        || !req.group_exprs.is_empty()
        || !req.default_groups.is_empty()
        || req.positional_input.is_some()
        || req.aggr_exprs.is_empty()
        || !matches!(req.mode, HashAggMode::Single | HashAggMode::Partial)
        || !runtime_filters.is_empty()
        || !spec.filters.is_empty()
        || !spec.key_sets.is_empty()
        || spec.limit.is_some()
    {
        return Ok(None);
    }
    let Some(table) = ctx.catalog.get(&spec.table_name) else {
        return Ok(None);
    };
    let schema = req.input.schema();
    // Every aggregate must qualify before any metadata is read. A projected column that
    // no aggregate reads would otherwise skip the checks its scan performs.
    let Some(slots) = aggregated_slots(req.aggr_exprs, &schema) else {
        return Ok(None);
    };
    if slots.len() != schema.len() {
        return Ok(None);
    }
    let Some(names) = slots
        .iter()
        .map(|&slot| source_column(table.as_ref(), spec, &schema, slot))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };

    let _deadline = ctx.config.query_deadline.enter();
    let scan_budget = if ctx.config.scan_byte_budget.read_cancellation().is_some() {
        ctx.config.scan_byte_budget.clone()
    } else if let Some(flag) = ctx.shared_cancelled() {
        ctx.config.scan_byte_budget.tracked_child(None, Some(flag))
    } else {
        ctx.config.scan_byte_budget.clone()
    };
    let _scan_budget = scan_budget.enter();
    let interrupt = || {
        ctx.check_cancelled()
            .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message.clone())))
    };
    // The source admits the variable-width values it copies; under memory pressure the
    // scan proceeds instead.
    let mut charge = MemoryReservation::new(ctx.memory_pool.clone(), "Scan extrema witness");
    let mut reserve = |bytes: usize| charge.try_grow(bytes).is_ok();
    let mut columns: Vec<Option<ColumnEndpoints>> = vec![None; schema.len()];
    for (&slot, name) in slots.iter().zip(&names) {
        let Some(endpoints) = table
            .exact_column_endpoints(name, &interrupt, &mut reserve)
            .map_err(ExecError::from_io)?
        else {
            return Ok(None);
        };
        let data_type = &schema.field(slot).data_type;
        if let ColumnEndpoints::Range { min, max } = &endpoints
            && (min.data_type() != *data_type || max.data_type() != *data_type)
        {
            return Ok(None);
        }
        columns[slot] = Some(endpoints);
    }

    // No non-NULL value anywhere: MIN and MAX of zero rows are NULL.
    let rows = if columns
        .iter()
        .flatten()
        .any(|endpoints| matches!(endpoints, ColumnEndpoints::Range { .. }))
    {
        2
    } else {
        0
    };
    // Building a column copies its values, so both copies are admitted until the values
    // are dropped. Only one column is ever held twice.
    let mut copies = MemoryReservation::new(ctx.memory_pool.clone(), "Scan extrema witness");
    let mut vectors = Vec::with_capacity(schema.len());
    for (field, column) in schema.fields.iter().zip(columns) {
        let values = match column {
            Some(ColumnEndpoints::Range { min, max }) => vec![min, max],
            // A NULL would contradict a non-nullable field's declared contract.
            _ if rows > 0 && !field.nullable => return Ok(None),
            _ => vec![ScalarValue::Null(field.data_type.clone()); rows],
        };
        let scalar_bytes: usize = values.iter().map(payload_bytes).sum();
        let copy_bytes = scalar_bytes.saturating_add(values.len().saturating_mul(16));
        if copies.try_grow(copy_bytes).is_err() {
            return Ok(None);
        }
        // Build variable-width vectors with exact byte capacity so two large (>512 KiB)
        // endpoints never trigger multiple 1 MiB StringView/BinaryView chunk allocations.
        let vector = match field.data_type {
            goose_ir::DataType::Utf8 => {
                let mut builder = goose_vector::StringViewBuilder::with_capacity_and_bytes(
                    values.len(),
                    scalar_bytes,
                );
                for scalar in &values {
                    match scalar {
                        ScalarValue::Null(_) => builder.append_null(),
                        ScalarValue::Utf8(s) => builder.append_str(s),
                        _ => return Ok(None),
                    }
                }
                Vector::Flat(builder.finish())
            }
            goose_ir::DataType::Binary => {
                let mut builder = goose_vector::BinaryViewBuilder::with_capacity_and_bytes(
                    values.len(),
                    scalar_bytes,
                );
                for scalar in &values {
                    match scalar {
                        ScalarValue::Null(_) => builder.append_null(),
                        ScalarValue::Binary(b) => {
                            builder.try_append(b).map_err(ExecError::from_vector)?;
                        }
                        _ => return Ok(None),
                    }
                }
                Vector::Flat(builder.finish())
            }
            _ => Vector::from_scalars(&field.data_type, &values).map_err(ExecError::from_vector)?,
        };
        drop(values);
        charge.shrink(scalar_bytes);
        vectors.push(vector);
    }
    drop(charge);
    let metrics = OperatorMetrics::new_arc();
    // Optional witness must never spill (replay would run without a pool); if the pool
    // refuses the in-memory batch, fall back to scanning.
    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        None,
        Arc::clone(&metrics),
        "ScanExtrema",
    );
    if rows > 0 {
        let batch = RowVector::new_with_rows(Arc::new(schema.clone()), vectors, rows)
            .map_err(ExecError::from_vector)?;
        // The witness takes over the admitted bytes. Whatever else it needs is charged
        // here; if the pool refuses, the scan proceeds instead.
        match buffer.push_with_charge(batch, Some(&mut copies)) {
            Ok(()) => {}
            Err(error) if error.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
            Err(error) => return Err(error),
        }
    }
    drop(copies);
    let batches = buffer.finish()?;

    // Admitted: the witness now stands for the scan.
    ctx.register_flow_scan(spec, &metrics);
    // The scan contributes no bytes, but counts toward the planned whole-query total.
    if let Some(scans) = &ctx.scan_occurrences {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || Some(0),
        );
    }
    Ok(Some(PipelineSource::Materialized {
        batches,
        schema,
        metrics,
        preserved_metrics: None,
        profile_kind: Kind::Scan {
            table_name: spec.table_name.clone(),
        },
        rf_meta: Default::default(),
        name: format!(
            "MorselScanExec ({}) [extrema from metadata]",
            spec.table_name
        ),
        children_profiles: Vec::new(),
    }))
}

/// The distinct scan slots of a list of plain MIN and MAX aggregates over bare columns.
fn aggregated_slots(aggr_exprs: &[goose_ir::Expr], schema: &Schema) -> Option<Vec<usize>> {
    let mut slots = Vec::with_capacity(aggr_exprs.len());
    for expr in aggr_exprs {
        // Leave invalid aggregates to the ordinary path, which reports the error.
        let agg = AggSpec::from_expr(expr, schema).ok()?;
        if !matches!(agg.func, AggFunc::Min | AggFunc::Max)
            || agg.distinct
            || agg.filter_expr.is_some()
            || !agg.order_by.is_empty()
            || agg.extra_arg.is_some()
            || agg.input_type != agg.output_type
        {
            return None;
        }
        slots.push(bare_column_index(agg.arg_expr.as_ref()?, schema)?);
    }
    slots.sort_unstable();
    slots.dedup();
    Some(slots)
}

/// The source column behind an output slot, when its name and type match the scan's.
fn source_column<'t>(
    table: &'t dyn TableSource,
    spec: &TableScanSpec,
    schema: &Schema,
    slot: usize,
) -> Option<&'t str> {
    let physical = match &spec.projection {
        Some(projection) => *projection.get(slot)?,
        None => slot,
    };
    let source = table.scan_schema().fields.get(physical)?;
    let field = schema.field(slot);
    (source.name == field.name && source.data_type == field.data_type)
        .then_some(source.name.as_str())
}

/// Variable-width bytes of one value, which the source admitted before copying it.
fn payload_bytes(value: &ScalarValue) -> usize {
    match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => b.len(),
        _ => 0,
    }
}
