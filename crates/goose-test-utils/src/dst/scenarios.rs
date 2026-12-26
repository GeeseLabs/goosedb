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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use goose_exec::pool::MorselThreadPool;
use goose_exec::pool::QuantumStep;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::runtime::EntropyDomain;
use goose_ir::runtime::EventKind;
use goose_ir::runtime::FaultPoint;
use goose_ir::runtime::SimConfig;
use goose_ir::runtime::SimEvent;
use goose_ir::runtime::SimRuntime;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;

use super::ScenarioError;
use super::ensure;
use super::fold;
use crate::ResultPolicy;
use crate::comparison::compare_rows;
use crate::fixtures::plan_is_ordered;
use crate::fixtures::row_batch;
use crate::sql_fixture::SqlFixture;

/// Logical driver counts every scenario exercises on one host thread.
const DRIVER_COUNTS: [usize; 4] = [1, 2, 4, 16];
const MS: u64 = 1_000_000;
const HOUR: u64 = 3_600_000 * MS;

/// A replayable simulation workload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scenario {
    /// Morsels with simulated I/O waits, consumed by 1, 2, 4 and 16 drivers.
    Morsels,
    /// SQL scans, aggregates and joins through the real pipeline scheduler.
    Sql,
    /// Mutations of a temporary table checked against a keyed reference model.
    StatefulSql,
    /// Reservations and SQL under injected memory pressure and cancellation.
    MemoryPressure,
    /// A day of timers and query deadlines in virtual time.
    Timers,
}

impl Scenario {
    pub const ALL: [Self; 5] = [
        Self::Morsels,
        Self::Sql,
        Self::StatefulSql,
        Self::MemoryPressure,
        Self::Timers,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Morsels => "morsels",
            Self::Sql => "sql",
            Self::StatefulSql => "stateful_sql",
            Self::MemoryPressure => "memory_pressure",
            Self::Timers => "timers",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|scenario| scenario.name() == name)
    }

    pub fn config(self, seed: u64) -> SimConfig {
        let config = SimConfig::new(seed);
        match self {
            Self::MemoryPressure => config.fault(FaultPoint::MemoryReserve, 20_000),
            _ => config,
        }
    }

    pub(super) fn execute(self, runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
        match self {
            Self::Morsels => morsels(runtime),
            Self::Sql => sql(runtime),
            Self::StatefulSql => stateful_sql(runtime),
            Self::MemoryPressure => memory_pressure(runtime),
            Self::Timers => timers(runtime),
        }
    }
}

fn morsels(runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
    let thread = std::thread::current().id();
    let mut digest = 0;
    for drivers in DRIVER_COUNTS {
        let pool = MorselThreadPool::simulated(runtime.clone(), drivers);
        let count = 64 + runtime.below(EntropyDomain::Workload, 64) as usize;
        let cursor = AtomicUsize::new(0);
        let seen: Vec<_> = (0..count).map(|_| AtomicUsize::new(0)).collect();
        let waited: Vec<_> = (0..count).map(|_| AtomicBool::new(false)).collect();
        let foreign = AtomicUsize::new(0);
        pool.scope_quanta(drivers, &|_| None, &|_, pending, budget| {
            if std::thread::current().id() != thread {
                foreign.fetch_add(1, Ordering::Relaxed);
            }
            let mut pending = pending;
            loop {
                let morsel = match pending.take() {
                    Some(morsel) => morsel,
                    None => match cursor.fetch_add(1, Ordering::Relaxed) {
                        morsel if morsel < count => morsel,
                        _ => return QuantumStep::Done,
                    },
                };
                // Every fourth morsel first waits for simulated I/O.
                if morsel % 4 == 0 && !waited[morsel].swap(true, Ordering::Relaxed) {
                    let latency = 1 + runtime.below(EntropyDomain::Storage, 5_000);
                    return QuantumStep::Wait(Some(morsel), Duration::from_micros(latency));
                }
                seen[morsel].fetch_add(1, Ordering::Relaxed);
                if budget.should_yield() {
                    return QuantumStep::Continue(None);
                }
            }
        });
        ensure(foreign.load(Ordering::Relaxed) == 0, || {
            format!("{drivers} drivers left the simulation thread")
        })?;
        for (morsel, seen) in seen.iter().enumerate() {
            let seen = seen.load(Ordering::Relaxed);
            ensure(seen == 1, || {
                format!("{drivers} drivers consumed morsel {morsel} {seen} times")
            })?;
        }
        digest = fold(fold(digest, drivers as u64), count as u64);
    }
    Ok(digest)
}

/// Seeded input rows `(k, v)`, with some null values.
fn workload(runtime: &SimRuntime, rows: usize) -> Vec<(i64, Option<i64>)> {
    (0..rows)
        .map(|_| {
            let bits = runtime.next_u64(EntropyDomain::Workload);
            let k = (bits % 13) as i64;
            let v = ((bits >> 8) % 1_000) as i64 - 500;
            (k, (!(bits >> 20).is_multiple_of(17)).then_some(v))
        })
        .collect()
}

fn fact_table(rows: &[(i64, Option<i64>)]) -> (Schema, Vec<RowVector>) {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let batches = rows
        .chunks(97)
        .map(|chunk| {
            let k: Vec<_> = chunk.iter().map(|(k, _)| ScalarValue::Int64(*k)).collect();
            let v: Vec<_> = chunk
                .iter()
                .map(|(_, v)| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
                .collect();
            row_batch(&schema, &[k, v])
        })
        .collect();
    (schema, batches)
}

fn dimension_rows() -> impl Iterator<Item = (i64, String)> {
    (0..13)
        .filter(|k| k % 2 == 0)
        .map(|k| (k, format!("n{k:02}")))
}

fn dimension_table() -> (Schema, Vec<RowVector>) {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]);
    let (k, name) = dimension_rows()
        .map(|(k, name)| (ScalarValue::Int64(k), ScalarValue::Utf8(name)))
        .unzip();
    let batch = row_batch(&schema, &[k, name]);
    (schema, vec![batch])
}

fn session(drivers: usize, rows: &[(i64, Option<i64>)], memory: Option<usize>) -> SessionContext {
    let config = ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_batch_size(64)
        .with_memory_limit_bytes(memory);
    let mut ctx = SessionContext::with_config(config);
    let (schema, batches) = fact_table(rows);
    ctx.register_memory("t", schema, batches);
    let (schema, batches) = dimension_table();
    ctx.register_memory("d", schema, batches);
    ctx
}

/// Typed query output: the plan's schema and every selected row.
#[derive(Debug)]
struct QueryResult {
    schema: Schema,
    rows: Vec<Vec<ScalarValue>>,
    /// The plan fixes the row order, so the digest keeps it.
    ordered: bool,
}

impl QueryResult {
    /// Exact digest of the schema and typed rows. Rows of a plan without a defined
    /// order are compared as a multiset: their digests are sorted before folding.
    fn digest(&self) -> u64 {
        let mut rows: Vec<u64> = self.rows.iter().map(|row| digest_row(row)).collect();
        if !self.ordered {
            rows.sort_unstable();
        }
        let digest = fold(digest_schema(&self.schema), rows.len() as u64);
        rows.into_iter().fold(digest, fold)
    }
}

fn query(ctx: &SessionContext, sql: &str) -> Result<QueryResult, ScenarioError> {
    let failed = |code, message: &str| ScenarioError::Query {
        code,
        message: format!("{sql}: {message}"),
    };
    let query = ctx
        .fixture_query(sql)
        .map_err(|error| failed(error.code, &error.message))?;
    let batches = query
        .collect()
        .map_err(|error| failed(error.code, &error.message))?;
    let schema = query.schema();
    let mut rows = Vec::new();
    for batch in &batches {
        ensure(batch.columns.len() == schema.fields.len(), || {
            format!(
                "{sql}: a batch has {} columns for {} fields",
                batch.columns.len(),
                schema.fields.len()
            )
        })?;
        rows.extend(batch.active_indices().map(|row| {
            batch
                .columns
                .iter()
                .map(|column| column.get_scalar(row))
                .collect()
        }));
    }
    Ok(QueryResult {
        ordered: plan_is_ordered(query.logical_plan()),
        schema,
        rows,
    })
}

/// Folds a byte string with its length, so adjacent strings never run together.
fn digest_bytes(digest: u64, bytes: &[u8]) -> u64 {
    bytes
        .chunks(8)
        .fold(fold(digest, bytes.len() as u64), |digest, chunk| {
            let mut word = [0; 8];
            word[..chunk.len()].copy_from_slice(chunk);
            fold(digest, u64::from_le_bytes(word))
        })
}

fn digest_data_type(digest: u64, data_type: &DataType) -> u64 {
    let tag = match data_type {
        DataType::Boolean => 1,
        DataType::Int32 => 2,
        DataType::Int64 => 3,
        DataType::Float32 => 4,
        DataType::Float64 => 5,
        DataType::Decimal(precision, scale) => {
            return fold(
                fold(fold(digest, 6), u64::from(*precision)),
                u64::from(scale.cast_unsigned()),
            );
        }
        DataType::Utf8 => 7,
        DataType::Date32 => 8,
        DataType::TimestampMicros => 9,
        DataType::Variant => 10,
        DataType::Null => 11,
        DataType::Int8 => 12,
        DataType::Int16 => 13,
        DataType::UInt8 => 14,
        DataType::UInt16 => 15,
        DataType::UInt32 => 16,
        DataType::UInt64 => 17,
        DataType::Binary => 18,
        _ => unreachable!("unsupported DataType: {data_type:?}"),
    };
    fold(digest, tag)
}

/// Field names, data types and nullability, in column order.
fn digest_schema(schema: &Schema) -> u64 {
    schema
        .fields
        .iter()
        .fold(fold(0, schema.fields.len() as u64), |digest, field| {
            let digest = digest_bytes(digest, field.name.as_bytes());
            fold(
                digest_data_type(digest, &field.data_type),
                u64::from(field.nullable),
            )
        })
}

/// The exact variant and bits of one value: integers and dates by value, decimals with
/// precision and scale, floats by `to_bits`, strings, binaries and variants by their
/// bytes, and a NULL by its type.
fn digest_scalar(digest: u64, value: &ScalarValue) -> u64 {
    match value {
        ScalarValue::Boolean(v) => fold(fold(digest, 1), u64::from(*v)),
        ScalarValue::Int32(v) => fold(fold(digest, 2), u64::from(v.cast_unsigned())),
        ScalarValue::Int64(v) => fold(fold(digest, 3), v.cast_unsigned()),
        ScalarValue::Float32(v) => fold(fold(digest, 4), u64::from(v.to_bits())),
        ScalarValue::Float64(v) => fold(fold(digest, 5), v.to_bits()),
        ScalarValue::Decimal128(v, precision, scale) => {
            let bits = v.cast_unsigned();
            let digest = fold(fold(fold(digest, 6), bits as u64), (bits >> 64) as u64);
            fold(
                fold(digest, u64::from(*precision)),
                u64::from(scale.cast_unsigned()),
            )
        }
        ScalarValue::Utf8(v) => digest_bytes(fold(digest, 7), v.as_bytes()),
        ScalarValue::Date32(v) => fold(fold(digest, 8), u64::from(v.cast_unsigned())),
        ScalarValue::TimestampMicros(v) => fold(fold(digest, 9), v.cast_unsigned()),
        ScalarValue::Variant(v) => digest_bytes(fold(digest, 10), v.as_bytes()),
        ScalarValue::Null(data_type) => digest_data_type(fold(digest, 11), data_type),
        ScalarValue::Int8(v) => fold(fold(digest, 12), u64::from(v.cast_unsigned())),
        ScalarValue::Int16(v) => fold(fold(digest, 13), u64::from(v.cast_unsigned())),
        ScalarValue::UInt8(v) => fold(fold(digest, 14), u64::from(*v)),
        ScalarValue::UInt16(v) => fold(fold(digest, 15), u64::from(*v)),
        ScalarValue::UInt32(v) => fold(fold(digest, 16), u64::from(*v)),
        ScalarValue::UInt64(v) => fold(fold(digest, 17), *v),
        ScalarValue::Binary(v) => digest_bytes(fold(digest, 18), v),
        _ => unreachable!("unsupported ScalarValue: {value:?}"),
    }
}

/// A row starts with its width, and each value with its variant tag.
fn digest_row(row: &[ScalarValue]) -> u64 {
    row.iter().fold(fold(0, row.len() as u64), |digest, value| {
        digest_scalar(digest, value)
    })
}

/// `k, COUNT(*)` for each key, in key order.
fn expected_key_counts(rows: &[(i64, Option<i64>)]) -> Vec<Vec<ScalarValue>> {
    let mut counts = [0_i64; 13];
    for (k, _) in rows {
        counts[*k as usize] += 1;
    }
    (0_i64..)
        .zip(counts)
        .filter(|(_, count)| *count > 0)
        .map(|(k, count)| vec![ScalarValue::Int64(k), ScalarValue::Int64(count)])
        .collect()
}

const SQL_QUERIES: [&str; 4] = [
    "SELECT COUNT(*), COUNT(v), SUM(v), MIN(v), MAX(v) FROM t",
    "SELECT k, COUNT(*) FROM t GROUP BY k ORDER BY k",
    "SELECT k, SUM(v), COUNT(DISTINCT v) FROM t GROUP BY k",
    "SELECT d.name, COUNT(*), SUM(t.v) FROM t JOIN d ON t.k = d.k WHERE t.v > 0 GROUP BY d.name",
];

fn nullable_int(v: Option<i64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
}

fn expected_sql(rows: &[(i64, Option<i64>)]) -> [Vec<Vec<ScalarValue>>; SQL_QUERIES.len()] {
    let values = || rows.iter().filter_map(|(_, v)| *v);
    let totals = vec![vec![
        ScalarValue::Int64(rows.len() as i64),
        ScalarValue::Int64(values().count() as i64),
        nullable_int(values().reduce(|a, b| a + b)),
        nullable_int(values().min()),
        nullable_int(values().max()),
    ]];

    let mut groups = BTreeMap::<i64, Vec<i64>>::new();
    for &(k, v) in rows {
        // All-null groups still produce a row, with a NULL sum and zero distinct values.
        groups.entry(k).or_default().extend(v);
    }
    let grouped = groups
        .iter()
        .map(|(&k, values)| {
            let distinct = values.iter().collect::<BTreeSet<_>>();
            vec![
                ScalarValue::Int64(k),
                nullable_int(values.iter().copied().reduce(|a, b| a + b)),
                ScalarValue::Int64(distinct.len() as i64),
            ]
        })
        .collect();
    let joined = dimension_rows()
        .filter_map(|(k, name)| {
            let positive = groups.get(&k)?.iter().copied().filter(|&v| v > 0);
            let sum = positive.clone().reduce(|a, b| a + b)?;
            Some(vec![
                ScalarValue::Utf8(name),
                ScalarValue::Int64(positive.count() as i64),
                ScalarValue::Int64(sum),
            ])
        })
        .collect();
    [totals, expected_key_counts(rows), grouped, joined]
}

fn sql(runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
    let rows = workload(runtime, 1_200);
    let expected = expected_sql(&rows);
    let mut reference: Vec<Option<QueryResult>> = SQL_QUERIES.iter().map(|_| None).collect();
    for drivers in DRIVER_COUNTS {
        let ctx = session(drivers, &rows, None);
        for (index, sql) in SQL_QUERIES.iter().enumerate() {
            let result = query(&ctx, sql)?;
            let policy = if index == 1 {
                ResultPolicy::ordered()
            } else {
                ResultPolicy::unordered()
            };
            compare_rows(&expected[index], &result.rows, &policy).map_err(|err| {
                ScenarioError::Invariant(format!("{drivers} drivers for {sql}: {err}"))
            })?;
            match &reference[index] {
                None => reference[index] = Some(result),
                Some(expected) => ensure(expected.digest() == result.digest(), || {
                    format!(
                        "{drivers} drivers returned {:?} {:?} instead of {:?} {:?} for {sql}",
                        result.schema, result.rows, expected.schema, expected.rows
                    )
                })?,
            }
        }
    }
    Ok(reference
        .iter()
        .flatten()
        .fold(0, |digest, result| fold(digest, result.digest())))
}

fn stateful_sql(runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
    let rows: Vec<_> = workload(runtime, 256)
        .into_iter()
        .enumerate()
        .map(|(id, (_, v))| (id as i64, v))
        .collect();
    let cutoff = 1 + runtime.below(EntropyDomain::Workload, 128) as i64;
    let delta = 1 + runtime.below(EntropyDomain::Workload, 100) as i64;
    let snapshot = |model: &BTreeMap<i64, Option<i64>>| {
        model
            .iter()
            .map(|(&k, &v)| vec![ScalarValue::Int64(k), nullable_int(v)])
            .collect::<Vec<_>>()
    };
    let mut model = BTreeMap::from_iter(rows.iter().copied());
    let initial = snapshot(&model);
    model.retain(|&k, _| k >= cutoff);
    for v in model.values_mut().flatten() {
        *v += delta;
    }
    // Row-level DELETE and UPDATE require Iceberg. Rewrite the temporary table
    // from its previous contents to exercise both effects in memory.
    let create =
        "CREATE TEMP TABLE edits (k BIGINT, v BIGINT); INSERT INTO edits SELECT k, v FROM t";
    let rewrite =
        format!("INSERT OVERWRITE edits SELECT k, v + {delta} FROM edits WHERE k >= {cutoff}");
    let steps = [(create, initial), (rewrite.as_str(), snapshot(&model))];
    let mut digest = 0;
    for drivers in DRIVER_COUNTS {
        let mut ctx = session(drivers, &rows, None);
        for (sql, expected) in &steps {
            ctx.execute_etl_sql(sql)
                .map_err(|err| ScenarioError::Query {
                    code: err.code,
                    message: format!("{drivers} drivers for {sql}: {err}"),
                })?;
            let result = query(&ctx, "SELECT k, v FROM edits ORDER BY k")?;
            compare_rows(expected, &result.rows, &ResultPolicy::ordered()).map_err(|err| {
                ScenarioError::Invariant(format!("{drivers} drivers after {sql}: {err}"))
            })?;
            digest = fold(digest, result.digest());
        }
    }
    Ok(digest)
}

/// How the drivers of one `hold_memory` scope ended, and what a cancellation found
/// live when it was delivered.
#[derive(Default)]
struct HeldMemory {
    cancelled: AtomicBool,
    /// Drivers that currently hold reserved memory.
    holding: AtomicUsize,
    finished: AtomicUsize,
    refused: AtomicUsize,
    /// Drivers that observed the cancellation, with and without memory.
    cancelled_drivers: AtomicUsize,
    /// Drivers that observed the cancellation while holding memory, and the bytes they
    /// released.
    cancelled_holding: AtomicUsize,
    cancelled_bytes: AtomicUsize,
    /// Drivers holding memory and bytes reserved when the cancellation was delivered.
    delivered_holding: AtomicUsize,
    delivered_bytes: AtomicUsize,
}

impl HeldMemory {
    /// Delivers the cancellation, noting the memory that is live at that moment.
    fn cancel(&self, pool: &MemoryPool) {
        self.delivered_holding
            .store(self.holding.load(Ordering::Acquire), Ordering::Release);
        self.delivered_bytes
            .store(pool.reserved_bytes(), Ordering::Release);
        self.cancelled.store(true, Ordering::Release);
    }

    fn load(counter: &AtomicUsize) -> usize {
        counter.load(Ordering::Acquire)
    }
}

/// Each driver reserves memory in steps across quanta and releases it when it
/// finishes, fails, or observes cancellation.
fn hold_memory(
    runtime: &Arc<SimRuntime>,
    pool: &Arc<MemoryPool>,
    drivers: usize,
    held: &HeldMemory,
) {
    let release = |reservation: &MemoryReservation| {
        if reservation.bytes() > 0 {
            held.holding.fetch_sub(1, Ordering::AcqRel);
        }
    };
    MorselThreadPool::simulated(runtime.clone(), drivers).scope_quanta(
        drivers,
        &|_| (MemoryReservation::new(Some(pool.clone()), "simulation"), 0),
        &|_, (mut reservation, steps), budget| {
            if held.cancelled.load(Ordering::Acquire) {
                held.cancelled_drivers.fetch_add(1, Ordering::AcqRel);
                if reservation.bytes() > 0 {
                    held.cancelled_holding.fetch_add(1, Ordering::AcqRel);
                    held.cancelled_bytes
                        .fetch_add(reservation.bytes(), Ordering::AcqRel);
                }
                release(&reservation);
                return QuantumStep::Done;
            }
            for step in steps..32 {
                if let Err(err) = reservation.try_grow(1 << 12) {
                    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded, "{err}");
                    held.refused.fetch_add(1, Ordering::AcqRel);
                    release(&reservation);
                    return QuantumStep::Done;
                }
                if step == 0 {
                    held.holding.fetch_add(1, Ordering::AcqRel);
                }
                if budget.should_yield() {
                    return QuantumStep::Continue((reservation, step + 1));
                }
            }
            held.finished.fetch_add(1, Ordering::AcqRel);
            release(&reservation);
            QuantumStep::Done
        },
    );
}

fn memory_pressure(runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
    let mut digest = 0;
    // Drivers that observed a cancellation delivered while they held memory.
    let mut cancelled_while_holding = 0;
    for drivers in DRIVER_COUNTS {
        let pool = MemoryPool::new(1 << 20);
        let held = HeldMemory::default();
        hold_memory(runtime, &pool, drivers, &held);
        let finished = HeldMemory::load(&held.finished);
        let refused = HeldMemory::load(&held.refused);
        ensure(finished + refused == drivers, || {
            format!("{drivers} drivers: {finished} finished and {refused} refused")
        })?;
        ensure(pool.reserved_bytes() == 0, || {
            format!(
                "{} bytes stayed reserved after {drivers} drivers",
                pool.reserved_bytes()
            )
        })?;
        digest = fold(fold(digest, finished as u64), refused as u64);

        // Cancel while the drivers hold memory. Events run only between quanta, so every
        // driver that holds memory when the cancellation is delivered is suspended, and
        // must observe it and release exactly what it held.
        let pool = MemoryPool::new(1 << 20);
        let held = Arc::new(HeldMemory::default());
        let at = runtime.now_ns() + 4 * runtime.unit_ns();
        runtime.schedule_at(at, SimEvent::new(EventKind::Workload, "cancel", 0), {
            let held = held.clone();
            let pool = pool.clone();
            move |_| held.cancel(&pool)
        });
        hold_memory(runtime, &pool, drivers, &held);
        let ended = [&held.finished, &held.refused, &held.cancelled_drivers].map(HeldMemory::load);
        ensure(ended.iter().sum::<usize>() == drivers, || {
            format!("{drivers} drivers: {ended:?} finished, refused and cancelled")
        })?;
        let delivered = [&held.delivered_holding, &held.delivered_bytes].map(HeldMemory::load);
        let observed = [&held.cancelled_holding, &held.cancelled_bytes].map(HeldMemory::load);
        ensure(delivered == observed, || {
            format!(
                "{drivers} drivers: cancellation found {delivered:?} drivers and bytes live, but {observed:?} observed it"
            )
        })?;
        ensure(
            HeldMemory::load(&held.holding) == 0 && pool.reserved_bytes() == 0,
            || {
                format!(
                    "{} bytes stayed reserved after cancellation",
                    pool.reserved_bytes()
                )
            },
        )?;
        cancelled_while_holding += observed[0];
    }
    ensure(cancelled_while_holding > 0, || {
        "no cancellation was delivered while a driver held memory".to_owned()
    })?;

    // Queries either return the exact result or fail with a memory error.
    let rows = workload(runtime, 600);
    let expected = expected_key_counts(&rows);
    for drivers in DRIVER_COUNTS {
        let ctx = session(drivers, &rows, Some(64 << 20));
        match query(&ctx, "SELECT k, COUNT(*) FROM t GROUP BY k ORDER BY k") {
            Ok(result) => {
                ensure(result.rows == expected, || {
                    format!(
                        "{drivers} drivers grouped {:?} under memory pressure",
                        result.rows
                    )
                })?;
                digest = fold(digest, result.digest());
            }
            Err(ScenarioError::Query {
                code: ErrorCode::MemoryLimitExceeded,
                ..
            }) => digest = fold(digest, u64::MAX),
            Err(error) => return Err(error),
        }
    }
    Ok(digest)
}

fn timers(runtime: &Arc<SimRuntime>) -> Result<u64, ScenarioError> {
    let fired = Arc::new(fired_log::Fired::default());
    for tag in 0..48 {
        let at = runtime.below(EntropyDomain::Workload, 24 * HOUR);
        let fired = fired.clone();
        runtime.schedule_at(
            at,
            SimEvent::new(EventKind::Timer, "timers", tag),
            move |rt| {
                fired.push(rt.now_ns(), tag);
            },
        );
    }
    {
        let fired = fired.clone();
        runtime.schedule_at(
            24 * HOUR,
            SimEvent::new(EventKind::Timer, "timers", 48),
            move |rt| {
                fired.push(rt.now_ns(), 48);
            },
        );
    }
    let day = QueryDeadline::after_ms(Some(24 * HOUR / MS));
    let restored = {
        let _day = day.enter();
        let hour = QueryDeadline::after_ms(Some(HOUR / MS));
        {
            let _hour = hour.enter();
            ensure(QueryDeadline::current() == hour, || {
                "the earlier nested deadline applies".into()
            })?;
        }
        runtime
            .run_until_idle()
            .map_err(ScenarioError::Simulation)?;
        ensure(hour.remaining_ms() == Some(0), || {
            "an hour deadline expired after a virtual day".into()
        })?;
        QueryDeadline::current() == day
    };
    ensure(
        restored && QueryDeadline::current() == QueryDeadline::default(),
        || "deadlines restore when their scopes end".into(),
    )?;
    ensure(runtime.now_ns() == 24 * HOUR, || {
        "the last timer ends the day".into()
    })?;
    let fired = fired.take();
    ensure(fired.len() == 49, || {
        format!("{} of 49 timers fired", fired.len())
    })?;
    ensure(fired.windows(2).all(|pair| pair[0].0 <= pair[1].0), || {
        format!("timers fired out of deadline order: {fired:?}")
    })?;
    Ok(fired
        .iter()
        .fold(0, |digest, (at, tag)| fold(fold(digest, *at), *tag)))
}

/// Lock-free collection of fired timers. Timer actions run on the simulation thread
/// one at a time, so a single atomic slot index suffices.
mod fired_log {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    const CAPACITY: usize = 64;

    pub(super) struct Fired {
        next: AtomicUsize,
        slots: [OnceLock<(u64, u64)>; CAPACITY],
    }

    impl Default for Fired {
        fn default() -> Self {
            Self {
                next: AtomicUsize::new(0),
                slots: std::array::from_fn(|_| OnceLock::new()),
            }
        }
    }

    impl Fired {
        pub(super) fn push(&self, at: u64, tag: u64) {
            let slot = self.next.fetch_add(1, Ordering::Relaxed);
            if let Some(slot) = self.slots.get(slot) {
                let _ = slot.set((at, tag));
            }
        }

        pub(super) fn take(&self) -> Vec<(u64, u64)> {
            self.slots
                .iter()
                .filter_map(|slot| slot.get().copied())
                .collect()
        }
    }
}
