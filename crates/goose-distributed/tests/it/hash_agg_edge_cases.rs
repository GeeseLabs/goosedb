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

//! Edge cases for hash aggregation. Every query runs serially, with many
//! drivers over tiny batches, on two in-process workers, and under a bounded
//! memory pool with a spill directory. All modes must agree with a
//! row-at-a-time reference computed in the test.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_exec::*;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;

use crate::common::TestDir;
use crate::common::make_batch;

type Catalog = HashMap<String, Arc<dyn TableSource>>;
type Row = Vec<ScalarValue>;

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum Mode {
    Serial,
    /// Four drivers over three-row batches so every group merges partial state.
    Parallel,
    /// Two workers connected by in-process exchanges.
    InProcess,
    /// A bounded pool with a spill directory.
    Tight(usize),
}

const MODES: [Mode; 4] = [
    Mode::Serial,
    Mode::Parallel,
    Mode::InProcess,
    Mode::Tight(8 << 20),
];

impl Mode {
    fn config(self) -> ExecutionConfig {
        let base = ExecutionConfig::default();
        match self {
            Mode::Serial => base.with_num_drivers(1),
            Mode::Parallel => base
                .with_num_drivers(4)
                .with_batch_size(3)
                .with_morsel_size(3),
            Mode::InProcess => base
                .with_num_drivers(2)
                .with_batch_size(5)
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 }),
            Mode::Tight(_) => base
                .with_num_drivers(2)
                .with_batch_size(64)
                .with_morsel_size(64),
        }
    }
}

struct Outcome {
    rows: Result<Vec<Row>, (ErrorCode, String)>,
    spilled: u64,
}

/// Collects rows and checks that every column holds the type the plan declares.
fn collect(batches: &[RowVector], schema: &Schema) -> Vec<Row> {
    batches
        .iter()
        .flat_map(|batch| {
            let batch = batch.compact();
            for (column, field) in batch.columns.iter().zip(schema.fields()) {
                if field.data_type != DataType::Null && !column.is_empty() {
                    assert_eq!(column.data_type(), field.data_type, "column {}", field.name);
                }
            }
            (0..batch.num_rows)
                .map(|r| {
                    (0..batch.columns.len())
                        .map(|c| batch.column(c).get_scalar(r))
                        .collect()
                })
                .collect::<Vec<Row>>()
        })
        .collect()
}

fn execute(logical: &LogicalPlan, catalog: &Catalog, mode: Mode) -> Outcome {
    let cfg = mode.config();
    let logical = goose_ir::test_support::bind_test_plan(logical.clone());
    let schema = logical.schema();
    let collect = |batches: &[RowVector]| collect(batches, &schema);
    let plan = match PhysicalPlanner::new(&cfg, catalog).plan(&logical) {
        Ok(plan) => plan,
        Err(e) => {
            return Outcome {
                rows: Err((e.code, e.message.clone())),
                spilled: 0,
            };
        }
    };
    match mode {
        Mode::InProcess => Outcome {
            rows: Coordinator::execute(&plan, &cfg, catalog)
                .map(|(batches, _)| collect(&batches))
                .map_err(|e| (e.code, e.message.clone())),
            spilled: 0,
        },
        Mode::Tight(limit) => {
            let dir = TestDir::new("hash-agg-edge");
            let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
            let pool = MemoryPool::new(limit);
            let ctx = ExecutionContext::local(&cfg, catalog)
                .with_memory_pool(pool.clone())
                .with_spill_runtime(runtime.clone());
            // Stream the result so only operator state, not the collected output,
            // competes for the bounded pool.
            let rows = execute_physical_plan_stream(&plan, &ctx)
                .and_then(|stream| {
                    let mut rows = Vec::new();
                    for batch in stream {
                        rows.extend(collect(&[batch?]));
                    }
                    Ok(rows)
                })
                .map_err(|e| (e.code, e.message.clone()));
            drop(ctx);
            assert_eq!(pool.reserved_bytes(), 0, "{mode:?} leaked reservations");
            assert!(
                pool.peak_bytes() <= limit,
                "{mode:?} peak {} exceeded the limit",
                pool.peak_bytes()
            );
            Outcome {
                rows,
                spilled: runtime.bytes_spilled(),
            }
        }
        Mode::Serial | Mode::Parallel => {
            let ctx = ExecutionContext::local(&cfg, catalog);
            Outcome {
                rows: execute_physical_plan(&plan, &ctx)
                    .map(|(batches, _)| collect(&batches))
                    .map_err(|e| (e.code, e.message.clone())),
                spilled: 0,
            }
        }
    }
}

/// Lossless, typed row key for an order-insensitive comparison. Each value renders with its
/// type and exact value: SQL treats -0.0 and +0.0 as equal and all NaNs as one value, so those
/// render alike, and every other float renders with its shortest round-trip digits. Every float
/// aggregate here adds small dyadic values (halves and quarters) whose partial sums are exact
/// in any order, so parallel modes must match the serial reference bit for bit.
fn render(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(v) if v.is_nan() => "F64(NaN)".into(),
        ScalarValue::Float64(v) if *v == 0.0 => "F64(0)".into(),
        ScalarValue::Float64(v) => format!("F64({v:?})"),
        ScalarValue::Float32(v) if v.is_nan() => "F32(NaN)".into(),
        ScalarValue::Float32(v) if *v == 0.0 => "F32(0)".into(),
        ScalarValue::Float32(v) => format!("F32({v:?})"),
        ScalarValue::Variant(v) => format!("V({v})"),
        ScalarValue::Null(_) => "NULL".into(),
        // Decimals keep their coefficient, precision and scale.
        other => format!("{other:?}"),
    }
}

fn multiset(rows: &[Row]) -> BTreeMap<String, usize> {
    let mut out = BTreeMap::new();
    for row in rows {
        let key = row.iter().map(render).collect::<Vec<_>>().join(" | ");
        *out.entry(key).or_insert(0) += 1;
    }
    out
}

/// Runs `query` in every mode and compares it with the reference result.
#[track_caller]
fn check(query: &Query, data: &Data, modes: &[Mode]) -> u64 {
    let expected = query.reference(data);
    let logical = query.plan();
    let mut spilled = 0;
    for &mode in modes {
        let outcome = execute(&logical, &data.catalog, mode);
        spilled += outcome.spilled;
        match (&expected, outcome.rows) {
            (Ok(rows), Ok(got)) => assert_eq!(
                multiset(&got),
                multiset(rows),
                "{mode:?} returned wrong rows for {}",
                query.label
            ),
            (Err(code), Err((got, message))) => assert_eq!(
                got, *code,
                "{mode:?} returned the wrong error for {}: {message}",
                query.label
            ),
            (Ok(_), Err(e)) => panic!("{mode:?} failed {}: {e:?}", query.label),
            (Err(code), Ok(rows)) => panic!(
                "{mode:?} returned {} rows for {} instead of {code:?}",
                rows.len(),
                query.label
            ),
        }
    }
    spilled
}

/// Tables registered for execution together with their rows for the reference.
#[derive(Default)]
struct Data {
    catalog: Catalog,
    rows: HashMap<&'static str, Vec<Row>>,
}

impl Data {
    /// Splits `rows` into batches of `chunk` rows. A chunk of zero yields a table
    /// with a single empty batch; an empty row set with a nonzero chunk yields a
    /// table without batches.
    fn table(&mut self, name: &'static str, schema: &Schema, rows: Vec<Row>, chunk: usize) {
        let to_batch = |part: &[Row]| {
            let cols = (0..schema.fields().len())
                .map(|c| part.iter().map(|row| row[c].clone()).collect())
                .collect();
            make_batch(schema, cols)
        };
        let batches = if chunk == 0 {
            vec![to_batch(&rows)]
        } else {
            rows.chunks(chunk).map(to_batch).collect()
        };
        self.catalog.insert(
            name.into(),
            Arc::new(MemoryTableSource::new(name, schema.clone(), batches)),
        );
        self.rows.insert(name, rows);
    }
}

fn c(schema: &Schema, name: &str) -> Expr {
    let field = schema
        .fields()
        .iter()
        .find(|f| f.name == name)
        .unwrap_or_else(|| panic!("no column {name}"));
    col_typed(None, name, field.data_type.clone())
}

fn index(schema: &Schema, name: &str) -> usize {
    schema
        .fields()
        .iter()
        .position(|f| f.name == name)
        .unwrap_or_else(|| panic!("no column {name}"))
}

fn i(v: i64) -> ScalarValue {
    ScalarValue::Int64(v)
}
fn f(v: f64) -> ScalarValue {
    ScalarValue::Float64(v)
}
fn s(v: &str) -> ScalarValue {
    ScalarValue::Utf8(v.into())
}
fn b(v: bool) -> ScalarValue {
    ScalarValue::Boolean(v)
}
fn null(dt: DataType) -> ScalarValue {
    ScalarValue::Null(dt)
}
fn dec(v: i128, p: u8, scale: i8) -> ScalarValue {
    ScalarValue::Decimal128(v, p, scale)
}

/// Deterministic generator so a failure reproduces exactly.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

// ---------------------------------------------------------------------------
// Aggregate descriptions shared by the plan builder and the reference
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Agg {
    func: AggFunc,
    arg: Option<&'static str>,
    arg2: Option<&'static str>,
    /// A constant argument instead of a column.
    constant: Option<ScalarValue>,
    separator: Option<&'static str>,
    distinct: bool,
    filter: Option<&'static str>,
    /// `(column, ascending)`; ascending keys sort NULLs last, descending keys first.
    order: Vec<(&'static str, bool)>,
}

impl Agg {
    fn new(func: AggFunc, arg: &'static str) -> Self {
        Self {
            func,
            arg: Some(arg),
            arg2: None,
            constant: None,
            separator: None,
            distinct: false,
            filter: None,
            order: Vec::new(),
        }
    }
    fn pair(func: AggFunc, arg: &'static str, arg2: &'static str) -> Self {
        Self {
            arg2: Some(arg2),
            ..Self::new(func, arg)
        }
    }
    fn count_star() -> Self {
        Self {
            arg: None,
            ..Self::new(AggFunc::Count, "")
        }
    }
    fn constant(func: AggFunc, value: ScalarValue) -> Self {
        Self {
            arg: None,
            constant: Some(value),
            ..Self::new(func, "")
        }
    }
    fn distinct(mut self) -> Self {
        self.distinct = true;
        self
    }
    fn filter(mut self, column: &'static str) -> Self {
        self.filter = Some(column);
        self
    }
    fn order_by(mut self, column: &'static str, asc: bool) -> Self {
        self.order.push((column, asc));
        self
    }
    fn string_agg(arg: &'static str, separator: &'static str) -> Self {
        Self {
            separator: Some(separator),
            ..Self::new(AggFunc::StringAgg, arg)
        }
    }

    fn expr(&self, schema: &Schema, _name: &str) -> Expr {
        let mut args: Vec<Expr> = self.arg.iter().map(|a| c(schema, a)).collect();
        args.extend(self.arg2.iter().map(|a| c(schema, a)));
        args.extend(self.constant.clone().map(lit));
        args.extend(self.separator.map(|sep| lit(ScalarValue::Utf8(sep.into()))));
        let aggregate = Expr::Aggregate {
            func: self.func,
            args,
            order_by: self
                .order
                .iter()
                .map(|(col, asc)| SortExpr::new(c(schema, col), *asc, !*asc))
                .collect(),
            distinct: self.distinct,
            filter: self.filter.map(|f| Box::new(c(schema, f))),
            data_type: DataType::Null,
            ignore_nulls: false,
            limit: None,
        };
        goose_function::type_check_expr(aggregate, schema).unwrap()
    }

    /// Evaluates the aggregate over the rows of one group, one row at a time.
    fn evaluate(&self, schema: &Schema, rows: &[&Row]) -> Result<ScalarValue, ErrorCode> {
        let rows: Vec<&Row> = match self.filter {
            Some(column) => {
                let at = index(schema, column);
                rows.iter()
                    .copied()
                    .filter(|row| row[at] == b(true))
                    .collect()
            }
            None => rows.to_vec(),
        };
        let mut ordered = rows.clone();
        for &(column, asc) in self.order.iter().rev() {
            let key = index(schema, column);
            ordered.sort_by(|a, b| sql_order(&a[key], &b[key], asc));
        }
        if matches!(self.func, AggFunc::ArgMax | AggFunc::ArgMin) {
            let val_at = index(schema, self.arg.expect("arg_extrema value column"));
            let ord_at = index(schema, self.arg2.expect("arg_extrema order column"));
            let out_dt = schema.fields()[val_at].data_type.clone();
            let mut best: Option<(&ScalarValue, &ScalarValue)> = None;
            for row in &ordered {
                let ord = &row[ord_at];
                if ord.is_null() {
                    continue;
                }
                let wins = best.is_none_or(|(_, cur)| {
                    if self.func == AggFunc::ArgMin {
                        sql_cmp(ord, cur) == Ordering::Less
                    } else {
                        sql_cmp(ord, cur) == Ordering::Greater
                    }
                });
                if wins {
                    best = Some((&row[val_at], ord));
                }
            }
            return Ok(best.map_or_else(|| null(out_dt), |(v, _)| v.clone()));
        }
        let (arg_type, mut values): (DataType, Vec<ScalarValue>) = match (self.arg, &self.constant)
        {
            (Some(arg), _) => {
                let at = index(schema, arg);
                (
                    schema.fields()[at].data_type.clone(),
                    ordered.iter().map(|row| row[at].clone()).collect(),
                )
            }
            (None, Some(value)) => (value.data_type(), vec![value.clone(); ordered.len()]),
            (None, None) => return Ok(i(rows.len() as i64)),
        };
        let keeps_nulls = self.func == AggFunc::ArrayAgg;
        if !keeps_nulls {
            values.retain(|v| !v.is_null());
        }
        if self.distinct {
            let mut seen = std::collections::HashSet::new();
            values.retain(|v| seen.insert(render(v)));
        }
        let n = values.len();
        Ok(match self.func {
            AggFunc::Count => i(n as i64),
            _ if n == 0 => null(self.output_type(&arg_type)),
            AggFunc::Sum => sum(&values, &arg_type)?,
            AggFunc::Min => values.iter().min_by(|a, b| sql_cmp(a, b)).unwrap().clone(),
            AggFunc::Max => values.iter().max_by(|a, b| sql_cmp(a, b)).unwrap().clone(),
            AggFunc::Avg => f(average(&values, &arg_type)),
            AggFunc::StddevSamp | AggFunc::StddevSampCentered if n < 2 => null(DataType::Float64),
            AggFunc::StddevSamp | AggFunc::StddevSampCentered => {
                let xs: Vec<f64> = values.iter().map(float).collect();
                let mean = xs.iter().sum::<f64>() / n as f64;
                let m2: f64 = xs.iter().map(|x| (x - mean) * (x - mean)).sum();
                f((m2 / (n - 1) as f64).sqrt())
            }
            AggFunc::StringAgg => {
                let parts: Vec<String> = values
                    .iter()
                    .map(|v| match v {
                        ScalarValue::Utf8(text) => text.clone(),
                        other => panic!("STRING_AGG over {other:?}"),
                    })
                    .collect();
                s(&parts.join(self.separator.unwrap_or(",")))
            }
            AggFunc::ArrayAgg => {
                let items: Vec<String> = values.iter().map(json).collect();
                ScalarValue::Variant(
                    goose_ir::variant::parse_json(&format!("[{}]", items.join(","))).unwrap(),
                )
            }
            other => panic!("no reference for {other:?}"),
        })
    }

    fn output_type(&self, arg_type: &DataType) -> DataType {
        match self.func {
            AggFunc::Sum => match arg_type {
                DataType::Null => DataType::Null,
                DataType::Decimal(_, scale) => DataType::Decimal(38, *scale),
                t if t.is_signed_integer() => DataType::Int64,
                t if t.is_unsigned_integer() => DataType::UInt64,
                _ => DataType::Float64,
            },
            AggFunc::Avg | AggFunc::StddevSamp | AggFunc::StddevSampCentered => DataType::Float64,
            AggFunc::StringAgg => DataType::Utf8,
            AggFunc::ArrayAgg => DataType::Variant,
            _ => arg_type.clone(),
        }
    }
}

/// SQL value order: NULL sorts last ascending and first descending, NaN above +Inf.
fn sql_order(a: &ScalarValue, b: &ScalarValue, asc: bool) -> Ordering {
    let order = match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => sql_cmp(a, b),
    };
    if asc { order } else { order.reverse() }
}

fn sql_cmp(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    let float = |v: &ScalarValue| match v {
        ScalarValue::Float64(x) => Some(*x),
        ScalarValue::Float32(x) => Some(f64::from(*x)),
        _ => None,
    };
    match (float(a), float(b)) {
        (Some(x), Some(y)) => match (x.is_nan(), y.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ => x.partial_cmp(&y).unwrap(),
        },
        _ => a.cmp(b),
    }
}

fn integer(v: &ScalarValue) -> i128 {
    v.as_integer()
        .unwrap_or_else(|| panic!("not an integer {v:?}"))
}

fn sum(values: &[ScalarValue], arg_type: &DataType) -> Result<ScalarValue, ErrorCode> {
    match arg_type {
        DataType::Decimal(_, scale) => {
            let mut total = 0i128;
            for v in values {
                let ScalarValue::Decimal128(coefficient, ..) = v else {
                    panic!("not a decimal {v:?}");
                };
                total = total.checked_add(*coefficient).ok_or(ErrorCode::Overflow)?;
            }
            if total.unsigned_abs() >= 10u128.pow(38) {
                return Err(ErrorCode::Overflow);
            }
            Ok(dec(total, 38, *scale))
        }
        t if t.is_signed_integer() => {
            let total: i128 = values.iter().map(integer).sum();
            i64::try_from(total)
                .map(ScalarValue::Int64)
                .map_err(|_| ErrorCode::Overflow)
        }
        t if t.is_unsigned_integer() => {
            let total: i128 = values.iter().map(integer).sum();
            u64::try_from(total)
                .map(ScalarValue::UInt64)
                .map_err(|_| ErrorCode::Overflow)
        }
        _ => Ok(f(values.iter().map(float).sum())),
    }
}

fn float(v: &ScalarValue) -> f64 {
    match v {
        ScalarValue::Float64(x) => *x,
        ScalarValue::Float32(x) => f64::from(*x),
        other => integer(other) as f64,
    }
}

fn average(values: &[ScalarValue], arg_type: &DataType) -> f64 {
    let n = values.len() as f64;
    match arg_type {
        DataType::Decimal(_, scale) => {
            let total: i128 = values
                .iter()
                .map(|v| match v {
                    ScalarValue::Decimal128(c, ..) => *c,
                    other => panic!("not a decimal {other:?}"),
                })
                .sum();
            total as f64 / (n * 10f64.powi(i32::from(*scale)))
        }
        t if t.is_integer() => values.iter().map(integer).sum::<i128>() as f64 / n,
        _ => values.iter().map(float).sum::<f64>() / n,
    }
}

fn json(v: &ScalarValue) -> String {
    match v {
        ScalarValue::Null(_) => "null".into(),
        ScalarValue::Utf8(text) => format!("{text:?}"),
        other => other.to_string(),
    }
}

// ---------------------------------------------------------------------------
// Queries
// ---------------------------------------------------------------------------

struct Query {
    label: String,
    table: &'static str,
    schema: Schema,
    keys: Vec<&'static str>,
    /// Grouping sets over `keys` by position. `None` groups by every key once.
    sets: Option<Vec<Vec<usize>>>,
    aggs: Vec<Agg>,
    /// Keeps only rows whose boolean column is true before aggregating.
    keep: Option<&'static str>,
}

impl Query {
    fn new(table: &'static str, schema: &Schema, keys: &[&'static str], aggs: Vec<Agg>) -> Self {
        Self {
            label: format!("{table} by {keys:?}"),
            table,
            schema: schema.clone(),
            keys: keys.to_vec(),
            sets: None,
            aggs,
            keep: None,
        }
    }

    fn keep(mut self, column: &'static str) -> Self {
        self.label = format!("{} where {column}", self.label);
        self.keep = Some(column);
        self
    }

    fn sets(mut self, sets: Vec<Vec<usize>>) -> Self {
        self.label = format!("{} sets {sets:?}", self.label);
        self.sets = Some(sets);
        self
    }

    fn rollup(self) -> Self {
        let n = self.keys.len();
        self.sets((0..=n).rev().map(|len| (0..len).collect()).collect())
    }

    fn cube(self) -> Self {
        let n = self.keys.len();
        let sets = (0..1usize << n)
            .rev()
            .map(|mask| (0..n).filter(|k| mask & (1 << k) != 0).collect())
            .collect();
        self.sets(sets)
    }

    fn plan(&self) -> LogicalPlan {
        let mut scan = Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            self.table,
            self.schema.clone(),
        )));
        if let Some(column) = self.keep {
            scan = Box::new(LogicalPlan::Filter {
                input: scan,
                predicate: c(&self.schema, column),
            });
        }
        let Some(sets) = &self.sets else {
            let group_exprs: Vec<Expr> = self.keys.iter().map(|k| c(&self.schema, k)).collect();
            return self.aggregate(scan, &self.schema, group_exprs, vec![], vec![]);
        };
        // Grouping sets expand every row once per set, replacing the keys outside
        // the set with NULL and tagging the copy with the set's position.
        let key_types: Vec<DataType> = self
            .keys
            .iter()
            .map(|k| {
                self.schema.fields()[index(&self.schema, k)]
                    .data_type
                    .clone()
            })
            .collect();
        let mut defaults = Vec::new();
        let mut grouping_sets = Vec::with_capacity(sets.len());
        for (id, set) in sets.iter().enumerate() {
            let mut keys = set.clone();
            keys.sort_unstable();
            keys.dedup();
            if keys.is_empty() {
                let mut key: Row = key_types.iter().cloned().map(null).collect();
                key.push(i(id as i64));
                defaults.push(key);
            }
            grouping_sets.push(goose_ir::GroupingSet {
                id: id as i64,
                keys,
            });
        }
        let group_exprs: Vec<Expr> = self.keys.iter().map(|key| c(&self.schema, key)).collect();
        self.aggregate(scan, &self.schema, group_exprs, grouping_sets, defaults)
    }

    fn aggregate(
        &self,
        input: Box<LogicalPlan>,
        input_schema: &Schema,
        group_exprs: Vec<Expr>,
        grouping_sets: Vec<goose_ir::GroupingSet>,
        default_groups: Vec<Row>,
    ) -> LogicalPlan {
        let aggr_exprs: Vec<Expr> = self
            .aggs
            .iter()
            .enumerate()
            .map(|(n, agg)| agg.expr(input_schema, &format!("a{n}")))
            .collect();
        let mut fields: Vec<Field> = group_exprs
            .iter()
            .enumerate()
            .map(|(k, e)| Field::new(format!("g{k}"), e.get_type(), true))
            .collect();
        if !grouping_sets.is_empty() {
            fields.push(Field::new("set_id", DataType::Int64, false));
        }
        fields.extend(
            aggr_exprs
                .iter()
                .enumerate()
                .map(|(n, e)| Field::new(format!("a{n}"), e.get_type(), true)),
        );
        LogicalPlan::Aggregate {
            default_groups,
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            schema: Schema::new(fields),
        }
    }

    /// Groups the table's rows one at a time and evaluates each aggregate.
    fn reference(&self, data: &Data) -> Result<Vec<Row>, ErrorCode> {
        let rows: Vec<&Row> = data.rows[self.table]
            .iter()
            .filter(|row| {
                self.keep
                    .is_none_or(|column| row[index(&self.schema, column)] == b(true))
            })
            .collect();
        let key_at: Vec<usize> = self.keys.iter().map(|k| index(&self.schema, k)).collect();
        let sets = self
            .sets
            .clone()
            .unwrap_or_else(|| vec![(0..self.keys.len()).collect()]);
        let mut out = Vec::new();
        for (id, set) in sets.iter().enumerate() {
            let mut groups: BTreeMap<String, (Row, Vec<&Row>)> = BTreeMap::new();
            for &row in &rows {
                let key: Row = key_at
                    .iter()
                    .enumerate()
                    .map(|(k, &at)| {
                        if set.contains(&k) {
                            row[at].clone()
                        } else {
                            null(self.schema.fields()[at].data_type.clone())
                        }
                    })
                    .collect();
                let rendered = key.iter().map(render).collect::<Vec<_>>().join(" | ");
                groups
                    .entry(rendered)
                    .or_insert((key, Vec::new()))
                    .1
                    .push(row);
            }
            // An empty grouping set yields one row even without input.
            if set.is_empty() && groups.is_empty() {
                let key = key_at
                    .iter()
                    .map(|&at| null(self.schema.fields()[at].data_type.clone()))
                    .collect();
                groups.insert(String::new(), (key, Vec::new()));
            }
            for (_, (mut key, members)) in groups {
                if self.sets.is_some() {
                    key.push(i(id as i64));
                }
                for agg in &self.aggs {
                    key.push(agg.evaluate(&self.schema, &members)?);
                }
                out.push(key);
            }
        }
        Ok(out)
    }
}

/// Every core aggregate over column `v`, plus a filtered and a distinct count.
fn core_aggs(v: &'static str, flag: &'static str) -> Vec<Agg> {
    vec![
        Agg::count_star(),
        Agg::new(AggFunc::Count, v),
        Agg::new(AggFunc::Sum, v),
        Agg::new(AggFunc::Min, v),
        Agg::new(AggFunc::Max, v),
        Agg::new(AggFunc::Avg, v),
        Agg::new(AggFunc::Count, v).distinct(),
        Agg::count_star().filter(flag),
        Agg::new(AggFunc::Sum, v).filter(flag),
    ]
}

fn nf() -> ScalarValue {
    null(DataType::Float64)
}
fn ni() -> ScalarValue {
    null(DataType::Int64)
}
fn ns() -> ScalarValue {
    null(DataType::Utf8)
}

/// `k`, `s`, `v`, `x`, `o`, `flag`: a key, a string, an integer, a float, a
/// unique ordering column and a nullable boolean.
fn mixed_schema() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
        Field::new("o", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
    ])
}

fn mixed_rows(n: usize, seed: u64) -> Vec<Row> {
    let mut rng = Lcg(seed);
    let words = [
        "",
        "a",
        "é",
        "日本語",
        "🦆🦆",
        "abcdefghijkl",
        "abcdefghijklm",
    ];
    (0..n)
        .map(|row| {
            let k = match rng.below(5) {
                0 => ni(),
                n => i(n as i64),
            };
            let word = match rng.below(9) {
                0 => ns(),
                w => s(words[(w as usize - 1) % words.len()]),
            };
            let v = match rng.below(6) {
                0 => ni(),
                _ => i(rng.below(41) as i64 - 20),
            };
            let x = match rng.below(7) {
                0 => nf(),
                _ => f((rng.below(17) as f64 - 8.0) / 2.0),
            };
            let flag = match rng.below(3) {
                0 => null(DataType::Boolean),
                1 => b(false),
                _ => b(true),
            };
            vec![k, word, v, x, i(row as i64), flag]
        })
        .collect()
}

/// Every aggregate shape the reference implements.
fn all_aggs() -> Vec<Agg> {
    let mut aggs = core_aggs("v", "flag");
    aggs.extend([
        Agg::new(AggFunc::Sum, "x"),
        Agg::new(AggFunc::Avg, "x"),
        Agg::new(AggFunc::Min, "x"),
        Agg::new(AggFunc::Max, "x"),
        Agg::new(AggFunc::Min, "s"),
        Agg::new(AggFunc::Max, "s"),
        Agg::new(AggFunc::Count, "s").distinct(),
        Agg::new(AggFunc::Sum, "v").distinct(),
        Agg::new(AggFunc::Count, "x").distinct().filter("flag"),
        Agg::string_agg("s", "|").order_by("o", false),
        Agg::string_agg("s", ",").order_by("o", true).filter("flag"),
        Agg::new(AggFunc::ArrayAgg, "v").order_by("o", true),
        Agg::new(AggFunc::StddevSamp, "x"),
    ]);
    aggs
}

// ---------------------------------------------------------------------------
// Empty input
// ---------------------------------------------------------------------------

#[test]
fn empty_input_yields_one_row_per_empty_grouping_set_and_no_groups() {
    let schema = mixed_schema();
    let mut tables = Vec::new();
    // No batches, one empty batch, and rows that a filter removes entirely.
    for chunk in [1, 0] {
        let mut data = Data::default();
        data.table("t", &schema, Vec::new(), chunk);
        tables.push((data, None));
    }
    let mut data = Data::default();
    let rows = mixed_rows(40, 7)
        .into_iter()
        .map(|mut row| {
            row[5] = b(false);
            row
        })
        .collect();
    data.table("t", &schema, rows, 3);
    tables.push((data, Some("flag")));

    for (data, keep) in &tables {
        for query in [
            Query::new("t", &schema, &[], all_aggs()),
            Query::new("t", &schema, &["k"], all_aggs()),
            Query::new("t", &schema, &["k", "s"], all_aggs()),
            Query::new("t", &schema, &["k", "s"], all_aggs()).rollup(),
            Query::new("t", &schema, &["k", "s"], all_aggs()).cube(),
            Query::new("t", &schema, &["k"], all_aggs()).sets(vec![vec![0], vec![], vec![]]),
            Query::new("t", &schema, &["k"], vec![Agg::count_star()]).sets(vec![vec![0]]),
        ] {
            let query = match keep {
                Some(column) => query.keep(column),
                None => query,
            };
            check(&query, data, &MODES);
        }
    }
}

#[test]
fn aggregates_of_a_null_constant_are_null_in_every_mode() {
    let schema = mixed_schema();
    let mut data = Data::default();
    data.table("t", &schema, mixed_rows(60, 3), 4);
    let aggs = vec![
        Agg::constant(AggFunc::Sum, null(DataType::Null)),
        Agg::constant(AggFunc::Count, null(DataType::Null)),
        Agg::constant(AggFunc::StddevSamp, null(DataType::Null)),
        Agg::constant(AggFunc::Avg, null(DataType::Null)),
        Agg::new(AggFunc::Sum, "v"),
    ];
    for keys in [&[][..], &["k"][..]] {
        check(&Query::new("t", &schema, keys, aggs.clone()), &data, &MODES);
    }
}

// ---------------------------------------------------------------------------
// Special keys and values
// ---------------------------------------------------------------------------

#[test]
fn nan_signed_zero_infinity_and_null_keys_each_form_one_group() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Float64, true),
        Field::new("y", DataType::Float32, true),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let specials = [
        f64::NAN,
        -f64::NAN,
        f64::from_bits(0x7ff0_0000_0000_0001),
        f64::from_bits(0xfff8_0000_0000_00ff),
        -0.0,
        0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        1.5,
        -1.5,
    ];
    let mut rows = Vec::new();
    for round in 0..4i64 {
        for (n, &x) in specials.iter().enumerate() {
            let y = if n == 3 {
                f32::from_bits(0xffc0_0001)
            } else {
                x as f32
            };
            rows.push(vec![
                f(x),
                ScalarValue::Float32(y),
                i(round % 2),
                i(round * 10 + n as i64),
                b(n % 2 == 0),
            ]);
        }
        rows.push(vec![nf(), null(DataType::Float32), ni(), i(round), b(true)]);
    }
    let mut data = Data::default();
    data.table("t", &schema, rows, 4);
    let aggs = || {
        let mut aggs = core_aggs("v", "flag");
        aggs.extend([
            Agg::new(AggFunc::Min, "x"),
            Agg::new(AggFunc::Max, "x"),
            Agg::new(AggFunc::Sum, "x"),
            Agg::new(AggFunc::Min, "y"),
            Agg::new(AggFunc::Max, "y"),
            Agg::new(AggFunc::Count, "x").distinct(),
            Agg::new(AggFunc::Count, "y").distinct(),
        ]);
        aggs
    };
    for keys in [
        &["x"][..],
        &["y"][..],
        &["x", "k"][..],
        &["y", "x"][..],
        &["k"][..],
        &[][..],
    ] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["x", "k"], aggs()).rollup(),
        &data,
        &MODES,
    );
}

fn integer_schema() -> Schema {
    Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("i8", DataType::Int8, true),
        Field::new("u8", DataType::UInt8, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("u64", DataType::UInt64, true),
    ])
}

fn integer_aggs() -> Vec<Agg> {
    let mut aggs = Vec::new();
    for column in ["i8", "u8", "i64", "u64"] {
        aggs.extend([
            Agg::new(AggFunc::Sum, column),
            Agg::new(AggFunc::Min, column),
            Agg::new(AggFunc::Max, column),
            Agg::new(AggFunc::Count, column).distinct(),
        ]);
    }
    aggs.extend([
        Agg::new(AggFunc::Avg, "i8"),
        Agg::new(AggFunc::Avg, "u8"),
        Agg::new(AggFunc::Avg, "u64"),
    ]);
    aggs
}

#[test]
fn integer_extremes_group_and_aggregate_exactly() {
    let schema = integer_schema();
    let row = |g: i64, a: i8, b: u8, c: i64, d: u64| {
        vec![
            i(g),
            ScalarValue::Int8(a),
            ScalarValue::UInt8(b),
            i(c),
            ScalarValue::UInt64(d),
        ]
    };
    let mut rows = vec![
        // The signed sum overflows i64 halfway but its total fits.
        row(0, i8::MAX, u8::MAX, i64::MAX, u64::MAX),
        row(0, i8::MAX, u8::MAX, i64::MAX, 0),
        row(0, i8::MIN, 0, i64::MIN, 0),
        row(0, i8::MIN, u8::MAX, i64::MIN, 0),
        row(1, -1, 1, -2, 1 << 63),
        row(1, 0, 0, 0, (1 << 63) - 1),
        row(2, i8::MIN, 0, i64::MIN, 0),
        row(2, 1, 2, i64::MAX, u64::MAX),
    ];
    rows.push(vec![
        i(3),
        null(DataType::Int8),
        null(DataType::UInt8),
        ni(),
        null(DataType::UInt64),
    ]);
    let mut data = Data::default();
    data.table("t", &schema, rows, 3);
    for keys in [
        &["g"][..],
        &[][..],
        &["i8"][..],
        &["u8"][..],
        &["i64"][..],
        &["u64"][..],
        &["i8", "u64"][..],
        &["u8", "i64", "g"][..],
    ] {
        check(
            &Query::new("t", &schema, keys, integer_aggs()),
            &data,
            &MODES,
        );
    }
}

#[test]
fn integer_sum_overflow_is_an_error_in_every_mode() {
    let schema = integer_schema();
    let row = |g: i64, c: i64, d: u64| {
        vec![
            i(g),
            ScalarValue::Int8(1),
            ScalarValue::UInt8(1),
            i(c),
            ScalarValue::UInt64(d),
        ]
    };
    for (column, rows) in [
        ("i64", vec![row(0, i64::MAX, 0), row(1, 1, 0), row(0, 1, 0)]),
        (
            "i64",
            vec![row(0, i64::MIN, 0), row(1, 1, 0), row(0, -1, 0)],
        ),
        ("u64", vec![row(0, 0, u64::MAX), row(1, 0, 1), row(0, 0, 1)]),
    ] {
        let mut data = Data::default();
        data.table("t", &schema, rows, 1);
        for keys in [&["g"][..], &[][..]] {
            let query = Query::new("t", &schema, keys, vec![Agg::new(AggFunc::Sum, column)]);
            check(&query, &data, &MODES);
        }
    }
}

#[test]
fn decimal_sums_check_precision_38_after_combining_every_partial() {
    let schema = Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("d", DataType::Decimal(38, 2), true),
        Field::new("n", DataType::Decimal(12, 3), true),
    ]);
    let max = 10i128.pow(38) - 1;
    let row = |g: i64, d: i128, n: i128| vec![i(g), dec(d, 38, 2), dec(n, 12, 3)];
    // The reference adds rows in order, so alternating signs keep it in range while
    // partial sums in other modes may exceed 128 bits before they cancel.
    let mut fits = Vec::new();
    for g in 0..3 {
        for _ in 0..4 {
            fits.push(row(g, max, 10i128.pow(12) - 1));
            fits.push(row(g, -max, -(10i128.pow(12) - 1)));
        }
        fits.push(row(g, 12_345, -7));
        fits.push(vec![
            i(g),
            null(DataType::Decimal(38, 2)),
            null(DataType::Decimal(12, 3)),
        ]);
    }
    let aggs = || {
        vec![
            Agg::new(AggFunc::Sum, "d"),
            Agg::new(AggFunc::Avg, "d"),
            Agg::new(AggFunc::Min, "d"),
            Agg::new(AggFunc::Max, "d"),
            Agg::new(AggFunc::Sum, "n"),
            Agg::new(AggFunc::Avg, "n"),
            Agg::new(AggFunc::Count, "d").distinct(),
        ]
    };
    let mut data = Data::default();
    data.table("t", &schema, fits, 2);
    for keys in [&["g"][..], &[][..], &["d"][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }

    for rows in [
        vec![row(0, max, 0), row(0, 1, 0)],
        vec![row(0, -max, 0), row(1, 0, 0), row(0, -1, 0)],
        vec![row(0, max, 0), row(0, max, 0), row(0, max, 0)],
    ] {
        let mut data = Data::default();
        data.table("t", &schema, rows, 1);
        for keys in [&["g"][..], &[][..]] {
            let query = Query::new("t", &schema, keys, vec![Agg::new(AggFunc::Sum, "d")]);
            check(&query, &data, &MODES);
        }
    }
}

#[test]
fn multibyte_and_long_string_keys_group_by_their_full_bytes() {
    let schema = Schema::new(vec![
        Field::new("s", DataType::Utf8, true),
        Field::new("t", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("o", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let long = "x".repeat(40);
    let words: Vec<String> = vec![
        String::new(),
        "a".into(),
        "é".into(),
        "e\u{301}".into(),
        "日本語".into(),
        "🦆".into(),
        "abcdefghijk".into(),
        "abcdefghijkl".into(),
        "abcdefghijklm".into(),
        format!("{long}1"),
        format!("{long}2"),
        format!("{long}日本"),
        "z".repeat(300),
    ];
    let mut rows = Vec::new();
    for n in 0..(words.len() * 5) {
        let word = if n % 11 == 10 {
            ns()
        } else {
            s(&words[n * 7 % words.len()])
        };
        let other = s(&words[n % 3]);
        rows.push(vec![
            word,
            other,
            i(n as i64 % 9),
            i(n as i64),
            b(n % 3 != 0),
        ]);
    }
    let mut data = Data::default();
    data.table("t", &schema, rows, 4);
    let aggs = || {
        let mut aggs = core_aggs("v", "flag");
        aggs.extend([
            Agg::new(AggFunc::Min, "s"),
            Agg::new(AggFunc::Max, "s"),
            Agg::new(AggFunc::Count, "s").distinct(),
            Agg::string_agg("s", "·").order_by("o", false),
        ]);
        aggs
    };
    for keys in [&["s"][..], &["t"][..], &["s", "t"][..], &[][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["t", "s"], aggs()).cube(),
        &data,
        &MODES,
    );
}

#[test]
fn composite_keys_with_nulls_and_grouping_sets_keep_real_nulls_apart() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int8, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::Float64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let a_values = [
        ScalarValue::Int8(i8::MIN),
        ScalarValue::Int8(0),
        ScalarValue::Int8(i8::MAX),
        null(DataType::Int8),
    ];
    let b_values = [s(""), s("é"), ns()];
    let c_values = [f(-0.0), f(0.0), f(f64::NAN), nf(), f(2.5)];
    let mut rows = Vec::new();
    let mut n = 0i64;
    for a in &a_values {
        for bv in &b_values {
            for cv in &c_values {
                rows.push(vec![
                    a.clone(),
                    bv.clone(),
                    cv.clone(),
                    i(n % 5),
                    b(n % 4 != 1),
                ]);
                n += 1;
            }
        }
    }
    let mut data = Data::default();
    data.table("t", &schema, rows, 5);
    let aggs = || core_aggs("v", "flag");
    for keys in [&["a", "b", "c"][..], &["c", "a"][..], &["b", "a"][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["a", "b", "c"], aggs()).rollup(),
        &data,
        &MODES,
    );
    check(
        &Query::new("t", &schema, &["a", "b", "c"], aggs()).cube(),
        &data,
        &MODES,
    );
    check(
        &Query::new("t", &schema, &["a", "b"], aggs()).sets(vec![
            vec![0],
            vec![1],
            vec![0],
            vec![],
        ]),
        &data,
        &MODES,
    );
}

#[test]
fn variant_keys_keep_json_null_apart_from_sql_null() {
    let schema = Schema::new(vec![
        Field::new("j", DataType::Variant, true),
        Field::new("v", DataType::Int64, true),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let docs = [
        "1",
        "\"a\"",
        "\"日本\"",
        "[1,2]",
        "{\"a\":1}",
        "null",
        "true",
    ];
    let mut rows = Vec::new();
    for n in 0..(docs.len() * 4 + 3) {
        let key = if n % 8 == 7 {
            null(DataType::Variant)
        } else {
            ScalarValue::Variant(goose_ir::variant::parse_json(docs[n % docs.len()]).unwrap())
        };
        rows.push(vec![key, i(n as i64), b(n % 2 == 0)]);
    }
    let mut data = Data::default();
    data.table("t", &schema, rows, 3);
    let mut aggs = core_aggs("v", "flag");
    aggs.push(Agg::new(AggFunc::Min, "j"));
    aggs.push(Agg::new(AggFunc::Max, "j"));
    check(
        &Query::new("t", &schema, &["j"], aggs.clone()),
        &data,
        &MODES,
    );
    check(&Query::new("t", &schema, &[], aggs), &data, &MODES);
}

#[test]
fn narrow_temporal_boolean_and_float32_columns_aggregate_like_the_reference() {
    let schema = Schema::new(vec![
        Field::new("i16", DataType::Int16, true),
        Field::new("u16", DataType::UInt16, true),
        Field::new("u32", DataType::UInt32, true),
        Field::new("day", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("ok", DataType::Boolean, true),
        Field::new("f32", DataType::Float32, true),
    ]);
    let mut rng = Lcg(5);
    let rows: Vec<Row> = (0..90)
        .map(|n| {
            let pick = |rng: &mut Lcg| rng.below(6) != 0;
            vec![
                if pick(&mut rng) {
                    ScalarValue::Int16([i16::MIN, -1, 0, i16::MAX][n % 4])
                } else {
                    null(DataType::Int16)
                },
                if pick(&mut rng) {
                    ScalarValue::UInt16([0, 1, u16::MAX][n % 3])
                } else {
                    null(DataType::UInt16)
                },
                if pick(&mut rng) {
                    ScalarValue::UInt32([0, u32::MAX, 1 << 31][n % 3])
                } else {
                    null(DataType::UInt32)
                },
                if pick(&mut rng) {
                    ScalarValue::Date32([-719_162, 0, 19_000, 2_932_896][n % 4])
                } else {
                    null(DataType::Date32)
                },
                if pick(&mut rng) {
                    ScalarValue::TimestampMicros(
                        [i64::MIN + 1, -1, 0, 1_700_000_000_000_000][n % 4],
                    )
                } else {
                    null(DataType::TimestampMicros)
                },
                if pick(&mut rng) {
                    b(n % 3 == 0)
                } else {
                    null(DataType::Boolean)
                },
                if pick(&mut rng) {
                    ScalarValue::Float32([f32::NAN, -0.0, 0.0, 2.5, f32::NEG_INFINITY][n % 5])
                } else {
                    null(DataType::Float32)
                },
            ]
        })
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 4);
    let mut aggs = Vec::new();
    for column in ["i16", "u16", "u32", "day", "ts", "ok", "f32"] {
        aggs.extend([
            Agg::new(AggFunc::Min, column),
            Agg::new(AggFunc::Max, column),
            Agg::new(AggFunc::Count, column),
            Agg::new(AggFunc::Count, column).distinct(),
        ]);
    }
    for column in ["i16", "u16", "u32", "f32"] {
        aggs.extend([
            Agg::new(AggFunc::Sum, column),
            Agg::new(AggFunc::Avg, column),
        ]);
    }
    for keys in [
        &["ok"][..],
        &["day"][..],
        &["ts"][..],
        &["u32", "i16"][..],
        &["f32"][..],
        &[][..],
    ] {
        check(&Query::new("t", &schema, keys, aggs.clone()), &data, &MODES);
    }
}

// ---------------------------------------------------------------------------
// Distinct, filtered and ordered aggregates
// ---------------------------------------------------------------------------

#[test]
fn distinct_counts_ignore_nulls_and_merge_across_drivers_and_workers() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let floats = [f64::NAN, -f64::NAN, -0.0, 0.0, 1.0, f64::INFINITY];
    let rows: Vec<Row> = (0..3_000i64)
        .map(|n| {
            vec![
                if n % 13 == 0 { ni() } else { i(n % 3) },
                if n % 7 == 0 { ni() } else { i(n % 1_000) },
                if n % 5 == 0 {
                    nf()
                } else {
                    f(floats[n as usize % floats.len()])
                },
                if n % 11 == 0 {
                    ns()
                } else {
                    s(&format!("value-{:04}-日本", n % 777))
                },
                b(n % 3 != 1),
            ]
        })
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 64);
    let aggs = || {
        vec![
            Agg::new(AggFunc::Count, "v").distinct(),
            Agg::new(AggFunc::Sum, "v").distinct(),
            Agg::new(AggFunc::Avg, "v").distinct(),
            Agg::new(AggFunc::Count, "x").distinct(),
            Agg::new(AggFunc::Count, "s").distinct(),
            Agg::new(AggFunc::Count, "v").distinct().filter("flag"),
            Agg::new(AggFunc::Max, "s").distinct(),
            Agg::count_star(),
        ]
    };
    for keys in [&["k"][..], &[][..], &["x"][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["k"], aggs()).rollup(),
        &data,
        &MODES,
    );
}

#[test]
fn filtered_aggregates_skip_false_and_unknown_predicates() {
    let schema = mixed_schema();
    let mut rows = mixed_rows(200, 11);
    // A group whose rows all fail the filter, and one whose predicate is always NULL.
    for n in 0..5 {
        rows.push(vec![
            i(100),
            s("never"),
            i(n),
            f(n as f64),
            i(1_000 + n),
            b(false),
        ]);
        rows.push(vec![
            i(101),
            s("unknown"),
            i(n),
            f(n as f64),
            i(2_000 + n),
            null(DataType::Boolean),
        ]);
    }
    let mut data = Data::default();
    data.table("t", &schema, rows, 7);
    let aggs = || {
        vec![
            Agg::count_star().filter("flag"),
            Agg::new(AggFunc::Count, "v").filter("flag"),
            Agg::new(AggFunc::Sum, "v").filter("flag"),
            Agg::new(AggFunc::Avg, "x").filter("flag"),
            Agg::new(AggFunc::Min, "s").filter("flag"),
            Agg::new(AggFunc::Max, "x").filter("flag"),
            Agg::new(AggFunc::Count, "s").distinct().filter("flag"),
            Agg::string_agg("s", ";").order_by("o", true).filter("flag"),
            Agg::new(AggFunc::ArrayAgg, "v")
                .order_by("o", false)
                .filter("flag"),
            Agg::count_star(),
        ]
    };
    for keys in [&["k"][..], &[][..], &["s"][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["k", "s"], aggs()).rollup(),
        &data,
        &MODES,
    );
}

#[test]
fn ordered_string_and_array_aggregates_follow_their_sort_keys() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("o", DataType::Int64, true),
        Field::new("p", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let words = [
        "α",
        "beta",
        "日本語",
        "",
        "🦆",
        "long-string-value-over-twelve",
    ];
    let rows: Vec<Row> = (0..120i64)
        .map(|n| {
            vec![
                if n % 17 == 0 { ni() } else { i(n % 4) },
                if n % 9 == 4 {
                    ns()
                } else {
                    s(words[n as usize % words.len()])
                },
                if n % 6 == 5 { ni() } else { i(n * 3 % 11) },
                // `o` has NULLs and ties; `p` breaks every tie.
                if n % 10 == 3 { ni() } else { i(n % 7) },
                i((n * 37) % 120),
                b(n % 5 != 0),
            ]
        })
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 4);
    let aggs = || {
        vec![
            Agg::string_agg("s", ",")
                .order_by("o", true)
                .order_by("p", true),
            Agg::string_agg("s", " / ")
                .order_by("o", false)
                .order_by("p", false),
            Agg::string_agg("s", "").order_by("p", true),
            Agg::new(AggFunc::ArrayAgg, "v")
                .order_by("o", false)
                .order_by("p", true),
            Agg::new(AggFunc::ArrayAgg, "s").order_by("p", false),
            Agg::new(AggFunc::ArrayAgg, "v")
                .order_by("v", true)
                .order_by("p", true)
                .filter("flag"),
        ]
    };
    for keys in [&["k"][..], &[][..]] {
        check(&Query::new("t", &schema, keys, aggs()), &data, &MODES);
    }
    check(
        &Query::new("t", &schema, &["k"], aggs()).rollup(),
        &data,
        &MODES,
    );
}

// ---------------------------------------------------------------------------
// Spilling
// ---------------------------------------------------------------------------

#[test]
fn spilled_aggregation_matches_every_other_mode() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("g", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("x", DataType::Float64, true),
        Field::new("d", DataType::Decimal(38, 2), true),
        Field::new("o", DataType::Int64, false),
        Field::new("flag", DataType::Boolean, true),
    ]);
    let mut rng = Lcg(42);
    let specials = [f64::NAN, -0.0, 0.0, f64::INFINITY, 1.25];
    let rows: Vec<Row> = (0..24_000i64)
        .map(|n| {
            let group = rng.below(6_000) as i64;
            vec![
                if group % 997 == 0 {
                    ns()
                } else {
                    s(&format!("group-{group:05}-padding-日本語"))
                },
                if group % 991 == 0 { ni() } else { i(group) },
                if n % 9 == 0 {
                    ni()
                } else {
                    i(rng.below(1_000) as i64 - 500)
                },
                f(specials[n as usize % specials.len()]),
                dec(i128::from(rng.below(1 << 30)) * 10i128.pow(20), 38, 2),
                i(n),
                b(n % 4 != 0),
            ]
        })
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 512);
    let core = || {
        vec![
            Agg::count_star(),
            Agg::new(AggFunc::Sum, "v"),
            Agg::new(AggFunc::Min, "v"),
            Agg::new(AggFunc::Max, "x"),
            Agg::new(AggFunc::Avg, "v"),
            Agg::new(AggFunc::Sum, "d"),
            Agg::new(AggFunc::Sum, "v").filter("flag"),
        ]
    };
    let raw = || {
        vec![
            Agg::new(AggFunc::Count, "v").distinct(),
            Agg::new(AggFunc::Count, "x").distinct(),
            Agg::string_agg("k", ",").order_by("o", false),
            Agg::new(AggFunc::ArrayAgg, "v").order_by("o", true),
        ]
    };
    for (query, limit) in [
        (Query::new("t", &schema, &["k"], core()), 1 << 20),
        (Query::new("t", &schema, &["g", "k"], core()), 1 << 20),
        (Query::new("t", &schema, &["g"], raw()), 2 << 20),
        (Query::new("t", &schema, &["g"], core()).rollup(), 2 << 20),
    ] {
        let spilled = check(
            &query,
            &data,
            &[Mode::Serial, Mode::Parallel, Mode::Tight(limit)],
        );
        assert!(
            spilled > 0,
            "{} must spill under {limit} bytes",
            query.label
        );
    }
}

#[test]
fn cancellation_while_replaying_a_spill_releases_every_reservation() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering as AtomicOrdering;

    use goose_vector::IoError;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;

    /// Cancels the query as soon as a spilled batch is read back.
    struct CancelOnRead(Arc<AtomicBool>, goose_io::DiskSpillRuntime);
    struct Reader(Arc<AtomicBool>, Box<dyn SpillFileReader>);
    struct Writer(Arc<AtomicBool>, Box<dyn SpillFileWriter>);

    impl SpillRuntime for CancelOnRead {
        fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(Writer(
                self.0.clone(),
                self.1.create_spill_file(tag)?,
            )))
        }
        fn bytes_spilled(&self) -> u64 {
            self.1.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.1.files_created()
        }
    }
    impl SpillFileWriter for Writer {
        fn retained_bytes(&self) -> usize {
            self.1.retained_bytes()
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.1.write_batch(batch)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            Ok(Box::new(Reader(self.0, self.1.finish()?)))
        }
    }
    impl SpillFileReader for Reader {
        fn num_batches(&self) -> usize {
            self.1.num_batches()
        }
        fn decoded_batch_bytes(&self, idx: usize) -> Option<usize> {
            self.1.decoded_batch_bytes(idx)
        }
        fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError> {
            self.0.store(true, AtomicOrdering::Release);
            self.1.read_batch(idx)
        }
    }

    let schema = Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, true),
        Field::new("o", DataType::Int64, false),
    ]);
    let rows: Vec<Row> = (0..20_000i64)
        .map(|n| vec![s(&format!("key-{:05}-padding", n % 5_000)), i(n % 37), i(n)])
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 256);
    for aggs in [
        vec![Agg::count_star(), Agg::new(AggFunc::Sum, "v")],
        vec![Agg::new(AggFunc::Count, "v").distinct()],
        vec![Agg::string_agg("k", ",").order_by("o", true)],
    ] {
        let logical =
            goose_ir::test_support::bind_test_plan(Query::new("t", &schema, &["k"], aggs).plan());
        let cfg = Mode::Tight(0).config();
        let plan = PhysicalPlanner::new(&cfg, &data.catalog)
            .plan(&logical)
            .unwrap();
        let dir = TestDir::new("hash-agg-cancel");
        let cancel = Arc::new(AtomicBool::new(false));
        let runtime = Arc::new(CancelOnRead(
            cancel.clone(),
            goose_io::DiskSpillRuntime::new(dir.path()),
        ));
        let pool = MemoryPool::new(512 << 10);
        let ctx = ExecutionContext::local(&cfg, &data.catalog)
            .with_shared_cancelled(cancel.clone())
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime.clone());
        let error = execute_physical_plan(&plan, &ctx).unwrap_err();
        assert_eq!(error.code, ErrorCode::Cancelled, "{error}");
        assert!(runtime.bytes_spilled() > 0);
        drop(ctx);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= 512 << 10);
    }
}

#[test]
fn arg_extrema_retain_null_payloads_across_parallel_and_spill() {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Utf8, true),
        Field::new("v", DataType::Int64, true),
        Field::new("o", DataType::Int64, true),
    ]);
    // Ensure both global and per-group extreme ordering keys frequently carry NULL payloads
    // and some rows carry NULL ordering keys (which must be skipped).
    let rows: Vec<Row> = (0..18_000i64)
        .map(|n| {
            let group = n % 3_000;
            let key = s(&format!("arg-group-{group:05}-padding-text"));
            let ord = if n % 17 == 0 { ni() } else { i(n) };
            let val = if !(3_000..15_000).contains(&n) || n % 5 == 0 {
                ni()
            } else {
                i(n * 3 + 1)
            };
            vec![key, val, ord]
        })
        .collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 256);

    let aggs = || {
        vec![
            Agg::pair(AggFunc::ArgMax, "v", "o"),
            Agg::pair(AggFunc::ArgMin, "v", "o"),
        ]
    };
    // Ungrouped (Serial + Parallel partial/final combine)
    check(
        &Query::new("t", &schema, &[], aggs()),
        &data,
        &[Mode::Serial, Mode::Parallel],
    );
    // Grouped (Serial + Parallel + Tight spill)
    let spilled = check(
        &Query::new("t", &schema, &["k"], aggs()),
        &data,
        &[Mode::Serial, Mode::Parallel, Mode::Tight(512 << 10)],
    );
    assert!(spilled > 0, "expected grouped ARG_MAX/ARG_MIN to spill");
}

#[test]
fn batch2_distributed_aggregates_partial_final_and_spill_parity() {
    use goose_ir::VariantBuilder;
    use goose_ir::VariantRef;

    let schema = Schema::new(vec![
        Field::new("grp", DataType::Utf8, false),
        Field::new("ord", DataType::Int64, false),
        Field::new("x", DataType::Int64, true),
        Field::new("u", DataType::UInt32, true),
        Field::new("jk", DataType::Utf8, true),
    ]);
    let mut rows: Vec<Row> = Vec::new();
    for idx in 1..=200i64 {
        let grp = if idx <= 100 { "g1" } else { "g2" };
        let x = if idx % 10 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(idx)
        };
        let u = if idx % 10 == 0 {
            ScalarValue::Null(DataType::UInt32)
        } else {
            ScalarValue::UInt32(idx as u32)
        };
        let jk = if idx % 15 == 0 {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!("k{}", idx % 7))
        };
        rows.push(vec![
            ScalarValue::Utf8(grp.into()),
            ScalarValue::Int64(idx),
            x,
            u,
            jk,
        ]);
    }
    // Group with all NULL values.
    rows.push(vec![
        ScalarValue::Utf8("g_null".into()),
        ScalarValue::Int64(999),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Null(DataType::UInt32),
        ScalarValue::Null(DataType::Utf8),
    ]);

    let mut data = Data::default();
    data.table("t", &schema, rows, 17);

    let mut qb = VariantBuilder::new();
    qb.begin_array();
    qb.add_f64(0.0);
    qb.add_f64(0.5);
    qb.add_f64(1.0);
    qb.end_array().unwrap();
    let q_arr = ScalarValue::Variant(qb.finish().unwrap());

    let aggr_exprs = vec![
        Expr::Aggregate {
            func: AggFunc::ApproxPercentile,
            args: vec![
                col_typed(None, "x", DataType::Int64),
                Expr::Literal(ScalarValue::Float64(0.5)),
            ],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        },
        Expr::Aggregate {
            func: AggFunc::ApproxQuantiles,
            args: vec![col_typed(None, "x", DataType::Int64), Expr::Literal(q_arr)],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Variant,
        },
        Expr::Aggregate {
            func: AggFunc::ArrayAgg,
            args: vec![col_typed(None, "x", DataType::Int64)],
            order_by: vec![SortExpr::new(
                col_typed(None, "ord", DataType::Int64),
                false,
                false,
            )],
            distinct: false,
            ignore_nulls: true,
            limit: Some(3),
            filter: None,
            data_type: DataType::Variant,
        },
        Expr::Aggregate {
            func: AggFunc::JsonObjectAgg,
            args: vec![
                col_typed(None, "jk", DataType::Utf8),
                col_typed(None, "x", DataType::Int64),
            ],
            order_by: vec![],
            distinct: false,
            ignore_nulls: true,
            limit: None,
            filter: None,
            data_type: DataType::Variant,
        },
        Expr::Aggregate {
            func: AggFunc::BitAndAgg,
            args: vec![col_typed(None, "x", DataType::Int64)],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Int64,
        },
        Expr::Aggregate {
            func: AggFunc::BitOrAgg,
            args: vec![col_typed(None, "u", DataType::UInt32)],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::UInt32,
        },
        Expr::Aggregate {
            func: AggFunc::BitXorAgg,
            args: vec![col_typed(None, "x", DataType::Int64)],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Int64,
        },
        Expr::Aggregate {
            func: AggFunc::ApproxQuantile,
            args: vec![
                col_typed(None, "x", DataType::Int64),
                Expr::Literal(ScalarValue::Float64(0.9)),
            ],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        },
    ];
    let group_exprs = vec![col_typed(None, "grp", DataType::Utf8)];
    let out_schema = Schema::new(vec![
        Field::new("grp", DataType::Utf8, false),
        Field::new("ap50", DataType::Float64, true),
        Field::new("aq", DataType::Variant, true),
        Field::new("arr_top3", DataType::Variant, true),
        Field::new("jobj", DataType::Variant, true),
        Field::new("band", DataType::Int64, true),
        Field::new("bor", DataType::UInt32, true),
        Field::new("bxor", DataType::Int64, true),
        Field::new("aq90", DataType::Float64, true),
    ]);
    let logical = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            schema.clone(),
        ))),
        group_exprs,
        grouping_sets: vec![],
        aggr_exprs,
        default_groups: vec![],
        schema: out_schema,
    };

    let mut serial_rows = execute(&logical, &data.catalog, Mode::Serial).rows.unwrap();
    serial_rows.sort();
    for mode in [Mode::Parallel, Mode::InProcess, Mode::Tight(2 << 20)] {
        let mut got = execute(&logical, &data.catalog, mode).rows.unwrap();
        got.sort();
        assert_eq!(got.len(), 3, "mode {mode:?}");
        for (row, base) in got.iter().zip(&serial_rows) {
            // Group key, ordered ARRAY_AGG IGNORE NULLS LIMIT 3, BIT_*_AGG must match identically.
            assert_eq!(row[0], base[0], "grp mismatch in {mode:?}");
            assert_eq!(row[3], base[3], "array_agg mismatch in {mode:?}");
            assert_eq!(row[5], base[5], "bit_and_agg mismatch in {mode:?}");
            assert_eq!(row[6], base[6], "bit_or_agg mismatch in {mode:?}");
            assert_eq!(row[7], base[7], "bit_xor_agg mismatch in {mode:?}");
            assert_eq!(row[8], base[8], "approx_quantile mismatch in {mode:?}");
            // Check g_null produces NULL across every aggregate.
            if row[0] == ScalarValue::Utf8("g_null".into()) {
                for (c, val) in row.iter().enumerate().skip(1) {
                    assert!(val.is_null(), "expected NULL at col {c} in {mode:?}");
                }
            } else {
                let ScalarValue::Float64(p50) = row[1] else {
                    panic!("expected float64 p50 in {mode:?}");
                };
                let expected_range = if row[0] == ScalarValue::Utf8("g1".into()) {
                    40.0..=60.0
                } else {
                    140.0..=160.0
                };
                assert!(
                    expected_range.contains(&p50),
                    "p50={p50} outside {expected_range:?} in {mode:?}"
                );
                let ScalarValue::Variant(qv) = &row[2] else {
                    panic!("expected variant quantiles in {mode:?}");
                };
                let VariantRef::Array(qitems) = qv.as_ref() else {
                    panic!("expected variant array quantiles in {mode:?}");
                };
                assert_eq!(qitems.len(), 3);
                let ScalarValue::Variant(jv) = &row[4] else {
                    panic!("expected variant json object in {mode:?}");
                };
                let VariantRef::Object(obj) = jv.as_ref() else {
                    panic!("expected variant object in {mode:?}");
                };
                assert_eq!(obj.len(), 7);
            }
        }
    }

    // Empty table across Serial + InProcess distributed workers -> all aggregates return NULL.
    let mut empty_data = Data::default();
    empty_data.table("t", &schema, vec![], 8);
    let empty_logical = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: match &logical {
            LogicalPlan::Aggregate { aggr_exprs, .. } => aggr_exprs.clone(),
            _ => unreachable!(),
        },
        default_groups: vec![],
        schema: Schema::new(vec![
            Field::new("ap50", DataType::Float64, true),
            Field::new("aq", DataType::Variant, true),
            Field::new("arr_top3", DataType::Variant, true),
            Field::new("jobj", DataType::Variant, true),
            Field::new("band", DataType::Int64, true),
            Field::new("bor", DataType::UInt32, true),
            Field::new("bxor", DataType::Int64, true),
            Field::new("aq90", DataType::Float64, true),
        ]),
    };
    for mode in [Mode::Serial, Mode::InProcess] {
        let got = execute(&empty_logical, &empty_data.catalog, mode)
            .rows
            .unwrap();
        assert_eq!(got.len(), 1, "empty global agg should emit 1 row");
        for (c, val) in got[0].iter().enumerate() {
            assert!(
                val.is_null(),
                "expected NULL at col {c} on empty table in {mode:?}"
            );
        }
    }
}

#[test]
fn approx_quantiles_checks_exact_decimal_bounds_and_widened_float32() {
    use goose_ir::VariantBuilder;
    use goose_ir::VariantRef;

    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let rows: Vec<Vec<ScalarValue>> = (1..=5).map(|i| vec![ScalarValue::Int64(i * 10)]).collect();
    let mut data = Data::default();
    data.table("t", &schema, rows, 8);

    let plan_with_quantiles = |q_arr: ScalarValue| LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            schema.clone(),
        ))),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::ApproxQuantiles,
            args: vec![col_typed(None, "x", DataType::Int64), Expr::Literal(q_arr)],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Variant,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![Field::new("aq", DataType::Variant, true)]),
    };

    let mut qb = VariantBuilder::new();
    qb.begin_array();
    qb.add_f32(0.0);
    qb.add_f32(0.5);
    qb.add_f32(1.0);
    qb.end_array().unwrap();
    let got = execute(
        &plan_with_quantiles(ScalarValue::Variant(qb.finish().unwrap())),
        &data.catalog,
        Mode::Serial,
    )
    .rows
    .unwrap();
    assert_eq!(got.len(), 1);
    let ScalarValue::Variant(v) = &got[0][0] else {
        panic!("expected variant array, got {:?}", got[0][0]);
    };
    let VariantRef::Array(items) = v.as_ref() else {
        panic!("expected variant array, got {:?}", v.as_ref());
    };
    assert_eq!(items.len(), 3);
    assert_eq!(items.get(0), Some(VariantRef::Float(10.0)));
    assert_eq!(items.get(2), Some(VariantRef::Float(50.0)));

    // 1.00000000000000001 rounds to 1.0 in f64; exact decimal range validation must reject it.
    let mut bad = VariantBuilder::new();
    bad.begin_array();
    bad.add_decimal128(100_000_000_000_000_001_i128, 17);
    bad.end_array().unwrap();
    let err = execute(
        &plan_with_quantiles(ScalarValue::Variant(bad.finish().unwrap())),
        &data.catalog,
        Mode::Serial,
    )
    .rows
    .unwrap_err();
    assert_eq!(err.0, ErrorCode::InvalidSql, "{err:?}");
}
