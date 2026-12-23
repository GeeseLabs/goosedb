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

//! Edge cases for window functions, joins and set operations. Every query runs
//! serially, with many drivers over tiny batches, on two in-process workers, and
//! under a memory pool with a spill directory. All modes must agree with a
//! row-at-a-time reference computed in the test.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::*;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFrameBound as Bound;
use goose_ir::WindowFrameUnits;
use goose_ir::WindowFunc;
use goose_ir::binary;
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
    /// Many drivers over three-row batches so every operator merges partial state.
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

fn execute(logical: &LogicalPlan, catalog: &Catalog, mode: Mode) -> Outcome {
    let cfg = mode.config();
    let logical = goose_ir::test_support::bind_test_plan(logical.clone());
    let plan = match PhysicalPlanner::new(&cfg, catalog).plan(&logical) {
        Ok(plan) => plan,
        Err(e) => {
            return Outcome {
                rows: Err((e.code, e.message.clone())),
                spilled: 0,
            };
        }
    };
    let collect = |batches: Vec<RowVector>| -> Vec<Row> {
        batches
            .iter()
            .flat_map(|batch| {
                let batch = batch.compact();
                (0..batch.num_rows)
                    .map(|r| {
                        (0..batch.columns.len())
                            .map(|c| batch.column(c).get_scalar(r))
                            .collect()
                    })
                    .collect::<Vec<Row>>()
            })
            .collect()
    };
    match mode {
        Mode::InProcess => Outcome {
            rows: Coordinator::execute(&plan, &cfg, catalog)
                .map(|(batches, _)| collect(batches))
                .map_err(|e| (e.code, e.message.clone())),
            spilled: 0,
        },
        Mode::Tight(limit) => {
            let dir = TestDir::new("window-join-setops");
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
                        rows.extend(collect(vec![batch?]));
                    }
                    Ok(rows)
                })
                .map_err(|e| (e.code, e.message.clone()));
            drop(ctx);
            assert_eq!(pool.reserved_bytes(), 0, "{mode:?} leaked reservations");
            assert!(pool.peak_bytes() <= limit);
            Outcome {
                rows,
                spilled: runtime.bytes_spilled(),
            }
        }
        Mode::Serial | Mode::Parallel => {
            let ctx = ExecutionContext::local(&cfg, catalog);
            Outcome {
                rows: execute_physical_plan(&plan, &ctx)
                    .map(|(batches, _)| collect(batches))
                    .map_err(|e| (e.code, e.message.clone())),
                spilled: 0,
            }
        }
    }
}

/// Order-insensitive row key. SQL treats -0.0 and +0.0 as equal and all NaNs as
/// one value, so both render the same way.
fn render(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Float64(v) if v.is_nan() => "F(NaN)".into(),
        ScalarValue::Float64(v) if *v == 0.0 => "F(0)".into(),
        ScalarValue::Float64(v) => format!("F({v:?})"),
        ScalarValue::Float32(v) if v.is_nan() => "F(NaN)".into(),
        ScalarValue::Float32(v) if *v == 0.0 => "F(0)".into(),
        ScalarValue::Float32(v) => format!("F({:?})", f64::from(*v)),
        ScalarValue::Null(_) => "NULL".into(),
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

#[track_caller]
fn assert_rows(logical: &LogicalPlan, catalog: &Catalog, expected: &[Row]) {
    let expected = multiset(expected);
    for mode in MODES {
        let got = execute(logical, catalog, mode)
            .rows
            .unwrap_or_else(|e| panic!("{mode:?} failed: {e:?}"));
        assert_eq!(multiset(&got), expected, "{mode:?} returned wrong rows");
    }
}

#[track_caller]
fn assert_error(logical: &LogicalPlan, catalog: &Catalog, code: ErrorCode) {
    for mode in MODES {
        match execute(logical, catalog, mode).rows {
            Err((got, _)) => assert_eq!(got, code, "{mode:?} returned the wrong error"),
            Ok(rows) => panic!("{mode:?} returned {} rows instead of {code:?}", rows.len()),
        }
    }
}

/// Splits `rows` into batches of `chunk` rows. A chunk of zero yields one empty table.
fn table(catalog: &mut Catalog, name: &str, schema: &Schema, rows: &[Row], chunk: usize) {
    let batches = rows
        .chunks(chunk.max(1))
        .map(|part| {
            let cols = (0..schema.fields().len())
                .map(|c| part.iter().map(|row| row[c].clone()).collect())
                .collect();
            make_batch(schema, cols)
        })
        .collect();
    catalog.insert(
        name.into(),
        Arc::new(MemoryTableSource::new(name, schema.clone(), batches)),
    );
}

fn scan(name: &str, schema: &Schema) -> Box<LogicalPlan> {
    Box::new(LogicalPlan::TableScan(TableScanSpec::new(
        name,
        schema.clone(),
    )))
}

fn c(schema: &Schema, name: &str) -> Expr {
    let field = schema
        .fields()
        .iter()
        .find(|f| f.name == name)
        .unwrap_or_else(|| panic!("no column {name}"));
    col_typed(None, name, field.data_type.clone())
}

fn i(v: i64) -> ScalarValue {
    ScalarValue::Int64(v)
}
fn f(v: f64) -> ScalarValue {
    ScalarValue::Float64(v)
}
fn null(dt: DataType) -> ScalarValue {
    ScalarValue::Null(dt)
}
fn ni() -> ScalarValue {
    null(DataType::Int64)
}
fn nf() -> ScalarValue {
    null(DataType::Float64)
}
fn s(v: &str) -> ScalarValue {
    ScalarValue::Utf8(v.into())
}

/// SQL ordering for floats: -0.0 equals +0.0 and NaN sorts above +Inf.
fn sql_cmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => a.partial_cmp(&b).unwrap(),
    }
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
// Window functions
// ---------------------------------------------------------------------------

fn window_expr(
    func: WindowFunc,
    args: Vec<Expr>,
    partition: Vec<Expr>,
    order: Vec<SortExpr>,
    frame: Option<WindowFrame>,
    name: &str,
    data_type: DataType,
) -> (String, WindowExpr) {
    (
        name.into(),
        WindowExpr {
            func,
            args,
            partition_by: partition,
            order_by: order,
            frame,
            filter: None,
            data_type,
            ignore_nulls: false,
        },
    )
}

fn window(
    input: Box<LogicalPlan>,
    input_schema: &Schema,
    named_exprs: Vec<(String, WindowExpr)>,
) -> LogicalPlan {
    let mut fields = input_schema.fields().to_vec();
    let mut exprs = Vec::with_capacity(named_exprs.len());
    for (name, w) in named_exprs {
        fields.push(Field::new(name, w.data_type.clone(), true));
        exprs.push(w);
    }
    LogicalPlan::Window {
        input,
        window_exprs: exprs,
        partition_limit: None,
        schema: Schema::new(fields),
    }
}

fn rows_frame(start: Bound, end: Bound) -> Option<WindowFrame> {
    Some(WindowFrame {
        units: WindowFrameUnits::Rows,
        start,
        end,
    })
}

fn integer_literal(dt: &DataType, v: i128) -> ScalarValue {
    ScalarValue::from_integer(v, dt).unwrap()
}

fn max_of(dt: &DataType) -> i128 {
    match dt {
        DataType::Int8 => i128::from(i8::MAX),
        DataType::Int16 => i128::from(i16::MAX),
        DataType::Int32 => i128::from(i32::MAX),
        DataType::Int64 => i128::from(i64::MAX),
        DataType::UInt8 => i128::from(u8::MAX),
        DataType::UInt16 => i128::from(u16::MAX),
        DataType::UInt32 => i128::from(u32::MAX),
        DataType::UInt64 => i128::from(u64::MAX),
        other => panic!("not an integer type {other:?}"),
    }
}

const INTEGER_TYPES: [DataType; 8] = [
    DataType::Int8,
    DataType::Int16,
    DataType::Int32,
    DataType::Int64,
    DataType::UInt8,
    DataType::UInt16,
    DataType::UInt32,
    DataType::UInt64,
];

/// Two partitions plus a NULL partition; the order key is unique within each.
fn offset_input() -> (Catalog, Schema, Vec<Row>) {
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
    ]);
    let rows: Vec<Row> = vec![
        vec![i(1), i(1), i(10)],
        vec![i(1), i(2), ni()],
        vec![i(1), i(3), i(30)],
        vec![i(1), i(4), i(40)],
        vec![i(2), i(1), i(-5)],
        vec![ni(), i(1), i(7)],
        vec![ni(), i(2), i(8)],
    ];
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 2);
    (catalog, schema, rows)
}

/// Reference LAG/LEAD over `offset_input`.
fn shifted(rows: &[Row], lag: bool, delta: Option<i128>, default: &ScalarValue) -> Vec<Row> {
    let mut out = Vec::new();
    for row in rows {
        let part: Vec<&Row> = {
            let mut part: Vec<&Row> = rows.iter().filter(|r| r[0] == row[0]).collect();
            part.sort_by_key(|r| match r[1] {
                ScalarValue::Int64(o) => o,
                _ => unreachable!(),
            });
            part
        };
        let at = part.iter().position(|r| *r == row).unwrap() as i128;
        let value = match delta {
            None => ni(),
            Some(d) => {
                let target = if lag { at - d } else { at + d };
                if (0..part.len() as i128).contains(&target) {
                    part[target as usize][2].clone()
                } else {
                    default.clone()
                }
            }
        };
        let mut row = row.clone();
        row.push(value);
        out.push(row);
    }
    out
}

#[test]
fn lag_and_lead_accept_offsets_of_every_integer_width() {
    let (catalog, schema, rows) = offset_input();
    let order = || vec![SortExpr::new(c(&schema, "o"), true, false)];
    let part = || vec![c(&schema, "p")];
    for dt in INTEGER_TYPES {
        for (lag, delta) in [
            (true, 0),
            (true, 1),
            (false, 2),
            (true, 3),
            (false, max_of(&dt)),
        ] {
            let func = if lag {
                WindowFunc::Lag
            } else {
                WindowFunc::Lead
            };
            let offset = lit(integer_literal(&dt, delta));
            // Without a default, a row outside the partition is NULL.
            let plain = window(
                scan("t", &schema),
                &schema,
                vec![window_expr(
                    func,
                    vec![c(&schema, "v"), offset.clone()],
                    part(),
                    order(),
                    None,
                    "w",
                    DataType::Int64,
                )],
            );
            assert_rows(&plain, &catalog, &shifted(&rows, lag, Some(delta), &ni()));
            // With a default, only an out-of-range target takes it; a NULL value stays NULL.
            let defaulted = window(
                scan("t", &schema),
                &schema,
                vec![window_expr(
                    func,
                    vec![c(&schema, "v"), offset, lit(ScalarValue::Int64(-1))],
                    part(),
                    order(),
                    None,
                    "w",
                    DataType::Int64,
                )],
            );
            assert_rows(
                &defaulted,
                &catalog,
                &shifted(&rows, lag, Some(delta), &i(-1)),
            );
        }
    }
}

#[test]
fn lag_offset_column_handles_nulls_widths_and_rejects_negative_values() {
    let schema = Schema::new(vec![
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("k32", DataType::Int32, true),
        Field::new("k16", DataType::Int16, true),
        Field::new("ku32", DataType::UInt32, true),
    ]);
    let rows: Vec<Row> = (0..6)
        .map(|n| {
            let k = [1, 0, 2, -1, 9, 5][n as usize];
            let int = |dt: DataType| {
                if k < 0 {
                    null(dt)
                } else {
                    integer_literal(&dt, k)
                }
            };
            vec![
                i(n),
                i(100 + n),
                int(DataType::Int32),
                int(DataType::Int16),
                int(DataType::UInt32),
            ]
        })
        .collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 4);
    let expected: Vec<Row> = rows
        .iter()
        .map(|row| {
            let ScalarValue::Int64(n) = row[0] else {
                unreachable!()
            };
            let value = match row[2] {
                ScalarValue::Int32(k) if n >= i64::from(k) => i(100 + n - i64::from(k)),
                ScalarValue::Int32(_) => i(-7),
                // A NULL offset yields NULL, never the default.
                _ => ni(),
            };
            let mut row = row.clone();
            row.push(value);
            row
        })
        .collect();
    for offset in ["k32", "k16", "ku32"] {
        let plan = window(
            scan("t", &schema),
            &schema,
            vec![window_expr(
                WindowFunc::Lag,
                vec![
                    c(&schema, "v"),
                    c(&schema, offset),
                    lit(ScalarValue::Int64(-7)),
                ],
                vec![],
                vec![SortExpr::new(c(&schema, "o"), true, false)],
                None,
                "w",
                DataType::Int64,
            )],
        );
        assert_rows(&plan, &catalog, &expected);
    }
    for negative in [ScalarValue::Int32(-1), ScalarValue::Int8(i8::MIN)] {
        let plan = window(
            scan("t", &schema),
            &schema,
            vec![window_expr(
                WindowFunc::Lead,
                vec![c(&schema, "v"), lit(negative)],
                vec![],
                vec![SortExpr::new(c(&schema, "o"), true, false)],
                None,
                "w",
                DataType::Int64,
            )],
        );
        assert_error(&plan, &catalog, ErrorCode::InvalidSql);
    }
}

/// Values covering NULL, NaN, both infinities and both zeros.
const SPECIALS: [Option<f64>; 9] = [
    None,
    Some(f64::NAN),
    Some(f64::INFINITY),
    Some(f64::NEG_INFINITY),
    Some(-0.0),
    Some(0.0),
    Some(1.5),
    Some(-2.25),
    Some(4.0),
];

#[derive(Clone, Copy)]
enum Agg {
    Sum,
    Count,
    Min,
    Max,
    First,
    Last,
}

impl Agg {
    fn func(self) -> WindowFunc {
        match self {
            Agg::Sum => WindowFunc::Sum,
            Agg::Count => WindowFunc::Count,
            Agg::Min => WindowFunc::Min,
            Agg::Max => WindowFunc::Max,
            Agg::First => WindowFunc::FirstValue,
            Agg::Last => WindowFunc::LastValue,
        }
    }
    fn data_type(self) -> DataType {
        match self {
            Agg::Count => DataType::Int64,
            _ => DataType::Float64,
        }
    }

    /// Folds frame values in order, as the engine does for a frame that restarts.
    fn fold(self, frame: &[Option<f64>]) -> ScalarValue {
        let present = || frame.iter().flatten().copied();
        match self {
            Agg::Count => i(present().count() as i64),
            Agg::Sum => {
                if present().next().is_none() {
                    nf()
                } else {
                    f(present().fold(0.0, |a, b| a + b))
                }
            }
            Agg::Min => present().min_by(|a, b| sql_cmp(*a, *b)).map_or(nf(), f),
            Agg::Max => present().max_by(|a, b| sql_cmp(*a, *b)).map_or(nf(), f),
            Agg::First => frame.first().map_or(nf(), |v| v.map_or(nf(), f)),
            Agg::Last => frame.last().map_or(nf(), |v| v.map_or(nf(), f)),
        }
    }
}

const AGGS: [Agg; 6] = [
    Agg::Sum,
    Agg::Count,
    Agg::Min,
    Agg::Max,
    Agg::First,
    Agg::Last,
];

fn float_input(rows: usize, partitions: u64, seed: u64) -> (Catalog, Schema, Vec<Row>) {
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("o", DataType::Int64, false),
        Field::new("x", DataType::Float64, true),
    ]);
    let mut rng = Lcg(seed);
    let mut data: Vec<Row> = (0..rows)
        .map(|n| {
            // Partition `partitions` holds only NULLs and the NULL partition key is its own group.
            let p = rng.below(partitions + 2);
            let x = if p == partitions {
                None
            } else {
                SPECIALS[rng.below(SPECIALS.len() as u64) as usize]
            };
            vec![
                if p == partitions + 1 {
                    ni()
                } else {
                    i(p as i64)
                },
                i(n as i64),
                x.map_or(nf(), f),
            ]
        })
        .collect();
    // A single-row partition.
    data.push(vec![i(1_000), i(rows as i64), f(2.0)]);
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &data, 7);
    (catalog, schema, data)
}

/// Reference ROWS frame evaluation. `o` is unique, so the order is total.
fn reference_rows_frame(rows: &[Row], agg: Agg, start: Bound, end: Bound) -> Vec<Row> {
    let mut parts: BTreeMap<String, Vec<&Row>> = BTreeMap::new();
    for row in rows {
        parts.entry(render(&row[0])).or_default().push(row);
    }
    let mut out = Vec::new();
    for part in parts.values_mut() {
        part.sort_by_key(|r| match r[1] {
            ScalarValue::Int64(o) => o,
            _ => unreachable!(),
        });
        let len = part.len() as i128;
        let values: Vec<Option<f64>> = part
            .iter()
            .map(|r| match r[2] {
                ScalarValue::Float64(v) => Some(v),
                _ => None,
            })
            .collect();
        for (at, row) in part.iter().enumerate() {
            let at = at as i128;
            let lo = match start {
                Bound::UnboundedPreceding => 0,
                Bound::Preceding(n) => at - i128::from(n),
                Bound::CurrentRow => at,
                Bound::Following(n) => at + i128::from(n),
                Bound::UnboundedFollowing => len,
                Bound::RangePreceding(_) | Bound::RangeFollowing(_) => unreachable!("ROWS only"),
            }
            .clamp(0, len);
            let hi = match end {
                Bound::UnboundedPreceding => 0,
                Bound::Preceding(n) => at - i128::from(n) + 1,
                Bound::CurrentRow => at + 1,
                Bound::Following(n) => at + i128::from(n) + 1,
                Bound::UnboundedFollowing => len,
                Bound::RangePreceding(_) | Bound::RangeFollowing(_) => unreachable!("ROWS only"),
            }
            .clamp(0, len);
            let frame = if lo < hi {
                &values[lo as usize..hi as usize]
            } else {
                &[]
            };
            let mut row = (*row).clone();
            row.push(agg.fold(frame));
            out.push(row);
        }
    }
    out
}

const FRAMES: [(Bound, Bound); 8] = [
    (Bound::UnboundedPreceding, Bound::CurrentRow),
    (Bound::Preceding(1), Bound::Following(1)),
    (Bound::Preceding(3), Bound::Preceding(2)),
    (Bound::Following(1), Bound::Following(3)),
    (Bound::CurrentRow, Bound::UnboundedFollowing),
    (Bound::Preceding(u64::MAX), Bound::Following(u64::MAX)),
    (Bound::Preceding(u64::MAX), Bound::Preceding(u64::MAX)),
    (Bound::Following(u64::MAX), Bound::UnboundedFollowing),
];

fn frame_plan(schema: &Schema, agg: Agg, start: Bound, end: Bound) -> LogicalPlan {
    window(
        scan("t", schema),
        schema,
        vec![window_expr(
            agg.func(),
            vec![c(schema, "x")],
            vec![c(schema, "p")],
            vec![SortExpr::new(c(schema, "o"), true, false)],
            rows_frame(start, end),
            "w",
            agg.data_type(),
        )],
    )
}

#[test]
fn rows_frames_over_special_floats_extreme_offsets_and_degenerate_partitions() {
    let (catalog, schema, rows) = float_input(90, 4, 11);
    for agg in AGGS {
        for (start, end) in FRAMES {
            let plan = frame_plan(&schema, agg, start, end);
            assert_rows(
                &plan,
                &catalog,
                &reference_rows_frame(&rows, agg, start, end),
            );
        }
    }
}

#[test]
fn window_over_empty_input_returns_no_rows() {
    let (_, schema, _) = float_input(0, 1, 1);
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &[], 0);
    for agg in AGGS {
        let plan = frame_plan(&schema, agg, Bound::Preceding(2), Bound::CurrentRow);
        assert_rows(&plan, &catalog, &[]);
    }
}

#[test]
fn range_frames_treat_signed_zeros_and_nans_as_peers() {
    let schema = Schema::new(vec![
        Field::new("o", DataType::Float64, true),
        Field::new("x", DataType::Int64, false),
    ]);
    let keys = [
        Some(-0.0),
        Some(0.0),
        Some(f64::NAN),
        Some(-f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
        None,
        Some(1.0),
    ];
    let rows: Vec<Row> = keys
        .iter()
        .enumerate()
        .map(|(n, k)| vec![k.map_or(nf(), f), i(1 << n)])
        .collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 2);
    for nulls_first in [false, true] {
        let plan = window(
            scan("t", &schema),
            &schema,
            vec![
                window_expr(
                    WindowFunc::Sum,
                    vec![c(&schema, "x")],
                    vec![],
                    vec![SortExpr::new(c(&schema, "o"), true, nulls_first)],
                    None,
                    "running",
                    DataType::Int64,
                ),
                window_expr(
                    WindowFunc::Rank,
                    vec![],
                    vec![],
                    vec![SortExpr::new(c(&schema, "o"), true, nulls_first)],
                    None,
                    "rk",
                    DataType::Int64,
                ),
            ],
        );
        // Peer groups in ascending SQL order: -Inf, {-0, +0}, 1, +Inf, {NaN, -NaN}, NULLs.
        let rank_key = |k: &Option<f64>| -> (u8, Option<f64>) {
            match k {
                None if nulls_first => (0, None),
                None => (2, None),
                Some(v) if v.is_nan() => (1, Some(f64::INFINITY)),
                Some(v) => (1, Some(*v + 0.0)),
            }
        };
        let cmp = |a: &Option<f64>, b: &Option<f64>| {
            let (ga, va) = rank_key(a);
            let (gb, vb) = rank_key(b);
            ga.cmp(&gb).then_with(|| match (va, vb, a, b) {
                (_, _, Some(x), Some(y)) if x.is_nan() || y.is_nan() => sql_cmp(*x, *y),
                (Some(x), Some(y), ..) => sql_cmp(x, y),
                _ => Ordering::Equal,
            })
        };
        let expected: Vec<Row> = keys
            .iter()
            .enumerate()
            .map(|(n, k)| {
                let running: i64 = keys
                    .iter()
                    .enumerate()
                    .filter(|(_, other)| cmp(other, k).is_le())
                    .map(|(m, _)| 1 << m)
                    .sum();
                let rank = keys.iter().filter(|other| cmp(other, k).is_lt()).count() as i64 + 1;
                vec![k.map_or(nf(), f), i(1 << n), i(running), i(rank)]
            })
            .collect();
        assert_rows(&plan, &catalog, &expected);
    }
}

#[test]
fn windowed_aggregates_honor_filter_clauses_in_every_frame_shape() {
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("o", DataType::Int64, false),
        Field::new("v", DataType::Int64, true),
        Field::new("keep", DataType::Boolean, true),
    ]);
    let mut rng = Lcg(5);
    let rows: Vec<Row> = (0..60)
        .map(|n| {
            let keep = match rng.below(3) {
                0 => ScalarValue::Boolean(true),
                1 => ScalarValue::Boolean(false),
                _ => null(DataType::Boolean),
            };
            let v = if rng.below(5) == 0 {
                ni()
            } else {
                i(rng.below(100) as i64 - 50)
            };
            vec![i(n % 3), i(n), v, keep]
        })
        .collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 4);
    let keep = c(&schema, "keep");
    for (func, arg, dt) in [
        (WindowFunc::Sum, Some(c(&schema, "v")), DataType::Int64),
        (WindowFunc::Count, Some(c(&schema, "v")), DataType::Int64),
        (WindowFunc::Count, None, DataType::Int64),
        (WindowFunc::Min, Some(c(&schema, "v")), DataType::Int64),
        (WindowFunc::Max, Some(c(&schema, "v")), DataType::Int64),
    ] {
        for (start, end) in [
            (Bound::UnboundedPreceding, Bound::CurrentRow),
            (Bound::Preceding(2), Bound::Following(1)),
            (Bound::Preceding(u64::MAX), Bound::Following(u64::MAX)),
        ] {
            let mut expr = window_expr(
                func,
                arg.clone().into_iter().collect(),
                vec![c(&schema, "p")],
                vec![SortExpr::new(c(&schema, "o"), true, false)],
                rows_frame(start, end),
                "w",
                dt.clone(),
            );
            expr.1.filter = Some(Box::new(keep.clone()));
            let plan = window(scan("t", &schema), &schema, vec![expr]);
            let expected: Vec<Row> = rows
                .iter()
                .map(|row| {
                    let part: Vec<&Row> = rows.iter().filter(|r| r[0] == row[0]).collect();
                    let at = part.iter().position(|r| r[1] == row[1]).unwrap() as i128;
                    let (lo, hi) = match (start, end) {
                        (Bound::Preceding(a), Bound::Following(b)) => {
                            (at - i128::from(a), at + i128::from(b))
                        }
                        _ => (i128::MIN, at),
                    };
                    let frame: Vec<&Row> = part
                        .iter()
                        .enumerate()
                        .filter(|(n, r)| {
                            (lo..=hi).contains(&(*n as i128)) && r[3] == ScalarValue::Boolean(true)
                        })
                        .map(|(_, r)| *r)
                        .collect();
                    let values: Vec<i64> = frame
                        .iter()
                        .filter_map(|r| match r[2] {
                            ScalarValue::Int64(v) => Some(v),
                            _ => None,
                        })
                        .collect();
                    let value = match (func, &arg) {
                        (WindowFunc::Count, None) => i(frame.len() as i64),
                        (WindowFunc::Count, Some(_)) => i(values.len() as i64),
                        (WindowFunc::Sum, _) if values.is_empty() => ni(),
                        (WindowFunc::Sum, _) => i(values.iter().sum()),
                        (WindowFunc::Min, _) => values.iter().min().map_or(ni(), |v| i(*v)),
                        (WindowFunc::Max, _) => values.iter().max().map_or(ni(), |v| i(*v)),
                        _ => unreachable!(),
                    };
                    let mut row = row.clone();
                    row.push(value);
                    row
                })
                .collect();
            assert_rows(&plan, &catalog, &expected);
        }
    }
}

/// QUALIFY lowers to a filter over a window. Combine it with GROUP BY, HAVING,
/// two window specifications with different partitions and orders, ORDER BY and LIMIT.
#[test]
fn qualify_combines_with_grouping_having_and_multiple_window_specs() {
    let schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let rows: Vec<Row> = (0..80)
        .map(|n| vec![if n % 13 == 0 { ni() } else { i(n % 9) }, i((n * 37) % 23)])
        .collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 6);
    let agg_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("total", DataType::Int64, true),
    ]);
    let grouped = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: vec![],
            input: scan("t", &schema),
            group_exprs: vec![c(&schema, "g")],
            aggr_exprs: vec![goose_ir::sum(c(&schema, "v"))],
            schema: agg_schema.clone(),
        }),
        // HAVING total > 40
        predicate: binary(c(&agg_schema, "total"), BinaryOp::Gt, lit(40i64)),
    };
    let total = c(&agg_schema, "total");
    let g = c(&agg_schema, "g");
    let parity = binary(g.clone(), BinaryOp::Mod, lit(2i64));
    // Each window node evaluates one partition and order; a second specification stacks.
    let numbered = window(
        Box::new(grouped),
        &agg_schema,
        vec![window_expr(
            WindowFunc::RowNumber,
            vec![],
            vec![],
            vec![
                SortExpr::new(total.clone(), false, false),
                SortExpr::new(g.clone(), true, true),
            ],
            None,
            "rn",
            DataType::Int64,
        )],
    );
    let numbered_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("total", DataType::Int64, true),
        Field::new("rn", DataType::Int64, true),
    ]);
    let windowed = window(
        Box::new(numbered),
        &numbered_schema,
        vec![window_expr(
            WindowFunc::Rank,
            vec![],
            vec![parity],
            vec![SortExpr::new(g.clone(), true, true)],
            None,
            "rk",
            DataType::Int64,
        )],
    );
    let out_schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("total", DataType::Int64, true),
        Field::new("rn", DataType::Int64, true),
        Field::new("rk", DataType::Int64, true),
    ]);
    let plan = LogicalPlan::Limit {
        input: Box::new(LogicalPlan::Sort {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(windowed),
                // QUALIFY rn <= 4 AND rk >= 1
                predicate: binary(
                    binary(c(&out_schema, "rn"), BinaryOp::LtEq, lit(4i64)),
                    BinaryOp::And,
                    binary(c(&out_schema, "rk"), BinaryOp::GtEq, lit(1i64)),
                ),
            }),
            exprs: vec![SortExpr::new(c(&out_schema, "rn"), true, false)],
        }),
        skip: 1,
        fetch: Some(2),
    };

    // Reference: group, filter, rank, qualify, order, limit.
    let mut totals: BTreeMap<Option<i64>, i64> = BTreeMap::new();
    for row in &rows {
        let g = match row[0] {
            ScalarValue::Int64(g) => Some(g),
            _ => None,
        };
        let ScalarValue::Int64(v) = row[1] else {
            unreachable!()
        };
        *totals.entry(g).or_default() += v;
    }
    let mut groups: Vec<(Option<i64>, i64)> = totals.into_iter().filter(|(_, t)| *t > 40).collect();
    groups.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    let expected: Vec<Row> = groups
        .iter()
        .enumerate()
        .take(4)
        .skip(1)
        .take(2)
        .map(|(n, (g, total))| {
            let parity = g.map(|g| g % 2);
            let rk = groups
                .iter()
                .filter(|(o, _)| o.map(|o| o % 2) == parity && o < g)
                .count() as i64
                + 1;
            vec![g.map_or(ni(), i), i(*total), i(n as i64 + 1), i(rk)]
        })
        .collect();
    assert_eq!(expected.len(), 2, "fixture must keep two qualified rows");
    assert_rows(&plan, &catalog, &expected);
}

/// Whole-partition decimal aggregates group rows by integer keys without sorting.
/// A NULL key is its own partition and an all-NULL partition yields NULL.
#[test]
fn unordered_decimal_window_aggregates_group_null_keys_and_all_null_partitions() {
    let schema = Schema::new(vec![
        Field::new("p", DataType::Int32, true),
        Field::new("q", DataType::Int64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ]);
    let dec = |v: Option<i128>| {
        v.map_or(null(DataType::Decimal(10, 2)), |v| {
            ScalarValue::Decimal128(v, 10, 2)
        })
    };
    let key32 = |v: Option<i32>| v.map_or(null(DataType::Int32), ScalarValue::Int32);
    let rows: Vec<Row> = vec![
        vec![key32(Some(1)), i(1), dec(Some(150))],
        vec![key32(Some(1)), i(1), dec(Some(-250))],
        vec![key32(Some(1)), i(2), dec(None)],
        vec![key32(None), i(1), dec(Some(999_999))],
        vec![key32(None), ni(), dec(Some(1))],
        vec![key32(Some(-1)), i(1), dec(None)],
        vec![key32(Some(-1)), i(1), dec(None)],
        vec![key32(Some(i32::MIN)), i(i64::MIN), dec(Some(-99_999_999))],
    ];
    let mut catalog = Catalog::new();
    table(&mut catalog, "t", &schema, &rows, 3);
    let values = |row: &Row| match row[2] {
        ScalarValue::Decimal128(v, ..) => Some(v),
        _ => None,
    };
    for keys in [vec!["p"], vec!["p", "q"], vec![]] {
        for (func, dt) in [
            (WindowFunc::Sum, DataType::Decimal(38, 2)),
            (WindowFunc::Min, DataType::Decimal(10, 2)),
            (WindowFunc::Max, DataType::Decimal(10, 2)),
            (WindowFunc::Avg, DataType::Float64),
        ] {
            let plan = window(
                scan("t", &schema),
                &schema,
                vec![window_expr(
                    func,
                    vec![c(&schema, "d")],
                    keys.iter().map(|k| c(&schema, k)).collect(),
                    vec![],
                    None,
                    "w",
                    dt.clone(),
                )],
            );
            let expected: Vec<Row> = rows
                .iter()
                .map(|row| {
                    let part: Vec<i128> = rows
                        .iter()
                        .filter(|other| {
                            keys.iter().all(|k| {
                                let at = if *k == "p" { 0 } else { 1 };
                                render(&other[at]) == render(&row[at])
                            })
                        })
                        .filter_map(values)
                        .collect();
                    let value = if part.is_empty() {
                        null(dt.clone())
                    } else {
                        match func {
                            WindowFunc::Sum => ScalarValue::Decimal128(part.iter().sum(), 38, 2),
                            WindowFunc::Min => {
                                ScalarValue::Decimal128(*part.iter().min().unwrap(), 10, 2)
                            }
                            WindowFunc::Max => {
                                ScalarValue::Decimal128(*part.iter().max().unwrap(), 10, 2)
                            }
                            _ => f(part.iter().sum::<i128>() as f64 / (part.len() as f64 * 100.0)),
                        }
                    };
                    let mut row = row.clone();
                    row.push(value);
                    row
                })
                .collect();
            assert_rows(&plan, &catalog, &expected);
        }
    }
}

/// Checks one aggregate over growing, sliding, trailing and whole-partition frames, serially
/// and under a pool small enough that every frame spills. A partition averages 150 rows, so
/// frames cross the 64-row batches of the bounded mode.
fn assert_spilled_frames_match(agg: Agg) {
    let (catalog, schema, rows) = float_input(3_000, 18, 99);
    for (start, end) in [FRAMES[0], FRAMES[1], FRAMES[2], FRAMES[5]] {
        let plan = frame_plan(&schema, agg, start, end);
        let expected = multiset(&reference_rows_frame(&rows, agg, start, end));
        for mode in [Mode::Serial, Mode::Tight(96 << 10)] {
            let outcome = execute(&plan, &catalog, mode);
            let got = outcome
                .rows
                .unwrap_or_else(|e| panic!("{mode:?} failed: {e:?}"));
            assert_eq!(multiset(&got), expected, "{mode:?} returned wrong rows");
            assert!(
                matches!(mode, Mode::Serial) || outcome.spilled > 0,
                "the bounded pool must force {start:?}..{end:?} to spill"
            );
        }
    }
}

#[test]
fn spilled_sum_windows_match_the_reference_for_every_frame() {
    assert_spilled_frames_match(Agg::Sum);
}

#[test]
fn spilled_min_windows_match_the_reference_for_every_frame() {
    assert_spilled_frames_match(Agg::Min);
}

#[test]
fn spilled_last_value_windows_match_the_reference_for_every_frame() {
    assert_spilled_frames_match(Agg::Last);
}

// ---------------------------------------------------------------------------
// Joins
// ---------------------------------------------------------------------------

/// SQL key equality: NULL never matches unless the comparison is null-safe;
/// NaN equals NaN and -0.0 equals +0.0.
fn keys_match(a: &ScalarValue, b: &ScalarValue, null_safe: bool) -> bool {
    match (a, b) {
        (ScalarValue::Null(_), ScalarValue::Null(_)) => null_safe,
        (ScalarValue::Null(_), _) | (_, ScalarValue::Null(_)) => false,
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => sql_cmp(*x, *y).is_eq(),
        (x, y) => x == y,
    }
}

fn int_of(value: &ScalarValue) -> Option<i64> {
    match value {
        ScalarValue::Int64(v) => Some(*v),
        _ => None,
    }
}

struct JoinCase<'a> {
    left: &'a [Row],
    right: &'a [Row],
    null_safe: bool,
    /// `left.v < right.w` when both are non-NULL.
    residual: bool,
}

impl JoinCase<'_> {
    fn pair_matches(&self, l: &Row, r: &Row) -> bool {
        keys_match(&l[0], &r[0], self.null_safe)
            && (!self.residual
                || matches!((int_of(&l[1]), int_of(&r[1])), (Some(v), Some(w)) if v < w))
    }

    fn expected(&self, join_type: JoinType) -> Vec<Row> {
        let pad =
            |n: usize, dt: &[DataType]| -> Row { (0..n).map(|c| null(dt[c].clone())).collect() };
        let types = [DataType::Float64, DataType::Int64];
        let mut out = Vec::new();
        let mut right_hit = vec![false; self.right.len()];
        for l in self.left {
            let hits: Vec<usize> = (0..self.right.len())
                .filter(|&r| self.pair_matches(l, &self.right[r]))
                .collect();
            for &r in &hits {
                right_hit[r] = true;
            }
            match join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => {
                    for &r in &hits {
                        out.push(l.iter().chain(&self.right[r]).cloned().collect());
                    }
                    if hits.is_empty() && matches!(join_type, JoinType::Left | JoinType::Full) {
                        out.push(l.iter().cloned().chain(pad(2, &types)).collect());
                    }
                }
                JoinType::Cross => {
                    for r in self.right {
                        out.push(l.iter().chain(r).cloned().collect());
                    }
                }
                JoinType::LeftSemi if !hits.is_empty() => out.push(l.clone()),
                JoinType::LeftAnti if hits.is_empty() => out.push(l.clone()),
                JoinType::LeftMark => {
                    let mut row = l.clone();
                    row.push(ScalarValue::Boolean(!hits.is_empty()));
                    out.push(row);
                }
                JoinType::LeftMarkIn => {
                    // Three-valued IN: a NULL on either side of an unmatched probe is unknown.
                    let unknown = !self.right.is_empty()
                        && (l[0].is_null() || self.right.iter().any(|r| r[0].is_null()));
                    let mut row = l.clone();
                    row.push(if !hits.is_empty() {
                        ScalarValue::Boolean(true)
                    } else if unknown {
                        null(DataType::Boolean)
                    } else {
                        ScalarValue::Boolean(false)
                    });
                    out.push(row);
                }
                _ => {}
            }
        }
        if matches!(join_type, JoinType::Right | JoinType::Full) {
            for (r, hit) in self.right.iter().zip(right_hit) {
                if !hit {
                    out.push(
                        pad(2, &types)
                            .into_iter()
                            .chain(r.iter().cloned())
                            .collect(),
                    );
                }
            }
        }
        out
    }
}

fn join_schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            Field::new("lk", DataType::Float64, true),
            Field::new("lv", DataType::Int64, true),
        ]),
        Schema::new(vec![
            Field::new("rk", DataType::Float64, true),
            Field::new("rw", DataType::Int64, true),
        ]),
    )
}

fn join_plan(
    left: &Schema,
    right: &Schema,
    join_type: JoinType,
    null_safe: bool,
    residual: bool,
) -> LogicalPlan {
    let (lk, rk) = (c(left, "lk"), c(right, "rk"));
    let mut filter = residual.then(|| binary(c(left, "lv"), BinaryOp::Lt, c(right, "rw")));
    let on = if null_safe {
        let key = binary(lk, BinaryOp::IsNotDistinctFrom, rk);
        filter = Some(match filter {
            Some(residual) => binary(key, BinaryOp::And, residual),
            None => key,
        });
        vec![]
    } else if join_type == JoinType::Cross {
        vec![]
    } else {
        vec![(lk, rk)]
    };
    let schema = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => left.clone(),
        JoinType::LeftMark | JoinType::LeftMarkIn => {
            let mut fields = left.fields().to_vec();
            fields.push(Field::new("mark", DataType::Boolean, true));
            Schema::new(fields)
        }
        _ => left.merge(right),
    };
    LogicalPlan::Join {
        left: scan("l", left),
        right: scan("r", right),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(on, filter),
        schema,
    }
}

fn special_key_rows(keys: &[Option<f64>], base: i64) -> Vec<Row> {
    keys.iter()
        .enumerate()
        .map(|(n, k)| {
            vec![
                k.map_or(nf(), f),
                if n % 5 == 4 { ni() } else { i(base + n as i64) },
            ]
        })
        .collect()
}

fn join_tables(left: &[Row], right: &[Row], chunk: usize) -> Catalog {
    let (ls, rs) = join_schemas();
    let mut catalog = Catalog::new();
    table(&mut catalog, "l", &ls, left, chunk);
    table(&mut catalog, "r", &rs, right, chunk);
    catalog
}

const LEFT_KEYS: [Option<f64>; 11] = [
    None,
    Some(f64::NAN),
    Some(-0.0),
    Some(0.0),
    Some(1.5),
    Some(1.5),
    Some(7.0),
    Some(-f64::NAN),
    None,
    Some(f64::INFINITY),
    Some(f64::NEG_INFINITY),
];
const RIGHT_KEYS: [Option<f64>; 9] = [
    None,
    Some(f64::NAN),
    Some(0.0),
    Some(-0.0),
    Some(1.5),
    Some(1.5),
    Some(9.0),
    Some(f64::INFINITY),
    None,
];

#[test]
fn equi_joins_match_nan_and_signed_zero_keys_but_never_null() {
    let left = special_key_rows(&LEFT_KEYS, 0);
    let right = special_key_rows(&RIGHT_KEYS, 3);
    let catalog = join_tables(&left, &right, 3);
    let (ls, rs) = join_schemas();
    for residual in [false, true] {
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
            JoinType::LeftMark,
        ] {
            let case = JoinCase {
                left: &left,
                right: &right,
                null_safe: false,
                residual,
            };
            let plan = join_plan(&ls, &rs, join_type, false, residual);
            assert_rows(&plan, &catalog, &case.expected(join_type));
        }
    }
}

#[test]
fn null_safe_join_keys_match_null_to_null() {
    let left = special_key_rows(&LEFT_KEYS, 0);
    let right = special_key_rows(&RIGHT_KEYS, 3);
    let catalog = join_tables(&left, &right, 4);
    let (ls, rs) = join_schemas();
    for residual in [false, true] {
        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let case = JoinCase {
                left: &left,
                right: &right,
                null_safe: true,
                residual,
            };
            let plan = join_plan(&ls, &rs, join_type, true, residual);
            assert_rows(&plan, &catalog, &case.expected(join_type));
        }
    }
}

#[test]
fn mark_in_join_is_three_valued_over_null_needles_and_members() {
    let (ls, rs) = join_schemas();
    let left = special_key_rows(&LEFT_KEYS, 0);
    let with_null = special_key_rows(&RIGHT_KEYS, 3);
    let without_null: Vec<Row> = with_null
        .iter()
        .filter(|r| !r[0].is_null())
        .cloned()
        .collect();
    for right in [&with_null, &without_null, &Vec::new()] {
        let catalog = join_tables(&left, right, 2);
        let case = JoinCase {
            left: &left,
            right,
            null_safe: false,
            residual: false,
        };
        let plan = join_plan(&ls, &rs, JoinType::LeftMarkIn, false, false);
        assert_rows(&plan, &catalog, &case.expected(JoinType::LeftMarkIn));
    }
}

#[test]
fn joins_with_an_empty_side_keep_or_drop_rows_per_join_type() {
    let (ls, rs) = join_schemas();
    let rows = special_key_rows(&LEFT_KEYS, 0);
    let other = special_key_rows(&RIGHT_KEYS, 3);
    let empty: Vec<Row> = Vec::new();
    for (left, right) in [(&rows, &empty), (&empty, &other), (&empty, &empty)] {
        let catalog = join_tables(left, right, 3);
        for residual in [false, true] {
            for join_type in [
                JoinType::Inner,
                JoinType::Left,
                JoinType::Right,
                JoinType::Full,
                JoinType::LeftSemi,
                JoinType::LeftAnti,
                JoinType::LeftMark,
                JoinType::Cross,
            ] {
                if join_type == JoinType::Cross && residual {
                    continue;
                }
                let case = JoinCase {
                    left,
                    right,
                    null_safe: false,
                    residual,
                };
                let plan = join_plan(&ls, &rs, join_type, false, residual);
                assert_rows(&plan, &catalog, &case.expected(join_type));
            }
        }
    }
}

#[test]
fn cross_join_pairs_every_row_including_nulls() {
    let (ls, rs) = join_schemas();
    let left = special_key_rows(&LEFT_KEYS[..5], 0);
    let right = special_key_rows(&RIGHT_KEYS[..4], 9);
    let catalog = join_tables(&left, &right, 2);
    let case = JoinCase {
        left: &left,
        right: &right,
        null_safe: false,
        residual: false,
    };
    let plan = join_plan(&ls, &rs, JoinType::Cross, false, false);
    assert_rows(&plan, &catalog, &case.expected(JoinType::Cross));
}

#[test]
fn spilled_joins_agree_with_the_reference_on_duplicate_and_special_keys() {
    // Keep both inputs large enough to spill. A small, fixed set of special keys exercises
    // NaN, signed zero and NULL without multiplying the output of every matrix entry.
    check_spilled_joins(
        |n, rng| match n % 997 {
            0 => None,
            1 => Some(f64::NAN),
            2 => Some(-0.0),
            3 => Some(0.0),
            _ => Some((rng.below(6_000) + 1) as f64 * 0.5),
        },
        &[
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ],
        &[Mode::Serial, Mode::Parallel, Mode::Tight(768 << 10)],
    );
}

#[test]
fn spilled_full_join_handles_many_to_many_hot_keys_with_and_without_a_residual() {
    // Concentrate 5% of each input on zero and 2.5% on NaN. A full join also checks
    // that both sides keep their unmatched rows after the large duplicate runs.
    check_spilled_joins(
        |_, rng| match rng.below(40) {
            0 => None,
            1 => Some(f64::NAN),
            2 => Some(-0.0),
            3 => Some(0.0),
            _ => Some(rng.below(6_000) as f64 * 0.5),
        },
        &[JoinType::Full],
        &[Mode::Tight(768 << 10)],
    );
}

fn check_spilled_joins(
    key: impl Fn(usize, &mut Lcg) -> Option<f64>,
    join_types: &[JoinType],
    modes: &[Mode],
) {
    const ROWS: usize = 60_000;
    let mut rng = Lcg(17);
    let left: Vec<Row> = (0..ROWS)
        .map(|n| vec![key(n, &mut rng).map_or(nf(), f), i(n as i64 % 1_000)])
        .collect();
    let right: Vec<Row> = (0..ROWS)
        .map(|n| vec![key(n, &mut rng).map_or(nf(), f), i((n as i64 * 7) % 1_000)])
        .collect();
    let catalog = join_tables(&left, &right, 4_096);
    let (ls, rs) = join_schemas();

    // Reference via a hash index on the canonical key.
    let mut index: HashMap<String, Vec<usize>> = HashMap::new();
    for (n, r) in right.iter().enumerate() {
        if !r[0].is_null() {
            index.entry(render(&r[0])).or_default().push(n);
        }
    }
    for residual in [false, true] {
        for &join_type in join_types {
            let left_only = matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti);
            let (mut rows, mut lv, mut rw, mut rw_rows) = (0i64, 0i64, 0i64, 0i64);
            let mut right_hit = vec![false; right.len()];
            for l in &left {
                let candidates = if l[0].is_null() {
                    &[][..]
                } else {
                    index.get(&render(&l[0])).map_or(&[][..], Vec::as_slice)
                };
                let hits: Vec<usize> = candidates
                    .iter()
                    .copied()
                    .filter(|&r| {
                        !residual || int_of(&l[1]).unwrap() < int_of(&right[r][1]).unwrap()
                    })
                    .collect();
                let lval = int_of(&l[1]).unwrap();
                match join_type {
                    JoinType::LeftSemi | JoinType::LeftAnti => {
                        if hits.is_empty() == (join_type == JoinType::LeftAnti) {
                            rows += 1;
                            lv += lval;
                        }
                    }
                    _ => {
                        for &r in &hits {
                            right_hit[r] = true;
                            rows += 1;
                            lv += lval;
                            rw += int_of(&right[r][1]).unwrap();
                            rw_rows += 1;
                        }
                        if hits.is_empty() && matches!(join_type, JoinType::Left | JoinType::Full) {
                            rows += 1;
                            lv += lval;
                        }
                    }
                }
            }
            if matches!(join_type, JoinType::Right | JoinType::Full) {
                for (r, hit) in right.iter().zip(&right_hit) {
                    if !hit {
                        rows += 1;
                        rw += int_of(&r[1]).unwrap();
                        rw_rows += 1;
                    }
                }
            }
            let join = join_plan(&ls, &rs, join_type, false, residual);
            let mut fields = vec![
                Field::new("rows", DataType::Int64, false),
                Field::new("lv", DataType::Int64, true),
            ];
            let mut aggr_exprs = vec![goose_ir::count_star(), goose_ir::sum(c(&ls, "lv"))];
            let mut expected = vec![i(rows), if rows == 0 { ni() } else { i(lv) }];
            if !left_only {
                fields.push(Field::new("rw", DataType::Int64, true));
                aggr_exprs.push(goose_ir::sum(c(&rs, "rw")));
                expected.push(if rw_rows == 0 { ni() } else { i(rw) });
            }
            let plan = LogicalPlan::Aggregate {
                grouping_sets: vec![],
                default_groups: vec![],
                input: Box::new(join),
                group_exprs: vec![],
                aggr_exprs,
                schema: Schema::new(fields),
            };
            for &mode in modes {
                let outcome = execute(&plan, &catalog, mode);
                let got = outcome.rows.unwrap_or_else(|e| {
                    panic!("{join_type:?} residual={residual} {mode:?} failed: {e:?}")
                });
                assert_eq!(
                    got,
                    std::slice::from_ref(&expected),
                    "{join_type:?} residual={residual} {mode:?}"
                );
                if matches!(mode, Mode::Tight(_)) {
                    assert!(
                        outcome.spilled > 0,
                        "{join_type:?} residual={residual} never spilled"
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Set operations
// ---------------------------------------------------------------------------

fn set_schema() -> Schema {
    Schema::new(vec![
        Field::new("x", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
    ])
}

fn set_rows(keys: &[Option<f64>], tag: Option<&str>) -> Vec<Row> {
    keys.iter()
        .map(|k| vec![k.map_or(nf(), f), tag.map_or(null(DataType::Utf8), s)])
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum SetKind {
    Union,
    Intersect,
    Except,
}

fn combine_set_plans(
    kind: SetKind,
    all: bool,
    inputs: Vec<LogicalPlan>,
    out_schema: &Schema,
) -> LogicalPlan {
    if kind == SetKind::Union {
        let union = LogicalPlan::Union {
            inputs,
            schema: out_schema.clone().with_global_ids(),
        };
        return if all {
            union
        } else {
            LogicalPlan::distinct(union)
        };
    }
    let join_type = if kind == SetKind::Intersect {
        JoinType::LeftSemi
    } else {
        JoinType::LeftAnti
    };
    let mut iter = inputs.into_iter();
    let mut acc = iter.next().expect("set op needs inputs");
    for right in iter {
        let l_schema = acc.schema();
        let r_schema = right.schema();
        let out = out_schema.clone().with_global_ids();
        let key_filter = goose_ir::combine_conjunction(
            l_schema
                .fields
                .iter()
                .zip(&r_schema.fields)
                .map(|(l, r)| {
                    goose_ir::binary(
                        goose_ir::col_ref(l),
                        goose_ir::BinaryOp::IsNotDistinctFrom,
                        goose_ir::col_ref(r),
                    )
                })
                .collect(),
        );
        if !all {
            let join = LogicalPlan::Join {
                left: Box::new(acc),
                right: Box::new(right),
                kind: join_type.into(),
                condition: key_filter,
                schema: l_schema.clone(),
            };
            acc = LogicalPlan::Aggregate {
                grouping_sets: vec![],
                default_groups: vec![],
                input: Box::new(join),
                group_exprs: l_schema.fields.iter().map(goose_ir::col_ref).collect(),
                aggr_exprs: vec![],
                schema: out,
            };
        } else {
            let wrap = |plan: LogicalPlan, s: &Schema| {
                let rn = Field::new("__setop_rn", DataType::Int64, false)
                    .with_id(goose_ir::next_column_id());
                let mut ws = s.clone();
                ws.fields.push(rn.clone());
                let win = LogicalPlan::Window {
                    input: Box::new(plan),
                    window_exprs: vec![goose_ir::WindowExpr {
                        func: goose_ir::WindowFunc::RowNumber,
                        args: vec![],
                        partition_by: s.fields.iter().map(goose_ir::col_ref).collect(),
                        order_by: vec![],
                        frame: None,
                        filter: None,
                        data_type: DataType::Int64,
                        ignore_nulls: false,
                    }],
                    partition_limit: None,
                    schema: ws.clone(),
                };
                (win, rn, ws)
            };
            let (lw, l_rn, lws) = wrap(acc, &l_schema);
            let (rw, r_rn, _) = wrap(right, &r_schema);
            let join = LogicalPlan::Join {
                left: Box::new(lw),
                right: Box::new(rw),
                kind: join_type.into(),
                condition: goose_ir::join_condition(
                    vec![(goose_ir::col_ref(&l_rn), goose_ir::col_ref(&r_rn))],
                    key_filter,
                ),
                schema: lws,
            };
            acc = LogicalPlan::Project {
                input: Box::new(join),
                exprs: l_schema.fields.iter().map(goose_ir::col_ref).collect(),
                schema: out,
            };
        }
    }
    acc
}

fn set_plan(kind: SetKind, all: bool, inputs: &[&str], schema: &Schema) -> LogicalPlan {
    let inputs = inputs
        .iter()
        .map(|t| *scan(t, &schema.clone().with_global_ids()))
        .collect();
    combine_set_plans(kind, all, inputs, schema)
}

/// Reference bag semantics over canonical row keys, folded left to right.
fn set_reference(kind: SetKind, all: bool, inputs: &[&[Row]]) -> Vec<Row> {
    let key = |row: &Row| row.iter().map(render).collect::<Vec<_>>().join(" | ");
    let counts = |rows: &[Row]| {
        let mut out: BTreeMap<String, (Row, usize)> = BTreeMap::new();
        for row in rows {
            out.entry(key(row)).or_insert_with(|| (row.clone(), 0)).1 += 1;
        }
        out
    };
    let mut acc = counts(inputs[0]);
    if !all {
        // A distinct operation first reduces its left input to a set.
        for v in acc.values_mut() {
            v.1 = 1;
        }
    }
    for next in &inputs[1..] {
        let other = counts(next);
        match kind {
            SetKind::Union => {
                for (k, (row, n)) in other {
                    acc.entry(k).or_insert_with(|| (row, 0)).1 += n;
                }
            }
            SetKind::Intersect => {
                for (k, v) in acc.iter_mut() {
                    v.1 = v.1.min(other.get(k).map_or(0, |o| o.1));
                }
            }
            SetKind::Except => {
                for (k, v) in acc.iter_mut() {
                    let o = other.get(k).map_or(0, |o| o.1);
                    v.1 = if all {
                        v.1.saturating_sub(o)
                    } else if o > 0 {
                        0
                    } else {
                        v.1
                    };
                }
            }
        }
        if !all {
            for v in acc.values_mut() {
                v.1 = v.1.min(1);
            }
        }
    }
    acc.into_values()
        .flat_map(|(row, n)| std::iter::repeat_n(row, n))
        .collect()
}

#[test]
fn set_operations_treat_nulls_nans_and_signed_zeros_as_equal_with_exact_multiplicity() {
    let schema = set_schema();
    let a = [
        set_rows(
            &[
                None,
                None,
                Some(f64::NAN),
                Some(-f64::NAN),
                Some(-0.0),
                Some(0.0),
                Some(0.0),
                Some(1.0),
                Some(1.0),
                Some(1.0),
                Some(2.0),
            ],
            None,
        ),
        set_rows(&[Some(1.0), None], Some("x")),
    ]
    .concat();
    let b = [
        set_rows(
            &[
                None,
                Some(f64::NAN),
                Some(0.0),
                Some(1.0),
                Some(1.0),
                Some(3.0),
            ],
            None,
        ),
        set_rows(&[Some(1.0), Some(1.0)], Some("x")),
    ]
    .concat();
    let c3 = set_rows(&[Some(-0.0), Some(f64::NAN), None], None);
    let empty: Vec<Row> = Vec::new();
    let mut catalog = Catalog::new();
    table(&mut catalog, "a", &schema, &a, 3);
    table(&mut catalog, "b", &schema, &b, 2);
    table(&mut catalog, "c", &schema, &c3, 1);
    table(&mut catalog, "e", &schema, &empty, 0);
    let data: HashMap<&str, &[Row]> = HashMap::from([
        ("a", &a[..]),
        ("b", &b[..]),
        ("c", &c3[..]),
        ("e", &empty[..]),
    ]);
    for kind in [SetKind::Union, SetKind::Intersect, SetKind::Except] {
        for all in [false, true] {
            for inputs in [
                &["a", "b"][..],
                &["b", "a"],
                &["a", "a"],
                &["a", "e"],
                &["e", "a"],
                &["e", "e"],
                &["a", "b", "c"],
            ] {
                let plan = set_plan(kind, all, inputs, &schema);
                let rows: Vec<&[Row]> = inputs.iter().map(|t| data[t]).collect();
                let expected = set_reference(kind, all, &rows);
                for mode in MODES {
                    let got = execute(&plan, &catalog, mode)
                        .rows
                        .unwrap_or_else(|e| panic!("{kind:?} {all} {inputs:?} {mode:?}: {e:?}"));
                    assert_eq!(
                        multiset(&got),
                        multiset(&expected),
                        "{kind:?} all={all} {inputs:?} {mode:?}"
                    );
                }
            }
        }
    }
}

/// The binder casts every branch to a common type before a set operation. Negative
/// integers and decimals of different scales must match once cast.
#[test]
fn set_operations_over_coerced_numeric_and_decimal_branches() {
    let narrow = Schema::new(vec![
        Field::new("n", DataType::Int32, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ]);
    let wide = Schema::new(vec![
        Field::new("n", DataType::Int64, true),
        Field::new("d", DataType::Decimal(12, 3), true),
    ]);
    let narrow_rows: Vec<Row> = vec![
        vec![ScalarValue::Int32(-1), ScalarValue::Decimal128(100, 10, 2)],
        vec![ScalarValue::Int32(-1), ScalarValue::Decimal128(100, 10, 2)],
        vec![
            ScalarValue::Int32(i32::MIN),
            ScalarValue::Decimal128(-250, 10, 2),
        ],
        vec![null(DataType::Int32), null(DataType::Decimal(10, 2))],
    ];
    let wide_rows: Vec<Row> = vec![
        vec![i(-1), ScalarValue::Decimal128(1_000, 12, 3)],
        vec![
            i(i64::from(i32::MIN)),
            ScalarValue::Decimal128(-2_500, 12, 3),
        ],
        vec![
            i(i64::from(i32::MIN)),
            ScalarValue::Decimal128(-2_505, 12, 3),
        ],
        vec![ni(), null(DataType::Decimal(12, 3))],
    ];
    let mut catalog = Catalog::new();
    table(&mut catalog, "narrow", &narrow, &narrow_rows, 2);
    table(&mut catalog, "wide", &wide, &wide_rows, 3);
    let cast_narrow = LogicalPlan::Project {
        input: scan("narrow", &narrow),
        exprs: vec![
            Expr::Cast {
                expr: Box::new(c(&narrow, "n")),
                data_type: DataType::Int64,
            },
            Expr::Cast {
                expr: Box::new(c(&narrow, "d")),
                data_type: DataType::Decimal(12, 3),
            },
        ],
        schema: wide.clone(),
    };
    let as_wide: Vec<Row> = vec![
        vec![i(-1), ScalarValue::Decimal128(1_000, 12, 3)],
        vec![i(-1), ScalarValue::Decimal128(1_000, 12, 3)],
        vec![
            i(i64::from(i32::MIN)),
            ScalarValue::Decimal128(-2_500, 12, 3),
        ],
        vec![ni(), null(DataType::Decimal(12, 3))],
    ];
    for (kind, all) in [
        (SetKind::Intersect, true),
        (SetKind::Intersect, false),
        (SetKind::Except, true),
        (SetKind::Except, false),
    ] {
        let plan = combine_set_plans(
            kind,
            all,
            vec![
                cast_narrow.clone(),
                *scan("wide", &wide.clone().with_global_ids()),
            ],
            &wide,
        );
        assert_rows(
            &plan,
            &catalog,
            &set_reference(kind, all, &[&as_wide, &wide_rows]),
        );
    }
}

#[test]
fn spilled_set_operations_keep_exact_multiplicities() {
    const ROWS: usize = 40_000;
    let schema = set_schema();
    let mut rng = Lcg(23);
    let mut generate = |n: usize| -> Vec<Row> {
        (0..n)
            .map(|_| {
                let x = match rng.below(50) {
                    0 => None,
                    1 => Some(f64::NAN),
                    2 => Some(-0.0),
                    3 => Some(0.0),
                    _ => Some(rng.below(9_000) as f64),
                };
                let tag = ["a", "bb", "a-much-longer-string-value"][rng.below(3) as usize];
                vec![x.map_or(nf(), f), s(tag)]
            })
            .collect()
    };
    let a = generate(ROWS);
    let b = generate(ROWS / 2);
    let mut catalog = Catalog::new();
    table(&mut catalog, "a", &schema, &a, 2_048);
    table(&mut catalog, "b", &schema, &b, 2_048);
    let mut spilled = 0;
    for kind in [SetKind::Intersect, SetKind::Except] {
        for all in [false, true] {
            let plan = set_plan(kind, all, &["a", "b"], &schema);
            let expected = multiset(&set_reference(kind, all, &[&a, &b]));
            for mode in [Mode::Serial, Mode::Tight(1 << 20)] {
                let outcome = execute(&plan, &catalog, mode);
                let got = outcome
                    .rows
                    .unwrap_or_else(|e| panic!("{kind:?} {all} {mode:?}: {e:?}"));
                assert_eq!(multiset(&got), expected, "{kind:?} all={all} {mode:?}");
                spilled += outcome.spilled;
            }
        }
    }
    assert!(
        spilled > 0,
        "the bounded pool must force a set operation to spill"
    );
}

// ---------------------------------------------------------------------------
// ASOF joins
// ---------------------------------------------------------------------------

fn asof_schemas() -> (Schema, Schema) {
    (
        Schema::new(vec![
            Field::new("lk", DataType::Int64, true),
            Field::new("lt", DataType::Float64, true),
            Field::new("lid", DataType::Int64, false),
        ]),
        Schema::new(vec![
            Field::new("rk", DataType::Int64, true),
            Field::new("rt", DataType::Float64, true),
            Field::new("rid", DataType::Int64, false),
        ]),
    )
}

fn as_float(value: &ScalarValue) -> Option<f64> {
    match value {
        ScalarValue::Float64(v) => Some(*v),
        _ => None,
    }
}

/// The best right row per left row: the greatest qualifying time for `>=`/`>`
/// and the least for `<=`/`<`. Right times are unique per key in the fixtures.
fn asof_reference(left: &[Row], right: &[Row], op: AsofMatchOp, kind: AsofJoinType) -> Vec<Row> {
    let qualifies = |l: f64, r: f64| {
        let ord = sql_cmp(l, r);
        match op {
            AsofMatchOp::GtEq => ord.is_ge(),
            AsofMatchOp::Gt => ord.is_gt(),
            AsofMatchOp::LtEq => ord.is_le(),
            AsofMatchOp::Lt => ord.is_lt(),
        }
    };
    let backward = matches!(op, AsofMatchOp::GtEq | AsofMatchOp::Gt);
    let mut by_key: HashMap<String, Vec<&Row>> = HashMap::new();
    for r in right.iter().filter(|r| !r[0].is_null()) {
        by_key.entry(render(&r[0])).or_default().push(r);
    }
    let mut out = Vec::new();
    for l in left {
        let candidates = by_key.get(&render(&l[0])).map_or(&[][..], Vec::as_slice);
        let best = candidates
            .iter()
            .copied()
            .filter(|r| {
                keys_match(&l[0], &r[0], false)
                    && match (as_float(&l[1]), as_float(&r[1])) {
                        (Some(lt), Some(rt)) => qualifies(lt, rt),
                        _ => false,
                    }
            })
            .max_by(|a, b| {
                let ord = sql_cmp(as_float(&a[1]).unwrap(), as_float(&b[1]).unwrap());
                if backward { ord } else { ord.reverse() }
            });
        match (best, kind) {
            (Some(r), _) => out.push(l.iter().chain(r).cloned().collect()),
            (None, AsofJoinType::Left) => {
                out.push(l.iter().cloned().chain([ni(), nf(), ni()]).collect())
            }
            (None, AsofJoinType::Inner) => {}
        }
    }
    out
}

fn asof_plan(op: AsofMatchOp, kind: AsofJoinType, keyed: bool) -> LogicalPlan {
    let (ls, rs) = asof_schemas();
    let mut fields = ls.fields().to_vec();
    fields.extend(
        rs.fields()
            .iter()
            .map(|f| Field::new(f.name.clone(), f.data_type.clone(), true)),
    );
    LogicalPlan::Join {
        left: scan("l", &ls),
        right: scan("r", &rs),
        kind: goose_ir::JoinKind::asof(kind, c(&ls, "lt"), c(&rs, "rt"), op),
        condition: keyed.then(|| c(&ls, "lk").eq(c(&rs, "rk"))),
        schema: Schema::new(fields),
    }
}

const ASOF_OPS: [AsofMatchOp; 4] = [
    AsofMatchOp::GtEq,
    AsofMatchOp::Gt,
    AsofMatchOp::LtEq,
    AsofMatchOp::Lt,
];

#[test]
fn asof_joins_handle_ties_nulls_nans_signed_zeros_and_empty_sides() {
    let (ls, rs) = asof_schemas();
    let row =
        |k: Option<i64>, t: Option<f64>, id: i64| vec![k.map_or(ni(), i), t.map_or(nf(), f), i(id)];
    let left = vec![
        row(Some(1), Some(5.0), 1),
        row(Some(1), Some(-0.0), 2),
        row(Some(1), Some(0.0), 3),
        row(Some(1), Some(f64::NAN), 4),
        row(Some(1), Some(f64::INFINITY), 5),
        row(Some(1), Some(f64::NEG_INFINITY), 6),
        row(Some(1), None, 7),
        row(None, Some(5.0), 8),
        row(Some(2), Some(3.0), 9),
        row(Some(3), Some(1.0), 10),
        row(Some(1), Some(2.5), 11),
    ];
    let right = vec![
        row(Some(1), Some(0.0), 101),
        row(Some(1), Some(5.0), 102),
        row(Some(1), Some(f64::NAN), 103),
        row(Some(1), Some(f64::NEG_INFINITY), 104),
        row(Some(1), None, 105),
        row(None, Some(5.0), 106),
        row(Some(2), Some(3.0), 107),
        row(Some(2), Some(-2.0), 108),
        row(Some(1), Some(2.5), 109),
    ];
    let empty: Vec<Row> = Vec::new();
    for (l, r) in [(&left, &right), (&left, &empty), (&empty, &right)] {
        let mut catalog = Catalog::new();
        table(&mut catalog, "l", &ls, l, 2);
        table(&mut catalog, "r", &rs, r, 3);
        for op in ASOF_OPS {
            for kind in [AsofJoinType::Inner, AsofJoinType::Left] {
                let plan = asof_plan(op, kind, true);
                assert_rows(&plan, &catalog, &asof_reference(l, r, op, kind));
            }
        }
    }
    // Without equality keys every right row is a candidate, but a NULL time never matches.
    let unkeyed_right: Vec<Row> = right.iter().filter(|r| r[0] == i(1)).cloned().collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "l", &ls, &left, 4);
    table(&mut catalog, "r", &rs, &unkeyed_right, 1);
    let left_any_key: Vec<Row> = left
        .iter()
        .map(|l| {
            let mut l = l.clone();
            l[0] = i(1);
            l
        })
        .collect();
    for op in ASOF_OPS {
        for kind in [AsofJoinType::Inner, AsofJoinType::Left] {
            let plan = asof_plan(op, kind, false);
            let expected: Vec<Row> = asof_reference(&left_any_key, &unkeyed_right, op, kind)
                .into_iter()
                .map(|mut row| {
                    let original = left.iter().find(|l| l[2] == row[2]).unwrap();
                    row[0] = original[0].clone();
                    row
                })
                .collect();
            assert_rows(&plan, &catalog, &expected);
        }
    }
}

#[test]
fn asof_join_streams_many_batches_under_a_bounded_pool() {
    let (ls, rs) = asof_schemas();
    let mut rng = Lcg(31);
    let time = |rng: &mut Lcg| match rng.below(60) {
        0 => None,
        1 => Some(f64::NAN),
        2 => Some(-0.0),
        _ => Some(rng.below(1_000_000) as f64 * 0.25),
    };
    let left: Vec<Row> = (0..20_000)
        .map(|n| {
            let k = rng.below(301);
            vec![
                if k == 300 { ni() } else { i(k as i64) },
                time(&mut rng).map_or(nf(), f),
                i(n),
            ]
        })
        .collect();
    // Right times are unique per key so the best match is unambiguous.
    let mut seen = std::collections::HashSet::new();
    let right: Vec<Row> = (0..20_000)
        .filter_map(|n| {
            let k = rng.below(301);
            let t = time(&mut rng);
            let key = (k, t.map(|t| render(&f(t))));
            (seen.insert(key) || t.is_none()).then(|| {
                vec![
                    if k == 300 { ni() } else { i(k as i64) },
                    t.map_or(nf(), f),
                    i(100_000 + n),
                ]
            })
        })
        .collect();
    let mut catalog = Catalog::new();
    table(&mut catalog, "l", &ls, &left, 1_000);
    table(&mut catalog, "r", &rs, &right, 1_000);
    for op in [AsofMatchOp::GtEq, AsofMatchOp::Lt] {
        for kind in [AsofJoinType::Inner, AsofJoinType::Left] {
            let plan = asof_plan(op, kind, true);
            let expected = multiset(&asof_reference(&left, &right, op, kind));
            for mode in [Mode::Serial, Mode::Parallel, Mode::Tight(16 << 20)] {
                let got = execute(&plan, &catalog, mode)
                    .rows
                    .unwrap_or_else(|e| panic!("{op:?} {kind:?} {mode:?}: {e:?}"));
                assert_eq!(multiset(&got), expected, "{op:?} {kind:?} {mode:?}");
            }
        }
    }
}
