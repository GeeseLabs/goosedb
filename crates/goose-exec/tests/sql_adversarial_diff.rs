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

//! Adversarial SQL differential tests against a hand-written reference evaluator.
//!
//! The reference evaluator below computes every expected result directly from Rust structs.
//! It shares no code with the binder, optimizer or executor, so a shared planning mistake
//! cannot hide a wrong answer. The tables mix deterministic edge rows (NULLs, empty strings,
//! `i64::MAX`, NaN, signed zeros, infinities, decimal boundaries, duplicate keys, skew) with
//! seeded random rows. Each query runs on one driver and on four drivers with tiny batches.
//! Results compare exactly: column types first, then every value by type, with no numerical
//! tolerance. Every float result is a scalar expression, a stored value or an average of
//! integers whose sum is exact, so both driver configurations must reproduce the reference bit
//! for bit.
//!
//! The expected semantics follow `docs/reference/sql/type-rules.md`: NaN equals NaN and sorts
//! above positive infinity, negative zero equals zero, integer `/` returns DOUBLE, `DIV`
//! truncates toward zero, and integer division by zero raises an error.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

// ---------------------------------------------------------------------------------------------
// Values and comparison
// ---------------------------------------------------------------------------------------------

/// A typed result value. Each variant matches exactly one engine type: integers are BIGINT,
/// floats are DOUBLE and decimals carry their precision and scale. Values of different types
/// never compare equal, and no integer or decimal passes through a float to be compared.
#[derive(Clone)]
enum V {
    N,
    /// A NULL of a known type, for columns whose expected values are all NULL.
    Z(DataType),
    B(bool),
    I(i64),
    F(f64),
    S(String),
    /// Unscaled coefficient, precision and scale.
    D(i128, u8, i8),
    /// An engine value of a type the reference evaluator never produces.
    Other(String),
}

impl fmt::Debug for V {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            V::N => write!(f, "NULL"),
            V::Z(t) => write!(f, "NULL::{t}"),
            V::B(b) => write!(f, "{b}"),
            V::I(i) => write!(f, "{i}"),
            V::F(x) => write!(f, "{x:?}f[{:#018x}]", x.to_bits()),
            V::S(s) => write!(f, "{s:?}"),
            V::D(v, p, s) => write!(f, "{v}e-{s}::DECIMAL({p},{s})"),
            V::Other(s) => write!(f, "{s}"),
        }
    }
}

impl V {
    /// The engine type a value must have, when the value determines it.
    fn data_type(&self) -> Option<DataType> {
        match self {
            V::N | V::Other(_) => None,
            V::Z(t) => Some(t.clone()),
            V::B(_) => Some(DataType::Boolean),
            V::I(_) => Some(DataType::Int64),
            V::F(_) => Some(DataType::Float64),
            V::S(_) => Some(DataType::Utf8),
            V::D(_, p, s) => Some(DataType::Decimal(*p, *s)),
        }
    }
}

/// NaN equals NaN and sorts above +inf; -0.0 equals 0.0.
fn fcmp(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => a.partial_cmp(&b).unwrap(),
    }
}

fn rank(v: &V) -> u8 {
    match v {
        V::N | V::Z(_) => 0,
        V::B(_) => 1,
        V::I(_) => 2,
        V::D(..) => 3,
        V::F(_) => 4,
        V::S(_) => 5,
        V::Other(_) => 6,
    }
}

/// Total order over typed values that agrees with [`value_eq`]. It sorts unordered result
/// multisets by type first, so values of different types are never related.
fn total_cmp(a: &V, b: &V) -> Ordering {
    rank(a).cmp(&rank(b)).then_with(|| match (a, b) {
        (V::B(x), V::B(y)) => x.cmp(y),
        (V::I(x), V::I(y)) => x.cmp(y),
        (V::D(x, px, sx), V::D(y, py, sy)) => (px, sx, x).cmp(&(py, sy, y)),
        (V::F(x), V::F(y)) => fcmp(*x, *y),
        (V::S(x), V::S(y)) | (V::Other(x), V::Other(y)) => x.cmp(y),
        _ => Ordering::Equal,
    })
}

/// Exact typed equality with SQL float semantics: NaN equals NaN and -0.0 equals 0.0, and
/// every other float must match bit for bit.
fn value_eq(a: &V, b: &V) -> bool {
    !matches!(a, V::Other(_)) && total_cmp(a, b).is_eq()
}

fn row_cmp(a: &[V], b: &[V]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(x, y)| total_cmp(x, y))
        .find(|o| o.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

fn rows_eq(a: &[Vec<V>], b: &[Vec<V>]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| x.len() == y.len() && x.iter().zip(y).all(|(p, q)| value_eq(p, q)))
}

fn from_scalar(value: &ScalarValue) -> V {
    match value {
        ScalarValue::Null(_) => V::N,
        ScalarValue::Boolean(b) => V::B(*b),
        ScalarValue::Int64(i) => V::I(*i),
        ScalarValue::Float64(x) => V::F(*x),
        ScalarValue::Utf8(s) => V::S(s.clone()),
        ScalarValue::Decimal128(v, p, s) => V::D(*v, *p, *s),
        other => V::Other(format!("{other:?}::{}", other.data_type())),
    }
}

/// Describes every result column whose type differs from the type of its expected values.
fn column_type_mismatches(types: &[DataType], expected: &[Vec<V>]) -> Option<String> {
    let width = expected.first()?.len();
    if types.len() != width {
        return Some(format!(
            "column count: actual {}, expected {width}",
            types.len()
        ));
    }
    let problems: Vec<String> = types
        .iter()
        .enumerate()
        .filter_map(|(c, actual)| {
            let want = expected.iter().find_map(|row| row.get(c)?.data_type())?;
            (want != *actual).then(|| format!("column {c} type: actual {actual}, expected {want}"))
        })
        .collect();
    (!problems.is_empty()).then(|| problems.join("; "))
}

// ---------------------------------------------------------------------------------------------
// Tables
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct TRow {
    id: i64,
    k: Option<i64>,
    v: Option<i64>,
    s: Option<String>,
    f: Option<f64>,
    /// DECIMAL(10,2) as cents.
    d: Option<i128>,
}

#[derive(Clone, Debug)]
struct URow {
    uid: i64,
    k: Option<i64>,
    w: Option<i64>,
    s: Option<String>,
}

struct Db {
    t: Vec<TRow>,
    u: Vec<URow>,
    e: Vec<URow>,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + self.below((hi - lo + 1) as u64) as i64
    }

    fn pct(&mut self, p: u64) -> bool {
        self.below(100) < p
    }

    fn pick<T: Clone>(&mut self, items: &[T]) -> T {
        items[self.below(items.len() as u64) as usize].clone()
    }
}

fn st(s: &str) -> Option<String> {
    Some(s.to_owned())
}

const STRINGS: [Option<&str>; 7] = [
    None,
    Some(""),
    Some("a"),
    Some("b"),
    Some("A"),
    Some("zz"),
    Some("ü"),
];

fn build_db(seed: u64) -> Db {
    let nan = f64::NAN;
    let inf = f64::INFINITY;
    let max = i64::MAX;
    let mut t = vec![
        TRow {
            id: 1,
            k: Some(1),
            v: Some(10),
            s: st("a"),
            f: Some(1.5),
            d: Some(150),
        },
        TRow {
            id: 2,
            k: Some(1),
            v: None,
            s: st(""),
            f: Some(nan),
            d: Some(0),
        },
        TRow {
            id: 3,
            k: None,
            v: Some(0),
            s: None,
            f: Some(-0.0),
            d: None,
        },
        TRow {
            id: 4,
            k: Some(0),
            v: Some(-5),
            s: st("b"),
            f: Some(0.0),
            d: Some(-1),
        },
        TRow {
            id: 5,
            k: Some(max),
            v: Some(1),
            s: st("A"),
            f: Some(inf),
            d: Some(9_999_999_999),
        },
        TRow {
            id: 6,
            k: Some(-3),
            v: Some(-50),
            s: st("ü"),
            f: Some(-inf),
            d: Some(-9_999_999_999),
        },
        TRow {
            id: 7,
            k: Some(2),
            v: Some(0),
            s: st("a"),
            f: None,
            d: Some(1),
        },
        TRow {
            id: 8,
            k: None,
            v: None,
            s: st(""),
            f: Some(nan),
            d: Some(1),
        },
        TRow {
            id: 9,
            k: Some(1),
            v: Some(10),
            s: st("a"),
            f: Some(1.5),
            d: Some(150),
        },
        TRow {
            id: 10,
            k: Some(2),
            v: Some(7),
            s: None,
            f: Some(-1e300),
            d: Some(-250),
        },
        // The only row of its group, and its aggregated value is NULL.
        TRow {
            id: 11,
            k: Some(42),
            v: None,
            s: st("zz"),
            f: Some(2.5),
            d: None,
        },
        TRow {
            id: 12,
            k: Some(-3),
            v: Some(-50),
            s: st("ü"),
            f: Some(-inf),
            d: Some(-9_999_999_999),
        },
    ];
    let mut rng = Rng(seed);
    for id in 13..=64 {
        let quarter = rng.range(-40, 40) as f64 / 4.0;
        t.push(TRow {
            id,
            k: if rng.pct(40) {
                Some(1)
            } else if rng.pct(15) {
                None
            } else {
                Some(rng.range(-3, 5))
            },
            v: if rng.pct(15) {
                None
            } else {
                Some(rng.range(-20, 20))
            },
            s: rng.pick(&STRINGS).map(str::to_owned),
            f: rng.pick(&[
                None,
                Some(nan),
                Some(-0.0),
                Some(0.0),
                Some(1.5),
                Some(-2.25),
                Some(quarter),
            ]),
            d: if rng.pct(15) {
                None
            } else {
                Some(rng.range(-100_000, 100_000).into())
            },
        });
    }
    let mut u = vec![
        URow {
            uid: 100,
            k: Some(1),
            w: Some(5),
            s: st("a"),
        },
        URow {
            uid: 101,
            k: Some(1),
            w: None,
            s: st(""),
        },
        URow {
            uid: 102,
            k: None,
            w: Some(3),
            s: None,
        },
        URow {
            uid: 103,
            k: Some(2),
            w: Some(0),
            s: st("b"),
        },
        URow {
            uid: 104,
            k: Some(max),
            w: Some(-1),
            s: st("A"),
        },
        URow {
            uid: 105,
            k: Some(9),
            w: Some(10),
            s: st("q"),
        },
        URow {
            uid: 106,
            k: None,
            w: None,
            s: st("a"),
        },
        URow {
            uid: 107,
            k: Some(0),
            w: Some(-5),
            s: st("b"),
        },
    ];
    for uid in 108..=139 {
        u.push(URow {
            uid,
            k: if rng.pct(30) {
                Some(1)
            } else if rng.pct(10) {
                None
            } else {
                Some(rng.range(-3, 6))
            },
            w: if rng.pct(15) {
                None
            } else {
                Some(rng.range(-10, 10))
            },
            s: rng.pick(&STRINGS).map(str::to_owned),
        });
    }
    Db {
        t,
        u,
        e: Vec::new(),
    }
}

fn t_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("f", DataType::Float64, true),
        Field::new("d", DataType::Decimal(10, 2), true),
    ])
}

fn u_schema() -> Schema {
    Schema::new(vec![
        Field::new("uid", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("w", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
    ])
}

fn int(v: Option<i64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
}

fn text(v: &Option<String>) -> ScalarValue {
    v.clone()
        .map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8)
}

fn batches(schema: &Schema, rows: Vec<Vec<ScalarValue>>, chunk: usize) -> Vec<RowVector> {
    rows.chunks(chunk)
        .map(|chunk| {
            let columns = schema
                .fields
                .iter()
                .enumerate()
                .map(|(c, field)| {
                    let values: Vec<_> = chunk.iter().map(|row| row[c].clone()).collect();
                    Vector::from_scalars(&field.data_type, &values).unwrap()
                })
                .collect();
            RowVector::new(Arc::new(schema.clone()), columns).unwrap()
        })
        .collect()
}

fn register(ctx: &mut SessionContext, db: &Db, chunk: usize) {
    let t_rows =
        db.t.iter()
            .map(|r| {
                vec![
                    ScalarValue::Int64(r.id),
                    int(r.k),
                    int(r.v),
                    text(&r.s),
                    r.f.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64),
                    r.d.map_or(ScalarValue::Null(DataType::Decimal(10, 2)), |d| {
                        ScalarValue::Decimal128(d, 10, 2)
                    }),
                ]
            })
            .collect();
    let u_rows = |rows: &[URow]| {
        rows.iter()
            .map(|r| vec![ScalarValue::Int64(r.uid), int(r.k), int(r.w), text(&r.s)])
            .collect::<Vec<_>>()
    };
    ctx.register_memory("t", t_schema(), batches(&t_schema(), t_rows, chunk));
    ctx.register_memory("u", u_schema(), batches(&u_schema(), u_rows(&db.u), chunk));
    ctx.register_memory("e", u_schema(), batches(&u_schema(), u_rows(&db.e), chunk));
}

// ---------------------------------------------------------------------------------------------
// Reference evaluator helpers
// ---------------------------------------------------------------------------------------------

fn i(x: i64) -> V {
    V::I(x)
}

fn oi(x: Option<i64>) -> V {
    x.map_or(V::N, i)
}

fn os(x: &Option<String>) -> V {
    x.clone().map_or(V::N, V::S)
}

fn of(x: Option<f64>) -> V {
    x.map_or(V::N, V::F)
}

fn ob(x: Option<bool>) -> V {
    x.map_or(V::N, V::B)
}

/// A value of column `d`, DECIMAL(10,2).
fn od(x: Option<i128>) -> V {
    odp(x, 10)
}

/// A scale-2 decimal of the given precision.
fn odp(x: Option<i128>, precision: u8) -> V {
    x.map_or(V::N, |d| V::D(d, precision, 2))
}

fn cmp3<T: PartialOrd>(a: Option<T>, b: Option<T>, test: fn(Ordering) -> bool) -> Option<bool> {
    let (a, b) = (a?, b?);
    Some(test(a.partial_cmp(&b)?))
}

fn eq3<T: PartialEq>(a: Option<T>, b: Option<T>) -> Option<bool> {
    Some(a? == b?)
}

fn and3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}

fn or3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

fn not3(a: Option<bool>) -> Option<bool> {
    a.map(|b| !b)
}

/// `x IN (set)` with SQL three-valued semantics.
fn in3(x: Option<i64>, set: &[Option<i64>]) -> Option<bool> {
    if set.is_empty() {
        return Some(false);
    }
    let x = x?;
    if set.contains(&Some(x)) {
        Some(true)
    } else if set.contains(&None) {
        None
    } else {
        Some(false)
    }
}

/// `x NOT IN (subquery)`: an empty subquery is TRUE even for a NULL probe.
fn not_in3(x: Option<i64>, set: &[Option<i64>]) -> Option<bool> {
    if set.is_empty() {
        Some(true)
    } else {
        not3(in3(x, set))
    }
}

/// `x <op> ANY|ALL (set)`.
fn quantified(
    x: Option<i64>,
    set: &[Option<i64>],
    test: fn(Ordering) -> bool,
    all: bool,
) -> Option<bool> {
    let mut acc = Some(all);
    for &y in set {
        let r = cmp3(x, y, test);
        acc = if all { and3(acc, r) } else { or3(acc, r) };
    }
    acc
}

fn gt(o: Ordering) -> bool {
    o.is_gt()
}

fn lt(o: Ordering) -> bool {
    o.is_lt()
}

fn eq(o: Ordering) -> bool {
    o.is_eq()
}

/// Orders optional values with explicit direction and NULL placement.
fn order<T>(
    a: &Option<T>,
    b: &Option<T>,
    cmp: impl Fn(&T, &T) -> Ordering,
    desc: bool,
    nulls_first: bool,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(x), Some(y)) => {
            let o = cmp(x, y);
            if desc { o.reverse() } else { o }
        }
    }
}

/// Grouping key for DOUBLE values: NaNs group together and -0.0 groups with 0.0.
fn fkey(f: f64) -> u64 {
    if f.is_nan() {
        u64::MAX
    } else if f == 0.0 {
        0
    } else {
        f.to_bits()
    }
}

fn partition<K: Ord>(rows: &[TRow], key: impl Fn(&TRow) -> K) -> BTreeMap<K, Vec<&TRow>> {
    let mut map: BTreeMap<K, Vec<&TRow>> = BTreeMap::new();
    for row in rows {
        map.entry(key(row)).or_default().push(row);
    }
    map
}

fn sum(values: impl IntoIterator<Item = Option<i64>>) -> Option<i64> {
    values.into_iter().flatten().reduce(|a, b| a + b)
}

fn sum_dec(values: impl IntoIterator<Item = Option<i128>>) -> Option<i128> {
    values.into_iter().flatten().reduce(|a, b| a + b)
}

fn avg(values: impl IntoIterator<Item = Option<i64>>) -> Option<f64> {
    let present: Vec<i64> = values.into_iter().flatten().collect();
    (!present.is_empty()).then(|| present.iter().sum::<i64>() as f64 / present.len() as f64)
}

fn count(values: impl IntoIterator<Item = Option<i64>>) -> i64 {
    values.into_iter().flatten().count() as i64
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

/// Nested-loop reference join with a three-valued ON predicate.
fn join<'a, L, R>(
    left: &'a [L],
    right: &'a [R],
    kind: JoinKind,
    on: impl Fn(&L, &R) -> Option<bool>,
) -> Vec<(Option<&'a L>, Option<&'a R>)> {
    let mut out = Vec::new();
    let mut right_matched = vec![false; right.len()];
    for l in left {
        let mut matched = false;
        for (j, r) in right.iter().enumerate() {
            if on(l, r) == Some(true) {
                matched = true;
                right_matched[j] = true;
                out.push((Some(l), Some(r)));
            }
        }
        if !matched && matches!(kind, JoinKind::Left | JoinKind::Full) {
            out.push((Some(l), None));
        }
    }
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        for (j, r) in right.iter().enumerate() {
            if !right_matched[j] {
                out.push((None, Some(r)));
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------------------------

enum Expect {
    Rows(Vec<Vec<V>>),
    /// Rows in exactly this order.
    Ordered(Vec<Vec<V>>),
    /// The query must fail with an error whose message contains this text.
    Error(&'static str),
}

struct Case {
    name: String,
    sql: String,
    expect: Expect,
}

fn case(name: impl Into<String>, sql: impl Into<String>, rows: Vec<Vec<V>>) -> Case {
    Case {
        name: name.into(),
        sql: sql.into(),
        expect: Expect::Rows(rows),
    }
}

fn ordered(name: impl Into<String>, sql: impl Into<String>, rows: Vec<Vec<V>>) -> Case {
    Case {
        name: name.into(),
        sql: sql.into(),
        expect: Expect::Ordered(rows),
    }
}

fn failing(name: impl Into<String>, sql: impl Into<String>, message: &'static str) -> Case {
    Case {
        name: name.into(),
        sql: sql.into(),
        expect: Expect::Error(message),
    }
}

fn null_and_nan_cases(db: &Db) -> Vec<Case> {
    let t = &db.t;
    let u = &db.u;
    let mut cases = Vec::new();

    cases.push(case(
        "is distinct from",
        "SELECT id, k IS DISTINCT FROM v, k IS NOT DISTINCT FROM v, s IS DISTINCT FROM '' FROM t",
        t.iter()
            .map(|r| {
                vec![
                    i(r.id),
                    V::B(r.k != r.v),
                    V::B(r.k == r.v),
                    V::B(r.s.as_deref() != Some("")),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "coalesce and nullif",
        "SELECT id, COALESCE(k, v, -1), NULLIF(v, 0), NULLIF(s, ''), COALESCE(NULLIF(s, ''), 'empty') \
         FROM t",
        t.iter()
            .map(|r| {
                let nullif_s = r.s.clone().filter(|s| !s.is_empty());
                vec![
                    i(r.id),
                    i(r.k.or(r.v).unwrap_or(-1)),
                    oi(r.v.filter(|&v| v != 0)),
                    os(&nullif_s),
                    V::S(nullif_s.unwrap_or_else(|| "empty".into())),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "searched case over unknown comparisons",
        "SELECT id, CASE WHEN k > v THEN 'gt' WHEN k = v THEN 'eq' WHEN k < v THEN 'lt' \
         ELSE 'unknown' END, CASE k WHEN 1 THEN 'one' WHEN NULL THEN 'never' END FROM t",
        t.iter()
            .map(|r| {
                let label = match (r.k, r.v) {
                    (Some(k), Some(v)) if k > v => "gt",
                    (Some(k), Some(v)) if k == v => "eq",
                    (Some(_), Some(_)) => "lt",
                    _ => "unknown",
                };
                vec![
                    i(r.id),
                    V::S(label.into()),
                    if r.k == Some(1) {
                        V::S("one".into())
                    } else {
                        V::N
                    },
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "guarded integer division and modulo",
        "SELECT id, CASE WHEN v <> 0 THEN k DIV v END, CASE WHEN v = 0 THEN NULL ELSE k % v END, \
         CASE WHEN v IS NULL OR v = 0 THEN NULL ELSE CAST(k AS DOUBLE) / v END, \
         k DIV NULLIF(v, 0) FROM t",
        t.iter()
            .map(|r| {
                let nz = r.v.filter(|&v| v != 0);
                let q = r.k.zip(nz).map(|(k, v)| k / v);
                vec![
                    i(r.id),
                    oi(q),
                    oi(r.k.zip(nz).map(|(k, v)| k % v)),
                    of(r.k.zip(nz).map(|(k, v)| k as f64 / v as f64)),
                    oi(q),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "true division returns double",
        "SELECT id, v / 4, -7 / 2 FROM t WHERE v IS NOT NULL",
        t.iter()
            .filter_map(|r| Some(vec![i(r.id), V::F(r.v? as f64 / 4.0), V::F(-3.5)]))
            .collect(),
    ));
    cases.push(failing(
        "unguarded integer division by zero",
        "SELECT id, k DIV v FROM t",
        "",
    ));
    cases.push(failing(
        "unguarded true division by zero",
        "SELECT id, v / (v - v) FROM t",
        "",
    ));
    cases.push(case(
        "float division by zero follows ieee",
        "SELECT id, f / CAST(0 AS DOUBLE) FROM t WHERE f IS NOT NULL",
        t.iter()
            .filter_map(|r| Some(vec![i(r.id), V::F(r.f? / 0.0)]))
            .collect(),
    ));
    cases.push(case(
        "nan and signed zero comparisons",
        "SELECT id, f = f, f > CAST(0 AS DOUBLE), f = CAST(0 AS DOUBLE), \
         f > CAST('Infinity' AS DOUBLE), f <> f FROM t",
        t.iter()
            .map(|r| {
                let c = |other: f64, test: fn(Ordering) -> bool| r.f.map(|f| test(fcmp(f, other)));
                vec![
                    i(r.id),
                    ob(r.f.map(|_| true)),
                    ob(c(0.0, gt)),
                    ob(c(0.0, eq)),
                    ob(c(f64::INFINITY, gt)),
                    ob(r.f.map(|_| false)),
                ]
            })
            .collect(),
    ));
    let by_f = partition(t, |r| r.f.map(fkey));
    cases.push(case(
        "group by double merges nan and signed zero",
        "SELECT f, COUNT(*), MIN(id) FROM t GROUP BY f",
        by_f.values()
            .map(|rows| {
                vec![
                    of(rows[0].f),
                    i(rows.len() as i64),
                    i(rows.iter().map(|r| r.id).min().unwrap()),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "distinct doubles",
        "SELECT DISTINCT f FROM t",
        by_f.values().map(|rows| vec![of(rows[0].f)]).collect(),
    ));

    let u_k: Vec<Option<i64>> = u.iter().map(|r| r.k).collect();
    let u_k_present: Vec<Option<i64>> = u_k.iter().copied().filter(Option::is_some).collect();
    let keep = |pred: &dyn Fn(&TRow) -> Option<bool>| -> Vec<Vec<V>> {
        t.iter()
            .filter(|r| pred(r) == Some(true))
            .map(|r| vec![i(r.id)])
            .collect()
    };
    cases.push(case(
        "not in subquery containing null",
        "SELECT id FROM t WHERE k NOT IN (SELECT k FROM u)",
        keep(&|r| not_in3(r.k, &u_k)),
    ));
    cases.push(case(
        "not in subquery without nulls",
        "SELECT id FROM t WHERE k NOT IN (SELECT k FROM u WHERE k IS NOT NULL)",
        keep(&|r| not_in3(r.k, &u_k_present)),
    ));
    cases.push(case(
        "not in empty subquery keeps null probes",
        "SELECT id FROM t WHERE k NOT IN (SELECT k FROM e)",
        keep(&|r| not_in3(r.k, &[])),
    ));
    cases.push(case(
        "in subquery as a projected value",
        "SELECT id, k IN (SELECT k FROM u), k NOT IN (SELECT k FROM u WHERE k IS NOT NULL) FROM t",
        t.iter()
            .map(|r| vec![i(r.id), ob(in3(r.k, &u_k)), ob(not_in3(r.k, &u_k_present))])
            .collect(),
    ));
    cases.push(case(
        "in list with null",
        "SELECT id, k IN (1, NULL), k NOT IN (0, 2, NULL), v IN (0, 10) FROM t",
        t.iter()
            .map(|r| {
                vec![
                    i(r.id),
                    ob(in3(r.k, &[Some(1), None])),
                    ob(not3(in3(r.k, &[Some(0), Some(2), None]))),
                    ob(in3(r.v, &[Some(0), Some(10)])),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "negated three-valued filter",
        "SELECT id FROM t WHERE NOT (k > 0 AND v < 10)",
        keep(&|r| not3(and3(cmp3(r.k, Some(0), gt), cmp3(r.v, Some(10), lt)))),
    ));
    cases.push(case(
        "disjunction with unknown",
        "SELECT id FROM t WHERE NOT (k > 0 OR v IS NULL) OR s = ''",
        keep(&|r| {
            or3(
                not3(or3(cmp3(r.k, Some(0), gt), Some(r.v.is_none()))),
                eq3(r.s.as_deref(), Some("")),
            )
        }),
    ));

    // ORDER BY with explicit NULL placement; `id` breaks every tie.
    let sorted = |cmp: &dyn Fn(&TRow, &TRow) -> Ordering| {
        let mut rows: Vec<&TRow> = t.iter().collect();
        rows.sort_by(|a, b| cmp(a, b));
        rows
    };
    cases.push(ordered(
        "order by nulls first",
        "SELECT id, k FROM t ORDER BY k ASC NULLS FIRST, id",
        sorted(&|a, b| order(&a.k, &b.k, Ord::cmp, false, true).then(a.id.cmp(&b.id)))
            .into_iter()
            .map(|r| vec![i(r.id), oi(r.k)])
            .collect(),
    ));
    cases.push(ordered(
        "order by string desc nulls last",
        "SELECT id, s FROM t ORDER BY s DESC NULLS LAST, id DESC",
        sorted(&|a, b| order(&a.s, &b.s, Ord::cmp, true, false).then(b.id.cmp(&a.id)))
            .into_iter()
            .map(|r| vec![i(r.id), os(&r.s)])
            .collect(),
    ));
    cases.push(ordered(
        "order by double with nan, signed zero and infinities",
        "SELECT id, f FROM t ORDER BY f ASC NULLS LAST, id",
        sorted(&|a, b| order(&a.f, &b.f, |x, y| fcmp(*x, *y), false, false).then(a.id.cmp(&b.id)))
            .into_iter()
            .map(|r| vec![i(r.id), of(r.f)])
            .collect(),
    ));
    cases.push(ordered(
        "order by double desc nulls first",
        "SELECT id, f FROM t ORDER BY f DESC NULLS FIRST, id",
        sorted(&|a, b| order(&a.f, &b.f, |x, y| fcmp(*x, *y), true, true).then(a.id.cmp(&b.id)))
            .into_iter()
            .map(|r| vec![i(r.id), of(r.f)])
            .collect(),
    ));
    cases.push(ordered(
        "top-n over nullable key",
        "SELECT id, v FROM t ORDER BY v DESC NULLS FIRST, id LIMIT 9 OFFSET 2",
        sorted(&|a, b| order(&a.v, &b.v, Ord::cmp, true, true).then(a.id.cmp(&b.id)))
            .into_iter()
            .skip(2)
            .take(9)
            .map(|r| vec![i(r.id), oi(r.v)])
            .collect(),
    ));
    cases.push(ordered(
        "order by decimal and expression",
        "SELECT id, d FROM t ORDER BY d NULLS FIRST, COALESCE(v, 0) DESC, id",
        sorted(&|a, b| {
            order(&a.d, &b.d, Ord::cmp, false, true)
                .then(b.v.unwrap_or(0).cmp(&a.v.unwrap_or(0)))
                .then(a.id.cmp(&b.id))
        })
        .into_iter()
        .map(|r| vec![i(r.id), od(r.d)])
        .collect(),
    ));

    // Aggregates over NULL-heavy and empty inputs.
    let fs: Vec<f64> = t.iter().filter_map(|r| r.f).collect();
    let fmin = fs.iter().copied().min_by(|a, b| fcmp(*a, *b));
    let fmax = fs.iter().copied().max_by(|a, b| fcmp(*a, *b));
    let strings: Vec<&String> = t.iter().filter_map(|r| r.s.as_ref()).collect();
    let mut distinct_s = strings.clone();
    distinct_s.sort();
    distinct_s.dedup();
    cases.push(case(
        "global aggregates over nulls, nan and empty strings",
        "SELECT COUNT(*), COUNT(k), COUNT(v), SUM(v), MIN(v), MAX(v), MIN(s), MAX(s), MIN(f), \
         MAX(f), COUNT(DISTINCT s), COUNT(DISTINCT f), SUM(d), MIN(d), MAX(d) FROM t",
        vec![vec![
            i(t.len() as i64),
            i(count(t.iter().map(|r| r.k))),
            i(count(t.iter().map(|r| r.v))),
            oi(sum(t.iter().map(|r| r.v))),
            oi(t.iter().filter_map(|r| r.v).min()),
            oi(t.iter().filter_map(|r| r.v).max()),
            os(&strings.iter().min().map(|s| (*s).clone())),
            os(&strings.iter().max().map(|s| (*s).clone())),
            of(fmin),
            of(fmax),
            i(distinct_s.len() as i64),
            i(by_f.keys().filter(|k| k.is_some()).count() as i64),
            odp(sum_dec(t.iter().map(|r| r.d)), 38),
            od(t.iter().filter_map(|r| r.d).min()),
            od(t.iter().filter_map(|r| r.d).max()),
        ]],
    ));
    cases.push(case(
        "aggregates over an empty input",
        "SELECT COUNT(*), COUNT(v), SUM(v), MIN(s), MAX(f), AVG(v), SUM(d) FROM t WHERE id < 0",
        vec![vec![
            i(0),
            i(0),
            V::Z(DataType::Int64),
            V::Z(DataType::Utf8),
            V::Z(DataType::Float64),
            V::Z(DataType::Float64),
            V::Z(DataType::Decimal(38, 2)),
        ]],
    ));
    cases.push(case(
        "grouped aggregates with an all-null group",
        "SELECT k, COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(s), SUM(d) FROM t GROUP BY k",
        partition(t, |r| r.k)
            .into_iter()
            .map(|(k, rows)| {
                vec![
                    oi(k),
                    i(rows.len() as i64),
                    i(count(rows.iter().map(|r| r.v))),
                    oi(sum(rows.iter().map(|r| r.v))),
                    of(avg(rows.iter().map(|r| r.v))),
                    os(&rows.iter().filter_map(|r| r.s.clone()).min()),
                    odp(sum_dec(rows.iter().map(|r| r.d)), 38),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "decimal boundary arithmetic",
        "SELECT id, d + d, d * 2, -d, d - CAST(0.01 AS DECIMAL(10,2)), d > CAST(0 AS DECIMAL(10,2)) \
         FROM t",
        t.iter()
            .map(|r| {
                vec![
                    i(r.id),
                    odp(r.d.map(|d| d + d), 11),
                    odp(r.d.map(|d| d * 2), 30),
                    od(r.d.map(|d| -d)),
                    odp(r.d.map(|d| d - 1), 11),
                    ob(r.d.map(|d| d > 0)),
                ]
            })
            .collect(),
    ));
    cases
}

fn subquery_cases(db: &Db) -> Vec<Case> {
    let (t, u) = (&db.t, &db.u);
    let mut cases = Vec::new();
    let keep = |pred: &dyn Fn(&TRow) -> Option<bool>| -> Vec<Vec<V>> {
        t.iter()
            .filter(|r| pred(r) == Some(true))
            .map(|r| vec![i(r.id)])
            .collect()
    };
    let matches =
        |r: &TRow| -> Vec<&URow> { u.iter().filter(|x| eq3(x.k, r.k) == Some(true)).collect() };

    cases.push(case(
        "correlated exists",
        "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
        keep(&|r| Some(!matches(r).is_empty())),
    ));
    cases.push(case(
        "correlated not exists keeps null keys",
        "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k)",
        keep(&|r| Some(matches(r).is_empty())),
    ));
    cases.push(case(
        "correlated not exists with non-equi residual",
        "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k AND u.w > t.v)",
        keep(&|r| Some(!matches(r).iter().any(|x| cmp3(x.w, r.v, gt) == Some(true)))),
    ));
    cases.push(case(
        "scalar correlated subqueries over empty groups",
        "SELECT id, (SELECT SUM(w) FROM u WHERE u.k = t.k), (SELECT COUNT(*) FROM u WHERE u.k = t.k), \
         (SELECT MAX(s) FROM u WHERE u.k = t.k AND u.w IS NOT NULL) FROM t",
        t.iter()
            .map(|r| {
                let m = matches(r);
                vec![
                    i(r.id),
                    oi(sum(m.iter().map(|x| x.w))),
                    i(m.len() as i64),
                    os(&m.iter().filter(|x| x.w.is_some()).filter_map(|x| x.s.clone()).max()),
                ]
            })
            .collect(),
    ));
    cases.push(case(
        "scalar subquery over an empty table is null",
        "SELECT id FROM t WHERE k > (SELECT MAX(w) FROM e) OR (SELECT COUNT(*) FROM e) > 0",
        Vec::new(),
    ));
    cases.push(case(
        "correlated in subquery",
        "SELECT id FROM t WHERE v IN (SELECT w FROM u WHERE u.k = t.k)",
        keep(&|r| in3(r.v, &matches(r).iter().map(|x| x.w).collect::<Vec<_>>())),
    ));
    cases.push(case(
        "correlated not in subquery",
        "SELECT id FROM t WHERE v NOT IN (SELECT w FROM u WHERE u.k = t.k)",
        keep(&|r| not_in3(r.v, &matches(r).iter().map(|x| x.w).collect::<Vec<_>>())),
    ));

    let w_all: Vec<Option<i64>> = u.iter().map(|x| x.w).collect();
    let w_k1: Vec<Option<i64>> = u
        .iter()
        .filter(|x| x.k == Some(1) && x.w.is_some())
        .map(|x| x.w)
        .collect();
    cases.push(case(
        "greater than all without nulls",
        "SELECT id FROM t WHERE v > ALL (SELECT w FROM u WHERE k = 1 AND w IS NOT NULL)",
        keep(&|r| quantified(r.v, &w_k1, gt, true)),
    ));
    cases.push(case(
        "greater than all with nulls is never true",
        "SELECT id FROM t WHERE v > ALL (SELECT w FROM u)",
        keep(&|r| quantified(r.v, &w_all, gt, true)),
    ));
    cases.push(case(
        "all over an empty set is true",
        "SELECT id FROM t WHERE v < ALL (SELECT w FROM e)",
        keep(&|r| quantified(r.v, &[], lt, true)),
    ));
    cases.push(case(
        "equals any",
        "SELECT id, v = ANY (SELECT w FROM u) FROM t",
        t.iter()
            .map(|r| vec![i(r.id), ob(quantified(r.v, &w_all, eq, false))])
            .collect(),
    ));
    cases.push(case(
        "less than any over a filtered set",
        "SELECT id FROM t WHERE v < ANY (SELECT w FROM u WHERE k = 1 AND w IS NOT NULL)",
        keep(&|r| quantified(r.v, &w_k1, lt, false)),
    ));

    // Nested CTEs where an inner definition shadows an outer name.
    let mut shadow = Vec::new();
    for (k, rows) in partition(t, |r| r.k) {
        let present: Vec<&TRow> = rows.into_iter().filter(|r| r.v.is_some()).collect();
        if present.is_empty() {
            continue;
        }
        let n = u
            .iter()
            .filter(|x| cmp3(x.w, Some(0), gt) == Some(true) && eq3(x.k, k) == Some(true))
            .count() as i64;
        shadow.push(vec![oi(k), oi(sum(present.iter().map(|r| r.v))), i(n)]);
    }
    cases.push(case(
        "nested cte shadows an outer cte inside a correlated subquery",
        "WITH a AS (SELECT k, v FROM t WHERE v IS NOT NULL), \
              b AS (SELECT k, SUM(v) AS sv FROM a GROUP BY k) \
         SELECT b.k, b.sv, \
                (WITH a AS (SELECT k FROM u WHERE w > 0) SELECT COUNT(*) FROM a WHERE a.k = b.k) \
         FROM b",
        shadow,
    ));
    let mut layered = Vec::new();
    for (k, rows) in partition(t, |r| r.k) {
        let c = rows.len() as i64 * 10;
        if k.is_some() && c > 10 {
            layered.push(vec![oi(k), i(c)]);
        }
    }
    cases.push(case(
        "cte chain re-binds a name in a nested with",
        "WITH x AS (SELECT k, COUNT(*) AS c FROM t WHERE k IS NOT NULL GROUP BY k), \
              y AS (WITH x2 AS (SELECT k, c * 10 AS c FROM x) SELECT * FROM x2 WHERE c > 10) \
         SELECT k, c FROM (WITH x AS (SELECT * FROM y) SELECT * FROM x) AS x",
        layered,
    ));
    cases.push(case(
        "table alias shadowing across nesting levels",
        "SELECT x.id FROM t AS x WHERE EXISTS (\
            SELECT 1 FROM u AS x2 JOIN t AS x3 ON x2.k = x3.k \
            WHERE x3.id = x.id AND x2.w > 0)",
        keep(&|r| {
            Some(
                matches(r)
                    .iter()
                    .any(|x| cmp3(x.w, Some(0), gt) == Some(true)),
            )
        }),
    ));
    cases
}

fn window_and_grouping_cases(db: &Db) -> Vec<Case> {
    let t = &db.t;
    let mut cases = Vec::new();
    let by_k = partition(t, |r| r.k);

    // Ranking with NULLs first inside each partition.
    let mut ranks = Vec::new();
    for rows in by_k.values() {
        let mut sorted = rows.clone();
        sorted.sort_by(|a, b| order(&a.v, &b.v, Ord::cmp, false, true).then(a.id.cmp(&b.id)));
        let mut distinct: Vec<Option<i64>> = sorted.iter().map(|r| r.v).collect();
        distinct.dedup();
        for (n, r) in sorted.iter().enumerate() {
            let rank = sorted
                .iter()
                .filter(|o| order(&o.v, &r.v, Ord::cmp, false, true).is_lt())
                .count();
            let dense = distinct.iter().position(|d| *d == r.v).unwrap();
            ranks.push(vec![
                i(r.id),
                i(n as i64 + 1),
                i(rank as i64 + 1),
                i(dense as i64 + 1),
            ]);
        }
    }
    cases.push(case(
        "row_number, rank and dense_rank with null peers",
        "SELECT id, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v NULLS FIRST, id), \
         RANK() OVER (PARTITION BY k ORDER BY v NULLS FIRST), \
         DENSE_RANK() OVER (PARTITION BY k ORDER BY v NULLS FIRST) FROM t",
        ranks,
    ));

    // Sliding ROWS frames ordered by id.
    let mut frames = Vec::new();
    for rows in by_k.values() {
        let mut sorted = rows.clone();
        sorted.sort_by_key(|r| r.id);
        let n = sorted.len() as i64;
        let window = |lo: i64, hi: i64| -> Vec<Option<i64>> {
            (lo.max(0)..=hi.min(n - 1))
                .map(|j| sorted[j as usize].v)
                .collect()
        };
        for (pos, r) in sorted.iter().enumerate() {
            let p = pos as i64;
            frames.push(vec![
                i(r.id),
                oi(sum(window(p - 2, p + 1))),
                oi(window(0, p).into_iter().flatten().min()),
                of(avg(window(p + 1, p + 3))),
                os(&sorted.iter().filter_map(|o| o.s.clone()).max()),
                i(count(window(p - 1, p - 1))),
            ]);
        }
    }
    cases.push(case(
        "rows frames including empty frames",
        "SELECT id, \
           SUM(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING), \
           MIN(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
           AVG(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 FOLLOWING AND 3 FOLLOWING), \
           MAX(s) OVER (PARTITION BY k), \
           COUNT(v) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) \
         FROM t",
        frames,
    ));

    // RANGE frames include every peer of the current row.
    let mut range_rows = Vec::new();
    for rows in by_k.values() {
        for r in rows {
            let upto = rows
                .iter()
                .filter(|o| order(&o.v, &r.v, Ord::cmp, false, false).is_le())
                .map(|o| o.v);
            let from = rows
                .iter()
                .filter(|o| order(&o.v, &r.v, Ord::cmp, true, true).is_ge())
                .map(|o| o.v);
            range_rows.push(vec![i(r.id), i(count(upto)), oi(sum(from))]);
        }
    }
    cases.push(case(
        "range frames with peers and nulls",
        "SELECT id, \
           COUNT(v) OVER (PARTITION BY k ORDER BY v NULLS LAST \
                          RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
           SUM(v) OVER (PARTITION BY k ORDER BY v DESC NULLS FIRST \
                        RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) \
         FROM t",
        range_rows,
    ));
    let by_s = partition(t, |r| r.s.clone());
    let mut string_parts = Vec::new();
    for rows in by_s.values() {
        for r in rows {
            let from = rows
                .iter()
                .filter(|o| order(&o.k, &r.k, Ord::cmp, false, true).is_ge())
                .map(|o| o.v);
            string_parts.push(vec![i(r.id), oi(sum(from))]);
        }
    }
    cases.push(case(
        "partition by string with empty and null partitions",
        "SELECT id, SUM(v) OVER (PARTITION BY s ORDER BY k NULLS FIRST \
                                 RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
        string_parts,
    ));

    // LAG / LEAD / FIRST_VALUE through a named window.
    let mut nav = Vec::new();
    for rows in by_k.values() {
        let mut sorted = rows.clone();
        sorted.sort_by_key(|r| r.id);
        for (p, r) in sorted.iter().enumerate() {
            nav.push(vec![
                i(r.id),
                oi(p.checked_sub(1).and_then(|j| sorted[j].v)),
                oi(sorted.get(p + 2).and_then(|o| o.v)),
                oi(sorted[0].v),
                oi(sorted.get(p + 1).map_or(Some(-99), |o| o.v)),
            ]);
        }
    }
    cases.push(case(
        "lag, lead and first_value over a named window",
        "SELECT id, LAG(v) OVER w, LEAD(v, 2) OVER w, FIRST_VALUE(v) OVER w, LEAD(v, 1, -99) OVER w \
         FROM t WINDOW w AS (PARTITION BY k ORDER BY id)",
        nav,
    ));
    cases.push(case(
        "qualify keeps the last row per key",
        "SELECT id, k FROM t QUALIFY ROW_NUMBER() OVER (PARTITION BY k ORDER BY id DESC) = 1",
        by_k.iter()
            .map(|(k, rows)| vec![i(rows.iter().map(|r| r.id).max().unwrap()), oi(*k)])
            .collect(),
    ));

    // ROLLUP with GROUPING() and HAVING.
    let mut rollup = Vec::new();
    let add_group = |k: V, s: V, rows: &[&TRow], g: i64, out: &mut Vec<Vec<V>>| {
        if rows.len() > 1 {
            out.push(vec![
                k,
                s,
                i(rows.len() as i64),
                oi(sum(rows.iter().map(|r| r.v))),
                i(g),
            ]);
        }
    };
    let by_ks = partition(t, |r| (r.k, r.s.clone()));
    for ((k, s), rows) in &by_ks {
        add_group(oi(*k), os(s), rows, 0, &mut rollup);
    }
    for (k, rows) in &by_k {
        add_group(oi(*k), V::N, rows, 1, &mut rollup);
    }
    let all: Vec<&TRow> = t.iter().collect();
    add_group(V::N, V::N, &all, 3, &mut rollup);
    cases.push(case(
        "rollup with grouping and having",
        "SELECT k, s, COUNT(*), SUM(v), GROUPING(k, s) FROM t GROUP BY ROLLUP(k, s) HAVING COUNT(*) > 1",
        rollup,
    ));

    let mut sets = Vec::new();
    let add_set = |k: V, s: V, rows: &[&TRow], out: &mut Vec<Vec<V>>| {
        let sv = sum(rows.iter().map(|r| r.v));
        if sv.is_some() || rows.len() > 3 {
            out.push(vec![k, s, oi(sv), i(rows.len() as i64)]);
        }
    };
    for (k, rows) in &by_k {
        add_set(oi(*k), V::N, rows, &mut sets);
    }
    for (s, rows) in &by_s {
        add_set(V::N, os(s), rows, &mut sets);
    }
    add_set(V::N, V::N, &all, &mut sets);
    cases.push(case(
        "grouping sets with having over null sums",
        "SELECT k, s, SUM(v), COUNT(*) FROM t GROUP BY GROUPING SETS ((k), (s), ()) \
         HAVING SUM(v) IS NOT NULL OR COUNT(*) > 3",
        sets,
    ));

    let mut cube = Vec::new();
    let add_cube = |s: V, k: V, rows: &[&TRow], gs: i64, gk: i64, out: &mut Vec<Vec<V>>| {
        if rows.len() >= 2 {
            out.push(vec![s, k, i(rows.len() as i64), i(gs), i(gk)]);
        }
    };
    for ((k, s), rows) in &by_ks {
        add_cube(os(s), oi(*k), rows, 0, 0, &mut cube);
    }
    for (s, rows) in &by_s {
        add_cube(os(s), V::N, rows, 0, 1, &mut cube);
    }
    for (k, rows) in &by_k {
        add_cube(V::N, oi(*k), rows, 1, 0, &mut cube);
    }
    add_cube(V::N, V::N, &all, 1, 1, &mut cube);
    cases.push(case(
        "cube with per-column grouping",
        "SELECT s, k, COUNT(*), GROUPING(s), GROUPING(k) FROM t GROUP BY CUBE(s, k) HAVING COUNT(*) >= 2",
        cube,
    ));

    // Fallible expressions over aggregates and windows must respect their guards.
    let mut guarded = Vec::new();
    let push_guarded = |k: V, rows: &[&TRow], g: i64, out: &mut Vec<Vec<V>>| {
        let c = count(rows.iter().map(|r| r.v));
        let m = sum(rows.iter().map(|r| r.v))
            .filter(|_| c > 0)
            .map(|s| s / c);
        out.push(vec![k, oi(m), oi(m), i(g)]);
    };
    for (k, rows) in &by_k {
        push_guarded(oi(*k), rows, 0, &mut guarded);
    }
    push_guarded(V::N, &all, 1, &mut guarded);
    cases.push(case(
        "guarded division inside a rollup projection",
        "SELECT k, CASE WHEN COUNT(v) > 0 THEN SUM(v) DIV COUNT(v) END, \
                SUM(v) DIV NULLIF(COUNT(v), 0), GROUPING(k) \
         FROM t GROUP BY ROLLUP(k) HAVING COUNT(*) > 0",
        guarded,
    ));
    cases.push(case(
        "guarded division over window aggregates",
        "SELECT id, CASE WHEN COUNT(v) OVER w = 0 THEN NULL ELSE SUM(v) OVER w DIV COUNT(v) OVER w END \
         FROM t WINDOW w AS (PARTITION BY k)",
        by_k.values()
            .flat_map(|rows| {
                let c = count(rows.iter().map(|r| r.v));
                let m = sum(rows.iter().map(|r| r.v)).filter(|_| c > 0).map(|s| s / c);
                rows.iter().map(move |r| vec![i(r.id), oi(m)])
            })
            .collect(),
    ));
    let mut over_rn = Vec::new();
    for rows in by_k.values() {
        let mut sorted = rows.clone();
        sorted.sort_by_key(|r| r.id);
        for (p, r) in sorted.iter().enumerate() {
            over_rn.push(vec![
                i(r.id),
                of(r.v.filter(|_| p > 0).map(|v| v as f64 / p as f64)),
            ]);
        }
    }
    cases.push(case(
        "guarded true division in a projection over a window",
        "SELECT id, CASE WHEN rn > 1 THEN v / (rn - 1) END \
         FROM (SELECT id, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn FROM t) AS q",
        over_rn,
    ));

    // Window over a rollup result.
    let mut groups: Vec<(V, Option<i64>)> = by_k
        .iter()
        .map(|(k, rows)| (oi(*k), sum(rows.iter().map(|r| r.v))))
        .collect();
    groups.push((V::N, sum(t.iter().map(|r| r.v))));
    let ranked = groups
        .iter()
        .map(|(k, sv)| {
            let r = groups
                .iter()
                .filter(|(_, o)| order(o, sv, Ord::cmp, true, false).is_lt())
                .count();
            vec![k.clone(), oi(*sv), i(r as i64 + 1)]
        })
        .collect();
    cases.push(case(
        "rank over rollup aggregates",
        "SELECT k, SUM(v), RANK() OVER (ORDER BY SUM(v) DESC NULLS LAST) FROM t GROUP BY ROLLUP(k)",
        ranked,
    ));
    cases
}

fn join_cases(db: &Db) -> Vec<Case> {
    let (t, u, e) = (&db.t, &db.u, &db.e);
    let mut cases = Vec::new();
    let pair = |rows: Vec<(Option<&TRow>, Option<&URow>)>| -> Vec<Vec<V>> {
        rows.into_iter()
            .map(|(l, r)| vec![oi(l.map(|l| l.id)), oi(r.map(|r| r.uid))])
            .collect()
    };
    let key = |a: &TRow, b: &URow| eq3(a.k, b.k);

    cases.push(case(
        "decimal and double join keys",
        "SELECT l.id FROM (VALUES (1, CAST(9007199254740992 AS DECIMAL(38,0))),
          (2, CAST(9007199254740993 AS DECIMAL(38,0)))) l(id, d)
          JOIN (VALUES (CAST(9007199254740992 AS DOUBLE))) r(f) ON l.d = r.f",
        vec![vec![i(1)]],
    ));
    cases.push(case(
        "left join with predicate in on",
        "SELECT t.id, u.uid FROM t LEFT JOIN u ON t.k = u.k AND u.w > 0",
        pair(join(t, u, JoinKind::Left, |a, b| {
            and3(key(a, b), cmp3(b.w, Some(0), gt))
        })),
    ));
    cases.push(case(
        "left join with null-rejecting where",
        "SELECT t.id, u.uid FROM t LEFT JOIN u ON t.k = u.k WHERE u.w > 0",
        pair(
            join(t, u, JoinKind::Left, key)
                .into_iter()
                .filter(|(_, r)| cmp3(r.and_then(|r| r.w), Some(0), gt) == Some(true))
                .collect(),
        ),
    ));
    cases.push(case(
        "left anti join through is null",
        "SELECT t.id, u.uid FROM t LEFT JOIN u ON t.k = u.k WHERE u.uid IS NULL",
        pair(
            join(t, u, JoinKind::Left, key)
                .into_iter()
                .filter(|(_, r)| r.is_none())
                .collect(),
        ),
    ));
    cases.push(case(
        "right join with left-side on predicate",
        "SELECT t.id, u.uid FROM t RIGHT JOIN u ON t.k = u.k AND t.v > 0",
        pair(join(t, u, JoinKind::Right, |a, b| {
            and3(key(a, b), cmp3(a.v, Some(0), gt))
        })),
    ));
    cases.push(case(
        "full join with non-equi residual",
        "SELECT t.id, u.uid FROM t FULL OUTER JOIN u ON t.k = u.k AND t.v < u.w",
        pair(join(t, u, JoinKind::Full, |a, b| {
            and3(key(a, b), cmp3(a.v, b.w, lt))
        })),
    ));
    cases.push(case(
        "full join unmatched rows from both sides",
        "SELECT t.id, u.uid FROM t FULL JOIN u ON t.k = u.k WHERE t.id IS NULL OR u.uid IS NULL",
        pair(
            join(t, u, JoinKind::Full, key)
                .into_iter()
                .filter(|(l, r)| l.is_none() || r.is_none())
                .collect(),
        ),
    ));
    let mut by_key: BTreeMap<Option<i64>, i64> = BTreeMap::new();
    for (l, r) in join(t, u, JoinKind::Full, key) {
        *by_key
            .entry(l.and_then(|l| l.k).or(r.and_then(|r| r.k)))
            .or_default() += 1;
    }
    cases.push(case(
        "aggregate over coalesced full join keys",
        "SELECT COALESCE(t.k, u.k), COUNT(*), COUNT(t.id), COUNT(u.uid) FROM t FULL JOIN u ON t.k = u.k \
         GROUP BY COALESCE(t.k, u.k)",
        {
            let rows = join(t, u, JoinKind::Full, key);
            by_key
                .keys()
                .map(|k| {
                    let group: Vec<_> = rows
                        .iter()
                        .filter(|(l, r)| l.and_then(|l| l.k).or(r.and_then(|r| r.k)) == *k)
                        .collect();
                    vec![
                        oi(*k),
                        i(group.len() as i64),
                        i(group.iter().filter(|(l, _)| l.is_some()).count() as i64),
                        i(group.iter().filter(|(_, r)| r.is_some()).count() as i64),
                    ]
                })
                .collect()
        },
    ));

    // Multi-way outer joins.
    let mut three = Vec::new();
    for (l, a) in join(t, u, JoinKind::Left, key) {
        let l = l.unwrap();
        let mut matched = false;
        if let Some(a) = a {
            for b in u {
                if eq3(a.w, b.k) == Some(true) {
                    matched = true;
                    three.push(vec![i(l.id), i(a.uid), i(b.uid)]);
                }
            }
        }
        if !matched {
            three.push(vec![i(l.id), oi(a.map(|a| a.uid)), V::N]);
        }
    }
    cases.push(case(
        "chained left joins through a nullable column",
        "SELECT t.id, a.uid, b.uid FROM t LEFT JOIN u AS a ON t.k = a.k LEFT JOIN u AS b ON a.w = b.k",
        three,
    ));
    cases.push(case(
        "full join followed by left join to an empty table",
        "SELECT t.id, u.uid, e.uid FROM t FULL JOIN u ON t.k = u.k LEFT JOIN e ON e.k = u.k",
        join(t, u, JoinKind::Full, key)
            .into_iter()
            .map(|(l, r)| {
                let _ = e;
                vec![oi(l.map(|l| l.id)), oi(r.map(|r| r.uid)), V::N]
            })
            .collect(),
    ));
    let inner = join(t, u, JoinKind::Inner, key);
    let mut right_tail = Vec::new();
    for b in t {
        let mut matched = false;
        for (a, x) in &inner {
            if eq3(x.unwrap().w, b.v) == Some(true) {
                matched = true;
                right_tail.push(vec![i(a.unwrap().id), i(x.unwrap().uid), i(b.id)]);
            }
        }
        if !matched {
            right_tail.push(vec![V::N, V::N, i(b.id)]);
        }
    }
    cases.push(case(
        "inner join feeding a right join",
        "SELECT a.id, u.uid, b.id FROM t AS a JOIN u ON a.k = u.k RIGHT JOIN t AS b ON u.w = b.v",
        right_tail,
    ));
    cases.push(case(
        "left join on a band predicate",
        "SELECT t.id, u.uid FROM t LEFT JOIN u ON t.v BETWEEN u.w - 1 AND u.w + 1",
        pair(join(t, u, JoinKind::Left, |a, b| {
            and3(
                cmp3(a.v, b.w.map(|w| w - 1), |o| o.is_ge()),
                cmp3(a.v, b.w.map(|w| w + 1), |o| o.is_le()),
            )
        })),
    ));
    cases.push(case(
        "left join on is not distinct from matches null keys",
        "SELECT t.id, u.uid FROM t LEFT JOIN u ON t.k IS NOT DISTINCT FROM u.k",
        pair(join(t, u, JoinKind::Left, |a, b| Some(a.k == b.k))),
    ));
    let null_w: Vec<Option<i64>> = u.iter().filter(|x| x.w.is_none()).map(|x| x.k).collect();
    cases.push(case(
        "semi join through in subquery",
        "SELECT id FROM t WHERE k IN (SELECT k FROM u WHERE w IS NULL)",
        t.iter()
            .filter(|r| in3(r.k, &null_w) == Some(true))
            .map(|r| vec![i(r.id)])
            .collect(),
    ));
    let self_pairs = |on: &dyn Fn(&TRow, &TRow) -> Option<bool>| -> Vec<Vec<V>> {
        join(t, t, JoinKind::Inner, |a, b| on(a, b))
            .into_iter()
            .map(|(a, b)| vec![i(a.unwrap().id), i(b.unwrap().id)])
            .collect()
    };
    cases.push(case(
        "self join on doubles matches nan and signed zero",
        "SELECT a.id, b.id FROM t AS a JOIN t AS b ON a.f = b.f",
        self_pairs(&|a, b| Some(fcmp(a.f?, b.f?).is_eq())),
    ));
    cases.push(case(
        "self join on strings keeps empty strings and drops nulls",
        "SELECT a.id, b.id FROM t AS a JOIN t AS b ON a.s = b.s AND a.id < b.id",
        self_pairs(&|a, b| and3(eq3(a.s.as_ref(), b.s.as_ref()), Some(a.id < b.id))),
    ));
    cases.push(case(
        "self join on decimals",
        "SELECT a.id, b.id FROM t AS a JOIN t AS b ON a.d = b.d AND a.id <> b.id",
        self_pairs(&|a, b| and3(eq3(a.d, b.d), Some(a.id != b.id))),
    ));
    cases
}

// ---------------------------------------------------------------------------------------------
// Seeded random three-valued predicates
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
enum IntExpr {
    K,
    V,
    Lit(i64),
    Null,
    Coalesce(Box<IntExpr>, Box<IntExpr>),
    NullIf(Box<IntExpr>, Box<IntExpr>),
    Case(Box<BoolExpr>, Box<IntExpr>, Box<IntExpr>),
    VPlus(i64),
}

#[derive(Clone, Debug)]
enum BoolExpr {
    Cmp(&'static str, IntExpr, IntExpr),
    IsNull(IntExpr, bool),
    Distinct(IntExpr, IntExpr, bool),
    And(Box<BoolExpr>, Box<BoolExpr>),
    Or(Box<BoolExpr>, Box<BoolExpr>),
    Not(Box<BoolExpr>),
    In(IntExpr, Vec<Option<i64>>, bool),
    Between(IntExpr, i64, i64),
    StrEq(Option<&'static str>),
    Unknown,
}

fn lit_sql(v: i64) -> String {
    if v < 0 {
        format!("({v})")
    } else {
        v.to_string()
    }
}

impl IntExpr {
    fn sql(&self) -> String {
        match self {
            IntExpr::K => "t.k".into(),
            IntExpr::V => "t.v".into(),
            IntExpr::Lit(v) => lit_sql(*v),
            IntExpr::Null => "CAST(NULL AS BIGINT)".into(),
            IntExpr::Coalesce(a, b) => format!("COALESCE({}, {})", a.sql(), b.sql()),
            IntExpr::NullIf(a, b) => format!("NULLIF({}, {})", a.sql(), b.sql()),
            IntExpr::Case(c, a, b) => {
                format!(
                    "CASE WHEN {} THEN {} ELSE {} END",
                    c.sql(),
                    a.sql(),
                    b.sql()
                )
            }
            IntExpr::VPlus(n) => format!("(t.v + {})", lit_sql(*n)),
        }
    }

    fn eval(&self, r: &TRow) -> Option<i64> {
        match self {
            IntExpr::K => r.k,
            IntExpr::V => r.v,
            IntExpr::Lit(v) => Some(*v),
            IntExpr::Null => None,
            IntExpr::Coalesce(a, b) => a.eval(r).or_else(|| b.eval(r)),
            IntExpr::NullIf(a, b) => {
                let x = a.eval(r);
                if eq3(x, b.eval(r)) == Some(true) {
                    None
                } else {
                    x
                }
            }
            IntExpr::Case(c, a, b) => {
                if c.eval(r) == Some(true) {
                    a.eval(r)
                } else {
                    b.eval(r)
                }
            }
            IntExpr::VPlus(n) => r.v.map(|v| v + n),
        }
    }
}

impl BoolExpr {
    fn sql(&self) -> String {
        match self {
            BoolExpr::Cmp(op, a, b) => format!("({} {op} {})", a.sql(), b.sql()),
            BoolExpr::IsNull(a, neg) => {
                format!("({} IS {}NULL)", a.sql(), if *neg { "NOT " } else { "" })
            }
            BoolExpr::Distinct(a, b, neg) => format!(
                "({} IS {}DISTINCT FROM {})",
                a.sql(),
                if *neg { "NOT " } else { "" },
                b.sql()
            ),
            BoolExpr::And(a, b) => format!("({} AND {})", a.sql(), b.sql()),
            BoolExpr::Or(a, b) => format!("({} OR {})", a.sql(), b.sql()),
            BoolExpr::Not(a) => format!("(NOT {})", a.sql()),
            BoolExpr::In(a, list, neg) => format!(
                "({} {}IN ({}))",
                a.sql(),
                if *neg { "NOT " } else { "" },
                list.iter()
                    .map(|v| v.map_or_else(|| "NULL".to_owned(), lit_sql))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            BoolExpr::Between(a, lo, hi) => {
                format!(
                    "({} BETWEEN {} AND {})",
                    a.sql(),
                    lit_sql(*lo),
                    lit_sql(*hi)
                )
            }
            BoolExpr::StrEq(s) => match s {
                Some(s) => format!("(t.s = '{s}')"),
                None => "(t.s = CAST(NULL AS VARCHAR))".into(),
            },
            BoolExpr::Unknown => "CAST(NULL AS BOOLEAN)".into(),
        }
    }

    fn eval(&self, r: &TRow) -> Option<bool> {
        match self {
            BoolExpr::Cmp(op, a, b) => {
                let test: fn(Ordering) -> bool = match *op {
                    "=" => |o| o.is_eq(),
                    "<>" => |o| o.is_ne(),
                    "<" => |o| o.is_lt(),
                    "<=" => |o| o.is_le(),
                    ">" => |o| o.is_gt(),
                    _ => |o| o.is_ge(),
                };
                cmp3(a.eval(r), b.eval(r), test)
            }
            BoolExpr::IsNull(a, neg) => Some(a.eval(r).is_none() != *neg),
            BoolExpr::Distinct(a, b, neg) => Some((a.eval(r) != b.eval(r)) != *neg),
            BoolExpr::And(a, b) => and3(a.eval(r), b.eval(r)),
            BoolExpr::Or(a, b) => or3(a.eval(r), b.eval(r)),
            BoolExpr::Not(a) => not3(a.eval(r)),
            BoolExpr::In(a, list, neg) => {
                let m = in3(a.eval(r), list);
                if *neg { not3(m) } else { m }
            }
            BoolExpr::Between(a, lo, hi) => {
                let x = a.eval(r);
                and3(
                    cmp3(x, Some(*lo), |o| o.is_ge()),
                    cmp3(x, Some(*hi), |o| o.is_le()),
                )
            }
            BoolExpr::StrEq(s) => eq3(r.s.as_deref(), *s),
            BoolExpr::Unknown => None,
        }
    }
}

fn gen_int(rng: &mut Rng, depth: u32) -> IntExpr {
    let leaf = depth == 0 || rng.pct(45);
    if leaf {
        return match rng.below(5) {
            0 => IntExpr::K,
            1 | 2 => IntExpr::V,
            3 => IntExpr::Lit(rng.range(-3, 12)),
            _ => {
                if rng.pct(50) {
                    IntExpr::Null
                } else {
                    IntExpr::Lit(rng.range(0, 2))
                }
            }
        };
    }
    match rng.below(4) {
        0 => IntExpr::Coalesce(
            Box::new(gen_int(rng, depth - 1)),
            Box::new(gen_int(rng, depth - 1)),
        ),
        1 => IntExpr::NullIf(
            Box::new(gen_int(rng, depth - 1)),
            Box::new(gen_int(rng, depth - 1)),
        ),
        2 => IntExpr::Case(
            Box::new(gen_bool(rng, depth - 1)),
            Box::new(gen_int(rng, depth - 1)),
            Box::new(gen_int(rng, depth - 1)),
        ),
        _ => IntExpr::VPlus(rng.range(-5, 5)),
    }
}

fn gen_bool(rng: &mut Rng, depth: u32) -> BoolExpr {
    let leaf = depth == 0 || rng.pct(35);
    if leaf {
        return match rng.below(8) {
            0..=2 => BoolExpr::Cmp(
                rng.pick(&["=", "<>", "<", "<=", ">", ">="]),
                gen_int(rng, 1),
                gen_int(rng, 1),
            ),
            3 => BoolExpr::IsNull(gen_int(rng, 1), rng.pct(50)),
            4 => BoolExpr::Distinct(gen_int(rng, 1), gen_int(rng, 1), rng.pct(50)),
            5 => {
                let mut list: Vec<Option<i64>> = (0..1 + rng.below(3))
                    .map(|_| Some(rng.range(-3, 10)))
                    .collect();
                if rng.pct(40) {
                    list.push(None);
                }
                BoolExpr::In(gen_int(rng, 1), list, rng.pct(50))
            }
            6 => {
                let lo = rng.range(-10, 5);
                BoolExpr::Between(gen_int(rng, 1), lo, lo + rng.range(0, 12))
            }
            _ => {
                if rng.pct(15) {
                    BoolExpr::Unknown
                } else {
                    BoolExpr::StrEq(rng.pick(&[None, Some(""), Some("a"), Some("ü")]))
                }
            }
        };
    }
    match rng.below(3) {
        0 => BoolExpr::And(
            Box::new(gen_bool(rng, depth - 1)),
            Box::new(gen_bool(rng, depth - 1)),
        ),
        1 => BoolExpr::Or(
            Box::new(gen_bool(rng, depth - 1)),
            Box::new(gen_bool(rng, depth - 1)),
        ),
        _ => BoolExpr::Not(Box::new(gen_bool(rng, depth - 1))),
    }
}

fn random_predicate_cases(db: &Db, seed: u64, n: usize) -> Vec<Case> {
    let mut rng = Rng(seed);
    let mut cases = Vec::new();
    for c in 0..n {
        let p = gen_bool(&mut rng, 3);
        let sql = p.sql();
        let values: Vec<Option<bool>> = db.t.iter().map(|r| p.eval(r)).collect();
        cases.push(case(
            format!("random predicate {c} projected"),
            format!("SELECT id, {sql} FROM t"),
            db.t.iter()
                .zip(&values)
                .map(|(r, v)| vec![i(r.id), ob(*v)])
                .collect(),
        ));
        cases.push(case(
            format!("random predicate {c} three-way partition"),
            format!(
                "SELECT COUNT(*) FILTER (WHERE {sql}), COUNT(*) FILTER (WHERE NOT {sql}), \
                 COUNT(*) FILTER (WHERE ({sql}) IS NULL), SUM(v) FILTER (WHERE {sql}) FROM t"
            ),
            vec![vec![
                i(values.iter().filter(|v| **v == Some(true)).count() as i64),
                i(values.iter().filter(|v| **v == Some(false)).count() as i64),
                i(values.iter().filter(|v| v.is_none()).count() as i64),
                oi(sum(db
                    .t
                    .iter()
                    .zip(&values)
                    .filter(|(_, v)| **v == Some(true))
                    .map(|(r, _)| r.v))),
            ]],
        ));
        cases.push(case(
            format!("random predicate {c} filtered join"),
            format!("SELECT t.id, u.uid FROM t JOIN u ON t.k = u.k WHERE {sql}"),
            join(&db.t, &db.u, JoinKind::Inner, |a, b| eq3(a.k, b.k))
                .into_iter()
                .filter(|(l, _)| p.eval(l.unwrap()) == Some(true))
                .map(|(l, r)| vec![i(l.unwrap().id), i(r.unwrap().uid)])
                .collect(),
        ));
    }
    cases
}

// ---------------------------------------------------------------------------------------------
// Runner
// ---------------------------------------------------------------------------------------------

fn configs() -> Vec<(&'static str, ExecutionConfig, usize)> {
    vec![
        (
            "1 driver",
            ExecutionConfig::default().with_num_drivers(1),
            1024,
        ),
        (
            "4 drivers, tiny batches",
            ExecutionConfig::default()
                .with_num_drivers(4)
                .with_batch_size(7)
                .with_morsel_size(16),
            5,
        ),
    ]
}

/// Column types and typed rows of a successful query.
type Output = (Vec<DataType>, Vec<Vec<V>>);

fn run(sql: &str, db: &Arc<Database>) -> Result<Output, String> {
    let stream = db.query(sql, &[]).map_err(|e| format!("{e:?}"))?;
    let schema = Arc::new(stream.schema().clone());
    let types = schema.fields.iter().map(|f| f.data_type.clone()).collect();
    let (batches, _) = stream
        .collect_with_profile()
        .map_err(|e| format!("{e:?}"))?;
    let combined = RowVector::concat(schema, &batches).map_err(|e| format!("{e:?}"))?;
    let rows = (0..combined.num_rows)
        .map(|r| combined.get_row(r).iter().map(from_scalar).collect())
        .collect();
    Ok((types, rows))
}

fn preview(rows: &[Vec<V>]) -> String {
    let shown: Vec<String> = rows.iter().take(12).map(|r| format!("{r:?}")).collect();
    format!(
        "{} rows: {}{}",
        rows.len(),
        shown.join(" "),
        if rows.len() > 12 { " ..." } else { "" }
    )
}

fn first_difference(actual: &[Vec<V>], expected: &[Vec<V>]) -> String {
    for (n, (a, e)) in actual.iter().zip(expected).enumerate() {
        if !rows_eq(std::slice::from_ref(a), std::slice::from_ref(e)) {
            return format!("first difference at row {n}: actual {a:?}, expected {e:?}");
        }
    }
    format!(
        "row counts differ: actual {}, expected {}",
        actual.len(),
        expected.len()
    )
}

/// Runs one case and describes how it disagrees with the reference evaluator, if it does.
fn evaluate(case: &Case, db: &Arc<Database>) -> Option<String> {
    let difference = |actual: &[Vec<V>], expected: &[Vec<V>]| {
        (!rows_eq(actual, expected)).then(|| {
            format!(
                "{}\n  actual   {}\n  expected {}",
                first_difference(actual, expected),
                preview(actual),
                preview(expected)
            )
        })
    };
    match (&case.expect, run(&case.sql, db)) {
        (Expect::Error(text), Err(message)) => {
            (!message.contains(text)).then(|| format!("unexpected error: {message}"))
        }
        (Expect::Error(_), Ok((_, rows))) => {
            Some(format!("expected an error, got {}", preview(&rows)))
        }
        (_, Err(message)) => Some(format!("error: {message}")),
        (Expect::Rows(expected), Ok((types, mut actual))) => {
            let mut expected = expected.clone();
            actual.sort_by(|a, b| row_cmp(a, b));
            expected.sort_by(|a, b| row_cmp(a, b));
            column_type_mismatches(&types, &expected).or_else(|| difference(&actual, &expected))
        }
        (Expect::Ordered(expected), Ok((types, actual))) => {
            column_type_mismatches(&types, expected).or_else(|| difference(&actual, expected))
        }
    }
}

fn database(data: &Db, config: ExecutionConfig, chunk: usize) -> Arc<Database> {
    let mut ctx = SessionContext::with_config(config);
    register(&mut ctx, data, chunk);
    Database::from_context(ctx)
}

fn check_cases(suite: &str, build: impl Fn(&Db) -> Vec<Case>) {
    let mut failures = Vec::new();
    let mut checked = 0;
    for seed in [7_u64, 0x00C0_FFEE] {
        let data = build_db(seed);
        let cases = build(&data);
        assert!(!cases.is_empty());
        for (label, config, chunk) in configs() {
            let db = database(&data, config, chunk);
            for case in &cases {
                checked += 1;
                if let Some(problem) = evaluate(case, &db) {
                    failures.push(format!(
                        "[{suite} / seed {seed:#x} / {label}] {}\n  {}\n  {problem}",
                        case.name, case.sql
                    ));
                }
            }
        }
    }
    eprintln!(
        "{suite}: {checked} query executions, {} mismatches",
        failures.len()
    );
    assert!(
        failures.is_empty(),
        "{} of {checked} executions disagree with the reference evaluator:\n\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn null_nan_and_three_valued_logic() {
    check_cases("null/nan", null_and_nan_cases);
}

#[test]
fn correlated_and_nested_subqueries() {
    check_cases("subqueries", subquery_cases);
}

#[test]
fn windows_rollups_and_grouping_sets() {
    check_cases("windows/grouping", window_and_grouping_cases);
}

#[test]
fn outer_semi_anti_and_non_equi_joins() {
    check_cases("joins", join_cases);
}

#[test]
fn seeded_random_three_valued_predicates() {
    check_cases("random predicates", |db| {
        random_predicate_cases(db, 0x5EED_2026, 40)
    });
}

#[test]
fn reference_evaluator_self_checks() {
    // Guard the oracle's own semantics so a wrong helper cannot mask an engine bug.
    assert_eq!(in3(None, &[]), Some(false));
    assert_eq!(not_in3(None, &[]), Some(true));
    assert_eq!(not_in3(Some(1), &[Some(2), None]), None);
    assert_eq!(not_in3(Some(2), &[Some(2), None]), Some(false));
    assert_eq!(quantified(Some(5), &[Some(1), None], gt, true), None);
    assert_eq!(quantified(Some(0), &[Some(1), None], gt, true), Some(false));
    assert_eq!(quantified(None, &[], gt, true), Some(true));
    assert_eq!(quantified(Some(1), &[None, Some(1)], eq, false), Some(true));
    assert_eq!(and3(None, Some(false)), Some(false));
    assert_eq!(or3(None, Some(true)), Some(true));
    assert_eq!(fcmp(f64::NAN, f64::INFINITY), Ordering::Greater);
    assert_eq!(fcmp(-0.0, 0.0), Ordering::Equal);
    assert_eq!(fkey(-0.0), fkey(0.0));
    // Values compare by type and exact value: decimals by coefficient, precision and scale,
    // and floats bit for bit apart from NaN payloads and the sign of zero.
    assert!(value_eq(&V::D(150, 10, 2), &V::D(150, 10, 2)));
    assert!(!value_eq(&V::D(150, 10, 2), &V::D(15, 10, 1)));
    assert!(!value_eq(&V::D(150, 10, 2), &V::D(150, 11, 2)));
    assert!(!value_eq(&V::I(3), &V::D(300, 10, 2)));
    assert!(!value_eq(&V::F(1.5), &V::D(150, 10, 2)));
    assert!(!value_eq(&V::F(3.0), &V::I(3)));
    assert!(!value_eq(&V::N, &V::I(0)));
    assert!(value_eq(&V::N, &V::Z(DataType::Int64)));
    assert!(value_eq(&V::F(f64::NAN), &V::F(-f64::NAN)));
    assert!(value_eq(&V::F(-0.0), &V::F(0.0)));
    let next = f64::from_bits(0.1f64.to_bits() + 1);
    assert!(!value_eq(&V::F(0.1), &V::F(next)), "one ULP apart");
    assert!(!value_eq(&V::I(i64::MAX), &V::I(i64::MAX - 1)));
    assert!(!value_eq(
        &V::Other("Int32(1)".into()),
        &V::Other("Int32(1)".into())
    ));
    assert_eq!(
        column_type_mismatches(&[DataType::Int32], &[vec![i(1)]]).as_deref(),
        Some("column 0 type: actual Int32, expected Int64")
    );
    assert_eq!(-7 / 2, -3, "DIV truncates toward zero");
    assert_eq!(-7 % 2, -1);
    let db = build_db(7);
    assert!(db.t.iter().any(|r| r.f.is_some_and(f64::is_nan)));
    assert!(
        db.t.iter().filter(|r| r.k == Some(1)).count() > 10,
        "skewed key"
    );
    assert!(db.u.iter().any(|r| r.k.is_none()));
}

#[test]
fn harness_reports_wrong_rows_order_and_errors() {
    // A comparison that cannot fail would make every other test vacuous.
    let data = build_db(7);
    let (_, config, chunk) = configs().remove(1);
    let db = database(&data, config, chunk);
    let ids: Vec<Vec<V>> = data.t.iter().map(|r| vec![i(r.id)]).collect();
    assert!(evaluate(&case("ok", "SELECT id FROM t", ids.clone()), &db).is_none());
    let mut missing = ids.clone();
    missing.pop();
    assert!(evaluate(&case("missing row", "SELECT id FROM t", missing), &db).is_some());
    let mut duplicated = ids.clone();
    duplicated.push(ids[0].clone());
    assert!(evaluate(&case("extra row", "SELECT id FROM t", duplicated), &db).is_some());
    let mut reversed = ids.clone();
    reversed.reverse();
    assert!(
        evaluate(
            &ordered("order", "SELECT id FROM t ORDER BY id", reversed),
            &db
        )
        .is_some()
    );
    assert!(evaluate(&ordered("order", "SELECT id FROM t ORDER BY id", ids), &db).is_none());
    let nulls: Vec<Vec<V>> = data.t.iter().map(|r| vec![oi(r.k)]).collect();
    let zeros: Vec<Vec<V>> = data.t.iter().map(|r| vec![i(r.k.unwrap_or(0))]).collect();
    assert!(evaluate(&case("null", "SELECT k FROM t", nulls), &db).is_none());
    assert!(evaluate(&case("null vs zero", "SELECT k FROM t", zeros), &db).is_some());
    assert!(evaluate(&failing("error", "SELECT 1 DIV 0", ""), &db).is_none());
    assert!(evaluate(&failing("no error", "SELECT 1", ""), &db).is_some());
}
