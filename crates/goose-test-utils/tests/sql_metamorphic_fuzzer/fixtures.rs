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

//! Mixed Parquet-backed and in-memory fixture tables with `NOT NULL` columns, unique/primary
//! keys, wide `Decimal` types, `Date32`/`TimestampMicros`, and nested `Variant` JSON values.

use std::fmt::Write as _;
use std::path::Path;
use std::path::PathBuf;

use goose_dataframe::SessionContext;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantBuilder;
use goose_ir::VariantValue;
use goose_ir::format_date32;
use goose_ir::format_timestamp_micros;
use goose_ir::parse_date32;
use goose_ir::variant::parse_json_into;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::row_batch;

/// Storage backing for a fixture table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableBacking {
    /// Multi-row-group Parquet file (`row_group_size = 2`) exercising scan pushdown, Parquet
    /// `NOT NULL` schema metadata, row-group statistics, and Variant decoding.
    Parquet,
    /// In-memory `RowVector` chunks (`chunks(2)`) enabling mixed Parquet-to-Memory joins.
    Memory,
}

#[derive(Debug, Clone)]
pub struct TableFixture {
    pub name: &'static str,
    pub backing: TableBacking,
    pub schema: Schema,
    pub rows: Vec<Vec<ScalarValue>>,
}

/// Prepared on-disk Parquet files + in-memory definitions shared across worker threads.
pub struct FixtureSet {
    _dir: TestDir,
    pub tables: Vec<TableFixture>,
    parquet_paths: Vec<Option<PathBuf>>,
}

impl FixtureSet {
    pub fn build() -> Self {
        let dir = TestDir::new("sql_metamorphic_fuzzer");
        let tables = default_table_fixtures();
        let mut parquet_paths = Vec::with_capacity(tables.len());
        for table in &tables {
            if table.backing == TableBacking::Parquet {
                let path = dir.path().join(format!("{}.parquet", table.name));
                write_table_parquet(&path, &table.schema, &table.rows);
                parquet_paths.push(Some(path));
            } else {
                parquet_paths.push(None);
            }
        }
        Self {
            _dir: dir,
            tables,
            parquet_paths,
        }
    }

    pub fn register_into(&self, ctx: &mut SessionContext) {
        for (table, pq_path) in self.tables.iter().zip(&self.parquet_paths) {
            if let Some(path) = pq_path {
                ctx.register_parquet(table.name, vec![path.clone()])
                    .unwrap_or_else(|e| panic!("register_parquet({}) failed: {e}", table.name));
            } else {
                register_memory_rows(ctx, table.name, &table.schema, &table.rows);
            }
        }
    }
}

/// Registers an arbitrary subset of table rows (used by the counterexample shrinker) while
/// preserving Parquet vs Memory backing and `NOT NULL` schema metadata.
pub fn register_tables_in_dir(ctx: &mut SessionContext, dir: &Path, tables: &[TableFixture]) {
    for table in tables {
        match table.backing {
            TableBacking::Parquet => {
                let path = dir.join(format!("{}.parquet", table.name));
                write_table_parquet(&path, &table.schema, &table.rows);
                ctx.register_parquet(table.name, vec![path])
                    .unwrap_or_else(|e| panic!("register_parquet({}) failed: {e}", table.name));
            }
            TableBacking::Memory => {
                register_memory_rows(ctx, table.name, &table.schema, &table.rows);
            }
        }
    }
}

fn make_batches(schema: &Schema, rows: &[Vec<ScalarValue>]) -> Vec<goose_vector::RowVector> {
    let make = |chunk: &[Vec<ScalarValue>]| {
        let cols: Vec<Vec<ScalarValue>> = (0..schema.len())
            .map(|c| chunk.iter().map(|r| r[c].clone()).collect())
            .collect();
        row_batch(schema, &cols)
    };
    if rows.is_empty() {
        vec![make(&[])]
    } else {
        rows.chunks(2).map(make).collect()
    }
}

fn register_memory_rows(
    ctx: &mut SessionContext,
    name: &str,
    schema: &Schema,
    rows: &[Vec<ScalarValue>],
) {
    ctx.register_memory(name, schema.clone(), make_batches(schema, rows));
}

fn write_table_parquet(path: &Path, schema: &Schema, rows: &[Vec<ScalarValue>]) {
    let batches = if rows.is_empty() {
        Vec::new()
    } else {
        make_batches(schema, rows)
    };
    write_parquet_file(path, schema, &batches, 2)
        .unwrap_or_else(|e| panic!("write_parquet_file({}) failed: {e}", path.display()));
}

/// Rich 16-column schema mixing `NOT NULL` and nullable columns, unique/primary keys,
/// `Decimal(10,2)` / `Decimal(18,4)` / `Decimal(38,6)`, `Date32` / `TimestampMicros`, and
/// nested JSON `Variant`.
pub fn fixture_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("nn_k", DataType::Int64, false),
        Field::new("uk", DataType::Int64, false),
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("nn_s", DataType::Utf8, false),
        Field::new("b", DataType::Boolean, true),
        Field::new("nn_b", DataType::Boolean, false),
        Field::new("d10", DataType::Decimal(10, 2), true),
        Field::new("d18", DataType::Decimal(18, 4), false),
        Field::new("d38", DataType::Decimal(38, 6), true),
        Field::new("dt", DataType::Date32, false),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("j", DataType::Variant, true),
    ])
}

fn int(v: Option<i64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
}

fn flt(v: Option<f64>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64)
}

fn txt(v: Option<&str>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Utf8), |s| {
        ScalarValue::Utf8(s.to_owned())
    })
}

fn bl(v: Option<bool>) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean)
}

fn dec(v: Option<i128>, p: u8, s: i8) -> ScalarValue {
    v.map_or(ScalarValue::Null(DataType::Decimal(p, s)), |c| {
        ScalarValue::Decimal128(c, p, s)
    })
}

fn dt(iso: &str) -> ScalarValue {
    ScalarValue::Date32(parse_date32(iso).expect("valid fixture date"))
}

fn ts_micros(days_from_2024: Option<i64>, secs_offset: i64) -> ScalarValue {
    // 2024-01-01T00:00:00Z in microseconds since Unix epoch.
    const BASE_2024_MICROS: i64 = 1_704_067_200_000_000;
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    days_from_2024.map_or(ScalarValue::Null(DataType::TimestampMicros), |d| {
        ScalarValue::TimestampMicros(
            BASE_2024_MICROS + d * MICROS_PER_DAY + secs_offset * 1_000_000,
        )
    })
}

fn parse_variant(json: &str) -> VariantValue {
    let mut builder = VariantBuilder::new();
    parse_json_into(json, &mut builder).expect("valid fixture JSON");
    builder.finish().expect("valid variant")
}

fn var(json: Option<&str>) -> ScalarValue {
    json.map_or(ScalarValue::Null(DataType::Variant), |s| {
        ScalarValue::Variant(parse_variant(s))
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "positional helper matches the 16-column fixture schema"
)]
fn make_row(
    id: i64,
    nn_k: i64,
    uk: i64,
    k: Option<i64>,
    v: Option<i64>,
    f: Option<f64>,
    s: Option<&str>,
    nn_s: &str,
    b: Option<bool>,
    nn_b: bool,
    d10: Option<i128>,
    d18: i128,
    d38: Option<i128>,
    date: &str,
    ts_day: Option<(i64, i64)>,
    json: Option<&str>,
) -> Vec<ScalarValue> {
    vec![
        int(Some(id)),
        int(Some(nn_k)),
        int(Some(uk)),
        int(k),
        int(v),
        flt(f),
        txt(s),
        txt(Some(nn_s)),
        bl(b),
        bl(Some(nn_b)),
        dec(d10, 10, 2),
        dec(Some(d18), 18, 4),
        dec(d38, 38, 6),
        dt(date),
        ts_micros(ts_day.map(|(d, _)| d), ts_day.map_or(0, |(_, sec)| sec)),
        var(json),
    ]
}

pub fn default_table_fixtures() -> Vec<TableFixture> {
    let schema = fixture_schema();
    // `t0` (Parquet): 8 rows with adversarial NULLs, 0, -1, -0.0, +0.0, NaN, +/-Inf, wide
    // decimals, strictly increasing dates/timestamps (for deterministic ASOF joins), and nested
    // Variant JSON objects/arrays including JSON null and SQL NULL.
    let t0_rows = vec![
        make_row(
            1,
            1,
            1,
            Some(1),
            Some(10),
            Some(1.5),
            Some("1"),
            "1",
            Some(true),
            true,
            Some(1_250),
            1_000_000,
            Some(1_000_000_000_000_123_456),
            "2024-01-01",
            Some((0, 10)),
            Some(r#"{"k":1,"tag":"a","arr":[1,2],"nested":{"x":10}}"#),
        ),
        make_row(
            2,
            1,
            2,
            Some(1),
            Some(0),
            Some(-0.0),
            Some("0"),
            "0",
            Some(false),
            false,
            Some(0),
            0,
            Some(0),
            "2024-01-02",
            Some((1, 20)),
            Some(r#"{"k":0,"tag":"0","arr":[0,5],"nested":{"x":0}}"#),
        ),
        make_row(
            3,
            2,
            3,
            Some(2),
            Some(-5),
            Some(0.0),
            Some("a"),
            "a",
            None,
            true,
            Some(-525),
            -501_250,
            Some(-1_000_000_000_000_123_456),
            "2024-01-03",
            Some((2, 30)),
            Some(r#"{"k":null,"tag":"b","arr":[null,3],"nested":{"x":null}}"#),
        ),
        make_row(
            4,
            0,
            4,
            None,
            Some(20),
            Some(f64::NAN),
            Some("b"),
            "b",
            Some(true),
            false,
            None,
            250_000,
            None,
            "2024-01-04",
            None,
            Some(r#"{"tag":"a","arr":[],"nested":{}}"#),
        ),
        make_row(
            5,
            3,
            5,
            Some(3),
            None,
            None,
            None,
            "1",
            Some(false),
            true,
            Some(1_000),
            12_345_678_901_234,
            Some(42_500_000),
            "2024-01-05",
            Some((4, 50)),
            None,
        ),
        make_row(
            6,
            2,
            6,
            Some(2),
            Some(10),
            Some(f64::INFINITY),
            Some(""),
            "",
            Some(true),
            false,
            Some(-1),
            150_000,
            Some(999_999_999_999_000_001),
            "2024-01-06",
            Some((5, 60)),
            Some("null"),
        ),
        make_row(
            7,
            -1,
            7,
            Some(-1),
            Some(-1),
            Some(f64::NEG_INFINITY),
            Some("1"),
            "a",
            None,
            true,
            Some(999_999),
            -10_000,
            Some(-500_000),
            "2024-01-07",
            Some((6, 70)),
            Some(r#"{"k":2,"tag":"1","arr":[2,4],"nested":{"x":-5}}"#),
        ),
        make_row(
            8,
            0,
            8,
            Some(0),
            Some(5),
            Some(2.5),
            Some("0"),
            "0",
            Some(false),
            false,
            Some(150),
            50_000,
            Some(1_000_000),
            "2024-01-08",
            Some((7, 80)),
            Some(r#"{"k":3,"tag":"b","arr":[7],"nested":{"x":20}}"#),
        ),
    ];

    // `t1` (Parquet): 6 rows with overlapping `nn_k`, `uk`, `k`, decimals, dates, and Variants.
    let t1_rows = vec![
        make_row(
            10,
            1,
            1,
            Some(1),
            Some(100),
            Some(1.5),
            Some("1"),
            "1",
            Some(true),
            true,
            Some(1_250),
            1_000_000,
            Some(1_000_000_000_000_123_456),
            "2024-01-01",
            Some((0, 5)),
            Some(r#"{"k":1,"tag":"a","arr":[10,20],"nested":{"x":10}}"#),
        ),
        make_row(
            11,
            1,
            2,
            Some(1),
            None,
            Some(f64::NAN),
            Some("a"),
            "a",
            None,
            false,
            None,
            250_000,
            Some(0),
            "2024-01-03",
            Some((2, 15)),
            Some(r#"{"k":null,"tag":"a","arr":[null],"nested":{"x":5}}"#),
        ),
        make_row(
            12,
            2,
            3,
            Some(2),
            Some(0),
            Some(-0.0),
            None,
            "0",
            Some(false),
            true,
            Some(0),
            -501_250,
            None,
            "2024-01-04",
            Some((3, 25)),
            None,
        ),
        make_row(
            13,
            0,
            4,
            None,
            Some(7),
            Some(0.0),
            Some("0"),
            "b",
            Some(true),
            false,
            Some(150),
            0,
            Some(42_500_000),
            "2024-01-05",
            None,
            Some(r#"{"k":2,"tag":"b","arr":[1],"nested":{"x":-1}}"#),
        ),
        make_row(
            14,
            5,
            5,
            Some(5),
            Some(-5),
            None,
            Some("b"),
            "b",
            Some(false),
            true,
            Some(-525),
            50_000,
            Some(-1_000_000_000_000_123_456),
            "2024-01-06",
            Some((5, 35)),
            Some(r#"{"tag":"0","arr":[]}"#),
        ),
        make_row(
            15,
            3,
            6,
            Some(3),
            Some(30),
            Some(-1.5),
            Some(""),
            "",
            Some(true),
            false,
            Some(1_000),
            150_000,
            Some(1_000_000),
            "2024-01-08",
            Some((7, 45)),
            Some(r#"{"k":3,"tag":"1","arr":[3,6],"nested":{"x":30}}"#),
        ),
    ];

    // `t2` (Memory): 4 rows ensuring mixed Parquet-to-Memory joins and skewed keys.
    let t2_rows = vec![
        make_row(
            20,
            1,
            2,
            Some(1),
            Some(-1),
            Some(0.0),
            Some("a"),
            "a",
            Some(true),
            true,
            Some(1_250),
            1_000_000,
            Some(42_500_000),
            "2024-01-02",
            Some((1, 10)),
            Some(r#"{"k":1,"tag":"a","arr":[1],"nested":{"x":10}}"#),
        ),
        make_row(
            21,
            2,
            3,
            Some(2),
            Some(10),
            Some(2.5),
            Some("1"),
            "1",
            Some(false),
            false,
            Some(0),
            0,
            Some(0),
            "2024-01-04",
            Some((3, 20)),
            Some(r#"{"k":2,"tag":"b","arr":[2,3],"nested":{"x":0}}"#),
        ),
        make_row(
            22,
            0,
            4,
            None,
            None,
            Some(f64::NAN),
            None,
            "0",
            None,
            true,
            None,
            -10_000,
            None,
            "2024-01-06",
            None,
            None,
        ),
        make_row(
            23,
            3,
            5,
            Some(3),
            Some(0),
            Some(-0.0),
            Some("0"),
            "b",
            Some(true),
            false,
            Some(150),
            150_000,
            Some(-500_000),
            "2024-01-07",
            Some((6, 30)),
            Some(r#"{"k":null,"tag":"0","arr":[null],"nested":{"x":null}}"#),
        ),
    ];

    // `t3` (Parquet): 2-row corner-case table (negative & zero keys, single row group).
    let t3_rows = vec![
        make_row(
            30,
            0,
            1,
            Some(0),
            Some(0),
            Some(-0.0),
            Some("0"),
            "0",
            Some(false),
            false,
            Some(0),
            0,
            Some(0),
            "2024-01-01",
            Some((0, 0)),
            Some(r#"{"k":0,"tag":"0","arr":[0],"nested":{"x":0}}"#),
        ),
        make_row(
            31,
            -1,
            7,
            Some(-1),
            Some(5),
            Some(1.5),
            Some("b"),
            "b",
            Some(true),
            true,
            Some(-1),
            -10_000,
            Some(-500_000),
            "2024-01-05",
            Some((4, 40)),
            Some(r#"{"k":1,"tag":"b","arr":[5],"nested":{"x":5}}"#),
        ),
    ];

    // `t_empty` (Parquet): 0-row Parquet table exercising empty-relation elimination and outer-join
    // null padding with `NOT NULL` schema columns.
    let t_empty_rows = Vec::new();

    vec![
        TableFixture {
            name: "t0",
            backing: TableBacking::Parquet,
            schema: schema.clone(),
            rows: t0_rows,
        },
        TableFixture {
            name: "t1",
            backing: TableBacking::Parquet,
            schema: schema.clone(),
            rows: t1_rows,
        },
        TableFixture {
            name: "t2",
            backing: TableBacking::Memory,
            schema: schema.clone(),
            rows: t2_rows,
        },
        TableFixture {
            name: "t3",
            backing: TableBacking::Parquet,
            schema: schema.clone(),
            rows: t3_rows,
        },
        TableFixture {
            name: "t_empty",
            backing: TableBacking::Parquet,
            schema,
            rows: t_empty_rows,
        },
    ]
}

fn sql_type_name(dt: &DataType) -> String {
    match dt {
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::Float64 => "DOUBLE".to_owned(),
        DataType::Utf8 => "VARCHAR".to_owned(),
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Decimal(p, s) => format!("DECIMAL({p}, {s})"),
        DataType::Date32 => "DATE".to_owned(),
        DataType::TimestampMicros => "TIMESTAMP".to_owned(),
        DataType::Variant => "VARIANT".to_owned(),
        other => format!("{other}"),
    }
}

fn format_sql_string(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub fn format_scalar_sql_literal(value: &ScalarValue) -> String {
    match value {
        ScalarValue::Null(_) => "NULL".to_owned(),
        ScalarValue::Int64(v) => v.to_string(),
        ScalarValue::Boolean(v) => if *v { "TRUE" } else { "FALSE" }.to_owned(),
        ScalarValue::Utf8(s) => format_sql_string(s),
        ScalarValue::Float64(v) => {
            if v.is_nan() {
                "CAST('NaN' AS DOUBLE)".to_owned()
            } else if v.is_infinite() {
                if v.is_sign_positive() {
                    "CAST('Infinity' AS DOUBLE)".to_owned()
                } else {
                    "CAST('-Infinity' AS DOUBLE)".to_owned()
                }
            } else if *v == 0.0 && v.is_sign_negative() {
                "CAST('-0.0' AS DOUBLE)".to_owned()
            } else {
                format!("{v:?}")
            }
        }
        ScalarValue::Decimal128(_, p, s) => format!("CAST('{value}' AS DECIMAL({p}, {s}))"),
        ScalarValue::Date32(days) => format!("DATE '{}'", format_date32(*days)),
        ScalarValue::TimestampMicros(micros) => {
            format!("TIMESTAMP '{}'", format_timestamp_micros(*micros))
        }
        ScalarValue::Variant(_) => format!("PARSE_JSON({})", format_sql_string(&value.to_string())),
        other => other.to_string(),
    }
}

/// Emits standalone reproducible `CREATE TEMP TABLE` DDL (preserving `NOT NULL` and exact column
/// types) followed by `INSERT INTO` rows for a fixture table.
pub fn emit_table_ddl_and_inserts(table: &TableFixture) -> String {
    let mut out = String::new();
    let backing_note = match table.backing {
        TableBacking::Parquet => "Parquet (row_group_size=2)",
        TableBacking::Memory => "Memory (chunk_size=2)",
    };
    let _ = writeln!(out, "-- Table `{}` [{backing_note}]", table.name);
    let cols: Vec<String> = table
        .schema
        .fields
        .iter()
        .map(|f| {
            let nn = if f.nullable { "" } else { " NOT NULL" };
            format!("{} {}{nn}", f.name, sql_type_name(&f.data_type))
        })
        .collect();
    let _ = writeln!(
        out,
        "CREATE TEMP TABLE {} (\n    {}\n);",
        table.name,
        cols.join(",\n    ")
    );
    if !table.rows.is_empty() {
        let _ = writeln!(out, "INSERT INTO {} VALUES", table.name);
        for (i, row) in table.rows.iter().enumerate() {
            let vals: Vec<String> = row.iter().map(format_scalar_sql_literal).collect();
            let sep = if i + 1 == table.rows.len() { ";" } else { "," };
            let _ = writeln!(out, "    ({}){sep}", vals.join(", "));
        }
    }
    out
}
