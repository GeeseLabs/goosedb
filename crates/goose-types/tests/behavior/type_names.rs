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

use goose_types::DataType;

#[test]
fn sql_type_names_ignore_case_and_spacing() {
    let cases = [
        (DataType::Boolean, vec!["BOOLEAN", "bool"]),
        (DataType::Int8, vec!["TINYINT", "int1", "TinyInt(3)"]),
        (DataType::Int16, vec!["SMALLINT", "INT2", "INT16"]),
        (
            DataType::Int32,
            vec!["INT", "integer", "INT4", "INT32", "INT(11)"],
        ),
        (DataType::Int64, vec!["BIGINT", "INT8", "INT64", " bigint "]),
        (
            DataType::UInt8,
            vec!["TINYINT UNSIGNED", "UTINYINT", "UINT8"],
        ),
        (
            DataType::UInt16,
            vec!["SMALLINT UNSIGNED", "USMALLINT", "UINT16"],
        ),
        (
            DataType::UInt32,
            vec![
                "INT UNSIGNED",
                "integer  unsigned",
                "INT(10) UNSIGNED",
                "UINTEGER",
                "UINT32",
            ],
        ),
        (
            DataType::UInt64,
            vec!["BIGINT UNSIGNED", "UBIGINT", "UINT64"],
        ),
        (
            DataType::Float32,
            vec!["REAL", "FLOAT4", "FLOAT32", "FLOAT(1)", "FLOAT(24)"],
        ),
        (
            DataType::Float64,
            vec![
                "FLOAT",
                "DOUBLE",
                "double\tprecision",
                "FLOAT8",
                "FLOAT64",
                "FLOAT(25)",
                "FLOAT(53)",
            ],
        ),
        (DataType::Decimal(38, 0), vec!["DECIMAL", "NUMERIC", "dec"]),
        (DataType::Decimal(10, 0), vec!["DECIMAL(10)"]),
        (
            DataType::Decimal(10, 2),
            vec!["DECIMAL(10,2)", "numeric ( 10 , 2 )"],
        ),
        (
            DataType::Utf8,
            vec![
                "VARCHAR",
                "VARCHAR(255)",
                "CHAR(1)",
                "character varying(7)",
                "TEXT",
                "STRING",
            ],
        ),
        (
            DataType::Binary,
            vec!["BINARY", "BINARY(16)", "VARBINARY", "BYTEA", "BLOB"],
        ),
        (DataType::Date32, vec!["DATE"]),
        (
            DataType::TimestampMicros,
            vec![
                "TIMESTAMP",
                "TIMESTAMP(6)",
                "TIMESTAMPTZ",
                "TIMESTAMP WITH TIME ZONE",
                "timestamp(6) without time zone",
            ],
        ),
        (DataType::Variant, vec!["VARIANT", "JSON", "JSONB"]),
    ];
    for (expected, names) in cases {
        for name in names {
            assert_eq!(DataType::parse_sql_type(name).unwrap(), expected, "{name}");
        }
    }
}

#[test]
fn malformed_sql_type_names_are_rejected() {
    for name in [
        "",
        "   ",
        "FOO",
        "INT INT",
        "UNSIGNED",
        "DATE UNSIGNED",
        "DOUBLE UNSIGNED",
        "INT8 UNSIGNED",
        "INT32 UNSIGNED",
        "INT1(3)",
        "TEXT(10)",
        "STRING(10)",
        "NULL",
        "DATE(3)",
        "BOOLEAN(1)",
        "INT(1,2)",
        "INT(",
        "INT)",
        "INT()",
        "INT(x)",
        "INT(-1)",
        "DECIMAL(39)",
        "DECIMAL(0)",
        "DECIMAL(10,11)",
        "DECIMAL(10,-1)",
        "DECIMAL(10,)",
        "DECIMAL(,2)",
        "DECIMAL(1,2,3)",
        "DECIMAL(99999999999999999999)",
        "DECIMAL(10,2) x",
        "FLOAT(0)",
        "FLOAT(54)",
        "TIMESTAMP(3)",
        "TIMESTAMP(9)",
        "DATE WITH TIME ZONE",
        "TIME ZONE",
        "TIMESTAMP WITH ZONE",
        "\u{ff29}NT",
    ] {
        assert!(DataType::parse_sql_type(name).is_err(), "{name}");
    }
}

#[test]
fn canonical_names_round_trip_for_every_type() {
    let decimals = (1..=38u8).flat_map(|precision| {
        (0..=precision as i8).map(move |scale| DataType::Decimal(precision, scale))
    });
    let scalars = [
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Utf8,
        DataType::Binary,
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Variant,
        DataType::Null,
    ];
    for data_type in scalars.into_iter().chain(decimals) {
        let name = data_type.to_string();
        assert_eq!(
            DataType::parse_canonical(&name).unwrap(),
            data_type,
            "{name}"
        );
    }
    // Only the exact text is canonical, so each type has one name.
    for name in [
        "",
        "int64",
        "INT64",
        " Int64",
        "BIGINT",
        "Decimal",
        "Decimal(10)",
        "Decimal(10, 2)",
        "Decimal(010,2)",
        "Decimal(+10,2)",
        "Decimal(10,+2)",
        "Decimal(10,2",
        "Decimal(39,0)",
        "Decimal(5,6)",
        "Decimal(0,0)",
        "Decimal(10,2)x",
    ] {
        assert!(DataType::parse_canonical(name).is_err(), "{name}");
    }
}
