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

use goose_function::FuncRegistry;
use goose_function::aggr::AggregateDescriptor;
use goose_function::aggr::WindowDescriptor;
use goose_function::aggr::approx_distinct_precision;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::WindowFunc;

fn aggregate(func: AggFunc) -> &'static AggregateDescriptor {
    FuncRegistry::get().aggregate(func).unwrap()
}

fn window(func: WindowFunc) -> &'static WindowDescriptor {
    FuncRegistry::get().window(func).unwrap()
}

fn agg_type(func: AggFunc, args: &[DataType]) -> Result<DataType, ErrorCode> {
    aggregate(func)
        .resolve_return_type(args)
        .map_err(|err| err.code)
}

fn window_type(func: WindowFunc, args: &[DataType]) -> Result<DataType, ErrorCode> {
    window(func)
        .resolve_return_type(args)
        .map_err(|err| err.code)
}

fn state(func: AggFunc, args: &[DataType]) -> Result<Vec<(String, DataType, bool)>, ErrorCode> {
    let schema = aggregate(func).state_schema(args).map_err(|err| err.code)?;
    Ok(schema
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.data_type.clone(), f.nullable))
        .collect())
}

#[test]
fn sum_avg_min_max_and_count_resolve_result_types() {
    let sum_cases = [
        (vec![DataType::Int8], Ok(DataType::Int64)),
        (vec![DataType::Int16], Ok(DataType::Int64)),
        (vec![DataType::Int32], Ok(DataType::Int64)),
        (vec![DataType::Int64], Ok(DataType::Int64)),
        (vec![DataType::UInt8], Ok(DataType::UInt64)),
        (vec![DataType::UInt64], Ok(DataType::UInt64)),
        (vec![DataType::Float32], Ok(DataType::Float64)),
        (vec![DataType::Float64], Ok(DataType::Float64)),
        (vec![DataType::Decimal(10, 2)], Ok(DataType::Decimal(38, 2))),
        (
            vec![DataType::Decimal(38, 38)],
            Ok(DataType::Decimal(38, 38)),
        ),
        (vec![DataType::Null], Ok(DataType::Null)),
        (vec![DataType::Utf8], Err(ErrorCode::TypeMismatch)),
        (vec![DataType::Boolean], Err(ErrorCode::TypeMismatch)),
        (vec![DataType::Date32], Err(ErrorCode::TypeMismatch)),
        (vec![DataType::Variant], Err(ErrorCode::TypeMismatch)),
        (vec![], Err(ErrorCode::InvalidSql)),
        (
            vec![DataType::Int64, DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
    ];
    for (args, expected) in &sum_cases {
        assert_eq!(agg_type(AggFunc::Sum, args), *expected, "SUM{args:?}");
        // The windowed form resolves the same type.
        assert_eq!(
            window_type(WindowFunc::Sum, args),
            *expected,
            "SUM{args:?} OVER"
        );
    }

    let avg_cases = [
        (vec![DataType::Int64], Ok(DataType::Float64)),
        (vec![DataType::UInt64], Ok(DataType::Float64)),
        (vec![DataType::Decimal(38, 10)], Ok(DataType::Float64)),
        (vec![DataType::Float32], Ok(DataType::Float64)),
        (vec![DataType::Null], Ok(DataType::Float64)),
        (vec![DataType::Utf8], Err(ErrorCode::TypeMismatch)),
        (vec![DataType::Boolean], Err(ErrorCode::TypeMismatch)),
        (vec![], Err(ErrorCode::InvalidSql)),
        (
            vec![DataType::Int64, DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
    ];
    for (args, expected) in &avg_cases {
        assert_eq!(agg_type(AggFunc::Avg, args), *expected, "AVG{args:?}");
        assert_eq!(
            window_type(WindowFunc::Avg, args),
            *expected,
            "AVG{args:?} OVER"
        );
    }

    for arg in [
        DataType::Utf8,
        DataType::Float64,
        DataType::Decimal(5, 1),
        DataType::Boolean,
        DataType::Variant,
        DataType::Null,
    ] {
        for (func, window_func) in [
            (AggFunc::Min, WindowFunc::Min),
            (AggFunc::Max, WindowFunc::Max),
        ] {
            let args = std::slice::from_ref(&arg);
            assert_eq!(agg_type(func, args), Ok(arg.clone()));
            assert_eq!(window_type(window_func, args), Ok(arg.clone()));
            assert_eq!(agg_type(func, &[]), Err(ErrorCode::InvalidSql));
        }
    }

    for args in [vec![], vec![DataType::Utf8], vec![DataType::Null]] {
        assert_eq!(agg_type(AggFunc::Count, &args), Ok(DataType::Int64));
        assert_eq!(window_type(WindowFunc::Count, &args), Ok(DataType::Int64));
    }
    let two = [DataType::Int64, DataType::Int64];
    assert_eq!(agg_type(AggFunc::Count, &two), Err(ErrorCode::InvalidSql));
    assert_eq!(
        window_type(WindowFunc::Count, &two),
        Err(ErrorCode::InvalidSql)
    );
}

#[test]
fn specialized_aggregates_check_arity_and_argument_types() {
    let double = DataType::Float64;
    let cases = [
        (
            AggFunc::BoolAnd,
            vec![DataType::Boolean],
            Ok(DataType::Boolean),
        ),
        (AggFunc::BoolOr, vec![DataType::Null], Ok(DataType::Boolean)),
        (
            AggFunc::BoolAnd,
            vec![DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (AggFunc::StringAgg, vec![DataType::Utf8], Ok(DataType::Utf8)),
        (
            AggFunc::StringAgg,
            vec![DataType::Utf8, DataType::Utf8],
            Ok(DataType::Utf8),
        ),
        (
            AggFunc::StringAgg,
            vec![DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (AggFunc::Median, vec![DataType::Int32], Ok(double.clone())),
        (AggFunc::Median, vec![DataType::Null], Ok(double.clone())),
        (
            AggFunc::Median,
            vec![DataType::Date32],
            Ok(DataType::Date32),
        ),
        (
            AggFunc::Median,
            vec![DataType::TimestampMicros],
            Ok(DataType::TimestampMicros),
        ),
        (
            AggFunc::Median,
            vec![DataType::Utf8],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::PercentileCont,
            vec![DataType::Decimal(5, 2), double.clone()],
            Ok(double.clone()),
        ),
        (
            AggFunc::PercentileCont,
            vec![DataType::Utf8, double.clone()],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::PercentileDisc,
            vec![DataType::Utf8, double.clone()],
            Ok(DataType::Utf8),
        ),
        (
            AggFunc::PercentileDisc,
            vec![DataType::Utf8, DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::ApproxCountDistinct,
            vec![DataType::Variant],
            Ok(DataType::Int64),
        ),
        (
            AggFunc::ApproxCountDistinct,
            vec![DataType::Utf8, double.clone()],
            Ok(DataType::Int64),
        ),
        (
            AggFunc::ApproxCountDistinct,
            vec![DataType::Utf8, DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (AggFunc::VarPop, vec![DataType::Int64], Ok(double.clone())),
        (AggFunc::VarSamp, vec![DataType::Null], Ok(double.clone())),
        (
            AggFunc::VarPop,
            vec![DataType::Utf8],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::VarPop,
            vec![double.clone(), double.clone()],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::Corr,
            vec![double.clone(), DataType::Int32],
            Ok(double.clone()),
        ),
        (
            AggFunc::CovarSamp,
            vec![double.clone()],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::StddevSamp,
            vec![DataType::Int64],
            Ok(double.clone()),
        ),
        (
            AggFunc::StddevSamp,
            vec![DataType::Utf8],
            Err(ErrorCode::TypeMismatch),
        ),
        (
            AggFunc::ArgMax,
            vec![DataType::Utf8, DataType::Date32],
            Ok(DataType::Utf8),
        ),
        (
            AggFunc::ArgMin,
            vec![DataType::Utf8],
            Err(ErrorCode::InvalidSql),
        ),
        (
            AggFunc::ArrayAgg,
            vec![DataType::Int64],
            Ok(DataType::Variant),
        ),
        (AggFunc::Mode, vec![DataType::Date32], Ok(DataType::Date32)),
        (
            AggFunc::AnyValue,
            vec![DataType::Binary],
            Ok(DataType::Binary),
        ),
        (AggFunc::AnyValue, vec![], Err(ErrorCode::InvalidSql)),
    ];
    for (func, args, expected) in cases {
        assert_eq!(agg_type(func, &args), expected, "{func}{args:?}");
    }

    let window_cases = [
        (WindowFunc::Lag, vec![DataType::Int64], Ok(DataType::Int64)),
        (
            WindowFunc::Lead,
            vec![DataType::Utf8, DataType::Int64, DataType::Utf8],
            Ok(DataType::Utf8),
        ),
        (WindowFunc::Lag, vec![], Err(ErrorCode::InvalidSql)),
        (
            WindowFunc::Lead,
            vec![DataType::Int64; 4],
            Err(ErrorCode::InvalidSql),
        ),
        (
            WindowFunc::FirstValue,
            vec![DataType::Utf8],
            Ok(DataType::Utf8),
        ),
        (
            WindowFunc::LastValue,
            vec![DataType::Utf8, DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (WindowFunc::RowNumber, vec![], Ok(DataType::Int64)),
        (
            WindowFunc::Rank,
            vec![DataType::Int64],
            Err(ErrorCode::InvalidSql),
        ),
        (WindowFunc::DenseRank, vec![], Ok(DataType::Int64)),
    ];
    for (func, args, expected) in window_cases {
        assert_eq!(window_type(func, &args), expected, "{func:?}{args:?}");
    }
}

#[test]
fn partial_state_schemas_match_the_two_phase_layout() {
    let field =
        |name: &str, data_type: DataType, nullable: bool| (name.to_string(), data_type, nullable);
    let cases = [
        (
            AggFunc::Count,
            vec![DataType::Utf8],
            vec![field("count", DataType::Int64, false)],
        ),
        (
            AggFunc::Sum,
            vec![DataType::Int32],
            vec![
                field("sum_lo", DataType::Int64, true),
                field("sum_hi", DataType::Int64, true),
            ],
        ),
        (
            AggFunc::Sum,
            vec![DataType::UInt64],
            vec![field("sum", DataType::UInt64, true)],
        ),
        (
            AggFunc::Sum,
            vec![DataType::Float32],
            vec![field("sum", DataType::Float64, true)],
        ),
        (
            AggFunc::Sum,
            vec![DataType::Decimal(10, 2)],
            vec![field("sum", DataType::Decimal(38, 2), true)],
        ),
        (
            AggFunc::Min,
            vec![DataType::Utf8],
            vec![field("min", DataType::Utf8, true)],
        ),
        (
            AggFunc::Max,
            vec![DataType::Float64],
            vec![field("max", DataType::Float64, true)],
        ),
        (
            AggFunc::Avg,
            vec![DataType::Int64],
            vec![
                field("sum", DataType::Float64, true),
                field("count", DataType::Int64, false),
            ],
        ),
        (
            AggFunc::StddevSamp,
            vec![DataType::Float64],
            vec![
                field("count", DataType::Int64, false),
                field("mean", DataType::Float64, false),
                field("m2", DataType::Float64, false),
            ],
        ),
        (
            AggFunc::VarPop,
            vec![DataType::Int64],
            vec![field("moments", DataType::Binary, false)],
        ),
        (
            AggFunc::Mode,
            vec![DataType::Int64],
            vec![field("ordered", DataType::Binary, false)],
        ),
        (
            AggFunc::ArgMin,
            vec![DataType::Utf8, DataType::Date32],
            vec![
                field("value", DataType::Utf8, true),
                field("order", DataType::Date32, true),
            ],
        ),
        (
            AggFunc::StringAgg,
            vec![DataType::Utf8, DataType::Utf8],
            vec![
                field("joined", DataType::Utf8, true),
                field("separator", DataType::Utf8, true),
            ],
        ),
        (
            AggFunc::ApproxCountDistinct,
            vec![DataType::Int64],
            vec![field("hll", DataType::Variant, true)],
        ),
        (
            AggFunc::BoolOr,
            vec![DataType::Boolean],
            vec![field("value", DataType::Boolean, true)],
        ),
    ];
    for (func, args, expected) in cases {
        assert_eq!(state(func, &args), Ok(expected), "{func}{args:?}");
    }
    for (func, args, code) in [
        (
            AggFunc::Median,
            vec![DataType::Int64],
            ErrorCode::InvalidSql,
        ),
        (
            AggFunc::PercentileCont,
            vec![DataType::Int64, DataType::Float64],
            ErrorCode::InvalidSql,
        ),
        (AggFunc::Sum, vec![DataType::Utf8], ErrorCode::TypeMismatch),
        (AggFunc::Avg, vec![], ErrorCode::InvalidSql),
    ] {
        assert_eq!(state(func, &args), Err(code), "{func}{args:?}");
    }
}

#[test]
fn approximate_distinct_error_maps_to_the_smallest_sufficient_precision() {
    // Even precisions give exact standard errors: 1.04 / 2^(p / 2).
    let exact = [
        (0.26, 4),
        (0.13, 6),
        (0.065, 8),
        (0.0325, 10),
        (0.01625, 12),
        (0.008125, 14),
        (0.0040625, 16),
    ];
    for (error, precision) in exact {
        assert_eq!(approx_distinct_precision(error), Some(precision), "{error}");
    }
    // Anything slightly tighter than an even precision needs the next one.
    for (error, precision) in [(0.0649, 9), (0.023, 11), (0.2599, 5)] {
        assert_eq!(approx_distinct_precision(error), Some(precision), "{error}");
    }
    for error in [
        0.26 + 1e-9,
        0.004,
        0.0,
        -0.0,
        -0.1,
        1.0,
        f64::NAN,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ] {
        assert_eq!(approx_distinct_precision(error), None, "{error}");
    }
}

#[test]
fn window_descriptor_delegates_aggregates_and_validates_ntile_and_nth_value() {
    let agg_backed = [
        WindowFunc::Count,
        WindowFunc::Sum,
        WindowFunc::Avg,
        WindowFunc::StddevSamp,
        WindowFunc::SkewnessSamp,
        WindowFunc::SkewnessPop,
        WindowFunc::KurtosisSamp,
        WindowFunc::KurtosisPop,
        WindowFunc::Min,
        WindowFunc::Max,
    ];
    let probe_args = [
        vec![],
        vec![DataType::Int64],
        vec![DataType::Decimal(10, 2)],
        vec![DataType::Utf8],
        vec![DataType::Null],
        vec![DataType::Int64, DataType::Int64],
    ];
    for wf in agg_backed {
        let agg = wf.aggregate().expect("aggregate-backed window");
        for args in &probe_args {
            assert_eq!(
                window_type(wf, args),
                agg_type(agg, args),
                "window {wf:?} diverged from aggregate {agg:?} on {args:?}"
            );
        }
    }
    // STDDEV_SAMP over non-numeric reports TypeMismatch on both aggregate and window.
    assert_eq!(
        window_type(WindowFunc::StddevSamp, &[DataType::Utf8]),
        Err(ErrorCode::TypeMismatch)
    );

    // NTILE and NTH_VALUE validate integer arguments and arity via WindowDescriptor.
    for int_ty in [
        DataType::Int8,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt64,
        DataType::Null,
    ] {
        assert_eq!(
            window_type(WindowFunc::Ntile, std::slice::from_ref(&int_ty)),
            Ok(DataType::Int64)
        );
        assert_eq!(
            window_type(WindowFunc::NthValue, &[DataType::Utf8, int_ty]),
            Ok(DataType::Utf8)
        );
    }
    for bad_ty in [DataType::Utf8, DataType::Float64, DataType::Boolean] {
        assert_eq!(
            window_type(WindowFunc::Ntile, std::slice::from_ref(&bad_ty)),
            Err(ErrorCode::TypeMismatch)
        );
        assert_eq!(
            window_type(WindowFunc::NthValue, &[DataType::Int64, bad_ty]),
            Err(ErrorCode::TypeMismatch)
        );
    }
    assert_eq!(
        window_type(WindowFunc::Ntile, &[]),
        Err(ErrorCode::InvalidSql)
    );
    assert_eq!(
        window_type(WindowFunc::NthValue, &[DataType::Int64]),
        Err(ErrorCode::InvalidSql)
    );
}
