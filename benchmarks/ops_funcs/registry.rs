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

//! Emit tab-separated case descriptors for the existing receipt runner.
//! Each digit occurs equally often. Scalar pins sum one cycle of 0 through 9.
const N: u64 = 100_000;

#[cfg(not(test))]
fn main() {
    print!("{}", catalog());
}

pub(crate) fn catalog() -> String {
    use std::fmt::Write;

    let source = format!("(SELECT value % 10 AS d FROM generate_series(1, {N}) t(value)) digits");
    let mut output = String::new();
    let mut emit =
        |group: &str, key: &str, category: &str, sql: &str, pin: &dyn std::fmt::Display| {
            let kind = if group == "op" || key == "SamplePriority" {
                "operator"
            } else {
                "function"
            };
            writeln!(
                output,
                "{kind}\t{group}\t{key}\t{category}\t{sql}\t{N}\t{pin}"
            )
            .unwrap();
        };
    let cycles = (N / 10) as i64;

    for (key, expr, pin) in [
        ("Ascii", "ascii(CAST(d AS VARCHAR))", 525),
        ("Chr", "length(chr(65 + d))", 10),
        (
            "Base64Encode",
            "length(base64_encode(CAST(d AS VARCHAR)))",
            40,
        ),
        (
            "Base64Decode",
            "octet_length(base64_decode(base64_encode(CAST(d AS VARCHAR))))",
            10,
        ),
        (
            "TryBase64Decode",
            "octet_length(try_base64_decode(base64_encode(CAST(d AS VARCHAR))))",
            10,
        ),
        ("Md5", "length(md5(CAST(d AS VARCHAR)))", 320),
        ("Sha256", "length(sha256(CAST(d AS VARCHAR)))", 640),
        (
            "Xxhash64",
            "CASE WHEN xxhash64(d) = xxhash64(CAST(d AS INT)) THEN 1 ELSE 0 END",
            10,
        ),
        ("Uuid", "length(uuid())", 360),
        ("UuidV7", "length(uuid_v7())", 360),
        ("Length", r#"length(CAST(d AS VARCHAR))"#, 10),
        (
            "OctetLength",
            r#"octet_length('é' || CAST(d AS VARCHAR))"#,
            30,
        ),
        ("Hex", r#"length(hex(CAST(d AS VARCHAR)))"#, 20),
        (
            "Unhex",
            r#"octet_length(unhex('3' || CAST(d AS VARCHAR)))"#,
            10,
        ),
        (
            "StringSplit",
            r#"array_length(string_split('a,' || CAST(d AS VARCHAR), ','))"#,
            20,
        ),
        (
            "Trim",
            r#"length(trim(' ' || CAST(d AS VARCHAR) || ' '))"#,
            10,
        ),
        ("Ltrim", r#"length(ltrim(' ' || CAST(d AS VARCHAR)))"#, 10),
        ("Rtrim", r#"length(rtrim(CAST(d AS VARCHAR) || ' '))"#, 10),
        (
            "Replace",
            r#"length(replace(CAST(d AS VARCHAR), '2', 'aa'))"#,
            11,
        ),
        (
            "Translate",
            r#"length(translate(CAST(d AS VARCHAR), '23', 'a'))"#,
            9,
        ),
        (
            "StartsWith",
            r#"CASE WHEN starts_with(CAST(d AS VARCHAR), '2') THEN 1 ELSE 0 END"#,
            1,
        ),
        (
            "EndsWith",
            r#"CASE WHEN ends_with(CAST(d AS VARCHAR), '3') THEN 1 ELSE 0 END"#,
            1,
        ),
        (
            "Contains",
            r#"CASE WHEN contains(CAST(d AS VARCHAR), '4') THEN 1 ELSE 0 END"#,
            1,
        ),
        ("Strpos", r#"strpos('ab' || CAST(d AS VARCHAR), '5')"#, 3),
        ("Lpad", r#"length(lpad(CAST(d AS VARCHAR), 4, 'x'))"#, 40),
        ("Rpad", r#"length(rpad(CAST(d AS VARCHAR), 4, 'x'))"#, 40),
        (
            "Left",
            r#"CAST(left(CAST(d AS VARCHAR) || 'x', 1) AS BIGINT)"#,
            45,
        ),
        (
            "Right",
            r#"CAST(right('x' || CAST(d AS VARCHAR), 1) AS BIGINT)"#,
            45,
        ),
        (
            "Reverse",
            r#"CAST(reverse('1' || CAST(d AS VARCHAR)) AS BIGINT)"#,
            460,
        ),
        ("Repeat", r#"length(repeat(CAST(d AS VARCHAR), d))"#, 45),
        (
            "ConcatWs",
            r#"length(concat_ws('-', CAST(d AS VARCHAR), CAST(d AS VARCHAR)))"#,
            30,
        ),
        (
            "ConcatStrict",
            r#"length(CAST(d AS VARCHAR) || CAST(d AS VARCHAR))"#,
            20,
        ),
    ] {
        emit(
            "scalar",
            key,
            "String",
            &format!("SELECT sum({expr}) FROM {source}"),
            &(pin * cycles),
        );
    }
    emit(
        "scalar",
        "RegexpExtract",
        "Regex",
        &format!(
            "SELECT sum(CAST(regexp_extract('x' || CAST(d AS VARCHAR), '([0-9])', 1) AS BIGINT)) FROM {source}"
        ),
        &(45 * cycles),
    );
    for (key, expr, pin) in [
        ("Acos", "round(degrees(acos(d % 2)))", 450),
        ("Asin", "round(degrees(asin(d % 2)))", 450),
        ("Atan", "round(degrees(atan(d % 2)))", 225),
        ("Atan2", "round(degrees(atan2(d + 1, d + 1)))", 450),
        ("Cbrt", "round(cbrt(d * d * d))", 45),
        ("Cos", "round(cos(radians(180 * d)))", 0),
        ("Degrees", "round(degrees(radians(d)))", 45),
        ("Div0", "div0(d, d)", 9),
        ("IsInf", "CASE WHEN is_inf(d) THEN 0 ELSE 1 END", 10),
        ("IsNan", "CASE WHEN is_nan(d) THEN 0 ELSE 1 END", 10),
        ("Log", "round(log(2, power(2, d)))", 45),
        ("NullIfZero", "coalesce(nullifzero(d), 10)", 55),
        ("Pi", "round(pi() * d)", 141),
        ("Radians", "round(radians(d * 180))", 141),
        (
            "Random",
            "CASE WHEN random() BETWEEN 0 AND 1 THEN 1 ELSE 0 END",
            10,
        ),
        ("Sin", "round(sin(radians(90 * (d % 2))))", 5),
        ("Tan", "round(tan(radians(45 * (d % 2))))", 5),
        ("WidthBucket", "width_bucket(d, 0, 10, 10)", 55),
        ("ZeroIfNull", "zeroifnull(nullif(d, 1))", 44),
        ("Coalesce", r#"coalesce(nullif(d, 1), 5)"#, 49),
        ("NullIf", r#"nullif(d, 4)"#, 41),
        ("TypeOf", r#"length(typeof(d))"#, 50),
        ("Trunc", r#"trunc(d / 2.0)"#, 20),
        ("Power", r#"power(d, 2)"#, 285),
        ("Log10", r#"log10(power(10, d))"#, 45),
        ("Log2", r#"log2(power(2, d))"#, 45),
        ("Sign", r#"sign(d - 4)"#, 1),
        ("Greatest", r#"greatest(d, 5)"#, 60),
        ("Least", r#"least(d, 5)"#, 35),
        ("Round", r#"CAST(round(d + 0.6) AS BIGINT)"#, 55),
    ] {
        emit(
            "scalar",
            key,
            "Cast & Math",
            &format!("SELECT sum({expr}) FROM {source}"),
            &(pin * cycles),
        );
    }
    for (key, expr, pin) in [
        (
            "ConvertTimezone",
            "extract(hour FROM convert_timezone('UTC', 'Asia/Shanghai', make_timestamp(2024, 1, 1, d, 0, 0)))",
            125,
        ),
        ("EpochMs", "epoch_ms(to_timestamp(d))", 45000),
        (
            "LastDay",
            "extract(day FROM last_day(make_date(2024, 2, d + 1)))",
            290,
        ),
        (
            "MakeDate",
            "extract(day FROM make_date(2024, 2, d + 1))",
            55,
        ),
        (
            "MakeTimestamp",
            "extract(hour FROM make_timestamp(2024, 1, 1, d, 0, 0))",
            45,
        ),
        (
            "ToDate",
            "extract(day FROM to_date('2024-01-1' || CAST(d AS VARCHAR)))",
            145,
        ),
        ("ToTimestamp", "extract(second FROM to_timestamp(d))", 45),
        (
            "ExtractYear",
            r#"extract(year FROM date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'))"#,
            20200,
        ),
        (
            "ExtractMonth",
            r#"extract(month FROM date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'))"#,
            10,
        ),
        (
            "ExtractDay",
            r#"extract(day FROM date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'))"#,
            55,
        ),
        (
            "ExtractEpoch",
            r#"extract(epoch FROM from_unixtime(d))"#,
            45,
        ),
        (
            "FromUnixtime",
            r#"date_diff('second', TIMESTAMP '1970-01-01 00:00:00', from_unixtime(d))"#,
            45,
        ),
        (
            "DatePart",
            r#"date_part('day', date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'))"#,
            55,
        ),
        (
            "DateBin",
            r#"extract(day FROM date_bin(INTERVAL '2 days', date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'), TIMESTAMP '2020-01-01 00:00:00'))"#,
            50,
        ),
        (
            "Strftime",
            r#"CAST(strftime(date_add('day', d, TIMESTAMP '2020-01-01 00:00:00'), '%d') AS BIGINT)"#,
            55,
        ),
        (
            "TryStrptime",
            r#"extract(year FROM try_strptime('202' || CAST(d AS VARCHAR) || '-01-01', '%Y-%m-%d'))"#,
            20245,
        ),
    ] {
        emit(
            "scalar",
            key,
            "Date/Time",
            &format!("SELECT sum({expr}) FROM {source}"),
            &(pin * cycles),
        );
    }
    for (key, expr, pin) in [
        (
            "ParseJson",
            r#"length(to_json(parse_json('{"a":' || CAST(d AS VARCHAR) || '}')))"#,
            70,
        ),
        (
            "TryParseJson",
            r#"length(to_json(try_parse_json('{"a":' || CAST(d AS VARCHAR) || '}')))"#,
            70,
        ),
        ("ToJson", r#"length(to_json([d]))"#, 30),
        (
            "JsonExtract",
            r#"length(to_json(json_extract('{"a":' || CAST(d AS VARCHAR) || '}', '$.a')))"#,
            10,
        ),
        (
            "VariantTypeof",
            r#"length(variant_typeof(parse_json('{"a":' || CAST(d AS VARCHAR) || '}')))"#,
            60,
        ),
        (
            "ArrayCompact",
            "array_length(array_compact([d, NULL, d]))",
            20,
        ),
        ("ArrayConcat", "array_length(array_concat([d], [d, d]))", 30),
        (
            "ArrayContains",
            "CASE WHEN array_contains([d, d+1], 5) THEN 1 ELSE 0 END",
            2,
        ),
        (
            "ArrayDistinct",
            "array_length(array_distinct([d, d+1, d]))",
            20,
        ),
        ("ArrayPosition", "array_position([d, d+1], d+1)", 20),
        (
            "ArraySort",
            "CAST(to_json(array_element(array_sort([d+1, d]), 1)) AS BIGINT)",
            45,
        ),
        ("ArrayToString", "length(array_to_string([d, d], ','))", 30),
        (
            "ArraysOverlap",
            "CASE WHEN arrays_overlap([d], [2, 5]) THEN 1 ELSE 0 END",
            2,
        ),
        ("JsonObject", "length(to_json(json_object('a', d)))", 70),
        (
            "JsonRemove",
            "length(to_json(json_remove(json_object('a', d), '$.a')))",
            20,
        ),
        (
            "JsonSet",
            "length(to_json(json_set(parse_json('{}'), '$.a', d)))",
            70,
        ),
        (
            "JsonValid",
            "CASE WHEN json_valid(CAST(d AS VARCHAR)) THEN 1 ELSE 0 END",
            10,
        ),
        (
            "StripNullValues",
            "length(to_json(strip_null_values(json_object('a', d, 'b', NULL))))",
            70,
        ),
        ("ArrayLength", r#"array_length([d, d])"#, 20),
        (
            "ArrayElement",
            r#"CAST(to_json(array_element([d, d+1], 1)) AS BIGINT)"#,
            45,
        ),
        (
            "ArraySlice",
            r#"array_length(array_slice([d, d, d], 1, 2))"#,
            20,
        ),
        (
            "ObjectKeys",
            r#"array_length(object_keys(parse_json('{"a":' || CAST(d AS VARCHAR) || '}')))"#,
            10,
        ),
        ("MakeMap", r#"length(to_json(map(['a'], [d])))"#, 70),
        ("MakeArray", r#"length(to_json([d, d]))"#, 50),
        (
            "GenerateSeries",
            r#"array_length(generate_series(0, d))"#,
            55,
        ),
        ("Range", r#"array_length(range(0, d))"#, 45),
    ] {
        emit(
            "scalar",
            key,
            "JSON",
            &format!("SELECT sum({expr}) FROM {source}"),
            &(pin * cycles),
        );
    }
    for (key, expr, pin) in [
        ("Add", r#"d + 2"#, 65),
        ("Sub", r#"d - 2"#, 25),
        ("Mul", r#"d * 2"#, 90),
        ("IntDiv", r#"d DIV 2"#, 20),
        ("Mod", r#"d % 2"#, 5),
        ("BitAnd", r#"d & 1"#, 5),
        ("BitOr", r#"d | 1"#, 50),
        ("BitXor", r#"d # 1"#, 45),
        ("ShiftLeft", r#"d << 1"#, 90),
        ("ShiftRight", r#"d >> 1"#, 20),
        ("BitNot", r#"~d"#, -55),
        ("Neg", r#"-d"#, -45),
    ] {
        emit(
            "op",
            key,
            "Scan & Filter",
            &format!("SELECT sum({expr}) FROM {source}"),
            &(pin * cycles),
        );
    }
    for (key, expr, pin) in [
        ("Eq", r#"d = 3"#, 1),
        ("NotEq", r#"d <> 3"#, 9),
        ("Lt", r#"d < 3"#, 3),
        ("LtEq", r#"d <= 3"#, 4),
        ("Gt", r#"d > 3"#, 6),
        ("GtEq", r#"d >= 3"#, 7),
        ("IsDistinctFrom", r#"nullif(d, 1) IS DISTINCT FROM 3"#, 9),
        (
            "IsNotDistinctFrom",
            r#"nullif(d, 1) IS NOT DISTINCT FROM 3"#,
            1,
        ),
        ("And", r#"d > 2 AND d % 2 = 1"#, 4),
        ("Or", r#"d < 3 OR d % 2 = 1"#, 7),
        ("Not", r#"NOT (d % 2 = 1)"#, 5),
    ] {
        emit(
            "op",
            key,
            "Scan & Filter",
            &format!("SELECT count(*) FROM {source} WHERE {expr}"),
            &(pin * cycles),
        );
    }

    let exp: f64 = (0..10).map(|d| f64::from(d).exp()).sum();
    emit(
        "scalar",
        "Exp",
        "Cast & Math",
        &format!("SELECT sum(exp(d)) FROM {source}"),
        &format_args!("{:.6}", exp * cycles as f64),
    );
    emit(
        "op",
        "Div",
        "Scan & Filter",
        &format!("SELECT sum(d / 2) FROM {source}"),
        &(45 * cycles / 2),
    );
    emit(
        "scalar",
        "Unnest",
        "JSON",
        &format!(
            "SELECT sum(CAST(to_json(v) AS BIGINT)) FROM (SELECT unnest([d, d+1]) v FROM {source}) u"
        ),
        &(N * 10),
    );
    emit(
        "scalar",
        "SamplePriority",
        "Scan & Filter",
        &format!("SELECT count(*) FROM {source} TABLESAMPLE BERNOULLI(1000 ROWS) REPEATABLE(42)"),
        &1000,
    );

    // Uniform digits have population variance 8.25. Integer STDDEV_SAMP
    // selects the centered implementation, floating input the ordinary one.
    let sample_var = 8.25 * N as f64 / (N - 1) as f64;
    let mut agg = |key, expr, answer: &str| {
        emit(
            "agg",
            key,
            "Aggregate",
            &format!("SELECT {expr} FROM {source}"),
            &answer,
        )
    };

    // Use endpoints so approximate quantiles have a deterministic answer.
    agg("ApproxQuantile", "approx_quantile(d, 1.0)", "9");
    agg("ApproxPercentile", "approx_percentile(d, 0.0)", "0");
    agg(
        "ApproxQuantiles",
        "array_length(approx_quantiles(d, [0.0, 1.0]))",
        "2",
    );
    agg("BitAndAgg", "bit_and_agg(d)", "0");
    agg("BitOrAgg", "bit_or_agg(d)", "15");
    agg("BitXorAgg", "bit_xor_agg(d)", "0");
    // The symmetric ten-digit distribution has zero skew and excess kurtosis near -1.22.
    agg("KurtosisPop", "round(kurtosis_pop(d))", "-1");
    agg("KurtosisSamp", "round(kurtosis_samp(d))", "-1");
    agg("SkewnessPop", "round(skewness_pop(d))", "0");
    agg("SkewnessSamp", "round(skewness_samp(d))", "0");
    agg("Avg", "avg(d)", "4.5");
    agg("StddevPop", "stddev_pop(d)", &8.25_f64.sqrt().to_string());
    agg(
        "StddevSampCentered",
        "stddev_samp(d)",
        &sample_var.sqrt().to_string(),
    );
    agg(
        "StddevSamp",
        "stddev_samp(CAST(d AS DOUBLE))",
        &sample_var.sqrt().to_string(),
    );
    agg("VarPop", "var_pop(d)", "8.25");
    agg("VarSamp", "var_samp(d)", &sample_var.to_string());
    agg("Corr", "corr(d, 2*d)", "1.0");
    agg("CovarPop", "covar_pop(d, 2*d)", "16.5");
    agg(
        "CovarSamp",
        "covar_samp(d, 2*d)",
        &(2.0 * sample_var).to_string(),
    );
    agg(
        "AnyValue",
        "any_value(CASE WHEN d = 0 THEN NULL ELSE 7 END)",
        "7",
    );
    agg("BoolAnd", "bool_and(d > 0)", "false");
    agg("BoolOr", "bool_or(d = 9)", "true");
    agg("ArgMax", "arg_max(9-d, d)", "0");
    agg("ArgMin", "arg_min(9-d, d)", "9");
    agg("Median", "median(d)", "4.5");
    agg(
        "Mode",
        "mode() WITHIN GROUP (ORDER BY CASE WHEN d < 5 THEN 0 ELSE d END)",
        "0",
    );
    agg(
        "PercentileDisc",
        "percentile_disc(0.5) WITHIN GROUP (ORDER BY d)",
        "4",
    );

    emit(
        "agg",
        "JsonObjectAgg",
        "Aggregate",
        &format!(
            "SELECT sum(array_length(object_keys(obj))) FROM (SELECT json_object_agg(CAST(value % 10 AS VARCHAR), value) AS obj FROM generate_series(1, {N}) t(value) GROUP BY (value - 1) DIV 10) g"
        ),
        &N,
    );

    // Ties have equal d. Each aggregate sees the whole partition.
    for (key, expr, pin) in [
        ("Ntile", "ntile(4)", 25),
        ("NthValue", "nth_value(d, 2)", 0),
        ("PercentRank", "percent_rank()", 9),
        ("CumeDist", "cume_dist()", 10),
        ("StddevSamp", "stddev_samp(d)", 30),
        ("SkewnessPop", "skewness_pop(d)", 0),
        ("SkewnessSamp", "skewness_samp(d)", 0),
        ("KurtosisPop", "kurtosis_pop(d)", -10),
        ("KurtosisSamp", "kurtosis_samp(d)", -10),
        ("DenseRank", "dense_rank()", 55),
        ("Count", "count(d)", 10 * N as i64),
        ("Avg", "avg(d)", 45),
        ("Min", "min(d)", 0),
        ("Max", "max(d)", 90),
        ("FirstValue", "first_value(d)", 0),
        ("LastValue", "last_value(d)", 90),
    ] {
        let frame = if matches!(key, "DenseRank" | "Ntile" | "PercentRank" | "CumeDist") {
            ""
        } else {
            " ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"
        };
        let reduce = match key {
            "CumeDist" | "PercentRank" => "CASE WHEN v > 0 THEN 1 ELSE 0 END",
            "StddevSamp" | "SkewnessPop" | "SkewnessSamp" | "KurtosisPop" | "KurtosisSamp" => {
                "round(v)"
            }
            _ => "v",
        };
        let sql = format!(
            "SELECT sum({reduce}) FROM (SELECT {expr} OVER (ORDER BY d{frame}) v FROM {source}) w"
        );
        emit("win", key, "Window", &sql, &(pin * cycles));
    }
    output
}
