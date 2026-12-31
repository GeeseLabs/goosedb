---
title: Functions
description: Complete reference of vectorized scalar, Variant, aggregate, window, read_<format>, and iceberg_* table functions in GooseDB.
---

# Functions

GooseDB provides vectorized scalar, aggregate, window, and table functions over numeric, string, binary, UTC temporal, and semi-structured `Variant` columns. Every registered function and alias can also be queried at runtime via `SELECT * FROM system.functions`. See [Type Coercion Rules](./type-rules.md) for overload resolution and [SELECT & Queries](./queries.md) for clause syntax.

**Sections:** [Numeric & Math](#numeric-math) · [String, Binary & Regex](#string-binary-regex) · [Date, Timestamp & Time-Series](#date-timestamp-time-series) · [Conditional, Null, Type, Hash & Encoding](#conditional-null-type-hash-encoding) · [Array, Map & Variant](#array-map-variant) · [Aggregate Functions](#aggregate-functions) · [Window Functions](#window-functions) · [Table Functions](#table-functions)

## Quick Examples

```sql
SELECT 7 DIV 2 AS quot, MOD(-7, 2) AS rem, ROUND(12.345, 2) AS rounded, DIV0(10, 0) AS safe_div;

SELECT SPLIT_PART('us-east-1', '-', 2) AS region_part,
       REGEXP_EXTRACT('order_2026_09', 'order_([0-9]{4})', 1) AS yr,
       OCTET_LENGTH(UNHEX('deadbeef')) AS bytes;

SELECT DATE_BIN(INTERVAL '15 minutes', TIMESTAMP '2026-12-24 09:22:10') AS bucket,
       DATE_DIFF('day', DATE '2026-12-01', DATE '2026-12-24') AS days;

SELECT OBJECT_KEYS(PARSE_JSON('{"b":2,"a":1}')) AS keys,
       JSON_EXTRACT(PARSE_JSON('{"items":[10,20,30]}'), '$.items[-1]')::INT AS last_item;
```

## Numeric & Math

Arithmetic functions check integer and decimal overflow (`SQLSTATE 22003`) and division by zero (`SQLSTATE 22012`). Mixed exact and floating-point operands widen to `Float64`.

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `ABS(x)` | Same as `x` | Checked absolute value (overflows on minimum signed integers). |
| `ROUND(x[, digits])` | Same numeric type | Rounds to `digits` fractional places (default `0`), ties half-away-from-zero. |
| `TRUNC(x)` | Same numeric type | Truncates fractional digits toward zero. |
| `FLOOR(x)` | Same numeric type | Largest integer value `<= x`. |
| `CEIL(x)` / `CEILING(x)` | Same numeric type | Smallest integer value `>= x`. |
| `SIGN(x)` | Same numeric type | `-1`, `0`, or `1` by sign of `x` (preserves `NaN` on floats). |
| `MOD(a, b)` / `a % b` | Common numeric type | Checked division remainder with the dividend's sign (`-7 % 2 = -1`). |
| `a DIV b` | Common integer or `Decimal` | Exact quotient truncated toward zero (`Decimal(20, 0)` for signed + `UInt64`; `Decimal(38, 0)` when a `Decimal` is present). |
| `POWER(x, y)` / `POW(x, y)` | `Float64` | Raises `x` to the power `y`. |
| `SQRT(x)` / `CBRT(x)` | `Float64` | Square root or cube root of `x`. |
| `EXP(x)` | `Float64` | Exponential `e^x`. |
| `LN(x)` | `Float64` | Natural logarithm (base `e`). |
| `LOG10(x)` | `Float64` | Base-10 logarithm. |
| `LOG2(x)` | `Float64` | Base-2 logarithm. |
| `PI()` | `Float64` | Mathematical constant π (`3.141592653589793`). |
| `SIN(x)` / `COS(x)` / `TAN(x)` | `Float64` | Trigonometric sine, cosine, and tangent (radians). |
| `ASIN(x)` / `ACOS(x)` / `ATAN(x)` / `ATAN2(y, x)` | `Float64` | Inverse trigonometric functions returning radians. |
| `DEGREES(x)` / `RADIANS(x)` | `Float64` | Converts radians to degrees or degrees to radians. |
| `IS_NAN(x)` / `IS_INF(x)` | `Boolean` | Tests floating-point `NaN` or `±Infinity`. |
| `WIDTH_BUCKET(x, min, max, count)` | `Int64` | Equal-width histogram bucket index in `0..=count + 1` over `[min, max)` (`count > 0`, `min != max`). |

## String, Binary & Regex

Character offsets in `SUBSTR`, `LEFT`, `RIGHT`, `LENGTH`, and `STRPOS` count Unicode scalar values rather than raw UTF-8 bytes. Regular expressions enforce a `2 MiB` compiled automaton limit.

### String & Binary Functions

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `UPPER(s)` / `LOWER(s)` | `Utf8` | Converts Unicode text to uppercase or lowercase. |
| `LENGTH(x)` / `CHAR_LENGTH(s)` | `Int64` | Unicode scalar count for `Utf8`, or byte length for `Binary`. |
| `OCTET_LENGTH(x)` | `Int64` | Raw byte length of `Utf8` or `Binary`. |
| `ASCII(s)` | `Int32` | First Unicode code point of `s`, or `0` for `""`. |
| `CHR(code)` | `Utf8` | Single-character string for nonzero Unicode scalar `code` (errors on invalid code points). |
| `LEFT(s, n)` / `RIGHT(s, n)` | `Utf8` | First or last `n` characters (`0` returns `""`; negative `n` drops `\|n\|` trailing or leading characters). |
| `SUBSTR(s, pos[, len])` / `SUBSTRING(...)` | `Utf8` | Substring clipped to `s` (`1` is first character, `0` is before first character, `-1` is last character). |
| `TRIM(s)` / `LTRIM(s)` / `RTRIM(s)` | `Utf8` | Strips both, leading, or trailing whitespace (or custom trim characters in `TRIM`). |
| `LPAD(s, len[, pad])` / `RPAD(s, len[, pad])` | `Utf8` | Left- or right-pads (or truncates) `s` to `len` characters (default pad `' '`). |
| `REVERSE(s)` | `Utf8` | Reverses Unicode scalar values in `s`. |
| `REPEAT(s, n)` | `Utf8` | Repeats `s` `n` times. |
| `CONCAT(a, ...)` | `Utf8` | Concatenates arguments, ignoring `NULL` arguments. |
| `a \|\| b` | `Utf8` | Strict `Utf8` concatenation propagating `NULL`. |
| `CONCAT_WS(sep, a, ...)` | `Utf8` | Joins non-`NULL` arguments with `sep` (`NULL` `sep` returns `NULL`). |
| `REPLACE(s, from, to)` | `Utf8` | Replaces all non-overlapping occurrences of `from` with `to`. |
| `TRANSLATE(s, from, to)` | `Utf8` | Maps each character in `from` to the corresponding character in `to` (deleting unmatched characters in `from`; first occurrence wins). |
| `SPLIT_PART(s, delim, index)` | `Utf8` | 1-based token from splitting `s` on `delim` (negative indices count from the end). |
| `STRING_SPLIT(s, delim)` | `Variant` | Splits `s` on `delim` into a `Variant` string array. |
| `STARTS_WITH(s, prefix)` / `ENDS_WITH(s, suffix)` / `CONTAINS(s, needle)` | `Boolean` | Prefix, suffix, or substring membership test. |
| `STRPOS(s, sub)` / `INSTR(s, sub)` / `POSITION(sub IN s)` | `Int64` | 1-based character offset of first match, or `0` when absent. |
| `HEX(x)` | `Utf8` | Uppercase hexadecimal encoding of `Binary`, `Utf8`, or integer input. |
| `UNHEX(s)` | `Binary` | Decodes an even-length hexadecimal string into `Binary`. |

### Pattern Matching & Regular Expressions

Regex built-ins accept flag characters `'i'` (case-insensitive), `'c'` (case-sensitive), and `'g'` (global replacement in `REGEXP_REPLACE`).

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `s [NOT] LIKE pat [ESCAPE c]` | `Boolean` | Case-sensitive SQL wildcard match (`%`, `_`). |
| `s [NOT] ILIKE pat [ESCAPE c]` | `Boolean` | Case-insensitive SQL wildcard match. |
| `s ~ pat` / `s !~ pat` / `s ~* pat` / `s !~* pat` | `Boolean` | Case-sensitive (`~`, `!~`) or case-insensitive (`~*`, `!~*`) regex match / non-match. |
| `REGEXP_LIKE(s, pat[, flags])` / `REGEXP_MATCHES(...)` | `Boolean` | Returns `TRUE` when `pat` matches `s`. |
| `REGEXP_EXTRACT(s, pat[, group[, flags]])` | `Utf8` | Extracts capture `group` (default `0` for full match). |
| `REGEXP_REPLACE(s, pat, repl[, flags])` | `Utf8` | Replaces first match (or all matches when `flags` includes `'g'`) with `repl`. |

## Date, Timestamp & Time-Series

All temporal types store UTC instants or calendar days and support compound interval arithmetic (`DATE '2026-01-31' + INTERVAL '1 month 2 days'`).

| Function / Expression | Return Type | Description |
| --- | --- | --- |
| `NOW()` / `CURRENT_TIMESTAMP` | `TimestampMicros` | Statement-level UTC timestamp. |
| `CURRENT_DATE` | `Date32` | Statement-level UTC calendar date. |
| `EXTRACT(field FROM x)` / `DATE_PART(unit, x)` | `Int64` / `Float64` | Extracts `YEAR`, `QUARTER`, `MONTH`, `WEEK` (`ISOWEEK`), `DAY`, `DOY` (`DAYOFYEAR`), `DOW` (`DAYOFWEEK`), `ISODOW`, `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND`, `MICROSECOND`, or `EPOCH` (`Float64` seconds). |
| `DATE_TRUNC(unit, x[, tz])` | `Date32` / `TimestampMicros` | Truncates `x` to `unit` (`week` aligns to ISO Monday); with IANA/offset `tz`, truncates in `tz` and returns UTC `TimestampMicros`. |
| `DATE_BIN(INTERVAL '...', ts[, origin])` | `TimestampMicros` | Bins `ts` into fixed interval strides aligned to `origin` (default `1970-01-01 00:00:00Z`; alias `TIME_BUCKET`). |
| `CONVERT_TIMEZONE([src_tz, ]dst_tz, ts)` | `TimestampMicros` | Converts wall time from `src_tz` (default UTC) to `dst_tz`. |
| `ts AT TIME ZONE tz` | `TimestampMicros` | Postfix time-zone conversion (`ts AT TIME ZONE src AT TIME ZONE dst` folds to `CONVERT_TIMEZONE(src, dst, ts)`). |
| `DATE_ADD(unit, count, x)` | `Date32` / `TimestampMicros` | Adds `count` units to `x`. |
| `DATE_DIFF(unit, start, end)` | `Int64` | Signed unit boundary count from `start` to `end`. |
| `TO_DATE(s[, fmt])` | `Date32` | Parses ISO or `strftime`-formatted text into `Date32`. |
| `TO_TIMESTAMP(x[, fmt])` | `TimestampMicros` | Converts Unix seconds, ISO text, or formatted text into UTC `TimestampMicros`. |
| `FROM_UNIXTIME(seconds)` | `TimestampMicros` | Converts numeric Unix seconds into UTC `TimestampMicros`. |
| `EPOCH_MS(x)` | `Int64` | Milliseconds since `1970-01-01 00:00:00Z`. |
| `MAKE_DATE(y, m, d)` | `Date32` | Constructs a validated calendar date. |
| `MAKE_TIMESTAMP(y, m, d, h, min, s)` | `TimestampMicros` | Constructs a validated UTC timestamp (fractional seconds supported). |
| `LAST_DAY(x[, unit])` | `Date32` | Last calendar day of `month` (default), `quarter`, `year`, or ISO `week`. |
| `STRFTIME(x, fmt)` | `Utf8` | Formats `Date32` or `TimestampMicros` using `strftime` specifiers. |
| `STRPTIME(s, fmt)` / `TRY_STRPTIME(s, fmt)` | `TimestampMicros` | Parses `s` using `fmt` (`TRY_STRPTIME` returns `NULL` on parse failure). |
| `x +/- INTERVAL '...'` / `date +/- n` / `d1 - d2` | `Date32` / `TimestampMicros` / `Int64` | Interval shift, integer day shift on `DATE`, or signed day difference between two `DATE`s. |

## Conditional, Null, Type, Hash & Encoding

| Function / Expression | Return Type | Description |
| --- | --- | --- |
| `CASE [x] WHEN ... THEN ... [ELSE ...] END` | Common branch type | Searched or simple conditional (`ELSE` defaults to `NULL`). |
| `IF(cond, then_expr, else_expr)` | Common branch type | Shorthand for two-branch `CASE WHEN`. |
| `COALESCE(a, b, ...)` | Common argument type | First non-`NULL` argument from left to right. |
| `NULLIF(a, b)` | Type of `a` | `NULL` when `a = b`, else `a`. |
| `ZEROIFNULL(x)` / `NULLIFZERO(x)` | Type of `x` | Replaces numeric `NULL` with `0`, or numeric `0` with `NULL`. |
| `DIV0(a, b)` | `Float64` | Returns `0.0` when `b = 0` (`NULL` if either input is `NULL`). |
| `GREATEST(a, b, ...)` / `LEAST(a, b, ...)` | Common argument type | Maximum or minimum value across arguments. |
| `CAST(x AS T)` / `x::T` | `T` | Checked type conversion. |
| `TRY_CAST(x AS T)` | `T` | Conversion returning `NULL` on overflow or invalid input. |
| `XXHASH64(x, ...)` | `Int64` | Deterministic 64-bit hash over one or more typed expressions. |
| `MD5(x)` / `SHA256(x)` | `Utf8` | Lowercase hex digest of text or binary input. |
| `BASE64_ENCODE(x)` | `Utf8` | Standard Base64 encoding of text or binary input. |
| `BASE64_DECODE(s)` / `TRY_BASE64_DECODE(s)` | `Binary` | Decodes Base64 text (`TRY_BASE64_DECODE` returns `NULL` on malformed input). |
| `UUID()` / `UUID_V7()` | `Utf8` | Per-row RFC 9562 v4 random or v7 time-ordered UUID text. |
| `TYPEOF(expr)` | `Utf8` | Bound SQL type name of `expr`. |
| `CURRENT_DATABASE()` / `CURRENT_CATALOG` | `Utf8` | Active session catalog name (`'memory'` when unqualified). |
| `CURRENT_SCHEMA` / `CURRENT_SCHEMA()` | `Utf8` | Active session schema/namespace name (`'default'` when unqualified). |
| `CURRENT_SCHEMAS(include_implicit)` | `Variant` | `Variant` string array of active search-path schemas (prepends `'pg_catalog'` when `include_implicit` is `TRUE`). |
| `CURRENT_SETTING(name[, missing_ok])` | `Utf8` | Effective session or compatibility setting value (`NULL` when unknown and `missing_ok` is `TRUE`). |
| `CURRENT_USER` / `SESSION_USER` / `USER` | `Utf8` | Active session user name. |
| `VERSION()` | `Utf8` | Server compatibility version banner. |
| `GROUPING(c1, ...)` | `Int64` | Bitmask (`1..=63` columns) identifying super-aggregate rows in `ROLLUP` / `CUBE` / `GROUPING SETS`. |

## Array, Map & Variant

SQL array subscripts (`arr[1]`) are 1-based; JSONPath indices (`'$.a[0]'`) are 0-based.

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `[a, b, ...]` / `ARRAY(a, b, ...)` / `ARRAY[a, b, ...]` | `Variant` | Constructs a `Variant` array. |
| `x <op> ANY\|SOME\|ALL(arr)` | `Boolean` | Standard SQL quantified comparison (`=`, `<>`, `<`, `<=`, `>`, `>=`) against elements of a `Variant` array with SQL 3VL semantics. |
| `ARRAY_ELEMENT(arr, idx)` / `arr[idx]` | `Variant` | 1-based element lookup (`0` returns `NULL`, negative counts from end). |
| `ARRAY_SLICE(arr, start, end)` / `arr[start:end]` | `Variant` | 1-based inclusive array slice. |
| `ARRAY_LENGTH(v)` | `Int64` | Element count of a `Variant` array (`NULL` for non-arrays). |
| `ARRAY_CONTAINS(arr, val)` | `Boolean` | `TRUE` when `arr` contains `val` (errors on non-array `Variant`). |
| `ARRAY_POSITION(arr, val)` | `Int64` | 1-based index of first match, or `NULL` when absent. |
| `ARRAY_CONCAT(a, b[, ...])` | `Variant` | Concatenates two or more `Variant` arrays. |
| `ARRAY_COMPACT(arr)` | `Variant` | Drops JSON `null` elements while preserving order. |
| `ARRAY_DISTINCT(arr)` | `Variant` | Deduplicates array elements preserving first-seen order. |
| `ARRAY_SORT(arr[, 'ASC' \| 'DESC'])` | `Variant` | Sorts array elements under deterministic total order. |
| `ARRAY_TO_STRING(arr, sep)` | `Utf8` | Joins non-`null` elements as text separated by `sep`. |
| `ARRAYS_OVERLAP(a, b)` | `Boolean` | `TRUE` when two arrays share at least one non-`null` element. |
| `RANGE(start, stop[, step])` | `Variant` | Scalar integer array over `[start, stop)`. |
| `GENERATE_SERIES(start, stop[, step])` | `Variant` | Scalar integer array over `[start, stop]` (inclusive). |
| `MAP(keys, values)` | `Variant` | Builds a `Variant` object from equal-length arrays of unique non-null scalar keys and values. |
| `JSON_OBJECT([k1, v1, ...])` | `Variant` | Builds a `Variant` object from key/value pairs (`0` args returns `{}`; `NULL` values become JSON `null`). |
| `JSON_SET(v, path, val[, ...])` | `Variant` | Inserts or updates values along rooted `'$.a.b[0]'` paths. |
| `JSON_REMOVE(v, path[, ...])` | `Variant` | Removes object fields or array elements along rooted `'$.a.b[0]'` paths. |
| `STRIP_NULL_VALUES(v)` | `Variant` | Recursively removes object keys whose value is JSON `null`. |
| `JSON_VALID(x)` | `Boolean` | `TRUE` when UTF-8 text is valid RFC 8259 JSON (or non-null `Variant`). |
| `PARSE_JSON(s)` / `TRY_PARSE_JSON(s)` | `Variant` | Parses JSON text into `Variant`. |
| `TO_JSON(v)` | `Utf8` | Serializes `Variant` to compact UTF-8 JSON. |
| `v['key']` / `JSON_EXTRACT(v, path)` | `Variant` | Direct field lookup or rooted JSONPath lookup (`'$.a.b[0]'`, `'$["a.b"][-1]'`). |
| `VARIANT_TYPEOF(v)` | `Utf8` | Runtime tag: `"null"`, `"boolean"`, `"integer"`, `"float"`, `"decimal"`, `"date"`, `"timestamp"`, `"varchar"`, `"binary"`, `"array"`, or `"object"`. |
| `OBJECT_KEYS(v)` | `Variant` | Sorted `Variant` array of object keys (`NULL` for non-objects). |

## Aggregate Functions

Every aggregate accepts `FILTER (WHERE predicate)`. Single-argument aggregates also accept `DISTINCT` (except `COUNT_IF` and ordered-set `WITHIN GROUP` aggregates).

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `COUNT(*)` / `COUNT(x)` | `Int64` | Total input rows (`*`) or non-`NULL` values (`x`). |
| `COUNT(DISTINCT x)` / `COUNT_DISTINCT(x)` | `Int64` | Distinct non-`NULL` value count. |
| `COUNT_IF(cond)` | `Int64` | Rows where Boolean `cond` is `TRUE`. |
| `SUM(x)` | Widened numeric | Signed integers → `Int64`, unsigned → `UInt64`, `Decimal(_, s)` → `Decimal(38, s)`, floats → `Float64`. |
| `AVG(x)` | `Float64` | Arithmetic mean of non-`NULL` values. |
| `MIN(x)` / `MAX(x)` | Same as `x` | Minimum or maximum under total ordering. |
| `ANY_VALUE(x)` | Same as `x` | Arbitrary non-`NULL` value from the group. |
| `BOOL_AND(x)` / `EVERY(x)` | `Boolean` | Logical AND across non-`NULL` booleans. |
| `BOOL_OR(x)` | `Boolean` | Logical OR across non-`NULL` booleans. |
| `ARG_MAX(val, ord)` / `MAX_BY(val, ord)` | Type of `val` | `val` at the row with maximum non-`NULL` `ord`. |
| `ARG_MIN(val, ord)` / `MIN_BY(val, ord)` | Type of `val` | `val` at the row with minimum non-`NULL` `ord`. |
| `STRING_AGG(x[, sep] [ORDER BY ...])` / `LISTAGG(...)` | `Utf8` | Concatenates non-`NULL` strings. |
| `ARRAY_AGG(x [IGNORE NULLS \| RESPECT NULLS] [ORDER BY ...] [LIMIT k])` | `Variant` | Collects group values into a `Variant` array (`NULL` on empty group; `k > 0`). |
| `JSON_ARRAYAGG(x [...])` | `Variant` | Alias of `ARRAY_AGG` converting SQL `NULL` elements to JSON `null` unless `IGNORE NULLS` is set. |
| `JSON_OBJECT_AGG(k, v [IGNORE NULLS \| RESPECT NULLS])` | `Variant` | Collects `(k, v)` pairs into a `Variant` object (skips `k IS NULL`). |
| `BIT_AND_AGG(x)` / `BIT_OR_AGG(x)` / `BIT_XOR_AGG(x)` | Same integer type | Bitwise AND, OR, or XOR across non-`NULL` integers. |
| `APPROX_COUNT_DISTINCT(x[, rse])` | `Int64` | HyperLogLog distinct count (default `lg_k = 12`, or relative standard error `rse` in `[0.0040625, 0.26]`). |
| `APPROX_PERCENTILE(x, q)` | `Float64` | Mergeable t-digest quantile for `q` in `[0.0, 1.0]`. |
| `APPROX_QUANTILE(x, q)` | `Float64` | Bit-reproducible approximate quantile independent of thread count and partition merge order. See [Reproducible quantiles](#reproducible-quantiles). |
| `APPROX_QUANTILES(x, [q1, q2, ...])` | `Variant` | Multi-quantile t-digest array in one pass. |
| `MEDIAN(x)` | `Float64` / temporal | 50th-percentile continuous median. |
| `PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY x [ASC \| DESC])` | `Float64` | Continuous interpolated percentile. |
| `PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY x)` | Type of `x` | Discrete percentile returning an observed value. |
| `MODE() WITHIN GROUP (ORDER BY x)` | Type of `x` | Most frequent non-`NULL` value in the group. |
| `STDDEV_SAMP(x)` / `STDDEV(x)` / `STDDEV_POP(x)` | `Float64` | Sample or population standard deviation. |
| `VAR_SAMP(x)` / `VARIANCE(x)` / `VAR_POP(x)` | `Float64` | Sample or population variance. |
| `SKEWNESS(x)` / `SKEWNESS_SAMP(x)` / `SKEWNESS_POP(x)` | `Float64` | Sample (`>= 3` rows, positive variance) or population skewness. |
| `KURTOSIS(x)` / `KURTOSIS_SAMP(x)` / `KURTOSIS_POP(x)` | `Float64` | Sample (`>= 4` rows, positive variance) or population excess kurtosis. |
| `CORR(y, x)` / `COVAR_POP(y, x)` / `COVAR_SAMP(y, x)` | `Float64` | Pearson correlation, population covariance, or sample covariance over non-`NULL` pairs. |

### Reproducible Quantiles

`APPROX_QUANTILE(x, q)` produces bit-identical `Float64` results regardless of thread count, worker count, or merge order (unlike `APPROX_PERCENTILE`, whose t-digest centroids can vary slightly with parallel merge topology). It estimates rank `floor(q * (n - 1))` within ~1% relative accuracy across 2,048 logarithmic buckets (~17 orders of magnitude, doubling bucket width smoothly for wider ranges), returns exact `MIN` (`q = 0`) and `MAX` (`q = 1`), normalizes `-0.0` to `0.0`, and ignores `NULL`, `NaN`, and `±Infinity`.

## Window Functions

Window calls take `OVER ([window_name] [PARTITION BY ...] [ORDER BY ...] [frame])`. Windowed aggregates accept `FILTER (WHERE ...)`; `DISTINCT` and `GROUPS` frames are not supported inside `OVER`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `ROW_NUMBER()` | `Int64` | 1-based sequential row index in the partition. |
| `RANK()` / `DENSE_RANK()` | `Int64` | 1-based rank with (`RANK`) or without (`DENSE_RANK`) tie gaps. |
| `NTILE(n)` | `Int64` | Balanced 1-based bucket `1..=n` (`n > 0`). |
| `PERCENT_RANK()` / `CUME_DIST()` | `Float64` | Relative rank `(rank - 1) / (total - 1)` or cumulative distribution in `(0.0, 1.0]`. |
| `LAG(x[, offset[, default]]) [IGNORE \| RESPECT NULLS]` | Type of `x` | Value `offset` rows earlier (default `1`, `NULL`; null modifier accepted inside or after `()`). |
| `LEAD(x[, offset[, default]]) [IGNORE \| RESPECT NULLS]` | Type of `x` | Value `offset` rows later (default `1`, `NULL`). |
| `FIRST_VALUE(x)` / `LAST_VALUE(x)` `[IGNORE \| RESPECT NULLS]` | Type of `x` | First or last value in the active frame. |
| `NTH_VALUE(x, n) [IGNORE \| RESPECT NULLS]` | Type of `x` | 1-based `n`-th (`n > 0`) value in the active frame. |
| `COUNT(*)` / `COUNT(x)` / `COUNT_IF(cond)` / `SUM(x)` / `AVG(x)` / `MIN(x)` / `MAX(x)` | Aggregate return type | Windowed aggregate over the active frame. |

Supported frames:
- `ROWS BETWEEN <start> AND <end>` (`UNBOUNDED PRECEDING`, `<n> PRECEDING`, `CURRENT ROW`, `<n> FOLLOWING`, `UNBOUNDED FOLLOWING`).
- `RANGE BETWEEN <start> AND <end>` supporting `UNBOUNDED`, `CURRENT ROW`, numeric `<offset>` on a single numeric `ORDER BY` key, and `INTERVAL` `<offset>` on a single `DATE` or `TIMESTAMP` `ORDER BY` key.

## Table Functions

Table functions appear in `FROM` clauses and joins. Named arguments accept either `key => value` or `key = value`.

### Canonical `read_<format>` Readers

See [Parquet, Iceberg, CSV & JSONL](../formats/open-formats.md) for format details and remote URI schemes.

| Table Function | Accepted Arguments & Options | Description |
| --- | --- | --- |
| `read_parquet(path[, filename => bool])` | `path` (`uri` / `location`), `filename` | Scans Parquet files, globs, or Hive-partitioned directories with schema unioning and row-group/page/Bloom pruning. |
| `read_csv(path[, ...])` | `delimiter`, `quote`, `escape`, `header`, `sample_size`, `all_varchar`, `columns` (`types`), `null_padding`, `nullstr` (`null`), `ignore_errors`, `filename` | Scans plain, `.gz`, or `.zst` CSV files (or `'-'` for `stdin`). |
| `read_tsv(path[, ...])` | Same options as `read_csv` (default `delimiter => '\t'`) | Scans plain, `.gz`, or `.zst` TSV files. |
| `read_jsonl(path[, ...])` | `ignore_errors`, `filename` | Scans JSONL/NDJSON, multiline JSON objects, or JSON arrays (plain, `.gz`, `.zst`, or `'-'`). |
| `read_avro(path[, filename => bool])` | `path` (`uri` / `location`), `filename` | Scans Apache Avro Object Container Files (`null`, `deflate`, `snappy`, `zstandard`). |
| `read_goose(path)` | `path` (`uri` / `location`) | Scans an experimental single-table `.goose` columnar file or glob. |
| `read_iceberg(path[, ...])` | `path`, plus at most one selector: `snapshot_id` (`snapshot`, or 2nd positional arg), `branch`, or `tag` | Scans an Apache Iceberg v1–v3 table directory at its current head or a pinned snapshot, branch, or tag. |
| `read_<driver>(path[, ...])` | Custom `key => 'value'` string options | Invokes a registered custom `TableSource` format plugin. |

### Iceberg Integration Table Functions

Pass either a mounted Iceberg table name (`'lake.sales.orders'`) or a direct table directory/object-store URI (`'s3://warehouse/sales/orders'`) as `target`:

| Table Function | Output Schema | Description |
| --- | --- | --- |
| `iceberg_snapshots(target)` | `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` (`Variant`) | Committed snapshots in table metadata, including `goose.*` compaction health watermarks in `summary`. |
| `iceberg_history(target)` | `made_current_at`, `snapshot_id`, `parent_id`, `is_current_ancestor` | Snapshot log and current-head ancestry flag. |
| `iceberg_files(target)` | `content`, `file_path`, `file_format`, `spec_id`, `partition`, `record_count`, `file_size_in_bytes`, `column_sizes`, `value_counts`, `null_value_counts`, `nan_value_counts`, `lower_bounds`, `upper_bounds`, `split_offsets`, `equality_ids`, `referenced_data_file` | Live data files (`content = 0`), position/Puffin DV delete files (`content = 1`), and equality delete files (`content = 2`) at the current snapshot. |
| `iceberg_manifests(target)` | `content`, `path`, `length`, `partition_spec_id`, `added_snapshot_id`, `added_data_files_count`, `existing_data_files_count`, `deleted_data_files_count`, `added_rows_count`, `existing_rows_count`, `deleted_rows_count`, `partition_summaries` | Manifest files in the current snapshot's manifest list. |
| `iceberg_partitions(target)` | `partition`, `spec_id`, `record_count`, `file_count`, `total_data_file_size_in_bytes`, `position_delete_record_count`, `position_delete_file_count`, `equality_delete_record_count`, `equality_delete_file_count`, `last_updated_at`, `last_updated_snapshot_id` | Aggregated live file, row, byte, and delete counts per partition key. |
| `iceberg_diff(target, from_version, to_version)` | Target (`to_version`) columns plus `_file` (`VARCHAR`), `_pos` (`BIGINT`), `_weight` (`BIGINT`) | Row-level delta between two snapshots (`+1` added, `-1` deleted; `from_snapshot_id` / `to_snapshot_id` or `NULL` also accepted). |

### Series, Array Expansion & Sample Generators

| Table Function | Arguments | Description |
| --- | --- | --- |
| `range([start, ]stop[, step])` | Constant `BIGINT` bounds, or `DATE`/`TIMESTAMP` bounds with `INTERVAL` `step` | Emits rows over half-open `[start, stop)` (default `start = 0`, `step = 1` or `1 day`). |
| `generate_series([start, ]stop[, step])` | Constant `BIGINT` bounds, or `DATE`/`TIMESTAMP` bounds with `INTERVAL` `step` | Emits rows over closed `[start, stop]` (inclusive). |
| `UNNEST(arr[, ...]) [WITH ORDINALITY]` | One or more `Variant` array expressions | Expands array elements into rows with optional 1-based `BIGINT` ordinality column. |
| `FLATTEN(v[, path])` | `Variant` expression and optional path string | Expands a `Variant` array or object (including `LATERAL FLATTEN(t.v)`) into `(key VARCHAR, index BIGINT, value VARIANT)`. |
| `sample(dataset, table)` / `sample_datasets()` / `sample_queries(dataset)` | Built-in `tpch`, `telemetry`, `market` | Generates built-in sample tables or lists sample catalog metadata (`CALL load_sample(...)` and `CALL sample_query(dataset, n)` materialize or execute benchmark queries). |
