# Functions Reference

GooseDB provides vectorized scalar, aggregate, window, and table functions across numeric, string, temporal, binary, and semi-structured `Variant` columns. See [SQL Type Rules](./type-rules.md) for overload resolution and implicit widening, and [Query Syntax](./queries.md) for clause grammar.

**Quick Jump:** [Numeric & Math](#numeric-math) · [String, Binary & Regex](#string-binary-regex) · [Date, Timestamp & Time-Series](#date-timestamp-time-series) · [Conditional, Null, Type, Hash & Encoding](#conditional-null-type-hash-encoding) · [Array, Map & Variant](#array-map-variant) · [Aggregate Functions](#aggregate-functions) · [Window Functions](#window-functions) · [Table Functions](#table-functions)

## Quick Runnable Examples

```sql
-- Numeric & safe arithmetic
SELECT 7 DIV 2 AS quot, MOD(-7, 2) AS rem, ROUND(12.345, 2) AS rounded, DIV0(10, 0) AS safe_div;
-- -> 3, -1, 12.35, 0

-- String, regex & binary
SELECT SPLIT_PART('us-east-1', '-', 2) AS region_part,
       REGEXP_EXTRACT('order_2026_09', 'order_([0-9]{4})', 1) AS yr,
       OCTET_LENGTH(UNHEX('deadbeef')) AS bytes;
-- -> 'east', '2026', 4

-- Temporal & time-series binning (UTC)
SELECT DATE_BIN(INTERVAL '15 minutes', TIMESTAMP '2026-12-24 09:22:10') AS bucket,
       DATE_DIFF('day', DATE '2026-12-01', DATE '2026-12-24') AS days;
-- -> 2026-12-24 09:15:00, 23

-- Semi-structured Variant & MAP
SELECT OBJECT_KEYS(PARSE_JSON('{"b":2,"a":1}')) AS keys,
       JSON_EXTRACT(PARSE_JSON('{"items":[10,20,30]}'), '$.items[-1]')::INT AS last_item;
-- -> ["a","b"], 30
```

## Numeric & Math

Arithmetic functions check integer and decimal overflow (`SQLSTATE 22003`) and division by zero (`22012`). Mixed exact and floating-point operands widen to `Float64`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `ABS(x)` | Same as `x` | Checked absolute value (overflows on minimum signed integers). |
| `ROUND(x[, digits])` | Same numeric type | Rounds to `digits` fractional places (default `0`), breaking ties half-away-from-zero. |
| `TRUNC(x)` | Same numeric type | Truncates fractional digits toward zero. |
| `FLOOR(x)` | Same numeric type | Largest integer value less than or equal to `x`. |
| `CEIL(x)` / `CEILING(x)` | Same numeric type | Smallest integer value greater than or equal to `x`. |
| `SIGN(x)` | Same numeric or float type | Returns `-1`, `0`, or `1` according to the sign of `x` (preserves `NaN` on floats). |
| `MOD(a, b)` / `a % b` | Common numeric type | Checked division remainder with the dividend's sign (`-7 % 2 = -1`). |
| `a DIV b` | Common integer or `Decimal` | Exact integer quotient truncated toward zero (`Decimal(20, 0)` for signed + `UInt64`; `Decimal(38, 0)` when a `Decimal` operand is present). |
| `POWER(x, y)` / `POW(x, y)` | `Float64` | Raises `x` to the power `y`. |
| `SQRT(x)` | `Float64` | Square root of `x`. |
| `EXP(x)` | `Float64` | Exponential `e^x`. |
| `LN(x)` | `Float64` | Natural logarithm (base `e`). |
| `LOG10(x)` | `Float64` | Base-10 logarithm. |
| `LOG2(x)` | `Float64` | Base-2 logarithm. |

## String, Binary & Regex

Character positions in `SUBSTR`, `LEFT`, `RIGHT`, and `LENGTH` count Unicode scalar values rather than UTF-8 bytes. Regular expressions enforce a `2 MiB` compiled automaton limit.

### String & Binary Functions

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `UPPER(s)` | `Utf8` | Converts Unicode characters to uppercase. |
| `LOWER(s)` | `Utf8` | Converts Unicode characters to lowercase. |
| `LENGTH(x)` / `CHAR_LENGTH(s)` | `Int64` | Counts Unicode scalar values for text inputs, or byte length for `Binary`. |
| `ASCII(text)` | `Int32` | Returns the first Unicode code point or zero for empty text. |
| `CHR(code)` | `Utf8` | Converts a nonzero Unicode scalar value to one character. Invalid values raise an error. |
| `OCTET_LENGTH(x)` | `Int64` | Counts raw UTF-8 or binary bytes. |
| `LEFT(s, n)` | `Utf8` | First `n` characters (`0` returns `""`; negative `n` drops `\|n\|` trailing characters). |
| `RIGHT(s, n)` | `Utf8` | Last `n` characters (`0` returns `""`; negative `n` drops `\|n\|` leading characters). |
| `SUBSTR(s, pos[, len])` / `SUBSTRING(...)` | `Utf8` | Substring clipped to `s`. Position `1` is the first character, `0` is immediately before it, and `-1` is the last character. |
| `TRIM(s)` / `LTRIM(s)` / `RTRIM(s)` | `Utf8` | Strips both, leading, or trailing whitespace (or specified trim characters in `TRIM`). |
| `LPAD(s, len[, pad])` | `Utf8` | Left-pads or truncates `s` to `len` characters (default pad `' '`). |
| `RPAD(s, len[, pad])` | `Utf8` | Right-pads or truncates `s` to `len` characters (default pad `' '`). |
| `REVERSE(s)` | `Utf8` | Reverses Unicode scalar values in `s`. |
| `REPEAT(s, n)` | `Utf8` | Repeats `s` `n` times. |
| `CONCAT(a, ...)` | `Utf8` | Concatenates arguments, skipping `NULL` values. |
| `a \|\| b` | `Utf8` | Strict `Utf8` concatenation that propagates `NULL`. |
| `CONCAT_WS(sep, a, ...)` | `Utf8` | Joins non-`NULL` arguments with `sep` (`NULL` separator returns `NULL`). |
| `REPLACE(s, from, to)` | `Utf8` | Replaces all non-overlapping occurrences of `from` with `to`. |
| `SPLIT_PART(s, delim, index)` | `Utf8` | Returns the 1-based token from splitting `s` on `delim` (negative indices count from the end). |
| `STRING_SPLIT(s, delim)` | `Variant` | Splits `s` on `delim` into a `Variant` array of strings. |
| `STARTS_WITH(s, prefix)` | `Boolean` | Returns `TRUE` when `s` begins with `prefix`. |
| `ENDS_WITH(s, suffix)` | `Boolean` | Returns `TRUE` when `s` ends with `suffix`. |
| `CONTAINS(s, needle)` | `Boolean` | Returns `TRUE` when `needle` occurs anywhere in `s`. |
| `STRPOS(s, sub)` / `INSTR(s, sub)` | `Int64` | 1-based character index of the first match, or `0` when absent (SQL `POSITION(sub IN s)` is also supported). |
| `HEX(x)` | `Utf8` | Encodes `Binary`, `Utf8`, or integer input as hexadecimal text. |
| `UNHEX(s)` | `Binary` | Decodes an even-length hexadecimal string into `Binary`. |

### Pattern Matching & Regular Expressions

Regex functions accept optional flag characters `'i'` (case-insensitive) and `'c'` (case-sensitive), plus `'g'` (global replacement) in `REGEXP_REPLACE`.

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `s [NOT] LIKE pat [ESCAPE c]` | `Boolean` | Case-sensitive SQL wildcard match (`%` any sequence, `_` single character). |
| `s [NOT] ILIKE pat [ESCAPE c]` | `Boolean` | Case-insensitive SQL wildcard match. |
| `s ~ pat` / `s !~ pat` | `Boolean` | Case-sensitive regular expression match / negated match. |
| `s ~* pat` / `s !~* pat` | `Boolean` | Case-insensitive regular expression match / negated match. |
| `REGEXP_LIKE(s, pat[, flags])` | `Boolean` | Returns `TRUE` if `pat` matches `s` (alias: `REGEXP_MATCHES`). |
| `REGEXP_EXTRACT(s, pat[, group[, flags]])` | `Utf8` | Extracts capture `group` (default `0` for the whole match), or `""` / `NULL` on no match. |
| `REGEXP_REPLACE(s, pat, repl[, flags])` | `Utf8` | Replaces the first match (or every match when `flags` includes `'g'`) with `repl`. |

## Date, Timestamp & Time-Series

All temporal types and functions operate in UTC. Arithmetic accepts compound intervals such as `DATE '2024-01-31' + INTERVAL '1 month 2 days'`.

| Function / Expression | Return Type | Description |
| --- | --- | --- |
| `NOW()` / `CURRENT_TIMESTAMP` | `TimestampMicros` | Statement-level UTC timestamp in microseconds. |
| `CURRENT_DATE` | `Date32` | Statement-level UTC calendar date. |
| `EXTRACT(field FROM x)` / `DATE_PART(unit, x)` | `Int64` / `Float64` | Extracts `YEAR`, `QUARTER`, `MONTH`, `WEEK` (`ISOWEEK`), `DAY`, `DOY` (`DAYOFYEAR`), `DOW` (`DAYOFWEEK`), `ISODOW`, `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND`, `MICROSECOND`, or `EPOCH` (seconds as `Float64`). |
| `DATE_TRUNC(unit, x[, tz])` | `Date32` / `TimestampMicros` | Truncates `x` to `unit` (`week` aligns to ISO Monday); with `tz`, truncates in that time zone and returns the corresponding UTC `TimestampMicros`. |
| `CONVERT_TIMEZONE([src_tz, ]dst_tz, ts)` | `TimestampMicros` | Converts `ts` from `src_tz` (default UTC) to `dst_tz` using IANA names or fixed offsets. |
| `ts AT TIME ZONE tz` | `TimestampMicros` | Postfix time-zone conversion (single hop converts UTC to `tz`; left-to-right pairs `ts AT TIME ZONE src AT TIME ZONE dst` fold to `CONVERT_TIMEZONE(src, dst, ts)`). |
| `DATE_BIN(INTERVAL '...', ts[, origin])` | `TimestampMicros` | Bins `ts` into fixed interval strides aligned to `origin` (defaults to the Unix epoch `1970-01-01 00:00:00Z`). |
| `DATE_ADD(unit, count, x)` | `Date32` / `TimestampMicros` | Adds `count` units (identifier or string literal) to `x`. |
| `DATE_DIFF(unit, start, end)` | `Int64` | Signed boundary difference between `start` and `end` in `unit`. |
| `TO_DATE(s[, fmt])` | `Date32` | Parses an ISO date/timestamp string or formatted string into `Date32`. |
| `TO_TIMESTAMP(x[, fmt])` | `TimestampMicros` | Converts numeric Unix seconds, ISO text, or formatted text into `TimestampMicros`. |
| `EPOCH_MS(x)` | `Int64` | Milliseconds since Unix epoch (`1970-01-01 00:00:00Z`). |
| `MAKE_DATE(y, m, d)` | `Date32` | Constructs a validated calendar date. |
| `MAKE_TIMESTAMP(y, m, d, h, min, s)` | `TimestampMicros` | Constructs a validated UTC timestamp (fractional seconds supported). |
| `LAST_DAY(x[, unit])` | `Date32` | Last calendar day of the `month` (default), `quarter`, `year`, or ISO `week` containing `x`. |
| `x +/- INTERVAL '...'` | `Date32` / `TimestampMicros` | Adds or subtracts single or compound intervals. |
| `date +/- n` / `date1 - date2` | `Date32` / `Int64` | Shifts a `DATE` by `n` integer days, or subtracts two dates to produce `Int64` days. |
| `STRFTIME(x, fmt)` | `Utf8` | Formats a `Date32` or `TimestampMicros` value using `strftime` specifiers. |
| `STRPTIME(text, fmt)` / `TRY_STRPTIME(text, fmt)` | `TimestampMicros` | Parses `text` with `fmt`; `TRY_STRPTIME` returns `NULL` on malformed input. |
| `FROM_UNIXTIME(seconds)` | `TimestampMicros` | Converts Unix epoch seconds to a UTC `TimestampMicros`. |

## Conditional, Null, Type, Hash & Encoding

Conditional expressions unify branch types according to [SQL Type Rules](./type-rules.md). Use dedicated error-tolerant helpers (`TRY_CAST`, `TRY_PARSE_JSON`, `TRY_STRPTIME`, `TRY_BASE64_DECODE`, `DIV0`, `NULLIFZERO`, `ZEROIFNULL`) where row-level fallback semantics are required.

| Function / Expression | Return Type | Description |
| --- | --- | --- |
| `CASE [x] WHEN ... THEN ... [ELSE ...] END` | Common branch type | Searched or simple conditional expression (`ELSE` defaults to `NULL`). |
| `IF(cond, then_expr, else_expr)` | Common branch type | Three-argument shorthand for `CASE WHEN cond THEN then_expr ELSE else_expr END`. |
| `COALESCE(a, b, ...)` | Common argument type | Returns the first non-`NULL` argument, evaluating left to right. |
| `NULLIF(a, b)` | Type of `a` | Returns `NULL` when `a = b`, otherwise returns `a`. |
| `ZEROIFNULL(x)` / `NULLIFZERO(x)` | Type of `x` | Replaces numeric `NULL` with `0`, or numeric `0` with `NULL`. |
| `DIV0(a, b)` | `Float64` | Divides `a` by `b`, returning `0.0` when `b = 0` while propagating `NULL`. |
| `GREATEST(a, b, ...)` | Common argument type | Largest value across arguments (`NULL` rules follow common-type comparisons). |
| `LEAST(a, b, ...)` | Common argument type | Smallest value across arguments. |
| `CAST(x AS T)` / `x::T` | `T` | Checked type conversion; raises an error on overflow or invalid text. |
| `TRY_CAST(x AS T)` | `T` | Lossy-safe conversion that returns `NULL` when `CAST` would fail. |
| `XXHASH64(x, ...)` | `Int64` | Deterministic 64-bit hash across one or more expressions of any type. |
| `MD5(x)` / `SHA256(x)` | `Utf8` | Lowercase hexadecimal MD5 / SHA-256 digest of text or binary input. |
| `BASE64_ENCODE(x)` | `Utf8` | Standard Base64 encoding of text or binary input. |
| `BASE64_DECODE(s)` / `TRY_BASE64_DECODE(s)` | `Binary` | Decodes standard Base64 text (`TRY_BASE64_DECODE` returns `NULL` on invalid input). |
| `UUID()` / `UUID_V7()` | `Utf8` | Generates per-row RFC 9562 v4 or time-ordered v7 UUID strings. |
| `TYPEOF(expr)` | `Utf8` | Returns the bound GooseDB SQL type name of `expr`. |
| `GROUPING(c1, ...)` | `Int64` | Bitmask (1–63 columns) indicating which grouping columns are aggregated in `ROLLUP`, `CUBE`, or `GROUPING SETS`. |

## Array, Map & Variant

GooseDB represents arrays, maps, and JSON values with the binary `Variant` type. SQL bracket subscripts (`v[1]`) are 1-based, whereas `$[0]` JSON paths in `JSON_EXTRACT` are 0-based.

| Function / Operator | Return Type | Description |
| --- | --- | --- |
| `[a, b, ...]` | `Variant` | Constructs a `Variant` array literal. |
| `ARRAY_ELEMENT(arr, idx)` | `Variant` | 1-based array element lookup (same as `arr[idx]`; index `0` returns `NULL`, negative counts from the end). |
| `ARRAY_SLICE(arr, start, end)` | `Variant` | 1-based inclusive slice (same as `arr[start:end]`). |
| `ARRAY_LENGTH(v)` | `Int64` | Number of elements in a `Variant` array (`NULL` for non-arrays). |
| `ARRAY_CONTAINS(arr, val)` | `Boolean` | Returns `TRUE` when `arr` contains an element equal to `val` (SQL `NULL` returns `NULL`; errors on non-array `Variant`). |
| `ARRAY_POSITION(arr, val)` | `Int64` | 1-based position of the first element equal to `val`, or `NULL` when absent (errors on non-array `Variant`). |
| `ARRAY_CONCAT(a, b[, ...])` | `Variant` | Concatenates two or more `Variant` arrays in order (SQL `NULL` returns `NULL`; errors on non-array `Variant`). |
| `ARRAY_COMPACT(arr)` | `Variant` | Removes JSON `null` elements from a `Variant` array while preserving order (errors on non-array `Variant`). |
| `ARRAY_DISTINCT(arr)` | `Variant` | Deduplicates elements in a `Variant` array while preserving first-occurrence order (errors on non-array `Variant`). |
| `ARRAY_SORT(arr[, dir])` | `Variant` | Deterministically sorts a `Variant` array in `'ASC'` (default) or `'DESC'` total order (errors on non-array `Variant`). |
| `ARRAY_TO_STRING(arr, sep)` | `Utf8` | Joins non-`null` elements of a `Variant` array as text separated by `sep`, skipping JSON `null` elements (errors on non-array `Variant`). |
| `ARRAYS_OVERLAP(a, b)` | `Boolean` | Returns `TRUE` when two `Variant` arrays share at least one common non-`null` element (errors on non-array `Variant`). |
| `RANGE(start, stop[, step])` | `Variant` | Scalar generator building an integer `Variant` array over `[start, stop)`. |
| `GENERATE_SERIES(start, stop[, step])` | `Variant` | Scalar generator building an integer `Variant` array over `[start, stop]` (inclusive). |
| `MAP(keys, values)` | `Variant` | Builds a `Variant` object from equal-length key and value arrays (keys must be unique, non-null scalars). |
| `JSON_OBJECT([k1, v1, ...])` | `Variant` | Constructs a `Variant` object from alternating string keys and arbitrary values (0 arguments returns `{}`; SQL `NULL` keys raise an error; SQL `NULL` values become JSON `null`). |
| `JSON_SET(v, path, val[, ...])` | `Variant` | Creates or updates values along rooted `'$.a.b[0]'` paths on a `Variant` (`NULL` values write JSON `null`; missing intermediate containers or out-of-bounds indices leave the document unchanged; invalid paths raise an error). |
| `JSON_REMOVE(v, path[, ...])` | `Variant` | Removes object fields or array elements along rooted `'$.a.b[0]'` paths left to right (missing paths leave the document unchanged; invalid or root `'$'` paths raise an error). |
| `STRIP_NULL_VALUES(v)` | `Variant` | Recursively removes object fields whose value is JSON `null` (SQL `NULL` returns `NULL`). |
| `JSON_VALID(x)` | `Boolean` | Returns `TRUE` if UTF-8 text is valid RFC 8259 JSON (`FALSE` otherwise; non-null `Variant` returns `TRUE`; SQL `NULL` returns `NULL`). |
| `PARSE_JSON(text)` / `TRY_PARSE_JSON(text)` | `Variant` | Parses JSON text into `Variant` (`TRY_PARSE_JSON` returns `NULL` on invalid JSON). |
| `TO_JSON(v)` | `Utf8` | Serializes a `Variant` value to compact JSON text (JSON `null` becomes `'null'`). |
| `v['key']` | `Variant` | Direct literal key lookup without path parsing (cast with `::VARCHAR` to extract text). |
| `JSON_EXTRACT(v, path)` | `Variant` | Evaluates a JSONPath expression such as `'$.a.b[0]'` or `'$["a.b"][-1]'`. |
| `VARIANT_TYPEOF(v)` | `Utf8` | Returns `"null"`, `"boolean"`, `"integer"`, `"float"`, `"decimal"`, `"date"`, `"timestamp"`, `"varchar"`, `"binary"`, `"array"`, or `"object"`. |
| `OBJECT_KEYS(v)` | `Variant` | Sorted `Variant` array of keys for an object (`NULL` otherwise). |

## Aggregate Functions

Every aggregate function accepts a `FILTER (WHERE predicate)` suffix. Standard single-argument aggregates also accept `DISTINCT` (except `COUNT_IF` and ordered-set `WITHIN GROUP` aggregates).

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `COUNT(*)` / `COUNT()` / `COUNT(x)` | `Int64` | Counts input rows (`*` or 0-arg `COUNT()`) or non-`NULL` values (`x`). |
| `COUNT_DISTINCT(x)` | `Int64` | Counts distinct non-`NULL` values of `x` (shorthand for `COUNT(DISTINCT x)`). |
| `COUNT_IF(cond)` | `Int64` | Counts rows where Boolean `cond` evaluates to `TRUE` (`DISTINCT` disallowed). |
| `SUM(x)` | Widened numeric | Signed integers → `Int64`, unsigned → `UInt64`, `Decimal(_, s)` → `Decimal(38, s)`, floats → `Float64`. |
| `AVG(x)` | `Float64` | Arithmetic mean of non-`NULL` values. |
| `MIN(x)` / `MAX(x)` | Same as `x` | Minimum or maximum value under GooseDB total ordering. |
| `ANY_VALUE(x)` | Same as `x` | Arbitrary non-`NULL` value from the group. |
| `BOOL_AND(x)` / `EVERY(x)` | `Boolean` | Logical conjunction across non-`NULL` Boolean values. |
| `BOOL_OR(x)` | `Boolean` | Logical disjunction across non-`NULL` Boolean values. |
| `ARG_MAX(val, ord)` / `MAX_BY(val, ord)` | Type of `val` | Value of `val` at the row with the maximum non-`NULL` `ord`. |
| `ARG_MIN(val, ord)` / `MIN_BY(val, ord)` | Type of `val` | Value of `val` at the row with the minimum non-`NULL` `ord`. |
| `STRING_AGG(x[, sep])` / `LISTAGG(x[, sep])` | `Utf8` | Concatenates non-`NULL` strings (supports `ORDER BY` inside the call). |
| `ARRAY_AGG(x [IGNORE NULLS \| RESPECT NULLS] [ORDER BY ...] [LIMIT k])` | `Variant` | Collects group values into a `Variant` array (empty group returns `NULL`; `LIMIT k` requires `k > 0`). |
| `JSON_ARRAYAGG(x [...])` | `Variant` | Same function as `ARRAY_AGG`, with the same modifiers. SQL `NULL` inputs become JSON `null` unless `IGNORE NULLS` is given. |
| `JSON_OBJECT_AGG(k, v [IGNORE NULLS \| RESPECT NULLS])` | `Variant` | Collects `(k, v)` pairs into a `Variant` object (`k IS NULL` rows are skipped; `IGNORE NULLS` skips `v IS NULL`; empty group returns `NULL`). |
| `APPROX_COUNT_DISTINCT(x[, rse])` | `Int64` | HyperLogLog cardinality estimate (default `lg_k = 12`, or `rse` in `[0.0040625, 0.26]` selecting `lg_k` `4..=16`). |
| `APPROX_PERCENTILE(x, q)` | `Float64` | Approximate quantile for `q` in `[0.0, 1.0]` using a mergeable t-digest sketch (`NULL` ignored; empty group returns `NULL`). |
| `APPROX_QUANTILE(x, q)` | `Float64` | Approximate quantile whose result is bit-identical for every thread count, partitioning and merge order. See [Reproducible quantiles](#reproducible-quantiles). |
| `APPROX_QUANTILES(x, quantiles)` | `Variant` | Evaluates an array of quantiles `[q1, q2, ...]` in `[0.0, 1.0]` in one pass over a shared t-digest sketch, returning a `Variant` array (`NULL` on empty group). |
| `BIT_AND_AGG(x)` / `BIT_OR_AGG(x)` / `BIT_XOR_AGG(x)` | Same integer type as `x` | Bitwise AND, OR, or XOR across non-`NULL` signed or unsigned integer values (empty group returns `NULL`). |
| `MEDIAN(x)` | `Float64` / temporal | 50th-percentile interpolated value. |
| `PERCENTILE_CONT(q) WITHIN GROUP (ORDER BY x [ASC\|DESC])` | `Float64` | Ordered-set continuous interpolated percentile. |
| `PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY x)` | Type of `x` | Ordered-set discrete percentile returning an existing input value. |
| `MODE() WITHIN GROUP (ORDER BY x)` | Type of `x` | Most frequent non-`NULL` value in the group. |
| `STDDEV_SAMP(x)` / `STDDEV(x)` | `Float64` | Sample standard deviation. |
| `STDDEV_POP(x)` | `Float64` | Population standard deviation. |
| `SKEWNESS(x)` / `SKEWNESS_SAMP(x)` | `Float64` | Sample skewness. Requires three non-null values and positive variance. |
| `KURTOSIS(x)` / `KURTOSIS_SAMP(x)` | `Float64` | Sample excess kurtosis. Requires four non-null values and positive variance. |
| `SKEWNESS_POP(x)` / `KURTOSIS_POP(x)` | `Float64` | Population skewness or excess kurtosis. Returns `NULL` for empty or constant input. |
| `VAR_SAMP(x)` / `VARIANCE(x)` | `Float64` | Sample variance. |
| `VAR_POP(x)` | `Float64` | Population variance. |
| `CORR(y, x)` | `Float64` | Pearson correlation coefficient over rows where both `y` and `x` are non-`NULL`. |
| `COVAR_POP(y, x)` / `COVAR_SAMP(y, x)` | `Float64` | Population or sample covariance over non-`NULL` pairs. |

### Reproducible quantiles

`APPROX_QUANTILE(x, q)` returns the same bits however the input is split across threads and workers. `APPROX_PERCENTILE` can vary slightly between runs because its sketch depends on the order in which partial results merge.

- **Accuracy**: the result estimates the value at rank `floor(q * (n - 1))` of the `n` sorted inputs, without interpolating between neighbors. It is within 1% of that value while the group fits in 2,048 buckets, which cover about 17 orders of magnitude. For wider groups, bucket widths double until the group fits, and the error bound roughly doubles each time. The minimum (`q = 0`) and maximum (`q = 1`) are always exact.
- **Arguments**: `x` is numeric and `q` is a constant in `[0.0, 1.0]`. The result is `NULL` when `q` is `NULL` or the group has no finite values.
- **Special values**: `NULL`, `NaN` and infinite inputs are ignored, and `-0.0` counts as `0.0`.

## Window Functions

Window functions evaluate with `OVER ([window_name] [PARTITION BY ...] [ORDER BY ...] [frame])`. Windowed aggregates (`COUNT`, `COUNT_IF`, `SUM`, `AVG`, `MIN`, `MAX`) accept `FILTER (WHERE ...)`; `DISTINCT` and `GROUPS` frames are not supported inside `OVER`.

| Function / Signature | Return Type | Description |
| --- | --- | --- |
| `ROW_NUMBER()` | `Int64` | Sequential 1-based row index within the partition. |
| `RANK()` | `Int64` | 1-based rank with gaps on `ORDER BY` ties. |
| `DENSE_RANK()` | `Int64` | 1-based rank without gaps on `ORDER BY` ties. |
| `NTILE(n)` | `Int64` | Divides each partition into `n` (`n > 0`) balanced 1-based buckets, distributing any remainder across the first `total % n` buckets. |
| `PERCENT_RANK()` | `Float64` | Relative rank `(rank - 1) / (total - 1)`, or `0.0` for single-row partitions. |
| `CUME_DIST()` | `Float64` | Cumulative distribution `peer_group_end / total` in `(0.0, 1.0]`. |
| `LAG(x[, offset[, default]]) [IGNORE NULLS \| RESPECT NULLS]` | Type of `x` | Value of `x` `offset` rows earlier in the partition (default `offset = 1`, `default = NULL`; `IGNORE NULLS` skips `NULL` rows; modifier accepted inside or after parentheses). |
| `LEAD(x[, offset[, default]]) [IGNORE NULLS \| RESPECT NULLS]` | Type of `x` | Value of `x` `offset` rows later in the partition (default `offset = 1`, `default = NULL`; `IGNORE NULLS` skips `NULL` rows; modifier accepted inside or after parentheses). |
| `FIRST_VALUE(x) [IGNORE NULLS \| RESPECT NULLS]` | Type of `x` | First value of `x` in the current window frame (`IGNORE NULLS` skips `NULL` values; modifier accepted inside or after parentheses). |
| `LAST_VALUE(x) [IGNORE NULLS \| RESPECT NULLS]` | Type of `x` | Last value of `x` in the current window frame (`IGNORE NULLS` skips `NULL` values; modifier accepted inside or after parentheses). |
| `NTH_VALUE(x, n) [IGNORE NULLS \| RESPECT NULLS]` | Type of `x` | 1-based `n`-th (`n > 0`) value of `x` in the current window frame (`IGNORE NULLS` counts only non-`NULL` values; modifier accepted inside or after parentheses). |
| `COUNT(*)` / `COUNT(x)` / `COUNT_IF(cond)` | `Int64` | Windowed row or value count over the active frame. |
| `SUM(x)` / `AVG(x)` / `MIN(x)` / `MAX(x)` | Aggregate return type | Windowed aggregate over the active frame. |

Supported frame clauses:
- `ROWS BETWEEN <start> AND <end>` with `UNBOUNDED PRECEDING`, `<n> PRECEDING`, `CURRENT ROW`, `<n> FOLLOWING`, and `UNBOUNDED FOLLOWING`.
- `RANGE BETWEEN <start> AND <end>` with `UNBOUNDED PRECEDING`, `<offset> PRECEDING`, `CURRENT ROW`, `<offset> FOLLOWING`, and `UNBOUNDED FOLLOWING`, supporting numeric offsets on single numeric `ORDER BY` keys and `INTERVAL` offsets on single `DATE` or `TIMESTAMP` `ORDER BY` keys (`ASC`/`DESC`, `NULLS FIRST`/`LAST`).

## Table Functions

Table functions appear in `FROM` clauses and joins, and every registered scalar, aggregate, window, and table function is queryable via `SELECT * FROM system.functions`. Named options accept either `option => value` or `option = value`.

### Canonical `read_<format>` File & Table Readers

File readers accept local paths, globs (`*`, `?`, `**`), `-` (`stdin` for CSV/TSV/JSONL), and remote object-store URIs; see [Open Table & File Formats](../formats/open-formats.md) for format option details.

| Table Function | Arguments & Options | Description |
| --- | --- | --- |
| `read_parquet(path[, filename => bool])` | `path` (`uri` / `location`), `filename` | Scans Parquet files, globs, or Hive-partitioned directories with schema unioning and pruning. |
| `read_csv(path[, ...])` | `delimiter`, `quote`, `escape`, `header`, `sample_size`, `all_varchar`, `columns`/`types`, `null_padding`, `nullstr`/`null`, `ignore_errors`, `filename` | Scans plain, `.gz`, or `.zst` CSV files in parallel. |
| `read_tsv(path[, ...])` | Same options as `read_csv` (default `delimiter => '\t'`) | Scans plain, `.gz`, or `.zst` tab-separated text files. |
| `read_jsonl(path[, ...])` | `ignore_errors`, `filename` | Scans JSONL/NDJSON, multiline JSON objects, or JSON object arrays (plain, `.gz`, or `.zst`). |
| `read_avro(path[, filename => bool])` | `path` (`uri` / `location`), `filename` | Scans Apache Avro Object Container Files (`.avro`) supporting `null`, `deflate`, `snappy`, and `zstandard` codecs. |
| `read_goose(path[, table => name])` | `path`, `table` (or 2nd positional arg) | Scans a table inside a `.goose` columnar container file. |
| `read_iceberg(path[, ...])` | `path`, plus at most one selector: `snapshot_id` (`snapshot`, or 2nd positional arg), `branch`, or `tag` | Scans an Apache Iceberg v1–v3 table directory at the current snapshot or a pinned snapshot/branch/tag. |
| `read_<driver>(path[, ...])` | Custom `key => 'value'` options | Invokes a registered custom format plugin. |

### Iceberg Integration Table Functions

Pass either a mounted Iceberg table identifier (such as `'lake.sales.orders'` or `'orders'`) or a direct table directory/object-store URI as `target`:

| Table Function | Output Columns | Description |
| --- | --- | --- |
| `iceberg_snapshots(target)` | `committed_at`, `snapshot_id`, `parent_id`, `operation`, `manifest_list`, `summary` (`Variant`) | Lists committed snapshots in the table metadata, including `goose.*` compaction health watermarks inside `summary`. |
| `iceberg_history(target)` | `made_current_at`, `snapshot_id`, `parent_id`, `is_current_ancestor` | Lists the table's snapshot log and whether each entry is an ancestor of the current head snapshot. |
| `iceberg_files(target)` | `content`, `file_path`, `file_format`, `spec_id`, `partition`, `record_count`, `file_size_in_bytes`, `column_sizes`, `value_counts`, `null_value_counts`, `nan_value_counts`, `lower_bounds`, `upper_bounds`, `split_offsets`, `equality_ids`, `referenced_data_file` | Lists live data files (`content = 0`), position delete files / v3 Puffin DVs (`content = 1`), and equality delete files (`content = 2`) for the current snapshot. |
| `iceberg_manifests(target)` | `content`, `path`, `length`, `partition_spec_id`, `added_snapshot_id`, `added_data_files_count`, `existing_data_files_count`, `deleted_data_files_count`, `added_rows_count`, `existing_rows_count`, `deleted_rows_count`, `partition_summaries` | Lists manifest files referenced by the current snapshot's manifest list. |
| `iceberg_partitions(target)` | `partition`, `spec_id`, `record_count`, `file_count`, `total_data_file_size_in_bytes`, `position_delete_record_count`, `position_delete_file_count`, `equality_delete_record_count`, `equality_delete_file_count`, `last_updated_at`, `last_updated_snapshot_id` | Aggregates live file, row, byte, and delete counts per partition key. |
| `iceberg_diff(target, from_version, to_version)` | Target (`to_version`) table columns plus `_file` (`Utf8`), `_pos` (`Int64`), `_weight` (`Int64`) | Emits row-level incremental changes along an ancestor chain (`+1` added, `-1` deleted; `from_version` / `to_version` also accept `from_snapshot_id` / `to_snapshot_id` or `NULL`). |

### Series, Array Expansion & Sample Generators

| Table Function | Arguments & Options | Description |
| --- | --- | --- |
| `range([start, ]stop[, step])` | `Int64`, or `DATE`/`TIMESTAMP` with `INTERVAL` `step` | Emits rows over the half-open interval `[start, stop)` (default `start = 0`, `step = 1`). |
| `generate_series([start, ]stop[, step])` | `Int64`, or `DATE`/`TIMESTAMP` with `INTERVAL` `step` | Emits rows over the closed interval `[start, stop]` (inclusive of `stop`). |
| `UNNEST(arr[, ...]) [WITH ORDINALITY]` | One or more `Variant` array expressions | Expands array elements into rows, optionally appending a 1-based `Int64` ordinality column. |
| `FLATTEN(v[, path])` | `Variant` expression and optional path string | Expands a `Variant` array or object (supporting `FROM FLATTEN(...)` and `LATERAL FLATTEN(t.v)`) into `(key VARCHAR, index BIGINT, value VARIANT)` rows (arrays set `key = NULL` and 0-based `index`; objects set `key` and `index = NULL`; empty containers, scalars, and SQL `NULL` emit 0 rows). |
| `sample(dataset, table)` | Built-in `tpch`, `telemetry`, `market` workloads | Generates a built-in sample table on the fly (`sample_datasets()` and `sample_queries(dataset)` list catalog metadata; `CALL LOAD_SAMPLE(...)` and `CALL SAMPLE_QUERY(...)` materialize tables or execute benchmark queries). |
