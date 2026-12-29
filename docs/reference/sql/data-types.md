---
title: Data Types
description: GooseDB columnar SQL data types, literal syntax, checked arithmetic, safe TRY_* conversion helpers, bitwise operators, and semi-structured Variant accessors.
---

# Data Types

GooseDB executes over 64-byte aligned typed columnar vectors with checked integer and decimal arithmetic, UTC microsecond timestamps, raw binary buffers, and a binary `Variant` container for JSON, arrays, and maps.

## Quick Example

```sql
SELECT
  CAST('19.95' AS DECIMAL(10, 2)) * 3                      AS exact_total,
  HEX(X'deadbeef')                                         AS hex_str,
  DATE '2026-12-24' + INTERVAL '7 days'                    AS next_week,
  TIMESTAMP '2026-12-24T10:00:00+08:00'                    AS utc_instant,
  PARSE_JSON('{"svc":"api","ms":[12,18]}')['svc']::VARCHAR AS svc;
```

## Type Matrix

| Internal Type | SQL Names & Aliases | Storage & Semantics |
| --- | --- | --- |
| `Boolean` | `BOOLEAN`, `BOOL` | 1-bit validity/value bitmap; string casts accept `true`/`t`/`1` and `false`/`f`/`0` (case-insensitive). |
| `Int8` | `TINYINT`, `INT1` | Signed 8-bit integer (`-128 ..= 127`). |
| `Int16` | `SMALLINT`, `INT2`, `INT16` | Signed 16-bit integer (`-32,768 ..= 32,767`). |
| `Int32` | `INT`, `INTEGER`, `INT4`, `INT32` | Signed 32-bit integer. |
| `Int64` | `BIGINT`, `INT8`, `INT64` | Signed 64-bit integer. |
| `UInt8` | `UTINYINT`, `UINT8`, `TINYINT UNSIGNED` | Unsigned 8-bit integer (`0 ..= 255`). |
| `UInt16` | `USMALLINT`, `UINT16`, `SMALLINT UNSIGNED`, `INT2 UNSIGNED` | Unsigned 16-bit integer (`0 ..= 65,535`). |
| `UInt32` | `UINTEGER`, `UINT32`, `UINT`, `INT UNSIGNED`, `INTEGER UNSIGNED`, `INT4 UNSIGNED` | Unsigned 32-bit integer. |
| `UInt64` | `UBIGINT`, `UINT64`, `BIGINT UNSIGNED`, `INT8 UNSIGNED` | Unsigned 64-bit integer. |
| `Float32` | `REAL`, `FLOAT4`, `FLOAT32`, `FLOAT(1..=24)` | IEEE 754 binary32 floating-point number. |
| `Float64` | `FLOAT`, `DOUBLE`, `DOUBLE PRECISION`, `FLOAT64`, `FLOAT8`, `FLOAT(25..=53)` | IEEE 754 binary64 floating-point number. |
| `Decimal(p, s)` | `DECIMAL[(p[, s])]`, `NUMERIC[(p[, s])]`, `DEC[(p[, s])]` | 128-bit scaled fixed-point integer (`1 <= p <= 38`, `0 <= s <= p`). Bare `DECIMAL` / `NUMERIC` binds as `DECIMAL(38, 0)`; omitted scale defaults to `0`. |
| `Utf8` | `VARCHAR[(n)]`, `CHAR[(n)]`, `CHARACTER`, `CHARACTER VARYING`, `TEXT`, `STRING` | Unbounded UTF-8 text (`16-byte` German-style `StringView` inline `<= 12 B`, `16 MiB` value ceiling). Optional `(n)` length modifiers are accepted for compatibility without truncation or space-padding. |
| `Binary` | `BINARY[(n)]`, `VARBINARY[(n)]`, `BYTEA`, `BLOB` | Unbounded byte sequence; hex literal `X'deadbeef'`. Optional `(n)` length modifiers are accepted without truncation or zero-padding. |
| `Date32` | `DATE` | Signed 32-bit days since `1970-01-01` (`DATE 'YYYY-MM-DD'`). |
| `TimestampMicros` | `TIMESTAMP[(6)]`, `TIMESTAMPTZ[(6)]` | Signed 64-bit UTC microseconds since `1970-01-01 00:00:00Z`. Input literals accept up to 9 fractional digits (truncated to microseconds), `T`/`t` separators, and optional offsets (`Z`, `±HH`, `±HHMM`, `±HH:MM`) normalized to UTC on ingest. |
| `Variant` | `VARIANT`, `JSON`, `JSONB` | Self-describing binary container holding JSON scalars, arrays, or objects with sorted unique keys. |
| `Null` | `NULL` | Untyped `NULL` literal; adopts any target type during binding. |

### Literal Binding

- Integer literals within signed 64-bit range bind as `Int64`; larger integer literals and fixed-point literals (`12.34`) bind as `Decimal(p, s)`.
- Scientific-notation literals (`1e5`, `2.5E-3`) bind as `Float64`.
- `X'...'` binds as `Binary`, `DATE '...'` as `Date32`, and `TIMESTAMP '...'` / `TIMESTAMPTZ '...'` as `TimestampMicros`.
- Standalone `TIME '...'` literals are not a scalar SQL type (Iceberg `TIME(6)` table columns map to `BIGINT` microseconds since midnight; quote `"time"` if used as an alias after a column identifier).

## Type Promotion & Total Ordering

For full multi-argument coercion rules across `CASE`, `COALESCE`, `IN`, `VALUES`, set operations, and `DIV` vs. `/`, see [Type Coercion Rules](./type-rules.md).

- **Integers**: Same-sign integers widen to the wider bit width. Mixing unsigned and signed integers widens to the smallest signed integer containing both ranges, or to `Decimal(20, 0)` when combining `UInt64` with any signed integer.
- **Decimals & floats**: Decimal `+`, `-`, `*`, and `%` use wide intermediates with half-away-from-zero rounding; `/` converts integer and decimal operands to `Float64`, while `DIV` computes an exact truncated integer/decimal quotient. Comparisons between `Int64` / `UInt64` / `Decimal` and floats evaluate without 53-bit integer precision loss.
- **Canonical float ordering**: `-0.0` compares equal to `+0.0`, and all `NaN` bit patterns compare equal to each other and sort above `+Infinity` across comparisons, joins, `GROUP BY`, `DISTINCT`, and `ORDER BY`.

## Checked Overflow, Casts & Safe Helpers

- Arithmetic operators (`+`, `-`, `*`, `/`, `%`, unary `-`) and math built-ins (`ABS`, `ROUND`) check overflow (`SQLSTATE 22003`) and division by zero (`SQLSTATE 22012`). Applying unary `-` to an unsigned integer fails at bind time.
- Casting `Float32`, `Float64`, or `Decimal` to an integer rounds half-away-from-zero and errors if out of range; apply `TRUNC(x)::BIGINT` to truncate toward zero.
- `CAST(x AS T)` (or `x::T`) raises an error on malformed text, non-finite floats (when targeting integer/decimal), or overflow; `TRY_CAST(x AS T)` returns SQL `NULL`.
- Error-tolerant scalar helpers avoid query failure on dirty inputs or zero divisors: `TRY_CAST`, `TRY_PARSE_JSON`, `TRY_STRPTIME`, `TRY_BASE64_DECODE`, `DIV0(a, b)`, `NULLIFZERO(x)`, and `ZEROIFNULL(x)`.

```sql
SELECT DIV0(100, d) AS z_div, 100 / NULLIFZERO(d) AS null_div, TRY_CAST('bad' AS INT) AS bad_int
FROM (VALUES (0), (5)) AS t(d);
```

## Bitwise & Null-Safe Operators

- **Bitwise operators**: `&` (AND), `|` (OR), `^` / `#` (XOR), `<<` (left shift), `>>` (arithmetic/logical right shift), and unary `~` (NOT) operate on integer types (cast mixed signed + `UInt64` operands explicitly). Negative shift counts or shifts `>= bit_width` fail with overflow.
- **Null-safe comparisons**: `a IS DISTINCT FROM b` and `a IS NOT DISTINCT FROM b` treat two `NULL`s as equal and always return a non-null `Boolean`.

## Semi-Structured `Variant`

`Variant` stores nested objects, arrays, and typed scalars without requiring an upfront schema. See [Functions — Array, Map & Variant](./functions.md#array-map-variant) for the complete function table.

| Expression | Result Type | Behavior |
| --- | --- | --- |
| `PARSE_JSON(text)` / `TRY_PARSE_JSON(text)` | `Variant` | Parses RFC 8259 JSON text (`TRY_PARSE_JSON` returns `NULL` on malformed JSON). |
| `v['key']` | `Variant` | Case-sensitive object field lookup; cast (`v['key']::VARCHAR`, `v['key']::BIGINT`) to extract SQL scalars (JSON `null` casts to SQL `NULL`). |
| `v[1]` / `v[-1]` / `v[1:3]` | `Variant` | 1-based array element lookup or inclusive slice (`v[0]` returns SQL `NULL`; negative indices count from the end). |
| `JSON_EXTRACT(v, '$.a.b[0]')` | `Variant` | 0-based JSONPath extraction supporting quoted keys (`$['a.b']`) and negative array indices (`[-1]`). |
| `TO_JSON(v)` | `Utf8` | Serializes `Variant` back to compact UTF-8 JSON text (JSON `null` becomes `'null'`). |

Standalone Parquet exports write `Variant` columns as UTF-8 JSON `BYTE_ARRAY` leaves annotated with `LogicalType::Json`, whereas writes to Apache Iceberg tables with structured `struct` / `list` / `map` schemas shred `Variant` values into native typed Parquet columns with field IDs and per-leaf statistics.
