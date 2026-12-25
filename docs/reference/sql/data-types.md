# Data Types & Expressions

GooseDB uses a typed columnar system with checked arithmetic, `Decimal128`, `Binary`, UTC temporal types, and binary `Variant`.

**Quick Jump:** [Type Matrix](#type-matrix) · [Type Promotion & Comparisons](#type-promotion-comparisons) · [Checked Overflow & Safe Helpers](#checked-overflow-casts-safe-helpers) · [Bitwise & Null-Safe Operators](#bitwise-null-safe-operators) · [Semi-Structured `Variant`](#semi-structured-variant)

## Runnable Examples

```sql
-- Typed literals: Decimal128, Binary, Date32, TimestampMicros (UTC), Variant
SELECT
  DECIMAL '19.95' * 3                             AS exact_total,   -- 59.85 (Decimal)
  HEX(X'deadbeef')                                AS hex_str,       -- 'DEADBEEF'
  DATE '2026-12-24' + INTERVAL '7 days'           AS next_week,     -- 2026-12-31
  TIMESTAMP '2026-12-24T10:00:00+08:00'           AS utc_instant,   -- 2026-12-24 02:00:00
  PARSE_JSON('{"svc":"api","ms":[12,18]}')['svc']::VARCHAR AS svc;  -- 'api'
```

## Type Matrix

| Data Type | SQL Names & Aliases | Storage & Semantics |
| --- | --- | --- |
| `Boolean` | `BOOLEAN`, `BOOL` | 1-bit bitmap; casts accept `true`/`t`/`1` and `false`/`f`/`0` |
| `Int8` | `TINYINT`, `INT1` | Signed 8-bit integer |
| `Int16` | `SMALLINT`, `INT2`, `INT16` | Signed 16-bit integer |
| `Int32` | `INT`, `INTEGER`, `INT4`, `INT32` | Signed 32-bit integer |
| `Int64` | `BIGINT`, `INT8`, `INT64` | Signed 64-bit integer |
| `UInt8` | `UTINYINT`, `UINT8`, `TINYINT UNSIGNED` | Unsigned 8-bit integer |
| `UInt16` | `USMALLINT`, `UINT16`, `SMALLINT UNSIGNED`, `INT2 UNSIGNED` | Unsigned 16-bit integer |
| `UInt32` | `UINTEGER`, `UINT32`, `UINT`, `INT UNSIGNED`, `INTEGER UNSIGNED`, `INT4 UNSIGNED` | Unsigned 32-bit integer |
| `UInt64` | `UBIGINT`, `UINT64`, `BIGINT UNSIGNED`, `INT8 UNSIGNED` | Unsigned 64-bit integer |
| `Float32` | `REAL`, `FLOAT4`, `FLOAT32`, `FLOAT(p)` for 1–24 bits | IEEE 754 32-bit float |
| `Float64` | `FLOAT`, `DOUBLE`, `DOUBLE PRECISION`, `FLOAT64`, `FLOAT8`, `FLOAT(p)` for 25–53 bits | IEEE 754 64-bit float |
| `Decimal(p, s)` | `DECIMAL`, `NUMERIC`, `DEC` | 128-bit scaled integer (`1 <= p <= 38`, `0 <= s <= p`). Bare `DECIMAL` / `NUMERIC` defaults to `DECIMAL(38, 0)`. Scale defaults to zero when omitted. |
| `Utf8` | `VARCHAR`, `VARCHAR(n)`, `CHAR`, `CHAR(n)`, `CHARACTER`, `CHARACTER VARYING`, `TEXT`, `STRING` | Unbounded UTF-8 string (inline `<= 12 B`; `16 MiB` result cap). Optional `(n)` length syntax is accepted for SQL compatibility and not enforced (no truncation or padding). |
| `Binary` | `BINARY`, `BINARY(n)`, `VARBINARY`, `VARBINARY(n)`, `BYTEA`, `BLOB` | Unbounded raw bytes; hex literal `X'...'`, displayed as `\x...`. Optional `(n)` length syntax is accepted for SQL compatibility and not enforced (no truncation or zero-padding). |
| `Date32` | `DATE` | Signed 32-bit days since `1970-01-01` (`DATE 'YYYY-MM-DD'`) |
| `TimestampMicros` | `TIMESTAMP`, `TIMESTAMPTZ` | Signed 64-bit UTC microseconds since epoch. Both type names accept an explicit precision of 6. Input accepts up to nine fractional digits (truncated to microseconds) and lowercase `t`/`z`. An omitted offset means UTC. An explicit offset (`Z`, `±HH`, `±HHMM`, or `±HH:MM`) is applied on input. Only the resulting UTC instant is stored. |
| `Variant` | `VARIANT`, `JSON`, `JSONB` | Binary semi-structured value with sorted unique object keys (parse JSON text with `PARSE_JSON` / `TRY_PARSE_JSON`) |
| `Null` | `NULL` literal | Coerces to any type |

Integer literals bind as `Int64`, decimal or >64-bit integer literals as `Decimal(p, s)`, scientific notation (`1e5`, `2.5E-3`) as `Float64`, `X'deadbeef'` as `Binary`, `DATE '2026-01-15'` as `Date32`, and `TIMESTAMP '2026-01-15 09:30:00.123456'` as `TimestampMicros`.

The binder rejects `TIME '12:00'` as an unsupported type. To alias a column named `time`, quote the target alias (`time AS "start"`).

## Type Promotion & Comparisons

For `CASE`, `COALESCE`, `IN`, `VALUES`, set operations, and `DIV` vs. `/`, see [SQL Type Rules](./type-rules.md).

- **Integer widening**: Same-signedness integers widen to the larger bit width. Mixed signed and unsigned integers widen to the next larger signed type when unsigned width `>=` signed width, or to **`Decimal(20, 0)`** when combining `UInt64` with signed integers.
- **Floats & `Decimal`**: Mixed floating-point and exact numeric arithmetic (`+`, `-`, `*`, `/`) produces `Float64`. `Int64`/`UInt64` vs. float comparisons evaluate without 53-bit truncation, and `Decimal` vs. integer comparisons use exact scaled coefficients. `Decimal` `+`, `-`, `*`, and `%` use 80-digit intermediates with half-away-from-zero rounding; `/` returns `Float64`, whereas `DIV` computes an exact integer quotient truncated toward zero.
- **Grouping & ordering floats**: `-0.0` canonicalizes to `+0.0`, and all `NaN` bit patterns compare equal and sort after `+Infinity`.

## Checked Overflow, Casts & Safe Helpers

- `+`, `-`, `*`, `/`, `%`, unary `-`, `ABS`, and `ROUND` check overflow (SQLSTATE `22003`) and division by zero (`22012`); unary `-` on unsigned types fails at bind time.
- Casting a float or decimal to an integer rounds to the nearest integer with ties away from zero, failing if the rounded value exceeds the target range. Use `TRUNC(x)::BIGINT` to truncate toward zero before casting.
- `CAST` / `::` fails on out-of-range or non-finite inputs, while `TRY_CAST` returns `NULL`.
- Dedicated error-tolerant scalar functions handle malformed input or zero divisors without wrapping arbitrary expressions: `TRY_CAST`, `TRY_PARSE_JSON`, `TRY_STRPTIME`, `TRY_BASE64_DECODE`, `DIV0`, `NULLIFZERO`, and `ZEROIFNULL`:

```sql
SELECT DIV0(100, d), 100 / NULLIFZERO(d), TRY_CAST('x' AS INT)
FROM (VALUES (0), (5)) AS t(d);
```

## Bitwise & Null-Safe Operators

- **Bitwise**: `&`, `|`, `^` / `#` (XOR), `<<`, `>>`, and unary `~` require integer operands (explicitly cast mixed signed + `UInt64` pairs). Negative shift counts or shifts `>= bit_width` raise an overflow error.
- **Null-safe equality**: `a IS DISTINCT FROM b` and `a IS NOT DISTINCT FROM b` always evaluate to non-null `Boolean` across filters and joins.

## Semi-Structured `Variant`

`Variant` stores JSON objects, arrays, and typed scalars in a binary container with sorted unique keys. For the complete table of JSON, array, and map built-ins, see [Functions Reference — Array, Map & Variant](./functions.md#array-map-variant).

Parquet exports store `Variant` values as UTF-8 JSON in a flat `BYTE_ARRAY` column with `LogicalType::Json` by default. Tools such as PyArrow can expose the values as UTF-8 strings. Readers that honor the annotation retain JSON semantics.

| Syntax | Result Type | Semantics |
| --- | --- | --- |
| `v['key']` | `Variant` | Case-sensitive field lookup (cast with `::VARCHAR` or numeric types as needed) |
| `v[1]` / `v[-1]` / `v[1:3]` | `Variant` | One-based SQL index or inclusive slice (index `0` yields SQL `NULL`) |

- **Parsing & serialization**: `PARSE_JSON(text)` and `TRY_PARSE_JSON(text)` return `Variant`; `TO_JSON(v)` serializes to `Utf8` (JSON `null` becomes `'null'`).
- **Path & field extraction**: `JSON_EXTRACT(v, path)` evaluates `$.a.b[0]` / `$['a.b'][-1]` returning `Variant`; `v['key']` accesses literal keys, and `CAST(v['key'] AS VARCHAR)` (or `v['key']::VARCHAR`) extracts text (yielding SQL `NULL` for JSON `null`).
- **Constructors & inspection**: `MAP(keys, values)` builds a `Variant` object from equal-length arrays of unique non-null scalar keys (`NULL` array → SQL `NULL`; `NULL` value elements → JSON `null`). `VARIANT_TYPEOF(v)` returns the runtime type tag (`'null'` for JSON `null`), `ARRAY_LENGTH(v)` returns `Int64`, and `OBJECT_KEYS(v)` returns a sorted key array.
