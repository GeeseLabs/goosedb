---
title: Type Coercion Rules
description: Deterministic bind-time SQL type coercion, variadic common-type widening, DIV versus true division, overload resolution, and three-valued NOT IN semantics in GooseDB.
---

# Type Coercion Rules

GooseDB resolves common types, division operators, function overloads, and three-valued subquery predicates deterministically at bind time. Output types and overflow checks never depend on operand order or execution worker topology.

## Implicit Widening & Variadic Common Types

GooseDB computes a single order-independent common type across all inputs of `CASE` (comparison operands and `THEN`/`ELSE` arms), `COALESCE`, `GREATEST`, `LEAST`, `IN (...)` value lists, each column of `VALUES`, and each column of `UNION`, `INTERSECT`, or `EXCEPT` chains. Binding evaluates the flat set of leaf inputs together, while explicitly parenthesized/nested subexpressions contribute their own already-bound result type.

| Input Types | Bound Common Type |
| --- | --- |
| Signed or unsigned integers | Smallest integer type whose range contains every input type. Mixing `UInt64` with any signed integer widens to `DECIMAL(20, 0)`. |
| Decimals, or integers mixed with decimals | `DECIMAL(w + s, s)` where `w` is the maximum whole-number digit width across all inputs (`10` for `Int32`/`UInt32`, `19` for `Int64`, `20` for `UInt64`, `p - s` for `Decimal(p, s)`) and `s` is the maximum fractional scale. |
| Floating-point types (`Float32`, `Float64`) | `Float32` when all typed inputs are `Float32`, otherwise `Float64`. Columns mixing floating-point types with integers or decimals in variadic common-type constructs require an explicit `CAST`. |
| `Date32` and `TimestampMicros` | `TimestampMicros` (UTC). Dates convert to `00:00:00Z` with runtime range checking against 64-bit microsecond bounds. |
| Identical types & untyped `NULL` | Identical types preserve their type; untyped `NULL` adopts the common type of its peers. |

For example, combining `Int32`, `UInt32`, and `DECIMAL(11, 1)` requires `max(10, 10, 10) = 10` integer digits and `1` fractional digit, yielding `DECIMAL(11, 1)` in every argument permutation. Binding `COALESCE(int32_col, uint32_col)` first produces `Int64` (`19` whole digits); combining that bound `Int64` expression with `DECIMAL(11, 1)` in an outer expression yields `DECIMAL(20, 1)`.

Within common-type expressions, numeric literals may adopt a peer column's exact numeric type when the literal value fits without loss, and string literals may coerce to `Date32` or `TimestampMicros` in temporal contexts (stored `VARCHAR` columns always require an explicit `CAST` or `TO_DATE` / `TO_TIMESTAMP`).

### Bind-Time Type Error Codes

| Diagnostic Code | Condition |
| --- | --- |
| `T0101` | Incompatible operand types with no valid implicit common type. |
| `T0201` | No overload of the called function accepts the supplied argument types. |
| `T0202` | Ambiguous function call: two or more candidate overloads tie at the minimum widening distance. |
| `T0203` | Required common decimal precision `w + s` exceeds the 128-bit maximum of `38` digits. |

### Total Floating-Point Ordering

Across equality comparisons, inequality predicates, hash/sort joins, `GROUP BY`, `DISTINCT`, `ORDER BY`, and set operations:
- `-0.0` and `+0.0` compare equal.
- Every `NaN` bit pattern compares equal to every other `NaN` and orders strictly greater than `+Infinity`.
- SQL `NULL` preserves standard three-valued logic (`UNKNOWN` in `WHERE`/`ON`, grouped together in `GROUP BY` / `DISTINCT`).

## Division, Remainder & String Concatenation

| Operator | Result Type | Semantics & Example |
| --- | --- | --- |
| `a / b` (integer or decimal operands) | `Float64` (`DOUBLE`) | True floating-point division (`-7 / 2` → `-3.5`). Integers above `2^53` round to IEEE 754 `Float64` precision. |
| `a DIV b` (integer operands) | Common integer type (or `DECIMAL(20, 0)` for signed + `UInt64`) | Exact quotient truncated toward zero (`-7 DIV 2` → `-3`; `i64::MIN DIV -1` raises overflow). |
| `a DIV b` (at least one `Decimal` operand) | `DECIMAL(38, 0)` | Exact integer quotient truncated toward zero (`-7.25 DIV 2.5` → `-2`). |
| `a % b` / `MOD(a, b)` | Common numeric type | Checked remainder carrying the dividend's sign (`-7 % 2` → `-1`, `-7 % -2` → `-1`). |
| `a + b`, `a - b`, `a * b` (exact + float) | `Float64` (`DOUBLE`) | Binary arithmetic mixing integer or decimal operands with `Float32` or `Float64` widens to `Float64`. |
| `a \|\| b` | `Utf8` (`VARCHAR`) | Strict `VARCHAR` concatenation propagating `NULL` (cast non-string scalars explicitly, e.g. `'id=' \|\| CAST(id AS VARCHAR)`). |

Integer and decimal division or remainder by zero raises `division_by_zero` (`SQLSTATE 22012`); use `DIV0(a, b)` to return `0.0` or `a / NULLIFZERO(b)` to return `NULL`. Floating-point division by zero follows IEEE 754 (`±Infinity` or `NaN`) when operands are already floating-point types.

## Function Overload Resolution

1. **Exact match**: If a registered signature matches all argument types without casts, it is selected immediately.
2. **Minimum lossless widening**: Otherwise, GooseDB filters same-arity overloads where every argument widens losslessly and chooses the candidate with the fewest total widening steps.
3. **Untyped `NULL` tie-breaking**: When untyped `NULL` arguments leave candidates tied, GooseDB prefers the parameter's declared default domain (`Utf8` for text/byte functions, `Variant` for JSON documents, `Utf8` for JSON keys). Typed `NULL` expressions (`CAST(NULL AS INT)`) keep their declared types.
4. **Ambiguity or rejection**: Remaining ties raise `T0202` listing candidate signatures; zero matching candidates raise `T0201`.

`LENGTH(x)` dispatches by bound input type: `Binary` inputs return byte count, whereas `Utf8` inputs count Unicode scalar values.

## Three-Valued `NOT IN` Subquery Membership

For `x NOT IN (SELECT k FROM sub)` (both uncorrelated and correlated):

- If the subquery produces **zero qualifying rows**, `x NOT IN (...)` evaluates to **`TRUE`** for every outer row, even when `x IS NULL`.
- If any returned `k` equals `x`, the predicate evaluates to **`FALSE`**.
- If the subquery is non-empty and no row equals `x`, the predicate evaluates to **`UNKNOWN`** whenever `x IS NULL` or any returned `k IS NULL`, and **`TRUE`** otherwise (`WHERE` and `HAVING` retain only `TRUE` rows).
