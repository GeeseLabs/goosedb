# SQL Type Rules

GooseDB resolves common types, division operators, function overloads, and three-valued subquery predicates deterministically at bind time. These rules guarantee identical output schemas and overflow checks regardless of input argument order or execution topology.

## Implicit widening and variadic common types

GooseDB binds a common type for the comparison inputs and result arms of `CASE`, the arguments of `COALESCE`, the operands of an `IN` list, each column of `VALUES`, and each output column of a set operation. Binding uses the original inputs together. Reordering them gives the same result type. An explicitly nested scalar expression contributes its bound result type. A chain of `UNION`, `INTERSECT`, or `EXCEPT` uses the same output types throughout and retains each operator's precedence, parentheses, and `ALL` or `DISTINCT` semantics.

| Input types | Result |
| --- | --- |
| Integers | The smallest integer type whose range includes every input type. A signed integer together with `UInt64` requires `DECIMAL(20,0)`. |
| Integers and decimals, or several decimals | Let `w` be the largest number of integer digits and `s` the largest scale among the original inputs. The result is `DECIMAL(w + s, s)`. Signed and unsigned 32-bit integers need 10 integer digits, `Int64` needs 19, and `UInt64` needs 20. |
| Floating-point types | `Float32` if every typed input is `Float32`, otherwise `Float64` when a `Float64` is present. Mixing a floating-point column with an integer or decimal column requires an explicit cast. |
| Dates and timestamps | UTC microsecond timestamp. GooseDB converts a date to midnight UTC and checks that the result fits the timestamp range. An out-of-range date raises an overflow during execution. |
| Other types | Equal types retain their type. An untyped `NULL` adopts the surrounding type. |

For example, `Int32`, `UInt32`, and `DECIMAL(11,1)` require 10 whole digits and one fractional digit, giving `DECIMAL(11,1)` in every order. Binding just the first two as a separate expression produces `Int64`. That expression, combined with `DECIMAL(11,1)` in an outer expression, requires `DECIMAL(20,1)`.

For the common-type expressions in this section, a literal can adopt a numeric input type when the value fits exactly. A string literal can supply a date or timestamp in a temporal context. A stored string column requires an explicit conversion.

A missing common type raises `T0101`. Decimal precision above 38 raises `T0203` at the input that makes the required width exceed 38. Both errors arise during binding. The date-to-timestamp conversion can fail during execution because `Date32` supports a wider range of days. Optimizer rewrites must preserve that overflow check.

Floating-point comparisons treat every NaN as equal to every other NaN and greater than positive infinity. Negative and positive zero compare equal. Joins, grouping, DISTINCT, sorting and set operations use this same ordering. NULL retains its usual SQL semantics.

## Arithmetic and string operators

| Expression | Result type | Example |
| --- | --- | --- |
| Integer or decimal `a / b` | DOUBLE | `-7 / 2` gives `-3.5` |
| Integer `a DIV b` | Common integer type, or DECIMAL(20,0) for a signed integer with UBIGINT | `-7 DIV 2` gives `-3` |
| `a DIV b` with a decimal operand and an integer or decimal on the other side | DECIMAL(38,0) | `-7.25 DIV 2.5` gives `-2` |
| Integer `a % b` | Common type | `-7 % 2` and `-7 % -2` both give `-1` |

True division converts each operand to DOUBLE. Above 2^53, some integers round to the same floating-point value. A subsequent CAST uses that computed value, including when the quotient is read from a subquery. For an exact integer quotient use `DIV`. To obtain additional decimal digits, scale the numerator before applying `DIV`, within the input's precision limit. `DIV` truncates toward zero. Its mixed signed and unsigned integer result follows the common type rule for integer arithmetic. The smallest BIGINT divided by −1 with `DIV` overflows BIGINT. The corresponding remainder is zero.

Integer and decimal division by zero raise a division-by-zero error. Use `DIV0(a, b)` to return `0` on a zero divisor, or `a / NULLIFZERO(b)` to return `NULL`. Explicitly floating-point division follows IEEE 754 for signed infinity and NaN.

For `+`, `-`, `*`, and `/`, an integer or decimal operand combined with a floating-point operand produces DOUBLE. This includes literals, columns, and computed values such as a decimal SUM and a floating-point AVG. REAL also promotes to DOUBLE in these combinations. The exact-literal rules in the common-type section above continue to apply to common types used by CASE, IN, COALESCE, and set operations.

The `||` operator accepts VARCHAR operands. An untyped NULL takes the VARCHAR type and makes the result NULL. Use an explicit cast when formatting another scalar, for example `'row ' || CAST(id AS VARCHAR)`. Cast a `VARIANT` value to `VARCHAR` (for example `CAST(v['k'] AS VARCHAR)`) to extract text.

## Function overloads

For builtins with several concrete signatures, an exact match wins. Otherwise GooseDB considers candidates of the same arity that accept every argument by lossless widening, and selects the one requiring the fewest total widening steps. For otherwise equally good candidates, an untyped NULL prefers the function's declared default for that parameter: text for string and byte functions, Variant for the document and text for the key in JSON accessors. Typed arguments, including typed NULLs, retain their types. A remaining tie raises T0202 with the candidate signatures. If no candidate accepts the arguments, GooseDB raises T0201. `LENGTH` measures bytes for binary input and characters for other inputs converted to text.

## Subquery membership

For a scalar `x NOT IN (SELECT k ...)`, a match returns FALSE. An empty subquery returns TRUE for every input, including a NULL `x`. With a nonempty subquery and no match, the result is UNKNOWN if either `x` or any returned key is NULL. Otherwise it is TRUE. A `WHERE` clause keeps only TRUE results.

Both the probe and subquery columns may be declared nullable. The result depends on the values the subquery returns. For a correlated subquery, membership is evaluated within the rows qualifying for that probe row.
