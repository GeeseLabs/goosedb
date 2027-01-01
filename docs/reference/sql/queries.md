---
title: SELECT & Queries
description: Analytical SQL query syntax in GooseDB — SELECT, wildcard modifiers, COLUMNS('regex'), JOIN and ASOF JOIN, AT (...) time travel, GROUP BY ALL, ROLLUP/CUBE, WINDOW and QUALIFY, PIVOT/UNPIVOT, UNNEST, TABLESAMPLE, SUMMARIZE, and recursive CTEs.
---

# SELECT & Queries

GooseDB implements declarative analytical SQL for querying mounted catalogs, local files, globs, and object storage. Every query compiles synchronously into a typed relational plan with end-to-end UTF-8 byte spans for diagnostics. For built-in scalar, aggregate, window, and table functions, see [Functions](./functions.md).

## Query Structure

```sql
[WITH [RECURSIVE] cte_name [(col, ...)] AS (query) [, ...]]
SELECT [ALL | DISTINCT | DISTINCT ON (key_expr, ...)] select_item [, ...]
[FROM from_item [, ...]]
[WHERE condition]
[GROUP BY { ALL | grouping_element [, ...] }]
[HAVING condition]
[WINDOW window_name AS (window_spec) [, ...]]
[QUALIFY condition]
[{ UNION | INTERSECT | EXCEPT } [ALL | DISTINCT] [BY NAME] select_query]
[ORDER BY { ALL | sort_expr [ASC | DESC] [NULLS FIRST | NULLS LAST] [, ...] }]
[LIMIT count [OFFSET start] | OFFSET start [ROW | ROWS] FETCH { FIRST | NEXT } [count] { ROW | ROWS } ONLY];
```

Logical clause evaluation proceeds in relational order: `FROM` (including `AT (...)` time travel, `TABLESAMPLE`, and `JOIN`s) → `WHERE` → `GROUP BY` and aggregate functions → `HAVING` → `WINDOW` → `QUALIFY` → `SELECT` projection and `DISTINCT` / `DISTINCT ON` → set operations (`UNION`, `INTERSECT`, `EXCEPT`) → `ORDER BY` → `LIMIT` / `OFFSET` / `FETCH`.

## `SELECT` & Wildcard Modifiers

Wildcard projections (`*` and `relation.*`) accept column modifiers that transform the expanded projection list in table order without listing every column manually:

```sql
SELECT * EXCLUDE (raw_body) RENAME (event_ts AS ts)
FROM events
WHERE status >= 500;

SELECT o.* REPLACE (ROUND(o.total_cents / 100.0, 2) AS total_cents)
FROM orders AS o;
```

| Wildcard Modifier | Syntax | Behavior |
| --- | --- | --- |
| `EXCLUDE` / `EXCEPT` | `* EXCLUDE col` or `* EXCLUDE (c1, c2)` | Omits the named column(s) from the expanded projection. |
| `REPLACE` | `* REPLACE (expr AS col, ...)` | Substitutes `expr` for existing column `col` at its original position. |
| `RENAME` | `* RENAME (old_name AS new_name, ...)` | Renames projected wildcard columns without changing values or column order. |
| `ILIKE` | `* ILIKE 'event_%'` | Keeps only wildcard columns whose names match the case-insensitive SQL pattern. |

### Regex Column Selection (`COLUMNS('regex')`)

`COLUMNS('regex')` expands to all visible columns whose names match the regular expression, in table order, and accepts the same `EXCLUDE`, `REPLACE`, `RENAME`, and `ILIKE` modifiers as `*`:

```sql
SELECT host, COLUMNS('^cpu_') REPLACE (cpu_user / 100.0 AS cpu_user)
FROM metrics;
```

- Patterns match unanchored substrings case-insensitively by default; anchor with `^` and `$` or prefix with `(?-i)` for case-sensitive matching.
- `COLUMNS('regex')` must stand as a top-level `SELECT` item (it cannot be aliased directly or nested inside scalar or aggregate calls).
- An invalid regular expression or a pattern matching zero columns fails at bind time.

## Pattern Matching, Subscripting & Slicing

- **SQL wildcards & regular expressions**: `[NOT] LIKE` and case-insensitive `[NOT] ILIKE` match `%` (zero or more characters) and `_` (one character) with optional `ESCAPE 'c'`. Regular expression operators `~` (case-sensitive), `~*` (case-insensitive), `!~`, and `!~*` compile automata bounded to `2 MiB`.
- **1-based SQL array subscripts vs. 0-based JSONPath**:
  - Bracket subscripts on `Variant` arrays are 1-based: `arr[1]` returns the first element, `arr[0]` returns SQL `NULL`, and negative indices count from the end (`arr[-1]` returns the last element).
  - Array slices `arr[start:end]` are 1-based with inclusive bounds on both endpoints.
  - String keys on `Variant` objects look up fields case-sensitively (`payload['service']`, returning `Variant`; cast with `::VARCHAR` or `CAST(... AS INT)` to extract typed SQL scalars, which turns terminal JSON `null` into SQL `NULL`).
  - JSONPath expressions in `JSON_EXTRACT(v, '$.items[0]')` use 0-based array offsets.

## `FROM`, Joins & `ASOF JOIN`

A `FROM` item can be a catalog table or view (`[catalog.[schema.]]table`), a single-quoted file path, glob, or object-store URI (`'./events/*.parquet'`, `'s3://bucket/prefix/*.parquet'`), a table function (`read_parquet(...)`, `read_iceberg(...)`, `range(...)`), a `VALUES` table, `UNNEST(...)`, `PIVOT` / `UNPIVOT`, or a `[LATERAL] (SELECT ...)` subquery.

Supported join types:

| Join Syntax | Semantics |
| --- | --- |
| `[INNER] JOIN rel ON cond` / `USING (col, ...)` / `NATURAL JOIN` | Emits matching row pairs. |
| `LEFT [OUTER] JOIN` / `RIGHT [OUTER] JOIN` / `FULL [OUTER] JOIN` | Preserves unmatched rows from the outer side(s), padding missing columns with `NULL`. |
| `CROSS JOIN` / comma join | Cartesian product of both relations. |
| `[LEFT] SEMI JOIN` | Emits rows from the left relation that have at least one match on the right, without duplicating left rows or exposing right columns. |
| `[LEFT] ANTI JOIN` | Emits rows from the left relation that have zero matches on the right. |
| `CROSS \| INNER \| LEFT JOIN LATERAL (SELECT ...)` | Evaluates the right subquery with correlated references to preceding `FROM` items on its left. |
| `[LEFT \| INNER] ASOF JOIN` / `ASOF [LEFT \| INNER] JOIN` | Ordered time-series alignment pairing each left row with the closest qualifying right row. |

### `ASOF JOIN`

`ASOF JOIN` combines zero or more equality key predicates with **exactly one** inequality ordering condition (`>=`, `>`, `<=`, or `<`) between the left and right relations, written in `ON` or via `MATCH_CONDITION(...)`:

```sql
SELECT t.instrument_id, t.trade_ts, t.price, q.bid, q.ask
FROM trades AS t
LEFT ASOF JOIN quotes AS q
  ON t.instrument_id = q.instrument_id
 AND t.trade_ts >= q.quote_ts;
```

`LEFT ASOF JOIN` (and bare `ASOF JOIN`) preserves unmatched left rows with `NULL` right columns; `ASOF INNER JOIN` drops unmatched left rows.

<a id="iceberg-time-travel"></a>

## Time Travel (`AT (...)`)

Place `AT (...)` immediately after a mounted Apache Iceberg table name and before any table alias (`=` is accepted as an alias for `=>`):

| Selector | Snapshot Selected |
| --- | --- |
| `AT (VERSION => <snapshot_id>)` | Exact committed snapshot with the given non-negative 64-bit integer ID. |
| `AT (TIMESTAMP => <expr>)` | Latest snapshot committed at or before the constant UTC timestamp, date, or ISO-8601 literal (millisecond resolution). |
| `AT (BRANCH => '<branch>')` | Head snapshot of the named Iceberg branch reference. |
| `AT (TAG => '<tag>')` | Pinned snapshot of the named Iceberg tag reference. |

```sql
SELECT * FROM lake.sales.orders AT (VERSION => 48291042) AS o;
SELECT * FROM lake.sales.orders AT (TIMESTAMP => TIMESTAMP '2026-01-01 12:30:00Z');
SELECT * FROM lake.sales.orders AT (BRANCH => 'audit');
SELECT * FROM lake.sales.orders AT (TAG => 'release-2026-12');
```

For direct path or URI reads without a mounted catalog, pass `snapshot_id`, `branch`, or `tag` to [`read_iceberg(...)`](./functions.md#table-functions).

## `GROUP BY`, Rollups, Ordering & Sampling

- **`GROUP BY` & `GROUP BY ALL`**: Group by arbitrary scalar expressions, 1-based `SELECT` ordinals, projected aliases, or `GROUP BY ALL` (which automatically groups by every non-aggregate, non-window expression in the `SELECT` list).
- **`ROLLUP`, `CUBE` & `GROUPING SETS`**: Multi-dimensional aggregation expands up to `4,096` grouping sets per query. Use `GROUPING(col1, ...)` (1 to 63 arguments) to obtain a bitmask distinguishing super-aggregate `NULL`s (`1`) from stored `NULL` values (`0`).
- **`HAVING`**: Filters grouped rows after aggregation.
- **`DISTINCT` & `DISTINCT ON`**: `SELECT DISTINCT` deduplicates across all projected columns. `SELECT DISTINCT ON (k1, ...) ... ORDER BY k1, ...` retains the first row per key group according to `ORDER BY` (leading `ORDER BY` keys must match the `DISTINCT ON` expressions).
- **`ORDER BY` & `ORDER BY ALL`**: Supports `ASC` (default), `DESC`, `NULLS FIRST`, `NULLS LAST`, 1-based ordinals, and `ORDER BY ALL` (sorting all projected columns left to right with `NULLS LAST`). Floating-point total order places `-0.0 = +0.0` and all `NaN` values equal and above `+Infinity`.
- **`LIMIT`, `OFFSET` & `FETCH`**: Slice output rows with `LIMIT n [OFFSET m]`, `LIMIT offset, count`, or ANSI `[OFFSET m {ROW | ROWS}] FETCH {FIRST | NEXT} [n] {ROW | ROWS} ONLY`.
- **`TABLESAMPLE`**: Sample a table deterministically when `REPEATABLE` is given:

```sql
SELECT AVG(o_totalprice)
FROM sample.tpch.orders TABLESAMPLE BERNOULLI (10) REPEATABLE (42);
```

`SYSTEM (percentage)` samples storage blocks/stripes; `BERNOULLI (percentage)` samples individual rows independently (`0 <= percentage <= 100`).

## `WINDOW` & `QUALIFY`

Define named window specifications in `WINDOW` and filter window function outputs directly with `QUALIFY` without wrapping the query in a subquery or CTE:

```sql
SELECT instrument_id, quote_ts, bid, ask
FROM quotes
WINDOW w AS (PARTITION BY instrument_id ORDER BY quote_ts DESC)
QUALIFY ROW_NUMBER() OVER w = 1;
```

See [Functions — Window Functions](./functions.md#window-functions) for supported ranking, navigation, and aggregate window functions and `ROWS` / `RANGE` frame bounds.

## `PIVOT`, `UNPIVOT`, `UNNEST` & `SUMMARIZE`

### `PIVOT` & `UNPIVOT`

`PIVOT` compares each listed value to the key using SQL equality. A listed `NULL` matches null keys.

`UNPIVOT` resolves the value column using the [common type rules](type-rules.md) for `UNION`. Cast mixed exact and floating-point columns explicitly.

`PIVOT` and `UNPIVOT` support both **top-level simplified statements** and **SQL-standard `FROM ... PIVOT (...)` / `UNPIVOT (...)` clauses**. Dynamic `PIVOT` (`IN (ANY)`, or omitting `IN (...)` in top-level `PIVOT`) discovers distinct pivot values at execution time (up to `1,024` generated columns; `dry_run` previews and workspace views require an explicit `IN (...)` value list):

```sql
-- Top-level simplified PIVOT / UNPIVOT (single ON key / single USING aggregate / single VALUE column)
PIVOT sales
ON quarter IN ('Q1', 'Q2', 'Q3', 'Q4')
USING SUM(revenue)
GROUP BY region
ORDER BY region;

-- Omitting IN (...) discovers pivot columns dynamically
PIVOT sales
ON quarter
USING SUM(revenue)
GROUP BY region;

UNPIVOT quarterly_sales
ON q1, q2, q3, q4
INTO NAME quarter VALUE revenue;

-- SQL-standard FROM-clause PIVOT / UNPIVOT (also supports IN (ANY) and IN (SELECT ...))
SELECT *
FROM sales
PIVOT (SUM(revenue) FOR quarter IN ('Q1', 'Q2', 'Q3', 'Q4'))
ORDER BY region;

SELECT *
FROM quarterly_sales
UNPIVOT (revenue FOR quarter IN (q1, q2, q3, q4));
```

`UNPIVOT` omits `NULL` value rows by default; add `INCLUDE NULLS` before `ON` (or after the `INTO` clause) in top-level `UNPIVOT`, or `UNPIVOT INCLUDE NULLS (...)` in `FROM`-clause `UNPIVOT`, to retain them.

### `UNNEST`

Expand `Variant` arrays inline in `SELECT` (`SELECT id, UNNEST(tags) AS tag FROM items`) or relationally in `FROM` / `LATERAL` joins with optional 1-based `WITH ORDINALITY`:

```sql
SELECT i.id, t.elem::VARCHAR AS tag, t.ord
FROM items AS i
CROSS JOIN LATERAL UNNEST(i.tags) WITH ORDINALITY AS t(elem, ord);
```

### `SUMMARIZE`

`SUMMARIZE <relation>` or `SUMMARIZE (<query>)` returns a 12-column statistical profile across every column of the input:

`(column_name, column_type, min, max, approx_unique, avg, std, q25, q50, q75, count, null_percentage)`

```sql
SUMMARIZE sample.tpch.orders;
SUMMARIZE (SELECT l_extendedprice, l_discount FROM sample.tpch.lineitem WHERE l_shipdate >= DATE '1996-01-01');
```

## CTEs, Set Operations & Subqueries

- **Common Table Expressions (`WITH`)**: `WITH cte [(c1, ...)] AS (...)` binds lexically at its declaration site and is evaluated lazily—unreferenced CTEs perform zero scans.
- **Recursive CTEs (`WITH RECURSIVE`)**: `WITH RECURSIVE name [(cols)] AS (base UNION [ALL] step)` iterates `step` over the delta rows produced by the prior iteration until empty (`UNION` deduplicates visited rows so cyclic graph traversals terminate). `step` may reference the current-iteration working table `name` multiple times, inside nested `WITH` / `WITH RECURSIVE` definitions, and under `GROUP BY` or `DISTINCT` (outside ungrouped aggregates, window functions, `ORDER BY`/`LIMIT`, expression subqueries, and the nullable side of outer joins). Iteration is capped at `10,000` steps by default; adjust per session via `SET max_recursion_depth = <n>` (`0` disables the cap, subject to `sandbox_max_recursion_depth`; see [System Views & Settings](./system-views.md)).

```sql
WITH RECURSIVE reports(id, depth) AS (
  SELECT id, 0 FROM employees WHERE manager_id IS NULL
  UNION ALL
  SELECT e.id, r.depth + 1
  FROM reports AS r
  JOIN employees AS e ON e.manager_id = r.id
)
SELECT depth, COUNT(*) AS headcount
FROM reports
GROUP BY depth
ORDER BY depth;
```

- **Inline `VALUES`**: `(VALUES (1, 'a'), (2, 'b')) AS t(id, label)` constructs an inline typed relation supporting arbitrary scalar expressions.
- **Set operations**: `UNION`, `INTERSECT`, and `EXCEPT` (`DISTINCT` by default, or `ALL`), with `INTERSECT` binding tighter than `UNION` and `EXCEPT`. Appending `BY NAME` aligns columns by identifier rather than position (`UNION [ALL] BY NAME` pads missing columns with `NULL`; `INTERSECT` and `EXCEPT BY NAME` project matching columns). Output column types unify via [Type Coercion Rules](./type-rules.md).
- **Subqueries**: Scalar `(SELECT ...)`, correlated predicates, `[NOT] EXISTS (SELECT ...)`, and `expr [NOT] IN (SELECT ...)` with full three-valued SQL `NULL` semantics.
