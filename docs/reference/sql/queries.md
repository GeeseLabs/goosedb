# Query Syntax

GooseDB implements a declarative analytical SQL query grammar including leading-`FROM` queries, projection wildcard modifiers, streaming `ASOF JOIN`, `GROUP BY ALL`, `WINDOW` / `QUALIFY`, `PIVOT` / `UNPIVOT`, `UNNEST`, CTEs, and correlated subqueries. For built-in scalar, aggregate, window, and table functions, see [Functions Reference](./functions.md).

**Quick Jump:** [Leading `FROM` & Wildcards](#select-leading-from-wildcard-modifiers) · [Composable Pipelines (ScopeQL)](#composable-pipelines-scopeql) · [Patterns & Slicing](#pattern-matching-subscripting-slicing) · [Joins & `ASOF JOIN`](#joins-asof-join) · [Iceberg Time Travel](#iceberg-time-travel) · [Grouping & Ordering](#grouping-rollups-ordering) · [`WINDOW` & `QUALIFY`](#window-qualify) · [`PIVOT` / `UNPIVOT`](#pivot-unpivot)

## `SELECT`, Leading `FROM` & Wildcard Modifiers

Queries can begin with `SELECT` or directly with `FROM`. Omitting the `SELECT` list in a leading-`FROM` query returns all columns from the `FROM` relation:

```sql
FROM events WHERE status >= 500;
FROM events SELECT * EXCLUDE (raw_body) RENAME (event_ts AS ts) WHERE status >= 500;
```

Wildcard projections (`*` and `alias.*`) accept composable column modifiers:

| Wildcard Modifier | Syntax | Behavior |
| --- | --- | --- |
| `EXCLUDE` / `EXCEPT` | `* EXCLUDE col` or `* EXCLUDE (c1, c2)` | Omits the named column(s) from the expanded projection. |
| `REPLACE` | `* REPLACE (expr AS col, ...)` | Substitutes `expr` in place of existing column `col` at its original position. |
| `RENAME` | `* RENAME (old_name AS new_name, ...)` | Renames projected wildcard columns without altering values or order. |
| `ILIKE` | `* ILIKE 'event_%'` | Keeps only wildcard columns whose names match the case-insensitive SQL pattern. |

`COLUMNS('regex')` selects the columns whose names match a regular expression, in table order. It accepts the same modifiers as `*`:

```sql
SELECT id, COLUMNS('^cpu_') REPLACE (cpu_user / 100.0 AS cpu_user) FROM metrics;
```

- The pattern matches anywhere in the name and ignores case. Anchor it with `^` and `$`, or start it with `(?-i)` to match case.
- `COLUMNS` must be a whole `SELECT` item. It cannot be aliased or nested in an expression such as `SUM(COLUMNS('x'))`.
- A pattern that is invalid or matches no column is an error.

## Composable Pipelines (ScopeQL)

> [!WARNING]
> **Experimental in `v1.0` (Excluded from Tier-1 SemVer Freeze)**
> Composable pipeline (`ScopeQL`) clauses (`FROM ... AGGREGATE ... WINDOW ...` and positional `$0` pipeline references) are **Experimental** in `v1.0` and excluded from the Tier-1 `1.x` strict SemVer freeze. Prefer standard analytical SQL (`SELECT ... FROM ... WHERE ... GROUP BY ... QUALIFY ...`) for production queries requiring `1.x` backward-compatibility guarantees. See [v1.0 Stability & Interface Contracts](../stability.md).

Queries starting with `FROM`, `VALUES`, or a parenthesized query can chain clauses in evaluation order without a pipe delimiter. Each clause consumes the relation produced by the previous clause, and clauses may be repeated or composed in any order:

```sql
FROM app_events
WHERE time >= TIMESTAMP '2026-10-01 00:00:00'
  AND time < TIMESTAMP '2026-10-02 00:00:00'
GROUP BY service
AGGREGATE COUNT() AS events, COUNT_DISTINCT(user_id) AS users
WHERE events >= 10
ORDER BY events DESC
LIMIT 20;
```

| Clause | Behavior |
| --- | --- |
| `WHERE <predicate>` | Filters rows against the current pipeline schema, retaining existing column qualifiers. |
| `SELECT [DISTINCT] <items>` | Replaces the current schema with `<items>`. Supports `*`, `* EXCLUDE (...)`, `* REPLACE (...)`, `* RENAME (...)`, and `SELECT *, expr AS alias` to append computed columns. |
| `[GROUP BY <expr> [AS <alias>], ...] [WITHIN GROUP ORDER BY <sort>, ...] AGGREGATE <items>` | Groups and aggregates rows, outputting `[group keys..., aggregate items...]`. Supports 0-argument `COUNT()`, `COUNT_DISTINCT(expr)`, and `ROLLUP` / `CUBE` / `GROUPING SETS`. Standalone `GROUP BY <keys>` without `AGGREGATE` outputs distinct grouping keys. |
| `[GROUP BY <expr>, ...] [WITHIN GROUP ORDER BY <sort>, ...] WINDOW <items>` | Appends window columns (`ROW_NUMBER()`, `RANK()`, `LAG(...)`, `SUM(...)`, etc.) to the current schema without dropping existing columns. `ROW_NUMBER()` is 1-based. |
| `DISTINCT` / `DISTINCT ON <k1>, ... [BY <sort>, ...]` | Deduplicates rows across all columns, or keeps the first row per key group ordered by `BY` without constraining a later `ORDER BY`. |
| `[LEFT \| RIGHT \| FULL \| INNER \| CROSS \| SEMI \| ANTI \| ASOF] JOIN <rel> [ON ... \| USING (...)]` | Joins another relation (or parenthesized pipeline) at any point in the chain. Plain `JOIN <rel>` without `ON` performs a cross join inside a pipeline. |
| `ORDER BY <sort>, ...` / `LIMIT <n> [OFFSET <m>]` | Sorts or slices rows at the current pipeline stage (filters placed after `LIMIT` are evaluated on the sliced rows). |
| `SAMPLE <n> PERCENT \| ROWS [SEED (<seed>)]` | Samples rows at the current pipeline stage. |
| `(UNION \| INTERSECT \| EXCEPT) [ALL \| DISTINCT] [BY NAME] (<query>)` | Combines the current pipeline relation with another query. |
| `SUMMARIZE` | Replaces the stream with the 12-column summary table of the current pipeline relation, which can be filtered or sorted further. |
| `INSERT INTO <table> [(<cols>)]` | Trailing DML sink that inserts the pipeline output into `<table>`. |

- **No `|>` delimiter**: Clauses chain directly (`FROM tbl WHERE ... AGGREGATE ...`). Writing `|>` raises a parse error suggesting direct clause chaining.
- **Positional columns**: Inside a pipeline with no bound query parameters, `$0`, `$1`, ... address columns of the current relation by 0-based position (for example, `VALUES (1, 'a'), (2, 'b') SELECT $0 AS id, $1 AS label WHERE id > 1`).
- **Coexistence with SQL**: Queries beginning with `SELECT` remain standard SQL, and leading-`FROM` queries using `HAVING`, `QUALIFY`, or named `WINDOW w AS (...)` clauses retain standard SQL scoping. Pipeline queries also compose with `WITH [RECURSIVE]`, `EXPLAIN [ANALYZE]`, `CREATE VIEW`, `CREATE TABLE ... AS`, `INSERT INTO`, `COPY (...) TO`, and subqueries.

## Pattern Matching, Subscripting & Slicing

- **String & regex predicates**: `[NOT] LIKE` and case-insensitive `[NOT] ILIKE` accept `%` and `_` wildcards with optional `ESCAPE 'c'`. Regular expression operators `~` (match), `~*` (case-insensitive), `!~`, and `!~*` match patterns up to a `2 MiB` compiled size limit.
- **1-based SQL array subscripts vs. 0-based JSON accessors**:
  - SQL bracket subscripts on `Variant` arrays start at `1`: `[10, 20, 30][1]` returns `10`, `[10, 20, 30][0]` returns `NULL`, and negative indices count from the end (`[10, 20, 30][-1]` returns `30`).
  - Array slices `arr[start:end]` are 1-based with inclusive endpoints on both sides.
  - Object keys can be accessed with `v['key']` (returning `Variant`; cast with `::VARCHAR` for text) or `JSON_EXTRACT(v, '$.key')`.
  - JSONPath strings in `JSON_EXTRACT` use 0-based array offsets (`JSON_EXTRACT(PARSE_JSON('[10, 20]'), '$[0]')` returns `10`).

## Joins & `ASOF JOIN`

GooseDB supports `INNER`, `LEFT [OUTER]`, `RIGHT [OUTER]`, `FULL [OUTER]`, `CROSS`, `SEMI` (`LEFT SEMI`), and `ANTI` (`LEFT ANTI`) joins with `ON`, `USING (col, ...)`, or `NATURAL` conditions, plus `LATERAL (SELECT ...)` subqueries (comma, `CROSS`, `INNER`, and `LEFT` lateral joins).

`ASOF JOIN` (`ASOF [LEFT|INNER] JOIN` or `LEFT ASOF JOIN`) performs an `O(N log N)` ordered time-series join combining zero or more equality keys with exactly one inequality condition (`>=`, `>`, `<=`, or `<`) supplied via `ON` or `MATCH_CONDITION(...)`:

```sql
SELECT t.instrument_id, t.trade_ts, t.price, q.bid, q.ask
FROM trades t
LEFT ASOF JOIN quotes q
  ON t.instrument_id = q.instrument_id AND t.trade_ts >= q.quote_ts;
```

## Iceberg time travel

Place the `AT (...)` time-travel clause immediately after the Iceberg table name and before any table alias (`=` is also accepted in place of `=>`):

| Selector | Snapshot selected |
| --- | --- |
| `AT (VERSION => <snapshot_id>)` | The snapshot with the given non-negative integer ID. |
| `AT (TIMESTAMP => <expr>)` | The latest snapshot committed at or before the specified time. |
| `AT (BRANCH => '<branch>')` | The head snapshot of the named Iceberg branch reference. |
| `AT (TAG => '<tag>')` | The pinned snapshot of the named Iceberg tag reference. |

Use a constant timestamp, date, or ISO 8601 string for `TIMESTAMP`. Snapshot times have millisecond precision. For direct path scans without a mounted catalog, pass `snapshot_id`, `branch`, or `tag` to [`read_iceberg(...)`](./functions.md#table-functions).

```sql
SELECT * FROM lake.sales.orders AT (VERSION => 48291042);
SELECT * FROM lake.sales.orders AT (TIMESTAMP => TIMESTAMP '2026-01-01 12:30:00');
SELECT * FROM lake.sales.orders AT (BRANCH => 'audit');
SELECT * FROM lake.sales.orders AT (TAG => 'release-2026-12');
```

## Grouping, Rollups & Ordering

- **`GROUP BY`**: Accepts expressions, 1-based `SELECT` ordinals, output aliases, and `GROUP BY ALL` (automatically grouping by every non-aggregate, non-window projection expression).
- **Multi-dimensional grouping**: `ROLLUP (...)`, `CUBE (...)`, and `GROUPING SETS (...)` expand up to `4,096` grouping sets per query. Use `GROUPING(c1, ...)` (1–63 columns) to distinguish super-aggregate `NULL` rows from stored `NULL` values.
- **`DISTINCT` & `DISTINCT ON`**: `SELECT DISTINCT` deduplicates output rows; `SELECT DISTINCT ON (k1, ...) ... ORDER BY k1, ...` keeps the first row for each unique key combination in the specified sort order (leading `ORDER BY` expressions must match the `DISTINCT ON` keys).
- **`ORDER BY`, `LIMIT` & `FETCH`**: Supports `ASC` / `DESC`, `NULLS FIRST` / `NULLS LAST`, and `ORDER BY ALL` (sorting projected columns left-to-right with `NULLS LAST`). Row slicing accepts `LIMIT n [OFFSET m]`, `LIMIT offset, count`, and `[OFFSET m ROW[S]] FETCH {FIRST | NEXT} [n] ROW[S] ONLY`.
- **Sampling**: `FROM tbl TABLESAMPLE SYSTEM (p) [REPEATABLE (seed)]` or `BERNOULLI (p)` samples block or row subsets deterministically when seeded.

## `WINDOW` & `QUALIFY`

Define reusable window specifications in a `WINDOW` clause and filter window results directly with `QUALIFY` without wrapping the query in a CTE:

```sql
SELECT instrument_id, quote_ts, bid, ask
FROM quotes
WINDOW w AS (PARTITION BY instrument_id ORDER BY quote_ts DESC)
QUALIFY ROW_NUMBER() OVER w = 1;
```

See [Window Functions](./functions.md#window-functions) for supported ranking, navigation, aggregate window functions, and `ROWS` / `RANGE` frame bounds.

## `PIVOT`, `UNPIVOT`, `UNNEST` & `SUMMARIZE`

- **`PIVOT` & `UNPIVOT`**: Available as standalone statements or inside `FROM` clauses. Dynamic `PIVOT ... ON col IN (ANY)` discovers distinct pivot values automatically (capped at `1,024` generated columns).

```sql
PIVOT sales ON quarter IN ('Q1', 'Q2', 'Q3', 'Q4') USING SUM(revenue) GROUP BY region;
UNPIVOT quarterly_sales ON q1, q2, q3, q4 INTO NAME quarter VALUE revenue;
```

- **`UNNEST`**: Expand `Variant` arrays inline (`SELECT UNNEST(arr)`) or relationally via `CROSS`, `INNER`, or `LEFT [LATERAL] JOIN UNNEST(arr) [WITH ORDINALITY]` (emitting a 1-based `Int64` position column).
- **`SUMMARIZE`**: `SUMMARIZE <table>` or `SUMMARIZE (<query>)` computes a 12-column profile `(column_name, column_type, min, max, approx_unique, avg, std, q25, q50, q75, count, null_percentage)`.

## CTEs, Set Operations & Subqueries

- **CTEs & inline tables**: `WITH name [(cols)] AS (...)` common table expressions and typed `VALUES (...), ...` relations.
- **Recursive CTEs**: `WITH RECURSIVE name [(cols)] AS (base UNION [ALL] step)` repeats `step` over the rows added by the previous iteration until it adds none. `UNION` drops rows already produced, so traversals of cyclic graphs terminate. `step` may read `name` once, outside aggregates, `DISTINCT`, window functions, subquery expressions and the nullable side of an outer join. Column types widen to fit both terms. A query fails after 10,000 iterations by default (`ExecutionConfig::max_recursion_iterations`). Set a session limit with `SET max_recursion_depth = 20000`. Zero disables the iteration limit. Use `SHOW SETTINGS` (or `SELECT * FROM system.settings WHERE name = 'max_recursion_depth'`) to inspect it and `RESET max_recursion_depth` to restore the default. In a wire protocol transaction, `SET LOCAL` lasts until commit or rollback. In the embedded engine it applies to the session. Distributed queries run the whole recursion on one worker.

```sql
WITH RECURSIVE reports(id, depth) AS (
  SELECT id, 0 FROM employees WHERE manager_id IS NULL
  UNION ALL
  SELECT e.id, r.depth + 1 FROM reports r JOIN employees e ON e.manager_id = r.id
)
SELECT depth, COUNT(*) FROM reports GROUP BY depth;
```

- **Set operations**: `UNION`, `INTERSECT`, and `EXCEPT` with `DISTINCT` (default) or `ALL`, plus `[ALL | DISTINCT] BY NAME` column matching (`UNION BY NAME` pads missing columns with `NULL`; `INTERSECT` and `EXCEPT BY NAME` align matching column sets), bound under variadic [SQL Type Rules](./type-rules.md).
- **Subqueries**: Scalar subqueries, correlated predicates, `[NOT] EXISTS (...)`, and `expr [NOT] IN (SELECT ...)` with full three-valued `NULL` semantics.
