---
title: "3. SQL Front End: Parsing, Binding & Diagnostics"
description: How goose-sql turns raw SQL text into a fully typed logical plan with byte-exact diagnostics, zero-allocation fast-path parsing, and lexical CTE scoping.
---

# 3. SQL Front End: Parsing, Binding & Diagnostics

A SQL front end sits at the most unforgiving edge of a database: users type partial queries, typo column names, mix signed and unsigned integers, or paste multi-statement scripts containing `$param` placeholders. If a parser loses track of original byte offsets during macro expansion, parameter substitution, or binding, users get useless `"type mismatch"` messages with no hint of which expression failed. Worse, if the front end reaches into the filesystem or network during parsing, syntax validation cannot run offline or inside untrusted coordinator preflight checks.

`goose-sql` solves this with two strict invariants: **pure, synchronous compilation** (zero I/O, zero async runtime) and **end-to-end UTF-8 byte spans** that survive from the lexer all the way through parsing, parameter substitution, binding, and remote HTTP error reporting.

## What `goose-sql` Owns — and What It Deliberately Leaves Out

`goose-sql` handles pure SQL statements:

- Queries (`SELECT`, leading `FROM`, set operations) and DDL (`CREATE TABLE`, typed `CREATE TABLE AS` with `ENCODING` and `COMPRESSION` including per-column dotted overrides, `CREATE TEMP TABLE`, `REGISTER TABLE`, `ALTER TABLE`, `DROP`).
- Maintenance and introspection (`OPTIMIZE`, `SHOW`, `SUMMARIZE`, `CALL` for built-in sample datasets, `COPY`).
- Analytical SQL features: CTEs, window functions, `QUALIFY`, `ROLLUP`, `CUBE`, `GROUPING SETS`, `LATERAL`, `ASOF JOIN`, `NATURAL JOIN`, static and dynamic `PIVOT` / `UNPIVOT`, `UNNEST`, filtered aggregates, HyperLogLog aggregates, `VALUES`, table functions (`range()`, `generate_series()`, sample generators, URI reads), and named parameters (`$name`).
- A statement splitter (`split.rs`) that cuts multi-statement scripts into individual statements while preserving each statement's span.

Two neighboring languages intentionally stay **outside** `goose-sql`:

- Interactive session commands (`USE`, `SET`, `UNSET`) are handled by the CLI/session layer.
- Declarative workspace files ([`Goosefile`](../reference/workspace-dsl.md)) are parsed and validated separately in `goose-io`.

## Walkthrough: From Raw SQL Text to Typed Logical Plan

Trace what happens when a user submits:

```sql
SELECT o."OrderID", SUM(o.amount)
FROM orders o
WHERE o.region = $region
GROUP BY o."OrderID";
```

### Stage 1: Lexing and Span Preservation

Every token produced by the lexer records a **half-open range of UTF-8 byte offsets** (`goose_ir::span`) into the original SQL string. Those spans travel intact through the AST, parameter substitution (`$region`), and binding.

When binding fails—for example, `o.amount` is `Utf8` or a quoted identifier doesn't exist—the error still points at the exact token in the original query. Locally, `crates/goose-cli/src/diagnostic.rs` renders an underlined source excerpt with line/column alignment and secondary annotations; remotely, a coordinator serializes the exact same ranges back to the client and Web Console.

### Stage 2: Predictive Fast-Path Parsing with Replay Diagnostics

Naive parser combinators allocate error strings on every speculative branch that fails, turning syntax parsing into an allocation storm on complex queries. `goose-sql` avoids that cost with a two-mode strategy over a single token stream:

- **Fast path (valid SQL):** composable token rules (`nom` / `nom-rule`) inspect the leading token to predict which production to enter, while scalar operators are parsed by a table-driven **Pratt parser** (in set expressions, `INTERSECT` binds tighter than `UNION` and `EXCEPT`). Speculative branch failures are discarded without allocating error messages.
- **Diagnostic path (invalid SQL):** only when the whole statement is rejected does the parser replay the same rules over the same token stream with error recording enabled, collecting the exact expected tokens and clause names at the furthest failure offset.

Three entry points share this single grammar so syntax rules can never diverge across tools:

| Entry point | Catalog needed? | Used for |
| --- | --- | --- |
| `syntax::parser::parse` | No | Full statement syntax validation feeding the binder. |
| `validate_sql_syntax` | No | Offline single-statement syntax checks. |
| `parse_context_sql` (`parser::catalog_command`) | No | Catalog inspection API reusing the exact catalog productions. |
| `sql_to_statement` | Yes (session) | Parse + bind into a typed statement ready for optimization. |

### Stage 3: Two-Phase Binding and Type Resolution

Binding converts the AST into a logical plan where **every expression has a resolved type and every column reference is a numeric `ColumnId`** (never a bare string left for runtime lookup):

1. **Untyped expression tree (`UntypedExpr`):** structural lowering builds expressions while keeping `BindScope` resolution for 1- to 3-part names (`col`, `table.col`, `schema.table.col`). Quoted identifiers preserve their exact case—`encoding."EventID"` resolves as `EventID`, never folded to lowercase.
2. **Type checking and overload selection (`Expr`):** the binder consults the single shared registry in `goose-function` to pick function overloads and insert explicit casts (for example, promoting mixed `UInt64` + signed integers to `Decimal(20, 0)`).

A subtle boundary separates syntax errors from binding errors: **the parser validates grammar, while the binder interprets semantics and options.** For example, `CALL sample_query('tpch', 0)` parses cleanly because its argument list is syntactically valid; the binder then rejects `0` as an invalid query number and anchors the diagnostic directly to the `0` token. Read-only job submission runs this check during preflight before accepting work. Likewise, storage option keys/values are preserved verbatim by the parser and given meaning in the binder.

<a id="common-table-expressions-in-the-binder"></a>

## Lexical Scoping of Common Table Expressions (CTEs)

CTEs are a classic source of subtle bugs when engines eagerly expand them into the AST (losing lexical scope or evaluating unused definitions). `goose-sql` binds CTEs **lazily on first reference** using the **lexical scope where the CTE was declared**, not the scope where it is referenced:

- A CTE declared in `WITH dead AS (...) SELECT 1` is never referenced, so it reads zero data and triggers no scan.
- Once referenced, the binder records its typed logical definition; deciding whether to inline it or compute it once as a shared `WithCtes` producer belongs to [Ch. 5: Two-Pass Optimizer](./optimizer.md#common-table-expressions).

## Extending the SQL Grammar Safely

When adding new syntax to GooseDB:

1. Add new grammar productions under `crates/goose-sql/src/syntax/parser/`, composing token rules for statements/clauses and adding scalar operators to the Pratt precedence table.
2. Preserve quoted names, option values, and original byte spans in the AST—do not interpret storage or sample options in the parser.
3. Implement semantic validation and option interpretation in `crates/goose-sql/src/binder/`.
4. Verify both the parsed AST and byte-exact spans in parser unit tests, and add end-to-end cases under `tests/sqllogictest/` so every execution mode executes the new syntax identically (see [Ch. 17: Testing](./testing.md)).

## Code Entry Points & Further Reading

- `crates/goose-sql/src/syntax/parser/` and `parser.rs`: composable token grammar and Pratt expression parser.
- `crates/goose-sql/src/binder/`: `BindScope`, name resolution, option semantics, and type checking.
- `crates/goose-sql/src/split.rs` and `parameters.rs`: multi-statement script splitter and `$name` parameter handling.
- `crates/goose-ir/src/span.rs` and `crates/goose-cli/src/diagnostic.rs`: byte spans and terminal diagnostic rendering.
- Related engineering deep-dive: [Subtraction is harder than addition: shrinking our query compiler stack](../blog/2026/compiler-subtraction.md).
- **Previous:** [← 2. Crate Boundaries](./crates.md) · **Next:** [4. Types, Vectors & Functions →](./types.md)
