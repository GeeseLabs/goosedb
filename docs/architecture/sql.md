# SQL front end

The SQL front end turns SQL text into a typed logical plan. It lives in `goose-sql` and has two steps: the parser checks syntax and builds a syntax tree, and the binder resolves names and types against the catalog. The front end does no I/O, so the same code validates SQL on a coordinator, in the CLI and in an embedded process.

## What SQL is accepted

`goose-sql` accepts pure SQL:

- queries and DDL;
- `OPTIMIZE` and `SHOW`;
- `CALL` for the sample datasets.

Statements may use named parameters written `$name`. A splitter cuts a script into single statements.

The CLI handles session commands (`USE`, `SET`, `UNSET`). The `goose-io` crate loads [Goosefile declarations](../reference/workspace-dsl.md) separately.

Query features handled by the front end:

- Common table expressions, window functions, `QUALIFY`.
- `ROLLUP` and `CUBE`.
- `GROUPING SETS`.
- `LATERAL`.
- `ASOF JOIN` and `NATURAL JOIN`.
- `SUMMARIZE`.
- Static and dynamic `PIVOT`, and `UNPIVOT`.
- `UNNEST`, filtered aggregates and HyperLogLog aggregates.
- `CREATE TEMP TABLE`.
- Typed `CREATE TABLE AS`. It takes `ENCODING` and `COMPRESSION` options, including per-column dotted overrides.
- `VALUES`.
- The table functions `range()` and `generate_series()`.
- Sample table functions and reads from a URI.
- `COPY`.

## Source locations

Every diagnostic points at the exact text it is about. A source range is a half-open range of UTF-8 byte offsets in the submitted SQL.

The lexer records a source range for every token. The range survives parsing, binding and parameter substitution. When binding fails, the error still carries the range in the original SQL.

The CLI renders a diagnostic as a source excerpt. It shows the line and column and aligns the primary annotation with any related annotations. A failed job on a coordinator carries the same ranges back to the client that submitted it.

## Parser

The parser is built from composable token rules over one token stream. The same rules cover statements, relations, storage clauses and query expressions.

Scalar operators use a Pratt parser, which handles precedence from a table. In set expressions, `INTERSECT` binds more tightly than `UNION`. It also binds more tightly than `EXCEPT`.

The expression parser predicts which production to try from the leading token. A successful parse discards speculative errors without allocating messages. When input is rejected, the parser replays the same rules over the same tokens to collect the expected tokens and clause names for the error.

There are three entry points over the same grammar:

- `syntax::parser::parse` validates syntax and feeds statement binding.
- `validate_sql_syntax` parses one statement without a catalog.
- The catalog inspection API, `parse_context_sql`, calls `parser::catalog_command`, which shares its catalog productions with the full grammar.

`sql_to_statement` parses with the same grammar and then binds the tree against the session.

## Binder

The binder turns the syntax tree into a logical plan where every expression has a type. Binding runs in two phases.

First, the parser produces untyped expressions (`UntypedExpr`). Second, the binder resolves each function overload and inserts casts through the type checker in `goose-function`. The result is a typed expression (`Expr`) whose columns are referred to by a column ID (`ColumnId`).

Names can have one to three parts, for example `table.column` or `schema.table.column`. A binding scope (`BindScope`) resolves them.

A quoted column name keeps its spelling. For example, in `encoding."EventID"` the column name stays `EventID` after resolution; it is not folded to lower case.

The binder also interprets storage options and sample arguments. The meaning of a new option belongs in the binder, not in the parser.

Some errors are binding errors, not syntax errors. For example, `CALL sample_query('tpch', 0)` has a valid argument list, so it parses. Binding then reports that `0` is not a valid query number, and points at `0`. Read-only job submission also checks sample arguments before it accepts a query.

## Common table expressions in the binder

The binder resolves a CTE definition the first time it is referenced. It uses the lexical scope where the CTE was declared, not where it is used. A definition that is never referenced reads no data. What happens to referenced definitions is described in [Optimizer](optimizer.md#common-table-expressions).

## Adding syntax

- New productions go in `crates/goose-sql/src/syntax/parser/`.
- Compose token rules for statement and clause structure. Use the Pratt precedence table for scalar operators.
- Keep quoted names, option values and source ranges in the syntax tree.
- Give the new option its meaning in the binder.
- For syntax changes, check the tree and the original byte ranges in parser tests.
- For changes to query results, add a case under `tests/sqllogictest/`, so every execution mode runs the same SQL. See [Testing](testing.md).

## Code entry points

- `crates/goose-sql/src/syntax/parser/` and `parser.rs`: grammar.
- `crates/goose-sql/src/binder/`: binder.
- `crates/goose-sql/src/split.rs`: statement splitter.
- `crates/goose-sql/src/parameters.rs`: `$name` parameters.
- `crates/goose-ir/src/span.rs`: source ranges.
- `crates/goose-cli/src/diagnostic.rs`: terminal rendering.
