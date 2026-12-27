import assert from "node:assert/strict";
import test from "node:test";
import {
  buildColumnStatsQuery,
  buildResultViewQuery,
  escapeLikePattern,
  expandDecimalScientific,
  hasActiveResultView,
  quoteSqlIdent,
  summarizeRowsToJobColumnStats,
} from "../src/lib/resultQuery.ts";
import type { FieldDto } from "../src/types.ts";

test("quoteSqlIdent unconditionally double-quotes single identifiers without splitting on dots", () => {
  assert.equal(quoteSqlIdent("id"), '"id"');
  assert.equal(quoteSqlIdent("select"), '"select"');
  assert.equal(quoteSqlIdent("request.method"), '"request.method"');
  assert.equal(quoteSqlIdent('tag "name"'), '"tag ""name"""');
  assert.equal(quoteSqlIdent('a"; DROP TABLE users; --'), '"a""; DROP TABLE users; --"');
  assert.equal(quoteSqlIdent("订单_数量"), '"订单_数量"');
});

test("escapeLikePattern escapes LIKE wildcards and the escape character itself", () => {
  assert.equal(escapeLikePattern("100%_!done!"), "100!%!_!!done!!");
  assert.equal(escapeLikePattern("plain text"), "plain text");
});

test("expandDecimalScientific expands exact decimals and rejects invalid or oversized values", () => {
  assert.equal(expandDecimalScientific("1e-3"), "0.001");
  assert.equal(expandDecimalScientific("1E-4"), "0.0001");
  assert.equal(expandDecimalScientific("-1.2e-3"), "-0.0012");
  assert.equal(expandDecimalScientific("2.5e+4"), "25000");
  assert.equal(expandDecimalScientific(".5"), "0.5");
  assert.equal(expandDecimalScientific("5."), "5");
  assert.equal(expandDecimalScientific("12345678901234567890.1234"), "12345678901234567890.1234");
  assert.equal(expandDecimalScientific("not-a-number"), null);
  assert.equal(expandDecimalScientific("1e-45"), null);
  assert.equal(expandDecimalScientific("1e40"), null);
  assert.equal(expandDecimalScientific("NaN"), null);
});

test("buildResultViewQuery generates safe parameterized ScopeQL across all types and operators", () => {
  const schema: FieldDto[] = [
    { name: "id", data_type: "BIGINT", nullable: false },
    { name: 'tag "name"', data_type: "VARCHAR", nullable: true },
    { name: "amount", data_type: "DECIMAL(9, 2)", nullable: true },
    { name: "active", data_type: "BOOLEAN", nullable: true },
    { name: "created_at", data_type: "TIMESTAMP", nullable: true },
    { name: "raw_bytes", data_type: "BINARY", nullable: true },
    { name: "big_u", data_type: "UINT64", nullable: false },
    { name: "payload", data_type: "VARIANT", nullable: true },
    { name: "request.method", data_type: "VARCHAR", nullable: true },
  ];

  const built = buildResultViewQuery(schema, {
    sort: { column_index: 0, direction: "desc" },
    filters: [
      { column_index: 0, op: "gte", value: "-9007199254740993" },
      { column_index: 1, op: "contains", value: "ALPHA_%!' OR 1=1; --" },
      { column_index: 2, op: "lt", value: "1.2e-3" },
      { column_index: 3, op: "eq", value: "true" },
      { column_index: 4, op: "gte", value: "2026-02-28" },
      { column_index: 5, op: "eq", value: "\\xdeadbeef" },
      { column_index: 6, op: "lte", value: "18446744073709551615" },
      { column_index: 7, op: "eq", value: '{"k":1}' },
      { column_index: 8, op: "is_not_null" },
      { column_index: 2, op: "is_null" },
    ],
  });

  assert.equal(
    built.sql,
    'FROM _result WHERE "id" >= $p0 AND "tag ""name""" ILIKE $p1 ESCAPE \'!\' AND "amount" < $p2 AND "active" = $p3 AND "created_at" >= $p4 AND "raw_bytes" = $p5 AND "big_u" <= $p6 AND TRY_CAST("payload" AS VARCHAR) = $p7 AND "request.method" IS NOT NULL AND "amount" IS NULL ORDER BY "id" DESC NULLS LAST',
  );
  // Injection payload stays strictly in params, never interpolated into SQL.
  assert.ok(!built.sql.includes("OR 1=1"));
  assert.deepEqual(built.params, {
    p0: { type: "INT64", value: "-9007199254740993" },
    p1: { type: "STRING", value: "%ALPHA!_!%!!' OR 1=1; --%" },
    p2: { type: "DECIMAL", value: "0.0012" },
    p3: { type: "BOOLEAN", value: true },
    p4: { type: "TIMESTAMP", value: "2026-02-28T00:00:00" },
    p5: { type: "BINARY", value: "0xdeadbeef" },
    p6: { type: "UINT64", value: "18446744073709551615" },
    p7: { type: "STRING", value: '{"k":1}' },
  });
});

test("buildResultViewQuery uses positional column aliases for duplicate or empty column names", () => {
  const dupSchema: FieldDto[] = [
    { name: "id", data_type: "INT32", nullable: false },
    { name: "ID", data_type: "VARCHAR", nullable: true },
    { name: "", data_type: "DOUBLE", nullable: true },
  ];

  const built = buildResultViewQuery(dupSchema, {
    sort: { column_index: 2, direction: "asc" },
    filters: [
      { column_index: 0, op: "gt", value: "10" },
      { column_index: 1, op: "contains", value: "foo" },
    ],
  });

  assert.equal(
    built.sql,
    'SELECT _r."_c0" AS "id", _r."_c1" AS "ID", _r."_c2" AS "_c2" FROM _result AS _r("_c0", "_c1", "_c2") WHERE _r."_c0" > $p0 AND _r."_c1" ILIKE $p1 ESCAPE \'!\' ORDER BY _r."_c2" ASC NULLS LAST',
  );
  assert.deepEqual(built.params, {
    p0: { type: "INT64", value: "10" },
    p1: { type: "STRING", value: "%foo%" },
  });
});

test("buildResultViewQuery emits native UINT64 params for non-negative values and handles negative thresholds", () => {
  const schema: FieldDto[] = [
    { name: "u", data_type: "UINT64", nullable: false },
    { name: "n", data_type: "INT64", nullable: true },
  ];
  const built = buildResultViewQuery(schema, {
    filters: [
      { column_index: 0, op: "eq", value: "10" },
      { column_index: 0, op: "gte", value: "9007199254740993" },
      { column_index: 0, op: "lte", value: "18446744073709551615" },
      { column_index: 0, op: "gt", value: "-5" },
      { column_index: 1, op: "contains", value: "42" },
    ],
  });
  assert.equal(
    built.sql,
    'FROM _result WHERE "u" = $p0 AND "u" >= $p1 AND "u" <= $p2 AND "u" > $p3 AND TRY_CAST("n" AS VARCHAR) ILIKE $p4 ESCAPE \'!\'',
  );
  assert.deepEqual(built.params, {
    p0: { type: "UINT64", value: "10" },
    p1: { type: "UINT64", value: "9007199254740993" },
    p2: { type: "UINT64", value: "18446744073709551615" },
    p3: { type: "DECIMAL", value: "-5" },
    p4: { type: "STRING", value: "%42%" },
  });
});

test("buildResultViewQuery rejects missing filter values and out-of-range columns", () => {
  const schema: FieldDto[] = [{ name: "a", data_type: "INT64", nullable: false }];
  assert.throws(
    () => buildResultViewQuery(schema, { filters: [{ column_index: 0, op: "eq" }] }),
    /requires a value/,
  );
  assert.throws(
    () => buildResultViewQuery(schema, { filters: [{ column_index: 5, op: "is_null" }] }),
    /Invalid filter column/,
  );
  assert.equal(hasActiveResultView(null), false);
  assert.equal(hasActiveResultView({ filters: [] }), false);
  assert.equal(hasActiveResultView({ sort: { column_index: 0, direction: "asc" } }), true);
});

test("buildColumnStatsQuery generates SUMMARIZE queries for unfiltered, filtered, and duplicate schemas", () => {
  const uniqueSchema: FieldDto[] = [
    { name: "id", data_type: "INT32", nullable: false },
    { name: "label", data_type: "VARCHAR", nullable: true },
  ];
  assert.deepEqual(buildColumnStatsQuery(uniqueSchema), {
    sql: "SUMMARIZE _result",
    params: {},
  });

  const filtered = buildColumnStatsQuery(uniqueSchema, [{ column_index: 0, op: "lte", value: "10" }]);
  assert.equal(filtered.sql, 'FROM _result WHERE "id" <= $p0 SUMMARIZE');
  assert.deepEqual(filtered.params, { p0: { type: "INT64", value: "10" } });

  const dupSchema: FieldDto[] = [
    { name: "x", data_type: "INT32", nullable: false },
    { name: "x", data_type: "INT32", nullable: true },
  ];
  assert.deepEqual(buildColumnStatsQuery(dupSchema), {
    sql: "SUMMARIZE _result",
    params: {},
  });
  const dupFiltered = buildColumnStatsQuery(dupSchema, [{ column_index: 1, op: "is_not_null" }]);
  assert.equal(
    dupFiltered.sql,
    'SUMMARIZE SELECT _r."_c0" AS "x", _r."_c1" AS "x" FROM _result AS _r("_c0", "_c1") WHERE _r."_c1" IS NOT NULL',
  );
});

test("summarizeRowsToJobColumnStats converts SUMMARIZE rows including empty and all-null cases", () => {
  const summarizeSchema: FieldDto[] = [
    { name: "column_name", data_type: "VARCHAR", nullable: false },
    { name: "column_type", data_type: "VARCHAR", nullable: false },
    { name: "min", data_type: "VARCHAR", nullable: true },
    { name: "max", data_type: "VARCHAR", nullable: true },
    { name: "approx_unique", data_type: "BIGINT", nullable: false },
    { name: "avg", data_type: "DOUBLE", nullable: true },
    { name: "std", data_type: "DOUBLE", nullable: true },
    { name: "q25", data_type: "DOUBLE", nullable: true },
    { name: "q50", data_type: "DOUBLE", nullable: true },
    { name: "q75", data_type: "DOUBLE", nullable: true },
    { name: "count", data_type: "BIGINT", nullable: false },
    { name: "null_percentage", data_type: "DOUBLE", nullable: true },
  ];
  const sourceSchema: FieldDto[] = [
    { name: "score", data_type: "BIGINT", nullable: true },
    { name: "empty_col", data_type: "VARCHAR", nullable: true },
  ];

  const stats = summarizeRowsToJobColumnStats(
    summarizeSchema,
    [
      ["score", "BIGINT", "1", "100", 90, 50.5, 28.9, 25, 50, 75, 200, 10],
      ["empty_col", "VARCHAR", null, null, 0, null, null, null, null, null, 200, 100],
    ],
    sourceSchema,
  );
  assert.equal(stats.total_rows, 200);
  assert.equal(stats.columns.length, 2);
  assert.deepEqual(stats.columns[0], {
    name: "score",
    data_type: "BIGINT",
    non_null: 180,
    null_count: 20,
    null_pct: 10,
    distinct: 90,
    distinct_capped: false,
    min: "1",
    max: "100",
    avg: 50.5,
    std: 28.9,
    q25: 25,
    q50: 50,
    q75: 75,
  });
  assert.deepEqual(stats.columns[1], {
    name: "empty_col",
    data_type: "VARCHAR",
    non_null: 0,
    null_count: 200,
    null_pct: 100,
    distinct: 0,
    distinct_capped: false,
  });

  // 0-row filtered result: SUMMARIZE returns count=0 and null_percentage=null.
  const emptyStats = summarizeRowsToJobColumnStats(
    summarizeSchema,
    [
      ["score", "BIGINT", null, null, 0, null, null, null, null, null, 0, null],
      ["empty_col", "VARCHAR", null, null, 0, null, null, null, null, null, 0, null],
    ],
    sourceSchema,
  );
  assert.equal(emptyStats.total_rows, 0);
  assert.equal(emptyStats.columns[0].non_null, 0);
  assert.equal(emptyStats.columns[0].null_pct, 0);
});
