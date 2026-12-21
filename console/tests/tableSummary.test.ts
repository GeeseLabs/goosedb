import assert from "node:assert/strict";
import test from "node:test";
import {
  AUTO_PROFILE_MAX_BYTES,
  AUTO_PROFILE_MAX_ROWS,
  buildDescribeSql,
  buildPreviewSql,
  buildSummarizeSql,
  buildTableDefinitionSql,
  columnTypeGlyph,
  computeNumericBoxGeometry,
  detectConstantColumn,
  getCachedTableSummary,
  invalidateTableSummaryCache,
  parseDescribeRows,
  parseSummarizeRows,
  shouldAutoProfileTable,
  storageSchemeForTarget,
  tableSummaryCacheKey,
  updateCachedTableSummary,
} from "../src/lib/tableSummary.ts";

test("tableSummaryCacheKey scopes by table, snapshot, and workspace", () => {
  assert.equal(tableSummaryCacheKey("sample.tpch.orders", null), "sample.tpch.orders::latest");
  assert.equal(tableSummaryCacheKey("sample.tpch.orders", undefined), "sample.tpch.orders::latest");
  assert.equal(tableSummaryCacheKey("lake.events", 42), "lake.events::42");
  assert.notEqual(
    tableSummaryCacheKey("lake.events", 42, '[catalogs.lake]\ntype = "iceberg"\nuri = "s3://a/b"'),
    tableSummaryCacheKey("lake.events", 42, '[catalogs.lake]\ntype = "iceberg"\nuri = "s3://a/c"'),
  );
  assert.equal(
    tableSummaryCacheKey("lake.events", 42, "   "),
    "lake.events::42",
  );
});

test("in-memory cache supports get, patch update, and per-key/full invalidation", () => {
  invalidateTableSummaryCache();
  const key = tableSummaryCacheKey("sample.tpch.orders", null);
  assert.equal(getCachedTableSummary(key), undefined);

  updateCachedTableSummary(key, { summarizeRowCount: 15000, summarizeWallMs: 12.4 });
  assert.equal(getCachedTableSummary(key)?.summarizeRowCount, 15000);

  updateCachedTableSummary(key, { maintenanceUnavailable: true });
  assert.equal(getCachedTableSummary(key)?.summarizeRowCount, 15000);
  assert.equal(getCachedTableSummary(key)?.maintenanceUnavailable, true);

  invalidateTableSummaryCache(key);
  assert.equal(getCachedTableSummary(key), undefined);
});

test("SQL builders quote special identifiers safely", () => {
  assert.equal(buildSummarizeSql("sample.tpch.orders"), "SUMMARIZE sample.tpch.orders;");
  assert.equal(
    buildSummarizeSql('my catalog.weird-table."q"'),
    'SUMMARIZE "my catalog"."weird-table"."""q""";',
  );
  assert.equal(
    buildPreviewSql("sample.tpch.lineitem", 100),
    "SELECT *\nFROM sample.tpch.lineitem\nLIMIT 100;",
  );
  assert.equal(buildDescribeSql("sample.tpch.orders"), "DESCRIBE sample.tpch.orders;");
});

test("parseSummarizeRows maps schema columns and extracts exact row count", () => {
  const schema = [
    { name: "column_name", data_type: "Utf8", nullable: false },
    { name: "column_type", data_type: "Utf8", nullable: false },
    { name: "min", data_type: "Utf8", nullable: true },
    { name: "max", data_type: "Utf8", nullable: true },
    { name: "approx_unique", data_type: "Int64", nullable: false },
    { name: "avg", data_type: "Float64", nullable: true },
    { name: "std", data_type: "Float64", nullable: true },
    { name: "q25", data_type: "Float64", nullable: true },
    { name: "q50", data_type: "Float64", nullable: true },
    { name: "q75", data_type: "Float64", nullable: true },
    { name: "count", data_type: "Int64", nullable: false },
    { name: "null_percentage", data_type: "Float64", nullable: true },
  ];
  const rows = [
    ["o_orderkey", "Int64", "1", "60000", 15000, 30000.5, 17320.1, 15000, 30000, 45000, 15000, 0],
    ["o_comment", "Utf8", "a", "z", 14900, null, null, null, null, null, 15000, 2.5],
  ];
  const parsed = parseSummarizeRows(schema, rows);
  assert.equal(parsed.rowCount, 15000);
  assert.equal(parsed.columns.length, 2);
  assert.equal(parsed.columns[0].columnName, "o_orderkey");
  assert.equal(parsed.columns[0].q50, 30000);
  assert.equal(parsed.columns[1].avg, null);
  assert.equal(parsed.columns[1].nullPercentage, 2.5);

  const geom = computeNumericBoxGeometry(parsed.columns[0]);
  assert.ok(geom);
  assert.equal(Math.round(geom.q50Pct), 50);
  assert.equal(computeNumericBoxGeometry(parsed.columns[1]), null);
});

test("parseDescribeRows handles nullable and partition_key fields", () => {
  const schema = [
    { name: "column_name", data_type: "Utf8", nullable: false },
    { name: "data_type", data_type: "Utf8", nullable: false },
    { name: "nullable", data_type: "Boolean", nullable: false },
    { name: "partition_key", data_type: "Boolean", nullable: false },
  ];
  const parsed = parseDescribeRows(schema, [
    ["id", "INT64", false, false],
    ["dt", "DATE", true, true],
  ]);
  assert.deepEqual(parsed, [
    { name: "id", dataType: "INT64", nullable: false, partitionKey: false },
    { name: "dt", dataType: "DATE", nullable: true, partitionKey: true },
  ]);
});

test("storageSchemeForTarget and buildTableDefinitionSql format metadata cleanly", () => {
  assert.deepEqual(
    storageSchemeForTarget({ kind: "iceberg", location: "s3://warehouse/events", paths: [] }),
    { scheme: "S3", remote: true },
  );
  assert.deepEqual(
    storageSchemeForTarget({ kind: "parquet", location: "/data/events.parquet", paths: [] }),
    { scheme: "Local", remote: false },
  );
  assert.deepEqual(
    storageSchemeForTarget({ kind: "sample", location: null, paths: [] }),
    { scheme: "Sample", remote: false },
  );
  assert.equal(columnTypeGlyph("Decimal(15,2)"), "123");
  assert.equal(columnTypeGlyph("Date32"), "◷");
  assert.equal(columnTypeGlyph("Utf8"), "Aa");

  const ddl = buildTableDefinitionSql(
    {
      fq: "lake.events",
      kind: "iceberg",
      location: "s3://bucket/lake/events",
      partitionBy: ["event_date"],
      formatVersion: 2,
    },
    [
      { name: "id", dataType: "INT64", nullable: false },
      { name: "event_date", dataType: "DATE", nullable: true },
    ],
  );
  assert.ok(ddl.includes("CREATE TABLE lake.events ("));
  assert.ok(ddl.includes("id INT64 NOT NULL"));
  assert.ok(ddl.includes("USING ICEBERG"));
  assert.ok(ddl.includes("PARTITION BY (event_date)"));
  assert.ok(ddl.includes("LOCATION 's3://bucket/lake/events';"));
});

test("shouldAutoProfileTable allows small/sample tables and guards large tables by bytes, rows, and maxScanBytes", () => {
  // Built-in sample table with no precomputed byte/row metadata auto-profiles.
  const sample = shouldAutoProfileTable({
    kind: "sample",
    rows: null,
    bytes: null,
    location: null,
    paths: [],
  });
  assert.equal(sample.auto, true);

  // Small local table below both thresholds auto-profiles.
  const small = shouldAutoProfileTable({
    kind: "parquet",
    rows: 15_000,
    bytes: 4 * 1024 * 1024,
    location: "/data/orders.parquet",
    paths: [],
  });
  assert.equal(small.auto, true);
  assert.equal(small.estimatedBytes, 4 * 1024 * 1024);
  assert.equal(small.estimatedRows, 15_000);

  // Large table exceeding AUTO_PROFILE_MAX_BYTES skips auto-profile.
  const hugeBytes = shouldAutoProfileTable({
    kind: "iceberg",
    rows: 600_037_902,
    bytes: 7_800_000_000,
    location: "s3://warehouse/tpch_sf100/lineitem",
    paths: [],
  });
  assert.equal(hugeBytes.auto, false);
  assert.equal(hugeBytes.estimatedBytes, 7_800_000_000);
  assert.equal(hugeBytes.estimatedRows, 600_037_902);
  assert.ok(hugeBytes.reason?.includes("7.26 GiB"));
  assert.ok(hugeBytes.reason?.includes("600,037,902 rows"));
  assert.ok(hugeBytes.reason?.includes("skipped automatic full-table profile"));

  // Table exceeding AUTO_PROFILE_MAX_ROWS skips auto-profile even if compressed bytes are small.
  const hugeRows = shouldAutoProfileTable({
    kind: "parquet",
    rows: AUTO_PROFILE_MAX_ROWS + 1,
    bytes: 12 * 1024 * 1024,
    location: "/data/dense.parquet",
    paths: [],
  });
  assert.equal(hugeRows.auto, false);
  assert.ok(hugeRows.reason?.includes("skipped automatic full-table profile"));

  // Lower tab maxScanBytes tightens the auto-profile ceiling.
  const clampedByTabLimit = shouldAutoProfileTable(
    {
      kind: "parquet",
      rows: 25_000,
      bytes: 16 * 1024 * 1024,
      location: "/data/medium.parquet",
      paths: [],
    },
    8 * 1024 * 1024,
  );
  assert.equal(clampedByTabLimit.auto, false);
  assert.ok(clampedByTabLimit.reason?.includes("16.0 MiB"));

  // Higher tab maxScanBytes never relaxes the built-in AUTO_PROFILE_MAX_BYTES guard.
  const cannotRelaxBuiltIn = shouldAutoProfileTable(
    {
      kind: "parquet",
      rows: 100_000,
      bytes: AUTO_PROFILE_MAX_BYTES + 1024,
      location: "/data/above64m.parquet",
      paths: [],
    },
    10 * 1024 * 1024 * 1024,
  );
  assert.equal(cannotRelaxBuiltIn.auto, false);

  // Remote external table with unknown size skips auto-profile conservatively.
  const unknownRemote = shouldAutoProfileTable({
    kind: "iceberg",
    rows: null,
    bytes: null,
    location: "s3://warehouse/unknown_size",
    paths: [],
  });
  assert.equal(unknownRemote.auto, false);
  assert.ok(unknownRemote.reason?.includes("Remote S3"));
});

test("detectConstantColumn identifies constant columns and suppresses box geometry", () => {
  const constantNum = {
    columnName: "o_shippriority",
    columnType: "Int32",
    min: "0",
    max: "0",
    approxUnique: 1,
    avg: 0,
    std: 0,
    q25: 0,
    q50: 0,
    q75: 0,
    count: 15000,
    nullPercentage: 0,
  };
  assert.deepEqual(detectConstantColumn(constantNum), { isConstant: true, value: "0" });
  assert.equal(computeNumericBoxGeometry(constantNum), null);

  // Constant via approxUnique === 1 even if max is null.
  const singleDistinct = {
    columnName: "region_code",
    columnType: "Utf8",
    min: "US-EAST",
    max: null,
    approxUnique: 1,
    avg: null,
    std: null,
    q25: null,
    q50: null,
    q75: null,
    count: 500,
    nullPercentage: 0,
  };
  assert.deepEqual(detectConstantColumn(singleDistinct), { isConstant: true, value: "US-EAST" });

  // All-NULL column is NOT treated as a constant value.
  const allNull = {
    columnName: "deleted_at",
    columnType: "Timestamp",
    min: null,
    max: null,
    approxUnique: 0,
    avg: null,
    std: null,
    q25: null,
    q50: null,
    q75: null,
    count: 500,
    nullPercentage: 100,
  };
  assert.equal(detectConstantColumn(allNull), null);

  // Non-constant numeric column returns null for constant detection and valid box geometry.
  const varying = {
    columnName: "o_totalprice",
    columnType: "Decimal(15,2)",
    min: "906.73",
    max: "510791.5",
    approxUnique: 14779,
    avg: 151707.1,
    std: 88000,
    q25: 78000,
    q50: 145000,
    q75: 215000,
    count: 15000,
    nullPercentage: 0,
  };
  assert.equal(detectConstantColumn(varying), null);
  assert.ok(computeNumericBoxGeometry(varying) !== null);
});
