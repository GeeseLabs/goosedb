import assert from "node:assert/strict";
import test from "node:test";
import {
  AUTO_PROFILE_MAX_BYTES,
  AUTO_PROFILE_MAX_ROWS,
  buildDescribeSql,
  buildIcebergFilesSummarySql,
  buildIcebergOptimizeSql,
  buildIcebergSnapshotsSql,
  buildIcebergTimeTravelSql,
  buildPreviewSql,
  buildReadParquetSql,
  buildReadPathSql,
  buildSummarizeSql,
  buildSystemColumnsSql,
  buildTableDefinitionSql,
  buildTablePropertiesSql,
  CATALOG_DISCOVERY_SQL,
  columnTypeGlyph,
  computeNumericBoxGeometry,
  detectConstantColumn,
  getCachedTableSummary,
  invalidateTableSummaryCache,
  isIcebergTarget,
  isParquetPath,
  parseCatalogDiscoveryRows,
  parseDescribeRows,
  parseIcebergFilesSummaryRows,
  parseIcebergSnapshotsRows,
  parseIcebergTimestampMs,
  parseSummarizeRows,
  parseSystemColumnsRows,
  parseTablePropertiesRows,
  quoteRelation,
  relationPartsForSystemEntry,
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

  updateCachedTableSummary(key, { icebergStorageUnavailable: true });
  assert.equal(getCachedTableSummary(key)?.summarizeRowCount, 15000);
  assert.equal(getCachedTableSummary(key)?.icebergStorageUnavailable, true);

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

test("system.* and iceberg_* builders/parsers preserve >2^53 snapshot IDs, UTC timestamps, and canonical v1.0 SQL", () => {
  assert.ok(CATALOG_DISCOVERY_SQL.includes("FROM system.catalogs"));
  assert.ok(CATALOG_DISCOVERY_SQL.includes("FROM system.schemas"));
  assert.ok(CATALOG_DISCOVERY_SQL.includes("FROM system.tables"));
  assert.ok(CATALOG_DISCOVERY_SQL.includes("FROM system.views"));

  const catalog = parseCatalogDiscoveryRows(
    ["entry_kind", "catalog_name", "schema_name", "relation_name", "rel_type", "format", "read_only"],
    [
      ["catalog", "memory", "", "", "memory", "memory", false],
      ["catalog", "lake", "", "", "iceberg", "iceberg", false],
      ["catalog", "remote", "", "", "iceberg_rest", "iceberg_rest", false],
      ["catalog", "archive", "", "", "directory", "directory", true],
      ["schema", "lake", "sales", "", "SCHEMA", "", false],
      ["table", "memory", "default", "local_orders", "BASE TABLE", "parquet", false],
      ["table", "lake", "sales", "events", "BASE TABLE", "iceberg", false],
      ["table", "remote", "analytics.events_db", "clicks", "BASE TABLE", "iceberg", false],
      ["view", "memory", "default", "top_orders", "VIEW", "view", false],
    ],
  );
  assert.equal(catalog.catalogs.length, 4);
  assert.equal(catalog.tables.length, 4);
  assert.deepEqual(
    catalog.tables.map((t) => ({ name: t.name, format: t.format, kind: t.kind, readOnly: t.read_only })),
    [
      { name: "local_orders", format: "parquet", kind: "parquet", readOnly: false },
      { name: "lake.sales.events", format: "iceberg", kind: "iceberg", readOnly: false },
      { name: "remote.analytics.events_db.clicks", format: "iceberg", kind: "iceberg", readOnly: false },
      { name: "top_orders", format: "view", kind: "view", readOnly: true },
    ],
  );

  assert.equal(isIcebergTarget({ kind: "iceberg", format: "iceberg" }), true);
  assert.equal(isIcebergTarget({ kind: "parquet", format: "parquet" }), false);
  assert.equal(isIcebergTarget({ kind: "goose", format: "goose" }), false);
  assert.equal(isIcebergTarget({ kind: "view", format: "view" }), false);

  const colsSql = buildSystemColumnsSql("lake", "sales's", "events");
  assert.ok(colsSql.includes("WHERE catalog_name = 'lake' AND schema_name = 'sales''s' AND table_name = 'events'"));
  assert.deepEqual(
    parseSystemColumnsRows(["column_name", "data_type", "is_nullable"], [["id", "BIGINT", "NO"], ["ts", "TIMESTAMP", "YES"]]),
    [
      { name: "id", data_type: "BIGINT", nullable: false },
      { name: "ts", data_type: "TIMESTAMP", nullable: true },
    ],
  );

  const propsSql = buildTablePropertiesSql("lake", "sales", "events");
  assert.ok(propsSql.includes("FROM system.table_properties"));
  const props = parseTablePropertiesRows(["key", "value"], [["format-version", "2"]]);
  assert.deepEqual(props, [{ key: "format-version", value: "2" }]);

  // DDL uses canonical WITH (...), never TBLPROPERTIES.
  const ddlWithProps = buildTableDefinitionSql(
    { fq: "lake.sales.events", kind: "iceberg", format: "iceberg", partitionBy: [] },
    [{ name: "id", dataType: "BIGINT", nullable: false }],
    props,
  );
  assert.ok(ddlWithProps.includes("WITH (\n  'format-version' = '2'\n);"));
  assert.equal(ddlWithProps.includes("TBLPROPERTIES"), false);

  // Iceberg snapshots & files SQL + parsers (exact > 2^53 snapshot ID and UTC space-separated timestamp).
  assert.equal(
    buildIcebergSnapshotsSql("lake.sales.events", 12),
    "SELECT *\nFROM iceberg_snapshots('lake.sales.events')\nORDER BY committed_at DESC\nLIMIT 12;",
  );
  assert.ok(buildIcebergFilesSummarySql("lake.sales.events").includes("FROM iceberg_files('lake.sales.events');"));
  assert.equal(parseIcebergTimestampMs("2026-04-12 08:15:30.123456"), Date.UTC(2026, 3, 12, 8, 15, 30, 123));

  const snaps = parseIcebergSnapshotsRows(
    ["committed_at", "snapshot_id", "parent_id", "operation", "manifest_list", "summary"],
    [
      [
        "2026-04-12 08:15:30.123456",
        "9007199254740993",
        "9007199254740992",
        "append",
        "s3://lake/snap.avro",
        { "added-data-files": "2" },
      ],
    ],
  );
  assert.equal(snaps[0].snapshotId, "9007199254740993");
  assert.equal(snaps[0].parentId, "9007199254740992");
  assert.equal(snaps[0].timestampMs, Date.UTC(2026, 3, 12, 8, 15, 30, 123));

  const fileStats = parseIcebergFilesSummaryRows(
    ["data_files", "small_files", "delete_files", "data_bytes", "data_records"],
    [[4, 0, 0, 268435456, 100000]],
  );
  assert.equal(fileStats.compactionRecommended, false);
  assert.equal(fileStats.avgFileBytes, 67108864);

  // Canonical AT (VERSION => ...) and OPTIMIZE TABLE ... WITH (DATA, MANIFESTS) syntax.
  assert.equal(
    buildIcebergTimeTravelSql("lake.sales.events", "9007199254740993", 100),
    "SELECT *\nFROM lake.sales.events AT (VERSION => 9007199254740993)\nLIMIT 100;",
  );
  assert.throws(() => buildIcebergTimeTravelSql("lake.sales.events", "123; DROP TABLE x"));
  assert.equal(
    buildIcebergOptimizeSql("lake.sales.events"),
    "OPTIMIZE TABLE lake.sales.events WITH (DATA, MANIFESTS);",
  );
});

test("relation names quote mixed case and keywords, and preserve named-schema catalogs", () => {
  for (const type of ["cas", "iceberg", "iceberg_rest"]) {
    assert.deepEqual(relationPartsForSystemEntry("lake", type, "default", "t"), ["lake", "default", "t"]);
    assert.deepEqual(relationPartsForSystemEntry("lake", type, "", "t"), ["lake", "default", "t"]);
    const mixed = relationPartsForSystemEntry("lake", type, "Sales", "UpperIce");
    assert.deepEqual(mixed, ["lake", "Sales", "UpperIce"]);
    assert.equal(quoteRelation("unused", mixed), 'lake."Sales"."UpperIce"');
    const nested = relationPartsForSystemEntry("lake", type, "a.B c", "UpperIce");
    assert.deepEqual(nested, ["lake", "a", "B c", "UpperIce"]);
    assert.equal(quoteRelation("unused", nested), 'lake.a."B c"."UpperIce"');
    assert.equal(nested.some((part) => part.includes("\x1f")), false);
  }
  assert.deepEqual(relationPartsForSystemEntry("raw", "directory", "", "t", true), ["raw", "t"]);
  assert.deepEqual(relationPartsForSystemEntry("raw", "directory", "default", "t", true), ["raw", "default", "t"]);
  assert.deepEqual(relationPartsForSystemEntry("raw", "directory", "default", "t", false), ["raw", "t"]);
  // Exact-case "default" only: a physical Default/ directory stays qualified.
  assert.deepEqual(relationPartsForSystemEntry("raw", "directory", "Default", "t", false), ["raw", "Default", "t"]);
  assert.deepEqual(relationPartsForSystemEntry("raw", "directory", "a.b", "t", false), ["raw", "a", "b", "t"]);
  assert.deepEqual(relationPartsForSystemEntry("memory", "memory", "default", "t"), ["t"]);
  // An external mount named "memory" keeps its qualifier for mount tables, while local temp/views stay unqualified.
  assert.deepEqual(
    relationPartsForSystemEntry("memory", "directory", "default", "t", false, { tableType: "BASE TABLE", format: "parquet" }),
    ["memory", "t"],
  );
  assert.deepEqual(
    relationPartsForSystemEntry("memory", "directory", "default", "tmp_t", false, { tableType: "LOCAL TEMPORARY", format: "memory" }),
    ["tmp_t"],
  );
  assert.deepEqual(
    relationPartsForSystemEntry("memory", "directory", "default", "local_v", false, { tableType: "VIEW", format: "view" }),
    ["local_v"],
  );
  assert.deepEqual(relationPartsForSystemEntry("memory", "cas", "default", "t"), ["memory", "default", "t"]);
  assert.equal(quoteRelation("lake.default.Select"), 'lake."default"."Select"');
  assert.equal(quoteRelation("ignored", ["odd.tbl", 'a"b', "order"]), '"odd.tbl"."a""b"."order"');

  // Directory discovery disambiguates root vs default/ subdirectory via system.schemas' "" marker.
  const dirCatalog = parseCatalogDiscoveryRows(
    ["entry_kind", "catalog_name", "schema_name", "relation_name", "rel_type", "format", "read_only"],
    [
      ["catalog", "plain", "", "", "directory", "directory", true],
      ["schema", "plain", "default", "", "SCHEMA", "", false],
      ["table", "plain", "default", "root_tbl", "BASE TABLE", "parquet", true],
      ["catalog", "mixed", "", "", "directory", "directory", true],
      ["schema", "mixed", "", "", "SCHEMA", "", false],
      ["schema", "mixed", "default", "", "SCHEMA", "", false],
      ["table", "mixed", "", "t", "BASE TABLE", "parquet", true],
      ["table", "mixed", "default", "t", "BASE TABLE", "parquet", true],
    ],
  );
  assert.deepEqual(
    dirCatalog.tables.map((t) => t.name),
    ["plain.root_tbl", "mixed.t", "mixed.default.t"],
  );
});

test("table definitions decode and omit the internal partition property", () => {
  const target = { fq: "lake.s.t", kind: "csv", format: "csv", partitionBy: ["Day"] };
  const fields = [{ name: "Day", dataType: "DATE" }];
  const internal = { key: "goose.partition_columns", value: '["Day"]' };
  assert.equal(
    buildTableDefinitionSql(target, fields, [internal]),
    'CREATE TABLE lake.s.t (\n  "Day" DATE\n)\nUSING CSV\nPARTITION BY ("Day");',
  );
  // Even when Preview opened before Definition (empty partitionBy/partitionKey), decode the property.
  const previewOnly = { fq: "lake.s.t", kind: "csv", format: "csv", partitionBy: [] as string[] };
  assert.equal(
    buildTableDefinitionSql(previewOnly, fields, [{ key: "goose.partition_columns", value: '["Day","Region"]' }]),
    'CREATE TABLE lake.s.t (\n  "Day" DATE\n)\nUSING CSV\nPARTITION BY ("Day", "Region");',
  );
  // Ordered partition metadata takes precedence over unordered DESCRIBE partitionKey flags.
  const orderedFields = [
    { name: "a", dataType: "INT64", partitionKey: true },
    { name: "b", dataType: "INT64", partitionKey: true },
  ];
  assert.equal(
    buildTableDefinitionSql(previewOnly, orderedFields, [{ key: "goose.partition_columns", value: '["b","a"]' }]),
    "CREATE TABLE lake.s.t (\n  a INT64,\n  b INT64\n)\nUSING CSV\nPARTITION BY (b, a);",
  );
  // Iceberg and custom-driver properties named goose.partition_columns are preserved verbatim.
  for (const customTarget of [
    { fq: "lake.s.ice", catalogType: "iceberg", kind: "iceberg", format: "iceberg", partitionBy: [] as string[] },
    { fq: "lake.s.plug", catalogType: "cas", kind: "custom_driver", format: "custom_driver", partitionBy: [] as string[] },
    { fq: "local_csv", catalogType: "memory", kind: "csv", format: "csv", partitionBy: [] as string[] },
  ]) {
    const customSql = buildTableDefinitionSql(
      customTarget,
      [{ name: "id", dataType: "INT64" }],
      [{ key: "goose.partition_columns", value: '["id"]' }],
    );
    assert.ok(!customSql.includes("PARTITION BY"), `${customTarget.fq}: ${customSql}`);
    assert.ok(customSql.includes("'goose.partition_columns' = '[\"id\"]'"), `${customTarget.fq}: ${customSql}`);
  }
  const sql = buildTableDefinitionSql(target, fields, [internal, { key: "owner", value: "o'k" }]);
  assert.ok(sql.endsWith("WITH (\n  'owner' = 'o''k'\n);"), sql);
  assert.ok(!sql.includes("goose.partition_columns"), sql);
});

test("file previews escape paths and recognize every Parquet extension", () => {
  assert.equal(buildReadParquetSql("/it's/a.pq"), "SELECT * FROM read_parquet('/it''s/a.pq') LIMIT 100;");
  for (const path of ["a.parquet", "a.PARQUET", "a.parq", "s3://b/a.Pq"]) assert.ok(isParquetPath(path), path);
  for (const path of ["a.csv", "a.parquet.gz", "parquet", "apq"]) assert.ok(!isParquetPath(path), path);
});

test("buildReadPathSql generates format-specific table functions for non-Parquet paths", () => {
  const fallback = "SELECT *\nFROM local.tbl\nLIMIT 100;";
  assert.equal(
    buildReadPathSql("/data/events.parquet", fallback),
    "SELECT * FROM read_parquet('/data/events.parquet') LIMIT 100;",
  );
  assert.equal(
    buildReadPathSql("/data/table.goose", fallback),
    "SELECT * FROM read_goose('/data/table.goose') LIMIT 100;",
  );
  assert.equal(
    buildReadPathSql("/data/it's/sales.csv.gz", fallback),
    "SELECT * FROM read_csv('/data/it''s/sales.csv.gz') LIMIT 100;",
  );
  assert.equal(
    buildReadPathSql("/data/metrics.tsv.zst", fallback),
    "SELECT * FROM read_tsv('/data/metrics.tsv.zst') LIMIT 100;",
  );
  assert.equal(
    buildReadPathSql("/data/logs.ndjson.gz", fallback),
    "SELECT * FROM read_jsonl('/data/logs.ndjson.gz') LIMIT 100;",
  );
  assert.equal(
    buildReadPathSql("/data/records.json", fallback),
    "SELECT * FROM read_jsonl('/data/records.json') LIMIT 100;",
  );
  assert.equal(buildReadPathSql("s3://bucket/warehouse/orders", fallback), fallback);
});
