import assert from "node:assert/strict";
import test from "node:test";
import { applyFocusToTabs, DEFAULT_SAMPLE_SQL, resolveUiFocus } from "../src/lib/uiFocus.ts";
import type { TableSummaryTarget } from "../src/lib/tableSummary.ts";

function makeItem(
  catalogName: string,
  tableName: string,
  format = "parquet",
): TableSummaryTarget {
  return {
    name: tableName,
    fq: `${catalogName}.${tableName}`,
    namespace: catalogName,
    catalogName,
    catalogType: "directory",
    schemaName: "",
    tableName,
    relationParts: [catalogName, tableName],
    tableType: "TABLE",
    format,
    kind: format,
    paths: [],
    partitionBy: [],
    fields: [],
  };
}

test("resolveUiFocus prefills explicit file SQL immediately and matches local table when loaded", () => {
  const focus = {
    label: "sales.csv",
    catalog: "local",
    table: "sales",
    sql: "SELECT *\nFROM '/tmp/sales.csv'\nLIMIT 100;",
  };
  const beforeCatalog = resolveUiFocus(focus, [], false);
  assert.equal(beforeCatalog.prefillSql, focus.sql);
  assert.equal(beforeCatalog.tabTitle, "sales.csv");
  assert.equal(beforeCatalog.targetTable, null);

  const sales = makeItem("local", "sales", "csv");
  const afterCatalog = resolveUiFocus(focus, [makeItem("sample", "trades"), sales], true);
  assert.equal(afterCatalog.targetTable?.fq, "local.sales");
  assert.equal(afterCatalog.prefillSql, focus.sql);
});

test("resolveUiFocus picks first table in focused directory catalog and generates SELECT LIMIT 100", () => {
  const focus = { label: "lake_dir", catalog: "local" };
  assert.equal(resolveUiFocus(focus, [], false).prefillSql, null);

  const orders = makeItem("local", "orders", "goose");
  const resolved = resolveUiFocus(focus, [makeItem("sample", "trades"), orders], true);
  assert.equal(resolved.targetTable?.fq, "local.orders");
  assert.equal(resolved.prefillSql, "SELECT *\nFROM local.orders\nLIMIT 100;");
  assert.equal(resolved.tabTitle, "orders");
});

test("applyFocusToTabs replaces untouched default tab or appends a new tab without clobbering user SQL", () => {
  const defaultTabs = [{ id: "tab-1", title: "Query 1", sql: DEFAULT_SAMPLE_SQL }];
  const replaced = applyFocusToTabs(
    defaultTabs,
    "tab-1",
    "SELECT *\nFROM local.sales\nLIMIT 100;",
    "sales.csv",
    "tab-2",
  );
  assert.equal(replaced.createdNew, false);
  assert.equal(replaced.tabs.length, 1);
  assert.equal(replaced.tabs[0].title, "sales.csv");
  assert.equal(replaced.tabs[0].sql, "SELECT *\nFROM local.sales\nLIMIT 100;");

  const customTabs = [{ id: "tab-1", title: "My Work", sql: "SELECT 42;" }];
  const appended = applyFocusToTabs(
    customTabs,
    "tab-1",
    "SELECT *\nFROM local.sales\nLIMIT 100;",
    "sales.csv",
    "tab-2",
  );
  assert.equal(appended.createdNew, true);
  assert.equal(appended.activeTabId, "tab-2");
  assert.equal(appended.tabs.length, 2);
  assert.equal(appended.tabs[0].sql, "SELECT 42;");
  assert.equal(appended.tabs[1].sql, "SELECT *\nFROM local.sales\nLIMIT 100;");

  const deduped = applyFocusToTabs(
    appended.tabs,
    "tab-1",
    "SELECT *\nFROM local.sales\nLIMIT 100;",
    "sales.csv",
    "tab-3",
  );
  assert.equal(deduped.createdNew, false);
  assert.equal(deduped.activeTabId, "tab-2");
  assert.equal(deduped.tabs.length, 2);
});
