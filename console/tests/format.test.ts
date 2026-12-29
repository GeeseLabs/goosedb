import assert from "node:assert/strict";
import test from "node:test";
import {
  SQL_SNIPPETS,
  compareNumericValues,
  fmtPrunedFiles,
  formatCell,
  formatNumericText,
  isNumericDataType,
  isTerminalJobState,
  quoteIdent,
  quoteSingleIdent,
} from "../src/lib/format.ts";
import { parseParamValue, rowsToTsv } from "../src/lib/sql.ts";

test("number and JSON parameters reject unsafe integers", () => {
  for (const kind of ["number", "json"] as const) {
    assert.deepEqual(parseParamValue({ kind, raw: "9007199254740993" }), {
      ok: false,
      error: "Unsafe integer. Use a string and an explicit SQL cast.",
    });
    assert.deepEqual(parseParamValue({ kind, raw: "-9223372036854775808" }), {
      ok: false,
      error: "Unsafe integer. Use a string and an explicit SQL cast.",
    });
    assert.deepEqual(parseParamValue({ kind, raw: "9007199254740991" }), { ok: true, value: 9007199254740991 });
  }
  assert.equal(parseParamValue({ kind: "json", raw: '{"x":[-9007199254740993]}' }).ok, false);
  assert.deepEqual(parseParamValue({ kind: "json", raw: '["9007199254740993"]' }), { ok: true, value: ["9007199254740993"] });
  assert.deepEqual(parseParamValue({ kind: "number", raw: "1e20" }), { ok: true, value: 1e20 });
  assert.deepEqual(parseParamValue({ kind: "number", raw: "6.022e23" }), { ok: true, value: 6.022e23 });
  assert.deepEqual(parseParamValue({ kind: "number", raw: "10000000000000000.5" }), { ok: true, value: 10000000000000000.5 });
  assert.deepEqual(parseParamValue({ kind: "json", raw: '{"avogadro": 6.022e23}' }), { ok: true, value: { avogadro: 6.022e23 } });
  assert.deepEqual(parseParamValue({ kind: "number", raw: "Infinity" }), { ok: false, error: 'invalid number "Infinity"' });
});

test("grid comparisons preserve exact integer and decimal order", () => {
  assert.equal(compareNumericValues("9007199254740993", "9007199254740992", "BIGINT"), 1);
  assert.equal(compareNumericValues("1.00000000000000001", "1", "DECIMAL(20,17)"), 1);
  assert.equal(compareNumericValues("-1.2", "-1.20", "DECIMAL(3,2)"), 0);
});

test("TSV distinguishes null, empty text and escaped delimiters", () => {
  const rows = [[null], [""], ["NULL"], ["\\N"], ["a\tb\r\nc\\d"]];
  assert.notEqual(formatCell(null).kind, formatCell("NULL").kind);
  assert.equal(rowsToTsv([{ name: "x", data_type: "UTF8", nullable: true }], rows),
    "x\n\\N\n\nNULL\n\\\\N\na\\tb\\r\\nc\\\\d");
});

test("file pruning distinguishes exact counts, lower bounds and unknown totals", () => {
  assert.equal(fmtPrunedFiles(0), null);
  assert.equal(fmtPrunedFiles(1, false), "1 file pruned");
  assert.equal(fmtPrunedFiles(2), "2 files pruned");
  assert.equal(fmtPrunedFiles(0, true), "Files pruned: unknown");
  assert.equal(fmtPrunedFiles(2, true), "≥ 2 files pruned (incomplete)");
});

test("cells distinguish NULL from text and keep markup as literal text", () => {
  assert.deepEqual(formatCell(null), { text: "NULL", kind: "null" });
  assert.deepEqual(formatCell(undefined), { text: "NULL", kind: "null" });
  assert.deepEqual(formatCell("NULL"), { text: "NULL", kind: "str" });
  assert.deepEqual(formatCell(""), { text: "", kind: "str" });
  // Cells render as React text nodes, so the markup is shown, never parsed.
  assert.deepEqual(formatCell("<img src=x onerror=alert(1)>"), { text: "<img src=x onerror=alert(1)>", kind: "str" });
  assert.deepEqual(formatCell({ k: "</td>" }), { text: '{"k":"</td>"}', kind: "json" });
  assert.deepEqual(formatCell(false), { text: "false", kind: "bool" });
});

test("non-finite floats and exact integers keep their values", () => {
  assert.deepEqual(formatCell(NaN), { text: "NaN", kind: "num" });
  assert.deepEqual(formatCell(-Infinity), { text: "-Infinity", kind: "num" });
  for (const text of ["NaN", "Infinity", "-Infinity"]) {
    assert.deepEqual(formatCell(text, "FLOAT64"), { text, kind: "num" });
  }
  // 64-bit values beyond 2^53 arrive as strings and must not be rounded through Number.
  assert.deepEqual(formatCell("-9223372036854775808", "INT64"), { text: "-9,223,372,036,854,775,808", kind: "num" });
  assert.deepEqual(formatCell("18446744073709551615", "UINT64"), { text: "18,446,744,073,709,551,615", kind: "num" });
  assert.deepEqual(formatCell("-0.0000", "DECIMAL(9,4)"), { text: "0.0000", kind: "num" });
  assert.deepEqual(formatCell("12", "UTF8"), { text: "12", kind: "str" });
  assert.equal(formatNumericText("1e400"), "1e400");
  assert.equal(formatNumericText("12abc"), null);
  assert.ok(isNumericDataType("DECIMAL(38,10)") && isNumericDataType("uint64") && !isNumericDataType("TIMESTAMP"));
});

test("terminal job states are case-insensitive", () => {
  for (const state of ["SUCCEEDED", "failed", "Cancelled"]) assert.ok(isTerminalJobState(state));
  for (const state of ["QUEUED", "RUNNING", ""]) assert.ok(!isTerminalJobState(state));
});

test("read-goose starter snippet uses single-table .goose syntax", () => {
  const gooseSnippet = SQL_SNIPPETS.find((s) => s.id === "read-goose");
  assert.ok(gooseSnippet, "missing read-goose snippet");
  assert.equal(gooseSnippet.label, "Read .goose File");
  assert.equal(gooseSnippet.sql, "SELECT * FROM read_goose('/data/events.goose') LIMIT 50;");
  assert.equal(gooseSnippet.isTemplate, true);
  for (const snippet of SQL_SNIPPETS) {
    assert.ok(
      !/read_goose\s*\([^)]*,/.test(snippet.sql),
      `read_goose must use single-argument .goose path in snippet ${snippet.id}: ${snippet.sql}`,
    );
  }
});

test("identifiers are bare only when SQL folds them to themselves", () => {
  for (const name of ["id", "_x9", "o_orderdate"]) assert.equal(quoteSingleIdent(name), name);
  for (const name of [
    "UpperIce",
    "select",
    "current_timestamp",
    "current_role",
    "interval",
    "try_cast",
    "unnest",
    "lateral",
    "div",
    "asof",
    "tablesample",
    "filter",
    "settings",
    "prewhere",
    "exclude",
    "replace",
    "rename",
    "within",
    "summarize",
    "both",
    "cube",
    "grouping",
    "ignore",
    "leading",
    "ordinality",
    "percent",
    "respect",
    "rollup",
    "sets",
    "ties",
    "trailing",
    "9a",
    "a-b",
    "a b",
    "a.b",
    "é",
    "a$b",
    "",
  ]) {
    assert.equal(quoteSingleIdent(name), `"${name}"`);
  }
  assert.equal(quoteSingleIdent('a"b'), '"a""b"');
  assert.equal(quoteIdent("lake.Sales.order"), 'lake."Sales"."order"');
});
