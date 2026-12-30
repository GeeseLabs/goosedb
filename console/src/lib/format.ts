export function fmtBytes(bytes: number | null | undefined): string {
  if (bytes == null || !Number.isFinite(bytes)) return "—";
  if (bytes === 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  let val = Math.abs(bytes);
  let idx = 0;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx += 1;
  }
  const fixed = val >= 100 || idx === 0 ? val.toFixed(0) : val >= 10 ? val.toFixed(1) : val.toFixed(2);
  return `${bytes < 0 ? "-" : ""}${fixed} ${units[idx]}`;
}

export function fmtMs(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "—";
  if (ms < 1) return `${(ms * 1000).toFixed(0)} µs`;
  if (ms < 1000) return `${ms.toFixed(1)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

export function fmtNum(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "—";
  return n.toLocaleString();
}

export function fmtPrunedFiles(count: number, incomplete = false): string | null {
  if (count === 0) return incomplete ? "Files pruned: unknown" : null;
  const label = `${fmtNum(count)} ${count === 1 ? "file" : "files"} pruned`;
  return incomplete ? `≥ ${label} (incomplete)` : label;
}

export function fmtPct(pct: number | null | undefined): string {
  if (pct == null || !Number.isFinite(pct)) return "—";
  return `${pct.toFixed(1)}%`;
}

const SQL_KEYWORDS = new Set(
  (
    "aggregate all alter analyze and anti any array as asc asof attach between both by call case " +
    "cast catalog ceil check cluster column connect constraint copy create cross cube " +
    "current_catalog current_database current_date current_role current_schema current_time " +
    "current_timestamp current_user database date default delete desc describe detach distinct " +
    "distribute div drop else end except exclude exists explain extract false fetch filter first " +
    "flatten floor following for foreign format from full group grouping groups having ignore " +
    "ilike in include index inner insert intersect interval into is join key last lateral leading " +
    "left like limit location match_condition matched merge natural next not null nulls offset on " +
    "only or order ordinality outer over partition percent pivot position preceding prewhere " +
    "primary qualify range recursive references rename repeatable replace reset respect returning " +
    "right rollup rows schema select semi session_user set sets settings show some sort substr " +
    "substring summarize table tablesample temp temporary then ties time timestamp timestamptz to " +
    "trailing trim true try_cast type unbounded union unique unnest unpivot update use user using " +
    "values verbose view when where window with within x"
  ).split(" "),
);

/** Quote one identifier unless it is a lowercase non-keyword, which SQL folds to itself. */
export function quoteSingleIdent(part: string): string {
  return /^[a-z_][a-z0-9_]*$/.test(part) && !SQL_KEYWORDS.has(part) ? part : `"${part.replaceAll('"', '""')}"`;
}

export function quoteIdent(name: string): string {
  return name.split(".").map(quoteSingleIdent).join(".");
}

export function isTerminalJobState(state: string): boolean {
  const s = state.toUpperCase();
  return s === "SUCCEEDED" || s === "FAILED" || s === "CANCELLED";
}

export function statePillTone(state: string): "ok" | "info" | "warn" | "err" | "" {
  const s = state.toUpperCase();
  if (s === "SUCCEEDED" || s === "HEALTHY" || s === "OK" || s === "READY" || s === "WARM") return "ok";
  if (s === "RUNNING" || s === "JOINING" || s === "MIXED") return "info";
  if (s === "QUEUED" || s === "DRAINING") return "warn";
  if (s === "UNREACHABLE" || s === "NOT READY") return "err";
  if (s === "FAILED" || s === "ERROR" || s === "OFFLINE" || s === "CANCELLED") return "err";
  return "";
}

export interface SqlSnippet {
  id: string;
  category: "Quick Start" | "Analytics" | "External Files";
  label: string;
  description: string;
  sql: string;
  isTemplate?: boolean;
}

export const SQL_SNIPPETS: SqlSnippet[] = [
  {
    id: "sample-query",
    category: "Quick Start",
    label: "Market Sector Join",
    description: "Trades joined with instruments",
    sql: "SELECT i.sector, COUNT(*) AS trades, ROUND(SUM(t.price * t.qty), 2) AS notional\nFROM sample.market.trades AS t\nJOIN sample.market.instruments AS i ON t.symbol = i.symbol\nGROUP BY i.sector\nORDER BY notional DESC\nLIMIT 25;",
  },
  {
    id: "tables",
    category: "Quick Start",
    label: "List Tables",
    description: "Inspect system catalog schemas & tables",
    sql: "SELECT catalog_name, schema_name, table_name, table_type, format\nFROM system.tables\nORDER BY 1, 2, 3;",
  },
  {
    id: "tpch6",
    category: "Quick Start",
    label: "TPC-H Q6",
    description: "Built-in vectorized lineitem scan",
    sql: "CALL sample_query('tpch', 6);",
  },
  {
    id: "explain-q6",
    category: "Quick Start",
    label: "Explain Analyze Q6",
    description: "White-box operator profile & execution trace",
    sql: "EXPLAIN ANALYZE CALL sample_query('tpch', 6);",
  },
  {
    id: "telemetry-variant",
    category: "Analytics",
    label: "Telemetry Variant",
    description: "Semi-structured JSON event aggregation",
    sql: "SELECT event_type, COUNT(*) AS events, COUNT(DISTINCT user_id) AS users\nFROM sample.telemetry.events\nGROUP BY event_type\nORDER BY events DESC;",
  },
  {
    id: "asof-join",
    category: "Analytics",
    label: "Market ASOF Join",
    description: "Time-aligned trade to latest quote",
    sql: "SELECT t.symbol, t.ts, t.price, q.bid, q.ask\nFROM sample.market.trades t\nASOF JOIN sample.market.quotes q\n  ON t.symbol = q.symbol AND t.ts >= q.ts\nLIMIT 50;",
  },
  {
    id: "summarize",
    category: "Analytics",
    label: "SUMMARIZE",
    description: "Column distribution summary",
    sql: "SUMMARIZE sample.market.trades;",
  },
  {
    id: "pivot",
    category: "Analytics",
    label: "PIVOT",
    description: "Cross-tab aggregation by side",
    sql: "PIVOT sample.market.trades ON side USING COUNT(*) GROUP BY symbol LIMIT 25;",
  },
  {
    id: "qualify",
    category: "Analytics",
    label: "QUALIFY Top-N",
    description: "Per-symbol top trades via window filter",
    sql: "SELECT symbol, ts, price, qty\nFROM sample.market.trades\nQUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY price DESC) <= 3\nLIMIT 30;",
  },
  {
    id: "read-parquet",
    category: "External Files",
    label: "Read Parquet",
    description: "Direct Parquet file/glob query",
    sql: "SELECT * FROM read_parquet('/data/events/*.parquet') LIMIT 50;",
    isTemplate: true,
  },
  {
    id: "read-goose",
    category: "External Files",
    label: "Read .goose File",
    description: "Native .goose single-table file scan",
    sql: "SELECT * FROM read_goose('/data/events.goose') LIMIT 50;",
    isTemplate: true,
  },
  {
    id: "read-csv",
    category: "External Files",
    label: "Read Compressed CSV",
    description: "Parallel zstd/gzip CSV scan",
    sql: "SELECT * FROM read_csv('/data/metrics.csv.zst') LIMIT 50;",
    isTemplate: true,
  },
  {
    id: "read-jsonl",
    category: "External Files",
    label: "Read JSONL (Variant)",
    description: "Direct NDJSON scan into Variant",
    sql: "SELECT * FROM read_jsonl('/data/logs.jsonl.gz') LIMIT 50;",
    isTemplate: true,
  },
  {
    id: "copy-goose",
    category: "External Files",
    label: "Copy to Goose",
    description: "Materialize query into native .goose",
    sql: "COPY (SELECT * FROM sample.market.trades LIMIT 1000) TO '/data/trades.goose' WITH (FORMAT GOOSE);",
    isTemplate: true,
  },
];

export interface TokenSpan {
  cls?: string;
  text: string;
}

const PLAN_TOK =
  /(--[^\n]*)|\b(Physical\w+|TableScan|ParquetScan|IcebergScan|SortLimit|HashAggregate|HashJoin|BroadcastBuild|PartitionedHash|Filter|Scan|Projection|Limit|Sort|Join|Exchange|Choice\(selected\)|Choice\(rejected\))\b/g;

export function tokenizePlan(src: string): TokenSpan[] {
  const spans: TokenSpan[] = [];
  let last = 0;
  for (const m of src.matchAll(PLAN_TOK)) {
    const idx = m.index ?? 0;
    if (idx > last) spans.push({ text: src.slice(last, idx) });
    const [full, com, op] = m;
    if (com) spans.push({ cls: "syn-com", text: full });
    else if (op) spans.push({ cls: "syn-op", text: full });
    else spans.push({ text: full });
    last = idx + full.length;
  }
  if (last < src.length) spans.push({ text: src.slice(last) });
  return spans;
}

const SQL_TOK =
  /(--[^\n]*)|('(?:''|[^'])*')|\b(SELECT|FROM|WHERE|JOIN|INNER|LEFT|RIGHT|FULL|ASOF|ON|GROUP|ORDER|BY|LIMIT|OFFSET|AS|AND|OR|NOT|IN|IS|NULL|DESC|ASC|ALL|DISTINCT|CALL|EXPLAIN|ANALYZE|VERBOSE|SHOW|STATS|TIMESTAMP|DATE|OPTIMIZE|TABLE|WITH|AT|VERSION|CASE|WHEN|THEN|ELSE|END|QUALIFY|PIVOT|SUMMARIZE|COPY|TO|OVER|PARTITION)\b|\b(COUNT|SUM|AVG|MIN|MAX|ROUND|DATE_TRUNC|COALESCE|ROW_NUMBER|read_parquet|read_goose|read_csv|read_tsv|read_jsonl|read_avro|read_iceberg|iceberg_snapshots|iceberg_files|iceberg_manifests|iceberg_partitions|iceberg_history|iceberg_diff)\b|\b(\d+(?:\.\d+)?)\b/gi;

export function tokenizeSql(src: string): TokenSpan[] {
  const spans: TokenSpan[] = [];
  let last = 0;
  for (const m of src.matchAll(SQL_TOK)) {
    const idx = m.index ?? 0;
    if (idx > last) spans.push({ text: src.slice(last, idx) });
    const [full, com, str, kw, fn, num] = m;
    if (com) spans.push({ cls: "syn-com", text: full });
    else if (str) spans.push({ cls: "syn-str", text: full });
    else if (kw) spans.push({ cls: "syn-kw", text: full });
    else if (fn) spans.push({ cls: "syn-fn", text: full });
    else if (num) spans.push({ cls: "syn-num", text: full });
    else spans.push({ text: full });
    last = idx + full.length;
  }
  if (last < src.length) spans.push({ text: src.slice(last) });
  return spans;
}

export function isNumericDataType(rawType: string | null | undefined): boolean {
  if (!rawType) return false;
  const label = rawType.trim().toLowerCase();
  return /^(u?(int(\d+|eger)?|tinyint|smallint|bigint|hugeint)|float(\d+)?|double|real|decimal(\d+)?|numeric)(\b|\(|$)/.test(
    label,
  );
}

export function columnTypeGlyph(rawType: string): string {
  const label = rawType.toLowerCase();
  if (isNumericDataType(rawType)) return "123";
  if (/^(utf8|string|varchar|char|text|largeutf8)/.test(label)) return "Aa";
  if (/^bool/.test(label)) return "T/F";
  if (/^(date|time|timestamp|interval|duration)/.test(label)) return "◷";
  if (/^(struct|list|map|json|array|union|variant)/.test(label)) return "{}";
  return "·";
}

export function downloadBlob(blob: Blob, filename: string): void {
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  document.body.appendChild(a);
  a.click();
  a.remove();
  URL.revokeObjectURL(url);
}

const PLAIN_NUMERIC_RE = /^([+-]?)(\d+)(?:\.(\d+))?$/;
const SCI_OR_SPECIAL_NUMERIC_RE = /^([+-]?(?:\d+(?:\.\d*)?|\.\d+)[eE][+-]?\d+|NaN|[+-]?Infinity)$/;

export function compareNumericValues(a: unknown, b: unknown, type: string): number | null {
  if (/^(?:u?(?:tiny|small|big|huge)?int|decimal|numeric)/i.test(type.trim())) {
    const x = PLAIN_NUMERIC_RE.exec(String(a).trim());
    const y = PLAIN_NUMERIC_RE.exec(String(b).trim());
    if (!x || !y) return null;
    const scale = Math.max(x[3]?.length ?? 0, y[3]?.length ?? 0);
    const units = ([, sign, whole, fraction = ""]: RegExpExecArray) =>
      BigInt(sign + whole + fraction.padEnd(scale, "0"));
    const left = units(x), right = units(y);
    return left < right ? -1 : left > right ? 1 : 0;
  }
  const x = Number(a), y = Number(b);
  return Number.isFinite(x) && Number.isFinite(y) ? x - y : null;
}

export function formatNumericText(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed) return null;
  const match = PLAIN_NUMERIC_RE.exec(trimmed);
  if (match) {
    const [, sign, intPart, fracPart] = match;
    const grouped = intPart.replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    const isZero = /^0+$/.test(intPart) && (!fracPart || /^0+$/.test(fracPart));
    const cleanSign = sign === "-" && !isZero ? "-" : "";
    return fracPart !== undefined ? `${cleanSign}${grouped}.${fracPart}` : `${cleanSign}${grouped}`;
  }
  if (SCI_OR_SPECIAL_NUMERIC_RE.test(trimmed)) {
    return trimmed;
  }
  return null;
}

export function formatCell(
  val: unknown,
  dataType?: string,
): { text: string; kind: "null" | "bool" | "json" | "num" | "str" } {
  if (val === null || val === undefined) return { text: "NULL", kind: "null" };
  if (dataType?.toUpperCase() === "VARIANT") {
    return { text: typeof val === "string" ? val : JSON.stringify(val), kind: "json" };
  }
  if (typeof val === "boolean") return { text: val ? "true" : "false", kind: "bool" };
  if (typeof val === "number") {
    if (!Number.isFinite(val)) return { text: String(val), kind: "num" };
    return { text: formatNumericText(String(val)) ?? String(val), kind: "num" };
  }
  if (typeof val === "string" && isNumericDataType(dataType)) {
    const formatted = formatNumericText(val);
    if (formatted !== null) return { text: formatted, kind: "num" };
  }
  if (typeof val === "object") return { text: JSON.stringify(val), kind: "json" };
  return { text: String(val), kind: "str" };
}
