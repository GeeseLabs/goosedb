import type { FieldDto } from "../types";

export interface SqlStatementSpan {
  sql: string;
  from: number;
  to: number;
}

export interface TargetStatement {
  from: number;
  sql: string;
  mode: "selection" | "statement" | "all";
  statementCount: number;
  statementIndex: number;
}

export type ParamKind = "string" | "number" | "boolean" | "json";

export interface ParamEntry {
  raw: string;
  kind: ParamKind;
}

export interface ColumnQuickStats {
  nonNull: number;
  nullCount: number;
  nullPct: number;
  distinct: number;
  min?: string;
  max?: string;
  avg?: number;
  histogram?: { from: number; to: number; count: number }[];
  topValues?: { label: string; count: number; pct: number }[];
}

/**
 * Derive the current runtime origin without embedding literal scheme prefixes
 * in the compiled single-file air-gapped HTML bundle.
 */
export function getRuntimeOrigin(): string {
  if (typeof window !== "undefined") {
    if (window.location.origin && window.location.origin !== "null") {
      return window.location.origin;
    }
    const proto = window.location.protocol || "http:";
    const host = window.location.host || "127.0.0.1:8080";
    return [proto, host].join("//");
  }
  return ["http:", "127.0.0.1:8080"].join("//");
}

const DOLLAR_QUOTE = /\$(?:[\p{Alphabetic}_][\p{Alphabetic}\p{N}_]*)?\$/uy;
const PARAM_TOKEN = /\$[\p{Alphabetic}\p{N}_]+/uy;
const ASCII_PARAM = /^\$[A-Za-z0-9_]+$/;
const WORD = /[\p{Alphabetic}\p{N}_][\p{Alphabetic}\p{N}_$]*/uy;

function matchAt(pattern: RegExp, text: string, at: number): string | undefined {
  pattern.lastIndex = at;
  return pattern.exec(text)?.[0];
}

/** End of the line comment or nested block comment starting at `at`, or `at` when there is none. */
function skipComment(text: string, at: number): number {
  const len = text.length;
  let i = at;
  if (text.startsWith("--", i)) {
    while (i < len && text[i] !== "\n" && text[i] !== "\r") i += 1;
  } else if (text.startsWith("/*", i)) {
    let depth = 1;
    i += 2;
    while (i < len && depth > 0) {
      if (text.startsWith("/*", i)) {
        depth += 1;
        i += 2;
      } else if (text.startsWith("*/", i)) {
        depth -= 1;
        i += 2;
      } else {
        i += 1;
      }
    }
  }
  return i;
}

/**
 * End of the comment, string, quoted identifier or word starting at `at`, or `at` for any
 * other character. An unterminated token extends to the end of the text.
 */
function skipLexeme(text: string, at: number): number {
  const comment = skipComment(text, at);
  if (comment > at) return comment;
  const len = text.length;
  const ch = text[at];

  if (ch === "$") {
    const tag = matchAt(DOLLAR_QUOTE, text, at);
    if (tag) {
      const end = text.indexOf(tag, at + tag.length);
      return end < 0 ? len : end + tag.length;
    }
    // Consume a whole $token so `$e'...'` cannot trigger an E'...' string.
    const param = matchAt(PARAM_TOKEN, text, at);
    return param ? at + param.length : at;
  }

  // E'...' strings also accept backslash escapes.
  const escaped = (ch === "e" || ch === "E") && text[at + 1] === "'";
  const quote = escaped ? "'" : ch;
  if (quote === "'" || quote === '"' || quote === "`") {
    let i = at + (escaped ? 2 : 1);
    while (i < len) {
      if (escaped && text[i] === "\\") {
        i += 2;
      } else if (text[i] !== quote) {
        i += 1;
      } else if (text[i + 1] === quote) {
        i += 2;
      } else {
        return i + 1;
      }
    }
    return len;
  }

  // Consume whole words so that `$` or a trailing `e` inside one cannot open another token.
  return at + (matchAt(WORD, text, at)?.length ?? 0);
}

interface SqlSlotSpan extends SqlStatementSpan {
  executable: boolean;
}

function scanSqlSlots(doc: string, lineComments?: Set<number>): SqlSlotSpan[] {
  const slots: SqlSlotSpan[] = [];
  const len = doc.length;
  let start = 0;
  let i = 0;

  while (i < len) {
    const end = skipLexeme(doc, i);
    if (end > i) {
      if (doc.startsWith("--", i)) lineComments?.add(i);
      i = end;
      continue;
    }

    // Statement terminator
    if (doc[i] === ";") {
      slots.push({
        sql: doc.slice(start, i + 1).trim(),
        from: start,
        to: i + 1,
        executable: stripLeadingCommentsAndWhitespace(doc.slice(start, i)).length > 0,
      });
      start = i + 1;
    }
    i += 1;
  }

  if (start < len) {
    const slice = doc.slice(start);
    slots.push({
      sql: slice.trim(),
      from: start,
      to: len,
      executable: stripLeadingCommentsAndWhitespace(slice).length > 0,
    });
  }

  return slots;
}

/**
 * Split a SQL buffer on top-level semicolons into executable statements, respecting string
 * literals ('...', E'...', $tag$...$tag$), quoted identifiers ("..." and `...`), line comments
 * (--), and nested block comments.
 */
export function splitSqlStatements(doc: string, lineComments?: Set<number>): SqlStatementSpan[] {
  return scanSqlSlots(doc, lineComments)
    .filter((slot) => slot.executable)
    .map(({ sql, from, to }) => ({ sql, from, to }));
}

export function hasExecutableSql(sql: string): boolean {
  return splitSqlStatements(sql).length > 0;
}

/** Whether `doc` contains an unclosed `/* ...` block comment outside strings and line comments. */
export function hasUnterminatedBlockComment(doc: string): boolean {
  const len = doc.length;
  let i = 0;
  while (i < len) {
    if (doc.startsWith("/*", i)) {
      let depth = 1;
      i += 2;
      while (i < len && depth > 0) {
        if (doc.startsWith("/*", i)) {
          depth += 1;
          i += 2;
        } else if (doc.startsWith("*/", i)) {
          depth -= 1;
          i += 2;
        } else {
          i += 1;
        }
      }
      if (depth > 0) return true;
      continue;
    }
    const end = skipLexeme(doc, i);
    i = end > i ? end : i + 1;
  }
  return false;
}

export function isSessionStatement(sql: string): boolean {
  return /^(USE|SET)\b/i.test(stripLeadingCommentsAndWhitespace(sql));
}

export function isExplainStatement(sql: string): boolean {
  return /^EXPLAIN\b/i.test(stripLeadingCommentsAndWhitespace(sql));
}

function stripLeadingCommentsAndWhitespace(text: string): string {
  let i = 0;
  while (i < text.length) {
    const end = /\s/.test(text[i]) ? i + 1 : skipComment(text, i);
    if (end === i) break;
    i = end;
  }
  return text.slice(i).trim();
}

/**
 * Determine the SQL statement to execute given the current editor selection/cursor.
 */
export function extractTargetStatement(
  doc: string,
  selFrom: number,
  selTo: number,
  forceAll = false,
): TargetStatement {
  const slots = scanSqlSlots(doc);
  const spans = slots.filter((slot) => slot.executable);
  if (forceAll) {
    return {
      from: doc.length - doc.trimStart().length,
      sql: doc.trim(),
      mode: "all",
      statementCount: spans.length,
      statementIndex: 1,
    };
  }

  const lo = Math.min(selFrom, selTo);
  const hi = Math.max(selFrom, selTo);
  if (hi > lo) {
    const selected = doc.slice(lo, hi).trim();
    if (selected.length > 0) {
      return {
        from: lo + doc.slice(lo, hi).indexOf(selected),
        sql: selected,
        mode: "selection",
        statementCount: spans.length,
        statementIndex: 1,
      };
    }
  }

  if (spans.length === 0) {
    return {
      from: 0,
      sql: "",
      mode: "all",
      statementCount: 0,
      statementIndex: 0,
    };
  }

  // Respect empty/comment statement boundaries so Ctrl+Enter inside `/* note */; DELETE ...;`
  // or on trailing whitespace right after `DELETE ...; /* note */;\n` never jumps across a
  // comment-only slot into a neighboring statement.
  let execIdx = 0;
  for (let slotIdx = 0; slotIdx < slots.length; slotIdx += 1) {
    const slot = slots[slotIdx];
    if (slot.executable) execIdx += 1;
    if (lo >= slot.from && lo <= slot.to) {
      if (slot.executable) {
        return {
          from: doc.indexOf(slot.sql, slot.from),
          sql: slot.sql,
          mode: spans.length <= 1 ? "all" : "statement",
          statementCount: spans.length,
          statementIndex: execIdx,
        };
      }
      if (slot.sql.length === 0 && slotIdx > 0 && slots[slotIdx - 1].executable) {
        const prev = slots[slotIdx - 1];
        return {
          from: doc.indexOf(prev.sql, prev.from),
          sql: prev.sql,
          mode: spans.length <= 1 ? "all" : "statement",
          statementCount: spans.length,
          statementIndex: execIdx,
        };
      }
      return {
        from: slot.from,
        sql: "",
        mode: "statement",
        statementCount: spans.length,
        statementIndex: 0,
      };
    }
  }

  return {
    from: doc.indexOf(spans[0].sql, spans[0].from),
    sql: spans[0].sql,
    mode: spans.length <= 1 ? "all" : "statement",
    statementCount: spans.length,
    statementIndex: 1,
  };
}

/**
 * Extract unique ordered `$name` named query parameters outside strings and comments.
 */
export function extractNamedParams(sql: string): string[] {
  const names = new Set<string>();
  let i = 0;
  while (i < sql.length) {
    if (sql[i] === "$" && !matchAt(DOLLAR_QUOTE, sql, i)) {
      const token = matchAt(PARAM_TOKEN, sql, i);
      // Only ASCII alphanumeric/underscore tokens (excluding positional $1) are named parameters.
      if (token && ASCII_PARAM.test(token) && !/^\$[0-9]+$/.test(token)) names.add(token.slice(1));
      i += token?.length ?? 1;
      continue;
    }
    const end = skipLexeme(sql, i);
    i = end > i ? end : i + 1;
  }
  return [...names];
}

/**
 * Expand a completion replacement range to include an immediately preceding `"` (and a matching
 * auto-closed trailing `"`) so applying a pre-quoted identifier never doubles delimiters.
 */
export function quotedCompletionRange(
  doc: string,
  from: number,
  to: number,
): { from: number; to: number } {
  if (from > 0 && doc[from - 1] === '"') {
    return {
      from: from - 1,
      to: to < doc.length && doc[to] === '"' ? to + 1 : to,
    };
  }
  return { from, to };
}

export function parseParamValue(entry: ParamEntry): { ok: true; value: unknown } | { ok: false; error: string } {
  const raw = entry.raw;
  if (entry.kind === "string") {
    return { ok: true, value: raw };
  }
  if (entry.kind === "number" || entry.kind === "json") {
    // Preserve integral decimals (including their scale) before Number can round them.
    const trimmed = raw.trim();
    if (/^[+-]?\d+\.0+$/.test(trimmed) && !Number.isSafeInteger(Number(trimmed))) {
      return { ok: true, value: { type: "DECIMAL", value: trimmed } };
    }
    // Skip quoted JSON strings and check integer lexemes before parsing the payload.
    const tokens = entry.kind === "number" ? [raw.trim()] : raw.match(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g);
    for (const token of tokens ?? []) {
      if (token.startsWith('"') || !/^[+-]?\d+$/.test(token)) continue;
      const magnitude = BigInt(token.replace(/^[+-]/, ""));
      if (magnitude > Number.MAX_SAFE_INTEGER) return { ok: false, error: "Unsafe integer. Use a string and an explicit SQL cast." };
    }
  }
  if (entry.kind === "number") {
    const trimmed = raw.trim();
    if (!trimmed) return { ok: false, error: "number required" };
    const n = Number(trimmed);
    if (!Number.isFinite(n)) return { ok: false, error: `invalid number "${trimmed}"` };
    return { ok: true, value: n };
  }
  if (entry.kind === "boolean") {
    const l = raw.trim().toLowerCase();
    if (l === "true" || l === "1") return { ok: true, value: true };
    if (l === "false" || l === "0") return { ok: true, value: false };
    return { ok: false, error: "expected true or false" };
  }
  try {
    const exact = raw.replace(/"(?:[^"\\]|\\.)*"|-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?/g, token =>
      /^-?\d+\.\d+$/.test(token) && Math.abs(Number(token)) > Number.MAX_SAFE_INTEGER ? '"' + token + '"' : token);
    return { ok: true, value: JSON.parse(exact) };
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : "invalid JSON" };
  }
}

export function computeColumnStats(rows: unknown[][], schema: FieldDto[]): ColumnQuickStats[] {
  const total = rows.length;
  return schema.map((_, cIdx) => {
    let nonNull = 0;
    let nullCount = 0;
    const distinctSet = new Set<string>();
    const freq = new Map<string, number>();
    const nums: number[] = [];
    let allNumeric = true;
    let numMin = Infinity;
    let numMax = -Infinity;
    let numSum = 0;

    for (let r = 0; r < total; r += 1) {
      const v = rows[r]?.[cIdx];
      if (v === null || v === undefined) {
        nullCount += 1;
        continue;
      }
      nonNull += 1;
      const key = typeof v === "object" ? JSON.stringify(v) : String(v);
      if (distinctSet.size < 10_000) distinctSet.add(key);
      if (freq.size < 2000 || freq.has(key)) {
        freq.set(key, (freq.get(key) ?? 0) + 1);
      }

      if (typeof v === "number" && Number.isFinite(v)) {
        nums.push(v);
        if (v < numMin) numMin = v;
        if (v > numMax) numMax = v;
        numSum += v;
      } else {
        allNumeric = false;
      }
    }

    const nullPct = total > 0 ? (nullCount / total) * 100 : 0;
    if (nonNull > 0 && allNumeric) {
      const binCount = numMax === numMin ? 1 : Math.min(12, Math.max(2, distinctSet.size));
      const width = binCount === 1 ? 1 : (numMax - numMin) / binCount;
      const counts = new Array<number>(binCount).fill(0);
      for (const n of nums) {
        const idx = binCount === 1 ? 0 : Math.min(binCount - 1, Math.floor((n - numMin) / width));
        counts[idx] += 1;
      }
      const histogram = counts.map((count, i) => ({
        from: numMin + i * width,
        to: i === binCount - 1 ? numMax : numMin + (i + 1) * width,
        count,
      }));
      return {
        nonNull,
        nullCount,
        nullPct,
        distinct: distinctSet.size,
        min: Number.isInteger(numMin) ? numMin.toLocaleString() : numMin.toFixed(2),
        max: Number.isInteger(numMax) ? numMax.toLocaleString() : numMax.toFixed(2),
        avg: numSum / nonNull,
        histogram,
      };
    }

    const topValues = Array.from(freq.entries())
      .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
      .slice(0, 6)
      .map(([label, count]) => ({
        label,
        count,
        pct: nonNull > 0 ? (count / nonNull) * 100 : 0,
      }));

    return {
      nonNull,
      nullCount,
      nullPct,
      distinct: distinctSet.size,
      topValues,
    };
  });
}

function cellToPlainText(v: unknown): string {
  if (v === null || v === undefined) return "";
  if (typeof v === "object") return JSON.stringify(v);
  return String(v);
}

export function rowsToMarkdown(schema: FieldDto[], rows: unknown[][]): string {
  const esc = (s: string) => s.replaceAll("|", "\\|").replaceAll("\n", " ");
  const header = `| ${schema.map((c) => esc(c.name)).join(" | ")} |`;
  const sep = `| ${schema.map(() => "---").join(" | ")} |`;
  const body = rows.map(
    (r) => `| ${schema.map((_, idx) => esc(r[idx] == null ? "NULL" : cellToPlainText(r[idx]))).join(" | ")} |`,
  );
  return [header, sep, ...body].join("\n");
}

export function tsvCell(value: unknown): string {
  if (value == null) return "\\N";
  return cellToPlainText(value).replaceAll("\\", "\\\\").replaceAll("\t", "\\t").replaceAll("\r", "\\r").replaceAll("\n", "\\n");
}

export function rowsToTsv(schema: FieldDto[], rows: unknown[][]): string {
  const header = schema.map((c) => tsvCell(c.name)).join("\t");
  const body = rows.map((r) => schema.map((_, idx) => tsvCell(r[idx])).join("\t"));
  return [header, ...body].join("\n");
}

/**
 * Parse a human-friendly byte size like "4 GiB", "512 MiB", "256MB", or integer bytes.
 */
export function parseByteSizeInput(raw: string): number | null {
  const s = raw.trim();
  if (!s) return null;
  const m = s.match(/^(\d+(?:\.\d+)?)\s*(b|kb|kib|mb|mib|gb|gib|tb|tib)?$/i);
  if (!m) return null;
  const n = Number(m[1]);
  if (!Number.isFinite(n) || n < 0) return null;
  const unit = (m[2] ?? "b").toLowerCase();
  const mult: Record<string, number> = {
    b: 1,
    kb: 1000,
    kib: 1024,
    mb: 1000 ** 2,
    mib: 1024 ** 2,
    gb: 1000 ** 3,
    gib: 1024 ** 3,
    tb: 1000 ** 4,
    tib: 1024 ** 4,
  };
  return Math.round(n * (mult[unit] ?? 1));
}

// Restrict catalog hints to simple table references in the current statement.
export function completionTables(doc: string, cursor: number, qualifier?: string): Set<string> {
  const span = splitSqlStatements(doc).find(({ from, to }) => from <= cursor && cursor <= to);
  const sql = (span?.sql ?? "").replace(/--[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'/g, " ");
  const sources = new Set<string>();
  const ref = /\b(?:from|join)\s+((?:"[^"]+"|[\w$]+)(?:\.(?:"[^"]+"|[\w$]+))*)(?:\s+(?:as\s+)?((?!(?:join|inner|left|right|full|cross|on|where|order|group|limit|having|union)\b)[\w$]+))?/gi;
  for (const match of sql.matchAll(ref)) {
    const table = match[1].replaceAll('"', "").toLowerCase();
    const alias = match[2]?.toLowerCase() ?? table.split(".").pop();
    if (!qualifier || alias === qualifier.toLowerCase()) sources.add(table);
  }
  return sources;
}
