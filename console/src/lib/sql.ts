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

/**
 * Split a SQL buffer on top-level semicolons, respecting single-quoted strings,
 * double-quoted identifiers, dollar-quoted strings, line comments (--), and
 * nested block comments.
 */
export function splitSqlStatements(doc: string, lineComments?: Set<number>): SqlStatementSpan[] {
  const spans: SqlStatementSpan[] = [];
  const len = doc.length;
  let start = 0;
  let i = 0;

  while (i < len) {
    const ch = doc[i];
    const next = i + 1 < len ? doc[i + 1] : "";

    // Line comment: -- ... \n
    if (ch === "-" && next === "-") {
      lineComments?.add(i);
      i += 2;
      while (i < len && doc[i] !== "\n") i += 1;
      continue;
    }

    // Block comment: /* ... */
    if (ch === "/" && next === "*") {
      let depth = 1;
      i += 2;
      while (i < len && depth > 0) {
        if (doc[i] === "/" && doc[i + 1] === "*") {
          depth += 1;
          i += 2;
        } else if (doc[i] === "*" && doc[i + 1] === "/") {
          depth -= 1;
          i += 2;
        } else {
          i += 1;
        }
      }
      continue;
    }

    // Single-quoted string literal ('...' with '' escape)
    if (ch === "'") {
      i += 1;
      while (i < len) {
        if (doc[i] === "'") {
          if (doc[i + 1] === "'") {
            i += 2;
            continue;
          }
          i += 1;
          break;
        }
        i += 1;
      }
      continue;
    }

    // Double-quoted identifier ("..." with "" escape)
    if (ch === '"') {
      i += 1;
      while (i < len) {
        if (doc[i] === '"') {
          if (doc[i + 1] === '"') {
            i += 2;
            continue;
          }
          i += 1;
          break;
        }
        i += 1;
      }
      continue;
    }

    if (ch === "$") {
      const tag = /^\$(?:[a-z_]\w*)?\$/i.exec(doc.slice(i))?.[0];
      if (tag) {
        const end = doc.indexOf(tag, i + tag.length);
        i = end < 0 ? len : end + tag.length;
        continue;
      }
    }

    // Statement terminator
    if (ch === ";") {
      const slice = doc.slice(start, i + 1);
      if (stripLeadingCommentsAndWhitespace(slice).length > 0) {
        spans.push({ sql: slice.trim(), from: start, to: i + 1 });
      }
      start = i + 1;
      i += 1;
      continue;
    }

    i += 1;
  }

  if (start < len) {
    const slice = doc.slice(start);
    if (stripLeadingCommentsAndWhitespace(slice).length > 0) {
      spans.push({ sql: slice.trim(), from: start, to: len });
    }
  }

  return spans;
}

function stripLeadingCommentsAndWhitespace(text: string): string {
  let i = 0;
  const len = text.length;
  while (i < len) {
    if (/\s/.test(text[i])) {
      i += 1;
      continue;
    }
    if (text[i] === "-" && text[i + 1] === "-") {
      i += 2;
      while (i < len && text[i] !== "\n") i += 1;
      continue;
    }
    if (text[i] === "/" && text[i + 1] === "*") {
      let depth = 1;
      i += 2;
      while (i < len && depth > 0) {
        if (text[i] === "/" && text[i + 1] === "*") {
          depth += 1;
          i += 2;
        } else if (text[i] === "*" && text[i + 1] === "/") {
          depth -= 1;
          i += 2;
        } else {
          i += 1;
        }
      }
      continue;
    }
    break;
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
  const spans = splitSqlStatements(doc);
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

  if (spans.length <= 1) {
    return {
      from: spans[0] ? doc.indexOf(spans[0].sql, spans[0].from) : 0,
      sql: spans[0]?.sql ?? doc.trim(),
      mode: "all",
      statementCount: spans.length,
      statementIndex: 1,
    };
  }

  // Find statement enclosing cursor, or nearest preceding non-empty statement.
  for (let idx = 0; idx < spans.length; idx += 1) {
    const sp = spans[idx];
    if (lo >= sp.from && lo <= sp.to) {
      return {
        from: doc.indexOf(sp.sql, sp.from),
        sql: sp.sql,
        mode: "statement",
        statementCount: spans.length,
        statementIndex: idx + 1,
      };
    }
  }
  for (let idx = spans.length - 1; idx >= 0; idx -= 1) {
    if (spans[idx].to <= lo) {
      return {
        from: doc.indexOf(spans[idx].sql, spans[idx].from),
        sql: spans[idx].sql,
        mode: "statement",
        statementCount: spans.length,
        statementIndex: idx + 1,
      };
    }
  }
  return {
    from: doc.indexOf(spans[0].sql, spans[0].from),
    sql: spans[0].sql,
    mode: "statement",
    statementCount: spans.length,
    statementIndex: 1,
  };
}

/**
 * Extract unique ordered `$name` named query parameters outside strings and comments.
 */
export function extractNamedParams(sql: string): string[] {
  const names: string[] = [];
  const seen = new Set<string>();
  const len = sql.length;
  let i = 0;

  while (i < len) {
    const ch = sql[i];
    const next = i + 1 < len ? sql[i + 1] : "";

    if (ch === "-" && next === "-") {
      i += 2;
      while (i < len && sql[i] !== "\n") i += 1;
      continue;
    }
    if (ch === "/" && next === "*") {
      let depth = 1;
      i += 2;
      while (i < len && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") {
          depth += 1;
          i += 2;
        } else if (sql[i] === "*" && sql[i + 1] === "/") {
          depth -= 1;
          i += 2;
        } else {
          i += 1;
        }
      }
      continue;
    }
    if (ch === "'") {
      i += 1;
      while (i < len) {
        if (sql[i] === "'") {
          if (sql[i + 1] === "'") {
            i += 2;
            continue;
          }
          i += 1;
          break;
        }
        i += 1;
      }
      continue;
    }
    if (ch === '"') {
      i += 1;
      while (i < len) {
        if (sql[i] === '"') {
          if (sql[i + 1] === '"') {
            i += 2;
            continue;
          }
          i += 1;
          break;
        }
        i += 1;
      }
      continue;
    }
    if (ch === "$" && i + 1 < len && /[A-Za-z_]/.test(sql[i + 1])) {
      let j = i + 2;
      while (j < len && /[A-Za-z0-9_]/.test(sql[j])) j += 1;
      const name = sql.slice(i + 1, j);
      if (!seen.has(name)) {
        seen.add(name);
        names.push(name);
      }
      i = j;
      continue;
    }
    i += 1;
  }

  return names;
}

export function parseParamValue(entry: ParamEntry): { ok: true; value: unknown } | { ok: false; error: string } {
  const raw = entry.raw;
  if (entry.kind === "string") {
    return { ok: true, value: raw };
  }
  if (entry.kind === "number" || entry.kind === "json") {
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
    return { ok: true, value: JSON.parse(raw) };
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
