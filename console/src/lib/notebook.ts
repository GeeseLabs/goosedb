import { splitSqlStatements } from "./sql.ts";
import type { CatalogView, FieldDto, JobRecord, SourceVersionDto, WorkspacePlan } from "../types";
import type { EditorIssue } from "./editorIssue";

export type NotebookCellKind = "sql" | "markdown";

export interface NotebookCell {
  id: string;
  kind?: NotebookCellKind;
  name?: string;
  sql: string;
}

export interface NotebookCellState {
  running: boolean;
  job: JobRecord | null;
  runError: string | null;
  runErrorCode?: string | null;
  issue: EditorIssue | null;
  executedSql: string | null;
  executionContext?: string;
  ranAtMs: number | null;
  /** Map of upstream cellId -> upstream job_id used when this cell last ran. */
  usedUpstreamJobs?: Record<string, string>;
}

export class NotebookRuns {
  private tabs = new Map<string, AbortController>();

  generation(tab: string): AbortSignal {
    if (!this.tabs.has(tab)) this.tabs.set(tab, new AbortController());
    return this.tabs.get(tab)!.signal;
  }

  invalidate(tab: string) {
    this.tabs.get(tab)?.abort();
    this.tabs.delete(tab);
  }

  clear() {
    for (const tab of this.tabs.keys()) this.invalidate(tab);
  }
}

export function notebookFailure(job: JobRecord) {
  const state = job.state.toUpperCase();
  if (state === "SUCCEEDED") return null;
  if (state === "CANCELLED") return { message: "Query cancelled.", code: state };
  return { message: job.error || "Query failed.", code: job.error_code ?? null };
}

export function defaultCellState(): NotebookCellState {
  return {
    running: false,
    job: null,
    runError: null,
    runErrorCode: null,
    issue: null,
    executedSql: null,
    ranAtMs: null,
    usedUpstreamJobs: {},
  };
}

export function cellPositionalAlias(index: number): string {
  return `cell_${index + 1}`;
}

export function isSqlCell(cell: NotebookCell): boolean {
  return (cell.kind ?? "sql") === "sql";
}

export function isValidCellIdentifier(name: string): boolean {
  return /^[A-Za-z_][A-Za-z0-9_]*$/.test(name) && name.length <= 64;
}

/**
 * Collects lowercased table/view names currently known in the catalog and workspace plan
 * so cell names never shadow real tables implicitly.
 */
export function collectWorkspaceTableNames(
  catalog: CatalogView | null,
  workspacePlan: WorkspacePlan | null,
): Set<string> {
  const names = new Set<string>();
  const activeDb = workspacePlan?.catalog?.toLowerCase() ?? null;
  if (catalog) {
    for (const t of catalog.tables) {
      const full = t.name.toLowerCase();
      names.add(full);
      const leaf = full.split(".").pop();
      const ns = (t.namespace ?? "").toLowerCase();
      const isSample = t.kind.toLowerCase() === "sample" || full.startsWith("sample.") || ns.startsWith("sample");
      if (
        leaf &&
        (!isSample || (activeDb !== null && (ns === activeDb || full.startsWith(`${activeDb}.`))))
      ) {
        names.add(leaf);
      }
    }
    for (const [cat, members] of Object.entries(catalog.catalogs ?? {})) {
      const catLower = cat.toLowerCase();
      const isSample = catLower === "sample" || catLower.startsWith("sample.");
      for (const m of members) {
        const lower = m.toLowerCase();
        names.add(lower);
        const fq = lower.includes(".") ? lower : `${catLower}.${lower}`;
        names.add(fq);
        const leaf = lower.split(".").pop();
        if (leaf && (!isSample || (activeDb !== null && fq.startsWith(`${activeDb}.`)))) {
          names.add(leaf);
        }
      }
    }
  }
  if (workspacePlan) {
    for (const mount of workspacePlan.mounts) {
      if (!mount.tables) continue;
      for (const tbl of mount.tables) {
        const lower = tbl.toLowerCase();
        names.add(lower);
        const leaf = lower.split(".").pop();
        if (leaf) {
          names.add(leaf);
        }
      }
    }
  }
  return names;
}

export function validateCellName(
  rawName: string | undefined,
  index: number,
  cells: NotebookCell[],
  existingTables: Set<string>,
): string | null {
  const trimmed = (rawName ?? "").trim();
  if (!trimmed) return null;
  if (!isValidCellIdentifier(trimmed)) {
    return "Name must be a SQL identifier ([A-Za-z_][A-Za-z0-9_]*, max 64 chars).";
  }
  const lower = trimmed.toLowerCase();
  const posMatch = /^cell_(\d+)$/.exec(lower);
  if (posMatch && Number(posMatch[1]) !== index + 1) {
    return `'${trimmed}' is reserved for Cell ${posMatch[1]}.`;
  }
  if (existingTables.has(lower)) {
    return `Name '${trimmed}' conflicts with an existing table or view in the workspace/catalog.`;
  }
  for (let i = 0; i < cells.length; i += 1) {
    if (i === index) continue;
    const other = (cells[i].name ?? "").trim().toLowerCase();
    if (other && other === lower) {
      return `Duplicate cell name '${trimmed}' (already used by Cell ${i + 1}).`;
    }
  }
  return null;
}

/**
 * Extracts unqualified SQL identifiers outside comments and single-quoted strings.
 * Identifiers immediately preceded by '.' (qualified columns/tables like `a.b`) are ignored
 * so column references never create false cell dependencies.
 */
export function scanUnqualifiedSqlIdentifiers(sql: string): Set<string> {
  const found = new Set<string>();
  const len = sql.length;
  let i = 0;
  let prevNonWs = "";

  while (i < len) {
    const ch = sql[i];
    const next = i + 1 < len ? sql[i + 1] : "";

    if (/\s/.test(ch)) {
      i += 1;
      continue;
    }
    // Line comment
    if (ch === "-" && next === "-") {
      i += 2;
      while (i < len && sql[i] !== "\n") i += 1;
      continue;
    }
    // Block comment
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
    // Single-quoted string literal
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
      prevNonWs = "'";
      continue;
    }
    // Double-quoted identifier
    if (ch === '"') {
      const prev = prevNonWs;
      i += 1;
      let ident = "";
      while (i < len) {
        if (sql[i] === '"') {
          if (sql[i + 1] === '"') {
            ident += '"';
            i += 2;
            continue;
          }
          i += 1;
          break;
        }
        ident += sql[i];
        i += 1;
      }
      if (prev !== "." && ident.length > 0) {
        found.add(ident.toLowerCase());
      }
      prevNonWs = '"';
      continue;
    }
    // Unquoted identifier
    if (/[A-Za-z_]/.test(ch)) {
      const prev = prevNonWs;
      let j = i + 1;
      while (j < len && /[A-Za-z0-9_]/.test(sql[j])) j += 1;
      const ident = sql.slice(i, j);
      if (prev !== ".") {
        found.add(ident.toLowerCase());
      }
      prevNonWs = "A";
      i = j;
      continue;
    }

    prevNonWs = ch;
    i += 1;
  }

  return found;
}

export interface CellDependencyRef {
  upstreamIndex: number;
  upstreamCellId: string;
  alias: string;
}

export interface CellAnalysis {
  index: number;
  cellId: string;
  positionalAlias: string;
  customName: string | null;
  nameError: string | null;
  /** Direct valid upstream cell references (< index). */
  upstreamRefs: CellDependencyRef[];
  /** Invalid self or forward references (>= index). */
  forwardRefs: string[];
  /** Cell SQL edited since last run (or never run while non-empty). */
  ownStale: boolean;
  /** Human-readable reasons why upstream dependencies make this cell stale. */
  upstreamStaleReasons: string[];
  /** True if this cell has run before and is now stale (own or upstream). */
  stale: boolean;
  /** True if any direct/transitive upstream cell has not succeeded yet or is stale. */
  needsUpstreamRun: boolean;
}

export function analyzeNotebook(
  cells: NotebookCell[],
  states: Record<string, NotebookCellState>,
  existingTables: Set<string>,
  executionContext?: string,
): CellAnalysis[] {
  // Map every alias (lowercase) -> { index, cellId, canonicalAlias }
  const aliasToCell = new Map<string, { index: number; cellId: string; alias: string }>();
  for (let i = 0; i < cells.length; i += 1) {
    if (!isSqlCell(cells[i])) continue;
    const pos = cellPositionalAlias(i);
    aliasToCell.set(pos.toLowerCase(), { index: i, cellId: cells[i].id, alias: pos });
    const custom = (cells[i].name ?? "").trim();
    if (custom && isValidCellIdentifier(custom) && !aliasToCell.has(custom.toLowerCase())) {
      aliasToCell.set(custom.toLowerCase(), { index: i, cellId: cells[i].id, alias: custom });
    }
  }

  const results: CellAnalysis[] = [];

  for (let i = 0; i < cells.length; i += 1) {
    const cell = cells[i];
    const pos = cellPositionalAlias(i);
    const custom = (cell.name ?? "").trim() || null;
    const nameError = isSqlCell(cell)
      ? validateCellName(cell.name, i, cells, existingTables)
      : null;

    if (!isSqlCell(cell)) {
      results.push({
        index: i,
        cellId: cell.id,
        positionalAlias: pos,
        customName: custom,
        nameError: null,
        upstreamRefs: [],
        forwardRefs: [],
        ownStale: false,
        upstreamStaleReasons: [],
        stale: false,
        needsUpstreamRun: false,
      });
      continue;
    }

    const idents = scanUnqualifiedSqlIdentifiers(cell.sql);
    const upstreamRefs: CellDependencyRef[] = [];
    const seenRefAlias = new Set<string>();
    const forwardRefs: string[] = [];

    for (const ident of idents) {
      const target = aliasToCell.get(ident);
      if (!target) continue;
      if (target.index < i) {
        if (!seenRefAlias.has(ident)) {
          seenRefAlias.add(ident);
          upstreamRefs.push({
            upstreamIndex: target.index,
            upstreamCellId: target.cellId,
            alias: target.alias,
          });
        }
      } else {
        forwardRefs.push(target.alias);
      }
    }

    const st = states[cell.id];
    const hasRan = st?.executedSql != null;
    const ownStale = hasRan && (
      st.executionContext !== executionContext || cell.sql.trim() !== st.executedSql?.trim()
    );
    const upstreamStaleReasons: string[] = [];
    let needsUpstreamRun = false;

    for (const ref of upstreamRefs) {
      const upAnalysis = results[ref.upstreamIndex];
      const upState = states[ref.upstreamCellId];
      const upJob = upState?.job;
      const upSucceeded = upJob?.state.toUpperCase() === "SUCCEEDED" && !upState?.running;
      const upLabel = upAnalysis.customName
        ? `${upAnalysis.customName} (${upAnalysis.positionalAlias})`
        : upAnalysis.positionalAlias;

      if (!upSucceeded) {
        needsUpstreamRun = true;
        if (hasRan) {
          upstreamStaleReasons.push(`${upLabel} 未运行或已失败`);
        }
      } else if (upAnalysis.stale || upAnalysis.ownStale || upAnalysis.needsUpstreamRun) {
        needsUpstreamRun = true;
        upstreamStaleReasons.push(`上游 ${upLabel} 已修改或过期`);
      } else if (hasRan && upJob) {
        const recordedJobId = st?.usedUpstreamJobs?.[ref.upstreamCellId];
        if (recordedJobId !== undefined && recordedJobId !== upJob.job_id) {
          upstreamStaleReasons.push(`上游 ${upLabel} 已产出新结果 (#${upJob.job_id})`);
        } else if (recordedJobId === undefined) {
          upstreamStaleReasons.push(`新增上游引用 ${upLabel}`);
        }
      }
    }

    const stale = ownStale || (hasRan && upstreamStaleReasons.length > 0);
    results.push({
      index: i,
      cellId: cell.id,
      positionalAlias: pos,
      customName: custom,
      nameError,
      upstreamRefs,
      forwardRefs,
      ownStale,
      upstreamStaleReasons,
      stale,
      needsUpstreamRun,
    });
  }

  return results;
}

/**
 * Computes the minimal ordered list of cell indices to execute so `targetIndex`
 * has fresh materialized upstream results.
 */
export function executionPlanForCell(
  targetIndex: number,
  analyses: CellAnalysis[],
  states: Record<string, NotebookCellState>,
  includeStaleUpstream: boolean,
): number[] {
  const needed = new Set<number>([targetIndex]);
  if (includeStaleUpstream) {
    const stack = [targetIndex];
    while (stack.length > 0) {
      const idx = stack.pop()!;
      const info = analyses[idx];
      if (!info) continue;
      for (const ref of info.upstreamRefs) {
        const upState = states[ref.upstreamCellId];
        const upInfo = analyses[ref.upstreamIndex];
        const upSucceeded = upState?.job?.state.toUpperCase() === "SUCCEEDED";
        if (!upSucceeded || upInfo.stale || upInfo.ownStale || upInfo.needsUpstreamRun) {
          if (!needed.has(ref.upstreamIndex)) {
            needed.add(ref.upstreamIndex);
            stack.push(ref.upstreamIndex);
          }
        }
      }
    }
  }
  return Array.from(needed).sort((a, b) => a - b);
}

/**
 * Computes the ordered list of all stale SQL cells (plus any unrun/stale ancestors they depend on).
 */
export function executionPlanForStaleCells(
  cells: NotebookCell[],
  analyses: CellAnalysis[],
  states: Record<string, NotebookCellState>,
): number[] {
  const needed = new Set<number>();
  for (let i = 0; i < cells.length; i += 1) {
    if (!isSqlCell(cells[i]) || !cells[i].sql.trim()) continue;
    if (analyses[i]?.stale) {
      for (const idx of executionPlanForCell(i, analyses, states, true)) {
        needed.add(idx);
      }
    }
  }
  return Array.from(needed).sort((a, b) => a - b);
}

/**
 * Builds the `inputs` payload (`alias -> upstream job_id`) and cellId -> job_id map
 * for executing cell `index` against currently materialized upstream jobs.
 */
export function buildCellInputs(
  index: number,
  cells: NotebookCell[],
  analyses: CellAnalysis[],
  states: Record<string, NotebookCellState>,
): {
  inputs: Record<string, string>;
  usedUpstreamJobs: Record<string, string>;
  missingUpstream: string[];
} {
  const info = analyses[index];
  const inputs: Record<string, string> = {};
  const usedUpstreamJobs: Record<string, string> = {};
  const missingUpstream: string[] = [];
  if (!info) return { inputs, usedUpstreamJobs, missingUpstream };

  for (const ref of info.upstreamRefs) {
    const upState = states[ref.upstreamCellId];
    const upJob = upState?.job;
    if (!upJob || upJob.state.toUpperCase() !== "SUCCEEDED" || analyses[ref.upstreamIndex].stale) {
      missingUpstream.push(ref.alias);
      continue;
    }
    const upCell = cells[ref.upstreamIndex];
    const pos = cellPositionalAlias(ref.upstreamIndex);
    inputs[ref.alias] = upJob.job_id;
    // Also expose positional alias if cell has a custom name and SQL uses it.
    if (ref.alias.toLowerCase() !== pos.toLowerCase()) {
      const idents = scanUnqualifiedSqlIdentifiers(cells[index].sql);
      if (idents.has(pos.toLowerCase())) {
        inputs[pos] = upJob.job_id;
      }
    } else if (upCell?.name?.trim()) {
      const custom = upCell.name.trim();
      const idents = scanUnqualifiedSqlIdentifiers(cells[index].sql);
      if (idents.has(custom.toLowerCase())) {
        inputs[custom] = upJob.job_id;
      }
    }
    usedUpstreamJobs[ref.upstreamCellId] = upJob.job_id;
  }
  return { inputs, usedUpstreamJobs, missingUpstream };
}

/**
 * Builds an augmented CatalogView for cell `index` so CodeMirror SQL autocomplete
 * offers upstream cell aliases (`cell_1`, custom names) and their output columns.
 */
export function buildCellCatalog(
  baseCatalog: CatalogView | null,
  index: number,
  cells: NotebookCell[],
  states: Record<string, NotebookCellState>,
): CatalogView | null {
  const cellTables: CatalogView["tables"] = [];
  for (let i = 0; i < index; i += 1) {
    if (!isSqlCell(cells[i])) continue;
    const fields: FieldDto[] = states[cells[i].id]?.job?.schema ?? [];
    const pos = cellPositionalAlias(i);
    const custom = (cells[i].name ?? "").trim();
    const aliases = custom && isValidCellIdentifier(custom) ? [custom, pos] : [pos];
    for (const alias of aliases) {
      cellTables.push({
        name: alias,
        kind: "cell",
        location: null,
        paths: [],
        partition_by: [],
        namespace: null,
        snapshot_id: null,
        estimated_rows: states[cells[i].id]?.job?.total_rows ?? null,
        estimated_bytes: states[cells[i].id]?.job?.result?.total_bytes ?? null,
        schema_fields: fields,
      });
    }
  }
  if (cellTables.length === 0) return baseCatalog;
  return {
    tables: [...cellTables, ...(baseCatalog?.tables ?? [])],
    catalogs: baseCatalog?.catalogs ?? {},
  };
}

/**
 * Serializes a notebook into plain-text `.goose.sql` suitable for Git & diff.
 * Deliberately excludes transient runtime metadata (job IDs, source versions).
 */
export function serializeNotebookSql(doc: {
  title: string;
  workspace: string;
  cells: NotebookCell[];
}): string {
  const lines: string[] = ["-- goose:notebook v1"];
  const title = doc.title.trim();
  if (title) {
    lines.push(`-- title: ${title.replace(/\r?\n/g, " ")}`);
  }
  const ws = doc.workspace.trim();
  if (ws) {
    lines.push("-- workspace:");
    for (const line of ws.split(/\r?\n/)) {
      lines.push(`--   ${line}`);
    }
  }

  for (const cell of doc.cells) {
    lines.push("");
    if ((cell.kind ?? "sql") === "markdown") {
      lines.push("-- %% markdown");
      for (const mdLine of cell.sql.split(/\r?\n/)) {
        lines.push(mdLine.length > 0 ? `-- ${mdLine}` : "--");
      }
    } else {
      const name = (cell.name ?? "").trim();
      lines.push(name ? `-- %% cell: ${name}` : "-- %% cell");
      lines.push(cell.sql.replace(/\s+$/, ""));
    }
  }
  lines.push("");
  return lines.join("\n");
}

export interface ParsedNotebookSql {
  title: string | null;
  workspace: string;
  cells: NotebookCell[];
}

export function parseNotebookSql(text: string, tabPrefix: string): ParsedNotebookSql {
  const rawLines = text.replace(/\r\n/g, "\n").split("\n");
  let title: string | null = null;
  const wsLines: string[] = [];
  const cells: NotebookCell[] = [];

  let i = 0;
  // Parse optional header block before first `-- %%` cell delimiter.
  let inWorkspace = false;
  while (i < rawLines.length) {
    const line = rawLines[i];
    const trimmed = line.trim();
    if (/^--\s*%%/.test(trimmed)) break;
    if (trimmed.startsWith("-- goose:notebook")) {
      inWorkspace = false;
      i += 1;
      continue;
    }
    if (trimmed.startsWith("-- title:")) {
      inWorkspace = false;
      title = trimmed.slice("-- title:".length).trim() || null;
      i += 1;
      continue;
    }
    if (trimmed === "-- workspace:") {
      inWorkspace = true;
      i += 1;
      continue;
    }
    if (inWorkspace && line.startsWith("--   ")) {
      wsLines.push(line.slice(5));
      i += 1;
      continue;
    }
    if (inWorkspace && trimmed === "--") {
      wsLines.push("");
      i += 1;
      continue;
    }
    if (trimmed === "") {
      inWorkspace = false;
      i += 1;
      continue;
    }
    // Plain SQL file without `-- %%` markers: treat entire text as single SQL cell.
    break;
  }

  if (i >= rawLines.length || !/^--\s*%%/.test(rawLines[i].trim())) {
    const body = rawLines.slice(i).join("\n").trim();
    return {
      title,
      workspace: wsLines.join("\n").trim(),
      cells: [{ id: `${tabPrefix}:cell-0`, kind: "sql", sql: body }],
    };
  }

  let currentKind: NotebookCellKind = "sql";
  let currentName: string | undefined;
  let buf: string[] = [];
  let seq = 0;

  const flush = () => {
    const id = seq === 0 ? `${tabPrefix}:cell-0` : `${tabPrefix}:cell-loaded-${seq}`;
    seq += 1;
    if (currentKind === "markdown") {
      const md = buf
        .map((l) => {
          if (l.startsWith("-- ")) return l.slice(3);
          if (l === "--") return "";
          return l;
        })
        .join("\n")
        .trim();
      cells.push({ id, kind: "markdown", sql: md });
    } else {
      cells.push({
        id,
        kind: "sql",
        name: currentName,
        sql: buf.join("\n").trim(),
      });
    }
  };

  const comments = new Set<number>();
  splitSqlStatements(rawLines.slice(i).join("\n"), comments);
  let offset = 0;
  let started = false;
  for (; i < rawLines.length; i += 1) {
    const line = rawLines[i];
    const trimmed = line.trim();
    const match = /^--\s*%%\s*(cell|markdown)(?:\s*:\s*(.+))?$/i.exec(trimmed);
    const delimiter = match && comments.has(offset + line.indexOf("--"));
    offset += line.length + 1;
    if (delimiter) {
      if (started) flush();
      started = true;
      currentKind = match[1].toLowerCase() === "markdown" ? "markdown" : "sql";
      currentName = match[2]?.trim() || undefined;
      buf = [];
    } else if (started) {
      buf.push(line);
    }
  }
  if (started) flush();

  if (cells.length === 0) {
    cells.push({ id: `${tabPrefix}:cell-0`, kind: "sql", sql: "" });
  }
  return {
    title,
    workspace: wsLines.join("\n").trim(),
    cells,
  };
}

export function normalizeNotebookFilename(raw: string): string {
  const cleaned = raw
    .trim()
    .replace(/\.goose\.sql$/i, "")
    .replace(/[^A-Za-z0-9._-]+/g, "-")
    .replace(/^[.-]+|[.-]+$/g, "");
  const base = cleaned || "notebook";
  return `${base.slice(0, 100)}.goose.sql`;
}

// Separate local run record storing source data versions (never written into `.goose.sql`).
const NOTEBOOK_RUNS_KEY = "goose_console_notebook_runs_v1";

export interface NotebookRunRecord {
  savedAtMs: number;
  sourceVersions: SourceVersionDto[];
}

export function readNotebookRunRecord(key: string): NotebookRunRecord | null {
  try {
    const raw = window.localStorage.getItem(NOTEBOOK_RUNS_KEY);
    if (!raw) return null;
    const all = JSON.parse(raw) as Record<string, NotebookRunRecord>;
    return all[key] ?? null;
  } catch {
    return null;
  }
}

export function writeNotebookRunRecord(key: string, versions: SourceVersionDto[]): void {
  if (versions.length === 0) return;
  try {
    const raw = window.localStorage.getItem(NOTEBOOK_RUNS_KEY);
    const all = raw ? (JSON.parse(raw) as Record<string, NotebookRunRecord>) : {};
    // Deduplicate by table name, keeping latest version.
    const byTable = new Map<string, SourceVersionDto>();
    for (const v of versions) {
      byTable.set(v.table.toLowerCase(), v);
    }
    all[key] = {
      savedAtMs: Date.now(),
      sourceVersions: Array.from(byTable.values()),
    };
    window.localStorage.setItem(NOTEBOOK_RUNS_KEY, JSON.stringify(all));
  } catch {
    // Ignore storage quota issues.
  }
}
