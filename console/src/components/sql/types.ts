import type { EditorIssue } from "../../lib/editorIssue";
import type { ParamEntry } from "../../lib/sql";
import type { TableSummaryTarget } from "../../lib/tableSummary";
import type { JobRecord, StageExecutionMode } from "../../types";

export interface SqlWorksheetTab {
  id: string;
  title: string;
  sql: string;
}

export interface SavedQueryItem {
  id: string;
  title: string;
  sql: string;
  updatedAtMs: number;
}

export interface TabLimits {
  timeoutMs: string;
  memoryLimit: string;
  maxScanBytes: string;
}

export interface FailedStatementInfo {
  index: number;
  total: number;
  line: number | null;
  message: string;
}

export interface SucceededStatementResult {
  job: JobRecord;
  statementIndex: number;
  statementTotal: number;
  ranAtMs: number;
}

export type SqlDockTab = "results" | "stats" | "profile" | "rbo" | "plans";
export type ExplorerTab = "catalog" | "saved" | "history";

export interface TabExecutionState {
  dockTab: SqlDockTab;
  activeJob: JobRecord | null;
  runError: string | null;
  runErrorCode: string | null;
  issue: EditorIssue | null;
  failedStatement: FailedStatementInfo | null;
  lastSucceeded: SucceededStatementResult | null;
  executedSql: string | null;
  ranAtMs: number | null;
  stageMode: StageExecutionMode;
  params: Record<string, ParamEntry>;
  limits: TabLimits;
}

export interface CatalogGroup {
  ns: string;
  catalogName?: string;
  catalogType?: string;
  readOnly?: boolean;
  items: TableSummaryTarget[];
}

export const DEFAULT_LIMITS: TabLimits = { timeoutMs: "", memoryLimit: "", maxScanBytes: "" };

export const SAVED_QUERIES_KEY = "goose_console_saved_queries";

export function defaultTabState(): TabExecutionState {
  return {
    dockTab: "results",
    activeJob: null,
    runError: null,
    runErrorCode: null,
    issue: null,
    failedStatement: null,
    lastSucceeded: null,
    executedSql: null,
    ranAtMs: null,
    stageMode: "auto",
    params: {},
    limits: { ...DEFAULT_LIMITS },
  };
}

/**
 * Visible tabs for the collapsible SQL left sidebar.
 */
export function getVisibleSidebarTabs(): ExplorerTab[] {
  return ["catalog", "saved", "history"];
}

export function lineNumberAtOffset(doc: string, offset: number | null): number | null {
  if (offset === null || offset < 0) return null;
  let line = 1;
  for (let i = 0; i < offset && i < doc.length; i += 1) {
    if (doc[i] === "\n") line += 1;
  }
  return line;
}

export { storageBadgeForUri } from "../../lib/tableSummary.ts";

function readStoredJson<T>(key: string, fallback: T, parse: (raw: unknown) => T | null): T {
  try {
    const raw = window.localStorage.getItem(key);
    if (!raw) return fallback;
    return parse(JSON.parse(raw)) ?? fallback;
  } catch {
    return fallback;
  }
}

export function readSavedQueries(): SavedQueryItem[] {
  return readStoredJson(SAVED_QUERIES_KEY, [], (v) =>
    Array.isArray(v)
      ? (v as SavedQueryItem[]).filter(
          (q) => q && typeof q.id === "string" && typeof q.title === "string" && typeof q.sql === "string",
        )
      : null,
  );
}
