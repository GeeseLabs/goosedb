import { FolderOpen, Plus } from "lucide-react";
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError } from "../api";
import { NotebookCellsView } from "../components/NotebookCells";
import { QueryError } from "../components/QueryError";
import { SqlEditor, type SqlEditorHandle } from "../components/SqlEditor";
import { TableSummaryPanel } from "../components/TableSummaryPanel";
import { CatalogSidebar } from "../components/sql/CatalogSidebar";
import { SqlResultsPane } from "../components/sql/SqlResultsPane";
import { SqlToolbar } from "../components/sql/SqlToolbar";
import {
  defaultTabState,
  lineNumberAtOffset,
  readSavedQueries,
  SAVED_QUERIES_KEY,
  type CatalogGroup,
  type ExplorerTab,
  type SavedQueryItem,
  type SqlDockTab,
  type SqlWorksheetTab,
  type SucceededStatementResult,
  type TabExecutionState,
} from "../components/sql/types";
import { useSqlNotebook } from "../components/sql/useSqlNotebook";
import { WorkspaceDrawer } from "../components/sql/WorkspaceDrawer";
import { makeEditorIssue } from "../lib/editorIssue";
import { downloadBlob, fmtMs, quoteIdent, type SqlSnippet } from "../lib/format";
import { getConsoleCapabilities } from "../lib/posture";
import { pollUntilTerminal, RunGate } from "../lib/runGate";
import {
  extractNamedParams,
  extractTargetStatement,
  parseByteSizeInput,
  parseParamValue,
  splitSqlStatements,
  type ParamKind,
} from "../lib/sql";
import { invalidateTableSummaryCache, type TableSummaryTarget } from "../lib/tableSummary";
import type {
  CatalogView,
  FieldDto,
  JobRecord,
  LocalFilesResponse,
  ResultViewQuery,
  SandboxPosture,
  SqlLocation,
  StageExecutionMode,
  WorkspacePlan,
} from "../types";

export type { SqlDockTab, SqlWorksheetTab };

interface SqlStudioPageProps {
  tabs: SqlWorksheetTab[];
  activeTabId: string;
  onSelectTab: (id: string) => void;
  onAddTab: () => void;
  onRenameTab: (id: string, nextTitle: string) => void;
  onDuplicateTab: (id: string) => void;
  onCloseTab: (id: string) => void;
  onSqlChange: (next: string) => void;
  onInspectQueryId: (queryId: string) => void;
  importedJob: JobRecord | null;
  importedDockTab: SqlDockTab | null;
  onClearImportedJob: () => void;
  workspace: string;
  onWorkspaceChange: (next: string) => void;
  workspaceOpen: boolean;
  onWorkspaceOpenChange: (open: boolean) => void;
  catalog: CatalogView | null;
  localFiles?: LocalFilesResponse | null;
  onRefreshLocalFiles?: () => void;
  jobs: JobRecord[];
  sandbox: SandboxPosture | null;
  authEpoch: number;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
  onNavigateJobs: (jobId?: string) => void;
  onJobFinished: () => void;
}

export function SqlStudioPage({
  tabs,
  activeTabId,
  onSelectTab,
  onAddTab,
  onRenameTab,
  onDuplicateTab,
  onCloseTab,
  onSqlChange,
  onInspectQueryId,
  importedJob,
  importedDockTab,
  onClearImportedJob,
  workspace: workspaceText,
  onWorkspaceChange,
  workspaceOpen,
  onWorkspaceOpenChange,
  catalog,
  localFiles,
  onRefreshLocalFiles,
  jobs,
  sandbox,
  authEpoch,
  onToast,
  onNavigateJobs,
  onJobFinished,
}: SqlStudioPageProps) {
  const { canMutate, canOverrideWorkspace, canEditNotebooks } = getConsoleCapabilities(sandbox);
  const workspace = canOverrideWorkspace ? workspaceText : "";
  const activeTab = tabs.find((t) => t.id === activeTabId) ?? tabs[0];
  const sql = activeTab?.sql ?? "";

  const editorRef = useRef<SqlEditorHandle | null>(null);
  const [selection, setSelection] = useState<{ from: number; to: number }>({ from: 0, to: 0 });

  // Collapsible left sidebar (Catalog / Notebooks / Saved / History)
  const [explorerOpen, setExplorerOpen] = useState(true);
  const [explorerTab, setExplorerTab] = useState<ExplorerTab>("catalog");
  const [explorerFilter, setExplorerFilter] = useState("");
  const [historyFilter, setHistoryFilter] = useState<"ALL" | "OK" | "ERR">("ALL");
  const [collapsedNs, setCollapsedNs] = useState<Record<string, boolean>>({});
  const [expandedTables, setExpandedTables] = useState<Record<string, boolean>>({});

  // Popovers & result view state
  const [templatesOpen, setTemplatesOpen] = useState(false);
  const [limitsOpen, setLimitsOpen] = useState(false);
  const [exportOpen, setExportOpen] = useState(false);
  const [activeResultView, setActiveResultView] = useState<ResultViewQuery | null>(null);
  const [savedQueries, setSavedQueries] = useState<SavedQueryItem[]>(readSavedQueries);

  // Workspace drawer state
  const [wsStatus, setWsStatus] = useState<{ text: string; tone: "ok" | "err" | "" }>({
    text: "Ephemeral tab workspace",
    tone: "",
  });
  const [workspacePlan, setWsPlan] = useState<WorkspacePlan | null>(null);
  const wsPlan = canOverrideWorkspace ? workspacePlan : null;
  const [wsFormatted, setWsFormatted] = useState<string | null>(null);
  const [wsPlanOpen, setWsPlanOpen] = useState(false);

  // Splitters & Table Inspector state
  const [manualEditorPx, setManualEditorPx] = useState<number | null>(null);
  const [draggingSplit, setDraggingSplit] = useState(false);
  const splitContainerRef = useRef<HTMLDivElement | null>(null);
  const pageContainerRef = useRef<HTMLElement | null>(null);
  const [inspectedTable, setInspectedTable] = useState<TableSummaryTarget | null>(null);
  const [summaryPanelWidth, setSummaryPanelWidth] = useState(480);
  const [draggingSummarySplit, setDraggingSummarySplit] = useState(false);

  // Per-tab execution state
  const [tabStates, setTabStates] = useState<Record<string, TabExecutionState>>({});
  const currentTabState = tabStates[activeTabId] ?? defaultTabState();

  const updateTabState = useCallback(
    (tabId: string, updater: (prev: TabExecutionState) => TabExecutionState) => {
      setTabStates((prev) => ({
        ...prev,
        [tabId]: updater(prev[tabId] ?? defaultTabState()),
      }));
    },
    [],
  );

  const [runningTabId, setRunningTabId] = useState<string | null>(null);
  const [runStartMs, setRunStartMs] = useState<number | null>(null);
  const [elapsedMs, setElapsedMs] = useState(0);
  const running = runningTabId !== null;
  const runGateRef = useRef(new RunGate());

  const notebook = useSqlNotebook({
    activeTabId,
    activeTabTitle: activeTab.title,
    sql,
    workspace,
    stageMode: currentTabState.stageMode,
    currentTabState,
    catalog,
    wsPlan,
    sandbox,
    authEpoch,
    canOverrideWorkspace,
    canEditNotebooks,
    onSqlChange,
    onWorkspaceChange,
    onRenameTab,
    onJobFinished,
    onToast,
  });

  const closeWorkbenchMenus = useCallback(() => {
    for (const menu of document.querySelectorAll<HTMLDetailsElement>(".workbench-menu[open]")) {
      menu.open = false;
    }
    setTemplatesOpen(false);
    setLimitsOpen(false);
  }, []);

  useEffect(() => {
    function dismiss(event: MouseEvent | KeyboardEvent) {
      for (const menu of document.querySelectorAll<HTMLDetailsElement>(".workbench-menu[open]")) {
        if (
          event instanceof KeyboardEvent
            ? event.key === "Escape"
            : event.target instanceof Node && !menu.contains(event.target)
        ) {
          menu.open = false;
        }
      }
    }
    document.addEventListener("click", dismiss);
    document.addEventListener("keydown", dismiss);
    return () => {
      document.removeEventListener("click", dismiss);
      document.removeEventListener("keydown", dismiss);
    };
  }, []);

  useEffect(() => {
    try {
      window.localStorage.setItem(SAVED_QUERIES_KEY, JSON.stringify(savedQueries));
    } catch {
      // Ignore.
    }
  }, [savedQueries]);

  // 100ms elapsed ticker while running
  useEffect(() => {
    if (!running || runStartMs == null) return;
    setElapsedMs(Date.now() - runStartMs);
    const id = window.setInterval(() => setElapsedMs(Date.now() - runStartMs), 100);
    return () => window.clearInterval(id);
  }, [running, runStartMs]);

  // Prune stale tab states when tabs are closed
  useEffect(() => {
    const ids = new Set(tabs.map((t) => t.id));
    setTabStates((prev) => {
      const next: Record<string, TabExecutionState> = {};
      let pruned = false;
      for (const [k, v] of Object.entries(prev)) {
        if (ids.has(k)) next[k] = v;
        else pruned = true;
      }
      return pruned ? next : prev;
    });
  }, [tabs]);

  // Populate active tab when jumping from Jobs workspace
  useEffect(() => {
    if (!importedJob) return;
    updateTabState(activeTabId, (prev) => ({
      ...prev,
      activeJob: importedJob,
      runError: importedJob.error ?? null,
      runErrorCode: importedJob.error_code ?? null,
      issue: null,
      executedSql: importedJob.sql ?? null,
      ranAtMs: importedJob.finished_at_ms ?? importedJob.started_at_ms ?? Date.now(),
      dockTab: importedDockTab ?? prev.dockTab,
    }));
    onClearImportedJob();
  }, [importedJob, importedDockTab, activeTabId, onClearImportedJob, updateTabState]);

  // Cancel any in-flight poll or result fetch on auth change
  useEffect(() => {
    runGateRef.current.invalidate();
    setRunningTabId(null);
    setRunStartMs(null);
    invalidateTableSummaryCache();
  }, [authEpoch]);

  // Drag resizer for Editor / Output split
  useEffect(() => {
    if (!draggingSplit) return;
    const onMove = (e: MouseEvent) => {
      const box = splitContainerRef.current?.getBoundingClientRect();
      if (!box || box.height <= 0) return;
      const nextPx = Math.min(Math.round(box.height * 0.72), Math.max(110, Math.round(e.clientY - box.top)));
      setManualEditorPx(nextPx);
    };
    const onUp = () => setDraggingSplit(false);
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    return () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
  }, [draggingSplit]);

  // Drag resizer for right Table Inspector panel
  useEffect(() => {
    if (!draggingSummarySplit) return;
    const onMove = (e: MouseEvent) => {
      const box = pageContainerRef.current?.getBoundingClientRect();
      if (!box || box.width <= 0) return;
      const maxWidth = Math.min(760, Math.max(380, Math.round(box.width * 0.58)));
      const nextWidth = Math.min(maxWidth, Math.max(340, Math.round(box.right - e.clientX)));
      setSummaryPanelWidth(nextWidth);
    };
    const onUp = () => setDraggingSummarySplit(false);
    window.addEventListener("mousemove", onMove);
    window.addEventListener("mouseup", onUp);
    return () => {
      window.removeEventListener("mousemove", onMove);
      window.removeEventListener("mouseup", onUp);
    };
  }, [draggingSummarySplit]);

  // Close popovers on outside click
  useEffect(() => {
    if (!templatesOpen && !limitsOpen && !exportOpen) return;
    const close = () => {
      setTemplatesOpen(false);
      setLimitsOpen(false);
      setExportOpen(false);
    };
    window.addEventListener("click", close);
    return () => window.removeEventListener("click", close);
  }, [templatesOpen, limitsOpen, exportOpen]);

  const targetStmt = useMemo(
    () => extractTargetStatement(sql, selection.from, selection.to, false),
    [sql, selection],
  );
  const detectedParams = useMemo(() => extractNamedParams(targetStmt.sql || sql), [targetStmt.sql, sql]);

  const activeLimitsCount = useMemo(() => {
    const l = currentTabState.limits;
    return [l.timeoutMs, l.memoryLimit, l.maxScanBytes].filter((v) => v.trim().length > 0).length;
  }, [currentTabState.limits]);

  const effectiveMaxScanBytes = useMemo(() => {
    const tabScan = parseByteSizeInput(currentTabState.limits.maxScanBytes);
    const sandboxScan = sandbox?.default_max_scan_bytes ?? null;
    if (tabScan != null && tabScan > 0 && sandboxScan != null && sandboxScan > 0) {
      return Math.min(tabScan, sandboxScan);
    }
    if (tabScan != null && tabScan > 0) return tabScan;
    if (sandboxScan != null && sandboxScan > 0) return sandboxScan;
    return null;
  }, [currentTabState.limits.maxScanBytes, sandbox?.default_max_scan_bytes]);

  const catalogGroups = useMemo<CatalogGroup[]>(() => {
    const map = new Map<string, CatalogGroup["items"]>();
    const add = (
      fq: string,
      kind: string,
      opts: {
        recordName?: string;
        rows?: number | null;
        bytes?: number | null;
        location?: string | null;
        paths?: string[];
        partitionBy?: string[];
        snapshotId?: number | null;
        formatVersion?: number | null;
        fields?: FieldDto[];
      } = {},
    ) => {
      const parts = fq.split(".");
      const ns = parts.length > 1 ? parts.slice(0, -1).join(".") : "default";
      const name = parts[parts.length - 1] ?? fq;
      const list = map.get(ns) ?? [];
      if (!list.some((x) => x.fq === fq)) {
        list.push({
          name,
          fq,
          namespace: ns,
          kind,
          recordName: opts.recordName,
          rows: opts.rows,
          bytes: opts.bytes,
          location: opts.location,
          paths: opts.paths ?? [],
          partitionBy: opts.partitionBy ?? [],
          snapshotId: opts.snapshotId,
          formatVersion: opts.formatVersion,
          fields: opts.fields ?? [],
        });
        map.set(ns, list);
      }
    };
    if (catalog) {
      for (const t of catalog.tables) {
        const fq = t.namespace && !t.name.includes(".") ? `${t.namespace}.${t.name}` : t.name;
        add(fq, t.kind, {
          recordName: t.name,
          rows: t.estimated_rows,
          bytes: t.estimated_bytes,
          location: t.location,
          paths: t.paths ?? [],
          partitionBy: t.partition_by ?? [],
          snapshotId: t.snapshot_id,
          formatVersion: t.format_version,
          fields: t.schema_fields ?? [],
        });
      }
      for (const [catName, members] of Object.entries(catalog.catalogs || {})) {
        for (const m of members) {
          const fq = m.includes(".") ? m : `${catName}.${m}`;
          add(fq, catName === "sample" ? "sample" : "mount");
        }
      }
    }
    if (wsPlan?.mounts.length) {
      for (const mount of wsPlan.mounts) {
        const list = map.get("workspace") ?? [];
        const fq = `workspace.${mount.name}`;
        if (!list.some((x) => x.fq === fq)) {
          list.push({
            name: mount.name,
            fq,
            namespace: "workspace",
            kind: mount.kind,
            location: mount.uri,
            paths: mount.tables?.map((t) => `${mount.name}.${t}`) ?? [],
            partitionBy: [],
            fields: [],
          });
          map.set("workspace", list);
        }
      }
    }
    const q = explorerFilter.trim().toLowerCase();
    return Array.from(map.entries())
      .map(([ns, items]) => ({
        ns,
        items: items.filter(
          (it) =>
            !q ||
            it.fq.toLowerCase().includes(q) ||
            (it.location?.toLowerCase().includes(q) ?? false) ||
            it.paths.some((p) => p.toLowerCase().includes(q)) ||
            it.fields.some((f) => f.name.toLowerCase().includes(q)),
        ),
      }))
      .filter((g) => g.items.length > 0);
  }, [catalog, wsPlan, explorerFilter]);

  const activeInspectedTable = useMemo<TableSummaryTarget | null>(() => {
    if (!inspectedTable) return null;
    for (const grp of catalogGroups) {
      const fresh = grp.items.find((it) => it.fq === inspectedTable.fq);
      if (fresh) return fresh;
    }
    return inspectedTable;
  }, [inspectedTable, catalogGroups]);

  const historyItems = useMemo(() => {
    const q = explorerFilter.trim().toLowerCase();
    const matchTone = (status: string) => {
      if (historyFilter === "ALL") return true;
      const s = status.toUpperCase();
      if (historyFilter === "OK") return s === "SUCCEEDED";
      return s === "FAILED" || s === "CANCELLED";
    };
    return jobs
      .slice(0, 100)
      .filter((j) => matchTone(j.state) && (!q || j.sql.toLowerCase().includes(q) || String(j.job_id).includes(q)))
      .map((j) => ({
        id: `j-${j.job_id}`,
        queryId: j.job_id,
        label: `#${j.job_id}`,
        sql: j.sql,
        status: j.state,
        wall: fmtMs(j.wall_ms),
        rows: j.total_rows,
      }));
  }, [jobs, explorerFilter, historyFilter]);

  const filteredSavedQueries = useMemo(() => {
    const q = explorerFilter.trim().toLowerCase();
    return savedQueries.filter(
      (s) => !q || s.title.toLowerCase().includes(q) || s.sql.toLowerCase().includes(q),
    );
  }, [savedQueries, explorerFilter]);

  const executeQuery = useCallback(
    async (mode: "run" | "explain" | "async", sqlOverride?: string, forceAll = false) => {
      const targetTabId = activeTabId;
      const sel = editorRef.current?.getSelection() ?? selection;
      const docSnapshot = sqlOverride ?? sql;
      const spans = splitSqlStatements(docSnapshot);
      const runSequence =
        !sqlOverride && mode === "run" && forceAll && spans.length > 1
          ? spans.map((sp, idx) => ({
              sql: sp.sql,
              from: docSnapshot.indexOf(sp.sql, sp.from),
              index: idx + 1,
              total: spans.length,
            }))
          : (() => {
              const extracted = sqlOverride
                ? {
                    from: 0,
                    sql: sqlOverride.trim(),
                    mode: "all" as const,
                    statementCount: 1,
                    statementIndex: 1,
                  }
                : extractTargetStatement(docSnapshot, sel.from, sel.to, forceAll);
              const trimmed = extracted.sql.trim();
              return trimmed
                ? [
                    {
                      sql: trimmed,
                      from: extracted.from,
                      index: extracted.statementIndex,
                      total: Math.max(1, extracted.statementCount),
                    },
                  ]
                : [];
            })();

      if (runSequence.length === 0) {
        onToast("Enter a SQL statement first.", "warn");
        return;
      }

      const allParamNames = Array.from(new Set(runSequence.flatMap((s) => extractNamedParams(s.sql))));
      let paramsPayload: Record<string, unknown> | undefined;
      if (allParamNames.length > 0) {
        const parsedMap: Record<string, unknown> = {};
        for (const name of allParamNames) {
          const entry = currentTabState.params[name] ?? { raw: "", kind: "string" as ParamKind };
          const res = parseParamValue(entry);
          if (!res.ok) {
            onToast(`Parameter $${name}: ${res.error}`, "err");
            return;
          }
          parsedMap[name] = res.value;
        }
        paramsPayload = parsedMap;
      }

      const { timeoutMs, memoryLimit, maxScanBytes } = currentTabState.limits;
      let parsedTimeout: number | undefined;
      if (timeoutMs.trim()) {
        const n = Number(timeoutMs.trim());
        if (!Number.isFinite(n) || n <= 0) {
          onToast("Timeout must be a positive number of milliseconds.", "err");
          return;
        }
        parsedTimeout = Math.round(n);
      }
      let parsedMem: number | undefined;
      if (memoryLimit.trim()) {
        const n = parseByteSizeInput(memoryLimit);
        if (n == null || n <= 0) {
          onToast('Invalid memory limit (e.g. "2 GiB", "512 MiB").', "err");
          return;
        }
        parsedMem = n;
      }
      let parsedScan: number | undefined;
      if (maxScanBytes.trim()) {
        const n = parseByteSizeInput(maxScanBytes);
        if (n == null || n <= 0) {
          onToast('Invalid max scan limit (e.g. "10 GiB").', "err");
          return;
        }
        parsedScan = n;
      }

      const ticket = runGateRef.current.begin();
      setRunningTabId(targetTabId);
      setRunStartMs(Date.now());
      updateTabState(targetTabId, (p) => ({
        ...p,
        activeJob: null,
        dockTab: "results",
        runError: null,
        runErrorCode: null,
        issue: null,
        failedStatement: null,
        lastSucceeded: runSequence.length > 1 ? null : p.lastSucceeded,
      }));

      const wsTrim = workspace.trim();
      let lastOk: SucceededStatementResult | null = null;

      try {
        for (const step of runSequence) {
          let querySql = step.sql;
          const explainPrefix = mode === "explain" && !/^explain\b/i.test(querySql) ? 16 : 0;
          if (explainPrefix > 0) querySql = `EXPLAIN VERBOSE ${querySql}`;
          const issueFor = (message: string, location?: SqlLocation | null) =>
            makeEditorIssue(docSnapshot, querySql, step.from, explainPrefix, message, location);

          const limitsPayload =
            parsedTimeout !== undefined || parsedMem !== undefined || parsedScan !== undefined
              ? {
                  ...(parsedTimeout !== undefined ? { timeout_ms: parsedTimeout } : {}),
                  ...(parsedMem !== undefined ? { memory_limit: parsedMem } : {}),
                  ...(parsedScan !== undefined ? { max_scan_bytes: parsedScan } : {}),
                }
              : undefined;

          try {
            let job = await api.submitJob(
              {
                sql: querySql,
                workspace: wsTrim ? wsTrim : undefined,
                wait_ms: 0,
                params: paramsPayload,
                stage_execution_mode:
                  currentTabState.stageMode !== "auto" ? currentTabState.stageMode : undefined,
                limits: limitsPayload,
              },
              ticket.signal,
            );
            if (!ticket.isCurrent()) return;
            updateTabState(targetTabId, (p) => ({ ...p, activeJob: job }));

            if (mode === "async") {
              setRunningTabId(null);
              setRunStartMs(null);
              onJobFinished();
              onToast(`Submitted async job #${job.job_id}`);
              onNavigateJobs(job.job_id);
              return;
            }

            runGateRef.current.track(targetTabId, job);
            const finished = await pollUntilTerminal(
              job,
              (jobId, signal) => api.pollJob(jobId, 1000, signal),
              ticket,
              (update) => updateTabState(targetTabId, (p) => ({ ...p, activeJob: update })),
            );
            if (!finished || !ticket.isCurrent()) return;
            runGateRef.current.track(targetTabId, null);
            job = finished;

            if (job.state.toUpperCase() === "FAILED") {
              const errMsg = job.error || "Query failed.";
              const issue = issueFor(errMsg, job.sql_location);
              const line = lineNumberAtOffset(docSnapshot, issue.from ?? (step.from >= 0 ? step.from : null));
              updateTabState(targetTabId, (p) => ({
                ...p,
                runError: errMsg,
                runErrorCode: job.error_code ?? null,
                issue,
                failedStatement: { index: step.index, total: step.total, line, message: issue.summary },
                lastSucceeded:
                  lastOk ?? (p.lastSucceeded && p.lastSucceeded.statementIndex !== step.index ? p.lastSucceeded : null),
                executedSql: docSnapshot,
                ranAtMs: Date.now(),
              }));
              onJobFinished();
              return;
            }
            if (job.state.toUpperCase() === "CANCELLED") {
              onToast(`Job #${job.job_id} cancelled`, "warn");
              onJobFinished();
              return;
            }

            lastOk = {
              job,
              statementIndex: step.index,
              statementTotal: step.total,
              ranAtMs: Date.now(),
            };
            updateTabState(targetTabId, (p) => ({
              ...p,
              activeJob: job,
              lastSucceeded: lastOk,
              failedStatement: null,
              executedSql: docSnapshot,
              ranAtMs: lastOk!.ranAtMs,
              dockTab: mode === "explain" && !job.explain_text ? "plans" : "results",
            }));
          } catch (err) {
            if (!ticket.isCurrent()) return;
            const msg = err instanceof Error ? err.message : String(err);
            const issue = issueFor(msg, err instanceof ApiError ? err.location : null);
            const line = lineNumberAtOffset(docSnapshot, issue.from ?? (step.from >= 0 ? step.from : null));
            updateTabState(targetTabId, (p) => ({
              ...p,
              runError: msg,
              runErrorCode: err instanceof ApiError ? err.code ?? null : null,
              issue,
              failedStatement: { index: step.index, total: step.total, line, message: issue.summary },
              lastSucceeded:
                lastOk ?? (p.lastSucceeded && p.lastSucceeded.statementIndex !== step.index ? p.lastSucceeded : null),
              executedSql: docSnapshot,
              ranAtMs: Date.now(),
            }));
            return;
          }
        }
        onJobFinished();
      } finally {
        if (ticket.isLatest()) {
          runGateRef.current.track(targetTabId, null);
          setRunningTabId(null);
          setRunStartMs(null);
        }
      }
    },
    [
      activeTabId,
      sql,
      selection,
      workspace,
      currentTabState.params,
      currentTabState.limits,
      currentTabState.stageMode,
      onJobFinished,
      onNavigateJobs,
      onToast,
      updateTabState,
    ],
  );

  async function handleCancel() {
    try {
      const cancelled = await runGateRef.current.cancel((id) => api.cancelJob(id));
      if (!cancelled) return;
      const { tabId, job } = cancelled;
      updateTabState(tabId, (p) => (p.activeJob?.job_id === job.job_id ? { ...p, activeJob: job } : p));
      setRunningTabId(null);
      setRunStartMs(null);
      onToast(`Cancelled job #${job.job_id}`, "warn");
      onJobFinished();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cancel failed", "err");
    }
  }

  async function handleInspectWorkspace(showPlan: boolean) {
    const trimmed = workspace.trim();
    if (!trimmed) {
      setWsStatus({ text: "Workspace is empty", tone: "" });
      setWsPlan(null);
      setWsFormatted(null);
      setWsPlanOpen(false);
      return;
    }
    try {
      const res = await api.validateWorkspace(trimmed);
      setWsStatus({ text: `OK · ${res.declarations} declarations`, tone: "ok" });
      setWsPlan(res.plan ?? null);
      setWsFormatted(res.formatted ?? null);
      setWsPlanOpen(showPlan && Boolean(res.plan));
    } catch (err) {
      setWsStatus({ text: err instanceof Error ? err.message : "Check failed", tone: "err" });
      setWsPlan(null);
      setWsFormatted(null);
      setWsPlanOpen(false);
    }
  }

  async function handleExportJob(
    jobId: string,
    format: "csv" | "tsv" | "jsonl" | "json",
    view?: ResultViewQuery | null,
    schema?: FieldDto[],
  ) {
    const hasView = Boolean(view && (view.sort || (view.filters && view.filters.length > 0)));
    try {
      const blob = await api.exportJobResults(jobId, format, view, schema);
      downloadBlob(blob, `goose-job-${jobId}${hasView ? "-view" : ""}.${format}`);
      onToast(
        hasView
          ? `Exported filtered/sorted view for job #${jobId} as ${format.toUpperCase()}`
          : `Exported job #${jobId} as ${format.toUpperCase()}`,
      );
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Export failed", "err");
    }
  }

  async function handleExport(format: "csv" | "tsv" | "jsonl" | "json") {
    const activeJob = currentTabState.activeJob;
    const exportTarget =
      activeJob?.state.toUpperCase() === "SUCCEEDED"
        ? activeJob
        : currentTabState.lastSucceeded?.job ?? activeJob;
    if (!exportTarget) return;
    await handleExportJob(exportTarget.job_id, format, activeResultView, exportTarget.schema);
  }

  function handleSaveCurrentQuery() {
    const body = sql.trim();
    if (!body) {
      onToast("Nothing to save in active worksheet.", "warn");
      return;
    }
    const title = activeTab?.title || `Query ${savedQueries.length + 1}`;
    const existing = savedQueries.find((s) => s.title === title);
    const now = Date.now();
    if (existing) {
      setSavedQueries((prev) =>
        prev.map((s) => (s.id === existing.id ? { ...s, sql: body, updatedAtMs: now } : s)),
      );
      onToast(`Updated saved query "${title}"`);
    } else {
      setSavedQueries((prev) => [{ id: `sq-${now}`, title, sql: body, updatedAtMs: now }, ...prev]);
      onToast(`Saved "${title}" to Saved Queries`);
    }
  }

  function handleExportSavedQueries() {
    downloadBlob(
      new Blob([JSON.stringify(savedQueries, null, 2)], { type: "application/json" }),
      "goose-saved-queries.json",
    );
    onToast(`Exported ${savedQueries.length} saved queries`);
  }

  function handleImportSavedQueries(file: File) {
    file
      .text()
      .then((txt) => {
        const parsed = JSON.parse(txt) as SavedQueryItem[];
        if (!Array.isArray(parsed)) throw new Error("Expected a JSON array of saved queries");
        const valid = parsed.filter((x) => x && typeof x.title === "string" && typeof x.sql === "string");
        setSavedQueries((prev) => {
          const byTitle = new Map(prev.map((q) => [q.title, q]));
          for (const item of valid) {
            byTitle.set(item.title, {
              id: item.id || `sq-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
              title: item.title,
              sql: item.sql,
              updatedAtMs: item.updatedAtMs || Date.now(),
            });
          }
          return Array.from(byTitle.values());
        });
        onToast(`Imported ${valid.length} saved queries`);
      })
      .catch((err) => {
        onToast(err instanceof Error ? err.message : "Failed to import saved queries", "err");
      });
  }

  function applySnippet(snippet: SqlSnippet, runImmediately = false) {
    onSqlChange(snippet.sql);
    closeWorkbenchMenus();
    if (snippet.isTemplate && sandbox?.local_path_confinement) {
      onToast("Local path confinement is active — adjust URI or configure a workspace mount.", "warn");
    } else if (runImmediately) {
      void executeQuery("run", snippet.sql);
    }
  }

  const modKey = /Mac/.test(navigator.platform) ? "⌘" : "Ctrl";
  const activeJob = currentTabState.activeJob;
  const displayJob =
    activeJob?.state.toUpperCase() === "SUCCEEDED"
      ? activeJob
      : currentTabState.lastSucceeded?.job ?? null;
  const resultStale = Boolean(
    currentTabState.executedSql !== null && sql.trim() !== currentTabState.executedSql.trim(),
  );
  const hasVisibleResult = Boolean(
    displayJob && !displayJob.explain_text && !running && currentTabState.dockTab === "results",
  );
  const inlineIssueVisible = Boolean(
    currentTabState.issue && currentTabState.issue.document === sql && currentTabState.issue.from !== null,
  );
  const sqlLineCount = Math.max(1, sql.split("\n").length);
  const issueLines = currentTabState.issue?.document === sql ? 2 : 0;
  const workspaceHeight = canOverrideWorkspace ? (wsPlanOpen ? 260 : 164) : 38;
  const extraChromePx = (workspaceOpen ? workspaceHeight : 0) + (detectedParams.length > 0 ? 38 : 0);
  const autoEditorBodyPx = hasVisibleResult
    ? Math.min(240, Math.max(66, (sqlLineCount + issueLines) * 22 + 30))
    : Math.min(300, Math.max(150, Math.max(6, sqlLineCount + issueLines) * 22 + 24));
  const editorCardHeightPx = manualEditorPx ?? 38 + autoEditorBodyPx + extraChromePx;

  return (
    <section
      id="page-sql"
      ref={pageContainerRef}
      className="flex h-full w-full gap-2 overflow-hidden p-2"
      style={{ background: "var(--bg)" }}
    >
      {/* Collapsible Left Sidebar: Catalog / Notebooks / Saved / History */}
      {explorerOpen && (
        <CatalogSidebar
          tab={explorerTab}
          onTabChange={setExplorerTab}
          filter={explorerFilter}
          onFilterChange={setExplorerFilter}
          catalogGroups={catalogGroups}
          localFiles={localFiles}
          onRefreshLocalFiles={onRefreshLocalFiles}
          collapsedNs={collapsedNs}
          onToggleNs={(ns) => setCollapsedNs((prev) => ({ ...prev, [ns]: !prev[ns] }))}
          expandedTables={expandedTables}
          onToggleTable={(fq) => setExpandedTables((prev) => ({ ...prev, [fq]: !prev[fq] }))}
          inspectedTableFq={activeInspectedTable?.fq ?? null}
          onInspectTable={setInspectedTable}
          onInsertAtCursor={(text, label) => {
            editorRef.current?.insertAtCursor(text);
            onToast(`Inserted ${label}`);
          }}
          onLoadSql={(nextSql) => onSqlChange(nextSql)}
          onRunSql={(nextSql) => void executeQuery("run", nextSql)}
          canOverrideWorkspace={canOverrideWorkspace}
          onOpenWorkspace={() => onWorkspaceOpenChange(true)}
          notebooksEnabled={notebook.notebooksEnabled}
          canEditNotebooks={canEditNotebooks}
          serverNotebooks={notebook.serverNotebooks}
          onOpenServerNotebook={(name) => void notebook.handleOpenServerNotebook(name)}
          onDeleteServerNotebook={(name) => void notebook.handleDeleteServerNotebook(name)}
          onNewNotebook={notebook.openNotebookMode}
          onRefreshNotebooks={() => void notebook.refreshServerNotebooks()}
          savedQueries={filteredSavedQueries}
          onSaveCurrentQuery={handleSaveCurrentQuery}
          onExportSavedQueries={handleExportSavedQueries}
          onImportSavedQueries={handleImportSavedQueries}
          onDeleteSavedQuery={(id, title) => {
            setSavedQueries((prev) => prev.filter((x) => x.id !== id));
            onToast(`Deleted "${title}"`, "warn");
          }}
          historyFilter={historyFilter}
          onHistoryFilterChange={setHistoryFilter}
          historyItems={historyItems}
          onInspectQueryId={onInspectQueryId}
        />
      )}

      {/* Main Split SQL Workbench */}
      <div ref={splitContainerRef} className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <div
          className="nb-card nb-card-overflow shrink-0"
          style={notebook.notebookMode ? undefined : { height: editorCardHeightPx }}
        >
          <SqlToolbar
            tabs={tabs}
            activeTabId={activeTabId}
            onSelectTab={onSelectTab}
            onAddTab={onAddTab}
            onRenameTab={onRenameTab}
            onDuplicateTab={onDuplicateTab}
            onCloseTab={(id) => {
              if (tabs.length > 1) notebook.closeNotebook(id);
              onCloseTab(id);
            }}
            explorerOpen={explorerOpen}
            onToggleExplorer={() => setExplorerOpen((v) => !v)}
            templatesOpen={templatesOpen}
            onToggleTemplates={() => {
              setTemplatesOpen((v) => !v);
              setLimitsOpen(false);
            }}
            onApplySnippet={(s) => applySnippet(s, false)}
            limitsOpen={limitsOpen}
            onToggleLimits={() => {
              setLimitsOpen((v) => !v);
              setTemplatesOpen(false);
            }}
            limits={currentTabState.limits}
            activeLimitsCount={activeLimitsCount}
            onLimitsChange={(next) => updateTabState(activeTabId, (p) => ({ ...p, limits: next }))}
            sandbox={sandbox}
            canOverrideWorkspace={canOverrideWorkspace}
            workspaceActive={Boolean(workspace.trim())}
            workspaceOpen={workspaceOpen}
            onToggleWorkspace={() => {
              onWorkspaceOpenChange(!workspaceOpen);
              closeWorkbenchMenus();
            }}
            stageMode={currentTabState.stageMode}
            onStageModeChange={(mode: StageExecutionMode) =>
              updateTabState(activeTabId, (p) => ({ ...p, stageMode: mode }))
            }
            onSaveCurrentQuery={handleSaveCurrentQuery}
            hasProfile={Boolean(activeJob?.profile)}
            onInspectProfile={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "profile" }))}
            onExplain={() => void executeQuery("explain")}
            onRunAsync={() => void executeQuery("async")}
            onRun={() => void executeQuery("run")}
            onRunAllNotebook={() => void notebook.runAllNotebookCells()}
            onCancel={() => void handleCancel()}
            notebookMode={notebook.notebookMode}
            running={running}
            modKey={modKey}
            onCloseMenus={closeWorkbenchMenus}
          />

          <WorkspaceDrawer
            open={workspaceOpen}
            onOpenChange={onWorkspaceOpenChange}
            canOverrideWorkspace={canOverrideWorkspace}
            workspace={workspace}
            onWorkspaceChange={onWorkspaceChange}
            wsStatus={wsStatus}
            wsPlan={wsPlan}
            wsFormatted={wsFormatted}
            wsPlanOpen={wsPlanOpen}
            onInspectWorkspace={(showPlan) => void handleInspectWorkspace(showPlan)}
            onFormatApply={() => {
              if (wsFormatted) {
                onWorkspaceChange(wsFormatted);
                setWsFormatted(null);
              }
            }}
            onClearWorkspace={() => {
              onWorkspaceChange("");
              setWsPlan(null);
              setWsFormatted(null);
              setWsPlanOpen(false);
              setWsStatus({ text: "Cleared", tone: "" });
            }}
            onHidePlan={() => setWsPlanOpen(false)}
          />

          {/* Auto-Detected $param Parameter Bar */}
          {detectedParams.length > 0 && (
            <div
              className="flex shrink-0 flex-wrap items-center gap-2 px-3 py-1.5"
              style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-faint)" }}
            >
              <span className="mono text-[10.5px] font-bold uppercase" style={{ color: "var(--ink-3)" }}>
                Params
              </span>
              {detectedParams.map((name) => {
                const entry = currentTabState.params[name] ?? { raw: "", kind: "string" as ParamKind };
                return (
                  <div
                    key={name}
                    className="flex items-center gap-1 rounded px-1.5 py-0.5"
                    style={{ background: "var(--surface)", border: "1px solid var(--border-soft)" }}
                  >
                    <span className="mono text-[11px] font-bold" style={{ color: "var(--syn-fn)" }}>
                      ${name}
                    </span>
                    <select
                      className="mono bg-transparent text-[10.5px] outline-none"
                      style={{ color: "var(--ink-3)" }}
                      value={entry.kind}
                      onChange={(e) =>
                        updateTabState(activeTabId, (p) => ({
                          ...p,
                          params: {
                            ...p.params,
                            [name]: { ...entry, kind: e.target.value as ParamKind },
                          },
                        }))
                      }
                    >
                      <option value="string">str</option>
                      <option value="number">num</option>
                      <option value="boolean">bool</option>
                      <option value="json">json</option>
                    </select>
                    <input
                      className="mono w-[108px] bg-transparent text-[11.5px] outline-none"
                      style={{ color: "var(--ink)" }}
                      placeholder={entry.kind === "boolean" ? "true" : entry.kind === "number" ? "0" : "value"}
                      value={entry.raw}
                      onChange={(e) =>
                        updateTabState(activeTabId, (p) => ({
                          ...p,
                          params: {
                            ...p.params,
                            [name]: { ...entry, raw: e.target.value },
                          },
                        }))
                      }
                    />
                  </div>
                );
              })}
            </div>
          )}

          {!notebook.notebookMode && (
            <>
              <div className="min-h-0 flex-1 overflow-hidden rounded-b-[5px]">
                <SqlEditor
                  ref={editorRef}
                  value={sql}
                  issue={currentTabState.issue?.document === sql ? currentTabState.issue : null}
                  onChange={onSqlChange}
                  onRun={(forceAll) => void executeQuery("run", undefined, forceAll)}
                  onSelectionChange={setSelection}
                  catalog={catalog}
                />
              </div>
              <QueryError state={currentTabState} sql={sql} sandbox={sandbox} />
            </>
          )}
        </div>

        {notebook.notebookMode ? (
          <div className="mt-2 min-h-0 flex-1 overflow-y-auto pr-0.5">
            <NotebookCellsView
              cells={notebook.allNotebookCells}
              cellStates={notebook.cellStates}
              analyses={notebook.notebookAnalyses}
              focusCellId={notebook.focusCellId}
              catalog={catalog}
              sandbox={sandbox}
              modKey={modKey}
              notebookName={notebook.notebookName}
              notebookTitle={notebook.notebookTitle}
              serverNotebooks={notebook.serverNotebooks}
              notebooksEnabled={notebook.notebooksEnabled}
              versionDrifts={notebook.activeVersionDrifts}
              onChangeNotebookTitle={notebook.setNotebookTitle}
              onChangeNotebookName={notebook.setNotebookName}
              onSaveNotebook={() => void notebook.handleSaveNotebook()}
              onExportNotebookFile={notebook.handleExportNotebookFile}
              onImportNotebookFile={notebook.handleImportNotebookFile}
              onOpenServerNotebook={(name) => void notebook.handleOpenServerNotebook(name)}
              onDeleteServerNotebook={(name) => void notebook.handleDeleteServerNotebook(name)}
              onRefreshServerNotebooks={() => void notebook.refreshServerNotebooks()}
              onDismissVersionDrifts={notebook.dismissVersionDrifts}
              onChangeCellSql={notebook.handleChangeNotebookCellSql}
              onChangeCellName={notebook.handleChangeNotebookCellName}
              onRunCell={(id) => void notebook.runNotebookCell(id, false)}
              onRunCellWithUpstream={(id) => void notebook.runNotebookCell(id, true)}
              onCancelCell={notebook.handleCancelNotebookCell}
              onRunAllCells={() => void notebook.runAllNotebookCells()}
              onRunStaleCells={() => void notebook.runStaleNotebookCells()}
              onAddCell={notebook.handleAddCell}
              onMoveCell={notebook.handleMoveNotebookCell}
              onDeleteCell={notebook.handleDeleteNotebookCell}
              onExportCsv={(jobId, view, schema) => void handleExportJob(jobId, "csv", view, schema)}
              onToast={onToast}
            />
          </div>
        ) : (
          <>
            <div
              className={`split-handle ${draggingSplit ? "dragging" : ""}`}
              onMouseDown={() => setDraggingSplit(true)}
              onDoubleClick={() => setManualEditorPx(null)}
              title="Drag to resize editor and output (double-click to auto-fit)"
            />

            <SqlResultsPane
              dockTab={currentTabState.dockTab}
              onDockTabChange={(dockTab) => updateTabState(activeTabId, (p) => ({ ...p, dockTab }))}
              activeJob={activeJob}
              displayJob={displayJob}
              running={running}
              elapsedMs={elapsedMs}
              runError={currentTabState.runError}
              inlineIssueVisible={inlineIssueVisible}
              failedStatement={currentTabState.failedStatement}
              lastSucceeded={currentTabState.lastSucceeded}
              activeTabTitle={activeTab?.title}
              ranAtMs={currentTabState.ranAtMs}
              resultStale={resultStale}
              activeResultView={activeResultView}
              onResultViewChange={setActiveResultView}
              exportOpen={exportOpen}
              onToggleExport={() => setExportOpen((v) => !v)}
              onCloseExport={() => setExportOpen(false)}
              onExport={(fmt) => void handleExport(fmt)}
              onJumpToLine={(line) => editorRef.current?.jumpToLine(line)}
              onRunAllStatements={() => void executeQuery("run", undefined, true)}
              onApplyQuickTemplate={(tpl, runNow) => applySnippet(tpl, runNow)}
              localFiles={localFiles}
              sandbox={sandbox}
              onLoadAndRunSql={(nextSql) => {
                onSqlChange(nextSql);
                void executeQuery("run", nextSql);
              }}
              modKey={modKey}
              onToast={onToast}
            />

            {sandbox?.notebooks_enabled !== false && (
              <div className="add-cell-strip flex items-center gap-2">
                <button
                  id="btn-add-cell"
                  className="add-cell-btn"
                  disabled={!canEditNotebooks}
                  title={canEditNotebooks ? "Convert tab into a multi-cell notebook" : "Disabled in read-only mode"}
                  onClick={() => notebook.handleAddCell("sql")}
                >
                  <Plus size={12} />
                  Add cell
                </button>
                <button
                  id="btn-open-notebook"
                  className="add-cell-btn"
                  onClick={notebook.openNotebookMode}
                >
                  <FolderOpen size={12} />
                  Notebook
                  {notebook.notebooksEnabled && notebook.serverNotebooks.length > 0
                    ? ` (${notebook.serverNotebooks.length})`
                    : ""}
                </button>
              </div>
            )}
          </>
        )}
      </div>

      {/* Right Slide-Over Table Inspector (reusing TableSummaryPanel) */}
      {activeInspectedTable && (
        <>
          <div
            className={`split-handle-col ${draggingSummarySplit ? "dragging" : ""}`}
            onMouseDown={() => setDraggingSummarySplit(true)}
            onDoubleClick={() => setSummaryPanelWidth(480)}
            title="Drag to resize table inspector (double-click to reset)"
          />
          <TableSummaryPanel
            target={activeInspectedTable}
            workspace={workspace}
            authEpoch={authEpoch}
            widthPx={summaryPanelWidth}
            maxScanBytes={effectiveMaxScanBytes}
            readOnly={!canMutate}
            onQueryInEditor={(nextSql, label) => {
              onSqlChange(nextSql);
              onToast(label ? `Loaded query for ${label}` : "Loaded query in editor");
            }}
            onInsertColumn={(colName) => {
              editorRef.current?.insertAtCursor(quoteIdent(colName));
              onToast(`Inserted ${colName}`);
            }}
            onClose={() => setInspectedTable(null)}
            onToast={onToast}
          />
        </>
      )}
    </section>
  );
}
