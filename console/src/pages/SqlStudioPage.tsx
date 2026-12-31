import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError } from "../api";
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
import { makeEditorIssue } from "../lib/editorIssue";
import { downloadBlob, fmtMs, quoteSingleIdent, type SqlSnippet } from "../lib/format";
import { getConsoleCapabilities } from "../lib/posture";
import { pollUntilTerminal, RunGate } from "../lib/runGate";
import {
  extractNamedParams,
  extractTargetStatement,
  hasExecutableSql,
  hasUnterminatedBlockComment,
  isExplainStatement,
  isSessionStatement,
  parseByteSizeInput,
  parseParamValue,
  splitSqlStatements,
  type ParamKind,
} from "../lib/sql";
import {
  catalogHasRootSchema,
  invalidateTableSummaryCache,
  isImplicitDefaultSchema,
  relationPartsForSystemEntry,
  type TableSummaryTarget,
} from "../lib/tableSummary";
import { resolveUiFocus } from "../lib/uiFocus";
import type {
  CatalogView,
  FieldDto,
  JobRecord,
  ResultViewQuery,
  SandboxPosture,
  SqlLocation,
  StageExecutionMode,
  UiFocusTarget,
} from "../types";

export type { SqlDockTab, SqlWorksheetTab };

interface SqlStudioPageProps {
  tabs: SqlWorksheetTab[];
  activeTabId: string;
  onSelectTab: (id: string) => void;
  onAddTab: (initialSql?: string, title?: string) => void;
  onRenameTab: (id: string, nextTitle: string) => void;
  onDuplicateTab: (id: string) => void;
  onCloseTab: (id: string) => void;
  onSqlChange: (next: string) => void;
  onInspectQueryId: (queryId: string) => void;
  importedJob: JobRecord | null;
  importedDockTab: SqlDockTab | null;
  onClearImportedJob: () => void;
  catalog: CatalogView | null;
  jobs: JobRecord[];
  sandbox: SandboxPosture | null;
  uiFocus: UiFocusTarget | null;
  coordinatorId: string | null;
  onApplyInitialFocus: (sql: string, title: string) => void;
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
  catalog,
  jobs,
  sandbox,
  uiFocus,
  coordinatorId,
  onApplyInitialFocus,
  authEpoch,
  onToast,
  onNavigateJobs,
  onJobFinished,
}: SqlStudioPageProps) {
  const { canMutate } = getConsoleCapabilities(sandbox);
  const activeTab = tabs.find((t) => t.id === activeTabId) ?? tabs[0];
  const sql = activeTab?.sql ?? "";

  const editorRef = useRef<SqlEditorHandle | null>(null);
  const [selection, setSelection] = useState<{ from: number; to: number }>({ from: 0, to: 0 });

  // Collapsible left sidebar (Catalog / Saved / History)
  const [explorerOpen, setExplorerOpen] = useState(true);
  const [explorerTab, setExplorerTab] = useState<ExplorerTab>("catalog");
  const [explorerFilter, setExplorerFilter] = useState("");
  const [historyFilter, setHistoryFilter] = useState<"ALL" | "OK" | "ERR">("ALL");
  const [collapsedNs, setCollapsedNs] = useState<Record<string, boolean>>({});
  const [expandedTables, setExpandedTables] = useState<Record<string, boolean>>({});
  const [loadedColumnsByFq, setLoadedColumnsByFq] = useState<Record<string, FieldDto[]>>({});
  const [loadingColumnsByFq, setLoadingColumnsByFq] = useState<Record<string, boolean>>({});

  // Popovers & result view state
  const [templatesOpen, setTemplatesOpen] = useState(false);
  const [limitsOpen, setLimitsOpen] = useState(false);
  const [exportOpen, setExportOpen] = useState(false);
  const [activeResultView, setActiveResultView] = useState<ResultViewQuery | null>(null);
  const [savedQueries, setSavedQueries] = useState<SavedQueryItem[]>(readSavedQueries);

  // Splitters & Table Inspector state
  const [manualEditorPx, setManualEditorPx] = useState<number | null>(null);
  const [draggingSplit, setDraggingSplit] = useState(false);
  const splitContainerRef = useRef<HTMLDivElement | null>(null);
  const pageContainerRef = useRef<HTMLElement | null>(null);
  const [inspectedTable, setInspectedTable] = useState<TableSummaryTarget | null>(null);
  const appliedFocusSqlKeyRef = useRef<string | null>(null);
  const appliedFocusTableKeyRef = useRef<string | null>(null);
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
    setLoadedColumnsByFq({});
    setLoadingColumnsByFq({});
    invalidateTableSummaryCache();
  }, [authEpoch]);

  const handleColumnsLoaded = useCallback((fq: string, fields: FieldDto[]) => {
    if (fields.length === 0) return;
    setLoadedColumnsByFq((prev) => ({ ...prev, [fq]: fields }));
  }, []);

  const ensureTableColumns = useCallback(
    (item: TableSummaryTarget) => {
      if (item.fields.length > 0 || !item.catalogName || !item.tableName) return;
      if (loadedColumnsByFq[item.fq] || loadingColumnsByFq[item.fq]) return;
      const fq = item.fq;
      const catalogName = item.catalogName;
      const schemaName = item.schemaName ?? "default";
      const tableName = item.tableName;
      setLoadingColumnsByFq((prev) => ({ ...prev, [fq]: true }));
      void api
        .tableColumns(catalogName, schemaName, tableName)
        .then((cols) => {
          if (cols.length > 0) {
            setLoadedColumnsByFq((prev) => ({ ...prev, [fq]: cols }));
          }
        })
        .catch(() => {
          // Non-fatal: table drawer can still DESCRIBE on demand.
        })
        .finally(() => {
          setLoadingColumnsByFq((prev) => {
            if (!prev[fq]) return prev;
            const next = { ...prev };
            delete next[fq];
            return next;
          });
        });
    },
    [loadedColumnsByFq, loadingColumnsByFq],
  );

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

  const detectedParams = useMemo(() => extractNamedParams(sql), [sql]);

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

  const enrichedCatalog = useMemo<CatalogView | null>(() => {
    if (!catalog) return null;
    const hasLoaded = Object.keys(loadedColumnsByFq).length > 0;
    if (!hasLoaded) return catalog;
    return {
      ...catalog,
      tables: catalog.tables.map((t) => {
        const extra = loadedColumnsByFq[t.name];
        return extra && t.schema_fields.length === 0 ? { ...t, schema_fields: extra } : t;
      }),
    };
  }, [catalog, loadedColumnsByFq]);

  const catalogGroups = useMemo<CatalogGroup[]>(() => {
    const map = new Map<string, CatalogGroup>();
    const catMeta = new Map((catalog?.catalogs ?? []).map((c) => [c.catalog_name, c]));
    const populatedCatalogs = new Set<string>();

    if (catalog) {
      for (const t of catalog.tables) {
        populatedCatalogs.add(t.catalog_name);
        const catInfo = catMeta.get(t.catalog_name);
        const catType = catInfo?.catalog_type ?? (t.catalog_name === "memory" ? "memory" : "custom");
        const hasRootSchema = catalogHasRootSchema(catalog, t.catalog_name);
        const ns = isImplicitDefaultSchema(catType, t.schema_name, hasRootSchema)
          ? t.catalog_name
          : `${t.catalog_name}.${t.schema_name || "default"}`;
        const relationParts = relationPartsForSystemEntry(
          t.catalog_name,
          catType,
          t.schema_name,
          t.table_name,
          hasRootSchema,
          { tableType: t.table_type, format: t.format || t.kind },
        );
        const fields = t.schema_fields.length > 0 ? t.schema_fields : (loadedColumnsByFq[t.name] ?? []);
        let grp = map.get(ns);
        if (!grp) {
          grp = {
            ns,
            catalogName: t.catalog_name,
            catalogType: catType,
            readOnly: catInfo?.read_only,
            items: [],
          };
          map.set(ns, grp);
        }
        if (!grp.items.some((x) => x.fq === t.name)) {
          grp.items.push({
            name: t.table_name,
            fq: t.name,
            namespace: ns,
            catalogName: t.catalog_name,
            catalogType: catType,
            schemaName: t.schema_name,
            tableName: t.table_name,
            relationParts,
            tableType: t.table_type,
            format: t.format,
            kind: t.kind,
            readOnly: t.read_only,
            paths: [],
            partitionBy: [],
            fields,
          });
        }
      }

      for (const c of catalog.catalogs) {
        if (c.catalog_type === "memory" || populatedCatalogs.has(c.catalog_name)) continue;
        if (!map.has(c.catalog_name)) {
          map.set(c.catalog_name, {
            ns: c.catalog_name,
            catalogName: c.catalog_name,
            catalogType: c.catalog_type,
            readOnly: c.read_only,
            items: [],
          });
        }
      }
    }

    const q = explorerFilter.trim().toLowerCase();
    return Array.from(map.values())
      .map((grp) => ({
        ...grp,
        items: grp.items.filter(
          (it) =>
            !q ||
            it.fq.toLowerCase().includes(q) ||
            it.format?.toLowerCase().includes(q) ||
            it.fields.some((f) => f.name.toLowerCase().includes(q)),
        ),
      }))
      .filter((g) => (q ? g.items.length > 0 || g.ns.toLowerCase().includes(q) : g.items.length > 0 || g.catalogType !== "memory"));
  }, [catalog, explorerFilter, loadedColumnsByFq]);

  const activeInspectedTable = useMemo<TableSummaryTarget | null>(() => {
    if (!inspectedTable) return null;
    for (const grp of catalogGroups) {
      const fresh = grp.items.find((it) => it.fq === inspectedTable.fq);
      if (fresh) return fresh;
    }
    return inspectedTable;
  }, [inspectedTable, catalogGroups]);

  // Apply initial `goose ui [PATH]` focus once per coordinator process without overwriting user edits.
  useEffect(() => {
    if (!uiFocus) return;
    const focusKey = `${coordinatorId ?? "local"}::${uiFocus.label}::${uiFocus.sql ?? ""}`;
    const allItems = catalogGroups.flatMap((grp) => grp.items);
    const resolved = resolveUiFocus(uiFocus, allItems, catalog !== null);

    if (resolved.prefillSql && appliedFocusSqlKeyRef.current !== focusKey) {
      appliedFocusSqlKeyRef.current = focusKey;
      let alreadyApplied = false;
      try {
        alreadyApplied = window.localStorage.getItem("goose_console_applied_focus") === focusKey;
        if (!alreadyApplied) {
          window.localStorage.setItem("goose_console_applied_focus", focusKey);
        }
      } catch {
        // Storage is optional.
      }
      if (!alreadyApplied) {
        onApplyInitialFocus(resolved.prefillSql, resolved.tabTitle ?? uiFocus.label);
      }
    }

    if (resolved.targetTable && appliedFocusTableKeyRef.current !== focusKey) {
      appliedFocusTableKeyRef.current = focusKey;
      const target = resolved.targetTable;
      setCollapsedNs((prev) => (prev[target.namespace] ? { ...prev, [target.namespace]: false } : prev));
      setInspectedTable(target);
      ensureTableColumns(target);
    }
  }, [uiFocus, coordinatorId, catalog, catalogGroups, onApplyInitialFocus, ensureTableColumns]);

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
      if (!sqlOverride && mode === "run" && forceAll && hasUnterminatedBlockComment(docSnapshot)) {
        onToast("Unterminated block comment (/* ... */).", "err");
        return;
      }
      const spans = splitSqlStatements(docSnapshot);
      const runSequence =
        !sqlOverride && mode === "run" && forceAll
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
              return trimmed && hasExecutableSql(trimmed)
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

      let lastOk: SucceededStatementResult | null = null;

      try {
        // Each HTTP job has its own session. Replay only successful context
        // statements in this run, never earlier reads or writes.
        let session = "";
        for (const step of runSequence) {
          const explainPrefix =
            mode === "explain" && !isExplainStatement(step.sql) ? "EXPLAIN VERBOSE " : "";
          const prefix = session + explainPrefix;
          const querySql = prefix + step.sql;
          const prefixBytes = new TextEncoder().encode(prefix).length;
          const issueFor = (message: string, location?: SqlLocation | null) =>
            makeEditorIssue(docSnapshot, querySql, step.from, prefixBytes, message, location);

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

            if (isSessionStatement(step.sql)) {
              session += step.sql.endsWith(";") ? step.sql + "\n" : step.sql + ";\n";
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
      onToast("Nothing to save in active scratchpad.", "warn");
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

  function handleExportSqlFile() {
    const safeTitle = (activeTab?.title || "query")
      .toLowerCase()
      .replace(/[^a-z0-9._-]+/g, "-")
      .replace(/^-+|-+$/g, "") || "query";
    const filename = safeTitle.endsWith(".sql") ? safeTitle : `${safeTitle}.sql`;
    downloadBlob(new Blob([sql], { type: "application/sql;charset=utf-8" }), filename);
    onToast(`Exported ${filename}`);
  }

  function handleImportSqlFile(file: File) {
    file
      .text()
      .then((text) => {
        const title = file.name.replace(/\.(sql|txt)$/i, "") || file.name;
        onAddTab(text, title);
        onToast(`Imported ${file.name}`);
      })
      .catch((err) => {
        onToast(err instanceof Error ? err.message : "Failed to import SQL file", "err");
      });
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
  const extraChromePx = detectedParams.length > 0 ? 38 : 0;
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
      {/* Collapsible Left Sidebar: Catalog / Saved / History */}
      {explorerOpen && (
        <CatalogSidebar
          tab={explorerTab}
          onTabChange={setExplorerTab}
          filter={explorerFilter}
          onFilterChange={setExplorerFilter}
          catalogGroups={catalogGroups}
          collapsedNs={collapsedNs}
          onToggleNs={(ns) => setCollapsedNs((prev) => ({ ...prev, [ns]: !prev[ns] }))}
          expandedTables={expandedTables}
          loadingColumnsByFq={loadingColumnsByFq}
          onToggleTable={(item) => {
            const willExpand = !expandedTables[item.fq];
            setExpandedTables((prev) => ({ ...prev, [item.fq]: willExpand }));
            if (willExpand) ensureTableColumns(item);
          }}
          inspectedTableFq={activeInspectedTable?.fq ?? null}
          onInspectTable={setInspectedTable}
          onInsertAtCursor={(text, label) => {
            editorRef.current?.insertAtCursor(text);
            onToast(`Inserted ${label}`);
          }}
          onLoadSql={(nextSql) => onSqlChange(nextSql)}
          onRunSql={(nextSql) => void executeQuery("run", nextSql)}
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

      {/* Main Split SQL Scratchpad */}
      <div ref={splitContainerRef} className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <div className="nb-card nb-card-overflow shrink-0" style={{ height: editorCardHeightPx }}>
          <SqlToolbar
            tabs={tabs}
            activeTabId={activeTabId}
            onSelectTab={onSelectTab}
            onAddTab={() => onAddTab()}
            onRenameTab={onRenameTab}
            onDuplicateTab={onDuplicateTab}
            onCloseTab={onCloseTab}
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
            stageMode={currentTabState.stageMode}
            onStageModeChange={(mode: StageExecutionMode) =>
              updateTabState(activeTabId, (p) => ({ ...p, stageMode: mode }))
            }
            onSaveCurrentQuery={handleSaveCurrentQuery}
            onExportSqlFile={handleExportSqlFile}
            onImportSqlFile={handleImportSqlFile}
            hasProfile={Boolean(activeJob?.profile)}
            onInspectProfile={() => updateTabState(activeTabId, (p) => ({ ...p, dockTab: "profile" }))}
            onExplain={() => void executeQuery("explain")}
            onRunAsync={() => void executeQuery("async")}
            onRun={() => void executeQuery("run")}
            onCancel={() => void handleCancel()}
            running={running}
            modKey={modKey}
            onCloseMenus={closeWorkbenchMenus}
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

          <div className="min-h-0 flex-1 overflow-hidden rounded-b-[5px]">
            <SqlEditor
              ref={editorRef}
              value={sql}
              issue={currentTabState.issue?.document === sql ? currentTabState.issue : null}
              onChange={onSqlChange}
              onRun={(forceAll) => void executeQuery("run", undefined, forceAll)}
              onSelectionChange={setSelection}
              catalog={enrichedCatalog}
            />
          </div>
          <QueryError state={currentTabState} sql={sql} sandbox={sandbox} />
        </div>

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
          sandbox={sandbox}
          modKey={modKey}
          onToast={onToast}
        />
      </div>

      {/* Right Slide-Over Table Inspector */}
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
            workspace=""
            authEpoch={authEpoch}
            widthPx={summaryPanelWidth}
            maxScanBytes={effectiveMaxScanBytes}
            readOnly={!canMutate}
            onColumnsLoaded={handleColumnsLoaded}
            onQueryInEditor={(nextSql, label) => {
              onSqlChange(nextSql);
              onToast(label ? `Loaded query for ${label}` : "Loaded query in editor");
            }}
            onInsertColumn={(colName) => {
              editorRef.current?.insertAtCursor(quoteSingleIdent(colName));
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
