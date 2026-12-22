import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api, ApiError } from "../../api";
import { makeEditorIssue } from "../../lib/editorIssue";
import { downloadBlob, isTerminalJobState } from "../../lib/format";
import {
  analyzeNotebook,
  buildCellInputs,
  collectWorkspaceTableNames,
  defaultCellState,
  executionPlanForCell,
  executionPlanForStaleCells,
  isSqlCell,
  NotebookRuns,
  notebookFailure,
  normalizeNotebookFilename,
  parseNotebookSql,
  readNotebookRunRecord,
  serializeNotebookSql,
  writeNotebookRunRecord,
  type NotebookCell,
  type NotebookCellKind,
  type NotebookCellState,
} from "../../lib/notebook";
import type {
  CatalogView,
  NotebookListResponse,
  SandboxPosture,
  SourceVersionDriftDto,
  SourceVersionDto,
  StageExecutionMode,
  WorkspacePlan,
} from "../../types";
import {
  readTabExtraCells,
  readTabNotebookMeta,
  TAB_CELLS_KEY,
  TAB_NOTEBOOK_META_KEY,
  type TabExecutionState,
  type TabNotebookMeta,
} from "./types";

interface UseSqlNotebookArgs {
  activeTabId: string;
  activeTabTitle: string;
  sql: string;
  workspace: string;
  stageMode: StageExecutionMode;
  currentTabState: TabExecutionState;
  catalog: CatalogView | null;
  wsPlan: WorkspacePlan | null;
  sandbox: SandboxPosture | null;
  authEpoch: number;
  canOverrideWorkspace: boolean;
  canEditNotebooks: boolean;
  onSqlChange: (next: string) => void;
  onWorkspaceChange: (next: string) => void;
  onRenameTab: (id: string, nextTitle: string) => void;
  onJobFinished: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function useSqlNotebook({
  activeTabId,
  activeTabTitle,
  sql,
  workspace,
  stageMode,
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
}: UseSqlNotebookArgs) {
  const [tabExtraCells, setTabExtraCells] = useState<Record<string, NotebookCell[]>>(readTabExtraCells);
  const [tabNotebookMeta, setTabNotebookMeta] = useState<Record<string, TabNotebookMeta>>(readTabNotebookMeta);
  const [cellStates, setCellStates] = useState<Record<string, NotebookCellState>>({});
  const cellStatesRef = useRef<Record<string, NotebookCellState>>({});
  cellStatesRef.current = cellStates;
  const [focusCellId, setFocusCellId] = useState<string | null>(null);
  const cellAbortsRef = useRef<Record<string, AbortController>>({});
  const cellSeqRef = useRef(1);
  const runs = useRef(new NotebookRuns()).current;
  useEffect(() => () => runs.clear(), [runs]);
  const executionContext = JSON.stringify([workspace.trim(), wsPlan?.catalog, authEpoch]);
  const [notebookList, setNotebookList] = useState<NotebookListResponse | null>(null);
  const [versionDriftsByTab, setVersionDriftsByTab] = useState<Record<string, SourceVersionDriftDto[]>>({});

  const notebooksEnabled = sandbox?.notebooks_enabled ?? notebookList?.enabled;
  const serverNotebooks = notebookList?.notebooks ?? [];

  useEffect(() => {
    try {
      window.localStorage.setItem(TAB_CELLS_KEY, JSON.stringify(tabExtraCells));
    } catch {
      // Ignore.
    }
  }, [tabExtraCells]);

  useEffect(() => {
    try {
      window.localStorage.setItem(TAB_NOTEBOOK_META_KEY, JSON.stringify(tabNotebookMeta));
    } catch {
      // Ignore.
    }
  }, [tabNotebookMeta]);

  const refreshServerNotebooks = useCallback(async () => {
    try {
      setNotebookList(await api.listNotebooks());
    } catch {
      // Ignore transient errors when server notebooks are unavailable.
    }
  }, []);

  useEffect(() => {
    if (sandbox?.notebooks_enabled === true) void refreshServerNotebooks();
  }, [authEpoch, sandbox?.notebooks_enabled, refreshServerNotebooks]);

  const extraCells = tabExtraCells[activeTabId] ?? [];
  const activeNbMeta = tabNotebookMeta[activeTabId] ?? {};
  const notebookMode = extraCells.length > 0 || Boolean(activeNbMeta.forceNotebook);
  const allNotebookCells: NotebookCell[] = useMemo(
    () =>
      notebookMode
        ? [{ id: `${activeTabId}:cell-0`, kind: "sql", name: activeNbMeta.firstCellName, sql }, ...extraCells]
        : [],
    [notebookMode, activeTabId, activeNbMeta.firstCellName, sql, extraCells],
  );
  const existingTableNames = useMemo(
    () => collectWorkspaceTableNames(catalog, wsPlan),
    [catalog, wsPlan],
  );
  const notebookAnalyses = useMemo(
    () => analyzeNotebook(allNotebookCells, cellStates, existingTableNames, executionContext),
    [allNotebookCells, cellStates, existingTableNames, executionContext],
  );
  const notebookTitle = activeNbMeta.title ?? activeTabTitle;
  const notebookName = activeNbMeta.filename ?? normalizeNotebookFilename(activeTabTitle);
  const activeVersionDrifts = versionDriftsByTab[activeTabId] ?? [];

  const updateNotebookMeta = useCallback((tabId: string, patch: Partial<TabNotebookMeta>) => {
    setTabNotebookMeta((prev) => ({
      ...prev,
      [tabId]: { ...(prev[tabId] ?? {}), ...patch },
    }));
  }, []);

  const updateCellState = useCallback(
    (cellId: string, updater: (prev: NotebookCellState) => NotebookCellState) => {
      setCellStates((prev) => {
        const next = {
          ...prev,
          [cellId]: updater(prev[cellId] ?? defaultCellState()),
        };
        cellStatesRef.current = next;
        return next;
      });
    },
    [],
  );

  function handleAddCell(kind: NotebookCellKind = "sql") {
    const newId = `${activeTabId}:cell-${Date.now()}-${cellSeqRef.current++}`;
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: [...(prev[activeTabId] ?? []), { id: newId, kind, sql: "" }],
    }));
    if (!notebookMode && (currentTabState.activeJob || currentTabState.runError)) {
      const firstId = `${activeTabId}:cell-0`;
      setCellStates((prev) => {
        const next = {
          ...prev,
          [firstId]: {
            running: false,
            job: currentTabState.activeJob,
            runError: currentTabState.runError,
            runErrorCode: currentTabState.runErrorCode,
            issue: currentTabState.issue,
            executedSql: currentTabState.executedSql,
            ranAtMs: currentTabState.ranAtMs,
            usedUpstreamJobs: {},
          },
        };
        cellStatesRef.current = next;
        return next;
      });
    }
    setFocusCellId(newId);
  }

  function handleChangeNotebookCellSql(cellId: string, nextSql: string) {
    if (cellId === `${activeTabId}:cell-0`) {
      onSqlChange(nextSql);
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).map((c) => (c.id === cellId ? { ...c, sql: nextSql } : c)),
    }));
  }

  function handleChangeNotebookCellName(cellId: string, nextName: string) {
    if (cellId === `${activeTabId}:cell-0`) {
      updateNotebookMeta(activeTabId, { firstCellName: nextName });
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).map((c) => (c.id === cellId ? { ...c, name: nextName } : c)),
    }));
  }

  function handleDeleteNotebookCell(cellId: string) {
    cellAbortsRef.current[cellId]?.abort();
    delete cellAbortsRef.current[cellId];
    if (cellId === `${activeTabId}:cell-0`) {
      const [promoted, ...rest] = extraCells;
      if (promoted) {
        onSqlChange(promoted.sql);
        updateNotebookMeta(activeTabId, { firstCellName: promoted.name });
        setTabExtraCells((prev) => ({ ...prev, [activeTabId]: rest }));
      }
      return;
    }
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: (prev[activeTabId] ?? []).filter((c) => c.id !== cellId),
    }));
  }

  function handleMoveNotebookCell(cellId: string, delta: -1 | 1) {
    const list = allNotebookCells.map((c) => ({ ...c }));
    const idx = list.findIndex((c) => c.id === cellId);
    const target = idx + delta;
    if (idx < 0 || target < 0 || target >= list.length) return;
    [list[idx], list[target]] = [list[target], list[idx]];
    onSqlChange(list[0].sql);
    updateNotebookMeta(activeTabId, { firstCellName: list[0].name });
    setTabExtraCells((prev) => ({
      ...prev,
      [activeTabId]: list.slice(1).map((c, i) => ({
        ...c,
        id: c.id === `${activeTabId}:cell-0` ? `${activeTabId}:cell-${Date.now()}-${i}` : c.id,
      })),
    }));
  }

  const runCellSequence = useCallback(
    async (indices: number[], clearDriftOnComplete = false) => {
      const liveStates: Record<string, NotebookCellState> = { ...cellStatesRef.current };
      const generation = runs.generation(activeTabId);

      for (const idx of indices) {
        if (generation.aborted) return;
        const targetCell = allNotebookCells[idx];
        if (!targetCell || !isSqlCell(targetCell)) continue;
        const cellSql = targetCell.sql ?? "";
        const trimmed = cellSql.trim();
        if (!trimmed) {
          if (indices.length === 1) {
            onToast("Enter a SQL statement first.", "warn");
          }
          continue;
        }
        const liveAnalyses = analyzeNotebook(allNotebookCells, liveStates, existingTableNames, executionContext);
        const info = liveAnalyses[idx];
        if (info.nameError) {
          onToast(info.nameError, "err");
          return;
        }
        if (info.forwardRefs.length > 0) {
          onToast(`Cell ${idx + 1} references later cell(s): ${info.forwardRefs.join(", ")}`, "err");
          return;
        }
        const { inputs, usedUpstreamJobs, missingUpstream } = buildCellInputs(
          idx,
          allNotebookCells,
          liveAnalyses,
          liveStates,
        );
        if (missingUpstream.length > 0) {
          const msg = `Upstream cell(s) must run first: ${missingUpstream.join(", ")}`;
          updateCellState(targetCell.id, (p) => ({
            ...p,
            running: false,
            runError: msg,
            runErrorCode: "MISSING_UPSTREAM",
          }));
          onToast(msg, "warn");
          return;
        }

        cellAbortsRef.current[targetCell.id]?.abort();
        const ctrl = new AbortController();
        cellAbortsRef.current[targetCell.id] = ctrl;
        const signal = AbortSignal.any([generation, ctrl.signal]);
        updateCellState(targetCell.id, () => ({ ...defaultCellState(), running: true }));
        const wsTrim = workspace.trim();
        const startOffset = cellSql.indexOf(trimmed);
        let cancel: (() => void) | undefined;
        try {
          const submitted = await api.submitJob(
            {
              sql: trimmed,
              workspace: wsTrim ? wsTrim : undefined,
              wait_ms: 0,
              stage_execution_mode: stageMode !== "auto" ? stageMode : undefined,
              inputs: Object.keys(inputs).length > 0 ? inputs : undefined,
            },
            signal,
          );
          if (!isTerminalJobState(submitted.state)) {
            cancel = () => void api.cancelJob(submitted.job_id).catch(() => {});
            if (signal.aborted) cancel();
            else {
              signal.addEventListener("abort", cancel, { once: true });
              updateCellState(targetCell.id, (p) => ({ ...p, job: submitted }));
            }
          }
          let job = submitted;
          while (!signal.aborted && !isTerminalJobState(job.state)) {
            job = await api.pollJob(job.job_id, 1000, signal);
          }
          if (signal.aborted) return;
          const failure = notebookFailure(job);
          if (failure) {
            const errMsg = failure.message;
            const failedState: NotebookCellState = {
              executionContext,
              running: false,
              job,
              runError: errMsg,
              runErrorCode: failure.code,
              issue: makeEditorIssue(cellSql, trimmed, startOffset, 0, errMsg, job.sql_location),
              executedSql: cellSql,
              ranAtMs: Date.now(),
              usedUpstreamJobs,
            };
            liveStates[targetCell.id] = failedState;
            updateCellState(targetCell.id, () => failedState);
            onJobFinished();
            return;
          }
          const okState: NotebookCellState = {
            executionContext,
            running: false,
            job,
            runError: null,
            runErrorCode: null,
            issue: null,
            executedSql: cellSql,
            ranAtMs: Date.now(),
            usedUpstreamJobs,
          };
          liveStates[targetCell.id] = okState;
          updateCellState(targetCell.id, () => okState);
          onJobFinished();
        } catch (err) {
          if (signal.aborted) return;
          const msg = err instanceof Error ? err.message : String(err);
          const errCode = err instanceof ApiError ? err.code ?? (err.status === 410 ? "EXPIRED" : null) : null;
          const errState: NotebookCellState = {
            executionContext,
            running: false,
            job: null,
            runError: msg,
            runErrorCode: errCode,
            issue: makeEditorIssue(cellSql, trimmed, startOffset, 0, msg, err instanceof ApiError ? err.location : null),
            executedSql: cellSql,
            ranAtMs: Date.now(),
            usedUpstreamJobs,
          };
          liveStates[targetCell.id] = errState;
          updateCellState(targetCell.id, () => errState);
          return;
        } finally {
          if (cancel) signal.removeEventListener("abort", cancel);
          if (cellAbortsRef.current[targetCell.id] === ctrl) delete cellAbortsRef.current[targetCell.id];
        }
      }

      if (generation.aborted) return;
      const allLatestVersions: SourceVersionDto[] = [];
      for (const c of allNotebookCells) {
        if (liveStates[c.id]?.executionContext !== executionContext) continue;
        const sv = liveStates[c.id]?.job?.source_versions;
        if (sv && sv.length > 0) allLatestVersions.push(...sv);
      }
      if (allLatestVersions.length > 0) {
        writeNotebookRunRecord(normalizeNotebookFilename(notebookName), allLatestVersions);
      }
      if (clearDriftOnComplete) {
        setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] }));
      }
    },
    [
      activeTabId,
      allNotebookCells,
      existingTableNames,
      executionContext,
      runs,
      notebookName,
      onJobFinished,
      onToast,
      stageMode,
      updateCellState,
      workspace,
    ],
  );

  const runNotebookCell = useCallback(
    async (cellId: string, includeStaleUpstream = false) => {
      const idx = allNotebookCells.findIndex((c) => c.id === cellId);
      if (idx < 0) return;
      const plan = executionPlanForCell(idx, notebookAnalyses, cellStatesRef.current, includeStaleUpstream);
      await runCellSequence(plan, false);
    },
    [allNotebookCells, notebookAnalyses, runCellSequence],
  );

  async function runAllNotebookCells() {
    const indices = allNotebookCells
      .map((c, idx) => (isSqlCell(c) && c.sql.trim() ? idx : -1))
      .filter((idx) => idx >= 0);
    await runCellSequence(indices, true);
  }

  async function runStaleNotebookCells() {
    const indices = executionPlanForStaleCells(allNotebookCells, notebookAnalyses, cellStatesRef.current);
    if (indices.length === 0) {
      onToast("All cells are up to date.", "ok");
      return;
    }
    await runCellSequence(indices, false);
  }

  async function handleSaveNotebook() {
    if (!canEditNotebooks || !notebooksEnabled) return;
    const filename = normalizeNotebookFilename(notebookName);
    updateNotebookMeta(activeTabId, { filename, title: notebookTitle, forceNotebook: true });
    const content = serializeNotebookSql({
      title: notebookTitle,
      workspace,
      cells: allNotebookCells,
    });
    try {
      await api.saveNotebook(filename, content);
      await refreshServerNotebooks();
      onToast(`Saved ${filename} to Workspace notebooks/`, "ok");
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Failed to save notebook", "err");
    }
  }

  function handleExportNotebookFile() {
    const filename = normalizeNotebookFilename(notebookName);
    const content = serializeNotebookSql({
      title: notebookTitle,
      workspace,
      cells: allNotebookCells,
    });
    downloadBlob(new Blob([content], { type: "text/plain;charset=utf-8" }), filename);
    onToast(`Exported ${filename}`, "ok");
  }

  const loadParsedNotebook = useCallback(
    async (filename: string, rawText: string) => {
      const parsed = parseNotebookSql(rawText, activeTabId);
      runs.invalidate(activeTabId);
      const generation = runs.generation(activeTabId);
      const first = parsed.cells[0];
      const rest = parsed.cells.slice(1);
      onSqlChange(first?.sql ?? "");
      const notebookWorkspace = canOverrideWorkspace ? parsed.workspace : undefined;
      if (notebookWorkspace !== undefined) onWorkspaceChange(notebookWorkspace);
      if (parsed.title) {
        onRenameTab(activeTabId, parsed.title);
      }
      updateNotebookMeta(activeTabId, {
        firstCellName: first?.name,
        title: parsed.title ?? filename.replace(/\.goose\.sql$/i, ""),
        filename,
        forceNotebook: true,
      });
      setTabExtraCells((prev) => ({ ...prev, [activeTabId]: rest }));
      setCellStates((prev) => {
        const next = { ...prev };
        for (const k of Object.keys(next)) {
          if (k.startsWith(`${activeTabId}:`)) delete next[k];
        }
        cellStatesRef.current = next;
        return next;
      });
      setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] }));

      const prior = readNotebookRunRecord(normalizeNotebookFilename(filename));
      if (prior && prior.sourceVersions.length > 0) {
        try {
          const check = await api.checkNotebookVersions({
            workspace: notebookWorkspace?.trim() || undefined,
            versions: prior.sourceVersions,
          });
          if (!generation.aborted && check.changed && check.changed.length > 0) {
            setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: check.changed }));
          }
        } catch {
          // Ignore version probe errors if workspace/sources are temporarily unreachable.
        }
      }
    },
    [activeTabId, runs, canOverrideWorkspace, onRenameTab, onSqlChange, onWorkspaceChange, updateNotebookMeta],
  );

  async function handleOpenServerNotebook(name: string) {
    try {
      const generation = runs.generation(activeTabId);
      const res = await api.getNotebook(name);
      if (generation.aborted) return;
      await loadParsedNotebook(res.name, res.content);
      onToast(`Opened ${res.name}`, "ok");
    } catch (err) {
      onToast(err instanceof Error ? err.message : `Failed to open ${name}`, "err");
    }
  }

  async function handleDeleteServerNotebook(name: string) {
    if (!canEditNotebooks || !notebooksEnabled) return;
    try {
      await api.deleteNotebook(name);
      await refreshServerNotebooks();
      onToast(`Deleted ${name}`, "ok");
    } catch (err) {
      onToast(err instanceof Error ? err.message : `Failed to delete ${name}`, "err");
    }
  }

  function handleImportNotebookFile(file: File) {
    const reader = new FileReader();
    const generation = runs.generation(activeTabId);
    reader.onload = () => {
      if (generation.aborted) return;
      const text = typeof reader.result === "string" ? reader.result : "";
      void loadParsedNotebook(normalizeNotebookFilename(file.name), text).then(() => {
        onToast(`Imported ${file.name}`, "ok");
      });
    };
    reader.readAsText(file);
  }

  function handleCancelNotebookCell(cellId: string) {
    cellAbortsRef.current[cellId]?.abort();
    updateCellState(cellId, (p) => p.running
      ? { ...defaultCellState(), runError: "Query cancelled.", runErrorCode: "CANCELLED" } : p);
  }

  return {
    notebookMode,
    closeNotebook: (tabId: string) => runs.invalidate(tabId),
    allNotebookCells,
    cellStates,
    notebookAnalyses,
    focusCellId,
    notebookTitle,
    notebookName,
    notebooksEnabled,
    serverNotebooks,
    activeVersionDrifts,
    openNotebookMode: () => updateNotebookMeta(activeTabId, { forceNotebook: true }),
    setNotebookTitle: (title: string) => updateNotebookMeta(activeTabId, { title }),
    setNotebookName: (filename: string) => updateNotebookMeta(activeTabId, { filename }),
    dismissVersionDrifts: () => setVersionDriftsByTab((prev) => ({ ...prev, [activeTabId]: [] })),
    refreshServerNotebooks,
    handleAddCell,
    handleChangeNotebookCellSql,
    handleChangeNotebookCellName,
    handleDeleteNotebookCell,
    handleMoveNotebookCell,
    runNotebookCell,
    runAllNotebookCells,
    runStaleNotebookCells,
    handleSaveNotebook,
    handleExportNotebookFile,
    handleOpenServerNotebook,
    handleDeleteServerNotebook,
    handleImportNotebookFile,
    handleCancelNotebookCell,
  };
}
