import {
  AlertTriangle,
  ArrowDown,
  ArrowUp,
  Download,
  FileCode2,
  FileText,
  FolderOpen,
  Play,
  Plus,
  RefreshCw,
  Save,
  Square,
  Trash2,
  Upload,
} from "lucide-react";
import { useMemo, useRef, useState } from "react";
import { fmtBytes, fmtMs, fmtNum, statePillTone } from "../lib/format";
import {
  buildCellCatalog,
  defaultCellState,
  isSqlCell,
  type CellAnalysis,
  type NotebookCell,
  type NotebookCellKind,
  type NotebookCellState,
} from "../lib/notebook";
import { getConsoleCapabilities } from "../lib/posture";
import type {
  CatalogView,
  FieldDto,
  NotebookMetaDto,
  ResultViewQuery,
  SandboxPosture,
  SourceVersionDriftDto,
} from "../types";
import { QueryError } from "./QueryError";
import { ResultGrid } from "./ResultGrid";
import { SqlEditor, type SqlEditorHandle } from "./SqlEditor";

export { defaultCellState, type NotebookCell, type NotebookCellKind, type NotebookCellState };

function MarkdownPreview({ text }: { text: string }) {
  const blocks = useMemo(() => text.split(/\n{2,}/).filter((b) => b.trim().length > 0), [text]);
  if (blocks.length === 0) {
    return (
      <p className="text-[12px] italic" style={{ color: "var(--ink-3)" }}>
        Empty markdown note — click Edit to write findings or assumptions.
      </p>
    );
  }
  const renderInline = (line: string) => {
    const parts = line.split(/(`[^`]+`)/g);
    return parts.map((p, idx) =>
      p.startsWith("`") && p.endsWith("`") && p.length > 2 ? (
        <code key={idx} className="nb-md-code">
          {p.slice(1, -1)}
        </code>
      ) : (
        <span key={idx}>{p}</span>
      ),
    );
  };
  return (
    <div className="nb-md-body">
      {blocks.map((block, bIdx) => {
        const lines = block.split("\n");
        if (lines.length === 1 && lines[0].startsWith("### ")) {
          return <h4 key={bIdx}>{renderInline(lines[0].slice(4))}</h4>;
        }
        if (lines.length === 1 && lines[0].startsWith("## ")) {
          return <h3 key={bIdx}>{renderInline(lines[0].slice(3))}</h3>;
        }
        if (lines.length === 1 && lines[0].startsWith("# ")) {
          return <h2 key={bIdx}>{renderInline(lines[0].slice(2))}</h2>;
        }
        if (lines.every((l) => /^\s*[-*]\s+/.test(l))) {
          return (
            <ul key={bIdx}>
              {lines.map((l, li) => (
                <li key={li}>{renderInline(l.replace(/^\s*[-*]\s+/, ""))}</li>
              ))}
            </ul>
          );
        }
        return (
          <p key={bIdx}>
            {lines.map((l, li) => (
              <span key={li}>
                {li > 0 && <br />}
                {renderInline(l)}
              </span>
            ))}
          </p>
        );
      })}
    </div>
  );
}

export function staleLabel(reasons: string[]): string {
  const messages = reasons.map((reason) =>
    reason
      .replace(/^(.+) 未运行或已失败$/, "$1 has no successful run")
      .replace(/^上游 (.+) 已修改或过期$/, "$1 changed or is stale")
      .replace(/^上游 (.+) 已产出新结果 (.+)$/, "$1 has new results $2")
      .replace(/^新增上游引用 (.+)$/, "New dependency on $1"),
  );
  return `Stale: ${messages.join("; ")}`;
}

function NotebookCellItem({
  cell,
  index,
  total,
  state,
  analysis,
  allCells,
  allStates,
  catalog,
  sandbox,
  autoFocus,
  modKey,
  onChangeSql,
  onChangeName,
  onRun,
  onRunWithUpstream,
  onCancel,
  onMove,
  onDelete,
  onExportCsv,
  onToast,
}: {
  cell: NotebookCell;
  index: number;
  total: number;
  state: NotebookCellState;
  analysis: CellAnalysis;
  allCells: NotebookCell[];
  allStates: Record<string, NotebookCellState>;
  catalog: CatalogView | null;
  sandbox: SandboxPosture | null;
  autoFocus: boolean;
  modKey: string;
  onChangeSql: (next: string) => void;
  onChangeName: (nextName: string) => void;
  onRun: () => void;
  onRunWithUpstream: () => void;
  onCancel: () => void;
  onMove: (delta: -1 | 1) => void;
  onDelete: () => void;
  onExportCsv: (jobId: string, view?: ResultViewQuery | null, schema?: FieldDto[]) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}) {
  const editorRef = useRef<SqlEditorHandle | null>(null);
  const [editingMd, setEditingMd] = useState(!cell.sql.trim());
  const [cellResultView, setCellResultView] = useState<ResultViewQuery | null>(null);
  const isSql = isSqlCell(cell);

  const cellCatalog = useMemo(
    () => (isSql ? buildCellCatalog(catalog, index, allCells, allStates) : catalog),
    [isSql, catalog, index, allCells, allStates],
  );

  const lines = Math.max(3, Math.min(14, cell.sql.split("\n").length + (state.issue ? 2 : 1)));
  const editorHeight = Math.max(76, lines * 22 + 20);
  const succeeded = state.job?.state.toUpperCase() === "SUCCEEDED" && !state.running;
  const maxRows = sandbox?.max_cell_input_rows ?? 1_000_000;
  const maxBytes = sandbox?.max_cell_input_bytes ?? 128 * 1024 * 1024;
  const resultBytes = state.job?.result?.total_bytes ?? 0;
  const exceedsReuseCap =
    succeeded &&
    state.job !== null &&
    (state.job.total_rows > maxRows || resultBytes > maxBytes);
  const hasBlockingError = Boolean(analysis.nameError || analysis.forwardRefs.length > 0);
  const staleTooltip = analysis.upstreamStaleReasons.length
    ? staleLabel(analysis.upstreamStaleReasons)
    : analysis.ownStale
      ? "SQL edited since last run"
      : undefined;

  if (!isSql) {
    return (
      <article className="nb-card notebook-cell notebook-cell-md" data-cell-index={index + 1}>
        <div className="notebook-cell-head">
          <div className="flex items-center gap-2">
            <span className="notebook-cell-label flex items-center gap-1">
              <FileText size={11} />
              Note
            </span>
          </div>
          <div className="flex items-center gap-1">
            <button
              className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
              onClick={() => setEditingMd((v) => !v)}
            >
              {editingMd ? "Preview" : "Edit"}
            </button>
            {index > 0 && (
              <button className="icon-btn !h-6 !w-6" title="Move cell up" onClick={() => onMove(-1)}>
                <ArrowUp size={12} />
              </button>
            )}
            {index < total - 1 && (
              <button className="icon-btn !h-6 !w-6" title="Move cell down" onClick={() => onMove(1)}>
                <ArrowDown size={12} />
              </button>
            )}
            {total > 1 && (
              <button className="icon-btn !h-6 !w-6" title="Delete cell" onClick={onDelete}>
                <Trash2 size={12} />
              </button>
            )}
          </div>
        </div>
        <div className="p-3">
          {editingMd ? (
            <textarea
              className="nb-md-textarea"
              rows={Math.max(3, Math.min(10, cell.sql.split("\n").length + 1))}
              placeholder="Write markdown notes, assumptions, or conclusions..."
              value={cell.sql}
              onChange={(e) => onChangeSql(e.target.value)}
            />
          ) : (
            <MarkdownPreview text={cell.sql} />
          )}
        </div>
      </article>
    );
  }

  return (
    <article
      className={`nb-card notebook-cell ${analysis.stale ? "notebook-cell-stale" : ""}`}
      data-cell-index={index + 1}
      data-cell-alias={analysis.customName ?? analysis.positionalAlias}
    >
      <div className="notebook-cell-head">
        <div className="flex min-w-0 flex-wrap items-center gap-1.5">
          <span className="notebook-cell-label font-mono">{analysis.positionalAlias}</span>
          <input
            type="text"
            className={`notebook-cell-name-input ${analysis.nameError ? "is-invalid" : ""}`}
            aria-label={`Name for ${analysis.positionalAlias}`}
            placeholder="name (optional)"
            value={cell.name ?? ""}
            onChange={(e) => onChangeName(e.target.value)}
          />
          {analysis.upstreamRefs.map((ref) => {
            const upJob = allStates[ref.upstreamCellId]?.job;
            const reused = upJob && upJob.state.toUpperCase() === "SUCCEEDED";
            return (
              <span
                key={`${ref.upstreamCellId}:${ref.alias}`}
                className="notebook-dep-chip"
                title={
                  reused
                    ? `Reuses materialized result from job #${upJob.job_id} (${fmtNum(upJob.total_rows)} rows)`
                    : `Depends on ${ref.alias} (not run yet)`
                }
              >
                ← {ref.alias}
                {reused ? ` #${upJob.job_id}` : " (unrun)"}
              </span>
            );
          })}
          {analysis.stale && (
            <span className="pill warn !text-[10px]" title={staleTooltip}>
              Stale
            </span>
          )}
          {exceedsReuseCap && (
            <span
              className="pill warn !text-[10px]"
              title={`Result (${fmtNum(state.job!.total_rows)} rows, ${fmtBytes(resultBytes)}) exceeds downstream reuse limit (${fmtNum(maxRows)} rows / ${fmtBytes(maxBytes)}).`}
            >
              Over reuse limit
            </span>
          )}
        </div>
        <div className="flex shrink-0 items-center gap-1">
          {index > 0 && (
            <button className="icon-btn !h-6 !w-6" title="Move cell up" onClick={() => onMove(-1)}>
              <ArrowUp size={12} />
            </button>
          )}
          {index < total - 1 && (
            <button className="icon-btn !h-6 !w-6" title="Move cell down" onClick={() => onMove(1)}>
              <ArrowDown size={12} />
            </button>
          )}
          {total > 1 && (
            <button className="icon-btn !h-6 !w-6" title="Delete cell" onClick={onDelete}>
              <Trash2 size={12} />
            </button>
          )}
          {state.running ? (
            <button className="nb-btn nb-btn-danger nb-btn-sm" onClick={onCancel}>
              <Square size={10} fill="currentColor" />
              Cancel
            </button>
          ) : (
            <>
              {analysis.needsUpstreamRun && !hasBlockingError && (
                <button
                  className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                  title="Run stale/unrun upstream cells first, then this cell"
                  onClick={onRunWithUpstream}
                >
                  <RefreshCw size={10} />
                  Run w/ upstream
                </button>
              )}
              <button
                className="nb-btn nb-btn-run nb-btn-sm"
                disabled={hasBlockingError}
                title={`Run ${analysis.customName ?? analysis.positionalAlias} (${modKey}+Enter)`}
                onClick={onRun}
              >
                <Play size={10} fill="currentColor" />
                Run
              </button>
            </>
          )}
        </div>
      </div>

      {analysis.nameError && (
        <div className="notebook-cell-alert err" role="alert">
          <AlertTriangle size={12} />
          <span>{analysis.nameError}</span>
        </div>
      )}

      {analysis.forwardRefs.length > 0 && (
        <div className="notebook-cell-alert err" role="alert">
          <AlertTriangle size={12} />
          <span>
            Cells can only reference earlier cells (top-down order): move{" "}
            <code>{analysis.forwardRefs.join(", ")}</code> above {analysis.positionalAlias}.
          </span>
        </div>
      )}

      {analysis.stale && analysis.upstreamStaleReasons.length > 0 && !hasBlockingError && (
        <div className="notebook-cell-alert warn">
          <RefreshCw size={12} />
          <span>{staleTooltip}</span>
          <button
            className="soft-btn soft-btn-outlined !ml-auto !h-5 !px-2 !text-[11px]"
            onClick={onRunWithUpstream}
          >
            Run with upstream
          </button>
        </div>
      )}

      <div style={{ height: editorHeight }} className="overflow-hidden">
        <SqlEditor
          ref={editorRef}
          id={`sql-cell-${index + 1}`}
          autoFocus={autoFocus}
          value={cell.sql}
          issue={state.issue?.document === cell.sql ? state.issue : null}
          onChange={onChangeSql}
          onRun={hasBlockingError ? () => {} : analysis.needsUpstreamRun ? onRunWithUpstream : onRun}
          catalog={cellCatalog}
        />
      </div>

      <QueryError state={state} sql={cell.sql} sandbox={sandbox} onRetry={onRunWithUpstream} />

      {state.running && (
        <div className="notebook-cell-status">
          <span className="pill info">Running…</span>
        </div>
      )}

      {!state.running && state.job && state.job.state.toUpperCase() !== "SUCCEEDED" && (
        <div className="notebook-cell-status">
          <span className={`pill ${statePillTone(state.job.state)}`}>{state.job.state}</span>
          <span className="text-[12px]" style={{ color: "var(--err-text)" }}>
            {(state.runError ?? state.job.error ?? "Query failed").split("\n")[0]}
          </span>
        </div>
      )}

      {succeeded && state.job && (
        <div className="notebook-cell-result">
          <ResultGrid
            key={state.job.job_id}
            job={state.job}
            runTitle={
              analysis.customName
                ? `${analysis.customName} (${analysis.positionalAlias})`
                : analysis.positionalAlias
            }
            ranAtMs={state.ranAtMs}
            stale={analysis.stale}
            onViewChange={setCellResultView}
            headerRight={
              <button
                className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                onClick={() => onExportCsv(state.job!.job_id, cellResultView, state.job!.schema)}
              >
                <Download size={11} />
                {cellResultView ? "Export view CSV" : "Export CSV"}
              </button>
            }
            toast={(msg) => onToast(msg)}
          />
        </div>
      )}

      {!state.running && !state.job && state.ranAtMs != null && !state.runError && (
        <div className="notebook-cell-status text-[12px]" style={{ color: "var(--ink-3)" }}>
          Completed · {fmtMs(0)}
        </div>
      )}
    </article>
  );
}

export function NotebookCellsView({
  cells,
  cellStates,
  analyses,
  focusCellId,
  catalog,
  sandbox,
  modKey,
  notebookName,
  notebookTitle,
  serverNotebooks,
  notebooksEnabled,
  versionDrifts,
  onChangeNotebookTitle,
  onChangeNotebookName,
  onSaveNotebook,
  onExportNotebookFile,
  onImportNotebookFile,
  onOpenServerNotebook,
  onDeleteServerNotebook,
  onRefreshServerNotebooks,
  onDismissVersionDrifts,
  onChangeCellSql,
  onChangeCellName,
  onRunCell,
  onRunCellWithUpstream,
  onCancelCell,
  onRunAllCells,
  onRunStaleCells,
  onAddCell,
  onMoveCell,
  onDeleteCell,
  onExportCsv,
  onToast,
}: {
  cells: NotebookCell[];
  cellStates: Record<string, NotebookCellState>;
  analyses: CellAnalysis[];
  focusCellId: string | null;
  catalog: CatalogView | null;
  sandbox: SandboxPosture | null;
  modKey: string;
  notebookName: string;
  notebookTitle: string;
  serverNotebooks: NotebookMetaDto[];
  notebooksEnabled: boolean | undefined;
  versionDrifts: SourceVersionDriftDto[];
  onChangeNotebookTitle: (title: string) => void;
  onChangeNotebookName: (name: string) => void;
  onSaveNotebook: () => void;
  onExportNotebookFile: () => void;
  onImportNotebookFile: (file: File) => void;
  onOpenServerNotebook: (name: string) => void;
  onDeleteServerNotebook: (name: string) => void;
  onRefreshServerNotebooks: () => void;
  onDismissVersionDrifts: () => void;
  onChangeCellSql: (cellId: string, next: string) => void;
  onChangeCellName: (cellId: string, nextName: string) => void;
  onRunCell: (cellId: string) => void;
  onRunCellWithUpstream: (cellId: string) => void;
  onCancelCell: (cellId: string) => void;
  onRunAllCells: () => void;
  onRunStaleCells: () => void;
  onAddCell: (kind?: NotebookCellKind) => void;
  onMoveCell: (cellId: string, delta: -1 | 1) => void;
  onDeleteCell: (cellId: string) => void;
  onExportCsv: (jobId: string, view?: ResultViewQuery | null, schema?: FieldDto[]) => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}) {
  const { canMutate, canEditNotebooks } = getConsoleCapabilities(sandbox);
  const readOnlyReason = canMutate ? undefined : "Server is running in read-only mode";
  const persistenceNotice = notebooksEnabled === false
    ? "Notebook persistence is disabled on the server. Export a local .goose.sql file."
    : "Server notebook storage unavailable. Export a local .goose.sql file.";
  const [libraryOpen, setLibraryOpen] = useState(false);
  const fileInputRef = useRef<HTMLInputElement | null>(null);
  const anyRunning = cells.some((c) => cellStates[c.id]?.running);
  const staleCount = analyses.filter((a) => a.stale).length;
  const hasBlocking = analyses.some((a) => a.nameError || a.forwardRefs.length > 0);

  return (
    <div className="notebook-stack">
      <div className="notebook-toolbar nb-card">
        <div className="flex min-w-0 flex-wrap items-center gap-2">
          <FileCode2 size={14} style={{ color: "var(--ink-2)" }} />
          <input
            type="text"
            className="notebook-meta-input"
            aria-label="Notebook title"
            placeholder="Notebook title"
            disabled={!canMutate}
            title={readOnlyReason}
            value={notebookTitle}
            onChange={(e) => onChangeNotebookTitle(e.target.value)}
          />
          <input
            type="text"
            className="notebook-meta-input font-mono !w-44"
            aria-label="Notebook filename"
            placeholder="analysis.goose.sql"
            disabled={!canMutate}
            title={readOnlyReason}
            value={notebookName}
            onChange={(e) => onChangeNotebookName(e.target.value)}
          />
          <span className="text-[11px]" style={{ color: "var(--ink-3)" }}>
            {notebooksEnabled ? readOnlyReason ?? "Workspace notebooks/" : persistenceNotice}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-1.5">
          {staleCount > 0 && (
            <button
              className="nb-btn nb-btn-run nb-btn-sm"
              disabled={anyRunning || hasBlocking}
              onClick={onRunStaleCells}
            >
              <RefreshCw size={11} />
              Run stale ({staleCount})
            </button>
          )}
          <button
            className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
            disabled={anyRunning || hasBlocking}
            onClick={onRunAllCells}
          >
            <Play size={11} fill="currentColor" />
            Run all
          </button>
          <button
            className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
            disabled={!canEditNotebooks || !notebooksEnabled}
            onClick={onSaveNotebook}
            title={readOnlyReason ?? (notebooksEnabled ? "Save to Workspace notebooks/" : persistenceNotice)}
          >
            <Save size={11} />
            Save
          </button>
          {notebooksEnabled && (
            <button
              className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
              onClick={() => {
                const next = !libraryOpen;
                setLibraryOpen(next);
                if (next) onRefreshServerNotebooks();
              }}
            >
              <FolderOpen size={11} />
              Open ({serverNotebooks.length})
            </button>
          )}
          <button
            className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
            onClick={onExportNotebookFile}
            title="Export plain-text .goose.sql"
          >
            <Download size={11} />
            .goose.sql
          </button>
          <button
            className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
            onClick={() => fileInputRef.current?.click()}
            title="Open a local .goose.sql notebook file"
          >
            <Upload size={11} />
            Import
          </button>
          <input
            ref={fileInputRef}
            type="file"
            accept=".sql,.goose.sql,text/plain"
            className="hidden"
            onChange={(e) => {
              const file = e.target.files?.[0];
              if (file) onImportNotebookFile(file);
              e.target.value = "";
            }}
          />
        </div>
      </div>

      {libraryOpen && notebooksEnabled && (
        <div className="nb-card notebook-library">
          <div className="flex items-center justify-between border-b px-3 py-1.5" style={{ borderColor: "var(--border-faint)" }}>
            <span className="text-[11.5px] font-semibold">Workspace Notebooks (`notebooks/`)</span>
            <button
              className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
              onClick={onRefreshServerNotebooks}
            >
              Refresh
            </button>
          </div>
          {serverNotebooks.length === 0 ? (
            <div className="px-3 py-3 text-[12px]" style={{ color: "var(--ink-3)" }}>
              No saved .goose.sql notebooks in Workspace yet.
              {canEditNotebooks && " Click Save to store the current notebook."}
            </div>
          ) : (
            <ul className="divide-y" style={{ borderColor: "var(--border-faint)" }}>
              {serverNotebooks.map((nb) => (
                <li key={nb.name} className="flex items-center justify-between gap-2 px-3 py-1.5 text-[12px]">
                  <button
                    className="flex min-w-0 flex-1 items-center gap-2 text-left hover:underline"
                    onClick={() => {
                      onOpenServerNotebook(nb.name);
                      setLibraryOpen(false);
                    }}
                  >
                    <span className="font-mono font-semibold">{nb.name}</span>
                    {nb.title && (
                      <span className="truncate" style={{ color: "var(--ink-2)" }}>
                        {nb.title}
                      </span>
                    )}
                    <span className="ml-auto shrink-0 text-[11px]" style={{ color: "var(--ink-3)" }}>
                      {fmtBytes(nb.size_bytes)}
                    </span>
                  </button>
                  <button
                    className="icon-btn !h-6 !w-6"
                    disabled={!canEditNotebooks}
                    title={readOnlyReason ?? `Delete ${nb.name}`}
                    onClick={() => onDeleteServerNotebook(nb.name)}
                  >
                    <Trash2 size={12} />
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      )}

      {versionDrifts.length > 0 && (
        <div className="nb-card notebook-drift-banner" role="status">
          <AlertTriangle size={15} className="shrink-0" />
          <div className="min-w-0 flex-1 text-[12px]">
            <div className="font-semibold">
              {versionDrifts.some((d) => d.status !== "unknown")
                ? "数据已更新，结果可能不同"
                : "部分数据源版本未知，结果可能不同"}
            </div>
            <div className="mt-0.5 text-[11.5px]" style={{ color: "var(--ink-2)" }}>
              {versionDrifts.map((d) => `${d.table}（${d.reason}）`).join(" · ")}
            </div>
          </div>
          <div className="flex shrink-0 items-center gap-1.5">
            <button
              className="nb-btn nb-btn-run nb-btn-sm"
              disabled={anyRunning || hasBlocking}
              onClick={onRunAllCells}
            >
              <Play size={10} fill="currentColor" />
              全部运行
            </button>
            <button
              className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
              onClick={onDismissVersionDrifts}
            >
              忽略
            </button>
          </div>
        </div>
      )}

      {cells.map((cell, idx) => (
        <NotebookCellItem
          key={cell.id}
          cell={cell}
          index={idx}
          total={cells.length}
          state={cellStates[cell.id] ?? defaultCellState()}
          analysis={analyses[idx]}
          allCells={cells}
          allStates={cellStates}
          catalog={catalog}
          sandbox={sandbox}
          autoFocus={cell.id === focusCellId}
          modKey={modKey}
          onChangeSql={(next) => onChangeCellSql(cell.id, next)}
          onChangeName={(nextName) => onChangeCellName(cell.id, nextName)}
          onRun={() => onRunCell(cell.id)}
          onRunWithUpstream={() => onRunCellWithUpstream(cell.id)}
          onCancel={() => onCancelCell(cell.id)}
          onMove={(delta) => onMoveCell(cell.id, delta)}
          onDelete={() => onDeleteCell(cell.id)}
          onExportCsv={onExportCsv}
          onToast={onToast}
        />
      ))}
      <div className="notebook-footer">
        <button className="soft-btn soft-btn-outlined !h-7 !text-[12px]" onClick={() => onAddCell("sql")}>
          <Plus size={13} />
          Add SQL cell
        </button>
        <button className="soft-btn soft-btn-outlined !h-7 !text-[12px]" onClick={() => onAddCell("markdown")}>
          <FileText size={12} />
          Add Markdown note
        </button>
        <button
          className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
          disabled={anyRunning || hasBlocking}
          onClick={onRunAllCells}
        >
          <Play size={11} fill="currentColor" />
          Run all cells
        </button>
      </div>
    </div>
  );
}
