import {
  Bookmark,
  ChevronDown,
  Download,
  Files,
  PanelLeft,
  Play,
  Plus,
  Sparkles,
  Square,
  Upload,
  X,
} from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import { SQL_SNIPPETS, type SqlSnippet } from "../../lib/format";
import type { SandboxPosture, StageExecutionMode } from "../../types";
import { LimitsPopover } from "./LimitsPopover";
import type { SqlWorksheetTab, TabLimits } from "./types";

interface SqlToolbarProps {
  tabs: SqlWorksheetTab[];
  activeTabId: string;
  onSelectTab: (id: string) => void;
  onAddTab: () => void;
  onRenameTab: (id: string, nextTitle: string) => void;
  onDuplicateTab: (id: string) => void;
  onCloseTab: (id: string) => void;
  explorerOpen: boolean;
  onToggleExplorer: () => void;
  templatesOpen: boolean;
  onToggleTemplates: () => void;
  onApplySnippet: (snippet: SqlSnippet) => void;
  limitsOpen: boolean;
  onToggleLimits: () => void;
  limits: TabLimits;
  activeLimitsCount: number;
  onLimitsChange: (next: TabLimits) => void;
  sandbox: SandboxPosture | null;
  stageMode: StageExecutionMode;
  onStageModeChange: (next: StageExecutionMode) => void;
  onSaveCurrentQuery: () => void;
  onExportSqlFile: () => void;
  onImportSqlFile: (file: File) => void;
  hasProfile: boolean;
  onInspectProfile: () => void;
  onExplain: () => void;
  onRunAsync: () => void;
  onRun: () => void;
  onCancel: () => void;
  running: boolean;
  modKey: string;
  onCloseMenus: () => void;
}

export function SqlToolbar({
  tabs,
  activeTabId,
  onSelectTab,
  onAddTab,
  onRenameTab,
  onDuplicateTab,
  onCloseTab,
  explorerOpen,
  onToggleExplorer,
  templatesOpen,
  onToggleTemplates,
  onApplySnippet,
  limitsOpen,
  onToggleLimits,
  limits,
  activeLimitsCount,
  onLimitsChange,
  sandbox,
  stageMode,
  onStageModeChange,
  onSaveCurrentQuery,
  onExportSqlFile,
  onImportSqlFile,
  hasProfile,
  onInspectProfile,
  onExplain,
  onRunAsync,
  onRun,
  onCancel,
  running,
  modKey,
  onCloseMenus,
}: SqlToolbarProps) {
  const [editingTabId, setEditingTabId] = useState<string | null>(null);
  const [editingTitle, setEditingTitle] = useState("");
  const tabStripRef = useRef<HTMLDivElement | null>(null);
  const importSqlRef = useRef<HTMLInputElement | null>(null);
  const [tabStripWidth, setTabStripWidth] = useState(800);

  useEffect(() => {
    const el = tabStripRef.current;
    if (!el) return;
    const measure = () => setTabStripWidth(el.clientWidth || 800);
    measure();
    const obs = new ResizeObserver(measure);
    obs.observe(el);
    return () => obs.disconnect();
  }, []);

  const maxVisibleTabs = Math.max(1, Math.floor((tabStripWidth - 110) / 116));
  const { visibleTabs, overflowTabs } = useMemo(() => {
    if (tabs.length <= maxVisibleTabs) {
      return { visibleTabs: tabs, overflowTabs: [] as SqlWorksheetTab[] };
    }
    const visible = tabs.slice(0, maxVisibleTabs);
    const activeIdx = tabs.findIndex((t) => t.id === activeTabId);
    if (activeIdx >= maxVisibleTabs) {
      visible[maxVisibleTabs - 1] = tabs[activeIdx];
    }
    const visibleIds = new Set(visible.map((t) => t.id));
    return {
      visibleTabs: visible,
      overflowTabs: tabs.filter((t) => !visibleIds.has(t.id)),
    };
  }, [tabs, activeTabId, maxVisibleTabs]);

  return (
    <div
      className="flex h-[38px] shrink-0 items-center justify-between gap-2 rounded-t-[5px] px-2.5"
      style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-soft)" }}
    >
      <div ref={tabStripRef} className="flex min-w-0 flex-1 items-center gap-1.5">
        <button
          id="btn-toggle-sql-sidebar"
          className={`icon-btn shrink-0 ${explorerOpen ? "result-btn-active" : ""}`}
          title={explorerOpen ? "Hide catalog sidebar" : "Show catalog sidebar"}
          aria-label="Toggle catalog sidebar"
          aria-pressed={explorerOpen}
          onClick={onToggleExplorer}
        >
          <PanelLeft size={15} />
        </button>

        {/* Scratchpad Tabs */}
        <div className="flex min-w-0 items-center gap-1">
          {visibleTabs.map((t) => {
            const active = t.id === activeTabId;
            const isEditing = editingTabId === t.id;
            return (
              <div
                key={t.id}
                className="flex h-[28px] shrink-0 items-center gap-1 rounded px-2 text-[12px]"
                style={{
                  background: active ? "var(--surface)" : "transparent",
                  border: active ? "1px solid var(--border)" : "1px solid transparent",
                  color: active ? "var(--ink)" : "var(--ink-3)",
                  fontWeight: active ? 650 : 500,
                }}
              >
                {isEditing ? (
                  <input
                    autoFocus
                    className="w-[96px] bg-transparent text-[12px] font-semibold outline-none"
                    value={editingTitle}
                    onChange={(e) => setEditingTitle(e.target.value)}
                    onBlur={() => {
                      onRenameTab(t.id, editingTitle);
                      setEditingTabId(null);
                    }}
                    onKeyDown={(e) => {
                      if (e.key === "Enter") {
                        onRenameTab(t.id, editingTitle);
                        setEditingTabId(null);
                      } else if (e.key === "Escape") {
                        setEditingTabId(null);
                      }
                    }}
                  />
                ) : (
                  <button
                    className="max-w-[140px] truncate whitespace-nowrap"
                    title="Click to select; double-click to rename"
                    onClick={() => onSelectTab(t.id)}
                    onDoubleClick={() => {
                      setEditingTabId(t.id);
                      setEditingTitle(t.title);
                    }}
                  >
                    {t.title}
                  </button>
                )}
                {active && !isEditing && (
                  <button
                    className="rounded p-0.5 opacity-60 hover:opacity-100"
                    title={`Duplicate ${t.title}`}
                    onClick={() => onDuplicateTab(t.id)}
                  >
                    <Files size={10} />
                  </button>
                )}
                {tabs.length > 1 && (
                  <button
                    className="rounded p-0.5 opacity-60 hover:opacity-100"
                    title={`Close ${t.title}`}
                    onClick={() => onCloseTab(t.id)}
                  >
                    <X size={11} />
                  </button>
                )}
              </div>
            );
          })}

          {overflowTabs.length > 0 && (
            <details className="workbench-menu shrink-0">
              <summary className="text-[11.5px] font-medium" aria-label="More query tabs">
                +{overflowTabs.length} ▾
              </summary>
              <div
                className="menu-body menu-body-left"
                onClick={(e) => {
                  const d = e.currentTarget.closest("details");
                  if (d) d.open = false;
                }}
              >
                {overflowTabs.map((t) => (
                  <div key={t.id} className="flex items-center justify-between gap-1">
                    <button
                      className="soft-btn flex-1 justify-start !h-7 !text-[12px]"
                      onClick={() => onSelectTab(t.id)}
                    >
                      <span className="truncate">{t.title}</span>
                    </button>
                    {tabs.length > 1 && (
                      <button
                        className="icon-btn !h-6 !w-6 shrink-0"
                        title={`Close ${t.title}`}
                        onClick={(e) => {
                          e.stopPropagation();
                          onCloseTab(t.id);
                        }}
                      >
                        <X size={11} />
                      </button>
                    )}
                  </div>
                ))}
              </div>
            </details>
          )}
          <button className="icon-btn shrink-0 !h-7 !w-7" title="New query tab" onClick={onAddTab}>
            <Plus size={13} />
          </button>
        </div>
      </div>

      {/* Compact Right Action Strip */}
      <div className="flex shrink-0 items-center gap-1.5">
        <input
          ref={importSqlRef}
          type="file"
          accept=".sql,.txt,text/plain,application/sql"
          className="hidden"
          onChange={(e) => {
            const f = e.target.files?.[0];
            if (f) onImportSqlFile(f);
            e.target.value = "";
          }}
        />

        {/* Curated Quick-Start Templates Popover */}
        <div className="relative">
          <button
            id="btn-sql-templates"
            className={`soft-btn !h-7 !px-2 !text-[11.5px] ${templatesOpen ? "result-btn-active" : ""}`}
            title="Curated SQL templates"
            onClick={(e) => {
              e.stopPropagation();
              onToggleTemplates();
            }}
          >
            <Sparkles size={12} />
            <span className="hidden md:inline">Templates</span>
            <ChevronDown size={11} />
          </button>
          {templatesOpen && (
            <div
              className="nb-modal absolute top-[calc(100%+6px)] right-0 z-40 max-h-[340px] w-[300px] overflow-y-auto p-1.5"
              onClick={(e) => e.stopPropagation()}
            >
              {SQL_SNIPPETS.map((s) => (
                <button
                  key={s.id}
                  data-template={s.isTemplate ? "true" : undefined}
                  className="flex w-full flex-col gap-0.5 rounded px-2.5 py-1.5 text-left hover:bg-[var(--surface-subtle)]"
                  onClick={() => onApplySnippet(s)}
                >
                  <div className="flex items-center justify-between gap-2 text-[12px] font-semibold">
                    <span>{s.label}</span>
                    <span className="pill !py-0 !text-[9.5px]">{s.category}</span>
                  </div>
                  <div className="text-[11px]" style={{ color: "var(--ink-3)" }}>
                    {s.description}
                  </div>
                </button>
              ))}
            </div>
          )}
        </div>

        {/* Compact Limits Popover */}
        <LimitsPopover
          open={limitsOpen}
          onToggle={onToggleLimits}
          limits={limits}
          activeCount={activeLimitsCount}
          sandbox={sandbox}
          onChange={onLimitsChange}
        />

        {/* Secondary Actions Menu */}
        <details className="workbench-menu">
          <summary aria-label="Query options">•••</summary>
          <div className="menu-body">
            <button
              className="soft-btn w-full justify-start"
              title="Bookmark active query in browser localStorage"
              onClick={() => {
                onSaveCurrentQuery();
                onCloseMenus();
              }}
            >
              <Bookmark size={13} />
              <span>Save query</span>
            </button>
            <button
              id="btn-import-sql"
              className="soft-btn w-full justify-start"
              title="Import a local .sql file into a new browser tab"
              onClick={() => {
                onCloseMenus();
                importSqlRef.current?.click();
              }}
            >
              <Upload size={13} />
              <span>Import .sql file</span>
            </button>
            <button
              id="btn-export-sql"
              className="soft-btn w-full justify-start"
              title="Download active tab as a .sql file"
              onClick={() => {
                onCloseMenus();
                onExportSqlFile();
              }}
            >
              <Download size={13} />
              <span>Export .sql file</span>
            </button>

            {hasProfile && (
              <button
                className="soft-btn w-full justify-start"
                onClick={() => {
                  onInspectProfile();
                  onCloseMenus();
                }}
              >
                Inspect query profile
              </button>
            )}

            <div className="my-0.5 border-t" style={{ borderColor: "var(--border-faint)" }} />

            <select
              className="nb-select w-full"
              value={stageMode}
              onChange={(e) => onStageModeChange(e.target.value as StageExecutionMode)}
              aria-label="Stage Execution Mode"
              title="Distributed stage execution policy (auto / interactive pipelined / batch materialized)"
            >
              <option value="auto">Mode: auto</option>
              <option value="interactive">Mode: interactive</option>
              <option value="batch">Mode: batch</option>
            </select>

            <button
              className="soft-btn w-full justify-start"
              disabled={running}
              onClick={() => {
                onCloseMenus();
                onExplain();
              }}
            >
              Explain
            </button>
            <button
              className="soft-btn w-full justify-start"
              disabled={running}
              onClick={() => {
                onCloseMenus();
                onRunAsync();
              }}
            >
              Run in background
            </button>
          </div>
        </details>

        {running ? (
          <button id="btn-cancel-sql" className="nb-btn nb-btn-danger" onClick={onCancel}>
            <Square size={12} fill="currentColor" />
            Cancel
          </button>
        ) : (
          <button
            className="nb-btn nb-btn-run"
            title={`Run statement or selection (${modKey}+Enter); Shift+${modKey}+Enter runs all statements`}
            onClick={onRun}
          >
            <Play size={12} fill="currentColor" />
            Run
            <kbd>{modKey} ↵</kbd>
          </button>
        )}
      </div>
    </div>
  );
}
