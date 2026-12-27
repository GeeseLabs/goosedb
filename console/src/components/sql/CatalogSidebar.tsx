import {
  Bookmark,
  ChevronDown,
  ChevronRight,
  Cloud,
  Download,
  HardDrive,
  Play,
  Table2,
  Trash2,
  Upload,
} from "lucide-react";
import { WidthHandle } from "../WidthHandle";
import { useEffect, useRef, useState } from "react";
import { fmtBytes, fmtNum, quoteIdent, statePillTone } from "../../lib/format";
import { quoteRelation, type TableSummaryTarget } from "../../lib/tableSummary";
import {
  getVisibleSidebarTabs,
  storageBadgeForUri,
  type CatalogGroup,
  type ExplorerTab,
  type SavedQueryItem,
} from "./types";

interface HistoryRow {
  id: string;
  queryId: string;
  label: string;
  sql: string;
  status: string;
  wall: string;
  rows: number;
}

interface CatalogSidebarProps {
  tab: ExplorerTab;
  onTabChange: (tab: ExplorerTab) => void;
  filter: string;
  onFilterChange: (next: string) => void;
  catalogGroups: CatalogGroup[];
  collapsedNs: Record<string, boolean>;
  onToggleNs: (ns: string) => void;
  expandedTables: Record<string, boolean>;
  loadingColumnsByFq?: Record<string, boolean>;
  onToggleTable: (item: TableSummaryTarget) => void;
  inspectedTableFq: string | null;
  onInspectTable: (item: TableSummaryTarget) => void;
  onInsertAtCursor: (text: string, label: string) => void;
  onLoadSql: (sql: string) => void;
  onRunSql: (sql: string) => void;
  savedQueries: SavedQueryItem[];
  onSaveCurrentQuery: () => void;
  onExportSavedQueries: () => void;
  onImportSavedQueries: (file: File) => void;
  onDeleteSavedQuery: (id: string, title: string) => void;
  historyFilter: "ALL" | "OK" | "ERR";
  onHistoryFilterChange: (next: "ALL" | "OK" | "ERR") => void;
  historyItems: HistoryRow[];
  onInspectQueryId: (queryId: string) => void;
}

const TAB_LABELS: Record<ExplorerTab, string> = {
  catalog: "Catalog",
  saved: "Saved",
  history: "History",
};

export function CatalogSidebar({
  tab,
  onTabChange,
  filter,
  onFilterChange,
  catalogGroups,
  collapsedNs,
  onToggleNs,
  expandedTables,
  loadingColumnsByFq,
  onToggleTable,
  inspectedTableFq,
  onInspectTable,
  onInsertAtCursor,
  onLoadSql,
  onRunSql,
  savedQueries,
  onSaveCurrentQuery,
  onExportSavedQueries,
  onImportSavedQueries,
  onDeleteSavedQuery,
  historyFilter,
  onHistoryFilterChange,
  historyItems,
  onInspectQueryId,
}: CatalogSidebarProps) {
  const importInputRef = useRef<HTMLInputElement | null>(null);
  const visibleTabs = getVisibleSidebarTabs();
  const effectiveTab: ExplorerTab = visibleTabs.includes(tab) ? tab : "catalog";
  const needle = filter.trim().toLowerCase();

  const [width, setWidth] = useState(() => {
    try {
      const saved = Number(localStorage.getItem("console.catalog.width"));
      if (saved >= 212 && saved <= 560) return saved;
    } catch {
      /* Storage is optional. */
    }
    return 272;
  });
  useEffect(() => {
    const timer = setTimeout(() => {
      try {
        localStorage.setItem("console.catalog.width", String(width));
      } catch {
        /* Private browsing. */
      }
    }, 120);
    return () => clearTimeout(timer);
  }, [width]);

  const [overrides, setOverrides] = useState<Record<string, boolean>>({});
  useEffect(() => setOverrides({}), [needle]);
  const matches = (name: string) => !!needle && name.toLowerCase().includes(needle);
  const toggleSearch = (key: string, expanded: boolean) =>
    setOverrides((prev) => ({ ...prev, [key]: !expanded }));

  return (
    <aside id="sql-sidebar" className="nb-card relative h-full shrink-0" style={{ width, maxWidth: "55%" }}>
      <WidthHandle
        label="Resize catalog"
        width={width}
        min={212}
        max={560}
        onChange={setWidth}
        onReset={() => setWidth(272)}
      />
      <div
        className="flex items-center gap-0.5 px-2 pt-1.5"
        style={{ borderBottom: "1px solid var(--border-soft)", background: "var(--surface-subtle)" }}
      >
        {visibleTabs.map((t) => (
          <button
            key={t}
            data-sidebar-tab={t}
            className={`tab-btn flex-1 justify-center !px-1.5 pb-2 !text-[11.5px] ${effectiveTab === t ? "active" : ""}`}
            onClick={() => onTabChange(t)}
          >
            {TAB_LABELS[t]}
          </button>
        ))}
      </div>

      <div className="flex flex-col gap-1.5 p-2.5" style={{ borderBottom: "1px solid var(--border-faint)" }}>
        <input
          className="nb-input !h-7 !text-[12px]"
          placeholder={`Filter ${TAB_LABELS[effectiveTab].toLowerCase()}...`}
          value={filter}
          onChange={(e) => onFilterChange(e.target.value)}
        />

        {effectiveTab === "catalog" && (
          <div className="flex items-center justify-between gap-1.5">
            <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
              {fmtNum(catalogGroups.reduce((a, g) => a + g.items.length, 0))} tables
            </span>
          </div>
        )}

        {effectiveTab === "history" && (
          <div className="nb-seg w-full">
            {(["ALL", "OK", "ERR"] as const).map((st) => (
              <button
                key={st}
                className={`flex-1 justify-center ${historyFilter === st ? "active" : ""}`}
                onClick={() => onHistoryFilterChange(st)}
              >
                {st}
              </button>
            ))}
          </div>
        )}

        {effectiveTab === "saved" && (
          <div className="flex items-center justify-between gap-1.5">
            <button
              className="soft-btn soft-btn-outlined !h-6 flex-1 !text-[11px]"
              onClick={onSaveCurrentQuery}
            >
              <Bookmark size={11} />
              Save Active
            </button>
            <button
              className="icon-btn !h-6 !w-6"
              title="Export saved queries JSON"
              onClick={onExportSavedQueries}
            >
              <Download size={12} />
            </button>
            <button
              className="icon-btn !h-6 !w-6"
              title="Import saved queries JSON"
              onClick={() => importInputRef.current?.click()}
            >
              <Upload size={12} />
            </button>
            <input
              ref={importInputRef}
              type="file"
              accept=".json,application/json"
              className="hidden"
              onChange={(e) => {
                const f = e.target.files?.[0];
                if (f) onImportSavedQueries(f);
                e.target.value = "";
              }}
            />
          </div>
        )}
      </div>

      <div className="flex-1 overflow-y-auto p-2">
        {effectiveTab === "catalog" && (
          <div id="sql-catalog-list" className="flex flex-col gap-1.5">
            {catalogGroups.length === 0 ? (
              <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                No tables match this filter.
              </div>
            ) : (
              catalogGroups.map((grp) => {
                const collapsed = needle ? overrides["ns:" + grp.ns] === false : !!collapsedNs[grp.ns];
                return (
                  <div key={grp.ns}>
                    <button
                      className="flex w-full items-center gap-1.5 rounded px-2 py-1 text-left text-[12px] font-bold"
                      style={{ color: "var(--ink)" }}
                      onClick={() => (needle ? toggleSearch("ns:" + grp.ns, !collapsed) : onToggleNs(grp.ns))}
                    >
                      {collapsed ? <ChevronRight size={13} /> : <ChevronDown size={13} />}
                      <span className="truncate">{grp.ns}</span>
                      {grp.readOnly && (
                        <span className="pill !px-1 !py-0 !text-[8.5px]" title="Read-only catalog">
                          RO
                        </span>
                      )}
                      <span className="mono ml-auto text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                        {grp.items.length}
                      </span>
                    </button>
                    {!collapsed && (
                      <div className="mt-0.5 flex flex-col gap-0.5 pl-3">
                        {grp.items.length === 0 ? (
                          <div className="px-2 py-1 text-[11px]" style={{ color: "var(--ink-muted)" }}>
                            Empty catalog
                          </div>
                        ) : (
                          grp.items.map((item) => {
                            const canExpand =
                              Boolean(item.catalogName && item.tableName) ||
                              item.fields.length > 0 ||
                              Boolean(item.location) ||
                              item.paths.length > 0;
                            const isExp = needle
                              ? overrides["table:" + item.fq] ??
                                (expandedTables[item.fq] || item.fields.some((f) => matches(f.name)))
                              : !!expandedTables[item.fq];
                            const isLoadingCols = Boolean(loadingColumnsByFq?.[item.fq]);
                            const isInspected = inspectedTableFq === item.fq;
                            const storage = storageBadgeForUri(item.location ?? item.paths[0]);
                            const quotedRel = quoteRelation(item.fq, item.relationParts);
                            const previewSql = `SELECT *\nFROM ${quotedRel}\nLIMIT 100;`;
                            const badgeText = (item.format || item.kind).toUpperCase();
                            return (
                              <div key={item.fq}>
                                <div
                                  className={`group flex w-full min-w-0 items-center gap-1 rounded px-1.5 py-1 ${
                                    isInspected ? "catalog-row-selected" : "hover:bg-[var(--surface-subtle)]"
                                  }`}
                                >
                                  {canExpand ? (
                                    <button
                                      className="flex h-4 w-4 shrink-0 items-center justify-center rounded hover:bg-[var(--surface-hover)]"
                                      title={isExp ? "Collapse columns" : "Expand columns"}
                                      aria-label={isExp ? `Collapse ${item.name}` : `Expand ${item.name}`}
                                      aria-expanded={isExp}
                                      onClick={(e) => {
                                        e.stopPropagation();
                                        if (needle) {
                                          toggleSearch("table:" + item.fq, isExp);
                                          if (!isExp) onToggleTable(item);
                                        } else {
                                          onToggleTable(item);
                                        }
                                      }}
                                    >
                                      {isExp ? (
                                        <ChevronDown size={12} style={{ color: "var(--ink-muted)" }} />
                                      ) : (
                                        <ChevronRight size={12} style={{ color: "var(--ink-muted)" }} />
                                      )}
                                    </button>
                                  ) : (
                                    <Table2
                                      size={13}
                                      className="ml-0.5 shrink-0"
                                      style={{ color: isInspected ? "var(--accent)" : "var(--ink-muted)" }}
                                    />
                                  )}
                                  <button
                                    data-catalog-table={item.fq}
                                    className="flex min-w-0 flex-1 items-center gap-1.5 text-left"
                                    title={`Inspect table summary for ${item.fq}`}
                                    onClick={() => onInspectTable(item)}
                                  >
                                    <span
                                      className="mono min-w-0 flex-1 truncate text-[12px]"
                                      style={{
                                        color: isInspected ? "var(--ink)" : "var(--ink-2)",
                                        fontWeight: isInspected ? 650 : undefined,
                                      }}
                                    >
                                      {item.name}
                                    </span>
                                  </button>
                                  <div className="catalog-controls">
                                    <div className="catalog-badges flex items-center gap-1">
                                      {storage && (
                                        <span
                                          className="pill !px-1 !py-0 !text-[9px]"
                                          title={item.location ?? item.paths[0]}
                                        >
                                          {storage.remote ? <Cloud size={9} /> : <HardDrive size={9} />}
                                          {storage.scheme}
                                        </span>
                                      )}
                                      <span
                                        className={`pill !px-1.5 !py-0 !text-[9px] ${
                                          item.format === "iceberg" || item.kind === "iceberg"
                                            ? "info"
                                            : item.format === "goose" || item.kind === "goose"
                                              ? "accent"
                                              : ""
                                        }`}
                                      >
                                        {badgeText}
                                      </span>
                                    </div>
                                    <div className="catalog-actions flex items-center gap-1">
                                      <button
                                        className="rounded px-1.5 py-0.5 text-[10px] font-semibold"
                                        style={{
                                          background: "var(--surface)",
                                          border: "1px solid var(--border-soft)",
                                          color: "var(--ink-2)",
                                        }}
                                        title={`Insert ${quotedRel} at cursor`}
                                        onClick={(e) => {
                                          e.stopPropagation();
                                          onInsertAtCursor(quotedRel, item.fq);
                                        }}
                                      >
                                        Insert
                                      </button>
                                    </div>
                                  </div>
                                </div>
                                {canExpand && isExp && (
                                  <div className="mb-1 flex flex-col gap-0.5 pl-5">
                                    {(item.location || item.paths.length > 0 || item.snapshotId != null) && (
                                      <div className="catalog-storage-box">
                                        {item.location && (
                                          <button
                                            className="catalog-path-btn"
                                            title={`Click to insert query for ${item.location}`}
                                            onClick={() => {
                                              const q =
                                                item.kind === "parquet"
                                                  ? `SELECT * FROM read_parquet('${item.location}') LIMIT 100;`
                                                  : previewSql;
                                              onLoadSql(q);
                                            }}
                                          >
                                            {item.location}
                                          </button>
                                        )}
                                        {item.paths
                                          .filter((p) => p !== item.location)
                                          .slice(0, 3)
                                          .map((p) => (
                                            <button
                                              key={p}
                                              className="catalog-path-btn"
                                              title={`Click to query ${p}`}
                                              onClick={() =>
                                                onLoadSql(
                                                  p.endsWith(".parquet")
                                                    ? `SELECT * FROM read_parquet('${p}') LIMIT 100;`
                                                    : previewSql,
                                                )
                                              }
                                            >
                                              {p}
                                            </button>
                                          ))}
                                        {(item.snapshotId != null || item.bytes != null) && (
                                          <div className="catalog-storage-meta">
                                            {item.snapshotId != null && <span>snap #{item.snapshotId}</span>}
                                            {item.rows != null && <span>{fmtNum(item.rows)} rows</span>}
                                            {item.bytes != null && <span>{fmtBytes(item.bytes)}</span>}
                                          </div>
                                        )}
                                      </div>
                                    )}
                                    {isLoadingCols && item.fields.length === 0 ? (
                                      <div className="px-1.5 py-0.5 text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                                        Loading columns…
                                      </div>
                                    ) : (
                                      item.fields.map((f) => (
                                        <button
                                          key={f.name}
                                          className="mono flex w-full items-center justify-between gap-2 rounded px-1.5 py-0.5 text-left text-[11px] hover:bg-[var(--surface-subtle)]"
                                          style={{ color: "var(--ink-3)" }}
                                          title={`Click to insert ${quoteIdent(f.name)} at cursor`}
                                          onClick={() => onInsertAtCursor(quoteIdent(f.name), f.name)}
                                        >
                                          <span className="truncate">
                                            {matches(f.name) ? <mark>{f.name}</mark> : f.name}
                                          </span>
                                          <span className="shrink-0 text-[10px]" style={{ color: "var(--syn-fn)" }}>
                                            {f.data_type}
                                          </span>
                                        </button>
                                      ))
                                    )}
                                  </div>
                                )}
                              </div>
                            );
                          })
                        )}
                      </div>
                    )}
                  </div>
                );
              })
            )}
          </div>
        )}

        {effectiveTab === "saved" && (
          <div className="flex flex-col gap-1">
            {savedQueries.length === 0 ? (
              <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                No saved queries yet. Click <strong>Save Active</strong> to bookmark the current scratchpad tab.
              </div>
            ) : (
              savedQueries.map((s) => (
                <div
                  key={s.id}
                  className="group flex flex-col gap-1 rounded px-2.5 py-2 hover:bg-[var(--surface-subtle)]"
                >
                  <div className="flex items-center justify-between gap-1.5">
                    <button
                      className="truncate text-left text-[12px] font-bold"
                      style={{ color: "var(--ink)" }}
                      onClick={() => onLoadSql(s.sql)}
                    >
                      {s.title}
                    </button>
                    <div className="flex shrink-0 items-center gap-1 opacity-75 group-hover:opacity-100">
                      <button
                        className="icon-btn !h-5 !w-5"
                        title={`Run "${s.title}"`}
                        onClick={() => {
                          onLoadSql(s.sql);
                          onRunSql(s.sql);
                        }}
                      >
                        <Play size={10} fill="currentColor" />
                      </button>
                      <button
                        className="icon-btn !h-5 !w-5"
                        title={`Delete "${s.title}"`}
                        onClick={() => onDeleteSavedQuery(s.id, s.title)}
                      >
                        <Trash2 size={10} />
                      </button>
                    </div>
                  </div>
                  <div className="mono truncate text-[11px]" style={{ color: "var(--ink-3)" }}>
                    {s.sql}
                  </div>
                </div>
              ))
            )}
          </div>
        )}

        {effectiveTab === "history" && (
          <div id="sql-history-list" className="flex flex-col gap-1">
            {historyItems.length === 0 ? (
              <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
                No matching queries.
              </div>
            ) : (
              historyItems.map((h) => (
                <div
                  key={h.id}
                  className="group flex w-full flex-col gap-1 rounded px-2.5 py-2 hover:bg-[var(--surface-subtle)]"
                >
                  <button
                    className="mono truncate text-left text-[11.5px] font-medium"
                    style={{ color: "var(--ink)" }}
                    title="Click to inspect query & profile"
                    onClick={() => onInspectQueryId(h.queryId)}
                  >
                    {h.sql}
                  </button>
                  <div
                    className="mono flex items-center justify-between gap-1.5 text-[10.5px]"
                    style={{ color: "var(--ink-3)" }}
                  >
                    <div className="flex items-center gap-1.5">
                      <span className={`pill !px-1 !py-0 !text-[9px] ${statePillTone(h.status)}`}>
                        {h.label}
                      </span>
                      <span>{h.wall}</span>
                      <span>·</span>
                      <span>{fmtNum(h.rows)} rows</span>
                    </div>
                    <button
                      className="text-[10px] font-bold underline opacity-0 group-hover:opacity-100 group-focus-within:opacity-100"
                      onClick={() => onLoadSql(h.sql)}
                    >
                      Edit
                    </button>
                  </div>
                </div>
              ))
            )}
          </div>
        )}
      </div>
    </aside>
  );
}
