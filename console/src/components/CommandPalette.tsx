import { Search } from "lucide-react";
import { useEffect, useMemo, useRef, useState } from "react";
import { SQL_SNIPPETS } from "../lib/format";
import { catalogHasRootSchema, quoteRelation, relationPartsForSystemEntry } from "../lib/tableSummary";
import type { CatalogView, PageId, Palette } from "../types";

interface CommandItem {
  id: string;
  label: string;
  category: string;
  run: () => void;
}

interface CommandPaletteProps {
  open: boolean;
  onClose: () => void;
  catalog: CatalogView | null;
  onNavigate: (page: PageId) => void;
  onSetPalette: (palette: Palette) => void;
  onRefresh: () => void;
  onQueryTable: (sql: string) => void;
}

export function CommandPalette({
  open,
  onClose,
  catalog,
  onNavigate,
  onSetPalette,
  onRefresh,
  onQueryTable,
}: CommandPaletteProps) {
  const [query, setQuery] = useState("");
  const [selectedIdx, setSelectedIdx] = useState(0);
  const inputRef = useRef<HTMLInputElement | null>(null);

  useEffect(() => {
    if (open) {
      setQuery("");
      setSelectedIdx(0);
      setTimeout(() => inputRef.current?.focus(), 0);
    }
  }, [open]);

  const items = useMemo<CommandItem[]>(() => {
    const base: CommandItem[] = [
      { id: "p-sql", label: "SQL", category: "Workspace", run: () => onNavigate("sql") },
      { id: "p-jobs", label: "Jobs", category: "Workspace", run: () => onNavigate("jobs") },
      { id: "p-cluster", label: "Cluster", category: "Workspace", run: () => onNavigate("cluster") },
      { id: "p-profile", label: "Profile Player", category: "Workspace", run: () => onNavigate("profile") },
      { id: "a-ref", label: "Refresh All", category: "Action", run: onRefresh },
      { id: "t-paper", label: "Palette: Paper", category: "Theme", run: () => onSetPalette("paper") },
      { id: "t-slate", label: "Palette: Slate", category: "Theme", run: () => onSetPalette("slate") },
      { id: "t-dark", label: "Palette: Dark", category: "Theme", run: () => onSetPalette("dark") },
    ];
    for (const tpl of SQL_SNIPPETS.filter((s) => s.category === "Quick Start")) {
      base.push({
        id: `tpl-${tpl.id}`,
        label: `Template: ${tpl.label}`,
        category: "Template",
        run: () => onQueryTable(tpl.sql),
      });
    }
    const tableEntries = new Map<string, string[]>();
    if (catalog) {
      const catTypeByName = new Map(catalog.catalogs.map((c) => [c.catalog_name, c.catalog_type]));
      for (const t of catalog.tables) {
        const catType = catTypeByName.get(t.catalog_name) ?? "custom";
        tableEntries.set(
          t.name,
          relationPartsForSystemEntry(
            t.catalog_name,
            catType,
            t.schema_name,
            t.table_name,
            catalogHasRootSchema(catalog, t.catalog_name),
            { tableType: t.table_type, format: t.format || t.kind },
          ),
        );
      }
    }
    for (const [name, parts] of tableEntries) {
      base.push({
        id: `tbl-${name}`,
        label: `Query table: ${name}`,
        category: "Table",
        run: () => onQueryTable(`SELECT *\nFROM ${quoteRelation(name, parts)}\nLIMIT 100;`),
      });
    }
    return base;
  }, [catalog, onNavigate, onQueryTable, onRefresh, onSetPalette]);

  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    if (!q) return items;
    return items.filter(
      (it) => it.label.toLowerCase().includes(q) || it.category.toLowerCase().includes(q),
    );
  }, [items, query]);

  useEffect(() => {
    setSelectedIdx(0);
  }, [query]);

  if (!open) return null;

  function runSelected(idx: number) {
    const target = filtered[idx];
    if (!target) return;
    target.run();
    onClose();
  }

  return (
    <div
      id="cmdk-modal"
      className="fixed inset-0 z-50 flex items-start justify-center pt-[12vh]"
      style={{ background: "rgba(15, 23, 42, 0.45)", backdropFilter: "blur(2px)" }}
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="nb-modal w-[520px] max-w-[92vw]">
        <div
          className="flex items-center gap-2.5 px-3.5 py-3"
          style={{ borderBottom: "1px solid var(--border-soft)" }}
        >
          <Search size={15} style={{ color: "var(--ink-muted)" }} />
          <input
            ref={inputRef}
            id="cmdk-input"
            className="flex-1 bg-transparent text-[13.5px] outline-none"
            placeholder="Jump to workspace, table, template, or theme..."
            value={query}
            onChange={(e) => setQuery(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Escape") {
                e.preventDefault();
                onClose();
              } else if (e.key === "ArrowDown") {
                e.preventDefault();
                setSelectedIdx((i) => Math.min(filtered.length - 1, i + 1));
              } else if (e.key === "ArrowUp") {
                e.preventDefault();
                setSelectedIdx((i) => Math.max(0, i - 1));
              } else if (e.key === "Enter") {
                e.preventDefault();
                runSelected(selectedIdx);
              }
            }}
          />
          <span className="pill">ESC</span>
        </div>
        <div id="cmdk-list" className="max-h-[320px] overflow-y-auto p-1.5">
          {filtered.length === 0 ? (
            <div className="p-4 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
              No matching commands.
            </div>
          ) : (
            filtered.map((item, idx) => (
              <button
                key={item.id}
                className="flex w-full items-center justify-between rounded px-2.5 py-2 text-left text-[12.5px]"
                style={{
                  background: idx === selectedIdx ? "var(--surface-hover)" : "transparent",
                  color: idx === selectedIdx ? "var(--ink)" : "var(--ink-2)",
                  fontWeight: idx === selectedIdx ? 650 : 500,
                }}
                onMouseEnter={() => setSelectedIdx(idx)}
                onClick={() => runSelected(idx)}
              >
                <span className="truncate">{item.label}</span>
                <span className="pill">{item.category}</span>
              </button>
            ))
          )}
        </div>
      </div>
    </div>
  );
}
