import { quoteRelation, type TableSummaryTarget } from "./tableSummary.ts";
import type { UiFocusTarget } from "../types.ts";

export const DEFAULT_SAMPLE_SQL =
  "SELECT i.sector, COUNT(*) AS trades, ROUND(SUM(t.price * t.qty), 2) AS notional\nFROM sample.market.trades AS t\nJOIN sample.market.instruments AS i ON t.symbol = i.symbol\nGROUP BY i.sector\nORDER BY notional DESC\nLIMIT 25;";

export interface FocusWorksheetTab {
  id: string;
  title: string;
  sql: string;
}

export interface ResolvedUiFocus {
  targetTable: TableSummaryTarget | null;
  prefillSql: string | null;
  tabTitle: string | null;
}

export function findFocusTable(
  focus: UiFocusTarget,
  items: readonly TableSummaryTarget[],
): TableSummaryTarget | null {
  const wantTable = focus.table?.toLowerCase();
  const wantCatalog = focus.catalog?.toLowerCase();
  if (wantTable) {
    if (wantCatalog) {
      const exact = items.find(
        (it) =>
          (it.catalogName ?? "").toLowerCase() === wantCatalog &&
          (it.tableName ?? it.name).toLowerCase() === wantTable,
      );
      if (exact) return exact;
    }
    const byName = items.find((it) => (it.tableName ?? it.name).toLowerCase() === wantTable);
    if (byName) return byName;
  }
  if (wantCatalog) {
    const inCatalog = items.find((it) => (it.catalogName ?? "").toLowerCase() === wantCatalog);
    if (inCatalog) return inCatalog;
    if (wantCatalog === "main") {
      const firstUser = items.find((it) => {
        const cat = (it.catalogName ?? "").toLowerCase();
        return cat !== "sample" && cat !== "memory" && cat !== "system";
      });
      if (firstUser) return firstUser;
    }
  }
  return null;
}

export function resolveUiFocus(
  focus: UiFocusTarget | null | undefined,
  items: readonly TableSummaryTarget[],
  catalogLoaded: boolean,
): ResolvedUiFocus {
  if (!focus) {
    return { targetTable: null, prefillSql: null, tabTitle: null };
  }
  const targetTable = findFocusTable(focus, items);
  if (focus.sql) {
    return {
      targetTable,
      prefillSql: focus.sql,
      tabTitle: focus.label,
    };
  }
  if (!catalogLoaded || !targetTable) {
    return { targetTable: null, prefillSql: null, tabTitle: null };
  }
  const quotedRel = quoteRelation(targetTable.fq, targetTable.relationParts);
  return {
    targetTable,
    prefillSql: `SELECT *\nFROM ${quotedRel}\nLIMIT 100;`,
    tabTitle: targetTable.name || focus.label,
  };
}

export function applyFocusToTabs<T extends FocusWorksheetTab>(
  tabs: readonly T[],
  activeTabId: string,
  nextSql: string,
  nextTitle: string,
  newTabId: string,
): { tabs: T[]; activeTabId: string; createdNew: boolean } {
  const existing = tabs.find((t) => t.sql.trim() === nextSql.trim());
  if (existing) {
    return { tabs: [...tabs], activeTabId: existing.id, createdNew: false };
  }
  const active = tabs.find((t) => t.id === activeTabId) ?? tabs[0];
  if (active) {
    const trimmed = active.sql.trim();
    if (trimmed === "" || trimmed === DEFAULT_SAMPLE_SQL.trim()) {
      return {
        tabs: tabs.map((t) => (t.id === active.id ? { ...t, title: nextTitle, sql: nextSql } : t)),
        activeTabId: active.id,
        createdNew: false,
      };
    }
  }
  const created = { id: newTabId, title: nextTitle, sql: nextSql } as T;
  return {
    tabs: [...tabs, created],
    activeTabId: newTabId,
    createdNew: true,
  };
}
