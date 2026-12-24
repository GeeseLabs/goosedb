import type { PageId } from "../types";

export const WORKSPACE_ORDER: readonly PageId[] = ["sql", "jobs", "cluster", "profile"];

export const WORKSPACE_META: Record<
  PageId,
  { label: string; title: string; crumb: string; shortcut: string }
> = {
  sql: {
    label: "SQL",
    title: "SQL",
    crumb: "workbench, catalog & notebooks",
    shortcut: "⌘1",
  },
  jobs: {
    label: "Jobs",
    title: "Jobs",
    crumb: "execution queue, lineage & results",
    shortcut: "⌘2",
  },
  cluster: {
    label: "Cluster",
    title: "Cluster",
    crumb: "posture, workers & object cache",
    shortcut: "⌘3",
  },
  profile: {
    label: "Profile",
    title: "Profile",
    crumb: "goose-profile-v1 player, flow replay & diff",
    shortcut: "⌘4",
  },
};

const LEGACY_REDIRECTS: Record<string, PageId> = {
  overview: "sql",
  sources: "sql",
  cache: "cluster",
  flow: "profile",
};

/**
 * Resolve a workspace page ID from a query param or hash route.
 * Legacy 6-page routes redirect cleanly:
 *   #overview -> sql, #sources -> sql, #cache -> cluster
 * Unknown or empty values default to the SQL workbench.
 */
export function resolvePageId(raw?: string | null): PageId {
  if (!raw) return "sql";
  const cleaned = raw.trim().replace(/^[#/]+/, "").split(/[/?&]/)[0]?.toLowerCase() ?? "";
  if (cleaned === "sql" || cleaned === "jobs" || cleaned === "cluster" || cleaned === "profile") {
    return cleaned;
  }
  return LEGACY_REDIRECTS[cleaned] ?? "sql";
}

export function readInitialPage(search?: string, hash?: string): PageId {
  try {
    const rawSearch = search !== undefined ? search : window.location.search;
    const rawHash = hash !== undefined ? hash : window.location.hash;
    const param = new URLSearchParams(rawSearch).get("page");
    if (param) return resolvePageId(param);
    if (rawHash) return resolvePageId(rawHash);
  } catch {
    // Ignore restricted location contexts.
  }
  return "sql";
}
