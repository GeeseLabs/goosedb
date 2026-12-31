import {
  Activity,
  Layers,
  LogOut,
  Menu,
  Moon,
  PanelLeftClose,
  PanelLeftOpen,
  Search,
  Server,
  Settings,
  Sun,
  Terminal,
} from "lucide-react";
import { useCallback, useEffect, useRef, useState } from "react";
import {
  api,
  type CoordinatorStatus,
  clearBearerToken,
  getBearerToken,
  pollConsole,
  registerUnauthorizedHandler,
} from "./api";
import { AuthDialog } from "./components/AuthDialog";
import {
  computeCacheHitPct,
  type TimeRangeKey,
  type WorkerSampleMetric,
  type WorkerSamplePoint,
} from "./components/Charts";
import { CommandPalette } from "./components/CommandPalette";
import { ProfilePlayer } from "./components/ProfilePlayer";
import { RefreshControl } from "./components/RefreshControl";
import { fmtBytes, statePillTone } from "./lib/format";
import { fromJobRecord, type ParsedProfile, parseProfileText } from "./lib/profile";
import { readInitialPage, resolvePageId, WORKSPACE_META, WORKSPACE_ORDER } from "./lib/routing";
import { applyFocusToTabs, DEFAULT_SAMPLE_SQL } from "./lib/uiFocus";
import { ClusterPage } from "./pages/ClusterPage";
import { JobsPage } from "./pages/JobsPage";
import { SqlStudioPage, type SqlDockTab, type SqlWorksheetTab } from "./pages/SqlStudioPage";
import type {
  CatalogView,
  ClusterResponse,
  JobRecord,
  PageId,
  Palette,
} from "./types";

const PALETTE_KEY = "goose_console_palette";
const TABS_KEY = "goose_console_sql_tabs";
const VALID_RANGES: TimeRangeKey[] = ["1m", "5m", "15m", "1h"];

interface ToastItem {
  id: number;
  message: string;
  tone: "ok" | "warn" | "err";
}

function readInitialPalette(): Palette {
  try {
    const q = new URLSearchParams(window.location.search).get("palette");
    if (q === "paper" || q === "slate" || q === "dark") return q;
    const saved = window.localStorage.getItem(PALETTE_KEY);
    if (saved === "paper" || saved === "slate" || saved === "dark") return saved;
  } catch {
    // Ignore.
  }
  return "dark";
}

function readInitialRange(): TimeRangeKey {
  try {
    const r = new URLSearchParams(window.location.search).get("range") as TimeRangeKey | null;
    if (r && VALID_RANGES.includes(r)) return r;
  } catch {
    // Ignore.
  }
  return "5m";
}

function nextTabNumber(tabs: SqlWorksheetTab[]) {
  return tabs.reduce((next, tab) => {
    const n = Number(/^tab-(\d+)$/.exec(tab.id)?.[1]);
    return Number.isSafeInteger(n) ? Math.max(next, n + 1) : next;
  }, 1);
}

function readInitialTabs(): SqlWorksheetTab[] {
  try {
    const raw =
      window.localStorage.getItem(TABS_KEY) ?? window.sessionStorage.getItem(TABS_KEY);
    if (raw) {
      const parsed = JSON.parse(raw) as SqlWorksheetTab[];
      if (Array.isArray(parsed) && parsed.length > 0 && parsed.every((t) => t.id && t.title)) {
        const seen = new Set<string>();
        let next = nextTabNumber(parsed);
        for (const tab of parsed) {
          if (seen.has(tab.id)) tab.id = "tab-" + next++;
          seen.add(tab.id);
        }
        return parsed;
      }
    }
  } catch {
    // Ignore.
  }
  return [
    {
      id: "tab-1",
      title: "Query 1",
      sql: DEFAULT_SAMPLE_SQL,
    },
  ];
}

export function App() {
  const [page, setPage] = useState<PageId>(() => readInitialPage());
  const [timeRange, setTimeRange] = useState<TimeRangeKey>(readInitialRange);
  const [palette, setPalette] = useState<Palette>(readInitialPalette);
  const [sidebarCollapsed, setSidebarCollapsed] = useState(false);
  const [mobileNavOpen, setMobileNavOpen] = useState(false);

  const [pollIntervalMs, setPollIntervalMs] = useState<number>(5000);
  const [refreshing, setRefreshing] = useState(false);
  const [lastUpdatedMs, setLastUpdatedMs] = useState<number | null>(null);
  const [pollResetTick, setPollResetTick] = useState(0);
  const [, setClockTick] = useState(0);

  const [authOpen, setAuthOpen] = useState(false);
  const [hasBearer, setHasBearer] = useState(() => Boolean(getBearerToken()));
  const [authEpoch, setAuthEpoch] = useState(0);
  const [adminForbidden, setAdminForbidden] = useState(false);
  const [cmdkOpen, setCmdkOpen] = useState(false);

  // Shared live state
  const [coordinatorStatus, setCoordinatorStatus] = useState<CoordinatorStatus>("Connecting...");
  const [cluster, setCluster] = useState<ClusterResponse | null>(null);
  const [catalog, setCatalog] = useState<CatalogView | null>(null);
  const [jobs, setJobs] = useState<JobRecord[]>([]);
  const [jobsTotal, setJobsTotal] = useState(0);
  const [profileJob, setProfileJob] = useState<JobRecord | null>(null);
  const [jobsNextCursor, setJobsNextCursor] = useState<string | null>(null);
  const [loadingMoreJobs, setLoadingMoreJobs] = useState(false);
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [workerHistory, setWorkerHistory] = useState<WorkerSamplePoint[]>([]);

  // SQL multi-tab browser scratchpad state (persisted in localStorage)
  const [sqlTabs, setSqlTabs] = useState<SqlWorksheetTab[]>(readInitialTabs);
  const [activeTabId, setActiveTabId] = useState(sqlTabs[0].id);
  const activeTabIdRef = useRef(activeTabId);
  activeTabIdRef.current = activeTabId;
  const [importedJob, setImportedJob] = useState<JobRecord | null>(null);
  const [importedDockTab, setImportedDockTab] = useState<SqlDockTab | null>(null);
  const tabSeqRef = useRef(nextTabNumber(sqlTabs));

  const [toasts, setToasts] = useState<ToastItem[]>([]);
  const toastSeqRef = useRef(0);
  const refreshAbortRef = useRef<AbortController | null>(null);
  const authEpochRef = useRef(authEpoch);
  authEpochRef.current = authEpoch;

  const pushToast = useCallback((message: string, tone: "ok" | "warn" | "err" = "ok") => {
    const id = ++toastSeqRef.current;
    setToasts((prev) => [...prev.slice(-3), { id, message, tone }]);
    window.setTimeout(() => {
      setToasts((prev) => prev.filter((t) => t.id !== id));
    }, 3400);
  }, []);

  useEffect(() => {
    try {
      window.localStorage.setItem(TABS_KEY, JSON.stringify(sqlTabs));
    } catch {
      // Ignore.
    }
  }, [sqlTabs]);

  // Listen for hash route changes (including legacy #overview, #sources, #cache redirects)
  useEffect(() => {
    const onHashChange = () => {
      if (window.location.hash) {
        setPage(resolvePageId(window.location.hash));
      }
    };
    window.addEventListener("hashchange", onHashChange);
    return () => window.removeEventListener("hashchange", onHashChange);
  }, []);

  // Sync canonical page + timeRange to URL query string and normalize legacy hashes
  useEffect(() => {
    try {
      const url = new URL(window.location.href);
      url.searchParams.set("page", page);
      url.searchParams.set("range", timeRange);
      if (url.hash && resolvePageId(url.hash) !== url.hash.replace(/^#/, "").toLowerCase()) {
        url.hash = `#${page}`;
      }
      window.history.replaceState(null, "", url.toString());
    } catch {
      // Ignore.
    }
  }, [page, timeRange]);

  useEffect(() => {
    document.documentElement.setAttribute("data-palette", palette);
    try {
      window.localStorage.setItem(PALETTE_KEY, palette);
    } catch {
      // Ignore.
    }
  }, [palette]);

  useEffect(() => {
    registerUnauthorizedHandler(() => setAuthOpen(true));
  }, []);

  useEffect(() => {
    const id = window.setInterval(() => setClockTick((t) => t + 1), 1000);
    return () => window.clearInterval(id);
  }, []);

  const refreshAll = useCallback(async (manual = false) => {
    const epoch = authEpochRef.current;
    refreshAbortRef.current?.abort();
    const ctrl = new AbortController();
    refreshAbortRef.current = ctrl;
    setRefreshing(true);
    if (manual) setPollResetTick((t) => t + 1);

    const { status, hasPayload, tables: tblRes, jobs: jobRes, cluster: cluRes } =
      await pollConsole(AbortSignal.any([ctrl.signal, AbortSignal.timeout(10_000)]));
    if (ctrl.signal.aborted || epoch !== authEpochRef.current) return;
    refreshAbortRef.current = null;

    setCoordinatorStatus(status);
    if (hasPayload) setLastUpdatedMs(Date.now());
    if (tblRes.ok) setCatalog(tblRes.data);
    if (jobRes.ok) {
      setJobs(jobRes.data.jobs);
      setJobsTotal(jobRes.data.total_count);
      setJobsNextCursor(jobRes.data.next_cursor ?? null);
    }
    if (cluRes.ok) {
      setCluster(cluRes.data);
      const nowSec = Math.floor(Date.now() / 1000);
      const liveWorkers = cluRes.data.workers ?? [];
      if (liveWorkers.length > 0) {
        const entryMap: Record<string, WorkerSampleMetric> = {};
        for (const w of liveWorkers) {
          entryMap[w.worker_id] = {
            worker_id: w.worker_id,
            activeTasks: w.active_tasks,
            slotCapacity: w.slot_capacity,
            cacheMemBytes: w.cache?.managed_memory_bytes ?? 0,
            cacheHitPct: computeCacheHitPct(w.cache),
          };
        }
        setWorkerHistory((prev) => {
          const next = [...prev, { tsSec: nowSec, workers: entryMap }];
          return next.length > 720 ? next.slice(-720) : next;
        });
      }
    }
    setAdminForbidden(!cluRes.ok && cluRes.status === 403);
    setRefreshing(false);
  }, []);

  useEffect(() => {
    void refreshAll();
  }, [authEpoch, refreshAll]);

  useEffect(() => {
    if (pollIntervalMs <= 0) return;
    const id = window.setInterval(() => {
      if (document.hidden || authOpen || refreshAbortRef.current) return;
      void refreshAll(false);
    }, pollIntervalMs);
    return () => window.clearInterval(id);
  }, [pollIntervalMs, authOpen, pollResetTick, refreshAll]);

  // Global keyboard shortcuts (Cmd/Ctrl+K, Cmd/Ctrl+1..3)
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setCmdkOpen((v) => !v);
        return;
      }
      if ((e.metaKey || e.ctrlKey) && !e.shiftKey && !e.altKey) {
        const idx = Number(e.key) - 1;
        if (idx >= 0 && idx < WORKSPACE_ORDER.length) {
          e.preventDefault();
          setPage(WORKSPACE_ORDER[idx]);
        }
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  async function handleLoadMoreJobs() {
    if (!jobsNextCursor || loadingMoreJobs) return;
    setLoadingMoreJobs(true);
    try {
      const res = await api.jobs(200, undefined, jobsNextCursor);
      setJobs((prev) => {
        const seen = new Set(prev.map((j) => j.job_id));
        const extra = res.jobs.filter((j) => !seen.has(j.job_id));
        return [...prev, ...extra];
      });
      setJobsTotal(res.total_count);
      setJobsNextCursor(res.next_cursor ?? null);
    } catch (err) {
      pushToast(err instanceof Error ? err.message : "Failed to load older jobs", "err");
    } finally {
      setLoadingMoreJobs(false);
    }
  }

  function handleSignOut() {
    clearBearerToken();
    refreshAbortRef.current?.abort();
    setHasBearer(false);
    setCluster(null);
    setCatalog(null);
    setJobs([]);
    setJobsTotal(0);
    setJobsNextCursor(null);
    setWorkerHistory([]);
    setLastUpdatedMs(null);
    setCoordinatorStatus("Connecting...");
    setAuthEpoch((e) => e + 1);
    setAuthOpen(true);
    pushToast("Signed out and cleared session token", "warn");
  }

  function updateActiveSql(nextSql: string) {
    setSqlTabs((prev) => prev.map((t) => (t.id === activeTabId ? { ...t, sql: nextSql } : t)));
  }

  function handleAddTab(initialSql = "", titleOverride?: string) {
    const n = tabSeqRef.current++;
    const id = `tab-${n}`;
    setSqlTabs((prev) => [...prev, { id, title: titleOverride ?? `Query ${n}`, sql: initialSql }]);
    setActiveTabId(id);
  }

  const handleApplyInitialFocus = useCallback((nextSql: string, nextTitle: string) => {
    setSqlTabs((prev) => {
      const nextId = `tab-${tabSeqRef.current}`;
      const applied = applyFocusToTabs(prev, activeTabIdRef.current, nextSql, nextTitle, nextId);
      if (applied.createdNew) {
        tabSeqRef.current += 1;
      }
      setActiveTabId(applied.activeTabId);
      return applied.tabs;
    });
  }, []);

  function handleRenameTab(id: string, nextTitle: string) {
    const clean = nextTitle.trim();
    if (!clean) return;
    setSqlTabs((prev) => prev.map((t) => (t.id === id ? { ...t, title: clean } : t)));
  }

  function handleDuplicateTab(id: string) {
    const src = sqlTabs.find((t) => t.id === id);
    if (!src) return;
    handleAddTab(src.sql, `${src.title} copy`);
  }

  function handleCloseTab(id: string) {
    setSqlTabs((prev) => {
      if (prev.length <= 1) return prev;
      const idx = prev.findIndex((t) => t.id === id);
      const next = prev.filter((t) => t.id !== id);
      if (id === activeTabId) {
        const fallback = next[Math.max(0, idx - 1)] ?? next[0];
        setActiveTabId(fallback.id);
      }
      return next;
    });
  }

  function handleOpenSql(nextSql: string) {
    updateActiveSql(nextSql);
    setPage("sql");
  }

  function handleOpenJobInStudio(job: JobRecord, dock: SqlDockTab = "profile") {
    updateActiveSql(job.sql);
    setImportedJob(job);
    setImportedDockTab(job.profile ? dock : "results");
    setPage("sql");
  }

  async function loadJobIntoProfile(job: JobRecord): Promise<ParsedProfile> {
    try {
      const ndjson = await api.jobProfile(job.job_id, false);
      return parseProfileText(ndjson, `${job.job_id}.gprof.jsonl`);
    } catch {
      return fromJobRecord(job, false);
    }
  }

  function handleOpenJobInPlayer(job: JobRecord) {
    setPage("profile");
    setProfileJob(job);
  }

  function handleInspectQueryId(queryId: string) {
    const matchingJob = jobs.find((j) => j.job_id === queryId);
    if (matchingJob) handleOpenJobInStudio(matchingJob, "profile");
  }

  const workerCount = cluster?.workers.length ?? 0;

  const navItems: {
    id: PageId;
    label: string;
    icon: typeof Terminal;
    badge?: number;
    shortcut: string;
  }[] = [
    { id: "sql", label: WORKSPACE_META.sql.label, icon: Terminal, shortcut: WORKSPACE_META.sql.shortcut },
    {
      id: "jobs",
      label: WORKSPACE_META.jobs.label,
      icon: Activity,
      badge: jobsTotal,
      shortcut: WORKSPACE_META.jobs.shortcut,
    },
    {
      id: "cluster",
      label: WORKSPACE_META.cluster.label,
      icon: Server,
      badge: workerCount,
      shortcut: WORKSPACE_META.cluster.shortcut,
    },
    {
      id: "profile",
      label: WORKSPACE_META.profile.label,
      icon: Layers,
      shortcut: WORKSPACE_META.profile.shortcut,
    },
  ];

  const healthy = coordinatorStatus === "Ready";
  const tone = statePillTone(coordinatorStatus);
  const agoSec = lastUpdatedMs != null ? Math.max(0, Math.floor((Date.now() - lastUpdatedMs) / 1000)) : null;
  const updatedLabel = agoSec == null
    ? refreshing ? "Updating..." : "Not synced"
    : agoSec < 2 ? "Updated just now" : `Updated ${agoSec}s ago`;

  return (
    <div className="flex h-screen w-screen overflow-hidden">
      {mobileNavOpen && (
        <div
          className="fixed inset-0 z-30 lg:hidden"
          style={{ background: "rgba(15, 23, 42, 0.4)" }}
          onClick={() => setMobileNavOpen(false)}
        />
      )}

      {/* Minimalist 3-Workspace Navigation Rail */}
      <aside
        id="sidebar"
        className={`fixed inset-y-0 left-0 z-40 flex shrink-0 flex-col transition-all lg:static ${
          mobileNavOpen ? "translate-x-0" : "-translate-x-full lg:translate-x-0"
        }`}
        style={{
          width: sidebarCollapsed ? 58 : 204,
          background: "var(--rail-bg)",
          borderRight: "var(--bw) solid var(--border)",
        }}
      >
        <div
          className="flex h-[44px] items-center justify-between px-3"
          style={{ borderBottom: "1px solid var(--border-soft)" }}
        >
          <div className="flex min-w-0 items-center gap-2.5">
            <div
              className="flex h-[28px] w-[28px] shrink-0 items-center justify-center rounded-[5px]"
              style={{ background: "var(--recess)", border: "1px solid var(--border-soft)" }}
              title="GooseDB"
            >
              <svg width="18" height="18" viewBox="0 0 32 32" fill="none" aria-hidden="true">
                <path
                  d="M23.8 5.9 C25.9 6.6 28.2 7.3 30.3 8.1 C31.0 8.3 31.0 9.1 30.3 9.3 C28.6 9.8 26.4 9.8 24.0 9.7 C23.4 8.5 23.4 7.1 23.8 5.9 Z"
                  fill="#FF5C00"
                />
                <path
                  fillRule="evenodd"
                  clipRule="evenodd"
                  d="M24.2 6.0 C23.3 3.9 21.5 2.8 19.4 2.8 C16.8 2.8 15.2 4.7 15.4 7.2 C15.6 9.5 17.0 11.4 16.8 14.4 C16.6 17.8 13.8 20.0 9.6 20.4 C6.6 20.6 4.0 19.8 2.2 18.6 C1.6 18.2 1.2 18.8 1.6 19.6 C3.0 22.8 6.0 26.8 11.4 28.4 C16.8 30.0 22.8 29.2 26.0 25.8 C28.0 23.6 27.8 20.4 25.0 18.2 C22.2 16.2 20.8 14.2 21.2 12.0 C21.6 10.4 22.7 9.8 24.4 9.7 Z M19.3 6.0 a1.15 1.15 0 1 1 2.3 0 a1.15 1.15 0 1 1 -2.3 0 Z"
                  fill="var(--ink)"
                />
              </svg>
            </div>
            {!sidebarCollapsed && (
              <div className="flex min-w-0 items-center gap-1.5">
                <span className="text-[14.5px] font-black tracking-tight">goose</span>
                <span className="pill !py-0 !text-[9.5px]">{cluster?.mode ?? "serve"}</span>
              </div>
            )}
          </div>
        </div>

        <div className="px-2.5 pt-3 pb-1">
          <button
            className={`flex h-[32px] w-full items-center gap-2 rounded px-2.5 text-[12px] ${sidebarCollapsed ? "rail-tip" : ""}`}
            style={{
              background: "var(--surface)",
              border: "1px solid var(--border-soft)",
              color: "var(--ink-3)",
              justifyContent: sidebarCollapsed ? "center" : "flex-start",
            }}
            onClick={() => setCmdkOpen(true)}
            title="Quick Jump (Cmd/Ctrl+K)"
            aria-label="Quick Jump"
            data-tip="Quick Jump"
          >
            <Search size={13} />
            {!sidebarCollapsed && (
              <>
                <span className="flex-1 text-left">Quick jump...</span>
                <span className="pill !px-1.5 !py-0 !text-[10px]">⌘K</span>
              </>
            )}
          </button>
        </div>

        <nav className={`flex flex-1 flex-col gap-1 px-2.5 py-3 ${sidebarCollapsed ? "overflow-visible" : "overflow-y-auto"}`}>
          {navItems.map((it) => {
            const Icon = it.icon;
            const active = page === it.id;
            return (
              <button
                key={it.id}
                data-nav-page={it.id}
                className={`nav-btn ${active ? "active" : ""} ${sidebarCollapsed ? "rail-tip" : ""}`}
                style={sidebarCollapsed ? { justifyContent: "center", padding: 0 } : undefined}
                title={it.label}
                aria-label={it.label}
                data-tip={it.label}
                onClick={() => {
                  setPage(it.id);
                  setMobileNavOpen(false);
                }}
              >
                <Icon size={15} className="shrink-0" />
                {!sidebarCollapsed && (
                  <>
                    <span className="min-w-0 flex-1 truncate">{it.label}</span>
                    {it.badge !== undefined && it.badge > 0 ? (
                      <span className={`pill !py-0 !text-[10px] ${active ? "accent" : ""}`}>{it.badge}</span>
                    ) : (
                      <span className="mono text-[10px]" style={{ color: "var(--ink-muted)" }}>
                        {it.shortcut}
                      </span>
                    )}
                  </>
                )}
              </button>
            );
          })}
        </nav>

        <div
          className="relative flex shrink-0 items-center gap-2 px-3 py-2.5 text-[11.5px]"
          style={{ borderTop: "1px solid var(--border-soft)", color: "var(--ink-3)" }}
        >
          <button
            className="icon-btn shrink-0"
            title={sidebarCollapsed ? "Expand navigation" : "Collapse navigation"}
            aria-label={sidebarCollapsed ? "Expand navigation" : "Collapse navigation"}
            aria-expanded={!sidebarCollapsed}
            onClick={() => setSidebarCollapsed((v) => !v)}
          >
            {sidebarCollapsed ? <PanelLeftOpen size={15} /> : <PanelLeftClose size={15} />}
          </button>
          <div className={sidebarCollapsed ? "absolute bottom-2 left-9 flex" : "flex min-w-0 items-center gap-2"}>
            <span
              className="inline-block h-2 w-2 shrink-0 rounded-full"
              style={{
                background: `var(--${tone || "ink-muted"})`,
              }}
            />
            {!sidebarCollapsed && (
              <span className="truncate font-medium">
                {coordinatorStatus}
              </span>
            )}
          </div>
        </div>
      </aside>

      {/* Main Column */}
      <div className="flex min-w-0 flex-1 flex-col overflow-hidden">
        <header
          className="flex h-[44px] shrink-0 items-center justify-between gap-3 px-4"
          style={{ background: "var(--surface)", borderBottom: "var(--bw) solid var(--border)" }}
        >
          <div className="flex min-w-0 items-center gap-2.5">
            <button
              className="icon-btn mobile-nav-trigger" aria-controls="sidebar" aria-expanded={mobileNavOpen}
              onClick={() => { setSidebarCollapsed(false); setMobileNavOpen(true); }}
              aria-label="Open navigation"
            >
              <Menu size={16} />
            </button>
            <h1 className="m-0 text-[15px] font-extrabold tracking-tight">{WORKSPACE_META[page].title}</h1>
            {cluster?.sandbox?.read_only && (
              <span
                className="pill warn shrink-0"
                title="The server disables writes and worker drain. Reload from disk remains available to cluster:admin."
              >
                Read-Only
              </span>
            )}
          </div>

          <div className="flex items-center gap-2">
            {!healthy ? (
              <span role="status" className={"pill " + tone}>{coordinatorStatus}</span>
            ) : cluster && !adminForbidden && (() => {
              const activeQueries = jobs.filter((j) => {
                const st = j.state.toUpperCase();
                return st === "RUNNING" || st === "QUEUED";
              }).length;
              const vuLevel = activeQueries > 0 ? Math.min(10, 4 + activeQueries * 2) : 2;
              return (
                <button
                  id="btn-engine-status"
                  className="studio-lcd"
                  title="Inspect engine, memory/spill posture, and connected workers"
                  onClick={() => setPage("cluster")}
                >
                  <span
                    className={`studio-led ${activeQueries > 0 ? "hot" : "ok"}`}
                  />
                  {workerCount > 0 ? (
                    <span>
                      {workerCount} {workerCount === 1 ? "worker" : "workers"}
                    </span>
                  ) : (
                    <span>
                      LOCAL
                      {cluster.local_engine?.threads ? ` · ${cluster.local_engine.threads}T` : ""}
                      {cluster.sandbox?.memory_limit_bytes
                        ? ` · ${fmtBytes(cluster.sandbox.memory_limit_bytes)}`
                        : ""}
                    </span>
                  )}
                  <span className="studio-vu hidden sm:inline-grid" aria-hidden="true">
                    {Array.from({ length: 10 }, (_, idx) => (
                      <span
                        key={idx}
                        className={`studio-vu-seg ${
                          idx < vuLevel ? (idx >= 8 ? "r" : idx >= 6 ? "a" : "g") : ""
                        }`}
                      />
                    ))}
                  </span>
                </button>
              );
            })()}
            <button
              id="btn-toggle-theme"
              className="icon-btn"
              title={palette === "dark" ? "Switch to Editorial Light (Alabaster)" : "Switch to Studio Dark"}
              aria-label="Toggle color theme"
              onClick={() => setPalette((p) => (p === "dark" ? "paper" : "dark"))}
            >
              {palette === "dark" ? <Sun size={14} /> : <Moon size={14} />}
            </button>
            {hasBearer && (
              <button id="btn-clear-auth" className="nb-btn nb-btn-sm" onClick={handleSignOut}>
                <LogOut size={12} />
                Sign out
              </button>
            )}

            <details className="workbench-menu">
              <summary className="icon-btn" aria-label="Settings" title="Settings">
                <Settings size={15} />
              </summary>
              <div className="menu-body settings-menu">
                <div className="px-1.5 pt-0.5 pb-1 text-[11px] font-medium" style={{ color: "var(--ink-3)" }}>
                  Appearance
                </div>
                <div className="nb-seg w-full" role="group" aria-label="Color palette">
                  {(["paper", "slate", "dark"] as const).map((p) => (
                    <button
                      key={p}
                      data-set-palette={p}
                      className={`flex-1 justify-center ${palette === p ? "active" : ""}`}
                      onClick={() => setPalette(p)}
                    >
                      {p.charAt(0).toUpperCase() + p.slice(1)}
                    </button>
                  ))}
                </div>
              </div>
            </details>
          </div>
        </header>

        <main className="min-h-0 flex-1 overflow-hidden">
          {(() => {
            const refreshControl = (
              <RefreshControl
                coordinatorStatus={coordinatorStatus}
                updatedLabel={updatedLabel}
                lastUpdatedMs={lastUpdatedMs}
                pollIntervalMs={pollIntervalMs}
                refreshing={refreshing}
                onPollIntervalChange={(val) => {
                  setPollIntervalMs(val);
                  pushToast(val === 0 ? "Auto-refresh paused" : `Auto-refresh set to every ${val / 1000}s`);
                }}
                onRefresh={() => void refreshAll(true)}
              />
            );
            return (
              <>
                {page === "sql" && (
                  <SqlStudioPage
                    tabs={sqlTabs}
                    activeTabId={activeTabId}
                    onSelectTab={setActiveTabId}
                    onAddTab={(initialSql?: string, title?: string) => handleAddTab(initialSql, title)}
                    onRenameTab={handleRenameTab}
                    onDuplicateTab={handleDuplicateTab}
                    onCloseTab={handleCloseTab}
                    onSqlChange={updateActiveSql}
                    onInspectQueryId={handleInspectQueryId}
                    importedJob={importedJob}
                    importedDockTab={importedDockTab}
                    onClearImportedJob={() => {
                      setImportedJob(null);
                      setImportedDockTab(null);
                    }}
                    catalog={catalog}
                    jobs={jobs}
                    sandbox={cluster?.sandbox ?? null}
                    uiFocus={cluster?.ui_focus ?? null}
                    coordinatorId={cluster?.coordinator_id ?? null}
                    onApplyInitialFocus={handleApplyInitialFocus}
                    authEpoch={authEpoch}
                    onToast={pushToast}
                    onNavigateJobs={(jid) => {
                      if (jid != null) setSelectedJobId(jid);
                      setPage("jobs");
                    }}
                    onJobFinished={() => void refreshAll(false)}
                  />
                )}
                {page === "jobs" && (
                  <JobsPage
                    jobs={jobs}
                    totalCount={jobsTotal}
                    nextCursor={jobsNextCursor}
                    loadingMore={loadingMoreJobs}
                    onLoadMore={() => void handleLoadMoreJobs()}
                    sandbox={cluster?.sandbox ?? null}
                    selectedJobId={selectedJobId}
                    onSelectJob={setSelectedJobId}
                    authEpoch={authEpoch}
                    refreshControl={refreshControl}
                    onReload={() => void refreshAll(true)}
                    onOpenJobInStudio={(j) => handleOpenJobInStudio(j, "profile")}
                    onOpenJobInPlayer={handleOpenJobInPlayer}
                    onToast={pushToast}
                  />
                )}
                {page === "cluster" && (
                  <ClusterPage
                    cluster={cluster}
                    workerHistory={workerHistory}
                    coordinatorStatus={coordinatorStatus}
                    timeRange={timeRange}
                    onTimeRangeChange={setTimeRange}
                    refreshControl={refreshControl}
                    adminForbidden={adminForbidden}
                    authEpoch={authEpoch}
                    onReload={() => void refreshAll(true)}
                    onNavigateSql={() => setPage("sql")}
                    onToast={pushToast}
                  />
                )}
                {page === "profile" && (
                  <ProfilePlayer
                    initialJob={profileJob}
                    recentJobs={jobs}
                    onLoadJob={loadJobIntoProfile}
                  />
                )}
              </>
            );
          })()}
        </main>
      </div>

      <AuthDialog
        open={authOpen}
        onUnlocked={() => {
          setAuthOpen(false);
          setHasBearer(true);
          setAuthEpoch((e) => e + 1);
          pushToast("Console unlocked");
        }}
      />

      <CommandPalette
        open={cmdkOpen}
        onClose={() => setCmdkOpen(false)}
        catalog={catalog}
        onNavigate={setPage}
        onSetPalette={setPalette}
        onRefresh={() => void refreshAll(true)}
        onQueryTable={handleOpenSql}
      />

      <div id="toast-stack" className="fixed right-4 bottom-4 z-50 flex flex-col gap-2">
        {toasts.map((t) => (
          <div
            key={t.id}
            className="flex items-center gap-2 rounded px-3.5 py-2 text-[12px] font-semibold"
            style={{
              background: "var(--surface)",
              border: "var(--bw) solid var(--border)",
              color: "var(--ink)",
            }}
          >
            <span
              className="inline-block h-2 w-2 rounded-full"
              style={{
                background:
                  t.tone === "err" ? "var(--err)" : t.tone === "warn" ? "var(--warn)" : "var(--ok)",
              }}
            />
            <span>{t.message}</span>
          </div>
        ))}
      </div>
    </div>
  );
}
